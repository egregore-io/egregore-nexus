//! Production-path unit & integration tests for Claude transcript incremental stat+seek tailing,
//! O(1) edge-sample continuity verification, resumed nonzero display-floor anchoring,
//! floor-bounded model parsing, and Linux inotify `TranscriptFileWatcher`.

use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::forwarder::{
    file_identity, forward_once, forward_once_with_observations, read_transcript_records_bounded,
    transcript_read_metrics, ClaudeHookObservationSink,
};
use nexus_harness_claude::native::model_reporting::{
    ClaudeResponseModel, ClaudeTranscriptCheckpoint, ClaudeTranscriptRead, TranscriptReadMetrics,
    CONTINUITY_SAMPLE_BYTES,
};
use nexus_harness_claude::native::transcript::ClaudeHookRecord;
use nexus_harness_claude::native::transcript_watch::TranscriptFileWatcher;
use nexus_harness_claude::storage::{
    ClaudeRuntimeInitialCursors, ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo,
};
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "nexus-claude-inc-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn assistant_line(id: &str, model: &str, text: &str, pad_len: usize) -> String {
    let mut row = json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": format!("uuid-{id}"),
        "message": {
            "type": "message",
            "role": "assistant",
            "id": id,
            "model": model,
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn"
        }
    });
    if pad_len > 0 {
        row["padding"] = json!("p".repeat(pad_len));
    }
    format!("{row}\n")
}

fn user_line(id: &str, pad_len: usize) -> String {
    let mut row = json!({
        "type": "user",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": id,
        "message": {"role": "user", "content": "hi"}
    });
    if pad_len > 0 {
        row["padding"] = json!("u".repeat(pad_len));
    }
    format!("{row}\n")
}

fn make_large_prefix(count: usize) -> String {
    let mut s = String::new();
    for i in 0..count {
        s.push_str(&user_line(&format!("u-{i}"), 900));
    }
    assert!(s.len() > 2 * CONTINUITY_SAMPLE_BYTES);
    s
}

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[derive(Clone, Default)]
struct CaptureSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

impl CaptureSink {
    fn take_texts(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap()
            .drain(..)
            .filter_map(|event| match event {
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::Text,
                    data,
                    ..
                } => Some(data["text"].as_str().unwrap_or_default().to_string()),
                _ => None,
            })
            .collect()
    }

    fn take_all(&self) -> Vec<WsEvent> {
        self.events.lock().unwrap().drain(..).collect()
    }
}

struct ModelOwner {
    floor: Mutex<u64>,
    checkpoint: Mutex<Option<ClaudeTranscriptCheckpoint>>,
    revoked: AtomicBool,
    seen: Mutex<Vec<String>>,
    observe_calls: AtomicUsize,
}

impl ModelOwner {
    fn capture(path: &Path) -> Arc<Self> {
        let checkpoint = ClaudeTranscriptCheckpoint::capture(path).unwrap();
        Arc::new(Self {
            floor: Mutex::new(checkpoint.byte_floor()),
            checkpoint: Mutex::new(Some(checkpoint)),
            revoked: AtomicBool::new(false),
            seen: Mutex::new(Vec::new()),
            observe_calls: AtomicUsize::new(0),
        })
    }

    fn digest(&self) -> Option<[u8; 32]> {
        self.checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .map(|cp| cp.digest())
    }

    fn checkpoint_clone(&self) -> Option<ClaudeTranscriptCheckpoint> {
        self.checkpoint.lock().unwrap().clone()
    }
}

#[async_trait]
impl ClaudeHookObservationSink for ModelOwner {
    fn observe_hooks(&self, _: &[ClaudeHookRecord], _: Option<u64>, _: bool) {}

    fn model_byte_floor(&self, path: &Path) -> Option<u64> {
        let checkpoint = self.checkpoint.lock().unwrap();
        checkpoint
            .as_ref()
            .filter(|cp| cp.matches_path(path))
            .map(|_| *self.floor.lock().unwrap())
    }

    fn observe_models(
        &self,
        _: &Path,
        records: &[(ClaudeResponseModel, u64)],
        source: Option<&ClaudeTranscriptRead>,
        _: bool,
    ) {
        self.observe_calls.fetch_add(1, Ordering::SeqCst);
        let mut checkpoint = self.checkpoint.lock().unwrap();
        let Some(previous) = checkpoint.as_ref() else {
            return;
        };
        let Some(source) = source else {
            if !previous.is_missing() {
                self.revoked.store(true, Ordering::SeqCst);
                *checkpoint = None;
            }
            return;
        };
        let mut floor = self.floor.lock().unwrap();
        let has_new_candidates = records.iter().any(|(_, offset)| *offset > *floor);
        let ok = if has_new_candidates {
            source.continues(previous)
        } else {
            source.continues_metadata(previous)
        };
        if !ok {
            self.revoked.store(true, Ordering::SeqCst);
            *checkpoint = None;
            return;
        }
        for (record, offset) in records {
            if *offset > *floor {
                *floor = *offset;
                self.seen
                    .lock()
                    .unwrap()
                    .push(record.native_message_id.clone());
            }
        }
        if source.start_offset() <= *floor {
            let scanned_end = source.scanned_end().min(source.len());
            if scanned_end > *floor {
                *floor = scanned_end;
            }
        }
        *checkpoint = Some(source.checkpoint_continuing(previous));
    }
}

async fn setup_forwarder(
    label: &str,
) -> (
    Arc<Store>,
    SessionId,
    ClaudeNativeBridgePaths,
    CaptureSink,
    PathBuf,
) {
    let dir = temp_dir(label);
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(format!("s_{label}"));
    let paths = ClaudeNativeBridgePaths::new(&dir, &session);
    write_launch_settings(&paths, label, "default", "/usr/bin/nexus").unwrap();
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let launch_cwd = dir.join("cwd");
    std::fs::create_dir_all(&launch_cwd).unwrap();
    let launch = ClaudeRuntimeLaunch {
        runtime_id: session.clone(),
        bridge_dir: paths.bridge_dir.clone(),
        claude_session_id: Some("native".to_string()),
        launch_cwd,
        transcript_path: Some(transcript),
        bridge_pid: None,
        hook_pids_json: None,
    };
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(launch)
        .await
        .unwrap();
    (store, session, paths, CaptureSink::default(), dir)
}

#[tokio::test]
async fn stat_skip_unchanged_poll_returns_unchanged_and_reads_zero_bytes() {
    let dir = temp_dir("stat-skip");
    let path = dir.join("transcript.jsonl");
    let initial = format!(
        "{}{}",
        user_line("u1", 200),
        assistant_line("m1", "claude-sonnet-4-5", "HELLO_STAT", 200)
    );
    std::fs::write(&path, &initial).unwrap();

    // Direct production reader control: second unchanged poll returns `unchanged: true`,
    // `source: None`, and performs zero transcript opens or reads.
    let probe_session = SessionId("s_stat_skip_probe".to_string());
    let first = read_transcript_records_bounded(
        &probe_session,
        &path,
        0,
        None,
        Some(0),
        true,
        262_144,
        256,
    )
    .unwrap();
    assert!(!first.unchanged);
    assert!(!first.reset);
    assert!(first.source.is_some());
    assert_eq!(first.cursor, initial.len() as i64);
    assert!(first.complete);
    assert_eq!(
        first.read_metrics,
        TranscriptReadMetrics {
            file_opens: 1,
            bytes_read: initial.len() as u64,
        }
    );

    let probe_before = transcript_read_metrics(&probe_session);
    let second = read_transcript_records_bounded(
        &probe_session,
        &path,
        first.cursor,
        first.file_id.as_deref(),
        Some(initial.len() as u64),
        true,
        262_144,
        256,
    )
    .unwrap();
    let probe_delta = transcript_read_metrics(&probe_session).saturating_sub(probe_before);

    assert!(second.unchanged);
    assert!(second.source.is_none());
    assert!(!second.reset);
    assert!(second.values.is_empty());
    assert!(second.complete);
    assert_eq!(second.cursor, initial.len() as i64);
    assert_eq!(
        second.read_metrics,
        TranscriptReadMetrics {
            file_opens: 0,
            bytes_read: 0,
        },
        "unchanged stat-skip poll must perform 0 transcript opens and read 0 bytes"
    );
    assert_eq!(
        probe_delta,
        TranscriptReadMetrics {
            file_opens: 0,
            bytes_read: 0,
        },
        "session-scoped transcript read counter must stay at 0 across unchanged stat-skip poll"
    );

    // End-to-end forwarder control: idle poll does not invoke `observe_models`, emit events,
    // or open/read the transcript file.
    let (store, session, paths, sink, fdir) = setup_forwarder("stat-skip-fwd").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, &initial).unwrap();
    let owner = ModelOwner::capture(&transcript);

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    assert_eq!(sink.take_texts(), vec!["HELLO_STAT"]);
    let calls_after_first = owner.observe_calls.load(Ordering::SeqCst);

    let fwd_before = transcript_read_metrics(&session);
    forward_once_with_observations(
        store,
        session.clone(),
        paths,
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    let fwd_delta = transcript_read_metrics(&session).saturating_sub(fwd_before);
    assert!(sink.take_all().is_empty());
    assert_eq!(
        owner.observe_calls.load(Ordering::SeqCst),
        calls_after_first,
        "unchanged poll must stat-skip without invoking observe_models"
    );
    assert_eq!(
        fwd_delta,
        TranscriptReadMetrics {
            file_opens: 0,
            bytes_read: 0,
        },
        "idle forward_once poll must perform 0 transcript opens and read 0 transcript bytes"
    );

    std::fs::remove_dir_all(dir).unwrap();
    std::fs::remove_dir_all(fdir).unwrap();
}

#[tokio::test]
async fn append_only_growth_parses_delta_with_exact_sha256_and_floor_filtered_models() {
    let (store, session, paths, sink, dir) = setup_forwarder("append-growth").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // > 160 KiB initial file (spans multiple 64 KiB chained blocks + both 4 KiB edge samples)
    // including an older assistant row and an `api-request` snapshot before the floor.
    let mut initial = make_large_prefix(160);
    initial.push_str(&assistant_line(
        "old-pre-floor",
        "claude-haiku-4-5",
        "OLD_REPLY",
        10,
    ));
    initial.push_str(&format!(
        "{}\n",
        json!({"type": "api-request-blob", "sessionId": "native", "hash": "snap-1"})
    ));
    assert!(initial.len() > 150 * 1024);
    std::fs::write(&transcript, &initial).unwrap();

    let floor = initial.len() as u64;
    let owner = ModelOwner::capture(&transcript);
    assert_eq!(owner.digest(), Some(sha256_of(initial.as_bytes())));

    // Sync forwarder up to `initial` (emitting the initial row).
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    assert_eq!(sink.take_texts(), vec!["OLD_REPLY"]);
    assert!(owner.seen.lock().unwrap().is_empty());

    // Append new records (including an `api-request` snapshot that must be ignored by model parsing).
    let appended = format!(
        "{}{}{}",
        user_line("u-new", 40),
        json!({"type": "api-request-blob", "sessionId": "native", "hash": "snap-2"}).to_string()
            + "\n",
        assistant_line("m-new", "claude-opus-4-6", "DELTA_REPLY", 40)
    );
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    f.write_all(appended.as_bytes()).unwrap();
    drop(f);

    // Direct bounded-tail control verifies O(1) read size, `response_models_after(floor)`,
    // and exact delta `checkpoint_continuing` SHA-256.
    let cp_before = owner.checkpoint_clone().unwrap();
    let tail_read = ClaudeTranscriptRead::open_tail(&transcript, floor, 262_144).unwrap();
    assert_eq!(tail_read.start_offset(), floor);
    assert!(tail_read.continues(&cp_before));
    let tail_models = tail_read.response_models_after(floor);
    assert_eq!(tail_models.len(), 1);
    assert_eq!(tail_models[0].0.native_message_id, "m-new");
    let full_bytes = std::fs::read(&transcript).unwrap();
    let expected_sha = sha256_of(&full_bytes);
    let direct_cp = tail_read.checkpoint_continuing(&cp_before);
    assert_eq!(direct_cp.digest(), expected_sha);
    assert!(direct_cp.verify_full_prefix());

    // Real forwarder pass processes only the appended delta and updates `ModelOwner`'s checkpoint
    // to the bit-for-bit exact full-file SHA-256 without re-reading the >150 KiB prefix.
    let fwd_before = transcript_read_metrics(&session);
    forward_once_with_observations(
        store,
        session.clone(),
        paths,
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    let fwd_delta = transcript_read_metrics(&session).saturating_sub(fwd_before);
    assert!(fwd_delta.file_opens >= 1);
    assert!(fwd_delta.bytes_read > 0);
    assert!(
        fwd_delta.bytes_read <= (4 * CONTINUITY_SAMPLE_BYTES + appended.len()) as u64
            && fwd_delta.bytes_read < initial.len() as u64,
        "append poll must perform bounded O(delta) reads, got {} bytes for {} delta vs {} prefix",
        fwd_delta.bytes_read,
        appended.len(),
        initial.len()
    );

    assert_eq!(sink.take_texts(), vec!["DELTA_REPLY"]);
    assert_eq!(*owner.seen.lock().unwrap(), vec!["m-new"]);
    assert_eq!(owner.digest(), Some(expected_sha));
    assert!(owner.checkpoint_clone().unwrap().verify_full_prefix());

    // Mid-line floor ignores the split record and parses only subsequent complete records.
    let mut second_append = appended.clone();
    second_append.push_str(&assistant_line(
        "m-after-mid",
        "claude-sonnet-4-5",
        "AFTER_MID",
        10,
    ));
    let tail2_path = dir.join("mid_floor.jsonl");
    std::fs::write(&tail2_path, format!("{initial}{second_append}")).unwrap();
    let mid_read = ClaudeTranscriptRead::open_tail(&tail2_path, floor, 262_144).unwrap();
    let m_new_pos = second_append.find("m-new").unwrap() as u64;
    let after_mid = mid_read.response_models_after(floor + m_new_pos);
    let ids: Vec<&str> = after_mid
        .iter()
        .map(|(m, _)| m.native_message_id.as_str())
        .collect();
    assert_eq!(ids, vec!["m-after-mid"]);

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn partial_trailing_json_line_split_across_forwarder_polls_never_drops_or_duplicates() {
    let (store, session, paths, sink, dir) = setup_forwarder("partial-line").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let initial = make_large_prefix(12);
    std::fs::write(&transcript, &initial).unwrap();

    let owner = ModelOwner::capture(&transcript);
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    assert!(sink.take_all().is_empty());

    // Direct reader probe session mirrors the same cursors to observe `unchanged` on idle poll.
    let probe_session = SessionId("s_partial_probe".to_string());
    let p_init = read_transcript_records_bounded(
        &probe_session,
        &transcript,
        0,
        None,
        Some(initial.len() as u64),
        true,
        262_144,
        256,
    )
    .unwrap();
    assert_eq!(p_init.cursor, initial.len() as i64);

    // Write incomplete trailing JSON line (split before `"content"`).
    let full_line = assistant_line("m-partial", "claude-opus-4-6", "PARTIAL_OK", 50);
    let split = full_line.find("\"content\"").unwrap();
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    f.write_all(&full_line.as_bytes()[..split]).unwrap();
    drop(f);

    // Poll while partial line is incomplete: no emission, no cursor/checkpoint advance.
    let p_partial = read_transcript_records_bounded(
        &probe_session,
        &transcript,
        p_init.cursor,
        p_init.file_id.as_deref(),
        Some(initial.len() as u64),
        true,
        262_144,
        256,
    )
    .unwrap();
    assert!(!p_partial.unchanged);
    assert_eq!(p_partial.cursor, initial.len() as i64);
    assert!(!p_partial.display_complete);

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    assert!(sink.take_all().is_empty());
    assert!(owner.seen.lock().unwrap().is_empty());
    assert_eq!(owner.digest(), Some(sha256_of(initial.as_bytes())));
    let state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.transcript_cursor, initial.len() as i64);

    // Idle poll while partial line sits untouched at EOF: stat-skip avoids spinning.
    let p_idle = read_transcript_records_bounded(
        &probe_session,
        &transcript,
        p_partial.cursor,
        p_partial.file_id.as_deref(),
        Some(initial.len() as u64),
        true,
        262_144,
        256,
    )
    .unwrap();
    assert!(p_idle.unchanged);
    assert!(p_idle.source.is_none());
    assert_eq!(
        p_idle.read_metrics,
        TranscriptReadMetrics {
            file_opens: 0,
            bytes_read: 0,
        }
    );

    let calls_before_idle = owner.observe_calls.load(Ordering::SeqCst);
    let idle_before = transcript_read_metrics(&session);
    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    let idle_delta = transcript_read_metrics(&session).saturating_sub(idle_before);
    assert_eq!(
        owner.observe_calls.load(Ordering::SeqCst),
        calls_before_idle
    );
    assert_eq!(
        idle_delta,
        TranscriptReadMetrics {
            file_opens: 0,
            bytes_read: 0,
        }
    );
    assert!(sink.take_all().is_empty());

    // Complete the trailing JSON line and poll once more.
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    f.write_all(&full_line.as_bytes()[split..]).unwrap();
    drop(f);

    forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths,
        Arc::new(sink.clone()),
        None,
        Some(owner.clone()),
    )
    .await
    .unwrap();
    assert_eq!(sink.take_texts(), vec!["PARTIAL_OK"]);
    assert_eq!(*owner.seen.lock().unwrap(), vec!["m-partial"]);
    let expected_all = format!("{initial}{full_line}");
    assert_eq!(owner.digest(), Some(sha256_of(expected_all.as_bytes())));
    let final_state = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_state.transcript_cursor, expected_all.len() as i64);

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn shrink_and_atomic_rename_replacement_reset_without_replay_and_revoke_model_owner() {
    // 1. Shrink (truncation)
    {
        let (store, session, paths, sink, dir) = setup_forwarder("shrink-reset").await;
        let transcript = paths.bridge_dir.join("transcript.jsonl");
        let orig = format!(
            "{}{}",
            make_large_prefix(12),
            assistant_line("m-orig", "claude-sonnet-4-5", "ORIG_REPLY", 20)
        );
        std::fs::write(&transcript, &orig).unwrap();

        let owner = ModelOwner::capture(&transcript);
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone()),
        )
        .await
        .unwrap();
        assert_eq!(sink.take_texts(), vec!["ORIG_REPLY"]);
        assert!(!owner.revoked.load(Ordering::SeqCst));

        let repo = ClaudeRuntimeStateRepo::new(&store);
        let before_state = repo.find_by_runtime_id(&session).await.unwrap().unwrap();
        assert_eq!(before_state.transcript_cursor, orig.len() as i64);

        // Truncate to shorter content containing an older assistant row that must NOT replay.
        let truncated = assistant_line("m-trunc-old", "claude-haiku-4-5", "NO_REPLAY_TRUNC", 10);
        std::fs::write(&transcript, &truncated).unwrap();

        let probe_session = SessionId("s_shrink_probe".to_string());
        let direct_reset = read_transcript_records_bounded(
            &probe_session,
            &transcript,
            before_state.transcript_cursor,
            before_state.transcript_file_id.as_deref(),
            Some(orig.len() as u64),
            true,
            262_144,
            256,
        )
        .unwrap();
        assert!(direct_reset.reset);
        assert!(direct_reset.values.is_empty());
        assert_eq!(direct_reset.cursor, truncated.len() as i64);

        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone()),
        )
        .await
        .unwrap();
        assert!(
            sink.take_all().is_empty(),
            "truncation reset must not replay historical rows"
        );
        assert!(
            owner.revoked.load(Ordering::SeqCst),
            "truncation must revoke stale model checkpoint"
        );
        assert!(owner.checkpoint_clone().is_none());

        // Subsequent append after reset tails cleanly.
        let post_shrink = assistant_line("m-post-shrink", "claude-opus-4-6", "POST_SHRINK_OK", 10);
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        f.write_all(post_shrink.as_bytes()).unwrap();
        drop(f);

        forward_once_with_observations(store, session, paths, Arc::new(sink.clone()), None, None)
            .await
            .unwrap();
        assert_eq!(sink.take_texts(), vec!["POST_SHRINK_OK"]);

        std::fs::remove_dir_all(dir).unwrap();
    }

    // 2. Atomic-rename replacement (new inode, strictly longer length)
    {
        let (store, session, paths, sink, dir) = setup_forwarder("rename-reset").await;
        let transcript = paths.bridge_dir.join("transcript.jsonl");
        let tmp = paths.bridge_dir.join("transcript.jsonl.tmp");
        let orig = make_large_prefix(12);
        std::fs::write(&transcript, &orig).unwrap();

        let owner = ModelOwner::capture(&transcript);
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone()),
        )
        .await
        .unwrap();
        assert!(sink.take_all().is_empty());

        let repo = ClaudeRuntimeStateRepo::new(&store);
        let before_state = repo.find_by_runtime_id(&session).await.unwrap().unwrap();

        let replacement = format!(
            "{}{}",
            orig,
            assistant_line(
                "m-replaced-hist",
                "claude-sonnet-4-5",
                "NO_REPLAY_REPLACE",
                20
            )
        );
        std::fs::write(&tmp, &replacement).unwrap();
        std::fs::rename(&tmp, &transcript).unwrap();

        let probe_session = SessionId("s_rename_probe".to_string());
        let direct_reset = read_transcript_records_bounded(
            &probe_session,
            &transcript,
            before_state.transcript_cursor,
            before_state.transcript_file_id.as_deref(),
            Some(orig.len() as u64),
            true,
            262_144,
            256,
        )
        .unwrap();
        assert!(direct_reset.reset);
        assert!(direct_reset.values.is_empty());
        assert_eq!(direct_reset.cursor, replacement.len() as i64);

        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone()),
        )
        .await
        .unwrap();
        assert!(
            sink.take_all().is_empty(),
            "atomic replacement reset must not replay old or replaced rows"
        );
        assert!(
            owner.revoked.load(Ordering::SeqCst),
            "atomic rename replacement must revoke stale model checkpoint"
        );

        let post_replace =
            assistant_line("m-post-replace", "claude-opus-4-6", "POST_REPLACE_OK", 10);
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        f.write_all(post_replace.as_bytes()).unwrap();
        drop(f);

        forward_once_with_observations(store, session, paths, Arc::new(sink.clone()), None, None)
            .await
            .unwrap();
        assert_eq!(sink.take_texts(), vec!["POST_REPLACE_OK"]);

        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn resumed_nonzero_display_floor_seeds_edge_anchor_and_detects_head_and_tail_rewrites() {
    for mode in ["head_rewrite", "boundary_tail_rewrite"] {
        let dir = temp_dir(&format!("r3-nonzero-{mode}"));
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let session = SessionId(format!("s_r3_{mode}"));
        let paths = ClaudeNativeBridgePaths::new(&dir, &session);
        write_launch_settings(&paths, mode, "default", "/usr/bin/nexus").unwrap();
        let transcript = paths.bridge_dir.join("transcript.jsonl");
        let launch_cwd = dir.join("cwd");
        std::fs::create_dir_all(&launch_cwd).unwrap();

        let mut initial = make_large_prefix(12);
        initial.push_str(&assistant_line(
            "m-hist",
            "claude-sonnet-4-5",
            "HISTORICAL_NEVER_REPLAY",
            20,
        ));
        std::fs::write(&transcript, &initial).unwrap();
        let initial_eof = initial.len() as u64;
        let live_fid = file_identity(&std::fs::symlink_metadata(&transcript).unwrap());

        ClaudeRuntimeStateRepo::new(&store)
            .upsert_launch_with_initial_cursors(
                ClaudeRuntimeLaunch {
                    runtime_id: session.clone(),
                    bridge_dir: paths.bridge_dir.clone(),
                    claude_session_id: Some("native".to_string()),
                    launch_cwd,
                    transcript_path: Some(transcript.clone()),
                    bridge_pid: None,
                    hook_pids_json: None,
                },
                ClaudeRuntimeInitialCursors {
                    hook_cursor: 0,
                    hook_file_id: None,
                    transcript_cursor: initial_eof as i64,
                    transcript_file_id: Some(live_fid.clone()),
                    message_delta_cursor: 0,
                    message_delta_file_id: None,
                },
            )
            .await
            .unwrap();
        let sink = CaptureSink::default();

        // Resumed forwarder poll at nonzero EOF (`effective_start == initial_eof > 0`) seeds
        // `edge_anchor` cleanly and emits nothing.
        let probe_session = SessionId(format!("s_r3_probe_{mode}"));
        let p1 = read_transcript_records_bounded(
            &probe_session,
            &transcript,
            initial_eof as i64,
            Some(&live_fid),
            None,
            false,
            262_144,
            256,
        )
        .unwrap();
        assert!(p1.unchanged);
        assert!(!p1.reset);
        assert!(p1.source.is_none());

        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        assert!(sink.take_all().is_empty());

        // Second unchanged poll at nonzero EOF stat-skips with zero transcript opens or reads.
        let probe_before = transcript_read_metrics(&probe_session);
        let p2 = read_transcript_records_bounded(
            &probe_session,
            &transcript,
            initial_eof as i64,
            Some(&live_fid),
            None,
            false,
            262_144,
            256,
        )
        .unwrap();
        let probe_delta = transcript_read_metrics(&probe_session).saturating_sub(probe_before);
        assert!(p2.unchanged);
        assert!(p2.source.is_none());
        assert!(!p2.reset);
        assert_eq!(
            p2.read_metrics,
            TranscriptReadMetrics {
                file_opens: 0,
                bytes_read: 0,
            },
            "{mode}: unchanged poll at nonzero EOF must perform 0 opens and read 0 bytes"
        );
        assert_eq!(
            probe_delta,
            TranscriptReadMetrics {
                file_opens: 0,
                bytes_read: 0,
            },
            "{mode}: session-scoped read counter must stay at 0 on unchanged nonzero-EOF poll"
        );

        let fwd_before = transcript_read_metrics(&session);
        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        let fwd_delta = transcript_read_metrics(&session).saturating_sub(fwd_before);
        assert!(sink.take_all().is_empty());
        assert_eq!(
            fwd_delta,
            TranscriptReadMetrics {
                file_opens: 0,
                bytes_read: 0,
            },
            "{mode}: second forward_once poll at nonzero EOF must perform 0 opens and read 0 bytes"
        );

        // Perform same-inode rewrite (head offset 0..4096 or boundary-tail right before floor) + append.
        let mutate_at = match mode {
            "head_rewrite" => 128usize,
            "boundary_tail_rewrite" => (initial_eof as usize) - 64,
            _ => unreachable!(),
        };
        let orig_byte = initial.as_bytes()[mutate_at];
        let flipped = if orig_byte == b'u' { b'v' } else { b'u' };
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(&transcript)
            .unwrap();
        f.seek(SeekFrom::Start(mutate_at as u64)).unwrap();
        f.write_all(&[flipped]).unwrap();
        f.seek(SeekFrom::End(0)).unwrap();
        let after_rewrite =
            assistant_line("m-after-rw", "claude-opus-4-6", "AFTER_REWRITE_ROW", 10);
        f.write_all(after_rewrite.as_bytes()).unwrap();
        drop(f);

        // Both direct reader and full forwarder synchronously detect the rewrite via the seeded
        // `edge_anchor`, return `reset: true`, and replay zero historical rows.
        let p3 = read_transcript_records_bounded(
            &probe_session,
            &transcript,
            initial_eof as i64,
            Some(&live_fid),
            None,
            false,
            262_144,
            256,
        )
        .unwrap();
        assert!(
            p3.reset,
            "{mode}: seeded edge_anchor must trigger reset: true"
        );
        assert!(p3.values.is_empty());
        assert_eq!(p3.cursor, (initial.len() + after_rewrite.len()) as i64);

        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        assert!(
            sink.take_all().is_empty(),
            "{mode}: reset pass must not replay historical or tampered rows"
        );
        let reset_state = ClaudeRuntimeStateRepo::new(&store)
            .find_by_runtime_id(&session)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reset_state.transcript_cursor,
            (initial.len() + after_rewrite.len()) as i64
        );

        // Clean post-reset tailing emits only newly appended rows.
        let clean_post = assistant_line("m-clean", "claude-opus-4-6", "POST_RESET_CLEAN", 10);
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        f.write_all(clean_post.as_bytes()).unwrap();
        drop(f);

        forward_once(store, session, paths, Arc::new(sink.clone()))
            .await
            .unwrap();
        assert_eq!(sink.take_texts(), vec!["POST_RESET_CLEAN"]);

        std::fs::remove_dir_all(dir).unwrap();
    }

    // Also cover resumed nonzero floor when new bytes are already appended before the first poll:
    // `display_needs_read` seeds `edge_anchor` from the exact opened `ClaudeTranscriptRead` handle.
    let dir = temp_dir("r3-nonzero-with-pending-delta");
    let path = dir.join("transcript.jsonl");
    let initial = make_large_prefix(12);
    let floor = initial.len() as u64;
    let delta = assistant_line("m-resumed-delta", "claude-opus-4-6", "RESUMED_DELTA", 10);
    std::fs::write(&path, format!("{initial}{delta}")).unwrap();
    let fid = file_identity(&std::fs::symlink_metadata(&path).unwrap());

    let probe = SessionId("s_r3_delta_probe".to_string());
    let first = read_transcript_records_bounded(
        &probe,
        &path,
        floor as i64,
        Some(&fid),
        None,
        false,
        262_144,
        256,
    )
    .unwrap();
    assert!(!first.reset);
    assert!(!first.unchanged);
    assert_eq!(first.values.len(), 1);
    assert_eq!(first.cursor, (initial.len() + delta.len()) as i64);

    let unchanged = read_transcript_records_bounded(
        &probe,
        &path,
        first.cursor,
        first.file_id.as_deref(),
        None,
        false,
        262_144,
        256,
    )
    .unwrap();
    assert!(unchanged.unchanged);
    assert!(unchanged.source.is_none());

    // Mutate head on same inode + append -> seeded edge_anchor detects it synchronously.
    let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(128)).unwrap();
    let byte = if initial.as_bytes()[128] == b'u' {
        b'v'
    } else {
        b'u'
    };
    f.write_all(&[byte]).unwrap();
    f.seek(SeekFrom::End(0)).unwrap();
    f.write_all(assistant_line("m-after", "claude-opus-4-6", "AFTER", 10).as_bytes())
        .unwrap();
    drop(f);

    let detected = read_transcript_records_bounded(
        &probe,
        &path,
        first.cursor,
        first.file_id.as_deref(),
        None,
        false,
        262_144,
        256,
    )
    .unwrap();
    assert!(detected.reset);
    assert!(detected.values.is_empty());

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn transcript_file_watcher_wakes_on_append_and_atomic_rename_and_degrades_when_missing() {
    let dir = temp_dir("watcher");
    let path = dir.join("transcript.jsonl");
    std::fs::write(&path, b"{\"type\":\"user\"}\n").unwrap();

    // Missing parent directory degrades gracefully without erroring or spinning.
    let missing = dir
        .join("does_not_exist")
        .join("nested")
        .join("transcript.jsonl");
    let mut missing_watcher = TranscriptFileWatcher::new(&missing);
    assert!(!missing_watcher.is_armed());
    assert!(
        tokio::time::timeout(Duration::from_millis(40), missing_watcher.wait())
            .await
            .is_err(),
        "missing path watcher should pend cleanly for fallback timer"
    );

    let mut watcher = TranscriptFileWatcher::new(&path);
    #[cfg(target_os = "linux")]
    {
        assert!(watcher.is_armed());

        // 1. Append wakes well before a 5s fallback timeout.
        let append_path = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&append_path)
                .unwrap();
            f.write_all(b"{\"type\":\"assistant\"}\n").unwrap();
        });
        let t0 = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), watcher.wait())
            .await
            .expect("inotify watcher must wake promptly on append");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "append wake took {:?}",
            t0.elapsed()
        );

        // 2. Atomic-rename replacement wakes well before a 5s fallback timeout.
        let tmp_path = dir.join("transcript.jsonl.tmp");
        let target_path = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            std::fs::write(&tmp_path, b"{\"type\":\"user\",\"replaced\":true}\n").unwrap();
            std::fs::rename(&tmp_path, &target_path).unwrap();
        });
        let t1 = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), watcher.wait())
            .await
            .expect("inotify watcher must wake promptly on atomic rename replacement");
        assert!(
            t1.elapsed() < Duration::from_secs(2),
            "rename wake took {:?}",
            t1.elapsed()
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(!watcher.is_armed());
    }

    std::fs::remove_dir_all(dir).unwrap();
}
