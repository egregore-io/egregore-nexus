//! Per-pass work of the Claude native forwarder must not grow with the size of the files it tails.
//!
//! Fake harness: synthetic transcript and hook logs on local disk, an in-memory store, and an
//! in-test model owner that mirrors the daemon's continuity contract. No vendor CLI is run.
//! Bytes read are measured with `/proc/self/io` (`rchar`), so every test in this binary holds
//! one process-wide lock while it measures.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::forwarder::{
    forward_once, forward_once_with_observations, ClaudeHookObservationSink,
};
use nexus_harness_claude::native::model_reporting::{
    ClaudeResponseModel, ClaudeTranscriptCheckpoint, ClaudeTranscriptRead,
};
use nexus_harness_claude::native::transcript::ClaudeHookRecord;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::Store;
use serde_json::json;

static MEASURE: Mutex<()> = Mutex::new(());
const MIB: u64 = 1024 * 1024;

fn rchar() -> u64 {
    let io = std::fs::read_to_string("/proc/self/io").expect("/proc/self/io");
    io.lines()
        .find_map(|line| line.strip_prefix("rchar:"))
        .map(|value| value.trim().parse().unwrap())
        .expect("rchar")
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
    fn take(&self) -> Vec<(AgentUpdateKind, String)> {
        self.events
            .lock()
            .unwrap()
            .drain(..)
            .filter_map(|event| match event {
                WsEvent::AgentUpdate { kind, data, .. } => {
                    Some((kind, data["text"].as_str().unwrap_or_default().to_string()))
                }
                _ => None,
            })
            .collect()
    }
}

/// Mirrors the daemon owner: admits model records after its floor, verifies continuity with the
/// retained checkpoint, and revokes on any loss of source authority.
struct ModelOwner {
    floor: Mutex<u64>,
    checkpoint: Mutex<Option<ClaudeTranscriptCheckpoint>>,
    revoked: AtomicBool,
    seen: Mutex<Vec<String>>,
}

impl ModelOwner {
    fn new(path: &Path) -> Arc<Self> {
        let checkpoint = ClaudeTranscriptCheckpoint::capture(path).unwrap();
        Arc::new(Self {
            floor: Mutex::new(checkpoint.byte_floor()),
            checkpoint: Mutex::new(Some(checkpoint)),
            revoked: AtomicBool::new(false),
            seen: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl ClaudeHookObservationSink for ModelOwner {
    fn observe_hooks(&self, _: &[ClaudeHookRecord], _: Option<u64>, _: bool) {}
    fn model_byte_floor(&self, path: &Path) -> Option<u64> {
        let checkpoint = self.checkpoint.lock().unwrap();
        checkpoint
            .as_ref()
            .filter(|checkpoint| checkpoint.matches_path(path))
            .map(|_| *self.floor.lock().unwrap())
    }
    fn observe_models(
        &self,
        _: &Path,
        records: &[(ClaudeResponseModel, u64)],
        source: Option<&ClaudeTranscriptRead>,
        _: bool,
    ) {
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

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-claude-bounded-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn setup(label: &str) -> (Arc<Store>, SessionId, ClaudeNativeBridgePaths, CaptureSink) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(format!("s_{label}"));
    let paths = ClaudeNativeBridgePaths::new(&temp_dir(label), &session);
    write_launch_settings(&paths, label, "default", "/usr/bin/nexus").unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: temp_dir(&format!("{label}-cwd")),
            transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    (store, session, paths, CaptureSink::default())
}

fn assistant(id: &str, text: &str) -> String {
    json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": id,
            "model": "claude-fixture",
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn"
        }
    })
    .to_string()
}

fn prompt(text: &str) -> String {
    json!({
        "event": "UserPromptSubmit",
        "payload": {"hook_event_name": "UserPromptSubmit", "session_id": "native", "prompt": text}
    })
    .to_string()
}

/// Write about `bytes` of newline-delimited `record(i)` lines.
fn write_jsonl(path: &Path, bytes: u64, record: impl Fn(usize) -> String) {
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    let (mut written, mut i) = (0u64, 0usize);
    while written < bytes {
        let line = record(i);
        out.write_all(line.as_bytes()).unwrap();
        out.write_all(b"\n").unwrap();
        written += line.len() as u64 + 1;
        i += 1;
    }
    out.flush().unwrap();
}

fn append_line(path: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(line.as_bytes()).unwrap();
    file.write_all(b"\n").unwrap();
}

fn len(path: &Path) -> i64 {
    std::fs::metadata(path).unwrap().len() as i64
}

struct Passes {
    attach: u64,
    attach_ms: f64,
    idle: u64,
    idle_ms: f64,
    non_model_append: u64,
    non_model_append_ms: f64,
    model_append: u64,
    model_append_ms: f64,
}

/// One runtime re-attached to an existing long session: cursors and model floor at EOF, then an
/// idle pass, then a non-model append, then a model-observation append (which triggers the
/// synchronous pre-emission full-prefix verification barrier).
async fn measure(label: &str, transcript_bytes: u64, hook_bytes: u64) -> Passes {
    let (store, session, paths, sink) = setup(label).await;
    let transcript = paths.bridge_dir.join("native.jsonl");
    let pad = "x".repeat(1800);
    write_jsonl(&transcript, transcript_bytes, |i| {
        assistant(&format!("old-{i}"), &pad)
    });
    let hook_pad = "y".repeat(900);
    write_jsonl(&paths.hook_log_path, hook_bytes, |i| {
        prompt(&format!("old prompt {i} {hook_pad}"))
    });
    append_line(
        &paths.hook_log_path,
        &json!({"event":"SessionStart","session_id":"native","transcript_path":transcript})
            .to_string(),
    );
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "native", Some(transcript.clone()))
        .await
        .unwrap();
    repo.set_transcript_path_and_cursor(&session, transcript.clone(), len(&transcript))
        .await
        .unwrap();
    repo.set_cursors(&session, Some(len(&paths.hook_log_path)), None, None)
        .await
        .unwrap();
    let owner = ModelOwner::new(&transcript);
    let pass = || {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
    };

    let t0 = std::time::Instant::now();
    let before = rchar();
    pass().await.unwrap();
    let attach = rchar() - before;
    let attach_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(sink.take().is_empty(), "{label}: re-attach replays nothing");

    let t0 = std::time::Instant::now();
    let before = rchar();
    pass().await.unwrap();
    let idle = rchar() - before;
    let idle_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(sink.take().is_empty(), "{label}: idle pass emits nothing");

    append_line(
        &transcript,
        &json!({"type":"user","sessionId":"native","uuid":"u-non-model","message":{"role":"user","content":"non-model row"}}).to_string(),
    );
    let t0 = std::time::Instant::now();
    let before = rchar();
    pass().await.unwrap();
    let non_model_append = rchar() - before;
    let non_model_append_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(
        owner.seen.lock().unwrap().is_empty(),
        "{label}: non-model append emits no model observation"
    );

    append_line(&paths.hook_log_path, &prompt("fresh prompt"));
    append_line(&transcript, &assistant("fresh-msg", "fresh reply"));
    let t0 = std::time::Instant::now();
    let before = rchar();
    pass().await.unwrap();
    let model_append = rchar() - before;
    let model_append_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let events = sink.take();
    assert!(
        events.contains(&(AgentUpdateKind::UserInput, "fresh prompt".into())),
        "{label}: appended prompt forwarded: {events:?}"
    );
    assert!(
        events.contains(&(AgentUpdateKind::Text, "fresh reply".into())),
        "{label}: appended reply forwarded: {events:?}"
    );
    assert!(
        !owner.revoked.load(Ordering::SeqCst),
        "{label}: model source kept"
    );
    assert_eq!(*owner.seen.lock().unwrap(), vec!["fresh-msg".to_string()]);
    Passes {
        attach,
        attach_ms,
        idle,
        idle_ms,
        non_model_append,
        non_model_append_ms,
        model_append,
        model_append_ms,
    }
}

#[tokio::test]
async fn per_pass_bytes_read_do_not_grow_with_transcript_or_hook_log_size() {
    let _measure = MEASURE.lock().unwrap_or_else(|e| e.into_inner());
    let small = measure("small", MIB, MIB / 2).await;
    let large = measure("large", 48 * MIB, 16 * MIB).await;
    eprintln!(
        "bytes+ms per pass: small attach={}B ({:.2}ms) idle={}B ({:.2}ms) non_model_append={}B ({:.2}ms) model_append={}B ({:.2}ms); large attach={}B ({:.2}ms) idle={}B ({:.2}ms) non_model_append={}B ({:.2}ms) model_append={}B ({:.2}ms)",
        small.attach,
        small.attach_ms,
        small.idle,
        small.idle_ms,
        small.non_model_append,
        small.non_model_append_ms,
        small.model_append,
        small.model_append_ms,
        large.attach,
        large.attach_ms,
        large.idle,
        large.idle_ms,
        large.non_model_append,
        large.non_model_append_ms,
        large.model_append,
        large.model_append_ms,
    );
    assert!(
        large.attach < 2 * MIB,
        "attach pass read {} bytes",
        large.attach
    );
    assert!(
        large.idle < 256 * 1024,
        "idle pass read {} bytes",
        large.idle
    );
    assert!(
        large.non_model_append < 2 * MIB,
        "non-model append pass read {} bytes",
        large.non_model_append
    );
    assert!(
        large.non_model_append <= small.non_model_append + MIB,
        "non-model append pass grows with file size: small {} large {}",
        small.non_model_append,
        large.non_model_append
    );
    assert!(
        large.model_append < 2 * MIB,
        "model-observation append pass read {} bytes (must stay O(1) bounded)",
        large.model_append
    );
    assert!(
        large.model_append <= small.model_append + MIB,
        "model-observation append pass grows with file size: small {} large {}",
        small.model_append,
        large.model_append
    );
}

#[tokio::test]
async fn a_large_backlog_is_forwarded_in_bounded_passes_exactly_once_and_in_order() {
    let _measure = MEASURE.lock().unwrap_or_else(|e| e.into_inner());
    let (store, session, paths, sink) = setup("backlog").await;
    std::fs::write(&paths.hook_log_path, "").unwrap();
    let pad = "z".repeat(900);
    let backlog = 3000;
    let mut text = String::new();
    for i in 0..backlog {
        text.push_str(&prompt(&format!("backlog {i} {pad}")));
        text.push('\n');
    }
    std::fs::OpenOptions::new()
        .append(true)
        .open(&paths.hook_log_path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
    let mut forwarded = Vec::new();
    let mut passes = 0;
    while forwarded.len() < backlog && passes < 100 {
        let before = rchar();
        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        let read = rchar() - before;
        let events = sink.take();
        assert!(
            events.len() <= 512,
            "one pass forwarded {} records",
            events.len()
        );
        assert!(read < 2 * MIB, "one pass read {read} bytes");
        forwarded.extend(events.into_iter().map(|(_, text)| text));
        passes += 1;
    }
    assert!(passes > 1, "a 3 MB backlog is not forwarded in one pass");
    let expected: Vec<String> = (0..backlog).map(|i| format!("backlog {i} {pad}")).collect();
    assert_eq!(forwarded, expected);
    forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert!(sink.take().is_empty());
}

#[tokio::test]
async fn a_replaced_or_truncated_hook_log_is_resynced_once_from_its_start() {
    let (store, session, paths, sink) = setup("hook-resync").await;
    let pass = || {
        forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
    };
    let prompts = |events: Vec<(AgentUpdateKind, String)>| -> Vec<String> {
        events
            .into_iter()
            .filter(|(kind, _)| *kind == AgentUpdateKind::UserInput)
            .map(|(_, text)| text)
            .collect()
    };
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n{}\n",
            prompt("one"),
            prompt("two"),
            prompt("three")
        ),
    )
    .unwrap();
    pass().await.unwrap();
    assert_eq!(prompts(sink.take()), ["one", "two", "three"]);

    // Replaced by a new, shorter file.
    std::fs::rename(&paths.hook_log_path, paths.bridge_dir.join("hooks.old")).unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!("{}\n", prompt("after replace")),
    )
    .unwrap();
    pass().await.unwrap();
    assert_eq!(prompts(sink.take()), ["after replace"]);
    pass().await.unwrap();
    assert!(sink.take().is_empty(), "resync happens once");

    // Replaced by a new file longer than the old cursor: still read from its start.
    std::fs::rename(&paths.hook_log_path, paths.bridge_dir.join("hooks.old2")).unwrap();
    let longer: Vec<String> = (0..6)
        .map(|i| format!("longer {i} {}", "w".repeat(64)))
        .collect();
    std::fs::write(
        &paths.hook_log_path,
        longer
            .iter()
            .map(|text| prompt(text) + "\n")
            .collect::<String>(),
    )
    .unwrap();
    pass().await.unwrap();
    assert_eq!(prompts(sink.take()), longer);

    // Truncated in place, then rewritten shorter.
    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&paths.hook_log_path)
        .unwrap()
        .write_all(format!("{}\n", prompt("after truncate")).as_bytes())
        .unwrap();
    pass().await.unwrap();
    assert_eq!(prompts(sink.take()), ["after truncate"]);
    pass().await.unwrap();
    assert!(sink.take().is_empty(), "resync happens once");
}

#[tokio::test]
async fn a_replaced_transcript_resyncs_to_its_end_and_loses_model_source_authority() {
    let (store, session, paths, sink) = setup("transcript-resync").await;
    let transcript = paths.bridge_dir.join("native.jsonl");
    std::fs::write(
        &transcript,
        format!(
            "{}\n{}\n",
            assistant("a", "old one"),
            assistant("b", "old two")
        ),
    )
    .unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({"event":"SessionStart","session_id":"native","transcript_path":transcript})
        ),
    )
    .unwrap();
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "native", Some(transcript.clone()))
        .await
        .unwrap();
    repo.set_transcript_path_and_cursor(&session, transcript.clone(), len(&transcript))
        .await
        .unwrap();
    let owner = ModelOwner::new(&transcript);
    let pass = || {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
    };
    pass().await.unwrap();
    sink.take();

    std::fs::rename(&transcript, paths.bridge_dir.join("native.old")).unwrap();
    std::fs::write(
        &transcript,
        format!(
            "{}\n{}\n{}\n",
            assistant("c", "replaced one"),
            assistant("d", "replaced two"),
            assistant("e", "replaced three")
        ),
    )
    .unwrap();
    pass().await.unwrap();
    let texts: Vec<String> = sink.take().into_iter().map(|(_, text)| text).collect();
    assert!(
        texts.iter().all(|text| !text.starts_with("replaced")),
        "a replacement's existing content is not replayed: {texts:?}"
    );
    assert!(
        owner.revoked.load(Ordering::SeqCst),
        "replacement is loss of model source"
    );

    append_line(&transcript, &assistant("f", "after replace"));
    pass().await.unwrap();
    let texts: Vec<String> = sink
        .take()
        .into_iter()
        .filter(|(kind, _)| *kind == AgentUpdateKind::Text)
        .map(|(_, text)| text)
        .collect();
    assert_eq!(texts, ["after replace"]);
}

#[tokio::test]
async fn unseeded_reattach_with_no_state_row_seeds_existing_logs_to_eof_without_replaying_history()
{
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_reattach_no_state".into());
    let paths = ClaudeNativeBridgePaths::new(&temp_dir("reattach-no-state"), &session);
    write_launch_settings(&paths, "reattach", "default", "/usr/bin/nexus").unwrap();
    let sink = CaptureSink::default();

    // Simulate a rebooted daemon where claude_runtime_state is empty (no row yet) while the
    // on-disk hook and message_delta logs already hold historical turns.
    let mut old_hooks = String::new();
    for i in 0..50 {
        old_hooks.push_str(&prompt(&format!("historical prompt {i}")));
        old_hooks.push('\n');
    }
    std::fs::write(&paths.hook_log_path, &old_hooks).unwrap();
    std::fs::write(
        &paths.message_delta_log_path,
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","session_id":"native","delta":"old delta"}}"#,
    )
    .unwrap();

    // First pass with no state row must seed cursors to EOF and emit zero historical events.
    forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert!(
        sink.take().is_empty(),
        "reattach without sidecar row must not replay historical prompts or deltas"
    );

    // Subsequent appended input after reattach forwards normally.
    append_line(&paths.hook_log_path, &prompt("live after reboot"));
    forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    let events = sink.take();
    assert_eq!(
        events,
        vec![(AgentUpdateKind::UserInput, "live after reboot".into())]
    );
}

#[tokio::test]
async fn multi_turn_hook_pass_preserves_interleaved_user_input_and_stop_order() {
    let (store, session, paths, sink) = setup("interleave").await;
    let stop = |id: &str| {
        json!({
            "event": "Stop",
            "payload": {"hook_event_name": "Stop", "session_id": "native", "prompt_id": id, "reason": "end_turn"}
        })
        .to_string()
    };
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n{}\n{}\n{}\n",
            prompt("turn 1"),
            stop("p1"),
            prompt("turn 2"),
            stop("p2"),
        ),
    )
    .unwrap();

    forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    let kinds: Vec<AgentUpdateKind> = sink.take().into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::TurnEnd,
            AgentUpdateKind::UserInput,
            AgentUpdateKind::TurnEnd,
        ]
    );
}

#[derive(Default)]
struct LaggingModelFloor(std::sync::atomic::AtomicU64);

#[async_trait]
impl ClaudeHookObservationSink for LaggingModelFloor {
    fn observe_hooks(&self, _: &[ClaudeHookRecord], _: Option<u64>, _: bool) {}
    fn model_byte_floor(&self, _: &Path) -> Option<u64> {
        Some(self.0.load(Ordering::SeqCst))
    }
    fn observe_models(
        &self,
        _: &Path,
        records: &[(ClaudeResponseModel, u64)],
        _: Option<&ClaudeTranscriptRead>,
        _: bool,
    ) {
        for (_, offset) in records {
            self.0.fetch_max(*offset, Ordering::SeqCst);
        }
    }
}

async fn run_non_model_256k_boundary_backlog(with_observer: bool) {
    let label = if with_observer {
        "r1-lagging-observer"
    } else {
        "r1-display-mirror"
    };
    let (store, session, paths, sink) = setup(label).await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, "").unwrap();
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "native", Some(transcript.clone()))
        .await
        .unwrap();

    // 80 valid user/non-model rows each exactly 4096 bytes (64 rows = exact 256 KiB page),
    // followed by one assistant/model text row.
    let mut rows = String::new();
    for i in 0..80 {
        let mut row = json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": ""}
        });
        let base = row.to_string().len() + 1;
        row["message"]["content"] = json!("x".repeat(4096 - base));
        let line = row.to_string();
        assert_eq!(line.len() + 1, 4096);
        rows.push_str(&line);
        rows.push('\n');
    }
    rows.push_str(&assistant("tail-response", "TAIL_REPLY"));
    rows.push('\n');
    std::fs::write(&transcript, &rows).unwrap();

    let observer = Arc::new(LaggingModelFloor::default());
    let mut cursors = Vec::new();
    for _ in 0..8 {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            with_observer.then(|| observer.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
        cursors.push(
            repo.find_by_runtime_id(&session)
                .await
                .unwrap()
                .unwrap()
                .transcript_cursor,
        );
    }
    let texts: Vec<String> = sink
        .take()
        .into_iter()
        .filter_map(|(kind, text)| (kind == AgentUpdateKind::Text).then_some(text))
        .collect();
    assert_eq!(
        texts,
        vec!["TAIL_REPLY"],
        "bounded passes must reach tail reply despite lagging model floor (cursors={cursors:?})"
    );
    assert_eq!(*cursors.last().unwrap(), rows.len() as i64);
}

#[tokio::test]
async fn display_only_256k_boundary_backlog_reaches_tail_mirror() {
    run_non_model_256k_boundary_backlog(false).await;
}

#[tokio::test]
async fn lagging_model_floor_does_not_pin_display_at_256k_page_boundary() {
    run_non_model_256k_boundary_backlog(true).await;
}

#[tokio::test]
async fn advancing_model_owner_scans_across_256k_non_model_page_and_delivers_model() {
    let (store, session, paths, sink) = setup("r1-advancing-owner").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    std::fs::write(&transcript, "").unwrap();
    let repo = ClaudeRuntimeStateRepo::new(&store);
    repo.set_claude_session(&session, "native", Some(transcript.clone()))
        .await
        .unwrap();

    // Capture checkpoint at byte 0 before appending 80 non-model 4096-byte rows + 1 assistant row.
    let owner = ModelOwner::new(&transcript);
    let mut rows = String::new();
    for i in 0..80 {
        let mut row = json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": ""}
        });
        let base = row.to_string().len() + 1;
        row["message"]["content"] = json!("x".repeat(4096 - base));
        let line = row.to_string();
        assert_eq!(line.len() + 1, 4096);
        rows.push_str(&line);
        rows.push('\n');
    }
    rows.push_str(&assistant("tail-model-msg", "TAIL_MODEL_REPLY"));
    rows.push('\n');
    std::fs::write(&transcript, &rows).unwrap();

    for _ in 0..4 {
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            Some(owner.clone() as Arc<dyn ClaudeHookObservationSink>),
        )
        .await
        .unwrap();
    }
    let texts: Vec<String> = sink
        .take()
        .into_iter()
        .filter_map(|(kind, text)| (kind == AgentUpdateKind::Text).then_some(text))
        .collect();
    assert_eq!(texts, vec!["TAIL_MODEL_REPLY"]);
    assert!(!owner.revoked.load(Ordering::SeqCst));
    assert_eq!(
        *owner.seen.lock().unwrap(),
        vec!["tail-model-msg".to_string()]
    );
    assert_eq!(*owner.floor.lock().unwrap(), rows.len() as u64);
}

#[test]
fn open_tail_rejects_same_inode_in_place_prefix_and_tail_rewrites() {
    let dir = temp_dir("r2-continuity");
    let path = dir.join("transcript.jsonl");

    // Small file (<= 4 KiB): exact prefix rewrite on same inode.
    std::fs::write(&path, b"old record\n").unwrap();
    let original = ClaudeTranscriptRead::open(&path).unwrap();
    let checkpoint = original.checkpoint();

    // Genuine append mirror must continue.
    std::fs::write(&path, b"old record\nnew record\n").unwrap();
    assert!(
        ClaudeTranscriptRead::open_tail(&path, checkpoint.byte_floor(), 262_144)
            .unwrap()
            .continues(&checkpoint),
        "genuine append mirror must be accepted by open_tail"
    );

    // Same-inode in-place truncate and regrow with changed historical prefix.
    std::fs::write(&path, b"NEW record\nnew record\n").unwrap();
    let full = ClaudeTranscriptRead::open(&path).unwrap();
    let tail = ClaudeTranscriptRead::open_tail(&path, checkpoint.byte_floor(), 262_144).unwrap();
    assert!(!full.continues(&checkpoint));
    assert!(
        !tail.continues(&checkpoint),
        "open_tail must fail closed on same-inode prefix rewrite"
    );

    // Larger file (> 8 KiB): same first 4 KiB head, but changed bytes near checkpoint tail.
    let large_path = dir.join("large_transcript.jsonl");
    let mut prefix = vec![b'a'; 12 * 1024];
    prefix.push(b'\n');
    std::fs::write(&large_path, &prefix).unwrap();
    let large_cp = ClaudeTranscriptCheckpoint::capture(&large_path).unwrap();

    let mut genuine_append = prefix.clone();
    genuine_append.extend_from_slice(b"appended\n");
    std::fs::write(&large_path, &genuine_append).unwrap();
    assert!(
        ClaudeTranscriptRead::open_tail(&large_path, large_cp.byte_floor(), 262_144)
            .unwrap()
            .continues(&large_cp),
        "genuine append on >8 KiB file must be accepted"
    );

    let mut tail_mutated = genuine_append;
    let mutate_pos = prefix.len() - 64;
    tail_mutated[mutate_pos] = b'Z';
    std::fs::write(&large_path, &tail_mutated).unwrap();
    assert!(
        !ClaudeTranscriptRead::open_tail(&large_path, large_cp.byte_floor(), 262_144)
            .unwrap()
            .continues(&large_cp),
        "open_tail must fail closed when bytes near checkpoint tail are rewritten in place"
    );
}

fn padded_4k_row(mut row: serde_json::Value) -> Vec<u8> {
    row["padding"] = json!("");
    let n = row.to_string().len() + 1;
    row["padding"] = json!("p".repeat(4096 - n));
    let mut out = row.to_string().into_bytes();
    out.push(b'\n');
    assert_eq!(out.len(), 4096);
    out
}

fn four_4k_rows() -> Vec<u8> {
    let mut rows = Vec::new();
    rows.extend(padded_4k_row(json!({
        "type": "user",
        "sessionId": "native",
        "uuid": "u0",
        "message": {"role": "user", "content": "unchanged head"}
    })));
    rows.extend(padded_4k_row(json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "a1",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": "old-response",
            "model": "claude-fixture-a",
            "content": [{"type": "text", "text": "old model response"}]
        }
    })));
    rows.extend(padded_4k_row(json!({
        "type": "user",
        "sessionId": "native",
        "uuid": "u2",
        "message": {"role": "user", "content": "unchanged middle padding"}
    })));
    rows.extend(padded_4k_row(json!({
        "type": "user",
        "sessionId": "native",
        "uuid": "u3",
        "message": {"role": "user", "content": "unchanged checkpoint tail"}
    })));
    rows
}

fn run_interior_rewrite_16k(continuing: bool) {
    let dir = temp_dir(if continuing {
        "r2-interior-continuing"
    } else {
        "r2-interior-capture"
    });
    let path = dir.join("transcript.jsonl");
    let original = four_4k_rows();
    let cp = if continuing {
        std::fs::write(&path, &original[..12_288]).unwrap();
        let initial = ClaudeTranscriptCheckpoint::capture(&path).unwrap();
        let mut writer = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        writer.write_all(&original[12_288..]).unwrap();
        drop(writer);
        let append = ClaudeTranscriptRead::open_tail(&path, initial.byte_floor(), 262_144).unwrap();
        assert!(
            append.continues(&initial),
            "genuine incremental append mirror"
        );
        append.checkpoint_continuing(&initial)
    } else {
        std::fs::write(&path, &original).unwrap();
        ClaudeTranscriptCheckpoint::capture(&path).unwrap()
    };
    assert_eq!(cp.byte_floor(), original.len() as u64);

    // Genuine append mirror must pass.
    let mut with_append = original.clone();
    with_append.extend_from_slice(
        b"{\"type\":\"user\",\"sessionId\":\"native\",\"message\":{\"role\":\"user\",\"content\":\"fresh\"}}\n",
    );
    std::fs::write(&path, &with_append).unwrap();
    assert!(
        ClaudeTranscriptRead::open_tail(&path, cp.byte_floor(), 262_144)
            .unwrap()
            .continues(&cp),
        "genuine append mirror must be accepted"
    );

    // Same-inode truncate/regrow mutating one interior byte outside head 4 KiB and tail 4 KiB.
    let needle = b"claude-fixture-a";
    let pos = with_append
        .windows(needle.len())
        .position(|b| b == needle)
        .unwrap();
    assert!(
        (4096..12_288).contains(&pos),
        "mutation must sit outside both 4 KiB edge regions"
    );
    with_append[pos + needle.len() - 1] = b'b';
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    writer.write_all(&with_append).unwrap();
    drop(writer);
    assert_eq!(&with_append[..4096], &original[..4096]);
    assert_eq!(&with_append[12_288..16_384], &original[12_288..16_384]);

    let full = ClaudeTranscriptRead::open(&path).unwrap();
    let tail = ClaudeTranscriptRead::open_tail(&path, cp.byte_floor(), 262_144).unwrap();
    assert!(
        !full.continues(&cp),
        "full-source continuity must reject interior rewrite"
    );
    assert!(
        tail.continues(&cp),
        "O(1) hot-path edge-sample continuity allows unchanged 4 KiB head/tail until background scrub (continuing={continuing})"
    );
    assert!(
        !cp.verify_full_prefix(),
        "full-prefix verification must reject interior same-inode rewrite (continuing={continuing})"
    );
}

#[test]
fn capture_rejects_interior_rewrite_between_bounded_anchors() {
    run_interior_rewrite_16k(false);
}

#[test]
fn incremental_checkpoint_rejects_interior_rewrite_between_bounded_anchors() {
    run_interior_rewrite_16k(true);
}

#[test]
fn large_multi_block_interior_rewrite_fails_closed_via_bounded_sweep() {
    let dir = temp_dir("r2-large-interior");
    let path = dir.join("transcript.jsonl");
    // 640 KiB (10 full 64 KiB blocks) + partial tail so we exercise the >256 KiB multi-block path.
    let mut original = Vec::with_capacity(650 * 1024);
    for i in 0..160 {
        original.extend(padded_4k_row(json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": format!("row-{i}")}
        })));
    }
    original.extend_from_slice(b"{\"type\":\"user\",\"sessionId\":\"native\",\"message\":{\"role\":\"user\",\"content\":\"tail\"}}\n");
    std::fs::write(&path, &original).unwrap();
    let cp = ClaudeTranscriptCheckpoint::capture(&path).unwrap();

    // Genuine append mirror stays green across multiple consecutive tail checks.
    let mut with_append = original.clone();
    with_append.extend_from_slice(
        b"{\"type\":\"user\",\"sessionId\":\"native\",\"message\":{\"role\":\"user\",\"content\":\"fresh\"}}\n",
    );
    std::fs::write(&path, &with_append).unwrap();
    for pass in 0..8 {
        assert!(
            ClaudeTranscriptRead::open_tail(&path, cp.byte_floor(), 262_144)
                .unwrap()
                .continues(&cp),
            "genuine append mirror must stay green on sweep pass {pass}"
        );
    }
    assert!(
        cp.verify_full_prefix(),
        "genuine append mirror must pass full-prefix verification"
    );

    // Mutate one byte in block 4 (around 280 KiB, far from both head 64 KiB and tail 64 KiB)
    // on the same inode.
    let mutate_pos = 4 * 64 * 1024 + 1234;
    let mut mutated = with_append;
    mutated[mutate_pos] = if mutated[mutate_pos] == b'p' {
        b'q'
    } else {
        b'p'
    };
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    writer.write_all(&mutated).unwrap();
    drop(writer);

    // Off-hot-path full-prefix barrier must reject interior mutation above 256 KiB immediately,
    // while O(1) hot-path edge-sample `continues` avoids reading 688 MB on every append.
    assert!(
        !cp.verify_full_prefix(),
        "full-prefix verification must immediately reject interior rewrite at offset {mutate_pos}"
    );
    let never_cancel = AtomicBool::new(false);
    assert_eq!(
        cp.verify_full_prefix_rate_limited(256 * 1024, std::time::Duration::ZERO, &never_cancel),
        Some(false),
        "rate-limited scrub must reject >256 KiB interior rewrite at offset {mutate_pos}"
    );
}

#[test]
fn above_256k_interior_rewrite_with_eligible_assistant_row_fails_closed_on_first_call() {
    let dir = temp_dir("r4-above-256k-first-call");
    let path = dir.join("transcript.jsonl");
    let mut original = Vec::with_capacity(650 * 1024);
    for i in 0..160 {
        original.extend(padded_4k_row(json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": format!("row-{i}")}
        })));
    }
    std::fs::write(&path, &original).unwrap();
    let cp = ClaudeTranscriptCheckpoint::capture(&path).unwrap();
    assert_eq!(cp.byte_floor(), original.len() as u64);

    // Append an eligible root assistant row (`isSidechain: false`, `model: "claude-opus-4-6"`)
    // while mutating an interior byte around ~200 KiB (far from both head and tail).
    let eligible = json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "a-new",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": "msg-opus-new",
            "model": "claude-opus-4-6",
            "content": [{"type": "text", "text": "hello"}],
            "stop_reason": "end_turn"
        }
    })
    .to_string();
    let mut mutated = original.clone();
    let mutate_pos = 3 * 64 * 1024 + 8192; // ~200 KiB
    mutated[mutate_pos] = if mutated[mutate_pos] == b'p' {
        b'q'
    } else {
        b'p'
    };
    mutated.extend_from_slice(eligible.as_bytes());
    mutated.push(b'\n');
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    writer.write_all(&mutated).unwrap();
    drop(writer);

    let tail = ClaudeTranscriptRead::open_tail(&path, cp.byte_floor(), 262_144).unwrap();
    let models = tail.response_models_after(cp.byte_floor());
    assert_eq!(
        models.len(),
        1,
        "appended row must be a valid eligible model candidate"
    );
    assert!(
        !cp.verify_full_prefix(),
        "full-prefix scrub must reject >256 KiB interior mutation at {mutate_pos}"
    );
}

#[test]
fn partial_trailing_record_never_checkpointed_and_rejects_rewrite_on_completion() {
    let dir = temp_dir("r4-partial-trailing");
    let path = dir.join("transcript.jsonl");
    let mut original = Vec::with_capacity(650 * 1024);
    for i in 0..160 {
        original.extend(padded_4k_row(json!({
            "type": "user",
            "sessionId": "native",
            "uuid": format!("u{i}"),
            "message": {"role": "user", "content": format!("row-{i}")}
        })));
    }
    std::fs::write(&path, &original).unwrap();
    let cp = ClaudeTranscriptCheckpoint::capture(&path).unwrap();
    let floor = cp.byte_floor();

    let full_row = json!({
        "type": "assistant",
        "isSidechain": false,
        "sessionId": "native",
        "uuid": "a-partial",
        "message": {
            "type": "message",
            "role": "assistant",
            "id": "msg-partial-1",
            "model": "claude-opus-4-6",
            "content": [{"type": "text", "text": "partial reply"}],
            "stop_reason": "end_turn"
        }
    })
    .to_string();
    let split = full_row.find("\"content\"").unwrap();
    let partial_prefix = &full_row.as_bytes()[..split];

    // Append only the incomplete prefix of the eligible assistant row.
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(partial_prefix).unwrap();
    drop(file);

    let poll1 = ClaudeTranscriptRead::open_tail(&path, floor, 262_144).unwrap();
    assert!(poll1.continues(&cp));
    assert!(poll1.response_models_after(floor).is_empty());
    let after_poll1 = poll1.checkpoint_continuing(&cp);
    assert_eq!(
        after_poll1.byte_floor(),
        floor,
        "checkpoint_continuing must NEVER advance over incomplete trailing bytes"
    );

    // Positive mirror: complete the row without mutating history -> accepted & model parsed.
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(&full_row.as_bytes()[split..]).unwrap();
    file.write_all(b"\n").unwrap();
    drop(file);

    let poll2_ok =
        ClaudeTranscriptRead::open_tail(&path, after_poll1.byte_floor(), 262_144).unwrap();
    assert!(
        poll2_ok.continues(&after_poll1),
        "unmutated completion of partial row must continue cleanly"
    );
    let ok_models = poll2_ok.response_models_after(after_poll1.byte_floor());
    assert_eq!(ok_models.len(), 1);
    assert_eq!(ok_models[0].0.native_message_id, "msg-partial-1");

    // Adverse case: mutate an interior byte at ~200 KiB before completion -> first call rejects.
    let mutate_pos = 3 * 64 * 1024 + 8192;
    let mut mutated = std::fs::read(&path).unwrap();
    mutated[mutate_pos] = if mutated[mutate_pos] == b'p' {
        b'q'
    } else {
        b'p'
    };
    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    writer.write_all(&mutated).unwrap();
    drop(writer);

    let poll2_bad =
        ClaudeTranscriptRead::open_tail(&path, after_poll1.byte_floor(), 262_144).unwrap();
    assert!(
        !after_poll1.verify_full_prefix(),
        "mutated interior prefix must fail full-prefix verification when partial row completes"
    );
    assert!(
        poll2_bad.continues(&after_poll1),
        "O(1) edge check sees unchanged 4 KiB head/tail until full-prefix scrub runs"
    );
}

#[tokio::test]
async fn failed_first_seed_never_leaves_zero_cursor_row_or_replays_historical_hooks() {
    for mode in ["normal", "update_trigger", "insert_trigger"] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let session = SessionId(format!("s_r3_seed_{mode}"));
        let paths = ClaudeNativeBridgePaths::new(&temp_dir(&format!("r3-{mode}")), &session);
        write_launch_settings(&paths, mode, "default", "/usr/bin/nexus").unwrap();

        let old_hook = format!("{}\n", prompt("HISTORICAL_PROMPT"));
        let old_delta = "{\"event\":\"MessageDisplay\",\"payload\":{\"hook_event_name\":\"MessageDisplay\",\"session_id\":\"native\",\"delta\":\"HISTORICAL_DELTA\"}}\n";
        std::fs::write(&paths.hook_log_path, &old_hook).unwrap();
        std::fs::write(&paths.message_delta_log_path, old_delta).unwrap();

        let repo = ClaudeRuntimeStateRepo::new(&store);
        repo.ensure_schema().await.unwrap();
        match mode {
            "update_trigger" => {
                store
                    .conn
                    .execute(
                        &format!(
                            "CREATE TRIGGER seed_update_fault BEFORE UPDATE OF hook_cursor ON claude_runtime_state WHEN NEW.runtime_id = '{}' BEGIN SELECT RAISE(ABORT, 'injected seed update fault'); END",
                            session.0
                        ),
                        (),
                    )
                    .await
                    .unwrap();
            }
            "insert_trigger" => {
                store
                    .conn
                    .execute(
                        &format!(
                            "CREATE TRIGGER seed_insert_fault BEFORE INSERT ON claude_runtime_state WHEN NEW.runtime_id = '{}' BEGIN SELECT RAISE(ABORT, 'injected seed insert fault'); END",
                            session.0
                        ),
                        (),
                    )
                    .await
                    .unwrap();
            }
            _ => {}
        }

        let sink = CaptureSink::default();
        let first = forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            None,
        )
        .await;
        if mode == "insert_trigger" {
            assert!(first.is_err(), "insert trigger must fail the first pass");
            assert!(
                repo.find_by_runtime_id(&session).await.unwrap().is_none(),
                "failed atomic seed must not leave a zero-cursor row behind"
            );
        }
        assert!(
            sink.take().is_empty(),
            "{mode}: first pass must emit no historical events"
        );

        if mode == "update_trigger" {
            store
                .conn
                .execute("DROP TRIGGER seed_update_fault", ())
                .await
                .unwrap();
        } else if mode == "insert_trigger" {
            store
                .conn
                .execute("DROP TRIGGER seed_insert_fault", ())
                .await
                .unwrap();
        }

        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            None,
        )
        .await
        .unwrap();
        assert!(
            sink.take().is_empty(),
            "{mode}: retry after seed must not replay historical hooks or deltas"
        );

        let row = repo
            .find_by_runtime_id(&session)
            .await
            .unwrap()
            .expect("seeded row");
        assert_eq!(row.hook_cursor, old_hook.len() as i64);
        assert_eq!(row.message_delta_cursor, old_delta.len() as i64);

        // Post-attach live input still forwards normally.
        append_line(&paths.hook_log_path, &prompt("FRESH_AFTER_SEED"));
        forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            sink.take(),
            vec![(AgentUpdateKind::UserInput, "FRESH_AFTER_SEED".into())]
        );
    }
}

#[tokio::test]
async fn drain_after_teardown_exceeds_eight_passes_and_reaches_verified_eof() {
    use nexus_harness_claude::native::forwarder::drain_after_teardown;

    let (store, session, paths, sink) = setup("drain-over-eight-passes").await;
    let state_dir = paths.bridge_dir.parent().unwrap().to_path_buf();

    // Write 2,048 small hook records (>8 passes at 256 records/pass) followed by a killed
    // UserPromptSubmit at record #2,049. Drain must consume ALL passes through record #2,049.
    let mut hooks = String::new();
    for idx in 0..2048u64 {
        hooks.push_str(
            &json!({
                "event": "Notification",
                "at": 1000 + idx,
                "payload": {
                    "session_id": "native",
                    "hook_event_name": "Notification",
                    "message": "ping"
                }
            })
            .to_string(),
        );
        hooks.push('\n');
    }
    hooks.push_str(&prompt("KILLED_TAIL_PROMPT"));
    hooks.push('\n');
    std::fs::write(&paths.hook_log_path, &hooks).unwrap();
    let expected_hook_len = hooks.len() as i64;

    let report = drain_after_teardown(
        store.clone(),
        session.clone(),
        &state_dir,
        Arc::new(sink.clone()),
    )
    .await
    .expect("post-teardown drain must succeed past 8 passes");

    assert!(
        report.verified_eof,
        "post-teardown drain must report verified EOF"
    );
    assert!(
        report.passes >= 9,
        "expected >= 9 passes for 2,049 records at 256/pass, got {}",
        report.passes
    );

    let row = ClaudeRuntimeStateRepo::new(&store)
        .find_by_runtime_id(&session)
        .await
        .unwrap()
        .expect("runtime row");
    assert_eq!(
        row.hook_cursor, expected_hook_len,
        "hook cursor must reach exact EOF past record #2,049"
    );

    // Next live poll must emit zero unread events from the killed tail prompt.
    let _ = sink.take();
    let next_stats = forward_once_with_observations(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(next_stats.user_input_events, 0);
    assert!(
        sink.take().is_empty(),
        "next live poll must not replay the killed tail UserPromptSubmit"
    );
}

#[tokio::test]
async fn drain_after_teardown_propagates_read_failure() {
    use nexus_harness_claude::native::forwarder::drain_after_teardown;

    let (store, session, paths, sink) = setup("drain-read-failure").await;
    let state_dir = paths.bridge_dir.parent().unwrap().to_path_buf();

    // Place a directory at hooks.jsonl so reading fails explicitly with a non-regular file error.
    std::fs::create_dir_all(&paths.hook_log_path).unwrap();

    let result = drain_after_teardown(
        store.clone(),
        session.clone(),
        &state_dir,
        Arc::new(sink),
    )
    .await;
    assert!(
        result.is_err(),
        "post-teardown drain must propagate hook read failure instead of silently returning Ok"
    );
}

#[tokio::test]
async fn drain_after_teardown_settles_unfinished_delta_and_stop_without_stale_restart_events() {
    use nexus_harness_claude::native::forwarder::drain_after_teardown;

    let (store, session, paths, sink) = setup("drain-unfinished-delta-stop").await;
    let state_dir = paths.bridge_dir.parent().unwrap().to_path_buf();

    // Write a gapped/unfinished MessageDisplay delta (index 1 without index 0, final=false)
    // alongside UserPromptSubmit + Stop at EOF. A normal live pass defers Stop behind the open
    // reorder entry; post-teardown drain must settle both the buffered text and TurnEnd in order
    // before returning verified EOF, leaving zero stale events for post-restart live polls.
    std::fs::write(
        &paths.message_delta_log_path,
        format!(
            "{}\n",
            json!({
                "event": "MessageDisplay",
                "at": 2100,
                "payload": {
                    "hook_event_name": "MessageDisplay",
                    "session_id": "native",
                    "message_id": "msg-unfinished-1",
                    "index": 1,
                    "delta": "UNFINISHED_DELTA_TAIL",
                    "final": false
                }
            })
        ),
    )
    .unwrap();
    let hooks = format!(
        "{}\n{}\n",
        prompt("unfinished delta prompt"),
        json!({
            "event": "Stop",
            "at": 2200,
            "payload": {
                "hook_event_name": "Stop",
                "session_id": "native",
                "stop_hook_active": false
            }
        })
    );
    std::fs::write(&paths.hook_log_path, &hooks).unwrap();

    let report = drain_after_teardown(
        store.clone(),
        session.clone(),
        &state_dir,
        Arc::new(sink.clone()),
    )
    .await
    .expect("post-teardown drain must settle unfinished delta + Stop at EOF");
    assert!(report.verified_eof);

    let drained = sink.take();
    let text_idx = drained
        .iter()
        .position(|(kind, text)| *kind == AgentUpdateKind::Text && text.contains("UNFINISHED_DELTA_TAIL"))
        .expect("buffered unfinished delta text must be flushed during teardown drain");
    let end_idx = drained
        .iter()
        .position(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .expect("deferred Stop TurnEnd must be settled during teardown drain");
    assert!(
        text_idx < end_idx,
        "settled delta Text must precede TurnEnd (events={drained:?})"
    );

    // Subsequent live polls after restart (past MAX_MESSAGE_REORDER_WAIT_POLLS=8) must emit zero
    // stale pre-restart text or TurnEnd events.
    for _ in 0..10 {
        let stats = forward_once_with_observations(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(stats.text_events, 0);
        assert_eq!(stats.turn_end_events, 0);
    }
    assert!(
        sink.take().is_empty(),
        "post-restart live polls must not emit stale pre-restart delta or Stop events"
    );
}
