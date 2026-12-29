use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::forwarder::forward_once;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::{repos::ProducerIdentities, Store};
use serde_json::json;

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

fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "nexus-claude-msg-order-{label}-{}-{seq}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn setup(label: &str) -> (Arc<Store>, SessionId, ClaudeNativeBridgePaths, CaptureSink) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(format!("s_msg_order_{label}"));
    let paths = ClaudeNativeBridgePaths::new(&temp_dir(label), &session);
    write_launch_settings(&paths, "blake", "nexus", "/usr/bin/nexus").unwrap();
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

fn message_display_record(
    session_id: &str,
    message_id: &str,
    index: u64,
    final_chunk: bool,
    delta: &str,
) -> String {
    json!({
        "event": "MessageDisplay",
        "payload": {
            "session_id": session_id,
            "hook_event_name": "MessageDisplay",
            "turn_id": "turn-001",
            "prompt_id": "prompt-001",
            "message_id": message_id,
            "index": index,
            "final": final_chunk,
            "delta": delta,
        }
    })
    .to_string()
}

fn append_lines(path: &std::path::Path, lines: &[String]) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

fn emitted_texts(sink: &CaptureSink) -> Vec<String> {
    emitted_text_items(sink)
        .into_iter()
        .map(|(_, text)| text)
        .collect()
}

fn emitted_text_items(sink: &CaptureSink) -> Vec<(Option<String>, String)> {
    sink.events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } if data.get("aliases").is_none() => data
                .get("text")
                .and_then(|v| v.as_str())
                .map(|text| {
                    let item_id = data
                        .get("itemId")
                        .and_then(|v| v.as_str())
                        .map(str::to_owned);
                    (item_id, text.to_owned())
                }),
            _ => None,
        })
        .collect()
}

fn emitted_text_data(sink: &CaptureSink) -> Vec<serde_json::Value> {
    sink.events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn same_poll_out_of_order_chunks_emit_in_index_order() {
    let (store, session, paths, sink) = setup("same-poll-ooo").await;
    let p1 = "The Gateway package is going to a fourth cut.\n\n";
    let p2 = "To stop this going one finding at a time, I asked nimbus to list every input.";

    // Concurrent hook processes appended index 1 before index 0 in the same poll.
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("claude-s1", "msg-uuid-1", 1, true, p2),
            message_display_record("claude-s1", "msg-uuid-1", 0, false, p1),
        ],
    );

    let stats = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(stats.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec![format!("{p1}{p2}")]);

    // Completed message id must be admitted so the transcript twin is suppressed.
    let admitted = ProducerIdentities::new(&store)
        .list_for_runtime(&session.0)
        .await
        .unwrap();
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].producer_id, "msg-uuid-1");
}

#[tokio::test]
async fn cross_poll_out_of_order_chunks_hold_then_emit_once_in_order() {
    let (store, session, paths, sink) = setup("cross-poll-ooo").await;

    // Poll 1: only index 1 arrives -> must be held until index 0 arrives.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-s2",
            "msg-uuid-2",
            1,
            true,
            "P2",
        )],
    );
    let poll1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 0, "index 1 must be held in poll 1");
    assert!(emitted_texts(&sink).is_empty());

    // Poll 2: index 0 arrives -> emits P1 then P2 in order.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-s2",
            "msg-uuid-2",
            0,
            false,
            "P1",
        )],
    );
    let poll2 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["P1P2".to_string()]);

    // Poll 3: idle poll must not emit duplicates.
    sink.events.lock().unwrap().clear();
    let poll3 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll3.text_events, 0);
    assert!(emitted_texts(&sink).is_empty());
}

#[tokio::test]
async fn missing_index_zero_flushes_after_bounded_wait_in_index_order() {
    let (store, session, paths, sink) = setup("missing-zero-bounded").await;

    // Index 2 then index 1 arrive, but index 0 never arrives.
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("claude-s3", "msg-uuid-3", 2, true, "P3"),
            message_display_record("claude-s3", "msg-uuid-3", 1, false, "P2"),
        ],
    );

    let first = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        first.text_events, 0,
        "missing index 0 must hold initially instead of flushing immediately"
    );

    let mut flushed = false;
    for _ in 0..16 {
        let stats = forward_once(
            store.clone(),
            session.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        if stats.text_events > 0 {
            flushed = true;
            break;
        }
    }
    assert!(flushed, "bounded wait must flush missing-zero message");
    assert_eq!(emitted_texts(&sink), vec!["P2P3".to_string()]);

    // Subsequent polls must not re-emit.
    sink.events.lock().unwrap().clear();
    let after = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(after.text_events, 0);
    assert!(emitted_texts(&sink).is_empty());
}

#[tokio::test]
async fn multi_message_interleaving_and_in_order_positive_mirror() {
    let (store, session, paths, sink) = setup("interleave-and-inorder").await;

    // Poll 1: msg-a has only index 1 (held); msg-b has index 0 final (emits immediately).
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("claude-s4", "msg-a", 1, true, "A2"),
            message_display_record("claude-s4", "msg-b", 0, true, "B1"),
        ],
    );
    let poll1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["B1".to_string()]);
    sink.events.lock().unwrap().clear();

    // Poll 2: msg-a gets index 0 -> emits A1A2; msg-b does not repeat.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-s4", "msg-a", 0, false, "A1")],
    );
    let poll2 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["A1A2".to_string()]);
    sink.events.lock().unwrap().clear();

    // Poll 3: two messages interleaved out-of-order in the same poll.
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("claude-s4", "msg-c", 1, true, "C2"),
            message_display_record("claude-s4", "msg-d", 1, true, "D2"),
            message_display_record("claude-s4", "msg-c", 0, false, "C1"),
            message_display_record("claude-s4", "msg-d", 0, false, "D1"),
        ],
    );
    let poll3 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll3.text_events, 2);
    assert_eq!(
        emitted_text_items(&sink),
        vec![
            (Some("msg-c".to_string()), "C1C2".to_string()),
            (Some("msg-d".to_string()), "D1D2".to_string()),
        ]
    );
    sink.events.lock().unwrap().clear();

    // Poll 4 & 5: normal in-order positive mirror (index 0 then index 1 across polls).
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-s4", "msg-e", 0, false, "E1")],
    );
    let poll4 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll4.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["E1".to_string()]);
    sink.events.lock().unwrap().clear();

    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-s4", "msg-e", 1, true, "E2")],
    );
    let poll5 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll5.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["E2".to_string()]);
    sink.events.lock().unwrap().clear();

    // Poll 6: unindexed delta still emits immediately without stalling.
    append_lines(
        &paths.message_delta_log_path,
        &[json!({
            "event": "MessageDisplay",
            "payload": {
                "session_id": "claude-s4",
                "hook_event_name": "MessageDisplay",
                "delta": "unindexed"
            }
        })
        .to_string()],
    );
    let poll6 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll6.text_events, 1);
    assert_eq!(emitted_texts(&sink), vec!["unindexed".to_string()]);
}

fn transcript_assistant_row(id: &str, text: &str) -> String {
    json!({
        "type": "assistant",
        "sessionId": "owned",
        "isSidechain": false,
        "message": {
            "type": "message",
            "role": "assistant",
            "id": id,
            "content": [{ "type": "text", "text": text }],
            "stop_reason": "end_turn"
        }
    })
    .to_string()
}

#[tokio::test]
async fn held_final_must_not_launder_unrelated_transcript_only_reply() {
    let (store, sid, paths, sink) = setup("held-final-ab-z").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // Poll 1: final hook chunk [1]="B" is held waiting for chunk 0 while transcript already has
    // completed reply "AB". Transcript fallback renders "AB".
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 1, true, "B")],
    );
    append_lines(&transcript, &[transcript_assistant_row("model-A", "AB")]);
    let poll1 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.turn_end_events, 1);

    // Poll 2: delayed chunk [0]="A" arrives alongside an unrelated transcript-only reply "Z".
    // Matching complete assembled text against transcript fallback rendered while held suppresses
    // duplicate "AB" without polluting ProducerIdentities so "Z" is not hidden.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, false, "A")],
    );
    append_lines(&transcript, &[transcript_assistant_row("model-Z", "Z")]);
    let poll2 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.turn_end_events, 1);

    let all = emitted_texts(&sink);
    let pending_after = ProducerIdentities::new(&store)
        .list_for_runtime(&sid.0)
        .await
        .unwrap();
    assert_eq!(
        all,
        vec!["AB".to_string(), "Z".to_string()],
        "fallback AB must not repeat or suppress unrelated transcript-only reply Z"
    );
    assert!(
        pending_after.is_empty(),
        "no stale ProducerIdentities entry should remain after AB and Z"
    );
}

#[tokio::test]
async fn unrelated_transcript_reply_must_not_retire_held_display_message() {
    let (store, sid, paths, sink) = setup("held-final-unrelated-z").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // Poll 1: final hook chunk [1]="B" is held waiting for chunk 0 while an unrelated transcript
    // reply "Z" renders via fallback.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 1, true, "B")],
    );
    append_lines(&transcript, &[transcript_assistant_row("model-Z", "Z")]);
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(emitted_texts(&sink), vec!["Z".to_string()]);

    // Poll 2: delayed chunk [0]="A" completes "AB". Because "Z" != "AB", hook-A must not have been
    // retired by the unrelated transcript reply and must now emit "AB".
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, false, "A")],
    );
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(
        emitted_texts(&sink),
        vec!["Z".to_string(), "AB".to_string()],
        "unrelated transcript reply Z must not retire held MessageDisplay AB"
    );
}

#[tokio::test]
async fn suffix_overlapping_transcript_reply_must_not_retire_held_display_message() {
    let (store, sid, paths, sink) = setup("held-final-suffix-xb").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // Poll 1: final hook chunk [1]="B" is held while an unrelated transcript reply "XB" (sharing
    // suffix "B" with the held chunk) renders via fallback.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 1, true, "B")],
    );
    append_lines(&transcript, &[transcript_assistant_row("model-X", "XB")]);
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(emitted_texts(&sink), vec!["XB".to_string()]);

    // Poll 2: delayed chunk [0]="A" completes "AB". Content suffix overlap ("XB".ends_with("B"))
    // is not occurrence identity; full assembled "AB" != "XB", so "AB" must emit.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, false, "A")],
    );
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    assert_eq!(
        emitted_texts(&sink),
        vec!["XB".to_string(), "AB".to_string()],
        "suffix-overlapping transcript reply XB must not retire held MessageDisplay AB"
    );
}

#[tokio::test]
async fn unindexed_and_indexed_neighbors_preserve_encounter_order() {
    let (store, sid, paths, sink) = setup("mixed-unindexed-indexed").await;
    let plain = |id: &str, text: &str| {
        json!({
            "event": "MessageDisplay",
            "payload": {
                "session_id": "owned",
                "hook_event_name": "MessageDisplay",
                "message_id": id,
                "delta": text,
                "final": true
            }
        })
        .to_string()
    };

    append_lines(
        &paths.message_delta_log_path,
        &[
            plain("u", "U"),
            message_display_record("owned", "i", 0, true, "I"),
            plain("v", "V"),
        ],
    );
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();

    let texts = emitted_texts(&sink);
    let fifo: Vec<_> = ProducerIdentities::new(&store)
        .list_for_runtime(&sid.0)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.producer_id)
        .collect();
    assert_eq!(
        texts.concat(),
        "UIV",
        "complete unindexed and indexed neighbors must preserve file encounter order"
    );
    assert_eq!(
        fifo,
        vec!["u".to_string(), "i".to_string(), "v".to_string()],
        "completed message ids must match encounter order"
    );
}

#[tokio::test]
async fn equal_text_fallback_preserves_both_candidate_origins_as_unresolved_pairing() {
    let (store, sid, paths, sink) = setup("equal-text-ambiguous-origins").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");

    // Poll 1: final hook chunk [1]="B" for hook-A is held waiting for chunk 0 while a transcript
    // reply model-A with identical bytes "AB" renders via fallback. Because hook UUIDs and
    // transcript model IDs live in unrelated namespaces, a transcript echo and a distinct reply
    // with identical bytes are observationally indistinguishable.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 1, true, "B")],
    );
    append_lines(&transcript, &[transcript_assistant_row("model-A", "AB")]);
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(emitted_texts(&sink), vec!["AB".to_string()]);

    // Poll 2: delayed chunk [0]="A" completes hook-A with identical text "AB". Rather than
    // silently retiring hook-A as a definite duplicate, the forwarder must expose the unresolved
    // pairing with both preserved candidate origins while keeping a single visible text.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, false, "A")],
    );
    let poll2 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.unresolved_text_pairings, 1);

    assert_eq!(
        emitted_texts(&sink),
        vec!["AB".to_string()],
        "single visible text should remain unchanged when unresolved pairing is exposed"
    );
    let unresolved: Vec<serde_json::Value> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Commands,
                data,
                ..
            } if data.get("status").and_then(|v| v.as_str()) == Some("unresolved_text_pairing") => {
                Some(data.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        unresolved.len(),
        1,
        "equal-text fallback pairing must be exposed rather than silently dropped"
    );
    assert_eq!(
        unresolved[0],
        json!({
            "commands": [],
            "status": "unresolved_text_pairing",
            "resolution": "ambiguous_equal_text",
            "candidateOrigins": [
                { "source": "transcript", "messageId": "model-A" },
                { "source": "message_display", "messageId": "hook-A" },
            ],
        })
    );
    let pending_after = ProducerIdentities::new(&store)
        .list_for_runtime(&sid.0)
        .await
        .unwrap();
    assert!(
        pending_after.is_empty(),
        "unresolved pairing must not pollute ProducerIdentities"
    );
}

#[tokio::test]
async fn multi_poll_streaming_preserves_same_item_id_across_markdown_table_polls() {
    let (store, session, paths, sink) = setup("multi-poll-markdown-table").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let message_id = "00000000-0000-4000-8000-00000000t659";

    let row0 = "| Col A | Col B |\n";
    let row1 = "| --- | --- |\n";
    let row2 = "| 1 | 2 |\n";

    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-table",
            message_id,
            0,
            false,
            row0,
        )],
    );
    let poll1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 1);

    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-table",
            message_id,
            1,
            false,
            row1,
        )],
    );
    let poll2 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.text_events, 1);

    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-table",
            message_id,
            2,
            true,
            row2,
        )],
    );
    let poll3 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll3.text_events, 1);

    assert_eq!(
        emitted_text_items(&sink),
        vec![
            (Some(message_id.to_string()), row0.to_string()),
            (Some(message_id.to_string()), row1.to_string()),
            (Some(message_id.to_string()), row2.to_string()),
        ]
    );

    // Final transcript snapshot of the streamed table must remain suppressed.
    sink.events.lock().unwrap().clear();
    append_lines(
        &transcript,
        &[transcript_assistant_row(
            "model-table-1",
            &format!("{row0}{row1}{row2}"),
        )],
    );
    let poll4 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(poll4.text_events, 0);
    assert!(emitted_text_items(&sink).is_empty());
}

#[tokio::test]
async fn distinct_message_ids_emit_distinct_item_ids_in_same_poll_and_across_tool_calls() {
    let (store, session, paths, sink) = setup("distinct-item-ids").await;

    // Same poll: adjacent chunks with the same message_id coalesce, while distinct
    // message_ids stay separate events with their respective itemIds.
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("claude-d", "msg-first", 0, false, "hello "),
            message_display_record("claude-d", "msg-first", 1, true, "world"),
            message_display_record("claude-d", "msg-second", 0, true, "next"),
        ],
    );
    let poll1 = forward_once(
        store.clone(),
        session.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 2);
    assert_eq!(
        emitted_text_items(&sink),
        vec![
            (Some("msg-first".to_string()), "hello world".to_string()),
            (Some("msg-second".to_string()), "next".to_string()),
        ]
    );
    sink.events.lock().unwrap().clear();

    // Across tool calls / turns: a subsequent message after a tool hook keeps its own itemId.
    append_lines(
        &paths.hook_log_path,
        &[
            json!({
                "event": "PreToolUse",
                "payload": {
                    "session_id": "claude-d",
                    "hook_event_name": "PreToolUse",
                    "tool_use_id": "toolu_1",
                    "tool_name": "Read",
                    "tool_input": { "file_path": "README.md" }
                }
            })
            .to_string(),
            json!({
                "event": "PostToolUse",
                "payload": {
                    "session_id": "claude-d",
                    "hook_event_name": "PostToolUse",
                    "tool_use_id": "toolu_1",
                    "tool_name": "Read",
                    "tool_response": "ok"
                }
            })
            .to_string(),
        ],
    );
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record(
            "claude-d",
            "msg-after-tool",
            0,
            true,
            "done reading",
        )],
    );
    let poll2 = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(poll2.text_events, 1);
    assert_eq!(
        emitted_text_items(&sink),
        vec![(Some("msg-after-tool".to_string()), "done reading".to_string())]
    );
}

#[tokio::test]
async fn missing_or_blank_message_id_omits_item_id_key() {
    let (store, session, paths, sink) = setup("blank-message-id-omits-itemid").await;

    append_lines(
        &paths.message_delta_log_path,
        &[
            json!({
                "event": "MessageDisplay",
                "payload": {
                    "session_id": "claude-blank",
                    "hook_event_name": "MessageDisplay",
                    "delta": "no-id "
                }
            })
            .to_string(),
            json!({
                "event": "MessageDisplay",
                "payload": {
                    "session_id": "claude-blank",
                    "hook_event_name": "MessageDisplay",
                    "message_id": "",
                    "delta": "empty-id "
                }
            })
            .to_string(),
            json!({
                "event": "MessageDisplay",
                "payload": {
                    "session_id": "claude-blank",
                    "hook_event_name": "MessageDisplay",
                    "message_id": "   ",
                    "delta": "space-id "
                }
            })
            .to_string(),
            message_display_record("claude-blank", "", 0, true, "indexed-empty "),
            message_display_record("claude-blank", "   ", 0, true, "indexed-space"),
        ],
    );

    let stats = forward_once(store, session, paths, Arc::new(sink.clone()))
        .await
        .unwrap();
    assert_eq!(stats.text_events, 1);
    let data = emitted_text_data(&sink);
    assert_eq!(data.len(), 1);
    assert_eq!(
        data[0],
        json!({ "text": "no-id empty-id space-id indexed-empty indexed-space" })
    );
    assert!(
        data[0].get("itemId").is_none(),
        "itemId must be omitted when message_id is missing or blank: {:?}",
        data[0]
    );
}

/// T-1008 / T-984: after a compaction Claude Code writes an `api-request-blob` copy of the request
/// it sends, repeating the last reply with no id. The forwarder must not send that reply again
/// below the newer input; the next real reply still flows.
#[tokio::test]
async fn compaction_request_snapshot_does_not_resend_the_last_reply() {
    let (store, sid, paths, sink) = setup("api-request-blob").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let reply = "The scan is running in the background.";

    append_lines(&transcript, &[transcript_assistant_row("msg-real", reply)]);
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(emitted_texts(&sink), vec![reply.to_string()]);

    append_lines(
        &transcript,
        &[
            json!({"type": "system", "subtype": "compact_boundary", "sessionId": "owned",
                "isSidechain": false, "content": "Conversation compacted"})
            .to_string(),
            json!({"type": "user", "sessionId": "owned", "isSidechain": false,
                "message": {"role": "user", "content": "<task-notification>done</task-notification>"}})
            .to_string(),
            json!({"type": "api-request-shape", "timestamp": "2026-12-04T16:15:32.258Z"}).to_string(),
            json!({"type": "api-request-blob", "sessionId": "owned", "hash": "h1",
                "message": {"role": "user", "content": "This session is being continued."}})
            .to_string(),
            json!({"type": "api-request-blob", "sessionId": "owned", "hash": "h2",
                "message": {"role": "assistant", "content": [{"type": "text", "text": reply}]}})
            .to_string(),
        ],
    );
    let poll = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll.text_events, 0);
    assert_eq!(emitted_texts(&sink), vec![reply.to_string()]);

    append_lines(
        &transcript,
        &[transcript_assistant_row("msg-next", "Scan finished.")],
    );
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        emitted_texts(&sink),
        vec![reply.to_string(), "Scan finished.".to_string()]
    );
}

fn stop_hook_record(session_id: &str) -> String {
    json!({
        "event": "Stop",
        "payload": {
            "session_id": session_id,
            "hook_event_name": "Stop",
            "stop_hook_active": false,
            "reason": "end_turn"
        }
    })
    .to_string()
}

fn user_prompt_hook_record(session_id: &str, prompt_id: &str, prompt: &str) -> String {
    json!({
        "event": "UserPromptSubmit",
        "payload": {
            "session_id": session_id,
            "hook_event_name": "UserPromptSubmit",
            "prompt_id": prompt_id,
            "prompt": prompt
        }
    })
    .to_string()
}

fn emitted_kinds_and_text_lens(sink: &CaptureSink) -> Vec<(AgentUpdateKind, Option<String>, usize)> {
    sink.events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, data, .. } if data.get("aliases").is_none() => {
                let item_id = data
                    .get("itemId")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                let len = data
                    .get("text")
                    .and_then(|v| v.as_str())
                    .map_or(0, str::len);
                Some((*kind, item_id, len))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn stop_waits_for_final_message_display_delta_before_turn_end() {
    let (store, sid, paths, sink) = setup("t1318-207-turn-end-745").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    let item_id = "cc81189d-0000-4000-8000-000000001318";
    let first_delta = "a".repeat(205) + "\n\n"; // 207 chars
    let last_delta = "b".repeat(745); // 745 chars
    assert_eq!(first_delta.len(), 207);
    assert_eq!(last_delta.len(), 745);

    // Poll 1: 207-char first chunk (final: false) AND Stop hook arrive before final 745-char chunk.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318", item_id, 0, false, &first_delta)],
    );
    append_lines(&paths.hook_log_path, &[stop_hook_record("claude-t1318")]);

    let poll1 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 1);
    assert_eq!(
        poll1.turn_end_events, 0,
        "Stop must NOT emit turn_end while MessageDisplay item is still open (final: false)"
    );
    assert_eq!(
        emitted_kinds_and_text_lens(&sink),
        vec![(AgentUpdateKind::Text, Some(item_id.to_string()), 207)]
    );

    // Poll 2: remaining 745 chars under the SAME itemId (final: true) + matching transcript twin.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318", item_id, 1, true, &last_delta)],
    );
    append_lines(
        &transcript,
        &[transcript_assistant_row(
            "msg-model-t1318",
            &format!("{first_delta}{last_delta}"),
        )],
    );

    let poll2 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.text_events, 1);
    assert_eq!(poll2.turn_end_events, 1);
    assert_eq!(
        emitted_kinds_and_text_lens(&sink),
        vec![
            (AgentUpdateKind::Text, Some(item_id.to_string()), 207),
            (AgentUpdateKind::Text, Some(item_id.to_string()), 745),
            (AgentUpdateKind::TurnEnd, None, 0),
        ],
        "turn_end must be emitted strictly AFTER the final 745-char delta of the same item"
    );

    // Idle poll 3 must not emit duplicate turn_end or duplicate text.
    let poll3 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll3.text_events, 0);
    assert_eq!(poll3.turn_end_events, 0);
}

#[tokio::test]
async fn stop_waits_for_out_of_order_held_chunks_before_turn_end() {
    let (store, sid, paths, sink) = setup("t1318-ooo-stop").await;
    let item_id = "cc81189d-0000-4000-8000-000000000002";
    let first_delta = "a".repeat(207);
    let last_delta = "b".repeat(745);

    // Poll 1: index 1 (final: true) arrives before index 0, alongside Stop hook.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318-ooo", item_id, 1, true, &last_delta)],
    );
    append_lines(&paths.hook_log_path, &[stop_hook_record("claude-t1318-ooo")]);

    let poll1 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 0);
    assert_eq!(poll1.turn_end_events, 0);

    // Poll 2: index 0 arrives -> emits complete 952-char text first, then turn_end.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318-ooo", item_id, 0, false, &first_delta)],
    );
    let poll2 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.text_events, 1);
    assert_eq!(poll2.turn_end_events, 1);
    assert_eq!(
        emitted_kinds_and_text_lens(&sink),
        vec![
            (AgentUpdateKind::Text, Some(item_id.to_string()), 952),
            (AgentUpdateKind::TurnEnd, None, 0),
        ]
    );
}

#[tokio::test]
async fn deferred_stop_flushes_on_bounded_wait_if_final_chunk_never_arrives() {
    let (store, sid, paths, sink) = setup("t1318-bounded-stop").await;
    let item_id = "cc81189d-0000-4000-8000-000000000003";

    // Poll 1: non-final chunk + Stop, but final chunk is lost.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318-bound", item_id, 0, false, "partial")],
    );
    append_lines(&paths.hook_log_path, &[stop_hook_record("claude-t1318-bound")]);

    let poll1 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.text_events, 1);
    assert_eq!(poll1.turn_end_events, 0);

    let mut total_turn_ends = 0usize;
    for _ in 0..16 {
        let stats = forward_once(
            store.clone(),
            sid.clone(),
            paths.clone(),
            Arc::new(sink.clone()),
        )
        .await
        .unwrap();
        total_turn_ends += stats.turn_end_events;
    }
    assert_eq!(
        total_turn_ends, 1,
        "deferred Stop must flush exactly once after bounded wait so turns never hang"
    );
    assert_eq!(
        emitted_kinds_and_text_lens(&sink),
        vec![
            (AgentUpdateKind::Text, Some(item_id.to_string()), 7),
            (AgentUpdateKind::TurnEnd, None, 0),
        ]
    );
}

#[tokio::test]
async fn deferred_stop_flushes_before_next_turn_user_prompt() {
    let (store, sid, paths, sink) = setup("t1318-next-prompt").await;
    let item_id = "cc81189d-0000-4000-8000-000000000004";

    // Poll 1: non-final chunk + Stop (deferred).
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("claude-t1318-next", item_id, 0, false, "turn 1")],
    );
    append_lines(&paths.hook_log_path, &[stop_hook_record("claude-t1318-next")]);
    let poll1 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll1.turn_end_events, 0);

    // Poll 2: UserPromptSubmit for turn 2 arrives before a missing final chunk.
    append_lines(
        &paths.hook_log_path,
        &[user_prompt_hook_record(
            "claude-t1318-next",
            "prompt-turn-2",
            "next question",
        )],
    );
    let poll2 = forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
    assert_eq!(poll2.turn_end_events, 1);
    assert_eq!(poll2.user_input_events, 1);
    assert_eq!(
        emitted_kinds_and_text_lens(&sink),
        vec![
            (AgentUpdateKind::Text, Some(item_id.to_string()), 6),
            (AgentUpdateKind::TurnEnd, None, 0),
            (AgentUpdateKind::UserInput, None, 13),
        ],
        "deferred turn_end from turn 1 must precede turn 2's UserPromptSubmit"
    );
}

async fn one_pass(
    store: &Arc<Store>,
    sid: &SessionId,
    paths: &ClaudeNativeBridgePaths,
    sink: &CaptureSink,
) {
    forward_once(
        store.clone(),
        sid.clone(),
        paths.clone(),
        Arc::new(sink.clone()),
    )
    .await
    .unwrap();
}

/// What a reader ends up with: the text of each id, and the ids that were named aliases of it.
fn answers(sink: &CaptureSink) -> Vec<(String, String, Vec<String>)> {
    let mut answers: Vec<(String, String, Vec<String>)> = Vec::new();
    for data in emitted_text_data(sink) {
        let id = data["itemId"].as_str().unwrap_or_default().to_owned();
        let text = data["text"].as_str().unwrap_or_default();
        let aliases = data["aliases"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|alias| alias.as_str().map(str::to_owned));
        if let Some(known) = answers.iter_mut().find(|(known, _, _)| *known == id) {
            known.1.push_str(text);
            known.2.extend(aliases);
        } else {
            answers.push((id, text.to_owned(), aliases.collect()));
        }
    }
    answers
}

#[tokio::test]
async fn one_answer_keeps_the_id_it_was_given_out_with_first() {
    let expected = |id: &str, alias: &str| {
        vec![(id.to_owned(), "Partly, I think so.".to_owned(), vec![alias.to_owned()])]
    };

    // The transcript first, the hook copy later and in pieces.
    let (store, sid, paths, sink) = setup("transcript-before-hook").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    append_lines(
        &transcript,
        &[transcript_assistant_row("model-A", "Partly, I think so.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, false, "Partly, ")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 1, true, "I think so.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    assert_eq!(answers(&sink), expected("model-A", "hook-A"));

    // The next answer is not taken for that one, in either order.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-B", 0, true, "Next.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(&transcript, &[transcript_assistant_row("model-B", "Next.")]);
    one_pass(&store, &sid, &paths, &sink).await;
    assert_eq!(
        answers(&sink)[1],
        ("hook-B".to_owned(), "Next.".to_owned(), vec!["model-B".to_owned()])
    );

    // The hook first.
    let (store, sid, paths, sink) = setup("hook-before-transcript").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, true, "Partly, I think so.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &transcript,
        &[transcript_assistant_row("model-A", "Partly, I think so.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    assert_eq!(answers(&sink), expected("hook-A", "model-A"));
}

#[tokio::test]
async fn an_answer_that_only_begins_like_the_last_one_is_given_out_whole() {
    let (store, sid, paths, sink) = setup("same-beginning").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    append_lines(&transcript, &[transcript_assistant_row("model-A", "Done. All green.")]);
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &paths.message_delta_log_path,
        &[
            message_display_record("owned", "hook-B", 0, false, "Done. "),
        ],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-B", 1, true, "One test fails.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    let given = answers(&sink);
    assert_eq!(given[0].1, "Done. All green.");
    assert!(
        given[0].2.is_empty(),
        "divergent hook copy must never be aliased to earlier transcript answer: {given:?}"
    );
    assert!(
        given
            .iter()
            .any(|(id, text, _)| id == "hook-B" && text == "Done. One test fails."),
        "{given:?}"
    );

    // The real hook copy for `model-A` arriving afterwards must still pair as its alias.
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-A", 0, true, "Done. All green.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    let given = answers(&sink);
    assert_eq!(given[0].2, vec!["hook-A".to_owned()], "{given:?}");

    // A shorter finished hook copy that only shares the transcript prefix must emit whole
    // under its own id with zero alias emitted.
    let (store, sid, paths, sink) = setup("shorter-prefix-finished").await;
    let transcript = paths.bridge_dir.join("transcript.jsonl");
    append_lines(&transcript, &[transcript_assistant_row("model-S", "Done. All green.")]);
    one_pass(&store, &sid, &paths, &sink).await;
    append_lines(
        &paths.message_delta_log_path,
        &[message_display_record("owned", "hook-S", 0, true, "Done.")],
    );
    one_pass(&store, &sid, &paths, &sink).await;
    let given = answers(&sink);
    assert_eq!(given[0].1, "Done. All green.");
    assert!(given[0].2.is_empty(), "{given:?}");
    assert!(
        given.iter().any(|(id, text, _)| id == "hook-S" && text == "Done."),
        "{given:?}"
    );
}
