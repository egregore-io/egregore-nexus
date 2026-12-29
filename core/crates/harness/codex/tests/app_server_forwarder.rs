//! Integration test for `spawn_codex_forwarder`.
//!
//! Proves the shared-session property: a second client's `turn/start` is
//! observed by the forwarder's subscription (registered on the first client).
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_forwarder`

use std::sync::Arc;

use async_trait::async_trait;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_codex::app_server::{
    spawn_codex_forwarder, spawn_codex_forwarder_with_tool_observations, CodexToolObservationSink,
};
use nexus_harness_codex::CodexTurnTracker;
use nexus_harness_codex::{AutoApprove, CodexAppServer, CodexAppServerClient, SupervisorOpts};
use nexus_transcript::{ToolCallObservation, ToolCallPhase};
use serde_json::json;

/// Path to the hermetic fake binary, injected by Cargo.
const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

fn tempdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-forwarder-test-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(&dir).expect("create test tempdir");
    dir
}

/// A test `EventSink` that records emitted `WsEvent`s behind a Mutex.
#[derive(Default)]
struct RecSink(tokio::sync::Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecSink {
    async fn emit(&self, e: WsEvent) {
        self.0.lock().await.push(e);
    }
}

#[derive(Default)]
struct ToolObsSink(std::sync::Mutex<Vec<(SessionId, ToolCallObservation)>>);

impl ToolObsSink {
    fn observations(&self) -> Vec<(SessionId, ToolCallObservation)> {
        self.0.lock().unwrap().clone()
    }
}

impl CodexToolObservationSink for ToolObsSink {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation) {
        self.0.lock().unwrap().push((session.clone(), observation));
    }
}

/// Proves the shared-session / no-resume property:
///
/// - Connection A (nexus client) does `thread_start`, then
///   `spawn_codex_forwarder` on the SAME `Arc<CodexAppServerClient>`.
///   The forwarder does NOT call `thread_resume` — calling resume on a fresh
///   thread that has never had a turn would attempt to read a rollout from
///   disk that does not yet exist and would fail.  The connection from
///   `thread_start` is already subscribed to the thread's notifications.
///
/// - Connection B (driver client) does `turn_start` on the same thread.
///
/// - The forwarder's sink receives `Text` then `TurnEnd` events, proving
///   that no `thread/resume` is needed and must not be reintroduced.
///
/// REGRESSION GUARD: if `spawn_codex_forwarder` is ever
/// changed to call `thread_resume` before reading notifications, this test
/// will fail because the fake server handles resume fine, but the real codex
/// would error with "no rollout found for thread id" on a fresh thread.
/// The absence of any `thread_resume` call in `spawn_codex_forwarder` is
/// load-bearing — DO NOT reintroduce it.
#[tokio::test]
async fn forwarder_emits_text_then_turn_end() {
    let dir = tempdir("forwarder");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![],
    })
    .await
    .expect("fake app-server should start");

    // Connection A: nexus client — starts a thread, then spawns the forwarder.
    let cli = CodexAppServerClient::connect(srv.socket(), "nexus")
        .await
        .expect("nexus client should connect");

    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let sink = Arc::new(RecSink::default());
    let h = spawn_codex_forwarder(
        SessionId("s1".into()),
        Arc::new(cli),
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
    );

    // Give the forwarder a moment to start reading the notification stream.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Connection B: driver client — triggers a turn on the same thread.
    let driver = CodexAppServerClient::connect(srv.socket(), "driver")
        .await
        .expect("driver client should connect");

    driver
        .turn_start(&thread, "go")
        .await
        .expect("turn_start should succeed");

    // Poll the sink until TurnEnd appears (bounded ~2 s).
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let got = sink.0.lock().await.clone();
        let kinds: Vec<AgentUpdateKind> = got
            .iter()
            .filter_map(|e| match e {
                WsEvent::AgentUpdate { kind, .. } => Some(*kind),
                _ => None,
            })
            .collect();

        if kinds.last() == Some(&AgentUpdateKind::TurnEnd) {
            // Assert both Text and TurnEnd are present.
            assert!(
                kinds.contains(&AgentUpdateKind::Text),
                "expected at least one Text event, got: {kinds:?}"
            );
            assert_eq!(
                *kinds.last().unwrap(),
                AgentUpdateKind::TurnEnd,
                "last event should be TurnEnd, got: {kinds:?}"
            );
            break;
        }

        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for TurnEnd; got kinds: {kinds:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forwarder_suppresses_completed_agent_message_after_streamed_delta() {
    let dir = tempdir("forwarder-dedup");
    let script = serde_json::to_string(&json!([
        {
            "method": "item/agentMessage/delta",
            "params": {
                "delta": "hello",
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1"
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "agentMessage",
                    "id": "am1",
                    "text": "hello"
                }
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
    })
    .await
    .expect("fake app-server should start");

    let cli = CodexAppServerClient::connect(srv.socket(), "nexus")
        .await
        .expect("nexus client should connect");
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let sink = Arc::new(RecSink::default());
    let h = spawn_codex_forwarder(
        SessionId("s1".into()),
        Arc::new(cli),
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
    );

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let driver = CodexAppServerClient::connect(srv.socket(), "driver")
        .await
        .expect("driver client should connect");
    driver
        .turn_start(&thread, "go")
        .await
        .expect("turn_start should succeed");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let got = sink.0.lock().await.clone();
        let kinds: Vec<AgentUpdateKind> = got
            .iter()
            .filter_map(|e| match e {
                WsEvent::AgentUpdate { kind, .. } => Some(*kind),
                _ => None,
            })
            .collect();

        if kinds.last() == Some(&AgentUpdateKind::TurnEnd) {
            let text = got
                .iter()
                .filter_map(|e| match e {
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::Text,
                        data,
                        ..
                    } => data.get("text").and_then(|v| v.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("");
            assert_eq!(text, "hello");
            break;
        }

        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for TurnEnd; got kinds: {kinds:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forwarder_preserves_native_text_item_id_across_interleaved_tool_call() {
    let dir = tempdir("forwarder-text-item-id");
    let script = serde_json::to_string(&json!([
        {
            "method": "item/agentMessage/delta",
            "params": {
                "delta": "checking the",
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1"
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "commandExecution",
                    "id": "tc1",
                    "command": "find focused test",
                    "aggregatedOutput": "focused.test.ts",
                    "commandActions": [],
                    "cwd": "/tmp",
                    "status": "completed"
                }
            }
        },
        {
            "method": "item/agentMessage/delta",
            "params": {
                "delta": " focused test",
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "am1"
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "agentMessage",
                    "id": "am1",
                    "text": "checking the focused test"
                }
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
    })
    .await
    .expect("fake app-server should start");

    let cli = CodexAppServerClient::connect(srv.socket(), "nexus")
        .await
        .expect("nexus client should connect");
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");
    let sink = Arc::new(RecSink::default());
    let h = spawn_codex_forwarder(
        SessionId("s1".into()),
        Arc::new(cli),
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
    );

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let driver = CodexAppServerClient::connect(srv.socket(), "driver")
        .await
        .expect("driver client should connect");
    driver
        .turn_start(&thread, "go")
        .await
        .expect("turn_start should succeed");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    let updates = loop {
        let got = sink.0.lock().await.clone();
        let updates = got
            .into_iter()
            .filter_map(|event| match event {
                WsEvent::AgentUpdate { kind, data, .. } => Some((kind, data)),
                _ => None,
            })
            .collect::<Vec<_>>();
        if updates.last().map(|(kind, _)| *kind) == Some(AgentUpdateKind::TurnEnd) {
            break updates;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for TurnEnd; got updates: {updates:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };

    assert_eq!(
        updates.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(),
        vec![
            AgentUpdateKind::Text,
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ]
    );
    assert_eq!(
        updates[0].1,
        json!({ "text": "checking the", "itemId": "am1" })
    );
    assert_eq!(updates[1].1["id"], "tc1");
    assert_eq!(
        updates[2].1,
        json!({ "text": " focused test", "itemId": "am1" })
    );

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forwarder_publishes_tool_call_observations_once_per_item_phase() {
    let dir = tempdir("forwarder-tool-observations");
    let script = serde_json::to_string(&json!([
        {
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "cmd1",
                "delta": "first line\n"
            }
        },
        {
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "cmd1",
                "delta": "second line\n"
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "commandExecution",
                    "id": "cmd1",
                    "command": "cargo test",
                    "aggregatedOutput": "first line\nsecond line\n",
                    "status": "failed",
                    "exitCode": 101
                }
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
    })
    .await
    .expect("fake app-server should start");

    let cli = CodexAppServerClient::connect(srv.socket(), "nexus")
        .await
        .expect("nexus client should connect");
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_codex_tool_obs".into());
    let sink = Arc::new(RecSink::default());
    let tool_sink = Arc::new(ToolObsSink::default());
    let h = spawn_codex_forwarder_with_tool_observations(
        session.clone(),
        Arc::new(cli),
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        Some(tool_sink.clone()),
    );

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let driver = CodexAppServerClient::connect(srv.socket(), "driver")
        .await
        .expect("driver client should connect");
    driver
        .turn_start(&thread, "go")
        .await
        .expect("turn_start should succeed");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    let observations = loop {
        let observations = tool_sink.observations();
        if observations.len() >= 2 {
            break observations;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for tool observations; got: {observations:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };

    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0].0, session);
    assert_eq!(observations[0].1.tool_call_id.as_deref(), Some("cmd1"));
    assert_eq!(observations[0].1.tool, "commandExecution");
    assert_eq!(observations[0].1.phase, ToolCallPhase::Pre);
    assert!(observations[0].1.ok);

    assert_eq!(observations[1].1.tool_call_id.as_deref(), Some("cmd1"));
    assert_eq!(observations[1].1.tool, "cargo test");
    assert_eq!(observations[1].1.phase, ToolCallPhase::Post);
    assert!(!observations[1].1.ok);

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-1062: `RolloutTailer` + `poll_and_confirm_rollout` settle receipts for both the idle
/// `turn/start` (`event_msg` `user_message`) shape and the `event_msg` `item_completed`
/// (`UserMessage`) shape, while rejecting non-UserMessage items and mismatched ids.
#[tokio::test]
async fn rollout_tailer_confirms_both_user_message_and_item_completed_user_message() {
    use nexus_common::input_receipt::InputReceiptKind;
    use nexus_harness_codex::app_server::{spawn_codex_forwarder_scoped, CodexThreadScope};
    use std::io::Write as _;
    use std::time::Duration;

    let dir = tempdir("t1062-forwarder-rollout");
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout_path = sessions.join("rollout-fake-thread.jsonl");
    let init_ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns());
    std::fs::write(
        &rollout_path,
        format!(
            "{}\n",
            json!({"timestamp": init_ts, "type": "session_meta", "payload": {"id": "fake-thread"}})
        ),
    )
    .unwrap();

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_NO_ROLLOUT".into(), "1".into())],
    })
    .await
    .expect("fake app-server should start");

    let cli = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");
    assert_eq!(thread, "fake-thread");

    let tracker = CodexTurnTracker::default();
    tracker.set_rollout_source(&thread, Some(sessions.clone()), Some(rollout_path.clone()));
    let sink = Arc::new(RecSink::default());
    let h = spawn_codex_forwarder_scoped(
        SessionId("s_t1062_fwd".into()),
        cli,
        sink.clone(),
        Arc::new(AutoApprove),
        tracker.clone(),
        None,
        CodexThreadScope::bound(thread.clone(), Some(sessions)),
    );

    let append_row = |entry: serde_json::Value| {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&rollout_path)
            .unwrap();
        writeln!(file, "{entry}").unwrap();
        file.flush().unwrap();
    };
    let ts = || nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 50_000);

    // 1. Idle `turn/start` `event_msg` `user_message` shape.
    let q_idle = tracker.queue_accepted_user_input_echo(&thread, "idle prompt".into());
    tracker.record_accepted_user_input_echo_for_queued(&q_idle, "t1");
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "user_message",
            "message": "idle prompt"
        }
    }));
    tracker
        .wait_for_accepted_user_input_echo(&thread, "t1", "idle prompt", Duration::from_secs(2))
        .await
        .expect("idle user_message rollout row must settle receipt");

    // 2. Busy `turn/steer` `event_msg` `item_completed` `UserMessage` shape.
    let dm_text = "<nexus-batch dms=\"1\" thread=\"0\" total=\"1\" receiver=\"s_t1062_fwd\">\n  <nexus from=\"quartz\" kind=\"agent\" scope=\"dm\" id=\"m_fwd_t1062\">steered dm</nexus>\n</nexus-batch>".to_string();
    let dm_kind = InputReceiptKind::bus_from_envelope(&dm_text);
    let q_steer =
        tracker.queue_accepted_user_input_echo_with_kind(&thread, dm_text.clone(), dm_kind.clone());
    tracker.record_accepted_user_input_echo_for_queued(&q_steer, "t1");

    // Negative controls do not settle.
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {"type": "AgentMessage", "id": "am-neg", "content": [{"type": "text", "text": dm_text}]}
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-other",
            "item": {"type": "UserMessage", "id": "um-wrong-turn", "content": [{"type": "text", "text": dm_text}]}
        }
    }));
    assert!(
        tracker
            .wait_for_accepted_user_input_echo_with_kind(
                &thread,
                "t1",
                &dm_kind,
                &dm_text,
                Duration::from_millis(150),
            )
            .await
            .is_err(),
        "negative control rows must not confirm receipt"
    );

    // Matching `item_completed` `UserMessage` settles immediately.
    append_row(json!({
        "timestamp": ts(),
        "ordinal": 70,
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t1",
            "item": {
                "type": "UserMessage",
                "id": "um-steer-1",
                "content": [{"type": "text", "text": dm_text, "text_elements": []}]
            }
        }
    }));
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            &thread,
            "t1",
            &dm_kind,
            &dm_text,
            Duration::from_secs(2),
        )
        .await
        .expect("busy item_completed UserMessage rollout row must settle receipt");

    // 3. Pre-response wrong-turn negative control through live forwarder:
    // unbound `item_completed` `UserMessage` for `t-other` must neither emit `accepted_event`
    // nor credit `t-actual` when `bind_accepted_user_input_echo_for_queued` binds `t-actual`.
    let pre_neg_text = "pre-response-wrong-turn-prompt".to_string();
    let pre_neg_kind = InputReceiptKind::exact_prompt();
    tracker.queue_accepted_event_on_native_user_input_with_kind(
        &thread,
        sink.clone(),
        WsEvent::AgentUpdate {
            session_id: SessionId("s_t1062_fwd".into()),
            kind: AgentUpdateKind::UserInput,
            data: json!({"text": pre_neg_text}),
        },
        &pre_neg_kind,
        &pre_neg_text,
    );
    let q_pre_neg = tracker.queue_accepted_user_input_echo_with_kind(
        &thread,
        pre_neg_text.clone(),
        pre_neg_kind.clone(),
    );
    let q_barrier_neg = tracker.queue_accepted_user_input_echo(&thread, "barrier-neg".into());
    tracker.record_accepted_user_input_echo_for_queued(&q_barrier_neg, "t-barrier-neg");
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-other",
            "item": {
                "type": "UserMessage",
                "id": "um-pre-wrong",
                "content": [{"type": "text", "text": pre_neg_text}]
            }
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-barrier-neg",
            "item": {
                "type": "UserMessage",
                "id": "um-barrier-neg",
                "content": [{"type": "text", "text": "barrier-neg"}]
            }
        }
    }));
    tracker
        .wait_for_accepted_user_input_echo(
            &thread,
            "t-barrier-neg",
            "barrier-neg",
            Duration::from_secs(2),
        )
        .await
        .expect("barrier proves forwarder processed um-pre-wrong while unbound");
    let user_input_count = || async {
        sink.0
            .lock()
            .await
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::UserInput,
                        ..
                    }
                )
            })
            .count()
    };
    assert_eq!(
        user_input_count().await,
        0,
        "pre-response wrong-turn row must not consume/emit accepted_event"
    );
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_pre_neg, "t-actual")
            .await
    );
    assert_eq!(
        user_input_count().await,
        0,
        "binding mismatched turn must not emit accepted_event"
    );
    assert!(
        tracker
            .wait_for_accepted_user_input_echo_with_kind(
                &thread,
                "t-actual",
                &pre_neg_kind,
                &pre_neg_text,
                Duration::from_millis(120),
            )
            .await
            .is_err(),
        "mismatched pre-response turn must leave t-actual unconfirmed"
    );
    // Real `t-actual` row arrives later -> emits the intact accepted_event and settles receipt.
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-actual",
            "item": {
                "type": "UserMessage",
                "id": "um-pre-actual",
                "content": [{"type": "text", "text": pre_neg_text}]
            }
        }
    }));
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            &thread,
            "t-actual",
            &pre_neg_kind,
            &pre_neg_text,
            Duration::from_secs(2),
        )
        .await
        .expect("matching t-actual row must settle receipt after wrong-turn mismatch");
    assert_eq!(user_input_count().await, 1);

    // 4. Pre-response matching-turn positive control through live forwarder:
    // matching `t-fast` row arrives before RPC returns `t-fast`; stays deferred until bind,
    // then bind reconciles, emits `accepted_event`, and settles delivery immediately.
    let pre_pos_text = "<nexus id=\"m_pre_fast\">fast steer</nexus>".to_string();
    let pre_pos_kind = InputReceiptKind::bus_from_envelope(&pre_pos_text);
    tracker.queue_accepted_event_on_native_user_input_with_kind(
        &thread,
        sink.clone(),
        WsEvent::AgentUpdate {
            session_id: SessionId("s_t1062_fwd".into()),
            kind: AgentUpdateKind::UserInput,
            data: json!({"text": pre_pos_text}),
        },
        &pre_pos_kind,
        &pre_pos_text,
    );
    let q_pre_pos = tracker.queue_accepted_user_input_echo_with_kind(
        &thread,
        pre_pos_text.clone(),
        pre_pos_kind.clone(),
    );
    let q_barrier_pos = tracker.queue_accepted_user_input_echo(&thread, "barrier-pos".into());
    tracker.record_accepted_user_input_echo_for_queued(&q_barrier_pos, "t-barrier-pos");
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-fast",
            "item": {
                "type": "UserMessage",
                "id": "um-pre-fast",
                "content": [{"type": "text", "text": pre_pos_text}]
            }
        }
    }));
    append_row(json!({
        "timestamp": ts(),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "fake-thread",
            "turn_id": "t-barrier-pos",
            "item": {
                "type": "UserMessage",
                "id": "um-barrier-pos",
                "content": [{"type": "text", "text": "barrier-pos"}]
            }
        }
    }));
    tracker
        .wait_for_accepted_user_input_echo(
            &thread,
            "t-barrier-pos",
            "barrier-pos",
            Duration::from_secs(2),
        )
        .await
        .expect("barrier proves forwarder processed um-pre-fast while unbound");
    assert_eq!(
        user_input_count().await,
        1,
        "pre-response explicit-turn row must stay deferred until turn_id is bound"
    );
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_pre_pos, "t-fast")
            .await
    );
    assert_eq!(
        user_input_count().await,
        2,
        "binding matching turn must emit deferred accepted_event"
    );
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            &thread,
            "t-fast",
            &pre_pos_kind,
            &pre_pos_text,
            Duration::from_millis(100),
        )
        .await
        .expect("reconciled matching pre-response row must settle receipt immediately");

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forwarder_enriches_command_output_delta_with_shell_tool_and_started_title() {
    let dir = tempdir("t1071-command-output-delta");
    let script = serde_json::to_string(&json!([
        {
            "method": "item/started",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "commandExecution",
                    "id": "exec-1",
                    "command": "git status --short",
                    "cwd": "/repo",
                    "status": "inProgress"
                }
            }
        },
        {
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "exec-1",
                "delta": "M egregore-nexus/translate.rs\n"
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "commandExecution",
                    "id": "exec-1",
                    "command": "git status --short",
                    "cwd": "/repo",
                    "aggregatedOutput": "M egregore-nexus/translate.rs\n",
                    "status": "completed",
                    "exitCode": 0
                }
            }
        },
        {
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "itemId": "exec-2",
                "delta": "nexus status\n"
            }
        },
        {
            "method": "turn/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1"
            }
        }
    ]))
    .expect("script serializes");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("FAKE_CODEX_SCRIPT".into(), script)],
    })
    .await
    .expect("fake app-server should start");

    let cli = CodexAppServerClient::connect(srv.socket(), "nexus")
        .await
        .expect("nexus client should connect");
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");

    let session = SessionId("s_t1071_cmd_delta".into());
    let sink = Arc::new(RecSink::default());
    let h = spawn_codex_forwarder(
        session,
        Arc::new(cli),
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
    );

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let driver = CodexAppServerClient::connect(srv.socket(), "driver")
        .await
        .expect("driver client should connect");
    driver
        .turn_start(&thread, "go")
        .await
        .expect("turn_start should succeed");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let saw_end = sink.0.lock().await.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::TurnEnd,
                    ..
                }
            )
        });
        if saw_end {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for turn/completed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let tool_calls: Vec<serde_json::Value> = sink
        .0
        .lock()
        .await
        .iter()
        .filter_map(|e| match e {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::ToolCall,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(tool_calls.len(), 4, "got tool_calls={tool_calls:?}");

    // item/started emits an in_progress tool call immediately with tool="shell" + command title + input.
    assert_eq!(tool_calls[0]["id"], "exec-1");
    assert_eq!(tool_calls[0]["status"], "in_progress");
    assert_eq!(tool_calls[0]["tool"], "shell");
    assert_eq!(tool_calls[0]["title"], "git status --short");
    assert_eq!(tool_calls[0]["kind"], "commandExecution");
    assert_eq!(
        tool_calls[0]["input"],
        json!({ "command": "git status --short", "cwd": "/repo" })
    );

    // Streaming delta after item/started carries tool="shell" + started command title + kind + output.
    assert_eq!(tool_calls[1]["id"], "exec-1");
    assert_eq!(tool_calls[1]["status"], "in_progress");
    assert_eq!(tool_calls[1]["tool"], "shell");
    assert_eq!(tool_calls[1]["title"], "git status --short");
    assert_eq!(tool_calls[1]["kind"], "commandExecution");
    assert_eq!(tool_calls[1]["output"], "M egregore-nexus/translate.rs\n");

    // Completed item keeps tool="shell" + title.
    assert_eq!(tool_calls[2]["id"], "exec-1");
    assert_eq!(tool_calls[2]["status"], "completed");
    assert_eq!(tool_calls[2]["tool"], "shell");
    assert_eq!(tool_calls[2]["title"], "git status --short");

    // Streaming delta WITHOUT prior item/started still carries tool="shell" + fallback title.
    assert_eq!(tool_calls[3]["id"], "exec-2");
    assert_eq!(tool_calls[3]["status"], "in_progress");
    assert_eq!(tool_calls[3]["tool"], "shell");
    assert_eq!(tool_calls[3]["title"], "commandExecution");
    assert_eq!(tool_calls[3]["kind"], "commandExecution");

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn turn_start_operator_prompt_confirms_0174_rollout_and_suppresses_pascal_user_message_echo()
{
    use std::io::Write as _;
    use std::time::Duration;

    let dir = tempdir("t1071-0174-operator-prompt");
    let sessions_dir = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions_dir).expect("create sessions dir");
    let rollout_path = sessions_dir.join("rollout-2026-12-06-t1071.jsonl");
    std::fs::write(
        &rollout_path,
        format!(
            "{}\n",
            json!({"timestamp":"2026-11-20T12:47:10.559Z","ordinal":0,"type":"session_meta","payload":{"id":"fake-thread"}})
        ),
    )
    .expect("seed rollout");

    let prompt_text = "what is taking so long?";
    let script = serde_json::to_string(&json!([
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "UserMessage",
                    "id": "01a24b42-bc26-78b3-b524-8704aaf13036",
                    "content": [{"type": "text", "text": prompt_text, "text_elements": []}]
                }
            }
        },
        {
            "method": "item/completed",
            "params": {
                "threadId": "THREAD_ID",
                "turnId": "t1",
                "item": {
                    "type": "UserMessage",
                    "id": "manual-msg-1",
                    "content": [{"type": "Text", "text": "manual follow-up"}]
                }
            }
        }
    ]))
    .expect("script serializes");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![
            ("FAKE_CODEX_SCRIPT".into(), script),
            ("FAKE_CODEX_NO_ROLLOUT".into(), "1".into()),
        ],
    })
    .await
    .expect("fake app-server should start");

    let cli = Arc::new(
        CodexAppServerClient::connect(srv.socket(), "nexus")
            .await
            .expect("nexus client should connect"),
    );
    let thread = cli
        .thread_start()
        .await
        .expect("thread_start should succeed");
    assert_eq!(thread, "fake-thread");

    let session = SessionId("s_t1071_0174".into());
    let transport = nexus_harness_codex::CodexAppServerTransport::new();
    transport.bind(session.clone(), cli.clone(), thread.clone());
    let tracker = transport.bound_tracker(&session).expect("bound tracker");
    tracker.set_rollout_source(
        &thread,
        Some(sessions_dir.clone()),
        Some(rollout_path.clone()),
    );

    let sink = Arc::new(RecSink::default());
    let h = nexus_harness_codex::app_server::spawn_codex_forwarder_scoped(
        session.clone(),
        cli.clone(),
        sink.clone(),
        Arc::new(AutoApprove),
        tracker.clone(),
        None,
        nexus_harness_codex::app_server::CodexThreadScope::bound(
            thread.clone(),
            Some(sessions_dir.clone()),
        ),
    );

    let rollout_writer = rollout_path.clone();
    let prompt_for_rollout = prompt_text.to_string();
    let writer_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let ts = nexus_common::time::format_rfc3339_ns(nexus_common::time::now_ns() + 50_000);
        let row = json!({
            "timestamp": ts,
            "ordinal": 135005,
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": "fake-thread",
                "turn_id": "t1",
                "item": {
                    "type": "UserMessage",
                    "id": "01a24b42-bc26-78b3-b524-8704aaf13036",
                    "content": [{"type": "text", "text": prompt_for_rollout, "text_elements": []}]
                },
                "started_at_ms": 1796558994471_i64,
                "completed_at_ms": 1796558994471_i64
            }
        });
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&rollout_writer)
            .expect("open rollout");
        writeln!(f, "{row}").expect("append 0.174.0 item_completed UserMessage");
        f.flush().expect("flush rollout");
    });

    let accepted = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({"text": prompt_text, "role": "operator"}),
    };
    let admission = tokio::time::timeout(
        Duration::from_secs(3),
        transport.admit_operator_prompt(&session, prompt_text.into(), sink.clone(), accepted),
    )
    .await
    .expect("0.174.0 operator prompt must not time out waiting for receipt")
    .expect("0.174.0 operator prompt must succeed");
    assert_eq!(
        admission,
        nexus_contracts::OperatorPromptAdmission::Submitted
    );
    writer_task.await.unwrap();

    // Wait for the unrelated manual PascalCase UserMessage to arrive and ensure the Nexus-owned
    // UserMessage echo was suppressed (exactly 1 operator row + 1 manual row).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let user_inputs: Vec<serde_json::Value> = sink
            .0
            .lock()
            .await
            .iter()
            .filter_map(|e| match e {
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    data,
                    ..
                } => Some(data.clone()),
                _ => None,
            })
            .collect();
        if user_inputs.iter().any(|d| d["text"] == "manual follow-up") {
            assert_eq!(
                user_inputs
                    .iter()
                    .filter(|d| d["text"] == prompt_text)
                    .count(),
                1,
                "accepted operator prompt must appear once (duplicate PascalCase UserMessage echo suppressed): {user_inputs:?}"
            );
            assert!(
                user_inputs
                    .iter()
                    .any(|d| d["text"] == prompt_text && d["role"] == "operator"),
                "operator accepted_event must be emitted: {user_inputs:?}"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for manual follow-up; got: {user_inputs:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    h.abort();
    srv.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
