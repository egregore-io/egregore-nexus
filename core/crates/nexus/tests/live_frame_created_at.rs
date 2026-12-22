//! End-to-end daemon timestamp preservation tests:
//! - Claude native forwarder preserves hook `at` (`UserPromptSubmit`) and transcript RFC 3339
//!   `timestamp` (assistant text & tool calls) as `data.createdAt` (Unix ms) instead of dropping them.
//! - `WsSink::emit` writes `data.createdAt` into `mem.stream_events.created_at` and live
//!   `GatewayStreamPublisher` frames, and catch-up stamps `createdAt` from `stream_events.created_at`.
//! - `agent_session_materializer` preserves each message's real `createdAt` in both
//!   `agent_session_messages.created_at` and every block in `content_json`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};

use nexus::daemon::agent_session_materializer::materialize_agent_update;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::services::ws_sink::WsSink;
use nexus_contracts::events::{AgentUpdateKind, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;
use nexus_harness_claude::native::forwarder::forward_once;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_store::repos::{AgentSessionMessages, StreamEvents};
use nexus_store::Store;

struct CaptureSink {
    events: Mutex<Vec<WsEvent>>,
}

impl CaptureSink {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<WsEvent> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[tokio::test]
async fn claude_forwarder_preserves_hook_at_and_transcript_timestamp_on_agent_updates() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_ts_claude".to_string());
    let paths = ClaudeNativeBridgePaths::from_bridge_dir(dir.path().to_path_buf());
    let transcript_path = paths.bridge_dir.join("transcript.jsonl");
    if let Some(parent) = paths.hook_log_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: session.clone(),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: None,
            launch_cwd: dir.path().to_path_buf(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();

    // Seed past timestamps: hook at 2026-12-21T05:33:00.000Z, assistant at 05:33:15.000Z.
    let hook_at_ms: u64 = 1_797_831_180_000;
    let assistant_iso = "2026-12-21T05:33:15.000Z";
    let assistant_expected_ms: u64 = 1_797_831_195_000;

    let hook_line = json!({
        "at": hook_at_ms,
        "event": "UserPromptSubmit",
        "payload": {
            "hook_event_name": "UserPromptSubmit",
            "session_id": "native-s1",
            "transcript_path": transcript_path.to_string_lossy(),
            "prompt_id": "prompt-1",
            "prompt": "past user prompt"
        }
    });
    std::fs::write(&paths.hook_log_path, format!("{hook_line}\n")).unwrap();

    let transcript_line = json!({
        "type": "assistant",
        "sessionId": "native-s1",
        "timestamp": assistant_iso,
        "message": {
            "id": "msg_past_1",
            "role": "assistant",
            "content": [
                { "type": "text", "text": "past assistant reply" },
                { "type": "tool_use", "id": "tu_1", "name": "Read", "input": { "path": "a.rs" } }
            ],
            "stop_reason": "end_turn"
        }
    });
    std::fs::write(&transcript_path, format!("{transcript_line}\n")).unwrap();
    std::fs::write(&paths.message_delta_log_path, "").unwrap();

    let sink = Arc::new(CaptureSink::new());
    let stats = forward_once(
        Arc::clone(&store),
        session.clone(),
        paths,
        Arc::clone(&sink) as Arc<dyn EventSink>,
    )
    .await
    .unwrap();
    assert!(stats.user_input_events >= 1);
    assert!(stats.text_events >= 1);
    assert!(stats.tool_call_events >= 1);

    let events = sink.take();
    let user_ts = events.iter().find_map(|ev| match ev {
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::UserInput,
            data,
            ..
        } => data.get("createdAt").and_then(Value::as_u64),
        _ => None,
    });
    let text_ts = events.iter().find_map(|ev| match ev {
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::Text,
            data,
            ..
        } => data.get("createdAt").and_then(Value::as_u64),
        _ => None,
    });
    let tool_ts = events.iter().find_map(|ev| match ev {
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::ToolCall,
            data,
            ..
        } => data.get("createdAt").and_then(Value::as_u64),
        _ => None,
    });

    assert_eq!(
        user_ts,
        Some(hook_at_ms),
        "UserInput must preserve hook `at` timestamp"
    );
    assert_eq!(
        text_ts,
        Some(assistant_expected_ms),
        "Assistant Text must preserve transcript RFC 3339 timestamp"
    );
    assert_eq!(
        tool_ts,
        Some(assistant_expected_ms),
        "ToolCall must preserve transcript RFC 3339 timestamp"
    );
}

#[tokio::test]
async fn ws_sink_and_materializer_preserve_past_created_at_across_stream_and_messages() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let session = SessionId("s_ts_sink".to_string());
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let ws_sink = WsSink::new(64, Some(Arc::clone(&store))).with_gateway_stream(publisher);

    let past_user_ms: i64 = 1_797_831_180_000;
    let past_reply_ms: i64 = 1_797_831_195_000;

    ws_sink
        .emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "text": "earlier prompt",
                "clientMessageId": "cm_1",
                "createdAt": past_user_ms,
            }),
        })
        .await;
    ws_sink
        .emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({
                "text": "earlier reply",
                "itemId": "item_1",
                "createdAt": past_reply_ms,
            }),
        })
        .await;

    // 1. Live GatewayStreamPublisher frames carry the exact past createdAt.
    let mut live_timestamps = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        if let nexus::daemon::gateway_stream_socket::GatewayStreamFrame::AgentUpdate {
            kind,
            data,
            ..
        } = frame
        {
            live_timestamps.push((kind, data.get("createdAt").and_then(Value::as_i64)));
        }
    }
    assert!(live_timestamps.contains(&(AgentUpdateKind::UserInput, Some(past_user_ms))));
    assert!(live_timestamps.contains(&(AgentUpdateKind::Text, Some(past_reply_ms))));

    // 2. Volatile `mem.stream_events` rows store the past `created_at` column too.
    let (rows, _) = StreamEvents::new(&store)
        .since_with_eviction(&session, 0)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].created_at, past_user_ms);
    assert_eq!(rows[1].created_at, past_reply_ms);

    // 3. Turn-end materialization preserves per-message `created_at` and per-block `createdAt`.
    let end_id = StreamEvents::new(&store)
        .append(&session, "turn_end", "{}")
        .await
        .unwrap();
    materialize_agent_update(
        &store,
        &session,
        end_id,
        AgentUpdateKind::TurnEnd,
        &json!({}),
    )
    .await
    .unwrap();

    let messages = AgentSessionMessages::new(&store)
        .messages_for_session(&session, 10)
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, "user");
    assert_eq!(messages[0].created_at, past_user_ms);
    let user_content: Value = serde_json::from_str(&messages[0].content_json).unwrap();
    assert_eq!(user_content["blocks"][0]["createdAt"], json!(past_user_ms));

    assert_eq!(messages[1].role, "assistant");
    assert_eq!(messages[1].created_at, past_reply_ms);
    let asst_content: Value = serde_json::from_str(&messages[1].content_json).unwrap();
    assert_eq!(asst_content["blocks"][0]["createdAt"], json!(past_reply_ms));
}
