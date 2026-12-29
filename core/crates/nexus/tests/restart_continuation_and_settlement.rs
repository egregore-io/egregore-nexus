//! End-to-end Core tests for headed Claude post-restart turn continuation:
//! - Adopting an in-flight headed Claude turn at EOF after a Core restart marks trailing
//!   assistant output and its `TurnEnd` with `incompleteContinuation: true` so neither Gateway
//!   nor `session.turn_saved` can certify a partial tail as complete.
//! - Adopting an in-flight headed Claude turn when only `Stop` arrives after restart delivers
//!   an incomplete `TurnEnd` instead of dropping it on an idle lane.
//! - Adopting an already-idle headed Claude session drops stray duplicate `Stop` hooks while
//!   allowing subsequent fresh turns to complete normally without `incompleteContinuation`.

use std::collections::HashSet;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use nexus::daemon::core_events::{CoreEventFilter, CoreEventHub, SubscriberDelivery};
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::services::ws_sink::WsSink;
use nexus_contracts::{AgentUpdateKind, SessionId, WsEvent};
use nexus_harness_claude::native::bridge::{write_launch_settings, ClaudeNativeBridgePaths};
use nexus_harness_claude::native::forwarder::{file_identity, forward_once};
use nexus_harness_claude::storage::{
    ClaudeRuntimeInitialCursors, ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};

fn all_live_filter() -> CoreEventFilter {
    CoreEventFilter {
        events: ["live.piece", "live.agent_status"]
            .into_iter()
            .map(str::to_string)
            .collect::<HashSet<_>>(),
        sessions: None,
        agents: None,
    }
}

async fn setup_session(store: &Store, agent_id: &str, session_id: &SessionId) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: "default".to_string(),
            name: Some("worker".to_string()),
            default_harness: Some("claude".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.0.clone(),
            agent_id: agent_id.to_string(),
            harness: "claude".to_string(),
            cwd: None,
            transport: Some("pty".to_string()),
            presence: Some("busy".to_string()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("worker".to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".to_string(),
            transport: Some("pty".to_string()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1, presence = 'busy' WHERE session_id = ?2",
            libsql::params![agent_id, session_id.0.clone()],
        )
        .await
        .unwrap();
}

fn append_line(path: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{line}").unwrap();
}

fn prompt_hook(prompt_id: &str, text: &str, at_ms: u64) -> String {
    json!({
        "at": at_ms,
        "event": "UserPromptSubmit",
        "payload": {
            "hook_event_name": "UserPromptSubmit",
            "session_id": "native-claude-session",
            "prompt_id": prompt_id,
            "prompt": text,
        }
    })
    .to_string()
}

fn stop_hook(prompt_id: &str, at_ms: u64) -> String {
    json!({
        "at": at_ms,
        "event": "Stop",
        "payload": {
            "hook_event_name": "Stop",
            "session_id": "native-claude-session",
            "prompt_id": prompt_id,
            "reason": "end_turn",
        }
    })
    .to_string()
}

fn message_delta(msg_id: &str, delta: &str, at_ms: u64) -> String {
    json!({
        "at": at_ms,
        "event": "MessageDisplay",
        "payload": {
            "hook_event_name": "MessageDisplay",
            "session_id": "native-claude-session",
            "message_id": msg_id,
            "delta": delta,
        }
    })
    .to_string()
}

async fn drain_live_frames(sub: &nexus::daemon::core_events::CoreEventSubscription) -> Vec<Value> {
    let mut out = Vec::new();
    while let Ok(delivery) =
        tokio::time::timeout(std::time::Duration::from_millis(30), sub.next()).await
    {
        if let SubscriberDelivery::Frame { frame, .. } = delivery {
            out.push(frame.to_wire_json(1));
        }
    }
    out
}

fn drain_gateway_updates(
    rx: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
) -> Vec<(AgentUpdateKind, Value)> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        if let GatewayStreamFrame::AgentUpdate { kind, data, .. } = frame {
            out.push((kind, data));
        }
    }
    out
}

fn drain_ws_updates(
    rx: &mut tokio::sync::broadcast::Receiver<nexus_contracts::Notification>,
) -> Vec<(AgentUpdateKind, Value)> {
    let mut out = Vec::new();
    while let Ok(notif) = rx.try_recv() {
        if let Some(Ok(WsEvent::AgentUpdate { kind, data, .. })) =
            notif.params.map(serde_json::from_value::<WsEvent>)
        {
            out.push((kind, data));
        }
    }
    out
}

#[tokio::test]
async fn headed_claude_core_restart_between_chunks_marks_tail_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_restart_between_chunks".into());
    setup_session(&store, "ag_restart_between_chunks", &session).await;

    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    write_launch_settings(&paths, "worker", "default", "/usr/bin/nexus").unwrap();

    // Before Core restart: prompt submitted and opening answer chunk already written, no Stop yet.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-before", "explain the architecture", 1_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-before", "First half before Core restart. ", 1_100),
    );

    // Fresh Core starts with empty WsSink and empty claude_runtime_state; first pass adopts at EOF.
    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let mut gw_rx = gw.subscribe();
    let ws = Arc::new(WsSink::new(64, Some(store.clone())).with_gateway_stream(gw));
    ws.attach_core_events(hub.clone());
    let mut ws_rx = ws.subscribe();
    let (live_sub, _) = hub.subscribe(all_live_filter());

    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();
    assert!(drain_gateway_updates(&mut gw_rx).is_empty());
    assert!(drain_ws_updates(&mut ws_rx).is_empty());
    assert!(drain_live_frames(&live_sub).await.is_empty());

    // Claude finishes the in-flight answer with a trailing chunk and Stop after Core restarted.
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-after", "Second half after Core restart.", 1_200),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-before", 1_300));

    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();

    let gw_tail = drain_gateway_updates(&mut gw_rx);
    let ws_tail = drain_ws_updates(&mut ws_rx);
    let live_tail = drain_live_frames(&live_sub).await;

    let gw_text = gw_tail
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::Text)
        .map(|(_, data)| data)
        .expect("trailing chunk must reach Gateway");
    let gw_end = gw_tail
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("trailing TurnEnd must reach Gateway");

    assert_eq!(
        gw_text
            .get("incompleteContinuation")
            .and_then(Value::as_bool),
        Some(true),
        "post-restart trailing chunk must carry incompleteContinuation=true: {gw_text}"
    );
    assert_eq!(
        gw_end.get("incompleteContinuation").and_then(Value::as_bool),
        Some(true),
        "post-restart TurnEnd must carry incompleteContinuation=true so the tail cannot certify complete: {gw_end}"
    );
    assert!(
        gw_end.get("_provenBoundary").is_none(),
        "internal _provenBoundary marker must never leak on the wire: {gw_end}"
    );
    assert_eq!(gw_text["turnId"], gw_end["turnId"]);
    assert_eq!(gw_text["pieceSeq"], 1);
    assert_eq!(gw_end["pieceSeq"], 2);
    assert_eq!(gw_end["pieceCount"], 2);
    assert_eq!(ws_tail.len(), 2);
    assert!(live_tail.iter().any(|frame| {
        frame["event"] == "live.piece"
            && frame["data"]["pieceKind"] == "turn_end"
            && frame["data"]["payload"]["incompleteContinuation"] == true
    }));

    // Next fresh turn after the incomplete continuation closes must be complete (not incomplete).
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-next", "fresh question", 2_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-next", "Full answer to fresh question.", 2_100),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-next", 2_200));

    forward_once(store, session, paths, ws).await.unwrap();
    let gw_next = drain_gateway_updates(&mut gw_rx);
    let next_end = gw_next
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("fresh turn TurnEnd must reach Gateway");
    assert_ne!(next_end["turnId"], gw_end["turnId"]);
    assert!(
        next_end.get("incompleteContinuation").is_none(),
        "fresh turn after post-restart tail must not be marked incomplete: {next_end}"
    );
    assert_eq!(next_end["pieceSeq"], 3);
    assert_eq!(next_end["pieceCount"], 3);
}

#[tokio::test]
async fn headed_claude_core_restart_with_end_only_delivers_incomplete_turn_end() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_restart_end_only".into());
    setup_session(&store, "ag_restart_end_only", &session).await;

    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    write_launch_settings(&paths, "worker", "default", "/usr/bin/nexus").unwrap();

    // Before Core restart: prompt + full text already flushed, Stop has not arrived yet.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-before", "finish the note", 1_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-before", "Complete body emitted before restart.", 1_100),
    );

    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let mut gw_rx = gw.subscribe();
    let ws = Arc::new(WsSink::new(64, Some(store.clone())).with_gateway_stream(gw));
    ws.attach_core_events(hub.clone());
    let mut ws_rx = ws.subscribe();
    let (live_sub, _) = hub.subscribe(all_live_filter());

    // First pass after Core restart adopts at EOF.
    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();
    assert!(drain_gateway_updates(&mut gw_rx).is_empty());

    // Only Stop arrives after Core restarted (no further text chunk).
    append_line(&paths.hook_log_path, &stop_hook("prompt-before", 1_300));
    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();

    let gw_tail = drain_gateway_updates(&mut gw_rx);
    let ws_tail = drain_ws_updates(&mut ws_rx);
    let live_tail = drain_live_frames(&live_sub).await;

    let gw_end = gw_tail
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("lone post-restart Stop on an adopted in-flight turn must not be dropped");
    assert_eq!(
        gw_end
            .get("incompleteContinuation")
            .and_then(Value::as_bool),
        Some(true),
        "lone post-restart TurnEnd must be marked incompleteContinuation=true: {gw_end}"
    );
    assert_eq!(gw_end["pieceSeq"], 1);
    assert_eq!(gw_end["pieceCount"], 1);
    assert!(gw_end.get("_provenBoundary").is_none());
    assert_eq!(ws_tail.len(), 1);
    assert!(live_tail.iter().any(|frame| {
        frame["event"] == "live.piece"
            && frame["data"]["pieceKind"] == "turn_end"
            && frame["data"]["payload"]["incompleteContinuation"] == true
    }));

    // Subsequent fresh turn completes normally.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-next", "next question", 2_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-next", "Next full reply.", 2_100),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-next", 2_200));

    forward_once(store, session, paths, ws).await.unwrap();
    let gw_next = drain_gateway_updates(&mut gw_rx);
    let next_end = gw_next
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("fresh turn TurnEnd must arrive");
    assert!(next_end.get("incompleteContinuation").is_none());
    assert_eq!(next_end["pieceCount"], 3);
}

#[tokio::test]
async fn headed_claude_core_restart_while_idle_drops_stray_stop_and_completes_next_turn() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_restart_while_idle".into());
    setup_session(&store, "ag_restart_while_idle", &session).await;

    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    write_launch_settings(&paths, "worker", "default", "/usr/bin/nexus").unwrap();

    // Before Core restart: previous turn ALREADY finished with Stop.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-done", "already finished", 1_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-done", "Already done.", 1_100),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-done", 1_200));

    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let mut gw_rx = gw.subscribe();
    let ws = Arc::new(WsSink::new(64, Some(store.clone())).with_gateway_stream(gw));
    ws.attach_core_events(hub.clone());

    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();
    assert!(drain_gateway_updates(&mut gw_rx).is_empty());

    // A stray duplicate Stop after an idle restart must still be dropped.
    append_line(&paths.hook_log_path, &stop_hook("prompt-done", 1_500));
    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();
    assert!(
        drain_gateway_updates(&mut gw_rx).is_empty(),
        "stray Stop on an already-idle adopted session must be dropped"
    );

    // Next fresh turn completes cleanly without incompleteContinuation.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-fresh", "fresh prompt", 2_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-fresh", "Fresh answer.", 2_100),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-fresh", 2_200));

    forward_once(store, session, paths, ws).await.unwrap();
    let gw_next = drain_gateway_updates(&mut gw_rx);
    let next_end = gw_next
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("fresh turn TurnEnd must arrive");
    assert!(next_end.get("incompleteContinuation").is_none());
    assert_eq!(next_end["pieceCount"], 3);
}

#[tokio::test]
async fn headed_claude_core_restart_with_seeded_sidecar_cursors_marks_tail_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_restart_seeded_sidecar".into());
    setup_session(&store, "ag_restart_seeded_sidecar", &session).await;

    let paths = ClaudeNativeBridgePaths::new(dir.path(), &session);
    write_launch_settings(&paths, "worker", "default", "/usr/bin/nexus").unwrap();

    // Before Core restart: prompt + opening chunk already on disk.
    append_line(
        &paths.hook_log_path,
        &prompt_hook("prompt-seeded", "seeded mid-turn question", 1_000),
    );
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-seeded-before", "Before restart via sidecar.", 1_100),
    );

    // Simulate prepare_claude_native_runtime pre-seeding claude_runtime_state at EOF before forward_once.
    let hook_meta = std::fs::symlink_metadata(&paths.hook_log_path).unwrap();
    let delta_meta = std::fs::symlink_metadata(&paths.message_delta_log_path).unwrap();
    ClaudeRuntimeStateRepo::new(&store)
        .upsert_launch_with_initial_cursors(
            ClaudeRuntimeLaunch {
                runtime_id: session.clone(),
                bridge_dir: paths.bridge_dir.clone(),
                claude_session_id: Some("native-claude-session".into()),
                launch_cwd: dir.path().to_path_buf(),
                transcript_path: Some(paths.bridge_dir.join("transcript.jsonl")),
                bridge_pid: None,
                hook_pids_json: None,
            },
            ClaudeRuntimeInitialCursors {
                hook_cursor: i64::try_from(hook_meta.len()).unwrap(),
                hook_file_id: Some(file_identity(&hook_meta)),
                transcript_cursor: 0,
                transcript_file_id: None,
                message_delta_cursor: i64::try_from(delta_meta.len()).unwrap(),
                message_delta_file_id: Some(file_identity(&delta_meta)),
            },
        )
        .await
        .unwrap();

    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let mut gw_rx = gw.subscribe();
    let ws = Arc::new(WsSink::new(64, Some(store.clone())).with_gateway_stream(gw));
    ws.attach_core_events(hub.clone());

    // First pass sees existing seeded row, adopts continuation state without replaying old bytes.
    forward_once(store.clone(), session.clone(), paths.clone(), ws.clone())
        .await
        .unwrap();
    assert!(drain_gateway_updates(&mut gw_rx).is_empty());

    // Trailing chunk + Stop arrive after restart.
    append_line(
        &paths.message_delta_log_path,
        &message_delta("msg-seeded-after", "Tail after restart.", 1_200),
    );
    append_line(&paths.hook_log_path, &stop_hook("prompt-seeded", 1_300));

    forward_once(store, session, paths, ws).await.unwrap();
    let gw_tail = drain_gateway_updates(&mut gw_rx);
    let gw_text = gw_tail
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::Text)
        .map(|(_, data)| data)
        .expect("tail text must reach Gateway");
    let gw_end = gw_tail
        .iter()
        .find(|(kind, _)| *kind == AgentUpdateKind::TurnEnd)
        .map(|(_, data)| data)
        .expect("tail TurnEnd must reach Gateway");
    assert_eq!(
        gw_text
            .get("incompleteContinuation")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        gw_end
            .get("incompleteContinuation")
            .and_then(Value::as_bool),
        Some(true)
    );
}
