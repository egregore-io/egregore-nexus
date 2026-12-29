//! End-to-end integration test for `live.subscribe` over a real daemon Unix IPC socket in an
//! isolated `NEXUS_HOME` with the Gateway switched off.
//!
//! Verifies that a subscriber receives every live kind over the real socket:
//! - initial `live.snapshot`
//! - main-agent `live.piece` (`user_input` with `clientMessageId`, `thinking`, `tool_call`, `text`, `turn_end`)
//! - helper `live.piece` (`ChildAgentUpdate`, unaffected by main chat's finished step)
//! - `live.agent_status` (with resolved `agentId`)
//! - `live.queue` (two waiting messages)
//! - `live.question` and `live.settled`
//! - chunked byte-by-byte mid-stream `live.filter` update (cancel-safe reader task)
//! - `pieceKind: "turn_recorded"` (from `live.turn_recorded` IPC call)

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::hook_decisions::HookDecisionBroker;
use nexus_common::config::Config;
use nexus_contracts::{
    AgentUpdateKind, ChildResolution, ChildStream, DaemonIpcCall, DaemonIpcCaller,
    DaemonIpcRequest, EventSink, Kind, Presence, SessionId, Tier, WsEvent,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::Sessions;
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

fn local_operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn read_frame(reader: &mut tokio::net::unix::OwnedReadHalf) -> Value {
    let len = tokio::time::timeout(Duration::from_secs(5), reader.read_u32())
        .await
        .expect("timed out waiting for live stream frame length")
        .expect("socket read_u32 failed") as usize;
    assert!(len > 0 && len <= 8 * 1024 * 1024, "invalid frame len {len}");
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buf))
        .await
        .expect("timed out waiting for live stream frame body")
        .expect("socket read_exact failed");
    serde_json::from_slice(&buf).expect("invalid JSON frame on live stream")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_daemon_live_subscribe_delivers_all_kinds_with_gateway_off() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let broker = HookDecisionBroker::open(home.path()).unwrap();

    // Wire a real AppState with NO Gateway (`gateway_stream: None`).
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned())
        .with_hook_decisions(broker);
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // Seed a stand-in agent session in Sessions so `resolve_agent_id` resolves `a_standin`.
    let session_id = SessionId("s_standin".into());
    let agent_id = "a_standin";
    Sessions::new(&store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("standin".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, session_id.0.clone()],
        )
        .await
        .unwrap();

    // Start the real daemon Unix IPC listener in the isolated NEXUS_HOME.
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-e2e-live".into(), home.path())
        .expect("spawn_daemon_ipc failed");
    let sock_path = ipc.endpoint().path.clone();
    let ipc_token = ipc.endpoint().token.clone();

    // Connect subscriber over the real Unix socket and send `live.subscribe` filtered by agentId.
    let stream = UnixStream::connect(&sock_path)
        .await
        .expect("connect to daemon IPC socket");
    let (mut reader, mut write_half) = stream.into_split();

    let sub_req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc_token.clone(),
        request_id: "sub-1".into(),
        caller: Some(local_operator()),
        call: DaemonIpcCall::Query {
            method: "live.subscribe".into(),
            params: json!({
                "agents": [agent_id],
            }),
        },
    };
    daemon_ipc::write_request_frame(&mut write_half, &sub_req)
        .await
        .unwrap();

    // 1. Ack + initial snapshot.
    let ack = read_frame(&mut reader).await;
    assert_eq!(ack["requestId"], "sub-1");
    assert!(ack["error"].is_null(), "subscribe failed: {ack}");
    assert_eq!(ack["result"]["filterEpoch"], 1);

    let snap = read_frame(&mut reader).await;
    assert_eq!(snap["event"], "live.snapshot");
    assert_eq!(snap["filterEpoch"], 1);

    // 2. Stand-in agent emits user_input (with clientMessageId), thinking, tool_call, text, turn_end.
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({
                "clientMessageId": "cm_e2e_1",
                "text": "run the check",
                "program": "claude",
            }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::Thinking,
            data: json!({ "itemId": "th_1", "text": "thinking...", "program": "claude" }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::ToolCall,
            data: json!({ "id": "tc_1", "name": "Bash", "status": "running", "program": "claude" }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "itemId": "txt_1", "text": "all clear", "program": "claude" }),
        })
        .await;
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::TurnEnd,
            data: json!({ "program": "claude" }),
        })
        .await;

    // 3. Helper emits ChildAgentUpdate AFTER main turn finished (must not be dropped).
    state
        .ws
        .emit(WsEvent::ChildAgentUpdate {
            session_id: session_id.clone(),
            child: ChildStream {
                harness: "claude".into(),
                root: "turn-root-1".into(),
                id: Some("helper-e2e-1".into()),
                locator: "helper-e2e-1".into(),
                parent: None,
                parent_ref: None,
                depth: Some(1),
                resolution: ChildResolution::RootVerified,
                evidence: None,
            },
            kind: AgentUpdateKind::Text,
            source_ref: "helper-line-1".into(),
            data: json!({ "itemId": "htxt_1", "text": "helper report" }),
        })
        .await;

    // 4. Agent status transition (must resolve agentId="a_standin" and pass agent filter).
    state
        .ws
        .emit(WsEvent::AgentStatus {
            session_id: session_id.clone(),
            presence: Presence::Busy,
            paused: false,
        })
        .await;

    // 5. Queue state with two waiting messages.
    state.core_events.publish_queue_state(
        Some(agent_id.into()),
        &session_id.0,
        json!({ "pending": 2, "items": [{"id": "q1"}, {"id": "q2"}] }),
        nexus_common::now(),
    );

    // 6. Question opened and settled.
    state.core_events.publish_question(
        Some(agent_id.into()),
        &session_id.0,
        None,
        json!({ "requestId": "req_e2e_1", "prompt": "Run deployment?" }),
        nexus_common::now(),
    );
    state.core_events.publish_question_settled(
        Some(agent_id.into()),
        &session_id.0,
        "req_e2e_1",
        json!({ "requestId": "req_e2e_1", "decision": "yes" }),
        nexus_common::now(),
    );

    // 7. Split a length-prefixed `live.filter` frame across two writes while live frames are
    //    buffered (tests cancel-safety of the dedicated reader task).
    let filter_payload = serde_json::to_vec(&json!({
        "method": "live.filter",
        "params": { "sessions": [session_id.0] },
    }))
    .unwrap();
    let mut framed_filter = Vec::with_capacity(4 + filter_payload.len());
    framed_filter.extend_from_slice(&(filter_payload.len() as u32).to_be_bytes());
    framed_filter.extend_from_slice(&filter_payload);
    let mid = framed_filter.len() / 2;
    write_half.write_all(&framed_filter[..mid]).await.unwrap();
    write_half.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    write_half.write_all(&framed_filter[mid..]).await.unwrap();
    write_half.flush().await.unwrap();

    // 8. Notify `live.turn_recorded` over a second real Unix socket connection.
    let mut ctrl_stream = UnixStream::connect(&sock_path).await.unwrap();
    let rec_req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc_token,
        request_id: "rec-1".into(),
        caller: Some(local_operator()),
        call: DaemonIpcCall::Query {
            method: "live.turn_recorded".into(),
            params: json!({
                "sessionId": session_id.0,
                "step": 1_000_000_001_u64,
            }),
        },
    };
    daemon_ipc::write_request_frame(&mut ctrl_stream, &rec_req)
        .await
        .unwrap();
    let rec_resp = daemon_ipc::read_response_frame(&mut ctrl_stream)
        .await
        .unwrap();
    assert!(
        rec_resp.error.is_none(),
        "live.turn_recorded failed: {rec_resp:?}"
    );

    // Drain frames until we observe every single required kind + filterEpoch 2 + turn_recorded.
    let mut saw_user_input_cm = false;
    let mut saw_thinking = false;
    let mut saw_tool_call = false;
    let mut saw_text = false;
    let mut saw_turn_end = false;
    let mut saw_helper = false;
    let mut saw_status = false;
    let mut saw_queue = false;
    let mut saw_question = false;
    let mut saw_settled = false;
    let mut saw_filter_epoch_2 = false;
    let mut saw_turn_recorded = false;

    for _ in 0..64 {
        let frame = read_frame(&mut reader).await;
        match frame["event"].as_str() {
            Some("live.piece") => {
                assert_eq!(frame["agentId"], agent_id);
                if frame["helperId"] == "helper-e2e-1" {
                    saw_helper = true;
                }
                match frame["data"]["pieceKind"].as_str() {
                    Some("user_input") if frame["clientMessageId"] == "cm_e2e_1" => {
                        saw_user_input_cm = true;
                    }
                    Some("thinking") => saw_thinking = true,
                    Some("tool_call") => saw_tool_call = true,
                    Some("text") if frame["helperId"].is_null() => saw_text = true,
                    Some("turn_end") => saw_turn_end = true,
                    Some("turn_recorded") => saw_turn_recorded = true,
                    _ => {}
                }
            }
            Some("live.agent_status") => {
                assert_eq!(frame["agentId"], agent_id);
                saw_status = true;
            }
            Some("live.queue") => {
                assert_eq!(frame["agentId"], agent_id);
                assert_eq!(frame["data"]["pending"], 2);
                saw_queue = true;
            }
            Some("live.question") => {
                assert_eq!(frame["agentId"], agent_id);
                saw_question = true;
            }
            Some("live.settled") => {
                assert_eq!(frame["agentId"], agent_id);
                saw_settled = true;
            }
            Some("live.snapshot") if frame["filterEpoch"] == 2 => {
                saw_filter_epoch_2 = true;
            }
            _ => {}
        }
        if saw_user_input_cm
            && saw_thinking
            && saw_tool_call
            && saw_text
            && saw_turn_end
            && saw_helper
            && saw_status
            && saw_queue
            && saw_question
            && saw_settled
            && saw_filter_epoch_2
            && saw_turn_recorded
        {
            break;
        }
    }

    assert!(saw_user_input_cm, "missing user_input with clientMessageId");
    assert!(saw_thinking, "missing thinking piece");
    assert!(saw_tool_call, "missing tool_call piece");
    assert!(saw_text, "missing main text piece");
    assert!(saw_turn_end, "missing turn_end piece");
    assert!(saw_helper, "missing helper ChildAgentUpdate piece");
    assert!(saw_status, "missing live.agent_status with agentId");
    assert!(saw_queue, "missing live.queue");
    assert!(saw_question, "missing live.question");
    assert!(saw_settled, "missing live.settled");
    assert!(
        saw_filter_epoch_2,
        "missing chunked live.filter snapshot (filterEpoch=2)"
    );
    assert!(saw_turn_recorded, "missing turn_recorded piece");

    drop(write_half);
    drop(ipc);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_snapshot_reports_recorded_turns_omissions_and_stays_under_frame_limit() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-e2e-bounds".into(), home.path())
        .expect("spawn_daemon_ipc failed");
    let sock_path = ipc.endpoint().path.clone();
    let ipc_token = ipc.endpoint().token.clone();

    // Stop 6 (Core): partial turn saved & recorded while zero subscribers are connected.
    state.core_events.publish_live_piece(
        Some("a_saved".into()),
        "s_saved",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(11),
        Some("st_11".into()),
        Some("t_saved".into()),
        Some(1),
        1_000,
        json!({ "text": "partial saved offline" }),
    );
    state.core_events.publish_turn_recorded(
        Some("a_saved".into()),
        "s_saved",
        None,
        Some(11),
        Some("st_11".into()),
        Some("t_saved".into()),
        None,
        1_100,
    );

    // Stop 8a (Core): >512 frames in one open turn must NOT silently omit frames or completed tools.
    for idx in 1..=519_u64 {
        let (kind, payload) = if idx == 515 {
            (
                "tool_call",
                json!({ "toolCallId": "tc_late_515", "tool": "Bash", "status": "completed", "output": "ok" }),
            )
        } else {
            ("text", json!({ "text": format!("c{idx} ") }))
        };
        state.core_events.publish_live_piece(
            Some("a_long".into()),
            "s_long",
            None,
            None,
            Some("claude".into()),
            kind,
            Some(21),
            Some("st_21".into()),
            Some("t_long".into()),
            Some(idx as i64),
            2_000 + idx as i64,
            payload,
        );
    }
    state.core_events.publish_live_piece(
        Some("a_long".into()),
        "s_long",
        None,
        None,
        Some("claude".into()),
        "turn_end",
        Some(21),
        Some("st_21".into()),
        Some("t_long".into()),
        Some(520),
        2_600,
        json!({}),
    );

    // Stop 8b (Core): 40 parallel turns * ~480 KiB (~19.2 MiB combined, exceeding 16 MiB IPC cap)
    // must NOT disconnect the unfiltered subscriber; snapshot must fit under the frame limit and
    // explicitly declare what was omitted, and subsequent live frames must keep streaming.
    let big_chunk = "x".repeat(48 * 1024);
    for t_idx in 0..40_u64 {
        let sid = format!("s_par_{t_idx:02}");
        let aid = format!("a_par_{t_idx:02}");
        for chunk_idx in 0..10_u64 {
            state.core_events.publish_live_piece(
                Some(aid.clone()),
                &sid,
                None,
                None,
                Some("claude".into()),
                "text",
                Some(100 + t_idx),
                Some(format!("st_par_{t_idx}")),
                Some(format!("t_par_{t_idx}")),
                Some((t_idx * 100 + chunk_idx + 1) as i64),
                3_000 + (t_idx * 10 + chunk_idx) as i64,
                json!({ "text": big_chunk }),
            );
        }
    }

    // Subscribe unfiltered (exact same request shape as nexus-lens bridge).
    let stream = UnixStream::connect(&sock_path)
        .await
        .expect("connect to daemon IPC socket");
    let (mut reader, mut write_half) = stream.into_split();
    let sub_req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc_token.clone(),
        request_id: "sub-bounds-1".into(),
        caller: Some(local_operator()),
        call: DaemonIpcCall::Query {
            method: "live.subscribe".into(),
            params: json!({}),
        },
    };
    daemon_ipc::write_request_frame(&mut write_half, &sub_req)
        .await
        .unwrap();

    let ack = read_frame(&mut reader).await;
    assert_eq!(ack["requestId"], "sub-bounds-1");
    assert!(ack["error"].is_null(), "subscribe failed: {ack}");

    // Read initial snapshot (must NOT EOF/disconnect despite >16 MiB raw parallel open turns).
    let len = tokio::time::timeout(Duration::from_secs(5), reader.read_u32())
        .await
        .expect("timed out waiting for bounded snapshot len")
        .expect("core disconnected subscriber on large parallel snapshot") as usize;
    assert!(
        len > 0 && len <= daemon_ipc::MAX_DAEMON_IPC_FRAME_LEN,
        "snapshot frame len {len} exceeded MAX_DAEMON_IPC_FRAME_LEN"
    );
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buf))
        .await
        .expect("timed out reading bounded snapshot body")
        .expect("failed reading bounded snapshot body");
    let snap: Value = serde_json::from_slice(&buf).expect("valid snapshot JSON");
    assert_eq!(snap["event"], "live.snapshot");

    // Verify Stop 6: recordedTurns includes s_saved and openTurns does not.
    let recorded_turns = snap["data"]["recordedTurns"]
        .as_array()
        .expect("snapshot must include recordedTurns");
    assert!(
        recorded_turns.iter().any(|t| {
            t["sessionId"] == "s_saved" && t["turnId"] == "t_saved" && t["step"] == 11
        }),
        "snapshot recordedTurns must report s_saved: {recorded_turns:?}"
    );
    let open_turns = snap["data"]["openTurns"].as_array().expect("openTurns");
    assert!(
        !open_turns.iter().any(|t| t["sessionId"] == "s_saved"),
        "s_saved must not remain in openTurns"
    );

    // Verify Stop 8a: s_long explicitly reports its 8 omitted frames (513..=520).
    let long_turn = open_turns
        .iter()
        .find(|t| t["sessionId"] == "s_long")
        .expect("s_long must remain in openTurns");
    assert_eq!(long_turn["ended"], true);
    assert_eq!(long_turn["framesTruncated"], true);
    assert!(
        long_turn["framesOmitted"].as_u64().unwrap_or(0) >= 8,
        "s_long must report >=8 omitted frames: {long_turn}"
    );
    assert!(
        long_turn["omittedFromSeq"].as_u64().is_some()
            && long_turn["omittedToSeq"].as_u64().is_some(),
        "s_long must report omitted seq bounds: {long_turn}"
    );

    // Verify Stop 8b: snapshot declares top-level truncation & omitted sessions, and shed turns report framesTruncated.
    assert_eq!(snap["data"]["truncated"], true);
    let omitted_sessions = snap["data"]["omittedSessions"]
        .as_array()
        .expect("truncated snapshot must report omittedSessions");
    assert!(
        !omitted_sessions.is_empty(),
        "omittedSessions must name shed sessions"
    );
    assert!(
        open_turns
            .iter()
            .filter(|t| t["sessionId"]
                .as_str()
                .is_some_and(|s| s.starts_with("s_par_")))
            .any(|t| t["framesTruncated"] == true && t["framesOmitted"].as_u64().unwrap_or(0) > 0),
        "shed parallel turns must explicitly report framesTruncated + framesOmitted"
    );

    // Verify stream stays alive after the bounded snapshot!
    state.core_events.publish_live_piece(
        Some("a_after".into()),
        "s_after",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(999),
        None,
        Some("t_after".into()),
        Some(1),
        9_000,
        json!({ "text": "still connected after large snapshot" }),
    );
    let live_after = read_frame(&mut reader).await;
    assert_eq!(live_after["event"], "live.piece");
    assert_eq!(live_after["sessionId"], "s_after");
    assert_eq!(
        live_after["data"]["payload"]["text"],
        "still connected after large snapshot"
    );

    drop(write_half);
    drop(ipc);
}
