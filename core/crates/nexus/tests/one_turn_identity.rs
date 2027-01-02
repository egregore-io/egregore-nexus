//! End-to-end Core tests for ONE IDENTITY PER TURN:
//! - Core mints a globally unique `turnId` and numbers pieces `1..=n` with `turn_end(pieceSeq=n, pieceCount=n)`
//!   stamped identically onto `gateway_agent_hook`, `StreamEvents`, `CoreEventHub`, and `ChildAgentUpdate`.
//! - Stop A -> Start B isolation: late idle confirmation, native interrupted end, and late terminal tool
//!   result owned by A never seal, double-end, or contaminate B or flip presence.
//! - Proxy interruption (`emit_scoped_turn_error_and_seal`): both orders (native end first vs synthetic
//!   seal) + B starting in between.
//! - Helper `TurnEnd` never closes foreground turn activity.
//! - Standalone `TurnEnd` without an open turn is dropped.
//! - `CoreEventHub` evicts `open_turns` and records `recent_recorded_turns` ONLY on `complete: true` +
//!   exact `turnId`, prevents early complete receipt from reopening stale turns, and blocks `complete: true`
//!   after `mark_turn_dropped`.

use std::collections::HashSet;
use std::sync::Arc;

use nexus::daemon::core_events::{
    CoreEventFilter, CoreEventHub, SubscriberDelivery, TurnRecordedReceipt,
};
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::services::ws_sink::WsSink;
use nexus_contracts::{
    AgentUpdateKind, ChildResolution, ChildStream, EventSink, SessionId, WsEvent,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};

fn all_live_filter() -> CoreEventFilter {
    CoreEventFilter {
        events: [
            "live.piece",
            "live.agent_status",
            "live.queue",
            "live.question",
            "live.settled",
        ]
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
            transport: Some("acp".to_string()),
            presence: Some("online".to_string()),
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
            transport: Some("acp".to_string()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1, presence = 'online' WHERE session_id = ?2",
            libsql::params![agent_id, session_id.0.clone()],
        )
        .await
        .unwrap();
}

async fn drain_live_frames(
    sub: &nexus::daemon::core_events::CoreEventSubscription,
) -> Vec<Value> {
    let mut out = Vec::new();
    while let Ok(delivery) = tokio::time::timeout(
        std::time::Duration::from_millis(30),
        sub.next(),
    )
    .await
    {
        if let SubscriberDelivery::Frame { frame, .. } = delivery {
            out.push(frame.to_wire_json(1));
        }
    }
    out
}

#[tokio::test]
async fn core_mints_unique_turn_id_numbers_1_to_n_and_isolates_stop_a_from_b() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_one_turn_id".into());
    setup_session(&store, "ag_one_turn_id", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let ws = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
    ws.attach_core_events(hub.clone());

    let (sub, _snap) = hub.subscribe(all_live_filter());

    // Standalone TurnEnd with no open turn is dropped.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;
    assert!(drain_live_frames(&sub).await.is_empty());

    // Turn A starts (even self-started without user_input) with a tool call, then is stopped synthetically.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "working on A" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: json!({ "toolCallId": "tc_a1", "name": "bash", "status": "in_progress" }),
    })
    .await;

    let turn_a = ws
        .active_foreground_turn_id(&session)
        .expect("Turn A active");
    assert!(turn_a.starts_with("turn_"));

    // Helper TurnEnd MUST NOT close foreground Turn A!
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "helperId": "helper-1", "text": "subagent work" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "helperId": "helper-1", "status": "completed" }),
    })
    .await;
    assert_eq!(ws.active_foreground_turn_id(&session).as_deref(), Some(turn_a.as_str()));
    assert_eq!(ws.is_foreground_turn_active(&session.0), Some(true));

    // Stop A synthetically (capturing turn_a).
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());
    assert!(ws.is_foreground_turn_sealed(&session, &turn_a));

    // Turn B starts right after A is sealed.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "question B", "clientMessageId": "cmsg_b" }),
    })
    .await;
    let turn_b = ws
        .active_foreground_turn_id(&session)
        .expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    // Now race late A artifacts while B is active:
    // (1) late confirm_foreground_turn_idle_for_turn(A)
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;
    // (2) late untagged native TurnEnd(interrupted) from stopped A
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted" }),
    })
    .await;
    // (3) late terminal ToolCall result owned by A (`tc_a1`)
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: json!({ "toolCallId": "tc_a1", "name": "bash", "status": "cancelled" }),
    })
    .await;

    // Turn B MUST still be active and uncontaminated!
    assert_eq!(ws.active_foreground_turn_id(&session).as_deref(), Some(turn_b.as_str()));
    assert_eq!(ws.is_foreground_turn_active(&session.0), Some(true));

    // Turn B streams its reply and finishes normally.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let a_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["helperId"].is_null()
                && f["data"]["turnId"].as_str() == Some(turn_a.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(a_pieces.len(), 3, "Turn A must have exact 1..=3 numbered pieces: {a_pieces:?}");
    assert_eq!(a_pieces[0]["data"]["pieceSeq"], 1);
    assert_eq!(a_pieces[1]["data"]["pieceSeq"], 2);
    assert_eq!(a_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(a_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(a_pieces[2]["data"]["pieceCount"], 3);

    // Late tool_call for A carries A's turnId and lateAfterEnd=true, NEVER B's turnId or a pieceSeq.
    let late_tc = frames
        .iter()
        .find(|f| {
            f["data"]["pieceKind"] == "tool_call"
                && f["data"]["payload"]["toolCallId"] == "tc_a1"
                && f["data"]["payload"]["status"] == "cancelled"
        })
        .expect("late tool call forwarded");
    assert_eq!(late_tc["data"]["turnId"], turn_a);
    assert_eq!(late_tc["data"]["payload"]["lateAfterEnd"], true);
    assert!(late_tc["data"]["pieceSeq"].is_null());

    // Turn B has exact 1..=3 numbered pieces (UserInput=1, Text=2, TurnEnd=3/3), sealed once.
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["helperId"].is_null()
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 3, "Turn B must have exact 1..=3 numbered pieces: {b_pieces:?}");
    assert_eq!(b_pieces[0]["data"]["pieceSeq"], 1);
    assert_eq!(b_pieces[1]["data"]["pieceSeq"], 2);
    assert_eq!(b_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[2]["data"]["pieceCount"], 3);
}

#[tokio::test]
async fn proxy_turn_stop_notice_scopes_to_target_turn_in_both_orders_and_across_turn_b() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_proxy_stop".into());
    setup_session(&store, "ag_proxy_stop", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let ws = WsSink::new(64, Some(store.clone()));
    ws.attach_core_events(hub.clone());
    let (sub, _snap) = hub.subscribe(all_live_filter());

    // Order 1: Native TurnEnd seals A BEFORE proxy notice runs, and Turn B starts in between.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).unwrap();
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    // Native end seals A first.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted" }),
    })
    .await;
    // Turn B starts before proxy notice runs.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn B" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).unwrap();
    assert_ne!(turn_a, turn_b);

    // Delayed proxy notice for turn_a must scope to turn_a without touching turn_b!
    ws.emit_scoped_turn_error_and_seal(
        &session,
        Some(&turn_a),
        json!({ "kind": "turn_error", "reason": "proxy_stayed_away" }),
        "interrupted",
    )
    .await;
    assert_eq!(ws.active_foreground_turn_id(&session).as_deref(), Some(turn_b.as_str()));

    // Order 2: No native end arrived for B -> proxy notice adds numbered piece to B and synthesizes ONE TurnEnd for B.
    ws.mark_foreground_stop_requested(&session, Some(&turn_b));
    ws.emit_scoped_turn_error_and_seal(
        &session,
        Some(&turn_b),
        json!({ "kind": "turn_error", "reason": "proxy_switched_off" }),
        "interrupted",
    )
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());
    assert!(ws.is_foreground_turn_sealed(&session, &turn_b));

    let frames = drain_live_frames(&sub).await;
    let b_ends: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["data"]["pieceKind"] == "turn_end"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
        })
        .collect();
    assert_eq!(b_ends.len(), 1);
    assert_eq!(b_ends[0]["data"]["pieceSeq"], 3); // Text(1), turn_error(2), TurnEnd(3)
    assert_eq!(b_ends[0]["data"]["pieceCount"], 3);
}

#[tokio::test]
async fn child_agent_update_mints_turn_id_and_numbers_pieces_without_touching_foreground() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_child_turn".into());
    setup_session(&store, "ag_child_turn", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let ws = WsSink::new(64, Some(store.clone()));
    ws.attach_core_events(hub.clone());
    let (sub, _snap) = hub.subscribe(all_live_filter());

    let child = ChildStream {
        harness: "claude".into(),
        root: "parent-root-1".into(),
        id: None,
        locator: "child-loc-1".into(),
        parent: None,
        parent_ref: None,
        depth: None,
        resolution: ChildResolution::RootVerified,
        evidence: None,
    };
    ws.emit(WsEvent::ChildAgentUpdate {
        session_id: session.clone(),
        child: child.clone(),
        kind: AgentUpdateKind::Text,
        source_ref: "test:child#1".to_string(),
        data: json!({ "text": "child hello" }),
    })
    .await;
    ws.emit(WsEvent::ChildAgentUpdate {
        session_id: session.clone(),
        child,
        kind: AgentUpdateKind::TurnEnd,
        source_ref: "test:child#2".to_string(),
        data: json!({ "status": "completed" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let child_frames: Vec<&Value> = frames
        .iter()
        .filter(|f| f["helperId"] == "child-loc-1")
        .collect();
    assert_eq!(child_frames.len(), 2);
    let tid = child_frames[0]["data"]["turnId"].as_str().expect("child turnId");
    assert!(tid.starts_with("turn_"));
    assert_eq!(child_frames[0]["data"]["pieceSeq"], 1);
    assert_eq!(child_frames[1]["data"]["turnId"], tid);
    assert_eq!(child_frames[1]["data"]["pieceKind"], "turn_end");
    assert_eq!(child_frames[1]["data"]["pieceSeq"], 2);
    assert_eq!(child_frames[1]["data"]["pieceCount"], 2);
}

#[tokio::test]
async fn core_events_evicts_only_on_complete_exact_turn_id_and_blocks_dropped_turns() {
    let hub = Arc::new(CoreEventHub::new());
    let (_sub, _snap) = hub.subscribe(all_live_filter());

    // Open turn `turn_alpha` on step 7.
    hub.publish_live_piece(
        Some("a1".into()),
        "s1",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(7),
        None,
        Some("turn_alpha".into()),
        Some(1),
        1000,
        json!({ "text": "hello", "turnId": "turn_alpha", "pieceSeq": 1 }),
    );
    // Step-based mark_step_finished must NOT evict open_turns!
    hub.mark_step_finished("s1", None, 7);
    assert_eq!(hub.subscribe(all_live_filter()).1.open_turns.len(), 1);

    // Incomplete receipt for turn_alpha must NOT evict open_turns or enter recent_recorded_turns!
    hub.publish_turn_recorded_receipt(TurnRecordedReceipt {
        agent_id: Some("a1".into()),
        session_id: "s1".into(),
        helper_id: None,
        step: Some(7),
        step_id: None,
        turn_id: Some("turn_alpha".into()),
        client_message_id: None,
        complete: false,
        expected_pieces: Some(3),
        recorded_pieces: Some(2),
        missing_pieces: vec![2],
        dropped: false,
        reason: "missing_pieces".into(),
        occurred_at: 1001,
    });
    let snap = hub.subscribe(all_live_filter()).1;
    assert_eq!(snap.open_turns.len(), 1);
    assert!(snap.recorded_turns.is_empty());

    // Mark turn_dropped -> emits ZERO immediate synthetic receipts (silence keeps WAL),
    // while poisoning the turn so a subsequent complete: true receipt is downgraded to dropped/incomplete!
    let (drop_sub, _) = hub.subscribe(all_live_filter());
    hub.mark_turn_dropped(
        Some("a1".into()),
        "s1",
        None,
        "turn_alpha".into(),
        "dropped_after_timeout",
        1002,
    );
    assert!(
        drain_live_frames(&drop_sub).await.is_empty(),
        "mark_turn_dropped must not emit an immediate synthetic receipt during drops"
    );
    hub.publish_turn_recorded_receipt(TurnRecordedReceipt {
        agent_id: Some("a1".into()),
        session_id: "s1".into(),
        helper_id: None,
        step: Some(7),
        step_id: None,
        turn_id: Some("turn_alpha".into()),
        client_message_id: None,
        complete: true,
        expected_pieces: Some(2),
        recorded_pieces: Some(2),
        missing_pieces: Vec::new(),
        dropped: false,
        reason: "complete".into(),
        occurred_at: 1003,
    });
    let snap2 = hub.subscribe(all_live_filter()).1;
    assert_eq!(snap2.open_turns.len(), 1, "dropped turn must never be evicted as complete");
    assert!(snap2.recorded_turns.is_empty());

    // Early complete receipt for `turn_early` BEFORE its live frame arrives prevents reopening open_turns!
    hub.publish_turn_recorded_receipt(TurnRecordedReceipt {
        agent_id: Some("a1".into()),
        session_id: "s2".into(),
        helper_id: None,
        step: Some(1),
        step_id: None,
        turn_id: Some("turn_early".into()),
        client_message_id: None,
        complete: true,
        expected_pieces: Some(2),
        recorded_pieces: Some(2),
        missing_pieces: Vec::new(),
        dropped: false,
        reason: "complete".into(),
        occurred_at: 2000,
    });
    hub.publish_live_piece(
        Some("a1".into()),
        "s2",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(1),
        None,
        Some("turn_early".into()),
        Some(1),
        2001,
        json!({ "text": "late frame", "turnId": "turn_early", "pieceSeq": 1 }),
    );
    let snap3 = hub.subscribe(all_live_filter()).1;
    assert!(
        !snap3.open_turns.iter().any(|t| t.session_id == "s2"),
        "early complete receipt must prevent reopening stale open_turn"
    );
    assert!(snap3
        .recorded_turns
        .iter()
        .any(|r| r.turn_id.as_deref() == Some("turn_early") && r.complete && !r.dropped));
}

async fn make_ws_sink(session_tag: &str) -> (WsSink, Arc<CoreEventHub>, SessionId) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId(session_tag.to_string());
    setup_session(&store, &format!("ag_{session_tag}"), &session).await;
    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let ws = WsSink::new(64, Some(store)).with_gateway_stream(gw);
    ws.attach_core_events(hub.clone());
    (ws, hub, session)
}

#[tokio::test]
async fn late_untagged_interrupted_end_of_a_never_closes_b_even_when_b_has_stop_requested() {
    let (ws, hub, session) = make_ws_sink("s_stop_b_pending_a").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Start Turn A and stop A synthetically.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A output" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;
    assert!(ws.is_foreground_turn_sealed(&session, &turn_a));

    // Start Turn B and request stop on B before A's delayed native interrupted end arrives.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn B output 1" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);
    ws.mark_foreground_stop_requested(&session, Some(&turn_b));

    // Delayed untagged interrupted TurnEnd from A arrives while B has stop_requested=true.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted" }),
    })
    .await;

    // B must keep its turnId and stay open until its own confirmation.
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "late untagged interrupted end of A must never close B even when B has stop_requested"
    );

    // B's next piece must keep turn_b and pieceSeq == 3.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn B output 2" }),
    })
    .await;
    // B ends once on its own confirmation.
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_b), Some("interrupted"))
        .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
    let b_ends = b_pieces
        .iter()
        .filter(|f| f["data"]["pieceKind"] == "turn_end")
        .count();
    assert_eq!(b_ends, 1, "B must end exactly once");
}

#[tokio::test]
async fn late_tagged_plain_end_of_a_never_closes_b() {
    let (ws, hub, session) = make_ws_sink("s_plain_end_a_vs_b").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Start Turn A (with producerTurnId + clientMessageId) and stop A synthetically.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt A", "clientMessageId": "cmsg_a", "producerTurnId": "prod_a" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;

    // Start Turn B and stream output.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B", "clientMessageId": "cmsg_b", "producerTurnId": "prod_b" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    // Late tagged plain TurnEnd for A (by clientMessageId or producerTurnId) before and after B
    // output must be dropped by strict equality without closing B.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "producerTurnId": "prod_a" }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "late tagged plain TurnEnd of A before B output must never close B"
    );

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 1" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "clientMessageId": "cmsg_a" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "producerTurnId": "prod_a" }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "late tagged plain TurnEnd of A must never close B"
    );

    // B continues with pieceSeq 3 and finishes once on its own TurnEnd.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 2" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "producerTurnId": "prod_b" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
}

#[tokio::test]
async fn absent_native_end_of_stopped_a_never_drops_b_normal_stop_or_merges_c() {
    let (ws, hub, session) = make_ws_sink("s_absent_a_end_b_then_c").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn A emits text -> verified idle synthesizes A end (NO native end ever arrives for A).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A text" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    // Turn B runs and finishes with a genuine normal Claude Stop (reason only, no turnId).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "reason": "end_turn" }),
    })
    .await;
    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "B's genuine normal Stop must seal B even when stopped A never emitted a native end"
    );
    assert!(ws.is_foreground_turn_sealed(&session, &turn_b));

    // Turn C starts right after B and must get its own distinct turnId (never merged into B).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt C" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer C" }),
    })
    .await;
    let turn_c = ws.active_foreground_turn_id(&session).expect("Turn C active");
    assert_ne!(turn_c, turn_b, "Turn C must never reuse Turn B's turnId");
    assert_ne!(turn_c, turn_a);

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "reason": "end_turn" }),
    })
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    let c_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_c.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 3, "B must have exact pieces 1..=3: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[2]["data"]["pieceCount"], 3);
    assert_eq!(c_pieces.len(), 3, "C must have exact pieces 1..=3: {c_pieces:?}");
    assert_eq!(c_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(c_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(c_pieces[2]["data"]["pieceCount"], 3);
}
#[tokio::test]
async fn stop_before_first_output_never_contaminates_or_seals_newly_started_b() {
    let (ws, hub, session) = make_ws_sink("s_stop_before_output").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Stop captured before Turn A emitted any output -> target_turn_id is None.
    let target_turn_id = ws.active_foreground_turn_id(&session);
    assert!(target_turn_id.is_none());
    ws.mark_foreground_stop_requested(&session, target_turn_id.as_deref());

    // Turn B starts while A's stop/interrupt is in flight.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 1" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");

    // Delayed proxy error + stop confirmation for A (captured with None) must NOT attach
    // A's error to B and must NOT seal B.
    ws.emit_scoped_turn_error_and_seal(
        &session,
        target_turn_id.as_deref(),
        json!({
            "kind": "turn_error",
            "tier": "proxy",
            "state": "failed",
            "reason": "stayed_away",
            "message": "proxy stopped turn A",
        }),
        "interrupted",
    )
    .await;
    ws.confirm_foreground_turn_idle_for_turn(&session, target_turn_id.as_deref(), Some("interrupted"))
        .await;

    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "stop captured before first output must never seal newly started turn B"
    );
    assert_eq!(ws.is_foreground_turn_active(&session.0), Some(true));

    // Turn B continues with pieceSeq 3 and ends exactly once on its own confirmation.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 2" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4 without A's error: {b_pieces:?}");
    assert!(
        !b_pieces
            .iter()
            .any(|f| f["data"]["payload"]["kind"].as_str() == Some("turn_error")),
        "B must receive no turn_error from A: {b_pieces:?}"
    );
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
}

#[tokio::test]
async fn idle_untagged_plain_end_consumes_pending_stop_so_b_ends_cleanly() {
    let (ws, hub, session) = make_ws_sink("s_idle_plain_end_clears_pending").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Start Turn A and stop A synthetically (enqueues A in pending_native_stop_ends).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    // Turn A's delayed untagged native TurnEnd(status: "completed") arrives during the idle gap
    // BEFORE Turn B starts. It must consume A's pending slot so Turn B's own end is not dropped.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    // Now Turn B starts and finishes normally with its own untagged TurnEnd(status: "completed").
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "Turn B must seal cleanly on its own untagged completed TurnEnd"
    );
    assert!(ws.is_foreground_turn_sealed(&session, &turn_b));

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 3, "B must have exact pieces 1..=3: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[2]["data"]["pieceCount"], 3);
}

#[tokio::test]
async fn mid_turn_ordinary_prompt_and_same_producer_turn_id_stay_in_same_turn() {
    let (ws, hub, session) = make_ws_sink("s_mid_turn_ordinary_prompt").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "initial prompt", "producerTurnId": "turn-key-1", "clientMessageId": "claude_user:p_1:0" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "part 1" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");

    // 1. Ordinary harness.prompt accepted_event (NO source, NO producerTurnId) arrives while the
    //    agent is still answering: MUST stay in the same running turn.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "follow up while busy",
            "clientMessageId": "nexus_prompt_mid_1",
            "name": "operator",
            "kind": "human",
        }),
    })
    .await;
    // 2. Native mid-turn steer carrying the SAME active opaque producerTurnId: MUST also stay in
    //    the same running turn.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "follow up while busy",
            "producerTurnId": "turn-key-1",
            "clientMessageId": "claude_user:p_1:128",
        }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_a.as_str()),
        "ordinary accepted prompt and same-producerTurnId mid-turn input must stay in the same active turn"
    );

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "part 2" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    let frames = drain_live_frames(&sub).await;
    let pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| f["event"] == "live.piece" && f["data"]["pieceSeq"].is_u64())
        .collect();
    assert_eq!(pieces.len(), 6, "turn must stay one complete 1..=6 turn: {pieces:?}");
    for (idx, p) in pieces.iter().enumerate() {
        assert_eq!(p["data"]["turnId"].as_str(), Some(turn_a.as_str()));
        assert_eq!(p["data"]["pieceSeq"].as_u64(), Some((idx + 1) as u64));
        assert_ne!(
            p["data"]["payload"]["incompleteContinuation"],
            json!(true),
            "ordinary mid-turn message must never mark the running turn incomplete"
        );
    }
    assert_eq!(pieces[5]["data"]["pieceKind"], "turn_end");
    assert_eq!(pieces[5]["data"]["pieceCount"], 6);
}

#[tokio::test]
async fn lost_end_on_b_emits_numbered_incomplete_turn_end_on_proven_new_producer_turn_id_c() {
    let (ws, hub, session) = make_ws_sink("s_lost_end_b_then_c").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn B streams output with opaque producerTurnId "turn-key-b", but its native TurnEnd is lost.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B", "producerTurnId": "turn-key-b" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");

    // Program-native prompt C arrives with a DIFFERENT opaque producerTurnId "turn-key-c" ->
    // proves B's end was lost and emits a numbered incomplete turn_end for B first.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt C", "producerTurnId": "turn-key-c" }),
    })
    .await;
    let turn_c = ws.active_foreground_turn_id(&session).expect("Turn C active");
    assert_ne!(turn_c, turn_b, "new prompt C must get its own turnId");
    assert!(ws.is_foreground_turn_sealed(&session, &turn_b));

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer C" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    let c_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_c.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();

    // B must have received its own numbered incomplete turn_end (1..=3).
    assert_eq!(b_pieces.len(), 3, "B must have exact pieces 1..=3 with numbered end: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[2]["data"]["pieceCount"], 3);
    assert_eq!(b_pieces[2]["data"]["payload"]["incompleteContinuation"], true);

    // C must have its own exact 1..=3 with its own turn_end.
    assert_eq!(c_pieces.len(), 3, "C must have exact pieces 1..=3: {c_pieces:?}");
    assert_eq!(c_pieces[0]["data"]["pieceSeq"], 1);
    assert_eq!(c_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(c_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(c_pieces[2]["data"]["pieceCount"], 3);
}

#[tokio::test]
async fn duplicate_tagged_end_of_x_never_spends_a_pending_stop_marker() {
    let (ws, hub, session) = make_ws_sink("s_dup_x_vs_pending_a").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn X runs and ends normally (tagged with producerTurnId + clientMessageId).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt X", "producerTurnId": "prod_x", "clientMessageId": "cmsg_x" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer X" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "producerTurnId": "prod_x" }),
    })
    .await;

    // Turn A runs and is synthetically stopped (enqueues A in pending_native_stop_ends).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;

    // Turn B starts.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 1" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");

    // Duplicate tagged end of X arrives (by producerTurnId and by clientMessageId): must NOT spend
    // A's pending stop marker!
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "producerTurnId": "prod_x" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed", "clientMessageId": "cmsg_x" }),
    })
    .await;

    // Now A's delayed untagged interrupted end arrives: A's marker must still be intact, so B
    // stays open!
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted" }),
    })
    .await;
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "duplicate tagged end of X must not spend A's pending stop marker"
    );

    // B finishes cleanly on its own TurnEnd with exact pieces 1..=4.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer B part 2" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
}

#[tokio::test]
async fn delayed_claude_stop_hook_carrying_opaque_turn_key_a_after_b1_never_cuts_b() {
    use nexus_harness_claude::native::codec::turn_boundary_event;
    use nexus_harness_claude::native::transcript::{parse_transcript_line, TurnBoundary};

    let (ws, hub, session) = make_ws_sink("s_raw_stop_pa_after_b1").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn A(turn-key-a) runs and is synthetically stopped.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt A", "producerTurnId": "turn-key-a" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A text" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;

    // Turn B(turn-key-b) starts and emits B1.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B", "producerTurnId": "turn-key-b" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "B1" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    // Delayed raw Claude Stop hook attributed to A's opaque turn key arrives AFTER B1, converted
    // via parse_transcript_line -> stamped producer_turn_id -> turn_boundary_event.
    let mut raw_stop_a = parse_transcript_line(
        r#"{"event":"Stop","payload":{"session_id":"claude-s","hook_event_name":"Stop","prompt_id":"pA","reason":"end_turn"}}"#,
    )
    .expect("raw Stop A parses");
    if let Some(TurnBoundary::Stop {
        producer_turn_id, ..
    }) = raw_stop_a.boundary.as_mut()
    {
        *producer_turn_id = Some("turn-key-a".to_string());
    }
    let stop_a_ev = turn_boundary_event(raw_stop_a.boundary.as_ref().expect("Stop A boundary"));
    assert_eq!(stop_a_ev.data["producerTurnId"], "turn-key-a");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: stop_a_ev.kind,
        data: stop_a_ev.data,
    })
    .await;

    // B must NOT be cut by delayed Stop(turn-key-a)!
    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "delayed raw Claude Stop(turn-key-a) after B1 must never close B"
    );

    // B2 arrives on the same turn_b with pieceSeq == 3, then B's own raw Stop(turn-key-b) seals B once.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "B2" }),
    })
    .await;
    let mut raw_stop_b = parse_transcript_line(
        r#"{"event":"Stop","payload":{"session_id":"claude-s","hook_event_name":"Stop","prompt_id":"pB","reason":"end_turn"}}"#,
    )
    .expect("raw Stop B parses");
    if let Some(TurnBoundary::Stop {
        producer_turn_id, ..
    }) = raw_stop_b.boundary.as_mut()
    {
        *producer_turn_id = Some("turn-key-b".to_string());
    }
    let stop_b_ev = turn_boundary_event(raw_stop_b.boundary.as_ref().expect("Stop B boundary"));
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: stop_b_ev.kind,
        data: stop_b_ev.data,
    })
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
}

#[tokio::test]
async fn absent_a_end_then_b_stop_failure_before_output_then_distinct_c() {
    use nexus_harness_claude::native::codec::turn_boundary_event;
    use nexus_harness_claude::native::transcript::{parse_transcript_line, TurnBoundary};

    let (ws, hub, session) = make_ws_sink("s_absent_a_b_fail_then_c").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn A synthetically stopped; NO native end ever arrives for A.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "turn A text" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;

    // Turn B prompt arrives (NO assistant output yet), then genuine Claude StopFailure attributed
    // to B's opaque turn key arrives via parse_transcript_line -> turn_boundary_event.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt B", "producerTurnId": "turn-key-b" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    let mut raw_fail_b = parse_transcript_line(
        r#"{"hook_event_name":"StopFailure","session_id":"claude-s","error":"rate_limit","error_details":{"retry_after_ms":1000}}"#,
    )
    .expect("raw StopFailure parses");
    if let Some(TurnBoundary::StopFailure {
        producer_turn_id, ..
    }) = raw_fail_b.boundary.as_mut()
    {
        *producer_turn_id = Some("turn-key-b".to_string());
    }
    let fail_b_ev = turn_boundary_event(raw_fail_b.boundary.as_ref().expect("StopFailure boundary"));
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: fail_b_ev.kind,
        data: fail_b_ev.data,
    })
    .await;

    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "genuine StopFailure before output must seal B instead of being dropped"
    );
    assert!(ws.is_foreground_turn_sealed(&session, &turn_b));

    // Distinct prompt C arrives and completes cleanly with its own turn_c != turn_b.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "prompt C", "producerTurnId": "turn-key-c" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "answer C" }),
    })
    .await;
    let turn_c = ws.active_foreground_turn_id(&session).expect("Turn C active");
    assert_ne!(turn_c, turn_b, "C must have a distinct turnId from failed B");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "reason": "end_turn", "producerTurnId": "turn-key-c" }),
    })
    .await;

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    let c_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_c.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 2, "failed B must deliver UserInput + StopFailure once (1..=2): {b_pieces:?}");
    assert_eq!(b_pieces[1]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[1]["data"]["payload"]["status"], "failed");
    assert_eq!(b_pieces[1]["data"]["pieceSeq"], 2);
    assert_eq!(b_pieces[1]["data"]["pieceCount"], 2);
    assert_eq!(c_pieces.len(), 3, "C must have exact pieces 1..=3: {c_pieces:?}");
    assert_eq!(c_pieces[2]["data"]["pieceKind"], "turn_end");
    assert_eq!(c_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(c_pieces[2]["data"]["pieceCount"], 3);
}

#[tokio::test]
async fn client_message_binding_works_in_both_orders_and_never_overwrites_other_owner() {
    use nexus_harness_claude::native::codec::turn_boundary_event;
    use nexus_harness_claude::native::transcript::TurnBoundary;

    let (ws, hub, session) = make_ws_sink("s_cmsg_bind_both_orders").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Order 1 (emit-before-absorb): accepted A emits UserInput first, then hook absorption binds
    // A's opaque key by exact clientMessageId.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "accepted prompt A",
            "clientMessageId": "cmsg_accept_a",
            "name": "operator",
            "kind": "human",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "A1" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");
    ws.mark_foreground_stop_requested(&session, Some(&turn_a));
    ws.confirm_foreground_turn_idle_for_turn(&session, Some(&turn_a), Some("interrupted"))
        .await;

    // Order 2 (absorb-before-emit): hook B is absorbed BEFORE accepted B emits its UserInput!
    ws.bind_producer_turn_id_for_client_message(&session, "cmsg_accept_b", "turn-key-b")
        .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "accepted prompt B",
            "clientMessageId": "cmsg_accept_b",
            "name": "operator",
            "kind": "human",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "B1" }),
    })
    .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b);

    // Delayed binding for A arrives AFTER B is already open: must bind sealed A and NEVER
    // relabel active B!
    ws.bind_producer_turn_id_for_client_message(&session, "cmsg_accept_a", "turn-key-a")
        .await;

    // Delayed native Interrupted carrying A's opaque key arrives while B is running: must be
    // dropped by strict equality and NEVER seal B!
    let int_a = turn_boundary_event(&TurnBoundary::Interrupted {
        prompt_id: "pA".to_string(),
        producer_turn_id: Some("turn-key-a".to_string()),
    });
    assert_eq!(int_a.data["producerTurnId"], "turn-key-a");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: int_a.kind,
        data: int_a.data,
    })
    .await;

    assert_eq!(
        ws.active_foreground_turn_id(&session).as_deref(),
        Some(turn_b.as_str()),
        "delayed Interrupted(turn-key-a) must never seal Lens-accepted turn B"
    );

    // B2 arrives on turn_b (pieceSeq == 3), and B ends once on its own TurnEnd (pieceSeq == 4/4).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "B2" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "reason": "end_turn", "producerTurnId": "turn-key-b" }),
    })
    .await;
    assert!(ws.active_foreground_turn_id(&session).is_none());

    let frames = drain_live_frames(&sub).await;
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 4, "B must have exact pieces 1..=4: {b_pieces:?}");
    assert_eq!(b_pieces[2]["data"]["pieceSeq"], 3);
    assert_eq!(b_pieces[3]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[3]["data"]["pieceSeq"], 4);
    assert_eq!(b_pieces[3]["data"]["pieceCount"], 4);
}

#[tokio::test]
async fn lens_accepted_b_after_absent_stop_a_closes_a_and_binds_b_without_wedge() {
    let (ws, hub, session) = make_ws_sink("s_accepted_b_after_absent_stop_a").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // Turn A is open with (tA, keyA, cA), and its Stop hook is absent.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "accepted prompt A",
            "clientMessageId": "cmsg_a",
            "producerTurnId": "turn-key-a",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "A1" }),
    })
    .await;
    let turn_a = ws.active_foreground_turn_id(&session).expect("Turn A active");

    // Operator sends B from Lens: accepted UserInput(cmsg_b) arrives BEFORE hook poll.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "text": "accepted prompt B",
            "clientMessageId": "cmsg_b",
            "name": "operator",
            "kind": "human",
        }),
    })
    .await;

    // Next poll: ClaudeTurnCompletion mints distinct turn-key-b (not a steer) and hook absorption
    // binds (cmsg_b, turn-key-b). This must close A with a numbered incomplete TurnEnd and open B
    // bound to turn-key-b so TurnEnd(turn-key-b) seals B cleanly.
    ws.bind_producer_turn_id_for_client_message(&session, "cmsg_b", "turn-key-b")
        .await;
    let turn_b = ws.active_foreground_turn_id(&session).expect("Turn B active");
    assert_ne!(turn_a, turn_b, "Turn B must not remain wedged on Turn A");
    assert!(ws.is_foreground_turn_sealed(&session, &turn_a));

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "B1" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "reason": "end_turn", "producerTurnId": "turn-key-b" }),
    })
    .await;
    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "TurnEnd(turn-key-b) must seal Turn B cleanly with no wedge"
    );

    let frames = drain_live_frames(&sub).await;
    let a_end = frames
        .iter()
        .find(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_a.as_str())
                && f["data"]["pieceKind"] == "turn_end"
        })
        .expect("Turn A must have received a numbered incomplete turn_end");
    assert_eq!(a_end["data"]["payload"]["incompleteContinuation"], true);
    let b_pieces: Vec<&Value> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .collect();
    assert_eq!(b_pieces.len(), 2, "B must have exact pieces 1..=2: {b_pieces:?}");
    assert_eq!(b_pieces[1]["data"]["pieceKind"], "turn_end");
    assert_eq!(b_pieces[1]["data"]["pieceSeq"], 2);
    assert_eq!(b_pieces[1]["data"]["pieceCount"], 2);
}

#[tokio::test]
async fn empty_text_alias_after_turn_end_never_opens_next_turn_or_steals_piece_one() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_headed_alias_piece_one".into());
    setup_session(&store, "ag_headed_alias_piece_one", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let gw = GatewayStreamPublisher::new(64);
    let ws = WsSink::new(64, Some(store.clone())).with_gateway_stream(gw);
    ws.attach_core_events(hub.clone());

    let mut ws_rx = ws.subscribe();
    let (live_sub, _snap) = hub.subscribe(all_live_filter());

    // Turn A: headed Claude user prompt -> streamed text (`itemId: first_id`) -> native TurnEnd.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "clientMessageId": "cm_turn_a",
            "text": "SAY OK",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({
            "itemId": "msg_hook_first",
            "text": "OK",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;
    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "Turn A must be closed after TurnEnd"
    );

    // Headed Claude transcript catches up AFTER Turn A's TurnEnd and emits an empty
    // `text_alias_event` pairing the transcript UUID to `msg_hook_first`.
    // It MUST NOT open a new turn, MUST NOT steal pieceSeq=1, and MUST NOT pollute live pieces.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({
            "text": "",
            "itemId": "msg_hook_first",
            "aliases": ["msg_transcript_copy"],
        }),
    })
    .await;
    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "empty text alias after TurnEnd must NOT open a new foreground turn"
    );

    // Turn B: headed Claude prompt -> tool call -> synthetic Stop.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({
            "clientMessageId": "cm_turn_b",
            "text": "HOLDSTART",
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: json!({
            "id": "tc_hold",
            "tool": "Bash",
            "status": "running",
        }),
    })
    .await;
    let turn_b_id = ws
        .active_foreground_turn_id(&session)
        .expect("Turn B must be active");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({
            "status": "interrupted",
            "_syntheticStop": true,
            "_targetTurnId": turn_b_id,
        }),
    })
    .await;

    // Collect WS notifications: alias stays unnumbered (while still delivered), Turn B is 1..=3.
    let mut alias_seen = false;
    let mut turn_b_ws_seqs = Vec::new();
    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method != "agent.update" {
            continue;
        }
        let params = notif.params.unwrap();
        let data = &params["data"];
        if data.get("aliases").is_some() {
            alias_seen = true;
            assert!(
                data.get("turnId").is_none(),
                "empty text alias must not receive a turnId: {data}"
            );
            assert!(
                data.get("pieceSeq").is_none(),
                "empty text alias must not receive a pieceSeq: {data}"
            );
        }
        if data.get("turnId").and_then(Value::as_str) == Some(turn_b_id.as_str()) {
            turn_b_ws_seqs.push((
                params["kind"].as_str().unwrap_or("").to_string(),
                data["pieceSeq"].as_u64(),
                data.get("pieceCount").and_then(Value::as_u64),
            ));
        }
    }
    assert!(alias_seen, "empty text alias must still reach WS/Gateway stream");
    assert_eq!(
        turn_b_ws_seqs,
        vec![
            ("user_input".to_string(), Some(1), None),
            ("tool_call".to_string(), Some(2), None),
            ("turn_end".to_string(), Some(3), Some(3)),
        ],
        "Turn B must start cleanly at pieceSeq=1 with no stolen piece"
    );

    // Drain CoreEventHub live frames and confirm Turn B carries contiguous pieceSeq 1..=3.
    let frames = drain_live_frames(&live_sub).await;
    let turn_b_live_seqs: Vec<(String, Option<u64>, Option<u64>)> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_b_id.as_str())
                && f["data"]["pieceKind"].as_str() != Some("turn_recorded")
        })
        .map(|f| {
            (
                f["data"]["pieceKind"].as_str().unwrap_or("").to_string(),
                f["data"]["pieceSeq"].as_u64(),
                f["data"]["pieceCount"].as_u64(),
            )
        })
        .collect();
    assert_eq!(
        turn_b_live_seqs,
        vec![
            ("user_input".to_string(), Some(1), None),
            ("tool_call".to_string(), Some(2), None),
            ("turn_end".to_string(), Some(3), Some(3)),
        ],
        "live stream for Turn B must deliver contiguous 1..=3 with zero missing piece 1"
    );
}

#[tokio::test]
async fn empty_thinking_chunk_never_consumes_piece_seq() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_empty_thinking_seq".into());
    setup_session(&store, "ag_empty_thinking_seq", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let ws = WsSink::new(64, Some(store.clone()));
    ws.attach_core_events(hub.clone());
    let mut ws_rx = ws.subscribe();

    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "clientMessageId": "cm_t", "text": "hello" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Thinking,
        data: json!({ "itemId": "th_empty", "text": "" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "itemId": "txt_ws", "text": " " }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: json!({ "id": "tc_after", "tool": "Read", "status": "running" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let mut seqs = Vec::new();
    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method != "agent.update" {
            continue;
        }
        let params = notif.params.unwrap();
        if let Some(seq) = params["data"].get("pieceSeq").and_then(Value::as_u64) {
            seqs.push((params["kind"].as_str().unwrap_or("").to_string(), seq));
        }
    }
    assert_eq!(
        seqs,
        vec![
            ("user_input".to_string(), 1),
            ("text".to_string(), 2),
            ("tool_call".to_string(), 3),
            ("turn_end".to_string(), 4),
        ],
        "empty thinking chunk must not consume a pieceSeq while whitespace text stays numbered"
    );
}

#[tokio::test]
async fn proxy_error_delivery_status_never_consumes_piece_seq_or_opens_turn() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_proxy_error_unnumbered".into());
    setup_session(&store, "ag_proxy_error_unnumbered", &session).await;

    let hub = Arc::new(CoreEventHub::new());
    let ws = WsSink::new(64, Some(store.clone()));
    ws.attach_core_events(hub.clone());
    let mut ws_rx = ws.subscribe();
    let (live_sub, _) = hub.subscribe(all_live_filter());

    // Idle proxy_error must NOT open a foreground turn or enter open_turns.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::DeliveryStatus,
        data: json!({
            "kind": "proxy_error",
            "errorKind": "network",
            "reason": "openai connection error (mid-stream)",
            "state": "failed",
            "tier": "proxy"
        }),
    })
    .await;
    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "idle proxy_error must never open a foreground turn"
    );
    assert!(
        hub.open_turn_snapshot_for_session(&session.0).1.is_none(),
        "idle proxy_error must never create an open_turns snapshot entry"
    );

    // Active turn interrupted while provider stream aborts with proxy_error.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "clientMessageId": "cm_pe", "text": "run command" }),
    })
    .await;
    let turn_id = ws
        .active_foreground_turn_id(&session)
        .expect("turn active");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: json!({
            "id": "cmd-pe-1",
            "tool": "shell",
            "title": "sleep 35",
            "status": "in_progress"
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::DeliveryStatus,
        data: json!({
            "kind": "proxy_error",
            "errorKind": "network",
            "reason": "openai connection error (mid-stream)",
            "state": "failed",
            "tier": "proxy"
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "interrupted" }),
    })
    .await;

    let mut ws_numbered = Vec::new();
    let mut saw_ws_proxy_error = false;
    while let Ok(notif) = ws_rx.try_recv() {
        if notif.method != "agent.update" {
            continue;
        }
        let params = notif.params.unwrap();
        let kind = params["kind"].as_str().unwrap_or("");
        if kind == "delivery_status" && params["data"]["kind"].as_str() == Some("proxy_error") {
            saw_ws_proxy_error = true;
            assert!(
                params["data"].get("pieceSeq").is_none(),
                "proxy_error must not receive a pieceSeq on WS: {params:?}"
            );
            assert!(
                params["data"].get("turnId").is_none(),
                "proxy_error must not be stamped with a turnId on WS: {params:?}"
            );
        }
        if let Some(seq) = params["data"].get("pieceSeq").and_then(Value::as_u64) {
            ws_numbered.push((kind.to_string(), seq, params["data"].get("pieceCount").and_then(Value::as_u64)));
        }
    }
    assert!(saw_ws_proxy_error, "proxy_error must still be forwarded to WS subscribers");
    assert_eq!(
        ws_numbered,
        vec![
            ("user_input".to_string(), 1, None),
            ("tool_call".to_string(), 2, None),
            ("turn_end".to_string(), 3, Some(3)),
        ],
        "turn pieces must be contiguous 1..=3 without proxy_error stealing a sequence number"
    );

    let frames = drain_live_frames(&live_sub).await;
    let turn_live: Vec<(String, Option<u64>, Option<u64>)> = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(turn_id.as_str())
                && f["data"]["pieceKind"].as_str() != Some("turn_recorded")
        })
        .map(|f| {
            (
                f["data"]["pieceKind"].as_str().unwrap_or("").to_string(),
                f["data"]["pieceSeq"].as_u64(),
                f["data"]["pieceCount"].as_u64(),
            )
        })
        .collect();
    assert_eq!(
        turn_live,
        vec![
            ("user_input".to_string(), Some(1), None),
            ("tool_call".to_string(), Some(2), None),
            ("turn_end".to_string(), Some(3), Some(3)),
        ],
        "live.piece stream for the turn must contain only 1..=3"
    );
    let unnumbered_proxy_errors = frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["pieceKind"].as_str() == Some("delivery_status")
                && f["data"]["payload"]["kind"].as_str() == Some("proxy_error")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        unnumbered_proxy_errors.len(),
        2,
        "proxy_error notifications must still reach live subscribers unnumbered"
    );
    for frame in unnumbered_proxy_errors {
        assert!(frame["data"]["turnId"].is_null());
        assert!(frame["data"]["pieceSeq"].is_null());
    }
}

#[tokio::test]
async fn idle_compaction_does_not_open_turn_or_stick_busy_while_mid_turn_compaction_stays_numbered()
{
    let (ws, hub, session) = make_ws_sink("s_idle_compaction").await;
    let (sub, _) = hub.subscribe(all_live_filter());

    // 1. Standalone `/compact` on an idle session emits Compaction(started) + Compaction(ended)
    //    with no TurnEnd. Must NOT open an active turn, mint a turnId/pieceSeq, or create an
    //    unclosed OpenTurnSnapshot (which would make agents.roster report busy indefinitely).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Compaction,
        data: json!({
            "operationId": "cmp_idle_op",
            "phase": "started",
            "source": "claude_transcript",
            "trigger": "manual"
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Compaction,
        data: json!({
            "operationId": "cmp_idle_op",
            "phase": "ended",
            "source": "claude_transcript",
            "trigger": "manual"
        }),
    })
    .await;

    assert!(
        ws.active_foreground_turn_id(&session).is_none(),
        "idle compaction must not open an active foreground turn"
    );
    let (_, open_turn, _) = hub.open_turn_snapshot_for_session(&session.0);
    assert!(
        open_turn.is_none(),
        "idle compaction must not leave an unclosed open turn snapshot: {open_turn:?}"
    );

    let idle_frames = drain_live_frames(&sub).await;
    let idle_compactions: Vec<&Value> = idle_frames
        .iter()
        .filter(|f| f["event"] == "live.piece" && f["data"]["pieceKind"] == "compaction")
        .collect();
    assert_eq!(
        idle_compactions.len(),
        2,
        "idle compaction live pieces must still reach subscribers"
    );
    for frame in &idle_compactions {
        assert!(
            frame["data"]["turnId"].is_null(),
            "idle compaction must not carry turnId: {frame}"
        );
        assert!(
            frame["data"]["pieceSeq"].is_null(),
            "idle compaction must not carry pieceSeq: {frame}"
        );
    }

    // 2. Subsequent normal user turn starts cleanly at pieceSeq = 1..=3 (never folded into compaction).
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "after idle compact" }),
    })
    .await;
    let after_tid = ws
        .active_foreground_turn_id(&session)
        .expect("turn after idle compaction");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "clean reply" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let after_frames = drain_live_frames(&sub).await;
    let after_pieces: Vec<(String, u64)> = after_frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(after_tid.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .map(|f| {
            (
                f["data"]["pieceKind"].as_str().unwrap_or("").to_string(),
                f["data"]["pieceSeq"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        after_pieces,
        vec![
            ("user_input".to_string(), 1),
            ("text".to_string(), 2),
            ("turn_end".to_string(), 3),
        ],
        "turn after idle compaction must be cleanly numbered 1..=3"
    );

    // 3. Compaction occurring WITHIN an active turn stays a numbered piece of that turn.
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: json!({ "text": "long turn with auto compact" }),
    })
    .await;
    let mid_tid = ws
        .active_foreground_turn_id(&session)
        .expect("mid-turn compaction active turn");
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Compaction,
        data: json!({
            "operationId": "cmp_mid_op",
            "phase": "started",
            "source": "claude_transcript",
            "trigger": "auto"
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Compaction,
        data: json!({
            "operationId": "cmp_mid_op",
            "phase": "ended",
            "source": "claude_transcript",
            "trigger": "auto"
        }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::Text,
        data: json!({ "text": "resumed after mid-turn compact" }),
    })
    .await;
    ws.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({ "status": "completed" }),
    })
    .await;

    let mid_frames = drain_live_frames(&sub).await;
    let mid_pieces: Vec<(String, u64)> = mid_frames
        .iter()
        .filter(|f| {
            f["event"] == "live.piece"
                && f["data"]["turnId"].as_str() == Some(mid_tid.as_str())
                && f["data"]["pieceSeq"].is_u64()
        })
        .map(|f| {
            (
                f["data"]["pieceKind"].as_str().unwrap_or("").to_string(),
                f["data"]["pieceSeq"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        mid_pieces,
        vec![
            ("user_input".to_string(), 1),
            ("compaction".to_string(), 2),
            ("compaction".to_string(), 3),
            ("text".to_string(), 4),
            ("turn_end".to_string(), 5),
        ],
        "compaction inside a running turn must stay numbered 1..=5 of that turn"
    );
}

#[test]
fn stamped_turn_id_is_never_filtered_by_legacy_finished_step() {
    let hub = CoreEventHub::new();
    // An untagged legacy turn finishing step 10 marks `any_turn` for step 10.
    assert!(hub.publish_live_piece(
        Some("a1".into()),
        "s_step_reuse",
        None,
        None,
        Some("claude".into()),
        "text",
        Some(10),
        None,
        None,
        Some(1),
        1_000,
        json!({ "text": "legacy untagged turn" }),
    ));
    assert!(hub.publish_live_piece(
        Some("a1".into()),
        "s_step_reuse",
        None,
        None,
        Some("claude".into()),
        "turn_end",
        Some(10),
        None,
        None,
        Some(2),
        1_001,
        json!({ "ok": true }),
    ));

    // Late legacy untagged piece for finished step 10 is still suppressed.
    assert!(
        !hub.publish_live_piece(
            Some("a1".into()),
            "s_step_reuse",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(10),
            None,
            None,
            Some(3),
            1_002,
            json!({ "text": "late legacy untagged" }),
        ),
        "untagged legacy piece for finished step should still be filtered"
    );

    // A fresh stamped turn reusing step 10 MUST NOT be dropped even after an untagged turn
    // finalized step 10.
    assert!(
        hub.publish_live_piece(
            Some("a1".into()),
            "s_step_reuse",
            None,
            None,
            Some("claude".into()),
            "text",
            Some(10),
            None,
            Some("turn-b".into()),
            Some(4),
            1_003,
            json!({ "text": "fresh stamped turn", "pieceSeq": 1 }),
        ),
        "stamped turn_id must never be filtered out by legacy finished_steps"
    );
}
