//! T-1545 integration tests: edge-triggered turn presence (`Online <-> Busy`) in `WsSink`.

use std::sync::Arc;

use nexus::daemon::services::ws_sink::WsSink;
use nexus_contracts::{AgentUpdateKind, EventSink, Presence, SessionId, WsEvent};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::Sessions;
use nexus_store::Store;

async fn seed_agent(store: &Store, sid: &str, name: &str, presence: Presence) {
    let sessions = Sessions::new(store);
    let id = SessionId(sid.into());
    sessions
        .create(NewSession {
            session_id: id.clone(),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "worker".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .expect("create session");
    sessions
        .set_presence(&id, presence)
        .await
        .expect("set presence");
}

#[tokio::test]
async fn turn_activity_transitions_presence_online_to_busy_and_back_to_online() {
    let store = Arc::new(Store::open(":memory:").await.expect("in-memory store"));
    store.migrate().await.expect("migrate store");
    let sid = SessionId("s_t1545_live".into());
    seed_agent(&store, &sid.0, "rover", Presence::Online).await;

    let sink = WsSink::new(64, Some(store.clone()));
    let mut rx = sink.subscribe();

    // 1) First turn text transitions Online -> Busy and emits one AgentStatus(Busy).
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: serde_json::json!({ "itemId": "i1", "text": "hello" }),
    })
    .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy")
    );
    let n1 = rx.try_recv().expect("agent.update");
    assert_eq!(n1.method, "agent.update");
    let n2 = rx.try_recv().expect("agent.status busy");
    assert_eq!(n2.method, "agent.status");
    assert_eq!(n2.params.as_ref().unwrap()["presence"], "busy");

    // 2) Subsequent tool_call does not emit a duplicate agent.status.
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::ToolCall,
        data: serde_json::json!({ "id": "t1", "tool": "read" }),
    })
    .await;
    let n3 = rx.try_recv().expect("second agent.update");
    assert_eq!(n3.method, "agent.update");
    assert!(
        rx.try_recv().is_err(),
        "must not emit duplicate busy status"
    );

    // 3) TurnEnd transitions Busy -> Online and emits AgentStatus(Online).
    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: serde_json::json!({}),
    })
    .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    let n4 = rx.try_recv().expect("turn_end update");
    assert_eq!(n4.method, "agent.update");
    let n5 = rx.try_recv().expect("agent.status online");
    assert_eq!(n5.method, "agent.status");
    assert_eq!(n5.params.as_ref().unwrap()["presence"], "online");
}

#[tokio::test]
async fn offline_session_is_never_resurrected_to_busy_by_agent_update() {
    let store = Arc::new(Store::open(":memory:").await.expect("in-memory store"));
    store.migrate().await.expect("migrate store");
    let sid = SessionId("s_t1545_offline".into());
    seed_agent(&store, &sid.0, "offline-bot", Presence::Offline).await;

    let sink = WsSink::new(64, Some(store.clone()));
    let mut rx = sink.subscribe();

    sink.emit(WsEvent::AgentUpdate {
        session_id: sid.clone(),
        kind: AgentUpdateKind::Text,
        data: serde_json::json!({ "itemId": "i1", "text": "stray" }),
    })
    .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("offline")
    );
    let n1 = rx.try_recv().expect("agent.update");
    assert_eq!(n1.method, "agent.update");
    assert!(
        rx.try_recv().is_err(),
        "offline agent must not emit busy status"
    );
}
