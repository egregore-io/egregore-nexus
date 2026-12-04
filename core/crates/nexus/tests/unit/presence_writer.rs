use super::*;
use async_trait::async_trait;
use nexus_store::repos::{Agents, NewAgent, NewAgentRuntime, NewSession};

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<WsEvent>>,
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[test]
fn transport_registry_tracks_multiple_handles_per_session() {
    let registry = TransportRegistry::new();
    let session = SessionId("s_transport".into());

    registry.attach(&session, TransportHandle::EventLoop);
    registry.attach(&session, TransportHandle::NativeForwarder("claude".into()));
    assert!(registry.is_present(&session));

    registry.detach(&session, &TransportHandle::EventLoop);
    assert!(registry.is_present(&session));

    registry.detach(&session, &TransportHandle::NativeForwarder("claude".into()));
    assert!(!registry.is_present(&session));
}

#[tokio::test]
async fn presence_writer_materializes_offline_projection() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let registry = TransportRegistry::new();
    let sink = Arc::new(RecordingSink::default());
    let writer = PresenceWriter::new(store.clone(), sink.clone(), registry.clone());
    let session = SessionId("s_present".into());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_present".into(),
            project: "default".into(),
            name: Some("present".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("present".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_present".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: "a_present".into(),
            harness: "codex".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    writer.mark_transport_offline(&session).await.unwrap();

    assert!(!registry.is_present(&session));
    let row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("offline"));
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert!(!runtime.active);
    assert_eq!(runtime.presence.as_deref(), Some("offline"));
    assert!(runtime.stopped_at.is_some());
    assert_eq!(
        sink.events.lock().unwrap().as_slice(),
        &[WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::Offline,
            paused: false,
        }]
    );

    // Idempotent writes are not transitions and must not flood the ordered fleet lane.
    writer.mark_transport_offline(&session).await.unwrap();
    assert_eq!(sink.events.lock().unwrap().len(), 1);

    writer.materialize_online(&session).await.unwrap();
    assert_eq!(
        sink.events.lock().unwrap().last(),
        Some(&WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::Online,
            paused: false,
        })
    );

    // Transport liveness is orthogonal to operator-authored activity state. The periodic
    // harness keeper must refresh heartbeat/active without erasing an explicit busy status.
    Sessions::new(&store)
        .set_presence(&session, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&session.0, Presence::Busy)
        .await
        .unwrap();
    let events_before_busy_refresh = sink.events.lock().unwrap().len();
    writer.materialize_online(&session).await.unwrap();
    let busy = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(busy.presence.as_deref(), Some("busy"));
    assert_eq!(runtime.presence.as_deref(), Some("busy"));
    assert!(runtime.active);
    assert_eq!(
        sink.events.lock().unwrap().len(),
        events_before_busy_refresh
    );

    Sessions::new(&store)
        .set_paused(&session, true, Some("self"))
        .await
        .unwrap();
    writer.materialize_offline(&session).await.unwrap();
    let events_before_paused_activity = sink.events.lock().unwrap().len();
    writer.restore_online_on_activity(&session).await.unwrap();
    let paused = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paused.presence.as_deref(), Some("offline"));
    assert!(!runtime.active);
    assert_eq!(runtime.presence.as_deref(), Some("offline"));
    assert_eq!(
        sink.events.lock().unwrap().len(),
        events_before_paused_activity
    );

    // Unpause and verify `not_responding` is materialized, preserved across passive
    // refreshes/activity, and only cleared by explicit recovery.
    Sessions::new(&store)
        .set_paused(&session, false, None)
        .await
        .unwrap();
    writer.materialize_online(&session).await.unwrap();
    writer.materialize_not_responding(&session).await.unwrap();
    assert_eq!(
        sink.events.lock().unwrap().last(),
        Some(&WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::NotResponding,
            paused: false,
        })
    );
    let events_after_nr = sink.events.lock().unwrap().len();
    writer.materialize_online(&session).await.unwrap();
    writer.restore_online_on_activity(&session).await.unwrap();
    let nr_row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let nr_rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(nr_row.presence.as_deref(), Some("not_responding"));
    assert_eq!(nr_rt.presence.as_deref(), Some("not_responding"));
    assert_eq!(sink.events.lock().unwrap().len(), events_after_nr);

    writer.recover_online(&session).await.unwrap();
    let recovered_row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let recovered_rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered_row.presence.as_deref(), Some("online"));
    assert_eq!(recovered_rt.presence.as_deref(), Some("online"));
    assert_eq!(
        sink.events.lock().unwrap().last(),
        Some(&WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::Online,
            paused: false,
        })
    );

    // T-546 alignment: boot adoption (`mark_transport_present`) must NOT silently clear
    // `needs_setup` -> `online`, while explicit `recover_online` does.
    Sessions::new(&store)
        .set_presence(&session, Presence::NeedsSetup)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&session.0, Presence::NeedsSetup)
        .await
        .unwrap();
    writer
        .mark_transport_present(&session, TransportHandle::EventLoop)
        .await
        .unwrap();
    let adopted_setup = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(adopted_setup.presence.as_deref(), Some("needs_setup"));
    writer.recover_online(&session).await.unwrap();
    let cleared_setup = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleared_setup.presence.as_deref(), Some("online"));
}

#[tokio::test]
async fn presence_writer_and_mark_live_preserve_needs_setup_and_not_responding() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let registry = TransportRegistry::new();
    let sink = Arc::new(RecordingSink::default());
    let writer = PresenceWriter::new(store.clone(), sink.clone(), registry);
    let session = SessionId("s_setup".into());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_setup".into(),
            project: "default".into(),
            name: Some("setup-agent".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("setup-agent".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_setup".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: "a_setup".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    // Transition to needs_setup and verify idempotency.
    assert!(writer.set_needs_setup(&session).await.unwrap());
    assert!(!writer.set_needs_setup(&session).await.unwrap());
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        sink.events.lock().unwrap().as_slice(),
        &[WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::NeedsSetup,
            paused: false,
        }]
    );

    // Heartbeat keeper (materialize_online) and AgentRuntimes::mark_live MUST preserve needs_setup.
    writer.materialize_online(&session).await.unwrap();
    AgentRuntimes::new(&store)
        .mark_live(&session.0)
        .await
        .unwrap();
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("needs_setup")
    );

    // Heartbeat keeper and mark_live MUST also preserve not_responding.
    Sessions::new(&store)
        .set_presence(&session, Presence::NotResponding)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&session.0, Presence::NotResponding)
        .await
        .unwrap();
    writer.materialize_online(&session).await.unwrap();
    AgentRuntimes::new(&store)
        .mark_live(&session.0)
        .await
        .unwrap();
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("not_responding")
    );
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&session.0)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("not_responding")
    );
    // clear_needs_setup must NOT clobber not_responding.
    assert!(!writer.clear_needs_setup(&session).await.unwrap());

    // Set back to needs_setup, then verify materialize_online_for_resume resets to online.
    assert!(writer.set_needs_setup(&session).await.unwrap());
    writer
        .materialize_online_for_resume(&session)
        .await
        .unwrap();
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );

    // Set to needs_setup again and clear via clear_needs_setup.
    assert!(writer.set_needs_setup(&session).await.unwrap());
    assert!(writer.clear_needs_setup(&session).await.unwrap());
    assert!(!writer.clear_needs_setup(&session).await.unwrap());
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&session)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
    assert_eq!(
        sink.events.lock().unwrap().last(),
        Some(&WsEvent::AgentStatus {
            session_id: session.clone(),
            presence: Presence::Online,
            paused: false,
        })
    );
}
