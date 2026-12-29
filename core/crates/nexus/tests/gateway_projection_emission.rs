use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::WsSink;
use nexus_bus::Bus;
use nexus_contracts::ack::{AckRequest, AckResponse, AckThreadsRequest};
use nexus_contracts::batch::{ConsumeRequest, NexusBatch};
use nexus_contracts::register::{
    HeartbeatResponse, MemberListRequest, MemberListResponse, RegisterRequest, RegisterResponse,
    StatusRequest, StatusResponse, Whoami,
};
use nexus_contracts::{
    AgentId, BusPort, Caller, DispatchPort, EventSink, GatewayProjectionEffect,
    GatewayProjectionKind, IdentityPort, MessageId, NotifySendRequest, NotifyTarget, PortResult,
    SendRequest, SendTarget, SessionId, SubscribeRequest, Tier, WsEvent,
};
use nexus_store::repos::{
    AgentAccessGrants, AgentRuntimes, Agents, Inbox, NewAgent, NewAgentAccessGrant,
    NewAgentRuntime, NewSession, Sessions, Threads, ROLE_VIEWER,
};
use nexus_store::Store;

#[derive(Default)]
struct CaptureEvents(Mutex<Vec<GatewayProjectionEffect>>);

impl CaptureEvents {
    fn effects(&self) -> Vec<GatewayProjectionEffect> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl EventSink for CaptureEvents {
    async fn emit(&self, _event: WsEvent) {}

    async fn project(&self, effect: GatewayProjectionEffect) {
        self.0.lock().unwrap().push(effect);
    }
}

#[derive(Default)]
struct CaptureDispatch(Mutex<Vec<(SessionId, MessageId)>>);

#[async_trait]
impl DispatchPort for CaptureDispatch {
    async fn enqueue(&self, recipient: &SessionId, message: &MessageId) -> PortResult<()> {
        self.0
            .lock()
            .unwrap()
            .push((recipient.clone(), message.clone()));
        Ok(())
    }

    async fn consume(&self, _caller: &Caller, _req: ConsumeRequest) -> PortResult<NexusBatch> {
        unreachable!()
    }

    async fn ack(&self, _caller: &Caller, _req: AckRequest) -> PortResult<AckResponse> {
        unreachable!()
    }

    async fn ack_threads(
        &self,
        _caller: &Caller,
        _req: AckThreadsRequest,
    ) -> PortResult<AckResponse> {
        unreachable!()
    }
}

struct TestIdentity(HashMap<String, (Option<AgentId>, SessionId)>);

#[async_trait]
impl IdentityPort for TestIdentity {
    async fn register(&self, _req: RegisterRequest) -> PortResult<RegisterResponse> {
        unreachable!()
    }

    async fn whoami(&self, _caller: &Caller) -> PortResult<Whoami> {
        unreachable!()
    }

    async fn resolve(&self, project: &str, name: &str) -> PortResult<Caller> {
        let (agent_id, session) = self.0.get(name).expect("known test identity");
        Ok(Caller {
            agent_id: agent_id.clone(),
            session: session.clone(),
            name: name.into(),
            project: project.into(),
            tier: Tier::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
        })
    }

    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> PortResult<MemberListResponse> {
        unreachable!()
    }

    async fn status(&self, _caller: &Caller, _req: StatusRequest) -> PortResult<StatusResponse> {
        unreachable!()
    }

    async fn heartbeat(&self, _caller: &Caller) -> PortResult<HeartbeatResponse> {
        unreachable!()
    }

    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> PortResult<nexus_contracts::AssignProjectResponse> {
        unreachable!()
    }
}

async fn seed_agent(store: &Store, id: &str, name: Option<&str>, session: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: id.into(),
            project: "identity-metadata".into(),
            name: name.map(str::to_string),
            default_harness: Some("codex".into()),
            role: None,
            tier: None,
            owner: None,
        })
        .await
        .unwrap();
    let session_id = Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session.into()),
            name: name.map(str::to_string),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{session}")),
            cwd: None,
            project: "runtime-metadata".into(),
            transport: Some("app-server".into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(&session_id, id)
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session.into(),
            agent_id: id.into(),
            harness: "codex".into(),
            cwd: None,
            transport: Some("app-server".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

fn caller() -> Caller {
    Caller {
        agent_id: Some(AgentId("a_sender".into())),
        session: SessionId("s_sender".into()),
        name: "sender".into(),
        project: "caller-metadata".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

#[tokio::test]
async fn committed_notification_projects_once_with_id_only_target_and_no_fanout_field() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
    seed_agent(&store, "a_unnamed", None, "s_unnamed").await;
    let events = Arc::new(CaptureEvents::default());
    let bus = Bus::new(
        store.clone(),
        Arc::new(CaptureDispatch::default()),
        Arc::new(TestIdentity(HashMap::new())),
        events.clone(),
    );

    let request = NotifySendRequest {
        target: NotifyTarget::Agent {
            agent_id: AgentId("a_unnamed".into()),
        },
        source: Some("build-watch".into()),
        body: "ready".into(),
        idempotency_key: Some("notify:ready".into()),
        quiet: false,
    };
    let first = bus.notify(&caller(), request.clone()).await.unwrap();
    let replay = bus.notify(&caller(), request).await.unwrap();
    assert_eq!(first.message_id, replay.message_id);

    let effects = events.effects();
    assert_eq!(
        effects.len(),
        2,
        "one accepted fact plus one notification fact"
    );
    assert_eq!(effects[0].kind, GatewayProjectionKind::MessageAccepted);
    assert_eq!(effects[1].kind, GatewayProjectionKind::NotificationEmitted);
    assert_eq!(effects[0].payload["messageId"], first.message_id.0);
    assert_eq!(effects[1].payload["messageId"], first.message_id.0);
    assert_eq!(effects[0].payload["toAgentId"], "a_unnamed");
    assert!(effects[0].payload["toName"].is_null());
    assert_eq!(effects[0].payload["project"], "caller-metadata");
    assert!(effects[0].payload.get("fanout").is_none());
}

#[tokio::test]
async fn human_thread_and_dm_projections_never_claim_an_agent_identity() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    for (name, session) in [("browser-user", "s_browser"), ("browser-peer", "s_peer")] {
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(session.into()),
                name: Some(name.into()),
                agent: Some("webconsole".into()),
                kind: "human".into(),
                role: None,
                tier: "admin".into(),
                harness_session_id: None,
                client_key: Some(format!("ck_{session}")),
                cwd: None,
                project: "human-metadata".into(),
                transport: Some("websocket".into()),
            })
            .await
            .unwrap();
    }
    let thread_id = nexus_contracts::ThreadId("t_human_chat".into());
    Threads::new(&store)
        .create(&thread_id, "human-chat", "thread-metadata", "browser-user")
        .await
        .unwrap();
    for member in ["browser-user", "browser-peer"] {
        Threads::new(&store)
            .add_member(&thread_id, member)
            .await
            .unwrap();
    }
    let events = Arc::new(CaptureEvents::default());
    let bus = Bus::new(
        store.clone(),
        Arc::new(CaptureDispatch::default()),
        Arc::new(TestIdentity(HashMap::from([(
            "browser-peer".into(),
            (None, SessionId("s_peer".into())),
        )]))),
        events.clone(),
    );
    let human = Caller {
        agent_id: None,
        session: SessionId("s_browser".into()),
        name: "browser-user".into(),
        project: "caller-metadata".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    bus.send(
        &human,
        SendRequest {
            to: SendTarget::dm_name("browser-peer"),
            summary: None,
            body: "human dm".into(),
            mention: Vec::new(),
            metadata: None,
            idempotency_key: Some("human:dm".into()),
            auto_reply: false,
        },
    )
    .await
    .unwrap();
    bus.send(
        &human,
        SendRequest {
            to: SendTarget::Post {
                thread: "human-chat".into(),
            },
            summary: None,
            body: "human thread post".into(),
            mention: Vec::new(),
            metadata: None,
            idempotency_key: Some("human:thread".into()),
            auto_reply: false,
        },
    )
    .await
    .unwrap();

    let effects = events.effects();
    assert_eq!(effects.len(), 2);
    for effect in effects {
        assert_eq!(effect.kind, GatewayProjectionKind::MessageAccepted);
        assert_eq!(effect.payload["fromName"], "browser-user");
        assert!(effect.payload["fromAgentId"].is_null());
        assert_eq!(effect.payload["provenance"]["kind"], "human");
    }
    for table in ["agents", "agent_runtimes"] {
        let mut rows = store
            .identity_conn()
            .query(&format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn thread_fanout_is_daemon_resolved_but_projects_one_message_fact() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
    seed_agent(&store, "a_one", Some("one"), "s_one").await;
    seed_agent(&store, "a_two", Some("two"), "s_two").await;
    let thread_id = nexus_contracts::ThreadId("t_review".into());
    Threads::new(&store)
        .create(&thread_id, "review", "thread-metadata", "sender")
        .await
        .unwrap();
    for member in ["sender", "one", "two"] {
        Threads::new(&store)
            .add_member(&thread_id, member)
            .await
            .unwrap();
    }
    let events = Arc::new(CaptureEvents::default());
    let bus = Bus::new(
        store,
        Arc::new(CaptureDispatch::default()),
        Arc::new(TestIdentity(HashMap::from([
            (
                "one".into(),
                (Some(AgentId("a_one".into())), SessionId("s_one".into())),
            ),
            (
                "two".into(),
                (Some(AgentId("a_two".into())), SessionId("s_two".into())),
            ),
        ]))),
        events.clone(),
    );
    let ack = bus
        .send(
            &caller(),
            SendRequest {
                to: SendTarget::Post {
                    thread: "review".into(),
                },
                summary: None,
                body: "one durable post".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some("thread:one".into()),
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(ack.fanout, Some(2));
    let effects = events.effects();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].kind, GatewayProjectionKind::MessageAccepted);
    assert_eq!(effects[0].payload["messageId"], ack.message_id.0);
    assert_eq!(effects[0].payload["toName"], "review");
    assert_eq!(effects[0].payload["threadId"], "t_review");
    assert_eq!(effects[0].payload["project"], "thread-metadata");
    assert!(effects[0].payload.get("fanout").is_none());
}

#[tokio::test]
async fn terminal_delivery_projection_is_stable_and_failed_mutation_emits_nothing() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
    seed_agent(&store, "a_target", Some("target"), "s_target").await;
    let events = Arc::new(CaptureEvents::default());
    let bus = Bus::new(
        store.clone(),
        Arc::new(CaptureDispatch::default()),
        Arc::new(TestIdentity(HashMap::from([(
            "target".into(),
            (
                Some(AgentId("a_target".into())),
                SessionId("s_target".into()),
            ),
        )]))),
        events.clone(),
    );
    let before = events.effects().len();
    assert!(bus
        .send(
            &caller(),
            SendRequest {
                to: SendTarget::dm_name("target"),
                summary: None,
                body: "   ".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some("invalid".into()),
                auto_reply: false,
            },
        )
        .await
        .is_err());
    assert_eq!(events.effects().len(), before);

    let ack = bus
        .send(
            &caller(),
            SendRequest {
                to: SendTarget::dm_name("target"),
                summary: None,
                body: "settle me".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some("settle".into()),
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    let inbox = Inbox::new(&store);
    inbox
        .mark_notified(&SessionId("s_target".into()))
        .await
        .unwrap();
    assert_eq!(
        inbox
            .mark_injecting(&ack.message_id, &SessionId("s_target".into()))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        inbox
            .mark_delivery_error(
                &ack.message_id,
                &SessionId("s_target".into()),
                "target_dead",
                "target exited",
                None,
            )
            .await
            .unwrap(),
        1
    );
    let first = inbox
        .gateway_delivery_effect(&ack.message_id, &SessionId("s_target".into()))
        .await
        .unwrap()
        .unwrap();
    let replay = inbox
        .gateway_delivery_effect(&ack.message_id, &SessionId("s_target".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.event_id, replay.event_id);
    assert_eq!(first.kind, GatewayProjectionKind::DeliverySettled);
    assert_eq!(first.payload["state"], "error");
    assert_eq!(first.payload["errorCode"], "target_dead");
    assert_eq!(
        inbox
            .mark_delivery_error(
                &ack.message_id,
                &SessionId("s_target".into()),
                "target_dead",
                "automatic retry must not happen",
                None,
            )
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn thread_and_topic_mutations_project_declared_current_state() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
    let events = Arc::new(CaptureEvents::default());
    let bus = Bus::new(
        store,
        Arc::new(CaptureDispatch::default()),
        Arc::new(TestIdentity(HashMap::new())),
        events.clone(),
    );
    bus.create_thread(
        &caller(),
        nexus_contracts::CreateThreadRequest {
            name: "release".into(),
            members: vec![],
        },
    )
    .await
    .unwrap();
    bus.add_thread_member(
        &caller(),
        nexus_contracts::ThreadMemberRequest {
            name: "release".into(),
            member: "bravo".into(),
        },
    )
    .await
    .unwrap();
    bus.remove_thread_member(
        &caller(),
        nexus_contracts::ThreadMemberRequest {
            name: "release".into(),
            member: "bravo".into(),
        },
    )
    .await
    .unwrap();
    bus.subscribe(
        &caller(),
        SubscribeRequest {
            topic: "builds".into(),
            group: None,
        },
    )
    .await
    .unwrap();
    let effects = events.effects();
    let kinds = effects.iter().map(|effect| effect.kind).collect::<Vec<_>>();
    assert!(kinds.contains(&GatewayProjectionKind::ThreadDeclared));
    assert!(kinds.contains(&GatewayProjectionKind::ThreadMembershipChanged));
    assert!(kinds.contains(&GatewayProjectionKind::TopicDeclared));
    assert!(kinds.contains(&GatewayProjectionKind::TopicSubscriptionChanged));

    // Removing a member back to the initial member list MUST emit a fresh unique event_id
    // (never suppressed as duplicate by ProjectionBacklog or projection_events).
    let membership_events = effects
        .iter()
        .filter(|effect| effect.kind == GatewayProjectionKind::ThreadMembershipChanged)
        .collect::<Vec<_>>();
    assert_eq!(membership_events.len(), 3);
    assert_eq!(
        membership_events[0].payload["members"],
        serde_json::json!(["sender"])
    );
    assert_eq!(
        membership_events[1].payload["members"],
        serde_json::json!(["sender", "bravo"])
    );
    assert_eq!(
        membership_events[2].payload["members"],
        serde_json::json!(["sender"])
    );
    assert_ne!(
        membership_events[0].event_id, membership_events[2].event_id,
        "returning to a previously-seen member list must emit a distinct event_id"
    );
}

#[tokio::test]
async fn committed_lifecycle_events_project_identity_runtime_and_presence() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
    AgentAccessGrants::new(&store)
        .grant(NewAgentAccessGrant {
            agent_id: "a_sender".into(),
            principal_project: "stale-project".into(),
            principal_name: "old-delegate-name".into(),
            principal_session_id: Some("s_delegate".into()),
            principal_agent_id: Some("a_delegate".into()),
            role: ROLE_VIEWER.into(),
            granted_by_name: "owner".into(),
            granted_by_project: "default".into(),
        })
        .await
        .unwrap();
    let publisher = GatewayStreamPublisher::new(32);
    let mut rx = publisher.subscribe();
    let sink = WsSink::new(32, Some(store)).with_gateway_stream(publisher);
    sink.emit(WsEvent::AgentSpawned {
        session_id: SessionId("s_sender".into()),
        name: Some("sender".into()),
        agent_id: Some("a_sender".into()),
    })
    .await;

    let first = rx.recv().await.unwrap();
    let second = rx.recv().await.unwrap();
    let projections = [first, second]
        .into_iter()
        .map(|frame| match frame {
            GatewayStreamFrame::Projection { event } => event,
            other => panic!("expected lifecycle projection, got {other:?}"),
        })
        .collect::<Vec<_>>();
    let kinds = projections
        .iter()
        .map(|event| event.kind)
        .collect::<Vec<_>>();
    assert!(kinds.contains(&GatewayProjectionKind::IdentityUpserted));
    assert!(kinds.contains(&GatewayProjectionKind::RuntimeUpserted));
    let identity = projections
        .iter()
        .find(|event| event.kind == GatewayProjectionKind::IdentityUpserted)
        .expect("identity projection");
    assert_eq!(
        identity.payload["accessGrants"][0]["principalAgentId"],
        "a_delegate"
    );
    assert_eq!(identity.payload["accessGrants"][0]["role"], ROLE_VIEWER);

    sink.emit(WsEvent::AgentStatus {
        session_id: SessionId("s_sender".into()),
        presence: nexus_contracts::Presence::Busy,
        paused: false,
    })
    .await;
    match rx.recv().await.unwrap() {
        GatewayStreamFrame::Projection { event } => {
            assert_eq!(event.kind, GatewayProjectionKind::PresenceChanged)
        }
        other => panic!("expected presence projection, got {other:?}"),
    }
}

mod gap_recovery_review {
    use super::*;
    use nexus::daemon::gateway_projection_backlog::GatewayProjectionBacklog;
    use nexus::daemon::gateway_stream_socket::{
        serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    };
    use nexus::daemon::projection_state_resync::{
        republish_projection_state, spawn_projection_state_resync,
    };
    use nexus_common::{GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode};
    use nexus_contracts::GatewayProjectionAck;
    use tokio::io::{duplex, AsyncRead, AsyncReadExt, AsyncWrite};
    use tokio::time::{timeout, Duration};

    const EPOCH: &str = "boot-projection-review";

    fn publisher(max_events: usize) -> GatewayStreamPublisher {
        GatewayStreamPublisher::new_with_projection_config(
            32,
            GatewayProjectionBacklogConfig {
                delivery_mode: GatewayProjectionDeliveryMode::Buffered,
                max_events,
                max_bytes: 1_000_000,
                batch_events: max_events,
            },
            EPOCH,
        )
    }

    async fn next_frame(reader: &mut (impl AsyncRead + Unpin)) -> GatewayStreamFrame {
        let len = reader.read_u32().await.unwrap() as usize;
        let mut bytes = vec![0; len];
        reader.read_exact(&mut bytes).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn bounded_frame(reader: &mut (impl AsyncRead + Unpin)) -> GatewayStreamFrame {
        timeout(Duration::from_secs(2), next_frame(reader))
            .await
            .unwrap()
    }

    async fn hello(writer: &mut (impl AsyncWrite + Unpin)) {
        write_gateway_client_frame(
            writer,
            &GatewayStreamClientFrame::Hello {
                version: 1,
                token: "test-token".into(),
                subscriptions: vec![],
                hooks: None,
            },
        )
        .await
        .unwrap();
    }

    async fn ack(writer: &mut (impl AsyncWrite + Unpin), through_seq: i64) {
        write_gateway_client_frame(
            writer,
            &GatewayStreamClientFrame::ProjectionAck {
                ack: GatewayProjectionAck {
                    daemon_epoch: EPOCH.into(),
                    through_seq,
                },
            },
        )
        .await
        .unwrap();
    }

    fn fill(publisher: &GatewayStreamPublisher, count: usize) {
        for i in 0..count {
            let id = format!("message:review-filler-{i}");
            publisher.publish_projection(
                &id,
                GatewayProjectionKind::MessageAccepted,
                1,
                serde_json::json!({"messageId": id}),
            );
        }
    }

    #[tokio::test]
    async fn acknowledged_loss_restores_active_runtime_and_session() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        seed_agent(&store, "a_resume", Some("resume"), "s_resumed").await;
        let publisher = publisher(8);
        let events =
            Arc::new(WsSink::new(32, Some(store.clone())).with_gateway_stream(publisher.clone()));
        let mut original = publisher.subscribe();
        events
            .emit(WsEvent::AgentSpawned {
                session_id: SessionId("s_resumed".into()),
                name: Some("resume".into()),
                agent_id: Some("a_resume".into()),
            })
            .await;
        let mut original_runtime_seq = None;
        while let Ok(frame) = original.try_recv() {
            if let GatewayStreamFrame::Projection { event } = frame {
                if event.kind == GatewayProjectionKind::RuntimeUpserted {
                    assert_eq!(event.payload["runtimeId"], "s_resumed");
                    assert_eq!(event.payload["sessionId"], "s_resumed");
                    original_runtime_seq = Some(event.seq);
                }
            }
        }
        let original_runtime_seq =
            original_runtime_seq.expect("fixture emits a runtime descriptor");
        fill(&publisher, 8);

        let worker =
            spawn_projection_state_resync(store.clone(), events, publisher.state_resync_notifier());
        let (client, server) = duplex(32_768);
        let (mut read, mut write) = tokio::io::split(client);
        let _server_task = tokio::spawn(serve_gateway_stream_connection(
            server,
            store,
            publisher,
            "test-token".into(),
            EPOCH.into(),
        ));
        hello(&mut write).await;
        assert!(matches!(
            bounded_frame(&mut read).await,
            GatewayStreamFrame::Ready { .. }
        ));
        let GatewayStreamFrame::ProjectionGap { gap } = bounded_frame(&mut read).await else {
            panic!("expected the overflow boundary before replay");
        };
        assert!(gap.after_seq < original_runtime_seq && original_runtime_seq <= gap.through_seq);
        let mut last_seq = gap.through_seq;
        for _ in 0..8 {
            let GatewayStreamFrame::Projection { event } = bounded_frame(&mut read).await else {
                panic!("expected retained events after the gap");
            };
            assert_eq!(event.kind, GatewayProjectionKind::MessageAccepted);
            last_seq = event.seq;
        }
        ack(&mut write, last_seq).await;

        let mut identity = false;
        let mut runtime = false;
        let _ = timeout(Duration::from_secs(2), async {
            while !(identity && runtime) {
                if let GatewayStreamFrame::Projection { event } = next_frame(&mut read).await {
                    ack(&mut write, event.seq).await;
                    identity |= event.kind == GatewayProjectionKind::IdentityUpserted
                        && event.payload["agentId"] == "a_resume";
                    runtime |= event.kind == GatewayProjectionKind::RuntimeUpserted
                        && event.payload["agentId"] == "a_resume"
                        && event.payload["sessionId"] == "s_resumed"
                        && event.payload["runtimeId"] == "s_resumed";
                }
            }
        })
        .await;
        worker.abort();
        assert!(
            identity,
            "control: accepting the loss must wake the republisher"
        );
        assert!(
            runtime,
            "the live session stays missing when its runtime.upserted was evicted"
        );
    }

    #[tokio::test]
    async fn connected_gateway_progresses_when_an_inflight_event_is_evicted() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let publisher = publisher(2);
        publisher.publish_projection(
            "message:in-flight",
            GatewayProjectionKind::MessageAccepted,
            1,
            serde_json::json!({"messageId": "in-flight"}),
        );
        let (client, server) = duplex(8192);
        let (mut read, mut write) = tokio::io::split(client);
        let _server_task = tokio::spawn(serve_gateway_stream_connection(
            server,
            store,
            publisher.clone(),
            "test-token".into(),
            EPOCH.into(),
        ));
        hello(&mut write).await;
        assert!(matches!(
            bounded_frame(&mut read).await,
            GatewayStreamFrame::Ready { .. }
        ));
        let GatewayStreamFrame::Projection { event } = bounded_frame(&mut read).await else {
            panic!("expected the first event before overflowing");
        };
        assert_eq!(event.seq, 1);

        fill(&publisher, 2);
        assert_eq!(publisher.projection_stats().gaps, 1);
        ack(&mut write, event.seq).await;
        let next = bounded_frame(&mut read).await;
        assert!(
            matches!(
                next,
                GatewayStreamFrame::ProjectionGap { .. } | GatewayStreamFrame::Projection { .. }
            ),
            "the ACK for delivered seq 1 must advance recovery on this connection; got {next:?}"
        );
    }

    struct BufferedSink(GatewayProjectionBacklog);

    #[async_trait]
    impl EventSink for BufferedSink {
        async fn emit(&self, _event: WsEvent) {}

        async fn project(&self, effect: GatewayProjectionEffect) {
            self.0.append(
                &effect.event_id,
                effect.kind,
                effect.occurred_at,
                effect.payload,
            );
        }
    }

    #[tokio::test]
    async fn recovery_does_not_evict_previously_unsent_messages() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        seed_agent(&store, "a_one", Some("one"), "s_one").await;
        seed_agent(&store, "a_two", Some("two"), "s_two").await;
        let sink = BufferedSink(GatewayProjectionBacklog::with_epoch(
            GatewayProjectionBacklogConfig {
                delivery_mode: GatewayProjectionDeliveryMode::Buffered,
                max_events: 4,
                max_bytes: 1_000_000,
                batch_events: 1,
            },
            EPOCH,
        ));
        let backlog = &sink.0;
        for i in 1..=5 {
            let id = format!("message:{i}");
            backlog.append(
                &id,
                GatewayProjectionKind::MessageAccepted,
                1,
                serde_json::json!({"messageId": id}),
            );
        }
        let replay = backlog.replay_batch();
        assert_eq!(replay.gap.unwrap().through_seq, 1);
        assert_eq!(replay.events.iter().map(|e| e.seq).collect::<Vec<_>>(), [2]);
        backlog
            .ack(&GatewayProjectionAck {
                daemon_epoch: EPOCH.into(),
                through_seq: 1,
            })
            .unwrap();
        assert!(backlog.take_resync_required());

        // The Gateway has not seen seq 3, and no new traffic arrives except the resync itself.
        // This snapshot needs only two rows, smaller than the backlog on an empty queue.
        republish_projection_state(&store, &sink).await;
        let next = backlog.replay_batch();
        assert!(
            next.gap.as_ref().is_none_or(|gap| gap.through_seq < 3),
            "resync alone evicted a committed message that was never sent: {:?}",
            next.gap,
        );
    }

    #[tokio::test]
    async fn incremental_acks_finish_a_snapshot_that_fits_the_backlog() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        seed_agent(&store, "a_one", Some("one"), "s_one").await;
        seed_agent(&store, "a_two", Some("two"), "s_two").await;
        let config = GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 4,
            max_bytes: 1_000_000,
            batch_events: 1,
        };
        let empty = BufferedSink(GatewayProjectionBacklog::with_epoch(config.clone(), EPOCH));
        republish_projection_state(&store, &empty).await;
        assert_eq!(empty.0.stats().events, 2, "both snapshot rows fit");
        assert_eq!(
            empty.0.stats().deferred,
            0,
            "fixture is not an oversized snapshot"
        );

        let sink = BufferedSink(GatewayProjectionBacklog::with_epoch(config, EPOCH));
        let backlog = &sink.0;
        for i in 1..=5 {
            let id = format!("message:{i}");
            backlog.append(
                &id,
                GatewayProjectionKind::MessageAccepted,
                1,
                serde_json::json!({"messageId": id}),
            );
        }
        let gap = backlog.replay_batch().gap.unwrap();
        assert_eq!(gap.through_seq, 1);
        backlog
            .ack(&GatewayProjectionAck {
                daemon_epoch: EPOCH.into(),
                through_seq: 1,
            })
            .unwrap();
        assert!(backlog.take_resync_required());
        republish_projection_state(&store, &sink).await;

        // No further messages arrive. Let the resync worker run after every ordinary ACK before
        // the next ACK arrives, which leaves a one-slot window as long as the worker refills it.
        let mut identities = Vec::new();
        let mut event_seqs = Vec::new();
        for _ in 0..20 {
            let replay = backlog.replay_batch();
            assert!(replay.gap.is_none(), "resync must not introduce more loss");
            let Some(event) = replay.events.first() else {
                break;
            };
            event_seqs.push(event.seq);
            if event.kind == GatewayProjectionKind::IdentityUpserted {
                identities.push(event.payload["agentId"].as_str().unwrap().to_owned());
            }
            backlog
                .ack(&GatewayProjectionAck {
                    daemon_epoch: EPOCH.into(),
                    through_seq: event.seq,
                })
                .unwrap();
            if backlog.take_resync_required() {
                republish_projection_state(&store, &sink).await;
            }
        }
        assert!(
            event_seqs.starts_with(&[2, 3, 4, 5]),
            "all retained messages drain"
        );
        assert!(
            identities.iter().any(|id| id == "a_one") && identities.iter().any(|id| id == "a_two"),
            "ordinary advancing ACKs must deliver both rows; got {identities:?}, seqs {event_seqs:?}",
        );
    }

    #[test]
    fn extended_gap_preserves_resync_for_previously_delivered_loss() {
        let backlog = GatewayProjectionBacklog::with_epoch(
            GatewayProjectionBacklogConfig {
                delivery_mode: GatewayProjectionDeliveryMode::Buffered,
                max_events: 2,
                max_bytes: 1_000_000,
                batch_events: 2,
            },
            EPOCH,
        );
        let append = |i| {
            let id = format!("message:{i}");
            backlog.append(
                &id,
                GatewayProjectionKind::MessageAccepted,
                1,
                serde_json::json!({"messageId": id}),
            );
        };
        for i in 1..=3 {
            append(i);
        }
        let replay = backlog.replay_batch();
        assert_eq!(replay.gap.unwrap().through_seq, 1);
        assert_eq!(
            replay.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            [2, 3]
        );

        // Seq 1 was delivered only as a loss boundary. Seq 2 was delivered as a fact, but is
        // evicted before the ordered ACKs for that boundary and fact are processed.
        append(4);
        backlog
            .ack(&GatewayProjectionAck {
                daemon_epoch: EPOCH.into(),
                through_seq: 1,
            })
            .unwrap();
        let wake_for_gap = backlog.take_resync_required();
        backlog
            .ack(&GatewayProjectionAck {
                daemon_epoch: EPOCH.into(),
                through_seq: 2,
            })
            .unwrap();
        let wake_after_delivered_fact = backlog.take_resync_required();
        assert!(
            wake_for_gap || wake_after_delivered_fact,
            "ACKing a real loss boundary must schedule recovery even if overflow extended it",
        );
    }
}

#[tokio::test]
async fn human_sessions_cannot_enter_the_agent_fleet_projection() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_agent(&store, "a_browser", Some("browser-user"), "s_browser").await;
    store
        .conn
        .execute(
            "UPDATE sessions SET kind = 'human', tier = 'admin' WHERE session_id = 's_browser'",
            (),
        )
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(32);
    let mut rx = publisher.subscribe();
    let sink = WsSink::new(32, Some(store)).with_gateway_stream(publisher);
    sink.emit(WsEvent::AgentSpawned {
        session_id: SessionId("s_browser".into()),
        name: Some("browser-user".into()),
        agent_id: Some("a_browser".into()),
    })
    .await;

    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv())
            .await
            .is_err(),
        "a human session must not produce fleet, identity, or runtime projection frames"
    );
}

#[tokio::test]
async fn spawned_projection_fails_closed_when_any_authoritative_repo_is_missing_or_faulted() {
    for mutation in [
        "DROP TABLE sessions",
        "DROP TABLE agents",
        "DROP TABLE agent_runtimes",
        "DROP TABLE agent_acl_grants",
        "DELETE FROM agents WHERE agent_id = 'a_sender'",
        "DELETE FROM agent_runtimes WHERE runtime_id = 's_sender'",
    ] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        seed_agent(&store, "a_sender", Some("sender"), "s_sender").await;
        store.conn.execute(mutation, ()).await.unwrap();
        let publisher = GatewayStreamPublisher::new(32);
        let mut rx = publisher.subscribe();
        let sink = WsSink::new(32, Some(store)).with_gateway_stream(publisher);

        sink.emit(WsEvent::AgentSpawned {
            session_id: SessionId("s_sender".into()),
            name: Some("sender".into()),
            agent_id: Some("a_sender".into()),
        })
        .await;

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), rx.recv())
                .await
                .is_err(),
            "{mutation} must leave the existing Gateway projection untouched"
        );
    }
}
