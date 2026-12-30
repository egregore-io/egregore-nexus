//! Integration tests for T-954 (Headless Auto-Reply).
#![recursion_limit = "256"]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request as HttpRequest, Response as HttpResponse, StatusCode};
use hyper_util::rt::TokioIo;
use libsql::params;
use nexus::daemon::auto_reply::AutoReplyEngine;
use nexus::daemon::command_worker;
use nexus::daemon::gateway_hook_bridge::GatewayHookBridge;
use nexus::daemon::services::loop_wiring::GatewayMessageHookPort;
use nexus::daemon::{dispatch, AppState};
use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand};
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, MockAdapter, StreamEvent};
use nexus_common::provenance::render_batch;
use nexus_common::{Config, HookGatewayMode, NexusError};
use nexus_contracts::{
    codes, entity_kind, AgentCreateRequest, AgentCreateResponse, AgentShowRequest,
    AgentShowResponse, AgentUpdateKind, AutoReplyHookPort, AutoReplyMode, BatchCounts,
    BatchMessage, BeforeAutoReplyAction, BusTurnCompletionObserver, BusTurnOutcome, BusTurnToken,
    Caller, CommittedExplicitSend, CompletedBusTurn, ConsumeRequest, CreateThreadRequest,
    DeleteThreadRequest, DispatchPort, ExplicitSendObserver, ExplicitSendTarget,
    GatewayHookCapabilities, HarnessId, HookAction, HookBeforeAutoReplyRequest,
    HookBeforeAutoReplyResult, HookBeforeSendRequest, HookBeforeSendResult, HookEvaluationRequest,
    HookEvaluationResponse, HookMessage, HookSender, Kind, Locality, Message, MessageHookPort,
    MessageId, MetadataEntityKind, MetadataSetRequest, NexusBatch, PortResult, RegisterRequest,
    Request, RequestId, Scope, SendRequest, SendTarget, SessionId, SpawnRequest, Tier, WsEvent,
};
use nexus_dispatch::InboxDrainer;
use nexus_store::repos::{
    message_metadata_is_auto_reply, resolve_agent_auto_reply, AgentRuntimes, Agents,
    CommandIntents, Inbox, Messages, Metadata, NewAgentRuntime, NewCommandIntent, NewSession,
    Sessions, Threads,
};
use nexus_store::{DaemonStore, Store};
use serde_json::{json, Value};
use tokio::net::TcpListener;

fn hid(name: &str) -> HarnessId {
    HarnessId::new(name).unwrap()
}

fn admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn rpc_req<T: serde::Serialize>(method: &str, params: &T) -> Request {
    Request {
        jsonrpc: nexus_contracts::JSONRPC_VERSION.to_string(),
        id: Some(RequestId::Num(1)),
        method: method.into(),
        params: Some(serde_json::to_value(params).unwrap()),
    }
}

fn agent_caller(session_id: &SessionId, agent_id: &str, name: &str) -> Caller {
    Caller {
        agent_id: Some(nexus_contracts::AgentId(agent_id.to_string())),
        session: session_id.clone(),
        name: name.to_string(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn setup_daemon_with_registry(
    registry: AdapterRegistry,
) -> (tempfile::TempDir, Arc<DaemonStore>, Arc<Store>, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let daemon = Arc::new(DaemonStore::open(db_path.to_str().unwrap()).await.unwrap());
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(dir.path().to_string_lossy().as_ref());
    state.wait_for_runtime_identity_ready().await.unwrap();
    (dir, daemon, store, state)
}

async fn register_human(state: &AppState, name: &str) -> Caller {
    let reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: hid("other"),
            harness_session_id: format!("hs-{name}"),
            project: "default".into(),
            client_key: format!("ck-{name}"),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(Kind::Human),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    Caller {
        agent_id: reg.agent_id,
        session: reg.session_id,
        name: name.into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn register_peer_agent(state: &AppState, name: &str) -> Caller {
    let reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: hid("other"),
            harness_session_id: format!("hs-{name}"),
            project: "default".into(),
            client_key: format!("ck-{name}"),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    Caller {
        agent_id: reg.agent_id,
        session: reg.session_id,
        name: name.into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn launch_headless(
    state: &AppState,
    name: &str,
    auto_reply: Option<AutoReplyMode>,
) -> (SessionId, String) {
    let spawned = state
        .launch_agent(
            SpawnRequest {
                kind: hid("codex"),
                name: Some(name.into()),
                identity_policy: None,
                cwd: Some("/tmp".into()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            },
            "default",
            None,
        )
        .await
        .expect("launch headless agent");
    let aid = Sessions::new(&state.store)
        .find_by_session_id(&spawned.session_id)
        .await
        .unwrap()
        .and_then(|row| row.agent_id)
        .unwrap_or_else(|| format!("a_{}", spawned.session_id.0));
    (spawned.session_id, aid)
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
struct StoredMsg {
    message_id: String,
    from_name: String,
    kind: String,
    to_name: Option<String>,
    thread_id: Option<String>,
    body: String,
    metadata_json: Option<String>,
    created_at: i64,
}

async fn query_outbound_messages(store: &Store, from_name: &str) -> Vec<StoredMsg> {
    let mut rows = store
        .conn
        .query(
            "SELECT message_id, from_name, kind, to_name, thread_id, body, metadata_json, created_at \
             FROM messages WHERE from_name = ?1 ORDER BY created_at ASC, message_id ASC",
            params![from_name.to_string()],
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        out.push(StoredMsg {
            message_id: row.get(0).unwrap(),
            from_name: row.get(1).unwrap(),
            kind: row.get(2).unwrap(),
            to_name: row.get(3).unwrap(),
            thread_id: row.get(4).unwrap(),
            body: row.get(5).unwrap(),
            metadata_json: row.get(6).unwrap(),
            created_at: row.get(7).unwrap(),
        });
    }
    out
}

async fn wait_for_outbound_count(
    store: &Store,
    from_name: &str,
    expected_min: usize,
) -> Vec<StoredMsg> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let msgs = query_outbound_messages(store, from_name).await;
            if msgs.len() >= expected_min {
                return msgs;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for {expected_min} outbound msgs from {from_name}")
    })
}

async fn wait_for_turn_end(
    rx: &mut tokio::sync::broadcast::Receiver<nexus_contracts::Notification>,
    target_session: &SessionId,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok(notif) => {
                    if let Some(params) = notif.params {
                        if let Ok(WsEvent::AgentUpdate {
                            session_id,
                            kind: AgentUpdateKind::TurnEnd,
                            ..
                        }) = serde_json::from_value::<WsEvent>(params)
                        {
                            if &session_id == target_session {
                                return;
                            }
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(err) => panic!("ws recv error: {err}"),
            }
        }
    })
    .await
    .expect("timed out waiting for TurnEnd");
    // Give async turn completion observer a brief moment to persist auto-reply.
    tokio::time::sleep(Duration::from_millis(60)).await;
}

fn sink_for_test() -> Arc<dyn nexus_contracts::EventSink> {
    #[derive(Default)]
    struct NullSink;
    #[async_trait]
    impl nexus_contracts::EventSink for NullSink {
        async fn emit(&self, _event: WsEvent) {}
    }
    Arc::new(NullSink)
}

#[derive(Default)]
struct RecordingAutoReplyHook {
    calls: Mutex<Vec<HookBeforeAutoReplyRequest>>,
    decisions: Mutex<VecDeque<BeforeAutoReplyAction>>,
    rewrite_text: Mutex<Option<String>>,
}

impl RecordingAutoReplyHook {
    fn with_action(action: BeforeAutoReplyAction, rewrite: Option<&str>) -> Self {
        let mut q = VecDeque::new();
        q.push_back(action);
        Self {
            calls: Mutex::new(Vec::new()),
            decisions: Mutex::new(q),
            rewrite_text: Mutex::new(rewrite.map(str::to_string)),
        }
    }
}

#[async_trait]
impl AutoReplyHookPort for RecordingAutoReplyHook {
    async fn before_auto_reply(
        &self,
        request: HookBeforeAutoReplyRequest,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        let eval_id = request.evaluation_id.clone();
        self.calls.lock().unwrap().push(request);
        let action = self
            .decisions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(BeforeAutoReplyAction::Allow);
        let text = match action {
            BeforeAutoReplyAction::Rewrite => self.rewrite_text.lock().unwrap().clone(),
            _ => None,
        };
        Ok(HookBeforeAutoReplyResult {
            evaluation_id: eval_id,
            action,
            text,
            executed_by: Vec::new(),
        })
    }
}

#[derive(Clone)]
struct LiveAsyncTestAdapter {
    events: Vec<StreamEvent>,
}

#[async_trait]
impl Adapter for LiveAsyncTestAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        true
    }

    async fn inject_with_owned_live_relay(
        &self,
        _prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<nexus_contracts::BusTurnOutcome, AdapterInjectError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        on_turn_owned(Some(rx));
        if let Some(ev) = accepted_event {
            let _ = tx.send(ev);
        }
        let events = self.events.clone();
        for (idx, ev) in events.into_iter().enumerate() {
            if idx > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            let _ = tx.send(ev);
        }
        drop(tx);
        Ok(nexus_contracts::BusTurnOutcome::Completed)
    }
}

#[tokio::test]
async fn defaults_metadata_and_headed_opt_out() {
    assert_eq!(
        resolve_agent_auto_reply(None, Some("acp")),
        AutoReplyMode::Humans
    );
    assert_eq!(
        resolve_agent_auto_reply(None, Some("pty")),
        AutoReplyMode::Off
    );
    assert_eq!(
        resolve_agent_auto_reply(None, Some("mux")),
        AutoReplyMode::Off
    );
    assert_eq!(resolve_agent_auto_reply(None, None), AutoReplyMode::Off);
    assert_eq!(
        resolve_agent_auto_reply(Some(r#"{"auto_reply":"all"}"#), Some("pty")),
        AutoReplyMode::All
    );
    assert_eq!(
        resolve_agent_auto_reply(Some(r#"{"auto_reply":"off"}"#), Some("acp")),
        AutoReplyMode::Off
    );

    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock.clone()) as Arc<dyn Adapter>),
    );
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;

    // 1) Headless ACP launch without explicit --auto-reply defaults to `humans` on agent.show.
    let (_acp_sid, acp_aid) = launch_headless(&state, "acp-default", None).await;
    let show_acp = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.show",
            &AgentShowRequest {
                agent_id: Some(nexus_contracts::AgentId(acp_aid.clone())),
                name: None,
            },
        ),
    )
    .await;
    let show_acp: AgentShowResponse = serde_json::from_value(show_acp.result.unwrap()).unwrap();
    assert_eq!(show_acp.agent.auto_reply, Some(AutoReplyMode::Humans));

    // 2) Creating a durable identity and registering a headed (`pty`) runtime defaults to `off`.
    let created = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.create",
            &AgentCreateRequest {
                name: "headed-pty".into(),
                default_harness: Some(hid("codex")),
                project: Some("default".into()),
                role: None,
                auto_reply: None,
            },
        ),
    )
    .await;
    let created: AgentCreateResponse = serde_json::from_value(created.result.unwrap()).unwrap();
    let pty_aid = created.agent.agent_id.0.clone();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "rt_pty_1".into(),
            agent_id: pty_aid.clone(),
            harness: "codex".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("rt_pty_1".into()),
            name: Some("headed-pty".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs-pty".into()),
            client_key: Some("ck-pty".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    let show_pty = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "agent.show",
            &AgentShowRequest {
                agent_id: Some(nexus_contracts::AgentId(pty_aid.clone())),
                name: None,
            },
        ),
    )
    .await;
    let show_pty: AgentShowResponse = serde_json::from_value(show_pty.result.unwrap()).unwrap();
    assert_eq!(show_pty.agent.auto_reply, Some(AutoReplyMode::Off));

    // 3) Invalid metadata values fail validation; valid updates persist via metadata.set.
    let bad_meta = dispatch(
        &state,
        Some(admin_caller()),
        rpc_req(
            "metadata.set",
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: acp_aid.clone(),
                id_kind: None,
                metadata: json!({"auto_reply": "invalid-mode"}),
                expected_revision: None,
                replace: None,
            },
        ),
    )
    .await;
    assert!(bad_meta.error.is_some());

    let updated = Metadata::new(&store)
        .set_agent_auto_reply(&acp_aid, AutoReplyMode::All)
        .await
        .unwrap();
    assert_eq!(updated.metadata["auto_reply"], "all");
    let row = Agents::new(&store)
        .find_by_id(&acp_aid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resolve_agent_auto_reply(row.metadata_json.as_deref(), Some("acp")),
        AutoReplyMode::All
    );
}

#[tokio::test]
async fn human_dm_prose_turn_sends_tagged_auto_reply_and_skips_empty_prose() {
    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    let adapter_handle = mock.clone();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(adapter_handle.clone()) as Arc<dyn Adapter>),
    );
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let operator_behavior = register_human(&state, "operator_case").await;
    let (sid, _aid) = launch_headless(&state, "responder", None).await;

    let mut rx = state.ws.subscribe();
    mock.script_updates(vec!["I have reviewed the diff and it looks solid."]);
    state
        .bus
        .send(
            &operator_behavior,
            SendRequest {
                to: SendTarget::dm_name("responder"),
                summary: None,
                body: "Can you check the diff?".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    wait_for_turn_end(&mut rx, &sid).await;
    let sent = wait_for_outbound_count(&store, "responder", 1).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].kind, "dm");
    assert_eq!(sent[0].to_name.as_deref(), Some("operator_case"));
    assert_eq!(sent[0].body, "I have reviewed the diff and it looks solid.");
    assert!(
        message_metadata_is_auto_reply(sent[0].metadata_json.as_deref()),
        "expected auto_reply metadata: {:?}",
        sent[0].metadata_json
    );
    let persisted = Messages::new(&store)
        .get("default", &MessageId(sent[0].message_id.clone()))
        .await
        .unwrap()
        .unwrap();
    assert!(persisted.auto_reply);

    // Case 5: empty / whitespace-only final prose produces NO auto-reply.
    mock.script_updates(vec!["   \n\t  "]);
    state
        .bus
        .send(
            &operator_behavior,
            SendRequest {
                to: SendTarget::dm_name("responder"),
                summary: None,
                body: "second ping with whitespace reply".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid).await;
    assert_eq!(query_outbound_messages(&store, "responder").await.len(), 1);
}

#[tokio::test]
async fn explicit_send_during_turn_suppresses_auto_reply() {
    let mock = MockAdapter::new();
    mock.script_updates(vec!["Turn complete after tool send."]);
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    let slot: Arc<Mutex<Option<(Arc<dyn nexus_contracts::BusPort>, Caller, SendTarget)>>> =
        Arc::new(Mutex::new(None));

    struct ExplicitWrapper {
        mock: MockAdapter,
        slot: Arc<Mutex<Option<(Arc<dyn nexus_contracts::BusPort>, Caller, SendTarget)>>>,
    }
    #[async_trait]
    impl Adapter for ExplicitWrapper {
        async fn open_session(&self) -> Result<(), NexusError> {
            self.mock.open_session().await
        }
        async fn resume(&self, k: &str) -> Result<(), NexusError> {
            self.mock.resume(k).await
        }
        async fn inject(&self, p: String) -> Result<(), AdapterInjectError> {
            self.mock.inject(p).await?;
            let maybe = self.slot.lock().unwrap().clone();
            if let Some((bus, caller, target)) = maybe {
                bus.send(
                    &caller,
                    SendRequest {
                        to: target,
                        summary: None,
                        body: "explicit tool reply".into(),
                        mention: Vec::new(),
                        metadata: None,
                        idempotency_key: None,
                        auto_reply: false,
                    },
                )
                .await
                .map_err(|e| AdapterInjectError::Contract(NexusError::Invalid(e.message)))?;
            }
            Ok(())
        }
        async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
            self.mock.stream_updates().await
        }
    }

    let slot_clone = slot.clone();
    let mock_clone = mock.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| {
            Arc::new(ExplicitWrapper {
                mock: mock_clone.clone(),
                slot: slot_clone.clone(),
            }) as Arc<dyn Adapter>
        }),
    );
    let state = AppState::wire_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(dir.path().to_string_lossy().as_ref());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let operator_behavior = register_human(&state, "operator_case").await;
    let (sid, aid) = launch_headless(&state, "explicit-agent", None).await;
    *slot.lock().unwrap() = Some((
        state.bus.clone(),
        agent_caller(&sid, &aid, "explicit-agent"),
        SendTarget::dm_name("operator_case"),
    ));

    let mut rx = state.ws.subscribe();
    state
        .bus
        .send(
            &operator_behavior,
            SendRequest {
                to: SendTarget::dm_name("explicit-agent"),
                summary: None,
                body: "please reply via tool".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    wait_for_turn_end(&mut rx, &sid).await;
    let sent = query_outbound_messages(&store, "explicit-agent").await;
    assert_eq!(
        sent.len(),
        1,
        "only explicit send must exist, no duplicate auto-reply"
    );
    assert_eq!(sent[0].body, "explicit tool reply");
    assert!(!message_metadata_is_auto_reply(
        sent[0].metadata_json.as_deref()
    ));
}

#[tokio::test]
async fn thread_and_multi_origin_batch_send_one_reply_per_distinct_origin() {
    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    let adapter_handle = mock.clone();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(adapter_handle.clone()) as Arc<dyn Adapter>),
    );
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let operator_behavior = register_human(&state, "operator_case").await;
    let alice = register_human(&state, "alice").await;
    let (sid, _aid) = launch_headless(&state, "worker", Some(AutoReplyMode::Humans)).await;

    // Create thread "design" with owner + worker as members.
    let create_thread = dispatch(
        &state,
        Some(operator_behavior.clone()),
        rpc_req(
            "thread.new",
            &CreateThreadRequest {
                name: "design".into(),
                members: vec!["worker".into()],
            },
        ),
    )
    .await;
    assert!(create_thread.error.is_none(), "{:?}", create_thread.error);

    // Insert 2 DMs from owner, 1 DM from alice, 1 post in "design" from owner, plus a human-only
    // inbound message directly via `Messages` + `inject_turn_observed` as one multi-origin batch.
    let now_ms = nexus_common::now();
    let msgs = Messages::new(&store);
    let make_dm = |id: &str, from: &str| Message {
        id: MessageId(id.into()),
        project: nexus_contracts::ProjectId("default".into()),
        from: from.into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: format!("ping from {from}"),
        summary: None,
        provenance: nexus_contracts::Provenance {
            from: from.into(),
            kind: Kind::Human,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: now_ms,
        auto_reply: false,
        relay: None,
    };
    let design_tid = Threads::new(&store)
        .find_active_by_name("default", "design")
        .await
        .unwrap()
        .unwrap()
        .thread_id;
    let t_msg = Message {
        id: MessageId("m_t1".into()),
        project: nexus_contracts::ProjectId("default".into()),
        from: "operator_case".into(),
        scope: Scope::Thread,
        thread: Some(design_tid),
        topic: None,
        body: "thread question".into(),
        summary: None,
        provenance: nexus_contracts::Provenance {
            from: "operator_case".into(),
            kind: Kind::Human,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: Some("design".into()),
            topic: None,
            stamp: None,
        },
        created_at: now_ms,
        auto_reply: false,
        relay: None,
    };
    let operator_aid = operator_behavior.agent_id.as_ref().map(|id| id.0.as_str());
    let alice_aid = alice.agent_id.as_ref().map(|id| id.0.as_str());
    msgs.insert_with_agents(&make_dm("m_e1", "operator_case"), operator_aid, None)
        .await
        .unwrap();
    msgs.insert_with_agents(&make_dm("m_e2", "operator_case"), operator_aid, None)
        .await
        .unwrap();
    msgs.insert_with_agents(&make_dm("m_a1", "alice"), alice_aid, None)
        .await
        .unwrap();
    msgs.insert_with_agents(&t_msg, operator_aid, None)
        .await
        .unwrap();

    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 3,
            thread: 1,
            total: 4,
        },
        dms: vec![
            BatchMessage {
                id: MessageId("m_e1".into()),
                from: "operator_case".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "ping 1".into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            },
            BatchMessage {
                id: MessageId("m_e2".into()),
                from: "operator_case".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "ping 2".into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            },
            BatchMessage {
                id: MessageId("m_a1".into()),
                from: "alice".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "ping alice".into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            },
        ],
        threads: vec![BatchMessage {
            id: MessageId("m_t1".into()),
            from: "operator_case".into(),
            kind: Kind::Human,
            scope: Scope::Thread,
            thread: Some("design".into()),
            topic: None,
            body: "thread question".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        dm_message_ids: vec![
            MessageId("m_e1".into()),
            MessageId("m_e2".into()),
            MessageId("m_a1".into()),
        ],
        thread_message_ids: vec![MessageId("m_t1".into())],
        message_ids: vec![
            MessageId("m_e1".into()),
            MessageId("m_e2".into()),
            MessageId("m_a1".into()),
            MessageId("m_t1".into()),
        ],
    };

    mock.script_updates(vec!["Batched auto-reply answer."]);
    state
        .agent
        .inject_turn_observed(
            &sid,
            &batch,
            sink_for_test(),
            WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "batch"}),
            },
        )
        .await
        .unwrap();

    let sent = wait_for_outbound_count(&store, "worker", 3).await;
    assert_eq!(
        sent.len(),
        3,
        "2 distinct DMs (operator_case collapsed + alice) + 1 thread"
    );
    assert_eq!(
        sent.iter()
            .filter(|m| m.kind == "dm" && m.to_name.as_deref() == Some("operator_case"))
            .count(),
        1
    );
    assert_eq!(
        sent.iter()
            .filter(|m| m.kind == "dm" && m.to_name.as_deref() == Some("alice"))
            .count(),
        1
    );
    assert_eq!(
        sent.iter()
            .filter(|m| m.kind == "thread" && m.to_name.as_deref() == Some("design"))
            .count(),
        1
    );
    assert!(sent
        .iter()
        .all(|m| message_metadata_is_auto_reply(m.metadata_json.as_deref())));
}

#[tokio::test]
async fn mode_off_humans_all_and_loop_guard_and_provenance() {
    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    let adapter_handle = mock.clone();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(adapter_handle.clone()) as Arc<dyn Adapter>),
    );
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let operator_behavior = register_human(&state, "operator_case").await;
    let peer = register_peer_agent(&state, "peer-bot").await;

    // 1) mode = off -> skips human DM.
    let (sid_off, _aid_off) = launch_headless(&state, "agent-off", Some(AutoReplyMode::Off)).await;
    let mut rx = state.ws.subscribe();
    mock.script_updates(vec!["should not send"]);
    state
        .bus
        .send(
            &operator_behavior,
            SendRequest {
                to: SendTarget::dm_name("agent-off"),
                summary: None,
                body: "hi".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid_off).await;
    assert!(query_outbound_messages(&store, "agent-off")
        .await
        .is_empty());

    // 2) mode = humans -> skips agent DM, replies to human DM.
    let (sid_hum, _aid_hum) =
        launch_headless(&state, "agent-humans", Some(AutoReplyMode::Humans)).await;
    mock.script_updates(vec!["reply check"]);
    state
        .bus
        .send(
            &peer,
            SendRequest {
                to: SendTarget::dm_name("agent-humans"),
                summary: None,
                body: "agent-to-agent".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid_hum).await;
    assert!(query_outbound_messages(&store, "agent-humans")
        .await
        .is_empty());

    mock.script_updates(vec!["human reply check"]);
    state
        .bus
        .send(
            &operator_behavior,
            SendRequest {
                to: SendTarget::dm_name("agent-humans"),
                summary: None,
                body: "human-to-agent".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid_hum).await;
    let sent_hum = wait_for_outbound_count(&store, "agent-humans", 1).await;
    assert_eq!(sent_hum.len(), 1);
    assert_eq!(sent_hum[0].to_name.as_deref(), Some("operator_case"));

    // 3) mode = all -> replies to agent DM + human DM, BUT NEVER to inbound auto_reply: true!
    let (sid_all, _aid_all) = launch_headless(&state, "agent-all", Some(AutoReplyMode::All)).await;
    mock.script_updates(vec!["ack peer"]);
    state
        .bus
        .send(
            &peer,
            SendRequest {
                to: SendTarget::dm_name("agent-all"),
                summary: None,
                body: "normal peer request".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid_all).await;
    assert_eq!(
        wait_for_outbound_count(&store, "agent-all", 1).await.len(),
        1
    );

    // Loop guard: inbound auto_reply: true under AutoReplyMode::All NEVER triggers another auto-reply!
    mock.script_updates(vec!["loop response that must not send"]);
    state
        .bus
        .send(
            &peer,
            SendRequest {
                to: SendTarget::dm_name("agent-all"),
                summary: None,
                body: "auto reply from peer".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: true,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid_all).await;
    assert_eq!(query_outbound_messages(&store, "agent-all").await.len(), 1);

    // Also verify provenance rendering emits auto_reply="true" on auto-reply batches.
    let rendered = render_batch(&NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId("m_ar".into()),
            from: "peer".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "ping".into(),
            truncated: false,
            auto_reply: true,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId("m_ar".into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId("m_ar".into())],
    });
    assert!(
        rendered.contains("auto_reply=\"true\""),
        "rendered: {rendered}"
    );
}

#[tokio::test]
async fn rate_cap_suppresses_excess_auto_replies() {
    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    let adapter_handle = mock.clone();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(adapter_handle.clone()) as Arc<dyn Adapter>),
    );
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let state = state.with_auto_reply_rate_limit(2, 60_000);
    let operator_case = register_human(&state, "owner").await;
    let (sid, _aid) = launch_headless(&state, "capped", None).await;
    let mut rx = state.ws.subscribe();

    for idx in 1..=4 {
        mock.script_updates(vec![&format!("reply #{idx}")]);
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name("capped"),
                    summary: None,
                    body: format!("msg {idx}"),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
    }

    let sent = query_outbound_messages(&store, "capped").await;
    assert_eq!(
        sent.len(),
        2,
        "only first 2 auto-replies allowed inside rate window"
    );
    assert_eq!(sent[0].body, "reply #1");
    assert_eq!(sent[1].body, "reply #2");
}

#[tokio::test]
async fn before_auto_reply_hook_allow_veto_rewrite_and_bridge() {
    // 1) Verify GatewayHookBridge + GatewayMessageHookPort passes BeforeAutoReply across the socket.
    let bridge = GatewayHookBridge::new(4);
    let (provider, mut incoming) = bridge.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "gen-ar".into(),
        events: vec!["before_send".into(), "before_auto_reply".into()],
        active_events: None,
        ..Default::default()
    });
    let port = GatewayMessageHookPort::new(
        Some(bridge.clone()),
        HookGatewayMode::Optional,
        Duration::from_secs(1),
    );
    let hook_req = HookBeforeAutoReplyRequest {
        evaluation_id: "ar_bridge_1".into(),
        agent_id: Some(nexus_contracts::AgentId("a_1".into())),
        session_id: SessionId("s_1".into()),
        origin: nexus_contracts::HookAutoReplyOrigin {
            name: "owner".into(),
            agent_id: None,
            kind: Some(Kind::Human),
            thread: None,
            thread_id: None,
        },
        scope: Scope::Dm,
        target: SendTarget::dm_name("owner"),
        draft_text: "draft".into(),
        triggering_message_ids: vec![MessageId("m_1".into())],
    };
    let port_call = tokio::spawn(async move { port.before_auto_reply(hook_req).await });
    let frame = incoming.recv().await.unwrap();
    match frame.request {
        HookEvaluationRequest::BeforeAutoReply(r) => {
            assert_eq!(r.draft_text, "draft");
            provider.complete(
                frame.correlation_id,
                Ok(HookEvaluationResponse::BeforeAutoReply(
                    HookBeforeAutoReplyResult {
                        evaluation_id: r.evaluation_id,
                        action: BeforeAutoReplyAction::Rewrite,
                        text: Some("rewritten via bridge".into()),
                        executed_by: Vec::new(),
                    },
                )),
            );
        }
        other => panic!("unexpected hook request: {other:?}"),
    }
    let res = port_call.await.unwrap().unwrap();
    assert_eq!(res.action, BeforeAutoReplyAction::Rewrite);
    assert_eq!(res.text.as_deref(), Some("rewritten via bridge"));

    // 2) Drive Allow, Veto, Rewrite, and Empty-Rewrite inside the real daemon AutoReplyEngine.
    for (label, action, rewrite, expected_body) in [
        (
            "allow",
            BeforeAutoReplyAction::Allow,
            None,
            Some("original draft"),
        ),
        ("veto", BeforeAutoReplyAction::Veto, None, None),
        (
            "rewrite",
            BeforeAutoReplyAction::Rewrite,
            Some("sanitized reply"),
            Some("sanitized reply"),
        ),
        (
            "rewrite_empty",
            BeforeAutoReplyAction::Rewrite,
            Some("   "),
            None,
        ),
    ] {
        let mock = MockAdapter::new();
        let mut registry = AdapterRegistry::new();
        let adapter_handle = mock.clone();
        registry.register(
            &hid("codex"),
            Arc::new(move |_| Arc::new(adapter_handle.clone()) as Arc<dyn Adapter>),
        );
        let hook = Arc::new(RecordingAutoReplyHook::with_action(action, rewrite));
        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let state = state.with_auto_reply_hook(hook.clone());
        let operator_case = register_human(&state, "owner").await;
        let agent_name = format!("hook-{label}");
        let (sid, _aid) = launch_headless(&state, &agent_name, None).await;
        let mut rx = state.ws.subscribe();

        mock.script_updates(vec!["original draft"]);
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name(agent_name.clone()),
                    summary: None,
                    body: format!("hello {label}"),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;

        let calls = hook.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "hook must be called for {label}");
        assert_eq!(calls[0].origin.name, "owner");
        assert_eq!(calls[0].scope, Scope::Dm);
        assert_eq!(calls[0].draft_text, "original draft");
        assert!(!calls[0].triggering_message_ids.is_empty());

        let sent = query_outbound_messages(&store, &agent_name).await;
        match expected_body {
            Some(body) => {
                assert_eq!(sent.len(), 1, "case {label}");
                assert_eq!(sent[0].body, body);
            }
            None => assert!(sent.is_empty(), "case {label} should suppress send"),
        }
    }
}

#[tokio::test]
async fn async_acp_tool_call_reset_and_remote_human_dm_gateway_routing() {
    // 1) Async live ACP adapter (`settles_bus_at_first_model_event == true`) resets pre-tool text
    //    on ToolCall and emits auto-reply only with post-tool prose once background relay completes.
    let async_adapter = LiveAsyncTestAdapter {
        events: vec![
            StreamEvent {
                kind: AgentUpdateKind::Thinking,
                data: json!({"text": "thinking..."}),
            },
            StreamEvent {
                kind: AgentUpdateKind::Text,
                data: json!({"text": "Pre-tool chatter that must be discarded."}),
            },
            StreamEvent {
                kind: AgentUpdateKind::ToolCall,
                data: json!({"id": "tc_1", "title": "Inspect"}),
            },
            StreamEvent {
                kind: AgentUpdateKind::Text,
                data: json!({"text": "Final answer after tool."}),
            },
        ],
    };
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(async_adapter.clone()) as Arc<dyn Adapter>),
    );

    // Start a tiny mock Gateway HTTP server to verify remote DM routing (`Owner@desk`).
    let captured_posts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let history_entries: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let posts_clone = captured_posts.clone();
    let hist_clone = history_entries.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let posts_inner = posts_clone.clone();
            let hist_inner = hist_clone.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: HttpRequest<hyper::body::Incoming>| {
                    let posts_inner = posts_inner.clone();
                    let hist_inner = hist_inner.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        if req.method() == hyper::Method::GET && path == "/api/v1/history" {
                            let entries = hist_inner.lock().unwrap().clone();
                            let body = serde_json::to_vec(&entries).unwrap();
                            return Ok::<_, hyper::Error>(
                                HttpResponse::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            );
                        }
                        if req.method() == hyper::Method::POST && path == "/api/v1/messages" {
                            let raw = req.into_body().collect().await.unwrap().to_bytes();
                            let json_val: Value = serde_json::from_slice(&raw).unwrap();
                            posts_inner.lock().unwrap().push(json_val);
                            return Ok(HttpResponse::builder()
                                .status(StatusCode::CREATED)
                                .body(Full::new(Bytes::from_static(
                                    br#"{"messageId":"m_remote_1"}"#,
                                )))
                                .unwrap());
                        }
                        Ok(HttpResponse::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap())
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&json!({
            "url": format!("http://127.0.0.1:{}", addr.port()),
            "localBusToken": "tok-test"
        }))
        .unwrap(),
    )
    .unwrap();

    let (sid, _aid) = launch_headless(&state, "remote-worker", None).await;
    let now_ms = nexus_common::now();
    let msg = Message {
        id: MessageId("m_in_remote".into()),
        project: nexus_contracts::ProjectId("default".into()),
        from: "Owner@desk".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "check my PR".into(),
        summary: None,
        provenance: nexus_contracts::Provenance {
            from: "Owner@desk".into(),
            kind: Kind::Human,
            locality: Locality::Trusted,
            access: Some("peer".into()),
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: now_ms,
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store).insert(&msg).await.unwrap();
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId("m_in_remote".into()),
            from: "Owner@desk".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "check my PR".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId("m_in_remote".into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId("m_in_remote".into())],
    };

    state
        .agent
        .inject_turn_observed(
            &sid,
            &batch,
            sink_for_test(),
            WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "batch"}),
            },
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !captured_posts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("expected remote DM auto-reply POST to Gateway");

    let posted = captured_posts.lock().unwrap().clone();
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0]["to"]["verb"], "dm");
    assert_eq!(posted[0]["to"]["name"], "Owner@desk");
    assert!(posted[0]["to"].get("agentId").is_none());
    assert_eq!(posted[0]["body"], "Final answer after tool.");
    assert_eq!(posted[0]["autoReply"], true);

    // 2) If Gateway history reports the agent ALREADY replied to Owner@desk during the turn window,
    //    duplicate guard suppresses auto-reply.
    history_entries.lock().unwrap().push(json!({
        "from": "remote-worker",
        "when": nexus_common::now() + 20,
        "summary": null,
        "body": "explicit remote dm already sent"
    }));
    state
        .agent
        .inject_turn_observed(
            &sid,
            &batch,
            sink_for_test(),
            WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({"text": "batch"}),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        captured_posts.lock().unwrap().len(),
        1,
        "must not emit duplicate auto-reply when Gateway history shows reply in turn"
    );

    server.abort();
}

const FAKE_ACP_CANCEL_PY: &str = r#"
import json, os, sys, time

mode = os.environ.get("R1_ACP_MODE", "end_turn")
prose = os.environ.get("R1_ACP_PROSE", "partial prose")
signal_path = os.environ.get("R1_ACP_SIGNAL")
turn_count = 0

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": 1,
                "agentCapabilities": {"loadSession": True},
                "agentInfo": {"name": "r1-fake-acp", "version": "1.0"}
            }
        })
    elif method == "session/new":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"sessionId": "r1-session-1"}
        })
    elif method == "session/cancel":
        if signal_path:
            with open(signal_path + ".cancelled", "w", encoding="utf-8") as f:
                f.write("cancelled")
    elif method == "session/prompt":
        turn_count += 1
        sid = params.get("sessionId", "r1-session-1")
        turn_prose = f"{prose} turn {turn_count}" if mode == "hold_turns" else prose
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": turn_prose}
                }
            }
        })
        if signal_path:
            marker = (
                f"{signal_path}.turn{turn_count}.streamed"
                if mode == "hold_turns"
                else signal_path + ".streamed"
            )
            with open(marker, "w", encoding="utf-8") as f:
                f.write("streamed")
        if mode == "end_turn":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"}
            })
        elif mode == "native_cancel":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "cancelled"}
            })
        elif mode == "hold_for_cancel":
            # Keep turn open until session/cancel or stdin close.
            for _ in range(200):
                if signal_path and os.path.exists(signal_path + ".cancelled"):
                    break
                time.sleep(0.01)
        elif mode == "hold_turns":
            release_file = f"{signal_path}.turn{turn_count}.release"
            for _ in range(1000):
                if signal_path and os.path.exists(release_file):
                    break
                time.sleep(0.01)
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"stopReason": "end_turn"}
            })
"#;

struct RealEngineAcpAdapter {
    command: HarnessCommand,
    engine: Arc<AcpEngine>,
    settles_early: bool,
}

impl RealEngineAcpAdapter {
    fn new(command: HarnessCommand, settles_early: bool) -> Arc<Self> {
        Arc::new(Self {
            command,
            engine: Arc::new(AcpEngine::new()),
            settles_early,
        })
    }
}

#[async_trait]
impl Adapter for RealEngineAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .new_session(self.command.cwd.as_deref(), &Default::default())
            .await
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.engine.inject(prompt).await
    }

    async fn inject_with_accepted_event(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
    ) -> Result<(), AdapterInjectError> {
        self.engine
            .inject_with_accepted_event(prompt, accepted_event)
            .await
    }

    async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<BusTurnOutcome, AdapterInjectError> {
        self.engine
            .inject_with_owned_live_relay(prompt, accepted_event, on_turn_owned)
            .await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(self.engine.take_updates())
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.engine.cancel_active_turn().await
    }

    async fn kill(&self) {
        self.engine.kill().await;
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        self.settles_early
    }
}

fn fake_acp_cancel_command(
    dir: &std::path::Path,
    mode: &str,
    prose: &str,
    signal: Option<&std::path::Path>,
) -> HarnessCommand {
    let script = dir.join(format!("r1_acp_{mode}.py"));
    std::fs::write(&script, FAKE_ACP_CANCEL_PY).unwrap();
    let mut env = vec![
        ("R1_ACP_MODE".into(), mode.into()),
        ("R1_ACP_PROSE".into(), prose.into()),
    ];
    if let Some(sig) = signal {
        env.push(("R1_ACP_SIGNAL".into(), sig.to_string_lossy().to_string()));
    }
    HarnessCommand {
        program: "python3".into(),
        args: vec!["-u".into(), script.to_string_lossy().to_string()],
        env,
        cwd: Some(dir.to_string_lossy().to_string()),
    }
}

#[tokio::test]
async fn acp_cancellation_suppresses_partial_prose_auto_reply() {
    // 1) Clean positive on real AcpEngine (end_turn + settles_early=true).
    {
        let py_dir = tempfile::tempdir().unwrap();
        let cmd = fake_acp_cancel_command(py_dir.path(), "end_turn", "real engine clean answer", None);
        let adapter = RealEngineAcpAdapter::new(cmd, true);
        let mut registry = AdapterRegistry::new();
        let adapter_dyn: Arc<dyn Adapter> = adapter.clone();
        registry.register(&hid("codex"), Arc::new(move |_| adapter_dyn.clone()));
        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let operator_case = register_human(&state, "owner").await;
        let (sid, _aid) = launch_headless(&state, "r1-clean", None).await;
        let mut rx = state.ws.subscribe();

        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name("r1-clean"),
                    summary: None,
                    body: "answer cleanly".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
        let sent = wait_for_outbound_count(&store, "r1-clean", 1).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].body, "real engine clean answer");
        adapter.kill().await;
    }

    // 2) Native StopReason::Cancelled with partial prose sends ZERO auto-reply (both sync and
    //    early-settled background paths), while keeping delivery settlement Ok(()).
    for settles_early in [false, true] {
        let py_dir = tempfile::tempdir().unwrap();
        let cmd = fake_acp_cancel_command(
            py_dir.path(),
            "native_cancel",
            "partial prose native cancel",
            None,
        );
        let adapter = RealEngineAcpAdapter::new(cmd, settles_early);
        let mut registry = AdapterRegistry::new();
        let adapter_dyn: Arc<dyn Adapter> = adapter.clone();
        registry.register(&hid("codex"), Arc::new(move |_| adapter_dyn.clone()));
        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let operator_case = register_human(&state, "owner").await;
        let name = if settles_early {
            "r1-native-early"
        } else {
            "r1-native-sync"
        };
        let (sid, _aid) = launch_headless(&state, name, None).await;
        let mut rx = state.ws.subscribe();

        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name(name),
                    summary: None,
                    body: "trigger native cancel".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            query_outbound_messages(&store, name).await.is_empty(),
            "StopReason::Cancelled must suppress partial-prose auto-reply (settles_early={settles_early})"
        );
        adapter.kill().await;
    }

    // 3) Operator explicit Stop (interrupt_active_turn -> TurnEnd::Cancelled) after partial prose
    //    sends ZERO auto-reply on both sync and early-settled background paths.
    for settles_early in [false, true] {
        let py_dir = tempfile::tempdir().unwrap();
        let sig_prefix = py_dir.path().join("op_cancel");
        let cmd = fake_acp_cancel_command(
            py_dir.path(),
            "hold_for_cancel",
            "partial prose before stop",
            Some(&sig_prefix),
        );
        let adapter = RealEngineAcpAdapter::new(cmd, settles_early);
        let mut registry = AdapterRegistry::new();
        let adapter_dyn: Arc<dyn Adapter> = adapter.clone();
        registry.register(&hid("codex"), Arc::new(move |_| adapter_dyn.clone()));
        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let operator_case = register_human(&state, "owner").await;
        let name = if settles_early {
            "r1-stop-early"
        } else {
            "r1-stop-sync"
        };
        let (sid, _aid) = launch_headless(&state, name, None).await;
        let mut rx = state.ws.subscribe();

        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name(name),
                    summary: None,
                    body: "trigger operator stop".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();

        let streamed_marker = format!("{}.streamed", sig_prefix.display());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !std::path::Path::new(&streamed_marker).exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for partial prose stream");
        // Ensure the partial chunk reached relay_turn before cancelling.
        tokio::time::sleep(Duration::from_millis(40)).await;

        state.agent.interrupt_active_turn(&sid).await.unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            query_outbound_messages(&store, name).await.is_empty(),
            "TurnEnd::Cancelled must suppress partial-prose auto-reply (settles_early={settles_early})"
        );
        adapter.kill().await;
    }
}

#[derive(Clone)]
struct GatedLiveAdapter {
    prose: String,
    streamed: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Semaphore>,
}

#[async_trait]
impl Adapter for GatedLiveAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        true
    }

    async fn inject_with_owned_live_relay(
        &self,
        _prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<BusTurnOutcome, AdapterInjectError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        on_turn_owned(Some(rx));
        if let Some(ev) = accepted_event {
            let _ = tx.send(ev);
        }
        let _ = tx.send(StreamEvent::text(self.prose.clone()));
        self.streamed.notify_waiters();
        self.release
            .acquire()
            .await
            .expect("release semaphore")
            .forget();
        drop(tx);
        Ok(BusTurnOutcome::Completed)
    }
}

struct HeldAutoReplyHook {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Semaphore>,
    seen_thread_ids: Mutex<Vec<Option<String>>>,
}

#[async_trait]
impl AutoReplyHookPort for HeldAutoReplyHook {
    async fn before_auto_reply(
        &self,
        request: HookBeforeAutoReplyRequest,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        self.seen_thread_ids
            .lock()
            .unwrap()
            .push(request.origin.thread_id.as_ref().map(|t| t.0.clone()));
        self.entered.notify_waiters();
        self.release
            .acquire()
            .await
            .expect("hook release semaphore")
            .forget();
        Ok(HookBeforeAutoReplyResult {
            evaluation_id: request.evaluation_id,
            action: BeforeAutoReplyAction::Allow,
            text: None,
            executed_by: Vec::new(),
        })
    }
}

#[tokio::test]
async fn thread_id_pinning_blocks_recreated_namesake_delivery() {
    // 1) Standalone Core: held turn while thread is deleted & recreated under same name -> ZERO
    //    auto-reply into recreated thread; unchanged thread succeeds.
    {
        let streamed = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let gated = GatedLiveAdapter {
            prose: "pinned thread reply".into(),
            streamed: streamed.clone(),
            release: release.clone(),
        };
        let mut registry = AdapterRegistry::new();
        registry.register(
            &hid("codex"),
            Arc::new(move |_| Arc::new(gated.clone()) as Arc<dyn Adapter>),
        );
        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let operator_case = register_human(&state, "owner").await;
        let (sid, _aid) = launch_headless(&state, "r2-core", None).await;
        let mut rx = state.ws.subscribe();

        state
            .bus
            .create_thread(
                &operator_case,
                CreateThreadRequest {
                    name: "design".into(),
                    members: vec!["r2-core".into()],
                },
            )
            .await
            .unwrap();
        let orig_thread = Threads::new(&store)
            .find_active_by_name("default", "design")
            .await
            .unwrap()
            .unwrap();

        let notified = streamed.notified();
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::Post {
                        thread: "design".into(),
                    },
                    summary: None,
                    body: "question in original thread".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        notified.await;

        // Delete original thread and recreate a namesake thread with a brand-new thread_id.
        state
            .bus
            .delete_thread(
                &operator_case,
                DeleteThreadRequest {
                    name: "design".into(),
                    expected_thread_id: Some(orig_thread.thread_id.0.clone()),
                },
            )
            .await
            .unwrap();
        state
            .bus
            .create_thread(
                &operator_case,
                CreateThreadRequest {
                    name: "design".into(),
                    members: vec!["r2-core".into()],
                },
            )
            .await
            .unwrap();
        let recreated_thread = Threads::new(&store)
            .find_active_by_name("default", "design")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(recreated_thread.thread_id, orig_thread.thread_id);

        // Release the turn and verify ZERO auto-reply reaches the recreated namesake thread.
        release.add_permits(1);
        wait_for_turn_end(&mut rx, &sid).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            query_outbound_messages(&store, "r2-core").await.is_empty(),
            "deleted+recreated namesake thread must receive ZERO auto-reply"
        );

        // Unchanged thread positive on the new thread succeeds.
        release.add_permits(1);
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::Post {
                        thread: "design".into(),
                    },
                    summary: None,
                    body: "question in current thread".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
        let sent = wait_for_outbound_count(&store, "r2-core", 1).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].thread_id.as_deref(),
            Some(recreated_thread.thread_id.0.as_str())
        );
    }

    // 2) Held before_auto_reply hook while thread is deleted & recreated (both Core and Gateway
    //    dispatch paths enforce pinned expectedThreadId).
    for with_gateway in [false, true] {
        let mock = MockAdapter::new();
        let mock_handle = mock.clone();
        let mut registry = AdapterRegistry::new();
        registry.register(
            &hid("codex"),
            Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
        );
        let hook_entered = Arc::new(tokio::sync::Notify::new());
        let hook_release = Arc::new(tokio::sync::Semaphore::new(0));
        let hook = Arc::new(HeldAutoReplyHook {
            entered: hook_entered.clone(),
            release: hook_release.clone(),
            seen_thread_ids: Mutex::new(Vec::new()),
        });
        let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        let state = state.with_auto_reply_hook(hook.clone());
        let operator_case = register_human(&state, "owner").await;
        let agent_name = if with_gateway {
            "r2-hook-gw"
        } else {
            "r2-hook-core"
        };
        let (sid, _aid) = launch_headless(&state, agent_name, None).await;
        let mut rx = state.ws.subscribe();

        state
            .bus
            .create_thread(
                &operator_case,
                CreateThreadRequest {
                    name: "ops".into(),
                    members: vec![agent_name.into()],
                },
            )
            .await
            .unwrap();
        let orig_thread = Threads::new(&store)
            .find_active_by_name("default", "ops")
            .await
            .unwrap()
            .unwrap();

        let captured_posts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let active_gw_thread: Arc<Mutex<String>> =
            Arc::new(Mutex::new(orig_thread.thread_id.0.clone()));
        let server = if with_gateway {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            std::fs::write(
                dir.path().join("gateway.json"),
                serde_json::to_string(&json!({
                    "url": format!("http://127.0.0.1:{}", addr.port()),
                    "localBusToken": "tok-r2"
                }))
                .unwrap(),
            )
            .unwrap();
            let posts_clone = captured_posts.clone();
            let active_clone = active_gw_thread.clone();
            Some(tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let posts_inner = posts_clone.clone();
                    let active_inner = active_clone.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: HttpRequest<hyper::body::Incoming>| {
                            let posts_inner = posts_inner.clone();
                            let active_inner = active_inner.clone();
                            async move {
                                if req.method() == hyper::Method::POST
                                    && req.uri().path() == "/api/v1/messages"
                                {
                                    let raw = req.into_body().collect().await.unwrap().to_bytes();
                                    let val: Value = serde_json::from_slice(&raw).unwrap();
                                    let expected = val
                                        .get("expectedThreadId")
                                        .and_then(Value::as_str)
                                        .map(str::to_string);
                                    let current = active_inner.lock().unwrap().clone();
                                    if expected.as_deref() != Some(current.as_str()) {
                                        return Ok::<_, hyper::Error>(
                                            HttpResponse::builder()
                                                .status(StatusCode::CONFLICT)
                                                .body(Full::new(Bytes::from_static(
                                                    br#"{"error":{"message":"thread_identity_mismatch"}}"#,
                                                )))
                                                .unwrap(),
                                        );
                                    }
                                    posts_inner.lock().unwrap().push(val);
                                    return Ok(HttpResponse::builder()
                                        .status(StatusCode::CREATED)
                                        .body(Full::new(Bytes::from_static(
                                            br#"{"messageId":"m_gw_thread_1"}"#,
                                        )))
                                        .unwrap());
                                }
                                Ok(HttpResponse::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            }))
        } else {
            None
        };

        mock.script_updates(vec!["hooked thread reply"]);
        let hook_wait = hook_entered.notified();
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::Post {
                        thread: "ops".into(),
                    },
                    summary: None,
                    body: "post before hook delete".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        hook_wait.await;

        // Delete & recreate namesake thread while hook is held.
        state
            .bus
            .delete_thread(
                &operator_case,
                DeleteThreadRequest {
                    name: "ops".into(),
                    expected_thread_id: Some(orig_thread.thread_id.0.clone()),
                },
            )
            .await
            .unwrap();
        state
            .bus
            .create_thread(
                &operator_case,
                CreateThreadRequest {
                    name: "ops".into(),
                    members: vec![agent_name.into()],
                },
            )
            .await
            .unwrap();
        let new_thread = Threads::new(&store)
            .find_active_by_name("default", "ops")
            .await
            .unwrap()
            .unwrap();
        *active_gw_thread.lock().unwrap() = new_thread.thread_id.0.clone();

        hook_release.add_permits(1);
        wait_for_turn_end(&mut rx, &sid).await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        assert_eq!(
            hook.seen_thread_ids.lock().unwrap().as_slice(),
            &[Some(orig_thread.thread_id.0.clone())]
        );
        if with_gateway {
            assert!(
                captured_posts.lock().unwrap().is_empty(),
                "Gateway must reject stale expectedThreadId on recreated namesake thread"
            );
            // Positive: unchanged thread through Gateway carries expectedThreadId and succeeds.
            mock.script_updates(vec!["unchanged gw thread reply"]);
            let hook_wait2 = hook_entered.notified();
            state
                .bus
                .send(
                    &operator_case,
                    SendRequest {
                        to: SendTarget::Post {
                            thread: "ops".into(),
                        },
                        summary: None,
                        body: "post on unchanged thread".into(),
                        mention: Vec::new(),
                        metadata: None,
                        idempotency_key: None,
                        auto_reply: false,
                    },
                )
                .await
                .unwrap();
            hook_wait2.await;
            hook_release.add_permits(1);
            wait_for_turn_end(&mut rx, &sid).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            let posts = captured_posts.lock().unwrap().clone();
            assert_eq!(posts.len(), 1);
            assert_eq!(posts[0]["to"]["verb"], "post");
            assert_eq!(posts[0]["to"]["thread"], "ops");
            assert_eq!(posts[0]["expectedThreadId"], new_thread.thread_id.0);
        } else {
            assert!(
                query_outbound_messages(&store, agent_name)
                    .await
                    .is_empty(),
                "Core dispatch must reject stale expected_thread_id when thread recreated during hook"
            );
        }
        if let Some(handle) = server {
            handle.abort();
        }
    }
}

#[tokio::test]
async fn policy_read_errors_fail_closed() {
    let mock = MockAdapter::new();
    let mut registry = AdapterRegistry::new();
    let mock_handle = mock.clone();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
    );
    let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let operator_case = register_human(&state, "owner").await;
    let (sid, aid) = launch_headless(&state, "r3-policy", Some(AutoReplyMode::Off)).await;
    let mut rx = state.ws.subscribe();

    // 1) Corrupt JSON in agent metadata_json must fail closed (never fall back to `humans`).
    store
        .identity_conn()
        .execute(
            "UPDATE agents SET metadata_json = '{corrupt-json' WHERE agent_id = ?1",
            params![aid.clone()],
        )
        .await
        .unwrap();
    mock.script_updates(vec!["must not send on corrupt json"]);
    state
        .bus
        .send(
            &operator_case,
            SendRequest {
                to: SendTarget::dm_name("r3-policy"),
                summary: None,
                body: "hello corrupt".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid).await;
    assert!(query_outbound_messages(&store, "r3-policy")
        .await
        .is_empty());

    // 2) Invalid auto_reply value in metadata_json must fail closed.
    store
        .identity_conn()
        .execute(
            "UPDATE agents SET metadata_json = '{\"auto_reply\": 123}' WHERE agent_id = ?1",
            params![aid.clone()],
        )
        .await
        .unwrap();
    mock.script_updates(vec!["must not send on invalid value"]);
    state
        .bus
        .send(
            &operator_case,
            SendRequest {
                to: SendTarget::dm_name("r3-policy"),
                summary: None,
                body: "hello invalid value".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid).await;
    assert!(query_outbound_messages(&store, "r3-policy")
        .await
        .is_empty());

    // 3) Legitimately absent optional auto_reply field (`{}`) defaults to `humans` and replies.
    store
        .identity_conn()
        .execute(
            "UPDATE agents SET metadata_json = '{}' WHERE agent_id = ?1",
            params![aid.clone()],
        )
        .await
        .unwrap();
    mock.script_updates(vec!["absent optional field allowed"]);
    state
        .bus
        .send(
            &operator_case,
            SendRequest {
                to: SendTarget::dm_name("r3-policy"),
                summary: None,
                body: "hello empty json".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid).await;
    let sent = wait_for_outbound_count(&store, "r3-policy", 1).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].body, "absent optional field allowed");

    // 4) Missing durable agent row for known session.agent_id must fail closed.
    let engine = AutoReplyEngine::new(
        store.clone(),
        state.bus.clone(),
        dir.path().to_path_buf(),
        None,
    );
    let inbound_msg = Message {
        id: MessageId("m_in_missing_agent".into()),
        project: nexus_contracts::ProjectId("default".into()),
        from: "owner".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "hello".into(),
        summary: None,
        provenance: nexus_contracts::Provenance {
            from: "owner".into(),
            kind: Kind::Human,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: nexus_common::now(),
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store).insert(&inbound_msg).await.unwrap();
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: inbound_msg.id.clone(),
            from: "owner".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "hello".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![inbound_msg.id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![inbound_msg.id.clone()],
    };
    store
        .identity_conn()
        .execute(
            "DELETE FROM agents WHERE agent_id = ?1",
            params![aid.clone()],
        )
        .await
        .unwrap();
    let now_ms = nexus_common::now();
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid.clone(),
            batch: batch.clone(),
            final_text: "must suppress when agent row missing".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms,
            completed_at_ms: now_ms,
        })
        .await;
    assert_eq!(query_outbound_messages(&store, "r3-policy").await.len(), 1);

    // 5) DB read error on `agents` table must fail closed.
    store
        .identity_conn()
        .execute("DROP TABLE agents", ())
        .await
        .unwrap();
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid,
            batch,
            final_text: "must suppress on agents query error".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms,
            completed_at_ms: now_ms,
        })
        .await;
    assert_eq!(query_outbound_messages(&store, "r3-policy").await.len(), 1);
}

#[tokio::test]
async fn duplicate_check_fail_closed_pagination_and_overlap() {
    let mock_codex_registry = || {
        let mock = MockAdapter::new();
        let mut registry = AdapterRegistry::new();
        registry.register(
            &hid("codex"),
            Arc::new(move |_| Arc::new(mock.clone()) as Arc<dyn Adapter>),
        );
        registry
    };
    // Part A: Core DB duplicate-check query error must fail closed (suppress auto-reply).
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("dup_err.db");
        let daemon = Arc::new(DaemonStore::open(db_path.to_str().unwrap()).await.unwrap());
        let store = Arc::new(daemon.compatibility_store());
        let state = AppState::wire_with_registry(
            store.clone(),
            &Config::default(),
            mock_codex_registry(),
        )
        .with_nexus_home(dir.path().to_string_lossy().as_ref());
        state.wait_for_runtime_identity_ready().await.unwrap();
        let _operator = register_human(&state, "owner").await;
        let (sid, _aid) = launch_headless(&state, "r3-core-db-err", None).await;
        let msg_id = MessageId("m_in_core_err".into());
        Messages::new(&store)
            .insert(&Message {
                id: msg_id.clone(),
                project: nexus_contracts::ProjectId("default".into()),
                from: "owner".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "hello".into(),
                summary: None,
                provenance: nexus_contracts::Provenance {
                    from: "owner".into(),
                    kind: Kind::Human,
                    locality: Locality::Local,
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: nexus_common::now(),
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        // Replace `messages` with a schema missing `to_agent_id` so `load_inbound_message`
        // succeeds while `already_replied_in_turn` fails with a DB query error.
        store
            .conn
            .execute_batch(
                "PRAGMA foreign_keys = OFF;
                 PRAGMA legacy_alter_table = ON;
                 DROP TABLE IF EXISTS in_flight;
                 DROP TABLE IF EXISTS messages_fts;
                 CREATE TABLE messages_min AS SELECT message_id, from_name, from_agent_id, kind, thread_id, metadata_json FROM messages;
                 DROP TABLE messages;
                 ALTER TABLE messages_min RENAME TO messages;",
            )
            .await
            .unwrap();

        let engine = AutoReplyEngine::new(
            store.clone(),
            state.bus.clone(),
            dir.path().to_path_buf(),
            None,
        );
        let now_ms = nexus_common::now();
        engine
            .on_bus_turn_completed(CompletedBusTurn {
                turn_token: BusTurnToken::next(),
                session_id: sid,
                batch: NexusBatch {
                    counts: BatchCounts {
                        dms: 1,
                        thread: 0,
                        total: 1,
                    },
                    dms: vec![BatchMessage {
                        id: msg_id.clone(),
                        from: "owner".into(),
                        kind: Kind::Human,
                        scope: Scope::Dm,
                        thread: None,
                        topic: None,
                        body: "hello".into(),
                        truncated: false,
                        auto_reply: false,
                        via: None,
                        node: None,
                        relay: None,
                    }],
                    threads: vec![],
                    dm_message_ids: vec![msg_id.clone()],
                    thread_message_ids: vec![],
                    message_ids: vec![msg_id],
                },
                final_text: "must suppress when Core duplicate query errors".into(),
                outcome: BusTurnOutcome::Completed,
                started_at_ms: now_ms - 10,
                completed_at_ms: now_ms,
            })
            .await;

        let mut rows = store
            .conn
            .query(
                "SELECT COUNT(*) FROM messages WHERE from_name = 'r3-core-db-err'",
                (),
            )
            .await
            .unwrap();
        let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
        assert_eq!(count, 0, "Core duplicate-check DB error must fail closed");
    }

    // Part B: Remote DM Gateway GET error, >20 rows, >200 pagination, and overlap controls.
    let history_mode: Arc<Mutex<&'static str>> = Arc::new(Mutex::new("ok"));
    let history_entries: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_posts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mode_clone = history_mode.clone();
    let hist_clone = history_entries.clone();
    let posts_clone = captured_posts.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let mode_inner = mode_clone.clone();
            let hist_inner = hist_clone.clone();
            let posts_inner = posts_clone.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: HttpRequest<hyper::body::Incoming>| {
                    let mode_inner = mode_inner.clone();
                    let hist_inner = hist_inner.clone();
                    let posts_inner = posts_inner.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        if req.method() == hyper::Method::GET && path == "/api/v1/history" {
                            if *mode_inner.lock().unwrap() == "error_500" {
                                return Ok::<_, hyper::Error>(
                                    HttpResponse::builder()
                                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                                        .body(Full::new(Bytes::from_static(
                                            br#"{"error":{"message":"db unavailable"}}"#,
                                        )))
                                        .unwrap(),
                                );
                            }
                            let query = req.uri().query().unwrap_or("");
                            let mut limit = 200usize;
                            let mut before: Option<i64> = None;
                            let mut before_id: Option<String> = None;
                            for pair in query.split('&').filter(|s| !s.is_empty()) {
                                if let Some((k, v)) = pair.split_once('=') {
                                    match k {
                                        "limit" => {
                                            limit = v.parse().unwrap_or(200);
                                        }
                                        "before" => {
                                            before = v.parse().ok();
                                        }
                                        "beforeId" => {
                                            before_id = Some(v.to_string());
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            let mut rows = hist_inner.lock().unwrap().clone();
                            rows.sort_by(|a, b| {
                                let wa = a["when"].as_i64().unwrap_or(0);
                                let wb = b["when"].as_i64().unwrap_or(0);
                                let ia = a["messageId"].as_str().unwrap_or("");
                                let ib = b["messageId"].as_str().unwrap_or("");
                                wb.cmp(&wa).then_with(|| ib.cmp(ia))
                            });
                            if let Some(b_when) = before {
                                rows.retain(|r| {
                                    let w = r["when"].as_i64().unwrap_or(0);
                                    let id = r["messageId"].as_str().unwrap_or("");
                                    w < b_when
                                        || (w == b_when
                                            && before_id.as_deref().is_some_and(|bid| id < bid))
                                });
                            }
                            rows.truncate(limit);
                            rows.reverse();
                            let body = serde_json::to_vec(&rows).unwrap();
                            return Ok(HttpResponse::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from(body)))
                                .unwrap());
                        }
                        if req.method() == hyper::Method::POST && path == "/api/v1/messages" {
                            let raw = req.into_body().collect().await.unwrap().to_bytes();
                            let val: Value = serde_json::from_slice(&raw).unwrap();
                            posts_inner.lock().unwrap().push(val);
                            return Ok(HttpResponse::builder()
                                .status(StatusCode::CREATED)
                                .body(Full::new(Bytes::from_static(
                                    br#"{"messageId":"m_remote_post"}"#,
                                )))
                                .unwrap());
                        }
                        Ok(HttpResponse::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap())
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let (dir, _daemon, store, state) = setup_daemon_with_registry(mock_codex_registry()).await;
    std::fs::write(
        dir.path().join("gateway.json"),
        serde_json::to_string(&json!({
            "url": format!("http://127.0.0.1:{}", addr.port()),
            "localBusToken": "tok-r3"
        }))
        .unwrap(),
    )
    .unwrap();
    let (sid, _aid) = launch_headless(&state, "r3-remote", None).await;
    let in_id = MessageId("m_in_r3_remote".into());
    Messages::new(&store)
        .insert(&Message {
            id: in_id.clone(),
            project: nexus_contracts::ProjectId("default".into()),
            from: "Owner@desk".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "remote question".into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "Owner@desk".into(),
                kind: Kind::Human,
                locality: Locality::Trusted,
                access: Some("peer".into()),
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: in_id.clone(),
            from: "Owner@desk".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "remote question".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![in_id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![in_id],
    };
    let engine = AutoReplyEngine::new(
        store.clone(),
        state.bus.clone(),
        dir.path().to_path_buf(),
        None,
    );

    let t_start = 10_000_000;
    let t_end = 10_005_000;

    // 1) Transient failed GET /api/v1/history (HTTP 500) -> fails closed, ZERO POSTs!
    *history_mode.lock().unwrap() = "error_500";
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid.clone(),
            batch: batch.clone(),
            final_text: "must suppress on 500".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t_start,
            completed_at_ms: t_end,
        })
        .await;
    assert!(captured_posts.lock().unwrap().is_empty());

    // 2) >20 rows (25 rows): explicit reply at oldest slot (index 0) buried under 24 newer rows ->
    //    must be found and suppress auto-reply!
    *history_mode.lock().unwrap() = "ok";
    {
        let mut hist = history_entries.lock().unwrap();
        hist.clear();
        hist.push(json!({
            "messageId": "m_hist_000",
            "from": "r3-remote",
            "when": t_start + 10,
            "body": "explicit reply"
        }));
        for idx in 1..=24 {
            hist.push(json!({
                "messageId": format!("m_hist_{idx:03}"),
                "from": "Owner@desk",
                "when": t_start + 100 + idx,
                "body": format!("noise {idx}")
            }));
        }
    }
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid.clone(),
            batch: batch.clone(),
            final_text: "must suppress >20".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t_start,
            completed_at_ms: t_end,
        })
        .await;
    assert!(captured_posts.lock().unwrap().is_empty());

    // 3) >200 rows (215 rows at same ms, paginated via before + beforeId): explicit reply on page 2
    //    must be found and suppress auto-reply!
    {
        let mut hist = history_entries.lock().unwrap();
        hist.clear();
        hist.push(json!({
            "messageId": "m_page2_0000",
            "from": "r3-remote",
            "when": t_start + 50,
            "body": "explicit reply on page 2"
        }));
        for idx in 1..=214 {
            hist.push(json!({
                "messageId": format!("m_page_{idx:04}"),
                "from": "Owner@desk",
                "when": t_start + 50,
                "body": format!("same-ms traffic {idx}")
            }));
        }
    }
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid.clone(),
            batch: batch.clone(),
            final_text: "must suppress >200 paginated".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t_start,
            completed_at_ms: t_end,
        })
        .await;
    assert!(captured_posts.lock().unwrap().is_empty());

    // 4) Overlap control:
    //    - outbound explicit message AFTER `completed_at_ms` (`t_end + 500`, another turn!)
    //    - delayed `autoReply: true` message inside `[t_start, t_end]` (earlier turn!)
    //    NEITHER may masquerade as this turn's explicit reply -> auto-reply MUST send!
    {
        let mut hist = history_entries.lock().unwrap();
        hist.clear();
        hist.push(json!({
            "messageId": "m_delayed_ar",
            "from": "r3-remote",
            "when": t_start + 100,
            "autoReply": true,
            "body": "delayed auto reply from earlier turn"
        }));
        hist.push(json!({
            "messageId": "m_next_turn",
            "from": "r3-remote",
            "when": t_end + 500,
            "body": "explicit send from later turn"
        }));
    }
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid,
            batch,
            final_text: "valid turn auto reply".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t_start,
            completed_at_ms: t_end,
        })
        .await;
    let posts = captured_posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["body"], "valid turn auto reply");

    server.abort();
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_peer_command_and_process(
    store: &Store,
    state: &AppState,
    command_id: &str,
    caller_name: &str,
    peer_id: &str,
    kind: Kind,
    idempotency_key: &str,
    req: SendRequest,
) {
    CommandIntents::new(store)
        .insert_pending(NewCommandIntent {
            command_id: command_id.into(),
            kind: nexus_store::command_kinds::message_post::SEND.into(),
            project: "default".into(),
            caller_name: caller_name.into(),
            caller_session_id: Some(peer_id.into()),
            caller_agent_id: None,
            caller_runtime_id: Some(peer_id.into()),
            caller_client_key: None,
            caller_principal_id: Some(peer_id.into()),
            caller_kind: Some(entity_kind::dotted(Locality::Trusted, kind)),
            caller_tier: Some("agent".into()),
            idempotency_key: Some(idempotency_key.into()),
            request_json: serde_json::to_string(&req).unwrap(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    assert!(Box::pin(command_worker::process_next(state)).await.unwrap());
}

fn run_on_16mib_stack<F>(name: &str, make_future: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime")
                .block_on(Box::pin(make_future()));
        })
        .expect("spawn test thread")
        .join()
        .expect("test thread panicked");
}

#[test]
fn real_peer_human_ingress_worker_to_bus_to_drain() {
    run_on_16mib_stack(
        "t954_r4_real_peer_human_ingress_worker_to_bus_to_drain",
        || async {
            let captured_gw_posts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
            let posts_clone = captured_gw_posts.clone();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let gw_server = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let posts_inner = posts_clone.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req: HttpRequest<hyper::body::Incoming>| {
                            let posts_inner = posts_inner.clone();
                            async move {
                                let path = req.uri().path().to_string();
                                if req.method() == hyper::Method::GET && path == "/api/v1/history" {
                                    return Ok::<_, hyper::Error>(
                                        HttpResponse::builder()
                                            .status(StatusCode::OK)
                                            .body(Full::new(Bytes::from_static(b"[]")))
                                            .unwrap(),
                                    );
                                }
                                if req.method() == hyper::Method::POST && path == "/api/v1/messages"
                                {
                                    let raw = req.into_body().collect().await.unwrap().to_bytes();
                                    let val: Value = serde_json::from_slice(&raw).unwrap();
                                    posts_inner.lock().unwrap().push(val);
                                    return Ok(HttpResponse::builder()
                                        .status(StatusCode::CREATED)
                                        .body(Full::new(Bytes::from_static(
                                            br#"{"messageId":"m_gw_r4"}"#,
                                        )))
                                        .unwrap());
                                }
                                Ok(HttpResponse::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            });

            let mock = MockAdapter::new();
            let mock_handle = mock.clone();
            let mut registry = AdapterRegistry::new();
            registry.register(
                &hid("codex"),
                Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
            );
            let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
            std::fs::write(
                dir.path().join("gateway.json"),
                serde_json::to_string(&json!({
                    "url": format!("http://127.0.0.1:{}", addr.port()),
                    "localBusToken": "tok-r4"
                }))
                .unwrap(),
            )
            .unwrap();

            let (sid_humans, _aid_humans) =
                launch_headless(&state, "r4-humans", Some(AutoReplyMode::Humans)).await;
            let (sid_all, _aid_all) =
                launch_headless(&state, "r4-all", Some(AutoReplyMode::All)).await;
            let operator_case = register_human(&state, "owner").await;
            state
                .bus
                .create_thread(
                    &operator_case,
                    CreateThreadRequest {
                        name: "shared-ops".into(),
                        members: vec!["r4-humans".into()],
                    },
                )
                .await
                .unwrap();

            // Register a passive non-looped agent to verify InboxDrainer::drain_once directly
            // without racing a background EventLoop.
            let probe_reg = state
                .identity
                .register(RegisterRequest {
                    agent_id: None,
                    name: Some("r4-probe".into()),
                    harness: hid("other"),
                    harness_session_id: "hs-r4-probe".into(),
                    project: "default".into(),
                    client_key: "ck-r4-probe".into(),
                    runtime_credential: None,
                    tier: Tier::Agent,
                    kind: Some(Kind::Agent),
                    locality: Locality::Local,
                    access: None,
                    role: None,
                    cwd: None,
                })
                .await
                .unwrap();
            let sid_probe = probe_reg.session_id;

            let peer_meta = || {
                json!({
                    "peer": {
                        "originNode": "desk",
                        "fromName": "Owner",
                        "fromQualified": "Owner@desk"
                    }
                })
                .as_object()
                .cloned()
            };

            // Note: NO session row exists for `peer:desk:owner` or `peer:desk:bot`!
            // Direct InboxDrainer check: command_worker -> Bus -> Drain preserves Kind::Human and
            // Kind::Agent without trusting caller-controlled metadata.
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_probe_human",
                "Owner@desk",
                "peer:desk:owner",
                Kind::Human,
                "peer:dm:desk:probe-1",
                SendRequest {
                    to: SendTarget::dm_name("r4-probe"),
                    summary: None,
                    body: "probe human dm".into(),
                    mention: Vec::new(),
                    metadata: peer_meta(),
                    idempotency_key: Some("peer:dm:desk:probe-1".into()),
                    auto_reply: false,
                },
            )
            .await;
            let probe_human_batch =
                InboxDrainer::drain_once(&Inbox::new(&store), &sid_probe, "default", 10, 4000)
                    .await
                    .unwrap();
            assert_eq!(probe_human_batch.dms.len(), 1);
            assert_eq!(probe_human_batch.dms[0].kind, Kind::Human);
            assert_eq!(probe_human_batch.dms[0].from, "Owner@desk");
            Inbox::new(&store).mark_notified(&sid_probe).await.unwrap();
            Inbox::new(&store)
                .mark_batch_injecting(&probe_human_batch.message_ids, &sid_probe)
                .await
                .unwrap();
            for msg_id in &probe_human_batch.message_ids {
                Inbox::new(&store)
                    .mark_delivered(msg_id, &sid_probe)
                    .await
                    .unwrap();
            }

            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_probe_agent",
                "bot@desk",
                "peer:desk:bot",
                Kind::Agent,
                "peer:dm:desk:probe-2",
                SendRequest {
                    to: SendTarget::dm_name("r4-probe"),
                    summary: None,
                    body: "probe agent dm".into(),
                    mention: Vec::new(),
                    metadata: peer_meta(),
                    idempotency_key: Some("peer:dm:desk:probe-2".into()),
                    auto_reply: false,
                },
            )
            .await;
            let probe_agent_batch =
                InboxDrainer::drain_once(&Inbox::new(&store), &sid_probe, "default", 10, 4000)
                    .await
                    .unwrap();
            assert_eq!(probe_agent_batch.dms.len(), 1);
            assert_eq!(probe_agent_batch.dms[0].kind, Kind::Agent);

            let mut rx = state.ws.subscribe();

            // 1) Real Gateway-shaped peer HUMAN DM -> worker -> Bus -> EventLoop(drain) ->
            //    AutoReplyEngine -> Gateway POST /api/v1/messages to `Owner@desk`.
            mock.script_updates(vec!["reply to peer human dm"]);
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_human_dm",
                "Owner@desk",
                "peer:desk:owner",
                Kind::Human,
                "peer:dm:desk:1",
                SendRequest {
                    to: SendTarget::dm_name("r4-humans"),
                    summary: None,
                    body: "peer human dm".into(),
                    mention: Vec::new(),
                    metadata: peer_meta(),
                    idempotency_key: Some("peer:dm:desk:1".into()),
                    auto_reply: false,
                },
            )
            .await;
            wait_for_turn_end(&mut rx, &sid_humans).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while captured_gw_posts.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("peer human DM should trigger Gateway auto-reply");
            {
                let posts = captured_gw_posts.lock().unwrap();
                assert_eq!(posts.len(), 1);
                assert_eq!(posts[0]["to"]["verb"], "dm");
                assert_eq!(posts[0]["to"]["name"], "Owner@desk");
                assert_eq!(posts[0]["body"], "reply to peer human dm");
                assert_eq!(posts[0]["autoReply"], true);
            }

            // 2) Real peer HUMAN thread post -> worker -> Bus -> EventLoop(drain) -> AutoReplyEngine.
            mock.script_updates(vec!["reply to peer human thread"]);
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_human_thread",
                "Owner@desk",
                "peer:desk:owner",
                Kind::Human,
                "peer:thread:desk:1",
                SendRequest {
                    to: SendTarget::Post {
                        thread: "shared-ops".into(),
                    },
                    summary: None,
                    body: "peer human in thread".into(),
                    mention: Vec::new(),
                    metadata: peer_meta(),
                    idempotency_key: Some("peer:thread:desk:1".into()),
                    auto_reply: false,
                },
            )
            .await;
            wait_for_turn_end(&mut rx, &sid_humans).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while captured_gw_posts.lock().unwrap().len() < 2 {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("peer human thread post should trigger Gateway auto-reply");
            {
                let posts = captured_gw_posts.lock().unwrap();
                assert_eq!(posts.len(), 2);
                assert_eq!(posts[1]["to"]["verb"], "post");
                assert_eq!(posts[1]["to"]["thread"], "shared-ops");
                assert_eq!(posts[1]["body"], "reply to peer human thread");
                assert_eq!(posts[1]["autoReply"], true);
            }

            // 3) Real peer AGENT DM (even with human-looking peer metadata) -> SUPPRESSED under
            //    `humans` mode!
            mock.script_updates(vec!["must suppress peer agent under humans"]);
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_agent_dm",
                "bot@desk",
                "peer:desk:bot",
                Kind::Agent,
                "peer:dm:desk:2",
                SendRequest {
                    to: SendTarget::dm_name("r4-humans"),
                    summary: None,
                    body: "peer agent dm".into(),
                    mention: Vec::new(),
                    metadata: peer_meta(),
                    idempotency_key: Some("peer:dm:desk:2".into()),
                    auto_reply: false,
                },
            )
            .await;
            wait_for_turn_end(&mut rx, &sid_humans).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert_eq!(captured_gw_posts.lock().unwrap().len(), 2);
            assert!(query_outbound_messages(&store, "r4-humans").await.is_empty());

            // 4) Under `all` mode, peer agent triggers auto-reply, EXCEPT when marked
            //    `auto_reply: true`.
            mock.script_updates(vec!["reply under all mode"]);
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_agent_all",
                "bot@desk",
                "peer:desk:bot",
                Kind::Agent,
                "peer:dm:desk:3",
                SendRequest {
                    to: SendTarget::dm_name("r4-all"),
                    summary: None,
                    body: "peer agent under all".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: Some("peer:dm:desk:3".into()),
                    auto_reply: false,
                },
            )
            .await;
            wait_for_turn_end(&mut rx, &sid_all).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while captured_gw_posts.lock().unwrap().len() < 3 {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("peer agent DM under all mode should trigger Gateway auto-reply");
            assert_eq!(captured_gw_posts.lock().unwrap()[2]["to"]["name"], "bot@desk");
            assert_eq!(
                captured_gw_posts.lock().unwrap()[2]["body"],
                "reply under all mode"
            );

            // Loop marker control (`auto_reply: true` via peer command_intent) is suppressed under
            // `all`.
            mock.script_updates(vec!["must not echo loop"]);
            enqueue_peer_command_and_process(
                &store,
                &state,
                "cmd_r4_loop_guard",
                "Owner@desk",
                "peer:desk:owner",
                Kind::Human,
                "peer:dm:desk:4",
                SendRequest {
                    to: SendTarget::dm_name("r4-all"),
                    summary: None,
                    body: "already auto reply".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: Some("peer:dm:desk:4".into()),
                    auto_reply: true,
                },
            )
            .await;
            wait_for_turn_end(&mut rx, &sid_all).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert_eq!(captured_gw_posts.lock().unwrap().len(), 3);
            assert!(query_outbound_messages(&store, "r4-all").await.is_empty());

            gw_server.abort();
        },
    );
}

#[tokio::test]
async fn before_auto_reply_required_and_attempted_fail_closed() {
    let sample_req = |id: &str| HookBeforeAutoReplyRequest {
        evaluation_id: id.into(),
        agent_id: Some(nexus_contracts::AgentId("a_1".into())),
        session_id: SessionId("s_1".into()),
        origin: nexus_contracts::HookAutoReplyOrigin {
            name: "owner".into(),
            agent_id: None,
            kind: Some(Kind::Human),
            thread: None,
            thread_id: None,
        },
        scope: Scope::Dm,
        target: SendTarget::dm_name("owner"),
        draft_text: "draft".into(),
        triggering_message_ids: vec![MessageId("m_1".into())],
    };

    // 1) Missing bridge: Optional allows, Required fails closed.
    let opt_none =
        GatewayMessageHookPort::new(None, HookGatewayMode::Optional, Duration::from_millis(25));
    assert_eq!(
        opt_none
            .before_auto_reply(sample_req("ar_none_opt"))
            .await
            .unwrap()
            .action,
        BeforeAutoReplyAction::Allow
    );
    let req_none =
        GatewayMessageHookPort::new(None, HookGatewayMode::Required, Duration::from_millis(25));
    assert_eq!(
        req_none
            .before_auto_reply(sample_req("ar_none_req"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );

    // 2) Unavailable (no connected provider): Optional allows, Required fails closed.
    let bridge = GatewayHookBridge::new(1);
    let opt_port = GatewayMessageHookPort::new(
        Some(bridge.clone()),
        HookGatewayMode::Optional,
        Duration::from_millis(30),
    );
    let req_port = GatewayMessageHookPort::new(
        Some(bridge.clone()),
        HookGatewayMode::Required,
        Duration::from_millis(30),
    );
    assert_eq!(
        opt_port
            .before_auto_reply(sample_req("ar_unavail_opt"))
            .await
            .unwrap()
            .action,
        BeforeAutoReplyAction::Allow
    );
    assert_eq!(
        req_port
            .before_auto_reply(sample_req("ar_unavail_req"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );

    // 3) UnsupportedEvent (provider supports before_send only): Optional allows, Required fails
    //    closed!
    let (_prov_unsup, _rx_unsup) = bridge.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "gen-unsup".into(),
        events: vec!["before_send".into()],
        active_events: None,
        ..Default::default()
    });
    assert_eq!(
        opt_port
            .before_auto_reply(sample_req("ar_unsup_opt"))
            .await
            .unwrap()
            .action,
        BeforeAutoReplyAction::Allow
    );
    assert_eq!(
        req_port
            .before_auto_reply(sample_req("ar_unsup_req"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );

    // 4) Attempted evaluation that fails to complete (TimedOut, Disconnected, Backpressure) MUST
    //    fail closed in BOTH Required and Optional modes, while before_send keeps its Optional
    //    bypass rule.
    let (prov_ar, mut rx_ar) = bridge.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "gen-ar".into(),
        events: vec!["before_send".into(), "before_auto_reply".into()],
        active_events: None,
        ..Default::default()
    });
    // 4a) TimedOut
    assert_eq!(
        req_port
            .before_auto_reply(sample_req("ar_timeout_req"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );
    let _timed_frame_1 = rx_ar.recv().await.unwrap();
    assert_eq!(
        opt_port
            .before_auto_reply(sample_req("ar_timeout_opt"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );
    let _timed_frame_2 = rx_ar.recv().await.unwrap();
    // Verify before_send Optional bypass was not broadened.
    let before_send_res = opt_port
        .before_send(HookBeforeSendRequest {
            evaluation_id: "bs_timeout_opt".into(),
            message: HookMessage {
                sender: HookSender {
                    agent_id: None,
                    name: "a".into(),
                },
                target: SendTarget::dm_name("owner"),
                body: "hello".into(),
                summary: None,
                mention: Vec::new(),
                metadata: Default::default(),
                answers: Vec::new(),
            },
        })
        .await
        .unwrap();
    assert_eq!(before_send_res.action, HookAction::Continue);
    let _timed_bs = rx_ar.recv().await.unwrap();

    // 4b) Backpressure (queue capacity = 1)
    let fill_task = tokio::spawn({
        let opt_port = GatewayMessageHookPort::new(
            Some(bridge.clone()),
            HookGatewayMode::Optional,
            Duration::from_millis(80),
        );
        let req = sample_req("ar_fill_cap");
        async move { opt_port.before_auto_reply(req).await }
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while bridge.pending_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        req_port
            .before_auto_reply(sample_req("ar_bp_req"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );
    assert_eq!(
        opt_port
            .before_auto_reply(sample_req("ar_bp_opt"))
            .await
            .unwrap_err()
            .code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );
    let _ = fill_task.await.unwrap();
    while rx_ar.try_recv().is_ok() {}

    // 4c) Disconnected mid-evaluation
    let req_disc = tokio::spawn({
        let req_port = GatewayMessageHookPort::new(
            Some(bridge.clone()),
            HookGatewayMode::Required,
            Duration::from_secs(2),
        );
        let r = sample_req("ar_disc_req");
        async move { req_port.before_auto_reply(r).await }
    });
    let _disc_frame = rx_ar.recv().await.unwrap();
    drop(prov_ar);
    assert_eq!(
        req_disc.await.unwrap().unwrap_err().code,
        codes::HOOK_GATEWAY_UNAVAILABLE
    );

    // 5) Real AutoReplyEngine integration: Required mode with unsupported event suppresses send,
    //    and Required mode with connected before_auto_reply provider supports Allow/Veto/Rewrite.
    let mock = MockAdapter::new();
    let mock_handle = mock.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
    );
    let bridge2 = GatewayHookBridge::new(4);
    let (_p_unsup2, _r_unsup2) = bridge2.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "gen-only-bs".into(),
        events: vec!["before_send".into()],
        active_events: None,
        ..Default::default()
    });
    let hook_port = Arc::new(GatewayMessageHookPort::new(
        Some(bridge2.clone()),
        HookGatewayMode::Required,
        Duration::from_secs(1),
    ));
    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let state = state.with_auto_reply_hook(hook_port);
    let operator_case = register_human(&state, "owner").await;
    let (sid, _aid) = launch_headless(&state, "r5-agent", None).await;
    let mut rx = state.ws.subscribe();

    mock.script_updates(vec!["suppressed because before_auto_reply unsupported"]);
    state
        .bus
        .send(
            &operator_case,
            SendRequest {
                to: SendTarget::dm_name("r5-agent"),
                summary: None,
                body: "hello r5".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_turn_end(&mut rx, &sid).await;
    assert!(query_outbound_messages(&store, "r5-agent").await.is_empty());

    // Now connect a provider that supports `before_auto_reply` and verify Rewrite + Allow + Veto.
    let (prov2, mut rx2) = bridge2.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "gen-full".into(),
        events: vec!["before_send".into(), "before_auto_reply".into()],
        active_events: None,
        ..Default::default()
    });
    let responder = tokio::spawn(async move {
        let mut step = 0;
        while let Some(eval) = rx2.recv().await {
            match eval.request {
                HookEvaluationRequest::BeforeAutoReply(r) => {
                    step += 1;
                    let (action, text) = match step {
                        1 => (
                            BeforeAutoReplyAction::Rewrite,
                            Some("r5 rewritten".to_string()),
                        ),
                        2 => (BeforeAutoReplyAction::Veto, None),
                        _ => (BeforeAutoReplyAction::Allow, None),
                    };
                    prov2.complete(
                        eval.correlation_id,
                        Ok(HookEvaluationResponse::BeforeAutoReply(
                            HookBeforeAutoReplyResult {
                                evaluation_id: r.evaluation_id,
                                action,
                                text,
                                executed_by: Vec::new(),
                            },
                        )),
                    );
                }
                HookEvaluationRequest::BeforeSend(r) => {
                    prov2.complete(
                        eval.correlation_id,
                        Ok(HookEvaluationResponse::BeforeSend(HookBeforeSendResult {
                            evaluation_id: r.evaluation_id,
                            action: HookAction::Continue,
                            message: r.message,
                            timing: None,
                            executed_by: Vec::new(),
                        })),
                    );
                }
                HookEvaluationRequest::AfterReceipt(_) => {}
            }
        }
    });

    for (prompt, draft) in [
        ("p1", "draft 1"),
        ("p2", "draft 2"),
        ("p3", "draft 3 allowed"),
    ] {
        mock.script_updates(vec![draft]);
        state
            .bus
            .send(
                &operator_case,
                SendRequest {
                    to: SendTarget::dm_name("r5-agent"),
                    summary: None,
                    body: prompt.into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_turn_end(&mut rx, &sid).await;
    }
    let sent = wait_for_outbound_count(&store, "r5-agent", 2).await;
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].body, "r5 rewritten");
    assert_eq!(sent[1].body, "draft 3 allowed");
    responder.abort();
}

#[tokio::test]
async fn pruned_local_explicit_send_suppresses_auto_reply() {
    async fn launch_with_harness(
        state: &AppState,
        name: &str,
        harness: &str,
        auto_reply: Option<AutoReplyMode>,
    ) -> (SessionId, String) {
        let spawned = state
            .launch_agent(
                SpawnRequest {
                    kind: hid(harness),
                    name: Some(name.into()),
                    identity_policy: None,
                    cwd: Some("/tmp".into()),
                    project: Some("default".into()),
                    role: None,
                    initial_prompt: None,
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply,
                    launch_config: None,
                    model: None,
                    effort: None,
                    return_when_starting: false,
                },
                "default",
                None,
            )
            .await
            .expect("launch headless agent");
        let aid = Sessions::new(&state.store)
            .find_by_session_id(&spawned.session_id)
            .await
            .unwrap()
            .and_then(|row| row.agent_id)
            .unwrap_or_else(|| format!("a_{}", spawned.session_id.0));
        (spawned.session_id, aid)
    }

    async fn wait_for_prompt_count(mock: &MockAdapter, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if mock.injected_prompts().len() >= expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {expected} injected prompts"));
    }

    async fn wait_for_message_pruned(store: &Store, message_id: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let mut rows = store
                    .conn
                    .query(
                        "SELECT COUNT(*) FROM messages WHERE message_id = ?1",
                        params![message_id.to_string()],
                    )
                    .await
                    .unwrap();
                let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
                if count == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for message {message_id} to be pruned"));
    }

    let streamed = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let gated = GatedLiveAdapter {
        prose: "final prose from A".into(),
        streamed: streamed.clone(),
        release: release.clone(),
    };
    let mock_b = MockAdapter::new();
    let mock_c = MockAdapter::new();
    let mock_b_reg = mock_b.clone();
    let mock_c_reg = mock_c.clone();

    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(gated.clone()) as Arc<dyn Adapter>),
    );
    registry.register(
        &hid("claude"),
        Arc::new(move |_| Arc::new(mock_b_reg.clone()) as Arc<dyn Adapter>),
    );
    registry.register(
        &hid("opencode"),
        Arc::new(move |_| Arc::new(mock_c_reg.clone()) as Arc<dyn Adapter>),
    );

    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(
        store.has_split_authority(),
        "test must run under split-authority DaemonStore"
    );

    let (sid_a, aid_a) =
        launch_with_harness(&state, "agent-a", "codex", Some(AutoReplyMode::All)).await;
    let (sid_b, aid_b) =
        launch_with_harness(&state, "agent-b", "claude", Some(AutoReplyMode::Off)).await;
    let (_sid_c, _aid_c) =
        launch_with_harness(&state, "agent-c", "opencode", Some(AutoReplyMode::Off)).await;
    let caller_a = agent_caller(&sid_a, &aid_a, "agent-a");
    let caller_b = agent_caller(&sid_b, &aid_b, "agent-b");
    let mut rx = state.ws.subscribe();

    // 1) Local DM negative: B triggers A; during A's held turn A explicitly DMs B; B settles and
    //    prunes the explicit DM row BEFORE A's turn completes; releasing A must NOT emit a
    //    duplicate auto-reply.
    let notified = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "dm trigger 1".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified.await;

    let explicit_dm_ack = state
        .bus
        .send(
            &caller_a,
            SendRequest {
                to: SendTarget::dm_name("agent-b"),
                summary: None,
                body: "explicit dm from A".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    wait_for_prompt_count(&mock_b, 1).await;
    wait_for_message_pruned(&store, &explicit_dm_ack.message_id.0).await;
    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE message_id = ?1",
            params![explicit_dm_ack.message_id.0.clone()],
        )
        .await
        .unwrap();
    let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        count, 0,
        "explicit DM row must be pruned before A completes"
    );

    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let b_prompts = mock_b.injected_prompts();
    assert_eq!(
        b_prompts.len(),
        1,
        "only the explicit DM must reach B; duplicate auto-reply must be suppressed: {b_prompts:?}"
    );
    assert!(b_prompts[0].contains("explicit dm from A"));

    // 2) Local Thread negative: A and B share a thread; B posts to trigger A; during A's held turn
    //    A explicitly posts to the thread; B settles & prunes it BEFORE A finishes; releasing A
    //    must NOT emit a duplicate auto-reply.
    state
        .bus
        .create_thread(
            &caller_b,
            CreateThreadRequest {
                name: "r3-pruned-thread".into(),
                members: vec!["agent-a".into()],
            },
        )
        .await
        .unwrap();

    let notified = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::Post {
                    thread: "r3-pruned-thread".into(),
                },
                summary: None,
                body: "thread trigger 1".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified.await;

    let explicit_thread_ack = state
        .bus
        .send(
            &caller_a,
            SendRequest {
                to: SendTarget::Post {
                    thread: "r3-pruned-thread".into(),
                },
                summary: None,
                body: "explicit thread post from A".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    wait_for_prompt_count(&mock_b, 2).await;
    wait_for_message_pruned(&store, &explicit_thread_ack.message_id.0).await;
    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE message_id = ?1",
            params![explicit_thread_ack.message_id.0.clone()],
        )
        .await
        .unwrap();
    let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(
        count, 0,
        "explicit thread post row must be pruned before A completes"
    );

    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let b_prompts = mock_b.injected_prompts();
    assert_eq!(
        b_prompts.len(),
        2,
        "only the explicit thread post must reach B; duplicate auto-reply must be suppressed: {b_prompts:?}"
    );
    assert!(b_prompts[1].contains("explicit thread post from A"));

    // 3) No-explicit-send positive: B triggers A again, A does NOT explicitly send during its held
    //    turn -> releasing A MUST emit its auto-reply to B.
    let notified = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "dm trigger no explicit".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified.await;

    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    wait_for_prompt_count(&mock_b, 3).await;
    let b_prompts = mock_b.injected_prompts();
    assert_eq!(b_prompts.len(), 3);
    assert!(b_prompts[2].contains("final prose from A"));

    // 4) Different-origin positive: B triggers A, during held turn A explicitly DMs C (not B) and
    //    C settles/prunes -> releasing A still emits auto-reply to B.
    let notified = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "dm trigger diff origin".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified.await;

    let explicit_c_ack = state
        .bus
        .send(
            &caller_a,
            SendRequest {
                to: SendTarget::dm_name("agent-c"),
                summary: None,
                body: "explicit dm to C".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    wait_for_prompt_count(&mock_c, 1).await;
    wait_for_message_pruned(&store, &explicit_c_ack.message_id.0).await;

    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    wait_for_prompt_count(&mock_b, 4).await;
    let b_prompts = mock_b.injected_prompts();
    assert_eq!(b_prompts.len(), 4);
    assert!(b_prompts[3].contains("final prose from A"));
    let c_prompts = mock_c.injected_prompts();
    assert_eq!(c_prompts.len(), 1);
    assert!(c_prompts[0].contains("explicit dm to C"));
}

#[tokio::test]
async fn witness_overflow_and_turn_isolation() {
    let mock = MockAdapter::new();
    let mock_handle = mock.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
    );
    let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    let operator_case = register_human(&state, "owner").await;
    let (sid_a, aid_a) = launch_headless(&state, "r3-iso-a", Some(AutoReplyMode::All)).await;
    let (sid_b, aid_b) = launch_headless(&state, "r3-iso-b", Some(AutoReplyMode::All)).await;

    let engine = AutoReplyEngine::new(
        store.clone(),
        state.bus.clone(),
        dir.path().to_path_buf(),
        None,
    );

    let msg_a = MessageId("m_iso_a".into());
    let msg_b = MessageId("m_iso_b".into());
    for (id, body) in [(&msg_a, "for a"), (&msg_b, "for b")] {
        Messages::new(&store)
            .insert(&Message {
                id: id.clone(),
                project: nexus_contracts::ProjectId("default".into()),
                from: "owner".into(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                summary: None,
                provenance: nexus_contracts::Provenance {
                    from: "owner".into(),
                    kind: Kind::Human,
                    locality: Locality::Local,
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: nexus_common::now(),
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
    }

    let make_batch = |msg_id: &MessageId, body: &str| NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: msg_id.clone(),
            from: "owner".into(),
            kind: Kind::Human,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![msg_id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![msg_id.clone()],
    };

    let batch_a = make_batch(&msg_a, "for a");
    let batch_b = make_batch(&msg_b, "for b");

    let token_a = BusTurnToken::next();
    let token_b = BusTurnToken::next();
    engine.on_bus_turn_started(token_a, &sid_a, &batch_a).await;
    engine.on_bus_turn_activated(&sid_a, token_a);
    engine.on_bus_turn_started(token_b, &sid_b, &batch_b).await;
    engine.on_bus_turn_activated(&sid_b, token_b);

    // Prune both inbound messages as split-authority settlement would.
    store
        .conn
        .execute(
            "DELETE FROM messages WHERE message_id IN (?1, ?2)",
            params![msg_a.0.clone(), msg_b.0.clone()],
        )
        .await
        .unwrap();

    let now_ms = nexus_common::now();
    // Record an explicit DM to owner on B's active turn, and >256 unrelated explicit sends on A's
    // active turn to trigger witness overflow.
    engine.on_explicit_send(&CommittedExplicitSend {
        sender_session: sid_b.clone(),
        sender_agent_id: Some(nexus_contracts::AgentId(aid_b)),
        target: ExplicitSendTarget::LocalDm {
            recipient_agent_id: operator_case.agent_id.clone(),
            recipient_name: "owner".into(),
        },
        created_at_ms: now_ms,
    });
    for i in 0..=256 {
        engine.on_explicit_send(&CommittedExplicitSend {
            sender_session: sid_a.clone(),
            sender_agent_id: Some(nexus_contracts::AgentId(aid_a.clone())),
            target: ExplicitSendTarget::LocalDm {
                recipient_agent_id: None,
                recipient_name: format!("other-{i}"),
            },
            created_at_ms: now_ms,
        });
    }

    // Cancelling A must retire A's turn cleanly and must NOT discard B's active witness.
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_a,
            session_id: sid_a.clone(),
            batch: batch_a.clone(),
            final_text: "cancelled prose".into(),
            outcome: BusTurnOutcome::Cancelled,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;

    // Completing B with prose must still see B's recorded explicit send and suppress auto-reply.
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_b,
            session_id: sid_b,
            batch: batch_b,
            final_text: "must suppress due to preserved witness on B".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-iso-b").await.is_empty(),
        "retiring A's cancelled turn must not discard B's active witness"
    );

    // Also verify witness overflow (>256 sends) fails closed on a completed turn.
    let token_a2 = BusTurnToken::next();
    engine.on_bus_turn_started(token_a2, &sid_a, &batch_a).await;
    engine.on_bus_turn_activated(&sid_a, token_a2);
    let t2 = nexus_common::now();
    for i in 0..=256 {
        engine.on_explicit_send(&CommittedExplicitSend {
            sender_session: sid_a.clone(),
            sender_agent_id: Some(nexus_contracts::AgentId(aid_a.clone())),
            target: ExplicitSendTarget::LocalDm {
                recipient_agent_id: None,
                recipient_name: format!("other-{i}"),
            },
            created_at_ms: t2,
        });
    }
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_a2,
            session_id: sid_a,
            batch: batch_a,
            final_text: "must fail closed on overflow".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t2 - 10,
            completed_at_ms: t2 + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-iso-a").await.is_empty(),
        "witness overflow must fail closed and suppress auto-reply"
    );
}

async fn launch_with_harness_for_test(
    state: &AppState,
    name: &str,
    harness: &str,
    auto_reply: Option<AutoReplyMode>,
) -> (SessionId, String) {
    let spawned = state
        .launch_agent(
            SpawnRequest {
                kind: hid(harness),
                name: Some(name.into()),
                identity_policy: None,
                cwd: Some("/tmp".into()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            },
            "default",
            None,
        )
        .await
        .expect("launch headless agent");
    let aid = Sessions::new(&state.store)
        .find_by_session_id(&spawned.session_id)
        .await
        .unwrap()
        .and_then(|row| row.agent_id)
        .unwrap_or_else(|| format!("a_{}", spawned.session_id.0));
    (spawned.session_id, aid)
}

async fn wait_for_prompt_count_for_test(mock: &MockAdapter, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if mock.injected_prompts().len() >= expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {expected} injected prompts"));
}

async fn wait_for_message_pruned_for_test(store: &Store, message_id: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut rows = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM messages WHERE message_id = ?1",
                    params![message_id.to_string()],
                )
                .await
                .unwrap();
            let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
            if count == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for message {message_id} to be pruned"));
}

#[derive(Clone)]
struct LockedGatedAdapter {
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    prose_queue: Arc<Mutex<VecDeque<String>>>,
    entering_lock: Arc<tokio::sync::Semaphore>,
    turn_active: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
    settles_early: bool,
}

#[async_trait]
impl Adapter for LockedGatedAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    fn is_turn_busy(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    async fn wait_for_turn_idle(&self) {
        let _ = self.turn_lock.lock().await;
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        self.settles_early
    }

    async fn inject_with_owned_live_relay(
        &self,
        _prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<BusTurnOutcome, AdapterInjectError> {
        self.entering_lock.add_permits(1);
        let _turn_guard = self.turn_lock.lock().await;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        on_turn_owned(Some(rx));
        if let Some(ev) = accepted_event {
            let _ = tx.send(ev);
        }
        let prose = self
            .prose_queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| "default locked prose".into());
        let _ = tx.send(StreamEvent::text(prose));
        self.turn_active.add_permits(1);
        self.release
            .acquire()
            .await
            .expect("release semaphore")
            .forget();
        drop(tx);
        Ok(BusTurnOutcome::Completed)
    }
}

#[tokio::test]
async fn same_session_held_a_and_queued_b_preserves_witness_ownership() {
    for settles_early in [false, true] {
        let entering_lock = Arc::new(tokio::sync::Semaphore::new(0));
        let turn_active = Arc::new(tokio::sync::Semaphore::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let locked_adapter = LockedGatedAdapter {
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            prose_queue: Arc::new(Mutex::new(VecDeque::from([
                "prose from A".to_string(),
                "prose from B".to_string(),
            ]))),
            entering_lock: entering_lock.clone(),
            turn_active: turn_active.clone(),
            release: release.clone(),
            settles_early,
        };
        let mock_b = MockAdapter::new();
        let mock_b_reg = mock_b.clone();
        let mut registry = AdapterRegistry::new();
        registry.register(
            &hid("codex"),
            Arc::new(move |_| Arc::new(locked_adapter.clone()) as Arc<dyn Adapter>),
        );
        registry.register(
            &hid("claude"),
            Arc::new(move |_| Arc::new(mock_b_reg.clone()) as Arc<dyn Adapter>),
        );

        let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
        assert!(store.has_split_authority());
        let (sid_a, aid_a) =
            launch_with_harness_for_test(&state, "agent-a", "codex", Some(AutoReplyMode::All))
                .await;
        let (sid_b, aid_b) =
            launch_with_harness_for_test(&state, "agent-b", "claude", Some(AutoReplyMode::Off))
                .await;
        let caller_a = agent_caller(&sid_a, &aid_a, "agent-a");
        let caller_b = agent_caller(&sid_b, &aid_b, "agent-b");
        let mut rx = state.ws.subscribe();

        // 1) Start Turn A on agent-a and hold it inside the turn lock.
        state
            .bus
            .send(
                &caller_b,
                SendRequest {
                    to: SendTarget::dm_name("agent-a"),
                    summary: None,
                    body: "trigger A".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        entering_lock
            .acquire()
            .await
            .expect("entering lock A")
            .forget();
        turn_active.acquire().await.expect("turn active A").forget();

        // 2) Enroll a second call B for the SAME session `sid_a` and park it waiting on `turn_lock`.
        let b_msg = Message {
            id: MessageId("m_queued_b".into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "agent-b".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "trigger B".into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "agent-b".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        };
        Messages::new(&store)
            .insert_with_agents(&b_msg, Some(&aid_b), Some(&aid_a))
            .await
            .unwrap();
        let batch_b = NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: b_msg.id.clone(),
                from: "agent-b".into(),
                kind: Kind::Agent,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "trigger B".into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            }],
            threads: vec![],
            dm_message_ids: vec![b_msg.id.clone()],
            thread_message_ids: vec![],
            message_ids: vec![b_msg.id.clone()],
        };
        let b_task = tokio::spawn({
            let agent = state.agent.clone();
            let sid_a = sid_a.clone();
            async move {
                agent
                    .inject_turn_observed(
                        &sid_a,
                        &batch_b,
                        sink_for_test(),
                        WsEvent::AgentUpdate {
                            session_id: sid_a.clone(),
                            kind: AgentUpdateKind::UserInput,
                            data: json!({"text": "b"}),
                        },
                    )
                    .await
            }
        });
        entering_lock
            .acquire()
            .await
            .expect("entering lock B")
            .forget();
        // Allow B to advance to `turn_lock.lock().await`.
        tokio::time::sleep(Duration::from_millis(25)).await;

        // 3) While A is held and B is queued on the SAME session's engine lock, A executes an
        //    explicit local DM to B whose row is delivered and pruned before A completes.
        let explicit_ack = state
            .bus
            .send(
                &caller_a,
                SendRequest {
                    to: SendTarget::dm_name("agent-b"),
                    summary: None,
                    body: "explicit dm from held A".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        wait_for_prompt_count_for_test(&mock_b, 1).await;
        wait_for_message_pruned_for_test(&store, &explicit_ack.message_id.0).await;

        // 4) Release A -> A completes cleanly. Witness stayed with A (not stolen by B), so ZERO
        //    duplicate auto-reply may be emitted for A.
        release.add_permits(1);
        wait_for_turn_end(&mut rx, &sid_a).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            mock_b.injected_prompts().len(),
            1,
            "A's explicit-send witness must stay with A and suppress A's auto-reply even with queued B (settles_early={settles_early})"
        );

        // 5) Release B -> B has no explicit send of its own, so B DOES emit its auto-reply.
        turn_active.acquire().await.expect("turn active B").forget();
        if settles_early {
            b_task.await.unwrap().unwrap();
            release.add_permits(1);
            wait_for_turn_end(&mut rx, &sid_a).await;
        } else {
            release.add_permits(1);
            b_task.await.unwrap().unwrap();
        }
        wait_for_prompt_count_for_test(&mock_b, 2).await;
        let prompts = mock_b.injected_prompts();
        assert_eq!(prompts.len(), 2);
        assert!(prompts[0].contains("explicit dm from held A"));
        assert!(prompts[1].contains("prose from B"));
    }
}

#[tokio::test]
async fn same_session_held_a_and_dropped_queued_b_preserves_a_witness() {
    let entering_lock = Arc::new(tokio::sync::Semaphore::new(0));
    let turn_active = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let locked_adapter = LockedGatedAdapter {
        turn_lock: Arc::new(tokio::sync::Mutex::new(())),
        prose_queue: Arc::new(Mutex::new(VecDeque::from([
            "prose from A".to_string(),
            "prose from C".to_string(),
        ]))),
        entering_lock: entering_lock.clone(),
        turn_active: turn_active.clone(),
        release: release.clone(),
        settles_early: false,
    };
    let mock_b = MockAdapter::new();
    let mock_b_reg = mock_b.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(locked_adapter.clone()) as Arc<dyn Adapter>),
    );
    registry.register(
        &hid("claude"),
        Arc::new(move |_| Arc::new(mock_b_reg.clone()) as Arc<dyn Adapter>),
    );

    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(store.has_split_authority());
    let (sid_a, aid_a) =
        launch_with_harness_for_test(&state, "agent-a", "codex", Some(AutoReplyMode::All)).await;
    let (sid_b, aid_b) =
        launch_with_harness_for_test(&state, "agent-b", "claude", Some(AutoReplyMode::Off)).await;
    let caller_a = agent_caller(&sid_a, &aid_a, "agent-a");
    let caller_b = agent_caller(&sid_b, &aid_b, "agent-b");
    let mut rx = state.ws.subscribe();

    // 1) Start Turn A and hold it on the engine lock.
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "trigger A".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    entering_lock
        .acquire()
        .await
        .expect("entering lock A")
        .forget();
    turn_active.acquire().await.expect("turn active A").forget();

    // 2) Enqueue same-session B waiting on the engine lock, then abort/drop B while A is held.
    let b_msg = Message {
        id: MessageId("m_drop_b".into()),
        project: nexus_contracts::ProjectId("default".into()),
        from: "agent-b".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: "trigger B drop".into(),
        summary: None,
        provenance: nexus_contracts::Provenance {
            from: "agent-b".into(),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: nexus_common::now(),
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store)
        .insert_with_agents(&b_msg, Some(&aid_b), Some(&aid_a))
        .await
        .unwrap();
    let batch_b = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: b_msg.id.clone(),
            from: "agent-b".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "trigger B drop".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![b_msg.id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![b_msg.id.clone()],
    };
    let b_task = tokio::spawn({
        let agent = state.agent.clone();
        let sid_a = sid_a.clone();
        async move {
            agent
                .inject_turn_observed(
                    &sid_a,
                    &batch_b,
                    sink_for_test(),
                    WsEvent::AgentUpdate {
                        session_id: sid_a.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: json!({"text": "b"}),
                    },
                )
                .await
        }
    });
    entering_lock
        .acquire()
        .await
        .expect("entering lock B")
        .forget();
    tokio::time::sleep(Duration::from_millis(25)).await;
    b_task.abort();
    let _ = b_task.await;

    // 3) A executes an explicit DM to B (delivered & pruned) after queued B was dropped.
    let explicit_ack = state
        .bus
        .send(
            &caller_a,
            SendRequest {
                to: SendTarget::dm_name("agent-b"),
                summary: None,
                body: "explicit dm from A after B dropped".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_prompt_count_for_test(&mock_b, 1).await;
    wait_for_message_pruned_for_test(&store, &explicit_ack.message_id.0).await;

    // 4) Release A -> NO duplicate auto-reply.
    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        mock_b.injected_prompts().len(),
        1,
        "dropping queued B must not remove A's state or ownership"
    );

    // 5) Subsequent clean turn C on agent-a still works and emits auto-reply.
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "trigger C".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    entering_lock
        .acquire()
        .await
        .expect("entering lock C")
        .forget();
    turn_active.acquire().await.expect("turn active C").forget();
    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    wait_for_prompt_count_for_test(&mock_b, 2).await;
    assert!(mock_b.injected_prompts()[1].contains("prose from C"));
}

#[tokio::test]
async fn real_engine_same_session_held_a_queued_and_dropped_b() {
    let py_dir = tempfile::tempdir().unwrap();
    let sig_prefix = py_dir.path().join("real_engine_r3");
    let cmd = fake_acp_cancel_command(
        py_dir.path(),
        "hold_turns",
        "real engine",
        Some(&sig_prefix),
    );
    let adapter_a = RealEngineAcpAdapter::new(cmd, true);
    let mock_b = MockAdapter::new();
    let mock_b_reg = mock_b.clone();
    let mut registry = AdapterRegistry::new();
    let adapter_a_dyn: Arc<dyn Adapter> = adapter_a.clone();
    registry.register(&hid("codex"), Arc::new(move |_| adapter_a_dyn.clone()));
    registry.register(
        &hid("claude"),
        Arc::new(move |_| Arc::new(mock_b_reg.clone()) as Arc<dyn Adapter>),
    );

    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(store.has_split_authority());
    let (sid_a, aid_a) =
        launch_with_harness_for_test(&state, "agent-a", "codex", Some(AutoReplyMode::All)).await;
    let (sid_b, aid_b) =
        launch_with_harness_for_test(&state, "agent-b", "claude", Some(AutoReplyMode::Off)).await;
    let caller_a = agent_caller(&sid_a, &aid_a, "agent-a");
    let caller_b = agent_caller(&sid_b, &aid_b, "agent-b");
    let mut rx = state.ws.subscribe();

    // 1) Start Turn A through the real `AcpEngine` (early-settled at first model event while
    //    `AcpEngine::lock_turn` remains held).
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "trigger real A".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    let turn1_streamed = format!("{}.turn1.streamed", sig_prefix.display());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !std::path::Path::new(&turn1_streamed).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for real AcpEngine turn 1");

    let make_queued_batch = |id_str: &str, body: &str| {
        let msg = Message {
            id: MessageId(id_str.into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "agent-b".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "agent-b".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        };
        let batch = NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: msg.id.clone(),
                from: "agent-b".into(),
                kind: Kind::Agent,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            }],
            threads: vec![],
            dm_message_ids: vec![msg.id.clone()],
            thread_message_ids: vec![],
            message_ids: vec![msg.id.clone()],
        };
        (msg, batch)
    };

    // 2) Queue B and C on the SAME session's real `AcpEngine::lock_turn`, then drop C.
    let (b_msg, batch_b) = make_queued_batch("m_real_b", "trigger real B");
    let (c_msg, batch_c) = make_queued_batch("m_real_c_drop", "trigger real C drop");
    Messages::new(&store)
        .insert_with_agents(&b_msg, Some(&aid_b), Some(&aid_a))
        .await
        .unwrap();
    Messages::new(&store)
        .insert_with_agents(&c_msg, Some(&aid_b), Some(&aid_a))
        .await
        .unwrap();
    let b_task = tokio::spawn({
        let agent = state.agent.clone();
        let sid_a = sid_a.clone();
        async move {
            agent
                .inject_turn_observed(
                    &sid_a,
                    &batch_b,
                    sink_for_test(),
                    WsEvent::AgentUpdate {
                        session_id: sid_a.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: json!({"text": "real-b"}),
                    },
                )
                .await
        }
    });
    let c_task = tokio::spawn({
        let agent = state.agent.clone();
        let sid_a = sid_a.clone();
        async move {
            agent
                .inject_turn_observed(
                    &sid_a,
                    &batch_c,
                    sink_for_test(),
                    WsEvent::AgentUpdate {
                        session_id: sid_a.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: json!({"text": "real-c"}),
                    },
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    c_task.abort();
    let _ = c_task.await;

    // 3) While A still holds `AcpEngine::lock_turn` and B is queued, A sends explicit DM (pruned).
    let explicit_ack = state
        .bus
        .send(
            &caller_a,
            SendRequest {
                to: SendTarget::dm_name("agent-b"),
                summary: None,
                body: "explicit dm from real held A".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    wait_for_prompt_count_for_test(&mock_b, 1).await;
    wait_for_message_pruned_for_test(&store, &explicit_ack.message_id.0).await;

    // 4) Release A -> ZERO duplicate auto-reply.
    std::fs::write(format!("{}.turn1.release", sig_prefix.display()), "go").unwrap();
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        mock_b.injected_prompts().len(),
        1,
        "real AcpEngine held A witness must suppress A's duplicate with queued B and dropped C"
    );

    // 5) Queued B now acquires real `AcpEngine::lock_turn`, settles early, and on release emits
    //    its own auto-reply.
    let turn2_streamed = format!("{}.turn2.streamed", sig_prefix.display());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !std::path::Path::new(&turn2_streamed).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for real AcpEngine turn 2");
    b_task.await.unwrap().unwrap();
    std::fs::write(format!("{}.turn2.release", sig_prefix.display()), "go").unwrap();
    wait_for_turn_end(&mut rx, &sid_a).await;
    wait_for_prompt_count_for_test(&mock_b, 2).await;
    let prompts = mock_b.injected_prompts();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].contains("explicit dm from real held A"));
    assert!(prompts[1].contains("real engine turn 2"));
    adapter_a.kill().await;
}

#[tokio::test]
async fn late_old_completion_and_abort_after_replacement() {
    let mock = MockAdapter::new();
    let mock_handle = mock.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
    );
    let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(store.has_split_authority());
    let operator_case = register_human(&state, "owner").await;
    let (sid, aid) = launch_headless(&state, "r3-late", Some(AutoReplyMode::All)).await;
    let engine = AutoReplyEngine::new(
        store.clone(),
        state.bus.clone(),
        dir.path().to_path_buf(),
        None,
    );

    let make_msg_and_batch = |id_str: &str, body: &str| {
        let msg = Message {
            id: MessageId(id_str.into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "owner".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "owner".into(),
                kind: Kind::Human,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        };
        let batch = NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: msg.id.clone(),
                from: "owner".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            }],
            threads: vec![],
            dm_message_ids: vec![msg.id.clone()],
            thread_message_ids: vec![],
            message_ids: vec![msg.id.clone()],
        };
        (msg, batch)
    };

    // Part A: Late `on_bus_turn_aborted(sid, token_old)` after `token_new` has replaced it on
    // `sid` must NOT remove `token_new`'s explicit-send witness or ownership.
    let (msg_old_1, batch_old_1) = make_msg_and_batch("m_late_old_1", "old 1");
    let (msg_new_1, batch_new_1) = make_msg_and_batch("m_late_new_1", "new 1");
    Messages::new(&store).insert(&msg_old_1).await.unwrap();
    Messages::new(&store).insert(&msg_new_1).await.unwrap();

    let token_old_1 = BusTurnToken::next();
    let token_new_1 = BusTurnToken::next();
    engine
        .on_bus_turn_started(token_old_1, &sid, &batch_old_1)
        .await;
    engine.on_bus_turn_activated(&sid, token_old_1);
    engine
        .on_bus_turn_started(token_new_1, &sid, &batch_new_1)
        .await;
    engine.on_bus_turn_activated(&sid, token_new_1);

    store
        .conn
        .execute(
            "DELETE FROM messages WHERE message_id IN (?1, ?2)",
            params![msg_old_1.id.0.clone(), msg_new_1.id.0.clone()],
        )
        .await
        .unwrap();

    let t1 = nexus_common::now();
    engine.on_explicit_send(&CommittedExplicitSend {
        sender_session: sid.clone(),
        sender_agent_id: Some(nexus_contracts::AgentId(aid.clone())),
        target: ExplicitSendTarget::LocalDm {
            recipient_agent_id: operator_case.agent_id.clone(),
            recipient_name: "owner".into(),
        },
        created_at_ms: t1,
    });
    // Late abort of old turn after replacement must not touch replacement's witness.
    engine.on_bus_turn_aborted(&sid, token_old_1);
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_new_1,
            session_id: sid.clone(),
            batch: batch_new_1,
            final_text: "must suppress because replacement witness survived late abort".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t1 - 10,
            completed_at_ms: t1 + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-late").await.is_empty(),
        "late abort of old turn must not corrupt replacement turn's witness"
    );

    // Part B: Late `on_bus_turn_completed` of old turn after `token_new_2` replaced it must NOT
    // remove `token_new_2`'s state or ownership.
    let (msg_old_2, batch_old_2) = make_msg_and_batch("m_late_old_2", "old 2");
    let (msg_new_2, batch_new_2) = make_msg_and_batch("m_late_new_2", "new 2");
    Messages::new(&store).insert(&msg_old_2).await.unwrap();
    Messages::new(&store).insert(&msg_new_2).await.unwrap();

    let token_old_2 = BusTurnToken::next();
    let token_new_2 = BusTurnToken::next();
    engine
        .on_bus_turn_started(token_old_2, &sid, &batch_old_2)
        .await;
    engine.on_bus_turn_activated(&sid, token_old_2);
    engine
        .on_bus_turn_started(token_new_2, &sid, &batch_new_2)
        .await;
    engine.on_bus_turn_activated(&sid, token_new_2);

    store
        .conn
        .execute(
            "DELETE FROM messages WHERE message_id IN (?1, ?2)",
            params![msg_old_2.id.0.clone(), msg_new_2.id.0.clone()],
        )
        .await
        .unwrap();

    let t2 = nexus_common::now();
    // Old turn completes late (cancelled) after replacement already activated.
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_old_2,
            session_id: sid.clone(),
            batch: batch_old_2,
            final_text: "late old prose".into(),
            outcome: BusTurnOutcome::Cancelled,
            started_at_ms: t2 - 20,
            completed_at_ms: t2 - 5,
        })
        .await;
    // Replacement turn completes cleanly (no explicit send) -> must still have its state & reply.
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: token_new_2,
            session_id: sid,
            batch: batch_new_2,
            final_text: "replacement reply survived late old completion".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: t2 - 10,
            completed_at_ms: t2 + 10,
        })
        .await;
    let sent = query_outbound_messages(&store, "r3-late").await;
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].body,
        "replacement reply survived late old completion"
    );
}

#[tokio::test]
async fn cap_loss_and_missing_witness_fail_closed() {
    let mock = MockAdapter::new();
    let mock_handle = mock.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(mock_handle.clone()) as Arc<dyn Adapter>),
    );
    let (dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(store.has_split_authority());
    let operator_case = register_human(&state, "owner").await;
    let (sid, aid) = launch_headless(&state, "r3-cap", Some(AutoReplyMode::All)).await;
    let engine = AutoReplyEngine::new(
        store.clone(),
        state.bus.clone(),
        dir.path().to_path_buf(),
        None,
    );

    let make_batch = |msg_id: &str| {
        let id = MessageId(msg_id.into());
        NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: id.clone(),
                from: "owner".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "cap test".into(),
                truncated: false,
                auto_reply: false,
                via: None,
                node: None,
                relay: None,
            }],
            threads: vec![],
            dm_message_ids: vec![id.clone()],
            thread_message_ids: vec![],
            message_ids: vec![id],
        }
    };

    // 1) Unknown / missing witness token for split-store local origin MUST fail closed.
    let now_ms = nexus_common::now();
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: BusTurnToken::next(),
            session_id: sid.clone(),
            batch: make_batch("m_cap_missing"),
            final_text: "must fail closed when witness missing".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-cap").await.is_empty(),
        "missing turn witness in split-store mode must fail closed"
    );

    // 2) Enrolled but never activated turn MUST fail closed in split-store mode.
    let unactivated_token = BusTurnToken::next();
    let batch_unact = make_batch("m_cap_unact");
    engine
        .on_bus_turn_started(unactivated_token, &sid, &batch_unact)
        .await;
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: unactivated_token,
            session_id: sid.clone(),
            batch: batch_unact,
            final_text: "must fail closed when unactivated".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-cap").await.is_empty(),
        "unactivated turn witness in split-store mode must fail closed"
    );

    // 3) Cap eviction (>16 turns enrolled on one session): an evicted turn MUST fail closed, while
    //    the retained owned turn keeps its witness.
    let owned_token = BusTurnToken::next();
    let owned_batch = make_batch("m_cap_owned");
    engine
        .on_bus_turn_started(owned_token, &sid, &owned_batch)
        .await;
    engine.on_bus_turn_activated(&sid, owned_token);
    engine.on_explicit_send(&CommittedExplicitSend {
        sender_session: sid.clone(),
        sender_agent_id: Some(nexus_contracts::AgentId(aid)),
        target: ExplicitSendTarget::LocalDm {
            recipient_agent_id: operator_case.agent_id,
            recipient_name: "owner".into(),
        },
        created_at_ms: now_ms,
    });
    let mut queued_tokens = Vec::new();
    for i in 0..16 {
        let t = BusTurnToken::next();
        engine
            .on_bus_turn_started(t, &sid, &make_batch(&format!("m_cap_q_{i}")))
            .await;
        queued_tokens.push(t);
    }
    // `queued_tokens[0]` was evicted when the 17th turn enrolled; even if activated afterwards, it
    // has no witness and MUST fail closed.
    let evicted = queued_tokens[0];
    engine.on_bus_turn_activated(&sid, evicted);
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: evicted,
            session_id: sid.clone(),
            batch: make_batch("m_cap_q_0"),
            final_text: "must fail closed after cap eviction".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;
    assert!(
        query_outbound_messages(&store, "r3-cap").await.is_empty(),
        "cap-evicted turn must fail closed"
    );
    // Clean up remaining enrolled turns and verify `owned_token` also suppresses via its witness.
    engine
        .on_bus_turn_completed(CompletedBusTurn {
            turn_token: owned_token,
            session_id: sid.clone(),
            batch: owned_batch,
            final_text: "owned turn had explicit send".into(),
            outcome: BusTurnOutcome::Completed,
            started_at_ms: now_ms - 10,
            completed_at_ms: now_ms + 10,
        })
        .await;
    for t in queued_tokens.into_iter().skip(1) {
        engine.on_bus_turn_aborted(&sid, t);
    }
    assert!(query_outbound_messages(&store, "r3-cap").await.is_empty());
}

#[tokio::test]
async fn held_post_commit_enqueue_drop_prune_suppresses_duplicate() {
    struct HoldingDispatchPort {
        inner: Arc<dyn DispatchPort>,
        hold_recipient: SessionId,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait]
    impl DispatchPort for HoldingDispatchPort {
        async fn enqueue(&self, recipient: &SessionId, message: &MessageId) -> PortResult<()> {
            self.inner.enqueue(recipient, message).await?;
            if recipient == &self.hold_recipient {
                self.entered.notify_waiters();
                self.release
                    .acquire()
                    .await
                    .expect("enqueue release semaphore")
                    .forget();
            }
            Ok(())
        }

        async fn consume(&self, caller: &Caller, req: ConsumeRequest) -> PortResult<NexusBatch> {
            self.inner.consume(caller, req).await
        }

        async fn ack(
            &self,
            caller: &Caller,
            req: nexus_contracts::AckRequest,
        ) -> PortResult<nexus_contracts::AckResponse> {
            self.inner.ack(caller, req).await
        }

        async fn ack_threads(
            &self,
            caller: &Caller,
            req: nexus_contracts::AckThreadsRequest,
        ) -> PortResult<nexus_contracts::AckResponse> {
            self.inner.ack_threads(caller, req).await
        }
    }

    let streamed = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let gated = GatedLiveAdapter {
        prose: "post-commit duplicate prose".into(),
        streamed: streamed.clone(),
        release: release.clone(),
    };
    let mock_b = MockAdapter::new();
    let mock_b_reg = mock_b.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |_| Arc::new(gated.clone()) as Arc<dyn Adapter>),
    );
    registry.register(
        &hid("claude"),
        Arc::new(move |_| Arc::new(mock_b_reg.clone()) as Arc<dyn Adapter>),
    );

    let (_dir, _daemon, store, state) = setup_daemon_with_registry(registry).await;
    assert!(store.has_split_authority());
    let (sid_a, aid_a) =
        launch_with_harness_for_test(&state, "agent-a", "codex", Some(AutoReplyMode::All)).await;
    let (sid_b, aid_b) =
        launch_with_harness_for_test(&state, "agent-b", "claude", Some(AutoReplyMode::Off)).await;
    let caller_a = agent_caller(&sid_a, &aid_a, "agent-a");
    let caller_b = agent_caller(&sid_b, &aid_b, "agent-b");
    let mut rx = state.ws.subscribe();

    let enqueue_entered = Arc::new(tokio::sync::Notify::new());
    let enqueue_release = Arc::new(tokio::sync::Semaphore::new(0));
    let holding_realtime: Arc<dyn DispatchPort> = Arc::new(HoldingDispatchPort {
        inner: state.realtime.clone(),
        hold_recipient: sid_b.clone(),
        entered: enqueue_entered.clone(),
        release: enqueue_release.clone(),
    });
    let holding_bus = Arc::new(nexus_bus::Bus::new(
        store.clone(),
        holding_realtime,
        state.identity.clone(),
        sink_for_test(),
    ));
    holding_bus.set_explicit_send_observer(
        state
            .explicit_send_observer()
            .expect("daemon auto_reply observer"),
    );

    // 1) B triggers A; A's turn is held in `GatedLiveAdapter`.
    let notified = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::dm_name("agent-a"),
                summary: None,
                body: "trigger A for post-commit cancel".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified.await;

    // 2) Start an explicit DM from A -> B using `holding_bus` and suspend inside `realtime.enqueue`
    //    AFTER SQLite commit (while B delivers & prunes the committed message).
    let enqueued = enqueue_entered.notified();
    let send_task = tokio::spawn({
        let caller_a = caller_a.clone();
        let holding_bus = holding_bus.clone();
        async move {
            use nexus_contracts::BusPort;
            holding_bus
                .send(
                    &caller_a,
                    SendRequest {
                        to: SendTarget::dm_name("agent-b"),
                        summary: None,
                        body: "held post-commit explicit dm".into(),
                        mention: Vec::new(),
                        metadata: None,
                        idempotency_key: Some("idem-post-commit-drop".into()),
                        auto_reply: false,
                    },
                )
                .await
        }
    });
    enqueued.await;

    // Wait for B to receive and prune the committed message while `send_task` is STILL held inside
    // `realtime.enqueue`!
    wait_for_prompt_count_for_test(&mock_b, 1).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut rows = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM messages WHERE body = 'held post-commit explicit dm'",
                    (),
                )
                .await
                .unwrap();
            let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
            if count == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("committed explicit message must be pruned while send future is held in enqueue");

    // 3) Drop/cancel the send future in the post-commit enqueue window!
    send_task.abort();
    let _ = send_task.await;

    // Verify the message row is indeed gone (`COUNT(*) == 0`).
    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE body = 'held post-commit explicit dm'",
            (),
        )
        .await
        .unwrap();
    let remaining: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
    assert_eq!(remaining, 0);

    // 4) Release A -> commit-coupled witness already recorded at SQLite commit, so ZERO duplicate
    //    auto-reply reaches B!
    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let b_prompts = mock_b.injected_prompts();
    assert_eq!(
        b_prompts.len(),
        1,
        "post-commit cancellation after SQLite commit must preserve witness and suppress duplicate auto-reply: {b_prompts:?}"
    );
    assert!(b_prompts[0].contains("held post-commit explicit dm"));

    // 5) Also exercise the checked-thread (`expected_thread_id`) commit branch under post-commit
    //    enqueue hold + cancellation + prune.
    state
        .bus
        .create_thread(
            &caller_b,
            CreateThreadRequest {
                name: "t-post-commit".into(),
                members: vec!["agent-a".into()],
            },
        )
        .await
        .unwrap();
    let thread_row = Threads::new(&store)
        .find_active_by_name("default", "t-post-commit")
        .await
        .unwrap()
        .expect("t-post-commit thread");

    let notified_thread = streamed.notified();
    state
        .bus
        .send(
            &caller_b,
            SendRequest {
                to: SendTarget::Post {
                    thread: "t-post-commit".into(),
                },
                summary: None,
                body: "trigger A thread for post-commit cancel".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();
    notified_thread.await;

    let enqueued_thread = enqueue_entered.notified();
    let thread_send_task = tokio::spawn({
        let caller_a = caller_a.clone();
        let holding_bus = holding_bus.clone();
        let expected_tid = thread_row.thread_id.0.clone();
        async move {
            use nexus_contracts::BusPort;
            holding_bus
                .send_with_expected_thread_id(
                    &caller_a,
                    SendRequest {
                        to: SendTarget::Post {
                            thread: "t-post-commit".into(),
                        },
                        summary: None,
                        body: "held post-commit explicit thread".into(),
                        mention: Vec::new(),
                        metadata: None,
                        idempotency_key: Some("idem-post-commit-thread-drop".into()),
                        auto_reply: false,
                    },
                    Some(expected_tid),
                )
                .await
        }
    });
    enqueued_thread.await;

    wait_for_prompt_count_for_test(&mock_b, 2).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut rows = store
                .conn
                .query(
                    "SELECT COUNT(*) FROM messages WHERE body = 'held post-commit explicit thread'",
                    (),
                )
                .await
                .unwrap();
            let count: i64 = rows.next().await.unwrap().unwrap().get(0).unwrap();
            if count == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect(
        "committed explicit thread message must be pruned while send future is held in enqueue",
    );

    thread_send_task.abort();
    let _ = thread_send_task.await;

    release.add_permits(1);
    wait_for_turn_end(&mut rx, &sid_a).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let b_prompts_after_thread = mock_b.injected_prompts();
    assert_eq!(
        b_prompts_after_thread.len(),
        2,
        "post-commit cancellation on checked-thread branch must preserve witness and suppress duplicate auto-reply: {b_prompts_after_thread:?}"
    );
    assert!(b_prompts_after_thread[1].contains("held post-commit explicit thread"));
}
