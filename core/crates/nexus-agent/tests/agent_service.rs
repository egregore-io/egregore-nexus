use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use nexus_agent::{
    Adapter, AdapterInjectError, AdapterProviderLimit, AdapterRegistry, Agent, MockAdapter,
    StreamEvent,
};
use nexus_common::NexusError;
use nexus_contracts::{
    codes, AgentTurnExecutionPort, AgentUpdateKind, AssignProjectResponse, BatchCounts,
    BatchMessage, Caller, ContractError, EventSink, HarnessId, HeartbeatResponse, IdentityPort,
    InjectError, Kind, MemberListRequest, MemberListResponse, NexusBatch, ProviderLimitReason,
    RegisterRequest, RegisterResponse, RemoveRequest, Scope, SessionId, SpawnRequest,
    StatusRequest, StatusResponse, Whoami, WsEvent,
};

/// A minimal IdentityPort stub; the agent service only needs `resolve` for `remove`.
struct StubIdentity;

#[async_trait]
impl IdentityPort for StubIdentity {
    async fn register(&self, _req: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }

    async fn whoami(&self, _caller: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }

    async fn resolve(&self, _project: &str, name: &str) -> Result<Caller, ContractError> {
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("no such name: {name}"),
        })
    }

    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }

    async fn status(
        &self,
        _caller: &Caller,
        _req: StatusRequest,
    ) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }

    async fn heartbeat(&self, _caller: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }

    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}

#[derive(Clone, Default)]
struct RecordingSink {
    events: Arc<Mutex<Vec<WsEvent>>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<WsEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[derive(Default)]
struct GatedRecordingSink {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    recorded: RecordingSink,
}

#[async_trait]
impl EventSink for GatedRecordingSink {
    async fn emit(&self, event: WsEvent) {
        self.entered.notify_one();
        self.release.notified().await;
        self.recorded.emit(event).await;
    }
}

fn dm(from: &str, kind: Kind, body: &str) -> BatchMessage {
    BatchMessage {
        id: nexus_common::new_message_id(),
        from: from.into(),
        kind,
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: body.into(),
        truncated: false,
        auto_reply: false,
        via: None,
        node: None,
        relay: None,
    }
}

fn batch(dms: Vec<BatchMessage>, threads: Vec<BatchMessage>) -> NexusBatch {
    let dm_ids: Vec<_> = dms.iter().map(|m| m.id.clone()).collect();
    let th_ids: Vec<_> = threads.iter().map(|m| m.id.clone()).collect();
    let all: Vec<_> = dm_ids.iter().chain(th_ids.iter()).cloned().collect();
    NexusBatch {
        counts: BatchCounts {
            dms: dms.len() as u32,
            thread: threads.len() as u32,
            total: (dms.len() + threads.len()) as u32,
        },
        dms,
        threads,
        dm_message_ids: dm_ids,
        thread_message_ids: th_ids,
        message_ids: all,
    }
}

fn agent_with_bound_mock() -> (Agent, MockAdapter, RecordingSink, SessionId) {
    let registry = AdapterRegistry::with_builtins();
    let sink = RecordingSink::default();
    let agent = Agent::new(registry, Arc::new(StubIdentity), Arc::new(sink.clone()));
    let mock = MockAdapter::new();
    let session = SessionId("s_test".into());
    agent.bind_session(
        session.clone(),
        "dylan",
        "demo",
        Arc::new(mock.clone()),
        false,
    );
    (agent, mock, sink, session)
}

#[tokio::test]
async fn legacy_adapter_unknown_keeps_default_dispatch_and_completion_nonblocking() {
    let (agent, _mock, _sink, session) = agent_with_bound_mock();
    let observation = agent.observe_turn(&session);
    assert_eq!(observation.state, nexus_contracts::TurnState::Unknown);
    assert_eq!(observation.stamp, None);
    assert_eq!(
        observation.steer_capability,
        agent.steer_capability(&session)
    );
    assert!(agent.active_turn_sessions().is_empty());
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        agent.wait_for_turn_completion(&session),
    )
    .await
    .unwrap()
    .unwrap();
    agent.prompt(&session, "legacy input".into()).await.unwrap();
    assert_eq!(agent.observe_turn(&session), observation);
    assert_eq!(
        agent.observe_turn(&SessionId("absent".into())).state,
        nexus_contracts::TurnState::Unavailable
    );
}

struct BlockingAdapter {
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

#[derive(Default)]
struct CompactAdapter {
    calls: AtomicUsize,
}

#[async_trait]
impl Adapter for CompactAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn compact(&self) -> Result<(), AdapterInjectError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }
}

impl Default for BlockingAdapter {
    fn default() -> Self {
        Self {
            started: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

#[async_trait]
impl Adapter for BlockingAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        Ok(())
    }

    async fn resume(&self, _resume_key: &str) -> Result<(), NexusError> {
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        self.started.add_permits(1);
        self.release
            .acquire()
            .await
            .expect("blocking adapter release semaphore remains open")
            .forget();
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.inject(prompt).await?;
        Ok(vec![StreamEvent::text("reply")])
    }
}

#[tokio::test]
async fn acp_turn_activity_is_observable_until_authoritative_completion() {
    let registry = AdapterRegistry::with_builtins();
    let agent = Agent::new(
        registry,
        Arc::new(StubIdentity),
        Arc::new(RecordingSink::default()),
    );
    let adapter = Arc::new(BlockingAdapter::default());
    let session = SessionId("s_active_acp".into());
    agent.bind_session(
        session.clone(),
        "active-acp",
        "demo",
        adapter.clone(),
        false,
    );

    let turn_agent = agent.clone();
    let turn_session = session.clone();
    let turn = tokio::spawn(async move {
        turn_agent
            .inject_turn(
                &turn_session,
                &batch(vec![dm("ana", Kind::Agent, "hold")], vec![]),
            )
            .await
    });
    adapter
        .started
        .acquire()
        .await
        .expect("blocking adapter start semaphore remains open")
        .forget();

    assert_eq!(agent.active_turn_sessions(), vec![session.clone()]);
    let wait_agent = agent.clone();
    let wait_session = session.clone();
    let completion =
        tokio::spawn(async move { wait_agent.wait_for_turn_completion(&wait_session).await });
    tokio::task::yield_now().await;
    assert!(!completion.is_finished());

    adapter.release.add_permits(1);
    turn.await.unwrap().unwrap();
    completion.await.unwrap().unwrap();
    assert!(agent.active_turn_sessions().is_empty());
}

#[tokio::test]
async fn compact_dispatches_to_the_bound_adapter_exactly_once() {
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(RecordingSink::default()),
    );
    let adapter = Arc::new(CompactAdapter::default());
    let session = SessionId("s_compact".into());
    agent.bind_session(
        session.clone(),
        "compact-agent",
        "demo",
        adapter.clone(),
        false,
    );

    agent
        .compact(&session)
        .await
        .expect("compact should succeed");

    assert_eq!(adapter.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn compact_refuses_an_unsupported_adapter_without_injecting_text() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();

    let error = agent
        .compact(&session)
        .await
        .expect_err("unsupported compact must fail closed");

    assert!(error.message.contains("compact is not supported"));
    assert!(
        mock.injected_prompts().is_empty(),
        "unsupported compact must never become ordinary model text"
    );
}

#[tokio::test]
async fn inject_turn_wraps_bus_traffic_in_nexus_batch() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();
    let b = batch(
        vec![
            dm("dylan", Kind::Agent, "rebase before you start"),
            dm("ana", Kind::Agent, "take the auth refactor?"),
        ],
        vec![],
    );

    agent.inject_turn(&session, &b).await.unwrap();

    let prompt = mock.last_prompt().expect("a prompt was injected");
    assert!(
        prompt.contains("<nexus-batch"),
        "must wrap in <nexus-batch>: {prompt}"
    );
    assert!(
        prompt.contains("receiver=\"s_test\""),
        "must name the recipient session on the batch and items: {prompt}"
    );
    assert!(
        prompt.contains("target=\"dm:s_test\""),
        "DM items must name the per-recipient target: {prompt}"
    );
    assert!(
        prompt.contains("<nexus from=\"dylan\""),
        "must carry per-message provenance: {prompt}"
    );
}

#[tokio::test]
async fn core_user_dm_injected_plain_no_wrapper() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();
    let b = batch(
        vec![dm("erin", Kind::Human, "take the auth refactor today?")],
        vec![],
    );

    agent.inject_turn(&session, &b).await.unwrap();

    let prompt = mock.last_prompt().expect("a prompt was injected");
    assert_eq!(prompt, "take the auth refactor today?");
    assert!(
        !prompt.contains("<nexus"),
        "core user DM must be plain: {prompt}"
    );
}

#[tokio::test]
async fn adapter_init_failure_surfaces_errored_status_and_retains_session() {
    let mut registry = AdapterRegistry::with_builtins();
    let sink = RecordingSink::default();
    let failing = MockAdapter::new();
    failing.fail_open_session("acp handshake refused");
    registry.register(
        &HarnessId::new("claude").unwrap(),
        Arc::new(move |_cwd| Arc::new(failing.clone()) as Arc<dyn Adapter>),
    );
    let agent = Agent::new(registry, Arc::new(StubIdentity), Arc::new(sink.clone()));

    let req = SpawnRequest {
        kind: HarnessId::new("claude").unwrap(),
        name: Some("ben".into()),
        identity_policy: None,
        cwd: None,
        project: None,
        role: None,
        initial_prompt: None,
        resume: None,
        harness_args: Vec::new(),
        headless: false,
        backend: None,
        auto_reply: None,
        launch_config: None,
    };
    let err = agent
        .launch(req)
        .await
        .expect_err("launch must surface the init failure");
    assert_eq!(err.code, codes::INTERNAL_ERROR);

    let events = sink.events();
    let status = events
        .iter()
        .find(|e| matches!(e, WsEvent::AgentStatus { .. }))
        .expect("an agent.status event was emitted");
    if let WsEvent::AgentStatus { session_id, .. } = status {
        assert!(
            agent.has_session(session_id),
            "session must be retained for retry"
        );
    }
}

#[tokio::test]
async fn remove_kill_true_calls_adapter_kill() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();
    assert_eq!(mock.kill_count(), 0, "no kills before remove");

    let req = RemoveRequest {
        agent_id: None,
        name: "dylan".into(),
        kill: true,
    };
    let resp = agent.remove(req).await.expect("remove must succeed");

    assert_eq!(resp.status, "removed");
    assert_eq!(
        mock.kill_count(),
        1,
        "kill=true must call adapter.kill() exactly once"
    );
    assert!(!agent.has_session(&session), "session must be detached");
}

#[tokio::test]
async fn remove_kill_false_does_not_call_adapter_kill() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();

    let req = RemoveRequest {
        agent_id: None,
        name: "dylan".into(),
        kill: false,
    };
    let resp = agent.remove(req).await.expect("remove must succeed");

    assert_eq!(resp.status, "removed");
    assert_eq!(
        mock.kill_count(),
        0,
        "kill=false (evict) must NOT call adapter.kill()"
    );
    assert!(!agent.has_session(&session), "session must be detached");
}

#[tokio::test]
async fn remove_not_found_no_kill() {
    let (agent, mock, _sink, _session) = agent_with_bound_mock();
    let req = RemoveRequest {
        agent_id: None,
        name: "nobody".into(),
        kill: true,
    };

    let resp = agent
        .remove(req)
        .await
        .expect("remove must succeed (not_found is not an error)");

    assert_eq!(resp.status, "not_found");
    assert_eq!(
        mock.kill_count(),
        0,
        "kill must not fire for an unknown session"
    );
}

#[tokio::test]
async fn stream_updates_relay_as_agent_update_events() {
    let (agent, mock, sink, session) = agent_with_bound_mock();
    mock.script_events(vec![
        StreamEvent::thinking("pondering"),
        StreamEvent::text("the answer"),
    ]);
    let b = batch(vec![dm("ana", Kind::Agent, "status?")], vec![]);

    agent.inject_turn(&session, &b).await.unwrap();

    let all = sink.events();
    let user_inputs = all
        .iter()
        .filter(|e| {
            matches!(e, WsEvent::AgentUpdate { session_id, kind, .. }
                if *session_id == session && *kind == AgentUpdateKind::UserInput)
        })
        .count();
    assert_eq!(
        user_inputs, 0,
        "ACP bus inject_turn must not double-emit the realtime loop's user_input projection"
    );

    let updates: Vec<(AgentUpdateKind, serde_json::Value)> = all
        .into_iter()
        .filter_map(|e| match e {
            WsEvent::AgentUpdate {
                session_id,
                kind,
                data,
            } if session_id == session && kind != AgentUpdateKind::TurnEnd => Some((kind, data)),
            _ => None,
        })
        .collect();

    assert_eq!(updates.len(), 2, "both stream content events relayed");
    assert_eq!(updates[0].0, AgentUpdateKind::Thinking);
    assert_eq!(updates[0].1["text"], "pondering");
    assert_eq!(updates[1].0, AgentUpdateKind::Text);
    assert_eq!(updates[1].1["text"], "the answer");
}

#[tokio::test]
async fn observed_bus_inject_emits_user_input_before_reply_stream() {
    let (agent, mock, sink, session) = agent_with_bound_mock();
    mock.script_events(vec![StreamEvent::text("visible reply")]);
    let b = batch(vec![dm("ana", Kind::Agent, "status?")], vec![]);
    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "<nexus-batch>status?</nexus-batch>",
            "source": "bus",
            "clientMessageId": "bus:m_observed",
        }),
    };

    agent
        .inject_turn_observed(&session, &b, Arc::new(sink.clone()), accepted_event)
        .await
        .unwrap();

    let kinds: Vec<AgentUpdateKind> = sink
        .events()
        .into_iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => Some(kind),
            _ => None,
        })
        .collect();

    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ],
        "observed bus input must precede assistant output and turn_end"
    );
}

#[tokio::test]
async fn observed_inject_preserves_adapter_provider_limit() {
    let (agent, mock, _sink, session) = agent_with_bound_mock();
    mock.fail_inject_provider_limit(AdapterProviderLimit {
        harness: HarnessId::new("claude").unwrap(),
        reason: ProviderLimitReason::RateLimit,
        reset_hint: None,
        provider: Some("anthropic".into()),
        model: Some("claude-opus".into()),
        source: "test.structured_frame".into(),
    });
    let b = batch(vec![dm("ana", Kind::Agent, "status?")], vec![]);
    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({ "text": "status?", "source": "bus" }),
    };

    let err = agent
        .inject_turn_observed(
            &session,
            &b,
            Arc::new(RecordingSink::default()),
            accepted_event,
        )
        .await
        .expect_err("typed provider limit should reach realtime unchanged");
    let InjectError::ProviderLimit(limit) = err else {
        panic!("expected provider limit, got {err:?}");
    };
    assert_eq!(limit.session, session);
    assert_eq!(limit.harness, HarnessId::new("claude").unwrap());
    assert_eq!(limit.reason, ProviderLimitReason::RateLimit);
    assert_eq!(limit.source, "test.structured_frame");
}

#[tokio::test]
async fn strict_observed_prompt_waits_for_response_then_original_acceptance_sink_before_output() {
    use nexus_agent::adapter::{
        engine::{HarnessCommand, LaunchCtx},
        SpawnSpecAdapter,
    };
    let output = RecordingSink::default();
    let acceptance = Arc::new(GatedRecordingSink::default());
    let dir = std::env::temp_dir().join(format!(
        "acp-service-strict-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let adapter = Arc::new(SpawnSpecAdapter::new(
        HarnessId::new("other").unwrap(),
        HarnessCommand {
            program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
            env: vec![
                (
                    "FAKE_ACP_RESPONSE_GATE".into(),
                    dir.join("response").display().to_string(),
                ),
                ("FAKE_ACP_ECHO_USER".into(), "1".into()),
            ],
            ..Default::default()
        },
        LaunchCtx::default(),
    ));
    adapter.open_session().await.unwrap();
    let agent = Arc::new(Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(output.clone()),
    ));
    let session = SessionId("s_original".into());
    agent.bind_session(session.clone(), "agent", "default", adapter.clone(), false);
    let accepted = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"clientMessageId":"original-id","text":"input","custom":{"preserve":true}}),
    };
    let original = serde_json::to_value(&accepted).unwrap();
    let observed_session = session.clone();
    let task_agent = agent.clone();
    let task_sink = acceptance.clone();
    let send = tokio::spawn(async move {
        task_agent
            .prompt_observed(&session, "input".into(), task_sink, accepted)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !dir.join("response.entered").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        !send.is_finished(),
        "spawned relay is not a strict completion receipt"
    );
    assert!(acceptance.recorded.events().is_empty());
    assert!(output.events().is_empty());
    assert_eq!(agent.active_turn_sessions(), vec![observed_session.clone()]);
    std::fs::write(dir.join("response.release"), b"release").unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        acceptance.entered.notified(),
    )
    .await
    .expect("the supplied acceptance sink must be awaited");
    assert!(!send.is_finished());
    assert!(
        agent.active_turn_sessions().is_empty(),
        "completed protocol work must not stay active behind a presentation sink"
    );
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        agent.wait_for_turn_completion(&observed_session),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.events().is_empty(),
        "retained output cannot pass a blocked acceptance sink"
    );
    acceptance.release.notify_one();
    send.await.unwrap().unwrap();
    let accepted = acceptance.recorded.events();
    assert_eq!(accepted.len(), 1);
    assert_eq!(serde_json::to_value(&accepted[0]).unwrap(), original);
    let kinds = output
        .events()
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                session_id, kind, ..
            } => {
                assert_eq!(session_id.0, "s_original");
                Some(*kind)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::Thinking,
            AgentUpdateKind::Text,
            AgentUpdateKind::Text,
            AgentUpdateKind::Plan,
            AgentUpdateKind::TurnEnd
        ]
    );
    assert!(agent.active_turn_sessions().is_empty());
    adapter.kill().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn strict_observed_default_is_unsupported_without_legacy_injection_or_events() {
    let output = RecordingSink::default();
    let acceptance = RecordingSink::default();
    let adapter = Arc::new(CompactAdapter::default());
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(output.clone()),
    );
    let session = SessionId("unsupported".into());
    agent.bind_session(session.clone(), "agent", "default", adapter.clone(), false);
    let error = agent
        .prompt_observed(
            &session,
            "input".into(),
            Arc::new(acceptance.clone()),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text":"input"}),
            },
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("not supported"));
    assert_eq!(adapter.calls.load(Ordering::SeqCst), 0);
    assert!(acceptance.events().is_empty());
    assert!(output.events().is_empty());
    assert!(agent.active_turn_sessions().is_empty());
}

#[tokio::test]
async fn strict_completed_call_does_not_hold_activity_on_output_or_clear_overlapping_call() {
    let output = Arc::new(GatedRecordingSink::default());
    let acceptance = RecordingSink::default();
    let adapter = Arc::new(BlockingAdapter::default());
    let agent = Arc::new(Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        output.clone(),
    ));
    let session = SessionId("overlap".into());
    agent.bind_session(session.clone(), "agent", "default", adapter.clone(), false);
    let send = |id: &'static str| {
        let agent = agent.clone();
        let session = session.clone();
        let acceptance = acceptance.clone();
        tokio::spawn(async move {
            agent
                .prompt_observed(
                    &session,
                    id.into(),
                    Arc::new(acceptance),
                    WsEvent::AgentUpdate {
                        session_id: session.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: serde_json::json!({"clientMessageId":id}),
                    },
                )
                .await
        })
    };
    let first = send("first");
    adapter.started.acquire().await.unwrap().forget();
    let second = send("second");
    adapter.started.acquire().await.unwrap().forget();
    adapter.release.add_permits(1);
    output.entered.notified().await;
    assert!(!first.is_finished());
    assert!(!second.is_finished());
    assert_eq!(acceptance.events().len(), 1);
    assert_eq!(
        agent.active_turn_sessions(),
        vec![session.clone()],
        "ending the first guard must preserve the second unfinished protocol call"
    );
    // Release first retained output, then its completion, while second protocol work stays held.
    output.release.notify_one();
    output.entered.notified().await;
    output.release.notify_one();
    first.await.unwrap().unwrap();
    assert_eq!(agent.active_turn_sessions(), vec![session.clone()]);
    adapter.release.add_permits(1);
    output.entered.notified().await;
    assert!(agent.active_turn_sessions().is_empty());
    agent.wait_for_turn_completion(&session).await.unwrap();
    assert!(
        !second.is_finished(),
        "completed protocol work still waits for ordered output publication"
    );
    output.release.notify_one();
    output.entered.notified().await;
    output.release.notify_one();
    second.await.unwrap().unwrap();
    assert_eq!(acceptance.events().len(), 2);
    assert_eq!(output.recorded.events().len(), 4);
}

#[tokio::test]
async fn strict_observed_hermes_private_queue_ack_with_unrelated_output_is_not_success() {
    use nexus_agent::adapter::{
        engine::{HarnessCommand, LaunchCtx},
        SpawnSpecAdapter,
    };
    let adapter = Arc::new(SpawnSpecAdapter::new(
        HarnessId::new("hermes").unwrap(),
        HarnessCommand {
            program: env!("CARGO_BIN_EXE_fake_acp_agent").into(),
            env: vec![
                ("FAKE_ACP_HERMES_QUEUE_PROMOTE_MS".into(), "60000".into()),
                ("FAKE_ACP_HERMES_QUEUE_UNRELATED_TEXT".into(), "1".into()),
            ],
            ..Default::default()
        },
        LaunchCtx::default(),
    ));
    adapter.open_session().await.unwrap();
    let output = RecordingSink::default();
    let acceptance = RecordingSink::default();
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(output.clone()),
    );
    let session = SessionId("s_hermes_queue".into());
    agent.bind_session(session.clone(), "agent", "default", adapter.clone(), false);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        agent.prompt_observed(
            &session,
            "new prompt".into(),
            Arc::new(acceptance.clone()),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text":"new prompt"}),
            },
        ),
    )
    .await
    .expect("strict mode must reject private queue ACK without awaiting promotion");
    adapter.kill().await;
    assert!(
        result.is_err(),
        "unrelated model output cannot turn a private queue ACK into completion"
    );
    assert!(acceptance.events().is_empty());
    assert!(output.events().is_empty());
    assert!(adapter.stream_updates().await.unwrap().is_empty());
}

#[tokio::test]
async fn strict_observed_failure_emits_neither_acceptance_nor_successful_completion() {
    let (agent, mock, output, session) = agent_with_bound_mock();
    mock.script_updates(vec!["must remain hidden"]);
    mock.fail_inject_provider_limit(AdapterProviderLimit {
        harness: HarnessId::new("claude").unwrap(),
        reason: ProviderLimitReason::RateLimit,
        reset_hint: None,
        provider: None,
        model: None,
        source: "test.strict.failure".into(),
    });
    let acceptance = RecordingSink::default();
    let error = agent
        .prompt_observed(
            &session,
            "input".into(),
            Arc::new(acceptance.clone()),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text":"input"}),
            },
        )
        .await;
    assert!(error.is_err());
    assert!(acceptance.events().is_empty());
    assert!(output.events().is_empty());
}

#[tokio::test]
async fn observed_prompt_emits_initial_prompt_before_reply_stream() {
    let (agent, mock, sink, session) = agent_with_bound_mock();
    mock.script_events(vec![StreamEvent::text("boot acknowledged")]);
    let accepted_event = WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": "You are alpha.",
            "source": "initial_prompt",
            "clientMessageId": "initial-prompt:r_alpha",
            "runtimeId": "r_alpha",
            "harness": "codex",
        }),
    };

    agent
        .prompt_observed(
            &session,
            "You are alpha.".to_string(),
            Arc::new(sink.clone()),
            accepted_event,
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let events = sink.events();
    let user_inputs: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::UserInput,
                data,
                ..
            } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_inputs.len(),
        1,
        "observed prompt must not emit both a direct-drive echo and an accepted event"
    );
    assert_eq!(user_inputs[0]["source"], "initial_prompt");
    assert_eq!(user_inputs[0]["clientMessageId"], "initial-prompt:r_alpha");

    let kinds: Vec<AgentUpdateKind> = events
        .into_iter()
        .filter_map(|event| match event {
            WsEvent::AgentUpdate { kind, .. } => Some(kind),
            _ => None,
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            AgentUpdateKind::UserInput,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ],
        "accepted initial prompt must precede assistant output and turn_end"
    );
}

#[tokio::test]
async fn prompt_direct_drive_emits_exactly_one_user_input() {
    let (agent, _mock, sink, session) = agent_with_bound_mock();

    agent
        .prompt(&session, "hello from operator".into())
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let all = sink.events();
    let user_inputs = all
        .iter()
        .filter(|e| {
            matches!(e, WsEvent::AgentUpdate { session_id, kind, .. }
                if *session_id == session && *kind == AgentUpdateKind::UserInput)
        })
        .count();
    assert_eq!(
        user_inputs, 1,
        "direct-drive prompt must emit exactly one user_input"
    );

    let input_event = all.iter().find(
        |e| matches!(e, WsEvent::AgentUpdate { kind, .. } if *kind == AgentUpdateKind::UserInput),
    );
    if let Some(WsEvent::AgentUpdate { data, .. }) = input_event {
        assert_eq!(data["text"], "hello from operator");
    }
}

#[test]
fn is_harness_alive_returns_some_true_for_live_session() {
    let (agent, _mock, _sink, session) = agent_with_bound_mock();

    assert_eq!(
        agent.is_harness_alive(&session),
        Some(true),
        "is_harness_alive must return Some(true) for a live ACP session"
    );
}

#[test]
fn is_harness_alive_returns_some_false_for_unknown_session() {
    let (agent, _mock, _sink, _session) = agent_with_bound_mock();
    let unknown = SessionId("s_unknown_xyz".into());

    assert_eq!(
        agent.is_harness_alive(&unknown),
        Some(false),
        "is_harness_alive must return Some(false) for an unknown/unbound session"
    );
}

#[test]
fn is_harness_alive_returns_some_false_for_errored_session() {
    let registry = AdapterRegistry::with_builtins();
    let sink = RecordingSink::default();
    let agent = Agent::new(registry, Arc::new(StubIdentity), Arc::new(sink));
    let mock = MockAdapter::new();
    let session = SessionId("s_errored".into());

    agent.bind_session(
        session.clone(),
        "errored_agent",
        "demo",
        Arc::new(mock),
        true,
    );

    assert_eq!(
        agent.is_harness_alive(&session),
        Some(false),
        "is_harness_alive must return Some(false) for an errored ACP session"
    );
    assert_eq!(
        agent.native_owner_alive(&session),
        Some(true),
        "errored readiness is not proof that the retained native process exited"
    );
    assert_eq!(agent.native_owner_alive(&SessionId("absent".into())), None);
}

/// A live-relay adapter that streams one model event for the turn, then holds the turn open
/// until released.
struct FirstModelEventAdapter {
    settles_early: bool,
    stream_model_event: bool,
    /// Stream non-model updates (advertised commands, a compaction notice) before anything else.
    stream_noise_first: bool,
    release: tokio::sync::Semaphore,
}

#[async_trait]
impl Adapter for FirstModelEventAdapter {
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
        self.settles_early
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
        if let Some(event) = accepted_event {
            let _ = tx.send(event);
        }
        if self.stream_noise_first {
            let _ = tx.send(StreamEvent {
                kind: AgentUpdateKind::Commands,
                data: serde_json::json!({"commands": [{"name": "review", "description": "x"}]}),
            });
            let _ = tx.send(StreamEvent {
                kind: AgentUpdateKind::Compaction,
                data: serde_json::json!({"operationId": "c1", "phase": "started"}),
            });
        }
        if self.stream_model_event {
            let _ = tx.send(StreamEvent::text("working on it"));
        }
        self.release
            .acquire()
            .await
            .expect("release semaphore remains open")
            .forget();
        Ok(nexus_contracts::BusTurnOutcome::Completed)
    }
}

fn observed_accepted(session: &SessionId) -> WsEvent {
    WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({"text": "bus input"}),
    }
}

/// T-539: durable bus input on a headless ACP session settles at the turn's first model event,
/// not at turn completion; the turn stays observably active until it ends.
#[tokio::test]
async fn acp_bus_settles_at_first_model_event_and_the_turn_stays_active() {
    let sink = RecordingSink::default();
    let agent = Agent::new(
        AdapterRegistry::with_builtins(),
        Arc::new(StubIdentity),
        Arc::new(sink.clone()),
    );
    let adapter = Arc::new(FirstModelEventAdapter {
        settles_early: true,
        stream_model_event: true,
        stream_noise_first: false,
        release: tokio::sync::Semaphore::new(0),
    });
    let session = SessionId("s_acp_first_model_event".into());
    agent.bind_session(session.clone(), "acp-early", "demo", adapter.clone(), false);
    assert_eq!(
        agent.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue,
        "headless ACP service owns the queue; it never types into a native TUI composer",
    );
    assert!(!agent.accepts_prompt_while_busy(&session));
    assert_eq!(
        agent.steer_capability(&session),
        nexus_contracts::SteerCapability::None,
        "ordinary ACP mail must not acquire interrupt-and-send from a headed adapter",
    );

    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        agent.inject_turn_observed(
            &session,
            &batch(vec![dm("ana", Kind::Agent, "hello")], vec![]),
            Arc::new(sink.clone()),
            observed_accepted(&session),
        ),
    )
    .await
    .expect("settles before turn completion")
    .expect("delivered");
    assert_eq!(agent.active_turn_sessions(), vec![session.clone()]);
    assert_eq!(
        agent.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue,
        "a first-model-event receipt does not convert the still-active main turn into native queue admission",
    );
    assert!(!agent.accepts_prompt_while_busy(&session));
    assert!(!sink.events().iter().any(|event| matches!(
        event,
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::TurnEnd,
            ..
        }
    )));

    adapter.release.add_permits(1);
    agent.wait_for_turn_completion(&session).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !agent.active_turn_sessions().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the turn ends once the adapter completes it");
}

/// Without a model event (or for an adapter whose stream can carry another turn's output) bus
/// input keeps the completion-bound settlement.
#[tokio::test]
async fn acp_bus_without_a_model_event_settles_at_completion() {
    // P1-5: advertised commands or a compaction notice before the model saw the prompt are not
    // its receipt.
    for (settles_early, stream_model_event, stream_noise_first) in [
        (true, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        let sink = RecordingSink::default();
        let agent = Agent::new(
            AdapterRegistry::with_builtins(),
            Arc::new(StubIdentity),
            Arc::new(sink.clone()),
        );
        let adapter = Arc::new(FirstModelEventAdapter {
            settles_early,
            stream_model_event,
            stream_noise_first,
            release: tokio::sync::Semaphore::new(0),
        });
        let session = SessionId("s_acp_completion_bound".into());
        agent.bind_session(session.clone(), "acp-late", "demo", adapter.clone(), false);
        let turn = tokio::spawn({
            let agent = agent.clone();
            let session = session.clone();
            let sink = sink.clone();
            async move {
                agent
                    .inject_turn_observed(
                        &session,
                        &batch(vec![dm("ana", Kind::Agent, "hello")], vec![]),
                        Arc::new(sink),
                        observed_accepted(&session),
                    )
                    .await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!turn.is_finished());
        adapter.release.add_permits(1);
        turn.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn recovery_cleanup_evidence_requires_exact_native_owner_to_be_absent() {
    struct CleanupProbe {
        alive: std::sync::atomic::AtomicBool,
        refuse_cleanup: bool,
    }
    #[async_trait]
    impl Adapter for CleanupProbe {
        async fn open_session(&self) -> Result<(), NexusError> {
            self.alive.store(true, Ordering::SeqCst);
            Err(NexusError::Adapter("native open rejected".into()))
        }
        async fn resume(&self, _: &str) -> Result<(), NexusError> {
            self.open_session().await
        }
        async fn inject(&self, _: String) -> Result<(), AdapterInjectError> {
            panic!("cleanup cannot inject")
        }
        async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
            Ok(Vec::new())
        }
        async fn kill(&self) {
            if !self.refuse_cleanup {
                self.alive.store(false, Ordering::SeqCst);
            }
        }
        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
    }
    for refuse_cleanup in [false, true] {
        let adapter = Arc::new(CleanupProbe {
            alive: std::sync::atomic::AtomicBool::new(false),
            refuse_cleanup,
        });
        let mut registry = AdapterRegistry::new();
        let owned = adapter.clone();
        let kind = HarnessId::new("other").unwrap();
        registry.register(&kind, Arc::new(move |_| owned.clone() as Arc<dyn Adapter>));
        let sink = RecordingSink::default();
        let agent = Agent::new(registry, Arc::new(StubIdentity), Arc::new(sink.clone()));
        let session = SessionId("s_cleanup_evidence".into());
        let result = agent
            .spawn_unpublished_session_with_cleanup_evidence(
                session.clone(),
                "cleanup",
                "demo",
                agent.prepare_adapter(&kind).unwrap(),
                None,
                Vec::new(),
                Some("native-root"),
                None,
                None,
                nexus_agent::service::AcpResumeFallback::RefuseFreshSession,
                None,
                None,
                Vec::new(),
                None,
            )
            .await;
        let failure = match result {
            Err(failure) => failure,
            Ok(_) => panic!("open must fail"),
        };
        assert_eq!(failure.native_owner_absent, !refuse_cleanup);
        assert_eq!(
            agent.native_owner_alive(&session),
            None,
            "unpublished failures must not install a binding"
        );
        assert!(
            sink.events().is_empty(),
            "cleanup must create no native input or turn events"
        );
    }
}
