use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

use nexus_common::{Config, HookGatewayMode};
use nexus_contracts::{
    AgentTurnExecutionPort, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, InterruptRequest,
    Kind, Locality, NexusBatch, NotifySendRequest, NotifyTarget, PortResult, PromptRequest,
    RegisterRequest, RemoveRequest, RemoveResponse, SessionId, SpawnRequest, SpawnResponse,
    SteerRequest, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{
    Agents, CommandIntents, DaemonState, InboxSubscriptions, NewAgent, NewCommandIntent,
    NewInboxSubscription, NewSession, Sessions,
};
use nexus_store::{DaemonStore, Store};

use super::*;

struct FirstPromptHangs {
    calls: AtomicUsize,
}

#[derive(Default)]
struct PromptDispatchBarrier {
    calls: AtomicUsize,
    entered: Notify,
    release: Notify,
}

#[derive(Default)]
struct FireAndForgetPromptBarrier {
    active: AtomicBool,
    native_queue: bool,
    calls: AtomicUsize,
    session: Mutex<Option<SessionId>>,
    prompt_entered: Notify,
    wait_entered: Notify,
    release: Notify,
}

#[derive(Default)]
struct InterruptSpy {
    calls: AtomicUsize,
    stop_modes: Mutex<Vec<nexus_contracts::ports::StopMode>>,
}

#[derive(Default)]
struct SteerDispatchSpy {
    calls: AtomicUsize,
}

#[derive(Default)]
struct ExactDispatchSpy {
    calls: Mutex<Vec<(String, SessionId)>>,
    probes: AtomicUsize,
    prompt_error: Option<ContractError>,
    steer_error: Option<ContractError>,
    compact_results: Mutex<std::collections::VecDeque<PortResult<()>>>,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for ExactDispatchSpy {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("no bus delivery")
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("exact dispatch cannot revive")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("no removal")
    }
    fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        Some(true)
    }
    async fn prompt(&self, recipient: &SessionId, _: String) -> PortResult<()> {
        self.calls
            .lock()
            .unwrap()
            .push(("prompt".into(), recipient.clone()));
        self.prompt_error.clone().map_or(Ok(()), Err)
    }
    async fn steer_observed(
        &self,
        recipient: &SessionId,
        _: String,
        _: Arc<dyn nexus_contracts::EventSink>,
        _: nexus_contracts::WsEvent,
    ) -> PortResult<nexus_contracts::SteerResponse> {
        self.calls
            .lock()
            .unwrap()
            .push(("steer".into(), recipient.clone()));
        if let Some(error) = &self.steer_error {
            return Err(error.clone());
        }
        Ok(
            serde_json::from_value(serde_json::json!({"accepted":true,"delivery":"steered"}))
                .unwrap(),
        )
    }
    async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        self.calls
            .lock()
            .unwrap()
            .push(("interrupt".into(), recipient.clone()));
        Ok(())
    }
    async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        self.calls
            .lock()
            .unwrap()
            .push(("compact".into(), recipient.clone()));
        if let Some(result) = self.compact_results.lock().unwrap().pop_front() {
            return result;
        }
        Ok(())
    }
}

async fn bind_exact_test_runtime(state: &AppState, session: &str) {
    let sessions = Sessions::new(&state.store);
    sessions
        .create(NewSession {
            session_id: SessionId(session.into()),
            name: Some(format!("target {session}")),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "metadata".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    sessions
        .set_agent_id(&SessionId(session.into()), "a_exact")
        .await
        .unwrap();
    nexus_store::repos::AgentRuntimes::new(&state.store)
        .create(nexus_store::repos::NewAgentRuntime {
            runtime_id: session.into(),
            agent_id: "a_exact".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

async fn exact_test_agent(state: &AppState) {
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_exact".into(),
            project: "metadata".into(),
            name: Some("exact target".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn retained_model_controls_cannot_reach_headed_harness_but_headless_steer_remains_text() {
    let exec = Arc::new(ExactDispatchSpy::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_model"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_model").await;
    let repo = CommandIntents::new(&state.store);
    for (id, kind, headless) in [
        ("retained", command_kinds::harness::PROMPT, false),
        ("promoted", command_kinds::harness::STEER, false),
        ("unbound-name", command_kinds::harness::STEER, false),
        ("headless", command_kinds::harness::STEER, true),
        ("stopped-id", command_kinds::harness::STEER, false),
    ] {
        if headless {
            Sessions::new(&state.store)
                .set_transport(&SessionId("s_model".into()), "acp")
                .await
                .unwrap();
        }
        let mut row = prompt_intent(id, &operator, "operator", "ck_model", "/model new", 1);
        row.kind = kind.into();
        row.request_json = serde_json::json!({"name":"target", "agentId":"a_exact",
            "expectedSessionId":"s_model", "text":"/model new"})
        .to_string();
        if id == "unbound-name" {
            row.request_json =
                serde_json::json!({"name":"target s_model", "text":"/model new"}).to_string();
        }
        if id == "stopped-id" {
            // The ordinary revive path rejects an unnamed PTY before looking for a supervisor.
            // The control route must reject the text instead, without reaching that path.
            state
                .store
                .conn
                .execute(
                    "UPDATE sessions SET name=NULL, transport='pty' WHERE session_id='s_model'",
                    (),
                )
                .await
                .unwrap();
            nexus_store::repos::AgentRuntimes::new(&state.store)
                .stop("s_model")
                .await
                .unwrap();
            row.request_json =
                serde_json::json!({"name":"ignored", "agentId":"a_exact", "text":"/model new"})
                    .to_string();
        }
        repo.insert_pending(row).await.unwrap();
        assert!(process_next(&state).await.unwrap());
        let row = repo.get(id).await.unwrap().unwrap();
        assert_eq!(row.status, if headless { "done" } else { "error" });
        if !headless {
            assert_eq!(
                exec.probes.load(Ordering::SeqCst),
                0,
                "model control must never probe or revive a headed target"
            );
            assert!(row
                .error_json
                .unwrap()
                .contains("exact session configuration"));
        }
    }
    assert_eq!(
        *exec.calls.lock().unwrap(),
        vec![("steer".into(), SessionId("s_model".into()))]
    );
}

#[tokio::test]
async fn exact_durable_dispatch_rejects_original_session_after_real_same_agent_rebind() {
    for (method, kind) in [
        ("prompt", command_kinds::harness::PROMPT),
        ("steer", command_kinds::harness::STEER),
        ("interrupt", command_kinds::harness::INTERRUPT),
        ("compact", command_kinds::harness::COMPACT),
    ] {
        let exec = Arc::new(ExactDispatchSpy::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        let operator = state
            .identity
            .register(human_register("operator", "ck_exact"))
            .await
            .unwrap();
        exact_test_agent(&state).await;
        bind_exact_test_runtime(&state, "s_original").await;
        let mut old = prompt_intent("cmd_exact_old", &operator, "operator", "ck_exact", "old", 1);
        old.kind = kind.into();
        old.request_json = serde_json::json!({"agentId":"a_exact", "expectedSessionId":"s_original", "name":"not routing authority", "text":"old", "clientMessageId":"client_exact_old"}).to_string();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(old).await.unwrap();
        bind_exact_test_runtime(&state, "s_current").await;
        let _ = process_next(&state).await.unwrap();
        let old = repo.get("cmd_exact_old").await.unwrap().unwrap();
        assert_eq!(old.status, "error", "{method}: {old:?}");
        assert!(
            exec.calls.lock().unwrap().is_empty(),
            "old durable row must not reach the replacement harness"
        );
        assert_eq!(
            exec.probes.load(Ordering::SeqCst),
            0,
            "exact resolution must bypass ensure_alive"
        );

        let mut current = prompt_intent(
            "cmd_exact_current",
            &operator,
            "operator",
            "ck_exact",
            "current",
            2,
        );
        current.kind = kind.into();
        current.request_json = serde_json::json!({"agentId":"a_exact", "expectedSessionId":"s_current", "name":"ignored", "text":"current"}).to_string();
        repo.insert_pending(current).await.unwrap();
        assert!(process_next(&state).await.unwrap());
        let current = repo.get("cmd_exact_current").await.unwrap().unwrap();
        assert_eq!(current.status, "done", "{method}: {current:?}");
        let result: serde_json::Value =
            serde_json::from_str(current.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["sessionId"], "s_current");
        assert_eq!(
            *exec.calls.lock().unwrap(),
            vec![(method.into(), SessionId("s_current".into()))]
        );
        assert_eq!(exec.probes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn exact_redirect_paths_preserve_original_request_and_retry_identity_through_rebind() {
    for path in ["promote", "redirect", "already-steer"] {
        let exec = Arc::new(ExactDispatchSpy::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        let operator = state
            .identity
            .register(human_register("operator", "ck_exact_redirect"))
            .await
            .unwrap();
        exact_test_agent(&state).await;
        bind_exact_test_runtime(&state, "s_original").await;
        let mut intent = prompt_intent(
            "cmd_exact_redirect",
            &operator,
            "operator",
            "ck_exact_redirect",
            "redirect",
            1,
        );
        intent.request_json = r#"{ "name":"ignored", "agentId":"a_exact", "expectedSessionId":"s_original", "text":"redirect", "clientMessageId":"cm_exact_redirect" }"#.into();
        intent.idempotency_key = Some("cm_exact_redirect".into());
        if path == "already-steer" {
            intent.kind = command_kinds::harness::STEER.into();
        }
        let original = intent.clone();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(intent).await.unwrap();
        if path == "promote" {
            assert!(repo
                .promote_pending_prompt_to_steer("cmd_exact_redirect")
                .await
                .unwrap());
        } else if path == "redirect" {
            let request = serde_json::from_value(serde_json::json!({"agentId":"a_exact", "expectedSessionId":"s_original", "action":"redirect_now", "clientMutationId":"mut_exact_redirect", "commandId":"cmd_exact_redirect", "expectedRevision":1})).unwrap();
            assert_eq!(
                nexus_store::repos::CommandQueue::new(&state.store)
                    .mutate_with_capability(
                        "metadata",
                        &request,
                        2,
                        &[SessionId("s_original".into())],
                        Some(
                            &nexus_store::repos::command_queue::CapturedQueueCapability {
                                session_id: SessionId("s_original".into()),
                                steer_capability: nexus_contracts::SteerCapability::NativeSteer,
                            }
                        ),
                    )
                    .await
                    .unwrap()
                    .status,
                200
            );
        }
        let converted = repo.get("cmd_exact_redirect").await.unwrap().unwrap();
        assert_eq!(converted.kind, command_kinds::harness::STEER);
        assert_eq!(
            converted.request_json, original.request_json,
            "no JSON normalization during conversion"
        );
        let mut retry = original;
        retry.command_id = "cmd_retry_new_envelope".into();
        assert_eq!(
            repo.insert_pending_idempotent(retry).await.unwrap(),
            "cmd_exact_redirect"
        );
        bind_exact_test_runtime(&state, "s_current").await;
        let _ = process_next(&state).await.unwrap();
        assert_eq!(
            repo.get("cmd_exact_redirect")
                .await
                .unwrap()
                .unwrap()
                .status,
            "error",
            "{path}"
        );
        assert!(exec.calls.lock().unwrap().is_empty());
        assert_eq!(exec.probes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn exact_dispatch_rejects_absent_and_misowned_runtime_without_revive() {
    for state_kind in ["absent", "no-session", "misowned"] {
        let exec = Arc::new(ExactDispatchSpy::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        let operator = state
            .identity
            .register(human_register("operator", "ck_exact_absent"))
            .await
            .unwrap();
        exact_test_agent(&state).await;
        if state_kind != "absent" {
            bind_exact_test_runtime(&state, "s_original").await;
            if state_kind == "no-session" {
                state
                    .store
                    .conn
                    .execute("DELETE FROM sessions WHERE session_id = 's_original'", ())
                    .await
                    .unwrap();
            } else {
                state.store.conn.execute("UPDATE sessions SET agent_id = 'a_foreign' WHERE session_id = 's_original'", ()).await.unwrap();
            }
        }
        for (index, kind) in [
            command_kinds::harness::PROMPT,
            command_kinds::harness::STEER,
            command_kinds::harness::INTERRUPT,
        ]
        .into_iter()
        .enumerate()
        {
            let id = format!("cmd_exact_missing_{index}");
            let past_boot_wait =
                nexus_common::now() - state.boot_prompt_wait_window().as_millis() as i64 - 1_000;
            let mut intent = prompt_intent(
                &id,
                &operator,
                "operator",
                "ck_exact_absent",
                "must not revive",
                past_boot_wait,
            );
            intent.kind = kind.into();
            intent.request_json = serde_json::json!({"agentId":"a_exact", "expectedSessionId":"s_original", "name":"exact target", "text":"must not revive"}).to_string();
            CommandIntents::new(&state.store)
                .insert_pending(intent)
                .await
                .unwrap();
            assert!(process_next(&state).await.unwrap());
            assert_eq!(
                CommandIntents::new(&state.store)
                    .get(&id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                "error"
            );
        }
        assert!(exec.calls.lock().unwrap().is_empty());
        assert_eq!(exec.probes.load(Ordering::SeqCst), 0);
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for SteerDispatchSpy {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        panic!("steer must not fall back to bus injection")
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("steer test must not launch a harness")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("steer test must not remove a harness")
    }

    async fn steer_observed(
        &self,
        _recipient: &SessionId,
        _text: String,
        _events: Arc<dyn nexus_contracts::EventSink>,
        _accepted_event: nexus_contracts::WsEvent,
    ) -> PortResult<nexus_contracts::SteerResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(nexus_contracts::SteerResponse {
            session_id: None,
            accepted: true,
            delivery: nexus_contracts::SteerDelivery::Steered,
            turn_id: Some("native-steer-ack".into()),
        })
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for InterruptSpy {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("interrupt command test does not launch harnesses")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("interrupt command test does not remove harnesses")
    }

    async fn interrupt_active_turn(&self, _recipient: &SessionId) -> PortResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn stop_active_turn(
        &self,
        recipient: &SessionId,
        mode: nexus_contracts::ports::StopMode,
    ) -> PortResult<()> {
        self.stop_modes.lock().unwrap().push(mode);
        self.interrupt_active_turn(recipient).await
    }
}

#[derive(Default)]
struct LivenessProbeSpy {
    probes: AtomicUsize,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for LivenessProbeSpy {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("notification preflight test does not launch harnesses")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("notification preflight test does not remove harnesses")
    }

    fn is_harness_alive(&self, _recipient: &SessionId) -> Option<bool> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        Some(false)
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for FirstPromptHangs {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("command-worker timeout tests do not launch harnesses")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("command-worker timeout tests do not remove harnesses")
    }

    async fn prompt(&self, _recipient: &SessionId, _text: String) -> PortResult<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for PromptDispatchBarrier {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("command-worker shutdown tests do not launch harnesses")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("command-worker shutdown tests do not remove harnesses")
    }

    async fn prompt(&self, _recipient: &SessionId, _text: String) -> PortResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }

    async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        self.prompt(recipient, "/compact".into()).await
    }

    async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        _: Arc<dyn nexus_contracts::EventSink>,
        _: nexus_contracts::WsEvent,
    ) -> PortResult<nexus_contracts::SteerResponse> {
        self.prompt(recipient, text).await?;
        Ok(nexus_contracts::SteerResponse {
            session_id: None,
            accepted: true,
            delivery: nexus_contracts::SteerDelivery::Steered,
            turn_id: Some("recorded-native-input".into()),
        })
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for FireAndForgetPromptBarrier {
    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.native_queue && self.session.lock().unwrap().as_ref() == Some(recipient)
    }
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("command-worker shutdown tests do not launch harnesses")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("command-worker shutdown tests do not remove harnesses")
    }

    async fn prompt(&self, recipient: &SessionId, _text: String) -> PortResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.session.lock().unwrap() = Some(recipient.clone());
        self.active.store(true, Ordering::SeqCst);
        self.prompt_entered.notify_one();
        Ok(())
    }

    fn active_turn_sessions(&self) -> Vec<SessionId> {
        if !self.active.load(Ordering::SeqCst) {
            return Vec::new();
        }
        self.session.lock().unwrap().clone().into_iter().collect()
    }

    async fn wait_for_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        assert_eq!(self.session.lock().unwrap().as_ref(), Some(recipient));
        self.wait_entered.notify_one();
        self.release.notified().await;
        self.active.store(false, Ordering::SeqCst);
        Ok(())
    }
}

async fn test_state_with_turn_exec(turn_exec: Arc<dyn AgentTurnExecutionPort>) -> AppState {
    let mut config = Config::default();
    config.revive_on_startup = false;
    test_state_with_config(config, turn_exec).await
}

async fn test_state_with_config(
    config: Config,
    turn_exec: Arc<dyn AgentTurnExecutionPort>,
) -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    AppState::wire_with_turn_exec(store, &config, turn_exec)
}

async fn test_state() -> AppState {
    test_state_with_turn_exec(Arc::new(FirstPromptHangs {
        calls: AtomicUsize::new(0),
    }))
    .await
}

#[tokio::test]
async fn verified_notification_rejects_an_ambiguous_recipient_before_delivery_side_effects() {
    let state = test_state().await;
    state
        .store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();
    for (session_id, project, created_at) in
        [("s_notify_one", "one", 1_i64), ("s_notify_two", "two", 2)]
    {
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(session_id.into()),
                name: Some("ambiguous-notify-target".into()),
                agent: Some("other".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_{session_id}")),
                client_key: Some(format!("ck_{session_id}")),
                cwd: None,
                project: project.into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET created_at = ?2 WHERE session_id = ?1",
                libsql::params![session_id, created_at],
            )
            .await
            .unwrap();
    }
    InboxSubscriptions::new(&state.store)
        .upsert_active(NewInboxSubscription {
            subscription_id: "sub_notify_one".into(),
            project: "one".into(),
            caller_name: "ambiguous-notify-target".into(),
            caller_session_id: "s_notify_one".into(),
            caller_agent_id: None,
            caller_client_key: Some("ck_s_notify_one".into()),
            timeout_ms: None,
            max: None,
            created_at: 3,
        })
        .await
        .unwrap();

    let error = drive_verified_notification_routes(
        &state,
        &nexus_contracts::NotifyRequest {
            source: "test".into(),
            topic: None,
            payload: serde_json::json!({"ok": true}),
        },
        "notify-ambiguous",
        &["ambiguous-notify-target".into()],
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, nexus_contracts::codes::INVALID_PARAMS);
    assert!(error.message.contains("multiple legacy identities"));
    assert!(InboxSubscriptions::new(&state.store)
        .has_active_for_session("s_notify_one")
        .await
        .unwrap());
}

#[tokio::test]
async fn notification_send_resolves_a_name_before_installing_any_runtime_hold() {
    let agent = Arc::new(LivenessProbeSpy::default());
    let state = test_state_with_turn_exec(agent.clone()).await;
    let caller = state
        .identity
        .register(human_register("operator", "ck_notify_preflight"))
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    state
        .store
        .conn
        .execute("DROP INDEX idx_sessions_name", ())
        .await
        .unwrap();

    let sessions = Sessions::new(&state.store);
    for (index, project) in [(1, "one"), (2, "two")] {
        let agent_id = format!("a_ambiguous_notify_{index}");
        let session_id = SessionId(format!("s_ambiguous_notify_{index}"));
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: agent_id.clone(),
                project: project.into(),
                name: Some("ambiguous-notify-hold".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        sessions
            .create(NewSession {
                session_id: session_id.clone(),
                name: Some("ambiguous-notify-hold".into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_ambiguous_notify_{index}")),
                client_key: Some(format!("ck_ambiguous_notify_{index}")),
                cwd: None,
                project: project.into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        sessions.set_agent_id(&session_id, &agent_id).await.unwrap();
    }

    let request = NotifySendRequest {
        target: NotifyTarget::Name {
            name: "ambiguous-notify-hold".into(),
        },
        source: Some("operator".into()),
        body: "must fail before hold".into(),
        idempotency_key: Some("notify:preflight-before-hold".into()),
        quiet: false,
    };
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_notify_preflight_before_hold".into(),
            kind: command_kinds::notification::SEND.into(),
            project: "metadata-only".into(),
            caller_name: "operator".into(),
            caller_session_id: Some(caller.session_id.0.clone()),
            caller_agent_id: None,
            caller_runtime_id: Some(caller.session_id.0.clone()),
            caller_client_key: Some("ck_notify_preflight".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: request.idempotency_key.clone(),
            request_json: serde_json::to_string(&request).unwrap(),
            created_at: 1,
        })
        .await
        .unwrap();

    assert!(process_next(&state).await.unwrap());
    let command = CommandIntents::new(&state.store)
        .get("cmd_notify_preflight_before_hold")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(command.status, "error");
    assert!(command.error_json.unwrap().contains("ambiguous"));
    assert_eq!(
        agent.probes.load(Ordering::SeqCst),
        0,
        "resolution failure must happen before the runtime-hold liveness boundary"
    );
    let mut counts = state
        .store
        .conn
        .query(
            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM in_flight)",
            (),
        )
        .await
        .unwrap();
    let row = counts.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
}

#[tokio::test]
async fn notification_hook_rejection_leaves_the_target_lifecycle_untouched() {
    let agent = Arc::new(LivenessProbeSpy::default());
    let mut config = Config::default();
    config.hook_gateway_mode = HookGatewayMode::Required;
    let state = test_state_with_config(config, agent.clone()).await;
    let caller = state
        .identity
        .register(human_register("operator", "ck_notify_hook_reject"))
        .await
        .unwrap();
    let agent_id = "a_notify_hook_target";
    let session_id = SessionId("s_notify_hook_target".into());
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some("notify-hook-target".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some("notify-hook-target".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_notify_hook_target".into()),
            client_key: Some("ck_notify_hook_target".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&session_id, agent_id)
        .await
        .unwrap();

    let request = NotifySendRequest {
        target: NotifyTarget::Agent {
            agent_id: nexus_contracts::AgentId(agent_id.into()),
        },
        source: Some("operator".into()),
        body: "must reject before lifecycle hold".into(),
        idempotency_key: Some("notify:hook-reject-before-hold".into()),
        quiet: false,
    };
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_notify_hook_reject_before_hold".into(),
            kind: command_kinds::notification::SEND.into(),
            project: "metadata-only".into(),
            caller_name: "operator".into(),
            caller_session_id: Some(caller.session_id.0.clone()),
            caller_agent_id: None,
            caller_runtime_id: Some(caller.session_id.0.clone()),
            caller_client_key: Some("ck_notify_hook_reject".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: request.idempotency_key.clone(),
            request_json: serde_json::to_string(&request).unwrap(),
            created_at: 1,
        })
        .await
        .unwrap();

    assert!(process_next(&state).await.unwrap());
    let command = CommandIntents::new(&state.store)
        .get("cmd_notify_hook_reject_before_hold")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(command.status, "error");
    assert!(command
        .error_json
        .unwrap()
        .contains("hook-capable Gateway is unavailable"));
    assert_eq!(
        agent.probes.load(Ordering::SeqCst),
        0,
        "hook rejection must happen before the runtime-hold liveness boundary"
    );
    let mut counts = state
        .store
        .conn
        .query(
            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM in_flight)",
            (),
        )
        .await
        .unwrap();
    let row = counts.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
}

fn human_register(name: &str, client_key: &str) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Admin,
        kind: Some(Kind::Human),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

fn prompt_intent(
    id: &str,
    caller: &nexus_contracts::RegisterResponse,
    caller_name: &str,
    caller_client_key: &str,
    text: &str,
    created_at: i64,
) -> NewCommandIntent {
    // Small synthetic timestamps (1, 2, 3...) express relative ordering rather than 1970 epoch;
    // anchor them near `now()` so prompt/steer DLQ TTL sweeps do not expire active test intents.
    let created_at = if (1..1_000_000_000_000).contains(&created_at) {
        nexus_common::now() - 10_000 + created_at
    } else {
        created_at
    };
    NewCommandIntent {
        command_id: id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "default".into(),
        caller_name: caller_name.into(),
        caller_session_id: Some(caller.session_id.0.clone()),
        caller_agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(caller.session_id.0.clone()),
        caller_client_key: Some(caller_client_key.into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::to_string(&PromptRequest {
            expected_session_id: None,
            agent_id: None,
            name: "Target Human".into(),
            text: text.into(),
            client_message_id: None,
        })
        .unwrap(),
        created_at,
    }
}

fn steer_intent(
    id: &str,
    caller: &nexus_contracts::RegisterResponse,
    caller_name: &str,
    caller_client_key: &str,
    created_at: i64,
) -> NewCommandIntent {
    let mut intent = prompt_intent(
        id,
        caller,
        caller_name,
        caller_client_key,
        "steer now",
        created_at,
    );
    intent.kind = command_kinds::harness::STEER.into();
    intent.request_json = serde_json::to_string(&SteerRequest {
        expected_session_id: None,
        agent_id: None,
        name: "Target Human".into(),
        text: "steer now".into(),
        client_message_id: Some("steer:1".into()),
    })
    .unwrap();
    intent
}

#[tokio::test]
async fn harness_prompt_claim_lease_outlives_execution_timeout() {
    let exec = Arc::new(FirstPromptHangs {
        calls: AtomicUsize::new(0),
    });
    let state = test_state_with_turn_exec(exec).await;
    let alex = state
        .identity
        .register(human_register("Alex Morgan", "ck_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_target"))
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "cmd_prompt",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "claim only",
        1,
    ))
    .await
    .unwrap();

    let row = claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .unwrap();

    let claimed_at = row.claimed_at.expect("prompt row should be claimed");
    assert_eq!(row.lease_until, Some(claimed_at + HARNESS_PROMPT_LEASE_MS));
    assert!(
        HARNESS_PROMPT_LEASE_MS
            > i64::try_from(HARNESS_PROMPT_EXECUTION_TIMEOUT.as_millis()).unwrap(),
        "prompt claim must not expire before the prompt execution timeout fires"
    );
}

#[tokio::test]
async fn native_queue_admission_bypasses_busy_but_not_an_existing_command_actor() {
    for native_queue in [false, true] {
        let exec = Arc::new(FireAndForgetPromptBarrier {
            native_queue,
            ..Default::default()
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        let operator = state
            .identity
            .register(human_register("Alex Morgan", "ck_operator"))
            .await
            .unwrap();
        let target = state
            .identity
            .register(human_register("Target Human", "ck_target"))
            .await
            .unwrap();
        *exec.session.lock().unwrap() = Some(target.session_id.clone());
        exec.active.store(true, Ordering::SeqCst);
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(prompt_intent(
            "native_queue_prompt",
            &operator,
            "Alex Morgan",
            "ck_operator",
            "normal input",
            1,
        ))
        .await
        .unwrap();
        assert!(
            claim_next_harness_prompt(&state, &[target.session_id.0.clone()])
                .await
                .unwrap()
                .is_none(),
            "one actor per session even for native queues"
        );
        let claimed = claim_next_harness_prompt(&state, &[]).await.unwrap();
        assert_eq!(
            claimed.is_some(),
            native_queue,
            "only the exact opted-in native session bypasses busy"
        );
        if let Some(row) = claimed {
            assert_eq!(row.command_id, "native_queue_prompt");
        }
        assert!(
            exec.active.load(Ordering::SeqCst),
            "admission does not fabricate native idle"
        );
    }
}

#[tokio::test]
async fn native_queue_actor_continues_after_acceptance_while_native_work_remains_open() {
    let exec = Arc::new(FireAndForgetPromptBarrier {
        native_queue: true,
        ..Default::default()
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("Alex Morgan", "ck_operator"))
        .await
        .unwrap();
    let target = state
        .identity
        .register(human_register("Target Human", "ck_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    for (id, at) in [("first", 1), ("second", 2)] {
        repo.insert_pending(prompt_intent(
            id,
            &operator,
            "Alex Morgan",
            "ck_operator",
            "native queue",
            at,
        ))
        .await
        .unwrap();
    }
    let row = claim_next_harness_prompt(&state, &[])
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        run_harness_prompt_session_actor(state.clone(), target.session_id.0, row),
    )
    .await
    .unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 2);
    for id in ["first", "second"] {
        assert_eq!(repo.get(id).await.unwrap().unwrap().status, "done");
    }
    assert!(
        exec.active.load(Ordering::SeqCst),
        "command completion is not native turn completion"
    );
}

#[tokio::test]
async fn persisted_unsupported_auto_prompt_is_rejected_without_native_delivery() {
    let exec = Arc::new(PromptDispatchBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_auto_reject"))
        .await
        .unwrap();
    let mut intent = prompt_intent(
        "cmd_auto_reject",
        &operator,
        "operator",
        "ck_auto_reject",
        "hello",
        1,
    );
    let mut params: serde_json::Value = serde_json::from_str(&intent.request_json).unwrap();
    params["delivery"] = serde_json::json!("auto");
    intent.request_json = params.to_string();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(intent).await.unwrap();
    assert!(process_next(&state).await.unwrap());
    let row = repo.get("cmd_auto_reject").await.unwrap().unwrap();
    assert_eq!(
        row.status, "error",
        "unsupported durable rows must settle, not remain wedged"
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(row.error_json.as_deref().unwrap()).unwrap()
            ["code"],
        nexus_contracts::codes::INVALID_PARAMS
    );
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn redirected_persisted_intent_rejects_unsupported_options_before_native_steer() {
    for exact in [false, true] {
        for path in ["promote", "redirect", "already-steer"] {
            for extra in [
                serde_json::json!({"delivery": "auto"}),
                serde_json::json!({"modelSelection": {"modelId": "target-choice"}}),
                serde_json::json!({}),
                serde_json::json!({"delivery": null, "modelSelection": null}),
            ] {
                let unsupported = extra.as_object().unwrap().values().any(|v| !v.is_null());
                let exec = Arc::new(SteerDispatchSpy::default());
                let state = test_state_with_turn_exec(exec.clone()).await;
                let operator = state
                    .identity
                    .register(human_register("operator", "ck_redirect_operator"))
                    .await
                    .unwrap();
                let target_session = if exact {
                    exact_test_agent(&state).await;
                    bind_exact_test_runtime(&state, "s_exact_options").await;
                    SessionId("s_exact_options".into())
                } else {
                    state
                        .identity
                        .register(human_register("Target Human", "ck_redirect_target"))
                        .await
                        .unwrap()
                        .session_id
                };
                let repo = CommandIntents::new(&state.store);
                let mut intent = prompt_intent(
                    "cmd_redirect",
                    &operator,
                    "operator",
                    "ck_redirect_operator",
                    "hello",
                    1,
                );
                let mut params: serde_json::Value =
                    serde_json::from_str(&intent.request_json).unwrap();
                params
                    .as_object_mut()
                    .unwrap()
                    .extend(extra.as_object().unwrap().clone());
                if exact {
                    params["agentId"] = serde_json::json!("a_exact");
                    params["expectedSessionId"] = serde_json::json!(target_session);
                }
                intent.request_json = params.to_string();
                if path == "already-steer" {
                    intent.kind = command_kinds::harness::STEER.into();
                }
                repo.insert_pending(intent).await.unwrap();
                match path {
                    "promote" => assert!(repo
                        .promote_pending_prompt_to_steer("cmd_redirect")
                        .await
                        .unwrap()),
                    "redirect" => {
                        let mut request_wire = serde_json::json!({
                            "name": "Target Human", "action": "redirect_now", "clientMutationId": "mut_redirect",
                            "commandId": "cmd_redirect", "expectedRevision": 1
                        });
                        if exact {
                            request_wire["agentId"] = serde_json::json!("a_exact");
                            request_wire["expectedSessionId"] = serde_json::json!(target_session);
                        }
                        let request: nexus_contracts::CommandQueueMutationRequest =
                            serde_json::from_value(request_wire).unwrap();
                        let outcome = nexus_store::repos::CommandQueue::new(&state.store)
                            .mutate_with_capability(
                                "default",
                                &request,
                                2,
                                &[target_session.clone()],
                                Some(
                                    &nexus_store::repos::command_queue::CapturedQueueCapability {
                                        session_id: target_session.clone(),
                                        steer_capability:
                                            nexus_contracts::SteerCapability::NativeSteer,
                                    },
                                ),
                            )
                            .await
                            .unwrap();
                        assert_eq!(outcome.status, 200, "{outcome:?}");
                    }
                    _ => {}
                }
                let converted = repo.get("cmd_redirect").await.unwrap().unwrap();
                assert_eq!(converted.kind, command_kinds::harness::STEER);
                assert_eq!(
                    converted.request_json,
                    params.to_string(),
                    "conversion must preserve intent"
                );
                assert!(process_next(&state).await.unwrap());
                let terminal = repo.get("cmd_redirect").await.unwrap().unwrap();
                if unsupported {
                    assert_eq!(terminal.status, "error", "{path}: {extra}");
                    let error: serde_json::Value =
                        serde_json::from_str(terminal.error_json.as_deref().unwrap()).unwrap();
                    assert_eq!(error["code"], nexus_contracts::codes::INVALID_PARAMS);
                    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
                } else {
                    assert_eq!(terminal.status, "done", "{path}: {extra}: {terminal:?}");
                    assert_eq!(
                        exec.calls.load(Ordering::SeqCst),
                        1,
                        "ordinary explicit steer stays supported"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn worker_settles_expired_armed_auto_as_unknown_without_native_redelivery() {
    let exec = Arc::new(PromptDispatchBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_auto_expired"))
        .await
        .unwrap();
    let mut intent = prompt_intent(
        "cmd_auto_expired",
        &operator,
        "operator",
        "ck_auto_expired",
        "hello",
        1,
    );
    let mut params: serde_json::Value = serde_json::from_str(&intent.request_json).unwrap();
    params["delivery"] = serde_json::json!("auto");
    intent.request_json = params.to_string();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(intent).await.unwrap();
    let old_claim = repo.claim_next(100, 10).await.unwrap().unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&old_claim, 101)
        .await
        .unwrap());
    assert!(!process_next(&state).await.unwrap());
    let row = repo.get("cmd_auto_expired").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(row.error_json.as_deref().unwrap()).unwrap()
            ["code"],
        nexus_contracts::codes::DELIVERY_UNCERTAIN
    );
    assert_eq!(row.attempts, 1);
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn graceful_shutdown_drains_the_active_prompt_and_defers_pre_fence_backlog() {
    for kind in [
        command_kinds::harness::PROMPT,
        command_kinds::harness::STEER,
    ] {
        let exec = Arc::new(PromptDispatchBarrier::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        let operator = state
            .identity
            .register(human_register("Alex Morgan", "ck_shutdown_operator"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_shutdown_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        let mut first = prompt_intent(
            "cmd_shutdown_active",
            &operator,
            "Alex Morgan",
            "ck_shutdown_operator",
            "reach the accepted boundary",
            1,
        );
        first.kind = kind.into();
        repo.insert_pending(first).await.unwrap();
        let mut second = prompt_intent(
            "cmd_shutdown_pre_fence",
            &operator,
            "Alex Morgan",
            "ck_shutdown_operator",
            "also accepted before shutdown",
            2,
        );
        second.kind = kind.into();
        repo.insert_pending(second).await.unwrap();

        let worker = spawn(state.clone());
        tokio::time::timeout(Duration::from_secs(1), exec.entered.notified())
            .await
            .expect("the active prompt must enter the transport boundary");

        begin_shutdown(&state).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !worker.is_finished(),
            "shutdown must wait for the active dispatch boundary"
        );
        exec.release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .expect("the command worker should stop after the active prompt settles")
            .expect("the command worker must not panic during shutdown");

        let active = repo.get("cmd_shutdown_active").await.unwrap().unwrap();
        assert_eq!(active.status, "done");
        let pre_fence = repo.get("cmd_shutdown_pre_fence").await.unwrap().unwrap();
        assert_eq!(pre_fence.status, "pending");
        assert_eq!(pre_fence.claimed_at, None);
        assert_eq!(pre_fence.started_at, None);
        assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn shutdown_preserves_pending_and_preflight_steers_without_reclaim_spin() {
    for block_preflight in [false, true] {
        let exec = Arc::new(SteerDispatchSpy::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        let caller = state
            .identity
            .register(human_register("Alex Morgan", "ck_shutdown_steer"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_shutdown_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(steer_intent(
            "shutdown-steer",
            &caller,
            "Alex Morgan",
            "ck_shutdown_steer",
            1,
        ))
        .await
        .unwrap();
        let worker = if block_preflight {
            let preflight = state.store.lock_presence_transition().await;
            let worker = spawn(state.clone());
            tokio::time::timeout(Duration::from_secs(1), async {
                while repo
                    .get("shutdown-steer")
                    .await
                    .unwrap()
                    .unwrap()
                    .started_at
                    .is_none()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("real steer worker must arm before its blocked caller preflight");
            state.arm_command_worker_shutdown();
            drop(preflight);
            begin_shutdown(&state).await;
            worker
        } else {
            begin_shutdown(&state).await;
            spawn(state.clone())
        };
        let mut worker = worker;
        let result = tokio::time::timeout(Duration::from_secs(1), &mut worker).await;
        if result.is_err() {
            worker.abort();
        }
        result
            .expect("shutdown must not claim/defer-spin or wait for pending STEER backlog")
            .unwrap();
        let row = repo.get("shutdown-steer").await.unwrap().unwrap();
        assert_eq!(row.status, "pending");
        assert_eq!(row.started_at, None);
        assert_eq!(row.attempts, if block_preflight { 1 } else { 0 });
        assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn graceful_shutdown_waits_for_a_fire_and_forget_provider_turn() {
    let exec = Arc::new(FireAndForgetPromptBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("Alex Morgan", "ck_shutdown_turn_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_shutdown_turn_target"))
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(prompt_intent(
            "cmd_shutdown_fire_and_forget",
            &operator,
            "Alex Morgan",
            "ck_shutdown_turn_operator",
            "finish the provider turn before transport teardown",
            1,
        ))
        .await
        .unwrap();

    let worker = spawn(state.clone());
    tokio::time::timeout(Duration::from_secs(1), exec.prompt_entered.notified())
        .await
        .expect("the prompt must reach the fire-and-forget boundary");
    begin_shutdown(&state).await;
    tokio::time::timeout(Duration::from_secs(1), exec.wait_entered.notified())
        .await
        .expect("shutdown must await the active provider turn");
    assert!(
        !worker.is_finished(),
        "the worker must remain alive until provider completion"
    );

    exec.release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .expect("the worker should finish after provider completion")
        .expect("the worker must not panic during shutdown");
    assert!(exec.active_turn_sessions().is_empty());
}

#[tokio::test]
async fn prompt_acceptance_permit_linearizes_before_shutdown_fence() {
    let exec = Arc::new(PromptDispatchBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("Alex Morgan", "ck_prompt_fence_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_prompt_fence_target"))
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(prompt_intent(
            "cmd_prompt_fence",
            &operator,
            "Alex Morgan",
            "ck_prompt_fence_operator",
            "accept before shutdown",
            1,
        ))
        .await
        .unwrap();

    let worker_state = state.clone();
    let worker = tokio::spawn(async move {
        process_next_for_lane(&worker_state, WorkerLane::HarnessPrompt).await
    });
    tokio::time::timeout(Duration::from_secs(1), exec.entered.notified())
        .await
        .expect("prompt must enter its external acceptance boundary");

    begin_shutdown(&state).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !worker.is_finished(),
        "a prompt permitted before shutdown must retain its accepted-boundary task"
    );

    exec.release.notify_one();
    assert!(tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .expect("prompt worker should finish")
        .expect("prompt worker task must not panic")
        .unwrap());
}

#[tokio::test]
async fn graceful_shutdown_defers_a_prompt_claimed_before_its_actor_starts() {
    let exec = Arc::new(PromptDispatchBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("Alex Morgan", "ck_shutdown_claim_operator"))
        .await
        .unwrap();
    let target = state
        .identity
        .register(human_register("Target Human", "ck_shutdown_claim_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "cmd_shutdown_claimed",
        &operator,
        "Alex Morgan",
        "ck_shutdown_claim_operator",
        "finish the owned dispatch",
        1,
    ))
    .await
    .unwrap();
    let row = claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("the prompt should be owned before shutdown starts");

    begin_shutdown(&state).await;
    run_harness_prompt_session_actor(state.clone(), target.session_id.0, row).await;

    let row = repo.get("cmd_shutdown_claimed").await.unwrap().unwrap();
    assert_eq!(row.status, "pending");
    assert_eq!(row.claimed_at, None);
    assert_eq!(row.started_at, None);
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn explicit_steer_lane_bypasses_claimed_prompt_boundary() {
    let state = test_state().await;
    let alex = state
        .identity
        .register(human_register("Alex Morgan", "ck_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "cmd_prompt_boundary",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "queue me",
        1,
    ))
    .await
    .unwrap();
    repo.insert_pending(steer_intent(
        "cmd_steer_now",
        &alex,
        "Alex Morgan",
        "ck_operator",
        2,
    ))
    .await
    .unwrap();

    let prompt = claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("prompt claims first");
    assert_eq!(prompt.command_id, "cmd_prompt_boundary");

    let steer = claim_next_for_lane(&state, WorkerLane::HarnessSteer)
        .await
        .unwrap()
        .expect("steer remains independently claimable");
    assert_eq!(steer.command_id, "cmd_steer_now");
}

#[tokio::test]
async fn durable_interrupt_runs_once_on_the_control_lane_with_the_authenticated_caller() {
    let exec = Arc::new(InterruptSpy::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("Operator", "ck_interrupt_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_interrupt_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_interrupt_control".into(),
        kind: command_kinds::harness::INTERRUPT.into(),
        project: "presentation-only".into(),
        caller_name: "Operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_interrupt_operator".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: Some("cm_interrupt_control".into()),
        request_json: serde_json::to_string(&InterruptRequest {
            expected_session_id: None,
            agent_id: None,
            name: "Target Human".into(),
            client_message_id: Some("cm_interrupt_control".into()),
        })
        .unwrap(),
        created_at: 1,
    })
    .await
    .unwrap();

    assert!(process_next_for_lane(&state, WorkerLane::Control)
        .await
        .unwrap());
    assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *exec.stop_modes.lock().unwrap(),
        vec![nexus_contracts::ports::StopMode::InterruptOnly],
        "a registered human control caller is not the local send-now operator",
    );
    let row = repo.get("cmd_interrupt_control").await.unwrap().unwrap();
    assert_eq!(row.status, "done");
    assert_eq!(row.caller_session_id, Some(operator.session_id.0));
    assert_eq!(row.caller_kind.as_deref(), Some("local.human"));
}

#[tokio::test]
async fn command_claims_wait_for_the_store_write_gate() {
    let state = test_state().await;
    let write_guard = state.store.write_lock().lock_owned().await;
    let claimant_state = state.clone();
    let claimant =
        tokio::spawn(
            async move { claim_next_for_lane(&claimant_state, WorkerLane::Control).await },
        );

    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !claimant.is_finished(),
        "remote Hrana claims must not overlap another durable write section"
    );

    drop(write_guard);
    let claimed = tokio::time::timeout(Duration::from_millis(100), claimant)
        .await
        .expect("claim should continue after the durable write gate opens")
        .expect("claim task should not panic")
        .expect("claim query should succeed");
    assert!(claimed.is_none());

    let write_guard = state.store.write_lock().lock_owned().await;
    let actor_state = state.clone();
    let actor_claim = tokio::spawn(async move {
        claim_next_harness_prompt_for_session(&actor_state, "missing-session").await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !actor_claim.is_finished(),
        "per-session prompt actors must use the same durable claim gate"
    );
    drop(write_guard);
    let claimed = tokio::time::timeout(Duration::from_millis(100), actor_claim)
        .await
        .expect("actor claim should continue after the durable write gate opens")
        .expect("actor claim task should not panic")
        .expect("actor claim query should succeed");
    assert!(claimed.is_none());
}

#[tokio::test]
async fn idle_worker_wait_wakes_on_command_intent_signal_before_poll_interval() {
    let state = test_state().await;
    let epoch = state.store.command_intents_epoch();
    let waiter_state = state.clone();
    let wait = tokio::spawn(async move {
        wait_for_command_intent_or_poll(&waiter_state, epoch).await;
    });

    tokio::time::sleep(Duration::from_millis(5)).await;
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_signal".into(),
            kind: command_kinds::identity::REGISTER.into(),
            project: "default".into(),
            caller_name: "signal-test".into(),
            caller_session_id: None,
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: None,
            caller_tier: None,
            idempotency_key: None,
            request_json: "{}".into(),
            created_at: now(),
        })
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_millis(75), wait)
        .await
        .expect("command-intent signal should wake before the 250ms fallback poll")
        .expect("wait task should not panic");
}

#[tokio::test]
async fn expired_prompt_preflight_cannot_mint_a_shutdown_retry_witness() {
    let attempt = PromptAttempt::new(tokio::time::Instant::now() - Duration::from_millis(1));
    attempt.reject_for_shutdown();
    assert!(!attempt.0.shutdown_rejected.load(Ordering::Acquire));
    assert_eq!(
        attempt.0.entry.load(Ordering::Acquire),
        PromptAttempt::CLOSED_BEFORE_ENTRY
    );
    assert!(!attempt.try_enter());
}

#[tokio::test]
async fn prompt_timeout_closes_real_preflight_before_prompt_or_slash_compact_entry() {
    for lane in [
        WorkerLane::HarnessPrompt,
        WorkerLane::HarnessSteer,
        WorkerLane::Any,
    ] {
        for text in ["hello", "/compact"] {
            let exec = Arc::new(ExactDispatchSpy::default());
            let mut state = test_state_with_turn_exec(exec.clone()).await;
            state.wait_for_runtime_identity_ready().await.unwrap();
            // Boot and scheduler tasks also retain the executor. Give this worker its
            // own empty hold map so its last clone drops when detached work finishes.
            state.boot_wait_prompt_holds = Arc::default();
            let caller = state
                .identity
                .register(human_register("Alex Morgan", "ck_gate_operator"))
                .await
                .unwrap();
            let target = state
                .identity
                .register(human_register("Target Human", "ck_gate_target"))
                .await
                .unwrap();
            state
                .store
                .conn
                .execute(
                    "UPDATE sessions SET agent = 'codex', transport = 'acp' WHERE session_id = ?1",
                    libsql::params![target.session_id.0.as_str()],
                )
                .await
                .unwrap();
            let repo = CommandIntents::new(&state.store);
            let mut intent = prompt_intent(
                "blocked",
                &caller,
                "Alex Morgan",
                "ck_gate_operator",
                text,
                1,
            );
            if matches!(lane, WorkerLane::HarnessSteer) {
                intent.kind = command_kinds::harness::STEER.into();
            }
            repo.insert_pending(intent).await.unwrap();
            // Caller authentication awaits this real presence gate. Claims and terminal
            // settlement use a different gate and remain able to make progress.
            let preflight = state.store.lock_presence_transition().await;
            let baseline_refs = Arc::strong_count(&state.boot_wait_prompt_holds);
            tokio::time::timeout(Duration::from_secs(1), process_next_for_lane(&state, lane))
                .await
                .expect("every prompt claim path needs a bounded report deadline")
                .unwrap();
            let terminal = repo.get("blocked").await.unwrap().unwrap();
            drop(preflight);
            tokio::time::timeout(Duration::from_secs(1), async {
                while Arc::strong_count(&state.boot_wait_prompt_holds) != baseline_refs {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("detached preflight must finish after release");
            assert!(
                exec.calls.lock().unwrap().is_empty(),
                "timed-out preflight must never enter {text}, lane {lane:?}"
            );
            assert_eq!(repo.get("blocked").await.unwrap().unwrap(), terminal);
            assert_eq!(
                serde_json::from_str::<Value>(terminal.error_json.as_deref().unwrap()).unwrap()
                    ["code"],
                codes::DELIVERY_UNCERTAIN
            );
        }
    }
}

#[tokio::test]
async fn prompt_entered_timeout_retains_uncertainty_after_late_completion() {
    for lane in [WorkerLane::HarnessPrompt, WorkerLane::HarnessSteer] {
        let exec = Arc::new(PromptDispatchBarrier::default());
        let mut state = test_state_with_turn_exec(exec.clone()).await;
        state.wait_for_runtime_identity_ready().await.unwrap();
        // Boot and scheduler tasks also retain the executor. Give this worker its
        // own empty hold map so its last clone drops when detached work finishes.
        state.boot_wait_prompt_holds = Arc::default();
        let caller = state
            .identity
            .register(human_register("Alex Morgan", "ck_late_operator"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_late_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        let mut intent = prompt_intent(
            "late",
            &caller,
            "Alex Morgan",
            "ck_late_operator",
            "hello",
            nexus_common::now(),
        );
        if matches!(lane, WorkerLane::HarnessSteer) {
            intent.kind = command_kinds::harness::STEER.into();
        }
        repo.insert_pending(intent).await.unwrap();
        let baseline_refs = Arc::strong_count(&state.boot_wait_prompt_holds);
        let worker_state = state.clone();
        let worker = tokio::spawn(async move { process_next_for_lane(&worker_state, lane).await });
        exec.entered.notified().await;
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .expect("entered delivery must settle at its report bound")
            .unwrap()
            .unwrap();
        let terminal = repo.get("late").await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(terminal.error_json.as_deref().unwrap()).unwrap()["code"],
            codes::DELIVERY_UNCERTAIN
        );
        exec.release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&state.boot_wait_prompt_holds) != baseline_refs {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
        assert_eq!(repo.get("late").await.unwrap().unwrap(), terminal);
    }
}

#[tokio::test]
async fn steer_known_nonacceptance_is_strict_and_other_native_errors_are_uncertain() {
    for (native_code, expected_code) in [
        (codes::ACTIVE_TURN_REQUIRED, codes::ACTIVE_TURN_REQUIRED),
        (codes::INVALID_PARAMS, codes::DELIVERY_UNCERTAIN),
        (-32004, codes::DELIVERY_UNCERTAIN),
    ] {
        let exec = Arc::new(ExactDispatchSpy {
            steer_error: Some(ContractError {
                code: native_code,
                message: "native result".into(),
            }),
            ..Default::default()
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        let caller = state
            .identity
            .register(human_register("Alex Morgan", "ck_steer_error"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_steer_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(steer_intent(
            "strict",
            &caller,
            "Alex Morgan",
            "ck_steer_error",
            1,
        ))
        .await
        .unwrap();
        process_next_for_lane(&state, WorkerLane::HarnessSteer)
            .await
            .unwrap();
        let row = repo.get("strict").await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(row.error_json.as_deref().unwrap()).unwrap()["code"],
            expected_code
        );
        assert_eq!(exec.calls.lock().unwrap().len(), 1, "no retry or fallback");
        assert_eq!(row.attempts, 1);
    }
}

#[tokio::test]
async fn recorded_steer_receipt_settles_exact_row_then_second_send_progresses() {
    let exec = Arc::new(PromptDispatchBarrier::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_steer_receipt"))
        .await
        .unwrap();
    let target = state
        .identity
        .register(human_register("Target Human", "ck_steer_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    for (id, created) in [("first", 1), ("second", 2)] {
        repo.insert_pending(steer_intent(
            id,
            &caller,
            "Alex Morgan",
            "ck_steer_receipt",
            created,
        ))
        .await
        .unwrap();
    }
    for (index, id) in ["first", "second"].into_iter().enumerate() {
        let owned = state.clone();
        let worker =
            tokio::spawn(
                async move { process_next_for_lane(&owned, WorkerLane::HarnessSteer).await },
            );
        exec.entered.notified().await;
        assert_eq!(repo.get(id).await.unwrap().unwrap().status, "claimed");
        if index == 0 {
            assert_eq!(repo.get("second").await.unwrap().unwrap().attempts, 0);
        }
        exec.release.notify_one();
        worker.await.unwrap().unwrap();
        let row = repo.get(id).await.unwrap().unwrap();
        assert_eq!(row.status, "done");
        assert_eq!(row.attempts, 1);
        let result: Value = serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["sessionId"], serde_json::json!(target.session_id));
        assert_eq!(result["accepted"], serde_json::json!(true));
        assert_eq!(result["delivery"], serde_json::json!("steered"));
        assert_eq!(result["turnId"], serde_json::json!("recorded-native-input"));
        assert_eq!(result["actionOutcome"]["code"], serde_json::json!("steer"));
        assert_eq!(result["actionOutcome"]["status"], serde_json::json!("done"));
    }
    assert_eq!(exec.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn prompt_adapter_error_is_uncertain_even_when_it_looks_like_validation_or_shutdown() {
    for error in [
        ContractError {
            code: codes::INVALID_PARAMS,
            message: "native adapter rejected payload".into(),
        },
        ContractError {
            code: codes::INTERNAL_ERROR,
            message: crate::daemon::app::PROMPT_DEFERRED_FOR_SHUTDOWN.into(),
        },
    ] {
        let exec = Arc::new(ExactDispatchSpy {
            prompt_error: Some(error),
            ..Default::default()
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        let caller = state
            .identity
            .register(human_register("Alex Morgan", "ck_error_operator"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_error_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(prompt_intent(
            "error",
            &caller,
            "Alex Morgan",
            "ck_error_operator",
            "hello",
            1,
        ))
        .await
        .unwrap();
        process_next(&state).await.unwrap();
        assert_eq!(exec.calls.lock().unwrap().len(), 1);
        let row = repo.get("error").await.unwrap().unwrap();
        assert_eq!(row.status, "error");
        assert_eq!(
            serde_json::from_str::<Value>(row.error_json.as_deref().unwrap()).unwrap()["code"],
            codes::DELIVERY_UNCERTAIN
        );
    }
}

/// T-539 review finding 7: after adapter entry, an error that proves nothing was admitted
/// (question hold, pending model switch, a paste that never showed, a composer that kept the
/// paste through every Enter) returns the prompt to pending for retry, never uncertain.
#[tokio::test]
async fn prompt_known_not_admitted_after_entry_returns_to_pending_for_retry() {
    for reason in [
        "model switch pending: waiting_for_idle; input was not submitted".to_string(),
        nexus_pty::WAITING_ON_A_QUESTION.to_string(),
        "headed raw PTY paste did not appear in the composer; nothing was submitted".into(),
        "headed raw PTY composer kept the paste through 4 Enter presses; it was removed and \
         nothing was submitted"
            .into(),
    ] {
        let exec = Arc::new(ExactDispatchSpy {
            prompt_error: Some(ContractError {
                code: -32004,
                message: nexus_pty::headed_pre_entry_deferred_error(&reason),
            }),
            ..Default::default()
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        let caller = state
            .identity
            .register(human_register("Alex Morgan", "ck_held_operator"))
            .await
            .unwrap();
        state
            .identity
            .register(human_register("Target Human", "ck_held_target"))
            .await
            .unwrap();
        let repo = CommandIntents::new(&state.store);
        repo.insert_pending(prompt_intent(
            "held",
            &caller,
            "Alex Morgan",
            "ck_held_operator",
            "hello",
            1,
        ))
        .await
        .unwrap();
        process_next(&state).await.unwrap();
        assert_eq!(exec.calls.lock().unwrap().len(), 1);
        let row = repo.get("held").await.unwrap().unwrap();
        assert_eq!(row.status, "pending", "{reason}");
        assert!(row.error_json.is_none(), "{reason}");
    }
}

/// The harness proved that nothing was sent and that waiting would not help: the caller gets
/// that reason, never an unknown outcome and never a silent retry.
#[tokio::test]
async fn prompt_that_was_not_sent_reports_its_reason_to_the_caller() {
    let reason = "model switch to sonnet did not apply (composer_not_writable); the message was not sent";
    let exec = Arc::new(ExactDispatchSpy {
        prompt_error: Some(ContractError {
            code: -32004,
            message: nexus_pty::headed_not_sent_error(reason),
        }),
        ..Default::default()
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_unsent_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_unsent_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "unsent",
        &caller,
        "Alex Morgan",
        "ck_unsent_operator",
        "hello",
        now(),
    ))
    .await
    .unwrap();
    process_next_for_lane(&state, WorkerLane::HarnessPrompt).await.unwrap();
    assert_eq!(exec.calls.lock().unwrap().len(), 1);
    let row = repo.get("unsent").await.unwrap().unwrap();
    assert_eq!(row.status, "error");
    let error: Value = serde_json::from_str(row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], -32004);
    assert_eq!(error["message"], reason);
}

#[tokio::test]
async fn harness_prompt_timeout_marks_error_and_unblocks_next_prompt() {
    let exec = Arc::new(FirstPromptHangs {
        calls: AtomicUsize::new(0),
    });
    let state = test_state_with_turn_exec(exec).await;
    let alex = state
        .identity
        .register(human_register("Alex Morgan", "ck_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_target"))
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "cmd_hung_prompt",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "first hangs",
        1,
    ))
    .await
    .unwrap();
    repo.insert_pending(prompt_intent(
        "cmd_next_prompt",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "second runs",
        2,
    ))
    .await
    .unwrap();

    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    let first = repo.get("cmd_hung_prompt").await.unwrap().unwrap();
    assert_eq!(first.status, "error");
    assert_eq!(
        serde_json::from_str::<Value>(first.error_json.as_deref().unwrap()).unwrap()["code"],
        codes::DELIVERY_UNCERTAIN
    );

    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    let second = repo.get("cmd_next_prompt").await.unwrap().unwrap();
    assert_eq!(second.status, "done");
}

#[tokio::test]
async fn registered_agent_id_is_exclusive_and_cannot_alias_hop_during_command_auth() {
    let state = test_state().await;
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO agents (agent_id, project, name, tier, created_at) \
             VALUES ('a_real', 'identity-metadata', 'real-agent', 'agent', 1)",
            (),
        )
        .await
        .unwrap();
    let registered = state
        .identity
        .register(human_register("temporary-human", "ck_orphan_agent"))
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = 'a_orphan', name = 'a_real', \
             kind = 'agent', tier = 'agent' WHERE session_id = ?1",
            libsql::params![registered.session_id.0.clone()],
        )
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_orphan_agent".into(),
        kind: command_kinds::message_post::SEND.into(),
        project: "caller-metadata".into(),
        caller_name: "a_real".into(),
        caller_session_id: Some(registered.session_id.0.clone()),
        caller_agent_id: Some("a_orphan".into()),
        caller_runtime_id: Some(registered.session_id.0.clone()),
        caller_client_key: Some("ck_orphan_agent".into()),
        caller_principal_id: None,
        caller_kind: Some("agent".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: None,
        request_json: "{}".into(),
        created_at: 1,
    })
    .await
    .unwrap();
    let orphan = repo.get("cmd_orphan_agent").await.unwrap().unwrap();

    let error = resolve_command_caller(&state, &orphan)
        .await
        .expect_err("an orphan session agent id must not resolve through its mutable name");
    assert_eq!(error.code, codes::UNAUTHORIZED);
    assert!(error.message.contains("not a durable identity"));

    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = 'a_real' WHERE session_id = ?1",
            libsql::params![registered.session_id.0.clone()],
        )
        .await
        .unwrap();
    let mut mismatched = orphan;
    mismatched.caller_agent_id = Some("a_other".into());
    let error = resolve_command_caller(&state, &mismatched)
        .await
        .expect_err("legacy command evidence must match the registered stable id");
    assert_eq!(error.code, codes::UNAUTHORIZED);
    assert!(error.message.contains("caller agent does not match"));
}

#[tokio::test]
async fn human_command_auth_never_resolves_its_display_name_as_an_agent() {
    let state = test_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_same_human_label".into(),
            project: "agent-metadata".into(),
            name: Some("browser-user".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let agent_session = SessionId("s_same_human_label_agent".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: agent_session.clone(),
            name: Some("agent-runtime-label".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_same_human_label_agent".into()),
            cwd: None,
            project: "agent-metadata".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&agent_session, "a_same_human_label")
        .await
        .unwrap();
    let human = state
        .identity
        .register(human_register("browser-user", "ck_browser_user"))
        .await
        .unwrap();
    assert_eq!(human.agent_id, None);
    Sessions::new(&state.store)
        .set_agent_id(&human.session_id, "a_same_human_label")
        .await
        .unwrap();
    let intent = NewCommandIntent {
        command_id: "cmd_human_alias_boundary".into(),
        kind: command_kinds::message_post::SEND.into(),
        project: "caller-metadata".into(),
        caller_name: "browser-user".into(),
        caller_session_id: Some(human.session_id.0.clone()),
        caller_agent_id: Some("a_same_human_label".into()),
        caller_runtime_id: Some(human.session_id.0.clone()),
        caller_client_key: Some("ck_browser_user".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: "{}".into(),
        created_at: 1,
    };
    CommandIntents::new(&state.store)
        .insert_pending(intent)
        .await
        .unwrap();
    let row = CommandIntents::new(&state.store)
        .get("cmd_human_alias_boundary")
        .await
        .unwrap()
        .unwrap();

    let caller = resolve_command_caller(&state, &row).await.unwrap();

    assert_eq!(caller.session, human.session_id);
    assert_eq!(caller.name, "browser-user");
    assert_eq!(caller.agent_id, None);
}

#[tokio::test]
async fn gateway_transport_external_principal_is_a_caller_without_native_session_identity() {
    let state = test_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_outside_alias".into(),
            project: "default".into(),
            name: Some("outside-user".into()),
            default_harness: None,
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_external_transport".into(),
        kind: command_kinds::message_post::SEND.into(),
        project: "default".into(),
        caller_name: "outside-user".into(),
        caller_session_id: Some("transport:telegram".into()),
        caller_agent_id: None,
        caller_runtime_id: Some("transport:telegram".into()),
        caller_client_key: None,
        caller_principal_id: Some("x_outside".into()),
        caller_kind: Some("external.human".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: Some("transport:telegram:update-1".into()),
        request_json: "{}".into(),
        created_at: 1,
    })
    .await
    .unwrap();
    let row = repo
        .get("cmd_external_transport")
        .await
        .unwrap()
        .expect("external transport command");

    let caller = resolve_command_caller(&state, &row)
        .await
        .expect("gateway-authenticated external principal");

    assert_eq!(caller.agent_id, None);
    assert_eq!(caller.session, SessionId("transport:telegram".into()));
    assert_eq!(caller.name, "outside-user");
    assert_eq!(caller.locality, Locality::External);
    assert_eq!(caller.access.as_deref(), Some("guest"));
    assert_eq!(caller.principal_id.as_deref(), Some("x_outside"));
}

#[tokio::test]
async fn no_other_client_keyless_shape_can_enter_the_gateway_transport_principal_lane() {
    let state = test_state().await;
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_external_shape_base".into(),
        kind: command_kinds::message_post::SEND.into(),
        project: "default".into(),
        caller_name: "outside-user".into(),
        caller_session_id: Some("transport:telegram".into()),
        caller_agent_id: None,
        caller_runtime_id: Some("transport:telegram".into()),
        caller_client_key: None,
        caller_principal_id: Some("x_outside".into()),
        caller_kind: Some("external.human".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: None,
        request_json: "{}".into(),
        created_at: 1,
    })
    .await
    .unwrap();
    let base = repo
        .get("cmd_external_shape_base")
        .await
        .unwrap()
        .expect("shape base");

    let mut invalid = Vec::new();
    let mut row = base.clone();
    row.caller_kind = Some("external.agent".into());
    invalid.push(("external agent", row));
    let mut row = base.clone();
    row.caller_kind = Some("local.human".into());
    invalid.push(("local human", row));
    let mut row = base.clone();
    row.caller_kind = Some("trusted.human".into());
    invalid.push(("trusted human", row));
    let mut row = base.clone();
    row.caller_principal_id = Some("h_local".into());
    invalid.push(("non-external principal", row));
    let mut row = base.clone();
    row.caller_session_id = Some("source:telegram".into());
    row.caller_runtime_id = row.caller_session_id.clone();
    invalid.push(("non-transport session", row));
    let mut row = base.clone();
    row.kind = command_kinds::thread::CREATE.into();
    invalid.push(("non-message command", row));

    for (label, row) in invalid {
        let error = resolve_command_caller(&state, &row).await.expect_err(label);
        assert_eq!(error.code, codes::UNAUTHORIZED, "{label}");
        assert!(error.message.contains("verified client key"), "{label}");
    }
}

#[tokio::test]
async fn daemon_accepted_human_command_survives_only_a_real_boot_change() {
    let state = test_state().await;
    // Fixture registers the human session directly without minting a session_mints row.
    state.process_identity_policy.write().unwrap().enforce_session_mint = false;
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_accept", 1)
        .await
        .unwrap();
    let human = state
        .identity
        .register(human_register("restart-human", "ck_restart_human"))
        .await
        .unwrap();
    let response = crate::daemon::daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "rpc-restart-human".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("restart-human".into()),
                project: "default".into(),
                session_id: Some(human.session_id.0.clone()),
                agent_id: None,
                runtime_id: Some(human.session_id.0.clone()),
                client_key: Some("ck_restart_human".into()),
                kind: Kind::Human,
                locality: Locality::Local,
                access: None,
                principal_id: None,
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd-restart-human".into(),
                kind: command_kinds::thread::CREATE.into(),
                params: serde_json::json!({"name": "restart-boundary", "members": []}),
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let row = CommandIntents::new(&state.store)
        .get("cmd-restart-human")
        .await
        .unwrap()
        .expect("daemon-accepted command");

    state
        .store
        .conn
        .execute(
            "DELETE FROM sessions WHERE session_id = ?1",
            libsql::params![human.session_id.0.clone()],
        )
        .await
        .unwrap();
    let same_boot = resolve_command_caller(&state, &row)
        .await
        .expect_err("same-boot session loss must remain unauthorized");
    assert_eq!(same_boot.code, nexus_contracts::codes::UNAUTHORIZED);

    DaemonState::new(&state.store)
        .set_boot_epoch("boot_restarted", 2)
        .await
        .unwrap();
    let rebound = state
        .identity
        .register(human_register("restart-human", "ck_restart_human"))
        .await
        .unwrap();
    assert_ne!(
        rebound.session_id, human.session_id,
        "a fresh daemon registration must exercise the new-session boundary"
    );
    let caller = resolve_command_caller(&state, &row)
        .await
        .expect("daemon-validated human authority must survive a boot change");
    assert_eq!(caller.name, "restart-human");
    assert_eq!(caller.session, human.session_id);
    assert_eq!(caller.agent_id, None);
    assert_eq!(caller.project, "default");
    assert_eq!(caller.tier, Tier::Admin);

    let forged = NewCommandIntent {
        command_id: "cmd-forged-restart-human".into(),
        kind: command_kinds::thread::CREATE.into(),
        project: "default".into(),
        caller_name: "restart-human".into(),
        caller_session_id: Some(human.session_id.0.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(human.session_id.0.clone()),
        caller_client_key: Some("ck_restart_human".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({"name": "forged-restart", "members": []}).to_string(),
        created_at: 2,
    };
    CommandIntents::new(&state.store)
        .insert_pending(forged)
        .await
        .unwrap();
    let forged = CommandIntents::new(&state.store)
        .get("cmd-forged-restart-human")
        .await
        .unwrap()
        .unwrap();
    let error = resolve_command_caller(&state, &forged)
        .await
        .expect_err("an unattested durable row must not gain restart authority");
    assert_eq!(error.code, nexus_contracts::codes::UNAUTHORIZED);
}

#[tokio::test]
async fn split_daemon_restart_executes_the_pre_restart_validated_human_command() {
    let path = std::env::temp_dir().join(format!(
        "nexus-command-caller-restart-{}-{}.db",
        std::process::id(),
        now()
    ));
    let human_session;
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let state = AppState::wire(Arc::new(daemon.compatibility_store()), &Config::default());
        // Fixture registers the human session directly without minting a session_mints row.
        state.process_identity_policy.write().unwrap().enforce_session_mint = false;
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_split_accept", 1)
            .await
            .unwrap();
        let human = state
            .identity
            .register(human_register(
                "split-restart-human",
                "ck_split_restart_human",
            ))
            .await
            .unwrap();
        human_session = human.session_id.0.clone();
        let response = crate::daemon::daemon_ipc::handle_request(
            &state,
            "boot-token",
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "boot-token".into(),
                request_id: "rpc-split-restart-human".into(),
                caller: Some(DaemonIpcCaller {
                    name: Some("split-restart-human".into()),
                    project: "default".into(),
                    session_id: Some(human_session.clone()),
                    agent_id: None,
                    runtime_id: Some(human_session.clone()),
                    client_key: Some("ck_split_restart_human".into()),
                    kind: Kind::Human,
                    locality: Locality::Local,
                    access: None,
                    principal_id: None,
                    tier: Tier::Admin,
                    device_authority: None,
                }),
                call: DaemonIpcCall::Enqueue {
                    command_id: "cmd-split-restart-human".into(),
                    kind: command_kinds::thread::CREATE.into(),
                    params: serde_json::json!({
                        "name": "split-restart-boundary",
                        "members": []
                    }),
                    idempotency_key: None,
                    retry_failed: false,
                },
            },
        )
        .await;
        assert!(response.error.is_none(), "{:?}", response.error);
        let row = CommandIntents::new(&state.store)
            .get("cmd-split-restart-human")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.caller_validated_boot_epoch.as_deref(),
            Some("boot_split_accept")
        );
    }

    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let state = AppState::wire(Arc::new(daemon.compatibility_store()), &Config::default());
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_split_restarted", 2)
            .await
            .unwrap();
        assert!(Sessions::new(&state.store)
            .find_by_session_id(&SessionId(human_session.clone()))
            .await
            .unwrap()
            .is_none());
        assert!(process_next(&state).await.unwrap());
        let row = CommandIntents::new(&state.store)
            .get("cmd-split-restart-human")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.status, "done", "{:?}", row.error_json);
    }

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

#[tokio::test]
async fn maintenance_reaps_terminal_command_intents_by_retention() {
    let config = Config {
        // Keep a wide wall-clock margin: the full workspace runs this async test alongside many
        // other targets, so a 50 ms "recent" row can legitimately age past a 100 ms cutoff before
        // maintenance executes. The contract under test is relative ordering, not scheduler speed.
        command_intent_retention_ms: 10_000,
        ..Config::default()
    };
    let state = test_state_with_config(
        config,
        Arc::new(FirstPromptHangs {
            calls: AtomicUsize::new(0),
        }),
    )
    .await;
    state.wait_for_runtime_identity_ready().await.unwrap();
    let repo = CommandIntents::new(&state.store);
    let ts = now();
    let alex = state
        .identity
        .register(human_register("Alex Morgan", "ck_operator"))
        .await
        .unwrap();

    repo.insert_pending(prompt_intent(
        "cmd_old_done",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "old done",
        ts - 1_000,
    ))
    .await
    .unwrap();
    repo.insert_pending(prompt_intent(
        "cmd_recent_error",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "recent error",
        ts - 1_000,
    ))
    .await
    .unwrap();
    repo.insert_pending(prompt_intent(
        "cmd_pending",
        &alex,
        "Alex Morgan",
        "ck_operator",
        "pending",
        ts - 1_000,
    ))
    .await
    .unwrap();
    repo.mark_done("cmd_old_done", r#"{"ok":true}"#, ts - 20_000)
        .await
        .unwrap();
    repo.mark_error("cmd_recent_error", r#"{"message":"recent"}"#, ts - 50)
        .await
        .unwrap();

    let mut retention_state = RetentionPolicyState::default();
    maybe_reap_operational_tables(&state, &mut retention_state)
        .await
        .unwrap();

    assert!(repo.get("cmd_old_done").await.unwrap().is_none());
    assert_eq!(
        repo.get("cmd_recent_error").await.unwrap().unwrap().status,
        "error"
    );
    assert_eq!(
        repo.get("cmd_pending").await.unwrap().unwrap().status,
        "pending"
    );
}

#[tokio::test]
async fn managed_retention_maintenance_rejects_shutdown_after_prior_table_effects() {
    let state = test_state_with_config(
        Config {
            command_intent_retention_ms: 10_000,
            ..Config::default()
        },
        Arc::new(FirstPromptHangs {
            calls: AtomicUsize::new(0),
        }),
    )
    .await;
    state.wait_for_runtime_identity_ready().await.unwrap();
    let alex = state
        .identity
        .register(human_register("Retention Operator", "retention_operator"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "retention_prior_done",
        &alex,
        "Retention Operator",
        "retention_operator",
        "done",
        now() - 30_000,
    ))
    .await
    .unwrap();
    repo.mark_done("retention_prior_done", "{}", now() - 20_000)
        .await
        .unwrap();
    state.store.identity_conn().execute("INSERT INTO agent_runtimes(runtime_id,agent_id,harness,active,started_at,stopped_at) VALUES('retention_managed','retention_agent','other',0,1,2)", ()).await.unwrap();
    state
        .drain_model_reporting_for_shutdown(Duration::from_secs(2))
        .await
        .unwrap();
    let error = maybe_reap_operational_tables(&state, &mut RetentionPolicyState::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("not admitting runtime retention"),
        "{error}"
    );
    assert!(
        error.to_string().contains("earlier operational cleanup"),
        "{error}"
    );
    assert!(
        repo.get("retention_prior_done").await.unwrap().is_none(),
        "earlier table work remains committed"
    );
    assert!(nexus_store::repos::AgentRuntimes::new(&state.store)
        .find_by_runtime_id("retention_managed")
        .await
        .unwrap()
        .is_some());
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

#[tokio::test]
async fn acceptance_timer_wins_keeps_delivery_uncertain_immutable_after_late_receipt() {
    use nexus_contracts::ports::{
        PromptAcceptanceFence, PromptAcceptanceOutcome, PromptAcceptanceReceipt,
        PromptFenceDecision, PromptTransportReceipt,
    };
    use nexus_contracts::{EventSink, WsEvent};
    use tokio::sync::oneshot;

    struct DelayedReceipt(oneshot::Receiver<PromptTransportReceipt>);

    #[async_trait::async_trait]
    impl PromptAcceptanceReceipt for DelayedReceipt {
        async fn wait(self: Box<Self>) -> PromptTransportReceipt {
            self.0.await.unwrap()
        }
    }

    struct DelayedAcceptanceExec {
        receipt_rx: Mutex<Option<oneshot::Receiver<PromptTransportReceipt>>>,
        entered: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for DelayedAcceptanceExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            unimplemented!()
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn submit_prompt_for_acceptance(
            &self,
            _: &SessionId,
            _: String,
            _: Arc<dyn EventSink>,
            _: WsEvent,
            fence: Arc<dyn PromptAcceptanceFence>,
        ) -> PromptAcceptanceOutcome {
            match fence.acquire_before_shutdown().await {
                PromptFenceDecision::DeferredForShutdown => {
                    PromptAcceptanceOutcome::DeferredForShutdown
                }
                PromptFenceDecision::Armed(guard) => {
                    assert!(guard.try_enter(), "attempt must enter before timer fires");
                    drop(guard);
                    self.entered.notify_one();
                    let rx = self.receipt_rx.lock().unwrap().take().unwrap();
                    PromptAcceptanceOutcome::Submitted(Box::new(DelayedReceipt(rx)))
                }
            }
        }
    }

    let (receipt_tx, receipt_rx) = oneshot::channel();
    let entered = Arc::new(Notify::new());
    let exec = Arc::new(DelayedAcceptanceExec {
        receipt_rx: Mutex::new(Some(receipt_rx)),
        entered: entered.clone(),
    });
    let state = test_state_with_turn_exec(exec).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_tw_unit"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_tw_acp").await;
    Sessions::new(&state.store)
        .set_transport(&SessionId("s_tw_acp".into()), "acp")
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    let mut row = prompt_intent("cmd_tw_real", &operator, "operator", "ck_tw_unit", "hi", 1);
    row.request_json = serde_json::json!({
        "name": "target",
        "agentId": "a_exact",
        "expectedSessionId": "s_tw_acp",
        "text": "hi",
        "clientMessageId": "cm_tw_real"
    })
    .to_string();
    repo.insert_pending(row).await.unwrap();

    // Run real command_worker::process_next: 250ms test budget expires while receipt_rx is held!
    assert!(process_next(&state).await.unwrap());
    let settled = repo.get("cmd_tw_real").await.unwrap().unwrap();
    assert_eq!(settled.status, "error");
    let err: Value = serde_json::from_str(settled.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err["code"], codes::DELIVERY_UNCERTAIN);

    // Late write confirmation arrives AFTER timer won -> row MUST stay -32011 immutable!
    let _ = receipt_tx.send(PromptTransportReceipt::AcceptedWritten);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(repo.get("cmd_tw_real").await.unwrap().unwrap(), settled);
    // And -32011 must never be re-claimed/replayed!
    assert!(!process_next(&state).await.unwrap());
}

#[tokio::test]
async fn idle_native_queue_session_claims_operator_prompt_despite_older_pending_delivery_obligation(
) {
    struct IdleNativeQueueExec {
        native_session: SessionId,
        prompted: Mutex<Vec<(SessionId, String)>>,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for IdleNativeQueueExec {
        fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
            recipient == &self.native_session
        }
        fn active_turn_sessions(&self) -> Vec<SessionId> {
            // Explicitly idle: no active turn in flight.
            Vec::new()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
            self.prompted
                .lock()
                .unwrap()
                .push((recipient.clone(), text));
            Ok(())
        }
        async fn prompt_observed(
            &self,
            recipient: &SessionId,
            text: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> PortResult<()> {
            self.prompt(recipient, text).await
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "nexus-t368-idle-native-queue-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let daemon_store = nexus_store::DaemonStore::open(db_path.to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let native_session = SessionId("s_triage_idle".into());
    let non_native_session = SessionId("s_legacy_idle".into());
    let exec = Arc::new(IdleNativeQueueExec {
        native_session: native_session.clone(),
        prompted: Mutex::new(Vec::new()),
    });
    let mut state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec.clone());
    state.session_mints = Arc::new(crate::daemon::session_mint::SessionMintService::in_memory());

    let operator = state
        .identity
        .register(human_register("owner", "ck_owner_worker"))
        .await
        .unwrap();

    for (session_id, name, agent_id) in [
        ("s_triage_idle", "triage", "a_triage_idle"),
        ("s_legacy_idle", "legacy", "a_legacy_idle"),
    ] {
        nexus_store::repos::Agents::new(&state.store)
            .create(nexus_store::repos::NewAgent {
                agent_id: agent_id.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(session_id.into()),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_{session_id}")),
                client_key: Some(format!("ck_{session_id}")),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET agent_id = ?2 WHERE session_id = ?1",
                libsql::params![session_id, agent_id],
            )
            .await
            .unwrap();
        nexus_store::repos::delivery_obligations::DeliveryObligations::new(&state.store)
            .insert(
                nexus_store::repos::delivery_obligations::NewDeliveryObligation {
                    message_id: format!("m_stalled_{name}"),
                    recipient_agent_id: agent_id.into(),
                    recipient_runtime_id: Some(session_id.into()),
                    payload_json: "{}".into(),
                    dedupe_key: format!("m_stalled_{name}:{agent_id}"),
                    attempt: 0,
                    state: "pending".into(),
                    created_at: nexus_common::now() - 10_000 + 10,
                },
            )
            .await
            .unwrap();
    }

    let repo = CommandIntents::new(&state.store);
    let mut legacy_cmd = prompt_intent(
        "cmd_legacy_blocked",
        &operator,
        "owner",
        "ck_owner_worker",
        "hello legacy",
        20,
    );
    legacy_cmd.request_json = serde_json::json!({
        "name": "legacy",
        "text": "hello legacy",
        "clientMessageId": "cm_legacy_blocked"
    })
    .to_string();
    repo.insert_pending(legacy_cmd).await.unwrap();

    let mut coordinator_cmd = prompt_intent(
        "cmd_triage_immediate",
        &operator,
        "owner",
        "ck_owner_worker",
        "hello triage",
        21,
    );
    coordinator_cmd.request_json = serde_json::json!({
        "name": "triage",
        "text": "hello triage",
        "clientMessageId": "cm_triage_immediate"
    })
    .to_string();
    repo.insert_pending(coordinator_cmd).await.unwrap();

    assert!(
        process_next_for_lane(&state, WorkerLane::HarnessPrompt)
            .await
            .unwrap(),
        "idle native-queue session must claim and dispatch operator prompt despite older pending delivery_obligation"
    );
    let coordinator_row = repo.get("cmd_triage_immediate").await.unwrap().unwrap();
    assert_eq!(coordinator_row.status, "done");
    assert_eq!(
        exec.prompted.lock().unwrap().as_slice(),
        &[(native_session, "hello triage".to_string())]
    );

    // Non-native-queue session must still wait behind its older unsettled delivery obligation.
    assert!(!process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    let legacy_row = repo.get("cmd_legacy_blocked").await.unwrap().unwrap();
    assert_eq!(legacy_row.status, "pending");
    assert!(
        exec.prompted
            .lock()
            .unwrap()
            .iter()
            .all(|(sid, _)| sid != &non_native_session),
        "non-native-queue session must not bypass older unsettled delivery"
    );

    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(db_path.with_extension("db-wal"));
    let _ = std::fs::remove_file(db_path.with_extension("db-shm"));
}

#[tokio::test]
async fn busy_presence_agent_is_not_held_offline_on_dm_and_still_holds_truly_offline_agent() {
    struct RecordingExec {
        delivered: Mutex<Vec<SessionId>>,
        notified: Notify,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for RecordingExec {
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn inject_turn(&self, recipient: &SessionId, _: &NexusBatch) -> PortResult<()> {
            self.delivered.lock().unwrap().push(recipient.clone());
            self.notified.notify_waiters();
            Ok(())
        }
        async fn inject_turn_observed(
            &self,
            recipient: &SessionId,
            _: &NexusBatch,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> nexus_contracts::InjectResult<()> {
            self.delivered.lock().unwrap().push(recipient.clone());
            self.notified.notify_waiters();
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
    }

    let exec = Arc::new(RecordingExec {
        delivered: Mutex::new(Vec::new()),
        notified: Notify::new(),
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let busy_session = SessionId("s_triage_busy".into());
    let offline_session = SessionId("s_cold_offline".into());

    for (session_id, name, presence) in [
        ("s_triage_busy", "triage", "busy"),
        ("s_cold_offline", "cold", "offline"),
    ] {
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId(session_id.into()),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_{session_id}")),
                client_key: Some(format!("ck_{session_id}")),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        state.ensure_agent_loop("default", name).await;
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET presence = ?2 WHERE session_id = ?1",
                libsql::params![session_id, presence],
            )
            .await
            .unwrap();
    }

    state.hold_cold_dm_target(Some("triage"), None).await;
    state.hold_cold_dm_target(Some("cold"), None).await;

    for (msg_id, session, body) in [
        ("m_busy_dm", &busy_session, "hello busy triage"),
        ("m_offline_dm", &offline_session, "hello cold agent"),
    ] {
        nexus_store::repos::Messages::new(&state.store)
            .insert(&nexus_contracts::Message {
                id: nexus_contracts::MessageId(msg_id.into()),
                project: nexus_contracts::ProjectId("default".into()),
                from: "owner".into(),
                scope: nexus_contracts::Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                summary: None,
                provenance: nexus_contracts::Provenance {
                    from: "owner".into(),
                    kind: nexus_contracts::Kind::Human,
                    locality: Default::default(),
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                created_at: 100,
                auto_reply: false,
                relay: None,
            })
            .await
            .unwrap();
        state
            .realtime
            .enqueue(session, &nexus_contracts::MessageId(msg_id.into()))
            .await
            .unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while !exec.delivered.lock().unwrap().contains(&busy_session)
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        exec.delivered.lock().unwrap().contains(&busy_session),
        "nexus status busy must NOT be treated as durably_offline by hold_cold_dm_target"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !exec.delivered.lock().unwrap().contains(&offline_session),
        "truly offline agent must still be held Offline by hold_cold_dm_target"
    );
}

#[test]
fn is_presence_durably_offline_only_treats_none_and_offline_as_cold() {
    use crate::daemon::app::is_presence_durably_offline;

    assert!(is_presence_durably_offline(None));
    assert!(is_presence_durably_offline(Some("offline")));
    assert!(!is_presence_durably_offline(Some("online")));
    assert!(!is_presence_durably_offline(Some("busy")));
}

#[tokio::test]
async fn status_busy_rpc_followed_by_dm_send_rpc_injects_within_two_seconds() {
    struct LivePtyExec {
        delivered: Mutex<Vec<(SessionId, Vec<String>)>>,
        notified: Notify,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for LivePtyExec {
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
            self.delivered.lock().unwrap().push((
                recipient.clone(),
                batch.message_ids.iter().map(|id| id.0.clone()).collect(),
            ));
            self.notified.notify_waiters();
            Ok(())
        }
        async fn inject_turn_observed(
            &self,
            recipient: &SessionId,
            batch: &NexusBatch,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> nexus_contracts::InjectResult<()> {
            self.delivered.lock().unwrap().push((
                recipient.clone(),
                batch.message_ids.iter().map(|id| id.0.clone()).collect(),
            ));
            self.notified.notify_waiters();
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
    }

    let exec = Arc::new(LivePtyExec {
        delivered: Mutex::new(Vec::new()),
        notified: Notify::new(),
    });
    let state = test_state_with_turn_exec(exec.clone()).await;

    // 1. Create a live headed PTY agent and a sender.
    let agent_session = SessionId("s_triage_rpc".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: agent_session.clone(),
            name: Some("triage".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_triage_rpc".into()),
            client_key: Some("ck_triage_rpc".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    state.ensure_agent_loop("default", "triage").await;

    let sender_reg = state
        .identity
        .register(human_register("prism", "ck_prism_rpc"))
        .await
        .unwrap();

    let agent_caller = Caller {
        session: agent_session.clone(),
        agent_id: None,
        name: "triage".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let sender_caller = Caller {
        session: sender_reg.session_id.clone(),
        agent_id: Some(nexus_contracts::AgentId("a_sender".into())),
        name: "prism".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    // 2. Agent calls `status` RPC with `state: "busy"`.
    let status_resp = crate::daemon::routing::route_request(
        &state,
        Some(agent_caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "status".into(),
            params: Some(serde_json::json!({ "state": "busy", "work": "working on lens" })),
        },
    )
    .await;
    let status_out = status_resp.result.expect("status RPC must succeed");
    assert_eq!(status_out["presence"], "busy");

    // 3. Sender sends a DM through the `send` RPC (which runs `hold_cold_dm_target` before fan-out).
    let _carrier = state.identity_dispatch.gate("agt_other").write_owned().await;
    let _runtime = state.identity_dispatch.gate("a_other").write_owned().await;
    let send_resp = crate::daemon::routing::route_request(
        &state,
        Some(sender_caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "send".into(),
            params: Some(
                serde_json::to_value(nexus_contracts::SendRequest {
                    to: nexus_contracts::SendTarget::Dm {
                        name: Some("triage".into()),
                        agent_id: None,
                    },
                    summary: None,
                    body: "ping while busy".into(),
                    mention: Vec::new(),
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    let send_out = send_resp.result.expect("send RPC must succeed");
    let send_parsed: nexus_contracts::send::Ack = serde_json::from_value(send_out).unwrap();
    let msg_id = send_parsed.message_id.0;

    // 4. The live headed PTY agent MUST receive the injected batch within 2 seconds.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if exec
            .delivered
            .lock()
            .unwrap()
            .iter()
            .any(|(sid, ids)| sid == &agent_session && ids.contains(&msg_id))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "busy PTY agent did not receive DM {msg_id} within 2s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn pty_already_live_ensure_harness_live_resets_offline_hold_to_wakeable() {
    struct FakeLiveHarnessInput {
        received: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for FakeLiveHarnessInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn send_turn_observed(
            &self,
            text: &str,
            observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
        ) -> Result<(), String> {
            observer.accepted().await;
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            nexus_pty::PromptReadiness::Ready
        }
        fn headed_acp_turns(&self) -> bool {
            true
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let session = SessionId("s_pty_already_live".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("triage-pty".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_pty_already_live".into()),
            client_key: Some("ck_pty_already_live".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    let fake_input = Arc::new(FakeLiveHarnessInput {
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(session.clone(), fake_input.clone());

    // Place the session behind an Offline hold in AgentRegistry, then restore durable presence to
    // online so ensure_harness_live takes the AlreadyLive PTY branch.
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'offline' WHERE session_id = ?1",
            libsql::params![session.0.as_str()],
        )
        .await
        .unwrap();
    state.hold_cold_dm_target(Some("triage-pty"), None).await;
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'online' WHERE session_id = ?1",
            libsql::params![session.0.as_str()],
        )
        .await
        .unwrap();

    nexus_store::repos::Messages::new(&state.store)
        .insert(&nexus_contracts::Message {
            id: nexus_contracts::MessageId("m_pty_wake".into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "prism".into(),
            scope: nexus_contracts::Scope::Dm,
            thread: None,
            topic: None,
            body: "wake already-live pty".into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "prism".into(),
                kind: nexus_contracts::Kind::Human,
                locality: Default::default(),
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
    state
        .realtime
        .enqueue(&session, &nexus_contracts::MessageId("m_pty_wake".into()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        fake_input.received.lock().unwrap().is_empty(),
        "held Offline session must not deliver before ensure_harness_live"
    );

    // Calling ensure_harness_live on the already-live PTY must call make_live_agent_wakeable,
    // clearing the stale Offline hold and draining the queued message.
    let ensured = state
        .ensure_harness_live("triage-pty", "default")
        .await
        .unwrap();
    assert_eq!(ensured, session);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while fake_input.received.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !fake_input.received.lock().unwrap().is_empty(),
        "PTY AlreadyLive path must call make_live_agent_wakeable and drain queued mail"
    );
}

#[tokio::test]
async fn pty_already_live_stale_row_after_completed_pause_preserves_paused_and_never_injects() {
    struct NoInjectPtyInput {
        received: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for NoInjectPtyInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn send_turn_observed(
            &self,
            text: &str,
            observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
        ) -> Result<(), String> {
            observer.accepted().await;
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            nexus_pty::PromptReadiness::Ready
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let session = SessionId("s_pty_stale_pause".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("triage-stale-pause".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_pty_stale_pause".into()),
            client_key: Some("ck_pty_stale_pause".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    let fake_input = Arc::new(NoInjectPtyInput {
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(session.clone(), fake_input.clone());
    state
        .ensure_agent_loop("default", "triage-stale-pause")
        .await;

    // Capture a stale unpaused SessionRow BEFORE the agent pauses itself.
    let stale_row = Sessions::new(&state.store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert!(!stale_row.paused);

    // Complete a real `status paused` RPC so durable `paused=true` and registry `Paused` are set.
    let agent_caller = Caller {
        session: session.clone(),
        agent_id: None,
        name: "triage-stale-pause".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let status_resp = crate::daemon::routing::route_request(
        &state,
        Some(agent_caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "status".into(),
            params: Some(serde_json::json!({ "state": "paused" })),
        },
    )
    .await;
    assert!(status_resp.result.is_some());
    let registry = state.wake_registry().expect("wake registry");
    assert_eq!(registry.get(&session), nexus_dispatch::AgentState::Paused);

    // Enqueue a pending bus message while paused.
    nexus_store::repos::Messages::new(&state.store)
        .insert(&nexus_contracts::Message {
            id: nexus_contracts::MessageId("m_paused_no_inject".into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "prism".into(),
            scope: nexus_contracts::Scope::Dm,
            thread: None,
            topic: None,
            body: "must not inject while paused".into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "prism".into(),
                kind: nexus_contracts::Kind::Human,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 300,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    state
        .realtime
        .enqueue(
            &session,
            &nexus_contracts::MessageId("m_paused_no_inject".into()),
        )
        .await
        .unwrap();

    // Drive the real `ensure_harness_live_row` path with the stale unpaused row.
    let ensured = state.ensure_harness_live_row(stale_row).await.unwrap();
    assert_eq!(ensured, session);

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        registry.get(&session),
        nexus_dispatch::AgentState::Paused,
        "AlreadyLive repair with stale unpaused row must preserve Paused state"
    );
    assert!(
        fake_input.received.lock().unwrap().is_empty(),
        "AlreadyLive repair after completed pause must inject ZERO messages"
    );
}

#[tokio::test]
async fn pty_already_live_preserves_provider_limited_and_active_busy_states() {
    struct StaticPtyInput {
        received: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for StaticPtyInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn send_turn_observed(
            &self,
            text: &str,
            observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
        ) -> Result<(), String> {
            observer.accepted().await;
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            nexus_pty::PromptReadiness::Ready
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let registry = state.wake_registry().expect("wake registry");

    for (session_id, name, initial_state) in [
        (
            "s_pty_provider_limited",
            "triage-pl",
            nexus_dispatch::AgentState::ProviderLimited,
        ),
        (
            "s_pty_active_busy",
            "triage-busy-reg",
            nexus_dispatch::AgentState::Busy,
        ),
    ] {
        let session = SessionId(session_id.into());
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: session.clone(),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("hs_{session_id}")),
                client_key: Some(format!("ck_{session_id}")),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        let fake_input = Arc::new(StaticPtyInput {
            received: Mutex::new(Vec::new()),
        });
        state
            .pty_supervisor()
            .expect("wire_pty installs pty supervisor")
            .transport()
            .bind(session.clone(), fake_input.clone());
        registry.set(&session, initial_state);

        let ensured = state.ensure_harness_live(name, "default").await.unwrap();
        assert_eq!(ensured, session);
        assert_eq!(
            registry.get(&session),
            initial_state,
            "AlreadyLive repair must not overwrite {initial_state:?} with Idle"
        );
        assert!(fake_input.received.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn pty_already_live_raced_against_stop_does_not_overwrite_offline_or_wake() {
    struct StopRacePtyInput {
        alive: AtomicBool,
        received: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for StopRacePtyInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn send_turn_observed(
            &self,
            text: &str,
            observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
        ) -> Result<(), String> {
            observer.accepted().await;
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            if self.is_alive() {
                nexus_pty::PromptReadiness::Ready
            } else {
                nexus_pty::PromptReadiness::NotReady("backend_dead".into())
            }
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let session = SessionId("s_pty_stop_race".into());
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("triage-stop-race".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_pty_stop_race".into()),
            client_key: Some("ck_pty_stop_race".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();

    let fake_input = Arc::new(StopRacePtyInput {
        alive: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(session.clone(), fake_input.clone());

    let registry = state.wake_registry().expect("wake registry");
    registry.set(&session, nexus_dispatch::AgentState::Offline);

    // Enqueue a pending message that must NOT be delivered if stop wins before repair.
    nexus_store::repos::Messages::new(&state.store)
        .insert(&nexus_contracts::Message {
            id: nexus_contracts::MessageId("m_stop_race".into()),
            project: nexus_contracts::ProjectId("default".into()),
            from: "prism".into(),
            scope: nexus_contracts::Scope::Dm,
            thread: None,
            topic: None,
            body: "must not wake stopped agent".into(),
            summary: None,
            provenance: nexus_contracts::Provenance {
                from: "prism".into(),
                kind: nexus_contracts::Kind::Human,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 400,
            auto_reply: false,
            relay: None,
        })
        .await
        .unwrap();
    state
        .realtime
        .enqueue(&session, &nexus_contracts::MessageId("m_stop_race".into()))
        .await
        .unwrap();

    // Hold the presence_transition lock so `ensure_harness_live` completes `ensure_via_two_stage`
    // (`AlreadyLive`) and parks right before the conditional repair.
    let gate = state.store.lock_presence_transition().await;
    let ensure_task = tokio::spawn({
        let state = state.clone();
        async move {
            state
                .ensure_harness_live("triage-stop-race", "default")
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    // While `ensure_harness_live` is parked before repair, a stop wins: durable presence becomes
    // offline, the PTY binding is torn down, and registry stays Offline.
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'offline' WHERE session_id = ?1",
            libsql::params![session.0.as_str()],
        )
        .await
        .unwrap();
    fake_input.alive.store(false, Ordering::SeqCst);
    registry.set(&session, nexus_dispatch::AgentState::Offline);
    drop(gate);

    let ensured = ensure_task.await.unwrap().unwrap();
    assert_eq!(ensured, session);
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(
        registry.get(&session),
        nexus_dispatch::AgentState::Offline,
        "stop winning before AlreadyLive repair must keep registry Offline"
    );
    assert!(
        fake_input.received.lock().unwrap().is_empty(),
        "stop winning before AlreadyLive repair must not wake or inject mail"
    );
}

/// T-539 round 4 (N-P1-2): a Lens prompt reported natively queued while its delivery kept
/// running in the background, which later ends with nothing submitted, goes back to pending
/// (retried), never lost; the harness sees the attempt's own deadline.
#[tokio::test]
async fn native_queued_prompt_that_later_ends_unsubmitted_returns_to_pending() {
    #[derive(Default)]
    struct LateUnsubmitted {
        calls: AtomicUsize,
        deadline_ahead: AtomicBool,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for LateUnsubmitted {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            _: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let attempt = crate::daemon::input_priority::operator_attempt()
                .expect("a Lens prompt attempt is visible to the harness");
            self.deadline_ahead.store(
                attempt.deadline > std::time::Instant::now(),
                Ordering::SeqCst,
            );
            // Still delivering: reported queued; later its paste is taken back unsubmitted.
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                (attempt.requeue)();
            });
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    let exec = Arc::new(LateUnsubmitted::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_late_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_late_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "late",
        &caller,
        "Alex Morgan",
        "ck_late_operator",
        "hello",
        1,
    ))
    .await
    .unwrap();
    process_next(&state).await.unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
    assert!(exec.deadline_ahead.load(Ordering::SeqCst));
    let row = repo.get("late").await.unwrap().unwrap();
    assert_eq!(row.status, "done");
    assert!(row
        .result_json
        .as_deref()
        .is_some_and(|result| result.contains("native_queued")));
    let mut status = row.status;
    for _ in 0..200 {
        status = repo.get("late").await.unwrap().unwrap().status;
        if status == "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(status, "pending", "returned to pending for retry");
    let row = repo.get("late").await.unwrap().unwrap();
    assert!(row.result_json.is_none() && row.error_json.is_none());
    // Retried: the next claim runs it again.
    process_next(&state).await.unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 2);
}

/// T-539 round 5 (R4-P2-1) / round 6 (R5-P2-4): a held Lens prompt that ends "nothing
/// submitted" is pending again at once (a daemon restart never strands it "queued"), but the
/// prompt worker claims it only after a backoff that grows with its attempts, never re-pasting
/// it at once. A restart (which forgets the backoff) retries it at once.
#[tokio::test]
async fn late_unsubmitted_prompt_requeue_is_pending_at_once_and_claimed_after_its_backoff() {
    #[derive(Default)]
    struct LateUnsubmitted {
        calls: AtomicUsize,
        backoff_ms: std::sync::Mutex<Vec<u128>>,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for LateUnsubmitted {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            _: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let attempt = crate::daemon::input_priority::operator_attempt().expect("attempt");
            let backoff = (attempt.requeue)();
            self.backoff_ms.lock().unwrap().push(backoff.as_millis());
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    let exec = Arc::new(LateUnsubmitted::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_backoff_operator"))
        .await
        .unwrap();
    state
        .identity
        .register(human_register("Target Human", "ck_backoff_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "backoff",
        &caller,
        "Alex Morgan",
        "ck_backoff_operator",
        "hello",
        1,
    ))
    .await
    .unwrap();
    let pending_soon = || async {
        for _ in 0..100 {
            if repo.get("backoff").await.unwrap().unwrap().status == "pending" {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        false
    };
    let started = std::time::Instant::now();
    process_next(&state).await.unwrap();
    assert!(pending_soon().await, "pending again at once, durable");
    // The prompt lane honours the backoff: nothing is claimed within it.
    assert!(
        claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
            .await
            .unwrap()
            .is_none(),
        "claimed within the backoff"
    );
    let row = loop {
        if let Some(row) = claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
            .await
            .unwrap()
        {
            break row;
        }
        assert!(started.elapsed() < Duration::from_secs(3), "never claimed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(started.elapsed() >= Duration::from_millis(300));
    complete_claimed_row(&state, row, WorkerLane::HarnessPrompt)
        .await
        .unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 2);
    let backoffs = exec.backoff_ms.lock().unwrap().clone();
    assert_eq!(backoffs.len(), 2);
    assert!(backoffs[0] >= 300, "{backoffs:?}");
    assert!(
        backoffs[1] > backoffs[0],
        "grows with attempts: {backoffs:?}"
    );
    // A daemon restart forgets the backoff; the pending row is retried at once.
    assert!(pending_soon().await);
    state.prompt_retry_not_before.lock().unwrap().clear();
    assert!(claim_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn tagged_prompt_missing_receipt_is_audited_and_stays_written_in_lens() {
    struct MissingReceipt;
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for MissingReceipt {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            text: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            event: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            assert_eq!(text, "hello");
            assert!(!text.contains("[nexus:"));
            let nexus_contracts::WsEvent::AgentUpdate { data, .. } = event else {
                panic!("expected the accepted-input event");
            };
            assert_eq!(data["text"], "hello");
            Err(ContractError {
                code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
                message: "no matching native input id".into(),
            })
        }
    }
    let state = test_state_with_turn_exec(Arc::new(MissingReceipt)).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_audit_operator"))
        .await
        .unwrap();
    let target = state
        .identity
        .register(human_register("Target Human", "ck_audit_target"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    let mut intent = prompt_intent(
        "audit",
        &caller,
        "Alex Morgan",
        "ck_audit_operator",
        "hello",
        1,
    );
    let mut request: PromptRequest = serde_json::from_str(&intent.request_json).unwrap();
    request.client_message_id = Some("cm_missing".into());
    intent.request_json = serde_json::to_string(&request).unwrap();
    repo.insert_pending(intent).await.unwrap();
    process_next(&state).await.unwrap();

    let settled = repo.get("audit").await.unwrap().unwrap();
    assert_eq!(settled.status, "done");
    assert!(settled.error_json.is_none());
    let result: serde_json::Value =
        serde_json::from_str(settled.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result["receipt"], "transport_written");
    assert_eq!(result["delivered"], false);
    let mut rows = state
        .store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key LIKE 'delivery_unknown:%'",
            (),
        )
        .await
        .unwrap();
    let value: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
    let audit: serde_json::Value = serde_json::from_str(&value).unwrap();
    assert_eq!(audit["messageId"], "cm_missing");
    assert_eq!(audit["session"], target.session_id.0);
    assert_eq!(audit["reason"], "no matching native input id");
    assert!(!process_next(&state).await.unwrap());
}

#[tokio::test]
async fn restarted_prompt_receipt_stays_written_and_cannot_be_reclaimed() {
    use nexus_store::repos::daemon_state::{recover_prompt_receipts, PendingPromptReceipt};

    let state = test_state().await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_restart_receipt"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "receipt_restart",
        &caller,
        "Alex Morgan",
        "ck_restart_receipt",
        "hello",
        1,
    ))
    .await
    .unwrap();
    let claim = repo.claim_next(100, 30).await.unwrap().unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&claim, 101)
        .await
        .unwrap());
    PendingPromptReceipt {
        command_id: claim.command_id.clone(),
        attempt: claim.attempts,
        message_id: "cm_restart".into(),
        session: "s_target".into(),
        harness: "claude".into(),
    }
    .arm(&state.store)
    .await
    .unwrap();

    recover_prompt_receipts(&state.store).await.unwrap();
    recover_prompt_receipts(&state.store).await.unwrap();
    let row = repo.get("receipt_restart").await.unwrap().unwrap();
    assert_eq!(row.status, "done");
    assert!(row.error_json.is_none());
    assert!(repo.claim_next(500, 30).await.unwrap().is_none());
    let mut rows = state
        .store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key LIKE 'delivery_unknown:%'",
            (),
        )
        .await
        .unwrap();
    let value: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
    let audit: serde_json::Value = serde_json::from_str(&value).unwrap();
    assert_eq!(audit["messageId"], "cm_restart");
    assert_eq!(audit["harness"], "claude");
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn two_callers_sharing_client_message_id_get_distinct_command_tags_and_keep_public_client_id()
{
    struct RecordingPromptExec {
        delivered: Mutex<Vec<(SessionId, String, nexus_contracts::WsEvent)>>,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for RecordingPromptExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn prompt_observed(
            &self,
            recipient: &SessionId,
            text: String,
            events: Arc<dyn nexus_contracts::EventSink>,
            accepted_event: nexus_contracts::WsEvent,
        ) -> PortResult<()> {
            self.delivered
                .lock()
                .unwrap()
                .push((recipient.clone(), text, accepted_event.clone()));
            events.emit(accepted_event).await;
            Ok(())
        }
    }

    let exec = Arc::new(RecordingPromptExec {
        delivered: Mutex::new(Vec::new()),
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_two_callers", 1)
        .await
        .unwrap();
    let caller_a = state
        .identity
        .register(human_register("caller-a", "ck_caller_a"))
        .await
        .unwrap();
    let caller_b = state
        .identity
        .register(human_register("caller-b", "ck_caller_b"))
        .await
        .unwrap();
    let target_agent = nexus_contracts::AgentId("a_shared_t549".into());
    let target_session = SessionId("s_shared_t549".into());
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: target_agent.0.clone(),
            project: "default".into(),
            name: Some("Target Agent".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: target_session.clone(),
            name: Some("Target Agent".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&target_session, &target_agent.0)
        .await
        .unwrap();
    nexus_store::repos::AgentRuntimes::new(&state.store)
        .create(nexus_store::repos::NewAgentRuntime {
            runtime_id: target_session.0.clone(),
            agent_id: target_agent.0.clone(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);

    let mut intent_a = prompt_intent(
        "cmd_caller_a",
        &caller_a,
        "caller-a",
        "ck_caller_a",
        "body A",
        10,
    );
    intent_a.idempotency_key = Some("cm_shared".into());
    intent_a.request_json = serde_json::to_string(&PromptRequest {
        expected_session_id: Some(target_session.clone()),
        agent_id: Some(target_agent.clone()),
        name: "Target Agent".into(),
        text: "body A".into(),
        client_message_id: Some("cm_shared".into()),
    })
    .unwrap();

    let mut intent_b = prompt_intent(
        "cmd_caller_b",
        &caller_b,
        "caller-b",
        "ck_caller_b",
        "body B",
        11,
    );
    intent_b.idempotency_key = Some("cm_shared".into());
    intent_b.request_json = serde_json::to_string(&PromptRequest {
        expected_session_id: Some(target_session.clone()),
        agent_id: Some(target_agent.clone()),
        name: "Target Agent".into(),
        text: "body B".into(),
        client_message_id: Some("cm_shared".into()),
    })
    .unwrap();

    let resumed_a = repo
        .insert_pending_or_resume_with_validated_caller(intent_a.clone(), "boot_two_callers")
        .await
        .unwrap();
    let resumed_b = repo
        .insert_pending_or_resume_with_validated_caller(intent_b, "boot_two_callers")
        .await
        .unwrap();
    assert_eq!(resumed_a, "cmd_caller_a");
    assert_eq!(resumed_b, "cmd_caller_b");
    assert_ne!(resumed_a, resumed_b);

    assert!(process_next(&state).await.unwrap());
    assert!(process_next(&state).await.unwrap());
    assert!(!process_next(&state).await.unwrap());

    // Retrying caller A with the same clientMessageId resumes cmd_caller_a and does not resend.
    let mut retry_a = intent_a;
    retry_a.command_id = "cmd_caller_a_retry".into();
    let retry_resumed = repo
        .insert_pending_or_resume_with_validated_caller(retry_a, "boot_two_callers")
        .await
        .unwrap();
    assert_eq!(retry_resumed, "cmd_caller_a");
    assert!(!process_next(&state).await.unwrap());

    let delivered = exec.delivered.lock().unwrap();
    assert_eq!(delivered.len(), 2);
    assert_eq!(delivered[0].0, target_session);
    assert_eq!(delivered[1].0, target_session);
    assert_eq!(delivered[0].1, "body A");
    assert_eq!(delivered[1].1, "body B");
    assert!(!delivered[0].1.contains("[nexus:"));
    assert!(!delivered[1].1.contains("[nexus:"));

    for (expected_name, expected_body, (_, _, event)) in [
        ("caller-a", "body A", &delivered[0]),
        ("caller-b", "body B", &delivered[1]),
    ] {
        let nexus_contracts::WsEvent::AgentUpdate {
            session_id,
            kind,
            data,
        } = event
        else {
            panic!("expected UserInput AgentUpdate");
        };
        assert_eq!(session_id, &target_session);
        assert_eq!(*kind, nexus_contracts::AgentUpdateKind::UserInput);
        assert_eq!(data["text"], expected_body);
        assert_eq!(data["clientMessageId"], "cm_shared");
        assert_eq!(data["name"], expected_name);
    }
}

#[tokio::test]
async fn busy_deferred_backoff_grows_past_tight_loop_and_idle_retry_hold_stays_none() {
    let state = test_state().await;
    assert_eq!(
        state.next_prompt_retry_hold_remaining(),
        None,
        "idle worker must not shorten POLL_INTERVAL when no retry holds are active"
    );

    let operator = state
        .identity
        .register(human_register("operator", "ck_busy_backoff"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "cmd_busy_backoff",
        &operator,
        "operator",
        "ck_busy_backoff",
        "hello",
        1,
    ))
    .await
    .unwrap();
    let mut row = repo.get("cmd_busy_backoff").await.unwrap().unwrap();
    for (attempts, expected_ms) in [
        (1, 50), (2, 100), (3, 200), (4, 400), (5, 800),
        (6, 1600), (7, 3200), (8, 5000), (10, 5000), (i64::MAX, 5000),
    ] {
        row.attempts = attempts;
        assert_eq!(
            busy_deferred_backoff(&row),
            Duration::from_millis(expected_ms),
            "attempts={attempts}"
        );
    }

    // Active hold clamps prompt lane sleep to remaining duration (<= 60ms).
    state.hold_prompt_retry(
        "s_retry_active".into(),
        std::time::Instant::now() + Duration::from_millis(60),
    );
    let remaining = state
        .next_prompt_retry_hold_remaining()
        .expect("active hold must report remaining duration");
    assert!(
        remaining > Duration::ZERO && remaining <= Duration::from_millis(60),
        "unexpected remaining duration: {remaining:?}"
    );
    state.prompt_retry_not_before.lock().unwrap().clear();

    // A recorded hold that expired right before sleep returns Some(ZERO) once so the worker
    // retries immediately, then cleans up and returns None on the next idle pass.
    state.hold_prompt_retry(
        "s_retry_expired".into(),
        std::time::Instant::now()
            .checked_sub(Duration::from_millis(5))
            .unwrap_or_else(std::time::Instant::now),
    );
    assert_eq!(
        state.next_prompt_retry_hold_remaining(),
        Some(Duration::ZERO)
    );
    assert_eq!(state.next_prompt_retry_hold_remaining(), None);
}

#[tokio::test]
async fn native_queued_prompt_closes_on_later_harness_confirmation_for_all_harnesses() {
    struct NativeQueueExec {
        captured: Mutex<Vec<(Arc<dyn nexus_contracts::EventSink>, nexus_contracts::WsEvent)>>,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for NativeQueueExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            _: String,
            events: Arc<dyn nexus_contracts::EventSink>,
            accepted_event: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            self.captured
                .lock()
                .unwrap()
                .push((events, accepted_event));
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    for (harness, transport) in [
        ("claude", "pty"),
        ("antigravity", "pty"),
        ("codex", "codex-appserver"),
    ] {
        let exec = Arc::new(NativeQueueExec {
            captured: Mutex::new(Vec::new()),
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_t591", 1)
            .await
            .unwrap();
        let operator = state
            .identity
            .register(human_register("operator", "ck_t591"))
            .await
            .unwrap();
        let agent_id = nexus_contracts::AgentId(format!("a_{harness}"));
        let session_id = SessionId(format!("s_{harness}"));
        state.presence.registry().attach(
            &session_id,
            crate::daemon::services::presence::TransportHandle::EventLoop,
        );
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: agent_id.0.clone(),
                project: "default".into(),
                name: Some(harness.into()),
                default_harness: Some(harness.into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: session_id.clone(),
                name: Some(harness.into()),
                agent: Some(harness.into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: None,
                cwd: None,
                project: "default".into(),
                transport: Some(transport.into()),
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .set_agent_id(&session_id, &agent_id.0)
            .await
            .unwrap();
        nexus_store::repos::AgentRuntimes::new(&state.store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: session_id.0.clone(),
                agent_id: agent_id.0.clone(),
                harness: harness.into(),
                cwd: None,
                transport: Some(transport.into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        let repo = CommandIntents::new(&state.store);
        let command_id = format!("cmd_{harness}_nq");
        let mut intent = prompt_intent(
            &command_id,
            &operator,
            "operator",
            "ck_t591",
            "follow up",
            10,
        );
        intent.idempotency_key = Some(format!("cm_{harness}"));
        intent.request_json = serde_json::to_string(&PromptRequest {
            expected_session_id: Some(session_id.clone()),
            agent_id: Some(agent_id.clone()),
            name: harness.into(),
            text: "follow up".into(),
            client_message_id: Some(format!("cm_{harness}")),
        })
        .unwrap();
        repo.insert_pending_or_resume_with_validated_caller(intent, "boot_t591")
            .await
            .unwrap();

        assert!(process_next(&state).await.unwrap());

        let queue = nexus_store::repos::CommandQueue::new(&state.store);
        let queued = queue
            .snapshot_with_active_sessions(None, Some(&agent_id), &[])
            .await
            .unwrap();
        assert_eq!(queued.commands.len(), 1, "harness={harness}");
        assert_eq!(queued.commands[0].native_queued, Some(true), "harness={harness}");
        let seq_before = queued.seq;

        // Harness later confirms delivery from its native JSON record.
        let (sink, event) = exec.captured.lock().unwrap().pop().unwrap();
        sink.emit(event).await;

        let closed = queue
            .snapshot_with_active_sessions(None, Some(&agent_id), &[])
            .await
            .unwrap();
        assert_eq!(closed.commands.len(), 1, "harness={harness}");
        assert_eq!(
            closed.commands[0].state,
            nexus_contracts::CommandQueueState::Completed,
            "harness={harness}"
        );
        assert_eq!(closed.commands[0].native_queued, None, "harness={harness}");
        assert!(closed.seq > seq_before, "harness={harness}");

        let page = queue.events_after(seq_before).await.unwrap();
        assert_eq!(page.events.len(), 1, "harness={harness}");
        assert_eq!(page.events[0].command_id, command_id, "harness={harness}");
        assert_eq!(page.events[0].native_queued, None, "harness={harness}");

        let row = repo.get(&command_id).await.unwrap().unwrap();
        let result: serde_json::Value =
            serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["delivered"], true, "harness={harness}");
        assert!(result.get("receipt").is_none(), "harness={harness}");
    }
}

#[tokio::test]
async fn native_queued_prompt_closes_when_confirmed_during_admission_and_stays_open_on_unknown() {
    struct FastOrUnknownExec {
        emit_before_return: bool,
        unknown_on_confirm: bool,
        captured: Mutex<Vec<Arc<dyn nexus_contracts::EventSink>>>,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for FastOrUnknownExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            _: String,
            events: Arc<dyn nexus_contracts::EventSink>,
            accepted_event: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            if self.emit_before_return {
                events.emit(accepted_event).await;
            } else if self.unknown_on_confirm {
                self.captured.lock().unwrap().push(events);
            }
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    // Case 1: harness confirms delivery before admit_operator_prompt returns NativeQueued.
    {
        let exec = Arc::new(FastOrUnknownExec {
            emit_before_return: true,
            unknown_on_confirm: false,
            captured: Mutex::new(Vec::new()),
        });
        let state = test_state_with_turn_exec(exec).await;
        state.presence.registry().attach(
            &SessionId("s_fast".into()),
            crate::daemon::services::presence::TransportHandle::EventLoop,
        );
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_fast", 1)
            .await
            .unwrap();
        let operator = state
            .identity
            .register(human_register("operator", "ck_fast"))
            .await
            .unwrap();
        exact_test_agent(&state).await;
        bind_exact_test_runtime(&state, "s_fast").await;
        let repo = CommandIntents::new(&state.store);
        let mut intent = prompt_intent("cmd_fast", &operator, "operator", "ck_fast", "hi", 10);
        intent.idempotency_key = Some("cm_fast".into());
        intent.request_json = serde_json::to_string(&PromptRequest {
            expected_session_id: Some(SessionId("s_fast".into())),
            agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
            name: "exact target".into(),
            text: "hi".into(),
            client_message_id: Some("cm_fast".into()),
        })
        .unwrap();
        repo.insert_pending_or_resume_with_validated_caller(intent, "boot_fast")
            .await
            .unwrap();
        assert!(process_next(&state).await.unwrap());

        let snapshot = nexus_store::repos::CommandQueue::new(&state.store)
            .snapshot_with_active_sessions(
                None,
                Some(&nexus_contracts::AgentId("a_exact".into())),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(snapshot.commands.len(), 1);
        assert_eq!(snapshot.commands[0].native_queued, None);
    }

    // Case 2: harness reports delivery unknown -> must NOT falsely mark delivered:true.
    {
        let exec = Arc::new(FastOrUnknownExec {
            emit_before_return: false,
            unknown_on_confirm: true,
            captured: Mutex::new(Vec::new()),
        });
        let state = test_state_with_turn_exec(exec.clone()).await;
        state.presence.registry().attach(
            &SessionId("s_unk".into()),
            crate::daemon::services::presence::TransportHandle::EventLoop,
        );
        DaemonState::new(&state.store)
            .set_boot_epoch("boot_unk", 1)
            .await
            .unwrap();
        let operator = state
            .identity
            .register(human_register("operator", "ck_unk"))
            .await
            .unwrap();
        exact_test_agent(&state).await;
        bind_exact_test_runtime(&state, "s_unk").await;
        let repo = CommandIntents::new(&state.store);
        let mut intent = prompt_intent("cmd_unk", &operator, "operator", "ck_unk", "hi", 10);
        intent.idempotency_key = Some("cm_unk".into());
        intent.request_json = serde_json::to_string(&PromptRequest {
            expected_session_id: Some(SessionId("s_unk".into())),
            agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
            name: "exact target".into(),
            text: "hi".into(),
            client_message_id: Some("cm_unk".into()),
        })
        .unwrap();
        repo.insert_pending_or_resume_with_validated_caller(intent, "boot_unk")
            .await
            .unwrap();
        assert!(process_next(&state).await.unwrap());

        let sink = exec.captured.lock().unwrap().pop().unwrap();
        sink.input_delivery_unknown("disappeared from native queue")
            .await;

        let row = repo.get("cmd_unk").await.unwrap().unwrap();
        let result: serde_json::Value =
            serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["delivered"], false);
        assert_eq!(result["receipt"], "native_queued");
    }
}

#[tokio::test]
async fn same_id_daemon_restart_and_respawn_fence_old_native_queued_without_mutating_started_at() {
    struct AlwaysNativeQueueExec;
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for AlwaysNativeQueueExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            _: &SessionId,
            _: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    let state = test_state_with_turn_exec(Arc::new(AlwaysNativeQueueExec)).await;
    state.presence.registry().attach(
        &SessionId("s_same".into()),
        crate::daemon::services::presence::TransportHandle::EventLoop,
    );
    let daemon_state = DaemonState::new(&state.store);
    let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
    let repo = CommandIntents::new(&state.store);
    let queue = nexus_store::repos::CommandQueue::new(&state.store);

    daemon_state.set_boot_epoch("boot_before", 100).await.unwrap();
    let operator = state
        .identity
        .register(human_register("operator", "ck_restart"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_same").await;
    let initial_started_at = runtimes
        .find_by_runtime_id("s_same")
        .await
        .unwrap()
        .unwrap()
        .started_at;

    let enqueue = |cmd_id: &str, cm_id: &str, created_at: i64| {
        let mut intent = prompt_intent(cmd_id, &operator, "operator", "ck_restart", "follow up", created_at);
        intent.idempotency_key = Some(cm_id.into());
        intent.request_json = serde_json::to_string(&PromptRequest {
            expected_session_id: Some(SessionId("s_same".into())),
            agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
            name: "exact target".into(),
            text: "follow up".into(),
            client_message_id: Some(cm_id.into()),
        })
        .unwrap();
        intent
    };

    repo.insert_pending_or_resume_with_validated_caller(enqueue("cmd_pre", "cm_pre", 200), "boot_before")
        .await
        .unwrap();
    assert!(process_next(&state).await.unwrap());

    // Current-owner positive before restart.
    let snap1 = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(snap1.commands[0].native_queued, Some(true));

    // Daemon restarts into boot_after and adopts the same runtime ID with started_at retained.
    daemon_state.set_boot_epoch("boot_after", 500).await.unwrap();
    runtimes.mark_live("s_same").await.unwrap();
    assert_eq!(
        runtimes.find_by_runtime_id("s_same").await.unwrap().unwrap().started_at,
        initial_started_at
    );

    let snap2 = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(snap2.commands[0].native_queued, None);
    let events2 = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events2
            .iter()
            .find(|e| e.command_id == "cmd_pre" && e.state == nexus_contracts::CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        None
    );
    // Persisted result keeps delivered=false (no fabricated delivery).
    let pre_result: serde_json::Value =
        serde_json::from_str(repo.get("cmd_pre").await.unwrap().unwrap().result_json.as_deref().unwrap())
            .unwrap();
    assert_eq!(pre_result["delivered"], false);
    assert_eq!(pre_result["receipt"], "native_queued");

    // New prompt under boot_after surfaces native_queued=Some(true).
    repo.insert_pending_or_resume_with_validated_caller(enqueue("cmd_post", "cm_post", 600), "boot_after")
        .await
        .unwrap();
    assert!(process_next(&state).await.unwrap());
    let snap3 = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(
        snap3.commands.iter().find(|c| c.command_id == "cmd_pre").unwrap().native_queued,
        None
    );
    assert_eq!(
        snap3.commands.iter().find(|c| c.command_id == "cmd_post").unwrap().native_queued,
        Some(true)
    );

    // Same-boot stop + same-ID reactivation retains started_at but fences cmd_post.
    runtimes.stop("s_same").await.unwrap();
    runtimes.set_active("s_same", true).await.unwrap();
    assert_eq!(
        runtimes.find_by_runtime_id("s_same").await.unwrap().unwrap().started_at,
        initial_started_at
    );
    let snap4 = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(
        snap4.commands.iter().find(|c| c.command_id == "cmd_post").unwrap().native_queued,
        None
    );
}

#[tokio::test]
async fn mid_admission_stop_and_revive_fences_old_native_queued_and_allows_successor() {
    struct MidAdmissionRebindExec {
        store: Arc<Store>,
        rebind_once: AtomicBool,
    }
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for MidAdmissionRebindExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            panic!("no bus delivery")
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!()
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn admit_operator_prompt(
            &self,
            session: &SessionId,
            _: String,
            _: Arc<dyn nexus_contracts::EventSink>,
            _: nexus_contracts::WsEvent,
        ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
            if self.rebind_once.swap(false, Ordering::SeqCst) {
                let runtimes = nexus_store::repos::AgentRuntimes::new(&self.store);
                runtimes.stop(&session.0).await.unwrap();
                let activated = runtimes
                    .activate_selected(&session.0, "a_exact", &[])
                    .await
                    .unwrap();
                assert!(matches!(
                    activated,
                    nexus_store::repos::agent_runtimes::SelectedRuntimeActivation::Applied(_)
                ));
            }
            Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
        }
    }

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let exec = Arc::new(MidAdmissionRebindExec {
        store: store.clone(),
        rebind_once: AtomicBool::new(true),
    });
    // This fixture drives prompt admission directly, not daemon startup revive. With startup
    // revive enabled the background boot capture marks the live runtime pending, and the claim
    // guard rightly holds new prompts for that runtime until recovery settles.
    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_with_turn_exec(store, &config, exec);
    state.presence.registry().attach(
        &SessionId("s_mid".into()),
        crate::daemon::services::presence::TransportHandle::EventLoop,
    );
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_mid", 100)
        .await
        .unwrap();
    let operator = state
        .identity
        .register(human_register("operator", "ck_mid"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_mid").await;

    let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
    let repo = CommandIntents::new(&state.store);
    let queue = nexus_store::repos::CommandQueue::new(&state.store);
    let initial_started_at = runtimes
        .find_by_runtime_id("s_mid")
        .await
        .unwrap()
        .unwrap()
        .started_at;

    let enqueue = |cmd_id: &str, cm_id: &str, created_at: i64| {
        let mut intent = prompt_intent(cmd_id, &operator, "operator", "ck_mid", "follow up", created_at);
        intent.idempotency_key = Some(cm_id.into());
        intent.request_json = serde_json::to_string(&PromptRequest {
            expected_session_id: Some(SessionId("s_mid".into())),
            agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
            name: "exact target".into(),
            text: "follow up".into(),
            client_message_id: Some(cm_id.into()),
        })
        .unwrap();
        intent
    };

    // Prompt 1: runtime stops and reactivates (same ID, started_at retained) MID-admission.
    // Pre-admission ownership capture must fence it under the successor binding.
    repo.insert_pending_or_resume_with_validated_caller(enqueue("cmd_mid_old", "cm_mid_old", 200), "boot_mid")
        .await
        .unwrap();
    assert!(process_next(&state).await.unwrap());
    assert_eq!(
        runtimes.find_by_runtime_id("s_mid").await.unwrap().unwrap().started_at,
        initial_started_at
    );

    let snap_after_old = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(
        snap_after_old
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_mid_old")
            .unwrap()
            .native_queued,
        None
    );
    let events_after_old = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events_after_old
            .iter()
            .find(|e| e.command_id == "cmd_mid_old" && e.state == nexus_contracts::CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        None
    );
    let old_result: serde_json::Value = serde_json::from_str(
        repo.get("cmd_mid_old")
            .await
            .unwrap()
            .unwrap()
            .result_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(old_result["delivered"], false);
    assert_eq!(old_result["receipt"], "native_queued");

    // Prompt 2: admitted cleanly under the successor binding -> exposes native_queued=Some(true)
    // in both snapshot and transitions.
    repo.insert_pending_or_resume_with_validated_caller(enqueue("cmd_mid_new", "cm_mid_new", 300), "boot_mid")
        .await
        .unwrap();
    assert!(process_next(&state).await.unwrap());

    let snap_after_new = queue
        .snapshot_with_active_sessions(None, Some(&nexus_contracts::AgentId("a_exact".into())), &[])
        .await
        .unwrap();
    assert_eq!(
        snap_after_new
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_mid_old")
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        snap_after_new
            .commands
            .iter()
            .find(|c| c.command_id == "cmd_mid_new")
            .unwrap()
            .native_queued,
        Some(true)
    );
    let events_after_new = queue.events_after(0).await.unwrap().events;
    assert_eq!(
        events_after_new
            .iter()
            .find(|e| e.command_id == "cmd_mid_old" && e.state == nexus_contracts::CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        None
    );
    assert_eq!(
        events_after_new
            .iter()
            .find(|e| e.command_id == "cmd_mid_new" && e.state == nexus_contracts::CommandQueueState::Completed)
            .unwrap()
            .native_queued,
        Some(true)
    );
}

#[tokio::test]
async fn harness_compact_retries_headed_pre_entry_deferred_and_fails_on_terminal_error() {
    let exec = Arc::new(ExactDispatchSpy::default());
    exec.compact_results
        .lock()
        .unwrap()
        .push_back(Err(ContractError {
            code: -32004,
            message: nexus_pty::headed_pre_entry_deferred_error(
                "human draft active in headed raw PTY composer",
            ),
        }));
    exec.compact_results.lock().unwrap().push_back(Ok(()));

    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1089_compact"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_t1089").await;

    let repo = CommandIntents::new(&state.store);
    let mut deferred_cmd = prompt_intent(
        "cmd_t1089_compact_retry",
        &operator,
        "operator",
        "ck_t1089_compact",
        "",
        1,
    );
    deferred_cmd.kind = command_kinds::harness::COMPACT.into();
    deferred_cmd.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": "s_t1089",
        "name": "exact target",
    })
    .to_string();
    repo.insert_pending(deferred_cmd).await.unwrap();

    // Attempt 1 hits headed_pre_entry_deferred: must NOT settle as error; returns to pending
    // with a per-session backoff hold.
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());
    let after_first = repo.get("cmd_t1089_compact_retry").await.unwrap().unwrap();
    assert_eq!(
        after_first.status, "pending",
        "headed_pre_entry_deferred must return harness.compact to pending, not error: {after_first:?}"
    );
    assert_eq!(after_first.attempts, 1);
    assert!(after_first.error_json.is_none());
    assert!(
        state
            .compact_retry_held_sessions()
            .iter()
            .any(|s| s == "s_t1089"),
        "deferred harness.compact must apply per-session retry backoff"
    );

    // While within backoff window, HarnessCompact lane must not spin-claim the held session.
    assert!(!process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());

    // Once backoff clears (e.g. composer clears / boundary ready), retry succeeds cleanly.
    state.clear_prompt_retry_hold(&SessionId("s_t1089".into()));
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());
    let after_second = repo.get("cmd_t1089_compact_retry").await.unwrap().unwrap();
    assert_eq!(after_second.status, "done", "{after_second:?}");
    assert_eq!(after_second.attempts, 2);

    // Non-deferred terminal error must still settle as error immediately without retrying.
    exec.compact_results
        .lock()
        .unwrap()
        .push_back(Err(ContractError {
            code: -32004,
            message: "headed raw PTY exited before its input prompt rendered".into(),
        }));
    let mut terminal_cmd = prompt_intent(
        "cmd_t1089_compact_terminal",
        &operator,
        "operator",
        "ck_t1089_compact",
        "",
        2,
    );
    terminal_cmd.kind = command_kinds::harness::COMPACT.into();
    terminal_cmd.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": "s_t1089",
        "name": "exact target",
    })
    .to_string();
    repo.insert_pending(terminal_cmd).await.unwrap();
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());
    let terminal_row = repo.get("cmd_t1089_compact_terminal").await.unwrap().unwrap();
    assert_eq!(terminal_row.status, "error", "{terminal_row:?}");
    assert_eq!(terminal_row.attempts, 1);
}

#[tokio::test]
async fn acp_turn_release_clears_prompt_retry_hold_for_immediate_queued_drain() {
    use nexus_contracts::ports::{
        PromptAcceptanceFence, PromptAcceptanceOutcome, PromptAcceptanceReceipt,
        PromptFenceDecision, PromptTransportReceipt,
    };
    use nexus_contracts::{EventSink, WsEvent};

    struct BusyThenIdleAcpExec {
        busy: AtomicBool,
        captured_fence: Mutex<Option<Arc<dyn PromptAcceptanceFence>>>,
        delivered: Mutex<Vec<String>>,
    }

    struct ReadyReceipt;

    #[async_trait::async_trait]
    impl PromptAcceptanceReceipt for ReadyReceipt {
        async fn wait(self: Box<Self>) -> PromptTransportReceipt {
            PromptTransportReceipt::AcceptedWritten
        }
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for BusyThenIdleAcpExec {
        async fn launch(&self, _: SpawnRequest) -> Result<SpawnResponse, ContractError> {
            unreachable!()
        }
        async fn remove(&self, _: RemoveRequest) -> Result<RemoveResponse, ContractError> {
            unreachable!()
        }
        async fn inject_turn(
            &self,
            _: &SessionId,
            _: &NexusBatch,
        ) -> Result<(), ContractError> {
            Ok(())
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn submit_prompt_for_acceptance(
            &self,
            _: &SessionId,
            text: String,
            _: Arc<dyn EventSink>,
            _: WsEvent,
            fence: Arc<dyn PromptAcceptanceFence>,
        ) -> PromptAcceptanceOutcome {
            if self.busy.load(Ordering::Acquire) {
                return PromptAcceptanceOutcome::BusyDeferred;
            }
            match fence.acquire_before_shutdown().await {
                PromptFenceDecision::DeferredForShutdown => {
                    PromptAcceptanceOutcome::DeferredForShutdown
                }
                PromptFenceDecision::Armed(guard) => {
                    assert!(guard.try_enter());
                    drop(guard);
                    self.busy.store(true, Ordering::Release);
                    *self.captured_fence.lock().unwrap() = Some(fence);
                    self.delivered.lock().unwrap().push(text);
                    PromptAcceptanceOutcome::Submitted(Box::new(ReadyReceipt))
                }
            }
        }
    }

    let exec = Arc::new(BusyThenIdleAcpExec {
        busy: AtomicBool::new(false),
        captured_fence: Mutex::new(None),
        delivered: Mutex::new(Vec::new()),
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1168_drain"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_t1168_acp").await;
    let sid = SessionId("s_t1168_acp".into());
    Sessions::new(&state.store)
        .set_transport(&sid, "acp")
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    let mk_prompt = |id: &str, text: &str, created_at: i64| {
        let mut row = prompt_intent(id, &operator, "operator", "ck_t1168_drain", text, created_at);
        row.request_json = serde_json::json!({
            "name": "target",
            "agentId": "a_exact",
            "expectedSessionId": "s_t1168_acp",
            "text": text,
            "clientMessageId": format!("cm_{id}")
        })
        .to_string();
        row
    };

    repo.insert_pending(mk_prompt("cmd_t1168_p1", "first turn", 1))
        .await
        .unwrap();
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    assert_eq!(
        repo.get("cmd_t1168_p1").await.unwrap().unwrap().status,
        "done"
    );

    repo.insert_pending(mk_prompt("cmd_t1168_p2", "queued follow-up", 2))
        .await
        .unwrap();
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    assert_eq!(
        repo.get("cmd_t1168_p2").await.unwrap().unwrap().status,
        "pending",
        "queued follow-up must defer cleanly without cancelling Turn 1"
    );
    assert!(
        state.is_prompt_retry_held(&sid),
        "BusyDeferred must arm per-session retry backoff while Turn 1 is active"
    );

    exec.busy.store(false, Ordering::Release);
    let fence = exec
        .captured_fence
        .lock()
        .unwrap()
        .take()
        .expect("Turn 1 captured acceptance fence");
    fence.notify_turn_released();

    assert!(
        !state.is_prompt_retry_held(&sid),
        "notify_turn_released must clear prompt_retry_not_before immediately so queued ACP prompts do not stall behind backoff"
    );
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    assert_eq!(
        repo.get("cmd_t1168_p2").await.unwrap().unwrap().status,
        "done"
    );
    assert_eq!(
        *exec.delivered.lock().unwrap(),
        vec!["first turn".to_string(), "queued follow-up".to_string()]
    );
}

#[derive(Default)]
struct PrePasteRaceExec {
    active: AtomicBool,
    session: Mutex<Option<SessionId>>,
    calls: AtomicUsize,
    interrupts: AtomicUsize,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for PrePasteRaceExec {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Ok(())
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("race tests use bound session")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("race tests use bound session")
    }
    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.session.lock().unwrap().as_ref() == Some(recipient)
    }
    fn admits_operator_prompt_while_busy(&self, _: &SessionId) -> bool {
        false
    }
    fn active_turn_sessions(&self) -> Vec<SessionId> {
        if !self.active.load(Ordering::SeqCst) {
            return Vec::new();
        }
        self.session.lock().unwrap().clone().into_iter().collect()
    }
    async fn prompt(&self, recipient: &SessionId, _: String) -> PortResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.session.lock().unwrap() = Some(recipient.clone());
        Ok(())
    }
    async fn interrupt_active_turn(&self, _: &SessionId) -> PortResult<()> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn stop_vs_claim_race_cancels_pre_stop_a_without_entry_and_preserves_post_stop_b() {
    let session_id = "s_t1038_stop_race";
    let exec = Arc::new(PrePasteRaceExec {
        active: AtomicBool::new(false),
        session: Mutex::new(Some(SessionId(session_id.into()))),
        ..Default::default()
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1038_race"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, session_id).await;

    let repo = CommandIntents::new(&state.store);
    let make_prompt = |id: &str, cm_id: &str, text: &str, at: i64| NewCommandIntent {
        command_id: id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "metadata".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_t1038_race".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "exact target",
            "agentId": "a_exact",
            "expectedSessionId": session_id,
            "sessionId": session_id,
            "text": text,
            "clientMessageId": cm_id,
        })
        .to_string(),
        created_at: if (1..1_000_000_000_000).contains(&at) {
            nexus_common::now() - 10_000 + at
        } else {
            at
        },
    };

    repo.insert_pending(make_prompt(
        "cmd_race_a",
        "cm_race_a",
        "pre-stop A",
        nexus_common::now(),
    ))
    .await
    .unwrap();
    // Non-prompt pending command on the same target must never be cancelled by Stop.
    let mut warm_intent = make_prompt(
        "cmd_race_warm",
        "cm_race_warm",
        "warm",
        nexus_common::now() + 1,
    );
    warm_intent.kind = command_kinds::harness::WARM.into();
    repo.insert_pending(warm_intent).await.unwrap();

    // Claim A BEFORE Stop arrives (simulates concurrent command_worker claim right before Stop).
    let (row_a, stop_fence_a) = claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("A claimed before Stop");
    assert_eq!(row_a.command_id, "cmd_race_a");

    // Now Stop arrives: bumps stop_epoch for session_id and leaves non-prompt commands intact.
    let caller = nexus_contracts::Caller {
        session: operator.session_id.clone(),
        agent_id: operator.agent_id.clone(),
        name: "operator".into(),
        project: "metadata".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let stop_resp = crate::daemon::routing::route_request(
        &state,
        Some(caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "interrupt".into(),
            params: Some(
                serde_json::to_value(InterruptRequest {
                    expected_session_id: Some(SessionId(session_id.into())),
                    agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
                    name: "exact target".into(),
                    client_message_id: Some("cm_race_stop".into()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert_eq!(stop_resp.result.expect("stop ok")["interrupted"], true);
    assert_eq!(exec.interrupts.load(Ordering::SeqCst), 1);

    // Enqueue B AFTER Stop returned.
    repo.insert_pending(make_prompt("cmd_race_b", "cm_race_b", "post-stop B", 3))
        .await
        .unwrap();

    // Now complete A's pre-Stop claim: Stop fence must settle A cancelled with ZERO transport call.
    complete_claimed_row_with_fence(&state, row_a, WorkerLane::HarnessPrompt, stop_fence_a)
        .await
        .unwrap();
    assert_eq!(
        exec.calls.load(Ordering::SeqCst),
        0,
        "pre-Stop claimed A must never reach transport prompt"
    );
    let row_a_after = repo.get("cmd_race_a").await.unwrap().unwrap();
    assert_eq!(row_a_after.status, "cancelled");
    let err_a: serde_json::Value =
        serde_json::from_str(row_a_after.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_a["reason"], "interrupted");
    assert_eq!(err_a["code"], -32004);
    let res_a: serde_json::Value =
        serde_json::from_str(row_a_after.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_a["accepted"], false);
    assert_eq!(res_a["interrupted"], true);
    assert_eq!(res_a["delivered"], false);

    let mut evt_rows = state
        .store
        .identity_conn()
        .query(
            "SELECT state FROM command_intent_events WHERE command_id = 'cmd_race_a' ORDER BY seq ASC",
            (),
        )
        .await
        .unwrap();
    let mut a_states = Vec::new();
    while let Some(r) = evt_rows.next().await.unwrap() {
        a_states.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(a_states, vec!["queued", "claimed", "cancelled"]);
    assert_eq!(
        repo.get("cmd_race_warm").await.unwrap().unwrap().status,
        "pending"
    );

    // B inserted after Stop must still be pending and execute normally once claimed.
    assert_eq!(
        repo.get("cmd_race_b").await.unwrap().unwrap().status,
        "pending"
    );
    let (row_b, stop_fence_b) = claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("B must be claimable after Stop");
    assert_eq!(row_b.command_id, "cmd_race_b");
    complete_claimed_row_with_fence(&state, row_b, WorkerLane::HarnessPrompt, stop_fence_b)
        .await
        .unwrap();
    assert_eq!(
        repo.get("cmd_race_b").await.unwrap().unwrap().status,
        "done"
    );
    assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pre_paste_busy_race_returns_claimed_prompt_to_pending_when_session_turns_busy() {
    let session_id = "s_t1038_busy_race";
    let exec = Arc::new(PrePasteRaceExec {
        active: AtomicBool::new(false),
        session: Mutex::new(Some(SessionId(session_id.into()))),
        ..Default::default()
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1038_busy_race"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, session_id).await;

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_busy_race".into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "metadata".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_t1038_busy_race".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "exact target",
            "agentId": "a_exact",
            "expectedSessionId": session_id,
            "sessionId": session_id,
            "text": "defers if turn goes busy",
            "clientMessageId": "cm_busy_race",
        })
        .to_string(),
        created_at: nexus_common::now(),
    })
    .await
    .unwrap();

    // Claim while idle, then flip the target turn busy BEFORE execution enters transport.
    let (row, stop_fence) = claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("idle prompt claimed");
    exec.active.store(true, Ordering::SeqCst);

    complete_claimed_row_with_fence(&state, row, WorkerLane::HarnessPrompt, stop_fence)
        .await
        .unwrap();
    assert_eq!(
        exec.calls.load(Ordering::SeqCst),
        0,
        "pre-entry busy check must block prompt when turn became busy after claim"
    );
    let deferred = repo.get("cmd_busy_race").await.unwrap().unwrap();
    assert_eq!(deferred.status, "pending");
    assert_eq!(deferred.attempts, 1);

    // Once the turn ends and retry backoff is cleared, the prompt delivers normally.
    exec.active.store(false, Ordering::SeqCst);
    state.prompt_retry_not_before.lock().unwrap().clear();
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    assert_eq!(
        repo.get("cmd_busy_race").await.unwrap().unwrap().status,
        "done"
    );
    assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stop_cancels_target_despite_bad_pending_rows_and_respects_expected_runtime_id() {
    let session_id = "s_t1038_bad_rows";
    let exec = Arc::new(PrePasteRaceExec {
        active: AtomicBool::new(true),
        session: Mutex::new(Some(SessionId(session_id.into()))),
        ..Default::default()
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1038_bad_rows"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, session_id).await;

    // Cross-project duplicate agent names and legacy/corrupt malformed request_json rows:
    // drop base-5760ea0d's uniqueness and json_extract partial indexes only in this test DB
    // so we can seed both shapes and verify Stop's cancellation loop skips them safely.
    state
        .store
        .identity_conn()
        .execute("DROP INDEX idx_agents_name_unique", ())
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute("DROP INDEX IF EXISTS idx_command_intents_harness_claim_agent", ())
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute("DROP INDEX IF EXISTS idx_command_intents_harness_claim_name", ())
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute("DROP TRIGGER IF EXISTS trg_command_intent_queue_insert", ())
        .await
        .unwrap();
    state
        .store
        .identity_conn()
        .execute("DROP TRIGGER IF EXISTS trg_command_intent_queue_update", ())
        .await
        .unwrap();
    let agents = Agents::new(&state.store);
    agents
        .create(NewAgent {
            agent_id: "a_dup_a".into(),
            project: "proj-a".into(),
            name: Some("dup-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    agents
        .create(NewAgent {
            agent_id: "a_dup_b".into(),
            project: "proj-b".into(),
            name: Some("dup-worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let scoped_session = "s_t1038_scoped_a";
    let sessions = Sessions::new(&state.store);
    sessions
        .create(NewSession {
            session_id: SessionId(scoped_session.into()),
            name: Some("dup-worker".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "proj-a".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    sessions
        .set_agent_id(&SessionId(scoped_session.into()), "a_dup_a")
        .await
        .unwrap();
    nexus_store::repos::AgentRuntimes::new(&state.store)
        .create(nexus_store::repos::NewAgentRuntime {
            runtime_id: scoped_session.into(),
            agent_id: "a_dup_a".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let repo = CommandIntents::new(&state.store);
    let make_row =
        |id: &str, project: &str, request_json: String, created_at: i64| NewCommandIntent {
            command_id: id.into(),
            kind: command_kinds::harness::PROMPT.into(),
            project: project.into(),
            caller_name: "operator".into(),
            caller_session_id: Some(operator.session_id.0.clone()),
            caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
            caller_runtime_id: Some(operator.session_id.0.clone()),
            caller_client_key: Some("ck_t1038_bad_rows".into()),
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json,
            created_at,
        };

    // 1. Malformed JSON pending row must never abort Stop.
    repo.insert_pending(make_row(
        "cmd_malformed_json",
        "metadata",
        "{not-valid-json".into(),
        1,
    ))
    .await
    .unwrap();
    // 2. Cross-project ambiguous pending row in an unrelated project must never abort Stop.
    repo.insert_pending(make_row(
        "cmd_ambiguous_name",
        "default",
        serde_json::json!({
            "name": "dup-worker",
            "text": "ambiguous",
            "clientMessageId": "cm_ambig",
        })
        .to_string(),
        2,
    ))
    .await
    .unwrap();
    // 3. Same agentId with mismatched expectedRuntimeId must NOT be cancelled by Stop on session_id.
    repo.insert_pending(make_row(
        "cmd_wrong_runtime",
        "metadata",
        serde_json::json!({
            "name": "exact target",
            "agentId": "a_exact",
            "expectedRuntimeId": "s_other_runtime",
            "text": "for other runtime",
            "clientMessageId": "cm_wrong_rt",
        })
        .to_string(),
        3,
    ))
    .await
    .unwrap();
    // 4. Valid pending prompt targeting session_id MUST be cancelled cleanly.
    repo.insert_pending(make_row(
        "cmd_valid_target",
        "metadata",
        serde_json::json!({
            "name": "exact target",
            "agentId": "a_exact",
            "expectedSessionId": session_id,
            "expectedRuntimeId": session_id,
            "text": "for stopped session",
            "clientMessageId": "cm_valid_target",
        })
        .to_string(),
        4,
    ))
    .await
    .unwrap();

    let caller = nexus_contracts::Caller {
        session: operator.session_id.clone(),
        agent_id: operator.agent_id.clone(),
        name: "operator".into(),
        project: "metadata".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let stop_resp = crate::daemon::routing::route_request(
        &state,
        Some(caller),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: None,
            method: "interrupt".into(),
            params: Some(
                serde_json::to_value(InterruptRequest {
                    expected_session_id: Some(SessionId(session_id.into())),
                    agent_id: Some(nexus_contracts::AgentId("a_exact".into())),
                    name: "exact target".into(),
                    client_message_id: Some("cm_bad_rows_stop".into()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert_eq!(stop_resp.result.expect("stop ok")["interrupted"], true);
    assert_eq!(exec.interrupts.load(Ordering::SeqCst), 1);

    let cancelled_row = repo.get("cmd_valid_target").await.unwrap().unwrap();
    assert_eq!(cancelled_row.status, "cancelled");
    let res: serde_json::Value =
        serde_json::from_str(cancelled_row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res["accepted"], false);
    assert_eq!(res["delivered"], false);
    assert_eq!(res["interrupted"], true);

    assert_eq!(
        repo.get("cmd_malformed_json")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        repo.get("cmd_ambiguous_name")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        repo.get("cmd_wrong_runtime").await.unwrap().unwrap().status,
        "pending",
        "mismatched expectedRuntimeId must NOT be cancelled by Stop"
    );

    // 5. Project-scoped name resolution uses candidate.project (`proj-a`) instead of failing
    //    cross-project ambiguity, even with bad rows still present in command_intents.
    repo.insert_pending(make_row(
        "cmd_scoped_a",
        "proj-a",
        serde_json::json!({
            "name": "dup-worker",
            "text": "scoped to proj-a",
            "clientMessageId": "cm_scoped_a",
        })
        .to_string(),
        5,
    ))
    .await
    .unwrap();
    let cancelled_scoped = {
        let write_lock = state.store.write_lock();
        let _guard = write_lock.lock().await;
        repo.cancel_pending_prompts_for_session_under_write_lock(
            scoped_session,
            nexus_common::now(),
        )
        .await
        .unwrap()
    };
    assert_eq!(cancelled_scoped, 1);
    assert_eq!(
        repo.get("cmd_scoped_a").await.unwrap().unwrap().status,
        "cancelled"
    );
    assert_eq!(
        repo.get("cmd_ambiguous_name")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
}

#[derive(Default)]
struct StopAtSecondCheckExec {
    calls: AtomicUsize,
    on_active_turn_sessions: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for StopAtSecondCheckExec {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Ok(())
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("second-check tests use bound session")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("second-check tests use bound session")
    }
    fn accepts_prompt_while_busy(&self, _: &SessionId) -> bool {
        true
    }
    fn admits_operator_prompt_while_busy(&self, _: &SessionId) -> bool {
        false
    }
    fn active_turn_sessions(&self) -> Vec<SessionId> {
        if let Some(cb) = self.on_active_turn_sessions.lock().unwrap().take() {
            cb();
        }
        Vec::new()
    }
    async fn prompt(&self, _: &SessionId, _: String) -> PortResult<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn admit_operator_prompt(
        &self,
        _: &SessionId,
        _: String,
        _: Arc<dyn nexus_contracts::EventSink>,
        _: nexus_contracts::WsEvent,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(nexus_contracts::OperatorPromptAdmission::Submitted)
    }
}

#[tokio::test]
async fn stop_second_check_failed_cas_uncertain_and_ok_counterpart() {
    let session_id = "s_t1038_r4_second_check";
    let exec = Arc::new(StopAtSecondCheckExec::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_t1038_r4"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, session_id).await;

    let repo = CommandIntents::new(&state.store);
    let make_prompt = |id: &str, cm_id: &str, text: &str, at: i64| NewCommandIntent {
        command_id: id.into(),
        kind: command_kinds::harness::PROMPT.into(),
        project: "metadata".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_t1038_r4".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "exact target",
            "agentId": "a_exact",
            "expectedSessionId": session_id,
            "sessionId": session_id,
            "text": text,
            "clientMessageId": cm_id,
        })
        .to_string(),
        created_at: if (1..1_000_000_000_000).contains(&at) {
            nexus_common::now() - 10_000 + at
        } else {
            at
        },
    };

    // 1. Fault-injected SQLite CAS failure on Stop at the second `routing.rs` check:
    //    must NOT falsely select Interrupted/Continue and must NOT emit TurnEnd.
    repo.insert_pending(make_prompt(
        "cmd_r4_fail",
        "cm_r4_fail",
        "r4 fail",
        nexus_common::now(),
    ))
    .await
    .unwrap();
    let (row_fail, fence_fail) = claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("claim cmd_r4_fail");
    assert_eq!(row_fail.command_id, "cmd_r4_fail");

    state
        .store
        .identity_conn()
        .execute(
            "CREATE TRIGGER t1038_fail_cancel_cas \
             BEFORE UPDATE ON command_intents \
             WHEN NEW.command_id LIKE 'cmd_r4_fail%' AND NEW.status = 'cancelled' \
             BEGIN SELECT RAISE(ABORT, 'injected db failure'); END;",
            (),
        )
        .await
        .unwrap();

    let mut ws_rx = state.ws.subscribe();
    let state_stop_fail = state.clone();
    *exec.on_active_turn_sessions.lock().unwrap() = Some(Box::new(move || {
        let _guard = state_stop_fail.begin_session_stop(session_id);
    }));

    assert!(repo
        .mark_prompt_started_for_claim(&row_fail, now())
        .await
        .unwrap());
    let (outcome_fail, tracked_fail) =
        execute_prompt_attempt(&state, row_fail.clone(), now(), fence_fail.clone()).await;
    assert!(
        matches!(outcome_fail, PromptAttemptOutcome::Uncertain),
        "failed interrupted CAS must return Uncertain, never Interrupted"
    );
    assert!(
        !tracked_fail
            .as_ref()
            .is_some_and(|tracked| tracked.was_interrupted()),
        "failed CAS must not mark tracked delivery interrupted"
    );
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
    while let Ok(evt) = ws_rx.try_recv() {
        let ws_event = evt
            .params
            .as_ref()
            .and_then(|p| serde_json::from_value::<nexus_contracts::WsEvent>(p.clone()).ok());
        assert!(
            !matches!(
                ws_event,
                Some(nexus_contracts::WsEvent::AgentUpdate {
                    kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                    ..
                })
            ),
            "failed CAS must NOT emit a false TurnEnd: {evt:?}"
        );
    }
    let row_fail_after = repo.get("cmd_r4_fail").await.unwrap().unwrap();
    assert_eq!(
        row_fail_after.status, "claimed",
        "failed CAS must not falsely settle row as cancelled or done"
    );
    // Settle the direct-call claim as Uncertain (`error`) just as `complete_claimed_row_with_fence`
    // does in production so `has_claimed_prompt_for_target` allows claiming subsequent probes.
    assert!(repo
        .settle_prompt_claim(
            &row_fail_after,
            nexus_store::repos::command_intents::PromptCommandOutcome::Uncertain,
            now(),
        )
        .await
        .unwrap());

    // Also verify `complete_claimed_row_with_fence` settles the failed CAS as Uncertain (`error`)
    // rather than returning `Continue` with an unresolved `claimed` row.
    repo.insert_pending(make_prompt(
        "cmd_r4_fail_worker",
        "cm_r4_fail_worker",
        "r4 fail worker",
        2,
    ))
    .await
    .unwrap();
    let (row_fail_worker, fence_fail_worker) =
        claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
            .await
            .unwrap()
            .expect("claim cmd_r4_fail_worker");
    assert_eq!(row_fail_worker.command_id, "cmd_r4_fail_worker");
    let state_stop_fail_worker = state.clone();
    *exec.on_active_turn_sessions.lock().unwrap() = Some(Box::new(move || {
        let _guard = state_stop_fail_worker.begin_session_stop(session_id);
    }));
    complete_claimed_row_with_fence(
        &state,
        row_fail_worker,
        WorkerLane::HarnessPrompt,
        fence_fail_worker,
    )
    .await
    .unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
    while let Ok(evt) = ws_rx.try_recv() {
        let ws_event = evt
            .params
            .as_ref()
            .and_then(|p| serde_json::from_value::<nexus_contracts::WsEvent>(p.clone()).ok());
        assert!(
            !matches!(
                ws_event,
                Some(nexus_contracts::WsEvent::AgentUpdate {
                    kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                    ..
                })
            ),
            "failed CAS worker settlement must NOT emit TurnEnd: {evt:?}"
        );
    }
    assert_eq!(
        repo.get("cmd_r4_fail_worker")
            .await
            .unwrap()
            .unwrap()
            .status,
        "error",
        "failed CAS must settle as error/uncertain instead of leaving claim unresolved"
    );

    // 2. Successful counterpart: drop fault trigger and fire Stop at the second `routing.rs` check.
    state
        .store
        .identity_conn()
        .execute("DROP TRIGGER t1038_fail_cancel_cas;", ())
        .await
        .unwrap();
    repo.insert_pending(make_prompt("cmd_r4_ok", "cm_r4_ok", "r4 ok", 3))
        .await
        .unwrap();
    let (row_ok, fence_ok) = claim_next_for_lane_with_fence(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap()
        .expect("claim cmd_r4_ok");
    assert_eq!(row_ok.command_id, "cmd_r4_ok");

    let mut ws_rx_ok = state.ws.subscribe();
    let state_stop_ok = state.clone();
    *exec.on_active_turn_sessions.lock().unwrap() = Some(Box::new(move || {
        let _guard = state_stop_ok.begin_session_stop(session_id);
    }));

    complete_claimed_row_with_fence(&state, row_ok, WorkerLane::HarnessPrompt, fence_ok)
        .await
        .unwrap();
    assert_eq!(exec.calls.load(Ordering::SeqCst), 0);
    let row_ok_after = repo.get("cmd_r4_ok").await.unwrap().unwrap();
    assert_eq!(row_ok_after.status, "cancelled");
    let err_ok: serde_json::Value =
        serde_json::from_str(row_ok_after.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err_ok["reason"], "interrupted");
    assert_eq!(err_ok["code"], -32004);
    let res_ok: serde_json::Value =
        serde_json::from_str(row_ok_after.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(res_ok["accepted"], false);
    assert_eq!(res_ok["interrupted"], true);
    assert_eq!(res_ok["delivered"], false);

    let mut saw_turn_end = false;
    while let Ok(evt) = ws_rx_ok.try_recv() {
        if let Some(Ok(nexus_contracts::WsEvent::AgentUpdate {
            kind: nexus_contracts::AgentUpdateKind::TurnEnd,
            data,
            ..
        })) = evt
            .params
            .map(serde_json::from_value::<nexus_contracts::WsEvent>)
        {
            if data["status"] == "interrupted" && data["clientMessageId"] == "cm_r4_ok" {
                saw_turn_end = true;
            }
        }
    }
    assert!(saw_turn_end, "successful CAS must emit TurnEnd interrupted");
}

#[path = "stop_observation.rs"]
mod stop_observation;

#[tokio::test]
async fn stop_promotes_queued_input_only_for_the_existing_local_operator() {
    use nexus_contracts::ports::{Caller, StopMode};
    for (locality, session, tier, expected) in [
        (
            Locality::Local,
            crate::local_operator::LOCAL_OPERATOR_SESSION_ID,
            Tier::Admin,
            StopMode::DeliverQueued,
        ),
        (
            Locality::Trusted,
            crate::local_operator::LOCAL_OPERATOR_SESSION_ID,
            Tier::Admin,
            StopMode::InterruptOnly,
        ),
        (
            Locality::Local,
            "registered-human",
            Tier::Admin,
            StopMode::InterruptOnly,
        ),
    ] {
        let exec = Arc::new(InterruptSpy::default());
        let state = test_state_with_turn_exec(exec.clone()).await;
        state
            .identity
            .register(human_register("Stop Target", "ck_stop_target"))
            .await
            .unwrap();
        let response = crate::daemon::routing::route_request(
            &state,
            Some(Caller {
                agent_id: None,
                session: SessionId(session.into()),
                name: "Operator".into(),
                project: "default".into(),
                tier,
                locality,
                access: None,
                principal_id: None,
            }),
            nexus_contracts::rpc::Request {
                jsonrpc: "2.0".into(),
                id: None,
                method: "interrupt".into(),
                params: Some(serde_json::json!({"name":"Stop Target",
                    "clientMessageId":"t963-stop-policy"})),
            },
        )
        .await;
        assert!(response.error.is_none(), "{:?}", response.error);
        assert_eq!(exec.calls.load(Ordering::SeqCst), 1);
        assert_eq!(*exec.stop_modes.lock().unwrap(), vec![expected]);
    }
}

struct StopDuringBusyDeferExec {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    prompt_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for StopDuringBusyDeferExec {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Ok(())
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("unused")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("unused")
    }
    fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
        Some(true)
    }
    async fn prompt(&self, _: &SessionId, _: String) -> PortResult<()> {
        self.prompt_calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: nexus_pty::headed_pre_entry_deferred_error("transient focus miss"),
        })
    }
    async fn interrupt_active_turn(&self, _: &SessionId) -> PortResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn stop_during_busy_deferred_prompt_settles_interrupted_instead_of_requeuing() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let exec = Arc::new(StopDuringBusyDeferExec {
        entered: entered.clone(),
        release: release.clone(),
        prompt_calls: AtomicUsize::new(0),
    });
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_busy_defer_stop"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    let session_id = "s_busy_defer_stop";
    bind_exact_test_runtime(&state, session_id).await;

    let repo = CommandIntents::new(&state.store);
    let mut row = prompt_intent(
        "cmd_busy_defer_stop",
        &operator,
        "operator",
        "ck_busy_defer_stop",
        "pre-stop prompt that defers",
        nexus_common::now(),
    );
    row.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": session_id,
        "name": "exact target",
        "text": "pre-stop prompt that defers",
        "clientMessageId": "cm_busy_defer_stop",
    })
    .to_string();
    repo.insert_pending(row).await.unwrap();

    let worker_state = state.clone();
    let worker = tokio::spawn(async move {
        process_next_for_lane(&worker_state, WorkerLane::HarnessPrompt)
            .await
            .unwrap()
    });

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("claimed prompt must enter prompt execution");

    // While the prompt row is still `claimed` (so `cancel_pending_prompts_for_session_under_write_lock`
    // skips it), an operator Stop runs and bumps `SessionStopFence`.
    let stop_response = crate::daemon::routing::route_request(
        &state,
        Some(nexus_contracts::ports::Caller {
            agent_id: None,
            session: SessionId(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
            name: "Operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        }),
        nexus_contracts::rpc::Request {
            jsonrpc: "2.0".into(),
            id: Some(nexus_contracts::rpc::RequestId::Num(1)),
            method: "interrupt".into(),
            params: Some(serde_json::json!({
                "agentId": "a_exact",
                "expectedSessionId": session_id,
                "name": "exact target",
                "clientMessageId": "cm_stop_busy_defer",
            })),
        },
    )
    .await;
    assert!(stop_response.error.is_none(), "{stop_response:?}");

    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("worker must settle prompt")
            .unwrap(),
        "prompt row must have been claimed"
    );

    let settled = repo.get("cmd_busy_defer_stop").await.unwrap().unwrap();
    assert_eq!(
        settled.status, "cancelled",
        "pre-Stop BusyDeferred prompt must settle as interrupted, never return to pending: {settled:?}"
    );
    let err: serde_json::Value =
        serde_json::from_str(settled.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err["code"], -32004);
    assert_eq!(err["reason"], "interrupted");
    assert_eq!(exec.prompt_calls.load(Ordering::SeqCst), 1);
}

struct LaunchBarrierExec {
    entered_launches: AtomicUsize,
    launch_entered: Notify,
    release_launches: Notify,
    next_session_num: AtomicUsize,
    entered_prompt: AtomicBool,
    prompt_entered: Notify,
    release_prompt: Notify,
    hold_prompt: bool,
}

impl LaunchBarrierExec {
    fn new(hold_prompt: bool) -> Self {
        Self {
            entered_launches: AtomicUsize::new(0),
            launch_entered: Notify::new(),
            release_launches: Notify::new(),
            next_session_num: AtomicUsize::new(1),
            entered_prompt: AtomicBool::new(false),
            prompt_entered: Notify::new(),
            release_prompt: Notify::new(),
            hold_prompt,
        }
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for LaunchBarrierExec {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        self.entered_launches.fetch_add(1, Ordering::SeqCst);
        self.launch_entered.notify_waiters();
        if !self.hold_prompt {
            self.release_launches.notified().await;
        }
        let n = self.next_session_num.fetch_add(1, Ordering::SeqCst);
        Ok(SpawnResponse {
            session_id: SessionId(format!("s_launch_barrier_{n}")),
            agent_id: None,
            state: None,
        })
    }

    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        Ok(RemoveResponse {
            name: None,
            status: "removed".into(),
        })
    }

    async fn prompt(&self, _: &SessionId, _: String) -> PortResult<()> {
        Ok(())
    }

    async fn prompt_observed(
        &self,
        _: &SessionId,
        _: String,
        _: Arc<dyn nexus_contracts::EventSink>,
        _: nexus_contracts::WsEvent,
    ) -> PortResult<()> {
        if self.hold_prompt {
            self.entered_prompt.store(true, Ordering::SeqCst);
            self.prompt_entered.notify_waiters();
            self.release_prompt.notified().await;
        }
        Ok(())
    }
}

fn admin_spawn_intent(
    id: &str,
    caller: &nexus_contracts::RegisterResponse,
    caller_name: &str,
    caller_client_key: &str,
    name: &str,
    initial_prompt: Option<&str>,
    created_at: i64,
) -> NewCommandIntent {
    let mut req = serde_json::json!({
        "kind": "claude",
        "name": name,
        "headless": true,
    });
    if let Some(prompt) = initial_prompt {
        req["initialPrompt"] = serde_json::json!(prompt);
    }
    NewCommandIntent {
        command_id: id.into(),
        kind: command_kinds::admin::SPAWN.into(),
        project: "default".into(),
        caller_name: caller_name.into(),
        caller_session_id: Some(caller.session_id.0.clone()),
        caller_agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(caller.session_id.0.clone()),
        caller_client_key: Some(caller_client_key.into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: req.to_string(),
        created_at,
    }
}

async fn wait_for_command_terminal(
    repo: &CommandIntents<'_>,
    command_id: &str,
    timeout: Duration,
) -> CommandIntentRow {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(row) = repo.get(command_id).await.unwrap() {
            if matches!(row.status.as_str(), "done" | "error" | "cancelled") {
                return row;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for command {command_id} to settle"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn admin_spawn_does_not_block_identity_register_on_control_lane() {
    let exec = Arc::new(LaunchBarrierExec::new(false));
    let state = test_state_with_turn_exec(exec.clone()).await;
    state.wait_for_runtime_identity_ready().await.unwrap();
    let operator = state
        .identity
        .register(human_register("operator", "ck_spawn_lane_op"))
        .await
        .unwrap();
    let worker = spawn(state.clone());
    let repo = CommandIntents::new(&state.store);

    repo.insert_pending(admin_spawn_intent(
        "cmd_admin_spawn_held",
        &operator,
        "operator",
        "ck_spawn_lane_op",
        "alpha",
        None,
        1,
    ))
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while exec.entered_launches.load(Ordering::SeqCst) < 1 {
            exec.launch_entered.notified().await;
        }
    })
    .await
    .expect("admin.spawn must enter launch execution");

    // While admin.spawn is held open, identity.register (such as a harness SessionStart hook)
    // must complete promptly on WorkerLane::Control instead of deadlocking behind admin.spawn.
    let reg_req = RegisterRequest {
        agent_id: None,
        name: Some("alpha-hook".into()),
        harness: hid("claude"),
        harness_session_id: "hs_alpha_hook".into(),
        project: "default".into(),
        client_key: "ck_alpha_hook".into(),
        runtime_credential: None,
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    };
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_register_during_spawn".into(),
        kind: command_kinds::identity::REGISTER.into(),
        project: "default".into(),
        caller_name: "alpha-hook".into(),
        caller_session_id: None,
        caller_agent_id: None,
        caller_runtime_id: None,
        caller_client_key: None,
        caller_principal_id: None,
        caller_kind: Some("agent".into()),
        caller_tier: Some("agent".into()),
        idempotency_key: None,
        request_json: serde_json::to_string(&reg_req).unwrap(),
        created_at: 2,
    })
    .await
    .unwrap();

    let reg_row =
        wait_for_command_terminal(&repo, "cmd_register_during_spawn", Duration::from_secs(2)).await;
    assert_eq!(
        reg_row.status, "done",
        "identity.register must succeed while admin.spawn is still open: {reg_row:?}"
    );
    let spawn_mid = repo.get("cmd_admin_spawn_held").await.unwrap().unwrap();
    assert_eq!(
        spawn_mid.status, "claimed",
        "admin.spawn should still be held open when identity.register finishes"
    );

    exec.release_launches.notify_waiters();
    let spawn_done =
        wait_for_command_terminal(&repo, "cmd_admin_spawn_held", Duration::from_secs(2)).await;
    assert_eq!(spawn_done.status, "done", "{spawn_done:?}");

    begin_shutdown(&state).await;
    tokio::time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("worker shutdown")
        .unwrap();
}

#[tokio::test]
async fn admin_spawn_lane_ownership_and_concurrent_delete_aborts_launch() {
    assert!(WorkerLane::HarnessLaunch.owns_kind(command_kinds::admin::SPAWN));
    assert!(!WorkerLane::Control.owns_kind(command_kinds::admin::SPAWN));

    let exec = Arc::new(LaunchBarrierExec::new(true));
    let state = test_state_with_turn_exec(exec.clone()).await;
    state.wait_for_runtime_identity_ready().await.unwrap();
    let operator = state
        .identity
        .register(human_register("operator", "ck_spawn_delete_op"))
        .await
        .unwrap();
    let repo = CommandIntents::new(&state.store);

    // Pre-queue an admin.spawn before starting the worker (simulates queued row across restart).
    repo.insert_pending(admin_spawn_intent(
        "cmd_spawn_then_delete",
        &operator,
        "operator",
        "ck_spawn_delete_op",
        "ephemeral-agent",
        Some("hello"),
        1,
    ))
    .await
    .unwrap();

    // Control lane must NOT claim a pre-queued admin.spawn row.
    assert!(
        claim_next_for_lane(&state, WorkerLane::Control)
            .await
            .unwrap()
            .is_none(),
        "Control lane must not claim pre-queued admin.spawn"
    );

    let worker = spawn(state.clone());
    if tokio::time::timeout(Duration::from_secs(2), async {
        while !exec.entered_prompt.load(Ordering::SeqCst) {
            let notified = exec.prompt_entered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if exec.entered_prompt.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
    })
    .await
    .is_err()
    {
        let row = repo.get("cmd_spawn_then_delete").await.ok().flatten();
        panic!(
            "admin.spawn must reach initial prompt delivery after registration: entered_launches={} entered_prompt={} row={row:?}",
            exec.entered_launches.load(Ordering::SeqCst),
            exec.entered_prompt.load(Ordering::SeqCst),
        );
    }

    // Delete the agent on WorkerLane::Control while its admin.spawn is still in flight.
    repo.insert_pending(NewCommandIntent {
        command_id: "cmd_delete_during_spawn".into(),
        kind: command_kinds::admin::DELETE.into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: operator.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_spawn_delete_op".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json: serde_json::json!({
            "name": "ephemeral-agent",
            "kill": true,
        })
        .to_string(),
        created_at: 2,
    })
    .await
    .unwrap();

    let delete_row =
        wait_for_command_terminal(&repo, "cmd_delete_during_spawn", Duration::from_secs(2)).await;
    assert_eq!(
        delete_row.status, "done",
        "admin.delete must complete while admin.spawn is held: {delete_row:?}"
    );

    exec.release_prompt.notify_waiters();
    let spawn_row =
        wait_for_command_terminal(&repo, "cmd_spawn_then_delete", Duration::from_secs(2)).await;
    assert_eq!(
        spawn_row.status, "error",
        "in-flight admin.spawn must abort when deleted mid-launch: {spawn_row:?}"
    );
    let err: serde_json::Value =
        serde_json::from_str(spawn_row.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(err["code"], -32004);
    assert!(
        Sessions::new(&state.store)
            .find_by_name("ephemeral-agent", "default")
            .await
            .unwrap()
            .is_none(),
        "deleted agent must not be resurrected by the aborted launch"
    );

    begin_shutdown(&state).await;
    tokio::time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("worker shutdown")
        .unwrap();
}

#[tokio::test]
async fn harness_compact_passes_live_background_work_and_waits_for_foreground_turn() {
    use nexus_contracts::{EventSink, RuntimeSubagentKind, RuntimeSubagentSummary, WsEvent};

    let exec = Arc::new(ExactDispatchSpy::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_compact_turn"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_compact_turn").await;
    let session = SessionId("s_compact_turn".into());

    for (id, kind) in [
        ("sub_1", RuntimeSubagentKind::ClaudeSubagent),
        ("shell_1", RuntimeSubagentKind::BackgroundProcess),
    ] {
        state.subagents.upsert(
            &session.0,
            Some("a_exact"),
            RuntimeSubagentSummary {
                id: id.into(),
                who: id.into(),
                kind,
                task: None,
                started_at: 1,
                model: None,
                live: true,
            },
        );
    }
    let turn_event = |kind| WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind,
        data: serde_json::json!({"text": "working"}),
    };
    state.ws.emit(turn_event(nexus_contracts::AgentUpdateKind::UserInput)).await;
    assert_eq!(state.ws.is_foreground_turn_active(&session.0), Some(true));

    let repo = CommandIntents::new(&state.store);
    let mut cmd = prompt_intent("cmd_compact_turn", &operator, "operator", "ck_compact_turn", "", 1);
    cmd.kind = command_kinds::harness::COMPACT.into();
    cmd.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": "s_compact_turn",
        "name": "exact target",
    })
    .to_string();
    repo.insert_pending(cmd).await.unwrap();

    // During the foreground turn: held, nothing sent to the harness, kept pending.
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact).await.unwrap());
    let held = repo.get("cmd_compact_turn").await.unwrap().unwrap();
    assert_eq!(held.status, "pending", "{held:?}");
    assert!(held.error_json.is_none());
    assert!(exec.calls.lock().unwrap().iter().all(|(verb, _)| verb != "compact"));
    assert!(state.compact_retry_held_sessions().iter().any(|s| s == &session.0));

    // Turn ends while the background shell and subagent keep running: compaction is sent once.
    state.ws.emit(turn_event(nexus_contracts::AgentUpdateKind::TurnEnd)).await;
    state.clear_prompt_retry_hold(&session);
    assert!(state.subagents.has_live_for_runtime(&session.0));
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact).await.unwrap());
    let done = repo.get("cmd_compact_turn").await.unwrap().unwrap();
    assert_eq!(done.status, "done", "{done:?}");
    let compacts = exec
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(verb, target)| verb == "compact" && target == &session)
        .count();
    assert_eq!(compacts, 1);
}

#[tokio::test]
async fn waiting_compact_runs_before_prompt_queued_after_it_when_turn_ends() {
    use nexus_contracts::{EventSink, WsEvent};

    let exec = Arc::new(ExactDispatchSpy::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let operator = state
        .identity
        .register(human_register("operator", "ck_compact_priority"))
        .await
        .unwrap();
    exact_test_agent(&state).await;
    bind_exact_test_runtime(&state, "s_compact_priority").await;
    let session = SessionId("s_compact_priority".into());

    let turn_event = |kind| WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind,
        data: serde_json::json!({"text": "working"}),
    };
    state
        .ws
        .emit(turn_event(nexus_contracts::AgentUpdateKind::UserInput))
        .await;

    let repo = CommandIntents::new(&state.store);
    let mut compact_cmd = prompt_intent(
        "cmd_waiting_compact",
        &operator,
        "operator",
        "ck_compact_priority",
        "",
        1,
    );
    compact_cmd.kind = command_kinds::harness::COMPACT.into();
    compact_cmd.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": "s_compact_priority",
        "name": "exact target",
    })
    .to_string();
    repo.insert_pending(compact_cmd).await.unwrap();

    // Hold compact behind the active turn, then queue a later operator message.
    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());
    let mut later_prompt = prompt_intent(
        "cmd_later_prompt",
        &operator,
        "operator",
        "ck_compact_priority",
        "follow-up after compact",
        2,
    );
    later_prompt.request_json = serde_json::json!({
        "agentId": "a_exact",
        "expectedSessionId": "s_compact_priority",
        "name": "exact target",
        "text": "follow-up after compact",
    })
    .to_string();
    repo.insert_pending(later_prompt).await.unwrap();

    // Turn ends: prompt lane must yield to the waiting compact instead of jumping ahead.
    state
        .ws
        .emit(turn_event(nexus_contracts::AgentUpdateKind::TurnEnd))
        .await;
    state.clear_prompt_retry_hold(&session);
    assert!(
        !process_next_for_lane(&state, WorkerLane::HarnessPrompt)
            .await
            .unwrap(),
        "prompt queued after a waiting compact must not run before compaction"
    );
    assert_eq!(
        repo.get("cmd_later_prompt").await.unwrap().unwrap().status,
        "pending"
    );

    assert!(process_next_for_lane(&state, WorkerLane::HarnessCompact)
        .await
        .unwrap());
    assert_eq!(
        repo.get("cmd_waiting_compact")
            .await
            .unwrap()
            .unwrap()
            .status,
        "done"
    );

    // Once compaction finishes, the follow-up prompt runs.
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt)
        .await
        .unwrap());
    let order: Vec<String> = exec
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, target)| target == &session)
        .map(|(verb, _)| verb.clone())
        .collect();
    assert_eq!(order, vec!["compact".to_string(), "prompt".to_string()]);
}

#[tokio::test]
async fn slash_compact_prompt_waits_for_foreground_turn_then_compacts_once() {
    use nexus_contracts::{EventSink, WsEvent};

    let exec = Arc::new(ExactDispatchSpy::default());
    let state = test_state_with_turn_exec(exec.clone()).await;
    let caller = state
        .identity
        .register(human_register("Alex Morgan", "ck_slash_operator"))
        .await
        .unwrap();
    let target = state
        .identity
        .register(human_register("Target Human", "ck_slash_target"))
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent = 'codex', transport = 'acp' WHERE session_id = ?1",
            libsql::params![target.session_id.0.as_str()],
        )
        .await
        .unwrap();
    let session = target.session_id.clone();
    let turn_event = |kind| WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind,
        data: serde_json::json!({"text": "working"}),
    };
    state.ws.emit(turn_event(nexus_contracts::AgentUpdateKind::UserInput)).await;

    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(prompt_intent(
        "slash_compact",
        &caller,
        "Alex Morgan",
        "ck_slash_operator",
        "/compact",
        now(),
    ))
    .await
    .unwrap();
    let compacts = || {
        exec.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(verb, target)| verb == "compact" && target == &session)
            .count()
    };

    // During the foreground turn: held before entry, kept pending, nothing sent.
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt).await.unwrap());
    let held = repo.get("slash_compact").await.unwrap().unwrap();
    assert_eq!(held.status, "pending", "{held:?}");
    assert!(held.error_json.is_none(), "{held:?}");
    assert_eq!(compacts(), 0);

    assert!(
        state.prompt_retry_held_sessions().iter().any(|s| s == &session.0),
        "held slash compact must apply per-session prompt retry backoff"
    );

    // After the turn ends the same intent compacts exactly once.
    state.ws.emit(turn_event(nexus_contracts::AgentUpdateKind::TurnEnd)).await;
    state.clear_prompt_retry_hold(&session);
    assert!(process_next_for_lane(&state, WorkerLane::HarnessPrompt).await.unwrap());
    let done = repo.get("slash_compact").await.unwrap().unwrap();
    assert_eq!(done.status, "done", "{done:?}");
    assert_eq!(compacts(), 1);
    assert!(!process_next_for_lane(&state, WorkerLane::HarnessPrompt).await.unwrap());
    assert_eq!(compacts(), 1);
}

fn gateway_ingress_command_kinds() -> Vec<String> {
    let ingress_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../gateway/src/server/command/ingress.ts");
    let source = std::fs::read_to_string(&ingress_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", ingress_path.display()));
    let start = source
        .find("export const COMMAND_KINDS = {")
        .expect("COMMAND_KINDS declaration must exist in gateway ingress.ts");
    let block = &source[start..];
    let end = block
        .find("} as const;")
        .expect("COMMAND_KINDS closing `} as const;` must exist");
    let mut kinds = Vec::new();
    for line in block[..end].lines() {
        let trimmed = line.trim();
        if let Some((_, rhs)) = trimmed.split_once(':') {
            let rhs = rhs.trim();
            if let Some(rest) = rhs.strip_prefix('"') {
                if let Some(value) = rest.split('"').next() {
                    if !value.is_empty() {
                        kinds.push(value.to_string());
                    }
                }
            }
        }
    }
    assert!(
        kinds.len() >= 60,
        "expected full gateway COMMAND_KINDS list, found only {}",
        kinds.len()
    );
    kinds
}

#[tokio::test]
async fn all_gateway_command_kinds_accept_envelope_action_and_trace_ids() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.hmac_secret = "test-notify-hmac-secret".into();
    let state = AppState::wire(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let operator = state
        .identity
        .register(human_register("owner", "ck_envelope_owner"))
        .await
        .unwrap();
    let target_agent_id = "a_envelope_worker";
    nexus_store::repos::Agents::new(&state.store)
        .create(nexus_store::repos::NewAgent {
            agent_id: target_agent_id.into(),
            project: "default".into(),
            name: Some("worker".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let make_row = |command_id: String, kind: String, request_json: String| CommandIntentRow {
        command_id,
        kind,
        status: "claimed".into(),
        project: "default".into(),
        caller_name: "owner".into(),
        caller_session_id: Some(operator.session_id.0.clone()),
        caller_agent_id: None,
        caller_runtime_id: Some(operator.session_id.0.clone()),
        caller_client_key: Some("ck_envelope_owner".into()),
        caller_principal_id: None,
        caller_validated_boot_epoch: None,
        caller_device_authority_json: None,
        caller_kind: Some("local.human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json,
        result_json: None,
        error_json: None,
        attempts: 1,
        revision: 1,
        created_at: now(),
        claimed_at: Some(now()),
        started_at: Some(now()),
        lease_until: None,
        completed_at: None,
    };

    let kinds = gateway_ingress_command_kinds();
    let mut saw_mcp_effective = false;

    for (idx, kind) in kinds.iter().enumerate() {
        let payload = if kind == "mcp_hub.effective" {
            serde_json::json!({
                "agent": target_agent_id,
                "actionId": "tr_envelope_check",
                "traceId": "tr_envelope_check",
            })
        } else if kind == "inbox.consume" {
            serde_json::json!({
                "timeoutMs": 1,
                "actionId": "tr_envelope_check",
                "traceId": "tr_envelope_check",
            })
        } else {
            serde_json::json!({
                "actionId": "tr_envelope_check",
                "traceId": "tr_envelope_check",
            })
        };
        let row = make_row(format!("cmd_env_{idx}"), kind.clone(), payload.to_string());
        let res = execute(&state, row, None).await;
        if kind == "mcp_hub.effective" {
            saw_mcp_effective = true;
            if let Err(err) = &res {
                assert_ne!(
                    err.code,
                    codes::INVALID_PARAMS,
                    "mcp_hub.effective with actionId and traceId must pass parameter parsing, got: {}",
                    err.message
                );
                assert_ne!(
                    err.code,
                    codes::FORBIDDEN,
                    "mcp_hub.effective must pass operator authorization, got: {}",
                    err.message
                );
            }
        }
        if let Err(err) = res {
            let lower = err.message.to_ascii_lowercase();
            assert!(
                !lower.contains("unknown field"),
                "command kind '{kind}' rejected envelope actionId/traceId as unknown field: {}",
                err.message
            );
        }
    }
    assert!(
        saw_mcp_effective,
        "COMMAND_KINDS must include mcp_hub.effective"
    );

    // Genuinely unknown fields on strict requests must still be refused.
    let foreign_row = make_row(
        "cmd_env_foreign".into(),
        "mcp_hub.effective".into(),
        serde_json::json!({
            "agent": target_agent_id,
            "actionId": "tr_envelope_check",
            "traceId": "tr_envelope_check",
            "unexpectedExtra": true,
        })
        .to_string(),
    );
    let foreign_err = execute(&state, foreign_row, None)
        .await
        .expect_err("genuinely unknown fields must still fail strict schema parsing");
    assert!(
        foreign_err
            .message
            .to_ascii_lowercase()
            .contains("unknown field"),
        "expected unknown field error, got: {}",
        foreign_err.message
    );
}
