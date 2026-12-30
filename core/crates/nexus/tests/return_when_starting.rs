//! End-to-end daemon tests for opt-in `returnWhenStarting` headless launches:
//! - `launch_agent` with `return_when_starting: true` returns immediately with `state: "starting"`
//!   and the canonical `agent_id` while `open_session` is still running in the background.
//! - A `harness.prompt` queued while `Starting` defers cleanly and drains once the session is live.
//! - If background boot fails, queued `harness.prompt` rows addressed by `agentId` or `name` settle
//!   with the real `"agent failed to start: ..."` error (even if fresh-launch rollback removes the
//!   `sessions` row).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::app::AppState;
use nexus::daemon::command_worker;
use nexus_agent::adapter::{Adapter, AdapterInjectError, MockAdapter, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config, NexusError};
use nexus_contracts::{Caller, HarnessId, PromptRequest, SessionId, SpawnRequest, Tier};
use nexus_store::repos::{CommandIntents, NewCommandIntent, NewSession, Sessions};
use nexus_store::Store;
use tokio::sync::Notify;

#[derive(Clone)]
struct DelayedOpenAdapter {
    inner: MockAdapter,
    open_started: Arc<Notify>,
    release_open: Arc<Notify>,
}

impl DelayedOpenAdapter {
    fn new(inner: MockAdapter) -> (Self, Arc<Notify>, Arc<Notify>) {
        let open_started = Arc::new(Notify::new());
        let release_open = Arc::new(Notify::new());
        (
            Self {
                inner,
                open_started: open_started.clone(),
                release_open: release_open.clone(),
            },
            open_started,
            release_open,
        )
    }
}

#[async_trait]
impl Adapter for DelayedOpenAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.open_started.notify_waiters();
        self.release_open.notified().await;
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.inner.resume(resume_key).await
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        self.inner.new_session_only().await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.inner.inject(prompt).await
    }

    async fn inject_with_accepted_event(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
    ) -> Result<(), AdapterInjectError> {
        self.inner
            .inject_with_accepted_event(prompt, accepted_event)
            .await
    }

    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.inner.inject_completion_observed(prompt).await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        self.inner.stream_updates().await
    }

    async fn kill(&self) {
        self.inner.kill().await;
    }

    async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
        _session_scope: Box<dyn nexus_agent::adapter::SessionAcceptanceScope>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        let guard = match fence.acquire_before_shutdown().await {
            nexus_contracts::ports::PromptFenceDecision::DeferredForShutdown => {
                return nexus_contracts::ports::PromptAcceptanceOutcome::DeferredForShutdown;
            }
            nexus_contracts::ports::PromptFenceDecision::Armed(guard) => guard,
        };
        assert!(
            guard.try_enter(),
            "prompt attempt must enter before injecting"
        );
        drop(guard);
        let _ = self.inner.inject(prompt).await;
        fence.notify_turn_released();
        struct ImmediateReceipt;
        #[async_trait]
        impl nexus_contracts::ports::PromptAcceptanceReceipt for ImmediateReceipt {
            async fn wait(self: Box<Self>) -> nexus_contracts::ports::PromptTransportReceipt {
                nexus_contracts::ports::PromptTransportReceipt::AcceptedWritten
            }
        }
        nexus_contracts::ports::PromptAcceptanceOutcome::Submitted(Box::new(ImmediateReceipt))
    }
}

fn human_owner() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_owner_return_starting".into()),
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: Some("owner".into()),
    }
}

fn starting_spawn_request(name: &str) -> SpawnRequest {
    serde_json::from_value(serde_json::json!({
        "kind": "mock",
        "name": name,
        "project": "default",
        "headless": true,
        "returnWhenStarting": true,
    }))
    .unwrap()
}

async fn seed_owner_session(store: &Store) {
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId("s_owner_return_starting".into()),
            name: Some("owner".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_return_starting".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
}

async fn enqueue_prompt(store: &Store, command_id: &str, req: &PromptRequest) {
    CommandIntents::new(store)
        .insert_pending(NewCommandIntent {
            command_id: command_id.into(),
            kind: "harness.prompt".into(),
            project: "default".into(),
            caller_name: "owner".into(),
            caller_session_id: Some("s_owner_return_starting".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("s_owner_return_starting".into()),
            caller_client_key: Some("ck_owner_return_starting".into()),
            caller_principal_id: Some("owner".into()),
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: serde_json::to_string(req).unwrap(),
            created_at: now(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn return_when_starting_returns_immediately_and_drains_queued_prompt_on_ready() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();

    let mock = MockAdapter::new();
    mock.script_updates(vec!["hello back"]);
    let (delayed, open_started, release_open) = DelayedOpenAdapter::new(mock.clone());
    let mut registry = AdapterRegistry::with_builtins();
    let mock_harness = HarnessId::new("mock").unwrap();
    registry.register(&mock_harness, Arc::new(move |_ctx| Arc::new(delayed.clone())));

    let state = AppState::wire_with_registry(store.clone(), &cfg, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();
    seed_owner_session(&store).await;
    let owner = human_owner();

    let started = std::time::Instant::now();
    let resp = state
        .launch_agent(
            starting_spawn_request("fast-start-ok"),
            "default",
            Some(&owner),
        )
        .await
        .expect("returnWhenStarting launch must return immediately");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "returnWhenStarting must not block on open_session; took {:?}",
        started.elapsed()
    );
    assert_eq!(resp.state.as_deref(), Some("starting"));
    let agent_id = resp
        .agent_id
        .clone()
        .expect("starting response must include canonical agentId");

    let _ = tokio::time::timeout(Duration::from_secs(2), open_started.notified()).await;

    enqueue_prompt(
        &store,
        "cmd_starting_ok_1",
        &PromptRequest {
            name: "fast-start-ok".into(),
            agent_id: Some(agent_id.clone()),
            expected_session_id: None,
            text: "hello while starting".into(),
            client_message_id: None,
        },
    )
    .await;

    // First worker pass sees StartingLaunchState::Starting and defers the prompt back to pending.
    let _ = command_worker::process_next(&state).await.unwrap();
    let mid_row = CommandIntents::new(&store)
        .get("cmd_starting_ok_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        mid_row.status, "pending",
        "prompt queued while Starting must stay pending until ready, got {mid_row:?}"
    );
    assert!(
        mock.injected_prompts().is_empty(),
        "prompt must not be injected before open_session finishes"
    );

    // Release open_session and wait for background launch to mark ready and drain the queued prompt.
    release_open.notify_waiters();
    for _ in 0..80 {
        let _ = command_worker::process_next(&state).await.unwrap();
        let row = CommandIntents::new(&store)
            .get("cmd_starting_ok_1")
            .await
            .unwrap()
            .unwrap();
        if row.status == "done" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let final_row = CommandIntents::new(&store)
        .get("cmd_starting_ok_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        final_row.status, "done",
        "queued prompt must drain and complete once launch becomes ready: {final_row:?}"
    );
    let injected = mock.injected_prompts();
    assert_eq!(
        injected.len(),
        1,
        "adapter must inject the queued prompt exactly once: {injected:?}"
    );
    assert!(
        injected[0].contains("hello while starting"),
        "adapter must receive the queued prompt text: {injected:?}"
    );
}

#[tokio::test]
async fn return_when_starting_boot_failure_rejects_queued_prompt_by_agent_id_and_name() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();

    let mock = MockAdapter::new();
    mock.fail_open_session("simulated boot crash");
    let (delayed, open_started, release_open) = DelayedOpenAdapter::new(mock);
    let mut registry = AdapterRegistry::with_builtins();
    let mock_harness = HarnessId::new("mock").unwrap();
    registry.register(&mock_harness, Arc::new(move |_ctx| Arc::new(delayed.clone())));

    let state = AppState::wire_with_registry(store.clone(), &cfg, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();
    seed_owner_session(&store).await;
    let owner = human_owner();

    let resp = state
        .launch_agent(
            starting_spawn_request("fast-start-fail"),
            "default",
            Some(&owner),
        )
        .await
        .expect("returnWhenStarting launch must return immediately");
    assert_eq!(resp.state.as_deref(), Some("starting"));
    let agent_id = resp.agent_id.clone().unwrap();

    let _ = tokio::time::timeout(Duration::from_secs(2), open_started.notified()).await;

    // Queue two prompts while Starting: one addressed by agentId, one addressed by name.
    enqueue_prompt(
        &store,
        "cmd_starting_fail_by_id",
        &PromptRequest {
            name: String::new(),
            agent_id: Some(agent_id.clone()),
            expected_session_id: None,
            text: "prompt by id".into(),
            client_message_id: None,
        },
    )
    .await;
    enqueue_prompt(
        &store,
        "cmd_starting_fail_by_name",
        &PromptRequest {
            name: "fast-start-fail".into(),
            agent_id: None,
            expected_session_id: None,
            text: "prompt by name".into(),
            client_message_id: None,
        },
    )
    .await;

    // Release open_session so background launch fails and records Failed(reason).
    release_open.notify_waiters();
    for _ in 0..80 {
        let _ = command_worker::process_next(&state).await.unwrap();
        let r1 = CommandIntents::new(&store)
            .get("cmd_starting_fail_by_id")
            .await
            .unwrap()
            .unwrap();
        let r2 = CommandIntents::new(&store)
            .get("cmd_starting_fail_by_name")
            .await
            .unwrap()
            .unwrap();
        if r1.status == "error" && r2.status == "error" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    for cmd_id in ["cmd_starting_fail_by_id", "cmd_starting_fail_by_name"] {
        let row = CommandIntents::new(&store)
            .get(cmd_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.status, "error",
            "{cmd_id} must settle error after background launch failure: {row:?}"
        );
        let err = row.error_json.as_deref().unwrap_or_default();
        assert!(
            err.contains("agent failed to start:") && err.contains("simulated boot crash"),
            "{cmd_id} must surface the real boot error, got: {err}"
        );
    }
}
