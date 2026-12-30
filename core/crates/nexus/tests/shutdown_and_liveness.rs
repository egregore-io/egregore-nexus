//! Integration tests for T-547:
//! 1. Non-destructive tmux detach during daemon shutdown (`teardown_owned_transports_for_shutdown`).
//! 2. Fast graceful shutdown (< 5s) when a headed PTY has a long-running observed open turn.
//! 3. Periodic input-health keeper debouncing `Unresponsive`, marking `not_responding`, and
//!    guarding passive refreshes against erasing `not_responding`.
//! 4. Startup-revive terminal failure materializing `not_responding` while retiring `active=0`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus::daemon::command_worker;
use nexus::daemon::pty_supervisor::{headed_runtime_kind, PtyBackend};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{Config, NexusError};
use nexus_contracts::ids::SessionId;
use nexus_contracts::{
    AgentTurnExecutionPort, Caller, HarnessId, InputHealth, Kind, Locality, Message, MessageId,
    NexusBatch, PortResult, Presence, ProjectId, Provenance, RemoveRequest, RemoveResponse,
    Response, Scope, SpawnRequest, SpawnResponse, Tier,
};
use nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV;
use nexus_pty::{HarnessInput, MuxHarness};
use nexus_store::repos::{
    AgentRuntimes, Agents, Inbox, Messages, NewAgent, NewAgentRuntime, NewSession, Sessions,
};
use nexus_store::{DaemonStore, Store};

const PROJECT: &str = "default";

async fn explicit_revive_response(state: &AppState, session: &SessionId) -> Response {
    let operator = local_operator();
    route_request(
        state,
        Some(operator),
        serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "revive",
            "params": { "sessionId": session.0 }
        }))
        .unwrap(),
    )
    .await
}

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId::from("local-operator"),
        name: "operator".into(),
        project: PROJECT.into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

struct HangingObservedHeadedInput;

#[async_trait]
impl HarnessInput for HangingObservedHeadedInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn has_observed_open_turn(&self) -> bool {
        true
    }

    async fn wait_for_observed_turn_completion(&self) {
        std::future::pending::<()>().await;
    }

    fn is_alive(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn shutdown_active_turn_drain_skips_long_headed_observed_open_turn() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_headed_open_turn".to_string());
    state
        .pty_supervisor()
        .expect("pty supervisor")
        .transport()
        .bind(sid.clone(), Arc::new(HangingObservedHeadedInput));

    // Normal runtime view still sees the observed open turn as busy...
    assert!(state.agent.active_turn_sessions().contains(&sid));
    // ...while shutdown drain omits long-running observed headed turns!
    assert!(
        !state.agent.shutdown_drain_turn_sessions().contains(&sid),
        "shutdown drain must not block on long-running observed headed TUI turns"
    );

    let start = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(2),
        command_worker::wait_for_active_turns(&state),
    )
    .await
    .expect("wait_for_active_turns must finish promptly when only headed observed turns are open");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "shutdown active-turn drain took {:?}",
        start.elapsed()
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn teardown_owned_transports_for_shutdown_preserves_mux_session() {
    let tmp_dir = tempfile::Builder::new()
        .prefix("t547")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp_dir.path().join("nh");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let nexus_home_str = nexus_home.to_string_lossy().to_string();
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(nexus_home_str.as_str())),
        ("TMPDIR", Some("/tmp")),
        (NO_SYSTEMD_SCOPE_ENV, Some("1")),
    ]);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let sid = SessionId(format!("s_t547_sd_{}_{nanos}", std::process::id()));
    let aid = format!("a_t547_sd_{}_{nanos}", std::process::id());
    let socket_path = nexus_mux::mux_socket_path(&nexus_home, &sid.0);
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &sid.0,
        &nexus_home,
        socket_path,
        uuid::Uuid::new_v4().to_string(),
        "/bin/sh",
    );
    cfg.args = vec!["-c".to_string(), "sleep 30".to_string()];
    cfg.cwd = Some(PathBuf::from("/tmp"));
    cfg.cols = 80;
    cfg.rows = 24;
    let harness = MuxHarness::spawn_in_process(cfg)
        .await
        .expect("spawn in-process mux session");

    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.clone(),
            project: PROJECT.to_string(),
            name: Some("mux-survivor".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            &aid,
            Some("mux-survivor"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_mux_survivor",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let sup = state.pty_supervisor().expect("pty supervisor");
    sup.adopt_pty_backend(
        &sid,
        "/tmp",
        headed_runtime_kind(&HarnessId::new("other").unwrap()),
    )
    .await
    .expect("adopt mux backend");
    let _rx = sup.pty_output(&sid);

    let torn_down = state.teardown_owned_transports_for_shutdown().await;
    assert_eq!(torn_down, 1);
    assert!(
        harness.is_alive(),
        "daemon shutdown must detach MuxPtyBackend WITHOUT killing the mux-host session"
    );
    assert_eq!(harness.check_input_health(), InputHealth::Healthy);
    assert!(
        nexus_mux::MuxClient::adopt(&nexus_home, &sid.0, nexus_mux::ClientRole::Observer)
            .await
            .is_ok(),
        "detached mux-host must remain adoptable after daemon shutdown"
    );

    // Explicit cleanup after assertion.
    let _ = harness.kill();
}

struct ControllableHealthExec {
    health: Mutex<HashMap<SessionId, Option<InputHealth>>>,
    probes: AtomicUsize,
}

impl ControllableHealthExec {
    fn new() -> Self {
        Self {
            health: Mutex::new(HashMap::new()),
            probes: AtomicUsize::new(0),
        }
    }

    fn set_health(&self, session: &SessionId, health: Option<InputHealth>) {
        self.health.lock().unwrap().insert(session.clone(), health);
    }
}

#[async_trait]
impl AgentTurnExecutionPort for ControllableHealthExec {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, req: SpawnRequest) -> PortResult<SpawnResponse> {
        Ok(SpawnResponse {
            session_id: req
                .name
                .map(SessionId)
                .unwrap_or_else(|| SessionId("s_stub".to_string())),
                agent_id: None,
                state: None,
        })
    }

    async fn remove(&self, req: RemoveRequest) -> PortResult<RemoveResponse> {
        Ok(RemoveResponse {
            name: Some(req.name),
            status: "removed".to_string(),
        })
    }

    fn is_harness_alive(&self, session: &SessionId) -> Option<bool> {
        self.health
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .flatten()
            .map(|h| matches!(h, InputHealth::Healthy))
    }

    fn check_harness_input_health(&self, session: &SessionId) -> Option<InputHealth> {
        self.probes.fetch_add(1, Ordering::SeqCst);
        self.health.lock().unwrap().get(session).cloned().flatten()
    }
}

#[tokio::test]
async fn periodic_health_check_debounces_unresponsive_and_marks_not_responding() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let probe = Arc::new(ControllableHealthExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_unresponsive_keeper".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_unresponsive_keeper".to_string(),
            project: PROJECT.to_string(),
            name: Some("unresponsive-keeper".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    probe.set_health(&sid, Some(InputHealth::Healthy));
    state
        .register_and_wake(
            &sid,
            "a_unresponsive_keeper",
            Some("unresponsive-keeper"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_unresponsive_keeper",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    // Flip health to Unresponsive; after 2 ticks with no resumable supervisor, presence becomes
    // `not_responding` rather than staying `online` or silently flipping `offline`.
    probe.set_health(
        &sid,
        Some(InputHealth::Unresponsive("screen model faulted".into())),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let row = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        if row.presence.as_deref() == Some("not_responding") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected session to transition to not_responding, got {:?}",
            row.presence
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rt.presence.as_deref(), Some("not_responding"));

    // Stale presence reconciliation must NEVER overwrite `not_responding` back to `offline`.
    let expired = nexus_common::now() - 600_000;
    store
        .conn
        .execute(
            "UPDATE sessions SET last_heartbeat = ?2 WHERE session_id = ?1",
            (sid.0.clone(), expired),
        )
        .await
        .unwrap();
    state.reconcile_stale_presence_once().await.unwrap();
    let after_reconcile = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_reconcile.presence.as_deref(),
        Some("not_responding"),
        "stale presence reconciliation must preserve not_responding"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

struct AlwaysCrashingAdapter {
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for AlwaysCrashingAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.alive.store(false, Ordering::SeqCst);
        Err(NexusError::Internal("synthetic crash".into()))
    }

    async fn resume(&self, _key: &str) -> Result<(), NexusError> {
        self.open_session().await
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn kill(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
}

fn unique_db_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("nx-t547-{label}-{}-{nanos}.db", std::process::id()))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
    }
}

#[tokio::test]
async fn startup_revive_terminal_failure_marks_not_responding_and_retires_active() {
    let path = unique_db_path("terminal-fail");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_fail_revive".into(),
            project: PROJECT.into(),
            name: Some("fail-revive".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_fail_revive".into(),
            agent_id: "a_fail_revive".into(),
            harness: "other".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_fail_revive".into()),
            name: Some("fail-revive".into()),
            agent: Some("other".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_fail_revive".into()),
            cwd: Some("/tmp".into()),
            project: PROJECT.into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("s_fail_revive".into()), "a_fail_revive")
        .await
        .unwrap();

    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(|_ctx| {
            Arc::new(AlwaysCrashingAdapter {
                alive: Arc::new(AtomicBool::new(false)),
            }) as Arc<dyn Adapter>
        }),
    );

    let mut cfg = Config::default();
    cfg.revive_on_startup = true;
    cfg.revive_max_attempts = 2;
    cfg.revive_base_backoff_ms = 50;
    cfg.revive_max_backoff_ms = 100;
    cfg.revive_attempt_timeout_ms = 1_000;
    cfg.revive_crash_loop_window_ms = 200;

    let state = AppState::wire_with_registry(store.clone(), &cfg, reg);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected startup revive candidate to reach terminal Failed state"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let session = Sessions::new(&store)
        .find_by_session_id(&SessionId("s_fail_revive".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.presence.as_deref(),
        Some("not_responding"),
        "terminal startup-revive failure must surface as not_responding"
    );

    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_fail_revive")
        .await
        .unwrap()
        .unwrap();
    assert!(
        !runtime.active,
        "terminal startup-revive failure must still retire active=0 witness"
    );
    assert_eq!(runtime.presence.as_deref(), Some("not_responding"));

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(daemon);
    cleanup_db(&path);
}

struct UnresponsiveAliveInput {
    alive: AtomicBool,
}

#[async_trait]
impl HarnessInput for UnresponsiveAliveInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn check_input_health(&self) -> InputHealth {
        if self.alive.load(Ordering::SeqCst) {
            InputHealth::Unresponsive("simulated transient unresponsive probe".into())
        } else {
            InputHealth::Dead
        }
    }
}

/// T-636/T-1147 verdict: periodic health projects the mounted native owner and reports
/// not_responding while retaining a live unresponsive process and its binding.
#[tokio::test]
async fn wire_pty_periodic_health_reports_without_killing_the_native_owner() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_p0_1_wire_pty".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_p0_1_wire_pty".to_string(),
            project: PROJECT.to_string(),
            name: Some("p0-1-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_p0_1_wire_pty",
            Some("p0-1-agent"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_p0_1",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.transport().bind(
        sid.clone(),
        Arc::new(UnresponsiveAliveInput {
            alive: AtomicBool::new(true),
        }),
    );
    assert!(sup.transport().is_bound(&sid));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let presence = Sessions::new(&store).find_by_session_id(&sid).await.unwrap().and_then(|r| r.presence);
        assert!(sup.transport().is_bound(&sid), "health reporting must retain the exact live binding");
        assert_eq!(sup.transport().is_harness_alive(&sid), Some(true));
        if presence.as_deref() == Some("not_responding") { break; }
        assert!(tokio::time::Instant::now() < deadline, "periodic native health was not reported");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(sup.transport().is_bound(&sid));
    assert_eq!(sup.transport().is_harness_alive(&sid), Some(true));

    state.teardown_owned_transports_for_shutdown().await;
}

struct NoopTerminalWriter;

impl nexus_pty::TerminalWriter for NoopTerminalWriter {
    fn write_bytes(&self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct FakeTestPtyBackend {
    tx: tokio::sync::broadcast::Sender<Vec<u8>>,
    killed: Arc<AtomicBool>,
}

impl FakeTestPtyBackend {
    fn new() -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(8);
        Self {
            tx,
            killed: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl nexus_pty::TerminalBackend for FakeTestPtyBackend {
    fn attach(&self) -> nexus_pty::TerminalAttachment {
        nexus_pty::TerminalAttachment {
            reader: self.tx.subscribe(),
            writer: Arc::new(NoopTerminalWriter),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

impl PtyBackend for FakeTestPtyBackend {
    fn kind(&self) -> &'static str {
        "mux"
    }

    fn terminal_backend(&self) -> Arc<dyn nexus_pty::TerminalBackend> {
        Arc::new(Self {
            tx: self.tx.clone(),
            killed: self.killed.clone(),
        })
    }

    fn output(&self) -> tokio::sync::broadcast::Receiver<Vec<u8>> {
        self.tx.subscribe()
    }

    fn kill(&self) -> bool {
        self.killed.store(true, Ordering::SeqCst);
        true
    }

    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        None
    }
}

#[tokio::test]
async fn first_probe_preserves_live_unresponsive_but_retires_exited_harnesses() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = Config::default();
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_p0_2_retire".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_p0_2_retire".to_string(),
            project: PROJECT.to_string(),
            name: Some("p0-2-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_p0_2_retire",
            Some("p0-2-agent"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_p0_2",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let input = Arc::new(UnresponsiveAliveInput {
        alive: AtomicBool::new(true),
    });
    let backend = Arc::new(FakeTestPtyBackend::new());
    let sup = state.pty_supervisor().expect("pty supervisor");
    // Register in BOTH `pty_backends` and `transport` so `session_liveness()` actually iterates it.
    sup.bind_test_pty_backend(sid.clone(), backend.clone(), input.clone());

    // Live but Unresponsive: reconcile must NOT retire, kill, or unbind it.
    state.reconcile_stale_presence_once().await.unwrap();
    assert!(
        sup.transport().is_bound(&sid),
        "retire_exited_harnesses must not unbind a live Unresponsive transport"
    );
    assert!(
        !backend.killed.load(Ordering::SeqCst),
        "retire_exited_harnesses must not kill a live Unresponsive backend"
    );

    // A confirmed exit must retire the binding even when another keeper watches it.
    input.alive.store(false, Ordering::SeqCst);
    state.reconcile_stale_presence_once().await.unwrap();
    let retired = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retired.presence.as_deref(), Some("offline"));
    assert!(!sup.transport().is_bound(&sid));
    assert!(backend.killed.load(Ordering::SeqCst));
    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert!(!runtime.active);
    assert_eq!(runtime.presence.as_deref(), Some("offline"));

    state.teardown_owned_transports_for_shutdown().await;
}

struct HealthyResumeAdapter {
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for HealthyResumeAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.alive.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn resume(&self, _key: &str) -> Result<(), NexusError> {
        self.open_session().await
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn kill(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
}

/// P0-3 regression: explicitly resuming a `not_responding` agent must recover its durable
/// presence cleanly back to `online` via `mark_rebound_agent_live` -> `recover_online`.
#[tokio::test]
async fn explicit_resume_of_not_responding_agent_recovers_to_online() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(|_ctx| {
            Arc::new(HealthyResumeAdapter {
                alive: Arc::new(AtomicBool::new(false)),
            }) as Arc<dyn Adapter>
        }),
    );
    let state = AppState::wire_with_registry(store.clone(), &Config::default(), reg);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_p0_3_resume".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_p0_3_resume".to_string(),
            project: PROJECT.to_string(),
            name: Some("p0-3-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: "a_p0_3_resume".to_string(),
            harness: "other".to_string(),
            cwd: Some("/tmp".to_string()),
            transport: Some("acp".to_string()),
            presence: Some("not_responding".to_string()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("p0-3-agent".to_string()),
            agent: Some("other".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: Some("native-p0-3".to_string()),
            client_key: Some("ck_p0_3".to_string()),
            cwd: Some("/tmp".to_string()),
            project: PROJECT.to_string(),
            transport: Some("acp".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, "a_p0_3_resume")
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::NotResponding)
        .await
        .unwrap();

    let resp = explicit_revive_response(&state, &sid).await;
    assert!(
        resp.error.is_none(),
        "resume not_responding agent: {:?}",
        resp.error
    );
    let resumed: SpawnResponse =
        serde_json::from_value(resp.result.expect("revive result")).unwrap();
    assert_eq!(resumed.session_id, sid);

    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.presence.as_deref(),
        Some("online"),
        "resuming a not_responding agent must recover presence to online"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

/// P0-4 / T-546 alignment regression: a live session in `needs_setup` must NEVER be degraded to
/// `not_responding` on `InputHealth::Unresponsive` probes; its heartbeat stays refreshed.
#[tokio::test]
async fn heartbeat_keeper_exempts_needs_setup_from_unresponsive_degradation() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let probe = Arc::new(ControllableHealthExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_p0_4_needs_setup".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_p0_4_needs_setup".to_string(),
            project: PROJECT.to_string(),
            name: Some("p0-4-setup".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    probe.set_health(
        &sid,
        Some(InputHealth::Unresponsive("sign-in screen active".into())),
    );
    state
        .register_and_wake(
            &sid,
            "a_p0_4_needs_setup",
            Some("p0-4-setup"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_p0_4",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::NeedsSetup)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::NeedsSetup)
        .await
        .unwrap();

    // Wait across >5 keeper ticks; session must remain `needs_setup`, never `not_responding`.
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert!(
        probe.probes.load(Ordering::SeqCst) >= 3,
        "expected multiple periodic probes to run"
    );
    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.presence.as_deref(),
        Some("needs_setup"),
        "needs_setup session must not be degraded to not_responding on Unresponsive probes"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

/// P1-2 regression: `respawn_pending_agents` must exempt `not_responding` sessions so pending
/// mail is NOT dead-lettered and the agent is NOT marked `offline`/`dead` after 3 sweeps.
#[tokio::test]
async fn respawn_pending_agents_preserves_not_responding_and_pending_mail() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(|_ctx| {
            Arc::new(AlwaysCrashingAdapter {
                alive: Arc::new(AtomicBool::new(false)),
            }) as Arc<dyn Adapter>
        }),
    );
    let state = AppState::wire_with_registry(store.clone(), &Config::default(), reg);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_p1_2_pending".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_p1_2_pending".to_string(),
            project: PROJECT.to_string(),
            name: Some("p1-2-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("p1-2-agent".to_string()),
            agent: Some("other".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some("ck_p1_2".to_string()),
            cwd: Some("/tmp".to_string()),
            project: PROJECT.to_string(),
            transport: Some("acp".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, "a_p1_2_pending")
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::NotResponding)
        .await
        .unwrap();

    let msg_id = MessageId("m_p1_2_queued".to_string());
    Messages::new(&store)
        .insert(&Message {
            id: msg_id.clone(),
            project: ProjectId(PROJECT.to_string()),
            from: "operator".to_string(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "wait for operator recovery".to_string(),
            summary: None,
            provenance: Provenance {
                from: "operator".to_string(),
                kind: Kind::Human,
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
    Inbox::new(&store).enqueue(&msg_id, &sid).await.unwrap();

    for _ in 0..4 {
        state.respawn_pending_agents().await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.presence.as_deref(), Some("not_responding"));
    let (lifecycle_state, _) = Agents::new(&store)
        .lifecycle_for_id("a_p1_2_pending")
        .await
        .unwrap();
    assert_ne!(
        lifecycle_state.as_deref(),
        Some("dead"),
        "not_responding agent must not be marked dead by pending-mail sweeps"
    );
    assert_eq!(
        Inbox::new(&store).recipients_with_pending().await.unwrap(),
        vec![sid.clone()],
        "pending mail for not_responding agent must remain queued, not dead-lettered"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

/// T-636/T-1147 verdict: a periodic report never kills a live unresponsive owner, regardless
/// of elapsed time or repeated failures. An explicit operator resume retains its deliberate
/// teardown authority and must not short-circuit to AlreadyLive.
#[tokio::test]
async fn unresponsive_reports_keep_native_binding_until_explicit_operator_resume() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = SessionId("s_wedged_teardown".to_string());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_wedged_teardown".to_string(),
            project: PROJECT.to_string(),
            name: Some("wedged-agent".to_string()),
            default_harness: Some("other".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();

    let sup = state.pty_supervisor().expect("pty supervisor");

    // Wave 1: debounced health reports not_responding while retaining the native owner.
    let backend1 = Arc::new(FakeTestPtyBackend::new());
    let input1 = Arc::new(UnresponsiveAliveInput {
        alive: AtomicBool::new(true),
    });
    sup.bind_test_pty_backend(sid.clone(), backend1.clone(), input1);
    state
        .register_and_wake(
            &sid,
            "a_wedged_teardown",
            Some("wedged-agent"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_wedged",
            Some("/tmp".to_string()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let presence = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .and_then(|r| r.presence);
        if presence.as_deref() == Some("not_responding") && sup.transport().is_bound(&sid) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "wave 1 did not report not_responding with its binding retained (presence={presence:?}, bound={})",
            sup.transport().is_bound(&sid)
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !backend1.killed.load(Ordering::SeqCst),
        "wave 1 must not kill a live native owner"
    );

    // Wave 2: a later unhealthy binding is also report-only; no implicit cap or cooldown
    // can grant the detector teardown authority.
    let backend2 = Arc::new(FakeTestPtyBackend::new());
    let input2 = Arc::new(UnresponsiveAliveInput {
        alive: AtomicBool::new(true),
    });
    Sessions::new(&store)
        .set_presence(&sid, Presence::Online)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Online)
        .await
        .unwrap();
    sup.bind_test_pty_backend(sid.clone(), backend2.clone(), input2);
    state.wake_session_loop_for_test(&sid, PROJECT).await;

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let presence = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .and_then(|r| r.presence);
        if presence.as_deref() == Some("not_responding") && sup.transport().is_bound(&sid) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "wave 2 did not report unhealthy state with the binding retained (presence={presence:?}, bound={})",
            sup.transport().is_bound(&sid)
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !backend2.killed.load(Ordering::SeqCst),
        "wave 2 must not kill a live native owner on repeated unhealthy reports"
    );

    // Wave 3: even if a wedged `Unresponsive` backend is still bound when an explicit operator
    // resume arrives, `ExplicitOperatorResume` must tear it down rather than returning
    // `AlreadyLive`.
    let backend3 = Arc::new(FakeTestPtyBackend::new());
    let input3 = Arc::new(UnresponsiveAliveInput {
        alive: AtomicBool::new(true),
    });
    sup.bind_test_pty_backend(sid.clone(), backend3.clone(), input3);

    let resume_resp = explicit_revive_response(&state, &sid).await;
    let err = resume_resp.error.expect(
        "ExplicitOperatorResume must not short-circuit to AlreadyLive on an Unresponsive backend",
    );
    assert!(
        err.message.contains("has no headed TUI program"),
        "ExplicitOperatorResume should tear down wedged backend and reach revive planner, got: {}",
        err.message
    );
    assert!(
        !sup.transport().is_bound(&sid),
        "ExplicitOperatorResume must unbind a wedged Unresponsive backend before planning revive"
    );
    assert!(
        backend3.killed.load(Ordering::SeqCst),
        "ExplicitOperatorResume must tear down a wedged Unresponsive backend before planning revive"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn startup_revive_terminal_failure_unbound_codex_appserver_marks_not_responding() {
    let path = unique_db_path("t565-codex-unbound-fail");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let sid = SessionId(format!(
        "s_t565_codex_unbound_{}_{nanos}",
        std::process::id()
    ));
    let aid = format!("a_t565_codex_unbound_{}_{nanos}", std::process::id());

    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.clone(),
            project: PROJECT.into(),
            name: Some("codex-unbound-fail".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: aid.clone(),
            harness: "codex".into(),
            cwd: Some("/tmp".into()),
            transport: Some("codex-appserver".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("codex-unbound-fail".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_t565_codex_unbound".into()),
            cwd: Some("/tmp".into()),
            project: PROJECT.into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, &aid)
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.revive_on_startup = true;
    cfg.revive_max_attempts = 2;
    cfg.revive_base_backoff_ms = 50;
    cfg.revive_max_backoff_ms = 100;
    cfg.revive_attempt_timeout_ms = 1_000;
    cfg.revive_crash_loop_window_ms = 200;

    let state = AppState::wire_pty(store.clone(), &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    assert_eq!(
        sup.codex_transport().is_harness_alive(&sid),
        None,
        "unbound codex-appserver session must report None from is_harness_alive"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected unbound codex-appserver revive candidate to reach terminal Failed state"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let session = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.presence.as_deref(),
        Some("not_responding"),
        "terminal revive failure for unbound codex-appserver (is_harness_alive == None) must materialize not_responding"
    );

    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !runtime.active,
        "terminal revive failure for unbound codex-appserver must retire active=0"
    );
    assert_eq!(runtime.presence.as_deref(), Some("not_responding"));

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn startup_revive_terminal_failure_unbound_pty_with_none_health_marks_not_responding() {
    use nexus_store::repos::{
        DaemonState, StartupReviveCandidate, StartupReviveCandidateState,
        StartupReviveNoticeStatus, StartupReviveState,
    };

    let path = unique_db_path("t565-pty-unbound-none");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    let sid = SessionId("s_t565_pty_unbound_none".into());
    let aid = "a_t565_pty_unbound_none".to_string();

    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.clone(),
            project: PROJECT.into(),
            name: Some("pty-unbound-none".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: aid.clone(),
            harness: "other".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some("pty-unbound-none".into()),
            agent: Some("other".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_t565_pty_unbound_none".into()),
            cwd: Some("/tmp".into()),
            project: PROJECT.into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, &aid)
        .await
        .unwrap();

    // Pre-seed a candidate that has already exhausted its attempt budget so the coordinator
    // enters terminal retirement directly while `check_harness_input_health` returns `None`.
    DaemonState::new(&store)
        .update_startup_revive_state("seed_exhausted_pty", nexus_common::now(), |plan| {
            *plan = Some(StartupReviveState {
                boot_epoch: "boot_prior".into(),
                candidates: vec![StartupReviveCandidate {
                    runtime_id: sid.0.clone(),
                    agent_id: aid.clone(),
                    session_id: sid.0.clone(),
                    harness: "other".into(),
                    transport: "pty".into(),
                    state: StartupReviveCandidateState::Pending,
                    attempts: 2,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: None,
                    supervision: None,
                }],
            });
        })
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.revive_on_startup = true;
    cfg.revive_max_attempts = 2;
    cfg.revive_base_backoff_ms = 50;
    cfg.revive_max_backoff_ms = 100;
    cfg.revive_attempt_timeout_ms = 1_000;
    cfg.revive_crash_loop_window_ms = 200;

    // Leave `probe` empty so `check_harness_input_health(&sid)` returns `None`.
    let probe = Arc::new(ControllableHealthExec::new());
    assert_eq!(probe.check_harness_input_health(&sid), None);

    let state = AppState::wire_with_turn_exec(store.clone(), &cfg, probe);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected exhausted unbound pty candidate to reach terminal Failed state"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let session = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.presence.as_deref(),
        Some("not_responding"),
        "terminal revive failure for unbound pty (check_harness_input_health == None) must materialize not_responding"
    );

    let runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !runtime.active,
        "terminal revive failure for unbound pty must retire active=0"
    );
    assert_eq!(runtime.presence.as_deref(), Some("not_responding"));

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(daemon);
    cleanup_db(&path);
}

struct EmptyConversation {
    alive: Arc<AtomicBool>,
    key: String,
}

#[async_trait]
impl Adapter for EmptyConversation {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.alive.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn resume(&self, _: &str) -> Result<(), NexusError> {
        Err(NexusError::Adapter("no conversation found".into()))
    }
    async fn inject(&self, _: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }
    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }
    async fn kill(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
    async fn acp_session_id(&self) -> Option<String> {
        Some(self.key.clone())
    }
}

#[tokio::test]
async fn missing_conversation_refuses_resume_and_first_probe_retires_exited_process() {
    let home = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.db_path = home.path().join("nexus.db").to_string_lossy().into_owned();
    let store = Arc::new(Store::open(&config.db_path).await.unwrap());
    store.migrate().await.unwrap();
    let mut registry = AdapterRegistry::new();
    let mut processes = std::collections::HashMap::new();
    let harnesses = ["claude", "agy", "codex", "opencode"];
    for harness in harnesses {
        let alive = Arc::new(AtomicBool::new(false));
        processes.insert(harness, alive.clone());
        let sequence = AtomicUsize::new(0);
        registry.register(
            &HarnessId::new(harness).unwrap(),
            Arc::new(move |_| {
                Arc::new(EmptyConversation {
                    alive: alive.clone(),
                    key: format!(
                        "{harness}-empty-{}",
                        sequence.fetch_add(1, Ordering::SeqCst)
                    ),
                }) as Arc<dyn Adapter>
            }),
        );
    }
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();
    // Injected adapters do not use a desktop keyring.
    state.skip_revive_readiness_for_test();
    for harness in harnesses {
        let req: SpawnRequest = serde_json::from_value(serde_json::json!({
            "kind": harness, "name": format!("empty-{harness}"), "project": PROJECT,
            "cwd": home.path(), "headless": true,
            "launchConfig": {"instructions": {"text": "Use the project guide"}}
        }))
        .unwrap();
        let sid = state
            .launch_agent(req, PROJECT, Some(&local_operator()))
            .await
            .unwrap()
            .session_id;
        let original = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        state
            .stop_agent_session(&local_operator(), &sid)
            .await
            .unwrap();
        if harness == "codex" {
            let models = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&store);
            models
                .set_explicit_model(&sid, Some("gpt-5.4-mini"))
                .await
                .unwrap();
            let blocked = explicit_revive_response(&state, &sid).await;
            assert!(blocked.error.is_some());
            assert!(!processes[harness].load(Ordering::SeqCst));
            let unchanged = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(unchanged.harness_session_id, original.harness_session_id);
            assert_eq!(
                models.find_explicit_model(&sid).await.unwrap().as_deref(),
                Some("gpt-5.4-mini")
            );
            models.set_explicit_model(&sid, None).await.unwrap();
        }
        // Without unused-agent fresh-chat reopening, resume refuses and preserves the stored root.
        let result = explicit_revive_response(&state, &sid).await;
        assert!(
            result.error.is_some(),
            "{harness}: missing conversation must refuse resume instead of opening a fresh chat"
        );
        assert!(!processes[harness].load(Ordering::SeqCst));
        let unchanged = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unchanged.agent_id, original.agent_id);
        assert_eq!(unchanged.harness_session_id, original.harness_session_id);
        let saved = nexus_common::load_launch_config_snapshot(home.path(), &sid)
            .unwrap()
            .unwrap();
        assert_eq!(saved.instructions.unwrap().text, "Use the project guide");

        // Verify first-probe exited-process retirement independently on a live runtime.
        let live_req: SpawnRequest = serde_json::from_value(serde_json::json!({
            "kind": harness, "name": format!("retire-{harness}"), "project": PROJECT,
            "cwd": home.path(), "headless": true
        }))
        .unwrap();
        let live_sid = state
            .launch_agent(live_req, PROJECT, Some(&local_operator()))
            .await
            .unwrap()
            .session_id;
        assert!(processes[harness].load(Ordering::SeqCst));
        processes[harness].store(false, Ordering::SeqCst);
        state.reconcile_stale_presence_once().await.unwrap();
        let retired = AgentRuntimes::new(&store)
            .find_by_runtime_id(&live_sid.0)
            .await
            .unwrap()
            .unwrap();
        assert!(!retired.active, "{harness}");
        assert_eq!(retired.presence.as_deref(), Some("offline"), "{harness}");
    }
    state.teardown_owned_transports_for_shutdown().await;
}
