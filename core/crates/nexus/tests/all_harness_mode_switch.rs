//! T-1166: Bidirectional headed <-> headless mode switching for Claude, Codex, and OpenCode
//! preserving canonical identity, native conversation, history, settings, and queue without wake.

#![recursion_limit = "256"]
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

use async_trait::async_trait;
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_agent::adapter::opencode::OpenCodeAdapter;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, MockAdapter, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::*;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::CodexAdapter;
use nexus_store::repos::{
    AgentRuntimes, IdentitySessions, NewIdentitySession, Sessions, Threads,
    TransportModeSwitchOutcome,
};
use nexus_store::DaemonStore;
use serde_json::{json, Value};

fn hid(name: &str) -> HarnessId {
    HarnessId::new(name).unwrap()
}

fn operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId::from("local-operator"),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn invoke_switch(state: &AppState, caller: Option<Caller>, params: Value) -> Response {
    route_request(
        state,
        caller,
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "switchMode",
            "params": params
        }))
        .unwrap(),
    )
    .await
}

struct EnvGuard {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    previous: Vec<(&'static str, Option<std::ffi::OsString>)>,
}

impl EnvGuard {
    async fn set(nexus_home: &Path, bin_env: &'static str, fake_bin: &Path) -> Self {
        Self::set_with_wait_ms(nexus_home, bin_env, fake_bin, None).await
    }

    async fn set_with_wait_ms(
        nexus_home: &Path,
        bin_env: &'static str,
        fake_bin: &Path,
        wait_ms: Option<&str>,
    ) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK
            .get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await;
        let mut previous = vec![
            ("NEXUS_HOME", std::env::var_os("NEXUS_HOME")),
            (bin_env, std::env::var_os(bin_env)),
            (
                "NEXUS_SWITCH_IDLE_WAIT_MS",
                std::env::var_os("NEXUS_SWITCH_IDLE_WAIT_MS"),
            ),
        ];
        std::env::set_var("NEXUS_HOME", nexus_home);
        std::env::set_var(bin_env, fake_bin);
        match wait_ms {
            Some(ms) => std::env::set_var("NEXUS_SWITCH_IDLE_WAIT_MS", ms),
            None => std::env::remove_var("NEXUS_SWITCH_IDLE_WAIT_MS"),
        }
        previous.reverse();
        Self {
            _lock: lock,
            previous,
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in &self.previous {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn write_fake_claude_script(dir: &Path, args_log: &Path) -> PathBuf {
    let script = dir.join("fake-claude.sh");
    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nprintf '\\033[2J\\033[H────────────────────\\r\\n❯ \\r\\n────────────────────\\033[2;3H'\nwhile true; do sleep 60; done\n",
        args_log.display()
    );
    std::fs::write(&script, body).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script
}

#[derive(Default)]
struct AcpSwitchLog {
    resumes: Vec<String>,
    opens: usize,
    kills: usize,
}

struct RecordingAcpAdapter {
    inner: MockAdapter,
    log: Arc<Mutex<AcpSwitchLog>>,
    native_root: Mutex<Option<String>>,
    fail_resume: Arc<AtomicBool>,
    busy_turn: Arc<AtomicBool>,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
}

impl RecordingAcpAdapter {
    fn new(
        log: Arc<Mutex<AcpSwitchLog>>,
        fail_resume: Arc<AtomicBool>,
        busy_turn: Arc<AtomicBool>,
    ) -> Self {
        Self {
            inner: MockAdapter::new(),
            log,
            native_root: Mutex::new(None),
            fail_resume,
            busy_turn,
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

#[async_trait]
impl Adapter for RecordingAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.log.lock().unwrap().opens += 1;
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.log
            .lock()
            .unwrap()
            .resumes
            .push(resume_key.to_string());
        if self.fail_resume.load(Ordering::SeqCst) {
            return Err(NexusError::Adapter("simulated ACP resume failure".into()));
        }
        *self.native_root.lock().unwrap() = Some(resume_key.to_string());
        self.inner.resume(resume_key).await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.inner.inject(prompt).await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        self.inner.stream_updates().await
    }

    async fn kill(&self) {
        self.log.lock().unwrap().kills += 1;
        self.inner.kill().await;
    }

    async fn acp_session_id(&self) -> Option<String> {
        self.native_root.lock().unwrap().clone()
    }

    fn observe_turn(&self) -> TurnObservation {
        if self.busy_turn.load(Ordering::SeqCst) {
            TurnObservation {
                state: TurnState::NativeOpen,
                steer_capability: SteerCapability::None,
                ..Default::default()
            }
        } else {
            TurnObservation {
                state: TurnState::VerifiedIdle,
                steer_capability: SteerCapability::None,
                ..Default::default()
            }
        }
    }

    fn is_turn_busy(&self) -> bool {
        self.busy_turn.load(Ordering::SeqCst) || self.turn_lock.try_lock().is_err()
    }

    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        if self.busy_turn.load(Ordering::SeqCst) {
            return None;
        }
        self.turn_lock
            .clone()
            .try_lock_owned()
            .ok()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }
}

#[allow(clippy::too_many_arguments)]
async fn register_split_runtime(
    state: &AppState,
    harness: &str,
    session_id: &str,
    agent_id: &str,
    name: &str,
    cwd: &str,
    transport: &str,
    mode: &str,
    backend: &str,
    native_key: &str,
) -> SessionId {
    let sid = SessionId(session_id.into());
    state
        .register_and_wake(
            &sid,
            agent_id,
            Some(name),
            "default",
            hid(harness),
            None,
            &format!("ck_{session_id}"),
            Some(cwd.to_string()),
            transport,
            None,
        )
        .await
        .unwrap();
    IdentitySessions::new(&state.store)
        .upsert(NewIdentitySession {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            mode: mode.into(),
            backend: Some(backend.into()),
            project: "default".into(),
            cwd: Some(cwd.to_string()),
            native_resume_key: Some(native_key.to_string()),
            client_key: Some(format!("ck_{session_id}")),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_harness_session_id(&sid, native_key)
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();
    sid
}

#[tokio::test]
async fn claude_mode_switch_headed_to_headless_and_back_preserves_identity_and_session() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-claude-args.log");
    let fake_claude = write_fake_claude_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, "NEXUS_CLAUDE_BIN", &fake_claude).await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let log_f = log.clone();
    let fail_f = fail_resume.clone();
    let busy_f = busy_turn.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("claude"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        ClaudeAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "11661166-1111-2222-3333-444444444441";
    let sid = register_split_runtime(
        &state,
        "claude",
        "s_t1166_claude",
        "a_t1166_claude",
        "plank-test",
        root.path().to_str().unwrap(),
        "pty",
        "headed",
        "mux",
        key,
    )
    .await;

    let eng = ThreadId("t_t1166_claude".into());
    Threads::new(&store)
        .create(&eng, "ClaudeSwitch", "Nexus", "operator")
        .await
        .unwrap();
    Threads::new(&store)
        .add_member(&eng, "plank-test")
        .await
        .unwrap();

    // Seed Claude sidecar state with a transcript file so we verify cursor EOF advance on return.
    let transcript_path = root.path().join("claude-transcript.jsonl");
    std::fs::write(&transcript_path, "{\"turn\":1}\n").unwrap();
    let claude_repo = ClaudeRuntimeStateRepo::new(&store);
    claude_repo
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: sid.clone(),
            bridge_dir: nexus_home
                .join("claude-sessions")
                .join(&sid.0)
                .join("bridge"),
            claude_session_id: Some(key.into()),
            launch_cwd: root.path().to_path_buf(),
            transcript_path: Some(transcript_path.clone()),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    claude_repo
        .set_transcript_path_and_cursor(&sid, transcript_path.clone(), 11)
        .await
        .unwrap();

    // 1. Switch headed -> headless ACP.
    let to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        to_headless.error.is_none(),
        "Claude headed->headless switch must succeed: {:?}",
        to_headless.error
    );
    let resp: SwitchModeResponse = serde_json::from_value(to_headless.result.unwrap()).unwrap();
    assert!(resp.switched);
    assert!(resp.headless);
    assert_eq!(resp.transport, "acp");
    assert_eq!(resp.native_session_id, key);
    assert_eq!(log.lock().unwrap().resumes, vec![key.to_string()]);
    assert_eq!(log.lock().unwrap().opens, 0);

    // 2. Busy-turn refusal on live headless Claude does not kill or switch.
    busy_turn.store(true, Ordering::SeqCst);
    let busy_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await
    .error
    .expect("busy Claude ACP turn must refuse mode switch");
    assert_eq!(busy_err.code, codes::CONFLICT);
    assert_eq!(log.lock().unwrap().kills, 0);
    busy_turn.store(false, Ordering::SeqCst);

    // Append ACP-era content to transcript, then switch headless -> headed.
    let extended = "{\"turn\":1}\n{\"turn\":2,\"source\":\"acp\"}\n";
    std::fs::write(&transcript_path, extended).unwrap();
    let to_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(
        to_headed.error.is_none(),
        "Claude headless->headed switch must succeed: {:?}",
        to_headed.error
    );
    let resp_headed: SwitchModeResponse =
        serde_json::from_value(to_headed.result.unwrap()).unwrap();
    assert!(resp_headed.switched);
    assert!(!resp_headed.headless);
    assert_eq!(resp_headed.transport, "pty");
    assert_eq!(resp_headed.native_session_id, key);
    assert_eq!(log.lock().unwrap().kills, 1);

    // Cursor advanced to EOF and thread membership preserved.
    let after = claude_repo.find_by_runtime_id(&sid).await.unwrap().unwrap();
    assert_eq!(
        after.transcript_cursor,
        extended.len() as i64,
        "returning Claude headless->headed must advance transcript cursor to EOF"
    );
    assert!(Threads::new(&store)
        .is_member(&eng, "plank-test")
        .await
        .unwrap());

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn codex_mode_switch_headed_to_headless_preserves_thread_and_rolls_back_on_error() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let log_f = log.clone();
    let fail_f = fail_resume.clone();
    let busy_f = busy_turn.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("codex"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        CodexAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let thread_id = "019c1166-1111-7000-8000-000000000001";
    let sid = register_split_runtime(
        &state,
        "codex",
        "s_t1166_codex",
        "a_t1166_codex",
        "codex-test",
        root.path().to_str().unwrap(),
        "codex-appserver",
        "headed",
        "mux",
        thread_id,
    )
    .await;

    // 1. Failed ACP resume must roll back cleanly to ("codex-appserver", "headed", "mux").
    fail_resume.store(true, Ordering::SeqCst);
    let failed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(failed.error.is_some());
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("codex-appserver"),
        "failed Codex switch must roll back transport to codex-appserver"
    );
    assert_eq!(
        IdentitySessions::new(&store)
            .find(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .mode,
        "headed"
    );

    // 2. Successful headed (codex-appserver) -> headless (acp) switch preserves exact thread_id.
    fail_resume.store(false, Ordering::SeqCst);
    let to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        to_headless.error.is_none(),
        "Codex headed->headless switch must succeed: {:?}",
        to_headless.error
    );
    let resp: SwitchModeResponse = serde_json::from_value(to_headless.result.unwrap()).unwrap();
    assert!(resp.switched);
    assert!(resp.headless);
    assert_eq!(resp.transport, "acp");
    assert_eq!(resp.native_session_id, thread_id);
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("acp")
    );

    // 3. Store tuple transition back to ("codex-appserver", "headed", "mux") is valid.
    let back = AgentRuntimes::new(&store)
        .switch_transport_mode(
            &sid.0,
            "a_t1166_codex",
            "codex",
            "codex-appserver",
            "headed",
            "mux",
            thread_id,
        )
        .await
        .expect("switch_transport_mode must accept codex-appserver headed tuple");
    assert_eq!(back, TransportModeSwitchOutcome::Committed);

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn opencode_mode_switch_headed_to_headless_preserves_session_and_rolls_back_on_error() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let log_f = log.clone();
    let fail_f = fail_resume.clone();
    let busy_f = busy_turn.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("opencode"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        OpenCodeAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let oc_session = "ses_1166opencode0001";
    let sid = register_split_runtime(
        &state,
        "opencode",
        "s_t1166_opencode",
        "a_t1166_opencode",
        "opencode-test",
        root.path().to_str().unwrap(),
        "opencode-plugin",
        "headed",
        "mux",
        oc_session,
    )
    .await;

    // 1. Failed ACP resume rolls back cleanly to ("opencode-plugin", "headed", "mux").
    fail_resume.store(true, Ordering::SeqCst);
    let failed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(failed.error.is_some());
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("opencode-plugin"),
        "failed OpenCode switch must roll back transport to opencode-plugin"
    );

    // 2. Successful headed (opencode-plugin) -> headless (acp) switch preserves exact session id.
    fail_resume.store(false, Ordering::SeqCst);
    let to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        to_headless.error.is_none(),
        "OpenCode headed->headless switch must succeed: {:?}",
        to_headless.error
    );
    let resp: SwitchModeResponse = serde_json::from_value(to_headless.result.unwrap()).unwrap();
    assert!(resp.switched);
    assert!(resp.headless);
    assert_eq!(resp.transport, "acp");
    assert_eq!(resp.native_session_id, oc_session);
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("acp")
    );

    // 3. Store tuple transition back to ("opencode-plugin", "headed", "mux") is valid.
    let back = AgentRuntimes::new(&store)
        .switch_transport_mode(
            &sid.0,
            "a_t1166_opencode",
            "opencode",
            "opencode-plugin",
            "headed",
            "mux",
            oc_session,
        )
        .await
        .expect("switch_transport_mode must accept opencode-plugin headed tuple");
    assert_eq!(back, TransportModeSwitchOutcome::Committed);

    state.teardown_owned_transports_for_shutdown().await;
}

fn claude_switch_registry(
    log: Arc<Mutex<AcpSwitchLog>>,
    fail_resume: Arc<AtomicBool>,
    busy_turn: Arc<AtomicBool>,
) -> AdapterRegistry {
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("claude"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAcpAdapter::new(
                log.clone(),
                fail_resume.clone(),
                busy_turn.clone(),
            ))
        }),
        ClaudeAdapter::model_reporting_profile(),
    );
    registry
}

async fn wait_for_headed_claude_composer_ready(state: &AppState, sid: &SessionId) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if let Some(pty) = state.pty_supervisor_for_test() {
            if let Some(screen) = pty.terminal_screen_for_test(sid) {
                if let Some((full, non_dim)) =
                    screen.composer_panes_for_input(nexus_pty::TuiSubmitStrategy::Claude)
                {
                    if nexus_pty::TuiSubmitStrategy::Claude.inspect_composer_draft(&full, &non_dim)
                        == nexus_pty::ComposerDraftState::Empty
                    {
                        return;
                    }
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for fake headed Claude empty composer screen on {sid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// T-1166 r2: A live headed Claude runtime whose `hooks.jsonl` ends with a verified completed
/// turn (even after `PreCompact` + `SubagentStop` + `SessionStart(source="compact")`, matching
/// Plank's live log) must switch cleanly to headless ACP after one or two daemon restarts.
#[tokio::test]
async fn adopted_claude_after_daemon_restarts_switches_to_headless() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-claude-args.log");
    let fake_claude = write_fake_claude_script(root.path(), &args_log);
    let _env =
        EnvGuard::set_with_wait_ms(&nexus_home, "NEXUS_CLAUDE_BIN", &fake_claude, Some("400"))
            .await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));

    // Daemon 1: start live headed Claude inside a real mux-host.
    let state1 = AppState::wire_pty_with_registry(
        store.clone(),
        &Config::default(),
        claude_switch_registry(log.clone(), fail_resume.clone(), busy_turn.clone()),
    )
    .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state1.skip_revive_readiness_for_test();
    state1.wait_for_runtime_identity_ready().await.unwrap();

    let key = "f3d10746-f717-4ff4-af99-15e569b603ba";
    let sid = register_split_runtime(
        &state1,
        "claude",
        "s_switch_plank_restart",
        "a_switch_plank_restart",
        "plank-restart",
        root.path().to_str().unwrap(),
        "pty",
        "headed",
        "mux",
        key,
    )
    .await;

    let start_headed = invoke_switch(
        &state1,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(
        start_headed.error.is_none(),
        "initial headed Claude launch must succeed: {:?}",
        start_headed.error
    );
    wait_for_headed_claude_composer_ready(&state1, &sid).await;

    // Write Plank's exact hooks.jsonl sequence ending with a completed turn after compaction.
    let paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(&nexus_home, &sid);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let hooks_body = [
        json!({"event":"SessionStart","payload":{"session_id":key,"hook_event_name":"SessionStart","source":"startup"}}),
        json!({"event":"UserPromptSubmit","payload":{"session_id":key,"prompt_id":"p1","hook_event_name":"UserPromptSubmit","prompt":"earlier turn"}}),
        json!({"event":"Stop","payload":{"session_id":key,"prompt_id":"p1","hook_event_name":"Stop","stop_hook_active":false}}),
        json!({"event":"PreCompact","payload":{"session_id":key,"prompt_id":"pc1","hook_event_name":"PreCompact"}}),
        json!({"event":"SubagentStop","payload":{"session_id":key,"prompt_id":"pc1","hook_event_name":"SubagentStop"}}),
        json!({"event":"SessionStart","payload":{"session_id":key,"prompt_id":"pc1","hook_event_name":"SessionStart","source":"compact"}}),
        json!({"event":"UserPromptSubmit","payload":{"session_id":key,"prompt_id":"p2","hook_event_name":"UserPromptSubmit","prompt":"just message triage"}}),
        json!({"event":"Stop","payload":{"session_id":key,"prompt_id":"p2","hook_event_name":"Stop","stop_hook_active":false}}),
    ]
    .into_iter()
    .map(|v| format!("{v}\n"))
    .collect::<String>();
    std::fs::write(&paths.hook_log_path, hooks_body).unwrap();

    // Daemon restart #1: detach without killing mux-host, boot fresh Daemon 2, adopt live mux.
    state1
        .pty_supervisor_for_test()
        .unwrap()
        .detach_for_shutdown(&sid, false)
        .await;
    drop(state1);

    let state2 = AppState::wire_pty_with_registry(
        store.clone(),
        &Config::default(),
        claude_switch_registry(log.clone(), fail_resume.clone(), busy_turn.clone()),
    )
    .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state2.skip_revive_readiness_for_test();
    state2.wait_for_runtime_identity_ready().await.unwrap();
    state2.adopt_active_pty_runtimes().await;
    wait_for_headed_claude_composer_ready(&state2, &sid).await;

    // Daemon restart #2 (matching batch6 -> batch6.1 two-restart sequence with no new hooks).
    state2
        .pty_supervisor_for_test()
        .unwrap()
        .detach_for_shutdown(&sid, false)
        .await;
    drop(state2);

    let state3 = AppState::wire_pty_with_registry(
        store.clone(),
        &Config::default(),
        claude_switch_registry(log.clone(), fail_resume.clone(), busy_turn.clone()),
    )
    .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state3.skip_revive_readiness_for_test();
    state3.wait_for_runtime_identity_ready().await.unwrap();
    state3.adopt_active_pty_runtimes().await;
    wait_for_headed_claude_composer_ready(&state3, &sid).await;

    // Mode switch must recognize verified idle evidence from hooks.jsonl and switch cleanly.
    let switched = invoke_switch(
        &state3,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        switched.error.is_none(),
        "adopted idle headed Claude after daemon restarts must switch to headless: {:?}",
        switched.error
    );
    let resp: SwitchModeResponse = serde_json::from_value(switched.result.unwrap()).unwrap();
    assert!(resp.switched);
    assert!(resp.headless);
    assert_eq!(resp.transport, "acp");
    assert_eq!(resp.native_session_id, key);
    assert_eq!(log.lock().unwrap().resumes, vec![key.to_string()]);

    state3.teardown_owned_transports_for_shutdown().await;
}

/// T-1166 r2 + T-1167 wait-for-idle parity: when an adopted headed Claude runtime has an open
/// pre-restart turn (no trailing Stop yet), `switchMode` must WAIT up to the idle budget instead
/// of flat-refusing with `"unknown or unavailable"`, fail closed with `"turn state is unknown"`
/// if it stays open, and succeed as soon as the matching `Stop` lands during the wait.
#[tokio::test]
async fn adopted_claude_unknown_turn_waits_for_stop_and_fails_closed_when_stuck() {
    use std::io::Write;

    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-claude-args.log");
    let fake_claude = write_fake_claude_script(root.path(), &args_log);
    let _env =
        EnvGuard::set_with_wait_ms(&nexus_home, "NEXUS_CLAUDE_BIN", &fake_claude, Some("300"))
            .await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));

    let state1 = AppState::wire_pty_with_registry(
        store.clone(),
        &Config::default(),
        claude_switch_registry(log.clone(), fail_resume.clone(), busy_turn.clone()),
    )
    .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state1.skip_revive_readiness_for_test();
    state1.wait_for_runtime_identity_ready().await.unwrap();

    let key = "f3d10746-f717-4ff4-af99-15e569b603bb";
    let sid = register_split_runtime(
        &state1,
        "claude",
        "s_switch_plank_wait",
        "a_switch_plank_wait",
        "plank-wait",
        root.path().to_str().unwrap(),
        "pty",
        "headed",
        "mux",
        key,
    )
    .await;

    let start_headed = invoke_switch(
        &state1,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(start_headed.error.is_none(), "{:?}", start_headed.error);
    wait_for_headed_claude_composer_ready(&state1, &sid).await;

    // Open turn (UserPromptSubmit with no Stop yet) before daemon restart.
    let paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(&nexus_home, &sid);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let open_hooks = format!(
        "{}\n{}\n",
        json!({"event":"SessionStart","payload":{"session_id":key,"hook_event_name":"SessionStart","source":"startup"}}),
        json!({"event":"UserPromptSubmit","payload":{"session_id":key,"prompt_id":"p_open","hook_event_name":"UserPromptSubmit","prompt":"still running"}}),
    );
    std::fs::write(&paths.hook_log_path, open_hooks).unwrap();

    state1
        .pty_supervisor_for_test()
        .unwrap()
        .detach_for_shutdown(&sid, false)
        .await;
    drop(state1);

    let state2 = AppState::wire_pty_with_registry(
        store.clone(),
        &Config::default(),
        claude_switch_registry(log.clone(), fail_resume.clone(), busy_turn.clone()),
    )
    .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state2.skip_revive_readiness_for_test();
    state2.wait_for_runtime_identity_ready().await.unwrap();
    state2.adopt_active_pty_runtimes().await;
    wait_for_headed_claude_composer_ready(&state2, &sid).await;

    // 1. With no Stop arriving, switch must WAIT for the idle budget (not flat-refuse via
    //    "unknown or unavailable") and then fail closed with "turn state is unknown".
    let started = std::time::Instant::now();
    let stuck = invoke_switch(
        &state2,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await
    .error
    .expect("open pre-restart Claude turn must fail closed once wait budget expires");
    let elapsed = started.elapsed();
    assert_eq!(stuck.code, codes::CONFLICT);
    assert!(
        stuck
            .message
            .contains("native Claude turn state is unknown"),
        "unexpected error: {}",
        stuck.message
    );
    assert!(
        !stuck.message.to_ascii_lowercase().contains("unavailable"),
        "Unknown state must not include 'unavailable' (breaks T-1167 wait-for-idle): {}",
        stuck.message
    );
    assert!(
        elapsed >= std::time::Duration::from_millis(200),
        "Unknown adopted Claude turn must wait for idle budget before refusing (elapsed={elapsed:?})"
    );

    // 2. Now give a 2.5s budget and emit the matching Stop 150ms after switch starts: switch
    //    must wait and succeed cleanly as soon as the Stop arrives.
    std::env::set_var("NEXUS_SWITCH_IDLE_WAIT_MS", "2500");
    let hook_log_bg = paths.hook_log_path.clone();
    let emitter = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&hook_log_bg)
            .unwrap();
        writeln!(
            file,
            "{}",
            json!({"event":"Stop","payload":{"session_id":key,"prompt_id":"p_open","hook_event_name":"Stop","stop_hook_active":false}})
        )
        .unwrap();
        file.flush().unwrap();
    });
    let switched = invoke_switch(
        &state2,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    emitter.await.unwrap();
    assert!(
        switched.error.is_none(),
        "adopted Claude switch must wait for matching Stop and succeed: {:?}",
        switched.error
    );
    let resp: SwitchModeResponse = serde_json::from_value(switched.result.unwrap()).unwrap();
    assert!(resp.switched);
    assert!(resp.headless);
    assert_eq!(resp.native_session_id, key);

    state2.teardown_owned_transports_for_shutdown().await;
}
