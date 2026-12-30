//! T-663: Bidirectional headed <-> headless mode switching preserving canonical identity and
//! native conversation (`agy` first, fail-closed for unqualified harnesses).

#![recursion_limit = "256"]

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

use async_trait::async_trait;
use clap::Parser;
use nexus::cli::{Cli, Command};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, MockAdapter, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::*;
use nexus_harness_antigravity::storage::{AntigravityRuntimeLaunch, AntigravityRuntimeStateRepo};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_store::command_kinds;
use nexus_store::repos::{
    AgentRuntimes, CommandIntents, IdentitySessions, NewCommandIntent, NewIdentitySession,
    Sessions, Threads, TransportModeSwitchOutcome,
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
    async fn set(nexus_home: &Path, fake_agy: &Path) -> Self {
        Self::set_with_home(nexus_home, fake_agy, None).await
    }

    async fn set_with_home(nexus_home: &Path, fake_agy: &Path, home: Option<&Path>) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await;
        let mut previous = vec![
            ("NEXUS_HOME", std::env::var_os("NEXUS_HOME")),
            ("NEXUS_AGY_BIN", std::env::var_os("NEXUS_AGY_BIN")),
        ];
        std::env::set_var("NEXUS_HOME", nexus_home);
        std::env::set_var("NEXUS_AGY_BIN", fake_agy);
        if let Some(home) = home {
            previous.push(("HOME", std::env::var_os("HOME")));
            std::env::set_var("HOME", home);
        }
        Self {
            _lock: lock,
            previous,
        }
    }
}

fn seed_brain_transcript(home: &Path, native_key: &str, contents: &str) -> PathBuf {
    let path = nexus_harness_antigravity::native::bridge::default_transcript_path_for_conversation(
        home, native_key,
    )
    .expect("test native conversation id must be valid");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, contents).unwrap();
    path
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

fn write_fake_agy_script(dir: &Path, args_log: &Path) -> PathBuf {
    let script = dir.join("fake-agy.sh");
    // Render a minimal valid empty Antigravity composer box with visible cursor inside `> `
    // so `ScreenModelBackend` + `TuiSubmitStrategy::Antigravity` positively observe an empty
    // focused composer without bypassing production draft/composer checks.
    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nprintf '\\033[2J\\033[H────────────────────\\r\\n> \\r\\n────────────────────\\033[2;3H'\nwhile true; do sleep 60; done\n",
        args_log.display()
    );
    std::fs::write(&script, body).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script
}

async fn wait_for_headed_composer_ready(state: &AppState, sid: &SessionId) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if let Some(pty) = state.pty_supervisor_for_test() {
            if let Some(screen) = pty.terminal_screen_for_test(sid) {
                if let Some((full, non_dim)) =
                    screen.composer_panes_for_input(nexus_pty::TuiSubmitStrategy::Antigravity)
                {
                    if nexus_pty::TuiSubmitStrategy::Antigravity
                        .inspect_composer_draft(&full, &non_dim)
                        == nexus_pty::ComposerDraftState::Empty
                    {
                        return;
                    }
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for fake headed agy empty composer screen on {sid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn emit_fake_agy_session_start_and_wait_idle(
    state: &AppState,
    nexus_home: &Path,
    sid: &SessionId,
    native_key: &str,
) {
    use std::io::Write;
    let paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
        nexus_home, sid,
    );
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.hook_log_path)
        .unwrap();
    writeln!(
        file,
        "{}",
        json!({
            "event": "SessionStart",
            "payload": {
                "hookEventName": "SessionStart",
                "conversationId": native_key
            }
        })
    )
    .unwrap();
    file.flush().unwrap();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if state.agent.observe_turn(sid).state == TurnState::VerifiedIdle {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for headed agy VerifiedIdle after SessionStart on {sid} (state={:?})",
            state.agent.observe_turn(sid).state
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    wait_for_headed_composer_ready(state, sid).await;
}

#[derive(Default)]
struct AcpSwitchLog {
    resumes: Vec<String>,
    opens: usize,
    kills: usize,
    extra_workspace_dirs: Vec<Vec<String>>,
    initial_session_modes: Vec<Option<String>>,
    cwds: Vec<Option<String>>,
}

struct RecordingAgyAcpAdapter {
    inner: MockAdapter,
    log: Arc<Mutex<AcpSwitchLog>>,
    native_root: Mutex<Option<String>>,
    fail_resume: Arc<AtomicBool>,
    busy_turn: Arc<AtomicBool>,
    turn_state_override: Arc<Mutex<Option<TurnState>>>,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    inject_hold: Arc<Mutex<Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>>,
}

impl RecordingAgyAcpAdapter {
    fn new(
        log: Arc<Mutex<AcpSwitchLog>>,
        fail_resume: Arc<AtomicBool>,
        busy_turn: Arc<AtomicBool>,
    ) -> Self {
        Self::new_with_controls(
            log,
            fail_resume,
            busy_turn,
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
        )
    }

    fn new_with_controls(
        log: Arc<Mutex<AcpSwitchLog>>,
        fail_resume: Arc<AtomicBool>,
        busy_turn: Arc<AtomicBool>,
        turn_state_override: Arc<Mutex<Option<TurnState>>>,
        inject_hold: Arc<
            Mutex<Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>,
        >,
    ) -> Self {
        Self {
            inner: MockAdapter::new(),
            log,
            native_root: Mutex::new(None),
            fail_resume,
            busy_turn,
            turn_state_override,
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            inject_hold,
        }
    }
}

#[async_trait]
impl Adapter for RecordingAgyAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.log.lock().unwrap().opens += 1;
        *self.native_root.lock().unwrap() = Some("unexpected-fresh-session".into());
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.log.lock().unwrap().resumes.push(resume_key.to_string());
        if self.fail_resume.load(Ordering::SeqCst) {
            return Err(NexusError::Adapter(
                "simulated agy acp session/resume failure".into(),
            ));
        }
        *self.native_root.lock().unwrap() = Some(resume_key.to_string());
        self.inner.resume(resume_key).await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        let _turn_guard = self.turn_lock.clone().lock_owned().await;
        self.busy_turn.store(true, Ordering::SeqCst);
        let hold = self.inject_hold.lock().unwrap().take();
        if let Some((entered_tx, release_rx)) = hold {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        }
        let res = self.inner.inject(prompt).await;
        self.busy_turn.store(false, Ordering::SeqCst);
        res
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
        if let Some(state) = *self.turn_state_override.lock().unwrap() {
            return TurnObservation {
                state,
                steer_capability: SteerCapability::InterruptAndSend,
                ..Default::default()
            };
        }
        if self.busy_turn.load(Ordering::SeqCst) {
            TurnObservation {
                state: TurnState::NativeOpen,
                steer_capability: SteerCapability::InterruptAndSend,
                ..Default::default()
            }
        } else {
            TurnObservation {
                state: TurnState::VerifiedIdle,
                steer_capability: SteerCapability::InterruptAndSend,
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

async fn register_split_agy_runtime(
    state: &AppState,
    session_id: &str,
    agent_id: &str,
    name: &str,
    cwd: &str,
    transport: &str,
    mode: &str,
    backend: &str,
    native_key: Option<&str>,
) -> SessionId {
    let sid = SessionId(session_id.into());
    state
        .register_and_wake(
            &sid,
            agent_id,
            Some(name),
            "Nexus",
            hid("agy"),
            None,
            &format!("ck_{session_id}"),
            Some(cwd.into()),
            transport,
            None,
        )
        .await
        .unwrap();
    if let Some(key) = native_key {
        Sessions::new(&state.store)
            .set_harness_session_id(&sid, key)
            .await
            .unwrap();
    }
    IdentitySessions::new(&state.store)
        .upsert(NewIdentitySession {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.into(),
            project: "Nexus".into(),
            harness: "agy".into(),
            mode: mode.into(),
            backend: Some(backend.into()),
            cwd: Some(cwd.into()),
            native_resume_key: native_key.map(str::to_string),
            client_key: Some(format!("ck_{session_id}")),
        })
        .await
        .unwrap();
    sid
}

#[tokio::test]
async fn agy_bidirectional_switch_preserves_identity_conversation_workspace_and_cursors() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let nexus_home = root.path().join("nexus-home");
    let workspace = root.path().join("user-repo");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set_with_home(&nexus_home, &fake_agy, Some(&home)).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let log_factory = log.clone();
    let fail_factory = fail_resume.clone();
    let busy_factory = busy_turn.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |ctx| {
            let mut guard = log_factory.lock().unwrap();
            guard.cwds.push(ctx.cwd.clone());
            guard
                .extra_workspace_dirs
                .push(ctx.extra_workspace_dirs.clone());
            guard
                .initial_session_modes
                .push(ctx.initial_session_mode.clone());
            Arc::new(RecordingAgyAcpAdapter::new(
                log_factory.clone(),
                fail_factory.clone(),
                busy_factory.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session_id = "s_agy_switch_roundtrip";
    let agent_id = "a_agy_switch_roundtrip";
    let native_key = "11111111-2222-3333-4444-555555555555";
    let private_cwd = nexus_home
        .join("agents")
        .join(agent_id)
        .join("sessions")
        .join(session_id);
    std::fs::create_dir_all(&private_cwd).unwrap();
    let private_cwd_str = private_cwd.to_string_lossy().into_owned();
    let workspace_str = workspace.to_string_lossy().into_owned();

    // Seed an agy agent that started HEADED (with private cwd + --add-dir workspace + transcript).
    let sid = register_split_agy_runtime(
        &state,
        session_id,
        agent_id,
        "alice",
        &private_cwd_str,
        "pty",
        "headed",
        "mux",
        Some(native_key),
    )
    .await;

    // Join a thread to verify bus memberships survive every mode switch untouched.
    let eng_thread = ThreadId("t_eng".into());
    Threads::new(&store)
        .create(&eng_thread, "Engineering", "Nexus", "operator")
        .await
        .unwrap();
    Threads::new(&store)
        .add_member(&eng_thread, "alice")
        .await
        .unwrap();

    let bridge_dir = nexus_home
        .join("antigravity-sessions")
        .join(session_id)
        .join("bridge");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    let transcript_path = seed_brain_transcript(&home, native_key, "{\"turn\":1}\n");
    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: sid.clone(),
        bridge_dir: bridge_dir.clone(),
        antigravity_session_id: Some(native_key.into()),
        launch_cwd: private_cwd.clone(),
        transcript_path: Some(transcript_path.clone()),
        bridge_pid: None,
        add_dirs: vec![workspace_str.clone()],
        execution_mode: Some("auto".into()),
    })
    .await
    .unwrap();
    repo.set_transcript_path_and_cursor(&sid, transcript_path.clone(), 11)
        .await
        .unwrap();

    // Mark initially stopped headed so we exercise switching headed -> headless.
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    // 1. Switch HEADED -> HEADLESS (ACP).
    let resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(resp.error.is_none(), "headed->headless failed: {:?}", resp.error);
    let switched: SwitchModeResponse = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(switched.session_id, sid);
    assert_eq!(switched.agent_id.0, agent_id);
    assert_eq!(switched.name, "alice");
    assert!(switched.headless);
    assert_eq!(switched.transport, "acp");
    assert_eq!(switched.native_session_id, native_key);
    assert!(switched.attach_command.is_empty());
    assert!(switched.switched);

    // ACP adapter must have been resumed with exact native_key (NEVER open_session) and given --add-dir.
    {
        let guard = log.lock().unwrap();
        assert_eq!(guard.opens, 0, "switch must never open a fresh ACP session");
        assert_eq!(guard.resumes, vec![native_key.to_string()]);
        assert_eq!(guard.extra_workspace_dirs, vec![vec![workspace_str.clone()]]);
        assert_eq!(guard.initial_session_modes, vec![Some("auto".into())]);
    }
    // Split-authority tables must all agree on headless ACP + preserved identity/conversation.
    let session_row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session_row.transport.as_deref(), Some("acp"));
    assert_eq!(session_row.agent_id.as_deref(), Some(agent_id));
    assert_eq!(session_row.harness_session_id.as_deref(), Some(native_key));
    let runtime_row = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime_row.transport.as_deref(), Some("acp"));
    assert!(runtime_row.active);
    let capsule = IdentitySessions::new(&store)
        .find(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capsule.mode, "headless");
    assert_eq!(capsule.backend.as_deref(), Some("acp"));
    assert_eq!(capsule.native_resume_key.as_deref(), Some(native_key));

    // 2. Idempotent live no-op: requesting headless while ALREADY live headless does NOT respawn!
    let noop_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(noop_resp.error.is_none(), "{:?}", noop_resp.error);
    let noop: SwitchModeResponse = serde_json::from_value(noop_resp.result.unwrap()).unwrap();
    assert!(!noop.switched);
    assert_eq!(log.lock().unwrap().resumes.len(), 1);

    // 3. Busy-turn refusal: an active ACP turn blocks switching without tearing down!
    busy_turn.store(true, Ordering::SeqCst);
    let busy_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    let busy_err = busy_resp.error.expect("busy turn must refuse mode switch");
    assert_eq!(busy_err.code, codes::CONFLICT);
    assert_eq!(
        log.lock().unwrap().kills,
        0,
        "busy refusal must not tear down the live ACP adapter"
    );
    busy_turn.store(false, Ordering::SeqCst);

    // Simulate turns appended to transcript_full.jsonl while headless so we verify cursor advance!
    let headless_turn_bytes = "{\"turn\":1}\n{\"turn\":2,\"text\":\"emitted-over-acp\"}\n";
    std::fs::write(&transcript_path, headless_turn_bytes).unwrap();
    let expected_eof = headless_turn_bytes.len() as i64;

    // 4. Switch HEADLESS -> HEADED (PTY).
    let to_headed_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(
        to_headed_resp.error.is_none(),
        "headless->headed failed: {:?}",
        to_headed_resp.error
    );
    let to_headed: SwitchModeResponse =
        serde_json::from_value(to_headed_resp.result.unwrap()).unwrap();
    assert_eq!(to_headed.session_id, sid);
    assert_eq!(to_headed.agent_id.0, agent_id);
    assert_eq!(to_headed.name, "alice");
    assert!(!to_headed.headless);
    assert_eq!(to_headed.transport, "pty");
    assert_eq!(to_headed.native_session_id, native_key);
    assert_eq!(to_headed.attach_command, format!("nexus attach {}", sid.0));
    assert!(to_headed.switched);

    // Old ACP adapter was killed, transcript cursor advanced to EOF, and fake headed agy launched
    // with exact --conversation <native_key> and --add-dir <workspace>.
    assert_eq!(log.lock().unwrap().kills, 1);
    let sidecar = repo.find_by_runtime_id(&sid).await.unwrap().unwrap();
    assert!(
        sidecar.transcript_cursor >= expected_eof,
        "headless->headed switch must advance transcript_cursor to EOF ({expected_eof}) to avoid replay, got {}",
        sidecar.transcript_cursor
    );
    assert_eq!(sidecar.resumed_origin, Some(true));

    // Wait briefly for fake-agy.sh to flush its argv log.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    let logged_args = loop {
        if let Ok(content) = std::fs::read_to_string(&args_log) {
            if !content.trim().is_empty() {
                break content;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for fake headed agy argv log"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    };
    assert!(
        logged_args.contains(&format!("--conversation {native_key}")),
        "headed agy must resume exact conversation id; got: {logged_args:?}"
    );
    assert!(
        logged_args.contains(&format!("--add-dir {workspace_str}")),
        "headed agy must preserve workspace --add-dir; got: {logged_args:?}"
    );

    // Split-authority tables must now agree on headed PTY/mux + preserved identity/conversation.
    let session_row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session_row.transport.as_deref(), Some("pty"));
    assert_eq!(session_row.agent_id.as_deref(), Some(agent_id));
    assert_eq!(session_row.harness_session_id.as_deref(), Some(native_key));
    let runtime_row = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime_row.transport.as_deref(), Some("pty"));
    assert!(runtime_row.active);
    let capsule = IdentitySessions::new(&store)
        .find(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capsule.mode, "headed");
    assert_eq!(capsule.backend.as_deref(), Some("mux"));
    assert_eq!(capsule.native_resume_key.as_deref(), Some(native_key));

    // Thread membership survived the entire round-trip untouched.
    let members = Threads::new(&store).members(&eng_thread).await.unwrap();
    assert!(
        members.iter().any(|m| m == agent_id || m == "alice"),
        "thread membership must survive mode switching: {members:?}"
    );

    // 5. Switch back HEADED -> HEADLESS (live headed teardown + ACP re-resume).
    emit_fake_agy_session_start_and_wait_idle(&state, &nexus_home, &sid, native_key).await;
    let back_to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        back_to_headless.error.is_none(),
        "live headed->headless failed: {:?}",
        back_to_headless.error
    );
    let back: SwitchModeResponse =
        serde_json::from_value(back_to_headless.result.unwrap()).unwrap();
    assert!(back.headless);
    assert!(back.switched);
    assert_eq!(log.lock().unwrap().resumes.len(), 2);

    // Clean up all owned test processes before dropping tempdir.
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn auth_payload_and_fail_closed_negative_controls() {
    let root = tempfile::tempdir().unwrap();
    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let log_factory = log.clone();
    let fail_factory = fail_resume.clone();
    let busy_factory = busy_turn.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |_| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_factory.clone(),
                fail_factory.clone(),
                busy_factory.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(root.path().to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Authorization enforced before payload parsing or target lookup.
    let mut non_admin = operator();
    non_admin.tier = Tier::Agent;
    non_admin.session = SessionId::from("s_other");
    let mut admin_agent = operator();
    admin_agent.agent_id = Some(AgentId("a_admin_agent".into()));
    admin_agent.session = SessionId::from("s_admin_agent");
    for caller in [None, Some(non_admin), Some(admin_agent)] {
        let resp = invoke_switch(&state, caller, json!({ "extra": true })).await;
        assert_eq!(resp.error.unwrap().code, codes::UNAUTHORIZED);
    }

    // 2. Unknown fields rejected (strict SwitchModeRequest).
    let bad_payload = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": "s_missing", "headless": true, "nativeId": "forged" }),
    )
    .await;
    assert_eq!(bad_payload.error.unwrap().code, codes::INVALID_PARAMS);

    // 3. Unsupported harness (e.g. hermes) fails closed.
    let hermes_sid = SessionId("s_hermes_nope".into());
    state
        .register_and_wake(
            &hermes_sid,
            "a_hermes_nope",
            Some("hermes-nope"),
            "Nexus",
            hid("hermes"),
            None,
            "ck_hermes_nope",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    let hermes_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": hermes_sid.0, "headless": true }),
    )
    .await
    .error
    .unwrap();
    assert_eq!(hermes_err.code, codes::INVALID_PARAMS);
    assert!(hermes_err
        .message
        .contains("agy, claude, codex, and opencode"));

    // 4. agy runtime without a durable native conversation id fails closed BEFORE teardown.
    let rootless_sid = register_split_agy_runtime(
        &state,
        "s_agy_rootless",
        "a_agy_rootless",
        "rootless",
        "/tmp",
        "pty",
        "headed",
        "mux",
        None,
    )
    .await;
    let rootless_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": rootless_sid.0, "headless": true }),
    )
    .await
    .error
    .unwrap();
    assert_eq!(rootless_err.code, codes::INVALID_PARAMS);
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&rootless_sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );

    // 5. Stopped runtime already in target mode revives cleanly in place with `switched = false`
    // (supports `nexus resume <agent> --headless` even when stopped in headless mode).
    let stopped_acp_sid = register_split_agy_runtime(
        &state,
        "s_agy_stopped_acp",
        "a_agy_stopped_acp",
        "sleeper",
        "/tmp",
        "acp",
        "headless",
        "acp",
        Some("22222222-3333-4444-5555-666666666666"),
    )
    .await;
    AgentRuntimes::new(&store)
        .stop(&stopped_acp_sid.0)
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&stopped_acp_sid, Presence::Offline)
        .await
        .unwrap();
    let revive_same = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": stopped_acp_sid.0, "headless": true }),
    )
    .await;
    assert!(revive_same.error.is_none(), "error: {:?}", revive_same.error);
    let revive_same_resp: SwitchModeResponse =
        serde_json::from_value(revive_same.result.unwrap()).unwrap();
    assert_eq!(revive_same_resp.session_id, stopped_acp_sid);
    assert!(revive_same_resp.headless);
    assert!(!revive_same_resp.switched);
    assert_eq!(revive_same_resp.transport, "acp");
    assert_eq!(state.agent.is_harness_alive(&stopped_acp_sid), Some(true));

    // 5b. Live subagents block mode switching (CONFLICT) without tearing down or flipping mode.
    let sub_sid = register_split_agy_runtime(
        &state,
        "s_agy_subagent_busy",
        "a_agy_subagent_busy",
        "sub-busy",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("22222222-4444-5555-6666-777777777777"),
    )
    .await;
    state.subagents.upsert(
        &sub_sid.0,
        Some("a_agy_subagent_busy"),
        nexus_contracts::RuntimeSubagentSummary {
            id: "sub_worker_1".into(),
            who: "researcher".into(),
            kind: nexus_contracts::RuntimeSubagentKind::AgySubagent,
            task: Some("background researcher".into()),
            started_at: nexus_common::now(),
            model: None,
            live: true,
        },
    );
    let sub_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sub_sid.0, "headless": true }),
    )
    .await
    .error
    .expect("live subagent must block mode switch");
    assert_eq!(sub_err.code, codes::CONFLICT);
    assert!(
        sub_err.message.contains("subagent"),
        "expected subagent refusal, got: {}",
        sub_err.message
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sub_sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert!(state.subagents.remove(&sub_sid.0, "sub_worker_1"));
    let after_sub_clear = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sub_sid.0, "headless": true }),
    )
    .await;
    assert!(
        after_sub_clear.error.is_none(),
        "switch must succeed once subagent finishes: {:?}",
        after_sub_clear.error
    );

    // 6. Failed target-mode launch rolls back durable transport/mode cleanly to previous mode!
    fail_resume.store(true, Ordering::SeqCst);
    let rollback_sid = register_split_agy_runtime(
        &state,
        "s_agy_rollback",
        "a_agy_rollback",
        "rollback",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("33333333-4444-5555-6666-777777777777"),
    )
    .await;
    let rollback_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": rollback_sid.0, "headless": true }),
    )
    .await
    .error
    .expect("failing ACP resume must return error");
    assert!(
        rollback_err
            .message
            .contains("simulated agy acp session/resume failure"),
        "unexpected error: {}",
        rollback_err.message
    );
    // Transport, mode, backend, and native_key must be cleanly rolled back to headed PTY/mux!
    let rb_session = Sessions::new(&store)
        .find_by_session_id(&rollback_sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rb_session.transport.as_deref(), Some("pty"));
    assert_eq!(
        rb_session.harness_session_id.as_deref(),
        Some("33333333-4444-5555-6666-777777777777")
    );
    let rb_runtime = AgentRuntimes::new(&store)
        .find_by_runtime_id(&rollback_sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rb_runtime.transport.as_deref(), Some("pty"));
    let rb_capsule = IdentitySessions::new(&store)
        .find(&rollback_sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rb_capsule.mode, "headed");
    assert_eq!(rb_capsule.backend.as_deref(), Some("mux"));
    assert_eq!(
        rb_capsule.native_resume_key.as_deref(),
        Some("33333333-4444-5555-6666-777777777777")
    );
    fail_resume.store(false, Ordering::SeqCst);

    // 7. Durable command_intents path (`harness.switch_mode`) runs through command_worker!
    let cmd_sid = register_split_agy_runtime(
        &state,
        "s_agy_cmd_worker",
        "a_agy_cmd_worker",
        "worker-agy",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("44444444-5555-6666-7777-888888888888"),
    )
    .await;
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_t663_switch".into(),
            kind: command_kinds::harness::SWITCH_MODE.into(),
            project: "Nexus".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: json!({ "sessionId": cmd_sid.0, "headless": true }).to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(&state)
        .await
        .unwrap());
    let done = CommandIntents::new(&store)
        .get("cmd_t663_switch")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "done", "error: {:?}", done.error_json);
    let cmd_resp: SwitchModeResponse =
        serde_json::from_str(done.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(cmd_resp.session_id, cmd_sid);
    assert!(cmd_resp.headless);
    assert!(cmd_resp.switched);

    state.teardown_owned_transports_for_shutdown().await;
}

#[test]
fn cli_switch_requires_exactly_one_mode_flag() {
    let headless = Cli::try_parse_from(["nexus", "switch", "alice", "--headless"]).unwrap();
    match headless.command {
        Command::Switch(args) => {
            assert_eq!(args.target, "alice");
            assert!(args.headless);
            assert!(!args.headed);
        }
        other => panic!("expected Switch, got {other:?}"),
    }

    let headed = Cli::try_parse_from(["nexus", "switch", "s_123", "--headed"]).unwrap();
    match headed.command {
        Command::Switch(args) => {
            assert_eq!(args.target, "s_123");
            assert!(!args.headless);
            assert!(args.headed);
        }
        other => panic!("expected Switch, got {other:?}"),
    }

    // Missing both flags -> rejected.
    assert!(Cli::try_parse_from(["nexus", "switch", "alice"]).is_err());
    // Both flags together -> rejected.
    assert!(Cli::try_parse_from(["nexus", "switch", "alice", "--headless", "--headed"]).is_err());

    // `nexus resume` supports bare transport-preserving revive AND `--headless`/`--headed` switch.
    let resume_bare = Cli::try_parse_from(["nexus", "resume", "alice"]).unwrap();
    match resume_bare.command {
        Command::Resume(args) => {
            assert_eq!(args.target, "alice");
            assert!(!args.headless);
            assert!(!args.headed);
        }
        other => panic!("expected Resume, got {other:?}"),
    }
    let resume_headless = Cli::try_parse_from(["nexus", "resume", "alice", "--headless"]).unwrap();
    match resume_headless.command {
        Command::Resume(args) => {
            assert_eq!(args.target, "alice");
            assert!(args.headless);
            assert!(!args.headed);
        }
        other => panic!("expected Resume, got {other:?}"),
    }
    let resume_headed = Cli::try_parse_from(["nexus", "resume", "s_123", "--headed"]).unwrap();
    match resume_headed.command {
        Command::Resume(args) => {
            assert_eq!(args.target, "s_123");
            assert!(!args.headless);
            assert!(args.headed);
        }
        other => panic!("expected Resume, got {other:?}"),
    }
    assert!(Cli::try_parse_from(["nexus", "resume", "alice", "--headless", "--headed"]).is_err());
}

fn single_dm_batch(id: &str, body: &str) -> NexusBatch {
    let mid = MessageId(id.into());
    NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: mid.clone(),
            from: "operator".into(),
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
        dm_message_ids: vec![mid.clone()],
        thread_message_ids: vec![],
        message_ids: vec![mid],
    }
}

/// R1 ACP control:
/// 1. Initial `TurnState::Unknown` / `Unavailable` refuses mode switch without killing or switching.
/// 2. From verified idle, holding the readiness probe after the initial idle check and starting an
///    ACTUAL owned ACP turn (locking `turn_lock`) refuses final teardown admission when released —
///    with 0 kills, unchanged durable mode (`acp`/`headless`), and unchanged transcript cursor.
/// 3. Once the owned turn finishes, verified-idle switch succeeds cleanly.
#[tokio::test]
async fn acp_readiness_barrier_refuses_concurrent_owned_turn_and_unknown_state() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set_with_home(&nexus_home, &fake_agy, Some(&home)).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let turn_state_override: Arc<Mutex<Option<TurnState>>> = Arc::new(Mutex::new(None));
    let inject_hold: Arc<
        Mutex<Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>,
    > = Arc::new(Mutex::new(None));

    let mut registry = AdapterRegistry::new();
    {
        let log_f = log.clone();
        let fail_f = fail_resume.clone();
        let busy_f = busy_turn.clone();
        let state_f = turn_state_override.clone();
        let hold_f = inject_hold.clone();
        registry.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new_with_controls(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                    state_f.clone(),
                    hold_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }

    let state = Arc::new(
        AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
            .with_nexus_home(nexus_home.to_string_lossy().into_owned()),
    );
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid_str = "s_r1_acp";
    let aid = "a_r1_acp";
    let native_key = "aaaaaaaa-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        sid_str,
        aid,
        "r1-acp",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(native_key),
    )
    .await;

    let bridge_dir = nexus_home
        .join("antigravity-sessions")
        .join(sid_str)
        .join("bridge");
    std::fs::create_dir_all(&bridge_dir).unwrap();
    let transcript_path = seed_brain_transcript(&home, native_key, "{\"turn\":1}\n{\"turn\":2}\n");
    let repo = AntigravityRuntimeStateRepo::new(&store);
    repo.upsert_launch(AntigravityRuntimeLaunch {
        runtime_id: sid.clone(),
        bridge_dir,
        antigravity_session_id: Some(native_key.into()),
        launch_cwd: PathBuf::from("/tmp"),
        transcript_path: Some(transcript_path.clone()),
        bridge_pid: None,
        add_dirs: vec![],
        execution_mode: Some("auto".into()),
    })
    .await
    .unwrap();
    repo.set_transcript_path_and_cursor(&sid, transcript_path.clone(), 5)
        .await
        .unwrap();

    // Bring up live headless ACP first from stopped headed state.
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();
    let to_acp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(to_acp.error.is_none(), "{:?}", to_acp.error);
    let cursor_before_refusal = repo
        .find_by_runtime_id(&sid)
        .await
        .unwrap()
        .unwrap()
        .transcript_cursor;
    assert_eq!(
        cursor_before_refusal, 22,
        "initial headed->headless switch should drain seeded transcript to EOF"
    );
    // Append unread bytes after ACP starts so a refused switch that mistakenly drains is caught.
    std::fs::write(
        &transcript_path,
        "{\"turn\":1}\n{\"turn\":2}\n{\"turn\":3}\n",
    )
    .unwrap();

    // 1. Unknown / Unavailable initial turn observation MUST fail closed without killing or switching.
    for state_val in [TurnState::Unknown, TurnState::Unavailable] {
        *turn_state_override.lock().unwrap() = Some(state_val);
        let resp = invoke_switch(
            &state,
            Some(operator()),
            json!({ "sessionId": sid.0, "headless": false }),
        )
        .await;
        let err = resp
            .error
            .expect("Unknown/Unavailable turn state must refuse mode switch");
        assert_eq!(err.code, codes::CONFLICT);
        assert_eq!(log.lock().unwrap().kills, 0, "must not kill on {state_val:?}");
        assert_eq!(
            repo.find_by_runtime_id(&sid).await.unwrap().unwrap().transcript_cursor,
            cursor_before_refusal,
            "must not advance transcript cursor on refused switch"
        );
    }
    *turn_state_override.lock().unwrap() = None;

    // 2. Hold readiness probe after initial VerifiedIdle check, start an ACTUAL owned ACP turn
    //    (locking `turn_lock`), then release readiness -> MUST refuse without killing or changing mode!
    let (ready_entered_tx, ready_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (ready_release_tx, ready_release_rx) = tokio::sync::oneshot::channel::<()>();
    let ready_entered = Arc::new(Mutex::new(Some(ready_entered_tx)));
    let ready_release = Arc::new(Mutex::new(Some(ready_release_rx)));
    state.set_revive_readiness_hook_for_test(Some(Arc::new(move || {
        let entered = ready_entered.lock().unwrap().take();
        let release = ready_release.lock().unwrap().take();
        Box::pin(async move {
            if let Some(tx) = entered {
                let _ = tx.send(());
            }
            if let Some(rx) = release {
                let _ = rx.await;
            }
            Ok(())
        })
    })));

    let state_for_switch = state.clone();
    let sid_for_switch = sid.clone();
    let switch_task = tokio::spawn(async move {
        invoke_switch(
            &state_for_switch,
            Some(operator()),
            json!({ "sessionId": sid_for_switch.0, "headless": false }),
        )
        .await
    });

    // Wait deterministically until switch_runtime_mode is paused inside revive_readiness_for_row.
    tokio::time::timeout(std::time::Duration::from_secs(5), ready_entered_rx)
        .await
        .expect("timed out waiting for readiness hook entry")
        .unwrap();

    // Start an actual owned ACP turn while readiness is held.
    let (turn_entered_tx, turn_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (turn_release_tx, turn_release_rx) = tokio::sync::oneshot::channel::<()>();
    *inject_hold.lock().unwrap() = Some((turn_entered_tx, turn_release_rx));
    let state_for_turn = state.clone();
    let sid_for_turn = sid.clone();
    let turn_task = tokio::spawn(async move {
        state_for_turn
            .agent
            .inject_turn(&sid_for_turn, &single_dm_batch("m_r1_live", "real turn"))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), turn_entered_rx)
        .await
        .expect("timed out waiting for owned ACP turn entry")
        .unwrap();

    // Release readiness probe -> final fenced admission MUST see the live turn and refuse!
    ready_release_tx.send(()).unwrap();
    let refused = switch_task.await.unwrap();
    let err = refused
        .error
        .expect("concurrent owned ACP turn during readiness must refuse mode switch");
    assert_eq!(err.code, codes::CONFLICT);
    assert_eq!(
        log.lock().unwrap().kills,
        0,
        "refused switch must not kill live ACP adapter"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("acp")
    );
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
    assert_eq!(
        IdentitySessions::new(&store)
            .find(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .mode,
        "headless"
    );
    assert_eq!(
        repo.find_by_runtime_id(&sid).await.unwrap().unwrap().transcript_cursor,
        cursor_before_refusal,
        "refused switch must not advance transcript cursor"
    );

    // Finish the owned turn and clear readiness hook -> switch succeeds cleanly from verified idle.
    turn_release_tx.send(()).unwrap();
    turn_task.await.unwrap().unwrap();
    state.set_revive_readiness_hook_for_test(None);

    let ok_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(ok_resp.error.is_none(), "{:?}", ok_resp.error);
    assert_eq!(log.lock().unwrap().kills, 1);

    state.teardown_owned_transports_for_shutdown().await;
}

/// R1 Headed control:
/// 1. From verified idle live headed `agy`, hold readiness probe -> type a real human draft into
///    the attached terminal -> release -> MUST refuse (`CONFLICT`) without killing or changing mode.
/// 2. From verified idle live headed `agy`, hold readiness probe -> register a live subagent during
///    the wait -> release -> MUST refuse (`CONFLICT`) without killing or changing mode.
/// 3. Once the subagent clears, verified-idle switch succeeds cleanly.
#[tokio::test]
async fn headed_readiness_barrier_refuses_human_draft_and_live_subagent() {
    use nexus_pty::TerminalBackend;

    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let mut registry = AdapterRegistry::new();
    {
        let log_f = log.clone();
        let fail_f = fail_resume.clone();
        let busy_f = busy_turn.clone();
        registry.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }

    let state = Arc::new(
        AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
            .with_nexus_home(nexus_home.to_string_lossy().into_owned()),
    );
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Launch a live headed agy runtime via stopped-same-mode switch.
    let sid_draft = register_split_agy_runtime(
        &state,
        "s_r1_headed_draft",
        "a_r1_headed_draft",
        "r1-draft",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("bbbbbbbb-1111-2222-3333-444444444444"),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid_draft.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid_draft, Presence::Offline)
        .await
        .unwrap();
    let start_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_draft.0, "headless": false }),
    )
    .await;
    assert!(start_headed.error.is_none(), "{:?}", start_headed.error);
    wait_for_headed_composer_ready(&state, &sid_draft).await;

    // 0. Before SessionStart establishes VerifiedIdle, headed TurnState::Unknown MUST fail closed!
    assert_eq!(state.agent.observe_turn(&sid_draft).state, TurnState::Unknown);
    let unknown_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_draft.0, "headless": true }),
    )
    .await;
    assert_eq!(
        unknown_headed
            .error
            .expect("Unknown headed turn state must refuse mode switch")
            .code,
        codes::CONFLICT
    );
    assert_eq!(state.agent.is_harness_alive(&sid_draft), Some(true));

    // Now emit authentic SessionStart hook so headed agy reaches VerifiedIdle.
    emit_fake_agy_session_start_and_wait_idle(
        &state,
        &nexus_home,
        &sid_draft,
        "bbbbbbbb-1111-2222-3333-444444444444",
    )
    .await;

    // 1. Hold readiness probe -> type real human draft via attached terminal writer -> release!
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let entered = Arc::new(Mutex::new(Some(entered_tx)));
    let release = Arc::new(Mutex::new(Some(release_rx)));
    state.set_revive_readiness_hook_for_test(Some(Arc::new(move || {
        let e = entered.lock().unwrap().take();
        let r = release.lock().unwrap().take();
        Box::pin(async move {
            if let Some(tx) = e {
                let _ = tx.send(());
            }
            if let Some(rx) = r {
                let _ = rx.await;
            }
            Ok(())
        })
    })));

    let st_switch = state.clone();
    let sid_switch = sid_draft.clone();
    let switch_task = tokio::spawn(async move {
        invoke_switch(
            &st_switch,
            Some(operator()),
            json!({ "sessionId": sid_switch.0, "headless": true }),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
        .await
        .expect("timed out waiting for headed draft readiness hook entry")
        .unwrap();

    // Type an unsent human draft into the real attached ScreenModelBackend!
    let screen = state
        .pty_supervisor_for_test()
        .unwrap()
        .terminal_screen_for_test(&sid_draft)
        .expect("headed terminal screen must exist");
    let attachment = screen.attach();
    attachment
        .writer
        .write_bytes(b"unsent human draft")
        .expect("write human draft keystrokes");
    // Wait briefly for PTY echo to appear in the screen model (and keystroke timestamp is already recorded).
    let echo_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while tokio::time::Instant::now() < echo_deadline {
        if screen
            .contents_for_input()
            .is_some_and(|s| s.contains("unsent human draft"))
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }

    release_tx.send(()).unwrap();
    let draft_resp = switch_task.await.unwrap();
    let draft_err = draft_resp
        .error
        .expect("human draft typed during readiness must refuse mode switch");
    assert_eq!(draft_err.code, codes::CONFLICT);
    assert_eq!(
        state.agent.is_harness_alive(&sid_draft),
        Some(true),
        "live headed process must remain alive when human draft refuses switch"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid_draft)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert_eq!(log.lock().unwrap().resumes.len(), 0);
    state.set_revive_readiness_hook_for_test(None);

    // 2. Live subagent appearing during readiness wait -> MUST refuse without killing!
    let sid_sub = register_split_agy_runtime(
        &state,
        "s_r1_headed_sub",
        "a_r1_headed_sub",
        "r1-sub",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("cccccccc-1111-2222-3333-444444444444"),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid_sub.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid_sub, Presence::Offline)
        .await
        .unwrap();
    let start_sub = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_sub.0, "headless": false }),
    )
    .await;
    assert!(start_sub.error.is_none(), "{:?}", start_sub.error);
    emit_fake_agy_session_start_and_wait_idle(
        &state,
        &nexus_home,
        &sid_sub,
        "cccccccc-1111-2222-3333-444444444444",
    )
    .await;

    let (entered_tx2, entered_rx2) = tokio::sync::oneshot::channel::<()>();
    let (release_tx2, release_rx2) = tokio::sync::oneshot::channel::<()>();
    let entered2 = Arc::new(Mutex::new(Some(entered_tx2)));
    let release2 = Arc::new(Mutex::new(Some(release_rx2)));
    state.set_revive_readiness_hook_for_test(Some(Arc::new(move || {
        let e = entered2.lock().unwrap().take();
        let r = release2.lock().unwrap().take();
        Box::pin(async move {
            if let Some(tx) = e {
                let _ = tx.send(());
            }
            if let Some(rx) = r {
                let _ = rx.await;
            }
            Ok(())
        })
    })));

    let st_sub = state.clone();
    let sid_sub_clone = sid_sub.clone();
    let sub_switch_task = tokio::spawn(async move {
        invoke_switch(
            &st_sub,
            Some(operator()),
            json!({ "sessionId": sid_sub_clone.0, "headless": true }),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx2)
        .await
        .expect("timed out waiting for headed subagent readiness hook entry")
        .unwrap();

    state.subagents.upsert(
        &sid_sub.0,
        Some("a_r1_headed_sub"),
        RuntimeSubagentSummary {
            id: "sub_during_readiness".into(),
            who: "worker".into(),
            kind: RuntimeSubagentKind::AgySubagent,
            task: Some("mid-readiness worker".into()),
            started_at: nexus_common::now(),
            model: None,
            live: true,
        },
    );
    release_tx2.send(()).unwrap();
    let sub_resp = sub_switch_task.await.unwrap();
    let sub_err = sub_resp
        .error
        .expect("live subagent appearing during readiness must refuse mode switch");
    assert_eq!(sub_err.code, codes::CONFLICT);
    assert_eq!(
        state.agent.is_harness_alive(&sid_sub),
        Some(true),
        "live headed process must remain alive when live subagent refuses switch"
    );
    assert_eq!(log.lock().unwrap().resumes.len(), 0);

    // Clear subagent + readiness hook -> verified-idle switch succeeds cleanly.
    assert!(state.subagents.remove(&sid_sub.0, "sub_during_readiness"));
    state.set_revive_readiness_hook_for_test(None);
    let ok_sub = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_sub.0, "headless": true }),
    )
    .await;
    assert!(ok_sub.error.is_none(), "{:?}", ok_sub.error);
    assert_eq!(log.lock().unwrap().resumes.len(), 1);

    state.teardown_owned_transports_for_shutdown().await;
}

/// R2 Forward split-store controls:
/// 1. SQLite trigger error on `sessions` UPDATE after identity commit -> returns truthful
///    `INTERNAL_ERROR` (NOT ordinary identity-unchanged `CONFLICT`), reconciles identity back to
///    `pty`/`headed`/`mux` matching `sessions`, and restart + explicit resume launches once in
///    headed mode with 0 ACP launches.
/// 2. Zero-row mismatch on `sessions` UPDATE after identity commit (via `BEFORE UPDATE` row delete
///    trigger) -> returns `TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
///    missing_session_row: true }` -> caller rolls back identity AND restores compatibility session
///    so BOTH stores agree on `pty`/`headed`/`mux`!
#[tokio::test]
async fn split_store_forward_projection_trigger_and_zero_row_reconcile_and_resume() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let id_db = root.path().join("identity.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let mut registry = AdapterRegistry::new();
    {
        let log_f = log.clone();
        let fail_f = fail_resume.clone();
        let busy_f = busy_turn.clone();
        registry.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    // --- Subcase A: SQLite trigger error on compatibility `sessions` UPDATE after identity commit ---
    let key_a = "dddddddd-1111-2222-3333-444444444444";
    let sid_a = register_split_agy_runtime(
        &state,
        "s_r2_fwd_trig",
        "a_r2_fwd_trig",
        "r2-trig",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key_a),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid_a.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid_a, Presence::Offline)
        .await
        .unwrap();

    // Install trigger ONLY on compatibility `store.conn` (identity store commits first!).
    store
        .conn
        .execute(
            "CREATE TRIGGER fail_r2_fwd_sessions
             BEFORE UPDATE ON sessions
             WHEN NEW.session_id = 's_r2_fwd_trig' AND NEW.transport = 'acp'
             BEGIN
                 SELECT RAISE(ABORT, 'simulated_sessions_projection_fault');
             END",
            (),
        )
        .await
        .unwrap();

    let trig_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_a.0, "headless": true }),
    )
    .await;
    let trig_err = trig_resp
        .error
        .expect("sessions projection trigger error must fail switch");
    assert_eq!(
        trig_err.code,
        codes::INTERNAL_ERROR,
        "partial-commit projection fault must not masquerade as unchanged CONFLICT: {trig_err:?}"
    );
    assert!(
        trig_err.message.contains("simulated_sessions_projection_fault"),
        "must surface exact projection failure: {}",
        trig_err.message
    );
    store
        .conn
        .execute("DROP TRIGGER fail_r2_fwd_sessions", ())
        .await
        .unwrap();

    // BOTH stores must agree on `pty`/`headed`/`mux` with exact native_key and 0 ACP launches!
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid_a.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert_eq!(
        IdentitySessions::new(&store)
            .find(&sid_a.0)
            .await
            .unwrap()
            .unwrap()
            .mode,
        "headed"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid_a)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert_eq!(log.lock().unwrap().resumes.len(), 0);

    // --- Subcase B: Zero-row mismatch on compatibility `sessions` UPDATE after identity commit ---
    let key_b = "eeeeeeee-1111-2222-3333-444444444444";
    let sid_b = register_split_agy_runtime(
        &state,
        "s_r2_fwd_zero",
        "a_r2_fwd_zero",
        "r2-zero",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key_b),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid_b.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid_b, Presence::Offline)
        .await
        .unwrap();

    // Direct repo-level verification of `IdentityCommittedSessionProjectionFailed { missing_session_row: true }`.
    store
        .conn
        .execute("DELETE FROM sessions WHERE session_id = 's_r2_fwd_zero'", ())
        .await
        .unwrap();
    let repo_zero = AgentRuntimes::new(&store)
        .switch_transport_mode(&sid_b.0, "a_r2_fwd_zero", "agy", "acp", "headless", "acp", key_b)
        .await
        .unwrap();
    assert!(
        matches!(
            repo_zero,
            TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                missing_session_row: true,
                ..
            }
        ),
        "expected missing_session_row partial commit, got {repo_zero:?}"
    );
    // Reconcile identity back to headed and rehydrate sessions so we also test end-to-end zero-row in switch_mode!
    let _ = AgentRuntimes::new(&store)
        .switch_transport_mode(&sid_b.0, "a_r2_fwd_zero", "agy", "pty", "headed", "mux", key_b)
        .await
        .unwrap();
    state.restore_runtime_identity_sessions_once().await.unwrap();
    // BEFORE UPDATE trigger deletes the row so SQLite `UPDATE sessions` returns Ok(0) rows!
    store
        .conn
        .execute(
            "CREATE TRIGGER zero_row_r2_fwd_sessions
             BEFORE UPDATE ON sessions
             WHEN NEW.session_id = 's_r2_fwd_zero' AND NEW.transport = 'acp'
             BEGIN
                 DELETE FROM sessions WHERE session_id = OLD.session_id;
             END",
            (),
        )
        .await
        .unwrap();

    let zero_resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid_b.0, "headless": true }),
    )
    .await;
    let zero_err = zero_resp
        .error
        .expect("zero-row sessions projection must fail switch");
    assert_eq!(zero_err.code, codes::INTERNAL_ERROR);
    assert!(
        zero_err.message.contains("affected 0 rows"),
        "must report zero-row projection failure truthfully: {}",
        zero_err.message
    );
    // Identity rolled back to headed AND compatibility session restored so BOTH stores agree!
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid_b.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert_eq!(
        IdentitySessions::new(&store)
            .find(&sid_b.0)
            .await
            .unwrap()
            .unwrap()
            .mode,
        "headed"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid_b)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );

    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(store);
    drop(daemon_store);

    // --- Restart daemon and resume retained identity: BOTH stores agree, single headed launch! ---
    let daemon_store2 = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store2 = Arc::new(daemon_store2.compatibility_store());
    let log2 = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let mut registry2 = AdapterRegistry::new();
    {
        let log_f = log2.clone();
        let fail_f = Arc::new(AtomicBool::new(false));
        let busy_f = Arc::new(AtomicBool::new(false));
        registry2.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }
    let state2 = AppState::wire_pty_with_registry(store2.clone(), &Config::default(), registry2)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state2.skip_revive_readiness_for_test();
    state2.wait_for_runtime_identity_ready().await.unwrap();

    for (sid, key) in [(&sid_a, key_a), (&sid_b, key_b)] {
        assert_eq!(
            Sessions::new(&store2)
                .find_by_session_id(sid)
                .await
                .unwrap()
                .unwrap()
                .transport
                .as_deref(),
            Some("pty")
        );
        assert_eq!(
            AgentRuntimes::new(&store2)
                .find_by_runtime_id(&sid.0)
                .await
                .unwrap()
                .unwrap()
                .transport
                .as_deref(),
            Some("pty")
        );
        assert_eq!(
            IdentitySessions::new(&store2)
                .find(&sid.0)
                .await
                .unwrap()
                .unwrap()
                .native_resume_key
                .as_deref(),
            Some(key)
        );
    }

    // Explicit resume of sid_a launches headed once, 0 ACP launches.
    let resume_resp = invoke_switch(
        &state2,
        Some(operator()),
        json!({ "sessionId": sid_a.0, "headless": false }),
    )
    .await;
    assert!(resume_resp.error.is_none(), "{:?}", resume_resp.error);
    wait_for_headed_composer_ready(&state2, &sid_a).await;
    assert_eq!(log2.lock().unwrap().resumes.len(), 0);
    assert_eq!(log2.lock().unwrap().opens, 0);
    let logged = std::fs::read_to_string(&args_log).unwrap();
    let launches: Vec<_> = logged.lines().filter(|l| l.contains(key_a)).collect();
    assert_eq!(
        launches.len(),
        1,
        "must launch exactly once in agreed headed mode, got {launches:?}"
    );

    state2.teardown_owned_transports_for_shutdown().await;
}

/// R2 Rollback second-store failure control:
/// Forward conversion commits BOTH stores (`pty -> acp`), ACP resume fails, rollback commits
/// identity back to `pty`/`headed`/`mux` while rollback's compatibility `sessions` UPDATE fails
/// via SQLite trigger. Caller MUST NOT discard the rollback projection error (returns
/// `INTERNAL_ERROR` naming BOTH failures), and restarting the daemon reconciles compatibility
/// `sessions` from authoritative identity so BOTH stores agree on `pty`/`headed`/`mux` and resume
/// launches once in headed mode with 0 wrong-mode launches.
#[tokio::test]
async fn split_store_rollback_second_store_failure_surfaces_error_and_restart_agrees() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let id_db = root.path().join("identity.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(true));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let mut registry = AdapterRegistry::new();
    {
        let log_f = log.clone();
        let fail_f = fail_resume.clone();
        let busy_f = busy_turn.clone();
        registry.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "ffffffff-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        "s_r2_rb_fault",
        "a_r2_rb_fault",
        "r2-rb",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    // Forward `pty -> acp` succeeds on both stores; rollback `acp -> pty` fails on `sessions`!
    store
        .conn
        .execute(
            "CREATE TRIGGER fail_r2_rollback_sessions
             BEFORE UPDATE ON sessions
             WHEN NEW.session_id = 's_r2_rb_fault' AND OLD.transport = 'acp' AND NEW.transport = 'pty'
             BEGIN
                 SELECT RAISE(ABORT, 'simulated_rollback_projection_fault');
             END",
            (),
        )
        .await
        .unwrap();

    let resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    let err = resp
        .error
        .expect("failed resume + rollback projection fault must return error");
    assert_eq!(err.code, codes::INTERNAL_ERROR);
    assert!(
        err.message.contains("simulated agy acp session/resume failure"),
        "must preserve original revive error: {}",
        err.message
    );
    assert!(
        err.message.contains("simulated_rollback_projection_fault"),
        "must NOT silently discard rollback second-store projection error: {}",
        err.message
    );

    // Durable identity store committed rollback back to `pty`/`headed`/`mux`.
    assert_eq!(
        AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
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

    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(store);
    drop(daemon_store);

    // Restart daemon -> volatile `sessions` is rebuilt from authoritative identity (`pty`/`headed`)!
    let daemon_store2 = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store2 = Arc::new(daemon_store2.compatibility_store());
    let log2 = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let mut registry2 = AdapterRegistry::new();
    {
        let log_f = log2.clone();
        let fail_f = Arc::new(AtomicBool::new(false));
        let busy_f = Arc::new(AtomicBool::new(false));
        registry2.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }
    let state2 = AppState::wire_pty_with_registry(store2.clone(), &Config::default(), registry2)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state2.skip_revive_readiness_for_test();
    state2.wait_for_runtime_identity_ready().await.unwrap();

    // BOTH stores now agree on `pty`/`headed`/`mux` with exact conversation key!
    let s2 = Sessions::new(&store2)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s2.transport.as_deref(), Some("pty"));
    assert_eq!(s2.harness_session_id.as_deref(), Some(key));
    assert_eq!(
        AgentRuntimes::new(&store2)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );
    assert_eq!(
        IdentitySessions::new(&store2)
            .find(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .mode,
        "headed"
    );

    // Resuming the retained identity via bare transport-preserving `revive` launches once in headed
    // mode with 0 ACP launches!
    let revive_resp = route_request(
        &state2,
        Some(operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "revive",
            "params": { "sessionId": sid.0 }
        }))
        .unwrap(),
    )
    .await;
    assert!(revive_resp.error.is_none(), "{:?}", revive_resp.error);
    let spawned: SpawnResponse = serde_json::from_value(revive_resp.result.unwrap()).unwrap();
    assert_eq!(spawned.session_id, sid);
    wait_for_headed_composer_ready(&state2, &sid).await;
    assert_eq!(log2.lock().unwrap().resumes.len(), 0);
    assert_eq!(log2.lock().unwrap().opens, 0);
    let logged = std::fs::read_to_string(&args_log).unwrap();
    let launches: Vec<_> = logged.lines().filter(|l| l.contains(key)).collect();
    assert_eq!(
        launches.len(),
        1,
        "restart/resume must launch exactly once in agreed headed mode, got {launches:?}"
    );

    state2.teardown_owned_transports_for_shutdown().await;
}

/// T-1168: Switching an offline headed `agy` runtime to headless ACP must emit BOTH `"resume"`
/// (from ACP runtime publication, matching headed PTY / Codex / OpenCode) AND `"mode_switched"`
/// on `sys.agent.lifecycle` so live subscribers (Lens / Gateway) immediately see the switched
/// headless agent online with `transport = "acp"` instead of staying frozen on stale `offline`.
#[tokio::test]
async fn headless_agy_switch_emits_resume_and_mode_switched_lifecycle_events() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let id_db = root.path().join("identity.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let mut registry = AdapterRegistry::new();
    {
        let log_f = log.clone();
        let fail_f = fail_resume.clone();
        let busy_f = busy_turn.clone();
        registry.register_observed(
            &hid("agy"),
            Arc::new(move |_| {
                Arc::new(RecordingAgyAcpAdapter::new(
                    log_f.clone(),
                    fail_f.clone(),
                    busy_f.clone(),
                ))
            }),
            AntigravityAdapter::model_reporting_profile(),
        );
    }

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "11681168-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        "s_t1168_nel",
        "a_t1168_nel",
        "nel",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    let dev_events = nexus_store::repos::DeveloperEvents::new(&store);
    let before_seq = dev_events
        .latest_seq(nexus_store::repos::AGENT_LIFECYCLE_TOPIC)
        .await
        .unwrap();

    let resp = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(resp.error.is_none(), "switch failed: {:?}", resp.error);

    let after = dev_events
        .since(nexus_store::repos::AGENT_LIFECYCLE_TOPIC, before_seq)
        .await
        .unwrap();
    let lifecycles: Vec<&str> = after
        .iter()
        .filter(|row| row.session_id.as_deref() == Some(sid.0.as_str()))
        .filter_map(|row| row.lifecycle.as_deref())
        .collect();
    assert!(
        lifecycles.contains(&"mode_switched"),
        "expected mode_switched lifecycle event, got {lifecycles:?}"
    );
    assert!(
        lifecycles.contains(&"resume"),
        "expected ACP revive to emit resume lifecycle event (matching PTY/Codex/OpenCode), got {lifecycles:?}"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn headed_agy_idle_subagent_hook_does_not_poison_mode_switch() {
    use std::io::Write;

    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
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
        &hid("agy"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "11671167-aaaa-bbbb-cccc-000000000001";
    let sid = register_split_agy_runtime(
        &state,
        "s_t1167_sub_hook",
        "a_t1167_sub_hook",
        "subhook",
        root.path().to_str().unwrap(),
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    let start_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(start_headed.error.is_none(), "{:?}", start_headed.error);
    emit_fake_agy_session_start_and_wait_idle(&state, &nexus_home, &sid, key).await;

    // Emit a foreign subagent PreInvocation + Stop while root is already VerifiedIdle.
    let paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
        &nexus_home,
        &sid,
    );
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.hook_log_path)
        .unwrap();
    for ev in [
        json!({
            "event": "PreInvocation",
            "payload": {
                "hookEventName": "PreInvocation",
                "conversationId": "subagent-conv-9999",
                "invocationNum": 0,
                "lastUserInput": "helper task"
            }
        }),
        json!({
            "event": "Stop",
            "payload": {
                "hookEventName": "Stop",
                "conversationId": "subagent-conv-9999",
                "fullyIdle": true
            }
        }),
    ] {
        writeln!(file, "{ev}").unwrap();
    }
    file.flush().unwrap();
    // Wait for forwarder poll to ingest the subagent hooks.
    tokio::time::sleep(std::time::Duration::from_millis(450)).await;

    let switched = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(
        switched.error.is_none(),
        "completed foreign subagent hook while root is idle must not poison mode switch: {:?}",
        switched.error
    );
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn mode_switch_waits_for_busy_turn_to_reach_idle_in_both_directions() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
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
        &hid("agy"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "11671167-aaaa-bbbb-cccc-000000000002";
    let sid = register_split_agy_runtime(
        &state,
        "s_t1167_wait_idle",
        "a_t1167_wait_idle",
        "waiter",
        root.path().to_str().unwrap(),
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    // Start live headed agy (starts in TurnState::Unknown before SessionStart).
    let start_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(start_headed.error.is_none(), "{:?}", start_headed.error);
    wait_for_headed_composer_ready(&state, &sid).await;
    assert_eq!(state.agent.observe_turn(&sid).state, TurnState::Unknown);

    // Direction 1 (headed -> headless): invoke switch while Unknown, emit SessionStart 250ms later.
    // (The headed composer screen is already verified ready above; only write the SessionStart
    // hook here so the background task does not race the switch tearing down the headed screen.)
    let home_bg = nexus_home.clone();
    let sid_bg = sid.clone();
    let emitter = tokio::spawn(async move {
        use std::io::Write;
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
            &home_bg, &sid_bg,
        );
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            file,
            "{}",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hookEventName": "SessionStart",
                    "conversationId": key
                }
            })
        )
        .unwrap();
        file.flush().unwrap();
    });
    let to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    emitter.await.unwrap();
    assert!(
        to_headless.error.is_none(),
        "headed->headless switch must wait for idle instead of refusing immediately: {:?}",
        to_headless.error
    );

    // Direction 2 (headless -> headed): mark ACP busy, invoke switch, clear busy 250ms later.
    busy_turn.store(true, Ordering::SeqCst);
    let busy_bg = busy_turn.clone();
    let clearer = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        busy_bg.store(false, Ordering::SeqCst);
    });
    let to_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    clearer.await.unwrap();
    assert!(
        to_headed.error.is_none(),
        "headless->headed switch must wait for busy turn to reach idle instead of refusing immediately: {:?}",
        to_headed.error
    );

    state.teardown_owned_transports_for_shutdown().await;
}

/// T-1178 Item 2: switching `agy` headed -> headless MUST remove the Nexus-managed headed
/// plugin directory `<cwd>/.agents/plugins/nx-<8hex>/` (and legacy `nexus-bridge*`) so headless
/// `agy acp` sees only its single ACP `nexus-bus` server (no stale broken `nx-<hash>_nexus-bus`),
/// while preserving unrelated user plugins untouched. Switching back headless -> headed recreates
/// the managed plugin cleanly.
#[tokio::test]
async fn headed_to_headless_switch_cleans_stale_managed_plugin_and_preserves_user_plugins() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    let agent_cwd = root.path().join("agent-cwd");
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&agent_cwd).unwrap();

    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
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
        &hid("agy"),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "11781178-aaaa-bbbb-cccc-000000000001";
    let sid = register_split_agy_runtime(
        &state,
        "s_t1178_plugin_cleanup",
        "a_t1178_plugin_cleanup",
        "cleaner",
        agent_cwd.to_str().unwrap(),
        "acp",
        "headless",
        "acp",
        Some(key),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    // Seed an unrelated user plugin in BOTH the private session dir (where headed agy installs
    // its managed plugin) and the workspace dir.
    let private_cwd = nexus_home
        .join("agents")
        .join("a_t1178_plugin_cleanup")
        .join("sessions")
        .join("s_t1178_plugin_cleanup");
    let user_plugin_dir = private_cwd.join(".agents").join("plugins").join("user-custom");
    std::fs::create_dir_all(&user_plugin_dir).unwrap();
    std::fs::write(user_plugin_dir.join("plugin.json"), r#"{"name":"user-custom"}"#).unwrap();

    // Start headed agy -> creates Nexus's managed `.agents/plugins/nx-<8hex>/` in private_cwd.
    let start_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(start_headed.error.is_none(), "{:?}", start_headed.error);
    wait_for_headed_composer_ready(&state, &sid).await;

    let managed_name =
        nexus_harness_antigravity::native::bridge::plugin_name_for_session(Some(&sid));
    let managed_dir = private_cwd.join(".agents").join("plugins").join(&managed_name);
    assert!(
        managed_dir.join("mcp_config.json").exists(),
        "headed agy launch must create managed plugin {}",
        managed_dir.display()
    );
    // Also seed a stale managed plugin copy in agent_cwd to verify both locations are cleaned.
    let cwd_managed_dir = agent_cwd.join(".agents").join("plugins").join(&managed_name);
    std::fs::create_dir_all(&cwd_managed_dir).unwrap();
    std::fs::write(cwd_managed_dir.join("mcp_config.json"), "{}").unwrap();

    // Emit SessionStart so headed reaches VerifiedIdle, then switch headed -> headless.
    {
        use std::io::Write;
        let paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
            &nexus_home,
            &sid,
        );
        std::fs::create_dir_all(&paths.bridge_dir).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.hook_log_path)
            .unwrap();
        writeln!(
            file,
            "{}",
            json!({
                "event": "SessionStart",
                "payload": { "hookEventName": "SessionStart", "conversationId": key }
            })
        )
        .unwrap();
        file.flush().unwrap();
    }

    let to_headless = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(to_headless.error.is_none(), "{:?}", to_headless.error);

    assert!(
        !managed_dir.exists() && !cwd_managed_dir.exists(),
        "headed->headless switch MUST remove stale managed headed plugins {} and {} so headless agy acp has only one working nexus-bus MCP",
        managed_dir.display(),
        cwd_managed_dir.display()
    );
    assert!(
        user_plugin_dir.join("plugin.json").exists(),
        "unrelated user plugin must never be touched during mode switch"
    );

    // Switch back headless -> headed: managed plugin is cleanly recreated.
    let back_to_headed = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(back_to_headed.error.is_none(), "{:?}", back_to_headed.error);
    assert!(
        managed_dir.join("mcp_config.json").exists(),
        "headless->headed switch must recreate managed plugin {}",
        managed_dir.display()
    );

    state.teardown_owned_transports_for_shutdown().await;
}

async fn invoke_method(
    state: &AppState,
    caller: Option<Caller>,
    method: &str,
    params: Value,
) -> Response {
    route_request(
        state,
        caller,
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        }))
        .unwrap(),
    )
    .await
}

/// T-795: `harness.restart` (method `restart`) cycles a live runtime in its CURRENT mode through
/// the mode-switch machinery: same canonical session, a fresh native resume, `switched: true`,
/// while a same-mode `switchMode` stays a no-op. Restart and stop refuse non-human callers
/// exactly like switch.
#[tokio::test]
async fn restart_cycles_live_headless_runtime_in_same_mode_and_refuses_non_operators() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let (log_f, fail_f, busy_f) = (log.clone(), fail_resume.clone(), busy_turn.clone());
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |_| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );
    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "07950795-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        "s_t795_restart",
        "a_t795_restart",
        "restarter",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();

    // Authority: restart and stop refuse exactly the callers switch refuses, before parsing.
    let mut non_admin = operator();
    non_admin.tier = Tier::Agent;
    non_admin.session = SessionId::from("s_other");
    let mut admin_agent = operator();
    admin_agent.agent_id = Some(AgentId("a_admin_agent".into()));
    admin_agent.session = SessionId::from("s_admin_agent");
    for method in ["restart", "stop"] {
        for caller in [None, Some(non_admin.clone()), Some(admin_agent.clone())] {
            let resp = invoke_method(&state, caller, method, json!({ "sessionId": sid.0 })).await;
            assert_eq!(
                resp.error.map(|e| e.code),
                Some(codes::UNAUTHORIZED),
                "{method} must refuse non-operator callers like switchMode"
            );
        }
        let strict = invoke_method(
            &state,
            Some(operator()),
            method,
            json!({ "sessionId": sid.0, "headless": true }),
        )
        .await;
        assert_eq!(strict.error.map(|e| e.code), Some(codes::INVALID_PARAMS));
    }

    // Bring the runtime live headless.
    let live = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(live.error.is_none(), "switch failed: {:?}", live.error);
    let same_mode = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    let same_mode: SwitchModeResponse = serde_json::from_value(same_mode.result.unwrap()).unwrap();
    assert!(!same_mode.switched, "same-mode switch stays a no-op");
    let (resumes_before, kills_before) = {
        let log = log.lock().unwrap();
        (log.resumes.len(), log.kills)
    };

    let restarted = invoke_method(
        &state,
        Some(operator()),
        "restart",
        json!({ "sessionId": sid.0 }),
    )
    .await;
    assert!(
        restarted.error.is_none(),
        "restart failed: {:?}",
        restarted.error
    );
    let restarted: SwitchModeResponse = serde_json::from_value(restarted.result.unwrap()).unwrap();
    assert!(restarted.switched, "restart must cycle a live runtime");
    assert!(restarted.headless, "restart keeps the current mode");
    assert_eq!(restarted.session_id, sid);
    assert_eq!(restarted.native_session_id, key);
    {
        let log = log.lock().unwrap();
        assert_eq!(log.kills, kills_before + 1, "old runtime torn down");
        assert_eq!(log.resumes.len(), resumes_before + 1, "new runtime resumed");
        assert_eq!(log.resumes.last().map(String::as_str), Some(key));
        assert_eq!(log.opens, 0, "restart never opens a fresh conversation");
    }
    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.transport.as_deref(), Some("acp"));
    assert_eq!(row.agent_id.as_deref(), Some("a_t795_restart"));

    state.teardown_owned_transports_for_shutdown().await;
}

/// T-1296: register a real agent session and grant it the admin tier (the keyring grant), so the
/// caller is a privileged agent: its own registered credential, tier admin, local.
async fn register_privileged_agent(state: &AppState, name: &str) -> Caller {
    let registered = route_request(
        state,
        None,
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "register",
            "params": {
                "name": name,
                "harness": "codex",
                "harnessSessionId": format!("ck-{name}-native"),
                "project": "default",
                "clientKey": format!("ck-{name}"),
                "tier": "agent",
                "kind": "agent",
                "role": "pm",
                "cwd": "/tmp"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(registered.error.is_none(), "register failed: {:?}", registered.error);
    let granted = invoke_method(
        state,
        Some(operator()),
        "admin.grantTier",
        json!({ "name": name, "tier": "admin" }),
    )
    .await;
    assert!(granted.error.is_none(), "grantTier failed: {:?}", granted.error);
    let caller = state.identity.resolve("default", name).await.unwrap();
    assert_eq!(caller.tier, Tier::Admin);
    assert!(caller.agent_id.is_some(), "a privileged agent uses its own agent identity");
    caller
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn privileged_agent_restarts_live_runtime_keeping_its_session() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let (log_f, fail_f, busy_f) = (log.clone(), fail_resume.clone(), busy_turn.clone());
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |_| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );
    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "12961296-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        "s_t1296_target",
        "a_t1296_target",
        "t1296-target",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some(key),
    )
    .await;
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Offline)
        .await
        .unwrap();
    let keeper = register_privileged_agent(&state, "t1296-keeper").await;

    // A spoofed admin agent (admin tier and an agent id, but no registered session) is refused.
    let mut spoof = operator();
    spoof.agent_id = Some(AgentId("a_t1296_spoof".into()));
    spoof.session = SessionId::from("s_t1296_spoof");
    let refused = invoke_method(&state, Some(spoof), "restart", json!({ "sessionId": sid.0 })).await;
    assert_eq!(refused.error.map(|e| e.code), Some(codes::UNAUTHORIZED));

    // The privileged agent brings the runtime live (mode switch), then restarts it.
    let live = invoke_switch(
        &state,
        Some(keeper.clone()),
        json!({ "sessionId": sid.0, "headless": true }),
    )
    .await;
    assert!(live.error.is_none(), "privileged switch failed: {:?}", live.error);
    let (resumes_before, kills_before) = {
        let log = log.lock().unwrap();
        (log.resumes.len(), log.kills)
    };
    let restarted = invoke_method(
        &state,
        Some(keeper.clone()),
        "restart",
        json!({ "sessionId": sid.0 }),
    )
    .await;
    assert!(restarted.error.is_none(), "privileged restart failed: {:?}", restarted.error);
    let restarted: SwitchModeResponse = serde_json::from_value(restarted.result.unwrap()).unwrap();
    assert!(restarted.switched, "restart must cycle a live runtime");
    assert_eq!(restarted.session_id, sid, "restart keeps the session");
    assert_eq!(restarted.native_session_id, key, "restart keeps the native conversation");
    {
        let log = log.lock().unwrap();
        assert_eq!(log.kills, kills_before + 1, "old runtime torn down");
        assert_eq!(log.resumes.len(), resumes_before + 1, "same conversation resumed");
        assert_eq!(log.resumes.last().map(String::as_str), Some(key));
        assert_eq!(log.opens, 0, "restart never opens a fresh conversation");
    }

    // Recovery snapshot is operator authority too.
    let snapshot = invoke_method(
        &state,
        Some(keeper.clone()),
        "recoverySnapshot",
        json!({ "sessionId": sid.0 }),
    )
    .await;
    assert_ne!(snapshot.error.map(|e| e.code), Some(codes::UNAUTHORIZED));

    // Exclusions: the privileged agent never deletes or removes an agent.
    for method in ["admin.remove", "admin.delete"] {
        let refused = invoke_method(
            &state,
            Some(keeper.clone()),
            method,
            json!({ "name": "t1296-target", "kill": false }),
        )
        .await;
        let error = refused.error.expect("agent remove/delete must be refused");
        assert_eq!(error.code, codes::UNAUTHORIZED, "{method}: {error:?}");
        assert!(error.message.contains("reserved to the human operator"), "{method}: {error:?}");
    }
    assert!(
        Sessions::new(&store).find_by_session_id(&sid).await.unwrap().is_some(),
        "the refused delete left the target in place"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returning_agent_recreates_missing_runtime_row_headed_and_headless() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let (log_f, fail_f, busy_f) = (log.clone(), fail_resume.clone(), busy_turn.clone());
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |_| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );
    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Headless agent comes back via resume when its agent_runtimes row was purged.
    let headless_sid = register_split_agy_runtime(
        &state,
        "s_recovery_headless",
        "a_recovery_headless",
        "recovery-headless",
        "/tmp",
        "acp",
        "headless",
        "acp",
        Some("22250001-1111-2222-3333-444444444444"),
    )
    .await;
    store
        .identity_conn()
        .execute(
            "DELETE FROM agent_runtimes WHERE runtime_id = ?1",
            libsql::params![headless_sid.0.as_str()],
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&headless_sid, Presence::Offline)
        .await
        .unwrap();
    assert!(AgentRuntimes::new(&store)
        .find_by_runtime_id(&headless_sid.0)
        .await
        .unwrap()
        .is_none());

    let resumed = invoke_method(
        &state,
        Some(operator()),
        "revive",
        json!({ "sessionId": headless_sid.0 }),
    )
    .await;
    assert!(
        resumed.error.is_none(),
        "headless resume must recreate missing runtime row: {:?}",
        resumed.error
    );
    let restored_headless = AgentRuntimes::new(&store)
        .find_by_runtime_id(&headless_sid.0)
        .await
        .unwrap()
        .expect("headless resume must recreate missing agent_runtimes row from sessions");
    assert!(restored_headless.active);
    assert_eq!(restored_headless.agent_id, "a_recovery_headless");
    assert_eq!(restored_headless.harness, "agy");
    assert_eq!(restored_headless.transport.as_deref(), Some("acp"));
    assert_eq!(restored_headless.presence.as_deref(), Some("online"));

    // 2. Headed agent comes back (and activity/resume on already-live agent) recreates missing row.
    let headed_sid = register_split_agy_runtime(
        &state,
        "s_recovery_headed",
        "a_recovery_headed",
        "recovery-headed",
        "/tmp",
        "pty",
        "headed",
        "mux",
        Some("22250002-1111-2222-3333-444444444444"),
    )
    .await;
    store
        .identity_conn()
        .execute(
            "DELETE FROM agent_runtimes WHERE runtime_id = ?1",
            libsql::params![headed_sid.0.as_str()],
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&headed_sid, Presence::Offline)
        .await
        .unwrap();

    // Activity on a returning headed agent (exact `command_worker.rs` -> `presence.rs:1007` path) recreates row.
    state
        .restore_online_on_activity(&headed_sid)
        .await
        .expect("headed activity recovery must succeed");
    let restored_headed = AgentRuntimes::new(&store)
        .find_by_runtime_id(&headed_sid.0)
        .await
        .unwrap()
        .expect("headed activity recovery must recreate missing agent_runtimes row from sessions");
    assert!(restored_headed.active);
    assert_eq!(restored_headed.agent_id, "a_recovery_headed");
    assert_eq!(restored_headed.harness, "agy");
    assert_eq!(restored_headed.transport.as_deref(), Some("pty"));
    assert_eq!(restored_headed.presence.as_deref(), Some("online"));

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_fails_and_failed_switch_leaves_running_program_alone_when_runtime_recovery_fails()
{
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let args_log = root.path().join("fake-agy-args.log");
    let fake_agy = write_fake_agy_script(root.path(), &args_log);
    let _env = EnvGuard::set(&nexus_home, &fake_agy).await;

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let log = Arc::new(Mutex::new(AcpSwitchLog::default()));
    let fail_resume = Arc::new(AtomicBool::new(false));
    let busy_turn = Arc::new(AtomicBool::new(false));
    let (log_f, fail_f, busy_f) = (log.clone(), fail_resume.clone(), busy_turn.clone());
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(move |_| {
            Arc::new(RecordingAgyAcpAdapter::new(
                log_f.clone(),
                fail_f.clone(),
                busy_f.clone(),
            ))
        }),
        AntigravityAdapter::model_reporting_profile(),
    );
    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let key = "22250003-1111-2222-3333-444444444444";
    let sid = register_split_agy_runtime(
        &state,
        "s_recovery_live",
        "a_recovery_live",
        "recovery-live",
        "/tmp",
        "acp",
        "headless",
        "acp",
        Some(key),
    )
    .await;
    // Bring the headless ACP agent live first.
    let live = invoke_method(
        &state,
        Some(operator()),
        "revive",
        json!({ "sessionId": sid.0 }),
    )
    .await;
    assert!(live.error.is_none(), "initial resume failed: {:?}", live.error);
    assert_eq!(
        state.agent.is_harness_alive(&sid),
        Some(true),
        "agent must be live before fault injection"
    );

    // Simulate purged runtime row whose recreation fails (retired_model_runtime_ids blocks reuse).
    store
        .identity_conn()
        .execute_batch(&format!(
            "DELETE FROM agent_runtimes WHERE runtime_id = '{}';
             INSERT INTO retired_model_runtime_ids(runtime_id) VALUES('{}');",
            sid.0, sid.0
        ))
        .await
        .unwrap();

    // 1. `resume` on the running agent MUST report failure instead of silently returning "resumed".
    let resumed = invoke_method(
        &state,
        Some(operator()),
        "revive",
        json!({ "sessionId": sid.0 }),
    )
    .await;
    assert!(
        resumed.error.is_some(),
        "resume must return an error when restoring the missing agent_runtimes row fails (got Ok: {:?})",
        resumed.result
    );

    // 2. `switchMode` to headed MUST fail BEFORE stopping the running headless program.
    let kills_before = log.lock().unwrap().kills;
    let switched = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": sid.0, "headless": false }),
    )
    .await;
    assert!(
        switched.error.is_some(),
        "switchMode must fail when runtime row cannot be restored/converted"
    );
    assert_eq!(
        log.lock().unwrap().kills,
        kills_before,
        "failed switchMode must NOT stop the running program"
    );
    assert_eq!(
        state.agent.is_harness_alive(&sid),
        Some(true),
        "running program must remain live after failed switchMode"
    );

    state.teardown_owned_transports_for_shutdown().await;
}
