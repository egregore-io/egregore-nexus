//! T-663: Bidirectional headed <-> headless mode switching preserving canonical identity and
//! native conversation (`agy` first, fail-closed for unqualified harnesses).

#![recursion_limit = "256"]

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
    Sessions, Threads,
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
    previous: [(&'static str, Option<std::ffi::OsString>); 2],
}

impl EnvGuard {
    async fn set(nexus_home: &Path, fake_agy: &Path) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await;
        let previous = ["NEXUS_HOME", "NEXUS_AGY_BIN"].map(|key| (key, std::env::var_os(key)));
        std::env::set_var("NEXUS_HOME", nexus_home);
        std::env::set_var("NEXUS_AGY_BIN", fake_agy);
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

fn write_fake_agy_script(dir: &Path, args_log: &Path) -> PathBuf {
    let script = dir.join("fake-agy.sh");
    let body = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nwhile true; do sleep 60; done\n",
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
    extra_workspace_dirs: Vec<Vec<String>>,
    cwds: Vec<Option<String>>,
}

struct RecordingAgyAcpAdapter {
    inner: MockAdapter,
    log: Arc<Mutex<AcpSwitchLog>>,
    native_root: Mutex<Option<String>>,
    fail_resume: Arc<AtomicBool>,
    busy_turn: Arc<AtomicBool>,
}

impl RecordingAgyAcpAdapter {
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
        self.busy_turn.load(Ordering::SeqCst)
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
async fn t663_agy_bidirectional_switch_preserves_identity_conversation_workspace_and_cursors() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    let workspace = root.path().join("user-repo");
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();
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
    let transcript_path = root.path().join("transcript_full.jsonl");
    std::fs::write(&transcript_path, "{\"turn\":1}\n").unwrap();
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
async fn t663_auth_payload_and_fail_closed_negative_controls() {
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

    // 3. Non-agy harness fails closed.
    let claude_sid = SessionId("s_claude_nope".into());
    state
        .register_and_wake(
            &claude_sid,
            "a_claude_nope",
            Some("claire"),
            "Nexus",
            hid("claude"),
            None,
            "ck_claude_nope",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    let claude_err = invoke_switch(
        &state,
        Some(operator()),
        json!({ "sessionId": claude_sid.0, "headless": true }),
    )
    .await
    .error
    .unwrap();
    assert_eq!(claude_err.code, codes::INVALID_PARAMS);
    assert!(claude_err.message.contains("only for agy"));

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
fn t663_cli_switch_requires_exactly_one_mode_flag() {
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
