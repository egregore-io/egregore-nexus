//! T-1181: Headless (ACP) launches and resumes across agy, Claude, Codex, and OpenCode must carry
//! the same Nexus identity environment as headed launches — including `NEXUS_SESSION_ID` — so
//! downstream identity-verifying tools (`bq` / T-997 `_verified_identity`, `nexus` CLI) succeed
//! without `T997-identity-mismatch`, while scrubbing any stale inherited parent identity.

#![recursion_limit = "256"]

#![cfg(unix)]

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_agent::adapter::opencode::OpenCodeAdapter;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, LaunchCtx, MockAdapter, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::*;
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::CodexAdapter;
use nexus_store::repos::{IdentitySessions, NewIdentitySession, Sessions};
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
    async fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await;
        let mut previous = Vec::with_capacity(vars.len());
        for (key, value) in vars {
            previous.push((*key, std::env::var_os(key)));
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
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
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

#[derive(Clone, Debug)]
struct CapturedLaunch {
    harness: String,
    op: &'static str,
    env: BTreeMap<String, String>,
}

struct CapturingAcpAdapter {
    harness: String,
    ctx_env: Vec<(String, String)>,
    captures: Arc<Mutex<Vec<CapturedLaunch>>>,
    inner: MockAdapter,
    native_root: Mutex<Option<String>>,
}

impl CapturingAcpAdapter {
    fn env_map(&self) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        for (k, v) in &self.ctx_env {
            map.insert(k.clone(), v.clone());
        }
        map
    }
}

#[async_trait]
impl Adapter for CapturingAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        let open_root = match self.harness.as_str() {
            "agy" => "11810000-0000-4000-8000-0000000000a1",
            "claude" => "11810000-0000-4000-8000-0000000000c2",
            "codex" => "11810000-0000-4000-8000-0000000000d3",
            _ => "11810000-0000-4000-8000-0000000000e4",
        };
        *self.native_root.lock().unwrap() = Some(open_root.to_string());
        self.captures.lock().unwrap().push(CapturedLaunch {
            harness: self.harness.clone(),
            op: "open",
            env: self.env_map(),
        });
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.captures.lock().unwrap().push(CapturedLaunch {
            harness: self.harness.clone(),
            op: "resume",
            env: self.env_map(),
        });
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
        self.inner.kill().await;
    }

    async fn acp_session_id(&self) -> Option<String> {
        self.native_root.lock().unwrap().clone()
    }

    fn observe_turn(&self) -> TurnObservation {
        TurnObservation {
            state: TurnState::VerifiedIdle,
            steer_capability: SteerCapability::None,
            ..Default::default()
        }
    }
}

fn assert_bq_identity_env_parity(
    env: &BTreeMap<String, String>,
    expected_session_id: &str,
    expected_agent_id: &str,
    expected_name: &str,
    expected_project: &str,
    expected_harness: &str,
    expected_nexus_home: &str,
    expected_client_key: Option<&str>,
    context: &str,
) {
    assert_eq!(
        env.get("NEXUS_SESSION_ID").map(String::as_str),
        Some(expected_session_id),
        "{context}: headless ACP env must carry exact NEXUS_SESSION_ID for bq/T-997 verification (got {:?})",
        env.get("NEXUS_SESSION_ID")
    );
    assert_ne!(
        expected_session_id, "local-operator",
        "{context}: session id must never be local-operator"
    );
    assert_eq!(
        env.get("NEXUS_AGENT_ID").map(String::as_str),
        Some(expected_agent_id),
        "{context}: NEXUS_AGENT_ID mismatch"
    );
    assert_eq!(
        env.get("NEXUS_NAME").map(String::as_str),
        Some(expected_name),
        "{context}: NEXUS_NAME mismatch"
    );
    assert_eq!(
        env.get("NEXUS_PROJECT").map(String::as_str),
        Some(expected_project),
        "{context}: NEXUS_PROJECT mismatch"
    );
    assert_eq!(
        env.get("NEXUS_AGENT").map(String::as_str),
        Some(expected_harness),
        "{context}: NEXUS_AGENT mismatch"
    );
    assert_eq!(
        env.get("NEXUS_HOME").map(String::as_str),
        Some(expected_nexus_home),
        "{context}: NEXUS_HOME mismatch"
    );
    assert_eq!(
        env.get("NEXUS_TIER").map(String::as_str),
        Some(""),
        "{context}: NEXUS_TIER must stay blank (B21)"
    );
    let ck = env
        .get("NEXUS_CLIENT_KEY")
        .map(String::as_str)
        .unwrap_or("");
    assert!(!ck.is_empty(), "{context}: NEXUS_CLIENT_KEY must be set");
    if let Some(expected_ck) = expected_client_key {
        assert_eq!(ck, expected_ck, "{context}: NEXUS_CLIENT_KEY mismatch");
    }
    assert!(
        env.get("NEXUS_CLI")
            .is_some_and(|cli| !cli.trim().is_empty()),
        "{context}: NEXUS_CLI must be set"
    );
}

#[tokio::test]
async fn headless_acp_launch_and_resume_carry_full_nexus_identity_env_for_all_harnesses() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let nexus_home_str = nexus_home.to_string_lossy().into_owned();
    let _env = EnvGuard::set(&[
        ("NEXUS_HOME", Some(nexus_home_str.as_str())),
        ("NEXUS_NO_AUTOSTART", Some("1")),
    ])
    .await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let captures = Arc::new(Mutex::new(Vec::<CapturedLaunch>::new()));
    let mut registry = AdapterRegistry::new();
    for (harness, profile) in [
        ("agy", AntigravityAdapter::model_reporting_profile()),
        ("claude", ClaudeAdapter::model_reporting_profile()),
        ("codex", CodexAdapter::model_reporting_profile()),
        ("opencode", OpenCodeAdapter::model_reporting_profile()),
    ] {
        let caps = captures.clone();
        let h = harness.to_string();
        registry.register_observed(
            &hid(harness),
            Arc::new(move |ctx: LaunchCtx| {
                Arc::new(CapturingAcpAdapter {
                    harness: h.clone(),
                    ctx_env: ctx.env,
                    captures: caps.clone(),
                    inner: MockAdapter::new(),
                    native_root: Mutex::new(None),
                })
            }),
            profile,
        );
    }

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home_str.clone());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Part A: Fresh headless ACP launches for all 4 harnesses (launch_orchestration.rs).
    for harness in ["agy", "claude", "codex", "opencode"] {
        let name = format!("t1181-launch-{harness}");
        let spawned = state
            .launch_agent(
                SpawnRequest {
                    kind: hid(harness),
                    name: Some(name.clone()),
                    identity_policy: None,
                    cwd: Some(root.path().to_string_lossy().into_owned()),
                    project: Some("default".into()),
                    role: None,
                    initial_prompt: None,
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                    return_when_starting: false,
                },
                "default",
                Some(&operator()),
            )
            .await
            .unwrap_or_else(|e| panic!("fresh headless launch failed for {harness}: {e:?}"));

        let row = Sessions::new(&store)
            .find_by_session_id(&spawned.session_id)
            .await
            .unwrap()
            .expect("spawned session row must exist");
        let agent_id = row.agent_id.as_deref().expect("agent_id must be stamped");

        let cap = captures
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|c| c.harness == harness && c.op == "open")
            .cloned()
            .unwrap_or_else(|| panic!("missing captured open launch for {harness}"));

        assert_bq_identity_env_parity(
            &cap.env,
            &spawned.session_id.0,
            agent_id,
            &name,
            "default",
            harness,
            &nexus_home_str,
            None,
            &format!("fresh headless launch ({harness})"),
        );
        assert_eq!(
            cap.env.get("NEXUS_NO_AUTOSTART").map(String::as_str),
            Some("1"),
            "fresh headless launch ({harness}) must preserve NEXUS_NO_AUTOSTART like headed"
        );
    }

    // Part B: Headed -> headless ACP switch/resume for all 4 harnesses (revive_headed.rs).
    for (idx, (harness, headed_transport, headed_backend)) in [
        ("agy", "pty", "mux"),
        ("claude", "pty", "mux"),
        ("codex", "codex-appserver", "codex-appserver"),
        ("opencode", "opencode-plugin", "mux"),
    ]
    .into_iter()
    .enumerate()
    {
        let sid = SessionId(format!("s_t1181_resume_{harness}"));
        let aid = format!("a_t1181_resume_{harness}");
        let name = format!("t1181-resume-{harness}");
        let ck = format!("ck_t1181_resume_{harness}");
        let native_key = format!("11811181-1111-2222-3333-00000000000{}", idx + 1);

        state
            .register_and_wake(
                &sid,
                &aid,
                Some(&name),
                "default",
                hid(harness),
                None,
                &ck,
                Some(root.path().to_string_lossy().into_owned()),
                headed_transport,
                None,
            )
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: sid.0.clone(),
                agent_id: aid.clone(),
                harness: harness.into(),
                mode: "headed".into(),
                backend: Some(headed_backend.into()),
                project: "default".into(),
                cwd: Some(root.path().to_string_lossy().into_owned()),
                native_resume_key: Some(native_key.clone()),
                client_key: Some(ck.clone()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_harness_session_id(&sid, &native_key)
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&sid, Presence::Offline)
            .await
            .unwrap();

        let switched = invoke_switch(
            &state,
            Some(operator()),
            json!({ "sessionId": sid.0, "headless": true }),
        )
        .await;
        assert!(
            switched.error.is_none(),
            "headless switch/resume failed for {harness}: {:?}",
            switched.error
        );

        let cap = captures
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|c| c.harness == harness && c.op == "resume")
            .cloned()
            .unwrap_or_else(|| panic!("missing captured resume for {harness}"));

        assert_bq_identity_env_parity(
            &cap.env,
            &sid.0,
            &aid,
            &name,
            "default",
            harness,
            &nexus_home_str,
            Some(&ck),
            &format!("headed->headless resume ({harness})"),
        );
    }

    state.teardown_owned_transports_for_shutdown().await;
}

fn write_fake_acp_env_dump_script(dir: &Path, dump_path: &Path) -> PathBuf {
    let script = dir.join("fake-agy-acp-env.py");
    let body = format!(
        r#"#!/usr/bin/env python3
import json, os, sys

dump = {{k: v for k, v in os.environ.items() if k.startswith("NEXUS_")}}
with open({dump:?}, "w") as f:
    json.dump(dump, f)

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    method = msg.get("method")
    if mid is None:
        continue
    if method == "initialize":
        resp = {{"jsonrpc": "2.0", "id": mid, "result": {{"protocolVersion": 1, "agentCapabilities": {{"loadSession": True}}, "agentInfo": {{"name": "fake-agy", "version": "1.6.0"}}}}}}
    elif method in ("session/new", "session/load", "session/resume"):
        resp = {{"jsonrpc": "2.0", "id": mid, "result": {{"sessionId": "acp-conv-1181"}}}}
    else:
        resp = {{"jsonrpc": "2.0", "id": mid, "result": {{}}}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
        dump = dump_path.to_string_lossy()
    );
    std::fs::write(&script, body).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script
}

/// Real AcpEngine child-process end-to-end check: even when the daemon process itself has a
/// poisoned inherited `NEXUS_SESSION_ID` in its environment, the spawned headless `agy` child
/// receives its own canonical `NEXUS_SESSION_ID` (and matching `NEXUS_AGENT_ID`, `NEXUS_NAME`,
/// `NEXUS_CLIENT_KEY`, `NEXUS_TIER=""`).
#[tokio::test]
async fn real_acp_child_process_receives_canonical_nexus_session_id_not_inherited() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let nexus_home_str = nexus_home.to_string_lossy().into_owned();
    let dump_path = root.path().join("child-env.json");
    let fake_acp = write_fake_acp_env_dump_script(root.path(), &dump_path);
    let fake_acp_str = fake_acp.to_string_lossy().into_owned();

    let _env = EnvGuard::set(&[
        ("NEXUS_HOME", Some(nexus_home_str.as_str())),
        ("NEXUS_ANTIGRAVITY_ACP_CMD", Some(fake_acp_str.as_str())),
        ("NEXUS_SESSION_ID", Some("s_poisoned_parent_must_not_leak")),
        ("NEXUS_NAME", Some("poisoned-parent")),
        ("NEXUS_TIER", Some("admin")),
    ])
    .await;

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &hid("agy"),
        Arc::new(|ctx: LaunchCtx| Arc::new(AntigravityAdapter::new(ctx))),
        AntigravityAdapter::model_reporting_profile(),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry)
        .with_nexus_home(nexus_home_str.clone());
    state.skip_revive_readiness_for_test();
    state.wait_for_runtime_identity_ready().await.unwrap();

    let spawned = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("nimbus-headless".into()),
                identity_policy: None,
                cwd: Some(root.path().to_string_lossy().into_owned()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            },
            "default",
            Some(&operator()),
        )
        .await
        .expect("real ACP child spawn must succeed");

    let row = Sessions::new(&store)
        .find_by_session_id(&spawned.session_id)
        .await
        .unwrap()
        .expect("spawned session row must exist");
    let agent_id = row.agent_id.as_deref().expect("agent_id must be stamped");

    let child_env: BTreeMap<String, String> =
        serde_json::from_str(&std::fs::read_to_string(&dump_path).unwrap()).unwrap();

    assert_bq_identity_env_parity(
        &child_env,
        &spawned.session_id.0,
        agent_id,
        "nimbus-headless",
        "default",
        "agy",
        &nexus_home_str,
        None,
        "real agy ACP child process",
    );

    state.teardown_owned_transports_for_shutdown().await;
}
