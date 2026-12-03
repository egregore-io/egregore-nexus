use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

struct HeadedLaunchEnvGuard {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    previous: [(&'static str, Option<std::ffi::OsString>); 2],
}

impl HeadedLaunchEnvGuard {
    async fn set(dir: &std::path::Path, fake_exe: &std::path::Path) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK.get_or_init(|| tokio::sync::Mutex::new(())).lock().await;
        let previous = ["NEXUS_HOME", "NEXUS_AGY_BIN"].map(|key| (key, std::env::var_os(key)));
        std::env::set_var("NEXUS_HOME", dir);
        std::env::set_var("NEXUS_AGY_BIN", fake_exe);
        Self {
            _lock: lock,
            previous,
        }
    }
}

impl Drop for HeadedLaunchEnvGuard {
    fn drop(&mut self) {
        for (key, value) in &self.previous {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::{
    agent_memory_settings_path, read_agent_memory_settings, AgentMemorySettings, Config,
    MemoryProfileOverride,
};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, Locality, SessionId,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{Agents, NewAgent, NewSession, Sessions};
use nexus_store::Store;

async fn test_state(nexus_home: &std::path::Path) -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn local_operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
    }
}

fn non_operator_agent() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("agent".into()),
        project: "default".into(),
        session_id: Some("s_agent".into()),
        runtime_id: Some("s_agent".into()),
        agent_id: Some("a_agent".into()),
        client_key: Some("nexus_ck_agent".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
    }
}

fn ipc_query(
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: serde_json::Value,
) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "test-token".into(),
        request_id: "req-1".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

#[tokio::test]
async fn ipc_requires_local_operator_and_returns_invalid_params_on_bad_payload() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path()).await;

    // Non-operator / missing caller rejected
    for caller in [None, Some(non_operator_agent())] {
        let get_resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            ipc_query(caller.clone(), "local.settings.agentMemory.get", serde_json::json!({})),
        )
        .await;
        assert_eq!(
            get_resp.error.as_ref().map(|e| e.code),
            Some(codes::UNAUTHORIZED)
        );

        let set_resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            ipc_query(
                caller,
                "local.settings.agentMemory.set",
                serde_json::json!({ "global": { "memoryHigh": "2G", "memoryMax": "3G" } }),
            ),
        )
        .await;
        assert_eq!(
            set_resp.error.as_ref().map(|e| e.code),
            Some(codes::UNAUTHORIZED)
        );
    }

    // Invalid memoryHigh > memoryMax returns -32602 INVALID_PARAMS
    let bad_order = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.set",
            serde_json::json!({
                "global": { "memoryHigh": "4G", "memoryMax": "3G" },
                "harnesses": {},
                "agents": {}
            }),
        ),
    )
    .await;
    assert_eq!(
        bad_order.error.as_ref().map(|e| e.code),
        Some(codes::INVALID_PARAMS)
    );

    // Reserved env key returns -32602 INVALID_PARAMS
    let bad_env = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.set",
            serde_json::json!({
                "global": { "memoryHigh": "2G", "memoryMax": "3G" },
                "harnesses": {
                    "agy": { "env": { "NEXUS_TIER": "admin" } }
                },
                "agents": {}
            }),
        ),
    )
    .await;
    assert_eq!(
        bad_env.error.as_ref().map(|e| e.code),
        Some(codes::INVALID_PARAMS)
    );
    assert!(!agent_memory_settings_path(dir.path()).exists());
}

#[tokio::test]
async fn ipc_persists_atomically_updates_shared_supervisor_and_never_kills_running_agents() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path()).await;

    // Seed a running agent & session to confirm settings update does not touch live agents.
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_running".into(),
            name: Some("running".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            project: "default".into(),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_running".into()),
            name: Some("running".into()),
            agent: Some("agy".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("nexus_ck_running".into()),
            cwd: Some(dir.path().to_string_lossy().into_owned()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_running".into()), "a_running")
        .await
        .unwrap();

    // GET defaults first, then round-trip modified payload back to SET
    let get_resp = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.get",
            serde_json::json!({}),
        ),
    )
    .await;
    assert!(get_resp.error.is_none());
    let mut payload = get_resp.result.unwrap();
    assert_eq!(payload["defaults"]["memoryHigh"], "2G");
    assert_eq!(payload["harnesses"]["agy"]["env"]["GOMEMLIMIT"], "1500MiB");
    assert_eq!(payload["harnesses"]["agy"]["env"]["GOGC"], "50");
    assert_eq!(payload["applyPolicy"], "next_natural_restart");

    payload["global"]["memoryHigh"] = serde_json::json!("4G");
    payload["global"]["memoryMax"] = serde_json::json!("6G");
    payload["agents"]["a_running"] = serde_json::json!({
        "memoryHigh": "5G",
        "memoryMax": "8G",
        "env": { "GOMEMLIMIT": "3000MiB" }
    });

    let set_resp = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(Some(local_operator()), "local.settings.agentMemory.set", payload),
    )
    .await;
    assert!(set_resp.error.is_none(), "unexpected error: {:?}", set_resp.error);
    let saved = set_resp.result.unwrap();
    assert_eq!(saved["global"]["memoryHigh"], "4G");
    assert_eq!(saved["agents"]["a_running"]["env"]["GOMEMLIMIT"], "3000MiB");

    // Persisted atomically to <nexus_home>/agent-memory.json
    let disk = read_agent_memory_settings(dir.path()).unwrap().unwrap();
    assert_eq!(disk.global.memory_high.as_deref(), Some("4G"));

    // Shared with PtySupervisor RwLock
    let sup = state.pty_supervisor().expect("PtySupervisor mounted");
    let sup_resolved = sup.resolved_agent_memory("agy", Some("a_running"));
    assert_eq!(sup_resolved.memory_high.as_deref(), Some("5G"));
    assert_eq!(sup_resolved.memory_max.as_deref(), Some("8G"));
    assert_eq!(
        sup_resolved.env.get("GOMEMLIMIT").map(String::as_str),
        Some("3000MiB")
    );
    assert_eq!(sup_resolved.env.get("GOGC").map(String::as_str), Some("50"));

    // Existing running session remains completely untouched
    let session = Sessions::new(&state.store)
        .find_by_session_id(&SessionId("s_running".into()))
        .await
        .unwrap()
        .expect("running session still present");
    assert_eq!(session.session_id.0, "s_running");
}

#[tokio::test]
async fn launch_ctx_and_codex_opts_inject_agy_defaults_and_agent_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let state = test_state(dir.path()).await;

    // Headless ACP launch ctx for agy gets default GOMEMLIMIT=1500MiB and GOGC=50
    let (_resolved_cwd, agy_env) = state.agent_launch_ctx(
        "a_agy_default",
        Some("agy-agent"),
        "default",
        HarnessId::new("agy").unwrap(),
        "nexus_ck_1",
        Some(cwd.to_string_lossy().into_owned()),
    );
    assert!(agy_env.contains(&("GOMEMLIMIT".to_string(), "1500MiB".to_string())));
    assert!(agy_env.contains(&("GOGC".to_string(), "50".to_string())));

    // Update settings with per-agent override and codex memory limits
    let mut next = AgentMemorySettings::default();
    next.agents.insert(
        "a_agy_custom".to_string(),
        MemoryProfileOverride {
            memory_high: Some("4G".to_string()),
            memory_max: Some("6G".to_string()),
            env: BTreeMap::from([("GOMEMLIMIT".to_string(), "3000MiB".to_string())]),
        },
    );
    next.harnesses.insert(
        "codex".to_string(),
        MemoryProfileOverride {
            memory_high: Some("3G".to_string()),
            memory_max: Some("5G".to_string()),
            env: BTreeMap::from([("NODE_OPTIONS".to_string(), "--max-old-space-size=2048".to_string())]),
        },
    );
    state.update_agent_memory_settings(next).unwrap();

    // Headless ACP launch ctx picks up per-agent override + inherited agy GOGC
    let (_resolved_cwd, custom_env) = state.agent_launch_ctx(
        "a_agy_custom",
        Some("custom"),
        "default",
        HarnessId::new("agy").unwrap(),
        "nexus_ck_2",
        Some(cwd.to_string_lossy().into_owned()),
    );
    assert!(custom_env.contains(&("GOMEMLIMIT".to_string(), "3000MiB".to_string())));
    assert!(custom_env.contains(&("GOGC".to_string(), "50".to_string())));

    // Headed agy launch preparation injects default + per-agent env and systemd memory limits
    let sup = state.pty_supervisor().expect("PtySupervisor mounted");
    let fake_exe = std::env::current_exe().unwrap();
    {
        let _env_guard = HeadedLaunchEnvGuard::set(dir.path(), &fake_exe).await;
        let (headed_default_env, headed_default_high, headed_default_max) = sup
            .prepare_headed_launch_for_test(
                &SessionId("s_agy_default".into()),
                &HarnessId::new("agy").unwrap(),
                "a_agy_default",
                Some("agy-default"),
                "default",
                "nexus_ck_agy_default",
                fake_exe.to_str().unwrap(),
                cwd.to_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(headed_default_high.as_deref(), Some("2G"));
        assert_eq!(headed_default_max.as_deref(), Some("3G"));
        assert!(headed_default_env.contains(&("GOMEMLIMIT".to_string(), "1500MiB".to_string())));
        assert!(headed_default_env.contains(&("GOGC".to_string(), "50".to_string())));

        let (headed_custom_env, headed_custom_high, headed_custom_max) = sup
            .prepare_headed_launch_for_test(
                &SessionId("s_agy_custom".into()),
                &HarnessId::new("agy").unwrap(),
                "a_agy_custom",
                Some("agy-custom"),
                "default",
                "nexus_ck_agy_custom",
                fake_exe.to_str().unwrap(),
                cwd.to_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(headed_custom_high.as_deref(), Some("4G"));
        assert_eq!(headed_custom_max.as_deref(), Some("6G"));
        assert!(headed_custom_env.contains(&("GOMEMLIMIT".to_string(), "3000MiB".to_string())));
        assert!(headed_custom_env.contains(&("GOGC".to_string(), "50".to_string())));
    }

    // Headed Codex opts receive harness env + MemoryHigh/MemoryMax from shared RwLock
    let (codex_env, mem_high, mem_max) = sup
        .prepare_codex_opts_for_test(
            &SessionId("s_codex".into()),
            "a_codex",
            Some("codex-agent"),
            "default",
            "nexus_ck_codex",
            fake_exe.to_str().unwrap(),
            fake_exe.to_str().unwrap(),
            cwd.to_str().unwrap(),
            dir.path().to_str().unwrap(),
        )
        .unwrap();
    assert_eq!(mem_high.as_deref(), Some("3G"));
    assert_eq!(mem_max.as_deref(), Some("5G"));
    assert!(codex_env.contains(&(
        "NODE_OPTIONS".to_string(),
        "--max-old-space-size=2048".to_string()
    )));
    assert!(codex_env.contains(&("NEXUS_AGENT_ID".to_string(), "a_codex".to_string())));
}
