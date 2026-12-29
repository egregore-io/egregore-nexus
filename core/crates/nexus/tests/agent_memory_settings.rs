use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

struct HeadedLaunchEnvGuard {
    _lock: tokio::sync::MutexGuard<'static, ()>,
    previous: [(&'static str, Option<std::ffi::OsString>); 2],
}

impl HeadedLaunchEnvGuard {
    async fn set(dir: &std::path::Path, fake_exe: &std::path::Path) -> Self {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        let lock = LOCK
            .get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await;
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
    agent_memory_settings_path, parse_go_mem_limit_bytes, read_agent_memory_settings,
    AgentMemoryMode, AgentMemorySettings, Config, MemoryProfileOverride,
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
        device_authority: None,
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
        device_authority: None,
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
            ipc_query(
                caller.clone(),
                "local.settings.agentMemory.get",
                serde_json::json!({}),
            ),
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
            project: "default".into(),
            name: Some("running".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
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
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.set",
            payload,
        ),
    )
    .await;
    assert!(
        set_resp.error.is_none(),
        "unexpected error: {:?}",
        set_resp.error
    );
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
        Some("3145728000B")
    );
    assert_eq!(
        parse_go_mem_limit_bytes(sup_resolved.env.get("GOMEMLIMIT").unwrap()).unwrap(),
        3_145_728_000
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

    // Headless ACP launch ctx for agy gets normalized GOMEMLIMIT=1572864000B (1500MiB) and GOGC=50
    let (_resolved_cwd, agy_env) = state.agent_launch_ctx(
        &SessionId("s_agy_default".into()),
        "a_agy_default",
        Some("agy-agent"),
        "default",
        HarnessId::new("agy").unwrap(),
        "nexus_ck_1",
        Some(cwd.to_string_lossy().into_owned()),
    );
    assert!(agy_env.contains(&("NEXUS_SESSION_ID".to_string(), "s_agy_default".to_string())));
    assert!(agy_env.contains(&("GOMEMLIMIT".to_string(), "1572864000B".to_string())));
    assert!(agy_env.contains(&("GOGC".to_string(), "50".to_string())));

    // Update settings with per-agent override (custom + none) and codex memory/task limits
    let mut next = AgentMemorySettings::default();
    next.global.tasks_max = Some(256);
    next.agents.insert(
        "a_agy_custom".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::Custom),
            memory_high: Some("4G".to_string()),
            memory_max: Some("6G".to_string()),
            tasks_max: Some(1024),
            agy_go_mem_limit: Some("3000MiB".to_string()),
            env: BTreeMap::new(),
        },
    );
    next.agents.insert(
        "a_agy_none".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::None),
            ..Default::default()
        },
    );
    next.harnesses.insert(
        "codex".to_string(),
        MemoryProfileOverride {
            memory_high: Some("3G".to_string()),
            memory_max: Some("5G".to_string()),
            tasks_max: Some(512),
            env: BTreeMap::from([(
                "NODE_OPTIONS".to_string(),
                "--max-old-space-size=2048".to_string(),
            )]),
            ..Default::default()
        },
    );
    state.update_agent_memory_settings(next).unwrap();

    // Headless ACP launch ctx picks up per-agent override + inherited agy GOGC; mode=none omits both
    let (_resolved_cwd, custom_env) = state.agent_launch_ctx(
        &SessionId("s_agy_custom".into()),
        "a_agy_custom",
        Some("custom"),
        "default",
        HarnessId::new("agy").unwrap(),
        "nexus_ck_2",
        Some(cwd.to_string_lossy().into_owned()),
    );
    assert!(custom_env.contains(&("GOMEMLIMIT".to_string(), "3145728000B".to_string())));
    let emitted_custom_limit = custom_env
        .iter()
        .find(|(k, _)| k == "GOMEMLIMIT")
        .map(|(_, v)| v.as_str())
        .unwrap();
    assert_eq!(
        parse_go_mem_limit_bytes(emitted_custom_limit).unwrap(),
        3_145_728_000
    );
    assert!(custom_env.contains(&("GOGC".to_string(), "50".to_string())));

    let (_resolved_cwd_none, none_env) = state.agent_launch_ctx(
        &SessionId("s_agy_none".into()),
        "a_agy_none",
        Some("none-agent"),
        "default",
        HarnessId::new("agy").unwrap(),
        "nexus_ck_none",
        Some(cwd.to_string_lossy().into_owned()),
    );
    assert!(!none_env
        .iter()
        .any(|(k, _)| k == "GOMEMLIMIT" || k == "GOGC"));

    // Headed agy launch preparation injects default + per-agent env, systemd memory/tasks limits,
    // and mode=none unset_env.
    let sup = state.pty_supervisor().expect("PtySupervisor mounted");
    let fake_exe = std::env::current_exe().unwrap();
    {
        let _env_guard = HeadedLaunchEnvGuard::set(dir.path(), &fake_exe).await;
        let (headed_default_env, headed_default_limits, headed_default_unset) = sup
            .prepare_headed_launch_with_limits_for_test(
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
        assert_eq!(headed_default_limits.memory_high.as_deref(), Some("2G"));
        assert_eq!(headed_default_limits.memory_max.as_deref(), Some("3G"));
        assert_eq!(headed_default_limits.tasks_max, Some(256));
        assert!(headed_default_unset.is_empty());
        assert!(headed_default_env.contains(&("GOMEMLIMIT".to_string(), "1572864000B".to_string())));
        assert!(headed_default_env.contains(&("GOGC".to_string(), "50".to_string())));

        let (headed_custom_env, headed_custom_limits, headed_custom_unset) = sup
            .prepare_headed_launch_with_limits_for_test(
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
        assert_eq!(headed_custom_limits.memory_high.as_deref(), Some("4G"));
        assert_eq!(headed_custom_limits.memory_max.as_deref(), Some("6G"));
        assert_eq!(headed_custom_limits.tasks_max, Some(1024));
        assert!(headed_custom_unset.is_empty());
        assert!(headed_custom_env.contains(&("GOMEMLIMIT".to_string(), "3145728000B".to_string())));
        let headed_emitted = headed_custom_env
            .iter()
            .find(|(k, _)| k == "GOMEMLIMIT")
            .map(|(_, v)| v.as_str())
            .unwrap();
        assert_eq!(
            parse_go_mem_limit_bytes(headed_emitted).unwrap(),
            3_145_728_000
        );
        assert!(headed_custom_env.contains(&("GOGC".to_string(), "50".to_string())));

        let (headed_none_env, headed_none_limits, headed_none_unset) = sup
            .prepare_headed_launch_with_limits_for_test(
                &SessionId("s_agy_none".into()),
                &HarnessId::new("agy").unwrap(),
                "a_agy_none",
                Some("agy-none"),
                "default",
                "nexus_ck_agy_none",
                fake_exe.to_str().unwrap(),
                cwd.to_str().unwrap(),
            )
            .await
            .unwrap();
        assert!(headed_none_limits.is_empty());
        assert_eq!(headed_none_unset, vec!["GOMEMLIMIT"]);
        assert!(!headed_none_env
            .iter()
            .any(|(k, _)| k == "GOMEMLIMIT" || k == "GOGC"));
    }

    // Headed Codex opts receive harness env + MemoryHigh/MemoryMax/TasksMax from shared RwLock
    let (codex_env, codex_limits, codex_viewer_limits) = sup
        .prepare_codex_opts_with_limits_for_test(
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
    assert_eq!(codex_limits.memory_high.as_deref(), Some("3G"));
    assert_eq!(codex_limits.memory_max.as_deref(), Some("5G"));
    assert_eq!(codex_limits.tasks_max, Some(512));
    assert_eq!(codex_viewer_limits, codex_limits);
    assert!(codex_env.contains(&(
        "NODE_OPTIONS".to_string(),
        "--max-old-space-size=2048".to_string()
    )));
    assert!(codex_env.contains(&("NEXUS_AGENT_ID".to_string(), "a_codex".to_string())));

    // An agent override applies to its viewer. The shared server always uses the harness policy.
    let mut next_with_agent_codex = AgentMemorySettings::default();
    next_with_agent_codex.harnesses.insert(
        "codex".to_string(),
        MemoryProfileOverride {
            memory_high: Some("3G".to_string()),
            memory_max: Some("5G".to_string()),
            tasks_max: Some(512),
            env: BTreeMap::from([(
                "NODE_OPTIONS".to_string(),
                "--max-old-space-size=2048".to_string(),
            )]),
            ..Default::default()
        },
    );
    next_with_agent_codex.agents.insert(
        "a_codex_small".to_string(),
        MemoryProfileOverride {
            mode: Some(AgentMemoryMode::Custom),
            memory_high: Some("256M".to_string()),
            memory_max: Some("512M".to_string()),
            tasks_max: Some(128),
            ..Default::default()
        },
    );
    state
        .update_agent_memory_settings(next_with_agent_codex)
        .unwrap();
    let (_, shared_limits, viewer_limits) = sup
        .prepare_codex_opts_with_limits_for_test(
            &SessionId("s_codex_small".into()),
            "a_codex_small",
            Some("codex-small"),
            "default",
            "nexus_ck_codex_small",
            fake_exe.to_str().unwrap(),
            fake_exe.to_str().unwrap(),
            cwd.to_str().unwrap(),
            dir.path().to_str().unwrap(),
        )
        .unwrap();
    assert_eq!(shared_limits.memory_high.as_deref(), Some("3G"));
    assert_eq!(shared_limits.memory_max.as_deref(), Some("5G"));
    assert_eq!(shared_limits.tasks_max, Some(512));
    assert_eq!(viewer_limits.memory_high.as_deref(), Some("256M"));
    assert_eq!(viewer_limits.memory_max.as_deref(), Some("512M"));
    assert_eq!(viewer_limits.tasks_max, Some(128));
}

#[tokio::test]
async fn per_agent_ipc_endpoints_manage_inherit_custom_none_with_harness_aware_effective_limits() {
    let dir = tempfile::tempdir().unwrap();
    let state = test_state(dir.path()).await;

    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_agy_agent".into(),
            project: "default".into(),
            name: Some("agy-agent".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_claude_agent".into(),
            project: "default".into(),
            name: Some("claude-agent".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    // Non-operator rejected on all three per-agent methods
    for (method, params) in [
        (
            "local.settings.agentMemory.getAgent",
            serde_json::json!({ "agentId": "a_agy_agent" }),
        ),
        (
            "local.settings.agentMemory.setAgent",
            serde_json::json!({ "agentId": "a_agy_agent", "mode": "none" }),
        ),
        (
            "local.settings.agentMemory.deleteAgent",
            serde_json::json!({ "agentId": "a_agy_agent" }),
        ),
    ] {
        let resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            ipc_query(Some(non_operator_agent()), method, params),
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::UNAUTHORIZED)
        );
    }

    // GET registered agy vs claude agent reflects harness-aware effective limits truthfully
    let agy_get = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.getAgent",
            serde_json::json!({ "agentId": "a_agy_agent" }),
        ),
    )
    .await
    .result
    .unwrap();
    assert_eq!(agy_get["harness"], "agy");
    assert_eq!(agy_get["override"], serde_json::Value::Null);
    assert_eq!(agy_get["effective"]["mode"], "inherit");
    assert_eq!(agy_get["effective"]["memoryHigh"], "2G");
    assert_eq!(agy_get["effective"]["memoryMax"], "3G");
    assert_eq!(agy_get["effective"]["agyGoMemLimit"], "1500MiB");
    assert_eq!(agy_get["effective"]["env"]["GOMEMLIMIT"], "1572864000B");
    assert_eq!(
        parse_go_mem_limit_bytes(agy_get["effective"]["env"]["GOMEMLIMIT"].as_str().unwrap())
            .unwrap(),
        1_572_864_000
    );
    assert_eq!(agy_get["effective"]["env"]["GOGC"], "50");
    assert_eq!(agy_get["appliesToNewLaunchesOnly"], true);

    let claude_get = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.getAgent",
            serde_json::json!({ "agentId": "a_claude_agent" }),
        ),
    )
    .await
    .result
    .unwrap();
    assert_eq!(claude_get["harness"], "claude");
    assert!(claude_get["effective"].get("agyGoMemLimit").is_none());

    // PUT custom per-agent override persists atomically
    let set_custom = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.setAgent",
            serde_json::json!({
                "agentId": "a_agy_agent",
                "mode": "custom",
                "memoryHigh": "4G",
                "memoryMax": "6G",
                "tasksMax": 512,
                "agyGoMemLimit": "3000MiB"
            }),
        ),
    )
    .await;
    assert!(
        set_custom.error.is_none(),
        "unexpected error: {:?}",
        set_custom.error
    );
    let custom_val = set_custom.result.unwrap();
    assert_eq!(custom_val["effective"]["mode"], "custom");
    assert_eq!(custom_val["effective"]["memoryHigh"], "4G");
    assert_eq!(custom_val["effective"]["memoryMax"], "6G");
    assert_eq!(custom_val["effective"]["tasksMax"], 512);
    assert_eq!(custom_val["effective"]["agyGoMemLimit"], "3000MiB");
    assert_eq!(custom_val["effective"]["env"]["GOMEMLIMIT"], "3145728000B");
    assert_eq!(
        parse_go_mem_limit_bytes(
            custom_val["effective"]["env"]["GOMEMLIMIT"]
                .as_str()
                .unwrap()
        )
        .unwrap(),
        3_145_728_000
    );

    // PUT mode="none" disables all limits and unsets GOMEMLIMIT
    let set_none = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.setAgent",
            serde_json::json!({
                "agentId": "a_agy_agent",
                "mode": "none"
            }),
        ),
    )
    .await;
    assert!(set_none.error.is_none());
    let none_val = set_none.result.unwrap();
    assert_eq!(none_val["effective"]["mode"], "none");
    assert!(none_val["effective"].get("memoryHigh").is_none());
    assert!(none_val["effective"].get("memoryMax").is_none());
    assert!(none_val["effective"].get("tasksMax").is_none());
    assert!(none_val["effective"].get("agyGoMemLimit").is_none());

    // Invalid payloads return -32602 INVALID_PARAMS
    for bad_params in [
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "none", "memoryMax": "4G" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "memoryHigh": "4G" }),
        serde_json::json!({ "agentId": "bad id", "mode": "none" }),
        // Go GOMEMLIMIT syntax rejections (systemd-only, fractional, zero, negative, lowercase, int64 overflow)
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "2G" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "2048MB" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "2GB" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "512M" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "100%" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "1.5GiB" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "0" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "-1GiB" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "2gib" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "9223372036854775808" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "9000000TiB" }),
        serde_json::json!({ "agentId": "a_agy_agent", "mode": "custom", "agyGoMemLimit": "18446744073709551615" }),
    ] {
        let resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            ipc_query(
                Some(local_operator()),
                "local.settings.agentMemory.setAgent",
                bad_params,
            ),
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::INVALID_PARAMS)
        );
    }

    // Valid Go GOMEMLIMIT forms (integer bytes, B, KiB, GiB, i64::MAX) accepted via IPC and
    // emitted as valid canonical `<bytes>B` env in both headless ACP and headed launch wiring.
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let sup = state.pty_supervisor().expect("PtySupervisor mounted");
    let fake_exe = std::env::current_exe().unwrap();
    for (input_limit, expected_bytes, expected_env) in [
        ("3GiB", 3_221_225_472_i64, "3221225472B"),
        ("512KiB", 524_288_i64, "524288B"),
        ("9223372036854775807", i64::MAX, "9223372036854775807B"),
    ] {
        let resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            ipc_query(
                Some(local_operator()),
                "local.settings.agentMemory.setAgent",
                serde_json::json!({
                    "agentId": "a_agy_agent",
                    "mode": "custom",
                    "agyGoMemLimit": input_limit
                }),
            ),
        )
        .await;
        assert!(
            resp.error.is_none(),
            "expected {input_limit:?} accepted: {:?}",
            resp.error
        );
        let body = resp.result.unwrap();
        assert_eq!(body["override"]["agyGoMemLimit"], input_limit);
        assert_eq!(body["effective"]["agyGoMemLimit"], input_limit);
        assert_eq!(body["effective"]["env"]["GOMEMLIMIT"], expected_env);
        assert_eq!(
            parse_go_mem_limit_bytes(body["effective"]["env"]["GOMEMLIMIT"].as_str().unwrap())
                .unwrap(),
            expected_bytes
        );

        let (_cwd, headless_env) = state.agent_launch_ctx(
            &SessionId(format!("s_go_headless_{expected_bytes}")),
            "a_agy_agent",
            Some("agy-agent"),
            "default",
            HarnessId::new("agy").unwrap(),
            "nexus_ck_ipc",
            Some(cwd.to_string_lossy().into_owned()),
        );
        assert!(headless_env.contains(&("GOMEMLIMIT".to_string(), expected_env.to_string())));

        let _env_guard = HeadedLaunchEnvGuard::set(dir.path(), &fake_exe).await;
        let (headed_env, _, _) = sup
            .prepare_headed_launch_with_limits_for_test(
                &SessionId(format!("s_go_{expected_bytes}")),
                &HarnessId::new("agy").unwrap(),
                "a_agy_agent",
                Some("agy-agent"),
                "default",
                "nexus_ck_ipc_headed",
                fake_exe.to_str().unwrap(),
                cwd.to_str().unwrap(),
            )
            .await
            .unwrap();
        assert!(headed_env.contains(&("GOMEMLIMIT".to_string(), expected_env.to_string())));
    }

    // global.agyGoMemLimit via local.settings.agentMemory.set also rejects systemd-only / overflow forms
    let bad_global_set = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.set",
            serde_json::json!({
                "global": { "memoryHigh": "2G", "memoryMax": "3G", "agyGoMemLimit": "2G" },
                "harnesses": {},
                "agents": {}
            }),
        ),
    )
    .await;
    assert_eq!(
        bad_global_set.error.as_ref().map(|e| e.code),
        Some(codes::INVALID_PARAMS)
    );

    // DELETE resets back to inherit and removes the entry from persisted agent-memory.json
    let del_resp = daemon_ipc::handle_request(
        &state,
        "test-token",
        ipc_query(
            Some(local_operator()),
            "local.settings.agentMemory.deleteAgent",
            serde_json::json!({ "agentId": "a_agy_agent" }),
        ),
    )
    .await;
    assert!(del_resp.error.is_none());
    let del_val = del_resp.result.unwrap();
    assert_eq!(del_val["override"], serde_json::Value::Null);
    assert_eq!(del_val["effective"]["mode"], "inherit");
    let disk = read_agent_memory_settings(dir.path()).unwrap().unwrap();
    assert!(!disk.agents.contains_key("a_agy_agent"));
}
