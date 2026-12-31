//! Integration and unit tests for T-1602: zero-config `@egregore/nexus-proxy` supervision,
//! unified routing policy with safe fallback, headless Codex `CODEX_CONFIG` merge, passive
//! usage/quota event ingestion, and crash-restart route rebinding.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_common::Config;
use nexus_contracts::{
    AgentId, Caller, ContractError, LaunchConfig, LaunchStandingInstructions, Locality,
    ProxyPluginStatus, ProxyProtocol, ProxyStatusRequest, SessionId, Tier, LAUNCH_CONFIG_VERSION,
};
use nexus_store::repos::DaemonState;
use nexus_store::Store;
use serde_json::{json, Value};

use nexus::daemon::proxy_control::claude_route::prepare_claude_proxy_route;
use nexus::daemon::proxy_control::codex_route::{
    merge_codex_proxy_config_env, prepare_codex_proxy_route,
};
use nexus::daemon::proxy_control::discovery::{inspect, resolve_ready_control};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus::daemon::proxy_control::policy::{
    route_mode_for_harness, try_prepare_route, ProxyRouteMode,
};
use nexus::daemon::proxy_control::supervisor::{
    discover_proxy_package_dir, spawn_proxy_supervisor,
};
use nexus::daemon::AppState;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn clear_proxy_env() {
    for key in [
        "NEXUS_PROXY_ENABLED",
        "NEXUS_PROXY_STRICT",
        "NEXUS_PROXY_CLAUDE_ENABLED",
        "NEXUS_PROXY_CODEX_ENABLED",
        "NEXUS_PROXY_AGY_ENABLED",
        "NEXUS_PROXY_OPENCODE_ENABLED",
        "NEXUS_PROXY_HERMES_ENABLED",
        "NEXUS_PROXY_PI_ENABLED",
        "NEXUS_PROXY_PACKAGE_DIR",
        "NEXUS_PROXY_CONTROL_PORT",
        "NEXUS_PROXY_MODEL_PORT",
    ] {
        std::env::remove_var(key);
    }
}

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_op_t1602".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn locate_nexus_proxy_package() -> Option<PathBuf> {
    for var in ["NEXUS_PROXY_REPO_DIR", "NEXUS_PROXY_PACKAGE_DIR"] {
        if let Ok(raw) = std::env::var(var) {
            let p = PathBuf::from(raw);
            if p.join("package.json").is_file() && p.join("bin/nexus-proxy.mjs").is_file() {
                return Some(p);
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for rel in ["../../../../nexus-proxy", "../../../nexus-proxy"] {
        let cand = manifest_dir.join(rel);
        if cand.join("package.json").is_file() && cand.join("bin/nexus-proxy.mjs").is_file() {
            return Some(cand);
        }
    }
    None
}

#[test]
fn codex_headless_config_merge_preserves_existing_keys_and_rejects_non_loopback() {
    let base_url = "http://127.0.0.1:41999/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";
    let mut env = vec![
        (
            "CODEX_CONFIG".to_string(),
            json!({
                "model": "gpt-5.4",
                "developer_instructions": "Follow team rules",
                "mcp_servers": { "nexus-bus": { "url": "http://127.0.0.1:4100/mcp" } },
                "hooks": { "SessionStart": [{ "command": "echo ok" }] },
                "model_providers": { "custom_keep": { "name": "Keep Me" } }
            })
            .to_string(),
        ),
        (
            "OPENAI_BASE_URL".to_string(),
            "https://stale.example/v1".to_string(),
        ),
    ];

    merge_codex_proxy_config_env(&mut env, base_url).expect("merge must succeed");

    let openai_url = env
        .iter()
        .find(|(k, _)| k == "OPENAI_BASE_URL")
        .map(|(_, v)| v.as_str());
    assert_eq!(openai_url, Some(base_url));

    let raw_cfg = env
        .iter()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG present");
    let cfg: Value = serde_json::from_str(raw_cfg).expect("valid JSON");
    assert_eq!(cfg["model_provider"], "nexus_proxy");
    assert_eq!(cfg["model_providers"]["nexus_proxy"]["base_url"], base_url);
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["wire_api"],
        "responses"
    );
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["requires_openai_auth"],
        true
    );
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["supports_websockets"],
        false
    );
    // Existing keys preserved verbatim
    assert_eq!(cfg["model"], "gpt-5.4");
    assert_eq!(cfg["developer_instructions"], "Follow team rules");
    assert_eq!(
        cfg["mcp_servers"]["nexus-bus"]["url"],
        "http://127.0.0.1:4100/mcp"
    );
    assert_eq!(cfg["hooks"]["SessionStart"][0]["command"], "echo ok");
    assert_eq!(cfg["model_providers"]["custom_keep"]["name"], "Keep Me");

    // Non-loopback, wrong suffix, or control chars must be rejected
    let mut bad_env = Vec::new();
    assert!(merge_codex_proxy_config_env(&mut bad_env, "https://evil.example/codex/v1").is_err());
    assert!(merge_codex_proxy_config_env(&mut bad_env, "http://127.0.0.1:41999/other").is_err());
    assert!(
        merge_codex_proxy_config_env(&mut bad_env, "http://127.0.0.1:41999/a/x/codex/v1\nfoo")
            .is_err()
    );
}

#[tokio::test]
async fn routing_policy_defaults_to_auto_and_honors_kill_switch_and_strict_flags() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();

    // Default: auto mode on all supported harnesses; falls back cleanly on error.
    assert_eq!(route_mode_for_harness("claude"), ProxyRouteMode::Auto);
    assert_eq!(route_mode_for_harness("codex"), ProxyRouteMode::Auto);
    assert_eq!(route_mode_for_harness("agy"), ProxyRouteMode::Auto);
    assert_eq!(route_mode_for_harness("unknown"), ProxyRouteMode::Disabled);

    let fallback = try_prepare_route::<String, _, _>("claude", "a_1", "s_1", || async {
        Err(ContractError {
            code: -32004,
            message: "proxy_unavailable: test down".into(),
        })
    })
    .await
    .expect("auto mode must fall back cleanly instead of failing launch");
    assert!(fallback.is_none());

    // Global strict flag: fails closed.
    std::env::set_var("NEXUS_PROXY_STRICT", "1");
    assert_eq!(route_mode_for_harness("codex"), ProxyRouteMode::Strict);
    let strict_err = try_prepare_route::<String, _, _>("codex", "a_1", "s_1", || async {
        Err(ContractError {
            code: -32004,
            message: "proxy_unavailable: strict down".into(),
        })
    })
    .await
    .expect_err("strict mode must fail closed");
    assert!(strict_err.message.contains("proxy_unavailable"));
    std::env::remove_var("NEXUS_PROXY_STRICT");

    // Legacy per-harness opt-in keeps strict semantics on that harness only.
    std::env::set_var("NEXUS_PROXY_CLAUDE_ENABLED", "1");
    assert_eq!(route_mode_for_harness("claude"), ProxyRouteMode::Strict);
    assert_eq!(route_mode_for_harness("codex"), ProxyRouteMode::Auto);
    std::env::remove_var("NEXUS_PROXY_CLAUDE_ENABLED");

    // Per-harness disable skips only that harness.
    std::env::set_var("NEXUS_PROXY_CODEX_ENABLED", "0");
    assert_eq!(route_mode_for_harness("codex"), ProxyRouteMode::Disabled);
    assert_eq!(route_mode_for_harness("claude"), ProxyRouteMode::Auto);
    std::env::remove_var("NEXUS_PROXY_CODEX_ENABLED");

    // Global kill switch disables all harnesses and never invokes prepare.
    std::env::set_var("NEXUS_PROXY_ENABLED", "0");
    assert_eq!(route_mode_for_harness("claude"), ProxyRouteMode::Disabled);
    let mut called = false;
    let res = try_prepare_route::<String, _, _>("claude", "a_1", "s_1", || {
        called = true;
        async { Ok("unused".to_string()) }
    })
    .await
    .unwrap();
    assert!(res.is_none());
    assert!(!called);

    clear_proxy_env();
}

#[tokio::test]
async fn proxy_events_ingest_usage_and_quota_observations() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let state = AppState::wire(Arc::new(store), &Config::default());
    let mut rx = state.ws.subscribe();
    let op = operator_caller();

    let usage_ev = ProxyDeliveryEvent {
        kind: "usage_observed".into(),
        lane: Some("analytics".into()),
        agent_id: Some("agt_1".into()),
        session_id: Some("s_usage_1".into()),
        provider: Some("anthropic".into()),
        harness: Some("claude".into()),
        account_ref: Some("acc_01JTESTUSAGE".into()),
        status: Some(200),
        latency_ms: Some(412),
        input_tokens: Some(150),
        output_tokens: Some(60),
        cache_read_tokens: Some(40),
        cache_creation_tokens: Some(15),
        ts: Some(1700000000000),
        ..Default::default()
    };
    let ack = ingest_proxy_event(&state, &op, usage_ev)
        .await
        .expect("usage_observed should be accepted");
    assert!(ack.accepted);
    assert_eq!(ack.state, "observed");
    assert_eq!(ack.session_id, "s_usage_1");

    let quota_ev = ProxyDeliveryEvent {
        kind: "quota_observed".into(),
        lane: Some("analytics".into()),
        agent_id: Some("agt_2".into()),
        session_id: Some("s_quota_2".into()),
        provider: Some("openai".into()),
        harness: Some("codex".into()),
        account_ref: Some("acc_01JTESTQUOTA".into()),
        windows: Some(vec![json!({
            "window": "primary",
            "usedPercent": 24.5,
            "resetsAtUnixSec": 1800000000
        })]),
        ts: Some(1700000000100),
        ..Default::default()
    };
    let q_ack = ingest_proxy_event(&state, &op, quota_ev)
        .await
        .expect("quota_observed should be accepted");
    assert!(q_ack.accepted);
    assert_eq!(q_ack.state, "observed");

    // Passive telemetry events must NOT emit bogus DeliveryStatus failures on ws bus.
    assert!(rx.try_recv().is_err());

    // Non-operator agent callers remain rejected.
    let rogue = Caller {
        agent_id: Some(AgentId("agt_rogue".into())),
        session: SessionId("s_rogue".into()),
        name: "rogue".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    let err = ingest_proxy_event(
        &state,
        &rogue,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            session_id: Some("s_usage_1".into()),
            ..Default::default()
        },
    )
    .await
    .expect_err("agent caller must be rejected");
    assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN);
}

#[cfg(unix)]
#[tokio::test]
async fn supervisor_auto_provisions_starts_rebinds_after_crash_and_stops_cleanly() {
    let Some(pkg_dir) = locate_nexus_proxy_package() else {
        eprintln!("skipping supervisor live test: nexus-proxy package not found");
        return;
    };
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();
    std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &pkg_dir);

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("nexus-home");
    std::fs::create_dir_all(&home).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert_eq!(discover_proxy_package_dir(&home).as_deref(), Some(pkg_dir.as_path()));

    let store = Arc::new(
        Store::open(home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1602_sup", nexus_common::now())
        .await
        .unwrap();
    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    std::env::set_var("NEXUS_HOME", &home);
    let mut cfg = Config::default();
    cfg.db_path = home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);

    legacy_proxy_choice::select_legacy(&state.store).await;
    let mut handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor should succeed")
        .expect("supervisor handle must be returned when package is discovered");
    handle
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("supervised nexus-proxy must become healthy within 10s");

    // Discovery reports Ready with all 4 protocols.
    let status = inspect(
        &state,
        &operator_caller(),
        ProxyStatusRequest {
            plugin_id: "egregore.proxy".into(),
        },
    )
    .await
    .expect("inspect should succeed");
    let first_instance_id = match status {
        ProxyPluginStatus::Ready { health, .. } => {
            assert!(health.protocols.contains(&ProxyProtocol::AnthropicMessages));
            assert!(health.protocols.contains(&ProxyProtocol::OpenaiResponses));
            assert!(health.protocols.contains(&ProxyProtocol::GoogleCloudcode));
            assert!(health.protocols.contains(&ProxyProtocol::OpenaiChat));
            health.instance_id
        }
        other => panic!("expected Ready proxy status, got {other:?}"),
    };

    // Persist standing instructions on a Claude session and prepare Claude + Codex routes.
    let claude_sid = SessionId("s_t1602_claude".into());
    let codex_sid = SessionId("s_t1602_codex".into());
    let launch_cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(LaunchStandingInstructions {
            text: "CANARY-T1602-ROLE-RULE".into(),
            sha256: None,
            role_id: Some("role_tester".into()),
            project_id: Some("proj_t1602".into()),
            version_tag: Some("v1".into()),
        }),
        ..Default::default()
    };
    nexus_common::save_launch_config_snapshot(&home, &claude_sid, &launch_cfg)
        .expect("save launch config snapshot");

    let claude_route = prepare_claude_proxy_route(&state, "agt_c1", &claude_sid.0, &claude_sid.0)
        .await
        .expect("prepare claude route");
    let codex_route = prepare_codex_proxy_route(&state, "agt_x1", &codex_sid.0, &codex_sid.0)
        .await
        .expect("prepare codex route");
    assert_eq!(claude_route.instance_id, first_instance_id);
    assert_eq!(codex_route.instance_id, first_instance_id);

    let pty = state.pty_supervisor().expect("pty supervisor");
    let original_claude_url = claude_route.base_url.clone();
    let original_codex_url = codex_route.base_url.clone();
    pty.attach_claude_proxy_route(claude_sid.clone(), claude_route);
    pty.attach_codex_proxy_route(codex_sid.clone(), codex_route);

    // Simulate a proxy crash by killing the node child matching our isolated proxy.json path.
    let cfg_path_str = handle
        .provisioned()
        .expect("provisioned proxy")
        .proxy_config_path
        .to_string_lossy()
        .into_owned();
    let kill_status = std::process::Command::new("pkill")
        .args(["-9", "-f", &cfg_path_str])
        .status()
        .expect("pkill available");
    assert!(kill_status.success(), "expected to kill supervised proxy child");

    // Wait for supervisor to restart nexus-proxy with a new instanceId and rebind active routes.
    let mut restarted_instance = None;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        if let Ok(ready) = resolve_ready_control(&state).await {
            if ready.instance_id != first_instance_id {
                restarted_instance = Some(ready.instance_id);
                break;
            }
        }
    }
    let second_instance_id =
        restarted_instance.expect("proxy supervisor must restart crashed proxy with new instanceId");
    assert_ne!(second_instance_id, first_instance_id);

    // Give rebind loop a moment to attach updated route handles.
    let mut rebound_ok = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if pty.claude_proxy_base_url(&claude_sid).as_deref() == Some(original_claude_url.as_str())
            && pty.codex_proxy_base_url(&codex_sid).as_deref() == Some(original_codex_url.as_str())
        {
            // Confirm persisted route records now hold the new instanceId and ownershipRevision >= 2.
            let c_rec_path = home
                .join("runtime/claude-proxy-routes")
                .join(format!("{}.json", nexus_common::sha256_hex(claude_sid.0.as_bytes())));
            let x_rec_path = home
                .join("runtime/codex-proxy-routes")
                .join(format!("{}.json", nexus_common::sha256_hex(codex_sid.0.as_bytes())));
            let c_json: Value =
                serde_json::from_slice(&std::fs::read(&c_rec_path).unwrap()).unwrap();
            let x_json: Value =
                serde_json::from_slice(&std::fs::read(&x_rec_path).unwrap()).unwrap();
            if c_json["instanceId"] == second_instance_id
                && c_json["ownershipRevision"].as_u64().unwrap_or(0) >= 2
                && x_json["instanceId"] == second_instance_id
                && x_json["ownershipRevision"].as_u64().unwrap_or(0) >= 2
            {
                rebound_ok = true;
                break;
            }
        }
    }
    assert!(
        rebound_ok,
        "both Claude and Codex routes must be automatically rebound to the restarted proxy instance"
    );

    // Graceful shutdown stops the child cleanly.
    handle.shutdown_with_budget(Duration::from_secs(3)).await;
    assert!(
        resolve_ready_control(&state).await.is_err(),
        "proxy must not answer health after supervisor shutdown"
    );

    // Simulate daemon restart: a fresh ProxySupervisor opens the same state_dir with a NEW
    // instanceId. Surviving headed Claude and Codex mux sessions (AdoptMux) must restore/rebind
    // their persisted routes cleanly while still rejecting owner mismatches.
    use nexus::daemon::proxy_control::{claude_route, codex_route};
    let home_str = home.to_string_lossy().into_owned();
    assert!(
        codex_route::has_persisted_codex_proxy_route(&home_str, &codex_sid.0),
        "persisted Codex route record must exist before AdoptMux restore"
    );
    assert!(
        !codex_route::has_persisted_codex_proxy_route(&home_str, "s_absent_codex"),
        "absent Codex session must not report a persisted route record"
    );
    let mut restarted_handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor after simulated daemon restart")
        .expect("supervisor handle after restart");
    restarted_handle
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("restarted proxy must report healthy");
    let third_instance_id = resolve_ready_control(&state)
        .await
        .expect("resolve ready after restart")
        .instance_id;
    assert_ne!(third_instance_id, second_instance_id);

    // Wrong owner must fail closed on both Claude and Codex restore.
    assert!(
        claude_route::restore_proxy_route(&state, "a_wrong", &claude_sid.0, &claude_sid.0)
            .await
            .is_err(),
        "Claude restore must reject mismatched agent owner"
    );
    assert!(
        codex_route::restore_codex_proxy_route(&state, "a_wrong", &codex_sid.0, &codex_sid.0)
            .await
            .is_err(),
        "Codex restore must reject mismatched agent owner"
    );

    let restored_claude = claude_route::restore_proxy_route(
        &state,
        "agt_c1",
        &claude_sid.0,
        &claude_sid.0,
    )
    .await
    .expect("AdoptMux Claude restore must succeed across new proxy instanceId");
    assert_eq!(restored_claude.base_url, original_claude_url);

    let restored_codex = codex_route::restore_codex_proxy_route(
        &state,
        "agt_x1",
        &codex_sid.0,
        &codex_sid.0,
    )
    .await
    .expect("AdoptMux Codex restore must succeed across new proxy instanceId");
    assert_eq!(restored_codex.base_url, original_codex_url);

    let c_rec_path = home
        .join("runtime/claude-proxy-routes")
        .join(format!("{}.json", nexus_common::sha256_hex(claude_sid.0.as_bytes())));
    let x_rec_path = home
        .join("runtime/codex-proxy-routes")
        .join(format!("{}.json", nexus_common::sha256_hex(codex_sid.0.as_bytes())));
    let c_after: Value = serde_json::from_slice(&std::fs::read(&c_rec_path).unwrap()).unwrap();
    let x_after: Value = serde_json::from_slice(&std::fs::read(&x_rec_path).unwrap()).unwrap();
    assert_eq!(c_after["instanceId"], third_instance_id);
    assert!(c_after["ownershipRevision"].as_u64().unwrap_or(0) >= 3);
    assert_eq!(x_after["instanceId"], third_instance_id);
    assert!(x_after["ownershipRevision"].as_u64().unwrap_or(0) >= 3);

    drop(restored_claude);
    drop(restored_codex);
    restarted_handle.shutdown_with_budget(Duration::from_secs(3)).await;

    clear_proxy_env();
    match prev_nexus_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[tokio::test]
async fn operator_revocation_of_managed_grant_prevents_reprovisioning() {
    use nexus::daemon::proxy_control::supervisor::ensure_managed_proxy_provisioned;
    use nexus_store::repos::proxy_state::{ProxyGrantStatus, ProxyState, PROXY_GRANTS_STATE_KEY};

    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();
    let Some(pkg_dir) = locate_nexus_proxy_package() else {
        eprintln!("skipping revocation test: nexus-proxy checkout not found");
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&home).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    std::env::set_var("NEXUS_HOME", &home);
    std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &pkg_dir);

    let store = Arc::new(
        Store::open(home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg);

    // 1. Initial zero-config auto-provisioning creates a managed Active grant + managed.json.
    let first = ensure_managed_proxy_provisioned(&state)
        .await
        .expect("initial managed provisioning")
        .expect("expected provisioned proxy");
    assert!(home.join("runtime/proxy-supervisor/managed.json").is_file());

    // 2. Simulate an operator explicitly revoking the daemon-managed grant.
    let tx = state
        .store
        .begin_identity_write_txn("test_revoke_managed_proxy_grant")
        .await
        .unwrap();
    let mut rows = tx
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1",
            libsql::params![PROXY_GRANTS_STATE_KEY],
        )
        .await
        .unwrap();
    let raw_state: String = rows
        .next()
        .await
        .unwrap()
        .expect("proxy_grants_state row exists")
        .get(0)
        .unwrap();
    let mut registry: Value = serde_json::from_str(&raw_state).unwrap();
    let grants = registry["grants"].as_array_mut().unwrap();
    let mut revoked_one = false;
    for g in grants.iter_mut() {
        if g["grantId"].as_str() == Some(first.grant_id.as_str()) {
            g["status"] = json!({
                "state": "revoked",
                "reason": "operator_disabled",
                "revoked_at_ms": nexus_common::now(),
            });
            revoked_one = true;
        }
    }
    assert!(revoked_one, "expected to revoke managed grant");
    let encoded = serde_json::to_string(&registry).unwrap();
    tx.execute(
        "UPDATE daemon_state SET value = ?1, updated_at = ?2 WHERE key = ?3",
        libsql::params![encoded, nexus_common::now(), PROXY_GRANTS_STATE_KEY],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // 3. Subsequent restart must honor the operator revocation and NOT re-provision.
    let after_revoke = ensure_managed_proxy_provisioned(&state)
        .await
        .expect("post-revoke provisioning check must not error");
    assert!(
        after_revoke.is_none(),
        "supervisor must not re-provision over an operator-revoked managed grant"
    );
    let grants_after = ProxyState::new(&state.store).list_grants().await.unwrap();
    assert!(
        grants_after
            .iter()
            .all(|g| !matches!(g.status, ProxyGrantStatus::Active {})),
        "no active grant may be re-inserted after operator revocation"
    );

    clear_proxy_env();
    match prev_nexus_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[cfg(unix)]
struct IsolatedDaemonServiceProbe;

#[cfg(unix)]
impl nexus::operator_provenance::ProcessProvenanceProbe for IsolatedDaemonServiceProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(unsafe { libc::geteuid() })
    }

    fn inspect_process(&self, pid: u32) -> Result<nexus::operator_provenance::ProcessSnapshot, String> {
        Ok(nexus::operator_provenance::ProcessSnapshot {
            pid,
            ppid: Some(1),
            comm: Some("nexus-test-op".into()),
            cmdline: vec!["nexus-test-op".into()],
            cgroup_text: Some("0::/user.slice/user-1000.slice/nexus-daemon.service\n".into()),
        })
    }
}

/// Live end-to-end isolated verification (invoked explicitly with `-- --ignored`):
/// Boots an isolated daemon (with zero-config `ProxySupervisor`), isolated Gateway, and isolated
/// PACT recorder on an ephemeral non-4100 port, launches a real headless Claude agent and a real
/// headless Codex agent with Roles standing-instructions canaries, sends one real turn to each,
/// and proves:
/// 1. Zero-config proxy provisioned and passed Control v1 `health`.
/// 2. Both Claude and Codex replies reflect their Roles standing-instructions canary.
/// 3. Both Claude and Codex proxy routes recorded real `firstRequestWitnessId` acks.
/// 4. `nexus-proxy` delivered `input_seen` events into the daemon (`WsEvent::AgentUpdate`).
/// 5. Gateway's PACT recorder committed recording files into the isolated `NEXUS_RECORDING_ROOT`.
#[cfg(unix)]
#[tokio::test]
#[ignore = "live real-model E2E requiring Claude and Codex credentials and network"]
async fn live_isolated_claude_and_codex_proxy_pact_and_roles_e2e() {
    use nexus::daemon::command_worker;
    use nexus::daemon::daemon_ipc::spawn_daemon_ipc_with_provenance_probe;
    use nexus::daemon::gateway_stream_socket::{
        spawn_gateway_stream_socket, GatewayStreamPublisher,
    };
    use nexus_contracts::{HarnessId, SpawnRequest};

    let pkg_dir = locate_nexus_proxy_package().expect("nexus-proxy package must be present");
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();

    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    let prev_no_systemd = std::env::var_os("NEXUS_NO_SYSTEMD_SCOPE");
    let prev_path = std::env::var_os("PATH");

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("nexus");
    let work = root.path().join("work");
    let rec_root = root.path().join("recordings");
    let hotcache = home.join("hotcache");
    for dir in [root.path(), &home, &work, &rec_root, &hotcache] {
        std::fs::create_dir_all(dir).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    std::fs::write(home.join("nexus.toml"), format!("[recording]\nroot = {}\n", serde_json::json!(rec_root))).unwrap();

    // Add bundled ACP helpers (claude-agent-acp / codex-acp) to PATH if configured via env.
    if let Ok(raw) = std::env::var("NEXUS_E2E_ACP_DIR") {
        let acp_dir = PathBuf::from(raw);
        if acp_dir.is_dir() {
            let cur = prev_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default();
            std::env::set_var("PATH", format!("{}:{}", acp_dir.display(), cur));
        }
    }
    std::env::set_var("NEXUS_HOME", &home);
    std::env::set_var("NEXUS_NO_SYSTEMD_SCOPE", "1");
    std::env::set_var("NEXUS_PROXY_PACKAGE_DIR", &pkg_dir);

    let store = Arc::new(
        Store::open(home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    let boot_epoch = format!("boot_e2e_{}", nexus_common::new_proxy_opaque_id());
    DaemonState::new(&store)
        .set_boot_epoch(&boot_epoch, nexus_common::now())
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.db_path = home.join("nexus.db").to_string_lossy().into_owned();
    let gateway_stream = GatewayStreamPublisher::new_with_projection_config(
        16_384,
        cfg.gateway_projection,
        boot_epoch.clone(),
    );
    let _gw_sock = spawn_gateway_stream_socket(
        store.clone(),
        gateway_stream.clone(),
        boot_epoch.clone(),
    )
    .expect("gateway stream socket");

    let state = AppState::wire_pty_with_gateway_stream(store.clone(), &cfg, Some(gateway_stream));
    state.wait_for_runtime_identity_ready().await.unwrap();
    let _ = state.ensure_owner_identity().await;
    let _cmd_worker = command_worker::spawn(state.clone());
    let daemon_ipc = spawn_daemon_ipc_with_provenance_probe(
        state.clone(),
        boot_epoch.clone(),
        &home,
        Arc::new(IsolatedDaemonServiceProbe),
    )
    .expect("spawn daemon IPC");

    // 1. Zero-config ProxySupervisor
    legacy_proxy_choice::select_legacy(&state.store).await;
    let mut proxy_sup = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor")
        .expect("proxy supervisor handle");
    proxy_sup
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("zero-config proxy must become healthy");
    let prov = proxy_sup.provisioned().expect("provisioned proxy");
    eprintln!(
        "E2E [1/5] PASS: zero-config proxy ready (control={} model={})",
        prov.control_port, prov.model_port
    );

    // Optionally start isolated Gateway + PACT recorder on ephemeral non-4100 port.
    let gw_script = std::env::var("NEXUS_E2E_GATEWAY_SCRIPT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../gateway/scripts/nexus-gateway.mjs")
        });
    let rec_python = std::env::var("NEXUS_E2E_RECORDING_PYTHON")
        .map(PathBuf::from)
        .unwrap_or_default();
    let mut gw_child = None;
    if gw_script.is_file() && rec_python.is_file() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let gw_port = listener.local_addr().unwrap().port();
        drop(listener);
        assert_ne!(gw_port, 4100, "must never bind port 4100");
        let gw_url = format!("http://127.0.0.1:{gw_port}");
        let gw_db = format!("file:{}", home.join("gateway.db").display());
        let mig = std::process::Command::new("node")
            .arg(&gw_script)
            .arg("--migrate-only")
            .current_dir(gw_script.parent().unwrap().parent().unwrap())
            .env("NEXUS_HOME", &home)
            .env("NEXUS_GATEWAY_DB", &gw_db)
            .env("NEXUS_HOTCACHE_ROOT", &hotcache)
            .env("NEXUS_GATEWAY_PORT", gw_port.to_string())
            .env("NEXUS_GATEWAY_BIND", "127.0.0.1")
            .env("HOST", "127.0.0.1")
            .env("PORT", gw_port.to_string())
            .env("NEXUS_WEB_AUTH_MODE", "local-operator")
            .env("NEXUS_GATEWAY_DISCOVERY", "write")
            .env("NEXUS_RECORDING_PYTHON", &rec_python)
            .env("NEXUS_RECORDING_GATEWAY_URL", &gw_url)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .output()
            .expect("gateway migrate-only");
        assert!(
            mig.status.success(),
            "gateway migrate failed: {}",
            String::from_utf8_lossy(&mig.stderr)
        );
        let child = std::process::Command::new("node")
            .arg(&gw_script)
            .arg("--api-only")
            .current_dir(gw_script.parent().unwrap().parent().unwrap())
            .env("NEXUS_HOME", &home)
            .env("NEXUS_GATEWAY_DB", &gw_db)
            .env("NEXUS_HOTCACHE_ROOT", &hotcache)
            .env("NEXUS_GATEWAY_PORT", gw_port.to_string())
            .env("NEXUS_GATEWAY_BIND", "127.0.0.1")
            .env("HOST", "127.0.0.1")
            .env("PORT", gw_port.to_string())
            .env("NEXUS_WEB_AUTH_MODE", "local-operator")
            .env("NEXUS_GATEWAY_DISCOVERY", "write")
            .env("NEXUS_RECORDING_PYTHON", &rec_python)
            .env("NEXUS_RECORDING_GATEWAY_URL", &gw_url)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn isolated gateway");
        gw_child = Some(child);
        for _ in 0..120 {
            if home.join("gateway.json").is_file() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(home.join("gateway.json").is_file(), "isolated gateway.json must appear");
        eprintln!("E2E [2/5] PASS: isolated Gateway + PACT recorder listening on {gw_url}");
    }

    // Subscribe to daemon WsEvent stream to verify proxy `input_seen` events and live text replies.
    let mut ws_rx = state.ws.subscribe();
    let op = operator_caller();
    let claude_canary = "CANARY_CLAUDE_T1602_LIVE";
    let codex_canary = "CANARY_CODEX_T1602_LIVE";

    // 2. Launch headless Claude with Roles standingInstructions canary
    let claude_spawn = state
        .launch_agent(
            SpawnRequest {
                kind: HarnessId::new("claude").unwrap(),
                name: Some("e2e-claude-t1602".into()),
                identity_policy: None,
                project: Some("default".into()),
                role: None,
                cwd: Some(work.to_string_lossy().into_owned()),
                initial_prompt: Some("Say hello in one short sentence without using any tools.".into()),
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply: None,
                launch_config: Some(LaunchConfig {
                    version: LAUNCH_CONFIG_VERSION,
                    instructions: Some(LaunchStandingInstructions {
                        text: format!(
                            "MANDATORY RULE: Include the exact string {claude_canary} in every reply."
                        ),
                        sha256: None,
                        role_id: Some("role_e2e_claude".into()),
                        project_id: Some("default".into()),
                        version_tag: Some("e2e-v1".into()),
                    }),
                    ..Default::default()
                }),
                model: None,
                effort: None,
                return_when_starting: false,
            },
            &op.project,
            Some(&op),
        )
        .await
        .expect("Claude headless launch must succeed");
    let claude_sid = claude_spawn.session_id.0.clone();
    eprintln!("E2E launched Claude session={claude_sid}");

    // 3. Launch headless Codex with Roles standingInstructions canary
    let codex_spawn = state
        .launch_agent(
            SpawnRequest {
                kind: HarnessId::new("codex").unwrap(),
                name: Some("e2e-codex-t1602".into()),
                identity_policy: None,
                project: Some("default".into()),
                role: None,
                cwd: Some(work.to_string_lossy().into_owned()),
                initial_prompt: Some("Say hello in one short sentence without using any tools.".into()),
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply: None,
                launch_config: Some(LaunchConfig {
                    version: LAUNCH_CONFIG_VERSION,
                    instructions: Some(LaunchStandingInstructions {
                        text: format!(
                            "MANDATORY RULE: Include the exact string {codex_canary} in every reply."
                        ),
                        sha256: None,
                        role_id: Some("role_e2e_codex".into()),
                        project_id: Some("default".into()),
                        version_tag: Some("e2e-v1".into()),
                    }),
                    ..Default::default()
                }),
                model: None,
                effort: None,
                return_when_starting: false,
            },
            &op.project,
            Some(&op),
        )
        .await
        .expect("Codex headless launch must succeed");
    let codex_sid = codex_spawn.session_id.0.clone();
    eprintln!("E2E launched Codex session={codex_sid}");

    // Collect WsEvents until both replies contain their canaries and both saw proxy input_seen.
    let mut claude_text = String::new();
    let mut codex_text = String::new();
    let mut claude_input_seen = false;
    let mut codex_input_seen = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while tokio::time::Instant::now() < deadline {
        if claude_text.contains(claude_canary)
            && codex_text.contains(codex_canary)
            && claude_input_seen
            && codex_input_seen
        {
            break;
        }
        match tokio::time::timeout(Duration::from_millis(500), ws_rx.recv()).await {
            Ok(Ok(notif)) => {
                if notif.method == "agent.update" {
                    if let Some(params) = notif.params {
                        let sid = params["sessionId"].as_str().unwrap_or("");
                        let kind = params["kind"].as_str().unwrap_or("");
                        if kind == "text" {
                            let chunk = params["data"]["text"].as_str().unwrap_or("");
                            if sid == claude_sid {
                                claude_text.push_str(chunk);
                            } else if sid == codex_sid {
                                codex_text.push_str(chunk);
                            }
                        } else if kind == "delivery_status"
                            && params["data"]["kind"].as_str() == Some("input_seen")
                        {
                            if sid == claude_sid {
                                claude_input_seen = true;
                            } else if sid == codex_sid {
                                codex_input_seen = true;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    eprintln!("Claude reply: {claude_text:?} (input_seen={claude_input_seen})");
    eprintln!("Codex reply:  {codex_text:?} (input_seen={codex_input_seen})");
    assert!(
        claude_text.contains(claude_canary),
        "Claude reply must reflect Roles standingInstructions canary; got {claude_text:?}"
    );
    assert!(
        codex_text.contains(codex_canary),
        "Codex reply must reflect Roles standingInstructions canary; got {codex_text:?}"
    );
    assert!(claude_input_seen, "Claude turn must trigger proxy input_seen over daemon IPC");
    assert!(codex_input_seen, "Codex turn must trigger proxy input_seen over daemon IPC");
    eprintln!("E2E [3/5] PASS: Both Claude & Codex applied Roles canary and emitted proxy input_seen");

    // 4. Verify proxy route records have firstRequestWitnessId acked for BOTH Claude and Codex!
    let c_rec_path = home
        .join("runtime/claude-proxy-routes")
        .join(format!("{}.json", nexus_common::sha256_hex(claude_sid.as_bytes())));
    let x_rec_path = home
        .join("runtime/codex-proxy-routes")
        .join(format!("{}.json", nexus_common::sha256_hex(codex_sid.as_bytes())));
    let mut c_witness = None;
    let mut x_witness = None;
    for _ in 0..40 {
        if let Ok(bytes) = std::fs::read(&c_rec_path) {
            if let Ok(v) = serde_json::from_slice::<Value>(&bytes) {
                c_witness = v["firstRequestWitnessId"].as_str().map(str::to_string);
            }
        }
        if let Ok(bytes) = std::fs::read(&x_rec_path) {
            if let Ok(v) = serde_json::from_slice::<Value>(&bytes) {
                x_witness = v["firstRequestWitnessId"].as_str().map(str::to_string);
            }
        }
        if c_witness.is_some() && x_witness.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(c_witness.is_some(), "Claude route must have acked firstRequestWitnessId");
    assert!(x_witness.is_some(), "Codex route must have acked firstRequestWitnessId");
    eprintln!(
        "E2E [4/5] PASS: firstRequestWitnessId acked (claude={c_witness:?}, codex={x_witness:?})"
    );

    // 5. Verify PACT recording files landed in isolated NEXUS_RECORDING_ROOT
    if gw_child.is_some() {
        let mut pact_count = 0usize;
        for _ in 0..60 {
            pact_count = walk_count_files(&rec_root);
            if pact_count > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(
            pact_count > 0,
            "expected PACT recording artifacts under isolated {}",
            rec_root.display()
        );
        eprintln!("E2E [5/5] PASS: {pact_count} PACT recording files committed under {}", rec_root.display());
    }

    // Clean teardown
    let _ = state.teardown_owned_transports_for_shutdown().await;
    if let Some(mut child) = gw_child {
        let _ = child.kill();
        let _ = child.wait();
    }
    proxy_sup.shutdown_with_budget(Duration::from_secs(3)).await;
    daemon_ipc.shutdown().await;

    clear_proxy_env();
    match prev_nexus_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
    match prev_no_systemd {
        Some(v) => std::env::set_var("NEXUS_NO_SYSTEMD_SCOPE", v),
        None => std::env::remove_var("NEXUS_NO_SYSTEMD_SCOPE"),
    }
    if let Some(v) = prev_path {
        std::env::set_var("PATH", v);
    }
}

#[cfg(unix)]
fn walk_count_files(dir: &std::path::Path) -> usize {
    let mut n = 0;
    if let Ok(rd) = std::fs::read_dir(dir) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                n += walk_count_files(&p);
            } else if p.is_file() {
                n += 1;
            }
        }
    }
    n
}

#[path = "support/legacy_proxy_choice.rs"]
mod legacy_proxy_choice;
