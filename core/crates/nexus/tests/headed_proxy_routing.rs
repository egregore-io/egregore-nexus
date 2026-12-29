//! Integration and unit tests for T-1660: headed agent routing through the zero-config
//! `@egregore/nexus-proxy` supervisor (`agy`, `claude`, `codex`, `hermes`, `pi`), persisted
//! route guards for legacy AdoptMux/boot-adopted sessions, cross-restart route restoration,
//! Codex app-server revive proxy override propagation, and safe direct fallback.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_common::Config;
use nexus_contracts::{ContractError, SessionId};
use nexus_harness_codex::headed::append_codex_proxy_args;
use nexus_harness_codex::{BridgeLaunchOptions, CodexBridge, SupervisorOpts};
use nexus_store::repos::DaemonState;
use nexus_store::Store;

use nexus::daemon::proxy_control::agy_route::{
    has_persisted_agy_proxy_route, prepare_agy_proxy_route, restore_agy_proxy_route,
};
use nexus::daemon::proxy_control::claude_route::{
    has_persisted_claude_proxy_route, prepare_claude_proxy_route, restore_proxy_route,
};
use nexus::daemon::proxy_control::codex_route::{
    has_persisted_codex_proxy_route, prepare_codex_proxy_route, restore_codex_proxy_route,
};
use nexus::daemon::proxy_control::hermes_route::has_persisted_hermes_proxy_route;
use nexus::daemon::proxy_control::pi_route::has_persisted_pi_proxy_route;
use nexus::daemon::proxy_control::policy::{
    route_mode_for_harness, try_prepare_route, ProxyRouteMode,
};
use nexus::daemon::proxy_control::supervisor::{
    rebind_active_routes_after_proxy_restart, spawn_proxy_supervisor,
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
fn headed_codex_pty_fallback_appends_proxy_overrides_at_tail() {
    let base_url = "http://127.0.0.1:43123/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";
    let mut args = vec![
        "-c".to_string(),
        "model_provider=\"openai\"".to_string(),
        "--full-auto".to_string(),
    ];
    append_codex_proxy_args(&mut args, base_url).expect("loopback codex proxy url must succeed");

    // Proxy overrides must come at the tail so caller overrides cannot bypass the proxy.
    let len = args.len();
    assert!(len >= 7);
    assert_eq!(args[len - 4], "-c");
    assert_eq!(args[len - 3], "model_provider=\"nexus_proxy\"");
    assert_eq!(args[len - 2], "-c");
    assert!(args[len - 1].contains("model_providers.nexus_proxy="));
    assert!(args[len - 1].contains(base_url));
    assert!(args[len - 1].contains("requires_openai_auth = true"));
    assert!(args[len - 1].contains("supports_websockets = false"));
}

#[tokio::test]
async fn headed_auto_mode_falls_back_direct_and_strict_mode_fails_closed() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_proxy_env();

    for harness in ["agy", "claude", "codex", "hermes", "pi"] {
        assert_eq!(route_mode_for_harness(harness), ProxyRouteMode::Auto);
        let fallback =
            try_prepare_route::<String, _, _>(harness, "agt_headed", "s_headed", || async {
                Err(ContractError {
                    code: -32004,
                    message: "proxy_unavailable: simulated down".into(),
                })
            })
            .await
            .expect("Auto mode must fall back cleanly instead of failing headed launch");
        assert!(fallback.is_none());
    }

    std::env::set_var("NEXUS_PROXY_STRICT", "1");
    for harness in ["agy", "claude", "codex"] {
        assert_eq!(route_mode_for_harness(harness), ProxyRouteMode::Strict);
        let err = try_prepare_route::<String, _, _>(harness, "agt_headed", "s_headed", || async {
            Err(ContractError {
                code: -32004,
                message: "proxy_unavailable: strict down".into(),
            })
        })
        .await
        .expect_err("Strict mode must fail closed on headed launch");
        assert!(err.message.contains("proxy_unavailable"));
    }
    clear_proxy_env();
}

#[cfg(unix)]
#[tokio::test]
async fn headed_routes_persist_restore_across_proxy_restart_and_skip_legacy_sessions() {
    let Some(pkg_dir) = locate_nexus_proxy_package() else {
        eprintln!("skipping headed proxy restart test: nexus-proxy package not found");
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

    let prev_nexus_home = std::env::var_os("NEXUS_HOME");
    std::env::set_var("NEXUS_HOME", &home);

    let store = Arc::new(
        Store::open(home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1660_1", nexus_common::now())
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.db_path = home.join("nexus.db").to_string_lossy().into_owned();
    let state = AppState::wire_pty(store.clone(), &cfg);
    let home_str = home.to_string_lossy().into_owned();

    // Legacy pre-proxy headed sessions must report false on every has_persisted_* guard.
    assert!(!has_persisted_agy_proxy_route(&home_str, "s_legacy_agy"));
    assert!(!has_persisted_claude_proxy_route(
        &home_str,
        "s_legacy_claude"
    ));
    assert!(!has_persisted_codex_proxy_route(
        &home_str,
        "s_legacy_codex"
    ));
    assert!(!has_persisted_hermes_proxy_route(
        &home_str,
        "s_legacy_hermes"
    ));
    assert!(!has_persisted_pi_proxy_route(&home_str, "s_legacy_pi"));

    // 1. Start first supervised nexus-proxy and prepare headed agy, claude, codex routes.
    let mut handle1 = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor #1")
        .expect("supervisor handle #1");
    handle1
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("proxy #1 ready");

    let agy_sid = SessionId("s_t1660_headed_agy".into());
    let claude_sid = SessionId("s_t1660_headed_claude".into());
    let codex_sid = SessionId("s_t1660_headed_codex".into());

    let agy_route = prepare_agy_proxy_route(&state, "a_headed_agy", &agy_sid.0, &agy_sid.0)
        .await
        .expect("prepare headed agy route");
    let claude_route =
        prepare_claude_proxy_route(&state, "a_headed_claude", &claude_sid.0, &claude_sid.0)
            .await
            .expect("prepare headed claude route");
    let codex_route =
        prepare_codex_proxy_route(&state, "a_headed_codex", &codex_sid.0, &codex_sid.0)
            .await
            .expect("prepare headed codex route");

    assert!(agy_route.base_url.starts_with("http://127.0.0.1:"));
    assert!(agy_route.base_url.ends_with("/antigravity"));
    assert!(claude_route.base_url.starts_with("http://127.0.0.1:"));
    assert!(claude_route.base_url.ends_with("/claude"));
    assert!(codex_route.base_url.starts_with("http://127.0.0.1:"));
    assert!(codex_route.base_url.ends_with("/codex/v1"));

    let first_claude_instance = claude_route.instance_id.clone();
    let first_codex_instance = codex_route.instance_id.clone();

    assert!(has_persisted_agy_proxy_route(&home_str, &agy_sid.0));
    assert!(has_persisted_claude_proxy_route(&home_str, &claude_sid.0));
    assert!(has_persisted_codex_proxy_route(&home_str, &codex_sid.0));
    assert!(!has_persisted_agy_proxy_route(&home_str, "s_legacy_agy"));

    let sup1 = state.pty_supervisor().expect("pty supervisor #1");
    sup1.attach_agy_proxy_route(agy_sid.clone(), agy_route);
    sup1.attach_claude_proxy_route(claude_sid.clone(), claude_route);
    sup1.attach_codex_proxy_route(codex_sid.clone(), codex_route);

    // 2. Stop first proxy & daemon AppState, start a fresh daemon AppState + proxy #2
    //    (simulating daemon restart adopting surviving headed mux/app-server sessions).
    handle1.shutdown_with_budget(Duration::from_secs(3)).await;
    drop(state);

    DaemonState::new(&store)
        .set_boot_epoch("boot_t1660_2", nexus_common::now())
        .await
        .unwrap();
    let state2 = AppState::wire_pty(store.clone(), &cfg);
    let mut handle2 = spawn_proxy_supervisor(state2.clone())
        .await
        .expect("spawn_proxy_supervisor #2")
        .expect("supervisor handle #2");
    handle2
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("proxy #2 ready");

    // Restoring adopted headed routes must succeed across the new proxy instance_id.
    let restored_agy = restore_agy_proxy_route(&state2, "a_headed_agy", &agy_sid.0, &agy_sid.0)
        .await
        .expect("restore adopted headed agy route across proxy restart");
    let restored_claude =
        restore_proxy_route(&state2, "a_headed_claude", &claude_sid.0, &claude_sid.0)
            .await
            .expect("restore adopted headed claude route across proxy restart");
    let restored_codex =
        restore_codex_proxy_route(&state2, "a_headed_codex", &codex_sid.0, &codex_sid.0)
            .await
            .expect("restore adopted headed codex route across proxy restart");

    assert_ne!(restored_claude.instance_id, first_claude_instance);
    assert_ne!(restored_codex.instance_id, first_codex_instance);

    let sup2 = state2.pty_supervisor().expect("pty supervisor #2");
    sup2.attach_agy_proxy_route(agy_sid.clone(), restored_agy);
    sup2.attach_claude_proxy_route(claude_sid.clone(), restored_claude);
    sup2.attach_codex_proxy_route(codex_sid.clone(), restored_codex);

    assert!(sup2.agy_proxy_base_url(&agy_sid).is_some());
    assert!(sup2.claude_proxy_base_url(&claude_sid).is_some());
    assert!(sup2.codex_proxy_base_url(&codex_sid).is_some());

    // Attached adopted routes are also automatically rebound on subsequent proxy restarts.
    let rebound = rebind_active_routes_after_proxy_restart(&state2).await;
    assert_eq!(rebound, 3);

    handle2.shutdown_with_budget(Duration::from_secs(3)).await;
    if let Some(prev) = prev_nexus_home {
        std::env::set_var("NEXUS_HOME", prev);
    } else {
        std::env::remove_var("NEXUS_HOME");
    }
    clear_proxy_env();
}

#[cfg(unix)]
#[tokio::test]
async fn codex_revive_appserver_passes_proxy_overrides_to_spawned_server() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let fake_codex = tmp.path().join("fake-codex.sh");
    let argv_dump = tmp.path().join("argv.txt");
    let session_dir = tmp.path().join("codex-sessions").join("s_t1660_revive");
    let codex_home = tmp.path().join("codex-home");
    let rollout_dir = codex_home
        .join("sessions")
        .join("2026")
        .join("12")
        .join("16");
    std::fs::create_dir_all(&session_dir).unwrap();
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join("rollout-2026-12-16T00-00-00-thr_t1660_revive.jsonl"),
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"thr_t1660_revive\"}}\n",
    )
    .unwrap();

    // Fake codex binary writes each argument on its own line and exits immediately so the bridge
    // fails cleanly after spawning while giving deterministic proof of the exact argv passed.
    let script = format!(
        "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > \"{}\"\nexit 1\n",
        argv_dump.display()
    );
    std::fs::write(&fake_codex, script).unwrap();
    std::fs::set_permissions(&fake_codex, std::fs::Permissions::from_mode(0o755)).unwrap();

    let bridge = CodexBridge::new();
    let proxy_url = "http://127.0.0.1:43210/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";

    struct NoopSink;
    #[async_trait::async_trait]
    impl nexus_contracts::EventSink for NoopSink {
        async fn emit(&self, _ev: nexus_contracts::WsEvent) {}
    }

    let opts = SupervisorOpts {
        codex_exe: fake_codex.to_string_lossy().into_owned(),
        session_dir: session_dir.clone(),
        codex_home: Some(codex_home.clone()),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: Some(tmp.path().to_path_buf()),
        env: vec![("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into())],
    };
    let mut bo = BridgeLaunchOptions::default();
    bo.known_thread_id = Some("thr_t1660_revive".into());

    let revive_res = bridge
        .spawn_unpublished_revive_with_timeout_base_and_proxy(
            opts,
            Arc::new(NoopSink),
            bo,
            Duration::from_secs(2),
            Some(proxy_url.to_string()),
        )
        .await;

    let dumped = std::fs::read_to_string(&argv_dump).unwrap_or_else(|e| {
        panic!(
            "fake codex must have been spawned (read {argv_dump:?}: {e}; err={:?})",
            revive_res.err()
        )
    });
    assert!(
        dumped.contains("app-server"),
        "expected app-server subcommand in argv:\n{dumped}"
    );
    assert!(
        dumped.contains("model_provider=\"nexus_proxy\""),
        "expected model_provider=\"nexus_proxy\" in revived app-server argv:\n{dumped}"
    );
    assert!(
        dumped.contains(proxy_url),
        "expected proxy base_url in revived app-server argv:\n{dumped}"
    );
}
