use std::path::{Path, PathBuf};

use nexus_common::{
    compose_proxy_route_url, new_proxy_route_token, RedactedProxyUrl, ScopeMemoryLimits,
};
use nexus_contracts::{ProxyErrorCode, ProxyRouteSuffix};
use nexus_harness_codex::app_server::{
    build_app_server_spawn_command, thread_launch_config_from_opts,
    thread_resume_params_with_config, thread_start_params_with_config,
};
use nexus_harness_codex::{
    ensure_codex_loaded_thread_proxy_route_unchanged, qualify_codex_proxy_launch,
    qualify_codex_supervisor_opts, CodexAppServer, CodexLoadedThreadProxyGuard, CodexPolicy,
    CodexProxyLaunchMode, SupervisorOpts, SHARED_APP_SERVER_DIR_NAME,
};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-codex-proxy-test-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sample_codex_route() -> (String, RedactedProxyUrl) {
    let token = new_proxy_route_token();
    let url = compose_proxy_route_url("http://127.0.0.1:4100", &token, ProxyRouteSuffix::CodexV1)
        .unwrap();
    (token, url)
}

#[test]
fn codex_v1_qualifies_exclusive_owned_app_server_only() {
    assert!(qualify_codex_proxy_launch(CodexProxyLaunchMode::ExclusiveOwnedAppServer).is_ok());

    for forbidden in [
        CodexProxyLaunchMode::HeadlessAcp,
        CodexProxyLaunchMode::SharedAppServer,
        CodexProxyLaunchMode::UnownedAppServer,
    ] {
        let err = qualify_codex_proxy_launch(forbidden).unwrap_err();
        assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
    }
}

#[test]
fn supervisor_opts_injects_private_thread_config_and_never_leaks_to_argv_or_debug() {
    let tmp = TempDirGuard::new("private-cfg");
    let (token, route) = sample_codex_route();
    let opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".to_string(),
        session_dir: tmp.path().join("codex-exclusive"),
        codex_home: Some(tmp.path().join("codex-home")),
        model: Some("gpt-5-codex".to_string()),
        bus_mcp: None,
        mcp_hub: None,
        cwd: Some(tmp.path().to_path_buf()),
        env: vec![],
        proxy_openai_base_url: Some(route.clone()),
    };

    qualify_codex_supervisor_opts(&opts).unwrap();

    // Debug output of SupervisorOpts must redact proxy_openai_base_url.
    let opts_debug = format!("{opts:?}");
    assert!(!opts_debug.contains(&token));
    assert!(!opts_debug.contains(route.expose_url()));
    assert!(opts_debug.contains("[REDACTED]"));

    // Spawn argv (-c config_overrides) must NEVER contain the proxy URL or token.
    let (_prog, argv) = build_app_server_spawn_command(
        &opts,
        "unix:///tmp/codex.sock",
        &ScopeMemoryLimits::default(),
        false,
    )
    .unwrap();
    for arg in &argv {
        assert!(
            !arg.contains(&token) && !arg.contains("openai_base_url"),
            "proxy URL or token leaked into spawn argv: {arg}"
        );
    }

    // ThreadLaunchConfig carries openai_base_url privately for thread/start and cold thread/resume,
    // and redacts it in Debug output.
    let thread_cfg = thread_launch_config_from_opts(&opts);
    let cfg_debug = format!("{thread_cfg:?}");
    assert!(!cfg_debug.contains(&token));
    assert!(!cfg_debug.contains(route.expose_url()));
    assert!(cfg_debug.contains("[REDACTED]"));

    let start_params = thread_start_params_with_config(
        Some(tmp.path().to_str().unwrap()),
        CodexPolicy::Autonomous,
        &thread_cfg,
    );
    assert_eq!(
        start_params["config"]["openai_base_url"],
        route.expose_url()
    );

    let resume_params = thread_resume_params_with_config(
        "thr_cold_1",
        Some(tmp.path().to_str().unwrap()),
        CodexPolicy::Autonomous,
        &thread_cfg,
    );
    assert_eq!(
        resume_params["config"]["openai_base_url"],
        route.expose_url()
    );
}

#[test]
fn supervisor_opts_refuses_shared_dir_and_conflicting_env_overrides() {
    let tmp = TempDirGuard::new("shared-refusal");
    let (_token, route) = sample_codex_route();

    let shared_opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".to_string(),
        session_dir: tmp.path().join(SHARED_APP_SERVER_DIR_NAME),
        proxy_openai_base_url: Some(route.clone()),
        ..Default::default()
    };
    assert_eq!(
        qualify_codex_supervisor_opts(&shared_opts)
            .unwrap_err()
            .code,
        ProxyErrorCode::ProxyRouteUnenforceable
    );

    for bad_env_key in ["CODEX_CONFIG", "OPENAI_BASE_URL"] {
        let env_opts = SupervisorOpts {
            codex_exe: "/usr/bin/codex".to_string(),
            session_dir: tmp.path().join("exclusive"),
            env: vec![(bad_env_key.to_string(), "http://other.local".to_string())],
            proxy_openai_base_url: Some(route.clone()),
            ..Default::default()
        };
        assert_eq!(
            qualify_codex_supervisor_opts(&env_opts).unwrap_err().code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );
    }
}

#[tokio::test]
async fn shared_app_server_start_refuses_proxy_route_before_spawn() {
    let tmp = TempDirGuard::new("shared-start");
    let (_token, route) = sample_codex_route();
    let res = CodexAppServer::start(SupervisorOpts {
        codex_exe: "/nonexistent/codex".to_string(),
        session_dir: CodexAppServer::shared_dir_for_state_dir(tmp.path()),
        codex_home: Some(PathBuf::from(tmp.path().join("codex-home"))),
        proxy_openai_base_url: Some(route),
        ..Default::default()
    })
    .await;
    match res {
        Err(err) => assert!(err.to_string().contains("proxy_route_unenforceable")),
        Ok(_) => panic!("shared app-server must refuse proxy_openai_base_url"),
    }
}

#[test]
fn loaded_thread_guard_refuses_swapping_proxy_url_and_redacts_debug() {
    let (tok_a, route_a) = sample_codex_route();
    let (tok_b, route_b) = sample_codex_route();

    // Cold thread (None loaded) permits setting or changing route URL.
    assert!(ensure_codex_loaded_thread_proxy_route_unchanged(None, None, Some(&route_a)).is_ok());

    // Loaded thread permits keeping the identical route URL.
    let guard =
        CodexLoadedThreadProxyGuard::new(Some("thr_loaded_1".into()), Some(route_a.clone()));
    let guard_debug = format!("{guard:?}");
    assert!(!guard_debug.contains(&tok_a));
    assert!(!guard_debug.contains(route_a.expose_url()));
    assert!(guard.ensure_unchanged(Some(&route_a)).is_ok());

    // Loaded thread refuses swapping A -> B, None -> A, or A -> None.
    for requested in [Some(&route_b), None] {
        let err = guard.ensure_unchanged(requested).unwrap_err();
        assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
        assert!(!err.to_string().contains(&tok_a));
        assert!(!err.to_string().contains(&tok_b));
    }
    let unloaded_guard = CodexLoadedThreadProxyGuard::new(Some("thr_loaded_2".into()), None);
    let err = unloaded_guard.ensure_unchanged(Some(&route_a)).unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
}
