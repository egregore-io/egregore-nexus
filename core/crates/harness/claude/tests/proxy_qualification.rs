use std::path::{Path, PathBuf};

use nexus_common::{compose_proxy_route_url, new_proxy_route_token, RedactedProxyUrl};
use nexus_contracts::{ProxyErrorCode, ProxyRouteSuffix};
use nexus_harness_claude::{
    apply_claude_proxy_env, qualify_claude_proxy_launch, ClaudeProxyLaunchContext,
    ANTHROPIC_BASE_URL_ENV,
};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-claude-proxy-test-{label}-{}-{}",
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

fn sample_route() -> RedactedProxyUrl {
    let token = new_proxy_route_token();
    compose_proxy_route_url("http://127.0.0.1:4100", &token, ProxyRouteSuffix::Claude).unwrap()
}

#[test]
fn clean_launch_with_unrelated_native_auth_config_qualifies_and_injects_env_only() {
    let tmp = TempDirGuard::new("clean");
    let home = tmp.path().join("home");
    let cwd = tmp.path().join("proj");
    std::fs::create_dir_all(home.join(".claude")).unwrap();
    std::fs::create_dir_all(cwd.join(".claude")).unwrap();

    // Unrelated native auth settings & apiKeyHelper must be preserved and NOT cause refusal.
    std::fs::write(
        home.join(".claude/settings.json"),
        r#"{
            "apiKeyHelper": "/usr/local/bin/get-anthropic-key",
            "model": "claude-sonnet-4-5",
            "env": {
                "ANTHROPIC_API_KEY": "sk-ant-native-secret-do-not-log",
                "CLAUDE_CODE_USE_BEDROCK": "0"
            }
        }"#,
    )
    .unwrap();
    std::fs::write(
        cwd.join(".claude/settings.local.json"),
        r#"{
            "permissions": { "allow": ["Read"] },
            "env": { "CUSTOM_NON_GATEWAY_FLAG": "1" }
        }"#,
    )
    .unwrap();

    let route = sample_route();
    let env = vec![
        (
            "ANTHROPIC_API_KEY".to_string(),
            "sk-ant-env-secret".to_string(),
        ),
        (
            "ANTHROPIC_AUTH_TOKEN".to_string(),
            "oauth-secret".to_string(),
        ),
    ];
    let ctx = ClaudeProxyLaunchContext {
        env: &env,
        cwd: Some(&cwd),
        claude_config_dir: None,
        home_dir: Some(&home),
        expected_route: &route,
    };
    assert!(!format!("{ctx:?}").contains(route.expose_url()));

    let receipt = qualify_claude_proxy_launch(&ctx).expect("clean auth config should qualify");
    assert_eq!(receipt.inspected_settings_paths.len(), 3);
    assert_eq!(receipt.active_settings_paths.len(), 2);

    let mut child_env = env.clone();
    child_env.push((
        ANTHROPIC_BASE_URL_ENV.to_string(),
        "http://stale.example".to_string(),
    ));
    apply_claude_proxy_env(&mut child_env, &route);
    assert_eq!(
        child_env
            .iter()
            .filter(|(k, _)| k == ANTHROPIC_BASE_URL_ENV)
            .count(),
        1
    );
    assert_eq!(
        child_env
            .iter()
            .find(|(k, _)| k == ANTHROPIC_BASE_URL_ENV)
            .map(|(_, v)| v.as_str()),
        Some(route.expose_url())
    );
    // Native auth env vars preserved unchanged.
    assert!(child_env
        .iter()
        .any(|(k, v)| k == "ANTHROPIC_API_KEY" && v == "sk-ant-env-secret"));
}

#[test]
fn conflicting_env_or_gateway_override_refuses_without_leaking_secrets() {
    let tmp = TempDirGuard::new("env-conflict");
    let route = sample_route();

    let conflict_env = vec![(
        ANTHROPIC_BASE_URL_ENV.to_string(),
        "https://gateway.internal.example/secret-token".to_string(),
    )];
    let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
        env: &conflict_env,
        cwd: Some(tmp.path()),
        claude_config_dir: None,
        home_dir: Some(tmp.path()),
        expected_route: &route,
    })
    .unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
    assert!(!err.to_string().contains("secret-token"));
    assert!(!err.to_string().contains(route.expose_url()));

    for (key, val) in [
        ("CLAUDE_CODE_USE_BEDROCK", "1"),
        ("CLAUDE_CODE_USE_VERTEX", "true"),
        ("CLAUDE_CODE_USE_FOUNDRY", "yes"),
        ("ANTHROPIC_VERTEX_BASE_URL", "https://vertex.example"),
        ("ANTHROPIC_BEDROCK_BASE_URL", "https://bedrock.example"),
        ("ANTHROPIC_FOUNDRY_BASE_URL", "https://foundry.example"),
    ] {
        let env = vec![(key.to_string(), val.to_string())];
        let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
            env: &env,
            cwd: None,
            claude_config_dir: None,
            home_dir: None,
            expected_route: &route,
        })
        .unwrap_err();
        assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
    }
}

#[test]
fn claude_config_dir_and_project_settings_overrides_and_malformed_files_fail_closed() {
    let tmp = TempDirGuard::new("settings-conflict");
    let config_dir = tmp.path().join("custom-claude");
    let cwd = tmp.path().join("workspace");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(cwd.join(".claude")).unwrap();

    let route = sample_route();

    // 1. $CLAUDE_CONFIG_DIR/settings.json overriding ANTHROPIC_BASE_URL refuses.
    std::fs::write(
        config_dir.join("settings.json"),
        r#"{ "env": { "ANTHROPIC_BASE_URL": "https://corp-gateway.local/secret123" } }"#,
    )
    .unwrap();
    let env = vec![(
        "CLAUDE_CONFIG_DIR".to_string(),
        config_dir.to_string_lossy().into_owned(),
    )];
    let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
        env: &env,
        cwd: Some(&cwd),
        claude_config_dir: None,
        home_dir: Some(tmp.path()),
        expected_route: &route,
    })
    .unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
    assert!(!err.to_string().contains("secret123"));

    // Clear user override; now test project .claude/settings.local.json override.
    std::fs::write(config_dir.join("settings.json"), r#"{}"#).unwrap();
    std::fs::write(
        cwd.join(".claude/settings.local.json"),
        r#"{ "env": { "CLAUDE_CODE_USE_VERTEX": "1" } }"#,
    )
    .unwrap();
    let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
        env: &env,
        cwd: Some(&cwd),
        claude_config_dir: None,
        home_dir: Some(tmp.path()),
        expected_route: &route,
    })
    .unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);

    // 2. Malformed JSON in settings.json fails closed.
    std::fs::remove_file(cwd.join(".claude/settings.local.json")).unwrap();
    std::fs::write(cwd.join(".claude/settings.json"), "{not-valid-json").unwrap();
    let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
        env: &env,
        cwd: Some(&cwd),
        claude_config_dir: None,
        home_dir: Some(tmp.path()),
        expected_route: &route,
    })
    .unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);

    // 3. Unreadable settings path (e.g. directory where settings.json is expected) fails closed.
    std::fs::remove_file(cwd.join(".claude/settings.json")).unwrap();
    std::fs::create_dir_all(cwd.join(".claude/settings.json")).unwrap();
    let err = qualify_claude_proxy_launch(&ClaudeProxyLaunchContext {
        env: &env,
        cwd: Some(&cwd),
        claude_config_dir: None,
        home_dir: Some(tmp.path()),
        expected_route: &route,
    })
    .unwrap_err();
    assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
}
