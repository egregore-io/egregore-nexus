//! Regression tests for T-1709: headless Codex (`codex-acp`) `MODEL_PROVIDER=nexus_proxy`
//! wiring and safe resume preservation for legacy pre-proxy `"openai"` rollouts.

use nexus::daemon::proxy_control::codex_route::{
    detect_codex_rollout_model_provider, merge_codex_proxy_config_env,
    merge_codex_proxy_config_env_for_resume, CodexProxyEnvMode,
};
use serde_json::{json, Value};

const TEST_BASE_URL: &str = "http://127.0.0.1:41999/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";

#[test]
fn merge_codex_proxy_config_env_sets_and_replaces_model_provider_nexus_proxy() {
    let mut env = vec![
        ("MODEL_PROVIDER".to_string(), "openai".to_string()),
        (
            "OPENAI_BASE_URL".to_string(),
            "https://api.openai.com/v1".to_string(),
        ),
        (
            "CODEX_CONFIG".to_string(),
            json!({
                "model": "gpt-5.4",
                "developer_instructions": "Stay focused"
            })
            .to_string(),
        ),
    ];

    merge_codex_proxy_config_env(&mut env, TEST_BASE_URL).expect("merge must succeed");

    let providers: Vec<&str> = env
        .iter()
        .filter(|(k, _)| k == "MODEL_PROVIDER")
        .map(|(_, v)| v.as_str())
        .collect();
    assert_eq!(providers, vec!["nexus_proxy"]);

    let openai_url = env
        .iter()
        .find(|(k, _)| k == "OPENAI_BASE_URL")
        .map(|(_, v)| v.as_str());
    assert_eq!(openai_url, Some(TEST_BASE_URL));

    let cfg: Value = serde_json::from_str(
        env.iter()
            .find(|(k, _)| k == "CODEX_CONFIG")
            .map(|(_, v)| v.as_str())
            .expect("CODEX_CONFIG present"),
    )
    .expect("valid JSON");
    assert_eq!(cfg["model_provider"], "nexus_proxy");
    assert_eq!(cfg["model_providers"]["nexus_proxy"]["base_url"], TEST_BASE_URL);
    assert_eq!(cfg["model_providers"]["nexus_proxy"]["wire_api"], "responses");
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["requires_openai_auth"],
        true
    );
    assert_eq!(
        cfg["model_providers"]["nexus_proxy"]["supports_websockets"],
        false
    );
    assert_eq!(cfg["model"], "gpt-5.4");
    assert_eq!(cfg["developer_instructions"], "Stay focused");
}

#[test]
fn merge_for_resume_uses_nexus_proxy_for_new_and_nexus_proxy_threads() {
    for recorded in [None, Some("nexus_proxy")] {
        let mut env = vec![("MODEL_PROVIDER".to_string(), "stale".to_string())];
        let mode = merge_codex_proxy_config_env_for_resume(&mut env, TEST_BASE_URL, recorded)
            .expect("merge must succeed");
        assert_eq!(mode, CodexProxyEnvMode::NexusProxy);
        let provider = env
            .iter()
            .find(|(k, _)| k == "MODEL_PROVIDER")
            .map(|(_, v)| v.as_str());
        assert_eq!(provider, Some("nexus_proxy"));
    }
}

#[test]
fn merge_for_resume_pins_legacy_openai_provider_to_avoid_resume_rejection() {
    let mut env = vec![
        ("MODEL_PROVIDER".to_string(), "nexus_proxy".to_string()),
        (
            "CODEX_CONFIG".to_string(),
            json!({
                "model": "gpt-5.4",
                "mcp_servers": { "nexus-bus": { "url": "http://127.0.0.1:4100/mcp" } }
            })
            .to_string(),
        ),
    ];

    let mode = merge_codex_proxy_config_env_for_resume(&mut env, TEST_BASE_URL, Some("openai"))
        .expect("legacy pin merge must succeed");
    assert_eq!(
        mode,
        CodexProxyEnvMode::LegacyProviderPinned {
            recorded_provider: "openai".to_string()
        }
    );

    let provider = env
        .iter()
        .find(|(k, _)| k == "MODEL_PROVIDER")
        .map(|(_, v)| v.as_str());
    assert_eq!(provider, Some("openai"));

    let openai_url = env
        .iter()
        .find(|(k, _)| k == "OPENAI_BASE_URL")
        .map(|(_, v)| v.as_str());
    assert_eq!(
        openai_url, None,
        "legacy openai provider uses WebSockets and must stay direct instead of routing to nexus-proxy (T-1751)"
    );

    let cfg: Value = serde_json::from_str(
        env.iter()
            .find(|(k, _)| k == "CODEX_CONFIG")
            .map(|(_, v)| v.as_str())
            .expect("CODEX_CONFIG present"),
    )
    .expect("valid JSON");
    assert!(
        cfg.get("model_provider").is_none(),
        "must not force model_provider=nexus_proxy when resuming a legacy openai thread"
    );
    assert!(
        cfg.get("openai_base_url").is_none(),
        "must not set openai_base_url to nexus-proxy on legacy openai thread (T-1751)"
    );
    assert_eq!(cfg["model"], "gpt-5.4");
    assert_eq!(
        cfg["mcp_servers"]["nexus-bus"]["url"],
        "http://127.0.0.1:4100/mcp"
    );
}

#[test]
fn detect_codex_rollout_model_provider_reads_session_meta_from_codex_home() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sessions_dir = dir.path().join("sessions/2026/12/17");
    std::fs::create_dir_all(&sessions_dir).expect("mkdir sessions");

    let legacy_tid = "01a273a1-f10c-7be0-a26e-474f5f489454";
    std::fs::write(
        sessions_dir.join(format!("rollout-2026-12-17T09-00-00-{legacy_tid}.jsonl")),
        format!(
            "{}\n{}\n",
            json!({
                "timestamp": "2026-12-17T09:00:00Z",
                "type": "session_meta",
                "payload": {
                    "id": legacy_tid,
                    "model_provider": "openai"
                }
            }),
            json!({"type": "turn_context", "payload": {"model": "gpt-5.4"}})
        ),
    )
    .expect("write legacy rollout");

    let proxy_tid = "01a281ac-6a1e-72d1-b6f6-d18d88a7aeda";
    std::fs::write(
        sessions_dir.join(format!("rollout-2026-12-17T09-30-00-{proxy_tid}.jsonl")),
        format!(
            "{}\n",
            json!({
                "timestamp": "2026-12-17T09:30:00Z",
                "type": "session_meta",
                "payload": {
                    "id": proxy_tid,
                    "model_provider": "nexus_proxy"
                }
            })
        ),
    )
    .expect("write proxy rollout");

    let malformed_tid = "01a281ac-0000-0000-0000-000000000000";
    std::fs::write(
        sessions_dir.join(format!(
            "rollout-2026-12-17T09-31-00-{malformed_tid}.jsonl"
        )),
        "not-json\n",
    )
    .expect("write malformed rollout");

    let env = vec![(
        "CODEX_HOME".to_string(),
        dir.path().to_string_lossy().to_string(),
    )];
    assert_eq!(
        detect_codex_rollout_model_provider(&env, legacy_tid).as_deref(),
        Some("openai")
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, proxy_tid).as_deref(),
        Some("nexus_proxy")
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, malformed_tid),
        None
    );
    assert_eq!(
        detect_codex_rollout_model_provider(&env, "nonexistent-thread-id"),
        None
    );
}
