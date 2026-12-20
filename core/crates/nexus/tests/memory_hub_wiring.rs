//! Harness-level MCP Hub wiring & discoverability tests for T-1076:
//! - Codex headed (`-c` TOML overrides) & headless ACP (`CODEX_CONFIG` JSON) auto-approve
//!   `memory__search` and `memory__get` on Nexus's own MCP Hub entry without widening legacy
//!   stdio `nexus mcp` or third-party/Playwright MCP servers.
//! - Antigravity headed MCP Hub permissions (`mcp(<server>/*)`) allow `memory__search` / `memory__get`.
//! - All 5 harness skills (Codex, Claude, Antigravity, OpenCode, Hermes) + shared fallback skill
//!   document `memory__search` and `memory__get`.

use serde_json::{json, Value};

use nexus_agent::adapter::engine::LaunchCtx;
use nexus_agent::adapter::hermes::skill as hermes_skill;
use nexus_agent::adapter::opencode::skill as opencode_skill;
use nexus_agent::adapter::skill as shared_skill;
use nexus_common::{McpHubLaunchConfig, MCP_HUB_ENTRY_NAME, NEXUS_MCP_TOKEN_ENV};
use nexus_harness_antigravity::native::bridge::{
    mcp_hub_server_name_for_session, session_settings_with_mcp_hub_permissions,
    SKILL_MD as AGY_SKILL_MD,
};
use nexus_harness_claude::skill::SKILL_MD as CLAUDE_SKILL_MD;
use nexus_harness_codex::app_server::supervisor::{
    codex_mcp_hub_config_overrides_for_paths, nexus_bus_tools_approval_json,
    nexus_bus_tools_approval_toml, nexus_hub_tools_approval_json,
    nexus_hub_tools_approval_json_for, nexus_hub_tools_approval_toml,
    nexus_hub_tools_approval_toml_for, NEXUS_BUS_AUTO_APPROVE_TOOLS,
    NEXUS_HUB_AUTO_APPROVE_TOOLS,
};
use nexus_harness_codex::headed::headed_cli_args_with_identity;
use nexus_harness_codex::skill::SKILL_MD as CODEX_SKILL_MD;
use nexus_harness_codex::CodexAdapter;

fn sample_hub() -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:4102/mcp".to_string(),
        token: "nxmcp_t1076_secret_token".to_string(),
        suppressed_servers: vec![
            "nexus-bus".to_string(),
            "nexus_bus".to_string(),
            "memory".to_string(),
            "playwright".to_string(),
        ],
        auto_approve_tools: vec!["memory__search".to_string(), "memory__get".to_string()],
    }
}

#[test]
fn codex_mcp_hub_auto_approves_dynamic_plugin_tools_without_hardcoding_memory_in_core() {
    // Zero-plugin baseline: core static list contains ONLY the 11 built-in bus tools.
    assert_eq!(NEXUS_HUB_AUTO_APPROVE_TOOLS, NEXUS_BUS_AUTO_APPROVE_TOOLS);
    let base_hub_json = nexus_hub_tools_approval_json();
    let base_hub_toml = nexus_hub_tools_approval_toml();
    assert!(base_hub_json.get("memory__search").is_none());
    assert!(base_hub_json.get("memory__get").is_none());
    assert!(!base_hub_toml.contains("memory__search"));

    // Dynamic read-only plugin tools flow through McpHubLaunchConfig::auto_approve_tools.
    let dynamic_tools = vec!["memory__search".to_string(), "memory__get".to_string()];
    let hub_json = nexus_hub_tools_approval_json_for(&dynamic_tools);
    let bus_json = nexus_bus_tools_approval_json();
    for tool in &dynamic_tools {
        assert_eq!(hub_json[tool], json!({ "approval_mode": "approve" }));
        assert!(
            bus_json.get(tool).is_none(),
            "legacy stdio nexus mcp must not claim plugin tool {tool}"
        );
    }
    assert!(
        hub_json.get("playwright__browser_navigate").is_none(),
        "Playwright tools must never be auto-approved"
    );

    let hub_toml = nexus_hub_tools_approval_toml_for(&dynamic_tools);
    let bus_toml = nexus_bus_tools_approval_toml();
    assert!(hub_toml.contains("memory__search = { approval_mode = \"approve\" }"));
    assert!(hub_toml.contains("memory__get = { approval_mode = \"approve\" }"));
    assert!(!bus_toml.contains("memory__search"));

    // Headed Codex `-c` overrides include dynamically granted plugin tools on the Hub server.
    let dir = tempfile::tempdir().unwrap();
    let hub = sample_hub();
    let overrides = codex_mcp_hub_config_overrides_for_paths(&hub, Some(dir.path()), None);
    let hub_override = overrides
        .iter()
        .find(|arg| arg.starts_with("mcp_servers.nexus-bus="))
        .expect("Codex MCP Hub override present");
    assert!(hub_override.contains("memory__search = { approval_mode = \"approve\" }"));
    assert!(hub_override.contains("memory__get = { approval_mode = \"approve\" }"));
    assert!(
        !overrides
            .iter()
            .any(|arg| arg.contains("mcp_servers.memory.enabled=false")),
        "unconfigured dynamic provider must not emit transportless Codex table"
    );

    // Headless Codex ACP (`CODEX_CONFIG`) also auto-approves memory__search & memory__get.
    let fake_bin = dir.path().join("fake-codex");
    std::fs::write(&fake_bin, "#!/bin/sh\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        bus_name: Some("kernel".into()),
        bus_project: Some("Nexus".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("CODEX_PATH".into(), fake_bin.to_string_lossy().into_owned()),
            (
                "CODEX_HOME".into(),
                dir.path().to_string_lossy().into_owned(),
            ),
        ],
        ..Default::default()
    });
    let cfg_raw = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG present");
    let cfg: Value = serde_json::from_str(cfg_raw).unwrap();
    assert_eq!(
        cfg["mcp_servers"][MCP_HUB_ENTRY_NAME]["bearer_token_env_var"],
        NEXUS_MCP_TOKEN_ENV
    );
    assert_eq!(
        cfg["mcp_servers"][MCP_HUB_ENTRY_NAME]["tools"]["memory__search"],
        json!({ "approval_mode": "approve" })
    );
    assert_eq!(
        cfg["mcp_servers"][MCP_HUB_ENTRY_NAME]["tools"]["memory__get"],
        json!({ "approval_mode": "approve" })
    );

    // Legacy stdio Codex fallback keeps strictly the 11 bus tools.
    let legacy_args =
        headed_cli_args_with_identity("kernel", "Nexus", "/usr/bin/nexus", "ck", "codex");
    assert!(legacy_args
        .iter()
        .any(|a| a.contains("dm = { approval_mode = \"approve\" }")));
    assert!(!legacy_args.iter().any(|a| a.contains("memory__search")));
}

#[test]
fn core_harness_skills_have_zero_hardcoded_memory_tools_and_antigravity_allows_hub_tools() {
    for (label, skill_md) in [
        ("codex", CODEX_SKILL_MD),
        ("claude", CLAUDE_SKILL_MD),
        ("antigravity", AGY_SKILL_MD),
        ("opencode", opencode_skill::SKILL_MD),
        ("hermes", hermes_skill::SKILL_MD),
        ("shared", shared_skill::SKILL_MD),
    ] {
        assert!(
            !skill_md.contains("memory__search"),
            "{label} core skill must not hardcode memory__search (T-1869)"
        );
        assert!(
            !skill_md.contains("memory__get"),
            "{label} core skill must not hardcode memory__get (T-1869)"
        );
    }

    // Antigravity headed permissions allow all Hub tools (`mcp(<server>/*)`), covering memory__*.
    let hub = sample_hub();
    let settings = session_settings_with_mcp_hub_permissions(
        "/tmp/workspace",
        &[],
        None,
        Some("s_t1076_agy_test"),
        Some(&hub),
    );
    let server = mcp_hub_server_name_for_session("s_t1076_agy_test");
    let allow = settings["permissions"]["allow"]
        .as_array()
        .expect("allow rules present");
    assert!(
        allow
            .iter()
            .any(|v| v.as_str() == Some(&format!("mcp({server}/*)"))),
        "Antigravity MCP Hub session must allow all Hub tools including memory__search/memory__get"
    );
}
