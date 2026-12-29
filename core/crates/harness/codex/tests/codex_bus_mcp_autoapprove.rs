//! Nexus must auto-approve its OWN built-in `nexus-bus` MCP tools for Codex
//! (`tools.<tool>.approval_mode = "approve"`) in both headed (`-c` TOML overrides) and
//! headless ACP (`CODEX_CONFIG` JSON), and NEVER auto-approve any other MCP server.

use std::collections::BTreeMap;

use nexus_agent::adapter::engine::LaunchCtx;
use nexus_common::McpHubLaunchConfig;
use nexus_contracts::{LaunchConfig, LaunchMcpServerSpec};
use nexus_harness_codex::{
    app_server::thread_launch_config_from_opts, codex_mcp_hub_config_overrides_for_config,
    headed_cli_args_with_identity, headed_pty_args_with_identity, BusMcp, CodexAdapter,
    CodexConfiguredMcpServers, SupervisorOpts,
};

const BUS_TOOLS: &[&str] = &[
    "dm", "post", "reply", "publish", "members", "rename", "threads", "history", "read", "search",
    "inbox",
];

fn sample_hub() -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:4102/mcp".into(),
        token: "tok_test_bus_autoapprove".into(),
        suppressed_servers: vec!["playwright".into()],
        auto_approve_tools: Vec::new(),
    }
}

#[test]
fn codex_acp_auto_approves_only_nexus_bus_tools_in_codex_config() {
    let mut extra_mcp = BTreeMap::new();
    extra_mcp.insert(
        "other-server".to_string(),
        LaunchMcpServerSpec::Http {
            url: "http://127.0.0.1:9999/mcp".into(),
            headers: BTreeMap::new(),
        },
    );
    let ctx = LaunchCtx {
        mcp_hub: Some(sample_hub()),
        launch_config: Some(LaunchConfig {
            version: 1,
            mcp_servers: extra_mcp,
            hub_grants: Vec::new(),
            skills: Vec::new(),
            settings: None,
            instructions: None,
        }),
        ..LaunchCtx::default()
    };

    let adapter = CodexAdapter::new(ctx);
    let raw_cfg = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG must be set on CodexAdapter");
    let cfg: serde_json::Value = serde_json::from_str(raw_cfg).expect("valid CODEX_CONFIG JSON");

    let bus_tools = cfg["mcp_servers"]["nexus-bus"]["tools"]
        .as_object()
        .expect("mcp_servers.nexus-bus.tools must be populated");
    for tool in BUS_TOOLS {
        assert_eq!(
            bus_tools
                .get(*tool)
                .and_then(|v| v.get("approval_mode"))
                .and_then(|v| v.as_str()),
            Some("approve"),
            "nexus-bus tool `{tool}` must be auto-approved in CODEX_CONFIG"
        );
    }
    assert_eq!(
        bus_tools.len(),
        BUS_TOOLS.len(),
        "only the 11 built-in nexus-bus tools should be auto-approved"
    );

    // Other MCP servers MUST NEVER receive auto-approval.
    assert!(
        cfg["mcp_servers"]["other-server"].get("tools").is_none(),
        "non-nexus-bus MCP server must never be auto-approved: {}",
        cfg["mcp_servers"]["other-server"]
    );
}

#[test]
fn codex_headed_overrides_auto_approve_only_nexus_bus_tools() {
    let overrides = codex_mcp_hub_config_overrides_for_config(
        &sample_hub(),
        &CodexConfiguredMcpServers::default(),
    );
    let bus_override = overrides
        .iter()
        .find(|arg| arg.starts_with("mcp_servers.nexus-bus="))
        .expect("nexus-bus override must be present");

    let parsed: toml::Value = toml::from_str(bus_override).expect("override must be valid TOML");
    let tools = parsed["mcp_servers"]["nexus-bus"]["tools"]
        .as_table()
        .expect("mcp_servers.nexus-bus.tools must be a TOML table");
    for tool in BUS_TOOLS {
        assert_eq!(
            tools
                .get(*tool)
                .and_then(|v| v.get("approval_mode"))
                .and_then(|v| v.as_str()),
            Some("approve"),
            "headed override must auto-approve nexus-bus tool `{tool}`"
        );
    }
    assert_eq!(tools.len(), BUS_TOOLS.len());

    // Legacy stdio headed args must also include nexus-bus tool auto-approval.
    let pty_args =
        headed_pty_args_with_identity("bravo", "default", "/usr/bin/nexus", "ck", "codex");
    let pty_joined = pty_args.join(" ");
    assert!(
        pty_joined.contains(r#"dm = { approval_mode = "approve" }"#),
        "headed_pty_args_with_identity must auto-approve nexus-bus tools: {pty_joined}"
    );
    let cli_args =
        headed_cli_args_with_identity("bravo", "default", "/usr/bin/nexus", "ck", "codex");
    let cli_joined = cli_args.join(" ");
    assert!(
        cli_joined.contains(r#"dm = { approval_mode = "approve" }"#),
        "headed_cli_args_with_identity must auto-approve nexus-bus tools: {cli_joined}"
    );
}

#[test]
fn codex_fallback_hub_entry_and_thread_launch_config_auto_approve_only_nexus_bus_tools() {
    // When legacy file-backed stdio `nexus-bus` exists, Hub falls back to `nexus-hub`.
    // The fallback Hub entry must receive the 11 nexus-bus tool approvals while `nexus-bus`
    // is only disabled (`enabled=false`).
    let mut configured = CodexConfiguredMcpServers::default();
    configured.names.insert("nexus-bus".into());
    configured.stdio_names.insert("nexus-bus".into());
    let overrides = codex_mcp_hub_config_overrides_for_config(&sample_hub(), &configured);
    assert!(
        overrides
            .iter()
            .any(|o| o == "mcp_servers.nexus-bus.enabled=false"),
        "legacy stdio nexus-bus must be disabled: {overrides:?}"
    );
    let hub_override = overrides
        .iter()
        .find(|o| o.starts_with("mcp_servers.nexus-hub="))
        .expect("fallback nexus-hub override must be present");
    let parsed: toml::Value = toml::from_str(hub_override).expect("valid TOML");
    let tools = parsed["mcp_servers"]["nexus-hub"]["tools"]
        .as_table()
        .expect("fallback nexus-hub must auto-approve built-in nexus-bus tools");
    for tool in BUS_TOOLS {
        assert_eq!(
            tools
                .get(*tool)
                .and_then(|v| v.get("approval_mode"))
                .and_then(|v| v.as_str()),
            Some("approve"),
            "fallback hub override must auto-approve `{tool}`"
        );
    }
    assert_eq!(tools.len(), BUS_TOOLS.len());

    // App-server per-thread launch config for legacy BusMcp must also auto-approve the 11 tools.
    let opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".into(),
        session_dir: std::path::PathBuf::from("/tmp/codex-bus-mcp-autoapprove-test"),
        codex_home: None,
        model: None,
        bus_mcp: Some(BusMcp {
            command: "/usr/bin/nexus".into(),
            args: vec!["mcp".into(), "--as".into(), "bravo".into()],
        }),
        mcp_hub: None,
        cwd: None,
        env: Vec::new(),
    };
    let launch_cfg = thread_launch_config_from_opts(&opts);
    let cfg_val = launch_cfg
        .config
        .expect("thread_launch_config_from_opts must populate config");
    let thread_tools = cfg_val["mcp_servers"]["nexus-bus"]["tools"]
        .as_object()
        .expect("thread launch config must include mcp_servers.nexus-bus.tools");
    for tool in BUS_TOOLS {
        assert_eq!(
            thread_tools
                .get(*tool)
                .and_then(|v| v.get("approval_mode"))
                .and_then(|v| v.as_str()),
            Some("approve"),
            "thread launch config must auto-approve `{tool}`"
        );
    }
    assert_eq!(thread_tools.len(), BUS_TOOLS.len());
}
