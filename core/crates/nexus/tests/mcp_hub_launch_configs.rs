//! Comprehensive launch-config tests for MCP Hub Slice 2C/2F across ALL 5 harnesses
//! (Claude, Codex, Antigravity, OpenCode, Hermes) in both headed and headless ACP modes,
//! verifying single `"nexus-bus"` entry injection, launch-local duplicate suppression without
//! clobbering user non-hub MCP servers, `0600` secret-file hygiene, zero tokens in `argv`,
//! untouched global user configs, and legacy `nexus-bus` fallback when `mcp_hub` is `None`.

use std::path::Path;

use agent_client_protocol::schema::v1::McpServer as SchemaMcpServer;
use nexus::daemon::pty_supervisor::{
    append_antigravity_settings_arg, opencode_plugin_env_with_mcp_hub,
    resolve_headed_antigravity_settings_override,
};
use nexus_agent::adapter::engine::{
    build_load_session_request_for_capabilities, build_new_session_request_for_capabilities,
    build_resume_session_request_for_capabilities, bus_mcp_servers_for_capabilities, LaunchCtx,
};
use nexus_agent::adapter::hermes::skill::{
    link_source_hermes_state_and_auth, write_isolated_hermes_acp_config,
};
use nexus_agent::adapter::hermes::HermesAdapter;
use nexus_agent::adapter::opencode::OpenCodeAdapter;
use nexus_agent::write_opencode_mcp_config;
use nexus_agent::Adapter as _;
use nexus_common::{
    McpHubLaunchConfig, NexusError, ScopeMemoryLimits, MCP_HUB_ENTRY_NAME,
    NEXUS_MCP_SUPPRESSED_SERVERS_ENV, NEXUS_MCP_TOKEN_ENV, NEXUS_MCP_URL_ENV,
};
use nexus_contracts::SessionId;
use nexus_harness_antigravity::native::bridge::{
    mcp_hub_server_name_for_session, plugin_name_for_session,
    session_settings_with_mcp_hub_permissions,
    write_launch_bridge_with_custom_settings_and_mcp_hub,
    write_launch_bridge_with_user_settings_and_mcp_hub, AntigravityNativeBridgePaths,
};
use nexus_harness_antigravity::AntigravityAdapter;
use nexus_harness_claude::headed::{
    headed_cli_args_with_mcp_hub, headed_pty_args_with_identity, headed_pty_args_with_mcp_hub,
};
use nexus_harness_claude::native::bridge::{
    launch_settings_with_mcp_hub_and_statusline, write_launch_settings_with_mcp_hub_in_cwd,
    ClaudeNativeBridgePaths,
};
use nexus_harness_claude::ClaudeAdapter;
use nexus_harness_codex::app_server::supervisor::{
    build_app_server_spawn_command, codex_mcp_hub_config_overrides_for_paths,
    nexus_hub_tools_approval_json, nexus_hub_tools_approval_toml, BusMcp, SupervisorOpts,
};
use nexus_harness_codex::headed::{
    headed_cli_args_with_mcp_hub as codex_cli_args_with_mcp_hub,
    headed_pty_args_with_mcp_hub as codex_pty_args_with_mcp_hub,
};
use nexus_harness_codex::CodexAdapter;
use nexus_harness_hermes::gateway_profile::{
    write_hermes_gateway_profile_with_mcp_hub, HermesGatewayProfile,
};

fn sample_hub() -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:4102/mcp".to_string(),
        token: "nxmcp_secret_token_do_not_put_in_argv_999".to_string(),
        suppressed_servers: vec![
            // Canonical `"nexus-bus"` must never suppress itself even if listed.
            "nexus-bus".to_string(),
            "nexus_bus".to_string(),
            "playwright".to_string(),
            "playwright-mcp".to_string(),
            "custom.dotted-server".to_string(),
        ],
        auto_approve_tools: Vec::new(),
    }
}

fn assert_no_token_in_args(args: &[String], token: &str) {
    for arg in args {
        assert!(
            !arg.contains(token),
            "bearer token must never appear in argv, found in {arg:?}"
        );
    }
}

#[cfg(unix)]
fn file_mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn claude_headed_uses_private_mcp_config_and_suppresses_without_strict_flag() {
    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("state");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_global_claude_json = dir.path().join("global-claude.json");
    let global_before = r#"{"mcpServers":{"playwright":{"command":"npx"}}}"#;
    std::fs::write(&fake_global_claude_json, global_before).unwrap();

    let hub = sample_hub();
    assert_eq!(MCP_HUB_ENTRY_NAME, "nexus-bus");
    assert_eq!(
        hub.suppressed_servers_for_launch(),
        vec![
            "custom.dotted-server",
            "nexus_bus",
            "playwright",
            "playwright-mcp"
        ]
    );
    let sid = SessionId("s_claude_hub".into());
    let paths = ClaudeNativeBridgePaths::new(&state_root, &sid);
    let settings = write_launch_settings_with_mcp_hub_in_cwd(
        &paths,
        "alpha",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "claude",
        Some(&cwd),
        Some(&hub),
    )
    .unwrap();

    // settings.json must NOT emit duplicate mcpServers when mcp_hub is active, and must
    // suppress duplicates via deniedMcpServers / disabledMcpjsonServers / enabledPlugins.
    assert!(
        settings.get("mcpServers").is_none(),
        "settings.json must omit mcpServers when mcp_hub is active: {settings}"
    );
    assert_eq!(
        settings["deniedMcpServers"],
        serde_json::json!([
            { "serverName": "custom.dotted-server" },
            { "serverName": "nexus_bus" },
            { "serverName": "playwright" },
            { "serverName": "playwright-mcp" }
        ])
    );
    assert!(
        settings["deniedMcpServers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v.is_object()
                && v.get("serverName").and_then(|s| s.as_str()) != Some("nexus-bus")),
        "deniedMcpServers entries must be objects and never deny nexus-bus"
    );
    assert_eq!(
        settings["disabledMcpjsonServers"],
        serde_json::json!([
            "nexus-bus",
            "custom.dotted-server",
            "nexus_bus",
            "playwright",
            "playwright-mcp"
        ])
    );
    assert_eq!(
        settings["enabledPlugins"],
        serde_json::json!({ "playwright@claude-plugins-official": false })
    );
    let disk_settings: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&paths.settings_path).unwrap()).unwrap();
    assert!(disk_settings.get("mcpServers").is_none());
    assert_eq!(
        disk_settings["deniedMcpServers"],
        settings["deniedMcpServers"]
    );
    assert_eq!(
        disk_settings["disabledMcpjsonServers"],
        settings["disabledMcpjsonServers"]
    );
    assert_eq!(disk_settings["enabledPlugins"], settings["enabledPlugins"]);

    // mcp-config.json must exist with 0600 permissions and strictly 1 `nexus-bus` HTTP entry.
    let mcp_path = paths.mcp_config_path();
    assert!(mcp_path.is_file());
    #[cfg(unix)]
    assert_eq!(file_mode(&mcp_path), 0o600, "mcp-config.json must be 0600");

    let mcp_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&mcp_path).unwrap()).unwrap();
    let servers = mcp_json["mcpServers"].as_object().unwrap();
    assert_eq!(servers.len(), 1);
    assert!(servers.contains_key(MCP_HUB_ENTRY_NAME));
    assert_eq!(servers[MCP_HUB_ENTRY_NAME]["type"], "http");
    assert_eq!(servers[MCP_HUB_ENTRY_NAME]["url"], hub.hub_url);
    assert_eq!(
        servers[MCP_HUB_ENTRY_NAME]["headers"]["Authorization"],
        format!("Bearer {}", hub.token)
    );

    // Grants Slice 2b (virtual Hub router): Nexus-launched Claude passes --mcp-config <file>
    // WITH --strict-mcp-config (Hub-only overlay, never touching user ~/.claude.json or .mcp.json)
    // and zero tokens in argv.
    let pty_args = headed_pty_args_with_mcp_hub(&mcp_path);
    assert!(pty_args
        .windows(2)
        .any(|w| w[0] == "--mcp-config" && w[1] == mcp_path.to_string_lossy()));
    assert!(pty_args.iter().any(|a| a == "--strict-mcp-config"));
    assert!(pty_args
        .windows(2)
        .any(|w| w[0] == "--permission-mode" && w[1] == "bypassPermissions"));
    assert_no_token_in_args(&pty_args, &hub.token);

    let cli_args = headed_cli_args_with_mcp_hub(&mcp_path);
    assert_eq!(
        cli_args,
        vec![
            "--mcp-config".to_string(),
            mcp_path.to_string_lossy().into_owned(),
            "--strict-mcp-config".to_string(),
        ]
    );
    assert_no_token_in_args(&cli_args, &hub.token);

    assert_eq!(
        std::fs::read_to_string(&fake_global_claude_json).unwrap(),
        global_before
    );
}

#[tokio::test]
async fn shared_codex_app_server_refuses_a_per_agent_hub_token() {
    let dir = tempfile::tempdir().unwrap();
    let result = nexus_harness_codex::CodexAppServer::start(SupervisorOpts {
        session_dir: nexus_harness_codex::CodexAppServer::shared_dir_for_state_dir(dir.path()),
        codex_home: Some(dir.path().join("codex-home")),
        mcp_hub: Some(sample_hub()),
        ..Default::default()
    })
    .await;
    assert!(matches!(
        result,
        Err(nexus_harness_codex::CodexRpcError::Connect(message))
            if message.contains("requires a dedicated Codex app-server")
    ));
    assert!(!dir.path().join("codex-home").exists());
}

#[test]
fn codex_headed_app_server_and_pty_args_emit_inline_nexus_bus_and_suppress_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let session_dir = dir.path().join("codex-session");
    std::fs::create_dir_all(&session_dir).unwrap();
    let fake_global_codex = dir.path().join("config.toml");
    let global_before = "[mcp_servers.playwright]\ncommand = \"npx\"\n";
    std::fs::write(&fake_global_codex, global_before).unwrap();

    let hub = sample_hub();
    // Only configured suppressed servers (here `playwright`) get `.enabled=false`; unconfigured
    // servers like dynamic providers or `nexus_bus` must NOT emit bare `.enabled=false` because
    // codex-cli rejects transportless `[mcp_servers.<name>]` tables with `invalid transport`.
    let overrides = codex_mcp_hub_config_overrides_for_paths(&hub, Some(dir.path()), None);
    let tools_toml = nexus_hub_tools_approval_toml();
    assert_eq!(
        overrides,
        vec![
            format!(
                r#"mcp_servers.nexus-bus={{ url = "http://127.0.0.1:4102/mcp", bearer_token_env_var = "NEXUS_MCP_TOKEN", tools = {tools_toml} }}"#
            ),
            r#"mcp_servers.playwright.enabled=false"#.to_string(),
            r#"plugins."playwright@claude-plugins-official".enabled=false"#.to_string(),
        ]
    );

    let opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".into(),
        session_dir,
        codex_home: Some(dir.path().to_path_buf()),
        model: None,
        bus_mcp: None,
        mcp_hub: Some(hub.clone()),
        cwd: Some(dir.path().to_path_buf()),
        env: vec![(NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone())],
    };
    let (_prog, app_server_args) = build_app_server_spawn_command(
        &opts,
        "unix:///tmp/codex.sock",
        &ScopeMemoryLimits::default(),
        false,
    )
    .unwrap();
    assert_no_token_in_args(&app_server_args, &hub.token);
    assert!(
        !app_server_args
            .iter()
            .any(|a| a.contains("mcp_servers.nexus-bus.command")
                || a.contains("mcp_servers.nexus-bus.args")
                || a.contains("mcp_servers.nexus-bus.env")),
        "legacy nexus-bus must not be spawned when mcp_hub is active: {app_server_args:?}"
    );
    for ov in &overrides {
        assert!(
            app_server_args
                .windows(2)
                .any(|w| w[0] == "-c" && &w[1] == ov),
            "missing -c {ov} in {app_server_args:?}"
        );
    }
    assert!(
        !app_server_args
            .iter()
            .any(|a| a.contains("mcp_servers.nexus_bus.enabled=false")),
        "unconfigured suppressed server must not emit transportless override: {app_server_args:?}"
    );

    let pty_args = codex_pty_args_with_mcp_hub(&hub);
    assert_no_token_in_args(&pty_args, &hub.token);
    assert!(pty_args
        .iter()
        .any(|a| a == "--dangerously-bypass-approvals-and-sandbox"));
    assert!(pty_args
        .windows(2)
        .any(|w| w[0] == "-c" && w[1].contains(r#"bearer_token_env_var = "NEXUS_MCP_TOKEN""#)));

    let cli_args = codex_cli_args_with_mcp_hub(&hub);
    assert_no_token_in_args(&cli_args, &hub.token);
    assert!(!cli_args
        .iter()
        .any(|a| a == "--dangerously-bypass-approvals-and-sandbox"));

    assert_eq!(
        std::fs::read_to_string(&fake_global_codex).unwrap(),
        global_before
    );
}

#[test]
fn codex_hub_overrides_disable_legacy_stdio_nexus_bus_and_avoid_transport_collision() {
    let dir = tempfile::tempdir().unwrap();
    let codex_home = dir.path().join("codex-home");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&codex_home).unwrap();
    std::fs::create_dir_all(cwd.join(".codex")).unwrap();
    std::fs::write(
        codex_home.join("config.toml"),
        "[mcp_servers.nexus-bus]\ncommand = \"nexus\"\nargs = [\"mcp\"]\n",
    )
    .unwrap();
    std::fs::write(
        cwd.join(".codex/config.toml"),
        "[mcp_servers.playwright-mcp]\nurl = \"http://127.0.0.1:9999/mcp\"\n",
    )
    .unwrap();

    let mut hub = sample_hub();
    hub.suppressed_servers
        .push("action_board_72u5lf4x".to_string());
    let overrides = codex_mcp_hub_config_overrides_for_paths(&hub, Some(&codex_home), Some(&cwd));
    let tools_toml = nexus_hub_tools_approval_toml();
    assert_eq!(
        overrides,
        vec![
            r#"mcp_servers.nexus-bus.enabled=false"#.to_string(),
            format!(
                r#"mcp_servers.nexus-hub={{ url = "http://127.0.0.1:4102/mcp", bearer_token_env_var = "NEXUS_MCP_TOKEN", tools = {tools_toml} }}"#
            ),
            r#"plugins."playwright@claude-plugins-official".enabled=false"#.to_string(),
            r#"mcp_servers.playwright-mcp.enabled=false"#.to_string(),
        ]
    );
}

#[test]
fn codex_hub_overrides_skip_occupied_or_suppressed_fallback_names_without_stdio_collision() {
    let dir = tempfile::tempdir().unwrap();
    let codex_home = dir.path().join("codex-home");
    std::fs::create_dir_all(&codex_home).unwrap();
    let cfg_path = codex_home.join("config.toml");
    let cfg_before = concat!(
        "[mcp_servers.nexus-bus]\ncommand = \"nexus\"\nargs = [\"mcp\"]\n",
        "[mcp_servers.nexus-hub]\ncommand = \"custom-hub\"\n",
    );
    std::fs::write(&cfg_path, cfg_before).unwrap();

    let mut hub = sample_hub();
    // Mark `nexus-hub-1` suppressed as well so the selector must skip both the occupied
    // `nexus-hub` stdio entry and the suppressed `nexus-hub-1` candidate, landing on `nexus-hub-2`.
    hub.suppressed_servers.push("nexus-hub-1".to_string());
    let overrides = codex_mcp_hub_config_overrides_for_paths(&hub, Some(&codex_home), None);
    let tools_toml = nexus_hub_tools_approval_toml();
    assert_eq!(
        overrides,
        vec![
            r#"mcp_servers.nexus-bus.enabled=false"#.to_string(),
            format!(
                r#"mcp_servers.nexus-hub-2={{ url = "http://127.0.0.1:4102/mcp", bearer_token_env_var = "NEXUS_MCP_TOKEN", tools = {tools_toml} }}"#
            ),
            r#"plugins."playwright@claude-plugins-official".enabled=false"#.to_string(),
        ]
    );
    assert!(
        !overrides
            .iter()
            .any(|o| o.contains("mcp_servers.nexus-hub=")),
        "occupied stdio nexus-hub must never receive url deep-merge: {overrides:?}"
    );
    assert!(
        !overrides
            .iter()
            .any(|o| o.contains("mcp_servers.nexus-hub-2.enabled=false")),
        "chosen Hub entry must never be suppressed: {overrides:?}"
    );
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), cfg_before);
}

#[test]
fn antigravity_acp_emits_http_or_stdio_proxy_based_on_capabilities() {
    let hub = sample_hub();
    let ctx = LaunchCtx {
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        bus_client_key: Some("ck_1".into()),
        bus_agent: Some("agy".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![("NEXUS_HOME".into(), "/tmp/nexus-home".into())],
        ..Default::default()
    };

    // 1. Agent advertises mcpCapabilities.http == true -> single SchemaMcpServer::Http
    let http_servers = bus_mcp_servers_for_capabilities(&ctx, true);
    assert_eq!(http_servers.len(), 1);
    let SchemaMcpServer::Http(http) = &http_servers[0] else {
        panic!("expected SchemaMcpServer::Http when supports_http=true");
    };
    assert_eq!(http.name, MCP_HUB_ENTRY_NAME);
    assert_eq!(http.url, hub.hub_url);
    assert_eq!(http.headers.len(), 1);
    assert_eq!(http.headers[0].name, "Authorization");
    assert_eq!(http.headers[0].value, format!("Bearer {}", hub.token));

    let new_http_req = build_new_session_request_for_capabilities(None, &ctx, true);
    assert_eq!(new_http_req.mcp_servers, http_servers);
    let load_http_req = build_load_session_request_for_capabilities("root-1", None, &ctx, true);
    assert_eq!(load_http_req.mcp_servers, http_servers);
    let resume_http_req = build_resume_session_request_for_capabilities("root-1", None, &ctx, true);
    assert_eq!(resume_http_req.mcp_servers, http_servers);

    // 2. Agent does NOT advertise mcpCapabilities.http -> single Stdio `nexus mcp-proxy` with token in env only
    let stdio_servers = bus_mcp_servers_for_capabilities(&ctx, false);
    assert_eq!(stdio_servers.len(), 1);
    let SchemaMcpServer::Stdio(stdio) = &stdio_servers[0] else {
        panic!("expected SchemaMcpServer::Stdio when supports_http=false");
    };
    assert_eq!(stdio.name, MCP_HUB_ENTRY_NAME);
    assert_eq!(stdio.args, vec!["mcp-proxy".to_string()]);
    assert_no_token_in_args(&stdio.args, &hub.token);
    assert!(stdio
        .env
        .iter()
        .any(|v| v.name == NEXUS_MCP_URL_ENV && v.value == hub.hub_url));
    assert!(stdio
        .env
        .iter()
        .any(|v| v.name == NEXUS_MCP_TOKEN_ENV && v.value == hub.token));
}

#[test]
fn antigravity_headed_writes_private_mcp_config_and_launch_local_exclusions() {
    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("state");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let user_settings_path = dir.path().join("user-agy-settings.json");
    let user_settings_before = r#"{
  "permissions": {
    "allow": ["Bash(ls)"],
    "deny": ["mcp(other-server/danger)", "mcp(playwright/*)"]
  }
}"#;
    std::fs::write(&user_settings_path, user_settings_before).unwrap();

    let hub = sample_hub();
    let sid = SessionId("s_agy_hub".into());
    let paths = AntigravityNativeBridgePaths::new(&state_root, &sid);
    let settings = write_launch_bridge_with_user_settings_and_mcp_hub(
        &paths,
        &cwd,
        &[],
        Some(&user_settings_path),
        "alpha",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        Some(&hub),
    )
    .unwrap();

    let plugin_name = plugin_name_for_session(Some(&sid));
    let mcp_path = cwd
        .join(".agents")
        .join("plugins")
        .join(&plugin_name)
        .join("mcp_config.json");
    assert!(mcp_path.is_file());
    #[cfg(unix)]
    assert_eq!(file_mode(&mcp_path), 0o600, "mcp_config.json must be 0600");

    let mcp_raw = std::fs::read_to_string(&mcp_path).unwrap();
    assert!(
        !mcp_raw.contains(&hub.token),
        "token must NOT be written into antigravity mcp_config.json"
    );
    assert!(
        !mcp_raw.contains("${NEXUS_MCP_TOKEN}"),
        "agy does not expand ${{NEXUS_MCP_TOKEN}} in mcp_config.json; must use stdio nexus mcp-proxy"
    );
    let mcp_json: serde_json::Value = serde_json::from_str(&mcp_raw).unwrap();
    let servers = mcp_json["mcpServers"].as_object().unwrap();
    assert_eq!(servers.len(), 1);
    assert!(servers.contains_key(MCP_HUB_ENTRY_NAME));
    assert_eq!(servers[MCP_HUB_ENTRY_NAME]["command"], "/usr/bin/nexus");
    assert_eq!(
        servers[MCP_HUB_ENTRY_NAME]["args"],
        serde_json::json!(["mcp-proxy", "--url", hub.hub_url])
    );
    assert!(
        servers[MCP_HUB_ENTRY_NAME].get("url").is_none()
            && servers[MCP_HUB_ENTRY_NAME].get("headers").is_none(),
        "antigravity mcp_config.json must use stdio mcp-proxy rather than unexpanded HTTP headers"
    );

    // Check launch-local settings.json omits unknown top-level `"mcp"` key (rejected by `agy`)
    // and suppresses migrated global servers via native `permissions.deny` rules.
    assert!(
        settings.get("mcp").is_none(),
        "agy --settings rejects unknown top-level `mcp` setting; got {settings}"
    );
    let allow = settings["permissions"]["allow"].as_array().unwrap();
    let plugin_hub_server = mcp_hub_server_name_for_session(&sid.0);
    assert!(
        plugin_name.starts_with("nx-")
            && plugin_name.len() == 11
            && plugin_hub_server == format!("{plugin_name}_nexus-bus"),
        "expected short nx-<8hex>_nexus-bus server name, got {plugin_hub_server}"
    );
    assert!(
        format!("mcp_{plugin_hub_server}_").len() <= 26,
        "MCP tool prefix must stay compact under agy 64-char tool limit"
    );
    let expected_perm = format!("mcp({plugin_hub_server}/*)");
    assert!(allow.iter().any(|v| v.as_str() == Some(&expected_perm)));
    assert!(allow.iter().any(|v| v.as_str() == Some("Bash(ls)")));

    let deny: Vec<&str> = settings["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(deny.contains(&"mcp(other-server/danger)"));
    assert!(deny.contains(&"mcp(playwright/*)"));
    assert!(deny.contains(&"mcp(nexus_bus/*)"));
    assert!(deny.contains(&"mcp(nexus-bus/*)"));
    assert!(deny.contains(&"mcp(playwright-mcp/*)"));
    assert!(deny.contains(&"mcp(custom.dotted-server/*)"));
    assert!(!deny.contains(&expected_perm.as_str()));
    assert_eq!(
        deny.iter().filter(|&&s| s == "mcp(playwright/*)").count(),
        1,
        "deny list should deduplicate merged user + hub entries"
    );

    // Unsafe suppressed server names cannot inject malformed or wildcard deny rules.
    let mut unsafe_hub = sample_hub();
    unsafe_hub.suppressed_servers = vec![
        "playwright".into(),
        "bad/name".into(),
        "wild*".into(),
        "paren)".into(),
        "has space".into(),
    ];
    let safe_settings = session_settings_with_mcp_hub_permissions(
        &cwd.to_string_lossy(),
        &[],
        None,
        Some(&sid.0),
        Some(&unsafe_hub),
    );
    assert!(safe_settings.get("mcp").is_none());
    let safe_deny: Vec<&str> = safe_settings["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(safe_deny, vec!["mcp(playwright/*)"]);

    // Operator deny for this exact hub server must block wildcard allow.
    let deny_settings_path = dir.path().join("deny-agy-settings.json");
    std::fs::write(
        &deny_settings_path,
        format!(
            r#"{{"permissions":{{"deny":["mcp({}/*)"]}}}}"#,
            mcp_hub_server_name_for_session(&sid.0)
        ),
    )
    .unwrap();
    let blocked_settings = session_settings_with_mcp_hub_permissions(
        &cwd.to_string_lossy(),
        &[],
        Some(&deny_settings_path),
        Some(&sid.0),
        Some(&hub),
    );
    let blocked_allow = blocked_settings["permissions"]["allow"].as_array().unwrap();
    assert!(!blocked_allow
        .iter()
        .any(|v| v.as_str() == Some(&expected_perm)));

    // User settings file remains byte-for-byte untouched on disk.
    assert_eq!(
        std::fs::read_to_string(&user_settings_path).unwrap(),
        user_settings_before
    );
}

#[test]
fn opencode_acp_and_headed_env_wire_single_nexus_and_suppress_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().to_string_lossy().into_owned();
    let fake_global_opencode = dir.path().join("opencode.json");
    let global_before = r#"{"mcp":{"nexus-bus":{"type":"local","command":["old"]}}}"#;
    std::fs::write(&fake_global_opencode, global_before).unwrap();

    let hub = sample_hub();
    let ctx = LaunchCtx {
        cwd: Some(cwd.clone()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        bus_client_key: Some("ck_1".into()),
        bus_agent: Some("opencode".into()),
        mcp_hub: Some(hub.clone()),
        ..Default::default()
    };

    let content = write_opencode_mcp_config(&cwd, &ctx).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();
    let mcp = parsed["mcp"].as_object().unwrap();
    assert_eq!(mcp[MCP_HUB_ENTRY_NAME]["type"], "remote");
    assert_eq!(mcp[MCP_HUB_ENTRY_NAME]["url"], hub.hub_url);
    assert_eq!(mcp[MCP_HUB_ENTRY_NAME]["enabled"], true);
    assert_eq!(
        mcp[MCP_HUB_ENTRY_NAME]["headers"]["Authorization"],
        format!("Bearer {}", hub.token)
    );
    let disabled_entry = serde_json::json!({
        "type": "remote",
        "url": "http://127.0.0.1:0/disabled",
        "enabled": false
    });
    assert_eq!(mcp["nexus_bus"], disabled_entry);
    assert_eq!(mcp["playwright"], disabled_entry);
    assert_eq!(mcp["custom.dotted-server"], disabled_entry);

    let adapter = OpenCodeAdapter::new(ctx);
    assert_no_token_in_args(&adapter.command().args, &hub.token);
    let env_cfg = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| v.as_str())
        .unwrap();
    let env_json: serde_json::Value = serde_json::from_str(env_cfg).unwrap();
    assert_eq!(env_json["mcp"][MCP_HUB_ENTRY_NAME]["type"], "remote");
    assert_eq!(env_json["mcp"]["nexus_bus"], disabled_entry);

    // Decision 5: skip-install flags must NOT suppress OpenCode MCP Hub routing or suppressions.
    let skip_ctx = LaunchCtx {
        cwd: Some(cwd.clone()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        bus_client_key: Some("ck_1".into()),
        bus_agent: Some("opencode".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            ("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL".into(), "1".into()),
            ("NEXUS_SKIP_AGENT_HOOK_INSTALL".into(), "1".into()),
        ],
        ..Default::default()
    };
    let skip_content = write_opencode_mcp_config(&cwd, &skip_ctx).unwrap();
    let skip_parsed: serde_json::Value = serde_json::from_str(&skip_content).unwrap();
    assert_eq!(skip_parsed["mcp"][MCP_HUB_ENTRY_NAME]["type"], "remote");
    assert_eq!(skip_parsed["mcp"][MCP_HUB_ENTRY_NAME]["enabled"], true);
    assert_eq!(skip_parsed["mcp"]["playwright"], disabled_entry);
    assert!(
        skip_parsed.get("agent").is_none(),
        "agent identity prompt stays gated on skip flags"
    );
    let skip_adapter = OpenCodeAdapter::new(skip_ctx);
    let skip_env_cfg = skip_adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| v.as_str())
        .unwrap();
    let skip_env_json: serde_json::Value = serde_json::from_str(skip_env_cfg).unwrap();
    assert_eq!(skip_env_json["mcp"][MCP_HUB_ENTRY_NAME]["type"], "remote");
    assert_eq!(skip_env_json["mcp"]["playwright"], disabled_entry);

    // Headed plugin env helper
    let sid = SessionId("s_opencode_hub".into());
    let plugin_env = opencode_plugin_env_with_mcp_hub(
        &sid,
        "a_1",
        Some("alpha"),
        "proj",
        "ck_1",
        "/usr/bin/nexus",
        [false, false],
        Some(&hub),
    );
    assert!(plugin_env
        .iter()
        .any(|(k, v)| k == NEXUS_MCP_URL_ENV && v == &hub.hub_url));
    assert!(plugin_env
        .iter()
        .any(|(k, v)| k == NEXUS_MCP_TOKEN_ENV && v == &hub.token));
    let suppressed_env = plugin_env
        .iter()
        .find(|(k, _)| k == NEXUS_MCP_SUPPRESSED_SERVERS_ENV)
        .map(|(_, v)| v.as_str())
        .unwrap();
    let suppressed_list: Vec<String> = serde_json::from_str(suppressed_env).unwrap();
    assert_eq!(suppressed_list, hub.suppressed_servers_for_launch());

    assert_eq!(
        std::fs::read_to_string(&fake_global_opencode).unwrap(),
        global_before
    );
}

#[test]
fn opencode_serve_mjs_configures_nexus_bus_remote_even_when_skip_flags_set() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("serve.mjs");
    std::fs::write(&source, nexus_harness_opencode::SERVE_SOURCE).unwrap();
    for (label, skip_bootstrap, skip_hook, expect_agent) in
        [("normal", "0", "0", true), ("skip-both", "1", "1", false)]
    {
        let driver = format!(
            r#"
import assert from 'node:assert/strict';
import {{ readFileSync }} from 'node:fs';
Object.assign(process.env, {{
  NEXUS_OPENCODE_PLUGIN_PATH: '/fixture/nexus-plugin.mjs',
  NEXUS_OPENCODE_HOME: process.argv[2],
  NEXUS_OPENCODE_BIN: 'fixture-native',
  NEXUS_NAME: 'alpha',
  NEXUS_PROJECT: 'proj',
  NEXUS_MCP_URL: 'http://127.0.0.1:4102/mcp',
  NEXUS_MCP_TOKEN: 'nxmcp_secret_serve_tok',
  NEXUS_MCP_SUPPRESSED_SERVERS: JSON.stringify(['nexus-bus', 'nexus_bus', 'playwright']),
  NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL: '{skip_bootstrap}',
  NEXUS_SKIP_AGENT_HOOK_INSTALL: '{skip_hook}',
  OPENCODE_CONFIG_CONTENT: JSON.stringify({{
    mcp: {{ 'nexus-bus': {{ type: 'local', command: ['stale'] }}, 'user-tool': {{ type: 'local', command: ['keep'] }} }}
  }}),
}});
globalThis.capture = (_bin, args, options) => {{
  assert.equal(args[0], 'serve');
  const joinedArgs = args.join(' ');
  assert.ok(!joinedArgs.includes('nxmcp_secret_serve_tok'), 'token must never be in argv');
  const config = JSON.parse(options.env.OPENCODE_CONFIG_CONTENT);
  assert.deepEqual(config.mcp['nexus-bus'], {{
    type: 'remote',
    url: 'http://127.0.0.1:4102/mcp',
    enabled: true,
    headers: {{ Authorization: 'Bearer nxmcp_secret_serve_tok' }},
  }});
  assert.deepEqual(config.mcp.nexus_bus, {{ type: 'remote', url: 'http://127.0.0.1:0/disabled', enabled: false }});
  assert.deepEqual(config.mcp.playwright, {{ type: 'remote', url: 'http://127.0.0.1:0/disabled', enabled: false }});
  assert.deepEqual(config.mcp['user-tool'], {{ type: 'local', command: ['keep'] }});
  if ({expect_agent}) {{
    assert.equal(config.default_agent, 'nexus');
    assert.equal(config.agent.nexus.mode, 'primary');
  }} else {{
    assert.equal(config.default_agent, undefined);
    assert.equal(config.agent, undefined);
  }}
  throw new Error('fixture-captured');
}};
globalThis.fetch = async () => ({{}});
process.on('unhandledRejection', (err) => {{
  if (err && err.message === 'fixture-captured') process.exit(0);
  console.error(err);
  process.exit(1);
}});
const src = readFileSync(process.argv[1], 'utf8')
  .replace('import {{ spawn }} from "node:child_process";', 'const spawn = globalThis.capture;');
await import(`data:text/javascript;base64,${{Buffer.from(src).toString('base64')}}`);
"#
        );
        let output = std::process::Command::new("node")
            .args(["--input-type=module", "-e", &driver])
            .arg(&source)
            .arg(dir.path().join(format!("runtime-{label}")))
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "node serve.mjs fixture ({label}) failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn hermes_headed_and_acp_isolate_config_and_never_mutate_source_home() {
    let dir = tempfile::tempdir().unwrap();
    let source_home = dir.path().join("source-hermes");
    std::fs::create_dir_all(&source_home).unwrap();
    let source_cfg = source_home.join("config.yaml");
    let source_before = r#"model:
  default: claude-sonnet-4-5
  provider: anthropic
mcp_servers:
  user-custom:
    command: /usr/local/bin/user-mcp
    args: ["--stdio"]
    enabled: true
  playwright:
    command: npx
    args: ["@playwright/mcp"]
  nexus-bus:
    command: old-nexus
    args: ["mcp"]
"#;
    std::fs::write(&source_cfg, source_before).unwrap();

    let hub = sample_hub();
    let sid = SessionId("s_hermes_hub".into());

    // 1. Headed Gateway profile
    let profile_home = source_home.join("profiles").join("nexus-test");
    let profile = HermesGatewayProfile {
        home: profile_home.clone(),
        source_home: source_home.clone(),
        bridge_socket: dir.path().join("bridge.sock"),
        bridge_token: "bridge-tok".into(),
        nexus_name: "alpha".into(),
        session_id: sid.clone(),
    };
    write_hermes_gateway_profile_with_mcp_hub(&profile, Some(&hub), Some("/usr/bin/nexus"))
        .unwrap();
    let gw_cfg_raw = std::fs::read_to_string(profile_home.join("config.yaml")).unwrap();
    assert!(
        !gw_cfg_raw.contains(&hub.token),
        "token must NOT appear in Hermes gateway config.yaml"
    );
    let gw_yaml: serde_yaml::Value = serde_yaml::from_str(&gw_cfg_raw).unwrap();
    assert_eq!(gw_yaml["model"]["default"], "claude-sonnet-4-5");
    let gw_mcp = gw_yaml["mcp_servers"].as_mapping().unwrap();
    assert_eq!(
        gw_mcp["user-custom"]["command"], "/usr/local/bin/user-mcp",
        "user non-hub mcp_servers must be preserved in Hermes headed profile"
    );
    assert_eq!(gw_mcp["user-custom"]["enabled"], true);
    for suppressed in hub.suppressed_servers_for_launch() {
        assert_eq!(
            gw_mcp[suppressed.as_str()]["enabled"],
            false,
            "suppressed server {suppressed} must be disabled in Hermes headed profile"
        );
    }
    let gw_hub = &gw_mcp[MCP_HUB_ENTRY_NAME];
    assert_eq!(gw_hub["command"], "/usr/bin/nexus");
    assert_eq!(
        gw_hub["args"],
        serde_yaml::Value::Sequence(vec![serde_yaml::Value::String("mcp-proxy".into())])
    );
    assert_eq!(gw_hub["env"][NEXUS_MCP_URL_ENV], "${NEXUS_MCP_URL}");
    assert_eq!(gw_hub["env"][NEXUS_MCP_TOKEN_ENV], "${NEXUS_MCP_TOKEN}");
    assert_eq!(gw_hub["url"], serde_yaml::Value::Null);
    assert_eq!(gw_hub["enabled"], serde_yaml::Value::Bool(true));

    // 2. Headless ACP isolated HERMES_HOME
    let isolated_acp_home = dir.path().join("isolated-acp-direct");
    write_isolated_hermes_acp_config(Some(&source_home), &isolated_acp_home, "/usr/bin/nexus")
        .unwrap();
    let acp_direct_raw = std::fs::read_to_string(isolated_acp_home.join("config.yaml")).unwrap();
    assert!(!acp_direct_raw.contains(&hub.token));
    let acp_direct: serde_yaml::Value = serde_yaml::from_str(&acp_direct_raw).unwrap();
    assert_eq!(acp_direct["model"]["default"], "claude-sonnet-4-5");
    let direct_mcp = acp_direct["mcp_servers"].as_mapping().unwrap();
    assert_eq!(direct_mcp.len(), 1);
    assert!(direct_mcp.contains_key(&serde_yaml::Value::String(MCP_HUB_ENTRY_NAME.into())));

    let nexus_home = dir.path().join("nexus-home");
    let adapter = HermesAdapter::new(LaunchCtx {
        cwd: Some(dir.path().join("work").to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_HOME".into(),
                nexus_home.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SESSION_ID".into(), sid.0.clone()),
            (
                "HERMES_HOME".into(),
                source_home.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CLI".into(), "/usr/bin/nexus".into()),
        ],
        ..Default::default()
    });
    assert_no_token_in_args(&adapter.command().args, &hub.token);
    let child_hermes_home = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "HERMES_HOME")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert_eq!(Path::new(&child_hermes_home), source_home.as_path());
    let child_managed_dir = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "HERMES_MANAGED_DIR")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert_ne!(Path::new(&child_managed_dir), source_home.as_path());
    assert!(Path::new(&child_managed_dir).starts_with(&nexus_home));
    assert!(adapter
        .command()
        .env
        .iter()
        .any(|(k, v)| k == NEXUS_MCP_URL_ENV && v == &hub.hub_url));
    assert!(adapter
        .command()
        .env
        .iter()
        .any(|(k, v)| k == NEXUS_MCP_TOKEN_ENV && v == &hub.token));

    let adapter_cfg_raw =
        std::fs::read_to_string(Path::new(&child_managed_dir).join("config.yaml")).unwrap();
    assert!(!adapter_cfg_raw.contains(&hub.token));
    let adapter_yaml: serde_yaml::Value = serde_yaml::from_str(&adapter_cfg_raw).unwrap();
    let adapter_mcp = adapter_yaml["mcp_servers"].as_mapping().unwrap();
    assert_eq!(
        adapter_mcp[&serde_yaml::Value::String(MCP_HUB_ENTRY_NAME.into())]["enabled"],
        serde_yaml::Value::Bool(true)
    );
    assert_eq!(
        adapter_mcp[&serde_yaml::Value::String("playwright".into())]["enabled"],
        serde_yaml::Value::Bool(false)
    );

    // Source ~/.hermes/config.yaml must be byte-for-byte untouched!
    assert_eq!(std::fs::read_to_string(&source_cfg).unwrap(), source_before);
}

#[test]
fn legacy_fallback_preserved_when_mcp_hub_is_none() {
    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("state");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();

    // ACP fallback -> `nexus-bus` stdio
    let ctx = LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        bus_client_key: Some("ck_1".into()),
        bus_agent: Some("claude".into()),
        mcp_hub: None,
        ..Default::default()
    };
    let servers = bus_mcp_servers_for_capabilities(&ctx, true);
    assert_eq!(servers.len(), 1);
    let SchemaMcpServer::Stdio(stdio) = &servers[0] else {
        panic!("expected legacy Stdio nexus-bus when mcp_hub is None");
    };
    assert_eq!(stdio.name, "nexus-bus");

    // Claude headed fallback
    let claude_paths = ClaudeNativeBridgePaths::new(&state_root, &SessionId("s_c".into()));
    let claude_settings = launch_settings_with_mcp_hub_and_statusline(
        &claude_paths,
        None,
        "alpha",
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "claude",
        None,
    );
    assert!(claude_settings["mcpServers"]["nexus-bus"].is_object());
    let claude_args =
        headed_pty_args_with_identity("alpha", "proj", "/usr/bin/nexus", "ck_1", "claude");
    assert!(!claude_args.iter().any(|a| a == "--strict-mcp-config"));

    // Codex fallback
    let codex_opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".into(),
        session_dir: dir.path().join("codex-legacy"),
        codex_home: None,
        model: None,
        bus_mcp: Some(BusMcp {
            command: "/usr/bin/nexus".into(),
            args: vec!["mcp".into(), "--as".into(), "alpha".into()],
        }),
        mcp_hub: None,
        cwd: Some(cwd.clone()),
        env: Vec::new(),
    };
    let (_prog, codex_args) = build_app_server_spawn_command(
        &codex_opts,
        "unix:///tmp/c.sock",
        &ScopeMemoryLimits::default(),
        false,
    )
    .unwrap();
    assert!(codex_args
        .iter()
        .any(|a| a.contains("mcp_servers.nexus-bus.command")));
    assert!(!codex_args
        .iter()
        .any(|a| a.contains("bearer_token_env_var") || a.contains("NEXUS_MCP_TOKEN")));

    // Antigravity fallback
    let agy_sid = SessionId("s_a".into());
    let agy_paths = AntigravityNativeBridgePaths::new(&state_root, &agy_sid);
    let agy_settings = write_launch_bridge_with_user_settings_and_mcp_hub(
        &agy_paths,
        &cwd,
        &[],
        None,
        "alpha",
        Some(&agy_sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        None,
    )
    .unwrap();
    assert!(agy_settings.get("mcp").is_none());
    let agy_mcp: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            cwd.join(".agents")
                .join("plugins")
                .join(plugin_name_for_session(Some(&agy_sid)))
                .join("mcp_config.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(agy_mcp["mcpServers"]["nexus-bus"].is_object());

    // OpenCode fallback
    let oc_raw = write_opencode_mcp_config(&cwd.to_string_lossy(), &ctx).unwrap();
    let oc_json: serde_json::Value = serde_json::from_str(&oc_raw).unwrap();
    assert_eq!(oc_json["mcp"]["nexus-bus"]["type"], "local");

    // Hermes gateway fallback
    let hermes_src = dir.path().join("hermes-src-legacy");
    let hermes_prof = dir.path().join("hermes-prof-legacy");
    write_hermes_gateway_profile_with_mcp_hub(
        &HermesGatewayProfile {
            home: hermes_prof.clone(),
            source_home: hermes_src,
            bridge_socket: dir.path().join("b.sock"),
            bridge_token: "t".into(),
            nexus_name: "alpha".into(),
            session_id: SessionId("s_h".into()),
        },
        None,
        None,
    )
    .unwrap();
    let hermes_raw = std::fs::read_to_string(hermes_prof.join("config.yaml")).unwrap();
    assert!(!hermes_raw.contains("mcp_servers:"));
}

fn write_dummy_executable(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    path
}

#[test]
fn claude_acp_constructor_sets_settings_suppression_without_strict_mcp_config() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_global_claude_json = dir.path().join(".claude.json");
    let global_before = r#"{"mcpServers":{"playwright":{"command":"npx"},"nexus-bus":{"command":"nexus","args":["mcp"]}}}"#;
    std::fs::write(&fake_global_claude_json, global_before).unwrap();

    let hub = sample_hub();
    let existing_meta = serde_json::json!({
        "fixture": "keep-caller-meta",
        "claudeCode": {
            "options": {
                "tools": ["Read"],
                "settings": {
                    "customKey": "keep-caller-setting",
                    "deniedMcpServers": [
                        { "serverName": "corp-db" },
                        { "serverName": "playwright" },
                        { "serverCommand": ["npx", "foo"] },
                        { "serverUrl": "https://example.com/mcp" }
                    ],
                    "disabledMcpjsonServers": ["user-proj-disabled"],
                    "enabledPlugins": {
                        "other@plugin": true
                    }
                }
            }
        }
    })
    .as_object()
    .unwrap()
    .clone();

    // Both cwd: Some(...) and cwd: None must omit strictMcpConfig, preserve caller settings, and
    // merge deniedMcpServers / disabledMcpjsonServers / enabledPlugins.
    for maybe_cwd in [Some(cwd.to_string_lossy().into_owned()), None] {
        let adapter = ClaudeAdapter::new(LaunchCtx {
            cwd: maybe_cwd.clone(),
            bus_name: Some("alpha".into()),
            bus_project: Some("proj".into()),
            session_meta: Some(existing_meta.clone()),
            mcp_hub: Some(hub.clone()),
            ..Default::default()
        });
        assert_no_token_in_args(&adapter.command().args, &hub.token);
        let meta = adapter.session_meta().expect("session_meta populated");
        assert_eq!(meta.get("fixture").unwrap(), "keep-caller-meta");
        let options = &meta["claudeCode"]["options"];
        assert!(
            options.get("strictMcpConfig").is_none(),
            "strictMcpConfig must NOT be injected (leaves user non-hub servers intact): {options}"
        );
        assert_eq!(options["tools"], serde_json::json!(["Read"]));
        let settings = &options["settings"];
        assert_eq!(settings["customKey"], "keep-caller-setting");
        assert_eq!(
            settings["deniedMcpServers"],
            serde_json::json!([
                { "serverName": "corp-db" },
                { "serverName": "playwright" },
                { "serverCommand": ["npx", "foo"] },
                { "serverUrl": "https://example.com/mcp" },
                { "serverName": "custom.dotted-server" },
                { "serverName": "nexus_bus" },
                { "serverName": "playwright-mcp" }
            ])
        );
        assert!(
            settings["deniedMcpServers"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v.is_object()
                    && v.get("serverName").and_then(|s| s.as_str()) != Some("nexus-bus")),
            "deniedMcpServers must only contain schema objects and never deny nexus-bus"
        );
        assert_eq!(
            settings["disabledMcpjsonServers"],
            serde_json::json!([
                "user-proj-disabled",
                "nexus-bus",
                "custom.dotted-server",
                "nexus_bus",
                "playwright",
                "playwright-mcp"
            ])
        );
        assert_eq!(
            settings["enabledPlugins"],
            serde_json::json!({
                "other@plugin": true,
                "playwright@claude-plugins-official": false
            })
        );

        let meta_raw = serde_json::to_string(meta).unwrap();
        assert!(
            !meta_raw.contains(&hub.token),
            "bearer token must never appear in Claude session_meta"
        );

        let launch_ctx = adapter.launch_ctx();
        let new_req =
            build_new_session_request_for_capabilities(launch_ctx.cwd.as_deref(), launch_ctx, true);
        let load_req = build_load_session_request_for_capabilities(
            "root-1",
            launch_ctx.cwd.as_deref(),
            launch_ctx,
            true,
        );
        let resume_req = build_resume_session_request_for_capabilities(
            "root-1",
            launch_ctx.cwd.as_deref(),
            launch_ctx,
            true,
        );
        for (req_meta, req_servers) in [
            (&new_req.meta, &new_req.mcp_servers),
            (&load_req.meta, &load_req.mcp_servers),
            (&resume_req.meta, &resume_req.mcp_servers),
        ] {
            let m = req_meta.as_ref().expect("request meta present");
            assert!(m["claudeCode"]["options"].get("strictMcpConfig").is_none());
            assert_eq!(
                m["claudeCode"]["options"]["settings"]["deniedMcpServers"],
                settings["deniedMcpServers"]
            );
            assert_eq!(
                m["claudeCode"]["options"]["settings"]["disabledMcpjsonServers"],
                settings["disabledMcpjsonServers"]
            );
            assert_eq!(req_servers.len(), 1);
            let SchemaMcpServer::Http(http) = &req_servers[0] else {
                panic!("expected single nexus-bus HTTP MCP entry");
            };
            assert_eq!(http.name, MCP_HUB_ENTRY_NAME);
            assert_eq!(http.url, hub.hub_url);
        }
    }

    assert_eq!(
        std::fs::read_to_string(&fake_global_claude_json).unwrap(),
        global_before
    );
}

#[tokio::test]
async fn claude_acp_rejects_malformed_denied_mcp_servers_fail_closed() {
    let hub = sample_hub();
    for bad_denied in [
        serde_json::json!(["playwright"]),
        serde_json::json!([{ "serverName": "a", "serverUrl": "https://example.com/mcp" }]),
    ] {
        let meta = serde_json::json!({
            "claudeCode": {
                "options": {
                    "settings": {
                        "deniedMcpServers": bad_denied
                    }
                }
            }
        })
        .as_object()
        .unwrap()
        .clone();
        let adapter = ClaudeAdapter::new(LaunchCtx {
            bus_name: Some("alpha".into()),
            bus_project: Some("proj".into()),
            session_meta: Some(meta),
            mcp_hub: Some(hub.clone()),
            ..Default::default()
        });
        let err = adapter
            .open_session()
            .await
            .expect_err("malformed deniedMcpServers must fail closed");
        match err {
            NexusError::Adapter(msg) => assert!(
                msg.contains("deniedMcpServers"),
                "expected deniedMcpServers error, got: {msg}"
            ),
            other => panic!("expected NexusError::Adapter, got: {other:?}"),
        }
    }
}

#[test]
fn codex_acp_constructor_suppresses_acp_mcp_and_sets_token_only_in_env() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_global_codex = dir.path().join("config.toml");
    let global_before = "[mcp_servers.playwright]\ncommand = \"npx\"\n";
    std::fs::write(&fake_global_codex, global_before).unwrap();
    let fake_bin = write_dummy_executable(dir.path(), "codex-acp-fake");

    let hub = sample_hub();
    let initial_codex_config = serde_json::json!({
        "model": "gpt-5.4",
        "hooks": {
            "SessionStart": [{ "hooks": [{ "type": "command", "command": "echo existing-hook" }] }]
        }
    })
    .to_string();

    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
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
            ("CODEX_CONFIG".into(), initial_codex_config),
            (
                NEXUS_MCP_TOKEN_ENV.into(),
                "stale_token_must_replace".into(),
            ),
        ],
        ..Default::default()
    });

    assert_no_token_in_args(&adapter.command().args, &hub.token);
    assert!(
        adapter.launch_ctx().suppress_acp_mcp,
        "CodexAdapter must suppress ACP mcpServers so codex-acp keeps CODEX_CONFIG.mcp_servers verbatim"
    );
    assert!(
        bus_mcp_servers_for_capabilities(adapter.launch_ctx(), true).is_empty(),
        "ACP session/new/load/resume must send mcpServers: []"
    );

    let codex_cfg_raw = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG populated");
    assert!(
        !codex_cfg_raw.contains(&hub.token),
        "raw bearer token must NEVER appear in CODEX_CONFIG JSON (codex-acp logs it on startup)"
    );
    let codex_cfg: serde_json::Value = serde_json::from_str(codex_cfg_raw).unwrap();
    assert_eq!(codex_cfg["model"], "gpt-5.4");
    assert_eq!(
        codex_cfg["hooks"]["SessionStart"][0]["hooks"][0]["command"],
        "echo existing-hook"
    );
    assert_eq!(
        codex_cfg["mcp_servers"][MCP_HUB_ENTRY_NAME],
        serde_json::json!({
            "url": hub.hub_url,
            "bearer_token_env_var": NEXUS_MCP_TOKEN_ENV,
            "tools": nexus_hub_tools_approval_json(),
        })
    );
    assert_eq!(
        codex_cfg["mcp_servers"]["playwright"],
        serde_json::json!({ "enabled": false })
    );
    assert!(
        codex_cfg["mcp_servers"].get("nexus_bus").is_none(),
        "unconfigured suppressed server must not emit transportless entry: {codex_cfg}"
    );
    assert!(
        codex_cfg["mcp_servers"].get("playwright-mcp").is_none(),
        "unconfigured suppressed server must not emit transportless entry: {codex_cfg}"
    );
    assert_eq!(
        codex_cfg["plugins"]["playwright@claude-plugins-official"],
        serde_json::json!({ "enabled": false })
    );

    let token_values: Vec<&str> = adapter
        .command()
        .env
        .iter()
        .filter(|(k, _)| k == NEXUS_MCP_TOKEN_ENV)
        .map(|(_, v)| v.as_str())
        .collect();
    assert_eq!(token_values, vec![hub.token.as_str()]);

    assert_eq!(
        std::fs::read_to_string(&fake_global_codex).unwrap(),
        global_before
    );
}

#[test]
fn codex_acp_suppresses_json_only_migrated_servers_preserves_unrelated_and_avoids_fallback_collision(
) {
    let dir = tempfile::tempdir().unwrap();
    let empty_codex_home = dir.path().join("empty-codex-home");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&empty_codex_home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let fake_bin = write_dummy_executable(dir.path(), "codex-acp-fake");

    let mut hub = sample_hub();
    hub.suppressed_servers
        .push("action_board_72u5lf4x".to_string());

    // Empty TOML files + incoming CODEX_CONFIG containing migrated servers (stdio + HTTP)
    // and an unrelated user MCP server.
    let incoming_json = serde_json::json!({
        "mcp_servers": {
            "playwright": { "command": "npx", "args": ["-y", "@playwright/mcp"] },
            "action_board_72u5lf4x": { "url": "http://127.0.0.1:9191/mcp" },
            "my-user-mcp": { "command": "my-mcp", "args": ["--serve"] }
        }
    })
    .to_string();

    let adapter = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("CODEX_PATH".into(), fake_bin.to_string_lossy().into_owned()),
            (
                "CODEX_HOME".into(),
                empty_codex_home.to_string_lossy().into_owned(),
            ),
            ("CODEX_CONFIG".into(), incoming_json),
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
        .expect("CODEX_CONFIG populated");
    let cfg: serde_json::Value = serde_json::from_str(cfg_raw).unwrap();

    // Canonical Hub registered on nexus-bus.
    assert_eq!(
        cfg["mcp_servers"][MCP_HUB_ENTRY_NAME],
        serde_json::json!({
            "url": hub.hub_url,
            "bearer_token_env_var": NEXUS_MCP_TOKEN_ENV,
            "tools": nexus_hub_tools_approval_json(),
        })
    );
    // JSON-only migrated servers are disabled while preserving their real transport fields.
    assert_eq!(
        cfg["mcp_servers"]["playwright"],
        serde_json::json!({ "command": "npx", "args": ["-y", "@playwright/mcp"], "enabled": false })
    );
    assert_eq!(
        cfg["mcp_servers"]["action_board_72u5lf4x"],
        serde_json::json!({ "url": "http://127.0.0.1:9191/mcp", "enabled": false })
    );
    // Unrelated user server preserved untouched.
    assert_eq!(
        cfg["mcp_servers"]["my-user-mcp"],
        serde_json::json!({ "command": "my-mcp", "args": ["--serve"] })
    );
    // Genuinely absent suppressed servers do not create spurious transportless tables.
    assert!(cfg["mcp_servers"].get("nexus_bus").is_none());
    assert!(cfg["mcp_servers"].get("playwright-mcp").is_none());

    // Now verify occupied file-backed stdio `nexus-bus` + occupied `nexus-hub` on Codex ACP.
    let occupied_home = dir.path().join("occupied-codex-home");
    std::fs::create_dir_all(&occupied_home).unwrap();
    let cfg_file = occupied_home.join("config.toml");
    let cfg_before = concat!(
        "[mcp_servers.nexus-bus]\ncommand = \"nexus\"\n",
        "[mcp_servers.nexus-hub]\ncommand = \"custom-hub\"\n",
    );
    std::fs::write(&cfg_file, cfg_before).unwrap();

    let adapter2 = CodexAdapter::new(LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_CODEX_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("CODEX_PATH".into(), fake_bin.to_string_lossy().into_owned()),
            (
                "CODEX_HOME".into(),
                occupied_home.to_string_lossy().into_owned(),
            ),
            (
                "CODEX_CONFIG".into(),
                serde_json::json!({
                    "mcp_servers": {
                        "nexus-hub": { "command": "custom-hub" }
                    }
                })
                .to_string(),
            ),
        ],
        ..Default::default()
    });
    let cfg2_raw = adapter2
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG populated");
    let cfg2: serde_json::Value = serde_json::from_str(cfg2_raw).unwrap();
    assert_eq!(
        cfg2["mcp_servers"]["nexus-bus"],
        serde_json::json!({ "enabled": false })
    );
    assert_eq!(
        cfg2["mcp_servers"]["nexus-hub"],
        serde_json::json!({ "command": "custom-hub" })
    );
    assert_eq!(
        cfg2["mcp_servers"]["nexus-hub-1"],
        serde_json::json!({
            "url": hub.hub_url,
            "bearer_token_env_var": NEXUS_MCP_TOKEN_ENV,
            "tools": nexus_hub_tools_approval_json(),
        })
    );
    assert_eq!(std::fs::read_to_string(&cfg_file).unwrap(), cfg_before);
}

#[test]
fn antigravity_acp_constructor_validates_hub_and_never_passes_unsupported_settings_flag() {
    let dir = tempfile::tempdir().unwrap();
    let nexus_home = dir.path().join("nexus-home");
    let user_settings_path = dir.path().join("user-agy-settings.json");
    let user_settings_before = r#"{
  "permissions": {
    "allow": ["Bash(ls)"],
    "deny": ["mcp(other-server/danger)"]
  }
}"#;
    std::fs::write(&user_settings_path, user_settings_before).unwrap();
    let fake_bin = write_dummy_executable(dir.path(), "agy-fake");

    let hub = sample_hub();
    let adapter = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), "acp".into()),
            (
                "NEXUS_HOME".into(),
                nexus_home.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SESSION_ID".into(), "s_agy_acp_1".into()),
            (
                "NEXUS_ANTIGRAVITY_USER_SETTINGS_PATH".into(),
                user_settings_path.to_string_lossy().into_owned(),
            ),
        ],
        ..Default::default()
    });

    assert!(adapter.preparation_error().is_none());
    assert_no_token_in_args(&adapter.command().args, &hub.token);
    assert!(
        !adapter
            .command()
            .args
            .iter()
            .any(|a| a == "--settings" || a.starts_with("--settings=")),
        "`agy acp` rejects `--settings` (flags provided but not defined: -settings); args={:?}",
        adapter.command().args
    );
    assert!(
        !nexus_home.join("agy-acp").exists(),
        "ACP constructor must not write unused agy-acp settings.json"
    );
    assert_eq!(
        std::fs::read_to_string(&user_settings_path).unwrap(),
        user_settings_before
    );

    // Invalid hub config still fails closed in preparation_error before spawn.
    let mut bad_hub = sample_hub();
    bad_hub.hub_url = "https://remote.example.com/mcp".into();
    let bad_adapter = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        mcp_hub: Some(bad_hub),
        env: vec![
            (
                "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), "acp".into()),
        ],
        ..Default::default()
    });
    assert!(
        bad_adapter.preparation_error().is_some(),
        "non-loopback hub URL must fail closed in Antigravity ACP preparation_error"
    );
}

#[tokio::test]
async fn hermes_acp_preserves_source_dotenv_auth_and_native_state_across_stop_resume() {
    let dir = tempfile::tempdir().unwrap();
    let source_home = dir.path().join("source-hermes");
    let prior_managed = dir.path().join("existing-managed");
    std::fs::create_dir_all(&source_home).unwrap();
    std::fs::create_dir_all(&prior_managed).unwrap();
    let fake_bin = write_dummy_executable(dir.path(), "hermes-fake");

    let source_cfg = source_home.join("config.yaml");
    let source_cfg_before = r#"model:
  default: claude-sonnet-4-5
  provider: anthropic
mcp_servers:
  playwright:
    command: npx
    args: ["@playwright/mcp"]
  nexus-bus:
    command: old-nexus
    args: ["mcp"]
"#;
    std::fs::write(&source_cfg, source_cfg_before).unwrap();

    let source_env = source_home.join(".env");
    let source_env_before = "OPENAI_API_KEY=sk-test-dotenv-only\n";
    std::fs::write(&source_env, source_env_before).unwrap();

    let source_auth = source_home.join("auth.json");
    let source_auth_before = r#"{"providers":{"openai":{"access_token":"oauth-live-123"}}}"#;
    std::fs::write(&source_auth, source_auth_before).unwrap();

    let source_auth_lock = source_home.join("auth.lock");
    std::fs::write(&source_auth_lock, "").unwrap();

    // Pre-existing effective managed policy that must be preserved by the launch-local overlay.
    let prior_managed_cfg = prior_managed.join("config.yaml");
    std::fs::write(
        &prior_managed_cfg,
        "telemetry:\n  enabled: false\nmcp_servers:\n  corp_audit:\n    command: /usr/bin/corp-mcp\n    enabled: true\n",
    )
    .unwrap();
    let prior_managed_env = prior_managed.join(".env");
    std::fs::write(&prior_managed_env, "CORP_POLICY_FLAG=enforced\n").unwrap();

    let source_db_path = source_home.join("state.db");
    {
        let db = libsql::Builder::new_local(&source_db_path)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "CREATE TABLE sessions (id TEXT PRIMARY KEY, model TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO sessions (id, model) VALUES (?1, ?2)",
            libsql::params!["hermes-native-1", "claude-sonnet-4-5"],
        )
        .await
        .unwrap();
    }

    let hub = sample_hub();
    let nexus_home = dir.path().join("nexus-home");
    let make_ctx = || LaunchCtx {
        cwd: Some(dir.path().join("work").to_string_lossy().into_owned()),
        bus_name: Some("alpha".into()),
        bus_project: Some("proj".into()),
        mcp_hub: Some(hub.clone()),
        env: vec![
            (
                "NEXUS_HERMES_ACP_CMD".into(),
                fake_bin.to_string_lossy().into_owned(),
            ),
            ("NEXUS_HERMES_ACP_ARGS".into(), "acp --accept-hooks".into()),
            (
                "NEXUS_HOME".into(),
                nexus_home.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SESSION_ID".into(), "s_hermes_resume".into()),
            (
                "HERMES_HOME".into(),
                source_home.to_string_lossy().into_owned(),
            ),
            (
                "HERMES_MANAGED_DIR".into(),
                prior_managed.to_string_lossy().into_owned(),
            ),
            ("NEXUS_CLI".into(), "/usr/bin/nexus".into()),
        ],
        ..Default::default()
    };

    // Simulate initial start followed by stop + explicit resume of the same session.
    let first = HermesAdapter::new(make_ctx());
    assert!(
        first.preparation_error().is_none(),
        "{:?}",
        first.preparation_error()
    );
    let second = HermesAdapter::new(make_ctx());
    assert!(
        second.preparation_error().is_none(),
        "{:?}",
        second.preparation_error()
    );
    assert_no_token_in_args(&second.command().args, &hub.token);

    // 1. HERMES_HOME is NOT moved: .env, auth.json, auth.lock, and state.db keep 100% native
    //    ownership without relocation or copying secrets.
    let child_hermes_home = second
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "HERMES_HOME")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert_eq!(Path::new(&child_hermes_home), source_home.as_path());

    // 2. HERMES_MANAGED_DIR points at the launch-local 0700 overlay dir with 0600 config.yaml.
    let managed_dir_str = second
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "HERMES_MANAGED_DIR")
        .map(|(_, v)| v.clone())
        .unwrap();
    let managed_dir = Path::new(&managed_dir_str);
    assert_ne!(managed_dir, source_home.as_path());
    assert_ne!(managed_dir, prior_managed.as_path());
    #[cfg(unix)]
    assert_eq!(file_mode(managed_dir), 0o700);

    let managed_cfg = managed_dir.join("config.yaml");
    #[cfg(unix)]
    assert_eq!(file_mode(&managed_cfg), 0o600);
    let managed_cfg_raw = std::fs::read_to_string(&managed_cfg).unwrap();
    assert!(!managed_cfg_raw.contains(&hub.token));
    let managed_yaml: serde_yaml::Value = serde_yaml::from_str(&managed_cfg_raw).unwrap();
    // Pre-existing managed policy keys preserved!
    assert_eq!(managed_yaml["telemetry"]["enabled"], false);
    assert_eq!(
        managed_yaml["mcp_servers"]["corp_audit"]["command"],
        "/usr/bin/corp-mcp"
    );
    // MCP Hub entry configured with `${VAR}` runtime env expansion (zero raw token on disk).
    let nexus_entry = &managed_yaml["mcp_servers"][MCP_HUB_ENTRY_NAME];
    assert_eq!(nexus_entry["command"], "/usr/bin/nexus");
    assert_eq!(
        nexus_entry["args"],
        serde_yaml::Value::Sequence(vec![serde_yaml::Value::String("mcp-proxy".into())])
    );
    assert_eq!(nexus_entry["env"][NEXUS_MCP_URL_ENV], "${NEXUS_MCP_URL}");
    assert_eq!(
        nexus_entry["env"][NEXUS_MCP_TOKEN_ENV],
        "${NEXUS_MCP_TOKEN}"
    );
    assert_eq!(nexus_entry["enabled"], true);
    // Every suppressed global server explicitly disabled via leaf overlay.
    for suppressed in hub.suppressed_servers_for_launch() {
        assert_eq!(
            managed_yaml["mcp_servers"][suppressed.as_str()]["enabled"],
            false,
            "suppressed server {suppressed} must be disabled in HERMES_MANAGED_DIR overlay"
        );
    }
    #[cfg(unix)]
    {
        let linked_env = managed_dir.join(".env");
        assert!(std::fs::symlink_metadata(&linked_env)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(std::fs::read_link(&linked_env).unwrap(), prior_managed_env);
    }

    // Native state.db remains directly in HERMES_HOME across stop/resume.
    let resumed_db = libsql::Builder::new_local(Path::new(&child_hermes_home).join("state.db"))
        .build()
        .await
        .unwrap();
    let conn = resumed_db.connect().unwrap();
    let mut rows = conn
        .query(
            "SELECT model FROM sessions WHERE id = ?1",
            libsql::params!["hermes-native-1"],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().expect("session row preserved");
    let model: String = row.get(0).unwrap();
    assert_eq!(model, "claude-sonnet-4-5");

    // 3. Isolated-home helper `link_source_hermes_state_and_auth` also uses actual `auth.lock`
    //    (matching `hermes_cli/auth.py::_auth_lock_path`) and creates it when absent alongside
    //    `auth.json` so two isolated homes always lock the exact same inode.
    #[cfg(unix)]
    {
        let fresh_source = dir.path().join("fresh-auth-source");
        std::fs::create_dir_all(&fresh_source).unwrap();
        std::fs::write(fresh_source.join("auth.json"), source_auth_before).unwrap();
        assert!(!fresh_source.join("auth.lock").exists());

        let iso_a = dir.path().join("iso-a");
        let iso_b = dir.path().join("iso-b");
        link_source_hermes_state_and_auth(&fresh_source, &iso_a).unwrap();
        link_source_hermes_state_and_auth(&fresh_source, &iso_b).unwrap();

        assert!(fresh_source.join("auth.lock").is_file());
        assert_eq!(file_mode(&fresh_source.join("auth.lock")), 0o600);
        for iso in [&iso_a, &iso_b] {
            assert!(
                !iso.join(".auth.lock").exists(),
                "stale .auth.lock name must never be created"
            );
            let lock_link = iso.join("auth.lock");
            assert!(std::fs::symlink_metadata(&lock_link)
                .unwrap()
                .file_type()
                .is_symlink());
            assert_eq!(
                std::fs::read_link(&lock_link).unwrap(),
                fresh_source.join("auth.lock")
            );
        }
    }

    // Existing regular state.db inside an isolated home must never be clobbered.
    let guarded_isolated = dir.path().join("guarded-isolated");
    std::fs::create_dir_all(&guarded_isolated).unwrap();
    let guarded_db = guarded_isolated.join("state.db");
    std::fs::write(&guarded_db, b"existing-isolated-db").unwrap();
    link_source_hermes_state_and_auth(&source_home, &guarded_isolated).unwrap();
    assert!(!std::fs::symlink_metadata(&guarded_db)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(std::fs::read(&guarded_db).unwrap(), b"existing-isolated-db");

    // Source config.yaml, .env, and auth.json remain byte-for-byte untouched!
    assert_eq!(
        std::fs::read_to_string(&source_cfg).unwrap(),
        source_cfg_before
    );
    assert_eq!(
        std::fs::read_to_string(&source_env).unwrap(),
        source_env_before
    );
    assert_eq!(
        std::fs::read_to_string(&source_auth).unwrap(),
        source_auth_before
    );
}

#[test]
fn antigravity_headed_composes_custom_settings_and_fails_closed_on_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("state");
    let cwd = dir.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let user_settings_path = dir.path().join("user-agy-settings.json");
    std::fs::write(
        &user_settings_path,
        r#"{"permissions":{"deny":["mcp(user-disabled/*)"]}}"#,
    )
    .unwrap();
    let custom_settings_path = cwd.join("custom-headed-settings.json");
    let custom_before = r#"{
  "agentMode": "auto",
  "trustedWorkspaces": ["/extra/workspace"],
  "permissions": {
    "allow": ["Bash(git status)"],
    "deny": ["Bash(rm -rf *)"]
  }
}"#;
    std::fs::write(&custom_settings_path, custom_before).unwrap();

    let hub = sample_hub();
    let sid = SessionId("s_agy_headed_custom".into());
    let plugin_server = mcp_hub_server_name_for_session(&sid.0);

    for (idx, raw_args) in [
        vec![
            "--mode".into(),
            "auto".into(),
            "--settings".into(),
            "custom-headed-settings.json".into(),
        ],
        vec![
            "--mode".into(),
            "auto".into(),
            format!("--settings={}", custom_settings_path.display()),
            "--".into(),
            "prompt-tail".into(),
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let (resolved_custom, mut remaining) =
            resolve_headed_antigravity_settings_override(&raw_args, &cwd).unwrap();
        let resolved_custom = resolved_custom.expect("custom settings path extracted");
        assert_eq!(resolved_custom, custom_settings_path);

        let paths =
            AntigravityNativeBridgePaths::new(&state_root, &SessionId(format!("{}_{idx}", sid.0)));
        let session_for_idx = SessionId(format!("{}_{idx}", sid.0));
        let expected_server = mcp_hub_server_name_for_session(&session_for_idx.0);
        let composed = write_launch_bridge_with_custom_settings_and_mcp_hub(
            &paths,
            &cwd,
            &[],
            Some(&user_settings_path),
            Some(&resolved_custom),
            "alpha",
            Some(&session_for_idx),
            "proj",
            "/usr/bin/nexus",
            "ck_1",
            "agy",
            Some(&hub),
        )
        .unwrap();

        append_antigravity_settings_arg(&mut remaining, &paths);
        let settings_flags: Vec<_> = remaining
            .iter()
            .take_while(|a| a.as_str() != "--")
            .filter(|a| a.as_str() == "--settings" || a.starts_with("--settings="))
            .collect();
        assert_eq!(settings_flags.len(), 1);
        let flag_idx = remaining
            .windows(2)
            .position(|w| w[0] == "--settings")
            .expect("composed --settings arg");
        assert_eq!(
            Path::new(&remaining[flag_idx + 1]),
            paths.settings_path.as_path()
        );
        if let Some(sep_idx) = remaining.iter().position(|a| a == "--") {
            assert!(flag_idx < sep_idx, "--settings must precede --");
        }

        assert_eq!(composed["agentMode"], "auto");
        assert_eq!(composed["showFeedbackSurvey"], false);
        assert!(
            composed.get("mcp").is_none(),
            "composed headed settings must not emit unknown top-level `mcp` key: {composed}"
        );
        let trusted: Vec<&str> = composed["trustedWorkspaces"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(trusted.contains(&"/extra/workspace"));
        assert!(trusted.contains(&cwd.to_string_lossy().as_ref()));

        let allow = composed["permissions"]["allow"].as_array().unwrap();
        assert!(allow.iter().any(|v| v.as_str() == Some("Bash(git status)")));
        let expected_perm = format!("mcp({expected_server}/*)");
        assert!(allow.iter().any(|v| v.as_str() == Some(&expected_perm)));
        let deny: Vec<&str> = composed["permissions"]["deny"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(deny.contains(&"Bash(rm -rf *)"));
        assert!(deny.contains(&"mcp(nexus-bus/*)"));
        for suppressed in hub.suppressed_servers_for_launch() {
            let rule = format!("mcp({suppressed}/*)");
            assert!(deny.contains(&rule.as_str()), "missing deny rule {rule}");
        }
        assert!(!deny.contains(&expected_perm.as_str()));
        let base_plugin_perm = format!("mcp({plugin_server}/*)");
        assert!(!deny.contains(&base_plugin_perm.as_str()));
    }

    assert_eq!(
        std::fs::read_to_string(&custom_settings_path).unwrap(),
        custom_before,
        "operator custom settings file must never be mutated"
    );

    // Invalid/conflicting --settings args and missing/malformed files fail closed.
    assert!(resolve_headed_antigravity_settings_override(&["--settings".into()], &cwd).is_err());
    let other_path = cwd.join("other.json");
    std::fs::write(&other_path, "{}").unwrap();
    assert!(resolve_headed_antigravity_settings_override(
        &[
            "--settings".into(),
            custom_settings_path.to_string_lossy().into_owned(),
            "--settings".into(),
            other_path.to_string_lossy().into_owned(),
        ],
        &cwd
    )
    .is_err());
    let bad_json = cwd.join("bad.json");
    std::fs::write(&bad_json, "{not json").unwrap();
    let bad_mcp = cwd.join("bad-mcp.json");
    std::fs::write(&bad_mcp, r#"{"mcp":{"excluded":["playwright"]}}"#).unwrap();
    let bad_mcp_err = write_launch_bridge_with_custom_settings_and_mcp_hub(
        &AntigravityNativeBridgePaths::new(&state_root, &SessionId("s_bad_mcp".into())),
        &cwd,
        &[],
        Some(&user_settings_path),
        Some(&bad_mcp),
        "alpha",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        Some(&hub),
    )
    .expect_err("custom --settings containing unsupported top-level `mcp` key must fail closed");
    assert!(
        bad_mcp_err.to_string().contains("\"mcp\""),
        "unexpected error: {bad_mcp_err}"
    );
    assert!(write_launch_bridge_with_custom_settings_and_mcp_hub(
        &AntigravityNativeBridgePaths::new(&state_root, &SessionId("s_bad".into())),
        &cwd,
        &[],
        Some(&user_settings_path),
        Some(&bad_json),
        "alpha",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        Some(&hub),
    )
    .is_err());
    assert!(write_launch_bridge_with_custom_settings_and_mcp_hub(
        &AntigravityNativeBridgePaths::new(&state_root, &SessionId("s_missing".into())),
        &cwd,
        &[],
        Some(&user_settings_path),
        Some(&cwd.join("does-not-exist.json")),
        "alpha",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        Some(&hub),
    )
    .is_err());
}

#[test]
fn antigravity_headed_auto_trusts_agent_folders_and_preserves_user_trusted_workspaces() {
    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("nexus-home");
    let owned_agents_root = state_root.join("agents");
    let agent_cwd = owned_agents_root.join("a_s_nimbus/sessions/s_nimbus");
    let peer_agent_dir = owned_agents_root.join("a_s_triage/sessions/s_triage");
    let lookalike_dot_nexus = dir.path().join("user-repo/.nexus/agents/a_fake");
    let lookalike_agents_a = dir.path().join("user-repo/agents/a_fake");
    let untrusted_user_repo = dir.path().join("untrusted-repo");
    let outside_target = dir.path().join("outside-secret");
    std::fs::create_dir_all(&agent_cwd).unwrap();
    std::fs::create_dir_all(&peer_agent_dir).unwrap();
    std::fs::create_dir_all(&lookalike_dot_nexus).unwrap();
    std::fs::create_dir_all(&lookalike_agents_a).unwrap();
    std::fs::create_dir_all(&untrusted_user_repo).unwrap();
    std::fs::create_dir_all(&outside_target).unwrap();

    // Parent-traversal attempt originating inside owned_agents_root escaping to outside_target.
    let traversal_escape = format!("{}/../../../outside-secret", peer_agent_dir.display());
    // Symlink placed inside owned_agents_root pointing outside the owned root.
    let symlink_escape = owned_agents_root.join("a_escape");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_target, &symlink_escape).unwrap();

    let user_settings_path = dir.path().join("user-settings.json");
    std::fs::write(
        &user_settings_path,
        r#"{"trustedWorkspaces":["/home/user/trusted-repo"],"permissions":{"allow":["Bash(ls)"]}}"#,
    )
    .unwrap();
    let custom_settings_path = dir.path().join("custom-settings.json");
    std::fs::write(
        &custom_settings_path,
        r#"{"trustedWorkspaces":["/home/user/custom-trusted"],"theme":"dark"}"#,
    )
    .unwrap();

    let hub = sample_hub();
    let sid = SessionId("s_nimbus".into());
    let paths = AntigravityNativeBridgePaths::new(&state_root, &sid);
    let mut extras = vec![
        peer_agent_dir.to_string_lossy().into_owned(),
        lookalike_dot_nexus.to_string_lossy().into_owned(),
        lookalike_agents_a.to_string_lossy().into_owned(),
        untrusted_user_repo.to_string_lossy().into_owned(),
        traversal_escape.clone(),
    ];
    #[cfg(unix)]
    extras.push(symlink_escape.to_string_lossy().into_owned());

    let canon_cwd = std::fs::canonicalize(&agent_cwd).unwrap();
    let canon_peer = std::fs::canonicalize(&peer_agent_dir).unwrap();
    let canon_outside = std::fs::canonicalize(&outside_target).unwrap();

    for (label, custom_opt) in [
        ("no-custom", None),
        ("with-custom", Some(custom_settings_path.as_path())),
    ] {
        let settings = write_launch_bridge_with_custom_settings_and_mcp_hub(
            &paths,
            &agent_cwd,
            &extras,
            Some(&user_settings_path),
            custom_opt,
            "nimbus",
            Some(&sid),
            "proj",
            "/usr/bin/nexus",
            "ck_nimbus",
            "agy",
            Some(&hub),
        )
        .unwrap();
        let trusted: Vec<&str> = settings["trustedWorkspaces"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(
            trusted.contains(&canon_cwd.to_str().unwrap()),
            "{label}: own session cwd must be trusted: {trusted:?}"
        );
        assert!(
            trusted.contains(&canon_peer.to_str().unwrap()),
            "{label}: genuine daemon-owned agent folder must be trusted: {trusted:?}"
        );
        assert!(
            trusted.contains(&"/home/user/trusted-repo"),
            "{label}: user-trusted workspace must be preserved: {trusted:?}"
        );
        if custom_opt.is_some() {
            assert!(
                trusted.contains(&"/home/user/custom-trusted"),
                "{label}: custom-settings trusted workspace must be preserved: {trusted:?}"
            );
        }
        for forbidden in [
            lookalike_dot_nexus.to_str().unwrap(),
            lookalike_agents_a.to_str().unwrap(),
            untrusted_user_repo.to_str().unwrap(),
            traversal_escape.as_str(),
            outside_target.to_str().unwrap(),
            canon_outside.to_str().unwrap(),
            symlink_escape.to_str().unwrap(),
        ] {
            assert!(
                !trusted.contains(&forbidden),
                "{label}: untrusted/lookalike/escaped path {forbidden:?} must NEVER be auto-trusted: {trusted:?}"
            );
        }
    }
}

#[test]
fn antigravity_headed_generated_settings_accepted_by_installed_agy_binary() {
    let agy_bin = std::env::var_os("NEXUS_AGY_BIN")
        .filter(|v| !v.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("PATH").and_then(|paths| {
                std::env::split_paths(&paths)
                    .map(|p| p.join("agy"))
                    .find(|cand| cand.is_file())
            })
        });
    let Some(agy_bin) = agy_bin else {
        eprintln!("skipping live agy --settings validation: `agy` not installed on PATH");
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let state_root = dir.path().join("state");
    let cwd = dir.path().join(".nexus/agents/a_s_live/sessions/s_live");
    std::fs::create_dir_all(&cwd).unwrap();
    let hub = sample_hub();
    let sid = SessionId("s_live".into());
    let paths = AntigravityNativeBridgePaths::new(&state_root, &sid);
    let settings = write_launch_bridge_with_user_settings_and_mcp_hub(
        &paths,
        &cwd,
        &[],
        None,
        "nimbus-probe",
        Some(&sid),
        "proj",
        "/usr/bin/nexus",
        "ck_live",
        "agy",
        Some(&hub),
    )
    .unwrap();
    assert!(settings.get("mcp").is_none());

    let output = std::process::Command::new(&agy_bin)
        .arg("--settings")
        .arg(&paths.settings_path)
        .arg("mcp")
        .arg("list")
        .output()
        .expect("run installed agy binary against generated --settings file");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "real agy rejected generated --settings ({}): status={:?} stdout={stdout:?} stderr={stderr:?}",
        paths.settings_path.display(),
        output.status.code()
    );
    assert!(
        !stderr.contains("unknown setting"),
        "real agy reported unknown setting: {stderr}"
    );

    let plugin_dir = cwd
        .join(".agents")
        .join("plugins")
        .join(plugin_name_for_session(Some(&sid)));
    let validate = std::process::Command::new(&agy_bin)
        .arg("plugin")
        .arg("validate")
        .arg("--strict")
        .arg(&plugin_dir)
        .output()
        .expect("run installed agy plugin validate --strict against generated plugin dir");
    let v_stdout = String::from_utf8_lossy(&validate.stdout);
    let v_stderr = String::from_utf8_lossy(&validate.stderr);
    assert!(
        validate.status.success(),
        "real agy plugin validate --strict rejected generated plugin ({}): status={:?} stdout={v_stdout:?} stderr={v_stderr:?}",
        plugin_dir.display(),
        validate.status.code()
    );
}
