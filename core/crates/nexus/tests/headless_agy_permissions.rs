//! T-1178 Item 3: Headed/headless permission & MCP env parity for the same `agy` agent.

use std::time::Duration;

use nexus::daemon::hook_decisions::{HeadlessAcpDecisionPort, HookDecisionBroker};
use nexus_agent::adapter::engine::LaunchCtx;
use nexus_common::{McpHubLaunchConfig, NEXUS_MCP_TOKEN_ENV};
use nexus_contracts::SessionId;
use nexus_harness_antigravity::harness::AntigravityAdapter;
use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
use nexus_harness_core::{
    HarnessMode, HookDecisionPort, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord,
};
use serde_json::json;

fn perm_request(
    runtime_id: &str,
    request_id: &str,
    tool_call_id: &str,
    title: &str,
    raw_input: serde_json::Value,
) -> PermissionRequestRecord {
    PermissionRequestRecord {
        request_id: request_id.into(),
        session_id: runtime_id.into(),
        runtime_id: runtime_id.into(),
        harness: "agy".into(),
        mode: HarnessMode::HeadlessAcp,
        tool_call_id: tool_call_id.into(),
        tool_title: Some(title.into()),
        deadline_ms: None,
        raw_input: Some(raw_input),
        options: vec![
            PermissionOptionSpec {
                option_id: "allow".into(),
                name: "Allow once".into(),
                kind: PermissionOptionKindSpec::AllowOnce,
            },
            PermissionOptionSpec {
                option_id: "reject".into(),
                name: "Reject".into(),
                kind: PermissionOptionKindSpec::RejectOnce,
            },
        ],
    }
}

#[test]
fn headless_agy_adapter_propagates_nexus_mcp_token_into_process_env() {
    let tmp = tempfile::tempdir().unwrap();
    let fake_bin = tmp.path().join("agy");
    std::fs::write(&fake_bin, "#!/bin/sh\nexit 0\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let ctx = LaunchCtx {
        cwd: Some(tmp.path().display().to_string()),
        env: vec![("NEXUS_AGY_BIN".into(), fake_bin.display().to_string())],
        mcp_hub: Some(McpHubLaunchConfig {
            hub_url: "http://127.0.0.1:4102/mcp".into(),
            token: "tok_t1178_secret".into(),
            suppressed_servers: vec![],
            auto_approve_tools: Vec::new(),
        }),
        ..Default::default()
    };
    let adapter = AntigravityAdapter::new(ctx);
    assert!(
        adapter
            .command()
            .env
            .iter()
            .any(|(k, v)| k == NEXUS_MCP_TOKEN_ENV && v == "tok_t1178_secret"),
        "headless agy acp launch env MUST carry NEXUS_MCP_TOKEN matching headed agy; env={:?}",
        adapter.command().env
    );
}

#[tokio::test]
async fn headless_agy_decision_port_honors_bridge_settings_allow_and_deny_rules() {
    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    let sid = SessionId("s_t1178_perm".into());
    let paths = AntigravityNativeBridgePaths::new(&nexus_home, &sid);
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    std::fs::write(
        &paths.settings_path,
        serde_json::to_vec_pretty(&json!({
            "permissions": {
                "allow": [
                    "command(nexus)",
                    "command(agy)",
                    "mcp(custom-tool/*)",
                    "mcp(blocked-tool/*)"
                ],
                "deny": [
                    "mcp(blocked-tool/*)"
                ]
            }
        }))
        .unwrap(),
    )
    .unwrap();

    // Point NEXUS_HOME at our temp nexus_home so default resolution finds the bridge settings.
    // (In production DaemonAcpHost passes nexus_home explicitly.)
    let prev_home = std::env::var("NEXUS_HOME").ok();
    std::env::set_var("NEXUS_HOME", &nexus_home);

    let broker = HookDecisionBroker::open(&nexus_home).unwrap();
    let port = HeadlessAcpDecisionPort::new(broker.clone(), "a_t1178_perm");

    // 1. Simple command matching `command(nexus)` in bridge settings MUST auto-allow without prompting.
    let allow_cmd = tokio::time::timeout(
        Duration::from_millis(250),
        port.request_permission(perm_request(
            &sid.0,
            "req_cmd_nexus",
            "call_1",
            "nexus dm triage -m hi",
            json!({ "CommandLine": "nexus dm triage -m hi" }),
        )),
    )
    .await;
    assert!(
        matches!(
            allow_cmd,
            Ok(Ok(PermissionDecisionOutcome::Selected { ref option_id, .. })) if option_id == "allow"
        ),
        "simple command(nexus) from headed bridge settings must auto-allow in headless ACP; got {allow_cmd:?}"
    );

    // 2. Shell-chained command (`nexus ...; rm -rf /`) MUST fail closed (NOT auto-allow -> waits on broker).
    let chained = tokio::time::timeout(
        Duration::from_millis(120),
        port.request_permission(perm_request(
            &sid.0,
            "req_cmd_chained",
            "call_2",
            "nexus dm triage; rm -rf /",
            json!({ "CommandLine": "nexus dm triage; rm -rf /" }),
        )),
    )
    .await;
    assert!(
        chained.is_err(),
        "shell-chained command must NOT be auto-allowed by command(nexus); got {chained:?}"
    );

    // 3. Allowed MCP server `mcp(custom-tool/*)` MUST auto-allow.
    let allow_mcp = tokio::time::timeout(
        Duration::from_millis(250),
        port.request_permission(perm_request(
            &sid.0,
            "req_mcp_custom",
            "call_3",
            "MCP Tool ping",
            json!({ "ServerName": "custom-tool", "ToolName": "ping" }),
        )),
    )
    .await;
    assert!(
        matches!(
            allow_mcp,
            Ok(Ok(PermissionDecisionOutcome::Selected { ref option_id, .. })) if option_id == "allow"
        ),
        "allowed mcp(custom-tool/*) rule must auto-allow in headless ACP; got {allow_mcp:?}"
    );

    // 4. Denied MCP server `mcp(blocked-tool/*)` MUST NOT auto-allow even if also listed in allow.
    let denied_mcp = tokio::time::timeout(
        Duration::from_millis(120),
        port.request_permission(perm_request(
            &sid.0,
            "req_mcp_blocked",
            "call_4",
            "MCP Tool danger",
            json!({ "ServerName": "blocked-tool", "ToolName": "danger" }),
        )),
    )
    .await;
    assert!(
        denied_mcp.is_err(),
        "permissions.deny must take precedence over permissions.allow; got {denied_mcp:?}"
    );

    match prev_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}
