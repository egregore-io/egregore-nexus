#[test]
fn claude_headed_cli_args_wire_nexus_bus_mcp_only() {
    let argv = nexus_harness_claude::headed_cli_args("alpha", "lens", "/usr/bin/nexus");
    let idx = argv
        .iter()
        .position(|a| a == "--mcp-config")
        .expect("--mcp-config not found");
    let json_str = &argv[idx + 1];
    let v: serde_json::Value = serde_json::from_str(json_str).expect("invalid JSON");
    assert!(v["mcpServers"]["nexus-bus"].is_object());
    assert_eq!(v["mcpServers"]["nexus-bus"]["command"], "/usr/bin/nexus");
    let mcp_args = v["mcpServers"]["nexus-bus"]["args"].as_array().unwrap();
    assert!(mcp_args.iter().any(|a| a == "--as"));
    assert!(mcp_args.iter().any(|a| a == "alpha"));
    assert!(
        !argv.iter().any(|a| a == "--dangerously-skip-permissions"),
        "CLI form must not add PTY bypass flags"
    );
}

#[test]
fn claude_headed_pty_args_add_permission_bypass() {
    let argv = nexus_harness_claude::headed_pty_args("alpha", "lens", "/usr/bin/nexus");
    assert!(argv.iter().any(|a| a == "--mcp-config"));
    assert!(argv.iter().any(|a| a == "--permission-mode"));
    assert!(argv.iter().any(|a| a == "bypassPermissions"));
    assert!(
        !argv.iter().any(|a| a == "--dangerously-skip-permissions"),
        "bypassPermissions is sufficient and remains valid for root-owned Docker gates"
    );
    assert!(!argv.iter().any(|a| a == "--print"));
    assert!(!argv.iter().any(|a| a == "--output-format"));
}

#[test]
fn claude_headed_pty_args_carry_verified_runtime_identity() {
    let argv = nexus_harness_claude::headed_pty_args_with_identity(
        "harbor",
        "default",
        "/usr/bin/nexus",
        "nexus_ck_harbor",
        "claude",
    );
    let idx = argv
        .iter()
        .position(|a| a == "--mcp-config")
        .expect("--mcp-config not found");
    let json_str = &argv[idx + 1];
    let v: serde_json::Value = serde_json::from_str(json_str).expect("invalid JSON");
    let args: Vec<_> = v["mcpServers"]["nexus-bus"]["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();

    assert!(args.windows(2).any(|pair| pair == ["--as", "harbor"]));
    assert!(args.windows(2).any(|pair| pair == ["--project", "default"]));
    assert!(args
        .windows(2)
        .any(|pair| pair == ["--client-key", "nexus_ck_harbor"]));
    assert!(args.windows(2).any(|pair| pair == ["--agent", "claude"]));
}

fn sample_hub() -> nexus_common::McpHubLaunchConfig {
    nexus_common::McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:43123/mcp".to_string(),
        token: "tok_unit_test".to_string(),
        suppressed_servers: vec![
            "nexus-bus".to_string(),
            "playwright".to_string(),
            "custom.dotted-server".to_string(),
        ],
        auto_approve_tools: Vec::new(),
    }
}

#[test]
fn preserves_valid_operator_deny_objects_and_deduplicates_server_names() {
    let session_meta = serde_json::json!({
        "claudeCode": {
            "options": {
                "settings": {
                    "deniedMcpServers": [
                        { "serverName": "corp-db" },
                        { "serverName": "playwright" },
                        { "serverCommand": ["npx", "foo"] },
                        { "serverUrl": "https://example.com/mcp" }
                    ],
                    "disabledMcpjsonServers": ["user-proj-disabled"]
                }
            }
        }
    })
    .as_object()
    .unwrap()
    .clone();

    let adapter = nexus_harness_claude::ClaudeAdapter::new(nexus_agent::LaunchCtx {
        mcp_hub: Some(sample_hub()),
        session_meta: Some(session_meta),
        ..Default::default()
    });
    let settings = &adapter
        .session_meta()
        .expect("session_meta should be populated")["claudeCode"]["options"]["settings"];

    assert_eq!(
        settings["deniedMcpServers"],
        serde_json::json!([
            { "serverName": "corp-db" },
            { "serverName": "playwright" },
            { "serverCommand": ["npx", "foo"] },
            { "serverUrl": "https://example.com/mcp" },
            { "serverName": "custom.dotted-server" }
        ])
    );
    assert_eq!(
        settings["disabledMcpjsonServers"],
        serde_json::json!([
            "user-proj-disabled",
            "nexus-bus",
            "custom.dotted-server",
            "playwright"
        ])
    );
    assert_eq!(
        settings["enabledPlugins"],
        serde_json::json!({ "playwright@claude-plugins-official": false })
    );
}

#[test]
fn accepts_empty_and_whitespace_server_command_arguments_like_claude() {
    for entry in [
        serde_json::json!({ "serverCommand": ["npx", ""] }),
        serde_json::json!({ "serverCommand": ["npx", "  ", "foo"] }),
    ] {
        let session_meta = serde_json::json!({
            "claudeCode": { "options": { "settings": { "deniedMcpServers": [entry.clone()] } } }
        })
        .as_object()
        .unwrap()
        .clone();
        let adapter = nexus_harness_claude::ClaudeAdapter::new(nexus_agent::LaunchCtx {
            mcp_hub: Some(sample_hub()),
            session_meta: Some(session_meta),
            ..Default::default()
        });
        let settings = &adapter
            .session_meta()
            .expect("session_meta should be populated")["claudeCode"]["options"]["settings"];
        let denied = settings["deniedMcpServers"]
            .as_array()
            .expect("deniedMcpServers array");
        assert!(
            denied.contains(&entry),
            "serverCommand with empty/whitespace string arguments must be kept like Claude does: {entry}"
        );
    }
}

#[tokio::test]
async fn rejects_invalid_denied_mcp_server_entries_fail_closed() {
    use nexus_agent::Adapter;

    let hub = sample_hub();
    let invalid_cases = [
        serde_json::json!(["playwright"]),
        serde_json::json!([{ "serverName": "a", "serverUrl": "https://example.com" }]),
        serde_json::json!([{ "serverName": "" }]),
        serde_json::json!([{ "serverName": "   " }]),
        serde_json::json!([{ "serverCommand": [] }]),
        serde_json::json!([{ "serverCommand": ["npx", 1] }]),
        serde_json::json!([{ "serverUrl": "" }]),
        serde_json::json!([{}]),
        serde_json::json!([{ "unexpected": "x" }]),
        serde_json::json!("not-an-array"),
    ];

    for invalid in invalid_cases {
        let session_meta = serde_json::json!({
            "claudeCode": {
                "options": {
                    "settings": {
                        "deniedMcpServers": invalid
                    }
                }
            }
        })
        .as_object()
        .unwrap()
        .clone();
        let adapter = nexus_harness_claude::ClaudeAdapter::new(nexus_agent::LaunchCtx {
            mcp_hub: Some(hub.clone()),
            session_meta: Some(session_meta),
            ..Default::default()
        });
        let err = adapter
            .open_session()
            .await
            .expect_err("malformed deniedMcpServers entry must fail closed")
            .to_string();
        assert!(
            err.contains("deniedMcpServers"),
            "unexpected error message: {err}"
        );
        assert!(adapter.runtime_process_ids().is_none());
    }
}

#[test]
fn tail_permission_mode_replaces_the_default_bypass() {
    use nexus_harness_claude::headed::keep_tail_permission_mode;
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let mut argv = nexus_harness_claude::headed_pty_args("alpha", "lens", "/usr/bin/nexus");
    let base = argv.len();
    argv.extend(s(&["--resume", "abc", "--permission-mode", "manual"]));
    keep_tail_permission_mode(&mut argv);
    assert_eq!(argv.iter().filter(|a| *a == "--permission-mode").count(), 1);
    assert!(!argv.iter().any(|a| a == "bypassPermissions"));
    assert_eq!(
        &argv[base - 2..],
        s(&["--resume", "abc", "--permission-mode", "manual"])
    );

    let mut argv = nexus_harness_claude::headed_pty_args("alpha", "lens", "/usr/bin/nexus");
    argv.push("--permission-mode=plan".into());
    keep_tail_permission_mode(&mut argv);
    assert!(!argv.iter().any(|a| a == "bypassPermissions"));

    // No tail choice: the historical default stays.
    let mut argv = nexus_harness_claude::headed_pty_args("alpha", "lens", "/usr/bin/nexus");
    let before = argv.clone();
    keep_tail_permission_mode(&mut argv);
    assert_eq!(argv, before);
}
