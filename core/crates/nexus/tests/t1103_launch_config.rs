//! T-1103 Phase 1: Per-agent launch-time config broker (settings, custom MCP servers,
//! T-913/T-921 MCP Hub grants, and launch-local skills) across Claude, Codex, agy, and OpenCode
//! without mutating global user config or polluting shared git repos.

use std::collections::BTreeMap;

use nexus::daemon::launch_config::{
    load_launch_config_snapshot, remove_launch_config_snapshot, save_launch_config_snapshot,
};
use nexus_common::McpHubLaunchConfig;
use nexus_contracts::{
    LaunchConfig, LaunchGrantEffect, LaunchHubGrant, LaunchMcpServerSpec, LaunchSkillSpec,
    SessionId, SpawnRequest, LAUNCH_CONFIG_VERSION,
};
use serde_json::{json, Map, Value};

fn sample_hub(suppressed: &[&str]) -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:41999/mcp".to_string(),
        token: "tok_test_t1103_secret".to_string(),
        suppressed_servers: suppressed.iter().map(|s| (*s).to_string()).collect(),
    }
}

fn sample_launch_config() -> LaunchConfig {
    let mut settings = Map::new();
    settings.insert("promptSuggestionEnabled".into(), json!(false));
    // Malicious caller attempt to clobber Nexus-owned hooks must be ignored / overridden by Nexus.
    settings.insert("hooks".into(), json!({ "SessionStart": [] }));

    let mut mcp_servers = BTreeMap::new();
    mcp_servers.insert(
        "custom-docs".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "/usr/local/bin/docs-mcp".to_string(),
            args: vec!["--read-only".to_string()],
            env: BTreeMap::from([("DOCS_MODE".to_string(), "strict".to_string())]),
        },
    );

    LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        settings: Some(settings),
        mcp_servers,
        hub_grants: vec![
            LaunchHubGrant {
                target: "chrome_devtools".to_string(),
                effect: LaunchGrantEffect::Allow,
            },
            LaunchHubGrant {
                target: "playwright".to_string(),
                effect: LaunchGrantEffect::Deny,
            },
        ],
        skills: vec![LaunchSkillSpec {
            name: "review-helper".to_string(),
            content: "---\nname: review-helper\ndescription: Helper\n---\n# Review\n".to_string(),
        }],
    }
}

#[test]
fn t1103_launch_config_validation_refuses_reserved_and_hub_suppressed_bypass() {
    let cfg = sample_launch_config();
    assert!(cfg.validate(&["chrome-devtools-mcp".into()]).is_ok());

    // SpawnRequest JSON roundtrip preserves launchConfig cleanly.
    let raw = json!({
        "kind": "claude",
        "name": "worker-1",
        "launchConfig": cfg,
    });
    let parsed: SpawnRequest = serde_json::from_value(raw).expect("SpawnRequest with launchConfig");
    assert_eq!(parsed.launch_config.as_ref(), Some(&cfg));

    // Reject custom MCP colliding with reserved nexus-bus.
    let mut bad_bus = cfg.clone();
    bad_bus.mcp_servers.insert(
        "nexus-bus".into(),
        LaunchMcpServerSpec::Stdio {
            command: "/bin/false".into(),
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    assert!(bad_bus.validate(&[]).is_err());

    // Reject custom MCP colliding with an active Hub-suppressed provider (T-913 bypass attempt).
    let mut bad_bypass = cfg.clone();
    bad_bypass.mcp_servers.insert(
        "chrome-devtools-mcp".into(),
        LaunchMcpServerSpec::Stdio {
            command: "npx".into(),
            args: vec!["chrome-devtools-mcp".into()],
            env: BTreeMap::new(),
        },
    );
    assert!(bad_bypass
        .validate(&["chrome-devtools-mcp".into()])
        .is_err());

    // Reject path-traversal or reserved skill names.
    let mut bad_skill = cfg.clone();
    bad_skill.skills.push(LaunchSkillSpec {
        name: "../escape".into(),
        content: "# bad".into(),
    });
    assert!(bad_skill.validate(&[]).is_err());
}

#[test]
fn t1103_claude_launch_config_injects_settings_mcp_and_plugin_skills_without_touching_global() {
    let tmp = tempfile::tempdir().unwrap();
    let state_root = tmp.path().join("nexus-home");
    let fake_repo = tmp.path().join("shared-repo");
    std::fs::create_dir_all(&fake_repo).unwrap();
    let sid = SessionId("s_t1103_claude".into());
    let paths = nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(&state_root, &sid);
    let hub = sample_hub(&["chrome-devtools-mcp"]);
    let cfg = sample_launch_config();

    let settings = nexus_harness_claude::native::bridge::write_launch_settings_with_launch_config(
        &paths,
        Some(&hub),
        "worker-1",
        "proj",
        "/usr/local/bin/nexus",
        "ck_1",
        "claude",
        None,
        Some(&cfg),
    )
    .expect("write Claude launch settings");

    assert_eq!(settings.get("promptSuggestionEnabled"), Some(&json!(false)));
    assert!(
        settings
            .pointer("/hooks/SessionStart")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty()),
        "Nexus hooks must never be clobbered by caller settings"
    );
    assert!(settings.get("statusLine").is_some());

    let mcp_path = nexus_harness_claude::native::bridge::write_mcp_hub_config_with_launch_config(
        &paths,
        &hub,
        Some(&cfg),
    )
    .expect("write Claude mcp-config.json");
    let mcp_json: Value = serde_json::from_str(&std::fs::read_to_string(&mcp_path).unwrap()).unwrap();
    assert!(mcp_json.pointer("/mcpServers/nexus-bus").is_some());
    assert_eq!(
        mcp_json.pointer("/mcpServers/custom-docs/command"),
        Some(&json!("/usr/local/bin/docs-mcp"))
    );

    let plugin_dir =
        nexus_harness_claude::native::bridge::materialize_launch_skills_plugin(&paths, &cfg.skills)
            .expect("materialize Claude launch-local skills plugin")
            .expect("skills plugin dir");
    assert!(plugin_dir.join("skills/review-helper/SKILL.md").is_file());
    assert!(
        !fake_repo.join(".claude").exists(),
        "shared repo cwd must never be polluted by launch-local skills"
    );
}

#[test]
fn t1103_codex_agy_opencode_launch_config_injection_and_snapshot_persistence() {
    let tmp = tempfile::tempdir().unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    let private_cwd = tmp.path().join("private-cwd");
    std::fs::create_dir_all(&private_cwd).unwrap();
    let sid = SessionId("s_t1103_multi".into());
    let hub = sample_hub(&["chrome-devtools-mcp"]);
    let cfg = sample_launch_config();

    // 1. Atomic 0600 per-runtime snapshot persistence for revive / mode-switch continuity.
    save_launch_config_snapshot(&nexus_home, &sid, &cfg).expect("save snapshot");
    assert_eq!(
        load_launch_config_snapshot(&nexus_home, &sid).expect("load snapshot"),
        Some(cfg.clone())
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = nexus_home
            .join("launch-configs")
            .join(format!("{}.json", sid.0));
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    remove_launch_config_snapshot(&nexus_home, &sid).expect("remove snapshot");
    assert_eq!(
        load_launch_config_snapshot(&nexus_home, &sid).unwrap(),
        None
    );

    // 2. Codex: TOML -c overrides for settings + custom MCP (protecting nexus-bus & suppressed).
    let codex_args = nexus_harness_codex::headed::headed_pty_args_with_launch_config(
        Some(&hub),
        Some(&cfg),
    )
    .expect("codex launch config args");
    assert!(codex_args
        .iter()
        .any(|a| a.contains("promptSuggestionEnabled = false")));
    assert!(codex_args
        .iter()
        .any(|a| a.contains("mcp_servers.custom-docs=") && a.contains("/usr/local/bin/docs-mcp")));
    assert!(codex_args
        .iter()
        .any(|a| a.contains("mcp_servers.nexus-bus=")));

    // 3. Antigravity (agy): bridge settings merge + custom MCP in nx-<8hex>/mcp_config.json + skills.
    let agy_paths =
        nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
            &nexus_home,
            &sid,
        );
    let agy_settings =
        nexus_harness_antigravity::native::bridge::write_launch_bridge_with_launch_config(
            &agy_paths,
            &private_cwd,
            &[],
            None,
            "worker-1",
            Some(&sid),
            "proj",
            "/usr/local/bin/nexus",
            "ck_1",
            "agy",
            Some(&hub),
            Some(&cfg),
        )
        .expect("write agy launch bridge with launch config");
    assert_eq!(
        agy_settings.get("promptSuggestionEnabled"),
        Some(&json!(false))
    );
    let plugin_name =
        nexus_harness_antigravity::native::bridge::plugin_name_for_session(Some(&sid));
    let pdir = private_cwd.join(".agents/plugins").join(&plugin_name);
    let agy_mcp: Value =
        serde_json::from_str(&std::fs::read_to_string(pdir.join("mcp_config.json")).unwrap())
            .unwrap();
    assert!(agy_mcp.pointer("/mcpServers/nexus-bus").is_some());
    assert_eq!(
        agy_mcp.pointer("/mcpServers/custom-docs/command"),
        Some(&json!("/usr/local/bin/docs-mcp"))
    );
    assert!(pdir.join("skills/review-helper/SKILL.md").is_file());

    // 4. OpenCode: OPENCODE_CONFIG_CONTENT merges settings + custom MCP underneath Nexus's nexus-bus.
    let merged_oc = nexus_agent::adapter::opencode::harness::merge_launch_config_into_opencode_json(
        json!({ "mcp": { "nexus-bus": { "type": "remote", "url": "http://127.0.0.1:41999/mcp" } } }),
        &cfg,
        &hub.suppressed_servers,
    )
    .expect("merge OpenCode launch config");
    assert_eq!(merged_oc.get("promptSuggestionEnabled"), Some(&json!(false)));
    assert!(merged_oc.pointer("/mcp/nexus-bus").is_some());
    assert!(merged_oc.pointer("/mcp/custom-docs").is_some());
}

#[test]
fn t1103_headless_acp_mcp_servers_and_revive_request_roundtrip() {
    let mut cfg = sample_launch_config();
    cfg.mcp_servers.insert(
        "remote-rag".to_string(),
        LaunchMcpServerSpec::Http {
            url: "https://rag.internal/mcp".to_string(),
            headers: BTreeMap::from([("X-Key".to_string(), "k1".to_string())]),
        },
    );

    // ReviveRequest accepts optional launchConfig for explicit operator resume.
    let raw_revive = json!({
        "sessionId": "s_t1103_revive",
        "launchConfig": cfg,
    });
    let revive: nexus_contracts::ReviveRequest =
        serde_json::from_value(raw_revive).expect("ReviveRequest with launchConfig");
    assert_eq!(revive.launch_config.as_ref(), Some(&cfg));

    // Shared ACP mcpServers builder injects validated stdio + http custom MCPs alongside nexus-bus.
    let ctx = nexus_agent::adapter::engine::LaunchCtx {
        mcp_hub: Some(sample_hub(&["chrome-devtools-mcp"])),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    };
    let http_cap_servers =
        nexus_agent::adapter::engine::bus_mcp_servers_for_capabilities(&ctx, true);
    assert_eq!(http_cap_servers.len(), 3, "nexus-bus + custom-docs + remote-rag");

    let stdio_only_servers =
        nexus_agent::adapter::engine::bus_mcp_servers_for_capabilities(&ctx, false);
    assert_eq!(
        stdio_only_servers.len(),
        2,
        "nexus-bus + custom-docs (http server omitted when harness lacks http mcp capability)"
    );

    // Hub-suppressed bypass entry is never emitted into ACP mcpServers.
    let mut bypass_cfg = cfg;
    bypass_cfg.mcp_servers.insert(
        "chrome-devtools-mcp".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "npx".to_string(),
            args: vec!["chrome-devtools-mcp".to_string()],
            env: BTreeMap::new(),
        },
    );
    let bypass_ctx = nexus_agent::adapter::engine::LaunchCtx {
        mcp_hub: Some(sample_hub(&["chrome-devtools-mcp"])),
        launch_config: Some(bypass_cfg),
        ..Default::default()
    };
    let safe_servers =
        nexus_agent::adapter::engine::bus_mcp_servers_for_capabilities(&bypass_ctx, true);
    assert_eq!(
        safe_servers.len(),
        1,
        "invalid/bypass launchConfig must not inject custom ACP MCP servers"
    );
}
