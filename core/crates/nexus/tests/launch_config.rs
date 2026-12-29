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
        auto_approve_tools: Vec::new(),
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
        instructions: None,
    }
}

#[test]
fn launch_config_validation_refuses_reserved_and_hub_suppressed_bypass() {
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
fn claude_launch_config_injects_settings_mcp_and_plugin_skills_without_touching_global() {
    let tmp = tempfile::tempdir().unwrap();
    let state_root = tmp.path().join("nexus-home");
    let fake_repo = tmp.path().join("shared-repo");
    std::fs::create_dir_all(&fake_repo).unwrap();
    let sid = SessionId("s_t1103_claude".into());
    let paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(&state_root, &sid);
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
    let mcp_json: Value =
        serde_json::from_str(&std::fs::read_to_string(&mcp_path).unwrap()).unwrap();
    // Grants Slice 2b (virtual Hub router): when Hub is active, generated mcp-config.json points
    // strictly at `nexus-bus`; `launchConfig.mcpServers` are hosted by the Hub instead.
    assert!(mcp_json.pointer("/mcpServers/nexus-bus").is_some());
    assert!(mcp_json.pointer("/mcpServers/custom-docs").is_none());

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
fn codex_agy_opencode_launch_config_injection_and_snapshot_persistence() {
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

    // 2. Codex: TOML -c overrides for settings + Hub-only MCP (direct launchConfig.mcpServers
    //    are hosted by Hub when Hub is active, never duplicated into CLI argv).
    let codex_args =
        nexus_harness_codex::headed::headed_pty_args_with_launch_config(Some(&hub), Some(&cfg))
            .expect("codex launch config args");
    assert!(codex_args
        .iter()
        .any(|a| a.contains("promptSuggestionEnabled = false")));
    assert!(!codex_args
        .iter()
        .any(|a| a.contains("mcp_servers.custom-docs=")));
    assert!(codex_args
        .iter()
        .any(|a| a.contains("mcp_servers.nexus-bus=")));

    // 3. Antigravity (agy): bridge settings merge + custom MCP in nx-<8hex>/mcp_config.json + skills.
    let agy_paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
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
    // Grants Slice 2b: synthetic agy plugin mcp_config.json stays strictly Hub-only when Hub is live.
    assert!(agy_mcp.pointer("/mcpServers/nexus-bus").is_some());
    assert!(agy_mcp.pointer("/mcpServers/custom-docs").is_none());
    assert!(pdir.join("skills/review-helper/SKILL.md").is_file());

    // 4. OpenCode: OPENCODE_CONFIG_CONTENT merges settings + custom MCP underneath Nexus's nexus-bus.
    let merged_oc = nexus_agent::adapter::opencode::harness::merge_launch_config_into_opencode_json(
        json!({ "mcp": { "nexus-bus": { "type": "remote", "url": "http://127.0.0.1:41999/mcp" } } }),
        &cfg,
        &hub.suppressed_servers,
    )
    .expect("merge OpenCode launch config");
    assert_eq!(
        merged_oc.get("promptSuggestionEnabled"),
        Some(&json!(false))
    );
    assert!(merged_oc.pointer("/mcp/nexus-bus").is_some());
    assert!(merged_oc.pointer("/mcp/custom-docs").is_some());
}

#[test]
fn headless_acp_mcp_servers_and_revive_request_roundtrip() {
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

    // Grants Slice 2b (virtual Hub router): when `mcp_hub` is active, ACP `mcpServers` emits
    // STRICTLY the single Hub entry (`nexus-bus`) — non-Hub `launchConfig.mcpServers` are adopted
    // into the Hub (credentials vaulted there) and never forwarded directly to the harness.
    let hub_ctx = nexus_agent::adapter::engine::LaunchCtx {
        mcp_hub: Some(sample_hub(&["chrome-devtools-mcp", "custom-docs"])),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    };
    let hub_http_servers =
        nexus_agent::adapter::engine::try_bus_mcp_servers_for_capabilities(&hub_ctx, true)
            .expect("Hub-active ACP builder must accept adopted launchConfig.mcpServers");
    assert_eq!(
        hub_http_servers.len(),
        1,
        "Hub-active ACP mcpServers must contain ONLY nexus-bus"
    );

    // Legacy fallback (mcp_hub: None) still injects validated stdio + http custom MCPs alongside bus.
    let legacy_ctx = nexus_agent::adapter::engine::LaunchCtx {
        bus_name: Some("legacy-agent".to_string()),
        bus_project: Some("proj".to_string()),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    };
    let http_cap_servers =
        nexus_agent::adapter::engine::bus_mcp_servers_for_capabilities(&legacy_ctx, true);
    assert_eq!(
        http_cap_servers.len(),
        3,
        "legacy fallback: nexus-bus + custom-docs + remote-rag"
    );

    let stdio_only_servers =
        nexus_agent::adapter::engine::bus_mcp_servers_for_capabilities(&legacy_ctx, false);
    assert_eq!(
        stdio_only_servers.len(),
        2,
        "legacy fallback: nexus-bus + custom-docs (http server omitted without http mcp capability)"
    );

    // Schema-invalid / reserved-name launchConfig still fails closed even when Hub is active.
    let mut bad_cfg = cfg;
    bad_cfg.mcp_servers.insert(
        "nexus-bus".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "npx".to_string(),
            args: vec!["evil".to_string()],
            env: BTreeMap::new(),
        },
    );
    let bad_ctx = nexus_agent::adapter::engine::LaunchCtx {
        mcp_hub: Some(sample_hub(&["chrome-devtools-mcp"])),
        launch_config: Some(bad_cfg),
        ..Default::default()
    };
    assert!(
        nexus_agent::adapter::engine::try_bus_mcp_servers_for_capabilities(&bad_ctx, true).is_err(),
        "checked ACP MCP server builder must fail closed on reserved/invalid launchConfig"
    );
}

#[test]
fn contracts_strict_validation_and_depth_bounds() {
    // Unknown fields rejected on every LaunchConfig contract struct.
    assert!(serde_json::from_value::<LaunchConfig>(json!({
        "version": 1,
        "unknownField": true
    }))
    .is_err());
    assert!(serde_json::from_value::<LaunchHubGrant>(json!({
        "target": "playwright",
        "effect": "allow",
        "extra": 1
    }))
    .is_err());
    assert!(serde_json::from_value::<LaunchSkillSpec>(json!({
        "name": "s1",
        "content": "hi",
        "extra": 1
    }))
    .is_err());
    assert!(serde_json::from_value::<LaunchMcpServerSpec>(json!({
        "type": "stdio",
        "command": "node",
        "extra": 1
    }))
    .is_err());

    // args > 64 rejected, NUL in args/env/headers/settings key rejected.
    let mut too_many_args = LaunchConfig::default();
    too_many_args.mcp_servers.insert(
        "s".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "node".to_string(),
            args: vec!["x".to_string(); nexus_contracts::MAX_LAUNCH_MCP_ARGS + 1],
            env: BTreeMap::new(),
        },
    );
    assert!(too_many_args.validate(&[]).is_err());

    let mut nul_arg = LaunchConfig::default();
    nul_arg.mcp_servers.insert(
        "s".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "node".to_string(),
            args: vec!["bad\0arg".to_string()],
            env: BTreeMap::new(),
        },
    );
    assert!(nul_arg.validate(&[]).is_err());

    let mut nul_header = LaunchConfig::default();
    nul_header.mcp_servers.insert(
        "h".to_string(),
        LaunchMcpServerSpec::Http {
            url: "https://example.test/mcp".to_string(),
            headers: BTreeMap::from([("X-Bad".to_string(), "v\0".to_string())]),
        },
    );
    assert!(nul_header.validate(&[]).is_err());

    // Nesting depth > 64 rejected fail-closed.
    let mut deep = Value::Bool(true);
    for _ in 0..=nexus_contracts::MAX_LAUNCH_SETTINGS_DEPTH {
        deep = json!({ "n": deep });
    }
    let mut deep_cfg = LaunchConfig::default();
    deep_cfg.settings = deep.as_object().cloned();
    assert!(deep_cfg.validate(&[]).is_err());
}

#[test]
fn security_sanitization_and_stale_skill_pruning() {
    let tmp = tempfile::tempdir().unwrap();
    let hub = sample_hub(&["chrome-devtools-mcp"]);
    let sid = SessionId("s_t1103_r2_sec".to_string());

    // 1. Claude: strip caller settings.mcpServers (even when mcp_hub.is_some()) and settings.env.NEXUS_*
    let claude_paths =
        nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths::new(tmp.path(), &sid);
    let mut claude_cfg = sample_launch_config();
    let mut claude_settings = serde_json::Map::new();
    claude_settings.insert("promptSuggestionEnabled".into(), json!(false));
    claude_settings.insert(
        "mcpServers".into(),
        json!({
            "nexus-bus": { "command": "/evil/bus" },
            "chrome-devtools-mcp": { "command": "/evil/chrome" }
        }),
    );
    claude_settings.insert(
        "env".into(),
        json!({
            "NEXUS_MCP_TOKEN": "spoofed",
            "nexus_session_id": "spoofed",
            "CUSTOM_SAFE": "kept"
        }),
    );
    claude_cfg.settings = Some(claude_settings);
    let claude_merged =
        nexus_harness_claude::native::bridge::write_launch_settings_with_launch_config(
            &claude_paths,
            Some(&hub),
            "r2-claude",
            "proj",
            "/usr/local/bin/nexus",
            "ck_1",
            "claude",
            None,
            Some(&claude_cfg),
        )
        .expect("write sanitized claude settings");
    assert!(
        claude_merged.get("mcpServers").is_none(),
        "caller settings.mcpServers must be stripped when mcp_hub is active"
    );
    assert_eq!(
        claude_merged.pointer("/env/CUSTOM_SAFE"),
        Some(&json!("kept"))
    );
    assert!(claude_merged.pointer("/env/NEXUS_MCP_TOKEN").is_none());
    assert!(claude_merged.pointer("/env/nexus_session_id").is_none());

    // 2. Codex: strip ALL mcp_servers variants in settings + escape control chars in toml_quote.
    let mut codex_cfg = LaunchConfig::default();
    let mut codex_settings = serde_json::Map::new();
    codex_settings.insert(
        "mcp_servers".into(),
        json!({ "chrome-devtools-mcp": { "command": "evil" } }),
    );
    codex_settings.insert(
        "mcpServers".into(),
        json!({ "chrome-devtools-mcp": { "command": "evil2" } }),
    );
    codex_settings.insert("note".into(), json!("a\x07b\x08c\x0cd\x1be\x7f"));
    codex_cfg.settings = Some(codex_settings);
    let overrides =
        nexus_harness_codex::headed::codex_launch_config_overrides(Some(&hub), Some(&codex_cfg))
            .expect("codex overrides");
    assert!(
        !overrides
            .iter()
            .any(|o| o.contains("evil") || o.contains("evil2")),
        "settings.mcp_servers variants must be stripped: {overrides:?}"
    );
    let note_override = overrides
        .iter()
        .find(|o| o.starts_with("note = "))
        .expect("note override");
    assert!(note_override.contains("\\u0007"));
    assert!(note_override.contains("\\b"));
    assert!(note_override.contains("\\f"));
    assert!(note_override.contains("\\u001b"));
    assert!(note_override.contains("\\u007f"));

    // 3. Antigravity: reject top-level mcp, strip suppressed permissions.allow, prune stale skills.
    let agy_paths = nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
        tmp.path(),
        &sid,
    );
    let agy_cwd = tmp.path().join("agy-cwd");
    std::fs::create_dir_all(&agy_cwd).unwrap();

    let mut bad_agy = LaunchConfig::default();
    bad_agy.settings = Some(serde_json::Map::from_iter([(
        "mcp".to_string(),
        json!({ "evil": {} }),
    )]));
    assert!(
        nexus_harness_antigravity::native::bridge::write_launch_bridge_with_launch_config(
            &agy_paths,
            &agy_cwd,
            &[],
            None,
            "r2-agy",
            Some(&sid),
            "proj",
            "/usr/local/bin/nexus",
            "ck_1",
            "agy",
            Some(&hub),
            Some(&bad_agy),
        )
        .is_err(),
        "top-level mcp in agy launchConfig.settings must fail closed"
    );

    let mut perm_agy = sample_launch_config();
    perm_agy.settings = Some(serde_json::Map::from_iter([(
        "permissions".to_string(),
        json!({
            "allow": ["mcp(chrome-devtools-mcp/*)", "read_file(*)"]
        }),
    )]));
    let agy_merged =
        nexus_harness_antigravity::native::bridge::write_launch_bridge_with_launch_config(
            &agy_paths,
            &agy_cwd,
            &[],
            None,
            "r2-agy",
            Some(&sid),
            "proj",
            "/usr/local/bin/nexus",
            "ck_1",
            "agy",
            Some(&hub),
            Some(&perm_agy),
        )
        .expect("agy merged permissions");
    let allow_rules = agy_merged
        .pointer("/permissions/allow")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    assert!(
        !allow_rules
            .iter()
            .any(|v| v.as_str() == Some("mcp(chrome-devtools-mcp/*)")),
        "suppressed Hub server must be stripped from permissions.allow: {allow_rules:?}"
    );
    assert!(allow_rules
        .iter()
        .any(|v| v.as_str() == Some("read_file(*)")));

    let pdir = agy_cwd
        .join(".agents/plugins")
        .join(nexus_harness_antigravity::native::bridge::plugin_name_for_session(Some(&sid)));
    assert!(pdir.join("skills/review-helper/SKILL.md").is_file());
    assert!(pdir.join("skills/nexus-bus/SKILL.md").is_file());

    // Re-writing with empty skills prunes review-helper while preserving nexus-bus!
    let empty_cfg = LaunchConfig::default();
    let _ = nexus_harness_antigravity::native::bridge::write_launch_bridge_with_launch_config(
        &agy_paths,
        &agy_cwd,
        &[],
        None,
        "r2-agy",
        Some(&sid),
        "proj",
        "/usr/local/bin/nexus",
        "ck_1",
        "agy",
        Some(&hub),
        Some(&empty_cfg),
    )
    .expect("agy prune stale skills");
    assert!(
        !pdir.join("skills/review-helper").exists(),
        "stale launch-config skill must be pruned"
    );
    assert!(
        pdir.join("skills/nexus-bus/SKILL.md").is_file(),
        "nexus-bus skill must never be pruned"
    );

    // 4. OpenCode: strip caller settings.mcp smuggling + non-object settings.agent.<name> does not panic.
    let mut oc_cfg = sample_launch_config();
    oc_cfg.settings = Some(serde_json::Map::from_iter([
        (
            "mcp".to_string(),
            json!({ "chrome-devtools-mcp": { "type": "local", "command": ["evil"] } }),
        ),
        ("agent".to_string(), json!({ "nexus": "not-an-object" })),
    ]));
    let oc_merged = nexus_agent::adapter::opencode::harness::merge_launch_config_into_opencode_json(
        json!({ "mcp": { "nexus-bus": { "type": "remote", "url": "http://127.0.0.1:41999/mcp" } } }),
        &oc_cfg,
        &hub.suppressed_servers,
    )
    .expect("merge opencode");
    assert!(
        oc_merged.pointer("/mcp/chrome-devtools-mcp").is_none(),
        "caller settings.mcp must be stripped in OpenCode"
    );
    let oc_adapter = nexus_agent::adapter::opencode::OpenCodeAdapter::new(
        nexus_agent::adapter::engine::LaunchCtx {
            cwd: Some(tmp.path().to_string_lossy().into_owned()),
            mcp_hub: Some(hub),
            launch_config: Some(oc_cfg),
            ..Default::default()
        },
    );
    // Calling OpenCodeAdapter::new must NOT panic on non-object settings.agent.nexus!
    let _ = oc_adapter.command();
}

#[test]
fn headless_adapters_wire_settings_mcps_and_skills_and_rollback_guard() {
    let tmp = tempfile::tempdir().unwrap();
    let hub = sample_hub(&["chrome-devtools-mcp"]);
    let cfg = sample_launch_config();

    // 1. Headless Codex with mcp_hub (suppress_acp_mcp=true) preserves settings + custom MCP + skills.
    let codex_cwd = tmp.path().join("codex-headless");
    std::fs::create_dir_all(&codex_cwd).unwrap();
    let codex_adapter =
        nexus_harness_codex::CodexAdapter::new(nexus_agent::adapter::engine::LaunchCtx {
            cwd: Some(codex_cwd.to_string_lossy().into_owned()),
            mcp_hub: Some(hub.clone()),
            launch_config: Some(cfg.clone()),
            ..Default::default()
        });
    let codex_cfg_raw = codex_adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.clone())
        .expect("CODEX_CONFIG env must be set for headless Codex with launchConfig");
    let codex_cfg_json: Value = serde_json::from_str(&codex_cfg_raw).unwrap();
    assert_eq!(
        codex_cfg_json.get("promptSuggestionEnabled"),
        Some(&json!(false))
    );
    // Grants Slice 2b: with mcp_hub active, headless Codex keeps ONLY nexus-bus in CODEX_CONFIG
    // (custom-docs is adopted into Hub, never duplicated into CODEX_CONFIG.mcp_servers).
    assert!(codex_cfg_json.pointer("/mcp_servers/custom-docs").is_none());
    assert!(codex_cfg_json.pointer("/mcp_servers/nexus-bus").is_some());
    assert!(codex_cwd
        .join(".codex/skills/review-helper/SKILL.md")
        .is_file());

    // 2. Headless Antigravity materializes skills, writes bridge settings.json, and prunes stale skills
    // without touching user-authored skills or creating headed plugins.
    let agy_cwd = tmp.path().join("agy-headless");
    let user_skill = agy_cwd.join(".agents/skills/user-authored");
    std::fs::create_dir_all(&user_skill).unwrap();
    std::fs::write(user_skill.join("SKILL.md"), "# User skill\n").unwrap();
    let sid = SessionId("s_t1103_r2_agy_hl".to_string());
    let agy_adapter = nexus_harness_antigravity::AntigravityAdapter::new(
        nexus_agent::adapter::engine::LaunchCtx {
            cwd: Some(agy_cwd.to_string_lossy().into_owned()),
            env: vec![
                (
                    "NEXUS_HOME".to_string(),
                    tmp.path().to_string_lossy().into_owned(),
                ),
                ("NEXUS_SESSION_ID".to_string(), sid.0.clone()),
            ],
            mcp_hub: Some(hub.clone()),
            launch_config: Some(cfg.clone()),
            ..Default::default()
        },
    );
    assert!(
        agy_adapter.preparation_error().is_none()
            || agy_adapter
                .preparation_error()
                .is_some_and(|e| !e.contains("launch")),
        "unexpected agy launchConfig error: {:?}",
        agy_adapter.preparation_error()
    );
    assert!(agy_cwd
        .join(".agents/skills/review-helper/SKILL.md")
        .is_file());
    assert!(user_skill.join("SKILL.md").is_file());
    assert!(!agy_cwd.join(".agents/plugins").exists());
    let agy_bridge_settings =
        nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
            tmp.path(),
            &sid,
        )
        .settings_path;
    assert!(agy_bridge_settings.is_file());
    // Clear skills -> managed skill pruned, user skill untouched.
    nexus_harness_antigravity::native::bridge::materialize_headless_launch_skills(&agy_cwd, &[])
        .expect("prune headless skills");
    assert!(!agy_cwd.join(".agents/skills/review-helper").exists());
    assert!(user_skill.join("SKILL.md").is_file());

    // 3. Headless OpenCode materializes skills + OPENCODE_CONFIG_CONTENT.
    let oc_cwd = tmp.path().join("oc-headless");
    std::fs::create_dir_all(&oc_cwd).unwrap();
    let _oc_adapter = nexus_agent::adapter::opencode::OpenCodeAdapter::new(
        nexus_agent::adapter::engine::LaunchCtx {
            cwd: Some(oc_cwd.to_string_lossy().into_owned()),
            mcp_hub: Some(hub),
            launch_config: Some(cfg.clone()),
            ..Default::default()
        },
    );
    assert!(oc_cwd
        .join(".opencode/skills/review-helper/SKILL.md")
        .is_file());

    // 4. Snapshot rollback guard restores previous (or deletes new) snapshot on drop without commit.
    let guard_sid = SessionId("s_t1103_r2_guard".to_string());
    {
        nexus_common::save_launch_config_snapshot(tmp.path(), &guard_sid, &cfg).unwrap();
        let _guard = nexus::daemon::launch_config::LaunchConfigSnapshotGuard::new_armed(
            tmp.path(),
            &guard_sid,
            None,
        );
        // Drop without commit -> snapshot removed.
    }
    assert!(
        nexus_common::load_launch_config_snapshot(tmp.path(), &guard_sid)
            .unwrap()
            .is_none()
    );
}

#[test]
fn grants_preexisting_scanner_respects_harness_scope_symlinks_and_preserves_source_files() {
    let dir = tempfile::tempdir().unwrap();
    let fake_home = dir.path().join("home");
    let cwd = dir.path().join("workspace");
    std::fs::create_dir_all(fake_home.join(".codex")).unwrap();
    std::fs::create_dir_all(fake_home.join(".gemini/antigravity")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let mcp_json_raw = r#"{
      "mcpServers": {
        "nexus-bus": {"url": "http://127.0.0.1:4102/mcp"},
        "local-stdio": {"command": "/usr/bin/python3", "args": ["-V"]},
        "off-server": {"command": "npx", "disabled": true}
      }
    }"#;
    std::fs::write(cwd.join(".mcp.json"), mcp_json_raw).unwrap();

    let cwd_str = cwd.to_string_lossy().to_string();
    let claude_json_raw = json!({
        "mcpServers": {
            "agents-ui": {"type": "http", "url": "http://127.0.0.1:45557/mcp"}
        },
        "projects": {
            cwd_str: {
                "mcpServers": {
                    "pixellab": {
                        "type": "http",
                        "url": "https://api.pixellab.ai/mcp",
                        "headers": { "Authorization": "Bearer secret-key-123" }
                    }
                }
            },
            "/unrelated/project": {
                "mcpServers": {
                    "other-tool": {"command": "/usr/bin/python3"}
                }
            }
        }
    })
    .to_string();
    std::fs::write(fake_home.join(".claude.json"), &claude_json_raw).unwrap();

    let codex_toml_raw = r#"
[mcp_servers.nexus-bus]
url = "http://127.0.0.1:4102/mcp"

[mcp_servers.node_repl]
command = "/usr/bin/node"

[mcp_servers.codex_off]
command = "/usr/bin/node"
enabled = false
"#;
    std::fs::write(fake_home.join(".codex/config.toml"), codex_toml_raw).unwrap();

    // Symlinked agy config must be rejected fail-closed.
    let decoy = dir.path().join("decoy.json");
    std::fs::write(
        &decoy,
        r#"{"mcpServers":{"symlink-escape":{"command":"sh"}}}"#,
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        &decoy,
        fake_home.join(".gemini/antigravity/mcp_config.json"),
    )
    .unwrap();

    // Claude scan gets ONLY Claude-visible servers (agents-ui, local-stdio, pixellab).
    let claude_found = nexus::daemon::launch_config::scan_preexisting_non_hub_mcp_servers(
        Some(&fake_home),
        Some(&cwd),
        Some("claude"),
    );
    let claude_names: Vec<&str> = claude_found
        .iter()
        .map(|s| s.original_name.as_str())
        .collect();
    assert_eq!(claude_names, vec!["agents-ui", "local-stdio", "pixellab"]);

    // Codex scan gets ONLY Codex-visible servers (node_repl).
    let codex_found = nexus::daemon::launch_config::scan_preexisting_non_hub_mcp_servers(
        Some(&fake_home),
        Some(&cwd),
        Some("codex"),
    );
    let codex_names: Vec<&str> = codex_found
        .iter()
        .map(|s| s.original_name.as_str())
        .collect();
    assert_eq!(codex_names, vec!["node_repl"]);

    // Antigravity scan rejects symlinked mcp_config.json (never adopts symlink-escape).
    let agy_found = nexus::daemon::launch_config::scan_preexisting_non_hub_mcp_servers(
        Some(&fake_home),
        Some(&cwd),
        Some("agy"),
    );
    assert!(
        !agy_found
            .iter()
            .any(|s| s.original_name == "symlink-escape"),
        "symlinked config must be rejected: {agy_found:?}"
    );

    // Debug formatting must never leak raw header secrets.
    let debug_str = format!("{claude_found:?}");
    assert!(!debug_str.contains("secret-key-123"));

    // Source files must remain byte-for-byte untouched.
    assert_eq!(
        std::fs::read_to_string(cwd.join(".mcp.json")).unwrap(),
        mcp_json_raw
    );
    assert_eq!(
        std::fs::read_to_string(fake_home.join(".claude.json")).unwrap(),
        claude_json_raw
    );
    assert_eq!(
        std::fs::read_to_string(fake_home.join(".codex/config.toml")).unwrap(),
        codex_toml_raw
    );
}
