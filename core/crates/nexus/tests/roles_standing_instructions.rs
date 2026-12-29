//! End-to-end tests for Roles standing-instructions delivery (`D-114a`, `D-115`, `D-116`):
//! - `LaunchConfig` v1 optional `instructions` contract & fail-closed validation
//! - Native delivery across Claude (headed + ACP), Codex (headed + ACP), Antigravity (headed),
//!   OpenCode (ACP additive `instructions`), and Hermes (headed + ACP)
//! - Proxy `standingInstructions` snapshot attachment & MCP Hub `initialize.instructions` pointer.

use std::collections::BTreeMap;
use std::path::PathBuf;

use nexus_agent::adapter::hermes::skill::prepare_hermes_acp_managed_overlay_with_launch_config;
use nexus_agent::adapter::opencode::harness::OpenCodeAdapter;
use nexus_agent::LaunchCtx;
use nexus_common::{McpHubLaunchConfig, save_launch_config_snapshot};
use nexus_contracts::{
    LaunchConfig, LaunchMcpServerSpec, LaunchSkillSpec, LaunchStandingInstructions, SessionId,
    LAUNCH_CONFIG_VERSION, MAX_LAUNCH_INSTRUCTIONS_BYTES,
};
use nexus_harness_antigravity::native::bridge::{
    plugin_name_for_session, write_launch_bridge_with_launch_config, AntigravityNativeBridgePaths,
};
use nexus_harness_claude::harness::ClaudeAdapter;
use nexus_harness_claude::native::bridge::{
    materialize_standing_instructions as materialize_claude_standing_instructions,
    ClaudeNativeBridgePaths,
};
use nexus_harness_codex::app_server::{
    thread_launch_config_from_opts_with_launch_config, SupervisorOpts,
};
use nexus_harness_codex::harness::CodexAdapter;
use nexus_harness_hermes::gateway_profile::{
    write_hermes_gateway_profile_with_launch_config, HermesGatewayProfile,
};

fn sample_instructions() -> LaunchStandingInstructions {
    LaunchStandingInstructions {
        text: "# Team Rules\nAlways run RCA before modifying code.".to_string(),
        sha256: Some("0123456789abcdef0123456789abcdef".to_string()),
        role_id: Some("builder".to_string()),
        project_id: Some("proj_nexus".to_string()),
        version_tag: Some("team-v1".to_string()),
    }
}

fn sample_hub() -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:41990/mcp".to_string(),
        token: "tok_test_standing".to_string(),
        suppressed_servers: vec!["playwright".to_string()],
        auto_approve_tools: Vec::new(),
    }
}

#[test]
fn launch_config_standing_instructions_validation_and_is_empty() {
    let mut cfg = LaunchConfig::default();
    assert!(cfg.is_empty());

    cfg.instructions = Some(sample_instructions());
    assert!(!cfg.is_empty());
    cfg.validate(&[]).expect("valid instructions");

    // Empty text rejected
    let mut empty = cfg.clone();
    empty.instructions.as_mut().unwrap().text = "   \n ".to_string();
    assert!(empty.validate(&[]).is_err());

    // NUL byte rejected
    let mut nul = cfg.clone();
    nul.instructions.as_mut().unwrap().text = "ok\0bad".to_string();
    assert!(nul.validate(&[]).is_err());

    // Oversized text rejected
    let mut huge = cfg.clone();
    huge.instructions.as_mut().unwrap().text = "x".repeat(MAX_LAUNCH_INSTRUCTIONS_BYTES + 1);
    assert!(huge.validate(&[]).is_err());

    // Bad sha256 rejected
    let mut bad_sha = cfg.clone();
    bad_sha.instructions.as_mut().unwrap().sha256 = Some("not-hex!".to_string());
    assert!(bad_sha.validate(&[]).is_err());

    // Control char in roleId rejected
    let mut bad_role = cfg.clone();
    bad_role.instructions.as_mut().unwrap().role_id = Some("bad\nrole".to_string());
    assert!(bad_role.validate(&[]).is_err());
}

#[test]
fn claude_headed_and_acp_deliver_standing_instructions_without_clobbering() {
    let dir = tempfile::tempdir().unwrap();
    let paths = ClaudeNativeBridgePaths::from_bridge_dir(dir.path().join("claude-bridge"));
    let instr = sample_instructions();

    // Headed: writes 0600 standing-instructions.md and removes when None.
    let written = materialize_claude_standing_instructions(&paths, Some(&instr))
        .unwrap()
        .expect("file written");
    let body = std::fs::read_to_string(&written).unwrap();
    assert!(body.contains("role=builder"));
    assert!(body.contains("Always run RCA before modifying code."));
    assert!(materialize_claude_standing_instructions(&paths, None)
        .unwrap()
        .is_none());
    assert!(!written.exists());

    // Headless ACP: injects preset systemPrompt.append cleanly.
    let mut ctx = LaunchCtx {
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        launch_config: Some(LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            instructions: Some(instr.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let adapter = ClaudeAdapter::new(ctx.clone());
    let sp = &adapter
        .session_meta()
        .expect("session_meta")["claudeCode"]["options"]["systemPrompt"];
    assert_eq!(sp["type"], "preset");
    assert_eq!(sp["preset"], "claude_code");
    assert!(sp["append"]
        .as_str()
        .unwrap()
        .contains("Always run RCA before modifying code."));

    // Headless ACP concatenates onto existing caller systemPrompt.append without overwriting.
    let mut meta = serde_json::Map::new();
    meta.insert(
        "claudeCode".into(),
        serde_json::json!({
            "options": {
                "systemPrompt": {
                    "type": "preset",
                    "preset": "claude_code",
                    "append": "Caller custom note"
                }
            }
        }),
    );
    ctx.session_meta = Some(meta);
    let adapter2 = ClaudeAdapter::new(ctx);
    let appended = adapter2
        .session_meta()
        .expect("session_meta")["claudeCode"]["options"]["systemPrompt"]["append"]
        .as_str()
        .unwrap();
    assert!(appended.contains("Caller custom note"));
    assert!(appended.contains("Always run RCA before modifying code."));
}

#[test]
fn codex_headed_and_acp_concatenate_developer_instructions() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(sample_instructions()),
        ..Default::default()
    };

    // Headed: concatenates onto Nexus identity developerInstructions.
    let opts = SupervisorOpts {
        codex_exe: "/usr/bin/codex".into(),
        cwd: Some(dir.path().to_path_buf()),
        env: vec![
            ("NEXUS_SESSION_ID".into(), "s_codex_1".into()),
            ("NEXUS_NAME".into(), "vector".into()),
            ("NEXUS_PROJECT".into(), "nexus".into()),
        ],
        session_dir: dir.path().join("sess"),
        codex_home: None,
        model: None,
        bus_mcp: None,
        mcp_hub: None,
    };
    let thread_cfg = thread_launch_config_from_opts_with_launch_config(&opts, Some(&cfg));
    let dev = thread_cfg
        .developer_instructions
        .as_deref()
        .expect("developerInstructions present");
    assert!(dev.contains("vector"), "identity instructions must be preserved: {dev}");
    assert!(
        dev.contains("Always run RCA before modifying code."),
        "standing instructions must be appended: {dev}"
    );

    // Headless ACP: concatenates into CODEX_CONFIG.developer_instructions.
    let ctx = LaunchCtx {
        cwd: Some(dir.path().to_string_lossy().into_owned()),
        env: vec![(
            "CODEX_CONFIG".into(),
            serde_json::json!({ "developer_instructions": "User Codex note" }).to_string(),
        )],
        launch_config: Some(cfg),
        ..Default::default()
    };
    let adapter = CodexAdapter::new(ctx);
    let raw = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.as_str())
        .expect("CODEX_CONFIG set");
    let parsed: serde_json::Value = serde_json::from_str(raw).unwrap();
    let dev_acp = parsed["developer_instructions"].as_str().unwrap();
    assert!(dev_acp.contains("User Codex note"));
    assert!(dev_acp.contains("Always run RCA before modifying code."));
}

#[test]
fn antigravity_headed_writes_and_clears_private_plugin_rules_agents_md() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("repo");
    std::fs::create_dir_all(&cwd).unwrap();
    let sid = SessionId("s_agy_roles_1".into());
    let paths = AntigravityNativeBridgePaths::new(dir.path(), &sid);
    let cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(sample_instructions()),
        ..Default::default()
    };

    write_launch_bridge_with_launch_config(
        &paths,
        &cwd,
        &[],
        None,
        "vector",
        Some(&sid),
        "nexus",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        None,
        Some(&cfg),
    )
    .unwrap();

    let plugin_name = plugin_name_for_session(Some(&sid));
    let plugin_root = paths
        .bridge_dir
        .parent()
        .unwrap_or(&paths.bridge_dir)
        .join("plugin-workspace");
    let rules_file = plugin_root
        .join(".agents")
        .join("plugins")
        .join(&plugin_name)
        .join("rules")
        .join("AGENTS.md");
    let content = std::fs::read_to_string(&rules_file).expect("rules/AGENTS.md written");
    assert!(content.contains("role=builder"));
    assert!(content.contains("Always run RCA before modifying code."));
    assert!(!cwd.join(".agents").join("plugins").exists());

    // Clearing instructions removes rules/AGENTS.md cleanly.
    write_launch_bridge_with_launch_config(
        &paths,
        &cwd,
        &[],
        None,
        "vector",
        Some(&sid),
        "nexus",
        "/usr/bin/nexus",
        "ck_1",
        "agy",
        None,
        None,
    )
    .unwrap();
    assert!(!rules_file.exists());
}

#[test]
fn opencode_acp_appends_standing_instructions_file_additively() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("repo");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();

    let ctx = LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_HOME".into(), nexus_home.to_string_lossy().into_owned()),
            ("NEXUS_SESSION_ID".into(), "s_oc_roles_1".into()),
            (
                "OPENCODE_CONFIG_CONTENT".into(),
                serde_json::json!({ "instructions": ["existing-user-rules.md"] }).to_string(),
            ),
        ],
        launch_config: Some(LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            instructions: Some(sample_instructions()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let adapter = OpenCodeAdapter::new(ctx);
    let raw = adapter
        .command()
        .env
        .iter()
        .rev()
        .find(|(k, _)| k == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, v)| v.as_str())
        .expect("OPENCODE_CONFIG_CONTENT set");
    let parsed: serde_json::Value = serde_json::from_str(raw).unwrap();
    let list = parsed["instructions"]
        .as_array()
        .expect("instructions array");
    assert_eq!(list.len(), 2);
    assert_eq!(list[0], "existing-user-rules.md");
    let instr_path = PathBuf::from(list[1].as_str().unwrap());
    let body = std::fs::read_to_string(&instr_path).expect("materialized opencode instructions");
    assert!(body.contains("Always run RCA before modifying code."));
}

#[test]
fn hermes_headed_and_acp_deliver_standing_instructions_skills_and_mcp_without_mutating_user_home() {
    let dir = tempfile::tempdir().unwrap();
    let source_home = dir.path().join("user-hermes");
    let dest_home = dir.path().join("isolated-hermes");
    let cwd = dir.path().join("repo");
    let nexus_home = dir.path().join("nexus-home");
    let existing_managed = dir.path().join("existing-managed");
    std::fs::create_dir_all(&source_home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&existing_managed).unwrap();

    let orig_user_yaml = "agent:\n  max_turns: 40\nmodel:\n  provider: anthropic\n  default: claude-sonnet-4-6\n";
    std::fs::write(source_home.join("config.yaml"), orig_user_yaml).unwrap();
    std::fs::write(
        existing_managed.join("config.yaml"),
        "agent:\n  system_prompt: Existing managed org policy\n",
    )
    .unwrap();

    let mut mcp_servers = BTreeMap::new();
    mcp_servers.insert(
        "docs".to_string(),
        LaunchMcpServerSpec::Stdio {
            command: "/usr/bin/docs-mcp".into(),
            args: vec!["--ro".into()],
            env: BTreeMap::new(),
        },
    );
    let cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        mcp_servers,
        skills: vec![LaunchSkillSpec {
            name: "role-helper".into(),
            content: "---\nname: role-helper\ndescription: Helper\n---\n# Helper\n".into(),
        }],
        instructions: Some(sample_instructions()),
        ..Default::default()
    };

    // 1. Headed Hermes profile: injects platform_hint, inherits user agent block, writes skill + custom MCP.
    let profile = HermesGatewayProfile {
        home: dest_home.clone(),
        source_home: source_home.clone(),
        bridge_socket: dir.path().join("bridge.sock"),
        bridge_token: "tok".into(),
        nexus_name: "hermes-vector".into(),
        session_id: SessionId("s_hermes_roles_1".into()),
    };
    write_hermes_gateway_profile_with_launch_config(
        &profile,
        Some(&sample_hub()),
        Some("/usr/bin/nexus"),
        Some("http://127.0.0.1:41999/a/aaaa/hermes"),
        None,
        Some(&cfg),
    )
    .unwrap();

    let init_py = std::fs::read_to_string(dest_home.join("plugins/nexus/__init__.py")).unwrap();
    assert!(init_py.contains("Always run RCA before modifying code."));
    assert!(init_py.contains("hermes-vector"));
    let headed_yaml = std::fs::read_to_string(dest_home.join("config.yaml")).unwrap();
    assert!(headed_yaml.contains("max_turns: 40"));
    assert!(headed_yaml.contains("mcp-proxy"));
    assert!(!headed_yaml.contains("docs-mcp"));
    assert!(dest_home.join("skills/nexus-bus/SKILL.md").is_file());
    assert!(dest_home.join("skills/role-helper/SKILL.md").is_file());

    // Without an active MCP Hub, non-Hub custom MCP servers are rendered directly.
    let direct_profile = HermesGatewayProfile {
        home: dir.path().join("hermes-direct"),
        source_home: source_home.clone(),
        bridge_socket: dir.path().join("bridge-direct.sock"),
        bridge_token: "tok".into(),
        nexus_name: "hermes-vector".into(),
        session_id: SessionId("s_hermes_roles_direct".into()),
    };
    write_hermes_gateway_profile_with_launch_config(
        &direct_profile,
        None,
        Some("/usr/bin/nexus"),
        Some("http://127.0.0.1:41999/a/aaaa/hermes"),
        None,
        Some(&cfg),
    )
    .unwrap();
    let direct_yaml = std::fs::read_to_string(direct_profile.home.join("config.yaml")).unwrap();
    assert!(direct_yaml.contains("docs-mcp"));

    // 2. Headless Hermes ACP: concatenates into HERMES_MANAGED_DIR/config.yaml agent.system_prompt
    //    and keeps nexus-bus skill installed without mutating source_home.
    let ctx = LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_HOME".into(), nexus_home.to_string_lossy().into_owned()),
            ("NEXUS_SESSION_ID".into(), "s_hermes_acp_1".into()),
            ("HERMES_HOME".into(), source_home.to_string_lossy().into_owned()),
            (
                "HERMES_MANAGED_DIR".into(),
                existing_managed.to_string_lossy().into_owned(),
            ),
        ],
        mcp_hub: Some(sample_hub()),
        launch_config: Some(cfg),
        ..Default::default()
    };
    let overlay_dir = prepare_hermes_acp_managed_overlay_with_launch_config(
        &ctx,
        ctx.mcp_hub.as_ref(),
        "/usr/bin/nexus",
    )
    .unwrap();
    let overlay_yaml = std::fs::read_to_string(overlay_dir.join("config.yaml")).unwrap();
    assert!(overlay_yaml.contains("Existing managed org policy"));
    assert!(overlay_yaml.contains("Always run RCA before modifying code."));
    assert!(overlay_yaml.contains("mcp-proxy"));
    assert!(!overlay_yaml.contains("docs-mcp"));
    assert!(cwd.join(".hermes/skills/nexus-bus/SKILL.md").is_file());
    assert!(cwd.join(".hermes/skills/role-helper/SKILL.md").is_file());
    // User source home untouched!
    assert_eq!(
        std::fs::read_to_string(source_home.join("config.yaml")).unwrap(),
        orig_user_yaml
    );
}

#[test]
fn proxy_control_attaches_boot_loaded_standing_instructions_from_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let sid = SessionId("s_proxy_roles_1".into());
    let cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(sample_instructions()),
        ..Default::default()
    };
    save_launch_config_snapshot(dir.path(), &sid, &cfg).unwrap();

    let mut payload = serde_json::json!({
        "binding": { "bindingId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" },
    });
    nexus::daemon::proxy_control::insert_standing_instructions(
        &mut payload,
        dir.path(),
        &sid.0,
    );
    assert_eq!(payload["standingInstructions"]["roleId"], "builder");
    assert_eq!(payload["standingInstructions"]["projectId"], "proj_nexus");
    assert_eq!(payload["standingInstructions"]["versionTag"], "team-v1");
    assert!(payload["standingInstructions"]["text"]
        .as_str()
        .unwrap()
        .contains("Always run RCA before modifying code."));

    // Warm-restart `rebind` payloads carry the exact same persisted standingInstructions snapshot.
    let mut rebind_payload = serde_json::json!({
        "binding": { "bindingId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "harness": "agy" },
        "routeToken": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "ownershipRevision": 2,
    });
    nexus::daemon::proxy_control::insert_standing_instructions(
        &mut rebind_payload,
        dir.path(),
        &sid.0,
    );
    assert_eq!(
        rebind_payload["standingInstructions"],
        payload["standingInstructions"]
    );
}

#[test]
fn unified_role_delivery_adapter_applies_switches_and_prunes_across_harnesses() {
    use nexus::daemon::role_delivery::apply_session_launch_config;
    use nexus_common::load_launch_config_snapshot;
    use nexus_contracts::RoleDeliverySupport;
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };
    use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    // Seed MCP Hub grants with enforceDenyAll=false so capability report surfaces it honestly.
    let hub_dir = home.join("mcp-hub");
    std::fs::create_dir_all(&hub_dir).unwrap();
    std::fs::write(
        hub_dir.join("grants.json"),
        r#"{"version":1,"defaultPolicy":"deny_all","enforceDenyAll":false,"grants":[]}"#,
    )
    .unwrap();

    let role_a = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "review-checklist".into(),
            content: "# Review Checklist\nCheck edge cases.".into(),
        }],
        instructions: Some(LaunchStandingInstructions {
            text: "## Role Instructions (reviewer)\nVerify diffs.".into(),
            sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            role_id: Some("reviewer".into()),
            project_id: Some("proj-alpha".into()),
            version_tag: Some("lens:aaaaaaaaaaaa".into()),
        }),
        ..Default::default()
    };
    let role_b = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "design-tokens".into(),
            content: "# Design Tokens\nUse palette vars.".into(),
        }],
        instructions: Some(LaunchStandingInstructions {
            text: "## Role Instructions (designer)\nDraw first.".into(),
            sha256: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            role_id: Some("designer".into()),
            project_id: Some("proj-beta".into()),
            version_tag: Some("lens:bbbbbbbbbbbb".into()),
        }),
        ..Default::default()
    };

    // 1. Antigravity headless: workaround rule file updates live when workspace exists, prunes on removal.
    let agy_sid = SessionId("s_role_agy_headless".into());
    let agy_ws = agy_workspace_dir(home, &agy_sid);
    std::fs::create_dir_all(&agy_ws).unwrap();

    let resp_a = apply_session_launch_config(home, &agy_sid, "agy", "headless", Some(&role_a), true)
        .expect("apply role A to agy headless");
    assert!(resp_a.applied);
    assert_eq!(resp_a.role_id.as_deref(), Some("reviewer"));
    assert_eq!(resp_a.project_id.as_deref(), Some("proj-alpha"));
    assert_eq!(resp_a.report.instructions.support, RoleDeliverySupport::Workaround);
    assert!(resp_a.report.instructions.survives_compaction);
    assert_eq!(resp_a.report.builtin_tools.support, RoleDeliverySupport::Unsupported);
    assert!(resp_a.report.live_update_applied);
    assert!(!resp_a.report.restart_required);
    assert!(resp_a
        .report
        .limitations
        .iter()
        .any(|l| l.contains("log-only")));
    assert!(agy_ws.join(".agents/rules/AGENTS.md").is_file());
    assert!(agy_ws.join(".agents/skills/review-checklist/SKILL.md").is_file());
    assert_eq!(
        load_launch_config_snapshot(home, &agy_sid).unwrap(),
        Some(role_a.clone())
    );

    // Switch to role B: replaces instructions and prunes role A skill.
    let resp_b = apply_session_launch_config(home, &agy_sid, "agy", "headless", Some(&role_b), true)
        .expect("switch to role B on agy headless");
    assert_eq!(resp_b.role_id.as_deref(), Some("designer"));
    let rules_body = std::fs::read_to_string(agy_ws.join(".agents/rules/AGENTS.md")).unwrap();
    assert!(rules_body.contains("role=designer"));
    assert!(!rules_body.contains("Verify diffs."));
    assert!(!agy_ws.join(".agents/skills/review-checklist").exists());
    assert!(agy_ws.join(".agents/skills/design-tokens/SKILL.md").is_file());

    // Remove role (None): snapshot deleted, AGENTS.md removed, skills pruned.
    let resp_clear = apply_session_launch_config(home, &agy_sid, "agy", "headless", None, true)
        .expect("clear role on agy headless");
    assert_eq!(resp_clear.role_id, None);
    assert!(load_launch_config_snapshot(home, &agy_sid).unwrap().is_none());
    assert!(!agy_ws.join(".agents/rules/AGENTS.md").exists());
    assert!(!agy_ws.join(".agents/skills/design-tokens").exists());

    // 2. Antigravity headed: updates plugin rules/AGENTS.md and skills when plugin dir exists.
    let agy_headed_sid = SessionId("s_role_agy_headed".into());
    let headed_pdir = agy_workspace_dir(home, &agy_headed_sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&agy_headed_sid)));
    std::fs::create_dir_all(&headed_pdir).unwrap();
    let headed_resp =
        apply_session_launch_config(home, &agy_headed_sid, "agy", "headed", Some(&role_a), true)
            .expect("apply role A to agy headed");
    assert!(headed_resp.report.live_update_applied);
    assert!(headed_pdir.join("rules/AGENTS.md").is_file());
    assert!(headed_pdir.join("skills/review-checklist/SKILL.md").is_file());
    apply_session_launch_config(home, &agy_headed_sid, "agy", "headed", None, true)
        .expect("clear role on agy headed");
    assert!(!headed_pdir.join("rules/AGENTS.md").exists());
    assert!(!headed_pdir.join("skills/review-checklist").exists());

    // 3. Claude headed & headless: native instructions/skills updated on disk, restartRequired=true, pruned on removal.
    let claude_sid = SessionId("s_role_claude".into());
    let claude_paths = ClaudeNativeBridgePaths::new(home, &claude_sid);
    let claude_resp =
        apply_session_launch_config(home, &claude_sid, "claude", "headed", Some(&role_a), true)
            .expect("apply role A to claude");
    assert_eq!(claude_resp.report.instructions.support, RoleDeliverySupport::Native);
    assert!(claude_resp.report.restart_required);
    assert!(claude_paths.bridge_dir.join("standing-instructions.md").is_file());
    assert!(claude_paths
        .bridge_dir
        .join("launch-skills-plugin/skills/review-checklist/SKILL.md")
        .is_file());
    apply_session_launch_config(home, &claude_sid, "claude", "headed", None, true)
        .expect("clear role on claude");
    assert!(!claude_paths.bridge_dir.join("standing-instructions.md").exists());
    assert!(!claude_paths
        .bridge_dir
        .join("launch-skills-plugin/skills/review-checklist")
        .exists());

    // 4. Codex headless: skills materialized & pruned, snapshot updated, builtin_tools unsupported.
    let codex_sid = SessionId("s_role_codex".into());
    let codex_resp =
        apply_session_launch_config(home, &codex_sid, "codex", "headless", Some(&role_a), true)
            .expect("apply role A to codex");
    assert_eq!(codex_resp.report.instructions.support, RoleDeliverySupport::Native);
    assert_eq!(codex_resp.report.builtin_tools.support, RoleDeliverySupport::Unsupported);
    assert!(codex_resp.report.restart_required);
    assert!(home
        .join("runtime/codex-sessions")
        .join(&codex_sid.0)
        .join("skills/review-checklist/SKILL.md")
        .is_file());
    apply_session_launch_config(home, &codex_sid, "codex", "headless", None, true)
        .expect("clear role on codex");
    assert!(!home
        .join("runtime/codex-sessions")
        .join(&codex_sid.0)
        .join("skills/review-checklist")
        .exists());

    // 5. OpenCode headless: standing-instructions.md & skills written & pruned on removal.
    let oc_sid = SessionId("s_role_opencode".into());
    let oc_resp =
        apply_session_launch_config(home, &oc_sid, "opencode", "headless", Some(&role_a), true)
            .expect("apply role A to opencode");
    assert_eq!(oc_resp.report.instructions.support, RoleDeliverySupport::Native);
    assert!(home
        .join("opencode-instructions")
        .join(&oc_sid.0)
        .join("standing-instructions.md")
        .is_file());
    assert!(home
        .join("opencode-headless-sessions")
        .join(&oc_sid.0)
        .join("skills/review-checklist/SKILL.md")
        .is_file());
    apply_session_launch_config(home, &oc_sid, "opencode", "headless", None, true)
        .expect("clear role on opencode");
    assert!(!home
        .join("opencode-instructions")
        .join(&oc_sid.0)
        .join("standing-instructions.md")
        .exists());
    assert!(!home
        .join("opencode-headless-sessions")
        .join(&oc_sid.0)
        .join("skills/review-checklist")
        .exists());
}

#[test]
fn headless_adapters_prune_stale_role_artifacts_when_launch_config_is_cleared() {
    use nexus_harness_antigravity::harness::AntigravityAdapter;
    use nexus_harness_antigravity::native::bridge::plugin_workspace_dir as agy_workspace_dir;

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let sid = "s_prune_headless";

    let cfg = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "role-only-skill".into(),
            content: "# Role Skill\nTemporary.".into(),
        }],
        instructions: Some(sample_instructions()),
        ..Default::default()
    };
    let env = vec![
        ("NEXUS_HOME".into(), home.to_string_lossy().into_owned()),
        ("NEXUS_SESSION_ID".into(), sid.to_string()),
    ];

    // Antigravity headless: materialize then clear with launch_config=None.
    let agy_ws = agy_workspace_dir(home, &SessionId(sid.into()));
    let _ = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    });
    assert!(agy_ws.join(".agents/skills/role-only-skill/SKILL.md").is_file());
    assert!(agy_ws.join(".agents/rules/AGENTS.md").is_file());
    let _ = AntigravityAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: None,
        ..Default::default()
    });
    assert!(!agy_ws.join(".agents/skills/role-only-skill").exists());
    assert!(!agy_ws.join(".agents/rules/AGENTS.md").exists());

    // OpenCode headless: materialize then clear with launch_config=None.
    let _ = OpenCodeAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    });
    assert!(home
        .join("opencode-instructions")
        .join(sid)
        .join("standing-instructions.md")
        .is_file());
    assert!(home
        .join("opencode-headless-sessions")
        .join(sid)
        .join("skills/role-only-skill/SKILL.md")
        .is_file());
    let _ = OpenCodeAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: None,
        ..Default::default()
    });
    assert!(!home
        .join("opencode-instructions")
        .join(sid)
        .join("standing-instructions.md")
        .exists());
    assert!(!home
        .join("opencode-headless-sessions")
        .join(sid)
        .join("skills/role-only-skill")
        .exists());

    // Claude headless: materialize then clear with launch_config=None.
    let _ = ClaudeAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: Some(cfg.clone()),
        ..Default::default()
    });
    let claude_skill = home
        .join("claude-sessions")
        .join(sid)
        .join("bridge/launch-skills-plugin/skills/role-only-skill/SKILL.md");
    assert!(claude_skill.is_file());
    let _ = ClaudeAdapter::new(LaunchCtx {
        cwd: Some(home.to_string_lossy().into_owned()),
        env: env.clone(),
        launch_config: None,
        ..Default::default()
    });
    assert!(!claude_skill.exists());
}

#[test]
fn role_delivery_rolls_back_snapshot_and_files_on_second_write_failure_and_surfaces_errors() {
    use nexus::daemon::role_delivery::apply_session_launch_config;
    use nexus_common::{launch_config_snapshot_path, load_launch_config_snapshot};
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    // 1. Apply Role A (skill + instructions) to an Antigravity headed session.
    let sid = SessionId("s_role_rollback".into());
    let pdir = agy_workspace_dir(home, &sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid)));
    std::fs::create_dir_all(&pdir).unwrap();

    let role_a = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "review-checklist".into(),
            content: "# Review Checklist\nRole A.".into(),
        }],
        instructions: Some(LaunchStandingInstructions {
            text: "## Role Instructions (reviewer)\nRole A.".into(),
            sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            role_id: Some("reviewer".into()),
            project_id: Some("proj-alpha".into()),
            version_tag: Some("lens:aaaaaaaaaaaa".into()),
        }),
        ..Default::default()
    };
    let role_b = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "design-tokens".into(),
            content: "# Design Tokens\nRole B.".into(),
        }],
        instructions: Some(LaunchStandingInstructions {
            text: "## Role Instructions (designer)\nRole B.".into(),
            sha256: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            role_id: Some("designer".into()),
            project_id: Some("proj-beta".into()),
            version_tag: Some("lens:bbbbbbbbbbbb".into()),
        }),
        ..Default::default()
    };

    apply_session_launch_config(home, &sid, "agy", "headed", Some(&role_a), true)
        .expect("apply role A");
    assert!(pdir.join("skills/review-checklist/SKILL.md").is_file());
    assert!(pdir.join("rules/AGENTS.md").is_file());

    // 2. Force the second artifact write (rules/AGENTS.md) to fail after skills are mutated to Role B:
    //    replacing `rules` with a regular file causes skills to switch to Role B first, then rules fails.
    std::fs::remove_dir_all(pdir.join("rules")).unwrap();
    std::fs::write(pdir.join("rules"), "blocker").unwrap();

    let err = apply_session_launch_config(home, &sid, "agy", "headed", Some(&role_b), true)
        .expect_err("second-write failure must fail closed");
    // Rollback restored snapshot AND restored Role A skills (pruning Role B), and surfaced the
    // rules rollback failure in the returned error.
    assert!(
        err.message.contains("rollback incomplete")
            && err.message.contains("artifact restore failed"),
        "expected rollback error surfaced, got: {}",
        err.message
    );
    assert_eq!(
        load_launch_config_snapshot(home, &sid).unwrap(),
        Some(role_a.clone())
    );
    assert!(pdir.join("skills/review-checklist/SKILL.md").is_file());
    assert!(!pdir.join("skills/design-tokens").exists());

    // 3. Clean rollback when previous config had no instructions: remove blocker, apply skills-only
    //    Role A2, then block rules for Role B so Role A2 restores both snapshot and skills cleanly.
    std::fs::remove_file(pdir.join("rules")).unwrap();
    let role_skills_only = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        skills: vec![LaunchSkillSpec {
            name: "review-checklist".into(),
            content: "# Review Checklist\nSkills only.".into(),
        }],
        ..Default::default()
    };
    apply_session_launch_config(home, &sid, "agy", "headed", Some(&role_skills_only), true)
        .expect("apply skills-only role");
    std::fs::write(pdir.join("rules"), "blocker").unwrap();
    let clean_err = apply_session_launch_config(home, &sid, "agy", "headed", Some(&role_b), true)
        .expect_err("second-write failure must roll back cleanly");
    assert!(
        !clean_err.message.contains("rollback incomplete"),
        "expected clean rollback without rollback errors, got: {}",
        clean_err.message
    );
    assert_eq!(
        load_launch_config_snapshot(home, &sid).unwrap(),
        Some(role_skills_only)
    );
    assert!(pdir.join("skills/review-checklist/SKILL.md").is_file());
    assert!(!pdir.join("skills/design-tokens").exists());

    // 4. Corrupt snapshot read error fails closed instead of silently treating previous as None.
    let corrupt_sid = SessionId("s_role_corrupt_snap".into());
    let snap_path = launch_config_snapshot_path(home, &corrupt_sid).unwrap();
    std::fs::create_dir_all(snap_path.parent().unwrap()).unwrap();
    std::fs::write(&snap_path, "{not-valid-json").unwrap();
    let read_err = apply_session_launch_config(home, &corrupt_sid, "agy", "headless", Some(&role_a), true)
        .expect_err("corrupt existing snapshot must fail closed");
    assert!(
        read_err.message.contains("read existing session launch config"),
        "expected snapshot read error, got: {}",
        read_err.message
    );
}

#[test]
fn role_delivery_requires_restart_for_unapplied_settings_grants_or_stopped_session() {
    use nexus::daemon::role_delivery::apply_session_launch_config;
    use nexus_contracts::{LaunchGrantEffect, LaunchHubGrant};
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    // 1. Live Antigravity headed session: changing settings or hub_grants requires restart even
    //    when the session plugin directory already exists.
    let live_sid = SessionId("s_role_agy_live_settings".into());
    let live_pdir = agy_workspace_dir(home, &live_sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&live_sid)));
    std::fs::create_dir_all(&live_pdir).unwrap();

    let mut settings = serde_json::Map::new();
    settings.insert("theme".to_string(), serde_json::json!("dark"));
    let cfg_with_settings = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        settings: Some(settings),
        instructions: Some(sample_instructions()),
        ..Default::default()
    };
    let settings_resp = apply_session_launch_config(
        home,
        &live_sid,
        "agy",
        "headed",
        Some(&cfg_with_settings),
        true,
    )
    .expect("apply config with settings");
    assert!(!settings_resp.report.live_update_applied);
    assert!(settings_resp.report.restart_required);

    let cfg_with_grants = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        settings: cfg_with_settings.settings.clone(),
        hub_grants: vec![LaunchHubGrant {
            target: "action_board/list_items".into(),
            effect: LaunchGrantEffect::Allow,
        }],
        instructions: Some(sample_instructions()),
        ..Default::default()
    };
    let grants_resp = apply_session_launch_config(
        home,
        &live_sid,
        "agy",
        "headed",
        Some(&cfg_with_grants),
        true,
    )
    .expect("apply config with grants");
    assert!(!grants_resp.report.live_update_applied);
    assert!(grants_resp.report.restart_required);

    // 2. Stopped Antigravity session with stale plugin files on disk must NOT report live success.
    let stopped_sid = SessionId("s_role_agy_stopped_stale".into());
    let stopped_pdir = agy_workspace_dir(home, &stopped_sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&stopped_sid)));
    std::fs::create_dir_all(stopped_pdir.join("rules")).unwrap();
    std::fs::write(stopped_pdir.join("rules/AGENTS.md"), "stale rules\n").unwrap();

    let instructions_only = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(sample_instructions()),
        ..Default::default()
    };
    let stopped_resp = apply_session_launch_config(
        home,
        &stopped_sid,
        "agy",
        "headed",
        Some(&instructions_only),
        false,
    )
    .expect("apply config to stopped session");
    assert!(!stopped_resp.report.live_update_applied);
    assert!(stopped_resp.report.restart_required);
    assert!(std::fs::read_to_string(stopped_pdir.join("rules/AGENTS.md"))
        .unwrap()
        .contains("Always run RCA"));
}

#[test]
fn role_delivery_preserves_pending_restart_on_retry_and_fences_concurrent_restart_rollback() {
    use nexus::daemon::launch_config::{
        load_launch_config_snapshot, persist_launch_config_with_guard, save_launch_config_snapshot,
    };
    use nexus::daemon::role_delivery::{
        apply_session_launch_config, mark_session_launch_config_applied,
    };
    use nexus_contracts::{LaunchGrantEffect, LaunchHubGrant};
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    // 1. Retry case: repeated settings/grant updates on live headed Antigravity must keep
    //    reporting restart_required=true until an actual relaunch marks the config applied.
    let retry_sid = SessionId("s_role_agy_retry_restart".into());
    let retry_pdir = agy_workspace_dir(home, &retry_sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&retry_sid)));
    std::fs::create_dir_all(&retry_pdir).unwrap();

    let mut settings = serde_json::Map::new();
    settings.insert("theme".to_string(), serde_json::json!("dark"));
    let cfg_with_settings = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        settings: Some(settings.clone()),
        hub_grants: vec![LaunchHubGrant {
            target: "action_board/list_items".into(),
            effect: LaunchGrantEffect::Allow,
        }],
        instructions: Some(sample_instructions()),
        ..Default::default()
    };

    let first = apply_session_launch_config(
        home,
        &retry_sid,
        "agy",
        "headed",
        Some(&cfg_with_settings),
        true,
    )
    .expect("first update with settings+grants");
    assert!(!first.report.live_update_applied);
    assert!(first.report.restart_required);

    // Exact retry BEFORE any restart must still require restart (not flip to live_update_applied=true).
    let retry_same = apply_session_launch_config(
        home,
        &retry_sid,
        "agy",
        "headed",
        Some(&cfg_with_settings),
        true,
    )
    .expect("retry identical update before restart");
    assert!(!retry_same.report.live_update_applied);
    assert!(retry_same.report.restart_required);

    // Follow-up instructions-only change carrying the same unapplied settings BEFORE restart must also require restart.
    let mut cfg_updated_instructions = cfg_with_settings.clone();
    cfg_updated_instructions.instructions = Some(LaunchStandingInstructions {
        role_id: Some("role_builder".into()),
        project_id: Some("proj_lens".into()),
        text: "Updated standing instructions before restart.".into(),
        sha256: Some("22222222222222222222222222222222".into()),
        version_tag: Some("rev-2".into()),
    });
    let before_relaunch = apply_session_launch_config(
        home,
        &retry_sid,
        "agy",
        "headed",
        Some(&cfg_updated_instructions),
        true,
    )
    .expect("instructions update before restart");
    assert!(!before_relaunch.report.live_update_applied);
    assert!(before_relaunch.report.restart_required);

    // Once the session actually relaunches with the saved config, subsequent instructions-only updates apply live.
    mark_session_launch_config_applied(home, &retry_sid, Some(&cfg_updated_instructions))
        .expect("mark relaunched config applied");
    let mut cfg_post_restart = cfg_updated_instructions.clone();
    cfg_post_restart.instructions = Some(LaunchStandingInstructions {
        role_id: Some("role_builder".into()),
        project_id: Some("proj_lens".into()),
        text: "Standing instructions after restart.".into(),
        sha256: Some("33333333333333333333333333333333".into()),
        version_tag: Some("rev-3".into()),
    });
    let after_relaunch = apply_session_launch_config(
        home,
        &retry_sid,
        "agy",
        "headed",
        Some(&cfg_post_restart),
        true,
    )
    .expect("instructions-only update after restart");
    assert!(after_relaunch.report.live_update_applied);
    assert!(!after_relaunch.report.restart_required);

    // 2. Interleaving case: failed restart with config B must NOT roll back to A over a
    //    concurrently committed update C.
    let race_sid = SessionId("s_role_restart_interleave".into());
    let race_pdir = agy_workspace_dir(home, &race_sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&race_sid)));
    std::fs::create_dir_all(&race_pdir).unwrap();

    let cfg_a = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(LaunchStandingInstructions {
            role_id: Some("role_a".into()),
            project_id: Some("proj_lens".into()),
            text: "Role A body".into(),
            sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
            version_tag: Some("rev-1".into()),
        }),
        ..Default::default()
    };
    let cfg_b = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(LaunchStandingInstructions {
            role_id: Some("role_b".into()),
            project_id: Some("proj_lens".into()),
            text: "Role B restart body".into(),
            sha256: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            version_tag: Some("rev-2".into()),
        }),
        ..Default::default()
    };
    let cfg_c = LaunchConfig {
        version: LAUNCH_CONFIG_VERSION,
        instructions: Some(LaunchStandingInstructions {
            role_id: Some("role_c".into()),
            project_id: Some("proj_lens".into()),
            text: "Role C concurrent body".into(),
            sha256: Some("cccccccccccccccccccccccccccccccc".into()),
            version_tag: Some("rev-3".into()),
        }),
        ..Default::default()
    };

    save_launch_config_snapshot(home, &race_sid, &cfg_a).unwrap();

    // Restart begins with B, arming a fenced rollback guard targeting A.
    let restart_guard = persist_launch_config_with_guard(home, &race_sid, &cfg_b)
        .expect("persist restart config B");
    assert_eq!(load_launch_config_snapshot(home, &race_sid).unwrap(), Some(cfg_b.clone()));

    // Concurrent live update C succeeds while restart is in flight.
    apply_session_launch_config(home, &race_sid, "agy", "headed", Some(&cfg_c), true)
        .expect("concurrent update C succeeds");
    assert_eq!(
        load_launch_config_snapshot(home, &race_sid).unwrap(),
        Some(cfg_c.clone())
    );

    // Restart fails and drops its guard -> fenced rollback must NOT restore A over C.
    drop(restart_guard);
    assert_eq!(
        load_launch_config_snapshot(home, &race_sid).unwrap(),
        Some(cfg_c)
    );
    assert!(std::fs::read_to_string(race_pdir.join("rules/AGENTS.md"))
        .unwrap()
        .contains("Role C concurrent body"));

    // Contrast: when no concurrent update occurs, dropping an uncommitted guard still rolls back cleanly to A.
    let clean_sid = SessionId("s_role_restart_clean_rollback".into());
    save_launch_config_snapshot(home, &clean_sid, &cfg_a).unwrap();
    let clean_guard = persist_launch_config_with_guard(home, &clean_sid, &cfg_b)
        .expect("persist clean restart config B");
    drop(clean_guard);
    assert_eq!(
        load_launch_config_snapshot(home, &clean_sid).unwrap(),
        Some(cfg_a)
    );
}

#[test]
fn restart_staging_pins_running_baseline_before_concurrent_update_with_distinct_settings() {
    use nexus::daemon::launch_config::{
        load_launch_config_snapshot, persist_launch_config_with_guard, save_launch_config_snapshot,
    };
    use nexus::daemon::role_delivery::apply_session_launch_config;
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let sid = SessionId("s_role_pin_before_stage".into());
    let pdir = agy_workspace_dir(home, &sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid)));
    std::fs::create_dir_all(&pdir).unwrap();

    let cfg_with_theme = |theme: &str, role_id: &str, body: &str| {
        let mut settings = serde_json::Map::new();
        settings.insert("theme".to_string(), serde_json::json!(theme));
        LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            settings: Some(settings),
            instructions: Some(LaunchStandingInstructions {
                role_id: Some(role_id.into()),
                project_id: Some("proj_lens".into()),
                text: body.into(),
                sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                version_tag: Some("rev".into()),
            }),
            ..Default::default()
        }
    };

    let cfg_a = cfg_with_theme("light", "role_a", "Running config A");
    let cfg_b = cfg_with_theme("dark", "role_b", "Staged restart config B");
    let cfg_c = cfg_with_theme("solarized", "role_c", "Concurrent live update C");

    // Process is running A on disk with NO applied baseline file yet.
    save_launch_config_snapshot(home, &sid, &cfg_a).unwrap();

    // Restart stages B before spawning -> must pin A as the live applied baseline before writing B.
    let restart_guard =
        persist_launch_config_with_guard(home, &sid, &cfg_b).expect("stage restart config B");
    assert_eq!(load_launch_config_snapshot(home, &sid).unwrap(), Some(cfg_b.clone()));

    // Concurrent live update C runs before restart finishes -> must compare against pinned A, NOT staged B.
    let concurrent_resp =
        apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_c), true)
            .expect("concurrent update C succeeds");
    assert!(!concurrent_resp.report.live_update_applied);
    assert!(concurrent_resp.report.restart_required);

    // Restart fails and drops guard -> snapshot stays C, applied baseline remains A.
    drop(restart_guard);
    assert_eq!(load_launch_config_snapshot(home, &sid).unwrap(), Some(cfg_c.clone()));

    // Retrying B (the failed staged config) must NOT falsely report live because A is still running.
    let retry_b = apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_b), true)
        .expect("retry B after failed restart");
    assert!(!retry_b.report.live_update_applied);
    assert!(retry_b.report.restart_required);

    // Retrying C also still requires restart against running A.
    let retry_c = apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_c), true)
        .expect("retry C after failed restart");
    assert!(!retry_c.report.live_update_applied);
    assert!(retry_c.report.restart_required);

    // An instructions-only change carrying running A's settings still applies live.
    let cfg_a_updated = cfg_with_theme("light", "role_a", "Running config A updated instructions");
    let live_a =
        apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_a_updated), true)
            .expect("apply instructions update matching running A settings");
    assert!(live_a.report.live_update_applied);
    assert!(!live_a.report.restart_required);

    // Disarming a guard without an actual respawn keeps baseline A; confirming respawn advances to B.
    let mut no_respawn_guard = persist_launch_config_with_guard(home, &sid, &cfg_b)
        .expect("stage B for non-respawning commit");
    no_respawn_guard.commit_with_respawn(false);
    let after_no_respawn =
        apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_b), true)
            .expect("retry B after commit_with_respawn(false)");
    assert!(!after_no_respawn.report.live_update_applied);
    assert!(after_no_respawn.report.restart_required);

    let mut respawn_guard = persist_launch_config_with_guard(home, &sid, &cfg_b)
        .expect("stage B for confirmed respawn");
    respawn_guard.commit_with_respawn(true);
    let cfg_b_updated = cfg_with_theme("dark", "role_b", "Post-respawn instructions for B");
    let after_respawn =
        apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_b_updated), true)
            .expect("instructions update matching respawned B settings");
    assert!(after_respawn.report.live_update_applied);
    assert!(!after_respawn.report.restart_required);
}

#[tokio::test]
async fn already_live_resume_preserves_pending_restart_for_distinct_settings() {
    use std::sync::{Arc, Mutex};

    use nexus::daemon::{dispatch, AppState};
    use nexus_common::{save_launch_config_snapshot, Config};
    use nexus_contracts::{
        ApplyLaunchConfigRequest, ApplyLaunchConfigResponse, Caller, Request, RequestId,
        ReviveRequest, Tier,
    };
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };
    use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
    use nexus_store::Store;

    struct FakeLiveHarnessInput {
        received: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nexus_pty::HarnessInput for FakeLiveHarnessInput {
        async fn send_turn(&self, text: &str) -> Result<(), String> {
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        async fn send_turn_observed(
            &self,
            text: &str,
            observer: Arc<dyn nexus_pty::TurnAcceptanceObserver>,
        ) -> Result<(), String> {
            observer.accepted().await;
            self.received.lock().unwrap().push(text.to_string());
            Ok(())
        }
        fn turn_completion_evidence(&self) -> nexus_pty::TurnCompletionEvidence {
            nexus_pty::TurnCompletionEvidence::Terminal
        }
        async fn interrupt_active_turn(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            nexus_pty::PromptReadiness::Ready
        }
        fn headed_acp_turns(&self) -> bool {
            true
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store.clone(), &Config::default())
        .with_nexus_home(home.to_string_lossy().into_owned());

    // Register local admin human caller for operator RPC routes.
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_admin_operator".into()),
            name: Some("operator".into()),
            agent: None,
            kind: "human".into(),
            role: Some("operator".into()),
            tier: "admin".into(),
            harness_session_id: None,
            client_key: Some("ck_admin_operator".into()),
            cwd: None,
            project: "proj_live".into(),
            transport: None,
        })
        .await
        .unwrap();

    let agent_id = "a_live_resume_settings".to_string();
    let session = SessionId("s_live_resume_settings".into());
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: "proj_live".into(),
            name: Some("worker".into()),
            default_harness: Some("agy".into()),
            role: Some("builder".into()),
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("worker".into()),
            agent: Some("agy".into()),
            kind: "agent".into(),
            role: Some("builder".into()),
            tier: "agent".into(),
            harness_session_id: Some("conv-live-resume".into()),
            client_key: Some("ck_live_resume".into()),
            cwd: None,
            project: "proj_live".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1, presence = 'online' WHERE session_id = ?2",
            libsql::params![agent_id.as_str(), session.0.as_str()],
        )
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.clone(),
            harness: "agy".into(),
            cwd: None,
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();

    let pdir = agy_workspace_dir(home, &session)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&session)));
    std::fs::create_dir_all(&pdir).unwrap();

    // Bind a live PTY harness so `revive` takes the real `EnsureOutcome::AlreadyLive` branch.
    let fake_input = Arc::new(FakeLiveHarnessInput {
        received: Mutex::new(Vec::new()),
    });
    state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .transport()
        .bind(session.clone(), fake_input);

    let caller = Caller {
        agent_id: None,
        session: SessionId("s_admin_operator".into()),
        name: "operator".into(),
        project: "proj_live".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    let cfg_with_theme = |theme: &str, body: &str| {
        let mut settings = serde_json::Map::new();
        settings.insert("theme".to_string(), serde_json::json!(theme));
        LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            settings: Some(settings),
            instructions: Some(LaunchStandingInstructions {
                role_id: Some("builder".into()),
                project_id: Some("proj_live".into()),
                text: body.into(),
                sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                version_tag: Some("rev".into()),
            }),
            ..Default::default()
        }
    };

    let cfg_a = cfg_with_theme("light", "Booted settings A");
    let cfg_b = cfg_with_theme("dark", "Pending settings B");
    let cfg_c = cfg_with_theme("solarized", "Resume-supplied settings C");

    save_launch_config_snapshot(home, &session, &cfg_a).unwrap();

    // 1. Apply B while live process is running A -> requires restart.
    let apply_b = dispatch(
        &state,
        Some(caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(1)),
            method: "applyLaunchConfig".into(),
            params: Some(
                serde_json::to_value(ApplyLaunchConfigRequest {
                    session_id: session.clone(),
                    launch_config: Some(cfg_b.clone()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(apply_b.error.is_none(), "applyLaunchConfig failed: {:?}", apply_b.error);
    let parsed_b: ApplyLaunchConfigResponse = serde_json::from_value(apply_b.result.unwrap()).unwrap();
    assert!(!parsed_b.report.live_update_applied);
    assert!(parsed_b.report.restart_required);

    // 2. Call `revive` while already live (hits EnsureOutcome::AlreadyLive without respawn).
    let revive_none = dispatch(
        &state,
        Some(caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(2)),
            method: "revive".into(),
            params: Some(
                serde_json::to_value(ReviveRequest {
                    session_id: session.clone(),
                    launch_config: None,
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(revive_none.error.is_none(), "revive failed: {:?}", revive_none.error);

    // 3. Retrying B must STILL require restart because no process respawn occurred.
    let retry_b = dispatch(
        &state,
        Some(caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(3)),
            method: "applyLaunchConfig".into(),
            params: Some(
                serde_json::to_value(ApplyLaunchConfigRequest {
                    session_id: session.clone(),
                    launch_config: Some(cfg_b.clone()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(retry_b.error.is_none(), "retry applyLaunchConfig failed: {:?}", retry_b.error);
    let parsed_retry_b: ApplyLaunchConfigResponse =
        serde_json::from_value(retry_b.result.unwrap()).unwrap();
    assert!(
        !parsed_retry_b.report.live_update_applied && parsed_retry_b.report.restart_required,
        "AlreadyLive resume must not clear pending restart: {:?}",
        parsed_retry_b.report
    );

    // 4. Calling `revive` with explicit launch_config C while AlreadyLive also must NOT mark C live.
    let revive_c = dispatch(
        &state,
        Some(caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(4)),
            method: "revive".into(),
            params: Some(
                serde_json::to_value(ReviveRequest {
                    session_id: session.clone(),
                    launch_config: Some(cfg_c.clone()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(revive_c.error.is_none(), "revive with config C failed: {:?}", revive_c.error);

    let retry_c = dispatch(
        &state,
        Some(caller.clone()),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(5)),
            method: "applyLaunchConfig".into(),
            params: Some(
                serde_json::to_value(ApplyLaunchConfigRequest {
                    session_id: session.clone(),
                    launch_config: Some(cfg_c.clone()),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(retry_c.error.is_none(), "retry C failed: {:?}", retry_c.error);
    let parsed_retry_c: ApplyLaunchConfigResponse =
        serde_json::from_value(retry_c.result.unwrap()).unwrap();
    assert!(
        !parsed_retry_c.report.live_update_applied && parsed_retry_c.report.restart_required,
        "AlreadyLive resume with launchConfig must not mark C live: {:?}",
        parsed_retry_c.report
    );

    // 5. An instructions-only update matching running A's settings still applies live.
    let cfg_a_updated = cfg_with_theme("light", "Updated instructions matching booted A");
    let apply_a = dispatch(
        &state,
        Some(caller),
        Request {
            jsonrpc: "2.0".into(),
            id: Some(RequestId::Num(6)),
            method: "applyLaunchConfig".into(),
            params: Some(
                serde_json::to_value(ApplyLaunchConfigRequest {
                    session_id: session.clone(),
                    launch_config: Some(cfg_a_updated),
                })
                .unwrap(),
            ),
        },
    )
    .await;
    assert!(apply_a.error.is_none(), "apply A failed: {:?}", apply_a.error);
    let parsed_a: ApplyLaunchConfigResponse = serde_json::from_value(apply_a.result.unwrap()).unwrap();
    assert!(parsed_a.report.live_update_applied);
    assert!(!parsed_a.report.restart_required);
}

#[test]
fn successful_respawn_binds_applied_baseline_to_snapshot_consumed_by_spawn_on_both_sides_of_read() {
    use nexus::daemon::launch_config::{
        clear_spawn_launch_config_read, load_launch_config_snapshot_for_spawn,
        persist_launch_config_with_guard, save_launch_config_snapshot,
    };
    use nexus::daemon::role_delivery::{apply_session_launch_config, commit_spawned_launch_config};
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    let cfg_with_theme = |theme: &str, role_id: &str, body: &str| {
        let mut settings = serde_json::Map::new();
        settings.insert("theme".to_string(), serde_json::json!(theme));
        LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            settings: Some(settings),
            instructions: Some(LaunchStandingInstructions {
                role_id: Some(role_id.into()),
                project_id: Some("proj_lens".into()),
                text: body.into(),
                sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                version_tag: Some("rev".into()),
            }),
            ..Default::default()
        }
    };

    let cfg_a = cfg_with_theme("light", "role_a", "Initial running A");
    let cfg_b = cfg_with_theme("dark", "role_b", "Staged restart B");
    let cfg_c = cfg_with_theme("solarized", "role_c", "Concurrent update C");

    // 1. Concurrent update C lands BEFORE spawn reads disk -> spawn consumes C, so committing
    //    the restart guard MUST mark C applied (never staged B).
    let sid_before = SessionId("s_role_spawn_c_before_read".into());
    let pdir_before = agy_workspace_dir(home, &sid_before)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid_before)));
    std::fs::create_dir_all(&pdir_before).unwrap();
    save_launch_config_snapshot(home, &sid_before, &cfg_a).unwrap();

    let mut guard_before = persist_launch_config_with_guard(home, &sid_before, &cfg_b)
        .expect("stage restart B");
    // C commits before headed Antigravity reads disk.
    let c_during_stage =
        apply_session_launch_config(home, &sid_before, "agy", "headed", Some(&cfg_c), true)
            .expect("apply concurrent C before spawn read");
    assert!(!c_during_stage.report.live_update_applied);
    assert!(c_during_stage.report.restart_required);

    // Spawn reads disk and consumes C.
    let consumed_before = load_launch_config_snapshot_for_spawn(home, &sid_before)
        .expect("spawn reads snapshot");
    assert_eq!(consumed_before, Some(cfg_c.clone()));
    guard_before.commit_with_respawn(true);

    // Retrying B MUST still require restart (process actually booted with C, not B).
    let retry_b = apply_session_launch_config(home, &sid_before, "agy", "headed", Some(&cfg_b), true)
        .expect("retry B after spawn consumed C");
    assert!(
        !retry_b.report.live_update_applied && retry_b.report.restart_required,
        "retrying B must require restart when spawn consumed C: {:?}",
        retry_b.report
    );
    // Instructions-only update matching C's settings applies live.
    let cfg_c_live = cfg_with_theme("solarized", "role_c", "Updated instructions for live C");
    let live_c =
        apply_session_launch_config(home, &sid_before, "agy", "headed", Some(&cfg_c_live), true)
            .expect("instructions update matching live C");
    assert!(live_c.report.live_update_applied);
    assert!(!live_c.report.restart_required);

    // 2. Concurrent update C lands AFTER spawn reads disk (B) and BEFORE commit -> spawn booted
    //    with B, so committing MUST mark B applied (not C) and retrying C still requires restart.
    let sid_after = SessionId("s_role_spawn_c_after_read".into());
    let pdir_after = agy_workspace_dir(home, &sid_after)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid_after)));
    std::fs::create_dir_all(&pdir_after).unwrap();
    save_launch_config_snapshot(home, &sid_after, &cfg_a).unwrap();

    let mut guard_after = persist_launch_config_with_guard(home, &sid_after, &cfg_b)
        .expect("stage restart B");
    // Spawn reads disk first and consumes B.
    let consumed_after = load_launch_config_snapshot_for_spawn(home, &sid_after)
        .expect("spawn reads snapshot B");
    assert_eq!(consumed_after, Some(cfg_b.clone()));
    // Concurrent update C lands after spawn read but before commit.
    let c_after_read =
        apply_session_launch_config(home, &sid_after, "agy", "headed", Some(&cfg_c), true)
            .expect("apply concurrent C after spawn read");
    assert!(!c_after_read.report.live_update_applied);
    assert!(c_after_read.report.restart_required);

    guard_after.commit_with_respawn(true);

    // Retrying C MUST still require restart because the spawned process booted with B.
    let retry_c = apply_session_launch_config(home, &sid_after, "agy", "headed", Some(&cfg_c), true)
        .expect("retry C after spawn consumed B");
    assert!(
        !retry_c.report.live_update_applied && retry_c.report.restart_required,
        "retrying C must require restart when spawn consumed B before C landed: {:?}",
        retry_c.report
    );
    // Instructions-only update matching B's settings applies live.
    let cfg_b_live = cfg_with_theme("dark", "role_b", "Updated instructions for live B");
    let live_b =
        apply_session_launch_config(home, &sid_after, "agy", "headed", Some(&cfg_b_live), true)
            .expect("instructions update matching live B");
    assert!(live_b.report.live_update_applied);
    assert!(!live_b.report.restart_required);

    // 3. No-config respawn path (`commit_spawned_launch_config`): C landing before spawn read
    //    overrides the early pre-revive capture A so baseline becomes C (not stale A).
    let sid_nocfg = SessionId("s_role_nocfg_spawn_read".into());
    let pdir_nocfg = agy_workspace_dir(home, &sid_nocfg)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid_nocfg)));
    std::fs::create_dir_all(&pdir_nocfg).unwrap();
    save_launch_config_snapshot(home, &sid_nocfg, &cfg_a).unwrap();

    clear_spawn_launch_config_read(home, &sid_nocfg);
    let early_boot_snapshot = Some(cfg_a.clone());
    apply_session_launch_config(home, &sid_nocfg, "agy", "headed", Some(&cfg_c), true)
        .expect("concurrent C before no-config spawn read");
    let consumed_nocfg = load_launch_config_snapshot_for_spawn(home, &sid_nocfg)
        .expect("no-config spawn reads C");
    assert_eq!(consumed_nocfg, Some(cfg_c.clone()));
    commit_spawned_launch_config(home, &sid_nocfg, early_boot_snapshot.as_ref())
        .expect("commit consumed C on no-config respawn");

    let retry_a = apply_session_launch_config(home, &sid_nocfg, "agy", "headed", Some(&cfg_a), true)
        .expect("retry stale A after no-config spawn consumed C");
    assert!(
        !retry_a.report.live_update_applied && retry_a.report.restart_required,
        "no-config respawn must commit consumed C rather than early capture A: {:?}",
        retry_a.report
    );
    let live_nocfg_c =
        apply_session_launch_config(home, &sid_nocfg, "agy", "headed", Some(&cfg_c_live), true)
            .expect("instructions update matching consumed C");
    assert!(live_nocfg_c.report.live_update_applied);
    assert!(!live_nocfg_c.report.restart_required);
}

#[tokio::test]
async fn claude_spawn_reuses_single_launch_config_snapshot_across_settings_and_skills() {
    use std::sync::Arc;

    use nexus::daemon::launch_config::{
        persist_launch_config_with_guard, save_launch_config_snapshot,
    };
    use nexus::daemon::role_delivery::apply_session_launch_config;
    use nexus::daemon::AppState;
    use nexus_common::Config;
    use nexus_harness_antigravity::native::bridge::{
        plugin_name_for_session as agy_plugin_name, plugin_workspace_dir as agy_workspace_dir,
    };
    use nexus_harness_claude::native::bridge::{
        materialize_launch_skills_plugin, materialize_standing_instructions,
    };
    use nexus_store::Store;

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let cwd = dir.path().join("repo");
    std::fs::create_dir_all(&cwd).unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &Config::default())
        .with_nexus_home(home.to_string_lossy().into_owned());

    let sid = SessionId("s_claude_single_spawn_read".into());
    // Prepare plugin dir so live-vs-restart comparison can be observed directly on retry.
    let pdir = agy_workspace_dir(home, &sid)
        .join(".agents/plugins")
        .join(agy_plugin_name(Some(&sid)));
    std::fs::create_dir_all(&pdir).unwrap();

    let cfg_with_theme = |theme: &str, skill: &str, body: &str| {
        let mut settings = serde_json::Map::new();
        settings.insert("theme".to_string(), serde_json::json!(theme));
        LaunchConfig {
            version: LAUNCH_CONFIG_VERSION,
            settings: Some(settings),
            skills: vec![LaunchSkillSpec {
                name: skill.into(),
                content: format!("# {skill}\n{body}"),
            }],
            instructions: Some(LaunchStandingInstructions {
                role_id: Some("builder".into()),
                project_id: Some("proj_lens".into()),
                text: body.into(),
                sha256: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                version_tag: Some("rev".into()),
            }),
            ..Default::default()
        }
    };

    let cfg_a = cfg_with_theme("light", "skill-a", "Initial running A");
    let cfg_b = cfg_with_theme("dark", "skill-b", "Staged restart B");
    let cfg_c = cfg_with_theme("solarized", "skill-c", "Concurrent update C");

    save_launch_config_snapshot(home, &sid, &cfg_a).unwrap();
    let mut guard = persist_launch_config_with_guard(home, &sid, &cfg_b).expect("stage B");

    // 1. Headed Claude runtime prep loads B ONCE and returns (paths, launch_cfg).
    let (paths, launch_cfg) = state
        .pty_supervisor()
        .expect("wire_pty installs pty supervisor")
        .prepare_claude_native_runtime_with_mcp_hub_and_config(
            &sid,
            "a_claude_single_read",
            Some("worker"),
            "proj_lens",
            "ck_claude_single_read",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            home,
            None,
            None,
        )
        .await
        .expect("prepare claude native runtime");
    assert_eq!(launch_cfg, Some(cfg_b.clone()));
    let settings_json = std::fs::read_to_string(&paths.settings_path).expect("read settings.json");
    assert!(
        settings_json.contains("\"dark\""),
        "launch settings must reflect snapshot B: {settings_json}"
    );

    // 2. Concurrent update C lands on disk AFTER settings prep and BEFORE skills/instructions
    //    materialization (the exact race window where a second disk read would overwrite B).
    let c_mid_spawn =
        apply_session_launch_config(home, &sid, "claude", "headed", Some(&cfg_c), true)
            .expect("apply concurrent C mid-spawn");
    assert!(!c_mid_spawn.report.live_update_applied);
    assert!(c_mid_spawn.report.restart_required);

    // 3. Skills and standing instructions reuse the returned `launch_cfg` (B), never re-reading C.
    let desired_skills = launch_cfg
        .as_ref()
        .map(|c| c.skills.as_slice())
        .unwrap_or(&[]);
    let plugin_dir = materialize_launch_skills_plugin(&paths, desired_skills)
        .expect("materialize skills")
        .expect("skills plugin dir");
    assert!(
        plugin_dir.join("skills/skill-b/SKILL.md").exists(),
        "skills must match single-read snapshot B"
    );
    assert!(
        !plugin_dir.join("skills/skill-c/SKILL.md").exists(),
        "concurrent C must not leak into current spawn skills"
    );
    let instr_path = materialize_standing_instructions(
        &paths,
        launch_cfg.as_ref().and_then(|c| c.instructions.as_ref()),
    )
    .expect("materialize instructions")
    .expect("instructions file");
    let instr_body = std::fs::read_to_string(&instr_path).expect("read instructions");
    assert!(instr_body.contains("Staged restart B"));
    assert!(!instr_body.contains("Concurrent update C"));

    // 4. Commit the respawn: applied baseline MUST be B (the settings written to disk), NOT C.
    guard.commit_with_respawn(true);

    // Retrying C MUST still report restart_required=true (never falsely live).
    let retry_c = apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_c), true)
        .expect("retry C after commit");
    assert!(
        !retry_c.report.live_update_applied && retry_c.report.restart_required,
        "retry C must still require restart when Claude spawned with B settings: {:?}",
        retry_c.report
    );

    // Instructions-only update carrying B's settings matches the committed B baseline.
    let cfg_b_live = cfg_with_theme("dark", "skill-b", "Live update matching booted B");
    let live_b = apply_session_launch_config(home, &sid, "agy", "headed", Some(&cfg_b_live), true)
        .expect("instructions update matching booted B");
    assert!(live_b.report.live_update_applied);
    assert!(!live_b.report.restart_required);

    // 5. A subsequent spawn after C is saved reads fresh C (no stale cross-spawn cache).
    save_launch_config_snapshot(home, &sid, &cfg_c).unwrap();
    let (_next_paths, next_cfg) = state
        .pty_supervisor()
        .expect("pty supervisor")
        .prepare_claude_native_runtime_with_mcp_hub_and_config(
            &sid,
            "a_claude_single_read",
            Some("worker"),
            "proj_lens",
            "ck_claude_single_read",
            "/usr/bin/nexus",
            cwd.to_str().unwrap(),
            home,
            None,
            None,
        )
        .await
        .expect("subsequent spawn");
    assert_eq!(next_cfg, Some(cfg_c));
}
