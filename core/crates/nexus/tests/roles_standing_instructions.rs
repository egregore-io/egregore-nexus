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
use nexus_common::{save_launch_config_snapshot, McpHubLaunchConfig};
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
    let sp =
        &adapter.session_meta().expect("session_meta")["claudeCode"]["options"]["systemPrompt"];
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
    let appended = adapter2.session_meta().expect("session_meta")["claudeCode"]["options"]
        ["systemPrompt"]["append"]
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
    assert!(
        dev.contains("vector"),
        "identity instructions must be preserved: {dev}"
    );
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
    let rules_file = cwd
        .join(".agents")
        .join("plugins")
        .join(&plugin_name)
        .join("rules")
        .join("AGENTS.md");
    let content = std::fs::read_to_string(&rules_file).expect("rules/AGENTS.md written");
    assert!(content.contains("role=builder"));
    assert!(content.contains("Always run RCA before modifying code."));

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
            (
                "NEXUS_HOME".into(),
                nexus_home.to_string_lossy().into_owned(),
            ),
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

    let orig_user_yaml =
        "agent:\n  max_turns: 40\nmodel:\n  provider: anthropic\n  default: claude-sonnet-4-6\n";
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
    assert!(headed_yaml.contains("docs-mcp"));
    assert!(dest_home.join("skills/nexus-bus/SKILL.md").is_file());
    assert!(dest_home.join("skills/role-helper/SKILL.md").is_file());

    // 2. Headless Hermes ACP: concatenates into HERMES_MANAGED_DIR/config.yaml agent.system_prompt
    //    and keeps nexus-bus skill installed without mutating source_home.
    let ctx = LaunchCtx {
        cwd: Some(cwd.to_string_lossy().into_owned()),
        env: vec![
            (
                "NEXUS_HOME".into(),
                nexus_home.to_string_lossy().into_owned(),
            ),
            ("NEXUS_SESSION_ID".into(), "s_hermes_acp_1".into()),
            (
                "HERMES_HOME".into(),
                source_home.to_string_lossy().into_owned(),
            ),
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
    assert!(overlay_yaml.contains("docs-mcp"));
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
    nexus::daemon::proxy_control::insert_standing_instructions(&mut payload, dir.path(), &sid.0);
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
