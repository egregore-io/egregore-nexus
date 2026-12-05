//! Host-authorized ACP bootstrap writes only inside a disposable private session root.
use std::path::PathBuf;

use nexus_agent::adapter::engine::{build_new_session_request, HarnessCommand, LaunchCtx};
use nexus_agent::Adapter;
use nexus_harness_antigravity::native::bridge::{
    prepare_acp_bus_bootstrap, prepare_acp_bus_bootstrap_with_custom_base, SKILL_MD,
};
use nexus_harness_antigravity::AntigravityAdapter;
use serde_json::{json, Value};

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "nexus-agy-acp-bootstrap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn context(private: &Root, workspace: &Root) -> LaunchCtx {
    LaunchCtx {
        cwd: Some(workspace.0.to_string_lossy().into_owned()),
        workspace_bootstrap: Some(private.0.clone()),
        bus_name: Some("fixture-agent".into()),
        bus_project: Some("fixture-project".into()),
        bus_client_key: Some("fixture-client-key".into()),
        bus_agent: Some("agy".into()),
        env: vec![
            (
                "NEXUS_HOME".into(),
                private.0.join("nexus").to_string_lossy().into_owned(),
            ),
            ("NEXUS_NO_AUTOSTART".into(), "1".into()),
        ],
        ..Default::default()
    }
}

// Every adapter fixture pins a disposable inert executable; no installed agy or ambient
// ACP command/arguments may decide which preparation gate a negative control exercises.
fn pin_inert_program(ctx: &mut LaunchCtx, root: &Root) -> PathBuf {
    let program = root.0.join("native-must-not-start");
    std::fs::write(
        &program,
        "#!/bin/sh\nprintf spawned > \"$BOOTSTRAP_MARKER\"\nexit 42\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    ctx.env.extend([
        (
            "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
            program.to_string_lossy().into_owned(),
        ),
        ("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), "acp".into()),
        (
            "BOOTSTRAP_MARKER".into(),
            root.0
                .join("unexpected-native-launch")
                .to_string_lossy()
                .into_owned(),
        ),
        (
            "NEXUS_ANTIGRAVITY_USER_SETTINGS_PATH".into(),
            root.0
                .join("missing-user-settings.json")
                .to_string_lossy()
                .into_owned(),
        ),
    ]);
    program
}

fn hub() -> nexus_common::McpHubLaunchConfig {
    nexus_common::McpHubLaunchConfig {
        hub_url: "http://127.0.0.1:4102/mcp".into(),
        token: "nxmcp_fixture_secret".into(),
        suppressed_servers: vec!["legacy-source".into(), "nexus-bus".into()],
    }
}

fn read_settings(command: &HarnessCommand) -> (PathBuf, Value) {
    assert_eq!(
        command
            .args
            .iter()
            .filter(|arg| *arg == "--settings")
            .count(),
        1
    );
    let pair = command
        .args
        .windows(2)
        .find(|pair| pair[0] == "--settings")
        .unwrap();
    let path = PathBuf::from(&pair[1]);
    let settings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    (path, settings)
}

#[test]
fn acp_bootstrap_installs_only_skill_and_private_trust_without_permission_override() {
    let private = Root::new();
    let bootstrap = prepare_acp_bus_bootstrap(&private.0).unwrap();
    assert_eq!(
        std::fs::read_to_string(bootstrap.plugin_dir.join("skills/nexus-bus/SKILL.md")).unwrap(),
        SKILL_MD
    );
    let settings: Value =
        serde_json::from_slice(&std::fs::read(&bootstrap.settings_path).unwrap()).unwrap();
    assert_eq!(settings["trustedWorkspaces"], json!([private.0]));
    assert!(
        settings.get("permissions").is_none(),
        "provider deny/ask policy must remain inherited"
    );
    assert!(!bootstrap.plugin_dir.join("hooks.json").exists());
    assert!(!bootstrap.plugin_dir.join("mcp_config.json").exists());
    let again = prepare_acp_bus_bootstrap(&private.0).unwrap();
    assert_eq!(
        again, bootstrap,
        "same private root has one deterministic plugin"
    );
    let other = Root::new();
    let other = prepare_acp_bus_bootstrap(&other.0).unwrap();
    assert_ne!(
        other.plugin_dir.file_name(),
        bootstrap.plugin_dir.file_name()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [
            bootstrap.settings_path,
            bootstrap.plugin_dir.join("plugin.json"),
            bootstrap.plugin_dir.join("skills/nexus-bus/SKILL.md"),
        ] {
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
}

#[test]
fn custom_source_cannot_alias_a_bootstrap_output() {
    let private = Root::new();
    let bootstrap = prepare_acp_bus_bootstrap(&private.0).unwrap();
    for source in [
        bootstrap.settings_path,
        bootstrap.plugin_dir.join("plugin.json"),
        bootstrap.plugin_dir.join("skills/nexus-bus/SKILL.md"),
    ] {
        let before = std::fs::read(&source).unwrap();
        let error = prepare_acp_bus_bootstrap_with_custom_base(&private.0, Some(&source))
            .expect_err("operator input must never be overwritten as a bootstrap output");
        assert!(error
            .to_string()
            .contains("must not name a private bootstrap output"));
        assert_eq!(std::fs::read(source).unwrap(), before);
    }
}

#[test]
fn adapter_uses_private_process_bootstrap_but_preserves_workspace_and_single_acp_mcp() {
    let private = Root::new();
    let workspace = Root::new();
    let sentinel = workspace.0.join("provider-settings.json");
    let policy = b"{\"permissions\":{\"deny\":[\"mcp(*)\"],\"ask\":[\"command(*)\"]}}\n";
    std::fs::write(&sentinel, policy).unwrap();
    let program_root = Root::new();
    let mut ctx = context(&private, &workspace);
    pin_inert_program(&mut ctx, &program_root);
    let adapter = AntigravityAdapter::new(ctx.clone());
    assert!(adapter.preparation_error().is_none());
    let command = adapter.command();
    assert_eq!(command.cwd.as_deref(), private.0.to_str());
    assert_eq!(
        command
            .args
            .iter()
            .filter(|arg| *arg == "--settings")
            .count(),
        1
    );
    let settings = command
        .args
        .windows(2)
        .find(|pair| pair[0] == "--settings")
        .unwrap();
    assert!(PathBuf::from(&settings[1]).starts_with(&private.0));
    assert!(!command
        .args
        .iter()
        .any(|arg| arg.contains("skip-permissions")));
    let request =
        serde_json::to_value(build_new_session_request(ctx.cwd.as_deref(), &ctx)).unwrap();
    assert_eq!(request["cwd"], workspace.0.to_string_lossy().as_ref());
    assert_eq!(request["mcpServers"].as_array().unwrap().len(), 1);
    let server = &request["mcpServers"][0];
    assert_eq!(server["name"], "nexus-bus");
    assert_eq!(
        server["args"],
        json!([
            "mcp",
            "--as",
            "fixture-agent",
            "--project",
            "fixture-project",
            "--client-key",
            "fixture-client-key",
            "--agent",
            "agy"
        ])
    );
    assert!(server["env"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["name"] == "NEXUS_HOME" && entry["value"] == ctx.env[0].1));
    assert!(!workspace.0.join(".agents").exists());
    assert!(!workspace.0.join(".nexus").exists());
    assert_eq!(std::fs::read(sentinel).unwrap(), policy);
}

#[test]
fn default_adapter_cannot_infer_bootstrap_authority_from_workspace_or_environment() {
    let workspace = Root::new();
    let private = Root::new();
    let mut ctx = context(&private, &workspace);
    ctx.workspace_bootstrap = None;
    ctx.env.push((
        "NEXUS_WORKSPACE_BOOTSTRAP".into(),
        private.0.to_string_lossy().into_owned(),
    ));
    let program_root = Root::new();
    pin_inert_program(&mut ctx, &program_root);
    let adapter = AntigravityAdapter::new(ctx);
    assert!(adapter.preparation_error().is_none());
    assert_eq!(adapter.command().cwd.as_deref(), workspace.0.to_str());
    assert_eq!(adapter.command().args, vec!["acp"]);
    assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(&private.0).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn bootstrap_rejects_symlinked_paths_and_preexisting_hook_or_mcp_assets() {
    use std::os::unix::fs::symlink;
    let target = Root::new();
    let private = Root::new();
    let linked = private.0.join("linked");
    symlink(&target.0, &linked).unwrap();
    assert!(prepare_acp_bus_bootstrap(&linked).is_err());
    assert!(prepare_acp_bus_bootstrap(&linked.join("not-created")).is_err());
    assert_eq!(std::fs::read_dir(&target.0).unwrap().count(), 0);
    for asset in ["hooks.json", "mcp_config.json"] {
        let private = Root::new();
        let bootstrap = prepare_acp_bus_bootstrap(&private.0).unwrap();
        std::fs::write(bootstrap.plugin_dir.join(asset), b"{}").unwrap();
        assert!(prepare_acp_bus_bootstrap(&private.0).is_err());
    }
    let private = Root::new();
    let bootstrap = prepare_acp_bus_bootstrap(&private.0).unwrap();
    let sentinel = target.0.join("sentinel");
    std::fs::write(&sentinel, b"unchanged").unwrap();
    std::fs::remove_file(&bootstrap.settings_path).unwrap();
    symlink(&sentinel, &bootstrap.settings_path).unwrap();
    assert!(prepare_acp_bus_bootstrap(&private.0).is_err());
    assert_eq!(std::fs::read(sentinel).unwrap(), b"unchanged");
    let private = Root::new();
    let bootstrap = prepare_acp_bus_bootstrap(&private.0).unwrap();
    let skill = bootstrap.plugin_dir.join("skills/nexus-bus/SKILL.md");
    let sentinel = target.0.join("skill-sentinel");
    std::fs::write(&sentinel, b"unchanged skill").unwrap();
    std::fs::remove_file(&skill).unwrap();
    symlink(&sentinel, &skill).unwrap();
    assert!(prepare_acp_bus_bootstrap(&private.0).is_err());
    assert_eq!(std::fs::read(sentinel).unwrap(), b"unchanged skill");
}

#[tokio::test]
async fn failed_bootstrap_refuses_all_open_paths_before_starting_any_child() {
    let private = Root::new();
    let workspace = Root::new();
    std::fs::write(private.0.join(".agents"), b"not a directory").unwrap();
    let program_root = Root::new();
    let mut ctx = context(&private, &workspace);
    let program = pin_inert_program(&mut ctx, &program_root);
    let adapter = AntigravityAdapter::new(ctx);
    assert_eq!(adapter.command().program, program.to_string_lossy());
    for result in [
        adapter.open_session().await,
        adapter.resume("native-root").await,
        adapter.new_session_only().await,
    ] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Antigravity ACP bus bootstrap"));
    }
    assert!(adapter.runtime_process_ids().is_none());
    assert!(!workspace.0.join(".agents").exists());
    assert!(!program_root.0.join("unexpected-native-launch").exists());
}

#[tokio::test]
async fn explicit_bootstrap_without_captured_identity_fails_before_writing_or_spawning() {
    let private = Root::new();
    let workspace = Root::new();
    let mut ctx = context(&private, &workspace);
    ctx.bus_client_key = None;
    // Child environment identity is not authority for a captured LaunchCtx.
    ctx.env
        .push(("NEXUS_CLIENT_KEY".into(), "must-not-authorize".into()));
    let program_root = Root::new();
    let program = pin_inert_program(&mut ctx, &program_root);
    let adapter = AntigravityAdapter::new(ctx);
    assert_eq!(adapter.command().program, program.to_string_lossy());
    assert!(adapter
        .open_session()
        .await
        .unwrap_err()
        .to_string()
        .contains("captured bus identity"));
    assert!(adapter.runtime_process_ids().is_none());
    assert_eq!(std::fs::read_dir(&private.0).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
    assert!(!program_root.0.join("unexpected-native-launch").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn resolved_program_does_not_mask_captured_bus_bootstrap_refusal() {
    let private = Root::new();
    let workspace = Root::new();
    let program_root = Root::new();
    let mut ctx = context(&private, &workspace);
    ctx.bus_client_key = None;
    pin_inert_program(&mut ctx, &program_root);
    let marker = program_root.0.join("unexpected-native-launch");
    let adapter = AntigravityAdapter::new(ctx);
    let error = tokio::time::timeout(std::time::Duration::from_secs(2), adapter.open_session())
        .await
        .expect("bootstrap refusal must settle without launching native")
        .expect_err("valid executable resolution cannot override missing bootstrap authority");
    assert!(
        error.to_string().contains("requires captured bus identity"),
        "refusal must come from captured bootstrap authority: {error}"
    );
    assert!(
        !marker.exists(),
        "native process must not start on bootstrap refusal"
    );
}

#[test]
fn hub_and_bus_share_only_runtime_generated_private_settings_in_both_constructors() {
    let private = Root::new();
    let workspace = Root::new();
    let program_root = Root::new();
    let mut ctx = context(&private, &workspace);
    let program = pin_inert_program(&mut ctx, &program_root);
    let user_settings = program_root.0.join("user-settings.json");
    let policy = br#"{"permissions":{"deny":["mcp(*)"],"ask":["command(*)"]},"mcp":{"excluded":["operator-excluded","nexus-bus"],"sentinel":"preserved"}}"#;
    std::fs::write(&user_settings, policy).unwrap();
    ctx.env.push((
        "NEXUS_ANTIGRAVITY_USER_SETTINGS_PATH".into(),
        user_settings.to_string_lossy().into_owned(),
    ));
    ctx.mcp_hub = Some(hub());
    ctx.env_remove = vec!["GOOGLE_API_KEY".into(), "UNRELATED_AMBIENT_KEY".into()];
    // Test the shared build path as well as native executable resolution. Insert generated
    // settings before the terminator, preserving the caller's literal arguments after it.
    ctx.env
        .push(("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), "acp -- literal".into()));
    let explicit = HarnessCommand {
        program: program.to_string_lossy().into_owned(),
        args: vec!["acp".into(), "--".into(), "literal".into()],
        cwd: ctx.cwd.clone(),
        env: ctx.env.clone(),
        ..Default::default()
    };
    for adapter in [
        AntigravityAdapter::new(ctx.clone()),
        AntigravityAdapter::with_command_and_context(explicit, ctx.clone()),
    ] {
        assert!(
            adapter.preparation_error().is_none(),
            "{:?}",
            adapter.preparation_error()
        );
        let command = adapter.command();
        let (path, settings) = read_settings(command);
        assert!(path.starts_with(private.0.join(".nexus/acp-bus")));
        assert_eq!(command.cwd.as_deref(), private.0.to_str());
        assert_eq!(settings["trustedWorkspaces"], json!([private.0]));
        assert_eq!(
            settings["mcp"]["excluded"],
            json!(["operator-excluded", "legacy-source"])
        );
        assert_eq!(settings["mcp"]["sentinel"], "preserved");
        assert!(settings.get("permissions").is_none());
        assert_eq!(&command.args[command.args.len() - 2..], &["--", "literal"]);
        assert!(!command
            .args
            .iter()
            .any(|arg| arg.contains("nxmcp_fixture_secret")));
        assert!(adapter
            .stripped_env()
            .iter()
            .any(|key| key == "UNRELATED_AMBIENT_KEY"));
        assert_eq!(
            adapter
                .stripped_env()
                .iter()
                .filter(|key| *key == "GOOGLE_API_KEY")
                .count(),
            1
        );
        let plugins: Vec<_> = std::fs::read_dir(private.0.join(".agents/plugins"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(plugins.len(), 1);
        assert!(!plugins[0].join("mcp_config.json").exists());
        assert!(!plugins[0].join("hooks.json").exists());
        let request =
            serde_json::to_value(build_new_session_request(ctx.cwd.as_deref(), &ctx)).unwrap();
        assert_eq!(request["cwd"], workspace.0.to_string_lossy().as_ref());
        assert_eq!(request["mcpServers"].as_array().unwrap().len(), 1);
        assert_eq!(request["mcpServers"][0]["name"], "nexus-bus");
        assert_eq!(request["mcpServers"][0]["args"], json!(["mcp-proxy"]));
        assert!(request["mcpServers"][0]["env"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["name"] == "NEXUS_MCP_TOKEN"
                && entry["value"] == "nxmcp_fixture_secret"));
    }
    assert_eq!(std::fs::read(user_settings).unwrap(), policy);
    assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
    assert!(!program_root.0.join("unexpected-native-launch").exists());
}

#[test]
fn custom_settings_compose_with_private_bus_bootstrap_with_and_without_hub() {
    for with_hub in [false, true] {
        for args in [
            "acp --settings operator.json",
            "acp --settings=operator.json",
        ] {
            let private = Root::new();
            let workspace = Root::new();
            let program_root = Root::new();
            let mut ctx = context(&private, &workspace);
            pin_inert_program(&mut ctx, &program_root);
            if with_hub {
                ctx.mcp_hub = Some(hub());
            }
            ctx.env
                .push(("NEXUS_ANTIGRAVITY_ACP_ARGS".into(), args.into()));
            let policy = br#"{"trustedWorkspaces":["operator-trust"],"permissions":{"allow":["operator-rule"],"deny":["mcp(*)"],"ask":["command(*)"]},"model":"operator-model","mcp":{"excluded":["custom-excluded","nexus-bus"]}}"#;
            let operator_settings = workspace.0.join("operator.json");
            std::fs::write(&operator_settings, policy).unwrap();
            let adapter = AntigravityAdapter::new(ctx);
            assert!(
                adapter.preparation_error().is_none(),
                "{:?}",
                adapter.preparation_error()
            );
            let (path, settings) = read_settings(adapter.command());
            assert_ne!(path, operator_settings);
            assert!(path.starts_with(private.0.join(".nexus/acp-bus")));
            assert_eq!(settings["trustedWorkspaces"], json!([private.0]));
            assert_eq!(settings["permissions"]["allow"], json!(["operator-rule"]));
            assert_eq!(settings["permissions"]["deny"], json!(["mcp(*)"]));
            assert_eq!(settings["permissions"]["ask"], json!(["command(*)"]));
            assert_eq!(settings["model"], "operator-model");
            assert_eq!(
                settings["mcp"]["excluded"],
                if with_hub {
                    json!(["legacy-source", "custom-excluded"])
                } else {
                    json!(["custom-excluded", "nexus-bus"])
                }
            );
            assert_eq!(adapter.command().cwd.as_deref(), private.0.to_str());
            assert!(private.0.join(".agents/plugins").is_dir());
            assert!(!workspace.0.join(".agents").exists());
            assert_eq!(std::fs::read(operator_settings).unwrap(), policy);
            assert!(!program_root.0.join("unexpected-native-launch").exists());
        }
    }
}

#[tokio::test]
async fn invalid_custom_settings_fail_before_bootstrap_assets_or_child_launch() {
    for with_hub in [false, true] {
        for contents in ["not JSON", "[]", "null"] {
            let private = Root::new();
            let workspace = Root::new();
            let program_root = Root::new();
            let mut ctx = context(&private, &workspace);
            pin_inert_program(&mut ctx, &program_root);
            if with_hub {
                ctx.mcp_hub = Some(hub());
            }
            ctx.env.push((
                "NEXUS_ANTIGRAVITY_ACP_ARGS".into(),
                "acp --settings=operator.json".into(),
            ));
            let operator_settings = workspace.0.join("operator.json");
            std::fs::write(&operator_settings, contents).unwrap();
            let adapter = AntigravityAdapter::new(ctx);
            for result in [
                adapter.open_session().await,
                adapter.resume("root").await,
                adapter.new_session_only().await,
            ] {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("Antigravity ACP bus bootstrap failed"),
                    "{error}"
                );
                assert!(error.contains("custom Antigravity --settings"), "{error}");
                assert_eq!(
                    error.contains("write Antigravity ACP MCP Hub settings"),
                    with_hub,
                    "{error}"
                );
            }
            assert_eq!(
                std::fs::read_to_string(operator_settings).unwrap(),
                contents
            );
            assert!(!private.0.join(".agents").exists());
            assert!(adapter.runtime_process_ids().is_none());
            assert!(!program_root.0.join("unexpected-native-launch").exists());
        }
    }
}

#[tokio::test]
async fn hub_and_bootstrap_preparation_failures_are_independent_and_fail_closed() {
    for (bad_identity, bad_hub) in [(true, false), (false, true), (true, true)] {
        let private = Root::new();
        let workspace = Root::new();
        let program_root = Root::new();
        let mut ctx = context(&private, &workspace);
        pin_inert_program(&mut ctx, &program_root);
        if bad_identity {
            ctx.bus_client_key = None;
        }
        let mut hub = hub();
        if bad_hub {
            hub.token.clear();
        }
        ctx.mcp_hub = Some(hub);
        let adapter = AntigravityAdapter::new(ctx);
        for result in [
            adapter.open_session().await,
            adapter.resume("root").await,
            adapter.new_session_only().await,
        ] {
            let error = result.unwrap_err().to_string();
            assert_eq!(
                error.contains("requires captured bus identity"),
                bad_identity,
                "{error}"
            );
            assert_eq!(
                error.contains("write Antigravity ACP MCP Hub settings"),
                bad_hub,
                "{error}"
            );
        }
        assert!(adapter.runtime_process_ids().is_none());
        assert!(!program_root.0.join("unexpected-native-launch").exists());
        assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
    }
}

#[test]
fn hub_without_bootstrap_preserves_explicit_settings_and_workspace() {
    let private = Root::new();
    let workspace = Root::new();
    let program_root = Root::new();
    let mut ctx = context(&private, &workspace);
    pin_inert_program(&mut ctx, &program_root);
    ctx.workspace_bootstrap = None;
    ctx.mcp_hub = Some(hub());
    ctx.env.push((
        "NEXUS_ANTIGRAVITY_ACP_ARGS".into(),
        "acp --settings=operator.json".into(),
    ));
    let policy = br#"{"trustedWorkspaces":["operator-trust"],"permissions":{"deny":["mcp(*)"],"ask":["command(*)"]},"mcp":{"excluded":["custom-excluded","nexus-bus"]},"model":"operator-model"}"#;
    let operator_settings = workspace.0.join("operator.json");
    std::fs::write(&operator_settings, policy).unwrap();
    let adapter = AntigravityAdapter::new(ctx);
    assert!(
        adapter.preparation_error().is_none(),
        "{:?}",
        adapter.preparation_error()
    );
    assert_eq!(adapter.command().cwd.as_deref(), workspace.0.to_str());
    let (path, settings) = read_settings(adapter.command());
    assert!(path.starts_with(&private.0));
    assert_ne!(path, operator_settings);
    assert_eq!(settings["trustedWorkspaces"], json!(["operator-trust"]));
    assert_eq!(settings["permissions"]["deny"], json!(["mcp(*)"]));
    assert_eq!(settings["permissions"]["ask"], json!(["command(*)"]));
    assert_eq!(settings["model"], "operator-model");
    assert_eq!(
        settings["mcp"]["excluded"],
        json!(["legacy-source", "custom-excluded"])
    );
    assert_eq!(std::fs::read(operator_settings).unwrap(), policy);
    assert!(!private.0.join(".agents").exists());
    assert!(!program_root.0.join("unexpected-native-launch").exists());
}

#[test]
fn binary_hub_and_bootstrap_failures_remain_visible_together() {
    // Isolate resolver ambient overrides in a fresh copy of this test process rather than
    // mutating global environment shared with other tests. This child only prepares an
    // adapter; it never opens a provider process or a Nexus store.
    const CONTROL: &str = "NEXUS_AGY_PREPARATION_ERRORS_CHILD";
    if std::env::var_os(CONTROL).is_none() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "binary_hub_and_bootstrap_failures_remain_visible_together",
            ])
            .env(CONTROL, "1")
            .env_remove("NEXUS_ANTIGRAVITY_ACP_CMD")
            .env_remove("NEXUS_ANTIGRAVITY_ACP_ARGS")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }
    let private = Root::new();
    let workspace = Root::new();
    let mut ctx = context(&private, &workspace);
    ctx.env.push((
        "NEXUS_AGY_BIN".into(),
        private
            .0
            .join("missing-native")
            .to_string_lossy()
            .into_owned(),
    ));
    ctx.bus_client_key = None;
    let mut hub = hub();
    hub.token.clear();
    ctx.mcp_hub = Some(hub);
    let adapter = AntigravityAdapter::new(ctx);
    let error = adapter
        .preparation_error()
        .expect("all three preparation gates must fail");
    assert!(error.contains("NEXUS_AGY_BIN"), "{error}");
    assert!(error.contains("requires captured bus identity"), "{error}");
    assert!(
        error.contains("write Antigravity ACP MCP Hub settings"),
        "{error}"
    );
    assert!(adapter.runtime_process_ids().is_none());
    assert_eq!(std::fs::read_dir(&private.0).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
}
