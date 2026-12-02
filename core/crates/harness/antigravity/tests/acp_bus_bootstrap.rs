//! Host-authorized ACP bootstrap writes only inside a disposable private session root.
use std::path::PathBuf;

use nexus_agent::adapter::engine::{build_new_session_request, LaunchCtx};
use nexus_agent::Adapter;
use nexus_harness_antigravity::native::bridge::{prepare_acp_bus_bootstrap, SKILL_MD};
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
fn adapter_uses_private_process_bootstrap_but_preserves_workspace_and_single_acp_mcp() {
    let private = Root::new();
    let workspace = Root::new();
    let sentinel = workspace.0.join("provider-settings.json");
    let policy = b"{\"permissions\":{\"deny\":[\"mcp(*)\"],\"ask\":[\"command(*)\"]}}\n";
    std::fs::write(&sentinel, policy).unwrap();
    let ctx = context(&private, &workspace);
    let adapter = AntigravityAdapter::new(ctx.clone());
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
    let adapter = AntigravityAdapter::new(ctx);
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
    let adapter = AntigravityAdapter::new(context(&private, &workspace));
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
}

#[tokio::test]
async fn explicit_bootstrap_without_captured_identity_fails_before_writing_or_spawning() {
    let private = Root::new();
    let workspace = Root::new();
    let mut ctx = context(&private, &workspace);
    ctx.bus_client_key = None;
    let adapter = AntigravityAdapter::new(ctx);
    assert!(adapter
        .open_session()
        .await
        .unwrap_err()
        .to_string()
        .contains("captured bus identity"));
    assert!(adapter.runtime_process_ids().is_none());
    assert_eq!(std::fs::read_dir(&private.0).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(&workspace.0).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn resolved_program_does_not_mask_captured_bus_bootstrap_refusal() {
    use std::os::unix::fs::PermissionsExt;
    let private = Root::new();
    let workspace = Root::new();
    let program = private.0.join("native-must-not-start");
    let marker = private.0.join("unexpected-native-launch");
    std::fs::write(
        &program,
        "#!/bin/sh\nprintf spawned > \"$BOOTSTRAP_MARKER\"\nexit 42\n",
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut ctx = context(&private, &workspace);
    ctx.bus_client_key = None;
    ctx.env.extend([
        (
            "NEXUS_ANTIGRAVITY_ACP_CMD".into(),
            program.to_string_lossy().into_owned(),
        ),
        (
            "BOOTSTRAP_MARKER".into(),
            marker.to_string_lossy().into_owned(),
        ),
    ]);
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
