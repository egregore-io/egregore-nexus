const SKIP_ENV: &[&str] = &[
    "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
    "NEXUS_SKIP_AGENT_HOOK_INSTALL",
    "NEXUS_SKIP_AGENT_SKILL_INSTALL",
];

struct EnvGuard {
    saved: Vec<(&'static str, Option<String>)>,
}

impl EnvGuard {
    fn clear() -> Self {
        let saved = SKIP_ENV
            .iter()
            .map(|&name| {
                let value = std::env::var(name).ok();
                std::env::remove_var(name);
                (name, value)
            })
            .collect();
        EnvGuard { saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, value) in self.saved.drain(..) {
            match value {
                Some(v) => std::env::set_var(name, v),
                None => std::env::remove_var(name),
            }
        }
    }
}

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("nexus-claude-skill-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn skill_md_contains_required_content() {
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("SessionStart"));
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("nexus register"));
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("NEXUS_NAME"));
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("NEXUS_CLIENT_KEY"));
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("idempotent"));
    assert!(nexus_harness_claude::skill::SKILL_MD
        .contains("The `Skill` tool only loads these instructions"));
    assert!(nexus_harness_claude::skill::SKILL_MD
        .contains("do not pass `post`, `dm`, or `reply` as `Skill` tool arguments"));
    assert!(nexus_harness_claude::skill::SKILL_MD
        .contains("`Launching skill: nexus-bus` is not a delivery receipt"));
    assert!(nexus_harness_claude::skill::SKILL_MD.contains("message ID beginning with `m_`"));
}

#[test]
fn preservation_claude_bootstrap_never_writes_user_settings() {
    let _lock = nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    for bytes in [
        Some(
            b"{\"permissions\":{\"deny\":[\"Edit\"]},\"hooks\":{\"SessionStart\":[]}}\n".as_slice(),
        ),
        Some(b"{invalid settings\n".as_slice()),
        None,
    ] {
        let dir = temp_dir("preservation");
        let path = dir.join(".claude/settings.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        if let Some(bytes) = bytes {
            std::fs::write(&path, bytes).unwrap();
        }
        for _ in 0..2 {
            nexus_harness_claude::skill::install(dir.to_str().unwrap());
        }
        assert_eq!(
            std::fs::read(&path).ok().as_deref(),
            bytes,
            "project settings must remain byte-identical or absent"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn claude_install_writes_session_start_hook_script_and_skill_in_internal_storage_not_workspace() {
    let _lock = nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let workspace = temp_dir("claude-ws");
    let fake_nexus = temp_dir("claude-nexus-home");
    let prev_nexus = std::env::var("NEXUS_HOME").ok();
    std::env::set_var("NEXUS_HOME", &fake_nexus);

    nexus_harness_claude::skill::install(workspace.to_str().unwrap());

    // Zero files written into the user's workspace!
    assert!(!workspace.join(".claude").exists());
    assert!(!workspace.join(".nexus").exists());

    let expected_script = nexus_harness_claude::skill::shared_bootstrap_script_path();
    let expected_cmd =
        nexus_harness_claude::skill::posix_single_quote(&expected_script.to_string_lossy());
    let settings = nexus_harness_claude::skill::launch_settings().unwrap();
    assert_eq!(
        settings["hooks"]["SessionStart"][0]["hooks"][0]["command"].as_str(),
        Some(expected_cmd.as_str())
    );
    assert!(expected_cmd.starts_with('\'') && expected_cmd.ends_with('\''));

    // Space-in-NEXUS_HOME quoting check: command stays safely POSIX single-quoted.
    let spaced_nexus = workspace.parent().unwrap().join("nexus home with spaces");
    std::env::set_var("NEXUS_HOME", &spaced_nexus);
    let spaced_settings = nexus_harness_claude::skill::launch_settings().unwrap();
    let spaced_cmd = spaced_settings["hooks"]["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(spaced_cmd.starts_with('\'') && spaced_cmd.ends_with('\''));
    assert!(spaced_cmd.contains("nexus home with spaces"));
    std::env::set_var("NEXUS_HOME", &fake_nexus);

    assert!(
        expected_script.exists(),
        "shared bootstrap script should be written in NEXUS_HOME"
    );
    let script_body = std::fs::read_to_string(&expected_script).unwrap();
    assert!(script_body.contains("nexus register"));
    assert!(script_body.contains("NEXUS_CLIENT_KEY"));

    let shared_skill = nexus_harness_claude::skill::shared_claude_bus_dir()
        .join(".claude/skills/nexus-bus/SKILL.md");
    assert!(
        shared_skill.exists(),
        "shared nexus-bus SKILL.md should live in NEXUS_HOME"
    );

    // Verify launch_spec spawns directly in workspace X (zero private per-session folder)
    // and passes the shared internal-storage skill dir via --add-dir.
    use nexus_harness_core::Harness as _;
    let h = nexus_harness_claude::ClaudeHarness;
    let spec1 = h.launch_spec(
        fake_nexus.join("agents/a_1").to_str().unwrap(),
        "s_1",
        Some(workspace.to_string_lossy().into_owned()),
        false,
    );
    let spec2 = h.launch_spec(
        fake_nexus.join("agents/a_2").to_str().unwrap(),
        "s_2",
        Some(workspace.to_string_lossy().into_owned()),
        false,
    );
    assert_eq!(spec1.cwd, workspace.to_string_lossy());
    assert_eq!(spec2.cwd, workspace.to_string_lossy());
    assert!(!spec1.private_cwd);
    assert!(!spec2.private_cwd);
    assert_eq!(
        spec1.extra_args,
        vec![
            "--add-dir".to_string(),
            nexus_harness_claude::skill::shared_claude_bus_dir()
                .to_string_lossy()
                .into_owned(),
        ]
    );
    assert!(!workspace.join(".claude").exists());
    assert!(!workspace.join(".nexus").exists());

    match prev_nexus {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[test]
fn install_can_be_fully_skipped() {
    let _lock = nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let fake_nexus = temp_dir("claude-skip-all-nexus");
    let prev_nexus = std::env::var("NEXUS_HOME").ok();
    std::env::set_var("NEXUS_HOME", &fake_nexus);
    std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
    let dir = temp_dir("skip-all");

    nexus_harness_claude::skill::install(dir.to_str().unwrap());

    assert!(!dir.join(".nexus").exists());
    assert!(!dir.join(".claude").exists());
    assert!(!nexus_harness_claude::skill::shared_bootstrap_script_path().exists());
    assert!(!nexus_harness_claude::skill::shared_claude_bus_dir()
        .join(".claude/skills/nexus-bus/SKILL.md")
        .exists());

    match prev_nexus {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}

#[test]
fn hook_install_can_be_skipped_without_skipping_skill() {
    let _lock = nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let fake_nexus = temp_dir("claude-skip-hook-nexus");
    let prev_nexus = std::env::var("NEXUS_HOME").ok();
    std::env::set_var("NEXUS_HOME", &fake_nexus);
    std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");
    let dir = temp_dir("skip-hook");

    nexus_harness_claude::skill::install(dir.to_str().unwrap());

    assert!(!dir.join(".nexus").exists());
    assert!(!dir.join(".claude").exists());
    assert!(!nexus_harness_claude::skill::shared_bootstrap_script_path().exists());
    assert!(nexus_harness_claude::skill::shared_claude_bus_dir()
        .join(".claude/skills/nexus-bus/SKILL.md")
        .exists());

    match prev_nexus {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
}
