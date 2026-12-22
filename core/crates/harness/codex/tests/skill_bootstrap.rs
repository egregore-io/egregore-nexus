use nexus_agent::adapter::bootstrap::SKIP_ENV_LOCK;
use nexus_harness_codex::skill::{
    install, launch_hooks_for_cwd, prune_legacy_global_nexus_session_start_hook,
    shared_bootstrap_script_path, shared_bus_launcher_path, shared_skills_dir, SKILL_MD,
};

const SKIP_ENV: &[&str] = &[
    "NEXUS_HOME",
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
        Self { saved }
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
    let dir = std::env::temp_dir().join(format!("nexus-codex-skill-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn skill_md_contains_required_content() {
    assert!(SKILL_MD.contains("SessionStart"));
    assert!(SKILL_MD.contains("runtime/shared/codex-bus/bus\" register"));
    assert!(!SKILL_MD.contains("./.nexus/bus"));
    assert!(SKILL_MD.contains("NEXUS_NAME"));
    assert!(SKILL_MD.contains("NEXUS_CLIENT_KEY"));
    assert!(SKILL_MD.contains("idempotent"));
}

#[test]
fn preservation_codex_bootstrap_never_writes_user_hooks() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    for bytes in [Some(b"{\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":\"echo user\"}]}]}}\n".as_slice()), Some(b"{invalid hooks\n".as_slice()), None] {
        let dir = temp_dir("preservation");
        let path = dir.join(".codex/hooks.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        if let Some(bytes) = bytes { std::fs::write(&path, bytes).unwrap(); }
        for _ in 0..2 { install(dir.to_str().unwrap()); }
        assert_eq!(std::fs::read(&path).ok().as_deref(), bytes, "project hooks must remain byte-identical or absent");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn skill_md_guides_codex_deferred_mcp_and_stdin_posting() {
    assert!(SKILL_MD.contains("tool discovery/search"));
    assert!(SKILL_MD.contains("mcp__nexus_bus"));
    assert!(SKILL_MD.contains("nexus-bus reply dm post members threads"));
    assert!(SKILL_MD.contains("runtime/shared/codex-bus/bus\" reply --stdin"));
    assert!(SKILL_MD.contains("runtime/shared/codex-bus/bus\" post <thread> --stdin"));
    assert!(!SKILL_MD.contains("./.nexus/bus"));
    assert!(!SKILL_MD.contains("\"$NEXUS_CLI\" post <thread> --stdin"));
    assert!(SKILL_MD.contains("shell-sensitive"));
}

fn assert_bus_launcher(launcher: &std::path::Path) {
    assert!(
        launcher.exists(),
        "internal-storage bus command should be written"
    );
    let body = std::fs::read_to_string(launcher).unwrap();
    assert!(body.contains("exec \"${NEXUS_CLI:-nexus}\" \"$@\""));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(
            std::fs::metadata(launcher).unwrap().permissions().mode() & 0o111,
            0,
            "internal-storage bus command should be executable"
        );
    }
}

#[cfg(unix)]
#[test]
fn model_facing_bus_launcher_rejects_only_listen_without_invoking_nexus() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let dir = temp_dir("bus-allowlist");
    let nexus_home = temp_dir("bus-allowlist-home");
    std::env::set_var("NEXUS_HOME", &nexus_home);
    install(dir.to_str().unwrap());

    let fake_nexus = dir.join("fake-nexus");
    let invocation_log = dir.join("invocations.log");
    std::fs::write(
        &fake_nexus,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_LOG\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_nexus, std::fs::Permissions::from_mode(0o755)).unwrap();

    let launcher = shared_bus_launcher_path();
    assert!(!dir.join(".nexus").exists(), "workspace must stay clean");
    let rejected = Command::new(&launcher)
        .arg("listen")
        .env("NEXUS_CLI", &fake_nexus)
        .env("NEXUS_TEST_LOG", &invocation_log)
        .output()
        .unwrap();
    assert_eq!(rejected.status.code(), Some(64));
    assert!(
        String::from_utf8_lossy(&rejected.stderr).contains("not available to agents"),
        "{}",
        String::from_utf8_lossy(&rejected.stderr)
    );
    assert!(
        !invocation_log.exists(),
        "a rejected listen command must never reach the Nexus CLI"
    );

    let allowed = Command::new(&launcher)
        .args(["status", "active"])
        .env("NEXUS_CLI", &fake_nexus)
        .env("NEXUS_TEST_LOG", &invocation_log)
        .output()
        .unwrap();
    assert!(allowed.status.success());
    assert_eq!(
        std::fs::read_to_string(&invocation_log).unwrap(),
        "status active\n"
    );

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&nexus_home);
}

#[test]
fn codex_install_writes_session_start_hook_script_and_skill() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let dir = temp_dir("codex");
    let nexus_home = temp_dir("codex-home");
    std::env::set_var("NEXUS_HOME", &nexus_home);

    install(dir.to_str().unwrap());

    let hooks_val = launch_hooks_for_cwd(dir.to_str().unwrap()).unwrap();
    let hooks = hooks_val.to_string();
    let script = shared_bootstrap_script_path();
    let expected_script = std::fs::canonicalize(&script).unwrap_or_else(|_| script.clone());
    let expected_cmd = format!(
        "[ ! -x '{}' ] || '{}'",
        expected_script.display(),
        expected_script.display()
    );
    assert!(!dir.join(".codex").exists(), "workspace .codex must never be created");
    assert!(!dir.join(".nexus").exists(), "workspace .nexus must never be created");
    assert!(hooks.contains("\"SessionStart\""));
    assert!(hooks.contains("startup|resume"));
    assert_eq!(
        hooks_val["SessionStart"][0]["hooks"][0]["command"],
        expected_cmd
    );
    assert!(!hooks.contains("./.nexus/bootstrap-register.sh"));

    assert!(script.exists(), "internal bootstrap script should be written");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&script).unwrap().permissions().mode() & 0o777,
            0o755,
            "bootstrap script should be executable (0755)"
        );
    }
    let script_body = std::fs::read_to_string(&script).unwrap();
    assert!(script_body.contains("NEXUS_CLI"));
    assert!(script_body.contains("\"$NEXUS_CLI\" register"));
    assert!(script_body.contains("NEXUS_CLIENT_KEY"));
    assert!(shared_skills_dir().join("nexus-bus/SKILL.md").exists());
    assert_bus_launcher(&shared_bus_launcher_path());

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&nexus_home);
}

#[test]
fn skill_only_install_avoids_redundant_session_start_hook() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let dir = temp_dir("skill-only");
    let nexus_home = temp_dir("skill-only-home");
    std::env::set_var("NEXUS_HOME", &nexus_home);

    nexus_harness_codex::skill::install_skill_only(dir.to_str().unwrap());

    assert!(!dir.join(".codex").exists());
    assert!(!dir.join(".nexus").exists());
    assert!(shared_skills_dir().join("nexus-bus/SKILL.md").exists());
    assert_bus_launcher(&shared_bus_launcher_path());
    assert!(!shared_bootstrap_script_path().exists());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&nexus_home);
}

#[test]
fn install_can_be_fully_skipped() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let nexus_home = temp_dir("skip-all-home");
    std::env::set_var("NEXUS_HOME", &nexus_home);
    std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
    let dir = temp_dir("skip-all");

    install(dir.to_str().unwrap());

    assert!(!shared_bootstrap_script_path().exists());
    assert!(!shared_bus_launcher_path().exists());
    assert!(!shared_skills_dir().join("nexus-bus/SKILL.md").exists());
    assert!(!dir.join(".nexus").exists());
    assert!(!dir.join(".codex").exists());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&nexus_home);
}

#[test]
fn hook_install_can_be_skipped_without_skipping_skill() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();
    let nexus_home = temp_dir("skip-hook-home");
    std::env::set_var("NEXUS_HOME", &nexus_home);
    std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");
    let dir = temp_dir("skip-hook");

    install(dir.to_str().unwrap());

    assert!(!shared_bootstrap_script_path().exists());
    assert!(shared_skills_dir().join("nexus-bus/SKILL.md").exists());
    assert_bus_launcher(&shared_bus_launcher_path());
    assert!(!dir.join(".nexus").exists());
    assert!(!dir.join(".codex").exists());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&nexus_home);
}

#[test]
fn launch_hooks_for_cwd_emits_quoted_absolute_path_and_never_creates_hooks_json() {
    let _lock = SKIP_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let _env = EnvGuard::clear();

    let space_home = "/tmp/nexus home dir";
    std::env::set_var("NEXUS_HOME", space_home);
    let space_hooks = launch_hooks_for_cwd("/tmp/any-workspace").unwrap();
    let space_cmd = space_hooks["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(!space_cmd.contains("./.nexus/bootstrap-register.sh"));
    assert_eq!(
        space_cmd,
        "[ ! -x '/tmp/nexus home dir/runtime/shared/codex-bus/bootstrap-register.sh' ] || '/tmp/nexus home dir/runtime/shared/codex-bus/bootstrap-register.sh'"
    );

    let quote_home = "/tmp/o'neil/nexus home";
    std::env::set_var("NEXUS_HOME", quote_home);
    let quote_hooks = launch_hooks_for_cwd("/tmp/any-workspace").unwrap();
    let quote_cmd = quote_hooks["SessionStart"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap();
    assert!(!quote_cmd.contains("./.nexus/bootstrap-register.sh"));
    assert_eq!(
        quote_cmd,
        "[ ! -x '/tmp/o'\"'\"'neil/nexus home/runtime/shared/codex-bus/bootstrap-register.sh' ] || '/tmp/o'\"'\"'neil/nexus home/runtime/shared/codex-bus/bootstrap-register.sh'"
    );
}

#[test]
fn prune_legacy_global_nexus_session_start_hook_removes_only_legacy_entries() {
    let dir = temp_dir("prune-mixed");
    let hooks_path = dir.join("hooks.json");
    let initial = serde_json::json!({
        "hooks": {
            "SessionStart": [
                {
                    "matcher": "startup|resume",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./.nexus/bootstrap-register.sh",
                            "statusMessage": "Registering Nexus session"
                        }
                    ]
                },
                {
                    "matcher": "startup",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./.nexus/bootstrap-register.sh",
                            "statusMessage": "Registering Nexus session"
                        },
                        {
                            "type": "command",
                            "command": "echo keep-custom"
                        }
                    ]
                }
            ],
            "PostToolUse": [
                {
                    "matcher": "Bash",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "echo post-tool"
                        }
                    ]
                }
            ],
            "Stop": [
                {
                    "hooks": [
                        {
                            "type": "command",
                            "command": "echo stop-hook"
                        }
                    ]
                }
            ]
        }
    });
    std::fs::write(&hooks_path, serde_json::to_string_pretty(&initial).unwrap()).unwrap();

    assert!(prune_legacy_global_nexus_session_start_hook(&dir));
    let updated_raw = std::fs::read(&hooks_path).unwrap();
    let updated: serde_json::Value = serde_json::from_slice(&updated_raw).unwrap();

    let session_start = updated["hooks"]["SessionStart"].as_array().unwrap();
    assert_eq!(session_start.len(), 1);
    assert_eq!(session_start[0]["matcher"], "startup");
    assert_eq!(session_start[0]["hooks"].as_array().unwrap().len(), 1);
    assert_eq!(session_start[0]["hooks"][0]["command"], "echo keep-custom");
    assert_eq!(updated["hooks"]["PostToolUse"], initial["hooks"]["PostToolUse"]);
    assert_eq!(updated["hooks"]["Stop"], initial["hooks"]["Stop"]);

    // Second call is an idempotent no-op and does not rewrite the file.
    assert!(!prune_legacy_global_nexus_session_start_hook(&dir));
    assert_eq!(std::fs::read(&hooks_path).unwrap(), updated_raw);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn prune_legacy_global_nexus_session_start_hook_handles_empty_missing_and_invalid() {
    let dir = temp_dir("prune-edge");
    assert!(!prune_legacy_global_nexus_session_start_hook(&dir));
    assert!(!dir.join("hooks.json").exists());

    let hooks_path = dir.join("hooks.json");
    let invalid = b"{not valid json\n";
    std::fs::write(&hooks_path, invalid).unwrap();
    assert!(!prune_legacy_global_nexus_session_start_hook(&dir));
    assert_eq!(std::fs::read(&hooks_path).unwrap(), invalid);

    let only_legacy = serde_json::json!({
        "hooks": {
            "SessionStart": [
                {
                    "matcher": "startup|resume",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./.nexus/bootstrap-register.sh",
                            "statusMessage": "Registering Nexus session"
                        }
                    ]
                }
            ],
            "Stop": [
                {
                    "hooks": [
                        {
                            "type": "command",
                            "command": "echo keep-stop"
                        }
                    ]
                }
            ]
        }
    });
    std::fs::write(
        &hooks_path,
        serde_json::to_string_pretty(&only_legacy).unwrap(),
    )
    .unwrap();
    assert!(prune_legacy_global_nexus_session_start_hook(&dir));
    let after: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&hooks_path).unwrap()).unwrap();
    assert!(after["hooks"].get("SessionStart").is_none());
    assert_eq!(after["hooks"]["Stop"], only_legacy["hooks"]["Stop"]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn prune_legacy_global_nexus_session_start_hook_preserves_0600_mode_and_other_hooks() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("prune-mode-0600");
    let hooks_path = dir.join("hooks.json");
    let initial = serde_json::json!({
        "hooks": {
            "SessionStart": [
                {
                    "matcher": "startup|resume",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./.nexus/bootstrap-register.sh",
                            "statusMessage": "Registering Nexus session"
                        }
                    ]
                }
            ],
            "PostToolUse": [
                {
                    "matcher": "Bash",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "echo keep-post-tool"
                        }
                    ]
                }
            ],
            "Stop": [
                {
                    "hooks": [
                        {
                            "type": "command",
                            "command": "echo keep-stop"
                        }
                    ]
                }
            ]
        }
    });
    std::fs::write(&hooks_path, serde_json::to_string_pretty(&initial).unwrap()).unwrap();
    std::fs::set_permissions(&hooks_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    assert!(prune_legacy_global_nexus_session_start_hook(&dir));
    assert_eq!(
        std::fs::metadata(&hooks_path).unwrap().permissions().mode() & 0o777,
        0o600,
        "pruning hooks.json must preserve restrictive 0600 mode"
    );

    let updated: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&hooks_path).unwrap()).unwrap();
    assert!(updated["hooks"].get("SessionStart").is_none());
    assert_eq!(updated["hooks"]["PostToolUse"], initial["hooks"]["PostToolUse"]);
    assert_eq!(updated["hooks"]["Stop"], initial["hooks"]["Stop"]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn prune_legacy_global_nexus_session_start_hook_refuses_symlink_target() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_dir("prune-symlink");
    let target_path = dir.join("real-hooks.json");
    let hooks_path = dir.join("hooks.json");
    let initial = serde_json::json!({
        "hooks": {
            "SessionStart": [
                {
                    "matcher": "startup|resume",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./.nexus/bootstrap-register.sh",
                            "statusMessage": "Registering Nexus session"
                        }
                    ]
                }
            ]
        }
    });
    let initial_bytes = serde_json::to_vec_pretty(&initial).unwrap();
    std::fs::write(&target_path, &initial_bytes).unwrap();
    std::fs::set_permissions(&target_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::symlink(&target_path, &hooks_path).unwrap();

    assert!(
        !prune_legacy_global_nexus_session_start_hook(&dir),
        "must refuse to prune or replace a symlinked hooks.json"
    );
    assert!(
        std::fs::symlink_metadata(&hooks_path)
            .unwrap()
            .file_type()
            .is_symlink(),
        "symlink at hooks.json must stay intact"
    );
    assert_eq!(
        std::fs::read(&target_path).unwrap(),
        initial_bytes,
        "symlink target file must remain unmodified"
    );
    assert_eq!(
        std::fs::metadata(&target_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let _ = std::fs::remove_dir_all(&dir);
}
