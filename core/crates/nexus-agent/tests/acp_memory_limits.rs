//! Tests for headless ACP systemd memory-limit normalization, wrapping, and raw Go env preservation.

use std::path::PathBuf;

use nexus_agent::adapter::{build_acp_spawn_command, AcpEngine, HarnessCommand};
use nexus_common::ScopeMemoryLimits;
use nexus_contracts::HarnessId;

const FAKE_ACP_BIN: &str = env!("CARGO_BIN_EXE_fake_acp_agent");

#[test]
fn acp_spawn_command_normalizes_iec_decimal_and_infinity_and_fails_closed() {
    let cmd = HarnessCommand {
        program: "/usr/bin/agy".to_string(),
        args: vec!["acp".to_string()],
        cwd: None,
        env: vec![
            ("GOMEMLIMIT".to_string(), "1500MiB".to_string()),
            ("GOGC".to_string(), "50".to_string()),
        ],
    };
    let limits = ScopeMemoryLimits {
        memory_high: Some("1500MiB".to_string()),
        memory_max: Some("2.25TiB".to_string()),
        tasks_max: Some(512),
    };

    let (prog, args) = build_acp_spawn_command("agy", &cmd, &limits, true).unwrap();
    assert_eq!(prog, "systemd-run");
    let dash = args.iter().position(|a| a == "--").expect("-- separator");
    let before = &args[..dash];
    let after = &args[dash + 1..];
    assert!(before.contains(&"--user".to_string()));
    assert!(before.contains(&"--scope".to_string()));
    assert!(before.contains(&"--property=MemoryHigh=1572864000".to_string()));
    assert!(before.contains(&"--property=MemoryMax=2473901162496".to_string()));
    assert!(before.contains(&"--property=TasksMax=512".to_string()));
    assert_eq!(after, &["/usr/bin/agy", "acp"]);

    let inf = ScopeMemoryLimits {
        memory_high: Some("1.5G".to_string()),
        memory_max: Some("infinity".to_string()),
        tasks_max: None,
    };
    let (_p2, args2) = build_acp_spawn_command("agy", &cmd, &inf, true).unwrap();
    assert!(args2.contains(&"--property=MemoryHigh=1610612736".to_string()));
    assert!(args2.contains(&"--property=MemoryMax=infinity".to_string()));
    assert!(!args2.iter().any(|a| a.starts_with("--property=TasksMax=")));

    // TasksMax-only limits still wrap in a systemd user scope.
    let tasks_only = ScopeMemoryLimits {
        memory_high: None,
        memory_max: None,
        tasks_max: Some(256),
    };
    let (tasks_prog, tasks_args) =
        build_acp_spawn_command("agy", &cmd, &tasks_only, true).unwrap();
    assert_eq!(tasks_prog, "systemd-run");
    assert!(tasks_args.contains(&"--property=TasksMax=256".to_string()));

    // Mode "none" (empty limits) skips systemd-run scope wrapping completely.
    let (none_prog, none_args) =
        build_acp_spawn_command("a_none", &cmd, &ScopeMemoryLimits::default(), true).unwrap();
    assert_eq!(none_prog, "/usr/bin/agy");
    assert_eq!(none_args, vec!["acp"]);

    let (direct_prog, direct_args) = build_acp_spawn_command("agy", &cmd, &limits, false).unwrap();
    assert_eq!(direct_prog, "/usr/bin/agy");
    assert_eq!(direct_args, vec!["acp"]);

    let invalid = ScopeMemoryLimits {
        memory_high: Some("15M".to_string()),
        memory_max: None,
        tasks_max: None,
    };
    assert!(build_acp_spawn_command("agy", &cmd, &invalid, false).is_err());
    assert!(build_acp_spawn_command("agy", &cmd, &invalid, true).is_err());

    let invalid_tasks = ScopeMemoryLimits {
        memory_high: Some("2G".to_string()),
        memory_max: Some("3G".to_string()),
        tasks_max: Some(0),
    };
    assert!(build_acp_spawn_command("agy", &cmd, &invalid_tasks, false).is_err());
    assert!(build_acp_spawn_command("agy", &cmd, &invalid_tasks, true).is_err());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn acp_engine_wraps_headless_child_in_memory_scope_and_keeps_raw_go_env() {
    use std::os::unix::fs::PermissionsExt;

    let root = PathBuf::from(format!("/tmp/nx-acpmem-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();

    struct TestGuard {
        root: PathBuf,
        prev_path: Option<std::ffi::OsString>,
        prev_dbus: Option<std::ffi::OsString>,
        prev_no_scope: Option<std::ffi::OsString>,
    }
    impl Drop for TestGuard {
        fn drop(&mut self) {
            match &self.prev_path {
                Some(v) => std::env::set_var("PATH", v),
                None => std::env::remove_var("PATH"),
            }
            match &self.prev_dbus {
                Some(v) => std::env::set_var("DBUS_SESSION_BUS_ADDRESS", v),
                None => std::env::remove_var("DBUS_SESSION_BUS_ADDRESS"),
            }
            match &self.prev_no_scope {
                Some(v) => std::env::set_var(nexus_common::systemd_scope::NO_SYSTEMD_SCOPE_ENV, v),
                None => std::env::remove_var(nexus_common::systemd_scope::NO_SYSTEMD_SCOPE_ENV),
            }
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    let bin_dir = root.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let argv_log = root.join("systemd-run.log");
    let env_log = root.join("child-env.log");
    let fake_systemd_run = bin_dir.join("systemd-run");
    let script = format!(
        "#!/bin/sh\n\
         all=\"$*\"\n\
         while [ \"$#\" -gt 0 ]; do\n\
           if [ \"$1\" = \"--\" ]; then shift; break; fi\n\
           shift\n\
         done\n\
         if [ \"$1\" != \"/bin/true\" ] && [ \"$1\" != \"true\" ]; then\n\
           printf '%s\\n' \"$all\" >> '{}'\n\
           printf 'GOMEMLIMIT=%s\\nGOGC=%s\\n' \"$GOMEMLIMIT\" \"$GOGC\" > '{}'\n\
         fi\n\
         exec \"$@\"\n",
        argv_log.display(),
        env_log.display(),
    );
    std::fs::write(&fake_systemd_run, script).unwrap();
    std::fs::set_permissions(&fake_systemd_run, std::fs::Permissions::from_mode(0o700)).unwrap();

    let _guard = TestGuard {
        root: root.clone(),
        prev_path: std::env::var_os("PATH"),
        prev_dbus: std::env::var_os("DBUS_SESSION_BUS_ADDRESS"),
        prev_no_scope: std::env::var_os(nexus_common::systemd_scope::NO_SYSTEMD_SCOPE_ENV),
    };
    let new_path = match &_guard.prev_path {
        Some(p) => format!("{}:{}", bin_dir.display(), p.to_string_lossy()),
        None => bin_dir.display().to_string(),
    };
    std::env::set_var("PATH", &new_path);
    std::env::set_var("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nx-fake-dbus");
    std::env::remove_var(nexus_common::systemd_scope::NO_SYSTEMD_SCOPE_ENV);

    let engine = AcpEngine::for_harness(HarnessId::new("agy").unwrap()).with_memory_limits(
        ScopeMemoryLimits {
            memory_high: Some("1500MiB".to_string()),
            memory_max: Some("3G".to_string()),
            tasks_max: Some(512),
        },
    );
    let cmd = HarnessCommand {
        program: FAKE_ACP_BIN.to_string(),
        args: vec![],
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_AGENT_ID".to_string(), "a_quartz".to_string()),
            ("GOMEMLIMIT".to_string(), "1500MiB".to_string()),
            ("GOGC".to_string(), "50".to_string()),
        ],
    };

    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("headless ACP child initializes cleanly through fake systemd-run");

    let recorded_argv = std::fs::read_to_string(&argv_log).expect("argv recorded");
    assert!(
        recorded_argv.contains("--unit=nexus-acp-a_quartz-"),
        "expected per-agent scope unit name, got: {recorded_argv}"
    );
    assert!(recorded_argv.contains("--property=MemoryHigh=1572864000"));
    assert!(recorded_argv.contains("--property=MemoryMax=3221225472"));
    assert!(recorded_argv.contains("--property=TasksMax=512"));
    assert!(recorded_argv.contains(FAKE_ACP_BIN));

    // Raw Go env strings stay untouched while systemd properties use decimal bytes.
    let recorded_env = std::fs::read_to_string(&env_log).expect("env recorded");
    assert!(recorded_env.contains("GOMEMLIMIT=1500MiB"));
    assert!(recorded_env.contains("GOGC=50"));

    // Process identity & clean process-group shutdown remain intact.
    assert!(engine.runtime_process_ids().is_some());
    engine.kill().await;

    // Mode "none" (empty limits + env_remove=["GOMEMLIMIT"]) bypasses systemd-run wrapping and
    // strips ambient GOMEMLIMIT from the headless ACP child.
    let none_engine = AcpEngine::for_harness(HarnessId::new("agy").unwrap())
        .with_memory_limits(ScopeMemoryLimits::default())
        .with_env_remove(vec!["GOMEMLIMIT".to_string()]);
    let none_cmd = HarnessCommand {
        program: FAKE_ACP_BIN.to_string(),
        args: vec![],
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![("NEXUS_AGENT_ID".to_string(), "a_none".to_string())],
    };
    none_engine
        .spawn_and_initialize(&none_cmd)
        .await
        .expect("mode=none headless ACP child initializes directly without systemd-run");
    let recorded_after_none = std::fs::read_to_string(&argv_log).expect("argv log readable");
    assert_eq!(
        recorded_after_none.lines().count(),
        1,
        "mode=none must not invoke systemd-run again: {recorded_after_none}"
    );
    none_engine.kill().await;
}
