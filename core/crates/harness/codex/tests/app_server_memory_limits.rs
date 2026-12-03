//! Tests for Codex app-server systemd memory-limit normalization, wrapping, and adopt-only fence.

use std::path::PathBuf;

use nexus_common::ScopeMemoryLimits;
use nexus_harness_codex::app_server::{
    build_app_server_spawn_command, CodexAppServer, SupervisorOpts,
};

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

fn sample_opts(session_dir: PathBuf) -> SupervisorOpts {
    SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir,
        codex_home: None,
        model: None,
        bus_mcp: None,
        cwd: None,
        env: vec![("CUSTOM_CODEX_FLAG".into(), "1".into())],
    }
}

#[test]
fn app_server_spawn_command_normalizes_iec_decimal_and_infinity_and_fails_closed() {
    let opts = sample_opts(PathBuf::from("/tmp/codex-mem-argv"));
    let limits = ScopeMemoryLimits {
        memory_high: Some("1500MiB".to_string()),
        memory_max: Some("2.25TiB".to_string()),
    };

    let (prog, args) =
        build_app_server_spawn_command(&opts, "unix:///tmp/codex.sock", &limits, true)
            .expect("valid IEC memory limits");
    assert_eq!(prog, "systemd-run");
    let dash = args.iter().position(|a| a == "--").expect("-- separator");
    let before = &args[..dash];
    let after = &args[dash + 1..];
    assert!(before.contains(&"--user".to_string()));
    assert!(before.contains(&"--scope".to_string()));
    assert!(before.contains(&"--property=MemoryHigh=1572864000".to_string()));
    assert!(before.contains(&"--property=MemoryMax=2473901162496".to_string()));
    assert_eq!(after[0], FAKE_BIN);
    assert_eq!(after[1], "app-server");

    let inf = ScopeMemoryLimits {
        memory_high: Some("1.5G".to_string()),
        memory_max: Some("infinity".to_string()),
    };
    let (_p2, args2) =
        build_app_server_spawn_command(&opts, "unix:///tmp/codex.sock", &inf, true).unwrap();
    assert!(args2.contains(&"--property=MemoryHigh=1610612736".to_string()));
    assert!(args2.contains(&"--property=MemoryMax=infinity".to_string()));

    // Without scope wrapping, valid limits run codex directly; invalid limits still fail closed.
    let (direct_prog, direct_args) =
        build_app_server_spawn_command(&opts, "unix:///tmp/codex.sock", &limits, false).unwrap();
    assert_eq!(direct_prog, FAKE_BIN);
    assert_eq!(direct_args[0], "app-server");

    let invalid = ScopeMemoryLimits {
        memory_high: Some("15M".to_string()),
        memory_max: None,
    };
    assert!(build_app_server_spawn_command(&opts, "unix:///tmp/codex.sock", &invalid, false).is_err());
    assert!(build_app_server_spawn_command(&opts, "unix:///tmp/codex.sock", &invalid, true).is_err());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn start_with_memory_limits_wraps_actual_codex_app_server_and_preserves_adopt_fence() {
    use std::os::unix::fs::PermissionsExt;

    let root = PathBuf::from(format!("/tmp/nx-cmem-{}", std::process::id()));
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
    let session_dir = root.join("sess");
    let codex_home = root.join("chome");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&session_dir).unwrap();
    std::fs::create_dir_all(&codex_home).unwrap();

    let log_path = root.join("systemd-run.log");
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
         fi\n\
         exec \"$@\"\n",
        log_path.display()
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

    let mut opts = sample_opts(session_dir.clone());
    opts.codex_home = Some(codex_home);
    let limits = ScopeMemoryLimits {
        memory_high: Some("1500MiB".to_string()),
        memory_max: Some("3G".to_string()),
    };

    let server = CodexAppServer::start_with_memory_limits(opts.clone(), &limits)
        .await
        .expect("codex app-server launches through fake systemd-run");

    // Verify normalized decimal-byte properties were emitted to systemd-run.
    let recorded = std::fs::read_to_string(&log_path).expect("systemd-run invocation recorded");
    let lines: Vec<&str> = recorded.lines().collect();
    assert_eq!(lines.len(), 1, "expected exactly 1 scoped launch, got {lines:?}");
    assert!(lines[0].contains("--property=MemoryHigh=1572864000"));
    assert!(lines[0].contains("--property=MemoryMax=3221225472"));
    assert!(lines[0].contains("app-server"));
    assert!(session_dir.join("app-server.pid").is_file());

    // Adopt-only fence: a second start against the live socket adopts without re-invoking systemd-run.
    let adopted = CodexAppServer::start_with_memory_limits(opts, &limits)
        .await
        .expect("second start adopts live app-server");
    let recorded_after = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(
        recorded_after.lines().count(),
        1,
        "adopt path must not spawn a second scoped app-server"
    );
    drop(adopted);

    server.shutdown().await;
}
