use std::process::Command;

use nexus::daemon::lifecycle::{
    launchd_service_plist, resolve_windows_launcher_binary, windows_task_xml,
};

#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "linux")]
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
fn stop_fake_service(home: &std::path::Path) {
    for file in ["daemon.pid", "mcp-hub.pid"] {
        if let Ok(pid) = fs::read_to_string(home.join(file)) {
            let _ = Command::new("kill").arg(pid.trim()).status();
        }
    }
}

#[cfg(target_os = "linux")]
fn owned_sleep(home: &std::path::Path, managed: bool) -> std::process::Child {
    // Native supervision requires an actual flock owner, not just a live PID-shaped file.
    let mut command = Command::new("flock");
    command.arg("--no-fork").arg(home.join("daemon.lock"))
        .args(["/bin/sh", "-c", r#"printf '%s\n' "$$" > "$1"; if [ "$2" = managed ]; then export SYSTEMD_EXEC_PID=$$; fi; exec /bin/sleep 30"#, "daemon-fixture"])
        .arg(home.join("daemon.pid")).arg(if managed { "managed" } else { "self" })
        .env_remove("SYSTEMD_EXEC_PID");
    if managed {
        command.env("INVOCATION_ID", "11111111111111111111111111111111");
    } else {
        command.env_remove("INVOCATION_ID");
    }
    let mut child = command.spawn().unwrap();
    for _ in 0..200 {
        if fs::read_to_string(home.join("daemon.pid"))
            .unwrap_or_default()
            .trim()
            == child.id().to_string()
            && fs::read_link(format!("/proc/{}/exe", child.id())).ok()
                == fs::canonicalize("/bin/sleep").ok()
        {
            return child;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("fixture did not acquire its daemon-home flock");
}

fn nexus() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nexus"));
    command.env("NEXUS_TEST_DAEMON_BINARY", env!("CARGO_BIN_EXE_nexus"));
    if let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") {
        if let Ok(addr) = listener.local_addr() {
            command.env("NEXUS_MCP_HUB_BIND", addr.to_string());
        }
    }
    command
}

#[cfg(target_os = "linux")]
#[test]
fn self_daemon_stop_does_not_require_an_external_kill_program() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("nexus");
    fs::create_dir_all(&home).unwrap();
    let mut child = owned_sleep(&home, false);
    fs::write(home.join("daemon.pid"), child.id().to_string()).unwrap();
    let output = nexus()
        .args(["daemon", "stop"])
        .env("PATH", root.path().join("no-programs"))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", root.path().join("config"))
        .env("NEXUS_HOME", &home)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();
    let was_stopped = child.try_wait().unwrap().is_some();
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        was_stopped,
        "the captured child must actually receive the stop signal"
    );
}

#[test]
fn daemon_install_and_uninstall_are_the_canonical_service_commands() {
    let install = nexus()
        .args(["daemon", "install", "--help"])
        .output()
        .unwrap();
    assert!(
        install.status.success(),
        "{}",
        String::from_utf8_lossy(&install.stderr)
    );

    let uninstall = nexus()
        .args(["daemon", "uninstall", "--help"])
        .output()
        .unwrap();
    assert!(
        uninstall.status.success(),
        "{}",
        String::from_utf8_lossy(&uninstall.stderr)
    );

    for legacy in ["install-service", "uninstall-service"] {
        let output = nexus().args(["daemon", legacy, "--help"]).output().unwrap();
        assert!(
            !output.status.success(),
            "legacy command remained public: {legacy}"
        );
    }
}

#[test]
fn windows_install_plan_is_user_scoped_console_free_and_restarts_failures() {
    let launcher = resolve_windows_launcher_binary(std::path::Path::new(
        r"C:\Users\nexus-user\AppData\Local\Egregore\nexus\runtime\versions\0.3.8\bin\nexus.exe",
    ));
    assert_eq!(
        launcher,
        std::path::PathBuf::from(
            r"C:\Users\nexus-user\AppData\Local\Egregore\nexus\runtime\versions\0.3.8\bin\nexus-tray.exe"
        )
    );
    let xml = windows_task_xml(
        &launcher,
        std::path::Path::new(r"C:\Users\nexus-user\.nexus"),
        Some(r"DESKTOP\nexus-user"),
    );

    assert!(xml.contains("<LogonTrigger>"));
    assert!(xml.contains("<RunLevel>LeastPrivilege</RunLevel>"));
    assert!(xml.contains("<LogonType>InteractiveToken</LogonType>"));
    assert!(xml.contains("<Hidden>true</Hidden>"));
    assert!(xml.contains("<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>"));
    // Task Scheduler rejects sub-minute RestartOnFailure intervals at registration.
    assert!(xml.contains("<Interval>PT1M</Interval>"));
    assert!(xml.contains("<Count>999</Count>"));
    assert!(xml.contains(
        r"<Command>C:\Users\nexus-user\AppData\Local\Egregore\nexus\runtime\versions\0.3.8\bin\nexus-tray.exe</Command>"
    ));
    assert!(xml.contains(r#"--nexus-home &quot;C:\Users\nexus-user\.nexus&quot;"#));
    assert!(!xml.contains("HighestAvailable"));
    assert!(!xml.to_ascii_lowercase().contains("powershell"));
    assert!(!xml.to_ascii_lowercase().contains(".vbs"));
    assert!(!xml.contains("daemon-task.ps1"));
    assert!(!xml.contains("sc.exe"));
}

#[test]
fn macos_install_plan_runs_at_login_and_restarts_failures() {
    let plist = launchd_service_plist(
        std::path::Path::new("/Applications/Egregore & Co/nexus"),
        std::path::Path::new("/Users/nexus-user/.nexus"),
        std::path::Path::new("/Users/nexus-user/.nexus/daemon.log"),
    );

    assert!(plist.contains("<string>io.egregore.nexus.daemon</string>"));
    assert!(plist.contains("/Applications/Egregore &amp; Co/nexus"));
    assert!(plist.contains("<key>RunAtLoad</key><true/>"));
    assert!(plist.contains("<key>KeepAlive</key>"));
    assert!(plist.contains("<key>SuccessfulExit</key><false/>"));
    assert!(plist.contains("<key>NEXUS_HOME</key><string>/Users/nexus-user/.nexus</string>"));
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_enables_and_starts_the_systemd_user_service() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    fs::create_dir_all(&fake_bin).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\nif [ \"$*\" = \"--user start nexus-daemon.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\nfi\nif [ \"$*\" = \"--user restart nexus-mcp-hub.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\nfi\n",
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("service installed and started (systemd)")
    );

    let calls = fs::read_to_string(calls).unwrap();
    assert!(calls.contains("--user daemon-reload"), "{calls}");
    assert!(
        calls.contains("--user enable nexus-daemon.service"),
        "{calls}"
    );
    assert!(
        calls.contains("--user start nexus-daemon.service"),
        "{calls}"
    );

    let unit = fs::read_to_string(config.join("systemd/user/nexus-daemon.service")).unwrap();
    assert!(unit.contains(&format!(
        "ExecStart={} daemon run",
        env!("CARGO_BIN_EXE_nexus")
    )));
    assert!(unit.contains("Restart=on-failure"));
    assert!(unit.contains(&format!("Environment=NEXUS_HOME={}", home.display())));
    assert!(unit.contains(&format!(
        "Environment=\"PATH={}:",
        env!("CARGO_BIN_EXE_nexus")
            .rsplit_once('/')
            .map(|(directory, _)| directory)
            .unwrap()
    )));
    assert!(
        unit.contains(&fake_bin.display().to_string()),
        "install-time PATH missing from unit: {unit}"
    );
    assert!(
        unit.contains(&format!(
            "Environment=\"RUST_LOG={}\"",
            nexus_common::DEFAULT_NEXUS_RUST_LOG
        )),
        "nexus-daemon.service must set RUST_LOG to DEFAULT_NEXUS_RUST_LOG: {unit}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_rejects_a_service_that_never_becomes_healthy() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    fs::create_dir_all(&fake_bin).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\n",
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("service installed and started"));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("did not become healthy"), "{stderr}");
    assert!(stderr.contains("nexus daemon logs"), "{stderr}");
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_uninstall_stops_disables_and_removes_the_systemd_user_service() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let unit = config.join("systemd/user/nexus-daemon.service");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(unit.parent().unwrap()).unwrap();
    fs::write(&unit, "[Service]\n").unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\n",
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "uninstall"])
        .env("PATH", &fake_bin)
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = fs::read_to_string(calls).unwrap();
    assert!(
        calls.contains("--user stop nexus-daemon.service"),
        "{calls}"
    );
    assert!(
        calls.contains("--user disable nexus-daemon.service"),
        "{calls}"
    );
    assert!(calls.contains("--user daemon-reload"), "{calls}");
    assert!(!unit.exists());
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_uninstall_removes_gateway_service_first() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&units).unwrap();
    fs::write(units.join("nexus-daemon.service"), "[Service]\n").unwrap();
    fs::write(units.join("nexus-gateway.service"), "[Service]\n").unwrap();
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\n",
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "uninstall"])
        .env("PATH", &fake_bin)
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = fs::read_to_string(calls).unwrap();
    let gateway = calls.find("--user stop nexus-gateway.service").unwrap();
    let daemon = calls.find("--user stop nexus-daemon.service").unwrap();
    assert!(gateway < daemon, "{calls}");
    assert!(!units.join("nexus-gateway.service").exists());
    assert!(!units.join("nexus-daemon.service").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn wsl_install_transfers_a_running_self_daemon_to_systemd() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\nif [ \"$*\" = \"--user start nexus-daemon.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\nfi\nif [ \"$*\" = \"--user restart nexus-mcp-hub.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\nfi\n",
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    // A daemon PID is eligible for handoff only while it owns the home flock.
    let pid_file = home.join("daemon.pid");
    let mut old_daemon = Command::new("flock")
        .arg("--no-fork")
        .arg(home.join("daemon.lock"))
        .args([
            "/bin/sh",
            "-c",
            r#"printf '%s\n' "$$" > "$1"; exec /bin/sleep 30"#,
            "daemon-fixture",
        ])
        .arg(&pid_file)
        .spawn()
        .unwrap();
    for _ in 0..100 {
        if fs::read_to_string(&pid_file).unwrap_or_default().trim() == old_daemon.id().to_string() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(
        fs::read_to_string(&pid_file).unwrap().trim(),
        old_daemon.id().to_string()
    );

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env("WSL_DISTRO_NAME", "Ubuntu")
        .env("WSL_INTEROP", "/run/WSL/1_interop")
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);

    let old_daemon_still_running = old_daemon.try_wait().unwrap().is_none();
    if old_daemon_still_running {
        old_daemon.kill().unwrap();
    }
    old_daemon.wait().unwrap();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !old_daemon_still_running,
        "the self-daemon remained live after supervisor installation"
    );
    let calls = fs::read_to_string(calls).unwrap();
    assert!(
        calls.contains("--user start nexus-daemon.service"),
        "{calls}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_applies_safe_stop_dropin_before_stopping_legacy_systemd_unit() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    // Seed a legacy unit without KillMode=mixed and a sibling gateway unit that must stay untouched.
    fs::write(
        units.join("nexus-daemon.service"),
        "[Unit]\nDescription=Nexus daemon\n\n[Service]\nType=simple\nExecStart=/old/nexus daemon run\nRestart=on-failure\n",
    )
    .unwrap();
    let gateway_unit_before = "[Unit]\nDescription=Gateway\n";
    fs::write(units.join("nexus-gateway.service"), gateway_unit_before).unwrap();

    let mut old_daemon = owned_sleep(&home, true);
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    let dropin_seen = root.path().join("dropin-seen.txt");
    let loaded_state = root.path().join("loaded-state.txt");
    fs::write(&loaded_state, "KillMode=mixed\nTimeoutStopUSec=1s\n").unwrap();
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show --property=MainPID,InvocationID nexus-daemon.service\")\n    printf 'MainPID={old_pid}\\nInvocationID=11111111111111111111111111111111\\n'\n    ;;\n  \"--user daemon-reload\")\n    if [ -f \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      printf 'KillMode=mixed\\nTimeoutStopUSec=60s\\n' > \"{}\"\n    fi\n    ;;\n  \"--user show \"*)\n    cat \"{}\"\n    ;;\n  \"--user stop nexus-daemon.service\")\n    if [ -f \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      cat \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" > \"{}\"\n    fi\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\n  \"--user restart nexus-mcp-hub.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\n    ;;\nesac\n",
            units.display(),
            loaded_state.display(),
            loaded_state.display(),
            units.display(),
            units.display(),
            dropin_seen.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let calls = fs::read_to_string(&calls).unwrap();
    let first_reload = calls.find("--user daemon-reload").expect("daemon-reload");
    let stop_pos = calls
        .find("--user stop nexus-daemon.service")
        .expect("stop old unit");
    assert!(
        first_reload < stop_pos,
        "daemon-reload must apply KillMode=mixed drop-in before stopping legacy unit:\n{calls}"
    );

    let dropin_content = fs::read_to_string(&dropin_seen)
        .expect("temporary safe-stop drop-in must exist when old unit stops");
    assert!(
        dropin_content.contains("KillMode=mixed"),
        "{dropin_content}"
    );
    assert!(
        dropin_content.contains("TimeoutStopSec=60s"),
        "{dropin_content}"
    );
    assert!(
        !units
            .join("nexus-daemon.service.d/99-nexus-upgrade-stop.conf")
            .exists(),
        "temporary upgrade drop-in must be cleaned up after stop"
    );

    let new_unit = fs::read_to_string(units.join("nexus-daemon.service")).unwrap();
    assert!(new_unit.contains("KillMode=mixed"), "{new_unit}");
    assert!(new_unit.contains("TimeoutStopSec=60s"), "{new_unit}");
    assert_eq!(
        fs::read_to_string(units.join("nexus-gateway.service")).unwrap(),
        gateway_unit_before,
        "upgrade must never mutate nexus-gateway.service"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_preserves_foreign_upgrade_dropin_on_collision_and_reload_error() {
    for fail_reload in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let fake_bin = root.path().join("bin");
        let config = root.path().join("config");
        let home = root.path().join(".nexus");
        let calls = root.path().join("systemctl.log");
        let units = config.join("systemd/user");
        let dropin_dir = units.join("nexus-daemon.service.d");
        fs::create_dir_all(&fake_bin).unwrap();
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&dropin_dir).unwrap();

        fs::write(
            units.join("nexus-daemon.service"),
            "[Service]\nExecStart=/old/nexus daemon run\n",
        )
        .unwrap();

        let dropin_path = dropin_dir.join("99-nexus-upgrade-stop.conf");
        let original = "# operator owned bytes\n[Service]\nEnvironment=FOREIGN=keep\n";
        fs::write(&dropin_path, original).unwrap();
        fs::set_permissions(&dropin_path, fs::Permissions::from_mode(0o640)).unwrap();

        let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
        let old_pid = old_daemon.id();
        fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

        let systemctl = fake_bin.join("systemctl");
        let reload_block = if fail_reload {
            "if [ \"$*\" = \"--user daemon-reload\" ]; then exit 7; fi\n"
        } else {
            ""
        };
        fs::write(
            &systemctl,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\n{reload_block}if [ \"$*\" = \"--user stop nexus-daemon.service\" ]; then\n  kill -9 {old_pid} 2>/dev/null || true\nfi\nif [ \"$*\" = \"--user start nexus-daemon.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\nfi\n"
            ),
        )
        .unwrap();
        fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

        let output = nexus()
            .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
            .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
            .env("HOME", root.path())
            .env("XDG_CONFIG_HOME", &config)
            .env("NEXUS_HOME", &home)
            .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
            .env_remove("NEXUS_NAME")
            .env_remove("NEXUS_CLIENT_KEY")
            .env_remove("NEXUS_SESSION_ID")
            .output()
            .unwrap();

        stop_fake_service(&home);
        let _ = old_daemon.kill();
        let _ = old_daemon.wait();

        assert!(
            !output.status.success(),
            "fail_reload={fail_reload}: install must refuse collision instead of overwriting foreign drop-in"
        );
        assert!(
            dropin_path.exists(),
            "fail_reload={fail_reload}: pre-existing foreign drop-in must not be deleted"
        );
        assert_eq!(
            fs::read_to_string(&dropin_path).unwrap(),
            original,
            "fail_reload={fail_reload}: pre-existing foreign drop-in bytes must be preserved"
        );
        let mode = fs::metadata(&dropin_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o640,
            "fail_reload={fail_reload}: pre-existing foreign drop-in mode must stay 0640"
        );
        let calls_text = fs::read_to_string(&calls).unwrap_or_default();
        assert!(
            !calls_text.contains("--user stop nexus-daemon.service"),
            "fail_reload={fail_reload}: must not stop daemon when foreign drop-in collides:\n{calls_text}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_protects_mixed_unit_with_short_timeout_stop_sec() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=1s\n",
    )
    .unwrap();

    let mut old_daemon = owned_sleep(&home, true);
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    let dropin_seen = root.path().join("dropin-seen.txt");
    let loaded_state = root.path().join("loaded-state.txt");
    fs::write(&loaded_state, "KillMode=mixed\nTimeoutStopUSec=1s\n").unwrap();
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show --property=MainPID,InvocationID nexus-daemon.service\")\n    printf 'MainPID={old_pid}\\nInvocationID=11111111111111111111111111111111\\n'\n    ;;\n  \"--user daemon-reload\")\n    if [ -f \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      printf 'KillMode=mixed\\nTimeoutStopUSec=60s\\n' > \"{}\"\n    fi\n    ;;\n  \"--user show \"*)\n    cat \"{}\"\n    ;;\n  \"--user stop nexus-daemon.service\")\n    if [ -f \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      cat \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" > \"{}\"\n    fi\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\n  \"--user restart nexus-mcp-hub.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\n    ;;\nesac\n",
            units.display(),
            loaded_state.display(),
            loaded_state.display(),
            units.display(),
            units.display(),
            dropin_seen.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let dropin_content = fs::read_to_string(&dropin_seen)
        .expect("mixed unit with TimeoutStopSec=1s must still receive temporary safe-stop drop-in");
    assert!(
        dropin_content.contains("KillMode=mixed"),
        "{dropin_content}"
    );
    assert!(
        dropin_content.contains("TimeoutStopSec=60s"),
        "{dropin_content}"
    );
    assert!(
        !units
            .join("nexus-daemon.service.d/99-nexus-upgrade-stop.conf")
            .exists(),
        "temporary upgrade drop-in must be cleaned up after stop"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_refuses_stop_when_later_dropin_overrides_safe_stop() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    let dropin_dir = units.join("nexus-daemon.service.d");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&dropin_dir).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\n",
    )
    .unwrap();
    let override_path = dropin_dir.join("zz-operator.conf");
    let override_content = "[Service]\nKillMode=control-group\nTimeoutStopSec=1s\n";
    fs::write(&override_path, override_content).unwrap();

    let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\nif [ \"$*\" = \"--user stop nexus-daemon.service\" ]; then\n  kill -9 {old_pid} 2>/dev/null || true\nfi\nif [ \"$*\" = \"--user start nexus-daemon.service\" ]; then\n  setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n  printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\nfi\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        !output.status.success(),
        "install must refuse before stopping when a lexically later drop-in overrides KillMode/TimeoutStopSec"
    );
    let calls_text = fs::read_to_string(&calls).unwrap_or_default();
    assert!(
        !calls_text.contains("--user stop nexus-daemon.service"),
        "must not call --user stop when later drop-in overrides safe stop:\n{calls_text}"
    );
    assert_eq!(
        fs::read_to_string(&override_path).unwrap(),
        override_content,
        "foreign overriding drop-in must be preserved untouched"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_reloads_stale_loaded_systemd_state_when_disk_unit_is_safe() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let loaded_state = root.path().join("loaded-state.txt");
    let stop_snapshot = root.path().join("stop-snapshot.txt");
    let dropin_at_stop = root.path().join("dropin-at-stop.txt");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    // On-disk unit already satisfies KillMode=mixed and TimeoutStopSec=60s, but the running
    // systemd manager still holds a stale loaded configuration (control-group / 1s).
    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\n",
    )
    .unwrap();
    fs::write(
        &loaded_state,
        "KillMode=control-group\nTimeoutStopUSec=1s\n",
    )
    .unwrap();

    let mut old_daemon = owned_sleep(&home, true);
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show --property=MainPID,InvocationID nexus-daemon.service\")\n    printf 'MainPID={old_pid}\\nInvocationID=11111111111111111111111111111111\\n'\n    ;;\n  \"--user show \"*)\n    cat \"{}\"\n    ;;\n  \"--user daemon-reload\")\n    printf 'KillMode=mixed\\nTimeoutStopUSec=60s\\n' > \"{}\"\n    ;;\n  \"--user stop nexus-daemon.service\")\n    cat \"{}\" > \"{}\"\n    if [ -e \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      printf 'present\\n' > \"{}\"\n    fi\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\n  \"--user restart nexus-mcp-hub.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\n    ;;\nesac\n",
            loaded_state.display(),
            loaded_state.display(),
            loaded_state.display(),
            stop_snapshot.display(),
            units.display(),
            dropin_at_stop.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let calls_text = fs::read_to_string(&calls).unwrap();
    let lines: Vec<&str> = calls_text.lines().collect();
    let stop_idx = lines
        .iter()
        .position(|line| *line == "--user stop nexus-daemon.service")
        .expect("stop call must be recorded");
    let first_show_idx = lines[..stop_idx]
        .iter()
        .position(|line| line.starts_with("--user show "))
        .expect("must inspect loaded systemd properties before stop");
    let reload_idx = lines[..stop_idx]
        .iter()
        .position(|line| *line == "--user daemon-reload")
        .expect("must run daemon-reload before stop when loaded properties are stale");
    let recheck_show_idx = lines[reload_idx + 1..stop_idx]
        .iter()
        .position(|line| line.starts_with("--user show "))
        .map(|offset| reload_idx + 1 + offset)
        .expect("must re-check loaded systemd properties after daemon-reload and before stop");
    assert!(
        first_show_idx < reload_idx && reload_idx < recheck_show_idx && recheck_show_idx < stop_idx,
        "expected show -> daemon-reload -> show -> stop ordering:\n{calls_text}"
    );

    let snapshot = fs::read_to_string(&stop_snapshot).unwrap();
    assert!(
        snapshot.contains("KillMode=mixed") && snapshot.contains("TimeoutStopUSec=60s"),
        "loaded manager state at stop must be safe after daemon-reload:\n{snapshot}"
    );
    assert!(
        !dropin_at_stop.exists(),
        "must not create unnecessary temporary drop-in when on-disk unit is already safe"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_refuses_stop_when_loaded_systemd_state_remains_unsafe_after_reload() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\n",
    )
    .unwrap();

    let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    // Manager continues reporting unsafe loaded properties even after daemon-reload.
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show \"*)\n    printf 'KillMode=control-group\\nTimeoutStopUSec=1s\\n'\n    ;;\n  \"--user stop nexus-daemon.service\")\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\nesac\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        !output.status.success(),
        "install must refuse before stop when loaded systemd properties remain unsafe after daemon-reload"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("refusing to stop"),
        "expected refusal error in stderr, got: {stderr}"
    );
    let calls_text = fs::read_to_string(&calls).unwrap_or_default();
    assert!(
        calls_text.contains("--user daemon-reload"),
        "must attempt daemon-reload before refusing:\n{calls_text}"
    );
    assert!(
        !calls_text.contains("--user stop nexus-daemon.service"),
        "must NOT call --user stop when loaded state remains unsafe:\n{calls_text}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_allows_safe_disk_unit_with_already_safe_loaded_state_without_dropin() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let dropin_at_stop = root.path().join("dropin-at-stop.txt");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\n",
    )
    .unwrap();

    let mut old_daemon = owned_sleep(&home, true);
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show --property=MainPID,InvocationID nexus-daemon.service\")\n    printf 'MainPID={old_pid}\\nInvocationID=11111111111111111111111111111111\\n'\n    ;;\n  \"--user show \"*)\n    printf 'KillMode=mixed\\nTimeoutStopUSec=60s\\n'\n    ;;\n  \"--user stop nexus-daemon.service\")\n    if [ -e \"{}/nexus-daemon.service.d/99-nexus-upgrade-stop.conf\" ]; then\n      printf 'present\\n' > \"{}\"\n    fi\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\n  \"--user restart nexus-mcp-hub.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" mcp-hub run --nexus-home \"$NEXUS_HOME\" --bind \"$NEXUS_MCP_HUB_BIND\" --no-playwright </dev/null >\"$NEXUS_HOME/mcp-hub-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/mcp-hub.pid\"\n    ;;\nesac\n",
            units.display(),
            dropin_at_stop.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let calls_text = fs::read_to_string(&calls).unwrap();
    let lines: Vec<&str> = calls_text.lines().collect();
    let stop_idx = lines
        .iter()
        .position(|line| *line == "--user stop nexus-daemon.service")
        .expect("stop call must be recorded");
    let show_idx = lines[..stop_idx]
        .iter()
        .position(|line| line.starts_with("--user show "))
        .expect("must inspect loaded systemd properties before stop");
    assert!(show_idx < stop_idx, "{calls_text}");
    assert!(
        !lines[..stop_idx].contains(&"--user daemon-reload"),
        "must not run unnecessary daemon-reload before stop when loaded state is already safe:\n{calls_text}"
    );
    assert!(
        !dropin_at_stop.exists(),
        "must not create unnecessary temporary drop-in when on-disk and loaded states are already safe"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_refuses_stop_when_show_returns_empty_stdout() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\n",
    )
    .unwrap();

    let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    // `systemctl --user show` exits 0 with empty stdout (Unavailable): must fail closed.
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show \"*)\n    exit 0\n    ;;\n  \"--user stop nexus-daemon.service\")\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\nesac\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        !output.status.success(),
        "install must fail closed when `systemctl --user show` returns empty stdout"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("refusing to stop"),
        "expected refusal error in stderr, got: {stderr}"
    );
    let calls_text = fs::read_to_string(&calls).unwrap_or_default();
    assert!(
        calls_text.contains("--user show "),
        "must query loaded properties before refusing:\n{calls_text}"
    );
    assert!(
        !calls_text.contains("--user stop nexus-daemon.service"),
        "must NOT call --user stop when `show` returns empty stdout:\n{calls_text}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_refuses_stop_when_show_exits_nonzero() {
    let root = tempfile::tempdir().unwrap();
    let fake_bin = root.path().join("bin");
    let config = root.path().join("config");
    let home = root.path().join(".nexus");
    let calls = root.path().join("systemctl.log");
    let units = config.join("systemd/user");
    fs::create_dir_all(&fake_bin).unwrap();
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&units).unwrap();

    fs::write(
        units.join("nexus-daemon.service"),
        "[Service]\nExecStart=/old/nexus daemon run\nKillMode=mixed\nTimeoutStopSec=60s\n",
    )
    .unwrap();

    let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let old_pid = old_daemon.id();
    fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

    // `systemctl --user show` exits 7 (Unavailable): must fail closed.
    let systemctl = fake_bin.join("systemctl");
    fs::write(
        &systemctl,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show \"*)\n    exit 7\n    ;;\n  \"--user stop nexus-daemon.service\")\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\nesac\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

    let output = nexus()
        .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
        .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
        .env("HOME", root.path())
        .env("XDG_CONFIG_HOME", &config)
        .env("NEXUS_HOME", &home)
        .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
        .env_remove("NEXUS_NAME")
        .env_remove("NEXUS_CLIENT_KEY")
        .env_remove("NEXUS_SESSION_ID")
        .output()
        .unwrap();

    stop_fake_service(&home);
    let _ = old_daemon.kill();
    let _ = old_daemon.wait();

    assert!(
        !output.status.success(),
        "install must fail closed when `systemctl --user show` exits non-zero"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("refusing to stop"),
        "expected refusal error in stderr, got: {stderr}"
    );
    let calls_text = fs::read_to_string(&calls).unwrap_or_default();
    assert!(
        calls_text.contains("--user show "),
        "must query loaded properties before refusing:\n{calls_text}"
    );
    assert!(
        !calls_text.contains("--user stop nexus-daemon.service"),
        "must NOT call --user stop when `show` exits non-zero:\n{calls_text}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_install_refuses_stop_when_legacy_post_reload_show_unavailable() {
    for show_exit_code in [0, 7] {
        let root = tempfile::tempdir().unwrap();
        let fake_bin = root.path().join("bin");
        let config = root.path().join("config");
        let home = root.path().join(".nexus");
        let calls = root.path().join("systemctl.log");
        let units = config.join("systemd/user");
        let dropin_dir = units.join("nexus-daemon.service.d");
        let dropin_path = dropin_dir.join("99-nexus-upgrade-stop.conf");
        fs::create_dir_all(&fake_bin).unwrap();
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&units).unwrap();

        fs::write(
            units.join("nexus-daemon.service"),
            "[Service]\nExecStart=/old/nexus daemon run\n",
        )
        .unwrap();

        let mut old_daemon = Command::new("/bin/sleep").arg("30").spawn().unwrap();
        let old_pid = old_daemon.id();
        fs::write(home.join("daemon.pid"), format!("{old_pid}\n")).unwrap();

        // Reload succeeds, but post-reload `show` returns Unavailable (empty stdout or exit 7).
        let systemctl = fake_bin.join("systemctl");
        fs::write(
            &systemctl,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n  \"--user show \"*)\n    exit {show_exit_code}\n    ;;\n  \"--user stop nexus-daemon.service\")\n    kill -9 {old_pid} 2>/dev/null || true\n    ;;\n  \"--user start nexus-daemon.service\")\n    setsid \"$NEXUS_TEST_DAEMON_BINARY\" daemon run </dev/null >\"$NEXUS_HOME/daemon-test.log\" 2>&1 &\n    printf '%s\\n' \"$!\" > \"$NEXUS_HOME/daemon.pid\"\n    ;;\nesac\n"
            ),
        )
        .unwrap();
        fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

        let output = nexus()
            .args(["daemon", "install", "--binary", env!("CARGO_BIN_EXE_nexus")])
            .env("PATH", format!("{}:/usr/bin:/bin", fake_bin.display()))
            .env("HOME", root.path())
            .env("XDG_CONFIG_HOME", &config)
            .env("NEXUS_HOME", &home)
            .env("NEXUS_TEST_SYSTEMCTL_LOG", &calls)
            .env_remove("NEXUS_NAME")
            .env_remove("NEXUS_CLIENT_KEY")
            .env_remove("NEXUS_SESSION_ID")
            .output()
            .unwrap();

        stop_fake_service(&home);
        let _ = old_daemon.kill();
        let _ = old_daemon.wait();

        assert!(
            !output.status.success(),
            "show_exit_code={show_exit_code}: install must fail closed when post-reload `show` is unavailable"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("refusing to stop"),
            "show_exit_code={show_exit_code}: expected refusal error in stderr, got: {stderr}"
        );
        let calls_text = fs::read_to_string(&calls).unwrap_or_default();
        assert!(
            calls_text.contains("--user daemon-reload"),
            "show_exit_code={show_exit_code}: must run daemon-reload before post-reload show:\n{calls_text}"
        );
        assert!(
            calls_text.contains("--user show "),
            "show_exit_code={show_exit_code}: must query loaded properties after daemon-reload:\n{calls_text}"
        );
        assert!(
            !calls_text.contains("--user stop nexus-daemon.service"),
            "show_exit_code={show_exit_code}: must NOT call --user stop when post-reload `show` is unavailable:\n{calls_text}"
        );
        assert!(
            !dropin_path.exists(),
            "show_exit_code={show_exit_code}: temporary drop-in must be cleaned up on refusal"
        );
        assert!(
            !dropin_dir.exists(),
            "show_exit_code={show_exit_code}: newly created empty drop-in dir must be cleaned up on refusal"
        );
    }
}
