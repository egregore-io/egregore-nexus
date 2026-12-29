//! T-1284: A non-default `NEXUS_HOME` must never write, restart, stop, enable, disable, or reuse
//! the user's default systemd units (`nexus-daemon.service`, `nexus-gateway.service`,
//! `nexus-mcp-hub.service`, `nexus-webconsole.service`).
//!
//! All tests run in a strictly isolated tempdir with a fake `HOME`, fake `XDG_CONFIG_HOME`, and a
//! fake `systemctl` spy in `PATH`. They never touch Owner's real `~/.nexus`, port `4100`, or the
//! host's user systemd units.
#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::json;
use sha2::{Digest, Sha256};

fn sha256_file(path: &Path) -> String {
    let bytes = fs::read(path).expect("unit file must exist");
    format!("{:x}", Sha256::digest(&bytes))
}

struct IsolatedStack {
    _root: tempfile::TempDir,
    home: PathBuf,
    default_nexus_home: PathBuf,
    isolated_nexus_home: PathBuf,
    xdg_config_home: PathBuf,
    fake_bin: PathBuf,
    managed_root: PathBuf,
    launcher: PathBuf,
    daemon_unit: PathBuf,
    gateway_unit: PathBuf,
    mcp_hub_unit: PathBuf,
    calls_log: PathBuf,
    binary: PathBuf,
}

impl IsolatedStack {
    fn new() -> Self {
        // Prefer /dev/shm (real tmpfs, short path well under SUN_LEN, and never overlayfs where
        // /proc/locks dev IDs can diverge from stat()); fall back to system temp dir otherwise.
        let root =
            tempfile::tempdir_in("/dev/shm").unwrap_or_else(|_| tempfile::tempdir().unwrap());
        let home = root.path().join("home");
        let default_nexus_home = home.join(".nexus");
        let isolated_nexus_home = root.path().join("soak-nexus-home");
        let xdg_config_home = home.join(".config");
        let units_dir = xdg_config_home.join("systemd/user");
        let fake_bin = root.path().join("bin");
        let managed_root = root.path().join("prefix/lib/node_modules/@egregore/nexus");
        let launcher = managed_root.join("bin/nexus.mjs");
        let calls_log = root.path().join("systemctl.log");
        let binary = fs::canonicalize(env!("CARGO_BIN_EXE_nexus")).unwrap();

        fs::create_dir_all(&default_nexus_home).unwrap();
        fs::create_dir_all(&isolated_nexus_home).unwrap();
        fs::create_dir_all(&units_dir).unwrap();
        fs::create_dir_all(&fake_bin).unwrap();
        fs::create_dir_all(launcher.parent().unwrap()).unwrap();

        fs::write(&launcher, "// isolated npm launcher fixture\n").unwrap();
        fs::write(
            managed_root.join("package.json"),
            json!({
                "name": "@egregore/nexus",
                "version": env!("CARGO_PKG_VERSION"),
            })
            .to_string(),
        )
        .unwrap();

        let daemon_unit = units_dir.join("nexus-daemon.service");
        let gateway_unit = units_dir.join("nexus-gateway.service");
        let mcp_hub_unit = units_dir.join("nexus-mcp-hub.service");

        fs::write(
            &daemon_unit,
            format!(
                "# live default user daemon unit\n[Unit]\nDescription=Nexus daemon\n\n[Service]\nType=simple\nExecStart=/live/default/nexus daemon run\nEnvironment=NEXUS_HOME={}\nKillMode=mixed\nTimeoutStopSec=60s\n",
                default_nexus_home.display()
            ),
        )
        .unwrap();
        fs::write(
            &gateway_unit,
            format!(
                "# live default user gateway unit\n[Unit]\nDescription=Nexus Gateway\n\n[Service]\nType=simple\nExecStart=/live/default/nexus-gateway\nEnvironment=NEXUS_HOME={}\n",
                default_nexus_home.display()
            ),
        )
        .unwrap();
        fs::write(
            &mcp_hub_unit,
            format!(
                "# live default user mcp-hub unit\n[Unit]\nDescription=Nexus MCP Hub\n\n[Service]\nType=simple\nExecStart=/live/default/nexus mcp-hub\nEnvironment=NEXUS_HOME={}\n",
                default_nexus_home.display()
            ),
        )
        .unwrap();

        // Spy systemctl: logs every invocation and reports KillMode=mixed so an unguarded
        // service_upgrade path would actually proceed to rewrite & restart (reproducing 12-11).
        let systemctl = fake_bin.join("systemctl");
        fs::write(
            &systemctl,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$NEXUS_TEST_SYSTEMCTL_LOG"
case "$*" in
  "--user show --property=KillMode --property=TimeoutStopUSec nexus-daemon.service")
    printf 'KillMode=mixed\nTimeoutStopUSec=60s\n'
    ;;
  "--user show --property=Version --value")
    printf '255\n'
    ;;
esac
exit 0
"#,
        )
        .unwrap();
        fs::set_permissions(&systemctl, fs::Permissions::from_mode(0o755)).unwrap();

        Self {
            _root: root,
            home,
            default_nexus_home,
            isolated_nexus_home,
            xdg_config_home,
            fake_bin,
            managed_root,
            launcher,
            daemon_unit,
            gateway_unit,
            mcp_hub_unit,
            calls_log,
            binary,
        }
    }

    fn base_cmd(&self, args: &[&str], nexus_home: &Path, npm_managed: bool) -> Command {
        let mut cmd = Command::new(&self.binary);
        cmd.args(args)
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", self.fake_bin.display()))
            .env("LC_ALL", "C")
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.xdg_config_home)
            .env("XDG_DATA_HOME", self.home.join(".local/share"))
            .env("NEXUS_HOME", nexus_home)
            .env("NEXUS_TEST_SYSTEMCTL_LOG", &self.calls_log)
            .current_dir(&self.home)
            .stdin(Stdio::null());
        if npm_managed {
            cmd.env("NEXUS_INSTALL_METHOD", "npm")
                .env("NEXUS_MANAGED_PACKAGE", "@egregore/nexus")
                .env("NEXUS_MANAGED_PACKAGE_ROOT", &self.managed_root)
                .env("NEXUS_LAUNCHER_PATH", &self.launcher);
        }
        cmd
    }

    fn systemctl_calls(&self) -> String {
        fs::read_to_string(&self.calls_log).unwrap_or_default()
    }

    fn stop_isolated_daemon_if_running(&self) {
        let _ = self
            .base_cmd(
                &["daemon", "stop", "--force"],
                &self.isolated_nexus_home,
                false,
            )
            .output();
    }
}

impl Drop for IsolatedStack {
    fn drop(&mut self) {
        self.stop_isolated_daemon_if_running();
    }
}

#[test]
fn non_default_nexus_home_npm_command_never_rewrites_or_restarts_default_systemd_units() {
    let stack = IsolatedStack::new();
    let daemon_before = sha256_file(&stack.daemon_unit);
    let gateway_before = sha256_file(&stack.gateway_unit);

    // Exact 12-11 soak trigger: an npm-managed CLI invocation (`nexus members`, which runs
    // `service_upgrade::repair_npm_services()`) with a non-default NEXUS_HOME while default
    // ~/.config/systemd/user/nexus-{daemon,gateway}.service exist.
    let _output = stack
        .base_cmd(&["members"], &stack.isolated_nexus_home, true)
        .output()
        .unwrap();

    let daemon_after = sha256_file(&stack.daemon_unit);
    let gateway_after = sha256_file(&stack.gateway_unit);
    let calls = stack.systemctl_calls();

    assert_eq!(
        daemon_before,
        daemon_after,
        "non-default NEXUS_HOME rewrote default nexus-daemon.service!\ncontent:\n{}",
        fs::read_to_string(&stack.daemon_unit).unwrap()
    );
    assert_eq!(
        gateway_before,
        gateway_after,
        "non-default NEXUS_HOME rewrote default nexus-gateway.service!\ncontent:\n{}",
        fs::read_to_string(&stack.gateway_unit).unwrap()
    );
    assert!(
        calls.trim().is_empty(),
        "non-default NEXUS_HOME must never invoke systemctl on default units; got:\n{calls}"
    );
}

#[test]
fn non_default_nexus_home_daemon_start_restart_stop_never_touches_default_systemd_unit() {
    let stack = IsolatedStack::new();
    let daemon_before = sha256_file(&stack.daemon_unit);
    let gateway_before = sha256_file(&stack.gateway_unit);

    // `nexus daemon start` on a non-default NEXUS_HOME must self-daemonize rather than calling
    // `systemctl --user start nexus-daemon.service`.
    let start = stack
        .base_cmd(&["daemon", "start"], &stack.isolated_nexus_home, false)
        .output()
        .unwrap();
    let start_out = String::from_utf8_lossy(&start.stdout);
    let start_err = String::from_utf8_lossy(&start.stderr);
    assert!(
        start.status.success(),
        "isolated `nexus daemon start` should succeed via self-daemonization.\nstdout={start_out}\nstderr={start_err}"
    );
    assert!(
        start_out.contains("supervisor=self"),
        "isolated `nexus daemon start` must use self supervisor, not systemd.\nstdout={start_out}\nstderr={start_err}"
    );

    let restart = stack
        .base_cmd(&["daemon", "restart"], &stack.isolated_nexus_home, false)
        .output()
        .unwrap();
    let restart_out = String::from_utf8_lossy(&restart.stdout);
    let restart_err = String::from_utf8_lossy(&restart.stderr);
    assert!(
        restart.status.success(),
        "isolated `nexus daemon restart` should succeed via self-daemonization.\nstdout={restart_out}\nstderr={restart_err}"
    );
    assert!(
        restart_out.contains("supervisor=self"),
        "isolated `nexus daemon restart` must use self supervisor, not systemd.\nstdout={restart_out}\nstderr={restart_err}"
    );

    let stop = stack
        .base_cmd(&["daemon", "stop"], &stack.isolated_nexus_home, false)
        .output()
        .unwrap();
    assert!(
        stop.status.success(),
        "isolated `nexus daemon stop` should succeed.\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&stop.stdout),
        String::from_utf8_lossy(&stop.stderr)
    );

    assert_eq!(
        daemon_before,
        sha256_file(&stack.daemon_unit),
        "default nexus-daemon.service checksum changed"
    );
    assert_eq!(
        gateway_before,
        sha256_file(&stack.gateway_unit),
        "default nexus-gateway.service checksum changed"
    );
    let calls = stack.systemctl_calls();
    assert!(
        calls.trim().is_empty(),
        "isolated daemon start/restart/stop must never invoke systemctl; got:\n{calls}"
    );
    // Also confirm the default ~/.nexus was never touched with a pid/lock file.
    assert!(
        !stack.default_nexus_home.join("daemon.pid").exists(),
        "isolated daemon must not write to default ~/.nexus/daemon.pid"
    );
}

#[test]
fn non_default_nexus_home_refuses_service_install_and_uninstall_for_default_units() {
    let stack = IsolatedStack::new();
    let daemon_before = sha256_file(&stack.daemon_unit);
    let gateway_before = sha256_file(&stack.gateway_unit);
    let mcp_hub_before = sha256_file(&stack.mcp_hub_unit);

    for args in [
        vec!["daemon", "install"],
        vec!["daemon", "uninstall"],
        vec!["gateway", "install"],
        vec!["gateway", "uninstall"],
        vec!["mcp-hub", "install"],
        vec!["mcp-hub", "uninstall"],
    ] {
        let output = stack
            .base_cmd(&args, &stack.isolated_nexus_home, false)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            !output.status.success(),
            "`nexus {}` with non-default NEXUS_HOME must be refused!\nstdout={stdout}\nstderr={stderr}",
            args.join(" ")
        );
        assert!(
            stderr.to_lowercase().contains("non-default nexus_home"),
            "`nexus {}` refusal should clearly name non-default NEXUS_HOME; stderr={stderr}",
            args.join(" ")
        );
    }

    assert_eq!(
        daemon_before,
        sha256_file(&stack.daemon_unit),
        "default nexus-daemon.service was modified"
    );
    assert_eq!(
        gateway_before,
        sha256_file(&stack.gateway_unit),
        "default nexus-gateway.service was modified"
    );
    assert_eq!(
        mcp_hub_before,
        sha256_file(&stack.mcp_hub_unit),
        "default nexus-mcp-hub.service was modified"
    );
    let calls = stack.systemctl_calls();
    assert!(
        calls.trim().is_empty(),
        "refused install/uninstall commands must never invoke systemctl; got:\n{calls}"
    );
}

#[test]
fn default_nexus_home_helper_normalizes_default_variants_and_rejects_isolated_homes() {
    let default_home = nexus::daemon::lifecycle::default_nexus_home();
    assert!(nexus::daemon::lifecycle::is_default_nexus_home(
        &default_home
    ));
    assert!(nexus::daemon::lifecycle::is_default_nexus_home(
        &default_home.join(".")
    ));
    let with_trailing_slash = PathBuf::from(format!("{}/", default_home.display()));
    assert!(nexus::daemon::lifecycle::is_default_nexus_home(
        &with_trailing_slash
    ));

    let isolated = default_home
        .parent()
        .unwrap_or_else(|| Path::new("/tmp"))
        .join("isolated-soak-nexus-home");
    assert!(!nexus::daemon::lifecycle::is_default_nexus_home(&isolated));
    assert!(
        nexus::daemon::lifecycle::ensure_default_nexus_home_for_service(&isolated, "restart")
            .is_err()
    );
}
