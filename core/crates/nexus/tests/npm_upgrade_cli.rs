//! Actual first-command npm bridge with an isolated service manager and a native daemon.
#![cfg(target_os = "linux")]
use std::fs;
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use nexus::daemon::daemon_ipc::read_daemon_ipc_endpoint;
use nexus_contracts::MemberListResponse;
use rustix::process::{pidfd_open, pidfd_send_signal, Pid, PidfdFlags, Signal};
use serde_json::{json, Value};

struct Fixture {
    _root: tempfile::TempDir,
    home: PathBuf,
    nexus_home: PathBuf,
    managed_root: PathBuf,
    launcher: PathBuf,
    binary: PathBuf,
    fake_bin: PathBuf,
    unit: PathBuf,
    calls: PathBuf,
    new_pid: PathBuf,
    timeline: PathBuf,
    loaded: PathBuf,
    old: Child,
    daemon_handle: Option<OwnedFd>,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let nexus_home = home.join(".nexus");
        let managed_root = root.path().join("prefix/lib/node_modules/@egregore/nexus");
        let launcher = managed_root.join("bin/nexus.mjs");
        let fake_bin = root.path().join("bin");
        let unit = home.join(".config/systemd/user/nexus-daemon.service");
        let calls = root.path().join("systemctl.log");
        let new_pid = root.path().join("owned-daemon.pid");
        let timeline = root.path().join("startup.log");
        let loaded = root.path().join("loaded-systemd.properties");
        let binary = fs::canonicalize(env!("CARGO_BIN_EXE_nexus")).unwrap();
        fs::create_dir_all(&nexus_home).unwrap();
        fs::create_dir_all(launcher.parent().unwrap()).unwrap();
        fs::create_dir_all(unit.parent().unwrap()).unwrap();
        fs::create_dir_all(&fake_bin).unwrap();
        fs::write(&launcher, "// disposable managed npm launcher\n").unwrap();
        fs::write(
            managed_root.join("package.json"),
            json!({
                "name":"@egregore/nexus", "version":env!("CARGO_PKG_VERSION")
            })
            .to_string(),
        )
        .unwrap();
        fs::write(&unit, format!(
            "# operator-edited old managed definition\n[Service]\nExecStart=/old/edited/nexus daemon run\nEnvironment=NEXUS_HOME={}\nEnvironment=\"PATH=/old/edited/bin\"\nKillMode=mixed\nTimeoutStopSec=60s\n",
            nexus_home.display(),
        )).unwrap();
        fs::write(fake_bin.join("systemctl"), r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$NEXUS_FIXTURE_CALLS"
case "$*" in
  "--user daemon-reload")
    # Model manager-cached properties from the current main unit and ordered drop-ins.
    # This fixture is not a native-systemd proof; production must query its manager.
    if [ "${NEXUS_FIXTURE_SHOW_MODE:-}" = "stale" ]; then exit 0; fi
    set -- "$NEXUS_FIXTURE_UNIT"
    for dropin in "$NEXUS_FIXTURE_UNIT".d/*.conf; do
      if [ -f "$dropin" ]; then set -- "$@" "$dropin"; fi
    done
    awk '
      /^\[/ { section=$0 }
      section == "[Service]" && /^KillMode=/ { mode=substr($0,10) }
      section == "[Service]" && /^TimeoutStopSec=/ { timeout=substr($0,16) }
      END { printf "KillMode=%s\nTimeoutStopUSec=%s\n",mode,timeout }
    ' "$@" > "$NEXUS_FIXTURE_LOADED"
    exit 0 ;;
  "--user show --property=KillMode --property=TimeoutStopUSec nexus-daemon.service")
    case "${NEXUS_FIXTURE_SHOW_MODE:-}" in
      unknown) exit 0 ;;
      error) exit 7 ;;
      *) cat "$NEXUS_FIXTURE_LOADED" ;;
    esac
    exit 0 ;;
  "--user restart nexus-daemon.service")
    kill "$NEXUS_FIXTURE_OLD_PID" 2>/dev/null || true
    setsid /bin/sh -c 'sleep 0.25; printf "daemon-exec\n" >> "$NEXUS_FIXTURE_TIMELINE"; exec "$NEXUS_NATIVE_BIN" daemon run' </dev/null >"$NEXUS_HOME/daemon-fixture.log" 2>&1 &
    daemon_pid=$!
    printf '%s\n' "$daemon_pid" > "$NEXUS_HOME/daemon.pid"
    printf '%s\n' "$daemon_pid" > "$NEXUS_FIXTURE_DAEMON_PID"
    printf 'pid-published\n' >> "$NEXUS_FIXTURE_TIMELINE"
    exit 0 ;;
  *) exit 64 ;;
esac
"#).unwrap();
        fs::set_permissions(
            fake_bin.join("systemctl"),
            fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        fs::write(&loaded, "KillMode=control-group\nTimeoutStopUSec=1s\n").unwrap();
        let old = std::process::Command::new("/bin/sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let fixture = Self {
            _root: root,
            home,
            nexus_home,
            managed_root,
            launcher,
            binary,
            fake_bin,
            unit,
            calls,
            new_pid,
            timeline,
            loaded,
            old,
            daemon_handle: None,
        };
        // The old live PID is deliberately not ready; repair must replace it and wait for IPC.
        fs::write(
            fixture.nexus_home.join("daemon.pid"),
            fixture.old.id().to_string(),
        )
        .unwrap();
        fixture
    }

    fn command(&self, args: &[&str]) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(args)
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin", self.fake_bin.display()))
            .env("LC_ALL", "C")
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("XDG_DATA_HOME", self.home.join(".local/share"))
            .env("NEXUS_HOME", &self.nexus_home)
            .env("NEXUS_INSTALL_METHOD", "npm")
            .env("NEXUS_MANAGED_PACKAGE", "@egregore/nexus")
            .env("NEXUS_MANAGED_PACKAGE_ROOT", &self.managed_root)
            .env("NEXUS_LAUNCHER_PATH", &self.launcher)
            .env("NEXUS_NATIVE_BIN", &self.binary)
            .env("NEXUS_FIXTURE_CALLS", &self.calls)
            .env("NEXUS_FIXTURE_DAEMON_PID", &self.new_pid)
            .env("NEXUS_FIXTURE_TIMELINE", &self.timeline)
            .env("NEXUS_FIXTURE_UNIT", &self.unit)
            .env("NEXUS_FIXTURE_LOADED", &self.loaded)
            .env("NEXUS_FIXTURE_OLD_PID", self.old.id().to_string())
            .current_dir(&self.home)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    fn pin_started_daemon(&mut self) {
        if self.daemon_handle.is_none() {
            self.daemon_handle = fs::read_to_string(&self.new_pid)
                .ok()
                .and_then(|pid| pid.trim().parse::<i32>().ok())
                .and_then(Pid::from_raw)
                .and_then(|pid| pidfd_open(pid, PidfdFlags::empty()).ok());
        }
    }

    fn restart_count(&self) -> usize {
        fs::read_to_string(&self.calls)
            .unwrap_or_default()
            .lines()
            .filter(|line| *line == "--user restart nexus-daemon.service")
            .count()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        // Cleanup also runs on failed assertions or a killed CLI. Only the PID created by this
        // fixture's script is considered, then pidfd pins it through graceful/forced cleanup.
        self.pin_started_daemon();
        if let Some(handle) = &self.daemon_handle {
            let _ = pidfd_send_signal(handle, Signal::TERM);
            std::thread::sleep(Duration::from_millis(150));
            let _ = pidfd_send_signal(handle, Signal::KILL);
        }
        let _ = self.old.kill();
        let _ = self.old.wait();
    }
}

async fn output(mut command: tokio::process::Command) -> std::process::Output {
    tokio::time::timeout(Duration::from_secs(40), command.output())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn first_normal_cli_repairs_existing_service_waits_for_real_ipc_and_is_idempotent() {
    let mut fixture = Fixture::new();
    let old_pid = fixture.old.id();
    assert!(!fixture.nexus_home.join("service-upgrade.json").exists());
    let started = Instant::now();
    let first = output(fixture.command(&["--json", "members"])).await;
    fixture.pin_started_daemon();
    assert!(
        first.status.success(),
        "stdout={} stderr={} daemon={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr),
        fs::read_to_string(fixture.nexus_home.join("daemon-fixture.log")).unwrap_or_default()
    );
    let members: MemberListResponse = serde_json::from_slice(&first.stdout).unwrap();
    assert!(first.stderr.is_empty());
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert_eq!(fixture.restart_count(), 1);
    let calls = fs::read_to_string(&fixture.calls).unwrap();
    let show = calls
        .find("--user show --property=KillMode --property=TimeoutStopUSec nexus-daemon.service")
        .unwrap();
    assert!(show < calls.find("--user restart nexus-daemon.service").unwrap());
    assert_eq!(
        fs::read_to_string(&fixture.loaded).unwrap(),
        "KillMode=mixed\nTimeoutStopUSec=60s\n"
    );
    assert_eq!(
        fs::read_to_string(&fixture.timeline).unwrap(),
        "pid-published\ndaemon-exec\n"
    );
    let pid = fs::read_to_string(fixture.nexus_home.join("daemon.pid")).unwrap();
    assert_ne!(pid.trim(), old_pid.to_string());
    assert_eq!(
        pid.trim(),
        fs::read_to_string(&fixture.new_pid).unwrap().trim()
    );
    assert!(fixture.daemon_handle.is_some());
    assert!(read_daemon_ipc_endpoint(&fixture.nexus_home)
        .unwrap()
        .path
        .exists());
    let unit = fs::read_to_string(&fixture.unit).unwrap();
    assert!(unit.contains(&format!(
        "ExecStart={} daemon run",
        fixture.binary.display()
    )));
    assert!(!unit.contains("/old/edited"));
    assert!(unit.contains("KillMode=mixed\nTimeoutStopSec=60s"));
    let stamp_path = fixture.nexus_home.join("service-upgrade-receipt.json");
    let stamp_bytes = fs::read(&stamp_path).unwrap();
    let stamp: Value = serde_json::from_slice(&stamp_bytes).unwrap();
    assert_eq!(stamp["complete"], true);
    assert_eq!(stamp["daemon"], false);
    assert_eq!(stamp["gateway"], false);
    assert_eq!(
        stamp["stamp"]["executable"],
        fixture.binary.to_str().unwrap()
    );
    assert!(!fixture.nexus_home.join("first-run.json").exists());
    assert!(!fixture
        .unit
        .with_file_name("nexus-gateway.service")
        .exists());

    let second = output(fixture.command(&["--json", "members"])).await;
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert!(second.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<MemberListResponse>(&second.stdout).unwrap(),
        members
    );
    assert_eq!(fixture.restart_count(), 1);
    assert_eq!(fs::read_to_string(&fixture.unit).unwrap(), unit);
    assert_eq!(fs::read(&stamp_path).unwrap(), stamp_bytes);
    assert_eq!(
        fs::read_to_string(fixture.nexus_home.join("daemon.pid")).unwrap(),
        pid
    );
}

#[tokio::test]
async fn help_version_agent_and_noautostart_paths_do_not_repair_or_start_services() {
    for mode in ["help", "version", "daemon-help", "agent", "noautostart"] {
        let fixture = Fixture::new();
        let original = fs::read(&fixture.unit).unwrap();
        let mut command = match mode {
            "help" => fixture.command(&["--help"]),
            "version" => fixture.command(&["--version"]),
            "daemon-help" => fixture.command(&["daemon", "--help"]),
            _ => fixture.command(&["--json", "members"]),
        };
        if mode == "agent" {
            command
                .env("NEXUS_AGENT_ID", "a_unregistered_fixture")
                .env("NEXUS_CLIENT_KEY", "unregistered-fixture-key")
                .env("NEXUS_KIND", "agent");
        } else if mode == "noautostart" {
            command.env("NEXUS_NO_AUTOSTART", "1");
        }
        let result = output(command).await;
        assert_eq!(
            result.status.success(),
            !matches!(mode, "agent" | "noautostart"),
            "mode={mode}"
        );
        assert_eq!(fs::read(&fixture.unit).unwrap(), original);
        assert!(
            !fixture.calls.exists(),
            "mode={mode}: service manager was reached"
        );
        assert!(!fixture.new_pid.exists());
        assert!(!fixture.nexus_home.join("service-upgrade.json").exists());
        assert!(!fixture.nexus_home.join("service-upgrade.lock").exists());
        assert!(!fixture.nexus_home.join("first-run.json").exists());
    }
}

#[tokio::test]
async fn unsafe_or_unknown_systemd_stop_state_refuses_disruption_and_retains_pending_intent() {
    for mode in ["foreign-unsafe", "stale", "unknown", "error"] {
        let mut fixture = Fixture::new();
        let dropin = fixture
            .unit
            .with_file_name("nexus-daemon.service.d")
            .join("zz-operator.conf");
        fs::create_dir_all(dropin.parent().unwrap()).unwrap();
        let foreign = if mode == "foreign-unsafe" {
            "[Service]\nKillMode=control-group\nTimeoutStopSec=1s\n"
        } else {
            "[Service]\nEnvironment=OPERATOR_SETTING=preserve-me\n"
        };
        fs::write(&dropin, foreign).unwrap();
        for _ in 0..2 {
            let mut command = fixture.command(&["--json", "members"]);
            if mode != "foreign-unsafe" {
                command.env("NEXUS_FIXTURE_SHOW_MODE", mode);
            }
            let refused = output(command).await;
            assert!(!refused.status.success(), "mode={mode}");
            assert!(refused.stdout.is_empty());
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("refusing to stop"),
                "mode={mode}: {}",
                String::from_utf8_lossy(&refused.stderr)
            );
            assert_eq!(fixture.restart_count(), 0);
            let calls = fs::read_to_string(&fixture.calls).unwrap();
            assert!(!calls.lines().any(
                |line| line.starts_with("--user stop ") || line.starts_with("--user restart ")
            ));
            assert!(!fixture.new_pid.exists());
            assert!(fixture.old.try_wait().unwrap().is_none());
            assert_eq!(fs::read_to_string(&dropin).unwrap(), foreign);
            assert!(!dropin.with_file_name("99-nexus-upgrade-stop.conf").exists());
            let pending: Value = serde_json::from_slice(
                &fs::read(fixture.nexus_home.join("service-upgrade.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(pending["complete"], false);
            assert_eq!(pending["daemon"], true);
            assert_eq!(pending["gateway"], false);
        }
        // A later operator correction makes the retained plan resumable; the bridge never
        // edits that foreign file itself, and completion still requires a real serving daemon.
        if mode == "foreign-unsafe" {
            fs::write(&dropin, "[Service]\nKillMode=mixed\nTimeoutStopSec=60s\n").unwrap();
        }
        let resumed = output(fixture.command(&["--json", "members"])).await;
        fixture.pin_started_daemon();
        assert!(
            resumed.status.success(),
            "mode={mode}: {}",
            String::from_utf8_lossy(&resumed.stderr)
        );
        assert!(resumed.stderr.is_empty());
        serde_json::from_slice::<MemberListResponse>(&resumed.stdout).unwrap();
        assert_eq!(fixture.restart_count(), 1);
        let complete: Value = serde_json::from_slice(
            &fs::read(fixture.nexus_home.join("service-upgrade-receipt.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(complete["complete"], true);
    }
}

#[test]
fn queued_and_fresh_legacy_clients_cannot_read_or_replace_the_upgrade_record() {
    use nexus::service_upgrade::protect_service_upgrade_record;
    use std::io::Read;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("service-upgrade.json");
    let lock = root.path().join("service-upgrade.lock");
    let installer = fs::File::create(&lock).unwrap();
    installer.try_lock().unwrap();
    let queued = fs::File::open(&lock).unwrap();
    assert!(matches!(
        queued.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    let previous = br#"{"complete":false,"daemon":true,"gateway":true}"#;
    fs::write(&path, b"old complete stamp").unwrap();
    // Pause migration after creating the exchange target. The installer
    // publishes newer pending intent while still holding the original lock.
    fs::create_dir(root.path().join("service-upgrade-receipt.json")).unwrap();
    let pending = root.path().join("new-pending.tmp");
    fs::write(&pending, previous).unwrap();
    fs::rename(&pending, &path).unwrap();
    protect_service_upgrade_record(root.path()).unwrap();
    drop(installer);
    for caller in [queued, fs::File::open(&lock).unwrap()] {
        caller.try_lock().unwrap();
        let mut bytes = Vec::new();
        let err = fs::File::open(&path)
            .unwrap()
            .take(16385)
            .read_to_end(&mut bytes)
            .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EISDIR));
        let stale = root.path().join("stale.tmp");
        fs::write(&stale, b"stale").unwrap();
        assert!(fs::rename(&stale, &path).is_err());
        protect_service_upgrade_record(root.path()).unwrap();
        assert_eq!(
            fs::read(root.path().join("service-upgrade-receipt.json")).unwrap(),
            previous
        );
    }
}

#[tokio::test]
async fn stale_npm_commands_leave_a_live_daemon_and_pending_upgrade_alone() {
    let mut fixture = Fixture::new();
    let started = output(fixture.command(&["--json", "members"])).await;
    fixture.pin_started_daemon();
    assert!(
        started.status.success(),
        "{}",
        String::from_utf8_lossy(&started.stderr)
    );
    let pid = fixture.nexus_home.join("daemon.pid");
    let original_pid = fs::read(&pid).unwrap();
    let stamp = fixture.nexus_home.join("service-upgrade-receipt.json");
    let mut pending: Value = serde_json::from_slice(&fs::read(&stamp).unwrap()).unwrap();
    pending["complete"] = json!(false);
    pending["daemon"] = json!(true);
    pending["gateway"] = json!(true);
    pending["stamp"]["release"] = json!("99.0.0");
    let saved = serde_json::to_vec(&pending).unwrap();
    fs::write(&stamp, &saved).unwrap();
    let newer = "[Service]\nExecStart=/newer/nexus daemon run\n";
    fs::write(&fixture.unit, newer).unwrap();
    let before = fs::read(&fixture.calls).unwrap();
    for args in [
        &["notify", "--target", "missing", "test"][..],
        &["dm", "missing", "-m", "test"],
        &["msg", "dm", "missing", "-m", "test"],
        &["status"],
        &["members"],
    ] {
        let result = output(fixture.command(args)).await;
        assert_ne!(
            result.status.code(),
            Some(2),
            "{args:?} {:?}",
            result.stderr
        );
        assert_eq!(fs::read(&fixture.calls).unwrap(), before, "{args:?}");
        assert_eq!(fs::read(&pid).unwrap(), original_pid);
        assert_eq!(fs::read(&stamp).unwrap(), saved);
        assert_eq!(fs::read_to_string(&fixture.unit).unwrap(), newer);
    }
}
