//! Shared hermetic native fixtures; run runtime consumers only in a disposable validator.
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");
pub(crate) const FAKE_CODEX_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");

pub(crate) struct ScratchEnv {
    pub(crate) root: tempfile::TempDir,
    pub(crate) home: PathBuf,
    pub(crate) nexus_home: PathBuf,
    pub(crate) codex_home: PathBuf,
    pub(crate) bin_dir: PathBuf,
    pub(crate) sysbin_dir: PathBuf,
    pub(crate) work_dir: PathBuf,
    pub(crate) tmp_dir: PathBuf,
    pub(crate) pid_log: PathBuf,
    pub(crate) codex_pid_log: PathBuf,
    pub(crate) dbus_address: Option<String>,
    pub(crate) dbus_responder: Option<Child>,
    pub(crate) dbus_daemon: Option<Child>,
    pub(crate) daemons: Vec<Child>,
}

#[cfg(target_os = "linux")]
fn start_private_unlocked_keyring_dbus(dbus_dir: &Path) -> (String, Child, Child) {
    use std::io::{BufRead as _, BufReader, Read as _};

    fs::create_dir_all(dbus_dir).unwrap();
    let conf_path = dbus_dir.join("bus.conf");
    fs::write(
        &conf_path,
        format!(
            "<busconfig><type>session</type><listen>unix:tmpdir={}</listen><policy context=\"default\"><allow send_destination=\"*\"/><allow own=\"*\"/><allow receive_sender=\"*\"/></policy></busconfig>",
            dbus_dir.display()
        ),
    )
    .unwrap();
    let mut daemon = Command::new("/usr/bin/dbus-daemon")
        .arg("--nofork")
        .arg(format!("--config-file={}", conf_path.display()))
        .arg("--print-address=1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn private dbus-daemon for scratch keyring test");
    let mut addr = String::new();
    let stdout = daemon.stdout.take().unwrap();
    BufReader::new(stdout)
        .read_line(&mut addr)
        .expect("read private dbus-daemon address");
    let addr = addr.trim().to_string();
    assert!(
        !addr.is_empty(),
        "private dbus-daemon printed empty address"
    );

    const RESPONDER: &str = r#"
import os
from gi.repository import Gio, GLib

bus = Gio.DBusConnection.new_for_address_sync(
    os.environ["DBUS_SESSION_BUS_ADDRESS"],
    Gio.DBusConnectionFlags.AUTHENTICATION_CLIENT | Gio.DBusConnectionFlags.MESSAGE_BUS_CONNECTION,
    None,
    None,
)
xml = '<node><interface name="org.freedesktop.DBus.Properties"><method name="Get"><arg type="s" direction="in"/><arg type="s" direction="in"/><arg type="v" direction="out"/></method></interface></node>'
info = Gio.DBusNodeInfo.new_for_xml(xml)

def get(conn, sender, path, interface, method, params, invocation):
    if params.unpack() != ("org.freedesktop.Secret.Collection", "Locked"):
        invocation.return_dbus_error("org.example.BadProperty", "unexpected property")
        return
    invocation.return_value(GLib.Variant("(v)", (GLib.Variant("b", False),)))

bus.register_object("/org/freedesktop/secrets/collection/login", info.interfaces[0], get, None, None)
bus.call_sync(
    "org.freedesktop.DBus",
    "/org/freedesktop/DBus",
    "org.freedesktop.DBus",
    "RequestName",
    GLib.Variant("(su)", ("org.freedesktop.secrets", 0)),
    None,
    Gio.DBusCallFlags.NONE,
    2000,
    None,
)
print("READY", flush=True)
GLib.MainLoop().run()
"#;
    let mut responder = Command::new("/usr/bin/python3")
        .args(["-c", RESPONDER])
        .env("DBUS_SESSION_BUS_ADDRESS", &addr)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn private unlocked secret-service responder");
    let mut ready = String::new();
    let resp_stdout = responder.stdout.take().unwrap();
    BufReader::new(resp_stdout)
        .read_line(&mut ready)
        .expect("read responder READY line");
    if ready.trim() != "READY" {
        let mut err = String::new();
        if let Some(mut stderr) = responder.stderr.take() {
            let _ = stderr.read_to_string(&mut err);
        }
        let _ = responder.kill();
        let _ = responder.wait();
        let _ = daemon.kill();
        let _ = daemon.wait();
        panic!("private secret-service responder failed to start (ready={ready:?}): {err}");
    }
    (addr, responder, daemon)
}

impl ScratchEnv {
    pub(crate) fn new() -> Self {
        // Always root under `/tmp` with a short prefix regardless of nested outer `TMPDIR`, so
        // Linux 108-byte `SUN_LEN` for Codex app-server Unix sockets never overflows.
        let root = tempfile::Builder::new()
            .prefix("nxr-")
            .tempdir_in("/tmp")
            .unwrap();
        let p = root.path();
        let home = p.join("h");
        let nexus_home = p.join("n");
        let codex_home = home.join(".codex");
        let bin_dir = p.join("bin");
        let sysbin_dir = p.join("sb");
        let work_dir = p.join("w");
        let tmp_dir = p.join("t");
        let pid_log = p.join("fake-pids.log");
        let codex_pid_log = p.join("codex-appserver-pids.log");
        let worst_sock =
            home.join(".nexus/codex-sessions/s_0123456789abcdef0123456789abcdef/codex.sock");
        assert!(
            worst_sock.as_os_str().len() < 100,
            "scratch socket path too long for Linux SUN_LEN: {}",
            worst_sock.display()
        );
        for d in [
            &home,
            &nexus_home,
            &codex_home,
            &bin_dir,
            &sysbin_dir,
            &work_dir,
            &tmp_dir,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        // Build a minimal PATH with ZERO `tmux` binary present anywhere on PATH.
        for tool in [
            "sh", "bash", "env", "python3", "sleep", "cat", "echo", "mkdir", "rm", "touch", "date",
            "tr", "head", "tail", "grep", "kill",
        ] {
            for candidate in [format!("/usr/bin/{tool}"), format!("/bin/{tool}")] {
                let cp = Path::new(&candidate);
                if cp.exists() {
                    let _ = symlink(cp, sysbin_dir.join(tool));
                    break;
                }
            }
        }
        // Verify tmux is strictly absent from our test PATH.
        assert!(
            !sysbin_dir.join("tmux").exists() && !bin_dir.join("tmux").exists(),
            "tmux must not exist on scratch PATH"
        );
        // Name the real daemon-owned local operator deterministically; do not register a second
        // app identity over its reserved name.
        fs::write(nexus_home.join("operator.json"), r#"{"name":"operator"}"#).unwrap();
        // Short crash-loop window (1s) so reboot acceptance runs fast & deterministically.
        fs::write(
            nexus_home.join("nexus.toml"),
            "revive_on_startup = true\nrevive_crash_loop_window_ms = 1000\nrevive_base_backoff_ms = 200\nrevive_max_backoff_ms = 500\nrevive_attempt_timeout_ms = 15000\n",
        )
        .unwrap();
        // Pre-seed Codex rollout for deterministic thread resume.
        // Match the existing fake app-server's append_rollout_user_message native writer.
        let rollout_dir = codex_home.join("sessions");
        fs::create_dir_all(&rollout_dir).unwrap();
        fs::write(
            rollout_dir.join("rollout-codex-thread-e2e.jsonl"),
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"codex-thread-e2e\"}}\n",
        )
        .unwrap();

        #[cfg(target_os = "linux")]
        let (dbus_address, dbus_responder, dbus_daemon) = {
            let (addr, resp, daemon) = start_private_unlocked_keyring_dbus(&p.join("dbus"));
            (Some(addr), Some(resp), Some(daemon))
        };
        #[cfg(not(target_os = "linux"))]
        let (dbus_address, dbus_responder, dbus_daemon) = (None, None, None);

        let env = Self {
            root,
            home,
            nexus_home,
            codex_home,
            bin_dir,
            sysbin_dir,
            work_dir,
            tmp_dir,
            pid_log,
            codex_pid_log,
            dbus_address,
            dbus_responder,
            dbus_daemon,
            daemons: Vec::new(),
        };
        env.install_fake_harnesses();
        env
    }

    pub(crate) fn path_env(&self) -> String {
        format!("{}:{}", self.bin_dir.display(), self.sysbin_dir.display())
    }

    pub(crate) fn base_cmd(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.env_clear()
            .env("PATH", self.path_env())
            .env("HOME", &self.home)
            .env("NEXUS_HOME", &self.nexus_home)
            .env("CODEX_HOME", &self.codex_home)
            .env("XDG_CONFIG_HOME", self.root.path().join("xdg"))
            .env("TMPDIR", &self.tmp_dir)
            .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
            .env("NEXUS_NO_AUTOSTART", "1")
            .env("NEXUS_NO_SETUP", "1")
            .env("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1")
            .env("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1")
            .env("NEXUS_E2E_BIN", NEXUS_BIN)
            .env("NEXUS_NATIVE_PID_LOG", &self.pid_log)
            .env("NEXUS_NODE_BIN", self.bin_dir.join("native-opencode"))
            .env("NEXUS_OPENCODE_BIN", self.bin_dir.join("native-opencode"))
            .current_dir(&self.work_dir);
        if let Some(addr) = &self.dbus_address {
            cmd.env("DBUS_SESSION_BUS_ADDRESS", addr);
        }
        cmd
    }

    pub(crate) fn cli(&self, args: &[&str]) -> Output {
        self.base_cmd(NEXUS_BIN)
            .env("NEXUS_PROJECT", "default")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run nexus cli")
    }

    pub(crate) fn cli_as_operator(&self, args: &[&str]) -> Output {
        // env_clear + private PID namespace leaves the verified local operator provenance intact.
        self.cli(args)
    }

    pub(crate) fn cli_ok(&self, args: &[&str]) -> String {
        let out = self.cli(args);
        assert!(
            out.status.success(),
            "nexus {args:?} failed ({:?}):\nstdout: {}\nstderr: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    pub(crate) fn start_daemon(&mut self, log_name: &str) {
        let log_path = self.root.path().join(log_name);
        let log_file = fs::File::create(&log_path).unwrap();
        let err_file = log_file.try_clone().unwrap();
        let mut cmd = self.base_cmd(NEXUS_BIN);
        cmd.args(["daemon", "run"])
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(err_file));
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let child = cmd.spawn().expect("spawn scratch nexus daemon");
        self.daemons.push(child);

        let deadline = Instant::now() + Duration::from_secs(15);
        let mut last_status = String::new();
        while Instant::now() < deadline {
            let out = self.cli(&["daemon", "status"]);
            let text = String::from_utf8_lossy(&out.stdout).into_owned();
            last_status = format!(
                "code={:?} out={} err={}",
                out.status.code(),
                text,
                String::from_utf8_lossy(&out.stderr)
            );
            if out.status.success()
                && text.contains("daemon: running")
                && text.contains("startup_revive:")
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let logs = fs::read_to_string(&log_path).unwrap_or_default();
        panic!("scratch daemon ({log_name}) never became ready:\nlast_status: {last_status}\nlogs:\n{logs}");
    }

    pub(crate) fn stop_latest_daemon(&mut self) {
        if let Some(mut child) = self.daemons.pop() {
            let pid = child.id() as libc::pid_t;
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut exited = false;
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    exited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            if !exited {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                }
                let _ = child.kill();
                let _ = child.wait();
            } else {
                // Reap any stray member still in the daemon's own process group.
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                }
            }
        }
    }

    pub(crate) fn operator_ipc(
        &self,
        rt: &tokio::runtime::Runtime,
        call: nexus_contracts::DaemonIpcCall,
    ) -> nexus_contracts::DaemonIpcResponse {
        use nexus_contracts::{
            DaemonIpcCaller, DaemonIpcRequest, Kind, Tier, DAEMON_IPC_PROTOCOL_VERSION,
        };
        let request_id = format!(
            "fixture-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let label = match &call {
            nexus_contracts::DaemonIpcCall::Query { method, .. } => method.clone(),
            nexus_contracts::DaemonIpcCall::Command { kind, .. }
            | nexus_contracts::DaemonIpcCall::Enqueue { kind, .. } => kind.clone(),
        };
        rt.block_on(nexus::daemon::daemon_ipc::call_daemon_ipc(
            &self.nexus_home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id,
                caller: Some(DaemonIpcCaller {
                    name: Some("Local Operator".into()),
                    project: "default".into(),
                    session_id: Some("local-operator".into()),
                    runtime_id: Some("local-operator".into()),
                    agent_id: None,
                    client_key: None,
                    kind: Kind::Human,
                    tier: Tier::Admin,
                    locality: Default::default(),
                    access: None,
                    principal_id: None,
                    device_authority: None,
                }),
                call,
            },
            Duration::from_secs(25),
        ))
        .unwrap_or_else(|error| panic!("real isolated daemon IPC method={label}: {error}"))
    }

    pub(crate) fn recorded_pids(path: &Path) -> Vec<libc::pid_t> {
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse::<libc::pid_t>().ok())
            .filter(|pid| *pid > 1)
            .collect()
    }

    pub(crate) fn pid_is_alive(pid: libc::pid_t) -> bool {
        let rc = unsafe { libc::kill(pid, 0) };
        if rc == 0 {
            // Check Linux /proc/<pid>/stat to exclude zombies (`Z`).
            if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
                if let Some(after) = stat.rsplit(')').next() {
                    if after.trim_start().starts_with('Z') {
                        return false;
                    }
                }
            }
            return true;
        }
        false
    }

    pub(crate) fn kill_recorded_fake_children(&self) {
        let mut pids = Self::recorded_pids(&self.codex_pid_log);
        pids.extend(Self::recorded_pids(&self.pid_log));
        for path in [
            self.nexus_home.join("native-launches.jsonl"),
            self.home.join("native-launches.jsonl"),
        ] {
            for line in fs::read_to_string(path).unwrap_or_default().lines() {
                if let Ok(row) = serde_json::from_str::<serde_json::Value>(line) {
                    if let Some(pid) = row["pid"]
                        .as_i64()
                        .and_then(|pid| i32::try_from(pid).ok())
                        .filter(|pid| *pid > 1)
                    {
                        pids.push(pid);
                    }
                }
            }
        }
        pids.sort_unstable();
        pids.dedup();
        for &pid in &pids {
            unsafe {
                libc::kill(-pid, libc::SIGTERM);
                libc::kill(pid, libc::SIGTERM);
            }
        }
        let deadline = Instant::now() + Duration::from_millis(400);
        while Instant::now() < deadline && pids.iter().any(|&p| Self::pid_is_alive(p)) {
            std::thread::sleep(Duration::from_millis(25));
        }
        for &pid in &pids {
            if Self::pid_is_alive(pid) {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    fn install_fake_harnesses(&self) {
        fs::write(
            self.bin_dir.join("controls.py"),
            include_str!("t636_native/controls.py"),
        )
        .unwrap();
        // 1. Fake `agy` (raw PTY TUI, no tmux at all, writes Antigravity hooks + replies via bus).
        let agy_script = include_str!("t636_native/agy.py");
        let agy_path = self.bin_dir.join("agy");
        fs::write(&agy_path, agy_script).unwrap();
        fs::set_permissions(&agy_path, fs::Permissions::from_mode(0o755)).unwrap();

        // 2. Fake `claude` (raw PTY TUI, writes Claude hooks + replies via bus).
        let claude_script = include_str!("t636_native/claude.py");
        let claude_path = self.bin_dir.join("claude");
        fs::write(&claude_path, claude_script).unwrap();
        fs::set_permissions(&claude_path, fs::Permissions::from_mode(0o755)).unwrap();

        let opencode_path = self.bin_dir.join("native-opencode");
        fs::write(&opencode_path, include_str!("t636_native/opencode.py")).unwrap();
        fs::set_permissions(&opencode_path, fs::Permissions::from_mode(0o755)).unwrap();

        // 3. Fake `codex`: real `nexus_fake_codex_app_server` for app-server + viewer that watches
        //    for `PING_CODEX` in request log and sends `PONG_FROM_CODEX` back on the bus!
        let codex_req_log = self.root.path().join("codex-requests.jsonl");
        let codex_saved = self.root.path().join("codex-saved.json");
        // The untouched native thread is idle. Both read and resume must report this:
        // an empty resume object supplies no idle proof for graceful viewer retirement.
        fs::write(
            &codex_saved,
            serde_json::json!({"thread": {
                "id": "codex-thread-e2e", "ephemeral": false, "turns": [],
                "status": {"type": "idle"},
                "path": self.codex_home.join("sessions/rollout-codex-thread-e2e.jsonl")
            }})
            .to_string(),
        )
        .unwrap();
        let script = serde_json::json!([
            {"method":"item/agentMessage/delta","params":{"threadId":"THREAD_ID","turnId":"t1","itemId":"a1","delta":"codex-ok"}},
            {"method":"turn/completed","params":{"threadId":"THREAD_ID","turnId":"t1"}}
        ]);
        let codex_wrapper = format!(
            r#"#!/bin/sh
if [ "$1" = "app-server" ]; then
  echo "$$" >> '{codex_pid_log}'
  export FAKE_CODEX_REQUEST_LOG='{req_log}'
  export FAKE_CODEX_SAVED_READ='{saved}'
  export FAKE_CODEX_RESUME_RESPONSE_FILE='{saved}'
  export FAKE_CODEX_SCRIPT='{script}'
  export FAKE_CODEX_NATIVE_CONTROL_DIR='{control_dir}'
  export FAKE_CODEX_NATIVE_JOURNAL='{journal}'
  export FAKE_CODEX_NATIVE_INPUT_RECEIPT=1
  exec '{fake_bin}' "$@"
fi
echo "$$" >> '{pid_log}'
exec python3 -c '
import os, subprocess, time
req_log = "{req_log}"
nexus_bin = os.environ.get("NEXUS_E2E_BIN", "{nexus_bin}")
replied = False
while True:
    if not replied and os.path.exists(req_log):
        try:
            data = open(req_log, "r", encoding="utf-8").read()
            if "PING_CODEX" in data:
                subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_CODEX"], check=False)
                replied = True
        except Exception:
            pass
    time.sleep(0.1)
'
"#,
            journal = self.nexus_home.join("native-inputs.jsonl").display(),
            control_dir = self.nexus_home.join("fixture-controls/codex").display(),
            codex_pid_log = self.codex_pid_log.display(),
            pid_log = self.pid_log.display(),
            req_log = codex_req_log.display(),
            saved = codex_saved.display(),
            script = script,
            fake_bin = FAKE_CODEX_BIN,
            nexus_bin = NEXUS_BIN,
        );
        let codex_path = self.bin_dir.join("codex");
        fs::write(&codex_path, codex_wrapper).unwrap();
        fs::set_permissions(&codex_path, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

impl Drop for ScratchEnv {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let mut pids = Self::recorded_pids(&self.pid_log);
            pids.extend(Self::recorded_pids(&self.codex_pid_log));
            for daemon in &self.daemons {
                eprintln!("private fixture daemon-owned pid={}", daemon.id());
                pids.push(daemon.id() as libc::pid_t);
            }
            pids.push(1); // Docker --init must reap intentionally detached native owners.
            for pid in pids {
                let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
                let facts: Vec<_> = status
                    .lines()
                    .filter(|line| {
                        line.starts_with("Name:")
                            || line.starts_with("State:")
                            || line.starts_with("PPid:")
                    })
                    .collect();
                eprintln!("private fixture process pid={pid} {}", facts.join("; "));
            }
            for entry in fs::read_dir(self.root.path()).unwrap().flatten() {
                if entry.path().extension().is_some_and(|ext| ext == "log") {
                    let data = fs::read_to_string(entry.path()).unwrap_or_default();
                    let mut tail: Vec<_> = data.lines().rev().take(100).collect();
                    tail.reverse();
                    eprintln!(
                        "private fixture {}:\n{}",
                        entry.path().display(),
                        tail.join("\n")
                    );
                }
            }
            for name in [
                "native-launches.jsonl",
                "native-inputs.jsonl",
                "native-exits.jsonl",
            ] {
                let raw = fs::read_to_string(self.nexus_home.join(name)).unwrap_or_default();
                let sanitized = if name == "native-launches.jsonl" {
                    raw.lines()
                        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                        .map(|mut row| {
                            if let Some(object) = row.as_object_mut() {
                                object.remove("argv");
                            }
                            row.to_string()
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    raw
                };
                eprintln!("private fixture {name}: {sanitized}");
            }
        }
        while !self.daemons.is_empty() {
            self.stop_latest_daemon();
        }
        self.kill_recorded_fake_children();
        for child in [&mut self.dbus_responder, &mut self.dbus_daemon] {
            if let Some(mut c) = child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}
