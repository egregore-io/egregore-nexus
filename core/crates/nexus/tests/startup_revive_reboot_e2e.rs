//! End-to-end scratch-daemon kill/restart acceptance test for T-114 startup revive.
//!
//! Spawns two real `nexus daemon run` processes against an isolated short scratch directory
//! (NO live `~/.nexus` touched, NO `tmux` on `PATH`, NO terminal opened) with hermetic fake
//! harnesses:
//!   1. `agy-e2e`     — headed PTY inside detached `nexus mux-host` (live-adopted across reboot)
//!   2. `claude-e2e`  — headed PTY inside detached `nexus mux-host` (live-adopted across reboot)
//!   3. `codex-e2e`   — structured `codex-appserver` + `nexus mux-host` viewer (respawned across reboot)
//!   4. `stopped-e2e` — intentionally stopped via `nexus admin remove --kill` before reboot
//!
//! After killing scratch daemon #1 and starting scratch daemon #2 with no terminal opened:
//! - Proves `agy-e2e` and `claude-e2e` survive daemon shutdown with their exact same PIDs and are
//!   adopted live (`adopted=2`), while `codex-e2e` is reaped on shutdown and respawned (`respawned=1`),
//! - Proves all 3 agents can **receive AND send** bus messages after daemon #2 starts,
//! - Proves `stopped-e2e` stays stopped and is never revived.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");
const FAKE_CODEX_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");

struct ScratchEnv {
    root: tempfile::TempDir,
    home: PathBuf,
    nexus_home: PathBuf,
    codex_home: PathBuf,
    bin_dir: PathBuf,
    sysbin_dir: PathBuf,
    work_dir: PathBuf,
    tmp_dir: PathBuf,
    pid_log: PathBuf,
    codex_pid_log: PathBuf,
    dbus_address: Option<String>,
    dbus_responder: Option<Child>,
    dbus_daemon: Option<Child>,
    daemons: Vec<Child>,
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
    fn new() -> Self {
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
        // Short crash-loop window (1s) so reboot acceptance runs fast & deterministically.
        fs::write(
            nexus_home.join("nexus.toml"),
            "revive_on_startup = true\nrevive_crash_loop_window_ms = 1000\nrevive_base_backoff_ms = 200\nrevive_max_backoff_ms = 500\nrevive_attempt_timeout_ms = 15000\n",
        )
        .unwrap();
        // Pre-seed Codex rollout for deterministic thread resume.
        let rollout_dir = codex_home.join("sessions/2026/11");
        fs::create_dir_all(&rollout_dir).unwrap();
        fs::write(
            rollout_dir.join("rollout-codex-e2e.jsonl"),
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

    fn path_env(&self) -> String {
        format!("{}:{}", self.bin_dir.display(), self.sysbin_dir.display())
    }

    fn base_cmd(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        cmd.env_clear()
            .env("PATH", self.path_env())
            .env("HOME", &self.home)
            .env("NEXUS_HOME", &self.nexus_home)
            .env("CODEX_HOME", &self.codex_home)
            .env("XDG_CONFIG_HOME", self.root.path().join("xdg"))
            .env("TMPDIR", &self.tmp_dir)
            .env("NEXUS_NO_AUTOSTART", "1")
            .env("NEXUS_NO_SETUP", "1")
            .env("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1")
            .env("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1")
            .env("NEXUS_E2E_BIN", NEXUS_BIN)
            .current_dir(&self.work_dir);
        if let Some(addr) = &self.dbus_address {
            cmd.env("DBUS_SESSION_BUS_ADDRESS", addr);
        }
        cmd
    }

    fn cli(&self, args: &[&str]) -> Output {
        self.base_cmd(NEXUS_BIN)
            .env("NEXUS_PROJECT", "default")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run nexus cli")
    }

    fn cli_as_operator(&self, args: &[&str]) -> Output {
        self.base_cmd(NEXUS_BIN)
            .env("NEXUS_NAME", "operator")
            .env("NEXUS_CLIENT_KEY", "ck_operator_e2e")
            .env("NEXUS_KIND", "app")
            .env("NEXUS_PROJECT", "default")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run nexus cli as operator")
    }

    fn cli_ok(&self, args: &[&str]) -> String {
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

    fn start_daemon(&mut self, log_name: &str) {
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

    fn stop_latest_daemon(&mut self) {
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

    fn recorded_pids(path: &Path) -> Vec<libc::pid_t> {
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse::<libc::pid_t>().ok())
            .filter(|pid| *pid > 1)
            .collect()
    }

    fn pid_is_alive(pid: libc::pid_t) -> bool {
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

    fn kill_recorded_fake_children(&self) {
        let mut pids = Self::recorded_pids(&self.codex_pid_log);
        pids.extend(Self::recorded_pids(&self.pid_log));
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
        let pid_log = self.pid_log.display();
        // 1. Fake `agy` (raw PTY TUI, no tmux at all, writes Antigravity hooks + replies via bus).
        let agy_script = format!(
            r#"#!/usr/bin/env python3
import json, os, select, subprocess, sys, termios, tty
with open("{pid_log}", "a", encoding="utf-8") as _pf:
    _pf.write(f"{{os.getpid()}}\n")

sid = os.environ.get("NEXUS_SESSION_ID", "")
nhome = os.environ.get("NEXUS_HOME", "")
nexus_bin = os.environ.get("NEXUS_E2E_BIN", "{NEXUS_BIN}")
cwd = os.getcwd()
conv_id = None
args = sys.argv[1:]
for i, a in enumerate(args):
    if a == "--resume" and i + 1 < len(args):
        conv_id = args[i + 1]
    elif a.startswith("--resume="):
        conv_id = a.split("=", 1)[1]
if not conv_id:
    conv_id = f"agy-native-{{sid}}"

hook_path = os.path.join(nhome, "antigravity-sessions", sid, "bridge", "hooks.jsonl")
os.makedirs(os.path.dirname(hook_path), exist_ok=True)
def emit(ev, payload):
    with open(hook_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({{"event": ev, "payload": payload}}) + "\n")
        f.flush()

emit("SessionStart", {{"hookEventName": "SessionStart", "conversationId": conv_id, "cwd": cwd, "modelName": "fake-agy"}})
emit("Stop", {{"hookEventName": "Stop", "conversationId": conv_id, "cwd": cwd, "fullyIdle": True, "modelName": "fake-agy"}})

RULE = "────────────────────────────────────────────────────────────"
def draw(draft=""):
    col = min(3 + len(draft), 80)
    sys.stdout.write("\x1b[2J\x1b[H")
    sys.stdout.write(RULE + "\r\n")
    sys.stdout.write(f"> {{draft}}\r\n")
    sys.stdout.write(RULE + "\r\n  ? for shortcuts")
    sys.stdout.write(f"\x1b[2;{{col}}H")
    sys.stdout.flush()

fd = sys.stdin.fileno()
try:
    tty.setraw(fd)
except Exception:
    pass

draw("")
buf = ""
raw = ""
in_paste = False
paste_count = 0
while True:
    r, _, _ = select.select([fd], [], [], 0.2)
    if not r:
        continue
    chunk = os.read(fd, 4096)
    if not chunk:
        break
    raw += chunk.decode("utf-8", errors="ignore")
    while raw:
        if raw.startswith("\x1b[200~"):
            in_paste = True
            raw = raw[6:]
        elif raw.startswith("\x1b[201~"):
            in_paste = False
            raw = raw[6:]
            paste_count += 1
            line_count = max(1, buf.count("\n") + 1)
            draw(f"[Pasted text #{{paste_count}} +{{line_count}} lines]")
        elif raw.startswith("\x1b") and len(raw) < 6:
            break
        else:
            ch = raw[0]
            raw = raw[1:]
            if in_paste:
                buf += ch
            elif ch == "\r":
                submitted = buf.strip()
                buf = ""
                draw("")
                if submitted:
                    emit("PreInvocation", {{"hookEventName": "PreInvocation", "conversationId": conv_id, "invocationNum": 0, "cwd": cwd, "lastUserInput": submitted, "modelName": "fake-agy"}})
                    emit("Stop", {{"hookEventName": "Stop", "conversationId": conv_id, "cwd": cwd, "fullyIdle": True, "lastUserInput": submitted, "modelName": "fake-agy"}})
                    if "PING_AGY" in submitted:
                        subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_AGY"], check=False)
            elif ch in ("\x01", "\x0b", "\x15", "\x7f"):
                buf = ""
                draw("")
            elif ord(ch) >= 32:
                buf += ch
                draw(buf[-40:])
"#
        );
        let agy_path = self.bin_dir.join("agy");
        fs::write(&agy_path, agy_script).unwrap();
        fs::set_permissions(&agy_path, fs::Permissions::from_mode(0o755)).unwrap();

        // 2. Fake `claude` (raw PTY TUI, writes Claude hooks + replies via bus).
        let claude_script = format!(
            r#"#!/usr/bin/env python3
import json, os, select, subprocess, sys, termios, tty
with open("{pid_log}", "a", encoding="utf-8") as _pf:
    _pf.write(f"{{os.getpid()}}\n")

sid = os.environ.get("NEXUS_SESSION_ID", "")
nhome = os.environ.get("NEXUS_HOME", "")
nexus_bin = os.environ.get("NEXUS_E2E_BIN", "{NEXUS_BIN}")
cwd = os.getcwd()
csid = None
args = sys.argv[1:]
for i, a in enumerate(args):
    if a == "--resume" and i + 1 < len(args):
        csid = args[i + 1]
    elif a.startswith("--resume="):
        csid = a.split("=", 1)[1]
if not csid:
    csid = f"claude-native-{{sid}}"

hook_path = os.path.join(nhome, "claude-sessions", sid, "bridge", "hooks.jsonl")
os.makedirs(os.path.dirname(hook_path), exist_ok=True)
transcript_path = os.path.join(nhome, "claude-sessions", sid, "bridge", "transcript.jsonl")
if not os.path.exists(transcript_path):
    open(transcript_path, "a", encoding="utf-8").close()

def emit(ev, payload):
    with open(hook_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({{"event": ev, "payload": payload}}) + "\n")
        f.flush()

session_source = "resume" if any(a == "--resume" or a.startswith("--resume=") for a in args) else "startup"
emit("SessionStart", {{"hook_event_name": "SessionStart", "session_id": csid, "source": session_source, "transcript_path": transcript_path, "cwd": cwd, "model": "claude-sonnet-4-6"}})

RULE = "────────────────────────────────────────────────────────────"
def draw(draft=""):
    col = min(3 + len(draft), 80)
    sys.stdout.write("\x1b[2J\x1b[H")
    sys.stdout.write(RULE + "\r\n")
    sys.stdout.write(f"❯ {{draft}}\r\n")
    sys.stdout.write(RULE + "\r\n  ? for shortcuts")
    sys.stdout.write(f"\x1b[2;{{col}}H")
    sys.stdout.flush()

fd = sys.stdin.fileno()
try:
    tty.setraw(fd)
except Exception:
    pass

draw("")
buf = ""
raw = ""
in_paste = False
paste_count = 0
while True:
    r, _, _ = select.select([fd], [], [], 0.2)
    if not r:
        continue
    chunk = os.read(fd, 4096)
    if not chunk:
        break
    raw += chunk.decode("utf-8", errors="ignore")
    while raw:
        if raw.startswith("\x1b[200~"):
            in_paste = True
            raw = raw[6:]
        elif raw.startswith("\x1b[201~"):
            in_paste = False
            raw = raw[6:]
            paste_count += 1
            line_count = max(1, buf.count("\n") + 1)
            draw(f"[Pasted text #{{paste_count}} +{{line_count}} lines]")
        elif raw.startswith("\x1b") and len(raw) < 6:
            break
        else:
            ch = raw[0]
            raw = raw[1:]
            if in_paste:
                buf += ch
            elif ch == "\r":
                submitted = buf.strip()
                buf = ""
                draw("")
                if submitted:
                    emit("UserPromptSubmit", {{"hook_event_name": "UserPromptSubmit", "session_id": csid, "prompt": submitted}})
                    emit("Stop", {{"hook_event_name": "Stop", "session_id": csid}})
                    if "PING_CLAUDE" in submitted:
                        subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_CLAUDE"], check=False)
            elif ch in ("\x01", "\x0b", "\x15", "\x7f"):
                buf = ""
                draw("")
            elif ord(ch) >= 32:
                buf += ch
                draw(buf[-40:])
"#
        );
        let claude_path = self.bin_dir.join("claude");
        fs::write(&claude_path, claude_script).unwrap();
        fs::set_permissions(&claude_path, fs::Permissions::from_mode(0o755)).unwrap();

        // 3. Fake `codex`: real `nexus_fake_codex_app_server` for app-server + viewer that watches
        //    for `PING_CODEX` in request log and sends `PONG_FROM_CODEX` back on the bus!
        let codex_req_log = self.root.path().join("codex-requests.jsonl");
        let codex_saved = self.root.path().join("codex-saved.json");
        fs::write(&codex_saved, "saved").unwrap();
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
  export FAKE_CODEX_SCRIPT='{script}'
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

fn wait_until<F>(timeout: Duration, desc: &str, mut pred: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    panic!("timed out after {timeout:?} waiting for: {desc}");
}

#[test]
fn scratch_daemon_reboot_revives_agy_claude_codex_and_keeps_stopped_agent_stopped() {
    let mut env = ScratchEnv::new();

    // --- Boot Scratch Daemon #1 ---
    env.start_daemon("daemon1.log");

    // Register operator identity so agents can DM replies back to `operator` on the bus.
    let reg = env.cli_as_operator(&[
        "register",
        "--name",
        "operator",
        "--kind",
        "app",
        "--project",
        "default",
    ]);
    assert!(
        reg.status.success(),
        "register operator failed: {}",
        String::from_utf8_lossy(&reg.stderr)
    );

    // 1. Launch `agy-e2e` (headed PTY inside detached `nexus mux-host`, no tmux at all).
    let agy_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "agy-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]);
    let agy_sid = serde_json::from_str::<serde_json::Value>(&agy_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let agy_manifest_d1 = nexus_mux::read_manifest(&env.nexus_home, &agy_sid)
        .unwrap()
        .expect("agy-e2e mux manifest must exist on daemon #1");
    let agy_pid_d1 = agy_manifest_d1
        .child_pid
        .expect("agy-e2e child_pid must be recorded in mux manifest")
        as libc::pid_t;
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must be alive on daemon #1"
    );

    // 2. Launch `claude-e2e` (headed PTY inside detached `nexus mux-host`).
    let claude_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "claude-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "claude",
    ]);
    let claude_sid = serde_json::from_str::<serde_json::Value>(&claude_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let claude_manifest_d1 = nexus_mux::read_manifest(&env.nexus_home, &claude_sid)
        .unwrap()
        .expect("claude-e2e mux manifest must exist on daemon #1");
    let claude_pid_d1 = claude_manifest_d1
        .child_pid
        .expect("claude-e2e child_pid must be recorded in mux manifest")
        as libc::pid_t;
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must be alive on daemon #1"
    );

    // 3. Launch `codex-e2e` (`codex-appserver` + raw PTY viewer, no tmux at all).
    let codex_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "codex-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let codex_sid = serde_json::from_str::<serde_json::Value>(&codex_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // 4. Launch 4th agent (`stopped-e2e`), then intentionally stop it via `nexus admin remove --kill`.
    let stopped_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "stopped-e2e",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]);
    let stopped_sid = serde_json::from_str::<serde_json::Value>(&stopped_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait briefly so native SessionStart hooks persist native resume keys for agy & claude.
    let db_path = env.nexus_home.join("nexus.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    wait_until(
        Duration::from_secs(10),
        "agy & claude native resume keys persisted",
        || {
            rt.block_on(async {
                let db = libsql::Builder::new_local(&db_path).build().await.ok()?;
                let conn = db.connect().ok()?;
                let mut r1 = conn
                    .query(
                        "SELECT native_resume_key FROM identity_sessions WHERE runtime_id = ?1",
                        libsql::params![agy_sid.as_str()],
                    )
                    .await
                    .ok()?;
                let k1 = r1
                    .next()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.get::<String>(0).ok());
                let mut r2 = conn
                    .query(
                        "SELECT native_resume_key FROM identity_sessions WHERE runtime_id = ?1",
                        libsql::params![claude_sid.as_str()],
                    )
                    .await
                    .ok()?;
                let k2 = r2
                    .next()
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| r.get::<String>(0).ok());
                Some(k1.is_some_and(|s| !s.is_empty()) && k2.is_some_and(|s| !s.is_empty()))
            })
            .unwrap_or(false)
        },
    );

    // Intentionally stop the 4th agent on daemon #1.
    env.cli_ok(&["admin", "remove", "stopped-e2e", "--kill"]);

    // --- Kill Scratch Daemon #1 ---
    let daemon1_codex_pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
    assert!(
        !daemon1_codex_pids.is_empty(),
        "expected fake Codex app-server PID recorded on daemon #1"
    );
    env.stop_latest_daemon();
    // Graceful daemon #1 shutdown must reap its own Codex app-server child process group,
    // while `agy-e2e` and `claude-e2e` survive inside detached `nexus mux-host` with identical PIDs.
    wait_until(
        Duration::from_secs(3),
        "daemon #1 graceful shutdown reaps fake Codex app-server",
        || {
            daemon1_codex_pids
                .iter()
                .all(|&pid| !ScratchEnv::pid_is_alive(pid))
        },
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must survive daemon #1 shutdown inside detached mux-host"
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_manifest_d1.pid as libc::pid_t),
        "agy-e2e mux-host PID {} must survive daemon #1 shutdown",
        agy_manifest_d1.pid
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must survive daemon #1 shutdown inside detached mux-host"
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_manifest_d1.pid as libc::pid_t),
        "claude-e2e mux-host PID {} must survive daemon #1 shutdown",
        claude_manifest_d1.pid
    );

    // --- Start Scratch Daemon #2 (NO terminal opened!) ---
    env.start_daemon("daemon2.log");

    // Wait for automatic startup revive to finish adopting agy/claude and respawning codex.
    let mut cli_status_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
        cli_status_text = String::from_utf8_lossy(&out.stdout).into_owned();
        if cli_status_text.contains("adopted=2")
            && cli_status_text.contains("respawned=1")
            && cli_status_text.contains("pending=0")
            && cli_status_text.contains("in_progress=0")
            && cli_status_text.contains("failed=0")
            && cli_status_text.contains("notice_pending=0")
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    if !(cli_status_text.contains("adopted=2")
        && cli_status_text.contains("respawned=1")
        && cli_status_text.contains("pending=0")
        && cli_status_text.contains("in_progress=0")
        && cli_status_text.contains("failed=0")
        && cli_status_text.contains("notice_pending=0"))
    {
        let d2 = fs::read_to_string(env.root.path().join("daemon2.log")).unwrap_or_default();
        panic!(
            "timed out waiting for 2 adopted + 1 respawned agents on daemon #2:\nstatus:\n{cli_status_text}\ndaemon2.log:\n{d2}"
        );
    }
    let (sr, restart_obligations): (serde_json::Value, i64) = rt.block_on(async {
        let db = libsql::Builder::new_local(&db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT value FROM daemon_state WHERE key = 'startup_revive_state'",
                (),
            )
            .await
            .unwrap();
        let raw: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
        let mut ob_rows = conn
            .query(
                "SELECT COUNT(*) FROM delivery_obligations WHERE dedupe_key LIKE 'daemon-restart:%' OR dedupe_key LIKE 'revive-readiness:%' OR payload_json LIKE '%Nexus daemon restarted%'",
                (),
            )
            .await
            .unwrap();
        let ob_cnt: i64 = ob_rows.next().await.unwrap().unwrap().get(0).unwrap();
        (serde_json::from_str(&raw).unwrap(), ob_cnt)
    });
    assert_eq!(
        restart_obligations, 0,
        "silent boot must record zero restart notice delivery obligations"
    );
    assert!(
        cli_status_text.contains("startup_revive:")
            && cli_status_text.contains("adopted=2")
            && cli_status_text.contains("respawned=1")
            && cli_status_text.contains("pending=0")
            && cli_status_text.contains("in_progress=0")
            && cli_status_text.contains("failed=0")
            && cli_status_text.contains("notice_pending=0"),
        "nexus daemon status must surface startup_revive:\n{cli_status_text}"
    );
    assert!(
        ScratchEnv::pid_is_alive(agy_pid_d1),
        "agy-e2e child PID {agy_pid_d1} must still be alive after daemon #2 adopts it"
    );
    assert!(
        ScratchEnv::pid_is_alive(claude_pid_d1),
        "claude-e2e child PID {claude_pid_d1} must still be alive after daemon #2 adopts it"
    );
    let agy_manifest_d2 = nexus_mux::read_manifest(&env.nexus_home, &agy_sid)
        .unwrap()
        .expect("agy-e2e mux manifest must still exist on daemon #2");
    assert_eq!(agy_manifest_d2.pid, agy_manifest_d1.pid);
    assert_eq!(agy_manifest_d2.child_pid, agy_manifest_d1.child_pid);
    let claude_manifest_d2 = nexus_mux::read_manifest(&env.nexus_home, &claude_sid)
        .unwrap()
        .expect("claude-e2e mux manifest must still exist on daemon #2");
    assert_eq!(claude_manifest_d2.pid, claude_manifest_d1.pid);
    assert_eq!(claude_manifest_d2.child_pid, claude_manifest_d1.child_pid);
    let cands = sr["candidates"].as_array().unwrap();
    assert_eq!(
        cands.len(),
        3,
        "expected exactly 3 surviving candidates: {sr}"
    );
    assert!(
        cands
            .iter()
            .all(|c| c["runtime_id"].as_str() != Some(stopped_sid.as_str())),
        "intentionally stopped agent must NOT be revived: {sr}"
    );
    for adopted_sid in [&agy_sid, &claude_sid] {
        let c = cands
            .iter()
            .find(|c| c["runtime_id"].as_str() == Some(adopted_sid.as_str()))
            .unwrap_or_else(|| panic!("missing adopted candidate {adopted_sid} in {sr}"));
        assert_eq!(c["state"].as_str(), Some("adopted"));
        assert_eq!(c["notice_status"].as_str(), Some("none"));
    }
    let codex_cand = cands
        .iter()
        .find(|c| c["runtime_id"].as_str() == Some(codex_sid.as_str()))
        .unwrap_or_else(|| panic!("missing respawned candidate {codex_sid} in {sr}"));
    assert_eq!(codex_cand["state"].as_str(), Some("respawned"));
    assert_eq!(codex_cand["notice_status"].as_str(), Some("none"));

    // --- Prove all 3 revived agents RECEIVE and SEND messages on the bus ---
    let reg2 = env.cli_as_operator(&[
        "register",
        "--name",
        "operator",
        "--kind",
        "app",
        "--project",
        "default",
    ]);
    assert!(
        reg2.status.success(),
        "re-register operator on daemon #2 failed: {}",
        String::from_utf8_lossy(&reg2.stderr)
    );
    for (target, body) in [
        ("agy-e2e", "PING_AGY"),
        ("claude-e2e", "PING_CLAUDE"),
        ("codex-e2e", "PING_CODEX"),
    ] {
        let out = env.cli_as_operator(&["dm", target, "-m", body]);
        assert!(
            out.status.success(),
            "dm {target} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let mut received = String::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let out = env.cli_as_operator(&["listen", "--once", "--timeout-ms", "1500", "--json"]);
        if out.status.success() {
            received.push_str(&String::from_utf8_lossy(&out.stdout));
            received.push('\n');
        }
        if received.contains("PONG_FROM_AGY")
            && received.contains("PONG_FROM_CLAUDE")
            && received.contains("PONG_FROM_CODEX")
        {
            break;
        }
    }
    for expected_reply in ["PONG_FROM_AGY", "PONG_FROM_CLAUDE", "PONG_FROM_CODEX"] {
        assert!(
            received.contains(expected_reply),
            "operator never received {expected_reply} on daemon #2 bus:\nreceived:\n{received}"
        );
    }

    // Confirm the 4th intentionally stopped agent stayed offline / not active on the bus.
    let members_out = env.cli_ok(&["members", "--json"]);
    let members: serde_json::Value = serde_json::from_str(&members_out).unwrap();
    let stopped_online = members.as_array().unwrap_or(&Vec::new()).iter().any(|m| {
        m.get("name").and_then(|v| v.as_str()) == Some("stopped-e2e")
            && matches!(
                m.get("presence").and_then(|v| v.as_str()),
                Some("online" | "busy")
            )
    });
    assert!(
        !stopped_online,
        "intentionally stopped agent must stay stopped after daemon reboot: {members}"
    );

    // Stop daemon #2 and run RAII child cleanup, then verify ZERO recorded fake processes survive.
    env.stop_latest_daemon();
    env.kill_recorded_fake_children();
    let codex_pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
    assert!(
        codex_pids.len() >= 2,
        "expected fake Codex app-server PIDs from both daemon boots, got {codex_pids:?}"
    );
    wait_until(
        Duration::from_secs(3),
        "all recorded fake Codex app-server child processes dead after cleanup",
        || codex_pids.iter().all(|&pid| !ScratchEnv::pid_is_alive(pid)),
    );
}

#[cfg(target_os = "linux")]
#[test]
fn owned_root_exit_is_reaped_and_auto_recovered() {
    let mut env = ScratchEnv::new();
    let config = env.nexus_home.join("nexus.toml");
    fs::write(&config, "heartbeat_ttl_ms = 2000\n").unwrap();
    env.start_daemon("exit.log");
    let (sid, pid) = launch_and_close_app_server(&env);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let conn = rt.block_on(async {
        libsql::Builder::new_local(env.nexus_home.join("nexus.db"))
            .build()
            .await
            .unwrap()
            .connect()
            .unwrap()
    });
    wait_until(
        Duration::from_secs(20),
        "owned child reaped and heartbeat_keeper auto-recovered runtime",
        || {
            let pids = ScratchEnv::recorded_pids(&env.codex_pid_log);
            !Path::new(&format!("/proc/{pid}")).exists()
                && pids.len() == 2
                && pids[1] != pid
                && ScratchEnv::pid_is_alive(pids[1])
                && rt.block_on(async {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM agent_runtimes WHERE runtime_id=?1 AND active=1 AND stopped_at IS NULL AND presence='online'",
                            libsql::params![sid.as_str()],
                        )
                        .await
                        .unwrap();
                    rows.next().await.unwrap().is_some()
                })
        },
    );
}

#[cfg(target_os = "linux")]
#[test]
fn shutdown_before_heartbeat_excludes_exited_root_from_revival() {
    let mut env = ScratchEnv::new();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "heartbeat_ttl_ms = 300000\nrevive_on_startup = true\n",
    )
    .unwrap();
    env.start_daemon("before.log");
    let (sid, _) = launch_and_close_app_server(&env);
    env.stop_latest_daemon();
    env.start_daemon("after.log");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let plan: serde_json::Value = rt.block_on(async {
        let db = libsql::Builder::new_local(env.nexus_home.join("nexus.db"))
            .build()
            .await
            .unwrap();
        let mut rows = db
            .connect()
            .unwrap()
            .query(
                "SELECT value FROM daemon_state WHERE key='startup_revive_state'",
                (),
            )
            .await
            .unwrap();
        serde_json::from_str(
            &rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
        )
        .unwrap()
    });
    assert!(
        plan["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["runtime_id"] != sid),
        "{plan}"
    );
    assert_eq!(ScratchEnv::recorded_pids(&env.codex_pid_log).len(), 1);
}

#[cfg(target_os = "linux")]
fn launch_and_close_app_server(env: &ScratchEnv) -> (String, libc::pid_t) {
    let launch = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "closed",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let sid = serde_json::from_str::<serde_json::Value>(&launch).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let pid = ScratchEnv::recorded_pids(&env.codex_pid_log)[0];
    assert_eq!(
        fs::read_link(format!("/proc/{pid}/exe")).unwrap(),
        fs::canonicalize(FAKE_CODEX_BIN).unwrap()
    );
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    wait_until(Duration::from_secs(3), "fixture process exited", || {
        !ScratchEnv::pid_is_alive(pid)
    });
    (sid, pid)
}

#[cfg(target_os = "linux")]
#[test]
fn failed_headed_registration_and_reattach_use_only_one_live_child() {
    let mut env = ScratchEnv::new();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "heartbeat_ttl_ms = 2000\n",
    )
    .unwrap();
    // The terminal client itself is interactive. Record which descriptor the real attach
    // command execs, and separately assert the child behind it is live.
    let client = env.bin_dir.join("nexus");
    fs::write(
        &client,
        "#!/bin/sh\n[ \"$1\" = terminal-client ] && echo \"$2\"\n",
    )
    .unwrap();
    fs::set_permissions(&client, fs::Permissions::from_mode(0o755)).unwrap();
    env.start_daemon("attach.log");
    let args = [
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "blue",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ];
    let launch: serde_json::Value = serde_json::from_str(&env.cli_ok(&args)).unwrap();
    let sid = launch["sessionId"].as_str().unwrap();
    wait_until(
        Duration::from_secs(3),
        "fixture reached its entry point",
        || !ScratchEnv::recorded_pids(&env.pid_log).is_empty(),
    );
    let original = ScratchEnv::recorded_pids(&env.pid_log)[0];
    let refusal = env.cli(&args);
    assert!(!refusal.status.success());
    assert!(String::from_utf8_lossy(&refusal.stderr).contains("name already bound"));
    let live_children = || {
        ScratchEnv::recorded_pids(&env.pid_log)
            .into_iter()
            .filter(|&p| ScratchEnv::pid_is_alive(p))
            .collect::<Vec<_>>()
    };
    // A leaked process may still be initializing when the refusal is returned.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        live_children(),
        vec![original],
        "failed registration leaked its new child"
    );
    assert_eq!(unsafe { libc::kill(original, libc::SIGTERM) }, 0);
    wait_until(Duration::from_secs(3), "original child reaped", || {
        !Path::new(&format!("/proc/{original}")).exists()
    });
    let first_attach = env.cli_ok(&["attach", "blue"]);
    assert_eq!(first_attach.trim(), sid);
    wait_until(Duration::from_secs(3), "one replacement child", || {
        live_children().len() == 1
    });
    let replacement = live_children();
    assert_ne!(replacement, vec![original]);
    assert_eq!(env.cli_ok(&["attach", "blue"]).trim(), sid);
    assert_eq!(live_children(), replacement);
}
