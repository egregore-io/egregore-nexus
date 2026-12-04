//! Hermetic fake-harness 5×2 `tmux`-absent `StartupReviveCoordinator` matrix completion (N3).
//!
//! Together with `startup_revive_reboot_e2e.rs` (which covers `claude`, `codex`, and `agy` headed
//! raw-PTY / structured app-server with `tmux` absent from `PATH`), this suite completes ALL 7
//! remaining concrete cells of the 5×2 startup-revive matrix using **hermetic fake harnesses**
//! (zero live vendor CLIs, zero `tmux` on `PATH`, short `/tmp` scratch roots safe under nested
//! `TMPDIR`, and RAII child/process-group cleanup asserting `ZERO_LEFTOVER_PROCESSES`):
//!
//!   4. `opencode` × headed structured `opencode-plugin` + raw-PTY viewer (including dead-`tmux`
//!      -> raw-PTY fallback) across two real `nexus daemon run` processes.
//!   5. `hermes` × headed structured `hermes` gateway + raw-PTY viewer across two real
//!      `nexus daemon run` processes.
//!   6. `claude` × headless ACP (`ClaudeAdapter` backed by hermetic `nexus_model_fixture_acp`).
//!   7. `codex` × headless ACP (`CodexAdapter` backed by hermetic `nexus_model_fixture_acp`).
//!   8. `agy` × headless ACP (`AntigravityAdapter` backed by hermetic `nexus_model_fixture_acp`).
//!   9. `opencode` × headless ACP (`OpenCodeAdapter` backed by hermetic `nexus_model_fixture_acp`).
//!  10. `hermes` × headless ACP (`HermesAdapter` backed by hermetic `nexus_model_fixture_acp`).
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::AppState;
use nexus_agent::adapter::{HarnessCommand, HermesAdapter, OpenCodeAdapter};
use nexus_agent::{Adapter, AdapterRegistry, LaunchCtx};
use nexus_common::Config;
use nexus_contracts::{AgentTurnExecutionPort, HarnessId, SessionId};
use nexus_store::repos::{
    AgentRuntimes, Agents, IdentitySessions, Inbox, NewAgent, NewAgentRuntime, NewIdentitySession,
    NewSession, Sessions,
};
use nexus_store::DaemonStore;

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");
const FAKE_ACP_BIN: &str = env!("CARGO_BIN_EXE_nexus_model_fixture_acp");

fn find_on_path(binary: &str, path_env: &str) -> Option<PathBuf> {
    std::env::split_paths(path_env)
        .map(|dir| dir.join(binary))
        .find(|candidate| candidate.exists())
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

fn kill_recorded_pids(paths: &[&Path]) {
    let mut pids = Vec::new();
    for p in paths {
        pids.extend(recorded_pids(p));
    }
    for &pid in &pids {
        unsafe {
            libc::kill(-pid, libc::SIGTERM);
            libc::kill(pid, libc::SIGTERM);
        }
    }
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline && pids.iter().any(|&p| pid_is_alive(p)) {
        std::thread::sleep(Duration::from_millis(25));
    }
    for &pid in &pids {
        if pid_is_alive(pid) {
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
                libc::kill(pid, libc::SIGKILL);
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
        std::thread::sleep(Duration::from_millis(120));
    }
    panic!("timed out after {timeout:?} waiting for: {desc}");
}

fn build_tmux_absent_sysbin(dir: &Path) {
    for tool in [
        "sh", "bash", "env", "python3", "sleep", "cat", "echo", "mkdir", "rm", "touch", "date",
        "tr", "head", "tail", "grep", "kill",
    ] {
        for candidate in [format!("/usr/bin/{tool}"), format!("/bin/{tool}")] {
            let cp = Path::new(&candidate);
            if cp.exists() {
                let _ = symlink(cp, dir.join(tool));
                break;
            }
        }
    }
    assert!(
        !dir.join("tmux").exists(),
        "tmux must never exist in stripped sysbin"
    );
}

struct HeadedMatrixEnv {
    root: tempfile::TempDir,
    home: PathBuf,
    nexus_home: PathBuf,
    hermes_src: PathBuf,
    bin_dir: PathBuf,
    sysbin_dir: PathBuf,
    work_dir: PathBuf,
    tmp_dir: PathBuf,
    pid_log: PathBuf,
    daemons: Vec<Child>,
}

impl HeadedMatrixEnv {
    fn new() -> Self {
        // Short `/tmp` root regardless of deeply nested outer `TMPDIR`, keeping Hermes Unix
        // bridge sockets well within Linux's 108-byte `SUN_LEN`.
        let root = tempfile::Builder::new()
            .prefix("nxm-")
            .tempdir_in("/tmp")
            .unwrap();
        let p = root.path();
        let home = p.join("h");
        let nexus_home = p.join("n");
        let hermes_src = p.join("hs");
        let bin_dir = p.join("bin");
        let sysbin_dir = p.join("sb");
        let work_dir = p.join("w");
        let tmp_dir = p.join("t");
        let pid_log = p.join("fake-pids.log");
        let worst_hermes_sock = tmp_dir
            .join("nexus-hermes-gateway-s_0123456789abcdef0123456789abcdef-hermes-mat/bridge.sock");
        assert!(
            worst_hermes_sock.as_os_str().len() < 104,
            "hermes bridge socket too long for Linux SUN_LEN: {}",
            worst_hermes_sock.display()
        );
        for d in [
            &home,
            &nexus_home,
            &hermes_src,
            &bin_dir,
            &sysbin_dir,
            &work_dir,
            &tmp_dir,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        build_tmux_absent_sysbin(&sysbin_dir);
        fs::write(
            nexus_home.join("nexus.toml"),
            "revive_on_startup = true\nrevive_crash_loop_window_ms = 1000\nrevive_base_backoff_ms = 200\nrevive_max_backoff_ms = 500\nrevive_attempt_timeout_ms = 15000\n",
        )
        .unwrap();
        let env = Self {
            root,
            home,
            nexus_home,
            hermes_src,
            bin_dir,
            sysbin_dir,
            work_dir,
            tmp_dir,
            pid_log,
            daemons: Vec::new(),
        };
        env.install_fake_opencode_and_hermes();
        assert!(
            find_on_path("tmux", &env.path_env()).is_none(),
            "tmux must be strictly absent from PATH"
        );
        env
    }

    fn path_env(&self) -> String {
        format!("{}:{}", self.bin_dir.display(), self.sysbin_dir.display())
    }

    fn base_cmd(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        let opencode_bin = self.bin_dir.join("opencode");
        cmd.env_clear()
            .env("PATH", self.path_env())
            .env("HOME", &self.home)
            .env("NEXUS_HOME", &self.nexus_home)
            .env("NEXUS_HERMES_SOURCE_HOME", &self.hermes_src)
            .env("NEXUS_OPENCODE_BIN", &opencode_bin)
            .env("NEXUS_NODE_BIN", &opencode_bin)
            .env("XDG_CONFIG_HOME", self.root.path().join("xdg"))
            .env("XDG_DATA_HOME", self.root.path().join("data"))
            .env("TMPDIR", &self.tmp_dir)
            .env("NEXUS_NO_AUTOSTART", "1")
            .env("NEXUS_NO_SETUP", "1")
            .env("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1")
            .env("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1")
            .env("NEXUS_E2E_BIN", NEXUS_BIN)
            .current_dir(&self.work_dir);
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
            .env("NEXUS_CLIENT_KEY", "ck_operator_matrix")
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
        let mut last = String::new();
        while Instant::now() < deadline {
            let out = self.cli(&["daemon", "status"]);
            let text = String::from_utf8_lossy(&out.stdout).into_owned();
            last = format!(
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
        panic!("scratch daemon ({log_name}) never became ready:\nlast: {last}\nlogs:\n{logs}");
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
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                }
            }
        }
    }

    fn install_fake_opencode_and_hermes(&self) {
        let pid_log = self.pid_log.display();
        // Hermetic fake `opencode` viewer/plugin speaking the real `OpenCodePluginBridge` HTTP
        // protocol (`/turn/next`, `/turn/:id/bind`, `/turn/:id/accepted`, `/turn/:id/complete`).
        let opencode_script = format!(
            r#"#!/usr/bin/env python3
import json, os, pathlib, sqlite3, subprocess, sys, time, urllib.request, urllib.error

with open("{pid_log}", "a", encoding="utf-8") as _pf:
    _pf.write(f"{{os.getpid()}}\n")

home = pathlib.Path(os.environ["HOME"])
args = sys.argv[2:]
resume = None
for i, arg in enumerate(args):
    if arg in ("-s", "--session") and i + 1 < len(args):
        resume = args[i + 1]
    elif arg.startswith("--session="):
        resume = arg.split("=", 1)[1]

isolated = (not resume) or os.environ.get("NEXUS_OPENCODE_RESUME_ISOLATED") == "1"
db_path = pathlib.Path(os.environ["NEXUS_OPENCODE_HOME"]) / "opencode.db" if isolated else home / "operator-opencode.db"
db_path.parent.mkdir(parents=True, exist_ok=True)
db = sqlite3.connect(db_path)
db.execute("CREATE TABLE IF NOT EXISTS session (id TEXT PRIMARY KEY)")
if resume:
    if not db.execute("SELECT id FROM session WHERE id = ?", (resume,)).fetchone():
        sys.stderr.write(f"missing opencode session {{resume}}\n")
        sys.exit(43)
    root = resume
else:
    root = "ses_matrix_opencode_root"
    db.execute("INSERT OR IGNORE INTO session VALUES (?)", (root,))
    db.commit()
db.close()

ready_path = pathlib.Path(os.environ["NEXUS_OPENCODE_READY_PATH"])
ready_path.parent.mkdir(parents=True, exist_ok=True)
ready_path.write_text(json.dumps({{
    "sessionId": root,
    "pid": os.getpid(),
    "readyOwner": os.environ["NEXUS_NATIVE_READY_OWNER"],
}}))

base_url = os.environ["NEXUS_OPENCODE_BRIDGE_URL"]
token = os.environ["NEXUS_OPENCODE_BRIDGE_TOKEN"]
nexus_bin = os.environ.get("NEXUS_E2E_BIN", "{NEXUS_BIN}")
headers = {{"Authorization": f"Bearer {{token}}", "Content-Type": "application/json"}}

def post(path, payload=None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else b""
    req = urllib.request.Request(base_url + path, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status

while True:
    try:
        req = urllib.request.Request(base_url + "/turn/next", headers={{"Authorization": f"Bearer {{token}}"}}, method="GET")
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status == 204:
                continue
            turn = json.loads(resp.read().decode("utf-8"))
        tid = turn["id"]
        text = turn.get("text", "")
        binding = {{"sessionID": root, "messageID": f"msg_mat_{{tid}}"}}
        post(f"/turn/{{tid}}/bind", binding)
        post(f"/turn/{{tid}}/accepted", {{**binding, "text": text}})
        if "PING_OPENCODE" in text:
            subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_OPENCODE"], check=False)
        post(f"/turn/{{tid}}/complete")
    except urllib.error.URLError:
        time.sleep(0.1)
    except Exception:
        time.sleep(0.1)
"#
        );
        let opencode_path = self.bin_dir.join("opencode");
        fs::write(&opencode_path, &opencode_script).unwrap();
        fs::set_permissions(&opencode_path, fs::Permissions::from_mode(0o755)).unwrap();

        // Hermetic fake `hermes` gateway client speaking the real `HermesGatewayBridge` Unix
        // socket protocol (`subscribe`, `incoming` -> `processing_started` + `delivered` + `turn_end`).
        let hermes_script = format!(
            r#"#!/usr/bin/env python3
import json, os, socket, subprocess, sys, time

with open("{pid_log}", "a", encoding="utf-8") as _pf:
    _pf.write(f"{{os.getpid()}}\n")

sock_path = os.environ["NEXUS_HERMES_BRIDGE_SOCKET"]
token = os.environ["NEXUS_HERMES_BRIDGE_TOKEN"]
nexus_bin = os.environ.get("NEXUS_E2E_BIN", "{NEXUS_BIN}")

s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
for _ in range(50):
    try:
        s.connect(sock_path)
        break
    except OSError:
        time.sleep(0.05)

def send(obj):
    obj["token"] = token
    s.sendall((json.dumps(obj) + "\n").encode("utf-8"))

send({{"t": "subscribe"}})
buf = ""
while True:
    chunk = s.recv(4096)
    if not chunk:
        break
    buf += chunk.decode("utf-8", errors="ignore")
    while "\n" in buf:
        line, buf = buf.split("\n", 1)
        if not line.strip():
            continue
        frame = json.loads(line)
        if frame.get("t") == "incoming":
            tid = frame["id"]
            text = frame.get("text", "")
            send({{"t": "processing_started", "id": tid, "text": text}})
            if "PING_HERMES" in text:
                subprocess.run([nexus_bin, "dm", "operator", "-m", "PONG_FROM_HERMES"], check=False)
            send({{"t": "delivered", "id": tid}})
            send({{"t": "agent_update", "kind": "turn_end", "data": {{}}}})
"#
        );
        let hermes_path = self.bin_dir.join("hermes");
        fs::write(&hermes_path, &hermes_script).unwrap();
        fs::set_permissions(&hermes_path, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

impl Drop for HeadedMatrixEnv {
    fn drop(&mut self) {
        while !self.daemons.is_empty() {
            self.stop_latest_daemon();
        }
        kill_recorded_pids(&[&self.pid_log]);
    }
}

#[test]
fn headed_opencode_and_hermes_revive_without_tmux() {
    let mut env = HeadedMatrixEnv::new();
    env.start_daemon("daemon1.log");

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

    // Cell 4: `opencode` × headed structured `opencode-plugin` + raw-PTY viewer (no tmux).
    let opencode_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "opencode-mat",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "opencode",
    ]);
    let opencode_sid = serde_json::from_str::<serde_json::Value>(&opencode_out).unwrap()
        ["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // Cell 5: `hermes` × headed structured `hermes` gateway + raw-PTY viewer (no tmux).
    let hermes_out = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "hermes-mat",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "hermes",
    ]);
    let hermes_sid = serde_json::from_str::<serde_json::Value>(&hermes_out).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed stale `backend = 'tmux'` on `opencode-mat` before reboot so daemon #2 also proves
    // structured headed dead-tmux -> certified raw-PTY viewer fallback with `tmux` absent on PATH.
    let db_path = env.nexus_home.join("nexus.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let db = libsql::Builder::new_local(&db_path).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "UPDATE identity_sessions SET backend = 'tmux' WHERE runtime_id = ?1",
            libsql::params![opencode_sid.as_str()],
        )
        .await
        .unwrap();
    });

    wait_until(
        Duration::from_secs(5),
        "both fake opencode and fake hermes PIDs recorded on daemon #1",
        || recorded_pids(&env.pid_log).len() >= 2,
    );
    let daemon1_pids = recorded_pids(&env.pid_log);
    assert!(
        daemon1_pids.len() >= 2,
        "expected both fake opencode and fake hermes PIDs recorded on daemon #1"
    );
    env.stop_latest_daemon();
    wait_until(
        Duration::from_secs(4),
        "daemon #1 graceful shutdown reaps fake opencode/hermes children",
        || daemon1_pids.iter().all(|&pid| !pid_is_alive(pid)),
    );

    // Boot scratch daemon #2 (no terminal opened, zero tmux on PATH).
    env.start_daemon("daemon2.log");

    let mut status_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
        status_text = String::from_utf8_lossy(&out.stdout).into_owned();
        if status_text.contains("respawned=2")
            && status_text.contains("pending=0")
            && status_text.contains("in_progress=0")
            && status_text.contains("notice_pending=0")
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    if !(status_text.contains("respawned=2")
        && status_text.contains("pending=0")
        && status_text.contains("in_progress=0"))
    {
        let d2 = fs::read_to_string(env.root.path().join("daemon2.log")).unwrap_or_default();
        panic!(
            "timed out waiting for opencode+hermes startup revive:\nstatus:\n{status_text}\ndaemon2.log:\n{d2}"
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
    let cands = sr["candidates"].as_array().unwrap();
    assert_eq!(cands.len(), 2, "expected 2 revived headed candidates: {sr}");
    let oc_cand = cands
        .iter()
        .find(|c| c["runtime_id"].as_str() == Some(opencode_sid.as_str()))
        .expect("opencode-mat candidate");
    assert_eq!(oc_cand["state"].as_str(), Some("respawned"));
    assert_eq!(oc_cand["notice_status"].as_str(), Some("none"));
    assert_eq!(
        oc_cand["reason_code"].as_str(),
        Some("legacy_backend_fallback_to_pty")
    );
    let hm_cand = cands
        .iter()
        .find(|c| c["runtime_id"].as_str() == Some(hermes_sid.as_str()))
        .expect("hermes-mat candidate");
    assert_eq!(hm_cand["state"].as_str(), Some("respawned"));
    assert_eq!(hm_cand["notice_status"].as_str(), Some("none"));

    // Verify BOTH revived headed bridges deliver inbound bus DMs and send replies back on the bus.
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
        ("opencode-mat", "PING_OPENCODE"),
        ("hermes-mat", "PING_HERMES"),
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
        if received.contains("PONG_FROM_OPENCODE") && received.contains("PONG_FROM_HERMES") {
            break;
        }
    }
    for expected_reply in ["PONG_FROM_OPENCODE", "PONG_FROM_HERMES"] {
        assert!(
            received.contains(expected_reply),
            "operator never received {expected_reply} on daemon #2 bus:\nreceived:\n{received}"
        );
    }

    // Cleanly stop daemon #2 and verify ZERO leftover fake child processes.
    let all_pids = recorded_pids(&env.pid_log);
    env.stop_latest_daemon();
    wait_until(
        Duration::from_secs(4),
        "daemon #2 graceful shutdown reaps all fake opencode/hermes children",
        || all_pids.iter().all(|&pid| !pid_is_alive(pid)),
    );
    assert!(
        all_pids.iter().all(|&pid| !pid_is_alive(pid)),
        "ZERO_LEFTOVER_PROCESSES violated: {all_pids:?}"
    );
}

struct AcpPidCleanupGuard {
    pid_log: PathBuf,
}

impl Drop for AcpPidCleanupGuard {
    fn drop(&mut self) {
        kill_recorded_pids(&[&self.pid_log]);
    }
}

fn concrete_acp_adapter(harness: &str, cmd: HarnessCommand, ctx: LaunchCtx) -> Arc<dyn Adapter> {
    match harness {
        "claude" => {
            Arc::new(nexus_harness_claude::ClaudeAdapter::with_command_and_context(cmd, ctx))
        }
        "codex" => Arc::new(nexus_harness_codex::CodexAdapter::with_command_and_context(
            cmd, ctx,
        )),
        "agy" => Arc::new(
            nexus_harness_antigravity::AntigravityAdapter::with_command_and_context(cmd, ctx),
        ),
        "opencode" => Arc::new(OpenCodeAdapter::with_command_and_context(cmd, ctx)),
        "hermes" => Arc::new(HermesAdapter::with_command_and_context(cmd, ctx)),
        other => unreachable!("unexpected concrete harness {other}"),
    }
}

#[tokio::test]
async fn headless_acp_all_five_concrete_harnesses_revive_without_tmux() {
    // Short `/tmp` scratch dir safe under deeply nested `TMPDIR`, with a stripped `PATH`
    // containing ZERO `tmux`.
    let root = tempfile::Builder::new()
        .prefix("nxm-acp-")
        .tempdir_in("/tmp")
        .unwrap();
    let sysbin_dir = root.path().join("sb");
    let work_dir = root.path().join("w");
    fs::create_dir_all(&sysbin_dir).unwrap();
    fs::create_dir_all(&work_dir).unwrap();
    build_tmux_absent_sysbin(&sysbin_dir);
    let stripped_path = sysbin_dir.to_string_lossy().into_owned();
    assert!(
        find_on_path("tmux", &stripped_path).is_none(),
        "tmux must be strictly absent from stripped PATH"
    );

    let pid_log = root.path().join("acp-pids.log");
    let _pid_guard = AcpPidCleanupGuard {
        pid_log: pid_log.clone(),
    };
    let wrapper = root.path().join("fake-acp-wrapper.sh");
    fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\necho \"$$\" >> '{}'\nexec '{}' \"$@\"\n",
            pid_log.display(),
            FAKE_ACP_BIN
        ),
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();

    // Seed all 5 concrete headless ACP runtimes on a real split DaemonStore BEFORE daemon boot.
    let db_path = root.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let harnesses = ["claude", "codex", "agy", "opencode", "hermes"];
    for harness in harnesses {
        let aid = format!("a_mat_acp_{harness}");
        let sid = format!("s_mat_acp_{harness}");
        let name = format!("acp-{harness}");
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "proj".into(),
                name: Some(name.clone()),
                default_harness: Some(harness.into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.clone(),
                agent_id: aid.clone(),
                harness: harness.into(),
                transport: Some("acp".into()),
                cwd: Some(work_dir.to_string_lossy().into_owned()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: SessionId(sid.clone()),
                kind: "agent".into(),
                name: Some(name),
                project: "proj".into(),
                client_key: Some(format!("ck_{sid}")),
                agent: Some(harness.into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(format!("native_acp_{harness}")),
                cwd: Some(work_dir.to_string_lossy().into_owned()),
                transport: Some("acp".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&SessionId(sid.clone()), &aid)
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: sid.clone(),
                agent_id: aid,
                project: "proj".into(),
                harness: harness.into(),
                mode: "headless".into(),
                backend: None,
                cwd: Some(work_dir.to_string_lossy().into_owned()),
                native_resume_key: Some(format!("native_acp_{harness}")),
                client_key: Some(format!("ck_{sid}")),
            })
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
                libsql::params![sid],
            )
            .await
            .unwrap();
    }

    // Build an AdapterRegistry with all 5 concrete adapter types backed by the hermetic
    // `nexus_model_fixture_acp` binary under the `tmux`-absent PATH.
    let mut registry = AdapterRegistry::new();
    for harness in harnesses {
        let hid = HarnessId::new(harness).unwrap();
        let wrapper_str = wrapper.to_string_lossy().into_owned();
        let cwd_str = work_dir.to_string_lossy().into_owned();
        let stripped = stripped_path.clone();
        let h_static: &'static str = harness;
        registry.register(
            &hid,
            Arc::new(move |ctx| {
                let cmd = HarnessCommand {
                    program: wrapper_str.clone(),
                    cwd: Some(cwd_str.clone()),
                    env: vec![
                        ("PATH".into(), stripped.clone()),
                        ("FAKE_ACP_REPLY".into(), format!("acp-ok-{h_static}")),
                    ],
                    ..Default::default()
                };
                concrete_acp_adapter(h_static, cmd, ctx)
            }),
        );
    }

    let mut cfg = Config::default();
    cfg.revive_on_startup = true;
    cfg.revive_max_concurrency = 5;
    cfg.revive_max_attempts = 3;
    cfg.revive_base_backoff_ms = 100;
    cfg.revive_max_backoff_ms = 300;
    cfg.revive_attempt_timeout_ms = 10_000;
    cfg.revive_crash_loop_window_ms = 1_000;

    // Mount BOTH PtySupervisor AND concrete ACP Agent (`wire_pty_with_registry`) so we prove
    // headless ACP revival creates ZERO unwanted PTY/tmux sessions even when PtySupervisor exists.
    let state = AppState::wire_pty_with_registry(store.clone(), &cfg, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(st) = state.startup_revive_status().await {
            if st.respawned == 5
                && st.pending == 0
                && st.in_progress == 0
                && st.failed == 0
                && st.notice_pending == 0
            {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for all 5 concrete headless ACP adapters to revive; status={:?}",
            state.startup_revive_status().await
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let status = state.startup_revive_status().await.unwrap();
    assert_eq!(status.respawned, 5);
    assert_eq!(status.notice_pending, 0);
    assert_eq!(status.candidates.len(), 5);
    let pty = state.pty_supervisor().expect("PtySupervisor mounted");

    for harness in harnesses {
        let sid = SessionId(format!("s_mat_acp_{harness}"));
        let cand = status
            .candidates
            .iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap_or_else(|| panic!("missing candidate for {harness}"));
        assert_eq!(cand.state, "respawned", "harness={harness}");
        assert_eq!(cand.notice_status, "none", "harness={harness}");
        assert!(
            Inbox::new(&store)
                .pending_for(&sid, "proj", 10)
                .await
                .unwrap()
                .is_empty(),
            "silent boot must enqueue zero restart notices for harness={harness}"
        );
        assert_eq!(
            state.agent.is_harness_alive(&sid),
            Some(true),
            "revived headless ACP harness={harness} must be live on bus"
        );
        assert_eq!(
            pty.transport().is_harness_alive(&sid),
            Some(false),
            "headless ACP harness={harness} must NOT have a live PTY/tmux transport"
        );
        assert!(
            pty.pty_output(&sid).is_none(),
            "headless ACP harness={harness} must NOT allocate any PTY output channel"
        );
        // Verify each revived concrete ACP adapter accepts an actual prompt after restart!
        state
            .agent
            .prompt(&sid, format!("PING_ACP_{harness}"))
            .await
            .unwrap_or_else(|e| panic!("post-revive prompt failed for {harness}: {e:?}"));
    }

    let spawned_pids = recorded_pids(&pid_log);
    assert_eq!(
        spawned_pids.len(),
        5,
        "expected exactly 5 hermetic fake ACP child processes (one per concrete harness): {spawned_pids:?}"
    );

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(daemon);

    // Verify ZERO leftover fake ACP child processes after teardown.
    wait_until(
        Duration::from_secs(4),
        "all 5 hermetic fake ACP children reaped after shutdown",
        || spawned_pids.iter().all(|&pid| !pid_is_alive(pid)),
    );
    assert!(
        spawned_pids.iter().all(|&pid| !pid_is_alive(pid)),
        "ZERO_LEFTOVER_PROCESSES violated for ACP children: {spawned_pids:?}"
    );
}
