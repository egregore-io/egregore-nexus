//! T-1241 Slice 2 tests: live per-session Ed25519 key lifecycle (mint, env injection,
//! shared-Codex auxiliary roots, boot adoption, teardown/crash revocation, stale boot sweep)
//! and real compiled `nexus` binary enforcement proof.
#![recursion_limit = "256"]

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use nexus::daemon::handle_binding::{
    verify_handle_binding_for_requirement, HandleBindingDenied, HandleBindingOutcome,
    HandleBindingRequirement,
};
use nexus::daemon::session_key_proof::{
    sign_from_key_file, SessionKeyProofRegistry, NEXUS_SESSION_KEY_FILE_ENV,
};
use nexus::operator_provenance::{PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot};
use nexus_contracts::DaemonIpcCall;
use nexus_harness_codex::app_server::supervisor::{
    filtered_shared_server_env, thread_launch_config_from_opts, BusMcp, SupervisorOpts,
};
use serde_json::json;

#[cfg(unix)]
#[path = "support/shared_native_fixture.rs"]
mod native_fixture;

#[derive(Default)]
struct FakeProbe {
    procs: HashMap<u32, (ProcessSnapshot, Option<u64>)>,
}

impl FakeProbe {
    fn add(&mut self, pid: u32, ppid: Option<u32>, start_ticks: Option<u64>) {
        self.procs.insert(
            pid,
            (
                ProcessSnapshot {
                    pid,
                    ppid,
                    comm: Some(format!("proc-{pid}")),
                    cmdline: Vec::new(),
                    cgroup_text: None,
                },
                start_ticks,
            ),
        );
    }
}

impl ProcessProvenanceProbe for FakeProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        self.procs
            .get(&pid)
            .map(|(snap, _)| snap.clone())
            .ok_or_else(|| format!("missing pid {pid}"))
    }

    fn process_start_ticks(&self, pid: u32) -> Option<u64> {
        self.procs.get(&pid).and_then(|(_, ticks)| *ticks)
    }
}

#[test]
fn auxiliary_root_process_allows_shared_codex_server_children_and_blocks_foreign_or_reused_pids() {
    let mut probe = FakeProbe::default();
    probe.add(100, Some(1), Some(1000)); // viewer root (primary os_pid)
    probe.add(101, Some(100), Some(1010)); // child of viewer
    probe.add(200, Some(1), Some(2000)); // shared codex app-server (auxiliary root)
    probe.add(201, Some(200), Some(2010)); // shell/MCP child of shared codex app-server
    probe.add(300, Some(1), Some(3000)); // unrelated foreign process

    let req = HandleBindingRequirement::LiveRoot {
        root_pid: 100,
        expected_start_ticks: Some(1000),
        auxiliary_roots: vec![(200, Some(2000))],
    };

    // Child of primary viewer root passes.
    assert_eq!(
        verify_handle_binding_for_requirement(
            &PeerProvenance::UnixSocket {
                pid: Some(101),
                uid: Some(1000),
            },
            &req,
            None,
            false,
            None,
            &probe,
        ),
        Ok(HandleBindingOutcome::Direct)
    );

    // Child of auxiliary shared codex app-server passes.
    assert_eq!(
        verify_handle_binding_for_requirement(
            &PeerProvenance::UnixSocket {
                pid: Some(201),
                uid: Some(1000),
            },
            &req,
            None,
            false,
            None,
            &probe,
        ),
        Ok(HandleBindingOutcome::Direct)
    );

    // Unrelated process outside both trees is refused.
    assert_eq!(
        verify_handle_binding_for_requirement(
            &PeerProvenance::UnixSocket {
                pid: Some(300),
                uid: Some(1000),
            },
            &req,
            None,
            false,
            None,
            &probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 300,
            root_pid: 100,
        })
    );

    // PID reuse on the auxiliary root (actual ticks != expected ticks) MUST fail closed.
    let reused_req = HandleBindingRequirement::LiveRoot {
        root_pid: 100,
        expected_start_ticks: Some(1000),
        auxiliary_roots: vec![(200, Some(9999))],
    };
    assert_eq!(
        verify_handle_binding_for_requirement(
            &PeerProvenance::UnixSocket {
                pid: Some(201),
                uid: Some(1000),
            },
            &reused_req,
            None,
            false,
            None,
            &probe,
        ),
        Err(HandleBindingDenied::NotDescendant {
            peer_pid: 201,
            root_pid: 100,
        })
    );
}

#[test]
fn adopt_session_key_if_present_and_boot_sweep_preserve_active_and_remove_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();

    let boot1 = SessionKeyProofRegistry::new();
    let live_key_path = boot1
        .mint_session_key(home, "s_live_adopt", "ck_live_secret")
        .unwrap();
    let orphan_key_path = boot1
        .mint_session_key(home, "s_orphan_dead", "ck_orphan_secret")
        .unwrap();
    assert!(live_key_path.is_file());
    assert!(orphan_key_path.is_file());

    // Plant an outside file + symlink inside run/session-keys/ to verify sweep never follows symlinks.
    let outside = home.join("outside.secret");
    fs::write(&outside, "do-not-delete").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        &outside,
        home.join("run").join("session-keys").join("s_symlink.key"),
    )
    .unwrap();

    // Simulate daemon reboot with a brand-new registry.
    let boot2 = SessionKeyProofRegistry::new();
    let stored_hash = nexus_store::client_key::hash("ck_live_secret");
    let adopted = boot2.adopt_session_key_if_present(home, "s_live_adopt", &stored_hash);
    assert_eq!(adopted.as_deref(), Some(live_key_path.as_path()));
    assert_eq!(boot2.active_key_count(), 1);

    // Proof signed with the persisted seed file verifies cleanly on boot #2.
    let now_ms = nexus_common::now();
    let proof = sign_from_key_file(
        &live_key_path,
        "req_boot2_1",
        "boot_epoch_2",
        "ck_live_secret",
        now_ms,
    )
    .expect("sign from persisted key file");
    assert_eq!(
        boot2.verify_proof(
            "s_live_adopt",
            "ck_live_secret",
            "req_boot2_1",
            "boot_epoch_2",
            Some(&proof),
            now_ms,
        ),
        Ok(())
    );

    // Wrong client_key MUST fail even with the real seed file.
    assert_eq!(
        boot2.verify_proof(
            "s_live_adopt",
            "ck_wrong_key",
            "req_boot2_2",
            "boot_epoch_2",
            Some(&proof),
            now_ms,
        ),
        Err(HandleBindingDenied::KeyProofInvalid)
    );

    // Sweep stale keys: orphan is deleted, adopted live key stays, symlink target untouched.
    let active: HashSet<String> = ["s_live_adopt".to_string()].into_iter().collect();
    let swept = boot2.sweep_stale_key_files(home, &active);
    assert_eq!(swept, 1);
    assert!(live_key_path.is_file());
    assert!(!orphan_key_path.exists());
    assert!(outside.is_file());

    // Explicit revoke unlinks the key file and clears memory.
    boot2.revoke_session_with_home(home, "s_live_adopt");
    assert!(!live_key_path.exists());
    assert_eq!(boot2.active_key_count(), 0);
}

#[test]
fn codex_thread_launch_config_forwards_session_key_file_and_shared_server_scrubs_it() {
    let env = vec![
        ("NEXUS_HOME".into(), "/tmp/nx".into()),
        ("NEXUS_SESSION_ID".into(), "s_codex_1".into()),
        ("NEXUS_AGENT_ID".into(), "a_codex_1".into()),
        ("NEXUS_CLIENT_KEY".into(), "ck_codex_1".into()),
        (
            NEXUS_SESSION_KEY_FILE_ENV.into(),
            "/tmp/nx/run/session-keys/s_codex_1.key".into(),
        ),
        ("PATH".into(), "/usr/bin".into()),
    ];

    // Shared codex app-server MUST scrub per-agent NEXUS_SESSION_KEY_FILE.
    let shared_env = filtered_shared_server_env(&env);
    assert!(
        !shared_env
            .iter()
            .any(|(k, _)| k == NEXUS_SESSION_KEY_FILE_ENV || k == "NEXUS_CLIENT_KEY"),
        "shared codex app-server must scrub per-agent identity vars: {shared_env:?}"
    );

    // Per-thread config MUST forward NEXUS_SESSION_KEY_FILE to both MCP and shell tools.
    let opts = SupervisorOpts {
        env,
        bus_mcp: Some(BusMcp {
            command: "/usr/bin/nexus".into(),
            args: vec!["mcp".into()],
        }),
        ..SupervisorOpts::default()
    };
    let launch_cfg = thread_launch_config_from_opts(&opts);
    let config = launch_cfg.config.expect("thread launch config map");
    assert_eq!(
        config["mcp_servers"]["nexus-bus"]["env"][NEXUS_SESSION_KEY_FILE_ENV],
        "/tmp/nx/run/session-keys/s_codex_1.key"
    );
    assert_eq!(
        config["shell_environment_policy"]["set"][NEXUS_SESSION_KEY_FILE_ENV],
        "/tmp/nx/run/session-keys/s_codex_1.key"
    );
}

#[cfg(unix)]
fn start_scratch_daemon_with_env(
    env: &mut native_fixture::ScratchEnv,
    log_name: &str,
    extra_env: &[(&str, &str)],
) {
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;

    let log_path = env.root.path().join(log_name);
    let log_file = fs::File::create(&log_path).unwrap();
    let err_file = log_file.try_clone().unwrap();
    let mut cmd = env.base_cmd(env!("CARGO_BIN_EXE_nexus"));
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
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
    env.daemons.push(child);

    let deadline = Instant::now() + Duration::from_secs(45);
    let mut last_status = String::new();
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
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
    panic!(
        "scratch daemon ({log_name}) never became ready:\nlast_status: {last_status}\nlogs:\n{logs}"
    );
}

#[cfg(unix)]
fn read_proc_env_var(pid: u32, key: &str) -> Option<String> {
    let raw = fs::read(format!("/proc/{pid}/environ")).ok()?;
    let prefix = format!("{key}=");
    for entry in raw.split(|b| *b == 0) {
        if let Ok(s) = std::str::from_utf8(entry) {
            if let Some(val) = s.strip_prefix(&prefix) {
                return Some(val.to_string());
            }
        }
    }
    None
}

#[cfg(unix)]
fn identity_audit(
    env: &native_fixture::ScratchEnv,
    rt: &tokio::runtime::Runtime,
) -> serde_json::Value {
    let resp = env.operator_ipc(
        rt,
        DaemonIpcCall::Query {
            method: "local.auth.identity_audit".into(),
            params: json!({ "limit": 100 }),
        },
    );
    assert!(
        resp.error.is_none(),
        "identity_audit failed: {:?}",
        resp.error
    );
    resp.result.unwrap()
}

#[cfg(unix)]
#[test]
fn real_nexus_binary_session_key_lifecycle_adopt_enforce_and_revoke() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Stdio;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut env = native_fixture::ScratchEnv::new();

    // --- Boot real daemon #1 with BOTH process ancestry & session key proof ENFORCED ---
    start_scratch_daemon_with_env(
        &mut env,
        "daemon1.log",
        &[
            ("NEXUS_ENFORCE_PROCESS_ANCESTRY", "1"),
            ("NEXUS_ENFORCE_SESSION_KEY_PROOF", "1"),
        ],
    );

    // 1. Launch real headed `agy` (detached mux-host) and `codex` (shared app-server).
    let agy_raw = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "agy-t1241",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "agy",
    ]);
    let agy_sid = serde_json::from_str::<serde_json::Value>(&agy_raw).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    let codex_raw = env.cli_ok(&[
        "launch",
        "--tui",
        "--detach",
        "--json",
        "--name",
        "codex-t1241",
        "--project",
        "default",
        "--cwd",
        env.work_dir.to_str().unwrap(),
        "codex",
        "resume",
        "codex-thread-e2e",
    ]);
    let codex_sid = serde_json::from_str::<serde_json::Value>(&codex_raw).unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    // Verify mode-0600 key files exist for both launched agents.
    let keys_dir = env.nexus_home.join("run").join("session-keys");
    let agy_key_path = keys_dir.join(format!("{agy_sid}.key"));
    let codex_key_path = keys_dir.join(format!("{codex_sid}.key"));
    assert!(
        agy_key_path.is_file(),
        "agy key file missing: {agy_key_path:?}"
    );
    assert!(
        codex_key_path.is_file(),
        "codex key file missing: {codex_key_path:?}"
    );
    assert_eq!(
        fs::metadata(&agy_key_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&codex_key_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let audit1 = identity_audit(&env, &rt);
    assert_eq!(audit1["policy"]["enforceProcessAncestry"], true);
    assert_eq!(audit1["policy"]["enforceSessionKeyProof"], true);
    assert!(
        audit1["activeSessionKeys"].as_u64().unwrap() >= 2,
        "expected >=2 activeSessionKeys: {audit1}"
    );
    assert!(
        audit1["trackedRootProcesses"].as_u64().unwrap() >= 2,
        "expected >=2 trackedRootProcesses: {audit1}"
    );

    // 2. Real agent inside launched process tree sends DM under FULL enforcement -> MUST SUCCEED!
    let _ = env.cli_ok(&["dm", "agy-t1241", "-m", "PING_AGY"]);
    let reply_deadline = Instant::now() + Duration::from_secs(15);
    let mut got_pong = false;
    while Instant::now() < reply_deadline {
        let page = env.operator_ipc(
            &rt,
            DaemonIpcCall::Query {
                method: "local.messages.page".into(),
                params: json!({ "kind": "dm", "limit": 20 }),
            },
        );
        if page.error.is_none()
            && page
                .result
                .as_ref()
                .map(|v| v.to_string().contains("PONG_FROM_AGY"))
                .unwrap_or(false)
        {
            got_pong = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(
        got_pong,
        "agent inside launched process tree must succeed under enforced ancestry + key proof; audit={}",
        identity_audit(&env, &rt)
    );

    // 3. Steal agy-t1241's NEXUS_CLIENT_KEY into an unrelated foreign process -> MUST FAIL CLOSED!
    let agy_manifest = nexus_mux::read_manifest(&env.nexus_home, &agy_sid)
        .unwrap()
        .expect("agy mux manifest");
    let agy_child_pid = agy_manifest.child_pid.expect("agy child pid");
    let stolen_client_key = read_proc_env_var(agy_child_pid, "NEXUS_CLIENT_KEY")
        .expect("read NEXUS_CLIENT_KEY from fake agy child /proc/pid/environ");
    let injected_key_file = read_proc_env_var(agy_child_pid, NEXUS_SESSION_KEY_FILE_ENV)
        .expect("read NEXUS_SESSION_KEY_FILE from fake agy child /proc/pid/environ");
    assert_eq!(Path::new(&injected_key_file), agy_key_path.as_path());

    // 3a. Bare NEXUS_CLIENT_KEY from foreign process -> REFUSED.
    let spoof_bare = env
        .base_cmd(env!("CARGO_BIN_EXE_nexus"))
        .env("NEXUS_PROJECT", "default")
        .env("NEXUS_NAME", "agy-t1241")
        .env("NEXUS_SESSION_ID", &agy_sid)
        .env("NEXUS_CLIENT_KEY", &stolen_client_key)
        .args(["dm", "operator", "-m", "SPOOFED_BARE_KEY"])
        .stdin(Stdio::null())
        .output()
        .expect("run spoofed bare key cli");
    assert!(
        !spoof_bare.status.success(),
        "bare stolen NEXUS_CLIENT_KEY from foreign process must be refused: stdout={} stderr={}",
        String::from_utf8_lossy(&spoof_bare.stdout),
        String::from_utf8_lossy(&spoof_bare.stderr)
    );

    // 3b. Stolen NEXUS_CLIENT_KEY + stolen NEXUS_SESSION_KEY_FILE from foreign process -> REFUSED by ancestry!
    let spoof_with_keyfile = env
        .base_cmd(env!("CARGO_BIN_EXE_nexus"))
        .env("NEXUS_PROJECT", "default")
        .env("NEXUS_NAME", "agy-t1241")
        .env("NEXUS_SESSION_ID", &agy_sid)
        .env("NEXUS_CLIENT_KEY", &stolen_client_key)
        .env(NEXUS_SESSION_KEY_FILE_ENV, &injected_key_file)
        .args(["dm", "operator", "-m", "SPOOFED_FOREIGN_TREE"])
        .stdin(Stdio::null())
        .output()
        .expect("run spoofed foreign-tree cli");
    assert!(
        !spoof_with_keyfile.status.success(),
        "foreign process presenting stolen key file must still be refused by ancestry"
    );

    // 4. Stopping/removing codex-t1241 MUST immediately unlink its .key file.
    let _ = env.cli_ok(&["admin", "remove", "--kill", "codex-t1241"]);
    assert!(
        !codex_key_path.exists(),
        "removed agent's ephemeral key file must be immediately unlinked: {codex_key_path:?}"
    );

    // 5. Plant an orphan key file, reboot daemon #2 with DEFAULT (all-false log-only) policy:
    //    - Surviving detached agy-t1241 is adopted live and keeps its .key file + active key.
    //    - Orphan key file is swept cleanly on boot.
    //    - All 4 policy switches default to false.
    let orphan_path = keys_dir.join("s_dead_orphan_t1241.key");
    fs::write(
        &orphan_path,
        "0000000000000000000000000000000000000000000000000000000000000000",
    )
    .unwrap();
    env.stop_latest_daemon();

    start_scratch_daemon_with_env(&mut env, "daemon2.log", &[]);
    let sweep_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < sweep_deadline && orphan_path.exists() {
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(
        !orphan_path.exists(),
        "stale orphan session key file must be swept during daemon #2 boot"
    );
    assert!(
        agy_key_path.is_file(),
        "live-adopted mux-host agent must retain its ephemeral key file across daemon restart"
    );

    let adopt_deadline = Instant::now() + Duration::from_secs(15);
    let mut audit2 = identity_audit(&env, &rt);
    while Instant::now() < adopt_deadline && audit2["activeSessionKeys"].as_u64().unwrap_or(0) < 1 {
        std::thread::sleep(Duration::from_millis(150));
        audit2 = identity_audit(&env, &rt);
    }
    assert_eq!(audit2["policy"]["enforceProcessAncestry"], false);
    assert_eq!(audit2["policy"]["enforceSessionKeyProof"], false);
    assert_eq!(audit2["policy"]["enforceOperatorTty"], false);
    assert_eq!(audit2["policy"]["enforceProvenanceKind"], false);
    assert!(
        audit2["activeSessionKeys"].as_u64().unwrap() >= 1,
        "live-adopted agy-t1241 must restore its active session key on daemon #2 boot: {audit2}"
    );
}
