//! T-1241 Slice 3 tests:
//! 1. Registered system-identity OS binary/script SHA-256 verification (matches without bare-key
//!    false positives under enforce_session_key_proof; mismatched process logs would_deny when
//!    off and fails closed when enforce_process_ancestry is enabled).
//! 2. Runtime-reloadable `local.auth.identity_policy.get` / `local.auth.identity_policy.set`
//!    with atomic mode-0600 persistence and Lens-only (verified Gateway forwarder) approval to
//!    enable switches, while emergency disable (`true -> false`) remains available to operator.
//! 3. Real compiled `nexus` binary proof for CLI read-only `nexus admin identity-audit` and
//!    daemon-boundary enforcement of the Lens-only policy enable gate.
#![recursion_limit = "256"]

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::daemon_ipc;
use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::AppState;
use nexus::operator_provenance::{
    PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};

#[cfg(unix)]
#[path = "support/shared_native_fixture.rs"]
mod native_fixture;

#[derive(Default)]
struct FakeProbe {
    procs: HashMap<u32, (ProcessSnapshot, Option<PathBuf>, Option<ProcessTtyInfo>)>,
}

impl FakeProbe {
    fn add(
        &mut self,
        pid: u32,
        ppid: Option<u32>,
        comm: &str,
        cmdline: Vec<String>,
        exe: Option<PathBuf>,
        cgroup_text: Option<String>,
        tty: Option<ProcessTtyInfo>,
    ) {
        self.procs.insert(
            pid,
            (
                ProcessSnapshot {
                    pid,
                    ppid,
                    comm: Some(comm.into()),
                    cmdline,
                    cgroup_text,
                },
                exe,
                tty,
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
            .map(|(snap, _, _)| snap.clone())
            .ok_or_else(|| format!("missing pid {pid}"))
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        self.procs.get(&pid).and_then(|(_, exe, _)| exe.clone())
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        self.procs.get(&pid).and_then(|(_, _, tty)| *tty)
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn wired_state_in(home: &std::path::Path) -> AppState {
    let db_path = home.join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg);
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

#[tokio::test]
async fn system_identity_os_fingerprint_verifies_matching_script_and_blocks_spoofed_binary() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    ProcessIdentityPolicy::log_only().save_atomic(home).unwrap();
    let state = wired_state_in(home).await;

    // Create a real script file + a second spoofed script file on disk.
    let legit_script = home.join("build-queue.py");
    let spoof_script = home.join("spoof.py");
    let legit_body = b"#!/usr/bin/env python3\nprint('legit build-queue')\n";
    fs::write(&legit_script, legit_body).unwrap();
    fs::write(&spoof_script, b"#!/usr/bin/env python3\nprint('evil')\n").unwrap();
    let legit_sha = sha256_hex(legit_body);

    // Register `build-queue` as an active system identity with its fingerprint.
    let ensure = daemon_ipc::handle_request(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "ensure-bq".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.system.ensure".into(),
                params: json!({
                    "name": "build-queue",
                    "fingerprint": {
                        "path": legit_script.to_str().unwrap(),
                        "sha256": legit_sha,
                    }
                }),
            },
        },
    )
    .await;
    assert!(ensure.error.is_none(), "{:?}", ensure.error);
    let agent_id = ensure.result.unwrap()["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed an active session for that system identity (no daemon-launched harness transport).
    let stored_key = nexus_store::client_key::to_stored("ck_bq_system");
    let ts = nexus_common::now();
    state
        .store
        .conn
        .execute(
            "INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,client_key,created_at) \
             VALUES ('s_bq_1',?1,'build-queue','other','app','system','default',?2,?3)",
            libsql::params![agent_id.as_str(), stored_key.as_str(), ts],
        )
        .await
        .unwrap();

    let mut probe = FakeProbe::default();
    // Legit build-queue process (python3 running legit_script inside systemd unit).
    probe.add(
        4001,
        Some(1),
        "python3",
        vec![
            "/usr/bin/python3".into(),
            legit_script.to_string_lossy().into_owned(),
        ],
        Some(PathBuf::from("/usr/bin/python3")),
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/build-queue.service".into()),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 4001,
            tpgid: -1,
        }),
    );
    // Spoofed process stealing ck_bq_system from a different script path.
    probe.add(
        4002,
        Some(1),
        "python3",
        vec![
            "/usr/bin/python3".into(),
            spoof_script.to_string_lossy().into_owned(),
        ],
        Some(PathBuf::from("/usr/bin/python3")),
        Some("0::/user.slice/user-1000.slice/session-2.scope".into()),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 4002,
            tpgid: -1,
        }),
    );

    let bq_caller = DaemonIpcCaller {
        name: Some("build-queue".into()),
        project: "default".into(),
        session_id: Some("s_bq_1".into()),
        agent_id: Some(agent_id.clone()),
        runtime_id: Some("s_bq_1".into()),
        client_key: Some("ck_bq_system".into()),
        kind: Kind::App,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::System,
        device_authority: None,
    };

    // Enable BOTH enforce_process_ancestry and enforce_session_key_proof!
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy {
        enforce_process_ancestry: true,
        enforce_session_key_proof: true,
        enforce_operator_tty: false,
        enforce_provenance_kind: false,
        ..ProcessIdentityPolicy::log_only()
    };

    // 1. Legitimate script matching OS SHA-256 fingerprint MUST SUCCEED even with no Ed25519
    //    session key file (moves registered system services cleanly off bare env keys).
    let ok_res = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-bq-legit".into(),
            caller: Some(bq_caller.clone()),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: json!({}),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(4001),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    assert!(
        ok_res.error.is_none(),
        "legit OS-verified system identity must pass under enforced switches: {:?}",
        ok_res.error
    );

    // 2. Spoofed process presenting stolen ck_bq_system MUST FAIL CLOSED under enforcement.
    let denied_res = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-bq-spoof".into(),
            caller: Some(bq_caller.clone()),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: json!({}),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(4002),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    let err = denied_res
        .error
        .expect("spoofed binary must be refused under enforce_process_ancestry");
    assert!(
        err.message.contains("fingerprint mismatch"),
        "expected fingerprint mismatch error, got: {err:?}"
    );

    // 3. Under default log-only policy (all switches false), spoofed call logs would_deny
    //    without locking out unmigrated callers.
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::log_only();
    let logonly_res = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-bq-logonly".into(),
            caller: Some(bq_caller),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: json!({}),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(4002),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    assert!(logonly_res.error.is_none(), "{:?}", logonly_res.error);
    let snap = state.process_identity_auditor.snapshot(50);
    assert!(
        snap.events
            .iter()
            .any(|e| e.reason == "system_identity_fingerprint_mismatch" && !e.enforced),
        "expected log-only system_identity_fingerprint_mismatch event: {:?}",
        snap.events
    );
}

#[tokio::test]
async fn policy_set_requires_lens_gateway_to_enable_allows_emergency_off_and_persists_0600() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    ProcessIdentityPolicy::log_only().save_atomic(home).unwrap();
    let state = wired_state_in(home).await;

    let mut probe = FakeProbe::default();
    // Direct operator CLI process (interactive TTY, NOT Gateway).
    probe.add(
        5001,
        Some(1),
        "nexus",
        vec!["nexus".into()],
        Some(PathBuf::from("/usr/bin/nexus")),
        Some("0::/user.slice/user-1000.slice/session-1.scope".into()),
        Some(ProcessTtyInfo {
            tty_nr: 34816,
            pgrp: 5001,
            tpgid: 5001,
        }),
    );
    // Verified local Gateway forwarder process (nexus-gateway.service).
    probe.add(
        5002,
        Some(1),
        "node",
        vec!["node".into(), "gateway.mjs".into()],
        Some(PathBuf::from("/usr/bin/node")),
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service".into()),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 5002,
            tpgid: -1,
        }),
    );

    // 1. Agent caller is FORBIDDEN from reading or mutating policy.
    let agent_caller = DaemonIpcCaller {
        name: Some("kernel".into()),
        project: "default".into(),
        session_id: Some("s_kernel".into()),
        agent_id: Some("a_kernel".into()),
        runtime_id: Some("s_kernel".into()),
        client_key: Some("ck_kernel".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };
    let agent_set = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-agent-set".into(),
            caller: Some(agent_caller),
            call: DaemonIpcCall::Query {
                method: "local.auth.identity_policy.set".into(),
                params: json!({ "enforceProcessAncestry": true }),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(5002),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    assert_eq!(agent_set.error.unwrap().code, codes::FORBIDDEN);

    // 2. Direct non-Gateway CLI caller CANNOT enable enforcement switches (Lens click only!).
    let cli_enable = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-cli-enable".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.auth.identity_policy.set".into(),
                params: json!({ "enforceProcessAncestry": true }),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(5001),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    let err = cli_enable
        .error
        .expect("direct non-Gateway caller must not enable enforcement");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("Lens approval via Gateway"));

    // 3. Verified Gateway forwarder (Lens click) CAN enable individual switch, persists mode 0600,
    //    and reloads immediately!
    let lens_enable = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-lens-enable".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.auth.identity_policy.set".into(),
                params: json!({ "enforceProcessAncestry": true }),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(5002),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    assert!(lens_enable.error.is_none(), "{:?}", lens_enable.error);
    let body = lens_enable.result.unwrap();
    assert_eq!(body["policy"]["enforceProcessAncestry"], true);
    assert_eq!(body["policy"]["enforceSessionKeyProof"], false);
    assert_eq!(body["persisted"], true);

    let policy_file = home.join("process_identity_policy.json");
    assert!(policy_file.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&policy_file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let reloaded = ProcessIdentityPolicy::load(home);
    assert!(reloaded.enforce_process_ancestry);
    assert!(!reloaded.enforce_session_key_proof);

    // 4. Direct local operator CAN turn the switch OFF (emergency off-switch, zero lockout).
    let cli_disable = daemon_ipc::handle_request_with_key_proof(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "req-cli-disable".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.auth.identity_policy.set".into(),
                params: json!({ "enforceProcessAncestry": false }),
            },
        },
        &PeerProvenance::UnixSocket {
            pid: Some(5001),
            uid: Some(1000),
        },
        &probe,
        "boot-s3",
        None,
    )
    .await;
    assert!(cli_disable.error.is_none(), "{:?}", cli_disable.error);
    assert_eq!(
        cli_disable.result.unwrap()["policy"]["enforceProcessAncestry"],
        false
    );
    assert!(!ProcessIdentityPolicy::load(home).enforce_process_ancestry);
}

#[cfg(unix)]
#[test]
fn real_nexus_binary_cli_identity_audit_and_policy_lens_gate() {
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;

    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut env = native_fixture::ScratchEnv::new();
    ProcessIdentityPolicy::log_only()
        .save_atomic(&env.nexus_home)
        .unwrap();
    fs::write(
        env.nexus_home.join("nexus.toml"),
        "revive_on_startup = false\n",
    )
    .unwrap();

    // Boot real compiled `nexus` daemon binary with 45s timeout for loaded buildbox VMs.
    let log_path = env.root.path().join("daemon-s3.log");
    let log_file = fs::File::create(&log_path).unwrap();
    let err_file = log_file.try_clone().unwrap();
    let mut cmd = env.base_cmd(env!("CARGO_BIN_EXE_nexus"));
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
    env.daemons.push(cmd.spawn().expect("spawn real nexus daemon"));
    let deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < deadline {
        let out = env.cli(&["daemon", "status"]);
        let text = String::from_utf8_lossy(&out.stdout);
        if out.status.success()
            && text.contains("daemon: running")
            && text.contains("startup_revive:")
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    // 1. Read-only `local.auth.identity_policy.get` over real Unix socket returns all-false defaults.
    let get_pol = env.operator_ipc(
        &rt,
        DaemonIpcCall::Query {
            method: "local.auth.identity_policy.get".into(),
            params: json!({}),
        },
    );
    assert!(get_pol.error.is_none(), "{:?}", get_pol.error);
    let pol = get_pol.result.unwrap();
    assert_eq!(pol["policy"]["enforceProcessAncestry"], false);
    assert_eq!(pol["policy"]["enforceSessionKeyProof"], false);
    assert_eq!(pol["policy"]["enforceOperatorTty"], false);
    assert_eq!(pol["policy"]["enforceProvenanceKind"], false);

    // 2. Direct non-Gateway Unix-socket caller CANNOT enable enforcement switches (Lens click only!).
    let try_enable = env.operator_ipc(
        &rt,
        DaemonIpcCall::Query {
            method: "local.auth.identity_policy.set".into(),
            params: json!({ "enforceOperatorTty": true }),
        },
    );
    let err = try_enable
        .error
        .expect("non-Gateway OS socket must be refused when enabling enforcement");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("Lens approval via Gateway"));

    // 3. CLI `nexus admin identity-audit --json` from an agent shell is REFUSED fail-closed!
    let agent_cli = env
        .base_cmd(env!("CARGO_BIN_EXE_nexus"))
        .env("NEXUS_PROJECT", "default")
        .env("NEXUS_NAME", "kernel")
        .env("NEXUS_CLIENT_KEY", "ck_fake")
        .args(["admin", "identity-audit", "--json"])
        .stdin(Stdio::null())
        .output()
        .expect("run nexus admin identity-audit as agent");
    assert!(
        !agent_cli.status.success(),
        "agent shell must be refused from running nexus admin identity-audit"
    );

    // 4. Operator CLI `nexus admin identity-audit --json` returns structured live policy & counts.
    let op_out = env.cli_ok(&["admin", "identity-audit", "--json"]);
    let parsed: serde_json::Value = serde_json::from_str(&op_out).unwrap();
    assert_eq!(parsed["policy"]["enforceProcessAncestry"], false);
    assert!(parsed.get("activeSessionKeys").is_some());
    assert!(parsed.get("trackedRootProcesses").is_some());
    assert!(parsed.get("counts").is_some());
}

#[tokio::test]
async fn system_identity_unit_path_unregistered_and_timer_resolution_matrix() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    ProcessIdentityPolicy::log_only().save_atomic(home).unwrap();
    let state = wired_state_in(home).await;

    let path_only_script = home.join("path_only.py");
    let path_only_body = b"#!/usr/bin/env python3\nprint('path-only service')\n";
    fs::write(&path_only_script, path_only_body).unwrap();
    let path_only_sha = sha256_hex(path_only_body);

    let shared_script = home.join("shared_worker.py");
    let shared_body = b"#!/usr/bin/env python3\nprint('shared unit worker')\n";
    fs::write(&shared_script, shared_body).unwrap();
    let shared_sha = sha256_hex(shared_body);

    let unreg_script = home.join("fresh_job.py");
    fs::write(&unreg_script, b"#!/usr/bin/env python3\nprint('unregistered')\n").unwrap();

    let timer_script = home.join("timer_job.py");
    fs::write(&timer_script, b"#!/usr/bin/env python3\nprint('timer job')\n").unwrap();

    let spoof_script = home.join("spoof_unit.py");
    fs::write(&spoof_script, b"#!/usr/bin/env python3\nprint('spoof')\n").unwrap();

    // Register path-only identity (no systemdUnit) and unit-bound identity (unit-a.service).
    let ensure_path = daemon_ipc::handle_request(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "ensure-path-only".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.system.ensure".into(),
                params: json!({
                    "name": "path-only-svc",
                    "fingerprint": { "path": path_only_script.to_str().unwrap(), "sha256": path_only_sha }
                }),
            },
        },
    )
    .await;
    assert!(ensure_path.error.is_none(), "{:?}", ensure_path.error);
    let path_agent_id = ensure_path.result.unwrap()["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    let ensure_unit_a = daemon_ipc::handle_request(
        &state,
        "tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "tok".into(),
            request_id: "ensure-unit-a".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.system.register".into(),
                params: json!({
                    "name": "unit-a-svc",
                    "systemdUnit": "unit-a.service",
                    "fingerprint": { "path": shared_script.to_str().unwrap(), "sha256": shared_sha }
                }),
            },
        },
    )
    .await;
    assert!(ensure_unit_a.error.is_none(), "{:?}", ensure_unit_a.error);
    let unit_a_agent_id = ensure_unit_a.result.unwrap()["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    let ts = nexus_common::now();
    for (sid, aid, name, ck) in [
        ("s_path_only", path_agent_id.as_str(), "path-only-svc", "ck_path_only"),
        ("s_unit_a", unit_a_agent_id.as_str(), "unit-a-svc", "ck_unit_a"),
        ("s_unit_b", "", "unit-b-svc", "ck_unit_b"),
        ("s_unreg", "", "fresh-job", "ck_unreg"),
        ("s_timer", "", "backup-timer", "ck_timer"),
    ] {
        let stored_key = nexus_store::client_key::to_stored(ck);
        let aid_opt: Option<&str> = if aid.is_empty() { None } else { Some(aid) };
        state
            .store
            .conn
            .execute(
                "INSERT INTO sessions (session_id,agent_id,name,agent,kind,tier,project,client_key,created_at) \
                 VALUES (?1,?2,?3,'other','app','system','default',?4,?5)",
                libsql::params![sid, aid_opt, name, stored_key.as_str(), ts],
            )
            .await
            .unwrap();
    }

    let mut probe = FakeProbe::default();
    let add_proc = |probe: &mut FakeProbe, pid: u32, script: &PathBuf, unit: &str| {
        probe.add(
            pid,
            Some(1),
            "python3",
            vec!["/usr/bin/python3".into(), script.to_string_lossy().into_owned()],
            Some(PathBuf::from("/usr/bin/python3")),
            Some(format!("0::/user.slice/user-1000.slice/user@1000.service/app.slice/{unit}")),
            Some(ProcessTtyInfo { tty_nr: 0, pgrp: pid as i32, tpgid: -1 }),
        );
    };
    add_proc(&mut probe, 6001, &path_only_script, "path-only-svc.service");
    add_proc(&mut probe, 6002, &spoof_script, "path-only-svc.service");
    add_proc(&mut probe, 6003, &shared_script, "unit-a.service");
    add_proc(&mut probe, 6004, &shared_script, "unit-b.service");
    add_proc(&mut probe, 6005, &unreg_script, "fresh-job.service");
    add_proc(&mut probe, 6006, &timer_script, "backup.timer");

    let mk_caller = |sid: &str, aid: Option<String>, name: &str, ck: &str| DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(sid.into()),
        agent_id: aid,
        runtime_id: Some(sid.into()),
        client_key: Some(ck.into()),
        kind: Kind::App,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::System,
        device_authority: None,
    };

    let state_ref = &state;
    let probe_ref = &probe;
    let call_whoami = |pid: u32, caller: DaemonIpcCaller, req_id: &str| {
        let req_id = req_id.to_string();
        async move {
            let peer = PeerProvenance::UnixSocket { pid: Some(pid), uid: Some(1000) };
            daemon_ipc::handle_request_with_key_proof(
                state_ref,
                "tok",
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: "tok".into(),
                    request_id: req_id,
                    caller: Some(caller),
                    call: DaemonIpcCall::Query { method: "whoami".into(), params: json!({}) },
                },
                &peer,
                probe_ref,
                "boot-matrix",
                None,
            )
            .await
        }
    };

    // 1. Enforcement OFF: path-only service in unit, spoofed binary, unit-a, unit-b, unregistered,
    //    and timer job all pass without any "revoked or retired" failure.
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::log_only();
    let r_path_off = call_whoami(6001, mk_caller("s_path_only", Some(path_agent_id.clone()), "path-only-svc", "ck_path_only"), "m-path-off").await;
    assert!(r_path_off.error.is_none(), "path-only off failed: {:?}", r_path_off.error);
    let r_spoof_off = call_whoami(6002, mk_caller("s_path_only", Some(path_agent_id.clone()), "path-only-svc", "ck_path_only"), "m-spoof-off").await;
    assert!(r_spoof_off.error.is_none(), "spoof under off policy must not block: {:?}", r_spoof_off.error);
    let r_unit_a = call_whoami(6003, mk_caller("s_unit_a", Some(unit_a_agent_id.clone()), "unit-a-svc", "ck_unit_a"), "m-unit-a").await;
    assert!(r_unit_a.error.is_none(), "unit-a failed: {:?}", r_unit_a.error);
    let r_unit_b = call_whoami(6004, mk_caller("s_unit_b", None, "unit-b-svc", "ck_unit_b"), "m-unit-b").await;
    assert!(r_unit_b.error.is_none(), "unit-b failed: {:?}", r_unit_b.error);
    let r_unreg = call_whoami(6005, mk_caller("s_unreg", None, "fresh-job", "ck_unreg"), "m-unreg").await;
    assert!(r_unreg.error.is_none(), "unregistered service failed: {:?}", r_unreg.error);
    let r_timer = call_whoami(6006, mk_caller("s_timer", None, "backup-timer", "ck_timer"), "m-timer").await;
    assert!(r_timer.error.is_none(), "timer job failed: {:?}", r_timer.error);

    // Distinct units sharing one script must NOT collapse into unit-a's agent id.
    let unit_b_mint = nexus_store::repos::SessionMints::new(&state.store)
        .find_by_session_id("s_unit_b")
        .await
        .unwrap()
        .expect("unit-b auto-registered session mint");
    assert_ne!(
        unit_b_mint.agent_id, unit_a_agent_id,
        "unit-b.service must not collapse into unit-a.service"
    );

    // Path-only identity running inside a unit must NOT spawn a duplicate agent row.
    let path_only_agents = nexus_store::repos::Agents::new(&state.store)
        .list(None, true)
        .await
        .unwrap();
    let matching_path_agents: Vec<_> = path_only_agents
        .iter()
        .filter(|a| {
            a.metadata_json
                .as_deref()
                .is_some_and(|m| m.contains("path_only.py"))
        })
        .collect();
    assert_eq!(
        matching_path_agents.len(),
        1,
        "path-only service inside a unit must not auto-register a duplicate: {matching_path_agents:?}"
    );
    assert_eq!(matching_path_agents[0].agent_id, path_agent_id);
    assert!(
        nexus_store::repos::SessionMints::new(&state.store)
            .find_by_session_id("s_unreg")
            .await
            .unwrap()
            .is_some(),
        "unregistered service inside a unit should auto-register"
    );
    assert!(
        nexus_store::repos::SessionMints::new(&state.store)
            .find_by_session_id("s_timer")
            .await
            .unwrap()
            .is_some(),
        "timer-launched job should auto-register"
    );

    // 2. Enforcement ON: legit path-only and unit-a succeed; spoofed binary is refused.
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy {
        enforce_process_ancestry: true,
        enforce_session_key_proof: true,
        enforce_operator_tty: false,
        enforce_provenance_kind: false,
        ..ProcessIdentityPolicy::log_only()
    };
    let r_path_on = call_whoami(6001, mk_caller("s_path_only", Some(path_agent_id.clone()), "path-only-svc", "ck_path_only"), "m-path-on").await;
    assert!(r_path_on.error.is_none(), "path-only on failed: {:?}", r_path_on.error);
    let r_unit_a_on = call_whoami(6003, mk_caller("s_unit_a", Some(unit_a_agent_id.clone()), "unit-a-svc", "ck_unit_a"), "m-unit-a-on").await;
    assert!(r_unit_a_on.error.is_none(), "unit-a on failed: {:?}", r_unit_a_on.error);
    let r_spoof_on = call_whoami(6002, mk_caller("s_path_only", Some(path_agent_id), "path-only-svc", "ck_path_only"), "m-spoof-on").await;
    let err = r_spoof_on.error.expect("spoofed binary must fail under enforcement");
    assert!(err.message.contains("fingerprint mismatch"), "unexpected error: {err:?}");
}
