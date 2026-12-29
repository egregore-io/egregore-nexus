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
        Some(
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/build-queue.service".into(),
        ),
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
        ..ProcessIdentityPolicy::default()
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
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::default();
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
        Some(
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service"
                .into(),
        ),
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
    env.daemons
        .push(cmd.spawn().expect("spawn real nexus daemon"));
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
