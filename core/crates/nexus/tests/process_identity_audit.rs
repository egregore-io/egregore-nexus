//! T-1241 Slice 1 integration tests:
//! - OS-verified peer provenance extraction (`SO_PEERCRED` / `GetNamedPipeClientProcessId`, exe,
//!   systemd unit/scope, TTY/foreground check, ancestry chain, start ticks)
//! - Daemon-verified sender kind (`human`, `agent`, `system`) independent of wire-supplied fields
//! - Log-only default mode (`auth.identity.would_deny` + `auth.provenance.would_change`): every
//!   T-1225 inventory caller keeps working uninterrupted until individual switches are enabled
//! - Independent per-gap enforce switches (`enforce_process_ancestry`, `enforce_session_key_proof`,
//!   `enforce_operator_tty`, `enforce_provenance_kind`)
//! - Pre-existing T-1234 hard refusals stay enforced with zero regression

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use ed25519_dalek::SigningKey;
use nexus::daemon::process_identity::{IdentityAuditEventKind, ProcessIdentityPolicy};
use nexus::daemon::session_key_proof::sign_with_seed;
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{
    PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::{now, Config, RuntimeProcessIds};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1241-slice1-test-token";
const TEST_BOOT_ID: &str = "boot-t1241-slice1";

struct SyntheticProbe {
    euid: u32,
    procs: HashMap<u32, ProcessSnapshot>,
    exes: HashMap<u32, PathBuf>,
    start_ticks: HashMap<u32, u64>,
    ttys: HashMap<u32, ProcessTtyInfo>,
}

impl SyntheticProbe {
    fn new(euid: u32) -> Self {
        let mut s = Self {
            euid,
            procs: HashMap::new(),
            exes: HashMap::new(),
            start_ticks: HashMap::new(),
            ttys: HashMap::new(),
        };
        s.add_proc(
            1,
            Some(0),
            "systemd",
            vec!["/sbin/init".into()],
            Some("0::/init.scope\n".into()),
            Some("/sbin/init"),
            Some(1),
            None,
        );
        s
    }

    #[allow(clippy::too_many_arguments)]
    fn add_proc(
        &mut self,
        pid: u32,
        ppid: Option<u32>,
        comm: &str,
        cmdline: Vec<String>,
        cgroup_text: Option<String>,
        exe: Option<&str>,
        ticks: Option<u64>,
        tty: Option<ProcessTtyInfo>,
    ) {
        self.procs.insert(
            pid,
            ProcessSnapshot {
                pid,
                ppid,
                comm: Some(comm.to_string()),
                cmdline,
                cgroup_text,
            },
        );
        if let Some(exe) = exe {
            self.exes.insert(pid, PathBuf::from(exe));
        }
        if let Some(ticks) = ticks {
            self.start_ticks.insert(pid, ticks);
        }
        if let Some(tty) = tty {
            self.ttys.insert(pid, tty);
        }
    }
}

impl ProcessProvenanceProbe for SyntheticProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        self.procs
            .get(&pid)
            .cloned()
            .ok_or_else(|| format!("missing pid {pid}"))
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        self.exes.get(&pid).cloned()
    }

    fn process_start_ticks(&self, pid: u32) -> Option<u64> {
        self.start_ticks.get(&pid).copied()
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        self.ttys.get(&pid).copied()
    }
}

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    // Ensure clean log-only policy regardless of host environment.
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::log_only();
    state
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Operator User".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn agent_caller(name: &str, agent_id: &str, session_id: &str, client_key: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        client_key: Some(client_key.into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn query_req(id: &str, caller: DaemonIpcCaller, method: &str, params: serde_json::Value) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

async fn seed_agent_session(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    name: &str,
    client_key: &str,
    runtime_pid: Option<(u32, Option<u64>, bool)>,
) {
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("codex".into()),
            kind: "local.agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some(client_key.into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: runtime_pid.map(|_| "pty".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
    if let Some((pid, start_ticks, active)) = runtime_pid {
        AgentRuntimes::new(&state.store)
            .create(NewAgentRuntime {
                runtime_id: session_id.into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                cwd: Some("/tmp".into()),
                transport: Some("pty".into()),
                presence: None,
                active,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&state.store)
            .set_process_ids(
                session_id,
                RuntimeProcessIds {
                    os_pid: pid,
                    os_pgid: pid,
                },
            )
            .await
            .unwrap();
        if !active {
            AgentRuntimes::new(&state.store)
                .stop(session_id)
                .await
                .unwrap();
        }
        if let Some(ticks) = start_ticks {
            state
                .session_key_proofs
                .record_root_process(session_id, pid, Some(ticks));
        }
    }
}

#[tokio::test]
async fn default_policy_is_log_only_and_preserves_all_inventory_callers() {
    let state = test_state().await;
    let default_policy = *state.process_identity_policy.read().unwrap();
    assert_eq!(default_policy, ProcessIdentityPolicy::log_only());

    // Register `build-queue` as an env-key service (from T-1225 inventory, no spawned runtime).
    seed_agent_session(
        &state,
        "a_build_queue",
        "s_build_queue",
        "build-queue",
        "ck_build_queue_inventory",
        None,
    )
    .await;

    let mut probe = SyntheticProbe::new(1000);
    // 1. Systemd user timer/service (`triage-review-check-reminder.service`) falling through as operator.
    probe.add_proc(
        201,
        Some(1),
        "nexus",
        vec!["nexus".into(), "whoami".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/triage-review-check-reminder.service\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(1001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 201, tpgid: -1 }),
    );
    // 2. Non-TTY background script (`notify-install.sh`) calling `nexus` without systemd service.
    probe.add_proc(
        202,
        Some(1),
        "notify-install.sh",
        vec!["/bin/bash".into(), "/home/operator/.local/state/tools/notify-install.sh".into()],
        Some("0::/user.slice/user-1000.slice/session-2.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(1002),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 202, tpgid: -1 }),
    );
    // 3. Systemd env-key service (`build-queue.service`) using bare NEXUS_CLIENT_KEY without Ed25519 proof.
    probe.add_proc(
        203,
        Some(1),
        "python3",
        vec!["python3".into(), "/home/operator/bin/build-queue".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/build-queue.service\n".into()),
        Some("/usr/bin/python3.12"),
        Some(1003),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 203, tpgid: -1 }),
    );
    // 4. Owner in his own interactive foreground terminal (kitty .scope -> interactive bash -> nexus).
    probe.add_proc(
        200,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(1000),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 200, tpgid: 204 }),
    );
    probe.add_proc(
        204,
        Some(200),
        "nexus",
        vec!["nexus".into(), "whoami".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(1004),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 204, tpgid: 204 }),
    );

    // Every single T-1225 inventory caller MUST SUCCEED in default log-only mode!
    let r_systemd = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-systemd", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(201), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_systemd.error.is_none(), "systemd service must keep working in log-only: {r_systemd:?}");

    let r_script = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-script", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(202), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_script.error.is_none(), "non-TTY script must keep working in log-only: {r_script:?}");

    let r_bq = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-bq",
            agent_caller("build-queue", "a_build_queue", "s_build_queue", "ck_build_queue_inventory"),
            "whoami",
            json!({}),
        ),
        &PeerProvenance::UnixSocket { pid: Some(203), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_bq.error.is_none(), "build-queue bare NEXUS_CLIENT_KEY must keep working in log-only: {r_bq:?}");

    let counts_before_operator = state.process_identity_auditor.snapshot(100).counts;

    // Owner in interactive foreground terminal: ALLOWED with ZERO new audit events!
    let r_operator = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-owner", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(204), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_operator.error.is_none(), "interactive operator must succeed: {r_operator:?}");

    let snap = state.process_identity_auditor.snapshot(100);
    assert_eq!(snap.counts, counts_before_operator, "interactive foreground operator must emit zero would_deny / provenance events");
    assert_eq!(snap.counts.denied, 0);
    assert_eq!(snap.counts.provenance_enforced, 0);
    assert_eq!(snap.counts.would_deny, 3, "expected 3 would_deny events (systemd, non-TTY script, bare env-key service)");
    assert_eq!(snap.counts.provenance_would_change, 3, "expected 3 provenance_would_change events");

    assert!(snap.events.iter().any(|e| {
        e.event_kind == IdentityAuditEventKind::WouldDeny
            && e.gap == "operator_tty"
            && e.reason == "systemd_unit_operator_fallback"
            && e.peer.systemd_unit.as_deref() == Some("triage-review-check-reminder.service")
    }));
    assert!(snap.events.iter().any(|e| {
        e.event_kind == IdentityAuditEventKind::WouldDeny
            && e.gap == "operator_tty"
            && e.reason == "no_controlling_tty"
            && e.peer.pid == Some(202)
    }));
    assert!(snap.events.iter().any(|e| {
        e.event_kind == IdentityAuditEventKind::WouldDeny
            && e.gap == "session_key_proof"
            && e.reason == "bare_client_key_without_session_proof"
            && e.peer.systemd_unit.as_deref() == Some("build-queue.service")
    }));

    // Verify `local.auth.identity_audit` succeeds for interactive operator and denies agents.
    let audit_ok = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-audit-op", local_operator_caller(), "local.auth.identity_audit", json!({"limit": 50})),
        &PeerProvenance::UnixSocket { pid: Some(204), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(audit_ok.error.is_none(), "operator must read identity audit: {audit_ok:?}");
    let audit_val = audit_ok.result.unwrap();
    assert_eq!(audit_val["counts"]["wouldDeny"], 3);
    assert_eq!(audit_val["policy"]["enforceProcessAncestry"], false);

    let audit_denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-audit-agent",
            agent_caller("build-queue", "a_build_queue", "s_build_queue", "ck_build_queue_inventory"),
            "local.auth.identity_audit",
            json!({}),
        ),
        &PeerProvenance::UnixSocket { pid: Some(203), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        audit_denied.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "agents must be forbidden from reading local.auth.identity_audit"
    );
}

#[tokio::test]
async fn process_ancestry_gaps_log_only_by_default_and_fail_closed_when_switch_enabled() {
    let state = test_state().await;
    // Seed 3 managed runtimes:
    // 1. Live root pid 500 with expected start_ticks 9000 (will be reused as 9999)
    seed_agent_session(&state, "a_reused", "s_reused", "reused", "ck_reused", Some((500, Some(9000), true))).await;
    // 2. Dead root pid 600 (absent from probe)
    seed_agent_session(&state, "a_dead", "s_dead", "dead", "ck_dead", Some((600, Some(8000), true))).await;
    // 3. Stopped runtime
    seed_agent_session(&state, "a_stopped", "s_stopped", "stopped", "ck_stopped", Some((700, Some(7000), false))).await;
    // 4. Live non-reused root pid 800 (pre-existing T-1234 NotDescendant test)
    seed_agent_session(&state, "a_live", "s_live", "live", "ck_live", Some((800, Some(8888), true))).await;

    let mut probe = SyntheticProbe::new(1000);
    // PID 500 was reused with start_ticks 9999 != 9000
    probe.add_proc(500, Some(1), "bash", vec!["bash".into()], None, Some("/bin/bash"), Some(9999), None);
    probe.add_proc(501, Some(500), "nexus", vec!["nexus".into()], None, Some("/usr/local/bin/nexus"), Some(10000), None);
    // Unrelated attacker PID 900
    probe.add_proc(900, Some(1), "bash", vec!["bash".into()], None, Some("/bin/bash"), Some(5555), None);
    // Genuine live root PID 800
    probe.add_proc(
        800,
        Some(1),
        "codex",
        vec!["codex".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-pty-live-800-1.scope\n".into()),
        Some("/usr/bin/codex"),
        Some(8888),
        None,
    );

    // Pre-existing T-1234: unrelated peer 900 presenting live root 800's key MUST STILL BE DENIED even when switches=false!
    let denied_case = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-t1234", agent_caller("live", "a_live", "s_live", "ck_live"), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(900), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(denied_case.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // Pre-existing T-1234: managed agent scope calling as local-operator MUST STILL BE DENIED!
    let scope_denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-scope", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(800), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(scope_denied.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // New T-1241 gaps (reused PID, dead root, stopped runtime) -> ALLOWED in default log-only mode!
    for (req_id, caller, prov) in [
        ("req-reused-log", agent_caller("reused", "a_reused", "s_reused", "ck_reused"), PeerProvenance::UnixSocket { pid: Some(501), uid: Some(1000) }),
        ("req-dead-log", agent_caller("dead", "a_dead", "s_dead", "ck_dead"), PeerProvenance::UnixSocket { pid: Some(900), uid: Some(1000) }),
        ("req-stopped-log", agent_caller("stopped", "a_stopped", "s_stopped", "ck_stopped"), PeerProvenance::UnixSocket { pid: Some(900), uid: Some(1000) }),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(req_id, caller, "whoami", json!({})),
            &prov,
            &probe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert!(resp.error.is_none(), "{req_id} must be allowed in log-only mode: {resp:?}");
    }

    // Foreign-process Windows named pipe caller is refused immediately, matching UnixSocket.
    let win_foreign = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-win-foreign",
            agent_caller("live", "a_live", "s_live", "ck_live"),
            "whoami",
            json!({}),
        ),
        &PeerProvenance::WindowsNamedPipe { pid: Some(900) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        win_foreign.error.as_ref().map(|e| e.code),
        Some(codes::UNAUTHORIZED),
        "foreign Windows named pipe caller must be refused even in log-only mode"
    );

    // Flip ONLY `enforce_process_ancestry = true`: all 4 new T-1241 ancestry gaps MUST now fail closed!
    state.process_identity_policy.write().unwrap().enforce_process_ancestry = true;
    for (req_id, caller, prov) in [
        ("req-reused-enf", agent_caller("reused", "a_reused", "s_reused", "ck_reused"), PeerProvenance::UnixSocket { pid: Some(501), uid: Some(1000) }),
        ("req-dead-enf", agent_caller("dead", "a_dead", "s_dead", "ck_dead"), PeerProvenance::UnixSocket { pid: Some(900), uid: Some(1000) }),
        ("req-stopped-enf", agent_caller("stopped", "a_stopped", "s_stopped", "ck_stopped"), PeerProvenance::UnixSocket { pid: Some(900), uid: Some(1000) }),
        ("req-win-enf", agent_caller("live", "a_live", "s_live", "ck_live"), PeerProvenance::WindowsNamedPipe { pid: Some(900) }),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(req_id, caller, "whoami", json!({})),
            &prov,
            &probe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::UNAUTHORIZED),
            "{req_id} must be denied when enforce_process_ancestry=true"
        );
    }
}

#[tokio::test]
async fn session_key_proof_switch_enforces_ed25519_proof_and_allows_gateway_forwarder() {
    let state = test_state().await;
    seed_agent_session(&state, "a_agent", "s_agent", "kernel", "ck_agent_proof", Some((400, Some(4000), true))).await;
    let seed = [42u8; 32];
    let signing_key = SigningKey::from_bytes(&seed);
    state
        .session_key_proofs
        .register_verifying_key("s_agent", "ck_agent_proof", signing_key.verifying_key());

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        400,
        Some(1),
        "codex",
        vec!["codex".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-pty-kernel-400-1.scope\n".into()),
        Some("/usr/bin/codex"),
        Some(4000),
        None,
    );
    probe.add_proc(
        401,
        Some(400),
        "nexus",
        vec!["nexus".into(), "whoami".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-pty-kernel-400-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(4001),
        None,
    );
    probe.add_proc(
        450,
        Some(1),
        "node",
        vec!["node".into(), "headless.mjs".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n".into()),
        Some("/usr/bin/node"),
        Some(4500),
        None,
    );

    let caller = agent_caller("kernel", "a_agent", "s_agent", "ck_agent_proof");

    // 1. Default log-only: bare key allowed, logs would_deny (key_proof_missing).
    let bare_log = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-bare-log", caller.clone(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(bare_log.error.is_none());

    // 2. Flip enforce_session_key_proof = true.
    state.process_identity_policy.write().unwrap().enforce_session_key_proof = true;

    // Bare key now DENIED.
    let bare_enf = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-bare-enf", caller.clone(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(bare_enf.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // Valid Ed25519 proof ALLOWED.
    let valid_proof = sign_with_seed(&seed, "req-signed-1", TEST_BOOT_ID, "ck_agent_proof", now());
    let signed_ok = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-signed-1", caller.clone(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&valid_proof),
    )
    .await;
    assert!(signed_ok.error.is_none(), "valid Ed25519 proof must pass: {signed_ok:?}");

    // Replay of exact same request_id + proof DENIED.
    let replayed = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-signed-1", caller.clone(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&valid_proof),
    )
    .await;
    assert_eq!(replayed.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // A service name alone does not establish an installed Gateway on Linux.
    let gw_fwd = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-gw-fwd", caller, "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(450), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    #[cfg(target_os = "linux")]
    assert!(gw_fwd.error.is_some());
    #[cfg(not(target_os = "linux"))]
    assert!(gw_fwd.error.is_none(), "verified Gateway forwarder must remain allowed: {gw_fwd:?}");
}

#[tokio::test]
async fn operator_tty_and_provenance_kind_switches_isolate_cleanly() {
    let state = test_state().await;
    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        301,
        Some(1),
        "pm-notice",
        vec!["python3".into(), "pm-notice.py".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/pm-notice.service\n".into()),
        Some("/usr/bin/python3"),
        Some(3001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 301, tpgid: -1 }),
    );
    probe.add_proc(
        300,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-999.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(3000),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 300, tpgid: 302 }),
    );
    probe.add_proc(
        302,
        Some(300),
        "nexus",
        vec!["nexus".into(), "whoami".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-999.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(3002),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 302, tpgid: 302 }),
    );

    // 1. Flip ONLY enforce_operator_tty = true: pm-notice.service blocked, Owner's TTY still passes.
    state.process_identity_policy.write().unwrap().enforce_operator_tty = true;
    let pm_denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-pm-tty", local_operator_caller(), "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(301), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(pm_denied.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    let operator_ok = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-owner-tty", local_operator_caller(), "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(302), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(operator_ok.error.is_none());

    // 2. Flip ONLY enforce_provenance_kind = true (enforce_operator_tty = false):
    // pm-notice.service claims Kind::Human on the wire, daemon stamps Kind::System from OS proof ->
    // `is_local_operator` no longer matches, so operator-only `local.auth.identity_audit` returns FORBIDDEN!
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_operator_tty = false;
        p.enforce_provenance_kind = true;
    }
    let pm_stamped = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-pm-prov", local_operator_caller(), "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(301), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        pm_stamped.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "enforcing daemon-stamped Kind::System must revoke wire-claimed local-operator privilege"
    );

    let snap = state.process_identity_auditor.snapshot(50);
    assert!(snap.events.iter().any(|e| {
        e.event_kind == IdentityAuditEventKind::ProvenanceEnforced
            && e.claimed_kind.as_deref() == Some("human")
            && e.verified_kind == "system"
            && e.peer.systemd_unit.as_deref() == Some("pm-notice.service")
    }));
}

#[tokio::test]
async fn plugin_db_storage_rpcs_skip_bus_provenance_audit_and_downgrade() {
    let state = test_state().await;
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_operator_tty = true;
        p.enforce_provenance_kind = true;
    }

    let mut probe = SyntheticProbe::new(1000);
    // Simulate `nexus-gateway --migrate-only` before `gateway.json` exists (no TTY, no systemd cgroup).
    probe.add_proc(
        401,
        Some(1),
        "node",
        vec!["node".into(), "nexus-gateway.mjs".into(), "--migrate-only".into()],
        Some("0::/\n".into()),
        Some("/usr/bin/node"),
        Some(4001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 401, tpgid: -1 }),
    );

    let gw_caller = DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        session_id: Some("gateway-service".into()),
        runtime_id: Some("gateway-service".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: Some("gateway".into()),
        principal_id: Some("gateway".into()),
        tier: Tier::Admin,
        device_authority: None,
    };

    // Calling `plugin.db.execute` must reach the plugin-token check (NOT fail operator-TTY or
    // emit `auth.provenance.would_change` / `ProvenanceEnforced` audit events).
    let resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-gw-migrate-db",
            gw_caller.clone(),
            "plugin.db.execute",
            json!({ "sql": "SELECT 1", "params": [] }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    // Fails inside plugin_db handler for missing `nx_plg_*` token, never at process_identity gate.
    assert!(
        resp.error
            .as_ref()
            .is_some_and(|e| e.message.contains("plugin") || e.code == codes::UNAUTHORIZED),
        "unexpected plugin.db.execute response: {resp:?}"
    );
    let snap = state.process_identity_auditor.snapshot(50);
    assert!(
        snap.events.is_empty(),
        "plugin.db.* storage RPC must not emit bus provenance or operator-TTY audit events: {:?}",
        snap.events
    );

    // Non-plugin.db calls from the same unverified peer still emit provenance enforcement events.
    let _other = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-gw-other", gw_caller, "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(401), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let snap_after = state.process_identity_auditor.snapshot(50);
    assert!(
        !snap_after.events.is_empty(),
        "non-plugin.db calls from unverified peer must still trigger provenance audit"
    );
}

#[tokio::test]
async fn owner_user_services_auto_register_mint_and_flag_script_change_in_health() {
    let state = test_state().await;
    let dir = tempfile::tempdir().unwrap();
    let relay_script = dir.path().join("demo-relay.py");
    let timer_script = dir.path().join("demo-timer.py");
    let watch_script = dir.path().join("demo-watch.py");
    std::fs::write(&relay_script, b"#!/usr/bin/env python3\n# relay listener\n").unwrap();
    std::fs::write(&timer_script, b"#!/usr/bin/env python3\n# timer sender\n").unwrap();
    std::fs::write(&watch_script, b"#!/usr/bin/env python3\n# watch v1\n").unwrap();

    // Seed a listening relay session with kind='app' and a client key prior to auto-registration.
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_demo_relay".into(),
            project: "default".into(),
            name: Some("demo-relay".into()),
            default_harness: Some("other".into()),
            role: Some("system".into()),
            tier: Some("member".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_demo_relay".into()),
            name: Some("demo-relay".into()),
            agent: Some("demo-relay".into()),
            kind: "app".into(),
            role: Some("system".into()),
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_demo_relay".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_demo_relay".into()), "a_demo_relay")
        .await
        .unwrap();

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        501,
        Some(1),
        "python3",
        vec!["python3".into(), relay_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/demo-relay.service\n".into()),
        Some("/usr/bin/python3"),
        Some(5001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 501, tpgid: -1 }),
    );
    probe.add_proc(
        502,
        Some(1),
        "python3",
        vec!["python3".into(), timer_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/demo-timer.service\n".into()),
        Some("/usr/bin/python3"),
        Some(5002),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 502, tpgid: -1 }),
    );
    probe.add_proc(
        503,
        Some(1),
        "python3",
        vec!["python3".into(), watch_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/demo-watch.service\n".into()),
        Some("/usr/bin/python3"),
        Some(5003),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 503, tpgid: -1 }),
    );
    probe.add_proc(
        510,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(5010),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 510, tpgid: 511 }),
    );
    probe.add_proc(
        511,
        Some(510),
        "nexus",
        vec!["nexus".into(), "admin".into(), "audit".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(5011),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 511, tpgid: 511 }),
    );

    // Isolate the request from boot reconciliation, then run that sweep explicitly.
    state.wait_initial_presence_ready().await.unwrap();
    let mints = nexus_store::repos::SessionMints::new(&state.store);
    assert!(mints.find_by_session_id("s_demo_relay").await.unwrap().is_none());
    let relay_session = Sessions::new(&state.store)
        .find_by_client_key_any_project("ck_demo_relay")
        .await
        .unwrap()
        .expect("demo-relay session lookup");
    assert_eq!(relay_session.kind, "local.app");
    assert_eq!(relay_session.agent_id.as_deref(), Some("a_demo_relay"));
    let r_relay = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-demo-relay",
            agent_caller("demo-relay", "a_demo_relay", "s_demo_relay", "ck_demo_relay"),
            "whoami",
            json!({}),
        ),
        &PeerProvenance::UnixSocket { pid: Some(501), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_relay.error.is_none(), "relay must succeed in log-only: {r_relay:?}");

    let service = Agents::new(&state.store)
        .list(None, true)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.metadata_json.as_deref().is_some_and(|m| m.contains("demo-relay.service")))
        .expect("registered relay");
    assert_ne!(service.agent_id, "a_demo_relay");
    for reconcile in [false, true] {
        if reconcile {
            state.reconcile_missing_service_mints().await.unwrap();
        }
        let persisted = Sessions::new(&state.store)
            .find_by_client_key_any_project("ck_demo_relay")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.session_id, relay_session.session_id);
        assert_eq!(persisted.agent_id, relay_session.agent_id);
        assert!(mints.find_by_session_id("s_demo_relay").await.unwrap().is_none());
        let head = mints.get_head(&service.agent_id).await.unwrap();
        let synthetic = mints.find_by_session_id(&format!("sys:{}", service.agent_id)).await.unwrap();
        assert!(head.is_none(), "unexpected service mint after reconciliation={reconcile}, synthetic={}", synthetic.is_some());
    }

    // 2. Timer sending as operator fallback auto-registers and gets a signed mint.
    let r_timer = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-demo-timer", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(502), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_timer.error.is_none(), "timer must succeed in log-only: {r_timer:?}");

    // 3. Watch service registers cleanly, then its script changes on disk; keeps working while
    //    enforcement is off and shows contentChanged=true in health.
    let r_watch_1 = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-demo-watch-1", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(503), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_watch_1.error.is_none(), "watch initial call must succeed: {r_watch_1:?}");

    std::fs::write(&watch_script, b"#!/usr/bin/env python3\n# watch modified\n").unwrap();
    let r_watch_2 = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-demo-watch-2", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(503), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_watch_2.error.is_none(), "changed script must keep working while enforcement is off: {r_watch_2:?}");

    // Inspect health output as interactive foreground operator.
    let audit = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-demo-health", local_operator_caller(), "local.auth.identity_audit", json!({"limit": 50})),
        &PeerProvenance::UnixSocket { pid: Some(511), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(audit.error.is_none(), "health must succeed: {audit:?}");
    let audit_val = audit.result.unwrap();
    let services = audit_val["registeredServices"]
        .as_array()
        .cloned()
        .expect("registeredServices array");
    let relay_creds = nexus::operator_provenance::extract_peer_credentials(
        &PeerProvenance::UnixSocket { pid: Some(501), uid: Some(1000) },
        &probe,
    );
    let find_unit = |unit: &str| {
        services
            .iter()
            .find(|s| s["systemdUnit"].as_str() == Some(unit))
            .unwrap_or_else(|| {
                panic!(
                    "missing {unit} in registeredServices: {services:?}; relay_creds={relay_creds:?}; r_relay={r_relay:?}; events={:?}",
                    audit_val["events"]
                )
            })
    };
    let relay = find_unit("demo-relay.service");
    let timer = find_unit("demo-timer.service");
    let watch = find_unit("demo-watch.service");
    assert_eq!(relay["registrationMode"], "auto");
    assert_eq!(
        relay["hasSignedMint"], false,
        "a session already bound to a_demo_relay keeps its owner and auto-registration must not hijack its session mint"
    );
    assert_eq!(relay["contentChanged"], false);
    assert_eq!(timer["registrationMode"], "auto");
    assert_eq!(timer["hasSignedMint"], true);
    assert_eq!(timer["contentChanged"], false);
    assert_eq!(watch["registrationMode"], "auto");
    assert_eq!(watch["hasSignedMint"], true);
    assert_eq!(watch["contentChanged"], true);
}

#[tokio::test]
async fn two_distinct_units_sharing_one_script_get_separate_identities_and_locked_mint_reconciles() {
    let mut state = test_state().await;
    let dir = tempfile::tempdir().unwrap();
    let shared_script = dir.path().join("shared-worker.py");
    std::fs::write(&shared_script, b"#!/usr/bin/env python3\n# shared worker\n").unwrap();

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        601,
        Some(1),
        "python3",
        vec!["python3".into(), shared_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/shared-alpha.service\n".into()),
        Some("/usr/bin/python3"),
        Some(6001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 601, tpgid: -1 }),
    );
    probe.add_proc(
        602,
        Some(1),
        "python3",
        vec!["python3".into(), shared_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/shared-beta.service\n".into()),
        Some("/usr/bin/python3"),
        Some(6002),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 602, tpgid: -1 }),
    );
    probe.add_proc(
        610,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(6010),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 610, tpgid: 611 }),
    );
    probe.add_proc(
        611,
        Some(610),
        "nexus",
        vec!["nexus".into(), "admin".into(), "audit".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(6011),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 611, tpgid: 611 }),
    );

    // Locked first call for shared-alpha registers it without a mint; unlock reconciles it.
    struct LockedBackend;
    impl nexus_common::secret_store::SecretBackend for LockedBackend {
        fn probe_lock_state(&self) -> nexus_common::secret_store::KeyringLockState {
            nexus_common::secret_store::KeyringLockState::Locked { reason: "locked".into() }
        }
        fn get(&self, _: &str, _: &str) -> Result<Option<String>, nexus_common::secret_store::SecretStoreError> {
            panic!("must not call get while locked")
        }
        fn set(&self, _: &str, _: &str, _: &str) -> Result<(), nexus_common::secret_store::SecretStoreError> {
            panic!("must not call set while locked")
        }
        fn delete(&self, _: &str, _: &str) -> Result<(), nexus_common::secret_store::SecretStoreError> {
            panic!("must not call delete while locked")
        }
    }
    let locked_svc = Arc::new(nexus::daemon::session_mint::SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(LockedBackend),
    ));
    let _ = locked_svc.refresh_owner_key_state(&state.store, true).await.unwrap();
    state.session_mints = locked_svc;

    let r_alpha = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-alpha", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_alpha.error.is_none());

    // Second unit sharing the exact same script gets its own separate identity.
    state.session_mints = Arc::new(nexus::daemon::session_mint::SessionMintService::in_memory());
    let r_beta = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-beta", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(602), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(r_beta.error.is_none());

    // Reconcile missing service mint after unlock -> shared-alpha gets minted.
    assert_eq!(state.reconcile_missing_service_mints().await.unwrap(), 1);

    let audit = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-shared-health", local_operator_caller(), "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(611), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let services = audit.result.unwrap()["registeredServices"]
        .as_array()
        .cloned()
        .unwrap();
    let alpha = services.iter().find(|s| s["systemdUnit"] == "shared-alpha.service").unwrap();
    let beta = services.iter().find(|s| s["systemdUnit"] == "shared-beta.service").unwrap();
    assert_ne!(alpha["agentId"], beta["agentId"], "distinct units sharing a script must have separate identities");
    assert_eq!(alpha["hasSignedMint"], true);
    assert_eq!(beta["hasSignedMint"], true);
}

#[tokio::test]
async fn same_unit_with_different_script_paths_stays_isolated() {
    let state = test_state().await;
    let dir = tempfile::tempdir().unwrap();
    let script_a = dir.path().join("entry-a.py");
    let script_b = dir.path().join("entry-b.py");
    std::fs::write(&script_a, b"#!/usr/bin/env python3\n# entry a\n").unwrap();
    std::fs::write(&script_b, b"#!/usr/bin/env python3\n# entry b\n").unwrap();

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        701,
        Some(1),
        "python3",
        vec!["python3".into(), script_a.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/combo.service\n".into()),
        Some("/usr/bin/python3"),
        Some(7001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 701, tpgid: -1 }),
    );
    probe.add_proc(
        702,
        Some(1),
        "python3",
        vec!["python3".into(), script_b.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/combo.service\n".into()),
        Some("/usr/bin/python3"),
        Some(7002),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 702, tpgid: -1 }),
    );
    probe.add_proc(
        710,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(7010),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 710, tpgid: 711 }),
    );
    probe.add_proc(
        711,
        Some(710),
        "nexus",
        vec!["nexus".into(), "admin".into(), "audit".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(7011),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 711, tpgid: 711 }),
    );

    let ra = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-combo-a", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(701), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let rb = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-combo-b", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(702), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(ra.error.is_none() && rb.error.is_none());

    let audit = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-combo-health", local_operator_caller(), "local.auth.identity_audit", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(711), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let combo: Vec<_> = audit.result.unwrap()["registeredServices"]
        .as_array()
        .cloned()
        .unwrap()
        .into_iter()
        .filter(|s| s["systemdUnit"] == "combo.service")
        .collect();
    assert_eq!(combo.len(), 2, "same unit with different script paths must stay separate: {combo:?}");
    assert_ne!(combo[0]["agentId"], combo[1]["agentId"]);
}

#[tokio::test]
async fn registered_service_resolves_before_operator_tty_check() {
    let tmp = tempfile::tempdir().unwrap();
    let script_path = tmp.path().join("registered_svc.py");
    std::fs::write(&script_path, "#!/usr/bin/env python3\nprint('ok')\n").unwrap();
    let script_canon = std::fs::canonicalize(&script_path).unwrap();
    let script_sha = nexus::operator_provenance::compute_file_sha256(&script_canon).unwrap();

    let state = test_state().await;
    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        801,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(8001),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 801, tpgid: 802 }),
    );
    probe.add_proc(
        802,
        Some(801),
        "nexus",
        vec!["nexus".into(), "admin".into(), "scripts".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-terminal.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(8002),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 802, tpgid: 802 }),
    );
    probe.add_proc(
        803,
        Some(1),
        "python3",
        vec!["python3".into(), script_canon.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/registered-svc.service\n".into()),
        Some("/usr/bin/python3"),
        Some(8003),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 803, tpgid: -1 }),
    );

    let reg = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-reg-svc",
            local_operator_caller(),
            "local.system.register",
            json!({
                "name": "registered-svc",
                "systemdUnit": "registered-svc.service",
                "fingerprint": {
                    "path": script_canon.to_string_lossy(),
                    "sha256": script_sha,
                },
            }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(802), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg.error.is_none(), "register service failed: {reg:?}");

    let svc_peer = PeerProvenance::UnixSocket { pid: Some(803), uid: Some(1000) };

    // 1. Report-only soak (both switches off): registered service produces zero operator_tty events.
    let soak_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-svc-soak", local_operator_caller(), "whoami", json!({})),
        &svc_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(soak_resp.error.is_none(), "soak whoami failed: {soak_resp:?}");
    let snap = state.process_identity_auditor.snapshot(100);
    assert!(
        snap.events.iter().all(|e| !(e.gap == "operator_tty" && e.peer.pid == Some(803))),
        "registered service must not log operator_tty would_deny: {:?}",
        snap.events
    );

    // 2. enforce_operator_tty = true alone (without enforce_script_identity): fails closed.
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_operator_tty = true;
        p.enforce_script_identity = false;
    }
    let denied_alone = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-svc-tty-only", local_operator_caller(), "whoami", json!({})),
        &svc_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(denied_alone.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 3. Both switches on: resolves to registered system identity before operator_tty and succeeds.
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_operator_tty = true;
        p.enforce_script_identity = true;
    }
    let enforced_ok = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-svc-both", local_operator_caller(), "whoami", json!({})),
        &svc_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(enforced_ok.error.is_none(), "registered service must pass when both switches are on: {enforced_ok:?}");
    let who = enforced_ok.result.unwrap();
    assert_eq!(who["name"], "registered-svc");
    assert_eq!(who["tier"], "system");
}

#[tokio::test]
async fn gateway_service_capability_token_preserves_app_kind_under_enforced_provenance() {
    let state = test_state().await;
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_provenance_kind = true;
        p.enforce_operator_tty = true;
        p.enforce_script_identity = true;
    }

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        901,
        Some(1),
        "node",
        vec!["node".into(), "gateway-serve.mjs".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n".into()),
        Some("/usr/bin/node"),
        Some(9001),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 901, tpgid: -1 }),
    );
    probe.add_proc(
        902,
        Some(1),
        "node",
        vec!["node".into(), "gateway-serve.mjs".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-acp-worker-1.scope\n".into()),
        Some("/usr/bin/node"),
        Some(9002),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 902, tpgid: -1 }),
    );
    probe.add_proc(
        903,
        Some(1),
        "node",
        vec!["node".into(), "other.mjs".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/other-app.service\n".into()),
        Some("/usr/bin/node"),
        Some(9003),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 903, tpgid: -1 }),
    );
    probe.add_proc(
        904,
        Some(1),
        "node",
        vec!["node".into(), "spoof.mjs".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/fake-nexus-gateway.service.scope\n".into()),
        Some("/usr/bin/node"),
        Some(9004),
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 904, tpgid: -1 }),
    );

    let gw_caller = DaemonIpcCaller {
        name: Some("gateway".into()),
        project: "default".into(),
        session_id: Some(daemon_ipc::GATEWAY_SERVICE_SESSION_ID.into()),
        runtime_id: Some(daemon_ipc::GATEWAY_SERVICE_SESSION_ID.into()),
        agent_id: None,
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };

    // 1. Daemon-verified exact `nexus-gateway.service` peer succeeds on `plugin.db.capability_token`
    //    probe and returns the expected structured status when no gateway plugin is active yet.
    let gw_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-gw-cap",
            gw_caller.clone(),
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote", "probe": true, "waitMs": 0 }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(901), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    #[cfg(target_os = "linux")]
    assert!(gw_resp.error.is_some(), "missing installed entrypoint must refuse");
    #[cfg(not(target_os = "linux"))]
    {
        assert!(gw_resp.error.is_none(), "verified gateway service probe must succeed: {gw_resp:?}");
        let gw_result = gw_resp.result.expect("probe result");
        assert_eq!(gw_result["status"], "migrating");
        assert_eq!(gw_result["pluginId"], "gateway");
        assert_eq!(gw_result["migrationCompleted"], false);
    }

    // 2. Managed agent scope claiming `gateway-service` is strictly refused.
    let agent_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-agent-cap",
            gw_caller.clone(),
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote", "probe": true, "waitMs": 0 }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(902), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(agent_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 3. Unverified non-agent `.service` claiming `gateway-service` is strictly refused.
    let other_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-other-cap",
            gw_caller.clone(),
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote", "probe": true, "waitMs": 0 }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(903), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(other_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));
    assert!(
        other_resp
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("requires strict local operator or local service provenance")),
        "unverified service must be refused for capability_token: {other_resp:?}"
    );

    // 4. Spoofed `fake-nexus-gateway.service.scope` cgroup is strictly refused by exact segment match.
    let spoof_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "req-spoof-cap",
            gw_caller.clone(),
            "plugin.db.capability_token",
            json!({ "capability": "gateway.remote", "probe": true, "waitMs": 0 }),
        ),
        &PeerProvenance::UnixSocket { pid: Some(904), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(spoof_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 5. Unrelated method from unverified service records enforced provenance rewriting in audit.
    let _who_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-other-who", gw_caller, "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(903), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let snap = state.process_identity_auditor.snapshot(100);
    assert!(
        snap.events.iter().any(|e| {
            e.event_kind == IdentityAuditEventKind::ProvenanceEnforced
                && e.method == "whoami"
                && e.peer.pid == Some(903)
                && e.enforced
        }),
        "expected ProvenanceEnforced audit event for unverified service whoami: {:?}",
        snap.events
    );
}

#[tokio::test]
async fn standalone_gateway_bootstrap_requires_enabled_privileged_sha_verified_entrypoint() {
    let dir = tempfile::tempdir().unwrap();
    let nexus_home = dir.path().to_path_buf();
    let install_dir = nexus_home.join("plugins").join("gateway");
    let scripts_dir = install_dir.join("scripts");
    std::fs::create_dir_all(&scripts_dir).unwrap();
    let gw_script = scripts_dir.join("nexus-gateway.mjs");
    let gw_body = b"// verified gateway entrypoint\n";
    std::fs::write(&gw_script, gw_body).unwrap();
    let expected_sha =
        nexus::operator_provenance::compute_file_sha256(&gw_script).expect("hash gateway script");

    // Copy with identical bytes outside plugins/gateway (must be refused).
    let decoy_script = dir.path().join("decoy-gateway.mjs");
    std::fs::write(&decoy_script, gw_body).unwrap();

    let registry_path = nexus::cli::plugin_registry::registry_path(&nexus_home);
    std::fs::create_dir_all(registry_path.parent().unwrap()).unwrap();
    let write_registry = |state: &str, tier: &str, file_sha: &str| {
        let reg = json!({
            "schemaVersion": 1,
            "plugins": {
                "gateway": {
                    "id": "gateway",
                    "state": state,
                    "installDir": install_dir.to_string_lossy(),
                    "stateDir": "gateway-plugin",
                    "installedAt": 1,
                    "updatedAt": 1,
                    "manifest": {
                        "schemaVersion": 2,
                        "id": "gateway",
                        "package": "@egregore/nexus-gateway",
                        "displayName": "Nexus Gateway",
                        "version": "0.3.9",
                        "tier": tier,
                        "binary": "scripts/nexus-gateway.mjs",
                        "capabilities": ["gateway.remote"],
                        "files": {
                            "scripts/nexus-gateway.mjs": file_sha
                        }
                    }
                }
            }
        });
        std::fs::write(&registry_path, serde_json::to_string_pretty(&reg).unwrap()).unwrap();
    };
    write_registry("enabled", "privileged", &expected_sha);

    let state = test_state()
        .await
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    {
        let mut policy = state.process_identity_policy.write().unwrap();
        policy.enforce_operator_tty = true;
        policy.enforce_provenance_kind = true;
        policy.enforce_script_identity = true;
    }

    let gw_caller = DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        session_id: Some("gateway-service".into()),
        runtime_id: Some("gateway-service".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };

    let mut probe = SyntheticProbe::new(1000);
    // Running inside an unrelated .service unit with NO gateway.json (standalone bootstrap).
    probe.add_proc(
        911,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), gw_script.to_string_lossy().into_owned(), "--api-only".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/bbjob-standalone.service\n".into()),
        Some("/usr/bin/node"),
        Some(111),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 911,
            tpgid: -1,
        }),
    );
    // Same bytes at a path outside plugins/gateway.
    probe.add_proc(
        912,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), decoy_script.to_string_lossy().into_owned(), "--api-only".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/bbjob-standalone.service\n".into()),
        Some("/usr/bin/node"),
        Some(112),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 912,
            tpgid: -1,
        }),
    );
    // Established nexus-gateway.service peer (must skip standalone disk verification).
    probe.add_proc(
        913,
        Some(1),
        "node",
        vec!["/usr/bin/node".into(), gw_script.to_string_lossy().into_owned(), "--api-only".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n".into()),
        Some("/usr/bin/node"),
        Some(113),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 913,
            tpgid: -1,
        }),
    );
    // Ordinary local caller without script_path (must skip standalone disk verification).
    probe.add_proc(
        914,
        Some(1),
        "nexus",
        vec!["/usr/local/bin/nexus".into(), "whoami".into()],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(114),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 914,
            tpgid: 914,
        }),
    );

    let probe_call = |pid: u32, req_id: &str| {
        let state = &state;
        let probe = &probe;
        let gw_caller = gw_caller.clone();
        let req_id = req_id.to_owned();
        async move {
            daemon_ipc::handle_request_with_key_proof(
                state,
                TEST_IPC_TOKEN,
                query_req(
                    &req_id,
                    gw_caller,
                    "plugin.db.capability_token",
                    json!({ "capability": "gateway.remote", "probe": true, "waitMs": 0 }),
                ),
                &PeerProvenance::UnixSocket { pid: Some(pid), uid: Some(1000) },
                probe,
                TEST_BOOT_ID,
                None,
            )
            .await
        }
    };

    // 0. Ordinary requests and established nexus-gateway.service / gateway.json PID peers
    //    must skip standalone registry/hash disk work completely.
    let before = nexus::cli::plugin_registry::standalone_gateway_verify_count_for_home(&nexus_home);
    let _ordinary = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("req-ordinary-who", local_operator_caller(), "whoami", json!({})),
        &PeerProvenance::UnixSocket { pid: Some(914), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        nexus::cli::plugin_registry::standalone_gateway_verify_count_for_home(&nexus_home),
        before
    );
    let unit_resp = probe_call(913, "req-gw-unit").await;
    std::fs::write(
        nexus_home.join("gateway.json"),
        serde_json::to_string(&json!({ "pid": 911 })).unwrap(),
    )
    .unwrap();
    let pid_resp = probe_call(911, "req-gw-pid").await;
    std::fs::remove_file(nexus_home.join("gateway.json")).unwrap();
    let standalone = probe_call(911, "req-gw-boot").await;
    #[cfg(target_os = "linux")]
    for response in [unit_resp, pid_resp, standalone] {
        assert!(response.error.is_some(), "no supervised child or installed service");
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(unit_resp.error.is_none());
        assert!(pid_resp.error.is_none());
        assert_eq!(standalone.result.unwrap()["status"], "migrating");
        assert_eq!(nexus::cli::plugin_registry::standalone_gateway_verify_count_for_home(&nexus_home), before + 1);
    }

    // 2. Identical bytes outside plugins/gateway are refused.
    let decoy_resp = probe_call(912, "req-gw-boot-decoy").await;
    assert_eq!(decoy_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 3. Disabled plugin is refused.
    write_registry("disabled", "privileged", &expected_sha);
    let disabled_resp = probe_call(911, "req-gw-boot-disabled").await;
    assert_eq!(disabled_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 4. Non-privileged plugin is refused.
    write_registry("enabled", "standard", &expected_sha);
    let std_resp = probe_call(911, "req-gw-boot-std").await;
    assert_eq!(std_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // 5. Mismatched manifest SHA-256 is refused.
    write_registry("enabled", "privileged", &"0".repeat(64));
    let bad_sha_resp = probe_call(911, "req-gw-boot-badsha").await;
    assert_eq!(bad_sha_resp.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));
}

#[tokio::test]
async fn anonymous_whoami_resolves_bound_agent_with_ed25519_proof_and_fails_closed() {
    let state = test_state().await;
    seed_agent_session(&state, "a_alpha", "s_alpha", "alpha", "ck_alpha_anon", Some((600, Some(6000), true))).await;
    seed_agent_session(&state, "a_beta", "s_beta", "beta", "ck_beta_anon", Some((610, Some(6100), true))).await;

    let seed_alpha = [11u8; 32];
    let sk_alpha = SigningKey::from_bytes(&seed_alpha);
    state
        .session_key_proofs
        .register_verifying_key("s_alpha", "ck_alpha_anon", sk_alpha.verifying_key());
    state
        .session_key_proofs
        .record_root_process("s_alpha", 600, Some(6000));

    let seed_beta = [22u8; 32];
    let sk_beta = SigningKey::from_bytes(&seed_beta);
    state
        .session_key_proofs
        .register_verifying_key("s_beta", "ck_beta_anon", sk_beta.verifying_key());
    state
        .session_key_proofs
        .record_root_process("s_beta", 610, Some(6100));

    let mut probe = SyntheticProbe::new(1000);
    probe.add_proc(
        600,
        Some(1),
        "claude",
        vec!["claude".into()],
        Some("0::/user.slice/user-1000.slice/session-alpha.scope\n".into()),
        Some("/usr/bin/claude"),
        Some(6000),
        None,
    );
    probe.add_proc(
        601,
        Some(600),
        "nexus-identities",
        vec!["nexus-identities".into(), "inbox".into(), "list".into()],
        Some("0::/user.slice/user-1000.slice/session-alpha.scope\n".into()),
        Some("/usr/local/bin/nexus-identities"),
        Some(6001),
        None,
    );
    // Child nested beneath both s_alpha (600) and s_beta (610) -> ambiguous!
    probe.add_proc(
        610,
        Some(600),
        "claude",
        vec!["claude".into()],
        Some("0::/user.slice/user-1000.slice/session-beta.scope\n".into()),
        Some("/usr/bin/claude"),
        Some(6100),
        None,
    );
    probe.add_proc(
        611,
        Some(610),
        "nexus-identities",
        vec!["nexus-identities".into(), "inbox".into(), "list".into()],
        Some("0::/user.slice/user-1000.slice/session-beta.scope\n".into()),
        Some("/usr/local/bin/nexus-identities"),
        Some(6101),
        None,
    );
    // Interactive TTY under an interactive shell outside any bound session tree -> local-operator.
    probe.add_proc(
        619,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/session-op.scope\n".into()),
        Some("/bin/bash"),
        Some(6199),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 620,
            tpgid: 620,
        }),
    );
    probe.add_proc(
        620,
        Some(619),
        "nexus-identities",
        vec!["nexus-identities".into(), "inbox".into(), "list".into()],
        Some("0::/user.slice/user-1000.slice/session-op.scope\n".into()),
        Some("/usr/local/bin/nexus-identities"),
        Some(6200),
        Some(ProcessTtyInfo {
            tty_nr: 1,
            pgrp: 620,
            tpgid: 620,
        }),
    );
    // Non-TTY outside any bound session tree -> refused (never defaults to operator).
    probe.add_proc(
        630,
        Some(1),
        "nexus-identities",
        vec!["nexus-identities".into(), "inbox".into(), "list".into()],
        Some("0::/user.slice/user-1000.slice/session-cron.scope\n".into()),
        Some("/usr/local/bin/nexus-identities"),
        Some(6300),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 630,
            tpgid: -1,
        }),
    );

    let anon_req = |req_id: &str| DaemonIpcRequest {
        version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.to_string(),
        request_id: req_id.to_string(),
        caller: None,
        call: DaemonIpcCall::Query {
            method: "whoami".to_string(),
            params: json!({}),
        },
    };

    // 1. Valid fresh Ed25519 proof (empty client_key) resolves the exact bound agent session.
    let ok_proof = sign_with_seed(&seed_alpha, "anon-ok-1", TEST_BOOT_ID, "", now());
    let ok_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-ok-1"),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&ok_proof),
    )
    .await;
    assert!(ok_resp.error.is_none(), "anonymous whoami with valid proof must succeed: {ok_resp:?}");
    let who = ok_resp.result.expect("whoami result");
    assert_eq!(who["agentId"], "a_alpha");
    assert_eq!(who["sessionId"], "s_alpha");
    assert_eq!(who["tier"], "agent");

    // 2. Missing proof refused (no ancestry-only bypass).
    let no_proof = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-missing-1"),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(no_proof.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 3. Proof signed with wrong session key refused.
    let wrong_proof = sign_with_seed(&seed_beta, "anon-wrong-1", TEST_BOOT_ID, "", now());
    let wrong_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-wrong-1"),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&wrong_proof),
    )
    .await;
    assert_eq!(wrong_resp.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 4. Replayed request_id refused.
    let replay_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-ok-1"),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&ok_proof),
    )
    .await;
    assert_eq!(replay_resp.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 5. Ambiguous ancestry (nested under two live bound sessions) refused.
    let ambig_proof = sign_with_seed(&seed_beta, "anon-ambig-1", TEST_BOOT_ID, "", now());
    let ambig_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-ambig-1"),
        &PeerProvenance::UnixSocket { pid: Some(611), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        Some(&ambig_proof),
    )
    .await;
    assert_eq!(ambig_resp.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 6. Interactive foreground TTY outside any bound session resolves to local-operator.
    let op_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-op-1"),
        &PeerProvenance::UnixSocket { pid: Some(620), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(op_resp.error.is_none(), "interactive TTY outside agent tree must resolve to local-operator: {op_resp:?}");
    let op_who = op_resp.result.expect("operator whoami");
    assert!(op_who["agentId"].is_null());
    assert_eq!(op_who["sessionId"], "local-operator");
    assert_eq!(op_who["tier"], "admin");

    // 7. Non-TTY outside any bound session refused (never defaults to operator).
    let nontty_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-nontty-1"),
        &PeerProvenance::UnixSocket { pid: Some(630), uid: Some(1000) },
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(nontty_resp.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));

    // 8. Different UID refused even with valid proof and matching ancestry.
    let diff_uid_proof = sign_with_seed(&seed_alpha, "anon-uid-1", TEST_BOOT_ID, "", now());
    let diff_uid_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        anon_req("anon-uid-1"),
        &PeerProvenance::UnixSocket { pid: Some(601), uid: Some(9999) },
        &probe,
        TEST_BOOT_ID,
        Some(&diff_uid_proof),
    )
    .await;
    assert_eq!(diff_uid_resp.error.as_ref().map(|e| e.code), Some(codes::UNAUTHORIZED));
}

#[cfg(unix)]
#[tokio::test]
async fn local_maintenance_is_scoped_to_the_daemon_cli_and_never_proves_operator_rights() {
    let state = test_state().await;
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::default();
    let exe = std::env::current_exe().unwrap();
    for (source, parent, tty, unit, uid, same_binary, allowed) in [
        ("terminal", "bash", true, false, 1000, true, true),
        ("ssh command", "sshd", false, false, 1000, true, true),
        ("service", "systemd", false, true, 1000, true, true),
        ("agent", "codex", false, false, 1000, true, false),
        ("agent terminal", "codex", true, false, 1000, true, false),
        ("other uid", "sshd", false, false, 1001, true, false),
        ("unverified binary", "sshd", false, false, 1000, false, false),
    ] {
        let mut probe = SyntheticProbe::new(1000);
        probe.add_proc(20, Some(1), parent, vec![if parent == "bash" { "-bash" } else { parent }.into()],
            None, None, Some(10), None);
        let binary = if same_binary { exe.to_str().unwrap() } else { "/tmp/nexus" };
        probe.add_proc(21, Some(20), "nexus", vec!["nexus".into()],
            unit.then(|| "0::/user.slice/user-1000.slice/user@1000.service/app.slice/monitor.service\n".into()),
            Some(binary), Some(11), Some(ProcessTtyInfo {
                tty_nr: if tty { 34817 } else { 0 }, pgrp: 21, tpgid: if tty { 21 } else { -1 },
            }));
        let peer = PeerProvenance::UnixSocket { pid: Some(21), uid: Some(uid) };
        for method in ["local.daemon.storeStatus", "local.daemon.gatewayStatus", "proxy.status", "whoami"] {
            let mut caller = local_operator_caller();
            caller.access = Some("system:local_maintenance".into());
            let response = daemon_ipc::handle_request_with_provenance(
                &state, TEST_IPC_TOKEN, query_req("check", caller, method, json!({})), &peer, &probe,
            ).await;
            let code = response.error.as_ref().map(|e| e.code);
            if !allowed {
                assert!(matches!(code, Some(codes::UNAUTHORIZED | codes::FORBIDDEN)), "{source} {method}: {code:?}");
            } else {
                assert_eq!(code, None, "{source} {method}");
                if method == "whoami" {
                    assert_eq!(response.result.unwrap()["tier"], if tty { "admin" } else { "system" });
                }
            }
        }
        if source != "terminal" {
            let shutdown = daemon_ipc::handle_request_with_provenance(
                &state, TEST_IPC_TOKEN,
                query_req("stop", local_operator_caller(), "local.daemon.shutdown",
                          json!({"processId": std::process::id(), "userInitiated": true})),
                &peer, &probe,
            ).await;
            assert_eq!(shutdown.error.map(|e| e.code), Some(codes::UNAUTHORIZED), "{source}");
            for method in ["local.auth.identity_audit", "local.operator.token", "local.auth.identity_policy.set", "local.system.ensure",
                           "accounts.list", "accounts.login.status", "accounts.rename", "plugin.enable",
                           "local.deviceAuthority.syncDevice", "agent.setTier", "proxy.status.extra"] {
                let result = daemon_ipc::handle_request_with_provenance(
                    &state, TEST_IPC_TOKEN, query_req("deny", local_operator_caller(), method, json!({})), &peer, &probe,
                ).await;
                assert_eq!(result.error.map(|e| e.code), Some(codes::UNAUTHORIZED), "{source} {method}");
            }
        }
    }
}
