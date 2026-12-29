//! T-1917 Slice 1 integration tests:
//! - Per-boot in-memory operator session key + Nexus-held identity mint signing key + operator
//!   attestation (mode-0600 disk seed, zero private keys in SQLite)
//! - Signed one-ID session mints: duplicate `session_id` claims rejected (`Conflict`)
//! - Tamper detection on mint fields, signatures, and identity key attestations
//! - Client key demoted to mint-bound ticket: log-only default preserves all T-1225 inventory
//!   callers (`auth.mint.would_deny`), while `enforce_session_mint = true` fails closed on
//!   unminted, retired, ticket-mismatched, and tampered mints
//! - Read-only `local.mint.{show,chain,verify}` IPC (operator/gateway allowed, agents forbidden)

use std::sync::Arc;

use nexus::daemon::process_identity::{IdentityAuditEventKind, ProcessIdentityPolicy};
use nexus::daemon::session_mint::{
    verify_agent_chain, verify_identity_key_attestation, verify_mint_record, MintSessionInput,
    SessionMintService,
};
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{
    PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    Agents, MintContinuityKind, MintReason, NewAgent, NewSession, SessionMints, Sessions,
};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1917-slice1-token";
const TEST_BOOT_ID: &str = "boot-t1917-slice1";

struct SimpleProbe;

impl ProcessProvenanceProbe for SimpleProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        match pid {
            1 => Ok(ProcessSnapshot {
                pid: 1,
                ppid: Some(0),
                comm: Some("systemd".into()),
                cmdline: vec!["/sbin/init".into()],
                cgroup_text: Some("0::/init.scope\n".into()),
            }),
            100 => Ok(ProcessSnapshot {
                pid: 100,
                ppid: Some(1),
                comm: Some("bash".into()),
                cmdline: vec!["-bash".into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/app-gnome-kitty-1.scope\n".into(),
                ),
            }),
            101 => Ok(ProcessSnapshot {
                pid: 101,
                ppid: Some(100),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "admin".into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/app-gnome-kitty-1.scope\n".into(),
                ),
            }),
            200 => Ok(ProcessSnapshot {
                pid: 200,
                ppid: Some(1),
                comm: Some("codex".into()),
                cmdline: vec!["codex".into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/nexus-pty-vector-200-1.scope\n".into(),
                ),
            }),
            _ => Err(format!("missing pid {pid}")),
        }
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        match pid {
            100 | 101 => Some(ProcessTtyInfo {
                tty_nr: 34817,
                pgrp: 101,
                tpgid: 101,
            }),
            _ => Some(ProcessTtyInfo {
                tty_nr: 0,
                pgrp: pid as i32,
                tpgid: -1,
            }),
        }
    }
}

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::default();
    state
}

async fn seed_session(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    name: &str,
    client_key: &str,
) {
    let _ = Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await;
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
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .unwrap();
}

fn operator_caller() -> DaemonIpcCaller {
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

fn query_req(
    id: &str,
    caller: DaemonIpcCaller,
    method: &str,
    params: serde_json::Value,
) -> DaemonIpcRequest {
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

#[tokio::test]
async fn key_attestation_one_id_uniqueness_and_tamper_detection() {
    let tmp =
        std::env::temp_dir().join(format!("nexus-t1917-s1-{}", uuid::Uuid::new_v4().simple()));
    let key_dir = tmp.join("identity-keys");
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();

    let svc = SessionMintService::with_key_dir(key_dir.clone());
    let key_row = svc.ensure_identity_key(&store, "a_vector").await.unwrap();
    assert_eq!(key_row.attested_by_pubkey, svc.operator_session_pubkey());
    verify_identity_key_attestation(&key_row).expect("fresh attestation must verify");

    // Seed file exists on disk with mode 0600, never stored in SQLite.
    let key_file = key_dir.join("a_vector.key");
    assert!(
        key_file.is_file(),
        "Nexus-held identity key seed must exist on disk"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&key_file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "identity key seed file must be mode 0600");
    }

    // Tampered attestation fails closed.
    let mut bad_attest = key_row.clone();
    bad_attest.agent_id = "a_impostor".into();
    assert!(verify_identity_key_attestation(&bad_attest).is_err());

    // Mint genesis session for a_vector.
    let mint1 = svc
        .mint_session(
            &store,
            MintSessionInput {
                session_id: "s_vector_1".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_vector_ticket_1".into()),
                minted_at_ms: Some(1_700_000_001_000),
            },
            true,
        )
        .await
        .expect("mint genesis session");
    verify_mint_record(&mint1).expect("signed mint must verify");

    // One ID, one session: second claim for `s_vector_1` MUST fail with Conflict!
    let dup = svc
        .mint_session(
            &store,
            MintSessionInput {
                session_id: "s_vector_1".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_attacker".into()),
                minted_at_ms: Some(1_700_000_002_000),
            },
            true,
        )
        .await;
    assert!(matches!(dup, Err(nexus_common::NexusError::Conflict(_))));

    // Full chain verification passes before tampering.
    let ok_verify = verify_agent_chain(&store, "a_vector").await.unwrap();
    assert!(ok_verify.valid, "expected valid chain: {ok_verify:?}");
    assert_eq!(ok_verify.mint_count, 1);
    assert_eq!(ok_verify.head_session_id.as_deref(), Some("s_vector_1"));

    // Tampering with stored harness field invalidates verification immediately.
    store
        .identity_conn()
        .execute(
            "UPDATE session_mints SET harness = 'claude' WHERE session_id = 's_vector_1'",
            (),
        )
        .await
        .unwrap();
    let bad_verify = verify_agent_chain(&store, "a_vector").await.unwrap();
    assert!(
        !bad_verify.valid,
        "tampered mint must fail chain verification"
    );
    assert!(!bad_verify.errors.is_empty());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn log_only_default_then_enforced_ticket_and_local_mint_ipc() {
    let state = test_state().await;
    assert!(
        !state
            .process_identity_policy
            .read()
            .unwrap()
            .enforce_session_mint
    );
    assert!(
        !state
            .process_identity_policy
            .read()
            .unwrap()
            .enforce_session_succession
    );
    assert!(
        !state
            .process_identity_policy
            .read()
            .unwrap()
            .enforce_fork_isolation
    );

    // Seed 4 sessions:
    // 1. Valid minted session (`s_valid`)
    // 2. Unminted legacy/inventory session (`s_unminted`, e.g. build-queue)
    // 3. Retired minted session (`s_retired`)
    // 4. Ticket-mismatched session (`s_mismatch` minted with ck_real, presenting ck_stolen)
    seed_session(&state, "a_valid", "s_valid", "vector", "ck_valid").await;
    seed_session(&state, "a_unminted", "s_unminted", "build-queue", "ck_bq").await;
    seed_session(&state, "a_retired", "s_retired", "old-vector", "ck_retired").await;
    seed_session(
        &state,
        "a_mismatch",
        "s_mismatch",
        "mismatch",
        "ck_presented_wrong",
    )
    .await;

    let valid_mint = state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_valid".into(),
                agent_id: "a_valid".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_valid".into()),
                minted_at_ms: None,
            },
            true,
        )
        .await
        .unwrap();

    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_retired".into(),
                agent_id: "a_retired".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_retired".into()),
                minted_at_ms: None,
            },
            true,
        )
        .await
        .unwrap();
    SessionMints::new(&state.store)
        .retire_mint("s_retired", nexus_common::now(), "superseded")
        .await
        .unwrap();

    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_mismatch".into(),
                agent_id: "a_mismatch".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_original_minted".into()),
                minted_at_ms: None,
            },
            true,
        )
        .await
        .unwrap();

    let agent_peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    let op_peer = PeerProvenance::UnixSocket {
        pid: Some(101),
        uid: Some(1000),
    };

    // === 1. LOG-ONLY DEFAULT: all 4 succeed without disruption, 3 emit auth.mint.would_deny ===
    for (req_id, caller) in [
        (
            "log-valid",
            agent_caller("vector", "a_valid", "s_valid", "ck_valid"),
        ),
        (
            "log-unminted",
            agent_caller("build-queue", "a_unminted", "s_unminted", "ck_bq"),
        ),
        (
            "log-retired",
            agent_caller("old-vector", "a_retired", "s_retired", "ck_retired"),
        ),
        (
            "log-mismatch",
            agent_caller("mismatch", "a_mismatch", "s_mismatch", "ck_presented_wrong"),
        ),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(req_id, caller, "whoami", json!({})),
            &agent_peer,
            &SimpleProbe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert!(
            resp.error.is_none(),
            "{req_id} must keep working in log-only mode: {resp:?}"
        );
    }

    let snap = state.process_identity_auditor.snapshot(100);
    assert_eq!(snap.counts.mint_would_deny, 3);
    assert_eq!(snap.counts.mint_denied, 0);
    assert!(snap
        .events
        .iter()
        .any(|e| e.event_kind == IdentityAuditEventKind::MintWouldDeny
            && e.reason == "unminted_session"));
    assert!(snap
        .events
        .iter()
        .any(|e| e.event_kind == IdentityAuditEventKind::MintWouldDeny
            && e.reason == "retired_session_mint"));
    assert!(snap
        .events
        .iter()
        .any(|e| e.event_kind == IdentityAuditEventKind::MintWouldDeny
            && e.reason == "mint_ticket_mismatch"));

    // === 2. ENFORCE SESSION MINT: valid passes, unminted/retired/mismatch FAIL CLOSED ===
    state
        .process_identity_policy
        .write()
        .unwrap()
        .enforce_session_mint = true;

    let valid_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "enf-valid",
            agent_caller("vector", "a_valid", "s_valid", "ck_valid"),
            "whoami",
            json!({}),
        ),
        &agent_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        valid_resp.error.is_none(),
        "valid minted session must pass: {valid_resp:?}"
    );

    for (req_id, caller) in [
        (
            "enf-unminted",
            agent_caller("build-queue", "a_unminted", "s_unminted", "ck_bq"),
        ),
        (
            "enf-retired",
            agent_caller("old-vector", "a_retired", "s_retired", "ck_retired"),
        ),
        (
            "enf-mismatch",
            agent_caller("mismatch", "a_mismatch", "s_mismatch", "ck_presented_wrong"),
        ),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(req_id, caller, "whoami", json!({})),
            &agent_peer,
            &SimpleProbe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::UNAUTHORIZED),
            "{req_id} must fail closed when enforce_session_mint=true"
        );
    }

    // === 3. READ-ONLY `local.mint.{show,chain,verify}` IPC ===
    let show = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "mint-show",
            operator_caller(),
            "local.mint.show",
            json!({ "sessionId": "s_valid" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        show.error.is_none(),
        "operator local.mint.show must pass: {show:?}"
    );
    let show_val = show.result.unwrap();
    assert_eq!(show_val["mint"]["mintId"], valid_mint.mint_id);
    assert_eq!(show_val["verification"]["valid"], true);
    assert!(
        !show_val.to_string().contains("ck_valid"),
        "plaintext client_key must never appear in mint show"
    );

    let chain = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "mint-chain",
            operator_caller(),
            "local.mint.chain",
            json!({ "agentId": "a_valid" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(chain.error.is_none());
    let chain_val = chain.result.unwrap();
    assert_eq!(chain_val["mints"].as_array().unwrap().len(), 1);
    assert_eq!(chain_val["head"]["headSessionId"], "s_valid");

    let verify = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "mint-verify",
            operator_caller(),
            "local.mint.verify",
            json!({ "agentId": "a_valid" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(verify.error.is_none());
    assert_eq!(verify.result.unwrap()["valid"], true);

    // Agents are forbidden from calling `local.mint.*`.
    let agent_denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "mint-agent-denied",
            agent_caller("vector", "a_valid", "s_valid", "ck_valid"),
            "local.mint.verify",
            json!({ "agentId": "a_valid" }),
        ),
        &agent_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        agent_denied.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );
}
