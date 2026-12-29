//! T-1917 Slice 2 integration tests:
//! 1. Atomic CAS head succession (`succeed_head` / `advance_head_cas`):
//!    - Concurrent race on the same `expected_prev_mint_id` allows exactly ONE winner and returns
//!      `Conflict` to the loser, leaving `verify_agent_chain` cryptographically valid.
//! 2. Log-only default (`enforce_session_succession = false`):
//!    - Advances `identity_heads` and records `would_retire_predecessor_session_id`, while leaving
//!      the predecessor mint UNRETIRED (`retired_at_ms = None`) and its ticket `Valid` (zero new
//!      kills beyond T-1864 takeover).
//! 3. Enforced succession (`enforce_session_succession = true`):
//!    - Atomically retires the predecessor mint inside the CAS transaction; old ticket immediately
//!      returns `MintTicketStatus::Retired` and is rejected when `enforce_session_mint = true`.
//! 4. Lens-only operator click `local.mint.force_head`:
//!    - Rejects agents, system/scripts, `gateway-service`, and non-`lens_operator_click` callers.
//!    - Admits local Lens operator click, signs with per-boot `OperatorSessionKey`, advances head,
//!      verifies via `local.mint.verify`, and rejects tampered `operator_override_sig` /
//!      `operator_override_reason`.
//! 5. Fail-closed store error during `verify_caller_ticket` when `enforce_session_mint = true`.

use std::sync::Arc;

use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::session_mint::{
    verify_agent_chain, verify_caller_ticket, verify_mint_record, MintSessionInput,
    MintTicketStatus, SucceedHeadInput,
};
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{
    PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::{Config, NexusError};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    Agents, MintContinuityKind, MintReason, NewAgent, NewSession, SessionMints, Sessions,
};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1917-slice2-token";
const TEST_BOOT_ID: &str = "boot-t1917-slice2";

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
                comm: Some("lens".into()),
                cmdline: vec!["egregore-lens".into()],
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

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("owner".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn gateway_service_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("gateway-service".into()),
        project: "default".into(),
        session_id: Some(daemon_ipc::GATEWAY_SERVICE_SESSION_ID.into()),
        agent_id: None,
        runtime_id: Some(daemon_ipc::GATEWAY_SERVICE_SESSION_ID.into()),
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("service:gateway".into()),
        tier: Tier::System,
        device_authority: None,
    }
}

fn agent_caller(session_id: &str, agent_id: &str, client_key: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("vector".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(session_id.into()),
        client_key: Some(client_key.into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some(format!("agent:{agent_id}")),
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn system_script_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("cron-script".into()),
        project: "default".into(),
        session_id: Some("s_script_1".into()),
        agent_id: Some("sys_script_1".into()),
        runtime_id: Some("s_script_1".into()),
        client_key: Some("ck_script_1".into()),
        kind: Kind::System,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("system:sys_script_1".into()),
        tier: Tier::System,
        device_authority: None,
    }
}

fn ipc_query(
    method: &str,
    params: serde_json::Value,
    caller: Option<DaemonIpcCaller>,
) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: TEST_IPC_TOKEN.into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

async fn setup_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::Builder::new()
        .prefix("t1917-s2-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap()).await.unwrap();
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(Arc::new(store), &cfg).with_nexus_home(dir.path().to_string_lossy());
    (dir, state)
}

#[tokio::test]
async fn cas_succession_log_only_vs_enforced_and_concurrent_race() {
    let (_dir, state) = setup_state().await;

    // 1. Seed initial head mint `s_1`.
    let m1 = state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_1".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_1".into()),
                minted_at_ms: Some(1_700_000_000_000),
            },
            true,
        )
        .await
        .expect("mint s_1");

    // 2. Log-only succession (`enforce_session_succession = false`):
    //    Advances head to `s_2`, reports `would_retire_predecessor_session_id = Some("s_1")`,
    //    and leaves `s_1` UNRETIRED (zero new kills while switch is off!).
    let r2 = state
        .session_mints
        .succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_2".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Resume,
                continuity_kind: MintContinuityKind::NativeThread,
                continuity_point: Some("thread_1".into()),
                expected_prev_mint_id: Some(m1.mint_id.clone()),
                client_key: Some("ck_2".into()),
                minted_at_ms: Some(1_700_000_010_000),
            },
            false,
        )
        .await
        .expect("log-only succeed_head");
    assert!(!r2.enforced);
    assert_eq!(r2.outcome.new_head.head_session_id, "s_2");
    assert_eq!(r2.outcome.retired_predecessor_session_id, None);
    assert_eq!(
        r2.outcome.would_retire_predecessor_session_id.as_deref(),
        Some("s_1")
    );
    let m1_after_log_only = SessionMints::new(&state.store)
        .find_by_session_id("s_1")
        .await
        .unwrap()
        .unwrap();
    assert!(
        m1_after_log_only.retired_at_ms.is_none(),
        "log-only succession must NEVER retire predecessor mint"
    );
    assert!(matches!(
        verify_caller_ticket(&state.store, "s_1", "ck_1")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));

    // 3. Stale CAS `expected_prev_mint_id` (still pointing at `m1`) fails with Conflict!
    let stale_err = state
        .session_mints
        .succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_stale".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Takeover,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                expected_prev_mint_id: Some(m1.mint_id.clone()),
                client_key: Some("ck_stale".into()),
                minted_at_ms: Some(1_700_000_015_000),
            },
            true,
        )
        .await
        .expect_err("stale CAS expected_prev_mint_id must fail");
    assert!(
        matches!(stale_err, NexusError::Conflict(_)),
        "{stale_err:?}"
    );

    // 4. Concurrent CAS race on `r2.mint.mint_id`: exactly ONE wins, ONE gets Conflict!
    let expected = r2.mint.mint_id.clone();
    let (res_a, res_b) = tokio::join!(
        state.session_mints.succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_3a".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Switch,
                continuity_kind: MintContinuityKind::PactRevision,
                continuity_point: Some("rev_3a".into()),
                expected_prev_mint_id: Some(expected.clone()),
                client_key: Some("ck_3a".into()),
                minted_at_ms: Some(1_700_000_020_000),
            },
            true,
        ),
        state.session_mints.succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_3b".into(),
                agent_id: "a_vector".into(),
                harness: "codex".into(),
                reason: MintReason::Switch,
                continuity_kind: MintContinuityKind::PactRevision,
                continuity_point: Some("rev_3b".into()),
                expected_prev_mint_id: Some(expected),
                client_key: Some("ck_3b".into()),
                minted_at_ms: Some(1_700_000_020_001),
            },
            true,
        ),
    );
    let (winner, loser) = match (res_a, res_b) {
        (Ok(w), Err(l)) | (Err(l), Ok(w)) => (w, l),
        (Ok(_), Ok(_)) => panic!("both concurrent CAS racers succeeded!"),
        (Err(e1), Err(e2)) => panic!("both concurrent CAS racers failed: {e1:?} / {e2:?}"),
    };
    assert!(matches!(loser, NexusError::Conflict(_)), "{loser:?}");
    assert!(winner.enforced);
    assert_eq!(
        winner.outcome.retired_predecessor_session_id.as_deref(),
        Some("s_2")
    );
    assert_eq!(winner.outcome.would_retire_predecessor_session_id, None);

    // Enforced mode retired `s_2` atomically; its ticket is now Rejected as Retired!
    assert!(matches!(
        verify_caller_ticket(&state.store, "s_2", "ck_2")
            .await
            .unwrap(),
        MintTicketStatus::Retired { .. }
    ));

    // Full chain remains cryptographically valid (`m1 -> r2 -> winner`, count == 3).
    let chain = verify_agent_chain(&state.store, "a_vector").await.unwrap();
    assert!(chain.valid, "chain errors: {:?}", chain.errors);
    assert_eq!(chain.mint_count, 3);
    assert_eq!(
        chain.head_session_id.as_deref(),
        Some(winner.mint.session_id.as_str())
    );
}

#[tokio::test]
async fn lens_only_force_head_auth_crypto_and_tamper_detection() {
    let (_dir, state) = setup_state().await;

    // Seed initial mint `s_init`.
    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_init".into(),
                agent_id: "a_rover".into(),
                harness: "claude".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_init".into()),
                minted_at_ms: Some(1_700_000_100_000),
            },
            true,
        )
        .await
        .unwrap();

    let valid_params = json!({
        "agentId": "a_rover",
        "sessionId": "s_forced_1",
        "harness": "claude",
        "operatorReason": "Operator recovered wedged session from Lens",
        "confirmationSource": "lens_operator_click",
        "clientKey": "ck_forced_1"
    });

    // 1. Agent, script/system, gateway-service, and unauthenticated callers are ALL forbidden!
    for forbidden_caller in [
        None,
        Some(agent_caller("s_init", "a_rover", "ck_init")),
        Some(system_script_caller()),
        Some(gateway_service_caller()),
    ] {
        let resp = daemon_ipc::handle_request(
            &state,
            TEST_IPC_TOKEN,
            ipc_query(
                "local.mint.force_head",
                valid_params.clone(),
                forbidden_caller,
            ),
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "non-operator caller must be FORBIDDEN on local.mint.force_head: {resp:?}"
        );
    }

    // 2. Even local operator with non-Lens confirmationSource (e.g. "cli") is FORBIDDEN!
    let cli_resp = daemon_ipc::handle_request(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "local.mint.force_head",
            json!({
                "agentId": "a_rover",
                "sessionId": "s_forced_cli",
                "harness": "claude",
                "operatorReason": "attempted from CLI",
                "confirmationSource": "cli"
            }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert_eq!(
        cli_resp.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    // 3. Local Lens operator click SUCCEEDS (log-only default: advances head, does NOT retire `s_init`).
    let ok_resp = daemon_ipc::handle_request(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "local.mint.force_head",
            valid_params,
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        ok_resp.error.is_none(),
        "force_head failed: {:?}",
        ok_resp.error
    );
    let result = ok_resp.result.unwrap();
    assert_eq!(result["enforced"], json!(false));
    assert_eq!(result["mint"]["reason"], json!("operator_force"));
    assert_eq!(
        result["mint"]["operatorOverridePubkey"],
        json!(state.session_mints.operator_session_pubkey())
    );
    assert!(result["mint"]["operatorOverrideSig"].as_str().is_some());
    assert_eq!(
        result["outcome"]["wouldRetirePredecessorSessionId"],
        json!("s_init")
    );
    assert!(result["outcome"]["retiredPredecessorSessionId"].is_null());

    // Chain verifies cleanly via `local.mint.verify`!
    let verify_resp = daemon_ipc::handle_request(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "local.mint.verify",
            json!({ "agentId": "a_rover" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(verify_resp.error.is_none());
    assert_eq!(verify_resp.result.as_ref().unwrap()["valid"], json!(true));
    assert_eq!(verify_resp.result.as_ref().unwrap()["mintCount"], json!(2));

    // 4. Tampering `operator_override_reason` or `operator_override_sig` FAILS cryptographic verification!
    let mut forced_mint = SessionMints::new(&state.store)
        .find_by_session_id("s_forced_1")
        .await
        .unwrap()
        .unwrap();
    assert!(verify_mint_record(&forced_mint).is_ok());
    forced_mint.operator_override_reason = Some("tampered reason".into());
    assert!(
        verify_mint_record(&forced_mint).is_err(),
        "tampering operator_override_reason must invalidate operator force-head signature"
    );

    // Persist tampered signature in SQLite -> `local.mint.verify` MUST report `valid: false`!
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE session_mints SET operator_override_reason = 'tampered-in-db' WHERE session_id = 's_forced_1'",
            (),
        )
        .await
        .unwrap();
    let verify_tampered = verify_agent_chain(&state.store, "a_rover").await.unwrap();
    assert!(
        !verify_tampered.valid,
        "verify_agent_chain must fail closed when operator_override_reason is tampered"
    );
}

#[tokio::test]
async fn verify_caller_ticket_store_error_fails_closed_when_enforced() {
    let (_dir, state) = setup_state().await;

    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_err".into(),
            name: Some("err-agent".into()),
            project: "default".into(),
            default_harness: Some("codex".into()),
            tier: Some("agent".into()),
            role: None,
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_err".into()),
            client_key: Some("ck_err".into()),
            project: "default".into(),
            name: Some("err-agent".into()),
            agent: Some("codex".into()),
            kind: "local.agent".into(),
            tier: "agent".into(),
            cwd: Some("/tmp".into()),
            harness_session_id: None,
            role: None,
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_err".into()), "a_err")
        .await
        .unwrap();

    // Drop `session_mints` to trigger a genuine store error on `verify_caller_ticket`.
    state
        .store
        .identity_conn()
        .execute("DROP TABLE session_mints", ())
        .await
        .unwrap();

    // Enable `enforce_session_mint = true`: MUST fail closed with INTERNAL_ERROR!
    {
        let mut pol = state.process_identity_policy.write().unwrap();
        *pol = ProcessIdentityPolicy {
            enforce_session_mint: true,
            ..ProcessIdentityPolicy::default()
        };
    }

    let req = ipc_query(
        "whoami",
        json!({}),
        Some(agent_caller("s_err", "a_err", "ck_err")),
    );
    let peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    let resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        req,
        &peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        resp.error.as_ref().map(|e| e.code),
        Some(codes::INTERNAL_ERROR),
        "store error during verify_caller_ticket MUST fail closed when enforce_session_mint=true: {resp:?}"
    );
}
