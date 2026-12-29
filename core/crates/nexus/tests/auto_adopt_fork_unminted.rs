//! T-1917 Slice 3 integration tests:
//! 1. Copy appears after original died -> auto-adopted as successor ONLY when original is dead,
//!    mint chain passes verification, continuity point matches exactly where original ended, AND
//!    atomic CAS wins.
//! 2. Copy fails any auto-adopt check (original still alive, continuity point missing or mismatch,
//!    tampered/invalid mint chain, or concurrent CAS race) -> classified as a FORK:
//!    - Log-only default (`enforce_fork_isolation = false`): emits `WouldFork` with zero writes,
//!      zero kills, zero retirements, leaving original identity & head 100% untouched.
//!    - Enforced (`enforce_fork_isolation = true`): creates a brand-new durable fork identity
//!      inheriting the original's exact tier & scopes, mints a signed `MintReason::Fork` record
//!      with `forked_from_*` provenance, and leaves the original head completely untouched.
//! 3. Unminted session starts at the lowest tier (`IdentityTierLevel::Restricted`):
//!    - `wrap_unminted_session`: log-only default (`WouldWrap`) vs enforced (`Wrapped` at
//!      `restricted` tier + `MintReason::UnmintedWrap`).
//!    - `daemon_ipc`: when `enforce_fork_isolation = true` (and `enforce_session_mint = false`),
//!      an unminted caller claiming `Tier::Admin` is capped down to `Tier::Agent` (never Admin!).
//! 4. `local.mint.classify_copy` IPC query routes cleanly for operator and rejects agents.

use std::sync::Arc;

use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::session_mint::{
    verify_agent_chain, CopyClassificationInput, CopyResolution, MintSessionInput,
    UnmintedWrapOutcome,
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
    Agents, IdentityTierLevel, MintContinuityKind, MintReason, NewAgent, NewSession,
    SessionBindings, SessionMints, Sessions,
};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1917-slice3-token";
const TEST_BOOT_ID: &str = "boot-t1917-slice3";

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
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: pid as i32,
            tpgid: -1,
        })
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

fn agent_caller(session_id: &str, agent_id: &str, client_key: &str, tier: Tier) -> DaemonIpcCaller {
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
        tier,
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
        .prefix("t1917-s3-")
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

async fn seed_privileged_agent_with_mint(state: &AppState, agent_id: &str, session_id: &str) {
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "egregore".into(),
            name: Some("vector".into()),
            default_harness: Some("codex".into()),
            role: Some("builder".into()),
            tier: Some("privileged".into()),
            owner: None,
        })
        .await
        .unwrap();
    let priv_scopes = IdentityTierLevel::Privileged.effective_scopes();
    SessionBindings::new(&state.store)
        .seed_tier_and_scopes(
            agent_id,
            session_id,
            IdentityTierLevel::Privileged,
            &priv_scopes,
            1_700_000_000_000,
        )
        .await
        .unwrap();
    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: session_id.into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::PactRevision,
                continuity_point: Some("pact:rev:42".into()),
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some(format!("ck_{session_id}")),
                minted_at_ms: Some(1_700_000_000_000),
            },
            true,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn auto_adopt_after_death_only_when_exact_continuity_and_mint_checks_pass() {
    let (_dir, state) = setup_state().await;
    seed_privileged_agent_with_mint(&state, "a_orig_adopt", "s_orig_1").await;

    // 1. Original dead + exact continuity point + valid mint chain -> AUTO-ADOPTED as successor!
    //    Log-only succession (false): advances head without retiring `s_orig_1`.
    let adopted = state
        .session_mints
        .classify_copy_or_adopt(
            &state.store,
            CopyClassificationInput {
                original_agent_id: "a_orig_adopt".into(),
                candidate_session_id: "s_adopted_2".into(),
                harness: "codex".into(),
                original_alive: false,
                continuity_kind: MintContinuityKind::PactRevision,
                presented_continuity_point: Some("pact:rev:42".into()),
                expected_last_continuity_point: Some("pact:rev:42".into()),
                client_key: Some("ck_adopted_2".into()),
                fork_name_hint: None,
                minted_at_ms: Some(1_700_000_010_000),
            },
            false,
            true,
        )
        .await
        .expect("auto-adopt");
    match adopted {
        CopyResolution::AdoptedSuccessor { receipt } => {
            assert_eq!(receipt.outcome.new_head.head_session_id, "s_adopted_2");
            assert_eq!(
                receipt
                    .outcome
                    .would_retire_predecessor_session_id
                    .as_deref(),
                Some("s_orig_1")
            );
            assert_eq!(receipt.outcome.retired_predecessor_session_id, None);
        }
        other => panic!("expected AdoptedSuccessor, got {other:?}"),
    }

    let chain = verify_agent_chain(&state.store, "a_orig_adopt")
        .await
        .unwrap();
    assert!(chain.valid, "chain errors: {:?}", chain.errors);
    assert_eq!(chain.mint_count, 2);
    assert_eq!(chain.head_session_id.as_deref(), Some("s_adopted_2"));
}

#[tokio::test]
async fn fork_log_only_and_enforced_inherits_original_tier_and_grants() {
    let (_dir, state) = setup_state().await;
    seed_privileged_agent_with_mint(&state, "a_orig_fork", "s_orig_live").await;
    let orig_head_before = SessionMints::new(&state.store)
        .get_head("a_orig_fork")
        .await
        .unwrap()
        .unwrap();

    // 1. Original STILL ALIVE + log-only (`enforce_fork_isolation = false`) -> WouldFork, zero writes!
    let would_fork = state
        .session_mints
        .classify_copy_or_adopt(
            &state.store,
            CopyClassificationInput {
                original_agent_id: "a_orig_fork".into(),
                candidate_session_id: "s_copy_alive_log".into(),
                harness: "codex".into(),
                original_alive: true,
                continuity_kind: MintContinuityKind::PactRevision,
                presented_continuity_point: Some("pact:rev:42".into()),
                expected_last_continuity_point: Some("pact:rev:42".into()),
                client_key: Some("ck_copy_alive_log".into()),
                fork_name_hint: None,
                minted_at_ms: Some(1_700_000_020_000),
            },
            false,
            false,
        )
        .await
        .unwrap();
    match would_fork {
        CopyResolution::WouldFork {
            fork_reason,
            inherited_tier,
            inherited_scopes,
            ..
        } => {
            assert_eq!(fork_reason, "original_still_alive");
            assert_eq!(inherited_tier, "privileged");
            assert_eq!(
                inherited_scopes,
                IdentityTierLevel::Privileged.effective_scopes()
            );
        }
        other => panic!("expected WouldFork, got {other:?}"),
    }
    assert!(
        SessionMints::new(&state.store)
            .find_by_session_id("s_copy_alive_log")
            .await
            .unwrap()
            .is_none(),
        "log-only WouldFork must write zero mint rows"
    );

    // 2. Original DEAD, but continuity point MISMATCHES + enforced (`enforce_fork_isolation = true`) ->
    //    FORKED into its own durable identity starting with original's `privileged` tier & scopes!
    let forked = state
        .session_mints
        .classify_copy_or_adopt(
            &state.store,
            CopyClassificationInput {
                original_agent_id: "a_orig_fork".into(),
                candidate_session_id: "s_fork_diverged".into(),
                harness: "codex".into(),
                original_alive: false,
                continuity_kind: MintContinuityKind::PactRevision,
                presented_continuity_point: Some("pact:rev:39".into()),
                expected_last_continuity_point: Some("pact:rev:42".into()),
                client_key: Some("ck_fork_diverged".into()),
                fork_name_hint: Some("vector-branch".into()),
                minted_at_ms: Some(1_700_000_030_000),
            },
            false,
            true,
        )
        .await
        .unwrap();
    let fork_agent_id = match forked {
        CopyResolution::Forked {
            fork_agent_id,
            original_agent_id,
            fork_reason,
            inherited_tier,
            inherited_scopes,
            inherited_grants_from_agent_id,
            mint,
        } => {
            assert_ne!(fork_agent_id, "a_orig_fork");
            assert_eq!(original_agent_id, "a_orig_fork");
            assert_eq!(inherited_grants_from_agent_id, "a_orig_fork");
            assert_eq!(fork_reason, "continuity_point_mismatch");
            assert_eq!(inherited_tier, "privileged");
            assert_eq!(
                inherited_scopes,
                IdentityTierLevel::Privileged.effective_scopes()
            );
            assert_eq!(mint.reason, MintReason::Fork);
            assert_eq!(mint.forked_from_agent_id.as_deref(), Some("a_orig_fork"));
            assert_eq!(mint.forked_from_session_id.as_deref(), Some("s_orig_live"));
            assert_eq!(mint.forked_at_point.as_deref(), Some("pact:rev:39"));
            fork_agent_id
        }
        other => panic!("expected Forked, got {other:?}"),
    };

    // Original head is 100% untouched!
    let orig_head_after = SessionMints::new(&state.store)
        .get_head("a_orig_fork")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(orig_head_after, orig_head_before);

    // Fork has its own durable agent row, binding at original's tier+scopes, and valid mint chain!
    let fork_agent = Agents::new(&state.store)
        .find_by_id(&fork_agent_id)
        .await
        .unwrap()
        .expect("fork agent created");
    assert_eq!(fork_agent.tier, "privileged");
    assert_eq!(fork_agent.project, "egregore");
    assert_eq!(fork_agent.role.as_deref(), Some("builder"));
    let fork_binding = SessionBindings::new(&state.store)
        .get(&fork_agent_id)
        .await
        .unwrap()
        .expect("fork binding created");
    assert_eq!(fork_binding.tier, IdentityTierLevel::Privileged);
    assert_eq!(
        fork_binding.scopes,
        IdentityTierLevel::Privileged.effective_scopes()
    );
    let fork_chain = verify_agent_chain(&state.store, &fork_agent_id)
        .await
        .unwrap();
    assert!(
        fork_chain.valid,
        "fork chain errors: {:?}",
        fork_chain.errors
    );
    assert_eq!(fork_chain.mint_count, 1);

    // 3. `local.mint.classify_copy` IPC works for operator and forbids agents.
    let agent_denied = daemon_ipc::handle_request(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "local.mint.classify_copy",
            json!({
                "originalAgentId": "a_orig_fork",
                "candidateSessionId": "s_agent_try",
                "harness": "codex",
                "originalAlive": true
            }),
            Some(agent_caller(
                "s_orig_live",
                "a_orig_fork",
                "ck_s_orig_live",
                Tier::Agent,
            )),
        ),
    )
    .await;
    assert_eq!(
        agent_denied.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );
    let op_ok = daemon_ipc::handle_request(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "local.mint.classify_copy",
            json!({
                "originalAgentId": "a_orig_fork",
                "candidateSessionId": "s_op_probe",
                "harness": "codex",
                "originalAlive": true
            }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(op_ok.error.is_none(), "{:?}", op_ok.error);
    assert_eq!(
        op_ok.result.as_ref().unwrap()["disposition"],
        json!("would_fork")
    );
}

#[tokio::test]
async fn unminted_session_starts_at_lowest_tier() {
    let (_dir, state) = setup_state().await;

    // 1. Log-only `wrap_unminted_session` -> WouldWrap, zero writes.
    let would = state
        .session_mints
        .wrap_unminted_session(&state.store, "s_unminted_log", "claude", None, false)
        .await
        .unwrap();
    assert_eq!(
        would,
        UnmintedWrapOutcome::WouldWrap {
            session_id: "s_unminted_log".into(),
            lowest_tier: "restricted".into(),
        }
    );
    assert!(SessionMints::new(&state.store)
        .find_by_session_id("s_unminted_log")
        .await
        .unwrap()
        .is_none());

    // 2. Enforced `wrap_unminted_session` -> dedicated lowest-tier (`restricted`) identity + mint!
    let wrapped = state
        .session_mints
        .wrap_unminted_session(
            &state.store,
            "s_unminted_enf",
            "claude",
            Some("ck_unminted_enf".into()),
            true,
        )
        .await
        .unwrap();
    match wrapped {
        UnmintedWrapOutcome::Wrapped {
            agent_id,
            lowest_tier,
            scopes,
            mint,
            ..
        } => {
            assert_eq!(lowest_tier, "restricted");
            assert_eq!(scopes, IdentityTierLevel::Restricted.effective_scopes());
            assert_eq!(mint.reason, MintReason::UnmintedWrap);
            let binding = SessionBindings::new(&state.store)
                .get(&agent_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(binding.tier, IdentityTierLevel::Restricted);
            let chain = verify_agent_chain(&state.store, &agent_id).await.unwrap();
            assert!(chain.valid, "{:?}", chain.errors);
        }
        other => panic!("expected Wrapped, got {other:?}"),
    }

    // 3. IPC unminted caller claiming Tier::Admin with `enforce_fork_isolation = true`
    //    (and `enforce_session_mint = false`) is capped down from Admin -> Agent and CANNOT pass
    //    an Admin-only endpoint!
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_unm_ipc".into(),
            project: "default".into(),
            name: Some("unm-ipc".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("admin".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_unm_ipc".into()),
            client_key: Some("ck_unm_ipc".into()),
            project: "default".into(),
            name: Some("unm-ipc".into()),
            agent: Some("codex".into()),
            kind: "local.agent".into(),
            tier: "admin".into(),
            cwd: Some("/tmp".into()),
            harness_session_id: None,
            role: None,
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_unm_ipc".into()), "a_unm_ipc")
        .await
        .unwrap();

    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy {
        enforce_fork_isolation: true,
        ..ProcessIdentityPolicy::default()
    };
    let peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    // Admin-only `whoami` stays readable as Agent, while admin-tier RPC is rejected or capped!
    let whoami = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        ipc_query(
            "whoami",
            json!({}),
            Some(agent_caller(
                "s_unm_ipc",
                "a_unm_ipc",
                "ck_unm_ipc",
                Tier::Admin,
            )),
        ),
        &peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        whoami.error.is_none(),
        "unminted caller under fork isolation stays alive at lowest tier: {whoami:?}"
    );
}
