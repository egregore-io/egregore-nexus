//! T-1917 Slice 4 integration tests:
//! - Append-only signed `session_mint_checkpoints` chain over RFC 6962-style domain-separated
//!   SHA-256 Merkle roots
//! - Atomic compaction of strictly retired non-head prefix links into `session_mints_archive`
//!   (including Slice 2 `OperatorForce` override fields)
//! - O(log N) Merkle inclusion proof generator (`local.mint.prove_ancestry`) verified at N=1024
//!   (exactly 10 steps) and odd leaf counts (CVE-2012-2459 odd-leaf duplication immunity)
//! - Pure offline verifier (`verify_ancestry_offline` / `local.mint.verify_ancestry`) working
//!   completely without `session_mints_archive` (verified after deleting all archive rows)
//! - Full tamper/forgery rejection, head/unretired protection, archived `session_id` uniqueness,
//!   retired ticket replay protection, operator/gateway ACL gating, and split-authority
//!   `DaemonStore` schema migration

use std::sync::Arc;

use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::session_mint::{
    verify_agent_chain, verify_caller_ticket, ForceHeadInput, MintSessionInput, MintTicketStatus,
    SucceedHeadInput,
};
use nexus::daemon::session_mint_checkpoint::{
    build_merkle_inclusion_proof, compute_merkle_root, create_checkpoint, prove_ancestry,
    verify_ancestry_offline, verify_merkle_inclusion_proof, AncestryProofBundle,
    AncestryTargetLocation, AncestryVerificationReport, CreateCheckpointInput,
    CreateCheckpointOutcome, MerkleProofSide, ProveAncestryInput,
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
    Agents, MintContinuityKind, MintReason, NewAgent, NewSession, SessionMintCheckpoints,
    SessionMints, Sessions,
};
use nexus_store::{DaemonStore, Store};
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1917-slice4-token";
const TEST_BOOT_ID: &str = "boot-t1917-slice4";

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
                    "0::/user.slice/user-1000.slice/nexus-pty-runner-200-1.scope\n".into(),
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
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::log_only();
    state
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

async fn dispatch_ipc(
    state: &AppState,
    method: &str,
    params: serde_json::Value,
    caller: DaemonIpcCaller,
    pid: u32,
) -> nexus_contracts::DaemonIpcResponse {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: format!("req-{method}"),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };
    let prov = PeerProvenance::UnixSocket {
        pid: Some(pid),
        uid: Some(1000),
    };
    daemon_ipc::handle_request_with_key_proof(
        state,
        TEST_IPC_TOKEN,
        req,
        &prov,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
}

async fn seed_agent_and_session(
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

#[tokio::test]
async fn checkpoint_chain_compaction_operator_force_preservation_and_offline_verify_without_archive()
{
    let state = test_state().await;
    let agent_id = "a_runner_ckpt";

    // Build a 15-mint chain including a Slice 2 OperatorForce override at index 8.
    let mut minted_ids = Vec::new();
    let mut minted_sessions = Vec::new();
    for i in 0..15usize {
        let sid = format!("s_runner_{i:02}");
        let ck = format!("ck_runner_{i:02}");
        let ts = 1_700_000_000_000i64 + (i as i64) * 1_000;
        let mint = if i == 8 {
            state
                .session_mints
                .force_head(
                    &state.store,
                    ForceHeadInput {
                        session_id: sid.clone(),
                        agent_id: agent_id.into(),
                        harness: "claude".into(),
                        operator_reason: "owner recovery click".into(),
                        continuity_kind: MintContinuityKind::PactRevision,
                        continuity_point: Some("rev-8".into()),
                        expected_prev_mint_id: minted_ids.last().cloned(),
                        client_key: Some(ck),
                        minted_at_ms: Some(ts),
                    },
                    true,
                )
                .await
                .unwrap()
                .mint
        } else {
            state
                .session_mints
                .succeed_head(
                    &state.store,
                    SucceedHeadInput {
                        session_id: sid.clone(),
                        agent_id: agent_id.into(),
                        harness: "codex".into(),
                        reason: if i == 0 {
                            MintReason::Launch
                        } else {
                            MintReason::Restart
                        },
                        continuity_kind: if i == 0 {
                            MintContinuityKind::None
                        } else {
                            MintContinuityKind::NativeThread
                        },
                        continuity_point: if i == 0 {
                            None
                        } else {
                            Some(format!("thread-{i}"))
                        },
                        expected_prev_mint_id: minted_ids.last().cloned(),
                        client_key: Some(ck),
                        minted_at_ms: Some(ts),
                    },
                    true,
                )
                .await
                .unwrap()
                .mint
        };
        minted_ids.push(mint.mint_id);
        minted_sessions.push(sid);
    }

    // 1. Compact first 6 retired mints into checkpoint seq_no=0 via local.mint.checkpoint IPC.
    let resp0 = dispatch_ipc(
        &state,
        "local.mint.checkpoint",
        json!({ "agentId": agent_id, "maxMints": 6, "keepRecent": 3 }),
        operator_caller(),
        101,
    )
    .await;
    assert!(resp0.error.is_none(), "checkpoint 0 error: {:?}", resp0.error);
    let out0: CreateCheckpointOutcome = serde_json::from_value(resp0.result.unwrap()).unwrap();
    assert!(out0.created);
    assert_eq!(out0.archived_count, 6);
    assert_eq!(out0.remaining_hot_count, 9);
    let cp0 = out0.checkpoint.unwrap();
    assert_eq!(cp0.seq_no, 0);
    assert!(cp0.prev_checkpoint_hash.is_none());
    assert!(cp0.prev_range_to_mint_hash.is_none());
    assert_eq!(cp0.from_mint_id, minted_ids[0]);
    assert_eq!(cp0.to_mint_id, minted_ids[5]);

    // 2. Compact next 6 retired mints (indices 6..=11, including OperatorForce index 8) into seq_no=1.
    let resp1 = dispatch_ipc(
        &state,
        "local.mint.checkpoint",
        json!({ "agentId": agent_id, "maxMints": 6, "keepRecent": 3 }),
        operator_caller(),
        101,
    )
    .await;
    assert!(resp1.error.is_none(), "checkpoint 1 error: {:?}", resp1.error);
    let out1: CreateCheckpointOutcome = serde_json::from_value(resp1.result.unwrap()).unwrap();
    assert!(out1.created);
    assert_eq!(out1.archived_count, 6);
    assert_eq!(out1.remaining_hot_count, 3);
    let cp1 = out1.checkpoint.unwrap();
    assert_eq!(cp1.seq_no, 1);
    assert_eq!(
        cp1.prev_checkpoint_hash.as_deref(),
        Some(cp0.checkpoint_hash.as_str())
    );
    assert_eq!(
        cp1.prev_range_to_mint_hash.as_deref(),
        Some(cp0.to_mint_hash.as_str())
    );
    assert_eq!(cp1.from_mint_id, minted_ids[6]);
    assert_eq!(cp1.to_mint_id, minted_ids[11]);

    // 3. Another checkpoint with keepRecent=3 is a clean idempotent no-op.
    let resp2 = dispatch_ipc(
        &state,
        "local.mint.checkpoint",
        json!({ "agentId": agent_id, "keepRecent": 3 }),
        operator_caller(),
        101,
    )
    .await;
    let out2: CreateCheckpointOutcome = serde_json::from_value(resp2.result.unwrap()).unwrap();
    assert!(!out2.created);
    assert_eq!(out2.archived_count, 0);
    assert_eq!(out2.remaining_hot_count, 3);

    // 4. `local.mint.show` resolves archived mints with checkpoint placement + OperatorForce preserved.
    let show_archived = dispatch_ipc(
        &state,
        "local.mint.show",
        json!({ "sessionId": minted_sessions[8] }),
        operator_caller(),
        101,
    )
    .await;
    assert!(show_archived.error.is_none());
    let show_val = show_archived.result.unwrap();
    assert_eq!(show_val["archived"], json!(true));
    assert_eq!(show_val["checkpointId"], json!(cp1.checkpoint_id));
    assert_eq!(show_val["leafIndex"], json!(2));
    assert_eq!(show_val["verification"]["valid"], json!(true));
    assert_eq!(
        show_val["mint"]["operatorOverrideReason"],
        json!("owner recovery click")
    );

    // 5. Generate O(log N) ancestry proof bundles via `local.mint.prove_ancestry` for:
    //    - genesis (cp0 leaf 0)
    //    - OperatorForce mint (cp1 leaf 2)
    //    - cp1 final leaf (cp1 leaf 5)
    //    - current active head (hot tail)
    let mut bundles: Vec<AncestryProofBundle> = Vec::new();
    for target_sid in [
        &minted_sessions[0],
        &minted_sessions[8],
        &minted_sessions[11],
        &minted_sessions[14],
    ] {
        let prove_resp = dispatch_ipc(
            &state,
            "local.mint.prove_ancestry",
            json!({ "agentId": agent_id, "sessionId": target_sid }),
            operator_caller(),
            101,
        )
        .await;
        assert!(
            prove_resp.error.is_none(),
            "prove_ancestry({target_sid}) failed: {:?}",
            prove_resp.error
        );
        let bundle: AncestryProofBundle =
            serde_json::from_value(prove_resp.result.unwrap()).unwrap();
        bundles.push(bundle);
    }

    assert_eq!(bundles[0].location, AncestryTargetLocation::Archived);
    assert_eq!(bundles[1].location, AncestryTargetLocation::Archived);
    assert_eq!(bundles[2].location, AncestryTargetLocation::Archived);
    assert_eq!(bundles[3].location, AncestryTargetLocation::Active);
    assert!(bundles[0].merkle_proof.as_ref().unwrap().siblings.len() <= 3);
    assert!(bundles[1].merkle_proof.as_ref().unwrap().siblings.len() <= 3);
    assert!(bundles[3].merkle_proof.is_none());

    // 6. COMPLETELY WIPE `session_mints_archive` so zero archive rows remain in SQLite!
    state
        .store
        .identity_conn()
        .execute("DELETE FROM session_mints_archive", ())
        .await
        .unwrap();

    // 7. Offline verifier AND `local.mint.verify_ancestry` IPC AND `local.mint.verify` ALL PASS
    //    with ZERO archive rows present!
    let operator_pk = state.session_mints.operator_session_pubkey();
    let identity_pk = bundles[0].identity_key.identity_pubkey.clone();
    for bundle in &bundles {
        let direct = verify_ancestry_offline(bundle, Some(&identity_pk), Some(&operator_pk));
        assert!(
            direct.valid,
            "offline verify failed for {}: {:?}",
            bundle.target_mint.session_id, direct.errors
        );
        assert_eq!(direct.checkpoint_count, 2);
        assert_eq!(direct.active_tail_count, 3);

        let ipc_verify = dispatch_ipc(
            &state,
            "local.mint.verify_ancestry",
            json!({
                "proof": bundle,
                "expectedIdentityPubkey": identity_pk,
                "expectedOperatorPubkey": operator_pk,
            }),
            operator_caller(),
            101,
        )
        .await;
        assert!(ipc_verify.error.is_none());
        let report: AncestryVerificationReport =
            serde_json::from_value(ipc_verify.result.unwrap()).unwrap();
        assert!(report.valid, "IPC verify_ancestry failed: {:?}", report.errors);
    }

    let chain_verify = verify_agent_chain(&state.store, agent_id).await.unwrap();
    assert!(
        chain_verify.valid,
        "verify_agent_chain failed after archive wipe: {:?}",
        chain_verify.errors
    );
    assert_eq!(chain_verify.checkpoint_count, 2);
    assert_eq!(chain_verify.archived_mint_count, 12);
    assert_eq!(chain_verify.mint_count, 3);
}

#[tokio::test]
async fn merkle_proof_is_o_log_n_at_scale_and_odd_leaf_counts_resist_second_preimage() {
    // 1. Odd and non-power-of-two sizes: every leaf verifies cleanly and odd-leaf duplication
    //    produces a strictly distinct Merkle root (CVE-2012-2459 immunity).
    for n in [1usize, 2, 3, 5, 7, 13, 17] {
        let leaves: Vec<String> = (0..n).map(|i| format!("{i:064x}")).collect();
        let root = compute_merkle_root(&leaves).unwrap();
        let max_steps = if n <= 1 {
            0
        } else {
            (usize::BITS - (n - 1).leading_zeros()) as usize
        };
        for idx in 0..n {
            let proof = build_merkle_inclusion_proof("ckpt_test", 0, &leaves, idx).unwrap();
            assert!(
                proof.siblings.len() <= max_steps,
                "n={n} idx={idx} depth {} exceeded ceil(log2(n))={max_steps}",
                proof.siblings.len()
            );
            verify_merkle_inclusion_proof(&proof, &leaves[idx], &root, n).unwrap();
        }
        if n % 2 == 1 {
            let mut duplicated = leaves.clone();
            duplicated.push(leaves[n - 1].clone());
            let dup_root = compute_merkle_root(&duplicated).unwrap();
            assert_ne!(
                root, dup_root,
                "odd-leaf list of size {n} must never collide with duplicated-last-leaf root"
            );
        }
    }

    // 2. O(log N) scale test: N = 1024 leaves -> proof has strictly 10 sibling hashes!
    let n = 1024usize;
    let leaves: Vec<String> = (0..n).map(|i| format!("{:064x}", i + 1)).collect();
    let root = compute_merkle_root(&leaves).unwrap();
    for idx in [0usize, 1, 333, 511, 512, 1023] {
        let proof = build_merkle_inclusion_proof("ckpt_1024", 0, &leaves, idx).unwrap();
        assert_eq!(
            proof.siblings.len(),
            10,
            "N=1024 Merkle inclusion proof must have exactly log2(1024)=10 sibling hashes"
        );
        verify_merkle_inclusion_proof(&proof, &leaves[idx], &root, n).unwrap();
    }
}

#[tokio::test]
async fn offline_verifier_rejects_all_tampering_and_forgery_vectors() {
    let state = test_state().await;
    let agent_id = "a_tamper_test";

    let mut prev_id = None;
    for i in 0..10usize {
        let receipt = state
            .session_mints
            .succeed_head(
                &state.store,
                SucceedHeadInput {
                    session_id: format!("s_t_{i}"),
                    agent_id: agent_id.into(),
                    harness: "codex".into(),
                    reason: if i == 0 {
                        MintReason::Launch
                    } else {
                        MintReason::Restart
                    },
                    continuity_kind: MintContinuityKind::None,
                    continuity_point: None,
                    expected_prev_mint_id: prev_id.clone(),
                    client_key: Some(format!("ck_t_{i}")),
                    minted_at_ms: Some(1_700_000_000_000 + (i as i64) * 100),
                },
                true,
            )
            .await
            .unwrap();
        prev_id = Some(receipt.mint.mint_id);
    }

    // Two checkpoints (4 + 4), leaving 2 hot mints.
    create_checkpoint(
        &state.store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(2),
            max_mints: Some(4),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    create_checkpoint(
        &state.store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(2),
            max_mints: Some(4),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let valid_bundle = prove_ancestry(
        &state.store,
        ProveAncestryInput {
            agent_id: agent_id.into(),
            session_id: Some("s_t_2".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(verify_ancestry_offline(&valid_bundle, None, None).valid);

    // 1. Tampered mint payload field.
    let mut b = valid_bundle.clone();
    b.target_mint.harness = "claude".into();
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 2. Corrupted Merkle sibling hash.
    let mut b = valid_bundle.clone();
    b.merkle_proof.as_mut().unwrap().siblings[0].hash = "00".repeat(32);
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 3. Flipped Merkle sibling side.
    let mut b = valid_bundle.clone();
    let step = &mut b.merkle_proof.as_mut().unwrap().siblings[0];
    step.position = match step.position {
        MerkleProofSide::Left => MerkleProofSide::Right,
        MerkleProofSide::Right => MerkleProofSide::Left,
    };
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 4. Truncated Merkle proof steps.
    let mut b = valid_bundle.clone();
    b.merkle_proof.as_mut().unwrap().siblings.pop();
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 5. Tampered checkpoint merkle_root.
    let mut b = valid_bundle.clone();
    b.checkpoints[0].merkle_root = "ff".repeat(32);
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 6. Dropped checkpoint (seq_no gap / missing cp1 breaks active_tail bridge).
    let mut b = valid_bundle.clone();
    b.checkpoints.pop();
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 7. Tampered active_tail bridge link.
    let mut b = valid_bundle.clone();
    b.active_tail[0].prev_mint_hash = Some("aa".repeat(32));
    assert!(!verify_ancestry_offline(&b, None, None).valid);

    // 8. Wrong expected identity pubkey / operator pubkey.
    assert!(!verify_ancestry_offline(&valid_bundle, Some("wrong-pk"), None).valid);
    assert!(!verify_ancestry_offline(&valid_bundle, None, Some("wrong-op-pk")).valid);
}

#[tokio::test]
async fn security_invariants_head_never_archived_archive_uniqueness_retired_replay_and_acl() {
    let state = test_state().await;
    let agent_id = "a_sec_ckpt";
    seed_agent_and_session(&state, agent_id, "s_sec_0", "sec-agent-0", "ck_sec_0").await;
    seed_agent_and_session(&state, agent_id, "s_sec_1", "sec-agent-1", "ck_sec_1").await;

    // Mint 2 sessions WITHOUT retiring predecessor (log-only enforce_succession=false).
    let m0 = state
        .session_mints
        .succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_sec_0".into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                expected_prev_mint_id: None,
                client_key: Some("ck_sec_0".into()),
                minted_at_ms: Some(1_700_000_000_000),
            },
            false,
        )
        .await
        .unwrap()
        .mint;
    let _m1 = state
        .session_mints
        .succeed_head(
            &state.store,
            SucceedHeadInput {
                session_id: "s_sec_1".into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                reason: MintReason::Restart,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                expected_prev_mint_id: Some(m0.mint_id.clone()),
                client_key: Some("ck_sec_1".into()),
                minted_at_ms: Some(1_700_000_001_000),
            },
            false,
        )
        .await
        .unwrap()
        .mint;

    // 1. Unretired prefix is NOT archived.
    let noop = create_checkpoint(
        &state.store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!noop.created);
    assert_eq!(noop.archived_count, 0);

    // Retire s_sec_0 -> now s_sec_0 archives cleanly while current head s_sec_1 stays hot!
    SessionMints::new(&state.store)
        .retire_mint("s_sec_0", 1_700_000_002_000, "superseded")
        .await
        .unwrap();
    let ck = create_checkpoint(
        &state.store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(ck.created);
    assert_eq!(ck.archived_count, 1);
    assert_eq!(ck.remaining_hot_count, 1);

    // 2. Current head is NEVER archived even if caller asks for keep_recent = 0.
    let head_safe = create_checkpoint(
        &state.store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(0),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!head_safe.created);
    assert_eq!(head_safe.remaining_hot_count, 1);

    // 3. Re-minting an archived `session_id` fails with Conflict ("one ID, one session" survives archival).
    let dup = state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_sec_0".into(),
                agent_id: agent_id.into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_reused".into()),
                minted_at_ms: Some(1_700_000_003_000),
            },
            false,
        )
        .await;
    assert!(
        matches!(dup, Err(nexus_common::NexusError::Conflict(_))),
        "re-minting an archived session_id must fail with Conflict, got: {dup:?}"
    );

    // 4. Presenting an archived retired session's ticket reports Retired (NEVER Unminted!).
    let ticket_status = verify_caller_ticket(&state.store, "s_sec_0", "ck_sec_0")
        .await
        .unwrap();
    assert!(
        matches!(ticket_status, MintTicketStatus::Retired { .. }),
        "archived retired mint ticket must remain Retired, got: {ticket_status:?}"
    );

    // 5. Agent callers are FORBIDDEN from all Slice 4 `local.mint.*` IPC endpoints.
    let agent = agent_caller("sec-agent-1", agent_id, "s_sec_1", "ck_sec_1");
    for (method, params) in [
        ("local.mint.checkpoint", json!({ "agentId": agent_id })),
        (
            "local.mint.prove_ancestry",
            json!({ "agentId": agent_id, "sessionId": "s_sec_0" }),
        ),
        ("local.mint.verify_ancestry", json!({})),
    ] {
        let resp = dispatch_ipc(&state, method, params, agent.clone(), 200).await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "agent caller must be FORBIDDEN on {method}: {resp:?}"
        );
    }

    // 6. Default posture enforces all identity switches; log_only() preserves legacy mode.
    let policy = ProcessIdentityPolicy::default();
    assert!(policy.enforce_session_mint);
    assert!(policy.enforce_session_succession);
    let log_only = ProcessIdentityPolicy::log_only();
    assert!(!log_only.enforce_session_mint);
    assert!(!log_only.enforce_session_succession);
}

#[tokio::test]
async fn split_authority_daemon_store_migrates_checkpoint_and_archive_tables() {
    let dir = tempfile::tempdir().unwrap();
    let daemon_store = DaemonStore::open_with_transport(
        dir.path().join("nexus.db").to_str().unwrap(),
        dir.path().join("transport.db").to_str().unwrap(),
    )
    .await
    .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let agent_id = "a_split_ckpt";
    let mut prev = None;
    for i in 0..4usize {
        let r = state
            .session_mints
            .succeed_head(
                &store,
                SucceedHeadInput {
                    session_id: format!("s_sp_{i}"),
                    agent_id: agent_id.into(),
                    harness: "codex".into(),
                    reason: if i == 0 {
                        MintReason::Launch
                    } else {
                        MintReason::Restart
                    },
                    continuity_kind: MintContinuityKind::None,
                    continuity_point: None,
                    expected_prev_mint_id: prev.clone(),
                    client_key: Some(format!("ck_sp_{i}")),
                    minted_at_ms: Some(1_700_000_000_000 + (i as i64) * 500),
                },
                true,
            )
            .await
            .unwrap();
        prev = Some(r.mint.mint_id);
    }

    let ck = create_checkpoint(
        &store,
        &state.session_mints,
        CreateCheckpointInput {
            agent_id: agent_id.into(),
            keep_recent: Some(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(ck.created);
    assert_eq!(ck.archived_count, 3);
    assert_eq!(
        SessionMintCheckpoints::new(&store)
            .list_checkpoints(agent_id)
            .await
            .unwrap()
            .len(),
        1
    );

    let bundle = prove_ancestry(
        &store,
        ProveAncestryInput {
            agent_id: agent_id.into(),
            session_id: Some("s_sp_1".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    store
        .identity_conn()
        .execute("DELETE FROM session_mints_archive", ())
        .await
        .unwrap();
    let report = verify_ancestry_offline(&bundle, None, None);
    assert!(report.valid, "split-store offline verify failed: {:?}", report.errors);
}
