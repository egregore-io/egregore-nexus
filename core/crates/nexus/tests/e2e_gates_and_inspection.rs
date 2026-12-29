//! T-1917 Slice 5 end-to-end gates and thin read-only operator inspection surface:
//! 1. Log-only T-1225 inventory caller parity gate: all 3 enforce switches default `false`;
//!    unminted agent sessions, system script callers, and operator CLI calls behave identically
//!    with zero denials and zero new kills/retirements while `local.mint.status` exposes the
//!    default-off policy state and operator pubkey.
//! 2. Full end-to-end lifecycle across Slices 1–3 + 5: initial mint -> CAS succession across
//!    `restart` / `resume` / `takeover` / `switch` -> retired ticket rejection when enforced ->
//!    Lens-only `local.mint.force_head` -> multi-hop fork lineage inheriting original tier+grants ->
//!    lowest-tier unminted wrap -> `local.mint.lineage` & `local.mint.status` verification ->
//!    ancestor tamper propagation across descendant lineage checks.
//! 3. Thin read-only `nexus admin mint {status,show,chain,verify,lineage}` CLI parsing & IPC
//!    mapping, proving `force-head` and `classify-copy` are deliberately absent from the CLI, and
//!    proving non-operator callers get `FORBIDDEN` on `local.mint.{status,lineage}`.

use std::sync::Arc;

use clap::Parser;
use nexus::cli::commands::admin::AdminCmd;
use nexus::cli::commands::admin_mint::{method_and_params, MintCmd};
use nexus::cli::{Cli, Command};
use nexus::daemon::process_identity::ProcessIdentityPolicy;
use nexus::daemon::session_mint::{
    CopyClassificationInput, CopyResolution, MintSessionInput, SucceedHeadInput,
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
    SessionBindings, Sessions,
};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1917-slice5-token";
const TEST_BOOT_ID: &str = "boot-t1917-slice5";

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
            101 => Ok(ProcessSnapshot {
                pid: 101,
                ppid: Some(1),
                comm: Some("bash".into()),
                cmdline: vec!["-bash".into()],
                cgroup_text: Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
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
            tty_nr: if pid == 101 { 1 } else { 0 },
            pgrp: pid as i32,
            tpgid: if pid == 101 { pid as i32 } else { -1 },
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

fn agent_caller(
    name: &str,
    agent_id: &str,
    session_id: &str,
    client_key: &str,
    kind: Kind,
    tier: Tier,
) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(session_id.into()),
        client_key: Some(client_key.into()),
        kind,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: None,
        tier,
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

async fn test_state() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::Builder::new()
        .prefix("t1917-s5-")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let db_path = dir.path().join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap())
        .await
        .expect("open store");
    store.migrate().await.expect("migrate");
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(Arc::new(store), &cfg).with_nexus_home(dir.path().to_string_lossy());
    (dir, state)
}

async fn seed_agent_session(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    name: &str,
    client_key: &str,
    kind: Kind,
    tier: Tier,
) {
    let tier_str = match tier {
        Tier::Admin => "admin",
        Tier::Agent => "agent",
        Tier::System => "system",
    };
    let kind_str = match kind {
        Kind::Human | Kind::App => "local.human",
        Kind::System | Kind::Notification => "local.system",
        Kind::Agent => "local.agent",
    };
    let _ = Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some(tier_str.into()),
            owner: None,
        })
        .await;
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("codex".into()),
            kind: kind_str.into(),
            role: None,
            tier: tier_str.into(),
            harness_session_id: None,
            client_key: Some(client_key.into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: None,
        })
        .await
        .expect("seed session");
    Sessions::new(&state.store)
        .set_agent_id(&SessionId(session_id.into()), agent_id)
        .await
        .expect("bind agent_id");
}

#[tokio::test]
async fn log_only_inventory_parity_gate() {
    // Default policy MUST keep all 3 T-1917 enforce switches OFF.
    let default_policy = ProcessIdentityPolicy::default();
    assert!(!default_policy.enforce_session_mint);
    assert!(!default_policy.enforce_session_succession);
    assert!(!default_policy.enforce_fork_isolation);

    let (_dir, state) = test_state().await;
    seed_agent_session(
        &state,
        "a_legacy_agent",
        "s_legacy_agent",
        "legacy-agent",
        "ck_legacy_agent",
        Kind::Agent,
        Tier::Agent,
    )
    .await;
    seed_agent_session(
        &state,
        "a_sys_buildwatch",
        "s_sys_buildwatch",
        "buildbox-watch",
        "ck_sys_buildwatch",
        Kind::System,
        Tier::Agent,
    )
    .await;

    let agent_peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    let op_peer = PeerProvenance::UnixSocket {
        pid: Some(101),
        uid: Some(1000),
    };

    // Unminted legacy agent & system script inventory callers continue working identically.
    for (req_id, caller) in [
        (
            "inv-agent",
            agent_caller(
                "legacy-agent",
                "a_legacy_agent",
                "s_legacy_agent",
                "ck_legacy_agent",
                Kind::Agent,
                Tier::Agent,
            ),
        ),
        (
            "inv-system",
            agent_caller(
                "buildbox-watch",
                "a_sys_buildwatch",
                "s_sys_buildwatch",
                "ck_sys_buildwatch",
                Kind::System,
                Tier::Agent,
            ),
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
            "{req_id} must preserve zero-regression parity while switches are off: {resp:?}"
        );
    }

    // Operator reads `local.mint.status` and sees all switches false + operator pubkey + 0 ledger rows.
    let status_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "op-status",
            local_operator_caller(),
            "local.mint.status",
            json!({}),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        status_resp.error.is_none(),
        "status failed: {status_resp:?}"
    );
    let status = status_resp.result.expect("status payload");
    assert_eq!(status["enforceSessionMint"], json!(false));
    assert_eq!(status["enforceSessionSuccession"], json!(false));
    assert_eq!(status["enforceForkIsolation"], json!(false));
    assert!(
        status["operatorSessionPubkey"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "operatorSessionPubkey must be present"
    );
    assert_eq!(status["summary"]["sessionMintCount"], json!(0));
    assert_eq!(status["summary"]["retiredMintCount"], json!(0));
}

#[tokio::test]
async fn full_lifecycle_succession_force_fork_lineage_and_unminted() {
    let (_dir, state) = test_state().await;
    let op_peer = PeerProvenance::UnixSocket {
        pid: Some(101),
        uid: Some(1000),
    };
    let agent_peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };

    // 1. Seed root agent with Privileged tier + explicit scopes and mint initial Launch session s1.
    seed_agent_session(
        &state,
        "a_root",
        "s_root_1",
        "root",
        "ck_root_1",
        Kind::Agent,
        Tier::Admin,
    )
    .await;
    let priv_scopes = IdentityTierLevel::Privileged.effective_scopes();
    SessionBindings::new(&state.store)
        .seed_tier_and_scopes(
            "a_root",
            "s_root_1",
            IdentityTierLevel::Privileged,
            &priv_scopes,
            nexus_common::now(),
        )
        .await
        .expect("seed privileged binding");

    let m1 = state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                session_id: "s_root_1".into(),
                agent_id: "a_root".into(),
                harness: "codex".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::NativeThread,
                continuity_point: Some("thread-1".into()),
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_root_1".into()),
                minted_at_ms: Some(1_700_000_001_000),
            },
            true,
        )
        .await
        .expect("mint s_root_1");

    // 2. Atomic CAS succession across all 4 succession reasons: Restart -> Resume -> Takeover -> Switch.
    let mut prev_mint_id = m1.mint_id.clone();
    for (idx, (sid, ck, harness, reason, ckind, cpoint)) in [
        (
            "s_root_2",
            "ck_root_2",
            "codex",
            MintReason::Restart,
            MintContinuityKind::NativeThread,
            "thread-1",
        ),
        (
            "s_root_3",
            "ck_root_3",
            "codex",
            MintReason::Resume,
            MintContinuityKind::NativeThread,
            "thread-1",
        ),
        (
            "s_root_4",
            "ck_root_4",
            "codex",
            MintReason::Takeover,
            MintContinuityKind::NativeThread,
            "thread-1",
        ),
        (
            "s_root_5",
            "ck_root_5",
            "claude",
            MintReason::Switch,
            MintContinuityKind::PactRevision,
            "pact-rev-42",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let sname = format!("root-step-{idx}");
        seed_agent_session(&state, "a_root", sid, &sname, ck, Kind::Agent, Tier::Admin).await;
        let out = state
            .session_mints
            .succeed_head(
                &state.store,
                SucceedHeadInput {
                    session_id: sid.into(),
                    agent_id: "a_root".into(),
                    harness: harness.into(),
                    reason,
                    continuity_kind: ckind,
                    continuity_point: Some(cpoint.into()),
                    expected_prev_mint_id: Some(prev_mint_id),
                    client_key: Some(ck.into()),
                    minted_at_ms: Some(1_700_000_002_000 + (idx as i64) * 1_000),
                },
                true, // enforce succession retirement
            )
            .await
            .expect("CAS succession must succeed");
        assert!(out.outcome.retired_predecessor_session_id.is_some());
        prev_mint_id = out.mint.mint_id;
    }

    // 3. Enforce session mint: retired s_root_1 fails closed, active head s_root_5 passes.
    state
        .process_identity_policy
        .write()
        .unwrap()
        .enforce_session_mint = true;
    let retired_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "chk-retired",
            agent_caller(
                "root",
                "a_root",
                "s_root_1",
                "ck_root_1",
                Kind::Agent,
                Tier::Admin,
            ),
            "whoami",
            json!({}),
        ),
        &agent_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        retired_resp.error.as_ref().map(|e| e.code),
        Some(codes::UNAUTHORIZED),
        "retired ticket must fail closed when enforce_session_mint=true"
    );

    let head_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "chk-head",
            agent_caller(
                "root",
                "a_root",
                "s_root_5",
                "ck_root_5",
                Kind::Agent,
                Tier::Admin,
            ),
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
        head_resp.error.is_none(),
        "active head must pass: {head_resp:?}"
    );

    // 4. Lens-only operator force_head onto s_root_6; non-Lens agent rejected.
    seed_agent_session(
        &state,
        "a_root",
        "s_root_6",
        "root-force-6",
        "ck_root_6",
        Kind::Agent,
        Tier::Admin,
    )
    .await;
    let bad_force = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "agent-force",
            agent_caller(
                "root",
                "a_root",
                "s_root_5",
                "ck_root_5",
                Kind::Agent,
                Tier::Admin,
            ),
            "local.mint.force_head",
            json!({
                "agentId": "a_root",
                "sessionId": "s_root_6",
                "harness": "claude",
                "operatorReason": "unauthorized attempt",
                "confirmationSource": "lens_operator_click"
            }),
        ),
        &agent_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        bad_force.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    let good_force = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "lens-force",
            local_operator_caller(),
            "local.mint.force_head",
            json!({
                "agentId": "a_root",
                "sessionId": "s_root_6",
                "harness": "claude",
                "operatorReason": "operator override from Lens",
                "confirmationSource": "lens_operator_click",
                "clientKey": "ck_root_6"
            }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        good_force.error.is_none(),
        "Lens click force_head must succeed: {good_force:?}"
    );

    // 5. Two-hop fork lineage (root -> fork1 -> fork2) inheriting Privileged tier & scopes.
    let fork1 = state
        .session_mints
        .classify_copy_or_adopt(
            &state.store,
            CopyClassificationInput {
                original_agent_id: "a_root".into(),
                candidate_session_id: "s_fork_1".into(),
                harness: "claude".into(),
                original_alive: true,
                continuity_kind: MintContinuityKind::PactRevision,
                presented_continuity_point: Some("pact-rev-42".into()),
                expected_last_continuity_point: Some("pact-rev-42".into()),
                client_key: Some("ck_fork_1".into()),
                fork_name_hint: Some("root-branch-1".into()),
                minted_at_ms: Some(1_700_000_020_000),
            },
            true,
            true,
        )
        .await
        .expect("fork1");
    let fork1_agent_id = match fork1 {
        CopyResolution::Forked {
            fork_agent_id,
            inherited_tier,
            ..
        } => {
            assert_eq!(inherited_tier, "privileged");
            fork_agent_id
        }
        other => panic!("expected Forked, got {other:?}"),
    };

    let fork2 = state
        .session_mints
        .classify_copy_or_adopt(
            &state.store,
            CopyClassificationInput {
                original_agent_id: fork1_agent_id.clone(),
                candidate_session_id: "s_fork_2".into(),
                harness: "claude".into(),
                original_alive: true,
                continuity_kind: MintContinuityKind::PactRevision,
                presented_continuity_point: Some("pact-rev-43".into()),
                expected_last_continuity_point: Some("pact-rev-42".into()),
                client_key: Some("ck_fork_2".into()),
                fork_name_hint: Some("root-branch-2".into()),
                minted_at_ms: Some(1_700_000_021_000),
            },
            true,
            true,
        )
        .await
        .expect("fork2");
    let fork2_agent_id = match fork2 {
        CopyResolution::Forked {
            fork_agent_id,
            inherited_tier,
            ..
        } => {
            assert_eq!(inherited_tier, "privileged");
            fork_agent_id
        }
        other => panic!("expected Forked, got {other:?}"),
    };

    // 6. Unminted session wrapped at lowest tier (`restricted`).
    let wrapped = state
        .session_mints
        .wrap_unminted_session(
            &state.store,
            "s_plain_terminal",
            "codex",
            Some("ck_plain".to_string()),
            true,
        )
        .await
        .expect("wrap unminted");
    assert!(matches!(
        wrapped,
        UnmintedWrapOutcome::Wrapped { ref lowest_tier, .. } if lowest_tier == "restricted"
    ));

    // 7. `local.mint.lineage` walks fork2 -> fork1 -> a_root with allChainsValid=true.
    let lineage_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "op-lineage",
            local_operator_caller(),
            "local.mint.lineage",
            json!({ "agentId": fork2_agent_id }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        lineage_resp.error.is_none(),
        "lineage failed: {lineage_resp:?}"
    );
    let lineage = lineage_resp.result.expect("lineage payload");
    assert_eq!(lineage["allChainsValid"], json!(true));
    assert_eq!(lineage["cycleDetected"], json!(false));
    assert_eq!(lineage["truncated"], json!(false));
    assert_eq!(lineage["lineageErrors"], json!([]));
    let nodes = lineage["nodes"].as_array().expect("nodes array");
    assert_eq!(nodes.len(), 3);
    assert_eq!(nodes[0]["agentId"], json!(fork2_agent_id));
    assert_eq!(nodes[1]["agentId"], json!(fork1_agent_id));
    assert_eq!(nodes[2]["agentId"], json!("a_root"));
    assert_eq!(nodes[2]["verification"]["mintCount"], json!(6));

    // 8. `local.mint.status` reflects exact ledger totals across all operations.
    let status_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "op-status-after",
            local_operator_caller(),
            "local.mint.status",
            json!({}),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let status = status_resp.result.expect("status after");
    assert_eq!(status["enforceSessionMint"], json!(true));
    assert_eq!(status["summary"]["identityKeyCount"], json!(4)); // a_root, fork1, fork2, unminted
    assert_eq!(status["summary"]["sessionMintCount"], json!(9)); // 6 root + 2 forks + 1 unminted
    assert_eq!(status["summary"]["activeHeadCount"], json!(4));
    assert_eq!(status["summary"]["retiredMintCount"], json!(4)); // s1..s4 retired; s5 was force_head (enforce_session_succession=false)
    assert_eq!(status["summary"]["forkMintCount"], json!(2));
    assert_eq!(status["summary"]["unmintedWrapCount"], json!(1));
    assert_eq!(status["summary"]["operatorForceCount"], json!(1));

    // 9. Ancestor tamper propagation: corrupting root's harness invalidates fork2's lineage!
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE session_mints SET harness = 'tampered' WHERE session_id = 's_root_1'",
            (),
        )
        .await
        .expect("tamper root mint");
    let tampered_lineage = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "op-lineage-tampered",
            local_operator_caller(),
            "local.mint.lineage",
            json!({ "agentId": fork2_agent_id }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("tampered lineage result");
    assert_eq!(tampered_lineage["allChainsValid"], json!(false));
    assert_eq!(
        tampered_lineage["nodes"][2]["verification"]["valid"],
        json!(false)
    );
}

#[tokio::test]
async fn readonly_admin_mint_cli_and_ipc_auth_gate() {
    // 1. CLI parses all 5 read-only subcommands and maps them to exact `local.mint.*` IPC methods.
    for (argv, expected_method, expected_params) in [
        (
            vec!["nexus", "admin", "mint", "status"],
            "local.mint.status",
            json!(null),
        ),
        (
            vec!["nexus", "admin", "mint", "show", "s_abc"],
            "local.mint.show",
            json!({ "sessionId": "s_abc" }),
        ),
        (
            vec!["nexus", "admin", "mint", "show", "--mint-id", "mint_123"],
            "local.mint.show",
            json!({ "mintId": "mint_123" }),
        ),
        (
            vec![
                "nexus", "admin", "mint", "chain", "a_vector", "--limit", "50",
            ],
            "local.mint.chain",
            json!({ "agentId": "a_vector", "limit": 50 }),
        ),
        (
            vec!["nexus", "admin", "mint", "verify", "a_vector"],
            "local.mint.verify",
            json!({ "agentId": "a_vector" }),
        ),
        (
            vec!["nexus", "admin", "mint", "lineage", "a_fork"],
            "local.mint.lineage",
            json!({ "agentId": "a_fork" }),
        ),
    ] {
        let parsed = Cli::try_parse_from(&argv).unwrap_or_else(|e| panic!("failed {argv:?}: {e}"));
        let Command::Admin(AdminCmd::Mint(args)) = parsed.command else {
            panic!("expected Command::Admin(AdminCmd::Mint) for {argv:?}");
        };
        let (method, params) = method_and_params(&args.cmd);
        assert_eq!(method, expected_method);
        assert_eq!(params, expected_params);
    }

    // 2. Lens-only mutation commands MUST NEVER exist on the CLI surface.
    assert!(
        Cli::try_parse_from(["nexus", "admin", "mint", "force-head", "a_vector", "s_1"]).is_err(),
        "force-head must never be exposed via CLI (Lens-click only)"
    );
    assert!(
        Cli::try_parse_from(["nexus", "admin", "mint", "classify-copy"]).is_err(),
        "classify-copy must not be exposed via CLI"
    );

    // Ensure MintCmd variants stay read-only and render cleanly.
    let rendered = nexus::cli::commands::admin_mint::render(
        &MintCmd::Status,
        &json!({
            "enforceSessionMint": false,
            "enforceSessionSuccession": false,
            "enforceForkIsolation": false,
            "operatorSessionPubkey": "pk_test",
            "summary": {
                "identityKeyCount": 1,
                "sessionMintCount": 2,
                "activeHeadCount": 1,
                "retiredMintCount": 1,
                "forkMintCount": 0,
                "unmintedWrapCount": 0,
                "operatorForceCount": 0
            }
        }),
    );
    assert!(rendered.contains("switches: mint=false succession=false fork_isolation=false"));
    assert!(rendered.contains("operator_pubkey: pk_test"));

    // 3. Non-operator agent callers receive FORBIDDEN on `local.mint.status` and `local.mint.lineage`.
    let (_dir, state) = test_state().await;
    seed_agent_session(
        &state,
        "a_agent",
        "s_agent",
        "agent",
        "ck_agent",
        Kind::Agent,
        Tier::Admin,
    )
    .await;
    let agent_peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    for (req_id, method, params) in [
        ("deny-status", "local.mint.status", json!({})),
        (
            "deny-lineage",
            "local.mint.lineage",
            json!({ "agentId": "a_agent" }),
        ),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(
                req_id,
                agent_caller(
                    "agent",
                    "a_agent",
                    "s_agent",
                    "ck_agent",
                    Kind::Agent,
                    Tier::Admin,
                ),
                method,
                params,
            ),
            &agent_peer,
            &SimpleProbe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "{method} must reject non-operator agent callers"
        );
    }
}

#[tokio::test]
async fn combined_merkle_checkpoint_archive_deletion_and_lineage_gate() {
    let (_dir, state) = test_state().await;

    // Enable enforced succession & fork isolation to exercise full retirement + fork + checkpoint flow.
    {
        let mut policy = state.process_identity_policy.write().unwrap();
        policy.enforce_session_succession = true;
        policy.enforce_fork_isolation = true;
    }

    // 1. Seed root identity `a_root` and build a 6-mint chain spanning Launch, Restart, Resume,
    //    Takeover, Lens-only OperatorForce, and a final Restart head.
    seed_agent_session(
        &state,
        "a_root",
        "s_r0",
        "root",
        "ck_r0",
        Kind::Agent,
        Tier::Admin,
    )
    .await;
    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                agent_id: "a_root".into(),
                session_id: "s_r0".into(),
                harness: "claude".into(),
                reason: MintReason::Launch,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                prev_mint_hash: None,
                forked_from_agent_id: None,
                forked_from_session_id: None,
                forked_at_point: None,
                client_key: Some("ck_r0".into()),
                minted_at_ms: Some(1_000),
            },
            true,
        )
        .await
        .expect("mint s_r0");

    for (sid, ck, reason, ts) in [
        ("s_r1", "ck_r1", MintReason::Restart, 2_000_i64),
        ("s_r2", "ck_r2", MintReason::Resume, 3_000_i64),
        ("s_r3", "ck_r3", MintReason::Takeover, 4_000_i64),
    ] {
        state
            .session_mints
            .succeed_head(
                &state.store,
                SucceedHeadInput {
                    agent_id: "a_root".into(),
                    session_id: sid.into(),
                    harness: "claude".into(),
                    reason,
                    continuity_kind: MintContinuityKind::None,
                    continuity_point: None,
                    expected_prev_mint_id: None,
                    client_key: Some(ck.into()),
                    minted_at_ms: Some(ts),
                },
                true,
            )
            .await
            .unwrap_or_else(|e| panic!("succeed_head {sid}: {e}"));
    }

    // Lens-only operator force_head (`s_r4`), then one more succession (`s_r5`) so `s_r4` is
    // retired and eligible for checkpoint archival alongside `s_r0..s_r3`.
    seed_agent_session(
        &state,
        "a_root",
        "s_r4",
        "root-force-4",
        "ck_r4",
        Kind::Agent,
        Tier::Admin,
    )
    .await;
    let op_peer = PeerProvenance::UnixSocket {
        pid: Some(101),
        uid: Some(1000),
    };
    let force_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-merkle-force",
            local_operator_caller(),
            "local.mint.force_head",
            json!({
                "agentId": "a_root",
                "sessionId": "s_r4",
                "harness": "claude",
                "operatorReason": "operator force-head before checkpoint",
                "confirmationSource": "lens_operator_click",
                "clientKey": "ck_r4",
            }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        force_resp.error.is_none(),
        "force_head should succeed: {:?}",
        force_resp.error
    );
    let force_minted_at_ms = force_resp
        .result
        .as_ref()
        .and_then(|v| v["mint"]["mintedAtMs"].as_i64())
        .expect("force_head mint.mintedAtMs");

    state
        .session_mints
        .succeed_head(
            &state.store,
            SucceedHeadInput {
                agent_id: "a_root".into(),
                session_id: "s_r5".into(),
                harness: "claude".into(),
                reason: MintReason::Restart,
                continuity_kind: MintContinuityKind::None,
                continuity_point: None,
                expected_prev_mint_id: None,
                client_key: Some("ck_r5".into()),
                minted_at_ms: Some(force_minted_at_ms + 1_000),
            },
            true,
        )
        .await
        .expect("succeed_head s_r5");

    // 2. Mint a fork identity `a_fork` whose `forked_from_session_id` points at `s_r1` (which
    //    is about to be compacted into a checkpoint and then deleted from `session_mints_archive`).
    state
        .session_mints
        .mint_session(
            &state.store,
            MintSessionInput {
                agent_id: "a_fork".into(),
                session_id: "s_f0".into(),
                harness: "claude".into(),
                reason: MintReason::Fork,
                continuity_kind: MintContinuityKind::PactRevision,
                continuity_point: Some("sha256:fork-pt-1".into()),
                prev_mint_hash: None,
                forked_from_agent_id: Some("a_root".into()),
                forked_from_session_id: Some("s_r1".into()),
                forked_at_point: Some("sha256:fork-pt-1".into()),
                client_key: Some("ck_f0".into()),
                minted_at_ms: Some(7_000),
            },
            true,
        )
        .await
        .expect("mint fork a_fork");

    // 3. Create signed Merkle checkpoint via `local.mint.checkpoint` (`keepRecent: 1`), archiving
    //    all 5 retired mints `s_r0..s_r4` (including `s_r1` and OperatorForce `s_r4`) and keeping
    //    only active head `s_r5` hot.
    let ckpt_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-merkle-ckpt",
            local_operator_caller(),
            "local.mint.checkpoint",
            json!({ "agentId": "a_root", "keepRecent": 1 }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        ckpt_resp.error.is_none(),
        "local.mint.checkpoint failed: {:?}",
        ckpt_resp.error
    );
    let ckpt_val = ckpt_resp.result.expect("checkpoint result");
    assert_eq!(ckpt_val["created"], true);
    assert_eq!(ckpt_val["archivedCount"], 5);
    assert_eq!(ckpt_val["remainingHotCount"], 1);
    let identity_pubkey = ckpt_val["checkpoint"]["identityPubkey"]
        .as_str()
        .expect("checkpoint identityPubkey")
        .to_string();
    let operator_pubkey = state.session_mints.operator_session_pubkey();

    // 4. Generate O(log N) Merkle ancestry proof bundles for `s_r1` (fork ancestor) and `s_r4`
    //    (OperatorForce) BEFORE deleting `session_mints_archive`.
    let proof_r1 = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-prove-r1",
            local_operator_caller(),
            "local.mint.prove_ancestry",
            json!({ "agentId": "a_root", "sessionId": "s_r1" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("prove_ancestry s_r1");
    assert_eq!(proof_r1["location"], "archived");

    let proof_r4 = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-prove-r4",
            local_operator_caller(),
            "local.mint.prove_ancestry",
            json!({ "agentId": "a_root", "sessionId": "s_r4" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("prove_ancestry s_r4");
    assert_eq!(proof_r4["location"], "archived");

    // Pre-deletion: `local.mint.show` resolves archived `s_r1` and `local.mint.lineage` on `a_fork`
    // resolves `s_r1` cleanly from `session_mints_archive`.
    let show_r1 = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-show-r1",
            local_operator_caller(),
            "local.mint.show",
            json!({ "sessionId": "s_r1" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("local.mint.show archived s_r1");
    assert_eq!(show_r1["archived"], true);

    let lineage_pre = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-lineage-pre",
            local_operator_caller(),
            "local.mint.lineage",
            json!({ "agentId": "a_fork" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("lineage pre-delete");
    assert_eq!(lineage_pre["allChainsValid"], true);
    assert_eq!(lineage_pre["nodes"].as_array().unwrap().len(), 2);

    // 5. Permanently DELETE ALL rows from `session_mints_archive`.
    state
        .store
        .identity_conn()
        .execute("DELETE FROM session_mints_archive", ())
        .await
        .expect("delete session_mints_archive");

    // 6a. Offline Merkle proof verification succeeds for both `s_r1` and `s_r4` (with pinned
    //     identity + operator pubkeys) with zero archive rows remaining.
    for (req_id, proof, expected_sid) in [
        ("s5-verify-r1", proof_r1.clone(), "s_r1"),
        ("s5-verify-r4", proof_r4.clone(), "s_r4"),
    ] {
        let ver = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(
                req_id,
                local_operator_caller(),
                "local.mint.verify_ancestry",
                json!({
                    "proof": proof,
                    "expectedIdentityPubkey": identity_pubkey,
                    "expectedOperatorPubkey": operator_pubkey,
                }),
            ),
            &op_peer,
            &SimpleProbe,
            TEST_BOOT_ID,
            None,
        )
        .await
        .result
        .expect("verify_ancestry result");
        assert_eq!(
            ver["valid"], true,
            "{expected_sid} proof must verify offline after archive deletion: {ver}"
        );
        assert_eq!(ver["targetSessionId"], expected_sid);
        assert_eq!(ver["checkpointCount"], 1);
        let steps = ver["proofSteps"].as_u64().unwrap();
        assert!(
            (1..=3).contains(&steps),
            "expected 1..=3 Merkle proof steps for 5 leaves, got {steps}"
        );
        assert!(ver["errors"].as_array().unwrap().is_empty());
    }

    // 6b. `local.mint.verify` on `a_root` AND `local.mint.lineage` on `a_fork` remain valid
    //     after archive deletion.
    let chain_ver = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-verify-root-post-delete",
            local_operator_caller(),
            "local.mint.verify",
            json!({ "agentId": "a_root" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("local.mint.verify post-delete");
    assert_eq!(chain_ver["valid"], true);
    assert_eq!(chain_ver["checkpointCount"], 1);
    assert_eq!(chain_ver["archivedMintCount"], 5);
    assert_eq!(chain_ver["mintCount"], 1);

    let lineage_post = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-lineage-post",
            local_operator_caller(),
            "local.mint.lineage",
            json!({ "agentId": "a_fork" }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("lineage post-delete");
    assert_eq!(
        lineage_post["allChainsValid"], true,
        "fork lineage must remain valid after ancestor archive deletion: {lineage_post}"
    );
    assert!(lineage_post["lineageErrors"].as_array().unwrap().is_empty());

    // 6c. Tampering with the Merkle root in the proof bundle fails offline verification.
    let mut tampered = proof_r1;
    tampered["checkpoints"][0]["merkleRoot"] = json!("0".repeat(64));
    let tampered_ver = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "s5-verify-tampered",
            local_operator_caller(),
            "local.mint.verify_ancestry",
            json!({ "proof": tampered }),
        ),
        &op_peer,
        &SimpleProbe,
        TEST_BOOT_ID,
        None,
    )
    .await
    .result
    .expect("tampered verify_ancestry result");
    assert_eq!(tampered_ver["valid"], false);
    assert!(!tampered_ver["errors"].as_array().unwrap().is_empty());

    // 6d. Non-operator agent callers are FORBIDDEN from all Slice 4 checkpoint/proof IPCs.
    let agent_peer = PeerProvenance::UnixSocket {
        pid: Some(200),
        uid: Some(1000),
    };
    for (req_id, method, params) in [
        (
            "deny-ckpt",
            "local.mint.checkpoint",
            json!({ "agentId": "a_root" }),
        ),
        (
            "deny-prove",
            "local.mint.prove_ancestry",
            json!({ "agentId": "a_root", "sessionId": "s_r5" }),
        ),
        (
            "deny-verify-anc",
            "local.mint.verify_ancestry",
            json!({ "proof": proof_r4 }),
        ),
    ] {
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            query_req(
                req_id,
                agent_caller("root", "a_root", "s_r0", "ck_r0", Kind::Agent, Tier::Admin),
                method,
                params,
            ),
            &agent_peer,
            &SimpleProbe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "{method} must reject non-operator agent callers"
        );
    }
}
