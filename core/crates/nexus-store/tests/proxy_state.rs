use libsql::params;
use nexus_common::new_proxy_route_token;
use nexus_contracts::{
    NativeBirthWitness, PluginInterfaceVersion, ProxyErrorCode, ProxyProtocol, ProxyRouteSuffix,
};
use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::command_intents::NewCommandIntent;
use nexus_store::repos::daemon_state::CORE_EPOCH_KEY;
use nexus_store::repos::proxy_state::{
    ExpectedControlClaim, FirstRequestWitnessState, LeaseStatus, NewProxyGrant, ProxyGrantStatus,
    ProxyLedgerLimits, ProxyState, RebindProxyBinding, ReservationState, ReserveProxyBinding,
    DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS, DEFAULT_PROXY_LEASE_TTL_MS,
};
use nexus_store::repos::{CommandIntents, DaemonState};
use nexus_store::Store;
use std::time::{SystemTime, UNIX_EPOCH};

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

fn unique_db_path(label: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nexus-proxy-state-{label}-{}-{nonce}.db",
        std::process::id()
    ))
}

fn sample_grant(grant_id: &str, digest: &str, listener: &str) -> NewProxyGrant {
    NewProxyGrant {
        grant_id: grant_id.to_string(),
        plugin_id: "egregore.nexus-proxy".to_string(),
        manifest_digest: digest.to_string(),
        interface_version: PluginInterfaceVersion::V1,
        control_endpoint: "unix:///tmp/nexus-proxy.sock".to_string(),
        model_listener: listener.to_string(),
        capabilities: vec!["model.proxy".to_string(), "health".to_string()],
        protocols: vec![
            "anthropic.messages".to_string(),
            "openai.responses".to_string(),
        ],
        control_secret_path: format!("/home/user/.nexus/plugins/{grant_id}/control.secret"),
    }
}

fn sample_witness(thread_id: Option<&str>) -> NativeBirthWitness {
    NativeBirthWitness {
        host_boot_id: "boot-uuid-abc".to_string(),
        pid: 12345,
        pgid: Some(12345),
        start_time_ticks: 887766,
        socket_path: Some("/tmp/runtime/codex.sock".to_string()),
        socket_dev: Some(21),
        socket_ino: Some(9001),
        mux_verified: true,
        exact_native_thread_id: thread_id.map(str::to_string),
        runtime_binding_epoch: 4,
    }
}

fn sample_reserve(
    binding_id: &str,
    grant_id: &str,
    digest: &str,
    core_epoch: u64,
    token: &str,
) -> ReserveProxyBinding {
    ReserveProxyBinding {
        binding_id: binding_id.to_string(),
        grant_id: grant_id.to_string(),
        manifest_digest: digest.to_string(),
        agent_id: "a_1".into(),
        session_id: format!("s_{binding_id}").into(),
        runtime_id: format!("rt_{binding_id}").into(),
        incarnation: format!("b_{binding_id}"),
        launch_generation: 1,
        protocol: ProxyProtocol::OpenaiResponses,
        route_suffix: ProxyRouteSuffix::CodexV1,
        route_token: token.to_string(),
        route_token_path: Some(format!(
            "/home/user/.nexus/plugins/{grant_id}/{binding_id}.token"
        )),
        core_epoch,
        plugin_instance_id: "inst_1".to_string(),
        ownership_revision: 1,
        ttl_ms: DEFAULT_PROXY_LEASE_TTL_MS,
    }
}

#[tokio::test]
async fn core_epoch_advances_atomically_persists_and_fails_closed_on_corruption() {
    let path = unique_db_path("core-epoch");
    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let store = daemon.compatibility_store();
        let state = DaemonState::new(&store);
        state.set_boot_epoch("boot-str-1", 100).await.unwrap();

        assert_eq!(state.current_core_epoch().await.unwrap(), 0);
        assert_eq!(state.advance_core_epoch(101).await.unwrap(), 1);
        assert_eq!(state.advance_core_epoch(102).await.unwrap(), 2);
        assert_eq!(state.current_core_epoch().await.unwrap(), 2);
        // Existing string boot_epoch and per-runtime epoch remain untouched.
        assert_eq!(
            state.boot_epoch().await.unwrap().as_deref(),
            Some("boot-str-1")
        );
        assert_eq!(state.runtime_binding_epoch("rt_1").await.unwrap(), "0");
    }

    {
        let daemon = DaemonStore::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        let store = daemon.compatibility_store();
        let state = DaemonState::new(&store);
        assert_eq!(state.current_core_epoch().await.unwrap(), 2);
        assert_eq!(state.advance_core_epoch(200).await.unwrap(), 3);

        // Corrupt core_epoch -> fail closed on both read and advance.
        store
            .identity_conn()
            .execute(
                "UPDATE daemon_state SET value = 'not-a-u64' WHERE key = ?1",
                params![CORE_EPOCH_KEY],
            )
            .await
            .unwrap();
        assert!(state.current_core_epoch().await.is_err());
        assert!(state.advance_core_epoch(201).await.is_err());

        // Overflow -> fail closed.
        store
            .identity_conn()
            .execute(
                "UPDATE daemon_state SET value = ?2 WHERE key = ?1",
                params![CORE_EPOCH_KEY, u64::MAX.to_string()],
            )
            .await
            .unwrap();
        assert!(state.advance_core_epoch(202).await.is_err());
    }

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn grant_immutability_and_atomic_revocation_retires_bindings() {
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let epoch = daemon.advance_core_epoch(1_000).await.unwrap();
    let proxy = ProxyState::new(&store);

    let g1 = proxy
        .register_grant(
            sample_grant("grant_1", "sha256:manifest_v1", "http://127.0.0.1:4100"),
            1_000,
        )
        .await
        .unwrap();
    assert!(matches!(g1.status, ProxyGrantStatus::Active));

    // Idempotent re-register with identical manifest & listener succeeds.
    proxy
        .register_grant(
            sample_grant("grant_1", "sha256:manifest_v1", "http://127.0.0.1:4100"),
            1_001,
        )
        .await
        .unwrap();

    // Changed manifest_digest or model_listener refuses on the same grant_id.
    assert!(proxy
        .register_grant(
            sample_grant("grant_1", "sha256:manifest_v2", "http://127.0.0.1:4100"),
            1_002,
        )
        .await
        .is_err());
    assert!(proxy
        .register_grant(
            sample_grant("grant_1", "sha256:manifest_v1", "http://127.0.0.1:4999"),
            1_003,
        )
        .await
        .is_err());

    let token = new_proxy_route_token();
    proxy
        .reserve_binding(
            sample_reserve("b1", "grant_1", "sha256:manifest_v1", epoch, &token),
            1_010,
        )
        .await
        .unwrap();
    proxy
        .acknowledge_control_claim("b1", epoch, "inst_1", 1, 1_011)
        .await
        .unwrap();
    proxy
        .materialize_binding("b1", sample_witness(Some("thr_1")), 1_012)
        .await
        .unwrap();

    // Verify raw route_token is NEVER stored in readable SQLite daemon_state.
    let mut rows = store
        .identity_conn()
        .query("SELECT value FROM daemon_state", ())
        .await
        .unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        let val: String = row.get(0).unwrap();
        assert!(
            !val.contains(&token),
            "raw route_token leaked into daemon_state"
        );
    }

    // Revoking grant atomically retires its bindings.
    let retired_count = proxy
        .revoke_grant("grant_1", "operator revoked", 1_020)
        .await
        .unwrap();
    assert_eq!(retired_count, 1);

    let grant_after = proxy.get_grant("grant_1").await.unwrap().unwrap();
    assert!(matches!(
        grant_after.status,
        ProxyGrantStatus::Revoked { .. }
    ));

    let b1 = proxy.get_binding("b1").await.unwrap().unwrap();
    assert!(matches!(
        b1.reservation,
        ReservationState::TerminallyRetired { .. }
    ));
    assert_eq!(
        proxy.check_binding_admission("b1", 1_021).await.unwrap(),
        Err(ProxyErrorCode::ProxyRouteUnenforceable)
    );
}

#[tokio::test]
async fn orthogonal_axes_rebind_witness_preservation_expiry_and_terminal_retirement() {
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let proxy = ProxyState::new(&store);

    proxy
        .register_grant(
            sample_grant("g1", "sha256:m1", "http://127.0.0.1:4100"),
            100,
        )
        .await
        .unwrap();

    let tok_orphan = new_proxy_route_token();
    // Before core_epoch advances (>0), reserve_binding refuses.
    assert!(proxy
        .reserve_binding(
            sample_reserve("orphan", "g1", "sha256:m1", 0, &tok_orphan),
            101
        )
        .await
        .is_err());

    let epoch1 = daemon.advance_core_epoch(105).await.unwrap();
    proxy
        .reserve_binding(
            sample_reserve("orphan", "g1", "sha256:m1", epoch1, &tok_orphan),
            106,
        )
        .await
        .unwrap();
    // Crash recovery rejects activating orphan Pending reservations; retires them terminally.
    let recovered = proxy
        .recover_orphan_pending_reservations("core crashed before birth witness", 110)
        .await
        .unwrap();
    assert_eq!(recovered, vec!["orphan".to_string()]);
    assert!(proxy
        .materialize_binding("orphan", sample_witness(None), 111)
        .await
        .is_err());

    // Normal binding lifecycle.
    let tok_live = new_proxy_route_token();
    let witness = sample_witness(Some("thr_live"));
    proxy
        .reserve_binding(
            sample_reserve("live1", "g1", "sha256:m1", epoch1, &tok_live),
            200,
        )
        .await
        .unwrap();
    // Pending reservation is not yet admissible.
    assert_eq!(
        proxy.check_binding_admission("live1", 201).await.unwrap(),
        Err(ProxyErrorCode::ProxyUnavailable)
    );

    proxy
        .acknowledge_control_claim("live1", epoch1, "inst_1", 1, 202)
        .await
        .unwrap();
    proxy
        .materialize_binding("live1", witness.clone(), 203)
        .await
        .unwrap();
    assert!(proxy
        .check_binding_admission("live1", 204)
        .await
        .unwrap()
        .is_ok());

    // Record first-request witness -> Verified.
    let claim1 = proxy
        .get_binding("live1")
        .await
        .unwrap()
        .unwrap()
        .control_claim_fence();
    proxy
        .mark_first_request_activity_started(
            "live1",
            &claim1,
            205,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .unwrap();
    proxy
        .record_first_request_witness(
            "live1",
            &claim1,
            210,
            ProxyProtocol::OpenaiResponses,
            "op_1",
        )
        .await
        .unwrap();
    let status = proxy
        .check_binding_admission("live1", 211)
        .await
        .unwrap()
        .unwrap();
    assert!(status.witness_verified);

    // Expire lease -> SuspendedExpired (NOT terminal). Verified witness does NOT imply Active lease!
    let expired = proxy
        .expire_leases_as_of(200 + DEFAULT_PROXY_LEASE_TTL_MS)
        .await
        .unwrap();
    assert_eq!(expired, vec!["live1".to_string()]);
    assert_eq!(
        proxy
            .check_binding_admission("live1", 200 + DEFAULT_PROXY_LEASE_TTL_MS)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyRouteExpired)
    );

    // Core restarts (epoch advances 1 -> 2) and plugin restarts (inst_1 -> inst_2).
    let epoch2 = daemon.advance_core_epoch(70_000).await.unwrap();

    // Weak PID-only / partial witness mismatch MUST refuse rebind!
    let mut wrong_ticks = witness.clone();
    wrong_ticks.start_time_ticks += 1;
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "live1".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: wrong_ticks,
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            70_001,
        )
        .await
        .is_err());

    let mut wrong_thread = witness.clone();
    wrong_thread.exact_native_thread_id = Some("thr_other".to_string());
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "live1".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: wrong_thread,
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            70_002,
        )
        .await
        .is_err());

    // Exact full-tuple witness rebind succeeds, preserves Verified witness, and leaves lease SuspendedExpired.
    let rebound = proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "live1".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: witness.clone(),
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            70_003,
        )
        .await
        .unwrap();
    assert!(matches!(
        rebound.witness,
        FirstRequestWitnessState::Verified { .. }
    ));
    assert_eq!(rebound.lease.status, LeaseStatus::SuspendedExpired);
    assert!(!rebound.control_claim.acked);

    // Ack + renew restores Active admission, retaining Verified witness.
    proxy
        .acknowledge_control_claim("live1", epoch2, "inst_2", 2, 70_004)
        .await
        .unwrap();
    assert_eq!(
        proxy
            .check_binding_admission("live1", 70_005)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyRouteExpired)
    );
    proxy
        .renew_lease(
            "live1",
            epoch2,
            "inst_2",
            2,
            DEFAULT_PROXY_LEASE_TTL_MS,
            70_006,
        )
        .await
        .unwrap();
    let resumed = proxy
        .check_binding_admission("live1", 70_007)
        .await
        .unwrap()
        .unwrap();
    assert!(resumed.witness_verified);

    // Terminal retirement is irreversible.
    let claim2 = proxy
        .get_binding("live1")
        .await
        .unwrap()
        .unwrap()
        .control_claim_fence();
    proxy
        .retire_binding("live1", &claim2, "runtime exited", 70_100)
        .await
        .unwrap();
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "live1".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: witness,
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_3".to_string(),
                new_ownership_revision: 3,
            },
            70_101,
        )
        .await
        .is_err());
    assert!(proxy
        .renew_lease(
            "live1",
            epoch2,
            "inst_2",
            2,
            DEFAULT_PROXY_LEASE_TTL_MS,
            70_102
        )
        .await
        .is_err());
}

#[tokio::test]
async fn witness_deadline_quarantine_and_bounded_ledger_capacity() {
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let epoch = daemon.advance_core_epoch(1_000).await.unwrap();
    let proxy = ProxyState::with_limits(
        &store,
        ProxyLedgerLimits {
            max_grants: 2,
            max_bindings: 2,
        },
    );

    proxy
        .register_grant(
            sample_grant("g1", "sha256:m1", "http://127.0.0.1:4100"),
            1_000,
        )
        .await
        .unwrap();
    proxy
        .register_grant(
            sample_grant("g2", "sha256:m2", "http://127.0.0.1:4101"),
            1_001,
        )
        .await
        .unwrap();
    assert!(proxy
        .register_grant(
            sample_grant("g3", "sha256:m3", "http://127.0.0.1:4102"),
            1_002,
        )
        .await
        .is_err());

    let t1 = new_proxy_route_token();
    let t2 = new_proxy_route_token();
    let t3 = new_proxy_route_token();
    let witness = sample_witness(Some("thr_a"));

    proxy
        .reserve_binding(sample_reserve("b1", "g1", "sha256:m1", epoch, &t1), 1_010)
        .await
        .unwrap();
    proxy
        .acknowledge_control_claim("b1", epoch, "inst_1", 1, 1_011)
        .await
        .unwrap();
    proxy
        .materialize_binding("b1", witness.clone(), 1_012)
        .await
        .unwrap();
    let b1_claim = proxy
        .get_binding("b1")
        .await
        .unwrap()
        .unwrap()
        .control_claim_fence();
    proxy
        .mark_first_request_activity_started(
            "b1",
            &b1_claim,
            1_020,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .unwrap();

    // Missing witness past 15s deadline -> QuarantinedUnenforceable.
    let quarantined = proxy
        .sweep_expired_witness_deadlines(1_020 + DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS + 1)
        .await
        .unwrap();
    assert_eq!(quarantined, vec!["b1".to_string()]);
    assert_eq!(
        proxy
            .check_binding_admission("b1", 1_020 + DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS + 2)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyRouteUnenforceable)
    );

    proxy
        .reserve_binding(sample_reserve("b2", "g1", "sha256:m1", epoch, &t2), 1_030)
        .await
        .unwrap();
    // Bounded ledger capacity refuses 3rd admission rather than evicting live/quarantined fences.
    assert!(proxy
        .reserve_binding(sample_reserve("b3", "g1", "sha256:m1", epoch, &t3), 1_031)
        .await
        .is_err());

    // Retire b1 and prune only retired entries older than cutoff; b2 remains intact.
    proxy
        .retire_binding("b1", &b1_claim, "stopped", 2_000)
        .await
        .unwrap();
    assert_eq!(
        proxy
            .prune_terminally_retired_before(1_999, 2_100)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        proxy
            .prune_terminally_retired_before(2_000, 2_101)
            .await
            .unwrap(),
        1
    );
    // Now b3 fits!
    proxy
        .reserve_binding(sample_reserve("b3", "g1", "sha256:m1", epoch, &t3), 2_102)
        .await
        .unwrap();
    assert!(proxy.get_binding("b2").await.unwrap().is_some());
}

#[tokio::test]
async fn stale_captured_claim_fences_witness_quarantine_retire_and_suspend() {
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let epoch1 = daemon.advance_core_epoch(1_000).await.unwrap();
    let proxy = ProxyState::new(&store);
    proxy
        .register_grant(
            sample_grant("g1", "sha256:m1", "http://127.0.0.1:4100"),
            1_000,
        )
        .await
        .unwrap();

    let tok = new_proxy_route_token();
    let witness = sample_witness(Some("thr_cas"));
    proxy
        .reserve_binding(
            sample_reserve("b_cas", "g1", "sha256:m1", epoch1, &tok),
            1_010,
        )
        .await
        .unwrap();
    let b1 = proxy
        .acknowledge_control_claim("b_cas", epoch1, "inst_1", 1, 1_011)
        .await
        .unwrap();
    proxy
        .materialize_binding("b_cas", witness.clone(), 1_012)
        .await
        .unwrap();
    let stale_claim_epoch1 = b1.control_claim_fence();

    // Variant A: same-epoch, new plugin instance + new ownership_revision.
    proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_cas".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: witness.clone(),
                new_core_epoch: epoch1,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            1_020,
        )
        .await
        .unwrap();
    let claim_rev2 = proxy
        .acknowledge_control_claim("b_cas", epoch1, "inst_2", 2, 1_021)
        .await
        .unwrap()
        .control_claim_fence();

    // Stale claim (epoch1/inst_1/rev1) MUST be rejected on every async-fenced mutation.
    assert!(proxy
        .mark_first_request_activity_started(
            "b_cas",
            &stale_claim_epoch1,
            1_022,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .is_err());
    assert!(proxy
        .record_first_request_witness(
            "b_cas",
            &stale_claim_epoch1,
            1_023,
            ProxyProtocol::OpenaiResponses,
            "op_stale",
        )
        .await
        .is_err());
    assert!(proxy
        .quarantine_unenforceable("b_cas", &stale_claim_epoch1, "stale err", 1_024, true)
        .await
        .is_err());
    assert!(proxy
        .suspend_expired_lease("b_cas", &stale_claim_epoch1, 1_025)
        .await
        .is_err());
    assert!(proxy
        .retire_binding("b_cas", &stale_claim_epoch1, "stale retire", 1_026)
        .await
        .is_err());

    // Variant B: advance epoch (epoch1 -> epoch2) and rebind to rev3; stale rev2 is rejected.
    let epoch2 = daemon.advance_core_epoch(1_030).await.unwrap();
    proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_cas".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: witness,
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_3".to_string(),
                new_ownership_revision: 3,
            },
            1_031,
        )
        .await
        .unwrap();
    let claim_rev3 = proxy
        .acknowledge_control_claim("b_cas", epoch2, "inst_3", 3, 1_032)
        .await
        .unwrap()
        .control_claim_fence();

    assert!(proxy
        .record_first_request_witness(
            "b_cas",
            &claim_rev2,
            1_033,
            ProxyProtocol::OpenaiResponses,
            "op_stale_rev2",
        )
        .await
        .is_err());
    assert!(proxy
        .retire_binding("b_cas", &claim_rev2, "stale rev2 retire", 1_034)
        .await
        .is_err());

    // Matching current claim succeeds cleanly.
    proxy
        .mark_first_request_activity_started(
            "b_cas",
            &claim_rev3,
            1_035,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .unwrap();
    let verified = proxy
        .record_first_request_witness(
            "b_cas",
            &claim_rev3,
            1_036,
            ProxyProtocol::OpenaiResponses,
            "op_curr_rev3",
        )
        .await
        .unwrap();
    assert!(matches!(
        verified.witness,
        FirstRequestWitnessState::Verified {
            observed_at_ms: 1_036,
            ..
        }
    ));
    let wrong_manifest_claim = ExpectedControlClaim {
        manifest_digest: "sha256:other".to_string(),
        ..claim_rev3.clone()
    };
    assert!(proxy
        .retire_binding("b_cas", &wrong_manifest_claim, "wrong manifest", 1_037)
        .await
        .is_err());
    let retired = proxy
        .retire_binding("b_cas", &claim_rev3, "current retire", 1_038)
        .await
        .unwrap();
    assert!(matches!(
        retired.reservation,
        ReservationState::TerminallyRetired { .. }
    ));
}

#[tokio::test]
async fn recoverable_witness_timeout_rebinds_before_and_after_sweep_while_permanent_remains_refused(
) {
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let epoch1 = daemon.advance_core_epoch(1_000).await.unwrap();
    let proxy = ProxyState::new(&store);
    proxy
        .register_grant(
            sample_grant("g1", "sha256:m1", "http://127.0.0.1:4100"),
            1_000,
        )
        .await
        .unwrap();

    // 1. Pre-sweep expired Pending deadline resets on exact same-native rebind so it can rearm.
    let tok1 = new_proxy_route_token();
    let w1 = sample_witness(Some("thr_pre_sweep"));
    proxy
        .reserve_binding(
            sample_reserve("b_pre", "g1", "sha256:m1", epoch1, &tok1),
            1_010,
        )
        .await
        .unwrap();
    let c1 = proxy
        .acknowledge_control_claim("b_pre", epoch1, "inst_1", 1, 1_011)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .materialize_binding("b_pre", w1.clone(), 1_012)
        .await
        .unwrap();
    proxy
        .mark_first_request_activity_started("b_pre", &c1, 1_020, 5_000)
        .await
        .unwrap();

    // Outage crosses 5s deadline (6_020) before sweep; old claim cannot record late witness.
    assert!(proxy
        .record_first_request_witness(
            "b_pre",
            &c1,
            6_021,
            ProxyProtocol::OpenaiResponses,
            "op_late",
        )
        .await
        .is_err());

    let epoch2 = daemon.advance_core_epoch(7_000).await.unwrap();
    let rebound_pre = proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_pre".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: w1.clone(),
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            7_001,
        )
        .await
        .unwrap();
    assert_eq!(
        rebound_pre.witness,
        FirstRequestWitnessState::Pending {
            activity_started_at_ms: None,
            deadline_ms: None,
        }
    );
    let c1_new = proxy
        .acknowledge_control_claim("b_pre", epoch2, "inst_2", 2, 7_002)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .mark_first_request_activity_started("b_pre", &c1_new, 7_003, 5_000)
        .await
        .unwrap();
    let v1 = proxy
        .record_first_request_witness(
            "b_pre",
            &c1_new,
            7_100,
            ProxyProtocol::OpenaiResponses,
            "op_fresh_1",
        )
        .await
        .unwrap();
    assert!(matches!(
        v1.witness,
        FirstRequestWitnessState::Verified { .. }
    ));

    // 2. Post-sweep recoverable quarantine allows exact same-native rebind + fresh witness, while
    //    changed-native witness and permanent/retired bindings stay refused.
    let tok2 = new_proxy_route_token();
    let w2 = sample_witness(Some("thr_post_sweep"));
    proxy
        .reserve_binding(
            sample_reserve("b_post", "g1", "sha256:m1", epoch2, &tok2),
            8_000,
        )
        .await
        .unwrap();
    let c2 = proxy
        .acknowledge_control_claim("b_post", epoch2, "inst_1", 1, 8_001)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .materialize_binding("b_post", w2.clone(), 8_002)
        .await
        .unwrap();
    proxy
        .mark_first_request_activity_started("b_post", &c2, 8_010, 5_000)
        .await
        .unwrap();
    let swept = proxy.sweep_expired_witness_deadlines(13_011).await.unwrap();
    assert_eq!(swept, vec!["b_post".to_string()]);
    assert_eq!(
        proxy
            .check_binding_admission("b_post", 13_012)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyRouteUnenforceable)
    );

    let epoch3 = daemon.advance_core_epoch(14_000).await.unwrap();
    let mut wrong_w2 = w2.clone();
    wrong_w2.pid += 1;
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_post".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: wrong_w2,
                new_core_epoch: epoch3,
                new_plugin_instance_id: "inst_3".to_string(),
                new_ownership_revision: 2,
            },
            14_001,
        )
        .await
        .is_err());

    let rebound_post = proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_post".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: w2.clone(),
                new_core_epoch: epoch3,
                new_plugin_instance_id: "inst_3".to_string(),
                new_ownership_revision: 2,
            },
            14_002,
        )
        .await
        .unwrap();
    assert_eq!(
        rebound_post.witness,
        FirstRequestWitnessState::Pending {
            activity_started_at_ms: None,
            deadline_ms: None,
        }
    );
    let c2_new = proxy
        .acknowledge_control_claim("b_post", epoch3, "inst_3", 2, 14_003)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .mark_first_request_activity_started("b_post", &c2_new, 14_004, 5_000)
        .await
        .unwrap();
    proxy
        .record_first_request_witness(
            "b_post",
            &c2_new,
            14_200,
            ProxyProtocol::OpenaiResponses,
            "op_fresh_2",
        )
        .await
        .unwrap();

    // 3. Permanent unenforceability (recoverable=false) and terminal retirement refuse rebind.
    let tok3 = new_proxy_route_token();
    let w3 = sample_witness(Some("thr_perm"));
    proxy
        .reserve_binding(
            sample_reserve("b_perm", "g1", "sha256:m1", epoch3, &tok3),
            15_000,
        )
        .await
        .unwrap();
    let c3 = proxy
        .acknowledge_control_claim("b_perm", epoch3, "inst_1", 1, 15_001)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .materialize_binding("b_perm", w3.clone(), 15_002)
        .await
        .unwrap();
    proxy
        .quarantine_unenforceable("b_perm", &c3, "native instance mismatch", 15_003, false)
        .await
        .unwrap();
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_perm".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: w3,
                new_core_epoch: epoch3,
                new_plugin_instance_id: "inst_4".to_string(),
                new_ownership_revision: 2,
            },
            15_004,
        )
        .await
        .is_err());

    proxy
        .retire_binding("b_post", &c2_new, "stopped", 15_010)
        .await
        .unwrap();
    assert!(proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_post".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: w2,
                new_core_epoch: epoch3,
                new_plugin_instance_id: "inst_4".to_string(),
                new_ownership_revision: 3,
            },
            15_011,
        )
        .await
        .is_err());
}

#[tokio::test]
async fn epoch_advance_before_rebind_rejects_obsolete_destructive_mutations_and_preserves_recovery()
{
    let store = migrated().await;
    let daemon = DaemonState::new(&store);
    let epoch1 = daemon.advance_core_epoch(1_000).await.unwrap();
    let proxy = ProxyState::new(&store);
    proxy
        .register_grant(
            sample_grant("g1", "sha256:m1", "http://127.0.0.1:4100"),
            1_000,
        )
        .await
        .unwrap();

    let tok = new_proxy_route_token();
    let witness = sample_witness(Some("thr_epoch_adv"));
    proxy
        .reserve_binding(
            sample_reserve("b_epoch", "g1", "sha256:m1", epoch1, &tok),
            1_010,
        )
        .await
        .unwrap();
    let b1 = proxy
        .acknowledge_control_claim("b_epoch", epoch1, "inst_1", 1, 1_011)
        .await
        .unwrap();
    proxy
        .materialize_binding("b_epoch", witness.clone(), 1_012)
        .await
        .unwrap();
    let claim_epoch1 = b1.control_claim_fence();

    let intents = CommandIntents::new(&store);
    intents
        .insert_pending(NewCommandIntent {
            command_id: "cmd_pending_b_epoch".to_string(),
            kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
            project: "default".to_string(),
            caller_name: "operator".to_string(),
            caller_session_id: Some("s_operator".to_string()),
            caller_agent_id: None,
            caller_runtime_id: Some("s_operator".to_string()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("local.human".to_string()),
            caller_tier: None,
            idempotency_key: None,
            request_json: serde_json::json!({
                "agentId": "a_1",
                "expectedSessionId": "s_b_epoch",
                "text": "keep alive"
            })
            .to_string(),
            created_at: 1_015,
        })
        .await
        .unwrap();

    // Advance durable core_epoch (1 -> 2) BEFORE B rebinds the still-epoch-1 binding.
    let epoch2 = daemon.advance_core_epoch(1_020).await.unwrap();
    assert_eq!(epoch2, epoch1 + 1);

    // Every destructive/claim-fenced mutation with obsolete epoch-1 claim MUST fail cleanly
    // without mutating reservation, lease, witness, or cancelling pending intents.
    assert!(proxy
        .suspend_expired_lease("b_epoch", &claim_epoch1, 1_021)
        .await
        .is_err());
    assert!(proxy
        .mark_first_request_activity_started(
            "b_epoch",
            &claim_epoch1,
            1_022,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .is_err());
    assert!(proxy
        .record_first_request_witness(
            "b_epoch",
            &claim_epoch1,
            1_023,
            ProxyProtocol::OpenaiResponses,
            "op_stale_epoch1",
        )
        .await
        .is_err());
    assert!(proxy
        .quarantine_unenforceable("b_epoch", &claim_epoch1, "stale quarantine", 1_024, false)
        .await
        .is_err());
    assert!(proxy
        .quarantine_unenforceable_and_cancel_intents(
            "b_epoch",
            &claim_epoch1,
            "stale atomic quarantine",
            1_025,
            false,
        )
        .await
        .is_err());
    assert!(proxy
        .retire_binding("b_epoch", &claim_epoch1, "stale retire", 1_026)
        .await
        .is_err());

    let row_after_stale = proxy.get_binding("b_epoch").await.unwrap().unwrap();
    assert!(matches!(
        row_after_stale.reservation,
        ReservationState::Materialized(_)
    ));
    assert_eq!(row_after_stale.lease.status, LeaseStatus::Active);
    assert!(matches!(
        row_after_stale.witness,
        FirstRequestWitnessState::Pending {
            activity_started_at_ms: None,
            deadline_ms: None,
        }
    ));
    assert_eq!(row_after_stale.control_claim.core_epoch, epoch1);
    assert_eq!(
        intents
            .get("cmd_pending_b_epoch")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );

    // Same-native B rebinds cleanly to epoch 2, acknowledges, and completes witness/retirement.
    let rebound = proxy
        .rebind_binding(
            RebindProxyBinding {
                binding_id: "b_epoch".to_string(),
                grant_id: "g1".to_string(),
                manifest_digest: "sha256:m1".to_string(),
                expected_witness: witness.clone(),
                new_core_epoch: epoch2,
                new_plugin_instance_id: "inst_2".to_string(),
                new_ownership_revision: 2,
            },
            1_030,
        )
        .await
        .unwrap();
    assert_eq!(rebound.control_claim.core_epoch, epoch2);
    let claim_epoch2 = proxy
        .acknowledge_control_claim("b_epoch", epoch2, "inst_2", 2, 1_031)
        .await
        .unwrap()
        .control_claim_fence();
    proxy
        .mark_first_request_activity_started(
            "b_epoch",
            &claim_epoch2,
            1_032,
            DEFAULT_FIRST_REQUEST_WITNESS_DEADLINE_MS,
        )
        .await
        .unwrap();
    let verified = proxy
        .record_first_request_witness(
            "b_epoch",
            &claim_epoch2,
            1_033,
            ProxyProtocol::OpenaiResponses,
            "op_curr_epoch2",
        )
        .await
        .unwrap();
    assert!(matches!(
        verified.witness,
        FirstRequestWitnessState::Verified { .. }
    ));

    // Coherent retained-witness admission passes for current claim and rejects stale/mismatched
    // claims, advanced epochs, expired leases, and revoked grants.
    assert!(proxy
        .verify_coherent_retained_witness_admission("b_epoch", &claim_epoch2, 1_034)
        .await
        .unwrap()
        .is_ok());
    assert_eq!(
        proxy
            .verify_coherent_retained_witness_admission("b_epoch", &claim_epoch1, 1_034)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyUnavailable)
    );
    assert_eq!(
        proxy
            .verify_coherent_retained_witness_admission(
                "b_epoch",
                &claim_epoch2,
                1_010 + DEFAULT_PROXY_LEASE_TTL_MS,
            )
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyRouteExpired)
    );

    // Administrative revoke_grant remains independent of claim-epoch fencing even across epochs.
    let epoch3 = daemon.advance_core_epoch(1_040).await.unwrap();
    assert_eq!(epoch3, epoch2 + 1);
    assert_eq!(
        proxy
            .verify_coherent_retained_witness_admission("b_epoch", &claim_epoch2, 1_041)
            .await
            .unwrap(),
        Err(ProxyErrorCode::ProxyUnavailable)
    );
    assert_eq!(
        proxy
            .revoke_grant("g1", "admin cleanup across epoch", 1_042)
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        proxy
            .get_binding("b_epoch")
            .await
            .unwrap()
            .unwrap()
            .reservation,
        ReservationState::TerminallyRetired { .. }
    ));
}
