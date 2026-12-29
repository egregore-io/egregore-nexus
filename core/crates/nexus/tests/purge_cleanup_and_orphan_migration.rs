//! T-1778 regression tests:
//! 1. Purging an agent (`delete_agent`) deletes its `identity_sessions` capsules, settles &
//!    dead-letters its undelivered `delivery_obligations` (`recipient_purged`), and projects
//!    `delivery.settled` (`state = "error"`, `errorCode = "recipient_purged"`) to Gateway.
//! 2. Rolling back a staged registration (`AgentRuntimes::remove_staged_registration_with_settlement`)
//!    deletes `identity_sessions` and settles `delivery_obligations` when the generated agent row
//!    is deleted, without harming an existing agent when only a staged sibling runtime rolls back.
//! 3. Safe one-time boot orphan migration (`reconcile_purged_agent_orphans_once`) prunes existing
//!    orphan `identity_sessions` and settles orphan `delivery_obligations` (projecting
//!    `recipient_purged` to Gateway), leaves live and archived agents untouched, and runs once.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus_common::{now, Config};
use nexus_contracts::{AgentId, Caller, GatewayProjectionKind, Locality, SessionId, Tier};
use nexus_store::repos::{
    AgentRuntimes, Agents, DeliveryObligations, IdentitySessions, NewAgent, NewAgentRuntime,
    NewDeliveryObligation, NewIdentitySession, NewSession, SessionBindings, Sessions,
    PURGED_AGENT_ORPHAN_MIGRATION_KEY, RECIPIENT_PURGED_ERROR_CODE, RECIPIENT_PURGED_ERROR_REASON,
};
use nexus_store::DaemonStore;

fn unique_split_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nx-t1778-{label}-{}-{nanos}.db",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn unsupervised_config() -> Config {
    let mut c = Config::default();
    c.revive_on_startup = false;
    c
}

fn human_admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_human_admin".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn sample_obligation_payload(message_id: &str) -> String {
    serde_json::json!({
        "message": {
            "id": message_id,
            "project": "default",
            "from": "triage",
            "scope": "dm",
            "body": "urgent handoff",
            "provenance": { "from": "triage", "kind": "agent", "locality": "local" },
            "createdAt": now()
        },
        "deliveryTiming": "interrupt",
        "producer": "a_s_sender"
    })
    .to_string()
}

#[tokio::test]
async fn delete_agent_purges_identity_sessions_and_settles_obligations_visible_to_sender() {
    let path = unique_split_path("delete-agent");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let ts = now();

    // Register a target agent with an identity_sessions capsule, a bus_positions row,
    // and two unsettled delivery_obligations (one bus-backed, one direct DM).
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_s_purged_target".into(),
            project: "default".into(),
            name: Some("target".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_purged_target".into(),
            agent_id: "a_s_purged_target".into(),
            harness: "agy".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("offline".into()),
            active: false,
        })
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: "s_purged_target".into(),
            agent_id: "a_s_purged_target".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some("/tmp".into()),
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();
    let sid = Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_purged_target".into()),
            project: "default".into(),
            name: Some("target".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            client_key: None,
            agent: Some("agy".into()),
            harness_session_id: None,
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&sid, "a_s_purged_target")
        .await
        .unwrap();

    for mid in ["m_bus_1", "m_dm_2"] {
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: mid.into(),
                recipient_agent_id: "a_s_purged_target".into(),
                recipient_runtime_id: Some("s_purged_target".into()),
                payload_json: sample_obligation_payload(mid),
                dedupe_key: format!("delivery:{mid}:a_s_purged_target"),
                attempt: 0,
                state: "pending".into(),
                created_at: ts,
            })
            .await
            .unwrap();
    }

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    let resp = state
        .delete_agent(
            &human_admin_caller(),
            Some(&AgentId("a_s_purged_target".into())),
            "target",
        )
        .await
        .expect("delete_agent should succeed");
    assert_eq!(resp.status, "deleted");

    // Verify zero leftover identity_sessions or delivery_obligations.
    let capsules = IdentitySessions::new(&store).list().await.unwrap();
    assert!(
        capsules
            .iter()
            .all(|c| c.agent_id != "a_s_purged_target" && c.runtime_id != "s_purged_target"),
        "purge must delete identity_sessions rows"
    );
    let remaining_obligations = DeliveryObligations::new(&store)
        .pending_for_agent("a_s_purged_target")
        .await
        .unwrap();
    assert!(
        remaining_obligations.is_empty(),
        "purge must settle and remove pending delivery_obligations"
    );

    // Verify bus_dead captured both obligations with reason = 'recipient_purged' and bus_positions is empty.
    let mut dead_rows = store
        .identity_conn()
        .query(
            "SELECT message_id, reason FROM bus_dead WHERE consumer = 'a_s_purged_target' ORDER BY message_id ASC",
            (),
        )
        .await
        .unwrap();
    let mut dead_entries = Vec::new();
    while let Some(dead) = dead_rows.next().await.unwrap() {
        let dead_mid: String = dead.get(0).unwrap();
        let dead_reason: String = dead.get(1).unwrap();
        dead_entries.push((dead_mid, dead_reason));
    }
    assert_eq!(
        dead_entries,
        vec![
            (
                "m_bus_1".to_string(),
                RECIPIENT_PURGED_ERROR_CODE.to_string()
            ),
            (
                "m_dm_2".to_string(),
                RECIPIENT_PURGED_ERROR_CODE.to_string()
            ),
        ]
    );
    let mut remaining_positions = store
        .identity_conn()
        .query(
            "SELECT COUNT(*) FROM bus_positions WHERE consumer = 'a_s_purged_target'",
            (),
        )
        .await
        .unwrap();
    let pos_count: i64 = remaining_positions
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(
        pos_count, 0,
        "purge must clear bus_positions for purged recipient"
    );

    // Verify Gateway received DeliverySettled(error, recipient_purged) for both messages.
    let mut settled_mids = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while settled_mids.len() < 2 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled
                    && event.payload["recipientAgentId"] == "a_s_purged_target" =>
            {
                assert_eq!(event.payload["state"], "error");
                assert_eq!(event.payload["errorCode"], RECIPIENT_PURGED_ERROR_CODE);
                assert_eq!(event.payload["errorReason"], RECIPIENT_PURGED_ERROR_REASON);
                assert_eq!(event.payload["errorDetails"]["source"], "agent_purge");
                settled_mids.push(event.payload["messageId"].as_str().unwrap().to_string());
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    settled_mids.sort();
    assert_eq!(
        settled_mids,
        vec!["m_bus_1".to_string(), "m_dm_2".to_string()],
        "sender must receive delivery.settled(error, recipient_purged) for every pending message"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn staged_registration_rollback_cleans_identity_sessions_and_obligations() {
    let path = unique_split_path("rollback-staged");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let ts = now();

    // Case A: generated agent rolled back -> cleans agent, runtime, identity_sessions, obligations.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_s_staged".into(),
            project: "default".into(),
            name: Some("staged".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_staged".into(),
            agent_id: "a_s_staged".into(),
            harness: "agy".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("offline".into()),
            active: false,
        })
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: "s_staged".into(),
            agent_id: "a_s_staged".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some("/tmp".into()),
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_staged_1".into(),
            recipient_agent_id: "a_s_staged".into(),
            recipient_runtime_id: Some("s_staged".into()),
            payload_json: sample_obligation_payload("m_staged_1"),
            dedupe_key: "delivery:m_staged_1:a_s_staged".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: ts,
        })
        .await
        .unwrap();

    let settled = AgentRuntimes::new(&store)
        .remove_staged_registration_with_settlement("s_staged", Some("a_s_staged"))
        .await
        .unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].message_id, "m_staged_1");
    assert!(Agents::new(&store)
        .find_by_id("a_s_staged")
        .await
        .unwrap()
        .is_none());
    assert!(IdentitySessions::new(&store)
        .list()
        .await
        .unwrap()
        .is_empty());
    assert!(DeliveryObligations::new(&store)
        .pending()
        .await
        .unwrap()
        .is_empty());

    // Case B: existing agent with primary runtime + failed sibling runtime rollback.
    // Must remove ONLY the sibling runtime's capsule and preserve the agent & its pending message.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_s_existing".into(),
            project: "default".into(),
            name: Some("existing".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    for (rid, active) in [("s_primary", true), ("s_sibling_fail", false)] {
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: rid.into(),
                agent_id: "a_s_existing".into(),
                harness: "agy".into(),
                cwd: Some("/tmp".into()),
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active,
            })
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: rid.into(),
                agent_id: "a_s_existing".into(),
                project: "default".into(),
                harness: "agy".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some("/tmp".into()),
                native_resume_key: None,
                client_key: None,
            })
            .await
            .unwrap();
    }
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_existing_1".into(),
            recipient_agent_id: "a_s_existing".into(),
            recipient_runtime_id: Some("s_primary".into()),
            payload_json: sample_obligation_payload("m_existing_1"),
            dedupe_key: "delivery:m_existing_1:a_s_existing".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: ts,
        })
        .await
        .unwrap();

    let settled_b = AgentRuntimes::new(&store)
        .remove_staged_registration_with_settlement("s_sibling_fail", Some("a_s_existing"))
        .await
        .unwrap();
    assert!(settled_b.is_empty());
    assert!(Agents::new(&store)
        .find_by_id("a_s_existing")
        .await
        .unwrap()
        .is_some());
    let caps = IdentitySessions::new(&store).list().await.unwrap();
    assert_eq!(caps.len(), 1);
    assert_eq!(caps[0].runtime_id, "s_primary");
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending_for_agent("a_s_existing")
            .await
            .unwrap()
            .len(),
        1
    );

    drop(store);
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn one_time_orphan_migration_cleans_existing_orphans_and_preserves_live_and_archived() {
    let path = unique_split_path("orphan-migration");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let ts = now();

    // 1. Live agent (must be preserved completely).
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_s_live".into(),
            project: "default".into(),
            name: Some("live".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: "s_live".into(),
            agent_id: "a_s_live".into(),
            project: "default".into(),
            harness: "claude".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some("/tmp".into()),
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_live_1".into(),
            recipient_agent_id: "a_s_live".into(),
            recipient_runtime_id: Some("s_live".into()),
            payload_json: sample_obligation_payload("m_live_1"),
            dedupe_key: "delivery:m_live_1:a_s_live".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: ts,
        })
        .await
        .unwrap();

    // 2. Archived agent with session_binding (must NOT be misclassified as recipient_purged).
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_s_archived".into(),
            project: "default".into(),
            name: Some("archived".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    SessionBindings::new(&store)
        .archive("a_s_archived", ts + 1)
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_archived_1".into(),
            recipient_agent_id: "a_s_archived".into(),
            recipient_runtime_id: Some("s_archived".into()),
            payload_json: sample_obligation_payload("m_archived_1"),
            dedupe_key: "delivery:m_archived_1:a_s_archived".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: ts,
        })
        .await
        .unwrap();

    // 3. Three orphan identity_sessions rows (no row in `agents`).
    for i in 1..=3 {
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: format!("s_orphan_{i}"),
                agent_id: format!("a_s_orphan_{i}"),
                project: "default".into(),
                harness: "agy".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some("/tmp".into()),
                native_resume_key: None,
                client_key: None,
            })
            .await
            .unwrap();
    }

    // 4. Two orphan delivery_obligations for a previously purged agent (like old vector on 8.3.47).
    for mid in ["m_orphan_1", "m_orphan_2"] {
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: mid.into(),
                recipient_agent_id: "a_s_orphan_1".into(),
                recipient_runtime_id: Some("s_orphan_1".into()),
                payload_json: sample_obligation_payload(mid),
                dedupe_key: format!("delivery:{mid}:a_s_orphan_1"),
                attempt: 0,
                state: "pending".into(),
                created_at: ts - 5000,
            })
            .await
            .unwrap();
    }

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Wait for boot migration to project both settled orphan obligations.
    let mut migrated_mids = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while migrated_mids.len() < 2 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled
                    && event.payload["recipientAgentId"] == "a_s_orphan_1" =>
            {
                assert_eq!(event.payload["state"], "error");
                assert_eq!(event.payload["errorCode"], RECIPIENT_PURGED_ERROR_CODE);
                assert_eq!(
                    event.payload["errorDetails"]["source"],
                    "purged_agent_orphan_migration"
                );
                migrated_mids.push(event.payload["messageId"].as_str().unwrap().to_string());
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    migrated_mids.sort();
    assert_eq!(
        migrated_mids,
        vec!["m_orphan_1".to_string(), "m_orphan_2".to_string()]
    );

    // Only live capsule remains in identity_sessions (all 3 orphans pruned).
    let caps = IdentitySessions::new(&store).list().await.unwrap();
    assert_eq!(caps.len(), 1);
    assert_eq!(caps[0].agent_id, "a_s_live");

    // Live obligation preserved; orphan obligations gone.
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending_for_agent("a_s_live")
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(DeliveryObligations::new(&store)
        .pending_for_agent("a_s_orphan_1")
        .await
        .unwrap()
        .is_empty());

    // Durable daemon_state marker exists.
    let mut marker = store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key = ?1",
            libsql::params![PURGED_AGENT_ORPHAN_MIGRATION_KEY],
        )
        .await
        .unwrap();
    let val: String = marker
        .next()
        .await
        .unwrap()
        .expect("marker row")
        .get(0)
        .unwrap();
    assert!(val.contains("\"prunedIdentitySessions\":3"));
    assert!(val.contains("\"settledObligations\":2"));

    // Second invocation is a strict no-op (one-time guarantee: never masks future corruption).
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: "s_future_anomaly".into(),
            agent_id: "a_s_future_anomaly".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some("/tmp".into()),
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();
    let second = state.reconcile_purged_agent_orphans_once().await.unwrap();
    assert!(second.already_migrated);
    assert_eq!(second.pruned_identity_sessions, 0);
    assert!(second.settled_obligations.is_empty());
    assert_eq!(IdentitySessions::new(&store).list().await.unwrap().len(), 2);

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}
