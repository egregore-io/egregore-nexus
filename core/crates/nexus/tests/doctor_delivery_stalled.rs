//! Tests for `agents_doctor` delivery-stall detection and recovery clearing.

use std::sync::Arc;

use nexus::daemon::app::agents_doctor::AgentsDoctorRequest;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{HarnessId, MessageId, SessionId};
use nexus_store::repos::{Agents, DeveloperEvents, Inbox, NewAgent};
use nexus_store::DaemonStore;

const PROJECT: &str = "default";

async fn open_split_state(
    prefix: &str,
) -> (tempfile::TempDir, Arc<nexus_store::Store>, AppState) {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in("/tmp")
        .expect("create work directory");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let config = Config::default();
    let state = AppState::wire_pty(store.clone(), &config);
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state.plugin_manager.mark_boot_migrations_settled();
    (dir, store, state)
}

async fn register_agent(
    state: &AppState,
    store: &Arc<nexus_store::Store>,
    agent_id: &str,
    session_id: &SessionId,
    name: &str,
    client_key: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: PROJECT.into(),
            name: Some(name.into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("create agent");
    state
        .register_and_wake(
            session_id,
            agent_id,
            Some(name),
            PROJECT,
            HarnessId::new("other").expect("harness id"),
            None,
            client_key,
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .expect("register and wake agent");
}

async fn insert_message_and_enqueue(
    store: &Arc<nexus_store::Store>,
    message_id: &str,
    recipient: &SessionId,
    created_at: i64,
    state: &str,
) {
    store
        .conn
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, to_name, summary, body, provenance, project, created_at) \
             VALUES (?1, 'sender', 'dm', 'worker', 'summary', 'body', '{}', ?2, ?3)",
            libsql::params![message_id, PROJECT, created_at],
        )
        .await
        .expect("insert message");
    Inbox::new(store)
        .enqueue(&MessageId(message_id.into()), recipient)
        .await
        .expect("enqueue in_flight");
    if state != "pending" {
        store
            .conn
            .execute(
                "UPDATE in_flight SET state = ?1, delivered_at = CASE WHEN ?1 IN ('delivered', 'acked') THEN ?2 ELSE NULL END \
                 WHERE message_id = ?3 AND recipient_session = ?4",
                libsql::params![state, created_at, message_id, recipient.0.as_str()],
            )
            .await
            .expect("update in_flight state");
    }
}

async fn record_stall_event(
    store: &Arc<nexus_store::Store>,
    name: &str,
    session_id: &SessionId,
    message_id: &str,
    created_at: i64,
) {
    let data = serde_json::json!({
        "message_id": message_id,
        "reason": "input_gate_busy",
        "consecutive_deferrals": 5,
        "action": "Inspect the harness input gate and queued messages before retrying manually",
        "status": "retrying",
    })
    .to_string();
    DeveloperEvents::new(store)
        .append_agent_lifecycle_with_data(
            name,
            session_id,
            "delivery_stalled",
            Some("stalled"),
            Some(&data),
            created_at,
        )
        .await
        .expect("append delivery_stalled");
}

#[tokio::test]
async fn delivery_stalled_clears_once_stalled_message_is_delivered() {
    let (_dir, store, state) = open_split_state("doctor-stall-recovered").await;
    let sid = SessionId("s_doctor_stall_recovered".into());
    register_agent(&state, &store, "a_doctor_stall_recovered", &sid, "worker-a", "ck_stall_a")
        .await;

    let now_ms = nexus_common::now();
    insert_message_and_enqueue(&store, "m_stalled_then_delivered", &sid, now_ms - 5_000, "pending")
        .await;
    record_stall_event(&store, "worker-a", &sid, "m_stalled_then_delivered", now_ms - 4_000).await;

    // While the stalled message is still pending in_flight, doctor reports delivery_stalled=true.
    let while_pending = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-a".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor while pending");
    assert!(
        while_pending.agents[0].delivery_stalled,
        "expected deliveryStalled=true while stalled message is still pending"
    );

    assert_eq!(while_pending.agents[0].pending_deliveries, 1);
    assert_eq!(
        while_pending.agents[0].oldest_pending_age_ms,
        Some(while_pending.checked_at_ms - (now_ms - 5_000))
    );

    // A verified read-only local program can see the warning, without admin
    // authority or access to doctor details.
    let reader = nexus_contracts::Caller {
        agent_id: Some("a_reader".into()),
        session: SessionId("s_reader".into()),
        name: "reader".into(),
        project: PROJECT.into(),
        tier: nexus_contracts::Tier::System,
        locality: nexus_contracts::Locality::Local,
        access: Some("system:local_program_read".into()),
        principal_id: None,
    };
    let roster = || nexus::daemon::routing::route_request(
        &state, Some(reader.clone()), nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "agents.roster".into(),
            params: None,
        },
    );
    let read_health = |result: serde_json::Value| {
        result["agents"].as_array().unwrap().iter()
            .find(|r| r["sessionId"] == sid.0).unwrap()["health"].clone()
    };
    let health = read_health(roster().await.result.unwrap());
    assert_eq!(health["state"], "unhealthy");
    assert_eq!(health["pendingDeliveries"], 1);
    assert!(health["reasons"].as_array().unwrap().contains(&serde_json::json!("delivery_stalled")));

    // Once the message is delivered, the recent stall row must no longer hold deliveryStalled=true.
    store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'delivered', delivered_at = ?1 WHERE message_id = ?2",
            libsql::params![now_ms, "m_stalled_then_delivered"],
        )
        .await
        .expect("mark message delivered");

    let after_delivery = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-a".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor after delivery");
    assert!(
        !after_delivery.agents[0].delivery_stalled,
        "expected deliveryStalled=false after stalled message was delivered"
    );

    let recovered = read_health(roster().await.result.unwrap());
    assert!(recovered.get("pendingDeliveries").is_none());
    assert!(!recovered["reasons"].as_array().unwrap().contains(&serde_json::json!("delivery_stalled")));

    // Also verify acked state remains cleared.
    store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'acked', acked_at = ?1 WHERE message_id = ?2",
            libsql::params![now_ms, "m_stalled_then_delivered"],
        )
        .await
        .expect("mark message acked");
    let after_ack = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-a".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor after ack");
    assert!(!after_ack.agents[0].delivery_stalled);

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn delivery_stalled_ignores_delivered_stall_with_unrelated_pending() {
    let (_dir, store, state) = open_split_state("doctor-stall-unrelated").await;
    let sid = SessionId("s_doctor_stall_unrelated".into());
    register_agent(&state, &store, "a_doctor_stall_unrelated", &sid, "worker-b", "ck_stall_b")
        .await;

    let now_ms = nexus_common::now();
    insert_message_and_enqueue(&store, "m_old_recovered", &sid, now_ms - 10_000, "delivered").await;
    record_stall_event(&store, "worker-b", &sid, "m_old_recovered", now_ms - 9_000).await;

    // A brand-new unrelated message is currently pending, but the stalled message recovered.
    insert_message_and_enqueue(&store, "m_fresh_unrelated", &sid, now_ms - 500, "pending").await;

    let report = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-b".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor with unrelated pending");
    assert!(
        !report.agents[0].delivery_stalled,
        "delivered stall row must not taint an unrelated fresh pending message"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn delivery_stalled_handles_none_message_id_explicitly() {
    let (_dir, store, state) = open_split_state("doctor-stall-none-id").await;
    let sid = SessionId("s_doctor_stall_none_id".into());
    register_agent(&state, &store, "a_doctor_stall_none_id", &sid, "worker-c", "ck_stall_c")
        .await;

    let now_ms = nexus_common::now();
    record_stall_event(&store, "worker-c", &sid, "none", now_ms - 5_000).await;

    // No undelivered messages in flight: a "none" stall row must report false.
    let empty_queue = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-c".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor with none stall and empty queue");
    assert!(
        !empty_queue.agents[0].delivery_stalled,
        "stall row with message_id='none' must report false when no delivery is in flight"
    );

    // A fresh message arriving AFTER the "none" stall must not re-activate the old stall.
    insert_message_and_enqueue(&store, "m_arrived_after_none_stall", &sid, now_ms - 1_000, "pending")
        .await;
    let after_stall_msg = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-c".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor with message newer than none stall");
    assert!(
        !after_stall_msg.agents[0].delivery_stalled,
        "message created after message_id='none' stall must not trigger deliveryStalled"
    );

    // An undelivered message that was already queued at or before the "none" stall does count.
    insert_message_and_enqueue(&store, "m_queued_before_none_stall", &sid, now_ms - 6_000, "pending")
        .await;
    let before_stall_msg = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-c".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor with pre-stall pending message");
    assert!(
        before_stall_msg.agents[0].delivery_stalled,
        "undelivered message queued before message_id='none' stall should report deliveryStalled=true"
    );

    // Once that pre-stall message is delivered, deliveryStalled clears again.
    store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'delivered', delivered_at = ?1 WHERE message_id = ?2",
            libsql::params![now_ms, "m_queued_before_none_stall"],
        )
        .await
        .expect("deliver pre-stall message");
    let cleared = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-c".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor after pre-stall message delivered");
    assert!(!cleared.agents[0].delivery_stalled);

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn delivery_stalled_ignores_message_pending_on_other_session() {
    let (_dir, store, state) = open_split_state("doctor-stall-cross-session").await;
    let sid_first = SessionId("s_doctor_stall_first".into());
    let sid_second = SessionId("s_doctor_stall_second".into());
    register_agent(&state, &store, "a_doctor_stall_first", &sid_first, "worker-d", "ck_stall_d")
        .await;
    register_agent(&state, &store, "a_doctor_stall_second", &sid_second, "worker-e", "ck_stall_e")
        .await;

    let now_ms = nexus_common::now();
    // Message delivered to first session, still pending on second session.
    insert_message_and_enqueue(&store, "m_shared_broadcast", &sid_first, now_ms - 5_000, "delivered")
        .await;
    Inbox::new(&store)
        .enqueue(&MessageId("m_shared_broadcast".into()), &sid_second)
        .await
        .expect("enqueue for second session");
    record_stall_event(&store, "worker-d", &sid_first, "m_shared_broadcast", now_ms - 4_000).await;

    let report = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("worker-d".into()),
            include_stopped: false,
        })
        .await
        .expect("doctor for first session");
    assert!(
        !report.agents[0].delivery_stalled,
        "stall row on first session must not count when message is only pending on another session"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn live_stall_expires_without_another_delivery_or_roster_read() {
    use nexus::daemon::core_events::{CoreEventFilter, SubscriberDelivery, EVENT_LIVE_AGENT_HEALTH};
    let (_dir, store, state) = open_split_state("doctor-stall-expiry").await;
    let sid = SessionId("s_stall_expiry".into());
    register_agent(&state, &store, "a_stall_expiry", &sid, "worker", "ck_expiry").await;
    let at = nexus_common::now() - 30 * 60 * 1_000 + 2_000;
    insert_message_and_enqueue(&store, "m_expiry", &sid, at - 1, "pending").await;
    record_stall_event(&store, "worker", &sid, "m_expiry", at).await;
    let (sub, _) = state.core_events.subscribe(CoreEventFilter {
        events: [EVENT_LIVE_AGENT_HEALTH.into()].into(),
        sessions: Some([sid.0.clone()].into()),
        ..Default::default()
    });
    state.ensure_agent_health_watcher();
    state.publish_agent_health_snapshot(None).await;
    let next = || async {
        let event = tokio::time::timeout(std::time::Duration::from_secs(6), sub.next())
            .await.expect("health event before timeout");
        let SubscriberDelivery::Frame { frame, .. } = event else { panic!("health gap") };
        frame.data["health"]["reasons"].as_array().unwrap().clone()
    };
    assert!(next().await.contains(&serde_json::json!("delivery_stalled")));
    assert!(!next().await.contains(&serde_json::json!("delivery_stalled")));
    state.teardown_owned_transports_for_shutdown().await;
}
