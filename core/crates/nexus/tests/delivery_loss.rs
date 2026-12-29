//! T-1098 repro and regression coverage:
//! 1. Silent DM/thread/source loss when incoming wakes hit a supervision-owned runtime
//!    (`m_42e36ed9`: messages #1 and #2 stay pending while message #3 hits
//!    `PENDING_RESPAWN_TOMBSTONE_FAILURES == 3` and is silently tombstoned).
//! 2. Missing `delivery.settled` Gateway projection on daemon-side pre-injection
//!    `mark_delivery_error` / `mark_recipient_pending_error` paths (`target_dead`,
//!    `target_unreachable`).
//! 3. Missing `delivery.settled` / `delivery_outcomes` rows for `delivery_outcome_unknown`
//!    (`m_40fddc83`, `m_809d9b82`), which must project `state = "unknown"` without false
//!    dead-lettering or false sender/peer failure notifications.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus_common::{now, Config};
use nexus_contracts::{
    AgentId, GatewayProjectionKind, Kind, Locality, Message, MessageId, ProjectId, Provenance,
    Scope, SessionId, ThreadId,
};
use nexus_store::repos::inbox::{
    DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE, TARGET_DEAD_ERROR_CODE, TARGET_UNREACHABLE_ERROR_CODE,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, DeliveryObligations, Inbox, Messages, NewAgent,
    NewAgentRuntime, NewDeliveryObligation, NewSession, Sessions, Threads,
};
use nexus_store::{DaemonStore, Store};

fn unique_split_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nx-t1098-{label}-{}-{nanos}.db",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn supervised_config() -> Config {
    let mut c = Config::default();
    c.revive_on_startup = true;
    c.revive_max_concurrency = 2;
    c.revive_max_attempts = 3;
    c.revive_base_backoff_ms = 100;
    c.revive_max_backoff_ms = 300;
    c
}

fn unsupervised_config() -> Config {
    let mut c = Config::default();
    c.revive_on_startup = false;
    c
}

async fn seed_headed_claude_runtime(
    store: &Store,
    agent_id: &str,
    name: &str,
    session_id: &str,
    presence: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("create agent");
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("pty".into()),
            presence: Some(presence.into()),
            active: true,
        })
        .await
        .expect("create runtime");
    let sid = Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("76af2d5f-2357-4ef7-b10e-c18f0a98292c".into()),
            client_key: Some(format!("ck_{session_id}")),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .expect("create session");
    Sessions::new(store)
        .set_agent_id(&sid, agent_id)
        .await
        .expect("set agent_id");
    store
        .conn
        .execute(
            "UPDATE sessions SET presence = ?1 WHERE session_id = ?2",
            libsql::params![presence.to_string(), session_id.to_string()],
        )
        .await
        .expect("set presence");
}

async fn enqueue_dm_with_obligation(
    store: &Store,
    message_id: &str,
    from: &str,
    to_name: &str,
    to_agent_id: &str,
    to_session: &str,
    body: &str,
) {
    let created_at = now();
    let msg = Message {
        id: MessageId(message_id.into()),
        project: ProjectId("default".into()),
        from: from.into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        summary: None,
        provenance: Provenance {
            from: from.into(),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        body: body.into(),
        created_at,
        auto_reply: false,
        relay: None,
    };
    Messages::new(store)
        .insert_with_agents(&msg, None, Some(to_agent_id))
        .await
        .expect("insert message");
    Inbox::new(store)
        .enqueue(&msg.id, &SessionId(to_session.into()))
        .await
        .expect("enqueue in_flight");
    if store.has_split_authority() {
        let payload = serde_json::json!({
            "message": msg,
            "deliveryTiming": "interrupt",
        })
        .to_string();
        DeliveryObligations::new(store)
            .insert(NewDeliveryObligation {
                message_id: message_id.into(),
                recipient_agent_id: to_agent_id.into(),
                recipient_runtime_id: Some(to_session.into()),
                payload_json: payload,
                dedupe_key: format!("delivery:{message_id}:{to_agent_id}"),
                attempt: 0,
                state: "pending".into(),
                created_at,
            })
            .await
            .expect("insert delivery obligation");
    }
    let _ = to_name;
}

async fn in_flight_state_and_code(
    store: &Store,
    message_id: &str,
) -> Option<(String, Option<String>)> {
    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code FROM in_flight WHERE message_id = ?1 LIMIT 1",
            libsql::params![message_id.to_string()],
        )
        .await
        .expect("query in_flight");
    let row = rows.next().await.expect("next row")?;
    let state: String = row.get(0).expect("state");
    let code: Option<String> = row.get(1).expect("error_code");
    Some((state, code))
}

/// Repro for `m_42e36ed9` (2026-12-07 01:16:08 `prism -> triage`):
/// While `triage` is owned by continuous supervision in `not_responding` / backoff with no live PTY,
/// sending 3+ DMs must preserve ALL of them in `in_flight` (`pending`) and `delivery_obligations`.
/// On `5760ea0d`, `wake_dm_agent` falls through `ensure_alive_agent` ->
/// `Err("runtime recovery is owned by the durable supervisor")` ->
/// `record_revive_failure_or_terminalize`, leaving #1 and #2 pending while silently tombstoning #3!
#[tokio::test]
async fn supervision_owned_wake_preserves_third_dm_and_thread_post() {
    let path = unique_split_path("supervision-3rd-dm");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_headed_claude_runtime(
        &store,
        "a_triage_delivery",
        "triage",
        "s_triage_delivery",
        "not_responding",
    )
    .await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1098_1", now())
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(64);
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &supervised_config(),
        Some(publisher),
    );
    state.hold_automatic_supervision_for_test().await.unwrap();

    // Replicate the exact 3 DMs sent while triage was in post-restart backoff:
    // #1 m_27b74653, #2 m_b0d555f2, #3 m_42e36ed9 (plus #4 to prove repeated wakes never tombstone).
    let ids = ["m_dm_1", "m_dm_2", "m_dm_3", "m_dm_4"];
    for id in ids {
        enqueue_dm_with_obligation(
            &store,
            id,
            "prism",
            "triage",
            "a_triage_delivery",
            "s_triage_delivery",
            "hello during supervision backoff",
        )
        .await;
        state.wake_dm_agent(
            Some("triage".into()),
            Some(AgentId("a_triage_delivery".into())),
            "default".into(),
            MessageId(id.into()),
        );
        // Yield briefly so each spawned wake task executes in order (as in production).
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Also exercise `wake_thread_agents` on the same supervision-owned runtime.
    let tid = ThreadId("th_t1098".into());
    Threads::new(&store)
        .create(&tid, "t1098-thread", "default", "prism")
        .await
        .expect("create thread");
    Threads::new(&store)
        .restore_member_ref(&tid, "triage", Some("a_triage_delivery"))
        .await
        .expect("add thread member");
    enqueue_dm_with_obligation(
        &store,
        "m_thread_5",
        "prism",
        "triage",
        "a_triage_delivery",
        "s_triage_delivery",
        "thread post during supervision backoff",
    )
    .await;
    state
        .wake_thread_agents(
            "t1098-thread",
            "default",
            "prism",
            &MessageId("m_thread_5".into()),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    for id in ["m_dm_1", "m_dm_2", "m_dm_3", "m_dm_4", "m_thread_5"] {
        assert_eq!(
            in_flight_state_and_code(&store, id).await,
            Some(("pending".into(), None)),
            "{id} must stay pending while continuous supervision owns runtime recovery"
        );
    }
    let obligations = DeliveryObligations::new(&store).pending().await.unwrap();
    assert_eq!(
        obligations.len(),
        5,
        "all 5 delivery obligations must remain durable across supervision backoff"
    );
    assert!(
        state
            .pending_respawn_backoff_for(&SessionId("s_triage_delivery".into()), now())
            .is_none(),
        "supervision-owned runtime must not accumulate secondary pending_respawn_backoff failures"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}

/// Repro for missing `delivery.settled` projection on daemon-side pre-injection settlement
/// (`settle_delivery_if_target_dead` and `record_revive_failure_or_terminalize`).
#[tokio::test]
async fn pre_injection_dead_and_unreachable_settlements_project_delivery_settled() {
    let path = unique_split_path("pre-injection-projection");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_headed_claude_runtime(
        &store,
        "a_dead_t1098",
        "dead-agent",
        "s_dead_t1098",
        "offline",
    )
    .await;
    Agents::new(&store)
        .mark_dead("a_dead_t1098", "operator_marked_dead")
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1098_2", now())
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    enqueue_dm_with_obligation(
        &store,
        "m_dead_dm",
        "prism",
        "dead-agent",
        "a_dead_t1098",
        "s_dead_t1098",
        "dm to dead agent",
    )
    .await;
    state.wake_dm_agent(
        Some("dead-agent".into()),
        Some(AgentId("a_dead_t1098".into())),
        "default".into(),
        MessageId("m_dead_dm".into()),
    );

    let mut settled_dead = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled
                    && event.payload["messageId"] == "m_dead_dm" =>
            {
                assert_eq!(event.payload["state"], "error");
                assert_eq!(event.payload["errorCode"], TARGET_DEAD_ERROR_CODE);
                settled_dead = true;
                break;
            }
            Ok(Ok(_)) => continue,
            _ => continue,
        }
    }
    assert!(
        settled_dead,
        "settle_delivery_if_target_dead must project delivery.settled to Gateway"
    );
    assert!(
        DeliveryObligations::new(&store)
            .pending()
            .await
            .unwrap()
            .iter()
            .all(|o| o.message_id != "m_dead_dm"),
        "settled dead-target DM must clear its delivery obligation"
    );

    // Verify `record_revive_failure_or_terminalize` (when genuinely unsupervised & exhausted) also projects.
    seed_headed_claude_runtime(
        &store,
        "a_unreach_t1098",
        "unreach-agent",
        "s_unreach_t1098",
        "offline",
    )
    .await;
    store
        .conn
        .execute(
            "UPDATE sessions SET cwd = '/nonexistent-t1098-cwd' WHERE session_id = 's_unreach_t1098'",
            (),
        )
        .await
        .unwrap();
    enqueue_dm_with_obligation(
        &store,
        "m_unreach_dm",
        "prism",
        "unreach-agent",
        "a_unreach_t1098",
        "s_unreach_t1098",
        "dm to unreachable agent",
    )
    .await;
    // Advance backoff to 2 prior failures, then hit the 3rd failure on `m_unreach_dm`.
    state.record_pending_respawn_failure(&SessionId("s_unreach_t1098".into()), now());
    state.record_pending_respawn_failure(&SessionId("s_unreach_t1098".into()), now());
    state.wake_dm_agent(
        Some("unreach-agent".into()),
        Some(AgentId("a_unreach_t1098".into())),
        "default".into(),
        MessageId("m_unreach_dm".into()),
    );

    let mut settled_unreach = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled
                    && event.payload["messageId"] == "m_unreach_dm" =>
            {
                assert_eq!(event.payload["state"], "error");
                assert_eq!(event.payload["errorCode"], TARGET_UNREACHABLE_ERROR_CODE);
                settled_unreach = true;
                break;
            }
            Ok(Ok(_)) => continue,
            _ => continue,
        }
    }
    assert!(
        settled_unreach,
        "record_revive_failure_or_terminalize must project delivery.settled (target_unreachable) to Gateway"
    );
    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}

/// Repro for missing Gateway `delivery_outcomes` rows on `delivery_outcome_unknown`
/// (`m_40fddc83`, `m_b7566122`, `m_809d9b82`).
/// Must project `state = "unknown"` with `errorCode = "delivery_outcome_unknown"` while keeping
/// dead-letter counts at 0 (separate from dead letters and never triggering peer `state="error"`).
#[tokio::test]
async fn delivery_outcome_unknown_produces_gateway_unknown_effect() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    seed_headed_claude_runtime(&store, "a_triage_unk", "triage", "s_triage_unk", "online").await;
    enqueue_dm_with_obligation(
        &store,
        "m_unk_t1098",
        "prism",
        "triage",
        "a_triage_unk",
        "s_triage_unk",
        "message with unknown outcome",
    )
    .await;

    let inbox = Inbox::new(&store);
    let session = SessionId("s_triage_unk".into());
    let mid = MessageId("m_unk_t1098".into());
    inbox.mark_notified(&session).await.unwrap();
    assert_eq!(inbox.mark_injecting(&mid, &session).await.unwrap(), 1);
    assert_eq!(
        inbox
            .mark_delivery_error(
                &mid,
                &session,
                DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                "headed_delivery_uncertain: composer not readable after Enter",
                None,
            )
            .await
            .unwrap(),
        1
    );

    assert_eq!(
        inbox.dead_letter_summary().await.unwrap().count,
        0,
        "delivery_outcome_unknown must remain separate from dead letters"
    );
    let effect = inbox
        .gateway_delivery_effect(&mid, &session)
        .await
        .unwrap()
        .expect("delivery_outcome_unknown must produce a Gateway delivery.settled effect");
    assert_eq!(effect.kind, GatewayProjectionKind::DeliverySettled);
    assert_eq!(effect.payload["state"], "unknown");
    assert_eq!(
        effect.payload["errorCode"],
        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
    );
    assert_eq!(effect.payload["messageId"], "m_unk_t1098");
    let _ = TARGET_UNREACHABLE_ERROR_CODE;
}

/// Regression control: a no-op `mark_delivered` (`changed == 0` because row is still `pending`)
/// must NEVER remove an active `delivery_obligations` continuity row, and boot recovery of an
/// `injecting` obligation must project `delivery.settled` with `state = "unknown"`.
#[tokio::test]
async fn noop_delivery_update_preserves_obligation_and_restart_injecting_projects_unknown() {
    let path = unique_split_path("obligation-guard-and-restart");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_headed_claude_runtime(&store, "a_guard", "guard-agent", "s_guard", "online").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1098_3", now())
        .await
        .unwrap();

    enqueue_dm_with_obligation(
        &store,
        "m_guard_pending",
        "prism",
        "guard-agent",
        "a_guard",
        "s_guard",
        "pending row must keep obligation on noop mark_delivered",
    )
    .await;
    let inbox = Inbox::new(&store);
    assert_eq!(
        inbox
            .mark_delivered(
                &MessageId("m_guard_pending".into()),
                &SessionId("s_guard".into()),
            )
            .await
            .unwrap(),
        0,
        "pending row is not injecting so mark_delivered must affect 0 rows"
    );
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending()
            .await
            .unwrap()
            .len(),
        1,
        "noop mark_delivered (changed == 0) must not delete the active delivery obligation"
    );

    // Seed an `injecting` obligation and verify boot recovery projects `delivery.settled (unknown)`.
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_restart_inj".into(),
            recipient_agent_id: "a_guard".into(),
            recipient_runtime_id: Some("s_guard".into()),
            payload_json: "{}".into(),
            dedupe_key: "delivery:m_restart_inj:a_guard".into(),
            attempt: 1,
            state: "injecting".into(),
            created_at: now(),
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    let mut saw_restart_unknown = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(50), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled
                    && event.payload["messageId"] == "m_restart_inj" =>
            {
                assert_eq!(event.payload["state"], "unknown");
                assert_eq!(
                    event.payload["errorCode"],
                    DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
                );
                saw_restart_unknown = true;
                break;
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    assert!(
        saw_restart_unknown,
        "restore_unsettled_delivery_obligations_once must project delivery.settled (unknown) for injecting rows"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}

/// R1 barrier control:
/// - A and B start pending with matching durable obligations.
/// - While `mark_recipient_pending_error` waits on the transport write transaction,
///   B transitions `pending -> injecting` (both `in_flight` and durable `delivery_obligations`),
///   and a newly admitted pending message C is inserted.
/// - On release, `mark_recipient_pending_error` settles ONLY A and C (deleting only A and C's
///   obligations), leaving B's `injecting` row and durable obligation intact.
/// - No-op repeat removes 0 obligations; stale-attempt cleanup does not touch a newer retry
///   attempt; simulated daemon restart recovers B as `delivery_outcome_unknown` without
///   resurrecting A or C.
#[tokio::test]
async fn batch_pending_error_atomic_returning_and_attempt_fenced_cleanup() {
    let path = unique_split_path("r1-batch-pending-barrier");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_headed_claude_runtime(&store, "a_r1", "r1-agent", "s_r1", "online").await;

    let session = SessionId("s_r1".into());
    enqueue_dm_with_obligation(
        &store, "m_r1_a", "prism", "r1-agent", "a_r1", "s_r1", "msg A",
    )
    .await;
    enqueue_dm_with_obligation(
        &store, "m_r1_b", "prism", "r1-agent", "a_r1", "s_r1", "msg B",
    )
    .await;

    // Hold the transport write transaction so `mark_recipient_pending_error` queues behind it.
    let barrier = store.begin_write_txn("r1_test_barrier").await.unwrap();
    let store_for_task = store.clone();
    let session_for_task = session.clone();
    let batch_task = tokio::spawn(async move {
        Inbox::new(&store_for_task)
            .mark_recipient_pending_error(
                &session_for_task,
                TARGET_UNREACHABLE_ERROR_CODE,
                "transport unavailable",
                None,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !batch_task.is_finished(),
        "mark_recipient_pending_error must serialize on the transport write transaction"
    );

    // Inside the barrier: transition B to `injecting` (attempt 1) in both transport & durable store.
    barrier
        .execute(
            "UPDATE in_flight SET state = 'injecting', attempt_count = 1, attempt_started_at = ?1 \
             WHERE message_id = 'm_r1_b' AND recipient_session = 's_r1'",
            libsql::params![now()],
        )
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_r1_b".into(),
            recipient_agent_id: "a_r1".into(),
            recipient_runtime_id: Some("s_r1".into()),
            payload_json: "{}".into(),
            dedupe_key: "delivery:m_r1_b:a_r1".into(),
            attempt: 1,
            state: "injecting".into(),
            created_at: now(),
        })
        .await
        .unwrap();

    // Also admit brand-new pending message C before releasing the barrier.
    let ts = now();
    barrier
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, body, project, created_at) \
             VALUES ('m_r1_c', 'prism', 'dm', 'msg C', 'default', ?1)",
            libsql::params![ts],
        )
        .await
        .unwrap();
    barrier
        .execute(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, \
             state, attempt_count, delivery_timing) \
             VALUES ('if_r1_c', 'm_r1_c', 's_r1', 'a_r1', 'pending', 0, 'yield_turn')",
            (),
        )
        .await
        .unwrap();
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_r1_c".into(),
            recipient_agent_id: "a_r1".into(),
            recipient_runtime_id: Some("s_r1".into()),
            payload_json: "{}".into(),
            dedupe_key: "delivery:m_r1_c:a_r1".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: ts,
        })
        .await
        .unwrap();

    // Release barrier: `mark_recipient_pending_error` runs atomically on {A, C} and skips B.
    barrier.commit().await.unwrap();
    let changed = batch_task.await.unwrap().unwrap();
    assert_eq!(changed, 2, "must settle exactly A and newly admitted C");

    let inbox = Inbox::new(&store);
    let obligations = DeliveryObligations::new(&store).pending().await.unwrap();
    assert_eq!(
        obligations.len(),
        1,
        "only B's injecting obligation must survive; got {obligations:?}"
    );
    assert_eq!(obligations[0].message_id, "m_r1_b");
    assert_eq!(obligations[0].state, "injecting");
    assert_eq!(obligations[0].attempt, 1);

    // Verify transport states directly: A & C are error; B stays injecting.
    let mut rows = store
        .conn
        .query(
            "SELECT message_id, state FROM in_flight WHERE recipient_session = 's_r1' ORDER BY message_id",
            (),
        )
        .await
        .unwrap();
    let mut states = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        states.push((r.get::<String>(0).unwrap(), r.get::<String>(1).unwrap()));
    }
    assert_eq!(
        states,
        vec![
            ("m_r1_a".into(), "error".into()),
            ("m_r1_b".into(), "injecting".into()),
            ("m_r1_c".into(), "error".into()),
        ]
    );

    // No-op repeat affects 0 rows and preserves B's injecting obligation.
    assert_eq!(
        inbox
            .mark_recipient_pending_error(&session, TARGET_UNREACHABLE_ERROR_CODE, "noop", None)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        DeliveryObligations::new(&store)
            .pending()
            .await
            .unwrap()
            .len(),
        1
    );

    // Explicit retry / new-attempt negative control: requeue A at attempt 1, verify stale
    // attempt=0 cleanup leaves A's current retry obligation intact.
    DeliveryObligations::new(&store)
        .insert(NewDeliveryObligation {
            message_id: "m_r1_a".into(),
            recipient_agent_id: "a_r1".into(),
            recipient_runtime_id: Some("s_r1".into()),
            payload_json: "{}".into(),
            dedupe_key: "delivery:m_r1_a:a_r1".into(),
            attempt: 1,
            state: "pending".into(),
            created_at: now(),
        })
        .await
        .unwrap();
    let stale_removed = DeliveryObligations::new(&store)
        .settle_pending_recipients(&[(
            "m_r1_a".into(),
            Some("a_r1".into()),
            Some("s_r1".into()),
            0,
        )])
        .await
        .unwrap();
    assert_eq!(
        stale_removed, 0,
        "stale attempt=0 cleanup must not delete attempt=1 retry"
    );
    let after_stale = DeliveryObligations::new(&store).pending().await.unwrap();
    assert!(after_stale
        .iter()
        .any(|o| o.message_id == "m_r1_a" && o.attempt == 1));
    assert_eq!(
        DeliveryObligations::new(&store)
            .settle_pending_recipients(&[(
                "m_r1_a".into(),
                Some("a_r1".into()),
                Some("s_r1".into()),
                1,
            )])
            .await
            .unwrap(),
        1
    );

    // Restart recovery: drop old volatile transport, reopen split store, boot daemon ->
    // B must recover and project `delivery_outcome_unknown`, while A and C do NOT resurrect.
    drop(store);
    drop(daemon);

    let daemon2 = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store2 = Arc::new(daemon2.compatibility_store());
    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state2 = AppState::wire_pty_with_gateway_stream(
        store2.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state2.wait_for_runtime_identity_ready().await.unwrap();

    let mut seen_ids = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(80), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled =>
            {
                let mid = event.payload["messageId"].as_str().unwrap().to_string();
                if mid == "m_r1_b" {
                    assert_eq!(event.payload["state"], "unknown");
                    assert_eq!(
                        event.payload["errorCode"],
                        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
                    );
                }
                seen_ids.push(mid);
                if seen_ids.iter().any(|m| m == "m_r1_b") {
                    break;
                }
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    assert!(
        seen_ids.iter().any(|m| m == "m_r1_b"),
        "restart recovery must recover B's preserved injecting obligation as unknown; got {seen_ids:?}"
    );
    assert!(
        !seen_ids.iter().any(|m| m == "m_r1_a" || m == "m_r1_c"),
        "settled A and C must not resurrect on restart"
    );

    state2.shutdown_startup_revive_coordinator().await;
    drop(state2);
    drop(store2);
    drop(daemon2);
    cleanup_db(&path);
}

/// R2 shared-message two-recipient barrier control:
/// On a shared broadcast message M with terminal rows for both A and B (both `error` and
/// `unknown`), holding A while B projects and discards B must NOT delete A's `in_flight` row
/// or parent `messages` row. When A resumes, A still reads and projects its own outcome to
/// Gateway, repeated projection/discard is idempotent, and parent `messages` is discarded only
/// after the last recipient row has been projected.
#[tokio::test]
async fn shared_message_projection_is_recipient_scoped_and_idempotent() {
    let path = unique_split_path("r2-shared-message-barrier");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_headed_claude_runtime(&store, "a_r2_a", "r2-a", "s_r2_a", "online").await;
    seed_headed_claude_runtime(&store, "a_r2_b", "r2-b", "s_r2_b", "online").await;

    let publisher = GatewayStreamPublisher::new(64);
    let mut rx = publisher.subscribe();
    let state = AppState::wire_pty_with_gateway_stream(
        store.clone(),
        &unsupervised_config(),
        Some(publisher),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Seed two shared multi-recipient messages: one settled as dead/unreachable error, one unknown.
    let ts = now();
    for (mid, kind) in [("m_r2_err", "post"), ("m_r2_unk", "post")] {
        store
            .conn
            .execute(
                "INSERT INTO messages (message_id, from_name, kind, thread_id, body, project, created_at) \
                 VALUES (?1, 'prism', ?2, 't_shared', 'broadcast', 'default', ?3)",
                libsql::params![mid, kind, ts],
            )
            .await
            .unwrap();
        for (aid, sid) in [("a_r2_a", "s_r2_a"), ("a_r2_b", "s_r2_b")] {
            store
                .conn
                .execute(
                    "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, \
                     state, attempt_count, delivery_timing) \
                     VALUES (?1, ?2, ?3, ?4, 'pending', 0, 'yield_turn')",
                    libsql::params![format!("if_{mid}_{aid}"), mid, sid, aid],
                )
                .await
                .unwrap();
        }
    }

    let inbox = Inbox::new(&store);
    let sa = SessionId("s_r2_a".into());
    let sb = SessionId("s_r2_b".into());
    let m_err = MessageId("m_r2_err".into());
    let m_unk = MessageId("m_r2_unk".into());

    // Both A and B commit terminal mutations before either reads its projection.
    assert_eq!(
        inbox
            .mark_delivery_error(&m_err, &sa, TARGET_DEAD_ERROR_CODE, "A dead", None)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        inbox
            .mark_delivery_error(
                &m_err,
                &sb,
                TARGET_UNREACHABLE_ERROR_CODE,
                "B unreachable",
                None
            )
            .await
            .unwrap(),
        1
    );
    for s in [&sa, &sb] {
        inbox.mark_notified(s).await.unwrap();
        assert_eq!(inbox.mark_injecting(&m_unk, s).await.unwrap(), 1);
        assert_eq!(
            inbox
                .mark_delivery_error(
                    &m_unk,
                    s,
                    DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                    "harness died",
                    None,
                )
                .await
                .unwrap(),
            1
        );
    }

    // Hold A before its effect read; let B project and discard B first.
    let eff_b_err_snapshot = inbox
        .gateway_delivery_effect(&m_err, &sb)
        .await
        .unwrap()
        .expect("B error effect must exist before B projection");
    state
        .project_delivery_settlement_for_message_for_test(&m_err, &sb)
        .await;
    state
        .project_delivery_settlements_for_recipient_for_test(&sb)
        .await;

    // Repeated discard of B's already-projected effect is an idempotent no-op.
    assert!(
        !inbox
            .discard_projected_delivery_effect(&eff_b_err_snapshot)
            .await
            .unwrap(),
        "second discard of B's projected row must be idempotent no-op"
    );

    // CRITICAL R2 ASSERTION: A's terminal rows and parent `messages` MUST still exist!
    assert!(
        inbox
            .gateway_delivery_effect(&m_err, &sa)
            .await
            .unwrap()
            .is_some(),
        "B's projection must not erase A's unprojected error row on shared message"
    );
    assert!(
        inbox
            .gateway_delivery_effect(&m_unk, &sa)
            .await
            .unwrap()
            .is_some(),
        "B's projection must not erase A's unprojected unknown row on shared message"
    );
    let msg_count: i64 = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE message_id IN ('m_r2_err','m_r2_unk')",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(msg_count, 2, "parent messages must remain until A projects");

    // Now release A and project A's outcomes.
    state
        .project_delivery_settlement_for_message_for_test(&m_err, &sa)
        .await;
    state
        .project_delivery_settlements_for_recipient_for_test(&sa)
        .await;

    // Collect all projected DeliverySettled frames and verify BOTH A and B outcomes arrived.
    let mut observed = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(40), rx.recv()).await {
            Ok(Ok(GatewayStreamFrame::Projection { event }))
                if event.kind == GatewayProjectionKind::DeliverySettled =>
            {
                observed.push((
                    event.payload["messageId"].as_str().unwrap().to_string(),
                    event.payload["recipientAgentId"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                    event.payload["state"].as_str().unwrap().to_string(),
                    event.payload["errorCode"].as_str().unwrap().to_string(),
                ));
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    assert!(observed.contains(&(
        "m_r2_err".into(),
        "a_r2_b".into(),
        "error".into(),
        TARGET_UNREACHABLE_ERROR_CODE.into(),
    )));
    assert!(observed.contains(&(
        "m_r2_err".into(),
        "a_r2_a".into(),
        "error".into(),
        TARGET_DEAD_ERROR_CODE.into(),
    )));
    assert!(observed.contains(&(
        "m_r2_unk".into(),
        "a_r2_b".into(),
        "unknown".into(),
        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE.into(),
    )));
    assert!(observed.contains(&(
        "m_r2_unk".into(),
        "a_r2_a".into(),
        "unknown".into(),
        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE.into(),
    )));

    // After BOTH recipients projected, parent `messages` and `in_flight` are cleanly discarded.
    let remaining_if: i64 = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE message_id IN ('m_r2_err','m_r2_unk')",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    let remaining_msg: i64 = store
        .conn
        .query(
            "SELECT COUNT(*) FROM messages WHERE message_id IN ('m_r2_err','m_r2_unk')",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining_if, 0);
    assert_eq!(remaining_msg, 0);

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}
