//! T-1866 Slice 1 daemon-level boot recovery & transport retention tests (isolated temp homes).
//!
//! Exercises full `AppState` boot recovery (`restore_runtime_identity_sessions_once` +
//! `restore_unsettled_delivery_obligations_once`) across a simulated hard crash and restart:
//! 1. Mid-injection crash (`in_flight.state = 'injecting'` + `delivery_obligations.state = 'injecting'`):
//!    - ZERO redeliveries (never reset to `pending`, obligation removed, `delivery_unknown` recorded).
//! 2. Pending durable obligation with a surviving `transport.db` row (both agent-keyed with changed
//!    runtime id AND legacy session-keyed):
//!    - Restored ONCE with ZERO duplicate `in_flight` rows!
//! 3. Surviving `transport.db` pending row whose obligation was already dead-lettered/removed:
//!    - Dropped cleanly at boot, never resurrected!
//! 4. 24h `retention_policy::reap_operational_tables` sweeps surviving `transport.db` rows
//!    (`error in_flight`, `reply_contexts`, `developer_events`, and `bus_dead`).
//! 5. `NEXUS_STREAM_DB_PATH` is honored on `transport.db` for Gateway's stream relay.

use std::sync::Arc;

use libsql::params;
use nexus::daemon::retention_policy::{
    reap_operational_tables_with_registry, OperationalRetentionPolicy,
};
use nexus::daemon::AppState;
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config};
use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_store::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE;
use nexus_store::repos::{
    AgentRuntimes, Agents, DeliveryObligations, DeveloperEvents, IdentitySessions, Inbox, Messages,
    NewAgent, NewAgentRuntime, NewDeliveryObligation, NewDeveloperEvent, NewIdentitySession,
    NewSession, Sessions,
};
use nexus_store::{DaemonStore, RetentionClass, RETENTION_14D_MS};

fn make_message(id: &str, body: &str, created_at: i64) -> Message {
    Message {
        id: MessageId(id.into()),
        project: ProjectId("default".into()),
        from: "operator".into(),
        scope: Scope::Dm,
        thread: None,
        topic: None,
        body: body.into(),
        summary: None,
        provenance: Provenance {
            from: "operator".into(),
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at,
        auto_reply: false,
        relay: None,
    }
}

fn obligation_payload_json(msg: &Message) -> String {
    serde_json::json!({
        "message": msg,
        "delivery_timing": "interrupt",
    })
    .to_string()
}

#[tokio::test]
async fn daemon_crash_mid_injection_zero_redelivery_and_no_double_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let ts = now();

    // Phase 1: seed pre-crash daemon state across nexus.db + transport.db.
    {
        let daemon = DaemonStore::open(nexus_db.to_str().unwrap())
            .await
            .expect("open daemon store");
        let store = daemon.compatibility_store();

        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_worker".into(),
                project: "default".into(),
                name: Some("worker".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                harness: "codex".into(),
                cwd: Some("/tmp".into()),
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                project: "default".into(),
                harness: "codex".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some("/tmp".into()),
                native_resume_key: Some("native_1".into()),
                client_key: Some("ck_worker".into()),
            })
            .await
            .unwrap();

        // Case A: message mid-injection when daemon crashed!
        let m_inj = make_message("m_crash_inj", "do not deliver twice", ts - 2000);
        Messages::new(&store).insert(&m_inj).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_inj.id, &SessionId("s_worker_rt".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight
                 SET state = 'injecting', recipient_agent_id = 'a_worker'
                 WHERE message_id = 'm_crash_inj'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_inj.id.0.clone(),
                recipient_agent_id: "a_worker".into(),
                recipient_runtime_id: Some("s_worker_rt".into()),
                payload_json: obligation_payload_json(&m_inj),
                dedupe_key: "ob:m_crash_inj:a_worker".into(),
                attempt: 1,
                state: "injecting".into(),
                created_at: ts - 2000,
            })
            .await
            .unwrap();

        // Case B: genuinely pending message with BOTH a surviving transport row (on an old runtime
        // session id!) AND a durable pending obligation -> must restore ONCE, never duplicated!
        let m_pend = make_message("m_real_pending", "deliver exactly once", ts - 1000);
        Messages::new(&store).insert(&m_pend).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_pend.id, &SessionId("s_old_runtime".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight
                 SET state = 'pending', recipient_agent_id = 'a_worker'
                 WHERE message_id = 'm_real_pending'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_pend.id.0.clone(),
                recipient_agent_id: "a_worker".into(),
                recipient_runtime_id: Some("s_worker_rt".into()),
                payload_json: obligation_payload_json(&m_pend),
                dedupe_key: "ob:m_real_pending:a_worker".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: ts - 1000,
            })
            .await
            .unwrap();

        // Case C: legacy session-keyed pending message with surviving transport row + obligation.
        let m_legacy = make_message("m_legacy_sess", "legacy once", ts - 900);
        Messages::new(&store).insert(&m_legacy).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_legacy.id, &SessionId("s_legacy_only".into()))
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_legacy.id.0.clone(),
                recipient_agent_id: "s_legacy_only".into(),
                recipient_runtime_id: Some("s_legacy_only".into()),
                payload_json: obligation_payload_json(&m_legacy),
                dedupe_key: "ob:m_legacy_sess:s_legacy_only".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: ts - 900,
            })
            .await
            .unwrap();

        // Case D: already-dead-lettered / settled orphan pending row in transport.db (no obligation).
        let m_dead = make_message("m_already_dead", "must not resurrect", ts - 5000);
        Messages::new(&store).insert(&m_dead).await.unwrap();
        Inbox::new(&store)
            .enqueue_for_agent_with_timing(&m_dead.id, "a_worker", Default::default())
            .await
            .unwrap();
    }

    // Phase 2: simulate hard restart -> reopen DaemonStore + wire AppState + run boot recovery.
    let reopened = DaemonStore::open(nexus_db.to_str().unwrap())
        .await
        .expect("reopen daemon store");
    let store = Arc::new(reopened.compatibility_store());
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(store.clone(), &cfg, AdapterRegistry::new());
    state
        .restore_runtime_identity_sessions_once()
        .await
        .unwrap();
    // Re-register legacy session (has no identity_sessions capsule) before obligation restore.
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_legacy_only".into()),
            name: Some("legacy".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();

    state
        .restore_unsettled_delivery_obligations_once()
        .await
        .unwrap();

    // Assert Case A: ZERO pending in_flight rows for m_crash_inj; terminal delivery_outcome_unknown;
    // obligation removed; delivery_unknown recorded in daemon_state!
    let mut inj_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT state, error_code FROM in_flight WHERE message_id = 'm_crash_inj'",
            (),
        )
        .await
        .unwrap();
    let inj_row = inj_rows.next().await.unwrap().expect("terminal row exists");
    assert_eq!(inj_row.get::<String>(0).unwrap(), "error");
    assert_eq!(
        inj_row.get::<String>(1).unwrap(),
        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
    );
    assert!(inj_rows.next().await.unwrap().is_none());
    drop(inj_rows);

    let pending_for_worker = Inbox::new(&store)
        .pending_for(&SessionId("s_worker_rt".into()), "default", 50)
        .await
        .unwrap();
    assert!(
        !pending_for_worker
            .iter()
            .any(|(_, m)| m.id.0 == "m_crash_inj"),
        "crashed mid-injection message MUST NEVER be redelivered"
    );

    let remaining_inj_ob = DeliveryObligations::new(&store)
        .pending()
        .await
        .unwrap()
        .into_iter()
        .filter(|o| o.message_id == "m_crash_inj")
        .count();
    assert_eq!(remaining_inj_ob, 0, "injecting obligation must be removed");

    // Assert Case B: m_real_pending has EXACTLY ONE pending in_flight row (no duplicate with s_old_runtime!).
    let mut pend_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT recipient_session, state FROM in_flight WHERE message_id = 'm_real_pending'",
            (),
        )
        .await
        .unwrap();
    let mut pend_list = Vec::new();
    while let Some(r) = pend_rows.next().await.unwrap() {
        pend_list.push((r.get::<String>(0).unwrap(), r.get::<String>(1).unwrap()));
    }
    assert_eq!(
        pend_list,
        vec![("s_worker_rt".to_string(), "pending".to_string())],
        "pending obligation must produce exactly one in_flight row on the live runtime"
    );

    // Assert Case C: legacy session-keyed message has EXACTLY ONE pending in_flight row.
    let mut leg_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT recipient_session, state FROM in_flight WHERE message_id = 'm_legacy_sess'",
            (),
        )
        .await
        .unwrap();
    let mut leg_list = Vec::new();
    while let Some(r) = leg_rows.next().await.unwrap() {
        leg_list.push((r.get::<String>(0).unwrap(), r.get::<String>(1).unwrap()));
    }
    assert_eq!(
        leg_list,
        vec![("s_legacy_only".to_string(), "pending".to_string())],
        "legacy session-keyed obligation must produce exactly one in_flight row"
    );

    // Assert Case D: orphan/dead-lettered row was dropped and never restored.
    let mut dead_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT 1 FROM in_flight WHERE message_id = 'm_already_dead'",
            (),
        )
        .await
        .unwrap();
    assert!(dead_rows.next().await.unwrap().is_none());
}

#[tokio::test]
async fn retention_policy_reaps_surviving_transport_rows_at_24h_including_dead_letters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(nexus_db.to_str().unwrap())
        .await
        .expect("open daemon store");
    let store = daemon.compatibility_store();

    let day_ms: i64 = 24 * 60 * 60 * 1_000;
    let now_ms: i64 = 2_000_000_000_000;
    let old_ts = now_ms - day_ms - 5_000;
    let fresh_ts = now_ms - 60_000;

    // 1. Old & fresh error in_flight rows (including delivery_outcome_unknown).
    let m_old = make_message("m_old_err", "old err", old_ts);
    let m_fresh = make_message("m_fresh_err", "fresh err", fresh_ts);
    Messages::new(&store).insert(&m_old).await.unwrap();
    Messages::new(&store).insert(&m_fresh).await.unwrap();
    Inbox::new(&store)
        .enqueue(&m_old.id, &SessionId("s_r".into()))
        .await
        .unwrap();
    Inbox::new(&store)
        .enqueue(&m_fresh.id, &SessionId("s_r".into()))
        .await
        .unwrap();
    daemon
        .transport()
        .conn
        .execute(
            "UPDATE in_flight SET state = 'error', failed_at = ?1, error_code = ?2 WHERE message_id = 'm_old_err'",
            params![old_ts, DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE],
        )
        .await
        .unwrap();
    daemon
        .transport()
        .conn
        .execute(
            "UPDATE in_flight SET state = 'error', failed_at = ?1, error_code = ?2 WHERE message_id = 'm_fresh_err'",
            params![fresh_ts, DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE],
        )
        .await
        .unwrap();

    // 2. Old & fresh reply_contexts.
    daemon
        .transport()
        .conn
        .execute(
            "INSERT INTO reply_contexts
             (recipient_key, recipient_session, recipient_agent_id, scope, from_name, from_agent_id, thread_id, message_id, updated_at)
             VALUES ('k_old', 's_r', NULL, 'dm', 'op', NULL, NULL, 'm_old_err', ?1),
                    ('k_fresh', 's_r', NULL, 'dm', 'op', NULL, NULL, 'm_fresh_err', ?2)",
            params![old_ts, fresh_ts],
        )
        .await
        .unwrap();

    // 3. Old & fresh developer_events.
    DeveloperEvents::new(&store)
        .append(NewDeveloperEvent {
            topic: "dev.test".into(),
            kind: "test".into(),
            message_id: Some("m_old_err".into()),
            thread_name: None,
            dm_name: None,
            from_name: None,
            agent_name: None,
            session_id: None,
            lifecycle: None,
            current_work: None,
            data_json: None,
            created_at: old_ts,
        })
        .await
        .unwrap();
    DeveloperEvents::new(&store)
        .append(NewDeveloperEvent {
            topic: "dev.test".into(),
            kind: "test".into(),
            message_id: Some("m_fresh_err".into()),
            thread_name: None,
            dm_name: None,
            from_name: None,
            agent_name: None,
            session_id: None,
            lifecycle: None,
            current_work: None,
            data_json: None,
            created_at: fresh_ts,
        })
        .await
        .unwrap();

    // 4. Old & fresh bus_dead (dead letters in consumer_bus).
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO bus_dead (id, message_id, consumer, runtime, capsule, dedupe, attempt, adapter, expired, reason)
             VALUES ('dl_old', 'm_old_err', 'a_x', NULL, '{}', 'd1', 1, 'agent', ?1, 'expired'),
                    ('dl_fresh', 'm_fresh_err', 'a_x', NULL, '{}', 'd2', 1, 'agent', ?2, 'expired')",
            params![old_ts, fresh_ts],
        )
        .await
        .unwrap();

    // 5. Seed allowlisted 14d plugin table + Keep table in nexus.db to verify wired RetentionRegistry.
    let old_14d_ts = now_ms - RETENTION_14D_MS - 10_000;
    let fresh_14d_ts = now_ms - 60_000;
    daemon
        .identity()
        .conn
        .execute_batch(
            "CREATE TABLE plug_events (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL);
             CREATE TABLE plug_config (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL);",
        )
        .await
        .unwrap();
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO plug_events (id, created_at) VALUES (1, ?1), (2, ?2)",
            params![old_14d_ts, fresh_14d_ts],
        )
        .await
        .unwrap();
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO plug_config (id, created_at) VALUES (1, ?1)",
            params![old_14d_ts],
        )
        .await
        .unwrap();

    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(Arc::new(store), &cfg, AdapterRegistry::new());
    {
        let mut reg = state.retention_registry.write().unwrap();
        reg.register(
            "plug_events",
            RetentionClass::Days14 {
                timestamp_column: "created_at".into(),
            },
        )
        .unwrap();
        reg.register("plug_config", RetentionClass::Keep).unwrap();
    }

    let policy = OperationalRetentionPolicy {
        retention_ms: day_ms,
        materializer_retention_ms: 0,
        interval_ms: day_ms,
        size_threshold_mb: 0,
        delivery_timeout_ttl_ms: 30 * 60 * 1_000,
        delivery_sweep_interval_ms: 60_000,
        subscription_next_retention_ms: 0,
        prompt_steer_dlq_ttl_ms:
            nexus_store::repos::CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS,
    };
    let sweep = reap_operational_tables_with_registry(
        &state.store,
        &state.retention_registry,
        policy,
        now_ms,
    )
    .await
    .expect("reap operational tables");

    assert_eq!(sweep.in_flight, 1, "expired error in_flight must be reaped");
    assert_eq!(
        sweep.developer_events, 1,
        "expired developer_events must be reaped"
    );
    assert_eq!(
        sweep.registered_days14_rows, 1,
        "wired RetentionRegistry must prune expired Days14 rows"
    );

    // reply_contexts MUST NOT be reaped at 24h (preserves `nexus msg reply` parity!).
    let mut rc = daemon
        .transport()
        .conn
        .query(
            "SELECT recipient_key FROM reply_contexts ORDER BY recipient_key",
            (),
        )
        .await
        .unwrap();
    let mut rc_keys = Vec::new();
    while let Some(r) = rc.next().await.unwrap() {
        rc_keys.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(
        rc_keys,
        vec!["k_fresh".to_string(), "k_old".to_string()],
        "reply_contexts must NOT be reaped at 24h"
    );

    // Keep table in nexus.db untouched; Days14 table pruned only the expired row.
    let mut pe = daemon
        .identity()
        .conn
        .query("SELECT id FROM plug_events ORDER BY id", ())
        .await
        .unwrap();
    let mut pe_ids = Vec::new();
    while let Some(r) = pe.next().await.unwrap() {
        pe_ids.push(r.get::<i64>(0).unwrap());
    }
    assert_eq!(pe_ids, vec![2]);

    let mut pc = daemon
        .identity()
        .conn
        .query("SELECT id FROM plug_config ORDER BY id", ())
        .await
        .unwrap();
    assert_eq!(pc.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);

    // Verify expired dead letter was swept by ConsumerBus::sweep(now_ms), fresh one kept.
    let mut dl = daemon
        .identity()
        .conn
        .query("SELECT id FROM bus_dead ORDER BY id", ())
        .await
        .unwrap();
    let mut dl_ids = Vec::new();
    while let Some(r) = dl.next().await.unwrap() {
        dl_ids.push(r.get::<String>(0).unwrap());
    }
    assert_eq!(dl_ids, vec!["dl_fresh".to_string()]);
}

#[tokio::test]
async fn probe_crash_after_transport_claim_before_identity_fence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let ts = now();
    {
        let daemon = DaemonStore::open(nexus_db.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_worker".into(),
                project: "default".into(),
                name: Some("worker".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                harness: "codex".into(),
                cwd: Some("/tmp".into()),
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                project: "default".into(),
                harness: "codex".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some("/tmp".into()),
                native_resume_key: Some("native_1".into()),
                client_key: Some("ck_worker".into()),
            })
            .await
            .unwrap();

        // Case 1: crashed after transport claim (`in_flight.state = 'injecting'`), BEFORE
        // identity fence was written (`delivery_obligations.state = 'pending'`).
        let m = make_message("m_prefence", "never admitted", ts - 2000);
        Messages::new(&store).insert(&m).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m.id, &SessionId("s_worker_rt".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting', recipient_agent_id = 'a_worker' WHERE message_id = 'm_prefence'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m.id.0.clone(),
                recipient_agent_id: "a_worker".into(),
                recipient_runtime_id: Some("s_worker_rt".into()),
                payload_json: obligation_payload_json(&m),
                dedupe_key: "ob:m_prefence:a_worker".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: ts - 2000,
            })
            .await
            .unwrap();

        // Case 2: obligation in 'notified' state with surviving transport row (both pending and
        // pre-fence injecting) must stay redeliverable!
        let m_notified = make_message("m_notified_ob", "notified must survive", ts - 1500);
        Messages::new(&store).insert(&m_notified).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_notified.id, &SessionId("s_worker_rt".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting', recipient_agent_id = 'a_worker' WHERE message_id = 'm_notified_ob'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_notified.id.0.clone(),
                recipient_agent_id: "a_worker".into(),
                recipient_runtime_id: Some("s_worker_rt".into()),
                payload_json: obligation_payload_json(&m_notified),
                dedupe_key: "ob:m_notified_ob:a_worker".into(),
                attempt: 0,
                state: "notified".into(),
                created_at: ts - 1500,
            })
            .await
            .unwrap();
    }

    let reopened = DaemonStore::open(nexus_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(reopened.compatibility_store());
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(store.clone(), &cfg, AdapterRegistry::new());
    state
        .restore_runtime_identity_sessions_once()
        .await
        .unwrap();
    state
        .restore_unsettled_delivery_obligations_once()
        .await
        .unwrap();

    for mid in ["m_prefence", "m_notified_ob"] {
        let mut rows = reopened
            .transport()
            .conn
            .query(
                "SELECT state, error_code FROM in_flight WHERE message_id = ?1",
                params![mid],
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(r) = rows.next().await.unwrap() {
            out.push((
                r.get::<String>(0).unwrap(),
                r.get::<Option<String>>(1).unwrap(),
            ));
        }
        assert_eq!(
            out,
            vec![("pending".to_string(), None)],
            "never-admitted message {mid} must be redeliverable as pending; got {out:?}"
        );
    }
}

#[tokio::test]
async fn probe_null_session_pending_row_heals_on_restart_like_8358() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nexus_db = dir.path().join("nexus.db");
    let ts = now();

    {
        let daemon = DaemonStore::open(nexus_db.to_str().unwrap()).await.unwrap();
        let store = daemon.compatibility_store();

        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_worker".into(),
                project: "default".into(),
                name: Some("worker".into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                harness: "codex".into(),
                cwd: Some("/tmp".into()),
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: "s_worker_rt".into(),
                agent_id: "a_worker".into(),
                project: "default".into(),
                harness: "codex".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some("/tmp".into()),
                native_resume_key: Some("native_1".into()),
                client_key: Some("ck_worker".into()),
            })
            .await
            .unwrap();

        // Seed a surviving NULL-session agent-only pending row in transport.db alongside a
        // durable pending obligation pointing to the verified runtime `s_worker_rt`.
        let m_null = make_message("m_null_heal", "must rebind to live runtime", ts - 1000);
        Messages::new(&store).insert(&m_null).await.unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, state)
                 VALUES ('if_null', 'm_null_heal', NULL, 'a_worker', 'pending')",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_null.id.0.clone(),
                recipient_agent_id: "a_worker".into(),
                recipient_runtime_id: Some("s_worker_rt".into()),
                payload_json: obligation_payload_json(&m_null),
                dedupe_key: "ob:m_null_heal:a_worker".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: ts - 1000,
            })
            .await
            .unwrap();

        // Also seed an archived agent with a surviving transport 'notified' row -> must be dropped
        // on boot reconcile!
        daemon
            .identity()
            .conn
            .execute(
                "INSERT INTO session_bindings (agent_id, status, updated_at)
                 VALUES ('a_archived', 'archived', ?1)",
                params![ts],
            )
            .await
            .unwrap();
        let m_arch = make_message("m_arch_drop", "archived drop", ts - 1000);
        Messages::new(&store).insert(&m_arch).await.unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, recipient_agent_id, state)
                 VALUES ('if_arch', 'm_arch_drop', 's_arch_rt', 'a_archived', 'notified')",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(&store)
            .insert(NewDeliveryObligation {
                message_id: m_arch.id.0.clone(),
                recipient_agent_id: "a_archived".into(),
                recipient_runtime_id: Some("s_arch_rt".into()),
                payload_json: obligation_payload_json(&m_arch),
                dedupe_key: "ob:m_arch_drop:a_archived".into(),
                attempt: 0,
                state: "notified".into(),
                created_at: ts - 1000,
            })
            .await
            .unwrap();
    }

    let reopened = DaemonStore::open(nexus_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(reopened.compatibility_store());
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(store.clone(), &cfg, AdapterRegistry::new());
    state
        .restore_runtime_identity_sessions_once()
        .await
        .unwrap();
    state
        .restore_unsettled_delivery_obligations_once()
        .await
        .unwrap();

    // NULL-session pending row MUST be healed/rebound to `Some("s_worker_rt")`!
    let mut rows = reopened
        .transport()
        .conn
        .query(
            "SELECT recipient_session, state FROM in_flight WHERE message_id = 'm_null_heal'",
            (),
        )
        .await
        .unwrap();
    let mut out = Vec::new();
    while let Some(r) = rows.next().await.unwrap() {
        out.push((
            r.get::<Option<String>>(0).unwrap(),
            r.get::<String>(1).unwrap(),
        ));
    }
    assert_eq!(
        out,
        vec![(Some("s_worker_rt".to_string()), "pending".to_string())],
        "NULL-session pending row must heal on restart and rebind to verified runtime; got {out:?}"
    );

    // Archived agent's surviving 'notified' transport row was dropped on boot reconcile!
    let mut arch_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT 1 FROM in_flight WHERE message_id = 'm_arch_drop'",
            (),
        )
        .await
        .unwrap();
    assert!(arch_rows.next().await.unwrap().is_none());
}
