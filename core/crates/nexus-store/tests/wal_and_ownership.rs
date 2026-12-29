//! T-1866 Slice 1 verification in an isolated temp home (never ~/.nexus or port 4100):
//! - Separate WAL SQLite files `nexus.db` and `transport.db` with memory/hardening pragmas, and
//!   `NEXUS_STREAM_DB_PATH` preserved on `transport.db` for Gateway's stream relay.
//! - Plugin-prefixed tables/views/indexes inside `nexus.db` survive daemon restart (no destructive
//!   pruning), while known misplaced gateway/transport tables are still cleaned.
//! - Boot reconciliation across `nexus.db` and `transport.db` (separate per-file transactions):
//!   - Pre-restart `injecting` `in_flight` rows are marked terminal `error`/`delivery_outcome_unknown`
//!     (NEVER reset to `pending`, preventing double delivery after crash).
//!   - `pending` `in_flight` rows without a matching `pending` durable obligation in `nexus.db`
//!     (settled, dead-lettered, injecting, or orphaned) are dropped on boot.
//!   - `pending` `in_flight` rows WITH a matching `pending` durable obligation survive restart.
//!   - Orphan `messages` rows with zero `in_flight` rows are cleaned up; ephemeral `live_sessions`
//!     clear on boot.
//! - Allowlist-enforced 14-day retention pruner (`RetentionRegistry`) prunes only explicitly
//!   declared `Days14` tables and refuses `Keep` and undeclared tables.
//! - Core declared read-only shared views (`core_shared_sessions_v1`, `core_shared_delivery_v1`)
//!   expose non-secret projections.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use libsql::params;
use nexus_contracts::enums::{Kind, Scope};
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_store::repos::inbox::DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE;
use nexus_store::repos::{
    AgentRuntimes, Agents, DeliveryObligations, Inbox, LiveSessions, Messages, NewAgent,
    NewAgentRuntime, NewDeliveryObligation, NewLiveSession,
};
use nexus_store::{
    derive_transport_path, DaemonStore, RetentionClass, RetentionRegistry, CORE_SHARED_READ_VIEWS,
    RETENTION_14D_MS,
};

fn sandbox_dir(label: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "nexus-t1866-s1-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create sandbox dir");
    dir
}

async fn pragma_i64(store: &nexus_store::Store, pragma: &str) -> i64 {
    let mut rows = store.conn.query(pragma, ()).await.expect("pragma query");
    let row = rows.next().await.expect("pragma next").expect("pragma row");
    row.get::<i64>(0).expect("pragma i64")
}

async fn pragma_string(store: &nexus_store::Store, pragma: &str) -> String {
    let mut rows = store.conn.query(pragma, ()).await.expect("pragma query");
    let row = rows.next().await.expect("pragma next").expect("pragma row");
    row.get::<String>(0).expect("pragma string")
}

#[test]
fn derive_transport_path_maps_nexus_db_to_sibling_transport_db() {
    assert_eq!(
        derive_transport_path("/tmp/sandbox-home/nexus.db"),
        "/tmp/sandbox-home/transport.db"
    );
    assert_eq!(
        derive_transport_path("/tmp/sandbox-home/custom.db"),
        "/tmp/sandbox-home/custom.transport.db"
    );
    assert_eq!(derive_transport_path(":memory:"), ":memory:");
}

#[tokio::test]
async fn wal_pragmas_and_separate_files() {
    let dir = sandbox_dir("wal-pragmas");
    let nexus_db = dir.join("nexus.db");
    let expected_transport = dir.join("transport.db");

    let daemon = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
        .await
        .expect("open daemon store");

    assert_eq!(daemon.identity_path(), Some(nexus_db.as_path()));
    assert_eq!(daemon.transport_path(), Some(expected_transport.as_path()));
    assert!(nexus_db.exists(), "nexus.db must exist on disk");
    assert!(expected_transport.exists(), "transport.db must exist on disk");

    assert_eq!(
        pragma_string(daemon.identity(), "PRAGMA journal_mode")
            .await
            .to_ascii_lowercase(),
        "wal"
    );
    assert_eq!(
        pragma_string(daemon.transport(), "PRAGMA journal_mode")
            .await
            .to_ascii_lowercase(),
        "wal"
    );
    assert_eq!(pragma_i64(daemon.identity(), "PRAGMA cache_size").await, -65_536);
    assert_eq!(pragma_i64(daemon.transport(), "PRAGMA cache_size").await, -32_768);
    assert_eq!(pragma_i64(daemon.identity(), "PRAGMA temp_store").await, 2);
    assert_eq!(pragma_i64(daemon.identity(), "PRAGMA trusted_schema").await, 0);
    assert_eq!(pragma_i64(daemon.transport(), "PRAGMA trusted_schema").await, 0);
    #[cfg(target_pointer_width = "64")]
    {
        assert!(pragma_i64(daemon.identity(), "PRAGMA mmap_size").await >= 268_435_456);
        assert!(pragma_i64(daemon.transport(), "PRAGMA mmap_size").await >= 134_217_728);
    }

    drop(daemon);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn plugin_tables_survive_daemon_restart_without_pruning() {
    let dir = sandbox_dir("plugin-tables-survive");
    let nexus_db = dir.join("nexus.db");

    {
        let daemon = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
            .await
            .expect("open daemon store");

        daemon
            .identity()
            .conn
            .execute_batch(
                "CREATE TABLE testplug_items (id TEXT PRIMARY KEY, val TEXT NOT NULL);
                 CREATE INDEX idx_testplug_items_val ON testplug_items(val);
                 CREATE VIEW testplug_public AS SELECT id, val FROM testplug_items;
                 INSERT INTO testplug_items (id, val) VALUES ('k1', 'survives-restart');
                 CREATE TABLE notifications (id TEXT PRIMARY KEY);",
            )
            .await
            .expect("seed plugin and misplaced gateway tables");
    }

    let reopened = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
        .await
        .expect("reopen daemon store");

    let mut rows = reopened
        .identity()
        .conn
        .query("SELECT val FROM testplug_public WHERE id = 'k1'", ())
        .await
        .expect("query surviving plugin view");
    let row = rows.next().await.expect("row next").expect("row present");
    assert_eq!(row.get::<String>(0).expect("val"), "survives-restart");
    drop(rows);

    let mut gw = reopened
        .identity()
        .conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='notifications'",
            (),
        )
        .await
        .expect("check misplaced table");
    assert!(gw.next().await.expect("gw next").is_none());

    drop(gw);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn transport_reconciles_injecting_as_unknown_and_drops_orphan_pending() {
    let dir = sandbox_dir("transport-restart");
    let nexus_db = dir.join("nexus.db");

    {
        let daemon = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
            .await
            .expect("open daemon store");
        let store = daemon.compatibility_store();

        let base_msg = |id: &str, body: &str| Message {
            id: MessageId(id.into()),
            project: ProjectId("default".into()),
            from: "alice".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.into(),
            summary: None,
            provenance: Provenance {
                from: "alice".into(),
                kind: Kind::Agent,
                locality: Default::default(),
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: 1000,
            auto_reply: false,
            relay: None,
        };

        // 1. Post-fence mid-injection crash row (obligation is 'injecting') -> MUST become
        //    terminal error/delivery_outcome_unknown, NEVER pending!
        let m_inj = base_msg("m_stuck_injecting", "mid-injection crash");
        Messages::new(&store).insert(&m_inj).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_inj.id, &SessionId("s_bravo".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting', recipient_agent_id = 'a_bravo' WHERE message_id = 'm_stuck_injecting'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(daemon.identity())
            .insert(NewDeliveryObligation {
                message_id: "m_stuck_injecting".into(),
                recipient_agent_id: "a_bravo".into(),
                recipient_runtime_id: Some("s_bravo".into()),
                payload_json: "{}".into(),
                dedupe_key: "ob:m_stuck_injecting:a_bravo".into(),
                attempt: 1,
                state: "injecting".into(),
                created_at: 1000,
            })
            .await
            .unwrap();

        // 1b. Pre-fence injecting row (obligation still 'pending') -> MUST requeue to pending!
        let m_prefence = base_msg("m_prefence_inj", "pre-fence never admitted");
        Messages::new(&store).insert(&m_prefence).await.unwrap();
        Inbox::new(&store)
            .enqueue(&m_prefence.id, &SessionId("s_bravo".into()))
            .await
            .unwrap();
        daemon
            .transport()
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting', recipient_agent_id = 'a_bravo' WHERE message_id = 'm_prefence_inj'",
                (),
            )
            .await
            .unwrap();
        DeliveryObligations::new(daemon.identity())
            .insert(NewDeliveryObligation {
                message_id: "m_prefence_inj".into(),
                recipient_agent_id: "a_bravo".into(),
                recipient_runtime_id: Some("s_bravo".into()),
                payload_json: "{}".into(),
                dedupe_key: "ob:m_prefence_inj:a_bravo".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: 1000,
            })
            .await
            .unwrap();

        // 2. Legitimately pending message WITH a matching 'notified' obligation in nexus.db -> MUST survive!
        let m_pend = base_msg("m_pending_with_ob", "legit notified");
        Messages::new(&store).insert(&m_pend).await.unwrap();
        Inbox::new(&store)
            .enqueue_for_agent_with_timing(&m_pend.id, "a_bravo", Default::default())
            .await
            .unwrap();
        DeliveryObligations::new(daemon.identity())
            .insert(NewDeliveryObligation {
                message_id: "m_pending_with_ob".into(),
                recipient_agent_id: "a_bravo".into(),
                recipient_runtime_id: Some("s_bravo".into()),
                payload_json: "{}".into(),
                dedupe_key: "ob:m_pending_with_ob:a_bravo".into(),
                attempt: 0,
                state: "notified".into(),
                created_at: 1000,
            })
            .await
            .unwrap();

        // 3. Orphan pending in_flight row WITHOUT a pending obligation in nexus.db -> MUST be dropped!
        let m_orphan_pending = base_msg("m_orphan_pending", "already settled or dead-lettered");
        Messages::new(&store)
            .insert(&m_orphan_pending)
            .await
            .unwrap();
        Inbox::new(&store)
            .enqueue_for_agent_with_timing(&m_orphan_pending.id, "a_bravo", Default::default())
            .await
            .unwrap();

        // 4. Orphan message with no in_flight row -> MUST be cleaned up!
        let m_orphan_msg = base_msg("m_orphan_delivered", "already delivered");
        Messages::new(&store).insert(&m_orphan_msg).await.unwrap();

        LiveSessions::new(daemon.transport())
            .upsert(NewLiveSession {
                runtime_id: "s_bravo".into(),
                presence: "online".into(),
                connection_id: Some("c1".into()),
                boot_epoch: "boot_old".into(),
                updated_at: 1001,
            })
            .await
            .unwrap();
    }

    let reopened = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
        .await
        .expect("reopen daemon store");
    let report = reopened.reconcile_report();
    assert_eq!(report.cleared_live_sessions, 1);
    assert_eq!(report.marked_injecting_unknown, 1);
    assert_eq!(report.requeued_pre_fence_injecting, 1);
    assert_eq!(report.dropped_orphan_in_flight, 1);
    // Both m_orphan_pending (after its in_flight was dropped) and m_orphan_delivered cleaned.
    assert_eq!(report.cleaned_delivered_messages, 2);

    // 1b. Pre-fence injecting row was requeued to pending!
    let mut pf_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT state, error_code FROM in_flight WHERE message_id = 'm_prefence_inj'",
            (),
        )
        .await
        .unwrap();
    let pf_row = pf_rows.next().await.unwrap().expect("prefence row exists");
    assert_eq!(pf_row.get::<String>(0).unwrap(), "pending");
    assert!(pf_row.get::<Option<String>>(1).unwrap().is_none());
    drop(pf_rows);

    // 1. Mid-injection row is terminal error/delivery_outcome_unknown, NEVER pending!
    let mut rows = reopened
        .transport()
        .conn
        .query(
            "SELECT state, error_code FROM in_flight WHERE message_id = 'm_stuck_injecting'",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().expect("injecting row preserved as error");
    assert_eq!(row.get::<String>(0).unwrap(), "error");
    assert_eq!(
        row.get::<String>(1).unwrap(),
        DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE
    );
    drop(rows);

    // 2. Pending message with durable obligation survived intact!
    let mut p_rows = reopened
        .transport()
        .conn
        .query(
            "SELECT state FROM in_flight WHERE message_id = 'm_pending_with_ob'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        p_rows.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
        "pending"
    );
    drop(p_rows);

    // 3. Orphan pending row and orphan messages are gone!
    for gone in ["m_orphan_pending", "m_orphan_delivered"] {
        let mut r = reopened
            .transport()
            .conn
            .query("SELECT 1 FROM messages WHERE message_id = ?1", params![gone])
            .await
            .unwrap();
        assert!(r.next().await.unwrap().is_none(), "{gone} should be cleaned");
    }

    assert!(LiveSessions::new(reopened.transport())
        .find("s_bravo")
        .await
        .unwrap()
        .is_none());

    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn retention_registry_allowlist_and_core_shared_views() {
    let dir = sandbox_dir("retention-and-views");
    let nexus_db = dir.join("nexus.db");
    let daemon = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
        .await
        .expect("open daemon store");

    let now_ms: i64 = 2_000_000_000_000;
    let cutoff = now_ms - RETENTION_14D_MS;
    daemon
        .identity()
        .conn
        .execute_batch(
            "CREATE TABLE testplug_history (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL);
             CREATE TABLE testplug_definitional (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL);
             CREATE TABLE testplug_undeclared (id INTEGER PRIMARY KEY, created_at INTEGER NOT NULL);",
        )
        .await
        .expect("create tables");
    for i in 0..7 {
        daemon
            .identity()
            .conn
            .execute(
                "INSERT INTO testplug_history (id, created_at) VALUES (?1, ?2)",
                params![i, cutoff - 1000 - i],
            )
            .await
            .unwrap();
    }
    for i in 7..10 {
        daemon
            .identity()
            .conn
            .execute(
                "INSERT INTO testplug_history (id, created_at) VALUES (?1, ?2)",
                params![i, cutoff + 1000 + i],
            )
            .await
            .unwrap();
    }
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO testplug_definitional (id, created_at) VALUES (1, ?1)",
            params![cutoff - 5000],
        )
        .await
        .unwrap();
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO testplug_undeclared (id, created_at) VALUES (1, ?1)",
            params![cutoff - 5000],
        )
        .await
        .unwrap();

    let mut registry = RetentionRegistry::new();
    registry
        .register(
            "testplug_history",
            RetentionClass::Days14 {
                timestamp_column: "created_at".into(),
            },
        )
        .unwrap();
    registry
        .register("testplug_definitional", RetentionClass::Keep)
        .unwrap();

    // Undeclared tables default to Keep and MUST be refused.
    assert_eq!(registry.class_for("testplug_undeclared"), RetentionClass::Keep);
    assert!(registry
        .prune_table_batch(daemon.identity(), "testplug_undeclared", now_ms, 5)
        .await
        .is_err());
    // Explicit Keep tables MUST be refused.
    assert!(registry
        .prune_table_batch(daemon.identity(), "testplug_definitional", now_ms, 5)
        .await
        .is_err());
    // Unsafe SQL identifiers rejected at registration.
    assert!(registry
        .register(
            "testplug_history; DROP TABLE agents;",
            RetentionClass::Days14 {
                timestamp_column: "created_at".into(),
            },
        )
        .is_err());

    // Declared Days14 table prunes in bounded chunks (5 then 2 then 0).
    let first = registry
        .prune_table_batch(daemon.identity(), "testplug_history", now_ms, 5)
        .await
        .unwrap();
    assert_eq!(first, 5);
    let second = registry
        .prune_table_batch(daemon.identity(), "testplug_history", now_ms, 5)
        .await
        .unwrap();
    assert_eq!(second, 2);
    let third = registry
        .prune_table_batch(daemon.identity(), "testplug_history", now_ms, 5)
        .await
        .unwrap();
    assert_eq!(third, 0);

    // Core shared read-only views exist and expose non-secret projections.
    for view in CORE_SHARED_READ_VIEWS {
        let mut rows = daemon
            .identity()
            .conn
            .query(
                "SELECT 1 FROM sqlite_master WHERE type = 'view' AND name = ?1",
                params![*view],
            )
            .await
            .unwrap();
        assert!(rows.next().await.unwrap().is_some(), "missing {view}");
    }

    Agents::new(daemon.identity())
        .create(NewAgent {
            agent_id: "a_view_probe".into(),
            project: "default".into(),
            name: Some("probe".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(daemon.identity())
        .create(NewAgentRuntime {
            runtime_id: "s_view_probe".into(),
            agent_id: "a_view_probe".into(),
            harness: "codex".into(),
            cwd: Some("/work".into()),
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    DeliveryObligations::new(daemon.identity())
        .insert(NewDeliveryObligation {
            message_id: "m_view_probe".into(),
            recipient_agent_id: "a_view_probe".into(),
            recipient_runtime_id: Some("s_view_probe".into()),
            payload_json: r#"{"secret":"not-exposed"}"#.into(),
            dedupe_key: "view-probe".into(),
            attempt: 1,
            state: "pending".into(),
            created_at: 42,
        })
        .await
        .unwrap();

    let mut s_rows = daemon
        .identity()
        .conn
        .query(
            "SELECT session_id, agent_id, name FROM core_shared_sessions_v1 WHERE session_id = 's_view_probe'",
            (),
        )
        .await
        .unwrap();
    let s_row = s_rows.next().await.unwrap().expect("session row");
    assert_eq!(s_row.get::<String>(2).unwrap(), "probe");
    drop(s_rows);

    let mut d_rows = daemon
        .identity()
        .conn
        .query(
            "SELECT message_id, state FROM core_shared_delivery_v1 WHERE message_id = 'm_view_probe'",
            (),
        )
        .await
        .unwrap();
    let d_row = d_rows.next().await.unwrap().expect("delivery row");
    assert_eq!(d_row.get::<String>(1).unwrap(), "pending");
    drop(d_rows);

    drop(daemon);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn transport_honors_nexus_stream_db_path() {
    // Every daemon store reads this override. Set it only for this test in a
    // child so parallel store opens cannot contend for the same SQLite file.
    const CHILD: &str = "NEXUS_STREAM_PATH_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let dir = sandbox_dir("stream-db-path");
        let stream_db = dir.join("custom-stream.db");
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "transport_honors_nexus_stream_db_path"])
            .env(CHILD, &dir)
            .env("NEXUS_STREAM_DB_PATH", &stream_db)
            .status()
            .expect("run isolated stream path test");
        assert!(result.success());
        assert!(stream_db.is_file(), "the child must open the custom stream database");
        std::fs::remove_dir_all(dir).unwrap();
        return;
    }
    let dir = PathBuf::from(std::env::var_os(CHILD).unwrap());
    let nexus_db = dir.join("nexus.db");
    let stream_db = dir.join("custom-stream.db");

    let daemon = DaemonStore::open(nexus_db.to_string_lossy().as_ref())
        .await
        .expect("open daemon store");
    assert_eq!(
        daemon.transport().stream_db_path(),
        Some(stream_db.to_string_lossy().as_ref())
    );
    assert_eq!(
        daemon.identity().stream_db_path(),
        None,
        "identity must keep anonymous mem stream db"
    );
}
