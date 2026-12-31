use nexus_store::Store;

struct MigrationCountLog(std::sync::Arc<std::sync::Mutex<Vec<u64>>>);

#[tokio::test]
async fn agy_upgrade_notice_is_visible_without_an_info_subscriber() {
    const CHILD: &str = "NEXUS_AGY_MIGRATION_NOTICE_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        store
            .conn
            .execute_batch(LEGACY_ANTIGRAVITY_ROWS)
            .await
            .unwrap();
        store
            .conn
            .execute_batch(LEGACY_ANTIGRAVITY_COMPAT_ROWS)
            .await
            .unwrap();
        store.migrate().await.unwrap();
        store.migrate().await.unwrap();
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "agy_upgrade_notice_is_visible_without_an_info_subscriber",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env_remove("RUST_LOG")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let stderr = String::from_utf8(child.stderr).unwrap();
    assert_eq!(
        stderr
            .lines()
            .filter(|line| line.starts_with("nexus-store: migrated 6 harness-token rows"))
            .count(),
        1,
        "the successful migration must be visible once without INFO logging: {stderr:?}"
    );
}

impl tracing::Subscriber for MigrationCountLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor<'a>(&'a std::sync::Mutex<Vec<u64>>);
        impl tracing::field::Visit for Visitor<'_> {
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "rows_migrated" {
                    self.0.lock().unwrap().push(value);
                }
            }
        }
        event.record(&mut Visitor(&self.0));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

// Exact typed fields written by the 85b0b18 prototype. Vendor ids, paths and
// metadata deliberately contain the old spelling and must not be rewritten.
const LEGACY_ANTIGRAVITY_ROWS: &str = r#"
INSERT INTO agents(agent_id, project, default_harness, created_at, metadata_json)
VALUES ('a_agy', 'default', 'antigravity', 85, '{"vendor":"antigravity"}');
INSERT INTO agent_runtimes(runtime_id, agent_id, harness, started_at, model_observer_token)
VALUES ('s_agy', 'a_agy', 'antigravity', 85, 'observer-antigravity');
INSERT INTO initial_prompt_deliveries
  (runtime_id, agent_id, session_id, harness, template, rendered_prompt,
   client_message_id, status, created_at_ms)
VALUES ('s_agy', 'a_agy', 's_agy', 'antigravity', 'antigravity',
        'keep antigravity', 'msg_agy', 'pending', 85);
INSERT INTO native_thread_bindings
  (provider, kind, native_thread_id, agent_id, project, created_at, updated_at)
VALUES ('antigravity', 'harness', 'native-antigravity', 'a_agy', 'default', 85, 86),
       ('antigravity', 'im', 'external-antigravity', 'a_agy', 'default', 85, 86),
       ('custom-antigravity', 'harness', 'custom', 'a_agy', 'default', 85, 86);
"#;

const LEGACY_ANTIGRAVITY_COMPAT_ROWS: &str = r#"
INSERT INTO sessions(session_id, agent_id, agent, cwd, metadata_json)
VALUES ('s_agy', 'a_agy', 'antigravity', '/tmp/antigravity', '{"keep":"antigravity"}');
INSERT INTO transcript_archive
  (runtime_id, agent_name, project, harness, source_kind, source_path, archive_path,
   created_at, updated_at)
VALUES ('s_agy', 'nimbus', 'default', 'antigravity', 'native',
        '/tmp/antigravity/source', '/tmp/antigravity/archive', 85, 86);
CREATE TABLE antigravity_runtime_state (
  runtime_id TEXT PRIMARY KEY, bridge_dir TEXT, antigravity_session_id TEXT,
  transcript_path TEXT, launch_cwd TEXT, tmux_socket TEXT, tmux_session TEXT,
  bridge_pid INTEGER, hook_cursor INTEGER NOT NULL DEFAULT 0,
  transcript_cursor INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
INSERT INTO antigravity_runtime_state
  (runtime_id, bridge_dir, antigravity_session_id, hook_cursor, created_at, updated_at)
VALUES ('s_agy', '/tmp/antigravity', 'native-antigravity', 123, 85, 86);
"#;

async fn agy_tokens(store: &Store) -> String {
    single_text(
        store,
        "SELECT json_array(
        (SELECT default_harness FROM agents WHERE agent_id='a_agy'),
        (SELECT harness FROM agent_runtimes WHERE runtime_id='s_agy'),
        (SELECT harness FROM initial_prompt_deliveries WHERE runtime_id='s_agy'),
        (SELECT provider FROM native_thread_bindings WHERE native_thread_id='native-antigravity'))",
    )
    .await
}

async fn agy_non_token_witness(store: &Store) -> String {
    single_text(store, "SELECT json_array(
        (SELECT metadata_json FROM agents WHERE agent_id='a_agy'),
        (SELECT model_observer_token FROM agent_runtimes WHERE runtime_id='s_agy'),
        (SELECT json_array(template,rendered_prompt,status,created_at_ms) FROM initial_prompt_deliveries WHERE runtime_id='s_agy'),
        (SELECT json_array(native_thread_id,agent_id,project,created_at,updated_at) FROM native_thread_bindings WHERE native_thread_id='native-antigravity'),
        (SELECT provider FROM native_thread_bindings WHERE native_thread_id='external-antigravity'),
        (SELECT provider FROM native_thread_bindings WHERE native_thread_id='custom'))")
        .await
}

#[tokio::test]
async fn antigravity_85b0b18_records_reopen_as_agy_without_rewriting_native_state() {
    let dir = std::env::temp_dir().join(format!(
        "agy-migrate-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("legacy.db");
    let store = Store::open(path.to_str().unwrap()).await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_ROWS)
        .await
        .unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_COMPAT_ROWS)
        .await
        .unwrap();
    let witness = agy_non_token_witness(&store).await;
    let markers = schema_rows(&store).await;
    drop(store);

    let reopened = Store::open(path.to_str().unwrap()).await.unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(agy_tokens(&reopened).await, r#"["agy","agy","agy","agy"]"#);
    assert_eq!(
        single_text(
            &reopened,
            "SELECT agent FROM sessions WHERE session_id='s_agy'"
        )
        .await,
        "agy"
    );
    assert_eq!(
        single_text(
            &reopened,
            "SELECT harness FROM transcript_archive WHERE runtime_id='s_agy'"
        )
        .await,
        "agy"
    );
    assert_eq!(agy_non_token_witness(&reopened).await, witness);
    assert_eq!(schema_rows(&reopened).await, markers);
    assert_eq!(single_text(&reopened, "SELECT json_array(bridge_dir,antigravity_session_id,hook_cursor,created_at,updated_at) FROM antigravity_runtime_state").await,
        r#"["/tmp/antigravity","native-antigravity",123,85,86]"#);
    assert_eq!(
        single_text(
            &reopened,
            "SELECT json_array(cwd,metadata_json) FROM sessions WHERE session_id='s_agy'"
        )
        .await,
        r#"["/tmp/antigravity","{\"keep\":\"antigravity\"}"]"#
    );
    reopened.migrate().await.unwrap();
    assert_eq!(agy_tokens(&reopened).await, r#"["agy","agy","agy","agy"]"#);
    assert_eq!(agy_non_token_witness(&reopened).await, witness);
    // Exact manual reverse for a full compatibility database, never a live store.
    reopened.conn.execute_transactional_batch("UPDATE sessions SET agent='antigravity' WHERE agent='agy';
      UPDATE agents SET default_harness='antigravity' WHERE default_harness='agy';
      UPDATE agent_runtimes SET harness='antigravity' WHERE harness='agy';
      UPDATE initial_prompt_deliveries SET harness='antigravity' WHERE harness='agy';
      UPDATE transcript_archive SET harness='antigravity' WHERE harness='agy';
      UPDATE native_thread_bindings SET provider='antigravity' WHERE provider='agy' AND kind='harness';").await.unwrap();
    assert_eq!(
        agy_tokens(&reopened).await,
        r#"["antigravity","antigravity","antigravity","antigravity"]"#
    );
    assert_eq!(agy_non_token_witness(&reopened).await, witness);
    assert_eq!(
        single_text(
            &reopened,
            "SELECT agent FROM sessions WHERE session_id='s_agy'"
        )
        .await,
        "antigravity"
    );
    assert_eq!(
        single_text(
            &reopened,
            "SELECT harness FROM transcript_archive WHERE runtime_id='s_agy'"
        )
        .await,
        "antigravity"
    );
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn antigravity_split_identity_capsule_migrates_and_manual_reverse_restores_tokens() {
    let dir = std::env::temp_dir().join(format!(
        "agy-split-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("identity.db");
    let daemon = nexus_store::daemon_store::DaemonStore::open(path.to_str().unwrap())
        .await
        .unwrap();
    let store = daemon.identity();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_ROWS)
        .await
        .unwrap();
    store.conn.execute_batch("INSERT INTO identity_sessions
      (runtime_id, agent_id, project, harness, mode, native_resume_key, client_key, updated_at)
      VALUES ('s_agy','a_agy','default','antigravity','tui','native-antigravity','fixture-key',85);").await.unwrap();
    let witness = agy_non_token_witness(store).await;
    let old_tokens = agy_tokens(store).await;
    drop(daemon);
    let reopened = nexus_store::daemon_store::DaemonStore::open(path.to_str().unwrap())
        .await
        .unwrap();
    let store = reopened.identity();
    assert_eq!(agy_tokens(store).await, r#"["agy","agy","agy","agy"]"#);
    assert_eq!(
        single_text(store, "SELECT harness FROM identity_sessions").await,
        "agy"
    );
    assert_eq!(
        single_text(
            store,
            "SELECT json_array(native_resume_key,client_key,updated_at) FROM identity_sessions"
        )
        .await,
        // The reopen also hashes the legacy plaintext client key in place (T-1234); every other
        // column keeps its value.
        format!(r#"["native-antigravity","{}",85]"#, nexus_store::client_key::hash("fixture-key"))
    );
    assert_eq!(agy_non_token_witness(store).await, witness);
    // Exact manual reverse statements documented for an operator's split identity file.
    store.conn.execute_transactional_batch("UPDATE agents SET default_harness='antigravity' WHERE default_harness='agy';
      UPDATE agent_runtimes SET harness='antigravity' WHERE harness='agy';
      UPDATE identity_sessions SET harness='antigravity' WHERE harness='agy';
      UPDATE initial_prompt_deliveries SET harness='antigravity' WHERE harness='agy';
      UPDATE native_thread_bindings SET provider='antigravity' WHERE provider='agy' AND kind='harness';").await.unwrap();
    assert_eq!(agy_tokens(store).await, old_tokens);
    assert_eq!(
        single_text(store, "SELECT harness FROM identity_sessions").await,
        "antigravity"
    );
    assert_eq!(agy_non_token_witness(store).await, witness);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn agy_binding_collision_rolls_back_every_token_update() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_ROWS)
        .await
        .unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_COMPAT_ROWS)
        .await
        .unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO native_thread_bindings
      (provider,kind,native_thread_id,agent_id,project,created_at,updated_at)
      VALUES ('agy','harness','native-antigravity','a_other','default',90,91);",
        )
        .await
        .unwrap();
    let tokens = agy_tokens(&store).await;
    let witness = agy_non_token_witness(&store).await;
    store
        .migrate()
        .await
        .expect_err("a provider-key collision must refuse, not merge bindings");
    assert_eq!(agy_tokens(&store).await, tokens);
    assert_eq!(agy_non_token_witness(&store).await, witness);
    assert_eq!(
        single_text(
            &store,
            "SELECT agent FROM sessions WHERE session_id='s_agy'"
        )
        .await,
        "antigravity"
    );
    assert_eq!(
        single_text(
            &store,
            "SELECT harness FROM transcript_archive WHERE runtime_id='s_agy'"
        )
        .await,
        "antigravity"
    );
    assert_eq!(
        single_text(
            &store,
            "SELECT agent_id FROM native_thread_bindings WHERE provider='agy'"
        )
        .await,
        "a_other"
    );
}

#[tokio::test]
async fn agy_upgrade_logs_committed_row_count_once_and_never_logs_rollback_as_success() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_ROWS)
        .await
        .unwrap();
    store
        .conn
        .execute_batch(LEGACY_ANTIGRAVITY_COMPAT_ROWS)
        .await
        .unwrap();
    let counts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let _subscriber = tracing::subscriber::set_default(MigrationCountLog(counts.clone()));
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    assert_eq!(*counts.lock().unwrap(), vec![6]);
    // Reintroduce one old token and an actual conflicting binding. The earlier
    // typed update must roll back, and the failed transaction must not log success.
    store
        .conn
        .execute_batch(
            "UPDATE agents SET default_harness='antigravity';
      INSERT INTO native_thread_bindings
        (provider,kind,native_thread_id,agent_id,project,created_at,updated_at)
      VALUES ('antigravity','harness','native-antigravity','a_conflict','default',90,91);",
        )
        .await
        .unwrap();
    store.migrate().await.expect_err("conflict must roll back");
    assert_eq!(
        single_text(&store, "SELECT default_harness FROM agents").await,
        "antigravity"
    );
    assert_eq!(*counts.lock().unwrap(), vec![6]);
}

#[tokio::test]
async fn fresh_store_creates_one_complete_named_baseline_and_reopens_idempotently() {
    let store = Store::open(":memory:").await.unwrap();

    store.migrate().await.unwrap();
    store.migrate().await.unwrap();

    for table in [
        "sessions",
        "agents",
        "agent_credentials",
        "agent_acl_grants",
        "agent_runtimes",
        "retired_model_runtime_ids",
        "agent_groups",
        "agent_group_members",
        "messages",
        "in_flight",
        "inbox_subscriptions",
        "inbox_subscription_batches",
        "threads",
        "thread_members",
        "topics",
        "subscriptions",
        "notifications",
        "developer_event_topics",
        "developer_events",
        "command_intents",
        "command_intent_events",
        "command_queue_mutations",
        "daemon_state",
        "initial_prompt_deliveries",
        "sources",
        "agent_session_turns",
        "agent_session_messages",
        "agent_session_stream_cursors",
        "transcript_archive",
        "native_thread_bindings",
        "producer_identities",
        "reply_contexts",
        "messages_fts",
    ] {
        assert!(
            object_exists(&store, "table", table).await,
            "missing table {table}"
        );
    }
    for (kind, name) in [
        ("view", "nexus_broadcast_ingress"),
        ("trigger", "nexus_broadcast_ingress_insert"),
        ("trigger", "trg_command_intent_queue_insert"),
        ("trigger", "trg_command_intent_queue_update"),
        ("trigger", "in_flight_reply_context_on_injecting"),
    ] {
        assert!(
            object_exists(&store, kind, name).await,
            "missing {kind} {name}"
        );
    }
    assert!(!object_exists(&store, "table", "projects").await);
    assert!(!object_exists(&store, "table", "message_vectors").await);
    assert!(!object_exists(&store, "table", "stream_events").await);
    assert!(attached_table_exists(&store, "mem", "stream_events").await);
    assert!(attached_table_exists(&store, "mem", "stream_raw").await);

    assert_eq!(
        schema_rows(&store).await,
        vec![
            (1, "v0.1.0_baseline".into()),
            (2, "v0.1.5_message_hooks".into()),
            (3, "v0.1.5_delivery_timing".into()),
            (4, "v0.1.6_caller_principal".into()),
            (5, "v0.1.6_caller_authority".into()),
        ]
    );
}

#[tokio::test]
async fn baseline_contains_current_identity_routing_and_delivery_columns() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();

    for (table, column) in [
        ("sessions", "agent_id"),
        ("sessions", "metadata_json"),
        ("sessions", "transport"),
        ("agents", "owner_agent_id"),
        ("agents", "lifecycle_state"),
        ("agents", "dead_reason"),
        ("agent_runtimes", "os_pid"),
        ("agent_runtimes", "os_pgid"),
        ("agent_runtimes", "model_observer_token"),
        ("agent_runtimes", "model_observer_sequence"),
        ("agent_runtimes", "model_report_revision"),
        ("agent_runtimes", "model_report_json"),
        ("messages", "from_agent_id"),
        ("messages", "to_agent_id"),
        ("messages", "sender_session_id"),
        ("messages", "idempotency_key"),
        ("messages", "metadata_json"),
        ("messages", "mention_json"),
        ("in_flight", "recipient_agent_id"),
        ("in_flight", "attempt_count"),
        ("in_flight", "attempt_started_at"),
        ("in_flight", "error_code"),
        ("in_flight", "error_reason"),
        ("in_flight", "error_details_json"),
        ("in_flight", "delivery_timing"),
        ("threads", "archived_at"),
        ("threads", "metadata_json"),
        ("threads", "topic"),
        ("threads", "description"),
        ("thread_members", "agent_id"),
        ("subscriptions", "subscriber_agent_id"),
        ("command_intents", "caller_agent_id"),
        ("command_intents", "caller_runtime_id"),
        ("command_intents", "caller_principal_id"),
        ("command_intents", "idempotency_key"),
        ("command_intents", "revision"),
        ("developer_events", "data_json"),
        ("agent_acl_grants", "principal_agent_id"),
        ("agent_acl_grants", "granted_by_agent_id"),
        ("initial_prompt_deliveries", "client_message_id"),
        ("native_thread_bindings", "provider"),
        ("native_thread_bindings", "kind"),
        ("inbox_subscription_batches", "message_signature"),
        ("native_thread_bindings", "native_thread_id"),
        ("producer_identities", "producer_id"),
        ("transcript_archive", "archive_offset"),
        ("reply_contexts", "recipient_key"),
        ("command_intents", "caller_validated_boot_epoch"),
    ] {
        assert!(
            column_exists(&store, table, column).await,
            "missing {table}.{column}"
        );
    }
}

#[tokio::test]
async fn initial_baseline_upgrades_to_message_hook_schema_without_losing_rows() {
    const INITIAL_PUBLIC_SCHEMA: &str = include_str!("../../../migrations/0001_init.sql");

    let store = Store::open(":memory:").await.unwrap();
    store
        .conn
        .execute_batch(
            "CREATE TABLE schema_migrations (
               version INTEGER PRIMARY KEY,
               name TEXT NOT NULL,
               applied_at INTEGER NOT NULL
             );",
        )
        .await
        .unwrap();
    store.conn.execute_batch(INITIAL_PUBLIC_SCHEMA).await.unwrap();
    store
        .conn
        .execute_batch(
            "ALTER TABLE command_intents DROP COLUMN caller_principal_id;
             ALTER TABLE command_intents DROP COLUMN caller_validated_boot_epoch;",
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO schema_migrations(version, name, applied_at)
             VALUES (1, 'v0.1.0_baseline', 1)",
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO messages(
               message_id, from_name, kind, to_name, body, provenance, project, created_at
             ) VALUES (
               'm_existing', 'ana', 'agent', 'ben', 'preserve-me', '{}', 'default', 1
             )",
            (),
        )
        .await
        .unwrap();

    store.migrate().await.unwrap();

    assert_eq!(
        schema_rows(&store).await,
        vec![
            (1, "v0.1.0_baseline".into()),
            (2, "v0.1.5_message_hooks".into()),
            (3, "v0.1.5_delivery_timing".into()),
            (4, "v0.1.6_caller_principal".into()),
            (5, "v0.1.6_caller_authority".into()),
        ]
    );
    assert!(column_exists(&store, "messages", "mention_json").await);
    assert!(view_column_exists(&store, "nexus_broadcast_ingress", "metadata_json").await);
    assert!(view_column_exists(&store, "nexus_broadcast_ingress", "mention_json").await);
    assert!(view_column_exists(&store, "nexus_broadcast_ingress", "delivery_timing").await);
    assert!(column_exists(&store, "command_intents", "caller_principal_id").await);
    assert!(column_exists(&store, "command_intents", "caller_validated_boot_epoch").await);
    assert_eq!(
        single_text(
            &store,
            "SELECT body FROM messages WHERE message_id = 'm_existing'"
        )
        .await,
        "preserve-me"
    );
}

#[tokio::test]
async fn published_caller_validation_upgrades_to_combined_authority() {
    let store = seeded_legacy_caller_store(
        "v0.1.5_caller_validation",
        "caller_principal_id",
        "caller_validated_boot_epoch",
        "boot_beta",
    )
    .await;

    store.migrate().await.unwrap();

    assert!(column_exists(&store, "command_intents", "caller_principal_id").await);
    assert_eq!(
        single_text(
            &store,
            "SELECT caller_validated_boot_epoch FROM command_intents WHERE command_id = 'cmd_v4'"
        )
        .await,
        "boot_beta"
    );
    assert_eq!(
        schema_rows(&store).await,
        vec![
            (1, "v0.1.0_baseline".into()),
            (2, "v0.1.5_message_hooks".into()),
            (3, "v0.1.5_delivery_timing".into()),
            (4, "v0.1.5_caller_validation".into()),
            (5, "v0.1.6_caller_authority".into()),
        ]
    );
}

#[tokio::test]
async fn published_caller_principal_upgrades_to_combined_authority() {
    let store = seeded_legacy_caller_store(
        "v0.1.6_caller_principal",
        "caller_validated_boot_epoch",
        "caller_principal_id",
        "h_external",
    )
    .await;

    store.migrate().await.unwrap();

    assert!(column_exists(&store, "command_intents", "caller_validated_boot_epoch").await);
    assert_eq!(
        single_text(
            &store,
            "SELECT caller_principal_id FROM command_intents WHERE command_id = 'cmd_v4'"
        )
        .await,
        "h_external"
    );
    assert_eq!(
        schema_rows(&store).await,
        vec![
            (1, "v0.1.0_baseline".into()),
            (2, "v0.1.5_message_hooks".into()),
            (3, "v0.1.5_delivery_timing".into()),
            (4, "v0.1.6_caller_principal".into()),
            (5, "v0.1.6_caller_authority".into()),
        ]
    );
}

#[tokio::test]
async fn in_flight_state_sweeps_use_partial_indexes() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();

    for (index, sql) in [
        (
            "idx_in_flight_undrained",
            "SELECT f.in_flight_id FROM in_flight f JOIN messages m \
             ON m.message_id = f.message_id WHERE f.state IN ('pending','notified') \
             AND m.created_at <= 10",
        ),
        (
            "idx_in_flight_injecting",
            "SELECT in_flight_id FROM in_flight WHERE state = 'injecting' ORDER BY in_flight_id",
        ),
        (
            "idx_in_flight_error",
            "SELECT f.in_flight_id FROM in_flight f JOIN messages m \
             ON m.message_id = f.message_id WHERE f.state = 'error'",
        ),
    ] {
        assert!(
            object_exists(&store, "index", index).await,
            "missing {index}"
        );
        let mut rows = store
            .conn
            .query(&format!("EXPLAIN QUERY PLAN {sql}"), ())
            .await
            .unwrap();
        let mut plan = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            plan.push(row.get::<String>(3).unwrap());
        }
        assert!(
            plan.iter().any(|detail| detail.contains(index)),
            "expected {index} in plan {plan:?}"
        );
    }
}

#[tokio::test]
async fn command_intents_queue_indexes_apply_idempotently_to_existing_stores() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
        .conn
        .execute_batch(
            "DROP INDEX idx_command_intents_kind_created;
             DROP INDEX idx_command_intent_events_command_seq;",
        )
        .await
        .unwrap();
    assert!(!object_exists(&store, "index", "idx_command_intents_kind_created").await);
    assert!(!object_exists(&store, "index", "idx_command_intent_events_command_seq").await);

    store.migrate().await.unwrap();
    store.migrate().await.unwrap();

    assert!(object_exists(&store, "index", "idx_command_intents_kind_created").await);
    assert!(object_exists(&store, "index", "idx_command_intent_events_command_seq").await);

    let id_path = std::env::temp_dir().join(format!(
        "nexus-migrate-queue-idx-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let daemon = nexus_store::DaemonStore::open(id_path.to_str().unwrap())
        .await
        .unwrap();
    assert!(object_exists(daemon.identity(), "index", "idx_command_intents_kind_created").await);
    assert!(
        object_exists(
            daemon.identity(),
            "index",
            "idx_command_intent_events_command_seq"
        )
        .await
    );
    drop(daemon);

    let raw = Store::open(id_path.to_str().unwrap()).await.unwrap();
    raw.conn
        .execute_batch(
            "DROP INDEX idx_command_intents_kind_created;
             DROP INDEX idx_command_intent_events_command_seq;",
        )
        .await
        .unwrap();
    drop(raw);

    let reopened = nexus_store::DaemonStore::open(id_path.to_str().unwrap())
        .await
        .unwrap();
    assert!(object_exists(reopened.identity(), "index", "idx_command_intents_kind_created").await);
    assert!(
        object_exists(
            reopened.identity(),
            "index",
            "idx_command_intent_events_command_seq"
        )
        .await
    );
    drop(reopened);
    let _ = std::fs::remove_file(&id_path);
}

#[tokio::test]
async fn pre_release_upgrade_ladder_is_rejected_without_mutation() {
    let store = Store::open(":memory:").await.unwrap();
    store
        .conn
        .execute_batch(
            "CREATE TABLE schema_migrations (
               version INTEGER PRIMARY KEY,
               applied_at INTEGER
             );
             INSERT INTO schema_migrations(version, applied_at)
               VALUES (1, 1), (2, 2), (17, 17);
             CREATE TABLE pre_release_sentinel(value TEXT NOT NULL);
             INSERT INTO pre_release_sentinel VALUES ('preserve-me');",
        )
        .await
        .unwrap();

    let error = store.migrate().await.unwrap_err().to_string();
    assert!(error.contains("pre-release"), "unexpected error: {error}");
    assert!(
        error.contains("published forward migrations"),
        "unexpected error: {error}"
    );
    assert_eq!(
        single_text(&store, "SELECT value FROM pre_release_sentinel").await,
        "preserve-me"
    );
    assert_eq!(pre_release_schema_versions(&store).await, vec![1, 2, 17]);
}

#[tokio::test]
async fn unmarked_nonempty_store_is_rejected_without_mutation() {
    let store = Store::open(":memory:").await.unwrap();
    store
        .conn
        .execute_batch(
            "CREATE TABLE operator_data(value TEXT NOT NULL);
             INSERT INTO operator_data VALUES ('preserve-me');",
        )
        .await
        .unwrap();

    let error = store.migrate().await.unwrap_err().to_string();
    assert!(
        error.contains("unrecognized non-empty"),
        "unexpected error: {error}"
    );
    assert!(!object_exists(&store, "table", "schema_migrations").await);
    assert_eq!(
        single_text(&store, "SELECT value FROM operator_data").await,
        "preserve-me"
    );
}

#[tokio::test]
async fn named_baseline_with_missing_required_object_fails_closed() {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store.conn.execute("DROP TABLE messages", ()).await.unwrap();

    let error = store.migrate().await.unwrap_err().to_string();
    assert!(
        error.contains("incomplete v0.1.0"),
        "unexpected error: {error}"
    );
    assert!(error.contains("messages"), "unexpected error: {error}");
}

async fn seeded_legacy_caller_store(
    marker: &str,
    drop_column: &str,
    authority_column: &str,
    authority_value: &str,
) -> Store {
    const BASELINE: &str = include_str!("../../../migrations/0001_init.sql");
    const MESSAGE_HOOKS: &str = include_str!("../../../migrations/0002_message_hooks.sql");
    const DELIVERY_TIMING: &str = include_str!("../../../migrations/0003_delivery_timing.sql");

    let store = Store::open(":memory:").await.unwrap();
    store
        .conn
        .execute_batch(
            "CREATE TABLE schema_migrations (
               version INTEGER PRIMARY KEY,
               name TEXT NOT NULL,
               applied_at INTEGER NOT NULL
             );",
        )
        .await
        .unwrap();
    store.conn.execute_batch(BASELINE).await.unwrap();
    store.conn.execute_batch(MESSAGE_HOOKS).await.unwrap();
    store.conn.execute_batch(DELIVERY_TIMING).await.unwrap();
    store
        .conn
        .execute(
            &format!("ALTER TABLE command_intents DROP COLUMN {drop_column}"),
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO schema_migrations VALUES (1, 'v0.1.0_baseline', 1);
             INSERT INTO schema_migrations VALUES (2, 'v0.1.5_message_hooks', 2);
             INSERT INTO schema_migrations VALUES (3, 'v0.1.5_delivery_timing', 3);",
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO schema_migrations VALUES (4, ?1, 4)",
            libsql::params![marker],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            &format!(
                "INSERT INTO command_intents (
                   command_id, kind, status, project, caller_name, {authority_column},
                   request_json, created_at
                 ) VALUES ('cmd_v4', 'test.intent', 'pending', 'default', 'caller', ?1, '{{}}', 5)"
            ),
            libsql::params![authority_value],
        )
        .await
        .unwrap();
    store
}

async fn object_exists(store: &Store, kind: &str, name: &str) -> bool {
    let mut rows = store
        .conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = ?1 AND name = ?2 LIMIT 1",
            libsql::params![kind, name],
        )
        .await
        .unwrap();
    rows.next().await.unwrap().is_some()
}

async fn attached_table_exists(store: &Store, schema: &str, table: &str) -> bool {
    let sql = format!("SELECT 1 FROM {schema}.sqlite_master WHERE type = 'table' AND name = ?1");
    let mut rows = store
        .conn
        .query(&sql, libsql::params![table])
        .await
        .unwrap();
    rows.next().await.unwrap().is_some()
}

async fn column_exists(store: &Store, table: &str, column: &str) -> bool {
    let mut rows = store
        .conn
        .query(&format!("PRAGMA table_info({table})"), ())
        .await
        .unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        if row.get::<String>(1).unwrap() == column {
            return true;
        }
    }
    false
}

async fn view_column_exists(store: &Store, view: &str, column: &str) -> bool {
    column_exists(store, view, column).await
}

async fn schema_rows(store: &Store) -> Vec<(i64, String)> {
    let mut rows = store
        .conn
        .query(
            "SELECT version, name FROM schema_migrations ORDER BY version",
            (),
        )
        .await
        .unwrap();
    let mut values = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        values.push((row.get(0).unwrap(), row.get(1).unwrap()));
    }
    values
}

async fn pre_release_schema_versions(store: &Store) -> Vec<i64> {
    let mut rows = store
        .conn
        .query("SELECT version FROM schema_migrations ORDER BY version", ())
        .await
        .unwrap();
    let mut values = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        values.push(row.get(0).unwrap());
    }
    values
}

async fn single_text(store: &Store, sql: &str) -> String {
    let mut rows = store.conn.query(sql, ()).await.unwrap();
    rows.next()
        .await
        .unwrap()
        .unwrap()
        .get::<String>(0)
        .unwrap()
}

#[tokio::test]
async fn reopening_transport_repairs_orphan_notices_and_keeps_pending_delivery() {
    use nexus_store::repos::HookNotices;
    let dir = std::env::temp_dir().join(format!(
        "notice-recovery-{}-{}",
        std::process::id(),
        nexus_common::now()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("identity.db");
    let path = path.to_str().unwrap();
    {
        let daemon = nexus_store::DaemonStore::open(path).await.unwrap();
        daemon
            .transport()
            .conn
            .execute_batch(
                "INSERT INTO hook_notices (seq,hook,payload) VALUES (1,'test','1'),(2,'test','2');
             INSERT INTO hook_notices_due VALUES ('reader',1),('reader',3);",
            )
            .await
            .unwrap();
    }
    {
        let daemon = nexus_store::DaemonStore::open(path).await.unwrap();
        let store = daemon.transport();
        assert_eq!(
            single_text(store, "SELECT group_concat(seq) FROM hook_notices").await,
            "1"
        );
        let txn = store.begin_write_txn("notice").await.unwrap();
        HookNotices::add(&txn, "test", &serde_json::json!(3), &["reader".into()])
            .await
            .unwrap();
        txn.commit().await.unwrap();
        let due = HookNotices::new(store, "test")
            .due("reader", 10, 1024)
            .await
            .unwrap();
        assert_eq!(due.iter().map(|n| n.seq).collect::<Vec<_>>(), [1, 3]);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_notice_writers_keep_each_payload_with_its_listener() {
    use nexus_store::repos::HookNotices;
    let daemon = nexus_store::DaemonStore::open(":memory:").await.unwrap();
    let store = daemon.transport();
    let txn = std::sync::Arc::new(store.begin_write_txn("notices").await.unwrap());
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..128 {
        let txn = txn.clone();
        tasks.spawn(async move {
            HookNotices::add(&txn, "test", &serde_json::json!(i), &[i.to_string()])
                .await
                .unwrap();
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    std::sync::Arc::try_unwrap(txn)
        .ok()
        .unwrap()
        .commit()
        .await
        .unwrap();
    let notices = HookNotices::new(store, "test");
    for i in 0..128 {
        let due = notices.due(&i.to_string(), 2, 1024).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].payload, serde_json::json!(i));
    }
}
