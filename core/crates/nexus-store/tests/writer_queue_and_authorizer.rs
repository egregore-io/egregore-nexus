//! T-1866 Slice 2 tests: core-first writer queue, SQLite authorizer (`sqlite3_set_authorizer`),
//! progress-handler deadlines, per-plugin write budgets, derived read-only grants, and
//! cross-file concurrency isolation between `nexus.db` and `transport.db`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Instant;

use nexus_store::{
    is_core_protected_table, validate_table_prefix, validate_table_prefix_for_tier, DaemonStore,
    PluginBatchMode, PluginDbEngine, PluginDbError, PluginDbPolicy, PluginStorageTier,
    PluginWriteBudget, SqlParam, SqlStatement,
};
use serde_json::json;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-t1866-s2-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_policy(plugin_id: &str, prefix: &str) -> PluginDbPolicy {
    PluginDbPolicy {
        plugin_id: plugin_id.to_string(),
        prefix: prefix.to_string(),
        tier: PluginStorageTier::Standard,
        derived_read_tables: HashSet::new(),
        derived_read_view_prefixes: HashMap::new(),
        in_migration_hook: false,
        budget_override: None,
        read_deadline_ms: None,
    }
}

#[test]
fn validate_table_prefix_enforces_format_and_reserved_names() {
    assert!(validate_table_prefix("accounts_").is_ok());
    assert!(validate_table_prefix("identities_").is_ok());
    assert!(validate_table_prefix("proxy_").is_ok());
    assert!(validate_table_prefix("a1_").is_ok());
    // gateway_ is reserved for Privileged plugins ONLY (rejected for Standard!)
    assert!(validate_table_prefix("gateway_").is_err());
    assert!(validate_table_prefix_for_tier("gateway_", PluginStorageTier::Privileged).is_ok());

    for bad in [
        "",
        "a_",
        "accounts",
        "Accounts_",
        "1plug_",
        "plug-a_",
        "sqlite_foo_",
        "idx_",
        "trg_",
        "vw_",
        "tmp_",
        "temp_",
        "nexus_foo_",
        "core_foo_",
        "bus_foo_",
        "command_foo_",
        "session_foo_",
        "agent_foo_",
        "agents_",
        "sessions_",
        "messages_",
        "sources_",
        "identity_",
        "routing_",
        "delivery_",
        "remote_",
        "account_",
        "daemon_",
        "gateway_",
        "gateway_sub_",
        "this_prefix_is_way_too_long_26_",
    ] {
        assert!(
            validate_table_prefix(bad).is_err(),
            "prefix '{bad}' must be rejected for standard plugins"
        );
    }

    // Core protected table deny list covers core tables unconditionally
    for core_tbl in [
        "agents",
        "agent_runtimes",
        "delivery_obligations",
        "identity_sessions",
        "session_bindings",
        "account_bindings",
        "routing_threads",
        "remote_devices",
        "daemon_state",
        "command_intents",
        "schema_migrations",
    ] {
        assert!(
            is_core_protected_table(core_tbl),
            "{core_tbl} must be in core protected deny list"
        );
    }
}

#[tokio::test]
async fn own_prefix_crud_alter_atomic_rollback_and_smuggling_rejection() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    let token = engine
        .issue_credential(make_policy("alpha", "alpha_"))
        .unwrap();

    // Own-prefix DDL + index + CRUD
    engine
        .plugin_batch(
            &token,
            vec![
                SqlStatement::new(
                    "CREATE TABLE alpha_items (id TEXT PRIMARY KEY, name TEXT NOT NULL, payload BLOB)",
                    vec![],
                ),
                SqlStatement::new(
                    "CREATE INDEX idx_alpha_items_name ON alpha_items (name)",
                    vec![],
                ),
                SqlStatement::new(
                    "INSERT INTO alpha_items (id, name, payload) VALUES (?, ?, ?)",
                    vec![
                        SqlParam::Text("i1".into()),
                        SqlParam::Text("first".into()),
                        SqlParam::Blob {
                            base64: "aGVsbG8".into(), // "hello"
                        },
                    ],
                ),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // Query back text + blob
    let q = engine
        .plugin_query(
            &token,
            SqlStatement::new(
                "SELECT id, name, payload FROM alpha_items WHERE id = ?",
                vec![SqlParam::Text("i1".into())],
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q.columns, vec!["id", "name", "payload"]);
    assert_eq!(q.rows.len(), 1);
    assert_eq!(q.rows[0][0], json!("i1"));
    assert_eq!(q.rows[0][1], json!("first"));
    assert_eq!(q.rows[0][2], json!({ "$blobBase64": "aGVsbG8" }));

    // ALTER TABLE ADD COLUMN and RENAME TO own-prefix succeed
    engine
        .plugin_execute(
            &token,
            SqlStatement::new("ALTER TABLE alpha_items ADD COLUMN note TEXT", vec![]),
        )
        .await
        .unwrap();
    engine
        .plugin_execute(
            &token,
            SqlStatement::new("ALTER TABLE alpha_items RENAME TO alpha_items_v2", vec![]),
        )
        .await
        .unwrap();

    // ALTER TABLE RENAME TO outside own prefix is DENIED
    let rename_escape = engine
        .plugin_execute(
            &token,
            SqlStatement::new("ALTER TABLE alpha_items_v2 RENAME TO beta_stolen", vec![]),
        )
        .await;
    assert!(
        matches!(rename_escape, Err(PluginDbError::AuthorizerDenied { .. })),
        "RENAME TO outside own prefix must be denied, got: {rename_escape:?}"
    );

    // Atomic batch rollback: 2nd statement violates UNIQUE -> 1st insert rolled back
    let failed_batch = engine
        .plugin_batch(
            &token,
            vec![
                SqlStatement::new(
                    "INSERT INTO alpha_items_v2 (id, name) VALUES ('i2', 'should_rollback')",
                    vec![],
                ),
                SqlStatement::new(
                    "INSERT INTO alpha_items_v2 (id, name) VALUES ('i1', 'duplicate_pk')",
                    vec![],
                ),
            ],
            PluginBatchMode::Normal,
        )
        .await;
    assert!(failed_batch.is_err());
    let after = engine
        .plugin_query(
            &token,
            SqlStatement::new("SELECT id FROM alpha_items_v2 ORDER BY id", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(after.rows, vec![vec![json!("i1")]]);

    // Multi-statement smuggling in one SQL entry is rejected
    let smuggle = engine
        .plugin_execute(
            &token,
            SqlStatement::new(
                "INSERT INTO alpha_items_v2 (id, name) VALUES ('i3', 'ok'); DROP TABLE agents",
                vec![],
            ),
        )
        .await;
    assert!(matches!(smuggle, Err(PluginDbError::Invalid(_))));
}

#[tokio::test]
async fn authorizer_blocks_core_tables_dangerous_actions_and_logs_denials() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    let token = engine
        .issue_credential(make_policy("evil", "evil_"))
        .unwrap();

    // Core table reads denied
    for sql in [
        "SELECT * FROM agents",
        "SELECT * FROM agent_runtimes",
        "SELECT * FROM delivery_obligations",
        "SELECT * FROM daemon_state",
        "SELECT * FROM command_intents",
        "SELECT * FROM sqlite_master",
    ] {
        let res = engine
            .plugin_query(&token, SqlStatement::new(sql, vec![]), None)
            .await;
        assert!(
            matches!(res, Err(PluginDbError::AuthorizerDenied { .. })),
            "expected AuthorizerDenied for read `{sql}`, got {res:?}"
        );
    }

    // Core table writes and dangerous SQLite actions denied
    for sql in [
        "DELETE FROM agents",
        "DROP TABLE agents",
        "INSERT INTO daemon_state (key, value, updated_at) VALUES ('k', 'v', 1)",
        "ATTACH DATABASE '/tmp/pwn.db' AS pwn",
        "PRAGMA journal_mode = DELETE",
        "PRAGMA table_info(agents)",
        "BEGIN IMMEDIATE",
        "SAVEPOINT sp1",
        "CREATE TEMP TABLE evil_tmp (id INTEGER)",
        "CREATE TABLE other_table (id INTEGER)",
        "DELETE FROM sqlite_sequence",
    ] {
        let res = engine
            .plugin_execute(&token, SqlStatement::new(sql, vec![]))
            .await;
        assert!(
            matches!(res, Err(PluginDbError::AuthorizerDenied { .. })),
            "expected AuthorizerDenied for write `{sql}`, got {res:?}"
        );
    }

    // Read query trying to execute a write is denied
    let write_in_query = engine
        .plugin_query(
            &token,
            SqlStatement::new("CREATE TABLE evil_ sneaky (id INT)", vec![]),
            None,
        )
        .await;
    assert!(write_in_query.is_err());

    // Authorizer denials were captured in the structured denial log
    let denials = engine.recent_denials();
    assert!(
        denials.len() >= 10,
        "expected structured denials to be recorded, got {}",
        denials.len()
    );
    assert!(denials.iter().all(|d| d.plugin_id == "evil"));
}

#[tokio::test]
async fn cross_plugin_isolation_derived_read_grants_and_view_smuggling_defense() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();

    // Seed one core agent + runtime row so core_shared_sessions_v1 returns data
    let now = 1_700_000_000_000i64;
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO agents (agent_id, project, name, default_harness, tier, created_at)
             VALUES ('ag_1', 'proj1', 'kernel', 'agy', 'agent', ?1)",
            [now],
        )
        .await
        .unwrap();
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, presence, active, started_at)
             VALUES ('s_1', 'ag_1', 'agy', 'online', 1, ?1)",
            [now],
        )
        .await
        .unwrap();

    let engine = PluginDbEngine::open(&db_path).unwrap();

    let tok_a = engine
        .issue_credential(make_policy("plug_a", "plga_"))
        .unwrap();

    // Plugin A creates a private table, an exported table, an exported view over its own table,
    // and attempts to create a sneaky view over core `agents`.
    engine
        .plugin_batch(
            &tok_a,
            vec![
                SqlStatement::new("CREATE TABLE plga_secret (k TEXT PRIMARY KEY, v TEXT)", vec![]),
                SqlStatement::new("INSERT INTO plga_secret VALUES ('s1', 'topsecret')", vec![]),
                SqlStatement::new("CREATE TABLE plga_public (id TEXT PRIMARY KEY, label TEXT)", vec![]),
                SqlStatement::new("INSERT INTO plga_public VALUES ('p1', 'visible')", vec![]),
                SqlStatement::new(
                    "CREATE VIEW plga_public_v1 AS SELECT id, label FROM plga_public",
                    vec![],
                ),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // Sneaky view created by Plugin A over core `agents` MUST BE DENIED IMMEDIATELY AT CREATE VIEW!
    let create_sneaky = engine
        .plugin_execute(
            &tok_a,
            SqlStatement::new(
                "CREATE VIEW plga_sneaky_v AS SELECT agent_id FROM agents",
                vec![],
            ),
        )
        .await;
    assert!(
        matches!(create_sneaky, Err(PluginDbError::AuthorizerDenied { .. })),
        "CREATE VIEW referencing core `agents` must be rejected immediately and rolled back: {create_sneaky:?}"
    );
    // Confirm the sneaky view was NOT created in sqlite_master!
    let mut check_sneaky = daemon
        .identity()
        .conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type='view' AND name='plga_sneaky_v'",
            (),
        )
        .await
        .unwrap();
    assert!(check_sneaky.next().await.unwrap().is_none());

    // Even if a sneaky view pre-existed in sqlite_master (created outside plugin_db),
    // confused-deputy expansion via Plugin B MUST STILL BE DENIED because `agents` does not match `plga_`!
    daemon
        .identity()
        .conn
        .execute(
            "CREATE VIEW plga_sneaky_v AS SELECT agent_id FROM agents",
            (),
        )
        .await
        .unwrap();
    let a_query_sneaky = engine
        .plugin_query(
            &tok_a,
            SqlStatement::new("SELECT * FROM plga_sneaky_v", vec![]),
            None,
        )
        .await;
    assert!(
        matches!(a_query_sneaky, Err(PluginDbError::AuthorizerDenied { .. })),
        "plugin A must NOT read core agents via own view: {a_query_sneaky:?}"
    );

    // Plugin B gets derived read grants for:
    // - core_shared_sessions_v1
    // - plga_public (table)
    // - plga_public_v1 (view owned by plga_)
    // - even if plga_sneaky_v were exported with producer prefix plga_, expanding `agents` MUST STILL BE DENIED!
    let mut pol_b = make_policy("plug_b", "plgb_");
    pol_b
        .derived_read_tables
        .insert("core_shared_sessions_v1".into());
    pol_b.derived_read_tables.insert("plga_public".into());
    pol_b.derived_read_tables.insert("plga_public_v1".into());
    pol_b.derived_read_tables.insert("plga_sneaky_v".into());
    pol_b
        .derived_read_view_prefixes
        .insert("plga_public_v1".into(), "plga_".into());
    pol_b
        .derived_read_view_prefixes
        .insert("plga_sneaky_v".into(), "plga_".into());
    let tok_b = engine.issue_credential(pol_b).unwrap();

    // B can read core_shared_sessions_v1
    let core_view = engine
        .plugin_query(
            &tok_b,
            SqlStatement::new(
                "SELECT agent_id, name FROM core_shared_sessions_v1 WHERE agent_id = 'ag_1'",
                vec![],
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(core_view.rows, vec![vec![json!("ag_1"), json!("kernel")]]);

    // B STILL cannot directly read `agents`
    assert!(matches!(
        engine
            .plugin_query(&tok_b, SqlStatement::new("SELECT * FROM agents", vec![]), None)
            .await,
        Err(PluginDbError::AuthorizerDenied { .. })
    ));

    // B can read plga_public and plga_public_v1
    let pub_tbl = engine
        .plugin_query(
            &tok_b,
            SqlStatement::new("SELECT id, label FROM plga_public", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(pub_tbl.rows, vec![vec![json!("p1"), json!("visible")]]);

    let pub_view = engine
        .plugin_query(
            &tok_b,
            SqlStatement::new("SELECT id, label FROM plga_public_v1", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(pub_view.rows, vec![vec![json!("p1"), json!("visible")]]);

    // B CANNOT read plga_secret (not granted)
    assert!(matches!(
        engine
            .plugin_query(&tok_b, SqlStatement::new("SELECT * FROM plga_secret", vec![]), None)
            .await,
        Err(PluginDbError::AuthorizerDenied { .. })
    ));

    // B CANNOT read core `agents` through A's sneaky exported view!
    let confused_deputy = engine
        .plugin_query(
            &tok_b,
            SqlStatement::new("SELECT * FROM plga_sneaky_v", vec![]),
            None,
        )
        .await;
    assert!(
        matches!(confused_deputy, Err(PluginDbError::AuthorizerDenied { .. })),
        "confused-deputy view expansion onto core `agents` must be denied: {confused_deputy:?}"
    );

    // B CANNOT write to plga_public (0.3.0 enforces read-only cross-plugin grants)
    let cross_write = engine
        .plugin_execute(
            &tok_b,
            SqlStatement::new("INSERT INTO plga_public VALUES ('p2', 'hacked')", vec![]),
        )
        .await;
    assert!(matches!(
        cross_write,
        Err(PluginDbError::AuthorizerDenied { .. })
    ));

    // plugin_list_tables scopes visibility strictly to own prefix + derived read grants
    engine
        .plugin_execute(
            &tok_b,
            SqlStatement::new("CREATE TABLE plgb_local (id TEXT PRIMARY KEY)", vec![]),
        )
        .await
        .unwrap();
    let tables = engine.plugin_list_tables(&tok_b).await.unwrap();
    let names: HashSet<String> = tables.iter().map(|t| t.name.clone()).collect();
    assert!(names.contains("plgb_local"));
    assert!(names.contains("plga_public"));
    assert!(names.contains("plga_public_v1"));
    assert!(names.contains("core_shared_sessions_v1"));
    assert!(!names.contains("plga_secret"));
    assert!(!names.contains("agents"));
    assert!(!names.contains("delivery_obligations"));
}

#[tokio::test]
async fn credentials_revocation_and_migration_mode_enforcement() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // Forged token rejected
    assert!(matches!(
        engine
            .plugin_query("nx_plg_fake_123", SqlStatement::new("SELECT 1", vec![]), None)
            .await,
        Err(PluginDbError::Unauthorized(_))
    ));
    assert!(matches!(
        engine
            .plugin_query("bad_prefix", SqlStatement::new("SELECT 1", vec![]), None)
            .await,
        Err(PluginDbError::Unauthorized(_))
    ));

    let token = engine.issue_credential(make_policy("mig", "mig_")).unwrap();

    // Migration batch mode refused outside active hook
    let denied_mig = engine
        .plugin_batch(
            &token,
            vec![SqlStatement::new("CREATE TABLE mig_t (id INT)", vec![])],
            PluginBatchMode::Migration,
        )
        .await;
    assert!(matches!(denied_mig, Err(PluginDbError::Unauthorized(_))));

    // Enable migration hook -> elevated statement limit (e.g. 40 > normal 32) succeeds
    engine.set_migration_mode("mig", true).unwrap();
    let mut stmts = vec![SqlStatement::new("CREATE TABLE mig_t (id INT PRIMARY KEY)", vec![])];
    for i in 0..40 {
        stmts.push(SqlStatement::new(
            "INSERT INTO mig_t (id) VALUES (?)",
            vec![SqlParam::Integer(i)],
        ));
    }
    engine
        .plugin_batch(&token, stmts, PluginBatchMode::Migration)
        .await
        .unwrap();

    // Disable migration hook -> migration mode refused again
    engine.set_migration_mode("mig", false).unwrap();
    let denied_again = engine
        .plugin_batch(
            &token,
            vec![SqlStatement::new("INSERT INTO mig_t (id) VALUES (999)", vec![])],
            PluginBatchMode::Migration,
        )
        .await;
    assert!(matches!(denied_again, Err(PluginDbError::Unauthorized(_))));

    // Revoke credential -> immediate Unauthorized
    engine.revoke_credential("mig");
    assert!(matches!(
        engine
            .plugin_query(&token, SqlStatement::new("SELECT count(*) FROM mig_t", vec![]), None)
            .await,
        Err(PluginDbError::Unauthorized(_))
    ));
}

#[tokio::test]
async fn runaway_recursive_cte_interrupted_on_read_and_write_without_wedging() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    let mut pol = make_policy("runaway", "run_");
    pol.read_deadline_ms = Some(30);
    pol.budget_override = Some(PluginWriteBudget {
        max_txn_ms: 30,
        ..PluginWriteBudget::for_tier(PluginStorageTier::Standard)
    });
    let token = engine.issue_credential(pol).unwrap();

    engine
        .plugin_execute(
            &token,
            SqlStatement::new("CREATE TABLE run_nums (n INTEGER)", vec![]),
        )
        .await
        .unwrap();

    // Runaway read CTE interrupted cleanly
    let read_start = Instant::now();
    let read_res = engine
        .plugin_query(
            &token,
            SqlStatement::new(
                "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x < 100000000) SELECT sum(x) FROM c",
                vec![],
            ),
            None,
        )
        .await;
    assert!(
        matches!(read_res, Err(PluginDbError::Timeout(_))),
        "expected Timeout on runaway read CTE, got {read_res:?}"
    );
    assert!(read_start.elapsed().as_millis() < 2000);

    // Runaway write CTE interrupted & rolled back cleanly
    let write_start = Instant::now();
    let write_res = engine
        .plugin_execute(
            &token,
            SqlStatement::new(
                "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x < 100000000) INSERT INTO run_nums SELECT x FROM c",
                vec![],
            ),
        )
        .await;
    assert!(
        matches!(write_res, Err(PluginDbError::Timeout(_))),
        "expected Timeout on runaway write CTE, got {write_res:?}"
    );
    assert!(write_start.elapsed().as_millis() < 2000);

    // Writer thread is NOT wedged and table is still empty (rolled back)
    engine
        .plugin_execute(
            &token,
            SqlStatement::new("INSERT INTO run_nums (n) VALUES (42)", vec![]),
        )
        .await
        .unwrap();
    let q = engine
        .plugin_query(&token, SqlStatement::new("SELECT n FROM run_nums", vec![]), None)
        .await
        .unwrap();
    assert_eq!(q.rows, vec![vec![json!(42)]]);
}

#[tokio::test]
async fn per_plugin_budgets_and_cross_file_isolation_with_transport_db() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // Tight budget on noisy plugin
    let mut noisy = make_policy("noisy", "noisy_");
    noisy.budget_override = Some(PluginWriteBudget {
        max_queue_depth: 4,
        max_statements: 2,
        max_payload_bytes: 512,
        max_txn_ms: 25,
        max_writes_per_sec: 1,
        burst_writes: 3,
        max_bytes_per_min: 2048,
    });
    let tok_noisy = engine.issue_credential(noisy).unwrap();
    let tok_quiet = engine
        .issue_credential(make_policy("quiet", "quiet_"))
        .unwrap();

    // Statement count budget enforced
    let too_many = engine
        .plugin_batch(
            &tok_noisy,
            vec![
                SqlStatement::new("CREATE TABLE noisy_a (id INT)", vec![]),
                SqlStatement::new("INSERT INTO noisy_a VALUES (1)", vec![]),
                SqlStatement::new("INSERT INTO noisy_a VALUES (2)", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await;
    assert!(matches!(too_many, Err(PluginDbError::ResourceExhausted(_))));

    // Payload bytes budget enforced
    let too_big = engine
        .plugin_execute(
            &tok_noisy,
            SqlStatement::new(
                "INSERT INTO noisy_a VALUES (?)",
                vec![SqlParam::Text("x".repeat(1024))],
            ),
        )
        .await;
    assert!(matches!(too_big, Err(PluginDbError::ResourceExhausted(_))));

    // Rate limit bursts 3 writes then rate-limits the 4th
    engine
        .plugin_execute(
            &tok_noisy,
            SqlStatement::new("CREATE TABLE noisy_log (id INT)", vec![]),
        )
        .await
        .unwrap();
    engine
        .plugin_execute(&tok_noisy, SqlStatement::new("INSERT INTO noisy_log VALUES (1)", vec![]))
        .await
        .unwrap();
    engine
        .plugin_execute(&tok_noisy, SqlStatement::new("INSERT INTO noisy_log VALUES (2)", vec![]))
        .await
        .unwrap();
    let rate_hit = engine
        .plugin_execute(&tok_noisy, SqlStatement::new("INSERT INTO noisy_log VALUES (3)", vec![]))
        .await;
    assert!(matches!(rate_hit, Err(PluginDbError::RateLimited(_))));

    // Quiet plugin, core writes, AND transport.db writes all succeed immediately without stalling!
    engine
        .plugin_execute(
            &tok_quiet,
            SqlStatement::new("CREATE TABLE quiet_ok (id INT)", vec![]),
        )
        .await
        .unwrap();
    engine
        .core_write_batch(vec![SqlStatement::new(
            "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES ('slice2_core', 'ok', 1)",
            vec![],
        )])
        .await
        .unwrap();

    // Concurrent transport.db writes (independent WAL lock) succeed cleanly alongside plugin writes
    let daemon = std::sync::Arc::new(daemon);
    let daemon_t = daemon.clone();
    let t_handle = tokio::spawn(async move {
        for i in 0..50 {
            daemon_t
                .transport()
                .conn
                .execute(
                    "INSERT OR REPLACE INTO reply_contexts (recipient_key, recipient_session, scope, from_name, message_id, updated_at)
                     VALUES (?1, 's1', 'dm', 'alice', ?2, ?3)",
                    (format!("rk_{i}"), format!("m_{i}"), 1_700_000_000_000i64 + i),
                )
                .await
                .unwrap();
        }
    });
    for i in 0..25 {
        engine
            .plugin_execute(
                &tok_quiet,
                SqlStatement::new("INSERT INTO quiet_ok VALUES (?)", vec![SqlParam::Integer(i)]),
            )
            .await
            .unwrap();
    }
    t_handle.await.unwrap();
}

#[tokio::test]
async fn drop_plugin_prefix_and_clear_volatile_prefix_only_affect_target_prefix() {
    let dir = TempDir::new("crud");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    let tok_v = engine
        .issue_credential(make_policy("vol", "vol_"))
        .unwrap();
    let tok_k = engine
        .issue_credential(make_policy("keep", "keep_"))
        .unwrap();

    engine
        .plugin_batch(
            &tok_v,
            vec![
                SqlStatement::new("CREATE TABLE vol_cache (id INT PRIMARY KEY, v TEXT)", vec![]),
                SqlStatement::new("CREATE INDEX idx_vol_cache_v ON vol_cache (v)", vec![]),
                SqlStatement::new("CREATE VIEW vol_cache_v AS SELECT id, v FROM vol_cache", vec![]),
                SqlStatement::new("INSERT INTO vol_cache VALUES (1, 'a'), (2, 'b')", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    engine
        .plugin_batch(
            &tok_k,
            vec![
                SqlStatement::new("CREATE TABLE keep_data (id INT PRIMARY KEY)", vec![]),
                SqlStatement::new("INSERT INTO keep_data VALUES (99)", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // clear_volatile_prefix deletes rows from vol_cache while keeping schema and keep_data intact
    let cleared = engine.clear_volatile_prefix("vol_").await.unwrap();
    assert_eq!(cleared, 2);
    let q_v = engine
        .plugin_query(&tok_v, SqlStatement::new("SELECT count(*) FROM vol_cache", vec![]), None)
        .await
        .unwrap();
    assert_eq!(q_v.rows, vec![vec![json!(0)]]);
    let q_k = engine
        .plugin_query(&tok_k, SqlStatement::new("SELECT id FROM keep_data", vec![]), None)
        .await
        .unwrap();
    assert_eq!(q_k.rows, vec![vec![json!(99)]]);

    // drop_plugin_prefix drops vol_* view, index, table while keeping keep_data intact
    let dropped = engine.drop_plugin_prefix("vol_").await.unwrap();
    assert!(dropped.contains(&"vol_cache".to_string()));
    assert!(dropped.contains(&"vol_cache_v".to_string()));
    assert!(dropped.contains(&"idx_vol_cache_v".to_string()));
    let remaining_v = engine.plugin_list_tables(&tok_v).await.unwrap();
    assert!(remaining_v.is_empty());
    let remaining_k = engine.plugin_list_tables(&tok_k).await.unwrap();
    assert_eq!(remaining_k.len(), 1);
    assert_eq!(remaining_k[0].name, "keep_data");
}

#[tokio::test]
async fn trigger_escalation_denied_at_creation_and_under_volatile_clear() {
    let dir = TempDir::new("trigger-esc");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // Seed a core delivery_obligations row that MUST NEVER be touched by a plugin.
    daemon
        .identity()
        .conn
        .execute(
            "INSERT INTO delivery_obligations
             (message_id, recipient_agent_id, payload_json, dedupe_key, attempt, state, created_at, updated_at)
             VALUES ('m_protected', 'a_1', '{}', 'dk_1', 0, 'pending', 1000, 1000)",
            (),
        )
        .await
        .unwrap();

    let tok = engine.issue_credential(make_policy("trgp", "trgp_")).unwrap();
    engine
        .plugin_batch(
            &tok,
            vec![
                SqlStatement::new("CREATE TABLE trgp_x (id INT PRIMARY KEY)", vec![]),
                SqlStatement::new("INSERT INTO trgp_x VALUES (1)", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // 1. Plugin CREATE TRIGGER is unconditionally DENIED!
    let trig_res = engine
        .plugin_execute(
            &tok,
            SqlStatement::new(
                "CREATE TRIGGER trgp_t AFTER DELETE ON trgp_x BEGIN DELETE FROM delivery_obligations; END",
                vec![],
            ),
        )
        .await;
    assert!(
        matches!(trig_res, Err(PluginDbError::AuthorizerDenied { .. })),
        "CREATE TRIGGER must be denied for plugins: {trig_res:?}"
    );

    // 2. Defense-in-depth: even if a hostile trigger pre-existed on a volatile table before boot,
    //    `clear_volatile_prefix` runs DELETE under a strict prefix-scoped AuthorizerGuard and
    //    REFUSES to let it touch `delivery_obligations`!
    daemon
        .identity()
        .conn
        .execute(
            "CREATE TRIGGER trgp_preexisting AFTER DELETE ON trgp_x BEGIN DELETE FROM delivery_obligations; END",
            (),
        )
        .await
        .unwrap();

    let clear_res = engine.clear_volatile_prefix("trgp_").await;
    assert!(
        matches!(clear_res, Err(PluginDbError::AuthorizerDenied { .. })),
        "clear_volatile_prefix must deny hostile trigger attempting to wipe core tables: {clear_res:?}"
    );

    // Core delivery_obligations row MUST STILL BE INTACT!
    let mut rows = daemon
        .identity()
        .conn
        .query(
            "SELECT count(*) FROM delivery_obligations WHERE message_id = 'm_protected'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
}

#[tokio::test]
async fn prefix_overlap_rejected_and_global_write_budget_protects_core_writes() {
    let dir = TempDir::new("overlap-flood");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // Prefix overlap check: `ab_` vs `ab_c_` (both directions!) MUST be rejected.
    let _tok_ab = engine.issue_credential(make_policy("p_ab", "ab_")).unwrap();
    let overlap_longer = engine.issue_credential(make_policy("p_abc", "ab_c_"));
    assert!(
        matches!(overlap_longer, Err(PluginDbError::Invalid(_))),
        "overlapping prefix ab_c_ must be rejected when ab_ is registered"
    );

    let _tok_xy_z = engine
        .issue_credential(make_policy("p_xyz", "xy_z_"))
        .unwrap();
    let overlap_shorter = engine.issue_credential(make_policy("p_xy", "xy_"));
    assert!(
        matches!(overlap_shorter, Err(PluginDbError::Invalid(_))),
        "overlapping shorter prefix xy_ must be rejected when xy_z_ is registered"
    );

    // Global combined write-lock cap across plugins + core-write priority under flood
    engine.set_global_write_budget_ms_per_sec(15);
    let mut flooders = Vec::new();
    for idx in 0..3 {
        let mut pol = make_policy(&format!("flood_{idx}"), &format!("fl{idx}_"));
        pol.budget_override = Some(PluginWriteBudget {
            max_writes_per_sec: 1000,
            burst_writes: 1000,
            ..PluginWriteBudget::for_tier(PluginStorageTier::Standard)
        });
        let tok = engine.issue_credential(pol).unwrap();
        engine
            .plugin_execute(
                &tok,
                SqlStatement::new(format!("CREATE TABLE fl{idx}_t (id INT)"), vec![]),
            )
            .await
            .unwrap();
        flooders.push((idx, tok));
    }

    // Flood plugin writes until the global write-lock cap trips
    let mut saw_global_rate_limit = false;
    for round in 0..40 {
        for (idx, tok) in &flooders {
            let r = engine
                .plugin_execute(
                    tok,
                    SqlStatement::new(
                        format!("INSERT INTO fl{idx}_t VALUES (?)"),
                        vec![SqlParam::Integer(round)],
                    ),
                )
                .await;
            if matches!(r, Err(PluginDbError::RateLimited(ref m)) if m.contains("global")) {
                saw_global_rate_limit = true;
                break;
            }
        }
        if saw_global_rate_limit {
            break;
        }
    }
    assert!(
        saw_global_rate_limit,
        "global plugin write-lock cap must trip when plugins flood combined write time"
    );

    // Even when global plugin write budget is exhausted, core writes MUST STILL SUCCEED immediately!
    let core_start = Instant::now();
    for i in 0..10 {
        engine
            .core_write_batch(vec![SqlStatement::new(
                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?, 'ok', ?)",
                vec![SqlParam::Text(format!("core_flood_{i}")), SqlParam::Integer(i)],
            )])
            .await
            .unwrap();
    }
    assert!(
        core_start.elapsed().as_millis() < 1000,
        "core writes must not stall even when plugin write budget is saturated"
    );
}

#[tokio::test]
async fn drop_plugin_prefix_never_drops_core_indexes_or_triggers() {
    let dir = TempDir::new("purge-core-idx");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // Create a custom index on core `agents` whose name matches `idx_purgep_*` (simulating any
    // core index whose name collides with a plugin prefix) AND a real plugin table + index.
    daemon
        .identity()
        .conn
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_purgep_on_core_agents ON agents(name)",
            (),
        )
        .await
        .unwrap();

    let tok = engine
        .issue_credential(make_policy("purgep", "purgep_"))
        .unwrap();
    engine
        .plugin_batch(
            &tok,
            vec![
                SqlStatement::new("CREATE TABLE purgep_t (id INT PRIMARY KEY, v TEXT)", vec![]),
                SqlStatement::new("CREATE INDEX idx_purgep_t_v ON purgep_t(v)", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // Purge `purgep_` -> MUST drop `purgep_t` and `idx_purgep_t_v`, NEVER `idx_purgep_on_core_agents`
    // or any `idx_agents_*` core index!
    let dropped = engine.drop_plugin_prefix("purgep_").await.unwrap();
    assert!(dropped.contains(&"purgep_t".to_string()));
    assert!(dropped.contains(&"idx_purgep_t_v".to_string()));
    assert!(!dropped.contains(&"idx_purgep_on_core_agents".to_string()));

    // Verify both the colliding index on `agents` and core `idx_agents_name_unique` survived!
    for idx in ["idx_purgep_on_core_agents", "idx_agents_name_unique"] {
        let mut r = daemon
            .identity()
            .conn
            .query(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name=?1",
                libsql::params![idx],
            )
            .await
            .unwrap();
        assert!(
            r.next().await.unwrap().is_some(),
            "core index {idx} MUST NEVER be dropped by plugin purge"
        );
    }

    // Also verify drop_plugin_prefix("agents_") is rejected outright by prefix validation!
    assert!(engine.drop_plugin_prefix("agents_").await.is_err());
}

#[tokio::test]
async fn reindex_verifies_owning_table_and_blocks_core_indexes() {
    let dir = TempDir::new("reindex-core");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // `idx_` and `trg_` prefixes must be rejected at credential issuance too.
    assert!(engine.issue_credential(make_policy("bad_idx", "idx_")).is_err());
    assert!(engine.issue_credential(make_policy("bad_trg", "trg_")).is_err());

    // Create a core index on `agents` whose name matches `idx_reidxp_*` to test tbl_name defense
    // even when index name matches the plugin's own naming pattern!
    daemon
        .identity()
        .conn
        .execute(
            "CREATE INDEX IF NOT EXISTS idx_reidxp_on_agents ON agents(name)",
            (),
        )
        .await
        .unwrap();

    let tok = engine
        .issue_credential(make_policy("reidxp", "reidxp_"))
        .unwrap();
    engine
        .plugin_batch(
            &tok,
            vec![
                SqlStatement::new("CREATE TABLE reidxp_t (id INT PRIMARY KEY, v TEXT)", vec![]),
                SqlStatement::new("CREATE INDEX idx_reidxp_t_v ON reidxp_t(v)", vec![]),
            ],
            PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // REINDEX on plugin's OWN index succeeds!
    engine
        .plugin_execute(&tok, SqlStatement::new("REINDEX idx_reidxp_t_v", vec![]))
        .await
        .unwrap();

    // REINDEX on core indexes (including one whose name matches `idx_reidxp_*`!) MUST BE DENIED!
    for sql in [
        "REINDEX idx_agents_name_unique",
        "REINDEX idx_identity_sessions_agent",
        "REINDEX idx_reidxp_on_agents",
        "REINDEX agents",
    ] {
        let res = engine
            .plugin_execute(&tok, SqlStatement::new(sql, vec![]))
            .await;
        assert!(
            matches!(res, Err(PluginDbError::AuthorizerDenied { .. })),
            "expected AuthorizerDenied for `{sql}`, got {res:?}"
        );
    }
}

#[tokio::test]
async fn privileged_plugin_concurrent_read_burst_queues_without_spurious_rate_limit() {
    let dir = TempDir::new("priv-read-burst");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();

    let mut priv_policy = make_policy("gateway", "gateway_");
    priv_policy.tier = PluginStorageTier::Privileged;
    let tok = engine.issue_credential(priv_policy).unwrap();

    engine
        .plugin_execute(
            &tok,
            SqlStatement::new(
                "CREATE TABLE gateway_burst_items (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
                vec![],
            ),
        )
        .await
        .unwrap();
    engine
        .plugin_execute(
            &tok,
            SqlStatement::new(
                "INSERT INTO gateway_burst_items (id, body) VALUES (1, 'archived71dm canary')",
                vec![],
            ),
        )
        .await
        .unwrap();

    // 20 simultaneous Privileged reads exceed both the old per-plugin cap (4) and the new
    // Privileged concurrency ceiling (16); bounded queueing must let all 20 succeed cleanly
    // instead of failing fast with PluginDbError::RateLimited.
    let mut joins = Vec::new();
    for _ in 0..20 {
        let engine = engine.clone();
        let tok = tok.clone();
        joins.push(tokio::spawn(async move {
            engine
                .plugin_query(
                    &tok,
                    SqlStatement::new(
                        "SELECT id, body FROM gateway_burst_items WHERE lower(body) LIKE ?",
                        vec![SqlParam::Text("%archived71dm%".into())],
                    ),
                    None,
                )
                .await
        }));
    }

    for (idx, handle) in joins.into_iter().enumerate() {
        let res = handle
            .await
            .expect("join read task")
            .unwrap_or_else(|err| panic!("concurrent privileged read #{idx} failed: {err:?}"));
        assert_eq!(res.rows.len(), 1);
        assert_eq!(res.rows[0][0], json!(1));
    }
}

#[tokio::test]
async fn migration_mode_exempt_from_normal_rate_and_global_budgets_and_table_digest_verifies_content() {
    let dir = TempDir::new("migration-budget-and-digest");
    let db_path = dir.path().join("nexus.db");
    let _daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let engine = PluginDbEngine::open(&db_path).unwrap();
    // Tighten global write budget aggressively to prove migration mode is exempt while normal
    // mode remains strictly bounded.
    engine.set_global_write_budget_ms_per_sec(5);

    let mut pol = make_policy("gw_mig", "gateway_");
    pol.tier = PluginStorageTier::Privileged;
    pol.in_migration_hook = true;
    let tok = engine.issue_credential(pol).unwrap();

    engine
        .plugin_batch(
            &tok,
            vec![SqlStatement::new(
                "CREATE TABLE gateway_mig_rows (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
                vec![],
            )],
            PluginBatchMode::Migration,
        )
        .await
        .unwrap();

    // Run 80 consecutive migration batches (> old 50/sec burst cap and > 5ms/sec global budget).
    for batch_idx in 0..80i64 {
        let mut stmts = Vec::with_capacity(20);
        for i in 0..20i64 {
            let id = batch_idx * 20 + i + 1;
            stmts.push(SqlStatement::new(
                "INSERT INTO gateway_mig_rows (id, body) VALUES (?, ?)",
                vec![SqlParam::Integer(id), SqlParam::Text(format!("row-{id}"))],
            ));
        }
        engine
            .plugin_batch(&tok, stmts, PluginBatchMode::Migration)
            .await
            .unwrap_or_else(|err| panic!("migration batch #{batch_idx} must not be rate limited: {err:?}"));
    }

    // Verify deterministic table digest across row order and cross-prefix isolation.
    let digest_a = engine
        .plugin_table_digest(
            &tok,
            "gateway_mig_rows",
            vec!["id".into(), "body".into()],
        )
        .await
        .unwrap();
    assert_eq!(digest_a.row_count, 1600);
    assert_eq!(digest_a.digest.len(), 64);

    // Cross-prefix digest must be denied.
    let denied = engine
        .plugin_table_digest(&tok, "agents", vec!["agent_id".into()])
        .await;
    assert!(matches!(denied, Err(PluginDbError::AuthorizerDenied { .. })));

    // Create a second table with the exact same rows inserted in reverse order -> identical digest.
    engine
        .plugin_batch(
            &tok,
            vec![SqlStatement::new(
                "CREATE TABLE gateway_mig_rows_rev (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
                vec![],
            )],
            PluginBatchMode::Migration,
        )
        .await
        .unwrap();
    for batch_idx in (0..80i64).rev() {
        let mut stmts = Vec::with_capacity(20);
        for i in (0..20i64).rev() {
            let id = batch_idx * 20 + i + 1;
            stmts.push(SqlStatement::new(
                "INSERT INTO gateway_mig_rows_rev (id, body) VALUES (?, ?)",
                vec![SqlParam::Integer(id), SqlParam::Text(format!("row-{id}"))],
            ));
        }
        engine
            .plugin_batch(&tok, stmts, PluginBatchMode::Migration)
            .await
            .unwrap();
    }
    let digest_b = engine
        .plugin_table_digest(
            &tok,
            "gateway_mig_rows_rev",
            vec!["id".into(), "body".into()],
        )
        .await
        .unwrap();
    assert_eq!(digest_a, digest_b);

    // Mutating a single byte changes the digest immediately.
    engine
        .plugin_batch(
            &tok,
            vec![SqlStatement::new(
                "UPDATE gateway_mig_rows_rev SET body = 'row-1-tampered' WHERE id = 1",
                vec![],
            )],
            PluginBatchMode::Migration,
        )
        .await
        .unwrap();
    let digest_tampered = engine
        .plugin_table_digest(
            &tok,
            "gateway_mig_rows_rev",
            vec!["id".into(), "body".into()],
        )
        .await
        .unwrap();
    assert_eq!(digest_tampered.row_count, 1600);
    assert_ne!(digest_a.digest, digest_tampered.digest);

    // Once `in_migration_hook` is cleared, `Migration` mode is strictly refused again.
    engine.set_migration_mode("gw_mig", false).unwrap();
    let refused = engine
        .plugin_batch(
            &tok,
            vec![SqlStatement::new(
                "INSERT INTO gateway_mig_rows (id, body) VALUES (9999, 'nope')",
                vec![],
            )],
            PluginBatchMode::Migration,
        )
        .await;
    assert!(matches!(refused, Err(PluginDbError::Unauthorized(_))));
}

#[test]
fn privileged_write_budget_allows_post_boot_wal_headroom_while_keeping_standard_tight() {
    let privileged = PluginWriteBudget::for_tier(PluginStorageTier::Privileged);
    let standard = PluginWriteBudget::for_tier(PluginStorageTier::Standard);
    let migration = PluginWriteBudget::migration();

    assert_eq!(privileged.max_txn_ms, 150);
    assert_eq!(standard.max_txn_ms, 25);
    assert_eq!(migration.max_txn_ms, 2_000);
    assert!(standard.max_txn_ms < privileged.max_txn_ms);
    assert!(privileged.max_txn_ms < migration.max_txn_ms);
}

#[tokio::test]
async fn concurrent_daemon_store_write_batches_and_plugin_writes_have_zero_busy_or_spurious_timeout_errors() {
    let dir = TempDir::new("rc72_lock_contention");
    let db_path = dir.path().join("nexus.db");
    let daemon = std::sync::Arc::new(
        nexus_store::Store::open(db_path.to_str().unwrap())
            .await
            .expect("open persistent daemon store"),
    );
    daemon
        .conn
        .execute(
            "CREATE TABLE IF NOT EXISTS core_lock_probe (id INTEGER PRIMARY KEY, seq INTEGER NOT NULL, body TEXT NOT NULL)",
            (),
        )
        .await
        .expect("create core probe table");

    let engine = PluginDbEngine::open_with_core_writers(
        &db_path,
        Some(daemon.core_writers_active_counter()),
    )
    .expect("open plugin db engine");

    // Deliberately use a tight 30ms override on a Privileged policy to prove that waiting behind
    // a 60ms Core write lock NEVER steals from the plugin's in-transaction execution budget!
    let mut pol = make_policy("gateway", "gateway_");
    pol.tier = PluginStorageTier::Privileged;
    pol.budget_override = Some(PluginWriteBudget {
        max_txn_ms: 30,
        ..PluginWriteBudget::for_tier(PluginStorageTier::Privileged)
    });
    let tok = engine.issue_credential(pol).expect("issue gateway token");

    engine
        .plugin_execute(
            &tok,
            SqlStatement::new(
                "CREATE TABLE gateway_lock_probe (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
                vec![],
            ),
        )
        .await
        .expect("create gateway probe table");

    // Phase 1: Hold a Core WriteTxn for 60ms (> 30ms plugin budget) while firing a plugin write
    // concurrently. Before this fix, `started` was captured BEFORE `BEGIN IMMEDIATE`, so the
    // plugin write immediately timed out after acquiring the lock at t=60ms.
    let txn = daemon
        .begin_write_txn("core_long_hold_probe")
        .await
        .expect("begin core txn");
    txn.execute(
        "INSERT INTO core_lock_probe (id, seq, body) VALUES (1, 1, 'held')",
        (),
    )
    .await
    .expect("core insert");

    let plugin_during_hold = {
        let engine = engine.clone();
        let tok = tok.clone();
        tokio::spawn(async move {
            engine
                .plugin_execute(
                    &tok,
                    SqlStatement::new(
                        "INSERT INTO gateway_lock_probe (id, body) VALUES (1, 'after-core-hold')",
                        vec![],
                    ),
                )
                .await
        })
    };

    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    txn.commit().await.expect("commit core hold txn");

    plugin_during_hold
        .await
        .expect("join plugin hold task")
        .expect("plugin write after 60ms Core lock wait must NOT falsely exceed 30ms txn budget");

    // Phase 2: Hammer concurrent `Store::execute_write_batch` (read+write batches mimicking
    // `delivery_obligation_upsert`) + `Store::execute_parameterized_write` against 100
    // concurrent Gateway `plugin_execute` writes on the same `nexus.db`.
    // Previously `execute_write_batch` used DEFERRED `BEGIN TRANSACTION` and failed instantly
    // with `SQLITE_BUSY: database is locked` whenever `PluginDbEngine` committed mid-batch.
    let core_task = {
        let daemon = daemon.clone();
        tokio::spawn(async move {
            for i in 2..=61i64 {
                let sql = format!(
                    "SELECT COUNT(*) FROM core_lock_probe; \
                     INSERT INTO core_lock_probe (id, seq, body) VALUES ({i}, {i}, 'batch-{i}') \
                     ON CONFLICT(id) DO UPDATE SET seq = excluded.seq, body = excluded.body;"
                );
                daemon
                    .execute_write_batch("delivery_obligation_upsert_probe", &sql)
                    .await
                    .unwrap_or_else(|err| {
                        panic!("core execute_write_batch #{i} failed under plugin contention: {err:?}")
                    });
            }
            for i in 62..=101i64 {
                daemon
                    .execute_parameterized_write(
                        "core_param_write_probe",
                        "INSERT INTO core_lock_probe (id, seq, body) VALUES (?1, ?2, ?3)",
                        (i, i, format!("param-{i}")),
                    )
                    .await
                    .unwrap_or_else(|err| {
                        panic!("core execute_parameterized_write #{i} failed under contention: {err:?}")
                    });
            }
        })
    };

    let plugin_task = {
        let engine = engine.clone();
        let tok = tok.clone();
        tokio::spawn(async move {
            for i in 2..=101i64 {
                engine
                    .plugin_execute(
                        &tok,
                        SqlStatement::new(
                            "INSERT INTO gateway_lock_probe (id, body) VALUES (?1, ?2)",
                            vec![SqlParam::Integer(i), SqlParam::Text(format!("gw-{i}"))],
                        ),
                    )
                    .await
                    .unwrap_or_else(|err| {
                        panic!("plugin_execute #{i} failed under Core contention: {err:?}")
                    });
            }
        })
    };

    core_task.await.expect("join core stress task");
    plugin_task.await.expect("join plugin stress task");

    let mut rows = daemon
        .conn
        .query("SELECT COUNT(*) FROM core_lock_probe", ())
        .await
        .expect("count core rows");
    let core_count = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
    assert_eq!(core_count, 101);

    let gw_res = engine
        .plugin_query(
            &tok,
            SqlStatement::new("SELECT COUNT(*) FROM gateway_lock_probe", vec![]),
            None,
        )
        .await
        .expect("count gateway rows");
    assert_eq!(gw_res.rows[0][0], json!(101));
}
