//! T-1868 Slice 2a-core: Privileged Gateway v2 plugin manifest validation, `stream.db` owner/tier
//! pinning, and live SQLite authorizer enforcement over `gateway_*` durable tables and all 9
//! `core_shared_*_v1` read views in `nexus.db`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    validate_manifest, PluginManifest, PluginOwnedFileSpec, PluginRequires, PluginStorageAccess,
    PluginStorageConsume, PluginStorageSpec, PluginTableRetentionMode, PluginTableRetentionSpec,
    PluginTier,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcRequest, ThreadId, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::daemon_store::{DaemonStore, CORE_SHARED_READ_VIEWS};
use nexus_store::repos::routing_threads::RoutingThreads;
use nexus_store::repos::thread_history::flush;
use nexus_store::repos::Topics;
use nexus_store::{PluginDbEngine, PluginDbPolicy, PluginStorageTier};
use serde_json::{json, Value};

fn ipc_query(method: &str, params: Value) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "test-gw-ipc-tok".into(),
        request_id: format!("req-{method}"),
        caller: None,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn gateway_manifest() -> PluginManifest {
    let keep = || PluginTableRetentionSpec {
        retention: PluginTableRetentionMode::Keep,
        timestamp_column: None,
    };
    let d14 = |col: &str| PluginTableRetentionSpec {
        retention: PluginTableRetentionMode::Days14,
        timestamp_column: Some(col.into()),
    };

    let mut tables = BTreeMap::new();
    for name in [
        "gateway_schema_migrations",
        "gateway_credentials",
        "gateway_human_user",
        "gateway_human_session",
        "gateway_rest_bearer_token",
        "gateway_principals",
        "gateway_principal_aliases",
        "gateway_peer_links",
        "gateway_peer_retired_labels",
        "gateway_peer_remote_agents",
        "gateway_peer_shared_threads",
        "gateway_peer_grants",
        "gateway_peer_invites",
        "gateway_peer_relay_members",
        "gateway_peer_relay_state",
        "gateway_peer_relay_nodes",
        "gateway_remote_tunnel_nodes",
        "gateway_im_accounts",
        "gateway_im_rooms",
        "gateway_im_identity_links",
        "gateway_im_policy",
        "gateway_transport_lane_bindings",
        "gateway_transport_secrets",
        "gateway_owner_devices",
        "gateway_device_enrollments",
        "gateway_device_grants",
        "gateway_device_sessions",
        "gateway_remote_access_policy",
        "gateway_id_sequences",
        "gateway_subject_bindings",
        "gateway_mcp_acl",
        "gateway_processing_jobs",
        "gateway_processing_handoffs",
        "gateway_projection_cursors",
        "gateway_after_commit_obligations",
        "gateway_durable_queue_meta",
    ] {
        tables.insert(name.to_string(), keep());
    }
    for (name, ts_col) in [
        ("gateway_ingress", "created_at"),
        ("gateway_access_audit", "occurred_at"),
        ("gateway_device_challenges", "created_at"),
        ("gateway_hook_verdicts", "created_ms"),
        ("gateway_hook_pipeline_evaluations", "started_at"),
        ("gateway_hook_handler_executions", "started_at"),
        ("gateway_hook_receipt_completion", "claimed_at"),
        ("gateway_hook_receipt_merge_inflight", "acquired_at"),
        ("gateway_hotcache_cursors", "updated_ms"),
        ("gateway_hotcache_gaps", "to_ms"),
        ("gateway_mcp_acl_audit", "at"),
        ("gateway_mcp_access_denials", "at"),
        ("gateway_notifications", "created_at"),
        ("gateway_notification_reads", "read_at"),
        ("gateway_peer_thread_deliveries", "created_at"),
        ("gateway_peer_dm_deliveries", "created_at"),
        ("gateway_peer_dm_outbox", "created_at"),
        ("gateway_peer_delivery_failures", "created_at"),
        ("gateway_peer_messages", "created_at"),
        ("gateway_durable_events", "occurred_at"),
        ("gateway_transport_ingress", "received_at"),
        ("gateway_transport_outbox", "created_at"),
    ] {
        tables.insert(name.to_string(), d14(ts_col));
    }
    assert_eq!(tables.len(), 58, "58 Gateway durable tables per T-1868 Path A");

    let consumes = CORE_SHARED_READ_VIEWS
        .iter()
        .map(|view| PluginStorageConsume {
            plugin: "core".into(),
            name: (*view).to_string(),
            access: PluginStorageAccess::Read,
            min_schema_version: Some(1),
            optional: false,
        })
        .collect();

    let mut files = BTreeMap::new();
    files.insert("scripts/nexus-gateway.mjs".into(), "a".repeat(64));

    PluginManifest {
        schema_version: 2,
        id: "gateway".into(),
        package: "@egregore/nexus-gateway".into(),
        display_name: Some("Nexus Gateway".into()),
        summary: Some("Remote access, pairing, relay, and IM bridge".into()),
        version: "0.3.0".into(),
        cli_subcommand: None,
        commands: vec![],
        binary: "scripts/nexus-gateway.mjs".into(),
        state_dir: Some("gateway-plugin".into()),
        tier: PluginTier::Privileged,
        requires: PluginRequires {
            min_nexus_version: Some("0.2.5".into()),
            ..Default::default()
        },
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "gateway_".into(),
            volatile: false,
            tables,
            owned_files: vec![PluginOwnedFileSpec {
                file: "stream.db".into(),
                format: "sqlite_wal".into(),
                mode: "single_writer".into(),
                purpose: "Remote-viewer live snapshots and cursors only".into(),
                retention: Some("24h".into()),
            }],
            exports: vec![],
            consumes,
        }),
        provides: vec![],
        lifecycle_states: vec![],
        lifecycle: Default::default(),
        capabilities: vec![],
        provider_protocol: None,
        files,
    }
}

#[test]
fn gateway_current_manifest_validates_and_pins_stream_db_owner_and_tier() {
    let valid = gateway_manifest();
    validate_manifest(&valid).expect("privileged gateway manifest with stream.db must validate");

    // 0. The actual on-disk gateway/nexus-plugin.json.template MUST parse and pass validate_manifest().
    let template_raw = include_str!("../../../../gateway/nexus-plugin.json.template")
        .replace("__REPLACE_WITH_64_HEX_SHA256__", &"a".repeat(64));
    let real_manifest: PluginManifest = serde_json::from_str(&template_raw)
        .expect("gateway/nexus-plugin.json.template must deserialize into PluginManifest");
    validate_manifest(&real_manifest)
        .expect("gateway/nexus-plugin.json.template must pass validate_manifest()");
    assert_eq!(real_manifest.id, "gateway");
    assert_eq!(real_manifest.tier, PluginTier::Privileged);
    assert_eq!(real_manifest.state_dir.as_deref(), Some("gateway-plugin"));
    let real_storage = real_manifest.storage.as_ref().expect("gateway storage");
    assert_eq!(real_storage.tables.len(), 58);
    assert_eq!(real_storage.owned_files.len(), 1);
    assert_eq!(real_storage.owned_files[0].file, "stream.db");
    assert_eq!(real_storage.consumes.len(), 18);
    for core_view in CORE_SHARED_READ_VIEWS {
        assert!(
            real_storage
                .consumes
                .iter()
                .any(|c| c.plugin == "core" && c.name == *core_view),
            "template missing core shared view {core_view}"
        );
    }

    // 0b. Reserved stateDir 'gateway' MUST still be rejected to protect $NEXUS_HOME/gateway.
    let mut reserved_dir = valid.clone();
    reserved_dir.state_dir = Some("gateway".into());
    assert!(validate_manifest(&reserved_dir).is_err());

    // 1. Standard-tier plugin named 'gateway' MUST NOT own stream.db or gateway_ prefix.
    let mut non_priv = valid.clone();
    non_priv.tier = PluginTier::Standard;
    assert!(validate_manifest(&non_priv).is_err());

    // 2. Another privileged plugin MUST NOT claim stream.db.
    let mut other_priv = valid.clone();
    other_priv.id = "impostor".into();
    other_priv.storage.as_mut().unwrap().prefix = "impostor_".into();
    other_priv.storage.as_mut().unwrap().tables.clear();
    assert!(validate_manifest(&other_priv).is_err());

    // 3. Disallowed ownedFile name (e.g. legacy gateway.db) MUST fail closed.
    let mut bad_file = valid.clone();
    bad_file.storage.as_mut().unwrap().owned_files[0].file = "gateway.db".into();
    assert!(validate_manifest(&bad_file).is_err());

    // 4. Non-canonical ownedFile format/mode MUST fail closed.
    let mut bad_format = valid.clone();
    bad_format.storage.as_mut().unwrap().owned_files[0].format = "sqlite-wal".into();
    assert!(validate_manifest(&bad_format).is_err());
}

#[tokio::test]
async fn gateway_plugin_db_authorizer_allows_gateway_tables_and_core_views_only() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());

    // Seed core data visible through core_shared_*_v1 views + a foreign plugin table.
    let tid = ThreadId("th_gw_view".into());
    RoutingThreads::new(&store)
        .upsert_thread(&tid, "shared-room", "default", Some("ag_gw"), Some(100))
        .await
        .unwrap();
    RoutingThreads::new(&store)
        .add_member(&tid, "alpha", Some("ag_gw"))
        .await
        .unwrap();
    Topics::new(&store)
        .ensure("gw-topic", "default")
        .await
        .unwrap();
    store
        .conn
        .execute_batch(
            "INSERT INTO messages(message_id,kind,thread_id,from_name,from_agent_id,body,created_at,project)
             VALUES('m_gw_1','thread','th_gw_view','alpha','ag_gw','visible via view',200,'default');
             DELETE FROM messages;",
        )
        .await
        .unwrap();
    flush(&store).await;
    daemon
        .identity()
        .conn
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS accounts_items(id TEXT PRIMARY KEY, secret TEXT);
             INSERT INTO accounts_items VALUES('a1','TOP_SECRET_CRED');",
        )
        .await
        .unwrap();

    let engine = PluginDbEngine::open(&db_path).unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg).with_plugin_db(engine.clone());

    let core_views: HashSet<String> = CORE_SHARED_READ_VIEWS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let gw_token = engine
        .issue_credential(PluginDbPolicy {
            plugin_id: "gateway".into(),
            prefix: "gateway_".into(),
            tier: PluginStorageTier::Privileged,
            derived_read_tables: core_views,
            derived_read_view_prefixes: HashMap::new(),
            in_migration_hook: true,
            budget_override: None,
            read_deadline_ms: None,
        })
        .unwrap();

    // 1. Gateway creates and writes its own gateway_* durable tables in nexus.db, including
    // real-contract BLOB roundtrip via {$blobBase64} (URL_SAFE_NO_PAD) across batch, execute, query.
    let batch = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.db.batch",
            json!({
                "pluginToken": gw_token,
                "mode": "migration",
                "statements": [
                    { "sql": "CREATE TABLE IF NOT EXISTS gateway_credentials (cred_id TEXT PRIMARY KEY, principal_id TEXT NOT NULL, kind TEXT NOT NULL, raw_key BLOB, created_at BIGINT NOT NULL)" },
                    { "sql": "INSERT INTO gateway_credentials (cred_id, principal_id, kind, raw_key, created_at) VALUES (?, ?, ?, ?, ?)", "params": ["c_1", "p_1", "device", { "$blobBase64": "APv__oAB" }, 1000] }
                ]
            }),
        ),
    )
    .await;
    assert!(batch.error.is_none(), "gateway_* batch must succeed: {batch:?}");

    // execute with {$blobBase64} (including empty blob and URL-safe -/_ bytes)
    let exec_blob = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": gw_token,
                "sql": "INSERT INTO gateway_credentials (cred_id, principal_id, kind, raw_key, created_at) VALUES (?, ?, ?, ?, ?)",
                "params": ["c_2", "p_2", "device", { "$blobBase64": "-_8A" }, 1001]
            }),
        ),
    )
    .await;
    assert!(exec_blob.error.is_none(), "gateway_* execute blob must succeed: {exec_blob:?}");

    // query with {$blobBase64} bind param returns {$blobBase64: URL_SAFE_NO_PAD}
    let query_blob = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": gw_token,
                "sql": "SELECT cred_id, raw_key FROM gateway_credentials WHERE raw_key = ? OR raw_key = ? ORDER BY cred_id",
                "params": [{ "$blobBase64": "APv__oAB" }, { "$blobBase64": "-_8A" }]
            }),
        ),
    )
    .await;
    assert!(query_blob.error.is_none(), "gateway_* query blob must succeed: {query_blob:?}");
    let blob_rows = query_blob.result.unwrap()["rows"].as_array().unwrap().clone();
    assert_eq!(blob_rows.len(), 2);
    assert_eq!(blob_rows[0][0], json!("c_1"));
    assert_eq!(blob_rows[0][1], json!({ "$blobBase64": "APv__oAB" }));
    assert_eq!(blob_rows[1][0], json!("c_2"));
    assert_eq!(blob_rows[1][1], json!({ "$blobBase64": "-_8A" }));

    // Legacy/non-contract __nexusBytesBase64 object param MUST be rejected fail-closed.
    let bad_blob = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": gw_token,
                "sql": "INSERT INTO gateway_credentials (cred_id, principal_id, kind, raw_key, created_at) VALUES (?, ?, ?, ?, ?)",
                "params": ["c_bad", "p_bad", "device", { "__nexusBytesBase64": "AQID" }, 1002]
            }),
        ),
    )
    .await;
    assert!(bad_blob.error.is_some(), "__nexusBytesBase64 must be rejected by plugin_db");

    // 2. Gateway reads ALL 9 declared core_shared_*_v1 views cleanly.
    for view in CORE_SHARED_READ_VIEWS {
        let q = daemon_ipc::handle_request(
            &state,
            "test-gw-ipc-tok",
            ipc_query(
                "plugin.db.query",
                json!({
                    "pluginToken": gw_token,
                    "sql": format!("SELECT * FROM {view} LIMIT 5"),
                    "params": []
                }),
            ),
        )
        .await;
        assert!(
            q.error.is_none(),
            "gateway must be allowed to read {view}, got: {:?}",
            q.error
        );
    }

    // 3. Gateway MUST be refused raw core tables and foreign plugin tables (fail-closed authorizer).
    for forbidden_sql in [
        "SELECT * FROM core_thread_messages LIMIT 1",
        "SELECT * FROM core_delivery_receipts LIMIT 1",
        "SELECT * FROM delivery_obligations LIMIT 1",
        "SELECT * FROM routing_threads LIMIT 1",
        "SELECT * FROM agent_runtimes LIMIT 1",
        "SELECT * FROM accounts_items LIMIT 1",
    ] {
        let denied = daemon_ipc::handle_request(
            &state,
            "test-gw-ipc-tok",
            ipc_query(
                "plugin.db.query",
                json!({
                    "pluginToken": gw_token,
                    "sql": forbidden_sql,
                    "params": []
                }),
            ),
        )
        .await;
        assert!(
            denied.error.is_some(),
            "authorizer must refuse raw table access: {forbidden_sql}"
        );
    }

    // 4. Gateway MUST be refused writes to core views or foreign tables.
    for forbidden_write in [
        "DELETE FROM core_thread_messages",
        "DELETE FROM accounts_items",
    ] {
        let denied = daemon_ipc::handle_request(
            &state,
            "test-gw-ipc-tok",
            ipc_query(
                "plugin.db.execute",
                json!({
                    "pluginToken": gw_token,
                    "sql": forbidden_write,
                    "params": []
                }),
            ),
        )
        .await;
        assert!(
            denied.error.is_some(),
            "authorizer must refuse foreign write: {forbidden_write}"
        );
    }
}
