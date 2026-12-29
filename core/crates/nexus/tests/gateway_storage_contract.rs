//! T-1868 Slice 2a-core: Privileged Gateway v2 plugin manifest validation, `stream.db` owner/tier
//! pinning, and live SQLite authorizer enforcement over `gateway_*` durable tables and all 9
//! `core_shared_*_v1` read views in `nexus.db`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    ensure_bundled_plugins_registered, load_registry, registry_path, validate_manifest,
    PluginManifest, PluginOwnedFileSpec, PluginRequires, PluginState, PluginStorageAccess,
    PluginStorageConsume, PluginStorageSpec, PluginTableRetentionMode, PluginTableRetentionSpec,
    PluginTier,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::plugin_manager::PluginManager;
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, ThreadId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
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
        "gateway_processing_jobs",
        "gateway_processing_handoffs",
        "gateway_projection_cursors",
        "gateway_after_commit_obligations",
        "gateway_hook_pipeline_evaluations",
        "gateway_hook_receipt_completion",
        "gateway_durable_queue_meta",
    ] {
        tables.insert(name.to_string(), keep());
    }
    for (name, ts_col) in [
        ("gateway_ingress", "created_at"),
        ("gateway_access_audit", "occurred_at"),
        ("gateway_device_challenges", "created_at"),
        ("gateway_hook_verdicts", "created_ms"),
        ("gateway_hook_handler_executions", "started_at"),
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
    assert_eq!(
        tables.len(),
        57,
        "57 Gateway durable tables (gateway_mcp_acl retired)"
    );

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
            min_nexus_version: Some("0.3.0".into()),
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
        hooks: vec![],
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
    assert_eq!(real_storage.tables.len(), 57);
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
    assert!(
        batch.error.is_none(),
        "gateway_* batch must succeed: {batch:?}"
    );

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
    assert!(
        exec_blob.error.is_none(),
        "gateway_* execute blob must succeed: {exec_blob:?}"
    );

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
    assert!(
        query_blob.error.is_none(),
        "gateway_* query blob must succeed: {query_blob:?}"
    );
    let blob_rows = query_blob.result.unwrap()["rows"]
        .as_array()
        .unwrap()
        .clone();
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
    assert!(
        bad_blob.error.is_some(),
        "__nexusBytesBase64 must be rejected by plugin_db"
    );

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

static GW_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn gateway_boot_auto_registers_runs_on_enable_hands_off_capability_token_and_exports_legacy_readonly(
) {
    let _env_guard = GW_ENV_LOCK.lock().await;
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let db_path = home.join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let engine = PluginDbEngine::open(&db_path).unwrap();

    // 1. Seed a real legacy `.70` gateway.db with a paired phone & remote access policy.
    let legacy_path = home.join("gateway.db");
    {
        let legacy_db = libsql::Builder::new_local(&legacy_path)
            .build()
            .await
            .unwrap();
        let legacy_conn = legacy_db.connect().unwrap();
        legacy_conn
            .execute_batch(
                "CREATE TABLE owner_devices (
                    device_id TEXT PRIMARY KEY,
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    grant_revision INTEGER NOT NULL,
                    core_sync_pending INTEGER NOT NULL DEFAULT 0,
                    last_synced_grant_revision INTEGER NOT NULL DEFAULT 0
                );
                INSERT INTO owner_devices VALUES ('dev_pixel_70', 'Owner Pixel', 'active', 1, 0, 0);
                CREATE TABLE remote_access_policy (
                    id INTEGER PRIMARY KEY,
                    enabled INTEGER NOT NULL,
                    policy_revision INTEGER NOT NULL
                );
                INSERT INTO remote_access_policy VALUES (1, 1, 2);",
            )
            .await
            .unwrap();
    }
    let legacy_bytes_before = std::fs::read(&legacy_path).unwrap();

    // 2. Stage a realistic `<runtime>/gateway` package directory with real manifest template,
    //    `scripts/nexus-gateway.mjs` (executable Node hook script), and `dist-gateway/headless.mjs`.
    let pkg_dir = tmp.path().join("runtime").join("gateway");
    std::fs::create_dir_all(pkg_dir.join("scripts")).unwrap();
    std::fs::create_dir_all(pkg_dir.join("dist-gateway")).unwrap();
    let repo_template = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .join("gateway/nexus-plugin.json.template");
    std::fs::copy(&repo_template, pkg_dir.join("nexus-plugin.json.template")).unwrap();
    let hook_marker = tmp.path().join("hook-ran.json");
    let hook_script = format!(
        "#!/usr/bin/env node\nimport {{ writeFileSync }} from 'node:fs';\nconst out = {{ argv: process.argv.slice(2), hasToken: (process.env.NEXUS_PLUGIN_DB_TOKEN || '').startsWith('nx_plg_'), phase: process.env.NEXUS_PLUGIN_PHASE || '' }};\nif (!out.hasToken) process.exit(2);\nwriteFileSync({}, JSON.stringify(out));\n",
        serde_json::to_string(&hook_marker.to_string_lossy().into_owned()).unwrap()
    );
    std::fs::write(pkg_dir.join("scripts/nexus-gateway.mjs"), hook_script).unwrap();
    std::fs::write(pkg_dir.join("dist-gateway/headless.mjs"), "export {};\n").unwrap();

    // 3. Auto-register via `NEXUS_GATEWAY_PACKAGE_DIR`, verify manifest SHA-256 pinning, and boot-reconcile.
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &pkg_dir);
    let registered = ensure_bundled_plugins_registered(&home, None).unwrap();
    assert_eq!(registered, vec!["gateway".to_string()]);
    // Idempotent second call registers nothing new.
    assert!(ensure_bundled_plugins_registered(&home, None)
        .unwrap()
        .is_empty());

    let retention = Arc::new(std::sync::RwLock::new(nexus_store::RetentionRegistry::new()));
    let plugin_manager = PluginManager::new(home.clone(), Some(engine.clone()), retention);
    let report = plugin_manager.boot_reconcile().await.unwrap();
    assert!(
        report.loaded_plugins.iter().any(|p| p == "gateway"),
        "gateway plugin must load on boot_reconcile: {report:?}"
    );
    assert!(
        report.migrated_plugins.iter().any(|p| p == "gateway"),
        "gateway plugin must run on-enable migration hook: {report:?}"
    );
    let hook_evidence: Value =
        serde_json::from_str(&std::fs::read_to_string(&hook_marker).unwrap()).unwrap();
    assert_eq!(hook_evidence["argv"][0], json!("on-enable"));
    assert_eq!(hook_evidence["hasToken"], json!(true));
    assert_eq!(hook_evidence["phase"], json!("boot_migrate"));

    // Wire AppState with this PluginManager & PluginDbEngine for IPC tests (`AppState::wire`
    // derives `nexus_home` from `store.persistent_db_path().parent()`).
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let mut state = AppState::wire(store.clone(), &cfg).with_plugin_db(engine.clone());
    state.plugin_manager = plugin_manager.clone();

    let operator_caller = Some(DaemonIpcCaller {
        name: Some("local-operator".into()),
        project: "default".into(),
        agent_id: None,
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    });
    let gateway_service_caller = Some(DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        agent_id: None,
        session_id: Some("gateway-service".into()),
        runtime_id: Some("gateway-service".into()),
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: Some("gateway".into()),
        principal_id: Some("gateway".into()),
        tier: Tier::Admin,
        device_authority: None,
    });
    let agent_caller = Some(DaemonIpcCaller {
        name: Some("agent-1".into()),
        project: "default".into(),
        agent_id: Some("a_1".into()),
        session_id: Some("s_1".into()),
        runtime_id: None,
        client_key: None,
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    });

    // 4. `plugin.db.capability_token` refuses agents and disallowed capabilities, admits strict local operator.
    let denied_agent = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        DaemonIpcRequest {
            caller: agent_caller.clone(),
            ..ipc_query(
                "plugin.db.capability_token",
                json!({ "capability": "gateway.remote" }),
            )
        },
    )
    .await;
    assert!(
        denied_agent.error.is_some(),
        "agent caller must be denied capability token"
    );

    let denied_cap = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        DaemonIpcRequest {
            caller: operator_caller.clone(),
            ..ipc_query(
                "plugin.db.capability_token",
                json!({ "capability": "proxy.routing" }),
            )
        },
    )
    .await;
    assert!(
        denied_cap.error.is_some(),
        "disallowed capability must be refused"
    );

    let token_resp = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        DaemonIpcRequest {
            caller: operator_caller.clone(),
            ..ipc_query(
                "plugin.db.capability_token",
                json!({ "capability": "gateway.remote" }),
            )
        },
    )
    .await;
    assert!(
        token_resp.error.is_none(),
        "strict local operator must get gateway token: {token_resp:?}"
    );
    let gw_service_token_resp = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        DaemonIpcRequest {
            caller: gateway_service_caller.clone(),
            ..ipc_query(
                "plugin.db.capability_token",
                json!({ "capability": "gateway.remote" }),
            )
        },
    )
    .await;
    assert!(
        gw_service_token_resp.error.is_none(),
        "gateway service principal must get gateway token: {gw_service_token_resp:?}"
    );
    assert_eq!(
        gw_service_token_resp.result.as_ref().unwrap()["pluginToken"],
        token_resp.result.as_ref().unwrap()["pluginToken"],
        "both operator and gateway service callers must receive the same active boot token"
    );
    let handed_token = token_resp.result.unwrap()["pluginToken"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(handed_token.starts_with("nx_plg_"));

    // Normal runtime token MUST be denied `mode: "migration"` outside active hook.
    let normal_mig_denied = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.db.batch",
            json!({
                "pluginToken": handed_token,
                "mode": "migration",
                "statements": [{ "sql": "CREATE TABLE IF NOT EXISTS gateway_probe (id BIGINT PRIMARY KEY)" }]
            }),
        ),
    )
    .await;
    assert!(
        normal_mig_denied.error.is_some(),
        "normal runtime gateway token must be refused mode=migration"
    );

    // 5. `plugin.legacy.export_gateway_store` refuses non-migration token, succeeds in migration hook,
    //    and leaves legacy `.70` gateway.db byte-for-byte untouched!
    let export_denied = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.legacy.export_gateway_store",
            json!({ "pluginToken": handed_token }),
        ),
    )
    .await;
    assert!(
        export_denied.error.is_some(),
        "non-migration plugin token must be denied legacy export"
    );

    engine.set_migration_mode("gateway", true).unwrap();
    let export_list = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.legacy.export_gateway_store",
            json!({ "pluginToken": handed_token }),
        ),
    )
    .await;
    assert!(
        export_list.error.is_none(),
        "migration hook must list legacy tables: {export_list:?}"
    );
    let list_val = export_list.result.unwrap();
    assert_eq!(list_val["present"], json!(true));
    assert!(list_val["availableTables"]
        .as_array()
        .unwrap()
        .contains(&json!("owner_devices")));

    let export_page = daemon_ipc::handle_request(
        &state,
        "test-gw-ipc-tok",
        ipc_query(
            "plugin.legacy.export_gateway_store",
            json!({ "pluginToken": handed_token, "table": "owner_devices", "afterRowid": 0, "limit": 50 }),
        ),
    )
    .await;
    engine.set_migration_mode("gateway", false).unwrap();
    assert!(
        export_page.error.is_none(),
        "migration hook must read legacy table page: {export_page:?}"
    );
    let page_val = export_page.result.unwrap();
    assert_eq!(page_val["rows"].as_array().unwrap().len(), 1);
    assert_eq!(page_val["rows"][0][0], json!("dev_pixel_70"));
    assert_eq!(
        std::fs::read(&legacy_path).unwrap(),
        legacy_bytes_before,
        "legacy .70 gateway.db must remain byte-for-byte untouched for rollback"
    );

    // 6. Respect explicit operator `Disabled` choice on future boots.
    let mut reg = load_registry(&home).unwrap();
    reg.plugins.get_mut("gateway").unwrap().state = PluginState::Disabled;
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg).unwrap(),
    )
    .unwrap();
    assert!(ensure_bundled_plugins_registered(&home, None)
        .unwrap()
        .is_empty());
    assert_eq!(
        load_registry(&home).unwrap().plugins["gateway"].state,
        PluginState::Disabled
    );

    std::env::remove_var("NEXUS_GATEWAY_PACKAGE_DIR");
}

#[test]
fn gateway_refresh_preserves_other_installs_and_refuses_tampered_package_digest() {
    let _env_guard = GW_ENV_LOCK.blocking_lock();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    let pkg_dir = tmp.path().join("pkg-gateway");
    let npm_dir = tmp.path().join("npm-gateway");
    std::fs::create_dir_all(pkg_dir.join("scripts")).unwrap();
    std::fs::create_dir_all(pkg_dir.join("dist-gateway")).unwrap();
    std::fs::create_dir_all(npm_dir.join("scripts")).unwrap();
    std::fs::create_dir_all(npm_dir.join("dist-gateway")).unwrap();

    let tpl_src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../gateway/nexus-plugin.json.template");
    let tpl_raw = std::fs::read_to_string(&tpl_src).unwrap();
    std::fs::write(
        pkg_dir.join("scripts/nexus-gateway.mjs"),
        "export const v = 1;\n",
    )
    .unwrap();
    std::fs::write(
        pkg_dir.join("dist-gateway/headless.mjs"),
        "export const h = 1;\n",
    )
    .unwrap();
    std::fs::write(pkg_dir.join("nexus-plugin.json.template"), &tpl_raw).unwrap();

    // 1. Register from bundled pkg_dir.
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &pkg_dir);
    let reg1 =
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap();
    assert_eq!(reg1, Some("gateway".to_string()));
    let before = load_registry(&home).unwrap().plugins["gateway"].clone();

    // 2. If the registry entry points to a separate npm install dir, do NOT overwrite it.
    let mut reg_npm = load_registry(&home).unwrap();
    reg_npm.plugins.get_mut("gateway").unwrap().install_dir =
        npm_dir.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_npm).unwrap(),
    )
    .unwrap();
    std::fs::write(
        pkg_dir.join("dist-gateway/headless.mjs"),
        "export const h = 2;\n",
    )
    .unwrap();
    let skipped =
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap();
    assert!(skipped.is_none());
    assert_eq!(
        load_registry(&home).unwrap().plugins["gateway"].install_dir,
        npm_dir.to_string_lossy()
    );

    // 3. Restore install_dir to pkg_dir: legitimate upgrade refreshes digest cleanly.
    let mut reg_own = load_registry(&home).unwrap();
    reg_own.plugins.get_mut("gateway").unwrap().install_dir = before.install_dir.clone();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_own).unwrap(),
    )
    .unwrap();
    let refreshed =
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap();
    assert_eq!(refreshed, Some("gateway".to_string()));
    let after = load_registry(&home).unwrap().plugins["gateway"].clone();
    assert_ne!(
        after.manifest.files["dist-gateway/headless.mjs"],
        before.manifest.files["dist-gateway/headless.mjs"]
    );

    // 4. Stamped nexus-plugin.json with a mismatching digest MUST be refused (never re-blessed).
    let mut stamped: serde_json::Value = serde_json::from_str(&tpl_raw).unwrap();
    stamped["files"]["scripts/nexus-gateway.mjs"] =
        serde_json::json!("0000000000000000000000000000000000000000000000000000000000000000");
    std::fs::write(
        pkg_dir.join("nexus-plugin.json"),
        serde_json::to_vec_pretty(&stamped).unwrap(),
    )
    .unwrap();
    let err = nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
        .expect_err("tampered package digest must be refused");
    assert!(
        err.message.contains("SHA-256 mismatch"),
        "unexpected error: {}",
        err.message
    );
    std::env::remove_var("NEXUS_GATEWAY_PACKAGE_DIR");
}

#[test]
fn gateway_refresh_handles_versioned_runtime_and_appimage_paths_only() {
    let _env_guard = GW_ENV_LOCK.blocking_lock();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    let tpl_src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../gateway/nexus-plugin.json.template");
    let tpl_raw = std::fs::read_to_string(&tpl_src).unwrap();

    let make_pkg = |dir: &std::path::Path, body: &str| {
        std::fs::create_dir_all(dir.join("scripts")).unwrap();
        std::fs::create_dir_all(dir.join("dist-gateway")).unwrap();
        std::fs::write(
            dir.join("scripts/nexus-gateway.mjs"),
            "export const v = 1;\n",
        )
        .unwrap();
        std::fs::write(dir.join("dist-gateway/headless.mjs"), body).unwrap();
        std::fs::write(dir.join("nexus-plugin.json.template"), &tpl_raw).unwrap();
    };

    // 1. Sibling versioned runtime directories (<base>/desktop-a/runtime/gateway -> <base>/desktop-b/runtime/gateway).
    let state_base = tmp.path().join("nexus-state");
    let ver_old = state_base.join("desktop-prev/runtime/gateway");
    let ver_new = state_base.join("desktop-next/runtime/gateway");
    make_pkg(&ver_old, "export const h = 'old';\n");
    make_pkg(&ver_new, "export const h = 'new';\n");

    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &ver_old);
    assert_eq!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap(),
        Some("gateway".to_string())
    );
    let old_digest = load_registry(&home).unwrap().plugins["gateway"]
        .manifest
        .files["dist-gateway/headless.mjs"]
        .clone();

    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &ver_new);
    assert_eq!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap(),
        Some("gateway".to_string())
    );
    let after_ver = load_registry(&home).unwrap().plugins["gateway"].clone();
    assert_eq!(
        std::fs::canonicalize(&after_ver.install_dir).unwrap(),
        std::fs::canonicalize(&ver_new).unwrap()
    );
    assert_ne!(
        after_ver.manifest.files["dist-gateway/headless.mjs"],
        old_digest
    );

    // 2. Unrelated parent directory ending in runtime/gateway must NOT be overwritten.
    let unrelated = tmp.path().join("other-root/desktop-other/runtime/gateway");
    make_pkg(&unrelated, "export const h = 'other';\n");
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &unrelated);
    assert!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        std::fs::canonicalize(&load_registry(&home).unwrap().plugins["gateway"].install_dir)
            .unwrap(),
        std::fs::canonicalize(&ver_new).unwrap()
    );

    // 3. Ephemeral AppImage mounts (<tmp>/.mount_A/resources/nexus/gateway -> <tmp>/.mount_B/resources/nexus/gateway).
    let app_root = tmp.path().join("mounts");
    let app_old = app_root.join(".mount_LensOld/resources/nexus/gateway");
    let app_new = app_root.join(".mount_LensNew/resources/nexus/gateway");
    make_pkg(&app_old, "export const h = 'app-old';\n");
    make_pkg(&app_new, "export const h = 'app-new';\n");
    let mut reg = load_registry(&home).unwrap();
    reg.plugins.get_mut("gateway").unwrap().install_dir = app_old.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg).unwrap(),
    )
    .unwrap();

    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &app_new);
    assert_eq!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home).unwrap(),
        Some("gateway".to_string())
    );
    assert_eq!(
        std::fs::canonicalize(&load_registry(&home).unwrap().plugins["gateway"].install_dir)
            .unwrap(),
        std::fs::canonicalize(&app_new).unwrap()
    );

    // 4. Separate npm install path must never be overwritten by an AppImage mount.
    let npm_dir = tmp
        .path()
        .join("global/node_modules/@egregore/nexus-gateway");
    make_pkg(&npm_dir, "export const h = 'npm';\n");
    let mut reg_npm = load_registry(&home).unwrap();
    reg_npm.plugins.get_mut("gateway").unwrap().install_dir =
        npm_dir.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_npm).unwrap(),
    )
    .unwrap();
    assert!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        load_registry(&home).unwrap().plugins["gateway"].install_dir,
        npm_dir.to_string_lossy()
    );

    // 5. Negative cross-path cases: manual/runtime/gateway -> desktop-next, node_modules ancestor,
    //    and .mount_Unrelated -> .mount_LensNew must all stay untouched.
    let manual_dir = state_base.join("manual/runtime/gateway");
    make_pkg(&manual_dir, "export const h = 'manual';\n");
    let mut reg_manual = load_registry(&home).unwrap();
    reg_manual.plugins.get_mut("gateway").unwrap().install_dir =
        manual_dir.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_manual).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &ver_new);
    assert!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
            .unwrap()
            .is_none(),
        "manual/runtime/gateway must not be overwritten by desktop-next/runtime/gateway"
    );

    let nm_a = tmp.path().join("node_modules/desktop-old/runtime/gateway");
    let nm_b = tmp.path().join("node_modules/desktop-new/runtime/gateway");
    make_pkg(&nm_a, "export const h = 'nma';\n");
    make_pkg(&nm_b, "export const h = 'nmb';\n");
    let mut reg_nm = load_registry(&home).unwrap();
    reg_nm.plugins.get_mut("gateway").unwrap().install_dir = nm_a.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_nm).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &nm_b);
    assert!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
            .unwrap()
            .is_none(),
        "node_modules ancestor paths must not cross-refresh"
    );

    let app_unrelated = app_root.join(".mount_Unrelated/resources/nexus/gateway");
    make_pkg(&app_unrelated, "export const h = 'unrel';\n");
    let mut reg_unrel = load_registry(&home).unwrap();
    reg_unrel.plugins.get_mut("gateway").unwrap().install_dir =
        app_unrelated.to_string_lossy().into_owned();
    std::fs::write(
        registry_path(&home),
        serde_json::to_vec_pretty(&reg_unrel).unwrap(),
    )
    .unwrap();
    std::env::set_var("NEXUS_GATEWAY_PACKAGE_DIR", &app_new);
    assert!(
        nexus::cli::plugin_registry::ensure_installed_gateway_plugin_registered(&home)
            .unwrap()
            .is_none(),
        ".mount_Unrelated must not be overwritten by .mount_LensNew"
    );

    std::env::remove_var("NEXUS_GATEWAY_PACKAGE_DIR");
}
