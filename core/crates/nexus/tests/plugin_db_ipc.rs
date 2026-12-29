//! T-1866 Slice 2 daemon-level IPC test: verifies `AppState` opens `PluginDbEngine` on the
//! persistent `nexus.db` (never `transport.db`) and serves `plugin.db.query`, `plugin.db.execute`,
//! `plugin.db.batch`, and `plugin.db.tables` over daemon IPC with strict authorizer enforcement.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{codes, DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION};
use nexus_store::{DaemonStore, PluginDbPolicy, PluginStorageTier};
use serde_json::json;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nexus-t1866-s2-ipc-{tag}-{}-{}",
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

fn ipc_query(method: &str, params: serde_json::Value) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-ipc-tok".into(),
        caller: None,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

#[tokio::test]
async fn plugin_db_ipc_routes_to_nexus_db_and_enforces_authorizer() {
    let dir = TempDir::new("ipc");
    let db_path = dir.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());

    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat, &config);

    let engine = state
        .plugin_db
        .as_ref()
        .expect("AppState::wire must initialize PluginDbEngine on file-backed nexus.db");
    // Verify engine targets nexus.db, NOT sibling transport.db
    assert_eq!(engine.db_path(), db_path.as_path());

    let token = engine
        .issue_credential(PluginDbPolicy {
            plugin_id: "demo".into(),
            prefix: "demo_".into(),
            tier: PluginStorageTier::Standard,
            derived_read_tables: HashSet::from(["core_shared_sessions_v1".into()]),
            derived_read_view_prefixes: HashMap::new(),
            in_migration_hook: false,
            budget_override: None,
            read_deadline_ms: None,
        })
        .unwrap();

    // 1. plugin.db.batch creates own table and inserts rows atomically
    let batch_resp = daemon_ipc::handle_request(
        &state,
        "test-ipc-tok",
        ipc_query(
            "plugin.db.batch",
            json!({
                "pluginToken": token,
                "statements": [
                    { "sql": "CREATE TABLE demo_kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)" },
                    { "sql": "INSERT INTO demo_kv (k, v) VALUES (?, ?)", "params": ["a", "1"] },
                    { "sql": "INSERT INTO demo_kv (k, v) VALUES (?, ?)", "params": ["b", "2"] }
                ]
            }),
        ),
    )
    .await;
    assert!(batch_resp.error.is_none(), "batch failed: {batch_resp:?}");
    assert_eq!(batch_resp.result.unwrap()["totalChanges"], json!(2));

    // 2. plugin.db.query reads own table
    let q_resp = daemon_ipc::handle_request(
        &state,
        "test-ipc-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": token,
                "sql": "SELECT k, v FROM demo_kv ORDER BY k ASC"
            }),
        ),
    )
    .await;
    assert!(q_resp.error.is_none(), "query failed: {q_resp:?}");
    let q_res = q_resp.result.unwrap();
    assert_eq!(q_res["rows"], json!([["a", "1"], ["b", "2"]]));

    // 3. plugin.db.tables returns own table + granted shared view only (never core tables)
    let t_resp = daemon_ipc::handle_request(
        &state,
        "test-ipc-tok",
        ipc_query("plugin.db.tables", json!({ "pluginToken": token })),
    )
    .await;
    assert!(t_resp.error.is_none(), "tables failed: {t_resp:?}");
    let tables = t_resp.result.unwrap()["tables"].as_array().unwrap().clone();
    let names: HashSet<String> = tables
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert!(names.contains("demo_kv"));
    assert!(names.contains("core_shared_sessions_v1"));
    assert!(!names.contains("agents"));

    // 4. Core table access denied with FORBIDDEN + structured authorizer_denied payload
    let denied_resp = daemon_ipc::handle_request(
        &state,
        "test-ipc-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": token,
                "sql": "SELECT * FROM agents"
            }),
        ),
    )
    .await;
    let err = denied_resp
        .error
        .expect("expected FORBIDDEN on agents read");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert_eq!(
        err.data.as_ref().unwrap()["kind"],
        json!("authorizer_denied")
    );

    // 5. Revoked token immediately returns UNAUTHORIZED over IPC
    engine.revoke_credential("demo");
    let unauth_resp = daemon_ipc::handle_request(
        &state,
        "test-ipc-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": token,
                "sql": "INSERT INTO demo_kv (k, v) VALUES ('c', '3')"
            }),
        ),
    )
    .await;
    assert_eq!(unauth_resp.error.unwrap().code, codes::UNAUTHORIZED);
}
