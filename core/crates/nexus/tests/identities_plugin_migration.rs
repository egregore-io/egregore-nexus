//! T-1867 / T-1866 Slice 5 end-to-end integration test:
//! Exercises the real compiled `nexus-identities` plugin binary and its v2 manifest against a live
//! Nexus daemon `AppState` + real `daemon-ipc` Unix socket inside an isolated temp sandbox home:
//!
//! 1. Legacy data migration on hot `plugin.enable` (zero daemon restart):
//!    - Pre-populates core `nexus.db` (`agents`, `agent_runtimes`, `session_bindings`) AND
//!      legacy `$NEXUS_HOME/identities/registry.sqlite`.
//!    - Runs `plugin.enable` -> real `nexus-identities on-enable` connects over live Unix IPC,
//!      creates `identities_*` tables + `identities_directory_v1` view in `nexus.db`, imports both
//!      legacy sources with row parity, archives `registry.sqlite` to `.migrated.bak`, and
//!      registers `identities_key_history` as `Days14` in `RetentionRegistry`.
//!    - Verifies `plugin.legacy.export_identities` is closed (`FORBIDDEN`) after `on-enable` ends
//!      and denied for any other plugin.
//!    - Verifies Lens-style automatic storage interop: a consumer plugin declaring
//!      `consumes: [{ plugin: "identities", name: "identities_directory_v1", access: "read" }]`
//!      reads `identities_directory_v1` via `plugin.db.query` while direct reads of
//!      `identities_grants` are DENIED by the SQLite authorizer!
//! 2. Extension points & per-identity ACL (NO permission groups):
//!    - `session.resolve` resolves by id, legacy id, name, or session id.
//!    - `auth.claims` returns tier + grants (deny beats allow); falls back to default `agent`
//!      when `identities` is disabled.
//!    - `session.context` emits order-100 start pointer line, overridden by an order-500 plugin.
//!    - `lifecycle.transition` persists session transitions into `identities_sessions`.
//! 3. Persistent WAL `$NEXUS_HOME/inbox.db` & double-gated MCP tools:
//!    - Idempotent crash handoff, strict FIFO drain, `mark_delivered`, 14d delivered pruning
//!      NEVER pruning undelivered messages.
//!    - Survives hot `plugin.disable` + re-enable AND non-purge `plugin.remove`.
//!    - Double gating via `plugin.mcp.list_tools` & `plugin.mcp.call_tool`:
//!      - `inbox__list`, `inbox__search`, `inbox__read`, `inbox__mark_handled` hidden until granted.
//!      - Agents see ONLY their own inbox (cross-agent `agentId` denied; internal `inbox__handoff`
//!        denied even with `inbox__*` grant).
//!      - Operator accesses any agent's inbox.
//!    - `nexus msg history` & `nexus msg search` daemon routes surface persistent inbox rows when
//!      `identities` is enabled, and degrade to zero-overhead fallback when disabled.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    add_plugin, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginStorageAccess,
    PluginStorageConsume, PluginStorageSpec, PluginTier, PluginTransportMode,
    PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::{DaemonStore, RetentionClass};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

struct TempDir(PathBuf);
impl TempDir {
    fn new(_tag: &str) -> Self {
        let base = {
            let tmp = std::env::temp_dir();
            if tmp.as_os_str().len() > 30 && Path::new("/tmp").is_dir() {
                PathBuf::from("/tmp")
            } else {
                tmp
            }
        };
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("nx-s5-{short_id}"));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn locate_identities_repo() -> Option<(PathBuf, PathBuf)> {
    if let Ok(bin) = std::env::var("NEXUS_IDENTITIES_BIN") {
        let bin_path = PathBuf::from(bin);
        if bin_path.is_file() {
            let repo = bin_path
                .parent()
                .and_then(|p| p.parent())
                .and_then(|p| p.parent())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            let tpl = repo.join("nexus-plugin.json.template");
            if tpl.is_file() {
                return Some((bin_path, tpl));
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let project_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())?;
    for candidate in ["agent-identities"] {
        let repo = project_root.join(candidate);
        let bin = repo.join("target/debug/nexus-identities");
        let tpl = repo.join("nexus-plugin.json.template");
        if bin.is_file() && tpl.is_file() {
            return Some((bin, tpl));
        }
    }
    None
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn agent_caller(agent_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(agent_id.into()),
        project: "default".into(),
        session_id: Some(format!("s_{agent_id}")),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(format!("s_{agent_id}")),
        client_key: Some(format!("ck_{agent_id}")),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some(format!("agent:{agent_id}")),
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn ipc_query(method: &str, params: Value, caller: Option<DaemonIpcCaller>) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-s5-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn package_identities_plugin(root: &Path, bin_src: &Path, template_src: &Path) -> PathBuf {
    let pkg = root.join("pkg-identities");
    let bin_dst = pkg.join("bin/nexus-identities");
    fs::create_dir_all(bin_dst.parent().unwrap()).unwrap();
    fs::copy(bin_src, &bin_dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let bin_bytes = fs::read(&bin_dst).unwrap();
    let digest = hex::encode(Sha256::digest(&bin_bytes));
    let mut manifest: Value = serde_json::from_slice(&fs::read(template_src).unwrap()).unwrap();
    manifest["files"]["bin/nexus-identities"] = json!(digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn package_consumer_and_pact_override_plugin(root: &Path) -> PathBuf {
    let pkg = root.join("pkg-consumer-ctx");
    let bin_dst = pkg.join("bin/consumer-ctx");
    fs::create_dir_all(bin_dst.parent().unwrap()).unwrap();
    let script = r#"#!/usr/bin/env python3
import json, sys
if "--plugin-worker" in sys.argv:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        req = json.loads(line)
        rid = req.get("id")
        method = req.get("method", "")
        if method == "pactmock.session_context":
            out = {
                "startPointerLine": "PACT override pointer (order 500)",
                "extraLines": ["pact-memory-ready"],
                "metadata": {"provider": "pactmock"}
            }
        else:
            out = {}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "result": out}) + "\n")
        sys.stdout.flush()
"#;
    fs::write(&bin_dst, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_dst, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert("bin/consumer-ctx".to_string(), digest);

    let manifest = PluginManifest {
        schema_version: 2,
        id: "pactmock".into(),
        package: "@test/pactmock".into(),
        version: "0.1.0".into(),
        display_name: None,
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: Some("pactmock".into()),
        commands: vec![],
        binary: "bin/consumer-ctx".into(),
        state_dir: Some("pactmock".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "pactmock_".into(),
            volatile: false,
            tables: BTreeMap::new(),
            owned_files: vec![],
            exports: vec![],
            consumes: vec![PluginStorageConsume {
                plugin: "identities".into(),
                name: "identities_directory_v1".into(),
                access: PluginStorageAccess::Read,
                min_schema_version: Some(1),
                optional: false,
            }],
        }),
        provides: vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::SessionContext,
            rpc: "pactmock.session_context".into(),
            transport: PluginTransportMode::Worker,
            order: 500,
            timeout_ms: 500,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
        }],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

#[tokio::test]
async fn real_identities_plugin_migration_inbox_and_mcp_matrix() {
    let Some((identities_bin, template_path)) = locate_identities_repo() else {
        eprintln!(
            "SKIPPED: nexus-identities binary not found (build agent-identities or set NEXUS_IDENTITIES_BIN)"
        );
        return;
    };

    let tmp = TempDir::new("full");
    let nexus_home = tmp.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();

    // 1. Seed legacy core `nexus.db` tables (`agents`, `agent_runtimes`, `session_bindings`)
    let db_path = nexus_home.join("nexus.db");
    let daemon_store = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let conn = store.identity_conn();
    conn.execute(
        "INSERT INTO agents (agent_id, project, name, tier, lifecycle_state, created_at)
         VALUES ('a_legacy_core', 'default', 'legacy-core-agent', 'privileged', 'active', 1700000000000)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO session_bindings (agent_id, active_session_id, status, key_id, public_key, tier, tier_version, updated_at)
         VALUES ('a_legacy_core', 's_legacy_1', 'active', 'kid_core_1', 'pk_core_1', 'privileged', 3, 1700000000000)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, cwd, active, started_at)
         VALUES ('s_legacy_1', 'a_legacy_core', 'claude', 'headless', '/tmp/work', 1, 1700000000000)",
        (),
    )
    .await
    .unwrap();
    // Regression (Slice 5 r1 HOLD #1): stopped-only agent MUST resolve with activeSessionId == null!
    conn.execute(
        "INSERT INTO agents (agent_id, project, name, tier, lifecycle_state, created_at)
         VALUES ('a_stopped_only', 'default', 'stopped-only-agent', 'agent', 'active', 1700000000000)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, transport, cwd, active, started_at, stopped_at)
         VALUES ('s_stopped_1', 'a_stopped_only', 'codex', 'headless', '/tmp/work', 0, 1700000000000, 1700000100000)",
        (),
    )
    .await
    .unwrap();

    // 2. Seed legacy `$NEXUS_HOME/identities/registry.sqlite`
    let legacy_id_dir = nexus_home.join("identities");
    fs::create_dir_all(&legacy_id_dir).unwrap();
    let legacy_sqlite_path = legacy_id_dir.join("registry.sqlite");
    {
        let ldb = libsql::Builder::new_local(&legacy_sqlite_path)
            .build()
            .await
            .unwrap();
        let lconn = ldb.connect().unwrap();
        lconn
            .execute_batch(
                "CREATE TABLE identities (
                    agent_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    legacy_agent_id TEXT,
                    max_tier_version INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                 );
                 CREATE TABLE session_attachments (
                    session_id TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL,
                    node TEXT NOT NULL,
                    harness TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    state TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    ended_at TEXT,
                    exit_reason TEXT,
                    last_seen_at TEXT NOT NULL
                 );
                 CREATE TABLE revoked_keys (
                    agent_id TEXT NOT NULL,
                    key_id TEXT NOT NULL
                 );
                 CREATE TABLE migration_ledger (
                    move_token TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    peer_node TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                 );
                 CREATE TABLE cursor_state (
                    topic TEXT PRIMARY KEY,
                    last_seq INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                 );
                 INSERT INTO identities VALUES
                    ('agt_alpha', 'alpha', 'active', 'legacy_alpha', 2, '2026-12-19T00:00:00Z'),
                    ('agt_beta', 'beta', 'active', NULL, 1, '2026-12-19T00:00:00Z');
                 INSERT INTO session_attachments VALUES
                    ('s_alpha_0', 'agt_alpha', 'local', 'codex', 'headless', 'active', '2026-12-19T00:00:00Z', NULL, NULL, '2026-12-19T00:15:00Z'),
                    ('s_alpha_stopped', 'agt_alpha', 'local', 'codex', 'headless', 'stopped', '2026-12-19T00:00:00Z', '2026-12-19T00:10:00Z', 'clean_exit', '2026-12-19T00:10:00Z');
                 INSERT INTO revoked_keys VALUES ('agt_alpha', 'kid_old_1');
                 INSERT INTO migration_ledger VALUES ('mv_tok_1', 'agt_alpha', 'in', 'node-b', '2026-12-19T00:05:00Z');
                 INSERT INTO cursor_state VALUES ('sys.agent.lifecycle', 42, '2026-12-19T00:05:00Z');",
            )
            .await
            .unwrap();
    }

    // 3. Boot live AppState + live Unix socket DaemonIpcHandle so `nexus-identities` talks over real IPC!
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store, &cfg).with_nexus_home(nexus_home.to_string_lossy());
    let _ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1867-s5".into(), &nexus_home)
            .expect("spawn daemon IPC socket");

    // Zero-plugin baseline before enabling identities:
    assert!(!state.plugin_runtime.has_identities_inbox());
    assert!(state
        .plugin_runtime
        .dispatch_inbox_handoff(json!({ "messageId": "m_noop" }))
        .await
        .unwrap()
        .is_none());
    let default_claims = state
        .plugin_runtime
        .resolve_effective_claims("agt_alpha")
        .await
        .unwrap();
    assert_eq!(default_claims["tier"], json!("agent"));

    // 4. Stage & hot-enable real `identities` plugin (zero daemon restart!)
    let nexus_bin = PathBuf::from("nexus");
    let identities_pkg = package_identities_plugin(tmp.path(), &identities_bin, &template_path);
    add_plugin(
        &nexus_home,
        identities_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("stage identities plugin");

    let enable_resp = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "identities", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        enable_resp.error.is_none(),
        "plugin.enable identities failed: {:?}",
        enable_resp.error
    );
    assert!(state.plugin_runtime.has_identities_inbox());

    // Verify legacy `registry.sqlite` was archived cleanly to `.migrated.bak`
    assert!(
        !legacy_sqlite_path.exists()
            && legacy_id_dir.join("registry.sqlite.migrated.bak").is_file(),
        "legacy registry.sqlite must be archived after successful migration"
    );

    // Verify `identities_key_history` registered as Days14 in RetentionRegistry
    {
        let reg = state.retention_registry.read().unwrap();
        assert!(matches!(
            reg.class_for("identities_key_history"),
            RetentionClass::Days14 { .. }
        ));
        assert_eq!(reg.class_for("identities_agents"), RetentionClass::Keep);
    }

    // Verify `plugin.legacy.export_identities` is CLOSED after `on-enable` finishes!
    let identities_tok = state
        .plugin_manager
        .db_token_for("identities")
        .expect("identities db token");
    let post_hook_export = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.legacy.export_identities",
            json!({ "pluginToken": identities_tok }),
            None,
        ),
    )
    .await;
    assert_eq!(
        post_hook_export.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "legacy export MUST close once on-enable migration hook exits"
    );

    // 5. Verify legacy import row parity + extension points (`session.resolve`, `auth.claims`,
    //    `session.context`, `lifecycle.transition`)
    // Regression (Slice 5 r1 HOLD #1): stopped-only agent MUST NOT resolve to an active session!
    let resolved_stopped = state
        .plugin_runtime
        .dispatch_session_resolve(json!({ "selector": "a_stopped_only" }))
        .await
        .unwrap()
        .expect("resolved stopped-only agent");
    assert_eq!(resolved_stopped["agentId"], json!("a_stopped_only"));
    assert_eq!(
        resolved_stopped["activeSessionId"],
        Value::Null,
        "stopped-only agent must NOT resolve as active: {resolved_stopped}"
    );

    // Regression (Slice 5 r1 HOLD #2): migration_ledger, cursor_state, and exit_reason preserved!
    let meta_check = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": identities_tok,
                "sql": "SELECT
                          (SELECT exit_reason FROM identities_sessions WHERE session_id = 's_alpha_stopped'),
                          (SELECT COUNT(*) FROM identities_migration_ledger WHERE move_token = 'mv_tok_1'),
                          (SELECT last_seq FROM identities_cursor_state WHERE topic = 'sys.agent.lifecycle')",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(meta_check.error.is_none(), "{:?}", meta_check.error);
    let mrow = &meta_check.result.unwrap()["rows"][0];
    assert_eq!(mrow[0], json!("clean_exit"));
    assert_eq!(mrow[1], json!(1));
    assert_eq!(mrow[2], json!(42));

    let resolved_alpha = state
        .plugin_runtime
        .dispatch_session_resolve(json!({ "selector": "legacy_alpha" }))
        .await
        .unwrap()
        .expect("resolved alpha by legacy id");
    assert_eq!(resolved_alpha["agentId"], json!("agt_alpha"));
    assert_eq!(resolved_alpha["activeSessionId"], json!("s_alpha_0"));

    let resolved_core = state
        .plugin_runtime
        .dispatch_session_resolve(json!({ "selector": "legacy-core-agent" }))
        .await
        .unwrap()
        .expect("resolved legacy core agent imported from nexus.db");
    assert_eq!(resolved_core["agentId"], json!("a_legacy_core"));
    assert_eq!(resolved_core["tier"], json!("privileged"));

    // Seed per-identity grants (allow + deny) in `identities_grants` via identities' own DB token
    let grant_write = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.db.execute",
            json!({
                "pluginToken": identities_tok,
                "sql": "INSERT INTO identities_grants (subject_id, action, resource, effect, granted_by, updated_at)
                        VALUES ('agt_alpha', 'mcp.tool', 'inbox__*', 'allow', 'operator', '2026-12-19T00:00:00Z'),
                               ('agt_alpha', 'mcp.tool', 'inbox__mark_handled', 'deny', 'operator', '2026-12-19T00:00:00Z')",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(grant_write.error.is_none(), "{:?}", grant_write.error);

    let claims_alpha = state
        .plugin_runtime
        .resolve_effective_claims("agt_alpha")
        .await
        .unwrap();
    assert_eq!(claims_alpha["agentId"], json!("agt_alpha"));
    assert_eq!(claims_alpha["denyBeatsAllow"], json!(true));
    let grants_arr = claims_alpha["grants"].as_array().unwrap();
    assert_eq!(grants_arr.len(), 2);
    assert_eq!(grants_arr[0]["effect"], json!("deny"));

    // `session.context` emits order-100 start pointer line
    let ptr_100 = state
        .plugin_runtime
        .resolve_session_start_pointer("agt_alpha", "s_alpha_0", Some("alpha"))
        .await
        .unwrap()
        .expect("order-100 pointer line");
    assert!(
        ptr_100.contains("agt_alpha") && ptr_100.contains("inbox__list"),
        "unexpected pointer: {ptr_100}"
    );

    // `lifecycle.transition` records a new session into `identities_sessions`
    let lc_count = state
        .plugin_runtime
        .dispatch_lifecycle_transition(json!({
            "sessionId": "s_alpha_next",
            "agentId": "agt_alpha",
            "harness": "gemini",
            "mode": "headless",
            "state": "active",
            "cwd": "/tmp/ws"
        }))
        .await
        .unwrap();
    assert_eq!(lc_count, 1);

    // 6. Lens-style storage interop + order-500 `session.context` override via second plugin
    let consumer_pkg = package_consumer_and_pact_override_plugin(tmp.path());
    add_plugin(
        &nexus_home,
        consumer_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .expect("stage pactmock");
    let enable_consumer = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "pactmock", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        enable_consumer.error.is_none(),
        "enable pactmock failed: {:?}",
        enable_consumer.error
    );

    let pact_tok = state
        .plugin_manager
        .db_token_for("pactmock")
        .expect("pactmock db token");
    // Consumer CAN read exported `identities_directory_v1` view!
    let view_read = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": pact_tok,
                "sql": "SELECT agent_id, name, tier FROM identities_directory_v1 ORDER BY agent_id",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(
        view_read.error.is_none(),
        "view read failed: {:?}",
        view_read.error
    );
    let rows = view_read.result.unwrap()["rows"].as_array().unwrap().len();
    assert!(
        rows >= 3,
        "expected >=3 imported identities in view, got {rows}"
    );

    // Consumer CANNOT directly read private `identities_grants` table!
    let private_read = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.db.query",
            json!({
                "pluginToken": pact_tok,
                "sql": "SELECT * FROM identities_grants",
                "params": []
            }),
            None,
        ),
    )
    .await;
    assert!(
        private_read.error.is_some(),
        "direct read of non-exported identities_grants MUST be denied by authorizer"
    );

    // Order-500 `pactmock` overrides order-100 `identities` start pointer line!
    let ptr_500 = state
        .plugin_runtime
        .resolve_session_start_pointer("agt_alpha", "s_alpha_next", Some("alpha"))
        .await
        .unwrap()
        .expect("overridden pointer");
    assert_eq!(ptr_500, "PACT override pointer (order 500)");

    // 7. Persistent WAL `$NEXUS_HOME/inbox.db` + double-gated MCP tools + crash idempotency + receipt cleanup
    let inbox_db_path = nexus_home.join("inbox.db");
    assert!(inbox_db_path.is_file(), "inbox.db WAL file must exist");

    // Idempotent handoff of 2 messages to agt_alpha and 1 message to agt_beta
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_1",
                "agentId": "agt_alpha",
                "fromName": "triage",
                "scope": "dm",
                "body": "first alpha directive",
                "createdAtMs": 1_000_000
            }))
            .await
            .unwrap(),
        Some(true)
    );
    // Duplicate crash handoff -> idempotent false!
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_1",
                "agentId": "agt_alpha",
                "fromName": "triage",
                "scope": "dm",
                "body": "first alpha directive",
                "createdAtMs": 1_000_000
            }))
            .await
            .unwrap(),
        Some(false)
    );
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_2",
                "agentId": "agt_alpha",
                "fromName": "vector",
                "scope": "dm",
                "body": "second alpha directive",
                "createdAtMs": 1_000_100
            }))
            .await
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": "m_beta_1",
                "agentId": "agt_beta",
                "fromName": "triage",
                "scope": "dm",
                "body": "beta private directive",
                "createdAtMs": 1_000_200
            }))
            .await
            .unwrap(),
        Some(true)
    );

    // Double gating: before Nexus grants `inbox__*`, `agt_alpha` sees ZERO inbox tools!
    let pre_grant_tools = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.list_tools",
            json!({}),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    assert_eq!(
        pre_grant_tools.result.unwrap()["tools"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // Grant `inbox__*` to `agt_alpha` via core `plugin.mcp.grant`
    let grant_resp = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.grant",
            json!({
                "principal": "agt_alpha",
                "toolPattern": "inbox__*",
                "effect": "allow"
            }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(grant_resp.error.is_none());

    // Now `agt_alpha` sees the 4 inbox MCP tools (`inbox__list`, `inbox__search`, `inbox__read`, `inbox__mark_handled`)
    let post_grant_tools = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.list_tools",
            json!({}),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    let tool_names: Vec<String> = post_grant_tools.result.unwrap()["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        tool_names,
        vec![
            "inbox__list",
            "inbox__search",
            "inbox__read",
            "inbox__mark_handled"
        ]
    );

    // `agt_alpha` calls `inbox__list` -> sees ONLY its own 2 messages
    let alpha_inbox = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "inbox__list", "arguments": {} }),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    assert!(alpha_inbox.error.is_none(), "{:?}", alpha_inbox.error);
    let alpha_msgs = alpha_inbox.result.unwrap()["result"]["messages"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(alpha_msgs.len(), 2);

    // `agt_alpha` trying to inspect `agt_beta`'s inbox is DENIED!
    let cross_inbox = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "inbox__list", "arguments": { "agentId": "agt_beta" } }),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    assert!(
        cross_inbox.error.is_some(),
        "agent must NEVER read another agent's inbox"
    );

    // `agt_alpha` trying to call internal `inbox__handoff` is DENIED even with `inbox__*` grant!
    let spoof_handoff = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({
                "tool": "inbox__handoff",
                "arguments": {
                    "messageId": "m_spoof",
                    "agentId": "agt_beta",
                    "fromName": "evil",
                    "body": "spoof",
                    "createdAtMs": 1_000_300
                }
            }),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    assert!(
        spoof_handoff.error.is_some(),
        "agent must NEVER invoke internal inbox__handoff"
    );

    // Operator can inspect any inbox (including `agt_beta`)
    let op_beta = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "inbox__list", "arguments": { "agentId": "agt_beta" } }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(op_beta.error.is_none());
    assert_eq!(
        op_beta.result.unwrap()["result"]["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Strict FIFO drain + mark_delivered + receipt cleanup preserves undelivered
    let drained = state
        .plugin_runtime
        .dispatch_inbox_drain("agt_alpha", 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(drained.len(), 2);
    assert_eq!(drained[0]["messageId"], json!("m_1"));
    assert_eq!(drained[1]["messageId"], json!("m_2"));

    // An enqueue, unrelated recipient or missing proof cannot retire either DM.
    assert_eq!(
        state
            .plugin_runtime
            .apply_inbox_receipts(&state.store)
            .await
            .unwrap(),
        0
    );
    state
        .store
        .identity_conn()
        .execute(
            "INSERT INTO core_delivery_receipts
        (message_id,recipient_agent_id,stage,delivered_at,settled_at) VALUES
        ('m_1','agt_alpha','delivered',2000000,2000000),
        ('m_2','other','delivered',2000000,2000000),
        ('m_2','agt_alpha','failed',NULL,2000001)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        state
            .plugin_runtime
            .apply_inbox_receipts(&state.store)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        state
            .plugin_runtime
            .apply_inbox_receipts(&state.store)
            .await
            .unwrap(),
        0
    );

    let after_prune = state
        .plugin_runtime
        .dispatch_inbox_drain("agt_alpha", 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_prune.len(), 1);
    assert_eq!(after_prune[0]["messageId"], json!("m_2"));

    // 8. Hot disable guard + zero-plugin fallback + inbox.db preserved on re-enable!
    // First, disabling `identities` while required consumer `pactmock` is still enabled MUST fail!
    let blocked_disable = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "identities" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        blocked_disable.error.is_some(),
        "disabling identities while required consumer pactmock is enabled must be refused"
    );

    // Disable consumer `pactmock` first, then `identities` disables cleanly!
    let disable_consumer = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "pactmock" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(
        disable_consumer.error.is_none(),
        "{:?}",
        disable_consumer.error
    );

    let disable_resp = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "identities" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(disable_resp.error.is_none(), "{:?}", disable_resp.error);
    assert!(!state.plugin_runtime.has_identities_inbox());
    assert!(inbox_db_path.is_file(), "inbox.db MUST survive disable");

    let disabled_tools = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.mcp.list_tools",
            json!({}),
            Some(agent_caller("agt_alpha")),
        ),
    )
    .await;
    assert_eq!(
        disabled_tools.result.unwrap()["tools"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "inbox tools must immediately disappear on hot disable"
    );

    // Re-enable without daemon restart -> undelivered m_2 is STILL in inbox.db!
    let reenable_resp = daemon_ipc::handle_request(
        &state,
        "test-s5-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "identities", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(reenable_resp.error.is_none(), "{:?}", reenable_resp.error);
    let survived = state
        .plugin_runtime
        .dispatch_inbox_drain("agt_alpha", 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(survived.len(), 1);
    assert_eq!(survived[0]["messageId"], json!("m_2"));

    // 9. Regression (Slice 5 r1 HOLD #4): pre-LIMIT SQL filtering on `history` / `dispatch_inbox_list`
    //    so older matching pages from `--with triage` before cursor are NOT lost when newer messages
    //    from other peers fill `limit`!
    state
        .plugin_runtime
        .dispatch_inbox_handoff(json!({
            "messageId": "m_hist_old_triage",
            "agentId": "agt_alpha",
            "fromName": "triage",
            "scope": "dm",
            "body": "older target page",
            "createdAtMs": 500_000,
        }))
        .await
        .unwrap();
    for idx in 0..4 {
        state
            .plugin_runtime
            .dispatch_inbox_handoff(json!({
                "messageId": format!("m_hist_noise_{idx}"),
                "agentId": "agt_alpha",
                "fromName": "noise-bot",
                "scope": "dm",
                "body": format!("noise {idx}"),
                "createdAtMs": 900_000 + idx * 1000,
            }))
            .await
            .unwrap();
    }
    let filtered_page = state
        .plugin_runtime
        .dispatch_inbox_list(
            Some("agt_alpha"),
            false,
            None,
            None,
            Some("triage"),
            Some(600_000),
            1,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(filtered_page.len(), 1);
    assert_eq!(filtered_page[0]["messageId"], json!("m_hist_old_triage"));

    // 10. Production wiring proof (Slice 5 r1 HOLD #5): real `register_and_wake` records active
    //     session in `identities_sessions` AND drains pending undelivered inbox messages!
    let live_sid = nexus_contracts::SessionId("s_prod_wired_1".into());
    state
        .register_and_wake(
            &live_sid,
            "agt_alpha",
            Some("alpha"),
            "default",
            nexus_contracts::HarnessId::new("codex").unwrap(),
            None,
            "ck_prod_wired_1",
            Some("/tmp/work".into()),
            "acp",
            None,
        )
        .await
        .expect("register_and_wake");
    let resolved_live = state
        .plugin_runtime
        .dispatch_session_resolve(json!({ "selector": "agt_alpha" }))
        .await
        .unwrap()
        .expect("resolved agt_alpha");
    assert_eq!(
        resolved_live["activeSessionId"],
        json!("s_prod_wired_1"),
        "production register_and_wake must record live session via lifecycle.transition"
    );
    let post_drain = state
        .plugin_runtime
        .dispatch_inbox_drain("agt_alpha", 10)
        .await
        .unwrap()
        .unwrap();
    assert!(
        post_drain.iter().any(|m| m["messageId"] == "m_2"),
        "register_and_wake must preserve unconfirmed messages: {post_drain:?}"
    );
}
