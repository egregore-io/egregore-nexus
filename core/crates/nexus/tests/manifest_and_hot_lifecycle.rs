//! T-1866 Slice 3 integration tests: manifest schema v2 validation (with v1 compatibility),
//! Lens-style automatic storage interop grant derivation (`exports` ∩ `consumes`, 0.3.0 read-only
//! enforcement), daemon-resident `PluginManager`, zero-restart hot lifecycle (`enable`, `disable`,
//! `upgrade`, `remove` with and without `--purge`), volatile table clearing on boot, and
//! operator-gated `plugin.*` control IPC.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    add_plugin, validate_manifest, ExtensionPointKind, PluginDependency,
    PluginExtensionPointBinding, PluginFailMode, PluginLifecycleHooks, PluginLifecycleStateSpec,
    PluginManifest, PluginOwnedFileSpec, PluginRequires, PluginStorageAccess, PluginStorageConsume,
    PluginStorageExport, PluginStorageObjectKind, PluginStorageSpec, PluginTableRetentionMode,
    PluginTableRetentionSpec, PluginTier, PluginTransportMode, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::{DaemonStore, RetentionClass, SqlStatement};
use serde_json::json;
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
        let dir = base.join(format!("nx-s3-{short_id}"));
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

fn agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("agent1".into()),
        project: "default".into(),
        session_id: Some("s_ag1".into()),
        agent_id: Some("a_ag1".into()),
        runtime_id: Some("s_ag1".into()),
        client_key: Some("ck_ag1".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:a_ag1".into()),
        tier: Tier::Admin, // Even Admin agent MUST be denied mutating plugin.* IPC!
        device_authority: None,
    }
}

fn ipc_query(
    method: &str,
    params: serde_json::Value,
    caller: Option<DaemonIpcCaller>,
) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-s3-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn build_plugin_pkg(root: &Path, dir_name: &str, mut manifest: PluginManifest, script: &str) -> PathBuf {
    let pkg = root.join(dir_name);
    let bin_rel = PathBuf::from(&manifest.binary);
    let bin_path = pkg.join(&bin_rel);
    fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
    fs::write(&bin_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    manifest.files.insert(manifest.binary.clone(), digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn base_manifest(id: &str, version: &str, prefix: &str) -> PluginManifest {
    let mut tables = BTreeMap::new();
    tables.insert(
        format!("{prefix}events"),
        PluginTableRetentionSpec {
            retention: PluginTableRetentionMode::Days14,
            timestamp_column: Some("created_at".into()),
        },
    );
    tables.insert(
        format!("{prefix}config"),
        PluginTableRetentionSpec {
            retention: PluginTableRetentionMode::Keep,
            timestamp_column: None,
        },
    );
    PluginManifest {
        schema_version: 2,
        id: id.into(),
        package: format!("egregore-{id}"),
        version: version.into(),
        display_name: None,
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: vec![],
        binary: format!("bin/nexus-{id}"),
        state_dir: Some(id.into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: prefix.into(),
            tables,
            volatile: false,
            owned_files: vec![],
            exports: vec![],
            consumes: vec![],
        }),
        provides: vec![],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![],
        files: BTreeMap::new(),
        provider_protocol: None,
    }
}

#[test]
fn manifest_current_validation_and_legacy_compat() {
    // 1. Existing v1 JSON deserializes and validates cleanly with defaults.
    let legacy_json = json!({
        "schemaVersion": 1,
        "id": "accounts",
        "package": "nexus-accounts",
        "version": "0.1.0",
        "cliSubcommand": "accounts",
        "binary": "bin/nexus-accounts",
        "files": {
            "bin/nexus-accounts": "a".repeat(64)
        }
    });
    let legacy_case: PluginManifest = serde_json::from_value(legacy_json).unwrap();
    assert!(validate_manifest(&legacy_case).is_ok());

    // 2. Valid v2 manifest with ownedFiles=["inbox.db"], exports, consumes, provides, lifecycleStates.
    let mut m = base_manifest("identities", "0.3.0", "identities_");
    m.files
        .insert("bin/nexus-identities".into(), "b".repeat(64));
    m.storage.as_mut().unwrap().owned_files.push(PluginOwnedFileSpec {
        file: "inbox.db".into(),
        format: "sqlite_wal".into(),
        mode: "single_writer".into(),
        purpose: "persistent agent inbox".into(),
        retention: Some("delivered:14d".into()),
    });
    m.storage.as_mut().unwrap().exports.push(PluginStorageExport {
        name: "identities_directory_v1".into(),
        kind: PluginStorageObjectKind::View,
        access: PluginStorageAccess::Read,
        schema_version: 1,
        shape: json!({ "columns": ["agent_id", "name"] }),
    });
    m.storage.as_mut().unwrap().consumes.push(PluginStorageConsume {
        plugin: "core".into(),
        name: "core_shared_sessions_v1".into(),
        access: PluginStorageAccess::Read,
        min_schema_version: Some(1),
        optional: false,
    });
    m.provides.push(PluginExtensionPointBinding {
        point: ExtensionPointKind::McpTools,
        rpc: "identities.inbox_tools".into(),
        transport: PluginTransportMode::Worker,
        order: 100,
        timeout_ms: 2000,
        fail_mode: PluginFailMode::Open,
        tool_prefix: Some("inbox__".into()),
        include_body: false,
        max_body_bytes: None,
    });
    m.lifecycle_states.push(PluginLifecycleStateSpec {
        name: "identity_moved".into(),
        label: "Moved".into(),
        category: "identity".into(),
        description: Some("Identity moved to a new runtime".into()),
    });
    assert!(validate_manifest(&m).is_ok());

    // 3. Reject disallowed ownedFiles (anything other than inbox.db).
    let mut bad_owned = m.clone();
    bad_owned.storage.as_mut().unwrap().owned_files[0].file = "evil.db".into();
    assert!(validate_manifest(&bad_owned).is_err());

    // 4. Reject 14d retention without timestampColumn.
    let mut bad_ret = m.clone();
    bad_ret
        .storage
        .as_mut()
        .unwrap()
        .tables
        .get_mut("identities_events")
        .unwrap()
        .timestamp_column = None;
    assert!(validate_manifest(&bad_ret).is_err());

    // 5. Reject core lifecycle state collision.
    let mut bad_state = m.clone();
    bad_state.lifecycle_states[0].name = "running".into();
    assert!(validate_manifest(&bad_state).is_err());

    // 6. Reject unknown core shared view.
    let mut bad_core_view = m.clone();
    bad_core_view.storage.as_mut().unwrap().consumes[0].name = "agents".into();
    assert!(validate_manifest(&bad_core_view).is_err());

    // 7. Standard plugin cannot claim privileged gateway_ prefix, Privileged plugin CAN!
    let mut std_gw = base_manifest("gw-fake", "0.3.0", "gateway_");
    std_gw.files.insert("bin/nexus-gw-fake".into(), "c".repeat(64));
    assert!(validate_manifest(&std_gw).is_err());
    std_gw.tier = PluginTier::Privileged;
    assert!(validate_manifest(&std_gw).is_ok());
}

#[tokio::test]
async fn hot_lifecycle_interop_grants_upgrade_rollback_purge_and_volatile_boot() {
    let dir = TempDir::new("lifecycle");
    let nexus_home = dir.path().join("home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = dir.path().join("nexus-bin");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat.clone(), &cfg);
    let engine = state.plugin_db.as_ref().unwrap().clone();

    // Build Producer v1.0.0 exporting a table + view (with read_write declared on table to prove
    // manifest v2 accepts the field while 0.3.0 runtime enforces read-only).
    let mut prod_m = base_manifest("producer", "1.0.0", "prod_");
    prod_m.storage.as_mut().unwrap().owned_files.push(PluginOwnedFileSpec {
        file: "inbox.db".into(),
        format: "sqlite_wal".into(),
        mode: "single_writer".into(),
        purpose: "test owned file".into(),
        retention: None,
    });
    prod_m.storage.as_mut().unwrap().exports.push(PluginStorageExport {
        name: "prod_items".into(),
        kind: PluginStorageObjectKind::Table,
        access: PluginStorageAccess::ReadWrite,
        schema_version: 1,
        shape: json!({ "columns": ["id", "val"] }),
    });
    prod_m.storage.as_mut().unwrap().exports.push(PluginStorageExport {
        name: "prod_items_v1".into(),
        kind: PluginStorageObjectKind::View,
        access: PluginStorageAccess::Read,
        schema_version: 1,
        shape: json!({ "columns": ["id", "val"] }),
    });
    prod_m.provides.push(PluginExtensionPointBinding {
        point: ExtensionPointKind::SessionContext,
        rpc: "producer.context".into(),
        transport: PluginTransportMode::Oneshot,
        order: 100,
        timeout_ms: 250,
        fail_mode: PluginFailMode::Open,
        tool_prefix: None,
        include_body: false,
        max_body_bytes: None,
    });
    prod_m.lifecycle_states.push(PluginLifecycleStateSpec {
        name: "prod_ready".into(),
        label: "Producer Ready".into(),
        category: "custom".into(),
        description: None,
    });
    prod_m.lifecycle.on_enable = vec!["enable".into()];
    let prod_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-producer-1",
        prod_m,
        "#!/bin/sh\nif [ -z \"$NEXUS_PLUGIN_DB_TOKEN\" ]; then echo missing token >&2; exit 2; fi\nexit 0\n",
    );

    // Stage producer with no_enable=true (so daemon control IPC performs hot enable!)
    add_plugin(
        &nexus_home,
        prod_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();

    // Agent caller MUST be denied plugin.enable (strict local operator only!)
    let denied_agent = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "producer" }),
            Some(agent_caller()),
        ),
    )
    .await;
    assert_eq!(denied_agent.error.unwrap().code, codes::FORBIDDEN);

    // Hot-enable producer via daemon control IPC (NO daemon restart!)
    let en_prod = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "producer", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(en_prod.error.is_none(), "enable producer failed: {en_prod:?}");
    assert!(state.plugin_manager.is_enabled("producer"));
    assert_eq!(
        state
            .plugin_manager
            .bindings_for(ExtensionPointKind::SessionContext)
            .len(),
        1
    );

    // Verify custom lifecycle state is exposed via plugin.lifecycle_states IPC!
    let ls_resp = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query("plugin.lifecycle_states", json!({}), None),
    )
    .await;
    let states_arr = ls_resp.result.unwrap()["states"].as_array().unwrap().clone();
    assert!(states_arr.iter().any(|s| s["name"] == json!("prod_ready")));

    // Verify producer's 14d table was automatically registered in AppState.retention_registry!
    {
        let reg = state.retention_registry.read().unwrap();
        assert_eq!(
            reg.class_for("prod_events"),
            RetentionClass::Days14 {
                timestamp_column: "created_at".into()
            }
        );
        assert_eq!(reg.class_for("prod_config"), RetentionClass::Keep);
    }

    // Create producer's exported table, view, and owned inbox.db file using its minted token!
    let prod_tok = state.plugin_manager.db_token_for("producer").unwrap();
    engine
        .plugin_batch(
            &prod_tok,
            vec![
                SqlStatement::new("CREATE TABLE prod_items (id TEXT PRIMARY KEY, val TEXT)", vec![]),
                SqlStatement::new("INSERT INTO prod_items VALUES ('k1', 'hello-interop')", vec![]),
                SqlStatement::new(
                    "CREATE VIEW prod_items_v1 AS SELECT id, val FROM prod_items",
                    vec![],
                ),
            ],
            nexus_store::PluginBatchMode::Normal,
        )
        .await
        .unwrap();
    let owned_inbox_path = nexus_home.join("inbox.db");
    fs::write(&owned_inbox_path, b"dummy-inbox-wal").unwrap();

    // Build Consumer requesting:
    //  - read on producer.prod_items (allowed!)
    //  - read on producer.prod_items_v1 (allowed!)
    //  - read on core.core_shared_sessions_v1 (allowed!)
    //  - OPTIONAL read_write on producer.prod_items (denied in 0.3.0 and logged, but optional so enable proceeds!)
    let mut cons_m = base_manifest("consumer", "1.0.0", "cons_");
    cons_m.dependencies.push(PluginDependency {
        plugin: "producer".into(),
        min_version: Some("1.0.0".into()),
        optional: false,
    });
    cons_m.storage.as_mut().unwrap().consumes = vec![
        PluginStorageConsume {
            plugin: "producer".into(),
            name: "prod_items".into(),
            access: PluginStorageAccess::Read,
            min_schema_version: Some(1),
            optional: false,
        },
        PluginStorageConsume {
            plugin: "producer".into(),
            name: "prod_items_v1".into(),
            access: PluginStorageAccess::Read,
            min_schema_version: Some(1),
            optional: false,
        },
        PluginStorageConsume {
            plugin: "core".into(),
            name: "core_shared_sessions_v1".into(),
            access: PluginStorageAccess::Read,
            min_schema_version: Some(1),
            optional: false,
        },
        PluginStorageConsume {
            plugin: "producer".into(),
            name: "prod_items".into(),
            access: PluginStorageAccess::ReadWrite,
            min_schema_version: Some(1),
            optional: true,
        },
    ];
    let cons_pkg = build_plugin_pkg(dir.path(), "pkg-consumer-1", cons_m, "#!/bin/sh\nexit 0\n");
    add_plugin(
        &nexus_home,
        cons_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();

    let en_cons = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "consumer" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(en_cons.error.is_none(), "enable consumer failed: {en_cons:?}");

    // Consumer can READ producer's exported table & view via automatically derived grants,
    // and CANNOT write to producer's table (0.3.0 read-only enforcement)!
    let cons_tok = state.plugin_manager.db_token_for("consumer").unwrap();
    let q_tbl = engine
        .plugin_query(
            &cons_tok,
            SqlStatement::new("SELECT id, val FROM prod_items", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q_tbl.rows, vec![vec![json!("k1"), json!("hello-interop")]]);

    let q_view = engine
        .plugin_query(
            &cons_tok,
            SqlStatement::new("SELECT id, val FROM prod_items_v1", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q_view.rows, vec![vec![json!("k1"), json!("hello-interop")]]);

    assert!(engine
        .plugin_execute(
            &cons_tok,
            SqlStatement::new("INSERT INTO prod_items VALUES ('k2', 'nope')", vec![]),
        )
        .await
        .is_err());
    // Denied optional read_write grant was recorded!
    assert!(state
        .plugin_manager
        .denied_grants()
        .iter()
        .any(|d| d.consumer_plugin == "consumer"
            && d.reason == "cross_plugin_write_not_enabled_in_0.3.0"));

    // Required cross-plugin read_write consumer MUST FAIL CLOSED on enable!
    let mut bad_rw_m = base_manifest("bad-writer", "1.0.0", "badw_");
    bad_rw_m.storage.as_mut().unwrap().consumes.push(PluginStorageConsume {
        plugin: "producer".into(),
        name: "prod_items".into(),
        access: PluginStorageAccess::ReadWrite,
        min_schema_version: Some(1),
        optional: false,
    });
    let bad_rw_pkg = build_plugin_pkg(dir.path(), "pkg-bad-rw", bad_rw_m, "#!/bin/sh\nexit 0\n");
    add_plugin(&nexus_home, bad_rw_pkg.to_str().unwrap(), None, true, true, &nexus_bin)
        .await
        .unwrap();
    let bad_rw_en = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "bad-writer" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(bad_rw_en.error.is_some());
    assert!(!state.plugin_manager.is_enabled("bad-writer"));

    // Cannot disable producer while dependent consumer is still enabled!
    let dis_blocked = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "producer" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert_eq!(dis_blocked.error.unwrap().code, codes::CONFLICT);

    // Hot upgrade producer: first test FAILED onUpgrade (attempting tier change) ->
    // previous v1.0.0 stays active and live DB policy rolls back!
    let mut prod_bad_up = base_manifest("producer", "2.0.0", "prod_");
    prod_bad_up.tier = PluginTier::Privileged;
    prod_bad_up.storage.as_mut().unwrap().exports = vec![
        PluginStorageExport {
            name: "prod_items".into(),
            kind: PluginStorageObjectKind::Table,
            access: PluginStorageAccess::ReadWrite,
            schema_version: 1,
            shape: json!({}),
        },
        PluginStorageExport {
            name: "prod_items_v1".into(),
            kind: PluginStorageObjectKind::View,
            access: PluginStorageAccess::Read,
            schema_version: 1,
            shape: json!({}),
        },
    ];
    prod_bad_up.lifecycle.on_upgrade = vec!["fail".into()];
    let bad_up_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-producer-bad2",
        prod_bad_up.clone(),
        "#!/bin/sh\nexit 9\n",
    );
    let up_fail = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.upgrade",
            json!({ "pluginId": "producer", "source": bad_up_pkg.to_str().unwrap() }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(up_fail.error.is_some());
    // Previous v1.0.0 is STILL enabled and its lifecycle state is STILL live!
    assert!(state.plugin_manager.is_enabled("producer"));
    assert!(state
        .plugin_manager
        .lifecycle_states()
        .iter()
        .any(|s| s.name == "prod_ready"));

    // Successful hot upgrade to v2.0.0 (NO daemon restart!)
    let mut prod_good_up = base_manifest("producer", "2.0.0", "prod_");
    prod_good_up.storage.as_mut().unwrap().exports = vec![
        PluginStorageExport {
            name: "prod_items".into(),
            kind: PluginStorageObjectKind::Table,
            access: PluginStorageAccess::ReadWrite,
            schema_version: 1,
            shape: json!({}),
        },
        PluginStorageExport {
            name: "prod_items_v1".into(),
            kind: PluginStorageObjectKind::View,
            access: PluginStorageAccess::Read,
            schema_version: 1,
            shape: json!({}),
        },
    ];
    prod_good_up.lifecycle.on_upgrade = vec!["migrate".into()];
    prod_good_up.lifecycle_states.push(PluginLifecycleStateSpec {
        name: "prod_v2".into(),
        label: "Producer V2".into(),
        category: "custom".into(),
        description: None,
    });
    let good_up_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-producer-good2",
        prod_good_up,
        "#!/bin/sh\nif [ \"$NEXUS_PLUGIN_OLD_VERSION\" != \"1.0.0\" ] || [ \"$NEXUS_PLUGIN_NEW_VERSION\" != \"2.0.0\" ]; then exit 3; fi\nexit 0\n",
    );
    let up_ok = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.upgrade",
            json!({ "pluginId": "producer", "source": good_up_pkg.to_str().unwrap() }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(up_ok.error.is_none(), "upgrade failed: {up_ok:?}");
    assert!(state
        .plugin_manager
        .lifecycle_states()
        .iter()
        .any(|s| s.name == "prod_v2"));

    // Disable consumer -> its token is immediately revoked!
    let dis_cons = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "consumer" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(dis_cons.error.is_none());
    assert!(engine
        .plugin_query(&cons_tok, SqlStatement::new("SELECT 1", vec![]), None)
        .await
        .is_err());

    // Regression (r2 HOLD #2): a failed `onUpgrade` that attempts to escalate `tier`
    // (`Standard` -> `Privileged`) MUST roll back the live DB policy (`tier` + `in_migration_hook`)
    // so the still-running v2.0.0 keeps `Standard` tier and `prod_` prefix!
    let marker_file = dir.path().join("upgrade-hook-ran.flag");
    let mut prod_bad_tier_up = base_manifest("producer", "3.0.0", "prod_");
    prod_bad_tier_up.tier = PluginTier::Privileged;
    prod_bad_tier_up.lifecycle.on_upgrade = vec!["fail-after-mutate".into()];
    let bad_tier_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-producer-bad3",
        prod_bad_tier_up,
        &format!("#!/bin/sh\ntouch \"{}\"\nexit 9\n", marker_file.display()),
    );
    let up_tier_fail = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.upgrade",
            json!({ "pluginId": "producer", "source": bad_tier_pkg.to_str().unwrap() }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(up_tier_fail.error.is_some());
    assert!(
        marker_file.exists(),
        "onUpgrade hook must actually have run (after live policy mutation) before failing"
    );
    let rolled_back_pol = engine
        .authenticate(&prod_tok)
        .expect("producer token must remain active after failed upgrade");
    assert_eq!(
        rolled_back_pol.tier,
        nexus_store::PluginStorageTier::Standard,
        "failed upgrade must roll back live DB policy tier from Privileged to Standard"
    );
    assert_eq!(rolled_back_pol.prefix, "prod_");
    assert!(!rolled_back_pol.in_migration_hook);
    let old_prefix_ok = engine
        .plugin_query(
            &prod_tok,
            SqlStatement::new("SELECT val FROM prod_items WHERE id = 'k1'", vec![]),
            None,
        )
        .await;
    assert!(
        old_prefix_ok.is_ok(),
        "failed upgrade must keep live DB policy working on old prefix 'prod_': {old_prefix_ok:?}"
    );

    // Remove producer WITHOUT --purge -> tables AND owned inbox.db MUST SURVIVE!
    let rm_keep = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.remove",
            json!({ "pluginId": "producer", "purge": false }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(rm_keep.error.is_none());
    assert!(owned_inbox_path.exists(), "non-purge remove must preserve ownedFiles");
    let mut chk = daemon
        .identity()
        .conn
        .query("SELECT val FROM prod_items WHERE id = 'k1'", ())
        .await
        .unwrap();
    assert_eq!(
        chk.next().await.unwrap().unwrap().get::<String>(0).unwrap(),
        "hello-interop"
    );
    drop(chk);

    // Re-add + enable producer, then remove WITH --purge -> tables AND owned inbox.db DROPPED!
    add_plugin(
        &nexus_home,
        prod_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    let rm_purge = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.remove",
            json!({ "pluginId": "producer", "purge": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(rm_purge.error.is_none());
    assert!(
        !owned_inbox_path.exists(),
        "--purge must remove plugin ownedFiles"
    );
    let mut chk_gone = daemon
        .identity()
        .conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='prod_items'",
            (),
        )
        .await
        .unwrap();
    assert!(
        chk_gone.next().await.unwrap().is_none(),
        "--purge must drop plugin prefixed tables"
    );

    // Boot reconcile clears `volatile: true` plugin tables while preserving schema!
    let mut vol_m = base_manifest("ephemeral", "1.0.0", "ephm_");
    vol_m.storage.as_mut().unwrap().volatile = true;
    let vol_pkg = build_plugin_pkg(dir.path(), "pkg-vol", vol_m, "#!/bin/sh\nexit 0\n");
    add_plugin(&nexus_home, vol_pkg.to_str().unwrap(), None, true, true, &nexus_bin)
        .await
        .unwrap();
    state
        .plugin_manager
        .enable_plugin("ephemeral", true, &nexus_bin)
        .await
        .unwrap();
    let vol_tok = state.plugin_manager.db_token_for("ephemeral").unwrap();
    engine
        .plugin_batch(
            &vol_tok,
            vec![
                SqlStatement::new("CREATE TABLE ephm_cache (id INT PRIMARY KEY)", vec![]),
                SqlStatement::new("INSERT INTO ephm_cache VALUES (1), (2), (3)", vec![]),
            ],
            nexus_store::PluginBatchMode::Normal,
        )
        .await
        .unwrap();

    // Simulate a real daemon reboot (fresh PluginManager with empty live snapshot) via
    // boot_reconcile() -> 3 volatile rows cleared, schema intact, fresh boot-scoped token minted!
    let rebooted_pm = nexus::daemon::plugin_manager::PluginManager::new(
        nexus_home.clone(),
        Some(engine.clone()),
        state.retention_registry.clone(),
    );
    let boot_rep = rebooted_pm.boot_reconcile().await.unwrap();
    assert_eq!(boot_rep.cleared_volatile_rows, 3);
    assert!(boot_rep.loaded_plugins.contains(&"ephemeral".to_string()));
    let new_vol_tok = rebooted_pm.db_token_for("ephemeral").unwrap();
    assert_ne!(new_vol_tok, vol_tok, "reboot must mint a fresh boot-scoped token");
    let q_after_boot = engine
        .plugin_query(
            &new_vol_tok,
            SqlStatement::new("SELECT count(*) FROM ephm_cache", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q_after_boot.rows, vec![vec![json!(0)]]);

    // Two-phase boot: boot_reconcile_without_migrations() clears stale volatile rows once; a
    // subsequent boot_reconcile() must preserve live volatile rows written after activation.
    engine
        .plugin_batch(
            &new_vol_tok,
            vec![SqlStatement::new(
                "INSERT INTO ephm_cache VALUES (10), (11)",
                vec![],
            )],
            nexus_store::PluginBatchMode::Normal,
        )
        .await
        .unwrap();
    let two_phase_pm = nexus::daemon::plugin_manager::PluginManager::new(
        nexus_home.clone(),
        Some(engine.clone()),
        state.retention_registry.clone(),
    );
    let pre_rep = two_phase_pm
        .boot_reconcile_without_migrations()
        .await
        .unwrap();
    assert_eq!(pre_rep.cleared_volatile_rows, 2);
    let pre_ipc_tok = two_phase_pm.db_token_for("ephemeral").unwrap();
    engine
        .plugin_batch(
            &pre_ipc_tok,
            vec![SqlStatement::new(
                "INSERT INTO ephm_cache VALUES (99)",
                vec![],
            )],
            nexus_store::PluginBatchMode::Normal,
        )
        .await
        .unwrap();
    let post_rep = two_phase_pm.boot_reconcile().await.unwrap();
    assert_eq!(
        post_rep.cleared_volatile_rows, 0,
        "second boot_reconcile() pass must not wipe volatile rows written after pre-IPC activation"
    );
    let post_ipc_tok = two_phase_pm.db_token_for("ephemeral").unwrap();
    let q_after_two_phase = engine
        .plugin_query(
            &post_ipc_tok,
            SqlStatement::new("SELECT count(*) FROM ephm_cache", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q_after_two_phase.rows, vec![vec![json!(1)]]);

    // Transient first-pass volatile clear failure must defer activation so the second pass
    // retries clearing stale rows before exposing the plugin.
    engine
        .plugin_batch(
            &post_ipc_tok,
            vec![SqlStatement::new(
                "INSERT INTO ephm_cache VALUES (200)",
                vec![],
            )],
            nexus_store::PluginBatchMode::Normal,
        )
        .await
        .unwrap();
    let fail_clear_conn = daemon.identity().conn.clone();
    fail_clear_conn
        .execute_batch(
            "CREATE TRIGGER fail_ephm_clear BEFORE DELETE ON ephm_cache \
             BEGIN SELECT RAISE(ABORT, 'transient_clear_fail'); END;",
        )
        .await
        .unwrap();
    let retry_pm = nexus::daemon::plugin_manager::PluginManager::new(
        nexus_home.clone(),
        Some(engine.clone()),
        state.retention_registry.clone(),
    );
    let deferred_rep = retry_pm.boot_reconcile_without_migrations().await.unwrap();
    assert!(
        retry_pm.db_token_for("ephemeral").is_none(),
        "plugin must stay deferred when volatile clear fails"
    );
    assert!(
        deferred_rep
            .skipped_plugins
            .iter()
            .any(|(id, _)| id == "ephemeral"),
        "skipped_plugins must report deferred volatile clear: {deferred_rep:?}"
    );
    fail_clear_conn
        .execute_batch("DROP TRIGGER fail_ephm_clear;")
        .await
        .unwrap();
    let retried_rep = retry_pm.boot_reconcile().await.unwrap();
    assert_eq!(
        retried_rep.cleared_volatile_rows, 2,
        "second pass must retry clearing stale rows before activating"
    );
    let retried_tok = retry_pm.db_token_for("ephemeral").unwrap();
    let q_after_retry = engine
        .plugin_query(
            &retried_tok,
            SqlStatement::new("SELECT count(*) FROM ephm_cache", vec![]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(q_after_retry.rows, vec![vec![json!(0)]]);

    // plugin.list returns full live status cleanly!
    let list_resp = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query("plugin.list", json!({}), Some(local_operator_caller())),
    )
    .await;
    assert!(list_resp.error.is_none());
    let listed: HashSet<String> = list_resp.result.unwrap()["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["record"]["id"].as_str().unwrap().to_string())
        .collect();
    assert!(listed.contains("ephemeral"));
    assert!(listed.contains("consumer"));
}

#[tokio::test]
async fn legacy_to_current_upgrade_and_boot_reconcile_auto_migrate_unmigrated_plugins() {
    let dir = TempDir::new("v1v2");
    let nexus_home = dir.path().join("home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = dir.path().join("nexus-bin");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat.clone(), &cfg);
    let engine = state.plugin_db.as_ref().unwrap().clone();

    // 1. Pre-enabled unmigrated v2 plugin on disk (simulating bundled/offline enable before boot):
    //    `boot_reconcile_without_migrations` activates it without running IPC hooks, then
    //    `boot_reconcile` (post-IPC) detects 0 tables under `mig_` and runs `onEnable` in
    //    migration mode with `NEXUS_PLUGIN_DB_TOKEN`!
    let boot_marker = dir.path().join("boot-mig-ran.flag");
    let mut boot_m = base_manifest("bootmig", "1.0.0", "mig_");
    boot_m.storage.as_mut().unwrap().consumes.push(PluginStorageConsume {
        plugin: "core".into(),
        name: "core_shared_sessions_v1".into(),
        access: PluginStorageAccess::Read,
        min_schema_version: Some(1),
        optional: false,
    });
    boot_m.lifecycle.on_enable = vec!["on-enable".into()];
    boot_m.lifecycle.on_upgrade = vec!["on-upgrade".into()];
    let boot_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-bootmig",
        boot_m,
        &format!(
            "#!/bin/sh\nif [ -z \"$NEXUS_PLUGIN_DB_TOKEN\" ]; then echo missing token >&2; exit 2; fi\ntouch \"{}\"\nexit 0\n",
            boot_marker.display()
        ),
    );
    // Stage offline and mark enabled in registry (without running daemon IPC yet):
    add_plugin(
        &nexus_home,
        boot_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    {
        let reg_path = nexus_home.join("plugins/registry.json");
        let mut reg_json: serde_json::Value =
            serde_json::from_slice(&fs::read(&reg_path).unwrap()).unwrap();
        reg_json["plugins"]["bootmig"]["state"] = json!("enabled");
        fs::write(&reg_path, serde_json::to_vec_pretty(&reg_json).unwrap()).unwrap();
    }

    // Pre-IPC boot reconcile MUST DEFER unmigrated storage plugins completely (never exposing
    // capabilities or leaving live tokens before post-IPC migration runs)!
    let pre_rep = state
        .plugin_manager
        .boot_reconcile_without_migrations()
        .await
        .unwrap();
    assert!(!pre_rep.loaded_plugins.contains(&"bootmig".to_string()));
    assert!(!state.plugin_manager.is_enabled("bootmig"));
    assert!(state.plugin_manager.db_token_for("bootmig").is_none());
    assert!(pre_rep.migrated_plugins.is_empty());
    assert!(!boot_marker.exists());

    // Simulate a prior crash after DDL batch 1 (empty `mig_state` table exists in `nexus.db`,
    // but durable migration completion marker was NEVER stamped!). Post-IPC `boot_reconcile()`
    // MUST still run `onEnable` rather than silently skipping because of the empty table!
    engine
        .core_write_batch(vec![SqlStatement::new(
            "CREATE TABLE mig_state (id TEXT PRIMARY KEY)",
            vec![],
        )])
        .await
        .unwrap();
    assert!(engine
        .plugin_migration_completed("bootmig")
        .await
        .unwrap()
        .is_none());

    let post_rep = state.plugin_manager.boot_reconcile().await.unwrap();
    assert!(post_rep.loaded_plugins.contains(&"bootmig".to_string()));
    assert!(post_rep.migrated_plugins.contains(&"bootmig".to_string()));
    assert!(state.plugin_manager.is_enabled("bootmig"));
    assert!(
        boot_marker.exists(),
        "post-IPC boot_reconcile must run onEnable even if empty prefixed tables exist from a prior crash"
    );
    assert_eq!(
        engine
            .plugin_migration_completed("bootmig")
            .await
            .unwrap()
            .as_deref(),
        Some("1.0.0")
    );

    // Once the durable migration completion marker is stamped, subsequent `boot_reconcile()`
    // does NOT re-run `onEnable`!
    fs::remove_file(&boot_marker).unwrap();
    let second_rep = state.plugin_manager.boot_reconcile().await.unwrap();
    assert!(
        second_rep.migrated_plugins.is_empty(),
        "boot_reconcile must not re-run migration once durable completion marker is stamped"
    );
    assert!(!boot_marker.exists());

    // Offline package upgrade must run before exposing the new storage views.
    engine.mark_plugin_migration_completed("bootmig", "0.9.0").await.unwrap();
    let deferred = state.plugin_manager.boot_reconcile_without_migrations().await.unwrap();
    assert!(!deferred.loaded_plugins.contains(&"bootmig".to_string()));
    assert!(!boot_marker.exists());
    let upgraded = state.plugin_manager.boot_reconcile().await.unwrap();
    assert!(upgraded.migrated_plugins.contains(&"bootmig".to_string()));
    assert!(boot_marker.exists());
    assert_eq!(engine.plugin_migration_completed("bootmig").await.unwrap().as_deref(), Some("1.0.0"));
    fs::remove_file(&boot_marker).unwrap();

    // And if the marker is cleared while the plugin is already active in-memory, explicit
    // `plugin.enable` heals it instead of returning an early no-op!
    engine
        .clear_plugin_migration_completed("bootmig")
        .await
        .unwrap();
    let heal_en = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "bootmig", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(heal_en.error.is_none(), "heal enable failed: {heal_en:?}");
    assert!(
        boot_marker.exists(),
        "plugin.enable on already-enabled plugin missing completion marker must run onEnable"
    );
    assert_eq!(
        engine
            .plugin_migration_completed("bootmig")
            .await
            .unwrap()
            .as_deref(),
        Some("1.0.0")
    );

    // 2. Hot v1 (no storage) -> v2 (with storage) upgrade via `plugin.upgrade` mints a new DB
    //    token and runs `onUpgrade` in migration mode with zero daemon restart!
    let mut legacy_m = base_manifest("v1up", "0.1.0", "unused_");
    legacy_m.schema_version = 1;
    legacy_m.storage = None;
    let legacy_pkg = build_plugin_pkg(dir.path(), "pkg-v1up-1", legacy_m, "#!/bin/sh\nexit 0\n");
    add_plugin(
        &nexus_home,
        legacy_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    assert!(daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.enable",
            json!({ "pluginId": "v1up", "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await
    .error
    .is_none());
    assert!(state.plugin_manager.db_token_for("v1up").is_none());

    let up_marker = dir.path().join("v1-to-v2-upgrade.flag");
    let mut current_m = base_manifest("v1up", "0.3.0", "v1up_");
    current_m.lifecycle.on_upgrade = vec!["on-upgrade".into()];
    let current_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-v1up-2",
        current_m,
        &format!(
            "#!/bin/sh\nif [ -z \"$NEXUS_PLUGIN_DB_TOKEN\" ]; then echo missing token >&2; exit 2; fi\ntouch \"{}\"\nexit 0\n",
            up_marker.display()
        ),
    );
    let up_resp = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.upgrade",
            json!({ "pluginId": "v1up", "source": current_pkg.to_str().unwrap(), "yes": true }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(up_resp.error.is_none(), "v1->v2 upgrade failed: {up_resp:?}");
    assert!(up_marker.exists(), "v1->v2 upgrade must run onUpgrade with minted DB token");
    let current_tok = state
        .plugin_manager
        .db_token_for("v1up")
        .expect("v1->v2 upgrade must expose newly minted DB token");
    engine
        .plugin_execute(
            &current_tok,
            SqlStatement::new("CREATE TABLE v1up_data (k TEXT PRIMARY KEY)", vec![]),
        )
        .await
        .expect("newly upgraded v2 plugin must write to its declared prefix");
}

#[tokio::test]
async fn boot_migration_timeout_and_hook_failure_fence_fail_closed() {
    let dir = TempDir::new("boot-fence");
    let nexus_home = dir.path().join("nexus-home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = dir.path().join("fake-nexus");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat.clone(), &cfg);

    // 1. Barrier timeout path: arm the boot migration barrier with a short 120ms wait timeout
    //    and leave it unsettled. Every launch / dispatch caller MUST fail closed rather than
    //    discarding `false` and falling through to legacy paths!
    state.plugin_manager.arm_boot_migration_barrier();
    state
        .plugin_manager
        .set_boot_migration_wait_timeout(std::time::Duration::from_millis(120));

    let launch_timeout_err = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_timeout",
        Some("s_timeout"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect_err("resolve_launch_account_with_runtime must fail closed on boot barrier timeout");
    assert!(
        launch_timeout_err.to_string().contains("still pending"),
        "unexpected launch timeout error: {launch_timeout_err}"
    );

    let creds_timeout = state
        .plugin_runtime
        .dispatch_session_credentials(json!({"agentId": "a_timeout", "harness": "claude"}))
        .await
        .expect_err("dispatch_session_credentials must fail closed on timeout");
    assert!(creds_timeout.message.contains("still pending"));

    let proxy_timeout = state
        .plugin_runtime
        .dispatch_proxy_request(json!({"agentId": "a_timeout"}))
        .await
        .expect_err("dispatch_proxy_request must fail closed on timeout");
    assert!(proxy_timeout.message.contains("still pending"));

    let auth_timeout = state
        .plugin_runtime
        .dispatch_auth_claims(json!({"agentId": "a_timeout"}))
        .await
        .expect_err("dispatch_auth_claims must fail closed on timeout");
    assert!(auth_timeout.message.contains("still pending"));

    let resolve_timeout = state
        .plugin_runtime
        .dispatch_session_resolve(json!({"selector": "a_timeout"}))
        .await
        .expect_err("dispatch_session_resolve must fail closed on timeout");
    assert!(resolve_timeout.message.contains("still pending"));

    let mcp_timeout = state
        .plugin_runtime
        .list_granted_mcp_tools(Some("a_timeout"), true)
        .await
        .expect_err("list_granted_mcp_tools must fail closed on timeout");
    assert!(mcp_timeout.message.contains("still pending"));

    let ensure_timeout = state
        .plugin_manager
        .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
        .await
        .expect_err("ensure_boot_migrations_ready must fail closed on timeout");
    assert!(ensure_timeout.message.contains("still pending"));

    // 2. Failed boot-migration hook path: install an enabled fail-closed storage plugin whose
    //    `onEnable` migration hook exits non-zero. Even AFTER `boot_reconcile()` finishes and
    //    releases the barrier, fail-closed points MUST remain fenced (NEVER fall through to
    //    legacy host defaults!), while open points stay unblocked and explicit `plugin.disable`
    //    lifts the fence cleanly.
    let mut fc_manifest = base_manifest("fcmig", "1.0.0", "fcmig_");
    fc_manifest.lifecycle.on_enable = vec!["on-enable".into()];
    fc_manifest.provides = vec![
        PluginExtensionPointBinding {
            point: ExtensionPointKind::SessionCredentials,
            rpc: "fcmig.session_credentials".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 500,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        },
        PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "fcmig.proxy_request".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 500,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        },
        PluginExtensionPointBinding {
            point: ExtensionPointKind::LifecycleTransition,
            rpc: "fcmig.lifecycle".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 500,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        },
    ];
    let fc_pkg = build_plugin_pkg(
        dir.path(),
        "pkg-fcmig",
        fc_manifest,
        "#!/bin/sh\necho \"simulated boot migration failure tok=$NEXUS_PLUGIN_DB_TOKEN Authorization: Bearer sk-ant-oat01-leaked999999999 {\\\"accessToken\\\":\\\"oauth-secret-xyz\\\"}\" >&2\nexit 42\n",
    );
    add_plugin(
        &nexus_home,
        fc_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    {
        let reg_path = nexus_home.join("plugins/registry.json");
        let mut reg_json: serde_json::Value =
            serde_json::from_slice(&fs::read(&reg_path).unwrap()).unwrap();
        reg_json["plugins"]["fcmig"]["state"] = json!("enabled");
        fs::write(&reg_path, serde_json::to_vec_pretty(&reg_json).unwrap()).unwrap();
    }

    let rep = state.plugin_manager.boot_reconcile().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();
    assert!(!state.plugin_manager.is_enabled("fcmig"));
    assert!(
        rep.skipped_plugins.iter().any(|(id, _)| id == "fcmig"),
        "failed migration hook must record plugin in skipped_plugins: {rep:?}"
    );
    let failed = state.plugin_manager.failed_boot_plugins();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].plugin_id, "fcmig");
    assert!(
        failed[0].reason.contains("simulated boot migration failure"),
        "failed lifecycle hook must surface captured stderr detail in FailedBootPlugin.reason: {:?}",
        failed[0].reason
    );
    assert!(
        failed[0].reason.contains("[REDACTED]"),
        "failed lifecycle hook must redact secret material before logging/returning: {:?}",
        failed[0].reason
    );
    assert!(
        !failed[0].reason.contains("nx_plg_")
            && !failed[0].reason.contains("sk-ant-oat01")
            && !failed[0].reason.contains("oauth-secret-xyz"),
        "failed lifecycle hook leaked secret/token material into FailedBootPlugin.reason: {:?}",
        failed[0].reason
    );
    assert!(failed[0]
        .fail_closed_points
        .contains(&ExtensionPointKind::SessionCredentials));
    assert!(failed[0]
        .fail_closed_points
        .contains(&ExtensionPointKind::ProxyRequest));
    assert!(!failed[0]
        .fail_closed_points
        .contains(&ExtensionPointKind::LifecycleTransition));

    // Even with the barrier settled and `has_enabled_point(SessionCredentials) == false`,
    // launch account resolution and fail-closed dispatches MUST fail closed (never legacy!).
    assert!(!state
        .plugin_runtime
        .has_enabled_point(ExtensionPointKind::SessionCredentials));
    let launch_fc_err = nexus::daemon::account_launch::resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_fc",
        Some("s_fc"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect_err("failed boot migration on fail-closed session.credentials must block launch");
    assert!(
        launch_fc_err
            .to_string()
            .contains("fail-closed plugin 'fcmig' failed boot activation/migration"),
        "unexpected fail-closed launch error: {launch_fc_err}"
    );

    let proxy_fc_err = state
        .plugin_runtime
        .dispatch_proxy_request(json!({"agentId": "a_fc"}))
        .await
        .expect_err("failed boot migration on fail-closed proxy.request must fail closed");
    assert!(proxy_fc_err
        .message
        .contains("fail-closed plugin 'fcmig' failed boot activation/migration"));

    // Open extension points on the same failed plugin do NOT fail closed.
    let open_res = state
        .plugin_runtime
        .dispatch_lifecycle_transition(json!({"sessionId": "s_fc", "state": "stopped"}))
        .await
        .expect("fail-open lifecycle.transition must not be fenced");
    assert_eq!(open_res, 0);

    // Operator explicitly disabling the broken plugin lifts the fail-closed fence cleanly!
    let dis = daemon_ipc::handle_request(
        &state,
        "test-s3-tok",
        ipc_query(
            "plugin.disable",
            json!({ "pluginId": "fcmig" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert!(dis.error.is_none(), "disable failed: {dis:?}");
    assert!(state.plugin_manager.failed_boot_plugins().is_empty());
    let after_disable = state
        .plugin_runtime
        .dispatch_session_credentials(json!({"agentId": "a_fc", "harness": "claude"}))
        .await
        .expect("after explicit disable, zero-plugin session.credentials must succeed");
    assert!(after_disable.env_overrides.is_empty());
}
