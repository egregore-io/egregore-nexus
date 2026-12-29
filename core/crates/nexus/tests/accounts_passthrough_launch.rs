//! Launch pass-through and fail-closed tests for the accounts plugin.
//!
//! Verifies that:
//! 1. An unattached launch passes through to the harness's native sign-in when `accounts`
//!    failed boot activation (e.g. unreachable OS keyring) or has zero configured accounts.
//! 2. An attached launch (core `account_bindings` or plugin `accounts_bindings`) fails closed
//!    with a clear reason and never falls back to host login when `accounts` or its vault fails.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    add_plugin, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginStorageSpec,
    PluginTableRetentionMode, PluginTableRetentionSpec, PluginTier, PluginTransportMode,
    PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::account_launch::resolve_launch_account_with_runtime;
use nexus::daemon::app::AppState;
use nexus_common::Config;
use nexus_store::DaemonStore;
use serde_json::json;
use sha2::{Digest, Sha256};

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let base = {
            let tmp = std::env::temp_dir();
            if tmp.as_os_str().len() > 30 && Path::new("/tmp").is_dir() {
                PathBuf::from("/tmp")
            } else {
                tmp
            }
        };
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("nx-acct-pt-{short_id}"));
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

fn build_accounts_plugin_pkg(
    dir: &Path,
    tag: &str,
    on_enable: Vec<String>,
    script: &str,
) -> PathBuf {
    let pkg = dir.join(tag);
    fs::create_dir_all(&pkg).unwrap();
    let mut tables = BTreeMap::new();
    tables.insert(
        "accounts_items".into(),
        PluginTableRetentionSpec {
            retention: PluginTableRetentionMode::Keep,
            timestamp_column: None,
        },
    );
    tables.insert(
        "accounts_bindings".into(),
        PluginTableRetentionSpec {
            retention: PluginTableRetentionMode::Keep,
            timestamp_column: None,
        },
    );
    let mut manifest = PluginManifest {
        schema_version: 2,
        id: "accounts".into(),
        package: "nexus-accounts".into(),
        version: "0.3.2".into(),
        display_name: Some("Accounts".into()),
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: Some("accounts".into()),
        commands: vec![],
        binary: "bin/nexus-accounts".into(),
        state_dir: Some("accounts".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "accounts_".into(),
            tables,
            volatile: false,
            owned_files: vec![],
            exports: vec![],
            consumes: vec![],
        }),
        provides: vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::SessionCredentials,
            rpc: "accounts.session_credentials".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 1000,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        }],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks {
            on_enable,
            ..Default::default()
        },
        capabilities: vec!["accounts.provider".into()],
        files: BTreeMap::new(),
        provider_protocol: None,
    };
    let bin_path = pkg.join(&manifest.binary);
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

async fn make_state(nexus_home: &Path) -> (Arc<AppState>, Arc<nexus_store::Store>) {
    let db_path = nexus_home.join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = Arc::new(AppState::wire(compat.clone(), &cfg));
    (state, compat)
}

async fn insert_core_account_binding(
    store: &nexus_store::Store,
    agent_id: &str,
    harness: &str,
    account_id: &str,
) {
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings (
                agent_id, harness, account_id, provider_id, profile_mode,
                env_overrides_json, env_unset_json, expected_handle, status,
                attachments_version, updated_at_iso, signed_by, signature, updated_at
            ) VALUES (?1, ?2, ?3, 'accounts', 'isolated', '{}', '[]', NULL, 'active', 1, '2026-01-01T00:00:00Z', 'operator', 'sig', 1767225600)",
            [agent_id, harness, account_id],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn failed_accounts_on_enable_passes_through_unattached_and_fails_closed_attached() {
    let dir = TempDir::new();
    let nexus_home = dir.path().join("nexus");
    fs::create_dir_all(&nexus_home).unwrap();
    let nexus_bin = dir.path().join("nexus-stub");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let (state, compat) = make_state(&nexus_home).await;
    let failing_script = "#!/bin/sh\necho 'error: crypto error: system keyring lookup failed (no Secret Service)' >&2\nexit 1\n";
    let pkg = build_accounts_plugin_pkg(
        dir.path(),
        "pkg-accounts-fail",
        vec!["on-enable".into()],
        failing_script,
    );
    add_plugin(
        &nexus_home,
        pkg.to_str().unwrap(),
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
        reg_json["plugins"]["accounts"]["state"] = json!("enabled");
        fs::write(&reg_path, serde_json::to_vec_pretty(&reg_json).unwrap()).unwrap();
    }

    state.plugin_manager.boot_reconcile().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();
    assert_eq!(state.plugin_manager.failed_boot_plugins().len(), 1);

    // 1) Zero attached accounts: launch MUST pass through to native harness sign-in
    //    and record the degraded-accounts notice exactly once across repeated launches.
    let resolved = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_unattached",
        Some("s_unattached"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("unattached launch must pass through when accounts on-enable failed");
    assert!(resolved.account_ref.is_none());
    assert!(resolved.env_overrides.is_empty());
    assert_eq!(state.plugin_runtime.degraded_passthrough_notice_count(), 1);

    let resolved_second = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_unattached_2",
        Some("s_unattached_2"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("second unattached launch must also pass through");
    assert!(resolved_second.account_ref.is_none());
    assert_eq!(
        state.plugin_runtime.degraded_passthrough_notice_count(),
        1,
        "degraded pass-through notice must be emitted once, not repeated per launch"
    );

    // 2) Core account_bindings attached: launch MUST fail closed with clear reason.
    insert_core_account_binding(&compat, "a_bound_core", "claude", "acc_core_01").await;
    let core_err = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_bound_core",
        Some("s_bound_core"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect_err("attached core account must fail closed when accounts on-enable failed");
    assert!(
        core_err
            .to_string()
            .contains("fail-closed plugin 'accounts' failed boot activation/migration"),
        "unexpected error: {core_err}"
    );

    // 3) Plugin accounts_bindings attached: launch MUST also fail closed.
    compat
        .conn
        .execute(
            "CREATE TABLE IF NOT EXISTS accounts_bindings (
                agent_id TEXT NOT NULL,
                harness TEXT NOT NULL,
                account_id TEXT NOT NULL,
                mode TEXT NOT NULL DEFAULT 'launch',
                updated_at TEXT NOT NULL
            )",
            (),
        )
        .await
        .unwrap();
    compat
        .conn
        .execute(
            "INSERT INTO accounts_bindings (agent_id, harness, account_id, mode, updated_at)
             VALUES ('a_bound_plugin', 'claude', 'acc_plugin_01', 'launch', '2026-01-01T00:00:00Z')",
            (),
        )
        .await
        .unwrap();
    let plugin_err = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_bound_plugin",
        Some("s_bound_plugin"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect_err("attached plugin account must fail closed when accounts on-enable failed");
    assert!(
        plugin_err
            .to_string()
            .contains("fail-closed plugin 'accounts' failed boot activation/migration"),
        "unexpected error: {plugin_err}"
    );
}

#[tokio::test]
async fn healthy_accounts_passthrough_and_unreachable_vault_fail_closed() {
    let dir = TempDir::new();
    let nexus_home = dir.path().join("nexus");
    fs::create_dir_all(&nexus_home).unwrap();
    let nexus_bin = dir.path().join("nexus-stub");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let (state, compat) = make_state(&nexus_home).await;
    // Worker script: returns passthrough for a_unattached, and keyring error for a_vault_bound.
    let worker_script = r#"#!/bin/sh
if [ "$1" = "--plugin-worker" ]; then
  while IFS= read -r line; do
    id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([^,}]*\).*/\1/p')
    case "$line" in
      *a_vault_bound*)
        printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"crypto error: system keyring lookup failed (no Secret Service)"}}\n' "$id"
        ;;
      *)
        printf '{"jsonrpc":"2.0","id":%s,"result":{"passthrough":true,"envSet":{},"envOverrides":{},"envUnset":[]}}\n' "$id"
        ;;
    esac
  done
  exit 0
fi
echo '{"ok":true}'
"#;
    let pkg = build_accounts_plugin_pkg(
        dir.path(),
        "pkg-accounts-ok",
        vec!["on-enable".into()],
        worker_script,
    );
    add_plugin(
        &nexus_home,
        pkg.to_str().unwrap(),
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
        reg_json["plugins"]["accounts"]["state"] = json!("enabled");
        fs::write(&reg_path, serde_json::to_vec_pretty(&reg_json).unwrap()).unwrap();
    }

    state.plugin_manager.boot_reconcile().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();
    assert!(state.plugin_manager.failed_boot_plugins().is_empty());

    // 1) Unattached agent with zero accounts passes through cleanly.
    let resolved = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_unattached",
        Some("s_unattached"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect("zero-account passthrough must succeed");
    assert!(resolved.account_ref.is_none());
    assert!(resolved.env_overrides.is_empty());

    // 2) Attached vault account with unreachable keyring MUST fail closed (never host fallback).
    insert_core_account_binding(&compat, "a_vault_bound", "claude", "acc_vault_01").await;
    let err = resolve_launch_account_with_runtime(
        &compat,
        &nexus_home,
        "a_vault_bound",
        Some("s_vault_bound"),
        "claude",
        Some(&state.plugin_runtime),
    )
    .await
    .expect_err("attached vault account with unreachable keyring must fail closed");
    assert!(
        err.to_string().contains("system keyring lookup failed"),
        "unexpected error: {err}"
    );
}
