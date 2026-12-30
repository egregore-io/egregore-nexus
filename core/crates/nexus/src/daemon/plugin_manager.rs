//! Daemon-resident hot plugin lifecycle manager (`T-1866` Slice 3).
//!
//! Owns the atomically swappable live plugin dispatch table, custom lifecycle state registry,
//! Lens-style automatic storage interop grant derivation (`storage.exports` ∩ `storage.consumes`),
//! boot-time volatile table clearing, and zero-restart `enable` / `disable` / `upgrade` / `remove`
//! transitions.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, Weak};

use nexus_common::now;
use nexus_contracts::{codes, ContractError};
use nexus_store::{
    PluginDbEngine, PluginDbPolicy, RetentionClass, RetentionRegistry, CORE_SHARED_READ_VIEWS,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use crate::daemon::plugin_calls::{Ended, PluginCall};
use crate::daemon::plugin_runtime::PluginWorkerPool;
use crate::cli::plugin_registry::{
    activate_declared_command_shims, atomic_copy_verified_file, atomic_write_0600,
    check_enable_conflicts, ensure_dir_0700, load_registry, manifest_provides_memory_mcp_tools,
    plugins_root,
    read_regular_file_bounded, remove_declared_command_shims,
    remove_stale_command_shims_after_upgrade, run_lifecycle_hook_with_env, save_registry,
    sha256_file, unpack_local_source_to_staging, validate_manifest, validate_relative_path,
    validate_state_dir_name, verify_gateway_permissions, ExtensionPointKind,
    PluginExtensionPointBinding, PluginFailMode, PluginFailureRecord, PluginLifecycleStateSpec,
    PluginManifest, PluginRecord, PluginState, PluginStorageAccess, PluginStorageObjectKind,
    is_owned_file_permitted, PluginTableRetentionMode, ALLOWED_PLUGIN_OWNED_FILES, PLUGIN_MANIFEST_FILENAME,
};

const MAX_MANIFEST_BYTES: u64 = 128 * 1024;

fn err_invalid(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: msg.into(),
    }
}

fn err_conflict(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::CONFLICT,
        message: msg.into(),
    }
}

fn err_internal(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: msg.into(),
    }
}

/// One resolved extension point binding in the live dispatch table (sorted by `(order, plugin_id)`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedExtensionBinding {
    pub plugin_id: String,
    pub plugin_display_name: Option<String>,
    pub binary_path: PathBuf,
    pub binding: PluginExtensionPointBinding,
    pub effective_timeout_ms: u64,
}

/// One custom session lifecycle state registered by an enabled plugin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisteredLifecycleState {
    pub plugin_id: String,
    pub name: String,
    pub label: String,
    pub category: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// One automatically derived cross-plugin or core shared-view storage grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DerivedStorageGrant {
    pub consumer_plugin: String,
    pub producer_plugin: String,
    pub name: String,
    pub kind: PluginStorageObjectKind,
    pub access: PluginStorageAccess,
    pub schema_version: u32,
}

/// One refused cross-plugin storage grant request (recorded and logged).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeniedStorageGrant {
    pub consumer_plugin: String,
    pub producer_plugin: String,
    pub name: String,
    pub requested_access: PluginStorageAccess,
    pub reason: String,
    pub optional: bool,
}

/// Live runtime entry for an enabled plugin.
#[derive(Debug, Clone)]
pub struct ActivePluginRuntime {
    pub id: String,
    pub install_dir: PathBuf,
    pub binary_path: PathBuf,
    pub activated_binary: Option<PathBuf>,
    pub state_dir: String,
    pub manifest: PluginManifest,
    pub db_token: Option<String>,
}

/// Summary returned by `plugin.list` control IPC.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginListEntry {
    pub record: PluginRecord,
    pub active_in_daemon: bool,
    pub has_db_credential: bool,
    pub derived_read_grants: Vec<DerivedStorageGrant>,
    pub desired_state: PluginState,
    pub actual_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_at: Option<i64>,
}

/// An enabled plugin that failed boot-time activation or storage migration.
/// Used to fence fail-closed extension points so callers never silently fall through to legacy
/// defaults when an enabled fail-closed plugin failed to migrate or activate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailedBootPlugin {
    pub plugin_id: String,
    pub reason: String,
    pub fail_closed_points: Vec<ExtensionPointKind>,
}

/// Summary returned by `boot_reconcile()`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootReconcileReport {
    pub loaded_plugins: Vec<String>,
    pub migrated_plugins: Vec<String>,
    pub skipped_plugins: Vec<(String, String)>,
    pub cleared_volatile_rows: u64,
    pub derived_grant_count: usize,
}

#[derive(Debug, Clone, Default)]
struct PluginRuntimeSnapshot {
    active: BTreeMap<String, ActivePluginRuntime>,
    dispatch: HashMap<ExtensionPointKind, Vec<ResolvedExtensionBinding>>,
    lifecycle_states: BTreeMap<String, RegisteredLifecycleState>,
    derived_grants: Vec<DerivedStorageGrant>,
    denied_grants: Vec<DeniedStorageGrant>,
    failed_boot_plugins: BTreeMap<String, FailedBootPlugin>,
}

struct GrantDerivationResult {
    grants: Vec<DerivedStorageGrant>,
    denials: Vec<DeniedStorageGrant>,
    /// Per consumer plugin_id: `(derived_read_tables, derived_read_view_prefixes)`.
    per_consumer: HashMap<String, (HashSet<String>, HashMap<String, String>)>,
}

/// Daemon-resident manager for hot plugin lifecycle, dispatch table, custom lifecycle states,
/// storage interop grant derivation, and `RetentionRegistry` synchronization.
pub struct PluginManager {
    nexus_home: PathBuf,
    plugin_db: Option<Arc<PluginDbEngine>>,
    retention_registry: Arc<RwLock<RetentionRegistry>>,
    worker_pool: Arc<PluginWorkerPool>,
    snapshot: RwLock<PluginRuntimeSnapshot>,
    lifecycle_lock: AsyncMutex<()>,
    /// Independent boot-time plugin storage migration readiness barrier (`true` by default so
    /// standalone unit tests never block; armed unconditionally in `AppState::wire_pty_for_daemon_boot`
    /// even when `NEXUS_PROXY_ENABLED=0` and released only after post-IPC `boot_reconcile()` finishes).
    boot_migrations_ready: Arc<tokio::sync::watch::Sender<bool>>,
    /// Upper bound on boot-migration barrier waits (defaults to 30s; configurable in tests so
    /// timeout fencing can be verified quickly without sleeping 30s).
    boot_migration_wait_timeout: RwLock<std::time::Duration>,
    /// Monotonically incremented whenever `publish_snapshot` updates the live active plugin set
    /// so managed subprocess supervisors can observe capability DB token rotations immediately.
    lifecycle_generation: Arc<tokio::sync::watch::Sender<u64>>,
    /// Signals as soon as the `proxy.routing` plugin completes its own boot migration so the
    /// proxy supervisor can spawn immediately without waiting for unrelated plugins.
    proxy_routing_token_ready: Arc<tokio::sync::watch::Sender<bool>>,
    /// Token issued to the `proxy.routing` plugin during `boot_reconcile()` before the final
    /// snapshot is published; cleared when `publish_snapshot()` installs the full active set.
    early_proxy_routing_token: RwLock<Option<String>>,
    /// Atomic retirement hook for the legacy standalone memory service invoked in the same step
    /// as enabling & migrating a plugin that provides `memory__` `mcp.tools` (T-1923 Slice 2).
    legacy_memory_retirer: RwLock<Arc<dyn Fn(&Path) -> Result<bool, String> + Send + Sync>>,
    /// Optional Gateway stream publisher for pushing `mcp_hub.changed` (`scope: "tools"`) when
    /// enabled `mcp.tools` plugins change so Gateway/Lens never poll (T-1923).
    gateway_stream: RwLock<Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>>,
    follower: RwLock<Option<Weak<dyn PluginsFollower>>>,
}

/// Has to keep up with which plugins are switched on.
#[async_trait::async_trait]
pub(crate) trait PluginsFollower: Send + Sync {
    /// Called before the change is reported as done, also after one that failed. Gives back the
    /// plugins that cannot be told of messages, and why.
    async fn plugins_changed(&self) -> Vec<(String, String)>;
}

impl PluginManager {
    pub fn new(
        nexus_home: impl Into<PathBuf>,
        plugin_db: Option<Arc<PluginDbEngine>>,
        retention_registry: Arc<RwLock<RetentionRegistry>>,
    ) -> Arc<Self> {
        Self::new_with_worker_pool(
            nexus_home,
            plugin_db,
            retention_registry,
            PluginWorkerPool::new(),
        )
    }

    pub fn new_with_worker_pool(
        nexus_home: impl Into<PathBuf>,
        plugin_db: Option<Arc<PluginDbEngine>>,
        retention_registry: Arc<RwLock<RetentionRegistry>>,
        worker_pool: Arc<PluginWorkerPool>,
    ) -> Arc<Self> {
        let (boot_migrations_tx, _rx) = tokio::sync::watch::channel(true);
        let (lifecycle_gen_tx, _gen_rx) = tokio::sync::watch::channel(0u64);
        let (proxy_token_tx, _proxy_rx) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            nexus_home: nexus_home.into(),
            plugin_db,
            retention_registry,
            worker_pool,
            snapshot: RwLock::new(PluginRuntimeSnapshot::default()),
            lifecycle_lock: AsyncMutex::new(()),
            boot_migrations_ready: Arc::new(boot_migrations_tx),
            boot_migration_wait_timeout: RwLock::new(std::time::Duration::from_secs(30)),
            lifecycle_generation: Arc::new(lifecycle_gen_tx),
            proxy_routing_token_ready: Arc::new(proxy_token_tx),
            early_proxy_routing_token: RwLock::new(None),
            legacy_memory_retirer: RwLock::new(Arc::new(|home: &Path| {
                crate::pact_memory_service::retire_for_home(home)
            })),
            gateway_stream: RwLock::new(None),
            follower: RwLock::new(None),
        })
    }

    /// Attach a [`crate::daemon::gateway_stream_socket::GatewayStreamPublisher`] so `publish_snapshot`
    /// pushes `mcp_hub.changed` (`scope: "tools"`) whenever `mcp.tools` plugins change.
    pub fn set_gateway_stream(
        &self,
        publisher: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    ) {
        *self
            .gateway_stream
            .write()
            .unwrap_or_else(|p| p.into_inner()) = publisher;
    }

    /// Override the legacy memory service retirement hook (used by tests to verify atomic
    /// handoff, disabled-plugin preservation, and rollback on retirement failure without
    /// touching host systemd units).
    pub fn set_legacy_memory_retirer<F>(&self, f: F)
    where
        F: Fn(&Path) -> Result<bool, String> + Send + Sync + 'static,
    {
        *self
            .legacy_memory_retirer
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Arc::new(f);
    }

    async fn retire_legacy_memory_service(&self) -> Result<bool, String> {
        let hook = Arc::clone(
            &self
                .legacy_memory_retirer
                .read()
                .unwrap_or_else(|p| p.into_inner()),
        );
        let home = self.nexus_home.clone();
        tokio::task::spawn_blocking(move || hook(&home))
            .await
            .map_err(|e| format!("legacy memory retirement task panicked: {e}"))?
    }

    /// Arm the daemon boot plugin-migration barrier so launches, restores, revives, and plugin
    /// dispatches wait until post-IPC `boot_reconcile()` finishes migrating unmigrated storage
    /// plugins (independent of `NEXUS_PROXY_ENABLED`).
    pub fn arm_boot_migration_barrier(&self) {
        *self
            .early_proxy_routing_token
            .write()
            .unwrap_or_else(|p| p.into_inner()) = None;
        self.proxy_routing_token_ready.send_replace(false);
        self.boot_migrations_ready.send_replace(false);
    }

    /// Subscribe to boot migration barrier settlement (`true` once `boot_reconcile()` finishes).
    pub fn subscribe_boot_migrations_ready(&self) -> tokio::sync::watch::Receiver<bool> {
        self.boot_migrations_ready.subscribe()
    }

    /// Subscribe to early `proxy.routing` token readiness during boot reconciliation.
    pub fn subscribe_proxy_routing_token_ready(&self) -> tokio::sync::watch::Receiver<bool> {
        self.proxy_routing_token_ready.subscribe()
    }

    /// Publish the `proxy.routing` plugin DB token as soon as its own migration finishes so the
    /// proxy supervisor does not wait for unrelated plugins or spawn without a token.
    pub fn publish_early_proxy_routing_token(&self, token: String) {
        *self
            .early_proxy_routing_token
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(token);
        self.proxy_routing_token_ready.send_replace(true);
    }

    /// Signal that post-IPC plugin storage migrations have settled so waiting launches, revives,
    /// and plugin dispatches may proceed.
    pub fn mark_boot_migrations_settled(&self) {
        self.boot_migrations_ready.send_replace(true);
    }

    /// Whether the boot-time plugin storage migration barrier has settled.
    pub fn is_boot_migrations_settled(&self) -> bool {
        *self.boot_migrations_ready.borrow()
    }

    /// Configure the upper bound on `wait_for_boot_migrations` (defaults to 30s).
    pub fn set_boot_migration_wait_timeout(&self, timeout: std::time::Duration) {
        *self
            .boot_migration_wait_timeout
            .write()
            .unwrap_or_else(|p| p.into_inner()) = timeout;
    }

    /// Current upper bound on `wait_for_boot_migrations`.
    pub fn boot_migration_wait_timeout(&self) -> std::time::Duration {
        *self
            .boot_migration_wait_timeout
            .read()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Wait (bounded by `timeout` capped by `boot_migration_wait_timeout`) until post-IPC plugin
    /// storage migrations have settled. Zero-cost immediate return when settled (or when barrier
    /// was not armed in unit tests).
    pub async fn wait_for_boot_migrations(&self, timeout: std::time::Duration) -> bool {
        if *self.boot_migrations_ready.borrow() {
            return true;
        }
        let effective_timeout = timeout.min(self.boot_migration_wait_timeout());
        let mut rx = self.boot_migrations_ready.subscribe();
        let settled = match tokio::time::timeout(effective_timeout, rx.wait_for(|ready| *ready))
            .await
        {
            Ok(Ok(_)) => true,
            Ok(Err(_)) => true,
            Err(_) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.lifecycle.boot_migration_wait_timeout",
                    timeout_ms = effective_timeout.as_millis() as u64,
                    "timed out waiting for post-IPC plugin storage migrations to settle"
                );
                false
            }
        };
        settled
    }

    /// Return all enabled plugins that failed boot-time activation or storage migration.
    pub fn failed_boot_plugins(&self) -> Vec<FailedBootPlugin> {
        self.snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .failed_boot_plugins
            .values()
            .cloned()
            .collect()
    }

    /// Wait for the boot migration barrier and fail closed if it times out while migrations are
    /// still pending (prevents callers from falling through to legacy paths while plugins are
    /// deferred awaiting migration).
    pub async fn ensure_boot_migrations_ready(
        &self,
        timeout: std::time::Duration,
    ) -> Result<(), ContractError> {
        if self.wait_for_boot_migrations(timeout).await {
            return Ok(());
        }
        tracing::error!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.lifecycle.boot_migration_fence_timeout",
            "refusing to proceed while boot plugin storage migrations are still pending"
        );
        Err(err_internal(
            "plugin storage migrations are still pending after boot barrier timeout; refusing to bypass unmigrated capabilities",
        ))
    }

    /// Check whether `point` is fenced by either an unsettled boot migration barrier or an enabled
    /// plugin that declared `failMode: "closed"` on `point` and failed boot activation/migration.
    pub fn check_fail_closed_boot_fence(
        &self,
        point: ExtensionPointKind,
    ) -> Result<(), ContractError> {
        if !self.is_boot_migrations_settled() {
            return Err(err_internal(format!(
                "plugin storage migrations still pending for '{}'; refusing to bypass capability",
                point.as_str()
            )));
        }
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        for failed in snap.failed_boot_plugins.values() {
            if failed.fail_closed_points.contains(&point) {
                tracing::error!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.lifecycle.fail_closed_boot_fence",
                    plugin_id = %failed.plugin_id,
                    point = %point.as_str(),
                    reason = %failed.reason,
                    "refusing to bypass fail-closed extension point after failed boot migration/activation"
                );
                return Err(err_internal(format!(
                    "fail-closed plugin '{}' failed boot activation/migration on '{}': {}",
                    failed.plugin_id,
                    point.as_str(),
                    failed.reason
                )));
            }
        }
        Ok(())
    }

    /// Wait for post-IPC boot migrations to settle AND verify that no enabled fail-closed plugin
    /// for `point` failed boot activation/migration.
    pub async fn wait_and_check_point_ready(
        &self,
        point: ExtensionPointKind,
        timeout: std::time::Duration,
    ) -> Result<(), ContractError> {
        self.ensure_boot_migrations_ready(timeout).await?;
        self.check_fail_closed_boot_fence(point)?;
        Ok(())
    }

    pub fn worker_pool(&self) -> &Arc<PluginWorkerPool> {
        &self.worker_pool
    }

    pub fn nexus_home(&self) -> &Path {
        &self.nexus_home
    }

    /// From now on every change of the plugins is finished only when `follower` knows of it.
    pub(crate) fn set_follower(&self, follower: Weak<dyn PluginsFollower>) {
        *self.follower.write().unwrap_or_else(|p| p.into_inner()) = Some(follower);
    }

    /// Makes one change of the plugins at a time. Gives back as well what the follower says.
    async fn change_and_follow<T>(
        &self,
        change: impl Future<Output = T>,
    ) -> (T, Vec<(String, String)>) {
        let _guard = self.lifecycle_lock.lock().await;
        let result = Box::pin(change).await;
        let follower = self
            .follower
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(Weak::upgrade);
        let deaf = match follower {
            Some(follower) => follower.plugins_changed().await,
            None => Vec::new(),
        };
        (result, deaf)
    }

    async fn change<T>(&self, change: impl Future<Output = T>) -> T {
        self.change_and_follow(change).await.0
    }

    /// A change after which this plugin is switched on. If it cannot be told of messages, it is
    /// switched off again, so that a restart does not turn that into half a plugin.
    async fn switch_on(
        &self,
        plugin_id: &str,
        nexus_bin: &Path,
        change: impl Future<Output = Result<PluginRecord, ContractError>>,
    ) -> Result<PluginRecord, ContractError> {
        // The CLI also stages live re-adds through enable. Refresh after
        // publishing the new image and credential, before notifying followers.
        let (result, deaf) = self.change_and_follow(async {
            let record = change.await?;
            if record.state == PluginState::Enabled {
                let active = self.snapshot.read().unwrap_or_else(|p| p.into_inner())
                    .active.get(plugin_id).cloned();
                if let Some(active) = active {
                    self.worker_pool
                        .replace_worker(plugin_id, Some((&self.nexus_home, &active)))
                        .await
                        .map_err(err_internal)?;
                }
            }
            Ok::<_, ContractError>(record)
        }).await;
        let record = result?;
        let Some((_, reason)) = deaf.into_iter().find(|(plugin, _)| plugin == plugin_id) else {
            return Ok(record);
        };
        let off = self
            .change(self.disable_plugin_locked(plugin_id, nexus_bin))
            .await;
        Err(err_internal(match off {
            Ok(_) => format!(
                "plugin '{plugin_id}' stays switched off: {reason}. Try again with `nexus plugins \
                 enable {plugin_id}`"
            ),
            Err(error) => format!(
                "plugin '{plugin_id}' is not told of messages: {reason}. It could not be switched \
                 off again either: {}",
                error.message
            ),
        }))
    }

    pub(crate) fn plugin_db(&self) -> Option<&Arc<PluginDbEngine>> {
        self.plugin_db.as_ref()
    }

    /// O(1) read of live extension point bindings sorted by `(order, plugin_id)`.
    /// Returns an empty slice-like `Vec` immediately when zero plugins bind `point`.
    pub fn bindings_for(&self, point: ExtensionPointKind) -> Vec<ResolvedExtensionBinding> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.dispatch.get(&point).cloned().unwrap_or_default()
    }

    /// O(1) fast-path check for zero-plugin no-op dispatch.
    pub fn has_bindings_for(&self, point: ExtensionPointKind) -> bool {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.dispatch
            .get(&point)
            .is_some_and(|list| !list.is_empty())
    }

    fn hook_registration(&self, manifest: &PluginManifest) -> Option<HookRegistration> {
        Some((self.worker_pool.clone(), manifest.id.clone(), manifest.files.get(&manifest.binary)?.clone()))
    }

    pub(crate) fn active_program(&self, id: &str) -> Option<(PathBuf, String)> {
        let snapshot = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let active = snapshot.active.get(id)?;
        let digest = active.manifest.files.get(&active.manifest.binary)?;
        Some((active.binary_path.clone(), digest.clone()))
    }

    /// A proxy can launch before the boot migration barrier publishes the snapshot.
    pub(crate) fn registered_proxy_digest(&self, relative: &str) -> Option<String> {
        if let Some(active) = self.snapshot.read().unwrap_or_else(|p| p.into_inner()).active.get("proxy") {
            return active.manifest.files.get(relative).cloned();
        }
        let registry = load_registry(&self.nexus_home).ok()?;
        let record = registry.plugins.get("proxy")?;
        if record.state != PluginState::Enabled {
            return None;
        }
        record.manifest.files.get(relative).cloned()
    }

    pub fn is_enabled(&self, plugin_id: &str) -> bool {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.active.contains_key(plugin_id)
    }

    /// True when any currently enabled plugin in the live snapshot declares `capability`.
    pub fn has_enabled_capability(&self, capability: &str) -> bool {
        self.snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .values()
            .any(|entry| entry.manifest.capabilities.iter().any(|c| c == capability))
    }

    /// True when `plugin_id` declares `capability` in its manifest (checks live active snapshot
    /// first, then installed registry record for plugins currently executing an `onEnable` hook).
    pub fn plugin_has_capability(&self, plugin_id: &str, capability: &str) -> bool {
        if let Some(active) = self
            .snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .get(plugin_id)
        {
            return active.manifest.capabilities.iter().any(|c| c == capability);
        }
        load_registry(&self.nexus_home)
            .ok()
            .and_then(|reg| reg.plugins.get(plugin_id).cloned())
            .is_some_and(|rec| rec.manifest.capabilities.iter().any(|c| c == capability))
    }

    pub fn db_token_for(&self, plugin_id: &str) -> Option<String> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.active
            .get(plugin_id)
            .and_then(|a| a.db_token.clone())
    }

    /// Return the live boot-scoped DB token of the active enabled plugin declaring `capability`,
    /// if any (deterministic by ascending plugin id). Neutral capability lookup so core never
    /// hardcodes plugin IDs.
    pub fn db_token_for_capability(&self, capability: &str) -> Option<String> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        if let Some(tok) = snap
            .active
            .values()
            .find(|entry| entry.manifest.capabilities.iter().any(|c| c == capability))
            .and_then(|entry| entry.db_token.clone())
        {
            return Some(tok);
        }
        if capability == "proxy.routing" {
            return self
                .early_proxy_routing_token
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
        }
        None
    }

    /// Return `(plugin_id, db_token)` for the active enabled plugin declaring `capability`,
    /// deterministic by ascending plugin id.
    pub fn active_plugin_for_capability(&self, capability: &str) -> Option<(String, Option<String>)> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.active
            .values()
            .find(|entry| entry.manifest.capabilities.iter().any(|c| c == capability))
            .map(|entry| (entry.id.clone(), entry.db_token.clone()))
    }

    /// Return `(plugin_id, reason)` when an enabled plugin declaring `capability` failed
    /// boot-time activation or migration.
    pub fn failed_boot_reason_for_capability(&self, capability: &str) -> Option<(String, String)> {
        let reg = load_registry(&self.nexus_home).ok()?;
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        for rec in reg.plugins.values() {
            if rec.state != PluginState::Enabled
                || !rec.manifest.capabilities.iter().any(|c| c == capability)
            {
                continue;
            }
            if let Some(failed) = snap.failed_boot_plugins.get(&rec.id) {
                return Some((rec.id.clone(), failed.reason.clone()));
            }
            if let Some(failed) = rec.last_failure.as_ref() {
                return Some((rec.id.clone(), failed.reason.clone()));
            }
        }
        None
    }

    /// Subscribe to snapshot lifecycle generation increments (boot_reconcile, enable, disable,
    /// upgrade) so supervised child processes can observe capability DB token rotations.
    pub fn subscribe_lifecycle_generation(&self) -> tokio::sync::watch::Receiver<u64> {
        self.lifecycle_generation.subscribe()
    }

    pub fn lifecycle_states(&self) -> Vec<RegisteredLifecycleState> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.lifecycle_states.values().cloned().collect()
    }

    pub fn derived_grants(&self) -> Vec<DerivedStorageGrant> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.derived_grants.clone()
    }

    /// What each plugin that is switched on publishes of its data.
    pub(crate) fn exports(&self) -> Vec<(String, std::collections::BTreeSet<String>)> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.active
            .values()
            .map(|plugin| {
                let storage = plugin.manifest.storage.iter();
                let names = storage.flat_map(|storage| &storage.exports);
                (
                    plugin.id.clone(),
                    names.map(|export| export.name.clone()).collect(),
                )
            })
            .collect()
    }

    /// The plugins this one names as its dependencies.
    pub(crate) fn dependencies_of(&self, plugin_id: &str) -> Vec<String> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let plugin = snap.active.get(plugin_id).into_iter();
        plugin
            .flat_map(|plugin| &plugin.manifest.dependencies)
            .map(|dependency| dependency.plugin.clone())
            .collect()
    }

    /// True when the enabled plugin lists `"proxy"` or `"egregore.proxy"` in its manifest
    /// `dependencies`, or declares capability `"proxy.routing"` itself.
    pub(crate) fn plugin_depends_on_proxy(&self, plugin_id: &str) -> bool {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = snap.active.get(plugin_id) else {
            return false;
        };
        entry
            .manifest
            .capabilities
            .iter()
            .any(|c| c == "proxy.routing")
            || entry
                .manifest
                .dependencies
                .iter()
                .any(|d| d.plugin == "proxy" || d.plugin == "egregore.proxy")
    }

    #[cfg(test)]
    pub(crate) fn install_test_active_plugins(
        &self,
        active: BTreeMap<String, ActivePluginRuntime>,
    ) {
        self.publish_snapshot_inner(
            active,
            GrantDerivationResult {
                grants: Vec::new(),
                denials: Vec::new(),
                per_consumer: HashMap::new(),
            },
            None,
            None,
            false,
        );
    }

    pub fn denied_grants(&self) -> Vec<DeniedStorageGrant> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        snap.denied_grants.clone()
    }

    /// Return safe SQL view names exported by active plugins whose declared `shape.columns`
    /// contains `"agent_id"` (neutral discovery with zero hardcoded plugin names).
    pub fn exported_agent_directory_views(&self) -> Vec<String> {
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let mut out = Vec::new();
        for entry in snap.active.values() {
            let Some(ref storage) = entry.manifest.storage else {
                continue;
            };
            for export in &storage.exports {
                if export.kind != PluginStorageObjectKind::View {
                    continue;
                }
                let has_agent_id = export
                    .shape
                    .get("columns")
                    .and_then(|v| v.as_array())
                    .is_some_and(|cols| cols.iter().any(|c| c.as_str() == Some("agent_id")));
                if has_agent_id && nexus_store::retention::is_safe_sql_ident(&export.name) {
                    out.push(export.name.clone());
                }
            }
        }
        out
    }

    /// Return all installed plugins from `registry.json` annotated with live daemon status.
    pub fn list_plugins_with_runtime(&self) -> Result<Vec<PluginListEntry>, ContractError> {
        let reg = load_registry(&self.nexus_home)?;
        let snap = self.snapshot.read().unwrap_or_else(|p| p.into_inner());
        let out = reg
            .plugins
            .into_values()
            .map(|record| {
                let active = snap.active.get(&record.id);
                let live_failed = snap.failed_boot_plugins.get(&record.id);
                let persisted_failure = record.last_failure.as_ref();
                let desired_state = record.state;
                let (actual_state, failure_reason, failure_phase, failed_at) =
                    if desired_state == PluginState::Enabled {
                        if active.is_some() {
                            ("enabled".to_string(), None, None, None)
                        } else if live_failed.is_some() || persisted_failure.is_some() {
                            let reason = live_failed
                                .map(|f| f.reason.clone())
                                .or_else(|| persisted_failure.map(|f| f.reason.clone()));
                            let phase = persisted_failure
                                .map(|f| f.phase.clone())
                                .or_else(|| Some("boot_migrate".to_string()));
                            let ts = persisted_failure.map(|f| f.failed_at);
                            ("failed".to_string(), reason, phase, ts)
                        } else {
                            (
                                "inactive".to_string(),
                                Some("enabled in registry but not active in daemon".to_string()),
                                None,
                                None,
                            )
                        }
                    } else {
                        (desired_state.as_str().to_string(), None, None, None)
                    };
                let grants = snap
                    .derived_grants
                    .iter()
                    .filter(|g| g.consumer_plugin == record.id)
                    .cloned()
                    .collect();
                PluginListEntry {
                    active_in_daemon: active.is_some(),
                    has_db_credential: active.is_some_and(|a| a.db_token.is_some()),
                    derived_read_grants: grants,
                    desired_state,
                    actual_state,
                    failure_reason,
                    failure_phase,
                    failed_at,
                    record,
                }
            })
            .collect();
        Ok(out)
    }

    /// Boot-time reconciliation: loads all `Enabled` plugins from `registry.json` in dependency
    /// order, clears `storage.volatile = true` prefixes (preserving schema), mints fresh
    /// boot-scoped `nx_plg_*` credentials, registers declared retention classes, derives interop
    /// grants, and populates the live dispatch table and lifecycle state registry.
    /// Reconcile enabled plugins on daemon boot (full mode: clears volatile prefix tables,
    /// mints/reuses boot-scoped DB credentials, runs `onEnable` in migration mode for any
    /// already-enabled storage plugin whose prefix has 0 tables in `nexus.db`, derives interop
    /// grants, and registers 14-day retention tables).
    ///
    /// Must be invoked AFTER `daemon-ipc` is bound so migration hooks can execute `plugin.db.*`
    /// and `plugin.legacy.export_*` over the live Unix socket.
    pub async fn boot_reconcile(&self) -> Result<BootReconcileReport, ContractError> {
        self.change(self.boot_reconcile_with_options(true)).await
    }

    /// Pre-IPC boot reconciliation used during early `AppState` boot before `daemon-ipc` binds:
    /// reconciles volatile tables, DB credentials, and retention registration without invoking
    /// IPC-dependent migration hooks yet.
    pub async fn boot_reconcile_without_migrations(
        &self,
    ) -> Result<BootReconcileReport, ContractError> {
        self.change(self.boot_reconcile_with_options(false))
            .await
    }

    async fn boot_reconcile_with_options(
        &self,
        run_migrations: bool,
    ) -> Result<BootReconcileReport, ContractError> {
        let registry = load_registry(&self.nexus_home)?;
        let enabled_records: Vec<PluginRecord> = registry
            .plugins
            .values()
            .filter(|r| r.state == PluginState::Enabled)
            .cloned()
            .collect();
        if enabled_records.is_empty() {
            if run_migrations {
                let mut snap = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
                snap.failed_boot_plugins.clear();
            }
            return Ok(BootReconcileReport::default());
        }

        let ordered = topological_order_records(enabled_records);
        let existing_active = self
            .snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone();
        let mut report = BootReconcileReport::default();
        let mut next_active: BTreeMap<String, ActivePluginRuntime> = BTreeMap::new();
        let mut failed_boot_plugins: BTreeMap<String, FailedBootPlugin> = BTreeMap::new();
        let mut persisted_failures: BTreeMap<String, PluginFailureRecord> = BTreeMap::new();

        for rec in ordered {
            if let Err(err) = validate_manifest(&rec.manifest) {
                tracing::warn!(
                    plugin_id = %rec.id,
                    error = %err.message,
                    "skipping enabled plugin on boot: invalid manifest"
                );
                if run_migrations {
                    record_boot_failure(
                        &mut failed_boot_plugins,
                        &mut persisted_failures,
                        &rec,
                        "boot_validate",
                        err.message.clone(),
                    );
                }
                report.skipped_plugins.push((rec.id.clone(), err.message));
                continue;
            }
            if let Err(err) = check_dependencies_satisfied(&rec.manifest, &next_active) {
                tracing::warn!(
                    plugin_id = %rec.id,
                    error = %err.message,
                    "skipping enabled plugin on boot: unsatisfied dependency"
                );
                if run_migrations {
                    record_boot_failure(
                        &mut failed_boot_plugins,
                        &mut persisted_failures,
                        &rec,
                        "boot_dependencies",
                        err.message.clone(),
                    );
                }
                report.skipped_plugins.push((rec.id.clone(), err.message));
                continue;
            }
            let binary_path = match resolve_verified_binary(&rec) {
                Ok(p) => p,
                Err(err) => {
                    tracing::warn!(
                        plugin_id = %rec.id,
                        error = %err.message,
                        "skipping enabled plugin on boot: binary verification failed"
                    );
                    if run_migrations {
                        record_boot_failure(
                            &mut failed_boot_plugins,
                            &mut persisted_failures,
                            &rec,
                            "boot_verify",
                            err.message.clone(),
                        );
                    }
                    report.skipped_plugins.push((rec.id.clone(), err.message));
                    continue;
                }
            };

            // Clear volatile prefix tables once per activation on boot while preserving schema.
            // A second boot_reconcile() pass after boot_reconcile_without_migrations() must not
            // wipe volatile rows written by an already-active plugin during proxy startup.
            // If clearing fails, defer activation so the next pass retries before exposing the plugin.
            if let (Some(ref engine), Some(ref storage)) = (&self.plugin_db, &rec.manifest.storage)
            {
                if storage.volatile && !existing_active.contains_key(&rec.id) {
                    match engine.clear_volatile_prefix(&storage.prefix).await {
                        Ok(cleared) => report.cleared_volatile_rows += cleared,
                        Err(err) => {
                            let message = format!(
                                "failed to clear volatile prefix '{}' on boot: {err}",
                                storage.prefix
                            );
                            tracing::warn!(
                                plugin_id = %rec.id,
                                prefix = %storage.prefix,
                                error = %err,
                                "deferring plugin activation until volatile prefix clear succeeds"
                            );
                            if run_migrations {
                                record_boot_failure(
                                    &mut failed_boot_plugins,
                                    &mut persisted_failures,
                                    &rec,
                                    "boot_volatile_clear",
                                    message.clone(),
                                );
                            }
                            report.skipped_plugins.push((rec.id.clone(), message));
                            continue;
                        }
                    }
                }
            }

            let candidate = ActivePluginRuntime {
                id: rec.id.clone(),
                install_dir: PathBuf::from(&rec.install_dir),
                binary_path,
                activated_binary: rec.activated_binary.as_deref().map(PathBuf::from),
                state_dir: rec.state_dir.clone(),
                manifest: rec.manifest.clone(),
                db_token: None,
            };

            // Verify required interop grants before activating on boot.
            let mut probe_map = next_active.clone();
            probe_map.insert(rec.id.clone(), candidate.clone());
            let probe_grants = match derive_storage_grants(&probe_map) {
                Ok(g) => g,
                Err(err) => {
                    tracing::warn!(
                        plugin_id = %rec.id,
                        error = %err.message,
                        "skipping enabled plugin on boot: storage grant derivation failed"
                    );
                    if run_migrations {
                        record_boot_failure(
                            &mut failed_boot_plugins,
                            &mut persisted_failures,
                            &rec,
                            "boot_grants",
                            err.message.clone(),
                        );
                    }
                    report.skipped_plugins.push((rec.id.clone(), err.message));
                    continue;
                }
            };

            let mut active_entry = candidate;
            if let (Some(ref engine), Some(ref storage)) = (&self.plugin_db, &rec.manifest.storage)
            {
                // Preserve an already-live DB credential if this plugin was hot-enabled before
                // background `boot_reconcile` ran (prevents boot_reconcile from revoking a live
                // plugin's token out from under an active worker).
                let reusable_tok = existing_active
                    .get(&rec.id)
                    .and_then(|prev| prev.db_token.as_ref())
                    .filter(|tok| {
                        engine
                            .authenticate(tok)
                            .is_ok_and(|pol| pol.prefix == storage.prefix)
                    })
                    .cloned();
                if let Some(tok) = reusable_tok {
                    active_entry.db_token = Some(tok);
                } else {
                    let (derived_tables, derived_views) = probe_grants
                        .per_consumer
                        .get(&rec.id)
                        .cloned()
                        .unwrap_or_default();
                    let pol = PluginDbPolicy {
                        plugin_id: rec.id.clone(),
                        prefix: storage.prefix.clone(),
                        tier: rec.manifest.tier.to_storage_tier(),
                        derived_read_tables: derived_tables,
                        derived_read_view_prefixes: derived_views,
                        in_migration_hook: false,
                        budget_override: None,
                        read_deadline_ms: None,
                    };
                    match engine.issue_credential(pol) {
                        Ok(tok) => active_entry.db_token = Some(tok),
                        Err(err) => {
                            let msg = err.to_string();
                            tracing::warn!(
                                plugin_id = %rec.id,
                                error = %msg,
                                "skipping enabled plugin on boot: credential issuance failed"
                            );
                            if run_migrations {
                                record_boot_failure(
                                    &mut failed_boot_plugins,
                                    &mut persisted_failures,
                                    &rec,
                                    "boot_credential",
                                    msg.clone(),
                                );
                            }
                            report.skipped_plugins.push((rec.id.clone(), msg));
                            continue;
                        }
                    }
                }

                // Never expose capabilities or extension points for an enabled v2 storage plugin
                // before its durable migration completion marker exists in `nexus.db` (`daemon_state`).
                // Using a durable post-Ok marker (instead of table existence) guarantees that if
                // `onEnable` crashes after DDL batch 1 (creating empty tables), restart / hot-enable
                // retries migration cleanly, and rolls back automatically with `nexus.db`.
                // - Pre-IPC (`run_migrations == false`): defer activation completely and revoke any
                //   credential so launches / revives / MCP Hub never observe half-migrated plugins.
                // - Post-IPC (`run_migrations == true`): run hash-verified `active_entry.binary_path`
                //   in migration mode first, stamp the durable marker ONLY after `Ok(())`, and
                //   publish into `next_active` ONLY on full success!
                if !rec.manifest.lifecycle.on_enable.is_empty() {
                    let completed_marker = match engine.plugin_migration_completed(&rec.id).await {
                        Ok(marker) => marker,
                        Err(err) => {
                            engine.revoke_credential(&rec.id);
                            let msg = format!("check migration completion marker: {err}");
                            tracing::warn!(
                                plugin_id = %rec.id,
                                error = %msg,
                                "skipping enabled plugin on boot: failed reading migration marker"
                            );
                            if run_migrations {
                                record_boot_failure(
                                    &mut failed_boot_plugins,
                                    &mut persisted_failures,
                                    &rec,
                                    "boot_migration_marker",
                                    msg.clone(),
                                );
                            }
                            report.skipped_plugins.push((rec.id.clone(), msg));
                            continue;
                        }
                    };
                    // Offline bundle upgrades replace the manifest before daemon startup.
                    // A prior version's marker cannot attest to the new schema.
                    let upgrade = completed_marker.as_deref().is_some_and(|v|
                        v != rec.manifest.version.as_str() && !rec.manifest.lifecycle.on_upgrade.is_empty()
                    );
                    if completed_marker.is_none() || upgrade {
                        if !run_migrations {
                            engine.revoke_credential(&rec.id);
                            tracing::info!(
                                target: nexus_common::STRUCTURED_EVENT_TARGET,
                                event = "plugin.lifecycle.boot_deferred_pending_migration",
                                plugin_id = %rec.id,
                                prefix = %storage.prefix,
                                "deferring unmigrated storage plugin activation until post-IPC boot_reconcile"
                            );
                            continue;
                        }
                        if let Some(ref tok) = active_entry.db_token {
                            let (derived_tables, derived_views) = probe_grants
                                .per_consumer
                                .get(&rec.id)
                                .cloned()
                                .unwrap_or_default();
                            let _ = engine.update_policy(&rec.id, |pol| {
                                pol.derived_read_tables = derived_tables;
                                pol.derived_read_view_prefixes = derived_views;
                                pol.in_migration_hook = true;
                            });
                            // Always run the already SHA-256 verified binary_path (never an
                            // unverified activated_binary path from registry.json).
                            let hook_bin = active_entry.binary_path.clone();
                            let hook_args = if upgrade {
                                rec.manifest.lifecycle.on_upgrade.clone()
                            } else {
                                rec.manifest.lifecycle.on_enable.clone()
                            };
                            let home = self.nexus_home.clone();
                            let nbin = std::env::current_exe()
                                .unwrap_or_else(|_| PathBuf::from("nexus"));
                            let pid_owned = rec.id.clone();
                            let prefix_owned = storage.prefix.clone();
                            let tok_owned = tok.clone();
                            let registration = self.hook_registration(&rec.manifest);
                            let hook_res = tokio::task::spawn_blocking(move || {
                                let extra_args: Vec<&str> = vec!["--yes"];
                                let env_pairs: Vec<(&str, &str)> = vec![
                                    ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                                    ("NEXUS_PLUGIN_PHASE", "boot_migrate"),
                                    ("NEXUS_PLUGIN_DB_TOKEN", tok_owned.as_str()),
                                    ("NEXUS_PLUGIN_PREFIX", prefix_owned.as_str()),
                                ];
                                call_lifecycle_hook(
                                    registration,
                                    &hook_bin,
                                    &hook_args,
                                    &home,
                                    &nbin,
                                    &extra_args,
                                    &env_pairs,
                                )
                            })
                            .await;
                            let _ = engine.set_migration_mode(&rec.id, false);
                            match hook_res {
                                Ok(Ok(())) => {
                                    if let Err(mark_err) = engine
                                        .mark_plugin_migration_completed(
                                            &rec.id,
                                            &rec.manifest.version,
                                        )
                                        .await
                                    {
                                        engine.revoke_credential(&rec.id);
                                        let msg = format!(
                                            "persist migration completion marker: {mark_err}"
                                        );
                                        tracing::warn!(
                                            plugin_id = %rec.id,
                                            error = %msg,
                                            "skipping enabled plugin on boot: failed recording migration marker"
                                        );
                                        record_boot_failure(
                                            &mut failed_boot_plugins,
                                            &mut persisted_failures,
                                            &rec,
                                            "boot_migration_marker",
                                            msg.clone(),
                                        );
                                        report.skipped_plugins.push((rec.id.clone(), msg));
                                        continue;
                                    }
                                    tracing::info!(
                                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                                        event = "plugin.lifecycle.boot_migrated",
                                        plugin_id = %rec.id,
                                        prefix = %storage.prefix,
                                        "ran boot-time migration hook for unmigrated enabled plugin"
                                    );
                                    report.migrated_plugins.push(rec.id.clone());
                                }
                                Ok(Err(err)) => {
                                    engine.revoke_credential(&rec.id);
                                    tracing::warn!(
                                        plugin_id = %rec.id,
                                        error = %err.message,
                                        "skipping enabled plugin on boot: migration hook failed"
                                    );
                                    record_boot_failure(
                                        &mut failed_boot_plugins,
                                        &mut persisted_failures,
                                        &rec,
                                        "boot_migrate",
                                        err.message.clone(),
                                    );
                                    report.skipped_plugins.push((rec.id.clone(), err.message));
                                    continue;
                                }
                                Err(join_err) => {
                                    engine.revoke_credential(&rec.id);
                                    let msg = format!("boot migration hook task failed: {join_err}");
                                    tracing::warn!(
                                        plugin_id = %rec.id,
                                        error = %msg,
                                        "skipping enabled plugin on boot: migration hook panicked"
                                    );
                                    record_boot_failure(
                                        &mut failed_boot_plugins,
                                        &mut persisted_failures,
                                        &rec,
                                        "boot_migrate",
                                        msg.clone(),
                                    );
                                    report.skipped_plugins.push((rec.id.clone(), msg));
                                    continue;
                                }
                            }
                        }
                    }
                }
            }

            // T-1923 Slice 2: when an enabled & migrated plugin provides `memory__` `mcp.tools`,
            // retire the legacy standalone memory service in the same activation step so there is
            // never a window with two providers (fail closed if retirement fails).
            if run_migrations && manifest_provides_memory_mcp_tools(&rec.manifest) {
                match self.retire_legacy_memory_service().await {
                    Ok(retired) => {
                        if retired {
                            tracing::info!(
                                target: nexus_common::STRUCTURED_EVENT_TARGET,
                                event = "plugin.lifecycle.legacy_memory_service_retired",
                                plugin_id = %rec.id,
                                phase = "boot_reconcile",
                                "retired legacy standalone memory service after plugin migration"
                            );
                        }
                    }
                    Err(retire_err) => {
                        if let Some(ref engine) = self.plugin_db {
                            engine.revoke_credential(&rec.id);
                        }
                        let msg = format!(
                            "retire legacy memory service during boot activation: {retire_err}"
                        );
                        tracing::warn!(
                            plugin_id = %rec.id,
                            error = %msg,
                            "skipping enabled memory plugin on boot to avoid two live memory providers"
                        );
                        record_boot_failure(
                            &mut failed_boot_plugins,
                            &mut persisted_failures,
                            &rec,
                            "boot_retire_legacy_memory",
                            msg.clone(),
                        );
                        report.skipped_plugins.push((rec.id.clone(), msg));
                        continue;
                    }
                }
            }

            register_retention_tables(&self.retention_registry, &rec.manifest);
            if run_migrations
                && rec.manifest.capabilities.iter().any(|c| c == "proxy.routing")
            {
                if let Some(ref tok) = active_entry.db_token {
                    self.publish_early_proxy_routing_token(tok.clone());
                }
            }
            next_active.insert(rec.id.clone(), active_entry);
            report.loaded_plugins.push(rec.id.clone());
        }

        // Persist boot failure records (desired `Enabled`, actual failed with reason/phase) into
        // `registry.json` while keeping `state == Enabled` so fail-closed fencing survives restarts,
        // and clear stale failure records for plugins that succeeded on this boot.
        if run_migrations {
            if let Ok(mut reg_for_save) = load_registry(&self.nexus_home) {
                let mut dirty = false;
                for pid in next_active.keys() {
                    if let Some(entry) = reg_for_save.plugins.get_mut(pid) {
                        if entry.last_failure.take().is_some() {
                            entry.updated_at = now();
                            dirty = true;
                        }
                    }
                }
                for (pid, failure) in &persisted_failures {
                    if let Some(entry) = reg_for_save.plugins.get_mut(pid) {
                        if entry.state == PluginState::Enabled
                            && entry.last_failure.as_ref() != Some(failure)
                        {
                            entry.last_failure = Some(failure.clone());
                            entry.updated_at = now();
                            dirty = true;
                        }
                    }
                }
                if dirty {
                    if let Err(err) = save_registry(&self.nexus_home, &reg_for_save) {
                        tracing::warn!(
                            error = %err.message,
                            "failed persisting plugin boot failure state to registry.json"
                        );
                    }
                }
            }
        }

        let grant_result = derive_storage_grants(&next_active)?;
        report.derived_grant_count = grant_result.grants.len();
        self.apply_derived_grants_to_engine(&next_active, &grant_result);
        self.publish_snapshot(
            next_active,
            grant_result,
            if run_migrations {
                Some(failed_boot_plugins)
            } else {
                None
            },
        );
        Ok(report)
    }

    /// Safely retry activation/migration for a plugin whose desired state is `Enabled` (for
    /// example after a failed boot migration). Re-runs verification, `onEnable` hook in migration
    /// mode, and durable completion marker BEFORE clearing `last_failure` and marking active.
    pub async fn retry_plugin(
        &self,
        plugin_id: &str,
        yes: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let registry = load_registry(&self.nexus_home)?;
        let record = registry
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;
        if record.state != PluginState::Enabled {
            return Err(err_invalid(format!(
                "plugin '{plugin_id}' is '{}' (not desired-enabled); run `nexus plugins enable {plugin_id}` instead",
                record.state.as_str()
            )));
        }
        self.enable_plugin(plugin_id, yes, nexus_bin).await
    }

    /// Hot-enable an installed/disabled plugin (or safely retry a failed desired-enabled plugin)
    /// WITHOUT restarting the daemon.
    pub async fn enable_plugin(
        &self,
        plugin_id: &str,
        yes: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let change = self.enable_plugin_locked(plugin_id, yes, nexus_bin);
        self.switch_on(plugin_id, nexus_bin, change).await
    }

    async fn enable_plugin_locked(
        &self,
        plugin_id: &str,
        yes: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let mut registry = load_registry(&self.nexus_home)?;
        let record = registry
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;
        let is_retry_of_enabled = record.state == PluginState::Enabled;
        if is_retry_of_enabled && self.is_enabled(plugin_id) {
            // If an already-enabled v2 storage plugin lacks a durable migration completion marker
            // in `nexus.db`, run its hash-verified `onEnable` migration hook in migration mode now
            // instead of returning a silent no-op!
            if let (Some(ref engine), Some(ref storage)) =
                (&self.plugin_db, &record.manifest.storage)
            {
                if !record.manifest.lifecycle.on_enable.is_empty() {
                    let completed = engine
                        .plugin_migration_completed(plugin_id)
                        .await
                        .map_err(|e| err_internal(format!("check migration marker: {e}")))?;
                    let upgrade = completed.as_deref().is_some_and(|v|
                        v != record.manifest.version.as_str() && !record.manifest.lifecycle.on_upgrade.is_empty()
                    );
                    if completed.is_none() || upgrade {
                        if let Some(tok) = self.db_token_for(plugin_id) {
                            let hook_bin = resolve_verified_binary(&record)?;
                            let hook_args = if upgrade {
                                record.manifest.lifecycle.on_upgrade.clone()
                            } else {
                                record.manifest.lifecycle.on_enable.clone()
                            };
                            let home = self.nexus_home.clone();
                            let nbin = nexus_bin.to_path_buf();
                            let pid_owned = plugin_id.to_string();
                            let prefix_owned = storage.prefix.clone();
                            let _ = engine.set_migration_mode(plugin_id, true);
                            let registration = self.hook_registration(&record.manifest);
                            let hook_res = tokio::task::spawn_blocking(move || {
                                let extra_args: Vec<&str> =
                                    if yes { vec!["--yes"] } else { Vec::new() };
                                let env_pairs: Vec<(&str, &str)> = vec![
                                    ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                                    ("NEXUS_PLUGIN_PHASE", "retry"),
                                    ("NEXUS_PLUGIN_DB_TOKEN", tok.as_str()),
                                    ("NEXUS_PLUGIN_PREFIX", prefix_owned.as_str()),
                                ];
                                call_lifecycle_hook(
                                    registration,
                                    &hook_bin,
                                    &hook_args,
                                    &home,
                                    &nbin,
                                    &extra_args,
                                    &env_pairs,
                                )
                            })
                            .await
                            .map_err(|e| {
                                let _ = engine.set_migration_mode(plugin_id, false);
                                err_internal(format!("onEnable migration hook task failed: {e}"))
                            })?;
                            let _ = engine.set_migration_mode(plugin_id, false);
                            hook_res?;
                            engine
                                .mark_plugin_migration_completed(plugin_id, &record.manifest.version)
                                .await
                                .map_err(|e| {
                                    err_internal(format!("persist migration completion marker: {e}"))
                                })?;
                            if manifest_provides_memory_mcp_tools(&record.manifest) {
                                self.retire_legacy_memory_service().await.map_err(|e| {
                                    err_internal(format!(
                                        "failed to retire legacy memory service for '{plugin_id}': {e}"
                                    ))
                                })?;
                                let _ = crate::daemon::mcp_hub_client::notify_tools_changed_best_effort(
                                    &self.nexus_home,
                                    &[String::from("memory")],
                                )
                                .await;
                            }
                        }
                    }
                }
            }
            if record.last_failure.is_some() {
                let mut cleared = record.clone();
                cleared.last_failure = None;
                cleared.updated_at = now();
                registry
                    .plugins
                    .insert(plugin_id.to_string(), cleared.clone());
                save_registry(&self.nexus_home, &registry)?;
                return Ok(cleared);
            }
            return Ok(record);
        }

        validate_manifest(&record.manifest)?;
        if let Some(gw_req) = &record.manifest.requires.gateway_permissions {
            verify_gateway_permissions(&self.nexus_home, gw_req).await?;
        }
        check_enable_conflicts(&registry, &record.manifest)?;

        let current_active = self
            .snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone();
        check_dependencies_satisfied(&record.manifest, &current_active)?;

        let staged_binary = resolve_verified_binary(&record)?;
        let bin_rel = validate_relative_path(&record.manifest.binary)?;
        let expected_digest = record
            .manifest
            .files
            .get(&bin_rel.to_string_lossy().into_owned())
            .ok_or_else(|| err_invalid("plugin binary digest missing from manifest"))?;

        // Dry-run storage interop grant derivation BEFORE running onEnable so unsatisfied required
        // consumes or disallowed 0.3.0 cross-plugin write requests fail fast and clean!
        let mut candidate_active = current_active.clone();
        let placeholder = ActivePluginRuntime {
            id: record.id.clone(),
            install_dir: PathBuf::from(&record.install_dir),
            binary_path: staged_binary.clone(),
            activated_binary: None,
            state_dir: record.state_dir.clone(),
            manifest: record.manifest.clone(),
            db_token: None,
        };
        candidate_active.insert(record.id.clone(), placeholder);
        let pre_grants = derive_storage_grants(&candidate_active)?;

        // Activate verified CLI command shims for every manifest-declared command.
        let activated_path = activate_declared_command_shims(
            &self.nexus_home,
            &record.manifest,
            &staged_binary,
            expected_digest,
        )?;

        // Mint boot-scoped DB credential & enable migration mode for `onEnable`.
        let minted_token = if let (Some(ref engine), Some(ref storage)) =
            (&self.plugin_db, &record.manifest.storage)
        {
            let (derived_tables, derived_views) = pre_grants
                .per_consumer
                .get(plugin_id)
                .cloned()
                .unwrap_or_default();
            let pol = PluginDbPolicy {
                plugin_id: plugin_id.to_string(),
                prefix: storage.prefix.clone(),
                tier: record.manifest.tier.to_storage_tier(),
                derived_read_tables: derived_tables,
                derived_read_view_prefixes: derived_views,
                in_migration_hook: true,
                budget_override: None,
                read_deadline_ms: None,
            };
            match engine.issue_credential(pol) {
                Ok(tok) => Some(tok),
                Err(err) => {
                    if let Some(ref p) = activated_path {
                        let _ = fs::remove_file(p);
                    }
                    return Err(err_invalid(format!(
                        "failed to issue DB credential for plugin '{plugin_id}': {err}"
                    )));
                }
            }
        } else {
            None
        };

        // Run `onEnable` hook (blocking subprocess on spawn_blocking) using the SHA-256 verified
        // staged binary.
        if !record.manifest.lifecycle.on_enable.is_empty() {
            let hook_bin = staged_binary.clone();
            let hook_args = record.manifest.lifecycle.on_enable.clone();
            let home = self.nexus_home.clone();
            let nbin = nexus_bin.to_path_buf();
            let pid_owned = plugin_id.to_string();
            let prefix_owned = record
                .manifest
                .storage
                .as_ref()
                .map(|s| s.prefix.clone())
                .unwrap_or_default();
            let tok_owned = minted_token.clone().unwrap_or_default();

            let hook_phase = if is_retry_of_enabled { "retry" } else { "enable" };
            let registration = self.hook_registration(&record.manifest);
            let hook_res = tokio::task::spawn_blocking(move || {
                let extra_args: Vec<&str> = if yes { vec!["--yes"] } else { Vec::new() };
                let mut env_pairs: Vec<(&str, &str)> = vec![
                    ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                    ("NEXUS_PLUGIN_PHASE", hook_phase),
                ];
                if !prefix_owned.is_empty() {
                    env_pairs.push(("NEXUS_PLUGIN_PREFIX", prefix_owned.as_str()));
                }
                if !tok_owned.is_empty() {
                    env_pairs.push(("NEXUS_PLUGIN_DB_TOKEN", tok_owned.as_str()));
                }
                call_lifecycle_hook(
                    registration,
                    &hook_bin,
                    &hook_args,
                    &home,
                    &nbin,
                    &extra_args,
                    &env_pairs,
                )
            })
            .await
            .map_err(|e| err_internal(format!("onEnable hook task failed: {e}")))?;

            if let Err(hook_err) = hook_res {
                // Roll back cleanly: revoke DB credential and remove all activated command shims!
                // If retrying an already desired-enabled plugin, persist the updated failure while
                // keeping `state == Enabled` and the live fail-closed fence active.
                if let Some(ref engine) = self.plugin_db {
                    engine.revoke_credential(plugin_id);
                }
                let mut rollback_rec = record.clone();
                rollback_rec.activated_binary = activated_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned());
                remove_declared_command_shims(&self.nexus_home, &rollback_rec);
                if is_retry_of_enabled {
                    self.record_retry_failure(&mut registry, &record, "retry_migrate", &hook_err.message);
                }
                return Err(hook_err);
            }
        }

        // Disable migration mode now that onEnable finished, and stamp the durable completion
        // marker in `nexus.db` ONLY after `onEnable` returned Ok(()).
        if let (Some(ref engine), true) = (&self.plugin_db, minted_token.is_some()) {
            let _ = engine.set_migration_mode(plugin_id, false);
            if record.manifest.storage.is_some() {
                if let Err(e) = engine
                    .mark_plugin_migration_completed(plugin_id, &record.manifest.version)
                    .await
                {
                    engine.revoke_credential(plugin_id);
                    let mut rollback_rec = record.clone();
                    rollback_rec.activated_binary = activated_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned());
                    remove_declared_command_shims(&self.nexus_home, &rollback_rec);
                    let msg = format!("persist migration completion marker: {e}");
                    if is_retry_of_enabled {
                        self.record_retry_failure(
                            &mut registry,
                            &record,
                            "retry_migration_marker",
                            &msg,
                        );
                    }
                    return Err(err_internal(msg));
                }
            }
        }

        let prev_active = current_active.clone();
        let prev_grants = derive_storage_grants(&prev_active)?;
        let prev_record = record.clone();

        let mut updated = record.clone();
        updated.state = PluginState::Enabled;
        updated.activated_binary = activated_path
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        updated.last_failure = None;
        updated.updated_at = now();
        registry.plugins.insert(plugin_id.to_string(), updated.clone());
        save_registry(&self.nexus_home, &registry)?;

        register_retention_tables(&self.retention_registry, &updated.manifest);

        let mut next_active = current_active;
        next_active.insert(
            plugin_id.to_string(),
            ActivePluginRuntime {
                id: plugin_id.to_string(),
                install_dir: PathBuf::from(&updated.install_dir),
                binary_path: activated_path
                    .clone()
                    .unwrap_or_else(|| staged_binary.clone()),
                activated_binary: activated_path,
                state_dir: updated.state_dir.clone(),
                manifest: updated.manifest.clone(),
                db_token: minted_token,
            },
        );
        let final_grants = derive_storage_grants(&next_active)?;
        self.apply_derived_grants_to_engine(&next_active, &final_grants);
        let provides_memory = manifest_provides_memory_mcp_tools(&updated.manifest);
        if provides_memory {
            self.publish_snapshot_inner(
                next_active,
                final_grants,
                None,
                Some(plugin_id),
                false,
            );
        } else {
            self.publish_snapshot_clearing_boot_failure(next_active, final_grants, plugin_id);
        }

        // T-1923 Slice 2: when enabling & migrating a plugin that provides `memory__` `mcp.tools`,
        // retire the legacy standalone memory service in the SAME activation step (after the plugin
        // is already live so there is zero gap), and roll back plugin activation cleanly if
        // retirement fails so two memory providers never coexist.
        if provides_memory {
            match self.retire_legacy_memory_service().await {
                Ok(retired) => {
                    let _ = crate::daemon::mcp_hub_client::notify_tools_changed_best_effort(
                        &self.nexus_home,
                        &[String::from("memory")],
                    )
                    .await;
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.lifecycle.legacy_memory_service_retired",
                        plugin_id = %plugin_id,
                        phase = "enable",
                        retired = retired,
                        "completed atomic memory plugin activation and legacy service retirement"
                    );
                }
                Err(retire_err) => {
                    self.worker_pool.stop_worker(plugin_id).await;
                    unregister_retention_tables(&self.retention_registry, &updated.manifest);
                    if let Some(ref engine) = self.plugin_db {
                        engine.revoke_credential(plugin_id);
                    }
                    remove_declared_command_shims(&self.nexus_home, &updated);
                    registry
                        .plugins
                        .insert(plugin_id.to_string(), prev_record);
                    let _ = save_registry(&self.nexus_home, &registry);
                    self.apply_derived_grants_to_engine(&prev_active, &prev_grants);
                    self.publish_snapshot_inner(prev_active, prev_grants, None, None, false);
                    let _ = crate::daemon::mcp_hub_client::notify_tools_changed_best_effort(
                        &self.nexus_home,
                        &[],
                    )
                    .await;
                    return Err(err_internal(format!(
                        "failed to retire legacy memory service while enabling '{plugin_id}'; rolled back plugin activation so legacy service remains sole provider: {retire_err}"
                    )));
                }
            }
        }

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.lifecycle.enabled",
            plugin_id = %plugin_id,
            version = %updated.manifest.version,
            "hot-enabled plugin without daemon restart"
        );
        Ok(updated)
    }

    /// Hot-disable an enabled plugin WITHOUT restarting the daemon. Preserves all prefixed tables
    /// in `nexus.db` and `ownedFiles` intact.
    pub async fn disable_plugin(
        &self,
        plugin_id: &str,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        self.change(self.disable_plugin_locked(plugin_id, nexus_bin))
            .await
    }

    async fn disable_plugin_locked(
        &self,
        plugin_id: &str,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let mut registry = load_registry(&self.nexus_home)?;
        let mut record = registry
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;
        if record.state == PluginState::Disabled && !self.is_enabled(plugin_id) {
            return Ok(record);
        }

        let current_active = self
            .snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone();

        // Check if any OTHER active plugin has a required dependency or required consume on this plugin.
        for (other_id, other) in &current_active {
            if other_id == plugin_id {
                continue;
            }
            if other
                .manifest
                .dependencies
                .iter()
                .any(|d| !d.optional && d.plugin == plugin_id)
            {
                return Err(err_conflict(format!(
                    "cannot disable plugin '{plugin_id}': enabled plugin '{other_id}' depends on it"
                )));
            }
            if let Some(ref st) = other.manifest.storage {
                if st
                    .consumes
                    .iter()
                    .any(|c| !c.optional && c.plugin == plugin_id)
                {
                    return Err(err_conflict(format!(
                        "cannot disable plugin '{plugin_id}': enabled plugin '{other_id}' requires its exported storage"
                    )));
                }
            }
        }

        // 1. Atomically remove from live dispatch & lifecycle states FIRST so no new calls enter!
        let mut next_active = current_active.clone();
        let removed_runtime = next_active.remove(plugin_id);
        let next_grants = derive_storage_grants(&next_active)?;
        self.apply_derived_grants_to_engine(&next_active, &next_grants);
        self.publish_snapshot_clearing_boot_failure(next_active, next_grants, plugin_id);

        // Stop any persistent supervised worker immediately so no child process leaks!
        self.worker_pool.stop_worker(plugin_id).await;

        // 2. Run onDisable hook (best-effort if binary exists).
        if !record.manifest.lifecycle.on_disable.is_empty() {
            let bin_path = record
                .activated_binary
                .as_deref()
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(&record.install_dir).join(&record.manifest.binary));
            if bin_path.exists() {
                let hook_args = record.manifest.lifecycle.on_disable.clone();
                let home = self.nexus_home.clone();
                let nbin = nexus_bin.to_path_buf();
                let pid_owned = plugin_id.to_string();
                let tok_owned = removed_runtime
                    .as_ref()
                    .and_then(|r| r.db_token.clone())
                    .unwrap_or_default();
                let _ = tokio::task::spawn_blocking(move || {
                    let mut env_pairs: Vec<(&str, &str)> = vec![
                        ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                        ("NEXUS_PLUGIN_PHASE", "disable"),
                    ];
                    if !tok_owned.is_empty() {
                        env_pairs.push(("NEXUS_PLUGIN_DB_TOKEN", tok_owned.as_str()));
                    }
                    call_lifecycle_hook(None, &bin_path, &hook_args, &home, &nbin, &[], &env_pairs)
                })
                .await;
            }
        }

        // 3. Revoke boot-scoped DB credential immediately & unregister retention entries.
        if let Some(ref engine) = self.plugin_db {
            engine.revoke_credential(plugin_id);
        }
        unregister_retention_tables(&self.retention_registry, &record.manifest);

        // 4. Remove all activated CLI command shims and persist Disabled state (tables & ownedFiles preserved!).
        remove_declared_command_shims(&self.nexus_home, &record);

        record.state = PluginState::Disabled;
        record.activated_binary = None;
        record.last_failure = None;
        record.updated_at = now();
        registry.plugins.insert(plugin_id.to_string(), record.clone());
        save_registry(&self.nexus_home, &registry)?;

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.lifecycle.disabled",
            plugin_id = %plugin_id,
            "hot-disabled plugin without daemon restart (tables preserved)"
        );
        Ok(record)
    }

    /// Hot-upgrade an installed plugin from a local directory or archive WITHOUT restarting the
    /// daemon. On any validation or `onUpgrade` hook failure, the previous version remains active.
    pub async fn upgrade_plugin(
        &self,
        plugin_id: &str,
        source: &str,
        expected_sha256: Option<&str>,
        yes: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let change =
            self.upgrade_plugin_locked(plugin_id, source, expected_sha256, yes, nexus_bin);
        self.switch_on(plugin_id, nexus_bin, change).await
    }

    async fn upgrade_plugin_locked(
        &self,
        plugin_id: &str,
        source: &str,
        expected_sha256: Option<&str>,
        yes: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let mut registry = load_registry(&self.nexus_home)?;
        let old_record = registry
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;
        let was_enabled = old_record.state == PluginState::Enabled;

        let staging =
            plugins_root(&self.nexus_home).join(format!(".upgrade-stage-{}", uuid::Uuid::new_v4()));
        let temp_install = plugins_root(&self.nexus_home)
            .join(format!(".upgrade-inst-{plugin_id}-{}", uuid::Uuid::new_v4()));

        let res = async {
            let pkg_dir = unpack_local_source_to_staging(source, expected_sha256, &staging)?;
            let manifest_path = pkg_dir.join(PLUGIN_MANIFEST_FILENAME);
            let manifest_bytes = read_regular_file_bounded(&manifest_path, MAX_MANIFEST_BYTES)?;
            let new_manifest: PluginManifest = serde_json::from_slice(&manifest_bytes)
                .map_err(|e| err_invalid(format!("invalid {}: {e}", PLUGIN_MANIFEST_FILENAME)))?;
            validate_manifest(&new_manifest)?;

            if new_manifest.id != plugin_id {
                return Err(err_invalid(format!(
                    "upgrade manifest id '{}' does not match target plugin '{plugin_id}'",
                    new_manifest.id
                )));
            }
            if let (Some(old_st), Some(new_st)) = (&old_record.manifest.storage, &new_manifest.storage)
            {
                if old_st.prefix != new_st.prefix {
                    return Err(err_invalid(format!(
                        "plugin '{plugin_id}' cannot change storage prefix from '{}' to '{}' during upgrade",
                        old_st.prefix, new_st.prefix
                    )));
                }
            }
            if let Some(gw_req) = &new_manifest.requires.gateway_permissions {
                verify_gateway_permissions(&self.nexus_home, gw_req).await?;
            }
            check_enable_conflicts(&registry, &new_manifest)?;

            ensure_dir_0700(&temp_install)?;
            atomic_write_0600(&temp_install.join(PLUGIN_MANIFEST_FILENAME), &manifest_bytes)?;
            let bin_rel = validate_relative_path(&new_manifest.binary)?;
            for (rel_str, expected_digest) in &new_manifest.files {
                let rel = validate_relative_path(rel_str)?;
                let src_file = pkg_dir.join(&rel);
                let dst_file = temp_install.join(&rel);
                if let Some(parent) = dst_file.parent() {
                    ensure_dir_0700(parent)?;
                }
                atomic_copy_verified_file(&src_file, &dst_file, expected_digest, rel == bin_rel)?;
            }

            let staged_new_binary = temp_install.join(&bin_rel);
            let current_active = self
                .snapshot
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .clone();

            // Verify dependencies, reverse-dependent minVersions, cycle freedom, and storage
            // grants against the CANDIDATE graph (`next_active`) if currently enabled.
            let mut next_active = current_active.clone();
            let mut minted_new_token: Option<String> = None;
            let pre_grants = if was_enabled {
                let existing_tok = if new_manifest.storage.is_some() {
                    current_active
                        .get(plugin_id)
                        .and_then(|a| a.db_token.clone())
                } else {
                    None
                };
                next_active.insert(
                    plugin_id.to_string(),
                    ActivePluginRuntime {
                        id: plugin_id.to_string(),
                        install_dir: PathBuf::from(&old_record.install_dir),
                        binary_path: staged_new_binary.clone(),
                        activated_binary: old_record.activated_binary.as_deref().map(PathBuf::from),
                        state_dir: new_manifest
                            .state_dir
                            .clone()
                            .unwrap_or_else(|| old_record.state_dir.clone()),
                        manifest: new_manifest.clone(),
                        db_token: existing_tok,
                    },
                );
                // Validate candidate graph: all dependencies satisfied + zero dependency cycles!
                for candidate in next_active.values() {
                    check_dependencies_satisfied(&candidate.manifest, &next_active)?;
                }
                check_dependency_graph_acyclic(&next_active)?;
                Some(derive_storage_grants(&next_active)?)
            } else {
                None
            };

            // Helper to roll back any live DB policy mutation or newly minted credential if any
            // subsequent upgrade step (hook, directory rename, shim install, registry save) fails.
            let rollback_upgrade_policy = |minted: bool| {
                let Some(ref engine) = self.plugin_db else {
                    return;
                };
                if minted {
                    engine.revoke_credential(plugin_id);
                } else if let Some(ref old_storage) = old_record.manifest.storage {
                    let old_prefix = old_storage.prefix.clone();
                    let old_tier = old_record.manifest.tier.to_storage_tier();
                    let _ = engine.update_policy(plugin_id, |pol| {
                        pol.prefix = old_prefix;
                        pol.tier = old_tier;
                        pol.in_migration_hook = false;
                    });
                } else {
                    let _ = engine.set_migration_mode(plugin_id, false);
                }
            };

            // If enabled, run `onUpgrade` (or `onEnable` fallback) in migration mode BEFORE swapping!
            if was_enabled {
                let mut active_token = if new_manifest.storage.is_some() {
                    current_active
                        .get(plugin_id)
                        .and_then(|a| a.db_token.clone())
                } else {
                    None
                };
                if let (Some(ref engine), Some(ref storage)) =
                    (&self.plugin_db, &new_manifest.storage)
                {
                    if active_token.is_none() {
                        let (derived_tables, derived_views) = pre_grants
                            .as_ref()
                            .and_then(|g| g.per_consumer.get(plugin_id))
                            .cloned()
                            .unwrap_or_default();
                        let tok = engine
                            .issue_credential(PluginDbPolicy {
                                plugin_id: plugin_id.to_string(),
                                prefix: storage.prefix.clone(),
                                tier: new_manifest.tier.to_storage_tier(),
                                derived_read_tables: derived_tables,
                                derived_read_view_prefixes: derived_views,
                                in_migration_hook: true,
                                budget_override: None,
                                read_deadline_ms: None,
                            })
                            .map_err(|e| err_invalid(e.to_string()))?;
                        minted_new_token = Some(tok.clone());
                        active_token = Some(tok);
                    } else {
                        let new_tier = new_manifest.tier.to_storage_tier();
                        let _ = engine.update_policy(plugin_id, |pol| {
                            pol.prefix = storage.prefix.clone();
                            pol.tier = new_tier;
                            pol.in_migration_hook = true;
                        });
                    }
                }

                let hook_args = if !new_manifest.lifecycle.on_upgrade.is_empty() {
                    new_manifest.lifecycle.on_upgrade.clone()
                } else {
                    new_manifest.lifecycle.on_enable.clone()
                };
                if !hook_args.is_empty() {
                    let hook_bin = staged_new_binary.clone();
                    let home = self.nexus_home.clone();
                    let nbin = nexus_bin.to_path_buf();
                    let pid_owned = plugin_id.to_string();
                    let old_ver = old_record.manifest.version.clone();
                    let new_ver = new_manifest.version.clone();
                    let tok_owned = active_token.clone().unwrap_or_default();
                    let registration = self.hook_registration(&new_manifest);
                    let hook_res = tokio::task::spawn_blocking(move || {
                        let mut extra_args: Vec<&str> =
                            vec!["--from", old_ver.as_str(), "--to", new_ver.as_str()];
                        if yes {
                            extra_args.push("--yes");
                        }
                        let mut env_pairs: Vec<(&str, &str)> = vec![
                            ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                            ("NEXUS_PLUGIN_PHASE", "upgrade"),
                            ("NEXUS_PLUGIN_OLD_VERSION", old_ver.as_str()),
                            ("NEXUS_PLUGIN_NEW_VERSION", new_ver.as_str()),
                        ];
                        if !tok_owned.is_empty() {
                            env_pairs.push(("NEXUS_PLUGIN_DB_TOKEN", tok_owned.as_str()));
                        }
                        call_lifecycle_hook(
                            registration,
                            &hook_bin,
                            &hook_args,
                            &home,
                            &nbin,
                            &extra_args,
                            &env_pairs,
                        )
                    })
                    .await
                    .map_err(|e| {
                        rollback_upgrade_policy(minted_new_token.is_some());
                        err_internal(format!("onUpgrade hook task failed: {e}"))
                    })?;

                    if let Some(ref engine) = self.plugin_db {
                        let _ = engine.set_migration_mode(plugin_id, false);
                    }
                    if let Err(hook_err) = hook_res {
                        rollback_upgrade_policy(minted_new_token.is_some());
                        return Err(hook_err);
                    }
                } else if let Some(ref engine) = self.plugin_db {
                    let _ = engine.set_migration_mode(plugin_id, false);
                }

                if let Some(entry) = next_active.get_mut(plugin_id) {
                    entry.db_token = active_token;
                }
            }

            // Atomically swap staged directory, keeping `backup_dir` until BOTH shim replacement
            // AND `save_registry` succeed so any failure rolls back `install_dir` AND DB policy!
            let install_dir = plugins_root(&self.nexus_home).join(plugin_id);
            let backup_dir = plugins_root(&self.nexus_home)
                .join(format!(".upgrade-bak-{plugin_id}-{}", uuid::Uuid::new_v4()));
            if install_dir.exists() {
                if let Err(e) = fs::rename(&install_dir, &backup_dir) {
                    if was_enabled {
                        rollback_upgrade_policy(minted_new_token.is_some());
                    }
                    return Err(err_internal(format!(
                        "backup old plugin dir {}: {e}",
                        install_dir.display()
                    )));
                }
            }
            if let Err(e) = fs::rename(&temp_install, &install_dir) {
                if backup_dir.exists() {
                    let _ = fs::rename(&backup_dir, &install_dir);
                }
                if was_enabled {
                    rollback_upgrade_policy(minted_new_token.is_some());
                }
                return Err(err_internal(format!(
                    "swap upgraded plugin dir {}: {e}",
                    install_dir.display()
                )));
            }

            let state_dir = new_manifest
                .state_dir
                .clone()
                .unwrap_or_else(|| old_record.state_dir.clone());
            let final_binary = install_dir.join(&bin_rel);

            let commit_res: Result<(Option<PathBuf>, PluginRecord), ContractError> = (|| {
                validate_state_dir_name(&state_dir)?;
                let activated_path = if was_enabled {
                    let digest = new_manifest
                        .files
                        .get(&bin_rel.to_string_lossy().into_owned())
                        .ok_or_else(|| err_invalid("plugin binary digest missing"))?;
                    let activated = activate_declared_command_shims(
                        &self.nexus_home,
                        &new_manifest,
                        &final_binary,
                        digest,
                    )?;
                    remove_stale_command_shims_after_upgrade(
                        &self.nexus_home,
                        &old_record,
                        &new_manifest,
                    );
                    activated
                } else {
                    None
                };

                let updated = PluginRecord {
                    id: plugin_id.to_string(),
                    state: old_record.state,
                    state_dir: state_dir.clone(),
                    install_dir: install_dir.to_string_lossy().into_owned(),
                    activated_binary: activated_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned()),
                    installed_at: old_record.installed_at,
                    updated_at: now(),
                    last_failure: None,
                    origin: Some(crate::cli::plugin_registry::PLUGIN_ORIGIN_USER.to_string()),
                    origin_note: None,
                    bundled_manifest_digest: None,
                    refresh_warning: None,
                    manifest: new_manifest.clone(),
                };
                registry
                    .plugins
                    .insert(plugin_id.to_string(), updated.clone());
                save_registry(&self.nexus_home, &registry)?;
                Ok((activated_path, updated))
            })();

            let (activated_path, updated) = match commit_res {
                Ok(ok) => {
                    // Persist durable migration completion marker BEFORE removing `backup_dir`
                    // so any marker failure still rolls back cleanly with `backup_dir` intact!
                    if was_enabled && new_manifest.storage.is_some() {
                        if let Some(ref engine) = self.plugin_db {
                            if let Err(e) = engine
                                .mark_plugin_migration_completed(plugin_id, &new_manifest.version)
                                .await
                            {
                                if install_dir.exists() {
                                    let _ = fs::remove_dir_all(&install_dir);
                                }
                                if backup_dir.exists() {
                                    let _ = fs::rename(&backup_dir, &install_dir);
                                }
                                registry
                                    .plugins
                                    .insert(plugin_id.to_string(), old_record.clone());
                                let _ = save_registry(&self.nexus_home, &registry);
                                rollback_upgrade_policy(minted_new_token.is_some());
                                return Err(err_internal(format!(
                                    "persist upgrade migration marker: {e}"
                                )));
                            }
                        }
                    }
                    // Shim replacement, registry save, and migration marker all succeeded; safe to remove backup!
                    let _ = fs::remove_dir_all(&backup_dir);
                    ok
                }
                Err(err) => {
                    // Roll back `install_dir` from `backup_dir` AND restore old DB policy/token!
                    if install_dir.exists() {
                        let _ = fs::remove_dir_all(&install_dir);
                    }
                    if backup_dir.exists() {
                        let _ = fs::rename(&backup_dir, &install_dir);
                    }
                    if was_enabled {
                        rollback_upgrade_policy(minted_new_token.is_some());
                    }
                    return Err(err);
                }
            };

            if was_enabled {
                // If storage was dropped in the upgraded manifest, revoke the old DB token/policy!
                if new_manifest.storage.is_none() {
                    if let Some(ref engine) = self.plugin_db {
                        engine.revoke_credential(plugin_id);
                    }
                }
                unregister_retention_tables(&self.retention_registry, &old_record.manifest);
                register_retention_tables(&self.retention_registry, &new_manifest);
                if let Some(entry) = next_active.get_mut(plugin_id) {
                    entry.install_dir = install_dir;
                    entry.binary_path = activated_path.clone().unwrap_or(final_binary);
                    entry.activated_binary = activated_path;
                    entry.state_dir = state_dir;
                    if new_manifest.storage.is_none() {
                        entry.db_token = None;
                    }
                }
                let final_grants = derive_storage_grants(&next_active)?;
                self.apply_derived_grants_to_engine(&next_active, &final_grants);
                self.publish_snapshot_clearing_boot_failure(next_active, final_grants, plugin_id);
            }

            tracing::info!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "plugin.lifecycle.upgraded",
                plugin_id = %plugin_id,
                old_version = %old_record.manifest.version,
                new_version = %updated.manifest.version,
                "hot-upgraded plugin without daemon restart"
            );
            Ok(updated)
        }
        .await;

        if staging.exists() {
            let _ = fs::remove_dir_all(&staging);
        }
        if temp_install.exists() {
            let _ = fs::remove_dir_all(&temp_install);
        }
        res
    }

    /// Hot-remove a plugin WITHOUT restarting the daemon.
    ///
    /// Preserves all prefixed tables in `nexus.db`, `ownedFiles`, and `state_dir` unless
    /// `purge_data` is explicitly `true`.
    pub async fn remove_plugin(
        &self,
        plugin_id: &str,
        purge_data: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        self.change(self.remove_plugin_locked(plugin_id, purge_data, nexus_bin))
            .await
    }

    async fn remove_plugin_locked(
        &self,
        plugin_id: &str,
        purge_data: bool,
        nexus_bin: &Path,
    ) -> Result<PluginRecord, ContractError> {
        let mut registry = load_registry(&self.nexus_home)?;
        let record = registry
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;

        if record.state == PluginState::Enabled || self.is_enabled(plugin_id) {
            self.disable_plugin_locked(plugin_id, nexus_bin).await?;
            registry = load_registry(&self.nexus_home)?;
        }

        if !record.manifest.lifecycle.on_remove.is_empty() {
            let staged_bin = PathBuf::from(&record.install_dir).join(&record.manifest.binary);
            if staged_bin.exists() {
                let hook_args = record.manifest.lifecycle.on_remove.clone();
                let home = self.nexus_home.clone();
                let nbin = nexus_bin.to_path_buf();
                let pid_owned = plugin_id.to_string();
                let _ = tokio::task::spawn_blocking(move || {
                    call_lifecycle_hook(
                        None,
                        &staged_bin,
                        &hook_args,
                        &home,
                        &nbin,
                        &[],
                        &[
                            ("NEXUS_PLUGIN_ID", pid_owned.as_str()),
                            ("NEXUS_PLUGIN_PHASE", "remove"),
                        ],
                    )
                })
                .await;
            }
        }

        // Verify ownership & perform purge BEFORE deleting the registry entry so any purge
        // failure preserves retry state and never drops another installed plugin's data!
        if purge_data {
            for (other_id, other_rec) in &registry.plugins {
                if other_id == plugin_id {
                    continue;
                }
                if let (Some(p_a), Some(p_b)) = (
                    record.manifest.storage.as_ref().map(|s| s.prefix.as_str()),
                    other_rec
                        .manifest
                        .storage
                        .as_ref()
                        .map(|s| s.prefix.as_str()),
                ) {
                    if p_a == p_b || p_a.starts_with(p_b) || p_b.starts_with(p_a) {
                        return Err(err_conflict(format!(
                            "refusing to purge prefix '{p_a}' for '{plugin_id}': conflicts with installed plugin '{other_id}' prefix '{p_b}'"
                        )));
                    }
                }
                if let (Some(st_a), Some(st_b)) = (
                    record.manifest.storage.as_ref(),
                    other_rec.manifest.storage.as_ref(),
                ) {
                    for f in &st_a.owned_files {
                        if st_b.owned_files.iter().any(|o| o.file == f.file) {
                            return Err(err_conflict(format!(
                                "refusing to purge ownedFile '{}' for '{plugin_id}': also declared by '{other_id}'",
                                f.file
                            )));
                        }
                    }
                }
                if other_rec.state_dir == record.state_dir {
                    return Err(err_conflict(format!(
                        "refusing to purge stateDir '{}' for '{plugin_id}': also owned by '{other_id}'",
                        record.state_dir
                    )));
                }
            }

            // 1. Drop all prefixed tables/views/indexes from nexus.db via core-priority writer queue.
            if let (Some(ref engine), Some(ref storage)) =
                (&self.plugin_db, &record.manifest.storage)
            {
                engine
                    .drop_plugin_prefix(&storage.prefix)
                    .await
                    .map_err(|e| {
                        err_internal(format!(
                            "purge prefixed tables for plugin '{plugin_id}': {e}"
                        ))
                    })?;
                let _ = engine.clear_plugin_migration_completed(plugin_id).await;
            }
            // 2. Delete declared ownedFiles (strictly re-validated against allowlist, non-symlink).
            if let Some(ref storage) = record.manifest.storage {
                for owned in &storage.owned_files {
                    if !ALLOWED_PLUGIN_OWNED_FILES.contains(&owned.file.as_str())
                        || !is_owned_file_permitted(
                            &record.manifest.id,
                            record.manifest.tier,
                            &owned.file,
                        )
                    {
                        continue;
                    }
                    for suffix in ["", "-wal", "-shm"] {
                        let p = self.nexus_home.join(format!("{}{suffix}", owned.file));
                        if let Ok(meta) = fs::symlink_metadata(&p) {
                            if !meta.file_type().is_symlink() && meta.file_type().is_file() {
                                fs::remove_file(&p).map_err(|e| {
                                    err_internal(format!(
                                        "purge ownedFile '{}' for plugin '{plugin_id}': {e}",
                                        p.display()
                                    ))
                                })?;
                            }
                        }
                    }
                }
            }
            // 3. Delete plugin state_dir under NEXUS_HOME (refuse symlinks before canonicalize!).
            let safe_state_dir = validate_state_dir_name(&record.state_dir)?;
            let data_dir = self.nexus_home.join(&safe_state_dir);
            if let Ok(meta) = fs::symlink_metadata(&data_dir) {
                if !meta.file_type().is_symlink() && meta.file_type().is_dir() {
                    if let (Ok(canonical_home), Ok(canonical_data)) = (
                        fs::canonicalize(&self.nexus_home),
                        fs::canonicalize(&data_dir),
                    ) {
                        if canonical_data != canonical_home
                            && canonical_data.starts_with(&canonical_home)
                        {
                            fs::remove_dir_all(&canonical_data).map_err(|e| {
                                err_internal(format!(
                                    "purge stateDir '{}' for plugin '{plugin_id}': {e}",
                                    canonical_data.display()
                                ))
                            })?;
                        }
                    }
                }
            }
        }

        let install_dir = plugins_root(&self.nexus_home).join(plugin_id);
        if install_dir.exists() {
            fs::remove_dir_all(&install_dir).map_err(|e| {
                err_internal(format!(
                    "remove plugin install dir {}: {e}",
                    install_dir.display()
                ))
            })?;
        }

        registry.plugins.remove(plugin_id);
        save_registry(&self.nexus_home, &registry)?;
        self.snapshot
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .failed_boot_plugins
            .remove(plugin_id);

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.lifecycle.removed",
            plugin_id = %plugin_id,
            purge = purge_data,
            "removed plugin without daemon restart"
        );
        Ok(record)
    }

    fn apply_derived_grants_to_engine(
        &self,
        active: &BTreeMap<String, ActivePluginRuntime>,
        grants: &GrantDerivationResult,
    ) {
        let Some(ref engine) = self.plugin_db else {
            return;
        };
        for (plugin_id, entry) in active {
            if entry.manifest.storage.is_none() {
                engine.revoke_credential(plugin_id);
                continue;
            }
            let (tables, views) = grants
                .per_consumer
                .get(plugin_id)
                .cloned()
                .unwrap_or_default();
            let tier = entry.manifest.tier.to_storage_tier();
            let _ = engine.update_policy(plugin_id, |pol| {
                pol.tier = tier;
                pol.derived_read_tables = tables;
                pol.derived_read_view_prefixes = views;
            });
        }
    }

    fn publish_snapshot(
        &self,
        active: BTreeMap<String, ActivePluginRuntime>,
        grants: GrantDerivationResult,
        replace_failed_boot: Option<BTreeMap<String, FailedBootPlugin>>,
    ) {
        self.publish_snapshot_inner(active, grants, replace_failed_boot, None, true);
    }

    fn publish_snapshot_inner(
        &self,
        active: BTreeMap<String, ActivePluginRuntime>,
        grants: GrantDerivationResult,
        replace_failed_boot: Option<BTreeMap<String, FailedBootPlugin>>,
        clear_failed_boot_id: Option<&str>,
        notify_hub_async: bool,
    ) {
        let mut dispatch: HashMap<ExtensionPointKind, Vec<ResolvedExtensionBinding>> =
            HashMap::new();
        let mut lifecycle_states: BTreeMap<String, RegisteredLifecycleState> = BTreeMap::new();

        for (pid, entry) in &active {
            let display_name = entry
                .manifest
                .display_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            for b in &entry.manifest.provides {
                let ceiling = b.point.default_timeout_ceiling_ms();
                dispatch
                    .entry(b.point)
                    .or_default()
                    .push(ResolvedExtensionBinding {
                        plugin_id: pid.clone(),
                        plugin_display_name: display_name.clone(),
                        binary_path: entry.binary_path.clone(),
                        binding: b.clone(),
                        effective_timeout_ms: b.timeout_ms.min(ceiling),
                    });
            }
            for hook in &entry.manifest.hooks {
                let Some(point) = ExtensionPointKind::for_hook(&hook.hook) else {
                    continue;
                };
                dispatch
                    .entry(point)
                    .or_default()
                    .push(ResolvedExtensionBinding {
                        plugin_id: pid.clone(),
                        plugin_display_name: display_name.clone(),
                        binary_path: entry.binary_path.clone(),
                        binding: PluginExtensionPointBinding {
                            point,
                            rpc: hook.rpc.clone(),
                            transport: hook.transport,
                            order: 0,
                            timeout_ms: hook.timeout_ms,
                            fail_mode: PluginFailMode::Open,
                            tool_prefix: None,
                            include_body: false,
                            max_body_bytes: None,
                        },
                        effective_timeout_ms: hook
                            .timeout_ms
                            .min(point.default_timeout_ceiling_ms()),
                    });
            }
            for st in &entry.manifest.lifecycle_states {
                lifecycle_states.insert(
                    st.name.clone(),
                    RegisteredLifecycleState {
                        plugin_id: pid.clone(),
                        name: st.name.clone(),
                        label: st.label.clone(),
                        category: st.category.clone(),
                        description: st.description.clone(),
                    },
                );
            }
        }
        // Deterministic ascending `(order, plugin_id)` sort on every extension point.
        for list in dispatch.values_mut() {
            list.sort_by(|a, b| {
                a.binding
                    .order
                    .cmp(&b.binding.order)
                    .then_with(|| a.plugin_id.cmp(&b.plugin_id))
            });
        }

        let mcp_sig = |map: &HashMap<ExtensionPointKind, Vec<ResolvedExtensionBinding>>,
                       entries: &BTreeMap<String, ActivePluginRuntime>| {
            map.get(&ExtensionPointKind::McpTools)
                .map(|list| {
                    list.iter()
                        .map(|b| {
                            let ver = entries
                                .get(&b.plugin_id)
                                .map(|rt| rt.manifest.version.clone())
                                .unwrap_or_default();
                            (
                                b.plugin_id.clone(),
                                ver,
                                b.binding.rpc.clone(),
                                b.binding.tool_prefix.clone(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };

        let identities_active_in = |map: &BTreeMap<String, ActivePluginRuntime>| -> bool {
            map.values().any(|entry| {
                entry
                    .manifest
                    .capabilities
                    .iter()
                    .any(|c| c == crate::cli::plugin_registry::IDENTITIES_CARRIER_CAPABILITY)
                    || entry
                        .manifest
                        .storage
                        .as_ref()
                        .is_some_and(|s| s.exports.iter().any(|e| e.name == "identities_directory_v1"))
            })
        };

        let mut snap = self.snapshot.write().unwrap_or_else(|p| p.into_inner());
        let prev_mcp = mcp_sig(&snap.dispatch, &snap.active);
        let next_mcp = mcp_sig(&dispatch, &active);
        let mcp_tools_changed = prev_mcp != next_mcp;
        let prev_identities_active = identities_active_in(&snap.active);
        let next_identities_active = identities_active_in(&active);
        let identities_presence_changed = prev_identities_active != next_identities_active;
        let mut failed_boot_plugins = replace_failed_boot
            .unwrap_or_else(|| snap.failed_boot_plugins.clone());
        if let Some(cleared) = clear_failed_boot_id {
            failed_boot_plugins.remove(cleared);
        }
        *snap = PluginRuntimeSnapshot {
            active,
            dispatch,
            lifecycle_states,
            derived_grants: grants.grants,
            denied_grants: grants.denials,
            failed_boot_plugins,
        };
        // Clear the temporary early token only AFTER the final snapshot is installed
        // (while still holding `snap`) so concurrent readers never see a transient None gap.
        *self
            .early_proxy_routing_token
            .write()
            .unwrap_or_else(|p| p.into_inner()) = None;
        drop(snap);
        self.lifecycle_generation
            .send_modify(|g| *g = g.wrapping_add(1));

        if identities_presence_changed {
            if let Some(publisher) = self
                .gateway_stream
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
            {
                publisher.publish_plugin_changed("identities", next_identities_active);
            }
        }

        // T-1923 Slice 2: broadcast `notifications/tools/list_changed` through the single
        // MCP Hub plugin over plugin IPC (`hub.sock`) whenever enabled `mcp.tools` plugins change,
        // passing provider IDs derived from enabled `toolPrefix` values so superseded dynamic
        // providers are retired immediately without a two-provider window.
        if notify_hub_async && mcp_tools_changed {
            if let Some(publisher) = self
                .gateway_stream
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
            {
                publisher.publish_mcp_hub_changed("tools", None, None, "tools.notify_changed");
            }
            let superseded_provider_ids: Vec<String> = next_mcp
                .iter()
                .filter_map(|(_, _, _, prefix)| {
                    prefix
                        .as_deref()
                        .and_then(|p| p.strip_suffix("__"))
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .collect();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let nexus_home = self.nexus_home.clone();
                handle.spawn(async move {
                    let _ = crate::daemon::mcp_hub_client::notify_tools_changed_best_effort(
                        &nexus_home,
                        &superseded_provider_ids,
                    )
                    .await;
                });
            }
        }
    }

    fn publish_snapshot_clearing_boot_failure(
        &self,
        active: BTreeMap<String, ActivePluginRuntime>,
        grants: GrantDerivationResult,
        cleared_plugin_id: &str,
    ) {
        let mut next_failed = self
            .snapshot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .failed_boot_plugins
            .clone();
        next_failed.remove(cleared_plugin_id);
        self.publish_snapshot(active, grants, Some(next_failed));
    }

    fn record_retry_failure(
        &self,
        registry: &mut crate::cli::plugin_registry::PluginRegistryFile,
        record: &PluginRecord,
        phase: &str,
        reason: &str,
    ) {
        let failure = PluginFailureRecord {
            reason: reason.to_string(),
            phase: phase.to_string(),
            failed_at: now(),
            version: record.manifest.version.clone(),
        };
        if let Some(entry) = registry.plugins.get_mut(&record.id) {
            entry.state = PluginState::Enabled;
            entry.last_failure = Some(failure);
            entry.updated_at = now();
            let _ = save_registry(&self.nexus_home, registry);
        }
        let fail_closed_points: Vec<ExtensionPointKind> = record
            .manifest
            .provides
            .iter()
            .filter(|b| b.fail_mode == PluginFailMode::Closed)
            .map(|b| b.point)
            .collect();
        self.snapshot
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .failed_boot_plugins
            .insert(
                record.id.clone(),
                FailedBootPlugin {
                    plugin_id: record.id.clone(),
                    reason: reason.to_string(),
                    fail_closed_points,
                },
            );
    }
}

fn record_boot_failure(
    failed: &mut BTreeMap<String, FailedBootPlugin>,
    persisted: &mut BTreeMap<String, PluginFailureRecord>,
    rec: &PluginRecord,
    phase: &str,
    reason: String,
) {
    let fail_closed_points: Vec<ExtensionPointKind> = rec
        .manifest
        .provides
        .iter()
        .filter(|b| b.fail_mode == PluginFailMode::Closed)
        .map(|b| b.point)
        .collect();
    persisted.insert(
        rec.id.clone(),
        PluginFailureRecord {
            reason: reason.clone(),
            phase: phase.to_string(),
            failed_at: now(),
            version: rec.manifest.version.clone(),
        },
    );
    failed.insert(
        rec.id.clone(),
        FailedBootPlugin {
            plugin_id: rec.id.clone(),
            reason,
            fail_closed_points,
        },
    );
}

fn resolve_verified_binary(record: &PluginRecord) -> Result<PathBuf, ContractError> {
    let install_root = PathBuf::from(&record.install_dir);
    let bin_rel = validate_relative_path(&record.manifest.binary)?;
    let bin_key = bin_rel.to_string_lossy().replace('\\', "/");
    if !record.manifest.files.contains_key(&bin_key) {
        return Err(err_invalid("plugin binary digest missing from manifest"));
    }
    for (rel_str, expected_digest) in &record.manifest.files {
        let rel = validate_relative_path(rel_str)?;
        let staged_file = install_root.join(&rel);
        let actual = sha256_file(&staged_file)?;
        if !actual.eq_ignore_ascii_case(expected_digest) {
            return Err(err_invalid(format!(
                "staged plugin file '{}' SHA-256 mismatch for '{}'",
                rel_str, record.id
            )));
        }
    }
    Ok(install_root.join(&bin_rel))
}

fn check_dependencies_satisfied(
    manifest: &PluginManifest,
    active: &BTreeMap<String, ActivePluginRuntime>,
) -> Result<(), ContractError> {
    for dep in &manifest.dependencies {
        if dep.plugin == "core" {
            continue;
        }
        let Some(provider) = active.get(&dep.plugin) else {
            if dep.optional {
                continue;
            }
            return Err(err_conflict(format!(
                "plugin '{}' requires dependency '{}' to be enabled first",
                manifest.id, dep.plugin
            )));
        };
        if let Some(ref min_raw) = dep.min_version {
            let required = semver::Version::parse(min_raw.trim())
                .map_err(|e| err_invalid(format!("invalid minVersion '{min_raw}': {e}")))?;
            let actual = semver::Version::parse(provider.manifest.version.trim())
                .map_err(|e| err_internal(format!("invalid provider version: {e}")))?;
            if actual < required {
                if dep.optional {
                    continue;
                }
                return Err(err_conflict(format!(
                    "plugin '{}' requires '{}' >= {}, found {}",
                    manifest.id, dep.plugin, required, actual
                )));
            }
        }
    }
    Ok(())
}

/// Runs a program of the plugin at a point of its own life, with a line in the log.
type HookRegistration = (Arc<PluginWorkerPool>, String, String);

fn call_lifecycle_hook(
    registration: Option<HookRegistration>,
    binary: &Path,
    hook_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
    extra_args: &[&str],
    extra_env: &[(&str, &str)],
) -> Result<(), ContractError> {
    if hook_args.is_empty() {
        return Ok(());
    }
    let env = |name: &str| {
        let found = extra_env.iter().find(|(key, _)| *key == name);
        found.map_or("", |(_, value)| *value)
    };
    let rpc = hook_args.join(" ");
    let call = PluginCall::new(env("NEXUS_PLUGIN_ID"), env("NEXUS_PLUGIN_PHASE"), &rpc);
    let result = run_lifecycle_hook_with_env(
        binary, hook_args, nexus_home, nexus_bin, extra_args, extra_env,
        |pid| registration.map(|(pool, id, digest)| pool.track_pinned(pid, &id, binary, digest)),
    );
    match &result {
        Ok(()) => call.ended(Ended::Done, "ok"),
        Err(_) => call.ended(Ended::Failed, "error"),
    }
    result
}

/// Detect dependency cycles across the candidate active plugin graph using 3-color DFS.
fn check_dependency_graph_acyclic(
    active: &BTreeMap<String, ActivePluginRuntime>,
) -> Result<(), ContractError> {
    fn dfs<'a>(
        node: &'a str,
        active: &'a BTreeMap<String, ActivePluginRuntime>,
        visiting: &mut HashSet<&'a str>,
        visited: &mut HashSet<&'a str>,
    ) -> Result<(), ContractError> {
        if visited.contains(node) {
            return Ok(());
        }
        if !visiting.insert(node) {
            return Err(err_conflict(format!(
                "cyclic plugin dependency detected involving '{node}'"
            )));
        }
        if let Some(entry) = active.get(node) {
            for dep in &entry.manifest.dependencies {
                if dep.plugin == "core" {
                    continue;
                }
                if active.contains_key(&dep.plugin) {
                    dfs(&dep.plugin, active, visiting, visited)?;
                }
            }
        }
        visiting.remove(node);
        visited.insert(node);
        Ok(())
    }

    let mut visiting = HashSet::new();
    let mut visited = HashSet::new();
    for id in active.keys() {
        dfs(id.as_str(), active, &mut visiting, &mut visited)?;
    }
    Ok(())
}

/// The plugins that are switched on and name this hook.
pub(crate) fn listeners_in_registry(
    nexus_home: &Path,
    hook: &str,
) -> Result<Vec<String>, ContractError> {
    let plugins = load_registry(nexus_home)?.plugins;
    Ok(plugins
        .into_values()
        .filter(|record| {
            record.state == PluginState::Enabled
                && record.manifest.hooks.iter().any(|named| named.hook == hook)
        })
        .map(|record| record.id)
        .collect())
}

/// Lens-style automatic storage interop grant derivation (`exports` ∩ `consumes`).
/// Enforces read-only cross-plugin access in 0.3.0 while recognizing `read_write` fields in v2.
fn derive_storage_grants(
    active: &BTreeMap<String, ActivePluginRuntime>,
) -> Result<GrantDerivationResult, ContractError> {
    let mut grants = Vec::new();
    let mut denials = Vec::new();
    let mut per_consumer: HashMap<String, (HashSet<String>, HashMap<String, String>)> =
        HashMap::new();

    for (consumer_id, consumer) in active {
        let Some(ref storage) = consumer.manifest.storage else {
            continue;
        };
        for con in &storage.consumes {
            // Core shared read-only views
            if con.plugin == "core" {
                if !CORE_SHARED_READ_VIEWS.contains(&con.name.as_str())
                    || con.access != PluginStorageAccess::Read
                {
                    let reason = "unsupported core shared view or access mode".to_string();
                    log_grant_denied(consumer_id, "core", &con.name, con.access, &reason, con.optional);
                    denials.push(DeniedStorageGrant {
                        consumer_plugin: consumer_id.clone(),
                        producer_plugin: "core".into(),
                        name: con.name.clone(),
                        requested_access: con.access,
                        reason: reason.clone(),
                        optional: con.optional,
                    });
                    if !con.optional {
                        return Err(err_invalid(format!(
                            "plugin '{consumer_id}' core shared view grant '{}' denied: {reason}",
                            con.name
                        )));
                    }
                    continue;
                }
                let entry = per_consumer.entry(consumer_id.clone()).or_default();
                entry.0.insert(con.name.clone());
                let grant = DerivedStorageGrant {
                    consumer_plugin: consumer_id.clone(),
                    producer_plugin: "core".into(),
                    name: con.name.clone(),
                    kind: PluginStorageObjectKind::View,
                    access: PluginStorageAccess::Read,
                    schema_version: 1,
                };
                log_grant_derived(&grant);
                grants.push(grant);
                continue;
            }

            // Cross-plugin interop: 0.3.0 enforces read-only even when producer declares read_write.
            if con.access == PluginStorageAccess::ReadWrite {
                let reason = "cross_plugin_write_not_enabled_in_0.3.0".to_string();
                log_grant_denied(
                    consumer_id,
                    &con.plugin,
                    &con.name,
                    con.access,
                    &reason,
                    con.optional,
                );
                denials.push(DeniedStorageGrant {
                    consumer_plugin: consumer_id.clone(),
                    producer_plugin: con.plugin.clone(),
                    name: con.name.clone(),
                    requested_access: con.access,
                    reason: reason.clone(),
                    optional: con.optional,
                });
                if !con.optional {
                    return Err(err_invalid(format!(
                        "plugin '{consumer_id}' requested read_write on '{}.{}': {reason}",
                        con.plugin, con.name
                    )));
                }
                continue;
            }

            let Some(producer) = active.get(&con.plugin) else {
                let reason = format!("producer plugin '{}' is not enabled", con.plugin);
                log_grant_denied(
                    consumer_id,
                    &con.plugin,
                    &con.name,
                    con.access,
                    &reason,
                    con.optional,
                );
                denials.push(DeniedStorageGrant {
                    consumer_plugin: consumer_id.clone(),
                    producer_plugin: con.plugin.clone(),
                    name: con.name.clone(),
                    requested_access: con.access,
                    reason: reason.clone(),
                    optional: con.optional,
                });
                if !con.optional {
                    return Err(err_conflict(format!(
                        "plugin '{consumer_id}' storage grant '{}.{}' denied: {reason}",
                        con.plugin, con.name
                    )));
                }
                continue;
            };

            let producer_storage = producer.manifest.storage.as_ref();
            let matching_export = producer_storage
                .and_then(|s| s.exports.iter().find(|e| e.name == con.name));
            let Some(export) = matching_export else {
                let reason = format!(
                    "producer '{}' does not export storage object '{}'",
                    con.plugin, con.name
                );
                log_grant_denied(
                    consumer_id,
                    &con.plugin,
                    &con.name,
                    con.access,
                    &reason,
                    con.optional,
                );
                denials.push(DeniedStorageGrant {
                    consumer_plugin: consumer_id.clone(),
                    producer_plugin: con.plugin.clone(),
                    name: con.name.clone(),
                    requested_access: con.access,
                    reason: reason.clone(),
                    optional: con.optional,
                });
                if !con.optional {
                    return Err(err_conflict(format!(
                        "plugin '{consumer_id}' storage grant '{}.{}' denied: {reason}",
                        con.plugin, con.name
                    )));
                }
                continue;
            };

            let min_schema = con.min_schema_version.unwrap_or(1);
            if export.schema_version < min_schema {
                let reason = format!(
                    "producer '{}' export '{}' schemaVersion {} < required {}",
                    con.plugin, con.name, export.schema_version, min_schema
                );
                log_grant_denied(
                    consumer_id,
                    &con.plugin,
                    &con.name,
                    con.access,
                    &reason,
                    con.optional,
                );
                denials.push(DeniedStorageGrant {
                    consumer_plugin: consumer_id.clone(),
                    producer_plugin: con.plugin.clone(),
                    name: con.name.clone(),
                    requested_access: con.access,
                    reason: reason.clone(),
                    optional: con.optional,
                });
                if !con.optional {
                    return Err(err_conflict(format!(
                        "plugin '{consumer_id}' storage grant '{}.{}' denied: {reason}",
                        con.plugin, con.name
                    )));
                }
                continue;
            }

            let entry = per_consumer.entry(consumer_id.clone()).or_default();
            entry.0.insert(export.name.clone());
            if export.kind == PluginStorageObjectKind::View {
                if let Some(p_st) = producer_storage {
                    entry.1.insert(export.name.clone(), p_st.prefix.clone());
                }
            }
            let grant = DerivedStorageGrant {
                consumer_plugin: consumer_id.clone(),
                producer_plugin: con.plugin.clone(),
                name: export.name.clone(),
                kind: export.kind,
                access: PluginStorageAccess::Read,
                schema_version: export.schema_version,
            };
            log_grant_derived(&grant);
            grants.push(grant);
        }
    }

    Ok(GrantDerivationResult {
        grants,
        denials,
        per_consumer,
    })
}

fn log_grant_derived(grant: &DerivedStorageGrant) {
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "plugin.storage.grant_derived",
        consumer = %grant.consumer_plugin,
        producer = %grant.producer_plugin,
        object = %grant.name,
        kind = ?grant.kind,
        access = ?grant.access,
        schema_version = grant.schema_version,
        "derived read-only storage interop grant from plugin manifests"
    );
}

fn log_grant_denied(
    consumer: &str,
    producer: &str,
    object: &str,
    requested_access: PluginStorageAccess,
    reason: &str,
    optional: bool,
) {
    tracing::warn!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "plugin.storage.grant_denied",
        consumer = %consumer,
        producer = %producer,
        object = %object,
        requested_access = ?requested_access,
        reason = %reason,
        optional = optional,
        "denied storage interop grant"
    );
}

fn register_retention_tables(registry_lock: &RwLock<RetentionRegistry>, manifest: &PluginManifest) {
    let Some(ref storage) = manifest.storage else {
        return;
    };
    let mut reg = registry_lock.write().unwrap_or_else(|p| p.into_inner());
    for (table, spec) in &storage.tables {
        let class = match spec.retention {
            PluginTableRetentionMode::Keep => RetentionClass::Keep,
            PluginTableRetentionMode::Days14 => {
                if let Some(ref col) = spec.timestamp_column {
                    RetentionClass::Days14 {
                        timestamp_column: col.clone(),
                    }
                } else {
                    RetentionClass::Keep
                }
            }
        };
        let _ = reg.register(table.clone(), class);
    }
}

fn unregister_retention_tables(
    registry_lock: &RwLock<RetentionRegistry>,
    manifest: &PluginManifest,
) {
    let Some(ref storage) = manifest.storage else {
        return;
    };
    let mut reg = registry_lock.write().unwrap_or_else(|p| p.into_inner());
    for table in storage.tables.keys() {
        reg.unregister(table);
    }
}

fn topological_order_records(mut records: Vec<PluginRecord>) -> Vec<PluginRecord> {
    records.sort_by(|a, b| a.id.cmp(&b.id));
    let by_id: HashMap<String, PluginRecord> =
        records.into_iter().map(|r| (r.id.clone(), r)).collect();
    let mut visited: HashSet<String> = HashSet::new();
    let mut visiting: HashSet<String> = HashSet::new();
    let mut out: Vec<PluginRecord> = Vec::with_capacity(by_id.len());

    fn visit(
        id: &str,
        by_id: &HashMap<String, PluginRecord>,
        visited: &mut HashSet<String>,
        visiting: &mut HashSet<String>,
        out: &mut Vec<PluginRecord>,
    ) {
        if visited.contains(id) || visiting.contains(id) {
            return;
        }
        visiting.insert(id.to_string());
        if let Some(rec) = by_id.get(id) {
            let mut deps: Vec<&str> = rec
                .manifest
                .dependencies
                .iter()
                .map(|d| d.plugin.as_str())
                .collect();
            if let Some(ref st) = rec.manifest.storage {
                for c in &st.consumes {
                    if c.plugin != "core" {
                        deps.push(c.plugin.as_str());
                    }
                }
            }
            deps.sort_unstable();
            deps.dedup();
            for dep in deps {
                if by_id.contains_key(dep) {
                    visit(dep, by_id, visited, visiting, out);
                }
            }
            visiting.remove(id);
            visited.insert(id.to_string());
            out.push(rec.clone());
        }
    }

    let mut ids: Vec<String> = by_id.keys().cloned().collect();
    ids.sort();
    for id in ids {
        visit(&id, &by_id, &mut visited, &mut visiting, &mut out);
    }
    out
}

/// Convert a [`PluginLifecycleStateSpec`] list for diagnostics.
pub fn lifecycle_state_names(specs: &[PluginLifecycleStateSpec]) -> Vec<&str> {
    specs.iter().map(|s| s.name.as_str()).collect()
}
