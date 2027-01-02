//! T-1866 Slice 3 daemon control IPC handlers for zero-restart plugin lifecycle:
//! - `plugin.list`
//! - `plugin.lifecycle_states`
//! - `plugin.enable`
//! - `plugin.disable`
//! - `plugin.upgrade`
//! - `plugin.remove`
//!
//! Mutating lifecycle methods are strictly restricted to local human operator authority
//! (`is_local_operator` with local locality and no agent identity). Every agent session —
//! including `Tier::Admin` — is denied.

use serde::Deserialize;
use serde_json::{json, Value};

use super::*;

pub(super) fn is_plugin_control_method(method: &str) -> bool {
    matches!(
        method,
        "plugin.list"
            | "plugin.lifecycle_states"
            | "plugin.enable"
            | "plugin.retry"
            | "plugin.disable"
            | "plugin.upgrade"
            | "plugin.remove"
            | "plugin.db.capability_token"
            | "plugin.legacy.export_identities"
            | "plugin.legacy.export_accounts"
            | "plugin.legacy.export_proxy_grants"
            | "plugin.legacy.export_gateway_store"
            | "plugin.proxy.evaluate_request"
            | "plugin.proxy.evaluate_response"
            | "proxy.mode.get"
            | "proxy.status"
            | "proxy.exchange.stop"
            | "proxy.raw_stream.read"
            | "local.proxy.utility_codex_route"
            | "plugin.cli.verify_caller_tier"
    )
}

pub(super) fn extract_plugin_token<'a>(
    params: &'a Value,
    caller: Option<&'a DaemonIpcCaller>,
) -> Option<&'a str> {
    params
        .get("pluginToken")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            caller
                .and_then(|c| c.client_key.as_deref())
                .filter(|k| k.starts_with(nexus_store::PLUGIN_CREDENTIAL_PREFIX))
        })
}

pub(super) fn authenticated_plugin_has_capability(
    state: &AppState,
    params: &Value,
    caller: Option<&DaemonIpcCaller>,
    capability: &str,
) -> bool {
    extract_plugin_token(params, caller)
        .and_then(|tok| state.plugin_db.as_ref().map(|db| (db, tok)))
        .is_some_and(|(db, tok)| {
            db.authenticate(tok).is_ok_and(|p| {
                state
                    .plugin_manager
                    .plugin_has_capability(&p.plugin_id, capability)
            })
        })
}

/// Extract ONLY `HOME` from a NUL-separated `/proc/<pid>/environ` buffer.
/// Never retains, logs, or returns any other environment variable.
pub fn parse_home_only_from_proc_environ(raw: &[u8]) -> Option<String> {
    for entry in raw.split(|&b| b == 0) {
        if let Some(val) = entry.strip_prefix(b"HOME=") {
            let text = std::str::from_utf8(val).ok()?.trim();
            if !text.is_empty() && !text.bytes().any(|b| b.is_ascii_control()) {
                return Some(text.to_string());
            }
            return None;
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn read_process_home_only(os_pid: u32) -> Option<String> {
    use std::io::Read as _;
    let path = format!("/proc/{os_pid}/environ");
    let file = std::fs::File::open(path).ok()?;
    let mut buf = Vec::with_capacity(8192);
    file.take(256 * 1024).read_to_end(&mut buf).ok()?;
    parse_home_only_from_proc_environ(&buf)
}

#[cfg(not(target_os = "linux"))]
fn read_process_home_only(_os_pid: u32) -> Option<String> {
    None
}

fn cached_process_home_only(session_id: &str, os_pid: u32) -> Option<String> {
    static CACHE: std::sync::Mutex<Option<std::collections::HashMap<(String, u32), Option<String>>>> =
        std::sync::Mutex::new(None);
    let key = (session_id.to_string(), os_pid);
    if let Ok(guard) = CACHE.lock() {
        if let Some(map) = guard.as_ref() {
            if let Some(cached) = map.get(&key) {
                return cached.clone();
            }
        }
    }
    let home = read_process_home_only(os_pid);
    if let Ok(mut guard) = CACHE.lock() {
        let map = guard.get_or_insert_with(std::collections::HashMap::new);
        if map.len() >= 512 {
            map.clear();
        }
        map.insert(key, home.clone());
    }
    home
}

fn is_authenticated_proxy_routing_plugin(
    state: &AppState,
    params: &Value,
    caller: Option<&DaemonIpcCaller>,
) -> bool {
    extract_plugin_token(params, caller)
        .and_then(|tok| state.plugin_db.as_ref().map(|db| (db, tok)))
        .is_some_and(|(db, tok)| {
            db.authenticate(tok).is_ok_and(|p| {
                state
                    .plugin_manager
                    .plugin_has_capability(&p.plugin_id, "proxy.routing")
            })
        })
}

pub(super) fn is_authenticated_proxy_dependent_plugin(
    state: &AppState,
    params: &Value,
    caller: Option<&DaemonIpcCaller>,
) -> bool {
    let Some(tok) = extract_plugin_token(params, caller) else {
        return false;
    };
    state.plugin_db.as_ref().is_some_and(|db| {
        db.authenticate(tok)
            .is_ok_and(|p| state.plugin_manager.plugin_depends_on_proxy(&p.plugin_id))
    })
}

fn is_strict_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c) && c.locality == Locality::Local && c.agent_id.is_none()
    })
}

fn is_strict_local_operator_or_gateway_service(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator_or_gateway_service(c)
            && c.locality == Locality::Local
            && c.agent_id.is_none()
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginEnableRequest {
    plugin_id: String,
    #[serde(default)]
    yes: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginDisableRequest {
    plugin_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginUpgradeRequest {
    plugin_id: String,
    source: String,
    #[serde(default)]
    sha256: Option<String>,
    #[serde(default)]
    yes: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginRemoveRequest {
    plugin_id: String,
    #[serde(default)]
    purge: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginCapabilityTokenRequest {
    capability: String,
    #[serde(default)]
    probe: bool,
    #[serde(default)]
    wait_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyGatewayExportRequest {
    #[serde(default)]
    plugin_token: Option<String>,
    #[serde(default)]
    table: Option<String>,
    #[serde(default)]
    after_rowid: Option<i64>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    columns: Option<Vec<String>>,
}

const LEGACY_REMOTE_STORE_EXPORT_TABLES: &[&str] = &[
    // Pre-cutover `.70` table names:
    "credentials",
    "principals",
    "principal_aliases",
    "subject_bindings",
    "human_user",
    "human_session",
    "rest_bearer_token",
    "owner_devices",
    "device_enrollments",
    "device_grants",
    "device_challenges",
    "device_sessions",
    "access_audit",
    "remote_access_policy",
    "gateway_ingress",
    "notifications",
    "notification_reads",
    "peer_links",
    "peer_retired_labels",
    "peer_remote_agents",
    "peer_shared_threads",
    "peer_grants",
    "peer_invites",
    "peer_relay_members",
    "peer_relay_state",
    "peer_relay_nodes",
    "remote_tunnel_nodes",
    "peer_thread_deliveries",
    "peer_dm_deliveries",
    "peer_dm_outbox",
    "peer_delivery_failures",
    "im_accounts",
    "im_rooms",
    "im_identity_links",
    "im_policy",
    "transport_lane_bindings",
    "transport_secrets",
    "transport_ingress",
    "transport_outbox",
    "hook_verdicts",
    "hook_pipeline_evaluations",
    "hook_handler_executions",
    "hook_receipt_completion",
    "hotcache_cursors",
    "hotcache_gaps",
    "mcp_acl",
    "mcp_acl_audit",
    "mcp_access_denials",
    "processing_jobs",
    "processing_handoffs",
    "projection_cursors",
    "projection_after_commit_obligations",
    "durable_queue_meta",
    "durable_events",
    // `.71`-window `gateway_*` shadow tables created inside legacy `gateway.db` when
    // a stale `NEXUS_GATEWAY_DB` drop-in pointed `.71` at the legacy file:
    "gateway_credentials",
    "gateway_principals",
    "gateway_principal_aliases",
    "gateway_subject_bindings",
    "gateway_human_user",
    "gateway_human_session",
    "gateway_rest_bearer_token",
    "gateway_owner_devices",
    "gateway_device_enrollments",
    "gateway_device_grants",
    "gateway_device_challenges",
    "gateway_device_sessions",
    "gateway_access_audit",
    "gateway_remote_access_policy",
    "gateway_notifications",
    "gateway_notification_reads",
    "gateway_peer_links",
    "gateway_peer_retired_labels",
    "gateway_peer_removed_links",
    "gateway_peer_remote_agents",
    "gateway_peer_shared_threads",
    "gateway_peer_grants",
    "gateway_peer_invites",
    "gateway_peer_relay_members",
    "gateway_peer_relay_state",
    "gateway_peer_relay_nodes",
    "gateway_remote_tunnel_nodes",
    "gateway_peer_thread_deliveries",
    "gateway_peer_dm_deliveries",
    "gateway_peer_dm_outbox",
    "gateway_peer_delivery_failures",
    "gateway_im_accounts",
    "gateway_im_rooms",
    "gateway_im_identity_links",
    "gateway_im_policy",
    "gateway_transport_lane_bindings",
    "gateway_transport_secrets",
    "gateway_transport_ingress",
    "gateway_transport_outbox",
    "gateway_hook_verdicts",
    "gateway_hook_pipeline_evaluations",
    "gateway_hook_handler_executions",
    "gateway_hook_receipt_completion",
    "gateway_hotcache_cursors",
    "gateway_hotcache_gaps",
    "gateway_mcp_acl",
    "gateway_mcp_acl_audit",
    "gateway_mcp_access_denials",
    "gateway_processing_jobs",
    "gateway_processing_handoffs",
    "gateway_projection_cursors",
    "gateway_after_commit_obligations",
    "gateway_durable_queue_meta",
    "gateway_durable_events",
];

fn current_nexus_bin() -> std::path::PathBuf {
    std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("nexus"))
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    match method {
        "plugin.list" => {
            let authorized =
                has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await;
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.list requires operator authority",
                );
            }
            match state.plugin_manager.list_plugins_with_runtime() {
                Ok(plugins) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "plugins": plugins,
                        "derivedGrants": state.plugin_manager.derived_grants(),
                        "deniedGrants": state.plugin_manager.denied_grants(),
                    }),
                ),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.lifecycle_states" => {
            let states = state.plugin_manager.lifecycle_states();
            DaemonIpcResponse::success(request_id, json!({ "states": states }))
        }
        "plugin.enable" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.enable requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<PluginEnableRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.enable params: {err}"),
                    );
                }
            };
            let bin = current_nexus_bin();
            match state
                .plugin_manager
                .enable_plugin(&req.plugin_id, req.yes, &bin)
                .await
            {
                Ok(record) => {
                    state.reconcile_daemon_pact_recorder().await;
                    DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "plugin": record,
                            "derivedGrants": state.plugin_manager.derived_grants(),
                        }),
                    )
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.retry" => {
            let req = match serde_json::from_value::<PluginEnableRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.retry params: {err}"),
                    );
                }
            };
            let allowed = is_strict_local_operator(caller.as_ref())
                || (is_strict_local_operator_or_gateway_service(caller.as_ref())
                    && state
                        .plugin_manager
                        .plugin_has_capability(&req.plugin_id, "gateway.remote"));
            if !allowed {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.retry requires strict local operator authority",
                );
            }
            let bin = current_nexus_bin();
            match state
                .plugin_manager
                .retry_plugin(&req.plugin_id, req.yes, &bin)
                .await
            {
                Ok(record) => {
                    state.reconcile_daemon_pact_recorder().await;
                    DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "plugin": record,
                            "derivedGrants": state.plugin_manager.derived_grants(),
                        }),
                    )
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.disable" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.disable requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<PluginDisableRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.disable params: {err}"),
                    );
                }
            };
            let bin = current_nexus_bin();
            match state
                .plugin_manager
                .disable_plugin(&req.plugin_id, &bin)
                .await
            {
                Ok(record) => {
                    state.reconcile_daemon_pact_recorder().await;
                    DaemonIpcResponse::success(request_id, json!({ "plugin": record }))
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.upgrade" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.upgrade requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<PluginUpgradeRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.upgrade params: {err}"),
                    );
                }
            };
            let bin = current_nexus_bin();
            match state
                .plugin_manager
                .upgrade_plugin(
                    &req.plugin_id,
                    &req.source,
                    req.sha256.as_deref(),
                    req.yes,
                    &bin,
                )
                .await
            {
                Ok(record) => {
                    state.reconcile_daemon_pact_recorder().await;
                    DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "plugin": record,
                            "derivedGrants": state.plugin_manager.derived_grants(),
                        }),
                    )
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.remove" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.remove requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<PluginRemoveRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.remove params: {err}"),
                    );
                }
            };
            let bin = current_nexus_bin();
            match state
                .plugin_manager
                .remove_plugin(&req.plugin_id, req.purge, &bin)
                .await
            {
                Ok(record) => {
                    state.reconcile_daemon_pact_recorder().await;
                    DaemonIpcResponse::success(
                        request_id,
                        json!({ "plugin": record, "purged": req.purge }),
                    )
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.db.capability_token" => {
            // Boot-scoped DB token handoff for independently supervised local services (e.g.
            // `gateway.remote`). Strictly restricted to OS-verified local operator / service
            // provenance (every agent cgroup scope and AI harness ancestor is already denied by
            // `verify_operator_provenance_with_probe` before dispatch, and `is_strict_local_operator`
            // rejects remote/agent callers).
            if !is_strict_local_operator_or_gateway_service(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.db.capability_token requires strict local operator or local service provenance",
                );
            }
            let req = match serde_json::from_value::<PluginCapabilityTokenRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.db.capability_token params: {err}"),
                    );
                }
            };
            if req.capability != "gateway.remote" {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!(
                        "plugin.db.capability_token does not permit handoff for capability '{}'",
                        req.capability
                    ),
                );
            }
            let wait_timeout = std::time::Duration::from_millis(
                req.wait_ms
                    .unwrap_or(if req.probe { 500 } else { 30_000 })
                    .min(60_000),
            );
            if let Err(err) = state
                .plugin_manager
                .ensure_boot_migrations_ready(wait_timeout)
                .await
            {
                if req.probe {
                    return DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "status": "migrating",
                            "pluginId": "gateway",
                            "migrationCompleted": false,
                            "reason": err.message,
                        }),
                    );
                }
                return failure(request_id, err.code, err.message);
            }
            if let Some((plugin_id, Some(token))) = state
                .plugin_manager
                .active_plugin_for_capability(&req.capability)
            {
                let completed_marker = match state.plugin_db.as_ref() {
                    Some(db) => db.plugin_migration_completed(&plugin_id).await.ok().flatten(),
                    None => None,
                };
                if completed_marker.is_none() {
                    if req.probe {
                        return DaemonIpcResponse::success(
                            request_id,
                            json!({
                                "status": "migrating",
                                "pluginId": plugin_id,
                                "migrationCompleted": false,
                                "reason": "migration completion marker not yet persisted",
                            }),
                        );
                    }
                    return failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!(
                            "plugin '{}' migration completion marker is missing; refusing runtime DB token",
                            plugin_id
                        ),
                    );
                }
                let identities_plugin_active = state
                    .plugin_manager
                    .active_plugin_for_capability(
                        crate::cli::plugin_registry::IDENTITIES_CARRIER_CAPABILITY,
                    )
                    .is_some()
                    || state
                        .plugin_manager
                        .exported_agent_directory_views()
                        .iter()
                        .any(|v| v == "identities_directory_v1");
                return DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "status": "ready",
                        "pluginId": plugin_id,
                        "pluginToken": token,
                        "migrationCompleted": true,
                        "identitiesPluginActive": identities_plugin_active,
                    }),
                );
            }
            if let Some((plugin_id, reason)) = state
                .plugin_manager
                .failed_boot_reason_for_capability(&req.capability)
            {
                if req.probe {
                    return DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "status": "failed",
                            "pluginId": plugin_id,
                            "migrationCompleted": false,
                            "reason": reason,
                        }),
                    );
                }
                return failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!(
                        "plugin '{}' (capability '{}') failed boot activation/migration: {}",
                        plugin_id, req.capability, reason
                    ),
                );
            }
            if req.probe {
                return DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "status": "migrating",
                        "pluginId": "gateway",
                        "migrationCompleted": false,
                        "reason": format!("no active storage-enabled plugin provides capability '{}'", req.capability),
                    }),
                );
            }
            failure(
                request_id,
                codes::NOT_FOUND,
                format!(
                    "no active storage-enabled plugin provides capability '{}'",
                    req.capability
                ),
            )
        }
        "plugin.legacy.export_gateway_store" => {
            // Strictly gated read-only export of pre-cutover `.70` durable store tables for
            // `.70 -> .71` migration (same authority contract as `export_identities`/`export_accounts`
            // /`export_proxy_grants`). Never mutates or removes the legacy SQLite file so rollback
            // to `.70` remains intact.
            let req = match serde_json::from_value::<LegacyGatewayExportRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.legacy.export_gateway_store params: {err}"),
                    );
                }
            };
            let operator_ok = is_strict_local_operator(caller.as_ref());
            let migration_plugin_ok = if operator_ok {
                false
            } else {
                let token = req
                    .plugin_token
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        caller
                            .as_ref()
                            .and_then(|c| c.client_key.as_deref())
                            .filter(|k| k.starts_with(nexus_store::PLUGIN_CREDENTIAL_PREFIX))
                    });
                match token {
                    Some(tok) => state.plugin_db.as_ref().is_some_and(|db| {
                        db.authenticate(tok).is_ok_and(|p| {
                            p.plugin_id == "gateway" && p.in_migration_hook
                                && state
                                    .plugin_manager
                                    .plugin_has_capability(&p.plugin_id, "gateway.remote")
                        })
                    }),
                    None => false,
                }
            };
            if !operator_ok && !migration_plugin_ok {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.legacy.export_gateway_store requires local operator or active gateway.remote migration hook",
                );
            }
            let legacy_path = crate::cli::plugin_registry::legacy_gateway_store_path(
                state.nexus_home_path(),
            );
            if let Some(table) = req.table {
                if req.mode.as_deref() == Some("stats") {
                    let columns = req.columns.unwrap_or_default();
                    let res = tokio::task::spawn_blocking(move || {
                        nexus_store::read_legacy_sqlite_table_digest_sync(
                            &legacy_path,
                            &table,
                            LEGACY_REMOTE_STORE_EXPORT_TABLES,
                            &columns,
                        )
                    })
                    .await;
                    match res {
                        Ok(Ok(None)) => DaemonIpcResponse::success(
                            request_id,
                            json!({
                                "present": false,
                                "rowCount": 0,
                                "digest": null,
                            }),
                        ),
                        Ok(Ok(Some(summary))) => DaemonIpcResponse::success(
                            request_id,
                            json!({
                                "present": true,
                                "rowCount": summary.row_count,
                                "digest": summary.digest,
                            }),
                        ),
                        Ok(Err(nexus_store::PluginDbError::Invalid(msg))) => {
                            failure(request_id, codes::INVALID_PARAMS, msg)
                        }
                        Ok(Err(err)) => {
                            failure(request_id, codes::INTERNAL_ERROR, err.to_string())
                        }
                        Err(err) => failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!("legacy store stats task failed: {err}"),
                        ),
                    }
                } else {
                    let after_rowid = req.after_rowid.unwrap_or(0);
                    let limit = req.limit.unwrap_or(500);
                    let res = tokio::task::spawn_blocking(move || {
                        nexus_store::read_legacy_sqlite_table_page_sync(
                            &legacy_path,
                            &table,
                            LEGACY_REMOTE_STORE_EXPORT_TABLES,
                            after_rowid,
                            limit,
                        )
                    })
                    .await;
                    match res {
                        Ok(Ok(None)) => DaemonIpcResponse::success(
                            request_id,
                            json!({
                                "present": false,
                                "columns": [],
                                "rows": [],
                                "nextAfterRowid": null,
                                "hasMore": false,
                            }),
                        ),
                        Ok(Ok(Some(page))) => DaemonIpcResponse::success(
                            request_id,
                            json!({
                                "present": true,
                                "columns": page.columns,
                                "rows": page.rows,
                                "nextAfterRowid": page.next_after_rowid,
                                "hasMore": page.has_more,
                            }),
                        ),
                        Ok(Err(nexus_store::PluginDbError::Invalid(msg))) => {
                            failure(request_id, codes::INVALID_PARAMS, msg)
                        }
                        Ok(Err(err)) => failure(request_id, codes::INTERNAL_ERROR, err.to_string()),
                        Err(err) => failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!("legacy store export task failed: {err}"),
                        ),
                    }
                }
            } else {
                let res = tokio::task::spawn_blocking(move || {
                    nexus_store::list_legacy_sqlite_tables_sync(
                        &legacy_path,
                        LEGACY_REMOTE_STORE_EXPORT_TABLES,
                    )
                })
                .await;
                match res {
                    Ok(Ok(None)) => DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "present": false,
                            "availableTables": [],
                        }),
                    ),
                    Ok(Ok(Some(tables))) => DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "present": true,
                            "availableTables": tables,
                        }),
                    ),
                    Ok(Err(nexus_store::PluginDbError::Invalid(msg))) => {
                        failure(request_id, codes::INVALID_PARAMS, msg)
                    }
                    Ok(Err(err)) => failure(request_id, codes::INTERNAL_ERROR, err.to_string()),
                    Err(err) => failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!("legacy store inspection task failed: {err}"),
                    ),
                }
            }
        }
        "plugin.legacy.export_identities" => {
            // Strictly gated: ONLY strict local operator OR the `identities` plugin itself while
            // running its `on-enable` / `on-upgrade` migration hook (`in_migration_hook == true`).
            let operator_ok = is_strict_local_operator(caller.as_ref());
            let migration_plugin_ok = if operator_ok {
                false
            } else {
                let token = params
                    .get("pluginToken")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        caller
                            .as_ref()
                            .and_then(|c| c.client_key.as_deref())
                            .filter(|k| k.starts_with(nexus_store::PLUGIN_CREDENTIAL_PREFIX))
                    });
                match token {
                    Some(tok) => state.plugin_db.as_ref().is_some_and(|db| {
                        db.authenticate(tok).is_ok_and(|p| {
                            p.plugin_id == "identities" && p.in_migration_hook
                                && state
                                    .plugin_manager
                                    .plugin_has_capability(&p.plugin_id, "identities.carrier")
                        })
                    }),
                    None => false,
                }
            };
            if !operator_ok && !migration_plugin_ok {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.legacy.export_identities requires local operator or active identities migration hook",
                );
            }
            match export_legacy_identities_rows(state).await {
                Ok(payload) => DaemonIpcResponse::success(request_id, payload),
                Err(msg) => failure(request_id, codes::INTERNAL_ERROR, msg),
            }
        }
        "plugin.legacy.export_accounts" => {
            // Strictly gated: ONLY strict local operator OR the `accounts` plugin itself while
            // running its `on-enable` / `on-upgrade` migration hook (`in_migration_hook == true`).
            let operator_ok = is_strict_local_operator(caller.as_ref());
            let migration_plugin_ok = if operator_ok {
                false
            } else {
                let token = params
                    .get("pluginToken")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        caller
                            .as_ref()
                            .and_then(|c| c.client_key.as_deref())
                            .filter(|k| k.starts_with(nexus_store::PLUGIN_CREDENTIAL_PREFIX))
                    });
                match token {
                    Some(tok) => state.plugin_db.as_ref().is_some_and(|db| {
                        db.authenticate(tok).is_ok_and(|p| {
                            p.plugin_id == "accounts" && p.in_migration_hook
                                && state
                                    .plugin_manager
                                    .plugin_has_capability(&p.plugin_id, "accounts.provider")
                        })
                    }),
                    None => false,
                }
            };
            if !operator_ok && !migration_plugin_ok {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.legacy.export_accounts requires local operator or active accounts migration hook",
                );
            }
            match export_legacy_accounts_rows(state).await {
                Ok(payload) => DaemonIpcResponse::success(request_id, payload),
                Err(msg) => failure(request_id, codes::INTERNAL_ERROR, msg),
            }
        }
        "plugin.legacy.export_proxy_grants" => {
            // Strictly gated: ONLY strict local operator OR the `proxy` plugin itself while
            // running its `on-enable` / `on-upgrade` migration hook (`in_migration_hook == true`).
            let operator_ok = is_strict_local_operator(caller.as_ref());
            let migration_plugin_ok = if operator_ok {
                false
            } else {
                let token = params
                    .get("pluginToken")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        caller
                            .as_ref()
                            .and_then(|c| c.client_key.as_deref())
                            .filter(|k| k.starts_with(nexus_store::PLUGIN_CREDENTIAL_PREFIX))
                    });
                match token {
                    Some(tok) => state.plugin_db.as_ref().is_some_and(|db| {
                        db.authenticate(tok).is_ok_and(|p| {
                            p.plugin_id == "proxy" && p.in_migration_hook
                                && state
                                    .plugin_manager
                                    .plugin_has_capability(&p.plugin_id, "proxy.routing")
                        })
                    }),
                    None => false,
                }
            };
            if !operator_ok && !migration_plugin_ok {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.legacy.export_proxy_grants.denied",
                    outcome = "forbidden",
                    "refused plugin.legacy.export_proxy_grants without local operator or active proxy migration hook"
                );
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.legacy.export_proxy_grants requires local operator or active proxy migration hook",
                );
            }
            match export_legacy_proxy_grants(state).await {
                Ok(payload) => {
                    let grant_count = payload
                        .get("grants")
                        .and_then(|v| v.as_array())
                        .map_or(0, Vec::len);
                    let route_count = payload
                        .get("routes")
                        .and_then(|v| v.as_array())
                        .map_or(0, Vec::len);
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.legacy.export_proxy_grants.ok",
                        grants = grant_count,
                        routes = route_count,
                        "exported legacy proxy grants and agent overrides for migration"
                    );
                    DaemonIpcResponse::success(request_id, payload)
                }
                Err(msg) => failure(request_id, codes::INTERNAL_ERROR, msg),
            }
        }
        "plugin.proxy.evaluate_request" => {
            // Production seam for `nexus-proxy`: evaluates the ordered `proxy.request` chain
            // for a live model HTTP request.
            // Strictly restricted to an authenticated `pluginToken` whose plugin declares the
            // `proxy.routing` capability OR a strict local human operator (`is_strict_local_operator`).
            // Never allows `caller: None` or arbitrary local Admin/System callers (prevents
            // credential exfiltration by local agents reading `daemon-ipc-endpoint.json`).
            let proxy_plugin_ok = is_authenticated_proxy_routing_plugin(state, &params, caller.as_ref());
            let operator_ok = is_strict_local_operator(caller.as_ref());
            if !proxy_plugin_ok && !operator_ok {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.proxy.evaluate_request.denied",
                    outcome = "forbidden",
                    "refused plugin.proxy.evaluate_request without proxy.routing pluginToken or strict local operator"
                );
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.proxy.evaluate_request requires an authenticated proxy.routing pluginToken or strict local operator",
                );
            }
            let mut eval_params = params;
            if let Some(obj) = eval_params.as_object_mut() {
                obj.remove("pluginToken");
            }
            let (eval_session_id, eval_agent_id) = {
                let input = eval_params.get("input").unwrap_or(&eval_params);
                let sid = input
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let aid = input
                    .get("agentId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                (sid, aid)
            };
            if let Some(ref sid) = eval_session_id {
                if let Ok(Some(rt)) = nexus_store::repos::AgentRuntimes::new(&state.store)
                    .find_by_runtime_id(sid)
                    .await
                {
                    if rt.active && rt.stopped_at.is_none() {
                        let runtime_home = rt
                            .os_pid
                            .and_then(|pid| u32::try_from(pid).ok())
                            .and_then(|pid| cached_process_home_only(sid, pid));
                        let runtime_observed_login = rt
                            .account_login_handle
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        let target = if eval_params.get("input").is_some_and(Value::is_object) {
                            eval_params.get_mut("input").and_then(Value::as_object_mut)
                        } else {
                            eval_params.as_object_mut()
                        };
                        if let Some(obj) = target {
                            if let Some(home) = runtime_home {
                                obj.insert("runtimeHome".to_string(), Value::String(home));
                            }
                            if let Some(obs) = runtime_observed_login {
                                obj.entry("runtimeObservedLogin".to_string())
                                    .or_insert(Value::String(obs));
                            }
                        }
                    }
                }
            }
            let step_session_id = eval_session_id.clone();
            let step_exchange_id = eval_params
                .get("exchangeId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let step_turn_id = eval_params
                .pointer("/binding/labels/turnId")
                .or_else(|| eval_params.pointer("/binding/turnId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let step_parent_turn_id = eval_params
                .pointer("/binding/labels/parentTurnId")
                .or_else(|| eval_params.pointer("/binding/parentTurnId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let step_headers: Vec<(String, String)> = eval_params
                .get("headers")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|pair| {
                            let items = pair.as_array()?;
                            Some((
                                items.first()?.as_str()?.to_owned(),
                                items.get(1)?.as_str()?.to_owned(),
                            ))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let step_helper_id = eval_params
                .pointer("/binding/labels/helperId")
                .or_else(|| eval_params.pointer("/binding/labels/helper_id"))
                .or_else(|| eval_params.pointer("/binding/helperId"))
                .or_else(|| eval_params.pointer("/binding/helper_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    let program = eval_params
                        .pointer("/binding/program")
                        .or_else(|| eval_params.pointer("/binding/harness"))
                        .or_else(|| eval_params.get("harness"))?
                        .as_str()?;
                    crate::harness_registry::proxy_helper_id(program, &step_headers)
                })
                .map(str::to_owned);
            match state.plugin_runtime.dispatch_proxy_request(eval_params).await {
                Ok(mut decision) => {
                    if let Some(ref sid) = eval_session_id {
                        if decision.login_handle.is_some() || decision.login_name.is_some() {
                            crate::daemon::proxy_control::events::update_runtime_account_login_from_proxy(
                                state,
                                sid,
                                eval_agent_id.as_deref(),
                                decision.login_handle.as_deref(),
                                decision.login_name.as_deref(),
                            )
                            .await;
                        }
                    }
                    if !decision.need_body {
                        if let Some(sid) = step_session_id.as_deref() {
                            if step_helper_id.is_none() {
                                decision.prompt_refs =
                                    state.delivery_confirmation.recent_prompt_refs(sid);
                            }
                        }
                        if let (Some(sid), Some(ex_id)) =
                            (step_session_id.as_deref(), step_exchange_id.as_deref())
                        {
                            decision.step = match tokio::time::timeout(
                                std::time::Duration::from_millis(200),
                                crate::daemon::proxy_control::raw_stream::allocate_proxy_exchange_step(
                                    state,
                                    sid,
                                    step_helper_id,
                                    step_turn_id,
                                    step_parent_turn_id,
                                    ex_id,
                                    &step_headers,
                                    nexus_common::now(),
                                ),
                            )
                            .await
                            {
                                Ok(step) => step,
                                Err(_) => {
                                    tracing::warn!(
                                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                                        event = "proxy.step_allocate.timeout",
                                        session_id = %sid,
                                        exchange_id = %ex_id,
                                        "timed out allocating proxy exchange step within 200ms budget; proceeding without pre-stamped step"
                                    );
                                    None
                                }
                            };
                        }
                    }
                    let event_meta = {
                        let mut meta = serde_json::Map::new();
                        if let Some(ref acct) = decision.account_ref {
                            meta.insert("accountRef".to_string(), Value::String(acct.clone()));
                        }
                        if let Some(ref handle) = decision.login_handle {
                            meta.insert(
                                "accountLoginHandle".to_string(),
                                Value::String(handle.clone()),
                            );
                        }
                        if let Some(ref name) = decision.login_name {
                            meta.insert(
                                "accountLoginName".to_string(),
                                Value::String(name.clone()),
                            );
                        }
                        (!meta.is_empty()).then_some(meta)
                    };
                    match serde_json::to_value(decision) {
                        Ok(mut val) => {
                            if let (Some(obj), Some(meta)) = (val.as_object_mut(), event_meta) {
                                obj.insert("eventMeta".to_string(), Value::Object(meta));
                            }
                            DaemonIpcResponse::success(request_id, val)
                        }
                        Err(err) => failure(
                            request_id,
                            codes::INTERNAL_ERROR,
                            format!("serialize proxy.request decision: {err}"),
                        ),
                    }
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.proxy.evaluate_response" => {
            let proxy_plugin_ok =
                is_authenticated_proxy_routing_plugin(state, &params, caller.as_ref());
            let operator_ok = is_strict_local_operator(caller.as_ref());
            if !proxy_plugin_ok && !operator_ok {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.proxy.evaluate_response.denied",
                    outcome = "forbidden",
                    "refused plugin.proxy.evaluate_response without proxy.routing pluginToken or strict local operator"
                );
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.proxy.evaluate_response requires an authenticated proxy.routing pluginToken or strict local operator",
                );
            }
            let mut eval_params = params;
            if let Some(obj) = eval_params.as_object_mut() {
                obj.remove("pluginToken");
            }
            match state
                .plugin_runtime
                .dispatch_proxy_response(eval_params)
                .await
            {
                Ok(decision) => match serde_json::to_value(decision) {
                    Ok(val) => DaemonIpcResponse::success(request_id, val),
                    Err(err) => failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!("serialize proxy.response decision: {err}"),
                    ),
                },
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "proxy.mode.get" => {
            let authorized = is_strict_local_operator(caller.as_ref())
                || is_authenticated_proxy_dependent_plugin(state, &params, caller.as_ref());
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "proxy.mode.get requires strict local operator or a proxy-dependent pluginToken",
                );
            }
            let req = if params.is_null() {
                crate::daemon::proxy_control::lifecycle::ProxyModeGetRequest {
                    agent_id: None,
                    proxy_choice: None,
                }
            } else {
                match serde_json::from_value::<
                    crate::daemon::proxy_control::lifecycle::ProxyModeGetRequest,
                >(params)
                {
                    Ok(r) => r,
                    Err(err) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid proxy.mode.get params: {err}"),
                        );
                    }
                }
            };
            let explicit_slot = match req
                .proxy_choice
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(raw) => match crate::daemon::proxy_control::lifecycle::ProxySlot::parse(raw) {
                    Some(slot) => Some(slot),
                    None => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid proxyChoice {raw:?} (expected 'legacy' or 'generic')"),
                        );
                    }
                },
                None => None,
            };
            let resp = crate::daemon::proxy_control::lifecycle::build_mode_response_for(
                state,
                req.agent_id.as_deref(),
                explicit_slot,
            )
            .await;
            match serde_json::to_value(resp) {
                Ok(val) => DaemonIpcResponse::success(request_id, val),
                Err(err) => failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("serialize proxy.mode.get response: {err}"),
                ),
            }
        }
        "proxy.status" => {
            let authorized =
                caller.as_ref().is_some_and(is_local_maintenance)
                    || has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await
                    || is_authenticated_proxy_dependent_plugin(state, &params, caller.as_ref());
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "proxy.status requires operator authority or a proxy-dependent pluginToken",
                );
            }
            let req = if params.is_null() {
                crate::daemon::proxy_control::lifecycle::ProxyStatusQuery::default()
            } else {
                match serde_json::from_value::<
                    crate::daemon::proxy_control::lifecycle::ProxyStatusQuery,
                >(params)
                {
                    Ok(r) => r,
                    Err(err) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid proxy.status params: {err}"),
                        );
                    }
                }
            };
            let explicit_slot = match req
                .proxy_choice
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(raw) => match crate::daemon::proxy_control::lifecycle::ProxySlot::parse(raw) {
                    Some(slot) => Some(slot),
                    None => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid proxyChoice {raw:?} (expected 'legacy' or 'generic')"),
                        );
                    }
                },
                None => None,
            };
            let resp = crate::daemon::proxy_control::lifecycle::build_proxy_status_response(
                state,
                req.agent_id.as_deref(),
                explicit_slot,
            )
            .await;
            match serde_json::to_value(resp) {
                Ok(val) => DaemonIpcResponse::success(request_id, val),
                Err(err) => failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("serialize proxy.status response: {err}"),
                ),
            }
        }
        "proxy.exchange.stop" => {
            let authorized = is_strict_local_operator(caller.as_ref())
                || is_authenticated_proxy_dependent_plugin(state, &params, caller.as_ref());
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "proxy.exchange.stop requires strict local operator or a proxy-dependent pluginToken",
                );
            }
            let req = match serde_json::from_value::<
                crate::daemon::proxy_control::lifecycle::ProxyExchangeStopRequest,
            >(params)
            {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid proxy.exchange.stop params: {err}"),
                    );
                }
            };
            match crate::daemon::proxy_control::lifecycle::stop_proxy_exchange(
                state,
                &req.exchange_id,
                req.reason.as_deref(),
                req.agent_id.as_deref(),
                req.proxy_choice.as_deref(),
            )
            .await
            {
                Ok(val) => DaemonIpcResponse::success(request_id, val),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "proxy.raw_stream.read" => {
            let authorized = is_strict_local_operator(caller.as_ref())
                || is_authenticated_proxy_dependent_plugin(state, &params, caller.as_ref());
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "proxy.raw_stream.read requires strict local operator or a proxy-dependent pluginToken",
                );
            }
            let req = if params.is_null() {
                crate::daemon::proxy_control::raw_stream::RawStreamReadRequest {
                    after: 0,
                    wait_ms: 0,
                    limit: None,
                }
            } else {
                match serde_json::from_value::<
                    crate::daemon::proxy_control::raw_stream::RawStreamReadRequest,
                >(params)
                {
                    Ok(r) => r,
                    Err(err) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid proxy.raw_stream.read params: {err}"),
                        );
                    }
                }
            };
            let resp =
                crate::daemon::proxy_control::raw_stream::read_raw_stream_for_request(state, req)
                    .await;
            match serde_json::to_value(resp) {
                Ok(val) => DaemonIpcResponse::success(request_id, val),
                Err(err) => failure(
                    request_id,
                    codes::INTERNAL_ERROR,
                    format!("serialize proxy.raw_stream.read response: {err}"),
                ),
            }
        }
        "local.proxy.utility_codex_route" => {
            if !is_strict_local_operator_or_gateway_service(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "local.proxy.utility_codex_route requires local operator or Gateway service authority",
                );
            }
            match crate::daemon::proxy_control::codex_route::ensure_utility_codex_proxy_route(state)
                .await
            {
                Ok(base_url) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "baseUrl": base_url,
                        "protocol": "openai.responses",
                    }),
                ),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.cli.verify_caller_tier" => {
            // Authoritative server-side caller tier verification for manifest-declared plugin CLI
            // commands (Slice 8b). Never trusts env-supplied `caller.tier`: resolves strict local
            // operator provenance OR verifies the caller's `client_key` against live `Sessions`
            // and signed `SessionBindings` via `resolve_registered_client_key`.
            if is_strict_local_operator(caller.as_ref()) {
                return DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "verified": true,
                        "callerKind": "operator",
                        "tier": Tier::Admin.token(),
                    }),
                );
            }
            let Some(ref caller_ref) = caller else {
                return failure(
                    request_id,
                    codes::UNAUTHORIZED,
                    "plugin.cli.verify_caller_tier requires an authenticated caller",
                );
            };
            let Some(client_key) = caller_ref
                .client_key
                .as_deref()
                .filter(|k| !k.trim().is_empty())
            else {
                return failure(
                    request_id,
                    codes::UNAUTHORIZED,
                    "plugin.cli.verify_caller_tier requires a registered client_key",
                );
            };
            match super::resolve_registered_client_key(
                &state.store,
                state.identity.as_ref(),
                client_key,
                caller_ref.principal_id.clone(),
            )
            .await
            {
                Ok((verified_caller, _session)) => {
                    if let Some(ref presented_aid) = caller_ref.agent_id {
                        if verified_caller.agent_id.as_ref().map(|a| a.0.as_str())
                            != Some(presented_aid.as_str())
                        {
                            return failure(
                                request_id,
                                codes::UNAUTHORIZED,
                                "caller agent_id does not match registered client_key",
                            );
                        }
                    }
                    DaemonIpcResponse::success(
                        request_id,
                        json!({
                            "verified": true,
                            "callerKind": "agent",
                            "tier": verified_caller.tier.token(),
                        }),
                    )
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown plugin control method: {method}"),
        ),
    }
}

async fn identity_table_exists(
    conn: &nexus_store::state::StoreConnection,
    table: &str,
) -> Result<bool, String> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            libsql::params![table],
        )
        .await
        .map_err(|e| format!("check legacy table '{table}': {e}"))?;
    let count = match rows
        .next()
        .await
        .map_err(|e| format!("read sqlite_master for '{table}': {e}"))?
    {
        Some(row) => row
            .get::<i64>(0)
            .map_err(|e| format!("decode table check for '{table}': {e}"))?,
        None => 0,
    };
    Ok(count > 0)
}

async fn export_legacy_identities_rows(state: &AppState) -> Result<Value, String> {
    let conn = state.store.identity_conn();
    let mut agents = Vec::new();
    let mut seen_agents = std::collections::HashSet::new();

    // Read legacy binding overlays via the existing neutral `SessionBindings` repo (zero raw
    // plugin-table SQL in `plugin_control.rs`).
    let binding_rows = nexus_store::repos::SessionBindings::new(&state.store)
        .list()
        .await
        .map_err(|e| format!("list legacy bindings: {e}"))?;
    let bindings_by_agent: std::collections::HashMap<String, _> = binding_rows
        .iter()
        .map(|b| (b.agent_id.clone(), b))
        .collect();

    if identity_table_exists(&conn, "agents").await? {
        let mut rows = conn
            .query(
                "SELECT agent_id,
                        COALESCE(name, agent_id),
                        COALESCE(tier, 'agent'),
                        CASE WHEN lifecycle_state = 'archived' THEN 'archived' ELSE 'active' END
                 FROM agents",
                (),
            )
            .await
            .map_err(|e| format!("query legacy agents: {e}"))?;
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| format!("read legacy agent row: {e}"))?
        {
            let aid: String = row
                .get(0)
                .map_err(|e| format!("decode legacy agent_id: {e}"))?;
            if aid.is_empty() || !seen_agents.insert(aid.clone()) {
                continue;
            }
            let name: String = row
                .get(1)
                .map_err(|e| format!("decode legacy agent name: {e}"))?;
            let default_tier: String = row
                .get(2)
                .map_err(|e| format!("decode legacy agent tier: {e}"))?;
            let default_status: String = row
                .get(3)
                .map_err(|e| format!("decode legacy agent status: {e}"))?;
            let binding = bindings_by_agent.get(&aid);
            let tier = binding
                .map(|b| b.tier.as_str().to_string())
                .unwrap_or(default_tier);
            let status = binding
                .map(|b| b.status.as_str().to_string())
                .unwrap_or(default_status);
            let public_key = binding.and_then(|b| b.public_key.clone());
            let key_id = binding.and_then(|b| b.key_id.clone());
            agents.push(json!({
                "agentId": aid,
                "name": name,
                "tier": tier,
                "status": status,
                "publicKey": public_key,
                "keyId": key_id,
            }));
        }
    }

    // Include any binding rows without a matching legacy `agents` row.
    for b in &binding_rows {
        if b.agent_id.is_empty() || !seen_agents.insert(b.agent_id.clone()) {
            continue;
        }
        agents.push(json!({
            "agentId": b.agent_id,
            "name": b.agent_id,
            "tier": b.tier.as_str(),
            "status": b.status.as_str(),
            "publicKey": b.public_key,
            "keyId": b.key_id,
        }));
    }

    let mut sessions = Vec::new();
    let native_repo = nexus_store::repos::NativeThreadBindings::new(&state.store);
    if identity_table_exists(&conn, "agent_runtimes").await? {
        let mut rows = conn
            .query(
                "SELECT runtime_id,
                        agent_id,
                        COALESCE(harness, 'unknown'),
                        COALESCE(transport, 'headless'),
                        cwd,
                        active,
                        started_at,
                        stopped_at,
                        last_heartbeat
                 FROM agent_runtimes",
                (),
            )
            .await
            .map_err(|e| format!("query legacy agent_runtimes: {e}"))?;
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| format!("read legacy agent_runtime row: {e}"))?
        {
            let runtime_id: String = row
                .get(0)
                .map_err(|e| format!("decode agent_runtimes.runtime_id: {e}"))?;
            let agent_id: String = row
                .get(1)
                .map_err(|e| format!("decode agent_runtimes.agent_id: {e}"))?;
            if runtime_id.is_empty() || agent_id.is_empty() {
                continue;
            }
            let harness: String = row
                .get(2)
                .map_err(|e| format!("decode agent_runtimes.harness: {e}"))?;
            let mode: String = row
                .get(3)
                .map_err(|e| format!("decode agent_runtimes.transport: {e}"))?;
            let cwd: Option<String> = row.get(4).ok().flatten();
            let active_int: i64 = row
                .get(5)
                .map_err(|e| format!("decode agent_runtimes.active: {e}"))?;
            let started_at: i64 = row.get(6).unwrap_or(0);
            let stopped_at: Option<i64> = row.get(7).ok().flatten();
            let last_heartbeat: Option<i64> = row.get(8).ok().flatten();
            let native_key = native_repo
                .find_for_runtime(&harness, &runtime_id)
                .await
                .map_err(|e| format!("lookup native thread binding for '{runtime_id}': {e}"))?
                .map(|n| n.native_thread_id);
            let is_active = active_int != 0 && stopped_at.is_none();
            let state = if is_active { "active" } else { "stopped" };
            sessions.push(json!({
                "runtimeId": runtime_id,
                "agentId": agent_id,
                "harness": harness,
                "mode": mode,
                "cwd": cwd,
                "nativeResumeKey": native_key,
                "active": is_active,
                "state": state,
                "startedAt": started_at,
                "endedAt": stopped_at,
                "lastSeenAt": last_heartbeat.or(stopped_at).unwrap_or(started_at),
            }));
        }
    }

    Ok(json!({
        "agents": agents,
        "sessions": sessions,
    }))
}

async fn export_legacy_accounts_rows(state: &AppState) -> Result<Value, String> {
    let conn = state.store.identity_conn();
    let mut bindings = Vec::new();
    if identity_table_exists(&conn, "account_bindings").await? {
        let mut rows = conn
            .query(
                "SELECT agent_id, harness, account_id, profile_mode, status
                 FROM account_bindings",
                (),
            )
            .await
            .map_err(|e| format!("query legacy account_bindings: {e}"))?;
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| format!("read legacy account_binding row: {e}"))?
        {
            let agent_id: String = row
                .get(0)
                .map_err(|e| format!("decode account_bindings.agent_id: {e}"))?;
            let harness: String = row
                .get(1)
                .map_err(|e| format!("decode account_bindings.harness: {e}"))?;
            let account_id: String = row
                .get(2)
                .map_err(|e| format!("decode account_bindings.account_id: {e}"))?;
            if agent_id.is_empty() || account_id.is_empty() {
                continue;
            }
            let profile_mode: String = row
                .get(3)
                .unwrap_or_else(|_| "host_default".to_string());
            let status: String = row.get(4).unwrap_or_else(|_| "active".to_string());
            bindings.push(json!({
                "agentId": agent_id,
                "harness": harness,
                "accountId": account_id,
                "profileMode": profile_mode,
                "status": status,
            }));
        }
    }
    Ok(json!({ "bindings": bindings }))
}

async fn export_legacy_proxy_grants(state: &AppState) -> Result<Value, String> {
    let conn = state.store.identity_conn();
    // Outbound model traffic is never governed by Nexus firewall/grant rules: `daemon_state`
    // key `proxy_grants_state` stores internal control-plane proxy registration records only
    // (`ProxyGrantRecord[]`) and MUST stay preserved in `nexus.db` without ever being exported
    // as outbound `proxy_grants` policy. Keep the `{ grants, routes }` response shape for
    // plugin compatibility while exporting ONLY per-agent `agent_proxy_overrides` routes.
    let grants: Vec<Value> = Vec::new();
    let mut routes = Vec::new();

    // Real core `agent_proxy_overrides` -> `proxy_routes`
    if identity_table_exists(&conn, "agent_proxy_overrides").await? {
        let mut rows = conn
            .query(
                "SELECT agent_id, proxy_url FROM agent_proxy_overrides",
                (),
            )
            .await
            .map_err(|e| format!("query legacy agent_proxy_overrides: {e}"))?;
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| format!("read legacy agent_proxy_overrides row: {e}"))?
        {
            let agent_id: String = row
                .get(0)
                .map_err(|e| format!("decode agent_proxy_overrides.agent_id: {e}"))?;
            let proxy_url: Option<String> = row.get(1).ok().flatten();
            if let Some(url) = proxy_url.filter(|u| !u.trim().is_empty()) {
                routes.push(json!({
                    "agentId": agent_id,
                    "proxyUrl": url,
                }));
            }
        }
    }

    Ok(json!({ "grants": grants, "routes": routes }))
}

#[cfg(test)]
mod utility_proxy_route_tests {
    use super::*;

    fn caller(
        kind: Kind,
        locality: Locality,
        tier: Tier,
        agent_id: Option<&str>,
        session_id: Option<&str>,
    ) -> DaemonIpcCaller {
        DaemonIpcCaller {
            name: Some("caller".to_string()),
            project: "default".to_string(),
            session_id: session_id.map(str::to_string),
            agent_id: agent_id.map(str::to_string),
            runtime_id: None,
            client_key: None,
            kind,
            locality,
            access: None,
            principal_id: None,
            tier,
            device_authority: None,
        }
    }

    #[test]
    fn utility_codex_route_is_dispatched_and_strictly_denies_agents_and_remote_callers() {
        assert!(is_plugin_control_method("local.proxy.utility_codex_route"));
        assert!(!is_strict_local_operator_or_gateway_service(None));
        assert!(!is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::Agent,
            Locality::Local,
            Tier::Agent,
            Some("a_worker"),
            None,
        ))));
        assert!(!is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::Agent,
            Locality::Local,
            Tier::Admin,
            Some("a_priv"),
            None,
        ))));
        assert!(!is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::Human,
            Locality::External,
            Tier::Admin,
            None,
            None,
        ))));
        assert!(!is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::App,
            Locality::Local,
            Tier::Admin,
            None,
            Some("not-gateway-service"),
        ))));
        assert!(!is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::Human,
            Locality::Local,
            Tier::Admin,
            None,
            None,
        ))));
        assert!(is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::Human,
            Locality::Local,
            Tier::Admin,
            None,
            Some(LOCAL_OPERATOR_SESSION_ID),
        ))));
        assert!(is_strict_local_operator_or_gateway_service(Some(&caller(
            Kind::App,
            Locality::Local,
            Tier::Agent,
            None,
            Some(GATEWAY_SERVICE_SESSION_ID),
        ))));
    }
}

#[cfg(test)]
mod proxy_access_control_tests {
    use super::*;
    use crate::cli::plugin_registry::{
        PluginDependency, PluginLifecycleHooks, PluginManifest, PluginRequires, PluginTier,
    };
    use crate::daemon::plugin_manager::ActivePluginRuntime;
    use crate::daemon::proxy_control::raw_stream::RawStreamRecord;
    use nexus_common::Config;
    use nexus_store::{PluginDbPolicy, PluginStorageTier, Store};
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::path::PathBuf;
    use std::sync::Arc;

    fn strict_operator() -> DaemonIpcCaller {
        DaemonIpcCaller {
            name: Some("operator".to_string()),
            project: "default".to_string(),
            session_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
            agent_id: None,
            runtime_id: None,
            client_key: None,
            kind: Kind::Human,
            locality: Locality::Local,
            access: Some("local-operator".to_string()),
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }
    }

    fn active_plugin(
        id: &str,
        deps: &[&str],
        caps: &[&str],
        db_token: Option<String>,
    ) -> ActivePluginRuntime {
        let manifest = PluginManifest {
            schema_version: 2,
            id: id.to_string(),
            package: format!("@test/{id}"),
            version: "1.0.0".to_string(),
            display_name: None,
            summary: None,
            tier: PluginTier::Standard,
            cli_subcommand: None,
            commands: Vec::new(),
            binary: "bin/plugin".to_string(),
            state_dir: None,
            requires: PluginRequires::default(),
            dependencies: deps
                .iter()
                .map(|dep| PluginDependency {
                    plugin: (*dep).to_string(),
                    min_version: None,
                    optional: false,
                })
                .collect(),
            storage: None,
            provides: Vec::new(),
            hooks: Vec::new(),
            lifecycle_states: Vec::new(),
            lifecycle: PluginLifecycleHooks::default(),
            capabilities: caps.iter().map(|c| (*c).to_string()).collect(),
            files: BTreeMap::new(),
            provider_protocol: None,
        };
        ActivePluginRuntime {
            id: id.to_string(),
            install_dir: PathBuf::from("/tmp"),
            binary_path: PathBuf::from("/tmp/plugin"),
            activated_binary: None,
            state_dir: id.to_string(),
            manifest,
            db_token,
        }
    }

    async fn setup_state_with_plugins() -> (tempfile::TempDir, AppState, String, String, String) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(Store::open(&db_path.to_string_lossy()).await.unwrap());
        store.migrate().await.unwrap();
        let engine = nexus_store::PluginDbEngine::open(&db_path).unwrap();
        let mut cfg = Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store, &cfg).with_plugin_db(engine);
        let db = state
            .plugin_db
            .as_ref()
            .expect("AppState must initialize plugin_db");

        let issue = |plugin_id: &str, prefix: &str| {
            db.issue_credential(PluginDbPolicy {
                plugin_id: plugin_id.to_string(),
                prefix: prefix.to_string(),
                tier: PluginStorageTier::Standard,
                derived_read_tables: HashSet::new(),
                derived_read_view_prefixes: HashMap::new(),
                in_migration_hook: false,
                budget_override: None,
                read_deadline_ms: None,
            })
            .expect("issue plugin token")
        };

        let dep_tok = issue("proxy-consumer", "pcons_");
        let legacy_dep_tok = issue("egregore-proxy-consumer", "epcons_");
        let unrelated_tok = issue("unrelated-plugin", "unrel_");

        let mut active = BTreeMap::new();
        active.insert(
            "proxy-consumer".to_string(),
            active_plugin("proxy-consumer", &["proxy"], &[], Some(dep_tok.clone())),
        );
        active.insert(
            "egregore-proxy-consumer".to_string(),
            active_plugin(
                "egregore-proxy-consumer",
                &["egregore.proxy"],
                &[],
                Some(legacy_dep_tok.clone()),
            ),
        );
        active.insert(
            "proxy-provider".to_string(),
            active_plugin("proxy-provider", &[], &["proxy.routing"], None),
        );
        active.insert(
            "unrelated-plugin".to_string(),
            active_plugin("unrelated-plugin", &["identities"], &[], Some(unrelated_tok.clone())),
        );
        state.plugin_manager.install_test_active_plugins(active);
        (dir, state, dep_tok, legacy_dep_tok, unrelated_tok)
    }

    #[tokio::test]
    async fn plugin_depends_on_proxy_checks_enabled_dependencies_and_routing_capability() {
        let (_dir, state, _, _, _) = setup_state_with_plugins().await;
        assert!(state.plugin_manager.plugin_depends_on_proxy("proxy-consumer"));
        assert!(
            state
                .plugin_manager
                .plugin_depends_on_proxy("egregore-proxy-consumer")
        );
        assert!(state.plugin_manager.plugin_depends_on_proxy("proxy-provider"));
        assert!(!state.plugin_manager.plugin_depends_on_proxy("unrelated-plugin"));
        assert!(!state.plugin_manager.plugin_depends_on_proxy("disabled-or-missing"));
    }

    #[tokio::test]
    async fn proxy_mode_get_reports_proxy_on_accurately_and_enforces_access() {
        let (_dir, state, dep_tok, _, unrelated_tok) = setup_state_with_plugins().await;
        assert!(is_plugin_control_method("proxy.mode.get"));

        // Unrelated plugin and anonymous caller are forbidden.
        let denied_anon = handle_query(
            &state,
            "req-anon".into(),
            None,
            "proxy.mode.get",
            json!({}),
        )
        .await;
        assert_eq!(denied_anon.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

        let denied_unrel = handle_query(
            &state,
            "req-unrel".into(),
            None,
            "proxy.mode.get",
            json!({ "pluginToken": unrelated_tok }),
        )
        .await;
        assert_eq!(
            denied_unrel.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN)
        );

        // Initially not healthy & routing not ready -> proxyOn == false.
        state
            .generic_proxy_lifecycle
            .set_global_enabled(false, Some("stopped".into()));
        state
            .plugin_runtime
            .set_proxy_routing_endpoint_for(crate::daemon::proxy_control::lifecycle::ProxySlot::Generic, None);
        let off_resp = handle_query(
            &state,
            "req-off".into(),
            None,
            "proxy.mode.get",
            json!({ "pluginToken": dep_tok }),
        )
        .await;
        assert!(off_resp.error.is_none(), "expected ok: {off_resp:?}");
        let off_val = off_resp.result.expect("result");
        assert_eq!(off_val["mode"], json!("off"));
        assert_eq!(off_val["globalEnabled"], json!(false));
        assert_eq!(off_val["proxyOn"], json!(false));
        assert_eq!(off_val["reason"], json!("stopped"));

        // Mode On + global enabled, but routing endpoint not yet ready -> proxyOn still false.
        state.generic_proxy_lifecycle.set_global_enabled(true, None);
        state.generic_proxy_lifecycle.mark_healthy();
        let not_ready_resp = handle_query(
            &state,
            "req-not-ready".into(),
            Some(strict_operator()),
            "proxy.mode.get",
            Value::Null,
        )
        .await;
        assert!(not_ready_resp.error.is_none());
        let not_ready_val = not_ready_resp.result.expect("result");
        assert_eq!(not_ready_val["mode"], json!("on"));
        assert_eq!(not_ready_val["globalEnabled"], json!(true));
        assert_eq!(not_ready_val["proxyOn"], json!(false));

        // Routing endpoint ready + mode On + global enabled -> proxyOn == true.
        state.plugin_runtime.set_proxy_routing_endpoint_for(
            crate::daemon::proxy_control::lifecycle::ProxySlot::Generic,
            Some("http://127.0.0.1:4199".into()),
        );
        let on_resp = handle_query(
            &state,
            "req-on".into(),
            None,
            "proxy.mode.get",
            json!({ "pluginToken": dep_tok }),
        )
        .await;
        assert!(on_resp.error.is_none());
        let on_val = on_resp.result.expect("result");
        assert_eq!(on_val["mode"], json!("on"));
        assert_eq!(on_val["globalEnabled"], json!(true));
        assert_eq!(on_val["proxyOn"], json!(true));
    }

    #[tokio::test]
    async fn proxy_status_enforces_access_and_validates_proxy_choice() {
        let (_dir, mut state, dep_tok, _, unrelated_tok) = setup_state_with_plugins().await;
        state.plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
            _dir.path().to_path_buf(),
            state.plugin_db.clone(),
            state.retention_registry.clone(),
        );
        let mut active = BTreeMap::new();
        active.insert(
            "proxy-consumer".to_string(),
            active_plugin("proxy-consumer", &["proxy"], &[], Some(dep_tok.clone())),
        );
        active.insert(
            "unrelated-plugin".to_string(),
            active_plugin("unrelated-plugin", &["identities"], &[], Some(unrelated_tok.clone())),
        );
        state.plugin_manager.install_test_active_plugins(active);
        assert!(is_plugin_control_method("proxy.status"));

        let denied_anon = handle_query(&state, "ps-anon".into(), None, "proxy.status", json!({})).await;
        assert_eq!(denied_anon.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

        let denied_unrel = handle_query(
            &state,
            "ps-unrel".into(),
            None,
            "proxy.status",
            json!({ "pluginToken": unrelated_tok }),
        )
        .await;
        assert_eq!(denied_unrel.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

        let bad_slot = handle_query(
            &state,
            "ps-bad".into(),
            Some(strict_operator()),
            "proxy.status",
            json!({ "proxyChoice": "bogus" }),
        )
        .await;
        assert_eq!(bad_slot.error.as_ref().map(|e| e.code), Some(codes::INVALID_PARAMS));

        let ok_plugin = handle_query(
            &state,
            "ps-plg".into(),
            None,
            "proxy.status",
            json!({ "pluginToken": dep_tok }),
        )
        .await;
        assert!(ok_plugin.error.is_none(), "expected ok: {ok_plugin:?}");
        let val = ok_plugin.result.expect("result");
        assert_eq!(val["installed"], json!(false));
        assert_eq!(val["running"], json!(false));
        assert_eq!(val["capabilitiesReported"], json!(false));
        assert_eq!(val["capabilities"], json!({ "rawStream": false, "bodyHooks": false }));
        assert!(val["slots"]["legacy"].is_object());
        assert!(val["slots"]["generic"].is_object());
        assert!(val["perAgent"].is_array());
    }

    #[tokio::test]
    async fn proxy_raw_stream_read_allows_proxy_dependent_plugin_and_rejects_others() {
        let (_dir, state, dep_tok, _, unrelated_tok) = setup_state_with_plugins().await;
        assert!(is_plugin_control_method("proxy.raw_stream.read"));

        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::End {
                    number: 0,
                    exchange_id: "0123456789abcdef0123456789abcdef".into(),
                    binding_id: "b_demo".into(),
                    ts: 1000,
                    ok: true,
                    status: Some(200),
                    reason: None,
                    caller: None,
                    step: None,
                },
            )
            .await;

        let denied = handle_query(
            &state,
            "req-unrel".into(),
            None,
            "proxy.raw_stream.read",
            json!({ "pluginToken": unrelated_tok, "after": 0 }),
        )
        .await;
        assert_eq!(denied.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

        let ok = handle_query(
            &state,
            "req-dep".into(),
            None,
            "proxy.raw_stream.read",
            json!({ "pluginToken": dep_tok, "after": 0, "waitMs": 0 }),
        )
        .await;
        assert!(ok.error.is_none(), "expected ok: {ok:?}");
        let res = ok.result.expect("result");
        assert_eq!(res["lastNumber"], json!(1));
        assert_eq!(res["records"].as_array().map(Vec::len), Some(1));
    }

    #[tokio::test]
    async fn proxy_exchange_stop_enforces_access_and_validates_exchange_id() {
        let (_dir, state, dep_tok, _, unrelated_tok) = setup_state_with_plugins().await;
        assert!(is_plugin_control_method("proxy.exchange.stop"));

        let denied = handle_query(
            &state,
            "req-unrel".into(),
            None,
            "proxy.exchange.stop",
            json!({
                "pluginToken": unrelated_tok,
                "exchangeId": "0123456789abcdef0123456789abcdef"
            }),
        )
        .await;
        assert_eq!(denied.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

        let invalid = handle_query(
            &state,
            "req-bad-id".into(),
            None,
            "proxy.exchange.stop",
            json!({
                "pluginToken": dep_tok,
                "exchangeId": "not-an-opaque-id"
            }),
        )
        .await;
        assert_eq!(
            invalid.error.as_ref().map(|e| e.code),
            Some(codes::INVALID_PARAMS)
        );
    }

    #[tokio::test]
    async fn proxy_evaluate_response_enforces_routing_token_or_strict_operator() {
        let (_dir, state, dep_tok, _, unrelated_tok) = setup_state_with_plugins().await;
        assert!(is_plugin_control_method("plugin.proxy.evaluate_response"));

        // Issue a token for the proxy.routing provider plugin too.
        let routing_tok = state
            .plugin_db
            .as_ref()
            .expect("plugin_db")
            .issue_credential(PluginDbPolicy {
                plugin_id: "proxy-provider".to_string(),
                prefix: "pprov_".to_string(),
                tier: PluginStorageTier::Standard,
                derived_read_tables: HashSet::new(),
                derived_read_view_prefixes: HashMap::new(),
                in_migration_hook: false,
                budget_override: None,
                read_deadline_ms: None,
            })
            .expect("issue routing token");

        // Anonymous, unrelated plugin, and proxy-dependent (non-routing) plugin are denied.
        let denied_anon = handle_query(
            &state,
            "req-anon".into(),
            None,
            "plugin.proxy.evaluate_response",
            json!({ "stage": "piece" }),
        )
        .await;
        assert_eq!(
            denied_anon.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN)
        );

        let denied_unrel = handle_query(
            &state,
            "req-unrel".into(),
            None,
            "plugin.proxy.evaluate_response",
            json!({ "pluginToken": unrelated_tok, "stage": "piece" }),
        )
        .await;
        assert_eq!(
            denied_unrel.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN)
        );

        let denied_dep = handle_query(
            &state,
            "req-dep".into(),
            None,
            "plugin.proxy.evaluate_response",
            json!({ "pluginToken": dep_tok, "stage": "piece" }),
        )
        .await;
        assert_eq!(
            denied_dep.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN)
        );

        // Authenticated proxy.routing pluginToken succeeds.
        let ok_routing = handle_query(
            &state,
            "req-routing".into(),
            None,
            "plugin.proxy.evaluate_response",
            json!({ "pluginToken": routing_tok, "stage": "piece" }),
        )
        .await;
        assert!(ok_routing.error.is_none(), "expected ok: {ok_routing:?}");
        assert_eq!(ok_routing.result.expect("result")["action"], json!("pass"));

        // Strict local operator succeeds.
        let ok_op = handle_query(
            &state,
            "req-op".into(),
            Some(strict_operator()),
            "plugin.proxy.evaluate_response",
            json!({ "stage": "head" }),
        )
        .await;
        assert!(ok_op.error.is_none(), "expected ok: {ok_op:?}");
        assert_eq!(ok_op.result.expect("result")["action"], json!("pass"));
    }

    #[test]
    fn parse_home_only_from_proc_environ_extracts_only_home_and_ignores_secrets() {
        let raw = b"ANTHROPIC_API_KEY=sk-ant-secret\0HOME=/srv/accounts/homes/acc_123\0NEXUS_TOKEN=nx_secret\0";
        assert_eq!(
            parse_home_only_from_proc_environ(raw).as_deref(),
            Some("/srv/accounts/homes/acc_123")
        );
        assert_eq!(
            parse_home_only_from_proc_environ(b"ANTHROPIC_API_KEY=sk-ant-secret\0PATH=/usr/bin\0"),
            None
        );
        assert_eq!(
            parse_home_only_from_proc_environ(b"HOME=\0OTHER=1\0"),
            None
        );
        assert_eq!(
            parse_home_only_from_proc_environ(b"HOME=/bad\nline\0"),
            None
        );
    }

    #[test]
    fn proxy_request_decision_deserializes_login_handle_name_and_project_id() {
        let decision: crate::daemon::plugin_runtime::ProxyRequestDecision =
            serde_json::from_value(json!({
                "allow": true,
                "accountRef": "acc_work",
                "loginHandle": "work@example.test",
                "loginName": "work@example.test",
                "projectId": "proj-1"
            }))
            .expect("deserialize ProxyRequestDecision");
        assert_eq!(decision.account_ref.as_deref(), Some("acc_work"));
        assert_eq!(decision.login_handle.as_deref(), Some("work@example.test"));
        assert_eq!(decision.login_name.as_deref(), Some("work@example.test"));
        assert_eq!(decision.project_id.as_deref(), Some("proj-1"));
    }

    #[tokio::test]
    async fn runtime_account_login_update_keeps_display_name_out_of_handle_and_rejects_raw_ids() {
        let (_dir, state, _, _, _) = setup_state_with_plugins().await;
        let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
        let agents = nexus_store::repos::Agents::new(&state.store);
        agents
            .create(nexus_store::repos::NewAgent {
                agent_id: "a_login_test".into(),
                name: Some("login-worker".into()),
                project: "default".into(),
                default_harness: Some("agy".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .expect("create agent");
        runtimes
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: "s_login_test".into(),
                agent_id: "a_login_test".into(),
                harness: "agy".into(),
                cwd: None,
                transport: Some("pty".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .expect("create runtime");

        // Display-only host login must go into account_login_name ONLY, never account_login_handle.
        crate::daemon::proxy_control::events::update_runtime_account_login_from_proxy(
            &state,
            "s_login_test",
            Some("a_login_test"),
            Some("This computer's login"),
            Some("This computer's login"),
        )
        .await;
        let row = runtimes
            .find_by_runtime_id("s_login_test")
            .await
            .expect("query")
            .expect("row");
        assert_eq!(row.account_login_handle, None);
        assert_eq!(
            row.account_login_name.as_deref(),
            Some("This computer's login")
        );

        // Raw IDs and unknown-login must be ignored (leaving previous proven login intact).
        crate::daemon::proxy_control::events::update_runtime_account_login_from_proxy(
            &state,
            "s_login_test",
            Some("a_login_test"),
            Some("unknown-login"),
            Some("acc_01TESTRAWID"),
        )
        .await;
        let row2 = runtimes
            .find_by_runtime_id("s_login_test")
            .await
            .expect("query")
            .expect("row");
        assert_eq!(row2.account_login_handle, None);
        assert_eq!(
            row2.account_login_name.as_deref(),
            Some("This computer's login")
        );

        // Real sign-in handle populates both handle and name.
        crate::daemon::proxy_control::events::update_runtime_account_login_from_proxy(
            &state,
            "s_login_test",
            Some("a_login_test"),
            Some("work@example.test"),
            Some("work@example.test"),
        )
        .await;
        let row3 = runtimes
            .find_by_runtime_id("s_login_test")
            .await
            .expect("query")
            .expect("row");
        assert_eq!(
            row3.account_login_handle.as_deref(),
            Some("work@example.test")
        );
        assert_eq!(
            row3.account_login_name.as_deref(),
            Some("work@example.test")
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn supervised_plugin_is_not_an_operator_and_copies_have_no_grant() {
        use crate::operator_provenance::compute_file_sha256;
        let (dir, state, ..) = setup_state_with_plugins().await;
        *state.process_identity_policy.write().unwrap() = crate::daemon::process_identity::ProcessIdentityPolicy {
            enforce_process_ancestry: true,
            enforce_session_key_proof: true,
            enforce_operator_tty: true,
            enforce_provenance_kind: true,
            enforce_script_identity: true,
            enforce_script_envelope: true,
            enforce_session_mint: true,
            enforce_session_succession: true,
            enforce_fork_isolation: true,
            enforce_workspace_cwd: true,
        };
        let path = dir.path().join("worker");
        std::fs::copy("/bin/sh", &path).unwrap();
        let digest = compute_file_sha256(&path).unwrap();
        let launch = |binary: &Path| {
            tokio::process::Command::new(binary)
                .arg("-c")
                .arg("trap '' HUP TERM INT; while :; do sleep 1; done")
                .stdin(std::process::Stdio::piped())
                .process_group(0)
                .kill_on_drop(true)
                .spawn()
                .unwrap()
        };
        let mut child = launch(&path);
        let peer = |pid| PeerProvenance::UnixSocket {
            pid: Some(pid),
            uid: OsProcessProvenanceProbe.current_euid(),
        };
        let pid = child.id().unwrap();
        // Let the spawned executable settle before the identity probe reads /proc/<pid>/exe.
        {
            use crate::operator_provenance::ProcessProvenanceProbe as _;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while OsProcessProvenanceProbe.process_exe(pid).as_deref() != Some(path.as_path())
                || OsProcessProvenanceProbe.process_start_ticks(pid).is_none()
            {
                let status = child.try_wait().unwrap();
                assert!(
                    std::time::Instant::now() < deadline,
                    "worker identity never became visible (status={status:?})"
                );
                assert_eq!(status, None, "worker exited before identity checks");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
        let check = |pid, method: &str| {
            let mut req = DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "test".into(),
                request_id: "test".into(),
                caller: Some(strict_operator()),
                call: DaemonIpcCall::Query { method: method.into(), params: json!({}) },
            };
            let state = &state;
            async move {
                verify_request_process_identity(state, &mut req, "test", None, &peer(pid),
                    &OsProcessProvenanceProbe, false).await?;
                Ok::<_, (i32, String)>(req.caller.unwrap())
            }
        };
        let mut accounts = active_plugin("accounts", &[], &["accounts.provider"], None);
        accounts.binary_path = path.clone();
        accounts.manifest.files.insert("bin/plugin".into(), digest.clone());
        let mut lens = active_plugin("lens", &[], &[], None);
        lens.binary_path = path.clone();
        lens.manifest.files.insert("bin/plugin".into(), digest.clone());
        lens.manifest.hooks.push(serde_json::from_value(json!({
            "hook":"live.stream", "rpc":"lens.live", "timeoutMs":5000
        })).unwrap());
        state.plugin_manager.install_test_active_plugins(BTreeMap::from([
            ("accounts".to_string(), accounts), ("lens".to_string(), lens),
            ("identities".to_string(), active_plugin("identities", &[], &["identities.carrier"], None)),
            ("proxy".to_string(), active_plugin("proxy", &[], &["proxy.routing"], None)),
        ]));
        let pool = state.plugin_manager.worker_pool();
        let registration = pool.track_worker(&child, "accounts");
        for method in ["whoami", "account_binding.get", "account_binding.list", "plugin.legacy.export_accounts"] {
            let caller = check(pid, method).await.unwrap();
            assert_eq!(caller.kind, Kind::System);
            assert_eq!(caller.name.as_deref(), Some("plugin accounts"));
            assert!(!is_local_operator(&caller));
        }
        for method in ["account_binding.sync", "local.operator.token", "live.subscribe"] {
            assert!(check(pid, method).await.is_err());
        }
        let other = launch(&path);
        let copy = dir.path().join("copy");
        std::fs::create_dir(&copy).unwrap();
        let copy = copy.join("worker");
        std::fs::copy(&path, &copy).unwrap();
        let copied = launch(&copy);
        for child in [&other, &copied] {
            assert!(check(child.id().unwrap(), "account_binding.get").await.is_err());
        }
        drop(registration);
        assert!(check(pid, "account_binding.get").await.is_err());
        let bad = pool.track_pinned(pid, "accounts", &path, "wrong".into());
        assert!(check(pid, "account_binding.get").await.is_err());
        drop(bad);
        {
            use crate::operator_provenance::ProcessProvenanceProbe as _;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while OsProcessProvenanceProbe.process_start_ticks(pid).is_none() {
                let status = child.try_wait().unwrap();
                assert_eq!(status, None, "worker exited before lens bridge");
                assert!(
                    std::time::Instant::now() < deadline,
                    "worker start ticks remained unavailable while alive"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
        let bridge = pool.track_worker(&child, "lens");
        assert_eq!(check(pid, "live.subscribe").await.unwrap().kind, Kind::System);
        assert!(check(pid, "account_binding.get").await.is_err());
        drop(bridge);
        let proxy = pool.track_pinned(pid, "proxy", &path, digest.clone());
        for method in ["whoami", "plugin.legacy.export_proxy_grants", "plugin.proxy.evaluate_request", "plugin.proxy.evaluate_response"] {
            assert_eq!(check(pid, method).await.unwrap().kind, Kind::System);
        }
        assert!(check(pid, "account_binding.list").await.is_err());
        assert!(check(pid, "plugin.legacy.export_accounts").await.is_err());
        assert!(check(pid, "plugin.enable").await.is_err());
        drop(proxy);
        let identity = pool.track_pinned(pid, "identities", &path, digest.clone());
        assert_eq!(check(pid, "plugin.legacy.export_identities").await.unwrap().kind, Kind::System);
        assert!(check(pid, "session_binding.set").await.is_err());
        assert!(check(pid, "plugin.legacy.export_proxy_grants").await.is_err());
        drop(identity);
        let _migration = pool.track_pinned(pid, "gateway", &path, digest);
        assert_eq!(check(pid, "plugin.legacy.export_gateway_store").await.unwrap().kind, Kind::System);
        assert!(check(pid, "plugin.enable").await.is_err());
    }

    #[tokio::test]
    async fn plugin_capability_auth_allows_proxy_ingest_and_account_reads_under_strict_policy() {
        use crate::cli::plugin_registry::ACCOUNTS_PROVIDER_CAPABILITY;
        use crate::daemon::process_identity::ProcessIdentityPolicy;
        use crate::operator_provenance::{
            PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
        };
        use nexus_contracts::{DaemonIpcCall, DaemonIpcRequest, DAEMON_IPC_PROTOCOL_VERSION};

        struct StaticProbe {
            euid: u32,
        }

        impl ProcessProvenanceProbe for StaticProbe {
            fn current_euid(&self) -> Option<u32> {
                Some(self.euid)
            }

            fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
                Ok(ProcessSnapshot {
                    pid,
                    ppid: Some(1),
                    comm: Some("plugin".into()),
                    cmdline: vec!["plugin".into()],
                    cgroup_text: Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
                })
            }

            fn process_exe(&self, _pid: u32) -> Option<PathBuf> {
                Some(PathBuf::from("/usr/bin/plugin"))
            }

            fn process_start_ticks(&self, _pid: u32) -> Option<u64> {
                Some(123)
            }

            fn process_tty(&self, _pid: u32) -> Option<ProcessTtyInfo> {
                Some(ProcessTtyInfo {
                    tty_nr: 0,
                    pgrp: 500,
                    tpgid: -1,
                })
            }
        }

        let (_dir, state, _, _, unrelated_tok) = setup_state_with_plugins().await;
        let db = state.plugin_db.as_ref().expect("plugin_db");
        let issue = |plugin_id: &str, prefix: &str| {
            db.issue_credential(PluginDbPolicy {
                plugin_id: plugin_id.to_string(),
                prefix: prefix.to_string(),
                tier: PluginStorageTier::Standard,
                derived_read_tables: HashSet::new(),
                derived_read_view_prefixes: HashMap::new(),
                in_migration_hook: false,
                budget_override: None,
                read_deadline_ms: None,
            })
            .expect("issue plugin token")
        };

        let routing_tok = issue("proxy-provider", "pprov_");
        let accounts_tok = issue("accounts-provider", "aprov_");

        let mut active = BTreeMap::new();
        active.insert(
            "proxy-provider".to_string(),
            active_plugin(
                "proxy-provider",
                &[],
                &["proxy.routing"],
                Some(routing_tok.clone()),
            ),
        );
        active.insert(
            "accounts-provider".to_string(),
            active_plugin(
                "accounts-provider",
                &["proxy"],
                &[ACCOUNTS_PROVIDER_CAPABILITY],
                Some(accounts_tok.clone()),
            ),
        );
        active.insert(
            "unrelated-plugin".to_string(),
            active_plugin("unrelated-plugin", &["identities"], &[], Some(unrelated_tok.clone())),
        );
        state.plugin_manager.install_test_active_plugins(active);

        *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy {
            enforce_process_ancestry: true,
            enforce_session_key_proof: true,
            enforce_operator_tty: true,
            enforce_provenance_kind: true,
            enforce_script_identity: true,
            enforce_script_envelope: true,
            enforce_session_mint: true,
            enforce_session_succession: true,
            enforce_fork_isolation: true,
            enforce_workspace_cwd: true,
        };

        let probe = StaticProbe { euid: 1000 };
        let same_uid = PeerProvenance::UnixSocket {
            pid: Some(500),
            uid: Some(1000),
        };
        let other_uid = PeerProvenance::UnixSocket {
            pid: Some(500),
            uid: Some(1001),
        };

        let send = |req_id: &str,
                    caller: Option<DaemonIpcCaller>,
                    method: &str,
                    params: Value,
                    prov: PeerProvenance| {
            let state = &state;
            let probe = &probe;
            let req = DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: "test-ipc-token".into(),
                request_id: req_id.into(),
                caller,
                call: DaemonIpcCall::Query {
                    method: method.into(),
                    params,
                },
            };
            async move {
                crate::daemon::daemon_ipc::handle_request_with_key_proof(
                    state,
                    "test-ipc-token",
                    req,
                    &prov,
                    probe,
                    "boot-test",
                    None,
                )
                .await
            }
        };

        let receipt = json!({
            "kind": "pact_recorded", "tier": "pact", "agentId": "a_bound",
            "sessionId": "s_proxy_test", "clientMessageId": "message", "ts": 123,
        });
        let parse = crate::daemon::daemon_ipc::recorder_receipt;
        assert!(parse(&receipt).is_some());
        for (key, value) in [("kind", "input_seen"), ("tier", "proxy"),
            ("clientMessageId", ""), ("accountLoginHandle", "other")] {
            let mut changed = receipt.clone();
            changed[key] = json!(value);
            assert!(parse(&changed).is_none());
        }
        let unverified = send("unverified-receipt", Some(strict_operator()),
            "proxy.event", receipt, same_uid.clone()).await;
        assert!(unverified.error.is_some(), "a receipt alone cannot identify the runner");

        // 1. Same-UID proxy.routing plugin succeeds on proxy.event and proxy.raw_stream.ingest.
        let ev_ok = send(
            "ev-ok",
            Some(strict_operator()),
            "proxy.event",
            json!({
                "pluginToken": routing_tok,
                "kind": "provider_healthy",
                "sessionId": "s_proxy_test",
            }),
            same_uid.clone(),
        )
        .await;
        assert!(ev_ok.error.is_none(), "expected proxy.event ok: {ev_ok:?}");
        assert_eq!(ev_ok.result.expect("result")["accepted"], json!(true));

        let raw_ok = send(
            "raw-ok",
            None,
            "proxy.raw_stream.ingest",
            json!({
                "pluginToken": routing_tok,
                "kind": "gap",
                "oldestAvailable": 1,
                "requestedAfter": 0,
            }),
            same_uid.clone(),
        )
        .await;
        assert!(
            raw_ok.error.is_none(),
            "expected proxy.raw_stream.ingest ok: {raw_ok:?}"
        );

        // 2. Same-UID accounts.provider plugin succeeds on read-only account_binding.{get,list}
        //    and their camelCase aliases.
        for (req_id, method, params) in [
            (
                "ab-get-ok",
                "account_binding.get",
                json!({ "pluginToken": accounts_tok, "agentId": "a_missing" }),
            ),
            (
                "ab-get-camel-ok",
                "local.accountBinding.get",
                json!({ "pluginToken": accounts_tok, "agentId": "a_missing" }),
            ),
            (
                "ab-list-ok",
                "account_binding.list",
                json!({ "pluginToken": accounts_tok }),
            ),
            (
                "ab-list-camel-ok",
                "local.accountBinding.list",
                json!({ "pluginToken": accounts_tok }),
            ),
        ] {
            let resp = send(req_id, None, method, params, same_uid.clone()).await;
            assert!(resp.error.is_none(), "expected {method} ok: {resp:?}");
        }

        // 3. Mutating account_binding RPC stays denied even with accounts.provider pluginToken.
        let mut_denied = send(
            "ab-mut-denied",
            Some(strict_operator()),
            "account_binding.set_provider_status",
            json!({
                "pluginToken": accounts_tok,
                "providerId": "accounts",
                "status": "active",
            }),
            same_uid.clone(),
        )
        .await;
        assert!(
            mut_denied.error.is_some(),
            "mutating account_binding.set_provider_status must stay denied: {mut_denied:?}"
        );

        // 4. Cross-capability, unrelated, bogus, and missing tokens are all denied with auth errors.
        for (req_id, method, params) in [
            (
                "ev-wrong-cap",
                "proxy.event",
                json!({
                    "pluginToken": accounts_tok,
                    "kind": "provider_healthy",
                    "sessionId": "s_proxy_test",
                }),
            ),
            (
                "ev-unrel",
                "proxy.event",
                json!({
                    "pluginToken": unrelated_tok,
                    "kind": "provider_healthy",
                    "sessionId": "s_proxy_test",
                }),
            ),
            (
                "ev-bogus",
                "proxy.event",
                json!({
                    "pluginToken": "nx_plg_bogus",
                    "kind": "provider_healthy",
                    "sessionId": "s_proxy_test",
                }),
            ),
            (
                "ev-missing",
                "proxy.event",
                json!({
                    "kind": "provider_healthy",
                    "sessionId": "s_proxy_test",
                }),
            ),
            (
                "raw-wrong-cap",
                "proxy.raw_stream.ingest",
                json!({
                    "pluginToken": accounts_tok,
                    "kind": "gap",
                    "oldestAvailable": 1,
                    "requestedAfter": 0,
                }),
            ),
            (
                "ab-get-wrong-cap",
                "account_binding.get",
                json!({ "pluginToken": routing_tok, "agentId": "a_missing" }),
            ),
            (
                "ab-list-unrel",
                "account_binding.list",
                json!({ "pluginToken": unrelated_tok }),
            ),
            (
                "ab-list-missing",
                "account_binding.list",
                json!({}),
            ),
            (
                "proxy-mode-unrel",
                "proxy.mode.get",
                json!({ "pluginToken": unrelated_tok }),
            ),
            (
                "proxy-mode-missing",
                "proxy.mode.get",
                json!({}),
            ),
            (
                "proxy-status-unrel",
                "proxy.status",
                json!({ "pluginToken": unrelated_tok }),
            ),
            (
                "proxy-status-missing",
                "proxy.status",
                json!({}),
            ),
        ] {
            let resp = send(req_id, Some(strict_operator()), method, params, same_uid.clone()).await;
            assert!(
                matches!(
                    resp.error.as_ref().map(|e| e.code),
                    Some(codes::UNAUTHORIZED | codes::FORBIDDEN)
                ),
                "expected {req_id} ({method}) to be denied with auth error under strict policy: {resp:?}"
            );
        }

        // 4b. Same-UID proxy-dependent plugin succeeds on proxy.mode.get and proxy.status
        // under strict policy without a controlling TTY.
        for (req_id, method) in [
            ("proxy-mode-accounts", "proxy.mode.get"),
            ("proxy-status-accounts", "proxy.status"),
        ] {
            let resp = send(
                req_id,
                Some(strict_operator()),
                method,
                json!({ "pluginToken": accounts_tok }),
                same_uid.clone(),
            )
            .await;
            assert!(
                resp.error.is_none(),
                "expected {req_id} ({method}) ok with proxy-dependent token: {resp:?}"
            );
        }

        // 5. Different UID is refused even with valid capability tokens.
        for (req_id, method, params) in [
            (
                "ev-other-uid",
                "proxy.event",
                json!({
                    "pluginToken": routing_tok,
                    "kind": "provider_healthy",
                    "sessionId": "s_proxy_test",
                }),
            ),
            (
                "ab-list-other-uid",
                "account_binding.list",
                json!({ "pluginToken": accounts_tok }),
            ),
        ] {
            let resp = send(req_id, None, method, params, other_uid.clone()).await;
            assert_eq!(
                resp.error.as_ref().map(|e| e.code),
                Some(codes::UNAUTHORIZED),
                "expected {req_id} to be UNAUTHORIZED for other UID: {resp:?}"
            );
        }
    }
}
