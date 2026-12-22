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
            | "local.proxy.utility_codex_route"
            | "plugin.cli.verify_caller_tier"
    )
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
                Ok(record) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "plugin": record,
                        "derivedGrants": state.plugin_manager.derived_grants(),
                    }),
                ),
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
                Ok(record) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "plugin": record,
                        "derivedGrants": state.plugin_manager.derived_grants(),
                    }),
                ),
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
                Ok(record) => DaemonIpcResponse::success(request_id, json!({ "plugin": record })),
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
                Ok(record) => DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "plugin": record,
                        "derivedGrants": state.plugin_manager.derived_grants(),
                    }),
                ),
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
                Ok(record) => DaemonIpcResponse::success(
                    request_id,
                    json!({ "plugin": record, "purged": req.purge }),
                ),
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
                            p.in_migration_hook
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
                            p.in_migration_hook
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
                            p.in_migration_hook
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
                            p.in_migration_hook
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
            // (`accounts` order 100 -> `proxy` order 200) for a live model HTTP request.
            // Strictly restricted to an authenticated `pluginToken` whose plugin declares the
            // `proxy.routing` capability OR a strict local human operator (`is_strict_local_operator`).
            // Never allows `caller: None` or arbitrary local Admin/System callers (prevents
            // credential exfiltration by local agents reading `daemon-ipc-endpoint.json`).
            let proxy_plugin_ok = params
                .get("pluginToken")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .and_then(|tok| state.plugin_db.as_ref().map(|db| (db, tok)))
                .is_some_and(|(db, tok)| {
                    db.authenticate(tok).is_ok_and(|p| {
                        state
                            .plugin_manager
                            .plugin_has_capability(&p.plugin_id, "proxy.routing")
                    })
                });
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
            match state.plugin_runtime.dispatch_proxy_request(params).await {
                Ok(decision) => match serde_json::to_value(decision) {
                    Ok(val) => DaemonIpcResponse::success(request_id, val),
                    Err(err) => failure(
                        request_id,
                        codes::INTERNAL_ERROR,
                        format!("serialize proxy.request decision: {err}"),
                    ),
                },
                Err(err) => failure(request_id, err.code, err.message),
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
