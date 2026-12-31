//! T-1310 Core Seam 2 daemon IPC handlers:
//! - `account_binding.sync`
//! - `account_binding.set_account_status`
//! - `account_binding.set_provider_status`
//! - `account_binding.clear_provider`
//! - `account_binding.get`
//! - `account_binding.list`
//!
//! All mutating `account_binding.*` verbs are strictly restricted to local human operator /
//! authorized local module peer auth (`is_local_operator` with local locality and no agent
//! identity). Every agent session — explicitly including `privileged` (`Tier::Admin`) — is denied.

use std::collections::BTreeMap;
use std::path::Path;

use super::*;
use nexus_store::repos::{
    load_pinned_operator_public_key_in_dir, AccountBindingStatus, AccountBindings,
    ResolvedHarnessAccountInput, SignedAccountAttachmentsPayload,
};

use crate::cli::plugin_registry::{
    find_enabled_plugin_id_by_capability, operator_public_key_dir, ACCOUNTS_PROVIDER_CAPABILITY,
};

pub(super) fn is_account_binding_method(method: &str) -> bool {
    matches!(
        method,
        "account_binding.sync"
            | "local.accountBinding.sync"
            | "account_binding.set_account_status"
            | "local.accountBinding.setAccountStatus"
            | "account_binding.set_account_proxy"
            | "local.accountBinding.setAccountProxy"
            | "account_binding.set_provider_status"
            | "local.accountBinding.setProviderStatus"
            | "account_binding.clear_provider"
            | "local.accountBinding.clearProvider"
            | "account_binding.get"
            | "local.accountBinding.get"
            | "account_binding.list"
            | "local.accountBinding.list"
            | "account_binding.report_auth_probe"
            | "local.accountBinding.reportAuthProbe"
            | "agent_proxy.get"
            | "local.agentProxy.get"
            | "agent_proxy.set"
            | "local.agentProxy.set"
    )
}

fn is_strict_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c) && c.locality == Locality::Local && c.agent_id.is_none()
    })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SyncAccountBindingsRequest {
    agent_id: String,
    #[serde(default)]
    provider_id: Option<String>,
    signed_attachments: SignedAccountAttachmentsPayload,
    #[serde(default)]
    resolved_by_harness: BTreeMap<String, ResolvedHarnessAccountInput>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetAccountStatusRequest {
    account_id: String,
    status: AccountBindingStatus,
    #[serde(default)]
    expected_handle: Option<Option<String>>,
    #[serde(default)]
    env_overrides: Option<BTreeMap<String, String>>,
    #[serde(default)]
    env_unset: Option<Vec<String>>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetAccountProxyRequest {
    account_id: String,
    #[serde(default)]
    proxy_url: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetAgentProxyRequest {
    agent_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetAgentProxyRequest {
    agent_id: String,
    #[serde(default)]
    proxy_url: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SetProviderStatusRequest {
    provider_id: String,
    status: AccountBindingStatus,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClearProviderRequest {
    provider_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetAccountBindingsRequest {
    agent_id: String,
    #[serde(default)]
    harness: Option<String>,
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListAccountBindingsRequest {
    #[serde(default)]
    account_id: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReportAuthProbeRequest {
    harness: String,
    account_id: String,
    signed_in: bool,
    #[serde(default)]
    account_label: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    sign_in_url: Option<String>,
    #[serde(default)]
    device_code: Option<String>,
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
    provider_update: bool,
) -> DaemonIpcResponse {
    match method {
        "account_binding.sync" | "local.accountBinding.sync" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: SyncAccountBindingsRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let nexus_home = Path::new(state.nexus_home());
            let provider_id = match req
                .provider_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(explicit) => explicit.to_string(),
                None => match find_enabled_plugin_id_by_capability(
                    nexus_home,
                    ACCOUNTS_PROVIDER_CAPABILITY,
                ) {
                    Some(id) => id,
                    None => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            "providerId omitted and no enabled plugin declaring accounts.provider is installed",
                        );
                    }
                },
            };
            let operator_pub = match load_pinned_operator_public_key_in_dir(
                &operator_public_key_dir(nexus_home),
            ) {
                Ok(pk) => pk,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let (bindings, canonical_agent_id, changed_harnesses) =
                match AccountBindings::new(&state.store)
                    .sync_returning_changes(
                        &req.agent_id,
                        &provider_id,
                        &req.signed_attachments,
                        &req.resolved_by_harness,
                        &operator_pub,
                        nexus_home,
                        now(),
                    )
                    .await
                {
                    Ok(out) => out,
                    Err(error) => return store_failure(request_id, error.to_contract_error()),
                };
            for harness in changed_harnesses {
                crate::daemon::quota_exhausted::clear_for_agent_harness(
                    state,
                    &canonical_agent_id,
                    &harness,
                    "account_binding_changed",
                )
                .await;
            }
            DaemonIpcResponse::success(request_id, json!({ "bindings": bindings }))
        }
        "account_binding.set_account_status" | "local.accountBinding.setAccountStatus" => {
            if !provider_update && !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: SetAccountStatusRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let bindings = match AccountBindings::new(&state.store)
                .set_account_status(
                    &req.account_id,
                    req.status,
                    req.expected_handle,
                    req.env_overrides,
                    req.env_unset,
                    Path::new(state.nexus_home()),
                    now(),
                )
                .await
            {
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "updatedCount": bindings.len(),
                    "bindings": bindings,
                }),
            )
        }
        "account_binding.set_account_proxy" | "local.accountBinding.setAccountProxy" => {
            if !provider_update && !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: SetAccountProxyRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let bindings = match AccountBindings::new(&state.store)
                .set_account_proxy(&req.account_id, req.proxy_url.as_deref(), now())
                .await
            {
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "updatedCount": bindings.len(),
                    "bindings": bindings,
                }),
            )
        }
        "agent_proxy.get" | "local.agentProxy.get" => {
            let allowed = caller.as_ref().is_some_and(|c| {
                c.agent_id.is_none()
                    && c.kind != nexus_contracts::Kind::Agent
                    && (is_strict_local_operator(Some(c))
                        || is_local_operator_or_gateway_service(c)
                        || (c.kind == nexus_contracts::Kind::Human
                            && c.locality == Locality::Local
                            && c.device_authority.is_none()))
            });
            if !allowed {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires human local operator or gateway authority"),
                );
            }
            let req: GetAgentProxyRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let proxy_url = match AccountBindings::new(&state.store)
                .get_agent_proxy_override(&req.agent_id)
                .await
            {
                Ok(p) => p,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "agentId": req.agent_id,
                    "proxyUrl": proxy_url,
                }),
            )
        }
        "agent_proxy.set" | "local.agentProxy.set" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: SetAgentProxyRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let proxy_url = match AccountBindings::new(&state.store)
                .set_agent_proxy_override(&req.agent_id, req.proxy_url.as_deref(), now())
                .await
            {
                Ok(p) => p,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "agentId": req.agent_id,
                    "proxyUrl": proxy_url,
                }),
            )
        }
        "account_binding.set_provider_status" | "local.accountBinding.setProviderStatus" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: SetProviderStatusRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let updated = match AccountBindings::new(&state.store)
                .set_provider_status(&req.provider_id, req.status, now())
                .await
            {
                Ok(n) => n,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(request_id, json!({ "updatedCount": updated }))
        }
        "account_binding.clear_provider" | "local.accountBinding.clearProvider" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: ClearProviderRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let (cleared, affected) = match AccountBindings::new(&state.store)
                .clear_provider_returning_affected(&req.provider_id)
                .await
            {
                Ok(out) => out,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            for (agent_id, harness) in affected {
                crate::daemon::quota_exhausted::clear_for_agent_harness(
                    state,
                    &agent_id,
                    &harness,
                    "account_binding_cleared",
                )
                .await;
            }
            DaemonIpcResponse::success(request_id, json!({ "clearedCount": cleared }))
        }
        "account_binding.get" | "local.accountBinding.get" => {
            let is_accounts_plugin = caller.as_ref().is_some_and(|c| {
                c.kind == Kind::System && c.tier == Tier::System
                    && c.access.as_deref() == Some("system:plugin:accounts")
            }) || plugin_control::authenticated_plugin_has_capability(
                state,
                &params,
                caller.as_ref(),
                ACCOUNTS_PROVIDER_CAPABILITY,
            );
            if !is_strict_local_operator(caller.as_ref()) && !is_accounts_plugin {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let mut clean_params = params;
            if is_accounts_plugin {
                if let Some(obj) = clean_params.as_object_mut() {
                    obj.remove("pluginToken");
                }
            }
            let req: GetAccountBindingsRequest = match serde_json::from_value(clean_params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let bindings = match AccountBindings::new(&state.store)
                .get(&req.agent_id, req.harness.as_deref())
                .await
            {
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(request_id, json!({ "bindings": bindings }))
        }
        "account_binding.list" | "local.accountBinding.list" => {
            let is_accounts_plugin = caller.as_ref().is_some_and(|c| {
                c.kind == Kind::System && c.tier == Tier::System
                    && c.access.as_deref() == Some("system:plugin:accounts")
            }) || plugin_control::authenticated_plugin_has_capability(
                state,
                &params,
                caller.as_ref(),
                ACCOUNTS_PROVIDER_CAPABILITY,
            );
            if !is_strict_local_operator(caller.as_ref()) && !is_accounts_plugin {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let mut clean_params = params;
            if is_accounts_plugin {
                if let Some(obj) = clean_params.as_object_mut() {
                    obj.remove("pluginToken");
                }
            }
            let req: ListAccountBindingsRequest = if clean_params.is_null() {
                ListAccountBindingsRequest::default()
            } else {
                match serde_json::from_value(clean_params) {
                    Ok(req) => req,
                    Err(error) => {
                        return failure(
                            request_id,
                            codes::INVALID_PARAMS,
                            format!("invalid {method} params: {error}"),
                        );
                    }
                }
            };
            let bindings = match list_enriched_account_bindings(
                &state.store,
                req.account_id.as_deref(),
            )
            .await
            {
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            let active_runtimes = match list_active_runtimes(&state.store).await {
                Ok(runtimes) => runtimes,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(
                request_id,
                json!({
                    "bindings": bindings,
                    "activeRuntimes": active_runtimes,
                }),
            )
        }
        "account_binding.report_auth_probe" | "local.accountBinding.reportAuthProbe" => {
            if !provider_update && !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: ReportAuthProbeRequest = match serde_json::from_value(params) {
                Ok(req) => req,
                Err(error) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid {method} params: {error}"),
                    );
                }
            };
            let account_id = req.account_id.trim();
            if account_id.is_empty() || req.harness.trim().is_empty() {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "harness and accountId are required",
                );
            }
            if req.signed_in {
                let resolution = req
                    .reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Account verified signed in");
                let resumed = crate::daemon::auth_sign_in::clear_sign_in_for_account(
                    state,
                    &req.harness,
                    account_id,
                    resolution,
                )
                .await;
                DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "ok": true,
                        "signedIn": true,
                        "resumedSessions": resumed,
                    }),
                )
            } else {
                let affected = crate::daemon::auth_sign_in::report_sign_in_for_account(
                    state,
                    &req.harness,
                    account_id,
                    req.account_label.as_deref(),
                    req.reason.as_deref(),
                    req.sign_in_url,
                    req.device_code,
                )
                .await;
                DaemonIpcResponse::success(
                    request_id,
                    json!({
                        "ok": true,
                        "signedIn": false,
                        "affectedSessions": affected,
                    }),
                )
            }
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown account binding method '{method}'"),
        ),
    }
}

async fn list_enriched_account_bindings(
    store: &nexus_store::Store,
    account_id: Option<&str>,
) -> Result<Vec<Value>, nexus_common::NexusError> {
    let bindings = AccountBindings::new(store).list(account_id).await?;
    let agents_repo = Agents::new(store);
    let runtimes_repo = AgentRuntimes::new(store);
    let mut enriched = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let mut obj = match serde_json::to_value(&binding) {
            Ok(Value::Object(map)) => map,
            Ok(_) => {
                return Err(nexus_common::NexusError::Store(
                    "expected serialized account binding object".into(),
                ));
            }
            Err(error) => {
                return Err(nexus_common::NexusError::Store(format!(
                    "serialize account binding: {error}"
                )));
            }
        };
        let name = agents_repo
            .find_by_id(&binding.agent_id)
            .await?
            .and_then(|agent| agent.name)
            .filter(|name| !name.trim().is_empty());
        let running = !runtimes_repo
            .list_for_agent(&binding.agent_id, false)
            .await?
            .is_empty();
        if let Some(name) = name {
            obj.insert("name".to_string(), Value::String(name));
        }
        obj.insert("running".to_string(), Value::Bool(running));
        enriched.push(Value::Object(obj));
    }
    Ok(enriched)
}

async fn list_active_runtimes(
    store: &nexus_store::Store,
) -> Result<Vec<Value>, nexus_common::NexusError> {
    let mut rows = store
        .identity_conn()
        .query(
            "SELECT runtime_id, agent_id, harness, os_pid \
             FROM agent_runtimes \
             WHERE active = 1 AND stopped_at IS NULL \
             ORDER BY runtime_id ASC",
            (),
        )
        .await
        .map_err(|error| nexus_common::NexusError::Store(format!("list active runtimes: {error}")))?;
    let agents_repo = Agents::new(store);
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|error| nexus_common::NexusError::Store(format!("read active runtime: {error}")))?
    {
        let runtime_id: String = row
            .get(0)
            .map_err(|error| nexus_common::NexusError::Store(format!("runtime_id: {error}")))?;
        let agent_id: String = row
            .get(1)
            .map_err(|error| nexus_common::NexusError::Store(format!("agent_id: {error}")))?;
        let harness: Option<String> = row.get(2).ok();
        let os_pid: Option<i64> = row.get(3).ok();
        let name = agents_repo
            .find_by_id(&agent_id)
            .await?
            .and_then(|agent| agent.name)
            .filter(|name| !name.trim().is_empty());
        let mut obj = serde_json::Map::new();
        obj.insert("runtimeId".to_string(), Value::String(runtime_id));
        obj.insert("agentId".to_string(), Value::String(agent_id));
        if let Some(name) = name {
            obj.insert("name".to_string(), Value::String(name));
        }
        if let Some(harness) = harness.filter(|h| !h.trim().is_empty()) {
            obj.insert("harness".to_string(), Value::String(harness));
        }
        if let Some(pid) = os_pid.filter(|pid| *pid > 0) {
            obj.insert("osPid".to_string(), json!(pid));
        }
        out.push(Value::Object(obj));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use libsql::params;
    use nexus_store::Store;

    async fn insert_binding(store: &Store, agent_id: &str, harness: &str, account_id: &str) {
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings \
                 (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json, \
                  env_unset_json, expected_handle, proxy_url, status, attachments_version, \
                  updated_at_iso, signed_by, signature, updated_at) \
                 VALUES (?1, ?2, ?3, 'accounts', 'isolated', '{}', '[]', NULL, NULL, 'active', \
                         1, '2026-01-01T00:00:00Z', 'fp', 'sig', 100)",
                params![agent_id, harness, account_id],
            )
            .await
            .unwrap();
    }

    async fn insert_agent(store: &Store, agent_id: &str, name: &str) {
        store
            .identity_conn()
            .execute(
                "INSERT INTO agents (agent_id, project, name, default_harness, role, tier, \
                 disabled_at, created_at) VALUES (?1, 'default', ?2, 'claude', NULL, 'agent', NULL, 100)",
                params![agent_id, name],
            )
            .await
            .unwrap();
    }

    async fn insert_runtime(
        store: &Store,
        runtime_id: &str,
        agent_id: &str,
        active: i64,
        stopped_at: Option<i64>,
    ) {
        store
            .identity_conn()
            .execute(
                "INSERT INTO agent_runtimes (runtime_id, agent_id, harness, cwd, transport, \
                 presence, active, started_at, stopped_at, last_heartbeat) \
                 VALUES (?1, ?2, 'claude', NULL, 'pty', 'online', ?3, 100, ?4, NULL)",
                params![runtime_id, agent_id, active, stopped_at],
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn list_enriched_account_bindings_adds_name_and_running_state() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();

        insert_agent(&store, "a_live", "alpha").await;
        insert_runtime(&store, "rt_live", "a_live", 1, None).await;
        insert_binding(&store, "a_live", "claude", "acc_one").await;

        insert_agent(&store, "a_stopped", "beta").await;
        insert_runtime(&store, "rt_stopped", "a_stopped", 0, Some(200)).await;
        insert_binding(&store, "a_stopped", "claude", "acc_one").await;

        insert_binding(&store, "a_unknown", "codex", "acc_one").await;
        insert_binding(&store, "a_other", "claude", "acc_two").await;

        let rows = list_enriched_account_bindings(&store, Some("acc_one"))
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);

        let by_id: std::collections::BTreeMap<String, &Value> = rows
            .iter()
            .map(|row| (row["agentId"].as_str().unwrap().to_string(), row))
            .collect();

        let live = by_id["a_live"];
        assert_eq!(live["accountId"], "acc_one");
        assert_eq!(live["harness"], "claude");
        assert_eq!(live["name"], "alpha");
        assert_eq!(live["running"], true);

        let stopped = by_id["a_stopped"];
        assert_eq!(stopped["name"], "beta");
        assert_eq!(stopped["running"], false);

        let unknown = by_id["a_unknown"];
        assert!(unknown.get("name").is_none());
        assert_eq!(unknown["running"], false);

        let active_runtimes = list_active_runtimes(&store).await.unwrap();
        assert_eq!(active_runtimes.len(), 1);
        assert_eq!(active_runtimes[0]["runtimeId"], "rt_live");
        assert_eq!(active_runtimes[0]["agentId"], "a_live");
        assert_eq!(active_runtimes[0]["name"], "alpha");
        assert_eq!(active_runtimes[0]["harness"], "claude");
    }
}
