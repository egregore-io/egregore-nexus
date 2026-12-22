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
            let bindings = match AccountBindings::new(&state.store)
                .sync(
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
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(request_id, json!({ "bindings": bindings }))
        }
        "account_binding.set_account_status" | "local.accountBinding.setAccountStatus" => {
            if !is_strict_local_operator(caller.as_ref()) {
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
            if !is_strict_local_operator(caller.as_ref()) {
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
            let cleared = match AccountBindings::new(&state.store)
                .clear_provider(&req.provider_id)
                .await
            {
                Ok(n) => n,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(request_id, json!({ "clearedCount": cleared }))
        }
        "account_binding.get" | "local.accountBinding.get" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: GetAccountBindingsRequest = match serde_json::from_value(params) {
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
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    format!("{method} requires strict human local operator authority"),
                );
            }
            let req: ListAccountBindingsRequest = if params.is_null() {
                ListAccountBindingsRequest::default()
            } else {
                match serde_json::from_value(params) {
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
            let bindings = match AccountBindings::new(&state.store)
                .list(req.account_id.as_deref())
                .await
            {
                Ok(bindings) => bindings,
                Err(error) => return store_failure(request_id, error.to_contract_error()),
            };
            DaemonIpcResponse::success(request_id, json!({ "bindings": bindings }))
        }
        "account_binding.report_auth_probe" | "local.accountBinding.reportAuthProbe" => {
            if !is_strict_local_operator(caller.as_ref()) {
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
