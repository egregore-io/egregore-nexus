//! T-1866 Slice 4 / T-1923 Slice 3 daemon IPC handlers for core's `mcp.tools` extension point:
//! - `plugin.mcp.list_tools` (Hub / strict local operator only)
//! - `plugin.mcp.call_tool` (Hub / strict local operator only)
//! - `plugin.mcp.grant` / `plugin.mcp.revoke` / `plugin.mcp.grants` (forwarded to the single MCP
//!   Hub grant store; zero separate core grant table)
//!
//! Architecture boundary (per the T-1923 rule: "one MCP server (the hub), grants only from it"):
//! - Direct agent callers on `daemon-ipc.sock` are REFUSED on `plugin.mcp.*` so no agent can
//!   bypass MCP Hub grants by calling core directly.
//! - The single MCP Hub plugin enforces all grants in `grants.json` and then calls
//!   `plugin.mcp.list_tools` / `plugin.mcp.call_tool` under strict local operator authority with
//!   the Hub-attested `forAgentId`.

use std::path::Path;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::daemon::mcp_hub_client;
use nexus_contracts::McpGrantEffect;

use super::*;

pub(super) fn is_plugin_mcp_method(method: &str) -> bool {
    matches!(
        method,
        "plugin.mcp.list_tools"
            | "plugin.mcp.call_tool"
            | "plugin.mcp.grant"
            | "plugin.mcp.revoke"
            | "plugin.mcp.grants"
    )
}

fn is_strict_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c) && c.locality == Locality::Local && c.agent_id.is_none()
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListToolsRequest {
    /// Attested agent id passed by the MCP Hub / operator when listing tools for a specific agent.
    #[serde(default)]
    for_agent_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CallToolRequest {
    tool: String,
    #[serde(default)]
    arguments: Value,
    /// Attested agent id passed by the MCP Hub / operator when invoking a tool for a specific agent.
    #[serde(default)]
    for_agent_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GrantToolRequest {
    principal: String,
    tool_pattern: String,
    #[serde(default = "default_allow")]
    effect: McpGrantEffect,
}

fn default_allow() -> McpGrantEffect {
    McpGrantEffect::Allow
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RevokeToolRequest {
    principal: String,
    tool_pattern: String,
}

/// Convert legacy `plugin.mcp.grant` `toolPattern` (`*`, `provider__*`, `provider__tool`) into a
/// canonical MCP Hub grant target (`*`, `provider`, `provider/tool`).
fn pattern_to_hub_target(pattern: &str) -> String {
    let trimmed = pattern.trim();
    if trimmed == "*" {
        return "*".to_string();
    }
    if let Some(prefix) = trimmed.strip_suffix("__*") {
        return prefix.to_string();
    }
    if let Some((provider, tool)) = trimmed.split_once("__") {
        return format!("{provider}/{tool}");
    }
    trimmed.to_string()
}

/// Resolve effective `(agent_id, is_operator)` for `plugin.mcp.list_tools` / `call_tool`.
///
/// T-1923 Slice 3: strictly restricted to local operator / MCP Hub authority so no agent can
/// bypass Hub grant enforcement over `daemon-ipc.sock`.
fn resolve_hub_or_operator_subject(
    caller: Option<&DaemonIpcCaller>,
    for_agent_id: Option<&str>,
) -> Result<(Option<String>, bool), &'static str> {
    if !is_strict_local_operator(caller) {
        return Err(
            "plugin.mcp.* requires MCP Hub or local operator authority; agents must call tools through the MCP Hub",
        );
    }
    if let Some(target_agent) = for_agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok((Some(target_agent.to_string()), false));
    }
    Ok((None, true))
}

pub(super) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    match method {
        "plugin.mcp.list_tools" => {
            let req = match serde_json::from_value::<ListToolsRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.mcp.list_tools params: {err}"),
                    );
                }
            };
            let (agent_id, is_op) = match resolve_hub_or_operator_subject(
                caller.as_ref(),
                req.for_agent_id.as_deref(),
            ) {
                Ok(s) => s,
                Err(msg) => return failure(request_id, codes::FORBIDDEN, msg),
            };
            match state
                .plugin_runtime
                .list_granted_mcp_tools(agent_id.as_deref(), is_op)
                .await
            {
                Ok(tools) => DaemonIpcResponse::success(request_id, json!({ "tools": tools })),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.mcp.call_tool" => {
            let req = match serde_json::from_value::<CallToolRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.mcp.call_tool params: {err}"),
                    );
                }
            };
            let (agent_id, is_op) = match resolve_hub_or_operator_subject(
                caller.as_ref(),
                req.for_agent_id.as_deref(),
            ) {
                Ok(s) => s,
                Err(msg) => return failure(request_id, codes::FORBIDDEN, msg),
            };
            match state
                .plugin_runtime
                .call_granted_mcp_tool(&req.tool, req.arguments, agent_id.as_deref(), is_op)
                .await
            {
                Ok(result) => DaemonIpcResponse::success(request_id, json!({ "result": result })),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.mcp.grant" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.mcp.grant requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<GrantToolRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.mcp.grant params: {err}"),
                    );
                }
            };
            if req.principal.trim().is_empty() || req.tool_pattern.trim().is_empty() {
                return failure(
                    request_id,
                    codes::INVALID_PARAMS,
                    "principal and toolPattern must be non-empty",
                );
            }
            let target = pattern_to_hub_target(&req.tool_pattern);
            let effect = match req.effect {
                McpGrantEffect::Allow => "allow",
                McpGrantEffect::Deny => "deny",
            };
            let payload = json!({
                "agentId": req.principal.trim(),
                "target": target,
                "effect": effect,
                "actor": "operator:plugin.mcp.grant",
            });
            match mcp_hub_client::call_hub_control(
                Path::new(state.nexus_home()),
                "grants.set",
                payload,
            )
            .await
            {
                Ok(val) => {
                    if val.get("changed").and_then(Value::as_bool) == Some(true) {
                        state.publish_mcp_hub_changed(
                            "grants",
                            val.get("revision").and_then(Value::as_u64),
                            Some(req.principal.trim()),
                            "plugin.mcp.grant",
                        );
                    }
                    DaemonIpcResponse::success(request_id, val)
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.mcp.revoke" => {
            if !is_strict_local_operator(caller.as_ref()) {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.mcp.revoke requires strict local operator authority",
                );
            }
            let req = match serde_json::from_value::<RevokeToolRequest>(params) {
                Ok(r) => r,
                Err(err) => {
                    return failure(
                        request_id,
                        codes::INVALID_PARAMS,
                        format!("invalid plugin.mcp.revoke params: {err}"),
                    );
                }
            };
            let target = pattern_to_hub_target(&req.tool_pattern);
            let payload = json!({
                "agentId": req.principal.trim(),
                "target": target,
                "actor": "operator:plugin.mcp.revoke",
            });
            match mcp_hub_client::call_hub_control(
                Path::new(state.nexus_home()),
                "grants.reset",
                payload,
            )
            .await
            {
                Ok(val) => {
                    if val
                        .get("removedCount")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                        > 0
                    {
                        state.publish_mcp_hub_changed(
                            "grants",
                            val.get("revision").and_then(Value::as_u64),
                            Some(req.principal.trim()),
                            "plugin.mcp.revoke",
                        );
                    }
                    DaemonIpcResponse::success(request_id, val)
                }
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        "plugin.mcp.grants" => {
            let authorized =
                has_ipc_operator_authority(state, caller.as_ref(), is_local_operator).await;
            if !authorized {
                return failure(
                    request_id,
                    codes::FORBIDDEN,
                    "plugin.mcp.grants requires operator authority",
                );
            }
            match mcp_hub_client::call_hub_control(
                Path::new(state.nexus_home()),
                "grants.list",
                json!({}),
            )
            .await
            {
                Ok(val) => DaemonIpcResponse::success(request_id, val),
                Err(err) => failure(request_id, err.code, err.message),
            }
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown plugin.mcp method: {method}"),
        ),
    }
}
