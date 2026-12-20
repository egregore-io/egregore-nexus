//! T-1866 Slice 4 daemon IPC handlers for core's `mcp.tools` extension point and grant decision:
//! - `plugin.mcp.list_tools`
//! - `plugin.mcp.call_tool`
//! - `plugin.mcp.grant`
//! - `plugin.mcp.revoke`
//! - `plugin.mcp.grants`
//!
//! Architecture boundary (per Owner's T-1866 spec):
//! Core owns ONLY the `mcp.tools` extension point dispatch and the Nexus grant decision; the
//! first-party MCP Hub plugin hosts the single MCP server per Nexus-owned process and calls these
//! core IPC methods to list and execute granted plugin tools.

use serde::Deserialize;
use serde_json::{json, Value};

use crate::daemon::plugin_runtime::{McpGrantEffect, McpToolGrantRule};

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
    /// Optional agent id when a trusted Hub/operator queries on behalf of a specific agent.
    #[serde(default)]
    for_agent_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CallToolRequest {
    tool: String,
    #[serde(default)]
    arguments: Value,
    /// Optional agent id when a trusted Hub/operator calls on behalf of a specific agent.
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

/// Resolve effective `(agent_id, is_operator)` for MCP tool listing/calling:
/// - A strict local operator (or trusted Hub acting under operator authority) may pass
///   `forAgentId` to evaluate grants on behalf of that specific agent (acting as non-operator for
///   that agent); without `forAgentId`, it acts as operator.
/// - Any agent caller ALWAYS evaluates strictly under its own `caller.agent_id` (cannot spoof
///   `forAgentId` to escalate to another agent or operator!).
fn resolve_mcp_subject(
    caller: Option<&DaemonIpcCaller>,
    for_agent_id: Option<&str>,
) -> Result<(Option<String>, bool), &'static str> {
    let Some(c) = caller else {
        return Err("missing caller identity for plugin.mcp call");
    };
    if is_strict_local_operator(Some(c)) && c.agent_id.is_none() {
        if let Some(target_agent) = for_agent_id.filter(|s| !s.is_empty()) {
            return Ok((Some(target_agent.to_string()), false));
        }
        return Ok((None, true));
    }
    if let Some(ref aid) = c.agent_id {
        if let Some(req_agent) = for_agent_id.filter(|s| !s.is_empty()) {
            if req_agent != aid {
                return Err("agent callers cannot query or invoke MCP tools for another agent");
            }
        }
        return Ok((Some(aid.clone()), false));
    }
    if let Some(ref sid) = c.session_id {
        if let Some(req_agent) = for_agent_id.filter(|s| !s.is_empty()) {
            if req_agent != sid {
                return Err("session callers cannot query or invoke MCP tools for another agent");
            }
        }
        return Ok((Some(sid.clone()), false));
    }
    Err("caller has neither operator authority nor an agent/session identity")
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
            let (agent_id, is_op) =
                match resolve_mcp_subject(caller.as_ref(), req.for_agent_id.as_deref()) {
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
            let (agent_id, is_op) =
                match resolve_mcp_subject(caller.as_ref(), req.for_agent_id.as_deref()) {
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
            let rule = McpToolGrantRule {
                principal: req.principal,
                tool_pattern: req.tool_pattern,
                effect: req.effect,
            };
            state.plugin_runtime.mcp_grants().set_rule(rule.clone());
            DaemonIpcResponse::success(request_id, json!({ "rule": rule }))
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
            let removed = state
                .plugin_runtime
                .mcp_grants()
                .remove_rule(&req.principal, &req.tool_pattern);
            DaemonIpcResponse::success(request_id, json!({ "removed": removed }))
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
            let rules = state.plugin_runtime.mcp_grants().list_rules();
            DaemonIpcResponse::success(request_id, json!({ "rules": rules }))
        }
        _ => failure(
            request_id,
            codes::METHOD_NOT_FOUND,
            format!("unknown plugin.mcp method: {method}"),
        ),
    }
}
