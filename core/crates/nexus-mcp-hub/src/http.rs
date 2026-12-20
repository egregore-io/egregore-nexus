//! Streamable HTTP MCP transport (`/mcp`) and authenticated local control API.
//!
//! Endpoints:
//! - `POST /mcp`   — JSON-RPC 2.0 (`initialize`, `notifications/initialized`, `ping`, `tools/list`,
//!   `tools/call`). Enforces MCP 2025-03-26 `Origin` validation, bearer auth, and caller-bound
//!   `Mcp-Session-Id` ownership (`404` on unknown/expired session to trigger client re-initialize;
//!   `403` on cross-agent active-session hijack per CVE-2026-79537).
//! - `GET /mcp`    — Authenticated SSE notification stream (`notifications/tools/list_changed`).
//! - `DELETE /mcp` — Caller-verified session teardown (notifies providers via `close_caller_session`).
//! - `GET /health` — Admin-authenticated hub status summary (includes `brokerMode` & `vaultReady`).
//! - `GET /providers` — Admin-authenticated provider summary list.
//! - `POST /providers/register` — Admin-authenticated generic dynamic provider registration.
//! - `PUT /providers/:provider_id/catalog` — Scoped provider-token/admin atomic catalog swap.
//! - `POST /providers/:provider_id/heartbeat` — Scoped provider-token/admin lease renewal.
//! - `DELETE /providers/:provider_id` — Scoped provider-token/admin clean deregistration.
//! - `POST /providers/:provider_id/invocations/poll` & `.../:request_id/result` — Portless pull
//!   invocation queue for dynamic providers.
//!
//! Dynamic provider control-plane error bodies are `{"error": "<human text>", "code": "<code>"}`.
//! `code` is stable and machine-readable; the lifecycle codes a publisher acts on are
//! `lease_expired` (410: lease lapsed, register again), `registration_replaced` (409 for a
//! superseded `registrationId`, 410 for a held poll/heartbeat on the replaced registration, 403
//! for a replaced registration's token: a newer registration owns the id, do not take it back),
//! and `provider_offline` (410: unregistered or Hub shutdown). A registration sent with
//! `"ifVacant": true` is admitted only when no live registration owns the id, else refused
//! atomically with 409 `provider_owned`. See `HubError::code`.
//! - `POST /tokens/issue` / `POST /tokens/revoke` — Persistent agent-bound token lifecycle.
//! - `GET /focus/:agent_key` / `PUT /focus/:agent_key` — Per-agent soft focus toggle (+ SSE notify).

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use futures::stream;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::broadcast::error::RecvError;
use uuid::Uuid;

use crate::dynamic::{
    DynamicProvider, HeartbeatRequest, PollInvocationRequest, RegisterDynamicProviderRequest,
    SubmitInvocationResultRequest, UpdateCatalogRequest, MAX_DYNAMIC_BODY_BYTES,
};
use crate::focus::AgentFocusOverride;
use crate::grants::{ResetGrantsRequest, SetGrantRequest, MAX_GRANT_AUDIT_ENTRIES};
use crate::tokens::{constant_time_secret_eq, IssueTokenRequest, RevokeTokenRequest};
use crate::types::{
    canonical_arguments_digest, parse_wire_tool_name, CallerOrigin, HubError, McpProvider,
    RoutedTool, ToolAdmissionDecision, ToolAdmissionRequest, ToolCallRequest, VerifiedCaller,
};
use crate::McpHub;

pub const MCP_SESSION_HEADER: &str = "mcp-session-id";
pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

/// Build the combined Axum router for the MCP data plane (`/mcp`) and admin/provider control plane,
/// wrapped with an explicit 2 MiB body limit and MCP 2025-03-26 `Origin` validation middleware
/// running before routing/auth.
pub fn build_router(hub: Arc<McpHub>) -> Router {
    Router::new()
        .route(
            "/mcp",
            post(handle_mcp_post)
                .get(handle_mcp_sse)
                .delete(handle_mcp_delete),
        )
        .route("/health", get(handle_health))
        .route("/providers", get(handle_list_providers))
        .route("/providers/register", post(handle_register_dynamic_provider))
        .route(
            "/providers/:provider_id",
            delete(handle_unregister_dynamic_provider),
        )
        .route(
            "/providers/:provider_id/catalog",
            put(handle_update_dynamic_catalog),
        )
        .route(
            "/providers/:provider_id/heartbeat",
            post(handle_heartbeat_dynamic_provider),
        )
        .route(
            "/providers/:provider_id/invocations/poll",
            post(handle_poll_dynamic_invocation),
        )
        .route(
            "/providers/:provider_id/invocations/:request_id/result",
            post(handle_submit_dynamic_result),
        )
        .route("/tokens/issue", post(handle_issue_token))
        .route("/tokens/revoke", post(handle_revoke_token))
        .route("/tokens/update-tier", post(handle_update_token_tier))
        .route(
            "/focus/:agent_key",
            get(handle_get_focus).put(handle_put_focus),
        )
        .route("/grants", get(handle_list_grants))
        .route("/grants/set", post(handle_set_grant))
        .route("/grants/reset", post(handle_reset_grants))
        .route("/grants/effective", get(handle_effective_grants))
        .route("/grants/audit", get(handle_grants_audit))
        .with_state(hub)
        .layer(DefaultBodyLimit::max(MAX_DYNAMIC_BODY_BYTES))
        .layer(middleware::from_fn(validate_origin_middleware))
}

/// Validate an HTTP `Origin` header value against the strict local loopback policy required by
/// MCP Streamable HTTP 2025-03-26.
///
/// Only exact `http://` or `https://` loopback origins (`localhost`, `127.0.0.1`, `[::1]`) with
/// an optional valid numeric port (`1..=65535`) and no path/userinfo/subdomain are allowed.
pub fn is_allowed_origin(origin: &str) -> bool {
    let authority = match origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
    {
        Some(rest) if !rest.is_empty() => rest,
        _ => return false,
    };
    if authority
        .bytes()
        .any(|b| matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\') || b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return false;
    }
    if matches!(authority, "localhost" | "127.0.0.1" | "[::1]") {
        return true;
    }
    let port_str = authority
        .strip_prefix("localhost:")
        .or_else(|| authority.strip_prefix("127.0.0.1:"))
        .or_else(|| authority.strip_prefix("[::1]:"));
    match port_str {
        Some(p) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => {
            matches!(p.parse::<u16>(), Ok(port) if port >= 1)
        }
        _ => false,
    }
}

async fn validate_origin_middleware(req: Request, next: Next) -> Response {
    if let Some(raw_origin) = req.headers().get(axum::http::header::ORIGIN) {
        let allowed = raw_origin
            .to_str()
            .ok()
            .is_some_and(is_allowed_origin);
        if !allowed {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "disallowed Origin header" })),
            )
                .into_response();
        }
    }
    next.run(req).await
}

fn session_err_status(err: &HubError) -> StatusCode {
    match err {
        HubError::SessionNotFound(_) => StatusCode::NOT_FOUND,
        _ => StatusCode::FORBIDDEN,
    }
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let trimmed = raw.trim();
    trimmed
        .strip_prefix("Bearer ")
        .or_else(|| trimmed.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

fn extract_session_id(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn auth_agent(hub: &McpHub, headers: &HeaderMap) -> Result<VerifiedCaller, Response> {
    let Some(token) = extract_bearer(headers) else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing Authorization bearer token" })),
        )
            .into_response());
    };
    hub.tokens().verify(token).ok_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid or revoked hub bearer token" })),
        )
            .into_response()
    })
}

fn auth_admin(hub: &McpHub, headers: &HeaderMap) -> Result<(), Response> {
    let Some(token) = extract_bearer(headers) else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "missing admin Authorization bearer token" })),
        )
            .into_response());
    };
    if !constant_time_secret_eq(token, hub.admin_token()) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "invalid admin bearer token" })),
        )
            .into_response());
    }
    Ok(())
}

fn build_initialize_instructions(caller: &VerifiedCaller) -> String {
    let mut parts = vec![format!("agent={}", caller.name)];
    if !caller.role.trim().is_empty() {
        parts.push(format!("role={}", caller.role.trim()));
    }
    if !caller.project.trim().is_empty() {
        parts.push(format!("project={}", caller.project.trim()));
    }
    format!(
        "Nexus MCP Hub ({}). Follow your boot-loaded standing instructions and use nexus-bus tools for bus messaging.",
        parts.join(", ")
    )
}

fn json_rpc_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn json_rpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        }
    })
}

async fn handle_mcp_post(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let caller = match auth_agent(&hub, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };

    let req: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json_rpc_error(
                    Value::Null,
                    -32700,
                    format!("invalid JSON: {err}"),
                )),
            )
                .into_response();
        }
    };

    let is_notification = req.get("id").is_none();
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json_rpc_error(id, -32600, "missing JSON-RPC method")),
        )
            .into_response();
    };
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    if method == "initialize" {
        let session_id = hub.sessions().create(&caller);
        let instructions_pointer = build_initialize_instructions(&caller);
        let payload = json_rpc_result(
            id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": { "listChanged": true }
                },
                "serverInfo": {
                    "name": "nexus-mcp-hub",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "instructions": instructions_pointer,
            }),
        );
        let mut resp = (StatusCode::OK, Json(payload)).into_response();
        if let Ok(hv) = HeaderValue::from_str(&session_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static(MCP_SESSION_HEADER), hv);
        }
        return resp;
    }

    // For all non-initialize calls, if Mcp-Session-Id is supplied it MUST exist (404 otherwise so
    // MCP 2025-03-26 clients reinitialize) AND belong to `caller` (403 on cross-agent hijack).
    let session_header = extract_session_id(&headers).map(str::to_string);
    if let Some(ref sid) = session_header {
        if let Err(err) = hub.sessions().verify_owner(sid, &caller) {
            return (
                session_err_status(&err),
                Json(json_rpc_error(id, err.json_rpc_code(), err.to_string())),
            )
                .into_response();
        }
    }

    // Per JSON-RPC 2.0 §4.1 and MCP 2025-03-26 Streamable HTTP, client notifications (messages
    // without an `"id"` field, e.g. `notifications/initialized`, `notifications/roots/list_changed`,
    // `notifications/cancelled`) must receive `202 Accepted` with an empty body — never a
    // JSON-RPC error object with `"id": null` (which aborts strict clients like `agy 1.5.26`).
    if is_notification {
        return StatusCode::ACCEPTED.into_response();
    }

    match method {
        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
        "ping" => (StatusCode::OK, Json(json_rpc_result(id, json!({})))).into_response(),
        "tools/list" => {
            let tools = hub.list_tools_for_caller(&caller).await;
            let wire_tools: Vec<Value> = tools.iter().map(|t| t.to_mcp_wire()).collect();
            (
                StatusCode::OK,
                Json(json_rpc_result(id, json!({ "tools": wire_tools }))),
            )
                .into_response()
        }
        "tools/call" => {
            let Some(wire_name) = params.get("name").and_then(Value::as_str) else {
                return (
                    StatusCode::OK,
                    Json(json_rpc_error(id, -32602, "tools/call requires 'name'")),
                )
                    .into_response();
            };
            let trace_id = headers
                .get("x-nexus-trace-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("tr_{}", &Uuid::new_v4().simple().to_string()[..18]));
            let started = std::time::Instant::now();
            let arguments = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let idempotency_key = params
                .get("_meta")
                .and_then(|m| m.get("idempotencyKey"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| {
                    if !id.is_null() {
                        Some(format!(
                            "mcp:{}:{}:{}",
                            caller.session_id,
                            session_header.as_deref().unwrap_or("stateless"),
                            id
                        ))
                    } else {
                        None
                    }
                });

            match dispatch_tool_call(
                &hub,
                &caller,
                wire_name,
                arguments,
                session_header,
                idempotency_key,
            )
            .await
            {
                Ok(outcome) => {
                    let duration_ms = started.elapsed().as_millis() as u64;
                    tracing::info!(
                        target: "nexus::mcp_hub",
                        component = "mcp-hub",
                        event = "mcp_hub.tool.call",
                        outcome = if outcome.is_error { "fail" } else { "ok" },
                        trace_id = %trace_id,
                        agent = %caller.name,
                        session_id = %caller.session_id,
                        tool = wire_name,
                        duration_ms,
                        is_error = outcome.is_error,
                        "MCP Hub tool call completed"
                    );
                    (
                        StatusCode::OK,
                        Json(json_rpc_result(
                            id,
                            serde_json::to_value(outcome).unwrap_or(Value::Null),
                        )),
                    )
                        .into_response()
                }
                Err(err) => {
                    let duration_ms = started.elapsed().as_millis() as u64;
                    tracing::warn!(
                        target: "nexus::mcp_hub",
                        component = "mcp-hub",
                        event = "mcp_hub.tool.call",
                        outcome = "fail",
                        trace_id = %trace_id,
                        agent = %caller.name,
                        session_id = %caller.session_id,
                        tool = wire_name,
                        duration_ms,
                        error_code = err.json_rpc_code(),
                        error = %err,
                        "MCP Hub tool call failed"
                    );
                    (
                        StatusCode::OK,
                        Json(json_rpc_error(id, err.json_rpc_code(), err.to_string())),
                    )
                        .into_response()
                }
            }
        }
        other => (
            StatusCode::OK,
            Json(json_rpc_error(
                id,
                -32601,
                format!("unsupported MCP method: {other}"),
            )),
        )
            .into_response(),
    }
}

pub(crate) async fn dispatch_tool_call(
    hub: &McpHub,
    caller: &VerifiedCaller,
    wire_name: &str,
    arguments: Value,
    mcp_session_id: Option<String>,
    idempotency_key: Option<String>,
) -> Result<crate::types::ToolCallOutcome, HubError> {
    let route = parse_wire_tool_name(wire_name)?;
    match route {
        RoutedTool::Local {
            provider_id,
            tool_id,
        } => {
            // T-1866 Slice 8: tools provided by enabled Nexus plugins via `mcp.tools` (not
            // hosted as a built-in/static/dynamic Hub provider) delegate directly to Nexus Core's
            // double-gated `plugin.mcp.call_tool` IPC.
            if !hub.has_registered_provider(&provider_id) {
                if let Some(bridge) = hub.plugin_tools_bridge() {
                    return bridge
                        .call_granted_plugin_tool(caller, wire_name, arguments)
                        .await;
                }
            }
            // Authoritative Nexus-owned MCP access grant check runs BEFORE focus, provider
            // lookup, or upstream invocation (T-921).
            let grant = hub.grants().evaluate(caller, &provider_id, &tool_id);
            if !grant.allowed {
                return Err(HubError::PermissionDenied(format!(
                    "tool '{provider_id}/{tool_id}' is denied by MCP grant policy ({})",
                    grant.reason
                )));
            }
            if !grant.is_override
                && !hub
                    .focus()
                    .is_callable_locally(caller, &provider_id, &tool_id, wire_name)
            {
                return Err(HubError::PermissionDenied(format!(
                    "tool '{wire_name}' is disabled by strict focus for caller '{}'",
                    caller.name
                )));
            }

            let request_id = format!("req_{}", Uuid::new_v4().simple());
            let mut effective_provider_id = provider_id;
            let mut effective_tool_id = tool_id;
            let mut effective_arguments = arguments;
            let mut effective_wire_name = wire_name.to_string();

            // Optional neutral original-call admission seam (T-976): evaluates the original
            // call BEFORE any rewrite/reroute. Errors and `Ask` fail closed; `Reroute`
            // re-checks authoritative Hub grants and focus on the target tool.
            if let Some(hook) = hub.admission_hook() {
                let original_digest = canonical_arguments_digest(&effective_arguments);
                let admission_req = ToolAdmissionRequest {
                    schema_version: 1,
                    call_id: request_id.clone(),
                    caller: caller.redacted(),
                    provider_id: effective_provider_id.clone(),
                    tool_id: effective_tool_id.clone(),
                    wire_name: effective_wire_name.clone(),
                    original_arguments: effective_arguments.clone(),
                    original_digest,
                    mcp_session_id: mcp_session_id.clone(),
                };
                match hook.evaluate(admission_req).await {
                    Ok(ToolAdmissionDecision::Pass) => {}
                    Ok(ToolAdmissionDecision::Deny {
                        reason_code,
                        message,
                    }) => {
                        return Err(HubError::PermissionDenied(format!(
                            "tool '{effective_provider_id}/{effective_tool_id}' denied by admission hook ({reason_code}): {message}"
                        )));
                    }
                    Ok(ToolAdmissionDecision::Ask {
                        offer_id,
                        reason_code,
                    }) => {
                        return Err(HubError::PermissionDenied(format!(
                            "tool '{effective_provider_id}/{effective_tool_id}' requires operator approval ({reason_code}, offer {offer_id})"
                        )));
                    }
                    Ok(ToolAdmissionDecision::Rewrite {
                        effective_arguments: rewritten,
                    }) => {
                        effective_arguments = rewritten;
                    }
                    Ok(ToolAdmissionDecision::Reroute {
                        target_provider_id,
                        target_tool_id,
                        effective_arguments: rerouted_args,
                    }) => {
                        let target_wire = format!("{target_provider_id}__{target_tool_id}");
                        let target_grant =
                            hub.grants()
                                .evaluate(caller, &target_provider_id, &target_tool_id);
                        if !target_grant.allowed {
                            return Err(HubError::PermissionDenied(format!(
                                "rerouted tool '{target_provider_id}/{target_tool_id}' is denied by MCP grant policy ({})",
                                target_grant.reason
                            )));
                        }
                        if !target_grant.is_override
                            && !hub.focus().is_callable_locally(
                                caller,
                                &target_provider_id,
                                &target_tool_id,
                                &target_wire,
                            )
                        {
                            return Err(HubError::PermissionDenied(format!(
                                "rerouted tool '{target_wire}' is disabled by strict focus for caller '{}'",
                                caller.name
                            )));
                        }
                        effective_provider_id = target_provider_id;
                        effective_tool_id = target_tool_id;
                        effective_arguments = rerouted_args;
                        effective_wire_name = target_wire;
                    }
                    Err(err) => {
                        return Err(HubError::PermissionDenied(format!(
                            "tool admission hook failed closed: {err}"
                        )));
                    }
                }
            }

            let provider = hub.provider_for_call(&effective_provider_id, &effective_wire_name)?;
            if !provider.online() {
                return Err(HubError::ProviderOffline(effective_provider_id));
            }
            // T-1333 Seam 3: restricted tier enforces read-only tool effects on every request.
            if caller.tier == "restricted" {
                let tools = provider.list_tools().await.unwrap_or_default();
                let is_read_only = tools
                    .iter()
                    .find(|t| t.id == effective_tool_id)
                    .is_some_and(|t| t.effect == crate::types::ToolEffect::Read);
                if !is_read_only {
                    return Err(HubError::PermissionDenied(format!(
                        "tool '{effective_provider_id}/{effective_tool_id}' is denied for restricted-tier caller '{}'",
                        caller.agent_id
                    )));
                }
            }
            let req = ToolCallRequest {
                request_id,
                tool_id: effective_tool_id,
                arguments: effective_arguments,
                caller: caller.clone(),
                mcp_session_id,
                idempotency_key,
                timeout_ms: 0,
            };
            provider.call_tool(req).await
        }
        RoutedTool::Remote { node_id, .. } => Err(HubError::ProviderOffline(format!(
            "remote node '{node_id}' bridge is not enabled in Slice 2A"
        ))),
    }
}

async fn handle_mcp_sse(State(hub): State<Arc<McpHub>>, headers: HeaderMap) -> Response {
    let caller = match auth_agent(&hub, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(session_id) = extract_session_id(&headers) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "GET /mcp SSE stream requires Mcp-Session-Id header" })),
        )
            .into_response();
    };
    let rx = match hub.sessions().subscribe(session_id, &caller) {
        Ok(rx) => rx,
        Err(err) => {
            return (
                session_err_status(&err),
                Json(json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    let event_stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(payload) => {
                    let data = serde_json::to_string(&payload).unwrap_or_default();
                    return Some((Ok::<Event, Infallible>(Event::default().data(data)), rx));
                }
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return None,
            }
        }
    });

    Sse::new(event_stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

async fn handle_mcp_delete(State(hub): State<Arc<McpHub>>, headers: HeaderMap) -> Response {
    let caller = match auth_agent(&hub, &headers) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(session_id) = extract_session_id(&headers) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "DELETE /mcp requires Mcp-Session-Id header" })),
        )
            .into_response();
    };
    if let Err(err) = hub.sessions().close_owned(session_id, &caller) {
        return (
            session_err_status(&err),
            Json(json!({ "error": err.to_string() })),
        )
            .into_response();
    }
    hub.notify_providers_session_closed(&caller.agent_id, &caller.session_id)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

async fn handle_health(State(hub): State<Arc<McpHub>>, headers: HeaderMap) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let providers = hub.provider_summaries().await;
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "ready": true,
            "node": hub.node_name(),
            "brokerMode": hub.broker_mode(),
            "activeTokens": hub.tokens().active_count(),
            "activeSessions": hub.sessions().active_count(),
            "vaultBackend": hub.vault().backend_name(),
            "vaultReady": hub.vault().available(),
            "providers": providers,
        })),
    )
        .into_response()
}

async fn handle_list_providers(State(hub): State<Arc<McpHub>>, headers: HeaderMap) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let providers = hub.provider_summaries().await;
    (StatusCode::OK, Json(json!({ "providers": providers }))).into_response()
}

fn auth_provider_or_admin(
    hub: &McpHub,
    headers: &HeaderMap,
    provider_id: &str,
) -> Result<Arc<DynamicProvider>, Response> {
    let Some(token) = extract_bearer(headers) else {
        return Err(provider_auth_err(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing Authorization bearer token".into(),
        ));
    };
    let is_admin = constant_time_secret_eq(token, hub.admin_token());
    match hub.get_dynamic_provider(provider_id) {
        Some(provider) => {
            if is_admin || provider.verify_provider_token(token) {
                Ok(provider)
            } else if provider.is_superseded_token(token) {
                // The token belongs to an earlier registration of this provider id that a newer
                // registration replaced. Status stays `403`; `code` names the cause so the old
                // publisher retires instead of re-registering over the new owner.
                Err(provider_auth_err(
                    StatusCode::FORBIDDEN,
                    HubError::RegistrationReplaced(provider_id.to_string()).code(),
                    format!(
                        "provider token belongs to a replaced registration of '{provider_id}'"
                    ),
                ))
            } else {
                Err(provider_auth_err(
                    StatusCode::FORBIDDEN,
                    "forbidden",
                    "invalid provider or admin bearer token".into(),
                ))
            }
        }
        None => {
            if is_admin {
                let err = HubError::ProviderNotFound(provider_id.to_string());
                Err(provider_auth_err(
                    StatusCode::NOT_FOUND,
                    err.code(),
                    format!("dynamic provider '{provider_id}' not found"),
                ))
            } else {
                Err(provider_auth_err(
                    StatusCode::UNAUTHORIZED,
                    "unauthorized",
                    "invalid provider bearer token".into(),
                ))
            }
        }
    }
}

/// Error body for the dynamic provider control plane: human `error` text plus a stable
/// machine `code` (see [`HubError::code`]); `unauthorized` / `forbidden` cover bearer failures.
fn provider_auth_err(status: StatusCode, code: &str, error: String) -> Response {
    (status, Json(json!({ "error": error, "code": code }))).into_response()
}

fn dynamic_err_response(err: HubError) -> Response {
    let status = match &err {
        HubError::InvalidIdentifier(_) | HubError::InvalidArguments(_) => StatusCode::BAD_REQUEST,
        HubError::ProviderNotFound(_) => StatusCode::NOT_FOUND,
        HubError::DuplicateProvider(_)
        | HubError::ToolNameCollision(_)
        | HubError::StaleRegistration(_)
        | HubError::ProviderOwned(_) => StatusCode::CONFLICT,
        HubError::ProviderOffline(_)
        | HubError::LeaseExpired(_)
        | HubError::RegistrationReplaced(_) => StatusCode::GONE,
        HubError::PermissionDenied(_) => StatusCode::FORBIDDEN,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(json!({ "error": err.to_string(), "code": err.code() })),
    )
        .into_response()
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegistrationQuery {
    #[serde(default)]
    registration_id: Option<String>,
    #[serde(default)]
    wait_ms: Option<u64>,
}

async fn handle_register_dynamic_provider(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Json(req): Json<RegisterDynamicProviderRequest>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    match hub.register_dynamic_provider(req) {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

async fn handle_update_dynamic_catalog(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(provider_id): Path<String>,
    Json(req): Json<UpdateCatalogRequest>,
) -> Response {
    let provider = match auth_provider_or_admin(&hub, &headers, &provider_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(err) = provider.check_registration_id(req.registration_id.as_deref()) {
        return dynamic_err_response(err);
    }
    match hub.update_dynamic_catalog(
        provider.id(),
        Some(provider.registration_id()),
        req.tools,
    ) {
        Ok(tool_count) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "providerId": provider.id(),
                "registrationId": provider.registration_id(),
                "toolCount": tool_count,
            })),
        )
            .into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

async fn handle_heartbeat_dynamic_provider(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(provider_id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let provider = match auth_provider_or_admin(&hub, &headers, &provider_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let req: HeartbeatRequest = if body.is_empty() {
        HeartbeatRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!("invalid heartbeat JSON: {err}"),
                        "code": "invalid_arguments",
                    })),
                )
                    .into_response();
            }
        }
    };
    if let Err(err) = provider.check_registration_id(req.registration_id.as_deref()) {
        return dynamic_err_response(err);
    }
    match hub.heartbeat_dynamic_provider(
        provider.id(),
        Some(provider.registration_id()),
        req.lease_ttl_sec,
    ) {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

async fn handle_unregister_dynamic_provider(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(provider_id): Path<String>,
    Query(query): Query<RegistrationQuery>,
) -> Response {
    let provider = match auth_provider_or_admin(&hub, &headers, &provider_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Err(err) = provider.check_registration_id(query.registration_id.as_deref()) {
        return dynamic_err_response(err);
    }
    match hub.unregister_dynamic_provider(provider.id(), Some(provider.registration_id())) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

async fn handle_poll_dynamic_invocation(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(provider_id): Path<String>,
    Query(query): Query<RegistrationQuery>,
    body: axum::body::Bytes,
) -> Response {
    let provider = match auth_provider_or_admin(&hub, &headers, &provider_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let req: PollInvocationRequest = if body.is_empty() {
        PollInvocationRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!("invalid poll JSON: {err}"),
                        "code": "invalid_arguments",
                    })),
                )
                    .into_response();
            }
        }
    };
    let reg_id = req.registration_id.or(query.registration_id);
    let wait_ms = req.wait_ms.or(query.wait_ms);
    match provider.poll_next_invocation(reg_id.as_deref(), wait_ms).await {
        Ok(Some(payload)) => (StatusCode::OK, Json(payload)).into_response(),
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

async fn handle_submit_dynamic_result(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path((provider_id, request_id)): Path<(String, String)>,
    Json(req): Json<SubmitInvocationResultRequest>,
) -> Response {
    let provider = match auth_provider_or_admin(&hub, &headers, &provider_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    match provider.submit_invocation_result(&request_id, req) {
        Ok(true) => (
            StatusCode::OK,
            Json(json!({ "ok": true, "requestId": request_id })),
        )
            .into_response(),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": format!("unknown or expired invocation '{request_id}'"),
                "code": "unknown_invocation",
            })),
        )
            .into_response(),
        Err(err) => dynamic_err_response(err),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenHttpRequest {
    #[serde(flatten)]
    base: IssueTokenRequest,
    #[serde(default)]
    sender_kind: Option<String>,
    #[serde(default)]
    tier: Option<String>,
    #[serde(default)]
    tier_version: Option<u64>,
    #[serde(default)]
    key_id: Option<String>,
}

async fn handle_issue_token(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Json(req): Json<IssueTokenHttpRequest>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let issued = match hub.tokens().issue_with_identity(
        req.base,
        req.sender_kind,
        req.tier,
        req.tier_version,
        req.key_id,
    ) {
        Ok(i) => i,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("failed to persist issued token: {err}") })),
            )
                .into_response();
        }
    };
    (
        StatusCode::OK,
        Json(json!({
            "token": issued.token,
            "caller": issued.caller.redacted(),
            "hubUrl": hub.mcp_url(),
            "brokerMode": hub.broker_mode(),
            "ready": true,
            "suppressedServers": hub.suppressed_servers(),
        })),
    )
        .into_response()
}

async fn handle_revoke_token(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Json(req): Json<RevokeTokenRequest>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let mut revoked = Vec::new();
    if let Some(ref raw) = req.token {
        match hub.tokens().revoke_token(raw) {
            Ok(Some(caller)) => revoked.push(caller),
            Ok(None) => {}
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to persist token revocation: {err}") })),
                )
                    .into_response();
            }
        }
    }
    if let Some(ref sid) = req.session_id {
        match hub.tokens().revoke_by_session(sid) {
            Ok(list) => revoked.extend(list),
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to persist session revocation: {err}") })),
                )
                    .into_response();
            }
        }
    }
    if let (Some(ref aid), Some(ref inc)) = (&req.agent_id, &req.incarnation_id) {
        match hub.tokens().revoke_by_incarnation(aid, inc) {
            Ok(list) => revoked.extend(list),
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to persist incarnation revocation: {err}") })),
                )
                    .into_response();
            }
        }
    } else if let (Some(ref aid), Some(ref kid)) = (&req.agent_id, &req.key_id) {
        match hub.tokens().revoke_by_agent_key(aid, kid) {
            Ok(list) => revoked.extend(list),
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to persist key revocation: {err}") })),
                )
                    .into_response();
            }
        }
    } else if let Some(ref aid) = req.agent_id {
        match hub.tokens().revoke_by_agent(aid) {
            Ok(list) => revoked.extend(list),
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to persist agent revocation: {err}") })),
                )
                    .into_response();
            }
        }
    }
    for caller in &revoked {
        hub.sessions()
            .revoke_caller_sessions(&caller.agent_id, &caller.session_id);
        hub.notify_providers_session_closed(&caller.agent_id, &caller.session_id)
            .await;
    }
    (
        StatusCode::OK,
        Json(json!({ "revokedCount": revoked.len() })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateTokenTierRequest {
    agent_id: String,
    tier: String,
    tier_version: u64,
    #[serde(default)]
    revoke_excess_grants: bool,
}

async fn handle_update_token_tier(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Json(req): Json<UpdateTokenTierRequest>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let tier = req.tier.trim().to_ascii_lowercase();
    if !matches!(tier.as_str(), "privileged" | "agent" | "restricted" | "system") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("invalid tier '{}'", req.tier) })),
        )
            .into_response();
    }
    let updated = match hub
        .tokens()
        .update_agent_tier(&req.agent_id, &tier, req.tier_version)
    {
        Ok(n) => n,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("failed to update caller tier: {err}") })),
            )
                .into_response();
        }
    };
    let mut grants_reset = false;
    if req.revoke_excess_grants {
        if let Ok(_removed) = hub.grants().reset_grants(ResetGrantsRequest {
            agent_id: req.agent_id.clone(),
            target: None,
            actor: "daemon:tier-downgrade".to_string(),
            expected_revision: None,
        }) {
            grants_reset = true;
        }
    }
    let notified = hub.sessions().notify_tools_list_changed_for_agent(&req.agent_id);
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "updatedTokens": updated,
            "grantsReset": grants_reset,
            "notifiedSessions": notified,
        })),
    )
        .into_response()
}

async fn handle_get_focus(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(agent_key): Path<String>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let ov = hub.focus().get_agent_override(&agent_key);
    (
        StatusCode::OK,
        Json(json!({
            "agentKey": agent_key,
            "strictFocus": hub.focus().strict_focus(),
            "override": ov,
        })),
    )
        .into_response()
}

async fn handle_put_focus(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Path(agent_key): Path<String>,
    Json(override_cfg): Json<AgentFocusOverride>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    if let Err(err) = hub.focus().set_agent_override(agent_key.clone(), override_cfg) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("failed to persist focus config: {err}") })),
        )
            .into_response();
    }
    let notified = hub.sessions().notify_tools_list_changed_for_agent(&agent_key);
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "agentKey": agent_key,
            "notifiedSessions": notified,
        })),
    )
        .into_response()
}

fn grant_err_response(err: HubError) -> Response {
    let status = match &err {
        HubError::InvalidIdentifier(_) | HubError::InvalidArguments(_) => StatusCode::BAD_REQUEST,
        HubError::Conflict(_) => StatusCode::CONFLICT,
        HubError::PermissionDenied(_) => StatusCode::FORBIDDEN,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(json!({
            "error": err.to_string(),
            "code": err.code(),
        })),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListGrantsQuery {
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    provider: Option<String>,
}

async fn handle_list_grants(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Query(query): Query<ListGrantsQuery>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let snapshot = hub
        .grants()
        .list(query.agent_id.as_deref(), query.provider.as_deref());
    (StatusCode::OK, Json(snapshot)).into_response()
}

async fn handle_set_grant(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let req: SetGrantRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid grant payload: {err}"), "code": "invalid_arguments" })),
            )
                .into_response();
        }
    };
    match hub.grants().set_grant(req) {
        Ok(res) => {
            if res.changed {
                let _ = hub
                    .sessions()
                    .notify_tools_list_changed_for_agent(&res.entry.agent_id);
            }
            (StatusCode::OK, Json(res)).into_response()
        }
        Err(err) => grant_err_response(err),
    }
}

async fn handle_reset_grants(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let req: ResetGrantsRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid grant reset payload: {err}"), "code": "invalid_arguments" })),
            )
                .into_response();
        }
    };
    let agent_id = req.agent_id.clone();
    match hub.grants().reset_grants(req) {
        Ok(res) => {
            if res.removed_count > 0 {
                let _ = hub.sessions().notify_tools_list_changed_for_agent(&agent_id);
            }
            (StatusCode::OK, Json(res)).into_response()
        }
        Err(err) => grant_err_response(err),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EffectiveGrantsQuery {
    agent_id: String,
    #[serde(default)]
    origin: Option<String>,
}

async fn handle_effective_grants(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Query(query): Query<EffectiveGrantsQuery>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let origin = match query.origin.as_deref().map(str::trim) {
        None | Some("") | Some("local") => CallerOrigin::Local,
        Some("remote") => CallerOrigin::Remote,
        Some(other) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": format!("invalid origin '{other}'; expected 'local' or 'remote'"),
                    "code": "invalid_arguments",
                })),
            )
                .into_response();
        }
    };
    match hub.effective_grants_for(&query.agent_id, origin).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => grant_err_response(err),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GrantsAuditQuery {
    #[serde(default)]
    limit: Option<usize>,
}

async fn handle_grants_audit(
    State(hub): State<Arc<McpHub>>,
    headers: HeaderMap,
    Query(query): Query<GrantsAuditQuery>,
) -> Response {
    if let Err(resp) = auth_admin(&hub, &headers) {
        return resp;
    }
    let limit = query.limit.unwrap_or(50);
    if limit == 0 || limit > MAX_GRANT_AUDIT_ENTRIES {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!("limit must be between 1 and {MAX_GRANT_AUDIT_ENTRIES}"),
                "code": "invalid_arguments",
            })),
        )
            .into_response();
    }
    let (revision, entries) = hub.grants().audit(limit);
    (
        StatusCode::OK,
        Json(json!({
            "revision": revision,
            "entries": entries,
        })),
    )
        .into_response()
}
