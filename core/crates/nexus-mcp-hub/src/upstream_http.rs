//! Supervised upstream Streamable HTTP / SSE MCP provider (`ManagedHttpProvider`).
//!
//! Proxies adopted HTTP/HTTPS MCP servers (e.g., `agents-ui`, `pixellab`) through the Hub:
//! - Lazy `initialize` + `notifications/initialized` on first `list_tools` / `call_tool`.
//! - Persists `Mcp-Session-Id` across calls and sends best-effort `DELETE` teardown on `stop()`.
//! - Stores zero raw API keys or auth headers on disk or in logs: header values are resolved
//!   dynamically from [`SecretVault`] at request time.
//! - Uses native Rust `hyper` for `http://` URLs and `curl --config -` (stdin pipe, zero argv
//!   secrets, system CA TLS verification) for `https://` URLs.
//! - Parses both `application/json` and `text/event-stream` SSE JSON-RPC responses with a strict
//!   16 MiB body cap and whole-operation timeouts.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::header::{HeaderName, HeaderValue, ACCEPT, CONTENT_TYPE};
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Mutex as AsyncMutex;

use crate::types::{
    wire_tool_name, HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest,
    ToolEffect, ToolSpec, DEFAULT_TOOL_TIMEOUT_MS, MAX_TOOL_TIMEOUT_MS,
};
use crate::vault::SecretVault;

/// Upper bound on an upstream HTTP MCP response body (16 MiB).
pub const MAX_HTTP_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Non-secret configuration for one adopted Streamable HTTP MCP server.
///
/// Header values NEVER live in this struct: `header_vault_keys` maps each HTTP header name
/// (e.g. `"Authorization"`) to its encrypted [`SecretVault`] key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ManagedHttpConfig {
    pub id: String,
    pub display_name: String,
    pub url: String,
    #[serde(default)]
    pub header_vault_keys: BTreeMap<String, String>,
    #[serde(default = "default_timeout")]
    pub default_timeout_ms: u64,
}

fn default_timeout() -> u64 {
    DEFAULT_TOOL_TIMEOUT_MS
}

/// Validate that an adopted upstream HTTP MCP URL is a clean `http://` or `https://` endpoint
/// without control characters or whitespace.
pub fn validate_upstream_http_url(raw: &str) -> Result<String, HubError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 2048
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(HubError::InvalidArguments(
            "adopted HTTP MCP url must be a non-empty http:// or https:// URL without control characters".into(),
        ));
    }
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err(HubError::InvalidArguments(format!(
            "adopted HTTP MCP url must start with http:// or https://, got '{trimmed}'"
        )));
    }
    Ok(trimmed.to_string())
}

struct HttpResponseData {
    status: u16,
    content_type: String,
    session_id: Option<String>,
    body: Vec<u8>,
}

/// Managed upstream Streamable HTTP MCP provider backed by `SecretVault` for auth headers.
pub struct ManagedHttpProvider {
    config: ManagedHttpConfig,
    vault: Arc<dyn SecretVault>,
    http_client: Client<hyper_util::client::legacy::connect::HttpConnector, Full<Bytes>>,
    session_id: AsyncMutex<Option<String>>,
    initialized: AtomicBool,
    next_id: AtomicU64,
    cached_tools: RwLock<Option<Vec<ToolSpec>>>,
    stopped: AtomicBool,
}

impl ManagedHttpProvider {
    pub fn new(config: ManagedHttpConfig, vault: Arc<dyn SecretVault>) -> Result<Self, HubError> {
        validate_upstream_http_url(&config.url)?;
        let http_client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        Ok(Self {
            config,
            vault,
            http_client,
            session_id: AsyncMutex::new(None),
            initialized: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
            cached_tools: RwLock::new(None),
            stopped: AtomicBool::new(false),
        })
    }

    pub fn config(&self) -> &ManagedHttpConfig {
        &self.config
    }

    fn resolve_headers(&self) -> Result<Vec<(String, String)>, HubError> {
        let mut out = Vec::with_capacity(self.config.header_vault_keys.len());
        for (name, vault_key) in &self.config.header_vault_keys {
            let trimmed_name = name.trim();
            if trimmed_name.is_empty()
                || trimmed_name.chars().any(|c| c.is_control() || c == ':')
            {
                return Err(HubError::InvalidArguments(format!(
                    "invalid HTTP header name for adopted provider '{}'",
                    self.config.id
                )));
            }
            let Some(val) = self.vault.get_secret(vault_key)? else {
                return Err(HubError::VaultUnavailable(format!(
                    "missing vaulted header '{}' for adopted provider '{}'",
                    trimmed_name, self.config.id
                )));
            };
            if val.chars().any(char::is_control) {
                return Err(HubError::InvalidArguments(format!(
                    "vaulted header '{}' for adopted provider '{}' contains control characters",
                    trimmed_name, self.config.id
                )));
            }
            out.push((trimmed_name.to_string(), val));
        }
        Ok(out)
    }

    fn effective_timeout(&self, req_timeout_ms: u64) -> Duration {
        let ms = if req_timeout_ms > 0 {
            req_timeout_ms
        } else if self.config.default_timeout_ms > 0 {
            self.config.default_timeout_ms
        } else {
            DEFAULT_TOOL_TIMEOUT_MS
        }
        .clamp(100, MAX_TOOL_TIMEOUT_MS);
        Duration::from_millis(ms)
    }

    async fn post_http_native(
        &self,
        body_bytes: Vec<u8>,
        headers: &[(String, String)],
        session_id: Option<&str>,
        timeout: Duration,
    ) -> Result<HttpResponseData, HubError> {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(&self.config.url)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream");
        if let Some(sid) = session_id {
            builder = builder.header("Mcp-Session-Id", sid);
        }
        for (k, v) in headers {
            let hn = HeaderName::from_bytes(k.as_bytes()).map_err(|_| {
                HubError::InvalidArguments(format!(
                    "invalid header name for adopted provider '{}'",
                    self.config.id
                ))
            })?;
            let hv = HeaderValue::from_str(v).map_err(|_| {
                HubError::InvalidArguments(format!(
                    "invalid header value for adopted provider '{}'",
                    self.config.id
                ))
            })?;
            builder = builder.header(hn, hv);
        }
        let req = builder
            .body(Full::new(Bytes::from(body_bytes)))
            .map_err(|err| HubError::Internal(format!("build upstream HTTP request: {err}")))?;

        let resp = tokio::time::timeout(timeout, self.http_client.request(req))
            .await
            .map_err(|_| HubError::Timeout(timeout.as_millis() as u64))?
            .map_err(|err| {
                HubError::ProviderOffline(format!(
                    "upstream HTTP provider '{}' unreachable: {err}",
                    self.config.id
                ))
            })?;

        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let resp_sid = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let collected = tokio::time::timeout(timeout, read_body_bounded(resp.into_body()))
            .await
            .map_err(|_| HubError::Timeout(timeout.as_millis() as u64))??;
        Ok(HttpResponseData {
            status,
            content_type,
            session_id: resp_sid,
            body: collected,
        })
    }

    async fn post_https_curl(
        &self,
        body_bytes: Vec<u8>,
        headers: &[(String, String)],
        session_id: Option<&str>,
        timeout: Duration,
    ) -> Result<HttpResponseData, HubError> {
        let max_secs = timeout.as_secs().max(1);
        let mut config_lines = String::new();
        config_lines.push_str(&format!(
            "url = \"{}\"\n",
            escape_curl_config_value(&self.config.url)
        ));
        config_lines.push_str("request = \"POST\"\n");
        config_lines.push_str("header = \"Content-Type: application/json\"\n");
        config_lines.push_str("header = \"Accept: application/json, text/event-stream\"\n");
        if let Some(sid) = session_id {
            config_lines.push_str(&format!(
                "header = \"Mcp-Session-Id: {}\"\n",
                escape_curl_config_value(sid)
            ));
        }
        for (k, v) in headers {
            config_lines.push_str(&format!(
                "header = \"{}: {}\"\n",
                escape_curl_config_value(k),
                escape_curl_config_value(v)
            ));
        }
        // Pass body via stdin data-binary using a temp? No: curl --config - reads config from
        // stdin AND we can embed `data-raw = "..."` right in the stdin config so ZERO secrets and
        // ZERO payloads ever touch disk or argv!
        let body_str = String::from_utf8(body_bytes)
            .map_err(|_| HubError::Internal("non-UTF-8 JSON-RPC request body".into()))?;
        config_lines.push_str(&format!(
            "data-raw = \"{}\"\n",
            escape_curl_config_value(&body_str)
        ));

        let mut cmd = Command::new("curl");
        cmd.arg("--silent")
            .arg("--show-error")
            .arg("--include")
            .arg("--max-time")
            .arg(max_secs.to_string())
            .arg("--max-filesize")
            .arg(MAX_HTTP_RESPONSE_BYTES.to_string())
            .arg("--config")
            .arg("-")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|err| {
            HubError::ProviderOffline(format!(
                "failed spawning curl for HTTPS provider '{}': {err}",
                self.config.id
            ))
        })?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(config_lines.as_bytes())
                .await
                .map_err(|err| {
                    HubError::ProviderOffline(format!(
                        "write curl stdin for HTTPS provider '{}': {err}",
                        self.config.id
                    ))
                })?;
            let _ = stdin.shutdown().await;
        }
        let output = tokio::time::timeout(timeout + Duration::from_secs(1), child.wait_with_output())
            .await
            .map_err(|_| HubError::Timeout(timeout.as_millis() as u64))?
            .map_err(|err| {
                HubError::ProviderOffline(format!(
                    "HTTPS provider '{}' transport failed: {err}",
                    self.config.id
                ))
            })?;
        if !output.status.success() {
            return Err(HubError::ProviderOffline(format!(
                "HTTPS provider '{}' request failed (exit {:?})",
                self.config.id,
                output.status.code()
            )));
        }
        if output.stdout.len() > MAX_HTTP_RESPONSE_BYTES + 65536 {
            return Err(HubError::Internal(format!(
                "HTTPS provider '{}' response exceeded size limit",
                self.config.id
            )));
        }
        parse_raw_http_response(&output.stdout).ok_or_else(|| {
            HubError::ProviderOffline(format!(
                "HTTPS provider '{}' returned malformed HTTP response",
                self.config.id
            ))
        })
    }

    async fn send_raw_post(
        &self,
        payload: &Value,
        timeout: Duration,
    ) -> Result<HttpResponseData, HubError> {
        let headers = self.resolve_headers()?;
        let body_bytes = serde_json::to_vec(payload)
            .map_err(|err| HubError::Internal(format!("serialize JSON-RPC payload: {err}")))?;
        let sid = self.session_id.lock().await.clone();
        let resp = if self.config.url.starts_with("https://") {
            self.post_https_curl(body_bytes, &headers, sid.as_deref(), timeout)
                .await?
        } else {
            self.post_http_native(body_bytes, &headers, sid.as_deref(), timeout)
                .await?
        };
        if let Some(ref new_sid) = resp.session_id {
            *self.session_id.lock().await = Some(new_sid.clone());
        }
        Ok(resp)
    }

    async fn ensure_initialized(&self, timeout: Duration) -> Result<(), HubError> {
        if self.initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        let init_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let init_req = json!({
            "jsonrpc": "2.0",
            "id": init_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "nexus-mcp-hub", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        let resp = self.send_raw_post(&init_req, timeout).await?;
        if resp.status >= 400 {
            return Err(HubError::ProviderOffline(format!(
                "upstream HTTP provider '{}' initialize failed with HTTP {}",
                self.config.id, resp.status
            )));
        }
        // Best-effort `notifications/initialized`.
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        });
        let _ = self.send_raw_post(&notif, Duration::from_secs(5)).await;
        self.initialized.store(true, Ordering::Release);
        Ok(())
    }

    async fn rpc_call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, HubError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(HubError::ProviderOffline(self.config.id.clone()));
        }
        self.ensure_initialized(timeout).await?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let mut resp = self.send_raw_post(&payload, timeout).await?;
        // If session expired (HTTP 404), re-initialize once and retry.
        if resp.status == 404 {
            self.initialized.store(false, Ordering::Release);
            *self.session_id.lock().await = None;
            self.ensure_initialized(timeout).await?;
            resp = self.send_raw_post(&payload, timeout).await?;
        }
        if resp.status == 401 || resp.status == 403 {
            return Err(HubError::PermissionDenied(format!(
                "upstream HTTP provider '{}' rejected credentials (HTTP {})",
                self.config.id, resp.status
            )));
        }
        if resp.status >= 400 {
            return Err(HubError::ProviderOffline(format!(
                "upstream HTTP provider '{}' returned HTTP {}",
                self.config.id, resp.status
            )));
        }
        let doc = extract_jsonrpc_response(&resp.content_type, &resp.body, id).ok_or_else(|| {
            HubError::ProviderOffline(format!(
                "upstream HTTP provider '{}' returned invalid JSON-RPC payload",
                self.config.id
            ))
        })?;
        if let Some(err) = doc.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("upstream tool error");
            return Err(HubError::Internal(format!(
                "upstream HTTP provider '{}' error: {msg}",
                self.config.id
            )));
        }
        Ok(doc.get("result").cloned().unwrap_or(Value::Null))
    }
}

#[async_trait]
impl McpProvider for ManagedHttpProvider {
    fn id(&self) -> &str {
        &self.config.id
    }

    fn display_name(&self) -> &str {
        &self.config.display_name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::ManagedHttp
    }

    fn online(&self) -> bool {
        !self.stopped.load(Ordering::Acquire)
    }

    fn is_lazy_unstarted(&self) -> bool {
        !self.initialized.load(Ordering::Acquire)
    }

    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        self.cached_tools
            .read()
            .ok()
            .and_then(|guard| guard.clone())
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        let timeout = self.effective_timeout(0);
        let result = self.rpc_call("tools/list", json!({}), timeout).await?;
        let raw_tools = result
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut specs = Vec::with_capacity(raw_tools.len());
        for raw in raw_tools {
            let Some(name) = raw.get("name").and_then(Value::as_str).map(str::trim) else {
                continue;
            };
            if name.is_empty() {
                continue;
            }
            let Ok(wire_name) = wire_tool_name(&self.config.id, name) else {
                continue;
            };
            let description = raw
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let input_schema = raw
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object" }));
            let annotations = raw
                .get("annotations")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok());
            let effect = annotations
                .as_ref()
                .and_then(|a: &crate::types::ToolAnnotations| a.read_only_hint)
                .map(|ro| if ro { ToolEffect::Read } else { ToolEffect::Write })
                .unwrap_or(ToolEffect::Write);
            specs.push(ToolSpec {
                id: name.to_string(),
                wire_name,
                provider_id: self.config.id.clone(),
                title: raw.get("title").and_then(Value::as_str).map(str::to_string),
                description,
                input_schema,
                output_schema: raw.get("outputSchema").cloned(),
                effect,
                annotations,
                resource_scope: None,
                timeout_ms: self.config.default_timeout_ms,
            });
        }
        if let Ok(mut cache) = self.cached_tools.write() {
            *cache = Some(specs.clone());
        }
        Ok(specs)
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        let timeout = self.effective_timeout(req.timeout_ms);
        let result = self
            .rpc_call(
                "tools/call",
                json!({
                    "name": req.tool_id,
                    "arguments": req.arguments,
                }),
                timeout,
            )
            .await?;
        let content = result
            .get("content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_else(|| vec![json!({ "type": "text", "text": result.to_string() })]);
        let is_error = result
            .get("isError")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let structured_content = result.get("structuredContent").cloned();
        Ok(ToolCallOutcome {
            content,
            is_error,
            structured_content,
        })
    }

    async fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let sid = self.session_id.lock().await.take();
        if let Some(sid) = sid {
            if self.config.url.starts_with("http://") {
                if let Ok(headers) = self.resolve_headers() {
                    let mut builder = Request::builder()
                        .method(Method::DELETE)
                        .uri(&self.config.url)
                        .header("Mcp-Session-Id", sid);
                    for (k, v) in &headers {
                        if let (Ok(hn), Ok(hv)) = (
                            HeaderName::from_bytes(k.as_bytes()),
                            HeaderValue::from_str(v),
                        ) {
                            builder = builder.header(hn, hv);
                        }
                    }
                    if let Ok(req) = builder.body(Full::new(Bytes::new())) {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            self.http_client.request(req),
                        )
                        .await;
                    }
                }
            }
        }
    }
}

async fn read_body_bounded(mut body: hyper::body::Incoming) -> Result<Vec<u8>, HubError> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|err| HubError::ProviderOffline(format!("read HTTP body: {err}")))?;
        if let Some(chunk) = frame.data_ref() {
            if out.len().saturating_add(chunk.len()) > MAX_HTTP_RESPONSE_BYTES {
                return Err(HubError::Internal(
                    "upstream HTTP MCP response exceeded 16 MiB limit".into(),
                ));
            }
            out.extend_from_slice(chunk);
        }
    }
    Ok(out)
}

fn escape_curl_config_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

fn parse_raw_http_response(raw: &[u8]) -> Option<HttpResponseData> {
    // Handle possible 100 Continue or proxy headers by scanning for the final HTTP header block.
    let mut slice = raw;
    loop {
        let sep = slice
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|p| (p, 4))
            .or_else(|| slice.windows(2).position(|w| w == b"\n\n").map(|p| (p, 2)))?;
        let head = std::str::from_utf8(&slice[..sep.0]).ok()?;
        let body = &slice[sep.0 + sep.1..];
        let mut lines = head.lines();
        let status_line = lines.next()?;
        let status: u16 = status_line.split_whitespace().nth(1)?.parse().ok()?;
        if status == 100 && body.starts_with(b"HTTP/") {
            slice = body;
            continue;
        }
        let mut content_type = String::new();
        let mut session_id = None;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let kl = k.trim().to_ascii_lowercase();
                if kl == "content-type" {
                    content_type = v.trim().to_string();
                } else if kl == "mcp-session-id" {
                    let s = v.trim();
                    if !s.is_empty() {
                        session_id = Some(s.to_string());
                    }
                }
            }
        }
        if body.len() > MAX_HTTP_RESPONSE_BYTES {
            return None;
        }
        return Some(HttpResponseData {
            status,
            content_type,
            session_id,
            body: body.to_vec(),
        });
    }
}

fn extract_jsonrpc_response(content_type: &str, body: &[u8], expected_id: u64) -> Option<Value> {
    if content_type.to_ascii_lowercase().contains("text/event-stream") {
        let text = std::str::from_utf8(body).ok()?;
        let mut fallback = None;
        let mut data_buf = String::new();
        for line in text.lines().chain(std::iter::once("")) {
            if let Some(rest) = line.strip_prefix("data:") {
                if !data_buf.is_empty() {
                    data_buf.push('\n');
                }
                data_buf.push_str(rest.trim_start());
            } else if line.trim().is_empty() && !data_buf.is_empty() {
                if let Ok(val) = serde_json::from_str::<Value>(&data_buf) {
                    if val.get("id").and_then(Value::as_u64) == Some(expected_id) {
                        return Some(val);
                    }
                    if val.get("result").is_some() || val.get("error").is_some() {
                        fallback = Some(val);
                    }
                }
                data_buf.clear();
            }
        }
        return fallback;
    }
    serde_json::from_slice::<Value>(body).ok()
}
