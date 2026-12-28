//! Loopback preflight warming and verification for the MCP Hub Streamable HTTP endpoint.
//!
//! Runs `initialize` and `tools/list` with the issued bearer token before a harness opens its
//! session so cold upstream or catalog state is ready within the harness's short preload window.
//! Strictly rejects non-loopback endpoints and never logs bearer tokens.

use std::fmt;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::mcp_hub::McpHubLaunchConfig;

const MCP_PROTOCOL_WIRE_REV: &str = "2025-03-26";
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const CLEANUP_TIMEOUT: Duration = Duration::from_millis(500);

/// Tuning knobs for [`preflight_warm_mcp_hub`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McpHubPreflightOptions {
    /// Total attempts before reporting failure (clamped to at least 1).
    pub max_attempts: u32,
    /// Per-attempt timeout covering connect, `initialize`, and `tools/list`.
    pub attempt_timeout: Duration,
    /// Delay between consecutive retry attempts.
    pub retry_backoff: Duration,
}

impl Default for McpHubPreflightOptions {
    fn default() -> Self {
        Self {
            max_attempts: 2,
            attempt_timeout: Duration::from_secs(6),
            retry_backoff: Duration::from_millis(150),
        }
    }
}

impl McpHubPreflightOptions {
    /// Single fast probe used for post-start verification after the Hub has already been warmed.
    pub fn single_check(timeout: Duration) -> Self {
        Self {
            max_attempts: 1,
            attempt_timeout: timeout,
            retry_backoff: Duration::ZERO,
        }
    }
}

/// Summary returned when the MCP Hub answers both `initialize` and `tools/list`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpHubPreflightResult {
    /// Number of tools advertised by `tools/list`.
    pub tool_count: usize,
    /// Attempts executed (1 when the first attempt succeeded).
    pub attempts: u32,
    /// Total elapsed wall time across all attempts in milliseconds.
    pub elapsed_ms: u64,
}

/// Failure detail returned when the MCP Hub cannot be warmed or verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpHubPreflightError {
    /// Plain-words reason (never contains the bearer token).
    pub message: String,
    /// Attempts executed before giving up.
    pub attempts: u32,
    /// Total elapsed wall time across all attempts in milliseconds.
    pub elapsed_ms: u64,
}

impl fmt::Display for McpHubPreflightError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for McpHubPreflightError {}

/// Parsed components of a validated loopback `http://` URL.
#[derive(Clone, Debug, PartialEq, Eq)]
struct LoopbackUrlParts {
    connect_host: String,
    host_header: String,
    port: u16,
    path_and_query: String,
}

fn parse_loopback_http_url(url: &str) -> Result<LoopbackUrlParts, String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| "MCP hub URL must use http://".to_string())?;
    let (authority, path_part) = match rest.find(['/', '?']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let path_and_query = if path_part.starts_with('/') {
        path_part.to_string()
    } else {
        format!("/{path_part}")
    };
    let (connect_host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (ipv6, after) = bracketed
            .split_once(']')
            .ok_or_else(|| "invalid bracketed IPv6 address in MCP hub URL".to_string())?;
        let port = if after.is_empty() {
            80
        } else if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| "invalid port in MCP hub URL".to_string())?
        } else {
            return Err("invalid authority in MCP hub URL".to_string());
        };
        (ipv6.to_string(), port)
    } else if let Some((h, p)) = authority.split_once(':') {
        let port = p
            .parse::<u16>()
            .map_err(|_| "invalid port in MCP hub URL".to_string())?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };
    Ok(LoopbackUrlParts {
        connect_host,
        host_header: authority.to_string(),
        port,
        path_and_query,
    })
}

/// Warm and verify the loopback MCP Hub endpoint (`initialize` + `tools/list`) using the issued
/// bearer token. Retries up to `opts.max_attempts` times with bounded per-attempt timeouts.
pub async fn preflight_warm_mcp_hub(
    cfg: &McpHubLaunchConfig,
    opts: McpHubPreflightOptions,
) -> Result<McpHubPreflightResult, McpHubPreflightError> {
    let started = Instant::now();
    if let Err(message) = cfg.validate() {
        return Err(McpHubPreflightError {
            message,
            attempts: 0,
            elapsed_ms: started.elapsed().as_millis() as u64,
        });
    }
    let parts = match parse_loopback_http_url(&cfg.hub_url) {
        Ok(parts) => parts,
        Err(message) => {
            return Err(McpHubPreflightError {
                message,
                attempts: 0,
                elapsed_ms: started.elapsed().as_millis() as u64,
            });
        }
    };

    let max_attempts = opts.max_attempts.max(1);
    let mut last_error = String::new();
    for attempt in 1..=max_attempts {
        match tokio::time::timeout(
            opts.attempt_timeout,
            run_single_preflight(&parts, &cfg.token),
        )
        .await
        {
            Ok(Ok(tool_count)) => {
                return Ok(McpHubPreflightResult {
                    tool_count,
                    attempts: attempt,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                });
            }
            Ok(Err(err)) => {
                last_error = err;
            }
            Err(_) => {
                last_error = format!(
                    "MCP hub preflight timed out after {}ms",
                    opts.attempt_timeout.as_millis()
                );
            }
        }
        if attempt < max_attempts && !opts.retry_backoff.is_zero() {
            tokio::time::sleep(opts.retry_backoff).await;
        }
    }

    Err(McpHubPreflightError {
        message: last_error,
        attempts: max_attempts,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}

async fn run_single_preflight(parts: &LoopbackUrlParts, token: &str) -> Result<usize, String> {
    let init_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_PROTOCOL_WIRE_REV,
            "capabilities": {},
            "clientInfo": {
                "name": "nexus-preflight",
                "version": "0"
            }
        }
    });
    let init_resp = send_http_request(parts, "POST", token, None, Some(&init_body)).await?;
    if !(200..300).contains(&init_resp.status) {
        return Err(format!(
            "MCP hub initialize returned HTTP {}",
            init_resp.status
        ));
    }
    let init_rpc = parse_jsonrpc_body(&init_resp.body, init_resp.is_sse)?;
    if let Some(err) = init_rpc.get("error") {
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error");
        return Err(format!("MCP hub initialize error: {msg}"));
    }
    if init_rpc.get("result").is_none() {
        return Err("MCP hub initialize response missing result".to_string());
    }

    let session_id = init_resp.session_id.as_deref();

    // Best-effort initialized notification (some Streamable HTTP servers require it before tools/list).
    let notify_body = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    });
    let _ = send_http_request(parts, "POST", token, session_id, Some(&notify_body)).await;

    let list_body = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    });
    let list_resp = send_http_request(parts, "POST", token, session_id, Some(&list_body)).await?;

    // Best-effort session cleanup so preflight does not leave idle sessions on the Hub.
    if let Some(sid) = session_id {
        let _ = tokio::time::timeout(
            CLEANUP_TIMEOUT,
            send_http_request(parts, "DELETE", token, Some(sid), None),
        )
        .await;
    }

    if !(200..300).contains(&list_resp.status) {
        return Err(format!(
            "MCP hub tools/list returned HTTP {}",
            list_resp.status
        ));
    }
    let list_rpc = parse_jsonrpc_body(&list_resp.body, list_resp.is_sse)?;
    if let Some(err) = list_rpc.get("error") {
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error");
        return Err(format!("MCP hub tools/list error: {msg}"));
    }
    let tools = list_rpc
        .get("result")
        .and_then(|r| r.get("tools"))
        .and_then(Value::as_array)
        .ok_or_else(|| "MCP hub tools/list response missing tools array".to_string())?;
    Ok(tools.len())
}

struct HttpResponse {
    status: u16,
    session_id: Option<String>,
    is_sse: bool,
    body: Vec<u8>,
}

async fn send_http_request(
    parts: &LoopbackUrlParts,
    method: &str,
    token: &str,
    session_id: Option<&str>,
    body: Option<&Value>,
) -> Result<HttpResponse, String> {
    let payload = match body {
        Some(value) => serde_json::to_vec(value)
            .map_err(|err| format!("failed to serialize MCP preflight request: {err}"))?,
        None => Vec::new(),
    };
    let mut stream = TcpStream::connect((parts.connect_host.as_str(), parts.port))
        .await
        .map_err(|err| format!("MCP hub connection failed: {err}"))?;

    let mut req = format!(
        "{method} {} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {token}\r\nAccept: application/json, text/event-stream\r\nConnection: close\r\n",
        parts.path_and_query, parts.host_header
    );
    if let Some(sid) = session_id {
        if !sid.is_empty() && !sid.chars().any(char::is_control) {
            req.push_str(&format!("Mcp-Session-Id: {sid}\r\n"));
        }
    }
    if body.is_some() {
        req.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|err| format!("MCP hub write failed: {err}"))?;
    if !payload.is_empty() {
        stream
            .write_all(&payload)
            .await
            .map_err(|err| format!("MCP hub body write failed: {err}"))?;
    }
    stream
        .flush()
        .await
        .map_err(|err| format!("MCP hub flush failed: {err}"))?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = stream
            .read(&mut buf)
            .await
            .map_err(|err| format!("MCP hub read failed: {err}"))?;
        if n == 0 {
            break;
        }
        if raw.len().saturating_add(n) > MAX_RESPONSE_BYTES {
            return Err("MCP hub response exceeded size limit".to_string());
        }
        raw.extend_from_slice(&buf[..n]);
    }

    parse_http_response(&raw)
}

fn parse_http_response(raw: &[u8]) -> Result<HttpResponse, String> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "MCP hub returned an incomplete HTTP response".to_string())?;
    let header_text = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| "MCP hub returned non-UTF-8 HTTP headers".to_string())?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "MCP hub returned an empty HTTP status line".to_string())?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| "MCP hub returned an invalid HTTP status line".to_string())?;

    let mut session_id = None;
    let mut is_sse = false;
    let mut is_chunked = false;
    let mut content_length = None;

    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name_lc = name.trim().to_ascii_lowercase();
        let val = value.trim();
        match name_lc.as_str() {
            "mcp-session-id" => {
                if !val.is_empty() {
                    session_id = Some(val.to_string());
                }
            }
            "content-type" => {
                if val.to_ascii_lowercase().contains("text/event-stream") {
                    is_sse = true;
                }
            }
            "transfer-encoding" => {
                if val.to_ascii_lowercase().contains("chunked") {
                    is_chunked = true;
                }
            }
            "content-length" => {
                content_length = val.parse::<usize>().ok();
            }
            _ => {}
        }
    }

    let raw_body = &raw[header_end + 4..];
    let body = if is_chunked {
        decode_chunked_body(raw_body)?
    } else if let Some(len) = content_length {
        raw_body[..raw_body.len().min(len)].to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok(HttpResponse {
        status,
        session_id,
        is_sse,
        body,
    })
}

fn decode_chunked_body(input: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < input.len() {
        let Some(rel_end) = input[pos..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_line = std::str::from_utf8(&input[pos..pos + rel_end])
            .map_err(|_| "invalid chunk size encoding from MCP hub".to_string())?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(size_hex, 16)
            .map_err(|_| "invalid chunk size value from MCP hub".to_string())?;
        pos += rel_end + 2;
        if chunk_len == 0 {
            break;
        }
        if pos + chunk_len > input.len() {
            return Err("truncated chunked body from MCP hub".to_string());
        }
        out.extend_from_slice(&input[pos..pos + chunk_len]);
        pos += chunk_len;
        if input[pos..].starts_with(b"\r\n") {
            pos += 2;
        }
    }
    Ok(out)
}

fn parse_jsonrpc_body(body: &[u8], is_sse: bool) -> Result<Value, String> {
    let text = std::str::from_utf8(body)
        .map_err(|_| "MCP hub returned a non-UTF-8 response body".to_string())?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("MCP hub returned an empty response body".to_string());
    }
    if is_sse || trimmed.starts_with("data:") || trimmed.starts_with("event:") {
        let mut last_json: Option<Value> = None;
        for line in trimmed.lines() {
            let line = line.trim();
            if let Some(data) = line.strip_prefix("data:") {
                let data = data.trim();
                if data.is_empty() {
                    continue;
                }
                if let Ok(val) = serde_json::from_str::<Value>(data) {
                    if val.get("result").is_some() || val.get("error").is_some() {
                        return Ok(val);
                    }
                    last_json = Some(val);
                }
            }
        }
        return last_json
            .ok_or_else(|| "MCP hub SSE stream contained no JSON-RPC payload".to_string());
    }
    serde_json::from_str::<Value>(trimmed)
        .map_err(|err| format!("MCP hub returned invalid JSON: {err}"))
}
