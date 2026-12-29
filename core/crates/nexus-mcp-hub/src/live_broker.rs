//! Standalone daemon-IPC [`BrokerClient`] + [`PluginToolsBridge`] for `nexus-mcp-hub` (T-1923 Slice 1).
//!
//! Speaks directly to `nexus-daemon` over `$NEXUS_HOME/daemon-ipc-endpoint.json` using the
//! canonical 4-byte big-endian framed JSON protocol, strictly under the hub-verified
//! [`VerifiedCaller`] (`client_key`). Zero dependency on core `egregore-nexus` or `nexus-store`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::ACCEPT;
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::broker::{
    BrokerClient, BrokerMode, BusDmRequest, BusHistoryRequest, BusInboxRequest, BusPostRequest,
    BusPublishRequest, BusReplyRequest, BusSearchRequest,
};
use crate::tokens::ForwardProofStore;
use crate::types::{
    CallerOrigin, HubError, PluginRegisteredTool, PluginToolsBridge, ToolCallOutcome, ToolEffect,
    ToolSpec, VerifiedCaller, DEFAULT_TOOL_TIMEOUT_MS,
};

const DAEMON_IPC_PROTOCOL_VERSION: u32 = 1;
const LOCAL_OPERATOR_SESSION_ID: &str = "local-operator";
const ENDPOINT_MANIFEST: &str = "daemon-ipc-endpoint.json";
const GATEWAY_DISCOVERY_MANIFEST: &str = "gateway.json";
const LOCAL_IPC_TOKEN_HEADER: &str = "x-nexus-local-ipc-token";
const HUB_GRANT_PROOF_HEADER: &str = "x-nexus-hub-grant-proof";
const MAX_DAEMON_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_GATEWAY_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_IPC_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_INBOX_IPC_TIMEOUT: Duration = Duration::from_secs(120);

/// Bounded pre-connect-only backoff when `daemon-ipc-endpoint.json` is momentarily absent or
/// refusing connections while `nexus-daemon` restarts. Never retried after connecting or writing.
const DAEMON_RESTART_PRECONNECT_BACKOFFS: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
];

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonIpcEndpoint {
    version: u32,
    path: String,
    token: String,
    #[serde(default)]
    daemon_boot_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewayDiscoveryWire {
    url: String,
    #[serde(default)]
    local_bus_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedGatewayDiscovery {
    base_url: String,
    local_bus_token: String,
}

fn is_loopback_http_url(url: &str) -> bool {
    if url.is_empty() || url.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    let (host, port_part) = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((ipv6, after)) = bracketed.split_once(']') else {
            return false;
        };
        if ipv6 != "::1" {
            return false;
        }
        if after.is_empty() {
            (ipv6, None)
        } else if let Some(p) = after.strip_prefix(':') {
            (ipv6, Some(p))
        } else {
            return false;
        }
    } else if let Some((h, p)) = authority.split_once(':') {
        (h, Some(p))
    } else {
        (authority, None)
    };
    matches!(host, "127.0.0.1" | "localhost" | "::1")
        && match port_part {
            None => true,
            Some(p) => !p.is_empty() && p.parse::<u16>().is_ok_and(|port| port > 0),
        }
}

fn read_gateway_discovery(nexus_home: &Path) -> Result<CachedGatewayDiscovery, HubError> {
    let path = nexus_home.join(GATEWAY_DISCOVERY_MANIFEST);
    let raw = std::fs::read_to_string(&path).map_err(|err| {
        HubError::Upstream(format!(
            "Nexus Gateway discovery unavailable ({}): {err}",
            path.display()
        ))
    })?;
    let wire: GatewayDiscoveryWire = serde_json::from_str(&raw).map_err(|err| {
        HubError::Upstream(format!(
            "invalid Nexus Gateway discovery ({}): {err}",
            path.display()
        ))
    })?;
    let base_url = wire.url.trim().trim_end_matches('/').to_string();
    if !is_loopback_http_url(&base_url) {
        return Err(HubError::Upstream(format!(
            "refusing non-loopback Nexus Gateway url '{base_url}'"
        )));
    }
    let local_bus_token = wire
        .local_bus_token
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty() && !t.chars().any(|c| c.is_control() || c.is_whitespace()))
        .ok_or_else(|| {
            HubError::Upstream(
                "Nexus Gateway discovery is missing localBusToken; refusing local read forwarding"
                    .into(),
            )
        })?;
    Ok(CachedGatewayDiscovery {
        base_url,
        local_bus_token,
    })
}

fn encode_url_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{:02X}", byte));
        }
    }
    out
}

fn extract_gateway_error_message(status: StatusCode, body: &[u8]) -> String {
    if let Ok(val) = serde_json::from_slice::<Value>(body) {
        if let Some(msg) = val
            .get("error")
            .and_then(|e| e.get("message").or(Some(e)))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return msg.to_string();
        }
        if let Some(msg) = val
            .get("message")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return msg.to_string();
        }
    }
    format!("Nexus Gateway returned HTTP {}", status.as_u16())
}

fn map_gateway_http_error(status: StatusCode, body: &[u8]) -> HubError {
    let message = extract_gateway_error_message(status, body);
    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => HubError::PermissionDenied(message),
        StatusCode::BAD_REQUEST => HubError::InvalidArguments(message),
        StatusCode::CONFLICT => HubError::Conflict(message),
        _ => HubError::Upstream(message),
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct DaemonIpcCallerWire {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    project: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_key: Option<String>,
    kind: &'static str,
    locality: &'static str,
    tier: &'static str,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonIpcErrorWire {
    code: i32,
    message: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonIpcResponseWire {
    #[allow(dead_code)]
    version: u32,
    #[allow(dead_code)]
    request_id: String,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<DaemonIpcErrorWire>,
}

fn read_daemon_ipc_endpoint(nexus_home: &Path) -> Option<DaemonIpcEndpoint> {
    let raw = std::fs::read_to_string(nexus_home.join(ENDPOINT_MANIFEST)).ok()?;
    serde_json::from_str(&raw).ok()
}

async fn write_framed_json<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    value: &Value,
) -> std::io::Result<()> {
    let body = serde_json::to_vec(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if body.len() > MAX_DAEMON_IPC_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "daemon IPC request exceeds max frame size",
        ));
    }
    let len = (body.len() as u32).to_be_bytes();
    writer.write_all(&len).await?;
    writer.write_all(&body).await?;
    writer.flush().await
}

async fn read_framed_response<R: AsyncReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<DaemonIpcResponseWire> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_DAEMON_IPC_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid daemon IPC response frame length {len}"),
        ));
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    serde_json::from_slice(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
}

#[cfg(unix)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &Value,
) -> std::io::Result<DaemonIpcResponseWire> {
    let mut stream = tokio::net::UnixStream::connect(&endpoint.path).await?;
    write_framed_json(&mut stream, request).await?;
    read_framed_response(&mut stream).await
}

#[cfg(windows)]
async fn call_daemon_endpoint(
    endpoint: &DaemonIpcEndpoint,
    request: &Value,
) -> std::io::Result<DaemonIpcResponseWire> {
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_PIPE_BUSY: i32 = 231;
    const WIN32_SECURITY_SQOS_IDENTIFICATION: u32 = 0x0010_0000 | 0x0001_0000;
    let pipe_name = crate::ipc::validate_windows_pipe_path(Path::new(&endpoint.path))?;
    let mut pipe = loop {
        match ClientOptions::new()
            .security_qos_flags(WIN32_SECURITY_SQOS_IDENTIFICATION)
            .open(&pipe_name)
        {
            Ok(client) => break client,
            Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => return Err(err),
        }
    };
    write_framed_json(&mut pipe, request).await?;
    read_framed_response(&mut pipe).await
}

#[cfg(not(any(unix, windows)))]
async fn call_daemon_endpoint(
    _endpoint: &DaemonIpcEndpoint,
    _request: &Value,
) -> std::io::Result<DaemonIpcResponseWire> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "daemon IPC requires Unix sockets or Windows named pipes",
    ))
}

/// Execute one framed daemon IPC call against `$NEXUS_HOME/daemon-ipc-endpoint.json`.
async fn call_daemon_ipc_raw(
    nexus_home: &Path,
    request: Value,
    timeout: Duration,
) -> std::io::Result<DaemonIpcResponseWire> {
    call_daemon_ipc_raw_with_key_file(nexus_home, request, None, timeout).await
}

async fn call_daemon_ipc_raw_with_key_file(
    nexus_home: &Path,
    mut request: Value,
    key_file: Option<&Path>,
    timeout: Duration,
) -> std::io::Result<DaemonIpcResponseWire> {
    let endpoint = read_daemon_ipc_endpoint(nexus_home).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "Nexus daemon IPC endpoint is unavailable; start the daemon",
        )
    })?;
    if endpoint.version != DAEMON_IPC_PROTOCOL_VERSION {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsupported daemon IPC endpoint version {}; expected {}",
                endpoint.version, DAEMON_IPC_PROTOCOL_VERSION
            ),
        ));
    }
    if let Some(obj) = request.as_object_mut() {
        obj.insert("token".to_string(), Value::String(endpoint.token.clone()));
    }
    if let Some(key_path) = key_file {
        let client_key = request
            .get("caller")
            .and_then(|c| c.get("clientKey"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "session key proof requires NEXUS_CLIENT_KEY locator",
                )
            })?;
        let request_id = request
            .get("requestId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "session key proof requires requestId",
                )
            })?;
        if endpoint.daemon_boot_id.trim().is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "daemon IPC endpoint is missing daemonBootId required for session key proof",
            ));
        }
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let proof = sign_session_key_proof_from_file(
            key_path,
            request_id,
            &endpoint.daemon_boot_id,
            client_key,
            ts_ms,
        )
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "failed to read or sign with NEXUS_SESSION_KEY_FILE",
            )
        })?;
        if let Some(obj) = request.as_object_mut() {
            obj.insert("keyProof".to_string(), proof);
        }
    }
    tokio::time::timeout(timeout, call_daemon_endpoint(&endpoint, &request))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "daemon IPC request timed out")
        })?
}

/// Live [`BrokerClient`] + [`PluginToolsBridge`] routing bus writes/queries over Nexus daemon
/// IPC and Gateway-owned bus reads (`history`, `read`, `search`) over loopback Gateway REST with
/// lazy `gateway.json` discovery and single-use Hub grant proofs.
#[derive(Debug, Clone)]
pub struct LiveBrokerClient {
    nexus_home: PathBuf,
    timeout: Duration,
    forward_proofs: Arc<ForwardProofStore>,
    gateway_cache: Arc<RwLock<Option<CachedGatewayDiscovery>>>,
    http_client: Client<HttpConnector, Full<Bytes>>,
}

impl LiveBrokerClient {
    pub fn new(nexus_home: PathBuf) -> Self {
        Self {
            nexus_home,
            timeout: DEFAULT_IPC_TIMEOUT,
            forward_proofs: Arc::new(ForwardProofStore::new()),
            gateway_cache: Arc::new(RwLock::new(None)),
            http_client: Client::builder(TokioExecutor::new())
                // Keep idle connections strictly shorter than Node's 5s keepAliveTimeout so
                // loopback Gateway GETs never hit half-closed pooled sockets under bursty traffic.
                .pool_idle_timeout(Duration::from_secs(2))
                .build_http(),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Lazily read `$NEXUS_HOME/gateway.json` when cached discovery is absent or explicitly
    /// invalidated after a connection/auth failure. Never re-read on a background timer.
    async fn resolve_gateway_cached(
        &self,
        force_refresh: bool,
    ) -> Result<CachedGatewayDiscovery, HubError> {
        if !force_refresh {
            if let Some(cached) = self.gateway_cache.read().await.clone() {
                return Ok(cached);
            }
        }
        let fresh = read_gateway_discovery(&self.nexus_home)?;
        *self.gateway_cache.write().await = Some(fresh.clone());
        Ok(fresh)
    }

    async fn invalidate_gateway_cache(&self) {
        *self.gateway_cache.write().await = None;
    }

    async fn send_gateway_get_once(
        &self,
        gateway: &CachedGatewayDiscovery,
        proof: &str,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<(StatusCode, Vec<u8>), String> {
        let mut url = format!("{}{}", gateway.base_url, path);
        if !query.is_empty() {
            url.push('?');
            for (idx, (key, value)) in query.iter().enumerate() {
                if idx > 0 {
                    url.push('&');
                }
                url.push_str(&encode_url_component(key));
                url.push('=');
                url.push_str(&encode_url_component(value));
            }
        }
        let req = Request::builder()
            .method(Method::GET)
            .uri(&url)
            .header(ACCEPT, "application/json")
            .header(LOCAL_IPC_TOKEN_HEADER, &gateway.local_bus_token)
            .header(HUB_GRANT_PROOF_HEADER, proof)
            .body(Full::new(Bytes::new()))
            .map_err(|err| format!("build gateway request: {err}"))?;

        let resp = tokio::time::timeout(self.timeout, self.http_client.request(req))
            .await
            .map_err(|_| format!("gateway request timed out after {}ms", self.timeout.as_millis()))?
            .map_err(|err| format!("gateway transport error: {err}"))?;

        let status = resp.status();
        let collected = tokio::time::timeout(self.timeout, resp.into_body().collect())
            .await
            .map_err(|_| {
                format!(
                    "gateway response body timed out after {}ms",
                    self.timeout.as_millis()
                )
            })?
            .map_err(|err| format!("read gateway response body: {err}"))?;
        let bytes = collected.to_bytes();
        if bytes.len() > MAX_GATEWAY_RESPONSE_BYTES {
            return Err("gateway response exceeded maximum size".into());
        }
        Ok((status, bytes.to_vec()))
    }

    async fn gateway_get_json(
        &self,
        caller: &VerifiedCaller,
        tool_id: &str,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Value, HubError> {
        let _ = self.ipc_caller(caller)?;

        let mut gateway = self.resolve_gateway_cached(false).await?;
        for attempt in 0..2 {
            let proof = self.forward_proofs.mint(caller, tool_id);
            match self
                .send_gateway_get_once(&gateway, &proof, path, query)
                .await
            {
                Ok((status, body)) if status.is_success() => {
                    return serde_json::from_slice(&body).map_err(|err| {
                        HubError::Upstream(format!("invalid JSON from Nexus Gateway: {err}"))
                    });
                }
                Ok((StatusCode::UNAUTHORIZED, body)) if attempt == 0 => {
                    self.forward_proofs.revoke(&proof);
                    self.invalidate_gateway_cache().await;
                    match self.resolve_gateway_cached(true).await {
                        Ok(refreshed) if refreshed != gateway => {
                            gateway = refreshed;
                            continue;
                        }
                        _ => {
                            return Err(map_gateway_http_error(StatusCode::UNAUTHORIZED, &body));
                        }
                    }
                }
                Ok((status, body))
                    if attempt == 0
                        && matches!(
                            status,
                            StatusCode::BAD_GATEWAY
                                | StatusCode::SERVICE_UNAVAILABLE
                                | StatusCode::GATEWAY_TIMEOUT
                        ) =>
                {
                    self.forward_proofs.revoke(&proof);
                    tokio::time::sleep(Duration::from_millis(75)).await;
                    continue;
                }
                Ok((status, body)) => {
                    self.forward_proofs.revoke(&proof);
                    return Err(map_gateway_http_error(status, &body));
                }
                Err(err) => {
                    self.forward_proofs.revoke(&proof);
                    self.invalidate_gateway_cache().await;
                    if attempt == 0 {
                        gateway = self.resolve_gateway_cached(true).await?;
                        continue;
                    }
                    return Err(HubError::Upstream(err));
                }
            }
        }
        Err(HubError::Upstream(
            "gateway request failed after refreshing discovery".into(),
        ))
    }

    fn ipc_caller(&self, caller: &VerifiedCaller) -> Result<DaemonIpcCallerWire, HubError> {
        if caller.origin != CallerOrigin::Local {
            return Err(HubError::PermissionDenied(
                "live broker requires a local verified caller".into(),
            ));
        }
        let client_key = caller
            .client_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .ok_or_else(|| {
                HubError::PermissionDenied("missing client_key on verified caller".into())
            })?;
        Ok(DaemonIpcCallerWire {
            name: Some(caller.name.clone()),
            project: caller.project.clone(),
            session_id: Some(caller.session_id.clone()),
            agent_id: Some(caller.agent_id.clone()),
            runtime_id: Some(caller.session_id.clone()),
            client_key: Some(client_key.to_string()),
            kind: "agent",
            locality: "local",
            tier: "agent",
        })
    }

    async fn call_daemon_preconnect_resilient(
        &self,
        request: Value,
        timeout: Duration,
    ) -> Result<DaemonIpcResponseWire, HubError> {
        let mut delay_idx = 0;
        loop {
            match call_daemon_ipc_raw(&self.nexus_home, request.clone(), timeout).await {
                Ok(resp) => return Ok(resp),
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) && delay_idx < DAEMON_RESTART_PRECONNECT_BACKOFFS.len() =>
                {
                    tokio::time::sleep(DAEMON_RESTART_PRECONNECT_BACKOFFS[delay_idx]).await;
                    delay_idx += 1;
                }
                Err(err) => {
                    return Err(HubError::Upstream(format!("daemon IPC error: {err}")));
                }
            }
        }
    }

    async fn daemon_command(
        &self,
        caller: &VerifiedCaller,
        kind: &str,
        params: Value,
        idempotency_key: Option<String>,
        timeout: Duration,
    ) -> Result<Value, HubError> {
        let ipc_caller = self.ipc_caller(caller)?;
        let command_id = new_command_id(kind);
        let mut call_obj = json!({
            "mode": "command",
            "commandId": command_id,
            "kind": kind,
            "params": params,
        });
        if let Some(key) = idempotency_key {
            if let Some(obj) = call_obj.as_object_mut() {
                obj.insert("idempotencyKey".to_string(), Value::String(key));
            }
        }
        let req = json!({
            "version": DAEMON_IPC_PROTOCOL_VERSION,
            "token": "",
            "requestId": command_id,
            "caller": ipc_caller,
            "call": call_obj,
        });
        let resp = self.call_daemon_preconnect_resilient(req, timeout).await?;
        if let Some(err) = resp.error {
            return Err(map_daemon_error(err.code, err.message));
        }
        Ok(resp.result.unwrap_or(Value::Null))
    }

    async fn daemon_query(
        &self,
        caller: &VerifiedCaller,
        method: &str,
        params: Value,
    ) -> Result<Value, HubError> {
        let ipc_caller = self.ipc_caller(caller)?;
        let req = json!({
            "version": DAEMON_IPC_PROTOCOL_VERSION,
            "token": "",
            "requestId": format!("query-{}", Uuid::new_v4()),
            "caller": ipc_caller,
            "call": {
                "mode": "query",
                "method": method,
                "params": params,
            }
        });
        let resp = self
            .call_daemon_preconnect_resilient(req, self.timeout)
            .await?;
        if let Some(err) = resp.error {
            return Err(map_daemon_error(err.code, err.message));
        }
        Ok(resp.result.unwrap_or(Value::Null))
    }

    /// Execute an operator-level daemon query (used strictly by the daemon-supervised Hub server
    /// when invoking `plugin.mcp.*` bridge tools).
    pub async fn operator_query(
        nexus_home: &Path,
        method: &str,
        params: Value,
    ) -> Result<Value, HubError> {
        let caller = local_operator_caller_json();
        Self::query_with_caller(nexus_home, caller, method, params).await
    }

    /// Execute a CLI daemon command attributed to the real caller:
    /// - If no agent-session env vars are set, sends the local human operator caller (still
    ///   verified by the daemon via kernel peer provenance).
    /// - If any agent-session env var is set, requires a non-empty `NEXUS_CLIENT_KEY` locator,
    ///   sends `kind: "agent"` / `tier: "agent"`, signs `keyProof` using `NEXUS_SESSION_KEY_FILE`
    ///   (Ed25519 seed, never serialized on the wire), and never sends `local-operator`,
    ///   `kind: "human"`, `tier: "admin"`, or `NEXUS_TIER`.
    pub async fn caller_command(
        nexus_home: &Path,
        kind: &str,
        params: Value,
    ) -> Result<Value, HubError> {
        let caller = resolve_cli_caller_json()?;
        let key_file = std::env::var_os("NEXUS_SESSION_KEY_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Self::command_with_caller_and_key_file(
            nexus_home,
            caller,
            key_file.as_deref(),
            kind,
            params,
        )
        .await
    }

    async fn query_with_caller(
        nexus_home: &Path,
        caller: Value,
        method: &str,
        params: Value,
    ) -> Result<Value, HubError> {
        let req = json!({
            "version": DAEMON_IPC_PROTOCOL_VERSION,
            "token": "",
            "requestId": format!("cli-{}", Uuid::new_v4()),
            "caller": caller,
            "call": {
                "mode": "query",
                "method": method,
                "params": params,
            }
        });
        let resp = call_daemon_ipc_raw_with_key_file(nexus_home, req, None, DEFAULT_IPC_TIMEOUT)
            .await
            .map_err(|err| HubError::Upstream(format!("daemon IPC error: {err}")))?;
        if let Some(err) = resp.error {
            return Err(map_daemon_error(err.code, err.message));
        }
        Ok(resp.result.unwrap_or(Value::Null))
    }

    /// Execute one daemon command with an explicit caller JSON and optional Ed25519 session key
    /// file used solely to compute the detached `keyProof` signature.
    pub async fn command_with_caller_and_key_file(
        nexus_home: &Path,
        caller: Value,
        key_file: Option<&Path>,
        kind: &str,
        params: Value,
    ) -> Result<Value, HubError> {
        let command_id = new_command_id(kind);
        let req = json!({
            "version": DAEMON_IPC_PROTOCOL_VERSION,
            "token": "",
            "requestId": command_id,
            "caller": caller,
            "call": {
                "mode": "command",
                "commandId": command_id,
                "kind": kind,
                "params": params,
            }
        });
        let resp = call_daemon_ipc_raw_with_key_file(nexus_home, req, key_file, DEFAULT_IPC_TIMEOUT)
            .await
            .map_err(|err| HubError::Upstream(format!("daemon IPC error: {err}")))?;
        if let Some(err) = resp.error {
            return Err(map_daemon_error(err.code, err.message));
        }
        Ok(resp.result.unwrap_or(Value::Null))
    }
}

const SESSION_PROOF_DOMAIN_PREFIX: &[u8] = b"nexus-session-proof-v1\0";
const MAX_SESSION_KEY_FILE_BYTES: u64 = 128;

fn local_operator_caller_json() -> Value {
    json!({
        "name": "operator",
        "project": "default",
        "sessionId": LOCAL_OPERATOR_SESSION_ID,
        "runtimeId": LOCAL_OPERATOR_SESSION_ID,
        "kind": "human",
        "locality": "local",
        "tier": "admin",
    })
}

/// Read the session's mode-0600 hex-encoded 32-byte Ed25519 seed (`O_NOFOLLOW`, bounded to 128
/// bytes), sign `nexus-session-proof-v1\0<request_id>\0<daemon_boot_id>\0<client_key>\0<ts_ms>`,
/// zeroize raw seed bytes, and return the detached wire `keyProof` JSON object.
pub fn sign_session_key_proof_from_file(
    key_file: &Path,
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Option<Value> {
    use ed25519_dalek::{Signer, SigningKey};
    use std::io::Read as _;

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(key_file).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_SESSION_KEY_FILE_BYTES {
        return None;
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    file.read_to_end(&mut buf).ok()?;
    let trimmed = std::str::from_utf8(&buf).ok()?.trim();
    let mut seed = [0u8; 32];
    let decoded_ok = hex::decode_to_slice(trimmed, &mut seed).is_ok();
    buf.fill(0);
    if !decoded_ok {
        seed.fill(0);
        return None;
    }
    let signing_key = SigningKey::from_bytes(&seed);
    seed.fill(0);
    let ts_str = ts_ms.to_string();
    let mut payload = Vec::with_capacity(
        SESSION_PROOF_DOMAIN_PREFIX.len()
            + request_id.len()
            + daemon_boot_id.len()
            + client_key.len()
            + ts_str.len()
            + 3,
    );
    payload.extend_from_slice(SESSION_PROOF_DOMAIN_PREFIX);
    payload.extend_from_slice(request_id.as_bytes());
    payload.push(0);
    payload.extend_from_slice(daemon_boot_id.as_bytes());
    payload.push(0);
    payload.extend_from_slice(client_key.as_bytes());
    payload.push(0);
    payload.extend_from_slice(ts_str.as_bytes());
    let sig = signing_key.sign(&payload);
    Some(json!({
        "signature": encode_base64url_nopad(&sig.to_bytes()),
        "tsMs": ts_ms,
    }))
}

fn encode_base64url_nopad(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(char::from(TABLE[((triple >> 18) & 0x3f) as usize]));
        out.push(char::from(TABLE[((triple >> 12) & 0x3f) as usize]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[((triple >> 6) & 0x3f) as usize]));
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[(triple & 0x3f) as usize]));
        }
    }
    out
}

/// Build the daemon IPC `caller` JSON object from explicit environment lookup so callers cannot
/// spoof `local-operator`, `kind: "human"`, or `NEXUS_TIER`, and never serialize
/// `NEXUS_SESSION_KEY_FILE` (private Ed25519 signing material) as caller data.
pub fn build_cli_caller_json<F>(get_env: F) -> Result<Value, HubError>
where
    F: Fn(&str) -> Option<String>,
{
    let non_empty = |name: &str| -> Option<String> {
        get_env(name)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let client_key_env = non_empty("NEXUS_CLIENT_KEY");
    let key_file_env = non_empty("NEXUS_SESSION_KEY_FILE");
    let agent_id = non_empty("NEXUS_AGENT_ID");
    let session_id = non_empty("NEXUS_SESSION_ID");
    let runtime_id = non_empty("NEXUS_RUNTIME_ID");
    let has_agent_env = client_key_env.is_some()
        || key_file_env.is_some()
        || agent_id.is_some()
        || session_id.is_some()
        || runtime_id.is_some();
    if !has_agent_env {
        return Ok(local_operator_caller_json());
    }
    // `NEXUS_SESSION_KEY_FILE` holds a private Ed25519 signing seed, never a clientKey locator.
    let Some(client_key) = client_key_env else {
        return Err(HubError::PermissionDenied(
            "agent caller is missing NEXUS_CLIENT_KEY (NEXUS_SESSION_KEY_FILE is signing material only)".into(),
        ));
    };
    let name = non_empty("NEXUS_NAME");
    let project = non_empty("NEXUS_PROJECT").unwrap_or_else(|| "default".to_string());
    let mut caller = json!({
        "project": project,
        "clientKey": client_key,
        "kind": "agent",
        "locality": "local",
        "tier": "agent",
    });
    let obj = caller.as_object_mut().expect("caller object");
    if let Some(name) = name {
        obj.insert("name".into(), Value::String(name));
    }
    if let Some(agent_id) = agent_id {
        obj.insert("agentId".into(), Value::String(agent_id));
    }
    if let Some(session_id) = session_id {
        obj.insert("sessionId".into(), Value::String(session_id));
    }
    if let Some(runtime_id) = runtime_id {
        obj.insert("runtimeId".into(), Value::String(runtime_id));
    }
    Ok(caller)
}

fn resolve_cli_caller_json() -> Result<Value, HubError> {
    build_cli_caller_json(|name| std::env::var(name).ok())
}

#[async_trait]
impl BrokerClient for LiveBrokerClient {
    fn broker_mode(&self) -> BrokerMode {
        BrokerMode::Live
    }

    fn forward_proofs(&self) -> Option<Arc<ForwardProofStore>> {
        Some(Arc::clone(&self.forward_proofs))
    }

    async fn dm(&self, caller: &VerifiedCaller, req: BusDmRequest) -> Result<Value, HubError> {
        let body = json!({
            "to": { "verb": "dm", "name": req.to },
            "body": req.message,
            "summary": req.summary,
            "mention": [],
            "idempotencyKey": req.idempotency_key,
            "autoReply": false,
        });
        self.daemon_command(
            caller,
            "message.post.send",
            body,
            req.idempotency_key,
            self.timeout,
        )
        .await
    }

    async fn post(&self, caller: &VerifiedCaller, req: BusPostRequest) -> Result<Value, HubError> {
        let body = json!({
            "to": { "verb": "post", "thread": req.thread },
            "body": req.message,
            "summary": req.summary,
            "mention": req.mention,
            "idempotencyKey": req.idempotency_key,
            "autoReply": false,
        });
        self.daemon_command(
            caller,
            "message.post.send",
            body,
            req.idempotency_key,
            self.timeout,
        )
        .await
    }

    async fn reply(
        &self,
        caller: &VerifiedCaller,
        req: BusReplyRequest,
    ) -> Result<Value, HubError> {
        let body = json!({
            "to": { "verb": "reply" },
            "body": req.message,
            "summary": req.summary,
            "mention": req.mention,
            "idempotencyKey": req.idempotency_key,
            "autoReply": false,
        });
        self.daemon_command(
            caller,
            "message.post.send",
            body,
            req.idempotency_key,
            self.timeout,
        )
        .await
    }

    async fn publish(
        &self,
        caller: &VerifiedCaller,
        req: BusPublishRequest,
    ) -> Result<Value, HubError> {
        let body = json!({
            "to": { "verb": "publish", "topic": req.topic },
            "body": req.message,
            "summary": req.summary,
            "mention": [],
            "idempotencyKey": req.idempotency_key,
            "autoReply": false,
        });
        self.daemon_command(
            caller,
            "message.post.send",
            body,
            req.idempotency_key,
            self.timeout,
        )
        .await
    }

    async fn members(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        self.daemon_query(
            caller,
            "members",
            json!({ "includeOffline": true }),
        )
        .await
    }

    async fn rename(&self, caller: &VerifiedCaller, new_name: &str) -> Result<Value, HubError> {
        self.daemon_command(
            caller,
            "identity.rename",
            json!({ "name": new_name }),
            None,
            self.timeout,
        )
        .await
    }

    async fn threads(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        self.daemon_query(caller, "threads", Value::Null).await
    }

    async fn history(
        &self,
        caller: &VerifiedCaller,
        req: BusHistoryRequest,
    ) -> Result<Value, HubError> {
        let mut query = Vec::new();
        if let Some(thread) = req.thread.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            query.push(("thread", thread));
        }
        if let Some(with) = req.with.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            query.push(("with", with));
        }
        if let Some(topic) = req.topic.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            query.push(("topic", topic));
        }
        if let Some(limit) = req.limit {
            query.push(("limit", limit.to_string()));
        }
        let val = self
            .gateway_get_json(caller, "history", "/api/v1/history", &query)
            .await?;
        Ok(match val {
            Value::Array(entries) => json!({ "entries": entries }),
            other => other,
        })
    }

    async fn read(&self, caller: &VerifiedCaller, message_id: &str) -> Result<Value, HubError> {
        let id = message_id.trim();
        if id.is_empty() {
            return Err(HubError::InvalidArguments(
                "read requires non-empty 'id'".into(),
            ));
        }
        let path = format!("/api/v1/messages/{}", encode_url_component(id));
        self.gateway_get_json(caller, "read", &path, &[]).await
    }

    async fn search(
        &self,
        caller: &VerifiedCaller,
        req: BusSearchRequest,
    ) -> Result<Value, HubError> {
        let q = req.query.trim();
        if q.is_empty() {
            return Err(HubError::InvalidArguments(
                "search requires non-empty 'query'".into(),
            ));
        }
        let mode = match req.mode.as_deref() {
            Some("fts") => "fts",
            Some("semantic") => "semantic",
            _ => "hybrid",
        };
        let mut query = vec![("q", q.to_string()), ("mode", mode.to_string())];
        if let Some(limit) = req.limit {
            query.push(("limit", limit.to_string()));
        }
        if let Some(thread) = req.thread.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            query.push(("thread", thread));
        }
        if let Some(with) = req.with.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            query.push(("with", with));
        }
        let val = self
            .gateway_get_json(caller, "search", "/api/v1/search", &query)
            .await?;
        Ok(match val {
            Value::Array(hits) => json!({ "hits": hits }),
            other => other,
        })
    }

    async fn inbox(
        &self,
        caller: &VerifiedCaller,
        req: BusInboxRequest,
    ) -> Result<Value, HubError> {
        let timeout_ms = req.timeout_ms.map(|ms| u32::try_from(ms).unwrap_or(u32::MAX));
        let ipc_timeout = timeout_ms
            .map(|ms| {
                self.timeout
                    .max(Duration::from_millis(u64::from(ms).saturating_add(5_000)))
                    .min(MAX_INBOX_IPC_TIMEOUT)
            })
            .unwrap_or(self.timeout);
        self.daemon_command(
            caller,
            "inbox.consume",
            json!({
                "timeoutMs": timeout_ms,
                "max": req.max,
            }),
            None,
            ipc_timeout,
        )
        .await
    }
}

fn parse_plugin_registered_tools(val: Value) -> Vec<PluginRegisteredTool> {
    let tools = val
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::with_capacity(tools.len());
    for item in tools {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            continue;
        };
        let plugin_id = item
            .get("pluginId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("plugin")
            .to_string();
        let plugin_display_name = item
            .get("pluginDisplayName")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let input_schema = item
            .get("inputSchema")
            .cloned()
            .unwrap_or_else(|| json!({ "type": "object" }));
        let (provider_id, tool_id) = match name.split_once("__") {
            Some((p, t)) => (p.to_string(), t.to_string()),
            None => (plugin_id.clone(), name.to_string()),
        };
        let effect = match item.get("effect").and_then(Value::as_str) {
            Some("read") => ToolEffect::Read,
            Some("destructive") => ToolEffect::Destructive,
            Some("admin") => ToolEffect::Admin,
            _ => ToolEffect::Write,
        };
        out.push(PluginRegisteredTool {
            plugin_id,
            plugin_display_name,
            tool: ToolSpec {
                provider_id: provider_id.clone(),
                id: tool_id.clone(),
                wire_name: name.to_string(),
                title: None,
                description,
                input_schema,
                output_schema: None,
                effect,
                annotations: None,
                resource_scope: Some(format!("mcp:{provider_id}/{tool_id}")),
                timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            },
        });
    }
    out
}

#[async_trait]
impl PluginToolsBridge for LiveBrokerClient {
    async fn list_granted_plugin_tools(
        &self,
        caller: &VerifiedCaller,
    ) -> Result<Vec<ToolSpec>, HubError> {
        // T-1923 Slice 3: Hub is the single authoritative MCP grant store; call core's
        // operator/Hub-only `plugin.mcp.list_tools` passing the Hub-attested `forAgentId`.
        let val = Self::operator_query(
            &self.nexus_home,
            "plugin.mcp.list_tools",
            json!({ "forAgentId": caller.agent_id }),
        )
        .await?;
        Ok(parse_plugin_registered_tools(val)
            .into_iter()
            .map(|entry| entry.tool)
            .collect())
    }

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<ToolCallOutcome, HubError> {
        // T-1923 Slice 3: Hub has already enforced grants before invoking `call_granted_plugin_tool`;
        // dispatch through core's operator/Hub-only `plugin.mcp.call_tool` with attested `forAgentId`.
        let val = Self::operator_query(
            &self.nexus_home,
            "plugin.mcp.call_tool",
            json!({
                "tool": wire_name,
                "arguments": arguments,
                "forAgentId": caller.agent_id,
            }),
        )
        .await?;
        let inner = val.get("result").cloned().unwrap_or(val);
        Ok(ToolCallOutcome::ok_json(inner))
    }

    async fn list_all_plugin_tools_catalog(&self) -> Result<Vec<PluginRegisteredTool>, HubError> {
        let val = Self::operator_query(&self.nexus_home, "plugin.mcp.list_tools", json!({})).await?;
        Ok(parse_plugin_registered_tools(val))
    }
}

fn new_command_id(kind: &str) -> String {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let sanitized = kind.replace('.', "_");
    let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    format!("cmd_{sanitized}_{ts_ms}_{}_{sequence}", std::process::id())
}

fn map_daemon_error(code: i32, message: String) -> HubError {
    match code {
        -32602 | -32700 | -32600 => HubError::InvalidArguments(message),
        -32001 | -32003 | -32007 | -32015 => HubError::PermissionDenied(message),
        -32002 => HubError::UnknownTool(message),
        -32009 => HubError::Conflict(message),
        _ => HubError::Upstream(message),
    }
}
