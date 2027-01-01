//! Daemon-side plugin IPC control client for the enabled `mcp.hub` plugin (T-1923 Slice 1).
//!
//! Per the architecture rule, `nexus-daemon` NEVER talks to the MCP Hub over an HTTP control
//! API: all control operations (`tokens.issue`, `tokens.revoke`, `tokens.update_tier`, `health`,
//! `grants.*`) travel strictly over plugin IPC:
//! - Live Hub process: newline-delimited JSON-RPC over `<state_dir>/hub.sock` (`0600` Unix socket,
//!   discovered exclusively via the enabled `"mcp.hub"` capability plugin in `plugin_registry`).
//! - Offline Hub (for grant management): oneshot `--plugin-rpc mcp.hub.control` (JSON-RPC 2.0 over
//!   stdio) on the SHA-256-verified plugin binary.
//!
//! Never imports `nexus-mcp-hub`, never hardcodes `"mcp-hub"`, and never logs bearer tokens.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use nexus_common::{
    is_loopback_http_url, mcp_hub_allow_stub_from_env, mcp_hub_required_from_env,
    McpHubLaunchConfig, NexusError, MCP_HUB_BROKER_MODE_LIVE, MCP_HUB_BROKER_MODE_STUB,
};
use nexus_contracts::{codes, ContractError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command;

use crate::cli::plugin_registry::{find_enabled_mcp_hub_plugin, McpHubPluginInfo};

const ISSUE_TIMEOUT: Duration = Duration::from_secs(3);
const REVOKE_TIMEOUT: Duration = Duration::from_secs(2);
const GRANTS_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_IPC_LINE_BYTES: usize = 1024 * 1024;

/// Parameters used by the daemon to mint one scoped MCP Hub bearer token for a launched agent.
#[derive(Clone)]
pub struct HubTokenIssueParams {
    pub agent_id: String,
    pub session_id: String,
    pub incarnation_id: String,
    pub name: String,
    pub project: String,
    pub role: Option<String>,
    pub harness: Option<String>,
    pub client_key: Option<String>,
    pub tier: Option<String>,
    pub tier_version: Option<u64>,
}

impl fmt::Debug for HubTokenIssueParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubTokenIssueParams")
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("incarnation_id", &self.incarnation_id)
            .field("name", &self.name)
            .field("project", &self.project)
            .field("role", &self.role)
            .field("harness", &self.harness)
            .field(
                "client_key",
                &self.client_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("tier", &self.tier)
            .field("tier_version", &self.tier_version)
            .finish()
    }
}

/// Parameters used by the daemon to revoke MCP Hub bearer tokens on session teardown.
#[derive(Clone, Default)]
pub struct HubTokenRevokeParams {
    pub token: Option<String>,
    pub session_id: Option<String>,
    pub agent_id: Option<String>,
    pub incarnation_id: Option<String>,
    pub key_id: Option<String>,
}

impl fmt::Debug for HubTokenRevokeParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubTokenRevokeParams")
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("session_id", &self.session_id)
            .field("agent_id", &self.agent_id)
            .field("incarnation_id", &self.incarnation_id)
            .field("key_id", &self.key_id)
            .finish()
    }
}

/// Wire grant effect exchanged over plugin IPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HubGrantEffect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubSetGrantRequest {
    pub agent_id: String,
    pub target: String,
    pub effect: HubGrantEffect,
    pub actor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGrantEntry {
    pub agent_id: String,
    pub target: String,
    pub effect: HubGrantEffect,
    #[serde(default)]
    pub origin_scope: Option<String>,
    pub updated_at: i64,
    pub updated_by: String,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubSetGrantResult {
    pub revision: u64,
    pub entry: HubGrantEntry,
    pub changed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubResetGrantsRequest {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub actor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubResetGrantsResult {
    pub revision: u64,
    pub removed_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGrantsSnapshot {
    pub revision: u64,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default)]
    pub enforce_deny_all_providers: Vec<String>,
    #[serde(default)]
    pub updated_at: Option<i64>,
    pub grants: Vec<HubGrantEntry>,
}

fn default_true_flag() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubEffectiveToolGrant {
    pub tool_id: String,
    pub wire_name: String,
    pub allowed: bool,
    pub effect: HubGrantEffect,
    pub reason: String,
    #[serde(default)]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true_flag")]
    pub global_enabled: bool,
    #[serde(default)]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true_flag")]
    pub can_grant_for_agent: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubEffectiveProviderGrant {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub allowed: bool,
    pub effect: HubGrantEffect,
    pub reason: String,
    #[serde(default)]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true_flag")]
    pub global_enabled: bool,
    #[serde(default)]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true_flag")]
    pub can_grant_for_agent: bool,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub plugin_id: Option<String>,
    #[serde(default)]
    pub plugin_display_name: Option<String>,
    #[serde(default)]
    pub tools: Vec<HubEffectiveToolGrant>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGlobalToolState {
    pub tool_id: String,
    pub wire_name: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGlobalProviderState {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub enabled: bool,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub plugin_id: Option<String>,
    #[serde(default)]
    pub plugin_display_name: Option<String>,
    #[serde(default)]
    pub tools: Vec<HubGlobalToolState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGlobalGrantsSnapshot {
    pub revision: u64,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default)]
    pub disabled_providers: Vec<String>,
    #[serde(default)]
    pub disabled_tools: Vec<String>,
    #[serde(default)]
    pub providers: Vec<HubGlobalProviderState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubSetGlobalGrantRequest {
    pub target: String,
    pub enabled: bool,
    pub actor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubSetGlobalGrantResult {
    pub revision: u64,
    pub target: String,
    pub enabled: bool,
    pub changed: bool,
    #[serde(default)]
    pub notified_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubOverriddenDenyRecord {
    pub agent_id: String,
    pub target: String,
    pub denied_by: String,
    pub overridden_by_source: String,
    pub overridden_target: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubMigrateAuthorityParityReport {
    pub revision: u64,
    pub parity_ok: bool,
    pub imported_count: usize,
    #[serde(default)]
    pub migrated_grants: Vec<HubGrantEntry>,
    #[serde(default)]
    pub overridden_denies: Vec<HubOverriddenDenyRecord>,
    #[serde(default)]
    pub unexpected_diffs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubEffectiveGrantsReport {
    pub revision: u64,
    pub agent_id: String,
    #[serde(default = "default_local_origin")]
    pub origin: String,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default)]
    pub enforce_deny_all_providers: Vec<String>,
    #[serde(default)]
    pub overrides: Vec<HubGrantEntry>,
    #[serde(default)]
    pub providers: Vec<HubEffectiveProviderGrant>,
}

fn default_local_origin() -> String {
    "local".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGrantAuditEntry {
    pub revision: u64,
    pub at: i64,
    pub actor: String,
    pub op: String,
    pub agent_id: String,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(default)]
    pub effect: Option<HubGrantEffect>,
    #[serde(default)]
    pub removed_count: Option<usize>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGrantAuditResult {
    pub revision: u64,
    pub entries: Vec<HubGrantAuditEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HubBrokerMode {
    Live,
    Stub,
}

impl HubBrokerMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Live => MCP_HUB_BROKER_MODE_LIVE,
            Self::Stub => MCP_HUB_BROKER_MODE_STUB,
        }
    }
}

fn parse_broker_mode(raw: Option<&str>, source: &str) -> Result<Option<HubBrokerMode>, NexusError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    match val {
        MCP_HUB_BROKER_MODE_LIVE => Ok(Some(HubBrokerMode::Live)),
        MCP_HUB_BROKER_MODE_STUB => Ok(Some(HubBrokerMode::Stub)),
        other => Err(NexusError::Invalid(format!(
            "unrecognized MCP hub brokerMode {other:?} in {source}"
        ))),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubDiscoveryFile {
    #[serde(default)]
    mcp_url: Option<String>,
    #[serde(default)]
    ipc_socket: Option<String>,
    #[serde(default)]
    ready: Option<bool>,
    #[serde(default)]
    broker_mode: Option<String>,
    #[serde(default)]
    suppressed_servers: Vec<String>,
    #[serde(default)]
    auto_approve_tools: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubIpcErrorWire {
    code: String,
    message: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubIpcResponseWire {
    #[allow(dead_code)]
    id: String,
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<HubIpcErrorWire>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenIpcResponse {
    token: String,
    #[serde(default)]
    mcp_url: Option<String>,
    #[serde(default)]
    broker_mode: Option<String>,
    #[serde(default)]
    suppressed_servers: Vec<String>,
    #[serde(default)]
    auto_approve_tools: Vec<String>,
}

struct ValidatedDiscovery {
    mcp_url: String,
    ipc_socket: PathBuf,
    broker_mode: Option<HubBrokerMode>,
    suppressed_servers: Vec<String>,
    auto_approve_tools: Vec<String>,
}

fn read_and_validate_discovery(nexus_home: &Path) -> Result<Option<ValidatedDiscovery>, NexusError> {
    let Some(info) = find_enabled_mcp_hub_plugin(nexus_home) else {
        return Ok(None);
    };
    if !info.discovery_path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(&info.discovery_path).map_err(|err| {
        NexusError::Internal(format!(
            "failed reading MCP hub discovery {}: {err}",
            info.discovery_path.display()
        ))
    })?;
    let doc: HubDiscoveryFile = serde_json::from_str(&raw).map_err(|err| {
        NexusError::Invalid(format!(
            "malformed MCP hub discovery {}: {err}",
            info.discovery_path.display()
        ))
    })?;
    if doc.ready == Some(false) {
        return Ok(None);
    }
    let mcp_url = doc
        .mcp_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            NexusError::Invalid(format!(
                "MCP hub discovery {} missing mcpUrl",
                info.discovery_path.display()
            ))
        })?
        .to_string();
    if !is_loopback_http_url(&mcp_url) {
        return Err(NexusError::Invalid(format!(
            "refusing non-loopback MCP hub mcpUrl {:?} in {}",
            mcp_url,
            info.discovery_path.display()
        )));
    }
    // Named pipes have no filesystem parent. Compare the original spelling (Path
    // equality normalizes separators) and connect only to the registry endpoint.
    #[cfg(windows)]
    let ipc_socket = {
        if let Some(name) = doc.ipc_socket.as_deref() {
            if std::ffi::OsStr::new(name) != info.ipc_socket_path.as_os_str() {
                return Err(NexusError::Invalid(
                    "refusing MCP hub ipcSocket other than the registered local pipe".into(),
                ));
            }
        }
        info.ipc_socket_path
    };
    #[cfg(not(windows))]
    let ipc_socket = doc
        .ipc_socket
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| info.ipc_socket_path.clone());
    #[cfg(not(windows))]
    if ipc_socket.parent() != Some(info.state_dir.as_path()) {
        return Err(NexusError::Invalid(format!(
            "refusing MCP hub ipcSocket '{}' outside plugin state_dir '{}'",
            ipc_socket.display(),
            info.state_dir.display()
        )));
    }
    let broker_mode = parse_broker_mode(doc.broker_mode.as_deref(), "hub.json")?;
    Ok(Some(ValidatedDiscovery {
        mcp_url,
        ipc_socket,
        broker_mode,
        suppressed_servers: doc.suppressed_servers,
        auto_approve_tools: doc.auto_approve_tools,
    }))
}

/// Drop-guard that revokes an issued MCP Hub bearer token if launch fails before handoff.
pub struct IssuedHubTokenGuard {
    nexus_home: PathBuf,
    token: Option<String>,
}

impl IssuedHubTokenGuard {
    pub fn arm(nexus_home: impl Into<PathBuf>, cfg: Option<&McpHubLaunchConfig>) -> Self {
        Self::arm_token(nexus_home, cfg.map(|c| c.token.as_str()))
    }

    pub fn arm_token(nexus_home: impl Into<PathBuf>, token: Option<&str>) -> Self {
        Self {
            nexus_home: nexus_home.into(),
            token: token.map(str::to_string),
        }
    }

    pub fn disarm(&mut self) {
        self.token = None;
    }

    pub fn is_armed(&self) -> bool {
        self.token.is_some()
    }

    pub async fn revoke_now(&mut self) {
        if let Some(tok) = self.token.take() {
            let params = HubTokenRevokeParams {
                token: Some(tok),
                ..Default::default()
            };
            let _ = revoke_tokens_best_effort(&self.nexus_home, &params).await;
        }
    }
}

impl Drop for IssuedHubTokenGuard {
    fn drop(&mut self) {
        let Some(tok) = self.token.take() else {
            return;
        };
        let home = self.nexus_home.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let params = HubTokenRevokeParams {
                    token: Some(tok),
                    ..Default::default()
                };
                let _ = revoke_tokens_best_effort(&home, &params).await;
            });
        } else {
            tracing::warn!(
                "MCP hub launch token guard dropped without an active Tokio runtime; token could not be revoked asynchronously"
            );
        }
    }
}

enum SocketCallError {
    Offline,
    Protocol { code: String, message: String },
    Transport(String),
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<usize> {
    let mut total = 0usize;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if total + take > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("hub IPC line exceeded {max_bytes} bytes"),
                ));
            }
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(total + take);
        }
        let len = available.len();
        if total + len > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("hub IPC line exceeded {max_bytes} bytes"),
            ));
        }
        out.extend_from_slice(available);
        total += len;
        reader.consume(len);
    }
}

async fn exchange_hub_socket_frame<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    payload: &[u8],
) -> std::io::Result<Vec<u8>> {
    let (reader, mut writer) = tokio::io::split(stream);
    writer.write_all(payload).await?;
    writer.flush().await?;
    let mut lines = BufReader::new(reader);
    let mut buf = Vec::new();
    let n = read_bounded_line(&mut lines, &mut buf, MAX_IPC_LINE_BYTES).await?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "hub IPC socket closed before response",
        ));
    }
    Ok(buf)
}

fn parse_hub_socket_response(raw: &[u8]) -> Result<Value, SocketCallError> {
    let resp: HubIpcResponseWire = serde_json::from_slice(raw)
        .map_err(|err| SocketCallError::Protocol {
            code: "internal_error".into(),
            message: format!("malformed hub IPC response: {err}"),
        })?;
    if resp.ok {
        Ok(resp.result.unwrap_or(Value::Null))
    } else if let Some(err) = resp.error {
        Err(SocketCallError::Protocol {
            code: err.code,
            message: err.message,
        })
    } else {
        Err(SocketCallError::Protocol {
            code: "internal_error".into(),
            message: "hub IPC returned error without detail".into(),
        })
    }
}

#[cfg(unix)]
async fn call_hub_socket_raw(
    socket_path: &Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, SocketCallError> {
    let stream = match tokio::time::timeout(timeout, tokio::net::UnixStream::connect(socket_path))
        .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Err(SocketCallError::Offline);
        }
        Ok(Err(err)) => {
            return Err(SocketCallError::Transport(format!(
                "failed connecting to hub IPC socket '{}': {err}",
                socket_path.display()
            )));
        }
        Err(_) => {
            return Err(SocketCallError::Transport(format!(
                "timed out connecting to hub IPC socket '{}'",
                socket_path.display()
            )));
        }
    };

    let req = json!({
        "id": format!("ipc_{}", uuid::Uuid::new_v4().simple()),
        "method": method,
        "params": params,
    });
    let mut payload = serde_json::to_vec(&req)
        .map_err(|err| SocketCallError::Transport(format!("serialize hub IPC request: {err}")))?;
    payload.push(b'\n');

    let io_res = tokio::time::timeout(timeout, exchange_hub_socket_frame(stream, &payload)).await;
    let raw = match io_res {
        Ok(Ok(b)) => b,
        Ok(Err(err)) => return Err(SocketCallError::Transport(format!("hub IPC I/O error: {err}"))),
        Err(_) => return Err(SocketCallError::Transport("hub IPC request timed out".into())),
    };
    parse_hub_socket_response(&raw)
}

#[cfg(windows)]
fn validate_local_windows_pipe(socket_path: &Path) -> Result<String, SocketCallError> {
    let raw = socket_path.to_string_lossy();
    let Some(suffix) = raw.strip_prefix(r"\\.\pipe\") else {
        return Err(SocketCallError::Transport(format!(
            "hub IPC pipe path must start with \\\\.\\pipe\\ (got '{raw}')"
        )));
    };
    if suffix.is_empty()
        || suffix.contains('\\')
        || suffix.contains('/')
        || suffix.contains("..")
        || suffix.contains('\0')
    {
        return Err(SocketCallError::Transport(format!(
            "invalid hub IPC pipe path '{raw}'"
        )));
    }
    Ok(raw.into_owned())
}

#[cfg(windows)]
async fn call_hub_socket_raw(
    socket_path: &Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, SocketCallError> {
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_PIPE_BUSY: i32 = 231;
    const WIN32_SECURITY_SQOS_IDENTIFICATION: u32 = 0x0010_0000 | 0x0001_0000;
    let pipe_name = validate_local_windows_pipe(socket_path)?;
    let deadline = tokio::time::Instant::now() + timeout;
    let pipe = loop {
        match ClientOptions::new()
            .security_qos_flags(WIN32_SECURITY_SQOS_IDENTIFICATION)
            .open(&pipe_name)
        {
            Ok(client) => break client,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(SocketCallError::Offline);
            }
            Err(err) if err.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(SocketCallError::Transport(format!(
                        "timed out waiting for busy hub IPC pipe '{pipe_name}'"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => {
                return Err(SocketCallError::Transport(format!(
                    "failed connecting to hub IPC pipe '{pipe_name}': {err}"
                )));
            }
        }
    };

    let req = json!({
        "id": format!("ipc_{}", uuid::Uuid::new_v4().simple()),
        "method": method,
        "params": params,
    });
    let mut payload = serde_json::to_vec(&req)
        .map_err(|err| SocketCallError::Transport(format!("serialize hub IPC request: {err}")))?;
    payload.push(b'\n');

    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let io_res = tokio::time::timeout(remaining, exchange_hub_socket_frame(pipe, &payload)).await;
    let raw = match io_res {
        Ok(Ok(b)) => b,
        Ok(Err(err)) => return Err(SocketCallError::Transport(format!("hub IPC I/O error: {err}"))),
        Err(_) => return Err(SocketCallError::Transport("hub IPC request timed out".into())),
    };
    parse_hub_socket_response(&raw)
}

#[cfg(not(any(unix, windows)))]
async fn call_hub_socket_raw(
    _socket_path: &Path,
    _method: &str,
    _params: Value,
    _timeout: Duration,
) -> Result<Value, SocketCallError> {
    Err(SocketCallError::Offline)
}

/// Invoke the enabled `mcp.hub` plugin binary in oneshot `--plugin-rpc mcp.hub.control` mode
/// (stdio JSON-RPC 2.0) when `<state_dir>/hub.sock` is offline (e.g. offline grant management).
async fn call_hub_plugin_oneshot(
    info: &McpHubPluginInfo,
    nexus_home: &Path,
    op: &str,
    payload: Value,
    timeout: Duration,
) -> Result<Value, ContractError> {
    let Some(ref binary) = info.binary else {
        return Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!(
                "enabled MCP hub plugin '{}' has no verified executable binary",
                info.plugin_id
            ),
        });
    };
    let req_id = uuid::Uuid::new_v4().to_string();
    let req_line = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "point": "mcp.hub.control",
        "method": "mcp.hub.control",
        "params": {
            "op": op,
            "payload": payload,
        },
    })
    .to_string();

    let mut cmd = Command::new(binary);
    cmd.arg("--nexus-home")
        .arg(nexus_home)
        .arg("--state-dir")
        .arg(&info.state_dir)
        .arg("--plugin-rpc")
        .arg("mcp.hub.control")
        .env_clear();
    for key in [
        "PATH",
        "HOME",
        "SYSTEMROOT",
        "COMSPEC",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
    ] {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.env("NEXUS_HOME", nexus_home)
        .env("NEXUS_PLUGIN_ID", &info.plugin_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|err| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!(
            "failed spawning MCP hub plugin binary '{}': {err}",
            binary.display()
        ),
    })?;

    let fut = async {
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(req_line.as_bytes()).await.map_err(|e| {
                ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("write hub plugin stdin: {e}"),
                }
            })?;
            stdin.write_all(b"\n").await.map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("write hub plugin newline: {e}"),
            })?;
            stdin.flush().await.map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("flush hub plugin stdin: {e}"),
            })?;
        }
        let stdout = child.stdout.take().ok_or_else(|| ContractError {
            code: codes::INTERNAL_ERROR,
            message: "hub plugin stdout unavailable".into(),
        })?;
        let mut reader = BufReader::new(stdout);
        let mut buf = Vec::new();
        let n = read_bounded_line(&mut reader, &mut buf, MAX_IPC_LINE_BYTES)
            .await
            .map_err(|e| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("read hub plugin stdout: {e}"),
            })?;
        let status = child.wait().await.map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("wait hub plugin: {e}"),
        })?;
        if n == 0 || !status.success() {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!(
                    "MCP hub plugin oneshot '{op}' failed with status {:?}",
                    status.code()
                ),
            });
        }
        let doc: Value = serde_json::from_slice(&buf).map_err(|e| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("invalid JSON-RPC response from hub plugin: {e}"),
        })?;
        if doc.get("id").and_then(Value::as_str) != Some(req_id.as_str()) {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: "mismatched JSON-RPC reply id from MCP hub plugin".into(),
            });
        }
        if let Some(err) = doc.get("error").filter(|v| !v.is_null()) {
            let code_str = err.get("code").and_then(Value::as_str).unwrap_or("");
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("MCP hub plugin returned error")
                .to_string();
            return Err(map_hub_code_to_contract(code_str, msg));
        }
        Ok(doc.get("result").cloned().unwrap_or(Value::Null))
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!("MCP hub plugin oneshot '{op}' timed out"),
        })?
}

fn map_hub_code_to_contract(code: &str, message: String) -> ContractError {
    let rpc_code = match code {
        "invalid_identifier" | "invalid_arguments" => codes::INVALID_PARAMS,
        "conflict" => codes::CONFLICT,
        "permission_denied" => codes::FORBIDDEN,
        _ => codes::INTERNAL_ERROR,
    };
    ContractError {
        code: rpc_code,
        message,
    }
}

/// Dispatch one control operation to the enabled `mcp.hub` plugin over plugin IPC:
/// tries live `<state_dir>/hub.sock` first, and if offline invokes `--plugin-rpc mcp.hub.control`.
pub async fn call_hub_control(
    nexus_home: &Path,
    op: &str,
    payload: Value,
) -> Result<Value, ContractError> {
    let Some(info) = find_enabled_mcp_hub_plugin(nexus_home) else {
        return Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: "no enabled mcp.hub plugin is registered in this Nexus home".into(),
        });
    };
    match call_hub_socket_raw(&info.ipc_socket_path, op, payload.clone(), GRANTS_TIMEOUT).await {
        Ok(val) => Ok(val),
        Err(SocketCallError::Offline) => {
            call_hub_plugin_oneshot(&info, nexus_home, op, payload, GRANTS_TIMEOUT).await
        }
        Err(SocketCallError::Protocol { code, message }) => {
            Err(map_hub_code_to_contract(&code, message))
        }
        Err(SocketCallError::Transport(message)) => Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message,
        }),
    }
}

/// Issue an incarnation-bound MCP Hub launch config, reading `NEXUS_MCP_HUB_REQUIRED` and
/// `NEXUS_MCP_HUB_ALLOW_STUB` from env.
pub async fn issue_launch_token(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    issue_launch_token_with_policy(
        nexus_home,
        params,
        mcp_hub_required_from_env(),
        mcp_hub_allow_stub_from_env(),
    )
    .await
}

/// Issue an incarnation-bound MCP Hub launch config with an explicit `required` policy and
/// default `allow_stub = false`.
pub async fn issue_launch_token_with_required(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
    required: bool,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    issue_launch_token_with_policy(nexus_home, params, required, false).await
}

/// Issue an incarnation-bound MCP Hub launch config strictly over plugin IPC (`hub.sock`),
/// enforcing `brokerMode: "live"` consistency when `allow_stub == false`.
pub async fn issue_launch_token_with_policy(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
    required: bool,
    allow_stub: bool,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    let discovery = match read_and_validate_discovery(nexus_home) {
        Ok(Some(d)) => d,
        Ok(None) => {
            if required {
                return Err(NexusError::Internal(
                    "NEXUS_MCP_HUB_REQUIRED is set, but MCP hub discovery file is absent".into(),
                ));
            }
            return Ok(None);
        }
        Err(err) => return Err(err),
    };

    if !allow_stub {
        match discovery.broker_mode {
            Some(HubBrokerMode::Live) => {}
            Some(HubBrokerMode::Stub) | None => {
                if required {
                    return Err(NexusError::Internal(
                        "MCP hub brokerMode is not 'live' in hub.json".into(),
                    ));
                }
                return Ok(None);
            }
        }
    }

    let req_payload = json!({
        "agentId": params.agent_id,
        "sessionId": params.session_id,
        "incarnationId": params.incarnation_id,
        "name": params.name,
        "project": params.project,
        "role": params.role,
        "harness": params.harness,
        "clientKey": params.client_key,
        "tier": params.tier,
        "tierVersion": params.tier_version,
    });

    let raw = match call_hub_socket_raw(
        &discovery.ipc_socket,
        "tokens.issue",
        req_payload,
        ISSUE_TIMEOUT,
    )
    .await
    {
        Ok(v) => v,
        Err(SocketCallError::Offline) | Err(SocketCallError::Transport(_)) => {
            if required {
                return Err(NexusError::Internal(
                    "NEXUS_MCP_HUB_REQUIRED is set, but MCP hub IPC socket is unreachable".into(),
                ));
            }
            return Ok(None);
        }
        Err(SocketCallError::Protocol { code, message }) => {
            return Err(NexusError::Internal(format!(
                "MCP hub tokens.issue refused ({code}): {message}"
            )));
        }
    };

    let parsed: IssueTokenIpcResponse = serde_json::from_value(raw).map_err(|err| {
        NexusError::Invalid(format!("malformed MCP hub tokens.issue IPC response: {err}"))
    })?;

    let resp_mode = parse_broker_mode(parsed.broker_mode.as_deref(), "tokens.issue")?;
    if !allow_stub && resp_mode != Some(HubBrokerMode::Live) {
        return Err(NexusError::Invalid(
            "MCP hub tokens.issue response brokerMode is not 'live'".into(),
        ));
    }
    if let (Some(disc_mode), Some(r_mode)) = (discovery.broker_mode, resp_mode) {
        if disc_mode != r_mode {
            return Err(NexusError::Invalid(format!(
                "MCP hub brokerMode mismatch: hub.json reported '{}' but tokens.issue reported '{}'",
                disc_mode.as_str(),
                r_mode.as_str()
            )));
        }
    }

    let hub_url = parsed
        .mcp_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(discovery.mcp_url);
    let suppressed_servers = if !parsed.suppressed_servers.is_empty() {
        parsed.suppressed_servers
    } else {
        discovery.suppressed_servers
    };
    let auto_approve_tools = if !parsed.auto_approve_tools.is_empty() {
        parsed.auto_approve_tools
    } else {
        discovery.auto_approve_tools
    };

    let cfg = McpHubLaunchConfig {
        hub_url,
        token: parsed.token,
        suppressed_servers,
        auto_approve_tools,
    };
    cfg.validate().map_err(NexusError::Invalid)?;
    Ok(Some(cfg))
}

/// Fast health probe over plugin IPC (`hub.sock`) checking whether a live MCP Hub is reachable.
pub async fn is_live_hub_reachable_for_cutover(nexus_home: &Path) -> bool {
    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return false;
    };
    let allow_stub = mcp_hub_allow_stub_from_env();
    if !allow_stub && discovery.broker_mode != Some(HubBrokerMode::Live) {
        return false;
    }
    let Ok(val) =
        call_hub_socket_raw(&discovery.ipc_socket, "health", Value::Null, REVOKE_TIMEOUT).await
    else {
        return false;
    };
    let ready = val.get("ready").and_then(Value::as_bool).unwrap_or(false);
    if !ready {
        return false;
    }
    if !allow_stub {
        return val.get("brokerMode").and_then(Value::as_str) == Some(MCP_HUB_BROKER_MODE_LIVE);
    }
    true
}

/// Best-effort notification to the live MCP Hub over plugin IPC (`hub.sock`) so connected MCP
/// sessions receive `notifications/tools/list_changed` whenever an `mcp.tools` plugin changes
/// state, and any dynamic providers now superseded by an enabled plugin are retired immediately
/// (T-1923 Slice 2).
pub async fn notify_tools_changed_best_effort(
    nexus_home: &Path,
    superseded_provider_ids: &[String],
) -> u64 {
    let Some(info) = find_enabled_mcp_hub_plugin(nexus_home) else {
        return 0;
    };
    let payload = if superseded_provider_ids.is_empty() {
        json!({})
    } else {
        json!({ "supersededProviderIds": superseded_provider_ids })
    };
    match call_hub_socket_raw(
        &info.ipc_socket_path,
        "tools.notify_changed",
        payload,
        REVOKE_TIMEOUT,
    )
    .await
    {
        Ok(val) => val
            .get("notifiedSessions")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        Err(_) => 0,
    }
}

/// Best-effort revocation of MCP Hub bearer tokens over plugin IPC (`hub.sock`).
pub async fn revoke_tokens_best_effort(nexus_home: &Path, params: &HubTokenRevokeParams) -> u64 {
    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return 0;
    };
    let payload = json!({
        "token": params.token,
        "sessionId": params.session_id,
        "agentId": params.agent_id,
        "incarnationId": params.incarnation_id,
        "keyId": params.key_id,
    });
    match call_hub_socket_raw(
        &discovery.ipc_socket,
        "tokens.revoke",
        payload,
        REVOKE_TIMEOUT,
    )
    .await
    {
        Ok(val) => val
            .get("revokedCount")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        Err(_) => 0,
    }
}

/// Best-effort auth/tier sync over plugin IPC (`hub.sock`) when an agent's tier changes or keys are
/// revoked.
fn format_socket_call_error(err: SocketCallError) -> String {
    match err {
        SocketCallError::Offline => "hub IPC socket offline".to_string(),
        SocketCallError::Protocol { code, message } => format!("{code}: {message}"),
        SocketCallError::Transport(message) => message,
    }
}

/// Revoke all live MCP Hub tokens for an agent, failing closed if an enabled `mcp.hub` plugin has
/// missing/invalid discovery or a running hub cannot be reached or rejects the revocation.
/// Returns `Ok(())` when no `mcp.hub` plugin is enabled.
pub async fn revoke_agent_tokens_required(
    nexus_home: &Path,
    agent_id: &str,
) -> Result<(), String> {
    let discovery = match read_and_validate_discovery(nexus_home) {
        Ok(Some(d)) => d,
        Ok(None) => {
            if find_enabled_mcp_hub_plugin(nexus_home).is_some() {
                return Err(
                    "MCP Hub discovery is missing while mcp.hub plugin is enabled; token revocation cannot be confirmed"
                        .to_string(),
                );
            }
            return Ok(());
        }
        Err(err) => return Err(format!("invalid MCP Hub discovery: {err}")),
    };
    call_hub_socket_raw(
        &discovery.ipc_socket,
        "tokens.revoke",
        json!({ "agentId": agent_id }),
        REVOKE_TIMEOUT,
    )
    .await
    .map(|_| ())
    .map_err(|err| format!("tokens.revoke failed for agent '{agent_id}': {}", format_socket_call_error(err)))
}

/// Synchronize an agent's tier and revoked keys to the live MCP Hub, failing closed if a running
/// hub cannot be reached or rejects the update.
///
/// Returns `Ok(true)` when a live Hub confirmed the sync (including `grantsReset: true` when
/// `revoke_excess_grants` is set), or `Ok(false)` when no `mcp.hub` plugin is enabled so callers
/// never clear durable pending reset markers without Hub confirmation. When an `mcp.hub` plugin IS
/// enabled and discovery is missing, returns `Err(...)` for all syncs (including key-only rotations).
pub async fn sync_agent_auth_required(
    nexus_home: &Path,
    agent_id: &str,
    tier: &str,
    tier_version: u64,
    revoked_key_ids: &[String],
    revoke_excess_grants: bool,
) -> Result<bool, String> {
    let discovery = match read_and_validate_discovery(nexus_home) {
        Ok(Some(d)) => d,
        Ok(None) => {
            if find_enabled_mcp_hub_plugin(nexus_home).is_some() {
                return Err(
                    "MCP Hub discovery is missing while mcp.hub plugin is enabled; auth sync cannot be confirmed"
                        .to_string(),
                );
            }
            return Ok(false);
        }
        Err(err) => return Err(format!("invalid MCP Hub discovery: {err}")),
    };
    let payload = json!({
        "agentId": agent_id,
        "tier": tier,
        "tierVersion": tier_version,
        "revokeExcessGrants": revoke_excess_grants,
    });
    let tier_reply = call_hub_socket_raw(
        &discovery.ipc_socket,
        "tokens.update_tier",
        payload,
        REVOKE_TIMEOUT,
    )
    .await
    .map_err(|err| format!("tokens.update_tier failed: {}", format_socket_call_error(err)))?;
    if revoke_excess_grants
        && tier_reply.get("grantsReset").and_then(Value::as_bool) != Some(true)
    {
        return Err("tokens.update_tier did not confirm requested grants reset".to_string());
    }
    for key_id in revoked_key_ids {
        let rev_payload = json!({
            "agentId": agent_id,
            "keyId": key_id,
        });
        call_hub_socket_raw(
            &discovery.ipc_socket,
            "tokens.revoke",
            rev_payload,
            REVOKE_TIMEOUT,
        )
        .await
        .map_err(|err| {
            format!(
                "tokens.revoke failed for key '{key_id}': {}",
                format_socket_call_error(err)
            )
        })?;
    }
    Ok(true)
}

pub async fn sync_agent_auth_best_effort(
    nexus_home: &Path,
    agent_id: &str,
    tier: &str,
    tier_version: u64,
    revoked_key_ids: &[String],
    revoke_excess_grants: bool,
) {
    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return;
    };
    let payload = json!({
        "agentId": agent_id,
        "tier": tier,
        "tierVersion": tier_version,
        "revokeExcessGrants": revoke_excess_grants,
    });
    let _ = call_hub_socket_raw(
        &discovery.ipc_socket,
        "tokens.update_tier",
        payload,
        REVOKE_TIMEOUT,
    )
    .await;
    for key_id in revoked_key_ids {
        let rev = HubTokenRevokeParams {
            agent_id: Some(agent_id.to_string()),
            key_id: Some(key_id.clone()),
            ..Default::default()
        };
        let _ = revoke_tokens_best_effort(nexus_home, &rev).await;
    }
}

pub async fn hub_set_grant(
    nexus_home: &Path,
    req: &HubSetGrantRequest,
) -> Result<HubSetGrantResult, ContractError> {
    let payload = serde_json::to_value(req).map_err(|e| ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("serialize grant request: {e}"),
    })?;
    let val = call_hub_control(nexus_home, "grants.set", payload).await?;
    serde_json::from_value(val).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid grants.set response from MCP hub plugin: {e}"),
    })
}

pub async fn hub_reset_grants(
    nexus_home: &Path,
    req: &HubResetGrantsRequest,
) -> Result<HubResetGrantsResult, ContractError> {
    let payload = serde_json::to_value(req).map_err(|e| ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("serialize grant reset request: {e}"),
    })?;
    let val = call_hub_control(nexus_home, "grants.reset", payload).await?;
    serde_json::from_value(val).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid grants.reset response from MCP hub plugin: {e}"),
    })
}

pub async fn hub_list_grants(
    nexus_home: &Path,
    agent_id: Option<&str>,
    provider: Option<&str>,
) -> Result<HubGrantsSnapshot, ContractError> {
    let payload = json!({
        "agentId": agent_id,
        "provider": provider,
    });
    let val = call_hub_control(nexus_home, "grants.list", payload).await?;
    serde_json::from_value(val).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid grants.list response from MCP hub plugin: {e}"),
    })
}

pub async fn hub_effective_grants(
    nexus_home: &Path,
    agent_id: &str,
) -> Result<HubEffectiveGrantsReport, ContractError> {
    let payload = json!({
        "agentId": agent_id,
        "origin": "local",
    });
    let val = call_hub_control(nexus_home, "grants.effective", payload).await?;
    serde_json::from_value(val).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid grants.effective response from MCP hub plugin: {e}"),
    })
}

pub async fn hub_grants_audit(
    nexus_home: &Path,
    limit: usize,
) -> Result<HubGrantAuditResult, ContractError> {
    let payload = json!({ "limit": limit });
    let val = call_hub_control(nexus_home, "grants.audit", payload).await?;
    serde_json::from_value(val).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid grants.audit response from MCP hub plugin: {e}"),
    })
}
