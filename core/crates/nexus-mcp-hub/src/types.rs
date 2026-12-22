//! Core protocol, caller identity, tool catalog, and provider trait types for `nexus-mcp-hub`.
//!
//! All types in this crate are strictly client-agnostic: zero product-specific client names or
//! host assumptions exist in the hub contract.

use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Built-in provider ID for the Nexus message bus.
pub const BUILTIN_BUS_PROVIDER_ID: &str = "nexus_bus";

/// Default browser provider ID (enabled by default in soft focus).
pub const DEFAULT_BROWSER_PROVIDER_ID: &str = "playwright";

/// Secondary DevTools browser provider ID (disabled by default in soft focus).
pub const CHROME_DEVTOOLS_PROVIDER_ID: &str = "chrome_devtools";

/// Reserved bare tool names exposed by the built-in `nexus_bus` provider without a prefix.
///
/// Existing prompts and skills invoke these bare names directly (`dm`, `post`, `reply`, ...).
/// Calls using `nexus_bus__<tool>` are also accepted as aliases.
pub const BARE_BUS_TOOLS: &[&str] = &[
    "dm", "post", "reply", "publish", "members", "rename", "threads", "history", "read", "search",
    "inbox",
];

/// Maximum combined wire name length enforced for cross-harness compatibility.
pub const MAX_WIRE_TOOL_NAME_LEN: usize = 64;

/// Default per-call tool timeout (milliseconds).
pub const DEFAULT_TOOL_TIMEOUT_MS: u64 = 15_000;

/// Maximum per-call tool timeout (milliseconds).
pub const MAX_TOOL_TIMEOUT_MS: u64 = 60_000;

/// Origin of an authenticated MCP caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallerOrigin {
    /// Local trusted caller authenticated with an agent-bound hub bearer token.
    Local,
    /// Remote caller crossing a machine or external Gateway boundary.
    Remote,
}

fn default_sender_kind() -> String {
    "agent".to_string()
}

fn default_caller_tier() -> String {
    "agent".to_string()
}

/// Verified caller identity derived strictly from an authenticated hub token (never from tool args).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedCaller {
    pub agent_id: String,
    pub session_id: String,
    pub incarnation_id: String,
    pub name: String,
    pub project: String,
    pub role: String,
    pub origin: CallerOrigin,
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_key: Option<String>,
    /// Seam 3 caller kind (`"agent" | "system" | "user"`).
    #[serde(default = "default_sender_kind")]
    pub sender_kind: String,
    /// Seam 3 identity tier (`"privileged" | "agent" | "restricted" | "system"`).
    #[serde(default = "default_caller_tier")]
    pub tier: String,
    /// Seam 3 monotonic operator-signed tier version.
    #[serde(default)]
    pub tier_version: u64,
    /// Seam 3 active identity key id bound to this caller token, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
}

impl VerifiedCaller {
    /// Return a copy stripped of the internal `client_key` credential before exposing caller
    /// metadata to external providers or HTTP responses.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.client_key = None;
        copy
    }
}

impl fmt::Debug for VerifiedCaller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedCaller")
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("incarnation_id", &self.incarnation_id)
            .field("name", &self.name)
            .field("project", &self.project)
            .field("role", &self.role)
            .field("origin", &self.origin)
            .field("node", &self.node)
            .field("sender_kind", &self.sender_kind)
            .field("tier", &self.tier)
            .field("tier_version", &self.tier_version)
            .field("key_id", &self.key_id)
            .field("client_key", &self.client_key.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// Classification of an MCP provider hosted or proxied by the hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Builtin,
    ManagedStdio,
    ManagedHttp,
    Dynamic,
    Plugin,
}

impl ProviderKind {
    pub fn as_source_str(self) -> &'static str {
        match self {
            Self::Builtin => "builtin",
            Self::ManagedStdio => "managed_stdio",
            Self::ManagedHttp => "managed_http",
            Self::Dynamic => "dynamic",
            Self::Plugin => "plugin",
        }
    }
}

/// Side-effect classification of a tool for audit and remote policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ToolEffect {
    #[default]
    Read,
    Write,
    Destructive,
    Admin,
}

/// Optional standard MCP 2025-03-26 `ToolAnnotations` hints advertised in `tools/list`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolAnnotations {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destructive_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotent_hint: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_world_hint: Option<bool>,
}

/// Canonical tool definition exposed by a provider.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSpec {
    /// Provider-local tool identifier (e.g. `dm`, `list_items`, `browser_navigate`).
    pub id: String,
    /// Wire name advertised in `tools/list` (bare for `nexus_bus`, `<provider>__<tool>` otherwise).
    pub wire_name: String,
    /// Owning provider identifier.
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub description: String,
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub effect: ToolEffect,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<ToolAnnotations>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_scope: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TOOL_TIMEOUT_MS
}

impl ToolSpec {
    /// Render this tool in the MCP `tools/list` wire format.
    pub fn to_mcp_wire(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("name".into(), Value::String(self.wire_name.clone()));
        if let Some(ref title) = self.title {
            obj.insert("title".into(), Value::String(title.clone()));
        }
        obj.insert("description".into(), Value::String(self.description.clone()));
        obj.insert("inputSchema".into(), self.input_schema.clone());
        if let Some(ref output_schema) = self.output_schema {
            obj.insert("outputSchema".into(), output_schema.clone());
        }
        if let Some(ref annotations) = self.annotations {
            if let Ok(val) = serde_json::to_value(annotations) {
                obj.insert("annotations".into(), val);
            }
        }
        Value::Object(obj)
    }
}

/// Metadata summary returned by the hub control API for one registered provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSummary {
    pub id: String,
    pub display_name: String,
    pub kind: ProviderKind,
    pub online: bool,
    pub tool_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
}

/// Validated inbound `tools/call` request dispatched to a provider.
#[derive(Debug, Clone)]
pub struct ToolCallRequest {
    pub request_id: String,
    pub tool_id: String,
    pub arguments: Value,
    pub caller: VerifiedCaller,
    pub mcp_session_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub timeout_ms: u64,
}

/// MCP `CallToolResult` payload returned by a provider.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallOutcome {
    pub content: Vec<Value>,
    #[serde(default)]
    pub is_error: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<Value>,
}

impl ToolCallOutcome {
    pub fn ok_json(value: Value) -> Self {
        let text = serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string());
        Self {
            content: vec![serde_json::json!({ "type": "text", "text": text })],
            is_error: false,
            structured_content: Some(value),
        }
    }

    pub fn ok_text(text: impl Into<String>) -> Self {
        Self {
            content: vec![serde_json::json!({ "type": "text", "text": text.into() })],
            is_error: false,
            structured_content: None,
        }
    }

    pub fn err_text(text: impl Into<String>) -> Self {
        Self {
            content: vec![serde_json::json!({ "type": "text", "text": text.into() })],
            is_error: true,
            structured_content: None,
        }
    }
}

/// Errors produced by providers or hub routing.
#[derive(Debug, thiserror::Error)]
pub enum HubError {
    #[error("invalid identifier: {0}")]
    InvalidIdentifier(String),
    #[error("provider already registered: {0}")]
    DuplicateProvider(String),
    #[error("tool wire name collision: {0}")]
    ToolNameCollision(String),
    #[error("unknown tool: {0}")]
    UnknownTool(String),
    #[error("provider not found: {0}")]
    ProviderNotFound(String),
    #[error("provider '{0}' is offline")]
    ProviderOffline(String),
    /// A dynamic provider registration went offline because its lease lapsed before it was
    /// renewed. The registration is gone; the publisher may register again.
    #[error("provider '{0}' is offline: lease expired")]
    LeaseExpired(String),
    /// A dynamic provider registration went offline because a newer registration for the same
    /// provider id replaced it. The publisher holding the old registration must not take it back.
    #[error("provider '{0}' is offline: registration replaced")]
    RegistrationReplaced(String),
    /// An `ifVacant` registration was refused because a live registration owns the provider id.
    #[error("provider '{0}' is owned by a live registration")]
    ProviderOwned(String),
    #[error("stale registration: {0}")]
    StaleRegistration(String),
    #[error("revision conflict: {0}")]
    Conflict(String),
    #[error("invalid arguments: {0}")]
    InvalidArguments(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("session not found: {0}")]
    SessionNotFound(String),
    #[error("session forbidden: {0}")]
    SessionForbidden(String),
    #[error("tool call timed out after {0}ms")]
    Timeout(u64),
    #[error("upstream transport error: {0}")]
    Upstream(String),
    #[error("vault unavailable: {0}")]
    VaultUnavailable(String),
    #[error("vault error: {0}")]
    Vault(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl HubError {
    /// Map to a stable JSON-RPC 2.0 error code.
    pub fn json_rpc_code(&self) -> i64 {
        match self {
            HubError::InvalidIdentifier(_) | HubError::InvalidArguments(_) => -32602,
            HubError::UnknownTool(_) => -32601,
            HubError::SessionNotFound(_) => -32001,
            HubError::PermissionDenied(_) | HubError::SessionForbidden(_) => -32003,
            HubError::ProviderOffline(_)
            | HubError::LeaseExpired(_)
            | HubError::RegistrationReplaced(_)
            | HubError::ProviderNotFound(_)
            | HubError::ProviderOwned(_)
            | HubError::VaultUnavailable(_) => -32004,
            HubError::Timeout(_) => -32005,
            HubError::DuplicateProvider(_)
            | HubError::StaleRegistration(_)
            | HubError::Conflict(_)
            | HubError::ToolNameCollision(_)
            | HubError::Upstream(_)
            | HubError::Vault(_)
            | HubError::Internal(_) => -32000,
        }
    }

    /// Stable machine-readable error code carried as `code` in Hub HTTP error bodies.
    ///
    /// Clients must branch on this value, never on the human `error` text. The dynamic provider
    /// lifecycle codes are:
    /// - `lease_expired`: the registration's lease lapsed before a heartbeat renewed it.
    /// - `registration_replaced`: a newer registration for the same provider id exists
    ///   (including any request naming a superseded `registrationId`).
    /// - `provider_offline`: the registration ended for another reason (explicit unregister,
    ///   Hub shutdown, or an offline provider with no recorded cause).
    /// - `provider_owned`: an `ifVacant` registration was refused because a live registration
    ///   owns the id; the publisher must not take it (it may retry later).
    pub fn code(&self) -> &'static str {
        match self {
            HubError::InvalidIdentifier(_) => "invalid_identifier",
            HubError::DuplicateProvider(_) => "duplicate_provider",
            HubError::ToolNameCollision(_) => "tool_name_collision",
            HubError::UnknownTool(_) => "unknown_tool",
            HubError::ProviderNotFound(_) => "provider_not_found",
            HubError::ProviderOffline(_) => "provider_offline",
            HubError::LeaseExpired(_) => "lease_expired",
            HubError::ProviderOwned(_) => "provider_owned",
            HubError::RegistrationReplaced(_) | HubError::StaleRegistration(_) => {
                "registration_replaced"
            }
            HubError::Conflict(_) => "revision_conflict",
            HubError::InvalidArguments(_) => "invalid_arguments",
            HubError::PermissionDenied(_) => "permission_denied",
            HubError::SessionNotFound(_) => "session_not_found",
            HubError::SessionForbidden(_) => "session_forbidden",
            HubError::Timeout(_) => "timeout",
            HubError::Upstream(_) => "upstream_error",
            HubError::VaultUnavailable(_) => "vault_unavailable",
            HubError::Vault(_) => "vault_error",
            HubError::Internal(_) => "internal_error",
        }
    }
}

/// Trait implemented by every provider hosted in `nexus-mcp-hub`.
#[async_trait]
pub trait McpProvider: Send + Sync {
    fn id(&self) -> &str;
    fn display_name(&self) -> &str;
    fn kind(&self) -> ProviderKind;
    fn online(&self) -> bool {
        true
    }
    /// True when a lazy provider has not yet started or cached its tool catalog, so control-plane
    /// `/health` and `/providers` queries do not trigger an unintended cold spawn.
    fn is_lazy_unstarted(&self) -> bool {
        false
    }
    /// Non-blocking snapshot of the provider's already-cached tool catalog without spawning
    /// processes, acquiring busy upstream RPC locks, or performing live I/O. Used by control-plane
    /// endpoints (`/grants/effective`, `/health`, `/providers`) so active tool calls on slow
    /// upstreams (such as Chrome) never stall operator grant queries.
    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        None
    }
    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError>;
    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError>;

    /// Notification that a caller's MCP session ended (`DELETE /mcp` or token revocation).
    async fn close_caller_session(&self, _agent_id: &str, _session_id: &str) {}

    /// Periodic idle reclamation hook invoked by the hub's background reaper task.
    /// Returns `true` if idle resources (e.g. a managed subprocess) were reclaimed.
    async fn reap_idle(&self) -> bool {
        false
    }

    /// Graceful shutdown hook when the hub exits.
    async fn shutdown(&self) {}
}

/// Validate a provider identifier: `^[a-z][a-z0-9_]{0,31}$`.
pub fn validate_provider_id(id: &str) -> Result<(), HubError> {
    if id.is_empty() || id.len() > 32 {
        return Err(HubError::InvalidIdentifier(format!(
            "provider id '{id}' must be 1..=32 characters"
        )));
    }
    let bytes = id.as_bytes();
    if !bytes[0].is_ascii_lowercase() {
        return Err(HubError::InvalidIdentifier(format!(
            "provider id '{id}' must start with a lowercase ASCII letter"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
    {
        return Err(HubError::InvalidIdentifier(format!(
            "provider id '{id}' must contain only [a-z0-9_]"
        )));
    }
    Ok(())
}

/// Validate a tool identifier: `^[a-zA-Z0-9_-]{1,64}$` and cannot contain `__`.
pub fn validate_tool_id(id: &str) -> Result<(), HubError> {
    if id.is_empty() || id.len() > MAX_WIRE_TOOL_NAME_LEN {
        return Err(HubError::InvalidIdentifier(format!(
            "tool id '{id}' must be 1..={MAX_WIRE_TOOL_NAME_LEN} characters"
        )));
    }
    if id.contains("__") {
        return Err(HubError::InvalidIdentifier(format!(
            "tool id '{id}' must not contain namespace separator '__'"
        )));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(HubError::InvalidIdentifier(format!(
            "tool id '{id}' must contain only [a-zA-Z0-9_-]"
        )));
    }
    Ok(())
}

/// Compute the wire name for a tool belonging to `provider_id`.
///
/// Built-in `nexus_bus` tools use bare names (`dm`, `post`, ...); every other provider uses
/// `<provider_id>__<tool_id>`.
pub fn wire_tool_name(provider_id: &str, tool_id: &str) -> Result<String, HubError> {
    validate_provider_id(provider_id)?;
    validate_tool_id(tool_id)?;
    let wire = if provider_id == BUILTIN_BUS_PROVIDER_ID && BARE_BUS_TOOLS.contains(&tool_id) {
        tool_id.to_string()
    } else {
        format!("{provider_id}__{tool_id}")
    };
    if wire.len() > MAX_WIRE_TOOL_NAME_LEN {
        return Err(HubError::InvalidIdentifier(format!(
            "wire tool name '{wire}' exceeds {MAX_WIRE_TOOL_NAME_LEN} chars"
        )));
    }
    Ok(wire)
}

/// Parsed destination of a wire tool name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutedTool {
    Local {
        provider_id: String,
        tool_id: String,
    },
    Remote {
        node_id: String,
        provider_id: String,
        tool_id: String,
    },
}

impl fmt::Display for RoutedTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RoutedTool::Local {
                provider_id,
                tool_id,
            } => write!(f, "{provider_id}__{tool_id}"),
            RoutedTool::Remote {
                node_id,
                provider_id,
                tool_id,
            } => write!(f, "{node_id}__{provider_id}__{tool_id}"),
        }
    }
}

/// Parse an inbound MCP `tools/call` name into a local or remote route.
///
/// Supports:
/// - Bare built-in `nexus_bus` names (`dm`, `post`, `reply`, ...)
/// - Local namespaced names (`<provider>__<tool>`, including `nexus_bus__dm` alias)
/// - Remote namespaced names (`<node>__<provider>__<tool>`)
pub fn parse_wire_tool_name(wire: &str) -> Result<RoutedTool, HubError> {
    let trimmed = wire.trim();
    if trimmed.is_empty() {
        return Err(HubError::UnknownTool(wire.to_string()));
    }
    if !trimmed.contains("__") {
        if BARE_BUS_TOOLS.contains(&trimmed) {
            return Ok(RoutedTool::Local {
                provider_id: BUILTIN_BUS_PROVIDER_ID.to_string(),
                tool_id: trimmed.to_string(),
            });
        }
        return Err(HubError::UnknownTool(wire.to_string()));
    }
    let parts: Vec<&str> = trimmed.split("__").collect();
    match parts.as_slice() {
        [provider_id, tool_id] => {
            validate_provider_id(provider_id)?;
            validate_tool_id(tool_id)?;
            Ok(RoutedTool::Local {
                provider_id: (*provider_id).to_string(),
                tool_id: (*tool_id).to_string(),
            })
        }
        [node_id, provider_id, tool_id] => {
            validate_provider_id(node_id)?;
            validate_provider_id(provider_id)?;
            validate_tool_id(tool_id)?;
            Ok(RoutedTool::Remote {
                node_id: (*node_id).to_string(),
                provider_id: (*provider_id).to_string(),
                tool_id: (*tool_id).to_string(),
            })
        }
        _ => Err(HubError::UnknownTool(wire.to_string())),
    }
}

/// Canonical SHA-256 hex digest over sorted-key JSON encoding of tool call arguments (T-976).
/// Ensures original-call policy evaluation binds an unambiguous digest independent of JSON key order.
pub fn canonical_arguments_digest(arguments: &Value) -> String {
    use sha2::{Digest, Sha256};

    fn write_canonical(val: &Value, out: &mut String) {
        match val {
            Value::Object(map) => {
                out.push('{');
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(k).unwrap_or_default());
                    out.push(':');
                    write_canonical(&map[*k], out);
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_canonical(item, out);
                }
                out.push(']');
            }
            other => {
                out.push_str(&serde_json::to_string(other).unwrap_or_default());
            }
        }
    }

    let mut canonical = String::new();
    write_canonical(arguments, &mut canonical);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// Neutral original-call admission request emitted by `McpHub` before provider dispatch (T-976).
/// Contains no secrets or internal credentials; `caller` is redacted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolAdmissionRequest {
    pub schema_version: u32,
    pub call_id: String,
    pub caller: VerifiedCaller,
    pub provider_id: String,
    pub tool_id: String,
    pub wire_name: String,
    pub original_arguments: Value,
    pub original_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_session_id: Option<String>,
}

/// Closed admission decision returned by an external Manager/proxy admission seam (T-976).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ToolAdmissionDecision {
    /// Continue original call through remaining Hub/provider checks (never bypasses grants).
    Pass,
    /// Refuse execution without invoking any provider.
    Deny {
        reason_code: String,
        message: String,
    },
    /// Operator approval required; synchronous MCP dispatch fails closed until approved.
    Ask {
        offer_id: String,
        reason_code: String,
    },
    /// Keep original tool identity, replace effective arguments (original digest remains bound).
    Rewrite { effective_arguments: Value },
    /// Reroute to an authorized target provider/tool (Hub MUST re-check target grants & focus).
    Reroute {
        target_provider_id: String,
        target_tool_id: String,
        effective_arguments: Value,
    },
}

/// Neutral pluggable admission seam on `McpHub` (T-976).
/// Core contains no policy rules; external Manager/proxy extensions implement this seam.
#[async_trait]
pub trait ToolAdmissionHook: Send + Sync {
    async fn evaluate(
        &self,
        request: ToolAdmissionRequest,
    ) -> Result<ToolAdmissionDecision, HubError>;
}

/// One tool registered into the Hub by an enabled Nexus plugin via `mcp.tools` (T-1923 Slice 2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRegisteredTool {
    pub plugin_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
    pub tool: ToolSpec,
}

/// Bridge from the first-party MCP Hub plugin to Nexus Core's `plugin.mcp.*` IPC
/// (`T-1866` Slice 8, `T-1923` Slice 2).
///
/// Architecture boundary:
/// - Nexus Core owns the `mcp.tools` extension point dispatch (`plugin.mcp.list_tools` /
///   `plugin.mcp.call_tool`) to enabled plugins.
/// - The MCP Hub plugin hosts the single MCP server per Nexus-owned process, exposes tools
///   registered by enabled plugins with their owning `pluginId` / `pluginDisplayName`, and
///   enforces Hub grants on every tool list and call.
#[async_trait]
pub trait PluginToolsBridge: Send + Sync {
    async fn list_granted_plugin_tools(
        &self,
        caller: &VerifiedCaller,
    ) -> Result<Vec<ToolSpec>, HubError>;

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<ToolCallOutcome, HubError>;

    /// Operator/control-plane catalog of all tools registered by enabled Nexus plugins, preserving
    /// owning `plugin_id` and `plugin_display_name` for `/providers` and `/grants/effective`.
    async fn list_all_plugin_tools_catalog(&self) -> Result<Vec<PluginRegisteredTool>, HubError> {
        Ok(Vec::new())
    }
}
