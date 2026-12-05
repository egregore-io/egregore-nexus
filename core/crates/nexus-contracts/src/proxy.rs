//! Wire-independent Nexus Proxy contracts (T-1010 Slice 1).
//!
//! Defines the closed v1 interface version, model protocols, address-free route suffixes,
//! canonical proxy error codes, turn boundary facts, and physical native birth witnesses.
//! Wire framing and HMAC envelopes are intentionally excluded from this slice.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::{AgentId, SessionId};

/// Closed plugin interface version supported by Nexus core.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum PluginInterfaceVersion {
    #[default]
    V1,
}

impl PluginInterfaceVersion {
    /// Numeric version number.
    pub const fn as_u32(self) -> u32 {
        match self {
            Self::V1 => 1,
        }
    }

    /// Canonical string identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1 => "v1",
        }
    }
}

impl fmt::Display for PluginInterfaceVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PluginInterfaceVersion {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "v1" | "1" => Ok(Self::V1),
            other => Err(format!("unsupported plugin interface version: {other:?}")),
        }
    }
}

/// Closed v1 upstream model-traffic protocols supported by the Nexus proxy contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProxyProtocol {
    #[serde(rename = "anthropic.messages")]
    AnthropicMessages,
    #[serde(rename = "openai.responses")]
    OpenaiResponses,
}

impl ProxyProtocol {
    /// Canonical dotted protocol string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic.messages",
            Self::OpenaiResponses => "openai.responses",
        }
    }

    /// Fixed address-free route suffix corresponding to this protocol.
    pub const fn default_route_suffix(self) -> ProxyRouteSuffix {
        match self {
            Self::AnthropicMessages => ProxyRouteSuffix::Claude,
            Self::OpenaiResponses => ProxyRouteSuffix::CodexV1,
        }
    }
}

impl fmt::Display for ProxyProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyProtocol {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "anthropic.messages" => Ok(Self::AnthropicMessages),
            "openai.responses" => Ok(Self::OpenaiResponses),
            other => Err(format!("unsupported proxy protocol: {other:?}")),
        }
    }
}

/// Closed v1 address-free route suffix returned in launch descriptors.
///
/// Contains no scheme, host, port, query, or arbitrary path segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProxyRouteSuffix {
    #[serde(rename = "claude")]
    Claude,
    #[serde(rename = "codex/v1")]
    CodexV1,
}

impl ProxyRouteSuffix {
    /// Canonical relative suffix appended after `/a/<token>/`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::CodexV1 => "codex/v1",
        }
    }

    /// The protocol paired with this fixed route suffix.
    pub const fn protocol(self) -> ProxyProtocol {
        match self {
            Self::Claude => ProxyProtocol::AnthropicMessages,
            Self::CodexV1 => ProxyProtocol::OpenaiResponses,
        }
    }

    /// Returns `true` iff `protocol` matches this route suffix.
    pub const fn matches_protocol(self, protocol: ProxyProtocol) -> bool {
        matches!(
            (self, protocol),
            (Self::Claude, ProxyProtocol::AnthropicMessages)
                | (Self::CodexV1, ProxyProtocol::OpenaiResponses)
        )
    }
}

impl fmt::Display for ProxyRouteSuffix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyRouteSuffix {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "claude" => Ok(Self::Claude),
            "codex/v1" => Ok(Self::CodexV1),
            other => Err(format!("unsupported proxy route suffix: {other:?}")),
        }
    }
}

/// Canonical proxy error codes surfaced by core and harness qualification seams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyErrorCode {
    ProxyUnavailable,
    ProxyRouteUnenforceable,
    ProxyRouteExpired,
}

impl ProxyErrorCode {
    /// Canonical snake_case error code string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ProxyUnavailable => "proxy_unavailable",
            Self::ProxyRouteUnenforceable => "proxy_route_unenforceable",
            Self::ProxyRouteExpired => "proxy_route_expired",
        }
    }
}

impl fmt::Display for ProxyErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyErrorCode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "proxy_unavailable" => Ok(Self::ProxyUnavailable),
            "proxy_route_unenforceable" => Ok(Self::ProxyRouteUnenforceable),
            "proxy_route_expired" => Ok(Self::ProxyRouteExpired),
            other => Err(format!("unsupported proxy error code: {other:?}")),
        }
    }
}

/// Authoritative native turn-lifecycle phase emitted by core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyTurnPhase {
    Started,
    Completed,
    Interrupted,
    Failed,
    Idle,
}

impl ProxyTurnPhase {
    /// Canonical snake_case turn phase string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
            Self::Idle => "idle",
        }
    }
}

impl fmt::Display for ProxyTurnPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyTurnPhase {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "started" => Ok(Self::Started),
            "completed" => Ok(Self::Completed),
            "interrupted" => Ok(Self::Interrupted),
            "failed" => Ok(Self::Failed),
            "idle" => Ok(Self::Idle),
            other => Err(format!("unsupported proxy turn phase: {other:?}")),
        }
    }
}

/// Exact runtime- and turn-scoped boundary event emitted by core.
///
/// A route token authenticates a runtime only and never implies turn identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyTurnBoundaryEvent {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    pub runtime_id: SessionId,
    pub incarnation: String,
    pub launch_generation: u64,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_thread_id: Option<String>,
    pub phase: ProxyTurnPhase,
}

impl ProxyTurnBoundaryEvent {
    /// Validate that every scoping identifier is non-empty and free of control characters.
    pub fn validate(&self) -> Result<(), String> {
        if !valid_non_empty_id(&self.agent_id.0) {
            return Err("proxy turn boundary agent_id must be non-empty".to_string());
        }
        if !valid_non_empty_id(&self.session_id.0) {
            return Err("proxy turn boundary session_id must be non-empty".to_string());
        }
        if !valid_non_empty_id(&self.runtime_id.0) {
            return Err("proxy turn boundary runtime_id must be non-empty".to_string());
        }
        if !valid_non_empty_id(&self.incarnation) {
            return Err("proxy turn boundary incarnation must be non-empty".to_string());
        }
        if self.launch_generation == 0 {
            return Err("proxy turn boundary launch_generation must be >= 1".to_string());
        }
        if !valid_non_empty_id(&self.turn_id) {
            return Err("proxy turn boundary turn_id must be non-empty".to_string());
        }
        if let Some(thread_id) = self.native_thread_id.as_deref() {
            if !valid_non_empty_id(thread_id) {
                return Err(
                    "proxy turn boundary native_thread_id must be non-empty when present"
                        .to_string(),
                );
            }
        }
        Ok(())
    }
}

/// Concrete physical process/runtime birth proof attached to a materialized route binding.
///
/// Rebinding an existing route after core restart/adoption requires matching EVERY field of this
/// witness — never weak PID-only or liveness heuristics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeBirthWitness {
    pub host_boot_id: String,
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pgid: Option<u32>,
    pub start_time_ticks: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_dev: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket_ino: Option<u64>,
    pub mux_verified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_native_thread_id: Option<String>,
    pub runtime_binding_epoch: u64,
}

impl NativeBirthWitness {
    /// Validate that the physical birth witness carries concrete non-zero OS birth identity.
    pub fn validate(&self) -> Result<(), String> {
        if self.host_boot_id.trim().is_empty()
            || self
                .host_boot_id
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(
                "native birth witness host_boot_id must be non-empty and free of whitespace/control chars"
                    .to_string(),
            );
        }
        if self.pid == 0 {
            return Err("native birth witness pid must be > 0".to_string());
        }
        if matches!(self.pgid, Some(0)) {
            return Err("native birth witness pgid must be > 0 when present".to_string());
        }
        if self.start_time_ticks == 0 {
            return Err("native birth witness start_time_ticks must be > 0".to_string());
        }
        if let Some(socket_path) = self.socket_path.as_deref() {
            if !valid_non_empty_id(socket_path) {
                return Err(
                    "native birth witness socket_path must be non-empty when present".to_string(),
                );
            }
        }
        if self.mux_verified
            && (self.socket_path.is_none()
                || self.socket_dev.is_none()
                || self.socket_ino.is_none())
        {
            return Err(
                "native birth witness with mux_verified=true requires socket_path, socket_dev, and socket_ino"
                    .to_string(),
            );
        }
        if let Some(thread_id) = self.exact_native_thread_id.as_deref() {
            if !valid_non_empty_id(thread_id) {
                return Err(
                    "native birth witness exact_native_thread_id must be non-empty when present"
                        .to_string(),
                );
            }
        }
        Ok(())
    }

    /// Strict full-tuple physical witness match required for same-instance rebind.
    pub fn matches_exact(&self, observed: &Self) -> bool {
        self.validate().is_ok() && observed.validate().is_ok() && self == observed
    }
}

fn valid_non_empty_id(value: &str) -> bool {
    !value.trim().is_empty() && !value.chars().any(char::is_control)
}
