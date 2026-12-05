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

/// Closed v1 harnesses supported by the Nexus proxy contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyHarness {
    Claude,
    Codex,
}

impl ProxyHarness {
    /// Canonical lowercase harness identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }

    /// Upstream protocol paired with this harness in v1.
    pub const fn protocol(self) -> ProxyProtocol {
        match self {
            Self::Claude => ProxyProtocol::AnthropicMessages,
            Self::Codex => ProxyProtocol::OpenaiResponses,
        }
    }

    /// Address-free route suffix paired with this harness in v1.
    pub const fn route_suffix(self) -> ProxyRouteSuffix {
        match self {
            Self::Claude => ProxyRouteSuffix::Claude,
            Self::Codex => ProxyRouteSuffix::CodexV1,
        }
    }
}

impl fmt::Display for ProxyHarness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyHarness {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            other => Err(format!("unsupported proxy harness: {other:?}")),
        }
    }
}

/// Closed v1 control operations in `schemas/v1/protocol.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProxyControlOperation {
    #[serde(rename = "health")]
    Health,
    #[serde(rename = "launch")]
    Launch,
    #[serde(rename = "renew")]
    Renew,
    #[serde(rename = "rebind")]
    Rebind,
    #[serde(rename = "retire")]
    Retire,
    #[serde(rename = "witness.next")]
    WitnessNext,
    #[serde(rename = "witness.ack")]
    WitnessAck,
    #[serde(rename = "turn.boundary")]
    TurnBoundary,
}

impl ProxyControlOperation {
    /// Canonical operation name used in `POST /nexus/v1/<operation>` and MAC preimages.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Health => "health",
            Self::Launch => "launch",
            Self::Renew => "renew",
            Self::Rebind => "rebind",
            Self::Retire => "retire",
            Self::WitnessNext => "witness.next",
            Self::WitnessAck => "witness.ack",
            Self::TurnBoundary => "turn.boundary",
        }
    }

    /// Canonical HTTP request path `/nexus/v1/<operation>`.
    pub const fn http_path(self) -> &'static str {
        match self {
            Self::Health => "/nexus/v1/health",
            Self::Launch => "/nexus/v1/launch",
            Self::Renew => "/nexus/v1/renew",
            Self::Rebind => "/nexus/v1/rebind",
            Self::Retire => "/nexus/v1/retire",
            Self::WitnessNext => "/nexus/v1/witness.next",
            Self::WitnessAck => "/nexus/v1/witness.ack",
            Self::TurnBoundary => "/nexus/v1/turn.boundary",
        }
    }
}

impl fmt::Display for ProxyControlOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyControlOperation {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "health" => Ok(Self::Health),
            "launch" => Ok(Self::Launch),
            "renew" => Ok(Self::Renew),
            "rebind" => Ok(Self::Rebind),
            "retire" => Ok(Self::Retire),
            "witness.next" => Ok(Self::WitnessNext),
            "witness.ack" => Ok(Self::WitnessAck),
            "turn.boundary" => Ok(Self::TurnBoundary),
            other => Err(format!("unsupported proxy control operation: {other:?}")),
        }
    }
}

/// Closed v1 wire refusal codes defined by `schemas/v1/protocol.json` (`$defs.refusalCode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyControlRefusalCode {
    ProxyProtocolInvalid,
    ProxyAuthFailed,
    ProxyControlExpired,
    ProxyReplay,
    ProxyCapacity,
    ProxyGrantUnknown,
    ProxyManifestChanged,
    ProxyInstanceChanged,
    ProxyEpochStale,
    ProxyBindingConflict,
    ProxyRouteUnknown,
    ProxyRouteRetired,
    ProxyRouteExpired,
    ProxyRouteUnenforceable,
    ProxyWitnessPending,
    ProxyUnavailable,
}

impl ProxyControlRefusalCode {
    /// Canonical snake_case refusal code string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ProxyProtocolInvalid => "proxy_protocol_invalid",
            Self::ProxyAuthFailed => "proxy_auth_failed",
            Self::ProxyControlExpired => "proxy_control_expired",
            Self::ProxyReplay => "proxy_replay",
            Self::ProxyCapacity => "proxy_capacity",
            Self::ProxyGrantUnknown => "proxy_grant_unknown",
            Self::ProxyManifestChanged => "proxy_manifest_changed",
            Self::ProxyInstanceChanged => "proxy_instance_changed",
            Self::ProxyEpochStale => "proxy_epoch_stale",
            Self::ProxyBindingConflict => "proxy_binding_conflict",
            Self::ProxyRouteUnknown => "proxy_route_unknown",
            Self::ProxyRouteRetired => "proxy_route_retired",
            Self::ProxyRouteExpired => "proxy_route_expired",
            Self::ProxyRouteUnenforceable => "proxy_route_unenforceable",
            Self::ProxyWitnessPending => "proxy_witness_pending",
            Self::ProxyUnavailable => "proxy_unavailable",
        }
    }

    /// Map a wire refusal code onto the canonical core admission error code.
    pub const fn to_proxy_error_code(self) -> ProxyErrorCode {
        match self {
            Self::ProxyRouteExpired | Self::ProxyControlExpired => {
                ProxyErrorCode::ProxyRouteExpired
            }
            Self::ProxyRouteUnenforceable
            | Self::ProxyGrantUnknown
            | Self::ProxyManifestChanged
            | Self::ProxyRouteRetired => ProxyErrorCode::ProxyRouteUnenforceable,
            Self::ProxyProtocolInvalid
            | Self::ProxyAuthFailed
            | Self::ProxyReplay
            | Self::ProxyCapacity
            | Self::ProxyInstanceChanged
            | Self::ProxyEpochStale
            | Self::ProxyBindingConflict
            | Self::ProxyRouteUnknown
            | Self::ProxyWitnessPending
            | Self::ProxyUnavailable => ProxyErrorCode::ProxyUnavailable,
        }
    }
}

impl fmt::Display for ProxyControlRefusalCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProxyControlRefusalCode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "proxy_protocol_invalid" => Ok(Self::ProxyProtocolInvalid),
            "proxy_auth_failed" => Ok(Self::ProxyAuthFailed),
            "proxy_control_expired" => Ok(Self::ProxyControlExpired),
            "proxy_replay" => Ok(Self::ProxyReplay),
            "proxy_capacity" => Ok(Self::ProxyCapacity),
            "proxy_grant_unknown" => Ok(Self::ProxyGrantUnknown),
            "proxy_manifest_changed" => Ok(Self::ProxyManifestChanged),
            "proxy_instance_changed" => Ok(Self::ProxyInstanceChanged),
            "proxy_epoch_stale" => Ok(Self::ProxyEpochStale),
            "proxy_binding_conflict" => Ok(Self::ProxyBindingConflict),
            "proxy_route_unknown" => Ok(Self::ProxyRouteUnknown),
            "proxy_route_retired" => Ok(Self::ProxyRouteRetired),
            "proxy_route_expired" => Ok(Self::ProxyRouteExpired),
            "proxy_route_unenforceable" => Ok(Self::ProxyRouteUnenforceable),
            "proxy_witness_pending" => Ok(Self::ProxyWitnessPending),
            "proxy_unavailable" => Ok(Self::ProxyUnavailable),
            other => Err(format!("unsupported proxy refusal code: {other:?}")),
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

/// Authoritative native turn-lifecycle phase emitted by core (`schemas/v1/protocol.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyTurnPhase {
    Started,
    Completed,
    Interrupted,
}

impl ProxyTurnPhase {
    /// Canonical snake_case turn phase string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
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
