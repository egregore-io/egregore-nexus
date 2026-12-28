//! Restored read-only subset of historical Nexus Proxy contracts.
//! No launch, binding, lease, witness or turn-boundary mutation interfaces ship here.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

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
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProxyProtocol {
    #[serde(rename = "anthropic.messages")]
    AnthropicMessages,
    #[serde(rename = "openai.responses")]
    OpenaiResponses,
    #[serde(rename = "google.cloudcode")]
    GoogleCloudcode,
    #[serde(rename = "openai.chat")]
    OpenaiChat,
}

impl ProxyProtocol {
    /// Canonical dotted protocol string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic.messages",
            Self::OpenaiResponses => "openai.responses",
            Self::GoogleCloudcode => "google.cloudcode",
            Self::OpenaiChat => "openai.chat",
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
            "google.cloudcode" => Ok(Self::GoogleCloudcode),
            "openai.chat" => Ok(Self::OpenaiChat),
            other => Err(format!("unsupported proxy protocol: {other:?}")),
        }
    }
}

/// Closed Control v1 operations supported by Core and `@egregore/nexus-proxy`.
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
    #[serde(rename = "exchange.stop")]
    ExchangeStop,
}
impl ProxyControlOperation {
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
            Self::ExchangeStop => "exchange.stop",
        }
    }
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
            Self::ExchangeStop => "/nexus/v1/exchange.stop",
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
            "exchange.stop" => Ok(Self::ExchangeStop),
            _ => Err("unsupported control operation".into()),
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
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyErrorCode {
    ProxyNotInstalled,
    ProxyUnavailable,
}

impl ProxyErrorCode {
    /// Canonical snake_case error code string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ProxyNotInstalled => "proxy_not_installed",
            Self::ProxyUnavailable => "proxy_unavailable",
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
            "proxy_not_installed" => Ok(Self::ProxyNotInstalled),
            "proxy_unavailable" => Ok(Self::ProxyUnavailable),
            other => Err(format!("unsupported proxy error code: {other:?}")),
        }
    }
}

/// Read-only plugin discovery. No package installation, grant or process is created by this call.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyStatusRequest {
    pub plugin_id: String,
}

/// Redacted operator registration identity; private paths, endpoints and secrets are not public.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyRegistrationSummary {
    pub grant_id: String,
    pub manifest_sha256: String,
    pub package_version: String,
    pub interface_version: u32,
}

/// Authenticated health snapshot, not a grant to start a model request or a native turn.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyDiscoveryHealth {
    pub instance_id: String,
    pub protocols: Vec<ProxyProtocol>,
    pub interface_version: u32,
    #[typeshare(serialized_as = "number")]
    pub observed_at_ms: i64,
}

/// Sanitized discovery failure. The code is the canonical proxy error enum.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyDiscoveryError {
    pub code: ProxyErrorCode,
    pub message: String,
}

/// Discovery distinguishes absence, a refused/unavailable registration and verified current health.
/// Every use must recheck current authority; a status snapshot is not an execution capability.
#[typeshare(serialized_as = "ProxyPluginStatusWire")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "state",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ProxyPluginStatus {
    Absent {
        #[serde(deserialize_with = "deserialize_discovery_payload")]
        schema_version: u32,
        plugin_id: String,
        error: ProxyDiscoveryError,
    },
    Unavailable {
        #[serde(deserialize_with = "deserialize_discovery_payload")]
        schema_version: u32,
        plugin_id: String,
        error: ProxyDiscoveryError,
    },
    Ready {
        #[serde(deserialize_with = "deserialize_discovery_payload")]
        schema_version: u32,
        plugin_id: String,
        registration: ProxyRegistrationSummary,
        health: ProxyDiscoveryHealth,
    },
}

fn deserialize_discovery_payload<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u32, D::Error> {
    let version = u32::deserialize(deserializer)?;
    if version == 1 {
        Ok(version)
    } else {
        Err(serde::de::Error::custom(
            "unsupported proxy discovery schemaVersion",
        ))
    }
}

impl ProxyPluginStatus {
    pub fn absent(plugin_id: String) -> Self {
        Self::Absent { schema_version: 1, plugin_id, error: ProxyDiscoveryError {
            code: ProxyErrorCode::ProxyNotInstalled,
            message: "No Nexus Proxy registration is available. The separate @egregore/nexus-proxy plugin requires independently reviewed setup and registration wiring, which this reader does not ship.".into(),
        }}
    }

    pub fn unavailable(plugin_id: String, message: impl Into<String>) -> Self {
        Self::Unavailable {
            schema_version: 1,
            plugin_id,
            error: ProxyDiscoveryError {
                code: ProxyErrorCode::ProxyUnavailable,
                message: message.into(),
            },
        }
    }

    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }
}

/// Closed v1 plugin capabilities.
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProxyCapability {
    #[serde(rename = "model.proxy")]
    ModelProxy,
    #[serde(rename = "health")]
    Health,
    #[serde(rename = "egress.proxy")]
    EgressProxy,
    #[serde(rename = "usage.observe")]
    UsageObserve,
    #[serde(rename = "tool.admit")]
    ToolAdmit,
}

impl ProxyCapability {
    /// Canonical dotted capability identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelProxy => "model.proxy",
            Self::Health => "health",
            Self::EgressProxy => "egress.proxy",
            Self::UsageObserve => "usage.observe",
            Self::ToolAdmit => "tool.admit",
        }
    }
}

/// Closed operator request; unknown fields/versions refuse before effects.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegisterPlugin {
    pub schema_version: u32,
    pub kind: String,
    pub manifest_path: String,
    pub package_root: String,
    pub manifest_sha256: String,
    pub grant: Vec<ProxyCapability>,
    #[typeshare(serialized_as = "number")]
    pub expected_registry_revision: u64,
}
impl RegisterPlugin {
    pub fn validate(&self) -> Result<(), crate::ContractError> {
        let paths = [&self.manifest_path, &self.package_root];
        let unique_grants: std::collections::BTreeSet<ProxyCapability> =
            self.grant.iter().copied().collect();
        if self.schema_version != 1
            || self.kind != "plugin.register"
            || paths.iter().any(|path| {
                path.is_empty() || path.len() > 4096 || !std::path::Path::new(path).is_absolute()
            })
            || self.manifest_sha256.len() != 64
            || !self
                .manifest_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || self.expected_registry_revision >= 9_007_199_254_740_991
            || unique_grants.len() != self.grant.len()
            || !unique_grants.contains(&ProxyCapability::Health)
            || !unique_grants.contains(&ProxyCapability::ModelProxy)
        {
            return Err(crate::ContractError {
                code: crate::codes::INVALID_PARAMS,
                message: "invalid registration request".into(),
            });
        }
        Ok(())
    }
}

/// No key bytes or process authority are returned by registration.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginRegistration {
    pub schema_version: u32,
    pub kind: String,
    pub plugin_id: String,
    pub grant_id: String,
    pub manifest_sha256: String,
    pub package_root: String,
    pub manifest_path: String,
    pub package_version: String,
    pub interface_version: u32,
    #[typeshare(serialized_as = "number")]
    pub registry_revision: u64,
}

/// Immutable, secret-free binding captured by Core at launch/reuse/revive/restart (T-976).
/// Holds only opaque references (`account_ref` owned by an installed accounts provider plugin);
/// never stores credentials, tokens, or policy rules.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManagerBindingRef {
    pub schema_version: u32,
    pub agent_id: String,
    pub session_id: String,
    pub runtime_id: String,
    #[typeshare(serialized_as = "number")]
    pub launch_incarnation: u64,
    pub declaration_id: String,
    #[typeshare(serialized_as = "number")]
    pub declaration_revision: u64,
    pub declaration_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    pub required_capabilities: Vec<ProxyCapability>,
}

impl ManagerBindingRef {
    pub fn validate(&self) -> Result<(), crate::ContractError> {
        let non_empty = [
            self.agent_id.as_str(),
            self.session_id.as_str(),
            self.runtime_id.as_str(),
            self.declaration_id.as_str(),
        ];
        let digest_ok = self.declaration_digest.len() == 64
            && self
                .declaration_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        let account_ref_ok = self
            .account_ref
            .as_deref()
            .map(|r| !r.is_empty() && r.len() <= 256 && !r.chars().any(char::is_control))
            .unwrap_or(true);
        let unique_caps: std::collections::BTreeSet<ProxyCapability> =
            self.required_capabilities.iter().copied().collect();
        if self.schema_version != 1
            || non_empty
                .iter()
                .any(|s| s.is_empty() || s.len() > 256 || s.chars().any(char::is_control))
            || self.launch_incarnation == 0
            || self.declaration_revision == 0
            || !digest_ok
            || !account_ref_ok
            || unique_caps.len() != self.required_capabilities.len()
        {
            return Err(crate::ContractError {
                code: crate::codes::INVALID_PARAMS,
                message: "invalid manager binding ref".into(),
            });
        }
        Ok(())
    }
}

/// Phase of an authoritative native turn boundary reported by Core over Control v1 (T-976).
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnBoundaryPhase {
    Start,
    End,
}

/// Authoritative native turn-boundary notification sent from Core to the proxy extension.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnBoundaryEvent {
    pub schema_version: u32,
    pub binding_id: String,
    pub runtime_id: String,
    #[typeshare(serialized_as = "number")]
    pub incarnation: u64,
    pub turn_id: String,
    pub phase: TurnBoundaryPhase,
}

impl TurnBoundaryEvent {
    pub fn validate(&self) -> Result<(), crate::ContractError> {
        let non_empty = [
            self.binding_id.as_str(),
            self.runtime_id.as_str(),
            self.turn_id.as_str(),
        ];
        if self.schema_version != 1
            || non_empty
                .iter()
                .any(|s| s.is_empty() || s.len() > 256 || s.chars().any(char::is_control))
            || self.incarnation == 0
        {
            return Err(crate::ContractError {
                code: crate::codes::INVALID_PARAMS,
                message: "invalid turn boundary event".into(),
            });
        }
        Ok(())
    }
}
