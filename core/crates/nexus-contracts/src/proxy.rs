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
}

impl ProxyProtocol {
    /// Canonical dotted protocol string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic.messages",
            Self::OpenaiResponses => "openai.responses",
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
        #[serde(deserialize_with = "deserialize_discovery_v1")]
        schema_version: u32,
        plugin_id: String,
        error: ProxyDiscoveryError,
    },
    Unavailable {
        #[serde(deserialize_with = "deserialize_discovery_v1")]
        schema_version: u32,
        plugin_id: String,
        error: ProxyDiscoveryError,
    },
    Ready {
        #[serde(deserialize_with = "deserialize_discovery_v1")]
        schema_version: u32,
        plugin_id: String,
        registration: ProxyRegistrationSummary,
        health: ProxyDiscoveryHealth,
    },
}

fn deserialize_discovery_v1<'de, D: serde::Deserializer<'de>>(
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
}

impl ProxyCapability {
    /// Canonical dotted capability identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ModelProxy => "model.proxy",
            Self::Health => "health",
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
            || self.grant.len() != 2
            || !self.grant.contains(&ProxyCapability::Health)
            || !self.grant.contains(&ProxyCapability::ModelProxy)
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
