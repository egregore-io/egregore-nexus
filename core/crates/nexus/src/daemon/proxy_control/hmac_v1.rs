//! Canonical Control v1 HMAC-SHA256 wire codec and strict JSON/schema validator
//! (`schemas/v1/protocol.json` & `docs/control-v1.md`).

use std::collections::{HashMap, HashSet};
use std::fmt;

use hmac::{Hmac, Mac};
use nexus_common::{sha256_hex, RedactedSecret};
use nexus_contracts::{
    PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode, ProxyHarness,
    ProxyProtocol, ProxyRouteSuffix, ProxyTurnPhase,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Authoritative SHA-256 of `schemas/v1/protocol.json`.
pub const CONTROL_PROTOCOL_SHA256: &str =
    "4fa53be896b3027452a905e94ccc32eba6c2cb0f19137bcca4d19aae83617b99";

/// HTTP header carrying the canonical unpadded base64url UTF-8 proof JSON.
pub const CONTROL_PROOF_HEADER: &str = "x-nexus-control-proof";

/// Maximum body size accepted by Control v1 (64 KiB).
pub const MAX_BODY_BYTES: usize = 65_536;

/// Maximum decoded proof JSON size accepted by Control v1 (8 KiB).
pub const MAX_PROOF_BYTES: usize = 8_192;

/// Maximum canonical unpadded base64url length for `MAX_PROOF_BYTES`.
pub const MAX_PROOF_HEADER_LEN: usize = (MAX_PROOF_BYTES * 4).div_ceil(3);

/// Maximum envelope lifetime (`expiresAtMs - issuedAtMs <= 30_000`).
pub const MAX_ENVELOPE_LIFETIME_MS: u64 = 30_000;

/// Maximum allowed future clock skew (`issuedAtMs <= nowMs + 5_000`).
pub const MAX_CLOCK_SKEW_MS: u64 = 5_000;

/// IEEE-754 safe integer upper bound (`2^53 - 1`).
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Default process-instance replay fence capacity.
pub const DEFAULT_REPLAY_FENCE_CAPACITY: usize = 2_048;

/// Maximum allowed process-instance replay fence capacity.
pub const MAX_REPLAY_FENCE_CAPACITY: usize = 4_096;

const MAX_JSON_DEPTH: usize = 64;
const MAX_JSON_NODES: usize = 65_536;
const ZERO_MAC_HEX: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Error returned by Control v1 parsing, signing, verification, and replay checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyControlError {
    pub code: ProxyControlRefusalCode,
    pub detail: String,
}

impl ProxyControlError {
    pub fn new(code: ProxyControlRefusalCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }

    pub fn protocol_invalid(detail: impl Into<String>) -> Self {
        Self::new(ProxyControlRefusalCode::ProxyProtocolInvalid, detail)
    }

    pub fn auth_failed(detail: impl Into<String>) -> Self {
        Self::new(ProxyControlRefusalCode::ProxyAuthFailed, detail)
    }

    pub fn expired(detail: impl Into<String>) -> Self {
        Self::new(ProxyControlRefusalCode::ProxyControlExpired, detail)
    }
}

impl fmt::Display for ProxyControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.detail)
    }
}

impl std::error::Error for ProxyControlError {}

/// Redacted 32-byte HMAC-SHA256 control key.
#[derive(Clone, PartialEq, Eq)]
pub struct ControlKey([u8; 32]);

impl ControlKey {
    /// Construct from an exact 32-byte key.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parse a 64-char hex control key (accepts lowercase/uppercase fixture or secret hex).
    pub fn from_hex(hex_str: &str) -> Result<Self, ProxyControlError> {
        let bytes = decode_hex_bytes(hex_str, 32, false).ok_or_else(|| {
            ProxyControlError::auth_failed("control key must be 32 bytes (64 hex chars)")
        })?;
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Ok(Self(key))
    }

    /// Construct from a [`RedactedSecret`] (expects 64 hex chars encoding 32 random bytes).
    pub fn from_redacted_secret(secret: &RedactedSecret) -> Result<Self, ProxyControlError> {
        Self::from_hex(secret.expose_secret())
    }

    /// Expose raw 32-byte key at the HMAC signing boundary.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for ControlKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for ControlKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Direction domain of a Control v1 message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ControlDirection {
    #[serde(rename = "core-to-plugin")]
    CoreToPlugin,
    #[serde(rename = "plugin-to-core")]
    PluginToCore,
}

impl ControlDirection {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CoreToPlugin => "core-to-plugin",
            Self::PluginToCore => "plugin-to-core",
        }
    }

    pub const fn domain(self) -> &'static str {
        match self {
            Self::CoreToPlugin => "nexus-proxy/control/v1/core-to-plugin",
            Self::PluginToCore => "nexus-proxy/control/v1/plugin-to-core",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, ProxyControlError> {
        match raw {
            "core-to-plugin" => Ok(Self::CoreToPlugin),
            "plugin-to-core" => Ok(Self::PluginToCore),
            _ => Err(ProxyControlError::protocol_invalid("invalid direction")),
        }
    }
}

/// Unsigned Control v1 proof fields supplied before computing `mac`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedControlProof {
    pub plugin_interface: PluginInterfaceVersion,
    pub direction: ControlDirection,
    pub grant_id: String,
    pub manifest_digest: String,
    pub request_id: String,
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub nonce: String,
    pub instance_id: Option<String>,
    pub core_epoch: u64,
    pub operation: ProxyControlOperation,
    pub status: Option<u16>,
    pub request_digest: Option<String>,
}

/// Signed Control v1 proof header payload (`$defs.proof`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlProof {
    pub plugin_interface: u32,
    pub direction: ControlDirection,
    pub grant_id: String,
    pub manifest_digest: String,
    pub request_id: String,
    pub issued_at_ms: u64,
    pub expires_at_ms: u64,
    pub nonce: String,
    pub instance_id: Option<String>,
    pub core_epoch: u64,
    pub operation: ProxyControlOperation,
    pub status: Option<u16>,
    pub request_digest: Option<String>,
    pub mac: String,
}

impl ControlProof {
    /// Validate `self` strictly against `schemas/v1/protocol.json` (`$defs.proof`).
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        if self.plugin_interface != 1 {
            return Err(ProxyControlError::protocol_invalid(
                "pluginInterface must be 1",
            ));
        }
        validate_opaque_id(&self.grant_id, "grantId")?;
        validate_digest(&self.manifest_digest, "manifestDigest")?;
        validate_opaque_id(&self.request_id, "requestId")?;
        validate_safe_integer(self.issued_at_ms, "issuedAtMs")?;
        validate_safe_integer(self.expires_at_ms, "expiresAtMs")?;
        if self.expires_at_ms <= self.issued_at_ms {
            return Err(ProxyControlError::protocol_invalid(
                "expiresAtMs must exceed issuedAtMs",
            ));
        }
        validate_opaque_id(&self.nonce, "nonce")?;
        validate_positive_safe_integer(self.core_epoch, "coreEpoch")?;
        validate_digest(&self.mac, "mac")?;

        match self.direction {
            ControlDirection::CoreToPlugin => {
                if self.status.is_some() {
                    return Err(ProxyControlError::protocol_invalid(
                        "core-to-plugin proof status must be null",
                    ));
                }
                if self.request_digest.is_some() {
                    return Err(ProxyControlError::protocol_invalid(
                        "core-to-plugin proof requestDigest must be null",
                    ));
                }
                match (&self.instance_id, self.operation) {
                    (None, ProxyControlOperation::Health) => {}
                    (Some(id), _) => validate_opaque_id(id, "instanceId")?,
                    (None, _) => {
                        return Err(ProxyControlError::protocol_invalid(
                            "instanceId may only be null for health requests",
                        ));
                    }
                }
            }
            ControlDirection::PluginToCore => {
                let Some(id) = self.instance_id.as_deref() else {
                    return Err(ProxyControlError::protocol_invalid(
                        "plugin-to-core proof requires instanceId",
                    ));
                };
                validate_opaque_id(id, "instanceId")?;
                let Some(status) = self.status else {
                    return Err(ProxyControlError::protocol_invalid(
                        "plugin-to-core proof requires status",
                    ));
                };
                if !(200..=599).contains(&status) {
                    return Err(ProxyControlError::protocol_invalid(
                        "plugin-to-core proof status must be 200..=599",
                    ));
                }
                let Some(digest) = self.request_digest.as_deref() else {
                    return Err(ProxyControlError::protocol_invalid(
                        "plugin-to-core proof requires requestDigest",
                    ));
                };
                validate_digest(digest, "requestDigest")?;
            }
        }
        Ok(())
    }

    /// Decode and validate a `ControlProof` from a strictly parsed `Value` (ensuring all 14
    /// required keys are explicitly present — including `"status": null` etc.).
    pub fn from_json_value(value: &Value) -> Result<Self, ProxyControlError> {
        let obj = require_object_exact_keys(
            value,
            &[
                "pluginInterface",
                "direction",
                "grantId",
                "manifestDigest",
                "requestId",
                "issuedAtMs",
                "expiresAtMs",
                "nonce",
                "instanceId",
                "coreEpoch",
                "operation",
                "status",
                "requestDigest",
                "mac",
            ],
            "proof",
        )?;
        let plugin_interface = require_u64_field(obj, "pluginInterface")?;
        if plugin_interface != 1 {
            return Err(ProxyControlError::protocol_invalid(
                "pluginInterface must be 1",
            ));
        }
        let direction = ControlDirection::parse(require_str_field(obj, "direction")?)?;
        let grant_id = require_str_field(obj, "grantId")?.to_string();
        let manifest_digest = require_str_field(obj, "manifestDigest")?.to_string();
        let request_id = require_str_field(obj, "requestId")?.to_string();
        let issued_at_ms = require_u64_field(obj, "issuedAtMs")?;
        let expires_at_ms = require_u64_field(obj, "expiresAtMs")?;
        let nonce = require_str_field(obj, "nonce")?.to_string();
        let instance_id = require_nullable_str_field(obj, "instanceId")?.map(str::to_string);
        let core_epoch = require_u64_field(obj, "coreEpoch")?;
        let operation: ProxyControlOperation = require_str_field(obj, "operation")?
            .parse()
            .map_err(|_| ProxyControlError::protocol_invalid("invalid operation"))?;
        let status = match obj.get("status") {
            Some(Value::Null) => None,
            Some(Value::Number(n)) => {
                let v = n
                    .as_u64()
                    .ok_or_else(|| ProxyControlError::protocol_invalid("invalid status"))?;
                let code = u16::try_from(v)
                    .map_err(|_| ProxyControlError::protocol_invalid("invalid status"))?;
                Some(code)
            }
            _ => return Err(ProxyControlError::protocol_invalid("invalid status")),
        };
        let request_digest = require_nullable_str_field(obj, "requestDigest")?.map(str::to_string);
        let mac = require_str_field(obj, "mac")?.to_string();

        let proof = Self {
            plugin_interface: 1,
            direction,
            grant_id,
            manifest_digest,
            request_id,
            issued_at_ms,
            expires_at_ms,
            nonce,
            instance_id,
            core_epoch,
            operation,
            status,
            request_digest,
            mac,
        };
        proof.validate()?;
        Ok(proof)
    }
}

/// Control endpoint descriptor (`$defs.controlEndpoint`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum ControlEndpoint {
    Http { host: String, port: u16 },
    Unix { path: String },
}

impl ControlEndpoint {
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        match self {
            Self::Http { host, port } => {
                if host != "127.0.0.1" || *port == 0 {
                    return Err(ProxyControlError::protocol_invalid(
                        "http controlEndpoint requires host 127.0.0.1 and port 1..=65535",
                    ));
                }
                Ok(())
            }
            Self::Unix { path } => {
                if path.is_empty()
                    || path.len() > 4096
                    || !path.starts_with('/')
                    || path.bytes().any(|b| b < 0x20 || b == 0x7f)
                {
                    return Err(ProxyControlError::protocol_invalid(
                        "unix controlEndpoint path must be an absolute path without control chars",
                    ));
                }
                Ok(())
            }
        }
    }
}

/// Model listener descriptor (`$defs.modelListener`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelListenerEndpoint {
    pub scheme: String,
    pub host: String,
    pub port: u16,
}

impl ModelListenerEndpoint {
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        if self.scheme != "http" || self.host != "127.0.0.1" || self.port == 0 {
            return Err(ProxyControlError::protocol_invalid(
                "modelListener requires http://127.0.0.1:<1..=65535>",
            ));
        }
        Ok(())
    }

    pub fn base_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port)
    }
}

/// Plugin manifest (`$defs.manifest`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlManifest {
    pub plugin_interface: u32,
    pub id: String,
    pub package: String,
    pub version: String,
    pub control_endpoint: ControlEndpoint,
    pub model_listener: ModelListenerEndpoint,
    pub capabilities: Vec<String>,
    pub protocols: Vec<ProxyProtocol>,
}

/// Closed launch/rebind binding object (`$defs.binding`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlBinding {
    pub binding_id: String,
    pub agent_id: String,
    pub session_id: String,
    pub runtime_id: String,
    pub incarnation: u64,
    pub launch_generation: u64,
    pub harness: ProxyHarness,
}

impl ControlBinding {
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        validate_opaque_id(&self.binding_id, "bindingId")?;
        validate_identifier(&self.agent_id, "agentId")?;
        validate_identifier(&self.session_id, "sessionId")?;
        validate_identifier(&self.runtime_id, "runtimeId")?;
        validate_positive_safe_integer(self.incarnation, "incarnation")?;
        validate_positive_safe_integer(self.launch_generation, "launchGeneration")?;
        Ok(())
    }
}

/// Closed protocol/routeSuffix descriptor (`$defs.descriptor`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlDescriptor {
    pub protocol: ProxyProtocol,
    pub route_suffix: ProxyRouteSuffix,
}

impl ControlDescriptor {
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        if !self.route_suffix.matches_protocol(self.protocol) {
            return Err(ProxyControlError::protocol_invalid(
                "descriptor protocol and routeSuffix do not match",
            ));
        }
        Ok(())
    }
}

/// First-request witness (`$defs.witness`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlWitness {
    pub witness_id: String,
    pub binding_id: String,
    pub native_instance_digest: String,
    pub request_id: String,
    pub payload_digest: String,
    pub observed_at_ms: u64,
}

impl ControlWitness {
    pub fn validate(&self) -> Result<(), ProxyControlError> {
        validate_opaque_id(&self.witness_id, "witnessId")?;
        validate_opaque_id(&self.binding_id, "bindingId")?;
        validate_digest(&self.native_instance_digest, "nativeInstanceDigest")?;
        validate_opaque_id(&self.request_id, "requestId")?;
        validate_digest(&self.payload_digest, "payloadDigest")?;
        validate_safe_integer(self.observed_at_ms, "observedAtMs")?;
        Ok(())
    }
}

/// Retirement reasons (`$defs.request.retire.properties.reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRetireReason {
    Exit,
    Crash,
    Replaced,
    Stopped,
    GrantRemoved,
}

impl ControlRetireReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exit => "exit",
            Self::Crash => "crash",
            Self::Replaced => "replaced",
            Self::Stopped => "stopped",
            Self::GrantRemoved => "grant_removed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthResponse {
    pub plugin_interface: u32,
    pub instance_id: String,
    pub protocols: Vec<ProxyProtocol>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchRequest {
    pub binding: ControlBinding,
    pub route_token: String,
    pub ownership_revision: u64,
    pub lease_expires_at_ms: u64,
    pub native_instance_digest: Option<String>,
    pub protocol: ProxyProtocol,
    pub route_suffix: ProxyRouteSuffix,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchAck {
    pub binding_id: String,
    pub instance_id: String,
    pub descriptor: ControlDescriptor,
    pub lease_expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenewRequest {
    pub binding_id: String,
    pub ownership_revision: u64,
    pub native_instance_digest: String,
    pub lease_expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenewAck {
    pub binding_id: String,
    pub lease_expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebindRequest {
    pub binding: ControlBinding,
    pub route_token: String,
    pub native_instance_digest: String,
    pub prior_core_epoch: u64,
    pub ownership_revision: u64,
    pub lease_expires_at_ms: u64,
    pub first_request_witness_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebindAck {
    pub binding_id: String,
    pub lease_expires_at_ms: u64,
    pub first_request_witness_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetireRequest {
    pub binding_id: String,
    pub ownership_revision: u64,
    pub reason: ControlRetireReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetireAck {
    pub binding_id: String,
    pub retired: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WitnessNextRequest {
    pub binding_id: String,
    pub after_witness_id: Option<String>,
    pub wait_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WitnessNextResponse {
    pub binding_id: String,
    pub witness: Option<ControlWitness>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WitnessAckRequest {
    pub binding_id: String,
    pub witness_id: String,
    pub ownership_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WitnessAckResponse {
    pub binding_id: String,
    pub witness_id: String,
    pub acknowledged: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnBoundaryRequest {
    pub binding_id: String,
    pub ownership_revision: u64,
    pub boundary_id: String,
    pub phase: ProxyTurnPhase,
    pub native_turn_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnBoundaryAck {
    pub boundary_id: String,
    pub accepted: bool,
}

/// Output of [`sign_control`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedControlMessage {
    pub proof: ControlProof,
    pub header: String,
    pub body: Vec<u8>,
    pub message_digest: String,
}

/// Trusted context supplied by the caller from durable grant/pending-request/ownership state.
///
/// NEVER copy fields from an incoming proof into [`ExpectedControlContext`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedControlContext {
    pub direction: ControlDirection,
    pub grant_id: String,
    pub manifest_digest: String,
    pub core_epoch: u64,
    pub instance_id: Option<String>,
    pub allow_health_discovery: bool,
    pub request_id: Option<String>,
    pub request_digest: Option<String>,
}

/// Output of [`verify_control`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedControlMessage {
    pub proof: ControlProof,
    pub payload: Value,
    pub message_digest: String,
}

/// Process-instance bounded replay fence. Refuses new requests when full rather than evicting
/// unexpired nonces, and refuses backward clock steps until wall time catches up to watermark.
#[derive(Debug, Clone)]
pub struct ControlReplayFence {
    entries: HashMap<(String, ControlDirection, String), u64>,
    watermark: u64,
    maximum: usize,
}

impl Default for ControlReplayFence {
    fn default() -> Self {
        Self::new(DEFAULT_REPLAY_FENCE_CAPACITY).expect("default capacity is valid")
    }
}

impl ControlReplayFence {
    pub fn new(maximum: usize) -> Result<Self, ProxyControlError> {
        if maximum == 0 || maximum > MAX_REPLAY_FENCE_CAPACITY {
            return Err(ProxyControlError::protocol_invalid(
                "replay fence capacity must be 1..=4096",
            ));
        }
        Ok(Self {
            entries: HashMap::new(),
            watermark: 0,
            maximum,
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    /// Consume `(grantId, direction, nonce)` at `now_ms`.
    pub fn consume(&mut self, proof: &ControlProof, now_ms: u64) -> Result<(), ProxyControlError> {
        validate_safe_integer(now_ms, "nowMs")?;
        if now_ms < self.watermark {
            return Err(ProxyControlError::expired(
                "clock stepped backward below replay watermark",
            ));
        }
        self.watermark = now_ms;
        self.entries.retain(|_, expiry| *expiry > now_ms);

        let key = (proof.grant_id.clone(), proof.direction, proof.nonce.clone());
        if self.entries.contains_key(&key) {
            return Err(ProxyControlError::new(
                ProxyControlRefusalCode::ProxyReplay,
                "control nonce already consumed",
            ));
        }
        if self.entries.len() >= self.maximum {
            return Err(ProxyControlError::new(
                ProxyControlRefusalCode::ProxyCapacity,
                "control replay fence is at capacity",
            ));
        }
        self.entries.insert(key, proof.expires_at_ms);
        Ok(())
    }
}

/// Extract the single `x-nexus-control-proof` header value, refusing missing or duplicate headers.
pub fn extract_single_control_header<'a, I>(headers: I) -> Result<&'a str, ProxyControlError>
where
    I: IntoIterator<Item = (&'a str, Result<&'a str, ()>)>,
{
    let mut found: Option<&'a str> = None;
    for (name, val) in headers {
        if name.eq_ignore_ascii_case(CONTROL_PROOF_HEADER) {
            if found.is_some() {
                return Err(ProxyControlError::protocol_invalid(
                    "multiple x-nexus-control-proof headers are forbidden",
                ));
            }
            let s = val.map_err(|()| {
                ProxyControlError::protocol_invalid(
                    "x-nexus-control-proof header must be valid ASCII/UTF-8",
                )
            })?;
            found = Some(s);
        }
    }
    found.ok_or_else(|| ProxyControlError::auth_failed("missing x-nexus-control-proof header"))
}

/// Extract the single `x-nexus-control-proof` header from a [`hyper::HeaderMap`].
pub fn extract_control_header_from_map(
    headers: &hyper::HeaderMap,
) -> Result<&str, ProxyControlError> {
    extract_single_control_header(
        headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().map_err(|_| ()))),
    )
}

/// Strict UTF-8 JSON parser matching `docs/control-v1.md` and `parseControlJson` in `control-auth.mjs`:
/// - Rejects invalid UTF-8 and leading UTF-8 BOM
/// - Rejects duplicate decoded object keys (including escaped duplicates)
/// - Rejects fractional, exponent, `-0`, leading-zero, and unsafe (`> 2^53-1`) integer lexemes
/// - Bounds nesting depth (`<= 64`) and node count (`<= 65_536`)
pub fn parse_control_json(input: &[u8], maximum: usize) -> Result<Value, ProxyControlError> {
    if maximum == 0 || maximum > MAX_BODY_BYTES || input.len() > maximum {
        return Err(ProxyControlError::protocol_invalid(
            "JSON payload exceeds byte limit",
        ));
    }
    if input.starts_with(&[0xEF, 0xBB, 0xBF]) {
        return Err(ProxyControlError::protocol_invalid(
            "leading UTF-8 BOM is forbidden",
        ));
    }
    let text = std::str::from_utf8(input)
        .map_err(|_| ProxyControlError::protocol_invalid("payload is not valid UTF-8"))?;
    if text.starts_with('\u{FEFF}') {
        return Err(ProxyControlError::protocol_invalid(
            "leading UTF-8 BOM is forbidden",
        ));
    }

    let mut parser = StrictJsonValidator {
        text,
        bytes: text.as_bytes(),
        offset: 0,
        nodes: 0,
    };
    parser.validate_root()?;

    serde_json::from_str::<Value>(text)
        .map_err(|_| ProxyControlError::protocol_invalid("malformed JSON payload"))
}

struct StrictJsonValidator<'a> {
    text: &'a str,
    bytes: &'a [u8],
    offset: usize,
    nodes: usize,
}

impl<'a> StrictJsonValidator<'a> {
    fn validate_root(&mut self) -> Result<(), ProxyControlError> {
        self.validate_value(0)?;
        self.skip_space();
        if self.offset != self.bytes.len() {
            return Err(ProxyControlError::protocol_invalid(
                "trailing bytes after JSON value",
            ));
        }
        Ok(())
    }

    fn skip_space(&mut self) {
        while self.offset < self.bytes.len() {
            match self.bytes[self.offset] {
                b' ' | b'\t' | b'\r' | b'\n' => self.offset += 1,
                _ => break,
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, ProxyControlError> {
        if self.bytes.get(self.offset) != Some(&b'"') {
            return Err(ProxyControlError::protocol_invalid("expected JSON string"));
        }
        let begin = self.offset;
        self.offset += 1;
        while self.offset < self.bytes.len() {
            let b = self.bytes[self.offset];
            if b == b'\\' {
                self.offset += 1;
                if self.offset >= self.bytes.len() {
                    return Err(ProxyControlError::protocol_invalid(
                        "unterminated string escape",
                    ));
                }
                let esc = self.bytes[self.offset];
                if esc == b'u' {
                    self.offset += 1;
                    // Advance 4 hex chars if present; serde_json validates exact hex & surrogates.
                    if self.offset + 4 > self.bytes.len() {
                        return Err(ProxyControlError::protocol_invalid(
                            "truncated unicode escape",
                        ));
                    }
                    self.offset += 4;
                } else {
                    self.offset += 1;
                }
                continue;
            }
            if b == b'"' {
                self.offset += 1;
                let slice = &self.text[begin..self.offset];
                return serde_json::from_str::<String>(slice).map_err(|_| {
                    ProxyControlError::protocol_invalid("invalid JSON string literal")
                });
            }
            if b < 0x20 {
                return Err(ProxyControlError::protocol_invalid(
                    "unescaped control character in JSON string",
                ));
            }
            // Advance one UTF-8 scalar or byte; non-ASCII bytes are valid UTF-8 since `text` is &str.
            self.offset += 1;
        }
        Err(ProxyControlError::protocol_invalid(
            "unterminated JSON string",
        ))
    }

    fn validate_value(&mut self, depth: usize) -> Result<(), ProxyControlError> {
        self.nodes += 1;
        if depth > MAX_JSON_DEPTH || self.nodes > MAX_JSON_NODES {
            return Err(ProxyControlError::protocol_invalid(
                "JSON depth or node limit exceeded",
            ));
        }
        self.skip_space();
        let Some(&b) = self.bytes.get(self.offset) else {
            return Err(ProxyControlError::protocol_invalid(
                "unexpected end of JSON",
            ));
        };
        match b {
            b'"' => {
                self.parse_string()?;
                Ok(())
            }
            b'{' => {
                self.offset += 1;
                self.skip_space();
                if self.bytes.get(self.offset) == Some(&b'}') {
                    self.offset += 1;
                    return Ok(());
                }
                let mut keys = HashSet::new();
                loop {
                    self.skip_space();
                    let key = self.parse_string()?;
                    if !keys.insert(key) {
                        return Err(ProxyControlError::protocol_invalid(
                            "duplicate decoded JSON object key",
                        ));
                    }
                    self.skip_space();
                    if self.bytes.get(self.offset) != Some(&b':') {
                        return Err(ProxyControlError::protocol_invalid(
                            "expected ':' after JSON key",
                        ));
                    }
                    self.offset += 1;
                    self.validate_value(depth + 1)?;
                    self.skip_space();
                    match self.bytes.get(self.offset) {
                        Some(&b'}') => {
                            self.offset += 1;
                            return Ok(());
                        }
                        Some(&b',') => {
                            self.offset += 1;
                        }
                        _ => {
                            return Err(ProxyControlError::protocol_invalid(
                                "expected ',' or '}' in JSON object",
                            ));
                        }
                    }
                }
            }
            b'[' => {
                self.offset += 1;
                self.skip_space();
                if self.bytes.get(self.offset) == Some(&b']') {
                    self.offset += 1;
                    return Ok(());
                }
                loop {
                    self.validate_value(depth + 1)?;
                    self.skip_space();
                    match self.bytes.get(self.offset) {
                        Some(&b']') => {
                            self.offset += 1;
                            return Ok(());
                        }
                        Some(&b',') => {
                            self.offset += 1;
                        }
                        _ => {
                            return Err(ProxyControlError::protocol_invalid(
                                "expected ',' or ']' in JSON array",
                            ));
                        }
                    }
                }
            }
            b't' => {
                if self.bytes[self.offset..].starts_with(b"true") {
                    self.offset += 4;
                    Ok(())
                } else {
                    Err(ProxyControlError::protocol_invalid("invalid JSON token"))
                }
            }
            b'f' => {
                if self.bytes[self.offset..].starts_with(b"false") {
                    self.offset += 5;
                    Ok(())
                } else {
                    Err(ProxyControlError::protocol_invalid("invalid JSON token"))
                }
            }
            b'n' => {
                if self.bytes[self.offset..].starts_with(b"null") {
                    self.offset += 4;
                    Ok(())
                } else {
                    Err(ProxyControlError::protocol_invalid("invalid JSON token"))
                }
            }
            b'-' | b'0'..=b'9' => self.validate_integer_lexeme(),
            _ => Err(ProxyControlError::protocol_invalid("invalid JSON value")),
        }
    }

    fn validate_integer_lexeme(&mut self) -> Result<(), ProxyControlError> {
        let begin = self.offset;
        if self.bytes.get(self.offset) == Some(&b'-') {
            self.offset += 1;
        }
        match self.bytes.get(self.offset) {
            Some(b'0') => {
                self.offset += 1;
                if matches!(self.bytes.get(self.offset), Some(b'0'..=b'9')) {
                    return Err(ProxyControlError::protocol_invalid(
                        "leading zero in integer lexeme",
                    ));
                }
            }
            Some(b'1'..=b'9') => {
                self.offset += 1;
                while matches!(self.bytes.get(self.offset), Some(b'0'..=b'9')) {
                    self.offset += 1;
                }
            }
            _ => {
                return Err(ProxyControlError::protocol_invalid(
                    "invalid integer lexeme",
                ));
            }
        }
        if matches!(self.bytes.get(self.offset), Some(b'.' | b'e' | b'E')) {
            return Err(ProxyControlError::protocol_invalid(
                "fractional or exponent numeric lexeme is forbidden",
            ));
        }
        let lexeme = &self.text[begin..self.offset];
        if lexeme == "-0" {
            return Err(ProxyControlError::protocol_invalid(
                "negative zero numeric lexeme is forbidden",
            ));
        }
        let parsed = lexeme.parse::<i64>().map_err(|_| {
            ProxyControlError::protocol_invalid("integer exceeds safe integer range")
        })?;
        if parsed.unsigned_abs() > MAX_SAFE_INTEGER {
            return Err(ProxyControlError::protocol_invalid(
                "integer exceeds safe integer range (2^53 - 1)",
            ));
        }
        Ok(())
    }
}

/// Encode bytes as canonical unpadded base64url.
pub fn encode_base64url_unpadded(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let mut i = 0;
    while i + 3 <= input.len() {
        let n = ((input[i] as u32) << 16) | ((input[i + 1] as u32) << 8) | (input[i + 2] as u32);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push(ALPHABET[(n & 0x3f) as usize] as char);
        i += 3;
    }
    let rem = input.len() - i;
    if rem == 1 {
        let n = (input[i] as u32) << 16;
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
    } else if rem == 2 {
        let n = ((input[i] as u32) << 16) | ((input[i + 1] as u32) << 8);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
    }
    out
}

/// Decode canonical unpadded base64url, rejecting padding, whitespace, invalid chars, and
/// non-zero unused trailing bits.
pub fn decode_base64url_unpadded(
    encoded: &str,
    max_decoded_bytes: usize,
) -> Result<Vec<u8>, ProxyControlError> {
    if encoded.is_empty()
        || encoded.len() > (max_decoded_bytes * 4).div_ceil(3)
        || encoded.len() % 4 == 1
    {
        return Err(ProxyControlError::protocol_invalid(
            "invalid base64url header length",
        ));
    }
    let bytes = encoded.as_bytes();
    let mut vals = Vec::with_capacity(bytes.len());
    for &b in bytes {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => {
                return Err(ProxyControlError::protocol_invalid(
                    "non-base64url character or padding in header",
                ));
            }
        };
        vals.push(v);
    }

    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    let full_quads = (vals.len() / 4) * 4;
    let mut i = 0;
    while i < full_quads {
        let n = ((vals[i] as u32) << 18)
            | ((vals[i + 1] as u32) << 12)
            | ((vals[i + 2] as u32) << 6)
            | (vals[i + 3] as u32);
        out.push((n >> 16) as u8);
        out.push(((n >> 8) & 0xff) as u8);
        out.push((n & 0xff) as u8);
        i += 4;
    }

    let rem = vals.len() - full_quads;
    if rem == 2 {
        if (vals[i + 1] & 0x0f) != 0 {
            return Err(ProxyControlError::protocol_invalid(
                "noncanonical base64url trailing bits",
            ));
        }
        let n = ((vals[i] as u32) << 18) | ((vals[i + 1] as u32) << 12);
        out.push((n >> 16) as u8);
    } else if rem == 3 {
        if (vals[i + 2] & 0x03) != 0 {
            return Err(ProxyControlError::protocol_invalid(
                "noncanonical base64url trailing bits",
            ));
        }
        let n =
            ((vals[i] as u32) << 18) | ((vals[i + 1] as u32) << 12) | ((vals[i + 2] as u32) << 6);
        out.push((n >> 16) as u8);
        out.push(((n >> 8) & 0xff) as u8);
    }

    if out.len() > max_decoded_bytes {
        return Err(ProxyControlError::protocol_invalid(
            "decoded proof exceeds 8192 bytes",
        ));
    }
    Ok(out)
}

/// Encode a validated [`ControlProof`] into the canonical `x-nexus-control-proof` header string.
pub fn encode_control_header(proof: &ControlProof) -> Result<String, ProxyControlError> {
    proof.validate()?;
    let json = serde_json::to_vec(proof)
        .map_err(|_| ProxyControlError::protocol_invalid("failed serializing proof"))?;
    if json.len() > MAX_PROOF_BYTES {
        return Err(ProxyControlError::protocol_invalid(
            "proof JSON exceeds 8192 bytes",
        ));
    }
    Ok(encode_base64url_unpadded(&json))
}

/// Decode and strictly validate an `x-nexus-control-proof` header value.
pub fn decode_control_header(header: &str) -> Result<ControlProof, ProxyControlError> {
    let raw = decode_base64url_unpadded(header, MAX_PROOF_BYTES)?;
    let value = parse_control_json(&raw, MAX_PROOF_BYTES)?;
    ControlProof::from_json_value(&value)
}

/// Compute the exact concatenated LPu32BE UTF-8 signing preimage (`docs/control-v1.md`).
pub fn control_signing_bytes(
    proof: &ControlProof,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<Vec<u8>, ProxyControlError> {
    proof.validate()?;
    let expected_path = proof.operation.http_path();
    if method != "POST" || path != expected_path {
        return Err(ProxyControlError::protocol_invalid(
            "HTTP method or path does not match Control v1 operation",
        ));
    }
    if body.len() > MAX_BODY_BYTES {
        return Err(ProxyControlError::protocol_invalid(
            "control body exceeds 65536 bytes",
        ));
    }

    let plugin_interface = proof.plugin_interface.to_string();
    let issued_at = proof.issued_at_ms.to_string();
    let expires_at = proof.expires_at_ms.to_string();
    let core_epoch = proof.core_epoch.to_string();
    let status = proof.status.map(|s| s.to_string()).unwrap_or_default();
    let body_digest = sha256_hex(body);

    let fields: [&str; 16] = [
        proof.direction.domain(),
        &plugin_interface,
        &proof.grant_id,
        &proof.manifest_digest,
        &proof.request_id,
        &issued_at,
        &expires_at,
        &proof.nonce,
        proof.instance_id.as_deref().unwrap_or(""),
        &core_epoch,
        proof.operation.as_str(),
        method,
        path,
        &status,
        proof.request_digest.as_deref().unwrap_or(""),
        &body_digest,
    ];

    let total_len: usize = fields.iter().map(|f| 4 + f.len()).sum();
    let mut out = Vec::with_capacity(total_len);
    for field in fields {
        let len = u32::try_from(field.len())
            .map_err(|_| ProxyControlError::protocol_invalid("signing field too large"))?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(field.as_bytes());
    }
    Ok(out)
}

/// Sign a Control v1 request or reply over the original body bytes.
pub fn sign_control(
    unsigned: UnsignedControlProof,
    method: &str,
    path: &str,
    body: &[u8],
    key: &ControlKey,
) -> Result<SignedControlMessage, ProxyControlError> {
    let mut proof = ControlProof {
        plugin_interface: unsigned.plugin_interface.as_u32(),
        direction: unsigned.direction,
        grant_id: unsigned.grant_id,
        manifest_digest: unsigned.manifest_digest,
        request_id: unsigned.request_id,
        issued_at_ms: unsigned.issued_at_ms,
        expires_at_ms: unsigned.expires_at_ms,
        nonce: unsigned.nonce,
        instance_id: unsigned.instance_id,
        core_epoch: unsigned.core_epoch,
        operation: unsigned.operation,
        status: unsigned.status,
        request_digest: unsigned.request_digest,
        mac: ZERO_MAC_HEX.to_string(),
    };
    let signing_bytes = control_signing_bytes(&proof, method, path, body)?;
    let _ = validate_control_payload(&proof, body)?;

    let mut mac = HmacSha256::new_from_slice(key.as_bytes())
        .map_err(|_| ProxyControlError::auth_failed("invalid HMAC key"))?;
    mac.update(&signing_bytes);
    let tag = mac.finalize().into_bytes();
    proof.mac = encode_hex_lower(&tag);

    let header = encode_control_header(&proof)?;
    let message_digest = sha256_hex(&signing_bytes);
    Ok(SignedControlMessage {
        proof,
        header,
        body: body.to_vec(),
        message_digest,
    })
}

/// Verify an incoming Control v1 request or reply using constant-time MAC check, trusted context
/// binding, freshness checks, strict payload JSON/schema validation, and bounded replay fence.
pub fn verify_control(
    header: &str,
    method: &str,
    path: &str,
    status: Option<u16>,
    body: &[u8],
    key: &ControlKey,
    expected: &ExpectedControlContext,
    now_ms: u64,
    replay_fence: &mut ControlReplayFence,
) -> Result<VerifiedControlMessage, ProxyControlError> {
    let proof = decode_control_header(header)?;
    if body.len() > MAX_BODY_BYTES {
        return Err(ProxyControlError::protocol_invalid(
            "control body exceeds 65536 bytes",
        ));
    }
    let signing_bytes = control_signing_bytes(&proof, method, path, body)?;

    let expected_mac_bytes = decode_hex_bytes(&proof.mac, 32, true)
        .ok_or_else(|| ProxyControlError::protocol_invalid("invalid proof mac hex"))?;
    let mut mac = HmacSha256::new_from_slice(key.as_bytes())
        .map_err(|_| ProxyControlError::auth_failed("invalid HMAC key"))?;
    mac.update(&signing_bytes);
    mac.verify_slice(&expected_mac_bytes)
        .map_err(|_| ProxyControlError::auth_failed("control HMAC verification failed"))?;

    validate_expected_context(expected)?;
    if proof.direction != expected.direction
        || proof.grant_id != expected.grant_id
        || proof.manifest_digest != expected.manifest_digest
        || proof.core_epoch != expected.core_epoch
        || proof.request_digest != expected.request_digest
        || proof.status != status
    {
        return Err(ProxyControlError::auth_failed(
            "control proof does not match trusted expected context",
        ));
    }
    if proof.direction == ControlDirection::PluginToCore
        && expected.request_id.as_deref() != Some(proof.request_id.as_str())
    {
        return Err(ProxyControlError::auth_failed(
            "control reply requestId does not match pending request",
        ));
    }

    match (&expected.instance_id, &proof.instance_id) {
        (None, Some(_)) if proof.operation == ProxyControlOperation::Health => {
            if proof.direction == ControlDirection::CoreToPlugin {
                return Err(ProxyControlError::auth_failed(
                    "initial health request must carry null instanceId when expected instanceId is null",
                ));
            }
        }
        (None, _) => {
            if proof.operation != ProxyControlOperation::Health {
                return Err(ProxyControlError::auth_failed(
                    "null expected instanceId is only permitted for health exchange",
                ));
            }
        }
        (Some(expected_id), Some(actual_id)) if expected_id == actual_id => {}
        (Some(expected_id), None)
            if is_valid_opaque_id(expected_id)
                && expected.allow_health_discovery
                && expected.direction == ControlDirection::CoreToPlugin
                && proof.operation == ProxyControlOperation::Health => {}
        _ => {
            return Err(ProxyControlError::auth_failed(
                "control instanceId does not match trusted context",
            ));
        }
    }

    validate_safe_integer(now_ms, "nowMs")?;
    if proof.issued_at_ms > now_ms.saturating_add(MAX_CLOCK_SKEW_MS)
        || proof.expires_at_ms <= now_ms
        || proof.expires_at_ms.saturating_sub(proof.issued_at_ms) > MAX_ENVELOPE_LIFETIME_MS
    {
        return Err(ProxyControlError::expired(
            "control proof envelope is expired or outside skew/lifetime bounds",
        ));
    }

    let payload = validate_control_payload(&proof, body)?;
    replay_fence.consume(&proof, now_ms)?;

    Ok(VerifiedControlMessage {
        proof,
        payload,
        message_digest: sha256_hex(&signing_bytes),
    })
}

fn validate_expected_context(expected: &ExpectedControlContext) -> Result<(), ProxyControlError> {
    validate_opaque_id(&expected.grant_id, "expected.grantId")?;
    validate_digest(&expected.manifest_digest, "expected.manifestDigest")?;
    validate_positive_safe_integer(expected.core_epoch, "expected.coreEpoch")?;
    if let Some(id) = expected.instance_id.as_deref() {
        validate_opaque_id(id, "expected.instanceId")?;
    }
    if expected.direction == ControlDirection::PluginToCore {
        let req_id = expected.request_id.as_deref().ok_or_else(|| {
            ProxyControlError::protocol_invalid("expected.requestId required for plugin-to-core")
        })?;
        validate_opaque_id(req_id, "expected.requestId")?;
        let req_digest = expected.request_digest.as_deref().ok_or_else(|| {
            ProxyControlError::protocol_invalid(
                "expected.requestDigest required for plugin-to-core",
            )
        })?;
        validate_digest(req_digest, "expected.requestDigest")?;
    }
    Ok(())
}

/// Strictly parse and validate a Control v1 request or response JSON payload against
/// `schemas/v1/protocol.json`.
pub fn validate_control_payload(
    proof: &ControlProof,
    body: &[u8],
) -> Result<Value, ProxyControlError> {
    let value = parse_control_json(body, MAX_BODY_BYTES)?;
    match proof.direction {
        ControlDirection::CoreToPlugin => validate_request_payload(proof.operation, &value)?,
        ControlDirection::PluginToCore => {
            let status = proof
                .status
                .ok_or_else(|| ProxyControlError::protocol_invalid("reply proof missing status"))?;
            if (300..400).contains(&status) {
                return Err(ProxyControlError::protocol_invalid(
                    "HTTP 3xx redirects are forbidden on control v1",
                ));
            }
            let is_refusal = parse_refusal_code(&value).is_ok();
            if status >= 400 {
                if !is_refusal {
                    return Err(ProxyControlError::protocol_invalid(
                        "4xx/5xx control reply must be a closed refusal payload",
                    ));
                }
            } else {
                if is_refusal {
                    return Err(ProxyControlError::protocol_invalid(
                        "2xx control reply cannot carry a refusal payload",
                    ));
                }
                validate_response_success_payload(proof.operation, &value)?;
            }
        }
    }
    Ok(value)
}

/// Parse a closed refusal payload `{"error": {"code": "<refusalCode>"}}`.
pub fn parse_refusal_code(value: &Value) -> Result<ProxyControlRefusalCode, ProxyControlError> {
    let obj = require_object_exact_keys(value, &["error"], "refusal")?;
    let err_obj = require_object_exact_keys(
        obj.get("error").expect("checked"),
        &["code"],
        "refusal.error",
    )?;
    let code_str = require_str_field(err_obj, "code")?;
    code_str
        .parse()
        .map_err(|_| ProxyControlError::protocol_invalid("unknown refusal code"))
}

fn validate_request_payload(
    op: ProxyControlOperation,
    value: &Value,
) -> Result<(), ProxyControlError> {
    match op {
        ProxyControlOperation::Health => {
            require_object_exact_keys(value, &[], "request.health")?;
        }
        ProxyControlOperation::Launch => {
            let obj = require_object_exact_keys(
                value,
                &[
                    "binding",
                    "routeToken",
                    "ownershipRevision",
                    "leaseExpiresAtMs",
                    "nativeInstanceDigest",
                    "protocol",
                    "routeSuffix",
                ],
                "request.launch",
            )?;
            let binding = validate_binding_value(obj.get("binding").expect("checked"))?;
            validate_digest(require_str_field(obj, "routeToken")?, "routeToken")?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
            if !matches!(obj.get("nativeInstanceDigest"), Some(Value::Null)) {
                return Err(ProxyControlError::protocol_invalid(
                    "request.launch.nativeInstanceDigest must be null",
                ));
            }
            let protocol: ProxyProtocol = require_str_field(obj, "protocol")?
                .parse()
                .map_err(|_| ProxyControlError::protocol_invalid("invalid protocol"))?;
            let route_suffix: ProxyRouteSuffix = require_str_field(obj, "routeSuffix")?
                .parse()
                .map_err(|_| ProxyControlError::protocol_invalid("invalid routeSuffix"))?;
            if binding.harness.protocol() != protocol
                || binding.harness.route_suffix() != route_suffix
            {
                return Err(ProxyControlError::protocol_invalid(
                    "launch binding harness must match protocol and routeSuffix",
                ));
            }
        }
        ProxyControlOperation::Renew => {
            let obj = require_object_exact_keys(
                value,
                &[
                    "bindingId",
                    "ownershipRevision",
                    "nativeInstanceDigest",
                    "leaseExpiresAtMs",
                ],
                "request.renew",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
            validate_digest(
                require_str_field(obj, "nativeInstanceDigest")?,
                "nativeInstanceDigest",
            )?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
        }
        ProxyControlOperation::Rebind => {
            let obj = require_object_exact_keys(
                value,
                &[
                    "binding",
                    "routeToken",
                    "nativeInstanceDigest",
                    "priorCoreEpoch",
                    "ownershipRevision",
                    "leaseExpiresAtMs",
                    "firstRequestWitnessId",
                ],
                "request.rebind",
            )?;
            validate_binding_value(obj.get("binding").expect("checked"))?;
            validate_digest(require_str_field(obj, "routeToken")?, "routeToken")?;
            validate_digest(
                require_str_field(obj, "nativeInstanceDigest")?,
                "nativeInstanceDigest",
            )?;
            validate_positive_safe_integer(
                require_u64_field(obj, "priorCoreEpoch")?,
                "priorCoreEpoch",
            )?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
            if let Some(id) = require_nullable_str_field(obj, "firstRequestWitnessId")? {
                validate_opaque_id(id, "firstRequestWitnessId")?;
            }
        }
        ProxyControlOperation::Retire => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "ownershipRevision", "reason"],
                "request.retire",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
            let reason = require_str_field(obj, "reason")?;
            if !matches!(
                reason,
                "exit" | "crash" | "replaced" | "stopped" | "grant_removed"
            ) {
                return Err(ProxyControlError::protocol_invalid("invalid retire reason"));
            }
        }
        ProxyControlOperation::WitnessNext => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "afterWitnessId", "waitMs"],
                "request.witness.next",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            if let Some(id) = require_nullable_str_field(obj, "afterWitnessId")? {
                validate_opaque_id(id, "afterWitnessId")?;
            }
            let wait_ms = require_u64_field(obj, "waitMs")?;
            if wait_ms > 5_000 {
                return Err(ProxyControlError::protocol_invalid(
                    "waitMs must be 0..=5000",
                ));
            }
        }
        ProxyControlOperation::WitnessAck => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "witnessId", "ownershipRevision"],
                "request.witness.ack",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_opaque_id(require_str_field(obj, "witnessId")?, "witnessId")?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
        }
        ProxyControlOperation::TurnBoundary => {
            let obj = require_object_exact_keys(
                value,
                &[
                    "bindingId",
                    "ownershipRevision",
                    "boundaryId",
                    "phase",
                    "nativeTurnId",
                ],
                "request.turn.boundary",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_positive_safe_integer(
                require_u64_field(obj, "ownershipRevision")?,
                "ownershipRevision",
            )?;
            validate_opaque_id(require_str_field(obj, "boundaryId")?, "boundaryId")?;
            let phase = require_str_field(obj, "phase")?;
            if !matches!(phase, "started" | "completed" | "interrupted") {
                return Err(ProxyControlError::protocol_invalid(
                    "invalid turn.boundary phase",
                ));
            }
            if let Some(turn_id) = require_nullable_str_field(obj, "nativeTurnId")? {
                validate_identifier(turn_id, "nativeTurnId")?;
            }
        }
    }
    Ok(())
}

fn validate_response_success_payload(
    op: ProxyControlOperation,
    value: &Value,
) -> Result<(), ProxyControlError> {
    match op {
        ProxyControlOperation::Health => {
            let obj = require_object_exact_keys(
                value,
                &["pluginInterface", "instanceId", "protocols"],
                "response.health",
            )?;
            if require_u64_field(obj, "pluginInterface")? != 1 {
                return Err(ProxyControlError::protocol_invalid(
                    "response.health.pluginInterface must be 1",
                ));
            }
            validate_opaque_id(require_str_field(obj, "instanceId")?, "instanceId")?;
            let protocols = obj
                .get("protocols")
                .and_then(Value::as_array)
                .ok_or_else(|| ProxyControlError::protocol_invalid("protocols must be an array"))?;
            if protocols.is_empty() || protocols.len() > 2 {
                return Err(ProxyControlError::protocol_invalid(
                    "protocols must contain 1 or 2 items",
                ));
            }
            let mut seen = HashSet::new();
            for item in protocols {
                let raw = item.as_str().ok_or_else(|| {
                    ProxyControlError::protocol_invalid("protocol must be string")
                })?;
                let proto: ProxyProtocol = raw
                    .parse()
                    .map_err(|_| ProxyControlError::protocol_invalid("invalid protocol"))?;
                if !seen.insert(proto) {
                    return Err(ProxyControlError::protocol_invalid(
                        "protocols must be unique",
                    ));
                }
            }
        }
        ProxyControlOperation::Launch => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "instanceId", "descriptor", "leaseExpiresAtMs"],
                "response.launch",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_opaque_id(require_str_field(obj, "instanceId")?, "instanceId")?;
            validate_descriptor_value(obj.get("descriptor").expect("checked"))?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
        }
        ProxyControlOperation::Renew => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "leaseExpiresAtMs"],
                "response.renew",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
        }
        ProxyControlOperation::Rebind => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "leaseExpiresAtMs", "firstRequestWitnessId"],
                "response.rebind",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_safe_integer(
                require_u64_field(obj, "leaseExpiresAtMs")?,
                "leaseExpiresAtMs",
            )?;
            if let Some(id) = require_nullable_str_field(obj, "firstRequestWitnessId")? {
                validate_opaque_id(id, "firstRequestWitnessId")?;
            }
        }
        ProxyControlOperation::Retire => {
            let obj =
                require_object_exact_keys(value, &["bindingId", "retired"], "response.retire")?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            if obj.get("retired") != Some(&Value::Bool(true)) {
                return Err(ProxyControlError::protocol_invalid(
                    "response.retire.retired must be true",
                ));
            }
        }
        ProxyControlOperation::WitnessNext => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "witness"],
                "response.witness.next",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            match obj.get("witness") {
                Some(Value::Null) => {}
                Some(w) => {
                    validate_witness_value(w)?;
                }
                None => unreachable!(),
            }
        }
        ProxyControlOperation::WitnessAck => {
            let obj = require_object_exact_keys(
                value,
                &["bindingId", "witnessId", "acknowledged"],
                "response.witness.ack",
            )?;
            validate_opaque_id(require_str_field(obj, "bindingId")?, "bindingId")?;
            validate_opaque_id(require_str_field(obj, "witnessId")?, "witnessId")?;
            if obj.get("acknowledged") != Some(&Value::Bool(true)) {
                return Err(ProxyControlError::protocol_invalid(
                    "response.witness.ack.acknowledged must be true",
                ));
            }
        }
        ProxyControlOperation::TurnBoundary => {
            let obj = require_object_exact_keys(
                value,
                &["boundaryId", "accepted"],
                "response.turn.boundary",
            )?;
            validate_opaque_id(require_str_field(obj, "boundaryId")?, "boundaryId")?;
            if obj.get("accepted") != Some(&Value::Bool(true)) {
                return Err(ProxyControlError::protocol_invalid(
                    "response.turn.boundary.accepted must be true",
                ));
            }
        }
    }
    Ok(())
}

fn validate_binding_value(value: &Value) -> Result<ControlBinding, ProxyControlError> {
    let obj = require_object_exact_keys(
        value,
        &[
            "bindingId",
            "agentId",
            "sessionId",
            "runtimeId",
            "incarnation",
            "launchGeneration",
            "harness",
        ],
        "binding",
    )?;
    let binding = ControlBinding {
        binding_id: require_str_field(obj, "bindingId")?.to_string(),
        agent_id: require_str_field(obj, "agentId")?.to_string(),
        session_id: require_str_field(obj, "sessionId")?.to_string(),
        runtime_id: require_str_field(obj, "runtimeId")?.to_string(),
        incarnation: require_u64_field(obj, "incarnation")?,
        launch_generation: require_u64_field(obj, "launchGeneration")?,
        harness: require_str_field(obj, "harness")?
            .parse()
            .map_err(|_| ProxyControlError::protocol_invalid("invalid binding harness"))?,
    };
    binding.validate()?;
    Ok(binding)
}

fn validate_descriptor_value(value: &Value) -> Result<ControlDescriptor, ProxyControlError> {
    let obj = require_object_exact_keys(value, &["protocol", "routeSuffix"], "descriptor")?;
    let descriptor = ControlDescriptor {
        protocol: require_str_field(obj, "protocol")?
            .parse()
            .map_err(|_| ProxyControlError::protocol_invalid("invalid descriptor protocol"))?,
        route_suffix: require_str_field(obj, "routeSuffix")?
            .parse()
            .map_err(|_| ProxyControlError::protocol_invalid("invalid descriptor routeSuffix"))?,
    };
    descriptor.validate()?;
    Ok(descriptor)
}

fn validate_witness_value(value: &Value) -> Result<ControlWitness, ProxyControlError> {
    let obj = require_object_exact_keys(
        value,
        &[
            "witnessId",
            "bindingId",
            "nativeInstanceDigest",
            "requestId",
            "payloadDigest",
            "observedAtMs",
        ],
        "witness",
    )?;
    let witness = ControlWitness {
        witness_id: require_str_field(obj, "witnessId")?.to_string(),
        binding_id: require_str_field(obj, "bindingId")?.to_string(),
        native_instance_digest: require_str_field(obj, "nativeInstanceDigest")?.to_string(),
        request_id: require_str_field(obj, "requestId")?.to_string(),
        payload_digest: require_str_field(obj, "payloadDigest")?.to_string(),
        observed_at_ms: require_u64_field(obj, "observedAtMs")?,
    };
    witness.validate()?;
    Ok(witness)
}

/// Returns `true` iff `s` matches `schemas/v1/protocol.json` `$defs.opaqueId` (`^[0-9a-f]{32}$`).
pub fn is_valid_opaque_id(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Returns `true` iff `s` matches `schemas/v1/protocol.json` `$defs.digest` (`^[0-9a-f]{64}$`).
pub fn is_valid_digest(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Returns `true` iff `s` matches `schemas/v1/protocol.json` `$defs.identifier`.
pub fn is_valid_identifier(s: &str) -> bool {
    if s.is_empty() || s.len() > 128 {
        return false;
    }
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

fn validate_opaque_id(s: &str, label: &str) -> Result<(), ProxyControlError> {
    if !is_valid_opaque_id(s) {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} must be 32 lowercase hex chars"
        )));
    }
    Ok(())
}

fn validate_digest(s: &str, label: &str) -> Result<(), ProxyControlError> {
    if !is_valid_digest(s) {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} must be 64 lowercase hex chars"
        )));
    }
    Ok(())
}

fn validate_identifier(s: &str, label: &str) -> Result<(), ProxyControlError> {
    if !is_valid_identifier(s) {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} is not a valid bounded identifier"
        )));
    }
    Ok(())
}

fn validate_safe_integer(val: u64, label: &str) -> Result<(), ProxyControlError> {
    if val > MAX_SAFE_INTEGER {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} exceeds safe integer bound"
        )));
    }
    Ok(())
}

fn validate_positive_safe_integer(val: u64, label: &str) -> Result<(), ProxyControlError> {
    if val == 0 || val > MAX_SAFE_INTEGER {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} must be 1..=9007199254740991"
        )));
    }
    Ok(())
}

fn require_object_exact_keys<'a>(
    value: &'a Value,
    required: &[&str],
    label: &str,
) -> Result<&'a serde_json::Map<String, Value>, ProxyControlError> {
    let obj = value.as_object().ok_or_else(|| {
        ProxyControlError::protocol_invalid(format!("{label} must be a JSON object"))
    })?;
    if obj.len() != required.len() {
        return Err(ProxyControlError::protocol_invalid(format!(
            "{label} has unexpected or missing properties"
        )));
    }
    for key in required {
        if !obj.contains_key(*key) {
            return Err(ProxyControlError::protocol_invalid(format!(
                "{label} missing required property {key}"
            )));
        }
    }
    Ok(obj)
}

fn require_str_field<'a>(
    obj: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<&'a str, ProxyControlError> {
    obj.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ProxyControlError::protocol_invalid(format!("{key} must be a string")))
}

fn require_nullable_str_field<'a>(
    obj: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, ProxyControlError> {
    match obj.get(key) {
        Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        _ => Err(ProxyControlError::protocol_invalid(format!(
            "{key} must be a string or null"
        ))),
    }
}

fn require_u64_field(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<u64, ProxyControlError> {
    obj.get(key).and_then(Value::as_u64).ok_or_else(|| {
        ProxyControlError::protocol_invalid(format!("{key} must be a non-negative integer"))
    })
}

fn decode_hex_bytes(s: &str, expected_bytes: usize, lowercase_only: bool) -> Option<Vec<u8>> {
    if s.len() != expected_bytes * 2 {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(expected_bytes);
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_nibble(bytes[i], lowercase_only)?;
        let lo = hex_nibble(bytes[i + 1], lowercase_only)?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

fn hex_nibble(b: u8, lowercase_only: bool) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' if !lowercase_only => Some(b - b'A' + 10),
        _ => None,
    }
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
