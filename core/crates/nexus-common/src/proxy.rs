//! Wire-independent Nexus Proxy common helpers and redacted wrappers (T-1010 Slice 1).
//!
//! Enforces strict loopback `model_listener` validation, secret/URL redaction in `Debug`/`Display`,
//! address-free route composition, closed v1 capability/protocol validation, and owner-private
//! (`0600`) secret file placement under `$NEXUS_HOME/plugins/`.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

use nexus_contracts::{PluginInterfaceVersion, ProxyProtocol, ProxyRouteSuffix};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::mcp_hub::write_private_file_atomic;
use crate::NexusError;

/// Closed v1 capability strings allowed in a proxy plugin manifest.
pub const PROXY_V1_CAPABILITIES: [&str; 2] = ["model.proxy", "health"];

/// Closed v1 model-protocol strings allowed in a proxy plugin manifest.
pub const PROXY_V1_PROTOCOLS: [&str; 2] = ["anthropic.messages", "openai.responses"];

/// Subdirectory under `$NEXUS_HOME` holding owner-private plugin control secrets.
pub const PROXY_PLUGINS_SUBDIR: &str = "plugins";

/// Canonical filename for a grant's `0600` control secret inside `$NEXUS_HOME/plugins/<grant_id>/`.
pub const PROXY_CONTROL_SECRET_FILE: &str = "control.secret";

/// Closed v1 plugin capabilities.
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

    /// Parse a closed v1 capability identifier.
    pub fn parse(value: &str) -> Result<Self, NexusError> {
        match value {
            "model.proxy" => Ok(Self::ModelProxy),
            "health" => Ok(Self::Health),
            other => Err(NexusError::Invalid(format!(
                "unsupported proxy v1 capability {other:?}; closed v1 set is [model.proxy, health]"
            ))),
        }
    }
}

impl fmt::Display for ProxyCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Redacted wrapper for a control secret or credential material.
///
/// `Debug` and `Display` ALWAYS emit `"[REDACTED]"`. Call [`RedactedSecret::expose_secret`] only
/// at the exact boundary that requires the raw secret.
#[derive(Clone, PartialEq, Eq)]
pub struct RedactedSecret(String);

impl RedactedSecret {
    /// Wrap a non-empty secret string free of whitespace and control characters.
    pub fn new(secret: impl Into<String>) -> Result<Self, NexusError> {
        let secret = secret.into();
        if secret.is_empty() || secret.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(NexusError::Invalid(
                "proxy secret must be non-empty and free of whitespace or control characters"
                    .to_string(),
            ));
        }
        Ok(Self(secret))
    }

    /// Explicitly expose the raw secret bytes at a trusted boundary.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for RedactedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Redacted wrapper for a composed bearer-bearing proxy route URL.
///
/// `Debug` and `Display` ALWAYS emit `"[REDACTED]"`. Call [`RedactedProxyUrl::expose_url`] only
/// when injecting the URL into a qualified launch channel (child env or private thread config).
#[derive(Clone, PartialEq, Eq)]
pub struct RedactedProxyUrl(String);

impl RedactedProxyUrl {
    /// Parse and validate a composed loopback proxy route URL
    /// (`http://127.0.0.1:<port>/a/<token>/<suffix>` or `http://[::1]:<port>/a/<token>/<suffix>`).
    pub fn parse(url: impl Into<String>) -> Result<Self, NexusError> {
        let url = url.into();
        if url.is_empty() || url.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(NexusError::Invalid(
                "proxy route URL must be non-empty and free of whitespace/control characters"
                    .to_string(),
            ));
        }
        let Some((listener, rest)) = url.split_once("/a/") else {
            return Err(NexusError::Invalid(
                "proxy route URL must use /a/<token>/<suffix> path layout".to_string(),
            ));
        };
        validate_proxy_model_listener(listener)?;
        let Some((token, suffix_str)) = rest.split_once('/') else {
            return Err(NexusError::Invalid(
                "proxy route URL must include <token>/<suffix> after /a/".to_string(),
            ));
        };
        validate_proxy_route_token(token)?;
        let suffix: ProxyRouteSuffix = suffix_str.parse().map_err(NexusError::Invalid)?;
        compose_proxy_route_url(listener, token, suffix)
    }

    /// Explicitly expose the composed route URL at a qualified launch boundary.
    pub fn expose_url(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RedactedProxyUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for RedactedProxyUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Strictly validate a proxy `model_listener` address.
///
/// Accepts ONLY `http://127.0.0.1:<port>` or `http://[::1]:<port>` with a valid non-zero port and
/// zero userinfo, path, query, fragment, whitespace, or control characters.
pub fn validate_proxy_model_listener(listener: &str) -> Result<(), NexusError> {
    if listener.is_empty()
        || listener
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(NexusError::Invalid(
            "proxy model_listener must be non-empty and free of whitespace or control characters"
                .to_string(),
        ));
    }
    let Some(authority) = listener.strip_prefix("http://") else {
        return Err(NexusError::Invalid(
            "proxy model_listener must use http:// scheme".to_string(),
        ));
    };
    if authority.is_empty()
        || authority.contains('@')
        || authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
    {
        return Err(NexusError::Invalid(
            "proxy model_listener must be an authority-only loopback address with no userinfo, path, query, or fragment"
                .to_string(),
        ));
    }
    let port_str = if let Some(rest) = authority.strip_prefix("127.0.0.1:") {
        rest
    } else if let Some(rest) = authority.strip_prefix("[::1]:") {
        rest
    } else {
        return Err(NexusError::Invalid(
            "proxy model_listener must be http://127.0.0.1:<port> or http://[::1]:<port>"
                .to_string(),
        ));
    };
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(NexusError::Invalid(
            "proxy model_listener must include an explicit numeric port".to_string(),
        ));
    }
    let Ok(port) = port_str.parse::<u16>() else {
        return Err(NexusError::Invalid(
            "proxy model_listener port is out of u16 range".to_string(),
        ));
    };
    if port == 0 || port_str != port.to_string() {
        return Err(NexusError::Invalid(
            "proxy model_listener port must be canonical and in 1..=65535".to_string(),
        ));
    }
    Ok(())
}

/// Returns `true` when `listener` satisfies [`validate_proxy_model_listener`].
pub fn is_valid_proxy_model_listener(listener: &str) -> bool {
    validate_proxy_model_listener(listener).is_ok()
}

/// Generate a fresh high-entropy proxy route token (`pxt_` + 64 hex chars, 244 random bits).
pub fn new_proxy_route_token() -> String {
    format!(
        "pxt_{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// Validate a proxy route token for safe URL path-segment encoding and >=128-bit entropy floor.
pub fn validate_proxy_route_token(token: &str) -> Result<(), NexusError> {
    if token.is_empty() || token.len() > 256 {
        return Err(NexusError::Invalid(
            "proxy route_token must be between 1 and 256 bytes".to_string(),
        ));
    }
    if !token
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(NexusError::Invalid(
            "proxy route_token must contain only [A-Za-z0-9_-] to prevent path traversal or URL smuggling"
                .to_string(),
        ));
    }
    let has_upper = token.bytes().any(|b| b.is_ascii_uppercase());
    let has_lower = token.bytes().any(|b| b.is_ascii_lowercase());
    let has_digit = token.bytes().any(|b| b.is_ascii_digit());
    let has_punct = token.bytes().any(|b| b == b'-' || b == b'_');
    let all_hex = token.bytes().all(|b| b.is_ascii_hexdigit());

    let min_len = if !has_upper && !has_lower && !has_punct && has_digit {
        // Digits only (~3.32 bits/char -> >= 39 chars for 128 bits).
        39
    } else if all_hex {
        // Hex (4 bits/char -> >= 32 chars for 128 bits).
        32
    } else if !has_punct && !(has_upper && has_lower) {
        // Single-case alphanumeric (<= 36 symbols, ~5.17 bits/char -> >= 25 chars).
        25
    } else {
        // Mixed-case / URL-safe base64 (~6 bits/char -> >= 22 chars for 128 bits).
        22
    };
    if token.len() < min_len {
        return Err(NexusError::Invalid(format!(
            "proxy route_token does not meet >=128-bit entropy length floor (got {} chars, need >= {min_len})",
            token.len()
        )));
    }
    let mut distinct = [false; 256];
    let mut distinct_count = 0usize;
    for &b in token.as_bytes() {
        if !distinct[b as usize] {
            distinct[b as usize] = true;
            distinct_count += 1;
        }
    }
    if distinct_count < 4 {
        return Err(NexusError::Invalid(
            "proxy route_token has insufficient character diversity".to_string(),
        ));
    }
    Ok(())
}

/// Compose an address-free proxy route URL from a granted loopback `model_listener`, a validated
/// `route_token`, and a closed [`ProxyRouteSuffix`].
pub fn compose_proxy_route_url(
    model_listener: &str,
    route_token: &str,
    route_suffix: ProxyRouteSuffix,
) -> Result<RedactedProxyUrl, NexusError> {
    validate_proxy_model_listener(model_listener)?;
    validate_proxy_route_token(route_token)?;
    Ok(RedactedProxyUrl(format!(
        "{model_listener}/a/{route_token}/{}",
        route_suffix.as_str()
    )))
}

/// Validate a non-empty capability set against the closed v1 set (`model.proxy`, `health`).
pub fn validate_proxy_v1_capabilities<'a, I>(
    capabilities: I,
) -> Result<BTreeSet<ProxyCapability>, NexusError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut parsed = BTreeSet::new();
    for raw in capabilities {
        parsed.insert(ProxyCapability::parse(raw)?);
    }
    if parsed.is_empty() {
        return Err(NexusError::Invalid(
            "proxy manifest must declare at least one v1 capability".to_string(),
        ));
    }
    Ok(parsed)
}

/// Validate a non-empty protocol set against the closed v1 set
/// (`anthropic.messages`, `openai.responses`).
pub fn validate_proxy_v1_protocols<'a, I>(
    protocols: I,
) -> Result<BTreeSet<ProxyProtocol>, NexusError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut parsed = BTreeSet::new();
    for raw in protocols {
        let proto: ProxyProtocol = raw.parse().map_err(|_| {
            NexusError::Invalid(format!(
                "unsupported proxy v1 protocol {raw:?}; closed v1 set is [anthropic.messages, openai.responses]"
            ))
        })?;
        parsed.insert(proto);
    }
    if parsed.is_empty() {
        return Err(NexusError::Invalid(
            "proxy manifest must declare at least one v1 protocol".to_string(),
        ));
    }
    Ok(parsed)
}

/// Validate that a launch descriptor's interface version, protocol, and route suffix form a
/// consistent v1 pair.
pub fn validate_proxy_v1_descriptor(
    interface_version: PluginInterfaceVersion,
    protocol: ProxyProtocol,
    route_suffix: ProxyRouteSuffix,
) -> Result<(), NexusError> {
    if interface_version != PluginInterfaceVersion::V1 {
        return Err(NexusError::Invalid(format!(
            "unsupported proxy interface version: {interface_version}"
        )));
    }
    if !route_suffix.matches_protocol(protocol) {
        return Err(NexusError::Invalid(format!(
            "proxy protocol {} does not match route suffix {}",
            protocol.as_str(),
            route_suffix.as_str()
        )));
    }
    Ok(())
}

/// Compute lowercase hex SHA-256 digest of `bytes` (used for manifest and token digests).
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Validate that a grant/binding path segment is safe and free of traversal or separators.
pub fn validate_proxy_id_segment(id: &str, label: &str) -> Result<(), NexusError> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(NexusError::Invalid(format!(
            "{label} must be 1..=128 bytes of [A-Za-z0-9_-]"
        )));
    }
    Ok(())
}

/// Canonical owner-private secret file path under `$NEXUS_HOME/plugins/<grant_id>/control.secret`.
pub fn proxy_control_secret_path(nexus_home: &Path, grant_id: &str) -> Result<PathBuf, NexusError> {
    validate_proxy_id_segment(grant_id, "grant_id")?;
    Ok(nexus_home
        .join(PROXY_PLUGINS_SUBDIR)
        .join(grant_id)
        .join(PROXY_CONTROL_SECRET_FILE))
}

/// Atomically persist a grant's control secret to an owner-private (`0600`) file.
pub fn write_proxy_control_secret(path: &Path, secret: &RedactedSecret) -> Result<(), NexusError> {
    write_private_file_atomic(path, secret.expose_secret())
        .map_err(|err| NexusError::Internal(format!("write proxy control secret: {err}")))
}

/// Read a grant's control secret from its owner-private file.
pub fn read_proxy_control_secret(path: &Path) -> Result<RedactedSecret, NexusError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|err| NexusError::Internal(format!("read proxy control secret: {err}")))?;
    RedactedSecret::new(raw.trim_end_matches(['\r', '\n']))
}
