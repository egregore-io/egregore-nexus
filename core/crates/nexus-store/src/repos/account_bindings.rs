//! Neutral daemon-side runtime account attachment projection (T-1310 Seam 2).
//!
//! Core remains strictly provider-agnostic: it knows nothing about account catalogs, display
//! labels, harness config files, or vendor sign-in flows. Authorized local operators push
//! operator-signed `SignedAccountAttachments` plus resolved launch-time env/status projections
//! over local-operator daemon IPC, and Core consults this durable table at O(1) during launch,
//! reuse, revive, and restart.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signature, VerifyingKey};
use libsql::params;
use serde::{Deserialize, Serialize};

use nexus_common::NexusError;

use crate::error::store_err;
use crate::repos::session_bindings::{operator_key_fingerprint, validate_binding_agent_id};
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;

/// Canonical prefix for Ed25519-signed account attachment payloads on `AgentIdentity`.
pub const SIGNED_ACCOUNTS_DOMAIN: &str = "nexus-identity-accounts-v1";

/// Strictly allowlisted environment variable keys permitted in `isolated` profile mode.
/// `host_default` mode permits ZERO `env_overrides`.
pub const ALLOWED_ISOLATED_ENV_KEYS: &[&str] = &[
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "HERMES_HOME",
];

/// Supported canonical harness identifiers.
pub const SUPPORTED_HARNESSES: &[&str] = &["claude", "codex", "antigravity", "opencode", "hermes"];

/// Canonicalize a harness identifier (`"agy"` -> `"antigravity"`).
pub fn canonical_harness_name(raw: &str) -> Result<&'static str, NexusError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "claude" => Ok("claude"),
        "codex" => Ok("codex"),
        "antigravity" | "agy" => Ok("antigravity"),
        "opencode" => Ok("opencode"),
        "hermes" => Ok("hermes"),
        other => Err(NexusError::Invalid(format!(
            "unsupported account binding harness '{other}' (expected one of: claude, codex, antigravity, opencode, hermes)"
        ))),
    }
}

/// Validate an opaque account reference (e.g. `acc_<ulid>`).
pub fn validate_account_ref(raw: &str) -> Result<String, NexusError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(NexusError::Invalid(
            "accountId must be 1..=128 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(NexusError::Invalid(format!(
            "accountId '{trimmed}' contains invalid characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validate a plugin/provider identifier.
pub fn validate_provider_id(raw: &str) -> Result<String, NexusError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(NexusError::Invalid(
            "providerId must be 1..=64 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(NexusError::Invalid(format!(
            "providerId '{trimmed}' contains invalid characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Profile isolation mode for a projected account binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountProfileMode {
    HostDefault,
    Isolated,
}

impl AccountProfileMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HostDefault => "host_default",
            Self::Isolated => "isolated",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "host_default" => Ok(Self::HostDefault),
            "isolated" => Ok(Self::Isolated),
            other => Err(NexusError::Invalid(format!(
                "invalid profileMode '{other}' (expected host_default | isolated)"
            ))),
        }
    }
}

/// Lifecycle/health status of a projected account binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountBindingStatus {
    Active,
    PendingSignin,
    Disabled,
    Archived,
    MissingLocal,
    ProviderDisabled,
}

impl AccountBindingStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::PendingSignin => "pending_signin",
            Self::Disabled => "disabled",
            Self::Archived => "archived",
            Self::MissingLocal => "missing_local",
            Self::ProviderDisabled => "provider_disabled",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "pending_signin" => Ok(Self::PendingSignin),
            "disabled" => Ok(Self::Disabled),
            "archived" => Ok(Self::Archived),
            "missing_local" => Ok(Self::MissingLocal),
            "provider_disabled" => Ok(Self::ProviderDisabled),
            other => Err(NexusError::Invalid(format!(
                "invalid account binding status '{other}'"
            ))),
        }
    }
}

/// Operator-signed per-harness account attachments payload from `AgentIdentity`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignedAccountAttachmentsPayload {
    #[serde(default)]
    pub by_harness: BTreeMap<String, String>,
    pub version: u64,
    pub updated_at: String,
    pub signed_by: String,
    pub signature: String,
}

/// Launch-time env/status resolution supplied alongside a signed attachment entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedHarnessAccountInput {
    #[serde(default = "default_profile_mode")]
    pub profile_mode: AccountProfileMode,
    #[serde(default)]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub env_unset: Vec<String>,
    #[serde(default)]
    pub expected_handle: Option<String>,
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default = "default_binding_status")]
    pub status: AccountBindingStatus,
}

fn default_profile_mode() -> AccountProfileMode {
    AccountProfileMode::HostDefault
}

fn default_binding_status() -> AccountBindingStatus {
    AccountBindingStatus::Active
}

/// Persisted neutral runtime account binding row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountBindingRow {
    pub agent_id: String,
    pub harness: String,
    pub account_id: String,
    pub provider_id: String,
    pub profile_mode: AccountProfileMode,
    pub env_overrides: BTreeMap<String, String>,
    pub env_unset: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_handle: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy_url: Option<String>,
    pub status: AccountBindingStatus,
    pub attachments_version: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at_iso: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signed_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub updated_at: i64,
}

/// Build the canonical Ed25519-signed byte payload for `SignedAccountAttachments`:
/// ```text
/// nexus-identity-accounts-v1
/// <agent_id>
/// <version>
/// <updated_at>
/// <signed_by>
/// <harness_1>=<acc_id_1>
/// ...
/// ```
pub fn canonical_account_attachments_message(
    agent_id: &str,
    payload: &SignedAccountAttachmentsPayload,
) -> Result<Vec<u8>, NexusError> {
    let mut normalized = BTreeMap::new();
    for (raw_harness, raw_acc) in &payload.by_harness {
        let harness = canonical_harness_name(raw_harness)?;
        let acc = validate_account_ref(raw_acc)?;
        if normalized.insert(harness.to_string(), acc).is_some() {
            return Err(NexusError::Invalid(format!(
                "duplicate canonical harness '{harness}' in signedAttachments.byHarness"
            )));
        }
    }
    let mut out = format!(
        "{SIGNED_ACCOUNTS_DOMAIN}\n{agent_id}\n{}\n{}\n{}",
        payload.version, payload.updated_at, payload.signed_by
    );
    for (harness, acc_id) in &normalized {
        out.push('\n');
        out.push_str(harness);
        out.push('=');
        out.push_str(acc_id);
    }
    Ok(out.into_bytes())
}

/// Verify a `SignedAccountAttachmentsPayload` against the pinned operator Ed25519 public key.
pub fn verify_signed_account_attachments(
    agent_id: &str,
    payload: &SignedAccountAttachmentsPayload,
    operator_pub: &[u8; 32],
) -> Result<(), NexusError> {
    if payload.version == 0 {
        return Err(NexusError::Invalid(
            "signedAttachments.version must be >= 1".into(),
        ));
    }
    if payload.updated_at.trim().is_empty() {
        return Err(NexusError::Invalid(
            "signedAttachments.updatedAt must not be empty".into(),
        ));
    }
    let expected_fp = operator_key_fingerprint(operator_pub);
    if payload.signed_by.trim() != expected_fp {
        return Err(NexusError::Invalid(format!(
            "signedAttachments.signedBy '{}' does not match pinned operator key '{expected_fp}'",
            payload.signed_by
        )));
    }
    let sig_bytes = URL_SAFE_NO_PAD
        .decode(payload.signature.trim())
        .map_err(|_| NexusError::Invalid("invalid signedAttachments.signature encoding".into()))?;
    let sig_arr: [u8; 64] = sig_bytes
        .try_into()
        .map_err(|_| NexusError::Invalid("signedAttachments.signature must be 64 bytes".into()))?;
    let signature = Signature::from_bytes(&sig_arr);
    let verifying = VerifyingKey::from_bytes(operator_pub)
        .map_err(|_| NexusError::Invalid("pinned operator public key is invalid".into()))?;
    let msg = canonical_account_attachments_message(agent_id, payload)?;
    verifying.verify_strict(&msg, &signature).map_err(|_| {
        NexusError::Invalid("signedAttachments Ed25519 signature verification failed".into())
    })
}

fn validate_env_var_name(key: &str) -> Result<String, NexusError> {
    let trimmed = key.trim();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(NexusError::Invalid(format!("invalid env var name '{key}'")));
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        || !bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(NexusError::Invalid(format!("invalid env var name '{key}'")));
    }
    Ok(trimmed.to_string())
}

fn validate_expected_handle(raw: Option<&str>) -> Result<Option<String>, NexusError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > 254 || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(NexusError::Invalid(
            "expectedHandle must be 1..=254 printable non-whitespace characters".into(),
        ));
    }
    Ok(Some(trimmed.to_string()))
}

/// Syntactic-only validation for an optional outbound CLI proxy URL (`T-1811`).
///
/// Permits `http://`, `https://`, `socks5://`, or `socks5h://` with a non-empty host and
/// optional numeric port. Refuses embedded `user:pass@` credentials so no proxy secrets are
/// ever stored or logged. Performs zero network I/O.
pub fn validate_proxy_url(raw: &str) -> Result<String, NexusError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return Err(NexusError::Invalid(
            "proxyUrl must be 1..=512 characters".into(),
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(NexusError::Invalid(
            "proxyUrl must not contain whitespace or control characters".into(),
        ));
    }
    let Some((scheme_raw, rest)) = trimmed.split_once("://") else {
        return Err(NexusError::Invalid(
            "proxyUrl must include scheme (http://, https://, socks5://, or socks5h://)".into(),
        ));
    };
    let scheme = scheme_raw.to_ascii_lowercase();
    if !matches!(scheme.as_str(), "http" | "https" | "socks5" | "socks5h") {
        return Err(NexusError::Invalid(format!(
            "unsupported proxyUrl scheme '{scheme_raw}' (expected http, https, socks5, or socks5h)"
        )));
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Err(NexusError::Invalid(
            "proxyUrl must include a non-empty host".into(),
        ));
    }
    if authority.contains('@') {
        return Err(NexusError::Invalid(
            "proxyUrl must not embed credentials (user:pass@)".into(),
        ));
    }
    let (host, port_opt) = if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6_host, tail)) = after_open.split_once(']') else {
            return Err(NexusError::Invalid(
                "proxyUrl has unclosed IPv6 bracket".into(),
            ));
        };
        if ipv6_host.is_empty() {
            return Err(NexusError::Invalid(
                "proxyUrl IPv6 host must not be empty".into(),
            ));
        }
        let port = if tail.is_empty() {
            None
        } else if let Some(p) = tail.strip_prefix(':') {
            Some(p)
        } else {
            return Err(NexusError::Invalid(
                "proxyUrl has invalid characters after IPv6 host".into(),
            ));
        };
        (ipv6_host, port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        if h.contains(':') {
            return Err(NexusError::Invalid(
                "proxyUrl IPv6 hosts must be wrapped in brackets".into(),
            ));
        }
        (h, Some(p))
    } else {
        (authority, None)
    };
    if host.is_empty() {
        return Err(NexusError::Invalid(
            "proxyUrl host must not be empty".into(),
        ));
    }
    if let Some(p) = port_opt {
        let parsed: u16 = p
            .parse()
            .map_err(|_| NexusError::Invalid(format!("proxyUrl has invalid port '{p}'")))?;
        if parsed == 0 {
            return Err(NexusError::Invalid(
                "proxyUrl port must be between 1 and 65535".into(),
            ));
        }
    }
    Ok(format!("{scheme}://{rest}"))
}

fn validate_optional_proxy_url(raw: Option<&str>) -> Result<Option<String>, NexusError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    validate_proxy_url(trimmed).map(Some)
}

/// Validate `envOverrides` and `envUnset` strictly according to `profile_mode` and `nexus_home`.
pub fn validate_account_env_rules(
    profile_mode: AccountProfileMode,
    env_overrides: &BTreeMap<String, String>,
    env_unset: &[String],
    nexus_home: &Path,
) -> Result<(BTreeMap<String, String>, Vec<String>), NexusError> {
    let mut clean_unset = Vec::with_capacity(env_unset.len());
    let mut seen_unset = BTreeSet::new();
    for raw in env_unset {
        let key = validate_env_var_name(raw)?;
        if seen_unset.insert(key.clone()) {
            clean_unset.push(key);
        }
    }

    match profile_mode {
        AccountProfileMode::HostDefault => {
            if !env_overrides.is_empty() {
                return Err(NexusError::Invalid(
                    "envOverrides must be empty when profileMode is host_default".into(),
                ));
            }
            Ok((BTreeMap::new(), clean_unset))
        }
        AccountProfileMode::Isolated => {
            if env_overrides.is_empty() {
                return Ok((BTreeMap::new(), clean_unset));
            }
            let canonical_home = std::fs::canonicalize(nexus_home).map_err(|e| {
                NexusError::Invalid(format!(
                    "cannot canonicalize NEXUS_HOME '{}': {e}",
                    nexus_home.display()
                ))
            })?;
            let mut clean_overrides = BTreeMap::new();
            for (raw_key, raw_val) in env_overrides {
                let key = raw_key.trim();
                if !ALLOWED_ISOLATED_ENV_KEYS.contains(&key) {
                    return Err(NexusError::Invalid(format!(
                        "envOverrides key '{key}' is not allowlisted for isolated accounts"
                    )));
                }
                let val_path = validate_confined_isolated_dir(Path::new(raw_val), &canonical_home)?;
                clean_overrides.insert(key.to_string(), val_path.to_string_lossy().into_owned());
            }
            Ok((clean_overrides, clean_unset))
        }
    }
}

fn validate_confined_isolated_dir(
    candidate: &Path,
    canonical_nexus_home: &Path,
) -> Result<PathBuf, NexusError> {
    if !candidate.is_absolute() {
        return Err(NexusError::Invalid(format!(
            "isolated account path '{}' must be absolute",
            candidate.display()
        )));
    }
    for comp in candidate.components() {
        if matches!(comp, Component::ParentDir | Component::CurDir) {
            return Err(NexusError::Invalid(format!(
                "isolated account path '{}' must not contain '.' or '..'",
                candidate.display()
            )));
        }
    }

    // Verify canonical prefix confinement inside $NEXUS_HOME/.
    let canonical = std::fs::canonicalize(candidate).map_err(|e| {
        NexusError::Invalid(format!(
            "isolated account directory '{}' must exist: {e}",
            candidate.display()
        ))
    })?;
    if canonical == canonical_nexus_home || !canonical.starts_with(canonical_nexus_home) {
        return Err(NexusError::Invalid(format!(
            "isolated account directory '{}' must be confined strictly inside '{}'",
            candidate.display(),
            canonical_nexus_home.display()
        )));
    }

    // Walk every component from $NEXUS_HOME down to candidate with lstat to reject symlinks.
    let rel = canonical
        .strip_prefix(canonical_nexus_home)
        .map_err(|_| NexusError::Invalid("isolated account directory escaped NEXUS_HOME".into()))?;
    let mut walk = canonical_nexus_home.to_path_buf();
    for comp in rel.components() {
        walk.push(comp);
        let meta = std::fs::symlink_metadata(&walk).map_err(|e| {
            NexusError::Invalid(format!(
                "cannot inspect isolated account component '{}': {e}",
                walk.display()
            ))
        })?;
        if meta.file_type().is_symlink() {
            return Err(NexusError::Invalid(format!(
                "isolated account path component '{}' must not be a symlink",
                walk.display()
            )));
        }
        if !meta.file_type().is_dir() {
            return Err(NexusError::Invalid(format!(
                "isolated account path '{}' must be a directory",
                walk.display()
            )));
        }
    }

    // Check candidate directory itself has mode 0700 and is owned by current UID on Unix.
    let leaf_meta = std::fs::symlink_metadata(&canonical).map_err(|e| {
        NexusError::Invalid(format!(
            "cannot stat isolated account directory '{}': {e}",
            canonical.display()
        ))
    })?;
    if leaf_meta.file_type().is_symlink() || !leaf_meta.file_type().is_dir() {
        return Err(NexusError::Invalid(format!(
            "isolated account path '{}' must be a non-symlink directory",
            canonical.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let home_meta = std::fs::metadata(canonical_nexus_home).map_err(|e| {
            NexusError::Invalid(format!(
                "cannot stat NEXUS_HOME '{}': {e}",
                canonical_nexus_home.display()
            ))
        })?;
        if leaf_meta.uid() != home_meta.uid() {
            return Err(NexusError::Invalid(format!(
                "isolated account directory '{}' is owned by uid {}, expected {}",
                canonical.display(),
                leaf_meta.uid(),
                home_meta.uid()
            )));
        }
        let mode = leaf_meta.mode() & 0o7777;
        if mode != 0o700 {
            return Err(NexusError::Invalid(format!(
                "isolated account directory '{}' must have mode 0700 (found {:04o})",
                canonical.display(),
                mode
            )));
        }
    }

    Ok(canonical)
}

/// Repository over the durable `account_bindings` and `account_attachment_versions` tables.
pub struct AccountBindings<'a> {
    store: &'a Store,
}

impl<'a> AccountBindings<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// Atomically verify and synchronize the full `SignedAccountAttachments` map for `agent_id`.
    #[allow(clippy::too_many_arguments)]
    pub async fn sync(
        &self,
        raw_agent_id: &str,
        raw_provider_id: &str,
        signed: &SignedAccountAttachmentsPayload,
        resolved_by_harness: &BTreeMap<String, ResolvedHarnessAccountInput>,
        operator_pub: &[u8; 32],
        nexus_home: &Path,
        now_ms: i64,
    ) -> Result<Vec<AccountBindingRow>, NexusError> {
        let (bindings, _, _) = self
            .sync_returning_changes(
                raw_agent_id,
                raw_provider_id,
                signed,
                resolved_by_harness,
                operator_pub,
                nexus_home,
                now_ms,
            )
            .await?;
        Ok(bindings)
    }

    /// Atomically verify and synchronize the full `SignedAccountAttachments` map for `agent_id`,
    /// returning `(bindings, canonical_agent_id, changed_harnesses)` computed strictly inside the
    /// same write transaction (any harness whose `account_id` was removed, replaced, or newly
    /// attached with a non-empty `account_id`).
    #[allow(clippy::too_many_arguments)]
    pub async fn sync_returning_changes(
        &self,
        raw_agent_id: &str,
        raw_provider_id: &str,
        signed: &SignedAccountAttachmentsPayload,
        resolved_by_harness: &BTreeMap<String, ResolvedHarnessAccountInput>,
        operator_pub: &[u8; 32],
        nexus_home: &Path,
        now_ms: i64,
    ) -> Result<(Vec<AccountBindingRow>, String, Vec<String>), NexusError> {
        let agent_id = validate_binding_agent_id(raw_agent_id)?;
        let provider_id = validate_provider_id(raw_provider_id)?;
        verify_signed_account_attachments(&agent_id, signed, operator_pub)?;

        let mut canonical_attachments = BTreeMap::new();
        for (raw_h, raw_acc) in &signed.by_harness {
            let h = canonical_harness_name(raw_h)?;
            let acc = validate_account_ref(raw_acc)?;
            canonical_attachments.insert(h.to_string(), acc);
        }

        let mut canonical_resolved = BTreeMap::new();
        for (raw_h, res) in resolved_by_harness {
            let h = canonical_harness_name(raw_h)?;
            canonical_resolved.insert(h.to_string(), res.clone());
        }

        // Prepare and validate every projected row before opening the SQLite write transaction.
        let mut prepared = Vec::with_capacity(canonical_attachments.len());
        for (harness, account_id) in &canonical_attachments {
            let resolved = canonical_resolved.get(harness);
            let (profile_mode, env_overrides, env_unset, expected_handle, proxy_url, status) =
                match resolved {
                    Some(input) => {
                        let (env_ov, env_un) = validate_account_env_rules(
                            input.profile_mode,
                            &input.env_overrides,
                            &input.env_unset,
                            nexus_home,
                        )?;
                        let handle = validate_expected_handle(input.expected_handle.as_deref())?;
                        let proxy = validate_optional_proxy_url(input.proxy_url.as_deref())?;
                        (
                            input.profile_mode,
                            env_ov,
                            env_un,
                            handle,
                            proxy,
                            input.status,
                        )
                    }
                    None => (
                        AccountProfileMode::HostDefault,
                        BTreeMap::new(),
                        Vec::new(),
                        None,
                        None,
                        AccountBindingStatus::MissingLocal,
                    ),
                };
            let env_overrides_json = serde_json::to_string(&env_overrides)
                .map_err(|e| NexusError::Store(format!("serialize env_overrides: {e}")))?;
            let env_unset_json = serde_json::to_string(&env_unset)
                .map_err(|e| NexusError::Store(format!("serialize env_unset: {e}")))?;
            prepared.push((
                harness.clone(),
                account_id.clone(),
                profile_mode,
                env_overrides_json,
                env_unset_json,
                expected_handle,
                proxy_url,
                status,
            ));
        }

        let version_i64 = i64::try_from(signed.version)
            .map_err(|_| NexusError::Invalid("signedAttachments.version overflow".into()))?;

        let tx = self
            .store
            .begin_identity_write_txn("account_binding_sync")
            .await?;
        let result: Result<(Vec<AccountBindingRow>, Vec<String>), NexusError> = async {
            // Enforce monotonic version per agent_id (reject rollbacks/replays).
            let mut ver_rows = tx
                .query(
                    "SELECT version FROM account_attachment_versions WHERE agent_id = ?1",
                    params![agent_id.clone()],
                )
                .await?;
            if let Some(row) = ver_rows.next().await.map_err(store_err)? {
                let existing_ver = get_opt_int(&row, 0)?.unwrap_or(0);
                if version_i64 < existing_ver {
                    return Err(NexusError::Conflict(format!(
                        "signedAttachments.version {version_i64} is older than current version {existing_ver} for '{agent_id}'"
                    )));
                }
            }
            drop(ver_rows);

            // Capture previous bindings inside the write transaction so concurrent syncs cannot
            // produce stale diffs and read errors fail the operation instead of defaulting empty.
            let mut previous_by_harness = BTreeMap::new();
            let mut prev_rows = tx
                .query(
                    "SELECT harness, account_id FROM account_bindings WHERE agent_id = ?1",
                    params![agent_id.clone()],
                )
                .await?;
            while let Some(row) = prev_rows.next().await.map_err(store_err)? {
                previous_by_harness.insert(get_text(&row, 0)?, get_text(&row, 1)?);
            }
            drop(prev_rows);

            let mut changed_harnesses = Vec::new();
            for (harness, prev_account) in &previous_by_harness {
                if canonical_attachments.get(harness) != Some(prev_account) {
                    changed_harnesses.push(harness.clone());
                }
            }
            for (harness, next_account) in &canonical_attachments {
                if !previous_by_harness.contains_key(harness) && !next_account.is_empty() {
                    changed_harnesses.push(harness.clone());
                }
            }

            tx.execute(
                "INSERT INTO account_attachment_versions \
                 (agent_id, version, updated_at_iso, signed_by, signature, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 ON CONFLICT(agent_id) DO UPDATE SET \
                   version = excluded.version, \
                   updated_at_iso = excluded.updated_at_iso, \
                   signed_by = excluded.signed_by, \
                   signature = excluded.signature, \
                   updated_at = excluded.updated_at",
                params![
                    agent_id.clone(),
                    version_i64,
                    signed.updated_at.clone(),
                    signed.signed_by.clone(),
                    signed.signature.clone(),
                    now_ms
                ],
            )
            .await?;

            // Reconcile atomically: remove stale rows for agent_id and insert current attachments.
            tx.execute(
                "DELETE FROM account_bindings WHERE agent_id = ?1",
                params![agent_id.clone()],
            )
            .await?;

            for (
                harness,
                account_id,
                profile_mode,
                env_overrides_json,
                env_unset_json,
                expected_handle,
                proxy_url,
                status,
            ) in prepared
            {
                tx.execute(
                    "INSERT INTO account_bindings \
                     (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json, \
                      env_unset_json, expected_handle, proxy_url, status, attachments_version, \
                      updated_at_iso, signed_by, signature, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                    params![
                        agent_id.clone(),
                        harness,
                        account_id,
                        provider_id.clone(),
                        profile_mode.as_str(),
                        env_overrides_json,
                        env_unset_json,
                        expected_handle,
                        proxy_url,
                        status.as_str(),
                        version_i64,
                        signed.updated_at.clone(),
                        signed.signed_by.clone(),
                        signed.signature.clone(),
                        now_ms
                    ],
                )
                .await?;
            }
            // Read response rows inside the write transaction before commit so a projection/read
            // failure rolls back the binding change instead of committing without quota cleanup.
            let mut resp_rows = tx
                .query(
                    "SELECT agent_id, harness, account_id, provider_id, profile_mode, \
                            env_overrides_json, env_unset_json, expected_handle, status, \
                            attachments_version, updated_at_iso, signed_by, signature, updated_at, \
                            proxy_url \
                     FROM account_bindings WHERE agent_id = ?1 ORDER BY harness",
                    params![agent_id.clone()],
                )
                .await?;
            let bindings = collect_rows(&mut resp_rows).await?;
            drop(resp_rows);

            Ok((bindings, changed_harnesses))
        }
        .await;
        let (bindings, changed_harnesses) = match result {
            Ok(out) => {
                tx.commit().await?;
                out
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => return Err(error),
                Err(rollback_err) => return Err(rollback_err),
            },
        };
        Ok((bindings, agent_id, changed_harnesses))
    }

    /// Update status (and optional handle/env overrides) for every binding referencing `account_id`.
    #[allow(clippy::too_many_arguments)]
    pub async fn set_account_status(
        &self,
        raw_account_id: &str,
        status: AccountBindingStatus,
        expected_handle: Option<Option<String>>,
        env_overrides: Option<BTreeMap<String, String>>,
        env_unset: Option<Vec<String>>,
        nexus_home: &Path,
        now_ms: i64,
    ) -> Result<Vec<AccountBindingRow>, NexusError> {
        let account_id = validate_account_ref(raw_account_id)?;
        let existing = self.list(Some(&account_id)).await?;
        if existing.is_empty() {
            return Ok(Vec::new());
        }
        let validated_handle = match expected_handle {
            Some(inner) => Some(validate_expected_handle(inner.as_deref())?),
            None => None,
        };

        let tx = self
            .store
            .begin_identity_write_txn("account_binding_set_account_status")
            .await?;
        let result: Result<(), NexusError> = async {
            for row in &existing {
                let next_ov = env_overrides.as_ref().unwrap_or(&row.env_overrides);
                let next_un = env_unset.as_deref().unwrap_or(&row.env_unset);
                let (clean_ov, clean_un) =
                    validate_account_env_rules(row.profile_mode, next_ov, next_un, nexus_home)?;
                let ov_json = serde_json::to_string(&clean_ov)
                    .map_err(|e| NexusError::Store(format!("serialize env_overrides: {e}")))?;
                let un_json = serde_json::to_string(&clean_un)
                    .map_err(|e| NexusError::Store(format!("serialize env_unset: {e}")))?;
                let next_handle = match &validated_handle {
                    Some(h) => h.clone(),
                    None => row.expected_handle.clone(),
                };
                tx.execute(
                    "UPDATE account_bindings \
                     SET status = ?1, expected_handle = ?2, env_overrides_json = ?3, \
                         env_unset_json = ?4, updated_at = ?5 \
                     WHERE agent_id = ?6 AND harness = ?7",
                    params![
                        status.as_str(),
                        next_handle,
                        ov_json,
                        un_json,
                        now_ms,
                        row.agent_id.clone(),
                        row.harness.clone()
                    ],
                )
                .await?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => tx.commit().await?,
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => return Err(error),
                Err(rollback_err) => return Err(rollback_err),
            },
        }
        self.list(Some(&account_id)).await
    }

    /// Update `proxy_url` for every binding referencing `account_id` (`T-1811`).
    pub async fn set_account_proxy(
        &self,
        raw_account_id: &str,
        proxy_url: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<AccountBindingRow>, NexusError> {
        let account_id = validate_account_ref(raw_account_id)?;
        let clean = validate_optional_proxy_url(proxy_url)?;
        self.store
            .identity_conn()
            .execute(
                "UPDATE account_bindings SET proxy_url = ?1, updated_at = ?2 WHERE account_id = ?3",
                params![clean, now_ms, account_id.clone()],
            )
            .await
            .map_err(store_err)?;
        self.list(Some(&account_id)).await
    }

    /// Fetch the optional per-agent proxy override (`T-1811`).
    pub async fn get_agent_proxy_override(
        &self,
        raw_agent_id: &str,
    ) -> Result<Option<String>, NexusError> {
        let agent_id = validate_binding_agent_id(raw_agent_id)?;
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT proxy_url FROM agent_proxy_overrides WHERE agent_id = ?1",
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        if let Some(row) = rows.next().await.map_err(store_err)? {
            return Ok(get_opt_text(&row, 0)?);
        }
        Ok(None)
    }

    /// Set or clear the optional per-agent proxy override (`T-1811`).
    pub async fn set_agent_proxy_override(
        &self,
        raw_agent_id: &str,
        proxy_url: Option<&str>,
        now_ms: i64,
    ) -> Result<Option<String>, NexusError> {
        let agent_id = validate_binding_agent_id(raw_agent_id)?;
        let clean = validate_optional_proxy_url(proxy_url)?;
        match clean {
            Some(ref url) => {
                self.store
                    .identity_conn()
                    .execute(
                        "INSERT INTO agent_proxy_overrides (agent_id, proxy_url, updated_at) \
                         VALUES (?1, ?2, ?3) \
                         ON CONFLICT(agent_id) DO UPDATE SET \
                           proxy_url = excluded.proxy_url, \
                           updated_at = excluded.updated_at",
                        params![agent_id, url.clone(), now_ms],
                    )
                    .await
                    .map_err(store_err)?;
            }
            None => {
                self.store
                    .identity_conn()
                    .execute(
                        "DELETE FROM agent_proxy_overrides WHERE agent_id = ?1",
                        params![agent_id],
                    )
                    .await
                    .map_err(store_err)?;
            }
        }
        Ok(clean)
    }

    /// Flip all bindings owned by `provider_id` to `status` (e.g., `provider_disabled` on disable).
    pub async fn set_provider_status(
        &self,
        raw_provider_id: &str,
        status: AccountBindingStatus,
        now_ms: i64,
    ) -> Result<u64, NexusError> {
        let provider_id = validate_provider_id(raw_provider_id)?;
        let affected = self
            .store
            .identity_conn()
            .execute(
                "UPDATE account_bindings SET status = ?1, updated_at = ?2 WHERE provider_id = ?3",
                params![status.as_str(), now_ms, provider_id],
            )
            .await
            .map_err(store_err)?;
        Ok(affected)
    }

    /// Clear all bindings owned by an uninstalled `provider_id` so stock Nexus launches resume.
    pub async fn clear_provider(&self, raw_provider_id: &str) -> Result<u64, NexusError> {
        let (affected, _) = self
            .clear_provider_returning_affected(raw_provider_id)
            .await?;
        Ok(affected)
    }

    /// Clear all bindings owned by an uninstalled `provider_id` inside one write transaction,
    /// returning `(deleted_count, affected_agent_harnesses)` using the canonicalized `provider_id`.
    pub async fn clear_provider_returning_affected(
        &self,
        raw_provider_id: &str,
    ) -> Result<(u64, Vec<(String, String)>), NexusError> {
        let provider_id = validate_provider_id(raw_provider_id)?;
        let tx = self
            .store
            .begin_identity_write_txn("account_binding_clear_provider")
            .await?;
        let result: Result<(u64, Vec<(String, String)>), NexusError> = async {
            let mut affected_pairs = Vec::new();
            let mut rows = tx
                .query(
                    "SELECT agent_id, harness FROM account_bindings WHERE provider_id = ?1 \
                     ORDER BY agent_id, harness",
                    params![provider_id.clone()],
                )
                .await?;
            while let Some(row) = rows.next().await.map_err(store_err)? {
                affected_pairs.push((get_text(&row, 0)?, get_text(&row, 1)?));
            }
            drop(rows);

            let affected = tx
                .execute(
                    "DELETE FROM account_bindings WHERE provider_id = ?1",
                    params![provider_id],
                )
                .await?;
            Ok((affected, affected_pairs))
        }
        .await;
        match result {
            Ok(out) => {
                tx.commit().await?;
                Ok(out)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Fetch account bindings for `agent_id` (optionally filtered to one harness).
    pub async fn get(
        &self,
        raw_agent_id: &str,
        harness: Option<&str>,
    ) -> Result<Vec<AccountBindingRow>, NexusError> {
        let agent_id = validate_binding_agent_id(raw_agent_id)?;
        let mut rows = if let Some(raw_h) = harness {
            let h = canonical_harness_name(raw_h)?;
            self.store
                .identity_conn()
                .query(
                    "SELECT agent_id, harness, account_id, provider_id, profile_mode, \
                            env_overrides_json, env_unset_json, expected_handle, status, \
                            attachments_version, updated_at_iso, signed_by, signature, updated_at, \
                            proxy_url \
                     FROM account_bindings WHERE agent_id = ?1 AND harness = ?2 \
                     ORDER BY harness",
                    params![agent_id, h],
                )
                .await
                .map_err(store_err)?
        } else {
            self.store
                .identity_conn()
                .query(
                    "SELECT agent_id, harness, account_id, provider_id, profile_mode, \
                            env_overrides_json, env_unset_json, expected_handle, status, \
                            attachments_version, updated_at_iso, signed_by, signature, updated_at, \
                            proxy_url \
                     FROM account_bindings WHERE agent_id = ?1 ORDER BY harness",
                    params![agent_id],
                )
                .await
                .map_err(store_err)?
        };
        collect_rows(&mut rows).await
    }

    /// Fetch one exact binding for `(agent_id, harness)` if present.
    pub async fn get_one(
        &self,
        raw_agent_id: &str,
        raw_harness: &str,
    ) -> Result<Option<AccountBindingRow>, NexusError> {
        Ok(self
            .get(raw_agent_id, Some(raw_harness))
            .await?
            .into_iter()
            .next())
    }

    /// List all bindings, optionally filtered by `account_id`.
    pub async fn list(
        &self,
        account_id: Option<&str>,
    ) -> Result<Vec<AccountBindingRow>, NexusError> {
        let mut rows = if let Some(raw_acc) = account_id {
            let acc = validate_account_ref(raw_acc)?;
            self.store
                .identity_conn()
                .query(
                    "SELECT agent_id, harness, account_id, provider_id, profile_mode, \
                            env_overrides_json, env_unset_json, expected_handle, status, \
                            attachments_version, updated_at_iso, signed_by, signature, updated_at, \
                            proxy_url \
                     FROM account_bindings WHERE account_id = ?1 \
                     ORDER BY agent_id, harness",
                    params![acc],
                )
                .await
                .map_err(store_err)?
        } else {
            self.store
                .identity_conn()
                .query(
                    "SELECT agent_id, harness, account_id, provider_id, profile_mode, \
                            env_overrides_json, env_unset_json, expected_handle, status, \
                            attachments_version, updated_at_iso, signed_by, signature, updated_at, \
                            proxy_url \
                     FROM account_bindings ORDER BY agent_id, harness",
                    (),
                )
                .await
                .map_err(store_err)?
        };
        collect_rows(&mut rows).await
    }
}

async fn collect_rows(rows: &mut libsql::Rows) -> Result<Vec<AccountBindingRow>, NexusError> {
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(store_err)? {
        let env_overrides_raw = get_text(&row, 5)?;
        let env_unset_raw = get_text(&row, 6)?;
        let env_overrides: BTreeMap<String, String> = serde_json::from_str(&env_overrides_raw)
            .map_err(|e| {
                NexusError::Store(format!("corrupt account_bindings.env_overrides_json: {e}"))
            })?;
        let env_unset: Vec<String> = serde_json::from_str(&env_unset_raw).map_err(|e| {
            NexusError::Store(format!("corrupt account_bindings.env_unset_json: {e}"))
        })?;
        out.push(AccountBindingRow {
            agent_id: get_text(&row, 0)?,
            harness: get_text(&row, 1)?,
            account_id: get_text(&row, 2)?,
            provider_id: get_text(&row, 3)?,
            profile_mode: AccountProfileMode::parse(&get_text(&row, 4)?)?,
            env_overrides,
            env_unset,
            expected_handle: get_opt_text(&row, 7)?,
            proxy_url: get_opt_text(&row, 14)?,
            status: AccountBindingStatus::parse(&get_text(&row, 8)?)?,
            attachments_version: get_opt_int(&row, 9)?.unwrap_or(0),
            updated_at_iso: get_opt_text(&row, 10)?,
            signed_by: get_opt_text(&row, 11)?,
            signature: get_opt_text(&row, 12)?,
            updated_at: get_opt_int(&row, 13)?.unwrap_or(0),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "nexus-acc-bind-{label}-{}-{seq}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_signed(
        sk: &SigningKey,
        agent_id: &str,
        by_harness: BTreeMap<String, String>,
        version: u64,
    ) -> SignedAccountAttachmentsPayload {
        let fp = operator_key_fingerprint(&sk.verifying_key().to_bytes());
        let mut payload = SignedAccountAttachmentsPayload {
            by_harness,
            version,
            updated_at: "2026-12-14T10:00:00Z".into(),
            signed_by: fp,
            signature: String::new(),
        };
        let msg = canonical_account_attachments_message(agent_id, &payload).unwrap();
        let sig = sk.sign(&msg);
        payload.signature = URL_SAFE_NO_PAD.encode(sig.to_bytes());
        payload
    }

    #[tokio::test]
    async fn sync_verifies_multi_harness_signature_and_reconciles_atomically() {
        let tmp = TempDir::new("sync");
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let repo = AccountBindings::new(&store);

        let sk = SigningKey::from_bytes(&[7u8; 32]);
        let pk = sk.verifying_key().to_bytes();

        let isolated_dir = tmp.path().join("accounts").join("homes").join("acc_01");
        std::fs::create_dir_all(&isolated_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&isolated_dir, std::fs::Permissions::from_mode(0o700))
                .unwrap();
        }

        let mut by_h = BTreeMap::new();
        by_h.insert("claude".into(), "acc_01".into());
        by_h.insert("codex".into(), "acc_02".into());
        let signed = make_signed(&sk, "agt_01", by_h, 1);

        let mut resolved = BTreeMap::new();
        let mut ov = BTreeMap::new();
        ov.insert(
            "CLAUDE_CONFIG_DIR".into(),
            isolated_dir.to_string_lossy().into_owned(),
        );
        resolved.insert(
            "claude".into(),
            ResolvedHarnessAccountInput {
                profile_mode: AccountProfileMode::Isolated,
                env_overrides: ov,
                env_unset: vec!["ANTHROPIC_API_KEY".into()],
                expected_handle: Some("owner@example.com".into()),
                proxy_url: None,
                status: AccountBindingStatus::Active,
            },
        );
        resolved.insert(
            "codex".into(),
            ResolvedHarnessAccountInput {
                profile_mode: AccountProfileMode::HostDefault,
                env_overrides: BTreeMap::new(),
                env_unset: vec!["OPENAI_API_KEY".into()],
                expected_handle: Some("codex@example.com".into()),
                proxy_url: None,
                status: AccountBindingStatus::Active,
            },
        );

        let rows = repo
            .sync(
                "agt_01",
                "accounts",
                &signed,
                &resolved,
                &pk,
                tmp.path(),
                1000,
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);

        // Tampering by_harness breaks signature verification.
        let mut tampered = signed.clone();
        tampered
            .by_harness
            .insert("codex".into(), "acc_evil".into());
        assert!(repo
            .sync(
                "agt_01",
                "accounts",
                &tampered,
                &resolved,
                &pk,
                tmp.path(),
                1001
            )
            .await
            .is_err());

        // Detaching codex (version 2) reconciles atomically and removes codex row.
        let mut by_h2 = BTreeMap::new();
        by_h2.insert("claude".into(), "acc_01".into());
        let signed2 = make_signed(&sk, "agt_01", by_h2, 2);
        let rows2 = repo
            .sync(
                "agt_01",
                "accounts",
                &signed2,
                &resolved,
                &pk,
                tmp.path(),
                1002,
            )
            .await
            .unwrap();
        assert_eq!(rows2.len(), 1);
        assert_eq!(rows2[0].harness, "claude");

        // Replaying version 1 fails closed with conflict.
        assert!(repo
            .sync(
                "agt_01",
                "accounts",
                &signed,
                &resolved,
                &pk,
                tmp.path(),
                1003
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn rejects_disallowed_env_overrides_and_unconfined_paths() {
        let tmp = TempDir::new("env-home");
        let outside = TempDir::new("env-outside");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(outside.path(), std::fs::Permissions::from_mode(0o700))
                .unwrap();
        }

        // host_default must reject any envOverrides.
        let mut bad_host = BTreeMap::new();
        bad_host.insert("HOME".into(), tmp.path().to_string_lossy().into_owned());
        assert!(validate_account_env_rules(
            AccountProfileMode::HostDefault,
            &bad_host,
            &[],
            tmp.path()
        )
        .is_err());

        // Disallowed key (LD_PRELOAD / PATH / API key) rejected in isolated mode.
        let mut bad_key = BTreeMap::new();
        bad_key.insert("LD_PRELOAD".into(), "/tmp/evil.so".into());
        assert!(validate_account_env_rules(
            AccountProfileMode::Isolated,
            &bad_key,
            &[],
            tmp.path()
        )
        .is_err());

        // Path outside $NEXUS_HOME/ rejected in isolated mode.
        let mut bad_dir = BTreeMap::new();
        bad_dir.insert("HOME".into(), outside.path().to_string_lossy().into_owned());
        assert!(validate_account_env_rules(
            AccountProfileMode::Isolated,
            &bad_dir,
            &[],
            tmp.path()
        )
        .is_err());
    }
}
