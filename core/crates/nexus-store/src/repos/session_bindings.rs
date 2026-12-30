//! Neutral daemon-side session binding and credential/tier state cache (T-1333 Seam 2 & Seam 3).
//!
//! Core remains completely neutral: it knows nothing about PACT, zip bundles, or identity profiles.
//! External identity modules push bindings and operator-signed tier/key updates over local-operator
//! daemon IPC, and Nexus core consults this durable table for:
//!   - Delivery-time session resolution (`active` / `offline` / `archived`).
//!   - Live key revocation and T-1234 tier/scope enforcement on every request.

use std::collections::BTreeSet;
use std::path::Path;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signature, VerifyingKey};
use libsql::params;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use nexus_common::NexusError;
use nexus_contracts::enums::Tier;

use crate::error::store_err;
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;

/// Canonical prefix for Ed25519-signed tier payloads.
pub const SIGNED_TIER_DOMAIN: &str = "nexus-identity-tier-v1";

/// Maximum accepted `operator.pub` file size in bytes.
const MAX_OPERATOR_PUB_BYTES: u64 = 256;

/// Neutral binding lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionBindingStatus {
    Active,
    Offline,
    Archived,
}

impl SessionBindingStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Offline => "offline",
            Self::Archived => "archived",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "offline" => Ok(Self::Offline),
            "archived" => Ok(Self::Archived),
            other => Err(NexusError::Invalid(format!(
                "invalid session binding status '{other}'"
            ))),
        }
    }
}

/// Operator-signed identity tier mapped directly onto T-1234 `authorize()` tiers and scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdentityTierLevel {
    Restricted = 1,
    Agent = 2,
    Privileged = 3,
}

impl IdentityTierLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Restricted => "restricted",
            Self::Agent => "agent",
            Self::Privileged => "privileged",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, NexusError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "restricted" => Ok(Self::Restricted),
            "agent" => Ok(Self::Agent),
            "privileged" => Ok(Self::Privileged),
            other => Err(NexusError::Invalid(format!(
                "invalid identity tier level '{other}' (expected privileged | agent | restricted)"
            ))),
        }
    }

    /// Map onto the shared `Tier` enum (`nexus-identity/src/permissions.rs`).
    pub fn to_effective_tier(self) -> Tier {
        match self {
            Self::Privileged => Tier::Admin,
            Self::Agent | Self::Restricted => Tier::Agent,
        }
    }

    /// Canonical principal scopes enforced by Gateway `authorize()` (`principalHasScope`).
    /// Aligned 1:1 with `agent-identities` (`PRIVILEGED_AGENT_SCOPES`, `STANDARD_AGENT_SCOPES`,
    /// `RESTRICTED_AGENT_SCOPES`). Note: `admin:*` is human-only and never granted to agents.
    pub fn effective_scopes(self) -> Vec<String> {
        match self {
            Self::Privileged => vec![
                "agent:read",
                "agent:configure",
                "agent:attach",
                "agent:admin",
                "agent:lifecycle",
                "agent:launch",
                "runtime:register",
                "message:read",
                "message:send",
                "thread:read",
                "thread:write",
                "search:read",
                "source:manage",
                "mcp:provide",
                "mcp:call",
            ],
            Self::Agent => vec![
                "agent:read",
                "agent:configure",
                "agent:attach",
                "runtime:register",
                "message:read",
                "message:send",
                "search:read",
                "mcp:provide",
                "mcp:call",
            ],
            Self::Restricted => vec!["agent:read", "message:read", "search:read"],
        }
        .into_iter()
        .map(String::from)
        .collect()
    }
}

/// Operator-signed tier record transmitted on `session_binding.update_auth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignedTierPayload {
    pub level: String,
    pub version: i64,
    pub updated_at: String,
    pub signed_by: String,
    pub signature: String,
}

/// Auth update payload for `session_binding.update_auth`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSessionBindingAuth {
    pub agent_id: String,
    #[serde(default)]
    pub key_id: Option<String>,
    #[serde(default)]
    pub public_key: Option<String>,
    #[serde(default)]
    pub revoked_key_ids: Vec<String>,
    pub signed_tier: SignedTierPayload,
}

/// Persisted neutral session binding row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBindingRow {
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    pub status: SessionBindingStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    pub revoked_key_ids: Vec<String>,
    pub tier: IdentityTierLevel,
    pub tier_version: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier_updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier_signed_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier_signature: Option<String>,
    pub scopes: Vec<String>,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_hub_reset_version: Option<i64>,
}

impl SessionBindingRow {
    pub fn is_key_revoked(&self, key_id: &str) -> bool {
        self.revoked_key_ids.iter().any(|rev| rev == key_id)
    }

    pub fn effective_tier(&self) -> Tier {
        self.tier.to_effective_tier()
    }
}

/// Outcome of `session_binding.update_auth`, surfacing live revocation / downgrade signals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateAuthOutcome {
    pub binding: SessionBindingRow,
    pub previous_tier: Option<IdentityTierLevel>,
    pub tier_downgraded: bool,
    pub newly_revoked_keys: Vec<String>,
}

/// Validate a binding agent id (`agt_<ulid>` or legacy `a_s_*` during cutover).
pub fn validate_binding_agent_id(raw: &str) -> Result<String, NexusError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(NexusError::Invalid(
            "agentId must be 1..=128 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(NexusError::Invalid(format!(
            "agentId '{trimmed}' contains invalid characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Compute the pinned operator public key fingerprint: `"op_" + hex(sha256(raw_32b_pub)[..8])`.
pub fn operator_key_fingerprint(raw_pub: &[u8; 32]) -> String {
    let digest = Sha256::digest(raw_pub);
    format!("op_{}", hex::encode(&digest[..8]))
}

/// Build the canonical UTF-8 message signed by the operator Ed25519 key for a tier record.
pub fn canonical_tier_message(agent_id: &str, signed: &SignedTierPayload) -> String {
    format!(
        "{SIGNED_TIER_DOMAIN}\n{agent_id}\n{}\n{}\n{}\n{}",
        signed.level.trim(),
        signed.version,
        signed.updated_at.trim(),
        signed.signed_by.trim(),
    )
}

/// Decode a single-line base64url-nopad 32-byte Ed25519 public key.
pub fn decode_ed25519_public_key_b64url(raw: &str) -> Result<[u8; 32], NexusError> {
    let trimmed = raw.trim();
    let decoded = URL_SAFE_NO_PAD
        .decode(trimmed.as_bytes())
        .map_err(|e| NexusError::Invalid(format!("invalid base64url Ed25519 public key: {e}")))?;
    let bytes: [u8; 32] = decoded.try_into().map_err(|v: Vec<u8>| {
        NexusError::Invalid(format!(
            "Ed25519 public key must be 32 bytes, got {}",
            v.len()
        ))
    })?;
    // Ensure key is a valid curve point.
    VerifyingKey::from_bytes(&bytes)
        .map_err(|e| NexusError::Invalid(format!("invalid Ed25519 public key: {e}")))?;
    Ok(bytes)
}

/// Load and validate `<key_dir>/operator.pub` (symlink-refusing, mode-checked).
pub fn load_pinned_operator_public_key_in_dir(key_dir: &Path) -> Result<[u8; 32], NexusError> {
    let pub_path = key_dir.join("operator.pub");
    check_safe_regular_file(key_dir, &pub_path)?;
    let contents = std::fs::read_to_string(&pub_path).map_err(|e| {
        NexusError::Invalid(format!(
            "cannot read pinned operator public key {}: {e}",
            pub_path.display()
        ))
    })?;
    let mut lines = contents.lines().filter(|l| !l.trim().is_empty());
    let first = lines.next().ok_or_else(|| {
        NexusError::Invalid(format!("pinned operator.pub is empty: {}", pub_path.display()))
    })?;
    if lines.next().is_some() {
        return Err(NexusError::Invalid(format!(
            "pinned operator.pub must be single-line base64url: {}",
            pub_path.display()
        )));
    }
    decode_ed25519_public_key_b64url(first)
}

fn check_safe_regular_file(parent: &Path, file: &Path) -> Result<(), NexusError> {
    let dir_meta = std::fs::symlink_metadata(parent).map_err(|e| {
        NexusError::Invalid(format!(
            "cannot inspect identities directory {}: {e}",
            parent.display()
        ))
    })?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(NexusError::Invalid(format!(
            "refusing non-directory or symlink identities dir: {}",
            parent.display()
        )));
    }
    let file_meta = std::fs::symlink_metadata(file).map_err(|e| {
        NexusError::Invalid(format!(
            "cannot inspect pinned operator.pub {}: {e}",
            file.display()
        ))
    })?;
    if file_meta.file_type().is_symlink() || !file_meta.is_file() {
        return Err(NexusError::Invalid(format!(
            "refusing symlink or non-regular operator.pub: {}",
            file.display()
        )));
    }
    if file_meta.len() > MAX_OPERATOR_PUB_BYTES {
        return Err(NexusError::Invalid(format!(
            "operator.pub exceeds {MAX_OPERATOR_PUB_BYTES} bytes"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if dir_meta.mode() & 0o022 != 0 {
            return Err(NexusError::Invalid(format!(
                "refusing group/world-writable identities dir: {}",
                parent.display()
            )));
        }
        if file_meta.mode() & 0o022 != 0 {
            return Err(NexusError::Invalid(format!(
                "refusing group/world-writable operator.pub: {}",
                file.display()
            )));
        }
    }
    Ok(())
}

/// Strictly verify an operator-signed tier payload against the pinned 32-byte Ed25519 public key.
pub fn verify_signed_tier(
    agent_id: &str,
    signed: &SignedTierPayload,
    operator_pub: &[u8; 32],
) -> Result<IdentityTierLevel, NexusError> {
    let level = IdentityTierLevel::parse(&signed.level)?;
    if signed.version < 1 {
        return Err(NexusError::Invalid(format!(
            "signedTier.version must be >= 1, got {}",
            signed.version
        )));
    }
    if signed.updated_at.trim().is_empty() {
        return Err(NexusError::Invalid(
            "signedTier.updatedAt must not be empty".into(),
        ));
    }
    let expected_fp = operator_key_fingerprint(operator_pub);
    if signed.signed_by.trim() != expected_fp {
        return Err(NexusError::Invalid(format!(
            "signedTier.signedBy '{}' does not match pinned operator key '{}'",
            signed.signed_by, expected_fp
        )));
    }
    let sig_bytes = URL_SAFE_NO_PAD
        .decode(signed.signature.trim().as_bytes())
        .map_err(|e| NexusError::Invalid(format!("invalid signedTier.signature base64url: {e}")))?;
    let sig_arr: [u8; 64] = sig_bytes.try_into().map_err(|v: Vec<u8>| {
        NexusError::Invalid(format!(
            "signedTier.signature must be 64 bytes, got {}",
            v.len()
        ))
    })?;
    let verifying_key = VerifyingKey::from_bytes(operator_pub)
        .map_err(|e| NexusError::Invalid(format!("invalid pinned operator public key: {e}")))?;
    let signature = Signature::from_bytes(&sig_arr);
    let canonical = canonical_tier_message(agent_id, signed);
    verifying_key
        .verify_strict(canonical.as_bytes(), &signature)
        .map_err(|_| NexusError::Invalid("signedTier Ed25519 signature verification failed".into()))?;
    Ok(level)
}

/// Repository over the durable `session_bindings` table in the daemon identity store.
pub struct SessionBindings<'a> {
    store: &'a Store,
}

impl<'a> SessionBindings<'a> {
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// Look up one binding by `agent_id`.
    pub async fn get(&self, agent_id: &str) -> Result<Option<SessionBindingRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, active_session_id, status, key_id, public_key, \
                        revoked_key_ids_json, tier, tier_version, tier_updated_at, \
                        tier_signed_by, tier_signature, scopes_json, updated_at, \
                        pending_hub_reset_version \
                 FROM session_bindings WHERE agent_id = ?1 OR core_agent_id = ?1 \
                 ORDER BY (status = 'archived') DESC, (core_agent_id = ?1) DESC LIMIT 1",
                params![agent_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_binding(&row)?)),
            None => Ok(None),
        }
    }

    /// Look up the currently active binding for a runtime `session_id`.
    pub async fn find_by_session_id(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionBindingRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, active_session_id, status, key_id, public_key, \
                        revoked_key_ids_json, tier, tier_version, tier_updated_at, \
                        tier_signed_by, tier_signature, scopes_json, updated_at, \
                        pending_hub_reset_version \
                 FROM session_bindings WHERE active_session_id = ?1 LIMIT 1",
                params![session_id],
            )
            .await
            .map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => Ok(Some(row_to_binding(&row)?)),
            None => Ok(None),
        }
    }

    /// List all bindings ordered by `agent_id`.
    pub async fn list(&self) -> Result<Vec<SessionBindingRow>, NexusError> {
        let mut rows = self
            .store
            .identity_conn()
            .query(
                "SELECT agent_id, active_session_id, status, key_id, public_key, \
                        revoked_key_ids_json, tier, tier_version, tier_updated_at, \
                        tier_signed_by, tier_signature, scopes_json, updated_at, \
                        pending_hub_reset_version \
                 FROM session_bindings ORDER BY agent_id",
                (),
            )
            .await
            .map_err(store_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_err)? {
            out.push(row_to_binding(&row)?);
        }
        Ok(out)
    }

    async fn upsert_active_binding_tx(
        tx: &crate::state::WriteTxn,
        agent_id: &str,
        session_id: &str,
        tier: IdentityTierLevel,
        scopes_json: &str,
        now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        tx.execute(
            "INSERT INTO session_bindings \
               (agent_id, active_session_id, status, revoked_key_ids_json, tier, tier_version, scopes_json, updated_at) \
             VALUES (?1, ?2, 'active', '[]', ?3, 0, ?4, ?5) \
             ON CONFLICT(agent_id) DO UPDATE SET \
               active_session_id = excluded.active_session_id, \
               status = 'active', \
               updated_at = excluded.updated_at",
            params![agent_id, session_id, tier.as_str(), scopes_json, now_ms],
        )
        .await?;
        query_binding_tx(tx, agent_id)
            .await?
            .ok_or_else(|| NexusError::Store("session_binding vanished after upsert".into()))
    }

    /// Bind `agent_id` to `session_id` and mark `active`. Refuses if `agent_id` is `archived`.
    pub async fn set(
        &self,
        agent_id: &str,
        session_id: &str,
        now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(NexusError::Invalid("sessionId must not be empty".into()));
        }
        let tx = self
            .store
            .begin_identity_write_txn("session_binding_set")
            .await?;
        let result: Result<SessionBindingRow, NexusError> = async {
            let existing = query_binding_tx(&tx, &agent_id).await?;
            if let Some(ref row) = existing {
                if row.status == SessionBindingStatus::Archived {
                    return Err(NexusError::Invalid(format!(
                        "cannot bind session to archived agent '{agent_id}'"
                    )));
                }
            }
            let default_scopes =
                serde_json::to_string(&IdentityTierLevel::Agent.effective_scopes())
                    .map_err(|e| NexusError::Store(e.to_string()))?;
            Self::upsert_active_binding_tx(
                &tx,
                &agent_id,
                session_id,
                IdentityTierLevel::Agent,
                &default_scopes,
                now_ms,
            )
            .await
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Seed a brand-new `session_bindings` row with an explicit tier and scope list (T-1917
    /// Slice 3: used when materializing a fork identity inheriting the original's tier+grants, or
    /// wrapping an unminted session at the lowest `Restricted` tier). Refuses if `agent_id`
    /// already has a binding row so existing bindings can never be overwritten or downgraded.
    pub async fn seed_tier_and_scopes(
        &self,
        agent_id: &str,
        session_id: &str,
        tier: IdentityTierLevel,
        scopes: &[String],
        now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(NexusError::Invalid("sessionId must not be empty".into()));
        }
        let scopes_json = serde_json::to_string(scopes)
            .map_err(|e| NexusError::Store(format!("serialize scopes: {e}")))?;
        let tx = self
            .store
            .begin_identity_write_txn("session_binding_seed_tier_and_scopes")
            .await?;
        let result: Result<SessionBindingRow, NexusError> = async {
            if query_binding_tx(&tx, &agent_id).await?.is_some() {
                return Err(NexusError::Conflict(format!(
                    "session_binding already exists for '{agent_id}'"
                )));
            }
            Self::upsert_active_binding_tx(&tx, &agent_id, session_id, tier, &scopes_json, now_ms)
                .await
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Mark `agent_id` `offline` ONLY when `active_session_id == session_id` and not `archived`.
    /// An empty `session_id` is only accepted to repair an `active` row whose `active_session_id`
    /// is already `NULL`, never to clear a bound session.
    pub async fn detach(
        &self,
        agent_id: &str,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<SessionBindingRow>, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let session_id = session_id.trim();
        let tx = self
            .store
            .begin_identity_write_txn("session_binding_detach")
            .await?;
        let result: Result<Option<SessionBindingRow>, NexusError> = async {
            let Some(existing) = query_binding_tx(&tx, &agent_id).await? else {
                return Ok(None);
            };
            if existing.status == SessionBindingStatus::Archived {
                return Ok(Some(existing));
            }
            if session_id.is_empty() {
                if existing.active_session_id.is_some() {
                    return Err(NexusError::Invalid(
                        "sessionId must not be empty when detaching a bound session".into(),
                    ));
                }
                if existing.status == SessionBindingStatus::Active {
                    tx.execute(
                        "UPDATE session_bindings \
                         SET active_session_id = NULL, status = 'offline', updated_at = ?2 \
                         WHERE agent_id = ?1 AND active_session_id IS NULL AND status != 'archived'",
                        params![agent_id.clone(), now_ms],
                    )
                    .await?;
                }
            } else if existing.active_session_id.as_deref() == Some(session_id) {
                tx.execute(
                    "UPDATE session_bindings \
                     SET active_session_id = NULL, status = 'offline', updated_at = ?2 \
                     WHERE agent_id = ?1 AND active_session_id = ?3 AND status != 'archived'",
                    params![agent_id.clone(), now_ms, session_id],
                )
                .await?;
            }
            query_binding_tx(&tx, &agent_id).await
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Core auto-detach when a bound runtime session stops or crashes.
    pub async fn detach_by_session(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<u64, NexusError> {
        self.store
            .execute_identity_parameterized_write(
                "session_binding_auto_detach",
                "UPDATE session_bindings \
                 SET active_session_id = NULL, status = 'offline', updated_at = ?2 \
                 WHERE active_session_id = ?1 AND status != 'archived'",
                params![session_id, now_ms],
            )
            .await
    }

    /// The immutable runtime id attached by the operator on adoption. Never resolve by name.
    pub async fn core_id(&self, agent_id: &str) -> Result<Option<String>, NexusError> {
        let mut rows = self.store.identity_conn().query(
            "SELECT core_agent_id FROM session_bindings WHERE agent_id = ?1",
            params![agent_id],
        ).await.map_err(store_err)?;
        match rows.next().await.map_err(store_err)? {
            Some(row) => get_opt_text(&row, 0),
            None => Ok(None),
        }
    }

    async fn link_core(tx: &crate::state::WriteTxn, id: &str, core: Option<&str>) -> Result<(), NexusError> {
        let Some(core) = core.filter(|core| *core != id) else { return Ok(()) };
        if !id.starts_with("agt_") || !core.starts_with("a_") || validate_binding_agent_id(core)? != core {
            return Err(NexusError::Invalid("invalid adopted identity link".into()));
        }
        let count = tx.execute(
            "UPDATE session_bindings SET core_agent_id = ?2 WHERE agent_id = ?1 \
             AND (core_agent_id IS NULL OR core_agent_id = ?2) \
             AND NOT EXISTS (SELECT 1 FROM session_bindings WHERE agent_id = ?2 AND tier_version > 0)",
            params![id, core],
        ).await?;
        if count != 1 {
            return Err(NexusError::Invalid("conflicting adopted identity link".into()));
        }
        Ok(())
    }

    /// Restore an `archived` identity back to `offline`, preserving its tier, active key, and
    /// monotonically revoked key list so a new session can be bound and launched again.
    pub async fn unarchive(
        &self,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        self.unarchive_core(agent_id, None, now_ms).await
    }

    pub async fn unarchive_core(
        &self, agent_id: &str, core: Option<&str>, now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let tx = self
            .store
            .begin_identity_write_txn("session_binding_unarchive")
            .await?;
        let result: Result<SessionBindingRow, NexusError> = async {
            Self::link_core(&tx, &agent_id, core).await?;
            let existing = query_binding_tx(&tx, &agent_id)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("session binding '{agent_id}'")))?;
            if existing.status == SessionBindingStatus::Archived {
                tx.execute(
                    "UPDATE session_bindings \
                     SET status = 'offline', active_session_id = NULL, updated_at = ?2 \
                     WHERE agent_id = ?1 AND status = 'archived'",
                    params![agent_id.clone(), now_ms],
                )
                .await?;
            }
            query_binding_tx(&tx, &agent_id)
                .await?
                .ok_or_else(|| NexusError::Store("session_binding vanished after unarchive".into()))
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Permanently mark `agent_id` `archived` and clear any active session binding.
    pub async fn archive(
        &self,
        agent_id: &str,
        now_ms: i64,
    ) -> Result<SessionBindingRow, NexusError> {
        self.archive_core(agent_id, None, now_ms).await
    }

    pub async fn archive_core(&self, agent_id: &str, core: Option<&str>, now_ms: i64) -> Result<SessionBindingRow, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let tx = self
            .store
            .begin_identity_write_txn("session_binding_archive")
            .await?;
        let result: Result<SessionBindingRow, NexusError> = async {
            let default_scopes =
                serde_json::to_string(&IdentityTierLevel::Restricted.effective_scopes())
                    .map_err(|e| NexusError::Store(e.to_string()))?;
            tx.execute(
                "INSERT INTO session_bindings \
                   (agent_id, active_session_id, status, revoked_key_ids_json, tier, tier_version, scopes_json, updated_at) \
                 VALUES (?1, NULL, 'archived', '[]', 'restricted', 0, ?2, ?3) \
                 ON CONFLICT(agent_id) DO UPDATE SET \
                   active_session_id = NULL, \
                   status = 'archived', \
                   updated_at = excluded.updated_at",
                params![agent_id.clone(), default_scopes, now_ms],
            )
            .await?;
            Self::link_core(&tx, &agent_id, core).await?;
            query_binding_tx(&tx, &agent_id)
                .await?
                .ok_or_else(|| NexusError::Store("session_binding vanished after archive".into()))
        }
        .await;
        match result {
            Ok(row) => {
                tx.commit().await?;
                Ok(row)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }

    /// Verify an operator-signed tier record and atomically commit credential, revocation, and
    /// T-1234 tier/scope state. Enforces strictly monotonic `tier_version` and monotonic
    /// `revoked_key_ids` (once revoked, a key can never be un-revoked).
    pub async fn update_auth(
        &self,
        req: &UpdateSessionBindingAuth,
        operator_pub: &[u8; 32],
        now_ms: i64,
    ) -> Result<UpdateAuthOutcome, NexusError> {
        self.update_auth_for_core(req, operator_pub, now_ms, None)
            .await
    }

    pub async fn update_auth_for_core(&self, req: &UpdateSessionBindingAuth, operator_pub: &[u8; 32], now_ms: i64, core: Option<&str>) -> Result<UpdateAuthOutcome, NexusError> {
        self.update_auth_with_commit(req, operator_pub, now_ms, core, false).await
    }

    async fn update_auth_with_commit(
        &self,
        req: &UpdateSessionBindingAuth,
        operator_pub: &[u8; 32],
        now_ms: i64,
        core: Option<&str>,
        #[cfg_attr(not(test), allow(unused_variables))] fail_commit_for_test: bool,
    ) -> Result<UpdateAuthOutcome, NexusError> {
        let agent_id = validate_binding_agent_id(&req.agent_id)?;
        let verified_level = verify_signed_tier(&agent_id, &req.signed_tier, operator_pub)?;

        let key_id = req
            .key_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let public_key = match req
            .public_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(pk) => {
                let _ = decode_ed25519_public_key_b64url(pk)?;
                Some(pk.to_string())
            }
            None => None,
        };
        if key_id.is_some() != public_key.is_some() {
            return Err(NexusError::Invalid(
                "keyId and publicKey must either both be provided or both be omitted".into(),
            ));
        }

        let tx = self
            .store
            .begin_identity_write_txn("session_binding_update_auth")
            .await?;
        let result: Result<(UpdateAuthOutcome, Option<&'static str>), NexusError> = async {
            let existing = query_binding_tx(&tx, &agent_id).await?;
            let previous_tier = existing.as_ref().map(|r| r.tier);

            // Strictly monotonic tier_version guard:
            // - Lower version is always rejected (downgrade replay protection).
            // - Equal version is permitted ONLY if the exact signed tier payload matches
            //   (allowing key rotation / idempotent sync without re-signing a new tier version).
            if let Some(ref cur) = existing {
                if cur.tier_version > 0 {
                    if req.signed_tier.version < cur.tier_version {
                        return Err(NexusError::Invalid(format!(
                            "stale signedTier.version {} < current {}",
                            req.signed_tier.version, cur.tier_version
                        )));
                    }
                    if req.signed_tier.version == cur.tier_version
                        && (verified_level != cur.tier
                            || cur.tier_updated_at.as_deref()
                                != Some(req.signed_tier.updated_at.trim())
                            || cur.tier_signed_by.as_deref()
                                != Some(req.signed_tier.signed_by.trim())
                            || cur.tier_signature.as_deref()
                                != Some(req.signed_tier.signature.trim()))
                    {
                        return Err(NexusError::Invalid(format!(
                            "signedTier.version {} must strictly increase to change tier payload",
                            req.signed_tier.version
                        )));
                    }
                }
            }

            // Monotonic union of revoked key ids.
            let prev_revoked: BTreeSet<String> = existing
                .as_ref()
                .map(|r| r.revoked_key_ids.iter().cloned().collect())
                .unwrap_or_default();
            let mut merged_revoked = prev_revoked.clone();
            for rk in &req.revoked_key_ids {
                let rk = rk.trim();
                if !rk.is_empty() {
                    merged_revoked.insert(rk.to_string());
                }
            }
            let effective_key_id = key_id.or_else(|| existing.as_ref().and_then(|r| r.key_id.clone()));
            let effective_public_key =
                public_key.or_else(|| existing.as_ref().and_then(|r| r.public_key.clone()));
            if let Some(ref active_kid) = effective_key_id {
                if merged_revoked.contains(active_kid) {
                    return Err(NexusError::Invalid(format!(
                        "active keyId '{active_kid}' is present in revokedKeyIds"
                    )));
                }
            }

            let newly_revoked_keys: Vec<String> = merged_revoked
                .difference(&prev_revoked)
                .cloned()
                .collect();
            let revoked_vec: Vec<String> = merged_revoked.into_iter().collect();
            let revoked_json = serde_json::to_string(&revoked_vec)
                .map_err(|e| NexusError::Store(e.to_string()))?;
            let scopes = verified_level.effective_scopes();
            let scopes_json =
                serde_json::to_string(&scopes).map_err(|e| NexusError::Store(e.to_string()))?;

            let tier_downgraded = previous_tier.is_some_and(|prev| verified_level < prev);
            let next_pending_hub_reset_version = if tier_downgraded {
                Some(req.signed_tier.version)
            } else {
                existing.as_ref().and_then(|r| r.pending_hub_reset_version)
            };
            let must_restrict_first = tier_downgraded || !newly_revoked_keys.is_empty();

            tx.execute(
                "INSERT INTO session_bindings \
                   (agent_id, active_session_id, status, key_id, public_key, revoked_key_ids_json, \
                    tier, tier_version, tier_updated_at, tier_signed_by, tier_signature, scopes_json, \
                    updated_at, pending_hub_reset_version) \
                 VALUES (?1, NULL, 'offline', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) \
                 ON CONFLICT(agent_id) DO UPDATE SET \
                   key_id = excluded.key_id, \
                   public_key = excluded.public_key, \
                   revoked_key_ids_json = excluded.revoked_key_ids_json, \
                   tier = excluded.tier, \
                   tier_version = excluded.tier_version, \
                   tier_updated_at = excluded.tier_updated_at, \
                   tier_signed_by = excluded.tier_signed_by, \
                   tier_signature = excluded.tier_signature, \
                   scopes_json = excluded.scopes_json, \
                   updated_at = excluded.updated_at, \
                   pending_hub_reset_version = excluded.pending_hub_reset_version",
                params![
                    agent_id.clone(),
                    effective_key_id,
                    effective_public_key,
                    revoked_json,
                    verified_level.as_str(),
                    req.signed_tier.version,
                    req.signed_tier.updated_at.trim(),
                    req.signed_tier.signed_by.trim(),
                    req.signed_tier.signature.trim(),
                    scopes_json,
                    now_ms,
                    next_pending_hub_reset_version,
                ],
            )
            .await?;

            Self::link_core(&tx, &agent_id, core).await?;
            let binding = query_binding_tx(&tx, &agent_id)
                .await?
                .ok_or_else(|| NexusError::Store("session_binding vanished after update_auth".into()))?;
            let effective_tier = match binding.effective_tier() {
                Tier::Admin => "admin",
                Tier::System => "system",
                Tier::Agent => "agent",
            };
            // Unified mode: both tables share `tx`, so the update is strictly atomic.
            // Split-authority mode: order by direction so a failed commit never grants an
            // unapproved rank — downgrades/revocations update `sessions` before commit, while
            // upgrades commit `session_bindings` first and update `sessions` after.
            let deferred_split_session_tier = if !self.store.has_split_authority() {
                tx.execute(
                    "UPDATE sessions SET tier = ?1 WHERE agent_id = ?2",
                    params![effective_tier, core.unwrap_or(&agent_id)],
                )
                .await?;
                None
            } else if must_restrict_first {
                self.store
                    .conn
                    .execute(
                        "UPDATE sessions SET tier = ?1 WHERE agent_id = ?2",
                        params![effective_tier, core.unwrap_or(&agent_id)],
                    )
                    .await
                    .map_err(|e| NexusError::Store(format!("update live session tier: {e}")))?;
                None
            } else {
                Some(effective_tier)
            };
            Ok((
                UpdateAuthOutcome {
                    binding,
                    previous_tier,
                    tier_downgraded,
                    newly_revoked_keys,
                },
                deferred_split_session_tier,
            ))
        }
        .await;
        match result {
            Ok((outcome, deferred_split_session_tier)) => {
                #[cfg(test)]
                if fail_commit_for_test {
                    let injected = NexusError::Store("injected binding commit failure".into());
                    let _ = tx.rollback(&injected).await;
                    return Err(injected);
                }
                tx.commit().await?;
                if let Some(effective_tier) = deferred_split_session_tier {
                    self.store
                        .conn
                        .execute(
                            "UPDATE sessions SET tier = ?1 WHERE agent_id = ?2",
                            params![effective_tier, core.unwrap_or(&agent_id)],
                        )
                        .await
                        .map_err(|e| {
                            NexusError::Store(format!(
                                "session binding committed, but failed to update live session tier: {e}"
                            ))
                        })?;
                }
                Ok(outcome)
            }
            Err(error) => match tx.rollback(&error).await {
                Ok(()) => Err(error),
                Err(rollback_err) => Err(rollback_err),
            },
        }
    }
    /// Clear `pending_hub_reset_version` only if it still equals `confirmed_version`, ensuring a
    /// slower confirmation for an older downgrade can never wipe out a newer downgrade's marker.
    /// Returns `true` if a row was cleared.
    pub async fn clear_pending_hub_reset_if_version(
        &self,
        agent_id: &str,
        confirmed_version: i64,
    ) -> Result<bool, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let changed = self
            .store
            .execute_identity_parameterized_write(
                "session_binding_clear_pending_hub_reset",
                "UPDATE session_bindings \
                 SET pending_hub_reset_version = NULL \
                 WHERE agent_id = ?1 AND pending_hub_reset_version = ?2",
                params![agent_id, confirmed_version],
            )
            .await?;
        Ok(changed > 0)
    }

    /// Delete a brand-new unattached binding row if initial creation failed Hub auth sync before
    /// any session ever attached, so a failed `create` leaves no stale row in `session_bindings`.
    /// Guards on exact `status`, `tier_version`, and `updated_at` so a concurrently updated or
    /// attached row is never deleted.
    pub async fn delete_unattached_at_version(
        &self,
        agent_id: &str,
        status: &str,
        tier_version: i64,
        updated_at: i64,
    ) -> Result<bool, NexusError> {
        let agent_id = validate_binding_agent_id(agent_id)?;
        let changed = self
            .store
            .execute_identity_parameterized_write(
                "session_binding_delete_unattached_at_version",
                "DELETE FROM session_bindings \
                 WHERE agent_id = ?1 AND active_session_id IS NULL \
                   AND status = ?2 AND tier_version = ?3 AND updated_at = ?4",
                params![agent_id, status, tier_version, updated_at],
            )
            .await?;
        Ok(changed > 0)
    }
}

async fn query_binding_tx(
    tx: &crate::state::WriteTxn,
    agent_id: &str,
) -> Result<Option<SessionBindingRow>, NexusError> {
    let mut rows = tx
        .query(
            "SELECT agent_id, active_session_id, status, key_id, public_key, \
                    revoked_key_ids_json, tier, tier_version, tier_updated_at, \
                    tier_signed_by, tier_signature, scopes_json, updated_at, \
                    pending_hub_reset_version \
             FROM session_bindings WHERE agent_id = ?1",
            params![agent_id],
        )
        .await?;
    match rows.next().await.map_err(store_err)? {
        Some(row) => Ok(Some(row_to_binding(&row)?)),
        None => Ok(None),
    }
}

fn row_to_binding(row: &libsql::Row) -> Result<SessionBindingRow, NexusError> {
    let agent_id = get_text(row, 0)?;
    let active_session_id = get_opt_text(row, 1)?;
    let status = SessionBindingStatus::parse(&get_text(row, 2)?)?;
    let key_id = get_opt_text(row, 3)?;
    let public_key = get_opt_text(row, 4)?;
    let revoked_raw = get_text(row, 5)?;
    let revoked_key_ids: Vec<String> = serde_json::from_str(&revoked_raw)
        .map_err(|e| NexusError::Store(format!("corrupt session_bindings.revoked_key_ids_json: {e}")))?;
    let tier = IdentityTierLevel::parse(&get_text(row, 6)?)?;
    let tier_version = get_opt_int(row, 7)?.unwrap_or(0);
    let tier_updated_at = get_opt_text(row, 8)?;
    let tier_signed_by = get_opt_text(row, 9)?;
    let tier_signature = get_opt_text(row, 10)?;
    let scopes_raw = get_text(row, 11)?;
    let scopes: Vec<String> = serde_json::from_str(&scopes_raw)
        .map_err(|e| NexusError::Store(format!("corrupt session_bindings.scopes_json: {e}")))?;
    let updated_at = get_opt_int(row, 12)?.unwrap_or(0);
    let pending_hub_reset_version = get_opt_int(row, 13)?;
    Ok(SessionBindingRow {
        agent_id,
        active_session_id,
        status,
        key_id,
        public_key,
        revoked_key_ids,
        tier,
        tier_version,
        tier_updated_at,
        tier_signed_by,
        tier_signature,
        scopes,
        updated_at,
        pending_hub_reset_version,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    fn test_operator_key(seed: u8) -> (SigningKey, [u8; 32]) {
        let sk = SigningKey::from_bytes(&[seed; 32]);
        let pk = sk.verifying_key().to_bytes();
        (sk, pk)
    }

    fn sign_tier(
        sk: &SigningKey,
        agent_id: &str,
        level: &str,
        version: i64,
        updated_at: &str,
    ) -> SignedTierPayload {
        let pk = sk.verifying_key().to_bytes();
        let signed_by = operator_key_fingerprint(&pk);
        let mut payload = SignedTierPayload {
            level: level.to_string(),
            version,
            updated_at: updated_at.to_string(),
            signed_by,
            signature: String::new(),
        };
        let msg = canonical_tier_message(agent_id, &payload);
        let sig = sk.sign(msg.as_bytes());
        payload.signature = URL_SAFE_NO_PAD.encode(sig.to_bytes());
        payload
    }

    #[tokio::test]
    async fn set_detach_archive_and_signed_tier_monotonicity() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let repo = SessionBindings::new(&store);
        let (op_sk, op_pk) = test_operator_key(7);
        let (_, agent_pk1) = test_operator_key(11);
        let (_, agent_pk2) = test_operator_key(12);
        let agent_id = "agt_01JFX9K2M4N6P8Q0R2S4T6V8W0";

        // 1. Bind active session
        let b = repo.set(agent_id, "s_1", 1000).await.unwrap();
        assert_eq!(b.status, SessionBindingStatus::Active);
        assert_eq!(b.active_session_id.as_deref(), Some("s_1"));

        // 2. Detach with wrong session is a no-op
        let still = repo.detach(agent_id, "s_other", 1001).await.unwrap().unwrap();
        assert_eq!(still.status, SessionBindingStatus::Active);
        assert_eq!(still.active_session_id.as_deref(), Some("s_1"));

        // 3. Detach with matching session goes offline
        let off = repo.detach(agent_id, "s_1", 1002).await.unwrap().unwrap();
        assert_eq!(off.status, SessionBindingStatus::Offline);
        assert_eq!(off.active_session_id, None);

        // 4. update_auth with valid operator signature -> privileged (version 1)
        let req1 = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk1)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "privileged", 1, "2026-12-14T10:00:00Z"),
        };
        let out1 = repo.update_auth(&req1, &op_pk, 1003).await.unwrap();
        assert_eq!(out1.binding.tier, IdentityTierLevel::Privileged);
        assert_eq!(out1.binding.effective_tier(), Tier::Admin);
        assert_eq!(out1.binding.tier_version, 1);

        // 5. Tampered signature or wrong operator key fails closed
        let mut bad_sig = req1.clone();
        bad_sig.signed_tier = sign_tier(&op_sk, agent_id, "agent", 2, "2026-12-14T10:01:00Z");
        bad_sig.signed_tier.level = "privileged".into();
        assert!(repo.update_auth(&bad_sig, &op_pk, 1004).await.is_err());

        let (other_sk, _) = test_operator_key(99);
        let mut wrong_op = req1.clone();
        wrong_op.signed_tier = sign_tier(&other_sk, agent_id, "agent", 2, "2026-12-14T10:01:00Z");
        assert!(repo.update_auth(&wrong_op, &op_pk, 1004).await.is_err());

        // 6. Downgrade to restricted (version 2) + key rotation revoking key_1
        let req2 = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_2".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk2)),
            revoked_key_ids: vec!["key_1".into()],
            signed_tier: sign_tier(&op_sk, agent_id, "restricted", 2, "2026-12-14T10:02:00Z"),
        };
        let out2 = repo.update_auth(&req2, &op_pk, 1005).await.unwrap();
        assert!(out2.tier_downgraded);
        assert_eq!(out2.binding.tier, IdentityTierLevel::Restricted);
        assert_eq!(out2.binding.effective_tier(), Tier::Agent);
        assert_eq!(
            out2.binding.scopes,
            vec!["agent:read", "message:read", "search:read"]
        );
        assert_eq!(out2.newly_revoked_keys, vec!["key_1".to_string()]);
        assert!(out2.binding.is_key_revoked("key_1"));

        // 7. Rollback to version 1 fails closed
        assert!(repo.update_auth(&req1, &op_pk, 1006).await.is_err());

        // 8. Reusing revoked key_1 fails closed even with version 3
        let req3 = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk1)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "agent", 3, "2026-12-14T10:03:00Z"),
        };
        assert!(repo.update_auth(&req3, &op_pk, 1007).await.is_err());

        // 9. Archive clears active session and refuses subsequent set
        let arch = repo.archive(agent_id, 1008).await.unwrap();
        assert_eq!(arch.status, SessionBindingStatus::Archived);
        assert_eq!(arch.active_session_id, None);
        assert!(repo.set(agent_id, "s_2", 1009).await.is_err());
    }

    #[tokio::test]
    async fn update_auth_rolls_back_binding_when_sessions_update_fails() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let repo = SessionBindings::new(&store);
        let (op_sk, op_pk) = test_operator_key(11);
        let (_, agent_pk) = test_operator_key(12);
        let agent_id = "agt_txn_rollback";

        store
            .conn
            .execute(
                "INSERT INTO sessions (session_id, name, agent, kind, tier, agent_id, presence, paused, created_at, project) \
                 VALUES ('s_txn', 'txn-agent', 'test-agent', 'agent', 'admin', ?1, 'online', 0, 1000, 'default')",
                params![agent_id],
            )
            .await
            .unwrap();

        let initial = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "privileged", 1, "2026-12-14T10:00:00Z"),
        };
        repo.update_auth(&initial, &op_pk, 1001).await.unwrap();

        // Inject a write failure on `sessions` tier sync.
        store
            .conn
            .execute(
                "CREATE TRIGGER fail_session_tier_update BEFORE UPDATE ON sessions \
                 BEGIN SELECT RAISE(ABORT, 'injected session update failure'); END",
                (),
            )
            .await
            .unwrap();

        let downgrade = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "agent", 2, "2026-12-14T10:01:00Z"),
        };
        assert!(
            repo.update_auth(&downgrade, &op_pk, 1002).await.is_err(),
            "update_auth must fail when live session tier update fails"
        );

        let after = repo.get(agent_id).await.unwrap().unwrap();
        assert_eq!(after.tier, IdentityTierLevel::Privileged);
        assert_eq!(after.tier_version, 1);
    }

    #[tokio::test]
    async fn split_authority_upgrade_keeps_old_session_tier_when_commit_fails() {
        let transport = Store::open(":memory:").await.unwrap();
        transport.migrate().await.unwrap();
        let identity = std::sync::Arc::new(Store::open(":memory:").await.unwrap());
        identity.migrate().await.unwrap();
        let split = Store::with_identity_authority(&transport, identity);
        let repo = SessionBindings::new(&split);
        let (op_sk, op_pk) = test_operator_key(21);
        let (_, agent_pk) = test_operator_key(22);
        let agent_id = "agt_split_upgrade";

        transport
            .conn
            .execute(
                "INSERT INTO sessions (session_id, name, agent, kind, tier, agent_id, presence, paused, created_at, project) \
                 VALUES ('s_split', 'split-agent', 'test-agent', 'agent', 'agent', ?1, 'online', 0, 1000, 'default')",
                params![agent_id],
            )
            .await
            .unwrap();

        let initial = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "agent", 1, "2026-12-14T10:00:00Z"),
        };
        repo.update_auth(&initial, &op_pk, 1001).await.unwrap();

        let upgrade = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "privileged", 2, "2026-12-14T10:01:00Z"),
        };
        assert!(
            repo.update_auth_with_commit(&upgrade, &op_pk, 1002, None, true)
                .await
                .is_err(),
            "failed commit must report error"
        );

        // Neither the binding nor the live session row may advance to admin/privileged.
        let binding_after = repo.get(agent_id).await.unwrap().unwrap();
        assert_eq!(binding_after.tier, IdentityTierLevel::Agent);
        assert_eq!(binding_after.tier_version, 1);

        let mut rows = transport
            .conn
            .query(
                "SELECT tier FROM sessions WHERE session_id = 's_split'",
                (),
            )
            .await
            .unwrap();
        let tier: String = rows.next().await.unwrap().unwrap().get(0).unwrap();
        assert_eq!(
            tier, "agent",
            "live session must not gain admin tier when binding commit fails"
        );
    }

    #[tokio::test]
    async fn pending_hub_reset_commits_atomically_survives_restart_and_clears_by_version() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = std::env::temp_dir().join(format!(
            "nexus-sb-reset-{}-{unique}.db",
            std::process::id()
        ));
        let db_str = db_path.to_str().unwrap();
        let (op_sk, op_pk) = test_operator_key(31);
        let (_, agent_pk) = test_operator_key(32);
        let agent_id = "agt_reset_replay";

        // 1. First boot: privileged v1 -> downgrade to agent v2 records pending_hub_reset_version=2
        //    atomically inside the same transaction.
        let first_downgrade_request = {
            let store = Store::open(db_str).await.unwrap();
            store.migrate().await.unwrap();
            let repo = SessionBindings::new(&store);
            let initial_privileged = UpdateSessionBindingAuth {
                agent_id: agent_id.into(),
                key_id: Some("key_1".into()),
                public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
                revoked_key_ids: vec![],
                signed_tier: sign_tier(&op_sk, agent_id, "privileged", 1, "2026-12-14T10:00:00Z"),
            };
            let out1 = repo.update_auth(&initial_privileged, &op_pk, 1001).await.unwrap();
            assert_eq!(out1.binding.pending_hub_reset_version, None);

            let downgrade_to_agent = UpdateSessionBindingAuth {
                agent_id: agent_id.into(),
                key_id: Some("key_1".into()),
                public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
                revoked_key_ids: vec![],
                signed_tier: sign_tier(&op_sk, agent_id, "agent", 2, "2026-12-14T10:01:00Z"),
            };
            let out2 = repo.update_auth(&downgrade_to_agent, &op_pk, 1002).await.unwrap();
            assert!(out2.tier_downgraded);
            assert_eq!(out2.binding.pending_hub_reset_version, Some(2));
            downgrade_to_agent
        };

        // 2. Simulated daemon restart: reopen Store from disk. Marker is still present, survives
        //    an idempotent retry of v2, AND survives a subsequent upgrade to v3.
        let store = Store::open(db_str).await.unwrap();
        store.migrate().await.unwrap();
        let repo = SessionBindings::new(&store);
        let reloaded = repo.get(agent_id).await.unwrap().unwrap();
        assert_eq!(reloaded.pending_hub_reset_version, Some(2));

        let replay = repo.update_auth(&first_downgrade_request, &op_pk, 1003).await.unwrap();
        assert!(!replay.tier_downgraded);
        assert_eq!(replay.binding.pending_hub_reset_version, Some(2));

        let subsequent_upgrade_request = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "privileged", 3, "2026-12-14T10:02:00Z"),
        };
        let out3 = repo.update_auth(&subsequent_upgrade_request, &op_pk, 1004).await.unwrap();
        assert!(!out3.tier_downgraded);
        assert_eq!(out3.binding.pending_hub_reset_version, Some(2));

        // 3. A second downgrade (v4) supersedes pending_hub_reset_version=2 -> 4. A late
        //    confirmation for v2 MUST NOT clear v4.
        let second_downgrade_request = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "restricted", 4, "2026-12-14T10:03:00Z"),
        };
        let out4 = repo.update_auth(&second_downgrade_request, &op_pk, 1005).await.unwrap();
        assert_eq!(out4.binding.pending_hub_reset_version, Some(4));

        assert!(!repo.clear_pending_hub_reset_if_version(agent_id, 2).await.unwrap());
        assert_eq!(
            repo.get(agent_id).await.unwrap().unwrap().pending_hub_reset_version,
            Some(4)
        );

        assert!(repo.clear_pending_hub_reset_if_version(agent_id, 4).await.unwrap());
        assert_eq!(
            repo.get(agent_id).await.unwrap().unwrap().pending_hub_reset_version,
            None
        );
        drop(store);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(format!("{db_str}-wal"));
        let _ = std::fs::remove_file(format!("{db_str}-shm"));
    }

    #[tokio::test]
    async fn delete_unattached_at_version_matches_exact_offline_row_only() {
        let store = Store::open(":memory:").await.unwrap();
        store.migrate().await.unwrap();
        let repo = SessionBindings::new(&store);
        let (op_sk, op_pk) = test_operator_key(41);
        let (_, agent_pk) = test_operator_key(42);
        let agent_id = "agt_offline_rollback";

        let initial = UpdateSessionBindingAuth {
            agent_id: agent_id.into(),
            key_id: Some("key_1".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id, "agent", 1, "2026-12-14T10:00:00Z"),
        };
        let out = repo.update_auth(&initial, &op_pk, 2001).await.unwrap();
        assert_eq!(out.binding.status, SessionBindingStatus::Offline);
        assert_eq!(out.binding.active_session_id, None);
        assert_eq!(out.binding.updated_at, 2001);

        // Wrong status, version, or updated_at must NOT delete the newly inserted row.
        assert!(!repo
            .delete_unattached_at_version(agent_id, "active", 1, 2001)
            .await
            .unwrap());
        assert!(!repo
            .delete_unattached_at_version(agent_id, "offline", 2, 2001)
            .await
            .unwrap());
        assert!(!repo
            .delete_unattached_at_version(agent_id, "offline", 1, 2002)
            .await
            .unwrap());
        assert!(repo.get(agent_id).await.unwrap().is_some());

        // Attached row must NOT be deleted even with matching metadata.
        repo.set(agent_id, "s_attached", 2001).await.unwrap();
        assert!(!repo
            .delete_unattached_at_version(agent_id, "active", 1, 2001)
            .await
            .unwrap());
        assert!(!repo
            .delete_unattached_at_version(agent_id, "offline", 1, 2001)
            .await
            .unwrap());

        // Fresh unattached offline row deletes cleanly on exact match.
        let agent_id_2 = "agt_offline_rollback_2";
        let initial_2 = UpdateSessionBindingAuth {
            agent_id: agent_id_2.into(),
            key_id: Some("key_2".into()),
            public_key: Some(URL_SAFE_NO_PAD.encode(agent_pk)),
            revoked_key_ids: vec![],
            signed_tier: sign_tier(&op_sk, agent_id_2, "agent", 1, "2026-12-14T10:00:00Z"),
        };
        let out_2 = repo.update_auth(&initial_2, &op_pk, 3001).await.unwrap();
        assert!(repo
            .delete_unattached_at_version(
                &out_2.binding.agent_id,
                out_2.binding.status.as_str(),
                out_2.binding.tier_version,
                out_2.binding.updated_at,
            )
            .await
            .unwrap());
        assert!(repo.get(agent_id_2).await.unwrap().is_none());
    }
}
