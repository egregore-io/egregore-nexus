//! Agent-bound hub bearer token issuance, SHA-256 verification, restart persistence, and revocation.
//!
//! Raw tokens are generated with OS randomness (`nxmcp_<64-hex>`), returned once to the launcher,
//! and stored ONLY as SHA-256 digests (in memory and, when configured, in `0600` `tokens.json`)
//! so raw bearer tokens never appear on disk, in debug dumps, or in logs.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::types::{CallerOrigin, HubError, VerifiedCaller};

/// Prefix for agent-bound hub tokens.
pub const HUB_TOKEN_PREFIX: &str = "nxmcp_";

/// Prefix for short-lived, single-use, tool-bound Hub -> Gateway forwarding proofs.
pub const HUB_FORWARD_PROOF_PREFIX: &str = "nxgr_";

/// Lifetime of a Hub -> Gateway forwarding proof (in-memory only, never persisted to disk).
pub const FORWARD_PROOF_TTL: Duration = Duration::from_secs(30);

/// Maximum number of concurrent in-flight forwarding proofs retained in memory.
const MAX_FORWARD_PROOFS: usize = 4096;

#[derive(Debug, Clone)]
struct ForwardProofRecord {
    agent_id: String,
    session_id: String,
    incarnation_id: String,
    tool_id: String,
    expires_at: Instant,
}

/// In-memory store of short-lived, single-use, tool-bound forwarding proofs minted by the Hub
/// immediately before forwarding Gateway-owned bus reads (`history`, `read`, `search`) and
/// verified by the Gateway over `hub.sock` (`grants.verify_forward`).
#[derive(Debug, Default)]
pub struct ForwardProofStore {
    entries: Mutex<HashMap<[u8; 32], ForwardProofRecord>>,
}

impl ForwardProofStore {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Mint a fresh single-use proof bound to `(caller.agent_id, caller.session_id,
    /// caller.incarnation_id, tool_id)`.
    pub fn mint(&self, caller: &VerifiedCaller, tool_id: &str) -> String {
        let mut raw_bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut raw_bytes);
        let proof = format!("{HUB_FORWARD_PROOF_PREFIX}{}", hex::encode(raw_bytes));
        let digest = sha256_bytes(proof.as_bytes());
        let now = Instant::now();
        let record = ForwardProofRecord {
            agent_id: caller.agent_id.clone(),
            session_id: caller.session_id.clone(),
            incarnation_id: caller.incarnation_id.clone(),
            tool_id: tool_id.to_string(),
            expires_at: now + FORWARD_PROOF_TTL,
        };
        let mut guard = self.entries.lock().expect("forward proof lock poisoned");
        guard.retain(|_, v| v.expires_at > now);
        if guard.len() >= MAX_FORWARD_PROOFS {
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.expires_at)
                .map(|(k, _)| *k)
            {
                guard.remove(&oldest_key);
            }
        }
        guard.insert(digest, record);
        proof
    }

    /// Consume a single-use proof, returning `(agent_id, session_id, incarnation_id)` only if it
    /// exists, has not expired, and was minted for `expected_tool`.
    pub fn consume(&self, raw_proof: &str, expected_tool: &str) -> Option<(String, String, String)> {
        if !raw_proof.starts_with(HUB_FORWARD_PROOF_PREFIX) {
            return None;
        }
        let digest = sha256_bytes(raw_proof.as_bytes());
        let now = Instant::now();
        let mut guard = self.entries.lock().expect("forward proof lock poisoned");
        guard.retain(|_, v| v.expires_at > now);
        let record = guard.remove(&digest)?;
        if record.expires_at <= now || record.tool_id != expected_tool {
            return None;
        }
        Some((record.agent_id, record.session_id, record.incarnation_id))
    }

    /// Best-effort discard of an unused proof (e.g., when a Gateway TCP connection fails before
    /// the request is delivered).
    pub fn revoke(&self, raw_proof: &str) {
        if !raw_proof.starts_with(HUB_FORWARD_PROOF_PREFIX) {
            return;
        }
        let digest = sha256_bytes(raw_proof.as_bytes());
        if let Ok(mut guard) = self.entries.lock() {
            guard.remove(&digest);
        }
    }
}

/// Request to issue an incarnation-bound token for one local agent session.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueTokenRequest {
    pub agent_id: String,
    pub session_id: String,
    pub incarnation_id: String,
    pub name: String,
    pub project: String,
    #[serde(default = "default_role", deserialize_with = "deserialize_role_or_default")]
    pub role: String,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub client_key: Option<String>,
    #[serde(default)]
    pub tier: Option<String>,
    #[serde(default)]
    pub tier_version: Option<u64>,
}

impl fmt::Debug for IssueTokenRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssueTokenRequest")
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("incarnation_id", &self.incarnation_id)
            .field("name", &self.name)
            .field("project", &self.project)
            .field("role", &self.role)
            .field("harness", &self.harness)
            .field("client_key", &self.client_key.as_ref().map(|_| "[REDACTED]"))
            .field("tier", &self.tier)
            .field("tier_version", &self.tier_version)
            .finish()
    }
}

fn default_role() -> String {
    "agent".to_string()
}

fn deserialize_role_or_default<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match Option::<String>::deserialize(deserializer)? {
        Some(role) => {
            let trimmed = role.trim();
            if trimmed.is_empty() {
                Ok(default_role())
            } else {
                Ok(trimmed.to_string())
            }
        }
        None => Ok(default_role()),
    }
}

/// Token issuance response returned once to the caller/launcher.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedToken {
    pub token: String,
    pub caller: VerifiedCaller,
}

/// Request to revoke one or more tokens by raw token, session ID, or incarnation ID.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RevokeTokenRequest {
    pub token: Option<String>,
    pub session_id: Option<String>,
    pub agent_id: Option<String>,
    pub incarnation_id: Option<String>,
    pub key_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedTokenStore {
    version: u32,
    /// `hex(sha256(raw_token))` -> `VerifiedCaller` (never raw bearer tokens).
    digests: BTreeMap<String, VerifiedCaller>,
}

/// Registry of active agent-bound hub tokens indexed by SHA-256 digest with optional atomic
/// `0600` disk persistence so surviving harness sessions recover cleanly across hub restarts.
pub struct TokenRegistry {
    node_name: String,
    /// `sha256(raw_token)` -> `VerifiedCaller`
    tokens: RwLock<HashMap<[u8; 32], VerifiedCaller>>,
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
}

impl TokenRegistry {
    pub fn new(node_name: impl Into<String>) -> Self {
        Self {
            node_name: node_name.into(),
            tokens: RwLock::new(HashMap::new()),
            persist_path: None,
            persist_lock: Mutex::new(()),
        }
    }

    /// Open a persistent token digest store backed by `path` (`0600` JSON of SHA-256 digests).
    /// Fails honestly if an existing file is unreadable or corrupt rather than silently wiping
    /// active tokens.
    pub fn from_file(node_name: impl Into<String>, path: PathBuf) -> Result<Self, HubError> {
        let mut map = HashMap::new();
        if path.exists() {
            let raw = std::fs::read_to_string(&path).map_err(|err| {
                HubError::Internal(format!(
                    "failed to read persisted token store '{}': {err}",
                    path.display()
                ))
            })?;
            let parsed: PersistedTokenStore = serde_json::from_str(&raw).map_err(|err| {
                HubError::Internal(format!(
                    "corrupt persisted token store '{}': {err}",
                    path.display()
                ))
            })?;
            for (hex_digest, caller) in parsed.digests {
                let bytes = hex::decode(hex_digest.trim()).map_err(|_| {
                    HubError::Internal("invalid hex digest in persisted token store".into())
                })?;
                if bytes.len() != 32 {
                    return Err(HubError::Internal(
                        "invalid digest length in persisted token store".into(),
                    ));
                }
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&bytes);
                map.insert(arr, caller);
            }
        }
        Ok(Self {
            node_name: node_name.into(),
            tokens: RwLock::new(map),
            persist_path: Some(path),
            persist_lock: Mutex::new(()),
        })
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    fn persist_snapshot_locked(
        &self,
        snapshot: &HashMap<[u8; 32], VerifiedCaller>,
    ) -> Result<(), HubError> {
        let Some(path) = &self.persist_path else {
            return Ok(());
        };
        let mut digests = BTreeMap::new();
        for (digest, caller) in snapshot {
            digests.insert(hex::encode(digest), caller.clone());
        }
        let doc = PersistedTokenStore {
            version: 1,
            digests,
        };
        let bytes = serde_json::to_vec_pretty(&doc)
            .map_err(|err| HubError::Internal(format!("serialize token store: {err}")))?;
        write_private_atomic(path, &bytes)
            .map_err(|err| HubError::Internal(format!("persist token store: {err}")))
    }

    /// Issue a fresh random hub token bound to `(agent_id, session_id, incarnation_id)`.
    /// Persists digest state BEFORE committing in memory so persistence failures fail honestly.
    /// Honors authoritative `req.tier` and `req.tier_version` (validated fail-closed) when
    /// supplied by the daemon at launch/revive time.
    pub fn issue(&self, req: IssueTokenRequest) -> Result<IssuedToken, HubError> {
        let normalized_tier = match req.tier.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            None => None,
            Some(raw) => {
                let lower = raw.to_ascii_lowercase();
                let mapped = match lower.as_str() {
                    "admin" | "privileged" => "privileged",
                    "agent" => "agent",
                    "restricted" => "restricted",
                    "system" => "system",
                    _ => {
                        return Err(HubError::InvalidArguments(format!(
                            "invalid tier '{raw}' on tokens.issue"
                        )));
                    }
                };
                Some(mapped.to_string())
            }
        };
        let tier_version = req.tier_version;
        self.issue_with_identity(req, None, normalized_tier, tier_version, None)
    }

    /// Issue a fresh random hub token with optional Seam 3 verified identity metadata.
    pub fn issue_with_identity(
        &self,
        req: IssueTokenRequest,
        sender_kind: Option<String>,
        tier: Option<String>,
        tier_version: Option<u64>,
        key_id: Option<String>,
    ) -> Result<IssuedToken, HubError> {
        let mut raw_bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut raw_bytes);
        let token = format!("{HUB_TOKEN_PREFIX}{}", hex::encode(raw_bytes));
        let digest = sha256_bytes(token.as_bytes());
        let client_key = req
            .client_key
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty());
        if client_key
            .as_deref()
            .is_some_and(|k| k.starts_with("sha256:"))
        {
            return Err(HubError::InvalidArguments(
                "clientKey must be a plaintext client key, not a stored sha256: digest".into(),
            ));
        }
        let caller = VerifiedCaller {
            agent_id: req.agent_id,
            session_id: req.session_id,
            incarnation_id: req.incarnation_id,
            name: req.name,
            project: req.project,
            role: req.role,
            origin: CallerOrigin::Local,
            node: self.node_name.clone(),
            client_key,
            sender_kind: sender_kind.unwrap_or_else(|| "agent".to_string()),
            tier: tier.unwrap_or_else(|| "agent".to_string()),
            tier_version: tier_version.unwrap_or(0),
            key_id,
        };

        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        next.insert(digest, caller.clone());
        self.persist_snapshot_locked(&next)?;
        *self.tokens.write().expect("token registry lock poisoned") = next;
        Ok(IssuedToken { token, caller })
    }

    /// Verify a presented bearer token and return its bound `VerifiedCaller`.
    pub fn verify(&self, raw_token: &str) -> Option<VerifiedCaller> {
        if !raw_token.starts_with(HUB_TOKEN_PREFIX) {
            return None;
        }
        let digest = sha256_bytes(raw_token.as_bytes());
        let guard = self.tokens.read().expect("token registry lock poisoned");
        guard.get(&digest).cloned()
    }

    /// Revoke a specific raw token; persists before committing so revoked tokens never resurrect.
    pub fn revoke_token(&self, raw_token: &str) -> Result<Option<VerifiedCaller>, HubError> {
        let digest = sha256_bytes(raw_token.as_bytes());
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let removed = next.remove(&digest);
        if removed.is_some() {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(removed)
    }

    /// Revoke all tokens bound to `session_id`; persists before committing.
    pub fn revoke_by_session(&self, session_id: &str) -> Result<Vec<VerifiedCaller>, HubError> {
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let mut removed = Vec::new();
        next.retain(|_, caller| {
            if caller.session_id == session_id {
                removed.push(caller.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(removed)
    }

    /// Revoke all tokens bound to `(agent_id, incarnation_id)`; persists before committing.
    pub fn revoke_by_incarnation(
        &self,
        agent_id: &str,
        incarnation_id: &str,
    ) -> Result<Vec<VerifiedCaller>, HubError> {
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let mut removed = Vec::new();
        next.retain(|_, caller| {
            if caller.agent_id == agent_id && caller.incarnation_id == incarnation_id {
                removed.push(caller.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(removed)
    }

    /// Return the distinct immutable `agent_id`s currently holding active Hub tokens.
    pub fn list_agent_ids(&self) -> Vec<String> {
        let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for caller in self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .values()
        {
            ids.insert(caller.agent_id.clone());
        }
        ids.into_iter().collect()
    }

    /// Revoke all tokens bound to `agent_id` (used when an agent identity is archived).
    pub fn revoke_by_agent(&self, agent_id: &str) -> Result<Vec<VerifiedCaller>, HubError> {
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let mut removed = Vec::new();
        next.retain(|_, caller| {
            if caller.agent_id == agent_id {
                removed.push(caller.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(removed)
    }

    /// Revoke all tokens bound to `(agent_id, key_id)` immediately on key rotation.
    pub fn revoke_by_agent_key(
        &self,
        agent_id: &str,
        key_id: &str,
    ) -> Result<Vec<VerifiedCaller>, HubError> {
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let mut removed = Vec::new();
        next.retain(|_, caller| {
            if caller.agent_id == agent_id && caller.key_id.as_deref() == Some(key_id) {
                removed.push(caller.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(removed)
    }

    /// Update live `(tier, tier_version)` for all active tokens of `agent_id` so downgrades apply
    /// on the very next request without waiting for a session restart.
    pub fn update_agent_tier(
        &self,
        agent_id: &str,
        tier: &str,
        tier_version: u64,
    ) -> Result<usize, HubError> {
        let _plock = self.persist_lock.lock().expect("token persist lock poisoned");
        let mut next = self
            .tokens
            .read()
            .expect("token registry lock poisoned")
            .clone();
        let mut updated = 0usize;
        for caller in next.values_mut() {
            if caller.agent_id == agent_id && tier_version >= caller.tier_version {
                caller.tier = tier.to_string();
                caller.tier_version = tier_version;
                updated += 1;
            }
        }
        if updated > 0 {
            self.persist_snapshot_locked(&next)?;
            *self.tokens.write().expect("token registry lock poisoned") = next;
        }
        Ok(updated)
    }

    pub fn active_count(&self) -> usize {
        self.tokens
            .read()
            .expect("token registry lock poisoned")
            .len()
    }

    /// Look up the live (non-revoked) [`VerifiedCaller`] bound to `(agent_id, session_id,
    /// incarnation_id)` so Gateway forwarding verification reflects live revocations and tier
    /// downgrades immediately.
    pub fn find_active_caller(
        &self,
        agent_id: &str,
        session_id: &str,
        incarnation_id: &str,
    ) -> Option<VerifiedCaller> {
        let guard = self.tokens.read().expect("token registry lock poisoned");
        guard
            .values()
            .find(|caller| {
                caller.agent_id == agent_id
                    && caller.session_id == session_id
                    && caller.incarnation_id == incarnation_id
            })
            .cloned()
    }
}

/// Atomically write a private (`0600` on Unix) file using a unique sibling temporary path.
pub(crate) fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("state");
    let tmp = path.with_file_name(format!(".{file_name}.{}.tmp", Uuid::new_v4().simple()));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let write_res = (|| -> Result<(), std::io::Error> {
        let mut file = opts.open(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

/// Generate a random admin bearer token for the hub's local control plane.
pub fn generate_admin_token() -> String {
    let mut raw_bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw_bytes);
    format!("nxadm_{}", hex::encode(raw_bytes))
}

/// Constant-time comparison of two secret strings (via SHA-256 digests).
pub fn constant_time_secret_eq(a: &str, b: &str) -> bool {
    let da = sha256_bytes(a.as_bytes());
    let db = sha256_bytes(b.as_bytes());
    bool::from(da.ct_eq(&db))
}

pub(crate) fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(input);
    let out = hasher.finalize();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn issue_rejects_stored_sha256_client_key_digest() {
        let reg = TokenRegistry::new("local");
        let err = reg
            .issue(IssueTokenRequest {
                agent_id: "a_1".into(),
                session_id: "s_1".into(),
                incarnation_id: "inc_1".into(),
                name: "coldclaude".into(),
                project: "default".into(),
                role: "agent".into(),
                harness: Some("claude".into()),
                client_key: Some(
                    "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
                ),
                tier: None,
                tier_version: None,
            })
            .expect_err("stored sha256 digest must be rejected on tokens.issue");
        assert!(
            matches!(err, HubError::InvalidArguments(ref msg) if msg.contains("sha256:")),
            "expected InvalidArguments mentioning sha256:, got {err:?}"
        );
    }
}
