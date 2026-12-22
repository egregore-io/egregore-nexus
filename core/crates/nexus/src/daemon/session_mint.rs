//! T-1917 Slice 1: Cryptographic session mint protocol — per-boot in-memory operator session key,
//! Nexus-held identity mint signing keys (attested by the operator session key), signed one-ID
//! session mints, mint-bound client-key ticket verification, and full chain verification.
//!
//! Security invariants:
//! - Every mint is signed by the identity's own Ed25519 key (held by Nexus, attested by the
//!   operator session key — operator invariant).
//! - The operator session key exists in memory only and is zeroized on drop/shutdown.
//! - Private Ed25519 seeds never enter SQLite or logs; when disk persistence is enabled, seeds are
//!   written atomically to mode-0600 files under `<nexus_home>/identity-keys/`.
//! - One ID, one session: duplicate claims for an already-minted `session_id` fail with Conflict.
//! - The `client_key` is a ticket bound via SHA-256 to a specific mint, never the final authority.

use std::collections::HashMap;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use nexus_common::{now, NexusError};
use nexus_store::repos::{
    AdvanceHeadOutcome, AgentOwner, Agents, IdentityHeadRow, IdentityMintKeyRow, IdentityTierLevel,
    MintContinuityKind, MintReason, NewAgent, SessionBindings, SessionMintRow, SessionMints,
};
use nexus_store::Store;

use super::daemon_ipc::fill_csprng_bytes;

const MINT_PAYLOAD_DOMAIN: &[u8] = b"nexus-session-mint-payload-v1\0";
const MINT_SIG_DOMAIN: &[u8] = b"nexus-session-mint-v1\0";
const IDENTITY_KEY_ATTEST_DOMAIN: &[u8] = b"nexus-identity-key-attest-v1\0";
const OPERATOR_FORCE_HEAD_DOMAIN: &[u8] = b"nexus-operator-force-head-v1\0";
const MINT_TICKET_DOMAIN: &[u8] = b"nexus-mint-ticket-v1\0";
const MAX_KEY_FILE_BYTES: usize = 128;

/// Ephemeral per-boot operator session key (in-memory only, zeroized on drop).
pub struct OperatorSessionKey {
    seed: [u8; 32],
    verifying_key: VerifyingKey,
    created_at_ms: i64,
}

impl Drop for OperatorSessionKey {
    fn drop(&mut self) {
        self.seed.fill(0);
    }
}

impl OperatorSessionKey {
    pub fn generate() -> Self {
        let mut seed = [0u8; 32];
        fill_csprng_bytes(&mut seed);
        let signing = SigningKey::from_bytes(&seed);
        let verifying_key = signing.verifying_key();
        Self {
            seed,
            verifying_key,
            created_at_ms: now(),
        }
    }

    pub fn pubkey_b64(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.verifying_key.to_bytes())
    }

    pub fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    /// Sign an operator attestation binding `identity_pubkey_b64` to `agent_id`.
    pub fn attest_identity_key(
        &self,
        agent_id: &str,
        identity_pubkey_b64: &str,
        attested_at_ms: i64,
    ) -> String {
        let payload = build_identity_key_attest_payload(agent_id, identity_pubkey_b64, attested_at_ms);
        let signing = SigningKey::from_bytes(&self.seed);
        let sig = signing.sign(&payload);
        URL_SAFE_NO_PAD.encode(sig.to_bytes())
    }

    /// Sign an explicit Lens operator force-head override binding `mint_hash` and `operator_reason`.
    pub fn sign_force_head(&self, mint_hash: &str, operator_reason: &str) -> String {
        let payload = build_operator_force_head_payload(mint_hash, operator_reason);
        let signing = SigningKey::from_bytes(&self.seed);
        let sig = signing.sign(&payload);
        URL_SAFE_NO_PAD.encode(sig.to_bytes())
    }
}

struct IdentitySeedCache {
    seeds: HashMap<String, [u8; 32]>,
}

impl Drop for IdentitySeedCache {
    fn drop(&mut self) {
        for seed in self.seeds.values_mut() {
            seed.fill(0);
        }
    }
}

/// Request to mint one signed session record.
#[derive(Debug, Clone)]
pub struct MintSessionInput {
    pub session_id: String,
    pub agent_id: String,
    pub harness: String,
    pub reason: MintReason,
    pub continuity_kind: MintContinuityKind,
    pub continuity_point: Option<String>,
    pub prev_mint_hash: Option<String>,
    pub forked_from_agent_id: Option<String>,
    pub forked_from_session_id: Option<String>,
    pub forked_at_point: Option<String>,
    /// Optional plaintext `client_key` to bind as a SHA-256 ticket digest on the mint.
    pub client_key: Option<String>,
    pub minted_at_ms: Option<i64>,
}

/// Request to advance an identity's head session via atomic CAS succession (T-1917 Slice 2).
#[derive(Debug, Clone)]
pub struct SucceedHeadInput {
    pub session_id: String,
    pub agent_id: String,
    pub harness: String,
    pub reason: MintReason,
    pub continuity_kind: MintContinuityKind,
    pub continuity_point: Option<String>,
    /// Optional explicit expected predecessor mint id for strict CAS. If `None`, uses the current
    /// head mint id (if any) read prior to signing, still verified atomically inside the CAS txn.
    pub expected_prev_mint_id: Option<String>,
    pub client_key: Option<String>,
    pub minted_at_ms: Option<i64>,
}

/// Request for an explicit Lens-click operator force-head override signed with `OperatorSessionKey`.
#[derive(Debug, Clone)]
pub struct ForceHeadInput {
    pub session_id: String,
    pub agent_id: String,
    pub harness: String,
    pub operator_reason: String,
    pub continuity_kind: MintContinuityKind,
    pub continuity_point: Option<String>,
    pub expected_prev_mint_id: Option<String>,
    pub client_key: Option<String>,
    pub minted_at_ms: Option<i64>,
}

/// Receipt returned by [`SessionMintService::succeed_head`] and [`SessionMintService::force_head`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadSuccessionReceipt {
    pub mint: SessionMintRow,
    pub outcome: AdvanceHeadOutcome,
    pub enforced: bool,
}

/// Input to T-1917 Slice 3 auto-adoption vs fork classification when a copy of a conversation
/// appears for `original_agent_id`.
#[derive(Debug, Clone)]
pub struct CopyClassificationInput {
    pub original_agent_id: String,
    pub candidate_session_id: String,
    pub harness: String,
    /// True if the original head session/process is still alive; an alive original ALWAYS forces a
    /// fork (never auto-adopted).
    pub original_alive: bool,
    pub continuity_kind: MintContinuityKind,
    /// Continuity point (e.g. native thread head or PACT revision) presented by the candidate copy.
    pub presented_continuity_point: Option<String>,
    /// Last verified continuity point where the dead original ended.
    pub expected_last_continuity_point: Option<String>,
    pub client_key: Option<String>,
    pub fork_name_hint: Option<String>,
    pub minted_at_ms: Option<i64>,
}

/// Classification outcome for [`SessionMintService::classify_copy_or_adopt`] (T-1917 Slice 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "disposition", rename_all = "snake_case")]
pub enum CopyResolution {
    /// Original was dead, mint chain passed all checks, continuity matched the exact end point,
    /// and CAS won -> candidate was adopted as the identity's successor head.
    AdoptedSuccessor { receipt: HeadSuccessionReceipt },
    /// Candidate is a fork, but `enforce_fork_isolation == false` (log-only default): zero writes,
    /// zero kills, zero retirements; reports what fork identity/tier/grants would be materialized.
    WouldFork {
        original_agent_id: String,
        candidate_session_id: String,
        fork_reason: String,
        inherited_tier: String,
        inherited_scopes: Vec<String>,
    },
    /// Candidate was isolated into its own durable fork identity starting with the original's tier
    /// and grants (`forked_from_*` provenance recorded on its signed `MintReason::Fork` mint;
    /// original identity head left completely untouched).
    Forked {
        fork_agent_id: String,
        original_agent_id: String,
        fork_reason: String,
        inherited_tier: String,
        inherited_scopes: Vec<String>,
        inherited_grants_from_agent_id: String,
        mint: SessionMintRow,
    },
}

/// Outcome of wrapping an unminted session at the lowest tier (`IdentityTierLevel::Restricted`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "disposition", rename_all = "snake_case")]
pub enum UnmintedWrapOutcome {
    /// Log-only (`enforce_fork_isolation == false`): zero writes; caller keeps existing behavior.
    WouldWrap {
        session_id: String,
        lowest_tier: String,
    },
    /// Enforced (`enforce_fork_isolation == true`): quarantined into a dedicated lowest-tier
    /// (`restricted`) identity + signed `MintReason::UnmintedWrap` record.
    Wrapped {
        agent_id: String,
        session_id: String,
        lowest_tier: String,
        scopes: Vec<String>,
        mint: SessionMintRow,
    },
}

/// Result of verifying a presented `(session_id, client_key)` against the durable mint ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum MintTicketStatus {
    /// Session has no mint record in `session_mints` (legacy/unminted caller).
    Unminted,
    /// Active mint verified cryptographically and bound to the presented client_key ticket.
    Valid {
        mint_id: String,
        agent_id: String,
        mint_hash: String,
    },
    /// Mint exists but has been retired (its ticket is no longer valid).
    Retired {
        mint_id: String,
        retired_at_ms: i64,
    },
    /// Mint exists and is active, but the presented `client_key` does not match `ticket_sha256`.
    TicketMismatch { mint_id: String },
    /// Mint exists but failed cryptographic hash or Ed25519 signature verification.
    InvalidMint { mint_id: String, reason: String },
}

/// Result of verifying an identity's complete mint chain and key attestation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintChainVerification {
    pub valid: bool,
    pub agent_id: String,
    pub mint_count: usize,
    #[serde(default)]
    pub checkpoint_count: usize,
    #[serde(default)]
    pub archived_mint_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_mint_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_mint_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_pubkey: Option<String>,
    pub errors: Vec<String>,
}

/// Daemon-resident service managing the per-boot operator session key, Nexus-held identity mint
/// keys, and cryptographic mint issuance & verification.
pub struct SessionMintService {
    operator_key: OperatorSessionKey,
    key_dir: Option<PathBuf>,
    seeds: RwLock<IdentitySeedCache>,
}

impl SessionMintService {
    /// Construct an in-memory mint service (safe for unit/integration tests without touching disk).
    pub fn in_memory() -> Self {
        Self {
            operator_key: OperatorSessionKey::generate(),
            key_dir: None,
            seeds: RwLock::new(IdentitySeedCache {
                seeds: HashMap::new(),
            }),
        }
    }

    /// Construct a mint service persisting Nexus-held identity signing seeds under `key_dir`
    /// (`<nexus_home>/identity-keys`, mode 0700 dir / mode 0600 files).
    pub fn with_key_dir(key_dir: PathBuf) -> Self {
        Self {
            operator_key: OperatorSessionKey::generate(),
            key_dir: Some(key_dir),
            seeds: RwLock::new(IdentitySeedCache {
                seeds: HashMap::new(),
            }),
        }
    }

    pub fn operator_session_pubkey(&self) -> String {
        self.operator_key.pubkey_b64()
    }

    /// Ensure `agent_id` has a Nexus-held Ed25519 mint signing key and an operator-attested
    /// `identity_mint_keys` row in `store`. Fails closed if an existing disk/DB pubkey disagrees.
    pub async fn ensure_identity_key(
        &self,
        store: &Store,
        agent_id: &str,
    ) -> Result<IdentityMintKeyRow, NexusError> {
        let agent_id = agent_id.trim();
        if agent_id.is_empty() {
            return Err(NexusError::Invalid("agent_id must not be empty".into()));
        }
        let seed = self.load_or_create_seed(agent_id)?;
        let signing = SigningKey::from_bytes(&seed);
        let pubkey_b64 = URL_SAFE_NO_PAD.encode(signing.verifying_key().to_bytes());
        let repo = SessionMints::new(store);
        if let Some(existing) = repo.get_identity_key(agent_id).await? {
            if existing.identity_pubkey != pubkey_b64 {
                return Err(NexusError::Invalid(format!(
                    "identity mint key mismatch for '{agent_id}': stored pubkey does not match Nexus-held key"
                )));
            }
            verify_identity_key_attestation(&existing).map_err(NexusError::Invalid)?;
            return Ok(existing);
        }
        let attested_at_ms = now();
        let attestation_sig =
            self.operator_key
                .attest_identity_key(agent_id, &pubkey_b64, attested_at_ms);
        let row = IdentityMintKeyRow {
            agent_id: agent_id.to_string(),
            identity_pubkey: pubkey_b64,
            attested_by_pubkey: self.operator_key.pubkey_b64(),
            attestation_sig,
            attested_at_ms,
            operator_session_attestation_json: None,
        };
        let stored = repo.upsert_identity_key_if_absent(&row).await?;
        verify_identity_key_attestation(&stored).map_err(NexusError::Invalid)?;
        Ok(stored)
    }

    /// Mint one unique signed session record for `input`.
    ///
    /// Refuses duplicate claims for an already-minted `session_id` with `NexusError::Conflict`.
    pub async fn mint_session(
        &self,
        store: &Store,
        input: MintSessionInput,
        initialize_head_if_absent: bool,
    ) -> Result<SessionMintRow, NexusError> {
        if input.session_id.trim().is_empty() {
            return Err(NexusError::Invalid("session_id must not be empty".into()));
        }
        if input.agent_id.trim().is_empty() {
            return Err(NexusError::Invalid("agent_id must not be empty".into()));
        }
        if input.harness.trim().is_empty() {
            return Err(NexusError::Invalid("harness must not be empty".into()));
        }

        let key_row = self.ensure_identity_key(store, &input.agent_id).await?;
        let seed = self.load_or_create_seed(&input.agent_id)?;
        let signing = SigningKey::from_bytes(&seed);

        let mint_id = format!("mint_{}", Uuid::new_v4().simple());
        let minted_at_ms = input.minted_at_ms.unwrap_or_else(now);
        let ticket_sha256 = input
            .client_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .map(derive_ticket_sha256);

        let mut row = SessionMintRow {
            mint_id,
            session_id: input.session_id,
            agent_id: input.agent_id,
            harness: input.harness,
            reason: input.reason,
            continuity_kind: input.continuity_kind,
            continuity_point: input.continuity_point,
            prev_mint_hash: input.prev_mint_hash,
            forked_from_agent_id: input.forked_from_agent_id,
            forked_from_session_id: input.forked_from_session_id,
            forked_at_point: input.forked_at_point,
            ticket_sha256,
            minted_at_ms,
            mint_hash: String::new(),
            identity_pubkey: key_row.identity_pubkey,
            identity_sig: String::new(),
            retired_at_ms: None,
            retired_reason: None,
            operator_override_pubkey: None,
            operator_override_sig: None,
            operator_override_reason: None,
        };
        row.mint_hash = canonical_mint_hash(&row);
        let sig_payload = build_mint_sig_payload(&row.mint_hash);
        let sig = signing.sign(&sig_payload);
        row.identity_sig = URL_SAFE_NO_PAD.encode(sig.to_bytes());

        SessionMints::new(store)
            .insert_mint(&row, initialize_head_if_absent)
            .await?;
        Ok(row)
    }

    /// Atomically mint a successor session and advance `identity_heads` via CAS (T-1917 Slice 2).
    ///
    /// - When `enforce_succession == false` (log-only default): records the new mint and advances
    ///   `identity_heads`, emits `auth.mint.would_retire_predecessor`, and NEVER retires or kills
    ///   the predecessor session/mint.
    /// - When `enforce_succession == true`: atomically retires the predecessor mint inside the
    ///   same CAS transaction so the old session ticket is invalidated immediately.
    pub async fn succeed_head(
        &self,
        store: &Store,
        input: SucceedHeadInput,
        enforce_succession: bool,
    ) -> Result<HeadSuccessionReceipt, NexusError> {
        if input.session_id.trim().is_empty() {
            return Err(NexusError::Invalid("session_id must not be empty".into()));
        }
        if input.agent_id.trim().is_empty() {
            return Err(NexusError::Invalid("agent_id must not be empty".into()));
        }
        if input.harness.trim().is_empty() {
            return Err(NexusError::Invalid("harness must not be empty".into()));
        }
        if input.reason == MintReason::OperatorForce {
            return Err(NexusError::Invalid(
                "operator_force requires SessionMintService::force_head".into(),
            ));
        }

        let repo = SessionMints::new(store);
        let current_head = repo.get_head(&input.agent_id).await?;
        let (expected_prev_mint_id, expected_prev_mint_hash) =
            match (&input.expected_prev_mint_id, &current_head) {
                (Some(exp_id), Some(cur)) => {
                    if cur.head_mint_id != *exp_id {
                        return Err(NexusError::Conflict(format!(
                            "head succession CAS conflict for '{}': expected head '{}', found '{}'",
                            input.agent_id, exp_id, cur.head_mint_id
                        )));
                    }
                    (Some(cur.head_mint_id.clone()), Some(cur.head_mint_hash.clone()))
                }
                (Some(exp_id), None) => {
                    return Err(NexusError::Conflict(format!(
                        "head succession CAS conflict for '{}': expected head '{}', but no head exists",
                        input.agent_id, exp_id
                    )));
                }
                (None, Some(cur)) => (
                    Some(cur.head_mint_id.clone()),
                    Some(cur.head_mint_hash.clone()),
                ),
                (None, None) => (None, None),
            };

        let key_row = self.ensure_identity_key(store, &input.agent_id).await?;
        let seed = self.load_or_create_seed(&input.agent_id)?;
        let signing = SigningKey::from_bytes(&seed);

        let mint_id = format!("mint_{}", Uuid::new_v4().simple());
        let minted_at_ms = input.minted_at_ms.unwrap_or_else(now);
        let ticket_sha256 = input
            .client_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .map(derive_ticket_sha256);

        let mut row = SessionMintRow {
            mint_id,
            session_id: input.session_id,
            agent_id: input.agent_id,
            harness: input.harness,
            reason: input.reason,
            continuity_kind: input.continuity_kind,
            continuity_point: input.continuity_point,
            prev_mint_hash: expected_prev_mint_hash.clone(),
            forked_from_agent_id: None,
            forked_from_session_id: None,
            forked_at_point: None,
            ticket_sha256,
            minted_at_ms,
            mint_hash: String::new(),
            identity_pubkey: key_row.identity_pubkey,
            identity_sig: String::new(),
            retired_at_ms: None,
            retired_reason: None,
            operator_override_pubkey: None,
            operator_override_sig: None,
            operator_override_reason: None,
        };
        row.mint_hash = canonical_mint_hash(&row);
        let sig_payload = build_mint_sig_payload(&row.mint_hash);
        let sig = signing.sign(&sig_payload);
        row.identity_sig = URL_SAFE_NO_PAD.encode(sig.to_bytes());

        let retire_reason = format!("succeeded_by:{}", row.reason.as_str());
        let outcome = repo
            .advance_head_cas(
                &row,
                expected_prev_mint_id.as_deref(),
                expected_prev_mint_hash.as_deref(),
                enforce_succession,
                Some(&retire_reason),
            )
            .await?;

        if let Some(ref would_retire) = outcome.would_retire_predecessor_session_id {
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "auth.mint.would_retire_predecessor",
                agent_id = %row.agent_id,
                new_session_id = %row.session_id,
                new_mint_id = %row.mint_id,
                predecessor_session_id = %would_retire,
                reason = %row.reason.as_str(),
                "log-only session succession: would retire predecessor session mint (enforce_session_succession=false)"
            );
        }

        Ok(HeadSuccessionReceipt {
            mint: row,
            outcome,
            enforced: enforce_succession,
        })
    }

    /// Explicit Lens operator click force-head override signed with BOTH the identity's key AND
    /// the per-boot in-memory [`OperatorSessionKey`] (T-1917 Slice 2).
    ///
    /// Respects `enforce_succession`: while the switch is off (log-only), never retires/kills any
    /// predecessor session beyond recording `auth.mint.would_retire_predecessor`.
    pub async fn force_head(
        &self,
        store: &Store,
        input: ForceHeadInput,
        enforce_succession: bool,
    ) -> Result<HeadSuccessionReceipt, NexusError> {
        if input.session_id.trim().is_empty() {
            return Err(NexusError::Invalid("session_id must not be empty".into()));
        }
        if input.agent_id.trim().is_empty() {
            return Err(NexusError::Invalid("agent_id must not be empty".into()));
        }
        if input.harness.trim().is_empty() {
            return Err(NexusError::Invalid("harness must not be empty".into()));
        }
        let operator_reason = input.operator_reason.trim().to_string();
        if operator_reason.is_empty() || operator_reason.len() > 512 {
            return Err(NexusError::Invalid(
                "operator_reason must be 1..=512 non-empty characters".into(),
            ));
        }

        let repo = SessionMints::new(store);
        let current_head = repo.get_head(&input.agent_id).await?;
        let prev_mint_hash = current_head.as_ref().map(|h| h.head_mint_hash.clone());
        if let Some(ref exp_id) = input.expected_prev_mint_id {
            match &current_head {
                Some(cur) if cur.head_mint_id == *exp_id => {}
                Some(cur) => {
                    return Err(NexusError::Conflict(format!(
                        "operator force-head CAS conflict for '{}': expected head '{}', found '{}'",
                        input.agent_id, exp_id, cur.head_mint_id
                    )));
                }
                None => {
                    return Err(NexusError::Conflict(format!(
                        "operator force-head CAS conflict for '{}': expected head '{}', but no head exists",
                        input.agent_id, exp_id
                    )));
                }
            }
        }

        let key_row = self.ensure_identity_key(store, &input.agent_id).await?;
        let seed = self.load_or_create_seed(&input.agent_id)?;
        let signing = SigningKey::from_bytes(&seed);

        let mint_id = format!("mint_{}", Uuid::new_v4().simple());
        let minted_at_ms = input.minted_at_ms.unwrap_or_else(now);
        let ticket_sha256 = input
            .client_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .map(derive_ticket_sha256);

        let mut row = SessionMintRow {
            mint_id,
            session_id: input.session_id,
            agent_id: input.agent_id,
            harness: input.harness,
            reason: MintReason::OperatorForce,
            continuity_kind: input.continuity_kind,
            continuity_point: input.continuity_point,
            prev_mint_hash: prev_mint_hash.clone(),
            forked_from_agent_id: None,
            forked_from_session_id: None,
            forked_at_point: None,
            ticket_sha256,
            minted_at_ms,
            mint_hash: String::new(),
            identity_pubkey: key_row.identity_pubkey,
            identity_sig: String::new(),
            retired_at_ms: None,
            retired_reason: None,
            operator_override_pubkey: None,
            operator_override_sig: None,
            operator_override_reason: Some(operator_reason.clone()),
        };
        row.mint_hash = canonical_mint_hash(&row);
        let sig_payload = build_mint_sig_payload(&row.mint_hash);
        let sig = signing.sign(&sig_payload);
        row.identity_sig = URL_SAFE_NO_PAD.encode(sig.to_bytes());
        row.operator_override_pubkey = Some(self.operator_key.pubkey_b64());
        row.operator_override_sig = Some(
            self.operator_key
                .sign_force_head(&row.mint_hash, &operator_reason),
        );

        let outcome = repo
            .advance_head_cas(
                &row,
                input.expected_prev_mint_id.as_deref(),
                prev_mint_hash.as_deref(),
                enforce_succession,
                Some("operator_force_head"),
            )
            .await?;

        if let Some(ref would_retire) = outcome.would_retire_predecessor_session_id {
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "auth.mint.would_retire_predecessor",
                agent_id = %row.agent_id,
                new_session_id = %row.session_id,
                new_mint_id = %row.mint_id,
                predecessor_session_id = %would_retire,
                reason = "operator_force",
                "log-only operator force-head: would retire predecessor session mint (enforce_session_succession=false)"
            );
        }

        Ok(HeadSuccessionReceipt {
            mint: row,
            outcome,
            enforced: enforce_succession,
        })
    }

    /// T-1917 Slice 3: classify a copy appearing for `original_agent_id` as either an
    /// auto-adopted successor or a fork.
    ///
    /// Rules:
    /// - A copy that appears after the original died is auto-adopted as successor ONLY if:
    ///   1. `!original_alive` (original is dead),
    ///   2. `verify_agent_chain` passes all cryptographic mint checks,
    ///   3. `continuity_kind != None` and `presented_continuity_point == expected_last_continuity_point`
    ///      (exact continuation right where the original ended), AND
    ///   4. atomic CAS `succeed_head` wins without a concurrent race.
    /// - Otherwise, it is a **fork**, NEVER allowed to replace the original's head:
    ///   - A fork starts with the original's tier and grants.
    ///   - While `enforce_fork_isolation == false` (log-only default): emits `auth.mint.would_fork`
    ///     with ZERO writes, ZERO kills, and ZERO retirements.
    ///   - When `enforce_fork_isolation == true`: creates a new durable fork identity inheriting
    ///     the original's tier and scopes, records `forked_from_*` provenance on a freshly signed
    ///     `MintReason::Fork` mint, and leaves the original head completely untouched.
    pub async fn classify_copy_or_adopt(
        &self,
        store: &Store,
        input: CopyClassificationInput,
        enforce_succession: bool,
        enforce_fork_isolation: bool,
    ) -> Result<CopyResolution, NexusError> {
        if input.original_agent_id.trim().is_empty() {
            return Err(NexusError::Invalid(
                "original_agent_id must not be empty".into(),
            ));
        }
        if input.candidate_session_id.trim().is_empty() {
            return Err(NexusError::Invalid(
                "candidate_session_id must not be empty".into(),
            ));
        }
        if input.harness.trim().is_empty() {
            return Err(NexusError::Invalid("harness must not be empty".into()));
        }

        let presented = input
            .presented_continuity_point
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let expected = input
            .expected_last_continuity_point
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut fork_reason: Option<&'static str> = None;
        if input.original_alive {
            fork_reason = Some("original_still_alive");
        } else if input.continuity_kind == MintContinuityKind::None
            || presented.is_none()
            || expected.is_none()
        {
            fork_reason = Some("continuity_point_missing");
        } else if presented != expected {
            fork_reason = Some("continuity_point_mismatch");
        } else {
            let chain = verify_agent_chain(store, &input.original_agent_id).await?;
            if !chain.valid || chain.mint_count == 0 {
                fork_reason = Some("mint_chain_invalid");
            } else {
                let adopt_res = self
                    .succeed_head(
                        store,
                        SucceedHeadInput {
                            session_id: input.candidate_session_id.clone(),
                            agent_id: input.original_agent_id.clone(),
                            harness: input.harness.clone(),
                            reason: MintReason::Resume,
                            continuity_kind: input.continuity_kind,
                            continuity_point: presented.map(ToString::to_string),
                            expected_prev_mint_id: chain.head_mint_id.clone(),
                            client_key: input.client_key.clone(),
                            minted_at_ms: input.minted_at_ms,
                        },
                        enforce_succession,
                    )
                    .await;
                match adopt_res {
                    Ok(receipt) => return Ok(CopyResolution::AdoptedSuccessor { receipt }),
                    Err(NexusError::Conflict(_)) => {
                        fork_reason = Some("concurrent_head_race");
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        let fork_reason = fork_reason.unwrap_or("fork_required").to_string();
        let original_agent = Agents::new(store).find_by_id(&input.original_agent_id).await?;
        let original_binding = SessionBindings::new(store)
            .get(&input.original_agent_id)
            .await?;
        let inherited_tier_level = original_binding
            .as_ref()
            .map(|b| b.tier)
            .or_else(|| {
                original_agent
                    .as_ref()
                    .and_then(|a| IdentityTierLevel::parse(&a.tier).ok())
            })
            .unwrap_or(IdentityTierLevel::Agent);
        let inherited_scopes = original_binding
            .as_ref()
            .map(|b| b.scopes.clone())
            .unwrap_or_else(|| inherited_tier_level.effective_scopes());
        let inherited_tier_str = inherited_tier_level.as_str().to_string();

        if !enforce_fork_isolation {
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "auth.mint.would_fork",
                original_agent_id = %input.original_agent_id,
                candidate_session_id = %input.candidate_session_id,
                fork_reason = %fork_reason,
                inherited_tier = %inherited_tier_str,
                inherited_scopes_count = inherited_scopes.len(),
                "log-only fork isolation: would fork candidate copy into its own identity with original tier and grants (enforce_fork_isolation=false)"
            );
            return Ok(CopyResolution::WouldFork {
                original_agent_id: input.original_agent_id,
                candidate_session_id: input.candidate_session_id,
                fork_reason,
                inherited_tier: inherited_tier_str,
                inherited_scopes,
            });
        }

        let original_head = SessionMints::new(store)
            .get_head(&input.original_agent_id)
            .await?;
        let short = &Uuid::new_v4().simple().to_string()[..12];
        let fork_agent_id = format!("a_fork_{short}");
        let orig_project = original_agent
            .as_ref()
            .map(|a| a.project.clone())
            .unwrap_or_else(|| "default".to_string());
        let fork_display_name = input
            .fork_name_hint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                let base = original_agent
                    .as_ref()
                    .and_then(|a| a.name.as_deref())
                    .unwrap_or(&input.original_agent_id);
                format!("{base}-fork-{}", &short[..6])
            });
        let orig_owner = original_agent.as_ref().and_then(|a| {
            a.owner_name.as_ref().map(|name| AgentOwner {
                name: name.clone(),
                project: a
                    .owner_project
                    .clone()
                    .unwrap_or_else(|| orig_project.clone()),
                session_id: a.owner_session_id.clone(),
                agent_id: a.owner_agent_id.clone(),
            })
        });
        let agent_tier_token = original_agent
            .as_ref()
            .map(|a| a.tier.clone())
            .unwrap_or_else(|| inherited_tier_str.clone());

        Agents::new(store)
            .create(NewAgent {
                agent_id: fork_agent_id.clone(),
                project: orig_project,
                name: Some(fork_display_name),
                default_harness: original_agent
                    .as_ref()
                    .and_then(|a| a.default_harness.clone())
                    .or_else(|| Some(input.harness.clone())),
                role: original_agent.as_ref().and_then(|a| a.role.clone()),
                tier: Some(agent_tier_token),
                owner: orig_owner,
            })
            .await?;

        let now_ms = input.minted_at_ms.unwrap_or_else(now);
        SessionBindings::new(store)
            .seed_tier_and_scopes(
                &fork_agent_id,
                &input.candidate_session_id,
                inherited_tier_level,
                &inherited_scopes,
                now_ms,
            )
            .await?;

        let mint = self
            .mint_session(
                store,
                MintSessionInput {
                    session_id: input.candidate_session_id.clone(),
                    agent_id: fork_agent_id.clone(),
                    harness: input.harness,
                    reason: MintReason::Fork,
                    continuity_kind: input.continuity_kind,
                    continuity_point: presented.map(ToString::to_string),
                    prev_mint_hash: None,
                    forked_from_agent_id: Some(input.original_agent_id.clone()),
                    forked_from_session_id: original_head.map(|h| h.head_session_id),
                    forked_at_point: presented.map(ToString::to_string),
                    client_key: input.client_key,
                    minted_at_ms: Some(now_ms),
                },
                true,
            )
            .await?;

        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "auth.mint.forked",
            fork_agent_id = %fork_agent_id,
            original_agent_id = %input.original_agent_id,
            fork_session_id = %mint.session_id,
            fork_reason = %fork_reason,
            inherited_tier = %inherited_tier_str,
            inherited_scopes_count = inherited_scopes.len(),
            "forked session isolated into its own identity with original tier and grants"
        );

        Ok(CopyResolution::Forked {
            fork_agent_id,
            original_agent_id: input.original_agent_id.clone(),
            fork_reason,
            inherited_tier: inherited_tier_str,
            inherited_scopes,
            inherited_grants_from_agent_id: input.original_agent_id,
            mint,
        })
    }

    /// T-1917 Slice 3: wrap an unminted session at the lowest tier (`IdentityTierLevel::Restricted`).
    ///
    /// Rules: an unminted session starts at the lowest tier. While `enforce_fork_isolation`
    /// is false (log-only default), emits `auth.mint.would_wrap_unminted_lowest_tier` with zero
    /// writes or disruption.
    pub async fn wrap_unminted_session(
        &self,
        store: &Store,
        session_id: &str,
        harness: &str,
        client_key: Option<String>,
        enforce_fork_isolation: bool,
    ) -> Result<UnmintedWrapOutcome, NexusError> {
        let session_id = session_id.trim();
        if session_id.is_empty() {
            return Err(NexusError::Invalid("session_id must not be empty".into()));
        }
        let harness = harness.trim();
        if harness.is_empty() {
            return Err(NexusError::Invalid("harness must not be empty".into()));
        }
        let lowest = IdentityTierLevel::Restricted;
        if !enforce_fork_isolation {
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "auth.mint.would_wrap_unminted_lowest_tier",
                session_id = %session_id,
                lowest_tier = %lowest.as_str(),
                "log-only unminted quarantine: would wrap unminted session at lowest tier (enforce_fork_isolation=false)"
            );
            return Ok(UnmintedWrapOutcome::WouldWrap {
                session_id: session_id.to_string(),
                lowest_tier: lowest.as_str().to_string(),
            });
        }

        let short = &Uuid::new_v4().simple().to_string()[..12];
        let agent_id = format!("a_unminted_{short}");
        let scopes = lowest.effective_scopes();
        let now_ms = now();
        Agents::new(store)
            .create(NewAgent {
                agent_id: agent_id.clone(),
                project: "default".into(),
                name: Some(format!("unminted-{}", &short[..6])),
                default_harness: Some(harness.to_string()),
                role: None,
                tier: Some(lowest.as_str().to_string()),
                owner: None,
            })
            .await?;
        SessionBindings::new(store)
            .seed_tier_and_scopes(&agent_id, session_id, lowest, &scopes, now_ms)
            .await?;
        let mint = self
            .mint_session(
                store,
                MintSessionInput {
                    session_id: session_id.to_string(),
                    agent_id: agent_id.clone(),
                    harness: harness.to_string(),
                    reason: MintReason::UnmintedWrap,
                    continuity_kind: MintContinuityKind::None,
                    continuity_point: None,
                    prev_mint_hash: None,
                    forked_from_agent_id: None,
                    forked_from_session_id: None,
                    forked_at_point: None,
                    client_key,
                    minted_at_ms: Some(now_ms),
                },
                true,
            )
            .await?;
        Ok(UnmintedWrapOutcome::Wrapped {
            agent_id,
            session_id: session_id.to_string(),
            lowest_tier: lowest.as_str().to_string(),
            scopes,
            mint,
        })
    }

    /// Sign a domain-separated payload with `agent_id`'s Nexus-held Ed25519 identity key,
    /// returning `(identity_pubkey_b64, sig_b64)` without exposing private key material.
    pub(crate) fn sign_domain_payload(
        &self,
        agent_id: &str,
        domain: &[u8],
        payload: &[u8],
    ) -> Result<(String, String), NexusError> {
        let seed = self.load_or_create_seed(agent_id)?;
        let signing = SigningKey::from_bytes(&seed);
        let pubkey_b64 = URL_SAFE_NO_PAD.encode(signing.verifying_key().to_bytes());
        let mut msg = Vec::with_capacity(domain.len() + payload.len());
        msg.extend_from_slice(domain);
        msg.extend_from_slice(payload);
        let sig = signing.sign(&msg);
        Ok((pubkey_b64, URL_SAFE_NO_PAD.encode(sig.to_bytes())))
    }

    fn load_or_create_seed(&self, agent_id: &str) -> Result<[u8; 32], NexusError> {
        {
            let guard = self.seeds.read().unwrap_or_else(|e| e.into_inner());
            if let Some(seed) = guard.seeds.get(agent_id) {
                return Ok(*seed);
            }
        }
        if let Some(dir) = &self.key_dir {
            let path = identity_key_path(dir, agent_id)?;
            if path.exists() {
                let seed = read_seed_file(&path)?;
                let mut guard = self.seeds.write().unwrap_or_else(|e| e.into_inner());
                guard.seeds.insert(agent_id.to_string(), seed);
                return Ok(seed);
            }
            std::fs::create_dir_all(dir)
                .map_err(|e| NexusError::Store(format!("create identity key dir: {e}")))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
            }
            let mut seed = [0u8; 32];
            fill_csprng_bytes(&mut seed);
            write_seed_file(&path, &seed)?;
            let mut guard = self.seeds.write().unwrap_or_else(|e| e.into_inner());
            guard.seeds.insert(agent_id.to_string(), seed);
            return Ok(seed);
        }
        let mut guard = self.seeds.write().unwrap_or_else(|e| e.into_inner());
        if let Some(seed) = guard.seeds.get(agent_id) {
            return Ok(*seed);
        }
        let mut seed = [0u8; 32];
        fill_csprng_bytes(&mut seed);
        guard.seeds.insert(agent_id.to_string(), seed);
        Ok(seed)
    }
}

/// Derive the canonical mint-ticket SHA-256 digest from a plaintext `client_key`.
pub fn derive_ticket_sha256(client_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(MINT_TICKET_DOMAIN);
    hasher.update(client_key.as_bytes());
    hex_lower(&hasher.finalize())
}

fn push_len_prefixed(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u32).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn push_opt_len_prefixed(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(v) => {
            hasher.update([1u8]);
            push_len_prefixed(hasher, v);
        }
        None => {
            hasher.update([0u8]);
        }
    }
}

/// Deterministic canonical SHA-256 hex digest over all immutable fields of a [`SessionMintRow`].
pub fn canonical_mint_hash(mint: &SessionMintRow) -> String {
    let mut hasher = Sha256::new();
    hasher.update(MINT_PAYLOAD_DOMAIN);
    push_len_prefixed(&mut hasher, &mint.mint_id);
    push_len_prefixed(&mut hasher, &mint.session_id);
    push_len_prefixed(&mut hasher, &mint.agent_id);
    push_len_prefixed(&mut hasher, &mint.harness);
    push_len_prefixed(&mut hasher, mint.reason.as_str());
    push_len_prefixed(&mut hasher, mint.continuity_kind.as_str());
    push_opt_len_prefixed(&mut hasher, mint.continuity_point.as_deref());
    push_opt_len_prefixed(&mut hasher, mint.prev_mint_hash.as_deref());
    push_opt_len_prefixed(&mut hasher, mint.forked_from_agent_id.as_deref());
    push_opt_len_prefixed(&mut hasher, mint.forked_from_session_id.as_deref());
    push_opt_len_prefixed(&mut hasher, mint.forked_at_point.as_deref());
    push_opt_len_prefixed(&mut hasher, mint.ticket_sha256.as_deref());
    hasher.update(mint.minted_at_ms.to_be_bytes());
    push_len_prefixed(&mut hasher, &mint.identity_pubkey);
    hex_lower(&hasher.finalize())
}

fn build_mint_sig_payload(mint_hash: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(MINT_SIG_DOMAIN.len() + mint_hash.len());
    out.extend_from_slice(MINT_SIG_DOMAIN);
    out.extend_from_slice(mint_hash.as_bytes());
    out
}

fn build_identity_key_attest_payload(
    agent_id: &str,
    identity_pubkey: &str,
    attested_at_ms: i64,
) -> Vec<u8> {
    let ts = attested_at_ms.to_string();
    let mut out = Vec::with_capacity(
        IDENTITY_KEY_ATTEST_DOMAIN.len() + agent_id.len() + identity_pubkey.len() + ts.len() + 3,
    );
    out.extend_from_slice(IDENTITY_KEY_ATTEST_DOMAIN);
    out.extend_from_slice(agent_id.as_bytes());
    out.push(0);
    out.extend_from_slice(identity_pubkey.as_bytes());
    out.push(0);
    out.extend_from_slice(ts.as_bytes());
    out
}

fn build_operator_force_head_payload(mint_hash: &str, operator_reason: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        OPERATOR_FORCE_HEAD_DOMAIN.len() + mint_hash.len() + operator_reason.len() + 2,
    );
    out.extend_from_slice(OPERATOR_FORCE_HEAD_DOMAIN);
    out.extend_from_slice(mint_hash.as_bytes());
    out.push(0);
    out.extend_from_slice(operator_reason.as_bytes());
    out
}

/// Cryptographically verify an operator force-head signature over `(mint_hash, operator_reason)`.
pub fn verify_operator_force_head_sig(
    pubkey_b64: &str,
    sig_b64: &str,
    mint_hash: &str,
    operator_reason: &str,
) -> Result<(), String> {
    if operator_reason.trim().is_empty() {
        return Err("operator_override_reason must not be empty".to_string());
    }
    let operator_vk = decode_verifying_key(pubkey_b64)?;
    let sig = decode_signature(sig_b64)?;
    let payload = build_operator_force_head_payload(mint_hash, operator_reason);
    operator_vk
        .verify(&payload, &sig)
        .map_err(|_| "operator force-head signature verification failed".to_string())
}

fn decode_verifying_key(b64: &str) -> Result<VerifyingKey, String> {
    let bytes = URL_SAFE_NO_PAD
        .decode(b64.as_bytes())
        .map_err(|_| "invalid base64url public key".to_string())?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| "public key must be 32 bytes".to_string())?;
    VerifyingKey::from_bytes(&arr).map_err(|_| "invalid Ed25519 public key".to_string())
}

fn decode_signature(b64: &str) -> Result<Signature, String> {
    let bytes = URL_SAFE_NO_PAD
        .decode(b64.as_bytes())
        .map_err(|_| "invalid base64url signature".to_string())?;
    let arr: [u8; 64] = bytes
        .try_into()
        .map_err(|_| "signature must be 64 bytes".to_string())?;
    Ok(Signature::from_bytes(&arr))
}

/// Cryptographically verify an operator-signed identity key attestation row.
pub fn verify_identity_key_attestation(row: &IdentityMintKeyRow) -> Result<(), String> {
    // Ensure the identity's own public key is a valid Ed25519 point.
    let _ = decode_verifying_key(&row.identity_pubkey)?;
    let operator_vk = decode_verifying_key(&row.attested_by_pubkey)?;
    let sig = decode_signature(&row.attestation_sig)?;
    let payload = build_identity_key_attest_payload(
        &row.agent_id,
        &row.identity_pubkey,
        row.attested_at_ms,
    );
    operator_vk
        .verify(&payload, &sig)
        .map_err(|_| "identity key attestation signature verification failed".to_string())
}

/// Cryptographically verify a single [`SessionMintRow`] (canonical hash + Ed25519 signature +
/// operator force-head override signature when `reason == MintReason::OperatorForce`).
pub fn verify_mint_record(mint: &SessionMintRow) -> Result<(), String> {
    let expected_hash = canonical_mint_hash(mint);
    if !constant_time_eq(expected_hash.as_bytes(), mint.mint_hash.as_bytes()) {
        return Err("mint_hash mismatch (record tampered)".to_string());
    }
    let vk = decode_verifying_key(&mint.identity_pubkey)?;
    let sig = decode_signature(&mint.identity_sig)?;
    let payload = build_mint_sig_payload(&mint.mint_hash);
    vk.verify(&payload, &sig)
        .map_err(|_| "mint Ed25519 signature verification failed".to_string())?;
    if mint.reason == MintReason::OperatorForce {
        let op_pk = mint
            .operator_override_pubkey
            .as_deref()
            .ok_or_else(|| "operator_force mint missing operator_override_pubkey".to_string())?;
        let op_sig = mint
            .operator_override_sig
            .as_deref()
            .ok_or_else(|| "operator_force mint missing operator_override_sig".to_string())?;
        let op_reason = mint
            .operator_override_reason
            .as_deref()
            .ok_or_else(|| "operator_force mint missing operator_override_reason".to_string())?;
        verify_operator_force_head_sig(op_pk, op_sig, &mint.mint_hash, op_reason)?;
    } else if mint.operator_override_pubkey.is_some()
        || mint.operator_override_sig.is_some()
        || mint.operator_override_reason.is_some()
    {
        return Err(
            "unexpected operator override signature fields on non-operator_force mint".to_string(),
        );
    }
    Ok(())
}

/// Verify a caller's `(session_id, client_key)` against the durable `session_mints` ledger
/// (falling back to `session_mints_archive` so retired archived sessions are never downgraded to
/// `Unminted`).
pub async fn verify_caller_ticket(
    store: &Store,
    session_id: &str,
    client_key: &str,
) -> Result<MintTicketStatus, NexusError> {
    let mint = match SessionMints::new(store).find_by_session_id(session_id).await? {
        Some(m) => m,
        None => match nexus_store::repos::SessionMintCheckpoints::new(store)
            .find_archived_by_session_id(session_id)
            .await?
        {
            Some(archived) => {
                if let Err(reason) = verify_mint_record(&archived.mint) {
                    return Ok(MintTicketStatus::InvalidMint {
                        mint_id: archived.mint.mint_id,
                        reason,
                    });
                }
                return Ok(MintTicketStatus::Retired {
                    mint_id: archived.mint.mint_id,
                    retired_at_ms: archived
                        .mint
                        .retired_at_ms
                        .unwrap_or(archived.archived_at_ms),
                });
            }
            None => return Ok(MintTicketStatus::Unminted),
        },
    };
    if let Err(reason) = verify_mint_record(&mint) {
        return Ok(MintTicketStatus::InvalidMint {
            mint_id: mint.mint_id,
            reason,
        });
    }
    if let Some(retired_at_ms) = mint.retired_at_ms {
        return Ok(MintTicketStatus::Retired {
            mint_id: mint.mint_id,
            retired_at_ms,
        });
    }
    if let Some(expected_ticket) = mint.ticket_sha256.as_deref() {
        let presented = derive_ticket_sha256(client_key);
        if !constant_time_eq(expected_ticket.as_bytes(), presented.as_bytes()) {
            return Ok(MintTicketStatus::TicketMismatch {
                mint_id: mint.mint_id,
            });
        }
    }
    Ok(MintTicketStatus::Valid {
        mint_id: mint.mint_id,
        agent_id: mint.agent_id,
        mint_hash: mint.mint_hash,
    })
}

/// Verify an identity's complete mint chain, key attestation, signed checkpoint chain (without
/// reading `session_mints_archive`), hot active tail hash links, and head pointer.
pub async fn verify_agent_chain(
    store: &Store,
    agent_id: &str,
) -> Result<MintChainVerification, NexusError> {
    let repo = SessionMints::new(store);
    let cp_repo = nexus_store::repos::SessionMintCheckpoints::new(store);
    let key_row = repo.get_identity_key(agent_id).await?;
    let head = repo.get_head(agent_id).await?;
    let checkpoints = cp_repo.list_checkpoints(agent_id).await?;
    let mints = cp_repo.list_hot_mints_for_agent(agent_id, 10_000).await?;

    let mut errors = Vec::new();
    let identity_pubkey = match &key_row {
        Some(k) => {
            if let Err(err) = verify_identity_key_attestation(k) {
                errors.push(format!("identity key attestation invalid: {err}"));
            }
            Some(k.identity_pubkey.clone())
        }
        None => {
            if !mints.is_empty() || !checkpoints.is_empty() {
                errors.push("missing identity_mint_keys attestation row".to_string());
            }
            None
        }
    };

    errors.extend(super::session_mint_checkpoint::verify_checkpoint_chain(
        agent_id,
        identity_pubkey.as_deref(),
        &checkpoints,
    ));

    let archived_mint_count: usize = checkpoints
        .iter()
        .fold(0usize, |acc, cp| acc.saturating_add(cp.mint_count as usize));

    let mut prev_hash: Option<String> = checkpoints.last().map(|cp| cp.to_mint_hash.clone());
    for (idx, mint) in mints.iter().enumerate() {
        if let Err(err) = verify_mint_record(mint) {
            errors.push(format!("mint[{}] ({}): {}", idx, mint.mint_id, err));
        }
        if let Some(ref attested_pk) = identity_pubkey {
            if mint.identity_pubkey != *attested_pk {
                errors.push(format!(
                    "mint[{}] ({}): identity_pubkey does not match attested identity key",
                    idx, mint.mint_id
                ));
            }
        }
        if (idx > 0 || !checkpoints.is_empty()) && mint.prev_mint_hash != prev_hash {
            errors.push(format!(
                "mint[{}] ({}): prev_mint_hash mismatch",
                idx, mint.mint_id
            ));
        }
        prev_hash = Some(mint.mint_hash.clone());
    }

    if let Some(ref h) = head {
        if mints.is_empty() && !checkpoints.is_empty() {
            let last_cp = checkpoints.last().unwrap();
            if last_cp.to_mint_id != h.head_mint_id || last_cp.to_mint_hash != h.head_mint_hash {
                errors.push(
                    "identity_heads disagrees with latest checkpoint to_mint when active tail is empty"
                        .to_string(),
                );
            }
        } else {
            let head_mint = mints.iter().find(|m| m.mint_id == h.head_mint_id);
            match head_mint {
                None => errors.push(format!(
                    "identity_heads points to unknown mint_id '{}'",
                    h.head_mint_id
                )),
                Some(m) => {
                    if m.mint_hash != h.head_mint_hash || m.session_id != h.head_session_id {
                        errors
                            .push("identity_heads hash/session disagrees with head mint".to_string());
                    }
                    if m.retired_at_ms.is_some() {
                        errors.push("identity_heads points to a retired mint".to_string());
                    }
                }
            }
        }
    } else if !mints.is_empty() || !checkpoints.is_empty() {
        errors.push("mints exist without an identity_heads pointer".to_string());
    }

    Ok(MintChainVerification {
        valid: errors.is_empty(),
        agent_id: agent_id.to_string(),
        mint_count: mints.len(),
        checkpoint_count: checkpoints.len(),
        archived_mint_count,
        head_mint_id: head.as_ref().map(|h| h.head_mint_id.clone()),
        head_session_id: head.as_ref().map(|h| h.head_session_id.clone()),
        head_mint_hash: head.as_ref().map(|h| h.head_mint_hash.clone()),
        identity_pubkey,
        errors,
    })
}

/// Summary bundle returned by `local.mint.chain`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintChainSnapshot {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_key: Option<IdentityMintKeyRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<IdentityHeadRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<nexus_store::repos::SessionMintCheckpointRow>,
    pub mints: Vec<SessionMintRow>,
}

/// Read-only status snapshot returned by `local.mint.status` (T-1917 Slice 5).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintStatusReport {
    pub enforce_session_mint: bool,
    pub enforce_session_succession: bool,
    pub enforce_fork_isolation: bool,
    pub operator_session_pubkey: String,
    pub summary: nexus_store::repos::MintLedgerSummary,
}

/// One node along an identity's fork-provenance lineage walk (T-1917 Slice 5).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintLineageNode {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_at_point: Option<String>,
    pub verification: MintChainVerification,
}

/// Full read-only provenance walk returned by `local.mint.lineage` (T-1917 Slice 5).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintLineageReport {
    pub agent_id: String,
    pub all_chains_valid: bool,
    pub cycle_detected: bool,
    pub truncated: bool,
    pub lineage_errors: Vec<String>,
    pub nodes: Vec<MintLineageNode>,
}

/// Walk `forked_from_agent_id` provenance backwards from `agent_id`, cryptographically verifying
/// every identity chain and fork-link session reference along the path without mutating store
/// state (T-1917 Slice 5).
pub async fn inspect_agent_lineage(
    store: &Store,
    agent_id: &str,
) -> Result<MintLineageReport, NexusError> {
    const MAX_LINEAGE_DEPTH: usize = 32;
    let repo = SessionMints::new(store);
    let mut visited = std::collections::HashSet::new();
    let mut nodes = Vec::new();
    let mut lineage_errors = Vec::new();
    let mut current = agent_id.trim().to_string();
    let mut expected_from_session: Option<String> = None;
    let mut all_chains_valid = true;
    let mut cycle_detected = false;
    let mut truncated = false;

    while !current.is_empty() {
        if nodes.len() >= MAX_LINEAGE_DEPTH {
            truncated = true;
            lineage_errors.push(format!("lineage walk exceeded max depth {MAX_LINEAGE_DEPTH}"));
            all_chains_valid = false;
            break;
        }
        if !visited.insert(current.clone()) {
            cycle_detected = true;
            lineage_errors.push(format!("fork provenance cycle detected at '{current}'"));
            all_chains_valid = false;
            break;
        }
        let verification = verify_agent_chain(store, &current).await?;
        if !verification.valid {
            all_chains_valid = false;
        }
        if let Some(ref parent_sid) = expected_from_session {
            if verification.mint_count == 0 && verification.archived_mint_count == 0 {
                lineage_errors.push(format!(
                    "referenced ancestor '{current}' has no session mints"
                ));
                all_chains_valid = false;
            }
            let found_owner = match repo.find_by_session_id(parent_sid).await? {
                Some(row) => Some(row.agent_id),
                None => nexus_store::repos::SessionMintCheckpoints::new(store)
                    .find_archived_by_session_id(parent_sid)
                    .await?
                    .map(|row| row.mint.agent_id),
            };
            match found_owner {
                None if verification.checkpoint_count == 0 => {
                    lineage_errors.push(format!(
                        "referenced ancestor session '{parent_sid}' on '{current}' not found"
                    ));
                    all_chains_valid = false;
                }
                None => {
                    // Ancestor has verified signed checkpoints and archive rows may have been
                    // permanently deleted; offline Merkle proof verification covers archived leaves.
                }
                Some(owner) if owner != current => {
                    lineage_errors.push(format!(
                        "referenced ancestor session '{parent_sid}' belongs to '{owner}', not '{current}'"
                    ));
                    all_chains_valid = false;
                }
                Some(_) => {}
            }
        }
        let mints = repo.list_for_agent(&current, 1).await?;
        let origin = mints.first();
        let forked_from_agent_id = origin.and_then(|m| m.forked_from_agent_id.clone());
        let forked_from_session_id = origin.and_then(|m| m.forked_from_session_id.clone());
        let forked_at_point = origin.and_then(|m| m.forked_at_point.clone());
        let next_parent = forked_from_agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        expected_from_session = forked_from_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        nodes.push(MintLineageNode {
            agent_id: current,
            forked_from_agent_id,
            forked_from_session_id,
            forked_at_point,
            verification,
        });
        match next_parent {
            Some(parent) => current = parent,
            None => break,
        }
    }

    Ok(MintLineageReport {
        agent_id: agent_id.trim().to_string(),
        all_chains_valid,
        cycle_detected,
        truncated,
        lineage_errors,
        nodes,
    })
}

fn identity_key_path(dir: &Path, agent_id: &str) -> Result<PathBuf, NexusError> {
    if agent_id.is_empty()
        || agent_id.len() > 128
        || !agent_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        || agent_id.contains("..")
    {
        let digest = hex_lower(&Sha256::digest(agent_id.as_bytes()));
        return Ok(dir.join(format!("id_{}.key", &digest[..32])));
    }
    Ok(dir.join(format!("{agent_id}.key")))
}

fn write_seed_file(path: &Path, seed: &[u8; 32]) -> Result<(), NexusError> {
    let mut hex = hex_lower(seed).into_bytes();
    let tmp = path.with_extension(format!("key.tmp-{}", std::process::id()));
    let write_res = (|| -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::io::Write as _;
            use std::os::unix::fs::OpenOptionsExt as _;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)?;
            f.write_all(&hex)?;
            f.sync_all()?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(&tmp, &hex)?;
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();
    hex.fill(0);
    write_res.map_err(|e| NexusError::Store(format!("write identity key file: {e}")))
}

fn read_seed_file(path: &Path) -> Result<[u8; 32], NexusError> {
    let mut f = std::fs::File::open(path)
        .map_err(|e| NexusError::Store(format!("open identity key file: {e}")))?;
    let mut buf = Vec::new();
    f.by_ref()
        .take((MAX_KEY_FILE_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| NexusError::Store(format!("read identity key file: {e}")))?;
    if buf.len() > MAX_KEY_FILE_BYTES {
        buf.fill(0);
        return Err(NexusError::Invalid("identity key file too large".into()));
    }
    let decoded = decode_hex_32(std::str::from_utf8(&buf).unwrap_or("").trim());
    buf.fill(0);
    decoded.ok_or_else(|| NexusError::Invalid("malformed identity key seed".into()))
}

fn decode_hex_32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in s.as_bytes().chunks_exact(2).enumerate() {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
