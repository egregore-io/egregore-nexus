//! T-1917 Slice 4: archived provenance checkpoints — append-only signed checkpoint chain over
//! RFC 6962-style domain-separated SHA-256 Merkle roots, atomic compaction to
//! `session_mints_archive`, O(log N) Merkle inclusion proof generator, and a pure offline
//! ancestry verifier that requires zero database or archive access.
//!
//! Security invariants:
//! - Domain-separated hashing (`MERKLE_LEAF_DOMAIN` vs `MERKLE_NODE_DOMAIN`) + RFC 6962 largest
//!   power-of-two subtree split eliminates second-preimage and odd-leaf duplication (CVE-2012-2459)
//!   ambiguity completely.
//! - Every checkpoint is signed by the agent's attested Ed25519 identity key (held by Nexus) and
//!   binds `seq_no`, `prev_checkpoint_hash`, `prev_range_to_mint_hash`, `from_mint_{id,hash}`,
//!   `to_mint_{id,hash}`, `mint_count`, and `merkle_root`.
//! - Compaction ONLY archives a strictly contiguous, cryptographically verified, retired non-head
//!   oldest prefix of `session_mints`, preserving an unbroken chain across
//!   `checkpoint[0] -> ... -> checkpoint[k] -> active_tail -> head`.
//! - `verify_ancestry_offline` is pure and synchronous: it takes ONLY the `AncestryProofBundle`
//!   (and optional expected identity / operator public keys) and never touches SQLite or
//!   `session_mints_archive`.
//! - Log-only operational posture: creating checkpoints and proving/verifying ancestry changes
//!   zero session admission or routing behavior.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use nexus_common::{now, NexusError};
use nexus_store::repos::{
    IdentityHeadRow, IdentityMintKeyRow, SessionMintCheckpointRow, SessionMintCheckpoints,
    SessionMintRow, SessionMints,
};
use nexus_store::Store;

use super::session_mint::{
    verify_identity_key_attestation, verify_mint_record, SessionMintService,
};

const MERKLE_LEAF_DOMAIN: &[u8] = b"nexus-mint-merkle-leaf-v1\0";
const MERKLE_NODE_DOMAIN: &[u8] = b"nexus-mint-merkle-node-v1\0";
const CHECKPOINT_PAYLOAD_DOMAIN: &[u8] = b"nexus-session-checkpoint-payload-v1\0";
const CHECKPOINT_SIG_DOMAIN: &[u8] = b"nexus-session-checkpoint-v1\0";

const DEFAULT_KEEP_RECENT: usize = 1;
const DEFAULT_MAX_ARCHIVE_BATCH: usize = 1_000;
const MAX_ARCHIVE_BATCH: usize = 10_000;

/// Position of a sibling node hash in a binary Merkle inclusion proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MerkleProofSide {
    Left,
    Right,
}

/// One step in an O(log N) binary Merkle inclusion proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MerkleProofStep {
    pub position: MerkleProofSide,
    pub hash: String,
}

/// Self-contained O(log N) Merkle inclusion proof for one archived mint inside one signed
/// checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MerkleInclusionProof {
    pub checkpoint_id: String,
    pub checkpoint_seq_no: u64,
    pub leaf_index: usize,
    pub leaf_count: usize,
    pub leaf_hash: String,
    pub merkle_root: String,
    pub siblings: Vec<MerkleProofStep>,
}

/// Where the proven mint resided when the proof bundle was generated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AncestryTargetLocation {
    Archived,
    Active,
}

/// Self-contained offline-verifiable ancestry proof bundle returned by `local.mint.prove_ancestry`
/// and verified without any database or archive by `verify_ancestry_offline` /
/// `local.mint.verify_ancestry`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AncestryProofBundle {
    pub version: u32,
    pub agent_id: String,
    pub identity_key: IdentityMintKeyRow,
    pub target_mint: SessionMintRow,
    pub location: AncestryTargetLocation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merkle_proof: Option<MerkleInclusionProof>,
    pub checkpoints: Vec<SessionMintCheckpointRow>,
    pub active_tail: Vec<SessionMintRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<IdentityHeadRow>,
}

/// Parameters for `local.mint.checkpoint`.
#[derive(Debug, Clone, Default)]
pub struct CreateCheckpointInput {
    pub agent_id: String,
    /// Minimum number of newest hot mints to retain in `session_mints` (always >= 1).
    pub keep_recent: Option<usize>,
    /// Optional timestamp cutoff: only archive retired prefix mints with `minted_at_ms <= cutoff`.
    pub older_than_ms: Option<i64>,
    /// Maximum number of mints to compact into this single checkpoint (default 1000, max 10000).
    pub max_mints: Option<usize>,
    /// Optional deterministic timestamp override (for tests).
    pub created_at_ms: Option<i64>,
}

/// Outcome returned by `create_checkpoint` / `local.mint.checkpoint`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateCheckpointOutcome {
    pub created: bool,
    pub agent_id: String,
    pub archived_count: usize,
    pub remaining_hot_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<SessionMintCheckpointRow>,
}

/// Selector for `local.mint.prove_ancestry`.
#[derive(Debug, Clone, Default)]
pub struct ProveAncestryInput {
    pub agent_id: String,
    pub session_id: Option<String>,
    pub mint_id: Option<String>,
    pub mint_hash: Option<String>,
}

/// Report returned by `verify_ancestry_offline` / `local.mint.verify_ancestry`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AncestryVerificationReport {
    pub valid: bool,
    pub agent_id: String,
    pub target_mint_id: String,
    pub target_session_id: String,
    pub target_mint_hash: String,
    pub location: AncestryTargetLocation,
    pub checkpoint_count: usize,
    pub proof_steps: usize,
    pub active_tail_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_mint_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_pubkey: Option<String>,
    pub errors: Vec<String>,
}

// ---------------------------------------------------------------------------
// RFC 6962-style domain-separated SHA-256 Merkle tree (O(log N) proofs)
// ---------------------------------------------------------------------------

/// Compute the domain-separated leaf hash for one canonical `mint_hash`.
pub fn merkle_leaf_hash_bytes(mint_hash: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(MERKLE_LEAF_DOMAIN);
    hasher.update(mint_hash.as_bytes());
    hasher.finalize().into()
}

/// Hex-encoded domain-separated leaf hash for one canonical `mint_hash`.
pub fn merkle_leaf_hash(mint_hash: &str) -> String {
    hex_lower(&merkle_leaf_hash_bytes(mint_hash))
}

/// Compute the domain-separated internal node hash over two 32-byte child digests.
pub fn merkle_node_hash_bytes(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(MERKLE_NODE_DOMAIN);
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

/// Largest power of two strictly less than `n` (requires `n >= 2`).
fn largest_power_of_two_less_than(n: usize) -> usize {
    debug_assert!(n >= 2);
    let highest_bit = usize::BITS - 1 - (n - 1).leading_zeros();
    1usize << highest_bit
}

fn merkle_root_slice(leaves: &[[u8; 32]]) -> [u8; 32] {
    debug_assert!(!leaves.is_empty());
    if leaves.len() == 1 {
        return leaves[0];
    }
    let k = largest_power_of_two_less_than(leaves.len());
    let left = merkle_root_slice(&leaves[..k]);
    let right = merkle_root_slice(&leaves[k..]);
    merkle_node_hash_bytes(&left, &right)
}

/// Compute the canonical RFC 6962 binary Merkle root over an ordered slice of `mint_hash` strings.
pub fn compute_merkle_root(mint_hashes: &[String]) -> Result<String, NexusError> {
    if mint_hashes.is_empty() {
        return Err(NexusError::Invalid(
            "cannot compute Merkle root over empty leaf list".into(),
        ));
    }
    let leaf_bytes: Vec<[u8; 32]> = mint_hashes
        .iter()
        .map(|h| merkle_leaf_hash_bytes(h))
        .collect();
    Ok(hex_lower(&merkle_root_slice(&leaf_bytes)))
}

fn collect_merkle_proof_steps(
    leaves: &[[u8; 32]],
    target_index: usize,
    out_bottom_up: &mut Vec<MerkleProofStep>,
) {
    if leaves.len() <= 1 {
        return;
    }
    let k = largest_power_of_two_less_than(leaves.len());
    if target_index < k {
        collect_merkle_proof_steps(&leaves[..k], target_index, out_bottom_up);
        let sibling = merkle_root_slice(&leaves[k..]);
        out_bottom_up.push(MerkleProofStep {
            position: MerkleProofSide::Right,
            hash: hex_lower(&sibling),
        });
    } else {
        collect_merkle_proof_steps(&leaves[k..], target_index - k, out_bottom_up);
        let sibling = merkle_root_slice(&leaves[..k]);
        out_bottom_up.push(MerkleProofStep {
            position: MerkleProofSide::Left,
            hash: hex_lower(&sibling),
        });
    }
}

/// Exact proof depth (number of sibling hashes) for `target_index` in an RFC 6962 tree of size
/// `leaf_count`. Always `<= ceil(log2(leaf_count))`.
pub fn expected_merkle_proof_steps(
    target_index: usize,
    leaf_count: usize,
) -> Option<Vec<MerkleProofSide>> {
    if leaf_count == 0 || target_index >= leaf_count {
        return None;
    }
    fn walk(idx: usize, len: usize, out: &mut Vec<MerkleProofSide>) {
        if len <= 1 {
            return;
        }
        let k = largest_power_of_two_less_than(len);
        if idx < k {
            walk(idx, k, out);
            out.push(MerkleProofSide::Right);
        } else {
            walk(idx - k, len - k, out);
            out.push(MerkleProofSide::Left);
        }
    }
    let mut sides = Vec::new();
    walk(target_index, leaf_count, &mut sides);
    Some(sides)
}

/// Generate an O(log N) Merkle inclusion proof for `leaf_index` in `mint_hashes`.
pub fn build_merkle_inclusion_proof(
    checkpoint_id: &str,
    checkpoint_seq_no: u64,
    mint_hashes: &[String],
    leaf_index: usize,
) -> Result<MerkleInclusionProof, NexusError> {
    if mint_hashes.is_empty() || leaf_index >= mint_hashes.len() {
        return Err(NexusError::Invalid(format!(
            "leaf_index {leaf_index} out of bounds for leaf count {}",
            mint_hashes.len()
        )));
    }
    let leaf_bytes: Vec<[u8; 32]> = mint_hashes
        .iter()
        .map(|h| merkle_leaf_hash_bytes(h))
        .collect();
    let root = hex_lower(&merkle_root_slice(&leaf_bytes));
    let mut siblings = Vec::new();
    collect_merkle_proof_steps(&leaf_bytes, leaf_index, &mut siblings);
    Ok(MerkleInclusionProof {
        checkpoint_id: checkpoint_id.to_string(),
        checkpoint_seq_no,
        leaf_index,
        leaf_count: mint_hashes.len(),
        leaf_hash: hex_lower(&leaf_bytes[leaf_index]),
        merkle_root: root,
        siblings,
    })
}

/// Pure, deterministic verification of an O(log N) Merkle inclusion proof against `target_mint_hash`
/// and `expected_root`. Enforces exact RFC 6962 tree path shape (position & depth) for
/// `(leaf_index, leaf_count)`.
pub fn verify_merkle_inclusion_proof(
    proof: &MerkleInclusionProof,
    target_mint_hash: &str,
    expected_root: &str,
    expected_leaf_count: usize,
) -> Result<(), String> {
    if proof.leaf_count != expected_leaf_count {
        return Err(format!(
            "merkle proof leaf_count {} does not match checkpoint mint_count {}",
            proof.leaf_count, expected_leaf_count
        ));
    }
    let Some(expected_sides) = expected_merkle_proof_steps(proof.leaf_index, proof.leaf_count)
    else {
        return Err(format!(
            "merkle proof leaf_index {} out of range for leaf_count {}",
            proof.leaf_index, proof.leaf_count
        ));
    };
    if proof.siblings.len() != expected_sides.len() {
        return Err(format!(
            "merkle proof step count {} does not match expected O(log N) depth {}",
            proof.siblings.len(),
            expected_sides.len()
        ));
    }
    let expected_leaf = merkle_leaf_hash_bytes(target_mint_hash);
    let expected_leaf_hex = hex_lower(&expected_leaf);
    if !constant_time_eq(proof.leaf_hash.as_bytes(), expected_leaf_hex.as_bytes()) {
        return Err("merkle proof leaf_hash does not match target mint_hash".to_string());
    }
    if !constant_time_eq(proof.merkle_root.as_bytes(), expected_root.as_bytes()) {
        return Err("merkle proof merkle_root does not match checkpoint merkle_root".to_string());
    }

    let mut acc = expected_leaf;
    for (idx, (step, expected_side)) in proof.siblings.iter().zip(expected_sides.iter()).enumerate()
    {
        if step.position != *expected_side {
            return Err(format!(
                "merkle proof step {idx} has wrong side (expected {:?}, got {:?})",
                expected_side, step.position
            ));
        }
        let sibling_bytes = decode_hex_32(&step.hash)
            .ok_or_else(|| format!("merkle proof step {idx} has malformed 32-byte hex hash"))?;
        acc = match step.position {
            MerkleProofSide::Left => merkle_node_hash_bytes(&sibling_bytes, &acc),
            MerkleProofSide::Right => merkle_node_hash_bytes(&acc, &sibling_bytes),
        };
    }

    let computed_root = hex_lower(&acc);
    if !constant_time_eq(computed_root.as_bytes(), expected_root.as_bytes()) {
        return Err(
            "merkle proof recomputed root does not match checkpoint merkle_root".to_string(),
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Canonical checkpoint hashing, signing, and chain verification
// ---------------------------------------------------------------------------

/// Deterministic canonical SHA-256 hex digest over all immutable fields of a
/// [`SessionMintCheckpointRow`].
pub fn canonical_checkpoint_hash(cp: &SessionMintCheckpointRow) -> String {
    let mut hasher = Sha256::new();
    hasher.update(CHECKPOINT_PAYLOAD_DOMAIN);
    push_len_prefixed(&mut hasher, &cp.checkpoint_id);
    push_len_prefixed(&mut hasher, &cp.agent_id);
    hasher.update(cp.seq_no.to_be_bytes());
    push_len_prefixed(&mut hasher, &cp.from_mint_id);
    push_len_prefixed(&mut hasher, &cp.from_mint_hash);
    push_len_prefixed(&mut hasher, &cp.to_mint_id);
    push_len_prefixed(&mut hasher, &cp.to_mint_hash);
    push_opt_len_prefixed(&mut hasher, cp.prev_range_to_mint_hash.as_deref());
    hasher.update(cp.mint_count.to_be_bytes());
    push_len_prefixed(&mut hasher, &cp.merkle_root);
    push_opt_len_prefixed(&mut hasher, cp.prev_checkpoint_hash.as_deref());
    hasher.update(cp.created_at_ms.to_be_bytes());
    push_len_prefixed(&mut hasher, &cp.identity_pubkey);
    hex_lower(&hasher.finalize())
}

fn build_checkpoint_sig_payload(checkpoint_hash: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(CHECKPOINT_SIG_DOMAIN.len() + checkpoint_hash.len());
    out.extend_from_slice(CHECKPOINT_SIG_DOMAIN);
    out.extend_from_slice(checkpoint_hash.as_bytes());
    out
}

/// Cryptographically verify one [`SessionMintCheckpointRow`] (canonical hash + Ed25519 signature).
pub fn verify_checkpoint_record(cp: &SessionMintCheckpointRow) -> Result<(), String> {
    if cp.mint_count == 0 {
        return Err("checkpoint mint_count must be > 0".to_string());
    }
    if decode_hex_32(&cp.merkle_root).is_none() {
        return Err("checkpoint merkle_root is not valid 32-byte hex".to_string());
    }
    let expected_hash = canonical_checkpoint_hash(cp);
    if !constant_time_eq(expected_hash.as_bytes(), cp.checkpoint_hash.as_bytes()) {
        return Err("checkpoint_hash mismatch (record tampered)".to_string());
    }
    let vk = decode_verifying_key(&cp.identity_pubkey)?;
    let sig = decode_signature(&cp.identity_sig)?;
    let payload = build_checkpoint_sig_payload(&cp.checkpoint_hash);
    vk.verify(&payload, &sig)
        .map_err(|_| "checkpoint Ed25519 signature verification failed".to_string())
}

/// Verify an ordered slice of checkpoints for `agent_id` without reading `session_mints_archive`.
/// Returns any continuity or cryptographic errors found.
pub fn verify_checkpoint_chain(
    agent_id: &str,
    expected_identity_pubkey: Option<&str>,
    checkpoints: &[SessionMintCheckpointRow],
) -> Vec<String> {
    let mut errors = Vec::new();
    let mut prev_cp_hash: Option<&str> = None;
    let mut prev_to_mint_hash: Option<&str> = None;

    for (idx, cp) in checkpoints.iter().enumerate() {
        let expected_seq = idx as u64;
        if cp.agent_id != agent_id {
            errors.push(format!(
                "checkpoint[{idx}] ({}): agent_id '{}' does not match '{agent_id}'",
                cp.checkpoint_id, cp.agent_id
            ));
        }
        if cp.seq_no != expected_seq {
            errors.push(format!(
                "checkpoint[{idx}] ({}): expected seq_no {expected_seq}, got {}",
                cp.checkpoint_id, cp.seq_no
            ));
        }
        if let Some(pk) = expected_identity_pubkey {
            if cp.identity_pubkey != pk {
                errors.push(format!(
                    "checkpoint[{idx}] ({}): signed by unexpected identity_pubkey",
                    cp.checkpoint_id
                ));
            }
        }
        if let Err(err) = verify_checkpoint_record(cp) {
            errors.push(format!("checkpoint[{idx}] ({}): {err}", cp.checkpoint_id));
        }
        if cp.prev_checkpoint_hash.as_deref() != prev_cp_hash {
            errors.push(format!(
                "checkpoint[{idx}] ({}): prev_checkpoint_hash mismatch",
                cp.checkpoint_id
            ));
        }
        if cp.prev_range_to_mint_hash.as_deref() != prev_to_mint_hash {
            errors.push(format!(
                "checkpoint[{idx}] ({}): prev_range_to_mint_hash continuity mismatch",
                cp.checkpoint_id
            ));
        }
        prev_cp_hash = Some(cp.checkpoint_hash.as_str());
        prev_to_mint_hash = Some(cp.to_mint_hash.as_str());
    }
    errors
}

// ---------------------------------------------------------------------------
// Checkpoint creation (compaction to `session_mints_archive`)
// ---------------------------------------------------------------------------

/// Compact the oldest eligible retired non-head prefix of `agent_id`'s hot `session_mints` into a
/// signed append-only `session_mint_checkpoints` record and move those links into
/// `session_mints_archive`.
///
/// Fails closed if existing checkpoints or candidate hot mints fail cryptographic or hash-chain
/// verification. Never archives the current `identity_heads` mint or any unretired mint.
pub async fn create_checkpoint(
    store: &Store,
    mint_service: &SessionMintService,
    input: CreateCheckpointInput,
) -> Result<CreateCheckpointOutcome, NexusError> {
    let agent_id = input.agent_id.trim();
    if agent_id.is_empty() {
        return Err(NexusError::Invalid("agent_id must not be empty".into()));
    }
    let keep_recent = input.keep_recent.unwrap_or(DEFAULT_KEEP_RECENT).max(1);
    let max_mints = input
        .max_mints
        .unwrap_or(DEFAULT_MAX_ARCHIVE_BATCH)
        .clamp(1, MAX_ARCHIVE_BATCH);

    let mints_repo = SessionMints::new(store);
    let cp_repo = SessionMintCheckpoints::new(store);

    let key_row = mints_repo
        .get_identity_key(agent_id)
        .await?
        .ok_or_else(|| {
            NexusError::NotFound(format!("no identity mint key found for agent '{agent_id}'"))
        })?;
    verify_identity_key_attestation(&key_row).map_err(NexusError::Invalid)?;

    let existing_checkpoints = cp_repo.list_checkpoints(agent_id).await?;
    let cp_errors = verify_checkpoint_chain(
        agent_id,
        Some(&key_row.identity_pubkey),
        &existing_checkpoints,
    );
    if !cp_errors.is_empty() {
        return Err(NexusError::Invalid(format!(
            "refusing to checkpoint agent '{agent_id}' with corrupt existing checkpoint chain: {}",
            cp_errors.join("; ")
        )));
    }

    let head = mints_repo.get_head(agent_id).await?;
    let hot_mints = cp_repo
        .list_hot_mints_for_agent(agent_id, MAX_ARCHIVE_BATCH)
        .await?;
    if hot_mints.len() <= keep_recent {
        return Ok(CreateCheckpointOutcome {
            created: false,
            agent_id: agent_id.to_string(),
            archived_count: 0,
            remaining_hot_count: hot_mints.len(),
            checkpoint: None,
        });
    }

    let max_prefix_len = (hot_mints.len() - keep_recent).min(max_mints);
    let head_mint_id = head.as_ref().map(|h| h.head_mint_id.as_str());

    // Select strictly contiguous oldest prefix of retired, non-head mints matching cutoff.
    let mut prefix_len = 0usize;
    for mint in hot_mints.iter().take(max_prefix_len) {
        if head_mint_id == Some(mint.mint_id.as_str()) {
            break;
        }
        if mint.retired_at_ms.is_none() {
            break;
        }
        if let Some(cutoff) = input.older_than_ms {
            if mint.minted_at_ms > cutoff {
                break;
            }
        }
        prefix_len += 1;
    }

    if prefix_len == 0 {
        return Ok(CreateCheckpointOutcome {
            created: false,
            agent_id: agent_id.to_string(),
            archived_count: 0,
            remaining_hot_count: hot_mints.len(),
            checkpoint: None,
        });
    }

    let candidates = &hot_mints[..prefix_len];
    let latest_cp = existing_checkpoints.last();
    let expected_prev_range_to_mint_hash = latest_cp.map(|c| c.to_mint_hash.clone());

    // Fail closed if any candidate mint or its hash-chain link is invalid.
    let mut prev_hash = expected_prev_range_to_mint_hash.clone();
    for (idx, mint) in candidates.iter().enumerate() {
        if mint.identity_pubkey != key_row.identity_pubkey {
            return Err(NexusError::Invalid(format!(
                "refusing to archive mint[{idx}] ('{}'): identity_pubkey mismatch",
                mint.mint_id
            )));
        }
        verify_mint_record(mint).map_err(|err| {
            NexusError::Invalid(format!(
                "refusing to archive mint[{idx}] ('{}'): {err}",
                mint.mint_id
            ))
        })?;
        if mint.prev_mint_hash != prev_hash {
            return Err(NexusError::Invalid(format!(
                "refusing to archive mint[{idx}] ('{}'): prev_mint_hash chain break",
                mint.mint_id
            )));
        }
        prev_hash = Some(mint.mint_hash.clone());
    }

    // Verify the first remaining hot mint links cleanly to the candidate tail so archiving never
    // leaves a broken bridge.
    if let Some(next_hot) = hot_mints.get(prefix_len) {
        if next_hot.prev_mint_hash != prev_hash {
            return Err(NexusError::Invalid(format!(
                "refusing to archive: remaining hot mint '{}' prev_mint_hash does not link to archived tail",
                next_hot.mint_id
            )));
        }
    }

    let leaf_hashes: Vec<String> = candidates.iter().map(|m| m.mint_hash.clone()).collect();
    let merkle_root = compute_merkle_root(&leaf_hashes)?;

    let first = &candidates[0];
    let last = &candidates[candidates.len() - 1];
    let seq_no = latest_cp.map_or(0, |c| c.seq_no.saturating_add(1));
    let created_at_ms = input.created_at_ms.unwrap_or_else(now);
    let checkpoint_id = format!("ckpt_{}", Uuid::new_v4().simple());

    let mut cp = SessionMintCheckpointRow {
        checkpoint_id,
        agent_id: agent_id.to_string(),
        seq_no,
        from_mint_id: first.mint_id.clone(),
        from_mint_hash: first.mint_hash.clone(),
        to_mint_id: last.mint_id.clone(),
        to_mint_hash: last.mint_hash.clone(),
        prev_range_to_mint_hash: expected_prev_range_to_mint_hash,
        mint_count: candidates.len() as u64,
        merkle_root,
        prev_checkpoint_hash: latest_cp.map(|c| c.checkpoint_hash.clone()),
        created_at_ms,
        checkpoint_hash: String::new(),
        identity_pubkey: key_row.identity_pubkey.clone(),
        identity_sig: String::new(),
    };
    cp.checkpoint_hash = canonical_checkpoint_hash(&cp);
    let (signed_pubkey, sig_b64) = mint_service.sign_domain_payload(
        agent_id,
        CHECKPOINT_SIG_DOMAIN,
        cp.checkpoint_hash.as_bytes(),
    )?;
    if signed_pubkey != key_row.identity_pubkey {
        return Err(NexusError::Invalid(format!(
            "identity mint key mismatch while signing checkpoint for '{agent_id}'"
        )));
    }
    cp.identity_sig = sig_b64;

    verify_checkpoint_record(&cp).map_err(NexusError::Invalid)?;

    cp_repo
        .commit_checkpoint_and_archive(&cp, candidates, created_at_ms)
        .await?;

    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "mint.checkpoint.created",
        agent_id = %agent_id,
        checkpoint_id = %cp.checkpoint_id,
        seq_no = cp.seq_no,
        mint_count = cp.mint_count,
        merkle_root = %cp.merkle_root,
        remaining_hot_count = hot_mints.len() - prefix_len,
        "mint.checkpoint.created"
    );

    Ok(CreateCheckpointOutcome {
        created: true,
        agent_id: agent_id.to_string(),
        archived_count: prefix_len,
        remaining_hot_count: hot_mints.len() - prefix_len,
        checkpoint: Some(cp),
    })
}

// ---------------------------------------------------------------------------
// O(log N) ancestry proof generation (`local.mint.prove_ancestry`)
// ---------------------------------------------------------------------------

/// Build a self-contained [`AncestryProofBundle`] for any mint (archived or active) belonging to
/// `input.agent_id`.
///
/// For archived mints, reads ONLY the leaf hashes of the target mint's checkpoint to produce an
/// O(log N) Merkle inclusion proof. The resulting bundle can then be verified offline with ZERO
/// access to `session_mints_archive` or SQLite.
pub async fn prove_ancestry(
    store: &Store,
    input: ProveAncestryInput,
) -> Result<AncestryProofBundle, NexusError> {
    let agent_id = input.agent_id.trim();
    if agent_id.is_empty() {
        return Err(NexusError::Invalid("agent_id must not be empty".into()));
    }
    let session_id = input
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mint_id = input
        .mint_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mint_hash = input
        .mint_hash
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if session_id.is_none() && mint_id.is_none() && mint_hash.is_none() {
        return Err(NexusError::Invalid(
            "prove_ancestry requires sessionId, mintId, or mintHash".into(),
        ));
    }

    let mints_repo = SessionMints::new(store);
    let cp_repo = SessionMintCheckpoints::new(store);

    let identity_key = mints_repo
        .get_identity_key(agent_id)
        .await?
        .ok_or_else(|| {
            NexusError::NotFound(format!("no identity mint key found for agent '{agent_id}'"))
        })?;
    let checkpoints = cp_repo.list_checkpoints(agent_id).await?;
    let active_tail = cp_repo
        .list_hot_mints_for_agent(agent_id, MAX_ARCHIVE_BATCH)
        .await?;
    let head = mints_repo.get_head(agent_id).await?;

    // Check hot active tail first.
    let hot_match = active_tail.iter().find(|m| {
        session_id.is_some_and(|s| m.session_id == s)
            || mint_id.is_some_and(|id| m.mint_id == id)
            || mint_hash.is_some_and(|h| m.mint_hash == h)
    });
    if let Some(target_mint) = hot_match {
        return Ok(AncestryProofBundle {
            version: 1,
            agent_id: agent_id.to_string(),
            identity_key,
            target_mint: target_mint.clone(),
            location: AncestryTargetLocation::Active,
            merkle_proof: None,
            checkpoints,
            active_tail,
            head,
        });
    }

    // Fall back to `session_mints_archive` for archived historical links.
    let archived = if let Some(sid) = session_id {
        cp_repo.find_archived_by_session_id(sid).await?
    } else if let Some(mid) = mint_id {
        cp_repo.find_archived_by_mint_id(mid).await?
    } else if let Some(mh) = mint_hash {
        cp_repo.find_archived_by_mint_hash(mh).await?
    } else {
        None
    };

    let Some(archived) = archived else {
        return Err(NexusError::NotFound(
            "target session mint not found in active ledger or archive".into(),
        ));
    };
    if archived.mint.agent_id != agent_id {
        return Err(NexusError::NotFound(format!(
            "target session mint does not belong to agent '{agent_id}'"
        )));
    }

    let cp = checkpoints
        .iter()
        .find(|c| c.checkpoint_id == archived.checkpoint_id)
        .ok_or_else(|| {
            NexusError::Store(format!(
                "archived mint '{}' references missing checkpoint '{}'",
                archived.mint.mint_id, archived.checkpoint_id
            ))
        })?;

    let leaf_rows = cp_repo
        .list_archived_leaf_hashes_for_checkpoint(&cp.checkpoint_id)
        .await?;
    if leaf_rows.len() as u64 != cp.mint_count {
        return Err(NexusError::Store(format!(
            "archive leaf count {} does not match checkpoint '{}' mint_count {}",
            leaf_rows.len(),
            cp.checkpoint_id,
            cp.mint_count
        )));
    }
    let mut ordered_hashes = Vec::with_capacity(leaf_rows.len());
    for (expected_idx, (leaf_idx, hash)) in leaf_rows.into_iter().enumerate() {
        if leaf_idx != expected_idx {
            return Err(NexusError::Store(format!(
                "archive leaf index gap in checkpoint '{}' (expected {expected_idx}, got {leaf_idx})",
                cp.checkpoint_id
            )));
        }
        ordered_hashes.push(hash);
    }

    let merkle_proof = build_merkle_inclusion_proof(
        &cp.checkpoint_id,
        cp.seq_no,
        &ordered_hashes,
        archived.leaf_index,
    )?;

    Ok(AncestryProofBundle {
        version: 1,
        agent_id: agent_id.to_string(),
        identity_key,
        target_mint: archived.mint,
        location: AncestryTargetLocation::Archived,
        merkle_proof: Some(merkle_proof),
        checkpoints,
        active_tail,
        head,
    })
}

// ---------------------------------------------------------------------------
// Pure offline verifier (`verify_ancestry_offline` — ZERO archive / DB access)
// ---------------------------------------------------------------------------

/// Offline, stateless cryptographic verifier for an [`AncestryProofBundle`].
///
/// Works completely without `session_mints_archive` or any SQLite database: verifies the operator
/// key attestation, optional pinned identity/operator public keys, the target mint's hash and
/// Ed25519 signature, the append-only signed checkpoint chain, the O(log N) Merkle inclusion
/// proof (for archived mints), and the contiguous hot active tail + head pointer.
pub fn verify_ancestry_offline(
    bundle: &AncestryProofBundle,
    expected_identity_pubkey: Option<&str>,
    expected_operator_pubkey: Option<&str>,
) -> AncestryVerificationReport {
    let mut errors = Vec::new();

    if bundle.version != 1 {
        errors.push(format!(
            "unsupported ancestry proof bundle version {}",
            bundle.version
        ));
    }

    // 1. Identity key + operator attestation binding.
    if bundle.identity_key.agent_id != bundle.agent_id {
        errors.push(format!(
            "identity_key.agent_id '{}' does not match bundle agent_id '{}'",
            bundle.identity_key.agent_id, bundle.agent_id
        ));
    }
    if let Err(err) = verify_identity_key_attestation(&bundle.identity_key) {
        errors.push(format!("identity key attestation invalid: {err}"));
    }
    if let Some(expected_pk) = expected_identity_pubkey
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !constant_time_eq(
            bundle.identity_key.identity_pubkey.as_bytes(),
            expected_pk.as_bytes(),
        ) {
            errors.push("identity_pubkey does not match expected trusted identity key".to_string());
        }
    }
    if let Some(expected_op) = expected_operator_pubkey
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !constant_time_eq(
            bundle.identity_key.attested_by_pubkey.as_bytes(),
            expected_op.as_bytes(),
        ) {
            errors.push("attested_by_pubkey does not match expected operator key".to_string());
        }
    }

    let identity_pubkey = bundle.identity_key.identity_pubkey.as_str();

    // 2. Target mint cryptographic integrity.
    if bundle.target_mint.agent_id != bundle.agent_id {
        errors.push(format!(
            "target_mint.agent_id '{}' does not match bundle agent_id '{}'",
            bundle.target_mint.agent_id, bundle.agent_id
        ));
    }
    if bundle.target_mint.identity_pubkey != identity_pubkey {
        errors.push("target_mint signed by unexpected identity_pubkey".to_string());
    }
    if let Err(err) = verify_mint_record(&bundle.target_mint) {
        errors.push(format!("target_mint invalid: {err}"));
    }

    // 3. Signed append-only checkpoint chain integrity (zero archive needed).
    errors.extend(verify_checkpoint_chain(
        &bundle.agent_id,
        Some(identity_pubkey),
        &bundle.checkpoints,
    ));

    // 4. Target membership verification (O(log N) Merkle proof for archived, exact match for active).
    let mut proof_steps = 0usize;
    match bundle.location {
        AncestryTargetLocation::Archived => match &bundle.merkle_proof {
            None => {
                errors.push("archived ancestry proof is missing merkle_proof".to_string());
            }
            Some(proof) => {
                proof_steps = proof.siblings.len();
                match bundle
                    .checkpoints
                    .iter()
                    .find(|c| c.checkpoint_id == proof.checkpoint_id)
                {
                    None => {
                        errors.push(format!(
                            "merkle_proof references checkpoint '{}' not present in checkpoint chain",
                            proof.checkpoint_id
                        ));
                    }
                    Some(cp) => {
                        if cp.seq_no != proof.checkpoint_seq_no {
                            errors.push(format!(
                                "merkle_proof seq_no {} disagrees with checkpoint seq_no {}",
                                proof.checkpoint_seq_no, cp.seq_no
                            ));
                        }
                        match usize::try_from(cp.mint_count) {
                            Ok(expected_count) => {
                                if let Err(err) = verify_merkle_inclusion_proof(
                                    proof,
                                    &bundle.target_mint.mint_hash,
                                    &cp.merkle_root,
                                    expected_count,
                                ) {
                                    errors.push(err);
                                }
                                // Boundary consistency checks when target is first/last leaf.
                                if proof.leaf_index == 0 {
                                    if bundle.target_mint.mint_id != cp.from_mint_id
                                        || bundle.target_mint.mint_hash != cp.from_mint_hash
                                    {
                                        errors.push(
                                            "leaf 0 target mint disagrees with checkpoint from_mint"
                                                .to_string(),
                                        );
                                    }
                                    if bundle.target_mint.prev_mint_hash
                                        != cp.prev_range_to_mint_hash
                                    {
                                        errors.push(
                                            "leaf 0 target mint prev_mint_hash disagrees with checkpoint prev_range_to_mint_hash"
                                                .to_string(),
                                        );
                                    }
                                }
                                if proof.leaf_index + 1 == expected_count
                                    && (bundle.target_mint.mint_id != cp.to_mint_id
                                        || bundle.target_mint.mint_hash != cp.to_mint_hash)
                                {
                                    errors.push(
                                        "final leaf target mint disagrees with checkpoint to_mint"
                                            .to_string(),
                                    );
                                }
                            }
                            Err(_) => {
                                errors.push(
                                    "checkpoint mint_count exceeds platform usize".to_string(),
                                );
                            }
                        }
                    }
                }
            }
        },
        AncestryTargetLocation::Active => {
            if bundle.merkle_proof.is_some() {
                errors.push("active ancestry proof must not include merkle_proof".to_string());
            }
            if !bundle.active_tail.iter().any(|m| {
                m.mint_id == bundle.target_mint.mint_id
                    && m.mint_hash == bundle.target_mint.mint_hash
            }) {
                errors.push("active target_mint is not present in bundle active_tail".to_string());
            }
        }
    }

    // 5. Verify hot active tail linked cleanly from the latest checkpoint (or genesis if none).
    let mut prev_hash = bundle.checkpoints.last().map(|cp| cp.to_mint_hash.clone());
    for (idx, mint) in bundle.active_tail.iter().enumerate() {
        if mint.agent_id != bundle.agent_id {
            errors.push(format!(
                "active_tail[{idx}] ({}): agent_id mismatch",
                mint.mint_id
            ));
        }
        if mint.identity_pubkey != identity_pubkey {
            errors.push(format!(
                "active_tail[{idx}] ({}): signed by unexpected identity_pubkey",
                mint.mint_id
            ));
        }
        if let Err(err) = verify_mint_record(mint) {
            errors.push(format!("active_tail[{idx}] ({}): {err}", mint.mint_id));
        }
        if mint.prev_mint_hash != prev_hash {
            errors.push(format!(
                "active_tail[{idx}] ({}): prev_mint_hash mismatch against {}",
                mint.mint_id,
                if idx == 0 && !bundle.checkpoints.is_empty() {
                    "latest checkpoint to_mint_hash"
                } else {
                    "predecessor mint"
                }
            ));
        }
        prev_hash = Some(mint.mint_hash.clone());
    }

    // 6. Head pointer consistency.
    if let Some(ref h) = bundle.head {
        if h.agent_id != bundle.agent_id {
            errors.push("head.agent_id does not match bundle agent_id".to_string());
        }
        if bundle.active_tail.is_empty() {
            match bundle.checkpoints.last() {
                Some(cp)
                    if cp.to_mint_id == h.head_mint_id && cp.to_mint_hash == h.head_mint_hash => {}
                Some(_) => errors.push(
                    "head does not match latest checkpoint to_mint when active_tail is empty"
                        .to_string(),
                ),
                None => errors.push(format!(
                    "head points to mint '{}' with empty checkpoints and active_tail",
                    h.head_mint_id
                )),
            }
        } else {
            match bundle
                .active_tail
                .iter()
                .find(|m| m.mint_id == h.head_mint_id)
            {
                None => errors.push(format!(
                    "head points to mint '{}' not present in active_tail",
                    h.head_mint_id
                )),
                Some(m) => {
                    if m.mint_hash != h.head_mint_hash || m.session_id != h.head_session_id {
                        errors
                            .push("head hash/session disagrees with active_tail mint".to_string());
                    }
                    if m.retired_at_ms.is_some() {
                        errors.push("head points to a retired mint".to_string());
                    }
                }
            }
        }
    } else if !bundle.active_tail.is_empty() || !bundle.checkpoints.is_empty() {
        errors.push("provenance chain exists without a head pointer".to_string());
    }

    AncestryVerificationReport {
        valid: errors.is_empty(),
        agent_id: bundle.agent_id.clone(),
        target_mint_id: bundle.target_mint.mint_id.clone(),
        target_session_id: bundle.target_mint.session_id.clone(),
        target_mint_hash: bundle.target_mint.mint_hash.clone(),
        location: bundle.location,
        checkpoint_count: bundle.checkpoints.len(),
        proof_steps,
        active_tail_count: bundle.active_tail.len(),
        head_mint_hash: bundle.head.as_ref().map(|h| h.head_mint_hash.clone()),
        identity_pubkey: Some(bundle.identity_key.identity_pubkey.clone()),
        errors,
    }
}

// ---------------------------------------------------------------------------
// Local crypto/encoding helpers
// ---------------------------------------------------------------------------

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
