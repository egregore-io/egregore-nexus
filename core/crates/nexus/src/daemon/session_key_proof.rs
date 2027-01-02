//! Per-session ephemeral Ed25519 key proof registry and client signer (T-1241).
//!
//! Demotes `NEXUS_CLIENT_KEY` to a session locator only: when the daemon launches or revives a
//! managed runtime, it mints a fresh 32-byte Ed25519 keypair, stores the verifying public key in
//! memory keyed by `session_id`, and writes the 32-byte private seed to a mode-0600 file under
//! `<nexus_home>/run/session-keys/<session_id>.key` referenced by `NEXUS_SESSION_KEY_FILE`.
//!
//! Every direct daemon-IPC call from that process tree signs
//! `nexus-session-proof-v1\0<request_id>\0<daemon_boot_id>\0<client_key>\0<ts_ms>` with the
//! ephemeral key. Bare `NEXUS_CLIENT_KEY` without a valid fresh Ed25519 proof fails closed.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::daemon_ipc::fill_csprng_bytes;
use super::handle_binding::HandleBindingDenied;

/// Environment variable carrying the path to the session's ephemeral mode-0600 Ed25519 seed file.
pub const NEXUS_SESSION_KEY_FILE_ENV: &str = "NEXUS_SESSION_KEY_FILE";

const PROOF_DOMAIN_PREFIX: &[u8] = b"nexus-session-proof-v1\0";
const PROOF_FRESHNESS_WINDOW_MS: i64 = 60_000;
const MAX_REPLAY_ENTRIES_PER_SESSION: usize = 256;
const MAX_KEY_FILE_BYTES: usize = 128;

/// Wire proof attached alongside `DaemonIpcRequest` on local socket/pipe frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionKeyProof {
    /// Base64url-unpadded 64-byte Ed25519 signature.
    pub signature: String,
    /// Epoch milliseconds when the proof was signed.
    pub ts_ms: i64,
}

/// Strictly local evidence. Neither a durable mint nor an owner attestation.
enum LockedBinding {
    Pending(String, String),
    Bound {
        ticket: String,
        agent: String,
        pid: u32,
        ticks: u64,
        signature: Signature,
    },
}

impl LockedBinding {
    fn agent(&self) -> &str {
        match self {
            Self::Pending(agent, _) | Self::Bound { agent, .. } => agent,
        }
    }
}

fn boot_payload(
    record: &SessionKeyRecord,
    session: &str,
    agent: &str,
    pid: u32,
    ticks: u64,
) -> Option<Vec<u8>> {
    serde_json::to_vec(&(
        "nexus-locked-agent-root",
        session,
        agent,
        pid,
        ticks,
        record.verifying_key.to_bytes(),
        record.client_key_sha256,
    ))
    .ok()
}

struct SessionKeyRecord {
    locked_binding: Option<LockedBinding>,
    verifying_key: VerifyingKey,
    client_key_sha256: [u8; 32],
    key_file_path: Option<PathBuf>,
    seen_request_ids: VecDeque<(String, i64)>,
}

/// Process-local registry of per-session Ed25519 verifying keys and root start-time ticks.
#[derive(Default)]
pub struct SessionKeyProofRegistry {
    // Never persisted, exported or reused as an owner signing key.
    boot_key: std::sync::OnceLock<SigningKey>,
    records: RwLock<HashMap<String, SessionKeyRecord>>,
    root_processes: RwLock<HashMap<String, (u32, Option<u64>)>>,
    auxiliary_roots: RwLock<HashMap<String, Vec<(u32, Option<u64>)>>>,
}

impl SessionKeyProofRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mint a fresh ephemeral Ed25519 keypair for `session_id`, persist its 32-byte seed to a
    /// mode-0600 file under `<nexus_home>/run/session-keys/`, and register the public key in
    /// memory. Any prior key file for `session_id` is replaced.
    pub fn mint_session_key(
        &self,
        nexus_home: &Path,
        session_id: &str,
        client_key: &str,
    ) -> std::io::Result<PathBuf> {
        let safe_id = sanitize_session_filename(session_id)?;
        let keys_dir = nexus_home.join("run").join("session-keys");
        std::fs::create_dir_all(&keys_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(&keys_dir, std::fs::Permissions::from_mode(0o700));
        }

        let mut seed = [0u8; 32];
        fill_csprng_bytes(&mut seed);
        let signing_key = SigningKey::from_bytes(&seed);
        let verifying_key = signing_key.verifying_key();
        let mut hex_seed = hex_encode_bytes(&seed);
        // Zeroize raw seed bytes before writing or returning.
        seed.fill(0);

        let key_path = keys_dir.join(format!("{safe_id}.key"));
        let _ = std::fs::remove_file(&key_path);
        let write_result = write_private_key_file(&key_path, &hex_seed);
        hex_seed.fill(0);
        write_result?;

        let client_key_sha256 = sha256_bytes(client_key.as_bytes());
        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            session_id.to_string(),
            SessionKeyRecord {
                verifying_key,
                client_key_sha256,
                key_file_path: Some(key_path.clone()),
                locked_binding: None,
                seen_request_ids: VecDeque::new(),
            },
        );
        Ok(key_path)
    }

    /// Mint a fresh mode-0600 session key file bound to the stored `client_key` handle
    /// (`sha256:<hex>` or legacy plaintext) without double-hashing `sha256:<hex>`.
    pub fn mint_session_key_from_stored_handle(
        &self,
        nexus_home: &Path,
        session_id: &str,
        stored_client_key: &str,
    ) -> std::io::Result<Option<PathBuf>> {
        let Some(client_key_sha256) = parse_stored_client_key_sha256(stored_client_key) else {
            return Ok(None);
        };
        let safe_id = sanitize_session_filename(session_id)?;
        let keys_dir = nexus_home.join("run").join("session-keys");
        std::fs::create_dir_all(&keys_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = std::fs::set_permissions(&keys_dir, std::fs::Permissions::from_mode(0o700));
        }

        let mut seed = [0u8; 32];
        fill_csprng_bytes(&mut seed);
        let signing_key = SigningKey::from_bytes(&seed);
        let verifying_key = signing_key.verifying_key();
        let mut hex_seed = hex_encode_bytes(&seed);
        seed.fill(0);

        let key_path = keys_dir.join(format!("{safe_id}.key"));
        let _ = std::fs::remove_file(&key_path);
        let write_result = write_private_key_file(&key_path, &hex_seed);
        hex_seed.fill(0);
        write_result?;

        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            session_id.to_string(),
            SessionKeyRecord {
                verifying_key,
                client_key_sha256,
                key_file_path: Some(key_path.clone()),
                locked_binding: None,
                seen_request_ids: VecDeque::new(),
            },
        );
        Ok(Some(key_path))
    }

    /// Register an already-known public key (for unit and integration tests).
    pub fn register_verifying_key(
        &self,
        session_id: &str,
        client_key: &str,
        verifying_key: VerifyingKey,
    ) {
        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            session_id.to_string(),
            SessionKeyRecord {
                verifying_key,
                client_key_sha256: sha256_bytes(client_key.as_bytes()),
                key_file_path: None,
                locked_binding: None,
                seen_request_ids: VecDeque::new(),
            },
        );
    }

    /// Record the spawned OS root PID and kernel start-time ticks for `session_id` to defeat PID
    /// reuse in `handle_binding`. Stored independently of whether an ephemeral key was minted so
    /// PID-reuse protection always applies.
    pub fn record_root_process(
        &self,
        session_id: &str,
        root_pid: u32,
        start_ticks: Option<u64>,
    ) {
        let mut guard = self
            .root_processes
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.insert(session_id.to_string(), (root_pid, start_ticks));
    }

    /// Record an auxiliary bound root process (e.g. a daemon-owned shared `codex app-server`
    /// spawning tool/MCP children on behalf of a session whose primary `os_pid` is its viewer).
    pub fn record_auxiliary_root_process(
        &self,
        session_id: &str,
        root_pid: u32,
        start_ticks: Option<u64>,
    ) {
        if root_pid == 0 {
            return;
        }
        let mut guard = self
            .auxiliary_roots
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.entry(session_id.to_string()).or_default();
        if let Some(existing) = entry.iter_mut().find(|(pid, _)| *pid == root_pid) {
            existing.1 = start_ticks;
        } else {
            entry.push((root_pid, start_ticks));
        }
    }

    /// Look up any auxiliary bound root processes recorded for `session_id`.
    pub fn auxiliary_root_processes(&self, session_id: &str) -> Vec<(u32, Option<u64>)> {
        let guard = self
            .auxiliary_roots
            .read()
            .unwrap_or_else(|e| e.into_inner());
        guard.get(session_id).cloned().unwrap_or_default()
    }

    /// Restore a previously saved root process entry (used to roll back an unpublished root PID
    /// if pre-publication signing fails).
    pub fn restore_root_process(&self, session_id: &str, prev: Option<(u32, Option<u64>)>) {
        let mut guard = self
            .root_processes
            .write()
            .unwrap_or_else(|e| e.into_inner());
        match prev {
            Some(entry) => {
                guard.insert(session_id.to_string(), entry);
            }
            None => {
                guard.remove(session_id);
            }
        }
    }

    /// Look up the recorded root OS process (`pid` + `start_ticks`) for `session_id`.
    pub fn root_process(&self, session_id: &str) -> Option<(u32, Option<u64>)> {
        let guard = self.root_processes.read().unwrap_or_else(|e| e.into_inner());
        guard.get(session_id).copied()
    }

    /// Look up the recorded kernel start ticks for `(session_id, root_pid)`.
    pub fn root_start_ticks(&self, session_id: &str, root_pid: u32) -> Option<u64> {
        let guard = self.root_processes.read().unwrap_or_else(|e| e.into_inner());
        let (recorded_pid, start_ticks) = guard.get(session_id)?;
        if *recorded_pid == root_pid {
            *start_ticks
        } else {
            None
        }
    }

    /// Restore an existing ephemeral Ed25519 session key from disk during live boot adoption
    /// (e.g. a detached `mux-host` or shared `codex app-server` that survived a daemon restart).
    /// Derives the verifying public key from the mode-0600 seed file, zeroizes the seed, and
    /// binds it to the session's stored `client_key` hash (`sha256:<hex>` or legacy plaintext).
    pub fn adopt_session_key_if_present(
        &self,
        nexus_home: &Path,
        session_id: &str,
        stored_client_key: &str,
    ) -> Option<PathBuf> {
        let safe_id = sanitize_session_filename(session_id).ok()?;
        let key_path = nexus_home
            .join("run")
            .join("session-keys")
            .join(format!("{safe_id}.key"));
        let mut seed = read_private_key_seed(&key_path)?;
        let Some(client_key_sha256) = parse_stored_client_key_sha256(stored_client_key) else {
            seed.fill(0);
            return None;
        };
        let verifying_key = SigningKey::from_bytes(&seed).verifying_key();
        seed.fill(0);
        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(
            session_id.to_string(),
            SessionKeyRecord {
                verifying_key,
                client_key_sha256,
                key_file_path: Some(key_path.clone()),
                locked_binding: None,
                seen_request_ids: VecDeque::new(),
            },
        );
        Some(key_path)
    }

    /// Look up the unique live session whose primary or auxiliary root process is an ancestor of
    /// `peer_pid` (verifying `start_ticks` to defeat PID reuse). Returns `Ok(None)` if no live
    /// bound session contains `peer_pid`, `Ok(Some(session_id))` if exactly one does, or
    /// `Err("ambiguous_session_ancestry")` if multiple live sessions match.
    pub fn find_unique_session_by_peer_ancestry(
        &self,
        peer_pid: u32,
        probe: &dyn crate::operator_provenance::ProcessProvenanceProbe,
    ) -> Result<Option<String>, &'static str> {
        let mut matched = HashSet::new();
        {
            let roots = self
                .root_processes
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for (session_id, &(root_pid, expected_start_ticks)) in roots.iter() {
                if super::handle_binding::verify_single_live_root(
                    peer_pid,
                    root_pid,
                    expected_start_ticks,
                    probe,
                )
                .is_ok()
                {
                    matched.insert(session_id.clone());
                }
            }
        }
        {
            let aux = self
                .auxiliary_roots
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for (session_id, entries) in aux.iter() {
                if matched.contains(session_id) {
                    continue;
                }
                if entries.iter().any(|&(aux_pid, aux_start_ticks)| {
                    super::handle_binding::verify_single_live_root(
                        peer_pid,
                        aux_pid,
                        aux_start_ticks,
                        probe,
                    )
                    .is_ok()
                }) {
                    matched.insert(session_id.clone());
                }
            }
        }
        match matched.len() {
            0 => Ok(None),
            1 => Ok(matched.into_iter().next()),
            _ => Err("ambiguous_session_ancestry"),
        }
    }

    /// Verify an Ed25519 session key proof for an anonymous (client-key-less) `whoami` request
    /// bound by OS peer ancestry. Always fails closed when no key is registered, `daemon_boot_id`
    /// is empty, or the proof is missing, expired, invalid, or replayed.
    pub fn verify_proof_by_session(
        &self,
        session_id: &str,
        request_id: &str,
        daemon_boot_id: &str,
        proof: Option<&SessionKeyProof>,
        now_ms: i64,
    ) -> Result<(), HandleBindingDenied> {
        if daemon_boot_id.is_empty() {
            return Err(HandleBindingDenied::KeyProofInvalid);
        }
        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        let Some(record) = guard.get_mut(session_id) else {
            return Err(HandleBindingDenied::KeyProofMissing);
        };
        let Some(proof) = proof else {
            return Err(HandleBindingDenied::KeyProofMissing);
        };
        if (now_ms.saturating_sub(proof.ts_ms)).abs() > PROOF_FRESHNESS_WINDOW_MS {
            return Err(HandleBindingDenied::KeyProofExpired);
        }
        let sig_bytes = decode_base64url_nopad(&proof.signature)
            .ok_or(HandleBindingDenied::KeyProofInvalid)?;
        let sig_arr: [u8; 64] = sig_bytes
            .try_into()
            .map_err(|_| HandleBindingDenied::KeyProofInvalid)?;
        let signature = Signature::from_bytes(&sig_arr);
        let payload = build_signing_payload(request_id, daemon_boot_id, "", proof.ts_ms);
        record
            .verifying_key
            .verify(&payload, &signature)
            .map_err(|_| HandleBindingDenied::KeyProofInvalid)?;

        let cutoff = now_ms.saturating_sub(PROOF_FRESHNESS_WINDOW_MS);
        while record
            .seen_request_ids
            .front()
            .is_some_and(|(_, ts)| *ts < cutoff)
        {
            record.seen_request_ids.pop_front();
        }
        if record
            .seen_request_ids
            .iter()
            .any(|(seen_id, _)| seen_id == request_id)
        {
            return Err(HandleBindingDenied::KeyProofReplayed);
        }
        if record.seen_request_ids.len() >= MAX_REPLAY_ENTRIES_PER_SESSION {
            record.seen_request_ids.pop_front();
        }
        record
            .seen_request_ids
            .push_back((request_id.to_string(), proof.ts_ms));
        Ok(())
    }

    /// Called only by the launch path that just minted this session key.
    pub(super) fn prepare_locked_binding(&self, session: &str, agent: &str, client: &str) -> bool {
        let Ok(mut records) = self.records.write() else {
            return false;
        };
        let Some(record) = records.get_mut(session) else {
            return false;
        };
        if client.is_empty()
            || agent.is_empty()
            || record.locked_binding.is_some()
            || record.client_key_sha256 != sha256_bytes(client.as_bytes())
        {
            return false;
        }
        record.locked_binding = Some(LockedBinding::Pending(
            agent.to_owned(),
            super::session_mint::derive_ticket_sha256(client),
        ));
        true
    }

    pub(super) fn pending_generation(&self, session: &str) -> Option<(String, [u8; 32])> {
        let records = self.records.read().ok()?;
        let record = records.get(session)?;
        let LockedBinding::Pending(agent, _) = record.locked_binding.as_ref()? else {
            return None;
        };
        Some((agent.clone(), record.verifying_key.to_bytes()))
    }

    /// Root changes require a fresh launch. Do not update a signed record in place.
    pub(super) fn pin_locked_binding(
        &self,
        session: &str,
        agent: &str,
        pid: u32,
        ticks: u64,
        expected: ([u8; 32], &str),
    ) {
        if pid == 0 || ticks == 0 || self.root_process(session) != Some((pid, Some(ticks))) {
            return;
        }
        let Ok(mut records) = self.records.write() else {
            return;
        };
        let Some(record) = records.get_mut(session) else {
            return;
        };
        let Some(LockedBinding::Pending(id, ticket)) = &record.locked_binding else {
            return;
        };
        let (generation, handle) = expected;
        if generation != record.verifying_key.to_bytes()
            || parse_stored_client_key_sha256(handle) != Some(record.client_key_sha256)
            || id != agent
        {
            return;
        }
        let Some(payload) = boot_payload(record, session, agent, pid, ticks) else {
            return;
        };
        let key = self.boot_key.get_or_init(|| {
            let mut seed = [0; 32];
            fill_csprng_bytes(&mut seed);
            let key = SigningKey::from_bytes(&seed);
            seed.fill(0);
            key
        });
        record.locked_binding = Some(LockedBinding::Bound {
            ticket: ticket.clone(),
            agent: agent.to_owned(),
            pid,
            ticks,
            signature: key.sign(&payload),
        });
    }

    pub(super) fn locked_generation(&self, session: &str, agent: &str) -> Option<[u8; 32]> {
        let records = self.records.read().ok()?;
        let record = records.get(session)?;
        (record.locked_binding.as_ref()?.agent() == agent).then(|| record.verifying_key.to_bytes())
    }

    /// Compare the original launch with the verified ledger snapshot under both locks.
    pub(super) fn retire_locked_binding(
        &self,
        session: &str,
        generation: [u8; 32],
        handle: &str,
        digest: &str,
        root: (u32, u64),
    ) -> Option<()> {
        let roots = self.root_processes.read().ok()?;
        let mut records = self.records.write().ok()?;
        let record = records.get_mut(session)?;
        if record.verifying_key.to_bytes() != generation
            || parse_stored_client_key_sha256(handle) != Some(record.client_key_sha256)
            || roots.get(session) != Some(&(root.0, Some(root.1)))
        {
            return None;
        }
        match record.locked_binding.as_ref() {
            // A concurrent caller already validated this exact generation.
            None => return Some(()),
            Some(LockedBinding::Bound { ticket, .. }) if ticket == digest => {
                let (_, pid, ticks) = self.verified_root(session, record)?;
                if (pid, ticks) != root {
                    return None;
                }
            }
            _ => return None,
        }
        record.locked_binding = None;
        Some(())
    }

    pub(super) fn requires_revalidation(&self, agent: &str, session: Option<&str>) -> bool {
        let Ok(records) = self.records.read() else {
            return true;
        };
        match session {
            Some(id) => records.get(id).is_some_and(|r| r.locked_binding.is_some()),
            None => records.values().any(|r| {
                r.locked_binding
                    .as_ref()
                    .is_some_and(|b| b.agent() == agent)
            }),
        }
    }

    pub(super) fn locked_binding(&self, session: &str) -> Option<(String, u32, u64)> {
        let records = self.records.read().ok()?;
        let record = records.get(session)?;
        self.verified_root(session, record)
    }

    fn verified_root(&self, session: &str, record: &SessionKeyRecord) -> Option<(String, u32, u64)> {
        let LockedBinding::Bound {
            agent,
            pid,
            ticks,
            signature,
            ..
        } = record.locked_binding.as_ref()?
        else {
            return None;
        };
        let payload = boot_payload(record, session, agent, *pid, *ticks)?;
        self.boot_key
            .get()?
            .verifying_key()
            .verify_strict(&payload, signature)
            .ok()?;
        Some((agent.clone(), *pid, *ticks))
    }

    /// Returns `true` when this daemon boot minted/registered an Ed25519 key for `session_id`.
    pub fn has_registered_key(&self, session_id: &str) -> bool {
        let guard = self.records.read().unwrap_or_else(|e| e.into_inner());
        guard.contains_key(session_id)
    }

    /// Number of active ephemeral Ed25519 session keys currently registered in memory.
    pub fn active_key_count(&self) -> usize {
        self.records.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Number of sessions with a recorded root OS process (`pid` + `start_ticks`).
    pub fn tracked_root_count(&self) -> usize {
        self.root_processes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Under the identity write lease, replace the session's ephemeral Ed25519 keypair (invalidating the previous
    /// verifying key, replay window, and on-disk `.key` file immediately) while preserving
    /// recorded `root_processes` and `auxiliary_roots` so a live running session keeps its
    /// verified process ancestry without restarting.
    pub fn rotate_session_key_preserving_roots(
        &self,
        nexus_home: &Path,
        session_id: &str,
        stored_client_key: &str,
    ) -> std::io::Result<Option<PathBuf>> {
        let old_path = {
            let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
            guard.remove(session_id).and_then(|r| r.key_file_path)
        };
        if let Some(path) = old_path {
            let _ = std::fs::remove_file(path);
        }
        self.mint_session_key_from_stored_handle(nexus_home, session_id, stored_client_key)
    }

    /// Revoke the session's verifying key, clear its root process records, and unlink its
    /// ephemeral private key file on stop/reap.
    pub fn revoke_session(&self, session_id: &str) {
        {
            let mut roots = self
                .root_processes
                .write()
                .unwrap_or_else(|e| e.into_inner());
            roots.remove(session_id);
        }
        {
            let mut aux = self
                .auxiliary_roots
                .write()
                .unwrap_or_else(|e| e.into_inner());
            aux.remove(session_id);
        }
        let removed = {
            let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
            guard.remove(session_id)
        };
        if let Some(record) = removed {
            if let Some(path) = record.key_file_path {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    /// Revoke `session_id` and also unlink any leftover on-disk `.key` file under `nexus_home`
    /// even if this daemon boot had not loaded the record into memory.
    pub fn revoke_session_with_home(&self, nexus_home: &Path, session_id: &str) {
        self.revoke_session(session_id);
        if let Ok(safe_id) = sanitize_session_filename(session_id) {
            let key_path = nexus_home
                .join("run")
                .join("session-keys")
                .join(format!("{safe_id}.key"));
            if std::fs::symlink_metadata(&key_path)
                .map(|m| m.file_type().is_file())
                .unwrap_or(false)
            {
                let _ = std::fs::remove_file(&key_path);
            }
        }
    }

    /// Sweep stale `.key` files under `<nexus_home>/run/session-keys/` whose session is neither
    /// in `active_sessions` nor registered in this daemon's live key registry. Never follows
    /// symlinks.
    pub fn sweep_stale_key_files(
        &self,
        nexus_home: &Path,
        active_sessions: &HashSet<String>,
    ) -> usize {
        let keys_dir = nexus_home.join("run").join("session-keys");
        let Ok(entries) = std::fs::read_dir(&keys_dir) else {
            return 0;
        };
        let registered: HashSet<String> = self
            .records
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if !meta.file_type().is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(session_id) = name.strip_suffix(".key") else {
                continue;
            };
            if active_sessions.contains(session_id) || registered.contains(session_id) {
                continue;
            }
            if std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }

    /// Verify a caller's Ed25519 key proof against the session's registered public key.
    ///
    /// If no key was registered for `session_id` (e.g. legacy pre-upgrade session surviving a
    /// daemon restart), returns `Ok(())` so process ancestry still governs without stranding live
    /// agents across an upgrade. Whenever a key IS registered, a missing, expired, invalid, or
    /// replayed proof fails closed.
    pub fn verify_proof(
        &self,
        session_id: &str,
        client_key: &str,
        request_id: &str,
        daemon_boot_id: &str,
        proof: Option<&SessionKeyProof>,
        now_ms: i64,
    ) -> Result<(), HandleBindingDenied> {
        let mut guard = self.records.write().unwrap_or_else(|e| e.into_inner());
        let Some(record) = guard.get_mut(session_id) else {
            return Ok(());
        };
        let Some(proof) = proof else {
            return Err(HandleBindingDenied::KeyProofMissing);
        };
        if sha256_bytes(client_key.as_bytes()) != record.client_key_sha256 {
            return Err(HandleBindingDenied::KeyProofInvalid);
        }
        if (now_ms.saturating_sub(proof.ts_ms)).abs() > PROOF_FRESHNESS_WINDOW_MS {
            return Err(HandleBindingDenied::KeyProofExpired);
        }
        let sig_bytes = decode_base64url_nopad(&proof.signature)
            .ok_or(HandleBindingDenied::KeyProofInvalid)?;
        let sig_arr: [u8; 64] = sig_bytes
            .try_into()
            .map_err(|_| HandleBindingDenied::KeyProofInvalid)?;
        let signature = Signature::from_bytes(&sig_arr);
        let payload = build_signing_payload(request_id, daemon_boot_id, client_key, proof.ts_ms);
        record
            .verifying_key
            .verify(&payload, &signature)
            .map_err(|_| HandleBindingDenied::KeyProofInvalid)?;

        // Prune expired replay entries and reject duplicate request_id inside the freshness window.
        let cutoff = now_ms.saturating_sub(PROOF_FRESHNESS_WINDOW_MS);
        while record
            .seen_request_ids
            .front()
            .is_some_and(|(_, ts)| *ts < cutoff)
        {
            record.seen_request_ids.pop_front();
        }
        if record
            .seen_request_ids
            .iter()
            .any(|(seen_id, _)| seen_id == request_id)
        {
            return Err(HandleBindingDenied::KeyProofReplayed);
        }
        if record.seen_request_ids.len() >= MAX_REPLAY_ENTRIES_PER_SESSION {
            record.seen_request_ids.pop_front();
        }
        record
            .seen_request_ids
            .push_back((request_id.to_string(), proof.ts_ms));
        Ok(())
    }
}

/// Sign a daemon IPC proof using a raw 32-byte Ed25519 seed.
pub fn sign_with_seed(
    seed: &[u8; 32],
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> SessionKeyProof {
    let signing_key = SigningKey::from_bytes(seed);
    let payload = build_signing_payload(request_id, daemon_boot_id, client_key, ts_ms);
    let sig = signing_key.sign(&payload);
    SessionKeyProof {
        signature: encode_base64url_nopad(&sig.to_bytes()),
        ts_ms,
    }
}

/// Read the session's ephemeral Ed25519 seed file (`O_NOFOLLOW`, bounded to 128 bytes) and sign a
/// proof for `(request_id, daemon_boot_id, client_key, ts_ms)`.
pub fn sign_from_key_file(
    key_file: &Path,
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Option<SessionKeyProof> {
    let mut seed = read_private_key_seed(key_file)?;
    let proof = sign_with_seed(&seed, request_id, daemon_boot_id, client_key, ts_ms);
    seed.fill(0);
    Some(proof)
}

/// Sign a daemon IPC proof from `NEXUS_SESSION_KEY_FILE` in the process environment if present.
pub fn sign_from_env(
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Option<SessionKeyProof> {
    let path = std::env::var_os(NEXUS_SESSION_KEY_FILE_ENV)?;
    if path.is_empty() {
        return None;
    }
    sign_from_key_file(Path::new(&path), request_id, daemon_boot_id, client_key, ts_ms)
}

fn build_signing_payload(
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Vec<u8> {
    let ts_str = ts_ms.to_string();
    let mut out = Vec::with_capacity(
        PROOF_DOMAIN_PREFIX.len()
            + request_id.len()
            + daemon_boot_id.len()
            + client_key.len()
            + ts_str.len()
            + 3,
    );
    out.extend_from_slice(PROOF_DOMAIN_PREFIX);
    out.extend_from_slice(request_id.as_bytes());
    out.push(0);
    out.extend_from_slice(daemon_boot_id.as_bytes());
    out.push(0);
    out.extend_from_slice(client_key.as_bytes());
    out.push(0);
    out.extend_from_slice(ts_str.as_bytes());
    out
}

fn sanitize_session_filename(session_id: &str) -> std::io::Result<String> {
    let trimmed = session_id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid session_id for ephemeral session key file",
        ));
    }
    Ok(trimmed.to_string())
}

fn write_private_key_file(path: &Path, content: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path)?;
    file.write_all(content)?;
    file.sync_data()?;
    Ok(())
}

fn read_private_key_seed(path: &Path) -> Option<[u8; 32]> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_KEY_FILE_BYTES as u64 {
        return None;
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    file.read_to_end(&mut buf).ok()?;
    let trimmed = std::str::from_utf8(&buf).ok()?.trim();
    let decoded = hex_decode_32(trimmed);
    buf.fill(0);
    decoded
}

fn parse_stored_client_key_sha256(stored: &str) -> Option<[u8; 32]> {
    let trimmed = stored.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(hex) = trimmed.strip_prefix(nexus_store::client_key::STORED_PREFIX) {
        hex_decode_32(hex)
    } else {
        Some(sha256_bytes(trimmed.as_bytes()))
    }
}

fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(data);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn hex_encode_bytes(bytes: &[u8]) -> Vec<u8> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    out
}

fn hex_decode_32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let bytes = s.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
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

fn encode_base64url_nopad(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(char::from(TABLE[((triple >> 18) & 0x3f) as usize]));
        out.push(char::from(TABLE[((triple >> 12) & 0x3f) as usize]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[((triple >> 6) & 0x3f) as usize]));
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[(triple & 0x3f) as usize]));
        }
    }
    out
}

fn decode_base64url_nopad(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || bytes.len() % 4 == 1 {
        return None;
    }
    let val = |b: u8| -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some(u32::from(b - b'A')),
            b'a'..=b'z' => Some(u32::from(b - b'a' + 26)),
            b'0'..=b'9' => Some(u32::from(b - b'0' + 52)),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((bytes.len() * 3) / 4);
    for chunk in bytes.chunks(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push(((a << 2) | (b >> 4)) as u8);
        if chunk.len() > 2 {
            let c = val(chunk[2])?;
            out.push((((b & 0x0f) << 4) | (c >> 2)) as u8);
            if chunk.len() > 3 {
                let d = val(chunk[3])?;
                out.push((((c & 0x03) << 6) | d) as u8);
            }
        }
    }
    Some(out)
}
