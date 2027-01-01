//! Per-boot local-operator Ed25519 proof service shared by `bridge.connect` and `live.command`.
//!
//! Security boundary:
//! - Only a local non-agent, non-plugin human UI process (OS-peer-verified same UID, excluded from
//!   managed agent/plugin PIDs) can register its ephemeral in-memory Ed25519 public key via
//!   `local.operator.proof.register` to receive a Nexus-signed boot-scoped attestation.
//! - The bridge NEVER holds the private key; it passes signed `operatorProof` objects straight
//!   through to Nexus.
//! - Every command signature covers `(daemonBootId, action, targetDigest, nonce, issuedAtMs)` where
//!   `targetDigest = sha256(canonicalJson({ callId, method, params }))` (matching
//!   `canonicalTargetDigest` / `encodeOperatorProof` in the JavaScript SDK).
//! - Core explicitly rejects stale (`proof_expired`), cross-boot (`wrong_boot`), replayed
//!   (`proof_replayed`), tampered (`target_digest_mismatch` / `invalid_signature`), untrusted
//!   (`untrusted_attestation`), or missing (`missing_operator_proof`) proofs.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use base64::engine::general_purpose::{STANDARD as B64_STD, URL_SAFE_NO_PAD as B64_URL};
use base64::Engine;
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

fn generate_signing_key() -> SigningKey {
    let mut seed = [0_u8; 32];
    crate::daemon::daemon_ipc::fill_csprng_bytes(&mut seed);
    SigningKey::from_bytes(&seed)
}

/// Maximum age of a signed per-call proof (60 seconds).
pub const PROOF_MAX_AGE_MS: i64 = 60_000;
/// Maximum allowed future clock skew for a signed proof (10 seconds).
pub const PROOF_MAX_FUTURE_SKEW_MS: i64 = 10_000;
/// Lifetime of a per-boot operator key attestation (24 hours; invalidated sooner on daemon restart).
pub const ATTESTATION_TTL_MS: i64 = 24 * 60 * 60 * 1000;

const MAX_REPLAY_NONCES: usize = 16_384;
const MAX_COMMAND_OUTCOMES: usize = 4_096;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Canonical JSON serialization matching `sdk/javascript/src/program.mjs` (`canonicalJson`).
pub fn canonical_json(value: &Value) -> String {
    fn write_canonical(val: &Value, out: &mut String) {
        match val {
            Value::Null => out.push_str("null"),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Number(n) => out.push_str(&n.to_string()),
            Value::String(s) => {
                if let Ok(encoded) = serde_json::to_string(s) {
                    out.push_str(&encoded);
                }
            }
            Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_canonical(item, out);
                }
                out.push(']');
            }
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (i, key) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    if let Ok(encoded_key) = serde_json::to_string(key) {
                        out.push_str(&encoded_key);
                    }
                    out.push(':');
                    write_canonical(&map[*key], out);
                }
                out.push('}');
            }
        }
    }
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

/// Hex SHA-256 digest of `canonical_json(value)`, identical to `canonicalTargetDigest` in SDK.
pub fn canonical_target_digest(value: &Value) -> String {
    let digest = Sha256::digest(canonical_json(value).as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// Daemon-signed attestation binding an ephemeral Electron public key to this daemon boot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorKeyAttestation {
    pub daemon_boot_id: String,
    pub pubkey: String,
    pub pid: u32,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub sig: String,
}

impl OperatorKeyAttestation {
    fn signing_bytes(&self) -> Vec<u8> {
        format!(
            "nexus-operator-attestation-v1\n{}\n{}\n{}\n{}\n{}",
            self.daemon_boot_id, self.pubkey, self.pid, self.issued_at_ms, self.expires_at_ms
        )
        .into_bytes()
    }
}

/// Signed per-call (or per-connection) operator proof carried by `bridge.connect` and `live.command`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignedOperatorProof {
    pub daemon_boot_id: String,
    pub action: String,
    pub target_digest: String,
    pub nonce: String,
    pub issued_at_ms: i64,
    pub attestation: OperatorKeyAttestation,
    pub sig: String,
}

impl SignedOperatorProof {
    pub fn signing_bytes(&self) -> Vec<u8> {
        format!(
            "nexus-operator-proof-v1\n{}\n{}\n{}\n{}\n{}",
            self.daemon_boot_id, self.action, self.target_digest, self.nonce, self.issued_at_ms
        )
        .into_bytes()
    }

    /// Decode either a JSON object or a base64url-encoded `encodeOperatorProof(...)` string.
    pub fn from_wire_value(value: &Value) -> Result<Self, OperatorProofError> {
        if let Some(encoded) = value.as_str() {
            let bytes = B64_URL
                .decode(encoded.trim())
                .map_err(|_| OperatorProofError::Malformed("invalid base64url operatorProof"))?;
            serde_json::from_slice(&bytes)
                .map_err(|_| OperatorProofError::Malformed("invalid JSON inside operatorProof"))
        } else {
            serde_json::from_value(value.clone())
                .map_err(|_| OperatorProofError::Malformed("invalid operatorProof object"))
        }
    }
}

/// Structured denial reasons so callers know exactly why a proof was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorProofError {
    Missing,
    Malformed(&'static str),
    WrongBoot,
    ProofExpired,
    ProofReplayed,
    DesktopParentNotRegistered,
    UntrustedAttestation,
    TargetDigestMismatch,
    ActionMismatch,
    InvalidSignature,
}

impl OperatorProofError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Missing => "missing_operator_proof",
            Self::Malformed(_) => "malformed_operator_proof",
            Self::WrongBoot => "wrong_boot",
            Self::ProofExpired => "proof_expired",
            Self::ProofReplayed => "proof_replayed",
            Self::DesktopParentNotRegistered => "desktop_parent_not_registered",
            Self::UntrustedAttestation => "untrusted_attestation",
            Self::TargetDigestMismatch => "target_digest_mismatch",
            Self::ActionMismatch => "action_mismatch",
            Self::InvalidSignature => "invalid_signature",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::Missing => "missing_operator_proof: operator signature is required".into(),
            Self::Malformed(detail) => format!("malformed_operator_proof: {detail}"),
            Self::WrongBoot => {
                "wrong_boot: operator proof was issued for a different Nexus boot".into()
            }
            Self::ProofExpired => "proof_expired: operator proof timestamp is outside allowed window".into(),
            Self::ProofReplayed => "proof_replayed: operator proof nonce was already used".into(),
            Self::DesktopParentNotRegistered => {
                "desktop_parent_not_registered: the desktop must register before its bridge".into()
            }
            Self::UntrustedAttestation => {
                "untrusted_attestation: operator key attestation was not signed by this daemon".into()
            }
            Self::TargetDigestMismatch => {
                "target_digest_mismatch: signed target digest does not match command payload".into()
            }
            Self::ActionMismatch => "action_mismatch: signed action does not match request".into(),
            Self::InvalidSignature => "invalid_signature: Ed25519 signature verification failed".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum InFlightCommandResult {
    Completed(Value),
    Aborted,
}

pub enum CommandSlot {
    Completed(Value),
    Wait(tokio::sync::watch::Receiver<Option<InFlightCommandResult>>),
    Owner(CommandExecutionGuard),
}

pub struct CommandExecutionGuard {
    service: Arc<OperatorProofService>,
    call_id: String,
    settled: bool,
}

impl CommandExecutionGuard {
    pub fn complete(mut self, target_digest: String, outcome: Value) {
        let mut guard = lock(&self.service.state);
        guard.record_outcome(self.call_id.clone(), target_digest, outcome.clone());
        if let Some((_, tx)) = guard.in_flight.remove(&self.call_id) {
            let _ = tx.send(Some(InFlightCommandResult::Completed(outcome)));
        }
        self.settled = true;
    }
}

impl Drop for CommandExecutionGuard {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut guard = lock(&self.service.state);
        let outcome = guard.outcomes.get(&self.call_id).map(|(_, v)| v.clone());
        if let Some((_, tx)) = guard.in_flight.remove(&self.call_id) {
            let signal = match outcome {
                Some(v) => InFlightCommandResult::Completed(v),
                None => InFlightCommandResult::Aborted,
            };
            let _ = tx.send(Some(signal));
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
pub(crate) type DesktopBinding = (u32, u64, Option<(u32, u64)>);

#[derive(Default)]
struct ReplayAndOutcomeState {
    #[cfg(any(target_os = "linux", windows))]
    desktop: HashMap<u32, (DesktopBinding, OperatorKeyAttestation)>,
    seen_nonces: HashSet<String>,
    nonce_order: VecDeque<(String, i64)>,
    outcomes: HashMap<String, (String, Value)>,
    outcome_order: VecDeque<String>,
    in_flight: HashMap<
        String,
        (
            String,
            tokio::sync::watch::Sender<Option<InFlightCommandResult>>,
        ),
    >,
}

impl ReplayAndOutcomeState {
    fn record_nonce(&mut self, nonce: &str, time: i64) -> bool {
        // Never evict a still-valid nonce to make room for another request.
        while self.nonce_order.front().is_some_and(|(_, until)| *until < time) {
            if let Some((oldest, _)) = self.nonce_order.pop_front() {
                self.seen_nonces.remove(&oldest);
            }
        }
        if self.nonce_order.len() >= MAX_REPLAY_NONCES || !self.seen_nonces.insert(nonce.into()) {
            return false;
        }
        let until = time.saturating_add(PROOF_MAX_AGE_MS + PROOF_MAX_FUTURE_SKEW_MS);
        self.nonce_order.push_back((nonce.to_string(), until));
        true
    }

    fn record_outcome(&mut self, call_id: String, target_digest: String, outcome: Value) {
        if !self.outcomes.contains_key(&call_id) {
            self.outcome_order.push_back(call_id.clone());
        }
        self.outcomes.insert(call_id, (target_digest, outcome));
        while self.outcome_order.len() > MAX_COMMAND_OUTCOMES {
            if let Some(oldest) = self.outcome_order.pop_front() {
                self.outcomes.remove(&oldest);
            }
        }
    }
}

/// Per-boot daemon service issuing and verifying local-operator Ed25519 proofs.
pub struct OperatorProofService {
    daemon_boot_id: RwLock<String>,
    daemon_signing_key: SigningKey,
    state: Mutex<ReplayAndOutcomeState>,
}

impl OperatorProofService {
    pub fn new(daemon_boot_id: String) -> Self {
        let daemon_signing_key = generate_signing_key();
        Self {
            daemon_boot_id: RwLock::new(daemon_boot_id),
            daemon_signing_key,
            state: Mutex::new(ReplayAndOutcomeState::default()),
        }
    }

    pub fn bind_daemon_boot_id(&self, boot_id: &str) {
        if !boot_id.trim().is_empty() {
            let mut guard = self
                .daemon_boot_id
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = boot_id.trim().to_string();
        }
    }

    pub fn daemon_boot_id(&self) -> String {
        self.daemon_boot_id
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Issue a boot-scoped attestation for an ephemeral Electron Ed25519 public key (32-byte raw
    /// key encoded as standard or url-safe base64).
    pub fn register_operator_pubkey(
        &self,
        pubkey_b64: &str,
        pid: u32,
        now_ms: i64,
    ) -> Result<OperatorKeyAttestation, OperatorProofError> {
        let _ = decode_verifying_key(pubkey_b64)?;
        let mut att = OperatorKeyAttestation {
            daemon_boot_id: self.daemon_boot_id(),
            pubkey: pubkey_b64.trim().to_string(),
            pid,
            issued_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(ATTESTATION_TTL_MS),
            sig: String::new(),
        };
        let sig = self.daemon_signing_key.sign(&att.signing_bytes());
        att.sig = B64_STD.encode(sig.to_bytes());
        Ok(att)
    }

    /// Keep one exit notification per enrolled process generation. On exit,
    /// also retire backend keys whose direct parent was that process.
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn enroll_desktop(
        self: &Arc<Self>,
        key: &str,
        binding: DesktopBinding,
        probe: &dyn crate::operator_provenance::ProcessProvenanceProbe,
        time: i64,
    ) -> Result<OperatorKeyAttestation, OperatorProofError> {
        #[cfg(windows)]
        let exit = {
            let peer = super::windows_desktop_peer::WindowsDesktopPeer::capture(binding.0)
                .map_err(|_| OperatorProofError::UntrustedAttestation)?;
            if peer.start_ticks() != binding.1 || peer.recheck().is_err() {
                return Err(OperatorProofError::UntrustedAttestation);
            }
            peer
        };
        #[cfg(target_os = "linux")]
        let exit = {
            use rustix::process::{pidfd_open, Pid, PidfdFlags};
            use tokio::io::unix::AsyncFd;
            let pid = i32::try_from(binding.0).ok().and_then(Pid::from_raw)
                .ok_or(OperatorProofError::UntrustedAttestation)?;
            let handle = pidfd_open(pid, PidfdFlags::empty())
                .map_err(|_| OperatorProofError::UntrustedAttestation)?;
            AsyncFd::new(handle).map_err(|_| OperatorProofError::UntrustedAttestation)?
        };
        if probe.process_start_ticks(binding.0) != Some(binding.1) {
            return Err(OperatorProofError::UntrustedAttestation);
        }
        let watching = lock(&self.state).desktop.get(&binding.0)
            .is_some_and(|(old, _)| *old == binding);
        let att = self.register_desktop(key, binding, time)?;
        if !watching {
            let service = Arc::downgrade(self);
            tokio::spawn(async move {
                #[cfg(target_os = "linux")]
                let _ = exit.readable().await;
                // Use the original process handle, never a reopened, possibly reused PID.
                // Requests also check liveness synchronously before accepting a proof.
                #[cfg(windows)]
                while exit.recheck().is_ok() {
                    if service.strong_count() == 0 {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                if let Some(service) = service.upgrade() {
                    lock(&service.state).desktop.retain(|_, (peer, _)| {
                        *peer != binding && peer.2 != Some((binding.0, binding.1))
                    });
                }
            });
        }
        Ok(att)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn register_desktop(
        &self,
        key: &str,
        binding: DesktopBinding,
        time: i64,
    ) -> Result<OperatorKeyAttestation, OperatorProofError> {
        let att = self.register_operator_pubkey(key, binding.0, time)?;
        let mut state = lock(&self.state);
        state.desktop.retain(|_, (_, old)| old.expires_at_ms >= time);
        if let Some((pid, birth)) = binding.2 {
            let (parent, parent_key) = state.desktop.get(&pid)
                .ok_or(OperatorProofError::DesktopParentNotRegistered)?;
            if *parent != (pid, birth, None)
                || decode_verifying_key(&parent_key.pubkey).ok() == decode_verifying_key(&att.pubkey).ok()
                || parent_key.daemon_boot_id != att.daemon_boot_id
            {
                return Err(OperatorProofError::UntrustedAttestation);
            }
        }
        state.desktop.insert(binding.0, (binding, att.clone()));
        Ok(att)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn desktop_registered(&self, pid: u32, probe: &dyn crate::operator_provenance::ProcessProvenanceProbe) -> bool {
        let mut state = lock(&self.state);
        let Some(((_, birth, _), _)) = state.desktop.get(&pid) else { return false };
        let observed = probe.process_start_ticks(pid);
        // An unavailable generation must not turn an enrolled caller into
        // an ordinary unsigned caller. The held handle retires it on exit.
        #[cfg(windows)]
        if observed.is_none() {
            return true;
        }
        if observed == Some(*birth) {
            return true;
        }
        state.desktop.remove(&pid);
        state.desktop.retain(|_, (peer, _)| !peer.2.is_some_and(|(parent, _)| parent == pid));
        false
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn verify_desktop(
        &self,
        binding: DesktopBinding,
        proof: &SignedOperatorProof,
        action: &str,
        target: &Value,
        time: i64,
    ) -> Result<(), OperatorProofError> {
        {
            let state = lock(&self.state);
            if !state.desktop.get(&binding.0).is_some_and(|(peer, key)| {
                *peer == binding && *key == proof.attestation
            }) {
                return Err(OperatorProofError::UntrustedAttestation);
            }
            if let Some((pid, birth)) = binding.2 {
                if !state.desktop.get(&pid).is_some_and(|(parent, key)| {
                    *parent == (pid, birth, None) && key.expires_at_ms >= time
                        && key.daemon_boot_id == proof.daemon_boot_id
                }) {
                    return Err(OperatorProofError::UntrustedAttestation);
                }
            }
        }
        self.verify_proof(proof, action, &canonical_target_digest(target), time)
    }

    /// Verify a signed operator proof for `expected_action` and `expected_target_digest`.
    /// Records `proof.nonce` on success so replays are explicitly refused with `ProofReplayed`.
    pub fn verify_proof(
        &self,
        proof: &SignedOperatorProof,
        expected_action: &str,
        expected_target_digest: &str,
        now_ms: i64,
    ) -> Result<(), OperatorProofError> {
        let current_boot_id = self.daemon_boot_id();
        if proof.daemon_boot_id != current_boot_id
            || proof.attestation.daemon_boot_id != current_boot_id
        {
            return Err(OperatorProofError::WrongBoot);
        }
        if proof.action != expected_action {
            return Err(OperatorProofError::ActionMismatch);
        }
        if proof.nonce.trim().is_empty() || proof.nonce.len() > 256 {
            return Err(OperatorProofError::Malformed("nonce must be 1..=256 chars"));
        }
        if now_ms.saturating_sub(proof.issued_at_ms) > PROOF_MAX_AGE_MS
            || proof.issued_at_ms.saturating_sub(now_ms) > PROOF_MAX_FUTURE_SKEW_MS
            || now_ms > proof.attestation.expires_at_ms
        {
            return Err(OperatorProofError::ProofExpired);
        }
        if proof.target_digest != expected_target_digest {
            return Err(OperatorProofError::TargetDigestMismatch);
        }

        // 1. Verify daemon's signature on the key attestation.
        let att_sig = decode_signature(&proof.attestation.sig)
            .map_err(|_| OperatorProofError::UntrustedAttestation)?;
        self.daemon_signing_key
            .verifying_key()
            .verify(&proof.attestation.signing_bytes(), &att_sig)
            .map_err(|_| OperatorProofError::UntrustedAttestation)?;

        // 2. Verify Electron's signature on the command/connect proof.
        let client_vk = decode_verifying_key(&proof.attestation.pubkey)?;
        let call_sig = decode_signature(&proof.sig)?;
        client_vk
            .verify(&proof.signing_bytes(), &call_sig)
            .map_err(|_| OperatorProofError::InvalidSignature)?;

        // 3. Enforce single-use nonce (explicit replay refusal).
        let mut guard = lock(&self.state);
        if !guard.record_nonce(&proof.nonce, now_ms) {
            return Err(OperatorProofError::ProofReplayed);
        }
        Ok(())
    }

    pub fn record_command_outcome(&self, call_id: String, target_digest: String, outcome: Value) {
        lock(&self.state).record_outcome(call_id, target_digest, outcome);
    }

    pub fn lookup_command_outcome(&self, call_id: &str) -> Option<Value> {
        lock(&self.state)
            .outcomes
            .get(call_id)
            .map(|(_, outcome)| outcome.clone())
    }

    pub fn is_command_in_flight(&self, call_id: &str) -> bool {
        lock(&self.state).in_flight.contains_key(call_id)
    }

    /// Look up an earlier outcome for `call_id`, refusing if `call_id` was originally executed
    /// with a different canonical target digest.
    pub fn lookup_command_outcome_for_digest(
        &self,
        call_id: &str,
        expected_digest: &str,
    ) -> Result<Option<Value>, OperatorProofError> {
        let guard = lock(&self.state);
        match guard.outcomes.get(call_id) {
            None => Ok(None),
            Some((recorded_digest, outcome)) if recorded_digest == expected_digest => {
                Ok(Some(outcome.clone()))
            }
            Some(_) => Err(OperatorProofError::TargetDigestMismatch),
        }
    }

    /// Atomically claim single-flight ownership of `call_id` or join an existing in-flight
    /// execution / return an already-recorded outcome. Overlapping retries with the same
    /// `call_id` and matching digest wait for the first execution instead of running twice;
    /// reusing `call_id` with a different digest is refused immediately.
    pub fn begin_command(
        self: &Arc<Self>,
        call_id: &str,
        expected_digest: &str,
    ) -> Result<CommandSlot, OperatorProofError> {
        let mut guard = lock(&self.state);
        if let Some((recorded_digest, outcome)) = guard.outcomes.get(call_id) {
            if recorded_digest == expected_digest {
                return Ok(CommandSlot::Completed(outcome.clone()));
            }
            return Err(OperatorProofError::TargetDigestMismatch);
        }
        if let Some((active_digest, tx)) = guard.in_flight.get(call_id) {
            if active_digest == expected_digest {
                return Ok(CommandSlot::Wait(tx.subscribe()));
            }
            return Err(OperatorProofError::TargetDigestMismatch);
        }
        let (tx, _rx) = tokio::sync::watch::channel(None);
        guard
            .in_flight
            .insert(call_id.to_string(), (expected_digest.to_string(), tx));
        Ok(CommandSlot::Owner(CommandExecutionGuard {
            service: Arc::clone(self),
            call_id: call_id.to_string(),
            settled: false,
        }))
    }
}

fn decode_verifying_key(encoded: &str) -> Result<VerifyingKey, OperatorProofError> {
    let trimmed = encoded.trim();
    let bytes = B64_STD
        .decode(trimmed)
        .or_else(|_| B64_URL.decode(trimmed))
        .map_err(|_| OperatorProofError::Malformed("invalid base64 pubkey"))?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| OperatorProofError::Malformed("Ed25519 pubkey must be 32 bytes"))?;
    VerifyingKey::from_bytes(&arr)
        .map_err(|_| OperatorProofError::Malformed("invalid Ed25519 pubkey"))
}

fn decode_signature(encoded: &str) -> Result<Signature, OperatorProofError> {
    let trimmed = encoded.trim();
    let bytes = B64_STD
        .decode(trimmed)
        .or_else(|_| B64_URL.decode(trimmed))
        .map_err(|_| OperatorProofError::InvalidSignature)?;
    let arr: [u8; 64] = bytes
        .try_into()
        .map_err(|_| OperatorProofError::InvalidSignature)?;
    Ok(Signature::from_bytes(&arr))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sign_call(
        client_key: &SigningKey,
        att: &OperatorKeyAttestation,
        action: &str,
        nonce: &str,
        target: &Value,
        issued_at_ms: i64,
    ) -> SignedOperatorProof {
        let mut proof = SignedOperatorProof {
            daemon_boot_id: att.daemon_boot_id.clone(),
            action: action.to_string(),
            target_digest: canonical_target_digest(target),
            nonce: nonce.to_string(),
            issued_at_ms,
            attestation: att.clone(),
            sig: String::new(),
        };
        let sig = client_key.sign(&proof.signing_bytes());
        proof.sig = B64_STD.encode(sig.to_bytes());
        proof
    }

    #[cfg(any(target_os = "linux", windows))]
    #[tokio::test]
    async fn desktop_exit_retires_child_and_parent_keys() {
        use crate::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe};
        #[cfg(windows)]
        let mut command = tokio::process::Command::new("cmd.exe");
        #[cfg(windows)]
        command.args(["/d", "/q", "/k"]);
        #[cfg(target_os = "linux")]
        let mut command = tokio::process::Command::new("cat");
        let mut child = command
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true).spawn().unwrap();
        let pid = child.id().unwrap();
        let birth = OsProcessProvenanceProbe.process_start_ticks(pid).unwrap();
        let service = Arc::new(OperatorProofService::new("boot".into()));
        let key = || B64_STD.encode(generate_signing_key().verifying_key().as_bytes());
        assert!(service.enroll_desktop(&key(), (pid, birth + 1, None), &OsProcessProvenanceProbe, 1).is_err());
        service.enroll_desktop(&key(), (pid, birth, None), &OsProcessProvenanceProbe, 1).unwrap();
        service.register_desktop(&key(), (pid + 1, 21, Some((pid, birth))), 2).unwrap();
        #[cfg(windows)]
        child.start_kill().unwrap();
        drop(child.stdin.take());
        child.wait().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !lock(&service.state).desktop.is_empty() {
                tokio::task::yield_now().await;
            }
        }).await.expect("process exit must revoke both keys");
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn desktop_child_needs_live_registered_parent_and_its_own_single_use_proof() {
        let svc = OperatorProofService::new("boot".into());
        let key = generate_signing_key();
        let public = B64_STD.encode(key.verifying_key().to_bytes());
        let parent = (41, 123, None);
        let child = (42, 124, Some((41, 123)));
        assert_eq!(svc.register_desktop(&public, child, 1).unwrap_err(), OperatorProofError::DesktopParentNotRegistered);
        let root = B64_STD.encode(generate_signing_key().verifying_key().to_bytes());
        svc.register_desktop(&root, parent, 2).unwrap();
        assert_eq!(svc.register_desktop(&root, child, 3).unwrap_err(), OperatorProofError::UntrustedAttestation);
        let att = svc.register_desktop(&public, child, 4).unwrap();
        let call = json!({"mode":"query","method":"live.subscribe","params":{}});
        let proof = sign_call(&key, &att, "daemon.ipc", "request", &call, 5);
        let check = |peer| svc.verify_desktop(peer, &proof, "daemon.ipc", &call, 6);
        assert!(check(parent).is_err());
        assert!(check((42, 125, child.2)).is_err());
        assert!(check((42, 124, None)).is_err());
        assert_eq!(check(child), Ok(()));
        assert_eq!(check(child), Err(OperatorProofError::ProofReplayed));
        let owner = json!({"mode":"query","method":"local.gateway.ownerRequest","params":{
            "method":"POST","origin":"http://127.0.0.1:8080",
            "pathAndQuery":"/api/v1/links/accept?preview=false","bodyBase64":"e30="
        }});
        let signed = sign_call(&key, &att, "daemon.ipc", "owner", &owner, 5);
        for (field, value) in [
            ("method", "GET"),
            ("origin", "http://127.0.0.1:8081"),
            ("pathAndQuery", "/api/v1/links/accept?preview=true"),
            ("bodyBase64", "eyB9"),
        ] {
            let mut changed = owner.clone();
            changed["params"][field] = json!(value);
            assert_eq!(
                svc.verify_desktop(child, &signed, "daemon.ipc", &changed, 6),
                Err(OperatorProofError::TargetDigestMismatch)
            );
        }
        assert_eq!(svc.verify_desktop(child, &signed, "daemon.ipc", &owner, 6), Ok(()));
        assert_eq!(
            svc.verify_desktop(child, &signed, "daemon.ipc", &owner, 6),
            Err(OperatorProofError::ProofReplayed)
        );
        svc.register_desktop(&root, (41, 999, None), 7).unwrap();
        assert_eq!(check(child), Err(OperatorProofError::UntrustedAttestation));
    }

    #[test]
    fn valid_proof_passes_once_and_refuses_replay_tamper_expiry_and_wrong_boot() {
        let svc = OperatorProofService::new("boot-1".into());
        let client_key = generate_signing_key();
        let pub_b64 = B64_STD.encode(client_key.verifying_key().to_bytes());
        let now = 1_798_200_000_000_i64;
        let att = svc.register_operator_pubkey(&pub_b64, 4242, now).unwrap();

        let cmd = json!({ "callId": "c1", "method": "chat.send", "params": { "text": "hello" } });
        let digest = canonical_target_digest(&cmd);
        let proof = sign_call(&client_key, &att, "live.command", "c1", &cmd, now);

        // First call succeeds.
        assert_eq!(svc.verify_proof(&proof, "live.command", &digest, now), Ok(()));

        // Same command twice -> explicit ProofReplayed.
        assert_eq!(
            svc.verify_proof(&proof, "live.command", &digest, now + 100),
            Err(OperatorProofError::ProofReplayed)
        );

        // Changed text in transit -> TargetDigestMismatch.
        let tampered = json!({ "callId": "c2", "method": "chat.send", "params": { "text": "rm -rf" } });
        let proof2 = sign_call(&client_key, &att, "live.command", "c2", &cmd, now);
        assert_eq!(
            svc.verify_proof(
                &proof2,
                "live.command",
                &canonical_target_digest(&tampered),
                now
            ),
            Err(OperatorProofError::TargetDigestMismatch)
        );

        // Stale proof (> 60s old) -> ProofExpired.
        let proof_old = sign_call(&client_key, &att, "live.command", "c3", &cmd, now - 65_000);
        assert_eq!(
            svc.verify_proof(&proof_old, "live.command", &digest, now),
            Err(OperatorProofError::ProofExpired)
        );

        // Proof from another boot -> WrongBoot.
        let svc2 = OperatorProofService::new("boot-2".into());
        assert_eq!(
            svc2.verify_proof(&proof, "live.command", &digest, now),
            Err(OperatorProofError::WrongBoot)
        );
    }
}
