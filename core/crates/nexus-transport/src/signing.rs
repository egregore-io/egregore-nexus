//! Client signing helpers for local Nexus IPC proofs.
//!
//! Covers both existing wire formats verbatim without duplicating them across crates:
//! - Session-key proofs (`nexus-session-proof-v1\0...`, base64url-nopad Ed25519) for managed
//!   agent/program runtimes carrying `NEXUS_SESSION_KEY_FILE`.
//! - Operator proofs (`nexus-operator-proof-v1\n...`, standard base64 Ed25519) for local
//!   human UI processes registered via `local.operator.proof.register`.
//!
//! Raw seed and key-file buffers are bounded (`128 + 1` bytes) and wrapped in zeroizing `Drop`
//! guards so every early exit scrubs secret material.

use std::io::Read as _;
use std::path::Path;

use base64::engine::general_purpose::{STANDARD as B64_STD, URL_SAFE_NO_PAD as B64_URL};
use base64::Engine as _;
use ed25519_dalek::{Signer as _, SigningKey};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;
use zeroize::Zeroize as _;

use crate::TransportError;

/// Environment variable carrying the path to the session's ephemeral mode-0600 Ed25519 seed file.
pub const NEXUS_SESSION_KEY_FILE_ENV: &str = "NEXUS_SESSION_KEY_FILE";

/// Maximum accepted byte length of a session key file.
pub const MAX_KEY_FILE_BYTES: usize = 128;

const SESSION_PROOF_DOMAIN_PREFIX: &[u8] = b"nexus-session-proof-v1\0";

/// Zeroizing wrapper for a heap buffer holding secret bytes.
pub struct ZeroizeBytes(pub Vec<u8>);

impl Drop for ZeroizeBytes {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// Zeroizing wrapper for a 32-byte Ed25519 private seed.
pub struct ZeroizeSeed(pub [u8; 32]);

impl Drop for ZeroizeSeed {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// Fill `out` with cryptographically strong OS random bytes.
pub fn fill_csprng_bytes(out: &mut [u8]) {
    #[cfg(target_os = "linux")]
    {
        let mut filled = 0;
        while filled < out.len() {
            // SAFETY: `SYS_getrandom` writes into `out[filled..]` up to `out.len() - filled`.
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_getrandom,
                    out[filled..].as_mut_ptr(),
                    out.len() - filled,
                    0u32,
                )
            };
            if rc > 0 {
                filled += rc as usize;
                continue;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if filled == out.len() {
            return;
        }
    }
    #[cfg(unix)]
    {
        if let Ok(mut urandom) = std::fs::File::open("/dev/urandom") {
            if urandom.read_exact(out).is_ok() {
                return;
            }
        }
    }
    for chunk in out.chunks_mut(16) {
        let raw = Uuid::new_v4();
        let bytes = raw.as_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
}

/// Wire proof attached alongside `DaemonIpcRequest` on local socket/pipe frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionKeyProof {
    /// Base64url-unpadded 64-byte Ed25519 signature.
    pub signature: String,
    /// Epoch milliseconds when the proof was signed.
    pub ts_ms: i64,
}

/// Canonical JSON serialization matching the daemon's `operator_proof::canonical_json` and the
/// JavaScript SDK's `canonicalJson`.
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

/// Lowercase hex SHA-256 digest of `canonical_json(value)`.
pub fn canonical_target_digest(value: &Value) -> String {
    let digest = Sha256::digest(canonical_json(value).as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// Canonical digest signed for `live.command` requests (`{callId, method, params}` with trimmed
/// `callId` and `method` and omitted inner `params` serialized as `null`).
pub fn live_command_target_digest(call_id: &str, method: &str, params: Option<&Value>) -> String {
    let payload = json!({
        "callId": call_id.trim(),
        "method": method.trim(),
        "params": params.cloned().unwrap_or(Value::Null),
    });
    canonical_target_digest(&payload)
}

/// Canonical digest signed for `live.command.status` requests (`{callId}` trimmed).
pub fn live_command_status_target_digest(call_id: &str) -> String {
    canonical_target_digest(&json!({ "callId": call_id.trim() }))
}

/// Daemon-signed attestation binding an ephemeral operator public key to one daemon boot.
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
    pub fn signing_bytes(&self) -> Vec<u8> {
        format!(
            "nexus-operator-attestation-v1\n{}\n{}\n{}\n{}\n{}",
            self.daemon_boot_id, self.pubkey, self.pid, self.issued_at_ms, self.expires_at_ms
        )
        .into_bytes()
    }
}

/// Validate a daemon-returned attestation against the bound boot, ephemeral public key, actual
/// transport process PID, and remaining lifetime before caching or signing with it.
pub fn validate_attestation(
    att: &OperatorKeyAttestation,
    expected_boot_id: &str,
    expected_pubkey: &str,
    expected_pid: u32,
    now_ms: i64,
    min_remaining_ms: i64,
) -> Result<(), TransportError> {
    if att.daemon_boot_id != expected_boot_id {
        return Err(TransportError::not_reached(
            "operator attestation boot id mismatch",
        ));
    }
    if att.pubkey != expected_pubkey {
        return Err(TransportError::not_reached(
            "operator attestation public key mismatch",
        ));
    }
    if att.pid != expected_pid {
        return Err(TransportError::not_reached(
            "operator attestation process id mismatch",
        ));
    }
    if att.sig.trim().is_empty() {
        return Err(TransportError::not_reached(
            "operator attestation missing signature",
        ));
    }
    let min_expiry = now_ms.saturating_add(min_remaining_ms);
    if att.expires_at_ms <= min_expiry {
        return Err(TransportError::not_reached(
            "operator attestation expired or expiring",
        ));
    }
    Ok(())
}

/// Signed per-call (or per-connection) operator proof carried by `bridge.connect` and
/// `live.command` / `live.command.status`.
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
}

/// Ephemeral in-memory Ed25519 signer for local operator proofs.
///
/// Stores only a zeroizing 32-byte seed; constructs `SigningKey` transiently for each signature.
pub struct OperatorSigner {
    seed: ZeroizeSeed,
    pubkey_b64: String,
}

impl OperatorSigner {
    /// Generate a fresh random ephemeral Ed25519 operator identity in memory.
    pub fn generate() -> Self {
        let mut seed = ZeroizeSeed([0_u8; 32]);
        fill_csprng_bytes(&mut seed.0);
        Self::from_seed(seed)
    }

    /// Construct from an explicit zeroizing 32-byte seed (used by deterministic tests).
    pub fn from_seed(seed: ZeroizeSeed) -> Self {
        let key = SigningKey::from_bytes(&seed.0);
        let pubkey_b64 = B64_STD.encode(key.verifying_key().to_bytes());
        Self { seed, pubkey_b64 }
    }

    pub fn pubkey_b64(&self) -> &str {
        &self.pubkey_b64
    }

    /// Sign a fresh single-use operator proof bound to `daemon_boot_id`, `action`, and
    /// `target_digest` using the current wall clock, validating `attestation` against this
    /// signer's public key, `daemon_boot_id`, and `std::process::id()` before signing.
    pub fn sign_proof(
        &self,
        daemon_boot_id: &str,
        action: &str,
        target_digest: String,
        attestation: OperatorKeyAttestation,
    ) -> Result<SignedOperatorProof, TransportError> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .map_err(|_| TransportError::not_reached("system clock before unix epoch"))?;
        self.sign_proof_at(daemon_boot_id, action, target_digest, attestation, now_ms)
    }

    /// Deterministic clock variant used by tests; still validates `attestation` against
    /// `daemon_boot_id`, this signer's public key, `expected_pid`, and `issued_at_ms` before
    /// signing.
    pub fn sign_proof_with_pid_at(
        &self,
        daemon_boot_id: &str,
        action: &str,
        target_digest: String,
        attestation: OperatorKeyAttestation,
        expected_pid: u32,
        issued_at_ms: i64,
    ) -> Result<SignedOperatorProof, TransportError> {
        validate_attestation(
            &attestation,
            daemon_boot_id,
            &self.pubkey_b64,
            expected_pid,
            issued_at_ms,
            0,
        )?;
        let mut proof = SignedOperatorProof {
            daemon_boot_id: daemon_boot_id.to_string(),
            action: action.to_string(),
            target_digest,
            nonce: Uuid::new_v4().to_string(),
            issued_at_ms,
            attestation,
            sig: String::new(),
        };
        let key = SigningKey::from_bytes(&self.seed.0);
        let sig = key.sign(&proof.signing_bytes());
        proof.sig = B64_STD.encode(sig.to_bytes());
        Ok(proof)
    }

    fn sign_proof_at(
        &self,
        daemon_boot_id: &str,
        action: &str,
        target_digest: String,
        attestation: OperatorKeyAttestation,
        issued_at_ms: i64,
    ) -> Result<SignedOperatorProof, TransportError> {
        self.sign_proof_with_pid_at(
            daemon_boot_id,
            action,
            target_digest,
            attestation,
            std::process::id(),
            issued_at_ms,
        )
    }
}

/// Sign a session-key IPC proof using a raw 32-byte Ed25519 seed.
pub fn sign_session_proof_with_seed(
    seed: &[u8; 32],
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> SessionKeyProof {
    let signing_key = SigningKey::from_bytes(seed);
    let payload = build_session_signing_payload(request_id, daemon_boot_id, client_key, ts_ms);
    let sig = signing_key.sign(&payload);
    SessionKeyProof {
        signature: B64_URL.encode(sig.to_bytes()),
        ts_ms,
    }
}

/// Read an ephemeral session Ed25519 seed file with `O_NOFOLLOW` on Unix, bounding the actual read
/// to `MAX_KEY_FILE_BYTES + 1` bytes and zeroizing the raw buffer on every exit path.
pub fn read_private_key_seed(path: &Path) -> Option<ZeroizeSeed> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_KEY_FILE_BYTES as u64 {
        return None;
    }
    // Reserve the full bounded buffer upfront so `read_to_end` can never reallocate and leave an
    // unzeroized copy of secret bytes on the heap if the file grows after `metadata()`.
    let mut raw = ZeroizeBytes(Vec::with_capacity(MAX_KEY_FILE_BYTES + 1));
    let limit = (MAX_KEY_FILE_BYTES + 1) as u64;
    file.take(limit).read_to_end(&mut raw.0).ok()?;
    if raw.0.len() > MAX_KEY_FILE_BYTES {
        return None;
    }
    let trimmed = std::str::from_utf8(&raw.0).ok()?.trim();
    hex_decode_32(trimmed)
}

/// Read the session's ephemeral Ed25519 seed file and sign a proof for
/// `(request_id, daemon_boot_id, client_key, ts_ms)`.
pub fn sign_session_proof_from_key_file(
    key_file: &Path,
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Option<SessionKeyProof> {
    let seed = read_private_key_seed(key_file)?;
    Some(sign_session_proof_with_seed(
        &seed.0,
        request_id,
        daemon_boot_id,
        client_key,
        ts_ms,
    ))
}

/// Sign a session-key IPC proof from `NEXUS_SESSION_KEY_FILE` in the process environment if set.
pub fn sign_session_proof_from_env(
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Option<SessionKeyProof> {
    let path = std::env::var_os(NEXUS_SESSION_KEY_FILE_ENV)?;
    if path.is_empty() {
        return None;
    }
    sign_session_proof_from_key_file(Path::new(&path), request_id, daemon_boot_id, client_key, ts_ms)
}

fn build_session_signing_payload(
    request_id: &str,
    daemon_boot_id: &str,
    client_key: &str,
    ts_ms: i64,
) -> Vec<u8> {
    let ts_str = ts_ms.to_string();
    let mut out = Vec::with_capacity(
        SESSION_PROOF_DOMAIN_PREFIX.len()
            + request_id.len()
            + daemon_boot_id.len()
            + client_key.len()
            + ts_str.len()
            + 3,
    );
    out.extend_from_slice(SESSION_PROOF_DOMAIN_PREFIX);
    out.extend_from_slice(request_id.as_bytes());
    out.push(0);
    out.extend_from_slice(daemon_boot_id.as_bytes());
    out.push(0);
    out.extend_from_slice(client_key.as_bytes());
    out.push(0);
    out.extend_from_slice(ts_str.as_bytes());
    out
}

fn hex_decode_32(s: &str) -> Option<ZeroizeSeed> {
    if s.len() != 64 {
        return None;
    }
    let mut out = ZeroizeSeed([0_u8; 32]);
    let bytes = s.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out.0[i] = (hi << 4) | lo;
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

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signature, Verifier as _, VerifyingKey};

    #[test]
    fn live_command_digests_match_daemon_contract() {
        let with_params = live_command_target_digest(
            " call_1 ",
            " thread.rename ",
            Some(&json!({"z": 1, "a": 2})),
        );
        let expected_with_params =
            canonical_target_digest(&json!({"callId": "call_1", "method": "thread.rename", "params": {"a": 2, "z": 1}}));
        assert_eq!(with_params, expected_with_params);

        let without_params = live_command_target_digest("call_1", "thread.rename", None);
        let expected_without_params =
            canonical_target_digest(&json!({"callId": "call_1", "method": "thread.rename", "params": null}));
        assert_eq!(without_params, expected_without_params);

        assert_eq!(
            live_command_status_target_digest(" call_9 "),
            canonical_target_digest(&json!({"callId": "call_9"}))
        );
    }

    #[test]
    fn operator_signer_and_attestation_validation_enforce_bounds() {
        let signer = OperatorSigner::from_seed(ZeroizeSeed([7_u8; 32]));
        let att = OperatorKeyAttestation {
            daemon_boot_id: "boot_1".into(),
            pubkey: signer.pubkey_b64().into(),
            pid: 4242,
            issued_at_ms: 1000,
            expires_at_ms: 20_000,
            sig: "c2ln".into(),
        };
        assert!(validate_attestation(&att, "boot_1", signer.pubkey_b64(), 4242, 10_000, 5_000).is_ok());
        assert_eq!(
            validate_attestation(&att, "boot_other", signer.pubkey_b64(), 4242, 10_000, 5_000)
                .unwrap_err()
                .state,
            crate::TransportErrorState::NotReached
        );
        assert!(validate_attestation(&att, "boot_1", "other", 4242, 10_000, 5_000).is_err());
        assert!(validate_attestation(&att, "boot_1", signer.pubkey_b64(), 9999, 10_000, 5_000).is_err());
        assert!(validate_attestation(&att, "boot_1", signer.pubkey_b64(), 4242, 16_000, 5_000).is_err());

        let digest = live_command_target_digest("c1", "thread.rename", Some(&json!({"name": "new"})));
        // Reject mismatched boot, pubkey, PID, and expired attestation BEFORE signing.
        assert!(signer
            .sign_proof_with_pid_at("boot_other", "live.command", digest.clone(), att.clone(), 4242, 10_000)
            .is_err());
        assert!(signer
            .sign_proof_with_pid_at("boot_1", "live.command", digest.clone(), att.clone(), 9999, 10_000)
            .is_err());
        assert!(signer
            .sign_proof_with_pid_at("boot_1", "live.command", digest.clone(), att.clone(), 4242, 20_000)
            .is_err());
        let p1 = signer
            .sign_proof_with_pid_at("boot_1", "live.command", digest.clone(), att.clone(), 4242, 10_000)
            .unwrap();
        let p2 = signer
            .sign_proof_with_pid_at("boot_1", "live.command", digest.clone(), att.clone(), 4242, 10_001)
            .unwrap();
        assert_ne!(p1.nonce, p2.nonce);
        // `sign_proof` binds to `std::process::id()` and current wall clock, rejecting stale PID.
        assert!(signer
            .sign_proof("boot_1", "live.command", digest, att)
            .is_err());

        let vk_bytes: [u8; 32] = B64_STD.decode(signer.pubkey_b64()).unwrap().try_into().unwrap();
        let vk = VerifyingKey::from_bytes(&vk_bytes).unwrap();
        let sig_bytes: [u8; 64] = B64_STD.decode(&p1.sig).unwrap().try_into().unwrap();
        vk.verify(&p1.signing_bytes(), &Signature::from_bytes(&sig_bytes))
            .unwrap();
    }

    #[test]
    fn session_seed_reader_bounds_size_and_signs_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("sess.key");
        let hex_seed = "ab".repeat(32);
        std::fs::write(&key_path, format!("{hex_seed}\n")).unwrap();
        let proof = sign_session_proof_from_key_file(&key_path, "req_1", "boot_1", "ck_1", 12345).unwrap();
        assert_eq!(proof.ts_ms, 12345);
        assert!(!proof.signature.is_empty());

        let oversized = dir.path().join("big.key");
        std::fs::write(&oversized, "a".repeat(MAX_KEY_FILE_BYTES + 1)).unwrap();
        assert!(read_private_key_seed(&oversized).is_none());

        let bad_utf8 = dir.path().join("bad.key");
        std::fs::write(&bad_utf8, [0xff, 0xfe, 0xfd]).unwrap();
        assert!(read_private_key_seed(&bad_utf8).is_none());
    }
}
