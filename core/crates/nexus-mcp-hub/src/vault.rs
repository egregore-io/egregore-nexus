//! Central credential vault (`SecretVault` trait + `OsKeyringVault` + `Aes256GcmFileVault` +
//! `UnavailableVault` + `InMemoryVault`).
//!
//! Human sign-ins and upstream API keys live in the OS keyring (`secret-tool` / libsecret on
//! Linux when the Secret Service daemon is reachable and unlocked) as primary, with an audited
//! RustCrypto **AES-256-GCM** (`aes_gcm::Aes256Gcm`) encrypted-file fallback when no usable
//! read+write OS keyring is available (headless hosts, unreachable Secret Service, or platforms
//! without a native read+write keyring backend yet). Backend selection happens once at startup
//! and never silently switches backends mid-operation. Secrets are NEVER exposed to agents, tool
//! arguments, CLI argv, or logs.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use rand::RngCore;

use crate::tokens::write_private_atomic;
use crate::types::HubError;

/// Shared Nexus key-ring service (the Gateway stores its IM secrets under "im/" in the same
/// service); the hub's own entries are prefixed "hub/" so T-908 nexus-secrets can replace both.
const KEYRING_SERVICE: &str = "nexus";
const KEYRING_ACCOUNT_PREFIX: &str = "hub/";

fn keyring_account(key: &str) -> String {
    format!("{KEYRING_ACCOUNT_PREFIX}{key}")
}
const VAULT_AAD: &[u8] = b"nexus-mcp-hub:aes256gcm:v1";
const VAULT_MAGIC: &[u8; 8] = b"NXGCM001";
const NONCE_LEN: usize = 12;

/// Central secret store abstraction (OS keyring primary, RustCrypto AES-256-GCM fallback,
/// honest unavailable fallback, or in-memory test harness).
pub trait SecretVault: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn available(&self) -> bool {
        true
    }
    fn get_secret(&self, key: &str) -> Result<Option<String>, HubError>;
    fn set_secret(&self, key: &str, value: &str) -> Result<(), HubError>;
    fn delete_secret(&self, key: &str) -> Result<bool, HubError>;
    fn list_keys(&self) -> Result<Vec<String>, HubError>;
}

/// Ephemeral in-memory vault for unit/integration test harnesses.
pub struct InMemoryVault {
    entries: RwLock<BTreeMap<String, String>>,
}

impl Default for InMemoryVault {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryVault {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(BTreeMap::new()),
        }
    }
}

impl SecretVault for InMemoryVault {
    fn backend_name(&self) -> &'static str {
        "in-memory"
    }

    fn get_secret(&self, key: &str) -> Result<Option<String>, HubError> {
        Ok(self
            .entries
            .read()
            .expect("vault lock poisoned")
            .get(key)
            .cloned())
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<(), HubError> {
        self.entries
            .write()
            .expect("vault lock poisoned")
            .insert(key.to_string(), value.to_string());
        Ok(())
    }

    fn delete_secret(&self, key: &str) -> Result<bool, HubError> {
        Ok(self
            .entries
            .write()
            .expect("vault lock poisoned")
            .remove(key)
            .is_some())
    }

    fn list_keys(&self) -> Result<Vec<String>, HubError> {
        Ok(self
            .entries
            .read()
            .expect("vault lock poisoned")
            .keys()
            .cloned()
            .collect())
    }
}

/// Honest fail-closed vault used when neither OS keyring nor an encrypted fallback directory is
/// available.
pub struct UnavailableVault {
    reason: String,
}

impl UnavailableVault {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl SecretVault for UnavailableVault {
    fn backend_name(&self) -> &'static str {
        "unavailable"
    }

    fn available(&self) -> bool {
        false
    }

    fn get_secret(&self, _key: &str) -> Result<Option<String>, HubError> {
        Err(HubError::VaultUnavailable(self.reason.clone()))
    }

    fn set_secret(&self, _key: &str, _value: &str) -> Result<(), HubError> {
        Err(HubError::VaultUnavailable(self.reason.clone()))
    }

    fn delete_secret(&self, _key: &str) -> Result<bool, HubError> {
        Err(HubError::VaultUnavailable(self.reason.clone()))
    }

    fn list_keys(&self) -> Result<Vec<String>, HubError> {
        Err(HubError::VaultUnavailable(self.reason.clone()))
    }
}

/// Audited RustCrypto **AES-256-GCM** encrypted-file vault for headless hosts without an active
/// desktop OS keyring (`0600` master key file + `0600` authenticated ciphertext file, fresh
/// 96-bit OS-random nonce per write, AAD-bound, atomic unique-temp commits).
pub struct Aes256GcmFileVault {
    vault_path: PathBuf,
    cipher: Aes256Gcm,
    lock: RwLock<()>,
}

impl Aes256GcmFileVault {
    /// Open or initialize an AES-256-GCM vault in `dir` (`vault.key` + `vault.gcm`).
    pub fn open_in_dir(dir: &Path) -> Result<Self, HubError> {
        std::fs::create_dir_all(dir)
            .map_err(|err| HubError::Vault(format!("create vault dir: {err}")))?;
        let key_path = dir.join("vault.key");
        let vault_path = dir.join("vault.gcm");
        let master = load_or_create_master_key(&key_path)?;
        let cipher = Aes256Gcm::new_from_slice(&master)
            .map_err(|_| HubError::Vault("invalid AES-256-GCM key length".into()))?;
        Ok(Self {
            vault_path,
            cipher,
            lock: RwLock::new(()),
        })
    }

    fn read_map(&self) -> Result<BTreeMap<String, String>, HubError> {
        if !self.vault_path.exists() {
            return Ok(BTreeMap::new());
        }
        verify_private_regular_file(&self.vault_path)?;
        let encoded = std::fs::read_to_string(&self.vault_path)
            .map_err(|err| HubError::Vault(format!("read vault: {err}")))?;
        let blob = hex::decode(encoded.trim())
            .map_err(|_| HubError::Vault("corrupt vault hex encoding".into()))?;
        let min_len = VAULT_MAGIC.len() + NONCE_LEN + 16;
        if blob.len() < min_len || &blob[..VAULT_MAGIC.len()] != VAULT_MAGIC {
            return Err(HubError::Vault("invalid AES-256-GCM vault header".into()));
        }
        let nonce_start = VAULT_MAGIC.len();
        let ct_start = nonce_start + NONCE_LEN;
        let nonce = Nonce::from_slice(&blob[nonce_start..ct_start]);
        let plaintext = self
            .cipher
            .decrypt(
                nonce,
                Payload {
                    msg: &blob[ct_start..],
                    aad: VAULT_AAD,
                },
            )
            .map_err(|_| {
                HubError::Vault("AES-256-GCM authentication failed (tampered or wrong key)".into())
            })?;
        serde_json::from_slice(&plaintext)
            .map_err(|_| HubError::Vault("corrupt vault JSON payload".into()))
    }

    fn write_map(&self, map: &BTreeMap<String, String>) -> Result<(), HubError> {
        let plaintext = serde_json::to_vec(map)
            .map_err(|err| HubError::Vault(format!("serialize vault: {err}")))?;
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::rngs::OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = self
            .cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext.as_slice(),
                    aad: VAULT_AAD,
                },
            )
            .map_err(|_| HubError::Vault("AES-256-GCM encryption failed".into()))?;
        let mut blob = Vec::with_capacity(VAULT_MAGIC.len() + NONCE_LEN + ciphertext.len());
        blob.extend_from_slice(VAULT_MAGIC);
        blob.extend_from_slice(&nonce_bytes);
        blob.extend_from_slice(&ciphertext);
        let encoded = hex::encode(blob);
        write_private_atomic(&self.vault_path, encoded.as_bytes())
            .map_err(|err| HubError::Vault(format!("commit vault: {err}")))
    }
}

impl SecretVault for Aes256GcmFileVault {
    fn backend_name(&self) -> &'static str {
        "aes-256-gcm-file"
    }

    fn get_secret(&self, key: &str) -> Result<Option<String>, HubError> {
        validate_secret_key(key)?;
        let _guard = self.lock.read().expect("vault lock poisoned");
        Ok(self.read_map()?.get(key).cloned())
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<(), HubError> {
        validate_secret_key(key)?;
        let _guard = self.lock.write().expect("vault lock poisoned");
        let mut map = self.read_map()?;
        map.insert(key.to_string(), value.to_string());
        self.write_map(&map)
    }

    fn delete_secret(&self, key: &str) -> Result<bool, HubError> {
        validate_secret_key(key)?;
        let _guard = self.lock.write().expect("vault lock poisoned");
        let mut map = self.read_map()?;
        let removed = map.remove(key).is_some();
        if removed {
            self.write_map(&map)?;
        }
        Ok(removed)
    }

    fn list_keys(&self) -> Result<Vec<String>, HubError> {
        let _guard = self.lock.read().expect("vault lock poisoned");
        Ok(self.read_map()?.keys().cloned().collect())
    }
}

fn verify_private_regular_file(path: &Path) -> Result<(), HubError> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|err| HubError::Vault(format!("stat private vault file: {err}")))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(HubError::Vault(format!(
            "refusing non-regular/symlink vault file '{}'",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(HubError::Vault(format!(
                "refusing overly permissive vault file '{}' (mode {:04o}; expected 0600)",
                path.display(),
                mode
            )));
        }
    }
    Ok(())
}

fn load_or_create_master_key(path: &Path) -> Result<[u8; 32], HubError> {
    if path.exists() {
        verify_private_regular_file(path)?;
        let raw = std::fs::read_to_string(path)
            .map_err(|err| HubError::Vault(format!("read vault key: {err}")))?;
        let bytes = hex::decode(raw.trim())
            .map_err(|_| HubError::Vault("invalid vault key hex".into()))?;
        if bytes.len() != 32 {
            return Err(HubError::Vault("invalid vault key length".into()));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        return Ok(key);
    }
    let mut key = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut key);
    write_private_atomic(path, hex::encode(key).as_bytes())
        .map_err(|err| HubError::Vault(format!("write vault key: {err}")))?;
    Ok(key)
}

/// OS-native keyring backend (`secret-tool` on Linux libsecret).
///
/// Passes secret values via stdin (never on `argv`) so secrets are never exposed in process
/// listings. Only selected after a bounded readiness probe confirms the Secret Service daemon
/// actually responds cleanly.
pub struct OsKeyringVault {
    program: PathBuf,
    kind: OsKeyringKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsKeyringKind {
    LinuxSecretTool,
}

const KEYRING_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

impl OsKeyringVault {
    /// Construct an OS-keyring vault backed by an explicit tool binary (useful for hermetic tests).
    pub fn with_program(program: PathBuf, kind: OsKeyringKind) -> Self {
        Self { program, kind }
    }

    /// Run a bounded readiness probe against a `secret-tool`-compatible executable to confirm the
    /// underlying Secret Service daemon is reachable and responsive (not merely that the binary
    /// exists on disk or `DBUS_SESSION_BUS_ADDRESS` is set).
    pub fn probe_program(program: PathBuf) -> Result<Self, String> {
        Self::probe_program_with_timeout(program, KEYRING_PROBE_TIMEOUT)
    }

    /// Bounded readiness probe with an explicit timeout (used by [`Self::probe_program`] and
    /// hermetic timeout tests).
    pub fn probe_program_with_timeout(
        program: PathBuf,
        timeout: Duration,
    ) -> Result<Self, String> {
        let mut child = Command::new(&program)
            .args(["search", "--all", "service", KEYRING_SERVICE])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|err| format!("OS keyring unavailable: spawn secret-tool probe: {err}"))?;

        let deadline = Instant::now() + timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    if status.success() {
                        return Ok(Self::with_program(program, OsKeyringKind::LinuxSecretTool));
                    }
                    return Err(format!(
                        "OS keyring unavailable: Secret Service readiness probe failed (exit {:?})",
                        status.code()
                    ));
                }
                Ok(None) => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(
                            "OS keyring unavailable: Secret Service readiness probe timed out"
                                .to_string(),
                        );
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(err) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "OS keyring unavailable: secret-tool probe wait failed: {err}"
                    ));
                }
            }
        }
    }

    /// Probe whether a usable read+write platform OS keyring backend is present and ready.
    pub fn probe_default() -> Result<Self, String> {
        #[cfg(target_os = "linux")]
        {
            if std::env::var_os("DBUS_SESSION_BUS_ADDRESS")
                .filter(|v| !v.is_empty())
                .is_none()
            {
                return Err(
                    "OS keyring unavailable: DBUS_SESSION_BUS_ADDRESS not set (headless session)"
                        .to_string(),
                );
            }
            for candidate in ["/usr/bin/secret-tool", "/bin/secret-tool"] {
                let path = PathBuf::from(candidate);
                if path.is_file() {
                    return Self::probe_program(path);
                }
            }
            Err("OS keyring unavailable: secret-tool not installed".to_string())
        }
        #[cfg(target_os = "macos")]
        {
            // Do not select `/usr/bin/security` until a native Keychain write API (without argv
            // secret exposure) is wired; honestly fall back to AES-256-GCM or UnavailableVault.
            Err(
                "OS keyring unavailable: macOS native Keychain write backend not yet implemented"
                    .to_string(),
            )
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            Err("OS keyring backend not implemented on this platform".to_string())
        }
    }
}

fn validate_secret_key(key: &str) -> Result<(), HubError> {
    if key.is_empty() || key.len() > 256 || key.chars().any(|c| c.is_control()) {
        return Err(HubError::InvalidArguments("invalid vault secret key".into()));
    }
    Ok(())
}

impl SecretVault for OsKeyringVault {
    fn backend_name(&self) -> &'static str {
        "os-keyring"
    }

    fn get_secret(&self, key: &str) -> Result<Option<String>, HubError> {
        validate_secret_key(key)?;
        match self.kind {
            OsKeyringKind::LinuxSecretTool => {
                let account = keyring_account(key);
                let output = Command::new(&self.program)
                    .args(["lookup", "service", KEYRING_SERVICE, "account", &account])
                    .stdin(Stdio::null())
                    .output()
                    .map_err(|err| HubError::Vault(format!("secret-tool lookup failed: {err}")))?;
                if output.status.success() {
                    let value = String::from_utf8(output.stdout)
                        .map_err(|_| HubError::Vault("non-UTF8 secret in keyring".into()))?;
                    Ok(Some(value.trim_end_matches(['\r', '\n']).to_string()))
                } else if output.status.code() == Some(1) && output.stderr.is_empty() {
                    Ok(None)
                } else {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    if stderr.trim().is_empty() {
                        Ok(None)
                    } else {
                        Err(HubError::VaultUnavailable(format!(
                            "os-keyring lookup failed: {}",
                            stderr.trim()
                        )))
                    }
                }
            }
        }
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<(), HubError> {
        validate_secret_key(key)?;
        match self.kind {
            OsKeyringKind::LinuxSecretTool => {
                let account = keyring_account(key);
                let mut child = Command::new(&self.program)
                    .args([
                        "store",
                        "--label",
                        &format!("nexus-mcp-hub:{key}"),
                        "service",
                        KEYRING_SERVICE,
                        "account",
                        &account,
                    ])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .spawn()
                    .map_err(|err| HubError::Vault(format!("secret-tool store failed: {err}")))?;
                if let Some(mut stdin) = child.stdin.take() {
                    stdin
                        .write_all(value.as_bytes())
                        .map_err(|err| HubError::Vault(format!("write secret stdin: {err}")))?;
                }
                let output = child
                    .wait_with_output()
                    .map_err(|err| HubError::Vault(format!("wait secret-tool: {err}")))?;
                if output.status.success() {
                    Ok(())
                } else {
                    Err(HubError::VaultUnavailable(format!(
                        "os-keyring store failed: {}",
                        String::from_utf8_lossy(&output.stderr).trim()
                    )))
                }
            }
        }
    }

    fn delete_secret(&self, key: &str) -> Result<bool, HubError> {
        validate_secret_key(key)?;
        match self.kind {
            OsKeyringKind::LinuxSecretTool => {
                let account = keyring_account(key);
                let output = Command::new(&self.program)
                    .args(["clear", "service", KEYRING_SERVICE, "account", &account])
                    .stdin(Stdio::null())
                    .output()
                    .map_err(|err| HubError::Vault(format!("secret-tool clear failed: {err}")))?;
                if output.status.success() {
                    Ok(true)
                } else {
                    Err(HubError::VaultUnavailable(format!(
                        "os-keyring clear failed: {}",
                        String::from_utf8_lossy(&output.stderr).trim()
                    )))
                }
            }
        }
    }

    fn list_keys(&self) -> Result<Vec<String>, HubError> {
        match self.kind {
            OsKeyringKind::LinuxSecretTool => {
                let output = Command::new(&self.program)
                    .args(["search", "--all", "service", KEYRING_SERVICE])
                    .stdin(Stdio::null())
                    .output()
                    .map_err(|err| HubError::Vault(format!("secret-tool search failed: {err}")))?;
                if !output.status.success() {
                    return Ok(Vec::new());
                }
                let text = String::from_utf8_lossy(&output.stdout);
                let mut keys = Vec::new();
                for line in text.lines() {
                    // Only the hub's own "hub/" accounts; other Nexus entries in the shared
                    // service (e.g. the Gateway's "im/") are not the hub's.
                    if let Some(rest) = line.trim().strip_prefix("attribute.account = ") {
                        if let Some(key) = rest.trim().strip_prefix(KEYRING_ACCOUNT_PREFIX) {
                            keys.push(key.to_string());
                        }
                    }
                }
                Ok(keys)
            }
        }
    }
}

/// Deterministic vault backend selector given an OS keyring probe outcome:
/// 1. Usable read+write OS keyring (`OsKeyringVault`) when probe succeeds.
/// 2. Audited RustCrypto AES-256-GCM encrypted-file fallback (`Aes256GcmFileVault`) when
///    `state_dir` is provided and no usable OS keyring is available.
/// 3. Honest [`UnavailableVault`] otherwise.
///
/// Selection happens once at startup and never silently migrates or switches backends on
/// mid-operation errors.
pub fn open_vault_with_probe(
    probe: Result<OsKeyringVault, String>,
    state_dir: Option<&Path>,
) -> Result<Arc<dyn SecretVault>, HubError> {
    match probe {
        Ok(v) => Ok(Arc::new(v)),
        Err(reason) => match state_dir {
            Some(dir) => Ok(Arc::new(Aes256GcmFileVault::open_in_dir(dir)?)),
            None => Ok(Arc::new(UnavailableVault::new(reason))),
        },
    }
}

/// Select the default runtime vault using [`OsKeyringVault::probe_default`].
pub fn open_default_vault(state_dir: Option<&Path>) -> Result<Arc<dyn SecretVault>, HubError> {
    open_vault_with_probe(OsKeyringVault::probe_default(), state_dir)
}
