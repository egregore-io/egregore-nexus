//! Cross-platform OS secret store (T-1234).
//!
//! Secrets live in the OS store (Secret Service on Linux, Keychain on macOS, Credential Manager
//! on Windows) under service [`SERVICE`] and account `<short sha256 of nexus_home>/<purpose>`.
//! When no OS store is reachable (headless, no D-Bus) the secret is held in process memory only.
//! It is never written to disk.
//!
//! For long-lived credentials (SDK script credentials, CLI tokens). Never the daemon's per-boot
//! operator secret: a Secret Service entry is readable by every process in the user's session,
//! agents included, so that secret stays in the isolated `@s` session keyring (T-1108).

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use sha2::{Digest, Sha256};

/// Service name every Nexus secret is stored under.
pub const SERVICE: &str = "egregore-nexus";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretStoreError {
    /// No OS store is reachable; callers fall back to process memory.
    #[error("secret store unavailable: {0}")]
    Unavailable(String),
    #[error("invalid secret: {0}")]
    Invalid(String),
    #[error("secret store error: {0}")]
    Other(String),
}

/// Non-prompting state check for the OS login keyring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyringLockState {
    Unlocked,
    Locked { reason: String },
    Unavailable { reason: String },
}

/// A storage backend. The real one wraps the `keyring` crate; tests inject their own.
pub trait SecretBackend: Send + Sync {
    /// Non-prompting locked-state probe so background daemons never open a password prompt.
    fn probe_lock_state(&self) -> KeyringLockState {
        KeyringLockState::Unlocked
    }
    fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError>;
    fn set(&self, service: &str, account: &str, secret: &str) -> Result<(), SecretStoreError>;
    fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError>;
}

/// The real OS backend (`keyring` crate).
pub struct OsBackend;

fn map_keyring_error(error: keyring::Error) -> SecretStoreError {
    match error {
        keyring::Error::NoStorageAccess(e) => SecretStoreError::Unavailable(e.to_string()),
        keyring::Error::PlatformFailure(e) => SecretStoreError::Unavailable(e.to_string()),
        other => SecretStoreError::Other(other.to_string()),
    }
}

/// Execute a blocking OS secret-store operation on a dedicated OS thread with no active Tokio
/// runtime so `keyring`'s `async-secret-service` backend (`zbus::block_on`) can never panic with
/// "Cannot start a runtime from within a runtime" regardless of the caller's executor.
fn run_off_runtime<T: Send + 'static>(
    op: &'static str,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, SecretStoreError> {
    let handle = std::thread::Builder::new()
        .name("nexus-keyring".into())
        .spawn(f)
        .map_err(|err| {
            SecretStoreError::Unavailable(format!("spawn keyring thread for {op}: {err}"))
        })?;
    handle
        .join()
        .map_err(|_| SecretStoreError::Unavailable(format!("keyring thread panicked during {op}")))
}

impl SecretBackend for OsBackend {
    fn probe_lock_state(&self) -> KeyringLockState {
        #[cfg(target_os = "linux")]
        {
            if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_none() {
                return KeyringLockState::Unavailable {
                    reason: "no D-Bus session bus".into(),
                };
            }
            match run_off_runtime("probe_lock_state", || {
                match std::process::Command::new("busctl")
                    .args([
                        "--user",
                        "get-property",
                        "org.freedesktop.secrets",
                        "/org/freedesktop/secrets/aliases/default",
                        "org.freedesktop.Secret.Collection",
                        "Locked",
                    ])
                    .output()
                {
                    Ok(out) if out.status.success() => {
                        let text = String::from_utf8_lossy(&out.stdout);
                        if text.trim() == "b true" {
                            KeyringLockState::Locked {
                                reason: "login keyring is locked".into(),
                            }
                        } else if text.trim() == "b false" {
                            KeyringLockState::Unlocked
                        } else {
                            KeyringLockState::Locked {
                                reason: format!("unexpected keyring state: {}", text.trim()),
                            }
                        }
                    }
                    Ok(out) => {
                        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
                        KeyringLockState::Unavailable {
                            reason: if err.is_empty() {
                                "secret service unavailable".into()
                            } else {
                                err
                            },
                        }
                    }
                    Err(err) => KeyringLockState::Unavailable {
                        reason: err.to_string(),
                    },
                }
            }) {
                Ok(state) => state,
                Err(err) => KeyringLockState::Unavailable {
                    reason: err.to_string(),
                },
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            KeyringLockState::Unlocked
        }
    }

    fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError> {
        let service = service.to_string();
        let account = account.to_string();
        run_off_runtime("get", move || {
            let entry = keyring::Entry::new(&service, &account).map_err(map_keyring_error)?;
            match entry.get_password() {
                Ok(value) => Ok(Some(value)),
                Err(keyring::Error::NoEntry) => Ok(None),
                Err(error) => Err(map_keyring_error(error)),
            }
        })?
    }

    fn set(&self, service: &str, account: &str, secret: &str) -> Result<(), SecretStoreError> {
        let service = service.to_string();
        let account = account.to_string();
        let secret = secret.to_string();
        run_off_runtime("set", move || {
            keyring::Entry::new(&service, &account)
                .and_then(|entry| entry.set_password(&secret))
                .map_err(map_keyring_error)
        })?
    }

    fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError> {
        let service = service.to_string();
        let account = account.to_string();
        run_off_runtime("delete", move || {
            let entry = keyring::Entry::new(&service, &account).map_err(map_keyring_error)?;
            match entry.delete_credential() {
                Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
                Err(error) => Err(map_keyring_error(error)),
            }
        })?
    }
}

type MemoryMap = Arc<Mutex<HashMap<String, String>>>;

fn process_memory() -> MemoryMap {
    static MEMORY: OnceLock<MemoryMap> = OnceLock::new();
    MEMORY.get_or_init(MemoryMap::default).clone()
}

pub struct SecretStore {
    home_hash: String,
    backend: Box<dyn SecretBackend>,
    memory: MemoryMap,
}

impl SecretStore {
    /// The OS store for `nexus_home`, falling back to process-wide memory when unreachable.
    pub fn os(nexus_home: &Path) -> Self {
        let mut store = Self::with_backend(nexus_home, Box::new(OsBackend));
        store.memory = process_memory();
        store
    }

    /// A store over an injected backend, with its own private memory fallback.
    pub fn with_backend(nexus_home: &Path, backend: Box<dyn SecretBackend>) -> Self {
        let canonical = std::fs::canonicalize(nexus_home).unwrap_or_else(|_| nexus_home.to_path_buf());
        let digest = Sha256::digest(canonical.to_string_lossy().as_bytes());
        let mut home_hash = String::with_capacity(16);
        for byte in &digest[..8] {
            use std::fmt::Write as _;
            let _ = write!(home_hash, "{byte:02x}");
        }
        Self { home_hash, backend, memory: MemoryMap::default() }
    }

    /// The backend account name for `purpose`: `<short hash of nexus_home>/<purpose>`.
    pub fn account(&self, purpose: &str) -> String {
        format!("{}/{purpose}", self.home_hash)
    }

    fn memory_key(&self, purpose: &str) -> String {
        format!("{SERVICE}:{}", self.account(purpose))
    }

    pub fn get(&self, purpose: &str) -> Result<Option<String>, SecretStoreError> {
        match self.backend.get(SERVICE, &self.account(purpose)) {
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) | Err(SecretStoreError::Unavailable(_)) => {}
            Err(error) => return Err(error),
        }
        Ok(self.memory.lock().unwrap().get(&self.memory_key(purpose)).cloned())
    }

    pub fn set(&self, purpose: &str, secret: &str) -> Result<(), SecretStoreError> {
        if secret.is_empty() || secret.contains('\0') {
            return Err(SecretStoreError::Invalid(
                "secret must be non-empty and free of NUL bytes".into(),
            ));
        }
        match self.backend.set(SERVICE, &self.account(purpose), secret) {
            Ok(()) => {
                self.memory.lock().unwrap().remove(&self.memory_key(purpose));
                Ok(())
            }
            Err(SecretStoreError::Unavailable(_)) => {
                self.memory.lock().unwrap().insert(self.memory_key(purpose), secret.to_string());
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub fn delete(&self, purpose: &str) -> Result<(), SecretStoreError> {
        self.memory.lock().unwrap().remove(&self.memory_key(purpose));
        match self.backend.delete(SERVICE, &self.account(purpose)) {
            Ok(()) | Err(SecretStoreError::Unavailable(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// True when the secret exists only in this process's memory (no OS store holds it).
    pub fn is_memory_only(&self, purpose: &str) -> bool {
        self.memory.lock().unwrap().contains_key(&self.memory_key(purpose))
    }
}
