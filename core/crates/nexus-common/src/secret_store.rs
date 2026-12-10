//! Cross-platform OS secret store (T-1234).
//!
//! Secrets live in the OS store (Secret Service on Linux, Keychain on macOS, Credential Manager
//! on Windows) under service [`SERVICE`] and account `<short sha256 of nexus_home>/<purpose>`.
//! When no OS store is reachable (headless, no D-Bus) the secret is held in process memory only.
//! It is never written to disk.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use sha2::{Digest, Sha256};

/// Service name every Nexus secret is stored under.
pub const SERVICE: &str = "egregore-nexus";

/// Purpose label for the daemon's per-boot operator secret.
pub const PURPOSE_OPERATOR: &str = "operator";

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

/// A storage backend. The real one wraps the `keyring` crate; tests inject their own.
pub trait SecretBackend: Send + Sync {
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

impl SecretBackend for OsBackend {
    fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError> {
        let entry = keyring::Entry::new(service, account).map_err(map_keyring_error)?;
        match entry.get_password() {
            Ok(value) => Ok(Some(value)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(map_keyring_error(error)),
        }
    }

    fn set(&self, service: &str, account: &str, secret: &str) -> Result<(), SecretStoreError> {
        keyring::Entry::new(service, account)
            .and_then(|entry| entry.set_password(secret))
            .map_err(map_keyring_error)
    }

    fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError> {
        let entry = keyring::Entry::new(service, account).map_err(map_keyring_error)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(map_keyring_error(error)),
        }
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

/// Publish the per-boot operator secret to the secret store. Returns `true` when an OS store
/// holds it, `false` when it is memory-only (same-process readers only).
pub fn publish_operator_secret(nexus_home: &Path, secret: &str) -> Result<bool, SecretStoreError> {
    let store = SecretStore::os(nexus_home);
    store.set(PURPOSE_OPERATOR, secret)?;
    Ok(!store.is_memory_only(PURPOSE_OPERATOR))
}

/// Read the operator secret: the secret store first, then the legacy `@s` session keyring
/// (read-only, kept for one release so a running older daemon's secret is still found).
pub fn read_operator_secret(store: &SecretStore, nexus_home: &Path) -> Option<String> {
    if let Ok(Some(secret)) = store.get(PURPOSE_OPERATOR) {
        return Some(secret);
    }
    crate::keyring::read_session_operator_secret(nexus_home)
}

/// [`read_operator_secret`] against the real OS store.
pub fn read_operator_secret_os(nexus_home: &Path) -> Option<String> {
    read_operator_secret(&SecretStore::os(nexus_home), nexus_home)
}
