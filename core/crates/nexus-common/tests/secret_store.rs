//! T-1234 secret store: OS-store backed secrets with an in-memory-only fallback.
//! Tests inject a backend; none touch the real OS keyring.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use nexus_common::secret_store::{
    read_operator_secret, SecretBackend, SecretStore, SecretStoreError, SERVICE,
};

#[derive(Default, Clone)]
struct FakeBackend {
    map: Arc<Mutex<HashMap<(String, String), String>>>,
}

impl SecretBackend for FakeBackend {
    fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError> {
        Ok(self.map.lock().unwrap().get(&(service.into(), account.into())).cloned())
    }
    fn set(&self, service: &str, account: &str, secret: &str) -> Result<(), SecretStoreError> {
        self.map.lock().unwrap().insert((service.into(), account.into()), secret.into());
        Ok(())
    }
    fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError> {
        self.map.lock().unwrap().remove(&(service.into(), account.into()));
        Ok(())
    }
}

struct UnavailableBackend;

impl SecretBackend for UnavailableBackend {
    fn get(&self, _: &str, _: &str) -> Result<Option<String>, SecretStoreError> {
        Err(SecretStoreError::Unavailable("no D-Bus".into()))
    }
    fn set(&self, _: &str, _: &str, _: &str) -> Result<(), SecretStoreError> {
        Err(SecretStoreError::Unavailable("no D-Bus".into()))
    }
    fn delete(&self, _: &str, _: &str) -> Result<(), SecretStoreError> {
        Err(SecretStoreError::Unavailable("no D-Bus".into()))
    }
}

#[test]
fn set_get_delete_round_trip_under_service_and_scoped_account() {
    let backend = FakeBackend::default();
    let store = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(backend.clone()));
    assert_eq!(SERVICE, "egregore-nexus");
    assert_eq!(store.get("operator").unwrap(), None);
    store.set("operator", "nx_op_one").unwrap();
    assert_eq!(store.get("operator").unwrap().as_deref(), Some("nx_op_one"));
    let account = store.account("operator");
    let (hash, purpose) = account.split_once('/').expect("<hash>/<purpose>");
    assert_eq!(purpose, "operator");
    assert_eq!(hash.len(), 16);
    assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(
        backend.map.lock().unwrap().get(&(SERVICE.into(), account)).map(String::as_str),
        Some("nx_op_one")
    );
    store.delete("operator").unwrap();
    assert_eq!(store.get("operator").unwrap(), None);
}

#[test]
fn accounts_differ_per_nexus_home_and_purpose() {
    let a = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(FakeBackend::default()));
    let b = SecretStore::with_backend(Path::new("/tmp/nexus-home-b"), Box::new(FakeBackend::default()));
    assert_ne!(a.account("operator"), b.account("operator"));
    assert_ne!(a.account("operator"), a.account("script"));
    assert_eq!(a.account("operator"), a.account("operator"));
}

#[test]
fn two_homes_sharing_one_backend_do_not_see_each_other() {
    let backend = FakeBackend::default();
    let a = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(backend.clone()));
    let b = SecretStore::with_backend(Path::new("/tmp/nexus-home-b"), Box::new(backend));
    a.set("operator", "secret-a").unwrap();
    assert_eq!(b.get("operator").unwrap(), None);
}

#[test]
fn unavailable_backend_falls_back_to_memory_only() {
    let store = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(UnavailableBackend));
    store.set("operator", "nx_op_mem").unwrap();
    assert_eq!(store.get("operator").unwrap().as_deref(), Some("nx_op_mem"));
    assert!(store.is_memory_only("operator"));
    store.delete("operator").unwrap();
    assert_eq!(store.get("operator").unwrap(), None);
}

#[test]
fn memory_fallback_never_writes_to_disk() {
    let dir = std::env::temp_dir().join(format!("nexus-secret-nodisk-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let store = SecretStore::with_backend(&dir, Box::new(UnavailableBackend));
    store.set("operator", "nx_op_should_not_hit_disk").unwrap();
    let entries: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
    assert!(entries.is_empty(), "secret store must not create files in nexus_home");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn memory_fallback_does_not_leak_between_stores() {
    let one = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(UnavailableBackend));
    let two = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(UnavailableBackend));
    one.set("operator", "x").unwrap();
    assert_eq!(two.get("operator").unwrap(), None);
}

#[test]
fn set_rejects_empty_and_nul_secrets() {
    let store = SecretStore::with_backend(Path::new("/tmp/nexus-home-a"), Box::new(FakeBackend::default()));
    assert!(store.set("operator", "").is_err());
    assert!(store.set("operator", "a\0b").is_err());
}

#[test]
fn operator_secret_reader_prefers_store_value_over_legacy_session_keyring() {
    let backend = FakeBackend::default();
    let home = Path::new("/tmp/nexus-home-op");
    let store = SecretStore::with_backend(home, Box::new(backend));
    assert_eq!(read_operator_secret(&store, home), None);
    store.set("operator", "nx_op_new").unwrap();
    assert_eq!(read_operator_secret(&store, home).as_deref(), Some("nx_op_new"));
}
