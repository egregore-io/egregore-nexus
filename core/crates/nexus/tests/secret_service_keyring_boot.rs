//! Regression tests verifying OS login-keyring operations never panic inside a Tokio runtime
//! (`zbus::block_on` "Cannot start a runtime from within a runtime") across unavailable, locked,
//! and real unlocked Secret Service sessions.

#![cfg(target_os = "linux")]

use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::session_mint::{OwnerKeyState, SessionMintService};
use nexus_common::config::Config;
use nexus_common::secret_store::{KeyringLockState, OsBackend, SecretBackend, SERVICE};
use nexus_store::Store;

fn require_real_keyring() -> bool {
    std::env::var("NEXUS_REQUIRE_REAL_KEYRING").ok().as_deref() == Some("1")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyring_probe_and_boot_work_with_no_keyring_locked_or_unlocked_secret_service() {
    let mode = std::env::var("NEXUS_KEYRING_TEST_MODE").unwrap_or_else(|_| "auto".to_string());
    let backend = OsBackend;
    let lock_state = backend.probe_lock_state();

    match mode.as_str() {
        "none" => {
            assert!(
                matches!(lock_state, KeyringLockState::Unavailable { .. }),
                "expected Unavailable without D-Bus/Secret Service, got {lock_state:?}"
            );
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(":memory:").await.unwrap();
            store.migrate().await.unwrap();
            let svc = SessionMintService::with_key_dir(dir.path().join("keys"));
            let owner_state = svc
                .refresh_owner_key_state(&store, false)
                .await
                .expect("refresh_owner_key_state must succeed without keyring");
            assert!(
                matches!(owner_state, OwnerKeyState::Unlocked { .. } | OwnerKeyState::Locked { .. }),
                "unexpected owner state without keyring: {owner_state:?}"
            );
            return;
        }
        "locked" => {
            assert!(
                matches!(lock_state, KeyringLockState::Locked { .. }),
                "expected Locked Secret Service, got {lock_state:?}"
            );
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(":memory:").await.unwrap();
            store.migrate().await.unwrap();
            let svc = SessionMintService::with_key_dir(dir.path().join("keys"));
            let owner_state = svc
                .refresh_owner_key_state(&store, true)
                .await
                .expect("refresh_owner_key_state must not fail or panic on locked keyring");
            assert!(
                matches!(owner_state, OwnerKeyState::Locked { .. }),
                "locked keyring must remain Locked without prompting, got {owner_state:?}"
            );
            return;
        }
        "unlocked" => {
            assert_eq!(
                lock_state,
                KeyringLockState::Unlocked,
                "expected unlocked Secret Service in NEXUS_KEYRING_TEST_MODE=unlocked"
            );
        }
        _ => {
            if lock_state != KeyringLockState::Unlocked {
                if require_real_keyring() {
                    panic!("NEXUS_REQUIRE_REAL_KEYRING=1 but Secret Service is {lock_state:?}");
                }
                eprintln!(
                    "SKIPPED real unlocked Secret Service check (lock_state={lock_state:?}); \
                     run under dbus-run-session with unlocked gnome-keyring-daemon"
                );
                return;
            }
        }
    }

    // 1. Direct synchronous OsBackend calls straight from a Tokio worker thread MUST NOT panic
    //    with `zbus::block_on` ("Cannot start a runtime from within a runtime").
    let account = format!("ci-keyring-check-{}", uuid::Uuid::new_v4().simple());
    let secret = "nexus-keyring-roundtrip-secret";
    backend
        .set(SERVICE, &account, secret)
        .expect("OsBackend::set on tokio-rt-worker must succeed without panic");
    let got = backend
        .get(SERVICE, &account)
        .expect("OsBackend::get on tokio-rt-worker must succeed without panic");
    assert_eq!(got.as_deref(), Some(secret));
    backend
        .delete(SERVICE, &account)
        .expect("OsBackend::delete on tokio-rt-worker must succeed without panic");
    let after_delete = backend
        .get(SERVICE, &account)
        .expect("OsBackend::get after delete must succeed");
    assert_eq!(after_delete, None);

    // 2. SessionMintService::refresh_owner_key_state against the real unlocked login keyring.
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let svc = SessionMintService::with_key_dir(dir.path().join("keys"));
    let owner_state = svc
        .refresh_owner_key_state(&store, true)
        .await
        .expect("refresh_owner_key_state against unlocked keyring must succeed");
    assert!(
        matches!(owner_state, OwnerKeyState::Unlocked { ref storage } if storage == "login_keyring"),
        "expected login_keyring unlocked state, got {owner_state:?}"
    );
    // Clean up owner-mint-key created in the temporary test keyring.
    let canonical = std::fs::canonicalize(dir.path()).unwrap_or_else(|_| dir.path().to_path_buf());
    let digest = <sha2::Sha256 as sha2::Digest>::digest(canonical.to_string_lossy().as_bytes());
    let owner_account = format!("{}/owner-mint-key", hex::encode(&digest[..8]));
    let _ = backend.delete(SERVICE, &owner_account);

    // 3. Full daemon boot with a file-backed DB (so `AppState::wire` mounts the real `OsBackend`
    //    `SessionMintService` instead of `in_memory()`) MUST finish `initial_presence`, unlock
    //    `owner_key_state` via `login_keyring`, and leave `model_reporting` admitting observers.
    let boot_dir = tempfile::tempdir().unwrap();
    let boot_db_path = boot_dir.path().join("nexus.db");
    let boot_store = Arc::new(Store::open(&boot_db_path.to_string_lossy()).await.unwrap());
    boot_store.migrate().await.unwrap();
    let state = AppState::wire(boot_store, &Config::default());
    tokio::time::timeout(Duration::from_secs(15), state.wait_initial_presence_ready())
        .await
        .expect("daemon boot initial_presence timed out")
        .expect("daemon boot must stay healthy with unlocked Secret Service");
    assert!(
        state.model_reporting.is_admitting_observers(),
        "model_reporting must be admitting observers after boot with unlocked Secret Service"
    );
    let boot_owner_state = state.session_mints.owner_key_state();
    assert!(
        matches!(boot_owner_state, OwnerKeyState::Unlocked { ref storage } if storage == "login_keyring"),
        "expected boot task itself to unlock owner key in login_keyring, got {boot_owner_state:?}"
    );
    let boot_canonical =
        std::fs::canonicalize(boot_dir.path()).unwrap_or_else(|_| boot_dir.path().to_path_buf());
    let boot_digest =
        <sha2::Sha256 as sha2::Digest>::digest(boot_canonical.to_string_lossy().as_bytes());
    let boot_owner_account = format!("{}/owner-mint-key", hex::encode(&boot_digest[..8]));
    let _ = backend.delete(SERVICE, &boot_owner_account);
}
