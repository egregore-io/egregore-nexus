//! Fresh-home tests for unified session mint signing, ticket rotation on resume,
//! cross-platform foreign-process enforcement, OS keyring migration with server fallback,
//! and per-reason identity health telemetry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nexus::daemon::app::AppState;
use nexus::daemon::handle_binding::HandleBindingDenied;
use nexus::daemon::process_identity::{ProcessIdentityAuditor, VerifiedSenderKind};
use nexus::daemon::session_key_proof::sign_from_key_file;
use nexus::daemon::session_mint::{
    decide_owner_storage_mode, verify_agent_chain, verify_caller_ticket,
    verify_caller_ticket_with_pending, verify_identity_key_attestation,
    verify_identity_key_handover, IdentityKeyHandover, MintTicketStatus, OwnerKeyState,
    OwnerStorageDecision, SessionMintService, SigningKeyStorage,
};
use nexus::operator_provenance::{PeerCredentialsSummary, PeerProvenance};
use nexus_common::secret_store::{KeyringLockState, SecretBackend, SecretStoreError};
use nexus_common::Config;
use nexus_contracts::Presence;
use nexus_store::repos::agents::{Agents, NewAgent};
use nexus_store::repos::sessions::{NewSession, Sessions};
use nexus_store::repos::{MintReason, SessionMints};
use nexus_store::Store;

struct MockSecretBackend {
    mode: MockMode,
    data: Arc<Mutex<HashMap<(String, String), String>>>,
}

#[derive(Clone, Copy)]
enum MockMode {
    Normal,
    Locked,
    CorruptReadBack,
    Unavailable,
}

impl SecretBackend for MockSecretBackend {
    fn probe_lock_state(&self) -> KeyringLockState {
        match self.mode {
            MockMode::Normal | MockMode::CorruptReadBack => KeyringLockState::Unlocked,
            MockMode::Locked => KeyringLockState::Locked {
                reason: "login keyring locked".into(),
            },
            MockMode::Unavailable => KeyringLockState::Unavailable {
                reason: "no dbus".into(),
            },
        }
    }

    fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError> {
        match self.mode {
            MockMode::Unavailable => Err(SecretStoreError::Unavailable("no dbus".into())),
            MockMode::Locked => panic!("must never call get on a locked keyring"),
            MockMode::CorruptReadBack => {
                if self
                    .data
                    .lock()
                    .unwrap()
                    .contains_key(&(service.to_string(), account.to_string()))
                {
                    Ok(Some("00".repeat(32)))
                } else {
                    Ok(None)
                }
            }
            MockMode::Normal => Ok(self
                .data
                .lock()
                .unwrap()
                .get(&(service.to_string(), account.to_string()))
                .cloned()),
        }
    }

    fn set(&self, service: &str, account: &str, secret: &str) -> Result<(), SecretStoreError> {
        match self.mode {
            MockMode::Unavailable => Err(SecretStoreError::Unavailable("no dbus".into())),
            MockMode::Locked => panic!("must never call set on a locked keyring"),
            MockMode::Normal | MockMode::CorruptReadBack => {
                self.data.lock().unwrap().insert(
                    (service.to_string(), account.to_string()),
                    secret.to_string(),
                );
                Ok(())
            }
        }
    }

    fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError> {
        match self.mode {
            MockMode::Unavailable => Err(SecretStoreError::Unavailable("no dbus".into())),
            MockMode::Locked => panic!("must never call delete on a locked keyring"),
            MockMode::Normal | MockMode::CorruptReadBack => {
                self.data
                    .lock()
                    .unwrap()
                    .remove(&(service.to_string(), account.to_string()));
                Ok(())
            }
        }
    }
}

async fn fresh_state() -> (tempfile::TempDir, Arc<Store>, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg);
    (dir, store, state)
}

async fn seed_agent_and_session(store: &Store, agent_id: &str, session_id: &str, name: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("member".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some(name.into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_initial".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn launch_resume_ticket_rotation_and_takeover_chain() {
    let (_dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_worker", "s_one", "worker").await;

    // 1. Launch mints initial signed session with ck_launch.
    state
        .ensure_signed_session_mint(
            "s_one",
            "a_worker",
            "claude",
            "ck_launch",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket(&store, "s_one", "ck_launch")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));

    // 2. Resume keeping the same session_id with a new client_key rotates the ticket and retires the old one.
    state
        .ensure_signed_session_mint(
            "s_one",
            "a_worker",
            "claude",
            "ck_resumed",
            Some(MintReason::Resume),
        )
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket(&store, "s_one", "ck_resumed")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
    assert!(matches!(
        verify_caller_ticket(&store, "s_one", "ck_launch")
            .await
            .unwrap(),
        MintTicketStatus::Retired { .. }
    ));
    assert!(matches!(
        verify_caller_ticket(&store, "s_one", "ck_bogus")
            .await
            .unwrap(),
        MintTicketStatus::TicketMismatch { .. }
    ));

    // 3. Re-calling with the active ticket is idempotent (no duplicate rotation).
    state
        .ensure_signed_session_mint(
            "s_one",
            "a_worker",
            "claude",
            "ck_resumed",
            Some(MintReason::Resume),
        )
        .await
        .unwrap();
    assert_eq!(
        SessionMints::new(&store)
            .list_ticket_rotations("s_one")
            .await
            .unwrap()
            .len(),
        1
    );

    // 4. Takeover on a new session_id advances head cleanly.
    state
        .ensure_signed_session_mint(
            "s_two",
            "a_worker",
            "claude",
            "ck_takeover",
            Some(MintReason::Takeover),
        )
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket(&store, "s_two", "ck_takeover")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
    let head = SessionMints::new(&store)
        .get_head("a_worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.head_session_id, "s_two");
}

#[tokio::test]
async fn sweep_preserves_living_session_key_file_after_restart() {
    let (dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_live", "s_live", "live-agent").await;
    Sessions::new(&store)
        .set_presence(
            &nexus_contracts::SessionId("s_live".into()),
            Presence::Online,
        )
        .await
        .unwrap();

    let key_path = state
        .session_key_proofs
        .mint_session_key(dir.path(), "s_live", "ck_initial")
        .unwrap();
    let stale_path = state
        .session_key_proofs
        .mint_session_key(dir.path(), "s_dead", "ck_dead")
        .unwrap();

    // Simulate a fresh daemon boot with empty in-memory registry.
    let fresh_registry = nexus::daemon::session_key_proof::SessionKeyProofRegistry::new();
    let mut rebooted = state;
    rebooted.session_key_proofs = Arc::new(fresh_registry);
    let removed = rebooted.sweep_stale_session_key_files().await;
    assert_eq!(removed, 1);
    assert!(
        key_path.exists(),
        "living session key file must survive boot sweep"
    );
    assert!(
        !stale_path.exists(),
        "stale session key file should be removed"
    );
}

#[test]
fn foreign_process_copied_key_is_enforced_on_unix_and_windows_named_pipe() {
    let unix_prov = PeerProvenance::UnixSocket {
        pid: Some(4242),
        uid: Some(1000),
    };
    let win_prov = PeerProvenance::WindowsNamedPipe { pid: Some(4242) };
    let not_desc = HandleBindingDenied::NotDescendant {
        peer_pid: 4242,
        root_pid: 1000,
    };
    let missing = HandleBindingDenied::MissingPeerPid;

    assert!(not_desc.is_legacy_enforced(&unix_prov));
    assert!(not_desc.is_legacy_enforced(&win_prov));
    assert!(missing.is_legacy_enforced(&unix_prov));
    assert!(missing.is_legacy_enforced(&win_prov));
}

#[tokio::test]
async fn signing_key_keeps_seed_file_for_rollback_and_handles_owner_key_states() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let key_dir = dir.path().join("identity-keys");
    std::fs::create_dir_all(&key_dir).unwrap();
    let key_file = key_dir.join("a_migrate.key");
    let original_hex = "ab".repeat(32);
    std::fs::write(&key_file, &original_hex).unwrap();

    // 1. Corrupt read-back MUST keep the disk key file.
    let bad_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::CorruptReadBack,
            data: Arc::new(Mutex::new(HashMap::new())),
        }),
    );
    let _ = bad_svc.ensure_identity_key(&store, "a_migrate").await;
    assert!(
        key_file.exists(),
        "disk key must remain on read-back mismatch"
    );

    // 2. Unavailable keyring keeps the 0600 disk file and reports FileFallback.
    let headless_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Unavailable,
            data: Arc::new(Mutex::new(HashMap::new())),
        }),
    );
    let k1 = headless_svc
        .ensure_identity_key(&store, "a_migrate")
        .await
        .unwrap();
    assert!(
        key_file.exists(),
        "headless fallback must preserve 0600 disk file"
    );
    assert!(matches!(
        headless_svc.signing_key_storage_status(),
        SigningKeyStorage::FileFallback { .. }
    ));

    // 3. Working keyring copies seed, verifies read-back, AND keeps seed file intact for 0.3.7 rollback.
    let shared_store = Arc::new(Mutex::new(HashMap::new()));
    let keyring_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: shared_store.clone(),
        }),
    );
    let k2 = keyring_svc
        .ensure_identity_key(&store, "a_migrate")
        .await
        .unwrap();
    assert_eq!(
        k1.identity_pubkey, k2.identity_pubkey,
        "0.3.7 -> new preserves identity pubkey"
    );
    assert!(
        key_file.exists(),
        "disk seed file must stay for downgrade rollback until enforcement"
    );
    assert_eq!(
        keyring_svc.signing_key_storage_status(),
        SigningKeyStorage::OsKeyring
    );
    assert_eq!(keyring_svc.retained_seed_file_count(), 1);
    assert_eq!(shared_store.lock().unwrap().len(), 1);

    // 4. Simulate 0.3.7 downgrade re-reading the retained seed file -> identical identity.
    let downgrade_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Unavailable,
            data: Arc::new(Mutex::new(HashMap::new())),
        }),
    );
    let k3 = downgrade_svc
        .ensure_identity_key(&store, "a_migrate")
        .await
        .unwrap();
    assert_eq!(
        k1.identity_pubkey, k3.identity_pubkey,
        "new -> 0.3.7 preserves identity pubkey"
    );

    // 5. Storage decision matrix: desktop Linger=yes pre-login waits as Locked, never File.
    assert_eq!(
        decide_owner_storage_mode(
            Some("keyring"),
            None,
            &KeyringLockState::Unavailable {
                reason: "boot".into()
            },
            false
        ),
        OwnerStorageDecision::WaitLocked
    );
    assert_eq!(
        decide_owner_storage_mode(
            None,
            None,
            &KeyringLockState::Unavailable {
                reason: "boot".into()
            },
            true
        ),
        OwnerStorageDecision::WaitLocked
    );
    assert_eq!(
        decide_owner_storage_mode(
            None,
            None,
            &KeyringLockState::Unavailable {
                reason: "no dbus".into()
            },
            false
        ),
        OwnerStorageDecision::File
    );

    // 6. Owner key lifecycle: Locked never prompts; Unlocked auto-creates; wiped keyring reports Lost.
    let locked_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Locked,
            data: shared_store.clone(),
        }),
    );
    assert!(matches!(
        locked_svc
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Locked { .. }
    ));

    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let desktop_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    );
    assert!(matches!(
        desktop_svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { ref storage } if storage == "login_keyring"
    ));

    // Wiped keyring must report Lost, never silently regenerate.
    owner_store.lock().unwrap().clear();
    assert!(matches!(
        desktop_svc
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Lost { .. }
    ));
    assert!(
        owner_store.lock().unwrap().is_empty(),
        "Lost owner key must never regenerate"
    );
}

#[tokio::test]
async fn live_agent_without_mint_or_key_file_gets_signed_and_valid_proof_on_adoption() {
    let (dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_running", "s_running", "running-agent").await;

    // Living agent has neither a signed mint nor a .key file on disk yet.
    assert!(matches!(
        verify_caller_ticket(&store, "s_running", "ck_initial")
            .await
            .unwrap(),
        MintTicketStatus::Unminted
    ));
    let expected_key_path = dir
        .path()
        .join("run")
        .join("session-keys")
        .join("s_running.key");
    assert!(!expected_key_path.exists());

    // Record live root (this test process) and run the adoption credential steps.
    let my_pid = std::process::id();
    let my_ticks = nexus_common::process_ids::process_identity_for_pid(my_pid)
        .and_then(|id| id.start_time_ticks);
    state
        .session_key_proofs
        .record_root_process("s_running", my_pid, my_ticks);
    let key_path = state
        .session_key_proofs
        .mint_session_key(dir.path(), "s_running", "ck_initial")
        .unwrap();
    assert_eq!(
        key_path, expected_key_path,
        "re-minted key must reuse exact same path"
    );
    state
        .ensure_signed_session_mint(
            "s_running",
            "a_running",
            "claude",
            "ck_initial",
            Some(MintReason::Restart),
        )
        .await
        .unwrap();

    // Next call from the running process signs with the rewritten .key file and verifies valid.
    let now_ms = nexus_common::now();
    let proof = sign_from_key_file(&key_path, "req-dm-1", "boot-1", "ck_initial", now_ms)
        .expect("running process signs from rewritten key file");
    assert!(state
        .session_key_proofs
        .verify_proof(
            "s_running",
            "ck_initial",
            "req-dm-1",
            "boot-1",
            Some(&proof),
            now_ms
        )
        .is_ok());
    assert!(matches!(
        verify_caller_ticket(&store, "s_running", "ck_initial")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
}

#[test]
fn identity_audit_tracks_per_reason_would_deny_and_mint_warnings() {
    let auditor = ProcessIdentityAuditor::new();
    let peer = PeerCredentialsSummary::default();
    auditor.record_gate_event(
        false,
        "session_key_proof",
        "bare_client_key_without_session_proof",
        "msg.dm",
        Some("worker"),
        None,
        VerifiedSenderKind::Unknown,
        "test",
        Some("s_1"),
        &peer,
    );
    auditor.record_mint_event(
        false,
        "mint_ticket_mismatch",
        "msg.dm",
        Some("worker"),
        None,
        VerifiedSenderKind::Unknown,
        "test",
        Some("s_1"),
        &peer,
    );
    auditor.record_mint_warning("mint_signing_failed");
    let snap = auditor.snapshot(10);
    assert_eq!(snap.counts.would_deny, 1);
    assert_eq!(
        snap.counts
            .would_deny_by_reason
            .get("bare_client_key_without_session_proof")
            .copied(),
        Some(1)
    );
    assert_eq!(snap.counts.mint_would_deny, 1);
    assert_eq!(
        snap.counts
            .mint_would_deny_by_reason
            .get("mint_ticket_mismatch")
            .copied(),
        Some(1)
    );
    assert_eq!(snap.counts.mint_warnings, 1);
    assert_eq!(
        snap.counts
            .mint_warning_reasons
            .get("mint_signing_failed")
            .copied(),
        Some(1)
    );
}

#[tokio::test]
async fn locked_boot_queues_signature_pending_then_unlock_flushes_and_signs() {
    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_linger", "s_one", "linger-agent").await;
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_two".into()),
            name: Some("linger-agent-2".into()),
            agent: Some("linger-agent".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_two".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let key_dir = dir.path().join("identity-keys");

    // First boot unlocked: persistent owner key created and s_one minted.
    let svc_unlocked = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    ));
    assert!(matches!(
        svc_unlocked
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc_unlocked.clone();
    state
        .ensure_signed_session_mint(
            "s_one",
            "a_linger",
            "claude",
            "ck_one",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let s1_mint = SessionMints::new(&store)
        .find_by_session_id("s_one")
        .await
        .unwrap()
        .unwrap();

    // Reboot before desktop login: keyring is locked.
    let svc_locked = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Locked,
            data: owner_store.clone(),
        }),
    ));
    assert!(matches!(
        svc_locked
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Locked { .. }
    ));
    state.session_mints = svc_locked;

    // Resumed session bound to live root process is queued as signature_pending.
    state
        .session_key_proofs
        .record_root_process("s_two", 4242, Some(777));
    state
        .ensure_signed_session_mint(
            "s_two",
            "a_linger",
            "claude",
            "ck_two",
            Some(MintReason::Resume),
        )
        .await
        .unwrap();
    assert_eq!(
        SessionMints::new(&store)
            .count_pending_signatures()
            .await
            .unwrap(),
        1
    );

    // Matching live root + locked keyring + matching client_key -> SignaturePending.
    let ok_pending =
        verify_caller_ticket_with_pending(&store, "s_two", "ck_two", true, Some((4242, Some(777))))
            .await
            .unwrap();
    assert!(matches!(
        ok_pending,
        MintTicketStatus::SignaturePending { ref prior_mint_id, ref agent_id, root_pid: 4242, root_start_ticks: Some(777) }
            if prior_mint_id == &s1_mint.mint_id && agent_id == "a_linger"
    ));

    // Wrong PID, wrong start ticks, wrong client key, or unlocked state MUST NOT get SignaturePending.
    assert!(matches!(
        verify_caller_ticket_with_pending(&store, "s_two", "ck_two", true, Some((9999, Some(777))))
            .await
            .unwrap(),
        MintTicketStatus::Unminted
    ));
    assert!(matches!(
        verify_caller_ticket_with_pending(&store, "s_two", "ck_two", true, Some((4242, Some(888))))
            .await
            .unwrap(),
        MintTicketStatus::Unminted
    ));
    assert!(matches!(
        verify_caller_ticket_with_pending(
            &store,
            "s_two",
            "ck_wrong",
            true,
            Some((4242, Some(777)))
        )
        .await
        .unwrap(),
        MintTicketStatus::Unminted
    ));
    assert!(matches!(
        verify_caller_ticket_with_pending(
            &store,
            "s_two",
            "ck_two",
            false,
            Some((4242, Some(777)))
        )
        .await
        .unwrap(),
        MintTicketStatus::Unminted
    ));

    // Brand-new unattested identity without a prior mint is NOT queued as pending while locked.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_new".into(),
            project: "default".into(),
            name: Some("new-agent".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("member".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_new".into()),
            name: Some("new-agent".into()),
            agent: Some("new-agent".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_new".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    state
        .session_key_proofs
        .record_root_process("s_new", 5555, Some(111));
    state
        .ensure_signed_session_mint(
            "s_new",
            "a_new",
            "claude",
            "ck_new",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket_with_pending(&store, "s_new", "ck_new", true, Some((5555, Some(111))))
            .await
            .unwrap(),
        MintTicketStatus::Unminted
    ));

    // Login unlocks keyring: refresh loads persistent owner key and flush signs s_two chained to s_one.
    let svc_post_login = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir,
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc_post_login
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    let flushed = svc_post_login
        .flush_pending_signatures_with_verifier(&store, |pid, ticks| {
            pid == 4242 && ticks == Some(777)
        })
        .await
        .unwrap();
    assert_eq!(flushed, 1);
    assert_eq!(
        SessionMints::new(&store)
            .count_pending_signatures()
            .await
            .unwrap(),
        0
    );
    let s2_mint = SessionMints::new(&store)
        .find_by_session_id("s_two")
        .await
        .unwrap()
        .expect("s_two minted on unlock flush");
    assert_eq!(
        s2_mint.prev_mint_hash.as_deref(),
        Some(s1_mint.mint_hash.as_str())
    );
    assert!(matches!(
        verify_caller_ticket(&store, "s_two", "ck_two")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
}

#[tokio::test]
async fn legacy_per_boot_attested_key_handover_to_persistent_owner_key() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let key_dir = dir.path().join("identity-keys");
    let owner_store = Arc::new(Mutex::new(HashMap::new()));

    // First service has no persistent owner key loaded yet, so it attests with a per-boot key.
    let legacy_svc = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    );
    let legacy_key = legacy_svc
        .ensure_identity_key(&store, "a_legacy")
        .await
        .unwrap();
    let legacy_op_pub = legacy_svc.operator_session_pubkey();
    assert_eq!(legacy_key.attested_by_pubkey, legacy_op_pub);
    assert!(legacy_key.operator_session_attestation_json.is_none());

    // Now unlock persistent owner key and perform handover.
    assert!(matches!(
        legacy_svc
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    let persistent_pub = legacy_svc.persistent_owner_pubkey().unwrap();
    assert_ne!(persistent_pub, legacy_op_pub);
    let moved = legacy_svc
        .handover_legacy_attested_keys(&store)
        .await
        .unwrap();
    assert_eq!(moved, 1);

    let updated = SessionMints::new(&store)
        .get_identity_key("a_legacy")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.attested_by_pubkey, persistent_pub);
    assert!(verify_identity_key_attestation(&updated).is_ok());
    assert!(verify_identity_key_handover(&updated).is_ok());
    let handover: IdentityKeyHandover = serde_json::from_str(
        updated
            .operator_session_attestation_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(handover.prev_attested_by_pubkey, legacy_op_pub);
    assert_eq!(handover.prev_attestation_sig, legacy_key.attestation_sig);
    assert_eq!(handover.new_owner_pubkey, persistent_pub);

    let chain = verify_agent_chain(&store, "a_legacy").await.unwrap();
    assert!(chain.valid, "chain errors: {:?}", chain.errors);

    // Second run is idempotent.
    assert_eq!(
        legacy_svc
            .handover_legacy_attested_keys(&store)
            .await
            .unwrap(),
        0
    );

    // Tampered handover fails verification.
    let mut tampered = updated.clone();
    let mut bad = handover;
    bad.prev_attested_at_ms += 1;
    tampered.operator_session_attestation_json = Some(serde_json::to_string(&bad).unwrap());
    assert!(verify_identity_key_handover(&tampered).is_err());
}

#[tokio::test]
async fn stale_pending_signature_dropped_on_unlock_without_minting() {
    let (dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_gone", "s_gone_prev", "gone-agent").await;
    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let svc = SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    );
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state
        .ensure_signed_session_mint(
            "s_gone_prev",
            "a_gone",
            "claude",
            "ck_prev",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let prior = SessionMints::new(&store)
        .find_by_session_id("s_gone_prev")
        .await
        .unwrap()
        .unwrap();
    SessionMints::new(&store)
        .upsert_pending_signature(&nexus_store::repos::PendingSessionMintRow {
            session_id: "s_gone_next".into(),
            agent_id: "a_gone".into(),
            harness: "claude".into(),
            root_pid: 999999,
            root_start_ticks: Some(12345),
            prior_mint_id: prior.mint_id,
            client_key_sha256: None,
            queued_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();
    let flushed = svc
        .flush_pending_signatures_with_verifier(&store, |_, _| false)
        .await
        .unwrap();
    assert_eq!(flushed, 0);
    assert_eq!(
        SessionMints::new(&store)
            .count_pending_signatures()
            .await
            .unwrap(),
        0
    );
    assert!(SessionMints::new(&store)
        .find_by_session_id("s_gone_next")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn pending_requires_complete_evidence_respects_cas_head_and_preserves_concurrent_requeue() {
    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_cas", "s_cas_1", "cas-agent").await;
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_cas_2".into()),
            name: Some("cas-agent-2".into()),
            agent: Some("cas-agent".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_cas_2".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let svc = Arc::new(SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc.clone();
    state
        .ensure_signed_session_mint(
            "s_cas_1",
            "a_cas",
            "claude",
            "ck_cas_1",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let repo = SessionMints::new(&store);
    let m1 = repo.find_by_session_id("s_cas_1").await.unwrap().unwrap();

    // Missing start_ticks MUST NOT be accepted as SignaturePending.
    let pending_no_ticks = nexus_store::repos::PendingSessionMintRow {
        session_id: "s_cas_2".into(),
        agent_id: "a_cas".into(),
        harness: "claude".into(),
        root_pid: 4100,
        root_start_ticks: None,
        prior_mint_id: m1.mint_id.clone(),
        client_key_sha256: Some(nexus::daemon::session_mint::derive_ticket_sha256(
            "ck_cas_2",
        )),
        queued_at_ms: 100,
    };
    repo.upsert_pending_signature(&pending_no_ticks)
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket_with_pending(&store, "s_cas_2", "ck_cas_2", true, Some((4100, None)))
            .await
            .unwrap(),
        MintTicketStatus::Unminted
    ));

    // Missing client_key_sha256 MUST NOT be accepted as SignaturePending.
    let pending_no_digest = nexus_store::repos::PendingSessionMintRow {
        root_start_ticks: Some(700),
        client_key_sha256: None,
        queued_at_ms: 101,
        ..pending_no_ticks.clone()
    };
    repo.upsert_pending_signature(&pending_no_digest)
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket_with_pending(
            &store,
            "s_cas_2",
            "ck_cas_2",
            true,
            Some((4100, Some(700)))
        )
        .await
        .unwrap(),
        MintTicketStatus::Unminted
    ));

    // Head advances to s_cas_3 before flush -> stale pending bound to m1 MUST NOT overwrite head.
    let stale_pending = nexus_store::repos::PendingSessionMintRow {
        root_start_ticks: Some(700),
        client_key_sha256: Some(nexus::daemon::session_mint::derive_ticket_sha256(
            "ck_cas_2",
        )),
        queued_at_ms: 102,
        ..pending_no_ticks.clone()
    };
    repo.upsert_pending_signature(&stale_pending).await.unwrap();
    state
        .ensure_signed_session_mint(
            "s_cas_3",
            "a_cas",
            "claude",
            "ck_cas_3",
            Some(MintReason::Takeover),
        )
        .await
        .unwrap();
    let flushed = svc
        .flush_pending_signatures_with_policy_and_verifier(&store, true, |pid, ticks| {
            pid == 4100 && ticks == Some(700)
        })
        .await
        .unwrap();
    assert_eq!(flushed, 0);
    assert_eq!(
        repo.get_head("a_cas")
            .await
            .unwrap()
            .unwrap()
            .head_session_id,
        "s_cas_3",
        "stale pending flush must not overwrite newer head"
    );

    // Versioned delete preserves a concurrent replacement queue row.
    let replaced = nexus_store::repos::PendingSessionMintRow {
        queued_at_ms: 200,
        ..stale_pending.clone()
    };
    repo.upsert_pending_signature(&replaced).await.unwrap();
    assert!(!repo
        .remove_pending_signature_if_matches(&stale_pending)
        .await
        .unwrap());
    assert_eq!(repo.count_pending_signatures().await.unwrap(), 1);
    assert!(repo
        .remove_pending_signature_if_matches(&replaced)
        .await
        .unwrap());
    assert_eq!(repo.count_pending_signatures().await.unwrap(), 0);
}

#[tokio::test]
async fn lost_owner_key_refuses_per_boot_fallback_and_existing_key_defers_without_replacing_seed() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let key_dir = dir.path().join("identity-keys");
    let owner_store = Arc::new(Mutex::new(HashMap::new()));

    // Create persistent owner key and one persisted identity key.
    let svc1 = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    );
    assert!(matches!(
        svc1.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    let original_key = svc1
        .ensure_identity_key(&store, "a_persisted")
        .await
        .unwrap();

    // Wipe keyring and disk files -> owner key is Lost, and existing identity material is unavailable.
    owner_store.lock().unwrap().clear();
    let _ = std::fs::remove_dir_all(&key_dir);
    let svc2 = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    );
    assert!(matches!(
        svc2.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Lost { .. }
    ));
    // Must refuse brand-new identity attestation with per-boot fallback while Lost.
    assert!(svc2
        .ensure_identity_key(&store, "a_brand_new")
        .await
        .is_err());
    // Must defer existing persisted identity without creating or caching a replacement seed.
    assert!(svc2
        .ensure_identity_key(&store, "a_persisted")
        .await
        .is_err());
    assert!(!key_dir.join("a_persisted.key").exists());
    assert_eq!(
        SessionMints::new(&store)
            .get_identity_key("a_persisted")
            .await
            .unwrap()
            .unwrap()
            .identity_pubkey,
        original_key.identity_pubkey
    );
}

#[tokio::test]
async fn stored_sha256_handle_adoption_binds_real_client_key_and_rotation_cas_rejects_stale_prev() {
    let (dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_rot", "s_rot", "rot-agent").await;
    let plaintext = "ck_real_plaintext_secret";
    let stored_handle = nexus_store::client_key::hash(plaintext);
    assert!(stored_handle.starts_with("sha256:"));

    // Re-mint from stored sha256 handle must verify against the REAL plaintext key.
    let key_path = state
        .session_key_proofs
        .mint_session_key_from_stored_handle(dir.path(), "s_rot", &stored_handle)
        .unwrap()
        .expect("key path minted from stored handle");
    let now_ms = nexus_common::now();
    let proof = sign_from_key_file(&key_path, "req-rot-1", "boot-1", plaintext, now_ms)
        .expect("sign with real plaintext key");
    assert!(state
        .session_key_proofs
        .verify_proof(
            "s_rot",
            plaintext,
            "req-rot-1",
            "boot-1",
            Some(&proof),
            now_ms
        )
        .is_ok());

    // Serialized ticket rotation CAS rejects a stale prev_ticket_sha256.
    state
        .ensure_signed_session_mint(
            "s_rot",
            "a_rot",
            "claude",
            plaintext,
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let repo = SessionMints::new(&store);
    let mint = repo.find_by_session_id("s_rot").await.unwrap().unwrap();
    let rot_ok = state
        .session_mints
        .rotate_session_ticket(&store, &mint, "ck_rot_next", MintReason::Resume)
        .await
        .unwrap();
    let mut stale_rot = rot_ok.clone();
    stale_rot.rotation_id = "rot_stale_conflict".into();
    stale_rot.rotation_hash = "00".repeat(32);
    stale_rot.prev_ticket_sha256 = mint.ticket_sha256.clone();
    stale_rot.new_ticket_sha256 =
        nexus::daemon::session_mint::derive_ticket_sha256("ck_rot_conflict");
    assert!(matches!(
        repo.record_ticket_rotation(&stale_rot, "stale").await,
        Err(nexus_common::NexusError::Conflict(_))
    ));
}

#[tokio::test]
async fn wrong_candidate_seed_is_not_cached_or_migrated_and_correction_works_without_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let key_dir = dir.path().join("identity-keys");
    std::fs::create_dir_all(&key_dir).unwrap();
    let real_hex = "cd".repeat(32);
    let wrong_hex = "ef".repeat(32);
    let key_file = key_dir.join("a_fix.key");
    std::fs::write(&key_file, &real_hex).unwrap();

    // Persist identity key row from the real seed.
    let setup_store = Arc::new(Mutex::new(HashMap::new()));
    let svc_init = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: setup_store,
        }),
    );
    let expected = svc_init.ensure_identity_key(&store, "a_fix").await.unwrap();

    // Restart with a wrong candidate disk seed and empty keyring: MUST reject without migrating or caching.
    let live_keyring = Arc::new(Mutex::new(HashMap::new()));
    let svc_live = SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: live_keyring.clone(),
        }),
    );
    std::fs::write(&key_file, &wrong_hex).unwrap();
    assert!(svc_live.ensure_identity_key(&store, "a_fix").await.is_err());
    assert!(
        live_keyring.lock().unwrap().is_empty(),
        "wrong candidate seed must never migrate into keyring"
    );

    // Fix disk seed WITHOUT restarting svc_live -> succeeds immediately!
    std::fs::write(&key_file, &real_hex).unwrap();
    let ok = svc_live.ensure_identity_key(&store, "a_fix").await.unwrap();
    assert_eq!(ok.identity_pubkey, expected.identity_pubkey);
    assert_eq!(live_keyring.lock().unwrap().len(), 1);
}

#[test]
fn monitor_retry_delay_backs_off_on_repeated_early_eof_and_resets_after_uptime() {
    use std::time::Duration;
    let d0 = Duration::from_secs(1);
    let d1 = AppState::next_monitor_retry_delay(d0, Duration::from_millis(50));
    let d2 = AppState::next_monitor_retry_delay(d1, Duration::from_millis(10));
    let d3 = AppState::next_monitor_retry_delay(d2, Duration::from_millis(200));
    assert_eq!(d1, Duration::from_secs(2));
    assert_eq!(d2, Duration::from_secs(4));
    assert_eq!(d3, Duration::from_secs(8));
    // Caps at 30s.
    let d_cap = AppState::next_monitor_retry_delay(Duration::from_secs(20), Duration::ZERO);
    assert_eq!(d_cap, Duration::from_secs(30));
    // Resets to 1s only after sustained uptime (>= 5s).
    let d_reset = AppState::next_monitor_retry_delay(d_cap, Duration::from_secs(5));
    assert_eq!(d_reset, Duration::from_secs(1));
}

#[tokio::test]
async fn locked_stored_handle_adoption_queues_pending_with_prior_ticket_digest() {
    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_mux", "s_mux", "mux-agent").await;
    let plaintext = "ck_mux_real_secret";
    let expected_digest = nexus::daemon::session_mint::derive_ticket_sha256(plaintext);
    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let key_dir = dir.path().join("identity-keys");

    // Unlocked boot mints s_mux bound to plaintext ticket digest.
    let svc_open = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    ));
    assert!(matches!(
        svc_open
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc_open;
    state
        .ensure_signed_session_mint(
            "s_mux",
            "a_mux",
            "claude",
            plaintext,
            Some(MintReason::Launch),
        )
        .await
        .unwrap();

    // Locked restart with stored sha256 handle (adoption passes empty plaintext key!).
    let svc_locked = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir,
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Locked,
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc_locked
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Locked { .. }
    ));
    state.session_mints = svc_locked;
    state
        .session_key_proofs
        .record_root_process("s_mux", 7100, Some(999));
    state
        .ensure_signed_session_mint("s_mux", "a_mux", "claude", "", Some(MintReason::Resume))
        .await
        .unwrap();
    let pending = SessionMints::new(&store)
        .find_pending_signature("s_mux")
        .await
        .unwrap()
        .expect("stored-handle locked adoption must queue pending row");
    assert_eq!(
        pending.client_key_sha256.as_deref(),
        Some(expected_digest.as_str())
    );
    assert_eq!(pending.root_pid, 7100);
    assert_eq!(pending.root_start_ticks, Some(999));
}

#[tokio::test]
async fn ticket_rotations_preserve_write_order_within_same_millisecond() {
    let (_dir, store, state) = fresh_state().await;
    seed_agent_and_session(&store, "a_ord", "s_ord", "ord-agent").await;
    state
        .ensure_signed_session_mint("s_ord", "a_ord", "claude", "ck_0", Some(MintReason::Launch))
        .await
        .unwrap();
    let repo = SessionMints::new(&store);
    let mint = repo.find_by_session_id("s_ord").await.unwrap().unwrap();
    let mut prev = mint.ticket_sha256.clone();
    let fixed_ms = 1_798_500_000_000i64;
    let mut expected_ids = Vec::new();
    for i in 1..=5 {
        let next = nexus::daemon::session_mint::derive_ticket_sha256(&format!("ck_{i}"));
        let id = format!("rot_{}", if i % 2 == 0 { "a" } else { "z" }) + &format!("_{i}");
        expected_ids.push(id.clone());
        let row = nexus_store::repos::SessionMintTicketRotationRow {
            rotation_id: id,
            session_id: "s_ord".into(),
            agent_id: "a_ord".into(),
            mint_id: mint.mint_id.clone(),
            prev_ticket_sha256: prev.clone(),
            new_ticket_sha256: next.clone(),
            reason: "resume".into(),
            rotated_at_ms: fixed_ms,
            rotation_hash: format!("{i:064x}"),
            identity_pubkey: mint.identity_pubkey.clone(),
            identity_sig: "sig".into(),
            retired_at_ms: None,
            retired_reason: None,
        };
        repo.record_ticket_rotation(&row, "next").await.unwrap();
        prev = Some(next);
    }
    let got_ids: Vec<String> = repo
        .list_ticket_rotations("s_ord")
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.rotation_id)
        .collect();
    assert_eq!(
        got_ids, expected_ids,
        "rotations must follow insertion rowid order"
    );
}

#[tokio::test]
async fn locked_adoption_after_rotation_refuses_obsolete_ticket_on_corrupt_or_missing_rotation_read(
) {
    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_rchk", "s_rchk", "rchk-agent").await;
    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let key_dir = dir.path().join("identity-keys");
    let svc_open = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir.clone(),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store.clone(),
        }),
    ));
    assert!(matches!(
        svc_open
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc_open;
    state
        .ensure_signed_session_mint(
            "s_rchk",
            "a_rchk",
            "claude",
            "ck_old",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let repo = SessionMints::new(&store);
    let mint = repo.find_by_session_id("s_rchk").await.unwrap().unwrap();
    // Rotate ticket from ck_old -> ck_current.
    let rot = state
        .session_mints
        .rotate_session_ticket(&store, &mint, "ck_current", MintReason::Resume)
        .await
        .unwrap();
    assert_eq!(
        nexus::daemon::session_mint::current_verified_ticket_digest(&store, &mint)
            .await
            .unwrap()
            .as_deref(),
        Some(rot.new_ticket_sha256.as_str())
    );

    // Corrupt rotation signature: locked adoption MUST defer (no obsolete ck_old pending row).
    let bad_store_conn = store.identity_conn();
    bad_store_conn
        .execute(
            "UPDATE session_mint_ticket_rotations SET identity_sig = 'bad' WHERE rotation_id = ?1",
            libsql::params![rot.rotation_id.clone()],
        )
        .await
        .unwrap();
    let svc_locked = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir,
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Locked,
            data: owner_store.clone(),
        }),
    ));
    assert!(matches!(
        svc_locked
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Locked { .. }
    ));
    state.session_mints = svc_locked;
    state
        .session_key_proofs
        .record_root_process("s_rchk", 8100, Some(333));
    state
        .ensure_signed_session_mint("s_rchk", "a_rchk", "claude", "", Some(MintReason::Resume))
        .await
        .unwrap();
    assert!(
        repo.find_pending_signature("s_rchk")
            .await
            .unwrap()
            .is_none(),
        "corrupt rotation history must defer without queuing obsolete ticket digest"
    );

    // Restore valid rotation; obsolete pending row for ck_old MUST NOT revert current ticket on unlock.
    bad_store_conn
        .execute(
            "UPDATE session_mint_ticket_rotations SET identity_sig = ?1 WHERE rotation_id = ?2",
            libsql::params![rot.identity_sig.clone(), rot.rotation_id.clone()],
        )
        .await
        .unwrap();
    repo.upsert_pending_signature(&nexus_store::repos::PendingSessionMintRow {
        session_id: "s_rchk".into(),
        agent_id: "a_rchk".into(),
        harness: "claude".into(),
        root_pid: 8100,
        root_start_ticks: Some(333),
        prior_mint_id: mint.mint_id.clone(),
        client_key_sha256: mint.ticket_sha256.clone(),
        queued_at_ms: nexus_common::now(),
    })
    .await
    .unwrap();
    let svc_unlock = Arc::new(SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc_unlock
            .refresh_owner_key_state(&store, true)
            .await
            .unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    let _ = svc_unlock
        .flush_pending_signatures_with_policy_and_verifier(&store, false, |pid, ticks| {
            pid == 8100 && ticks == Some(333)
        })
        .await
        .unwrap();
    assert!(matches!(
        verify_caller_ticket(&store, "s_rchk", "ck_current")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
    assert!(matches!(
        verify_caller_ticket(&store, "s_rchk", "ck_old")
            .await
            .unwrap(),
        MintTicketStatus::Retired { .. }
    ));
}

#[tokio::test]
async fn flush_pending_isolates_corrupt_or_retired_rotation_and_flushes_later_rows() {
    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_iso1", "s_iso_bad", "iso-bad").await;
    for (aid, sid, name, ck) in [
        ("a_iso2", "s_iso_ret", "iso-ret", "ck_ret_1"),
        ("a_iso3", "s_iso_prior", "iso-good", "ck_good_1"),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("member".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: nexus_contracts::SessionId(sid.into()),
                name: Some(name.into()),
                agent: Some(name.into()),
                kind: "agent".into(),
                role: None,
                tier: "member".into(),
                harness_session_id: None,
                client_key: Some(ck.into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
    }
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_iso_good".into()),
            name: Some("iso-good-2".into()),
            agent: Some("iso-good".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_iso_good_new".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let key_dir = dir.path().join("identity-keys");
    let svc = Arc::new(SessionMintService::with_key_dir_and_backend(
        key_dir,
        dir.path(),
        Box::new(MockSecretBackend {
            mode: MockMode::Normal,
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc.clone();

    state
        .ensure_signed_session_mint(
            "s_iso_bad",
            "a_iso1",
            "claude",
            "ck_bad_1",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    state
        .ensure_signed_session_mint(
            "s_iso_ret",
            "a_iso2",
            "claude",
            "ck_ret_1",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    state
        .ensure_signed_session_mint(
            "s_iso_prior",
            "a_iso3",
            "claude",
            "ck_good_1",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();

    let repo = SessionMints::new(&store);
    let bad_mint = repo.find_by_session_id("s_iso_bad").await.unwrap().unwrap();
    let ret_mint = repo.find_by_session_id("s_iso_ret").await.unwrap().unwrap();
    let good_prior = repo
        .find_by_session_id("s_iso_prior")
        .await
        .unwrap()
        .unwrap();

    let bad_rot = svc
        .rotate_session_ticket(&store, &bad_mint, "ck_bad_2", MintReason::Resume)
        .await
        .unwrap();
    let ret_rot = svc
        .rotate_session_ticket(&store, &ret_mint, "ck_ret_2", MintReason::Resume)
        .await
        .unwrap();

    // Corrupt first rotation signature and retire second rotation.
    let conn = store.identity_conn();
    conn.execute(
        "UPDATE session_mint_ticket_rotations SET identity_sig = 'corrupt' WHERE rotation_id = ?1",
        libsql::params![bad_rot.rotation_id],
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE session_mint_ticket_rotations SET retired_at_ms = ?1 WHERE rotation_id = ?2",
        libsql::params![nexus_common::now(), ret_rot.rotation_id],
    )
    .await
    .unwrap();

    let t0 = nexus_common::now();
    // Queue invalid rows strictly older than the valid row so loop order hits them first.
    repo.upsert_pending_signature(&nexus_store::repos::PendingSessionMintRow {
        session_id: "s_iso_bad".into(),
        agent_id: "a_iso1".into(),
        harness: "claude".into(),
        root_pid: 9101,
        root_start_ticks: Some(401),
        prior_mint_id: bad_mint.mint_id.clone(),
        client_key_sha256: Some(nexus::daemon::session_mint::derive_ticket_sha256(
            "ck_bad_2",
        )),
        queued_at_ms: t0,
    })
    .await
    .unwrap();
    repo.upsert_pending_signature(&nexus_store::repos::PendingSessionMintRow {
        session_id: "s_iso_ret".into(),
        agent_id: "a_iso2".into(),
        harness: "claude".into(),
        root_pid: 9102,
        root_start_ticks: Some(402),
        prior_mint_id: ret_mint.mint_id.clone(),
        client_key_sha256: Some(nexus::daemon::session_mint::derive_ticket_sha256(
            "ck_ret_2",
        )),
        queued_at_ms: t0 + 1,
    })
    .await
    .unwrap();
    repo.upsert_pending_signature(&nexus_store::repos::PendingSessionMintRow {
        session_id: "s_iso_good".into(),
        agent_id: "a_iso3".into(),
        harness: "claude".into(),
        root_pid: 9103,
        root_start_ticks: Some(403),
        prior_mint_id: good_prior.mint_id.clone(),
        client_key_sha256: Some(nexus::daemon::session_mint::derive_ticket_sha256(
            "ck_iso_good_new",
        )),
        queued_at_ms: t0 + 2,
    })
    .await
    .unwrap();

    let flushed = svc
        .flush_pending_signatures_with_policy_and_verifier(&store, false, |pid, ticks| {
            matches!(
                (pid, ticks),
                (9101, Some(401)) | (9102, Some(402)) | (9103, Some(403))
            )
        })
        .await
        .unwrap();
    assert_eq!(
        flushed, 1,
        "valid later row must still flush when earlier rows fail verification"
    );
    assert!(repo
        .find_pending_signature("s_iso_good")
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        verify_caller_ticket(&store, "s_iso_good", "ck_iso_good_new")
            .await
            .unwrap(),
        MintTicketStatus::Valid { .. }
    ));
    // Invalid rows stay isolated (not silently dropped or rotated).
    assert!(repo
        .find_pending_signature("s_iso_bad")
        .await
        .unwrap()
        .is_some());
    assert!(repo
        .find_pending_signature("s_iso_ret")
        .await
        .unwrap()
        .is_some());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn delayed_monitor_attach_waits_for_ack_and_rechecks_missed_unlock() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SwitchableMockBackend {
        unlocked: Arc<AtomicBool>,
        data: Arc<Mutex<HashMap<(String, String), String>>>,
    }

    impl SecretBackend for SwitchableMockBackend {
        fn probe_lock_state(&self) -> KeyringLockState {
            if self.unlocked.load(Ordering::SeqCst) {
                KeyringLockState::Unlocked
            } else {
                KeyringLockState::Locked {
                    reason: "login keyring locked".into(),
                }
            }
        }

        fn get(&self, service: &str, account: &str) -> Result<Option<String>, SecretStoreError> {
            if !self.unlocked.load(Ordering::SeqCst) {
                panic!("must never call get on a locked keyring");
            }
            Ok(self
                .data
                .lock()
                .unwrap()
                .get(&(service.to_string(), account.to_string()))
                .cloned())
        }

        fn set(&self, service: &str, account: &str, value: &str) -> Result<(), SecretStoreError> {
            if !self.unlocked.load(Ordering::SeqCst) {
                panic!("must never call set on a locked keyring");
            }
            self.data.lock().unwrap().insert(
                (service.to_string(), account.to_string()),
                value.to_string(),
            );
            Ok(())
        }

        fn delete(&self, service: &str, account: &str) -> Result<(), SecretStoreError> {
            self.data
                .lock()
                .unwrap()
                .remove(&(service.to_string(), account.to_string()));
            Ok(())
        }
    }

    let self_pid = std::process::id();
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let self_ticks: u64 = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .nth(19)
        .unwrap()
        .parse()
        .unwrap();

    let (dir, store, mut state) = fresh_state().await;
    seed_agent_and_session(&store, "a_del", "s_del_prior", "delay-agent").await;
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_del_next".into()),
            name: Some("delay-agent-2".into()),
            agent: Some("delay-agent".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_del_next".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: nexus_contracts::SessionId("s_del_reconn".into()),
            name: Some("delay-agent-3".into()),
            agent: Some("delay-agent".into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some("ck_del_reconn".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();

    let owner_store = Arc::new(Mutex::new(HashMap::new()));
    let unlocked = Arc::new(AtomicBool::new(true));
    let svc = Arc::new(SessionMintService::with_key_dir_and_backend(
        dir.path().join("identity-keys"),
        dir.path(),
        Box::new(SwitchableMockBackend {
            unlocked: unlocked.clone(),
            data: owner_store,
        }),
    ));
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Unlocked { .. }
    ));
    state.session_mints = svc.clone();
    state
        .ensure_signed_session_mint(
            "s_del_prior",
            "a_del",
            "claude",
            "ck_del_prior",
            Some(MintReason::Launch),
        )
        .await
        .unwrap();
    let repo = SessionMints::new(&store);
    let prior = repo
        .find_by_session_id("s_del_prior")
        .await
        .unwrap()
        .unwrap();

    // Lock keyring and queue a resumed pending session bound to this live process.
    unlocked.store(false, Ordering::SeqCst);
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Locked { .. }
    ));
    state
        .session_key_proofs
        .record_root_process("s_del_next", self_pid, Some(self_ticks));
    state
        .ensure_signed_session_mint(
            "s_del_next",
            "a_del",
            "claude",
            "ck_del_next",
            Some(MintReason::Resume),
        )
        .await
        .unwrap();
    assert!(repo
        .find_pending_signature("s_del_next")
        .await
        .unwrap()
        .is_some());

    // First monitor invocation sleeps 750ms before acknowledging subscription, then exits after
    // 250ms to exercise reconnect; second invocation sleeps 750ms before ack and stays attached.
    let counter_file = dir.path().join("attach_count");
    let shim_path = dir.path().join("delayed-busctl.sh");
    let script = format!(
        "#!/bin/sh\nc=0\nif [ -f '{}' ]; then c=$(cat '{}'); fi\nc=$((c + 1))\necho \"$c\" > '{}'\nsleep 0.75\necho 'Monitoring bus message stream.' >&2\nif [ \"$c\" -eq 1 ]; then\n  sleep 0.25\n  exit 0\nfi\nexec sleep 30\n",
        counter_file.display(),
        counter_file.display(),
        counter_file.display(),
    );
    std::fs::write(&shim_path, script).unwrap();
    let mut perms = std::fs::metadata(&shim_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&shim_path, perms).unwrap();

    let ready_rx = state.spawn_owner_key_unlock_listener_with_bus(
        shim_path.to_str().unwrap(),
        Some("unix:path=/tmp/unused-delayed-attach"),
    );

    // Boot timeout (500ms) must expire before monitor acknowledges subscription at 750ms.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), ready_rx)
            .await
            .is_err(),
        "ready_rx must not fire before subscription acknowledgement"
    );

    // Single unlock at 600ms (after boot timeout, before 750ms attach ack).
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    unlocked.store(true, Ordering::SeqCst);

    // Must still be pending before the monitor emits its subscription acknowledgement.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        repo.find_pending_signature("s_del_next")
            .await
            .unwrap()
            .is_some(),
        "must not run blind post-spawn recheck before subscription ack"
    );

    // Once delayed initial attach acknowledges at ~750ms, post-attach recheck catches the unlock.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        if repo
            .find_by_session_id("s_del_next")
            .await
            .unwrap()
            .is_some()
            && repo
                .find_pending_signature("s_del_next")
                .await
                .unwrap()
                .is_none()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "delayed initial attach ack did not flush s_del_next"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    // Exercise reconnect path after first monitor exits: queue a second pending session while
    // locked, unlock before second monitor attaches, and confirm reconnect ack flushes it.
    unlocked.store(false, Ordering::SeqCst);
    assert!(matches!(
        svc.refresh_owner_key_state(&store, true).await.unwrap(),
        OwnerKeyState::Locked { .. }
    ));
    let _ = prior;
    state
        .session_key_proofs
        .record_root_process("s_del_reconn", self_pid, Some(self_ticks));
    state
        .ensure_signed_session_mint(
            "s_del_reconn",
            "a_del",
            "claude",
            "ck_del_reconn",
            Some(MintReason::Resume),
        )
        .await
        .unwrap();
    assert!(repo
        .find_pending_signature("s_del_reconn")
        .await
        .unwrap()
        .is_some());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    unlocked.store(true, Ordering::SeqCst);

    let deadline2 = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if repo
            .find_by_session_id("s_del_reconn")
            .await
            .unwrap()
            .is_some()
            && repo
                .find_pending_signature("s_del_reconn")
                .await
                .unwrap()
                .is_none()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline2,
            "delayed reconnect attach ack did not flush s_del_reconn"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let count: u32 = std::fs::read_to_string(&counter_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        count >= 2,
        "expected monitor to reconnect at least once, got {count}"
    );
}
