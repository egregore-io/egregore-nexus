//! T-885 ifVacant admission vs lease renewal (admission vs lease-renewal race).
//!
//! A heartbeat must judge expiry by the clock it reads while holding the lease mutex, and an
//! ifVacant admission claims a lapsed lease atomically (`retire_if_vacant`), so a registration seen
//! vacant can never be renewed before it is replaced. Uses only the public API plus the
//! `test-support` pre-lock heartbeat hook (no lease lock or clock exposed).

use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nexus_mcp_hub::dynamic::{
    test_support, DynamicProvider, RegisterDynamicProviderRequest, RegistrationEnd,
};
use nexus_mcp_hub::types::{HubError, McpProvider};

fn provider(provider_id: &str, lease_ttl_sec: u64) -> Arc<DynamicProvider> {
    let req: RegisterDynamicProviderRequest = serde_json::from_value(serde_json::json!({
        "providerId": provider_id,
        "displayName": "Board",
        "leaseTtlSec": lease_ttl_sec,
        "invoke": { "transport": "pull" },
        "tools": [{ "id": "ping", "description": "Ping.", "inputSchema": { "type": "object" } }]
    }))
    .expect("request");
    DynamicProvider::from_registration(req)
        .expect("registration")
        .0
}

/// Wait (bounded) until the provider's lease has really lapsed.
fn wait_until_lapsed(p: &DynamicProvider) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while p.online() {
        assert!(Instant::now() < deadline, "lease did not lapse");
        thread::sleep(Duration::from_millis(10));
    }
}

/// The race interleaving, synchronized by a witness instead of sleeps: the heartbeat reaches the
/// point just before the lease mutex while the lease is live (witnessed), is held there until the
/// lease has lapsed, then proceeds. It must not renew; the id is then vacant for an ifVacant claim.
#[test]
fn heartbeat_started_before_expiry_cannot_renew_after_the_lease_lapsed() {
    const ID: &str = "race_delayed_hb";
    let p = provider(ID, 2);
    let (started_tx, started_rx) = mpsc::channel::<bool>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let started_tx = Mutex::new(started_tx);
    let go_rx = Mutex::new(go_rx);
    let witness = Arc::clone(&p);
    test_support::set_heartbeat_pre_lock_hook(
        ID,
        Some(Arc::new(move || {
            let live = witness.online();
            started_tx.lock().unwrap().send(live).ok();
            go_rx.lock().unwrap().recv().ok();
        })),
    );
    let hb = {
        let p = Arc::clone(&p);
        thread::spawn(move || p.heartbeat(None, Some(30)))
    };
    let live_at_start = started_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("heartbeat reached the pre-lock point");
    assert!(
        live_at_start,
        "the heartbeat must start while the lease is live"
    );
    wait_until_lapsed(&p);
    go_tx.send(()).unwrap();
    let result = hb.join().unwrap();
    test_support::set_heartbeat_pre_lock_hook(ID, None);
    assert!(
        matches!(result, Err(HubError::LeaseExpired(_))),
        "a heartbeat that started before expiry renewed a lapsed lease: {result:?}"
    );
    assert!(!p.online());
    assert!(p.retire_if_vacant());
    assert_eq!(p.end_reason(), Some(RegistrationEnd::LeaseExpired));
}

#[test]
fn retired_vacancy_cannot_be_renewed_and_keeps_its_first_cause() {
    let p = provider("race_retired", 1);
    wait_until_lapsed(&p);
    assert!(p.retire_if_vacant());
    assert_eq!(p.end_reason(), Some(RegistrationEnd::LeaseExpired));
    assert!(matches!(
        p.heartbeat(None, Some(30)),
        Err(HubError::LeaseExpired(_))
    ));
    // The swap's later offline transition is not a new transition and keeps the first cause.
    assert!(!p.mark_offline(RegistrationEnd::Replaced));
    assert_eq!(p.end_reason(), Some(RegistrationEnd::LeaseExpired));
}

#[test]
fn live_lease_is_not_vacant_and_renews_normally() {
    let p = provider("race_live", 30);
    assert!(!p.retire_if_vacant());
    assert_eq!(p.end_reason(), None);
    assert!(p.heartbeat(None, Some(30)).is_ok());
    assert!(p.online());
}
