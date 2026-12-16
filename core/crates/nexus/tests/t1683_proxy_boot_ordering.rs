use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::app::AppState;
use nexus_common::Config;
use nexus_store::Store;

fn test_config(dir: &std::path::Path) -> Config {
    let mut cfg = Config::default();
    cfg.db_path = dir.join("nexus.db").to_string_lossy().into_owned();
    cfg.revive_on_startup = true;
    cfg
}

#[tokio::test]
async fn t1683_default_wiring_does_not_wait_for_proxy_boot() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path());
    let store = Store::open(&cfg.db_path).await.unwrap();
    store.migrate().await.unwrap();
    let store = Arc::new(store);
    let state = AppState::wire_pty_with_gateway_stream_and_hook_decisions(store, &cfg, None, None);

    assert!(state.is_proxy_boot_settled());
    let started = Instant::now();
    let settled = state
        .wait_for_proxy_boot_ready(Duration::from_secs(2))
        .await;
    assert!(settled);
    assert!(started.elapsed() < Duration::from_millis(250));
    state.wait_for_runtime_identity_ready().await.unwrap();
}

#[tokio::test]
async fn t1683_daemon_boot_proxy_barrier_blocks_revive_without_deadlocking_ingress() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path());
    let store = Store::open(&cfg.db_path).await.unwrap();
    store.migrate().await.unwrap();
    let store = Arc::new(store);

    // Arm the proxy boot readiness barrier just like `main.rs` does when proxy is enabled.
    let state = AppState::wire_pty_for_daemon_boot(store, &cfg, None, None, true);
    assert!(!state.is_proxy_boot_settled());

    // Phase 1/2 (`wait_for_runtime_identity_ready`) MUST still complete immediately before
    // `mark_proxy_boot_settled()` is called — otherwise `main.rs` could never reach
    // `spawn_proxy_supervisor()`.
    tokio::time::timeout(
        Duration::from_secs(3),
        state.wait_for_runtime_identity_ready(),
    )
    .await
    .expect("directory restoration must not deadlock behind proxy boot barrier")
    .unwrap();

    // While the proxy barrier is held, bounded waits time out cleanly without hanging forever.
    let timed_out = state
        .wait_for_proxy_boot_ready(Duration::from_millis(80))
        .await;
    assert!(!timed_out);
    assert!(!state.is_proxy_boot_settled());

    // Spawn a waiter simulating boot adoption / startup_revive, then settle the proxy barrier.
    let waiter_state = state.clone();
    let waiter = tokio::spawn(async move {
        waiter_state
            .wait_for_proxy_boot_ready(Duration::from_secs(5))
            .await
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(!waiter.is_finished(), "waiter must stay parked until proxy settles");

    state.mark_proxy_boot_settled();
    assert!(state.is_proxy_boot_settled());
    let settled = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter should wake immediately once proxy boot settles")
        .unwrap();
    assert!(settled);
}

#[tokio::test]
async fn t1683_proxy_boot_barrier_unblocks_on_shutdown() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path());
    let store = Store::open(&cfg.db_path).await.unwrap();
    store.migrate().await.unwrap();
    let store = Arc::new(store);

    let state = AppState::wire_pty_for_daemon_boot(store, &cfg, None, None, true);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let waiter_state = state.clone();
    let waiter = tokio::spawn(async move {
        waiter_state
            .wait_for_proxy_boot_ready(Duration::from_secs(10))
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    state.shutdown_startup_revive_coordinator().await;

    let res = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter should unblock promptly on shutdown")
        .unwrap();
    assert!(!res);
}
