//! Regression tests for 8.3.71.1 proxy boot ordering & two-phase event-driven readiness barrier.
//!
//! Proves that:
//! 1. A slow plugin `on-enable` hook (longer than the revive budget) does NOT trigger a premature
//!    `proxy.boot_wait_timeout` before `spawn_proxy_supervisor` has spawned the proxy; once the
//!    proxy spawns and settles, `wait_for_proxy_boot_ready` wakes immediately (event-driven) and
//!    returns `true` so 0 headed sessions are respawned.
//! 2. Once `mark_proxy_boot_spawned()` has fired, a genuinely hung proxy still times out cleanly
//!    after `budget` (returning `false` with no deadlock).
//! 3. Concurrent `proxy_boot_fut` + slow `on-enable` finishes proxy readiness in milliseconds
//!    without waiting for the slow hook.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_store::Store;

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.expect("open memory store"));
    store.migrate().await.expect("migrate store");
    AppState::wire(store, &Config::default())
}

#[tokio::test]
async fn slow_pre_proxy_hook_does_not_timeout_boot_wait_and_wakes_immediately_on_ready() {
    let state = test_state().await;
    state.arm_proxy_boot_pending();
    assert!(!state.is_proxy_boot_settled());

    // Simulate revive waiting with a tight 120ms budget while a slow `on-enable` hook takes 350ms
    // BEFORE proxy is even spawned (previously this always timed out at 120ms and tore down all
    // headed sessions with `proxy_unavailable`).
    let waiter_state = state.clone();
    let waiter = tokio::spawn(async move {
        let start = Instant::now();
        let ready = waiter_state
            .wait_for_proxy_boot_ready(Duration::from_millis(120))
            .await;
        (ready, start.elapsed())
    });

    // Wait 300ms (> 120ms budget) while still in `Pending` — waiter MUST NOT have timed out.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiter.is_finished(),
        "wait_for_proxy_boot_ready must not time out before proxy is spawned"
    );

    // Now proxy spawns and reports ready 20ms later (mirroring real ~30ms nexus-proxy boot).
    let settle_mark = Instant::now();
    state.mark_proxy_boot_spawned();
    tokio::time::sleep(Duration::from_millis(20)).await;
    state.mark_proxy_boot_settled();

    let (ready, total_elapsed) = waiter.await.expect("waiter join");
    let wake_latency = settle_mark.elapsed();
    assert!(
        ready,
        "boot wait must return true when proxy spawns and settles after a slow pre-proxy hook"
    );
    assert!(
        total_elapsed >= Duration::from_millis(300),
        "waiter must have waited through the slow pre-proxy phase: {total_elapsed:?}"
    );
    assert!(
        wake_latency < Duration::from_millis(100),
        "waiter must wake event-driven promptly after settle: {wake_latency:?}"
    );
    assert!(state.is_proxy_boot_settled());
}

#[tokio::test]
async fn hung_proxy_after_spawn_still_times_out_cleanly_without_deadlock() {
    let state = test_state().await;
    state.arm_proxy_boot_pending();
    state.mark_proxy_boot_spawned();

    let start = Instant::now();
    let ready = state
        .wait_for_proxy_boot_ready(Duration::from_millis(100))
        .await;
    let elapsed = start.elapsed();

    assert!(!ready, "hung proxy after spawn must time out cleanly");
    assert!(
        elapsed >= Duration::from_millis(90) && elapsed < Duration::from_millis(500),
        "timeout should fire near budget (100ms), got {elapsed:?}"
    );
}

#[tokio::test]
async fn concurrent_proxy_boot_settles_ahead_of_slow_gateway_on_enable() {
    let state = test_state().await;
    state.arm_proxy_boot_pending();

    let proxy_state = state.clone();
    let proxy_boot = async move {
        proxy_state.mark_proxy_boot_spawned();
        tokio::time::sleep(Duration::from_millis(25)).await;
        proxy_state.mark_proxy_boot_settled();
    };
    let slow_gateway_on_enable = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
    };

    let waiter_state = state.clone();
    let waiter = tokio::spawn(async move {
        let start = Instant::now();
        let ready = waiter_state
            .wait_for_proxy_boot_ready(Duration::from_millis(150))
            .await;
        (ready, start.elapsed())
    });

    let ((), ()) = tokio::join!(proxy_boot, slow_gateway_on_enable);
    let (ready, elapsed) = waiter.await.expect("waiter join");
    assert!(ready);
    assert!(
        elapsed < Duration::from_millis(200),
        "proxy boot must settle ahead of slow 400ms gateway on-enable, got {elapsed:?}"
    );
}
