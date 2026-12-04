use super::{LifecycleKey, RuntimeReviveGate};
use nexus_contracts::{AgentId, SessionId};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn same_runtime_revives_are_serialized() {
    let gate = RuntimeReviveGate::default();
    let session = SessionId("s_same_runtime".into());
    let first = gate.acquire_for_runtime(None, &session).await;

    let waiting_gate = gate.clone();
    let waiting_session = session.clone();
    let waiter = tokio::spawn(async move {
        let _guard = waiting_gate
            .acquire_for_runtime(None, &waiting_session)
            .await;
    });

    assert!(
        tokio::time::timeout(Duration::from_millis(50), waiter)
            .await
            .is_err(),
        "a second resurrection for the same runtime must wait"
    );
    drop(first);

    tokio::time::timeout(
        Duration::from_secs(1),
        gate.acquire_for_runtime(None, &session),
    )
    .await
    .expect("the next resurrection should proceed after the owner exits");
}

#[tokio::test]
async fn different_runtime_revives_do_not_block_each_other() {
    let gate = RuntimeReviveGate::default();
    let _first = gate
        .acquire_for_runtime(None, &SessionId("s_runtime_a".into()))
        .await;

    tokio::time::timeout(
        Duration::from_millis(50),
        gate.acquire_for_runtime(None, &SessionId("s_runtime_b".into())),
    )
    .await
    .expect("independent runtimes must revive concurrently");
}

#[tokio::test]
async fn same_agent_different_sessions_serialize_on_canonical_agent_key() {
    let gate = RuntimeReviveGate::default();
    let first = gate
        .acquire_for_runtime(Some("a_shared"), &SessionId("s_old".into()))
        .await;
    assert_eq!(
        first.key(),
        &LifecycleKey::Agent(AgentId("a_shared".into()))
    );

    let waiting_gate = gate.clone();
    let waiter = tokio::spawn(async move {
        let _guard = waiting_gate
            .acquire_for_runtime(Some("a_shared"), &SessionId("s_successor".into()))
            .await;
    });

    assert!(
        tokio::time::timeout(Duration::from_millis(50), waiter)
            .await
            .is_err(),
        "old and successor sessions for one durable agent must share one canonical gate"
    );
    drop(first);

    tokio::time::timeout(
        Duration::from_secs(1),
        gate.acquire_for_runtime(Some("a_shared"), &SessionId("s_successor".into())),
    )
    .await
    .expect("successor proceeds once old owner releases canonical lease");
}

#[tokio::test]
async fn cancellable_acquire_unblocks_when_token_fires() {
    let gate = RuntimeReviveGate::default();
    let key = LifecycleKey::Agent(AgentId("a_cancel_wait".into()));
    let _holder = gate.acquire_key(&key).await;

    let cancel = CancellationToken::new();
    let waiter_gate = gate.clone();
    let waiter_key = key.clone();
    let waiter_cancel = cancel.clone();
    let waiter = tokio::spawn(async move {
        waiter_gate
            .acquire_cancellable(&waiter_key, &waiter_cancel)
            .await
    });

    tokio::task::yield_now().await;
    cancel.cancel();

    let result = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("cancelled waiter must not hang")
        .expect("waiter join");
    assert!(result.is_none());
}

#[tokio::test]
async fn cancel_active_fires_registered_attempt_token_across_lease_release() {
    let gate = RuntimeReviveGate::default();
    let key = LifecycleKey::Agent(AgentId("a_two_phase".into()));

    // Phase 1: arm attempt token under lease, then release lease for slow spawn.
    let attempt_cancel = {
        let lease = gate.acquire_key(&key).await;
        lease.arm_attempt_cancel()
    };
    assert!(!attempt_cancel.is_cancelled());

    // Operator stop acquires lease while Phase 2 runs outside the lease and cancels active attempt.
    {
        let stop_lease = gate.acquire_key(&key).await;
        assert!(stop_lease.cancel_active());
    }
    assert!(
        attempt_cancel.is_cancelled(),
        "operator stop must cancel the in-flight attempt token even after Phase 1 released lease"
    );
}

#[tokio::test]
async fn spawn_slot_holders_tracks_owner_and_queued_waiter() {
    let gate = RuntimeReviveGate::default();
    let session = SessionId("s_spawn_holders".into());
    let key = LifecycleKey::for_runtime(Some("a_spawn_holders"), &session);
    let cancel = CancellationToken::new();

    assert_eq!(
        gate.spawn_slot_holders(Some("a_spawn_holders"), &session),
        0
    );
    let first = gate
        .acquire_spawn(&key, &cancel)
        .await
        .expect("initial spawn slot acquisition");
    assert_eq!(
        gate.spawn_slot_holders(Some("a_spawn_holders"), &session),
        1
    );

    let waiter_gate = gate.clone();
    let waiter_key = key.clone();
    let waiter_cancel = cancel.clone();
    let waiter = tokio::spawn(async move {
        let _guard = waiter_gate
            .acquire_spawn(&waiter_key, &waiter_cancel)
            .await
            .expect("queued spawn slot acquisition");
    });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if gate.spawn_slot_holders(Some("a_spawn_holders"), &session) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued waiter registered on spawn slot");
    assert!(!waiter.is_finished());

    drop(first);
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("queued waiter released after owner drop")
        .expect("waiter join");
    assert_eq!(
        gate.spawn_slot_holders(Some("a_spawn_holders"), &session),
        0
    );
}
