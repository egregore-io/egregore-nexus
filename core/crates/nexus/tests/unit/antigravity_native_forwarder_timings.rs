use std::time::Duration;

pub(super) const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_millis(300);
pub(super) const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_millis(1_500);
pub(super) const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_millis(50);

/// T-937: the post-Stop burst survives a wake before wait registration and expires without
/// manufacturing idle. All timing is Tokio's private paused clock; no native harness is used.
#[tokio::test(start_paused = true)]
async fn t937_fast_observation_wake_is_retained_and_deadline_is_not_idle_proof() {
    let owner = super::AntigravityTurnCompletion::new(Some("conv-t937".into()), None);
    let before = owner.observe_turn();
    assert_eq!(before.state, nexus_contracts::TurnState::Unknown);
    assert!(!owner.should_poll_fast());
    owner.request_fast_observation_poll();
    assert!(owner.should_poll_fast());
    tokio::time::timeout(
        Duration::from_millis(1),
        owner.receipt_poll_wake().notified(),
    )
    .await
    .expect("Stop's wake must survive registration after the request");
    assert_eq!(owner.observe_turn(), before);
    tokio::time::advance(super::FAST_OBSERVATION_WINDOW).await;
    assert!(!owner.should_poll_fast(), "the fast burst must be bounded");
    assert_eq!(
        owner.observe_turn(),
        before,
        "deadline expiry cannot prove native idle"
    );
}

#[tokio::test(start_paused = true)]
async fn t937_fast_observation_repeated_request_extends_burst_but_invalid_owner_is_not_revived() {
    let owner = super::AntigravityTurnCompletion::new(Some("conv-t937-repeat".into()), None);
    owner.request_fast_observation_poll();
    tokio::time::advance(Duration::from_secs(1)).await;
    owner.request_fast_observation_poll();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
        owner.should_poll_fast(),
        "a later Stop gets its own bounded observation window"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!owner.should_poll_fast());
    owner.invalidate();
    let invalid = owner.observe_turn();
    owner.request_fast_observation_poll();
    assert!(!owner.should_poll_fast());
    assert_eq!(owner.observe_turn(), invalid);
    assert_eq!(invalid.state, nexus_contracts::TurnState::Unavailable);
}
