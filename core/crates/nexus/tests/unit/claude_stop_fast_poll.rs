use super::*;

#[tokio::test]
async fn t937_claude_fast_stop_poll_is_bounded_wakes_and_never_infers_idle() {
    let owner = ClaudeTurnCompletion::new(Some("native".into()), None);
    let before = owner.observe_turn();
    let start = tokio::time::Instant::now();
    owner.request_fast_observation_poll();
    assert!(owner.fast_poll_active());
    assert!(
        owner
            .activity
            .lock()
            .unwrap()
            .fast_observation_until
            .unwrap()
            <= start + FAST_STOP_OBSERVATION_WINDOW + Duration::from_millis(50)
    );
    // A request before the forwarder's Notified future exists leaves a stored wake permit.
    tokio::time::timeout(
        Duration::from_millis(50),
        owner.receipt_poll_wake.notified(),
    )
    .await
    .expect("Stop wake must not be lost between polls");
    assert_eq!(
        owner.observe_turn(),
        before,
        "faster observation is not terminal authority"
    );
    owner.activity.lock().unwrap().fast_observation_until =
        Some(tokio::time::Instant::now() - Duration::from_millis(1));
    assert!(!owner.fast_poll_active());
    assert_eq!(
        owner.observe_turn(),
        before,
        "deadline expiration never invents idle"
    );
    owner.activity.lock().unwrap().valid_owner = false;
    owner.request_fast_observation_poll();
    assert!(
        !owner.fast_poll_active(),
        "retired observer cannot start another polling window"
    );
}
