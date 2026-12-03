use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::prompt_timing::{
    current, record_composer_verified, record_enter_sent, record_paste_written, PromptTiming,
    PromptTimingSnapshot, ACTIVE_PROMPT_TIMING, SLOW_PROMPT_THRESHOLD_MS, WARN_PROMPT_THRESHOLD_MS,
};

#[test]
fn milestone_deltas_and_first_write_wins_atomicity() {
    let start = Instant::now();
    let timing = PromptTiming::new_with_started_mono("cmd_1", 1_000, Some(1_120), 1_135, start);
    timing.set_target("s_1", "claude");
    // Second set_target is ignored (OnceLock first-write-wins).
    timing.set_target("s_other", "codex");

    timing.mark_paste_written_at(start + Duration::from_millis(45));
    // Subsequent paste mark does not overwrite the first.
    timing.mark_paste_written_at(start + Duration::from_millis(400));

    timing.mark_composer_verified_at(start + Duration::from_millis(70));
    timing.mark_composer_verified_at(start + Duration::from_millis(500));

    timing.mark_enter_sent_at(start + Duration::from_millis(120));
    timing.mark_enter_sent_at(start + Duration::from_millis(900));

    timing.mark_confirmed_at(start + Duration::from_millis(300));
    timing.mark_confirmed_at(start + Duration::from_millis(1_500));

    let snap = timing.snapshot_at(start + Duration::from_secs(10));
    assert_eq!(
        snap,
        PromptTimingSnapshot {
            queue_wait_ms: 120,
            claim_to_start_ms: 15,
            start_to_paste_ms: Some(45),
            paste_to_composer_ms: Some(25),
            composer_to_enter_ms: Some(50),
            enter_to_confirm_ms: Some(180),
            total_ms: 120 + 15 + 300,
        }
    );
}

#[test]
fn protocol_native_harnesses_leave_headed_steps_none() {
    let start = Instant::now();
    let timing = PromptTiming::new_with_started_mono("cmd_acp", 2_000, Some(2_020), 2_025, start);
    timing.set_target("s_acp", "codex");
    timing.mark_confirmed_at(start + Duration::from_millis(80));

    let snap = timing.snapshot();
    assert_eq!(
        snap,
        PromptTimingSnapshot {
            queue_wait_ms: 20,
            claim_to_start_ms: 5,
            start_to_paste_ms: None,
            paste_to_composer_ms: None,
            composer_to_enter_ms: None,
            enter_to_confirm_ms: None,
            total_ms: 105,
        }
    );
}

#[test]
fn slow_threshold_gating_and_single_emit_idempotence() {
    let start = Instant::now();

    // Fast prompt below SLOW_PROMPT_THRESHOLD_MS does not emit when verbose=false.
    let fast = PromptTiming::new_with_started_mono("cmd_fast", 1_000, Some(1_010), 1_015, start);
    assert!(!PromptTiming::should_log(
        SLOW_PROMPT_THRESHOLD_MS - 1,
        false
    ));
    assert!(PromptTiming::should_log(SLOW_PROMPT_THRESHOLD_MS - 1, true));
    assert!(PromptTiming::should_log(SLOW_PROMPT_THRESHOLD_MS, false));
    assert!(PromptTiming::should_log(WARN_PROMPT_THRESHOLD_MS, false));

    assert!(!fast.finish_and_log_with_verbose("submitted", false));
    assert!(fast.was_logged());
    // Even if verbose=true later, single-emit gate suppresses subsequent calls.
    assert!(!fast.finish_and_log_with_verbose("confirmed", true));

    // Verbose emits once and only once.
    let verbose =
        PromptTiming::new_with_started_mono("cmd_verbose", 1_000, Some(1_010), 1_015, start);
    assert!(verbose.finish_and_log_with_verbose("submitted", true));
    assert!(!verbose.finish_and_log_with_verbose("confirmed", true));

    // Slow prompt (queue_wait_ms >= SLOW_PROMPT_THRESHOLD_MS) emits once via finish_and_log.
    let threshold_i64 = i64::try_from(SLOW_PROMPT_THRESHOLD_MS).unwrap();
    let slow = PromptTiming::new_with_started_mono(
        "cmd_slow",
        1_000,
        Some(1_000 + threshold_i64),
        1_000 + threshold_i64,
        start,
    );
    assert!(slow.finish_and_log("confirmed"));
    assert!(!slow.finish_and_log("confirmed"));
}

#[tokio::test]
async fn task_local_helpers_record_on_active_timing_and_are_noop_outside_scope() {
    assert!(current().is_none());
    record_paste_written();
    record_composer_verified();
    record_enter_sent();

    let timing = Arc::new(PromptTiming::new("cmd_scoped", 100, Some(110), 112));
    ACTIVE_PROMPT_TIMING
        .scope(timing.clone(), async {
            assert!(current().is_some());
            record_paste_written();
            record_composer_verified();
            record_enter_sent();
        })
        .await;

    let snap = timing.snapshot();
    assert!(snap.start_to_paste_ms.is_some());
    assert!(snap.paste_to_composer_ms.is_some());
    assert!(snap.composer_to_enter_ms.is_some());
    assert!(snap.enter_to_confirm_ms.is_some());
}
