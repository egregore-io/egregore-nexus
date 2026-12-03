use super::*;

pub(super) const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_millis(300);
pub(super) const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_millis(1_500);
pub(super) const MODEL_QUEUE_LANE_WAIT: Duration = Duration::from_millis(300);
pub(super) const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_millis(50);

#[test]
fn claude_lifecycle_stats_rearm_delivery() {
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        session_start_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        turn_end_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        compaction_events: 1,
        ..Default::default()
    }));
    assert!(should_ring_delivery_for_stats(ClaudeForwarderStats {
        user_input_events: 1,
        ..Default::default()
    }));
    assert!(!should_ring_delivery_for_stats(ClaudeForwarderStats {
        text_events: 1,
        ..Default::default()
    }));
}

#[test]
fn claude_lifecycle_stats_select_archive_event() {
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            session_start_events: 1,
            ..Default::default()
        }),
        Some("SessionStart".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Stop".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            compaction_events: 1,
            turn_end_events: 1,
            ..Default::default()
        }),
        Some("Compact".to_string())
    );
    assert_eq!(
        archive_event_for_stats(ClaudeForwarderStats {
            user_input_events: 1,
            ..Default::default()
        }),
        None
    );
}
