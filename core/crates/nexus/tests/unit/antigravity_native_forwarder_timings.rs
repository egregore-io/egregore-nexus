use std::time::Duration;

pub(super) const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_millis(300);
pub(super) const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_millis(1_500);
pub(super) const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_millis(50);
