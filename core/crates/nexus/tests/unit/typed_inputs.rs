use super::super::{DeliveryConfirmationSource, DeliveryConfirmationTracker};
use super::*;

const S: &str = "s_typed";

fn sight(tracker: &DeliveryConfirmationTracker, text: &str, index: u64) -> bool {
    tracker.sight_typed(S, &fingerprint(text).unwrap(), Some(index))
}

#[test]
fn the_same_words_sent_twice_stay_two_messages() {
    let tracker = DeliveryConfirmationTracker::new();
    tracker.expect_typed(S, "go on", Some("lens:1"));
    tracker.expect_typed(S, "go on", Some("lens:2"));
    let first = tracker.begin_typed(S, "go on").unwrap();
    let second = tracker.begin_typed(S, "go on").unwrap();
    assert_ne!(first, second);

    assert!(sight(&tracker, "go on", 7));
    // The harness repeats its last input with every request of that turn.
    assert!(!sight(&tracker, "go on", 7));
    assert_eq!(tracker.typed_seen(first), Some("proxy"));
    assert_eq!(tracker.typed_seen(second), None);
    assert!(sight(&tracker, "go on", 9));
    assert_eq!(tracker.typed_seen(second), Some("proxy"));

    assert_eq!(
        tracker.claim_native_row(S, "go on").as_deref(),
        Some("lens:1")
    );
    assert_eq!(
        tracker.claim_native_row(S, "go on").as_deref(),
        Some("lens:2")
    );
    assert_eq!(tracker.claim_native_row(S, "go on"), None);
}

#[test]
fn every_sign_counts_for_the_message_it_names() {
    let tracker = DeliveryConfirmationTracker::new();
    for id in ["lens:file", "lens:recording", "lens:none"] {
        tracker.expect_typed(S, id, Some(id));
    }
    let serials = ["lens:file", "lens:recording", "lens:none"]
        .map(|text| tracker.begin_typed(S, text).unwrap());
    tracker.mark_confirmed_once(S, Some("lens:file"), DeliveryConfirmationSource::Transcript);
    tracker.mark_pact_recorded(S, Some("lens:recording"));
    assert_eq!(
        serials.map(|serial| tracker.typed_seen(serial)),
        [Some("transcript"), Some("recording"), None]
    );

    // A bus batch names its messages itself; the recording knows them as `bus:<id>`.
    let batch = "<nexus-batch>\n<nexus id=\"m_1\" from=\"two\">hello</nexus>\n</nexus-batch>";
    let typed = tracker.begin_typed(S, batch).unwrap();
    assert_eq!(tracker.typed_seen(typed), None);
    tracker.mark_pact_recorded(S, Some("bus:m_1"));
    assert_eq!(tracker.typed_seen(typed), Some("recording"));
    assert_eq!(tracker.claim_native_row(S, batch), None);
}

#[test]
fn a_message_tried_again_remembers_that_the_proxy_saw_it() {
    let tracker = DeliveryConfirmationTracker::new();
    tracker.expect_typed(S, "coloring is off too right?", Some("lens:1"));
    tracker
        .begin_typed(S, "coloring is off too right?")
        .unwrap();
    assert!(sight(&tracker, "coloring is off too right?", 3));
    tracker.expect_typed(S, "coloring is off too right?", Some("lens:1"));
    let again = tracker
        .begin_typed(S, "coloring is off too right?")
        .unwrap();
    assert_eq!(tracker.typed_seen(again), Some("proxy"));
}
