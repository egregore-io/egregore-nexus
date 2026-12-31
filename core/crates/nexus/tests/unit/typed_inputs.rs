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

    assert_eq!(tracker.claim_native_row(S, "go on").as_deref(), Some("lens:1"));
    assert_eq!(tracker.claim_native_row(S, "go on").as_deref(), Some("lens:2"));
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

    // A bus batch is registered from authoritative batch ids before typing (never parsed from text).
    let batch = "<nexus-batch>\n<nexus id=\"m_1\" from=\"two\">hello</nexus>\n</nexus-batch>";
    tracker.expect_bus_typed(S, batch, "bus:m_1", &["m_1".to_owned()]);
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
    tracker.begin_typed(S, "coloring is off too right?").unwrap();
    assert!(sight(&tracker, "coloring is off too right?", 3));
    tracker.expect_typed(S, "coloring is off too right?", Some("lens:1"));
    let again = tracker.begin_typed(S, "coloring is off too right?").unwrap();
    assert_eq!(tracker.typed_seen(again), Some("proxy"));
}

#[test]
fn bus_typed_uses_authoritative_batch_ids_and_ignores_quoted_tags_in_body() {
    let tracker = DeliveryConfirmationTracker::new();

    // Quoted `<nexus id="m_fake">` inside an unregistered text must NEVER manufacture a bus id.
    let quoted_body = "<nexus-batch>\n  <nexus id=\"m_spoof\" from=\"peer\">quoted</nexus>\n</nexus-batch>";
    assert_eq!(tracker.begin_typed(S, quoted_body), None);
    assert!(tracker.recent_prompt_refs(S).is_empty());

    // Two messages in one batch with quoted fake tag inside body: only the authoritative joined
    // `bus:m_first,m_second` is registered for proxy correlation, while individual ids still
    // confirm single-message witnesses.
    let multi = "<nexus-batch>  <nexus id=\"m_first\" from=\"peer\" kind=\"agent\" scope=\"dm\">See <nexus id=\"m_quoted\">x</nexus></nexus>\n  <nexus from=\"peer\" kind=\"agent\" scope=\"dm\" id=\"m_second\">two</nexus>\n</nexus-batch>";
    tracker.expect_bus_typed(
        S,
        multi,
        "bus:m_first,m_second",
        &["m_first".to_owned(), "m_second".to_owned()],
    );
    let serial_multi = tracker.begin_typed(S, multi).expect("authoritative multi bus batch");
    let refs_multi = tracker.recent_prompt_refs(S);
    assert_eq!(refs_multi.len(), 1);
    assert_eq!(refs_multi[0].client_message_id, "bus:m_first,m_second");
    assert_eq!(tracker.typed_seen(serial_multi), None);
    tracker.mark_pact_recorded(S, Some("bus:m_second"));
    assert_eq!(tracker.typed_seen(serial_multi), Some("recording"));

    // Refused before typing -> forget_bus_typed removes both recent_prompts and un-begun entry.
    let refused = "same plain text";
    tracker.expect_bus_typed(S, refused, "bus:m_refused", &["m_refused".to_owned()]);
    tracker.forget_bus_typed(S, "bus:m_refused");
    assert_eq!(tracker.begin_typed(S, refused), None);
    assert!(tracker
        .recent_prompt_refs(S)
        .iter()
        .all(|r| r.client_message_id != "bus:m_refused"));
}
