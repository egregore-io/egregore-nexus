use super::*;
use std::future::Future;

#[path = "app_server_model_reporting.rs"]
mod model_reporting_tests;

impl CodexTurnTracker {
    pub(crate) fn new_owner(&self, thread: Option<String>) -> Self {
        self.new_owner_with_reporting(thread, None)
    }
}

#[tokio::test]
async fn closed_turn_without_input_receipt_releases_waiter_without_claiming_delivery() {
    for close_before_wait in [false, true] {
        let tracker = CodexTurnTracker::default();
        tracker.observe_active_turn("thread", "old");
        if close_before_wait {
            tracker.complete("thread", "old");
        }
        let mut receipt = std::pin::pin!(tracker.wait_for_accepted_user_input_echo(
            "thread",
            "old",
            "not recorded",
            Duration::from_secs(600),
        ));
        if !close_before_wait {
            std::future::poll_fn(|cx| {
                assert!(receipt.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            tracker.complete("thread", "old");
        }
        tracker.observe_active_turn("thread", "new");
        let result = tokio::time::timeout(Duration::from_millis(100), receipt)
            .await
            .expect("a terminal turn cannot consume new input; do not retain the waiter for600s");
        assert!(result.is_err(), "closing a turn is not an input receipt");
        assert_eq!(tracker.active_turn_id("thread").as_deref(), Some("new"));
    }
}

#[tokio::test]
async fn input_receipt_before_terminal_remains_successful() {
    let tracker = CodexTurnTracker::default();
    tracker.observe_accepted_user_input_echo("thread", "turn", "recorded");
    tracker.complete("thread", "turn");
    assert!(
        tracker
            .wait_for_accepted_user_input_echo(
                "thread",
                "turn",
                "recorded",
                Duration::from_millis(100),
            )
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn early_reader_terminal_does_not_discard_a_still_unprojected_input_receipt() {
    let tracker = CodexTurnTracker::default();
    let mut receipt = Box::pin(tracker.wait_for_accepted_user_input_echo(
        "thread",
        "turn",
        "recorded",
        Duration::from_secs(1),
    ));
    assert!(futures::poll!(&mut receipt).is_pending());
    tracker.ingest_native(&note("thread", "turn", "turn/completed"));
    assert!(
        futures::poll!(&mut receipt).is_pending(),
        "reader activity is not projected receipt ordering"
    );
    tracker.observe_accepted_user_input_echo("thread", "turn", "recorded");
    tracker.settle_completion("thread", "turn");
    receipt.await.unwrap();
}

impl CodexTurnTracker {
    pub(crate) fn live_completion_waiter_count(&self, thread_id: &str, turn_id: &str) -> usize {
        self.lock(thread_id)
            .waiters
            .get(&(thread_id.to_owned(), turn_id.to_owned()))
            .map_or(0, |waiters| {
                waiters.iter().filter(|waiter| !waiter.is_closed()).count()
            })
    }
}

#[test]
fn observation_requires_positive_idle_evidence_and_stable_owner_facts() {
    use nexus_contracts::TurnState;
    let root = CodexTurnTracker::default();
    let owner = root.new_owner(Some("thread".into()));
    assert!(owner.publish_owner("thread"));
    let unknown = owner.observe_turn("thread");
    assert_eq!(unknown.state, TurnState::Unknown);
    assert_eq!(unknown, owner.observe_turn("thread"));
    owner.ingest_native(&note("thread", "turn", "turn/started"));
    let open = owner.observe_turn("thread");
    assert_eq!(open.state, TurnState::NativeOpen);
    assert_ne!(unknown.stamp, open.stamp);
    assert_eq!(open, owner.observe_turn("thread"));
    owner.ingest_native(&note("thread", "turn", "turn/completed"));
    assert_eq!(owner.observe_turn("thread").state, TurnState::VerifiedIdle);
    owner.clear_active_turn("thread");
    assert_eq!(owner.observe_turn("thread").state, TurnState::Unknown);
    owner.revoke_owner();
    assert_eq!(owner.observe_turn("thread").state, TurnState::Unavailable);
    let replacement = root.new_owner(Some("thread".into()));
    assert!(replacement.publish_owner("thread"));
    assert_ne!(
        unknown.stamp.unwrap().owner,
        replacement.observe_turn("thread").stamp.unwrap().owner
    );
}

#[test]
fn idle_setup_seed_cannot_overwrite_newer_native_evidence() {
    use nexus_contracts::TurnState;
    for newer_open in [false, true] {
        let owner = CodexTurnTracker::default().new_owner(Some("thread".into()));
        let before = owner.native_revision();
        if newer_open {
            owner.ingest_native(&note("thread", "new", "turn/started"));
        }
        owner.seed_idle("thread", before);
        assert!(owner.publish_owner("thread"));
        assert_eq!(
            owner.observe_turn("thread").state,
            if newer_open {
                TurnState::NativeOpen
            } else {
                TurnState::VerifiedIdle
            }
        );
        let snapshot = owner.observe_turn("thread");
        owner.record_turn_start_acceptance("thread", "new");
        assert_eq!(owner.observe_turn("thread").state, TurnState::NativeOpen);
        if newer_open {
            assert_eq!(snapshot, owner.observe_turn("thread"));
        }
        owner.ingest_native(&note("thread", "old", "turn/completed"));
        assert_eq!(owner.observe_turn("thread").state, TurnState::NativeOpen);
    }
}

#[test]
fn provisional_idle_summaries_remain_bounded_and_dropped_evidence_is_unknown() {
    let owner = CodexTurnTracker::default().new_owner(None);
    for index in 0..RECENT_COMPLETIONS_LIMIT * 2 {
        owner.ingest_native(&note(&format!("thread-{index}"), "done", "turn/completed"));
    }
    assert!(owner.lock("").idle_threads.len() <= RECENT_COMPLETIONS_LIMIT);
    assert!(owner.publish_owner("thread-0"));
    assert_eq!(
        owner.observe_turn("thread-0").state,
        nexus_contracts::TurnState::Unknown
    );
}

fn note(thread: &str, turn: &str, method: &str) -> Notification {
    Notification {
        id: None,
        method: method.into(),
        params: serde_json::json!({"threadId": thread, "turnId": turn}),
    }
}

#[test]
fn provisional_summary_overflow_cannot_publish_an_unobserved_idle_binding() {
    let owner = CodexTurnTracker::default().new_owner(None);
    for n in 0..=RECENT_COMPLETIONS_LIMIT {
        owner.ingest_native(&note(&format!("thread-{n}"), "active", "turn/started"));
    }
    assert!(!owner.publish_owner(&format!("thread-{RECENT_COMPLETIONS_LIMIT}")));
}

#[tokio::test]
async fn revoked_owner_settles_its_receipt_and_echo_without_touching_replacement() {
    let root = CodexTurnTracker::default();
    let old = root.new_owner(None);
    assert!(old.publish_owner("thread"));
    let old_echo = old.queue_accepted_user_input_echo("thread", "same text".into());
    old.record_accepted_user_input_echo_for_queued(&old_echo, "same-turn");
    let mut old_wait =
        Box::pin(old.wait_for_completion("thread", "same-turn", Duration::from_secs(3)));
    assert!(futures::poll!(&mut old_wait).is_pending());
    old.revoke_owner();
    let new = root.new_owner(None);
    assert!(new.publish_owner("thread"));
    let new_echo = new.queue_accepted_user_input_echo("thread", "same text".into());
    new.record_accepted_user_input_echo_for_queued(&new_echo, "same-turn");
    let mut new_wait =
        Box::pin(new.wait_for_completion("thread", "same-turn", Duration::from_secs(3)));
    assert!(futures::poll!(&mut new_wait).is_pending());
    assert!(old.take_accepted_user_input_echo("thread", "same-turn", "same text"));
    old.settle_completion("thread", "same-turn");
    old_wait.await.unwrap();
    assert!(futures::poll!(&mut new_wait).is_pending());
    assert!(new.take_accepted_user_input_echo("thread", "same-turn", "same text"));
    new.settle_completion("thread", "same-turn");
    new_wait.await.unwrap();
}

#[test]
fn provisional_owner_selects_actual_thread_and_never_publishes_other_notes() {
    let root = CodexTurnTracker::default();
    let owner = root.new_owner(None);
    owner.ingest_native(&note("unrelated", "foreign", "turn/started"));
    owner.ingest_native(&note("chosen", "native", "turn/started"));
    assert_eq!(root.active_turn_id("chosen"), None);
    assert!(owner.publish_owner("chosen"));
    assert_eq!(root.active_turn_id("chosen").as_deref(), Some("native"));
    assert_eq!(owner.active_turn_id("unrelated"), None);
    owner.ingest_native(&note("unrelated", "foreign-again", "turn/started"));
    assert_eq!(owner.active_turn_id("unrelated"), None);
}

#[test]
fn same_thread_owner_views_are_isolated_and_root_ambiguity_fails_closed() {
    let root = CodexTurnTracker::default();
    let old = root.new_owner(Some("thread".into()));
    assert!(old.publish_owner("thread"));
    old.ingest_native(&note("thread", "old", "turn/started"));
    let new = root.new_owner(Some("thread".into()));
    assert!(new.publish_owner("thread"));
    new.ingest_native(&note("thread", "new", "turn/started"));
    assert_eq!(root.active_turn_id("thread"), None);
    assert_eq!(old.active_turn_id("thread").as_deref(), Some("old"));
    assert_eq!(new.active_turn_id("thread").as_deref(), Some("new"));
    old.revoke_owner();
    old.ingest_native(&note("thread", "new", "turn/completed"));
    old.settle_completion("thread", "new");
    assert_eq!(root.active_turn_id("thread").as_deref(), Some("new"));
    assert!(!new
        .lock("thread")
        .completed
        .contains_key(&("thread".into(), "new".into())));
}

#[test]
fn revoked_namespaces_live_only_as_long_as_captured_views() {
    let root = CodexTurnTracker::default();
    for _ in 0..256 {
        let owner = root.new_owner(None);
        let retained = owner.clone();
        owner.revoke_owner();
        drop(owner);
        assert_eq!(root.inner.lock().unwrap().owners.len(), 1);
        drop(retained);
        assert!(root.inner.lock().unwrap().owners.is_empty());
    }
}

#[test]
fn late_start_responses_cannot_revive_either_of_two_native_terminals() {
    let tracker = CodexTurnTracker::default();
    tracker.observe_active_turn("thread", "t1");
    tracker.observe_terminal_turn("thread", "t1");
    tracker.observe_active_turn("thread", "t2");
    tracker.observe_terminal_turn("thread", "t2");
    tracker.record_turn_start_acceptance("thread", "t1");
    assert_eq!(tracker.active_turn_id("thread"), None);
    tracker.record_turn_start_acceptance("thread", "t2");
    assert_eq!(tracker.active_turn_id("thread"), None);
}

#[test]
fn old_projection_settlement_cannot_replace_newer_native_terminal() {
    let tracker = CodexTurnTracker::default();
    tracker.observe_terminal_turn("thread", "t1");
    tracker.observe_active_turn("thread", "t2");
    tracker.observe_terminal_turn("thread", "t2");
    tracker.complete("thread", "t1");
    tracker.record_turn_start_acceptance("thread", "t2");
    assert_eq!(tracker.active_turn_id("thread"), None);
}

#[tokio::test]
async fn codex_rollout_offset_fence_isolates_repeat_ping_and_normalizes_crlf() {
    let dir = std::env::temp_dir().join(format!("nexus-codex-unit-t549-{}", std::process::id()));
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout = sessions.join("rollout-fake-thread.jsonl");
    std::fs::write(
        &rollout,
        format!(
            "{}\n{}\n",
            serde_json::json!({"type":"session_meta","payload":{"id":"fake-thread"}}),
            serde_json::json!({"type":"event_msg","payload":{"type":"user_message","message":"ping\nline2"}}),
        ),
    )
    .unwrap();
    let meta = std::fs::symlink_metadata(&rollout).unwrap();
    let before_offset = meta.len();
    let file_id = crate::app_server::bridge::rollout_file_identity(&meta);
    let tracker = CodexTurnTracker::default();
    tracker.set_rollout_source("fake-thread", Some(sessions), Some(rollout.clone()));

    let queued = tracker.queue_accepted_user_input_echo("fake-thread", "ping\r\nline2".into());
    tracker.record_accepted_user_input_echo_for_queued(&queued, "t1");

    // Pre-existing rollout row before snapshot must never confirm the new submission.
    assert!(tracker
        .take_rollout_user_message("fake-thread", "ping\nline2", before_offset, Some(&file_id))
        .is_empty());

    // A row written strictly after snapshot confirms exact normalized text even with CRLF -> LF.
    let confirmed = tracker.take_rollout_user_message(
        "fake-thread",
        "ping\nline2",
        before_offset + 64,
        Some(&file_id),
    );
    assert_eq!(
        confirmed,
        vec![(Some("t1".to_string()), "ping\r\nline2".to_string())]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn codex_rollout_rotation_rejects_copied_old_coarse_same_second_and_replays() {
    use nexus_common::input_receipt::{parse_rfc3339_timestamp, InputReceiptKind, RowTimestamp};
    use nexus_common::time::format_rfc3339_ns;

    let dir = std::env::temp_dir().join(format!("nexus-codex-unit-r1-{}", std::process::id()));
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout = sessions.join("rollout-fake-thread.jsonl");
    std::fs::write(
        &rollout,
        serde_json::json!({"type":"session_meta","payload":{"id":"fake-thread"}}).to_string()
            + "\n",
    )
    .unwrap();
    let tracker = CodexTurnTracker::default();
    tracker.set_rollout_source("fake-thread", Some(sessions), Some(rollout.clone()));

    let q1 = tracker.queue_accepted_user_input_echo("fake-thread", "ping".into());
    tracker.record_accepted_user_input_echo_for_queued(&q1, "t1");
    let after_reg_ns = nexus_common::time::now_ns();
    let older_ts_raw = format_rfc3339_ns(after_reg_ns - 5_000_000_000);
    let older_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-old".into()),
        text: "ping".into(),
        raw_timestamp: Some(older_ts_raw.clone()),
        timestamp: parse_rfc3339_timestamp(&older_ts_raw),
        end_offset: 256,
        file_id: Some("rotated-file".into()),
        turn_id: None,
        thread_id: None,
    };
    assert!(tracker
        .take_rollout_user_message_row("fake-thread", &older_row)
        .is_empty());

    // Coarse whole-second same-second timestamp on a rotated file must fail closed.
    let same_sec = after_reg_ns.div_euclid(1_000_000_000);
    let coarse_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-coarse".into()),
        text: "ping".into(),
        raw_timestamp: Some(format_rfc3339_ns(same_sec * 1_000_000_000)),
        timestamp: Some(RowTimestamp::from_unix_ns(same_sec * 1_000_000_000, false)),
        end_offset: 320,
        file_id: Some("rotated-file".into()),
        turn_id: None,
        thread_id: None,
    };
    assert!(tracker
        .take_rollout_user_message_row("fake-thread", &coarse_row)
        .is_empty());

    // Missing timestamp on rotated file must fail closed.
    let no_ts_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-no-ts".into()),
        text: "ping".into(),
        raw_timestamp: None,
        timestamp: None,
        end_offset: 384,
        file_id: Some("rotated-file".into()),
        turn_id: None,
        thread_id: None,
    };
    assert!(tracker
        .take_rollout_user_message_row("fake-thread", &no_ts_row)
        .is_empty());

    // Fresh post-registration subsecond timestamp on rotated file confirms once.
    let fresh_ns = after_reg_ns + 50_000;
    let fresh_raw = format_rfc3339_ns(fresh_ns);
    let fresh_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-fresh-1".into()),
        text: "ping".into(),
        raw_timestamp: Some(fresh_raw.clone()),
        timestamp: parse_rfc3339_timestamp(&fresh_raw),
        end_offset: 448,
        file_id: Some("rotated-file".into()),
        turn_id: None,
        thread_id: None,
    };
    assert_eq!(
        tracker.take_rollout_user_message_row("fake-thread", &fresh_row),
        vec![(
            Some("t1".into()),
            InputReceiptKind::exact_prompt(),
            "ping".into()
        )]
    );

    // Registering another identical pending input and replaying the same row even in a third
    // rotated file must fail the persistent single-consumption fence.
    let q2 = tracker.queue_accepted_user_input_echo("fake-thread", "ping".into());
    tracker.record_accepted_user_input_echo_for_queued(&q2, "t2");
    let replayed = crate::app_server::turn_completion::RolloutUserMessageRow {
        end_offset: 128,
        file_id: Some("rotated-file-2".into()),
        ..fresh_row
    };
    assert!(tracker
        .take_rollout_user_message_row("fake-thread", &replayed)
        .is_empty());

    // A genuinely new second row confirms the second pending input.
    let fresh_ns_2 = nexus_common::time::now_ns() + 50_000;
    let fresh_raw_2 = format_rfc3339_ns(fresh_ns_2);
    let fresh_row_2 = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-fresh-2".into()),
        text: "ping".into(),
        raw_timestamp: Some(fresh_raw_2.clone()),
        timestamp: parse_rfc3339_timestamp(&fresh_raw_2),
        end_offset: 256,
        file_id: Some("rotated-file-2".into()),
        turn_id: None,
        thread_id: None,
    };
    assert_eq!(
        tracker.take_rollout_user_message_row("fake-thread", &fresh_row_2),
        vec![(
            Some("t2".into()),
            InputReceiptKind::exact_prompt(),
            "ping".into()
        )]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn codex_exact_prompt_rejects_quoted_nexus_with_edited_body_while_bus_matches_id() {
    let tracker = CodexTurnTracker::default();
    let quoted = "<nexus id=\"m_example\">ORIGINAL</nexus>".to_string();
    let q_exact = tracker.queue_accepted_user_input_echo("t-r2", quoted.clone());
    tracker.record_accepted_user_input_echo_for_queued(&q_exact, "turn-exact");
    assert!(tracker
        .take_accepted_user_input_echoes(
            "t-r2",
            "turn-exact",
            "<nexus id=\"m_example\">CHANGED</nexus>",
        )
        .is_empty());
    assert_eq!(
        tracker.take_accepted_user_input_echoes("t-r2", "turn-exact", &quoted),
        vec![quoted.clone()]
    );

    let q_bus = tracker.queue_bus_accepted_user_input_echo("t-r2", quoted.clone());
    tracker.record_accepted_user_input_echo_for_queued(&q_bus, "turn-bus");
    assert_eq!(
        tracker.take_accepted_user_input_echoes(
            "t-r2",
            "turn-bus",
            "<nexus id=\"m_example\">CHANGED</nexus>",
        ),
        vec![quoted]
    );
}

#[test]
fn codex_exact_prompt_preserves_leading_and_trailing_spaces() {
    let tracker = CodexTurnTracker::default();
    let padded = "  keep spaces  \n".to_string();
    let q = tracker.queue_accepted_user_input_echo("t-r3", padded.clone());
    tracker.record_accepted_user_input_echo_for_queued(&q, "turn-r3");
    assert!(tracker
        .take_accepted_user_input_echoes("t-r3", "turn-r3", "keep spaces")
        .is_empty());
    assert_eq!(
        tracker.take_accepted_user_input_echoes("t-r3", "turn-r3", "  keep spaces  \r\n"),
        vec![padded]
    );
}

#[test]
fn codex_same_inode_rejects_stale_copy_and_accepts_fresh_or_timeless_append() {
    use nexus_common::input_receipt::{parse_rfc3339_timestamp, InputReceiptKind, RowTimestamp};
    use nexus_common::time::format_rfc3339_ns;

    let dir = std::env::temp_dir().join(format!(
        "nexus-codex-unit-r1-same-inode-{}",
        std::process::id()
    ));
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout = sessions.join("rollout-same-thread.jsonl");
    std::fs::write(
        &rollout,
        serde_json::json!({"type":"session_meta","payload":{"id":"same-thread"}}).to_string()
            + "\n",
    )
    .unwrap();
    let meta = std::fs::symlink_metadata(&rollout).unwrap();
    let before_offset = meta.len();
    let same_fid = crate::app_server::bridge::rollout_file_identity(&meta);

    let (tracker, same_sec, after_reg_ns) = loop {
        let tracker = CodexTurnTracker::default();
        tracker.set_rollout_source("same-thread", Some(sessions.clone()), Some(rollout.clone()));
        let before_sec = nexus_common::time::now_ns().div_euclid(1_000_000_000);
        let q1 = tracker.queue_accepted_user_input_echo("same-thread", "same-ping".into());
        tracker.record_accepted_user_input_echo_for_queued(&q1, "t1");
        let after_ns = nexus_common::time::now_ns();
        if before_sec == after_ns.div_euclid(1_000_000_000) {
            break (tracker, before_sec, after_ns);
        }
    };

    // Same-inode append past EOF with explicitly older sub-second timestamp must be rejected.
    let older_raw = format_rfc3339_ns(after_reg_ns - 5_000_000_000);
    let stale_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-same-old".into()),
        text: "same-ping".into(),
        raw_timestamp: Some(older_raw.clone()),
        timestamp: parse_rfc3339_timestamp(&older_raw),
        end_offset: before_offset + 64,
        file_id: Some(same_fid.clone()),
        turn_id: None,
        thread_id: None,
    };
    assert!(tracker
        .take_rollout_user_message_row("same-thread", &stale_row)
        .is_empty());

    // Same-inode append past EOF with strictly older coarse second must be rejected.
    let prev_sec = same_sec - 1;
    let prev_coarse_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-same-prev-coarse".into()),
        text: "same-ping".into(),
        raw_timestamp: Some(format_rfc3339_ns(prev_sec * 1_000_000_000)),
        timestamp: Some(RowTimestamp::from_unix_ns(prev_sec * 1_000_000_000, false)),
        end_offset: before_offset + 96,
        file_id: Some(same_fid.clone()),
        turn_id: None,
        thread_id: None,
    };
    assert!(tracker
        .take_rollout_user_message_row("same-thread", &prev_coarse_row)
        .is_empty());

    // Same-inode append past EOF with coarse same-second timestamp confirms t1.
    let coarse_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-same-coarse".into()),
        text: "same-ping".into(),
        raw_timestamp: Some(format_rfc3339_ns(same_sec * 1_000_000_000)),
        timestamp: Some(RowTimestamp::from_unix_ns(same_sec * 1_000_000_000, false)),
        end_offset: before_offset + 128,
        file_id: Some(same_fid.clone()),
        turn_id: None,
        thread_id: None,
    };
    assert_eq!(
        tracker.take_rollout_user_message_row("same-thread", &coarse_row),
        vec![(
            Some("t1".into()),
            InputReceiptKind::exact_prompt(),
            "same-ping".into()
        )]
    );

    // Same-inode fresh post-registration sub-second append confirms t2.
    let q2 = tracker.queue_accepted_user_input_echo("same-thread", "same-fresh".into());
    tracker.record_accepted_user_input_echo_for_queued(&q2, "t2");
    let fresh_raw = format_rfc3339_ns(nexus_common::time::now_ns() + 50_000);
    let fresh_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-same-fresh".into()),
        text: "same-fresh".into(),
        raw_timestamp: Some(fresh_raw.clone()),
        timestamp: parse_rfc3339_timestamp(&fresh_raw),
        end_offset: before_offset + 192,
        file_id: Some(same_fid.clone()),
        turn_id: None,
        thread_id: None,
    };
    assert_eq!(
        tracker.take_rollout_user_message_row("same-thread", &fresh_row),
        vec![(
            Some("t2".into()),
            InputReceiptKind::exact_prompt(),
            "same-fresh".into()
        )]
    );

    // Same-inode timestamp-less append strictly past EOF confirms t3.
    let q3 = tracker.queue_accepted_user_input_echo("same-thread", "same-timeless".into());
    tracker.record_accepted_user_input_echo_for_queued(&q3, "t3");
    let timeless_row = crate::app_server::turn_completion::RolloutUserMessageRow {
        id: Some("msg-same-timeless".into()),
        text: "same-timeless".into(),
        raw_timestamp: None,
        timestamp: None,
        end_offset: before_offset + 256,
        file_id: Some(same_fid),
        turn_id: None,
        thread_id: None,
    };
    assert_eq!(
        tracker.take_rollout_user_message_row("same-thread", &timeless_row),
        vec![(
            Some("t3".into()),
            InputReceiptKind::exact_prompt(),
            "same-timeless".into()
        )]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rollout_user_message_row_parses_idle_and_busy_steer_shapes() {
    use crate::app_server::forwarder::rollout_user_message_row;

    // Idle `turn/start` legacy `user_message` shape.
    let idle_line = serde_json::json!({
        "timestamp": "2026-11-26T15:40:56.860Z",
        "type": "event_msg",
        "payload": {
            "type": "user_message",
            "message": "idle start prompt",
            "thread_id": "thread-idle",
            "turn_id": "turn-idle"
        }
    })
    .to_string();
    let idle_row = rollout_user_message_row(idle_line.as_bytes(), 120, Some("fid-1".into()))
        .expect("idle user_message parses");
    assert_eq!(idle_row.text, "idle start prompt");
    assert_eq!(idle_row.turn_id.as_deref(), Some("turn-idle"));
    assert_eq!(idle_row.thread_id.as_deref(), Some("thread-idle"));
    assert_eq!(
        idle_row.raw_timestamp.as_deref(),
        Some("2026-11-26T15:40:56.860Z")
    );

    // Busy `turn/steer` `item_completed` + `UserMessage` shape (matches real Codex rollout).
    let steer_body = "<nexus-batch dms=\"1\" thread=\"0\" total=\"1\" receiver=\"s_test\">\n  <nexus from=\"quartz\" kind=\"agent\" scope=\"dm\" id=\"m_t1062\">hello</nexus>\n</nexus-batch>";
    let steer_line = serde_json::json!({
        "timestamp": "2026-11-26T15:41:43.348Z",
        "ordinal": 70,
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "01a21884-50a6-72f3-a83e-fa6289d95554",
            "turn_id": "01a21884-5176-7a03-9244-7f5ee13ec66a",
            "item": {
                "type": "UserMessage",
                "id": "01a21885-1034-7622-a5f4-3833ed0c2e74",
                "content": [
                    {
                        "type": "text",
                        "text": steer_body,
                        "text_elements": []
                    }
                ]
            },
            "started_at_ms": 1795707703347_u64,
            "completed_at_ms": 1795707703348_u64
        }
    })
    .to_string();
    let steer_row = rollout_user_message_row(steer_line.as_bytes(), 400, Some("fid-1".into()))
        .expect("busy item_completed UserMessage parses");
    assert_eq!(steer_row.text, steer_body);
    assert_eq!(
        steer_row.id.as_deref(),
        Some("01a21885-1034-7622-a5f4-3833ed0c2e74")
    );
    assert_eq!(
        steer_row.turn_id.as_deref(),
        Some("01a21884-5176-7a03-9244-7f5ee13ec66a")
    );
    assert_eq!(
        steer_row.thread_id.as_deref(),
        Some("01a21884-50a6-72f3-a83e-fa6289d95554")
    );

    // Lowercase `userMessage` and `input_text` content parts also parse cleanly.
    let input_text_line = serde_json::json!({
        "timestamp": "2026-11-26T15:41:44.000Z",
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "threadId": "thread-camel",
            "turnId": "turn-camel",
            "item": {
                "type": "userMessage",
                "id": "um-camel",
                "content": [{"type": "input_text", "text": "camel input"}]
            }
        }
    })
    .to_string();
    let input_text_row =
        rollout_user_message_row(input_text_line.as_bytes(), 500, Some("fid-1".into()))
            .expect("camelCase userMessage + input_text parses");
    assert_eq!(input_text_row.text, "camel input");
    assert_eq!(input_text_row.turn_id.as_deref(), Some("turn-camel"));
    assert_eq!(input_text_row.thread_id.as_deref(), Some("thread-camel"));

    // Negative controls: non-UserMessage items, empty content, and non-event_msg rows are ignored.
    for bad in [
        serde_json::json!({
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": "t",
                "turn_id": "u",
                "item": {"type": "AgentMessage", "id": "am1", "text": "ignored"}
            }
        }),
        serde_json::json!({
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": "t",
                "turn_id": "u",
                "item": {"type": "Reasoning", "id": "r1", "text": "ignored"}
            }
        }),
        serde_json::json!({
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": "t",
                "turn_id": "u",
                "item": {"type": "UserMessage", "id": "u1", "content": []}
            }
        }),
        serde_json::json!({
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": "t",
                "turn_id": "u",
                "item": {"type": "UserMessage", "id": "u2", "content": [{"type": "text", "text": ""}]}
            }
        }),
        serde_json::json!({
            "type": "response_item",
            "payload": {
                "type": "item_completed",
                "item": {"type": "UserMessage", "id": "u3", "content": [{"type": "text", "text": "ignored"}]}
            }
        }),
    ] {
        let raw = bad.to_string();
        assert_eq!(
            rollout_user_message_row(raw.as_bytes(), 600, Some("fid-1".into())),
            None,
            "unexpectedly matched negative row: {raw}"
        );
    }
}

#[tokio::test]
async fn take_rollout_user_message_row_enforces_ids_and_duplicate_turn_safety() {
    use crate::app_server::forwarder::rollout_user_message_row;
    use nexus_common::input_receipt::InputReceiptKind;
    use nexus_common::time::format_rfc3339_ns;

    let tracker = CodexTurnTracker::default();
    let thread_id = "thread-t1062";
    let dir = std::env::temp_dir().join(format!("nexus-codex-unit-t1062-{}", std::process::id()));
    let sessions = dir.join("codex-home").join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let rollout = sessions.join("rollout-thread-t1062.jsonl");
    std::fs::write(
        &rollout,
        serde_json::json!({"type": "session_meta", "payload": {"id": thread_id}}).to_string()
            + "\n",
    )
    .unwrap();
    let meta = std::fs::symlink_metadata(&rollout).unwrap();
    let before_offset = meta.len();
    let file_id = crate::app_server::bridge::rollout_file_identity(&meta);
    tracker.set_rollout_source(thread_id, Some(sessions), Some(rollout));

    // Register two identical-text prompts on t1 and t2 to test cross-turn and duplicate safety.
    let q1 = tracker.queue_accepted_user_input_echo(thread_id, "same-prompt".into());
    tracker.record_accepted_user_input_echo_for_queued(&q1, "t1");
    let q2 = tracker.queue_accepted_user_input_echo(thread_id, "same-prompt".into());
    tracker.record_accepted_user_input_echo_for_queued(&q2, "t2");

    let ts_ns = nexus_common::time::now_ns() + 50_000;
    let ts_raw = format_rfc3339_ns(ts_ns);

    // 1. Legacy `user_message` confirms t1.
    let idle_line = serde_json::json!({
        "timestamp": ts_raw,
        "type": "event_msg",
        "payload": {"type": "user_message", "message": "same-prompt"}
    })
    .to_string();
    let idle_row =
        rollout_user_message_row(idle_line.as_bytes(), before_offset + 64, Some(file_id.clone()))
            .unwrap();
    assert_eq!(
        tracker.take_rollout_user_message_row(thread_id, &idle_row),
        vec![(
            Some("t1".into()),
            InputReceiptKind::exact_prompt(),
            "same-prompt".into()
        )]
    );

    // 2. If Codex also writes `item_completed UserMessage` for `t1`, it must NOT settle `t2`.
    let same_turn_item_line = serde_json::json!({
        "timestamp": format_rfc3339_ns(ts_ns + 1_000),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": thread_id,
            "turn_id": "t1",
            "item": {
                "type": "UserMessage",
                "id": "um-t1",
                "content": [{"type": "text", "text": "same-prompt"}]
            }
        }
    })
    .to_string();
    let same_turn_item_row = rollout_user_message_row(
        same_turn_item_line.as_bytes(),
        before_offset + 128,
        Some(file_id.clone()),
    )
    .unwrap();
    assert!(
        tracker
            .take_rollout_user_message_row(thread_id, &same_turn_item_row)
            .is_empty(),
        "t1 item_completed must never consume pending t2"
    );

    // 3. Mismatched thread_id fails closed even when text and turn_id match t2.
    let wrong_thread_line = serde_json::json!({
        "timestamp": format_rfc3339_ns(ts_ns + 2_000),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": "foreign-thread",
            "turn_id": "t2",
            "item": {
                "type": "UserMessage",
                "id": "um-foreign",
                "content": [{"type": "text", "text": "same-prompt"}]
            }
        }
    })
    .to_string();
    let wrong_thread_row = rollout_user_message_row(
        wrong_thread_line.as_bytes(),
        before_offset + 192,
        Some(file_id.clone()),
    )
    .unwrap();
    assert!(tracker
        .take_rollout_user_message_row(thread_id, &wrong_thread_row)
        .is_empty());

    // 4. Matching thread_id + turn_id settles t2 cleanly.
    let t2_line = serde_json::json!({
        "timestamp": format_rfc3339_ns(ts_ns + 3_000),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": thread_id,
            "turn_id": "t2",
            "item": {
                "type": "UserMessage",
                "id": "um-t2",
                "content": [{"type": "text", "text": "same-prompt"}]
            }
        }
    })
    .to_string();
    let t2_row = rollout_user_message_row(
        t2_line.as_bytes(),
        before_offset + 256,
        Some(file_id.clone()),
    )
    .unwrap();
    assert_eq!(
        tracker.take_rollout_user_message_row(thread_id, &t2_row),
        vec![(
            Some("t2".into()),
            InputReceiptKind::exact_prompt(),
            "same-prompt".into()
        )]
    );

    // 5. Unbound queue (e.g. turn/steer before RPC returns turn_id): explicit-turn rows defer
    // delivery and accepted_event credit until binding reconciles the RPC-returned turn_id.
    let bus_dm = "<nexus id=\"m_unbound\">steer dm</nexus>".to_string();
    let bus_kind = InputReceiptKind::bus_from_envelope(&bus_dm);
    let q_bus = tracker.queue_bus_accepted_user_input_echo(thread_id, bus_dm.clone());
    let bus_line = serde_json::json!({
        "timestamp": format_rfc3339_ns(nexus_common::time::now_ns() + 50_000),
        "type": "event_msg",
        "payload": {
            "type": "item_completed",
            "thread_id": thread_id,
            "turn_id": "t2",
            "item": {
                "type": "UserMessage",
                "id": "um-bus",
                "content": [{"type": "text", "text": bus_dm}]
            }
        }
    })
    .to_string();
    let bus_row =
        rollout_user_message_row(bus_line.as_bytes(), before_offset + 320, Some(file_id)).unwrap();
    assert!(
        tracker
            .take_rollout_user_message_row(thread_id, &bus_row)
            .is_empty(),
        "pre-response explicit-turn row must wait for turn_id reconciliation before crediting"
    );
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_bus, "t2")
            .await
    );
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            thread_id,
            "t2",
            &bus_kind,
            &bus_dm,
            Duration::from_millis(50),
        )
        .await
        .expect("bus steer receipt settles immediately once reconciled to matching t2");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pre_response_explicit_turn_rollout_reconciles_before_crediting_or_emitting_accepted_event()
{
    use crate::app_server::forwarder::rollout_user_message_row;
    use async_trait::async_trait;
    use nexus_common::time::format_rfc3339_ns;
    use nexus_contracts::ids::SessionId;

    #[derive(Default)]
    struct TestSink(tokio::sync::Mutex<Vec<WsEvent>>);

    #[async_trait]
    impl EventSink for TestSink {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().await.push(event);
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "nexus-t1062-r1-{}-{}",
        std::process::id(),
        nexus_common::time::now_ns()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let rollout_path = dir.join("rollout.jsonl");
    std::fs::write(&rollout_path, "{\"type\":\"session_meta\"}\n").unwrap();
    let meta = std::fs::symlink_metadata(&rollout_path).unwrap();
    let before_offset = meta.len();
    let file_id = crate::app_server::bridge::rollout_file_identity(&meta);

    let tracker = CodexTurnTracker::default();
    let thread_id = "thr-t1062-r1";
    tracker.set_rollout_source(thread_id, None, Some(rollout_path.clone()));

    let make_event = |label: &str| WsEvent::AgentUpdate {
        session_id: SessionId("s-t1062-r1".into()),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({ "text": label }),
    };
    let make_item_row = |turn_id: &str, id: &str, text: &str, offset: u64, delta_ns: i128| {
        let line = serde_json::json!({
            "timestamp": format_rfc3339_ns(nexus_common::time::now_ns() + delta_ns),
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "thread_id": thread_id,
                "turn_id": turn_id,
                "item": {
                    "type": "UserMessage",
                    "id": id,
                    "content": [{"type": "text", "text": text}]
                }
            }
        })
        .to_string();
        rollout_user_message_row(line.as_bytes(), offset, Some(file_id.clone())).unwrap()
    };

    // 1. Pre-response wrong-turn negative control: explicit `t-other` row arrives while
    // pending is unbound, then RPC returns `t1`. Must NOT credit `t1` and must NOT consume
    // `accepted_event`; later `t1` row must still emit `accepted_event` and confirm `t1`.
    let sink_neg = Arc::new(TestSink::default());
    let text_neg = "shared-prompt-neg".to_string();
    let kind_neg = InputReceiptKind::exact_prompt();
    tracker.queue_accepted_event_on_native_user_input_with_kind(
        thread_id,
        sink_neg.clone(),
        make_event("neg-accepted"),
        &kind_neg,
        &text_neg,
    );
    let q_neg = tracker.queue_accepted_user_input_echo_with_kind(
        thread_id,
        text_neg.clone(),
        kind_neg.clone(),
    );
    let wrong_turn_row = make_item_row("t-other", "um-neg-wrong", &text_neg, before_offset + 64, 50_000);
    assert!(
        tracker
            .take_rollout_user_message_row(thread_id, &wrong_turn_row)
            .is_empty(),
        "unbound explicit-turn row must not immediately emit or credit"
    );
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_neg, "t1")
            .await
    );
    assert!(
        sink_neg.0.lock().await.is_empty(),
        "mismatched pre-response turn must not emit/consume accepted_event"
    );
    assert!(
        tracker
            .wait_for_accepted_user_input_echo_with_kind(
                thread_id,
                "t1",
                &kind_neg,
                &text_neg,
                Duration::from_millis(40),
            )
            .await
            .is_err(),
        "mismatched pre-response turn must leave t1 unconfirmed"
    );

    // Real `t1` row arrives after binding -> confirms `t1` and still emits queued `accepted_event`.
    let right_turn_row = make_item_row("t1", "um-neg-right", &text_neg, before_offset + 128, 60_000);
    assert_eq!(
        tracker.take_rollout_user_message_row(thread_id, &right_turn_row),
        vec![(Some("t1".into()), kind_neg.clone(), text_neg.clone())]
    );
    assert!(
        tracker
            .emit_native_user_input_accepted_event_with_kind(thread_id, "t1", &kind_neg, &text_neg)
            .await
    );
    assert_eq!(sink_neg.0.lock().await.len(), 1);
    tracker.observe_accepted_user_input_echo_with_kind(thread_id, "t1", &kind_neg, &text_neg);
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            thread_id,
            "t1",
            &kind_neg,
            &text_neg,
            Duration::from_millis(40),
        )
        .await
        .expect("matching t1 row settles delivery after wrong-turn mismatch");

    // 2. Pre-response matching-turn positive control (even after an earlier wrong-turn row):
    // binding to `t2` reconciles the retained `t2` row, emits `accepted_event`, and confirms `t2`.
    let sink_pos = Arc::new(TestSink::default());
    let text_pos = "<nexus id=\"m_pre_match\">matched pre-response</nexus>".to_string();
    let kind_pos = InputReceiptKind::bus_from_envelope(&text_pos);
    tracker.queue_accepted_event_on_native_user_input_with_kind(
        thread_id,
        sink_pos.clone(),
        make_event("pos-accepted"),
        &kind_pos,
        &text_pos,
    );
    let q_pos = tracker.queue_accepted_user_input_echo_with_kind(
        thread_id,
        text_pos.clone(),
        kind_pos.clone(),
    );
    let pre_wrong = make_item_row("t-stale", "um-pos-stale", &text_pos, before_offset + 192, 70_000);
    let pre_match = make_item_row("t2", "um-pos-match", &text_pos, before_offset + 256, 80_000);
    assert!(tracker.take_rollout_user_message_row(thread_id, &pre_wrong).is_empty());
    assert!(tracker.take_rollout_user_message_row(thread_id, &pre_match).is_empty());
    assert!(sink_pos.0.lock().await.is_empty());
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_pos, "t2")
            .await
    );
    assert_eq!(
        sink_pos.0.lock().await.len(),
        1,
        "reconciling matching pre-response row must emit deferred accepted_event"
    );
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            thread_id,
            "t2",
            &kind_pos,
            &text_pos,
            Duration::from_millis(40),
        )
        .await
        .expect("matching pre-response row must credit t2 on bind");

    // 3. Single pre-response exact-prompt row cannot double-confirm two unbound prompts.
    let dup_text = "dup-exact-prompt".to_string();
    let tracker_dup = CodexTurnTracker::default();
    tracker_dup.set_rollout_source(thread_id, None, Some(rollout_path.clone()));
    let d1 = tracker_dup.queue_accepted_user_input_echo(thread_id, dup_text.clone());
    let d2 = tracker_dup.queue_accepted_user_input_echo(thread_id, dup_text.clone());
    let d_row = make_item_row("t-dup", "um-dup-row", &dup_text, before_offset + 384, 95_000);
    assert!(tracker_dup.take_rollout_user_message_row(thread_id, &d_row).is_empty());
    assert!(tracker_dup.bind_accepted_user_input_echo_for_queued(&d1, "t-dup").await);
    // After d1 binds and fences `um-dup-row`, d2 bound to `t-dup` stays unconfirmed (`has_pending_rollout_receipt` remains true).
    assert!(tracker_dup.bind_accepted_user_input_echo_for_queued(&d2, "t-dup").await);
    assert!(
        tracker_dup.has_pending_rollout_receipt(thread_id),
        "second unbound prompt must not reuse a row already fenced by the first reconciled prompt"
    );

    // 4. Legacy `user_message` (no turn_id) pre-response control preserved without double-emitting.
    let sink_legacy = Arc::new(TestSink::default());
    let text_legacy = "legacy-pre-response".to_string();
    let kind_legacy = InputReceiptKind::exact_prompt();
    tracker.queue_accepted_event_on_native_user_input_with_kind(
        thread_id,
        sink_legacy.clone(),
        make_event("legacy-accepted"),
        &kind_legacy,
        &text_legacy,
    );
    let q_legacy = tracker.queue_accepted_user_input_echo_with_kind(
        thread_id,
        text_legacy.clone(),
        kind_legacy.clone(),
    );
    let legacy_line = serde_json::json!({
        "timestamp": format_rfc3339_ns(nexus_common::time::now_ns() + 100_000),
        "type": "event_msg",
        "payload": {
            "type": "user_message",
            "message": text_legacy
        }
    })
    .to_string();
    let legacy_row =
        rollout_user_message_row(legacy_line.as_bytes(), before_offset + 448, Some(file_id))
            .unwrap();
    assert_eq!(
        tracker.take_rollout_user_message_row(thread_id, &legacy_row),
        vec![(None, kind_legacy.clone(), text_legacy.clone())]
    );
    assert!(
        tracker
            .emit_native_user_input_accepted_event_with_kind(
                thread_id,
                "",
                &kind_legacy,
                &text_legacy
            )
            .await
    );
    assert_eq!(sink_legacy.0.lock().await.len(), 1);
    assert!(
        tracker
            .bind_accepted_user_input_echo_for_queued(&q_legacy, "t-legacy")
            .await
    );
    assert_eq!(
        sink_legacy.0.lock().await.len(),
        1,
        "legacy pre-confirmed row must not double-emit accepted_event on bind"
    );
    tracker
        .wait_for_accepted_user_input_echo_with_kind(
            thread_id,
            "t-legacy",
            &kind_legacy,
            &text_legacy,
            Duration::from_millis(40),
        )
        .await
        .expect("legacy user_message pre-response confirmation stays intact");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn error_turn_status_change_and_cold_reload_notifications_clear_active_turn_id() {
    use nexus_contracts::TurnState;

    // 1. thread/status/changed -> systemError (e.g. Bravo's cyber_policy turn) clears active_turn_id
    //    and prevents a late turn/start acceptance from resurrecting the dead turn.
    let owner = CodexTurnTracker::default().new_owner(Some("thread".into()));
    assert!(owner.publish_owner("thread"));
    owner.ingest_native(&note("thread", "turn-cyber", "turn/started"));
    assert_eq!(owner.active_turn_id("thread").as_deref(), Some("turn-cyber"));
    owner.ingest_native(&Notification {
        id: None,
        method: "thread/status/changed".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "status": { "type": "systemError" }
        }),
    });
    assert_eq!(
        owner.active_turn_id("thread"),
        None,
        "thread/status/changed(systemError) must clear active_turn_id"
    );
    owner.record_turn_start_acceptance("thread", "turn-cyber");
    assert_eq!(
        owner.active_turn_id("thread"),
        None,
        "late turn/start acceptance must not revive a turn ended by systemError"
    );

    // 2. thread/status/changed -> idle clears active_turn_id and proves VerifiedIdle.
    owner.ingest_native(&note("thread", "turn-idle", "turn/started"));
    owner.ingest_native(&Notification {
        id: None,
        method: "thread/status/changed".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "status": { "type": "idle" }
        }),
    });
    assert_eq!(owner.active_turn_id("thread"), None);
    assert_eq!(owner.observe_turn("thread").state, TurnState::VerifiedIdle);

    // 3. thread/archived, thread/closed, and thread/status/changed(notLoaded) (cold reload)
    //    must each clear active_turn_id.
    for (idx, notif) in [
        Notification {
            id: None,
            method: "thread/archived".into(),
            params: serde_json::json!({ "threadId": "thread" }),
        },
        Notification {
            id: None,
            method: "thread/closed".into(),
            params: serde_json::json!({ "threadId": "thread" }),
        },
        Notification {
            id: None,
            method: "thread/status/changed".into(),
            params: serde_json::json!({
                "threadId": "thread",
                "status": { "type": "notLoaded" }
            }),
        },
    ]
    .into_iter()
    .enumerate()
    {
        let turn_id = format!("turn-reload-{idx}");
        owner.ingest_native(&note("thread", &turn_id, "turn/started"));
        assert_eq!(owner.active_turn_id("thread").as_deref(), Some(turn_id.as_str()));
        owner.ingest_native(&notif);
        assert_eq!(
            owner.active_turn_id("thread"),
            None,
            "{} must clear active_turn_id on cold reload",
            notif.method
        );
        owner.record_turn_start_acceptance("thread", &turn_id);
        assert_eq!(owner.active_turn_id("thread"), None);
    }

    // 4. Terminal error (willRetry=false) with missing/empty turnId clears active_turn_id,
    //    while retrying error (willRetry=true) keeps it active.
    owner.ingest_native(&note("thread", "turn-err-empty", "turn/started"));
    owner.ingest_native(&Notification {
        id: None,
        method: "error".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "turnId": "",
            "willRetry": true,
            "error": { "message": "transient retry" }
        }),
    });
    assert_eq!(
        owner.active_turn_id("thread").as_deref(),
        Some("turn-err-empty"),
        "willRetry=true error must keep active_turn_id"
    );
    owner.ingest_native(&Notification {
        id: None,
        method: "error".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "turnId": "",
            "willRetry": false,
            "error": { "message": "cyber_policy" }
        }),
    });
    assert_eq!(
        owner.active_turn_id("thread"),
        None,
        "terminal error without turnId must clear active_turn_id"
    );

    // 5. Legacy codex/event/task_complete (including error turns) and codex/event/turn_aborted
    //    must clear active_turn_id.
    owner.ingest_native(&note("thread", "turn-legacy-err", "turn/started"));
    owner.ingest_native(&Notification {
        id: None,
        method: "codex/event/task_complete".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "turn_id": "turn-legacy-err",
            "error": { "message": "cyber_policy" }
        }),
    });
    assert_eq!(
        owner.active_turn_id("thread"),
        None,
        "codex/event/task_complete with error must clear active_turn_id"
    );

    owner.ingest_native(&note("thread", "turn-aborted-1", "turn/started"));
    owner.ingest_native(&Notification {
        id: None,
        method: "codex/event/turn_aborted".into(),
        params: serde_json::json!({
            "threadId": "thread",
            "turn_id": "turn-aborted-1",
            "reason": "interrupted"
        }),
    });
    assert_eq!(owner.active_turn_id("thread"), None);

    // 6. Positive control: a late turn/completed for an OLD explicit turnId must NOT clear a
    //    newer active turn.
    owner.ingest_native(&note("thread", "turn-newer", "turn/started"));
    owner.ingest_native(&note("thread", "turn-older", "turn/completed"));
    assert_eq!(
        owner.active_turn_id("thread").as_deref(),
        Some("turn-newer"),
        "late terminal for an older turnId must not clear a newer active turn"
    );
}

#[test]
fn rollout_millisecond_append_requires_exact_native_binding_and_new_bytes() {
    use nexus_common::input_receipt::parse_rfc3339_timestamp;
    let raw = "2026-12-31T09:34:02.593Z";
    let ts = parse_rfc3339_timestamp(raw).unwrap();
    for (before_response, wrong_first) in [(false, false), (true, false), (true, true)] {
        let tracker = CodexTurnTracker::default();
        let queued = tracker.queue_accepted_user_input_echo("thread", "followup".into());
        {
            let mut inner = tracker.lock("thread");
            let pending = inner
                .accepted_user_input_echo_queue
                .get_mut("thread")
                .unwrap()
                .front_mut()
                .unwrap();
            pending.registered_at_ns = ts.unix_ns + 875_000;
            pending.rollout_file_id = Some("file".into());
            pending.rollout_after_offset = 100;
        }
        let row = RolloutUserMessageRow {
            id: None,
            text: "followup".into(),
            raw_timestamp: Some(raw.into()),
            timestamp: Some(ts),
            end_offset: 200,
            file_id: Some("file".into()),
            turn_id: Some("turn".into()),
            thread_id: Some("thread".into()),
        };
        if !before_response {
            assert!(tracker.record_accepted_user_input_echo_for_queued(&queued, "turn"));
        }
        for case in [
            "old",
            "precise",
            "rotation",
            "offset",
            "thread",
            "turn",
            "text",
            "anonymous",
        ] {
            let mut bad = row.clone();
            match case {
                "old" | "precise" => {
                    let stamp = if case == "old" {
                        "2026-12-31T09:34:02.592Z"
                    } else {
                        "2026-12-31T09:34:02.593000Z"
                    };
                    bad.raw_timestamp = Some(stamp.into());
                    bad.timestamp = parse_rfc3339_timestamp(stamp);
                }
                "rotation" => bad.file_id = Some("other".into()),
                "offset" => bad.end_offset = 100,
                "thread" => bad.thread_id = Some("other".into()),
                "turn" => bad.turn_id = None,
                "text" => bad.text = "another".into(),
                "anonymous" => bad.thread_id = None,
                _ => unreachable!(),
            }
            assert!(
                tracker
                    .take_rollout_user_message_row("thread", &bad)
                    .is_empty(),
                "{case}"
            );
        }
        if before_response {
            let inner = tracker.lock("thread");
            assert!(inner.accepted_user_input_echo_queue["thread"][0]
                .preconfirmed_turn_rows
                .is_empty());
        }
        // A pre-response row for another turn can wait for binding but
        // must never credit the turn that the server actually returns.
        if before_response && !wrong_first {
            assert!(tracker
                .take_rollout_user_message_row("thread", &row)
                .is_empty());
            assert!(tracker
                .bind_queued_user_input_echo_inner(&queued, "turn")
                .unwrap()
                .is_some());
            assert!(tracker
                .take_rollout_user_message_row("thread", &row)
                .is_empty());
            continue;
        }
        let mut other = row.clone();
        other.turn_id = Some("other".into());
        other.id = Some("different-turn".into());
        assert!(tracker
            .take_rollout_user_message_row("thread", &other)
            .is_empty());
        if before_response {
            assert!(tracker
                .bind_queued_user_input_echo_inner(&queued, "turn")
                .unwrap()
                .is_none());
        }
        assert_eq!(
            tracker.take_rollout_user_message_row("thread", &row).len(),
            1
        );
        assert!(tracker
            .take_rollout_user_message_row("thread", &row)
            .is_empty());
    }
}
