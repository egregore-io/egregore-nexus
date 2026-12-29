//! Tests for termination marks, stopped-on-purpose inbox suppression, away summary aggregation,
//! and general sender replacement keys.

use nexus_bus::broadcast_messages::is_directly_addressed;
use nexus_contracts::enums::Scope;
use nexus_contracts::send::{SendRequest, SendTarget};
use nexus_store::repos::daemon_state::{
    classify_exit_outcome, AwaySummary, DaemonState, ExitClassification, TerminationMark,
    TerminationReason,
};
use nexus_store::repos::{DeliveryObligations, NewDeliveryObligation};
use nexus_store::{DaemonStore, Store};

async fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().expect("tempdir");
    let identity_path = dir.path().join("identity.db");
    let daemon = DaemonStore::open(identity_path.to_str().expect("utf8 path"))
        .await
        .expect("open daemon store");
    (dir, daemon.compatibility_store())
}

#[tokio::test]
async fn termination_mark_round_trip_and_exit_classification() {
    let (_dir, store) = temp_store().await;
    let ds = DaemonState::new(&store);

    let stop_mark = TerminationMark {
        agent_id: Some("a_one".into()),
        session_id: "s_one".into(),
        reason: TerminationReason::Stop,
        source: "nexus".into(),
        trace_id: "tr_stop".into(),
        recorded_at: 100,
    };
    ds.record_termination_mark(&stop_mark)
        .await
        .expect("record stop mark");
    let loaded = ds
        .get_termination_mark("s_one", Some("a_one"))
        .await
        .expect("get stop mark")
        .expect("mark should exist");
    assert_eq!(loaded, stop_mark);
    assert_eq!(
        classify_exit_outcome(Some(&loaded), false),
        ExitClassification::StoppedOnPurpose
    );
    // Daemon/host shutdown is never treated as a stop on purpose.
    assert_eq!(
        classify_exit_outcome(Some(&loaded), true),
        ExitClassification::DaemonOrHostShutdown
    );

    for reason in [
        TerminationReason::Switch,
        TerminationReason::Restart,
        TerminationReason::Update,
    ] {
        let planned = TerminationMark {
            agent_id: Some("a_two".into()),
            session_id: "s_two".into(),
            reason,
            source: "nexus".into(),
            trace_id: "tr_plan".into(),
            recorded_at: 200,
        };
        assert_eq!(
            classify_exit_outcome(Some(&planned), false),
            ExitClassification::PlannedReplacement
        );
    }

    let op_exit = TerminationMark {
        agent_id: Some("a_three".into()),
        session_id: "s_three".into(),
        reason: TerminationReason::OperatorExit,
        source: "terminal".into(),
        trace_id: "tr_exit".into(),
        recorded_at: 300,
    };
    assert_eq!(
        classify_exit_outcome(Some(&op_exit), false),
        ExitClassification::StoppedOnPurpose
    );
    assert_eq!(
        classify_exit_outcome(None, false),
        ExitClassification::Crash
    );
    assert!(ds
        .clear_termination_mark("s_one", Some("a_one"), 400)
        .await
        .expect("clear mark"));
    assert!(ds
        .get_termination_mark("s_one", Some("a_one"))
        .await
        .expect("get cleared mark")
        .is_none());
}

#[tokio::test]
async fn stopped_agent_expires_pending_without_dead_letter_noise() {
    let (_dir, store) = temp_store().await;
    let obligations = DeliveryObligations::new(&store);
    obligations
        .insert_batch(&[NewDeliveryObligation {
            message_id: "m_stop_1".into(),
            recipient_agent_id: "a_stopped".into(),
            recipient_runtime_id: None,
            payload_json: "{}".into(),
            dedupe_key: "delivery:m_stop_1:a_stopped".into(),
            attempt: 0,
            state: "pending".into(),
            created_at: 10,
        }])
        .await
        .expect("insert obligation");

    let expired = obligations
        .expire_pending_for_stopped_agent("a_stopped", Some("s_stopped"))
        .await
        .expect("expire pending");
    assert_eq!(expired, 1);
    let remaining = obligations
        .pending_for_agent("a_stopped")
        .await
        .expect("list remaining");
    assert!(remaining.is_empty());
}

#[test]
fn direct_addressing_rules() {
    assert!(is_directly_addressed(Scope::Dm, None, "hello", &[]));
    assert!(is_directly_addressed(
        Scope::Thread,
        Some("worker"),
        "please look at this",
        &["@worker".into()]
    ));
    assert!(is_directly_addressed(
        Scope::Thread,
        Some("worker"),
        "hey @worker can you check?",
        &[]
    ));
    assert!(!is_directly_addressed(
        Scope::Thread,
        Some("worker"),
        "hey @workers can you check?",
        &[]
    ));
    assert!(!is_directly_addressed(
        Scope::Topic,
        Some("worker"),
        "general status update",
        &[]
    ));
}

#[tokio::test]
async fn away_summary_formats_and_controls_wake() {
    let (_dir, store) = temp_store().await;
    let ds = DaemonState::new(&store);

    let empty = ds
        .take_away_summary("a_away", 1)
        .await
        .expect("empty summary");
    assert!(empty.is_empty());
    assert!(empty.format_summary().is_none());
    assert!(!empty.should_wake_idle_turn());

    ds.record_away_other_item("a_away", Some("ops"), false, 2)
        .await
        .expect("channel item 1");
    ds.record_away_other_item("a_away", Some("build"), false, 3)
        .await
        .expect("channel item 2");
    ds.record_away_other_item("a_away", None, true, 4)
        .await
        .expect("notice item");

    let no_direct = ds.peek_away_summary("a_away").await.expect("peek");
    assert!(!no_direct.should_wake_idle_turn());
    let text = no_direct.format_summary().expect("summary text");
    assert!(text.contains("While you were away:"));
    assert!(text.contains("2 others in 2 channels"));
    assert!(text.contains("1 notice"));

    ds.record_away_direct_item("a_away", "operator", "First line\nSecond line", None, 5)
        .await
        .expect("direct item");
    let taken = ds
        .take_away_summary("a_away", 6)
        .await
        .expect("take summary");
    assert!(taken.should_wake_idle_turn());
    let text = taken.format_summary().expect("summary with direct");
    assert!(text.contains("1 message for you"));
    assert!(text.contains("operator: First line"));

    let after: AwaySummary = ds.peek_away_summary("a_away").await.expect("after clear");
    assert!(after.is_empty());
}

#[tokio::test]
async fn replace_key_replaces_older_pending_obligation() {
    let (_dir, store) = temp_store().await;
    let req = SendRequest {
        to: SendTarget::Dm {
            name: Some("worker".into()),
            agent_id: None,
        },
        summary: None,
        body: "latest update".into(),
        mention: Vec::new(),
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    }
    .with_replace_key("board-card-1");
    let json = serde_json::to_string(&req).expect("serialize");
    assert!(json.contains("replaceKey"));

    let obligations = DeliveryObligations::new(&store);
    obligations
        .insert_batch_with_replace_key(
            &[NewDeliveryObligation {
                message_id: "m_old".into(),
                recipient_agent_id: "a_target".into(),
                recipient_runtime_id: None,
                payload_json: "{}".into(),
                dedupe_key: "delivery:m_old:a_target:rk:board-card-1".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: 10,
            }],
            Some("board-card-1"),
        )
        .await
        .expect("insert old");

    // Atomic replacement in one transaction supersedes the waiting obligation.
    obligations
        .insert_batch_with_replace_key(
            &[NewDeliveryObligation {
                message_id: "m_new".into(),
                recipient_agent_id: "a_target".into(),
                recipient_runtime_id: None,
                payload_json: "{}".into(),
                dedupe_key: "delivery:m_new:a_target:rk:board-card-1".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: 20,
            }],
            Some("board-card-1"),
        )
        .await
        .expect("insert new atomically replacing old");

    let rows = obligations
        .pending_for_agent("a_target")
        .await
        .expect("list rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].message_id, "m_new");

    // Once m_new moves to injecting/delivered, a subsequent message with the SAME replaceKey
    // must NOT fail UNIQUE(dedupe_key) and must leave the injecting row intact to settle.
    store
        .identity_conn()
        .execute(
            "UPDATE delivery_obligations SET state = 'injecting' WHERE message_id = 'm_new'",
            libsql::params![],
        )
        .await
        .expect("mark m_new injecting");

    obligations
        .insert_batch_with_replace_key(
            &[NewDeliveryObligation {
                message_id: "m_third".into(),
                recipient_agent_id: "a_target".into(),
                recipient_runtime_id: None,
                payload_json: "{}".into(),
                dedupe_key: "delivery:m_third:a_target:rk:board-card-1".into(),
                attempt: 0,
                state: "pending".into(),
                created_at: 30,
            }],
            Some("board-card-1"),
        )
        .await
        .expect("third message with same replaceKey after injecting succeeds");

    // Stopping the agent expires pending m_third while preserving injecting m_new to settle.
    let expired = obligations
        .expire_pending_for_stopped_agent("a_target", None)
        .await
        .expect("expire pending only");
    assert_eq!(expired, 1);

    let remaining = obligations
        .pending_for_agent("a_target")
        .await
        .expect("rows after stop");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].message_id, "m_new");
    assert_eq!(remaining[0].state, "injecting");
}
