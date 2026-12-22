use libsql::params;
use nexus_contracts::ids::{MessageId, SessionId};
use nexus_store::repos::{
    inbox::{DeadLetterFilter, DELIVERY_TIMEOUT_TTL_MS, DELIVERY_WAITING_ERROR_CODE},
    Inbox,
};
use nexus_store::Store;

async fn migrated() -> Store {
    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    store
}

#[tokio::test]
async fn deferred_waiting_message_never_dead_lettered_by_delivery_timeout_and_delivers_past_ttl(
) {
    let store = migrated().await;
    let recipient = SessionId("s_t1856_agy".into());
    let old_ts = 1_000_i64;
    let past_ttl_ts = old_ts + DELIVERY_TIMEOUT_TTL_MS + 60_000;
    let metadata = serde_json::json!({
        "busEnvelope": {
            "payload": "hello idle agy",
            "acceptedAt": old_ts,
            "ttlMs": DELIVERY_TIMEOUT_TTL_MS,
        }
    })
    .to_string();
    let provenance = serde_json::json!({
        "from": "alpha",
        "kind": "agent",
        "locality": "local",
    })
    .to_string();
    store
        .conn
        .execute(
            "INSERT INTO messages (message_id, from_name, kind, body, provenance, project, created_at, metadata_json)
             VALUES ('m_t1856_wait', 'alpha', 'dm', 'hello idle agy', ?1, 'p', ?2, ?3)",
            params![provenance, old_ts, metadata],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, state)
             VALUES ('if_t1856_wait', 'm_t1856_wait', ?1, 'notified')",
            params![recipient.0.clone()],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'injecting', attempt_count = 1 WHERE in_flight_id = 'if_t1856_wait'",
            (),
        )
        .await
        .unwrap();

    let inbox = Inbox::new(&store);
    let msg_id = MessageId("m_t1856_wait".into());
    let reason = "composer input ownership is unavailable";
    assert_eq!(
        inbox
            .restore_deferred_pre_entry_with_reason(&msg_id, &recipient, Some(reason))
            .await
            .unwrap(),
        1
    );

    let mut rows = store
        .conn
        .query(
            "SELECT state, attempt_count, error_code, error_reason FROM in_flight WHERE in_flight_id = 'if_t1856_wait'",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "notified");
    assert_eq!(row.get::<i64>(1).unwrap(), 0);
    assert_eq!(row.get::<String>(2).unwrap(), DELIVERY_WAITING_ERROR_CODE);
    assert_eq!(row.get::<String>(3).unwrap(), reason);
    drop(rows);

    // Delivery timeout sweep past TTL must NOT dead-letter the waiting message.
    let mutation = inbox
        .dead_letter_expired_deliveries(past_ttl_ts, 1_000)
        .await
        .unwrap();
    assert_eq!(mutation.count, 0);
    assert!(inbox
        .dead_letters(DeadLetterFilter::default())
        .await
        .unwrap()
        .is_empty());

    // Message remains visible in pending_for and can still be claimed and delivered past TTL.
    let queued = inbox.pending_for(&recipient, "p", 10).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].1.id, msg_id);

    assert_eq!(
        inbox
            .mark_batch_injecting(std::slice::from_ref(&msg_id), &recipient)
            .await
            .unwrap(),
        1
    );
    assert_eq!(inbox.mark_delivered(&msg_id, &recipient).await.unwrap(), 1);
    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code, error_reason FROM in_flight WHERE in_flight_id = 'if_t1856_wait'",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "delivered");
    assert!(row.get::<Option<String>>(1).unwrap().is_none());
    assert!(row.get::<Option<String>>(2).unwrap().is_none());
}
