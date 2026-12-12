#[tokio::test]
async fn t1293_agent_consumer_keeps_opaque_envelope_until_harness_acceptance() {
    use nexus_store::repos::DeliveryObligations;

    let store = split_store().await;
    seed_agent_runtime(&store, "a_ben", "ben", "s_ben").await;
    seed_agent_runtime(&store, "a_erin", "erin", "s_erin").await;
    let identity = identity_with_agents(&[("ben", "s_ben", "a_ben"), ("erin", "s_erin", "a_erin")]);
    let (bus, realtime) = build(store.clone(), identity);
    let sender = caller_with_agent("erin", "s_erin", "a_erin");
    let envelope = serde_json::json!({
        "payload": "aGVsbG8=", "ttlMs": 60_000, "headers": {"priority":"normal", "app": ["雪"]},
        "contentType":"text/plain", "idempotencyKey":"same-send"
    });
    let target = AgentId("a_ben".into());
    let admission = agent::send(&bus, &sender, target.clone(), &envelope)
        .await
        .unwrap();
    let retry = agent::send(&bus, &sender, target, &envelope).await.unwrap();
    assert_eq!(admission.message_id, retry.message_id);
    assert_eq!(realtime.enqueue_count(), 1);
    let inbox = Inbox::new(&store);
    let session = SessionId("s_ben".into());
    let pending = inbox
        .pending_timed_for(&session, PROJECT, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].timing,
        nexus_contracts::DeliveryTiming::YieldTurn
    );
    assert_eq!(pending[0].message.body, "hello");
    let repo = DeliveryObligations::new(&store);
    let obligations = repo.pending().await.unwrap();
    assert_eq!(obligations.len(), 1);
    let capsule: serde_json::Value = serde_json::from_str(&obligations[0].payload_json).unwrap();
    assert_eq!(capsule["busEnvelope"], envelope);
    inbox.mark_notified(&session).await.unwrap();
    assert_eq!(
        inbox
            .mark_injecting(&admission.message_id, &session)
            .await
            .unwrap(),
        1
    );
    assert_eq!(repo.pending().await.unwrap()[0].state, "injecting");
    let deadline = pending[0].message.created_at + 60_000;
    assert_eq!(
        inbox
            .dead_letter_expired_deliveries(deadline - 1, 1000)
            .await
            .unwrap()
            .count,
        0
    );
    let expired = inbox
        .dead_letter_expired_deliveries(deadline, 1000)
        .await
        .unwrap();
    assert_eq!(expired.count, 1);
    assert_eq!(
        inbox
            .mark_delivered(&admission.message_id, &session)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        inbox
            .requeue_dead_letters(nexus_store::repos::inbox::DeadLetterSelector::InFlightId(
                expired.in_flight_ids[0].clone()
            ))
            .await
            .unwrap()
            .count,
        1
    );
    let retried = repo.pending().await.unwrap();
    let capsule: serde_json::Value = serde_json::from_str(&retried[0].payload_json).unwrap();
    assert_eq!(capsule["busEnvelope"]["payload"], envelope["payload"]);
    assert!(capsule["busEnvelope"]["acceptedAt"].is_i64());

    // Deduplication must survive a new sender session and a discarded transport projection.
    store
        .conn
        .execute("UPDATE messages SET idempotency_key=NULL", ())
        .await
        .unwrap();
    let retry = agent::send(&bus, &sender, AgentId("a_ben".into()), &envelope)
        .await
        .unwrap();
    assert_eq!(retry.message_id, admission.message_id);
    assert_eq!(realtime.enqueue_count(), 1);
}

#[tokio::test]
async fn t1293_agent_legacy_send_cannot_set_the_admission_clock() {
    let store = split_store().await;
    seed_agent_runtime(&store, "a_ben", "ben", "s_ben").await;
    seed_agent_runtime(&store, "a_erin", "erin", "s_erin").await;
    let identity = identity_with_agents(&[("ben", "s_ben", "a_ben"), ("erin", "s_erin", "a_erin")]);
    let (bus, _) = build(store.clone(), identity);
    let sender = caller_with_agent("erin", "s_erin", "a_erin");
    let request = |ttl| SendRequest {
        to: SendTarget::dm_agent(AgentId("a_ben".into()), None),
        body: "hello".into(),
        summary: None,
        mention: vec![],
        metadata: Some(
            [(
                "busEnvelope".into(),
                serde_json::json!({
                    "payload": "aGVsbG8=", "ttlMs": ttl, "acceptedAt": 1
                }),
            )]
            .into_iter()
            .collect(),
        ),
        idempotency_key: Some(format!("legacy-{ttl}")),
        auto_reply: false,
    };
    let ack = bus.send(&sender, request(60_000_i64)).await.unwrap();
    let rows = nexus_store::repos::DeliveryObligations::new(&store)
        .pending()
        .await
        .unwrap();
    let capsule: serde_json::Value = serde_json::from_str(&rows[0].payload_json).unwrap();
    assert!(capsule["busEnvelope"].get("acceptedAt").is_none());
    assert_eq!(capsule["busEnvelope"]["ttlMs"], 60_000);
    let inbox = Inbox::new(&store);
    let session = SessionId("s_ben".into());
    inbox.mark_notified(&session).await.unwrap();
    assert_eq!(
        inbox
            .mark_injecting(&ack.message_id, &session)
            .await
            .unwrap(),
        1
    );
    assert!(bus.send(&sender, request(i64::MAX)).await.is_err());
}

#[tokio::test]
async fn t1293_agent_legacy_dlq_respects_discard_retention_and_purge_scope() {
    use nexus_store::repos::inbox::{DeadLetterFilter, DeadLetterSelector};
    let store = split_store().await;
    seed_agent_runtime(&store, "a_ben", "ben", "s_ben").await;
    seed_agent_runtime(&store, "a_erin", "erin", "s_erin").await;
    let identity = identity_with_agents(&[("ben", "s_ben", "a_ben"), ("erin", "s_erin", "a_erin")]);
    let (bus, _) = build(store.clone(), identity);
    let sender = caller_with_agent("erin", "s_erin", "a_erin");
    let inbox = Inbox::new(&store);
    for i in 0..4 {
        let envelope = serde_json::json!({"payload":"aGVsbG8=", "ttlMs":60_000,
            "idempotencyKey":format!("dlq-{i}")});
        agent::send(&bus, &sender, AgentId("a_ben".into()), &envelope)
            .await
            .unwrap();
    }
    let expired = inbox
        .dead_letter_expired_deliveries(nexus_common::now() + 120_000, 1000)
        .await
        .unwrap();
    assert_eq!(expired.count, 4);
    let rows = inbox
        .dead_letters(DeadLetterFilter::default())
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    let select = |i: usize| DeadLetterSelector::InFlightId(rows[i].in_flight_id.clone());
    let db = store.identity_conn();
    // Simulate a consumer discard, then an expired entry before the next retention sweep.
    db.execute(
        "DELETE FROM bus_dead WHERE message_id=?1",
        libsql::params![rows[0].message_id.0.clone()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE bus_dead SET expired=1 WHERE message_id=?1",
        libsql::params![rows[1].message_id.0.clone()],
    )
    .await
    .unwrap();
    store
        .conn
        .execute(
            "UPDATE in_flight SET failed_at=1 WHERE in_flight_id=?1",
            libsql::params![rows[1].in_flight_id.clone()],
        )
        .await
        .unwrap();
    assert_eq!(
        inbox.requeue_dead_letters(select(0)).await.unwrap().count,
        0
    );
    assert_eq!(
        inbox.requeue_dead_letters(select(1)).await.unwrap().count,
        0
    );
    assert_eq!(inbox.purge_dead_letters(select(2)).await.unwrap().count, 1);
    let mut remaining = db
        .query("SELECT message_id FROM bus_dead WHERE expired>1", ())
        .await
        .unwrap();
    assert_eq!(
        remaining
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        rows[3].message_id.0
    );
    assert!(remaining.next().await.unwrap().is_none());
    drop(remaining);
    let retry = inbox
        .requeue_dead_letters(DeadLetterSelector::Filter(DeadLetterFilter::default()))
        .await
        .unwrap();
    assert_eq!(retry.in_flight_ids, vec![rows[3].in_flight_id.clone()]);
}

#[tokio::test]
async fn t1293_agent_binary_is_not_lossy_text_or_terminal_input() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let store = split_store().await;
    seed_agent_runtime(&store, "a_ben", "ben", "s_ben").await;
    seed_agent_runtime(&store, "a_erin", "erin", "s_erin").await;
    let (bus, realtime) = build(
        store.clone(),
        identity_with_agents(&[("ben", "s_ben", "a_ben"), ("erin", "s_erin", "a_erin")]),
    );
    let sender = caller_with_agent("erin", "s_erin", "a_erin");
    let target = AgentId("a_ben".into());
    let inbox = Inbox::new(&store);
    for bytes in [b"\xff".as_slice(), b"\x1b[31m", b"\0", b""] {
        let payload = STANDARD.encode(bytes);
        let envelope = serde_json::json!({"payload":payload, "headers":{"priority":"urgent"}});
        let ack = agent::send(&bus, &sender, target.clone(), &envelope)
            .await
            .unwrap();
        let pending = inbox
            .pending_timed_for(&SessionId("s_ben".into()), PROJECT, 10)
            .await
            .unwrap();
        let row = pending
            .iter()
            .find(|item| item.message.id == ack.message_id)
            .unwrap();
        assert_eq!(row.message.body, format!("base64:{payload}"));
        assert_eq!(row.timing, nexus_contracts::DeliveryTiming::Interrupt);
    }
    assert!(
        agent::send(&bus, &sender, target, &serde_json::json!({"payload":"%%%"}))
            .await
            .is_err()
    );
    assert_eq!(realtime.enqueue_count(), 4);
}
