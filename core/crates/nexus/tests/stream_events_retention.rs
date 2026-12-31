use std::sync::Arc;

use nexus::daemon::agent_session_materializer::materialize_agent_update;
use nexus::daemon::gateway_stream_socket::{
    serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    GatewayStreamFrame, GatewayStreamLane, GatewayStreamPublisher, GatewayStreamSubscription,
};
use nexus::daemon::WsSink;
use nexus_contracts::{AgentUpdateKind, EventSink, SessionId, WsEvent};
use nexus_store::repos::{
    AgentSessionMessages, NewSession, Sessions, StreamEvents, StreamEventsBounds,
    DEFAULT_MAX_ROWS_PER_SESSION,
};
use nexus_store::{DaemonStore, Store};
use serde_json::{json, Value};
use tokio::io::{duplex, AsyncReadExt};
use tokio::time::{timeout, Duration};

async fn read_frame<R>(reader: &mut R) -> GatewayStreamFrame
where
    R: tokio::io::AsyncRead + Unpin,
{
    let len = reader.read_u32().await.unwrap() as usize;
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await.unwrap();
    serde_json::from_slice(&payload).unwrap()
}

async fn read_frame_named<R>(reader: &mut R, name: &str) -> GatewayStreamFrame
where
    R: tokio::io::AsyncRead + Unpin,
{
    timeout(Duration::from_secs(2), read_frame(reader))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {name}"))
}

#[tokio::test]
async fn split_authority_ws_sink_bounds_mem_stream_events() {
    let daemon = DaemonStore::open(":memory:").await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    assert!(
        store.has_split_authority(),
        "DaemonStore::compatibility_store must exercise split-authority WsSink path"
    );

    let sink = WsSink::new(64, Some(store.clone()));
    let session = SessionId("s_split_bounded".to_string());
    let total_events = DEFAULT_MAX_ROWS_PER_SESSION + 500;

    for idx in 0..total_events {
        sink.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": format!("delta-{idx}") }),
        })
        .await;
    }

    let streams = StreamEvents::new(&store);
    assert_eq!(
        streams.count_session(&session).await.unwrap(),
        DEFAULT_MAX_ROWS_PER_SESSION
    );
    assert_eq!(
        streams.count_all().await.unwrap(),
        DEFAULT_MAX_ROWS_PER_SESSION
    );
    assert_eq!(streams.evicted_through(&session).await, Some(500));

    let retained = streams.since(&session, 0).await.unwrap();
    assert_eq!(retained.len(), DEFAULT_MAX_ROWS_PER_SESSION);
    assert_eq!(retained.first().unwrap().id, 501);
    assert_eq!(retained.last().unwrap().id, total_events as i64);
}

#[tokio::test]
async fn gateway_stream_catchup_after_pruning_handles_fresh_window_and_gap_cursors() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_pruned_catchup".to_string());
    let bounds = StreamEventsBounds {
        max_rows_per_session: 3,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 100,
        max_global_bytes: 1024 * 1024,
    };

    let streams = StreamEvents::new(&store);
    let mut ids = Vec::new();
    for idx in 1..=5 {
        let id = streams
            .append_with_bounds(
                &session,
                "text",
                &json!({ "text": format!("ev-{idx}") }).to_string(),
                bounds,
            )
            .await
            .unwrap();
        ids.push(id);
    }
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(streams.evicted_through(&session).await, Some(2));

    let publisher = GatewayStreamPublisher::new(16);
    let (client, server) = duplex(16384);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "expected-token".to_string(),
        "boot_pruned".to_string(),
    ));

    // (1) Fresh after_id == 0 subscription: streams retained tail (3, 4, 5) + CatchupEnd, NO Gap.
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::Agent,
                session_id: session.0.clone(),
                after_id: 0,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        read_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_pruned".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    fn strip_and_check_created_at(mut frame: GatewayStreamFrame) -> GatewayStreamFrame {
        if let GatewayStreamFrame::AgentUpdate { ref mut data, .. } = frame {
            if let Some(obj) = data.as_object_mut() {
                let ts = obj
                    .remove("createdAt")
                    .and_then(|v| v.as_i64())
                    .expect("catch-up AgentUpdate frame must carry numeric createdAt");
                assert!(ts > 0, "createdAt must be positive, got {ts}");
            }
        }
        frame
    }

    for expected_id in [3_i64, 4, 5] {
        assert_eq!(
            strip_and_check_created_at(
                read_frame_named(&mut client_read, "fresh retained catch-up").await
            ),
            GatewayStreamFrame::AgentUpdate {
                session_id: session.0.clone(),
                stream_event_id: expected_id,
                kind: AgentUpdateKind::Text,
                data: json!({
                    "text": format!("ev-{expected_id}"),
                    "streamEventId": expected_id,
                }),
            }
        );
    }
    assert_eq!(
        read_frame_named(&mut client_read, "fresh catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_pruned".to_string(),
            after_id: 5,
            evicted_through: Some(2),
        }
    );

    // Live update after fresh catch-up arrives cleanly.
    let live_id = streams
        .append_with_bounds(
            &session,
            "text",
            &json!({ "text": "ev-6" }).to_string(),
            bounds,
        )
        .await
        .unwrap();
    assert_eq!(live_id, 6);
    assert_eq!(streams.evicted_through(&session).await, Some(3));
    publisher.publish_agent_update(
        &session,
        live_id,
        AgentUpdateKind::Text,
        json!({ "text": "ev-6" }),
    );
    assert_eq!(
        read_frame_named(&mut client_read, "live update after catch-up").await,
        GatewayStreamFrame::AgentUpdate {
            session_id: session.0.clone(),
            stream_event_id: 6,
            kind: AgentUpdateKind::Text,
            data: json!({ "text": "ev-6", "streamEventId": 6 }),
        }
    );

    // Retained rows are now [4, 5, 6] and evicted_through is 3.
    // (2) Subscribe with after_id = 4 (inside retained window): exact continuation [5, 6], NO Gap.
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Subscribe {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            after_id: 4,
        },
    )
    .await
    .unwrap();
    for expected_id in [5_i64, 6] {
        assert_eq!(
            strip_and_check_created_at(
                read_frame_named(&mut client_read, "in-window catch-up").await
            ),
            GatewayStreamFrame::AgentUpdate {
                session_id: session.0.clone(),
                stream_event_id: expected_id,
                kind: AgentUpdateKind::Text,
                data: json!({
                    "text": format!("ev-{expected_id}"),
                    "streamEventId": expected_id,
                }),
            }
        );
    }
    assert_eq!(
        read_frame_named(&mut client_read, "in-window catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_pruned".to_string(),
            after_id: 6,
            evicted_through: Some(3),
        }
    );

    // (3) Subscribe with after_id = 3 (exact eviction watermark): nothing after 3 was lost, NO Gap.
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Subscribe {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            after_id: 3,
        },
    )
    .await
    .unwrap();
    for expected_id in [4_i64, 5, 6] {
        assert_eq!(
            strip_and_check_created_at(
                read_frame_named(&mut client_read, "exact-watermark catch-up").await
            ),
            GatewayStreamFrame::AgentUpdate {
                session_id: session.0.clone(),
                stream_event_id: expected_id,
                kind: AgentUpdateKind::Text,
                data: json!({
                    "text": format!("ev-{expected_id}"),
                    "streamEventId": expected_id,
                }),
            }
        );
    }
    assert_eq!(
        read_frame_named(&mut client_read, "exact-watermark catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_pruned".to_string(),
            after_id: 6,
            evicted_through: Some(3),
        }
    );

    // (4) Subscribe with after_id = 1 (predates evicted_through = 3): emits Gap, then [4, 5, 6] + CatchupEnd.
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Subscribe {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            after_id: 1,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame_named(&mut client_read, "pruned cursor gap").await,
        GatewayStreamFrame::Gap {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            after_id: 1,
            retry: "store".to_string(),
        }
    );
    for expected_id in [4_i64, 5, 6] {
        assert_eq!(
            strip_and_check_created_at(
                read_frame_named(&mut client_read, "post-gap retained catch-up").await
            ),
            GatewayStreamFrame::AgentUpdate {
                session_id: session.0.clone(),
                stream_event_id: expected_id,
                kind: AgentUpdateKind::Text,
                data: json!({
                    "text": format!("ev-{expected_id}"),
                    "streamEventId": expected_id,
                }),
            }
        );
    }
    assert_eq!(
        read_frame_named(&mut client_read, "post-gap catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_pruned".to_string(),
            after_id: 6,
            evicted_through: Some(3),
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

async fn create_test_session(store: &Store, session_id: &SessionId, name: &str) {
    Sessions::new(store)
        .create(NewSession {
            session_id: session_id.clone(),
            name: Some(name.to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some(format!("ck_{}", session_id.0)),
            cwd: None,
            project: "proj".to_string(),
            transport: Some("acp".to_string()),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn unified_store_folds_over_2000_row_turn_losslessly_and_evicts_at_turn_end() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    assert!(
        !store.has_split_authority(),
        "Store::open must stay in unified authority mode"
    );

    let session = SessionId("s_unified_long_turn".to_string());
    create_test_session(&store, &session, "unified-long").await;

    let sink = WsSink::new(64, Some(store.clone()));
    let total_chunks = DEFAULT_MAX_ROWS_PER_SESSION + 150;
    assert_eq!(total_chunks, 2_150);

    let mut expected_text = String::with_capacity(total_chunks * 11);
    for i in 0..total_chunks {
        let chunk = format!("chunk-{i:04}|");
        expected_text.push_str(&chunk);
        sink.emit(WsEvent::AgentUpdate {
            session_id: session.clone(),
            kind: AgentUpdateKind::Text,
            data: json!({ "text": chunk }),
        })
        .await;
    }

    let streams = StreamEvents::new(&store);
    assert_eq!(streams.count_session(&session).await.unwrap(), total_chunks);
    assert_eq!(streams.evicted_through(&session).await, None);

    sink.emit(WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::TurnEnd,
        data: json!({}),
    })
    .await;

    let repo = AgentSessionMessages::new(&store);
    let messages = repo.messages_for_session(&session, 10).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].role, "assistant");
    assert_eq!(messages[0].status, "final");

    let content: Value = serde_json::from_str(&messages[0].content_json).unwrap();
    let text = content["blocks"][0]["text"]
        .as_str()
        .expect("assistant block text");
    assert!(text.starts_with("chunk-0000|"), "missing first chunk");
    assert!(text.ends_with("chunk-2149|"), "missing last chunk");
    assert_eq!(text.len(), expected_text.len());
    assert_eq!(text, expected_text);

    let expected_end_id = (total_chunks + 1) as i64;
    assert_eq!(
        repo.cursor_for_session(&session).await.unwrap(),
        Some(expected_end_id)
    );
    assert_eq!(streams.count_session(&session).await.unwrap(), 0);
    assert_eq!(streams.count_all().await.unwrap(), 0);
    assert_eq!(
        streams.evicted_through(&session).await,
        Some(expected_end_id)
    );
}

#[tokio::test]
async fn unified_materializer_refuses_explicitly_pruned_open_turn_without_committing_truncated_history(
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    assert!(
        !store.has_split_authority(),
        "Store::open must stay in unified authority mode"
    );

    let streams = StreamEvents::new(&store);
    let repo = AgentSessionMessages::new(&store);
    let bounds = StreamEventsBounds {
        max_rows_per_session: 4,
        max_bytes_per_session: 1024 * 1024,
        max_global_rows: 100,
        max_global_bytes: 1024 * 1024,
    };

    // (1) First turn with cursor == 0: explicit pruning drops early rows before TurnEnd.
    let first_turn_session = SessionId("s_pruned_turn1".to_string());
    create_test_session(&store, &first_turn_session, "pruned-turn-1").await;
    for i in 0..5 {
        streams
            .append_with_bounds(
                &first_turn_session,
                "text",
                &json!({ "text": format!("t1-{i}|") }).to_string(),
                bounds,
            )
            .await
            .unwrap();
    }
    let first_end_id = streams
        .append_with_bounds(&first_turn_session, "turn_end", "{}", bounds)
        .await
        .unwrap();

    let err = materialize_agent_update(
        &store,
        &first_turn_session,
        first_end_id,
        AgentUpdateKind::TurnEnd,
        &json!({}),
    )
    .await
    .expect_err("materializer must fail closed when first turn was pruned");
    assert!(
        err.to_string().contains("evicted through"),
        "unexpected refusal error: {err}"
    );
    assert!(
        repo.messages_for_session(&first_turn_session, 10)
            .await
            .unwrap()
            .is_empty(),
        "truncated first turn must not commit to agent_session_messages"
    );
    assert_eq!(
        repo.cursor_for_session(&first_turn_session).await.unwrap(),
        None
    );

    // (2) Subsequent turn with cursor > 0: Turn 1 settles cleanly, Turn 2 is pruned -> refuses
    // without committing Turn 2 or advancing the durable cursor past Turn 1.
    let session = SessionId("s_pruned_turn2".to_string());
    create_test_session(&store, &session, "pruned-turn-2").await;

    streams
        .append(&session, "text", &json!({ "text": "turn1-ok" }).to_string())
        .await
        .unwrap();
    let turn1_end_id = streams.append(&session, "turn_end", "{}").await.unwrap();
    materialize_agent_update(
        &store,
        &session,
        turn1_end_id,
        AgentUpdateKind::TurnEnd,
        &json!({}),
    )
    .await
    .unwrap();

    assert_eq!(
        repo.cursor_for_session(&session).await.unwrap(),
        Some(turn1_end_id)
    );
    assert_eq!(streams.evicted_through(&session).await, Some(turn1_end_id));
    assert_eq!(streams.count_session(&session).await.unwrap(), 0);

    for i in 0..5 {
        streams
            .append_with_bounds(
                &session,
                "text",
                &json!({ "text": format!("t2-{i}|") }).to_string(),
                bounds,
            )
            .await
            .unwrap();
    }
    let turn2_end_id = streams
        .append_with_bounds(&session, "turn_end", "{}", bounds)
        .await
        .unwrap();
    assert!(
        streams
            .evicted_through(&session)
            .await
            .is_some_and(|evicted_id| evicted_id > turn1_end_id),
        "Turn 2 must have evicted rows beyond Turn 1 cursor"
    );

    let err = materialize_agent_update(
        &store,
        &session,
        turn2_end_id,
        AgentUpdateKind::TurnEnd,
        &json!({}),
    )
    .await
    .expect_err("materializer must fail closed when Turn 2 was pruned");
    assert!(
        err.to_string().contains("evicted through"),
        "unexpected refusal error: {err}"
    );

    let messages = repo.messages_for_session(&session, 10).await.unwrap();
    assert_eq!(
        messages.len(),
        1,
        "truncated Turn 2 must not be committed alongside Turn 1"
    );
    let content: Value = serde_json::from_str(&messages[0].content_json).unwrap();
    assert_eq!(content["blocks"][0]["text"], json!("turn1-ok"));
    assert_eq!(
        repo.cursor_for_session(&session).await.unwrap(),
        Some(turn1_end_id),
        "durable cursor must remain at Turn 1 end"
    );
}
