use std::sync::Arc;

use nexus::daemon::gateway_stream_socket::{
    gateway_stream_endpoint_manifest_path, read_gateway_stream_endpoint_manifest,
    serve_gateway_stream_connection, spawn_gateway_stream_socket, write_gateway_client_frame,
    GatewayStreamClientFrame, GatewayStreamFrame, GatewayStreamLane, GatewayStreamPublisher,
    GatewayStreamSubscription,
};
use nexus::daemon::WsSink;
use nexus_common::{GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode};
use nexus_contracts::{
    AgentUpdateKind, DeveloperEventKind, DeveloperToolCallPhase, EventSink, GatewayProjectionAck,
    GatewayProjectionEvent, GatewayProjectionKind, Presence, SessionId, WsEvent,
    GATEWAY_PROJECTION_VERSION,
};
use nexus_store::{
    repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions, StreamEvents},
    Store,
};
use nexus_transcript::{ToolCallObservation, ToolCallPhase};
use serde_json::json;
use tokio::io::{duplex, AsyncReadExt};
use tokio::time::{timeout, Duration};

async fn read_gateway_stream_frame<R>(reader: &mut R) -> GatewayStreamFrame
where
    R: tokio::io::AsyncRead + Unpin,
{
    let len = reader.read_u32().await.unwrap() as usize;
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await.unwrap();
    serde_json::from_slice(&payload).unwrap()
}

async fn read_gateway_stream_frame_named<R>(reader: &mut R, name: &str) -> GatewayStreamFrame
where
    R: tokio::io::AsyncRead + Unpin,
{
    timeout(Duration::from_secs(2), read_gateway_stream_frame(reader))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {name}"))
}

#[test]
fn gateway_projection_and_ack_frames_have_explicit_wire_tags() {
    let event = GatewayProjectionEvent {
        event_id: "message:m1".to_string(),
        daemon_epoch: "boot_test".to_string(),
        seq: 1,
        occurred_at: 10,
        kind: GatewayProjectionKind::MessageAccepted,
        version: GATEWAY_PROJECTION_VERSION,
        payload: json!({"messageId": "m1"}),
    };
    assert_eq!(
        serde_json::to_value(GatewayStreamFrame::Projection {
            event: event.clone()
        })
        .unwrap(),
        json!({"t": "projection", "event": serde_json::to_value(event).unwrap()})
    );
    assert_eq!(
        serde_json::to_value(GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: "boot_test".to_string(),
                through_seq: 1,
            }
        })
        .unwrap(),
        json!({
            "t": "projection.ack",
            "ack": {"daemonEpoch": "boot_test", "throughSeq": 1}
        })
    );
}

#[tokio::test]
async fn gateway_stream_accepts_projection_ack_and_keeps_connection_live() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let projection_epoch = publisher.projection_stats().daemon_epoch;
    let (client, server) = duplex(4096);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher,
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: projection_epoch,
                through_seq: 0,
            },
        },
    )
    .await
    .unwrap();
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Ping {
            id: Some("after-ack".to_string()),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "pong after projection ack").await,
        GatewayStreamFrame::Pong {
            id: Some("after-ack".to_string())
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn buffered_projection_replays_in_acknowledged_batches() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        16,
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 10,
            max_bytes: 100_000,
            batch_events: 1,
        },
        "boot_projection",
    );
    publisher.publish_projection(
        "message:m1",
        GatewayProjectionKind::MessageAccepted,
        1,
        json!({"messageId": "m1"}),
    );
    publisher.publish_projection(
        "message:m2",
        GatewayProjectionKind::MessageAccepted,
        2,
        json!({"messageId": "m2"}),
    );

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "expected-token".to_string(),
        "boot_projection".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;
    let first = read_gateway_stream_frame_named(&mut client_read, "first projection batch").await;
    let first_event = match first {
        GatewayStreamFrame::Projection { event } => event,
        other => panic!("expected first projection, got {other:?}"),
    };
    assert_eq!(first_event.event_id, "message:m1");
    assert_eq!(first_event.seq, 1);

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: "boot_projection".into(),
                through_seq: 1,
            },
        },
    )
    .await
    .unwrap();
    let second = read_gateway_stream_frame_named(&mut client_read, "second projection batch").await;
    let second_event = match second {
        GatewayStreamFrame::Projection { event } => event,
        other => panic!("expected second projection, got {other:?}"),
    };
    assert_eq!(second_event.event_id, "message:m2");
    assert_eq!(second_event.seq, 2);

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: "boot_projection".into(),
                through_seq: 2,
            },
        },
    )
    .await
    .unwrap();
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Ping {
            id: Some("drained".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "pong after drain").await,
        GatewayStreamFrame::Pong {
            id: Some("drained".into())
        }
    );
    assert_eq!(publisher.projection_stats().events, 0);

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn partial_projection_ack_does_not_replay_the_unsettled_batch_tail() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        16,
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::Buffered,
            max_events: 10,
            max_bytes: 100_000,
            batch_events: 2,
        },
        "boot_projection_partial_ack",
    );
    for index in 1..=3 {
        publisher.publish_projection(
            format!("message:m{index}"),
            GatewayProjectionKind::MessageAccepted,
            index,
            json!({"messageId": format!("m{index}")}),
        );
    }

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher,
        "expected-token".to_string(),
        "boot_projection_partial_ack".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;
    for expected in ["message:m1", "message:m2"] {
        let frame =
            read_gateway_stream_frame_named(&mut client_read, "initial projection batch").await;
        let GatewayStreamFrame::Projection { event } = frame else {
            panic!("expected projection event");
        };
        assert_eq!(event.event_id, expected);
    }

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: "boot_projection_partial_ack".into(),
                through_seq: 1,
            },
        },
    )
    .await
    .unwrap();
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Ping {
            id: Some("partial-ack".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "pong after partial ack").await,
        GatewayStreamFrame::Pong {
            id: Some("partial-ack".into())
        },
        "a partial ACK must not replay the still in-flight batch tail"
    );

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::ProjectionAck {
            ack: GatewayProjectionAck {
                daemon_epoch: "boot_projection_partial_ack".into(),
                through_seq: 2,
            },
        },
    )
    .await
    .unwrap();
    let frame = read_gateway_stream_frame_named(&mut client_read, "next projection batch").await;
    let GatewayStreamFrame::Projection { event } = frame else {
        panic!("expected projection event");
    };
    assert_eq!(event.event_id, "message:m3");

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn best_effort_projection_drops_disconnected_history_and_sends_live_once() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new_with_projection_config(
        16,
        GatewayProjectionBacklogConfig {
            delivery_mode: GatewayProjectionDeliveryMode::BestEffort,
            max_events: 10,
            max_bytes: 100_000,
            batch_events: 2,
        },
        "boot_best",
    );
    publisher.publish_projection(
        "message:dropped",
        GatewayProjectionKind::MessageAccepted,
        1,
        json!({"messageId": "dropped"}),
    );
    assert_eq!(publisher.projection_stats().dropped, 1);
    assert_eq!(publisher.projection_stats().events, 0);

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "expected-token".to_string(),
        "boot_best".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;

    publisher.publish_projection(
        "message:live",
        GatewayProjectionKind::MessageAccepted,
        2,
        json!({"messageId": "live"}),
    );
    let live =
        read_gateway_stream_frame_named(&mut client_read, "best effort live projection").await;
    match live {
        GatewayStreamFrame::Projection { event } => assert_eq!(event.event_id, "message:live"),
        other => panic!("expected live best-effort projection, got {other:?}"),
    }
    assert_eq!(publisher.projection_stats().events, 0);

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_rejects_bad_token_before_subscription() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (client, server) = duplex(4096);
    let (mut client_read, mut client_write) = tokio::io::split(client);

    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher,
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "wrong-token".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::Agent,
                session_id: "s_alpha".to_string(),
                after_id: 0,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "bad-token error").await,
        GatewayStreamFrame::Error {
            code: "unauthorized".to_string(),
            message: "bad token".to_string(),
        }
    );
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_drains_catchup_then_live_agent_update() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_alpha".to_string());
    let publisher = GatewayStreamPublisher::new(16);

    let first_id = StreamEvents::new(&store)
        .append(
            &session,
            "text",
            &json!({"text": "catchup one"}).to_string(),
        )
        .await
        .unwrap();
    let second_id = StreamEvents::new(&store)
        .append(&session, "turn_end", &json!({}).to_string())
        .await
        .unwrap();

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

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
        read_gateway_stream_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_test".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "first catch-up").await,
        GatewayStreamFrame::AgentUpdate {
            session_id: session.0.clone(),
            stream_event_id: first_id,
            kind: AgentUpdateKind::Text,
            data: json!({"text": "catchup one", "streamEventId": first_id}),
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "second catch-up").await,
        GatewayStreamFrame::AgentUpdate {
            session_id: session.0.clone(),
            stream_event_id: second_id,
            kind: AgentUpdateKind::TurnEnd,
            data: json!({"streamEventId": second_id}),
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "agent catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_test".to_string(),
            after_id: second_id,
            evicted_through: None,
        }
    );

    let live_id = StreamEvents::new(&store)
        .append(&session, "text", &json!({"text": "live"}).to_string())
        .await
        .unwrap();
    publisher.publish_agent_update(
        &session,
        live_id,
        AgentUpdateKind::Text,
        json!({"text": "live"}),
    );

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "live update").await,
        GatewayStreamFrame::AgentUpdate {
            session_id: session.0.clone(),
            stream_event_id: live_id,
            kind: AgentUpdateKind::Text,
            data: json!({"text": "live", "streamEventId": live_id}),
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_raw_lane_is_reserved_with_store_gap() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (client, server) = duplex(4096);
    let (mut client_read, mut client_write) = tokio::io::split(client);

    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher,
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::Raw,
                session_id: "s_alpha".to_string(),
                after_id: 7,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_test".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "raw gap").await,
        GatewayStreamFrame::Gap {
            lane: GatewayStreamLane::Raw,
            session_id: "s_alpha".to_string(),
            after_id: 7,
            retry: "store".to_string(),
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "raw catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Raw,
            session_id: "s_alpha".to_string(),
            daemon_boot_id: "boot_test".to_string(),
            after_id: 7,
            evicted_through: None,
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_emits_catchup_end_on_empty_agent_lane_before_live() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_empty".to_string());
    let publisher = GatewayStreamPublisher::new(16);

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "expected-token".to_string(),
        "boot_empty".to_string(),
    ));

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
        read_gateway_stream_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_empty".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "empty catchup end").await,
        GatewayStreamFrame::CatchupEnd {
            lane: GatewayStreamLane::Agent,
            session_id: session.0.clone(),
            daemon_boot_id: "boot_empty".to_string(),
            after_id: 0,
            evicted_through: None,
        }
    );

    let live_id = StreamEvents::new(&store)
        .append(
            &session,
            "user_input",
            &json!({"text": "fresh input"}).to_string(),
        )
        .await
        .unwrap();
    publisher.publish_agent_update(
        &session,
        live_id,
        AgentUpdateKind::UserInput,
        json!({"text": "fresh input"}),
    );

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "live input").await,
        GatewayStreamFrame::AgentUpdate {
            session_id: session.0.clone(),
            stream_event_id: live_id,
            kind: AgentUpdateKind::UserInput,
            data: json!({"text": "fresh input", "streamEventId": live_id}),
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_drains_catchup_then_live_developer_tool_call_event() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_alpha".to_string());
    let publisher = GatewayStreamPublisher::new(16);

    let replay = publisher
        .publish_tool_call_observation(
            &session,
            "alpha",
            ToolCallObservation {
                tool_call_id: Some("tc_replay".to_string()),
                tool: "Read".to_string(),
                phase: ToolCallPhase::Pre,
                ok: true,
            },
        )
        .expect("replay event");

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::DeveloperEvent,
                session_id: session.0.clone(),
                after_id: 0,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_test".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "developer-event replay").await,
        GatewayStreamFrame::DeveloperEvent {
            session_id: session.0.clone(),
            event: replay,
        }
    );

    let live = publisher
        .publish_tool_call_observation(
            &session,
            "alpha",
            ToolCallObservation {
                tool_call_id: Some("tc_replay".to_string()),
                tool: String::new(),
                phase: ToolCallPhase::Post,
                ok: false,
            },
        )
        .expect("live event");

    assert_eq!(live.kind, DeveloperEventKind::ToolCall);
    assert_eq!(live.phase, Some(DeveloperToolCallPhase::Post));
    assert_eq!(live.tool.as_deref(), Some("Read"));
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "developer-event live").await,
        GatewayStreamFrame::DeveloperEvent {
            session_id: session.0.clone(),
            event: live,
        }
    );

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ws_sink_projects_presence_without_a_duplicate_fleet_lane() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_demoa".to_string());
    let agent_id = "a_demoa";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: "default".to_string(),
            name: Some("demoa".to_string()),
            default_harness: Some("codex".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("demoa".to_string()),
            agent: Some("codex".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some("ck_demoa".to_string()),
            cwd: None,
            project: "default".to_string(),
            transport: Some("codex-appserver".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session, agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.to_string(),
            harness: "codex".to_string(),
            cwd: None,
            transport: Some("codex-appserver".to_string()),
            presence: Some("busy".to_string()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_current_work(&session, Some("shipping presence"))
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let sink = WsSink::new(16, Some(store)).with_gateway_stream(publisher);
    sink.emit(WsEvent::AgentStatus {
        session_id: session.clone(),
        presence: Presence::Busy,
        paused: false,
    })
    .await;

    let frame = timeout(Duration::from_secs(1), frames.recv())
        .await
        .expect("presence projection timeout")
        .expect("presence projection channel");
    match frame {
        GatewayStreamFrame::Projection { event } => {
            assert_eq!(
                event.kind,
                nexus_contracts::GatewayProjectionKind::PresenceChanged
            );
            assert_eq!(event.payload["runtimeId"], session.0);
            assert_eq!(event.payload["presence"], "busy");
        }
        other => panic!("expected presence projection, got {other:?}"),
    }
}

#[tokio::test]
async fn gateway_stream_reports_ephemeral_gap_for_dropped_developer_event_cursor() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_alpha".to_string());
    let publisher = GatewayStreamPublisher::new_with_tool_call_event_caps(16, 2, 8);

    for index in 0..4 {
        publisher
            .publish_tool_call_observation(
                &session,
                "alpha",
                ToolCallObservation {
                    tool_call_id: None,
                    tool: format!("tool-{index}"),
                    phase: ToolCallPhase::Pre,
                    ok: true,
                },
            )
            .expect("event");
    }

    let (client, server) = duplex(8192);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::DeveloperEvent,
                session_id: session.0.clone(),
                after_id: 1,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "ready").await,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_test".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );
    assert_eq!(
        read_gateway_stream_frame_named(&mut client_read, "developer-event gap").await,
        GatewayStreamFrame::Gap {
            lane: GatewayStreamLane::DeveloperEvent,
            session_id: session.0.clone(),
            after_id: 1,
            retry: "ephemeral".to_string(),
        }
    );
    match read_gateway_stream_frame_named(&mut client_read, "developer-event replay after gap")
        .await
    {
        GatewayStreamFrame::DeveloperEvent { event, .. } => {
            assert_eq!(event.seq, 3);
            assert_eq!(event.tool.as_deref(), Some("tool-2"));
        }
        other => panic!("expected developer event after gap, got {other:?}"),
    }

    drop(client_write);
    drop(client_read);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_socket_writes_boot_scoped_manifest_next_to_gateway_json() {
    let home = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    let runtime = tempfile::tempdir().unwrap();
    let home_s = home.path().display().to_string();
    #[cfg(unix)]
    let runtime_s = runtime.path().display().to_string();
    #[cfg(unix)]
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(home_s.as_str())),
        ("XDG_RUNTIME_DIR", Some(runtime_s.as_str())),
    ]);
    #[cfg(windows)]
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[("NEXUS_HOME", Some(home_s.as_str()))]);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);

    {
        let handle =
            spawn_gateway_stream_socket(store, publisher, "boot_manifest_test".to_string())
                .unwrap();
        let manifest = read_gateway_stream_endpoint_manifest().unwrap();
        assert_eq!(manifest.version, 1);
        assert_eq!(manifest.daemon_boot_id, "boot_manifest_test");
        assert_eq!(manifest.path, handle.endpoint().path);
        #[cfg(unix)]
        assert!(manifest.path.starts_with(runtime.path()));
        #[cfg(windows)]
        assert!(manifest
            .path
            .to_string_lossy()
            .starts_with(r"\\.\pipe\nexus-gateway-stream-"));
        assert!(!manifest.token.is_empty());
        assert_eq!(
            gateway_stream_endpoint_manifest_path(),
            home.path().join("gateway-stream-endpoint.json")
        );
    }

    assert!(
        read_gateway_stream_endpoint_manifest().is_none(),
        "dropping the socket handle must remove the stale endpoint manifest"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn gateway_stream_named_pipe_listener_accepts_client() {
    use tokio::net::windows::named_pipe::ClientOptions;

    let home = tempfile::tempdir().unwrap();
    let home_s = home.path().display().to_string();
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[("NEXUS_HOME", Some(home_s.as_str()))]);
    std::fs::write(gateway_stream_endpoint_manifest_path(), b"stale endpoint").unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let handle = spawn_gateway_stream_socket(
        store,
        publisher,
        format!("windows-pipe-{}", std::process::id()),
    )
    .unwrap();
    let endpoint = handle.endpoint().clone();
    let mut client = ClientOptions::new().open(&endpoint.path).unwrap();

    write_gateway_client_frame(
        &mut client,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: endpoint.token,
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();

    assert!(matches!(
        read_gateway_stream_frame_named(&mut client, "Windows named-pipe ready frame").await,
        GatewayStreamFrame::Ready { .. }
    ));
}

#[tokio::test]
async fn advertises_and_finishes_each_late_gateway_subscription() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let (client, server) = duplex(8192);
    let (mut reader, mut writer) = tokio::io::split(client);
    let task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        GatewayStreamPublisher::new(16),
        "fixture".into(),
        "late-boot".into(),
    ));
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "fixture".into(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready =
        serde_json::to_value(read_gateway_stream_frame_named(&mut reader, "ready").await).unwrap();
    assert_eq!(ready["catchupBoundary"], true);
    for (lane, session, floor) in [
        (GatewayStreamLane::Raw, "raw-session", 12),
        (GatewayStreamLane::Agent, "agent-session", 7),
    ] {
        write_gateway_client_frame(
            &mut writer,
            &GatewayStreamClientFrame::Subscribe {
                lane,
                session_id: session.into(),
                after_id: floor,
            },
        )
        .await
        .unwrap();
        if lane == GatewayStreamLane::Raw {
            assert!(matches!(
                read_gateway_stream_frame_named(&mut reader, "raw gap").await,
                GatewayStreamFrame::Gap { .. }
            ));
        }
        let end = serde_json::to_value(
            read_gateway_stream_frame_named(&mut reader, "catch-up boundary").await,
        )
        .unwrap();
        assert_eq!(
            end,
            json!({"t":"catchup.end","lane":lane,"sessionId":session,"daemonBootId":"late-boot","afterId":floor})
        );
    }
    drop((reader, writer));
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_stream_forwards_session_model_state_without_session_lane_subscription() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let (client, server) = duplex(4096);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "expected-token".to_string(),
        "boot_test".to_string(),
    ));

    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "expected-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;

    publisher.publish_session_model_state(
        "s_model_push",
        Some("a_model_push"),
        json!({
            "backend": "headed",
            "revision": 4,
            "methods": ["nexus/queue_model_switch"],
            "modelCatalog": { "source": "claude.cli.initialize", "options": [] },
            "modelSwitch": { "bindingId": "b_1", "requested": null, "sent": null, "confirmed": null, "rejected": null },
        }),
    );

    let frame = read_gateway_stream_frame_named(&mut client_read, "session.model_state").await;
    let wire = serde_json::to_value(&frame).unwrap();
    assert_eq!(wire["t"], "session.model_state");
    assert_eq!(wire["sessionId"], "s_model_push");
    assert_eq!(wire["agentId"], "a_model_push");
    assert_eq!(wire["state"]["revision"], 4);

    drop((client_read, client_write));
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ws_sink_projects_spawn_and_removal_without_a_duplicate_fleet_lane() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let session = SessionId("s_patch".to_string());
    let agent_id = "a_patch";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: "default".to_string(),
            name: Some("patcher".to_string()),
            default_harness: Some("claude".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("patcher".to_string()),
            agent: Some("claude".to_string()),
            kind: "agent".to_string(),
            role: None,
            tier: "agent".to_string(),
            harness_session_id: None,
            client_key: Some("ck_patch".to_string()),
            cwd: None,
            project: "default".to_string(),
            transport: Some("pty".to_string()),
        })
        .await
        .unwrap();
    Sessions::new(&store).set_agent_id(&session, agent_id).await.unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.to_string(),
            harness: "claude".to_string(),
            cwd: None,
            transport: Some("pty".to_string()),
            presence: Some("online".to_string()),
            active: true,
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let sink = WsSink::new(16, Some(store)).with_gateway_stream(publisher);

    sink.emit(WsEvent::AgentSpawned {
        session_id: session.clone(),
        name: Some("patcher".to_string()),
        agent_id: Some(agent_id.to_string()),
    })
    .await;

    for expected in [
        nexus_contracts::GatewayProjectionKind::IdentityUpserted,
        nexus_contracts::GatewayProjectionKind::RuntimeUpserted,
    ] {
        let frame = timeout(Duration::from_secs(1), frames.recv())
            .await
            .expect("spawn projection timeout")
            .expect("spawn projection channel");
        match frame {
            GatewayStreamFrame::Projection { event } => assert_eq!(event.kind, expected),
            other => panic!("expected a lifecycle projection, got {other:?}"),
        }
    }

    sink.emit(WsEvent::AgentRemoved {
        session_id: session.clone(),
        name: Some("patcher".to_string()),
    })
    .await;

    let frame = timeout(Duration::from_secs(1), frames.recv())
        .await
        .expect("removal projection timeout")
        .expect("removal projection channel");
    match frame {
        GatewayStreamFrame::Projection { event } => {
            assert_eq!(
                event.kind,
                nexus_contracts::GatewayProjectionKind::RuntimeStopped
            );
            assert_eq!(event.payload["runtimeId"], session.0);
            assert_eq!(event.payload["stopped"], true);
        }
        other => panic!("expected a removal projection, got {other:?}"),
    }
    assert!(frames.try_recv().is_err());
}

#[path = "unit/gateway_stream_observation.rs"]
mod observation_tests;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opencode_bridge_model_state_publisher_with_gateway_stream_and_reentrancy() {
    use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
    use nexus_pty::HarnessInput;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(32);
    let (client, server) = duplex(16_384);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "oc-token".to_string(),
        "boot_t1161_oc".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "oc-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;

    let session = SessionId("s_t1161_opencode".into());
    let events = Arc::new(WsSink::new(16, None)) as Arc<dyn EventSink>;
    let bridge = OpenCodePluginBridge::start(
        session.clone(),
        events,
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap();

    let reentered = Arc::new(AtomicUsize::new(0));
    let input_cb = bridge.input();
    let pub_cb = publisher.clone();
    let reentered_cb = reentered.clone();
    bridge.set_model_state_publisher(Arc::new(move |state| {
        // Re-entrancy proof: `acp_state()` locks `child_root` and `turns` on the bridge.
        let reread = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(HarnessInput::acp_state(&*input_cb))
        })
        .unwrap();
        assert_eq!(reread["nativeSessionId"], state["nativeSessionId"]);
        reentered_cb.fetch_add(1, Ordering::SeqCst);
        pub_cb.publish_session_model_state("s_t1161_opencode", Some("a_oc"), state);
    }));

    assert!(bridge.bind_child_root("oc_native_root"));
    let first = timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id,
                agent_id,
                state,
            } = read_gateway_stream_frame_named(&mut client_read, "opencode bind").await
            {
                break (session_id, agent_id, state);
            }
        }
    })
    .await
    .expect("SessionModelState frame on OpenCode bind_child_root");
    assert_eq!(first.0, "s_t1161_opencode");
    assert_eq!(first.1.as_deref(), Some("a_oc"));
    assert_eq!(first.2["nativeSessionId"], "oc_native_root");

    // Push model catalog via HTTP endpoint on the real bridge.
    let addr = bridge
        .endpoint()
        .base_url()
        .strip_prefix("http://")
        .unwrap()
        .to_string();
    let mut http = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let body = json!({
        "sessionId": "oc_native_root",
        "options": [
            {
                "provider": "anthropic",
                "model": "claude-opus-4-6",
                "name": "Opus 4.6",
                "efforts": ["high"]
            }
        ]
    })
    .to_string();
    let req = format!(
        "POST /model-catalog HTTP/1.1\r\nHost: bridge\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        bridge.endpoint().token(),
        body.len()
    );
    http.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    http.read_to_end(&mut resp).await.unwrap();
    assert!(String::from_utf8_lossy(&resp).contains("204"));

    let catalog_frame = timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState { state, .. } =
                read_gateway_stream_frame_named(&mut client_read, "opencode catalog").await
            {
                if state["modelCatalog"].is_object() {
                    break state;
                }
            }
        }
    })
    .await
    .expect("SessionModelState frame on OpenCode /model/catalog");
    assert_eq!(
        catalog_frame["modelCatalog"]["options"][0]["modelId"],
        "anthropic/claude-opus-4-6"
    );
    assert!(reentered.load(Ordering::SeqCst) >= 2);

    bridge.shutdown();
    drop((client_read, client_write));
    let _ = server_task.await;
}

#[cfg(unix)]
#[tokio::test]
async fn hermes_bridge_model_state_publisher_with_gateway_stream_and_reentrancy() {
    use nexus::daemon::hermes_gateway::HermesGatewayBridge;
    use nexus_dispatch::Bell;
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(32);
    let (client, server) = duplex(16_384);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "hermes-token".to_string(),
        "boot_t1161_hermes".to_string(),
    ));
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "hermes-token".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let _ = read_gateway_stream_frame_named(&mut client_read, "ready").await;

    let events = Arc::new(WsSink::new(16, None)) as Arc<dyn EventSink>;
    let bridge = HermesGatewayBridge::start(
        SessionId("s_t1161_hermes".into()),
        dir.path().join("hermes-bridge.sock"),
        "hermes-secret".into(),
        events,
        Bell::new(),
    )
    .unwrap();

    let reentered = Arc::new(AtomicUsize::new(0));
    let bridge_cb = bridge.clone();
    let pub_cb = publisher.clone();
    let reentered_cb = reentered.clone();
    bridge.set_model_state_publisher(Arc::new(move |state| {
        // Re-entrancy proof: `model_state_snapshot()` locks `bridge.state.0` on the callback thread.
        let reread = bridge_cb.model_state_snapshot();
        assert_eq!(reread["revision"], state["revision"]);
        reentered_cb.fetch_add(1, Ordering::SeqCst);
        pub_cb.publish_session_model_state("s_t1161_hermes", Some("a_hermes"), state);
    }));

    let mut sock = UnixStream::connect(bridge.endpoint()).unwrap();
    let sub = json!({
        "t": "subscribe",
        "token": "hermes-secret",
        "sessionId": "s_t1161_hermes",
    });
    writeln!(sock, "{sub}").unwrap();
    let cat = json!({
        "t": "model_catalog",
        "token": "hermes-secret",
        "options": [{"provider": "anthropic", "model": "claude-opus-4-6", "efforts": ["high"]}],
    });
    writeln!(sock, "{cat}").unwrap();
    let bind = json!({
        "t": "model_binding",
        "token": "hermes-secret",
        "sessionId": "hermes-native-1",
    });
    writeln!(sock, "{bind}").unwrap();
    sock.flush().unwrap();

    let frame = timeout(Duration::from_secs(2), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id,
                agent_id,
                state,
            } = read_gateway_stream_frame_named(&mut client_read, "hermes model_binding").await
            {
                if state["nativeSessionId"] == "hermes-native-1" && state["modelCatalog"].is_object() {
                    break (session_id, agent_id, state);
                }
            }
        }
    })
    .await
    .expect("SessionModelState frame from HermesGatewayBridge");
    assert_eq!(frame.0, "s_t1161_hermes");
    assert_eq!(frame.1.as_deref(), Some("a_hermes"));
    assert_eq!(
        frame.2["modelCatalog"]["options"][0]["modelId"],
        "anthropic/claude-opus-4-6"
    );
    assert!(reentered.load(Ordering::SeqCst) >= 2);

    drop(sock);
    drop(bridge);
    drop((client_read, client_write));
    let _ = server_task.await;
}

#[tokio::test]
async fn pushes_queue_changed_frames_on_command_intent_transitions_without_polling() {
    use nexus_store::repos::{CommandIntents, NewCommandIntent};

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(32);
    let (client, server) = duplex(16_384);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        Arc::clone(&store),
        publisher.clone(),
        "queue-secret".to_string(),
        "boot_queue_push".to_string(),
    ));
    let (mut client_read, mut client_write) = tokio::io::split(client);
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "queue-secret".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready = read_gateway_stream_frame_named(&mut client_read, "queue ready").await;
    assert_eq!(
        ready,
        GatewayStreamFrame::Ready {
            version: 1,
            daemon_boot_id: "boot_queue_push".to_string(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode: None,
        }
    );

    let intents = CommandIntents::new(&store);
    intents
        .insert_pending(NewCommandIntent {
            command_id: "cmd_push_1".into(),
            kind: "harness.prompt".into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("idem_push_1".into()),
            request_json: r#"{"name":"alice","text":"hello"}"#.into(),
            created_at: 1_000,
        })
        .await
        .unwrap();

    let first = timeout(
        Duration::from_secs(2),
        read_gateway_stream_frame_named(&mut client_read, "queue.changed after insert"),
    )
    .await
    .expect("expected queue.changed push after insert");
    let seq1 = match first {
        GatewayStreamFrame::QueueChanged { latest_seq } => latest_seq,
        other => panic!("expected QueueChanged after insert, got {other:?}"),
    };
    assert!(seq1 >= 1);

    // Claiming and completing the command must also push strictly increasing latest_seq values.
    let claimed = intents
        .claim_next(1_100, 30_000)
        .await
        .unwrap()
        .expect("claim must succeed");
    assert_eq!(claimed.command_id, "cmd_push_1");
    assert_eq!(claimed.status, "claimed");
    let second = timeout(
        Duration::from_secs(2),
        read_gateway_stream_frame_named(&mut client_read, "queue.changed after claim"),
    )
    .await
    .expect("expected queue.changed push after claim");
    let seq2 = match second {
        GatewayStreamFrame::QueueChanged { latest_seq } => latest_seq,
        other => panic!("expected QueueChanged after claim, got {other:?}"),
    };
    assert!(seq2 > seq1, "expected seq2 ({seq2}) > seq1 ({seq1})");

    intents
        .mark_done("cmd_push_1", r#"{"ok":true}"#, 1_200)
        .await
        .unwrap();
    let third = timeout(
        Duration::from_secs(2),
        read_gateway_stream_frame_named(&mut client_read, "queue.changed after done"),
    )
    .await
    .expect("expected queue.changed push after done");
    let seq3 = match third {
        GatewayStreamFrame::QueueChanged { latest_seq } => latest_seq,
        other => panic!("expected QueueChanged after done, got {other:?}"),
    };
    assert!(seq3 > seq2, "expected seq3 ({seq3}) > seq2 ({seq2})");

    drop((client_read, client_write));
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn queue_epoch_captured_before_ready_does_not_absorb_commits_during_replay_and_propagates_read_errors() {
    use nexus_store::repos::{CommandIntents, NewCommandIntent};

    // Part A: commit landing immediately after Ready (while hello catch-up replay runs) MUST NOT
    // be absorbed into the connection's baseline seq — QueueChanged MUST be pushed!
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let replay_session = SessionId("s_replay".into());
    let chunk_payload = json!({ "chunk": "x".repeat(512) }).to_string();
    for _ in 0..80 {
        StreamEvents::new(&store)
            .append(&replay_session, "text", &chunk_payload)
            .await
            .unwrap();
    }
    let publisher = GatewayStreamPublisher::new(32);
    let (client, server) = duplex(1024);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        Arc::clone(&store),
        publisher.clone(),
        "replay-secret".to_string(),
        "boot_replay_queue".to_string(),
    ));
    let (mut client_read, mut client_write) = tokio::io::split(client);
    write_gateway_client_frame(
        &mut client_write,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "replay-secret".to_string(),
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::Agent,
                session_id: "s_replay".to_string(),
                after_id: 0,
            }],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready = read_gateway_stream_frame_named(&mut client_read, "replay ready").await;
    assert!(matches!(
        ready,
        GatewayStreamFrame::Ready {
            queue_events: true,
            ..
        }
    ));

    // Insert a command intent NOW — while the server is still blocked mid-replay of hello catch-up!
    CommandIntents::new(&store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_during_replay".into(),
            kind: "harness.prompt".into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some("idem_during_replay".into()),
            request_json: r#"{"name":"alice","text":"during replay"}"#.into(),
            created_at: 2_000,
        })
        .await
        .unwrap();

    // Drain catch-up frames and assert QueueChanged { latest_seq >= 1 } arrives right after!
    let pushed_seq = timeout(Duration::from_secs(3), async {
        loop {
            match read_gateway_stream_frame_named(&mut client_read, "drain replay").await {
                GatewayStreamFrame::QueueChanged { latest_seq } => break latest_seq,
                GatewayStreamFrame::AgentUpdate { .. } | GatewayStreamFrame::CatchupEnd { .. } => {}
                other => panic!("unexpected frame while draining replay: {other:?}"),
            }
        }
    })
    .await
    .expect("commit during hello replay must still push QueueChanged");
    assert!(pushed_seq >= 1);

    drop((client_read, client_write));
    server_task.await.unwrap().unwrap();

    // Part B: DB error reading command_intent_events MUST propagate as Err (never return 0).
    let broken_store = Arc::new(Store::open(":memory:").await.unwrap());
    broken_store.migrate().await.unwrap();
    broken_store
        .identity_conn()
        .execute("DROP TABLE command_intent_events", ())
        .await
        .unwrap();
    let (client2, server2) = duplex(4096);
    let broken_task = tokio::spawn(serve_gateway_stream_connection(
        server2,
        Arc::clone(&broken_store),
        GatewayStreamPublisher::new(16),
        "err-secret".to_string(),
        "boot_err".to_string(),
    ));
    let (_r2, mut w2) = tokio::io::split(client2);
    write_gateway_client_frame(
        &mut w2,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "err-secret".to_string(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let err = broken_task
        .await
        .unwrap()
        .expect_err("missing command_intent_events must fail connection instead of returning 0");
    assert!(
        err.to_string().contains("command_intent_events"),
        "expected command_intent_events error, got: {err}"
    );
}

#[tokio::test]
async fn ready_negotiates_log_mode_without_extra_frame_and_resyncs_on_reconnect() {
    use tokio::io::AsyncWriteExt;

    let dir = std::env::temp_dir().join(format!(
        "nexus-stream-logmode-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let prev_home = std::env::var_os("NEXUS_HOME");
    std::env::set_var("NEXUS_HOME", &dir);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    nexus_common::persist_log_mode(&dir, Some(nexus_common::LogMode::ErrorsOnly)).unwrap();

    // First connection requests logSettings:true and receives logMode:"errors" inside Ready.
    let (client1, server1) = duplex(4096);
    let task1 = tokio::spawn(serve_gateway_stream_connection(
        server1,
        Arc::clone(&store),
        GatewayStreamPublisher::new(16),
        "log-secret".to_string(),
        "boot_log_1".to_string(),
    ));
    let (mut r1, mut w1) = tokio::io::split(client1);
    let hello_json = serde_json::json!({
        "t": "hello",
        "version": 1,
        "token": "log-secret",
        "subscriptions": [],
        "logSettings": true,
    });
    let encoded = serde_json::to_vec(&hello_json).unwrap();
    w1.write_all(&(encoded.len() as u32).to_be_bytes())
        .await
        .unwrap();
    w1.write_all(&encoded).await.unwrap();
    w1.flush().await.unwrap();

    let ready1 = read_gateway_stream_frame_named(&mut r1, "ready1").await;
    assert!(matches!(
        ready1,
        GatewayStreamFrame::Ready {
            log_mode: Some(ref m),
            ..
        } if m == "errors"
    ));

    // Assert NO extra LogSettingsChanged frame follows Ready by verifying Ping -> Pong is the very next frame.
    write_gateway_client_frame(
        &mut w1,
        &GatewayStreamClientFrame::Ping {
            id: Some("after_ready".to_string()),
        },
    )
    .await
    .unwrap();
    let next1 = read_gateway_stream_frame_named(&mut r1, "next_after_ready1").await;
    assert!(matches!(
        next1,
        GatewayStreamFrame::Pong {
            id: Some(ref id),
        } if id == "after_ready"
    ));
    drop((r1, w1));
    task1.await.unwrap().unwrap();

    // Mode changes while disconnected; reconnect receives updated mode inside Ready.
    nexus_common::persist_log_mode(&dir, Some(nexus_common::LogMode::Everything)).unwrap();
    let (client2, server2) = duplex(4096);
    let task2 = tokio::spawn(serve_gateway_stream_connection(
        server2,
        Arc::clone(&store),
        GatewayStreamPublisher::new(16),
        "log-secret".to_string(),
        "boot_log_1".to_string(),
    ));
    let (mut r2, mut w2) = tokio::io::split(client2);
    w2.write_all(&(encoded.len() as u32).to_be_bytes())
        .await
        .unwrap();
    w2.write_all(&encoded).await.unwrap();
    w2.flush().await.unwrap();

    let ready2 = read_gateway_stream_frame_named(&mut r2, "ready2").await;
    assert!(matches!(
        ready2,
        GatewayStreamFrame::Ready {
            log_mode: Some(ref m),
            ..
        } if m == "everything"
    ));
    write_gateway_client_frame(
        &mut w2,
        &GatewayStreamClientFrame::Ping {
            id: Some("after_ready2".to_string()),
        },
    )
    .await
    .unwrap();
    let next2 = read_gateway_stream_frame_named(&mut r2, "next_after_ready2").await;
    assert!(matches!(
        next2,
        GatewayStreamFrame::Pong {
            id: Some(ref id),
        } if id == "after_ready2"
    ));
    drop((r2, w2));
    task2.await.unwrap().unwrap();

    match prev_home {
        Some(v) => std::env::set_var("NEXUS_HOME", v),
        None => std::env::remove_var("NEXUS_HOME"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}
