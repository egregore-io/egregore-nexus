//! Integration tests for ephemeral headed-Claude live text previews over proxy -> daemon -> gateway stream.

#![recursion_limit = "256"]

use std::sync::Arc;

use nexus::daemon::gateway_stream_socket::{
    serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    GatewayStreamFrame, GatewayStreamLane, GatewayStreamPublisher, GatewayStreamSubscription,
};
use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, SessionId, Tier};
use nexus_store::repos::{NewSession, Sessions, StreamEvents};
use nexus_store::Store;
use tokio::io::AsyncReadExt;

fn local_operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "nexus-proxy".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: None,
    }
}

async fn read_frame(stream: &mut tokio::io::DuplexStream) -> GatewayStreamFrame {
    let len = stream.read_u32().await.unwrap() as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await.unwrap();
    serde_json::from_slice(&buf).unwrap()
}

#[tokio::test]
async fn text_preview_forwards_only_for_headed_claude_without_persisting_or_advancing_cursors() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(64);
    let state = AppState::wire_pty_with_gateway_stream(
        Arc::clone(&store),
        &Config::default(),
        Some(publisher.clone()),
    );

    let sessions = Sessions::new(&store);
    let s_headed_claude = SessionId("s_headed_claude_prev".into());
    let s_headless_claude = SessionId("s_headless_claude_prev".into());
    let s_headed_codex = SessionId("s_headed_codex_prev".into());

    let register = |sid: &SessionId, name: &str, harness: &str, transport: &str, ck: &str| {
        NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: None,
            tier: "member".into(),
            harness_session_id: None,
            client_key: Some(ck.into()),
            cwd: None,
            project: "default".into(),
            transport: Some(transport.into()),
        }
    };
    sessions
        .create(register(
            &s_headed_claude,
            "claude-headed",
            "claude",
            "pty",
            "ck_1",
        ))
        .await
        .unwrap();
    sessions
        .set_agent_id(&s_headed_claude, "a_headed_claude_prev")
        .await
        .unwrap();
    sessions
        .create(register(
            &s_headless_claude,
            "claude-headless",
            "claude",
            "acp",
            "ck_2",
        ))
        .await
        .unwrap();
    sessions
        .set_agent_id(&s_headless_claude, "a_headless_claude_prev")
        .await
        .unwrap();
    sessions
        .create(register(
            &s_headed_codex,
            "codex-headed",
            "codex",
            "pty",
            "ck_3",
        ))
        .await
        .unwrap();
    sessions
        .set_agent_id(&s_headed_codex, "a_headed_codex_prev")
        .await
        .unwrap();

    // Connect a real gateway-stream client subscribed to the headed Claude session.
    let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
    let server_store = Arc::clone(&store);
    let server_pub = publisher.clone();
    let server_task = tokio::spawn(async move {
        let _ = serve_gateway_stream_connection(
            server_io,
            server_store,
            server_pub,
            "tok_prev".into(),
            "boot_prev".into(),
        )
        .await;
    });

    write_gateway_client_frame(
        &mut client_io,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "tok_prev".into(),
            subscriptions: vec![
                GatewayStreamSubscription {
                    lane: GatewayStreamLane::Agent,
                    session_id: s_headed_claude.0.clone(),
                    after_id: 0,
                },
                GatewayStreamSubscription {
                    lane: GatewayStreamLane::Agent,
                    session_id: s_headless_claude.0.clone(),
                    after_id: 0,
                },
                GatewayStreamSubscription {
                    lane: GatewayStreamLane::Agent,
                    session_id: s_headed_codex.0.clone(),
                    after_id: 0,
                },
            ],
            hooks: None,
        },
    )
    .await
    .unwrap();

    // Drain Ready + 3 CatchupEnd frames.
    assert!(matches!(
        read_frame(&mut client_io).await,
        GatewayStreamFrame::Ready { .. }
    ));
    for _ in 0..3 {
        assert!(matches!(
            read_frame(&mut client_io).await,
            GatewayStreamFrame::CatchupEnd { .. }
        ));
    }

    let caller = local_operator_caller();

    // 1. Headless Claude and headed Codex MUST be ignored (zero frames pushed).
    let ack_headless = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "text_preview".into(),
            lane: Some("preview".into()),
            session_id: Some(s_headless_claude.0.clone()),
            agent_id: Some("a_headless_claude_prev".into()),
            preview_id: Some("msg_headless".into()),
            seq: Some(0),
            offset: Some(0),
            delta: Some("should not forward".into()),
            done: Some(false),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(ack_headless.state, "ignored");

    let ack_codex = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "text_preview".into(),
            lane: Some("preview".into()),
            session_id: Some(s_headed_codex.0.clone()),
            agent_id: Some("a_headed_codex_prev".into()),
            preview_id: Some("msg_codex".into()),
            seq: Some(0),
            offset: Some(0),
            delta: Some("should not forward".into()),
            done: Some(false),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(ack_codex.state, "ignored");

    // 2. Headed Claude forwards TextPreview with exact code-point offset and zero persistence.
    let ack_headed = ingest_proxy_event(
        &state,
        &caller,
        ProxyDeliveryEvent {
            kind: "text_preview".into(),
            lane: Some("preview".into()),
            session_id: Some(s_headed_claude.0.clone()),
            agent_id: None, // resolved from session row
            preview_id: Some("msg_live_1".into()),
            seq: Some(0),
            offset: Some(0),
            delta: Some("Hello 🚀".into()),
            done: Some(false),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(ack_headed.state, "text_preview");

    let frame1 = read_frame(&mut client_io).await;
    assert_eq!(
        frame1,
        GatewayStreamFrame::TextPreview {
            session_id: s_headed_claude.0.clone(),
            agent_id: Some("a_headed_claude_prev".into()),
            preview_id: "msg_live_1".into(),
            seq: 0,
            offset: 0,
            delta: "Hello 🚀".into(),
            done: false,
        }
    );

    // Zero stream_events rows written and latest_agent_update_id stays 0!
    assert_eq!(publisher.latest_agent_update_id(&s_headed_claude.0), 0);
    let stored = StreamEvents::new(&store)
        .since(&s_headed_claude, 0)
        .await
        .unwrap();
    assert!(stored.is_empty(), "previews must never enter stream_events");

    // 3. Removing the session while a preview is active emits runtime_stopped clear.
    publisher.remove_session(&s_headed_claude);
    let frame2 = read_frame(&mut client_io).await;
    assert_eq!(
        frame2,
        GatewayStreamFrame::TextPreviewClear {
            session_id: s_headed_claude.0.clone(),
            agent_id: Some("a_headed_claude_prev".into()),
            preview_id: "msg_live_1".into(),
            reason: "runtime_stopped".into(),
        }
    );

    drop(client_io);
    let _ = server_task.await;
}
