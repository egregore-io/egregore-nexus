use super::*;
use nexus_contracts::{SteerCapability, TurnObservation, TurnObservationStamp, TurnState};

fn terminal() -> TurnObservation {
    TurnObservation {
        state: TurnState::VerifiedIdle,
        stamp: Some(TurnObservationStamp {
            owner: "owner".into(),
            revision: 2,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    }
}

#[tokio::test]
async fn private_observation_is_live_exact_session_and_does_not_replay_or_advance_cursors() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    publisher.publish_turn_observation("s_target", terminal()); // Not a retained fact.
    let (client, server) = duplex(4096);
    let (mut reader, mut writer) = tokio::io::split(client);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store,
        publisher.clone(),
        "token".into(),
        "boot".into(),
    ));
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "token".into(),
            hooks: None,
            subscriptions: vec![GatewayStreamSubscription {
                lane: GatewayStreamLane::TurnObservation,
                session_id: "s_target".into(),
                after_id: 0,
            }],
        },
    )
    .await
    .unwrap();
    loop {
        match read_gateway_stream_frame_named(&mut reader, "empty live catchup").await {
            GatewayStreamFrame::CatchupEnd {
                lane: GatewayStreamLane::TurnObservation,
                after_id,
                ..
            } => {
                assert_eq!(after_id, 0);
                break;
            }
            GatewayStreamFrame::Ready { .. } => {}
            other => panic!("unexpected replay: {other:?}"),
        }
    }
    publisher.publish_turn_observation("s_foreign", terminal());
    publisher.publish_turn_observation("s_target", terminal());
    let frame = read_gateway_stream_frame_named(&mut reader, "exact live observation").await;
    assert!(
        matches!(frame,GatewayStreamFrame::TurnObservation {session_id,..} if session_id=="s_target")
    );
    publisher.publish_turn_observation("s_target", terminal());
    assert!(
        matches!(
            read_gateway_stream_frame_named(&mut reader, "noncursor wake").await,
            GatewayStreamFrame::TurnObservation { .. }
        ),
        "wake is not suppressed by stream cursor"
    );
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Unsubscribe {
            lane: GatewayStreamLane::TurnObservation,
            session_id: "s_target".into(),
        },
    )
    .await
    .unwrap();
    // A Ping fences the unsubscribe on the same control stream.
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Ping {
            id: Some("fence".into()),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_gateway_stream_frame_named(&mut reader, "unsubscribe fence").await,
        GatewayStreamFrame::Pong { .. }
    ));
    publisher.publish_turn_observation("s_target", terminal());
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Ping {
            id: Some("after".into()),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_gateway_stream_frame_named(&mut reader, "no closed delivery").await,
        GatewayStreamFrame::Pong { .. }
    ));
    drop(reader);
    drop(writer);
    server_task.await.unwrap().unwrap();
}
