use crate::daemon::app::stop_observation::*;
use crate::daemon::gateway_stream_socket::GatewayStreamFrame;
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus_contracts::{AgentTurnExecutionPort, SessionId, TurnObservation, TurnState};
use nexus_contracts::{
    NexusBatch, PortResult, RemoveRequest, RemoveResponse, SpawnRequest, SpawnResponse,
    SteerCapability, TurnObservationStamp,
};
use std::sync::Mutex;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

struct ObservedBackend(Mutex<TurnObservation>);
#[async_trait::async_trait]
impl AgentTurnExecutionPort for ObservedBackend {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("a Stop observation cannot inject input")
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("no launch")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("no remove")
    }
    fn observe_turn(&self, _: &SessionId) -> TurnObservation {
        self.0.lock().unwrap().clone()
    }
}
fn observation(state: TurnState, owner: &str, revision: u64) -> TurnObservation {
    TurnObservation {
        state,
        stamp: Some(TurnObservationStamp {
            owner: owner.into(),
            revision,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    }
}

/// Scheduling budget from the retained Claude interruption at Stop+66ms, not a live timing claim.
#[tokio::test(start_paused = true)]
async fn native_terminal_at_66ms_pushes_wake_within_one_10ms_tick() {
    let before = observation(TurnState::NativeOpen, "captured-owner", 1);
    let backend = Arc::new(ObservedBackend(Mutex::new(before.clone())));
    let publisher = GatewayStreamPublisher::new(8);
    let mut frames = publisher.subscribe();
    let started = tokio::time::Instant::now();
    let task = tokio::spawn(watch_stop_observation(
        backend.clone(),
        SessionId("s_target".into()),
        before,
        Some(publisher),
        CancellationToken::new(),
        None,
        None,
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(66)).await;
    assert!(
        frames.try_recv().is_err(),
        "Stop acknowledgment alone is not a terminal fact"
    );
    *backend.0.lock().unwrap() = observation(TurnState::VerifiedIdle, "captured-owner", 2);
    tokio::time::advance(Duration::from_millis(10)).await;
    tokio::task::yield_now().await;
    let frame = frames
        .try_recv()
        .expect("real native idle must wake Gateway without its 1s poll");
    assert!(
        matches!(frame,GatewayStreamFrame::TurnObservation {session_id,observation,..}
        if session_id=="s_target" && observation.state==TurnState::VerifiedIdle
        && observation.owner.as_deref()==Some("captured-owner") && observation.revision==Some(2))
    );
    assert!(started.elapsed() <= Duration::from_millis(76));
    task.await.unwrap();
    assert!(frames.try_recv().is_err(), "terminal wake is one-shot");
}

#[tokio::test(start_paused = true)]
async fn cancel_ack_without_a_native_terminal_never_manufactures_idle() {
    let before = observation(TurnState::Unknown, "owner", 3);
    let backend = Arc::new(ObservedBackend(Mutex::new(before.clone())));
    let publisher = GatewayStreamPublisher::new(8);
    let mut frames = publisher.subscribe();
    let task = tokio::spawn(watch_stop_observation(
        backend.clone(),
        SessionId("s_target".into()),
        before,
        Some(publisher),
        CancellationToken::new(),
        None,
        None,
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(STOP_OBSERVATION_WINDOW + Duration::from_millis(1)).await;
    task.await.unwrap();
    assert!(frames.try_recv().is_err());
    assert_eq!(backend.0.lock().unwrap().state, TurnState::Unknown);
}

#[tokio::test(start_paused = true)]
async fn replacement_owner_or_revision_regression_cannot_finish_the_old_stop() {
    for after in [
        observation(TurnState::VerifiedIdle, "replacement", 9),
        observation(TurnState::VerifiedIdle, "owner", 2),
    ] {
        let before = observation(TurnState::NativeOpen, "owner", 3);
        let publisher = GatewayStreamPublisher::new(8);
        let mut frames = publisher.subscribe();
        watch_stop_observation(
            Arc::new(ObservedBackend(Mutex::new(after))),
            SessionId("s_target".into()),
            before,
            Some(publisher),
            CancellationToken::new(),
            None,
            None,
        )
        .await;
        assert!(frames.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_the_bounded_watch_without_publishing() {
    let before = observation(TurnState::NativeOpen, "owner", 1);
    let publisher = GatewayStreamPublisher::new(8);
    let mut frames = publisher.subscribe();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    watch_stop_observation(
        Arc::new(ObservedBackend(Mutex::new(observation(
            TurnState::VerifiedIdle,
            "owner",
            2,
        )))),
        SessionId("s_target".into()),
        before,
        Some(publisher),
        shutdown,
        None,
        None,
    )
    .await;
    assert!(frames.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn native_stop_terminal_wakes_queued_work_once_without_a_gateway_listener() {
    let before = observation(TurnState::NativeOpen, "owner", 7);
    let backend = Arc::new(ObservedBackend(Mutex::new(before.clone())));
    let woken = Arc::new(Mutex::new(Vec::<SessionId>::new()));
    let captured = woken.clone();
    let wake: StopQueueWake =
        Arc::new(move |session| captured.lock().unwrap().push(session.clone()));
    let task = tokio::spawn(watch_stop_observation(
        backend.clone(),
        SessionId("s_exact".into()),
        before,
        None,
        CancellationToken::new(),
        None,
        Some(wake),
    ));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(66)).await;
    assert!(
        woken.lock().unwrap().is_empty(),
        "cancel ACK must not release queued input"
    );
    *backend.0.lock().unwrap() = observation(TurnState::VerifiedIdle, "owner", 8);
    tokio::time::advance(Duration::from_millis(10)).await;
    task.await.unwrap();
    assert_eq!(*woken.lock().unwrap(), vec![SessionId("s_exact".into())]);
}

#[tokio::test(start_paused = true)]
async fn unconfirmed_or_replaced_stop_cannot_wake_queued_work() {
    for (after, shutdown_now) in [
        (observation(TurnState::NativeOpen, "owner", 8), false),
        (
            observation(TurnState::VerifiedIdle, "replacement", 8),
            false,
        ),
        (observation(TurnState::VerifiedIdle, "owner", 6), false),
        (observation(TurnState::VerifiedIdle, "owner", 8), true),
    ] {
        let woken = Arc::new(Mutex::new(Vec::<SessionId>::new()));
        let captured = woken.clone();
        let wake: StopQueueWake =
            Arc::new(move |session| captured.lock().unwrap().push(session.clone()));
        let shutdown = CancellationToken::new();
        if shutdown_now {
            shutdown.cancel();
        }
        watch_stop_observation(
            Arc::new(ObservedBackend(Mutex::new(after))),
            SessionId("s_exact".into()),
            observation(TurnState::NativeOpen, "owner", 7),
            None,
            shutdown,
            None,
            Some(wake),
        )
        .await;
        assert!(woken.lock().unwrap().is_empty());
    }
}
