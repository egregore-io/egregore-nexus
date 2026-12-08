#![cfg(test)]

use super::daemon_error_message;
use std::io;

use nexus_common::NexusError;
use std::sync::{Arc, Mutex};
use tracing::instrument::WithSubscriber;

struct LogEvents(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for LogEvents {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
}

struct StreamDrop(Arc<Mutex<Vec<&'static str>>>);

impl Drop for StreamDrop {
    fn drop(&mut self) {
        self.0.lock().unwrap().push("release");
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_completed_worker_with_tail_timeout_still_finalizes() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let start = tokio::time::Instant::now();
    let worker = tokio::spawn(async {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    });
    let deadline = start + std::time::Duration::from_millis(50);
    let outcome = super::drain_command_worker(
        worker,
        async {
            events.lock().unwrap().push("tail-start");
            std::future::pending::<()>().await;
        },
        deadline,
    )
    .await;
    assert!(matches!(outcome, super::CommandDrainOutcome::TimedOut));
    assert_eq!(tokio::time::Instant::now(), deadline);
    let stream = StreamDrop(events.clone());
    assert_eq!(
        super::finalize_shutdown(
            Ok(()),
            async {
                events.lock().unwrap().push("reap");
                Ok(1)
            },
            move || drop(stream),
            async {
                events.lock().unwrap().push("checkpoint");
                Ok(())
            },
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        *events.lock().unwrap(),
        ["tail-start", "reap", "release", "checkpoint"]
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_worker_timeout_aborts_and_reaps_without_polling_tail() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let worker_events = events.clone();
    let worker = tokio::spawn(async move {
        let _on_exit = StreamDrop(worker_events.clone());
        worker_events.lock().unwrap().push("worker-start");
        std::future::pending::<()>().await;
    });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(50);
    let outcome = super::drain_command_worker(
        worker,
        async { panic!("active-turn tail must not be polled before the worker joins") },
        deadline,
    )
    .await;
    assert!(matches!(outcome, super::CommandDrainOutcome::TimedOut));
    assert_eq!(tokio::time::Instant::now(), deadline);
    // Drop runs inside the worker; observing it here proves abort was joined, not detached.
    assert_eq!(*events.lock().unwrap(), ["worker-start", "release"]);
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_success_uses_one_shared_deadline() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let worker_events = events.clone();
    let start = tokio::time::Instant::now();
    let worker = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        worker_events.lock().unwrap().push("worker-end");
    });
    let outcome = super::drain_command_worker(
        worker,
        async {
            events.lock().unwrap().push("tail-start");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            events.lock().unwrap().push("tail-end");
        },
        start + std::time::Duration::from_millis(50),
    )
    .await;
    assert!(matches!(outcome, super::CommandDrainOutcome::Drained));
    assert_eq!(
        tokio::time::Instant::now(),
        start + std::time::Duration::from_millis(40)
    );
    assert_eq!(
        *events.lock().unwrap(),
        ["worker-end", "tail-start", "tail-end"]
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_join_error_is_preserved_after_tail() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let worker = tokio::spawn(async { panic!("shutdown-worker-marker") });
    let outcome = super::drain_command_worker(
        worker,
        async { events.lock().unwrap().push("tail-end") },
        tokio::time::Instant::now() + std::time::Duration::from_millis(50),
    )
    .await;
    let super::CommandDrainOutcome::WorkerFailed(error) = outcome else {
        panic!("worker JoinError was lost: {outcome:?}");
    };
    assert!(error.is_panic());
    assert!(error.to_string().contains("shutdown-worker-marker"));
    assert_eq!(*events.lock().unwrap(), ["tail-end"]);
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_already_expired_deadline_never_double_polls_completed_worker() {
    let worker = tokio::spawn(async {});
    tokio::task::yield_now().await;
    let expired = tokio::time::Instant::now();
    let outcome =
        super::drain_command_worker(worker, std::future::pending::<()>(), expired).await;
    assert!(matches!(outcome, super::CommandDrainOutcome::TimedOut));
}

#[tokio::test]
async fn shutdown_finalizer_awaits_reaper_then_releases_then_awaits_checkpoint() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let stream = StreamDrop(events.clone());
    let (reap_tx, reap_rx) = tokio::sync::oneshot::channel();
    let (checkpoint_tx, checkpoint_rx) = tokio::sync::oneshot::channel();
    let mut finalize = Box::pin(super::finalize_shutdown(
        Ok(()),
        async {
            events.lock().unwrap().push("reap-start");
            reap_rx.await.unwrap();
            events.lock().unwrap().push("reap-end");
            Ok(17)
        },
        move || drop(stream),
        async {
            events.lock().unwrap().push("checkpoint-start");
            checkpoint_rx.await.unwrap();
            events.lock().unwrap().push("checkpoint-end");
            Ok(())
        },
    ));
    assert!(futures::poll!(&mut finalize).is_pending());
    assert_eq!(*events.lock().unwrap(), ["reap-start"]);
    reap_tx.send(()).unwrap();
    assert!(futures::poll!(&mut finalize).is_pending());
    assert_eq!(
        *events.lock().unwrap(),
        ["reap-start", "reap-end", "release", "checkpoint-start"]
    );
    checkpoint_tx.send(()).unwrap();
    assert_eq!(finalize.await.unwrap(), 17);
    assert_eq!(
        *events.lock().unwrap(),
        [
            "reap-start",
            "reap-end",
            "release",
            "checkpoint-start",
            "checkpoint-end"
        ]
    );
}

#[tokio::test]
async fn shutdown_finalizer_preserves_causes_and_always_attempts_result_cleanup() {
    for model_fails in [false, true] {
        for reap_fails in [false, true] {
            for checkpoint_fails in [false, true] {
                let events = Arc::new(Mutex::new(Vec::new()));
                let logs = Arc::new(Mutex::new(Vec::new()));
                let stream = StreamDrop(events.clone());
                let result = super::finalize_shutdown(
                    if model_fails {
                        Err(NexusError::Internal("model-marker".into()))
                    } else {
                        Ok(())
                    },
                    async {
                        events.lock().unwrap().push("reap");
                        if reap_fails {
                            Err(NexusError::Internal("reaper-marker".into()))
                        } else {
                            Ok(23)
                        }
                    },
                    move || drop(stream),
                    async {
                        events.lock().unwrap().push("checkpoint");
                        if checkpoint_fails {
                            Err(NexusError::Internal("wal-marker".into()))
                        } else {
                            Ok(())
                        }
                    },
                )
                .with_subscriber(LogEvents(logs.clone()))
                .await;
                assert_eq!(*events.lock().unwrap(), ["reap", "release", "checkpoint"]);
                let logs = logs.lock().unwrap();
                assert_eq!(
                    logs.iter()
                        .any(|line| line.contains("model reporting drained for shutdown")),
                    !model_fails
                );
                assert_eq!(
                    logs.iter()
                        .any(|line| line.contains("final WAL checkpoint failed")),
                    checkpoint_fails
                );
                if model_fails || reap_fails {
                    let error = result.unwrap_err().to_string();
                    assert_eq!(error.contains("model-marker"), model_fails, "{error}");
                    assert_eq!(error.contains("reaper-marker"), reap_fails, "{error}");
                    assert!(
                        !error.contains("wal-marker"),
                        "checkpoint remains warning-only"
                    );
                } else {
                    assert_eq!(result.unwrap(), 23, "checkpoint must not lose reaped count");
                }
            }
        }
    }
}

#[test]
fn daemon_already_running_error_is_rendered_without_generic_prefix() {
    let err = io::Error::new(
        io::ErrorKind::AlreadyExists,
        "nexus daemon already running (pid 123)",
    );

    assert_eq!(
        daemon_error_message(&err),
        "nexus daemon already running (pid 123)"
    );
}

#[test]
fn daemon_other_errors_keep_generic_prefix() {
    let err = io::Error::new(io::ErrorKind::Other, "db failed");

    assert_eq!(daemon_error_message(&err), "error: db failed");
}
