//! In-process store write topics for daemon-local wakeups.
//!
//! These topics are a push hint, not durable state. They remove polling floors for writers that go
//! through this `Store` handle; direct cross-process store writers still rely on their fallback
//! heartbeat until their ingress is routed through the daemon.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::Notify;

/// Fixed daemon-local topics fired by store write sites.
pub struct StoreEventBus {
    command_intent_inserted: StoreEventTopic,
    command_intent_completed: StoreEventTopic,
    command_queue_changed: Arc<StoreEventTopic>,
    inbox_enqueued: StoreEventTopic,
    developer_event_appended: StoreEventTopic,
    stream_row_appended: StoreEventTopic,
    turn_end_appended: StoreEventTopic,
    session_lifecycle_changed: StoreEventTopic,
    runtime_activated: StoreEventTopic,
}

impl StoreEventBus {
    /// Create an empty event bus.
    pub fn new() -> Self {
        let command_queue_changed = Arc::new(StoreEventTopic::new());
        StoreEventBus {
            command_intent_inserted: StoreEventTopic::with_cascade(Arc::clone(
                &command_queue_changed,
            )),
            command_intent_completed: StoreEventTopic::with_cascade(Arc::clone(
                &command_queue_changed,
            )),
            command_queue_changed,
            inbox_enqueued: StoreEventTopic::new(),
            developer_event_appended: StoreEventTopic::new(),
            stream_row_appended: StoreEventTopic::new(),
            turn_end_appended: StoreEventTopic::new(),
            session_lifecycle_changed: StoreEventTopic::new(),
            runtime_activated: StoreEventTopic::new(),
        }
    }

    /// Rows inserted into `command_intents`.
    pub fn command_intent_inserted(&self) -> &StoreEventTopic {
        &self.command_intent_inserted
    }

    /// Rows that reached `done`, `error`, or `cancelled` and can complete a held daemon IPC call.
    pub fn command_intent_completed(&self) -> &StoreEventTopic {
        &self.command_intent_completed
    }

    /// Any transition appended to `command_intent_events` (insert, claim, start, edit, reorder,
    /// defer, promote, cancel, complete, fail). Drives daemon-to-Gateway `queue.changed` push
    /// wakes so Gateway eliminates periodic `eventsAfter` polling.
    pub fn command_queue_changed(&self) -> &StoreEventTopic {
        &self.command_queue_changed
    }

    /// Rows inserted into `in_flight`.
    pub fn inbox_enqueued(&self) -> &StoreEventTopic {
        &self.inbox_enqueued
    }

    /// Rows inserted into `developer_events`.
    pub fn developer_event_appended(&self) -> &StoreEventTopic {
        &self.developer_event_appended
    }

    /// Rows inserted into `mem.stream_events`.
    pub fn stream_row_appended(&self) -> &StoreEventTopic {
        &self.stream_row_appended
    }

    /// `turn_end` rows inserted into `mem.stream_events`.
    pub fn turn_end_appended(&self) -> &StoreEventTopic {
        &self.turn_end_appended
    }

    /// Session/runtime lifecycle rows changed.
    pub fn session_lifecycle_changed(&self) -> &StoreEventTopic {
        &self.session_lifecycle_changed
    }

    /// An agent runtime became active or registered (wakes boot-waiting prompts with zero polling).
    pub fn runtime_activated(&self) -> &StoreEventTopic {
        &self.runtime_activated
    }
}

/// One latched in-process topic.
pub struct StoreEventTopic {
    epoch: AtomicU64,
    notify: Notify,
    cascade: Option<Arc<StoreEventTopic>>,
}

impl StoreEventTopic {
    fn new() -> Self {
        StoreEventTopic {
            epoch: AtomicU64::new(0),
            notify: Notify::new(),
            cascade: None,
        }
    }

    fn with_cascade(cascade: Arc<StoreEventTopic>) -> Self {
        StoreEventTopic {
            epoch: AtomicU64::new(0),
            notify: Notify::new(),
            cascade: Some(cascade),
        }
    }

    /// Current topic generation.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// Signal this topic (and any cascaded aggregate topic).
    pub fn signal(&self) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
        if let Some(cascade) = &self.cascade {
            cascade.signal();
        }
    }

    /// Wait until this topic observes a signal after `epoch`.
    pub async fn wait_after(&self, epoch: u64) {
        loop {
            let notified = self.notify.notified();
            if self.epoch() != epoch {
                return;
            }
            notified.await;
        }
    }
}
