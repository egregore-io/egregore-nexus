//! Correlated, bounded daemon-to-Gateway message-hook evaluations.
//!
//! This is deliberately separate from the broadcast projection publisher: every request has one
//! provider generation, one correlation ID, and one terminal response or typed failure.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::{
    GatewayHookCapabilities, GatewayHookEvaluation, HookEvaluationFailure, HookEvaluationRequest,
    HookEvaluationResponse,
};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum GatewayHookBridgeError {
    #[error("no Gateway hook provider is connected")]
    Unavailable,
    #[error("Gateway hook provider does not support event {0}")]
    UnsupportedEvent(String),
    #[error("Gateway hook provider has no enabled hooks for event {0}")]
    NoActiveHooks(String),
    #[error("Gateway hook request queue is full")]
    Backpressure,
    #[error("Gateway hook provider disconnected")]
    Disconnected,
    #[error("Gateway hook evaluation timed out")]
    TimedOut,
    #[error("Gateway hook evaluation failed: {0:?}")]
    Remote(HookEvaluationFailure),
}

#[derive(Clone)]
pub struct GatewayHookBridge {
    inner: Arc<Inner>,
}

struct Inner {
    capacity: usize,
    state: Mutex<State>,
    connect_generation: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    next_provider_id: u64,
    provider: Option<Provider>,
    pending: HashMap<String, Pending>,
}

struct Provider {
    id: u64,
    capabilities: GatewayHookCapabilities,
    requests: mpsc::Sender<GatewayHookEvaluation>,
}

struct Pending {
    provider_id: u64,
    result: oneshot::Sender<Result<HookEvaluationResponse, GatewayHookBridgeError>>,
}

// The outer hook chain can cancel an evaluation before the bridge deadline.
struct PendingGuard<'a> {
    bridge: &'a GatewayHookBridge,
    correlation_id: &'a str,
    provider_id: u64,
    completed: bool,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.bridge.remove_pending(self.correlation_id, self.provider_id);
        }
    }
}

pub struct GatewayHookProvider {
    bridge: GatewayHookBridge,
    provider_id: u64,
}

impl GatewayHookBridge {
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity > 0,
            "Gateway hook bridge capacity must be positive"
        );
        let (connect_generation, _) = watch::channel(0_u64);
        Self {
            inner: Arc::new(Inner {
                capacity,
                state: Mutex::new(State::default()),
                connect_generation,
            }),
        }
    }

    /// Monotonic generation published on each provider connect (`0` before first connect).
    pub fn connect_generation(&self) -> u64 {
        *self.inner.connect_generation.borrow()
    }

    /// True when the connected Gateway provider advertises at least one fail-closed hook for `event`.
    pub fn has_fail_closed_event(&self, event: &str) -> bool {
        let state = self
            .inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned");
        state.provider.as_ref().is_some_and(|provider| {
            provider
                .capabilities
                .fail_closed_events
                .as_ref()
                .is_some_and(|events| events.iter().any(|value| value == event))
        })
    }

    /// Effective timeout advertised by the connected Gateway provider for `event`, clamped to
    /// `[base_timeout, max_timeout.max(base_timeout)]`.
    pub fn event_timeout(
        &self,
        event: &str,
        base_timeout: Duration,
        max_timeout: Duration,
    ) -> Duration {
        let effective_max = max_timeout.max(base_timeout);
        let state = self
            .inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned");
        state
            .provider
            .as_ref()
            .and_then(|provider| provider.capabilities.event_timeouts_ms.as_ref())
            .and_then(|timeouts| timeouts.get(event))
            .copied()
            .map(|ms| {
                base_timeout
                    .max(Duration::from_millis(u64::from(ms)))
                    .min(effective_max)
            })
            .unwrap_or(base_timeout)
    }

    /// Subscribe to monotonic provider-connect generations.
    pub fn subscribe_connect_generation(&self) -> watch::Receiver<u64> {
        self.inner.connect_generation.subscribe()
    }

    pub fn connect(
        &self,
        capabilities: GatewayHookCapabilities,
    ) -> (GatewayHookProvider, mpsc::Receiver<GatewayHookEvaluation>) {
        let (requests, receiver) = mpsc::channel(self.inner.capacity);
        let mut state = self
            .inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned");
        let displaced = state.provider.take().map(|provider| provider.id);
        if let Some(provider_id) = displaced {
            fail_provider_pending(&mut state, provider_id);
        }
        state.next_provider_id += 1;
        let provider_id = state.next_provider_id;
        state.provider = Some(Provider {
            id: provider_id,
            capabilities,
            requests,
        });
        // Publish strictly after installing `state.provider` while still holding `state` so
        // woken subscribers immediately observe the new provider and never reorder generations.
        // `send_replace` retains the generation even when zero subscribers exist yet.
        self.inner.connect_generation.send_replace(provider_id);
        drop(state);
        (
            GatewayHookProvider {
                bridge: self.clone(),
                provider_id,
            },
            receiver,
        )
    }

    pub async fn evaluate(
        &self,
        request: HookEvaluationRequest,
        timeout: Duration,
    ) -> Result<HookEvaluationResponse, GatewayHookBridgeError> {
        self.evaluate_with_policy(request, timeout, timeout).await.0
    }

    pub async fn evaluate_with_policy(
        &self,
        request: HookEvaluationRequest,
        base_timeout: Duration,
        max_timeout: Duration,
    ) -> (Result<HookEvaluationResponse, GatewayHookBridgeError>, bool) {
        let event = request.event_name();
        let correlation_id = format!("hc_{}", Uuid::new_v4().simple());
        let (result_tx, result_rx) = oneshot::channel();
        let (provider_id, requests, fail_closed, deadline) = {
            let mut state = self
                .inner
                .state
                .lock()
                .expect("Gateway hook bridge poisoned");
            let Some(provider) = state.provider.as_ref() else {
                return (Err(GatewayHookBridgeError::Unavailable), false);
            };
            if provider.capabilities.protocol_version != 1
                || !provider
                    .capabilities
                    .events
                    .iter()
                    .any(|value| value == event)
            {
                return (
                    Err(GatewayHookBridgeError::UnsupportedEvent(event.to_string())),
                    false,
                );
            }
            if provider
                .capabilities
                .active_events
                .as_ref()
                .is_some_and(|active| !active.iter().any(|value| value == event))
            {
                return (
                    Err(GatewayHookBridgeError::NoActiveHooks(event.to_string())),
                    false,
                );
            }
            let fail_closed = provider
                .capabilities
                .fail_closed_events
                .as_ref()
                .is_some_and(|events| events.iter().any(|value| value == event));
            let effective_max = max_timeout.max(base_timeout);
            let deadline = provider
                .capabilities
                .event_timeouts_ms
                .as_ref()
                .and_then(|timeouts| timeouts.get(event))
                .copied()
                .map(|ms| {
                    base_timeout
                        .max(Duration::from_millis(u64::from(ms)))
                        .min(effective_max)
                })
                .unwrap_or(base_timeout);
            let provider_id = provider.id;
            let requests = provider.requests.clone();
            state.pending.insert(
                correlation_id.clone(),
                Pending {
                    provider_id,
                    result: result_tx,
                },
            );
            (provider_id, requests, fail_closed, deadline)
        };

        let mut pending = PendingGuard {
            bridge: self,
            correlation_id: &correlation_id,
            provider_id,
            completed: false,
        };
        let evaluation = GatewayHookEvaluation {
            correlation_id: correlation_id.clone(),
            request,
        };
        if let Err(error) = requests.try_send(evaluation) {
            let err = match error {
                mpsc::error::TrySendError::Full(_) => GatewayHookBridgeError::Backpressure,
                mpsc::error::TrySendError::Closed(_) => GatewayHookBridgeError::Disconnected,
            };
            return (Err(err), fail_closed);
        }

        let result = match tokio::time::timeout(deadline, result_rx).await {
            Ok(Ok(result)) => {
                // The provider removed this entry before sending the result.
                pending.completed = true;
                result
            }
            Ok(Err(_)) => Err(GatewayHookBridgeError::Disconnected),
            Err(_) => Err(GatewayHookBridgeError::TimedOut),
        };
        (result, fail_closed)
    }

    pub fn pending_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned")
            .pending
            .len()
    }

    fn remove_pending(&self, correlation_id: &str, provider_id: u64) {
        let mut state = self
            .inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned");
        if state
            .pending
            .get(correlation_id)
            .is_some_and(|pending| pending.provider_id == provider_id)
        {
            state.pending.remove(correlation_id);
        }
    }

    fn disconnect(&self, provider_id: u64) {
        let mut state = self
            .inner
            .state
            .lock()
            .expect("Gateway hook bridge poisoned");
        if state
            .provider
            .as_ref()
            .is_some_and(|provider| provider.id == provider_id)
        {
            state.provider = None;
            fail_provider_pending(&mut state, provider_id);
        }
    }
}

impl GatewayHookProvider {
    pub fn complete(
        &self,
        correlation_id: String,
        result: Result<HookEvaluationResponse, HookEvaluationFailure>,
    ) -> bool {
        let pending = {
            let mut state = self
                .bridge
                .inner
                .state
                .lock()
                .expect("Gateway hook bridge poisoned");
            if !state
                .pending
                .get(&correlation_id)
                .is_some_and(|pending| pending.provider_id == self.provider_id)
            {
                return false;
            }
            state.pending.remove(&correlation_id)
        };
        pending.is_some_and(|pending| {
            pending
                .result
                .send(result.map_err(GatewayHookBridgeError::Remote))
                .is_ok()
        })
    }
}

impl Drop for GatewayHookProvider {
    fn drop(&mut self) {
        self.bridge.disconnect(self.provider_id);
    }
}

fn fail_provider_pending(state: &mut State, provider_id: u64) {
    let ids = state
        .pending
        .iter()
        .filter_map(|(id, pending)| (pending.provider_id == provider_id).then(|| id.clone()))
        .collect::<Vec<_>>();
    for id in ids {
        if let Some(pending) = state.pending.remove(&id) {
            let _ = pending
                .result
                .send(Err(GatewayHookBridgeError::Disconnected));
        }
    }
}

impl Default for GatewayHookBridge {
    fn default() -> Self {
        Self::new(64)
    }
}
