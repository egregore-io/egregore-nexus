//! Headed gateway bridge.
//!
//! The headed gateway runtime is not driven by tmux keystrokes. Nexus launches the external
//! gateway runtime with a launch-local profile under the machine root that contains the Nexus
//! gateway platform plugin, then talks to that plugin over a launch-local socket. Delivery is
//! one-at-a-time and acked only after the plugin surfaces the message into the gateway turn;
//! streaming comes back as `agent_update` frames.
//! The generated profile also supplies a model-facing Nexus identity hint, so a fresh launch
//! knows its assigned bus name/session before it has seen thread traffic.

mod model_config;

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nexus_common::input_receipt::{matches_input_with_kind, InputReceiptKind};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, WsEvent};
use nexus_dispatch::Bell;
use nexus_harness_core::{HarnessHookRecord, HookRecordPort};
use nexus_harness_hermes::gateway_bridge::{self, BridgeStream};
pub use nexus_harness_hermes::gateway_profile::{
    write_hermes_gateway_profile, write_hermes_gateway_profile_with_mcp_hub, HermesGatewayProfile,
};
use nexus_harness_hermes::hooks as hermes_hooks;
use nexus_pty::{NativeTurnResult, TurnAcceptanceObserver, TurnCompletionEvidence};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::task::JoinHandle;

/// Default bounded timeout for persisting one Hermes gateway lifecycle hook record so a slow or
/// hung [`HookRecordPort`] never stalls the gateway bridge or event relay.
const DEFAULT_HOOK_RECORD_APPEND_TIMEOUT_MS: u64 = 2_000;
/// Default bounded FIFO queue capacity for best-effort observational Hermes lifecycle hook
/// records. Unlike fail-closed permission/elicitation requests, observational audit events drop
/// with explicit diagnostics when saturated rather than blocking live turn delivery.
const DEFAULT_HOOK_RECORD_QUEUE_CAPACITY: usize = 64;

/// Bound gateway startup/subscription independently from model inference.
const ADAPTER_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const INPUT_RECEIPT_TIMEOUT: Duration = Duration::from_secs(30);
/// Keep the gateway lane closed while its provider/model turn is running. This is a lane-readiness
/// bound, not a transport-delivery deadline: delivery settles earlier, when the external gateway
/// adapter reports that it has admitted the message into background processing.
const TURN_COMPLETION_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Default)]
struct BridgeState {
    adapter: Option<BridgeStream>,
    awaiting_id: Option<String>,
    awaiting_text: Option<String>,
    awaiting_receipt_kind: Option<InputReceiptKind>,
    turn_observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    native_started: bool,
    processing_started_id: Option<String>,
    delivered_id: Option<String>,
    completion_guard: Option<(String, OwnedMutexGuard<()>)>,
    model: Option<ModelCapture>,
    config: model_config::ModelConfiguration,
    adapter_owner: Option<uuid::Uuid>,
    model_state_publisher: Option<Arc<dyn Fn(Value) + Send + Sync>>,
    decision_port: Option<Arc<dyn nexus_harness_core::HookDecisionPort>>,
}

/// Receipts and projections from the active adapter use the same FIFO, so a
/// fast terminal result cannot overtake its own processing-start callback.
enum BridgeEvent {
    Projection(WsEvent),
    Accepted(Arc<dyn TurnAcceptanceObserver>),
    Terminal(Arc<dyn TurnAcceptanceObserver>, NativeTurnResult),
}

fn emit_bridge_event(tx: Option<&mpsc::UnboundedSender<BridgeEvent>>, event: BridgeEvent) {
    if let Some(tx) = tx {
        let _ = tx.send(event);
    }
}

struct ModelCapture {
    reporting: nexus_agent::adapter::NativeModelReporting,
    root: Option<String>,
    sequence: u64,
    observed: bool,
}
impl Drop for ModelCapture {
    fn drop(&mut self) {
        self.reporting.sink().revoke();
    }
}

enum ModelAdmitOutcome {
    /// Source was authorized and admitted; emit accepted lifecycle audit.
    Admitted,
    /// Authorized bound source explicitly closed (`source_closed`); tear down capture and emit
    /// lifecycle audit while returning `accepted: false` on the wire.
    ClosedAuthorizedSource,
    /// Frame rejected without tearing down capture; do not emit lifecycle audit.
    Rejected,
    /// Authority violated or revoked (foreign root, closed sink, ended row); tear down capture
    /// and do not emit lifecycle audit.
    Revoked,
}

impl ModelCapture {
    fn admit(&mut self, frame: &Value) -> ModelAdmitOutcome {
        if !self
            .reporting
            .sink()
            .accepts_profile(self.reporting.profile().identity())
        {
            return ModelAdmitOutcome::Revoked;
        }
        let context = &frame["context"];
        if context["platform"] != "nexus"
            || context["user_id"] != "nexus"
            || context["chat_id"] != "nexus"
            || context["chat_type"] != "dm"
            || context["thread_id"] != ""
            || !matches!(
                frame["event"].as_str(),
                Some("agent:start" | "agent:end" | "source_closed")
            )
        {
            return ModelAdmitOutcome::Rejected;
        }
        let Some(sequence) = frame["sequence"]
            .as_u64()
            .filter(|n| *n > self.sequence && *n <= 9_007_199_254_740_991)
        else {
            return ModelAdmitOutcome::Rejected;
        };
        let Some(root) = context["session_id"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 1024)
        else {
            return ModelAdmitOutcome::Rejected;
        };
        if self.root.as_deref().is_some_and(|old| old != root) {
            return ModelAdmitOutcome::Revoked;
        }
        if frame["event"] == "source_closed" {
            return if self.root.as_deref() == Some(root) {
                ModelAdmitOutcome::ClosedAuthorizedSource
            } else {
                ModelAdmitOutcome::Rejected
            };
        }
        if self.root.is_none() {
            if frame["event"] != "agent:start" {
                return ModelAdmitOutcome::Rejected;
            }
            if !self.reporting.sink().bind_native_root(root) {
                return ModelAdmitOutcome::Revoked;
            }
            self.root = Some(root.into());
        }
        self.sequence = sequence;
        if frame["row"].is_null() {
            // The hook selected this root, but could not read its metadata. Replace previous
            // evidence with unknown rather than leaving an old configured value current.
            let update = nexus_contracts::model_report::NativeModelUpdate {
                native_session_id: root.into(),
                field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                value: nexus_contracts::model_report::ModelEvidenceValue::Unknown(
                    nexus_contracts::ModelUnknownReason::AwaitingNativeMetadata,
                ),
            };
            if !self.reporting.sink().observe(update) {
                return ModelAdmitOutcome::Revoked;
            }
            if self
                .publish_usage(
                    root,
                    nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
                )
                .is_err()
                || self
                    .publish_context(
                        root,
                        nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
                    )
                    .is_err()
                || self
                    .publish_quota(
                        root,
                        nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
                    )
                    .is_err()
            {
                return ModelAdmitOutcome::Revoked;
            }
            self.observed = false;
            return ModelAdmitOutcome::Admitted;
        }
        // A native compression may end the captured row before the end hook runs.
        if frame["row"]["id"] == root && !frame["row"]["ended_at"].is_null() {
            return ModelAdmitOutcome::Revoked;
        }
        let Some(update) =
            gateway_bridge::configured_model(&frame["row"], root, nexus_common::now())
        else {
            return ModelAdmitOutcome::Rejected;
        };
        let observed = matches!(
            &update.value,
            nexus_contracts::model_report::ModelEvidenceValue::Observed(_)
        );
        if !self.reporting.sink().observe(update) {
            return ModelAdmitOutcome::Revoked;
        }
        if let Some(nexus_contracts::telemetry::NativeTelemetryUpdate::Usage { value, .. }) =
            gateway_bridge::session_usage(&frame["row"], root, nexus_common::now())
        {
            if self.publish_usage(root, value).is_err() {
                return ModelAdmitOutcome::Revoked;
            }
        }
        self.observed = observed;
        ModelAdmitOutcome::Admitted
    }

    fn publish_usage(
        &self,
        root: &str,
        value: nexus_contracts::telemetry::NativeTelemetryValue<
            nexus_contracts::telemetry::TokenUsageObservation,
        >,
    ) -> Result<(), ()> {
        let Some(capability) = self.reporting.profile().telemetry().map(|p| p.usage()) else {
            return Ok(());
        };
        if capability.capability() != nexus_contracts::ModelEvidenceCapability::Supported {
            return Ok(());
        }
        self.reporting
            .sink()
            .observe_telemetry(nexus_contracts::telemetry::NativeTelemetryUpdate::Usage {
                native_session_id: root.into(),
                value,
            })
            .then_some(())
            .ok_or(())
    }

    fn publish_context(
        &self,
        root: &str,
        value: nexus_contracts::telemetry::NativeTelemetryValue<
            nexus_contracts::telemetry::ContextObservation,
        >,
    ) -> Result<(), ()> {
        let Some(capability) = self.reporting.profile().telemetry().map(|p| p.context()) else {
            return Ok(());
        };
        if capability.capability() != nexus_contracts::ModelEvidenceCapability::Supported {
            return Ok(());
        }
        self.reporting
            .sink()
            .observe_telemetry(nexus_contracts::telemetry::NativeTelemetryUpdate::Context {
                native_session_id: root.into(),
                value,
            })
            .then_some(())
            .ok_or(())
    }

    fn publish_quota(
        &self,
        root: &str,
        value: nexus_contracts::telemetry::NativeTelemetryValue<
            nexus_contracts::telemetry::AccountQuotaObservation,
        >,
    ) -> Result<(), ()> {
        let Some(capability) = self.reporting.profile().telemetry().map(|p| p.quota()) else {
            return Ok(());
        };
        if capability.capability() != nexus_contracts::ModelEvidenceCapability::Supported {
            return Ok(());
        }
        self.reporting
            .sink()
            .observe_telemetry(nexus_contracts::telemetry::NativeTelemetryUpdate::Quota {
                native_session_id: root.into(),
                value,
            })
            .then_some(())
            .ok_or(())
    }

    /// Admit live context and quota snapshots strictly for the already-bound native root.
    /// Never binds a new root or admits foreign/rotated session frames.
    fn admit_telemetry(&mut self, frame: &Value) -> Result<bool, ()> {
        if !self
            .reporting
            .sink()
            .accepts_profile(self.reporting.profile().identity())
        {
            return Err(());
        }
        let Some(root) = self.root.as_deref() else {
            return Ok(false);
        };
        if frame.get("sessionId").and_then(Value::as_str) != Some(root) {
            return Ok(false);
        }
        let now = nexus_common::now();
        let mut emitted = false;
        if let Some(ctx_payload) = frame.get("context") {
            if let Some(nexus_contracts::telemetry::NativeTelemetryUpdate::Context {
                value, ..
            }) = gateway_bridge::session_context(ctx_payload, root, now)
            {
                self.publish_context(root, value)?;
                emitted = true;
            }
        }
        if let Some(quota_payload) = frame.get("quota") {
            if let Some(nexus_contracts::telemetry::NativeTelemetryUpdate::Quota {
                value, ..
            }) = gateway_bridge::session_quota(quota_payload, root, now)
            {
                self.publish_quota(root, value)?;
                emitted = true;
            }
        }
        Ok(emitted)
    }
}

/// Persistent local-socket bridge used by the external gateway adapter plugin.
pub struct HermesGatewayBridge {
    state: Arc<(Mutex<BridgeState>, Condvar)>,
    endpoint: String,
    /// Input lane: held only while one input is written and the external gateway adapter reports
    /// `processing_started`. Operator (Lens) prompts take it ahead of bus input that has not been
    /// written.
    delivery: crate::daemon::input_priority::OperatorFirstLane,
    /// The external gateway treats a new platform message as an interrupt and has no native queue,
    /// so the running turn is held here until its completion callback acks (or the lane-readiness
    /// bound). New input defers while it is held; it is never interrupted.
    turn: Arc<AsyncMutex<()>>,
    event_tx: Option<mpsc::UnboundedSender<BridgeEvent>>,
    hooks: Arc<HookRecorder>,
}

struct QueuedHookRecord {
    record: HarnessHookRecord,
    timeout: Duration,
}

struct HookRecordWorker {
    tx: Option<mpsc::Sender<QueuedHookRecord>>,
    task: Option<JoinHandle<()>>,
}

struct HookRecorder {
    port: OnceLock<Arc<dyn HookRecordPort>>,
    instance_id: String,
    sequence: AtomicU64,
    timeout_ms: AtomicU64,
    queue_capacity: AtomicU64,
    dropped_records: Arc<AtomicU64>,
    worker: Mutex<Option<HookRecordWorker>>,
}

impl HookRecorder {
    fn new() -> Self {
        Self {
            port: OnceLock::new(),
            instance_id: nexus_common::new_binding_id(),
            sequence: AtomicU64::new(0),
            timeout_ms: AtomicU64::new(DEFAULT_HOOK_RECORD_APPEND_TIMEOUT_MS),
            queue_capacity: AtomicU64::new(DEFAULT_HOOK_RECORD_QUEUE_CAPACITY as u64),
            dropped_records: Arc::new(AtomicU64::new(0)),
            worker: Mutex::new(None),
        }
    }

    fn prepare_record(
        &self,
        session: &SessionId,
        event: &'static str,
        payload: Value,
    ) -> Option<(Arc<dyn HookRecordPort>, HarnessHookRecord, Duration)> {
        let port = self.port.get()?.clone();
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let record = hermes_hooks::hermes_gateway_hook_record(
            event,
            &session.0,
            &session.0,
            &self.instance_id,
            seq,
            now_ms(),
            payload,
        )?;
        let timeout = Duration::from_millis(self.timeout_ms.load(Ordering::SeqCst).max(1));
        Some((port, record, timeout))
    }

    /// Enqueue one best-effort observational lifecycle record onto the bridge's single bounded
    /// FIFO audit worker. Preserves arrival order without blocking the gateway socket thread or
    /// live `agent_update` relay; drops with explicit diagnostics when saturated or closed.
    fn enqueue_record(
        &self,
        handle: Option<&tokio::runtime::Handle>,
        session: &SessionId,
        event: &'static str,
        payload: Value,
    ) {
        let Some(handle) = handle else {
            return;
        };
        let Some((port, record, timeout)) = self.prepare_record(session, event, payload) else {
            return;
        };
        let occurrence_id = record.occurrence_id.clone();
        let event_name = record.event.clone();
        let session_id = record.session_id.clone();

        let tx = {
            let mut guard = self.worker.lock().unwrap();
            if guard.is_none() {
                let cap = (self.queue_capacity.load(Ordering::SeqCst) as usize).max(1);
                let (tx, rx) = mpsc::channel::<QueuedHookRecord>(cap);
                let dropped = Arc::clone(&self.dropped_records);
                let task = handle.spawn(run_hermes_hook_record_worker(port, rx, dropped));
                *guard = Some(HookRecordWorker {
                    tx: Some(tx),
                    task: Some(task),
                });
            }
            guard.as_ref().and_then(|w| w.tx.clone())
        };

        let Some(tx) = tx else {
            let dropped = self.dropped_records.fetch_add(1, Ordering::SeqCst) + 1;
            tracing::warn!(
                target: "nexus::hermes_gateway",
                occurrence_id = %occurrence_id,
                event = %event_name,
                session_id = %session_id,
                dropped_total = dropped,
                "dropping hermes gateway observational hook record after worker teardown"
            );
            return;
        };

        if let Err(err) = tx.try_send(QueuedHookRecord { record, timeout }) {
            let dropped = self.dropped_records.fetch_add(1, Ordering::SeqCst) + 1;
            let reason = match err {
                mpsc::error::TrySendError::Full(_) => "queue_full",
                mpsc::error::TrySendError::Closed(_) => "worker_closed",
            };
            tracing::warn!(
                target: "nexus::hermes_gateway",
                occurrence_id = %occurrence_id,
                event = %event_name,
                session_id = %session_id,
                reason,
                dropped_total = dropped,
                "dropping best-effort hermes gateway observational hook record"
            );
        }
    }

    async fn drain(&self, timeout: Duration) -> bool {
        let task = {
            let mut guard = self.worker.lock().unwrap();
            let Some(worker) = guard.as_mut() else {
                return true;
            };
            worker.tx.take();
            worker.task.take()
        };
        let Some(mut task) = task else {
            return true;
        };
        if tokio::time::timeout(timeout, &mut task).await.is_err() {
            task.abort();
            let _ = tokio::time::timeout(Duration::from_millis(50), task).await;
            let dropped = self.dropped_records.fetch_add(1, Ordering::SeqCst) + 1;
            tracing::warn!(
                target: "nexus::hermes_gateway",
                timeout_ms = timeout.as_millis() as u64,
                dropped_total = dropped,
                "timed out draining hermes gateway observational hook worker on teardown"
            );
            return false;
        }
        true
    }
}

impl Drop for HookRecorder {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.worker.lock() {
            if let Some(worker) = guard.as_mut() {
                worker.tx.take();
            }
        }
    }
}

async fn run_hermes_hook_record_worker(
    port: Arc<dyn HookRecordPort>,
    mut rx: mpsc::Receiver<QueuedHookRecord>,
    dropped_records: Arc<AtomicU64>,
) {
    while let Some(item) = rx.recv().await {
        persist_hermes_hook_record(
            Arc::clone(&port),
            item.record,
            item.timeout,
            &dropped_records,
        )
        .await;
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

async fn persist_hermes_hook_record(
    port: Arc<dyn HookRecordPort>,
    record: HarnessHookRecord,
    timeout: Duration,
    dropped_records: &AtomicU64,
) {
    let occurrence_id = record.occurrence_id.clone();
    let event = record.event.clone();
    let session_id = record.session_id.clone();
    match tokio::time::timeout(timeout, port.append_record(record)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            let dropped = dropped_records.fetch_add(1, Ordering::SeqCst) + 1;
            tracing::warn!(
                target: "nexus::hermes_gateway",
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                dropped_total = dropped,
                %error,
                "failed to persist hermes gateway hook record"
            );
        }
        Err(_) => {
            let dropped = dropped_records.fetch_add(1, Ordering::SeqCst) + 1;
            tracing::warn!(
                target: "nexus::hermes_gateway",
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                timeout_ms = timeout.as_millis() as u64,
                dropped_total = dropped,
                "timed out persisting hermes gateway hook record"
            );
        }
    }
}

/// An operator prompt that meets a running gateway turn waits this long for it to finish before
/// it is deferred unwritten. Bounded inside the operator prompt execution budget.
const OPERATOR_TURN_WAIT: Duration = Duration::from_secs(25);
/// Reason returned when gateway input is deferred behind a running turn.
pub(crate) const HERMES_TURN_RUNNING: &str =
    nexus_harness_hermes::gateway_bridge::TURN_RUNNING_DEFER_REASON;

impl HermesGatewayBridge {
    /// Capture model reporting separately from input and visible stream frames.
    pub fn start_observed(
        session: SessionId,
        socket_path: PathBuf,
        token: String,
        events: Arc<dyn EventSink>,
        bell: Bell,
        reporting: nexus_agent::adapter::NativeModelReporting,
    ) -> Result<Arc<Self>, NexusError> {
        let model = ModelCapture {
            reporting,
            root: None,
            sequence: 0,
            observed: false,
        };
        if model.reporting.profile().backend().as_str() != gateway_bridge::MODEL_BACKEND
            || !model
                .reporting
                .sink()
                .accepts_profile(model.reporting.profile().identity())
        {
            return Err(NexusError::Adapter(
                "invalid captured gateway model owner".into(),
            ));
        }
        Self::start_inner(session, socket_path, token, events, bell, Some(model))
    }

    /// Start the local bridge. Unix uses a filesystem socket; Windows uses an ephemeral loopback
    /// TCP listener. One plugin connection is active at a time; a new subscribe
    /// frame supersedes the previous connection.
    pub fn start(
        session: SessionId,
        socket_path: PathBuf,
        token: String,
        events: Arc<dyn EventSink>,
        bell: Bell,
    ) -> Result<Arc<Self>, NexusError> {
        Self::start_inner(session, socket_path, token, events, bell, None)
    }

    fn start_inner(
        session: SessionId,
        socket_path: PathBuf,
        token: String,
        events: Arc<dyn EventSink>,
        bell: Bell,
        model: Option<ModelCapture>,
    ) -> Result<Arc<Self>, NexusError> {
        let (listener, endpoint) = gateway_bridge::bind_bridge_listener(&socket_path)?;
        let state = Arc::new((
            Mutex::new(BridgeState {
                model,
                ..Default::default()
            }),
            Condvar::new(),
        ));
        let handle = tokio::runtime::Handle::try_current().ok();
        let event_tx = handle.as_ref().map(|rt| {
            let (tx, mut rx) = mpsc::unbounded_channel::<BridgeEvent>();
            let sink = events.clone();
            rt.spawn(async move {
                while let Some(event) = rx.recv().await {
                    match event {
                        BridgeEvent::Projection(event) => sink.emit(event).await,
                        BridgeEvent::Accepted(observer) => observer.accepted().await,
                        BridgeEvent::Terminal(observer, result) => {
                            observer.native_result(result).await;
                        }
                    }
                }
            });
            tx
        });
        let hooks = Arc::new(HookRecorder::new());
        let bridge = Arc::new(Self {
            state: state.clone(),
            endpoint,
            delivery: Default::default(),
            turn: Arc::new(AsyncMutex::new(())),
            event_tx: event_tx.clone(),
            hooks: hooks.clone(),
        });
        thread::Builder::new()
            .name(gateway_bridge::bridge_thread_name(&session))
            .spawn(move || {
                for stream in listener.incoming().flatten() {
                    let state = state.clone();
                    let token = token.clone();
                    let session = session.clone();
                    let event_tx = event_tx.clone();
                    let bell = bell.clone();
                    let handle = handle.clone();
                    let hooks = hooks.clone();
                    thread::Builder::new()
                        .name(gateway_bridge::bridge_client_thread_name(&session))
                        .spawn(move || {
                            handle_client(
                                stream, state, token, session, event_tx, bell, handle, hooks,
                            );
                        })
                        .ok();
                }
            })
            .map_err(gateway_bridge::spawn_thread_error)?;
        Ok(bridge)
    }

    /// Connection endpoint passed to the generated gateway adapter plugin.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Attach a [`HookRecordPort`] (`T-209` / `T-341`) to record strictly body-free coarse
    /// Hermes gateway lifecycle events. First attachment wins; subsequent calls are ignored.
    ///
    /// Observational audit records are best-effort and ordered FIFO on a single bounded worker
    /// (separate from live `agent_update` delivery and distinct from fail-closed permission or
    /// elicitation gates).
    pub fn attach_hook_record_port(&self, port: Arc<dyn HookRecordPort>) {
        let _ = self.hooks.port.set(port);
    }

    /// Attach a [`nexus_harness_core::HookDecisionPort`] so Hermes gateway approval requests
    /// flow through the unified Nexus permissions lane.
    pub fn attach_decision_port(&self, port: Arc<dyn nexus_harness_core::HookDecisionPort>) {
        let mut guard = self.state.0.lock().unwrap();
        guard.decision_port = Some(port);
    }

    /// Override the bounded append timeout for [`HookRecordPort`] calls (used in hermetic tests).
    pub fn set_hook_record_timeout(&self, timeout: Duration) {
        let ms = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        self.hooks.timeout_ms.store(ms, Ordering::SeqCst);
    }

    pub fn set_model_state_publisher(&self, publisher: Arc<dyn Fn(Value) + Send + Sync>) {
        let mut guard = self.state.0.lock().unwrap();
        guard.model_state_publisher = Some(publisher);
    }

    #[doc(hidden)]
    pub fn model_state_snapshot(&self) -> Value {
        self.model_state()
    }

    /// Override the bounded FIFO queue capacity for observational hook records before the worker
    /// starts (used in hermetic saturation tests).
    pub fn set_hook_record_queue_capacity(&self, capacity: usize) {
        self.hooks
            .queue_capacity
            .store(capacity.max(1) as u64, Ordering::SeqCst);
    }

    /// Total number of observational hook records dropped due to queue saturation, append error,
    /// timeout, or teardown abort.
    pub fn dropped_hook_records(&self) -> u64 {
        self.hooks.dropped_records.load(Ordering::SeqCst)
    }

    /// Close the observational hook queue and wait up to `timeout` for queued records to finish
    /// persisting in FIFO order, aborting cleanly if the drain budget expires.
    pub async fn drain_hook_records(&self, timeout: Duration) -> bool {
        self.hooks.drain(timeout).await
    }

    /// Synchronous captured-owner exclusion; absence of a row is not live model evidence.
    pub(crate) fn with_current_model_binding<T>(
        &self,
        reporting: &nexus_agent::adapter::NativeModelReporting,
        callback: impl FnOnce(Option<&str>) -> T,
    ) -> Option<T> {
        let guard = self.state.0.lock().unwrap();
        let model = guard.model.as_ref()?;
        if !model.reporting.same_owner(reporting)
            || !model
                .reporting
                .sink()
                .accepts_profile(model.reporting.profile().identity())
        {
            return None;
        }
        Some(callback(if model.observed {
            model.root.as_deref()
        } else {
            None
        }))
    }

    /// Close captured model admission without changing existing input/display completion policy.
    pub(crate) fn revoke_model(&self) {
        self.state.0.lock().unwrap().model.take();
    }

    /// Send a rendered Nexus turn to the connected external gateway adapter and wait until it
    /// reports the turn entered background processing. The lane remains closed until the terminal
    /// callback (or its bounded timeout), but a provider stall after context admission is not
    /// transport loss.
    pub async fn send_rendered_turn(&self, text: &str) -> Result<(), String> {
        self.send_rendered_turn_with_kind(text, InputReceiptKind::exact_prompt(), None)
            .await
    }

    /// Use the same native delivery lane, retaining the observer only for the
    /// bridge-generated input ID. The legacy display stream owns no result.
    pub async fn send_rendered_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        if self.event_tx.is_none() {
            return Err("Hermes native receipt stream is not available".into());
        }
        self.send_rendered_turn_with_kind(text, InputReceiptKind::exact_prompt(), Some(observer))
            .await
    }

    /// Trusted bus-origin variant of [`send_rendered_turn`](Self::send_rendered_turn): expects
    /// bus message IDs carried by the submitted `<nexus-batch>` envelope rather than exact text.
    pub async fn send_bus_rendered_turn(&self, text: &str) -> Result<(), String> {
        self.send_rendered_turn_with_kind(text, InputReceiptKind::bus_from_envelope(text), None)
            .await
    }

    async fn send_rendered_turn_with_kind(
        &self,
        text: &str,
        receipt_kind: InputReceiptKind,
        observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    ) -> Result<(), String> {
        let operator = crate::daemon::input_priority::is_operator_prompt();
        let wait_until = Instant::now() + OPERATOR_TURN_WAIT;
        let (lane, delivery) = loop {
            if self.turn_running() {
                // Never interrupt a running turn and never wait for it while holding the lane.
                if !operator || Instant::now() >= wait_until {
                    return Err(nexus_pty::headed_pre_entry_deferred_error(
                        HERMES_TURN_RUNNING,
                    ));
                }
                let _ = tokio::time::timeout(
                    wait_until.saturating_duration_since(Instant::now()),
                    self.wait_for_turn_idle(),
                )
                .await;
                continue;
            }
            let lane = self.delivery.lock().await;
            match self.turn.clone().try_lock_owned() {
                Ok(turn) => break (lane, turn),
                Err(_) => drop(lane),
            }
        };
        let text = text.to_string();
        let state = self.state.clone();
        let (id, confirmed) = tokio::task::spawn_blocking(move || {
            send_blocking(state, &text, receipt_kind, observer)
        })
        .await
        .map_err(gateway_bridge::worker_panic_error)??;

        let mut delivery = Some(delivery);
        {
            let (lock, _) = &*self.state;
            let mut guard = lock.lock().unwrap();
            if guard.native_started && guard.delivered_id.as_deref() != Some(id.as_str()) {
                guard.completion_guard = Some((
                    id.clone(),
                    delivery
                        .take()
                        .expect(gateway_bridge::ERR_DELIVERY_GUARD_MISSING),
                ));
            }
        }
        drop(delivery);
        // The receipt wait ended. Keep an observed running turn held independently.
        drop(lane);

        let state = self.state.clone();
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(TURN_COMPLETION_TIMEOUT).await;
            let (lock, cv) = &*state;
            let mut guard = lock.lock().unwrap();
            let timed_out = guard
                .completion_guard
                .as_ref()
                .is_some_and(|(guarded_id, _)| guarded_id == &id);
            if timed_out {
                guard.completion_guard.take();
                if guard.awaiting_id.as_deref() == Some(id.as_str()) {
                    guard.awaiting_id = None;
                    guard.awaiting_text = None;
                    guard.awaiting_receipt_kind = None;
                    if let Some(observer) = guard.turn_observer.take() {
                        emit_bridge_event(
                            event_tx.as_ref(),
                            BridgeEvent::Terminal(observer, NativeTurnResult::Unknown),
                        );
                    }
                }
                cv.notify_all();
                tracing::warn!(turn_id = %id, "{}", gateway_bridge::WARN_TURN_READINESS_TIMEOUT);
            }
        });
        if confirmed {
            Ok(())
        } else {
            Err(nexus_pty::headed_delivery_uncertain_error(
                gateway_bridge::ERR_PROCESSING_RECEIPT_ID_MISSING,
            ))
        }
    }

    /// A gateway turn admitted by this bridge is still running (its completion callback has not
    /// acked and the lane-readiness bound has not elapsed).
    pub fn turn_running(&self) -> bool {
        self.turn.try_lock().is_err()
    }

    /// Wait until the running gateway turn finishes.
    pub async fn wait_for_turn_idle(&self) {
        let _ = self.turn.lock().await;
    }

    /// The generated external gateway adapter sends `processing_started` from its lifecycle hook
    /// after the message leaves its platform queue and enters background processing. This is
    /// stronger than terminal input bytes, but deliberately independent from provider/model
    /// completion.
    pub fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::ContextAccepted
    }
}

impl Drop for HermesGatewayBridge {
    fn drop(&mut self) {
        self.revoke_model();
    }
}

fn send_blocking(
    state: Arc<(Mutex<BridgeState>, Condvar)>,
    text: &str,
    receipt_kind: InputReceiptKind,
    observer: Option<Arc<dyn TurnAcceptanceObserver>>,
) -> Result<(String, bool), String> {
    let id = format!(
        "nexus_turn_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default()
    );
    let frame = json!({ "t": "incoming", "id": id, "text": text });
    let (lock, cv) = &*state;
    let mut guard = lock.lock().unwrap();
    let connect_deadline = Instant::now() + ADAPTER_CONNECT_TIMEOUT;
    while guard.adapter.is_none() && Instant::now() < connect_deadline {
        let remaining = connect_deadline.saturating_duration_since(Instant::now());
        let (next, timeout) = cv.wait_timeout(guard, remaining).unwrap();
        guard = next;
        if timeout.timed_out() {
            break;
        }
    }
    let Some(adapter) = guard.adapter.as_mut() else {
        return Err(gateway_bridge::ERR_NO_SUBSCRIBED_ADAPTER.into());
    };
    adapter
        .write_all(format!("{frame}\n").as_bytes())
        .map_err(|error| {
            nexus_pty::headed_delivery_uncertain_error(gateway_bridge::write_failed_error(error))
        })?;
    adapter.flush().map_err(|error| {
        nexus_pty::headed_delivery_uncertain_error(gateway_bridge::flush_failed_error(error))
    })?;
    guard.awaiting_id = Some(id.clone());
    guard.awaiting_text = Some(text.to_owned());
    guard.awaiting_receipt_kind = Some(receipt_kind);
    guard.turn_observer = observer;
    guard.native_started = false;
    guard.processing_started_id = None;
    guard.delivered_id = None;
    let completion_deadline = Instant::now() + INPUT_RECEIPT_TIMEOUT;
    while Instant::now() < completion_deadline {
        let remaining = completion_deadline.saturating_duration_since(Instant::now());
        let (next, timeout) = cv.wait_timeout(guard, remaining).unwrap();
        guard = next;
        if guard.processing_started_id.as_deref() == Some(id.as_str()) {
            return Ok((id, true));
        }
        if timeout.timed_out() || guard.delivered_id.as_deref() == Some(id.as_str()) {
            break;
        }
    }
    if !guard.native_started {
        guard.awaiting_id = None;
        guard.awaiting_receipt_kind = None;
    }
    // Returning an unconfirmed receipt is already an admission error; a
    // subsequent native terminal must never settle a different prompt.
    guard.turn_observer = None;
    guard.awaiting_text = None;
    Ok((id, false))
}

#[allow(clippy::too_many_arguments)]
fn handle_client(
    stream: BridgeStream,
    state: Arc<(Mutex<BridgeState>, Condvar)>,
    token: String,
    session: SessionId,
    event_tx: Option<mpsc::UnboundedSender<BridgeEvent>>,
    bell: Bell,
    handle: Option<tokio::runtime::Handle>,
    hooks: Arc<HookRecorder>,
) {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let connection = uuid::Uuid::new_v4();
    let mut subscribed = false;
    loop {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let Ok(frame) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if frame.get("token").and_then(Value::as_str) != Some(token.as_str()) {
            continue;
        }
        match frame.get("t").and_then(Value::as_str) {
            Some("subscribe") => {
                if let Ok(writer) = reader.get_ref().try_clone() {
                    let superseded = {
                        let (lock, cv) = &*state;
                        let mut guard = lock.lock().unwrap();
                        let superseded =
                            guard.adapter_owner.is_some_and(|owner| owner != connection);
                        if superseded {
                            guard.model.take();
                            guard.config = Default::default();
                            if let Some(observer) = guard.turn_observer.take() {
                                emit_bridge_event(
                                    event_tx.as_ref(),
                                    BridgeEvent::Terminal(observer, NativeTurnResult::Unknown),
                                );
                            }
                        }
                        guard.adapter = Some(writer);
                        guard.adapter_owner = Some(connection);
                        subscribed = true;
                        cv.notify_all();
                        superseded
                    };
                    hooks.enqueue_record(
                        handle.as_ref(),
                        &session,
                        "gateway.subscribed",
                        json!({ "superseded": superseded }),
                    );
                }
            }
            Some("model_catalog" | "model_binding" | "model_config_result") => {
                let notify = {
                    let (lock, changed) = &*state;
                    let mut guard = lock.lock().unwrap();
                    if subscribed && guard.adapter_owner == Some(connection) {
                        if frame["t"] == "model_catalog" {
                            guard.config.register_catalog(&frame["options"]);
                        } else if frame["t"] == "model_binding" {
                            guard.config.bind_root(&frame["sessionId"]);
                        } else if guard
                            .model_root()
                            .is_some_and(|root| frame["sessionId"] == root)
                        {
                            guard.config.accept_receipt(&frame);
                        }
                        changed.notify_all();
                        guard
                            .model_state_publisher
                            .clone()
                            .map(|cb| (cb, model_config::model_state_from_guard(&guard)))
                    } else {
                        None
                    }
                };
                if let Some((cb, snapshot)) = notify {
                    cb(snapshot);
                }
            }
            Some("telemetry") => {
                let mut guard = state.0.lock().unwrap();
                if subscribed && guard.adapter_owner == Some(connection) {
                    if let Some(Err(())) = guard
                        .model
                        .as_mut()
                        .map(|model| model.admit_telemetry(&frame))
                    {
                        guard.model.take();
                    }
                }
            }
            Some("model_source") => {
                let (accepted, audit_admitted) = {
                    let mut guard = state.0.lock().unwrap();
                    match guard.model.as_mut().map(|model| model.admit(&frame)) {
                        Some(ModelAdmitOutcome::Admitted) => (true, true),
                        Some(ModelAdmitOutcome::ClosedAuthorizedSource) => {
                            guard.model.take();
                            (false, true)
                        }
                        Some(ModelAdmitOutcome::Rejected) => (false, false),
                        Some(ModelAdmitOutcome::Revoked) => {
                            guard.model.take();
                            (false, false)
                        }
                        None => (false, false),
                    }
                };
                let _ = writeln!(reader.get_mut(), "{}", json!({"accepted":accepted}));
                // Only emit lifecycle audit records when model_source authority admitted the
                // frame (or closed the authorized bound source); never attribute rejected,
                // foreign-root, revoked, or unowned sources as accepted lifecycle evidence.
                if audit_admitted {
                    if let Some((event_name, payload)) = extract_model_source_hook_metadata(&frame)
                    {
                        hooks.enqueue_record(handle.as_ref(), &session, event_name, payload);
                    }
                }
            }
            Some("processing_started") => {
                if let Some(id) = frame.get("id").and_then(Value::as_str) {
                    let recorded = {
                        let (lock, cv) = &*state;
                        let mut guard = lock.lock().unwrap();
                        let matches = guard.awaiting_text.as_deref().is_some_and(|expected| {
                            let kind = guard
                                .awaiting_receipt_kind
                                .as_ref()
                                .cloned()
                                .unwrap_or_else(InputReceiptKind::exact_prompt);
                            match frame.get("text").and_then(Value::as_str) {
                                Some(text) => matches_input_with_kind(&kind, expected, text),
                                None => !kind.is_bus() && guard.turn_observer.is_none(),
                            }
                        });
                        if guard.adapter_owner == Some(connection)
                            && guard.awaiting_id.as_deref() == Some(id)
                        {
                            guard.native_started = true;
                            if matches {
                                if guard.processing_started_id.as_deref() != Some(id) {
                                    if let Some(observer) = guard.turn_observer.clone() {
                                        emit_bridge_event(
                                            event_tx.as_ref(),
                                            BridgeEvent::Accepted(observer),
                                        );
                                    }
                                }
                                guard.processing_started_id = Some(id.to_string());
                                cv.notify_all();
                            }
                            Some((matches, guard.model_root().map(str::to_owned)))
                        } else {
                            None
                        }
                    };
                    if let Some((matched, native_root)) = recorded {
                        let mut payload = json!({
                            "turnId": id,
                            "matched": matched,
                        });
                        if let Some(root) = native_root {
                            payload["nativeSessionId"] = Value::String(root);
                        }
                        hooks.enqueue_record(
                            handle.as_ref(),
                            &session,
                            "turn.processing_started",
                            payload,
                        );
                    }
                }
            }
            Some("delivered") => {
                if let Some(id) = frame.get("id").and_then(Value::as_str) {
                    let recorded = {
                        let (lock, cv) = &*state;
                        let mut guard = lock.lock().unwrap();
                        if guard.adapter_owner == Some(connection)
                            && guard.awaiting_id.as_deref() == Some(id)
                        {
                            if let Some(observer) = guard.turn_observer.take() {
                                let outcome = if guard.processing_started_id.as_deref() == Some(id)
                                {
                                    match frame["outcome"].as_str() {
                                        Some("success") => NativeTurnResult::Completed,
                                        Some("cancelled") => NativeTurnResult::Cancelled,
                                        Some("failure") => NativeTurnResult::Failed,
                                        _ => NativeTurnResult::Unknown,
                                    }
                                } else {
                                    NativeTurnResult::Unknown
                                };
                                emit_bridge_event(
                                    event_tx.as_ref(),
                                    BridgeEvent::Terminal(observer, outcome),
                                );
                            }
                            // Backward-compatible with an adapter generated by an older daemon: its
                            // terminal receipt is also sufficient context-acceptance evidence.
                            if !guard
                                .awaiting_receipt_kind
                                .as_ref()
                                .is_some_and(InputReceiptKind::is_bus)
                            {
                                guard.processing_started_id = Some(id.to_string());
                            }
                            guard.awaiting_text = None;
                            guard.awaiting_receipt_kind = None;
                            guard.delivered_id = Some(id.to_string());
                            if guard
                                .completion_guard
                                .as_ref()
                                .is_some_and(|(guarded_id, _)| guarded_id == id)
                            {
                                guard.completion_guard.take();
                            }
                            guard.awaiting_id = None;
                            let native_root = guard.model_root().map(str::to_owned);
                            cv.notify_all();
                            Some(native_root)
                        } else {
                            None
                        }
                    };
                    if let Some(native_root) = recorded {
                        let mut payload = json!({ "turnId": id });
                        if let Some(root) = native_root {
                            payload["nativeSessionId"] = Value::String(root);
                        }
                        hooks.enqueue_record(handle.as_ref(), &session, "turn.delivered", payload);
                    }
                }
            }
            Some("approval_request") => {
                let req_id = frame
                    .get("request_id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        format!("hermes:{}:{}", session.0, uuid::Uuid::new_v4().simple())
                    });
                let port = state.0.lock().unwrap().decision_port.clone();
                let decision = if let Some(port) = port {
                    let perm_req = nexus_harness_core::PermissionRequestRecord {
                        request_id: req_id.clone(),
                        session_id: session.0.clone(),
                        runtime_id: session.0.clone(),
                        harness: "hermes".to_string(),
                        mode: nexus_harness_core::HarnessMode::Headed,
                        tool_call_id: frame
                            .get("tool_call_id")
                            .and_then(Value::as_str)
                            .unwrap_or("hermes_approval")
                            .to_string(),
                        tool_title: frame
                            .get("title")
                            .or_else(|| frame.get("command"))
                            .and_then(Value::as_str)
                            .map(|s| s.chars().take(160).collect()),
                        options: vec![
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "allow_once".to_string(),
                                name: "Allow once".to_string(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
                            },
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "reject_once".to_string(),
                                name: "Deny".to_string(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
                            },
                        ],
                        deadline_ms: Some(300_000),
                        raw_input: Some(frame.clone()),
                    };
                    match handle
                        .as_ref()
                        .map(|h| h.block_on(port.request_permission(perm_req)))
                    {
                        Some(Ok(nexus_harness_core::PermissionDecisionOutcome::Selected {
                            option_id,
                            ..
                        })) if option_id == "allow_once" || option_id == "allow_always" => "allow",
                        _ => "deny",
                    }
                } else {
                    "deny"
                };
                let reply = json!({
                    "type": "approval_response",
                    "request_id": req_id,
                    "decision": decision,
                });
                let mut guard = state.0.lock().unwrap();
                if let Some(adapter) = guard.adapter.as_mut() {
                    let _ = writeln!(adapter, "{reply}");
                    let _ = adapter.flush();
                }
            }
            Some("agent_update") => {
                let Some(kind) = agent_update_kind(frame.get("kind").and_then(Value::as_str))
                else {
                    continue;
                };
                let data = frame.get("data").cloned().unwrap_or_else(|| json!({}));
                // Enqueue best-effort observational audit on the ordered FIFO audit worker
                // independently of live `agent_update` relay so slow persistence never reorders
                // or stalls live events (e.g. a later Text overtaking a delayed ToolCall/TurnEnd).
                match kind {
                    AgentUpdateKind::ToolCall => {
                        let native_root = state.0.lock().unwrap().model_root().map(str::to_owned);
                        let metadata = hermes_hooks::sanitize_hermes_tool_metadata(
                            &data,
                            native_root.as_deref(),
                        );
                        hooks.enqueue_record(handle.as_ref(), &session, "tool.call", metadata);
                    }
                    AgentUpdateKind::TurnEnd => {
                        let native_root = state.0.lock().unwrap().model_root().map(str::to_owned);
                        let mut payload = json!({});
                        if let Some(root) = native_root {
                            payload["nativeSessionId"] = Value::String(root);
                        }
                        hooks.enqueue_record(handle.as_ref(), &session, "turn.end", payload);
                    }
                    _ => {}
                }
                let event = WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind,
                    data,
                };
                if kind == AgentUpdateKind::TurnEnd {
                    bell.ring(&session);
                }
                emit_bridge_event(event_tx.as_ref(), BridgeEvent::Projection(event));
            }
            _ => {}
        }
    }
    if subscribed {
        let mut guard = state.0.lock().unwrap();
        if guard.adapter_owner == Some(connection) {
            guard.model.take();
            guard.config = Default::default();
            if let Some(observer) = guard.turn_observer.take() {
                emit_bridge_event(
                    event_tx.as_ref(),
                    BridgeEvent::Terminal(observer, NativeTurnResult::Unknown),
                );
            }
            state.1.notify_all();
        }
    }
}

fn extract_model_source_hook_metadata(frame: &Value) -> Option<(&'static str, Value)> {
    let context = frame.get("context")?;
    if context["platform"] != "nexus"
        || context["user_id"] != "nexus"
        || context["chat_id"] != "nexus"
        || context["chat_type"] != "dm"
        || context["thread_id"] != ""
    {
        return None;
    }
    let event_name = match frame.get("event").and_then(Value::as_str)? {
        "agent:start" => "agent:start",
        "agent:end" => "agent:end",
        "source_closed" => "source_closed",
        _ => return None,
    };
    let root = context
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 1024)?;
    let mut payload = json!({ "nativeSessionId": root });
    if let Some(sequence) = frame.get("sequence").and_then(Value::as_u64) {
        payload["sequence"] = json!(sequence);
    }
    Some((event_name, payload))
}

fn agent_update_kind(kind: Option<&str>) -> Option<AgentUpdateKind> {
    match kind? {
        "user_input" | "userInput" => Some(AgentUpdateKind::UserInput),
        "text" => Some(AgentUpdateKind::Text),
        "thinking" => Some(AgentUpdateKind::Thinking),
        "tool_call" | "toolCall" => Some(AgentUpdateKind::ToolCall),
        "turn_end" | "turnEnd" => Some(AgentUpdateKind::TurnEnd),
        _ => None,
    }
}
