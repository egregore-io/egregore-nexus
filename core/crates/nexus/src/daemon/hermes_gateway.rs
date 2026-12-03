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
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nexus_common::input_receipt::{matches_input_with_kind, InputReceiptKind};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, WsEvent};
use nexus_dispatch::Bell;
use nexus_harness_hermes::gateway_bridge::{self, BridgeStream};
pub use nexus_harness_hermes::gateway_profile::{
    write_hermes_gateway_profile, HermesGatewayProfile,
};
use nexus_pty::TurnCompletionEvidence;
use serde_json::{json, Value};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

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
    native_started: bool,
    processing_started_id: Option<String>,
    delivered_id: Option<String>,
    completion_guard: Option<(String, OwnedMutexGuard<()>)>,
    model: Option<ModelCapture>,
    config: model_config::ModelConfiguration,
    adapter_owner: Option<uuid::Uuid>,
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

impl ModelCapture {
    fn admit(&mut self, frame: &Value) -> Result<bool, ()> {
        if !self
            .reporting
            .sink()
            .accepts_profile(self.reporting.profile().identity())
        {
            return Err(());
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
            return Ok(false);
        }
        let Some(sequence) = frame["sequence"]
            .as_u64()
            .filter(|n| *n > self.sequence && *n <= 9_007_199_254_740_991)
        else {
            return Ok(false);
        };
        let Some(root) = context["session_id"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 1024)
        else {
            return Ok(false);
        };
        if self.root.as_deref().is_some_and(|old| old != root) {
            return Err(());
        }
        if frame["event"] == "source_closed" {
            return if self.root.as_deref() == Some(root) {
                Err(())
            } else {
                Ok(false)
            };
        }
        if self.root.is_none() {
            if frame["event"] != "agent:start" {
                return Ok(false);
            }
            if !self.reporting.sink().bind_native_root(root) {
                return Err(());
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
                return Err(());
            }
            self.publish_usage(
                root,
                nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
            )?;
            self.publish_context(
                root,
                nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
            )?;
            self.publish_quota(
                root,
                nexus_contracts::telemetry::NativeTelemetryValue::Unknown,
            )?;
            self.observed = false;
            return Ok(true);
        }
        // A native compression may end the captured row before the end hook runs.
        if frame["row"]["id"] == root && !frame["row"]["ended_at"].is_null() {
            return Err(());
        }
        let Some(update) =
            gateway_bridge::configured_model(&frame["row"], root, nexus_common::now())
        else {
            return Ok(false);
        };
        let observed = matches!(
            &update.value,
            nexus_contracts::model_report::ModelEvidenceValue::Observed(_)
        );
        if !self.reporting.sink().observe(update) {
            return Err(());
        }
        if let Some(nexus_contracts::telemetry::NativeTelemetryUpdate::Usage { value, .. }) =
            gateway_bridge::session_usage(&frame["row"], root, nexus_common::now())
        {
            self.publish_usage(root, value)?;
        }
        self.observed = observed;
        Ok(true)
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
        let bridge = Arc::new(Self {
            state: state.clone(),
            endpoint,
            delivery: Default::default(),
            turn: Arc::new(AsyncMutex::new(())),
        });
        thread::Builder::new()
            .name(gateway_bridge::bridge_thread_name(&session))
            .spawn(move || {
                for stream in listener.incoming().flatten() {
                    let state = state.clone();
                    let token = token.clone();
                    let session = session.clone();
                    let events = events.clone();
                    let bell = bell.clone();
                    let handle = handle.clone();
                    thread::Builder::new()
                        .name(gateway_bridge::bridge_client_thread_name(&session))
                        .spawn(move || {
                            handle_client(stream, state, token, session, events, bell, handle);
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
        self.send_rendered_turn_with_kind(text, InputReceiptKind::exact_prompt())
            .await
    }

    /// Trusted bus-origin variant of [`send_rendered_turn`](Self::send_rendered_turn): expects
    /// bus message IDs carried by the submitted `<nexus-batch>` envelope rather than exact text.
    pub async fn send_bus_rendered_turn(&self, text: &str) -> Result<(), String> {
        self.send_rendered_turn_with_kind(text, InputReceiptKind::bus_from_envelope(text))
            .await
    }

    async fn send_rendered_turn_with_kind(
        &self,
        text: &str,
        receipt_kind: InputReceiptKind,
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
        let (id, confirmed) =
            tokio::task::spawn_blocking(move || send_blocking(state, &text, receipt_kind))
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
    guard.awaiting_text = None;
    Ok((id, false))
}

fn handle_client(
    stream: BridgeStream,
    state: Arc<(Mutex<BridgeState>, Condvar)>,
    token: String,
    session: SessionId,
    events: Arc<dyn EventSink>,
    bell: Bell,
    handle: Option<tokio::runtime::Handle>,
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
                    let (lock, cv) = &*state;
                    let mut guard = lock.lock().unwrap();
                    if guard.adapter_owner.is_some_and(|owner| owner != connection) {
                        guard.model.take();
                        guard.config = Default::default();
                    }
                    guard.adapter = Some(writer);
                    guard.adapter_owner = Some(connection);
                    subscribed = true;
                    cv.notify_all();
                }
            }
            Some("model_catalog" | "model_binding" | "model_config_result") => {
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
                let accepted = {
                    let mut guard = state.0.lock().unwrap();
                    match guard.model.as_mut().map(|model| model.admit(&frame)) {
                        Some(Ok(accepted)) => accepted,
                        Some(Err(())) => {
                            guard.model.take();
                            false
                        }
                        None => false,
                    }
                };
                let _ = writeln!(reader.get_mut(), "{}", json!({"accepted":accepted}));
            }
            Some("processing_started") => {
                if let Some(id) = frame.get("id").and_then(Value::as_str) {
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
                            None => !kind.is_bus(),
                        }
                    });
                    if guard.adapter_owner == Some(connection)
                        && guard.awaiting_id.as_deref() == Some(id)
                    {
                        guard.native_started = true;
                        if matches {
                            guard.processing_started_id = Some(id.to_string());
                            cv.notify_all();
                        }
                    }
                }
            }
            Some("delivered") => {
                if let Some(id) = frame.get("id").and_then(Value::as_str) {
                    let (lock, cv) = &*state;
                    let mut guard = lock.lock().unwrap();
                    if guard.adapter_owner == Some(connection)
                        && guard.awaiting_id.as_deref() == Some(id)
                    {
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
                        cv.notify_all();
                    }
                }
            }
            Some("agent_update") => {
                let Some(kind) = agent_update_kind(frame.get("kind").and_then(Value::as_str))
                else {
                    continue;
                };
                let data = frame.get("data").cloned().unwrap_or_else(|| json!({}));
                let event = WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind,
                    data,
                };
                if kind == AgentUpdateKind::TurnEnd {
                    bell.ring(&session);
                }
                if let Some(handle) = &handle {
                    let events = events.clone();
                    handle.spawn(async move {
                        events.emit(event).await;
                    });
                }
            }
            _ => {}
        }
    }
    if subscribed {
        let mut guard = state.0.lock().unwrap();
        if guard.adapter_owner == Some(connection) {
            guard.model.take();
            guard.config = Default::default();
            state.1.notify_all();
        }
    }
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
