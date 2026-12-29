//! Harness-neutral live ACP attachment over an existing headed terminal binding.
//!
//! The bridge adds no hooks, receipts or completion evidence of its own:
//! - a prompt is accepted only when the binding's own receipt observer fires (the harness's
//!   native submit record);
//! - a prompt result requires the harness's own correlated terminal receipt, or, for the
//!   existing projection backends, the first native projected turn-end after acceptance;
//! - live updates are the daemon's existing `agent.update` projection of the same records.
//!
//! Unknown outcomes are JSON-RPC errors. Nothing is retried, replayed or inferred from screen
//! text or silence. Product queue/ordering policy is not owned here.
use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;
use nexus_contracts::acp::{AcpMessage, AcpMessageKind};
use nexus_contracts::{
    AcpAttachment, AcpCapabilityProfile, AcpDriverMessage, AcpMessageReceiver, AcpMessageSender,
    AcpPortError, AcpPortResult, AcpRequestResponder, AcpSessionBackend, AcpSessionTarget,
    AgentUpdateKind, OperatorPromptAdmission,
};
use nexus_pty::{NativeTurnResult, TurnAcceptanceObserver};
use serde_json::{json, value::RawValue, Value};
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;

use super::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};

/// Trusted Core startup setting; never supplied by a client, launch request or child.
pub const SETTING: &str = "NEXUS_ACP_HEADED_TERMINAL";
/// Push the harness's natively queued input into its context now.
pub const SEND_QUEUED_NOW: &str = "_nexus/session/send_queued_now";
/// Bounded active-turn stop returning structured proof or failure.
pub const STOP: &str = "_nexus/session/stop";
/// Bounded context compaction (with optional instructions) returning structured outcome.
pub const COMPACT: &str = "_nexus/session/compact";
/// Queue a native model/effort switch through the headed ACP session port.
pub const QUEUE_MODEL_SWITCH: &str = nexus_contracts::headed_models::QUEUE_MODEL_SWITCH;
/// Move an active foreground task into the background when supported by the headed binding.
pub const BACKGROUND_TASK: &str = nexus_contracts::background_ops::NEXUS_SESSION_BACKGROUND_TASK;
/// Reception facts for one pending prompt: `terminal_received`, then `api_accepted`.
pub const RECEPTION: &str = "_nexus/session/reception";
/// Authoritative settlement notification for a bridged permission or elicitation request.
pub const REQUEST_SETTLED: &str = "_nexus/session/request_settled";

const PRIMARY: &str = "primary";
const MAX_FRAMES: usize = 64;
const MAX_PENDING_REQUESTS: usize = 32;
const MAX_PROMPT_BYTES: usize = 128 * 1024;
const MAX_BLOCKS: usize = 16;
const OUTCOME_UNKNOWN: i64 = -32000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadedAcpPolicy {
    Deny,
    ExistingNativePolicy,
}

impl HeadedAcpPolicy {
    pub fn from_setting(value: Option<&str>) -> Result<Self, &'static str> {
        match value {
            None | Some("deny") => Ok(Self::Deny),
            Some("existing-native-policy") => Ok(Self::ExistingNativePolicy),
            Some(_) => Err("NEXUS_ACP_HEADED_TERMINAL must be deny or existing-native-policy"),
        }
    }
}

/// Dispatch lane for a headed prompt. External ACP clients always use `Operator`;
/// daemon-internal dispatch may specify `Bus`, `BusQueued`, or sequenced `Steer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadedPromptKind {
    Operator,
    Bus,
    BusQueued,
    Steer,
}

/// The narrow operations this bridge drives on one captured headed binding.
#[async_trait]
pub trait HeadedTurnPort: Send + Sync {
    /// False once the captured registration was replaced or retired.
    fn is_current(&self) -> bool;
    /// Submit through the existing operator-prompt path. The observer fires only on the
    /// harness's own receipt; the return value is the terminal admission, not acceptance.
    async fn admit_prompt(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<OperatorPromptAdmission, String>;
    /// Submit with an explicit daemon-internal dispatch kind (bus priority, queued bus, or
    /// sequenced interrupt-and-prompt steer). Defaults to [`Self::admit_prompt`].
    async fn admit_prompt_with_kind(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        kind: HeadedPromptKind,
    ) -> Result<OperatorPromptAdmission, String> {
        let _ = kind;
        self.admit_prompt(text, observer).await
    }
    async fn interrupt(&self) -> Result<(), String>;
    async fn stop(&self, deliver_queued: bool) -> Result<nexus_pty::HeadedStopOutcome, String> {
        let _ = deliver_queued;
        self.interrupt().await?;
        Ok(nexus_pty::HeadedStopOutcome::Sent)
    }
    async fn compact(
        &self,
        instructions: Option<&str>,
    ) -> Result<nexus_pty::HeadedCompactOutcome, String> {
        let _ = instructions;
        Err("this terminal backend does not support compact".into())
    }
    async fn send_queued_now(&self) -> Result<bool, String>;
    fn uses_native_result(&self) -> bool {
        false
    }
    fn supports_prompt_controls(&self) -> bool {
        true
    }
    fn supports_background_active_task(&self) -> bool {
        false
    }
    async fn background_active_task(&self) -> Result<bool, String> {
        Err("this terminal backend does not support backgrounding active tasks".into())
    }
    fn supports_model_switch(&self) -> bool {
        false
    }
    async fn queue_model_switch(&self, _params: Value) -> Result<Value, String> {
        Err("this terminal backend does not support model switching".into())
    }
}

/// One open permission or elicitation request owned by the daemon's single-settlement broker.
#[derive(Debug, Clone)]
pub struct HeadedPendingRequest {
    pub request_id: String,
    pub method: String,
    pub session_id: String,
    pub runtime_id: String,
    pub params: Value,
}

/// Live request-lifecycle events observed from the daemon's single-settlement broker.
#[derive(Debug, Clone)]
pub enum HeadedRequestEvent {
    Opened(HeadedPendingRequest),
    Settled {
        request_id: String,
        session_id: String,
        state: String,
        resolved_by: String,
    },
}

/// Terminal error on a live request subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadedRequestStreamError {
    Lagged,
    Closed,
}

/// Harness-neutral reply routed back into the single-settlement broker.
#[derive(Debug, Clone, PartialEq)]
pub enum HeadedRequestReply {
    Permission {
        runtime_id: String,
        outcome: Value,
    },
    Elicitation {
        runtime_id: String,
        action: String,
        content: Option<Value>,
    },
}

/// Broker outcome for one client reply to a bridged permission or elicitation request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadedRequestReplyOutcome {
    /// Broker settled the request, or it had already settled / disappeared (single-settlement).
    SettledOrGone,
    /// Broker refused the reply before any native write (for example, dynamic `requestedSchema`
    /// rejection). The broker offer remains open and unwritten.
    Invalid(String),
    /// Request was detached or durable persistence failed (outcome may be uncertain; never rearm
    /// or replay).
    Failed(String),
}

/// Live stream of broker request events for one attachment.
#[async_trait]
pub trait HeadedRequestStream: Send {
    async fn recv(&mut self) -> Result<HeadedRequestEvent, HeadedRequestStreamError>;
}

/// Harness-neutral bridge over the daemon's single-settlement permission/elicitation broker.
#[async_trait]
pub trait HeadedRequestPort: Send + Sync {
    /// Subscribe BEFORE snapshotting open requests so no transition between snapshot and live
    /// delivery can be lost.
    fn subscribe(
        &self,
        session_id: &str,
    ) -> (Vec<HeadedPendingRequest>, Box<dyn HeadedRequestStream>);
    /// Submit one client answer; single-settlement races (`already_settled`) are handled by the
    /// broker without duplicate writes.
    async fn respond(
        &self,
        session_id: &str,
        request_id: &str,
        reply: HeadedRequestReply,
    ) -> HeadedRequestReplyOutcome;
}

/// Terminal error on a live `agent.update` feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadedUpdateStreamError {
    Lagged,
    Closed,
}

/// Live stream of daemon `GatewayStreamFrame` updates consumed by one headed ACP bridge.
#[async_trait]
pub trait HeadedUpdateFeed: Send {
    async fn recv(&mut self) -> Result<GatewayStreamFrame, HeadedUpdateStreamError>;
}

struct BroadcastUpdateFeed(broadcast::Receiver<GatewayStreamFrame>);

#[async_trait]
impl HeadedUpdateFeed for BroadcastUpdateFeed {
    async fn recv(&mut self) -> Result<GatewayStreamFrame, HeadedUpdateStreamError> {
        match self.0.recv().await {
            Ok(frame) => Ok(frame),
            Err(broadcast::error::RecvError::Lagged(_)) => Err(HeadedUpdateStreamError::Lagged),
            Err(broadcast::error::RecvError::Closed) => Err(HeadedUpdateStreamError::Closed),
        }
    }
}

/// Monotonic per-session `stream_event_id` watermark serialized with publication.
pub type UpdateWatermark = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Live `agent.update` stream paired with its authoritative per-session publication watermark.
pub struct HeadedUpdateSource {
    pub feed: Box<dyn HeadedUpdateFeed>,
    pub watermark: UpdateWatermark,
}

impl HeadedUpdateSource {
    /// Production source backed directly by `GatewayStreamPublisher`, pinning the session's
    /// publication watermark for the attachment's lifetime so churn past the publisher cap cannot
    /// evict its causal floor.
    pub fn from_publisher(publisher: &GatewayStreamPublisher, session_id: &str) -> Self {
        let rx = publisher.subscribe();
        Self::from_publisher_with_feed(publisher, session_id, Box::new(BroadcastUpdateFeed(rx)))
    }

    /// Custom feed paired with a live `GatewayStreamPublisher` watermark pin (e.g. barrier-gated
    /// feeds wrapping a real publisher).
    pub fn from_publisher_with_feed(
        publisher: &GatewayStreamPublisher,
        session_id: &str,
        feed: Box<dyn HeadedUpdateFeed>,
    ) -> Self {
        let pin = publisher.pin_agent_update_watermark(session_id);
        let publisher = publisher.clone();
        let session_id = session_id.to_owned();
        Self {
            feed,
            watermark: Arc::new(move || {
                let _keep_pinned = &pin;
                publisher.latest_agent_update_id(&session_id)
            }),
        }
    }

    /// Custom feed + watermark constructor (e.g. barrier-gated feeds wrapping a real publisher).
    pub fn new(feed: Box<dyn HeadedUpdateFeed>, watermark: UpdateWatermark) -> Self {
        Self { feed, watermark }
    }
}

/// Attach to the existing primary conversation of one headed binding. `updates` pairs a fresh
/// subscription to the daemon's agent.update projection with its publication watermark.
pub fn attach(
    port: Arc<dyn HeadedTurnPort>,
    target: &AcpSessionTarget,
    updates: HeadedUpdateSource,
) -> AcpPortResult<AcpAttachment> {
    attach_with_requests(port, target, updates, None)
}

/// Attach to the existing primary conversation of one headed binding, optionally bridging live
/// daemon permission and elicitation requests (`session/request_permission`, `elicitation/create`)
/// over the same ACP attachment.
pub fn attach_with_requests(
    port: Arc<dyn HeadedTurnPort>,
    target: &AcpSessionTarget,
    updates: HeadedUpdateSource,
    requests: Option<Arc<dyn HeadedRequestPort>>,
) -> AcpPortResult<AcpAttachment> {
    attach_inner(port, target, updates, requests, false)
}

/// Daemon-internal headed attachment that additionally honors `_meta.nexus.dispatchKind`
/// (`bus` / `bus_queued` / `steer`) on `session/prompt`. Never used for external clients.
pub(crate) fn attach_internal_with_requests(
    port: Arc<dyn HeadedTurnPort>,
    target: &AcpSessionTarget,
    updates: HeadedUpdateSource,
    requests: Option<Arc<dyn HeadedRequestPort>>,
) -> AcpPortResult<AcpAttachment> {
    attach_inner(port, target, updates, requests, true)
}

fn attach_inner(
    port: Arc<dyn HeadedTurnPort>,
    target: &AcpSessionTarget,
    updates: HeadedUpdateSource,
    requests: Option<Arc<dyn HeadedRequestPort>>,
    allow_internal_dispatch_kind: bool,
) -> AcpPortResult<AcpAttachment> {
    if target.runtime_id != target.session_id
        || target
            .conversation_id
            .as_deref()
            .is_some_and(|id| id != PRIMARY)
    {
        return Err(AcpPortError::InvalidTarget);
    }
    if !port.is_current() {
        return Err(AcpPortError::StaleBinding);
    }
    let has_requests = requests.is_some();
    let request_sub = requests
        .as_ref()
        .map(|broker| broker.subscribe(&target.session_id.0));
    let HeadedUpdateSource { feed, watermark } = updates;
    let initial_projection_watermark = watermark();
    let scope = Arc::new(Scope {
        port,
        requests,
        watermark,
        session_id: target.session_id.0.clone(),
        runtime_id: target.runtime_id.0.clone(),
        allow_internal_dispatch_kind,
        state: Mutex::new(State {
            last_projected_event_id: initial_projection_watermark,
            ..State::default()
        }),
        changed: Notify::new(),
        retired: CancellationToken::new(),
    });
    tokio::spawn(pump(Arc::downgrade(&scope), feed, scope.retired.clone()));
    if let Some((initial, stream)) = request_sub {
        for req in initial {
            scope.on_request_opened(req);
        }
        tokio::spawn(pump_requests(
            Arc::downgrade(&scope),
            stream,
            scope.retired.clone(),
        ));
    }
    let has_background_task = scope.port.supports_background_active_task();
    let attachment = AcpAttachment::new(
        target.clone(),
        profile(has_requests, has_background_task, scope.port.as_ref()),
        Arc::new(Sender(scope.clone())),
        Box::new(Receiver(scope.clone())),
    )?;
    if !scope.port.is_current() {
        attachment.revoke();
    }
    Ok(attachment)
}

fn profile(
    has_requests: bool,
    has_background_task: bool,
    port: &dyn HeadedTurnPort,
) -> AcpCapabilityProfile {
    let approval_note = if has_requests {
        "Trusted Core existing-native-policy grant required; daemon permission and elicitation requests are bridged via session/request_permission and elicitation/create through the single-settlement broker"
    } else {
        "Trusted Core existing-native-policy grant required; the harness's own UI and policy remain the only approval owner"
    };
    let mut send_methods: std::collections::BTreeSet<String> =
        ["initialize", "session/prompt"].into_iter().map(Into::into).collect();
    if port.supports_prompt_controls() {
        send_methods.extend([
            "session/cancel".into(),
            STOP.into(),
            COMPACT.into(),
            SEND_QUEUED_NOW.into(),
        ]);
    }
    if has_background_task {
        send_methods.insert(BACKGROUND_TASK.into());
    }
    if port.supports_model_switch() {
        send_methods.insert(QUEUE_MODEL_SWITCH.into());
    }
    AcpCapabilityProfile {
        protocol_version: 1,
        backend: AcpSessionBackend::StructuredBridge,
        send_methods,
        limitations: vec![
            approval_note.into(),
            "Existing public primary only; ordered nonempty text blocks only (16 blocks, 128 KiB); no images/config/auth/new/load".into(),
            if port.uses_native_result() {
                "Acceptance and stopReason require separate native receipts matched to this exact prompt".into()
            } else {
                "Acceptance and stopReason require the harness's own submit and turn-end records. Natively queued prompts can share one native turn".into()
            },
            "Updates are the daemon's existing agent.update projection, including manual terminal work; a lagged subscription fails the attachment, never silently drops".into(),
            if port.supports_prompt_controls() {
                "session/cancel sends the harness's interrupt; the prompt reports cancelled only on the following native turn-end record".into()
            } else {
                "This backend does not expose session/cancel or send_queued_now".into()
            },
            "Closing discards disclosure, not native work; delivery failure before acceptance is reported, never retried".into(),
        ],
        live_buffer_capacity: NonZeroUsize::new(MAX_FRAMES).unwrap(),
    }
}

struct Scope {
    port: Arc<dyn HeadedTurnPort>,
    requests: Option<Arc<dyn HeadedRequestPort>>,
    watermark: UpdateWatermark,
    session_id: String,
    runtime_id: String,
    allow_internal_dispatch_kind: bool,
    state: Mutex<State>,
    changed: Notify,
    retired: CancellationToken,
}

#[derive(Default)]
struct State {
    frames: VecDeque<AcpDriverMessage>,
    failure: Option<AcpPortError>,
    closed: bool,
    prompt: Option<Pending>,
    next_prompt: u64,
    /// Highest `stream_event_id` processed for this session on this attachment.
    last_seen_event_id: i64,
    /// Highest event whose frame (if any) has already been enqueued for ACP.
    last_projected_event_id: i64,
    /// Bridged broker requests awaiting a client JSON-RPC response on this attachment.
    pending_requests: HashSet<String>,
    /// Request ids forwarded on this attachment and not yet observed settled.
    forwarded_requests: HashSet<String>,
}

struct BrokerRequestResponder {
    scope: Weak<Scope>,
    requests: Arc<dyn HeadedRequestPort>,
    session_id: String,
    request_id: String,
    method: String,
    runtime_id: String,
    answered: AtomicBool,
}

#[async_trait]
impl AcpRequestResponder for BrokerRequestResponder {
    async fn answer(&self, response: AcpMessage) -> AcpPortResult<()> {
        if self.answered.swap(true, Ordering::AcqRel) {
            return Err(AcpPortError::RequestAlreadyAnswered);
        }
        let Some(scope) = self.scope.upgrade() else {
            return Err(AcpPortError::Closed);
        };
        let still_pending = {
            let mut state = scope.state.lock().unwrap();
            scope.check(&state)?;
            state.pending_requests.remove(&self.request_id)
        };
        if !still_pending {
            // Already settled externally (e.g. terminal or HTTP view): ignore cleanly.
            return Ok(());
        }
        let reply =
            match parse_client_request_reply(&self.method, &self.runtime_id, response.value()) {
                Ok(reply) => reply,
                Err(reason) => {
                    tracing::warn!(
                        session_id = %self.session_id,
                        request_id = %self.request_id,
                        %reason,
                        "headed ACP malformed request result refused; leaving broker offer open"
                    );
                    scope.fail(AcpPortError::InvalidMessageKind);
                    return Err(AcpPortError::InvalidMessageKind);
                }
            };
        match self
            .requests
            .respond(&self.session_id, &self.request_id, reply)
            .await
        {
            HeadedRequestReplyOutcome::SettledOrGone => Ok(()),
            HeadedRequestReplyOutcome::Invalid(reason) => {
                // Broker refused before any native write (e.g. dynamic requestedSchema violation).
                // Do not turn a validation refusal into a native cancellation: fail closed on this
                // attachment so a reconnect resnapshots the still-open offer with a fresh ticket.
                tracing::warn!(
                    session_id = %self.session_id,
                    request_id = %self.request_id,
                    %reason,
                    "headed ACP broker refused invalid request reply; closing attachment"
                );
                scope.fail(AcpPortError::InvalidMessageKind);
                Err(AcpPortError::InvalidMessageKind)
            }
            HeadedRequestReplyOutcome::Failed(reason) => {
                // Uncertain or detached/persistence failure: fail closed, never rearm or replay.
                tracing::warn!(
                    session_id = %self.session_id,
                    request_id = %self.request_id,
                    %reason,
                    "headed ACP request settlement failed"
                );
                scope.fail(AcpPortError::StreamGap);
                Err(AcpPortError::StreamGap)
            }
        }
    }
}

struct Pending {
    /// Exact raw JSON-RPC id lexeme of the client's request.
    id: String,
    /// Attachment-local identity, so a late observer cannot settle a successor prompt.
    serial: u64,
    /// Authoritative publication `stream_event_id` watermark captured at native acceptance.
    /// Watermark for projected `TurnEnd` events. An explicit native result bypasses this fence.
    accepted_after_event_id: Option<i64>,
    native_result: Option<(i64, NativeTurnResult)>,
    cancel_requested: bool,
}

impl Scope {
    fn check(&self, state: &State) -> AcpPortResult<()> {
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        if state.closed || self.retired.is_cancelled() {
            return Err(AcpPortError::Closed);
        }
        if !self.port.is_current() {
            return Err(AcpPortError::StaleBinding);
        }
        Ok(())
    }

    fn fail(&self, error: AcpPortError) {
        let mut state = self.state.lock().unwrap();
        state.frames.clear();
        state.prompt = None;
        state.pending_requests.clear();
        state.forwarded_requests.clear();
        state.failure.get_or_insert(error);
        drop(state);
        self.retired.cancel();
        self.changed.notify_one();
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state.frames.clear();
        state.prompt = None;
        state.pending_requests.clear();
        state.forwarded_requests.clear();
        drop(state);
        self.retired.cancel();
        self.changed.notify_one();
    }

    /// Queue one locally constructed frame, failing the attachment on overflow.
    fn push_locked(&self, state: &mut State, raw: String) -> bool {
        let Ok(message) = AcpMessage::parse(1, &raw) else {
            state.frames.clear();
            state.prompt = None;
            state.pending_requests.clear();
            state.forwarded_requests.clear();
            state.failure.get_or_insert(AcpPortError::StreamGap);
            self.retired.cancel();
            self.changed.notify_one();
            return false;
        };
        self.push_driver_locked(state, AcpDriverMessage::Message(message))
    }

    fn push_driver_locked(&self, state: &mut State, frame: AcpDriverMessage) -> bool {
        if self.check(state).is_err() {
            return false;
        }
        if state.frames.len() >= MAX_FRAMES {
            state.frames.clear();
            state.prompt = None;
            state.pending_requests.clear();
            state.forwarded_requests.clear();
            state.failure.get_or_insert(AcpPortError::StreamGap);
            self.retired.cancel();
            self.changed.notify_one();
            return false;
        }
        state.frames.push_back(frame);
        self.changed.notify_one();
        true
    }

    fn push(&self, raw: String) {
        let mut state = self.state.lock().unwrap();
        self.push_locked(&mut state, raw);
    }

    fn result_locked(&self, state: &mut State, id: &str, result: Value) {
        self.push_locked(
            state,
            format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{result}}}"#),
        );
    }

    fn error_locked(&self, state: &mut State, id: &str, message: &str, data: Value) {
        let error = json!({"code": OUTCOME_UNKNOWN, "message": message, "data": data});
        self.push_locked(
            state,
            format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{error}}}"#),
        );
    }

    fn reception_locked(&self, state: &mut State, id: &str, stage: &str, admission: Option<&str>) {
        let mut params = json!({"sessionId": PRIMARY, "stage": stage});
        if let Ok(request_id) = serde_json::from_str::<Value>(id) {
            params["requestId"] = request_id;
        }
        if let Some(admission) = admission {
            params["admission"] = json!(admission);
        }
        self.push_locked(
            state,
            json!({"jsonrpc": "2.0", "method": RECEPTION, "params": params}).to_string(),
        );
    }

    fn update(&self, update: Value) {
        self.push(
            json!({"jsonrpc": "2.0", "method": "session/update",
                   "params": {"sessionId": PRIMARY, "update": update}})
            .to_string(),
        );
    }

    fn on_agent_update(&self, stream_event_id: i64, kind: AgentUpdateKind, data: &Value) {
        {
            let mut state = self.state.lock().unwrap();
            if self.check(&state).is_err() {
                return;
            }
            if stream_event_id > state.last_seen_event_id {
                state.last_seen_event_id = stream_event_id;
            }
        }
        let text = |session_update: &str| {
            data["text"].as_str().map(|text| {
                json!({"sessionUpdate": session_update, "content": {"type": "text", "text": text}})
            })
        };
        let update = match kind {
            AgentUpdateKind::Text => text("agent_message_chunk"),
            AgentUpdateKind::Thinking => text("agent_thought_chunk"),
            AgentUpdateKind::UserInput => text("user_message_chunk"),
            AgentUpdateKind::ToolCall => tool_call_update(data),
            AgentUpdateKind::Plan => data["entries"]
                .as_array()
                .map(|entries| json!({"sessionUpdate": "plan", "entries": entries})),
            AgentUpdateKind::Commands => data["commands"].as_array().map(|commands| {
                let commands: Vec<_> = commands
                    .iter()
                    .filter_map(|command| {
                        Some(json!({
                            "name": command["name"].as_str()?,
                            "description": command["description"].as_str().unwrap_or(""),
                        }))
                    })
                    .collect();
                json!({"sessionUpdate": "available_commands_update", "availableCommands": commands})
            }),
            AgentUpdateKind::TurnEnd => {
                self.on_turn_end(stream_event_id);
                None
            }
            _ => None,
        };
        if let Some(update) = update {
            // Internal dispatch attachments only read reception/result/turn-end control frames;
            // omitting display `session/update` frames prevents bursts > MAX_FRAMES from tripping
            // `AcpPortError::StreamGap` during prompt delivery.
            if !self.allow_internal_dispatch_kind {
                self.update(update);
            }
        }
        let mut state = self.state.lock().unwrap();
        state.last_projected_event_id = state.last_projected_event_id.max(stream_event_id);
        if state
            .prompt
            .as_ref()
            .is_some_and(|prompt| prompt.native_result.is_some())
        {
            let prompt = state.prompt.take().unwrap();
            state.prompt = self.settle_native_result_locked(&mut state, prompt);
        }
    }

    fn settle_native_result_locked(&self, state: &mut State, prompt: Pending) -> Option<Pending> {
        if self.check(state).is_err() {
            return None;
        }
        let Some((project_through, result)) = prompt.native_result else {
            return Some(prompt);
        };
        if project_through > state.last_projected_event_id {
            return Some(prompt);
        }
        match (prompt.accepted_after_event_id.is_some(), result) {
            (true, NativeTurnResult::Completed | NativeTurnResult::Cancelled) => {
                let stop = if result == NativeTurnResult::Cancelled
                    || (!self.port.uses_native_result() && prompt.cancel_requested)
                {
                    "cancelled"
                } else {
                    "end_turn"
                };
                let response = if self.port.uses_native_result() {
                    json!({"stopReason": stop})
                } else {
                    json!({"stopReason": stop,
                        "_meta": {"nexus": {"evidence": "native-turn-end-record"}}})
                };
                self.result_locked(state, &prompt.id, response);
            }
            (true, NativeTurnResult::Failed) => {
                self.error_locked(state, &prompt.id, "native processing failed", json!({}));
            }
            _ => {
                self.error_locked(state, &prompt.id, "native processing outcome unknown", json!({}));
            }
        }
        None
    }

    fn on_turn_end(&self, stream_event_id: i64) {
        if self.port.uses_native_result() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if self.check(&state).is_err() {
            return;
        }
        // A turn-end published at or before this prompt's acceptance watermark belongs to earlier
        // native work, even if it was still queued in the pump or awaiting the state lock.
        let Some(accepted_after) = state
            .prompt
            .as_ref()
            .and_then(|prompt| prompt.accepted_after_event_id)
        else {
            return;
        };
        if stream_event_id <= accepted_after {
            tracing::debug!(
                session_id = %self.session_id,
                runtime_id = %self.runtime_id,
                transport = "structured-bridge",
                stream_event_id,
                accepted_after,
                "headed ACP ignoring pre-receipt TurnEnd at or below acceptance watermark"
            );
            return;
        }
        let prompt = state.prompt.take().unwrap();
        let stop = if prompt.cancel_requested {
            "cancelled"
        } else {
            "end_turn"
        };
        tracing::info!(
            session_id = %self.session_id,
            runtime_id = %self.runtime_id,
            transport = "structured-bridge",
            msg_id = %prompt.id,
            stage = "prompt",
            action = "turn_end",
            outcome = stop,
            reason = "native-turn-end-record",
            "headed ACP turn completed"
        );
        let result = json!({"stopReason": stop,
            "_meta": {"nexus": {"evidence": "native-turn-end-record"}}});
        self.result_locked(&mut state, &prompt.id, result);
    }

    fn on_request_opened(self: &Arc<Self>, req: HeadedPendingRequest) {
        let Some(requests) = self.requests.clone() else {
            return;
        };
        if req.session_id != self.session_id
            || req.runtime_id != self.runtime_id
            || !matches!(
                req.method.as_str(),
                "session/request_permission" | "elicitation/create"
            )
            || req.request_id.trim().is_empty()
        {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if self.check(&state).is_err() || state.forwarded_requests.contains(&req.request_id) {
            return;
        }
        if state.pending_requests.len() >= MAX_PENDING_REQUESTS {
            state.frames.clear();
            state.prompt = None;
            state.pending_requests.clear();
            state.forwarded_requests.clear();
            state.failure.get_or_insert(AcpPortError::StreamGap);
            drop(state);
            self.retired.cancel();
            self.changed.notify_one();
            return;
        }
        let mut params = req.params;
        if let Some(obj) = params.as_object_mut() {
            if obj.contains_key("sessionId") {
                obj.insert("sessionId".into(), json!(PRIMARY));
            }
        }
        let raw = json!({
            "jsonrpc": "2.0",
            "id": req.request_id,
            "method": req.method,
            "params": params,
        })
        .to_string();
        let Ok(message) = AcpMessage::parse(1, &raw) else {
            state.frames.clear();
            state.prompt = None;
            state.pending_requests.clear();
            state.forwarded_requests.clear();
            state.failure.get_or_insert(AcpPortError::StreamGap);
            drop(state);
            self.retired.cancel();
            self.changed.notify_one();
            return;
        };
        let responder: Arc<dyn AcpRequestResponder> = Arc::new(BrokerRequestResponder {
            scope: Arc::downgrade(self),
            requests,
            session_id: self.session_id.clone(),
            request_id: req.request_id.clone(),
            method: req.method,
            runtime_id: req.runtime_id,
            answered: AtomicBool::new(false),
        });
        if self.push_driver_locked(&mut state, AcpDriverMessage::Request { message, responder }) {
            state.forwarded_requests.insert(req.request_id.clone());
            state.pending_requests.insert(req.request_id);
        }
    }

    fn on_request_settled(
        &self,
        request_id: String,
        session_id: String,
        settlement_state: String,
        resolved_by: String,
    ) {
        if session_id != self.session_id {
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.pending_requests.remove(&request_id);
        if !state.forwarded_requests.remove(&request_id) {
            return;
        }
        let raw = json!({
            "jsonrpc": "2.0",
            "method": REQUEST_SETTLED,
            "params": {
                "sessionId": PRIMARY,
                "requestId": request_id,
                "state": settlement_state,
                "resolvedBy": resolved_by,
            },
        })
        .to_string();
        self.push_locked(&mut state, raw);
    }
}

/// Map a C-TOOL v1 tool-call record to an ACP tool_call_update; unknown statuses are omitted.
fn tool_call_update(data: &Value) -> Option<Value> {
    let id = data["id"]
        .as_str()
        .or_else(|| data["toolCallId"].as_str())?;
    let mut update = json!({"sessionUpdate": "tool_call_update", "toolCallId": id});
    if let Some(title) = data["title"].as_str().or_else(|| data["name"].as_str()) {
        update["title"] = json!(title);
    }
    let status = match data["status"].as_str() {
        Some("pending") => Some("pending"),
        Some("in_progress" | "running" | "started") => Some("in_progress"),
        Some("completed" | "succeeded" | "success") => Some("completed"),
        Some("failed" | "error") => Some("failed"),
        _ => None,
    };
    if let Some(status) = status {
        update["status"] = json!(status);
    }
    for (from, to) in [("input", "rawInput"), ("output", "rawOutput")] {
        if !data[from].is_null() {
            update[to] = data[from].clone();
        }
    }
    Some(update)
}

async fn pump(
    scope: Weak<Scope>,
    mut updates: Box<dyn HeadedUpdateFeed>,
    retired: CancellationToken,
) {
    loop {
        let frame = tokio::select! {
            biased;
            _ = retired.cancelled() => return,
            frame = updates.recv() => frame,
        };
        let Some(scope) = scope.upgrade() else {
            return;
        };
        match frame {
            Ok(GatewayStreamFrame::AgentUpdate {
                session_id,
                stream_event_id,
                kind,
                data,
            }) if session_id == scope.session_id => {
                scope.on_agent_update(stream_event_id, kind, &data)
            }
            Ok(_) => {}
            Err(HeadedUpdateStreamError::Lagged) | Err(HeadedUpdateStreamError::Closed) => {
                scope.fail(AcpPortError::StreamGap);
                return;
            }
        }
    }
}

async fn pump_requests(
    scope: Weak<Scope>,
    mut stream: Box<dyn HeadedRequestStream>,
    retired: CancellationToken,
) {
    loop {
        let event = tokio::select! {
            biased;
            _ = retired.cancelled() => return,
            event = stream.recv() => event,
        };
        let Some(scope) = scope.upgrade() else {
            return;
        };
        match event {
            Ok(HeadedRequestEvent::Opened(req)) => scope.on_request_opened(req),
            Ok(HeadedRequestEvent::Settled {
                request_id,
                session_id,
                state,
                resolved_by,
            }) => scope.on_request_settled(request_id, session_id, state, resolved_by),
            Err(HeadedRequestStreamError::Lagged) | Err(HeadedRequestStreamError::Closed) => {
                scope.fail(AcpPortError::StreamGap);
                return;
            }
        }
    }
}

/// Exact raw lexeme of a top-level member, without reparsing numbers.
fn raw_member(raw: &str, key: &str) -> Option<String> {
    serde_json::from_str::<HashMap<String, Box<RawValue>>>(raw)
        .ok()?
        .get(key)
        .map(|value| value.get().to_owned())
}

/// Ordered nonempty text blocks joined by one LF, or None when anything else is present.
fn prompt_text(params: &Value) -> Option<String> {
    let blocks = params["prompt"].as_array()?;
    if blocks.is_empty() || blocks.len() > MAX_BLOCKS {
        return None;
    }
    let mut parts = Vec::with_capacity(blocks.len());
    for block in blocks {
        let object = block.as_object()?;
        if object.get("type")?.as_str()? != "text"
            || object
                .keys()
                .any(|key| !matches!(key.as_str(), "type" | "text" | "_meta"))
            || object
                .get("annotations")
                .is_some_and(|value| !value.is_null())
        {
            return None;
        }
        let text = object.get("text")?.as_str()?;
        if text.is_empty() {
            return None;
        }
        parts.push(text);
    }
    let text = parts.join("\n");
    (text.len() <= MAX_PROMPT_BYTES && !text.trim().is_empty()).then_some(text)
}

struct Observer {
    scope: Weak<Scope>,
    serial: u64,
}

impl Observer {
    fn with_prompt(&self, apply: impl FnOnce(&Scope, &mut State, Pending) -> Option<Pending>) {
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let mut state = scope.state.lock().unwrap();
        if !state
            .prompt
            .as_ref()
            .is_some_and(|prompt| prompt.serial == self.serial)
        {
            return;
        }
        let prompt = state.prompt.take().unwrap();
        state.prompt = apply(&scope, &mut state, prompt);
    }
}

#[async_trait]
impl TurnAcceptanceObserver for Observer {
    async fn accepted(&self) {
        self.with_prompt(|scope, state, mut prompt| {
            if prompt.accepted_after_event_id.is_none() {
                let watermark = (scope.watermark)().max(state.last_seen_event_id);
                prompt.accepted_after_event_id = Some(watermark);
                let id = prompt.id.clone();
                tracing::info!(
                    session_id = %scope.session_id,
                    runtime_id = %scope.runtime_id,
                    transport = "structured-bridge",
                    msg_id = %id,
                    stage = "prompt",
                    action = "receipt",
                    outcome = "api_accepted",
                    watermark,
                    reason = "native-submit-record",
                    "headed ACP prompt accepted by native record"
                );
                scope.reception_locked(state, &id, "api_accepted", None);
            }
            Some(prompt)
        });
    }

    async fn native_result(&self, result: NativeTurnResult) {
        self.with_prompt(|scope, state, mut prompt| {
            // The native adapter has published its output before this signal,
            // but the ACP subscription may not yet have consumed that output.
            // Use publication only as a delivery barrier, not terminal evidence.
            prompt.native_result.get_or_insert(((scope.watermark)(), result));
            scope.settle_native_result_locked(state, prompt)
        });
    }

    async fn delivery_unknown(&self, reason: &str) {
        self.with_prompt(|scope, state, prompt| {
            if prompt.accepted_after_event_id.is_some() {
                return Some(prompt);
            }
            tracing::warn!(
                session_id = %scope.session_id,
                runtime_id = %scope.runtime_id,
                transport = "structured-bridge",
                msg_id = %prompt.id,
                stage = "prompt",
                action = "receipt",
                outcome = "unknown",
                %reason,
                "headed ACP prompt receipt unknown"
            );
            scope.error_locked(
                state,
                &prompt.id,
                "native receipt was not observed; delivery outcome unknown",
                json!({"reason": reason}),
            );
            None
        });
    }

    /// T-1050: an interrupted Claude turn fires no `Stop` hook, so no `TurnEnd` follows; the
    /// daemon settles it from the transcript's structured interrupted record. That record ends
    /// this prompt as `cancelled`, whether the interrupt came from `session/cancel` or elsewhere.
    async fn input_interrupted(&self, reason: &str, delivered: bool) -> Result<(), String> {
        self.with_prompt(|scope, state, prompt| {
            tracing::info!(
                session_id = %scope.session_id,
                runtime_id = %scope.runtime_id,
                transport = "structured-bridge",
                msg_id = %prompt.id,
                stage = "prompt",
                action = "turn_end",
                outcome = "cancelled",
                cancel_requested = prompt.cancel_requested,
                delivered,
                %reason,
                "headed ACP prompt interrupted by native record"
            );
            let result = json!({"stopReason": "cancelled",
                "_meta": {"nexus": {"evidence": "native-interrupted-record"}}});
            scope.result_locked(state, &prompt.id, result);
            None
        });
        Ok(())
    }
}

struct Sender(Arc<Scope>);

impl Sender {
    fn prompt(&self, id: String, params: &Value) -> AcpPortResult<()> {
        let scope = &self.0;
        let mut state = scope.state.lock().unwrap();
        scope.check(&state)?;
        if params["sessionId"].as_str() != Some(PRIMARY) {
            scope.error_locked(&mut state, &id, "unknown sessionId", json!({}));
            return Ok(());
        }
        let Some(text) = prompt_text(params) else {
            scope.error_locked(
                &mut state,
                &id,
                "only ordered nonempty text blocks are supported by this attachment",
                json!({}),
            );
            return Ok(());
        };
        if state.prompt.is_some() {
            scope.error_locked(
                &mut state,
                &id,
                "a prompt is already pending on this attachment",
                json!({}),
            );
            return Ok(());
        }
        state.next_prompt += 1;
        let serial = state.next_prompt;
        state.prompt = Some(Pending {
            id: id.clone(),
            serial,
            accepted_after_event_id: None,
            native_result: None,
            cancel_requested: false,
        });
        drop(state);
        let dispatch_kind = if scope.allow_internal_dispatch_kind {
            match params
                .get("_meta")
                .and_then(|m| m.get("nexus"))
                .and_then(|n| n.get("dispatchKind"))
                .and_then(Value::as_str)
            {
                Some("bus") => HeadedPromptKind::Bus,
                Some("bus_queued") => HeadedPromptKind::BusQueued,
                Some("steer") => HeadedPromptKind::Steer,
                _ => HeadedPromptKind::Operator,
            }
        } else {
            HeadedPromptKind::Operator
        };
        let weak = Arc::downgrade(scope);
        let port = scope.port.clone();
        tokio::spawn(async move {
            let observer = Arc::new(Observer {
                scope: weak.clone(),
                serial,
            });
            let admitted = port
                .admit_prompt_with_kind(&text, observer.clone(), dispatch_kind)
                .await;
            observer.with_prompt(|scope, state, prompt| match admitted {
                Ok(admission) => {
                    let admission = match admission {
                        OperatorPromptAdmission::Submitted => "submitted",
                        OperatorPromptAdmission::NativeQueued => "native_queued",
                        OperatorPromptAdmission::Written => "written",
                    };
                    let id = prompt.id.clone();
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "prompt",
                        action = "admit",
                        outcome = admission,
                        reason = "terminal-admitted",
                        "headed ACP prompt admitted to terminal"
                    );
                    if prompt.accepted_after_event_id.is_none() {
                        scope.reception_locked(state, &id, "terminal_received", Some(admission));
                    }
                    Some(prompt)
                }
                Err(_) if prompt.accepted_after_event_id.is_some() => Some(prompt),
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %prompt.id,
                        stage = "prompt",
                        action = "admit",
                        outcome = "failed",
                        %reason,
                        "headed ACP prompt admission failed"
                    );
                    scope.error_locked(
                        state,
                        &prompt.id,
                        "headed delivery failed before the harness recorded the prompt",
                        json!({"reason": reason}),
                    );
                    None
                }
            });
        });
        Ok(())
    }

    fn send_queued_now(&self, id: String) {
        let weak = Arc::downgrade(&self.0);
        let port = self.0.port.clone();
        tokio::spawn(async move {
            let outcome = port.send_queued_now().await;
            let Some(scope) = weak.upgrade() else {
                return;
            };
            let mut state = scope.state.lock().unwrap();
            match outcome {
                Ok(true) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "send_queued_now",
                        outcome = "sent",
                        reason = "native-queue-pushed",
                        "headed ACP send_queued_now sent"
                    );
                    scope.result_locked(&mut state, &id, json!({"outcome": "sent"}));
                }
                Ok(false) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "send_queued_now",
                        outcome = "not_sent",
                        reason = "no-queued-input",
                        "headed ACP send_queued_now no-op"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "not_sent", "reason": "no natively queued input is visible"}),
                    );
                }
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "send_queued_now",
                        outcome = "failed",
                        %reason,
                        "headed ACP send_queued_now failed"
                    );
                    scope.error_locked(
                        &mut state,
                        &id,
                        "send now was not performed",
                        json!({"outcome": "not_sent", "reason": reason}),
                    );
                }
            }
        });
    }

    fn background_task(&self, id: String, params: &Value) -> AcpPortResult<()> {
        if !self.0.port.supports_background_active_task() {
            return Err(AcpPortError::UnsupportedMethod);
        }
        if params["sessionId"].as_str() != Some(PRIMARY) {
            let mut state = self.0.state.lock().unwrap();
            self.0
                .error_locked(&mut state, &id, "unknown sessionId", json!({}));
            return Ok(());
        }
        let weak = Arc::downgrade(&self.0);
        let port = self.0.port.clone();
        tokio::spawn(async move {
            let outcome = port.background_active_task().await;
            let Some(scope) = weak.upgrade() else {
                return;
            };
            let mut state = scope.state.lock().unwrap();
            match outcome {
                Ok(true) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "background_task",
                        outcome = "sent",
                        reason = "background-key-sent",
                        "headed ACP background_task sent"
                    );
                    scope.result_locked(&mut state, &id, json!({"outcome": "sent"}));
                }
                Ok(false) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "background_task",
                        outcome = "not_sent",
                        reason = "no-active-turn",
                        "headed ACP background_task no-op"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "not_sent", "reason": "no active turn is running"}),
                    );
                }
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "background_task",
                        outcome = "failed",
                        %reason,
                        "headed ACP background_task failed"
                    );
                    scope.error_locked(
                        &mut state,
                        &id,
                        "background task was not performed",
                        json!({"outcome": "not_sent", "reason": reason}),
                    );
                }
            }
        });
        Ok(())
    }

    fn stop(&self, id: String, params: &Value) -> AcpPortResult<()> {
        if params["sessionId"].as_str() != Some(PRIMARY) {
            let mut state = self.0.state.lock().unwrap();
            self.0
                .error_locked(&mut state, &id, "unknown sessionId", json!({}));
            return Ok(());
        }
        if let Some(prompt) = self.0.state.lock().unwrap().prompt.as_mut() {
            prompt.cancel_requested = true;
        }
        let deliver_queued = self.0.allow_internal_dispatch_kind
            && params["deliverQueued"].as_bool().unwrap_or(false);
        let weak = Arc::downgrade(&self.0);
        let port = self.0.port.clone();
        tokio::spawn(async move {
            let outcome = port.stop(deliver_queued).await;
            let Some(scope) = weak.upgrade() else {
                return;
            };
            let mut state = scope.state.lock().unwrap();
            match outcome {
                Ok(nexus_pty::HeadedStopOutcome::Stopped { evidence }) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "stop",
                        outcome = "stopped",
                        %evidence,
                        "headed ACP stop confirmed"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "stopped", "evidence": evidence}),
                    );
                }
                Ok(nexus_pty::HeadedStopOutcome::AlreadyIdle) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "stop",
                        outcome = "idle",
                        "headed ACP stop already idle"
                    );
                    scope.result_locked(&mut state, &id, json!({"outcome": "idle"}));
                }
                Ok(nexus_pty::HeadedStopOutcome::Sent) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "stop",
                        outcome = "sent",
                        "headed ACP stop sent"
                    );
                    scope.result_locked(&mut state, &id, json!({"outcome": "sent"}));
                }
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "stop",
                        outcome = "failed",
                        %reason,
                        "headed ACP stop failed"
                    );
                    scope.error_locked(
                        &mut state,
                        &id,
                        "stop failed",
                        json!({"outcome": "failed", "reason": reason}),
                    );
                }
            }
        });
        Ok(())
    }

    fn compact(&self, id: String, params: &Value) -> AcpPortResult<()> {
        if params["sessionId"].as_str() != Some(PRIMARY) {
            let mut state = self.0.state.lock().unwrap();
            self.0
                .error_locked(&mut state, &id, "unknown sessionId", json!({}));
            return Ok(());
        }
        let instructions = params
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let weak = Arc::downgrade(&self.0);
        let port = self.0.port.clone();
        tokio::spawn(async move {
            let outcome = port.compact(instructions.as_deref()).await;
            let Some(scope) = weak.upgrade() else {
                return;
            };
            let mut state = scope.state.lock().unwrap();
            match outcome {
                Ok(nexus_pty::HeadedCompactOutcome::Compacted { evidence }) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "compact",
                        outcome = "done",
                        %evidence,
                        "headed ACP compact completed"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "done", "evidence": evidence}),
                    );
                }
                Ok(nexus_pty::HeadedCompactOutcome::Started { evidence }) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "compact",
                        outcome = "started",
                        %evidence,
                        "headed ACP compact started"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "started", "evidence": evidence}),
                    );
                }
                Ok(nexus_pty::HeadedCompactOutcome::Unknown { reason }) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "compact",
                        outcome = "unknown",
                        %reason,
                        "headed ACP compact ended without native sign"
                    );
                    scope.result_locked(
                        &mut state,
                        &id,
                        json!({"outcome": "unknown", "reason": reason}),
                    );
                }
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "compact",
                        outcome = "failed",
                        %reason,
                        "headed ACP compact failed"
                    );
                    scope.error_locked(
                        &mut state,
                        &id,
                        "compact failed",
                        json!({"outcome": "failed", "reason": reason}),
                    );
                }
            }
        });
        Ok(())
    }

    fn queue_model_switch(&self, id: String, params: &Value) -> AcpPortResult<()> {
        if !self.0.port.supports_model_switch() {
            return Err(AcpPortError::UnsupportedMethod);
        }
        let session_id = params.get("sessionId").and_then(Value::as_str);
        if session_id.is_some_and(|s| s != PRIMARY && s != self.0.session_id) {
            let mut state = self.0.state.lock().unwrap();
            self.0
                .error_locked(&mut state, &id, "unknown sessionId", json!({}));
            return Ok(());
        }
        let mut forwarded = params.clone();
        if let Some(obj) = forwarded.as_object_mut() {
            obj.insert("sessionId".into(), json!(self.0.session_id));
        }
        let weak = Arc::downgrade(&self.0);
        let port = self.0.port.clone();
        tokio::spawn(async move {
            let outcome = port.queue_model_switch(forwarded).await;
            let Some(scope) = weak.upgrade() else {
                return;
            };
            let mut state = scope.state.lock().unwrap();
            match outcome {
                Ok(result) => {
                    tracing::info!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "queue_model_switch",
                        outcome = "queued",
                        "headed ACP model switch queued"
                    );
                    scope.result_locked(&mut state, &id, result);
                }
                Err(reason) => {
                    tracing::warn!(
                        session_id = %scope.session_id,
                        runtime_id = %scope.runtime_id,
                        transport = "structured-bridge",
                        msg_id = %id,
                        stage = "control",
                        action = "queue_model_switch",
                        outcome = "failed",
                        %reason,
                        "headed ACP model switch failed"
                    );
                    scope.error_locked(
                        &mut state,
                        &id,
                        "model switch failed",
                        json!({"outcome": "failed", "reason": reason}),
                    );
                }
            }
        });
        Ok(())
    }

    fn cancel(&self, params: &Value) {
        if params["sessionId"].as_str() != Some(PRIMARY) {
            return;
        }
        if let Some(prompt) = self.0.state.lock().unwrap().prompt.as_mut() {
            prompt.cancel_requested = true;
        }
        let port = self.0.port.clone();
        let session_id = self.0.session_id.clone();
        let runtime_id = self.0.runtime_id.clone();
        tokio::spawn(async move {
            match port.stop(false).await {
                Ok(outcome) => tracing::info!(
                    %session_id,
                    %runtime_id,
                    transport = "structured-bridge",
                    stage = "control",
                    action = "cancel",
                    ?outcome,
                    "headed ACP cancel completed"
                ),
                Err(reason) => tracing::warn!(
                    %session_id,
                    %runtime_id,
                    transport = "structured-bridge",
                    stage = "control",
                    action = "cancel",
                    outcome = "failed",
                    %reason,
                    "headed ACP cancel: native interrupt failed"
                ),
            }
        });
    }
}

fn parse_client_request_reply(
    method: &str,
    runtime_id: &str,
    response: &Value,
) -> Result<HeadedRequestReply, &'static str> {
    if response.get("error").is_some() {
        return match method {
            "session/request_permission" => Ok(HeadedRequestReply::Permission {
                runtime_id: runtime_id.to_owned(),
                outcome: json!({"outcome": "cancelled"}),
            }),
            "elicitation/create" => Ok(HeadedRequestReply::Elicitation {
                runtime_id: runtime_id.to_owned(),
                action: "cancel".to_string(),
                content: None,
            }),
            _ => Err("unsupported request method"),
        };
    }
    let result = response
        .get("result")
        .filter(|v| v.is_object())
        .ok_or("response missing result object")?;
    match method {
        "session/request_permission" => {
            let outcome = result
                .get("outcome")
                .filter(|o| o.is_object())
                .cloned()
                .ok_or("permission result missing outcome object")?;
            Ok(HeadedRequestReply::Permission {
                runtime_id: runtime_id.to_owned(),
                outcome,
            })
        }
        "elicitation/create" => {
            let action = result
                .get("action")
                .and_then(Value::as_str)
                .filter(|s| matches!(*s, "accept" | "decline" | "cancel"))
                .map(str::to_owned)
                .ok_or("elicitation result missing valid action")?;
            let content = result.get("content").cloned();
            Ok(HeadedRequestReply::Elicitation {
                runtime_id: runtime_id.to_owned(),
                action,
                content,
            })
        }
        _ => Err("unsupported request method"),
    }
}

#[async_trait]
impl AcpMessageSender for Sender {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.0.check(&self.0.state.lock().unwrap())?;
        let params = message.value()["params"].clone();
        match (message.kind(), message.method()) {
            (AcpMessageKind::Request, Some(method)) => {
                let id =
                    raw_member(message.raw_json(), "id").ok_or(AcpPortError::InvalidMessageKind)?;
                match method {
                    "initialize" => {
                        let mut extensions = vec![RECEPTION];
                        if self.0.port.supports_prompt_controls() {
                            extensions.insert(0, COMPACT);
                            extensions.insert(0, STOP);
                            extensions.insert(0, SEND_QUEUED_NOW);
                        }
                        if self.0.port.supports_background_active_task() {
                            extensions.push(BACKGROUND_TASK);
                        }
                        if self.0.port.supports_model_switch() {
                            extensions.push(QUEUE_MODEL_SWITCH);
                        }
                        if self.0.requests.is_some() {
                            extensions.push(REQUEST_SETTLED);
                        }
                        let result = json!({
                            "protocolVersion": 1,
                            "agentCapabilities": {
                                "loadSession": false,
                                "promptCapabilities": {"image": false, "audio": false, "embeddedContext": false},
                                "mcpCapabilities": {"http": false, "sse": false},
                                "sessionCapabilities": {},
                            },
                            "authMethods": [],
                            "agentInfo": {"name": "nexus-headed-terminal-bridge",
                                          "version": env!("CARGO_PKG_VERSION")},
                            "_meta": {"nexus": {"extensions": extensions}},
                        });
                        let mut state = self.0.state.lock().unwrap();
                        self.0.result_locked(&mut state, &id, result);
                        Ok(())
                    }
                    "session/prompt" => self.prompt(id, &params),
                    STOP if self.0.port.supports_prompt_controls() => self.stop(id, &params),
                    COMPACT if self.0.port.supports_prompt_controls() => {
                        self.compact(id, &params)
                    }
                    SEND_QUEUED_NOW if self.0.port.supports_prompt_controls() => {
                        self.send_queued_now(id);
                        Ok(())
                    }
                    BACKGROUND_TASK => self.background_task(id, &params),
                    QUEUE_MODEL_SWITCH => self.queue_model_switch(id, &params),
                    _ => Err(AcpPortError::UnsupportedMethod),
                }
            }
            (AcpMessageKind::Notification, Some("session/cancel")) if self.0.port.supports_prompt_controls() => {
                self.cancel(&params);
                Ok(())
            }
            (AcpMessageKind::Notification, _) => Err(AcpPortError::UnsupportedMethod),
            _ => Err(AcpPortError::InvalidMessageKind),
        }
    }

    fn revoke(&self) {
        self.0.close();
    }

    async fn close(&self) -> AcpPortResult<()> {
        self.0.close();
        Ok(())
    }
}

struct Receiver(Arc<Scope>);

#[async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        loop {
            let changed = self.0.changed.notified();
            {
                let mut state = self.0.state.lock().unwrap();
                if let Some(error) = &state.failure {
                    return Err(error.clone());
                }
                if let Some(frame) = state.frames.pop_front() {
                    return Ok(Some(frame));
                }
                if state.closed || self.0.retired.is_cancelled() || !self.0.port.is_current() {
                    return Ok(None);
                }
            }
            changed.await;
        }
    }
}
