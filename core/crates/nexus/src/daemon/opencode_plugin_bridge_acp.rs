//! Text-only ACP mapping over the existing plugin queue. No native process, retry,
//! permission owner, or per-turn task is created here. Reservations stay attached
//! to dispatched work after reader revocation, until callback/timeout/source EOF.
use super::*;
use nexus_contracts::{
    acp::{AcpMessage, AcpMessageKind},
    AcpAttachment, AcpCapabilityProfile, AcpDriverMessage, AcpMessageReceiver, AcpMessageSender,
    AcpPortError, AcpPortResult, AcpSessionBackend, AcpSessionTarget,
};
use serde_json::value::RawValue;
use std::{num::NonZeroUsize, sync::Weak};

const WIRE_LIMIT: usize = 128 * 1024;
const RESERVATION: usize = 4 * 1024 * 1024;
const MAX_OPERATIONS: usize = 8;
const MAX_FRAMES: usize = 64;
const MAX_PARTS: usize = 16;

#[derive(Default)]
pub(super) struct Budget {
    operations: usize,
    frames: usize,
    message_clock: u64,
}
struct Reservation(Arc<Mutex<Budget>>);
impl Drop for Reservation {
    fn drop(&mut self) {
        self.0.lock().unwrap().operations -= 1;
    }
}
struct Frame {
    message: AcpMessage,
    operation: Arc<Operation>,
}
impl Drop for Frame {
    fn drop(&mut self) {
        self.operation.reservation.0.lock().unwrap().frames -= 1;
    }
}
#[derive(Default)]
struct Inbox {
    frames: VecDeque<Frame>,
    failure: Option<AcpPortError>,
    closed: bool,
    initialized: bool,
}
pub(super) struct Scope {
    bridge: Weak<BridgeState>,
    root: String,
    inbox: Mutex<Inbox>,
    changed: Notify,
    retired: AtomicBool,
}
pub(super) struct Operation {
    scope: Arc<Scope>,
    request: AcpMessage,
    binding: NativeInputBinding,
    parts: Value,
    reservation: Reservation,
    result_reading: AtomicBool,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct NativePrompt {
    #[serde(flatten)]
    pub binding: NativeInputBinding,
    parts: Value,
    timeout_ms: u64,
}
impl Operation {
    pub(super) fn is_retired(&self) -> bool {
        self.scope.retired.load(Ordering::SeqCst)
            // Only cheap captured-owner/bridge gates belong under Turns. Native
            // health probes notify retirement through the existing PTY owner.
            || self.scope.bridge.upgrade().is_none_or(|bridge| !current(&bridge))
    }
    pub(super) fn native(&self) -> NativePrompt {
        NativePrompt {
            binding: self.binding.clone(),
            parts: self.parts.clone(),
            timeout_ms: self
                .scope
                .bridge
                .upgrade()
                .map(|s| s.turn_timeout.as_millis().min(u64::MAX as u128) as u64)
                .unwrap_or(1),
        }
    }
    pub(super) fn error(self: &Arc<Self>, message: &str, evidence: Option<Value>) {
        let Some(id) = field(self.request.raw_json(), "id") else {
            self.scope.fail(AcpPortError::InvalidMessageKind);
            return;
        };
        let raw = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32004,"message":{},"data":{}}}}}"#,
            quoted(message),
            evidence.unwrap_or(Value::Null)
        );
        self.scope.emit(self.clone(), vec![raw]);
    }
    fn finish(self: &Arc<Self>, status: u16, raw: &str) {
        if raw.len() > WIRE_LIMIT {
            self.scope.fail(AcpPortError::StreamGap);
            return;
        }
        // Validate unique keys and exact numbers via the shared lossless boundary.
        // This is native HTTP evidence, not native ACP protocol transparency.
        let wrapped =
            format!(r#"{{"jsonrpc":"2.0","method":"_nexus/native-final","params":{raw}}}"#);
        let parsed = AcpMessage::parse(1, &wrapped).ok();
        let native = parsed.as_ref().map(|m| &m.value()["params"]);
        let evidence = || json!({"nexus":{"opencodeNative":{"httpStatus":status,"rawHttpBody":raw,"source":"synchronous-native-HTTP-final-response"}}});
        let Some(native) = native else {
            self.error("native outcome unknown", Some(evidence()));
            return;
        };
        let info = &native["info"];
        let parts = native["parts"].as_array();
        let mut part_ids = HashSet::new();
        let owned = status == 200
            && info["role"] == "assistant"
            && info["sessionID"].as_str() == Some(self.binding.session_id.as_str())
            && info["parentID"].as_str() == Some(self.binding.message_id.as_str())
            && info["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("msg_") && id.len() <= 512)
            && info["time"]["completed"]
                .as_u64()
                .is_some_and(|n| n > 0 && n <= 9_007_199_254_740_991)
            && parts.is_some_and(|parts| {
                parts.len() <= MAX_PARTS
                    && parts.iter().all(|part| {
                        part["sessionID"] == info["sessionID"]
                            && part["messageID"] == info["id"]
                            && part["id"].as_str().is_some_and(|id| {
                                !id.is_empty() && id.len() <= 512 && part_ids.insert(id)
                            })
                    })
            });
        if !owned {
            self.error("native outcome unknown", Some(evidence()));
            return;
        }
        if info.get("error").is_some_and(|e| !e.is_null()) {
            self.error("native turn failed", Some(evidence()));
            return;
        }
        let finish = match info["finish"].as_str() {
            Some("stop") => "end_turn",
            Some("length") => "max_tokens",
            _ => {
                self.error("native outcome unknown", Some(evidence()));
                return;
            }
        };
        let Some(id) = field(self.request.raw_json(), "id") else {
            self.scope.fail(AcpPortError::InvalidMessageKind);
            return;
        };
        let mut frames = Vec::new();
        // Returned final parts only: never pretend these are live token events.
        for part in parts.unwrap() {
            let update = match part["type"].as_str() {
                Some("text") => {
                    let Some(text) = part["text"].as_str() else {
                        self.error("native outcome unknown", Some(evidence()));
                        return;
                    };
                    json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":text}})
                }
                Some("tool") => {
                    let (Some(call), Some(tool), Some(state)) = (
                        part["callID"].as_str(),
                        part["tool"].as_str(),
                        part["state"].as_object(),
                    ) else {
                        self.error("native outcome unknown", Some(evidence()));
                        return;
                    };
                    let status = match state.get("status").and_then(Value::as_str) {
                        Some("completed") => "completed",
                        Some("error") => "failed",
                        _ => {
                            self.error("native outcome unknown", Some(evidence()));
                            return;
                        }
                    };
                    let mut update = json!({"sessionUpdate":"tool_call","toolCallId":call,"title":tool,"kind":"other","status":status});
                    if let Some(input) = state.get("input") {
                        update["rawInput"] = input.clone();
                    }
                    if let Some(output) = state.get("output").or_else(|| state.get("error")) {
                        update["rawOutput"] = output.clone();
                    }
                    update
                }
                _ => continue, // Unknown native kinds remain in exact final evidence.
            };
            frames.push(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":update,"_meta":{"nexus":{"source":"final-response-parts-not-live-streaming"}}}}).to_string());
        }
        let request_meta = field(self.request.raw_json(), "params")
            .and_then(|p| field(p, "_meta"))
            .unwrap_or("null");
        frames.push(format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"stopReason":"{finish}","_meta":{{"nexus":{{"opencodeNative":{{"httpStatus":{status},"rawHttpBody":{},"source":"synchronous-native-HTTP-final-response"}},"requestMeta":{request_meta}}}}}}}}}"#, quoted(raw)));
        self.scope.emit(self.clone(), frames);
    }
}
fn quoted(s: &str) -> String {
    serde_json::to_string(s).expect("JSON string")
}
fn field<'a>(raw: &'a str, key: &str) -> Option<&'a str> {
    serde_json::from_str::<HashMap<&str, &RawValue>>(raw)
        .ok()?
        .get(key)
        .map(|v| v.get())
}
fn current(bridge: &BridgeState) -> bool {
    bridge.alive.load(Ordering::SeqCst)
}
pub(super) fn attach(
    bridge: &Arc<BridgeState>,
    target: &AcpSessionTarget,
) -> AcpPortResult<AcpAttachment> {
    if bridge.acp_authority.lock().unwrap().is_none() {
        return Err(AcpPortError::Unsupported);
    }
    if bridge.acp_authority.lock().unwrap().as_ref() != Some(&target.agent_id)
        || target.session_id != bridge.session_id
        || target.runtime_id != bridge.session_id
        || target
            .conversation_id
            .as_deref()
            .is_some_and(|id| id != "primary")
    {
        return Err(AcpPortError::InvalidTarget);
    }
    if !current(bridge) {
        return Err(AcpPortError::StaleBinding);
    }
    let root = bridge
        .child_root
        .lock()
        .unwrap()
        .clone()
        .filter(|root| root.starts_with("ses_") && root.len() <= 512)
        .ok_or(AcpPortError::StaleBinding)?;
    let mut scopes = bridge.acp_scopes.lock().unwrap();
    scopes.retain(|s| s.strong_count() > 0);
    if scopes.len() >= MAX_OPERATIONS {
        return Err(AcpPortError::StreamGap);
    }
    let scope = Arc::new(Scope {
        bridge: Arc::downgrade(bridge),
        root,
        inbox: Default::default(),
        changed: Notify::new(),
        retired: AtomicBool::new(false),
    });
    scopes.push(Arc::downgrade(&scope));
    let attachment = AcpAttachment::new(target.clone(), AcpCapabilityProfile {
        protocol_version: 1, backend: AcpSessionBackend::StructuredBridge,
        send_methods: ["initialize".into(), "session/prompt".into()].into_iter().collect(),
        limitations: vec![
            "Trusted Core existing-native-policy grant required; native UI/policy remains the only approval owner".into(),
            "Existing public primary; ordered nonempty text only; no images/cancel/config/auth/new/load/permission responder".into(),
            "Final-response text/tool updates, NOT live token streaming; exact native HTTP body retained as evidence, not ACP protocol transparency".into(),
            "Native manual work has no atomic idle exclusion: unrelated joined results fail unknown, no retry or rollback".into(),
            "128 KiB ACP request, native encoded prompt/HTTP body, and strict configuration/provider read caps; separate bounded context cache; 16 final parts; 8 bridge-wide operations reserving 4 MiB each (32 MiB total), 64 bridge-wide retained frames, 8 scopes".into(),
            "Managed retirement follows the captured PTY registration and existing Core health/lifecycle notifications, not new runtime probes or instantaneous physical-exit detection; direct embeddings must invalidate existing owners or shut down".into(),
            "Closing discards disclosure, not native inference; timeout is unknown, not proof inference ended; source-only, provider qualification/full D3 open".into(),
        ], live_buffer_capacity: NonZeroUsize::new(MAX_FRAMES).unwrap(),
    }, Arc::new(Sender(scope.clone())), Box::new(Receiver(scope)))?;
    if !current(bridge) {
        attachment.revoke();
    }
    Ok(attachment)
}
impl Scope {
    fn check(&self, inbox: &Inbox) -> AcpPortResult<Arc<BridgeState>> {
        if let Some(error) = &inbox.failure {
            return Err(error.clone());
        }
        if inbox.closed {
            return Err(AcpPortError::Closed);
        }
        let bridge = self.bridge.upgrade().ok_or(AcpPortError::StaleBinding)?;
        if !current(&bridge)
            || bridge.child_root.lock().unwrap().as_deref() != Some(self.root.as_str())
        {
            return Err(AcpPortError::StaleBinding);
        }
        Ok(bridge)
    }
    fn fail(&self, error: AcpPortError) {
        let mut inbox = self.inbox.lock().unwrap();
        inbox.frames.clear();
        inbox.failure.get_or_insert(error);
        self.retire_queued();
        self.changed.notify_one();
    }
    fn emit(&self, operation: Arc<Operation>, frames: Vec<String>) {
        let mut inbox = self.inbox.lock().unwrap();
        let Ok(bridge) = self.check(&inbox) else {
            return;
        };
        let total = frames.iter().map(String::len).sum::<usize>();
        // The fixed reservation precedes parsing, native copies and serialization.
        // Maximum native body is 128 KiB; 16 updates + escaped final evidence fit
        // comfortably within 4 MiB. Keep an executable guard on that invariant.
        if total + operation.request.raw_json().len() * 2 > RESERVATION
            || frames.iter().any(|s| s.len() > 16 * 1024 * 1024)
        {
            inbox.frames.clear();
            inbox.failure = Some(AcpPortError::StreamGap);
            self.retire_queued();
            self.changed.notify_one();
            return;
        }
        let mut budget = bridge.acp_budget.lock().unwrap();
        if frames.len() > MAX_FRAMES.saturating_sub(budget.frames) {
            drop(budget);
            inbox.frames.clear();
            inbox.failure = Some(AcpPortError::StreamGap);
            self.retire_queued();
            self.changed.notify_one();
            return;
        }
        let parsed = frames
            .iter()
            .map(|raw| AcpMessage::parse(1, raw))
            .collect::<Result<Vec<_>, _>>();
        let Ok(parsed) = parsed else {
            drop(budget);
            inbox.frames.clear();
            inbox.failure = Some(AcpPortError::StreamGap);
            self.retire_queued();
            self.changed.notify_one();
            return;
        };
        budget.frames += parsed.len();
        drop(budget);
        inbox.frames.extend(parsed.into_iter().map(|message| Frame {
            message,
            operation: operation.clone(),
        }));
        self.changed.notify_one();
    }
    fn revoke(&self) {
        self.retired.store(true, Ordering::SeqCst);
        {
            let mut inbox = self.inbox.lock().unwrap();
            inbox.closed = true;
            inbox.frames.clear();
        }
        self.retire_queued();
        self.changed.notify_one();
    }
    fn retire_queued(&self) {
        self.retired.store(true, Ordering::SeqCst);
        if let Some(bridge) = self.bridge.upgrade() {
            bridge.turns.lock().unwrap().queue.retain(|turn| {
                !turn
                    .acp
                    .as_ref()
                    .is_some_and(|op| std::ptr::eq(op.scope.as_ref(), self))
            });
        }
    }
}
struct Sender(Arc<Scope>);
#[async_trait]
impl AcpMessageSender for Sender {
    async fn send(&self, request: AcpMessage) -> AcpPortResult<()> {
        let mut inbox = self.0.inbox.lock().unwrap();
        let bridge = self.0.check(&inbox)?;
        if request.raw_json().len() > WIRE_LIMIT {
            return Err(AcpPortError::StreamGap);
        }
        if request.kind() != AcpMessageKind::Request {
            return Err(AcpPortError::InvalidMessageKind);
        }
        match request.method() {
            Some("initialize") if !inbox.initialized => {}
            Some("session/prompt") if inbox.initialized => {
                let params = &request.value()["params"];
                if params["sessionId"] != "primary" {
                    return Err(AcpPortError::InvalidTarget);
                }
                if !params["prompt"].as_array().is_some_and(|parts| {
                    !parts.is_empty()
                        && parts.len() <= MAX_PARTS
                        && parts.iter().all(|p| {
                            p["type"] == "text" && p["text"].as_str().is_some_and(|s| !s.is_empty())
                        })
                }) {
                    return Err(AcpPortError::UnsupportedMethod);
                }
            }
            _ => return Err(AcpPortError::UnsupportedMethod),
        }
        let reservation = {
            let mut budget = bridge.acp_budget.lock().unwrap();
            if budget.operations >= MAX_OPERATIONS {
                return Err(AcpPortError::StreamGap);
            }
            budget.operations += 1;
            Reservation(bridge.acp_budget.clone())
        };
        let initialize = request.method() == Some("initialize");
        // Copy only the native text fields, preserving order; caller metadata never
        // grants policy or controls the native root/message/agent/model/tools.
        let parts = if initialize {
            Value::Null
        } else {
            Value::Array(
                request.value()["params"]["prompt"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| json!({"type":"text","text":p["text"]}))
                    .collect(),
            )
        };
        if !initialize
            && serde_json::to_vec(&parts)
                .map_err(|_| AcpPortError::StreamGap)?
                .len()
                > WIRE_LIMIT
        {
            return Err(AcpPortError::StreamGap);
        }
        // Match the existing plugin's native timestamp/counter + random suffix
        // spelling. This structural compatibility is not provider qualification.
        let message_id = {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .saturating_mul(4096)
                .min(u64::MAX as u128) as u64;
            let mut budget = bridge.acp_budget.lock().unwrap();
            budget.message_clock = now.max(budget.message_clock.saturating_add(1));
            let entropy = Uuid::new_v4().simple().to_string();
            format!(
                "msg_{:012x}{}",
                budget.message_clock & 0xffff_ffff_ffff,
                &entropy[18..]
            )
        };
        let operation = Arc::new(Operation {
            scope: self.0.clone(),
            request,
            binding: NativeInputBinding {
                session_id: self.0.root.clone(),
                message_id,
            },
            parts,
            reservation,
            result_reading: AtomicBool::new(false),
        });
        if initialize {
            inbox.initialized = true;
            drop(inbox);
            let id = field(operation.request.raw_json(), "id")
                .ok_or(AcpPortError::InvalidMessageKind)?;
            self.0.emit(operation.clone(), vec![format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":false,"promptCapabilities":{{"image":false,"audio":false,"embeddedContext":false}},"mcpCapabilities":{{"http":false,"sse":false}},"sessionCapabilities":{{}}}},"authMethods":[],"agentInfo":{{"name":"nexus-headed-structured-bridge","version":"{}"}}}}}}"#, env!("CARGO_PKG_VERSION"))]);
        } else {
            let id = bridge.next_id.fetch_add(1, Ordering::SeqCst).to_string();
            let (completion, _rx) = oneshot::channel();
            {
                let mut turns = bridge.turns.lock().unwrap();
                if turns.teardown_held {
                    return Err(AcpPortError::Closed);
                }
                turns.queue.push_back(QueuedTurn {
                    id,
                    text: String::new(),
                    receipt_kind: nexus_common::input_receipt::InputReceiptKind::ExactPrompt,
                    completion,
                    observer: None,
                    accepted: None,
                    acp: Some(operation),
                });
            }
            bridge.notify.notify_one();
        }
        Ok(())
    }
    fn revoke(&self) {
        self.0.revoke();
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.0.revoke();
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
                let mut inbox = self.0.inbox.lock().unwrap();
                if let Some(error) = &inbox.failure {
                    return Err(error.clone());
                }
                if self.0.check(&inbox).is_err() {
                    return Ok(None);
                }
                if let Some(frame) = inbox.frames.pop_front() {
                    return Ok(Some(AcpDriverMessage::Message(frame.message.clone())));
                }
            }
            changed.await;
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct NativeResult {
    binding: NativeInputBinding,
    status: u16,
    raw_http_body: String,
}
pub(super) async fn result(
    State(bridge): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    request: axum::extract::Request,
) -> Response {
    let (operation, body) = match callback(&bridge, &id, request, 1024 * 1024).await {
        Ok(owned) => owned,
        Err(response) => return response,
    };
    let Ok(result) = serde_json::from_slice::<NativeResult>(&body) else {
        operation.error("native outcome unknown: invalid callback", None);
        return StatusCode::BAD_REQUEST.into_response();
    };
    if result.binding != operation.binding {
        operation.error("native outcome unknown: callback identity mismatch", None);
        return StatusCode::CONFLICT.into_response();
    }
    operation.finish(result.status, &result.raw_http_body);
    StatusCode::NO_CONTENT.into_response()
}
#[derive(Deserialize)]
struct NativeError {
    binding: NativeInputBinding,
    #[serde(flatten)]
    error: PluginTurnError,
}
pub(super) async fn error(
    State(bridge): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    request: axum::extract::Request,
) -> Response {
    let (operation, body) = match callback(&bridge, &id, request, WIRE_LIMIT).await {
        Ok(owned) => owned,
        Err(response) => return response,
    };
    let Ok(error) = serde_json::from_slice::<NativeError>(&body) else {
        operation.error("native outcome unknown: invalid error callback", None);
        return StatusCode::BAD_REQUEST.into_response();
    };
    if error.binding != operation.binding {
        operation.error(
            "native outcome unknown: error callback identity mismatch",
            None,
        );
        return StatusCode::CONFLICT.into_response();
    }
    operation.error("native outcome unknown", Some(json!({"receivedTypedPluginError":{"error":error.error.error,"providerError":error.error.provider_error}})));
    StatusCode::NO_CONTENT.into_response()
}
async fn callback(
    bridge: &Arc<BridgeState>,
    id: &str,
    request: axum::extract::Request,
    limit: usize,
) -> Result<(Arc<Operation>, axum::body::Bytes), Response> {
    if !authorized(&bridge, request.headers()) {
        return Err(StatusCode::UNAUTHORIZED.into_response());
    }
    let operation = {
        let turns = bridge.turns.lock().unwrap();
        let Some(turn) = turns.active.get(id) else {
            return Err(StatusCode::NOT_FOUND.into_response());
        };
        let Some(operation) = &turn.acp else {
            return Err(StatusCode::CONFLICT.into_response());
        };
        // Exactly one callback body can consume this operation's reservation.
        // Keep it bridge-owned while reading, including caller disconnects.
        if operation.result_reading.swap(true, Ordering::SeqCst) {
            return Err(StatusCode::CONFLICT.into_response());
        }
        operation.clone()
    };
    let body = tokio::time::timeout(
        bridge.turn_timeout,
        axum::body::to_bytes(request.into_body(), limit),
    )
    .await;
    let body = body.ok().and_then(Result::ok);
    let removed = bridge.turns.lock().unwrap().active.remove(id);
    if removed.is_none() {
        return Err(StatusCode::NOT_FOUND.into_response());
    }
    let Some(body) = body else {
        operation.error(
            "native outcome unknown: invalid or oversized callback",
            None,
        );
        return Err(StatusCode::BAD_REQUEST.into_response());
    };
    Ok((operation, body))
}
pub(super) fn revoke_all(bridge: &BridgeState) {
    let scopes = bridge
        .acp_scopes
        .lock()
        .unwrap()
        .iter()
        .filter_map(Weak::upgrade)
        .collect::<Vec<_>>();
    for scope in scopes {
        scope.revoke();
    }
}
pub(super) fn maintain(bridge: &BridgeState) {
    // No ACP state means no lifetime/expiry work. Never consult a native runtime
    // here: physical probes may spawn/block and belong to Core's existing check.
    if bridge.acp_budget.lock().unwrap().operations == 0 {
        return;
    }
    let expired = {
        let mut turns = bridge.turns.lock().unwrap();
        let ids = turns
            .active
            .iter()
            .filter(|(_, turn)| turn.acp.is_some() && turn.deadline <= tokio::time::Instant::now())
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        ids.into_iter()
            .filter_map(|id| turns.active.remove(&id).and_then(|t| t.acp))
            .collect::<Vec<_>>()
    };
    for operation in expired {
        operation.error(
            "native outcome unknown after timeout; inference may still be running",
            None,
        );
    }
}
