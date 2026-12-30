//! Boot-local authenticated live attachments. No wake, history, retry, or durable state.
use super::acp_session::{authorize, binding};
use crate::daemon::{daemon_ipc::resolve_acp_channel_caller, AppState};
use nexus_contracts::{
    acp::{AcpMessage, AcpMessageKind},
    prompt::{
        CommandExpectedRevision, CommandQueueAction, CommandQueueMutationRequest,
        QueueTurnObservation,
    },
    *,
};
use nexus_store::repos::{
    command_queue::{CapturedQueueCapability, CommandQueue},
    AgentRuntimes, IdentitySessions, Sessions,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

// Keep the ACP channel contract at 16 MiB (matching Gateway validateAck and the public ingress
// limitation text), independent of daemon_ipc::MAX_DAEMON_IPC_FRAME_LEN.
pub const FRAME_BYTES: usize = 16 * 1024 * 1024;
pub const QUEUE_BYTES: usize = 32 * 1024 * 1024;
pub const QUEUE_FRAMES: usize = 16;
pub const INFLIGHT: usize = 32;
pub const QUEUE_SNAPSHOT_METHOD: &str = "_nexus/session/queue/snapshot";
pub const QUEUE_MUTATE_METHOD: &str = "_nexus/session/queue/mutate";
const PRIMARY_CONVERSATION: &str = "primary";
const QUEUE_CONFLICT_CODE: i32 = -32000;

pub fn is_session_queue_method(method: Option<&str>) -> bool {
    matches!(method, Some(QUEUE_SNAPSHOT_METHOD | QUEUE_MUTATE_METHOD))
}

#[derive(Default)]
pub(crate) struct ChannelRegistry {
    channels: Mutex<(bool, HashMap<uuid::Uuid, AcpSender>)>,
    receipts: Mutex<HashMap<[u8; 32], NativeReceipt>>,
}

// A channel can disappear before the phone receives its ACK. Keep only hashes and
// the native write outcome across attachments, never the prompt or credentials.
struct NativeReceipt {
    payload: [u8; 32],
    outcome: watch::Receiver<Option<bool>>,
    created: std::time::Instant,
}

pub(crate) enum PromptClaim {
    First(watch::Sender<Option<bool>>),
    Replay(watch::Receiver<Option<bool>>),
    Refuse,
}

impl ChannelRegistry {
    fn register(self: &Arc<Self>, sender: AcpSender) -> Result<ChannelLease, ContractError> {
        let mut registry = self.channels.lock().unwrap();
        if registry.0 || registry.1.len() >= 128 {
            return Err(error(
                codes::UNAUTHORIZED,
                "ACP channel admission is closed or full",
            ));
        }
        let id = uuid::Uuid::new_v4();
        registry.1.insert(id, sender);
        Ok(ChannelLease {
            registry: self.clone(),
            id,
        })
    }
    pub(crate) fn revoke(&self) {
        let mut registry = self.channels.lock().unwrap();
        registry.0 = true;
        for sender in registry.1.values() {
            sender.revoke();
        }
    }
}
struct ChannelLease {
    registry: Arc<ChannelRegistry>,
    id: uuid::Uuid,
}
impl Drop for ChannelLease {
    fn drop(&mut self) {
        if let Some(sender) = self.registry.channels.lock().unwrap().1.remove(&self.id) {
            sender.revoke();
        }
    }
}

#[derive(Clone, Copy, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Observe,
    Control,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenRequest {
    protocol_version: u16,
    agent_id: String,
    runtime_id: String,
    session_id: String,
    conversation_id: Option<String>,
    access: Access,
    intent: Option<Intent>,
    /// Private opt-in to the server-only context-descriptor seam. Absent or false is today's
    /// exact channel: the driver is never asked, no descriptor exists and the ACK is unchanged.
    #[serde(default)]
    accepts_context_descriptor: bool,
}
#[derive(serde::Deserialize)]
pub enum Intent {
    #[serde(rename = "initial-launch-authentication")]
    InitialLaunchAuthentication,
}
fn error(code: i32, message: &str) -> ContractError {
    ContractError {
        code,
        message: message.into(),
    }
}

/// Cancel pre-ownership waits and read-only validation, not an owned attachment's cleanup.
/// In particular, never wrap the entire open future: after attach returns Ready, Core must
/// retain the attachment until explicit close completes if a later boundary is refused.
async fn before_shutdown<T>(
    state: &AppState,
    future: impl std::future::Future<Output = T>,
) -> Result<T, ContractError> {
    tokio::select! {
        biased;
        _=state.acp_channel_shutdown.cancelled()=>Err(error(codes::UNAUTHORIZED,"ACP channels are shutting down")),
        result=future=>Ok(result),
    }
}

pub struct Authority {
    _lease: Option<ChannelLease>,
    pub state: AppState,
    evidence: DaemonIpcCaller,
    caller: Caller,
    pub target: AcpSessionTarget,
    pub access: Access,
    pub(crate) bootstrap: bool,
    pub(crate) promotion: Option<Arc<dyn AcpBootstrapPromotion>>,
    /// The seam is active: this channel opted in and its driver accepted.
    pub(crate) context_descriptors: bool,
    /// T-1296: the caller is a privileged agent (local admin-tier agent, own credential),
    /// resolved once from the registered session at channel open.
    pub(crate) operator_authority: bool,
}
pub(crate) type Boundary = (
    crate::daemon::runtime_revive_gate::LifecycleLease,
    Option<crate::daemon::routing::IdentityLease>,
);

impl Authority {
    pub(crate) fn claim_prompt(&self, id: &str, params: &Value) -> PromptClaim {
        if id.trim().is_empty() || id.len() > 512 {
            return PromptClaim::Refuse;
        }
        let target = &self.target;
        let scope = (
            &self.caller,
            &target.agent_id,
            &target.session_id,
            &target.runtime_id,
            &target.conversation_id,
            id,
        );
        let key: [u8; 32] =
            Sha256::digest(serde_json::to_vec(&scope).expect("caller scope")).into();
        let payload = Sha256::digest(serde_json::to_vec(params).expect("prompt params")).into();
        let mut receipts = self.state.acp_channel_registry.receipts.lock().unwrap();
        if let Some(prior) = receipts.get(&key) {
            return if prior.payload == payload {
                PromptClaim::Replay(prior.outcome.clone())
            } else {
                PromptClaim::Refuse
            };
        }
        // Refuse overload instead of evicting pending or recent writes.
        const LIMIT: usize = 16384;
        if receipts.len() >= LIMIT {
            receipts.retain(|_, r| {
                r.created.elapsed().as_secs() < 3600
                    || (r.outcome.borrow().is_none() && r.outcome.has_changed().is_ok())
            });
            if receipts.len() >= LIMIT {
                return PromptClaim::Refuse;
            }
        }
        let (tx, outcome) = watch::channel(None);
        receipts.insert(
            key,
            NativeReceipt {
                payload,
                outcome,
                created: std::time::Instant::now(),
            },
        );
        PromptClaim::First(tx)
    }

    /// Re-resolve retained credential evidence, not a copied principalId or requested access.
    pub async fn validate(&self, write: bool) -> Result<(), ContractError> {
        before_shutdown(&self.state, self.validate_current(write)).await?
    }
    /// One cancellation-aware lifecycle/read boundary. No guard spans a prompt or connection.
    pub(crate) async fn boundary(
        &self,
        write: bool,
    ) -> Result<Boundary, ContractError> {
        let identity = self.caller.agent_id.as_ref()
            .map(|id| crate::daemon::routing::identity_lease(&self.state, &id.0)).transpose()?;
        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
            Some(&self.target.agent_id.0),
            &self.target.session_id,
        );
        let gate = self
            .state
            .runtime_revive_gate
            .acquire_cancellable(&key, &self.state.acp_channel_shutdown)
            .await
            .ok_or_else(|| error(codes::UNAUTHORIZED, "ACP channels are shutting down"))?;
        self.validate(write).await?;
        Ok((gate, identity))
    }
    async fn validate_current(&self, write: bool) -> Result<(), ContractError> {
        if self.state.acp_channel_shutdown.is_cancelled() {
            return Err(error(codes::UNAUTHORIZED, "ACP channels are shutting down"));
        }
        let mut current = resolve_acp_channel_caller(&self.state, &self.evidence).await?;
        crate::daemon::routing::enforce_live_caller_binding(&self.state, &mut current, "agent.attach")
            .await.map_err(|e| ContractError { code: e.code, message: e.message })?;
        if current != self.caller {
            return Err(error(codes::UNAUTHORIZED, "ACP caller binding changed"));
        }
        if write && self.access != Access::Control {
            return Err(error(codes::UNAUTHORIZED, "ACP channel is observe-only"));
        }
        if self.bootstrap && (current.tier != Tier::Admin || self.access != Access::Control) {
            return Err(error(
                codes::UNAUTHORIZED,
                "initial launch authentication requires current canonical admin control",
            ));
        }
        let bound = binding(
            &self.state.store,
            &self.target.agent_id.0,
            &self.target.session_id,
        )
        .await?;
        if bound["runtimeId"].as_str() != Some(self.target.runtime_id.0.as_str()) {
            return Err(error(codes::INVALID_PARAMS, "ACP runtime binding changed"));
        }
        if self.bootstrap {
            // Registration is addressability, not a successfully retained managed launch.
            // Refuse known missing lifecycle evidence before native admission or disclosure.
            let runtime = AgentRuntimes::new(&self.state.store)
                .find_by_runtime_id(&self.target.runtime_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| error(codes::UNAUTHORIZED, "bootstrap runtime missing"))?;
            let capsule = IdentitySessions::new(&self.state.store)
                .find(&self.target.runtime_id.0)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| error(codes::UNAUTHORIZED, "bootstrap identity missing"))?;
            if runtime.runtime_process_ids().is_none() || capsule.agent_id != self.target.agent_id.0
            {
                return Err(error(
                    codes::UNAUTHORIZED,
                    "bootstrap process ownership is not retained",
                ));
            }
        }
        authorize(
            &self.state.store,
            &current,
            &self.target.agent_id.0,
            &self.target.session_id,
            write,
        )
        .await
    }
    pub fn permits(&self, kind: AcpMessageKind, method: Option<&str>) -> bool {
        if self.bootstrap {
            return kind == AcpMessageKind::Request
                && matches!(
                    method,
                    Some("initialize" | "authenticate" | "logout" | "_nexus/resume_initial_launch")
                );
        }
        // T-1234: send-now presses a harness key in the agent's terminal, an operator control
        // like the `send_now` RPC: only operator authority (T-1296: the verified local operator
        // or a privileged agent), whatever the channel access.
        if method == Some(crate::daemon::headed_acp::SEND_QUEUED_NOW) && !self.operator_authority {
            return false;
        }
        match kind {
            AcpMessageKind::Response => self.access == Access::Control,
            _ => {
                self.access == Access::Control
                    || matches!(method, Some("initialize" | QUEUE_SNAPSHOT_METHOD))
            }
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QueueSnapshotParams {
    session_id: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QueueMutateParams {
    session_id: String,
    action: CommandQueueAction,
    client_mutation_id: String,
    #[serde(default)]
    command_id: Option<String>,
    #[serde(default)]
    expected_revision: Option<i64>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    command_ids: Vec<String>,
    #[serde(default)]
    expected_revisions: Vec<CommandExpectedRevision>,
}

fn queue_rpc_result(raw_id: &str, result: Value) -> Result<AcpMessage, ContractError> {
    let raw = format!(r#"{{"jsonrpc":"2.0","id":{raw_id},"result":{result}}}"#);
    AcpMessage::parse(1, &raw)
        .map_err(|_| error(codes::INTERNAL_ERROR, "failed to encode queue ACP result"))
}

fn queue_rpc_error(
    raw_id: &str,
    code: i32,
    message: &str,
    data: Option<Value>,
) -> Result<AcpMessage, ContractError> {
    let mut err = json!({ "code": code, "message": message });
    if let Some(data) = data {
        err["data"] = data;
    }
    let raw = format!(r#"{{"jsonrpc":"2.0","id":{raw_id},"error":{err}}}"#);
    AcpMessage::parse(1, &raw)
        .map_err(|_| error(codes::INTERNAL_ERROR, "failed to encode queue ACP error"))
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Handle Core-owned `_nexus/session/queue/{snapshot,mutate}` requests on an authenticated,
/// non-bootstrap live ACP channel. Always pins target identity strictly from `authority.target`
/// (rejecting any client-supplied foreign selector via `deny_unknown_fields`).
pub async fn handle_session_queue_request(
    authority: &Authority,
    method: &str,
    params: &Value,
    raw_id: &str,
) -> Result<AcpMessage, ContractError> {
    if authority.bootstrap {
        return queue_rpc_error(
            raw_id,
            codes::METHOD_NOT_FOUND,
            "session queue is unavailable during initial-launch authentication",
            None,
        );
    }
    match method {
        QUEUE_SNAPSHOT_METHOD => {
            let parsed = match serde_json::from_value::<QueueSnapshotParams>(params.clone()) {
                Ok(parsed) if parsed.session_id == PRIMARY_CONVERSATION => parsed,
                _ => {
                    return queue_rpc_error(
                        raw_id,
                        codes::INVALID_PARAMS,
                        "sessionId must be 'primary' with no extra fields",
                        None,
                    );
                }
            };
            let _ = parsed;
            let active_sessions = authority.state.agent.active_turn_sessions();
            let snapshot = CommandQueue::new(&authority.state.store)
                .snapshot_for_requester(
                    None,
                    Some(&authority.target.agent_id),
                    Some(authority.target.session_id.0.as_str()),
                    &active_sessions,
                    Some(&authority.evidence),
                )
                .await;
            match snapshot {
                Ok(mut snapshot) => {
                    if let Some(session) = snapshot.session_id.clone() {
                        let sid = SessionId(session.clone());
                        let observed = authority.state.agent.observe_turn(&sid);
                        snapshot.steer_capability = observed.steer_capability;
                        match observed.state {
                            TurnState::VerifiedIdle => snapshot.turn_active = false,
                            TurnState::NativeOpen => snapshot.turn_active = true,
                            TurnState::Unknown if authority.state.agent.is_idle_for_queue(&sid) => {
                                if snapshot.turn_active {
                                    tracing::info!(
                                        target: "nexus::queue",
                                        session_id = %sid,
                                        reason = "cleared_stale_turn_active_for_idle_acp_session",
                                        "cleared stale turn_active on ACP channel queue snapshot for idle ACP session (T-1422)"
                                    );
                                }
                                snapshot.turn_active = false;
                            }
                            _ => {}
                        }
                        snapshot.observation =
                            Some(QueueTurnObservation::from_observation(session, observed));
                        if let Some(native_queue) = authority.state.agent.observe_native_queue(&sid)
                        {
                            snapshot.native_queue = Some(
                                crate::daemon::antigravity_native_forwarder::enrich_native_queue_state(
                                    &authority.state.store,
                                    &sid,
                                    native_queue,
                                    Some(&snapshot.commands),
                                )
                                .await,
                            );
                        }
                    }
                    let value = serde_json::to_value(snapshot).map_err(|_| {
                        error(codes::INTERNAL_ERROR, "failed to serialize queue snapshot")
                    })?;
                    queue_rpc_result(raw_id, value)
                }
                Err(err) => {
                    let ce = err.to_contract_error();
                    queue_rpc_error(raw_id, ce.code, &ce.message, None)
                }
            }
        }
        QUEUE_MUTATE_METHOD => {
            let parsed = match serde_json::from_value::<QueueMutateParams>(params.clone()) {
                Ok(parsed)
                    if parsed.session_id == PRIMARY_CONVERSATION
                        && !parsed.client_mutation_id.trim().is_empty() =>
                {
                    parsed
                }
                _ => {
                    return queue_rpc_error(
                        raw_id,
                        codes::INVALID_PARAMS,
                        "sessionId must be 'primary' with nonempty clientMutationId and no extra fields",
                        None,
                    );
                }
            };
            let Some(row) = Sessions::new(&authority.state.store)
                .find_by_session_id(&authority.target.session_id)
                .await
                .map_err(|e| e.to_contract_error())?
            else {
                return queue_rpc_error(
                    raw_id,
                    codes::NOT_FOUND,
                    "public Nexus session does not exist",
                    None,
                );
            };
            if row.agent_id.as_deref() != Some(authority.target.agent_id.0.as_str()) {
                return queue_rpc_error(
                    raw_id,
                    codes::INVALID_PARAMS,
                    "active agent/runtime/session binding changed",
                    None,
                );
            }
            let req = CommandQueueMutationRequest {
                expected_session_id: Some(authority.target.session_id.clone()),
                name: None,
                agent_id: Some(authority.target.agent_id.clone()),
                action: parsed.action,
                client_mutation_id: parsed.client_mutation_id,
                command_id: parsed.command_id,
                expected_revision: parsed.expected_revision,
                text: parsed.text,
                command_ids: parsed.command_ids,
                expected_revisions: parsed.expected_revisions,
            };
            let active_sessions = authority.state.agent.active_turn_sessions();
            let observed = authority
                .state
                .agent
                .observe_turn(&authority.target.session_id);
            let capability = CapturedQueueCapability {
                session_id: authority.target.session_id.clone(),
                steer_capability: observed.steer_capability,
            };
            match CommandQueue::new(&authority.state.store)
                .mutate_with_capability(
                    &row.project,
                    &req,
                    now_epoch_ms(),
                    &active_sessions,
                    Some(&capability),
                )
                .await
            {
                Ok(outcome) => match outcome.status {
                    200 => {
                        authority.state.core_events.publish_queue_state(
                            row.agent_id.clone(),
                            &authority.target.session_id.0,
                            outcome.body.clone(),
                            now_epoch_ms(),
                        );
                        queue_rpc_result(raw_id, outcome.body)
                    }
                    400 => {
                        let msg = outcome.body["error"]
                            .as_str()
                            .unwrap_or("invalid queue mutation")
                            .to_owned();
                        queue_rpc_error(raw_id, codes::INVALID_PARAMS, &msg, Some(outcome.body))
                    }
                    404 => {
                        let msg = outcome.body["error"]
                            .as_str()
                            .unwrap_or("queue target not found")
                            .to_owned();
                        queue_rpc_error(raw_id, codes::NOT_FOUND, &msg, Some(outcome.body))
                    }
                    409 => {
                        let msg = outcome.body["error"]
                            .as_str()
                            .unwrap_or("queue mutation conflict")
                            .to_owned();
                        queue_rpc_error(raw_id, QUEUE_CONFLICT_CODE, &msg, Some(outcome.body))
                    }
                    _ => {
                        let msg = outcome.body["error"]
                            .as_str()
                            .unwrap_or("queue mutation failed")
                            .to_owned();
                        queue_rpc_error(raw_id, codes::INTERNAL_ERROR, &msg, Some(outcome.body))
                    }
                },
                Err(err) => {
                    let ce = err.to_contract_error();
                    queue_rpc_error(raw_id, ce.code, &ce.message, None)
                }
            }
        }
        _ => queue_rpc_error(
            raw_id,
            codes::METHOD_NOT_FOUND,
            "unsupported queue method",
            None,
        ),
    }
}

pub async fn open(
    state: &AppState,
    evidence: Option<DaemonIpcCaller>,
    params: Value,
) -> Result<(Arc<Authority>, AcpAttachment, Value), ContractError> {
    if params.get("conversationId").is_some_and(Value::is_null)
        || params.get("intent").is_some_and(Value::is_null)
    {
        return Err(error(
            codes::INVALID_PARAMS,
            "conversationId must be a public string when present",
        ));
    }
    let req: OpenRequest = serde_json::from_value(params)
        .map_err(|_| error(codes::INVALID_PARAMS, "invalid ACP channel open parameters"))?;
    if req.intent.is_some() && req.conversation_id.is_some() {
        return Err(error(
            codes::INVALID_PARAMS,
            "initial launch has no primary conversation",
        ));
    }
    // The current native seam owns callbacks. Attaching a read-only client would steal them
    // from a live legacy controller even if Core subsequently hid them. No pretend observer.
    if req.access == Access::Observe {
        return Err(error(
            codes::METHOD_NOT_FOUND,
            "non-owning ACP observation is unsupported",
        ));
    }
    let valid = |s: &str| !s.trim().is_empty() && !s.chars().any(char::is_control);
    if req.protocol_version != 1
        || !valid(&req.agent_id)
        || !valid(&req.runtime_id)
        || !valid(&req.session_id)
        || req.conversation_id.as_deref().is_some_and(|s| !valid(s))
        || req.runtime_id != req.session_id
    {
        return Err(error(
            codes::INVALID_PARAMS,
            "invalid exact ACP target or protocol",
        ));
    }
    let evidence = evidence.ok_or_else(|| {
        error(
            codes::UNAUTHORIZED,
            "ACP channel requires authenticated caller evidence",
        )
    })?;
    let caller = before_shutdown(state, resolve_acp_channel_caller(state, &evidence)).await??;
    let operator_authority = crate::daemon::routing::is_local_operator_caller(&caller)
        || state.caller_is_admin_agent(&caller).await?;
    let mut authority = Authority {
        _lease: None,
        state: state.clone(),
        evidence,
        caller,
        target: AcpSessionTarget {
            agent_id: AgentId(req.agent_id),
            runtime_id: SessionId(req.runtime_id),
            session_id: SessionId(req.session_id),
            conversation_id: req.conversation_id,
        },
        access: req.access,
        bootstrap: req.intent.is_some(),
        promotion: None,
        context_descriptors: false,
        operator_authority,
    };
    let gate = authority.boundary(req.access == Access::Control).await?;
    // The supported backend waits only before constructing/returning an attachment. Cancellation
    // here cannot abandon acquired ownership. A retired acquired scope is returned revoked Ready,
    // never hidden behind pending cleanup. All Ready ownership is close-joined explicitly below.
    let acquired = if authority.bootstrap {
        before_shutdown(
            state,
            state
                .acp_sessions
                .attach_acp_bootstrap(&authority.caller, &authority.target),
        )
        .await?
        .map(|owned| {
            authority.promotion = Some(owned.promotion);
            owned.attachment
        })
    } else {
        before_shutdown(
            state,
            state
                .acp_sessions
                .attach_acp(&authority.caller, &authority.target),
        )
        .await?
    };
    let attachment = acquired.map_err(|_| {
        error(
            codes::METHOD_NOT_FOUND,
            "live ACP target is unavailable or unsupported",
        )
    })?;
    let resolved = attachment.target();
    if attachment.is_revoked()
        || resolved.agent_id != authority.target.agent_id
        || resolved.runtime_id != authority.target.runtime_id
        || resolved.session_id != authority.target.session_id
        || authority
            .target
            .conversation_id
            .as_ref()
            .is_some_and(|id| resolved.conversation_id.as_ref() != Some(id))
        || authority
            .validate(req.access == Access::Control)
            .await
            .is_err()
    {
        drop(gate);
        let _ = attachment.close().await;
        return Err(error(
            codes::UNAUTHORIZED,
            "ACP binding changed during attachment",
        ));
    }
    authority.target = attachment.target().clone();
    match state.acp_channel_registry.register(attachment.sender()) {
        Ok(lease) => authority._lease = Some(lease),
        Err(error) => {
            drop(gate);
            let _ = attachment.close().await;
            return Err(error);
        }
    }
    let profile = attachment.profile();
    let methods: Vec<_> = profile
        .send_methods
        .iter()
        .filter(|m| req.access == Access::Control || m.as_str() == "initialize")
        .cloned()
        .collect();
    let backend = match profile.backend {
        AcpSessionBackend::NativeAcp => "native-acp",
        AcpSessionBackend::StructuredBridge => "structured-bridge",
        AcpSessionBackend::Unsupported => "unsupported",
    };
    let limits = json!({"maxFrameBytes":FRAME_BYTES,"queuedFramesPerDirection":QUEUE_FRAMES,"maxIngressQueuedBytes":QUEUE_BYTES,"maxEgressQueuedBytes":QUEUE_BYTES,"maxQueuedBytes":QUEUE_BYTES*2,"maxRetainedOutboundBytes":QUEUE_BYTES,"maxRetainedCallbackBytes":QUEUE_BYTES,"maxAdmissionBytes":QUEUE_BYTES,"maxInflightRequests":INFLIGHT,"maxCallbacks":INFLIGHT});
    let mut limitations = profile.limitations.clone();
    limitations.push("Controller-only live attachment; non-owning observation is unsupported. Closing revokes attachment writes, never cancels an emitted native prompt.".into());
    // Only an explicit opt-in asks the driver; the connection and the backend id are read
    // together from its one captured Bridge.
    let seam = req
        .accepts_context_descriptor
        .then(|| attachment.accept_context_descriptors())
        .flatten();
    authority.context_descriptors = seam.is_some();
    let mut ack = json!({"version":1,"protocolVersion":1,"target":{"agentId":authority.target.agent_id.0,"runtimeId":authority.target.runtime_id.0,"sessionId":authority.target.session_id.0,"conversationId":authority.target.conversation_id},"access":"control","backend":backend,"sendMethods":methods,"limitations":limitations,"profile":{"protocolVersion":profile.protocol_version,"liveBufferCapacity":profile.live_buffer_capacity.get()},"framing":"u32be-jsonrpc","limits":limits});
    if let Some(seam) = seam {
        ack["descriptorSeam"] = json!(1);
        ack["nativeConnection"] = json!(seam.native_connection());
        ack["backendId"] = json!(seam.backend_id());
    }
    drop(gate);
    Ok((Arc::new(authority), attachment, ack))
}
