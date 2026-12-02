//! Connection-owned lossless sidecars and bounded live attachments. Primary compatibility is
//! separate from explicitly granted, ephemeral secondary context creation.
//! Raw setters use only the captured primary catalog; native receive order owns config state.
//! No live sidecar authority survives EOF/reconnect; retained bootstrap evidence is
//! historical and remains charged. Attachment revocation never kills the runtime.
use super::engine::native_bootstrap::{
    AcpNativeAuthPolicy, Bootstrap, Capture, NativeBootstrapState,
};
use super::raw_transport::{
    cached_initialize, edit, original_id, sdk_error, sdk_message, CachedInitializeProfile,
};
use agent_client_protocol::{
    Agent, Channel, ConnectionTo, Dispatch, Handled, RawJsonRpcMessage, Responder, UntypedMessage,
};
use async_trait::async_trait;
use futures::StreamExt;

use nexus_contracts::{
    acp::{AcpMessage, AcpMessageKind},
    acp_ports::*,
};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::{
        mpsc, oneshot, Mutex as AsyncMutex, Notify, OwnedMutexGuard, OwnedSemaphorePermit,
        Semaphore,
    },
};

#[path = "bootstrap_execution.rs"]
pub(super) mod bootstrap_execution;

// Reservations survive uncertainty/channel closure; only connection teardown resets this budget.
const MAX_CONTEXT_CREATION_ATTEMPTS: usize = 8;
const MAX_NATIVE_CONTEXT_ID_BYTES: usize = 4096;

#[derive(Clone)]
struct PrimaryHookContext {
    ports: super::engine::AcpHookContext,
    harness: String,
    deadline: std::time::Duration,
}

/// Dropping an owned waiter must also retire the broker offer. No answer payload survives here.
struct PrimaryElicitationLease {
    bridge: Weak<Bridge>,
    context: PrimaryHookContext,
    request_id: String,
    native_id: String,
    instance: Arc<()>,
    _slot: OwnedSemaphorePermit,
    _bytes: WriteReservation,
}

impl Drop for PrimaryElicitationLease {
    fn drop(&mut self) {
        self.context
            .ports
            .elicitation_port
            .retire_offer(&self.request_id);
        if let Some(bridge) = self.bridge.upgrade() {
            let mut state = bridge.state.lock().unwrap();
            if state
                .primary_elicitations
                .get(&self.native_id)
                .is_some_and(|instance| Arc::ptr_eq(instance, &self.instance))
            {
                state.primary_elicitations.remove(&self.native_id);
                state.legacy_origins.remove(&self.native_id);
            }
        }
    }
}

/// Separate public ingress and native transport policies. The native limit also
/// applies to the legacy SDK lane, unlike the smaller attachment ingress limit.
#[derive(Clone, Debug)]
pub struct AcpBridgeLimits {
    pub public_frame_bytes: usize,
    pub public_queued_bytes: usize,
    pub public_inflight: usize,
    pub receive_frames: usize,
    pub receive_bytes: usize,
    pub native_frame_bytes: usize,
    pub native_buffer_bytes: usize,
    pub native_inflight: usize,
}
impl Default for AcpBridgeLimits {
    fn default() -> Self {
        Self {
            public_frame_bytes: 16 * 1024 * 1024,
            public_queued_bytes: 32 * 1024 * 1024,
            public_inflight: 8,
            receive_frames: 64,
            receive_bytes: 32 * 1024 * 1024,
            native_frame_bytes: 64 * 1024 * 1024,
            native_buffer_bytes: 128 * 1024 * 1024,
            native_inflight: 32,
        }
    }
}
impl AcpBridgeLimits {
    pub(super) fn valid(&self) -> bool {
        let capacity = |value: usize| value > 0 && value <= Semaphore::MAX_PERMITS;
        [
            self.public_frame_bytes,
            self.public_queued_bytes,
            self.public_inflight,
            self.receive_frames,
            self.receive_bytes,
            self.native_frame_bytes,
            self.native_buffer_bytes,
            self.native_inflight,
        ]
        .into_iter()
        .all(capacity)
            && self.public_frame_bytes <= u32::MAX as usize
            && self.public_queued_bytes > self.public_frame_bytes
            && self.public_queued_bytes <= u32::MAX as usize
            && self.public_inflight > 1
            && self.receive_bytes <= u32::MAX as usize
            && self.native_frame_bytes >= self.public_frame_bytes
            && self.native_buffer_bytes > self.native_frame_bytes
            && self.native_buffer_bytes <= u32::MAX as usize
            && self
                .public_frame_bytes
                .checked_mul(3)
                .is_some_and(|reserve| reserve < self.native_buffer_bytes)
            && self.native_inflight > self.public_inflight
    }
}

struct Queued {
    value: AcpDriverMessage,
    _reservation: Arc<ReceiveReservation>,
}
struct ReceiveReservation {
    _bytes: OwnedSemaphorePermit,
    _native: OwnedSemaphorePermit,
    _normal: OwnedSemaphorePermit,
}
struct Scope {
    revoked: AtomicBool,
    public_initialized: AtomicBool,
    public_boolean_config: AtomicBool,
    admission: Mutex<()>,
    failure: Mutex<Option<AcpPortError>>,
    wake: Notify,
    tx: mpsc::Sender<Queued>,
    bytes: Arc<Semaphore>,
    native_bytes: Arc<Semaphore>,
    normal_bytes: Arc<Semaphore>,
    reserve_bytes: usize,
    ingress: Arc<Semaphore>,
    slots: Arc<Semaphore>,
    controls: Arc<Semaphore>,
    admissions: AtomicUsize,
    joined: Notify,
    alias: String,
    root: String,
    creation_attempted: AtomicBool,
    context_descriptors: AtomicBool,
}
impl Scope {
    fn fail(&self, error: AcpPortError) {
        let _admission = self.admission.lock().unwrap();
        if !self.revoked.swap(true, Ordering::AcqRel) {
            *self.failure.lock().unwrap() = Some(error);
        }
        self.wake.notify_waiters();
    }
    fn check(&self) -> AcpPortResult<()> {
        if self.revoked.load(Ordering::Acquire) {
            Err(AcpPortError::Closed)
        } else {
            Ok(())
        }
    }
    fn check_config(&self, options: Option<&Value>) -> AcpPortResult<()> {
        if !self.public_boolean_config.load(Ordering::Acquire) {
            if options
                .and_then(Value::as_array)
                .is_some_and(|options| options.iter().any(|option| option["type"] == "boolean"))
            {
                // Full native state is indivisible. Explicitly fail this scope;
                // never strip boolean entries, change native negotiation or replay.
                return Err(AcpPortError::Unsupported);
            }
        }
        Ok(())
    }
    /// Only callers with known method correlation may interpret a result's configOptions.
    /// A same-named extension field in prompt/initialize/unknown results stays opaque.
    fn push_config(&self, message: AcpDriverMessage, bytes: usize) -> AcpPortResult<()> {
        if let AcpDriverMessage::Message(message) = &message {
            self.check_config(message.value()["result"].get("configOptions"))?;
        }
        self.push(message, bytes)
    }
    fn push(&self, message: AcpDriverMessage, bytes: usize) -> AcpPortResult<()> {
        if let AcpDriverMessage::Message(message) = &message {
            if message.method() == Some("session/update")
                && message.value()["params"]["update"]["sessionUpdate"] == "config_option_update"
            {
                self.check_config(message.value()["params"]["update"].get("configOptions"))?;
            }
        }
        let reservation = self.reserve_receive(bytes, bytes)?;
        self.push_reserved(message, reservation)
    }
    fn reserve_receive(
        &self,
        public_bytes: usize,
        retained_bytes: usize,
    ) -> AcpPortResult<Arc<ReceiveReservation>> {
        self.check()?;
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(
                public_bytes
                    .try_into()
                    .map_err(|_| AcpPortError::StreamGap)?,
            )
            .map_err(|_| AcpPortError::StreamGap)?;
        let charge = retained_bytes
            .checked_mul(3)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(AcpPortError::StreamGap)?;
        if self.native_bytes.available_permits() < charge as usize + self.reserve_bytes {
            return Err(AcpPortError::StreamGap);
        }
        let normal = self
            .normal_bytes
            .clone()
            .try_acquire_many_owned(charge)
            .map_err(|_| AcpPortError::StreamGap)?;
        let native = self
            .native_bytes
            .clone()
            .try_acquire_many_owned(charge)
            .map_err(|_| AcpPortError::StreamGap)?;
        Ok(Arc::new(ReceiveReservation {
            _bytes: permit,
            _native: native,
            _normal: normal,
        }))
    }
    fn push_reserved(
        &self,
        message: AcpDriverMessage,
        reservation: Arc<ReceiveReservation>,
    ) -> AcpPortResult<()> {
        self.check()?;
        self.tx
            .try_send(Queued {
                value: message,
                _reservation: reservation,
            })
            .map_err(|_| AcpPortError::StreamGap)
    }
}
struct Outgoing {
    observation: Option<Arc<super::primary_observation::PromptProjection>>,
    // Keep the exact prompt's turn fence through cancel emission/flush. A completed prompt
    // cannot release a successor into the native context while this cancel is still queued.
    cancel_owner: Option<(String, Arc<OwnedMutexGuard<()>>)>,
    raw: String,
    admitted: Option<oneshot::Sender<AcpPortResult<()>>>,
    scope: Weak<Scope>,
    _bytes: OwnedSemaphorePermit,
    _control: Option<OwnedSemaphorePermit>,
    _join: Admission,
    _native: Option<OwnedSemaphorePermit>,
    _request_slot: Option<OwnedSemaphorePermit>,
    _native_control: Option<OwnedSemaphorePermit>,
}
struct Admission(Arc<Scope>);
impl Admission {
    fn new(scope: &Arc<Scope>) -> Self {
        scope.admissions.fetch_add(1, Ordering::AcqRel);
        Self(scope.clone())
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.0.admissions.fetch_sub(1, Ordering::AcqRel);
        self.0.joined.notify_waiters();
    }
}
struct Pending {
    active: Option<crate::active_turns::ActiveTurnGuard>,
    observation: Option<Arc<super::primary_observation::PromptProjection>>,
    root: String,
    turn: Arc<OwnedMutexGuard<()>>,
    original: AcpMessage,
    scope: Weak<Scope>,
    _slot: OwnedSemaphorePermit,
    _native: OwnedSemaphorePermit,
    _normal: OwnedSemaphorePermit,
}
impl Drop for Pending {
    fn drop(&mut self) {
        // Cleanup settles activity but is not evidence of a successful native turn end.
        if let Some(observation) = &self.observation {
            observation.finish();
        }
    }
}
struct PendingCreation {
    key: String,
    original: AcpMessage,
    scope: Weak<Scope>,
    _reservation: WriteReservation,
    _slot: OwnedSemaphorePermit,
    turn: Option<OwnedMutexGuard<()>>,
}
/// Shares native request reservations, but never the prompt's turn fence or a waiter task.
struct PendingConfig {
    original: AcpMessage,
    scope: Weak<Scope>,
    _slot: OwnedSemaphorePermit,
    _native: OwnedSemaphorePermit,
    _normal: OwnedSemaphorePermit,
}
struct ChildContext {
    alias: String,
    scope: Weak<Scope>,
    _reservation: WriteReservation,
}
struct NativeRequest {
    method: String,
    instance: Arc<()>,
    _slot: OwnedSemaphorePermit,
    _normal_slot: Option<OwnedSemaphorePermit>,
}
fn refused_configuration_identity(message: &AcpMessage) -> AcpMessage {
    AcpMessage::parse(
        1,
        &serde_json::json!({
            "jsonrpc":"2.0", "id":message.id().unwrap(),
            "error":{"code":-32602,"message":"native ACP setter response session identity mismatch"}
        })
        .to_string(),
    )
    .expect("locally constructed correlated ACP error")
}
pub(super) struct WriteReservation {
    _bytes: OwnedSemaphorePermit,
    _normal: Option<OwnedSemaphorePermit>,
    _control: Option<OwnedSemaphorePermit>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LegacyWriteOutcome {
    /// Bytes were written to native stdin and flushed locally.
    WrittenAndFlushed,
    /// Connection closed or write was rejected BEFORE any bytes were written to native stdin.
    ClosedBeforeWrite(String),
    /// Write to native stdin was attempted but failed or timed out; delivery is uncertain.
    WriteFailedOrUncertain(String),
}

struct LegacyWrite {
    raw: String,
    _reservation: WriteReservation,
    admitted: Option<oneshot::Sender<Result<(), String>>>,
    outcome: Option<oneshot::Sender<LegacyWriteOutcome>>,
    bootstrap: Option<bootstrap_execution::BootstrapWrite>,
    primary: Option<(String, tokio_util::sync::CancellationToken)>,
}

pub(super) struct PreparedLegacyPromptWrite {
    raw_preview: String,
    reservation: WriteReservation,
    normal: OwnedSemaphorePermit,
    slot: OwnedSemaphorePermit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PromptCommitError {
    DisconnectedOrStaleRoot(String),
    AttemptClosed,
    Serialization(String),
}
struct Incoming {
    raw_owned_update: bool,
    message: Option<AcpMessage>,
    barrier: bool,
    ack: oneshot::Sender<()>,
}
#[derive(Default)]
struct State {
    observation_root: tokio_util::sync::CancellationToken,
    connected: bool,
    root: Option<String>,
    initialize: Option<AcpMessage>,
    scope: Option<Weak<Scope>>,
    outgoing: HashMap<String, Outgoing>,
    pending: HashMap<String, Pending>,
    config: HashMap<String, PendingConfig>,
    controls: HashMap<String, Outgoing>,
    native_requests: HashMap<String, NativeRequest>,
    legacy_writes: HashMap<String, LegacyWrite>,
    legacy_origins: HashMap<String, AcpMessage>,
    primary_elicitations: HashMap<String, Arc<()>>,
    next_elicitation: u64,
    incoming: Option<Incoming>,
    creation_captured: bool,
    creation_workspace: Option<String>,
    creation_attempts: usize,
    creation: Option<PendingCreation>,
    children: HashMap<String, ChildContext>,
    bootstrap: Option<Bootstrap>,
}
pub(super) struct Bridge {
    observation_retired: tokio_util::sync::CancellationToken,
    state: Mutex<State>,
    // Whenever both are needed, acquire BridgeState before NativeSessionState.
    native_state: Arc<Mutex<super::session_config::NativeSessionState>>,
    model_metadata: Arc<Mutex<super::model_metadata::ModelMetadataCollector>>,
    owner: String,
    backend: std::sync::OnceLock<String>,
    limits: AcpBridgeLimits,
    bytes: Arc<Semaphore>,
    normal_bytes: Arc<Semaphore>,
    inbound_slots: Arc<Semaphore>,
    normal_requests: Arc<Semaphore>,
    control_slots: Arc<Semaphore>,
    bootstrap_slot: Arc<Semaphore>,
    stop: Notify,
    promotion_timeout: Mutex<std::time::Duration>,
    hook_context: std::sync::OnceLock<PrimaryHookContext>,
    hook_tasks: Mutex<tokio::task::JoinSet<()>>,
}
impl Bridge {
    pub fn new(
        limits: AcpBridgeLimits,
        native_state: Arc<Mutex<super::session_config::NativeSessionState>>,
        model_metadata: Arc<Mutex<super::model_metadata::ModelMetadataCollector>>,
        owner: String,
        auth_policy: AcpNativeAuthPolicy,
        bootstrap_slot: Arc<Semaphore>,
    ) -> Arc<Self> {
        let bytes = Arc::new(Semaphore::new(limits.native_buffer_bytes));
        let normal_bytes = Arc::new(Semaphore::new(
            limits.native_buffer_bytes - 3 * limits.public_frame_bytes,
        ));
        let inbound_slots = Arc::new(Semaphore::new(limits.native_inflight));
        let normal_requests = Arc::new(Semaphore::new(limits.native_inflight - 2));
        let observation_retired = tokio_util::sync::CancellationToken::new();
        Arc::new(Self {
            observation_retired: observation_retired.clone(),
            state: Mutex::new(State {
                observation_root: observation_retired.child_token(),
                connected: true,
                bootstrap: Some(Bootstrap::new(auth_policy)),
                ..Default::default()
            }),
            native_state,
            model_metadata,
            owner,
            backend: std::sync::OnceLock::new(),
            limits,
            bytes,
            normal_bytes,
            inbound_slots,
            normal_requests,
            control_slots: Arc::new(Semaphore::new(2)),
            bootstrap_slot,
            stop: Notify::new(),
            promotion_timeout: Mutex::new(super::engine::SESSION_OPEN_TIMEOUT),
            hook_context: std::sync::OnceLock::new(),
            hook_tasks: Mutex::new(tokio::task::JoinSet::new()),
        })
    }
    /// Only trusted engine assembly supplies daemon-owned AID/RID and decision ports, before I/O.
    pub(super) fn capture_hook_context(
        &self,
        ports: super::engine::AcpHookContext,
        harness: String,
        deadline: std::time::Duration,
    ) {
        if ports.agent_id.0.trim().is_empty() || ports.runtime_id.0.trim().is_empty() {
            return;
        }
        let _ = self.hook_context.set(PrimaryHookContext {
            ports,
            harness,
            deadline: deadline.max(std::time::Duration::from_millis(1)).min(
                std::time::Duration::from_millis(
                    nexus_harness_core::MAX_SYNCHRONOUS_HOOK_DEADLINE_MS,
                ),
            ),
        });
    }

    /// Teardown cancels first, then joins the bounded owned decision/audit waiters.
    pub(super) async fn drain_hook_tasks(&self) {
        let mut tasks = {
            let mut guard = self.hook_tasks.lock().unwrap();
            std::mem::replace(&mut *guard, tokio::task::JoinSet::new())
        };
        if tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
    }
    pub(super) fn set_promotion_timeout(&self, timeout: std::time::Duration) {
        *self.promotion_timeout.lock().unwrap() = timeout;
    }
    /// Trusted engine assembly captures its backend identity once, before any attachment.
    /// Without it the context-descriptor seam is unsupported on this connection.
    pub(super) fn capture_backend(&self, backend: &str) {
        let _ = self.backend.set(backend.into());
    }
    /// This exact Bridge's connection incarnation while it is connected and still owns the
    /// native catalog. Never a successor's value: a replacement is a different Bridge.
    pub(super) fn live_connection(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        (state.connected && self.native_state.lock().unwrap().owner == self.owner)
            .then(|| self.owner.clone())
    }
    /// Queue server-only provenance for one correlated successful creation on its exact
    /// receiving scope, under the same bounded receive admission as the public response.
    fn push_context_descriptor(
        &self,
        scope: &Scope,
        public: &AcpMessage,
        root: &str,
    ) -> AcpPortResult<()> {
        let backend = self.backend.get().ok_or(AcpPortError::Unsupported)?;
        let descriptor = AcpContextDescriptor::new(public, root, &self.owner, backend)
            .ok_or(AcpPortError::InvalidMessageKind)?;
        // A response its scope must refuse never leaves provenance behind it.
        scope.check_config(public.value()["result"].get("configOptions"))?;
        // Upper bound of the writer's frame: fixed envelope plus JSON-escaped fields.
        let fields = [descriptor.public_session_id(), root, &self.owner, backend];
        let bytes = 256
            + descriptor.response_id().len()
            + 2 * fields.iter().map(|field| field.len()).sum::<usize>();
        scope.push(AcpDriverMessage::ContextDescriptor(descriptor), bytes)
    }
    pub(super) fn native_failure(&self, message: &str) {
        let scope = {
            let mut state = self.state.lock().unwrap();
            if let Some(bootstrap) = state.bootstrap.as_mut() {
                bootstrap.retire();
            }
            state.scope.as_ref().and_then(Weak::upgrade)
        };
        if let Some(scope) = scope {
            scope.fail(local_error(message));
        }
        self.stop.notify_waiters();
    }
    fn reserve_write(
        &self,
        raw: &str,
        control: bool,
    ) -> Result<WriteReservation, agent_client_protocol::Error> {
        let refused =
            || agent_client_protocol::Error::new(-32000, "native ACP submission capacity refused");
        if raw.len() > self.limits.native_frame_bytes {
            return Err(refused());
        }
        let charge = raw
            .len()
            .checked_mul(3)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(refused)?;
        let control = if control {
            Some(
                self.control_slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| refused())?,
            )
        } else {
            None
        };
        let normal = if control.is_none() {
            Some(
                self.normal_bytes
                    .clone()
                    .try_acquire_many_owned(charge)
                    .map_err(|_| refused())?,
            )
        } else {
            None
        };
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(charge)
            .map_err(|_| refused())?;
        Ok(WriteReservation {
            _bytes: bytes,
            _normal: normal,
            _control: control,
        })
    }
    /// Every typed app request acquires bytes and native request ownership BEFORE
    /// entering SDK unbounded actors. The same state fence precedes wire emission.
    pub(super) fn send_legacy_request<T: agent_client_protocol::JsonRpcRequest>(
        self: &Arc<Self>,
        connection: &ConnectionTo<Agent>,
        request: T,
    ) -> Result<agent_client_protocol::SentRequest<T::Response>, agent_client_protocol::Error> {
        self.send_legacy_request_inner(connection, request, None)
            .map(|(sent, _)| sent)
    }

    pub(super) fn send_initial_new(
        self: &Arc<Self>,
        connection: &ConnectionTo<Agent>,
        request: agent_client_protocol::schema::v1::NewSessionRequest,
        workspace: Option<String>,
    ) -> Result<
        (
            agent_client_protocol::SentRequest<
                agent_client_protocol::schema::v1::NewSessionResponse,
            >,
            Option<Capture>,
        ),
        agent_client_protocol::Error,
    > {
        self.send_legacy_request_inner(connection, request, Some(workspace))
    }

    fn send_legacy_request_inner<T: agent_client_protocol::JsonRpcRequest>(
        self: &Arc<Self>,
        connection: &ConnectionTo<Agent>,
        request: T,
        bootstrap_workspace: Option<Option<String>>,
    ) -> Result<
        (
            agent_client_protocol::SentRequest<T::Response>,
            Option<Capture>,
        ),
        agent_client_protocol::Error,
    > {
        // This consumes eligibility even when subsequent serialization/admission fails.
        // Policy is captured in this Bridge, never read back from mutable engine fields.
        let bootstrap_workspace = bootstrap_workspace.filter(|_| {
            let mut state = self.state.lock().unwrap();
            let eligible = state.bootstrap.as_mut().is_some_and(Bootstrap::attempt);
            eligible
                && state.connected
                && state.root.is_none()
                && self.native_state.lock().unwrap().owner == self.owner
        });
        let untyped = request.to_untyped_message().map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let preview = RawJsonRpcMessage::request(
            untyped.method.clone(),
            untyped.params.clone(),
            agent_client_protocol::schema::v1::RequestId::Str(
                "00000000-0000-0000-0000-000000000000".into(),
            ),
        )
        .map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let mut raw = serde_json::to_string(&preview).map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let initialize = untyped.method == "initialize";
        if initialize {
            raw = super::raw_transport::initialize_boolean_config(&raw).map_err(|_| {
                agent_client_protocol::Error::new(
                    -32000,
                    "native ACP initialize capability refused",
                )
            })?;
        }
        let reservation = self.reserve_write(&raw, false)?;
        // Retained evidence is a distinct copy from the queued legacy write. Both
        // reservations survive for their actual owners, and share the native aggregate.
        // Failure to retain does NOT alter the ordinary native request/error behavior.
        let retention = bootstrap_workspace.and_then(|workspace| {
            let slot = self.bootstrap_slot.clone().try_acquire_owned().ok()?;
            let bytes = self.reserve_write(&raw, false).ok()?;
            Some((workspace, slot, bytes))
        });
        let normal = self
            .normal_requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                agent_client_protocol::Error::new(-32000, "native ACP request capacity refused")
            })?;
        let slot = self
            .inbound_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                agent_client_protocol::Error::new(-32000, "native ACP request capacity refused")
            })?;
        let mut state = self.state.lock().unwrap();
        if !state.connected {
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP connection unavailable",
            ));
        }
        let setter = matches!(
            untyped.method.as_str(),
            "session/set_config_option" | "session/set_mode"
        );
        let mut catalog = self.native_state.lock().unwrap();
        if setter {
            if catalog.owner != self.owner {
                return Err(agent_client_protocol::Error::new(
                    -32000,
                    "native ACP binding changed",
                ));
            }
            catalog
                .validate(&untyped.method, &untyped.params)
                .map_err(|error| agent_client_protocol::Error::new(error.code, error.message))?;
        }
        let sent =
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
                connection.send_request(request)
            });
        let id = sent.id();
        if initialize {
            catalog.admit_initialize(&self.owner, true);
        }
        if setter {
            catalog.pending = Some((id.clone(), None));
            catalog.register_config(&self.owner, &id, &untyped.params["sessionId"]);
        }
        drop(catalog);
        let key = id_key(&id);
        let raw = edit(&raw, Some(&id), None).map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let instance = Arc::new(());
        let capture = retention.and_then(|(workspace, slot, bytes)| {
            let request = AcpMessage::parse(1, &raw).ok()?;
            state.bootstrap.as_mut()?.register(
                request,
                self.owner.clone(),
                workspace,
                instance.clone(),
                slot,
                bytes,
            );
            Some(Capture::new(self, instance.clone()))
        });
        state.native_requests.insert(
            key.clone(),
            NativeRequest {
                method: untyped.method,
                instance,
                _slot: slot,
                _normal_slot: Some(normal),
            },
        );
        state.legacy_writes.insert(
            format!("request:{key}"),
            LegacyWrite {
                raw,
                _reservation: reservation,
                admitted: None,
                outcome: None,
                bootstrap: None,
                primary: None,
            },
        );
        Ok((sent, capture))
    }

    pub(super) fn exclude_initial_authentication(&self) {
        if let Some(bootstrap) = self.state.lock().unwrap().bootstrap.as_mut() {
            bootstrap.retire();
        }
    }

    pub(super) fn native_bootstrap_state(&self) -> NativeBootstrapState {
        let state = self.state.lock().unwrap();
        if state.connected
            && state.root.is_none()
            && self.native_state.lock().unwrap().owner == self.owner
        {
            if let Some(bootstrap) = &state.bootstrap {
                return bootstrap.snapshot();
            }
        }
        NativeBootstrapState::NotAwaitingAuthentication
    }

    pub(super) fn confirm_bootstrap(&self, instance: &Arc<()>) {
        let mut state = self.state.lock().unwrap();
        if state.connected
            && state.root.is_none()
            && self.native_state.lock().unwrap().owner == self.owner
        {
            if let Some(bootstrap) = state.bootstrap.as_mut() {
                bootstrap.confirm(instance, &self.owner);
            }
        } else if let Some(bootstrap) = state.bootstrap.as_mut() {
            bootstrap.retire();
        }
    }

    pub(super) fn cancel_bootstrap(&self, instance: &Arc<()>) {
        if let Some(bootstrap) = self.state.lock().unwrap().bootstrap.as_mut() {
            bootstrap.cancel(instance);
        }
    }

    /// Pre-serialize and acquire nonblocking write-capacity & slot permits for a `session/prompt`
    /// request WITHOUT touching any mutex. Keeps `Bridge.state` as a true leaf with zero
    /// mutations when capacity or frame limits fail.
    pub(super) fn prepare_legacy_prompt_write<T: agent_client_protocol::JsonRpcRequest>(
        &self,
        request: &T,
    ) -> Result<PreparedLegacyPromptWrite, String> {
        let untyped = request
            .to_untyped_message()
            .map_err(|_| "native ACP serialization refused".to_string())?;
        let preview = RawJsonRpcMessage::request(
            untyped.method,
            untyped.params,
            agent_client_protocol::schema::v1::RequestId::Str(
                "00000000-0000-0000-0000-000000000000".into(),
            ),
        )
        .map_err(|_| "native ACP serialization refused".to_string())?;
        let raw_preview = serde_json::to_string(&preview)
            .map_err(|_| "native ACP serialization refused".to_string())?;
        let reservation = self
            .reserve_write(&raw_preview, false)
            .map_err(|e| e.message)?;
        let normal = self
            .normal_requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| "native ACP request capacity refused".to_string())?;
        let slot = self
            .inbound_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| "native ACP request capacity refused".to_string())?;
        Ok(PreparedLegacyPromptWrite {
            raw_preview,
            reservation,
            normal,
            slot,
        })
    }

    /// True-leaf commit under `Bridge.state`: verifies `connected` + exact `expected_root`,
    /// checks `try_enter()` LAST (atomic point of no return), and on success synchronously
    /// enqueues the `LegacyWrite` carrying `write_admitted_tx` before dropping `Bridge.state`.
    pub(super) fn commit_legacy_prompt_write<T: agent_client_protocol::JsonRpcRequest>(
        &self,
        connection: &ConnectionTo<Agent>,
        expected_root: &str,
        request: T,
        prepared: PreparedLegacyPromptWrite,
        try_enter: impl FnOnce() -> bool,
    ) -> Result<
        (
            agent_client_protocol::SentRequest<T::Response>,
            oneshot::Receiver<Result<(), String>>,
        ),
        PromptCommitError,
    > {
        let mut state = self.state.lock().unwrap();
        if !state.connected {
            return Err(PromptCommitError::DisconnectedOrStaleRoot(
                "native ACP connection unavailable".into(),
            ));
        }
        if state.root.as_deref() != Some(expected_root) {
            return Err(PromptCommitError::DisconnectedOrStaleRoot(
                "native ACP bridge root changed before prompt admission".into(),
            ));
        }
        if !try_enter() {
            return Err(PromptCommitError::AttemptClosed);
        }
        let sent =
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
                connection.send_request(request)
            });
        let id = sent.id();
        let key = id_key(&id);
        let raw = edit(&prepared.raw_preview, Some(&id), None).map_err(|_| {
            PromptCommitError::Serialization("native ACP serialization refused".into())
        })?;
        let (admitted_tx, admitted_rx) = oneshot::channel();
        state.native_requests.insert(
            key.clone(),
            NativeRequest {
                method: "session/prompt".into(),
                instance: Arc::new(()),
                _slot: prepared.slot,
                _normal_slot: Some(prepared.normal),
            },
        );
        state.legacy_writes.insert(
            format!("request:{key}"),
            LegacyWrite {
                raw,
                _reservation: prepared.reservation,
                admitted: Some(admitted_tx),
                outcome: None,
                bootstrap: None,
                primary: None,
            },
        );
        Ok((sent, admitted_rx))
    }

    pub(super) fn is_disconnected(&self) -> bool {
        !self.state.lock().unwrap().connected
    }
    pub(super) fn send_legacy_notification<T: agent_client_protocol::JsonRpcNotification>(
        &self,
        connection: &ConnectionTo<Agent>,
        notification: T,
    ) -> Result<(), agent_client_protocol::Error> {
        let mut untyped = notification.to_untyped_message().map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let raw = serde_json::to_string(
            &RawJsonRpcMessage::notification(untyped.method.clone(), untyped.params.clone())
                .map_err(|_| {
                    agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
                })?,
        )
        .map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
        })?;
        let reservation = self.reserve_write(&raw, true)?;
        let token = nexus_common::new_binding_id();
        let Some(params) = untyped.params.as_object_mut() else {
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP notification admission refused",
            ));
        };
        params.insert(
            "_nexus_private_bridge_admission".into(),
            Value::String(token.clone()),
        );
        let mut state = self.state.lock().unwrap();
        if !state.connected {
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP connection unavailable",
            ));
        }
        let key = format!("notification:{token}");
        state.legacy_writes.insert(
            key.clone(),
            LegacyWrite {
                raw,
                _reservation: reservation,
                admitted: None,
                outcome: None,
                bootstrap: None,
                primary: None,
            },
        );
        if tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            connection.send_notification(untyped)
        })
        .is_err()
        {
            state.legacy_writes.remove(&key);
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP SDK submission failed",
            ));
        }
        Ok(())
    }
    pub(super) fn send_legacy_response<T: agent_client_protocol::JsonRpcResponse>(
        &self,
        responder: Responder<T>,
        response: Result<T, agent_client_protocol::Error>,
    ) -> Result<(), agent_client_protocol::Error> {
        self.send_legacy_response_with_ack(responder, response)
            .map(|_| ())
    }
    pub(super) fn send_legacy_response_with_ack<T: agent_client_protocol::JsonRpcResponse>(
        &self,
        responder: Responder<T>,
        response: Result<T, agent_client_protocol::Error>,
    ) -> Result<oneshot::Receiver<LegacyWriteOutcome>, agent_client_protocol::Error> {
        self.send_legacy_response_guarded(responder, response, None)
    }
    fn send_legacy_response_guarded<T: agent_client_protocol::JsonRpcResponse>(
        &self,
        responder: Responder<T>,
        response: Result<T, agent_client_protocol::Error>,
        primary: Option<(&str, &tokio_util::sync::CancellationToken)>,
    ) -> Result<oneshot::Receiver<LegacyWriteOutcome>, agent_client_protocol::Error> {
        let id = responder.id();
        let result = match response.clone() {
            Ok(value) => Ok(value.into_json(responder.method()).map_err(|_| {
                agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
            })?),
            Err(error) => Err(error),
        };
        let prototype = AcpMessage::parse(
            1,
            &format!(r#"{{"jsonrpc":"2.0","id":{},"result":null}}"#, id),
        )
        .map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP response admission refused")
        })?;
        let sdk = sdk_message(&prototype).map_err(|_| {
            agent_client_protocol::Error::new(-32000, "native ACP response admission refused")
        })?;
        let native_id = sdk.response_id().unwrap().clone();
        let raw = serde_json::to_string(&RawJsonRpcMessage::response(native_id, result)).map_err(
            |_| agent_client_protocol::Error::new(-32000, "native ACP serialization refused"),
        )?;
        let mut state = self.state.lock().unwrap();
        if !state.connected
            || primary.is_some_and(|(root, cancel)| {
                cancel.is_cancelled()
                    || state.root.as_deref() != Some(root)
                    || self.native_state.lock().unwrap().owner != self.owner
            })
        {
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP connection unavailable",
            ));
        }
        let id_key = id_key(&id);
        let key = format!("response:{id_key}");
        if state.legacy_writes.contains_key(&key) || state.outgoing.contains_key(&key) {
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP response instance overlap",
            ));
        }
        let raw = if let Some(original) = state.legacy_origins.get(&id_key) {
            original_id(&raw, original.raw_json()).map_err(|_| {
                agent_client_protocol::Error::new(-32000, "native ACP serialization refused")
            })?
        } else {
            raw
        };
        let reservation = self.reserve_write(&raw, true)?;
        let (outcome_tx, outcome_rx) = oneshot::channel();
        state.legacy_origins.remove(&id_key);
        state.legacy_writes.insert(
            key.clone(),
            LegacyWrite {
                raw,
                _reservation: reservation,
                admitted: None,
                outcome: Some(outcome_tx),
                bootstrap: None,
                primary: primary.map(|(root, cancel)| (root.to_owned(), cancel.clone())),
            },
        );
        if tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            responder.respond_with_result(response)
        })
        .is_err()
        {
            state.legacy_writes.remove(&key);
            return Err(agent_client_protocol::Error::new(
                -32000,
                "native ACP SDK submission failed",
            ));
        }
        Ok(outcome_rx)
    }
    pub fn bind_root(&self, root: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(bootstrap) = state.bootstrap.as_mut() {
            bootstrap.retire();
        }
        if state.root.as_deref() != Some(root) {
            state.observation_root.cancel();
            state.observation_root = self.observation_retired.child_token();
            for pending in state.pending.values() {
                if let Some(observation) = &pending.observation {
                    observation.stop("native_primary_replaced");
                }
            }
            if let Some(scope) = state.scope.take().and_then(|v| v.upgrade()) {
                scope.fail(AcpPortError::StaleBinding);
            }
            state.root = Some(root.into());
        }
    }
    /// Called once by trusted primary binding assembly, never by public session/new.
    pub fn capture_creation(&self, workspace: Option<String>) {
        let mut state = self.state.lock().unwrap();
        if !state.creation_captured {
            state.creation_captured = true;
            state.creation_workspace = workspace;
        }
    }
    pub fn allows_primary_projection(&self, root: &str) -> bool {
        let state = self.state.lock().unwrap();
        // Preserve the legacy typed lane until this connection actually emits a secondary open.
        // Thereafter only the exact captured primary can reach its projection/buffers.
        state.creation_attempts == 0 || state.root.as_deref() == Some(root)
    }
    pub fn disconnect(&self) {
        let mut state = self.state.lock().unwrap();
        state.observation_root.cancel();
        for pending in state.pending.values() {
            if let Some(observation) = &pending.observation {
                observation.stop("native_disconnected_before_result");
            }
        }
        state.connected = false;
        if let Some(bootstrap) = state.bootstrap.as_mut() {
            bootstrap.retire();
        }
        if let Some(scope) = state.scope.take().and_then(|v| v.upgrade()) {
            scope.fail(AcpPortError::StaleBinding);
        }
        for (_, mut outgoing) in state.outgoing.drain() {
            if let Some(tx) = outgoing.admitted.take() {
                let _ = tx.send(Err(AcpPortError::StaleBinding));
            }
        }
        for (_, mut outgoing) in state.controls.drain() {
            if let Some(tx) = outgoing.admitted.take() {
                let _ = tx.send(Err(AcpPortError::StaleBinding));
            }
        }
        state.pending.clear();
        state.config.clear();
        self.native_state
            .lock()
            .unwrap()
            .retire_configs(&self.owner);
        self.native_state.lock().unwrap().disconnect(&self.owner);
        state.native_requests.clear();
        for (_, mut write) in state.legacy_writes.drain() {
            if let Some(tx) = write.admitted.take() {
                let _ = tx.send(Err(
                    "native ACP connection closed before prompt write completed".into(),
                ));
            }
            if let Some(tx) = write.outcome.take() {
                let _ = tx.send(LegacyWriteOutcome::ClosedBeforeWrite(
                    "native ACP connection closed before response write".into(),
                ));
            }
        }
        state.legacy_origins.clear();
        state.primary_elicitations.clear();
        state.incoming.take();
        state.creation.take();
        state.children.clear();
    }
    /// Explicit source disposal is distinct from EOF: a previously received correlated
    /// result may drain after ordinary EOF, but never after this owner is knowingly retired.
    pub fn retire_observation(&self) {
        self.observation_retired.cancel();
    }
    pub fn initialize(&self) -> Option<Value> {
        self.state
            .lock()
            .unwrap()
            .initialize
            .as_ref()
            .map(|m| m.value()["result"].clone())
    }
    pub fn attach(
        self: &Arc<Self>,
        target: &AcpSessionTarget,
        connection: ConnectionTo<Agent>,
        turn: Arc<AsyncMutex<()>>,
    ) -> AcpPortResult<AcpAttachment> {
        self.attach_observed(target, connection, turn, None)
    }
    pub fn attach_observed(
        self: &Arc<Self>,
        target: &AcpSessionTarget,
        connection: ConnectionTo<Agent>,
        turn: Arc<AsyncMutex<()>>,
        observation: Option<super::AcpPrimaryObservation>,
    ) -> AcpPortResult<AcpAttachment> {
        if target
            .conversation_id
            .as_deref()
            .is_some_and(|id| id != "primary")
        {
            return Err(AcpPortError::Unsupported);
        }
        let mut state = self.state.lock().unwrap();
        if !state.connected {
            return Err(AcpPortError::StaleBinding);
        }
        // An actual created root may be staged for adoption, but is not a
        // primary attachment until the exact promotion lease commits.
        if state
            .bootstrap
            .as_ref()
            .is_some_and(|bootstrap| !bootstrap.execution.primary_available())
        {
            return Err(AcpPortError::InvalidTarget);
        }
        if state.initialize.as_ref().is_none_or(|snapshot| {
            super::raw_transport::exact_integer(&snapshot.value()["result"]["protocolVersion"])
                != Ok(1)
        }) {
            return Err(AcpPortError::Unsupported);
        }
        let root = state.root.clone().ok_or(AcpPortError::InvalidTarget)?;
        if state
            .scope
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|v| !v.revoked.load(Ordering::Acquire))
        {
            return Err(local_error("ACP primary attachment is busy"));
        }
        let (tx, rx) = mpsc::channel(self.limits.receive_frames);
        let scope = Arc::new(Scope {
            revoked: AtomicBool::new(false),
            public_initialized: AtomicBool::new(false),
            public_boolean_config: AtomicBool::new(false),
            admission: Mutex::new(()),
            failure: Mutex::new(None),
            wake: Notify::new(),
            tx,
            bytes: Arc::new(Semaphore::new(self.limits.receive_bytes)),
            native_bytes: self.bytes.clone(),
            normal_bytes: self.normal_bytes.clone(),
            reserve_bytes: self.limits.public_frame_bytes,
            ingress: Arc::new(Semaphore::new(self.limits.public_queued_bytes)),
            slots: Arc::new(Semaphore::new(self.limits.public_inflight)),
            controls: Arc::new(Semaphore::new(2)),
            admissions: AtomicUsize::new(0),
            joined: Notify::new(),
            alias: "primary".into(),
            root,
            creation_attempted: AtomicBool::new(false),
            context_descriptors: AtomicBool::new(false),
        });
        state.scope = Some(Arc::downgrade(&scope));
        let mut methods = BTreeSet::from([
            "initialize".into(),
            "session/prompt".into(),
            "session/cancel".into(),
        ]);
        if state.creation_workspace.is_some() {
            methods.insert("session/new".into());
        }
        let catalog = self.native_state.lock().unwrap();
        if catalog.owner == self.owner
            && catalog
                .session
                .as_ref()
                .is_some_and(|session| session["sessionId"] == scope.root)
        {
            methods.extend(
                catalog
                    .methods()
                    .into_iter()
                    .filter(|method| *method != "session/cancel")
                    .map(str::to_owned),
            );
        }
        drop(catalog);
        let mut profile = AcpCapabilityProfile { protocol_version: 1, backend: AcpSessionBackend::NativeAcp, send_methods: methods, live_buffer_capacity: NonZeroUsize::new(self.limits.receive_frames).unwrap(), limitations: vec!["Initialize is a cached launch snapshot. When explicitly granted, session/new creates one ephemeral channel-local secondary context in the captured workspace; existing workspace hooks/configuration and process capabilities may execute. No load/list/resume/delete, durable addressability, projection or history for secondary contexts. Eight lifetime creation attempts per native connection; one pending creation. Channel close does not cancel/delete native work.".into(), "Native capabilities are fixed at launch; schema admission is not execution support. Trusted kernel caller precondition; channel ACL belongs to the caller boundary.".into(), format!("Public ingress {} bytes/frame, {} queued bytes, {} in-flight; native transport {} bytes/frame, {} in-flight including legacy calls.", self.limits.public_frame_bytes, self.limits.public_queued_bytes, self.limits.public_inflight, self.limits.native_frame_bytes, self.limits.native_inflight)] };

        profile.limitations.push("Boolean config is negotiated once per public scope by initialize clientCapabilities.session.configOptions.boolean:{}; omission/null is unsupported. It never reinitializes native execution. Boolean-bearing full setters and session/new require public opt-in; unexpected full boolean config closes an unopted scope without filtering or rollback. HTTP configuration retains the complete native state.".into());
        let driver = Arc::new(Driver {
            bridge: self.clone(),
            scope: scope.clone(),
            connection,
            turn,
            observation,
        });
        let mut resolved = target.clone();
        resolved.conversation_id = Some(scope.alias.clone());
        AcpAttachment::new(resolved, profile, driver, Box::new(Receiver { scope, rx }))
    }

    /// Admits only the daemon's exact bound primary. Public attachment/secondary callbacks
    /// retain their existing owner, and pre-session/request-scoped callbacks stay unsupported.
    fn admit_primary_elicitation(
        self: &Arc<Self>,
        original: &AcpMessage,
    ) -> Option<(PrimaryElicitationLease, tokio_util::sync::CancellationToken)> {
        let context = self.hook_context.get()?.clone();
        let params = &original.value()["params"];
        if original.method() != Some("elicitation/create")
            || !matches!(params["mode"].as_str(), Some("form" | "url"))
        {
            return None;
        }
        let root = params["sessionId"].as_str()?;
        let native_id = id_key(original.id()?);
        let mut state = self.state.lock().unwrap();
        if !state.connected
            || state.root.as_deref() != Some(root)
            || !state.pending.is_empty()
            || state.observation_root.is_cancelled()
            || self.native_state.lock().unwrap().owner != self.owner
            || state.legacy_origins.contains_key(&native_id)
            || state
                .legacy_writes
                .contains_key(&format!("response:{native_id}"))
        {
            return None;
        }
        let slot = self.inbound_slots.clone().try_acquire_owned().ok()?;
        // Three retained representations (wire, parsed request and broker params) share the
        // existing native byte budget. Never leave a waiting question on an unbounded actor.
        let bytes = self.reserve_write(original.raw_json(), false).ok()?;
        state.next_elicitation = state.next_elicitation.checked_add(1)?;
        // Native callback IDs remain private response-map keys. The connection generation and
        // checked sequence provide a unique bounded operator identity without native ID content.
        let request_id = format!("acp-elicitation:{}:{}", self.owner, state.next_elicitation);
        let instance = Arc::new(());
        state
            .primary_elicitations
            .insert(native_id.clone(), instance.clone());
        state
            .legacy_origins
            .insert(native_id.clone(), original.clone());
        Some((
            PrimaryElicitationLease {
                bridge: Arc::downgrade(self),
                context,
                request_id,
                native_id,
                instance,
                _slot: slot,
                _bytes: bytes,
            },
            state.observation_root.clone(),
        ))
    }

    async fn serve_primary_elicitation(
        lease: PrimaryElicitationLease,
        cancel: tokio_util::sync::CancellationToken,
        original: AcpMessage,
        responder: Responder<Value>,
    ) {
        use nexus_harness_core::{
            AcpMapping, DecisionCancelReason, ElicitationDecisionOutcome, ElicitationRequestRecord,
            HarnessHookRecord, HarnessMode, HookKind, HookPortError, OneShotPermissionResponder,
            PermissionDecisionOutcome, PermissionOptionKindSpec, PermissionOptionSpec,
            PermissionRequestRecord, HOOK_CONTRACT_SCHEMA_VERSION,
        };
        let context = &lease.context;
        let params = &original.value()["params"];
        let root = params["sessionId"].as_str().expect("admitted primary root");
        let deadline_ms = context.deadline.as_millis().min(u64::MAX as u128) as u64;
        let now_ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64
        };
        let request = PermissionRequestRecord {
            request_id: lease.request_id.clone(),
            session_id: context.ports.runtime_id.to_string(),
            runtime_id: context.ports.runtime_id.to_string(),
            harness: context.harness.clone(),
            mode: HarnessMode::HeadlessAcp,
            tool_call_id: params["toolCallId"]
                .as_str()
                .unwrap_or(&lease.request_id)
                .to_owned(),
            tool_title: None,
            options: ["accept", "decline", "cancel"]
                .into_iter()
                .map(|action| PermissionOptionSpec {
                    option_id: action.into(),
                    name: action.into(),
                    kind: PermissionOptionKindSpec::Other,
                })
                .collect(),
            deadline_ms: Some(deadline_ms),
            raw_input: None,
        };
        let one_shot = OneShotPermissionResponder::new(request.clone());
        let _ = one_shot.claim();
        let hook_record = HarnessHookRecord {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            occurrence_id: format!("{}:observed", lease.request_id),
            harness: context.harness.clone(),
            mode: HarnessMode::HeadlessAcp,
            kind: HookKind::Request,
            event: "elicitation/create".into(),
            session_id: root.into(),
            runtime_id: request.runtime_id.clone(),
            recorded_at_ms: now_ms(),
            acp_mapping: AcpMapping::ElicitationCreate,
            payload: serde_json::json!({"requestId": lease.request_id, "deadlineMs": deadline_ms}),
        };
        // The same broker appends the body-free observed record before publishing the offer.
        // Request text/schema stay only in its bounded pending-question surface.
        let mut operator_params = params.clone();
        operator_params["sessionId"] = Value::String(context.ports.runtime_id.to_string());
        let offer = ElicitationRequestRecord {
            hook_record,
            permission_record: request.clone(),
            acp_params: operator_params,
            agent_id: context.ports.agent_id.to_string(),
        };
        let deadline = tokio::time::Instant::now() + context.deadline;
        let cancelled = |reason, source: &str| PermissionDecisionOutcome::Cancelled {
            reason,
            answered_by: source.into(),
        };
        let (mut outcome, mut result) = tokio::select! {
            biased;
            _ = cancel.cancelled() => (
                cancelled(DecisionCancelReason::Disconnected, "system:disconnected"),
                serde_json::json!({"action":"cancel"}),
            ),
            answer = tokio::time::timeout_at(deadline, context.ports.elicitation_port.request_elicitation(offer)) => {
                match answer {
                    Ok(Ok(ElicitationDecisionOutcome::Answered { action, content, answered_by }))
                        if matches!(action.as_str(), "accept" | "decline" | "cancel") => {
                        let mut result = serde_json::json!({"action":action});
                        if let Some(content) = content { result["content"] = content; }
                        (PermissionDecisionOutcome::Selected { option_id: action, answered_by }, result)
                    },
                    Ok(Ok(ElicitationDecisionOutcome::Cancelled { reason, answered_by })) => (
                        PermissionDecisionOutcome::Cancelled { reason, answered_by },
                        serde_json::json!({"action":"cancel"}),
                    ),
                    Err(_) | Ok(Err(HookPortError::DecisionTimeout { .. })) => (cancelled(DecisionCancelReason::Timeout, "system:timeout"), serde_json::json!({"action":"cancel"})),
                    Ok(Err(HookPortError::RecordAppendFailed(_))) => (cancelled(DecisionCancelReason::RecordWriteFailed, "system:record_write_failed"), serde_json::json!({"action":"cancel"})),
                    _ => (cancelled(DecisionCancelReason::Refused, "system:refused"), serde_json::json!({"action":"cancel"})),
                }
            },
        };
        // A timeout/cancellation drops its broker waiter; retire the still-open offer before
        // staging the fail-closed native response, rather than leaving an actionable orphan.
        context
            .ports
            .elicitation_port
            .retire_offer(&lease.request_id);
        let valid_result = |result: &Value| {
            let wire =
                serde_json::json!({"jsonrpc":"2.0", "id":original.id().unwrap(), "result":result})
                    .to_string();
            AcpMessage::parse(1, &wire)
                .and_then(|response| response.validate_response_to(&original))
                .is_ok()
        };
        if !valid_result(&result) {
            outcome = cancelled(
                DecisionCancelReason::InvalidOption,
                "system:invalid_response",
            );
            result = serde_json::json!({"action":"cancel"});
        }
        // Retirement is checked again atomically with native response admission. Never retry
        // after an uncertain write, even with cancellation, and never write to a new root.
        if cancel.is_cancelled() {
            one_shot.retire_before_write();
            outcome = cancelled(DecisionCancelReason::Disconnected, "system:disconnected");
        } else if one_shot.authorize_single_write(&outcome).is_ok() {
            let ack = lease.bridge.upgrade().and_then(|bridge| {
                bridge
                    .send_legacy_response_guarded(responder, Ok(result), Some((root, &cancel)))
                    .ok()
            });
            match ack {
                Some(ack) => {
                    match tokio::time::timeout(std::time::Duration::from_secs(1), ack).await {
                        Ok(Ok(LegacyWriteOutcome::WrittenAndFlushed)) => {
                            one_shot.confirm_local_write();
                        }
                        Ok(Ok(LegacyWriteOutcome::ClosedBeforeWrite(_))) => {
                            one_shot.retire_pre_write_refusal();
                        }
                        _ => {
                            one_shot.mark_delivery_unknown();
                        }
                    }
                }
                None => {
                    one_shot.retire_pre_write_refusal();
                }
            }
        }
        let audit = one_shot.audit_record(&outcome, now_ms());
        let settled = HarnessHookRecord {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            occurrence_id: format!("{}:settled", lease.request_id),
            harness: context.harness.clone(),
            mode: HarnessMode::HeadlessAcp,
            kind: HookKind::Listener,
            event: "elicitation/create.settled".into(),
            session_id: root.into(),
            runtime_id: request.runtime_id,
            recorded_at_ms: audit.recorded_at_ms,
            acp_mapping: AcpMapping::None,
            payload: serde_json::to_value(audit).unwrap_or_else(|_| serde_json::json!({})),
        };
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            context.ports.record_port.append_record(settled),
        )
        .await;
    }

    /// The SDK's generic handler consumes exactly one bounded raw sidecar.
    /// Owned client requests are claimed before the typed auto-approval handler.
    pub fn dispatch(self: &Arc<Self>, dispatch: Dispatch) -> AcpPortResult<Handled<Dispatch>> {
        if let Dispatch::Response(Err(error), router) = dispatch {
            let mut state = self.state.lock().unwrap();
            let receipt = state.connected
                && state.root.is_none()
                && state.bootstrap.as_ref().is_some_and(|bootstrap| {
                    bootstrap.needs_native_error_delivery(
                        &router.id(),
                        router.method(),
                        &self.owner,
                    )
                })
                && self.native_state.lock().unwrap().owner == self.owner;
            if receipt {
                // A generic block_task Err also includes SDK-local failures. Forward
                // THIS exact native error unchanged through its existing router, then
                // record delivery under the same lock before the engine can confirm.
                // No error-string/code matching and no synthetic error/response.
                let delivered = tracing::subscriber::with_default(
                    tracing::subscriber::NoSubscriber::default(),
                    || router.respond_with_result(Err(error)),
                )
                .is_ok();
                if delivered {
                    if let Some(bootstrap) = state.bootstrap.as_mut() {
                        bootstrap.native_error_delivered();
                    }
                }
                return Ok(Handled::Yes);
            }
            return Ok(Handled::No {
                message: Dispatch::Response(Err(error), router),
                retry: false,
            });
        }
        // SDK drops abandoned response routers before generic dispatch. Results
        // are bounded by native request admission and captured by the reader;
        // they must not take a later request/notification's dispatch sidecar.
        if matches!(dispatch, Dispatch::Response(..)) {
            return Ok(Handled::No {
                message: dispatch,
                retry: false,
            });
        }
        let incoming = self.state.lock().unwrap().incoming.take();
        let Some(incoming) = incoming else {
            return Ok(Handled::No {
                message: dispatch,
                retry: false,
            });
        };
        let _ = incoming.ack.send(());
        if incoming.barrier {
            return Ok(Handled::Yes);
        }
        if incoming.raw_owned_update {
            // Raw-owned output has its own exact prompt context. Never feed it to a legacy
            // live slot installed by an injection still waiting for the native turn fence.
            // Model/config observation already ran before this dispatch claim.
            return Ok(Handled::Yes);
        }
        let Some(message) = incoming.message else {
            return Ok(Handled::No {
                message: dispatch,
                retry: false,
            });
        };
        let root = message.value()["params"]["sessionId"].as_str();
        // A reserved server-only method from native never reaches a scope; a request gets the
        // ordinary bounded method-not-found reply below, even during a public turn.
        let reserved = message.method().is_some_and(is_internal_method);
        let (scope, public_turn, alias) = {
            let state = self.state.lock().unwrap();
            let pending = state
                .pending
                .values()
                .find(|pending| root == Some(pending.root.as_str()));
            let public_turn = pending.is_some() && !reserved;
            // There is one native turn lock: its pending public record captures
            // the exact owning scope. A replacement observer is not a responder
            // for callbacks from that still-unsettled original turn.
            let scope = if matches!(dispatch, Dispatch::Request(..)) && public_turn {
                pending.and_then(|pending| pending.scope.upgrade())
            } else {
                match root {
                    Some(root) if state.root.as_deref() == Some(root) => {
                        state.scope.as_ref().and_then(Weak::upgrade)
                    }
                    Some(root) => state
                        .children
                        .get(root)
                        .and_then(|child| child.scope.upgrade()),
                    None if state.creation_attempts == 0 => {
                        state.scope.as_ref().and_then(Weak::upgrade)
                    }
                    _ => None,
                }
            }
            .filter(|s| !reserved && !s.revoked.load(Ordering::Acquire));
            let alias = root
                .and_then(|root| state.children.get(root))
                .map(|child| child.alias.clone())
                .unwrap_or_else(|| "primary".into());
            (scope, public_turn, alias)
        };
        match (dispatch, scope) {
            // Closing the attachment does not transfer a still-running public
            // turn's late client requests to legacy permission auto-approval.
            // No fabricated response/cancel: explicit cancel or EOF can settle it.
            (Dispatch::Request(..), None) if public_turn => Ok(Handled::Yes),
            (Dispatch::Request(request, responder), None) => {
                if request.method == "elicitation/create" {
                    if let Some((lease, cancel)) = self.admit_primary_elicitation(&message) {
                        let mut tasks = self.hook_tasks.lock().unwrap();
                        while tasks.try_join_next().is_some() {}
                        tasks.spawn(Self::serve_primary_elicitation(
                            lease, cancel, message, responder,
                        ));
                        return Ok(Handled::Yes);
                    }
                    // An ambiguous reused native ID must not overwrite an admitted waiter.
                    let key = id_key(&responder.id());
                    let state = self.state.lock().unwrap();
                    let overlap = state.legacy_origins.contains_key(&key)
                        || state.legacy_writes.contains_key(&format!("response:{key}"));
                    drop(state);
                    if overlap {
                        self.native_failure("native ACP elicitation request identity overlap");
                        return Ok(Handled::Yes);
                    }
                }
                let id = id_key(&responder.id());
                let primary = root.is_some_and(|root| self.allows_primary_projection(root));
                {
                    let mut state = self.state.lock().unwrap();
                    // A completed primary question may still be auditing while native reuses
                    // its ID for another callback. Its old cleanup cannot own this new origin.
                    state.primary_elicitations.remove(&id);
                    state.legacy_origins.insert(id, message);
                }
                if request.method == "session/request_permission"
                    && primary
                    && self.state.lock().unwrap().pending.is_empty()
                    && serde_json::from_value::<
                        agent_client_protocol::schema::v1::RequestPermissionRequest,
                    >(request.params.clone())
                    .is_ok()
                {
                    Ok(Handled::No {
                        message: Dispatch::Request(request, responder),
                        retry: false,
                    })
                } else {
                    // No SDK role fallback: unsupported callbacks get a bounded
                    // real method-not-found reply, or explicit native failure.
                    if self
                        .send_legacy_response(
                            responder,
                            Err(agent_client_protocol::Error::method_not_found()),
                        )
                        .is_err()
                    {
                        self.native_failure(
                            "native ACP unsupported callback reply admission refused",
                        );
                    }
                    Ok(Handled::Yes)
                }
            }
            (Dispatch::Request(_, responder), Some(scope)) => {
                let slot = match self.inbound_slots.clone().try_acquire_owned() {
                    Ok(v) => v,
                    Err(_) => {
                        scope.fail(AcpPortError::StreamGap);
                        return Ok(Handled::Yes);
                    }
                };
                let id = id_key(&responder.id());
                let size = message.raw_json().len();
                let public = public_message(&message, root.unwrap_or(&scope.root), &alias)?;
                // Native original plus B1's public original survive dequeue in
                // the exact ticket. Share their lease with both queue and owner,
                // retaining it even after answer/revocation while payloads live.
                let retained = size
                    .checked_add(public.raw_json().len())
                    .ok_or(AcpPortError::StreamGap)?;
                let reservation = match scope.reserve_receive(public.raw_json().len(), retained) {
                    Ok(value) => value,
                    Err(error) => {
                        scope.fail(error);
                        return Ok(Handled::Yes);
                    }
                };
                let response = Arc::new(NativeResponder {
                    bridge: self.clone(),
                    scope: scope.clone(),
                    original: message,
                    responder: Mutex::new(Some(responder)),
                    id,
                    slot: Mutex::new(Some(slot)),
                    _retained: reservation.clone(),
                });
                if let Err(e) = scope.push_reserved(
                    AcpDriverMessage::Request {
                        message: public,
                        responder: response,
                    },
                    reservation,
                ) {
                    scope.fail(e);
                }
                Ok(Handled::Yes)
            }
            (Dispatch::Notification(notification), _) => {
                if root.is_some_and(|root| !self.allows_primary_projection(root))
                    || (root.is_none() && self.state.lock().unwrap().creation_attempts > 0)
                {
                    Ok(Handled::Yes)
                } else {
                    Ok(super::raw_transport::notification_disposition(notification))
                }
            }
            (dispatch, _) => Ok(Handled::No {
                message: dispatch,
                retry: false,
            }),
        }
    }

    pub async fn run(
        self: Arc<Self>,
        stdin: tokio::process::ChildStdin,
        stdout: tokio::process::ChildStdout,
        peer: Channel,
    ) {
        let Channel { rx, tx } = peer;
        let stop = self.stop.notified();
        tokio::pin!(stop);
        stop.as_mut().enable();
        let reader = self.clone().read(stdout, tx.clone());
        let writer = self.clone().write(stdin, rx, tx);
        tokio::select! { _ = reader => {}, _ = writer => {}, _ = &mut stop => {} }
        self.disconnect();
    }
    async fn read(
        self: Arc<Self>,
        stdout: tokio::process::ChildStdout,
        tx: futures::channel::mpsc::UnboundedSender<
            Result<RawJsonRpcMessage, agent_client_protocol::Error>,
        >,
    ) {
        let mut reader = BufReader::new(stdout);
        loop {
            let mut bytes = Vec::new();
            let mut frame_budget = Vec::new();
            loop {
                let chunk = match reader.fill_buf().await {
                    Ok(v) if !v.is_empty() => v,
                    _ => {
                        self.native_failure(if bytes.is_empty() {
                            "native ACP transport EOF"
                        } else {
                            "native ACP incomplete frame"
                        });
                        return;
                    }
                };
                let count = chunk
                    .iter()
                    .position(|b| *b == b'\n')
                    .map_or(chunk.len(), |v| v + 1);
                if bytes.len().saturating_add(count) > self.limits.native_frame_bytes {
                    self.native_failure("native ACP transport frame limit");
                    return;
                }
                // Charge the raw line and the two safe structured/SDK copies.
                // The aggregate policy may reject before the frame ceiling.
                let charge = match count.checked_mul(3).and_then(|v| u32::try_from(v).ok()) {
                    Some(v) => v,
                    None => return,
                };
                if self.bytes.available_permits() < charge as usize + self.limits.public_frame_bytes
                    || self.normal_bytes.available_permits() < charge as usize
                {
                    // Pending capture is optional. Discard its separately charged copies
                    // before refusing a frame the ordinary legacy lane could still admit.
                    if let Some(bootstrap) = self.state.lock().unwrap().bootstrap.as_mut() {
                        bootstrap.discard_pending();
                    }
                }
                if self.bytes.available_permits() < charge as usize + self.limits.public_frame_bytes
                {
                    self.native_failure("native ACP aggregate byte limit");
                    return;
                }
                let normal = match self.normal_bytes.clone().try_acquire_many_owned(charge) {
                    Ok(v) => v,
                    Err(_) => {
                        self.native_failure("native ACP aggregate byte limit");
                        return;
                    }
                };
                match self.bytes.clone().try_acquire_many_owned(charge) {
                    Ok(v) => {
                        frame_budget.push((v, normal));
                    }
                    Err(_) => {
                        self.native_failure("native ACP aggregate byte limit");
                        return;
                    }
                }
                let done = chunk[count - 1] == b'\n';
                bytes.extend_from_slice(&chunk[..count]);
                reader.consume(count);
                if done {
                    break;
                }
            }
            let raw = match std::str::from_utf8(&bytes) {
                Ok(v) => v,
                Err(_) => return,
            };
            let mut message = match AcpMessage::parse(1, raw) {
                Ok(v) => v,
                Err(_) => {
                    if let Some(scope) = self
                        .state
                        .lock()
                        .unwrap()
                        .scope
                        .as_ref()
                        .and_then(Weak::upgrade)
                    {
                        scope.fail(local_error("invalid native ACP frame"));
                    }
                    // Keep legacy typed behavior for old native notification
                    // shapes without upgrading the stable public representation.
                    let value = match super::raw_transport::legacy_notification(raw) {
                        Ok(v) => v,
                        Err(_) => return,
                    };
                    if value["method"] == "session/update" {
                        let _state = self.state.lock().unwrap();
                        self.native_state
                            .lock()
                            .unwrap()
                            .update(&self.owner, &value["params"]);
                    }
                    if value.get("id").is_none() && value["jsonrpc"] == "2.0" {
                        if let Some(method) = value["method"].as_str() {
                            if let Ok(message) = RawJsonRpcMessage::notification(
                                method.into(),
                                value["params"].clone(),
                            ) {
                                let (ack, acknowledged) = oneshot::channel();
                                {
                                    let mut state = self.state.lock().unwrap();
                                    let raw_owned_update = value["method"] == "session/update"
                                        && state.pending.values().any(|pending| {
                                            pending.active.is_some()
                                                && value["params"]["sessionId"].as_str()
                                                    == Some(pending.root.as_str())
                                        });
                                    state.incoming = Some(Incoming {
                                        raw_owned_update,
                                        message: None,
                                        barrier: false,
                                        ack,
                                    });
                                }
                                if tx.unbounded_send(Ok(message)).is_err() {
                                    return;
                                }
                                if acknowledged.await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    continue;
                }
            };
            // Stage facts and public delivery while holding Bridge.state. Publishing
            // acquires metadata, whose prompt/cancel callers acquire Bridge.state in
            // that order; never invert those locks from this reader.
            let mut configured_fact = None;
            let mut config_delivery = None;
            let (sdk_response, dispatch) = {
                let mut state = self.state.lock().unwrap();
                let raw_owned_update = message.kind() == AcpMessageKind::Notification
                    && message.method() == Some("session/update")
                    && state.pending.values().any(|pending| {
                        pending.active.is_some()
                            && message.value()["params"]["sessionId"].as_str()
                                == Some(pending.root.as_str())
                    });
                let scope = state
                    .scope
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .filter(|s| !s.revoked.load(Ordering::Acquire));
                if message.kind() == AcpMessageKind::Response {
                    let key = id_key(message.id().unwrap());
                    // Only the actual admitted original request instance may establish
                    // raw provenance. Reader dispatch owns BridgeState before NativeState,
                    // as do registration, confirmation, and owner replacement checks.
                    let capture = state.native_requests.get(&key).is_some_and(|request| {
                        state.bootstrap.as_ref().is_some_and(|bootstrap| {
                            bootstrap.matches(&message, &request.instance, &self.owner)
                        })
                    }) && self.native_state.lock().unwrap().owner == self.owner;
                    if capture {
                        if let Ok(reservation) = self.reserve_write(message.raw_json(), false) {
                            if let Some(bootstrap) = state.bootstrap.as_mut() {
                                bootstrap.observe(message.clone(), reservation);
                            }
                        }
                    }
                    if state
                        .native_requests
                        .get(&key)
                        .is_some_and(|m| m.method == "initialize")
                    {
                        state.initialize = Some(message.clone());
                    }
                    if let Some(instance) = state
                        .native_requests
                        .get(&key)
                        .map(|request| request.instance.clone())
                    {
                        self.bootstrap_response(&mut state, &message, &instance);
                    }
                    if state.native_requests.remove(&key).is_none() {
                        continue;
                    }
                    if let Some(config) = state.config.remove(&key) {
                        let scope = config
                            .scope
                            .upgrade()
                            .filter(|scope| !scope.revoked.load(Ordering::Acquire));
                        let mut response =
                            original_id(message.raw_json(), config.original.raw_json())
                                .map_err(|_| AcpPortError::InvalidMessageKind)
                                .and_then(|raw| {
                                    AcpMessage::parse(1, &raw)
                                        .map(|public| (raw, public))
                                        .map_err(|_| AcpPortError::InvalidMessageKind)
                                })
                                .and_then(|(raw, public)| {
                                    public
                                        .validate_response_to(&config.original)
                                        .map(|()| (raw, public))
                                        .map_err(AcpPortError::InvalidResponse)
                                });
                        let accepted = self.native_state.lock().unwrap().checked_config_response(
                            &self.owner,
                            message.id().unwrap(),
                            response
                                .as_ref()
                                .ok()
                                .and_then(|(_, public)| public.value().get("result")),
                        );
                        match accepted {
                            Ok(fact) => configured_fact = fact,
                            Err(()) => {
                                message = refused_configuration_identity(&message);
                                response =
                                    original_id(message.raw_json(), config.original.raw_json())
                                        .map_err(|_| AcpPortError::InvalidMessageKind)
                                        .and_then(|raw| {
                                            AcpMessage::parse(1, &raw)
                                                .map(|public| (raw, public))
                                                .map_err(|_| AcpPortError::InvalidMessageKind)
                                        });
                            }
                        }
                        if let Some(scope) = scope {
                            config_delivery = Some((
                                scope,
                                response,
                                config.original.method() == Some("session/set_config_option"),
                            ));
                        }
                    } else {
                        // The facade shares these correlations but retains its own result waiter.
                        match self.native_state.lock().unwrap().checked_config_response(
                            &self.owner,
                            message.id().unwrap(),
                            message.value().get("result"),
                        ) {
                            Ok(fact) => configured_fact = fact,
                            Err(()) => message = refused_configuration_identity(&message),
                        }
                    }
                    if state
                        .creation
                        .as_ref()
                        .is_some_and(|creation| creation.key == key)
                    {
                        let creation = state.creation.take().expect("matched creation");
                        let scope = creation
                            .scope
                            .upgrade()
                            .filter(|scope| !scope.revoked.load(Ordering::Acquire));
                        let response = (|| {
                            let correlated =
                                original_id(message.raw_json(), creation.original.raw_json())
                                    .map_err(|_| AcpPortError::InvalidMessageKind)?;
                            AcpMessage::parse(1, &correlated)
                                .map_err(|_| AcpPortError::InvalidMessageKind)?
                                .validate_response_to(&creation.original)
                                .map_err(|_| AcpPortError::InvalidMessageKind)?;
                            let (raw, created) = if message.value().get("error").is_some() {
                                let raw =
                                    original_id(message.raw_json(), creation.original.raw_json())
                                        .map_err(|_| AcpPortError::InvalidMessageKind)?;
                                (raw, None)
                            } else {
                                let root = message.value()["result"]["sessionId"]
                                    .as_str()
                                    .filter(|root| {
                                        !root.trim().is_empty()
                                            && root.len() <= MAX_NATIVE_CONTEXT_ID_BYTES
                                            && !root.chars().any(char::is_control)
                                    })
                                    .ok_or(AcpPortError::InvalidTarget)?;
                                if state.root.as_deref() == Some(root)
                                    || state.children.contains_key(root)
                                {
                                    return Err(AcpPortError::InvalidTarget);
                                }
                                let alias = format!("context-{}", nexus_common::new_binding_id());
                                let reservation = self
                                    .reserve_write(root, false)
                                    .map_err(|_| AcpPortError::StreamGap)?;
                                state.children.insert(
                                    root.into(),
                                    ChildContext {
                                        alias: alias.clone(),
                                        scope: creation.scope.clone(),
                                        _reservation: reservation,
                                    },
                                );
                                let raw = super::raw_transport::created_session(
                                    message.raw_json(),
                                    creation.original.raw_json(),
                                    &alias,
                                )
                                .map_err(|_| AcpPortError::InvalidMessageKind)?;
                                (raw, Some(root.to_owned()))
                            };
                            let public = AcpMessage::parse(1, &raw)
                                .map_err(|_| AcpPortError::InvalidMessageKind)?;
                            if let Some(scope) = &scope {
                                // Server-only provenance precedes its public response, same scope.
                                if let Some(root) = created
                                    .filter(|_| scope.context_descriptors.load(Ordering::Acquire))
                                {
                                    self.push_context_descriptor(scope, &public, &root)?;
                                }
                                scope.push_config(AcpDriverMessage::Message(public), raw.len())?;
                            }
                            Ok::<(), AcpPortError>(())
                        })();
                        if let (Some(scope), Err(error)) = (scope, response) {
                            scope.fail(error);
                        }
                    }
                    if let Some(pending) = state.pending.get(&key) {
                        if let Some(scope) = pending
                            .scope
                            .upgrade()
                            .filter(|s| !s.revoked.load(Ordering::Acquire))
                        {
                            let raw = match original_id(
                                message.raw_json(),
                                pending.original.raw_json(),
                            ) {
                                Ok(v) => v,
                                Err(_) => return,
                            };
                            let public = match AcpMessage::parse(1, &raw) {
                                Ok(v) => v,
                                Err(_) => return,
                            };
                            if public.validate_response_to(&pending.original).is_err() {
                                scope.fail(local_error("invalid native ACP response"));
                            } else if let Err(e) =
                                scope.push(AcpDriverMessage::Message(public), raw.len())
                            {
                                scope.fail(e);
                            }
                        }
                    }
                    if let Some(pending) = state.pending.get_mut(&key) {
                        let valid = original_id(message.raw_json(), pending.original.raw_json())
                            .ok()
                            .and_then(|raw| AcpMessage::parse(1, &raw).ok())
                            .is_some_and(|public| {
                                public.validate_response_to(&pending.original).is_ok()
                            });
                        if valid && self.native_state.lock().unwrap().owner == self.owner {
                            if let Some(observation) = pending.observation.take() {
                                observation.response(&message);
                            }
                        } else if let Some(observation) = pending.observation.take() {
                            observation.stop("invalid_native_prompt_result");
                        }
                        pending.active.take();
                    }
                } else if message.kind() == AcpMessageKind::Notification {
                    if self.native_state.lock().unwrap().owner == self.owner {
                        if let Some(pending) = state.pending.values().find(|pending| {
                            pending.active.is_some()
                                && message.value()["params"]["sessionId"].as_str()
                                    == Some(pending.root.as_str())
                        }) {
                            if let Some(observation) = &pending.observation {
                                observation.update(&message);
                            }
                        }
                    }
                    if message.method() == Some("session/update") {
                        self.native_state
                            .lock()
                            .unwrap()
                            .update(&self.owner, &message.value()["params"]);
                    }
                    let context = message.value()["params"]["sessionId"].as_str();
                    let routed = match context {
                        // Reserved server-only lookalikes are dropped with no scope effect.
                        _ if message.method().is_some_and(is_internal_method) => None,
                        Some(root) if state.root.as_deref() == Some(root) => {
                            scope.map(|scope| (scope, root, "primary"))
                        }
                        Some(root) => {
                            if state.creation_attempts == 0 {
                                if let Some(scope) = &scope {
                                    scope.fail(AcpPortError::StaleBinding);
                                }
                            }
                            state.children.get(root).and_then(|child| {
                                child
                                    .scope
                                    .upgrade()
                                    .filter(|scope| !scope.revoked.load(Ordering::Acquire))
                                    .map(|scope| (scope, root, child.alias.as_str()))
                            })
                        }
                        None if state.creation_attempts == 0 => {
                            scope.map(|scope| (scope, "", "primary"))
                        }
                        _ => None,
                    };
                    if let Some((scope, root, alias)) = routed {
                        match public_message(&message, root, alias) {
                            Ok(public) => {
                                if let Err(e) =
                                    scope.push(AcpDriverMessage::Message(public), raw.len())
                                {
                                    scope.fail(e);
                                }
                            }
                            Err(e) => scope.fail(e),
                        }
                    }
                }
                match sdk_message(&message) {
                    Ok(sdk) if message.kind() == AcpMessageKind::Response => {
                        let native_response = sdk;
                        let sdk = RawJsonRpcMessage::notification(
                            "_nexus_private_dispatch_barrier".into(),
                            Value::Null,
                        )
                        .unwrap();
                        let (ack, acknowledged) = oneshot::channel();
                        state.incoming = Some(Incoming {
                            raw_owned_update: false,
                            message: None,
                            barrier: true,
                            ack,
                        });
                        (Some(native_response), Some((sdk, acknowledged)))
                    }
                    Ok(sdk) => {
                        let (ack, acknowledged) = oneshot::channel();
                        state.incoming = Some(Incoming {
                            raw_owned_update,
                            message: Some(message),
                            barrier: false,
                            ack,
                        });
                        (None, Some((sdk, acknowledged)))
                    }
                    Err(_) => (None, None),
                }
            };
            // No Bridge.state guard survives here. Preserve receive order and make
            // configured evidence visible before either public or facade success.
            if let Some((root, payload)) = configured_fact {
                self.model_metadata.lock().unwrap().configured_response(
                    &self.owner,
                    &root,
                    &payload,
                );
            }
            if let Some((scope, response, full_config)) = config_delivery {
                match response {
                    Ok((raw, public)) => {
                        let delivery = if full_config {
                            scope.push_config(AcpDriverMessage::Message(public), raw.len())
                        } else {
                            scope.push(AcpDriverMessage::Message(public), raw.len())
                        };
                        if let Err(error) = delivery {
                            scope.fail(error);
                        }
                    }
                    Err(error) => scope.fail(error),
                }
            }
            if let Some(sdk) = sdk_response {
                if tx.unbounded_send(Ok(sdk)).is_err() {
                    return;
                }
            }
            let Some((sdk, acknowledged)) = dispatch else {
                continue;
            };
            if tx.unbounded_send(Ok(sdk)).is_err() {
                return;
            }
            if acknowledged.await.is_err() {
                return;
            }
            self.await_bootstrap_promotion().await;
        }
    }
    async fn write(
        self: Arc<Self>,
        mut stdin: tokio::process::ChildStdin,
        mut rx: futures::channel::mpsc::UnboundedReceiver<
            Result<RawJsonRpcMessage, agent_client_protocol::Error>,
        >,
        tx: futures::channel::mpsc::UnboundedSender<
            Result<RawJsonRpcMessage, agent_client_protocol::Error>,
        >,
    ) {
        while let Some(Ok(message)) = rx.next().await {
            let (mut overridden, mut legacy, request_registered) = {
                let mut state = self.state.lock().unwrap();
                if !state.connected {
                    return;
                }
                let key = match &message {
                    RawJsonRpcMessage::Request(v) => {
                        Some(format!("request:{}", serde_json::to_string(&v.id).unwrap()))
                    }
                    RawJsonRpcMessage::Response(_) => message
                        .response_id()
                        .map(|id| format!("response:{}", serde_json::to_string(id).unwrap())),
                    _ => None,
                };
                let mut overridden = key.as_ref().and_then(|key| state.outgoing.remove(key));
                let mut legacy = key.as_ref().and_then(|key| state.legacy_writes.remove(key));
                if let RawJsonRpcMessage::Notification(notification) = &message {
                    if let Some(agent_client_protocol::RawJsonRpcParams::Object(params)) =
                        &notification.params
                    {
                        if let Some(token) = params
                            .get("_nexus_private_bridge_admission")
                            .and_then(Value::as_str)
                        {
                            overridden = state.controls.remove(token);
                            legacy = state.legacy_writes.remove(&format!("notification:{token}"));
                        }
                    }
                }
                let request_registered = match &message {
                    RawJsonRpcMessage::Request(v) => state
                        .native_requests
                        .contains_key(&serde_json::to_string(&v.id).unwrap()),
                    _ => true,
                };
                (overridden, legacy, request_registered)
            };
            if !request_registered {
                if let Some(tx) = legacy.as_mut().and_then(|v| v.outcome.take()) {
                    let _ = tx.send(LegacyWriteOutcome::ClosedBeforeWrite(
                        "unreserved native SDK request refused".into(),
                    ));
                }
                self.native_failure("unreserved native SDK request refused");
                return;
            }
            let raw = match (&overridden, &legacy) {
                (Some(write), None) => &write.raw,
                (None, Some(write)) => &write.raw,
                _ => {
                    self.native_failure("unreserved native SDK output refused");
                    return;
                }
            };
            if raw.len() > self.limits.native_frame_bytes {
                if let Some(tx) = legacy.as_mut().and_then(|v| v.outcome.take()) {
                    let _ = tx.send(LegacyWriteOutcome::ClosedBeforeWrite(
                        "native ACP transport frame limit".into(),
                    ));
                }
                self.native_failure("native ACP transport frame limit");
                return;
            }
            let revoked_before_commit = overridden.as_ref().is_some_and(|v| {
                v.scope.upgrade().is_none_or(|scope| {
                    let _commit = scope.admission.lock().unwrap();
                    scope.check().is_err()
                })
            }) || legacy
                .as_ref()
                .and_then(|write| write.primary.as_ref())
                .is_some_and(|(root, cancel)| {
                    let state = self.state.lock().unwrap();
                    cancel.is_cancelled()
                        || state.root.as_deref() != Some(root.as_str())
                        || self.native_state.lock().unwrap().owner != self.owner
                })
                || legacy
                    .as_ref()
                    .and_then(|v| v.bootstrap.as_ref())
                    .is_some_and(|v| v.revoked());
            let stale_cancel = overridden.as_ref().is_some_and(|write| {
                write.cancel_owner.as_ref().is_some_and(|(key, _)| {
                    let state = self.state.lock().unwrap();
                    !state.native_requests.contains_key(key)
                        || state
                            .pending
                            .get(key)
                            .is_none_or(|pending| !Weak::ptr_eq(&pending.scope, &write.scope))
                })
            });
            if revoked_before_commit || stale_cancel {
                if let Some(tx) = legacy.as_mut().and_then(|write| write.outcome.take()) {
                    let _ = tx.send(LegacyWriteOutcome::ClosedBeforeWrite(
                        "native ACP response owner retired".into(),
                    ));
                }
                if let Some(observation) = overridden
                    .as_ref()
                    .and_then(|write| write.observation.as_ref())
                {
                    observation.stop("unemitted_prompt");
                }
                if let Some(write) = legacy.as_mut().and_then(|v| v.bootstrap.as_mut()) {
                    write.settle(Err(AcpPortError::Closed));
                }
                if let Some(tx) = overridden.as_mut().and_then(|v| v.admitted.take()) {
                    let _ = tx.send(Err(if stale_cancel {
                        AcpPortError::StaleBinding
                    } else {
                        AcpPortError::Closed
                    }));
                }
                if let RawJsonRpcMessage::Request(request) = &message {
                    // Settle only the SDK's local waiter for an UNEMITTED request.
                    // No response is exposed to the public peer or native child.
                    let _ = tx.unbounded_send(Ok(RawJsonRpcMessage::response(
                        request.id.clone(),
                        Err(agent_client_protocol::Error::new(
                            -32000,
                            "attachment admission revoked",
                        )),
                    )));
                    self.state
                        .lock()
                        .unwrap()
                        .native_requests
                        .remove(&serde_json::to_string(&request.id).unwrap());
                    let mut state = self.state.lock().unwrap();
                    if let Some(bootstrap) = state.bootstrap.as_mut() {
                        bootstrap
                            .execution
                            .unemitted(&serde_json::to_string(&request.id).unwrap());
                    }
                    if state.creation.as_ref().is_some_and(|creation| {
                        creation.key == serde_json::to_string(&request.id).unwrap()
                    }) {
                        state.creation.take(); // Definitively UNEMITTED: release only its pending fence.
                    }
                    let id = serde_json::to_value(&request.id).unwrap();
                    state.config.remove(&id_key(&id));
                    let _ =
                        self.native_state
                            .lock()
                            .unwrap()
                            .config_response(&self.owner, &id, None);
                }
                continue;
            }
            if let Some(observation) = overridden
                .as_ref()
                .and_then(|write| write.observation.as_ref())
            {
                // Admission may have queued behind another native write. Only this real
                // write attempt begins this prompt's output observation boundary.
                observation.start_write();
            }
            let write = async {
                stdin.write_all(raw.as_bytes()).await?;
                stdin.write_all(b"\n").await?;
                stdin.flush().await
            };
            // Uncertain/partial writes close the native connection; never replay.
            if !matches!(
                tokio::time::timeout(std::time::Duration::from_secs(5), write).await,
                Ok(Ok(()))
            ) {
                if let Some(tx) = legacy.as_mut().and_then(|v| v.admitted.take()) {
                    let _ = tx.send(Err("native ACP write failed or timed out".into()));
                }
                if let Some(tx) = legacy.as_mut().and_then(|v| v.outcome.take()) {
                    let _ = tx.send(LegacyWriteOutcome::WriteFailedOrUncertain(
                        "native ACP write failed or timed out".into(),
                    ));
                }
                if let Some(write) = legacy.as_mut().and_then(|v| v.bootstrap.as_mut()) {
                    write.settle(Err(local_error("native ACP write failed or timed out")));
                }
                if let Some(observation) = overridden
                    .as_ref()
                    .and_then(|write| write.observation.as_ref())
                {
                    observation.stop("uncertain_native_write");
                }
                self.native_failure("native ACP write failed or timed out");
                return;
            }
            if let Some(observation) = overridden
                .as_ref()
                .and_then(|write| write.observation.as_ref())
            {
                observation.written();
            }
            if let Some(tx) = overridden.as_mut().and_then(|v| v.admitted.take()) {
                let _ = tx.send(Ok(()));
            }
            if let Some(tx) = legacy.as_mut().and_then(|v| v.admitted.take()) {
                let _ = tx.send(Ok(()));
            }
            if let Some(tx) = legacy.as_mut().and_then(|v| v.outcome.take()) {
                let _ = tx.send(LegacyWriteOutcome::WrittenAndFlushed);
            }
            if let Some(write) = legacy.as_mut().and_then(|v| v.bootstrap.as_mut()) {
                write.settle(Ok(()));
            }
        }
    }
}
fn local_error(message: &str) -> AcpPortError {
    AcpPortError::Rpc(nexus_contracts::RpcError {
        code: -32000,
        message: message.into(),
        data: None,
    })
}
fn id_key(value: &Value) -> String {
    value.to_string()
}
fn public_message(
    message: &AcpMessage,
    native_root: &str,
    alias: &str,
) -> AcpPortResult<AcpMessage> {
    if let Some(root) = message.value()["params"].get("sessionId") {
        if root.as_str() != Some(native_root) {
            return Err(AcpPortError::StaleBinding);
        }
        let raw = edit(message.raw_json(), None, Some(alias))
            .map_err(|_| local_error("invalid native ACP envelope"))?;
        AcpMessage::parse(1, &raw).map_err(|_| local_error("invalid native ACP message"))
    } else {
        Ok(message.clone())
    }
}

struct Driver {
    observation: Option<super::AcpPrimaryObservation>,
    bridge: Arc<Bridge>,
    scope: Arc<Scope>,
    connection: ConnectionTo<Agent>,
    turn: Arc<AsyncMutex<()>>,
}
impl Driver {
    async fn create(&self, message: AcpMessage) -> AcpPortResult<()> {
        let params = &message.value()["params"];
        let workspace = {
            let state = self.bridge.state.lock().unwrap();
            let workspace = state
                .creation_workspace
                .clone()
                .ok_or(AcpPortError::UnsupportedMethod)?;
            if self
                .bridge
                .native_state
                .lock()
                .unwrap()
                .boolean_config_negotiated()
                && !self.scope.public_boolean_config.load(Ordering::Acquire)
            {
                return Err(AcpPortError::Unsupported);
            }
            workspace
        };
        if message.kind() != AcpMessageKind::Request
            || params["cwd"].as_str() != Some(workspace.as_str())
            || !params["mcpServers"].as_array().is_some_and(Vec::is_empty)
            || params
                .get("additionalDirectories")
                .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
            || params
                .get("_meta")
                .is_some_and(|v| !v.as_object().is_some_and(serde_json::Map::is_empty))
            || params.as_object().unwrap().keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "cwd" | "mcpServers" | "additionalDirectories" | "_meta"
                )
            })
        {
            return Err(AcpPortError::InvalidTarget);
        }
        let turn = self
            .turn
            .clone()
            .try_lock_owned()
            .map_err(|_| local_error("native ACP turn is busy"))?;
        let bytes = self
            .scope
            .ingress
            .clone()
            .try_acquire_many_owned(message.raw_json().len() as u32)
            .map_err(|_| AcpPortError::StreamGap)?;
        let slot = self
            .scope
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        let native_slot = self
            .bridge
            .inbound_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        let normal_slot = self
            .bridge
            .normal_requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        let raw = edit(
            message.raw_json(),
            Some(&Value::String(
                "00000000-0000-0000-0000-000000000000".into(),
            )),
            None,
        )
        .map_err(|_| AcpPortError::InvalidMessageKind)?;
        let reservation = self
            .bridge
            .reserve_write(&format!("{raw}{}", message.raw_json()), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        let untyped = UntypedMessage {
            method: "session/new".into(),
            params: params.clone(),
        };
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.bridge.state.lock().unwrap();
            let _admission = self.scope.admission.lock().unwrap();
            self.scope.check()?;
            if !state.connected || state.root.as_deref() != Some(&self.scope.root) {
                return Err(AcpPortError::StaleBinding);
            }
            if state.creation.is_some()
                || state.creation_attempts >= MAX_CONTEXT_CREATION_ATTEMPTS
                || self.scope.creation_attempted.load(Ordering::Acquire)
            {
                return Err(local_error("native ACP creation capacity exhausted"));
            }
            // Register every reservation and exact ID before releasing the same mutex used by
            // native emission/receive. The raw reader owns completion; no SDK session helper,
            // unbounded update queue, detached waiter, retry or operation timeout.
            let sent = tracing::subscriber::with_default(
                tracing::subscriber::NoSubscriber::default(),
                || self.connection.send_request(untyped),
            );
            let id = sent.id();
            let key = id_key(&id);
            let raw = edit(&raw, Some(&id), None).map_err(|_| AcpPortError::InvalidMessageKind)?;
            state.native_requests.insert(
                key.clone(),
                NativeRequest {
                    method: "session/new".into(),
                    instance: Arc::new(()),
                    _slot: native_slot,
                    _normal_slot: Some(normal_slot),
                },
            );
            state.outgoing.insert(
                format!("request:{key}"),
                Outgoing {
                    observation: None,
                    cancel_owner: None,
                    raw,
                    admitted: Some(tx),
                    scope: Arc::downgrade(&self.scope),
                    _bytes: bytes,
                    _control: None,
                    _join: Admission::new(&self.scope),
                    _native: None,
                    _request_slot: None,
                    _native_control: None,
                },
            );
            state.creation_attempts += 1;
            self.scope.creation_attempted.store(true, Ordering::Release);
            state.creation = Some(PendingCreation {
                key,
                original: message,
                scope: Arc::downgrade(&self.scope),
                _reservation: reservation,
                _slot: slot,
                turn: Some(turn),
            });
            // Pinned SDK has no unstable_cancel_request feature. Tests witness native emission
            // and absence of a synthetic cancel after this unpolled handle is dropped.
            drop(sent);
        }
        rx.await.map_err(|_| AcpPortError::StaleBinding)?
    }
    fn resolve_context(&self, alias: &str) -> AcpPortResult<String> {
        if alias == self.scope.alias {
            return Ok(self.scope.root.clone());
        }
        let state = self.bridge.state.lock().unwrap();
        state
            .children
            .iter()
            .find(|(_, child)| {
                child.alias == alias && Weak::ptr_eq(&child.scope, &Arc::downgrade(&self.scope))
            })
            .map(|(root, _)| root.clone())
            .ok_or(AcpPortError::InvalidTarget)
    }
}
#[async_trait]
impl AcpMessageSender for Driver {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.scope.check()?;
        if message.raw_json().len() > self.bridge.limits.public_frame_bytes {
            return Err(local_error("public ACP ingress frame limit"));
        }
        if message.method() == Some("initialize") {
            let state = self.bridge.state.lock().unwrap();
            let snapshot = state
                .initialize
                .as_ref()
                .ok_or(AcpPortError::StaleBinding)?;
            let raw = cached_initialize(
                snapshot.raw_json(),
                message.raw_json(),
                CachedInitializeProfile::Ready,
            )
            .map_err(|_| AcpPortError::StaleBinding)?;
            let response = AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::StaleBinding)?;
            response
                .validate_response_to(&message)
                .map_err(AcpPortError::InvalidResponse)?;
            let boolean = message.value()["params"]["clientCapabilities"]["session"]
                ["configOptions"]["boolean"]
                .is_object();
            let initialized = self.scope.public_initialized.load(Ordering::Acquire);
            if initialized && boolean != self.scope.public_boolean_config.load(Ordering::Acquire) {
                return Err(AcpPortError::Unsupported);
            }
            // Existing BridgeState guard serializes capture/queueing against native
            // disclosure. This is the public scope contract, not a native reinitialize.
            self.scope
                .public_boolean_config
                .store(boolean, Ordering::Release);
            self.scope.public_initialized.store(true, Ordering::Release);
            let result = self
                .scope
                .push(AcpDriverMessage::Message(response), raw.len());
            if result.is_err() && !initialized {
                self.scope
                    .public_boolean_config
                    .store(false, Ordering::Release);
                self.scope
                    .public_initialized
                    .store(false, Ordering::Release);
            }
            return result;
        }
        if message.method() == Some("session/new") {
            return self.create(message).await;
        }
        let context = self.resolve_context(
            message.value()["params"]["sessionId"]
                .as_str()
                .ok_or(AcpPortError::InvalidTarget)?,
        )?;
        let prompt = message.method() == Some("session/prompt");
        let control = message.method() == Some("session/cancel");
        let setter = matches!(
            message.method(),
            Some("session/set_config_option" | "session/set_mode")
        );
        let request = prompt || setter;
        if !request && !control {
            return Err(AcpPortError::UnsupportedMethod);
        }
        if setter && context != self.scope.root {
            return Err(AcpPortError::Unsupported);
        }
        let turn = if prompt {
            Some(Arc::new(
                self.turn
                    .clone()
                    .try_lock_owned()
                    .map_err(|_| local_error("native ACP turn is busy"))?,
            ))
        } else {
            None
        };
        if prompt {
            let snapshot = self.bridge.initialize().ok_or(AcpPortError::StaleBinding)?;
            for block in message.value()["params"]["prompt"].as_array().unwrap() {
                let capability = match block["type"].as_str() {
                    Some("image") => Some("image"),
                    Some("audio") => Some("audio"),
                    Some("resource") => Some("embeddedContext"),
                    _ => None,
                };
                if capability.is_some_and(|key| {
                    snapshot["agentCapabilities"]["promptCapabilities"][key] != true
                }) {
                    return Err(AcpPortError::Unsupported);
                }
            }
        }
        // Reserve one frame's bytes and one slot for answers/cancel inside the
        // aggregate attachment budget; normal prompts cannot consume that reserve.
        if request
            && self.scope.ingress.available_permits()
                < message
                    .raw_json()
                    .len()
                    .saturating_add(self.bridge.limits.public_frame_bytes)
        {
            return Err(AcpPortError::StreamGap);
        }
        let bytes = self
            .scope
            .ingress
            .clone()
            .try_acquire_many_owned(message.raw_json().len() as u32)
            .map_err(|_| AcpPortError::StreamGap)?;
        let slot = self
            .scope
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        if request && self.scope.slots.available_permits() == 0 {
            return Err(AcpPortError::StreamGap);
        }
        let mut raw = edit(message.raw_json(), None, Some(&context))
            .map_err(|_| AcpPortError::InvalidMessageKind)?;
        let native = AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::InvalidMessageKind)?;
        let mut untyped = UntypedMessage {
            method: native.method().unwrap().into(),
            params: native.value()["params"].clone(),
        };
        drop(native);
        let control_slot = if control {
            Some(
                self.scope
                    .controls
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| AcpPortError::StreamGap)?,
            )
        } else {
            None
        };
        let native_control = if control {
            Some(
                self.bridge
                    .control_slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| AcpPortError::StreamGap)?,
            )
        } else {
            None
        };
        let native_request = if request {
            let normal = self
                .bridge
                .normal_requests
                .clone()
                .try_acquire_owned()
                .map_err(|_| AcpPortError::StreamGap)?;
            let slot = self
                .bridge
                .inbound_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| AcpPortError::StreamGap)?;
            Some((normal, slot))
        } else {
            None
        };
        // The pinned SDK allocates a canonical 36-byte UUID request ID. Charge
        // the final native root plus that exact encoded ID width BEFORE enqueue;
        // public aliases/IDs can be much smaller than the native representation.
        if request {
            raw = edit(
                &raw,
                Some(&Value::String(
                    "00000000-0000-0000-0000-000000000000".into(),
                )),
                None,
            )
            .map_err(|_| AcpPortError::InvalidMessageKind)?;
        }
        if raw.len() > self.bridge.limits.native_frame_bytes {
            return Err(local_error("native ACP transport frame limit"));
        }
        // The original public envelope also remains in the pending turn (or
        // admission future), notably when a long public ID shrinks to UUID36.
        let charge = raw
            .len()
            .checked_add(message.raw_json().len())
            .ok_or(AcpPortError::StreamGap)?
            .checked_mul(3)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(AcpPortError::StreamGap)?;
        if request
            && self.bridge.bytes.available_permits()
                < charge as usize + self.bridge.limits.public_frame_bytes
        {
            return Err(AcpPortError::StreamGap);
        }
        let normal_budget = if request {
            Some(
                self.bridge
                    .normal_bytes
                    .clone()
                    .try_acquire_many_owned(charge)
                    .map_err(|_| AcpPortError::StreamGap)?,
            )
        } else {
            None
        };
        let native_budget = self
            .bridge
            .bytes
            .clone()
            .try_acquire_many_owned(charge)
            .map_err(|_| AcpPortError::StreamGap)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.bridge.state.lock().unwrap();
            let _admission = self.scope.admission.lock().unwrap();
            if !state.connected || state.root.as_deref() != Some(&self.scope.root) {
                return Err(AcpPortError::StaleBinding);
            }
            self.scope.check()?;
            if setter {
                let catalog = self.bridge.native_state.lock().unwrap();
                if catalog.owner != self.bridge.owner {
                    return Err(AcpPortError::StaleBinding);
                }
                if untyped.method == "session/set_config_option"
                    && (untyped.params["type"] == "boolean" || catalog.has_boolean_options())
                    && !self.scope.public_boolean_config.load(Ordering::Acquire)
                {
                    return Err(AcpPortError::Unsupported);
                }
                catalog
                    .validate(&untyped.method, &untyped.params)
                    .map_err(|_| local_error("native ACP configuration admission refused"))?;
            }
            let cancel_owner = if control {
                let (key, pending) = state
                    .pending
                    .iter()
                    .find(|(key, pending)| {
                        state.native_requests.contains_key(*key)
                            && pending
                                .scope
                                .upgrade()
                                .is_some_and(|scope| Arc::ptr_eq(&scope, &self.scope))
                            && pending.root == context
                    })
                    .ok_or_else(|| {
                        local_error("attachment has no active owned prompt to cancel")
                    })?;
                Some((key.clone(), pending.turn.clone()))
            } else {
                None
            };
            if request {
                let method = untyped.method.clone();
                let sent = tracing::subscriber::with_default(
                    tracing::subscriber::NoSubscriber::default(),
                    || self.connection.send_request(untyped),
                );
                let id = sent.id();
                let key = id_key(&id);
                let (active, observation) = if prompt && context == self.scope.root {
                    self.observation
                        .as_ref()
                        .map(|factory| {
                            let (active, observation) = factory.begin(
                                &message,
                                &self.bridge.owner,
                                &context,
                                &key,
                                state.observation_root.clone(),
                            );
                            (Some(active), observation)
                        })
                        .unwrap_or((None, None))
                } else {
                    (None, None)
                };
                let (normal, native_slot) = native_request.unwrap();
                state.native_requests.insert(
                    key.clone(),
                    NativeRequest {
                        method,
                        instance: Arc::new(()),
                        _slot: native_slot,
                        _normal_slot: Some(normal),
                    },
                );
                raw = edit(&raw, Some(&id), None).map_err(|_| AcpPortError::InvalidMessageKind)?;
                state.outgoing.insert(
                    format!("request:{key}"),
                    Outgoing {
                        observation: observation.clone(),
                        cancel_owner: None,
                        raw,
                        admitted: Some(tx),
                        scope: Arc::downgrade(&self.scope),
                        _bytes: bytes,
                        _control: None,
                        _join: Admission::new(&self.scope),
                        _native: None,
                        _request_slot: None,
                        _native_control: None,
                    },
                );
                if setter {
                    self.bridge.native_state.lock().unwrap().register_config(
                        &self.bridge.owner,
                        &id,
                        &Value::String(context),
                    );
                    state.config.insert(
                        key,
                        PendingConfig {
                            original: message,
                            scope: Arc::downgrade(&self.scope),
                            _slot: slot,
                            _native: native_budget,
                            _normal: normal_budget.unwrap(),
                        },
                    );
                    // The reader owns this reserved correlation through result/EOF, even if
                    // the public caller closes. Dropping the SDK handle never cancels native work.
                    drop(sent);
                } else {
                    state.pending.insert(
                        key.clone(),
                        Pending {
                            active,
                            observation,
                            root: context,
                            turn: turn.as_ref().expect("prompt turn fence").clone(),
                            original: message,
                            scope: Arc::downgrade(&self.scope),
                            _slot: slot,
                            _native: native_budget,
                            _normal: normal_budget.unwrap(),
                        },
                    );
                    let bridge = self.bridge.clone();
                    use tracing::instrument::WithSubscriber;
                    tokio::spawn(
                        async move {
                            let _turn = turn;
                            if tokio::time::timeout(
                                super::engine::turn_timeout(),
                                sent.block_task(),
                            )
                            .await
                            .is_err()
                            {
                                bridge.native_failure(
                                    "native ACP prompt result deadline; outcome unknown",
                                );
                                bridge.disconnect();
                            }
                            bridge.state.lock().unwrap().pending.remove(&key);
                        }
                        .with_subscriber(tracing::subscriber::NoSubscriber::default()),
                    );
                }
            } else {
                drop(message);
                let token = nexus_common::new_binding_id();
                untyped.params.as_object_mut().unwrap().insert(
                    "_nexus_private_bridge_admission".into(),
                    Value::String(token.clone()),
                );
                state.controls.insert(
                    token,
                    Outgoing {
                        observation: None,
                        cancel_owner,
                        raw,
                        admitted: Some(tx),
                        scope: Arc::downgrade(&self.scope),
                        _bytes: bytes,
                        _control: control_slot,
                        _join: Admission::new(&self.scope),
                        _native: Some(native_budget),
                        _request_slot: None,
                        _native_control: native_control,
                    },
                );
                tracing::subscriber::with_default(
                    tracing::subscriber::NoSubscriber::default(),
                    || self.connection.send_notification(untyped),
                )
                .map_err(|_| AcpPortError::StaleBinding)?;
                drop(slot);
            }
        }
        rx.await.map_err(|_| AcpPortError::StaleBinding)?
    }
    fn revoke(&self) {
        self.scope.fail(AcpPortError::Closed);
        let mut state = self.bridge.state.lock().unwrap();
        if let Some(creation) = state
            .creation
            .as_mut()
            .filter(|creation| Weak::ptr_eq(&creation.scope, &Arc::downgrade(&self.scope)))
        {
            // Retire only the attachment's admission fence. The emitted native operation,
            // correlation/capacity and spent lifetime budget remain uncertain until result/EOF.
            // A closed channel must not strand a legacy admission before its own wait budget.
            creation.turn.take();
        }
    }
    fn accept_context_descriptors(&self) -> Option<AcpContextSeam> {
        // Both values come from this scope's one captured Bridge: the backend its descriptors
        // carry and its live connection. No backend id means the seam is unsupported.
        let backend = self.bridge.backend.get()?;
        let seam = AcpContextSeam::new(&self.bridge.live_connection()?, backend)?;
        let _admission = self.scope.admission.lock().unwrap();
        self.scope.check().ok()?;
        self.scope
            .context_descriptors
            .store(true, Ordering::Release);
        Some(seam)
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.revoke();
        loop {
            let joined = self.scope.joined.notified();
            tokio::pin!(joined);
            joined.as_mut().enable();
            if self.scope.admissions.load(Ordering::Acquire) == 0 {
                return Ok(());
            }
            joined.await;
        }
    }
}
struct Receiver {
    scope: Arc<Scope>,
    rx: mpsc::Receiver<Queued>,
}
#[async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        let notified = self.scope.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.scope.revoked.load(Ordering::Acquire) {
            return Err(self
                .scope
                .failure
                .lock()
                .unwrap()
                .clone()
                .unwrap_or(AcpPortError::Closed));
        }
        tokio::select! { biased; _ = &mut notified => Err(self.scope.failure.lock().unwrap().clone().unwrap_or(AcpPortError::Closed)), value = self.rx.recv() => Ok(value.map(|value| value.value)) }
    }
}
struct NativeResponder {
    bridge: Arc<Bridge>,
    scope: Arc<Scope>,
    original: AcpMessage,
    responder: Mutex<Option<Responder>>,
    id: String,
    slot: Mutex<Option<OwnedSemaphorePermit>>,
    _retained: Arc<ReceiveReservation>,
}
#[async_trait]
impl AcpRequestResponder for NativeResponder {
    async fn answer(&self, response: AcpMessage) -> AcpPortResult<()> {
        self.scope.check()?;
        let raw = original_id(response.raw_json(), self.original.raw_json())
            .map_err(|_| AcpPortError::InvalidMessageKind)?;
        drop(response);
        let native = AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::InvalidMessageKind)?;
        native
            .validate_response_to(&self.original)
            .map_err(AcpPortError::InvalidResponse)?;
        if raw.len() > self.bridge.limits.public_frame_bytes {
            return Err(local_error("public ACP answer frame limit"));
        }
        let bytes = self
            .scope
            .ingress
            .clone()
            .try_acquire_many_owned(raw.len() as u32)
            .map_err(|_| AcpPortError::StreamGap)?;
        let control = self
            .scope
            .controls
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        let native_control = self
            .bridge
            .control_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AcpPortError::StreamGap)?;
        let native_budget = self
            .bridge
            .bytes
            .clone()
            .try_acquire_many_owned(
                raw.len()
                    .checked_mul(3)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or(AcpPortError::StreamGap)?,
            )
            .map_err(|_| AcpPortError::StreamGap)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.bridge.state.lock().unwrap();
            let _admission = self.scope.admission.lock().unwrap();
            if !state.connected || state.root.as_deref() != Some(&self.scope.root) {
                return Err(AcpPortError::StaleBinding);
            }
            self.scope.check()?;
            let responder = self
                .responder
                .lock()
                .unwrap()
                .take()
                .ok_or(AcpPortError::RequestAlreadyAnswered)?;
            let request_slot = self.slot.lock().unwrap().take();
            let key = format!("response:{}", self.id);
            if state.outgoing.contains_key(&key) {
                return Err(local_error("native ACP duplicate response ID"));
            }
            state.outgoing.insert(
                key,
                Outgoing {
                    observation: None,
                    cancel_owner: None,
                    raw,
                    admitted: Some(tx),
                    scope: Arc::downgrade(&self.scope),
                    _bytes: bytes,
                    _control: Some(control),
                    _join: Admission::new(&self.scope),
                    _native: Some(native_budget),
                    _request_slot: request_slot,
                    _native_control: Some(native_control),
                },
            );
            let result = if let Some(error) = native.value().get("error") {
                Err(sdk_error(error).map_err(|_| AcpPortError::InvalidMessageKind)?)
            } else {
                Ok(native.value()["result"].clone())
            };
            tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
                responder.respond_with_result(result)
            })
            .map_err(|_| AcpPortError::StaleBinding)?;
        }
        drop(native);
        rx.await.map_err(|_| AcpPortError::StaleBinding)?
    }
}

#[path = "../../tests/unit/adapter_bootstrap.rs"]
mod bootstrap_tests;
