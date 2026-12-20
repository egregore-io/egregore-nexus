//! Owned, live ACP attachment seam alongside the legacy text-turn port.
//!
//! Public target/conversation IDs never contain the implementation's native
//! address or connection owner. The driver captures and fences those privately.
//! Tickets are in-process request-instance capabilities, not ACP wire fields.
//!
//! The wrappers enforce message kind, declared outbound support, ticket scope,
//! one-shot answers, and attachment revocation. Drivers must enforce native-owner
//! fencing, bounded buffering, wake-on-revoke, and atomic admission/revoke races.
//! There is no outstanding-request registry, persistence, retry, or native engine
//! here. Dropping/revoking an attachment does not cancel a turn or kill a runtime.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use crate::acp::{AcpMessage, AcpMessageKind, AcpValidationError, ACP_PROTOCOL_VERSION};
use crate::{AgentId, Caller, RpcError, SessionId};
use async_trait::async_trait;

/// Reserved server-only method namespace. It is never a public or native ACP method:
/// public ingress, native ingress and the channel writer's raw path all refuse it.
pub const ACP_INTERNAL_METHOD_PREFIX: &str = "_nexus/internal/";
pub fn is_internal_method(method: &str) -> bool {
    method.starts_with(ACP_INTERNAL_METHOD_PREFIX)
}
/// The one server-only notification, serialised only by the trusted channel writer.
pub const ACP_CONTEXT_DESCRIPTOR_METHOD: &str = "_nexus/internal/context_descriptor";

/// Server-only evidence that one correlated successful native `session/new` on one captured
/// native connection minted this channel-local public alias. It carries the private native
/// context ID and connection incarnation, so it is never a public ACP frame, grant, live
/// handle, durable result or restoration claim. Debug never prints its identifiers.
#[derive(Clone, PartialEq, Eq)]
pub struct AcpContextDescriptor {
    public_session_id: String,
    native_context_id: String,
    native_connection: String,
    backend_id: String,
    response_id: String,
}
impl AcpContextDescriptor {
    /// Trusted driver assembly only, from the exact public success response it precedes.
    /// The public session ID and the raw `id` token are taken from that response itself.
    pub fn new(
        public_response: &AcpMessage,
        native_context_id: &str,
        native_connection: &str,
        backend_id: &str,
    ) -> Option<Self> {
        let valid = |s: &str| !s.trim().is_empty() && !s.chars().any(char::is_control);
        if public_response.kind() != AcpMessageKind::Response
            || ![native_context_id, native_connection, backend_id]
                .into_iter()
                .all(valid)
        {
            return None;
        }
        let public_session_id = public_response.value().get("result")?["sessionId"].as_str()?;
        let mut fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_str(public_response.raw_json()).ok()?;
        Some(Self {
            public_session_id: valid(public_session_id).then(|| public_session_id.into())?,
            native_context_id: native_context_id.into(),
            native_connection: native_connection.into(),
            backend_id: backend_id.into(),
            response_id: fields.remove("id")?.get().into(),
        })
    }
    pub fn public_session_id(&self) -> &str {
        &self.public_session_id
    }
    pub fn native_context_id(&self) -> &str {
        &self.native_context_id
    }
    pub fn native_connection(&self) -> &str {
        &self.native_connection
    }
    pub fn backend_id(&self) -> &str {
        &self.backend_id
    }
    pub fn provenance(&self) -> &'static str {
        "native-session-new"
    }
    /// The public response's exact JSON `id` token, lexeme preserved (never a float).
    pub fn response_id(&self) -> &str {
        &self.response_id
    }
}
impl fmt::Debug for AcpContextDescriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcpContextDescriptor { .. }")
    }
}

/// What an accepted descriptor opt-in certifies, read once from one scope's captured driver:
/// its native-connection incarnation and the backend id every descriptor it produces carries.
#[derive(Clone, PartialEq, Eq)]
pub struct AcpContextSeam {
    native_connection: String,
    backend_id: String,
}
impl AcpContextSeam {
    /// Trusted driver assembly only. Without both values the seam is unsupported.
    pub fn new(native_connection: &str, backend_id: &str) -> Option<Self> {
        let valid = |s: &str| !s.trim().is_empty() && !s.chars().any(char::is_control);
        (valid(native_connection) && valid(backend_id)).then(|| Self {
            native_connection: native_connection.into(),
            backend_id: backend_id.into(),
        })
    }
    pub fn native_connection(&self) -> &str {
        &self.native_connection
    }
    pub fn backend_id(&self) -> &str {
        &self.backend_id
    }
}
impl fmt::Debug for AcpContextSeam {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcpContextSeam { .. }")
    }
}

/// Exact public identity resolved by the implementation under caller authority.
/// runtime_id is the active runtime; session_id is the public Nexus session.
/// conversation_id is an optional public ACP conversation ID, never a native
/// thread/context address. These fields do not themselves establish authorization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpSessionTarget {
    pub agent_id: AgentId,
    pub runtime_id: SessionId,
    pub session_id: SessionId,
    pub conversation_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpSessionBackend {
    NativeAcp,
    StructuredBridge,
    Unsupported,
}

/// Captured backend support, not a claim that every parsed schema method runs.
/// send_methods is the explicitly offered outbound request/notification subset;
/// inbound requests carry their own exact-instance responder. Drivers describe
/// limitations truthfully, including old negotiated/native capabilities.
/// live_buffer_capacity declares the driver's positive message-count bound;
/// overflow is StreamGap and fail-closed, never durable replay or silent loss.
/// This declaration does not certify aggregate bytes, SDK queue admission,
/// in-flight native work, or native owner/cancel races; drivers must bound/fence
/// those separately. The contract wrapper owns no message queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpCapabilityProfile {
    pub protocol_version: u16,
    pub backend: AcpSessionBackend,
    pub send_methods: BTreeSet<String>,
    pub limitations: Vec<String>,
    pub live_buffer_capacity: NonZeroUsize,
}

/// Local admission/lifecycle failures. Native result/error envelopes stay on recv.
/// Rpc retains structured LOCAL authorization/admission details without converting
/// them through ContractError. Display/Debug never echo Rpc message/data payloads.
#[derive(Clone, PartialEq)]
pub enum AcpPortError {
    Unsupported,
    Closed,
    InvalidTarget,
    InvalidProfile,
    UnsupportedMethod,
    InvalidMessageKind,
    InvalidResponse(AcpValidationError),
    ForeignRequest,
    RequestAlreadyAnswered,
    StaleBinding,
    StreamGap,
    Rpc(RpcError),
}

impl fmt::Display for AcpPortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => f.write_str("live ACP attachment is unsupported"),
            Self::Closed => f.write_str("ACP attachment is revoked"),
            Self::InvalidTarget => f.write_str("invalid public ACP target"),
            Self::InvalidProfile => f.write_str("invalid ACP backend profile"),
            Self::UnsupportedMethod => f.write_str("ACP method is not offered by this attachment"),
            Self::InvalidMessageKind => f.write_str("invalid ACP message direction"),
            Self::InvalidResponse(_) => f.write_str("invalid ACP answer"),
            Self::ForeignRequest => f.write_str("ACP request ticket belongs to another attachment"),
            Self::RequestAlreadyAnswered => f.write_str("ACP request ticket is already consumed"),
            Self::StaleBinding => f.write_str("ACP native binding is no longer current"),
            Self::StreamGap => f.write_str("bounded ACP live stream overflowed"),
            Self::Rpc(error) => write!(f, "ACP local RPC error ({})", error.code),
        }
    }
}
impl fmt::Debug for AcpPortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for AcpPortError {}
impl From<RpcError> for AcpPortError {
    fn from(error: RpcError) -> Self {
        Self::Rpc(error)
    }
}
pub type AcpPortResult<T> = Result<T, AcpPortError>;

#[async_trait]
pub trait AcpSessionPort: Send + Sync {
    async fn attach_acp_bootstrap(
        &self,
        _caller: &Caller,
        _target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpBootstrapAttachment> {
        Err(AcpPortError::Unsupported)
    }
    /// Attach only to the exact resolved public target, without waking/replacing
    /// its runtime. Unsupported implementations must not pretend success.
    /// Cancellation-aware acquisition may drop pre-ownership Pending waits. If ownership is
    /// acquired but rejected/retired, return a revoked Ready attachment so the caller can
    /// explicitly close/join it outside that cancellation boundary. Ready transfers cleanup
    /// ownership; it does not by itself certify an active attachment.
    async fn attach_acp(
        &self,
        _caller: &Caller,
        _target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        Err(AcpPortError::Unsupported)
    }
}

pub struct AcpBootstrapAttachment {
    pub attachment: AcpAttachment,
    pub promotion: Arc<dyn AcpBootstrapPromotion>,
}
#[async_trait]
pub trait AcpBootstrapPromotion: Send + Sync {
    async fn promote(&self, guard: &dyn AcpBootstrapPromotionGuard) -> AcpPortResult<()>;
}
/// Ephemeral authority/retirement view, borrowed only for this call. Implementations
/// must never retain it on an Agent entry or deferred lifecycle owner.
#[async_trait]
pub trait AcpBootstrapPromotionGuard: Send + Sync {
    async fn validate_current_admin_control(&self) -> AcpPortResult<()>;
    fn is_retired(&self) -> bool;
}

/// Driver-side admission and owned attachment lifecycle, not native turn lifetime.
/// send returns at bounded transport admission, never at prompt completion.
/// The driver fences its captured private owner on every admission, and makes
/// revoke idempotent, wakes recv, and settles/rejects in-flight admission races.
/// close joins ONLY attachment-owned work after revocation, not the runtime.
#[async_trait]
pub trait AcpMessageSender: Send + Sync {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()>;
    fn revoke(&self);
    async fn close(&self) -> AcpPortResult<()>;
    /// Opt this exact attachment scope into server-only context descriptors. Some is the
    /// captured native-connection incarnation and backend id of this scope's driver. The
    /// default None means the seam is unsupported and the driver never produces a descriptor.
    fn accept_context_descriptors(&self) -> Option<AcpContextSeam> {
        None
    }
}

/// A driver-captured exact native request instance. Implementations fence the
/// private connection owner and cooperate with the same attachment revocation.
/// No ID lookup alone may replace this instance with a later reused wire ID.
/// Once answer begins, uncertainty/future cancellation must never re-arm it.
#[async_trait]
pub trait AcpRequestResponder: Send + Sync {
    async fn answer(&self, response: AcpMessage) -> AcpPortResult<()>;
}

/// Driver input. Request carries an exact responder, not a generic pending map.
/// The attachment checks that the enum branch agrees with the wire message kind.
pub enum AcpDriverMessage {
    Request {
        message: AcpMessage,
        responder: Arc<dyn AcpRequestResponder>,
    },
    Message(AcpMessage),
    /// Server-only, never a raw message. Produced only after an accepted opt-in.
    ContextDescriptor(AcpContextDescriptor),
}
/// Live receive including the server-only descriptor seam. Plain `recv` never yields one.
#[derive(Debug)]
pub enum AcpInboundEvent {
    Message(AcpInboundMessage),
    ContextDescriptor(AcpContextDescriptor),
}
#[async_trait]
pub trait AcpMessageReceiver: Send + Sync {
    /// Live messages in receive order, including unsolicited updates and native
    /// result/error envelopes. None is EOF, never a fabricated successful result.
    /// Must unblock on driver revoke. Overflow yields StreamGap, not silent drop.
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>>;
}

struct LiveScope {
    revoked: AtomicBool,
    driver: Arc<dyn AcpMessageSender>,
}
impl LiveScope {
    fn check(&self) -> AcpPortResult<()> {
        if self.revoked.load(Ordering::Acquire) {
            Err(AcpPortError::Closed)
        } else {
            Ok(())
        }
    }
    fn revoke(&self) {
        if !self.revoked.swap(true, Ordering::AcqRel) {
            self.driver.revoke();
        }
    }
}
struct RequestInstance {
    scope: Arc<LiveScope>,
    original: AcpMessage,
    responder: Arc<dyn AcpRequestResponder>,
    consumed: AtomicBool,
}

/// Unserializable one-shot capability for an exact request on one live attachment.
/// Clones share consumption. No public constructor, native context, or durable ID.
#[derive(Clone)]
pub struct AcpRequestTicket(Arc<RequestInstance>);
impl fmt::Debug for AcpRequestTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcpRequestTicket { .. }")
    }
}

pub struct AcpInboundMessage {
    message: AcpMessage,
    ticket: Option<AcpRequestTicket>,
}
impl AcpInboundMessage {
    pub fn message(&self) -> &AcpMessage {
        &self.message
    }
    pub fn request_ticket(&self) -> Option<&AcpRequestTicket> {
        self.ticket.as_ref()
    }
    pub fn into_parts(self) -> (AcpMessage, Option<AcpRequestTicket>) {
        (self.message, self.ticket)
    }
}
impl fmt::Debug for AcpInboundMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcpInboundMessage")
            .field("kind", &self.message.kind())
            .field("request_ticket", &self.ticket.is_some())
            .finish()
    }
}

/// Safe caller-facing sender. Raw driver traits belong to trusted composition.
#[derive(Clone)]
pub struct AcpSender {
    scope: Arc<LiveScope>,
    profile: Arc<AcpCapabilityProfile>,
}
impl fmt::Debug for AcpSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcpSender { .. }")
    }
}
impl AcpSender {
    pub async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.scope.check()?;
        if message.kind() == AcpMessageKind::Response {
            return Err(AcpPortError::InvalidMessageKind);
        }
        if !self
            .profile
            .send_methods
            .contains(message.method().expect("admitted method"))
        {
            return Err(AcpPortError::UnsupportedMethod);
        }
        self.scope.driver.send(message).await
    }
    pub async fn answer(
        &self,
        ticket: AcpRequestTicket,
        response: AcpMessage,
    ) -> AcpPortResult<()> {
        self.scope.check()?;
        if !Arc::ptr_eq(&self.scope, &ticket.0.scope) {
            return Err(AcpPortError::ForeignRequest);
        }
        response
            .validate_response_to(&ticket.0.original)
            .map_err(AcpPortError::InvalidResponse)?;
        // Validation is before consumption, permitting corrected answers. The
        // consumed bit is never reset after a driver attempt, even on uncertainty.
        if ticket
            .0
            .consumed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(AcpPortError::RequestAlreadyAnswered);
        }
        ticket.0.responder.answer(response).await
    }
    /// Revoke this attachment only; this is not session/cancel or runtime removal.
    pub fn revoke(&self) {
        self.scope.revoke();
    }
    pub fn is_revoked(&self) -> bool {
        self.scope.revoked.load(Ordering::Acquire)
    }
}

/// Owned live read side plus cloneable, scope-bound sender. Drop is synchronous
/// revocation only; explicit close is required to await the driver's owned join.
pub struct AcpAttachment {
    target: AcpSessionTarget,
    profile: Arc<AcpCapabilityProfile>,
    sender: AcpSender,
    receiver: Box<dyn AcpMessageReceiver>,
    descriptors: AtomicBool,
}
impl fmt::Debug for AcpAttachment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AcpAttachment { .. }")
    }
}
impl AcpAttachment {
    /// Trusted implementation assembly after resolving/authorizing the public
    /// target and capturing one private native binding. Wrappers do not resolve
    /// identities or establish truth of the supplied capability profile.
    pub fn new(
        target: AcpSessionTarget,
        profile: AcpCapabilityProfile,
        sender: Arc<dyn AcpMessageSender>,
        receiver: Box<dyn AcpMessageReceiver>,
    ) -> AcpPortResult<Self> {
        let valid = |s: &str| !s.trim().is_empty() && !s.chars().any(char::is_control);
        if !valid(&target.agent_id.0)
            || !valid(&target.runtime_id.0)
            || !valid(&target.session_id.0)
            || target
                .conversation_id
                .as_deref()
                .is_some_and(|id| !valid(id))
        {
            return Err(AcpPortError::InvalidTarget);
        }
        if profile.protocol_version != ACP_PROTOCOL_VERSION
            || profile.send_methods.iter().any(|method| !valid(method))
        {
            return Err(AcpPortError::InvalidProfile);
        }
        if profile.backend == AcpSessionBackend::Unsupported {
            return Err(AcpPortError::Unsupported);
        }
        let profile = Arc::new(profile);
        let scope = Arc::new(LiveScope {
            revoked: AtomicBool::new(false),
            driver: sender,
        });
        Ok(Self {
            target,
            profile: profile.clone(),
            sender: AcpSender { scope, profile },
            receiver,
            descriptors: AtomicBool::new(false),
        })
    }
    pub fn target(&self) -> &AcpSessionTarget {
        &self.target
    }
    pub fn profile(&self) -> &AcpCapabilityProfile {
        &self.profile
    }
    pub fn sender(&self) -> AcpSender {
        self.sender.clone()
    }
    /// Exact attachment-scope revocation flag only, not native liveness or a cleanup-join claim.
    /// In particular an acquired revoked Ready attachment still requires explicit `close`.
    pub fn is_revoked(&self) -> bool {
        self.sender.scope.revoked.load(Ordering::Acquire)
    }
    /// Trusted channel composition only, before any message is sent. Some is the driver's
    /// captured native-connection incarnation and backend id; descriptors are then yielded by
    /// `recv_event`.
    pub fn accept_context_descriptors(&self) -> Option<AcpContextSeam> {
        if self.is_revoked() {
            return None;
        }
        let seam = self.sender.scope.driver.accept_context_descriptors()?;
        self.descriptors.store(true, Ordering::Release);
        Some(seam)
    }
    pub async fn recv(&mut self) -> AcpPortResult<Option<AcpInboundMessage>> {
        match self.recv_event().await? {
            None => Ok(None),
            Some(AcpInboundEvent::Message(message)) => Ok(Some(message)),
            Some(AcpInboundEvent::ContextDescriptor(_)) => {
                self.revoke();
                Err(AcpPortError::InvalidMessageKind)
            }
        }
    }
    pub async fn recv_event(&mut self) -> AcpPortResult<Option<AcpInboundEvent>> {
        if self.sender.scope.check().is_err() {
            return Ok(None);
        }
        let received = match self.receiver.recv().await {
            Ok(received) => received,
            Err(error) => {
                self.revoke();
                return Err(error);
            }
        };
        if self.sender.scope.check().is_err() {
            return Ok(None);
        }
        let Some(received) = received else {
            self.revoke();
            return Ok(None);
        };
        let (message, ticket) = match received {
            AcpDriverMessage::Request { message, responder }
                if message.kind() == AcpMessageKind::Request =>
            {
                let ticket = AcpRequestTicket(Arc::new(RequestInstance {
                    scope: self.sender.scope.clone(),
                    original: message.clone(),
                    responder,
                    consumed: AtomicBool::new(false),
                }));
                (message, Some(ticket))
            }
            AcpDriverMessage::Message(message) if message.kind() != AcpMessageKind::Request => {
                (message, None)
            }
            AcpDriverMessage::ContextDescriptor(descriptor)
                if self.descriptors.load(Ordering::Acquire) =>
            {
                return Ok(Some(AcpInboundEvent::ContextDescriptor(descriptor)));
            }
            _ => {
                self.revoke();
                return Err(AcpPortError::InvalidMessageKind);
            }
        };
        Ok(Some(AcpInboundEvent::Message(AcpInboundMessage {
            message,
            ticket,
        })))
    }
    pub fn revoke(&self) {
        self.sender.revoke();
    }
    pub async fn close(self) -> AcpPortResult<()> {
        self.revoke();
        self.sender.scope.driver.close().await
    }
}
impl Drop for AcpAttachment {
    fn drop(&mut self) {
        self.revoke();
    }
}
