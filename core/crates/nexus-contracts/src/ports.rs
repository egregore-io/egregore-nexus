//! The cross-crate trait seam. Same-layer crates never depend on each
//! other's concrete structs — they call through these `Arc<dyn …Port>` traits, wired by the
//! `nexus` binary's `AppState`. Domain operations return `Result<_, ContractError>`; native ACP
//! calls retain `RpcError` so provider code, message and structured data survive unchanged.
//! Store-backed command intents persist this same error shape for CLI/MCP/gateway callers.

use async_trait::async_trait;

use crate::ack::{AckRequest, AckResponse, AckThreadsRequest};
pub use crate::acp_ports::{
    AcpAttachment, AcpCapabilityProfile, AcpDriverMessage, AcpInboundMessage, AcpMessageReceiver,
    AcpMessageSender, AcpPortError, AcpPortResult, AcpRequestResponder, AcpRequestTicket,
    AcpSender, AcpSessionBackend, AcpSessionPort, AcpSessionTarget,
};
use crate::admin::{
    AdminAssignRequest, AdminAssignResponse, AdminRenameRequest, AdminRenameResponse,
    AssignProjectRequest, AssignProjectResponse, AssignRoleRequest, AssignRoleResponse,
    ChannelRequest, MonitorRequest, RemoveRequest, RemoveResponse, RouteForwardRequest,
    SpawnRequest, SpawnResponse,
};
use crate::batch::{ConsumeRequest, NexusBatch};
use crate::enums::Kind;
use crate::events::WsEvent;
use crate::harness::HarnessId;
pub use crate::hook_ports::{AutoReplyHookPort, MessageHookPort};
use crate::ids::{AgentId, MessageId, SessionId, ThreadId};
use crate::notify::{NotifyRequest, NotifyResponse, NotifySendRequest};
use crate::prompt::SteerResponse;
use crate::register::{
    HeartbeatResponse, MemberListRequest, MemberListResponse, RegisterRequest, RegisterResponse,
    RenameRequest, RenameResponse, StatusRequest, StatusResponse, Whoami,
};
use crate::search::{HistoryRequest, HistoryResponse, SearchRequest, SearchResponse};
use crate::send::{Ack, SendRequest};
use crate::threads::{
    ArchiveThreadRequest, CreateThreadRequest, DeleteThreadRequest, JoinThreadRequest,
    LeaveThreadRequest, RenameThreadRequest, ThreadListResponse, ThreadMemberRequest,
    ThreadMembersRequest, ThreadMembersResponse,
};
use crate::topics::{SubscribeRequest, SubscribeResponse, TopicListResponse, UnsubscribeRequest};

/// Wire-mappable error returned by every port. `code` is a [`crate::codes`] value; store-backed
/// command results persist it for callers that render human or `--json` errors. **Not**
/// `#[typeshare]` — it stays out of the TS mirror.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContractError {
    pub code: i32,
    pub message: String,
}

impl std::fmt::Display for ContractError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}
impl std::error::Error for ContractError {}

impl From<ContractError> for crate::RpcError {
    fn from(error: ContractError) -> Self {
        Self {
            code: error.code,
            message: error.message,
            data: None,
        }
    }
}

/// Convenience result alias for port methods.
pub type PortResult<T> = Result<T, ContractError>;

/// A structured provider boundary reported by a harness adapter before it collapses into a generic
/// port error. The realtime loop persists this as a terminal delivery error; retry is explicit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLimit {
    pub harness: HarnessId,
    pub session: SessionId,
    pub reason: ProviderLimitReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset_hint: Option<ResetHint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub source: String,
}

/// Structured provider failure that is neither a usage limit nor an operator-action stop.
/// `retryable` is advisory evidence for an explicit caller/operator retry; the daemon never
/// automatically replays a delivery after crossing the external harness boundary.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderError {
    pub harness: HarnessId,
    pub session: SessionId,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub retryable: bool,
    pub source: String,
}

/// Structured provider-limit classes. Adapter lanes may add variants as their native structured
/// payloads demand; Nexus must never infer these from visible assistant text.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderLimitReason {
    RateLimit,
    UsageLimit,
    QuotaExhausted,
    Overloaded,
}

/// Absolute retry timestamp in Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetHint {
    pub unix_ms: i64,
}

/// Structured operator-action stop reported by a harness adapter before generic error collapse.
/// The delivery becomes terminal until an operator explicitly requeues it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorAction {
    pub harness: HarnessId,
    pub session: SessionId,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub source: String,
}

/// Result shape for the observed injection path. Every variant except [`InjectError::Deferred`]
/// is terminal for the current delivery attempt and never authorizes an automatic retry.
/// [`InjectError::Deferred`] is strictly reserved for pre-entry holds where NO payload was
/// submitted to the harness (e.g., active human typing or an uncertain/unreadable headed composer).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InjectError {
    ProviderLimit(ProviderLimit),
    ProviderError(ProviderError),
    OperatorAction(OperatorAction),
    CompletionTimeout {
        session: SessionId,
        source: String,
    },
    /// Pre-entry delivery hold before harness submission; safe to restore to `notified` and retry.
    Deferred {
        session: SessionId,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
    /// Pre-entry hold caused by an interactive operator-action screen (e.g. sign-in required)
    /// before any bytes were written to the harness. Safe to restore to `notified` and retry
    /// automatically while surfacing `"operator action required"` to operator and sender.
    OperatorActionHold {
        session: SessionId,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
    Contract(ContractError),
}

impl From<ContractError> for InjectError {
    fn from(error: ContractError) -> Self {
        InjectError::Contract(error)
    }
}

impl From<InjectError> for ContractError {
    fn from(error: InjectError) -> Self {
        match error {
            InjectError::Contract(error) => error,
            InjectError::ProviderLimit(limit) => {
                let mut message = format!(
                    "{:?} provider limit for {} ({:?})",
                    limit.harness, limit.session, limit.reason
                );
                if let Some(reset) = limit.reset_hint {
                    message.push_str(&format!("; reset_at_ms={}", reset.unix_ms));
                }
                ContractError {
                    code: crate::codes::INTERNAL_ERROR,
                    message,
                }
            }
            InjectError::ProviderError(error) => ContractError {
                code: crate::codes::INTERNAL_ERROR,
                message: format!(
                    "{:?} provider error for {} ({})",
                    error.harness, error.session, error.reason
                ),
            },
            InjectError::OperatorAction(action) => ContractError {
                code: crate::codes::INTERNAL_ERROR,
                message: format!(
                    "{:?} operator action required for {} ({})",
                    action.harness, action.session, action.reason
                ),
            },
            InjectError::CompletionTimeout { session, source } => ContractError {
                code: crate::codes::INTERNAL_ERROR,
                message: format!("turn completion timed out for {session} ({source})"),
            },
            InjectError::Deferred {
                session, reason, ..
            } => ContractError {
                code: crate::codes::INTERNAL_ERROR,
                message: format!("delivery deferred for {session} ({reason})"),
            },
            InjectError::OperatorActionHold {
                session, reason, ..
            } => ContractError {
                code: crate::codes::INTERNAL_ERROR,
                message: format!("operator action required for {session} ({reason})"),
            },
        }
    }
}

impl std::fmt::Display for InjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InjectError::Contract(error) => write!(f, "{error}"),
            InjectError::ProviderLimit(limit) => {
                if let Some(ref reset) = limit.reset_hint {
                    write!(
                        f,
                        "{:?} provider limit for {} ({:?}); reset_at_ms={}",
                        limit.harness, limit.session, limit.reason, reset.unix_ms
                    )
                } else {
                    write!(
                        f,
                        "{:?} provider limit for {} ({:?})",
                        limit.harness, limit.session, limit.reason
                    )
                }
            }
            InjectError::ProviderError(error) => write!(
                f,
                "{:?} provider error for {} ({})",
                error.harness, error.session, error.reason
            ),
            InjectError::OperatorAction(action) => write!(
                f,
                "{:?} operator action required for {} ({})",
                action.harness, action.session, action.reason
            ),
            InjectError::CompletionTimeout { session, source } => {
                write!(f, "turn completion timed out for {session} ({source})")
            }
            InjectError::Deferred {
                session, reason, ..
            } => write!(f, "delivery deferred for {session} ({reason})"),
            InjectError::OperatorActionHold {
                session, reason, ..
            } => write!(f, "operator action required for {session} ({reason})"),
        }
    }
}

impl std::error::Error for InjectError {}

pub type InjectResult<T> = Result<T, InjectError>;

/// The caller's resolved identity, threaded into every authenticated port call so the
/// implementation never trusts a client-supplied `from`/session (backend §3, §5.1).
///
/// `agent_id` is the durable identity. `session` is the active runtime. During migration,
/// `agent_id` remains optional so old session-only rows can still be resolved.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Caller {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub session: SessionId,
    pub name: String,
    pub project: String,
    pub tier: crate::enums::Tier,
    #[serde(default)]
    pub locality: crate::enums::Locality,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_id: Option<String>,
}

/// A message whose target, policy, and `before_send` hook have been accepted but whose durable
/// Message Post has not committed yet.
///
/// A capable bus returns an opaque `preparation_id` that binds the evaluated message to its
/// already-resolved recipient set. The trait defaults fail closed instead of pretending an
/// ordinary preflight/send pair has these semantics. Callers must either commit or discard every
/// preparation they receive.
#[derive(Debug)]
pub struct PreparedBusSend {
    preparation_id: String,
}

impl PreparedBusSend {
    /// Construct an opaque concrete-bus preparation. This is public only because the contracts
    /// and bus implementations live in separate crates; commit still authenticates and consumes
    /// the unguessable token from the concrete bus's private in-memory ledger.
    #[doc(hidden)]
    pub fn resolved(preparation_id: String) -> Self {
        Self { preparation_id }
    }

    /// Opaque implementation-owned token.
    #[doc(hidden)]
    pub fn preparation_id(&self) -> &str {
        &self.preparation_id
    }
}

/// Register-once + presence + tiers (backend §8). Implemented by `nexus-identity`.
#[async_trait]
pub trait IdentityPort: Send + Sync {
    /// Idempotent on `clientKey`: known key resumes the session, else creates + binds the name.
    async fn register(&self, req: RegisterRequest) -> PortResult<RegisterResponse>;
    /// Resolve the caller's bound identity (`whoami`).
    async fn whoami(&self, caller: &Caller) -> PortResult<Whoami>;
    /// Resolve a stable agent id or globally unique name -> its live `Caller` (used by daemon
    /// ingress paths that receive ambient identity instead of a pre-resolved caller). `project` is
    /// compatibility metadata and never narrows canonical target resolution.
    async fn resolve(&self, project: &str, name_or_id: &str) -> PortResult<Caller>;
    /// Directory / presence.
    async fn members(
        &self,
        caller: &Caller,
        req: MemberListRequest,
    ) -> PortResult<MemberListResponse>;
    /// Set self-status / pause / work (backend §2.4 self-pause).
    async fn status(&self, caller: &Caller, req: StatusRequest) -> PortResult<StatusResponse>;
    /// Keepalive; refreshes presence.
    async fn heartbeat(&self, caller: &Caller) -> PortResult<HeartbeatResponse>;
    /// Move a session to a different project. Reassigning to the current project is a no-op.
    /// Implementations may still reject legacy/store states where another row already holds the
    /// name in `to_project`.
    async fn assign_project(
        &self,
        name: &str,
        to_project: &str,
    ) -> PortResult<AssignProjectResponse>;

    /// Set an operator-facing role label for a durable identity and its compatibility session row.
    ///
    /// The role is display metadata only: it never authorizes, routes, prioritizes, or wakes work.
    /// Admin commands use this seam so the durable `agents` read model and legacy member/session
    /// views stay in sync.
    async fn assign_role(&self, name: &str, role: &str) -> PortResult<AssignRoleResponse> {
        Ok(AssignRoleResponse {
            name: Some(name.to_string()),
            role: role.to_string(),
        })
    }

    /// Self-service rename: the caller changes its OWN display name (an agent renames himself).
    /// The new name must be free in the caller's project. Default errors so test doubles needn't
    /// implement it; the real identity service overrides.
    async fn rename(&self, _caller: &Caller, _req: RenameRequest) -> PortResult<RenameResponse> {
        Err(ContractError {
            code: -32601,
            message: "rename not supported by this port".into(),
        })
    }

    /// Admin rename/first-name: an admin may bind any agent identity by name, stable `a_*` id, or
    /// exact `s_*` session id. This is distinct from self-service [`IdentityPort::rename`] because
    /// staged identities may have no previous public name.
    async fn admin_rename(
        &self,
        _caller: &Caller,
        _req: AdminRenameRequest,
    ) -> PortResult<AdminRenameResponse> {
        Err(ContractError {
            code: -32601,
            message: "admin rename not supported by this port".into(),
        })
    }

    /// Admin assign: a **staged (unnamed)** identity assumes a name whose previous owner died.
    /// Free names are plain first-naming; a dead/not-live holder is evicted to unnamed; a live
    /// holder is never takeable. See [`AdminAssignRequest`] for the full contract.
    async fn admin_assign(
        &self,
        _caller: &Caller,
        _req: AdminAssignRequest,
    ) -> PortResult<AdminAssignResponse> {
        Err(ContractError {
            code: -32601,
            message: "admin assign not supported by this port".into(),
        })
    }

    /// Mark a session offline in the store immediately (used by `admin.remove` so the read-view
    /// roster reflects an evicted/killed agent at once, instead of waiting out the heartbeat TTL).
    /// Default is a no-op so test doubles need not implement it; the real identity service overrides.
    async fn set_offline(&self, _session: &SessionId) -> PortResult<()> {
        Ok(())
    }

    /// Persist the harness's real ACP session id (the `session/load` resume key) onto the session
    /// row, so a not-fresh agent can be re-spawned and resumed after a daemon/process restart.
    /// Default no-op; the real identity service writes it to `harness_session_id`.
    async fn set_resume_key(&self, _session: &SessionId, _resume_key: &str) -> PortResult<()> {
        Ok(())
    }

    /// Ensure the node's durable human owner identity (`h_*`) exists in `nexus-identity`,
    /// is bound to the `"local-operator"` human session, and has been projected to Gateway.
    /// Default returns `Ok(None)` so minimal unit-test doubles need not implement it.
    async fn ensure_owner_identity(
        &self,
        _project: &str,
        _fallback_name: &str,
    ) -> PortResult<Option<AgentId>> {
        Ok(None)
    }
}

/// Inbox + bell + per-agent loop (backend §2). Implemented by `nexus-dispatch`.
#[async_trait]
pub trait DispatchPort: Send + Sync {
    /// Write an in_flight row for one recipient and ring its bell (called by the bus on send).
    async fn enqueue(&self, recipient: &SessionId, message: &MessageId) -> PortResult<()>;
    /// Drain-once: return the recipient's pending queue as one `NexusBatch` (held-receive window).
    async fn consume(&self, caller: &Caller, req: ConsumeRequest) -> PortResult<NexusBatch>;
    /// Per-message ack (DMs).
    async fn ack(&self, caller: &Caller, req: AckRequest) -> PortResult<AckResponse>;
    /// Bulk ack (threads).
    async fn ack_threads(&self, caller: &Caller, req: AckThreadsRequest)
        -> PortResult<AckResponse>;
}

/// Compatibility name for the pre-v0.1 internal delivery port.
///
/// New code should use [`DispatchPort`]. The alias keeps source compatibility for embedders while
/// the first public release adopts dispatch terminology; it does not create a second transport.
pub use DispatchPort as RealtimePort;

/// The one `to` contract: DM | thread | topic, fan-out, no orchestrator (backend §3).
#[async_trait]
pub trait BusPort: Send + Sync {
    /// Resolve the caller's authoritative implicit `reply` target from `reply_contexts`
    /// (falling back to the newest inbound DM or thread delivery) without mutating state.
    async fn resolve_reply_target(&self, _caller: &Caller) -> PortResult<crate::send::ReplyTarget> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "reply target resolution is not supported by this bus".into(),
        })
    }
    /// Resolve and validate one send target without committing a message, delivery row, or wake.
    /// Multi-effect producers use this to fail atomically before their first durable side effect.
    async fn preflight_send(&self, caller: &Caller, req: &SendRequest) -> PortResult<()>;
    /// Resolve, authorize, and run `before_send` without committing any message/delivery/wake.
    /// The concrete bus freezes the resolved recipients and evaluated hook result in an opaque
    /// preparation so a later commit cannot re-resolve a renamed alias or execute the hook twice.
    async fn prepare_send(
        &self,
        _caller: &Caller,
        _req: SendRequest,
        _sender_kind: Option<Kind>,
    ) -> PortResult<PreparedBusSend> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "atomic prepared sends are not supported by this bus".into(),
        })
    }
    /// Same as [`prepare_send`], additionally carrying daemon-verified `via` and `node` provenance
    /// fields (T-940 / T-1225). Defaults to [`prepare_send`] for test doubles.
    async fn prepare_send_with_provenance(
        &self,
        caller: &Caller,
        req: SendRequest,
        provenance: crate::message::VerifiedMessageProvenance,
    ) -> PortResult<PreparedBusSend> {
        self.prepare_send(caller, req, provenance.kind).await
    }
    /// Resolve, authorize, and run `before_send` for a one-shot notification before daemon
    /// lifecycle state is touched.
    async fn prepare_notify(
        &self,
        _caller: &Caller,
        _req: NotifySendRequest,
    ) -> PortResult<PreparedBusSend> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "atomic prepared notifications are not supported by this bus".into(),
        })
    }
    /// Same as [`prepare_notify`], additionally carrying daemon-verified provenance fields
    /// (T-940 / T-1225). Defaults to [`prepare_notify`] for test doubles.
    async fn prepare_notify_with_provenance(
        &self,
        caller: &Caller,
        req: NotifySendRequest,
        _provenance: crate::message::VerifiedMessageProvenance,
    ) -> PortResult<PreparedBusSend> {
        self.prepare_notify(caller, req).await
    }
    /// Return the lifecycle hold target authenticated by the concrete preparation ledger.
    /// Callers must never trust target data carried by or reconstructed from an opaque handle.
    async fn prepared_hold_agent(
        &self,
        _caller: &Caller,
        _prepared: &PreparedBusSend,
    ) -> PortResult<Option<AgentId>> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "atomic prepared sends are not supported by this bus".into(),
        })
    }
    /// Commit exactly one preparation. Implementations must consume the opaque token without
    /// resolving aliases or executing hooks again.
    async fn commit_prepared(
        &self,
        _caller: &Caller,
        _prepared: PreparedBusSend,
    ) -> PortResult<Ack> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "atomic prepared sends are not supported by this bus".into(),
        })
    }
    /// Abandon an accepted preparation without committing any durable effect.
    async fn discard_prepared(
        &self,
        _caller: &Caller,
        _prepared: PreparedBusSend,
    ) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "atomic prepared sends are not supported by this bus".into(),
        })
    }
    /// Resolve `to` and deliver (write message + in_flight rows + ring bells). Returns the `Ack`.
    async fn send(&self, caller: &Caller, req: SendRequest) -> PortResult<Ack>;
    /// Send with an optional immutable `expected_thread_id` fence carried through thread
    /// recipient resolution and the atomic message write.
    async fn send_with_expected_thread_id(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<Ack> {
        if expected_thread_id.is_some() {
            return Err(ContractError {
                code: crate::codes::METHOD_NOT_FOUND,
                message: "conditional expectedThreadId send is not supported by this bus".into(),
            });
        }
        self.send(caller, req).await
    }
    /// Send with an optional immutable `expected_thread_id` fence and optional verified
    /// `sender_kind` override for session-less trusted ingress callers.
    async fn send_with_expected_thread_id_and_kind(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
        sender_kind: Option<Kind>,
    ) -> PortResult<Ack> {
        match (expected_thread_id, sender_kind) {
            (None, None) => self.send(caller, req).await,
            (Some(thread_id), None) => {
                self.send_with_expected_thread_id(caller, req, Some(thread_id))
                    .await
            }
            (None, Some(kind)) => self.send_with_kind(caller, req, kind).await,
            (Some(_), Some(_)) => Err(ContractError {
                code: crate::codes::METHOD_NOT_FOUND,
                message:
                    "conditional expectedThreadId with explicit kind is not supported by this bus"
                        .into(),
            }),
        }
    }
    /// Send with an optional immutable `expected_thread_id` fence and full daemon-verified
    /// provenance (`kind`, `via`, `node`, T-940 / T-1225). Defaults to
    /// [`Self::send_with_expected_thread_id_and_kind`].
    async fn send_with_expected_thread_id_and_provenance(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
        provenance: crate::message::VerifiedMessageProvenance,
    ) -> PortResult<Ack> {
        self.send_with_expected_thread_id_and_kind(caller, req, expected_thread_id, provenance.kind)
            .await
    }
    /// Send with everything the daemon knows about the message beyond the request itself. The
    /// default drops the answered messages, for buses that do not keep them.
    async fn send_in_context(
        &self,
        caller: &Caller,
        req: SendRequest,
        context: SendContext,
    ) -> PortResult<Ack> {
        self.send_with_expected_thread_id_and_provenance(
            caller,
            req,
            context.expected_thread_id,
            context.provenance,
        )
        .await
    }
    /// Trusted internal-origin variant used by notification transports whose synthetic caller has
    /// no durable session row. Ordinary client sends must use [`Self::send`]; the default keeps
    /// test doubles and non-overriding ports source-compatible.
    async fn send_with_kind(
        &self,
        caller: &Caller,
        req: SendRequest,
        _kind: Kind,
    ) -> PortResult<Ack> {
        self.send(caller, req).await
    }
    /// Send one explicitly targeted notification through the canonical message/delivery spine.
    async fn notify(&self, _caller: &Caller, _req: NotifySendRequest) -> PortResult<Ack> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "one-shot notify is not supported by this bus".into(),
        })
    }
    /// Resolve a one-shot notification before daemon lifecycle state is touched. A single-agent
    /// target returns its immutable id so the caller can hold that exact runtime; fan-out targets
    /// return `None` after successful validation.
    async fn preflight_notify_target(
        &self,
        caller: &Caller,
        target: &crate::notify::NotifyTarget,
    ) -> PortResult<Option<crate::ids::AgentId>>;
    async fn create_thread(&self, caller: &Caller, req: CreateThreadRequest) -> PortResult<()>;
    async fn join_thread(&self, caller: &Caller, req: JoinThreadRequest) -> PortResult<()>;
    async fn leave_thread(&self, caller: &Caller, req: LeaveThreadRequest) -> PortResult<()>;
    /// Archive a thread so it no longer appears as an active routing/read/search target.
    async fn archive_thread(&self, _caller: &Caller, _req: ArchiveThreadRequest) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "thread.archive not implemented".into(),
        })
    }
    /// Delete a thread registry and memberships. Durable messages are retained but unreachable
    /// through scoped thread reads after the registry is gone.
    async fn delete_thread(&self, _caller: &Caller, _req: DeleteThreadRequest) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "thread.delete not implemented".into(),
        })
    }
    /// Rename a thread registry row while preserving durable messages and memberships.
    async fn rename_thread(&self, _caller: &Caller, _req: RenameThreadRequest) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "thread.rename not implemented".into(),
        })
    }
    /// A guarded request must never fall through to a name-only implementation.
    async fn rename_thread_checked(
        &self,
        caller: &Caller,
        req: RenameThreadRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<()> {
        if expected_thread_id.is_some() {
            return Err(ContractError {
                code: crate::codes::METHOD_NOT_FOUND,
                message: "guarded rename unavailable".into(),
            });
        }
        self.rename_thread(caller, req).await
    }
    /// Add a SPECIFIC member to an existing thread (operator manages the roster).
    async fn add_thread_member(&self, caller: &Caller, req: ThreadMemberRequest) -> PortResult<()>;
    /// Add a SPECIFIC member to an existing thread, enforcing an optional immutable
    /// `expected_thread_id` atomically inside the membership write transaction.
    async fn add_thread_member_checked(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<()> {
        if expected_thread_id.is_some() {
            return Err(ContractError {
                code: crate::codes::METHOD_NOT_FOUND,
                message:
                    "conditional expectedThreadId thread.addMember is not supported by this bus"
                        .into(),
            });
        }
        self.add_thread_member(caller, req).await
    }
    /// Remove a SPECIFIC member from an existing thread.
    async fn remove_thread_member(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
    ) -> PortResult<()>;
    /// Remove a SPECIFIC member from an existing thread, enforcing an optional immutable
    /// `expected_thread_id` atomically inside the membership write transaction.
    async fn remove_thread_member_checked(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<()> {
        if expected_thread_id.is_some() {
            return Err(ContractError {
                code: crate::codes::METHOD_NOT_FOUND,
                message:
                    "conditional expectedThreadId thread.removeMember is not supported by this bus"
                        .into(),
            });
        }
        self.remove_thread_member(caller, req).await
    }
    async fn threads(&self, caller: &Caller) -> PortResult<ThreadListResponse>;
    async fn thread_members(
        &self,
        caller: &Caller,
        req: ThreadMembersRequest,
    ) -> PortResult<ThreadMembersResponse>;
    async fn subscribe(
        &self,
        caller: &Caller,
        req: SubscribeRequest,
    ) -> PortResult<SubscribeResponse>;
    async fn unsubscribe(&self, caller: &Caller, req: UnsubscribeRequest) -> PortResult<()>;
    async fn topics(&self, caller: &Caller) -> PortResult<TopicListResponse>;
}

/// Result of the daemon's synchronous pre-entry fence run while `turn_lock` is already held.
pub enum PromptFenceDecision {
    /// Shutdown won before entry; caller must emit 0 wire frames and return `DeferredForShutdown`.
    DeferredForShutdown,
    /// Shutdown is NOT active and the daemon write fence is held inside the returned guard.
    /// The caller MUST check `try_enter()` as the LAST check before irreversible handoff,
    /// then drop the guard before any `.await`.
    Armed(Box<dyn PromptEntryFenceGuard>),
}

/// Holds the daemon write fence across the synchronous pre-entry fence and exposes the atomic
/// `PENDING -> ENTERED` + deadline point-of-no-return.
pub trait PromptEntryFenceGuard: Send {
    fn try_enter(&self) -> bool;
}

/// Daemon-supplied shutdown/attempt fence and turn-release wakeup for headless ACP prompt acceptance.
#[async_trait]
pub trait PromptAcceptanceFence: Send + Sync {
    async fn acquire_before_shutdown(&self) -> PromptFenceDecision;
    fn notify_turn_released(&self);
}

/// Transport-layer settlement published by the Native Turn Supervisor after irreversible handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptTransportReceipt {
    /// Exact ACP `session/prompt` bytes + `\n` were flushed to the child's stdin.
    AcceptedWritten,
    /// Write failed, timed out, or disconnected after irreversible handoff; delivery is uncertain.
    WriteUncertain { code: i32, message: String },
}

/// One-shot receiver handle for transport-written prompt acceptance.
#[async_trait]
pub trait PromptAcceptanceReceipt: Send {
    async fn wait(self: Box<Self>) -> PromptTransportReceipt;
}

/// Outcome of `submit_prompt_for_acceptance` across `Adapter` -> `Agent` -> `AgentTurnExecutionPort`.
pub enum PromptAcceptanceOutcome {
    /// Pre-entry nonblocking `turn_lock.try_lock_owned()` failed (turn busy). 0 frames emitted.
    BusyDeferred,
    /// Daemon shutdown won before entry. 0 frames emitted.
    DeferredForShutdown,
    /// Rejected strictly before writing any bytes to the harness transport. 0 frames emitted.
    RejectedBeforeWrite(ContractError),
    /// Irreversible handoff succeeded; Native Turn Supervisor & Projection Task are spawned and
    /// owned independently of the caller.
    Submitted(Box<dyn PromptAcceptanceReceipt>),
}

impl std::fmt::Debug for PromptAcceptanceOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BusyDeferred => f.write_str("BusyDeferred"),
            Self::DeferredForShutdown => f.write_str("DeferredForShutdown"),
            Self::RejectedBeforeWrite(err) => {
                f.debug_tuple("RejectedBeforeWrite").field(err).finish()
            }
            Self::Submitted(_) => f.write_str("Submitted(..)"),
        }
    }
}

/// Result of probing whether a runtime transport can currently accept input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputHealth {
    /// Underlying process/pane is alive and its input path is ready to accept turns.
    Healthy,
    /// Underlying process/pane has exited or been destroyed.
    Dead,
    /// Underlying process/pane exists, but its input path is degraded or wedged.
    Unresponsive(String),
}

/// Positive prompt/queue readiness proof distinct from coarse process/backend liveness (T-1864).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptReadiness {
    /// Positive evidence that the harness can accept prompts or natively queued turns
    /// (rendered interactive composer with no blocking dialog, valid busy queue tray, or
    /// live structured ACP/app-server/plugin channel).
    Ready,
    /// Positive evidence that the prompt is NOT ready (blocking dialog, coherent screen without
    /// a recognized input anchor, dead/unresponsive backend, or unbound session).
    NotReady(String),
    /// Backend appears alive, but positive prompt evidence cannot currently be established
    /// (e.g. incoherent/unavailable terminal screen or generic PTY without a prompt parser).
    /// Callers must report this honestly without destructively cycling a healthy owner.
    Unknown(String),
}

/// One adapter's ordinary busy-input mechanism, never permission to cancel a turn.
///
/// Source-declared matrix (live observation is a separate qualification gate):
/// - headed Claude: `NativeComposerQueue`;
/// - headed Antigravity: `NativeComposerQueue` (independently declared);
/// - bound Codex app-server: `NativeSteer`, not a terminal paste;
/// - headless ACP Claude/Codex/Antigravity: `NexusMainTurnQueue`;
/// - unclassified/legacy terminals: `NexusMainTurnQueue` until individually qualified.
///
/// Explicit send-now and its effects on subagents are a different action. See
/// `docs/contracts/busy-input-delivery.md` for per-harness evidence and pending live gates.
/// This is an internal port capability, not a serialized protocol or a public observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BusyInputBehavior {
    /// Keep ordered input in Nexus until the adapter's authoritative main-turn idle boundary.
    #[default]
    NexusMainTurnQueue,
    /// Type into this harness's own composer queue without interrupting its active turn.
    NativeComposerQueue,
    /// Use the harness's non-cancelling native steering protocol for the active turn.
    NativeSteer,
}

/// Authoritative terminal outcome of a bus-triggered agent turn (`T-954`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BusTurnOutcome {
    /// Turn reached a genuine non-cancelled completion (`EndTurn` / quiescence).
    Completed,
    /// Turn was cancelled locally or natively (`StopReason::Cancelled` / `TurnEnd::Cancelled`).
    Cancelled,
    /// Turn failed or timed out before clean completion.
    Failed,
}

/// Monotonic per-attempt token identifying one bus-triggered agent turn (`T-954`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BusTurnToken(pub u64);

impl BusTurnToken {
    /// Allocate a process-unique monotonic turn token.
    pub fn next() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

/// Captured completion record for a single bus-triggered ACP turn (`T-954`).
#[derive(Clone, Debug, PartialEq)]
pub struct CompletedBusTurn {
    pub turn_token: BusTurnToken,
    pub session_id: SessionId,
    pub batch: NexusBatch,
    pub final_text: String,
    pub outcome: BusTurnOutcome,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
}

/// Target of a committed local explicit (non-auto-reply) bus send (`T-954`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExplicitSendTarget {
    LocalDm {
        recipient_agent_id: Option<AgentId>,
        recipient_name: String,
    },
    Thread {
        thread_id: ThreadId,
    },
}

/// Authoritative record of a committed non-auto-reply bus send (`T-954`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedExplicitSend {
    pub sender_session: SessionId,
    pub sender_agent_id: Option<AgentId>,
    pub target: ExplicitSendTarget,
    pub created_at_ms: i64,
}

/// How many messages one reply can answer. Of more, the newest count. The Gateway has the same limit
/// (`sendSchema`).
pub const MAX_ANSWERED_MESSAGES: usize = 1024;

/// What is known about a message being sent beyond its [`SendRequest`].
#[derive(Debug, Clone, Default)]
pub struct SendContext {
    pub expected_thread_id: Option<String>,
    pub provenance: crate::message::VerifiedMessageProvenance,
    /// The messages it is said to answer. The bus keeps only those that belong to the same
    /// conversation of the same sender.
    pub answers: Vec<MessageId>,
}

/// Who wants to be told of accepted messages. Asked for every message, so it must not wait.
pub trait AcceptedMessageListeners: Send + Sync {
    /// The IDs of the plugins that listen.
    fn listeners(&self) -> Vec<String>;
    /// A message has been noted for them.
    fn noted(&self);
}

/// Synchronous observer notified right after a non-auto-reply local DM or thread message commits
/// in `Bus` (`T-954`).
pub trait ExplicitSendObserver: Send + Sync {
    fn on_explicit_send(&self, send: &CommittedExplicitSend);
}

/// Daemon observer notified when a bus-triggered headless turn completes successfully (`T-954`).
#[async_trait]
pub trait BusTurnCompletionObserver: Send + Sync {
    /// Called immediately before a bus-triggered turn is injected/settled, while the triggering
    /// `messages` rows are still present prior to split-authority settlement pruning.
    async fn on_bus_turn_started(
        &self,
        _turn_token: BusTurnToken,
        _session_id: &SessionId,
        _batch: &NexusBatch,
    ) {
    }

    /// Called synchronously once the enrolled turn attempt actually owns the session's native
    /// execution lock (and before any explicit sends during the turn can be attributed to it).
    fn on_bus_turn_activated(&self, _session_id: &SessionId, _turn_token: BusTurnToken) {}

    async fn on_bus_turn_completed(&self, completed: CompletedBusTurn);

    /// Called synchronously if an observed bus-triggered turn aborts/drops before
    /// `on_bus_turn_completed` can run.
    fn on_bus_turn_aborted(&self, _session_id: &SessionId, _turn_token: BusTurnToken) {}
}

/// Private adapter policy for an explicit Stop; this is not a wire or delivery receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopMode {
    /// Interrupt only; do not authorize a native queued-input key afterwards.
    InterruptOnly,
    /// The verified operator also authorizes release of captured owned queued input.
    DeliverQueued,
}

/// Drives ACP `session/prompt` and relays `session/update` (backend §2.3). Implemented by `nexus-agent`.
#[async_trait]
pub trait AgentTurnExecutionPort: Send + Sync {
    /// Check bus admission before claiming a batch. A held session keeps its mail notified
    /// until the transport signals its delivery loop to recheck.
    fn bus_delivery_held(&self, _recipient: &SessionId) -> bool {
        false
    }

    /// Whether bus input to an idle `recipient` is written through
    /// [`queue_prompt_observed`](Self::queue_prompt_observed) and settled at the agent's own
    /// receipt for it (its submit record), never at the end of the turn it starts. Headed
    /// harnesses with a native input queue capability say yes: a long turn is not a lost
    /// delivery, and a paste held behind a question settles outside the completion timeout.
    /// Default: the turn is injected and awaited to completion.
    fn settles_bus_turn_at_receipt(&self, _recipient: &SessionId) -> bool {
        false
    }

    /// Inject one drained batch as a single turn (renders `<nexus-batch>` from `NexusBatch`).
    async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()>;

    /// Inject one drained batch and emit the already-built session-visible input event at the
    /// transport's accepted boundary.
    ///
    /// Implementations that stream assistant output or turn-end internally should override this so
    /// `accepted_event` is emitted after the harness accepts the input but before assistant output
    /// and `turn_end`. The default preserves old test-double behavior: inject first, then emit only
    /// if injection succeeded.
    async fn inject_turn_observed(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        events: std::sync::Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> InjectResult<()> {
        self.inject_turn(recipient, batch).await?;
        events.emit(accepted_event).await;
        Ok(())
    }

    /// Spawn/attach a harness and stand up its ACP session.
    async fn launch(&self, req: SpawnRequest) -> PortResult<SpawnResponse>;
    /// Tear down a session's loop (store retained).
    async fn remove(&self, req: RemoveRequest) -> PortResult<RemoveResponse>;
    /// DIRECT operator→agent prompt: inject `text` straight into `recipient`'s ACP
    /// session (`session/prompt`), BYPASSING the bus — the web-console DM path.
    /// The reply streams back as `agent.update` over the WS (no bus membership
    /// required). Default no-op so test doubles need not implement it; the real
    /// agent service overrides. See [`crate::prompt`].
    async fn prompt(&self, _recipient: &SessionId, _text: String) -> PortResult<()> {
        Ok(())
    }

    /// DIRECT operator→agent prompt with an externally supplied session-visible accepted event.
    ///
    /// This is the accepted-boundary variant used by launch boot prompts and other callers that
    /// need a stable user-input row before assistant output. Production implementations must emit
    /// `accepted_event` only after the harness accepts the prompt and before assistant output or
    /// `turn_end`. The default preserves test-double behavior.
    async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: std::sync::Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        self.prompt(recipient, text).await?;
        events.emit(accepted_event).await;
        Ok(())
    }

    /// Bus input while the recipient is busy: like [`prompt_observed`](Self::prompt_observed),
    /// but a harness that queues the input natively returns at that queued receipt with a
    /// settlement for its later submit record, so the caller never waits for the queue to drain
    /// and the next message can be written at once. Default: the plain observed prompt.
    async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: std::sync::Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<crate::BusPromptAdmission> {
        self.prompt_observed(recipient, text, events, accepted_event)
            .await?;
        Ok(crate::BusPromptAdmission::Submitted)
    }

    /// Admit a normal operator prompt, optionally at a native queue boundary.
    /// The accepted event still belongs to the exact native submission, even if admission
    /// returns sooner. Bus and explicit steer callers use their stronger existing ports.
    async fn admit_operator_prompt(
        &self,
        recipient: &SessionId,
        text: String,
        events: std::sync::Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<crate::OperatorPromptAdmission> {
        self.prompt_observed(recipient, text, events, accepted_event)
            .await?;
        Ok(crate::OperatorPromptAdmission::Submitted)
    }

    /// Redirect input at the active-turn boundary, emitting `accepted_event` only after the
    /// adapter accepts it. Native-steer adapters append to the active turn; interrupt-and-send
    /// adapters cancel that turn and start this same durable message next. The operation stays
    /// server-side so a client never composes a lossy cancel-plus-send sequence.
    async fn steer_observed(
        &self,
        _recipient: &SessionId,
        _text: String,
        _events: std::sync::Arc<dyn EventSink>,
        _accepted_event: WsEvent,
    ) -> PortResult<SteerResponse> {
        self.interrupt_active_turn(_recipient).await?;
        self.prompt_observed(_recipient, _text, _events, _accepted_event)
            .await?;
        Ok(SteerResponse {
            session_id: None,
            accepted: true,
            delivery: crate::SteerDelivery::InterruptedAndStarted,
            turn_id: None,
        })
    }

    /// Read the already-bound native ACP configuration without launching or discovery.
    async fn acp_state(&self, _recipient: &SessionId) -> PortResult<serde_json::Value> {
        Ok(
            serde_json::json!({"backend":"unsupported","revision":0,"initialize":null,"session":null,"methods":[]}),
        )
    }

    /// Standard native configuration calls only; legacy transports fail closed.
    async fn acp_call(
        &self,
        _recipient: &SessionId,
        _method: &str,
        _params: serde_json::Value,
    ) -> Result<serde_json::Value, crate::RpcError> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "native ACP is unsupported on this transport".into(),
        }
        .into())
    }

    /// Capability advertised by the adapter underneath this session.
    fn steer_capability(&self, _recipient: &SessionId) -> crate::SteerCapability {
        crate::SteerCapability::None
    }

    /// Read native evidence without I/O or changing execution authority. Legacy implementations
    /// are unknown, not verified idle, and do not invent a binding/revision stamp.
    fn observe_turn(&self, recipient: &SessionId) -> crate::TurnObservation {
        crate::TurnObservation {
            steer_capability: self.steer_capability(recipient),
            ..Default::default()
        }
    }

    /// True when the bound adapter has no locally active turn and no unresolved wire prompt
    /// requests (e.g. a freshly opened or resumed headless ACP session). Prevents stale
    /// `agent_session_turns` streaming rows from making an idle session appear busy (T-1422).
    fn is_idle_for_queue(&self, _recipient: &SessionId) -> bool {
        false
    }

    /// Observe live TUI native queue tray and send-now state for headed harnesses (T-1095/T-1120).
    /// Returns `None` for harnesses without a TUI queue tray.
    fn observe_native_queue(&self, _recipient: &SessionId) -> Option<crate::NativeQueueState> {
        None
    }

    /// Request a bounded, observation-only native reread after an explicit control action.
    /// This must not submit input, change turn state, or infer idle from a deadline. Backends
    /// without a polling observer need no wake; their protocol events remain authoritative.
    fn request_fast_turn_observation(&self, _recipient: &SessionId) {}

    /// Interrupt the adapter's active turn. Implementations must address the adapter's own turn
    /// authority (ACP `session/cancel`, terminal interrupt, etc.), never presence or UI state.
    async fn interrupt_active_turn(&self, _recipient: &SessionId) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "this harness does not support redirecting an active turn".into(),
        })
    }

    /// Explicit operator Stop. Native backends may retain exact-turn settlement and release
    /// their already-owned queued input afterwards. An interrupt acknowledgment is not terminal
    /// or delivery proof; ordinary mail and legacy redirect keep their separate paths.
    async fn stop_active_turn(&self, recipient: &SessionId, _mode: StopMode) -> PortResult<()> {
        self.interrupt_active_turn(recipient).await
    }

    /// Trigger native CONTEXT COMPACTION on `recipient`'s session. Transport-specific:
    /// structured app-server RPC transports → `thread/compact/start`; headed PTY harnesses →
    /// the typed `/compact` command. Default: unsupported — transports that cannot compact
    /// must say so loudly instead of pretending (no silent plain-text injection).
    async fn compact(&self, _recipient: &SessionId) -> PortResult<()> {
        Err(ContractError {
            code: -32601,
            message: "compact is not supported on this transport".into(),
        })
    }

    /// Trigger native context compaction with optional instructions/focus note.
    /// Transports that do not support compact instructions keep existing `compact` behavior when
    /// `instructions` is absent and fail loudly when instructions are supplied.
    async fn compact_with_instructions(
        &self,
        recipient: &SessionId,
        instructions: Option<&str>,
    ) -> PortResult<()> {
        if instructions.is_some_and(|s| !s.trim().is_empty()) {
            return Err(ContractError {
                code: -32601,
                message: "compact instructions are not supported on this transport".into(),
            });
        }
        self.compact(recipient).await
    }

    /// Send `recipient`'s natively queued input now (e.g., a headed harness's Ctrl+Enter "send
    /// now" control). `Ok(false)` when no native queue entry is visible, so nothing was written.
    /// Default: unsupported.
    async fn send_queued_now(&self, _recipient: &SessionId) -> PortResult<bool> {
        Err(ContractError {
            code: -32601,
            message: "send now is not supported on this transport".into(),
        })
    }

    /// Is `recipient`'s harness alive? `Some(true)`/`Some(false)` when the executor owns a harness it
    /// can probe (the PTY/tmux path: `tmux has-session`); `None` when liveness isn't knowable here
    /// (the ACP path / test doubles → presence falls back to the heartbeat). Used for truthful
    /// presence (a dead harness must read offline) and to decide when to respawn before delivering.
    fn is_harness_alive(&self, _recipient: &SessionId) -> Option<bool> {
        None
    }

    /// Probe whether `recipient`'s bound transport can actually accept input.
    ///
    /// Defaults to mapping [`is_harness_alive`](Self::is_harness_alive) into `Healthy`/`Dead`.
    fn check_harness_input_health(&self, recipient: &SessionId) -> Option<InputHealth> {
        self.is_harness_alive(recipient).map(|alive| {
            if alive {
                InputHealth::Healthy
            } else {
                InputHealth::Dead
            }
        })
    }

    /// Positive prompt/queue readiness check distinct from coarse [`InputHealth`].
    fn check_prompt_readiness(&self, recipient: &SessionId) -> PromptReadiness {
        match self.check_harness_input_health(recipient) {
            Some(InputHealth::Dead) => PromptReadiness::NotReady("backend_dead".into()),
            Some(InputHealth::Unresponsive(reason)) => {
                PromptReadiness::NotReady(format!("unresponsive:{reason}"))
            }
            Some(InputHealth::Healthy) => {
                PromptReadiness::Unknown("no_positive_prompt_evidence".into())
            }
            None => PromptReadiness::NotReady("unbound_backend".into()),
        }
    }

    /// Sessions this transport wants the daemon prompt scheduler to treat as busy.
    ///
    /// Store-backed prompt command rows may complete as soon as the harness accepts the turn. A
    /// transport reports active sessions here when Nexus must preserve prompt boundary ordering
    /// after command-row completion. Explicit native steering uses a separate operation and never
    /// weakens this queue contract.
    fn active_turn_sessions(&self) -> Vec<SessionId> {
        Vec::new()
    }

    /// Sessions whose in-flight daemon turns should be awaited during graceful daemon shutdown.
    ///
    /// Defaults to [`active_turn_sessions`](Self::active_turn_sessions). Headed PTY transports
    /// whose terminal processes outlive daemon restart omit long-running observed interactive
    /// turns so daemon restart does not block waiting for multi-minute user turns.
    fn shutdown_drain_turn_sessions(&self) -> Vec<SessionId> {
        self.active_turn_sessions()
    }

    /// This exact backend owns a native input queue. The daemon may submit prompts and immediate
    /// bus mail during native work, retaining per-session input serialization without interruption.
    /// Opted-in backends must implement `prompt_observed` with native receipt acceptance, not just
    /// a terminal write. Explicit boundary-timed mail and non-opted-in backends keep their policy.
    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.busy_input_behavior(recipient) != BusyInputBehavior::NexusMainTurnQueue
    }

    /// Whether queued operator `harness.prompt` commands (`mode=queue`) may be claimed and admitted
    /// while `recipient` has an active turn. Defaults to [`accepts_prompt_while_busy`](Self::accepts_prompt_while_busy);
    /// harnesses that reserve native composer queuing for bus mail override this to `false` so
    /// queued operator prompts remain in `command_intents` until the active turn finishes.
    fn admits_operator_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.accepts_prompt_while_busy(recipient)
    }

    /// The concrete adapter's ordinary input mechanism. Never infer this from "headed" alone,
    /// a different harness's behavior, subagent count, or explicit interrupt capability.
    fn busy_input_behavior(&self, _recipient: &SessionId) -> BusyInputBehavior {
        BusyInputBehavior::NexusMainTurnQueue
    }

    /// Await the adapter's authoritative final-turn boundary for an already active session.
    /// Implementations must use protocol completion, never rendered text or inferred tool counts.
    async fn wait_for_turn_completion(&self, _recipient: &SessionId) -> PortResult<()> {
        Err(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "this transport cannot observe an active turn completion boundary".into(),
        })
    }

    /// Await completion of a daemon-owned in-flight turn during graceful shutdown.
    ///
    /// Defaults to [`wait_for_turn_completion`](Self::wait_for_turn_completion). Headed PTY
    /// transports override this to await only in-flight daemon-submitted writes rather than
    /// long-running observed terminal turns.
    async fn wait_for_shutdown_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        self.wait_for_turn_completion(recipient).await
    }

    /// Headless ACP prompt acceptance seam: returns once the prompt is irreversibly handed off
    /// to an owned native supervisor and projection pipeline, yielding a receipt that fires
    /// strictly after stdin write+flush succeed (or `WriteUncertain`).
    ///
    /// Default fails closed with `RejectedBeforeWrite(METHOD_NOT_FOUND)` — never falling back to
    /// generic `prompt` / `prompt_observed`.
    async fn submit_prompt_for_acceptance(
        &self,
        _recipient: &SessionId,
        _text: String,
        _events: std::sync::Arc<dyn EventSink>,
        _accepted_event: WsEvent,
        _fence: std::sync::Arc<dyn PromptAcceptanceFence>,
    ) -> PromptAcceptanceOutcome {
        PromptAcceptanceOutcome::RejectedBeforeWrite(ContractError {
            code: crate::codes::METHOD_NOT_FOUND,
            message: "transport-written prompt acceptance is unsupported on this transport".into(),
        })
    }

    /// Best-effort bounded flush of pending detached projection tasks on graceful daemon shutdown.
    /// Called after `wait_for_active_turns` completes. Default no-op.
    async fn flush_pending_projections(&self, _timeout: std::time::Duration) {}
}

/// Internal notification ingest + Pub feed + routing rules (backend §7). Implemented by `nexus-notify`.
///
/// **v4:** there is no HTTP `/notify` webhook in the daemon. External producers hit the TS gateway's
/// public API; gateway ingress verifies the signature before enqueueing the notification command.
/// `hmac_ok` reflects that verification result.
#[async_trait]
pub trait NotifyPort: Send + Sync {
    /// Legacy/internal ingest seam. A false verification result is audited and dropped; verified
    /// public command ingress uses [`NotifyPort::ingest_verified`] instead.
    async fn ingest(&self, req: NotifyRequest, hmac_ok: bool) -> PortResult<NotifyResponse>;
    /// Ingest a public notification whose durable command envelope was independently verified.
    /// `idempotency_root` is domain-separated by the implementation for every bus side effect so
    /// reclaim cannot create a second routed message or recipient delivery.
    async fn ingest_verified(
        &self,
        req: NotifyRequest,
        _idempotency_root: String,
    ) -> PortResult<NotifyResponse> {
        self.ingest(req, true).await
    }
    /// Ingest a verified notification and explicitly route it to named recipients through the same
    /// notification dispatch spine used by source/topic routing. Default implementations preserve
    /// existing test doubles; the real notify service records the recipients in the audit row.
    async fn ingest_for(
        &self,
        req: NotifyRequest,
        hmac_ok: bool,
        _project: String,
        _recipients: Vec<String>,
    ) -> PortResult<NotifyResponse> {
        self.ingest(req, hmac_ok).await
    }
    async fn forward(&self, caller: &Caller, req: RouteForwardRequest) -> PortResult<()>;
    async fn channel(&self, caller: &Caller, req: ChannelRequest) -> PortResult<()>;
}

/// Scoped FTS + vector search (backend §9). Implemented by `nexus-search`.
#[async_trait]
pub trait SearchPort: Send + Sync {
    async fn search(&self, caller: &Caller, req: SearchRequest) -> PortResult<SearchResponse>;
    async fn history(&self, caller: &Caller, req: HistoryRequest) -> PortResult<HistoryResponse>;
}

/// Admin-tier commands — gated by tier, never the message path (backend §8). Impl by `nexus-admin`.
#[async_trait]
pub trait AdminPort: Send + Sync {
    async fn spawn(&self, caller: &Caller, req: SpawnRequest) -> PortResult<SpawnResponse>;
    async fn remove(&self, caller: &Caller, req: RemoveRequest) -> PortResult<RemoveResponse>;
    async fn assign_role(
        &self,
        caller: &Caller,
        req: AssignRoleRequest,
    ) -> PortResult<AssignRoleResponse>;
    async fn assign_project(
        &self,
        caller: &Caller,
        req: AssignProjectRequest,
    ) -> PortResult<AssignProjectResponse>;
    async fn channel(&self, caller: &Caller, req: ChannelRequest) -> PortResult<()>;
    async fn route(&self, caller: &Caller, req: RouteForwardRequest) -> PortResult<()>;
    async fn monitor(&self, caller: &Caller, req: MonitorRequest) -> PortResult<()>;
}

/// A sink for `WsEvent`s. The daemon implements this to persist session activity, update
/// materialized projections, and notify local observers; crates emit through `Arc<dyn EventSink>`.
/// CLI and MCP commands do not consume `WsEvent`s directly.
#[async_trait]
pub trait EventSink: Send + Sync {
    async fn emit(&self, event: WsEvent);

    /// A delivery stalled or settled. Wake the shared health reader after commit.
    fn delivery_health_changed(&self) {}

    /// Record a missing delivery receipt privately. A presentation sink may ignore it.
    async fn input_delivery_unknown(&self, _reason: &str) {}

    /// Record an interrupted operator prompt after its un-replied text was cleared before reply.
    async fn input_interrupted(
        &self,
        event: WsEvent,
        _reason: &str,
        _delivered: bool,
    ) -> Result<(), String> {
        self.emit(event).await;
        Ok(())
    }

    /// Publish one canonical product fact that has already committed in the daemon store.
    ///
    /// The default is intentionally a no-op so embedders that do not run a Gateway keep their
    /// existing event-sink contract. The production daemon overrides it with the bounded
    /// same-epoch Gateway projection publisher.
    async fn project(&self, _effect: crate::GatewayProjectionEffect) {}

    /// Refresh canonical Gateway identity/runtime snapshots after a successful exact binding.
    /// This is not a new spawn or a compatibility presence transition. The production sink
    /// re-reads and validates both identities; embedders without projections remain unchanged.
    async fn project_runtime_binding(&self, _session: &SessionId, _agent: &AgentId) {}

    /// Re-emit the current runtime descriptor for a live binding after the Gateway accepted a
    /// projection loss (T-1004), bypassing any already-projected dedupe. Sinks without a Gateway
    /// projection ignore it.
    async fn resync_runtime_binding(&self, session: &SessionId, agent: &AgentId) {
        self.project_runtime_binding(session, agent).await;
    }

    /// Bind an opaque producer turn key to the turn matching `client_message_id` (in either order:
    /// already-emitted active/sealed turn, or pending future acceptance) without emitting a piece
    /// or advancing piece numbering.
    async fn bind_producer_turn_id_for_client_message(
        &self,
        _session: &SessionId,
        _client_message_id: &str,
        _producer_turn_id: &str,
    ) {
    }
}
