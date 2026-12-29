//! # nexus-contracts
//!
//! The **single source of truth** for every Nexus wire type — the serde-(de)serializable Rust
//! structs and enums that every request, response, and event is built from. The daemon (`core/`)
//! and the `nexus` CLI depend on this crate directly (in-workspace, zero drift); the gateway
//! consumes a generated TypeScript mirror.
//!
//! ## Command envelope
//!
//! Store-backed CLI/MCP/gateway writes use command-intent rows. Those rows carry an internal
//! RPC-shaped envelope, defined in [`rpc`]: [`Request`]/[`Response`]/[`Notification`]/[`RpcError`]
//! with the standard error [`codes`]. The envelope carries the same `*Request`/`*Response` DTOs as
//! typed params/results, so the contract crate remains the fan-out boundary for every producer.
//!
//! ## Method registry
//!
//! [`rpc`] also pins the Nexus **method registry** — each method name mapped to its
//! concrete `params`/`result` type — so a method and its payload types can never drift apart.
//!
//! ## camelCase JSON
//!
//! Every struct/enum is `#[serde(rename_all = "camelCase")]` (enums use their lowercase/dotted
//! tokens) so the wire JSON — and the generated TypeScript — is idiomatic.
//!
//! ## TypeScript mirror (typeshare)
//!
//! Every public type is annotated `#[typeshare]`. The `typeshare` CLI reads this Rust source and
//! emits the TS mirror at `gateway/src/shared/types/contracts.gen.ts`. The Rust is the source;
//! the TS is purely derived and **never hand-edited**.
//!
//! ## Golden fixtures = the cross-language lock
//!
//! Canonical JSON wire fixtures (`fixtures/*.json`) are consumed by **both** the Rust round-trip
//! tests here and the gateway's generated-TS tests. If backend, CLI, or gateway drift, the
//! fixtures fail on whichever side drifted — that is the cross-language no-drift guarantee.
//!
//! A contract change is therefore a **deliberate, versioned event**: additive changes (new optional
//! field, new enum variant) are safe; renames/removals require a crate version bump and a
//! regenerated `contracts.gen.ts`.
//!
//! ## Module map
//!
//! - [`ids`] — string-backed id newtypes (`SessionId`, `MessageId`, `ThreadId`, `TopicId`, `ProjectId`).
//! - [`acp`] — pinned stable-v1 lossless protocol data; separate from native SDK capabilities.
//! - [`acp_ports`] — owned live attachment interfaces; no native addresses or durable work state.
//! - [`enums`] — shared closed enums (`Kind`, `Scope`, `Tier`, `Presence`, `DeliveryState`).
//! - [`harness`] — `HarnessId`, the validated open-set harness identifier.
//! - [`agents`] — durable agent identities, runtime credentials, and runtime summaries.
//! - [`model_report`] — independent observation-only runtime model evidence.
//! - [`project`] — `Project` + register-project request/response.
//! - [`message`] — `Message` + `Provenance` (in-band tag attrs + stored crypto stamp).
//! - [`register`] — register handshake, `Whoami`, status/heartbeat (presence), members directory.
//! - [`send`] — `SendRequest` (the one `to` contract: dm/post/publish/reply) + `Ack`.
//! - [`batch`] — `NexusBatch` drain-once delivery envelope (the `<nexus-batch>` JSON form).
//! - [`daemon_ipc`] — versioned local producer↔daemon request/response envelopes.
//! - [`ack`] — split-ack request/response types (DMs per-message, threads bulk).
//! - [`threads`] — thread create/join/leave/members + list.
//! - [`topics`] — topic subscribe/unsubscribe + list.
//! - [`search`] — `SearchRequest`/`SearchHit` + history.
//! - [`notify`] — `NotifyRequest`, `RouteRule`, the HMAC header contract.
//! - [`admin`] — spawn/remove/assign-role/channel/monitor/route-forward.
//! - [`events`] — `WsEvent`, the daemon event taxonomy (legacy tagged-union name).
//! - [`rpc`] — the internal JSON-RPC-shaped envelope + error codes used by the command worker.
//!
//! See `docs/architecture.md` for the public contract boundary.

pub mod ack;
pub mod acp;
pub mod acp_ports;
pub mod actions;
pub mod admin;
pub mod agents;
pub mod background_ops;
pub mod batch;
pub mod child_streams;
pub mod daemon_ipc;
pub mod entity_kind;
pub mod enums;
pub mod events;
pub mod gateway_projection;
pub mod harness;
pub mod headed_models;
pub mod history_ops;
pub mod hook_decisions;
pub mod hook_ports;
pub mod hooks;
pub mod ids;
pub mod launch_config;
pub mod message;
pub mod metadata;
pub mod model_report;
pub mod notify;
pub mod ports;
pub mod processing;
pub mod processing_ports;
pub mod project;
pub mod prompt;
pub mod proxy;
pub mod register;
pub mod resolve;
pub mod rpc;
pub mod runtime_snapshot;
pub mod search;
pub mod send;
pub mod source;
pub mod telemetry;
pub mod threads;
pub mod topics;

// Flat re-export surface: downstream writes `nexus_contracts::SendRequest`.
pub use ack::{AckRequest, AckResponse, AckThreadsRequest};
pub use actions::{
    extract_action_id_from_params, normalize_action_id, normalize_slash_command_name,
    resolve_action_id, ActionOutcome, ActionOutcomeStatus, ClearActionRequest, ModelActionRequest,
    NonMessageActionCode, SlashCommandActionRequest, MAX_ACTION_ID_LEN,
};
pub use acp_ports::{
    AcpAttachment, AcpBootstrapAttachment, AcpBootstrapPromotion, AcpBootstrapPromotionGuard,
    AcpCapabilityProfile, AcpContextDescriptor, AcpContextSeam, AcpDriverMessage, AcpInboundEvent,
    AcpInboundMessage, AcpMessageReceiver, AcpMessageSender, AcpPortError, AcpPortResult,
    AcpRequestResponder, AcpRequestTicket, AcpSender, AcpSessionBackend, AcpSessionPort,
    AcpSessionTarget,
};
pub use admin::{
    AdminAssignRequest, AdminAssignResponse, AdminGroupAssignRequest, AdminGroupAssignResponse,
    AdminRenameRequest, AdminRenameResponse, AssignProjectRequest, AssignProjectResponse,
    AssignRoleRequest, AssignRoleResponse, ChannelOp, ChannelRequest, DlqEntry, DlqListRequest,
    DlqListResponse, DlqMutationResponse, DlqPurgeRequest, DlqRequeueRequest, GrantTierRequest,
    GrantTierResponse, McpExternalGrantImport, McpGrantAuditEntry, McpGrantAuditRequest,
    McpGrantAuditResponse, McpGrantEffect, McpGrantEffectiveProvider, McpGrantEffectiveRequest,
    McpGrantEffectiveResponse, McpGrantEffectiveTool, McpGrantEntry, McpGrantGlobalProvider,
    McpGrantGlobalRequest, McpGrantGlobalResponse, McpGrantGlobalTool, McpGrantListRequest,
    McpGrantListResponse, McpGrantMigrateAuthorityRequest, McpGrantMigrateAuthorityResponse,
    McpGrantMutationResponse, McpGrantResetRequest, McpGrantResetResponse,
    McpGrantSetGlobalRequest, McpGrantSetGlobalResponse, McpGrantSetRequest,
    McpNonHubServerInventoryEntry, McpOverriddenDenyRecord,
    MonitorRequest, RecoverRequest, RecoveryDesired, RecoverySnapshot, RecoverySnapshotRequest,
    RecoveryStatus, RemoveRequest, RemoveResponse, RestartRequest, ReviveRequest,
    RouteForwardRequest, SpawnIdentityPolicy, SpawnRequest, SpawnResponse,
    StartupReviveCandidateSummary, StartupReviveStatus, StopRequest, SwitchModeRequest,
    SwitchModeResponse,
};
pub use agents::{
    AgentAccessGrantRequest, AgentAccessGrantResponse, AgentAccessRevokeRequest,
    AgentAccessRevokeResponse, AgentCreateRequest, AgentCreateResponse,
    AgentCredentialCreateRequest, AgentCredentialCreateResponse, AgentCredentialRevokeRequest,
    AgentCredentialRevokeResponse, AgentListRequest, AgentListResponse, AgentOwnerTransferRequest,
    AgentOwnerTransferResponse, AgentRuntimeListRequest, AgentRuntimeListResponse,
    AgentRuntimeSummary, AgentShowRequest, AgentShowResponse, AgentSummary, RuntimeSubagentKind,
    RecentSubagentStatus,
    RecentSubagentSummary,
    RuntimeSubagentSummary,
};
pub use batch::{
    BatchCounts, BatchMessage, ConsumeRequest, InboxSubscribeRequest, InboxSubscribeResponse,
    InboxSubscriptionAckRequest, InboxSubscriptionBatch, InboxSubscriptionNextRequest,
    InboxSubscriptionNextResponse, InboxSubscriptionStatusResponse, InboxUnsubscribeRequest,
    NexusBatch,
};
pub use child_streams::{
    ChildCursorStatus, ChildLaneCursor, ChildLaneSummary, ChildSessionLoss, ChildStreamCursor,
    ChildStreamPage, ChildStreamRow, ChildStreamsRequest, ChildStreamsResponse,
};
pub use daemon_ipc::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, DeviceCallerAuthority,
    DAEMON_IPC_PROTOCOL_VERSION,
};
pub use enums::{
    AgentAccessRole, ApprovalMode, AutoReplyMode, DeliveryState, Kind, Locality, Presence, Scope, Tier,
};
pub use events::{
    AgentUpdateKind, ChildResolution, ChildStream, DeveloperEventEnvelope, DeveloperEventKind,
    DeveloperToolCallPhase, MessageCheckStatus, ToolCallData, WsEvent,
};
pub use gateway_projection::{
    GatewayProjectionAck, GatewayProjectionEffect, GatewayProjectionEvent, GatewayProjectionKind,
    GATEWAY_PROJECTION_VERSION,
};
pub use harness::{HarnessId, HarnessIdError, HARNESS_ID_MAX_LEN};
pub use hook_ports::{AutoReplyHookPort, MessageHookPort};
pub use hooks::{
    BeforeAutoReplyAction, DeliveryTiming, GatewayHookCapabilities, GatewayHookEvaluation,
    HookAction, HookAfterReceiptRequest, HookAfterReceiptResult, HookAutoReplyOrigin,
    HookBeforeAutoReplyRequest, HookBeforeAutoReplyResult, HookBeforeSendRequest,
    HookBeforeSendResult, HookEvaluationFailure, HookEvaluationRequest, HookEvaluationResponse,
    HookExecutedBy, HookMessage, HookSender,
};
pub use ids::{AgentId, CredentialId, MessageId, ProjectId, SessionId, ThreadId, TopicId};
pub use launch_config::{
    deep_merge_json_overlay, ApplyLaunchConfigRequest, ApplyLaunchConfigResponse, LaunchConfig,
    LaunchGrantEffect, LaunchHubGrant, LaunchMcpServerSpec, LaunchSkillSpec,
    LaunchStandingInstructions, RoleDeliveryCapabilityReport, RoleDeliverySupport,
    RoleSurfaceCapability, LAUNCH_CONFIG_VERSION, MAX_LAUNCH_HUB_GRANTS,
    MAX_LAUNCH_INSTRUCTIONS_BYTES, MAX_LAUNCH_MCP_ARGS, MAX_LAUNCH_MCP_SERVERS,
    MAX_LAUNCH_SETTINGS_BYTES, MAX_LAUNCH_SETTINGS_DEPTH, MAX_LAUNCH_SKILLS,
    MAX_LAUNCH_SKILL_BYTES,
};
pub use message::{
    Message, MessageRelay, Provenance, ProvenanceStamp, ReadRequest, VerifiedMessageProvenance,
};
pub use metadata::{
    MessageMetadataMergeRequest, MetadataEntityKind, MetadataGetRequest, MetadataResponse,
    MetadataSetRequest,
};
pub use model_report::{
    ModelEvidenceCapability, ModelEvidenceField, ModelEvidenceSlot, ModelEvidenceValue,
    ModelInvalidReason, ModelObservation, ModelObservationSink, ModelObservationSource,
    ModelReportBackend, ModelReportValidationError, ModelUnknownReason, NativeModelUpdate,
    RuntimeModelReport, MAX_MODEL_REPORT_REVISION,
};
pub use notify::{
    NotifyCommandRequest, NotifyRequest, NotifyResponse, NotifySendRequest, NotifyTarget,
    RouteRule, NOTIFY_SIGNATURE_HEADER, NOTIFY_TIMESTAMP_HEADER,
};
pub use ports::{
    AcceptedMessageListeners, AdminPort, AgentTurnExecutionPort, BusPort, BusTurnCompletionObserver, BusTurnOutcome,
    BusTurnToken, BusyInputBehavior, Caller, CommittedExplicitSend, CompletedBusTurn,
    ContractError, DispatchPort, EventSink, ExplicitSendObserver, ExplicitSendTarget, IdentityPort,
    InjectError, InjectResult, InputHealth, NotifyPort, OperatorAction, PortResult,
    PreparedBusSend, PromptReadiness, ProviderError, ProviderLimit, ProviderLimitReason,
    RealtimePort, ResetHint, SearchPort, SendContext, MAX_ANSWERED_MESSAGES,
};
pub use project::{Project, RegisterProjectRequest, RegisterProjectResponse};
pub use prompt::{
    BusPromptAdmission, CommandExpectedRevision, CommandQueueAction, CommandQueueEntry,
    CommandQueueMutationRequest, CommandQueueMutationResponse, CommandQueueReceipt,
    CommandQueueSnapshot, CommandQueueState, CommandQueueTransition, CompactRequest,
    CompactResponse, InterruptRequest, InterruptResponse, NativeQueueItemOrigin,
    NativeQueueOverflowItem, NativeQueueSendNowEvent, NativeQueueSendNowTrigger,
    NativeQueueSettlement, NativeQueueState, NativeQueueTrayItem, OperatorPromptAdmission,
    PromptRequest, PromptResponse, SteerCapability, SteerDelivery, SteerRequest, SteerResponse,
    TurnObservation, TurnObservationStamp, TurnOrigin, TurnState, WarmRequest, WarmResponse,
};
pub use register::{
    HeartbeatRequest, HeartbeatResponse, MemberListRequest, MemberListResponse, MemberSummary,
    RegisterRequest, RegisterResponse, RenameRequest, RenameResponse, StatusRequest,
    StatusResponse, StatusState, Whoami,
};
pub use resolve::{
    IdentityList, LocalIdentityList, LocalIdentityListRequest, LocalNameMatch, LocalNameMatches, NameKind, NameNode, NameNotChecked,
    NameNotCheckedReason, NameResolution, NameResolutionStatus, NameRoute, ResolveRequest, ResolveSubject,
};
pub use rpc::{codes, Notification, Request, RequestId, Response, RpcError, JSONRPC_VERSION};
pub use runtime_snapshot::{
    RuntimeSnapshotFrame, RuntimeSnapshotTag, RuntimeSubscribeFrame, RuntimeSubscribeTag,
    RuntimeUnavailableFrame, RuntimeUnavailableReason, RuntimeUnavailableTag,
    RuntimeUnsubscribeFrame, RuntimeUnsubscribeTag,
};
pub use search::{
    HistoryEntry, HistoryRequest, HistoryResponse, SearchHit, SearchMode, SearchRequest,
    SearchResponse,
};
pub use send::{
    is_remote_qualified_name, validate_send_body, validate_send_request, Ack,
    RecipientAvailability, ReplyTarget, SendRequest, SendTarget,
};
pub use source::{
    PushRequest, PushResponse, Source, SourceListResponse, SourceRef, SourceRegisterRequest,
    SourceRegisterResponse, SourceTokenResponse, SOURCE_SIGNATURE_HEADER, SOURCE_TIMESTAMP_HEADER,
};
pub use threads::{
    ArchiveThreadRequest, CreateThreadRequest, DeleteThreadRequest, JoinThreadRequest,
    LeaveThreadRequest, RenameThreadRequest, ThreadHeaderMember, ThreadHeaderResponse,
    ThreadListResponse, ThreadMemberRequest, ThreadMembersRequest, ThreadMembersResponse,
    ThreadSummary,
};
pub use topics::{
    SubscribeRequest, SubscribeResponse, TopicListResponse, TopicSummary, UnsubscribeRequest,
};

pub use agents::{
    RuntimeSupervisionReason, RuntimeSupervisionReport, RuntimeSupervisionState,
    MAX_RUNTIME_SUPERVISION_REVISION,
};

pub use proxy::{
    PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode, ProxyDiscoveryError,
    ProxyDiscoveryHealth, ProxyErrorCode, ProxyPluginStatus, ProxyProtocol,
    ProxyRegistrationSummary, ProxyStatusRequest,
};

pub use proxy::{PluginRegistration, ProxyCapability, RegisterPlugin};
