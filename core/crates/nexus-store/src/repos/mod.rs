//! Project-scoped repositories over the §4 schema. Each repo borrows the shared
//! [`Store`](crate::Store) connection; every read is filtered by `project` (the scoping
//! invariant — the daemon never resolves names/threads across projects).
//!
//! `agents`, `agent_credentials`, and `agent_runtimes` are the generic identity/runtime repos.
//! Harness-specific runtime state belongs in the harness crates, not in this store layer.

pub mod account_bindings;
pub mod agent_access_grants;
pub mod agent_credentials;
pub mod agent_groups;
pub mod agent_runtimes;
pub mod agent_session_messages;
pub mod agents;
pub mod bus_paste_recovery;
pub mod child_stream_events;
pub mod command_intents;
pub mod command_queue;
pub mod consumer_bus;
pub mod conversation_steps;
pub mod daemon_state;
pub mod delivery_obligations;
pub mod developer_events;
pub mod hook_notices;
pub mod identity_sessions;
pub mod inbox;
pub mod inbox_subscriptions;
pub mod initial_prompts;
pub mod job_receiver_prefs;
pub mod live_sessions;
pub mod messages;
pub mod metadata;
pub mod native_thread_bindings;
pub mod notifications;
pub mod owner_profile;
pub mod pact_sampling;
pub mod producer_identities;
pub mod proxy_state;
pub mod remote_devices;
pub mod routing_threads;
pub mod scheduled_jobs;
pub mod session_bindings;
pub mod session_mint_checkpoints;
pub mod session_mints;
pub mod sessions;
pub mod sources;
pub mod stream_events;
pub mod stream_raw;
pub mod thread_history;
pub mod thread_import;
pub mod threads;
pub mod topics;
pub mod transcript_archive;

pub use account_bindings::{
    canonical_account_attachments_message, canonical_harness_name, validate_account_env_rules,
    validate_account_ref, validate_provider_id, validate_proxy_url,
    verify_signed_account_attachments, AccountBindingRow, AccountBindingStatus, AccountBindings,
    AccountProfileMode, ResolvedHarnessAccountInput, SignedAccountAttachmentsPayload,
    ALLOWED_ISOLATED_ENV_KEYS, SIGNED_ACCOUNTS_DOMAIN, SUPPORTED_HARNESSES,
};
pub use agent_access_grants::{AgentAccessGrants, NewAgentAccessGrant, ROLE_CO_OWNER, ROLE_VIEWER};
pub use agent_credentials::{AgentCredentials, NewAgentCredential};
pub use agent_groups::AgentGroups;
pub use agent_runtimes::{
    AcpIdentityCommitOutcome, AgentRuntimes, NewAgentRuntime, TransportModeSwitchOutcome,
};
pub use agent_session_messages::{
    AgentSessionMessageRow, AgentSessionMessages, AgentSessionTurnRow, NewAgentSessionMessage,
};
pub use agents::{AgentOwner, AgentRef, Agents, NewAgent};
pub use child_stream_events::{
    child_key, AppendOutcome, ChildStreamBounds, ChildStreamEventRow, ChildStreamEvents,
    ChildStreamStats, LaneCursor, LaneFilter, LaneMutation, LanePage, LaneSummary,
    Page as ChildStreamPage, RefusedBy, SessionLoss, MAX_CHILD_JSON_BYTES, MAX_COVERAGE_BYTES,
    MAX_KEY_BYTES, MAX_SOURCE_REF_BYTES, REFUSED_SENTINEL_KEY,
};
pub use command_intents::{
    CommandIntentDepth, CommandIntentReceipt, CommandIntentRow, CommandIntents, NewCommandIntent,
    RequeuedProviderPrompt,
    PromptCommandOutcome,
};
pub use command_queue::{CommandQueue, CommandQueueEventsPage, CommandQueueMutationOutcome};
pub use conversation_steps::{
    canonical_step_dedup_key, number_legacy_records, stamp_payload_with_step,
    step_store_write_count, AllocatedStep, ConversationStepRow, ConversationSteps,
    HelperStreamSummary, NewConversationStep, StepStamp, CONVERSATION_STEPS_SCHEMA_SQL,
    LIVE_STEP_NUMBER_BASE,
};
pub use hook_notices::{HookNotice, HookNotices};
pub use job_receiver_prefs::{
    utc_day_key, JobReceiverMessageRow, JobReceiverMuteRow, JobReceiverPrefs,
    JobReceiverStatRow, RecordJobDelivery, RecordJobFailure, JOB_RECEIVER_PREFS_SCHEMA_SQL,
    JOB_SILENCE_EXPIRY_MS, MAX_RECENT_MESSAGES_PER_PAIR,
};
pub use daemon_state::{
    quota_exhausted_state_key, DaemonState, HarnessDesiredState, HarnessSupervision,
    OperatorStoppedEntry, PersistedQuotaExhausted, StartupReviveCandidate,
    StartupReviveCandidateState, StartupReviveNoticeStatus, StartupReviveOperatorStopped,
    StartupReviveState, QUOTA_EXHAUSTED_STATE_KEY, QUOTA_EXHAUSTED_STATE_PREFIX,
    STARTUP_REVIVE_OPERATOR_STOPPED_KEY, STARTUP_REVIVE_STATE_KEY,
};
pub use delivery_obligations::{
    DeliveryObligationRow, DeliveryObligations, NewDeliveryObligation, OrphanPurgeCleanupReport,
    PurgedDeliveryObligation, PURGED_AGENT_ORPHAN_MIGRATION_KEY, RECIPIENT_PURGED_ERROR_CODE,
    RECIPIENT_PURGED_ERROR_REASON,
};
pub use developer_events::{
    DeveloperEventRow, DeveloperEvents, NewDeveloperEvent, AGENT_LIFECYCLE_TOPIC,
};
pub use identity_sessions::{IdentitySessionRow, IdentitySessions, NewIdentitySession};
pub use inbox::{
    DeadLetterEntry, DeadLetterFilter, DeadLetterMutation, DeadLetterSelector, DeadLetterSummary,
    Inbox, MessageDeliveryTarget,
};
pub use inbox_subscriptions::{
    caller_subscription_id, subscription_now, InboxSubscriptionBatchRow, InboxSubscriptionRow,
    InboxSubscriptions, NewInboxSubscription,
};
pub use initial_prompts::{
    InitialPromptDeliveries, InitialPromptInsert, InitialPromptInsertOutcome, InitialPromptRow,
};
pub use live_sessions::{LiveSessionRow, LiveSessions, NewLiveSession};
pub use messages::Messages;
pub use metadata::{
    agent_acl_audit_with_event, agent_metadata_is_system_identity, json_merge_patch,
    message_metadata_is_auto_reply, message_metadata_relay, normalize_proxy_choice_token,
    parse_agent_auto_approve_permissions, parse_agent_auto_reply, parse_agent_default_mode,
    parse_agent_proxy_choice, parse_agent_proxy_enabled, resolve_agent_auto_approve_permissions,
    resolve_agent_auto_reply, resolve_agent_proxy_choice, resolve_agent_proxy_enabled,
    try_resolve_agent_auto_reply, AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY,
    AGENT_DEFAULT_MODE_METADATA_KEY, AGENT_PROXY_CHOICE_METADATA_KEY,
    AGENT_PROXY_ENABLED_METADATA_KEY, AgentMetadataWriter, EntityMetadataRow, Metadata,
    MetadataEntity, AGENT_ACL_AUDIT_MAX_EVENTS, AGENT_ACL_AUDIT_METADATA_KEY,
    AGENT_AUTO_REPLY_METADATA_KEY, AGENT_ROLE_METADATA_KEY, AGENT_SYSTEM_IDENTITY_METADATA_KEY,
    AGENT_SYSTEM_ROLE, MESSAGE_AUTO_REPLY_METADATA_KEY, MESSAGE_RELAY_METADATA_KEY,
};
pub use native_thread_bindings::{NativeThreadBindings, NewNativeThreadBinding};
pub use notifications::Notifications;
pub use owner_profile::{
    normalize_owner_display_name, normalize_owner_email, OwnerBackfillReport, OwnerProfile,
    OwnerProfileRow, MAX_OWNER_DISPLAY_NAME_LEN, MAX_OWNER_EMAIL_LEN, OWNER_PROFILE_SCHEMA_SQL,
};
pub use producer_identities::{
    ProducerIdentities, ProducerIdentityRow, DEFAULT_PENDING_PRODUCER_IDENTITIES_PER_RUNTIME,
};
pub use remote_devices::{RemoteDevicePolicyRow, RemoteDeviceResources, RemoteDeviceRow};
pub use routing_threads::{RoutingThreadMemberRow, RoutingThreadRow, RoutingThreads};
pub use session_bindings::{
    canonical_tier_message, decode_ed25519_public_key_b64url,
    load_pinned_operator_public_key_in_dir,
    operator_key_fingerprint, validate_binding_agent_id, verify_signed_tier, IdentityTierLevel,
    SessionBindingRow, SessionBindingStatus, SessionBindings, SignedTierPayload,
    UpdateAuthOutcome, UpdateSessionBindingAuth, SIGNED_TIER_DOMAIN,
};
pub use session_mint_checkpoints::{
    ArchivedSessionMintRow, SessionMintCheckpointRow, SessionMintCheckpoints,
    SESSION_MINT_CHECKPOINT_SCHEMA_SQL,
};
pub use session_mints::{
    AdvanceHeadOutcome, IdentityHeadRow, IdentityMintKeyRow, IdentityOwnerStateRow,
    MintContinuityKind, MintLedgerSummary, MintReason, PendingSessionMintRow, SessionMintRow,
    SessionMintTicketRotationRow, SessionMints, SESSION_MINT_SCHEMA_SQL,
};
pub use sessions::{agent_away_status, AgentAwayStatus, NewSession, Sessions};
pub use sources::{SourceRow, Sources};
pub use stream_events::{
    StreamEventRow, StreamEvents, StreamEventsBounds, StreamEventsStats,
    DEFAULT_MAX_BYTES_PER_SESSION, DEFAULT_MAX_GLOBAL_BYTES, DEFAULT_MAX_GLOBAL_ROWS,
    DEFAULT_MAX_ROWS_PER_SESSION,
};
pub use stream_raw::{StreamRaw, StreamRawCaps, StreamRawRow};
pub use threads::Threads;
pub use topics::Topics;
pub use transcript_archive::{
    NewTranscriptArchive, TranscriptArchive, TranscriptArchiveProgress, TranscriptArchiveRow,
};
