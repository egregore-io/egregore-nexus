//! Stable agent identity management DTOs.
//!
//! These types describe durable agents, runtime credentials, and disposable runtimes. They are
//! intentionally generic: harness-specific state such as Codex app-server sockets belongs in the
//! harness crate, not in this contract surface.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::enums::{AgentAccessRole, ApprovalMode, AutoReplyMode, Presence};
use crate::harness::HarnessId;
use crate::ids::{AgentId, CredentialId, SessionId};
use crate::model_report::RuntimeModelReport;

/// `nexus agents create <name>` — create a durable agent identity.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCreateRequest {
    /// Globally unique display/addressing name for the first implementation pass.
    pub name: String,
    /// Default harness used by launch/resume commands when one is not supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_harness: Option<HarnessId>,
    /// Project scope the agent belongs to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Operator-facing label; not used for authorization.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Optional per-agent auto-reply setting (`off` | `humans` | `all`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_reply: Option<AutoReplyMode>,
}

/// Agent creation result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCreateResponse {
    pub agent: AgentSummary,
    /// Optional first runtime credential. When present, `secret` is shown once and never stored in
    /// plaintext.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<AgentCredentialCreateResponse>,
}

/// One durable agent identity with its current runtime snapshot when available.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentSummary {
    pub agent_id: AgentId,
    /// Public handle. `None` means the identity is staged and not named yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub project: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_harness: Option<HarnessId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    pub disabled: bool,
    /// Effective auto-reply policy (`off` | `humans` | `all`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_reply: Option<AutoReplyMode>,
    /// Stored default approval mode (`T-1234`); `None` means each harness's historical default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mode: Option<ApprovalMode>,
    /// Stored per-agent model-proxy toggle; `None` means default enabled (`true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_runtime: Option<AgentRuntimeSummary>,
}

/// List durable agents.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentListRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_disabled: Option<bool>,
}

/// Durable agent list response.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentListResponse {
    pub agents: Vec<AgentSummary>,
}

/// Show one durable agent by id or name.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentShowRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Detailed durable agent response.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentShowResponse {
    pub agent: AgentSummary,
    pub runtimes: Vec<AgentRuntimeSummary>,
}

/// Grant a principal access to a managed agent session.
///
/// Owners and co-owners may delegate `viewer` or `coOwner` access. The daemon records the grant in
/// its durable ACL table and the gateway `/agent` observe route reads that projection.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentAccessGrantRequest {
    /// Stable target managed agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Target managed agent name fallback for callers that do not know the id.
    pub name: String,
    /// Stable principal id receiving access. When present, the daemon resolves this before
    /// `principal` and snapshots the principal's current name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal_agent_id: Option<AgentId>,
    /// Principal name receiving access, or fallback when `principal_agent_id` is omitted.
    pub principal: String,
    /// Project scope for the principal. Defaults to the caller's project when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Access role to grant.
    pub role: AgentAccessRole,
}

/// Grant result for `agent.grantAccess`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentAccessGrantResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub principal: String,
    pub project: String,
    pub role: AgentAccessRole,
}

/// Revoke a principal's delegated access to a managed agent session.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentAccessRevokeRequest {
    /// Stable target managed agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Target managed agent name fallback for callers that do not know the id.
    pub name: String,
    /// Stable principal id losing access. When present, the daemon resolves this before
    /// `principal`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal_agent_id: Option<AgentId>,
    /// Principal name losing access, or fallback when `principal_agent_id` is omitted.
    pub principal: String,
    /// Project scope for the principal. Defaults to the caller's project when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

/// Revoke result for `agent.revokeAccess`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentAccessRevokeResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub principal: String,
    pub project: String,
    pub revoked: bool,
}

/// Transfer managed agent ownership to another principal.
///
/// The current owner, or an admin override allowed by the protected-target policy, may replace the
/// `owner_*` fact. Co-owner access grants do not authorize ownership transfer.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentOwnerTransferRequest {
    /// Stable target managed agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Target managed agent name fallback for callers that do not know the id.
    pub name: String,
    /// Stable principal id receiving ownership. When present, the daemon resolves this before
    /// `owner` and snapshots the owner's current name/project.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_agent_id: Option<AgentId>,
    /// Principal name receiving ownership, or fallback when `owner_agent_id` is omitted.
    pub owner: String,
    /// Project scope for the new owner. Defaults to the caller's project when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

/// Transfer result for `agent.transferOwner`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentOwnerTransferResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_project: Option<String>,
    pub owner: String,
    pub project: String,
}

/// Create a scoped runtime credential for a durable agent.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCredentialCreateRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Human-editable label such as "local laptop" or "headed codex".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Descriptive only. Authorization uses `scopes`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    /// Authorization scopes, e.g. `runtime:register`.
    pub scopes: Vec<String>,
}

/// Runtime credential creation result. `secret` is returned once.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCredentialCreateResponse {
    pub credential_id: CredentialId,
    pub agent_id: AgentId,
    pub secret: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    pub scopes: Vec<String>,
}

/// Revoke a runtime credential.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCredentialRevokeRequest {
    pub credential_id: CredentialId,
}

/// Credential revoke result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCredentialRevokeResponse {
    pub credential_id: CredentialId,
    pub revoked: bool,
}

/// Backing runtime family of a tracked child subagent or worker.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeSubagentKind {
    ClaudeSubagent,
    CodexThread,
    CodexExec,
    AgySubagent,
    #[serde(rename = "opencode_subagent")]
    OpenCodeSubagent,
    BackgroundProcess,
}

impl RuntimeSubagentKind {
    /// True when this entry represents a non-subagent background process/task
    /// (background shell, monitor, pending tool, or detached exec worker) (T-1184).
    pub const fn is_background_process(self) -> bool {
        matches!(self, Self::BackgroundProcess | Self::CodexExec)
    }
}

/// Live subagent or spawned worker currently attached to a runtime.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeSubagentSummary {
    pub id: String,
    pub who: String,
    pub kind: RuntimeSubagentKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[typeshare(serialized_as = "number")]
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub live: bool,
}

/// Terminal disposition of a recently finished delegated task / subagent (T-1523).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecentSubagentStatus {
    Completed,
    Stopped,
}

/// Recently finished subagent or spawned worker retained in the daemon's bounded ring buffer.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RecentSubagentSummary {
    pub id: String,
    pub who: String,
    pub kind: RuntimeSubagentKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub runtime_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[typeshare(serialized_as = "number")]
    pub started_at: i64,
    #[typeshare(serialized_as = "number")]
    pub finished_at: i64,
    #[typeshare(serialized_as = "number")]
    pub duration_ms: i64,
    pub status: RecentSubagentStatus,
    pub live: bool,
}

/// Highest supervision revision that round-trips exactly through JavaScript clients.
pub const MAX_RUNTIME_SUPERVISION_REVISION: u64 = (1_u64 << 53) - 1;

/// Daemon-owned supervision state, independent of harness presence and model evidence.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeSupervisionState {
    Watching,
    Restarting,
    Backoff,
    Capped,
    Disabled,
}

/// Closed public diagnostics for supervision; never arbitrary subprocess error text.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeSupervisionReason {
    UnexpectedExit,
    Crash,
    ReviveFailed,
    DaemonRestart,
    OperatorStop,
    RetryLimit,
    NeedsSetup,
    InvalidResume,
    AgentDisabled,
    DisabledByConfig,
    Replaced,
}

/// Bounded observation of the daemon's durable supervision episode, not restart authority.
/// Attempt counters and retry times are reported by the daemon, never inferred by clients.
#[typeshare]
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", try_from = "RuntimeSupervisionReportWire")]
pub struct RuntimeSupervisionReport {
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub state: RuntimeSupervisionState,
    pub restart_attempts: u32,
    pub attempt_limit: u32,
    #[typeshare(serialized_as = "number")]
    pub updated_at_ms: i64,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<RuntimeSupervisionReason>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RuntimeSupervisionReportWire {
    revision: u64,
    state: RuntimeSupervisionState,
    restart_attempts: u32,
    attempt_limit: u32,
    updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next_retry_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<RuntimeSupervisionReason>,
}

impl RuntimeSupervisionReport {
    /// Validate before durable mutation or public serialization. Omitted backoff deadlines are
    /// accepted for compatibility; a supervisor scheduling an actual retry must provide one.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1..=MAX_RUNTIME_SUPERVISION_REVISION).contains(&self.revision) {
            return Err("invalid supervision revision");
        }
        if self.attempt_limit == 0 {
            return Err("invalid supervision attempt limit");
        }
        let safe_timestamp =
            |value: i64| (0..=MAX_RUNTIME_SUPERVISION_REVISION as i64).contains(&value);
        if !safe_timestamp(self.updated_at_ms)
            || self
                .next_retry_at_ms
                .is_some_and(|value| !safe_timestamp(value))
        {
            return Err("invalid supervision timestamp");
        }
        if self.next_retry_at_ms.is_some() && self.state != RuntimeSupervisionState::Backoff {
            return Err("supervision retry deadline requires backoff");
        }
        Ok(())
    }
}

impl TryFrom<RuntimeSupervisionReportWire> for RuntimeSupervisionReport {
    type Error = &'static str;

    fn try_from(wire: RuntimeSupervisionReportWire) -> Result<Self, Self::Error> {
        let report = Self {
            revision: wire.revision,
            state: wire.state,
            restart_attempts: wire.restart_attempts,
            attempt_limit: wire.attempt_limit,
            updated_at_ms: wire.updated_at_ms,
            next_retry_at_ms: wire.next_retry_at_ms,
            reason: wire.reason,
        };
        report.validate()?;
        Ok(report)
    }
}

impl Serialize for RuntimeSupervisionReport {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        RuntimeSupervisionReportWire {
            revision: self.revision,
            state: self.state,
            restart_attempts: self.restart_attempts,
            attempt_limit: self.attempt_limit,
            updated_at_ms: self.updated_at_ms,
            next_retry_at_ms: self.next_retry_at_ms,
            reason: self.reason,
        }
        .serialize(serializer)
    }
}

/// Runtime summary for the current process/session representing a durable agent.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentRuntimeSummary {
    /// The disposable runtime id. In the first pass this is the Nexus `SessionId`.
    pub runtime_id: SessionId,
    pub agent_id: AgentId,
    pub harness: HarnessId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    pub presence: Presence,
    pub active: bool,
    #[typeshare(serialized_as = "number")]
    pub started_at: i64,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<i64>,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_heartbeat: Option<i64>,
    /// Independent native model evidence, absent until a model observer publishes a report.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_report: Option<RuntimeModelReport>,
    /// Independent daemon supervision evidence; absent on unreported/unmanaged runtimes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervision_report: Option<RuntimeSupervisionReport>,
    /// Live subagents and worker processes attributed to this active runtime.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<RuntimeSubagentSummary>,
    /// Whether a foreground turn is currently running on this runtime (T-1184).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_active: Option<bool>,
    /// Number of live non-subagent background processes/tasks running on this runtime (T-1184).
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_tasks: Option<u32>,
    /// Observed live harness account login handle for this active runtime (T-1927).
    /// Populated strictly from live login observation (never falls back to bound accountRef or
    /// expectedHandle); absent/null when unknown, stale, or stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_login_handle: Option<String>,
    /// Readable sign-in name for humans when the running session's login is proven (real email,
    /// readable account label, or "This computer's login"); absent/null when uncertain, stale,
    /// or stopped. Never contains `"unknown-login"` or raw account IDs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_login_name: Option<String>,
}

/// List runtimes for one durable agent.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentRuntimeListRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_stopped: Option<bool>,
}

/// Runtime list response.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentRuntimeListResponse {
    pub agent_id: AgentId,
    pub runtimes: Vec<AgentRuntimeSummary>,
}
