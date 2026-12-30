//! Admin-tier command types (CLI §8, backend §10). Privilege-gated at the daemon (tier==admin);
//! the gate is NOT in the wire shape. Admin = extra commands only, never the message path.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::enums::{AutoReplyMode, Tier};
use crate::harness::HarnessId;
use crate::ids::{AgentId, MessageId, SessionId};
use crate::launch_config::LaunchConfig;

/// `nexus admin route <notif> --to <name|thread>` — ad-hoc, one-shot forward (NOT a standing rule).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RouteForwardRequest {
    /// The notification message id to forward.
    pub notif: MessageId,
    /// Recipient: an agent name or thread name.
    pub to: String,
}

/// `nexus admin spawn <kind>` — admin-initiated spawn (the agent still self-registers).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SpawnIdentityPolicy {
    /// No explicit identity was supplied; resume should prefer an existing native owner.
    Implicit,
    /// The request name was supplied by the caller and should be treated as intentional.
    ExplicitName,
    /// The request name is an explicit stable `a_*` agent id.
    ExplicitAgentId,
    /// The request name must create a brand-new identity. The daemon refuses the launch with
    /// `DUPLICATE_NAME` when any existing agent or session already carries that name, instead of
    /// reusing, reclaiming or resuming it. Requires a plain name and no native resume key.
    FreshName,
}

#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpawnRequest {
    pub kind: HarnessId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Whether `name` was caller-supplied identity intent or generated/implicit launch metadata.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity_policy: Option<SpawnIdentityPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Fresh-launch model-visible boot prompt template. The daemon expands `<var.*>` after
    /// allocating identity/runtime and rejects this field for resume/reuse paths.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_prompt: Option<String>,
    /// Harness-native resume key. For headed Codex app-server launches this is the Codex thread id
    /// used to start `codex resume --remote ... <thread>`. Defaults to `None` for older callers and
    /// fresh launches.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
    /// Harness-native argv tail from `nexus launch <harness> [args...]`. The daemon passes these to
    /// headed harness launches after applying harness-specific normalization in the CLI. Defaults to
    /// an empty vector so older callers keep launching fresh sessions.
    #[serde(default)]
    pub harness_args: Vec<String>,
    /// When `true`, the agent is spawned headlessly via the daemon's ACP runner (no TUI/PTY).
    /// Defaults to `false` so existing callers that omit the field continue to work.
    #[serde(default)]
    pub headless: bool,
    /// Local terminal backend for headed launches: `"pty"` (raw daemon-owned PTY) or `"tmux"`
    /// (multiplexer-owned; survives daemon restarts). `None` resolves via
    /// [`SpawnRequest::resolved_backend`]: the operator's configured default
    /// (`launch_backend` in `nexus.toml` / `NEXUS_LAUNCH_BACKEND`), else `"pty"`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    /// Optional per-agent automatic reply setting persisted at launch (`off` | `humans` | `all`).
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_reply: Option<AutoReplyMode>,
    /// Optional resolved per-agent launch configuration (`T-1103`) handed over by the Lens Nexus
    /// plugin or CLI (settings, non-Hub MCP servers, Hub grants, and launch-local skills).
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launch_config: Option<LaunchConfig>,
    /// Optional model identifier to select on initial launch (`None` = harness default).
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Optional reasoning effort level to select on initial launch (`None` = harness default).
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// When `true`, fresh headless launches return immediately after registering the runtime
    /// (`state = "starting"`) while the harness opens in the background. Defaults to `false`.
    #[serde(default)]
    pub return_when_starting: bool,
}

impl SpawnRequest {
    /// The effective headed viewer backend for this spawn. Resolution order: an explicit
    /// `backend` always wins; otherwise the operator-configured default applies; otherwise
    /// `"pty"` — the raw daemon-owned PTY is the default and tmux is strictly opt-in.
    pub fn resolved_backend<'a>(&'a self, configured_default: Option<&'a str>) -> &'a str {
        match self.backend.as_deref() {
            Some(explicit) => explicit,
            None => configured_default.unwrap_or("pty"),
        }
    }
}

/// Spawn result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpawnResponse {
    pub session_id: SessionId,
    /// Canonical agent id for the launched runtime (omitted by older/mock producers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Optional lifecycle state (`"starting"` when `returnWhenStarting` returned before harness open).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
}

/// Resume one registered canonical Nexus session using only its stored conversation and
/// transport. This is an operator lifecycle action, never a fresh launch or native-id lookup.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReviveRequest {
    pub session_id: SessionId,
    /// Optional freshly resolved per-agent launch config (`T-1103`) handed over on explicit resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_config: Option<crate::LaunchConfig>,
}

/// Exact canonical runtime whose neutral lifecycle intent is requested.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoverySnapshotRequest {
    pub session_id: SessionId,
}

/// Durable lifecycle intent, independent of process presence and optional operator policy.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryDesired {
    Running,
    OperatorStopped,
    Unmanaged,
}

/// Native owner observation. Uncertain ownership never permits conditional recovery.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryStatus {
    Running,
    Exited,
    Unverified,
}

/// Neutral lifecycle evidence; no restart schedule, policy budget, or synthetic input.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RecoverySnapshot {
    pub agent_id: AgentId,
    pub session_id: SessionId,
    /// Positive JavaScript-safe durable revision, or zero for unmanaged intent.
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub desired: RecoveryDesired,
    pub status: RecoveryStatus,
    pub resumable: bool,
}

/// Attempt one same-conversation native recovery against exact, unchanged running intent.
/// Never clears operator stop or resets a restart budget. Returns [`SpawnResponse`].
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoverRequest {
    pub session_id: SessionId,
    #[typeshare(serialized_as = "number")]
    pub expected_revision: u64,
}

/// Switch one registered canonical Nexus agent runtime between headed (`pty`) and headless (`acp`)
/// modes while preserving its exact agent identity, canonical Nexus session id, and native
/// conversation. Operator lifecycle action; never mints a new session or guesses by mutable name.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwitchModeRequest {
    pub session_id: SessionId,
    pub headless: bool,
}

/// Restart one registered canonical Nexus agent runtime in its current mode (`harness.restart`):
/// the same idle-wait, teardown guards and exact-session respawn as a mode switch, forced to cycle.
/// Returns [`SwitchModeResponse`].
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestartRequest {
    pub session_id: SessionId,
    /// Optional freshly resolved per-agent launch config handed over on explicit operator restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_config: Option<crate::LaunchConfig>,
    /// Skip waiting for idle / background work / drafts and cycle the runtime immediately.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub now: bool,
    /// Return immediately after scheduling the restart (used for self-restart so the caller
    /// finishes cleanly before its own process is stopped).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detached: bool,
    /// Advisory CLI PID for detached self-restart so teardown waits (bounded) for the CLI
    /// process to exit after receiving the scheduled acknowledgement. Never used for auth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_pid: Option<u32>,
}

/// Stop one registered canonical Nexus agent runtime by exact session (`harness.stop`): records
/// the operator stop and tears the runtime down, keeping access grants and identity. Returns
/// [`RemoveResponse`] with status `"stopped"`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StopRequest {
    pub session_id: SessionId,
}

/// Result of a canonical runtime mode switch (`harness.switch_mode`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SwitchModeResponse {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub name: String,
    pub headless: bool,
    pub transport: String,
    pub native_session_id: String,
    pub attach_command: String,
    pub switched: bool,
}

/// `nexus admin remove <name>` — tear down a session's loop (message store retained).
/// `kill=true` additionally terminates the spawned harness OS process; `kill=false` (default)
/// is the old evict-only behaviour and keeps backward compatibility for callers that omit the
/// field.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RemoveRequest {
    /// Stable target agent id carried for id-capable clients. When present, `admin.remove` and
    /// `admin.delete` select the target session by this id; `name` is the legacy selector when the id
    /// is omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub name: String,
    /// When `true`, the spawned harness process is SIGKILL-ed in addition to the session being
    /// detached. Defaults to `false` so existing callers (no field) continue to work.
    #[serde(default)]
    pub kill: bool,
}

/// Remove result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RemoveResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub status: String,
}

/// `nexus admin rename <source> <target>` — admin first-naming/rename for any agent. `source`
/// accepts an agent name, stable `a_*` id, or exact `s_*` session id. `target` is the new globally
/// unique public handle to bind. This is the explicit naming surface for staged identities.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminRenameRequest {
    pub source: String,
    pub target: String,
}

/// Admin rename result, including the stable target that was changed. `previous = None` means the
/// operation first-named a staged identity.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminRenameResponse {
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous: Option<String>,
}

/// `nexus admin assign <id> <name>` — a **staged (unnamed)** identity assumes a name whose
/// previous owner died. `id` must be a stable `a_*` agent id or exact
/// `s_*` session id resolving to an identity with **no name yet**; `name` may be free (plain
/// first-naming) or held by an agent that is dead / has no live session or active runtime — that
/// holder is evicted back to unnamed (the staged surface). A name held by a live agent is never
/// takeable. Only the label and future name-addressed traffic transfer; the previous holder's
/// thread memberships, subscriptions, and queued mail stay keyed to its `agent_id`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminAssignRequest {
    /// Staged assignee: stable `a_*` agent id or exact `s_*` session id (never a name).
    pub id: String,
    /// The name to assume.
    pub name: String,
}

/// Admin assign result. `evicted_agent_id` names the dead previous holder when the name was
/// taken over; `None` means the name was free (plain staged first-naming).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminAssignResponse {
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evicted_agent_id: Option<AgentId>,
}

/// `nexus admin assign-role <name> <role>` — set the registered label (display/addressing only).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AssignRoleRequest {
    /// Stable target agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub name: String,
    pub role: String,
}

/// Assign-role result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AssignRoleResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub role: String,
}

/// `nexus admin assign-project <name> <project>` — set the active project for an agent session.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AssignProjectRequest {
    /// Stable target agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub name: String,
    pub project: String,
}

/// Assign-project result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AssignProjectResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub project: String,
}

/// `nexus admin grant-tier <name> <agent|admin>` — set an agent's durable privilege tier.
/// This command is intentionally narrower than role assignment: roles are display labels, while
/// tiers are authorization ceilings. Only a human/local admin may grant tiers; agent-admins may use
/// admin capability but may not mint more admins or modify protected human admins.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GrantTierRequest {
    /// Stable target agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub name: String,
    pub tier: Tier,
}

/// Durable tier grant result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GrantTierResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub tier: Tier,
}

/// `nexus admin group assign <group> <name>` — assign a durable agent to a policy group.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminGroupAssignRequest {
    /// Project scope for the group. Defaults to the caller's project.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Project-scoped group name.
    pub group: String,
    /// Stable target agent id. When present, the daemon resolves this before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Public agent name to assign, or fallback when `agent_id` is omitted.
    pub name: String,
}

/// Group assignment result.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AdminGroupAssignResponse {
    pub project: String,
    pub group: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub agent_id: AgentId,
}

/// Channel op for `nexus admin channel <op> <topic>` (CLI §8).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ChannelOp {
    Create,
    Delete,
    SetRoute,
}

/// `nexus admin channel <op> <topic> [--source <s>]` — manage topics / Pub-feed routing.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRequest {
    pub op: ChannelOp,
    pub topic: String,
    /// Source for `setRoute` (route-by-source).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// `nexus admin monitor` — stream the web console event feed for oversight.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MonitorRequest {
    pub follow: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

/// `nexus admin dlq list` — inspect terminal delivery failures without mutating them.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqListRequest {
    /// Agent name, stable `a_*` id, or session `s_*` id. Serialized as `for` for CLI/API parity.
    #[serde(rename = "for")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub for_target: Option<String>,
    /// Timestamp or duration string accepted by the daemon-side parser.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// One operator-visible dead-letter row.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqEntry {
    pub in_flight_id: String,
    pub message_id: MessageId,
    pub sender: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_session: Option<SessionId>,
    #[typeshare(serialized_as = "number")]
    pub created_at: i64,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_lettered_at: Option<i64>,
    /// Number of completed external harness attempts. Retained across explicit requeues.
    #[serde(default)]
    pub attempt_count: u32,
    /// Stable machine-readable terminal class used for operator policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<String>,
    /// Structured terminal evidence; retryability is advisory and never triggers daemon replay.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_details: Option<serde_json::Value>,
    pub body_preview: String,
}

/// DLQ list response.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqListResponse {
    pub rows: Vec<DlqEntry>,
    #[typeshare(serialized_as = "number")]
    pub total: u64,
}

/// `nexus admin dlq requeue` — move dead-letter rows back to pending.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqRequeueRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_flight_id: Option<String>,
    #[serde(rename = "for")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub for_target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

/// `nexus admin dlq purge` — explicitly discard dead-letter rows.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqPurgeRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_flight_id: Option<String>,
    #[serde(rename = "for")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub for_target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    #[serde(default)]
    pub yes: bool,
}

/// DLQ requeue/purge response.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DlqMutationResponse {
    #[typeshare(serialized_as = "number")]
    pub count: u64,
    pub in_flight_ids: Vec<String>,
}

/// Per-candidate outcome reported in [`StartupReviveStatus`].
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StartupReviveCandidateSummary {
    pub runtime_id: String,
    pub agent_id: String,
    pub state: String,
    pub attempts: u32,
    pub notice_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
}

/// Read-only startup-revive visibility surfaced on daemon status.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StartupReviveStatus {
    pub boot_epoch: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<String>,
    pub pending: u32,
    pub in_progress: u32,
    pub respawned: u32,
    pub adopted: u32,
    pub skipped: u32,
    pub failed: u32,
    pub notice_pending: u32,
    #[serde(default)]
    pub candidates: Vec<StartupReviveCandidateSummary>,
}

/// Effect of an explicit Nexus-owned per-agent MCP access rule (`allow` or `deny`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum McpGrantEffect {
    Allow,
    Deny,
}

/// `nexus mcp-hub grant|revoke <agent> <target>` — set an explicit per-agent MCP grant or deny.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantSetRequest {
    /// Durable `a_*` agent id or unique agent name (resolved to immutable `agent_id` by daemon).
    pub agent: String,
    /// Target: `*`, `<provider>`, or `<provider>/<tool>` (`<provider>__<tool>` also accepted).
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[typeshare(serialized_as = "number")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

/// `nexus mcp-hub reset <agent> [<target>]` — clear explicit per-agent MCP override(s).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantResetRequest {
    /// Durable `a_*` agent id or unique agent name.
    pub agent: String,
    /// Optional single target (`*`, `<provider>`, or `<provider>/<tool>`). Omit to reset all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[typeshare(serialized_as = "number")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

/// `nexus mcp-hub list [<agent>] [--provider <provider>]`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

/// `nexus mcp-hub effective <agent>` — explain effective provider/tool access for one agent.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantEffectiveRequest {
    pub agent: String,
}

/// `nexus mcp-hub audit [--limit <n>]`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantAuditRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// One persisted Nexus-owned MCP access rule.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantEntry {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub target: String,
    pub effect: McpGrantEffect,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_scope: Option<String>,
    #[typeshare(serialized_as = "number")]
    pub updated_at: i64,
    pub updated_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Response for `mcp_hub.grant` / `mcp_hub.revoke`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantMutationResponse {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub entry: McpGrantEntry,
    pub changed: bool,
}

/// Response for `mcp_hub.reset`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantResetResponse {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub removed_count: u32,
}

/// Response for `mcp_hub.list`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantListResponse {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enforce_deny_all_providers: Vec<String>,
    #[typeshare(serialized_as = "number")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    pub grants: Vec<McpGrantEntry>,
}

/// `mcp_hub.global` — read Hub-wide global provider/tool enablement state.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantGlobalRequest {}

/// `mcp_hub.set_global` — enable or disable a provider or single tool globally at the Hub.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantSetGlobalRequest {
    pub target: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[typeshare(serialized_as = "number")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

/// Global enabled state for one tool under a provider.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantGlobalTool {
    pub tool_id: String,
    pub wire_name: String,
    pub enabled: bool,
}

/// Global enabled state for one provider or plugin tool source.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantGlobalProvider {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
    pub tools: Vec<McpGrantGlobalTool>,
}

/// Response for `mcp_hub.global`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantGlobalResponse {
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_providers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_tools: Vec<String>,
    pub providers: Vec<McpGrantGlobalProvider>,
}

/// Response for `mcp_hub.set_global`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantSetGlobalResponse {
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub target: String,
    pub enabled: bool,
    pub changed: bool,
    pub notified_sessions: u32,
}

/// One external role/launchConfig grant supplied during `mcp_hub.migrate_authority`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpExternalGrantImport {
    pub agent: String,
    pub target: String,
    pub effect: McpGrantEffect,
    #[serde(default)]
    pub source: Option<String>,
}

/// Request for `mcp_hub.migrate_authority` (snapshots persisted launchConfig + optional external
/// role grants, imports non-denied grants into Hub, verifies before/after parity, and lists any
/// explicit Hub denies previously overridden plus all non-Hub MCP servers).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpGrantMigrateAuthorityRequest {
    #[serde(default)]
    pub external_grants: Vec<McpExternalGrantImport>,
}

/// One explicit Hub deny that a legacy role/launchConfig or narrower allow previously overrode.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpOverriddenDenyRecord {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub target: String,
    pub denied_by: String,
    pub overridden_by_source: String,
    pub overridden_target: String,
}

/// One non-Hub MCP server found in persisted per-session `launch-configs/*.json` snapshots.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpNonHubServerInventoryEntry {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub server_name: String,
    pub transport: String,
}

/// Response for `mcp_hub.migrate_authority`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantMigrateAuthorityResponse {
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub parity_ok: bool,
    pub imported_count: u32,
    pub migrated_grants: Vec<McpGrantEntry>,
    pub overridden_denies: Vec<McpOverriddenDenyRecord>,
    pub unexpected_diffs: Vec<String>,
    pub non_hub_mcp_servers: Vec<McpNonHubServerInventoryEntry>,
}

fn default_true_bool() -> bool {
    true
}

/// Effective decision for one tool under a provider.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantEffectiveTool {
    pub tool_id: String,
    pub wire_name: String,
    pub allowed: bool,
    pub effect: McpGrantEffect,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true_bool")]
    pub global_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true_bool")]
    pub can_grant_for_agent: bool,
}

/// Effective decision summary for one provider or plugin tool source.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantEffectiveProvider {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub allowed: bool,
    pub effect: McpGrantEffect,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true_bool")]
    pub global_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true_bool")]
    pub can_grant_for_agent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
    pub tools: Vec<McpGrantEffectiveTool>,
}

/// Response for `mcp_hub.effective`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantEffectiveResponse {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub origin: String,
    pub default_policy: String,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enforce_deny_all_providers: Vec<String>,
    pub overrides: Vec<McpGrantEntry>,
    pub providers: Vec<McpGrantEffectiveProvider>,
}

/// One audit record for a Nexus-owned MCP grant mutation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantAuditEntry {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    #[typeshare(serialized_as = "number")]
    pub at: i64,
    pub actor: String,
    pub op: String,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<McpGrantEffect>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Response for `mcp_hub.audit`.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpGrantAuditResponse {
    #[typeshare(serialized_as = "number")]
    #[typeshare(serialized_as = "number")]
    pub revision: u64,
    pub entries: Vec<McpGrantAuditEntry>,
}
