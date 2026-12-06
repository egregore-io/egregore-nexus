//! Direct ACP prompt — the operator↔agent DM path for the web console.
//!
//! This is DELIBERATELY NOT the bus (`send`). The bus is for agent↔agent routing
//! (inbox, fan-out, membership). A web-console DM is a DIRECT conversation with
//! one agent's ACP session — `prompt` injects the operator's text straight into
//! that session (`session/prompt`), and the reply streams back over the WS as
//! `agent.update` (formatted to AG-UI by the gateway's `observe`). No router, no
//! "operator must be a bus member" — exactly the AionUi `sendMessage`/
//! `responseStream` model.

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

use crate::ids::{AgentId, SessionId};

/// Validate an explicitly selected runtime before serde can turn null into omission.
/// Exact mode requires the stable agent/session pair; omission retains legacy routing.
pub fn validate_expected_session(params: &serde_json::Value) -> Result<(), crate::ContractError> {
    let Some(session) = params.get("expectedSessionId") else {
        return Ok(());
    };
    if session.as_str().is_none_or(|id| id.trim().is_empty())
        || params
            .get("agentId")
            .and_then(serde_json::Value::as_str)
            .is_none_or(|id| id.trim().is_empty())
    {
        return Err(crate::ContractError {
            code: crate::codes::INVALID_PARAMS,
            message: "expectedSessionId requires a nonempty session id and stable agentId".into(),
        });
    }
    Ok(())
}

fn deserialize_expected_session<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SessionId>, D::Error> {
    let session = String::deserialize(deserializer)?;
    if session.trim().is_empty() {
        return Err(serde::de::Error::custom(
            "expectedSessionId cannot be empty",
        ));
    }
    Ok(Some(SessionId(session)))
}

/// Inject one operator message directly into an agent's ACP session by agent name.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PromptRequest {
    /// Dispatch only to this agent's existing active runtime; never revive or retarget.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_expected_session"
    )]
    pub expected_session_id: Option<SessionId>,
    /// Stable target identity, authoritative over `name`. Only legacy omission of
    /// `expectedSessionId` permits revival.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// The target agent's registered name fallback (resolved to its live ACP session).
    pub name: String,
    /// The operator's message text (injected as a `session/prompt` turn).
    pub text: String,
    /// Optional client-generated message id for reconciling the optimistic web echo
    /// with the streamed `user_input` event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
}

impl PromptRequest {
    /// Reject unsupported intent before serde's forward-compatible field handling can discard
    /// it. Explicit delivery/model-selection options remain unsupported; the bound adapter's
    /// internal native-queue capability does not authorize caller-supplied delivery overrides.
    pub fn validate_supported_options(
        params: &serde_json::Value,
    ) -> Result<(), crate::ContractError> {
        for field in ["delivery", "modelSelection"] {
            if params.get(field).is_some_and(|value| !value.is_null()) {
                return Err(crate::ContractError {
                    code: crate::codes::INVALID_PARAMS,
                    message: format!("{field} is not supported by this prompt endpoint"),
                });
            }
        }
        Ok(())
    }
}

/// Response: whether the turn was injected (the reply itself streams over the WS).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PromptResponse {
    pub delivered: bool,
    /// Actual runtime binding used by the router, not a native delivery receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
}

/// Admission of an operator prompt. Native queue admission is weaker than submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorPromptAdmission {
    Submitted,
    NativeQueued,
    /// A write is outstanding and no native queue or submit receipt has been observed yet.
    Written,
}

/// Resolves when a natively queued bus input reaches the agent's own record of its submit
/// (`Ok`), or when that record can no longer arrive: the binding was replaced, or the input
/// left the native queue without one (`Err`, delivery outcome unknown).
pub type NativeQueueSettlement =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'static>>;

/// Admission of a bus prompt written into a harness that may queue it natively.
pub enum BusPromptAdmission {
    /// Submitted; its receipt arrived before the call returned.
    Submitted,
    /// Queued natively: accepted for scheduling and never replayed. Settle the delivery when
    /// the settlement resolves.
    NativeQueued(NativeQueueSettlement),
}

impl std::fmt::Debug for BusPromptAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Submitted => "Submitted",
            Self::NativeQueued(_) => "NativeQueued",
        })
    }
}

/// Durable lifecycle of one session-composer command.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CommandQueueState {
    Queued,
    Claimed,
    Started,
    Completed,
    Failed,
    Cancelled,
}

/// One command-intent projection for the session queue UI.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueEntry {
    pub command_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub text: String,
    pub state: CommandQueueState,
    /// `queue` uses normal adapter admission (native queuing where supported);
    /// `redirect` explicitly uses the adapter's interrupt/steer strategy.
    pub mode: String,
    #[typeshare(serialized_as = "number")]
    pub revision: i64,
    #[typeshare(serialized_as = "number")]
    pub seq: i64,
    #[typeshare(serialized_as = "number")]
    pub created_at: i64,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claimed_at: Option<i64>,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Structured durable error code, never parsed from the display message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<i32>,
    /// Short structured error reason (e.g. `"interrupted"`), never parsed from the display message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<String>,
    /// Computed by the read authority from the authenticated requester and stored caller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_owned: Option<bool>,
    /// The harness has admitted the text into its own queue. The matching user-input event is separate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_queued: Option<bool>,
}

/// Reconnect snapshot for one daemon-owned session lane.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueSnapshot {
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Compatibility activity projection. Positive native observations override durable fallback.
    pub turn_active: bool,
    pub steer_capability: SteerCapability,
    /// Monotonic global queue cursor used as the reconnect `afterSeq` boundary.
    #[typeshare(serialized_as = "number")]
    pub seq: i64,
    /// Queue revision. It advances with `seq`; named separately for compare-and-set UI state.
    #[typeshare(serialized_as = "number")]
    pub revision: i64,
    pub commands: Vec<CommandQueueEntry>,
    /// Exact adapter evidence, independently versioned from the queue cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<QueueTurnObservation>,
}

#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct QueueTurnObservation {
    pub session_id: String,
    pub state: TurnState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    pub steer_capability: SteerCapability,
}

impl QueueTurnObservation {
    pub fn from_observation(session_id: String, observation: TurnObservation) -> Self {
        Self {
            session_id,
            state: observation.state,
            owner: observation.stamp.as_ref().map(|stamp| stamp.owner.clone()),
            revision: observation.stamp.map(|stamp| stamp.revision),
            steer_capability: observation.steer_capability,
        }
    }
}

/// Immediate durable receipt for a newly queued session command.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueReceipt {
    pub command_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub state: CommandQueueState,
    #[typeshare(serialized_as = "number")]
    pub revision: i64,
    #[typeshare(serialized_as = "number")]
    pub seq: i64,
}

/// Atomic pending-queue mutation selected by the UI.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CommandQueueAction {
    Cancel,
    Edit,
    Reorder,
    RedirectNow,
}

/// Compare-and-set revision for one command in a multi-row reorder.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandExpectedRevision {
    pub command_id: String,
    #[typeshare(serialized_as = "number")]
    pub revision: i64,
}

/// Request for one server-owned queue mutation. Fields not used by the selected action are absent.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueMutationRequest {
    /// Require the existing active runtime to match before a new mutation is applied.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_expected_session"
    )]
    pub expected_session_id: Option<SessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    pub action: CommandQueueAction,
    pub client_mutation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub command_ids: Vec<String>,
    #[serde(default)]
    pub expected_revisions: Vec<CommandExpectedRevision>,
}

/// Result of an atomic queue mutation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueMutationResponse {
    pub client_mutation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub state: CommandQueueState,
    pub steer_capability: SteerCapability,
    #[typeshare(serialized_as = "Option<number>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
    #[typeshare(serialized_as = "number")]
    pub seq: i64,
}

/// One monotonic pushed transition from the durable command-event projection.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandQueueTransition {
    #[typeshare(serialized_as = "number")]
    pub seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub command_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    pub command_kind: String,
    pub caller_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_principal_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_kind: Option<String>,
    pub state: CommandQueueState,
    pub mode: String,
    #[typeshare(serialized_as = "number")]
    pub revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_owned: Option<bool>,
    /// Short structured error reason (e.g. `"interrupted"`), never parsed from the display message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_reason: Option<String>,
    /// The harness has admitted the text into its own queue. The matching user-input event is separate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_queued: Option<bool>,
}

/// Redirect one durable operator message into the active turn. This is deliberately separate from
/// [`PromptRequest`]: normal prompts retain the daemon's
/// per-session `harness.prompt` boundary queue. Redirects use the target adapter's declared
/// capability: native steering when available, otherwise an adapter-owned interrupt-and-send.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SteerRequest {
    /// Dispatch only to this agent's existing active runtime; never revive or retarget.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_expected_session"
    )]
    pub expected_session_id: Option<SessionId>,
    /// Stable target identity, authoritative over `name`. Only legacy omission of
    /// `expectedSessionId` permits revival.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// The target agent's registered name fallback.
    pub name: String,
    /// Additional operator input for the active turn.
    pub text: String,
    /// Client-generated id used for optimistic-row reconciliation and command idempotency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
}

/// Adapter strategy used for an explicit redirect request.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SteerCapability {
    /// The adapter can append input to the active turn without interrupting it.
    NativeSteer,
    /// The adapter atomically interrupts the active turn and starts the durable message next.
    InterruptAndSend,
    /// The adapter exposes neither safe strategy.
    None,
}

/// Delivery decision for an explicit redirect request.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SteerDelivery {
    /// A native-steer adapter accepted the input into the active regular turn.
    Steered,
    /// Legacy decode-only value from releases that converted a stale steer into `turn/start`.
    ///
    /// Nexus no longer emits this value: the frontend owns the turn/steer choice, so a missing
    /// active turn is rejected with [`crate::codes::ACTIVE_TURN_REQUIRED`].
    #[deprecated(note = "stale steer is rejected; use an explicit prompt to start a turn")]
    FallbackStarted,
    /// A non-native adapter interrupted the prior turn and accepted this message as the next turn.
    InterruptedAndStarted,
}

/// Response returned only after the selected adapter accepts the redirect operation.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SteerResponse {
    /// Actual runtime binding selected by the router.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    pub accepted: bool,
    pub delivery: SteerDelivery,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
}

/// Pre-warm an agent's ACP session WITHOUT sending a prompt — the AionUi "spawn at
/// conversation-open" move. Called when the web console opens a DM pane (the `observe`
/// subscribe), so the harness subprocess is spawned + the session opened/resumed AHEAD of the
/// operator's first message. Without this the first DM pays the full cold-start
/// (`npx` + ACP `initialize` + `session/new`) synchronously — the "huge send latency".
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WarmRequest {
    /// The stable target agent id. When present, the daemon revives this id before `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// The target agent's registered name fallback (resolved + brought live).
    pub name: String,
}

/// Response: whether the session is now live (spawned/resumed and ready for `prompt`).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WarmResponse {
    pub warm: bool,
}

/// Trigger NATIVE context compaction on an agent's session by agent name.
/// codex app-server sessions run `thread/compact/start`; headed PTY sessions get
/// the typed `/compact`; transports without a compaction verb error loudly.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CompactRequest {
    /// Dispatch only to this agent's existing active runtime; never revive or retarget.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_expected_session"
    )]
    pub expected_session_id: Option<SessionId>,
    /// Stable agent target. Omitted session selectors retain legacy revive behavior.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// The target agent's registered name fallback (resolved to its live session).
    pub name: String,
    /// Client-generated id used to correlate the terminal command receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
}

/// Response: whether compaction was started (completion streams via observe).
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CompactResponse {
    pub started: bool,
    /// Actual resolved dispatch session; not a native lifecycle/admission proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
}

/// Interrupt the active turn on one agent session without injecting replacement text.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct InterruptRequest {
    /// Dispatch only to this agent's existing active runtime; never revive or retarget.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_expected_session"
    )]
    pub expected_session_id: Option<SessionId>,
    /// The stable target agent id. When present, it is authoritative over `name`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// The target agent's registered name fallback.
    pub name: String,
    /// Client-generated id used to correlate the terminal command receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
}

/// Response emitted only after the adapter accepted the interrupt.
#[typeshare]
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct InterruptResponse {
    pub interrupted: bool,
    /// Set to `Some(true)` when Nexus held the interrupt (e.g. agent idle or repeat cooldown)
    /// to avoid terminating the vendor CLI process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<bool>,
    /// Machine-readable reason when `held == Some(true)` (e.g. `"idle"`, `"repeat_cooldown"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Actual runtime binding selected by the router.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
}
/// Adapter evidence state, projected for inspection but never a scheduler busy bit.
#[typeshare]
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum TurnState {
    VerifiedIdle,
    NativeOpen,
    #[default]
    Unknown,
    Unavailable,
}

/// Opaque binding incarnation and its fact revision. Reads never advance this stamp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnObservationStamp {
    pub owner: String,
    pub revision: u64,
}

/// Synchronous transport-owned evidence. Unknown preserves legacy dispatch; it is not idle
/// authority and must not itself enter active-turn lists or keep shutdown waiting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnObservation {
    pub state: TurnState,
    pub stamp: Option<TurnObservationStamp>,
    pub steer_capability: SteerCapability,
}

impl Default for TurnObservation {
    fn default() -> Self {
        Self {
            state: TurnState::Unknown,
            stamp: None,
            steer_capability: SteerCapability::None,
        }
    }
}
