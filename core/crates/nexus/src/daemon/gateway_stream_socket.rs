//! Daemon-owned stream push socket for the packaged gateway.
//!
//! The socket is local-only and carries live `agent.update` frames after they have been appended
//! to `mem.stream_events`, plus ephemeral developer-event frames that are already authorized by
//! session subscription. The gateway still uses the stream store/materialized projection as the
//! authoritative reconnect path for conversation state; developer events are bounded to the
//! daemon boot epoch and never become durable rows.
//! An explicitly negotiated optional agent hook instead receives original parent observations
//! admitted before volatile append. This private single-owner lane has no replay or ACK.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus_common::{now, NexusError};
use nexus_common::{GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode};

type Result<T> = std::result::Result<T, NexusError>;
use nexus_contracts::{
    AgentUpdateKind, DeveloperEventEnvelope, GatewayHookCapabilities, GatewayHookEvaluation,
    GatewayProjectionAck, GatewayProjectionEvent, HookEvaluationFailure, HookEvaluationResponse,
    SessionId,
};
use nexus_transcript::ToolCallObservation;

use crate::daemon::gateway_agent_hook::{AgentHookEvent, GatewayAgentHook};
use crate::daemon::gateway_projection_backlog::{
    AppendProjection, GatewayProjectionBacklog, GatewayProjectionBacklogError,
    GatewayProjectionBacklogStats, GatewayProjectionGap, GatewayProjectionModeTransition,
};
use crate::daemon::services::tool_call_events::ToolCallEventService;
use nexus_store::{repos::StreamEvents, Store};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use uuid::Uuid;

const PROTOCOL_VERSION: u32 = 1;
const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
const ENDPOINT_MANIFEST: &str = "gateway-stream-endpoint.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayStreamLane {
    Agent,
    Raw,
    DeveloperEvent,
    /// Live-only turn observation wake; has no durable cursor or catch-up history.
    TurnObservation,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayStreamSubscription {
    pub lane: GatewayStreamLane,
    pub session_id: String,
    pub after_id: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "camelCase")]
pub enum GatewayStreamClientFrame {
    #[serde(rename = "hello", rename_all = "camelCase")]
    Hello {
        version: u32,
        token: String,
        subscriptions: Vec<GatewayStreamSubscription>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hooks: Option<GatewayHookCapabilities>,
    },
    #[serde(rename = "subscribe", rename_all = "camelCase")]
    Subscribe {
        lane: GatewayStreamLane,
        session_id: String,
        after_id: i64,
    },
    #[serde(rename = "unsubscribe", rename_all = "camelCase")]
    Unsubscribe {
        lane: GatewayStreamLane,
        session_id: String,
    },
    #[serde(rename = "ping", rename_all = "camelCase")]
    Ping { id: Option<String> },
    /// Durable Gateway watermark after a projection transaction commits.
    #[serde(rename = "projection.ack", rename_all = "camelCase")]
    ProjectionAck { ack: GatewayProjectionAck },
    #[serde(rename = "hook.result", rename_all = "camelCase")]
    HookResult {
        correlation_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<HookEvaluationResponse>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<HookEvaluationFailure>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "camelCase")]
pub enum GatewayStreamFrame {
    #[serde(rename = "ready", rename_all = "camelCase")]
    Ready {
        version: u32,
        daemon_boot_id: String,
        resume: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        catchup_boundary: bool,
        /// Optional capability: older daemons must never receive this unknown lane.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        turn_observation: bool,
        /// Optional capability: daemon pushes `queue.changed` frames on command queue transitions
        /// so Gateway `CommandQueueHub` wakes on push events instead of polling `eventsAfter`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        queue_events: bool,
        /// Optional negotiated log verbosity synced on connect/reconnect when `hello` includes
        /// `"logSettings": true`. Omitted for legacy readers to preserve exact frame shape.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        log_mode: Option<String>,
    },
    #[serde(rename = "agent.update", rename_all = "camelCase")]
    AgentUpdate {
        session_id: String,
        stream_event_id: i64,
        kind: AgentUpdateKind,
        data: Value,
    },
    /// A source-owned terminal fact for immediate current-state reconciliation. Never replayed.
    #[serde(rename = "turn.observation", rename_all = "camelCase")]
    TurnObservation {
        session_id: String,
        observation: nexus_contracts::prompt::QueueTurnObservation,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_id: Option<String>,
    },
    /// Live TUI native queue tray, Nexus overflow queue, and send-now snapshot (T-1095/T-1120).
    #[serde(rename = "queue.state", rename_all = "camelCase")]
    NativeQueueState {
        session_id: String,
        native_queue: nexus_contracts::NativeQueueState,
    },
    /// Best-effort live ACP/model state push when model catalog or switch state changes (T-1161).
    #[serde(rename = "session.model_state", rename_all = "camelCase")]
    SessionModelState {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        state: Value,
    },
    /// Push wake emitted whenever `command_intent_events` advances. Carries only the monotonic
    /// global sequence number (zero payloads/secrets) so each Gateway auth group reads under its
    /// own authorization instead of polling `local.sessionQueue.read` at 10 Hz.
    #[serde(rename = "queue.changed", rename_all = "camelCase")]
    QueueChanged { latest_seq: i64 },
    /// Best-effort live push when MCP Hub grants or plugin tool catalog actually change (T-1923).
    /// Emitted strictly on real state changes so Gateway and Lens never poll.
    #[serde(rename = "mcp_hub.changed", rename_all = "camelCase")]
    McpHubChanged {
        scope: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        op: String,
    },
    /// Best-effort live push when a plugin's active presence changes (e.g. `identities` enabled
    /// or disabled) so Gateway updates its cached plugin-presence mode without per-request checks.
    #[serde(rename = "plugin.changed", rename_all = "camelCase")]
    PluginStateChanged { plugin: String, active: bool },
    /// Best-effort live push when the unified log verbosity setting changes (`errors`/`everything`).
    #[serde(rename = "logs.settings.changed", rename_all = "camelCase")]
    LogSettingsChanged {
        mode: String,
        source: String,
        channel: String,
    },
    /// Strictly ephemeral read-only live text preview delta for headed Claude root threads.
    /// Never persisted, never replayed, and never advances any stream cursor.
    #[serde(rename = "text.preview", rename_all = "camelCase")]
    TextPreview {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        preview_id: String,
        seq: u64,
        offset: u64,
        delta: String,
        done: bool,
    },
    /// Strictly ephemeral live text preview clear signal. Never persisted or replayed.
    #[serde(rename = "text.preview.clear", rename_all = "camelCase")]
    TextPreviewClear {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        preview_id: String,
        reason: String,
    },
    #[serde(rename = "raw", rename_all = "camelCase")]
    Raw {
        session_id: String,
        stream_raw_id: i64,
        chunk_base64: String,
        encoding: String,
    },
    #[serde(rename = "developer.event", rename_all = "camelCase")]
    DeveloperEvent {
        session_id: String,
        event: DeveloperEventEnvelope,
    },
    /// Canonical product fact for Gateway persistence. Agent-session and raw frames never use it.
    #[serde(rename = "projection", rename_all = "camelCase")]
    Projection { event: GatewayProjectionEvent },
    /// Explicit loss boundary when the volatile projection backlog overflows.
    #[serde(rename = "projection.gap", rename_all = "camelCase")]
    ProjectionGap { gap: GatewayProjectionGap },
    #[serde(rename = "hook.evaluate", rename_all = "camelCase")]
    HookEvaluate { evaluation: GatewayHookEvaluation },
    /// Explicit capability acknowledgement; ordinary Ready alone never proves attachment.
    #[serde(rename = "agent.hook.ready")]
    AgentHookReady { protocol: String },
    /// Private, optional live observation. Never a replay/subscription/projection fact.
    #[serde(rename = "agent.hook")]
    AgentHook { event: AgentHookEvent },
    #[serde(rename = "gap", rename_all = "camelCase")]
    Gap {
        lane: GatewayStreamLane,
        session_id: String,
        after_id: i64,
        retry: String,
    },
    /// Source-attested, boot- and lane-scoped end-of-catchup boundary. Emitted immediately after
    /// `send_catchup` writes all stored catch-up rows (including zero rows) and before any
    /// subsequent live frames for that subscription.
    #[serde(rename = "catchup.end", rename_all = "camelCase")]
    CatchupEnd {
        lane: GatewayStreamLane,
        session_id: String,
        daemon_boot_id: String,
        after_id: i64,
        /// Highest evicted row id for this session at catch-up time, when known.
        /// Lets late-attaching fanout hubs record the eviction floor even for `after_id == 0`
        /// subscriptions without emitting a spurious `Gap` frame on fresh attach.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        evicted_through: Option<i64>,
    },
    #[serde(rename = "pong", rename_all = "camelCase")]
    Pong { id: Option<String> },
    #[serde(rename = "error", rename_all = "camelCase")]
    Error { code: String, message: String },
}

const MAX_LATEST_AGENT_UPDATE_SESSIONS: usize = 1_024;

/// RAII pin that prevents [`GatewayStreamPublisher`] from evicting `session_id`'s publication
/// watermark while an active headed-ACP observer still relies on that floor.
pub struct AgentUpdateWatermarkPin {
    session_id: String,
    latest_agent_update_ids: Arc<std::sync::Mutex<HashMap<String, i64>>>,
    pinned_agent_update_sessions: Arc<std::sync::Mutex<HashMap<String, usize>>>,
}

impl Drop for AgentUpdateWatermarkPin {
    fn drop(&mut self) {
        let fully_unpinned = {
            let mut pinned = self.pinned_agent_update_sessions.lock().unwrap();
            if let Some(count) = pinned.get_mut(&self.session_id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    pinned.remove(&self.session_id);
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        // Opportunistically restore the cap in the canonical `latest -> pinned` lock order so
        // unpinned sessions do not remain above the cap after observer retirement.
        if fully_unpinned {
            let mut latest = self.latest_agent_update_ids.lock().unwrap();
            if latest.len() > MAX_LATEST_AGENT_UPDATE_SESSIONS {
                let pinned = self.pinned_agent_update_sessions.lock().unwrap();
                evict_unpinned_watermarks(&mut latest, &pinned, None);
            }
        }
    }
}

fn evict_unpinned_watermarks(
    latest: &mut HashMap<String, i64>,
    pinned: &HashMap<String, usize>,
    keep_session: Option<&str>,
) {
    while latest.len() > MAX_LATEST_AGENT_UPDATE_SESSIONS {
        let Some(evict_key) = latest
            .iter()
            .filter(|(key, _)| {
                keep_session.map_or(true, |keep| key.as_str() != keep)
                    && !pinned.contains_key(key.as_str())
            })
            .min_by_key(|(_, id)| **id)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        latest.remove(&evict_key);
    }
}

#[derive(Clone)]
pub struct GatewayStreamPublisher {
    tx: broadcast::Sender<GatewayStreamFrame>,
    /// Highest `stream_event_id` published per session, updated atomically with `tx.send` so
    /// causal receipt watermarks never lag behind already-queued frames.
    latest_agent_update_ids: Arc<std::sync::Mutex<HashMap<String, i64>>>,
    /// Refcounted active-observer pins protecting live headed-ACP publication floors from
    /// capacity eviction during high session churn.
    pinned_agent_update_sessions: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    /// Active ephemeral live text preview per session (`(agent_id, preview_id)`) so runtime
    /// teardown can emit a `runtime_stopped` clear without storing any text.
    active_text_previews: Arc<std::sync::Mutex<HashMap<String, (Option<String>, String)>>>,
    tool_call_events: ToolCallEventService,
    projection_backlog: GatewayProjectionBacklog,
    hook_bridge: crate::daemon::gateway_hook_bridge::GatewayHookBridge,
    agent_hook: GatewayAgentHook,
    daemon_pact_feeder:
        Arc<std::sync::Mutex<Option<crate::daemon::pact_recorder::PactRecorderFeeder>>>,
    /// Bounded recent warnings for turns that closed at the agent hook while remaining open in PACT.
    open_proxy_turns:
        Arc<std::sync::Mutex<Vec<crate::daemon::pact_recorder::OpenProxyTurnWarning>>>,
    /// Single FIFO writer coordinating backup spool appends, prunes, and write-error tracking.
    backup_spool_writer: Arc<std::sync::Mutex<Option<BackupSpoolWriter>>>,
    core_events: Arc<std::sync::Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>,
    /// Wakes the durable state republisher after the Gateway accepts a loss boundary (T-1004).
    state_resync: Arc<tokio::sync::Notify>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayStreamEndpoint {
    pub version: u32,
    pub path: PathBuf,
    pub token: String,
    pub daemon_boot_id: String,
    pub created_at: i64,
}

impl GatewayStreamPublisher {
    pub fn new(capacity: usize) -> Self {
        Self::new_with_caps_and_projection(
            capacity,
            crate::daemon::services::tool_call_events::DEFAULT_TOOL_CALL_EVENT_RING_CAP,
            crate::daemon::services::tool_call_events::DEFAULT_TOOL_CALL_START_CACHE_CAP,
            GatewayProjectionBacklog::new(GatewayProjectionBacklogConfig::default()),
        )
    }

    /// Production constructor pinned to the daemon boot epoch and resolved delivery policy.
    pub fn new_with_projection_config(
        capacity: usize,
        config: GatewayProjectionBacklogConfig,
        daemon_epoch: impl Into<String>,
    ) -> Self {
        Self::new_with_caps_and_projection(
            capacity,
            crate::daemon::services::tool_call_events::DEFAULT_TOOL_CALL_EVENT_RING_CAP,
            crate::daemon::services::tool_call_events::DEFAULT_TOOL_CALL_START_CACHE_CAP,
            GatewayProjectionBacklog::with_epoch(config, daemon_epoch),
        )
    }

    /// Build a publisher with explicit ephemeral tool-call event caps.
    ///
    /// Production uses [`GatewayStreamPublisher::new`]; tests and soak gates can lower these caps
    /// to prove dropped-cursor behavior without generating hundreds of events.
    pub fn new_with_tool_call_event_caps(
        capacity: usize,
        tool_call_ring_cap: usize,
        tool_call_start_cache_cap: usize,
    ) -> Self {
        Self::new_with_caps_and_projection(
            capacity,
            tool_call_ring_cap,
            tool_call_start_cache_cap,
            GatewayProjectionBacklog::new(GatewayProjectionBacklogConfig::default()),
        )
    }

    fn new_with_caps_and_projection(
        capacity: usize,
        tool_call_ring_cap: usize,
        tool_call_start_cache_cap: usize,
        projection_backlog: GatewayProjectionBacklog,
    ) -> Self {
        let (tx, _rx) = broadcast::channel(capacity);
        Self {
            tx,
            latest_agent_update_ids: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pinned_agent_update_sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
            active_text_previews: Arc::new(std::sync::Mutex::new(HashMap::new())),
            tool_call_events: ToolCallEventService::new(
                tool_call_ring_cap,
                tool_call_start_cache_cap,
            ),
            projection_backlog,
            hook_bridge: crate::daemon::gateway_hook_bridge::GatewayHookBridge::default(),
            agent_hook: GatewayAgentHook::default(),
            daemon_pact_feeder: Arc::new(std::sync::Mutex::new(None)),
            open_proxy_turns: Arc::new(std::sync::Mutex::new(Vec::new())),
            backup_spool_writer: Arc::new(std::sync::Mutex::new(None)),
            core_events: Arc::new(std::sync::Mutex::new(None)),
            state_resync: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<GatewayStreamFrame> {
        self.tx.subscribe()
    }

    pub fn hook_bridge(&self) -> crate::daemon::gateway_hook_bridge::GatewayHookBridge {
        self.hook_bridge.clone()
    }

    pub(crate) fn has_recording_hook(&self) -> bool {
        if let Some(feeder) = self
            .daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            return feeder.accepts_new_turns();
        }
        self.agent_hook.has_recorder()
    }

    pub fn set_agent_hook_superseded_by_daemon(&self, active: bool) {
        self.agent_hook.set_superseded_by_daemon(active);
    }

    pub fn attach_daemon_pact_recorder(
        &self,
        feeder: crate::daemon::pact_recorder::PactRecorderFeeder,
    ) {
        self.agent_hook.set_superseded_by_daemon(true);
        if let Some(hub) = self
            .core_events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            feeder.attach_core_events(hub);
        }
        *self
            .daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(feeder);
    }

    /// Detach any currently attached daemon-owned PACT recorder feeder and return it so the
    /// caller can shut it down cleanly outside the lock (releasing `.gateway-owner.fence`).
    pub fn detach_daemon_pact_recorder(
        &self,
    ) -> Option<crate::daemon::pact_recorder::PactRecorderFeeder> {
        self.daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    pub(crate) fn has_daemon_pact_recorder(&self) -> bool {
        self.daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    pub fn daemon_pact_feeder(&self) -> Option<crate::daemon::pact_recorder::PactRecorderFeeder> {
        self.daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Forward native hook output exclusively to genuine read-only tool observers without feeding
    /// `PactRecorderFeeder` (used when the proxy `"seen"` feed owns PACT recording for `session_id`).
    pub(crate) async fn observe_agent_output_tools_only(
        &self,
        store: &Store,
        session_id: &SessionId,
        kind: AgentUpdateKind,
        data: &Value,
    ) {
        self.agent_hook
            .observe(store, session_id, kind, data, true)
            .await;
    }

    /// Snapshot recent warnings for turns closed at the agent hook while open in PACT.
    pub fn open_proxy_turn_warnings(
        &self,
    ) -> Vec<crate::daemon::pact_recorder::OpenProxyTurnWarning> {
        self.open_proxy_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Compute the private backup spool path for `session_id` without performing disk I/O.
    pub(crate) fn proxy_backup_spool_path(&self, session_id: &SessionId) -> Option<PathBuf> {
        let nexus_home = self
            .daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|f| f.config().nexus_home.clone())?;
        Some(
            nexus_home
                .join("runtime")
                .join("proxy-backup-spool")
                .join(format!(
                    "{}.jsonl",
                    sanitize_backup_spool_session_id(&session_id.0)
                )),
        )
    }

    fn ensure_backup_spool_writer(&self) -> BackupSpoolWriter {
        let mut guard = self
            .backup_spool_writer
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(writer) = guard.as_ref() {
            return writer.clone();
        }
        let writer = BackupSpoolWriter::with_events(self.core_events.clone());
        *guard = Some(writer.clone());
        writer
    }

    /// Flush the FIFO before taking a lifecycle snapshot, including rows that
    /// have no end and therefore will never schedule a turn completion check.
    pub(crate) async fn warn_pending_backups(
        &self, store: &Store, home: &Path, stopped: Option<&SessionId>, reason: &str,
    ) {
        let dir = home.join("runtime/proxy-backup-spool");
        let writer = self.backup_spool_writer.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let session = stopped.map(|s| s.0.clone());
        let snapshot = tokio::task::spawn_blocking(move || {
            if let Some(writer) = writer {
                // A FIFO barrier, independent of individual turns' write results.
                let _ = writer.flush_turn_error(Default::default());
            }
            pending_backups(&dir, session.as_deref())
        }).await;
        let Ok(pending) = snapshot else {
            tracing::error!("Could not inventory private proxy backups");
            return;
        };
        let mut agents = HashMap::<String, (usize,usize)>::new();
        for (sid, counts) in pending {
            let agent = nexus_store::repos::sessions::Sessions::new(store)
                .find_by_session_id(&SessionId(sid.clone())).await.ok().flatten()
                .and_then(|s|s.agent_id).or(counts.agent).unwrap_or(sid);
            let totals = agents.entry(agent).or_default();
            totals.0 += counts.turns.len();
            totals.1 += counts.unassigned;
        }
        for (agent,(turns,pieces)) in agents {
            let message = format!("Private chat backup for {agent} holds {turns} unconfirmed turns and {pieces} unassigned pieces.");
            tracing::warn!(target:"nexus::pact_recorder", event="pact.backup_pending", agent_id=%agent, reason, turns, pieces, "{message}");
            if let Some(hub) = self.core_events.lock().unwrap_or_else(|e|e.into_inner()).as_ref() {
                hub.publish_unread_event("system","recording",json!({
                    "action":"recording_fallback_notice", "severity":"warning",
                    "reason":"proxy_backup_pending", "lifecycle":reason, "agentId":agent,
                    "turnCount":turns, "unassignedPieces":pieces, "message":message
                }), now());
            }
        }
    }

    /// Append a backup-reported piece (suppressed while proxy `"seen"` owns the session) to a
    /// private `0600` JSONL spool file through the single FIFO writer (never reordered).
    pub(crate) fn spool_proxy_backup_piece(
        &self,
        session_id: &SessionId,
        kind: AgentUpdateKind,
        data: &Value,
        created_at_ms: i64,
        agent_id: Option<String>,
    ) -> Option<PathBuf> {
        let Some(path) = self.proxy_backup_spool_path(session_id) else {
            tracing::error!(session_id=%session_id.0, "Cannot save private chat backup without a recorder home");
            return None;
        };
        let helper_id = data
            .get("helperId")
            .or_else(|| data.get("helper_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let turn_id = data
            .get("turnId")
            .or_else(|| data.get("turn_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        let key = (session_id.0.clone(), helper_id.clone(), turn_id.clone());
        let line = match serde_json::to_string(&serde_json::json!({
            "sessionId": session_id.0,
            "agentId": agent_id.as_deref().or_else(|| data["agentId"].as_str()),
            "helperId": helper_id,
            "turnId": if turn_id.is_empty() { Value::Null } else { Value::String(turn_id) },
            "clientMessageId": data.get("clientMessageId").or_else(|| data.get("client_message_id")),
            "kind": format!("{kind:?}"),
            "createdAtMs": created_at_ms,
            "data": data,
        })) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(
                    target: "nexus::pact_recorder",
                    event = "pact.backup_spool_write_failed",
                    session_id = %session_id.0,
                    %err,
                    "failed serializing backup spool piece"
                );
                self.ensure_backup_spool_writer()
                    .record_error(key, format!("serialize spool piece: {err}"));
                return None;
            }
        };
        self.ensure_backup_spool_writer()
            .append_for_agent(key, path.clone(), line, agent_id.or_else(|| data["agentId"].as_str().map(str::to_owned)));
        Some(path)
    }

    /// Flush pending FIFO spool operations and return the last write error recorded for
    /// `(session_id, helper_id, turn_id)` (if any), so warnings never claim `'kept'` after a
    /// failed write or a closed writer.
    pub(crate) async fn flush_backup_spool_status(
        &self,
        session_id: &SessionId,
        helper_id: &str,
        turn_id: &str,
    ) -> Option<String> {
        let writer = self
            .backup_spool_writer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        let key = (
            session_id.0.clone(),
            helper_id.to_string(),
            turn_id.to_string(),
        );
        tokio::task::spawn_blocking(move || writer.flush_turn_error(key))
            .await
            .unwrap_or_else(|e| Some(format!("backup spool flush panicked: {e}")))
    }

    /// Prune backup spool entries ONLY for the exact `(session_id, helper_id, completed_turn_id)`
    /// positively confirmed `Completed` in PACT (`finished IS NOT NULL AND incomplete = 0`),
    /// strictly ordered behind prior appends.
    pub(crate) fn prune_proxy_backup_spool(
        &self,
        session_id: &SessionId,
        helper_id: &str,
        completed_turn_id: &str,
    ) {
        let Some(path) = self.proxy_backup_spool_path(session_id) else {
            return;
        };
        let key = (
            session_id.0.clone(),
            helper_id.to_string(),
            completed_turn_id.to_string(),
        );
        self.ensure_backup_spool_writer().prune(key, path);
    }

    /// Record a warning when a turn closed at the agent hook while staying open in PACT.
    pub(crate) fn record_open_proxy_turn_warning(
        &self,
        warning: crate::daemon::pact_recorder::OpenProxyTurnWarning,
    ) {
        let mut list = self
            .open_proxy_turns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = list
            .iter_mut()
            .find(|w| w.session_id == warning.session_id && w.turn_id == warning.turn_id)
        {
            *existing = warning;
            return;
        }
        if list.len() >= 64 {
            list.remove(0);
        }
        list.push(warning);
    }

    pub(crate) fn has_agent_hook_owner(&self) -> bool {
        self.agent_hook.has_owner()
    }

    pub fn attach_core_events(
        &self,
        hub: Arc<crate::daemon::core_events::CoreEventHub>,
    ) {
        *self
            .core_events
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hub.clone());
        self.agent_hook.attach_core_events(hub.clone());
        if let Some(feeder) = self
            .daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            feeder.attach_core_events(hub);
        }
    }

    pub async fn observe_agent_output(
        &self,
        store: &Store,
        session_id: &SessionId,
        kind: AgentUpdateKind,
        data: &Value,
        plain: bool,
    ) {
        let feeder = self
            .daemon_pact_feeder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(feeder) = feeder {
            if !plain {
                feeder.observe(store, session_id, kind, data).await;
            }
        }
        self.agent_hook
            .observe(store, session_id, kind, data, plain)
            .await;
    }

    /// Publish a canonical fact without ever blocking the transport path on Gateway availability.
    pub fn publish_projection(
        &self,
        event_id: impl Into<String>,
        kind: nexus_contracts::GatewayProjectionKind,
        occurred_at: i64,
        payload: Value,
    ) -> AppendProjection {
        let outcome = self
            .projection_backlog
            .append(event_id, kind, occurred_at, payload);
        match &outcome {
            AppendProjection::Buffered(event) => {
                // The frame is a wake signal. Buffered connections read ordered batches from the
                // backlog so a broadcast lag can never create a silent projection hole.
                let _ = self.tx.send(GatewayStreamFrame::Projection {
                    event: event.clone(),
                });
            }
            AppendProjection::LiveOnly(event) => {
                if self
                    .tx
                    .send(GatewayStreamFrame::Projection {
                        event: event.clone(),
                    })
                    .is_err()
                {
                    self.projection_backlog.note_live_drop();
                }
            }
            // A deferred republish is retried after the next ACK frees capacity.
            AppendProjection::Duplicate | AppendProjection::Deferred => {}
        }
        outcome
    }

    pub fn projection_stats(&self) -> GatewayProjectionBacklogStats {
        self.projection_backlog.stats()
    }

    /// Snapshot retained tool-call topic and event counts (for daemon memory diagnostics).
    pub fn tool_call_stats(&self) -> crate::daemon::services::tool_call_events::ToolCallEventStats {
        self.tool_call_events.stats()
    }

    /// Release per-session in-memory tracking maps when a session is torn down.
    pub fn remove_session(&self, session_id: &SessionId) {
        self.latest_agent_update_ids
            .lock()
            .unwrap()
            .remove(&session_id.0);
        if let Some((agent_id, preview_id)) = self
            .active_text_previews
            .lock()
            .unwrap()
            .remove(&session_id.0)
        {
            let _ = self.tx.send(GatewayStreamFrame::TextPreviewClear {
                session_id: session_id.0.clone(),
                agent_id,
                preview_id,
                reason: "runtime_stopped".to_string(),
            });
        }
        self.tool_call_events.remove_session(session_id);
    }

    pub fn set_projection_delivery_mode(
        &self,
        mode: GatewayProjectionDeliveryMode,
    ) -> GatewayProjectionModeTransition {
        let transition = self.projection_backlog.set_delivery_mode(mode);
        self.request_state_resync_if_required();
        transition
    }

    /// The notifier [`crate::daemon::projection_state_resync`] waits on.
    pub fn state_resync_notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.state_resync)
    }

    /// Wake the state republisher once if the backlog lost events the Gateway can no longer
    /// receive (an ACKed overflow gap, or a switch into buffered mode with a fresh epoch).
    pub fn request_state_resync_if_required(&self) -> bool {
        let required = self.projection_backlog.take_resync_required();
        if required {
            self.state_resync.notify_one();
        }
        required
    }

    fn projection_replay_batch(
        &self,
    ) -> crate::daemon::gateway_projection_backlog::GatewayProjectionReplay {
        self.projection_backlog.replay_batch()
    }

    fn ack_projection(
        &self,
        ack: &GatewayProjectionAck,
    ) -> std::result::Result<usize, GatewayProjectionBacklogError> {
        self.projection_backlog.ack(ack)
    }

    /// Pin `session_id`'s publication watermark against capacity eviction for the lifetime of an
    /// active headed-ACP observer. Dropping the returned guard automatically releases the pin.
    pub fn pin_agent_update_watermark(&self, session_id: &str) -> AgentUpdateWatermarkPin {
        let mut pinned = self.pinned_agent_update_sessions.lock().unwrap();
        *pinned.entry(session_id.to_owned()).or_insert(0) += 1;
        AgentUpdateWatermarkPin {
            session_id: session_id.to_owned(),
            latest_agent_update_ids: Arc::clone(&self.latest_agent_update_ids),
            pinned_agent_update_sessions: Arc::clone(&self.pinned_agent_update_sessions),
        }
    }

    /// Highest `stream_event_id` published so far for `session_id` (0 if none yet).
    pub fn latest_agent_update_id(&self, session_id: &str) -> i64 {
        self.latest_agent_update_ids
            .lock()
            .unwrap()
            .get(session_id)
            .copied()
            .unwrap_or(0)
    }

    /// Best-effort live wake only: consumers re-read current authority before projecting idle.
    pub fn publish_turn_observation(
        &self,
        session_id: &str,
        observed: nexus_contracts::TurnObservation,
    ) {
        self.publish_turn_observation_with_stop_id(session_id, observed, None);
    }
    pub(crate) fn publish_turn_observation_with_stop_id(
        &self,
        session_id: &str,
        observed: nexus_contracts::TurnObservation,
        stop_id: Option<String>,
    ) {
        let _ = self.tx.send(GatewayStreamFrame::TurnObservation {
            session_id: session_id.to_string(),
            stop_id,
            observation: nexus_contracts::prompt::QueueTurnObservation::from_observation(
                session_id.to_string(),
                observed,
            ),
        });
    }

    /// Best-effort live push of a headed harness's TUI queue tray + Nexus overflow + send-now state.
    pub fn publish_native_queue_state(
        &self,
        session_id: &str,
        native_queue: nexus_contracts::NativeQueueState,
    ) {
        let _ = self.tx.send(GatewayStreamFrame::NativeQueueState {
            session_id: session_id.to_string(),
            native_queue,
        });
    }

    /// Best-effort live push of ACP/model catalog and modelSwitch transition state (T-1161).
    pub fn publish_session_model_state(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        state: Value,
    ) {
        let _ = self.tx.send(GatewayStreamFrame::SessionModelState {
            session_id: session_id.to_string(),
            agent_id: agent_id.map(str::to_string),
            state,
        });
    }

    /// Push wake emitted when `command_intent_events` advances to `latest_seq`.
    pub fn publish_queue_changed(&self, latest_seq: i64) {
        let _ = self.tx.send(GatewayStreamFrame::QueueChanged { latest_seq });
    }

    /// Best-effort live push when MCP Hub grants or tool catalog actually change (T-1923).
    pub fn publish_mcp_hub_changed(
        &self,
        scope: &str,
        revision: Option<u64>,
        agent_id: Option<&str>,
        op: &str,
    ) {
        let _ = self.tx.send(GatewayStreamFrame::McpHubChanged {
            scope: scope.to_string(),
            revision,
            agent_id: agent_id.map(str::to_string),
            op: op.to_string(),
        });
    }

    /// Best-effort live push when a plugin's active presence changes (enable/disable/remove).
    pub fn publish_plugin_changed(&self, plugin: &str, active: bool) {
        let _ = self.tx.send(GatewayStreamFrame::PluginStateChanged {
            plugin: plugin.to_string(),
            active,
        });
    }

    /// Best-effort live push when unified log verbosity changes (`errors`/`everything`).
    pub fn publish_log_settings_changed(&self, mode: &str, source: &str, channel: &str) {
        let _ = self.tx.send(GatewayStreamFrame::LogSettingsChanged {
            mode: mode.to_string(),
            source: source.to_string(),
            channel: channel.to_string(),
        });
    }

    /// Best-effort ephemeral live text preview delta for headed Claude root threads.
    /// Never stored in `stream_events` and never advances `latest_agent_update_ids`.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_text_preview(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        preview_id: &str,
        seq: u64,
        offset: u64,
        delta: String,
        done: bool,
    ) {
        {
            let mut active = self.active_text_previews.lock().unwrap();
            if done {
                if active
                    .get(session_id)
                    .is_some_and(|(_, existing)| existing == preview_id)
                {
                    active.remove(session_id);
                }
            } else {
                if active.len() >= MAX_LATEST_AGENT_UPDATE_SESSIONS
                    && !active.contains_key(session_id)
                {
                    if let Some(evict) = active.keys().next().cloned() {
                        active.remove(&evict);
                    }
                }
                active.insert(
                    session_id.to_string(),
                    (agent_id.map(str::to_string), preview_id.to_string()),
                );
            }
        }
        let _ = self.tx.send(GatewayStreamFrame::TextPreview {
            session_id: session_id.to_string(),
            agent_id: agent_id.map(str::to_string),
            preview_id: preview_id.to_string(),
            seq,
            offset,
            delta,
            done,
        });
    }

    /// Best-effort ephemeral live text preview clear signal.
    pub fn publish_text_preview_clear(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        preview_id: &str,
        reason: &str,
    ) {
        {
            let mut active = self.active_text_previews.lock().unwrap();
            if active
                .get(session_id)
                .is_some_and(|(_, existing)| existing == preview_id)
            {
                active.remove(session_id);
            }
        }
        let _ = self.tx.send(GatewayStreamFrame::TextPreviewClear {
            session_id: session_id.to_string(),
            agent_id: agent_id.map(str::to_string),
            preview_id: preview_id.to_string(),
            reason: reason.to_string(),
        });
    }

    pub fn publish_agent_update(
        &self,
        session_id: &SessionId,
        stream_event_id: i64,
        kind: AgentUpdateKind,
        mut data: Value,
    ) {
        stamp_stream_event_id(&mut data, stream_event_id);
        let mut latest = self.latest_agent_update_ids.lock().unwrap();
        let entry = latest.entry(session_id.0.clone()).or_insert(0);
        if stream_event_id > *entry {
            *entry = stream_event_id;
        }
        if latest.len() > MAX_LATEST_AGENT_UPDATE_SESSIONS {
            let pinned = self.pinned_agent_update_sessions.lock().unwrap();
            evict_unpinned_watermarks(&mut latest, &pinned, Some(session_id.0.as_str()));
        }
        drop(latest);
        let _ = self.tx.send(GatewayStreamFrame::AgentUpdate {
            session_id: session_id.0.clone(),
            stream_event_id,
            kind,
            data,
        });
    }

    /// Publish an ephemeral native tool-call observation to the gateway stream.
    ///
    /// This records only in the in-memory [`ToolCallEventService`] ring and broadcasts a
    /// `developer.event` frame to subscribed gateway connections. It deliberately avoids store
    /// writes, command intents, realtime bells, and turn injection.
    pub fn publish_tool_call_observation(
        &self,
        session_id: &SessionId,
        agent_name: &str,
        observation: ToolCallObservation,
    ) -> Option<DeveloperEventEnvelope> {
        let event = self
            .tool_call_events
            .publish_tool_call(session_id, agent_name, observation)?;
        let _ = self.tx.send(GatewayStreamFrame::DeveloperEvent {
            session_id: session_id.0.clone(),
            event: event.clone(),
        });
        Some(event)
    }

    /// Clear per-session tool-call dedupe state when a runtime binds a new native transcript or
    /// its transcript file is replaced, without disrupting replay rings or live subscribers.
    pub fn reset_tool_call_dedupe(&self, session_id: &SessionId) {
        self.tool_call_events.reset_session_dedupe(session_id);
    }

    /// Publish one tool-call observation for a producer with occurrence-unique tool-call ids,
    /// retaining the `Pre` phase dedupe key across `Post`.
    pub fn publish_tool_call_observation_retaining_pre(
        &self,
        session_id: &SessionId,
        agent_name: &str,
        observation: ToolCallObservation,
    ) -> Option<DeveloperEventEnvelope> {
        let event = self.tool_call_events.publish_tool_call_retaining_pre(
            session_id,
            agent_name,
            observation,
        )?;
        let _ = self.tx.send(GatewayStreamFrame::DeveloperEvent {
            session_id: session_id.0.clone(),
            event: event.clone(),
        });
        Some(event)
    }

    /// Subscribe to retained and live tool-call events for a session.
    pub fn subscribe_tool_calls(
        &self,
        session_id: &SessionId,
        after_seq: i64,
    ) -> crate::daemon::services::tool_call_events::ToolCallEventSubscription {
        self.tool_call_events
            .subscribe_tool_calls(session_id, after_seq)
    }

    fn tool_call_events(&self) -> ToolCallEventService {
        self.tool_call_events.clone()
    }
}

pub struct GatewayStreamSocketHandle {
    endpoint: GatewayStreamEndpoint,
    task: JoinHandle<()>,
}

impl GatewayStreamSocketHandle {
    pub fn endpoint(&self) -> &GatewayStreamEndpoint {
        &self.endpoint
    }
}

impl Drop for GatewayStreamSocketHandle {
    fn drop(&mut self) {
        self.task.abort();
        cleanup_socket_path(&self.endpoint.path);
        remove_gateway_stream_endpoint_manifest();
    }
}

pub fn gateway_stream_endpoint_manifest_path() -> PathBuf {
    crate::daemon::lifecycle::nexus_home().join(ENDPOINT_MANIFEST)
}

pub fn read_gateway_stream_endpoint_manifest() -> Option<GatewayStreamEndpoint> {
    let raw = std::fs::read_to_string(gateway_stream_endpoint_manifest_path()).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn spawn_gateway_stream_socket(
    store: Arc<Store>,
    publisher: GatewayStreamPublisher,
    daemon_boot_id: String,
) -> std::io::Result<GatewayStreamSocketHandle> {
    let endpoint = GatewayStreamEndpoint {
        version: PROTOCOL_VERSION,
        path: gateway_stream_socket_path(&daemon_boot_id),
        token: Uuid::new_v4().to_string(),
        daemon_boot_id,
        created_at: now(),
    };
    cleanup_socket_path(&endpoint.path);
    let task = spawn_socket_listener(endpoint.clone(), store, publisher)?;
    write_gateway_stream_endpoint_manifest(&endpoint)?;
    Ok(GatewayStreamSocketHandle { endpoint, task })
}

pub async fn write_gateway_client_frame<W>(
    writer: &mut W,
    frame: &GatewayStreamClientFrame,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    write_json_frame(writer, frame).await
}

pub async fn write_gateway_stream_frame<W>(
    writer: &mut W,
    frame: &GatewayStreamFrame,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    write_json_frame(writer, frame).await
}

pub async fn read_gateway_client_frame<R>(
    reader: &mut R,
) -> std::io::Result<GatewayStreamClientFrame>
where
    R: AsyncRead + Unpin,
{
    read_json_frame(reader).await
}

pub async fn serve_gateway_stream_connection<S>(
    stream: S,
    store: Arc<Store>,
    publisher: GatewayStreamPublisher,
    token: String,
    daemon_boot_id: String,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let raw_hello: std::io::Result<Value> = read_json_frame(&mut reader).await;
    let (wants_log_settings, parsed_hello) = match raw_hello {
        Ok(val) => {
            let wants = val
                .get("logSettings")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let frame = serde_json::from_value::<GatewayStreamClientFrame>(val).map_err(|err| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string())
            });
            (wants, frame)
        }
        Err(err) => (false, Err(err)),
    };
    let (hello, hook_capabilities, hello_version) = match parsed_hello {
            Ok(GatewayStreamClientFrame::Hello {
                version,
                token: received,
                subscriptions,
                hooks,
            }) => {
                if received != token {
                    let _ = write_gateway_stream_frame(
                        &mut writer,
                        &GatewayStreamFrame::Error {
                            code: "unauthorized".to_string(),
                            message: "bad token".to_string(),
                        },
                    )
                    .await;
                    return Ok(());
                }
                (subscriptions, hooks, version)
            }
            Ok(_) => {
                let _ = write_gateway_stream_frame(
                    &mut writer,
                    &GatewayStreamFrame::Error {
                        code: "protocol".to_string(),
                        message: "first frame must be hello".to_string(),
                    },
                )
                .await;
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => {
                return Err(NexusError::Internal(format!(
                    "gateway stream read hello: {error}"
                )))
            }
        };

    let wants_agent_hook = hello_version == 1
        && hook_capabilities.as_ref().is_some_and(|capabilities| {
            capabilities.protocol_version == 1
                && capabilities
                    .events
                    .iter()
                    .any(|event| event == "agent.output")
        });
    let (_agent_hook_owner, mut agent_observations) = if wants_agent_hook {
        let is_probe = hook_capabilities
            .as_ref()
            .is_some_and(|hooks| hooks.events.iter().any(|e| e == "agent.output.probeOwner"));
        let observer_only = is_probe
            || hook_capabilities
                .as_ref()
                .is_some_and(|hooks| hooks.events.iter().any(|e| e == "agent.output.observeOnly"));
        match publisher.agent_hook.connect(observer_only, is_probe) {
            Ok((owner, observations)) => (Some(owner), Some(observations)),
            Err(err) => {
                let (code, message) = match err {
                    crate::daemon::gateway_agent_hook::AgentHookAttachError::OwnedByDaemon => (
                        "agent_hook_owned_by_daemon",
                        "agent hook recording is owned by nexus daemon",
                    ),
                    crate::daemon::gateway_agent_hook::AgentHookAttachError::AlreadyOwned => (
                        "agent_hook_owned",
                        "an agent hook observer is already connected",
                    ),
                };
                write_gateway_stream_frame(
                    &mut writer,
                    &GatewayStreamFrame::Error {
                        code: code.into(),
                        message: message.into(),
                    },
                )
                .await
                .map_err(|e| {
                    NexusError::Internal(format!("gateway stream write hook ownership error: {e}"))
                })?;
                return Ok(());
            }
        }
    } else {
        (None, None)
    };
    let (hook_provider, mut hook_requests) = hook_capabilities
        .filter(|capabilities| {
            capabilities.events.iter().any(|event| {
                event == "before_send"
                    || event == "after_receipt"
                    || event == "before_auto_reply"
            })
        })
        .map(|capabilities| publisher.hook_bridge.connect(capabilities))
        .map_or((None, None), |(provider, requests)| {
            (Some(provider), Some(requests))
        });
    let _hook_provider = hook_provider;

    // Capture queue_epoch and baseline MAX(seq) BEFORE sending Ready so any commit that lands
    // after Ready (e.g. while the client catches up or during hello replay) is guaranteed to
    // wake and emit QueueChanged rather than being absorbed into the baseline.
    let mut queue_epoch = store.events().command_queue_changed().epoch();
    let mut last_pushed_queue_seq = latest_command_queue_seq(&store).await?;

    let log_mode = wants_log_settings.then(|| {
        nexus_common::resolve_effective_log_mode(&crate::daemon::lifecycle::nexus_home())
            .0
            .as_str()
            .to_string()
    });
    write_gateway_stream_frame(
        &mut writer,
        &GatewayStreamFrame::Ready {
            version: PROTOCOL_VERSION,
            daemon_boot_id: daemon_boot_id.clone(),
            resume: "store".to_string(),
            catchup_boundary: true,
            turn_observation: true,
            queue_events: true,
            log_mode,
        },
    )
    .await
    .map_err(|e| NexusError::Internal(format!("gateway stream write ready: {e}")))?;

    if wants_agent_hook {
        write_gateway_stream_frame(
            &mut writer,
            &GatewayStreamFrame::AgentHookReady {
                protocol: crate::daemon::gateway_agent_hook::PROTOCOL.into(),
            },
        )
        .await
        .map_err(|e| NexusError::Internal(format!("gateway stream write agent hook ready: {e}")))?;
    }

    let mut subscriptions = SubscriptionSet::default();
    // Subscribe before reading replay so an event appended in the replay→tail handoff cannot lose
    // its wake signal. Buffered truth remains in the backlog either way.
    let mut live = publisher.subscribe();
    // Canonical projection is an implicit single-consumer lane. Replay precedes every ephemeral
    // subscription so durable facts cannot be overtaken by presentation frames after reconnect.
    let mut projection_batch_in_flight = send_projection_batch(&mut writer, &publisher).await?;
    for sub in hello {
        subscriptions.insert(sub.clone());
        let after_id = send_catchup(&mut writer, &store, &publisher, &daemon_boot_id, &sub).await?;
        subscriptions.set_after(sub.lane, &sub.session_id, after_id);
    }
    loop {
        // Keep partial length/header/body bytes across outbound hook/live branches. Only a
        // completed client frame replaces this read future; cancelling the connection drops it.
        let client_frame = read_gateway_client_frame(&mut reader);
        tokio::pin!(client_frame);
        loop {
            tokio::select! {
                client = &mut client_frame => {
                    match client {
                        Ok(GatewayStreamClientFrame::Subscribe { lane, session_id, after_id }) => {
                            let sub = GatewayStreamSubscription { lane, session_id, after_id };
                            subscriptions.insert(sub.clone());
                            let after_id = send_catchup(
                                &mut writer,
                                &store,
                                &publisher,
                                &daemon_boot_id,
                                &sub,
                            )
                            .await?;
                            subscriptions.set_after(sub.lane, &sub.session_id, after_id);
                        }
                        Ok(GatewayStreamClientFrame::Unsubscribe { lane, session_id }) => {
                            subscriptions.remove(lane, &session_id);
                        }
                        Ok(GatewayStreamClientFrame::Ping { id }) => {
                            write_gateway_stream_frame(&mut writer, &GatewayStreamFrame::Pong { id })
                                .await
                                .map_err(|e| NexusError::Internal(format!("gateway stream write pong: {e}")))?;
                        }
                        Ok(GatewayStreamClientFrame::ProjectionAck { ack }) => {
                            match publisher.ack_projection(&ack) {
                                Ok(_) => {
                                    publisher.request_state_resync_if_required();
                                    // One replay window may contain many events. An ACK inside that
                                    // window only trims its settled prefix; replaying immediately would
                                    // resend the unacknowledged tail after every event and grow the
                                    // Gateway queue quadratically. Release the next window only when
                                    // the current window's terminal sequence is acknowledged.
                                    if projection_batch_in_flight
                                        .is_some_and(|through_seq| ack.through_seq >= through_seq)
                                    {
                                        projection_batch_in_flight =
                                            send_projection_batch(&mut writer, &publisher).await?;
                                    }
                                }
                                Err(error) => {
                                    write_gateway_stream_frame(
                                        &mut writer,
                                        &GatewayStreamFrame::Error {
                                            code: "projection_ack".to_string(),
                                            message: error.to_string(),
                                        },
                                    )
                                    .await
                                    .map_err(|e| NexusError::Internal(format!("gateway stream write projection ACK error: {e}")))?;
                                }
                            }
                        }
                        Ok(GatewayStreamClientFrame::HookResult { correlation_id, result, error }) => {
                            let accepted = match (&_hook_provider, result, error) {
                                (Some(provider), Some(result), None) => {
                                    provider.complete(correlation_id, Ok(result))
                                }
                                (Some(provider), None, Some(error)) => {
                                    provider.complete(correlation_id, Err(error))
                                }
                                _ => false,
                            };
                            if !accepted {
                                write_gateway_stream_frame(
                                    &mut writer,
                                    &GatewayStreamFrame::Error {
                                        code: "hook_result".to_string(),
                                        message: "unknown or invalid hook correlation".to_string(),
                                    },
                                )
                                .await
                                .map_err(|e| NexusError::Internal(format!("gateway stream write hook result error: {e}")))?;
                            }
                        }
                        Ok(GatewayStreamClientFrame::Hello { .. }) => {
                            write_gateway_stream_frame(
                                &mut writer,
                                &GatewayStreamFrame::Error {
                                    code: "protocol".to_string(),
                                    message: "hello already received".to_string(),
                                },
                            )
                            .await
                            .map_err(|e| NexusError::Internal(format!("gateway stream write error: {e}")))?;
                        }
                        Ok(GatewayStreamClientFrame::Unknown) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                        Err(error) => return Err(NexusError::Internal(format!("gateway stream read frame: {error}"))),
                    }
                    break;
                }
                observation = async {
                    agent_observations.as_mut().expect("agent hook receiver exists").recv().await
                }, if agent_observations.is_some() => {
                    match observation {
                        Some(frame) => {
                            // Already bounded and serialized before nonblocking admission. Complete
                            // this write before selecting again; the frame retains its global leases
                            // through flush, write failure, or cancellation. No partial frame is retried.
                            let bytes = frame.bytes();
                            writer.write_u32(bytes.len() as u32).await
                                .map_err(|e| NexusError::Internal(format!("gateway stream write agent hook length: {e}")))?;
                            writer.write_all(bytes).await
                                .map_err(|e| NexusError::Internal(format!("gateway stream write agent hook: {e}")))?;
                            writer.flush().await
                                .map_err(|e| NexusError::Internal(format!("gateway stream flush agent hook: {e}")))?;
                        }
                        None => agent_observations = None,
                    }
                }
                hook_request = async {
                    hook_requests
                        .as_mut()
                        .expect("hook request branch requires a provider")
                        .recv()
                        .await
                }, if hook_requests.is_some() => {
                    match hook_request {
                        Some(evaluation) => {
                            write_gateway_stream_frame(
                                &mut writer,
                                &GatewayStreamFrame::HookEvaluate { evaluation },
                            )
                            .await
                            .map_err(|e| NexusError::Internal(format!("gateway stream write hook evaluation: {e}")))?;
                        }
                        None => hook_requests = None,
                    }
                }
                live_frame = live.recv() => {
                    match live_frame {
                        Ok(frame) => {
                            if matches!(frame, GatewayStreamFrame::Projection { .. }) {
                                if publisher.projection_stats().delivery_mode
                                    == GatewayProjectionDeliveryMode::BestEffort
                                {
                                    write_gateway_stream_frame(&mut writer, &frame)
                                        .await
                                        .map_err(|e| NexusError::Internal(format!("gateway stream write best-effort projection: {e}")))?;
                                } else if projection_batch_in_flight.is_none() {
                                    projection_batch_in_flight =
                                        send_projection_batch(&mut writer, &publisher).await?;
                                }
                            } else if matches!(
                                frame,
                                GatewayStreamFrame::SessionModelState { .. }
                                    | GatewayStreamFrame::QueueChanged { .. }
                                    | GatewayStreamFrame::McpHubChanged { .. }
                                    | GatewayStreamFrame::PluginStateChanged { .. }
                                    | GatewayStreamFrame::LogSettingsChanged { .. }
                            ) || subscriptions.matches(&frame)
                            {
                                if let GatewayStreamFrame::QueueChanged { latest_seq } = frame {
                                    if latest_seq > last_pushed_queue_seq {
                                        last_pushed_queue_seq = latest_seq;
                                    }
                                }
                                write_gateway_stream_frame(&mut writer, &frame)
                                    .await
                                    .map_err(|e| NexusError::Internal(format!("gateway stream write live frame: {e}")))?;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            for gap in subscriptions.gap_frames() {
                                write_gateway_stream_frame(&mut writer, &gap)
                                    .await
                                    .map_err(|e| NexusError::Internal(format!("gateway stream write gap: {e}")))?;
                            }
                            let latest_seq = latest_command_queue_seq(&store).await?;
                            if latest_seq > last_pushed_queue_seq {
                                last_pushed_queue_seq = latest_seq;
                                write_gateway_stream_frame(
                                    &mut writer,
                                    &GatewayStreamFrame::QueueChanged { latest_seq },
                                )
                                .await
                                .map_err(|e| NexusError::Internal(format!("gateway stream write lagged queue.changed: {e}")))?;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => return Ok(()),
                    }
                }
                _ = store.events().command_queue_changed().wait_after(queue_epoch) => {
                    queue_epoch = store.events().command_queue_changed().epoch();
                    let latest_seq = latest_command_queue_seq(&store).await?;
                    if latest_seq > last_pushed_queue_seq {
                        last_pushed_queue_seq = latest_seq;
                        write_gateway_stream_frame(
                            &mut writer,
                            &GatewayStreamFrame::QueueChanged { latest_seq },
                        )
                        .await
                        .map_err(|e| NexusError::Internal(format!("gateway stream write queue.changed: {e}")))?;
                    }
                }
            }
        }
    }
}

async fn latest_command_queue_seq(store: &Store) -> Result<i64> {
    let mut rows = store
        .identity_conn()
        .query("SELECT COALESCE(MAX(seq), 0) FROM command_intent_events", ())
        .await
        .map_err(|e| NexusError::Store(format!("read latest command_intent_events seq: {e}")))?;
    match rows
        .next()
        .await
        .map_err(|e| NexusError::Store(format!("next command_intent_events seq: {e}")))?
    {
        Some(row) => row
            .get::<i64>(0)
            .map_err(|e| NexusError::Store(format!("decode command_intent_events seq: {e}"))),
        None => Ok(0),
    }
}

async fn send_projection_batch<W>(
    writer: &mut W,
    publisher: &GatewayStreamPublisher,
) -> Result<Option<i64>>
where
    W: AsyncWrite + Unpin,
{
    let replay = publisher.projection_replay_batch();
    let mut sent_through = None;
    if let Some(gap) = replay.gap {
        sent_through = Some(gap.through_seq);
        write_gateway_stream_frame(writer, &GatewayStreamFrame::ProjectionGap { gap })
            .await
            .map_err(|e| {
                NexusError::Internal(format!("gateway stream write projection gap: {e}"))
            })?;
    }
    for event in replay.events {
        sent_through = Some(event.seq);
        write_gateway_stream_frame(writer, &GatewayStreamFrame::Projection { event })
            .await
            .map_err(|e| NexusError::Internal(format!("gateway stream write projection: {e}")))?;
    }
    Ok(sent_through)
}

#[cfg(unix)]
fn spawn_socket_listener(
    endpoint: GatewayStreamEndpoint,
    store: Arc<Store>,
    publisher: GatewayStreamPublisher,
) -> std::io::Result<JoinHandle<()>> {
    let listener = UnixListener::bind(&endpoint.path)?;
    Ok(tokio::spawn(async move {
        loop {
            let Ok((stream, _addr)) = listener.accept().await else {
                break;
            };
            let store = store.clone();
            let publisher = publisher.clone();
            let token = endpoint.token.clone();
            let daemon_boot_id = endpoint.daemon_boot_id.clone();
            tokio::spawn(async move {
                let _ = serve_gateway_stream_connection(
                    stream,
                    store,
                    publisher,
                    token,
                    daemon_boot_id,
                )
                .await;
            });
        }
    }))
}

#[cfg(windows)]
fn spawn_socket_listener(
    endpoint: GatewayStreamEndpoint,
    store: Arc<Store>,
    publisher: GatewayStreamPublisher,
) -> std::io::Result<JoinHandle<()>> {
    let name = endpoint.path.to_string_lossy().into_owned();
    let first = crate::daemon::win_pipe_security::create_owner_only_pipe(&name, true)?;
    Ok(tokio::spawn(async move {
        let mut server = first;
        loop {
            if server.connect().await.is_err() {
                return;
            }
            let connected = server;
            let next = match crate::daemon::win_pipe_security::create_owner_only_pipe(&name, false) {
                Ok(next) => next,
                Err(_) => return,
            };
            let store = store.clone();
            let publisher = publisher.clone();
            let token = endpoint.token.clone();
            let daemon_boot_id = endpoint.daemon_boot_id.clone();
            tokio::spawn(async move {
                let _ = serve_gateway_stream_connection(
                    connected,
                    store,
                    publisher,
                    token,
                    daemon_boot_id,
                )
                .await;
            });
            server = next;
        }
    }))
}

fn write_gateway_stream_endpoint_manifest(endpoint: &GatewayStreamEndpoint) -> std::io::Result<()> {
    let path = gateway_stream_endpoint_manifest_path();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("json.tmp-{}", std::process::id()));
    let body = serde_json::to_string_pretty(endpoint)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, format!("{body}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    // Unix rename replaces atomically. Windows does not replace an existing destination, so only
    // that platform needs the bounded remove-before-rename window.
    #[cfg(windows)]
    let _ = std::fs::remove_file(&path);
    std::fs::rename(tmp, path)
}

fn remove_gateway_stream_endpoint_manifest() {
    let _ = std::fs::remove_file(gateway_stream_endpoint_manifest_path());
}

fn gateway_stream_socket_path(daemon_boot_id: &str) -> PathBuf {
    #[cfg(windows)]
    {
        return PathBuf::from(format!(
            r"\\.\pipe\nexus-gateway-stream-{}",
            safe_socket_component(daemon_boot_id)
        ));
    }
    #[cfg(not(windows))]
    runtime_dir().join(format!(
        "nexus-gateway-stream-{}.sock",
        safe_socket_component(daemon_boot_id)
    ))
}

fn runtime_dir() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

#[cfg(unix)]
fn cleanup_socket_path(path: &PathBuf) {
    let _ = std::fs::remove_file(path);
}

#[cfg(not(unix))]
fn cleanup_socket_path(_path: &PathBuf) {}

fn safe_socket_component(value: &str) -> String {
    value
        .chars()
        .map(|ch| match ch {
            '/' | ':' | '.' | '\\' => '-',
            other => other,
        })
        .collect()
}

async fn write_json_frame<W, T>(writer: &mut W, value: &T) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = serde_json::to_vec(value).map_err(invalid_data)?;
    if payload.len() > MAX_FRAME_LEN {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("gateway stream frame too large: {}", payload.len()),
        ));
    }
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(&payload).await?;
    writer.flush().await
}

async fn read_json_frame<R, T>(reader: &mut R) -> std::io::Result<T>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let len = reader.read_u32().await? as usize;
    if len > MAX_FRAME_LEN {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("gateway stream frame too large: {len}"),
        ));
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await?;
    serde_json::from_slice(&payload).map_err(invalid_data)
}

fn invalid_data(error: serde_json::Error) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}

async fn send_catchup<W>(
    writer: &mut W,
    store: &Store,
    publisher: &GatewayStreamPublisher,
    daemon_boot_id: &str,
    sub: &GatewayStreamSubscription,
) -> Result<i64>
where
    W: AsyncWrite + Unpin,
{
    let mut last_id = sub.after_id;
    match sub.lane {
        GatewayStreamLane::TurnObservation => {
            // Empty handshake only: no store reads, replay or cursor advancement.
            last_id = 0;
            write_gateway_stream_frame(
                writer,
                &GatewayStreamFrame::CatchupEnd {
                    lane: sub.lane,
                    session_id: sub.session_id.clone(),
                    daemon_boot_id: daemon_boot_id.to_string(),
                    after_id: 0,
                    evicted_through: None,
                },
            )
            .await
            .map_err(|e| {
                NexusError::Internal(format!("gateway stream write observation boundary: {e}"))
            })?;
        }
        GatewayStreamLane::Agent => {
            let (rows, evicted_through) = StreamEvents::new(store)
                .since_with_eviction(&SessionId(sub.session_id.clone()), sub.after_id)
                .await?;
            if sub.after_id > 0
                && evicted_through.is_some_and(|evicted_id| evicted_id > sub.after_id)
            {
                write_gateway_stream_frame(
                    writer,
                    &GatewayStreamFrame::Gap {
                        lane: GatewayStreamLane::Agent,
                        session_id: sub.session_id.clone(),
                        after_id: sub.after_id,
                        retry: "store".to_string(),
                    },
                )
                .await
                .map_err(|e| {
                    NexusError::Internal(format!("gateway stream write agent gap: {e}"))
                })?;
            }
            for row in rows {
                let kind = parse_agent_update_kind(&row.kind)?;
                let data = decode_agent_catchup_data(&row);
                last_id = row.id;
                write_gateway_stream_frame(
                    writer,
                    &GatewayStreamFrame::AgentUpdate {
                        session_id: row.session_id,
                        stream_event_id: row.id,
                        kind,
                        data,
                    },
                )
                .await
                .map_err(|e| NexusError::Internal(format!("gateway stream write catch-up: {e}")))?;
            }
            write_gateway_stream_frame(
                writer,
                &GatewayStreamFrame::CatchupEnd {
                    lane: GatewayStreamLane::Agent,
                    session_id: sub.session_id.clone(),
                    daemon_boot_id: daemon_boot_id.to_string(),
                    after_id: last_id,
                    evicted_through,
                },
            )
            .await
            .map_err(|e| {
                NexusError::Internal(format!("gateway stream write agent catch-up end: {e}"))
            })?;
        }
        GatewayStreamLane::Raw => {
            write_gateway_stream_frame(
                writer,
                &GatewayStreamFrame::Gap {
                    lane: GatewayStreamLane::Raw,
                    session_id: sub.session_id.clone(),
                    after_id: sub.after_id,
                    retry: "store".to_string(),
                },
            )
            .await
            .map_err(|e| NexusError::Internal(format!("gateway stream write raw gap: {e}")))?;
            write_gateway_stream_frame(
                writer,
                &GatewayStreamFrame::CatchupEnd {
                    lane: GatewayStreamLane::Raw,
                    session_id: sub.session_id.clone(),
                    daemon_boot_id: daemon_boot_id.to_string(),
                    after_id: last_id,
                    evicted_through: None,
                },
            )
            .await
            .map_err(|e| {
                NexusError::Internal(format!("gateway stream write raw catch-up end: {e}"))
            })?;
        }
        GatewayStreamLane::DeveloperEvent => {
            let replay = publisher
                .tool_call_events()
                .subscribe_tool_calls(&SessionId(sub.session_id.clone()), sub.after_id)
                .replay;
            if replay.gap.is_some() {
                write_gateway_stream_frame(
                    writer,
                    &GatewayStreamFrame::Gap {
                        lane: GatewayStreamLane::DeveloperEvent,
                        session_id: sub.session_id.clone(),
                        after_id: sub.after_id,
                        retry: "ephemeral".to_string(),
                    },
                )
                .await
                .map_err(|e| {
                    NexusError::Internal(format!("gateway stream write developer-event gap: {e}"))
                })?;
            }
            for event in replay.events {
                last_id = event.seq;
                write_gateway_stream_frame(
                    writer,
                    &GatewayStreamFrame::DeveloperEvent {
                        session_id: sub.session_id.clone(),
                        event,
                    },
                )
                .await
                .map_err(|e| {
                    NexusError::Internal(format!(
                        "gateway stream write developer-event catch-up: {e}"
                    ))
                })?;
            }
        }
    }
    Ok(last_id)
}

pub(crate) fn decode_agent_catchup_data(row: &nexus_store::repos::StreamEventRow) -> Value {
    let mut data = serde_json::from_str::<Value>(&row.data).unwrap_or_else(|_| json!({}));
    if let Some(obj) = data.as_object_mut() {
        obj.remove("standaloneSettlement");
    }
    stamp_stream_event_id(&mut data, row.id);
    stamp_created_at(&mut data, row.created_at);
    data
}

fn stamp_stream_event_id(data: &mut Value, stream_event_id: i64) {
    if let Value::Object(object) = data {
        object.insert("streamEventId".to_string(), json!(stream_event_id));
    }
}

fn stamp_created_at(data: &mut Value, created_at: i64) {
    if created_at <= 0 {
        return;
    }
    if let Value::Object(object) = data {
        let has_ts = object
            .get("createdAt")
            .or_else(|| object.get("created_at"))
            .and_then(|v| v.as_i64().or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok())))
            .is_some_and(|v| v > 0);
        if !has_ts {
            object.insert("createdAt".to_string(), json!(created_at));
        }
    }
}

fn parse_agent_update_kind(kind: &str) -> Result<AgentUpdateKind> {
    serde_json::from_value(json!(kind))
        .map_err(|e| NexusError::Internal(format!("unknown agent.update kind {kind:?}: {e}")))
}

#[derive(Default)]
struct SubscriptionSet {
    by_key: HashMap<(GatewayStreamLane, String), i64>,
}

impl SubscriptionSet {
    fn insert(&mut self, sub: GatewayStreamSubscription) {
        self.by_key.insert((sub.lane, sub.session_id), sub.after_id);
    }

    fn remove(&mut self, lane: GatewayStreamLane, session_id: &str) {
        self.by_key.remove(&(lane, session_id.to_string()));
    }

    fn set_after(&mut self, lane: GatewayStreamLane, session_id: &str, after_id: i64) {
        if let Some(current) = self.by_key.get_mut(&(lane, session_id.to_string())) {
            *current = after_id;
        }
    }

    fn matches(&mut self, frame: &GatewayStreamFrame) -> bool {
        match frame {
            GatewayStreamFrame::TurnObservation { session_id, .. }
            | GatewayStreamFrame::NativeQueueState { session_id, .. } => self
                .by_key
                .contains_key(&(GatewayStreamLane::TurnObservation, session_id.clone())),
            GatewayStreamFrame::AgentUpdate {
                session_id,
                stream_event_id,
                ..
            } => self.advance_if_subscribed(GatewayStreamLane::Agent, session_id, *stream_event_id),
            GatewayStreamFrame::TextPreview { session_id, .. }
            | GatewayStreamFrame::TextPreviewClear { session_id, .. } => self
                .by_key
                .contains_key(&(GatewayStreamLane::Agent, session_id.clone())),
            GatewayStreamFrame::Raw {
                session_id,
                stream_raw_id,
                ..
            } => self.advance_if_subscribed(GatewayStreamLane::Raw, session_id, *stream_raw_id),
            GatewayStreamFrame::DeveloperEvent { session_id, event } => {
                self.advance_if_subscribed(GatewayStreamLane::DeveloperEvent, session_id, event.seq)
            }
            _ => false,
        }
    }

    fn advance_if_subscribed(
        &mut self,
        lane: GatewayStreamLane,
        session_id: &str,
        row_id: i64,
    ) -> bool {
        let Some(after_id) = self.by_key.get_mut(&(lane, session_id.to_string())) else {
            return false;
        };
        if row_id <= *after_id {
            return false;
        }
        *after_id = row_id;
        true
    }

    fn gap_frames(&self) -> Vec<GatewayStreamFrame> {
        self.by_key
            .iter()
            .map(|((lane, session_id), after_id)| GatewayStreamFrame::Gap {
                lane: *lane,
                session_id: session_id.clone(),
                after_id: *after_id,
                retry: if matches!(
                    *lane,
                    GatewayStreamLane::DeveloperEvent | GatewayStreamLane::TurnObservation
                ) {
                    "ephemeral".to_string()
                } else {
                    "store".to_string()
                },
            })
            .collect()
    }
}

const MAX_BACKUP_SPOOL_BYTES: u64 = 16 * 1024 * 1024;

type BackupSpoolKey = (String, String, String);

enum BackupSpoolCmd {
    Append {
        key: BackupSpoolKey,
        path: PathBuf,
        line: String,
        agent: Option<String>,
    },
    Prune {
        key: BackupSpoolKey,
        path: PathBuf,
    },
    Flush {
        key: BackupSpoolKey,
        reply: std::sync::mpsc::Sender<Option<String>>,
    },
}

#[derive(Default)]
pub(crate) struct RecordingWriteHealth {
    native: bool,
    last_notice: std::sync::atomic::AtomicI64,
    hub: Arc<std::sync::Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>,
    failures: std::sync::Mutex<HashMap<String, i64>>,
}

impl RecordingWriteHealth {
    pub(crate) fn native(hub: Arc<std::sync::Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>) -> Self {
        Self { native: true, hub, ..Default::default() }
    }

    pub(crate) fn report(&self, session: &str, agent: Option<&str>, failed: bool) {
        self.report_at(session, agent, failed, now());
    }

    fn report_at(&self, session: &str, agent: Option<&str>, failed: bool, timestamp: i64) {
        let Some(hub) = self.hub.lock().unwrap_or_else(|e| e.into_inner()).clone() else {
            return;
        };
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        if failures.contains_key(session) == failed {
            return;
        }
        // The failures lock serializes both incident IDs and snapshot publication.
        use std::sync::atomic::Ordering::Relaxed;
        let created = timestamp.max(self.last_notice.load(Relaxed).saturating_add(1));
        self.last_notice.store(created, Relaxed);
        let (started, severity, reason, message) = if failed {
            if failures.len() >= 1024 {
                if let Some(oldest) = failures
                    .iter()
                    .min_by_key(|(_, t)| **t)
                    .map(|(k, _)| k.clone())
                {
                    failures.remove(&oldest);
                }
            }
            failures.insert(session.to_owned(), created);
            (
                created,
                "error",
                "proxy_backup_write_failed",
                "Chat backup could not save a piece. History may be incomplete.",
            )
        } else {
            let Some(started) = failures.remove(session) else {
                return;
            };
            (
                started,
                "info",
                "proxy_backup_write_resumed",
                "Chat backup writes resumed. Earlier history may still be incomplete.",
            )
        };
        let (source, reason, message) = match (self.native, failed) {
            (false, _) => ("backup", reason, message),
            (true, true) => ("native", "native_recording_write_failed",
                "Chat recording could not save a piece. History may be incomplete."),
            (true, false) => ("native", "native_recording_write_resumed",
                "Chat recording writes resumed. Earlier history may still be incomplete."),
        };
        // Keep independent snapshot heads per chat and source.
        hub.publish_unread_event(
            "system",
            &format!("recording:{source}:{session}"),
            json!({
                "action":"recording_fallback_notice", "sessionId":session, "agentId":agent,
                "reason":reason, "message":message, "severity":severity,
                "createdAt":created, "startedAt":started
            }),
            created,
        );
    }
}

#[derive(Clone)]
struct BackupSpoolWriter {
    health: Arc<RecordingWriteHealth>,
    tx: std::sync::mpsc::Sender<BackupSpoolCmd>,
    errors: Arc<std::sync::Mutex<HashMap<BackupSpoolKey, String>>>,
}

impl BackupSpoolWriter {
    #[cfg(test)]
    fn spawn() -> Self {
        Self::with_events(Default::default())
    }

    fn with_events(hub: Arc<std::sync::Mutex<Option<Arc<crate::daemon::core_events::CoreEventHub>>>>) -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<BackupSpoolCmd>();
        let errors: Arc<std::sync::Mutex<HashMap<BackupSpoolKey, String>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let worker_errors = Arc::clone(&errors);
        let health = Arc::new(RecordingWriteHealth { hub, ..Default::default() });
        let worker_health = health.clone();
        let _ = std::thread::Builder::new()
            .name("nexus-backup-spool".into())
            .spawn(move || {
                while let Ok(cmd) = rx.recv() {
                    match cmd {
                        BackupSpoolCmd::Append { key, path, line, agent } => {
                            let result = append_backup_spool_line(&path, &line);
                            worker_health.report(&key.0, agent.as_deref(), result.is_err());
                            if let Err(err) = result {
                                tracing::warn!(
                                    target: "nexus::pact_recorder",
                                    event = "pact.backup_spool_write_failed",
                                    session_id = %key.0,
                                    helper_id = %key.1,
                                    turn_id = %key.2,
                                    path = %path.display(),
                                    %err,
                                    "failed writing backup piece to proxy backup spool"
                                );
                                worker_errors
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(key, err);
                            }
                        }
                        BackupSpoolCmd::Prune { key, path } => {
                            if let Err(err) =
                                prune_backup_spool_file(&path, &key.0, Some(&key.1), Some(&key.2))
                            {
                                tracing::warn!(
                                    target: "nexus::pact_recorder",
                                    event = "pact.backup_spool_prune_failed",
                                    session_id = %key.0,
                                    helper_id = %key.1,
                                    turn_id = %key.2,
                                    path = %path.display(),
                                    %err,
                                    "failed pruning completed turn from proxy backup spool"
                                );
                            } else {
                                // Clear only the pruned turn's error — never another turn's failure.
                                worker_errors
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&key);
                            }
                        }
                        BackupSpoolCmd::Flush { key, reply } => {
                            let err = worker_errors
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get(&key)
                                .cloned();
                            let _ = reply.send(err);
                        }
                    }
                }
            });
        Self { tx, errors, health }
    }

    #[cfg(test)]
    fn append(&self, key: BackupSpoolKey, path: PathBuf, line: String) {
        self.append_for_agent(key, path, line, None);
    }

    fn append_for_agent(&self, key: BackupSpoolKey, path: PathBuf, line: String, agent: Option<String>) {
        if let Err(err) = self.tx.send(BackupSpoolCmd::Append {
            key: key.clone(),
            path,
            line,
            agent,
        }) {
            self.record_error(key, format!("backup spool writer closed: {err}"));
        }
    }

    fn prune(&self, key: BackupSpoolKey, path: PathBuf) {
        if let Err(err) = self.tx.send(BackupSpoolCmd::Prune {
            key: key.clone(),
            path,
        }) {
            self.record_error(key, format!("backup spool writer closed: {err}"));
        }
    }

    fn record_error(&self, key: BackupSpoolKey, err: String) {
        self.health.report(&key.0, None, true);
        tracing::error!(event="pact.backup_spool_write_failed",session_id=%key.0,%err,"Private backup writer failed");
        self.errors
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, err);
    }

    fn flush_turn_error(&self, key: BackupSpoolKey) -> Option<String> {
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        if self
            .tx
            .send(BackupSpoolCmd::Flush {
                key: key.clone(),
                reply: reply_tx,
            })
            .is_err()
        {
            return Some(
                self.errors
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&key)
                    .cloned()
                    .unwrap_or_else(|| "backup spool writer closed".to_string()),
            );
        }
        match reply_rx.recv() {
            Ok(err) => err,
            Err(_) => Some("backup spool writer closed".to_string()),
        }
    }
}

fn sanitize_backup_spool_session_id(session_id: &str) -> String {
    session_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

const BACKUP_HEADER: &[u8] = b"{\"version\":1}\n";

/// Never deserialize, append to, or compact a file from an unknown writer.
fn checked_backup_file(path: &Path) -> std::result::Result<Option<std::fs::File>, String> {
    use std::io::Read;
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("open backup: {err}")),
    };
    let mut header = [0u8; BACKUP_HEADER.len()];
    if file.read_exact(&mut header).is_err() || header.as_slice() != BACKUP_HEADER {
        tracing::error!(path = %path.display(), "Unknown or missing proxy backup version. File left untouched");
        return Err("unknown or missing proxy backup version".into());
    }
    Ok(Some(file))
}

pub(crate) fn read_backup_spool(path: &Path) -> std::result::Result<Option<String>, String> {
    use std::io::Read;
    let Some(file) = checked_backup_file(path)? else { return Ok(None) };
    let mut body = String::new();
    file.take(MAX_BACKUP_SPOOL_BYTES + 1).read_to_string(&mut body)
        .map_err(|e| format!("read backup: {e}"))?;
    if body.len() as u64 + BACKUP_HEADER.len() as u64 > MAX_BACKUP_SPOOL_BYTES {
        return Err("backup exceeds byte limit".into());
    }
    Ok(Some(body))
}

fn append_backup_spool_line(path: &Path, line: &str) -> std::result::Result<(), String> {
    let dir = path
        .parent()
        .ok_or_else(|| "backup spool path missing parent directory".to_string())?;
    std::fs::create_dir_all(dir).map_err(|e| format!("create spool dir: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod spool dir: {e}"))?;
    }
    let existing = checked_backup_file(path)?;
    let existing_len = match &existing {
        Some(file) => file.metadata().map_err(|e| format!("stat backup: {e}"))?.len(),
        None => BACKUP_HEADER.len() as u64,
    };
    if existing_len.saturating_add(line.len() as u64 + 1) > MAX_BACKUP_SPOOL_BYTES {
        return Err(format!(
            "backup spool reached {MAX_BACKUP_SPOOL_BYTES} byte limit"
        ));
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(existing.is_none()).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path).map_err(|e| format!("open spool file: {e}"))?;
    use std::io::Write;
    if existing.is_none() {
        file.write_all(BACKUP_HEADER).map_err(|e| format!("write backup header: {e}"))?;
    }
    writeln!(file, "{line}").map_err(|e| format!("write spool line: {e}"))
}

#[derive(Default)]
struct PendingBackup {
    agent: Option<String>,
    turns: std::collections::HashSet<(String,String)>,
    unassigned: usize,
}

fn pending_backups(dir: &Path, session: Option<&str>) -> HashMap<String,PendingBackup> {
    let mut pending = HashMap::<String,PendingBackup>::new();
    let files = match std::fs::read_dir(dir) {
        Ok(files) => files,
        Err(err) => {
            if err.kind()!=std::io::ErrorKind::NotFound { tracing::error!(%err,"Cannot list chat backups"); }
            return pending;
        }
    };
    for file in files.flatten() {
        let path = file.path();
        if path.extension().and_then(|ext|ext.to_str())!=Some("jsonl")
            || !file.file_type().is_ok_and(|ty|ty.is_file())
            || session.is_some_and(|sid| path.file_stem().and_then(|s|s.to_str())!=Some(sanitize_backup_spool_session_id(sid).as_str())) {
            continue;
        }
        let contents = match read_backup_spool(&path) {
            Ok(Some(body)) => body,
            Ok(None) => continue,
            Err(err) => { tracing::error!(%err,path=%path.display(),"Could not count pending chat backup"); continue; }
        };
        for line in contents.lines() {
            let row = serde_json::from_str::<Value>(line).unwrap_or_default();
            let sid = row["sessionId"].as_str().unwrap_or_else(||path.file_stem().and_then(|s|s.to_str()).unwrap_or("unknown"));
            if session.is_some_and(|s|s!=sid) {continue}
            let pending = pending.entry(sid.to_owned()).or_default();
            if pending.agent.is_none() {pending.agent=row["agentId"].as_str().map(str::to_owned);}
            match (row["helperId"].as_str(), row["turnId"].as_str()) {
                (Some(helper),Some(turn)) if !turn.is_empty()=>{pending.turns.insert((helper.into(),turn.into()));}
                _=>pending.unassigned+=1,
            }
        }
    }
    pending
}

fn prune_backup_spool_file(
    path: &Path,
    completed_session_id: &str,
    completed_helper_id: Option<&str>,
    completed_turn_id: Option<&str>,
) -> std::result::Result<(), String> {
    // Never delete the entire session file when no exact completed turn id is provided.
    let Some(completed_turn) = completed_turn_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let Some(completed_helper) = completed_helper_id else {
        return Ok(());
    };
    let Some(contents) = read_backup_spool(path)? else { return Ok(()) };
    let kept: Vec<&str> = contents
        .lines()
        .filter(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return false;
            }
            let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
                // Preserve unparseable/uncertain rows rather than silently dropping them.
                return true;
            };
            let Some(row_helper) = val.get("helperId").and_then(serde_json::Value::as_str) else {
                // Preserve rows lacking explicit helperId ownership.
                return true;
            };
            let Some(row_turn) = val.get("turnId").and_then(serde_json::Value::as_str) else {
                return true;
            };
            // A delayed scoped event is outside the acknowledged numbered range.
            if val["data"]["lateAfterEnd"] == true || val["data"]["scopedAfterEnd"] == true {
                return true;
            }
            !(val["sessionId"] == completed_session_id
                && row_helper == completed_helper
                && row_turn == completed_turn)
        })
        .collect();
    if kept.is_empty() {
        match std::fs::remove_file(path) {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(format!("remove empty spool file: {err}")),
        }
    }
    let tmp = path.with_extension("jsonl.tmp");
    let body = format!("{}\n", kept.join("\n"));
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(&tmp).map_err(|e| format!("open spool tmp: {e}"))?;
    use std::io::Write;
    f.write_all(BACKUP_HEADER).and_then(|_| f.write_all(body.as_bytes()))
        .map_err(|e| format!("write spool tmp: {e}"))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename spool tmp: {e}"))
}

#[cfg(test)]
mod backup_spool_tests {
    use super::{append_backup_spool_line, prune_backup_spool_file};
    use serde_json::json;

    #[test]
    fn unknown_backup_header_prevents_read_append_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("backup.jsonl");
        for header in ["", "{\"version\":99}\n"] {
            let contents = format!("{header}{}\n", json!({"sessionId":"s","helperId":"","turnId":"t"}));
            std::fs::write(&path, &contents).unwrap();
            assert!(super::read_backup_spool(&path).is_err());
            assert!(append_backup_spool_line(&path, "{}").is_err());
            assert!(prune_backup_spool_file(&path,"s",Some(""),Some("t")).is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), contents);
        }
    }

    #[test]
    fn backup_spool_prunes_completed_turn_and_removes_empty_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s_test.jsonl");
        let lines = [
            json!({"sessionId": "s_test", "helperId": "", "turnId": "t_done", "kind": "Text", "createdAtMs": 1, "data": {"text": "ok"}}),
            json!({"sessionId": "s_test", "helperId": "", "turnId": "t_done", "kind": "TurnEnd", "createdAtMs": 2, "data": {"turnId": "t_done"}}),
            json!({"sessionId": "s_test", "helperId": "", "turnId": "t_open", "kind": "Text", "createdAtMs": 3, "data": {"text": "still open"}}),
            json!({"sessionId": "s_test", "helperId": "helper_1", "turnId": "t_done", "kind": "Text", "createdAtMs": 4, "data": {"text": "helper same id"}}),
        ];
        for v in &lines {
            append_backup_spool_line(&path, &serde_json::to_string(v).unwrap()).unwrap();
        }

        prune_backup_spool_file(&path, "another_session", Some(""), Some("t_done")).unwrap();
        assert!(std::fs::read_to_string(&path).unwrap().contains("\"ok\""));

        // Missing turnId MUST never delete the session spool file.
        prune_backup_spool_file(&path, "s_test", Some(""), None).unwrap();
        assert!(path.exists());

        // Pruning main `t_done` keeps main `t_open` AND helper_1's same-ID `t_done` intact.
        prune_backup_spool_file(&path, "s_test", Some(""), Some("t_done")).unwrap();
        let remaining = std::fs::read_to_string(&path).unwrap();
        assert!(remaining.contains("still open"));
        assert!(remaining.contains("helper same id"));
        assert!(!remaining.contains("\"ok\""));

        // Pruning remaining exact tuples removes the spool file completely.
        prune_backup_spool_file(&path, "s_test", Some(""), Some("t_open")).unwrap();
        prune_backup_spool_file(&path, "s_test", Some("helper_1"), Some("t_done")).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn backup_spool_reports_write_failure_explicitly() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("not_a_dir");
        std::fs::write(&blocker, b"file").unwrap();
        let impossible_path = blocker.join("s_test.jsonl");
        let err = append_backup_spool_line(&impossible_path, r#"{"turnId":"t_1"}"#)
            .expect_err("write failure must surface Err");
        assert!(err.contains("create spool dir"), "unexpected error: {err}");
    }

    #[test]
    fn oversized_first_line_rejected_on_absent_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.jsonl");
        let oversized = "x".repeat(super::MAX_BACKUP_SPOOL_BYTES as usize + 1);
        let err = append_backup_spool_line(&path, &oversized)
            .expect_err("oversized first line must be rejected even when file is absent");
        assert!(err.contains("byte limit"), "unexpected error: {err}");
        assert!(!path.exists());
    }

    #[test]
    fn fifo_writer_preserves_order_across_concurrent_append_and_prune() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s_fifo.jsonl");
        let writer = super::BackupSpoolWriter::spawn();
        let key_a = ("s_fifo".to_string(), "".to_string(), "t_a".to_string());
        let key_b = ("s_fifo".to_string(), "".to_string(), "t_b".to_string());
        for seq in 0..20 {
            writer.append(
                key_a.clone(),
                path.clone(),
                serde_json::to_string(&json!({"sessionId": "s_fifo", "helperId": "", "turnId": "t_a", "seq": seq})).unwrap(),
            );
        }
        writer.prune(key_a.clone(), path.clone());
        for seq in 0..20 {
            writer.append(
                key_b.clone(),
                path.clone(),
                serde_json::to_string(&json!({"sessionId": "s_fifo", "helperId": "", "turnId": "t_b", "seq": seq})).unwrap(),
            );
        }
        assert!(writer.flush_turn_error(key_b).is_none());
        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.as_bytes().starts_with(super::BACKUP_HEADER));
        let seqs: Vec<i64> = contents
            .lines().skip(1)
            .map(|l| {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                assert_eq!(v["turnId"], "t_b");
                v["seq"].as_i64().unwrap()
            })
            .collect();
        assert_eq!(seqs, (0..20).collect::<Vec<_>>());
    }

    #[test]
    fn repeated_backup_failure_in_one_millisecond_replaces_resumed_snapshot() {
        use crate::daemon::core_events::{CoreEventFilter, CoreEventHub, EVENT_LIVE_UNREAD};
        let hub = std::sync::Arc::new(CoreEventHub::new());
        let health = super::RecordingWriteHealth::default();
        *health.hub.lock().unwrap() = Some(hub.clone());
        for (failed, created, started) in [(true, 100, 100), (false, 101, 100), (true, 102, 102)] {
            health.report_at("s", None, failed, 100);
            let (_, snapshot) = hub.subscribe(CoreEventFilter {
                events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
                ..Default::default()
            });
            assert_eq!(snapshot.channel_heads.len(), 1);
            let head = &snapshot.channel_heads[0];
            assert_eq!(head["createdAt"], created);
            assert_eq!(head["startedAt"], started);
            assert_eq!(head["severity"], if failed { "error" } else { "info" });
        }
    }

    #[tokio::test]
    async fn full_backup_warns_once_per_session_and_resumes_only_on_write() {
        use crate::daemon::core_events::{
            CoreEventFilter, CoreEventHub, SubscriberDelivery, EVENT_LIVE_UNREAD,
        };
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().unwrap();
        let hub = Arc::new(CoreEventHub::new());
        let filter = || CoreEventFilter {
            events: [EVENT_LIVE_UNREAD.to_string()].into_iter().collect(),
            ..Default::default()
        };
        let (sub, _) = hub.subscribe(filter());
        let writer = super::BackupSpoolWriter::with_events(Arc::new(Mutex::new(Some(hub.clone()))));
        let path = dir.path().join("full.jsonl");
        append_backup_spool_line(&path, "{}").unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let len = file.metadata().unwrap().len();
        file.set_len(super::MAX_BACKUP_SPOOL_BYTES).unwrap();
        for sid in ["a", "a", "b"] {
            let key = (sid.to_string(), String::new(), "turn".to_string());
            writer.append_for_agent(key.clone(), path.clone(), "{}".into(), Some("agent".into()));
            assert!(writer.flush_turn_error(key).unwrap().contains("byte limit"));
        }
        let (_, snapshot) = hub.subscribe(filter());
        assert_eq!(snapshot.channel_heads.len(), 2);
        file.set_len(len).unwrap();
        let key = ("a".to_string(), String::new(), "next".to_string());
        writer.append_for_agent(key.clone(), path.clone(), "{}".into(), Some("agent".into()));
        assert!(writer.flush_turn_error(key).is_none());
        let mut start = None;
        for (sid, reason) in [
            ("a", "proxy_backup_write_failed"),
            ("b", "proxy_backup_write_failed"),
            ("a", "proxy_backup_write_resumed"),
        ] {
            let SubscriberDelivery::Frame { frame, .. } =
                tokio::time::timeout(std::time::Duration::from_secs(2), sub.next())
                    .await
                    .unwrap()
            else {
                panic!("missing notice")
            };
            assert_eq!(frame.data["sessionId"], sid);
            assert_eq!(frame.data["agentId"], "agent");
            assert_eq!(frame.data["reason"], reason);
            if sid == "a" {
                let ts = frame.data["startedAt"].as_i64().unwrap();
                assert_eq!(*start.get_or_insert(ts), ts);
            }
        }
    }

    #[test]
    fn prune_turn_a_does_not_clear_turn_b_write_error_and_closed_writer_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s_err.jsonl");
        let writer = super::BackupSpoolWriter::spawn();
        let key_a = ("s_err".to_string(), "".to_string(), "t_a".to_string());
        let key_b = ("s_err".to_string(), "".to_string(), "t_b".to_string());
        writer.append(
            key_a.clone(),
            path.clone(),
            serde_json::to_string(&json!({"sessionId": "s_err", "helperId": "", "turnId": "t_a", "seq": 1})).unwrap(),
        );
        // Oversized append for turn B fails at cap.
        let oversized = "x".repeat(super::MAX_BACKUP_SPOOL_BYTES as usize + 1);
        writer.append(key_b.clone(), path.clone(), oversized);
        // Pruning turn A succeeds and MUST NOT clear turn B's recorded write error.
        writer.prune(key_a, path);
        let err = writer
            .flush_turn_error(key_b.clone())
            .expect("turn B write error must survive turn A prune");
        assert!(err.contains("byte limit"), "unexpected error: {err}");

        // Closed writer reports explicit failure rather than returning None.
        let (closed_tx, closed_rx) = std::sync::mpsc::channel();
        drop(closed_rx);
        let closed = super::BackupSpoolWriter {
            health: Default::default(),
            tx: closed_tx,
            errors: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        };
        let closed_err = closed
            .flush_turn_error(key_b)
            .expect("closed writer must report failure");
        assert!(closed_err.contains("closed"), "unexpected error: {closed_err}");
    }
}
