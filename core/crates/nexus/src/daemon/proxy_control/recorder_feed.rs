//! Direct Core client for `nexus-proxy`'s private disk-spooled recorder feed.
//!
//! Connects to the Unix domain socket (or owner-only Windows named pipe) advertised in
//! `<NEXUS_HOME>/runtime/proxy-recorder-feed-endpoint.json`, authenticates with the private
//! token, assembles Stage 3/4/5 frames per `exchangeId`, hands completed exchanges to a
//! program-specific adapter handler, persists resulting `"seen"` pieces durably via
//! [`PactRecorderFeeder::observe_seen_durable`], and sends `{ "ack": spoolSeq }` ONLY AFTER
//! durable commit across the safe-ack watermark of all open exchanges.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use nexus_contracts::{AgentUpdateKind, SessionId};
use nexus_harness_core::wire::{
    content_encoding_from_headers, decompress_body, AdapterLaneState, ExchangeCaller,
    ModelExchangeAdapter, PromptOriginRef, RawProxyExchange, DEFAULT_MAX_DECOMPRESSED_BYTES,
    UNKNOWN_FIELD,
};
use nexus_store::Store;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use crate::daemon::pact_recorder::PactRecorderFeeder;

/// Filename written under `<NEXUS_HOME>/runtime/` advertising the proxy's private recorder feed.
pub const RECORDER_FEED_ENDPOINT_FILENAME: &str = "proxy-recorder-feed-endpoint.json";

/// Durable cursor file written under `<NEXUS_HOME>/runtime/` tracking the highest safely
/// acknowledged `spoolSeq` for the current proxy instance.
pub const RECORDER_FEED_CURSOR_FILENAME: &str = "proxy-recorder-feed-cursor.json";

/// Durable adapter lane & replay-dedup state written atomically with mode `0600` before
/// acknowledging `spoolSeq` so a Core daemon restart mid-turn resumes `pending_tool_call_ids`,
/// `active_turn_id`, `active_turn_client_message_id`, `active_turn_piece_seq`, and
/// `consumed_client_message_ids` without losing continuity.
pub const RECORDER_FEED_STATE_FILENAME: &str = "proxy-recorder-feed-state.json";

const PROTOCOL_VERSION: u64 = 1;
const MAX_WIRE_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_ENDPOINT_FILE_BYTES: u64 = 16 * 1024;
const MAX_STATE_FILE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_TOKEN_FILE_BYTES: u64 = 512;
const MAX_PENDING_EXCHANGES: usize = 256;
const MAX_EXCHANGE_BODY_BYTES: usize = 32 * 1024 * 1024;
const ORPHAN_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(600);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_BACKOFF_MS: &[u64] = &[100, 250, 500, 1_000, 2_000];

/// Connection descriptor written to `<NEXUS_HOME>/runtime/proxy-recorder-feed-endpoint.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RecorderFeedEndpoint {
    pub version: u32,
    pub transport: String,
    pub address: String,
    pub token_path: String,
}

/// Durable cursor persisted atomically before sending `{ "ack": acked_seq }` to the proxy.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RecorderFeedCursor {
    pub version: u32,
    pub instance_id: String,
    pub acked_seq: u64,
}

/// One failed upstream attempt recorded before a retry or terminal exchange end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapturedFailedAttempt {
    pub attempt: u32,
    pub status: u16,
    pub reason: String,
    pub ts_ms: i64,
}

/// Complete captured proxy HTTP exchange assembled from `nexus-proxy` spool frames.
#[derive(Debug, Clone, PartialEq)]
pub struct CapturedProxyExchange {
    pub first_seq: u64,
    pub last_seq: u64,
    pub exchange_id: String,
    pub binding_id: String,
    pub binding: Value,
    pub attempt: u32,
    pub method: String,
    pub path: String,
    pub query: String,
    pub request_headers: Vec<(String, String)>,
    pub request_body: Vec<u8>,
    pub step: Option<Value>,
    pub prompt_refs: Value,
    pub hook_changes: Vec<Value>,
    pub before_headers: Option<Vec<(String, String)>>,
    pub before_body: Option<Vec<u8>>,
    pub failed_attempts: Vec<CapturedFailedAttempt>,
    pub status: Option<u16>,
    pub response_headers: Vec<(String, String)>,
    pub response_chunks: Vec<Vec<u8>>,
    pub response_hook_outcomes: Vec<Value>,
    pub ok: bool,
    pub end_reason: Option<String>,
    pub stopped_by_hook: bool,
    pub truncated: bool,
    pub ts_ms: i64,
}

impl CapturedProxyExchange {
    /// Extract Core's session ID from the proxy binding object, if present.
    pub fn session_id(&self) -> Option<SessionId> {
        self.binding
            .get("sessionId")
            .or_else(|| self.binding.get("session_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| SessionId(s.to_string()))
    }

    /// Extract Core's step number from the forwarded `step` stamp, if present.
    pub fn step_number(&self) -> Option<u64> {
        self.step
            .as_ref()
            .and_then(|s| s.get("stepNumber").or_else(|| s.get("step")))
            .and_then(Value::as_u64)
    }

    /// Extract the binding's harness/program token, if present.
    pub fn program(&self) -> Option<&str> {
        self.binding
            .get("program")
            .or_else(|| self.binding.get("harness"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Explicit binding labels take precedence over per-request child metadata.
    pub fn helper_id(&self) -> Option<&str> {
        self.binding
            .pointer("/labels/helperId")
            .or_else(|| self.binding.pointer("/labels/helper_id"))
            .or_else(|| self.binding.get("helperId"))
            .or_else(|| self.binding.get("helper_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                crate::harness_registry::proxy_helper_id(
                    self.program()?,
                    &self.request_headers,
                )
            })
    }
}

/// One finished piece produced by a [`ProxyExchangeHandler`] ready for [`PactRecorderFeeder::observe_seen_durable`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeedPieceEmission {
    pub session_id: SessionId,
    pub kind: AgentUpdateKind,
    pub data: Value,
    pub exchange_id: String,
    pub attempt: u32,
    pub item_position: usize,
    pub step_number: Option<u64>,
}

const MAX_TRACKED_ADAPTER_LANES: usize = 512;

/// Durable translation record for a completed exchange whose `last_seq` is still above the
/// contiguous proxy ACK watermark (for example `B2` finished while earlier exchange `A` is still
/// open). Reused verbatim on replay so replaying `B2` after a disconnect before `A` closes emits
/// bit-identical `turnId`, `pieceSeq`, tool results, and `invocationId`s instead of re-parsing
/// against an already-finished lane.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StagedExchangeTranslation {
    first_seq: u64,
    last_seq: u64,
    lane_key: String,
    resulting_lane_state: AdapterLaneState,
    session_id: Option<SessionId>,
    helper_id: String,
    turn_id: Option<String>,
    turn_client_message_id: Option<String>,
    tool_call_ids: Vec<String>,
    pieces: Vec<FeedPieceEmission>,
    loss_notice: Option<(String, String, String)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedAdapterHandlerState {
    version: u32,
    #[serde(default)]
    cursor_instance_id: String,
    #[serde(default)]
    cursor_acked_seq: u64,
    next_use_seq: u64,
    /// Adapter lane state strictly at `cursor_acked_seq`.
    lanes: HashMap<String, (u64, AdapterLaneState)>,
    /// Completed-but-unacked exchange translations above `cursor_acked_seq`, keyed by
    /// `"{exchange_id}\0{attempt}"`. Folded into `lanes` and pruned as `cursor_acked_seq` advances.
    #[serde(default)]
    staged_exchanges: HashMap<String, StagedExchangeTranslation>,
}

#[derive(Default)]
struct AdapterHandlerState {
    /// Whether the on-disk checkpoint file existed at `open()`.
    checkpoint_exists: bool,
    /// False if the on-disk checkpoint file was corrupt/unreadable/symlink/oversized; forces
    /// fail-closed refusal instead of silently resuming with defaulted lanes.
    checkpoint_loaded_ok: bool,
    cursor_instance_id: String,
    cursor_acked_seq: u64,
    /// Authoritative lane state strictly at `cursor_acked_seq`.
    lanes: HashMap<String, (u64, AdapterLaneState)>,
    /// Live working lane state (`lanes` + folded `staged_exchanges`).
    live_lanes: HashMap<String, (u64, AdapterLaneState)>,
    staged_exchanges: HashMap<String, StagedExchangeTranslation>,
    next_use_seq: u64,
}

impl AdapterHandlerState {
    fn from_persisted(persisted: PersistedAdapterHandlerState) -> Self {
        let mut st = Self {
            checkpoint_exists: true,
            checkpoint_loaded_ok: true,
            cursor_instance_id: persisted.cursor_instance_id,
            cursor_acked_seq: persisted.cursor_acked_seq,
            lanes: persisted.lanes.clone(),
            live_lanes: persisted.lanes,
            staged_exchanges: persisted.staged_exchanges,
            next_use_seq: persisted.next_use_seq,
        };
        st.rebuild_live_lanes();
        st
    }

    fn fresh_empty() -> Self {
        Self {
            checkpoint_exists: false,
            checkpoint_loaded_ok: true,
            ..Self::default()
        }
    }

    fn corrupt_marker() -> Self {
        Self {
            checkpoint_exists: true,
            checkpoint_loaded_ok: false,
            ..Self::default()
        }
    }

    fn to_persisted(&self) -> PersistedAdapterHandlerState {
        PersistedAdapterHandlerState {
            version: PROTOCOL_VERSION as u32,
            cursor_instance_id: self.cursor_instance_id.clone(),
            cursor_acked_seq: self.cursor_acked_seq,
            next_use_seq: self.next_use_seq,
            lanes: self.lanes.clone(),
            staged_exchanges: self.staged_exchanges.clone(),
        }
    }

    fn rebuild_live_lanes(&mut self) {
        self.live_lanes = self.lanes.clone();
        let mut ordered: Vec<&StagedExchangeTranslation> =
            self.staged_exchanges.values().collect();
        ordered.sort_by_key(|s| (s.last_seq, s.first_seq));
        let mut seq = self.next_use_seq;
        for staged in ordered {
            seq = seq.wrapping_add(1);
            Self::insert_lane_bounded(
                &mut self.live_lanes,
                staged.lane_key.clone(),
                seq,
                staged.resulting_lane_state.clone(),
            );
        }
    }

    fn insert_lane_bounded(
        map: &mut HashMap<String, (u64, AdapterLaneState)>,
        lane_key: String,
        seq: u64,
        state: AdapterLaneState,
    ) {
        if map.len() >= MAX_TRACKED_ADAPTER_LANES && !map.contains_key(&lane_key) {
            // Never evict an active lane (pending tool calls, open turnId, pieceSeq). Among idle
            // lanes, prefer evicting those without consumed prompt IDs first so replay identities
            // survive while prompt rings remain live.
            let evict_key = map
                .iter()
                .filter(|(_, (_, st))| {
                    !st.has_active_turn() && st.consumed_client_message_ids.is_empty()
                })
                .min_by_key(|(_, (used, _))| *used)
                .or_else(|| {
                    map.iter()
                        .filter(|(_, (_, st))| !st.has_active_turn())
                        .min_by_key(|(_, (used, _))| *used)
                })
                .map(|(k, _)| k.clone());
            if let Some(oldest_key) = evict_key {
                map.remove(&oldest_key);
            }
        }
        map.insert(lane_key, (seq, state));
    }

    fn record_commit(
        &mut self,
        exchange_key: Option<String>,
        staged: Option<StagedExchangeTranslation>,
        lane_key: String,
        state: AdapterLaneState,
    ) {
        self.next_use_seq = self.next_use_seq.wrapping_add(1);
        let seq = self.next_use_seq;
        Self::insert_lane_bounded(&mut self.live_lanes, lane_key.clone(), seq, state.clone());
        match (exchange_key, staged) {
            (Some(k), Some(tr)) if tr.last_seq > self.cursor_acked_seq => {
                self.staged_exchanges.insert(k, tr);
            }
            _ => {
                // Direct unit-test call (`last_seq == 0`) or already at/below watermark.
                Self::insert_lane_bounded(&mut self.lanes, lane_key, seq, state);
            }
        }
    }

    fn advance_watermark(&mut self, cursor: &RecorderFeedCursor) {
        let ready_keys: Vec<(u64, u64, String)> = self
            .staged_exchanges
            .iter()
            .filter(|(_, s)| s.last_seq <= cursor.acked_seq)
            .map(|(k, s)| (s.last_seq, s.first_seq, k.clone()))
            .collect();
        let mut ready_keys = ready_keys;
        ready_keys.sort_by_key(|(last_seq, first_seq, _)| (*last_seq, *first_seq));
        for (_, _, k) in ready_keys {
            if let Some(tr) = self.staged_exchanges.remove(&k) {
                self.next_use_seq = self.next_use_seq.wrapping_add(1);
                let seq = self.next_use_seq;
                Self::insert_lane_bounded(
                    &mut self.lanes,
                    tr.lane_key,
                    seq,
                    tr.resulting_lane_state,
                );
            }
        }
        self.cursor_acked_seq = cursor.acked_seq;
        if !cursor.instance_id.is_empty() {
            self.cursor_instance_id = cursor.instance_id.clone();
        }
        self.checkpoint_exists = true;
        self.checkpoint_loaded_ok = true;
        self.rebuild_live_lanes();
    }

    fn reset_watermark(&mut self, cursor: &RecorderFeedCursor) {
        self.lanes.clear();
        self.live_lanes.clear();
        self.staged_exchanges.clear();
        self.cursor_acked_seq = cursor.acked_seq;
        self.cursor_instance_id = cursor.instance_id.clone();
        self.checkpoint_exists = true;
        self.checkpoint_loaded_ok = true;
    }
}

fn staged_exchange_key(exchange_id: &str, attempt: u32) -> String {
    format!("{}\0{}", exchange_id.trim(), attempt.max(1))
}

fn adapter_lane_key(session_id: &SessionId, helper_id: Option<&str>) -> String {
    format!("{}\0{}", session_id.0, helper_id.unwrap_or(""))
}

fn load_adapter_handler_state(path: &Path) -> AdapterHandlerState {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return AdapterHandlerState::fresh_empty();
        }
        Err(err) => {
            tracing::error!(
                target: "nexus::proxy_recorder_feed",
                path = %path.display(),
                %err,
                "failed to stat proxy recorder feed state file; failing closed"
            );
            return AdapterHandlerState::corrupt_marker();
        }
    };
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_STATE_FILE_BYTES {
        tracing::error!(
            target: "nexus::proxy_recorder_feed",
            path = %path.display(),
            len = meta.len(),
            "refusing to load invalid or oversized proxy recorder feed state file; failing closed"
        );
        return AdapterHandlerState::corrupt_marker();
    }
    match std::fs::read(path)
        .ok()
        .and_then(|b| serde_json::from_slice::<PersistedAdapterHandlerState>(&b).ok())
    {
        Some(persisted) => AdapterHandlerState::from_persisted(persisted),
        None => {
            tracing::error!(
                target: "nexus::proxy_recorder_feed",
                path = %path.display(),
                "corrupt proxy recorder feed state file; failing closed instead of defaulting lanes"
            );
            AdapterHandlerState::corrupt_marker()
        }
    }
}

fn serialize_bounded_adapter_state(state: &AdapterHandlerState) -> io::Result<Vec<u8>> {
    let mut persisted = state.to_persisted();
    let mut bytes = serde_json::to_vec(&persisted)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    while bytes.len() > MAX_STATE_FILE_BYTES as usize {
        // Compact oldest idle lanes first; never discard active lanes with open multi-exchange
        // turns or pending tool calls.
        let evict_key = persisted
            .lanes
            .iter()
            .filter(|(_, (_, st))| {
                !st.has_active_turn() && st.consumed_client_message_ids.is_empty()
            })
            .min_by_key(|(_, (used, _))| *used)
            .or_else(|| {
                persisted
                    .lanes
                    .iter()
                    .filter(|(_, (_, st))| !st.has_active_turn())
                    .min_by_key(|(_, (used, _))| *used)
            })
            .map(|(k, _)| k.clone());
        let Some(key) = evict_key else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "adapter handler state ({} bytes) exceeds maximum persisted snapshot size ({} bytes) with active lanes only",
                    bytes.len(),
                    MAX_STATE_FILE_BYTES
                ),
            ));
        };
        persisted.lanes.remove(&key);
        bytes = serde_json::to_vec(&persisted)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }
    Ok(bytes)
}

fn save_adapter_handler_state(path: &Path, state: &AdapterHandlerState) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let bytes = serialize_bounded_adapter_state(state)?;
    let tmp = path.with_file_name(format!(
        ".{RECORDER_FEED_STATE_FILENAME}.{}.tmp",
        uuid::Uuid::new_v4()
    ));
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Transactional dispatch result returned by [`ProxyExchangeHandler`].
///
/// `commit_state` is invoked ONLY AFTER every emitted piece has been durably persisted via
/// [`PactRecorderFeeder::observe_seen_durable`], ensuring a crash or spool-write failure never
/// advances per-session adapter lane state ahead of what was durably committed.
pub struct ExchangeDispatchPlan {
    // Shared with the checkpoint closure. Spool item identities stay stable
    // even when the durable peer won an individual continuation piece.
    omitted: Arc<Mutex<Vec<usize>>>,
    pub pieces: Vec<FeedPieceEmission>,
    pub commit_state: Option<Box<dyn FnOnce() + Send>>,
    /// Session / helper / turn / clientMessageId / toolCallIds metadata for shared durable
    /// ownership checks against native (`"reported"`) turns written while the proxy feed was
    /// disconnected.
    pub session_id: Option<SessionId>,
    pub helper_id: String,
    pub turn_id: Option<String>,
    pub turn_client_message_id: Option<String>,
    pub tool_call_ids: Vec<String>,
    /// Explicit operator-visible loss notice `(session_id, reason, message)` emitted when an
    /// evicted/truncated exchange could not recover any model-turn body.
    pub loss_notice: Option<(String, String, String)>,
}

impl ExchangeDispatchPlan {
    pub fn empty() -> Self {
        Self {
            pieces: Vec::new(),
            omitted: Default::default(),
            commit_state: None,
            session_id: None,
            helper_id: String::new(),
            turn_id: None,
            turn_client_message_id: None,
            tool_call_ids: Vec::new(),
            loss_notice: None,
        }
    }

    pub fn from_pieces(pieces: Vec<FeedPieceEmission>) -> Self {
        Self {
            pieces,
            omitted: Default::default(),
            commit_state: None,
            session_id: None,
            helper_id: String::new(),
            turn_id: None,
            turn_client_message_id: None,
            tool_call_ids: Vec::new(),
            loss_notice: None,
        }
    }
}

/// Pluggable Core translation handler converting a completed [`CapturedProxyExchange`] into
/// recorder pieces for adapted programs (returning an empty plan for programs without an adapter
/// so their native hooks remain the `"reported"` source).
pub trait ProxyExchangeHandler: Send + Sync {
    fn plan_exchange(&self, exchange: &CapturedProxyExchange) -> ExchangeDispatchPlan;

    /// Validate that the handler's persisted lane checkpoint matches the loaded cursor watermark
    /// before resuming a session. Returning `Err` fails closed rather than resuming a nonzero
    /// cursor against defaulted or mismatched lane state.
    fn verify_watermark(&self, _cursor: &RecorderFeedCursor) -> Result<(), String> {
        Ok(())
    }

    /// Reset persisted lane state and watermark when the proxy starts a fresh spool instance
    /// (`lastAckedSeq == 0` with a new `instanceId`).
    fn reset_to_watermark(&self, _cursor: &RecorderFeedCursor) -> io::Result<()> {
        Ok(())
    }

    /// Whether this handler durably checkpoints the proxy cursor together with its lane state in
    /// one atomic file (so the feed client does not split cursor & lane state across two files).
    fn manages_cursor_checkpoint(&self) -> bool {
        false
    }

    /// Durably persist per-lane adapter state and staged translations at `cursor` BEFORE
    /// acknowledging `cursor.acked_seq` to the proxy. Returning `Err` withholds the proxy ACK.
    fn persist_watermark(&self, _cursor: &RecorderFeedCursor) -> io::Result<()> {
        self.persist_state()
    }

    /// Durably persist current adapter state (including any staged out-of-order translations above
    /// the ACK watermark) without advancing the ACK watermark.
    fn persist_state(&self) -> io::Result<()> {
        Ok(())
    }
}

/// No-op handler used when no program exchange adapter is attached yet.
#[derive(Debug, Default, Clone, Copy)]
pub struct PassThroughExchangeHandler;

impl ProxyExchangeHandler for PassThroughExchangeHandler {
    fn plan_exchange(&self, _exchange: &CapturedProxyExchange) -> ExchangeDispatchPlan {
        ExchangeDispatchPlan::empty()
    }
}

/// Harness-blind registry handler that decompresses raw HTTP bodies, dispatches to the
/// registered [`ModelExchangeAdapter`] for `exchange.binding.program`, and commits per-lane
/// `(session_id, helper_id)` [`AdapterLaneState`] only after every emitted piece is durably
/// persisted.
pub struct AdapterRegistryExchangeHandler {
    adapters: HashMap<String, Arc<dyn ModelExchangeAdapter>>,
    state: Arc<Mutex<AdapterHandlerState>>,
    state_path: Option<PathBuf>,
}

impl AdapterRegistryExchangeHandler {
    pub fn new(adapters: Vec<Arc<dyn ModelExchangeAdapter>>) -> Self {
        let mut by_program = HashMap::new();
        for adapter in adapters {
            by_program.insert(adapter.program().to_ascii_lowercase(), adapter);
        }
        Self {
            adapters: by_program,
            state: Arc::new(Mutex::new(AdapterHandlerState::fresh_empty())),
            state_path: None,
        }
    }

    /// Open a persistent adapter registry backed by `<NEXUS_HOME>/runtime/proxy-recorder-feed-state.json`
    /// so active multi-exchange turns (`pending_tool_call_ids`, `active_turn_id`, `pieceSeq`,
    /// `clientMessageId`, `consumed_client_message_ids`) and replay identities survive Core
    /// daemon restarts across acknowledged exchanges.
    pub fn open(nexus_home: &Path, adapters: Vec<Arc<dyn ModelExchangeAdapter>>) -> Self {
        let mut by_program = HashMap::new();
        for adapter in adapters {
            by_program.insert(adapter.program().to_ascii_lowercase(), adapter);
        }
        let state_path = nexus_home
            .join("runtime")
            .join(RECORDER_FEED_STATE_FILENAME);
        let initial = load_adapter_handler_state(&state_path);
        Self {
            adapters: by_program,
            state: Arc::new(Mutex::new(initial)),
            state_path: Some(state_path),
        }
    }

    pub fn has_adapter_for_program(&self, program: &str) -> bool {
        self.adapters
            .contains_key(&program.trim().to_ascii_lowercase())
    }
}

fn parse_prompt_origin_refs(raw: &Value) -> Vec<PromptOriginRef> {
    let Some(arr) = raw.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let client_message_id = obj
            .get("clientMessageId")
            .or_else(|| obj.get("client_message_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let text_sha256 = obj
            .get("textSha256")
            .or_else(|| obj.get("text_sha256"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if client_message_id.is_empty() || text_sha256.is_empty() {
            continue;
        }
        out.push(PromptOriginRef {
            client_message_id,
            text_sha256,
            turn_origin: obj
                .get("turnOrigin")
                .or_else(|| obj.get("turn_origin"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            is_meta: obj
                .get("isMeta")
                .or_else(|| obj.get("is_meta"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
            wakeup_source: obj
                .get("wakeupSource")
                .or_else(|| obj.get("wakeup_source"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
        });
    }
    out
}

fn caller_from_binding(binding: &Value, session_id: &SessionId, program: &str) -> ExchangeCaller {
    let get_str = |keys: &[&str]| -> String {
        for k in keys {
            if let Some(s) = binding.get(*k).and_then(Value::as_str) {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
        }
        UNKNOWN_FIELD.to_string()
    };
    let mut labels = BTreeMap::new();
    if let Some(obj) = binding.get("labels").and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                labels.insert(k.clone(), s.to_string());
            }
        }
    }
    ExchangeCaller {
        agent: get_str(&["agentId", "agent_id", "agent"]),
        session: session_id.0.clone(),
        program: program.to_string(),
        model: get_str(&["model"]),
        login: get_str(&["login", "accountId", "account_id"]),
        labels,
    }
    .normalized()
}

impl ProxyExchangeHandler for AdapterRegistryExchangeHandler {
    fn plan_exchange(&self, exchange: &CapturedProxyExchange) -> ExchangeDispatchPlan {
        // Reuse any already-committed staged translation verbatim when an exchange above the ACK
        // watermark (e.g. `B2` committed while earlier exchange `A` stayed open) is replayed after
        // a disconnect before `A` closes, preserving bit-identical PACT piece IDs and payloads.
        let ex_key = staged_exchange_key(&exchange.exchange_id, exchange.attempt);
        if !exchange.exchange_id.trim().is_empty() {
            let staged_hit = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.staged_exchanges.get(&ex_key).cloned()
            };
            if let Some(staged) = staged_hit {
                // `staged_exchanges` and `live_lanes` already include this translation in
                // sequence order, so replay needs no lane mutation (and must not roll back any
                // later staged exchange on the same lane).
                return ExchangeDispatchPlan {
                    pieces: staged.pieces,
                    omitted: Default::default(),
                    commit_state: None,
                    session_id: staged.session_id,
                    helper_id: staged.helper_id,
                    turn_id: staged.turn_id,
                    turn_client_message_id: staged.turn_client_message_id,
                    tool_call_ids: staged.tool_call_ids,
                    loss_notice: staged.loss_notice,
                };
            }
        }

        let Some(session_id) = exchange.session_id() else {
            if exchange.truncated || !exchange.ok || exchange.end_reason.is_some() {
                let reason = exchange
                    .end_reason
                    .as_deref()
                    .unwrap_or("proxy_exchange_truncated");
                let mut plan = ExchangeDispatchPlan::empty();
                plan.loss_notice = Some((
                    "system".to_string(),
                    "proxy_exchange_dropped".to_string(),
                    format!(
                        "Proxy exchange {} ended without session attribution ({}); marked dropped.",
                        exchange.exchange_id, reason
                    ),
                ));
                return plan;
            }
            return ExchangeDispatchPlan::empty();
        };
        let Some(program) = exchange.program() else {
            return ExchangeDispatchPlan::empty();
        };
        let Some(adapter) = self.adapters.get(&program.to_ascii_lowercase()) else {
            // Program has no model-exchange adapter yet; native hooks remain the "reported" source.
            return ExchangeDispatchPlan::empty();
        };

        let mut truncated = exchange.truncated || !exchange.ok;

        let req_enc = content_encoding_from_headers(&exchange.request_headers);
        let request_body = match decompress_body(
            &exchange.request_body,
            req_enc,
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        ) {
            Ok(decoded) => decoded,
            Err(err) => {
                tracing::warn!(
                    target: "nexus::proxy_recorder_feed",
                    exchange_id = %exchange.exchange_id,
                    %err,
                    "failed to decompress proxy request body; marking exchange truncated"
                );
                truncated = true;
                exchange.request_body.clone()
            }
        };

        let resp_enc = content_encoding_from_headers(&exchange.response_headers);
        let response_chunks = if let Some(enc) = resp_enc.filter(|e| !e.eq_ignore_ascii_case("identity")) {
            let joined: Vec<u8> = exchange
                .response_chunks
                .iter()
                .flat_map(|c| c.iter().copied())
                .collect();
            match decompress_body(&joined, Some(enc), DEFAULT_MAX_DECOMPRESSED_BYTES) {
                Ok(decoded) => vec![decoded],
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::proxy_recorder_feed",
                        exchange_id = %exchange.exchange_id,
                        %err,
                        "failed to decompress proxy response body; marking exchange truncated"
                    );
                    truncated = true;
                    Vec::new()
                }
            }
        } else {
            exchange.response_chunks.clone()
        };

        let full_path = if exchange.query.is_empty() {
            exchange.path.clone()
        } else {
            format!("{}?{}", exchange.path, exchange.query)
        };
        let step_number = exchange.step_number();
        let helper_id = exchange.helper_id().map(ToOwned::to_owned);
        let lane_key = adapter_lane_key(&session_id, helper_id.as_deref());
        let mut prompt_refs = if helper_id.is_some() {
            // Never attribute main-session user prompts onto labeled helper/subagent lanes.
            Vec::new()
        } else {
            parse_prompt_origin_refs(&exchange.prompt_refs)
        };
        let mut caller = caller_from_binding(&exchange.binding, &session_id, program);
        let replay_turn_cid = exchange
            .binding
            .pointer("/labels/replayTurnClientMessageId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        if let Some(ref cid) = replay_turn_cid {
            caller
                .labels
                .insert("clientMessageId".to_string(), cid.clone());
            if !prompt_refs.iter().any(|r| r.client_message_id == *cid) {
                prompt_refs.push(PromptOriginRef {
                    client_message_id: cid.clone(),
                    text_sha256: String::new(),
                    turn_origin: None,
                    is_meta: false,
                    wakeup_source: None,
                });
            }
        }
        let raw = RawProxyExchange {
            exchange_id: exchange.exchange_id.clone(),
            attempt: exchange.attempt,
            step_number,
            method: exchange.method.clone(),
            path: full_path,
            status: exchange.status,
            request_headers: exchange.request_headers.clone(),
            response_headers: exchange.response_headers.clone(),
            request_body,
            response_chunks,
            request_blob_ref: None,
            response_blob_ref: None,
            prompt_refs,
            caller,
            occurred_at_ms: exchange.ts_ms,
            truncated,
        };

        let mut staged_state = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .live_lanes
                .get(&lane_key)
                .map(|(_, st)| st.clone())
                .unwrap_or_default()
        };
        if let Some(ref cid) = replay_turn_cid {
            // Replaying an exchange whose exact `seen-turn-{exchange_id}` already exists in
            // durable `chat_turn_owners` with `client = cid`: allow the exact same `cid` to bind
            // again so replayed PACT payloads are byte-for-byte identical.
            staged_state
                .consumed_client_message_ids
                .retain(|existing| existing != cid);
        }
        let prior_turn = staged_state.active_turn_id.clone();
        let prior_active_cid = staged_state.active_turn_client_message_id.clone();
        let normalized = adapter.translate_exchange(&raw, &mut staged_state);
        let mut pieces: Vec<FeedPieceEmission> = normalized
            .recorder_pieces
            .into_iter()
            .enumerate()
            .map(|(item_position, mut piece)| {
                if let Some(ref hid) = helper_id {
                    if let Some(obj) = piece.data.as_object_mut() {
                        obj.entry("helperId".to_string())
                            .or_insert_with(|| json!(hid));
                    }
                }
                FeedPieceEmission {
                    session_id: session_id.clone(),
                    kind: piece.kind,
                    data: piece.data,
                    exchange_id: exchange.exchange_id.clone(),
                    attempt: exchange.attempt.max(1),
                    item_position,
                    step_number,
                }
            })
            .collect();

        let mut loss_notice = None;
        let mut synthesized_turn_id = None;
        if pieces.is_empty()
            && (truncated || !exchange.ok || exchange.end_reason.is_some())
        {
            // Evicted header-only / malformed / empty-body exchanges MUST NOT silently advance ACK
            // with zero durable outcome, AND an unrelated zero-piece failed exchange MUST NOT end
            // or corrupt an active multi-exchange tool turn on this lane. Always synthesize an
            // explicit incomplete+dropped terminal piece under its own separate loss identity while
            // preserving any active tool turn + pending tool call IDs untouched.
            let suffix = exchange.exchange_id.trim();
            let turn_id = if suffix.is_empty() {
                format!("seen-loss-{}", exchange.first_seq)
            } else {
                format!("seen-loss-{suffix}")
            };
            let piece_seq = 1u64;
            let reason = exchange
                .end_reason
                .as_deref()
                .unwrap_or(if truncated {
                    "proxy_exchange_truncated"
                } else {
                    "proxy_exchange_incomplete"
                });
            let mut obj = serde_json::Map::new();
            obj.insert("turnId".into(), json!(turn_id));
            obj.insert("pieceSeq".into(), json!(piece_seq));
            obj.insert("pieceCount".into(), json!(piece_seq));
            obj.insert("incomplete".into(), json!(true));
            obj.insert("dropped".into(), json!(true));
            obj.insert("incompleteReason".into(), json!(reason));
            obj.insert("exchangeId".into(), json!(exchange.exchange_id));
            obj.insert("attempt".into(), json!(exchange.attempt));
            obj.insert("source".into(), json!("seen"));
            if let Some(step) = step_number {
                obj.insert("stepNumber".into(), json!(step));
            }
            if let Some(ref hid) = helper_id {
                obj.insert("helperId".into(), json!(hid));
            }
            if let Some(aid) = exchange
                .binding
                .get("agentId")
                .or_else(|| exchange.binding.get("agent_id"))
                .and_then(Value::as_str)
            {
                obj.insert("agentId".into(), json!(aid));
            }
            synthesized_turn_id = Some(turn_id);
            pieces.push(FeedPieceEmission {
                session_id: session_id.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: Value::Object(obj),
                exchange_id: exchange.exchange_id.clone(),
                attempt: exchange.attempt.max(1),
                item_position: 0,
                step_number,
            });
            loss_notice = Some((
                session_id.0.clone(),
                "proxy_exchange_dropped".to_string(),
                format!(
                    "Proxy exchange {} ended without recoverable body ({}); recorded as incomplete.",
                    exchange.exchange_id, reason
                ),
            ));
        }

        let is_synthesized_loss = synthesized_turn_id.is_some();
        let turn_id = normalized
            .turn_id
            .clone()
            .or(synthesized_turn_id)
            .or_else(|| {
                pieces
                    .first()
                    .and_then(|p| p.data["turnId"].as_str().map(ToOwned::to_owned))
            });
        let turn_client_message_id = if is_synthesized_loss {
            None
        } else if turn_id.is_some() && turn_id == prior_turn {
            prior_active_cid
        } else {
            normalized
                .matched_prompt
                .as_ref()
                .map(|p| p.client_message_id.clone())
                .or_else(|| staged_state.active_turn_client_message_id.clone())
                .or_else(|| {
                    pieces.iter().find_map(|p| {
                        p.data["clientMessageId"]
                            .as_str()
                            .map(ToOwned::to_owned)
                    })
                })
        };
        let mut tool_call_ids = Vec::new();
        for piece in &pieces {
            if piece.kind == AgentUpdateKind::ToolCall {
                if let Some(tid) = piece.data["toolCallId"]
                    .as_str()
                    .or_else(|| piece.data["tool_call_id"].as_str())
                    .or_else(|| piece.data["id"].as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if !tool_call_ids.iter().any(|existing| existing == tid) {
                        tool_call_ids.push(tid.to_string());
                    }
                }
            }
        }

        let helper_id_out = helper_id.unwrap_or_default();
        let mut staged_record = (!exchange.exchange_id.trim().is_empty() && exchange.last_seq > 0)
            .then(|| StagedExchangeTranslation {
                first_seq: exchange.first_seq,
                last_seq: exchange.last_seq,
                lane_key: lane_key.clone(),
                resulting_lane_state: staged_state.clone(),
                session_id: Some(session_id.clone()),
                helper_id: helper_id_out.clone(),
                turn_id: turn_id.clone(),
                turn_client_message_id: turn_client_message_id.clone(),
                tool_call_ids: tool_call_ids.clone(),
                pieces: pieces.clone(),
                loss_notice: loss_notice.clone(),
            });
        let ex_key_opt = staged_record.as_ref().map(|_| ex_key);

        let state = Arc::clone(&self.state);
        let omitted = Arc::new(Mutex::new(Vec::new()));
        ExchangeDispatchPlan {
            omitted: Arc::clone(&omitted),
            pieces,
            commit_state: Some(Box::new(move || {
                let omitted = omitted.lock().unwrap_or_else(|e| e.into_inner());
                if !omitted.is_empty() {
                    staged_state.active_turn_piece_seq = staged_state.active_turn_piece_seq
                        .saturating_sub(omitted.len() as u64);
                    if let Some(record) = &mut staged_record {
                        record.resulting_lane_state = staged_state.clone();
                        record.pieces.retain_mut(|piece| {
                            if omitted.contains(&piece.item_position) {
                                return false;
                            }
                            close_piece_gaps(piece, &omitted);
                            true
                        });
                    }
                }
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                guard.record_commit(ex_key_opt, staged_record, lane_key, staged_state);
            })),
            session_id: Some(session_id),
            helper_id: helper_id_out,
            turn_id,
            turn_client_message_id,
            tool_call_ids,
            loss_notice,
        }
    }

    fn verify_watermark(&self, cursor: &RecorderFeedCursor) -> Result<(), String> {
        if self.state_path.is_none() {
            return Ok(());
        }
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.checkpoint_loaded_ok {
            return Err(format!(
                "corrupt or unreadable proxy recorder feed state file while resuming cursor ackedSeq={}",
                cursor.acked_seq
            ));
        }
        if cursor.acked_seq > 0 {
            if !guard.checkpoint_exists {
                return Err(format!(
                    "missing proxy recorder feed state checkpoint while resuming nonzero cursor ackedSeq={}",
                    cursor.acked_seq
                ));
            }
            if guard.cursor_acked_seq != cursor.acked_seq {
                return Err(format!(
                    "proxy recorder feed state watermark mismatch (state ackedSeq={}, cursor ackedSeq={})",
                    guard.cursor_acked_seq, cursor.acked_seq
                ));
            }
            if !cursor.instance_id.is_empty()
                && !guard.cursor_instance_id.is_empty()
                && guard.cursor_instance_id != cursor.instance_id
            {
                return Err(format!(
                    "proxy recorder feed state instanceId mismatch (state={}, cursor={})",
                    guard.cursor_instance_id, cursor.instance_id
                ));
            }
        }
        Ok(())
    }

    fn manages_cursor_checkpoint(&self) -> bool {
        self.state_path.is_some()
    }

    fn reset_to_watermark(&self, cursor: &RecorderFeedCursor) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.reset_watermark(cursor);
        if let Some(ref path) = self.state_path {
            save_adapter_handler_state(path, &guard)?;
            if let Some(parent) = path.parent() {
                let _ = std::fs::remove_file(parent.join(RECORDER_FEED_CURSOR_FILENAME));
            }
        }
        Ok(())
    }

    fn persist_watermark(&self, cursor: &RecorderFeedCursor) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.advance_watermark(cursor);
        if let Some(ref path) = self.state_path {
            if let Err(err) = save_adapter_handler_state(path, &guard) {
                *guard = load_adapter_handler_state(path);
                return Err(err);
            }
            if let Some(parent) = path.parent() {
                let _ = std::fs::remove_file(parent.join(RECORDER_FEED_CURSOR_FILENAME));
            }
        }
        Ok(())
    }

    fn persist_state(&self) -> io::Result<()> {
        let Some(ref path) = self.state_path else {
            return Ok(());
        };
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        save_adapter_handler_state(path, &guard)
    }
}

#[derive(Debug)]
struct PendingExchange {
    first_seq: u64,
    last_seq: u64,
    opened_at: Instant,
    exchange_id: String,
    binding_id: String,
    binding: Value,
    attempt: u32,
    method: String,
    path: String,
    query: String,
    request_headers: Vec<(String, String)>,
    request_body: Vec<u8>,
    step: Option<Value>,
    prompt_refs: Value,
    hook_changes: Vec<Value>,
    before_headers: Option<Vec<(String, String)>>,
    before_body: Option<Vec<u8>>,
    failed_attempts: Vec<CapturedFailedAttempt>,
    status: Option<u16>,
    response_headers: Vec<(String, String)>,
    response_chunks: Vec<Vec<u8>>,
    response_bytes_total: usize,
    response_hook_outcomes: Vec<Value>,
    truncated: bool,
    ts_ms: i64,
}

impl PendingExchange {
    fn new(seq: u64, exchange_id: String, binding_id: String, binding: Value, ts_ms: i64) -> Self {
        Self {
            first_seq: seq,
            last_seq: seq,
            opened_at: Instant::now(),
            exchange_id,
            binding_id,
            binding,
            attempt: 1,
            method: String::new(),
            path: String::new(),
            query: String::new(),
            request_headers: Vec::new(),
            request_body: Vec::new(),
            step: None,
            prompt_refs: Value::Array(Vec::new()),
            hook_changes: Vec::new(),
            before_headers: None,
            before_body: None,
            failed_attempts: Vec::new(),
            status: None,
            response_headers: Vec::new(),
            response_chunks: Vec::new(),
            response_bytes_total: 0,
            response_hook_outcomes: Vec::new(),
            truncated: false,
            ts_ms,
        }
    }

    fn into_captured(
        self,
        ok: bool,
        status: Option<u16>,
        end_reason: Option<String>,
        stopped_by_hook: bool,
        last_seq: u64,
    ) -> CapturedProxyExchange {
        CapturedProxyExchange {
            first_seq: self.first_seq,
            last_seq: self.last_seq.max(last_seq),
            exchange_id: self.exchange_id,
            binding_id: self.binding_id,
            binding: self.binding,
            attempt: self.attempt,
            method: self.method,
            path: self.path,
            query: self.query,
            request_headers: self.request_headers,
            request_body: self.request_body,
            step: self.step,
            prompt_refs: self.prompt_refs,
            hook_changes: self.hook_changes,
            before_headers: self.before_headers,
            before_body: self.before_body,
            failed_attempts: self.failed_attempts,
            status: self.status.or(status),
            response_headers: self.response_headers,
            response_chunks: self.response_chunks,
            response_hook_outcomes: self.response_hook_outcomes,
            ok,
            end_reason,
            stopped_by_hook,
            truncated: self.truncated,
            ts_ms: self.ts_ms,
        }
    }
}

/// Stateful per-connection frame assembler tracking interleaved open exchanges and computing the
/// exact safe-ack watermark.
#[derive(Debug, Default)]
pub struct ExchangeFrameAssembler {
    pending: HashMap<String, PendingExchange>,
    latest_seq: u64,
    saw_gap_count: u64,
}

impl ExchangeFrameAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Safe `spoolSeq` watermark: `min(first_seq of open exchanges) - 1`, or `latest_seq` when no
    /// exchange is currently open. Acknowledging only up to this watermark guarantees that a crash
    /// mid-exchange replays every byte of any still-open exchange on reconnect.
    pub fn safe_ack_seq(&self) -> u64 {
        match self.pending.values().map(|p| p.first_seq).min() {
            Some(min_open) => min_open.saturating_sub(1),
            None => self.latest_seq,
        }
    }

    pub fn open_exchange_count(&self) -> usize {
        self.pending.len()
    }

    pub fn gap_count(&self) -> u64 {
        self.saw_gap_count
    }

    pub fn clear(&mut self) {
        self.pending.clear();
    }

    /// Evict exchanges that have been open longer than `ORPHAN_EXCHANGE_TIMEOUT` or exceed
    /// `MAX_PENDING_EXCHANGES` as explicit truncated incomplete exchanges (NEVER silently
    /// discarded!) so every evicted exchange receives a durable incomplete/dropped outcome before
    /// `safe_ack_seq()` advances past its `first_seq`.
    pub fn drain_orphans(&mut self) -> Vec<CapturedProxyExchange> {
        let now = Instant::now();
        let mut evicted = Vec::new();
        let timed_out_ids: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, ex)| now.duration_since(ex.opened_at) > ORPHAN_EXCHANGE_TIMEOUT)
            .map(|(id, _)| id.clone())
            .collect();
        for id in timed_out_ids {
            if let Some(mut ex) = self.pending.remove(&id) {
                ex.truncated = true;
                let last_seq = ex.last_seq;
                evicted.push(ex.into_captured(
                    false,
                    None,
                    Some("orphan_timeout".to_string()),
                    false,
                    last_seq,
                ));
            }
        }
        if self.pending.len() > MAX_PENDING_EXCHANGES {
            let mut order: BTreeMap<u64, String> = BTreeMap::new();
            for (id, ex) in &self.pending {
                order.insert(ex.first_seq, id.clone());
            }
            let excess = self.pending.len().saturating_sub(MAX_PENDING_EXCHANGES);
            for (_seq, id) in order.into_iter().take(excess) {
                if let Some(mut ex) = self.pending.remove(&id) {
                    ex.truncated = true;
                    let last_seq = ex.last_seq;
                    evicted.push(ex.into_captured(
                        false,
                        None,
                        Some("pending_capacity_evicted".to_string()),
                        false,
                        last_seq,
                    ));
                }
            }
        }
        evicted
    }

    /// Ingest one decoded JSON spool record from `nexus-proxy` and return a completed exchange
    /// when `exchange_end` or `request_stopped` closes it. Call [`Self::drain_orphans`] after
    /// ingestion to flush any aged/overflow open exchanges as explicit truncated exchanges before
    /// advancing the safe-ack watermark.
    pub fn ingest_frame(&mut self, frame: &Value) -> Option<CapturedProxyExchange> {
        let seq = frame.get("spoolSeq").and_then(Value::as_u64).unwrap_or(0);
        if seq > self.latest_seq {
            self.latest_seq = seq;
        }
        let kind = frame.get("kind").and_then(Value::as_str).unwrap_or("");
        let ts_ms = frame
            .get("ts")
            .and_then(Value::as_i64)
            .unwrap_or_else(nexus_common::now);

        if kind == "recorder_gap" {
            self.saw_gap_count = self.saw_gap_count.saturating_add(1);
            for ex in self.pending.values_mut() {
                ex.truncated = true;
            }
            tracing::warn!(
                target: "nexus::proxy_recorder_feed",
                spool_seq = seq,
                reason = frame
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown"),
                dropped_count = frame
                    .get("droppedCount")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0),
                "observed recorder_gap on proxy recorder feed"
            );
            return None;
        }

        let exchange_id = frame
            .get("exchangeId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?
            .to_string();
        let binding_id = frame
            .get("bindingId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let frame_attempt = frame.get("attempt").and_then(Value::as_u64).map(|a| a as u32);

        match kind {
            "request_start" => {
                let binding = frame.get("binding").cloned().unwrap_or(Value::Null);
                let is_existing = self.pending.contains_key(&exchange_id);
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, binding.clone(), ts_ms));
                let incoming_attempt = frame_attempt.unwrap_or(ex.attempt);
                if is_existing && incoming_attempt < ex.attempt {
                    // Ignore stale earlier-attempt frames arriving after a retry started.
                    return None;
                }
                if is_existing
                    && (incoming_attempt > ex.attempt
                        || !ex.request_body.is_empty()
                        || !ex.request_headers.is_empty()
                        || !ex.response_chunks.is_empty())
                {
                    // Proxy replays full request frames under the same exchangeId on upstream
                    // retry: reset ALL per-attempt buffers while preserving `first_seq`,
                    // `opened_at`, and `failed_attempts`.
                    ex.request_body.clear();
                    ex.request_headers.clear();
                    ex.before_headers = None;
                    ex.before_body = None;
                    ex.hook_changes.clear();
                    ex.status = None;
                    ex.response_headers.clear();
                    ex.response_chunks.clear();
                    ex.response_bytes_total = 0;
                    ex.response_hook_outcomes.clear();
                    ex.truncated = false;
                }
                ex.attempt = incoming_attempt;
                ex.last_seq = ex.last_seq.max(seq);
                if !binding.is_null() {
                    ex.binding = binding;
                }
                if let Some(m) = frame.get("method").and_then(Value::as_str) {
                    ex.method = m.to_string();
                }
                if let Some(p) = frame.get("path").and_then(Value::as_str) {
                    ex.path = p.to_string();
                }
                if let Some(q) = frame.get("query").and_then(Value::as_str) {
                    ex.query = q.to_string();
                }
                ex.request_headers = parse_headers_value(frame.get("headers"));
                if let Some(step) = frame.get("step") {
                    ex.step = Some(step.clone());
                }
                if let Some(refs) = frame.get("promptRefs") {
                    ex.prompt_refs = refs.clone();
                }
                if let Some(changes) = frame.get("hookChanges").and_then(Value::as_array) {
                    ex.hook_changes = changes.clone();
                }
                if let Some(bh) = frame.get("beforeHeaders") {
                    ex.before_headers = Some(parse_headers_value(Some(bh)));
                }
                if let Some(b64) = frame.get("beforeBodyBase64").and_then(Value::as_str) {
                    if let Ok(decoded) = BASE64.decode(b64) {
                        ex.before_body = Some(decoded);
                    }
                }
                None
            }
            "request_piece" => {
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, Value::Null, ts_ms));
                if frame_attempt.is_some_and(|a| a < ex.attempt) {
                    return None;
                }
                ex.last_seq = ex.last_seq.max(seq);
                if let Some(b64) = frame.get("data").and_then(Value::as_str) {
                    match BASE64.decode(b64) {
                        Ok(bytes) => {
                            if ex.request_body.len().saturating_add(bytes.len())
                                <= MAX_EXCHANGE_BODY_BYTES
                            {
                                ex.request_body.extend_from_slice(&bytes);
                            } else {
                                ex.truncated = true;
                            }
                        }
                        Err(_) => {
                            ex.truncated = true;
                        }
                    }
                }
                None
            }
            "request_stopped" => {
                let binding = frame.get("binding").cloned().unwrap_or(Value::Null);
                let mut ex = self.pending.remove(&exchange_id).unwrap_or_else(|| {
                    PendingExchange::new(seq, exchange_id, binding_id, binding.clone(), ts_ms)
                });
                if !binding.is_null() {
                    ex.binding = binding;
                }
                if let Some(m) = frame.get("method").and_then(Value::as_str) {
                    ex.method = m.to_string();
                }
                if let Some(p) = frame.get("path").and_then(Value::as_str) {
                    ex.path = p.to_string();
                }
                if let Some(q) = frame.get("query").and_then(Value::as_str) {
                    ex.query = q.to_string();
                }
                ex.request_headers = parse_headers_value(frame.get("headers"));
                if let Some(step) = frame.get("step") {
                    ex.step = Some(step.clone());
                }
                if let Some(refs) = frame.get("promptRefs") {
                    ex.prompt_refs = refs.clone();
                }
                let status = frame.get("status").and_then(Value::as_u64).map(|s| s as u16);
                Some(ex.into_captured(false, status, Some("request_stopped".to_string()), true, seq))
            }
            "attempt_failed" => {
                if let Some(ex) = self.pending.get_mut(&exchange_id) {
                    ex.last_seq = ex.last_seq.max(seq);
                    ex.failed_attempts.push(CapturedFailedAttempt {
                        attempt: frame_attempt.unwrap_or(ex.attempt),
                        status: frame.get("status").and_then(Value::as_u64).unwrap_or(0) as u16,
                        reason: frame
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        ts_ms,
                    });
                    // Clear partial response bytes from the failed attempt so the next retry starts clean.
                    ex.status = None;
                    ex.response_headers.clear();
                    ex.response_chunks.clear();
                    ex.response_bytes_total = 0;
                }
                None
            }
            "response_head" => {
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, Value::Null, ts_ms));
                if frame_attempt.is_some_and(|a| a < ex.attempt) {
                    return None;
                }
                ex.last_seq = ex.last_seq.max(seq);
                if let Some(a) = frame_attempt {
                    ex.attempt = a;
                }
                ex.status = frame.get("status").and_then(Value::as_u64).map(|s| s as u16);
                ex.response_headers = parse_headers_value(frame.get("headers"));
                None
            }
            "response_piece" => {
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, Value::Null, ts_ms));
                if frame_attempt.is_some_and(|a| a < ex.attempt) {
                    return None;
                }
                ex.last_seq = ex.last_seq.max(seq);
                if let Some(b64) = frame.get("data").and_then(Value::as_str) {
                    match BASE64.decode(b64) {
                        Ok(bytes) => {
                            if ex.response_bytes_total.saturating_add(bytes.len())
                                <= MAX_EXCHANGE_BODY_BYTES
                            {
                                ex.response_bytes_total =
                                    ex.response_bytes_total.saturating_add(bytes.len());
                                ex.response_chunks.push(bytes);
                            } else {
                                ex.truncated = true;
                            }
                        }
                        Err(_) => {
                            ex.truncated = true;
                        }
                    }
                }
                None
            }
            "response_hook_outcome" => {
                if let Some(ex) = self.pending.get_mut(&exchange_id) {
                    ex.last_seq = ex.last_seq.max(seq);
                    ex.response_hook_outcomes.push(frame.clone());
                }
                None
            }
            "exchange_end" => {
                let ex = self.pending.remove(&exchange_id)?;
                let ok = frame.get("ok").and_then(Value::as_bool).unwrap_or(false);
                let status = frame.get("status").and_then(Value::as_u64).map(|s| s as u16);
                let reason = frame
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                Some(ex.into_captured(ok, status, reason, false, seq))
            }
            _ => None,
        }
    }
}

fn parse_headers_value(raw: Option<&Value>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let Some(val) = raw else {
        return out;
    };
    if let Some(arr) = val.as_array() {
        for pair in arr {
            if let Some(items) = pair.as_array() {
                if let (Some(k), Some(v)) = (
                    items.first().and_then(Value::as_str),
                    items.get(1).and_then(Value::as_str),
                ) {
                    out.push((k.to_string(), v.to_string()));
                }
            }
        }
    } else if let Some(obj) = val.as_object() {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                out.push((k.clone(), s.to_string()));
            }
        }
    }
    out
}

/// Read `<NEXUS_HOME>/runtime/proxy-recorder-feed-endpoint.json` rejecting symlinks and oversized files.
pub fn read_recorder_feed_endpoint(nexus_home: &Path) -> io::Result<RecorderFeedEndpoint> {
    let path = nexus_home
        .join("runtime")
        .join(RECORDER_FEED_ENDPOINT_FILENAME);
    let meta = std::fs::symlink_metadata(&path)?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_ENDPOINT_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid proxy-recorder-feed-endpoint.json",
        ));
    }
    let bytes = std::fs::read(&path)?;
    let ep: RecorderFeedEndpoint = serde_json::from_slice(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if ep.version != PROTOCOL_VERSION as u32 || ep.address.trim().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported recorder feed endpoint descriptor",
        ));
    }
    Ok(ep)
}

/// Read the private authentication token file referenced by [`RecorderFeedEndpoint::token_path`].
pub fn read_recorder_feed_token(token_path: &Path) -> io::Result<String> {
    let meta = std::fs::symlink_metadata(token_path)?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_TOKEN_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid recorder feed token file",
        ));
    }
    let token = std::fs::read_to_string(token_path)?.trim().to_string();
    if token.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty recorder feed token",
        ));
    }
    Ok(token)
}

/// Load persisted cursor from `<NEXUS_HOME>/runtime/proxy-recorder-feed-cursor.json` (when
/// present) or the unified atomic checkpoint `<NEXUS_HOME>/runtime/proxy-recorder-feed-state.json`.
pub fn load_recorder_feed_cursor(nexus_home: &Path) -> RecorderFeedCursor {
    let runtime_dir = nexus_home.join("runtime");
    let cursor_path = runtime_dir.join(RECORDER_FEED_CURSOR_FILENAME);
    let legacy_cursor = std::fs::symlink_metadata(&cursor_path)
        .ok()
        .filter(|meta| {
            !meta.file_type().is_symlink()
                && meta.is_file()
                && meta.len() <= MAX_ENDPOINT_FILE_BYTES
        })
        .and_then(|_| std::fs::read(&cursor_path).ok())
        .and_then(|b| serde_json::from_slice::<RecorderFeedCursor>(&b).ok());
    if let Some(c) = legacy_cursor {
        return c;
    }
    let state_path = runtime_dir.join(RECORDER_FEED_STATE_FILENAME);
    let Ok(meta) = std::fs::symlink_metadata(&state_path) else {
        return RecorderFeedCursor::default();
    };
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_STATE_FILE_BYTES {
        return RecorderFeedCursor::default();
    }
    std::fs::read(&state_path)
        .ok()
        .and_then(|b| serde_json::from_slice::<PersistedAdapterHandlerState>(&b).ok())
        .map(|st| RecorderFeedCursor {
            version: st.version.max(1),
            instance_id: st.cursor_instance_id,
            acked_seq: st.cursor_acked_seq,
        })
        .unwrap_or_default()
}

/// Persist cursor atomically with mode `0600` before sending `{ "ack": spoolSeq }`.
pub fn save_recorder_feed_cursor(
    nexus_home: &Path,
    cursor: &RecorderFeedCursor,
) -> io::Result<()> {
    let runtime_dir = nexus_home.join("runtime");
    std::fs::create_dir_all(&runtime_dir)?;
    let path = runtime_dir.join(RECORDER_FEED_CURSOR_FILENAME);
    let tmp = runtime_dir.join(format!(
        ".{RECORDER_FEED_CURSOR_FILENAME}.{}.tmp",
        uuid::Uuid::new_v4()
    ));
    let bytes = serde_json::to_vec(cursor)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, &bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "frame too large"))?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Vec<u8>> {
    let len = reader.read_u32().await? as usize;
    if len == 0 || len > MAX_WIRE_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid recorder feed frame length",
        ));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Configuration for running Core's persistent proxy recorder-feed consumer task.
pub struct ProxyRecorderFeedClientConfig {
    pub native_sink: crate::daemon::services::ws_sink::WsSink,
    pub nexus_home: PathBuf,
    pub store: Arc<Store>,
    pub feeder: PactRecorderFeeder,
    pub handler: Arc<dyn ProxyExchangeHandler>,
    pub core_events: Option<Arc<crate::daemon::core_events::CoreEventHub>>,
    /// Shared liveness flag set `true` ONLY while an authenticated `{ ok: true }` feed stream is
    /// actively connected to a feed-capable proxy, and cleared on disconnect/rejection/shutdown.
    pub feed_ready: Arc<AtomicBool>,
    pub shutdown: CancellationToken,
}

/// Spawn Core's non-blocking proxy recorder-feed consumer loop.
///
/// Reconnects automatically with bounded backoff whenever the proxy restarts or is not yet running.
/// Never blocks agent launches, hooks, or model forwarding.
pub fn spawn_proxy_recorder_feed_client(
    cfg: ProxyRecorderFeedClientConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        run_proxy_recorder_feed_client(cfg).await;
    })
}

async fn run_proxy_recorder_feed_client(cfg: ProxyRecorderFeedClientConfig) {
    let mut backoff_idx = 0usize;
    let mut cursor = load_recorder_feed_cursor(&cfg.nexus_home);

    loop {
        if cfg.shutdown.is_cancelled() {
            break;
        }
        let endpoint = match read_recorder_feed_endpoint(&cfg.nexus_home) {
            Ok(ep) => ep,
            Err(_) => {
                let wait = Duration::from_millis(RECONNECT_BACKOFF_MS[backoff_idx]);
                backoff_idx = (backoff_idx + 1).min(RECONNECT_BACKOFF_MS.len() - 1);
                tokio::select! {
                    biased;
                    _ = cfg.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(wait) => continue,
                }
            }
        };
        let token = match read_recorder_feed_token(Path::new(&endpoint.token_path)) {
            Ok(tok) => tok,
            Err(_) => {
                let wait = Duration::from_millis(RECONNECT_BACKOFF_MS[backoff_idx]);
                backoff_idx = (backoff_idx + 1).min(RECONNECT_BACKOFF_MS.len() - 1);
                tokio::select! {
                    biased;
                    _ = cfg.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(wait) => continue,
                }
            }
        };

        let outcome = connect_and_consume(&cfg, &endpoint, &token, &mut cursor).await;
        match outcome {
            SessionOutcome::Shutdown => break,
            SessionOutcome::ResetCursorAndRetry => {
                backoff_idx = 0;
                continue;
            }
            SessionOutcome::Disconnected { progressed } => {
                if progressed {
                    backoff_idx = 0;
                } else {
                    let wait = Duration::from_millis(RECONNECT_BACKOFF_MS[backoff_idx]);
                    backoff_idx = (backoff_idx + 1).min(RECONNECT_BACKOFF_MS.len() - 1);
                    tokio::select! {
                        biased;
                        _ = cfg.shutdown.cancelled() => break,
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
            }
        }
    }
}

enum SessionOutcome {
    Shutdown,
    ResetCursorAndRetry,
    Disconnected { progressed: bool },
}

#[cfg(unix)]
async fn connect_and_consume(
    cfg: &ProxyRecorderFeedClientConfig,
    endpoint: &RecorderFeedEndpoint,
    token: &str,
    cursor: &mut RecorderFeedCursor,
) -> SessionOutcome {
    if endpoint.transport != "unix" {
        return SessionOutcome::Disconnected { progressed: false };
    }
    let stream = match tokio::net::UnixStream::connect(&endpoint.address).await {
        Ok(s) => s,
        Err(_) => return SessionOutcome::Disconnected { progressed: false },
    };
    drive_feed_stream(cfg, stream, token, cursor).await
}

#[cfg(windows)]
async fn connect_and_consume(
    cfg: &ProxyRecorderFeedClientConfig,
    endpoint: &RecorderFeedEndpoint,
    token: &str,
    cursor: &mut RecorderFeedCursor,
) -> SessionOutcome {
    if endpoint.transport != "pipe" {
        return SessionOutcome::Disconnected { progressed: false };
    }
    let stream = match tokio::net::windows::named_pipe::ClientOptions::new().open(&endpoint.address)
    {
        Ok(s) => s,
        Err(_) => return SessionOutcome::Disconnected { progressed: false },
    };
    drive_feed_stream(cfg, stream, token, cursor).await
}

async fn drive_feed_stream<S>(
    cfg: &ProxyRecorderFeedClientConfig,
    stream: S,
    token: &str,
    cursor: &mut RecorderFeedCursor,
) -> SessionOutcome
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let handshake = json!({
        "version": PROTOCOL_VERSION,
        "token": token,
        "afterSeq": cursor.acked_seq,
    })
    .to_string();
    let write_res = tokio::select! {
        biased;
        _ = cfg.shutdown.cancelled() => return SessionOutcome::Shutdown,
        res = tokio::time::timeout(HANDSHAKE_TIMEOUT, write_frame(&mut writer, handshake.as_bytes())) => res,
    };
    if !matches!(write_res, Ok(Ok(()))) {
        return SessionOutcome::Disconnected { progressed: false };
    }
    let read_res = tokio::select! {
        biased;
        _ = cfg.shutdown.cancelled() => return SessionOutcome::Shutdown,
        res = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_frame(&mut reader)) => res,
    };
    let ready_bytes = match read_res {
        Ok(Ok(bytes)) => bytes,
        _ => return SessionOutcome::Disconnected { progressed: false },
    };
    let Ok(ready) = serde_json::from_slice::<Value>(&ready_bytes) else {
        return SessionOutcome::Disconnected { progressed: false };
    };
    if ready.get("ok").and_then(Value::as_bool) != Some(true) {
        tracing::warn!(
            target: "nexus::proxy_recorder_feed",
            error = ready
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("rejected"),
            "proxy recorder feed handshake rejected"
        );
        return SessionOutcome::Disconnected { progressed: false };
    }

    let instance_id = ready
        .get("instanceId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let oldest_available = ready
        .get("oldestAvailableSeq")
        .and_then(Value::as_u64)
        .unwrap_or(1);
    let last_acked_on_proxy = ready.get("lastAckedSeq").and_then(Value::as_u64).unwrap_or(0);

    // If the proxy was restarted on a brand-new spool directory (fresh instanceId,
    // lastAckedSeq == 0) while our cursor points ahead from an older instance, reset cursor to 0
    // and reconnect cleanly.
    if cursor.acked_seq > 0
        && !instance_id.is_empty()
        && instance_id != cursor.instance_id
        && last_acked_on_proxy == 0
    {
        cursor.instance_id = instance_id;
        cursor.acked_seq = 0;
        let _ = cfg.handler.reset_to_watermark(cursor);
        if !cfg.handler.manages_cursor_checkpoint() {
            let _ = save_recorder_feed_cursor(&cfg.nexus_home, cursor);
        }
        return SessionOutcome::ResetCursorAndRetry;
    }

    if let Err(reason) = cfg.handler.verify_watermark(cursor) {
        tracing::error!(
            target: "nexus::proxy_recorder_feed",
            acked_seq = cursor.acked_seq,
            instance_id = %cursor.instance_id,
            %reason,
            "refusing to resume proxy recorder feed: adapter state checkpoint invalid or mismatched"
        );
        if let Some(hub) = cfg.core_events.as_ref() {
            hub.publish_recording_fallback_notice(
                "proxy_recorder_feed",
                "proxy_feed_state_mismatch",
                &reason,
                nexus_common::now(),
            );
        }
        return SessionOutcome::Disconnected { progressed: false };
    }

    // A ready frame describes this connection, not the saved adapter lanes.
    // A disconnect before the first commit must retry the old pair intact.
    let stream_instance = if instance_id.is_empty() {
        cursor.instance_id.clone()
    } else {
        instance_id
    };
    if oldest_available > cursor.acked_seq.saturating_add(1) {
        let msg = format!(
            "proxy recorder spool evicted unacked records before reconnect (cursor={}, oldestAvailableSeq={oldest_available})",
            cursor.acked_seq
        );
        tracing::warn!(
            target: "nexus::proxy_recorder_feed",
            cursor = cursor.acked_seq,
            oldest_available,
            "{msg}"
        );
        if let Some(hub) = cfg.core_events.as_ref() {
            hub.publish_recording_fallback_notice(
                "proxy_recorder_feed",
                "proxy_spool_evicted_gap",
                &msg,
                nexus_common::now(),
            );
        }
    }

    struct FeedReadyGuard(Arc<AtomicBool>);
    impl Drop for FeedReadyGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    cfg.feed_ready.store(true, Ordering::Release);
    let _feed_ready_guard = FeedReadyGuard(Arc::clone(&cfg.feed_ready));

    let mut assembler = ExchangeFrameAssembler::new();
    let mut progressed = false;

    loop {
        let frame_bytes = tokio::select! {
            biased;
            _ = cfg.shutdown.cancelled() => return SessionOutcome::Shutdown,
            res = read_frame(&mut reader) => match res {
                Ok(b) => b,
                Err(_) => return SessionOutcome::Disconnected { progressed },
            },
        };
        let Ok(frame) = serde_json::from_slice::<Value>(&frame_bytes) else {
            continue;
        };

        if frame.get("kind").and_then(Value::as_str) == Some("recorder_gap") {
            let reason = frame
                .get("reason")
                .and_then(|v| v.as_str())
                .unwrap_or("recorder_gap");
            let dropped_count = frame
                .get("droppedCount")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let msg = format!(
                "proxy recorder feed reported a capture gap (reason={reason}, droppedCount={dropped_count}); affected open exchanges marked truncated"
            );
            if let Some(hub) = cfg.core_events.as_ref() {
                hub.publish_recording_fallback_notice(
                    "proxy_recorder_feed",
                    "proxy_recorder_gap",
                    &msg,
                    nexus_common::now(),
                );
            }
        }

        let mut to_persist = Vec::new();
        if let Some(completed) = assembler.ingest_frame(&frame) {
            to_persist.push(completed);
        }
        to_persist.extend(assembler.drain_orphans());

        let mut persisted_any = false;
        for completed in to_persist {
            if persist_completed_exchange(cfg, &completed).await.is_err() {
                return SessionOutcome::Disconnected { progressed: false };
            }
            persisted_any = true;
        }

        let safe_ack = assembler.safe_ack_seq();
        if safe_ack > cursor.acked_seq {
            let next_cursor = RecorderFeedCursor {
                version: PROTOCOL_VERSION as u32,
                instance_id: stream_instance.clone(),
                acked_seq: safe_ack,
            };
            if let Err(err) = cfg.handler.persist_watermark(&next_cursor) {
                tracing::warn!(
                    target: "nexus::proxy_recorder_feed",
                    %err,
                    "failed to persist adapter watermark checkpoint; withholding proxy ack"
                );
                return SessionOutcome::Disconnected { progressed: false };
            }
            if !cfg.handler.manages_cursor_checkpoint() {
                if let Err(err) = save_recorder_feed_cursor(&cfg.nexus_home, &next_cursor) {
                    tracing::warn!(
                        target: "nexus::proxy_recorder_feed",
                        %err,
                        "failed to persist recorder feed cursor; withholding proxy ack"
                    );
                    return SessionOutcome::Disconnected { progressed: false };
                }
            }
            // A lost wire ACK cannot roll back the durable checkpoint.
            *cursor = next_cursor;
            let ack_msg = json!({ "ack": safe_ack }).to_string();
            let ack_res = tokio::select! {
                biased;
                _ = cfg.shutdown.cancelled() => return SessionOutcome::Shutdown,
                res = tokio::time::timeout(HANDSHAKE_TIMEOUT, write_frame(&mut writer, ack_msg.as_bytes())) => res,
            };
            if !matches!(ack_res, Ok(Ok(()))) {
                return SessionOutcome::Disconnected { progressed };
            }
            progressed = true;
        } else if persisted_any {
            // An out-of-order exchange finished above the contiguous ACK watermark (e.g. B2
            // committed while earlier exchange A is still open). Durably checkpoint its staged
            // translation BEFORE returning so a disconnect before A closes replays B2 with
            // bit-identical turnId, pieceSeq, and invocationIds.
            if let Err(err) = cfg.handler.persist_state() {
                tracing::warn!(
                    target: "nexus::proxy_recorder_feed",
                    %err,
                    "failed to persist staged out-of-order exchange translation"
                );
                return SessionOutcome::Disconnected { progressed: false };
            }
        }
    }
}

fn close_piece_gaps(piece: &mut FeedPieceEmission, omitted: &[usize]) {
    let count = omitted.iter().filter(|&&pos| pos < piece.item_position).count() as u64;
    if count != 0 {
        for key in ["pieceSeq", "pieceCount"] {
            if let Some(n) = piece.data[key].as_u64() {
                piece.data[key] = json!(n.saturating_sub(count));
            }
        }
    }
}

// The owner of an opener need not have observed a later steer. Serialize
// unseen inputs with the native lane before acknowledging the proxy exchange.
async fn preserve_peer_inputs(
    cfg: &ProxyRecorderFeedClientConfig,
    pieces: &[FeedPieceEmission],
    helper: &str,
    owner: &str,
    created: i64,
) -> Result<(), ()> {
    if owner.starts_with("seen-turn-") {
        return Ok(());
    }
    for piece in pieces {
        if piece.kind == AgentUpdateKind::UserInput {
            cfg.native_sink.record_proxy_input(
                &cfg.store, &cfg.feeder, &piece.session_id, helper, owner,
                &piece.data, created,
            ).await?;
        }
    }
    Ok(())
}

async fn persist_completed_exchange(
    cfg: &ProxyRecorderFeedClientConfig,
    completed: &CapturedProxyExchange,
) -> Result<(), ()> {
    let mut effective_owned = None;
    if cfg.store.has_split_authority() {
        if let Some(sid) = completed.session_id() {
            let helper = completed.helper_id().unwrap_or("");
            let candidate_turn_id = format!("seen-turn-{}", completed.exchange_id.trim());
            if let Ok(Some(existing_cid)) = crate::daemon::chat_history::client_message_for_turn(
                &cfg.store,
                &sid.0,
                helper,
                &candidate_turn_id,
            )
            .await
            {
                let mut cloned = completed.clone();
                if let Some(obj) = cloned.binding.as_object_mut() {
                    let labels = obj
                        .entry("labels".to_string())
                        .or_insert_with(|| json!({}));
                    if let Some(lobj) = labels.as_object_mut() {
                        lobj.insert(
                            "replayTurnClientMessageId".to_string(),
                            json!(existing_cid),
                        );
                    }
                }
                effective_owned = Some(cloned);
            }
        }
    }
    let effective = effective_owned.as_ref().unwrap_or(completed);
    let plan = cfg.handler.plan_exchange(effective);
    let created = completed.ts_ms;

    // Shared durable ownership check across native ("reported") and proxy ("seen") paths:
    // if the feed was disconnected while native hooks durably recorded this prompt or model tool
    // call under a different turnId, reconnecting and replaying the buffered proxy exchange MUST
    // NOT write a second copy or emit a second receipt under `seen-turn-{exchange}`.
    if cfg.store.has_split_authority() {
        if let (Some(ref sid), Some(ref turn_id)) = (&plan.session_id, &plan.turn_id) {
            // The spool's sealed-source cache is bounded. Durable settlement still
            // suppresses a late replay of this same turn after cache eviction.
            let turn_state = crate::daemon::chat_history::seen_turn_completion_state(
                &cfg.store, &sid.0, &plan.helper_id, turn_id,
            )
            .await
            .map_err(|_| ())?;
            if plan.pieces.iter().all(|p| {
                p.data["turnId"].as_str() == Some(turn_id.as_str())
                    && p.data["lateAfterEnd"] != true
                    && p.data["scopedAfterEnd"] != true
            }) && turn_state == crate::daemon::chat_history::TurnCompletionState::Completed
            {
                if let Some(commit) = plan.commit_state {
                    commit();
                }
                return Ok(());
            }
            // When native won the opener, the adapter can still emit seq > 1
            // on a later exchange. Check the original prompt before writing
            // that continuation into a nonexistent proxy turn.
            // An existing turn must finish even when a peer owns a later piece.
            let opener = plan.pieces.first().is_some_and(|p| p.data["pieceSeq"] == 1);
            if opener || (turn_state == crate::daemon::chat_history::TurnCompletionState::Missing
                && !crate::daemon::chat_history::has_turn_owner(
                    &cfg.store, &sid.0, &plan.helper_id, turn_id,
                ).await.map_err(|_| ())?)
            {
                if let Some(ref cid) = plan.turn_client_message_id {
                    match crate::daemon::chat_history::owner_turn_for_client_message(
                        &cfg.store,
                        &sid.0,
                        &plan.helper_id,
                        cid,
                    )
                    .await
                    {
                        Ok(Some(existing_turn_id)) if existing_turn_id != *turn_id => {
                            tracing::info!(
                                target: "nexus::proxy_recorder_feed",
                                session_id = %sid.0,
                                client_message_id = %cid,
                                existing_turn_id = %existing_turn_id,
                                proxy_turn_id = %turn_id,
                                exchange_id = %completed.exchange_id,
                                "skipping duplicate proxy replay for prompt already durably owned by another turn"
                            );
                            preserve_peer_inputs(cfg, &plan.pieces, &plan.helper_id, &existing_turn_id, created).await?;
                            if let Some(commit) = plan.commit_state {
                                commit();
                            }
                            return Ok(());
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(
                                target: "nexus::proxy_recorder_feed",
                                exchange_id = %completed.exchange_id,
                                %err,
                                "withholding proxy recorder feed ack after durable ownership lookup failure"
                            );
                            return Err(());
                        }
                    }
                }
                for tid in &plan.tool_call_ids {
                    match crate::daemon::chat_history::owner_turn_for_tool_call(
                        &cfg.store,
                        &sid.0,
                        &plan.helper_id,
                        tid,
                    )
                    .await
                    {
                        Ok(Some(existing_turn_id)) if existing_turn_id != *turn_id => {
                            tracing::info!(
                                target: "nexus::proxy_recorder_feed",
                                session_id = %sid.0,
                                tool_call_id = %tid,
                                existing_turn_id = %existing_turn_id,
                                proxy_turn_id = %turn_id,
                                exchange_id = %completed.exchange_id,
                                "skipping duplicate proxy replay for tool call already durably owned by another turn"
                            );
                            preserve_peer_inputs(cfg, &plan.pieces, &plan.helper_id, &existing_turn_id, created).await?;
                            if let Some(commit) = plan.commit_state {
                                commit();
                            }
                            return Ok(());
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(
                                target: "nexus::proxy_recorder_feed",
                                exchange_id = %completed.exchange_id,
                                %err,
                                "withholding proxy recorder feed ack after durable tool ownership lookup failure"
                            );
                            return Err(());
                        }
                    }
                }
            }
        }
    }

    let mut emissions = plan.pieces.into_iter();
    while let Some(mut emission) = emissions.next() {
        close_piece_gaps(&mut emission, &plan.omitted.lock().unwrap_or_else(|e| e.into_inner()));
        let mut destination = crate::daemon::chat_history::Destination::Pact;
        if cfg.store.has_split_authority()
            && (emission.data.get("pieceSeq").is_some()
                || emission.data["lateAfterEnd"] == true
                || emission.data["scopedAfterEnd"] == true)
        {
            // Serialize the input claim with native admission. A late proxy
            // copy of a scoped input consumes no sequence number.
            let _input_guard = if emission.kind == AgentUpdateKind::UserInput {
                let guard = cfg.native_sink.lane_mutex(&emission.session_id.0, &plan.helper_id)
                    .lock_owned().await;
                if let Some(cid) = emission.data["clientMessageId"].as_str() {
                    if let Some((owner, None)) = cfg.feeder.spool()
                        .pending_input(&emission.session_id.0, &plan.helper_id, cid).await.map_err(|_| ())? {
                        if owner.starts_with("seen-turn-") && emission.data["turnId"] == owner {
                            plan.omitted.lock().unwrap_or_else(|e| e.into_inner()).push(emission.item_position);
                            continue;
                        }
                    }
                }
                Some(guard)
            } else {
                None
            };
            destination = match crate::daemon::chat_history::record(
                &cfg.store,
                &emission.session_id,
                emission.kind,
                &emission.data,
                created,
                cfg.feeder.accepts_new_turns(),
                true,
            )
            .await
            {
                Ok(dest) => dest,
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::proxy_recorder_feed",
                        exchange_id = %completed.exchange_id,
                        %err,
                        "withholding proxy recorder feed ack after chat_history record failure"
                    );
                    return Err(());
                }
            };
        }
        match destination {
            crate::daemon::chat_history::Destination::Pact => {
                match cfg
                    .feeder
                    .observe_seen_durable(
                        &cfg.store,
                        &emission.session_id,
                        emission.kind,
                        &emission.data,
                        &emission.exchange_id,
                        emission.attempt,
                        emission.item_position,
                        emission.step_number,
                        Some(created),
                    )
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::warn!(
                            target: "nexus::proxy_recorder_feed",
                            exchange_id = %completed.exchange_id,
                            "withholding proxy recorder feed ack after non-durable observe_seen_durable(false)"
                        );
                        return Err(());
                    }
                    Err(reason) => {
                        tracing::warn!(
                            target: "nexus::proxy_recorder_feed",
                            exchange_id = %completed.exchange_id,
                            reason,
                            "withholding proxy recorder feed ack after durable spool commit failure"
                        );
                        return Err(());
                    }
                }
            }
            crate::daemon::chat_history::Destination::Plain
            | crate::daemon::chat_history::Destination::PlainIncomplete => {
                let complete = destination == crate::daemon::chat_history::Destination::Plain;
                if emission.kind == AgentUpdateKind::TurnEnd {
                    if let Some(hub) = cfg.core_events.as_ref() {
                        let field = |key: &str| emission.data[key].as_str().map(str::to_string);
                        hub.publish_turn_recorded_receipt(
                            crate::daemon::core_events::TurnRecordedReceipt {
                                agent_id: field("agentId").or_else(|| field("agent_id")),
                                session_id: emission.session_id.0.clone(),
                                helper_id: field("helperId").or_else(|| field("helper_id")),
                                step: emission
                                    .data["stepNumber"]
                                    .as_u64()
                                    .or(emission.step_number),
                                step_id: field("stepId"),
                                turn_id: field("turnId"),
                                client_message_id: field("clientMessageId"),
                                complete,
                                expected_pieces: emission.data["pieceCount"].as_u64(),
                                recorded_pieces: if complete {
                                    emission.data["pieceCount"].as_u64()
                                } else {
                                    None
                                },
                                missing_pieces: Vec::new(),
                                dropped: emission.data["dropped"] == true,
                                reason: if complete {
                                    "complete_1_to_n"
                                } else {
                                    "marked_incomplete"
                                }
                                .into(),
                                occurred_at: created,
                            },
                        );
                    }
                }
            }
            crate::daemon::chat_history::Destination::AlreadyOwnedByPeer => {
                if emission.data["pieceSeq"].as_u64().is_some_and(|seq| seq > 1) {
                    plan.omitted.lock().unwrap_or_else(|e| e.into_inner()).push(emission.item_position);
                    continue;
                }
                // The native writer won between preflight and the first insert.
                // Keep subsequent steers even when that race hid the opener.
                let peer = if let Some(cid) = emission.data["clientMessageId"].as_str() {
                    crate::daemon::chat_history::owner_turn_for_client_message(
                        &cfg.store, &emission.session_id.0, &plan.helper_id, cid,
                    ).await.map_err(|_| ())?
                } else if let Some(tool) = crate::daemon::chat_history::tool_id(&emission.data) {
                    crate::daemon::chat_history::owner_turn_for_tool_call(
                        &cfg.store, &emission.session_id.0, &plan.helper_id, tool,
                    ).await.map_err(|_| ())?
                } else { None };
                if let Some(owner) = peer {
                    preserve_peer_inputs(cfg, emissions.as_slice(), &plan.helper_id, &owner, created).await?;
                }
                break;
            }
            crate::daemon::chat_history::Destination::Incomplete => {
                tracing::warn!(
                    target: "nexus::proxy_recorder_feed",
                    exchange_id = %completed.exchange_id,
                    "withholding proxy recorder feed ack after uncommitted chat_history failure"
                );
                return Err(());
            }
        }
    }
    if let Some((notice_sid, reason, message)) = plan.loss_notice {
        if let Some(hub) = cfg.core_events.as_ref() {
            hub.publish_recording_fallback_notice(&notice_sid, &reason, &message, created);
        }
    }
    if let Some(commit) = plan.commit_state {
        commit();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn assembler_computes_safe_ack_watermark_across_interleaved_exchanges_and_gaps() {
        let mut asm = ExchangeFrameAssembler::new();

        // Exchange A opens at seq 10.
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 10,
                "kind": "request_start",
                "exchangeId": "ex-A",
                "bindingId": "b-1",
                "binding": { "sessionId": "s_1", "program": "sample-program" },
                "attempt": 1,
                "method": "POST",
                "path": "/v1/messages",
                "query": "",
                "headers": [["content-type", "application/json"]],
                "ts": 1000
            }))
            .is_none());
        assert_eq!(asm.safe_ack_seq(), 9);

        // Exchange B opens at seq 11 and ends at seq 12 while A is still open.
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 11,
                "kind": "request_start",
                "exchangeId": "ex-B",
                "bindingId": "b-1",
                "binding": { "sessionId": "s_1", "program": "sample-program" },
                "attempt": 1,
                "method": "POST",
                "path": "/v1/messages",
                "query": "",
                "headers": [],
                "ts": 1001
            }))
            .is_none());
        let done_b = asm
            .ingest_frame(&json!({
                "spoolSeq": 12,
                "kind": "exchange_end",
                "exchangeId": "ex-B",
                "bindingId": "b-1",
                "attempt": 1,
                "ok": true,
                "status": 200,
                "ts": 1002
            }))
            .expect("exchange B completes");
        assert_eq!(done_b.exchange_id, "ex-B");
        // Watermark MUST stay at 9 (before A's seq 10) while A is still open!
        assert_eq!(asm.safe_ack_seq(), 9);

        // Gap arrives at seq 13 -> marks open exchange A as truncated.
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 13,
                "kind": "recorder_gap",
                "reason": "queue_overflow",
                "droppedCount": 2,
                "ts": 1003
            }))
            .is_none());
        assert_eq!(asm.gap_count(), 1);
        assert_eq!(asm.safe_ack_seq(), 9);

        // Exchange A ends at seq 14 -> watermark jumps safely to 14.
        let done_a = asm
            .ingest_frame(&json!({
                "spoolSeq": 14,
                "kind": "exchange_end",
                "exchangeId": "ex-A",
                "bindingId": "b-1",
                "attempt": 1,
                "ok": true,
                "status": 200,
                "ts": 1004
            }))
            .expect("exchange A completes");
        assert!(done_a.truncated, "open exchange must be marked truncated on recorder_gap");
        assert_eq!(asm.safe_ack_seq(), 14);
    }

    #[cfg(unix)]
    async fn feed_fixture() -> (tempfile::TempDir, PathBuf, Arc<Store>, PactRecorderFeeder) {
        use crate::daemon::pact_recorder::{
            resolve_pact_writer_config_with_explicit_binary, PactRecorderFeeder,
        };
        use nexus_store::repos::{
            AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions,
        };
        use nexus_store::DaemonStore;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus-home");
        let runtime_dir = nexus_home.join("runtime");
        std::fs::create_dir_all(&runtime_dir).unwrap();
        std::fs::set_permissions(&nexus_home, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&runtime_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Seed a minimal fake recorder binary supporting both `root-fence` and `hook-runner`.
        let fake_bin = dir.path().join("nexus-pact-recorder");
        std::fs::write(
            &fake_bin,
            r#"#!/usr/bin/env python3
import json, os, sys
if len(sys.argv) > 1 and sys.argv[1] == "root-fence":
    print("ready", flush=True)
    while os.read(0, 1):
        pass
    sys.exit(0)
for line in sys.stdin:
    req = json.loads(line)
    if req.get("protocol") == "nexus.recording.read_auth/v1":
        print(json.dumps({
            "protocol": req["protocol"],
            "requestId": req["requestId"],
            "generation": req["generation"],
            "result": {"ok": True},
        }), flush=True)
        continue
    if req.get("protocol") == "nexus.processing.batch/v1":
        if any(e["document"]["data"].get("turnOrigin") in ("harness:command_check", "harness:summary", "unknown") for e in req["events"]):
            with open(os.path.join(os.path.dirname(__file__), "auxiliary-batches"), "a") as sample:
                print(line, file=sample, end="")
        with open(os.path.join(os.path.dirname(__file__), "documents"), "a") as docs:
            for event in req["events"]:
                print(json.dumps(event["document"]), file=docs)
        with open(os.path.join(os.path.dirname(__file__), "input-order"), "a") as observed:
            for event in req.get("events", []):
                data = event.get("document", {}).get("data", {})
                label = data.get("clientMessageId") or data.get("text") or "end"
                observed.write(str(data.get("pieceSeq")) + ":" + label + "\n")
        reply = {
            "protocol": "nexus.processing.batch/v1",
            "requestId": req["requestId"],
            "generation": req["generation"],
            "ok": True,
            "result": {"action": "continue", "count": len(req.get("events", []))},
        }
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()
"#,
        )
        .unwrap();
        std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let daemon_store = DaemonStore::open_with_transport(
            &nexus_home.join("nexus.db").to_string_lossy(),
            &nexus_home.join("transport.db").to_string_lossy(),
        )
        .await
        .expect("open store");
        let store = Arc::new(daemon_store.compatibility_store());
        let sid = SessionId("s_proxy_feed_test".to_string());
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_proxy_feed_test".into(),
                project: "default".into(),
                name: Some("proxy-feed-agent".into()),
                default_harness: Some("sample-program".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some("proxy-feed-agent".into()),
                agent: Some("sample-program".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("key-proxy-feed-test".into()),
                cwd: None,
                project: "default".into(),
                transport: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, "a_proxy_feed_test")
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: sid.0.clone(),
                agent_id: "a_proxy_feed_test".into(),
                harness: "sample-program".into(),
                cwd: None,
                transport: None,
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();

        let writer_cfg = resolve_pact_writer_config_with_explicit_binary(
            &nexus_home,
            Some(fake_bin),
            None,
        )
        .unwrap()
        .unwrap();
        let feeder = PactRecorderFeeder::start_with_sinks(writer_cfg, Some(store.clone()), None)
            .await
            .expect("start feeder");

        (dir, nexus_home, store, feeder)
    }

    #[test]
    fn interrupted_agy_verdict_does_not_invent_a_lost_chat_turn() {
        use nexus_harness_antigravity::exchange_adapter::AntigravityExchangeAdapter;
        let handler = AdapterRegistryExchangeHandler::new(vec![
            Arc::new(AntigravityExchangeAdapter::new()),
        ]);
        let mut ex = PendingExchange::new(
            1, "check".into(), "binding".into(),
            json!({"sessionId":"s_proxy_feed_test","program":"agy"}), 100,
        ).into_captured(false, Some(200), Some("interrupted".into()), false, 2);
        ex.method = "POST".into();
        ex.path = "/v1internal:streamGenerateContent".into();
        ex.request_body = json!({"request":{
            "systemInstruction":{"parts":[{"text":"Synthetic policy"}]},
            "contents":[{"role":"user","parts":[{"text":"Check command"}]}],
            "tools":[{"functionDeclarations":[{"name":"submit_verdict"}]}]
        }}).to_string().into_bytes();
        let plan = handler.plan_exchange(&ex);
        assert!(plan.turn_id.is_none() && plan.loss_notice.is_none());
        assert_eq!(plan.pieces.len(), 1);
        assert_eq!(plan.pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(plan.pieces[0].data["turnOrigin"], "harness:command_check");
        assert_eq!(plan.pieces[0].data["text"], "Check command");
        ex.request_body.clear();
        let malformed = handler.plan_exchange(&ex);
        assert_eq!(malformed.pieces.len(), 1);
        assert!(malformed.loss_notice.is_some());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn recorded_agy_verdict_preserves_both_documents_without_chat_ownership() {
        use nexus_harness_antigravity::exchange_adapter::AntigravityExchangeAdapter;
        let (dir, nexus_home, store, feeder) = feed_fixture().await;
        let cfg = ProxyRecorderFeedClientConfig {
            native_sink: crate::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home,
            store: store.clone(),
            feeder,
            handler: Arc::new(AdapterRegistryExchangeHandler::new(vec![
                Arc::new(AntigravityExchangeAdapter::new()),
            ])),
            core_events: None,
            feed_ready: Arc::new(AtomicBool::new(false)),
            shutdown: CancellationToken::new(),
        };
        let text = "<USER_REQUEST>\nClassify the following command <command>pwd</command>\n</USER_REQUEST>";
        let mut ex = PendingExchange::new(
            1, "check".into(), "binding".into(),
            json!({"sessionId":"s_proxy_feed_test","program":"agy"}), 100,
        ).into_captured(true, Some(200), None, false, 2);
        ex.method = "POST".into();
        ex.path = "/v1internal:streamGenerateContent".into();
        ex.request_body = json!({"request":{
            "systemInstruction":{"parts":[{"text":"Synthetic policy"}]},
            "contents":[{"role":"user","parts":[{"text":text}]}],
            "tools":[{"functionDeclarations":[{"name":"submit_verdict"}]}]
        }}).to_string().into_bytes();
        let response = json!({"response":{
            "candidates":[{"index":0,"finishReason":"STOP","content":{"parts":[
                {"functionCall":{"id":"verdict","name":"submit_verdict","args":{"verdict":"allow"}}}
            ]}}]
        }});
        ex.response_chunks = vec![format!("data: {response}\n\n").into_bytes()];
        persist_completed_exchange(&cfg, &ex).await.unwrap();
        ex.exchange_id = "check-again".into();
        ex.first_seq = 3;
        ex.last_seq = 4;
        persist_completed_exchange(&cfg, &ex).await.unwrap();
        ex.binding["labels"] = json!({"clientMessageId":"unlinked"});
        for (seq, id) in [(5, "unknown-a"), (7, "unknown-b")] {
            ex.exchange_id = id.into();
            ex.first_seq = seq;
            ex.last_seq = seq + 1;
            persist_completed_exchange(&cfg, &ex).await.unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while cfg.feeder.spool().tracked_bytes() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        cfg.feeder.shutdown().await;
        use crate::daemon::pact_recorder::deterministic_piece_invocation_id;
        use crate::daemon::pact_spool::RecorderPieceSource;
        let mut verdicts = std::collections::HashSet::new();
        let mut docs = Vec::new();
        for line in std::fs::read_to_string(dir.path().join("auxiliary-batches")).unwrap().lines() {
            eprintln!("AUX_BATCH {line}");
            let batch: Value = serde_json::from_str(line).unwrap();
            for event in batch["events"].as_array().unwrap() {
                let doc = &event["document"];
                if doc["kind"] == "tool_call" {
                    let data = &doc["data"];
                    let replay = deterministic_piece_invocation_id(
                        RecorderPieceSource::Seen, data["exchangeId"].as_str(), 1, 1,
                        AgentUpdateKind::ToolCall, data,
                    );
                    assert_eq!(event["invocationId"], replay);
                    assert!(verdicts.insert(replay));
                }
                docs.push(doc.clone());
            }
        }
        assert_eq!(docs.len(), 8);
        for (docs, exchange_id) in docs.chunks_exact(2).zip(["check", "check-again", "unknown-a", "unknown-b"]) {
            let origin = if exchange_id.starts_with("unknown") { "unknown" } else { "harness:command_check" };
            for doc in docs {
                assert_eq!(doc["data"]["exchangeId"], exchange_id);
                let data = &doc["data"];
                assert_eq!(data["turnOrigin"], origin);
                assert!(data.get("turnId").is_none() && data.get("clientMessageId").is_none());
            }
            assert_eq!(docs[0]["kind"], "user_input");
            assert_eq!(docs[0]["data"]["text"], text);
            assert_eq!(docs[1]["kind"], "tool_call");
            assert_eq!(docs[1]["data"]["name"], "submit_verdict");
            assert_eq!(docs[1]["data"]["input"], json!({"verdict":"allow"}));
        }
        let mut owners = store.identity_conn().query("SELECT 1 FROM chat_turn_owners", ()).await.unwrap();
        assert!(owners.next().await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn recorded_claude_summary_preserves_prefill_and_tool_result_during_main_tool() {
        use nexus_harness_core::wire::prompt_text_sha256;
        let (dir, nexus_home, store, feeder) = feed_fixture().await;
        let cfg = ProxyRecorderFeedClientConfig {
            native_sink: crate::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home,
            store: store.clone(),
            feeder,
            handler: Arc::new(AdapterRegistryExchangeHandler::new(vec![
                Arc::new(nexus_harness_claude::ClaudeExchangeAdapter::new()),
            ])),
            core_events: None,
            feed_ready: Arc::new(AtomicBool::new(false)),
            shutdown: CancellationToken::new(),
        };
        let sid = SessionId("s_proxy_feed_test".into());
        let mut first = PendingExchange::new(
            1, "mixed".into(), "binding".into(),
            json!({"sessionId":sid.0,"program":"claude"}), 100,
        ).into_captured(true, Some(200), None, false, 2);
        first.method = "POST".into();
        first.path = "/v1/messages".into();
        first.request_body = include_bytes!("../../../../harness/claude/tests/fixtures/mixed/first.json").to_vec();
        first.response_chunks = vec![include_bytes!("../../../../harness/claude/tests/fixtures/mixed/tool.sse").to_vec()];
        first.prompt_refs = json!([{"clientMessageId":"one","textSha256":prompt_text_sha256("LOOP_FIRST")}]);
        persist_completed_exchange(&cfg, &first).await.unwrap();
        for (seq, id, tail) in [
            (3, "prefill", json!([
                {"role":"user","content":"  summarize  "},
                {"role":"assistant","content":"Here is "}
            ])),
            (5, "result", json!([
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"other","content":"  output  "}]}
            ])),
        ] {
            let mut aux = first.clone();
            aux.first_seq = seq;
            aux.last_seq = seq + 1;
            aux.exchange_id = id.into();
            aux.request_headers.push(("x-nexus-purpose".into(), "summary".into()));
            let mut rows = vec![json!({"role":"user","content":"carried"}),
                                json!({"role":"assistant","content":"previous answer"})];
            rows.extend(tail.as_array().unwrap().iter().cloned());
            aux.request_body = json!({"model":"sample","messages":rows,"max_tokens":256}).to_string().into_bytes();
            aux.response_chunks = vec![json!({"type":"message","role":"assistant",
                "content":[{"type":"text","text":format!("answer-{id}")}],
                "stop_reason":"end_turn"}).to_string().into_bytes()];
            persist_completed_exchange(&cfg, &aux).await.unwrap();
        }
        let mut next = first.clone();
        next.first_seq = 7;
        next.last_seq = 8;
        next.exchange_id = "continuation".into();
        next.request_body = include_bytes!("../../../../harness/claude/tests/fixtures/mixed/second.json").to_vec();
        next.response_chunks.clear();
        next.truncated = true;
        next.prompt_refs.as_array_mut().unwrap().push(
            json!({"clientMessageId":"two","textSha256":prompt_text_sha256("LOOP_SECOND")}),
        );
        let plan = cfg.handler.plan_exchange(&next);
        assert_eq!(plan.turn_client_message_id.as_deref(), Some("one"));
        assert_eq!(plan.pieces[0].data["id"], "call_test");
        assert_eq!(plan.pieces[1].data["clientMessageId"], "two");
        persist_completed_exchange(&cfg, &next).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while cfg.feeder.spool().tracked_bytes() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        cfg.feeder.shutdown().await;
        let mut docs = Vec::new();
        for line in std::fs::read_to_string(dir.path().join("auxiliary-batches")).unwrap().lines() {
            let batch: Value = serde_json::from_str(line).unwrap();
            for event in batch["events"].as_array().unwrap() {
                let doc = &event["document"];
                if doc["data"]["turnOrigin"] == "harness:summary" {
                    assert!(doc["data"].get("turnId").is_none());
                    assert!(doc["data"].get("clientMessageId").is_none());
                    docs.push(doc.clone());
                }
            }
        }
        assert_eq!(docs.len(), 5);
        assert_eq!(docs[0]["kind"], "user_input");
        assert_eq!(docs[0]["data"]["text"], "  summarize  ");
        assert_eq!(docs[1]["data"]["prefill"], true);
        assert_eq!(docs[1]["data"]["text"], "Here is ");
        assert_eq!(docs[2]["data"]["text"], "answer-prefill");
        assert_eq!(docs[3]["kind"], "tool_call");
        assert_eq!(docs[3]["data"]["id"], "other");
        assert_eq!(docs[3]["data"]["result"], "  output  ");
        assert_eq!(docs[4]["data"]["text"], "answer-result");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn proxy_opener_keeps_later_native_inputs_once() {
        use crate::daemon::chat_history::{record, Destination};
        use nexus_contracts::{AgentUpdateKind::*, EventSink, WsEvent};

        let (dir, nexus_home, store, feeder) = feed_fixture().await;
        let gw = crate::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
        gw.attach_daemon_pact_recorder(feeder.clone());
        let sink = crate::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        let sid = SessionId("s_proxy_feed_test".into());
        let opener = json!({"turnId":"seen-turn-first","pieceSeq":1,
            "clientMessageId":"first","text":"first"});
        assert_eq!(record(&store, &sid, UserInput, &opener, 100, true, true).await.unwrap(),
            Destination::Pact);
        assert!(feeder.observe_seen_durable(&store, &sid, UserInput, &opener,
            "first", 1, 0, Some(1), Some(100)).await.unwrap());
        for id in ["first", "new-a", "new-b", "new-a"] {
            sink.emit(WsEvent::AgentUpdate {
                session_id: sid.clone(), kind: UserInput,
                data: json!({"clientMessageId":id,"text":if id == "first" { "first" } else { "same" }}),
            }).await;
        }
        sink.emit(WsEvent::AgentUpdate {
            session_id: sid.clone(), kind: TurnEnd, data: json!({"ok":true}),
        }).await;
        // A later proxy request carries the first steer again. It must lose
        // only that piece and close the original owner with no sequence hole.
        struct Replay;
        impl ProxyExchangeHandler for Replay {
            fn plan_exchange(&self, ex: &CapturedProxyExchange) -> ExchangeDispatchPlan {
                let sid = ex.session_id().unwrap();
                let mut plan = ExchangeDispatchPlan::from_pieces(vec![
                    FeedPieceEmission {
                        session_id: sid.clone(), kind: UserInput,
                        data: json!({"turnId":"seen-turn-first","pieceSeq":2,
                            "clientMessageId":"new-a","text":"same"}),
                        exchange_id: ex.exchange_id.clone(), attempt: 1,
                        item_position: 0, step_number: Some(1),
                    },
                    FeedPieceEmission {
                        session_id: sid.clone(), kind: TurnEnd,
                        data: json!({"turnId":"seen-turn-first","pieceSeq":3,"pieceCount":3}),
                        exchange_id: ex.exchange_id.clone(), attempt: 1,
                        item_position: 1, step_number: Some(1),
                    },
                ]);
                plan.session_id = Some(sid);
                plan.turn_id = Some("seen-turn-first".into());
                plan
            }
        }
        let cfg = ProxyRecorderFeedClientConfig {
            native_sink: sink, nexus_home, store: store.clone(), feeder: feeder.clone(),
            handler: Arc::new(Replay), core_events: None,
            feed_ready: Arc::new(AtomicBool::new(false)), shutdown: CancellationToken::new(),
        };
        let next = PendingExchange::new(
            3, "later".into(), "binding".into(), json!({"sessionId":sid.0}), 102,
        ).into_captured(true, Some(200), None, false, 4);
        persist_completed_exchange(&cfg, &next).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while feeder.spool().tracked_bytes() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        persist_completed_exchange(&cfg, &next).await.unwrap();
        feeder.shutdown().await;
        let docs: Vec<Value> = std::fs::read_to_string(dir.path().join("documents")).unwrap()
            .lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        let ids: Vec<_> = docs.iter().filter(|doc| doc["kind"] == "user_input")
            .map(|doc| doc["data"]["clientMessageId"].as_str().unwrap()).collect();
        assert_eq!(ids, ["first", "new-a", "new-b"]);
        assert_eq!(docs.len(), 4);
        assert!(docs.iter().all(|doc| doc["data"]["turnId"] == "seen-turn-first"));
        assert_eq!(docs[3]["kind"], "turn_end");
        assert_eq!(docs[3]["data"]["pieceCount"], 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shared_tool_keeps_later_native_inputs_once() {
        use crate::daemon::chat_history::{record, Destination};
        use nexus_contracts::{AgentUpdateKind::*, EventSink, WsEvent};

        let (dir, _, store, feeder) = feed_fixture().await;
        let gw = crate::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
        gw.attach_daemon_pact_recorder(feeder.clone());
        let sink = crate::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
            .with_gateway_stream(gw);
        let sid = SessionId("s_proxy_feed_test".into());
        for (index, (kind, mut data)) in [
            (UserInput, json!({"text":"already","clientMessageId":"already"})),
            (ToolCall, json!({"id":"shared","tool":"lookup","status":"in_progress"})),
        ].into_iter().enumerate() {
            data["turnId"] = "seen-turn-overlap".into();
            data["pieceSeq"] = (index + 1).into();
            assert_eq!(record(&store, &sid, kind, &data, 100, true, true).await.unwrap(), Destination::Pact);
            assert!(feeder.observe_seen_durable(&store, &sid, kind, &data,
                "overlap", 1, index, Some(1), Some(100)).await.unwrap());
        }
        for (kind, data) in [
            (UserInput, json!({"clientMessageId":"open","text":"open"})),
            (Text, json!({"text":"before"})),
            (ToolCall, json!({"id":"shared","tool":"lookup","status":"in_progress"})),
            (ToolCall, json!({"id":"shared","tool":"lookup","status":"completed"})),
            (UserInput, json!({"clientMessageId":"five","text":"same"})),
            (Text, json!({"text":"after"})),
            (UserInput, json!({"clientMessageId":"already","text":"already"})),
            (UserInput, json!({"clientMessageId":"eight","text":"same"})),
            (TurnEnd, json!({"ok":true})),
        ] {
            sink.emit(WsEvent::AgentUpdate {session_id:sid.clone(), kind, data}).await;
        }
        // The same input flowing in the opposite direction also loses its claim.
        let replay = json!({"turnId":"seen-turn-overlap","pieceSeq":3,
            "clientMessageId":"five","text":"same"});
        assert_eq!(record(&store, &sid, UserInput, &replay, 101, true, true).await.unwrap(),
            Destination::AlreadyOwnedByPeer);

        let end = json!({"turnId":"seen-turn-overlap","pieceSeq":3,"pieceCount":3,"ok":true});
        assert_eq!(record(&store, &sid, TurnEnd, &end, 102, true, true).await.unwrap(),
            Destination::Pact);
        assert!(feeder.observe_seen_durable(&store, &sid, TurnEnd, &end,
            "overlap", 1, 3, Some(1), Some(102)).await.unwrap());

        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while feeder.spool().tracked_bytes() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        feeder.shutdown().await;
        let docs: Vec<Value> = std::fs::read_to_string(dir.path().join("documents")).unwrap()
            .lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(docs.len(), 9, "{docs:?}");
        assert_eq!(docs.iter().filter(|doc| doc["kind"] == "tool_call").count(), 1);
        for id in ["open", "five", "eight", "already"] {
            assert_eq!(docs.iter().filter(|doc| doc["kind"] == "user_input"
                && doc["data"]["clientMessageId"] == id).count(), 1, "{docs:?}");
        }
        let turn = &docs.iter().find(|doc| doc["data"]["clientMessageId"] == "open")
            .unwrap()["data"]["turnId"];
        let native: Vec<_> = docs.iter().filter(|doc| &doc["data"]["turnId"] == turn).collect();
        assert_eq!(native.len(), 6, "{docs:?}");
        for (index, kind) in ["user_input", "text", "user_input", "text", "user_input", "turn_end"]
            .into_iter().enumerate() {
            assert_eq!(native[index]["kind"], kind);
            assert_eq!(native[index]["data"]["pieceSeq"], index + 1);
        }
        assert_eq!(native[2]["data"]["clientMessageId"], "five");
        assert_eq!(native[3]["data"]["text"], "after");
        assert_eq!(native[4]["data"]["clientMessageId"], "eight");
        assert_eq!(native[5]["data"]["pieceCount"], 6);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mixed_tool_feed_keeps_the_turn_when_a_hook_races_the_second_prompt() {
        use crate::daemon::chat_history::{record, Destination};
        use nexus_harness_core::wire::prompt_text_sha256;
        use nexus_contracts::{EventSink, WsEvent};
        for order in ["hook-first", "proxy-first", "concurrent", "native-opener", "proxy-only-steer", "pact-steer"] {
            let (_dir, nexus_home, store, feeder) = feed_fixture().await;
            if order != "pact-steer" {
                std::fs::write(nexus_home.join("nexus.toml"), "[recording]\nenabled = false\n").unwrap();
            }
            let gw = crate::daemon::gateway_stream_socket::GatewayStreamPublisher::new(64);
            gw.attach_daemon_pact_recorder(feeder.clone());
            let cfg = ProxyRecorderFeedClientConfig {
                native_sink: crate::daemon::services::ws_sink::WsSink::new(64, Some(store.clone()))
                    .with_gateway_stream(gw),
                nexus_home,
                store: store.clone(),
                feeder,
                handler: Arc::new(AdapterRegistryExchangeHandler::new(vec![
                    Arc::new(nexus_harness_claude::ClaudeExchangeAdapter::new()),
                ])),
                core_events: None,
                feed_ready: Arc::new(AtomicBool::new(false)),
                shutdown: CancellationToken::new(),
            };
            let sid = SessionId("s_proxy_feed_test".into());
            let mut first = PendingExchange::new(
                1, "mixed".into(), "binding".into(),
                json!({"sessionId":sid.0,"program":"claude"}), 100,
            ).into_captured(true, Some(200), None, false, 2);
            first.method = "POST".into();
            first.path = "/v1/messages".into();
            first.request_body = include_bytes!("../../../../harness/claude/tests/fixtures/mixed/first.json").to_vec();
            first.response_chunks = vec![include_bytes!("../../../../harness/claude/tests/fixtures/mixed/tool.sse").to_vec()];
            first.prompt_refs = json!([{"clientMessageId":"one","textSha256":prompt_text_sha256("LOOP_FIRST")}]);
            if matches!(order, "native-opener" | "proxy-only-steer") {
                for (seq, cid, text) in [(1, "one", "LOOP_FIRST"), (2, "two", "LOOP_SECOND")] {
                    if order == "proxy-only-steer" && seq == 2 { break; }
                    let data = json!({"turnId":"turn_native","pieceSeq":seq,"clientMessageId":cid,"text":text});
                    assert_eq!(record(&store, &sid, AgentUpdateKind::UserInput, &data, 99, false, false)
                        .await.unwrap(), Destination::Plain);
                }
            }
            if order == "pact-steer" {
                cfg.native_sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(), kind: AgentUpdateKind::UserInput,
                    data: json!({"clientMessageId":"one","text":"LOOP_FIRST","producerTurnId":"A"}),
                }).await;
            }
            persist_completed_exchange(&cfg, &first).await.unwrap();

            let mut next = first.clone();
            next.first_seq = 3;
            next.last_seq = 4;
            next.exchange_id = "mixed-next".into();
            next.request_body = include_bytes!("../../../../harness/claude/tests/fixtures/mixed/second.json").to_vec();
            next.response_chunks.clear();
            next.truncated = true;
            next.prompt_refs.as_array_mut().unwrap().push(
                json!({"clientMessageId":"two","textSha256":prompt_text_sha256("LOOP_SECOND")}),
            );
            let plan = cfg.handler.plan_exchange(&next);
            assert_eq!(plan.turn_client_message_id.as_deref(), Some("one"));
            assert_eq!(plan.pieces.len(), 3);
            if order == "pact-steer" {
                let owner = |cid| crate::daemon::chat_history::owner_turn_for_client_message(
                    &store, &sid.0, "", cid,
                );
                let tid = owner("one").await.unwrap().unwrap();
                store.identity_conn().execute(
                    "CREATE TRIGGER refuse_link BEFORE INSERT ON chat_prompt_links
                     WHEN NEW.identifier='two' BEGIN SELECT RAISE(ABORT,'injected link failure'); END", (),
                ).await.unwrap();
                assert!(persist_completed_exchange(&cfg, &next).await.is_err());
                assert!(owner("two").await.unwrap().is_none());
                assert_eq!(cfg.feeder.spool().pending_input(&sid.0,"","two").await.unwrap(),
                    Some((tid.clone(), Some(2))));
                assert_eq!(cfg.native_sink.next_foreground_sequence(&sid), Some(3));
                cfg.native_sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(), kind: AgentUpdateKind::Text,
                    data: json!({"text":"after steer","producerTurnId":"A"}),
                }).await;
                assert_eq!(cfg.native_sink.next_foreground_sequence(&sid), Some(4));
                // A late native copy cannot consume an extra sequence number.
                for (kind, data) in [
                    (AgentUpdateKind::UserInput, json!({"clientMessageId":"two","text":"LOOP_SECOND"})),
                    (AgentUpdateKind::TurnEnd, json!({"ok":true})),
                ] {
                    cfg.native_sink.emit(WsEvent::AgentUpdate {session_id:sid.clone(), kind, data}).await;
                }
                tokio::time::timeout(std::time::Duration::from_secs(15), async {
                    while crate::daemon::chat_history::seen_turn_completion_state(&store, &sid.0, "", &tid)
                        .await.unwrap() != crate::daemon::chat_history::TurnCompletionState::Completed {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                }).await.unwrap();
                // The ACK can precede identity repair. Retry must only fill
                // the missing link, even though the native owner is now sealed.
                store.identity_conn().execute("DROP TRIGGER refuse_link", ()).await.unwrap();
                persist_completed_exchange(&cfg, &next).await.unwrap();
                persist_completed_exchange(&cfg, &next).await.unwrap();
                assert_eq!(owner("two").await.unwrap().as_deref(), Some(tid.as_str()));
                assert!(cfg.feeder.spool().pending_input(&sid.0,"","two").await.unwrap().is_none());
                let bytes = std::fs::read_to_string(_dir.path().join("input-order")).unwrap();
                assert_eq!(bytes.lines().collect::<Vec<_>>(), ["1:one", "2:two", "3:after steer", "4:end"]);
                cfg.native_sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(), kind: AgentUpdateKind::UserInput,
                    data: json!({"clientMessageId":"three","text":"next","producerTurnId":"B"}),
                }).await;
                let next_tid = owner("three").await.unwrap().unwrap();
                assert_eq!(cfg.native_sink.next_foreground_sequence(&sid), Some(2));
                cfg.native_sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(), kind: AgentUpdateKind::UserInput,
                    data: json!({"clientMessageId":"two","text":"LOOP_SECOND","producerTurnId":"A"}),
                }).await;
                assert_eq!(cfg.native_sink.active_foreground_turn_id(&sid).as_deref(), Some(next_tid.as_str()));
                assert_eq!(cfg.native_sink.next_foreground_sequence(&sid), Some(2));
                cfg.native_sink.emit(WsEvent::AgentUpdate {
                    session_id: sid.clone(), kind: AgentUpdateKind::TurnEnd,
                    data: json!({"ok":true,"producerTurnId":"B"}),
                }).await;
                tokio::time::timeout(std::time::Duration::from_secs(15), async {
                    while crate::daemon::chat_history::seen_turn_completion_state(&store, &sid.0, "", &next_tid)
                        .await.unwrap() != crate::daemon::chat_history::TurnCompletionState::Completed {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                }).await.unwrap();
                cfg.feeder.shutdown().await;
                continue;
            }
            if matches!(order, "native-opener" | "proxy-only-steer") {
                persist_completed_exchange(&cfg, &next).await.unwrap();
                persist_completed_exchange(&cfg, &next).await.unwrap();
                let mut rows = store.identity_conn().query(
                    "SELECT t.turn_id, p.seq, p.data FROM chat_plain_pieces p JOIN chat_turn_owners t
                     ON p.turn_position=t.position ORDER BY t.position,p.seq", (),
                ).await.unwrap();
                for seq in 1..=2 {
                    let row = rows.next().await.unwrap().unwrap();
                    assert_eq!(row.get::<String>(0).unwrap(), "turn_native");
                    assert_eq!(row.get::<i64>(1).unwrap(), seq);
                    let piece: Value = serde_json::from_str(&row.get::<String>(2).unwrap()).unwrap();
                    assert_eq!(piece["clientMessageId"], if seq == 1 { "one" } else { "two" });
                    assert_eq!(piece["text"], if seq == 1 { "LOOP_FIRST" } else { "LOOP_SECOND" });
                }
                assert!(rows.next().await.unwrap().is_none());
                cfg.feeder.shutdown().await;
                continue;
            }
            let data = json!({"turnId":"turn_backup","pieceSeq":1,"clientMessageId":"two","text":"LOOP_SECOND"});
            let hook = record(&store, &sid, AgentUpdateKind::UserInput, &data, 101, false, false);
            let proxy = persist_completed_exchange(&cfg, &next);
            let (saved, backup) = match order {
                "hook-first" => {
                    let backup = hook.await;
                    (proxy.await, backup)
                }
                "proxy-first" => (proxy.await, hook.await),
                _ => tokio::join!(proxy, hook),
            };
            saved.unwrap();
            let hook_won = backup.unwrap() == Destination::Plain;
            if order != "concurrent" {
                assert_eq!(hook_won, order == "hook-first");
            }
            let replay = cfg.handler.plan_exchange(&next);
            assert_eq!(replay.pieces.len(), if hook_won { 2 } else { 3 });
            assert_eq!(replay.pieces[0].kind, AgentUpdateKind::ToolCall);
            let end = replay.pieces.last().unwrap();
            assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
            assert_eq!(end.data["clientMessageId"], "one");
            assert_eq!(end.data["pieceCount"], end.data["pieceSeq"]);
            let mut rows = store.identity_conn().query(
                "SELECT t.turn_id, p.seq, p.data FROM chat_plain_pieces p JOIN chat_turn_owners t
                 ON p.turn_position=t.position ORDER BY t.position,p.seq", (),
            ).await.unwrap();
            let mut inputs = 0;
            let mut seen = 0;
            while let Some(row) = rows.next().await.unwrap() {
                let piece: Value = serde_json::from_str(&row.get::<String>(2).unwrap()).unwrap();
                if piece["clientMessageId"] == "two" && piece["text"] == "LOOP_SECOND" {
                    inputs += 1;
                }
                if row.get::<String>(0).unwrap() == "seen-turn-mixed" {
                    seen += 1;
                    assert_eq!(row.get::<i64>(1).unwrap(), seen);
                }
            }
            assert_eq!(inputs, 1);
            assert_eq!(end.data["pieceCount"], seen);
            cfg.feeder.shutdown().await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restarted_proxy_retries_from_durable_pair_and_keeps_orphan_tail_once() {
        use crate::daemon::chat_history::{record, Destination};

        let (_dir, nexus_home, store, feeder) = feed_fixture().await;
        let cfg = ProxyRecorderFeedClientConfig {
            handler: Arc::new(AdapterRegistryExchangeHandler::open(&nexus_home, vec![])),
            native_sink: crate::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home,
            store,
            feeder,
            core_events: None,
            feed_ready: Arc::new(AtomicBool::new(false)),
            shutdown: CancellationToken::new(),
        };
        let mut cursor = RecorderFeedCursor {
            version: PROTOCOL_VERSION as u32,
            instance_id: "old".into(),
            acked_seq: 10,
        };
        cfg.handler.persist_watermark(&cursor).unwrap();
        for retry in [false, true] {
            let (client, mut proxy) = tokio::io::duplex(4096);
            let ready = json!({"ok":true,"instanceId":"new","lastAckedSeq":10});
            write_frame(&mut proxy, ready.to_string().as_bytes())
                .await
                .unwrap();
            if retry {
                write_frame(&mut proxy, br#"{"kind":"recorder_gap","spoolSeq":11}"#)
                    .await
                    .unwrap();
            }
            tokio::io::AsyncWriteExt::shutdown(&mut proxy)
                .await
                .unwrap();
            drive_feed_stream(&cfg, client, "test", &mut cursor).await;
            cfg.handler.verify_watermark(&cursor).unwrap();
            let saved = load_recorder_feed_cursor(&cfg.nexus_home);
            assert_eq!(saved.instance_id, if retry { "new" } else { "old" });
            assert_eq!(saved.acked_seq, if retry { 11 } else { 10 });
        }

        let sid = SessionId("s_proxy_feed_test".into());
        for (turn, seq, expected) in [
            ("seen-turn-tail", 4, Destination::PlainIncomplete),
            ("seen-turn-tail", 4, Destination::PlainIncomplete),
            ("seen-turn-next", 1, Destination::Plain),
        ] {
            let data = json!({"turnId":turn,"pieceSeq":seq,"text":"answer"});
            let dest = record(
                &cfg.store,
                &sid,
                AgentUpdateKind::Text,
                &data,
                100,
                false,
                true,
            )
            .await
            .unwrap();
            assert_eq!(dest, expected);
        }
        let mut rows = cfg
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM chat_plain_pieces p JOIN chat_turn_owners t
                 ON p.turn_position=t.position WHERE t.session_id='s_proxy_feed_test'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            2
        );
        cfg.feeder.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_feed_client_commits_before_ack_and_withholds_ack_on_spool_failure() {
        use std::os::unix::fs::PermissionsExt;
        let (_dir, nexus_home, store, feeder) = feed_fixture().await;
        let runtime_dir = nexus_home.join("runtime");
        // Write endpoint JSON + token and spin up a real Unix-socket mock proxy feed.
        let sock_path = runtime_dir.join("proxy-recorder-feed.sock");
        let token_path = runtime_dir.join("recorder-feed.token");
        let expected_token = "0123456789abcdef0123456789abcdef";
        std::fs::write(&token_path, expected_token).unwrap();
        std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let endpoint = RecorderFeedEndpoint {
            version: 1,
            transport: "unix".into(),
            address: sock_path.to_string_lossy().into_owned(),
            token_path: token_path.to_string_lossy().into_owned(),
        };
        std::fs::write(
            runtime_dir.join(RECORDER_FEED_ENDPOINT_FILENAME),
            serde_json::to_vec(&endpoint).unwrap(),
        )
        .unwrap();

        let listener = tokio::net::UnixListener::bind(&sock_path).expect("bind unix socket");
        let acked_seqs: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let acked_for_srv = acked_seqs.clone();
        let server_task = tokio::spawn(async move {
            let frames = vec![
                json!({
                    "spoolSeq": 1,
                    "kind": "request_start",
                    "exchangeId": "ex-1",
                    "bindingId": "b-1",
                    "binding": { "sessionId": "s_proxy_feed_test", "program": "sample-program" },
                    "attempt": 1,
                    "method": "POST",
                    "path": "/v1/messages",
                    "query": "",
                    "headers": [["content-type", "application/json"]],
                    "step": { "stepNumber": 7 },
                    "ts": 1000
                }),
                json!({
                    "spoolSeq": 2,
                    "kind": "request_piece",
                    "exchangeId": "ex-1",
                    "bindingId": "b-1",
                    "attempt": 1,
                    "data": BASE64.encode(br#"{"messages":[{"role":"user","content":"hello"}]}"#),
                    "ts": 1001
                }),
                json!({
                    "spoolSeq": 3,
                    "kind": "response_head",
                    "exchangeId": "ex-1",
                    "bindingId": "b-1",
                    "attempt": 1,
                    "status": 200,
                    "headers": [["content-type", "application/json"]],
                    "ts": 1002
                }),
                json!({
                    "spoolSeq": 4,
                    "kind": "response_piece",
                    "exchangeId": "ex-1",
                    "bindingId": "b-1",
                    "attempt": 1,
                    "data": BASE64.encode(br#"{"type":"message","content":[{"type":"text","text":"hi"}]}"#),
                    "ts": 1003
                }),
                json!({
                    "spoolSeq": 5,
                    "kind": "exchange_end",
                    "exchangeId": "ex-1",
                    "bindingId": "b-1",
                    "attempt": 1,
                    "ok": true,
                    "status": 200,
                    "ts": 1004
                }),
            ];

            for _conn_idx in 0..20 {
                let Ok(Ok((stream, _))) =
                    tokio::time::timeout(Duration::from_secs(5), listener.accept()).await
                else {
                    break;
                };
                let (mut r, mut w) = tokio::io::split(stream);
                let Ok(hs_bytes) = read_frame(&mut r).await else {
                    continue;
                };
                let hs: Value = serde_json::from_slice(&hs_bytes).unwrap();
                assert_eq!(hs["token"], expected_token);
                let after_seq = hs["afterSeq"].as_u64().unwrap_or(0);
                let ready = json!({
                    "version": 1,
                    "ok": true,
                    "instanceId": "proxy-inst-1",
                    "oldestAvailableSeq": 1,
                    "lastAckedSeq": after_seq
                })
                .to_string();
                let _ = write_frame(&mut w, ready.as_bytes()).await;

                for f in &frames {
                    if f["spoolSeq"].as_u64().unwrap() <= after_seq {
                        continue;
                    }
                    let bytes = f.to_string().into_bytes();
                    if write_frame(&mut w, &bytes).await.is_err() {
                        break;
                    }
                }
                if let Ok(Ok(ack_bytes)) =
                    tokio::time::timeout(Duration::from_millis(400), read_frame(&mut r)).await
                {
                    if let Ok(msg) = serde_json::from_slice::<Value>(&ack_bytes) {
                        if let Some(seq) = msg["ack"].as_u64() {
                            acked_for_srv.lock().unwrap().push(seq);
                            if seq >= 5 {
                                break;
                            }
                        }
                    }
                }
            }
        });

        struct TestTurnHandler;
        impl ProxyExchangeHandler for TestTurnHandler {
            fn plan_exchange(&self, exchange: &CapturedProxyExchange) -> ExchangeDispatchPlan {
                let Some(sid) = exchange.session_id() else {
                    return ExchangeDispatchPlan::empty();
                };
                let step = exchange.step_number();
                ExchangeDispatchPlan::from_pieces(vec![
                    FeedPieceEmission {
                        session_id: sid.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: json!({ "turnId": "seen-t1", "pieceSeq": 1, "text": "hello" }),
                        exchange_id: exchange.exchange_id.clone(),
                        attempt: exchange.attempt.max(1),
                        item_position: 0,
                        step_number: step,
                    },
                    FeedPieceEmission {
                        session_id: sid,
                        kind: AgentUpdateKind::TurnEnd,
                        data: json!({ "turnId": "seen-t1", "pieceSeq": 2, "pieceCount": 2 }),
                        exchange_id: exchange.exchange_id.clone(),
                        attempt: exchange.attempt.max(1),
                        item_position: 1,
                        step_number: step,
                    },
                ])
            }
        }

        // First connection: inject ENOSPC so durable spool commit fails -> client MUST NOT ack!
        feeder.spool().set_simulated_enospc(true);
        let shutdown = CancellationToken::new();
        let client = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            native_sink: crate::daemon::services::ws_sink::WsSink::new(64, None),
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: Arc::new(TestTurnHandler),
            core_events: None,
            feed_ready: Arc::new(AtomicBool::new(false)),
            shutdown: shutdown.clone(),
        });

        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            acked_seqs.lock().unwrap().is_empty(),
            "client must withhold proxy ack when durable spool commit fails"
        );
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 0);

        // Clear ENOSPC so reconnect replays seq 1..=5, commits durably, and ACKs seq 5.
        feeder.spool().set_simulated_enospc(false);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if acked_seqs.lock().unwrap().contains(&5) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("reconnected client must replay, commit, and ack spoolSeq 5");
        assert_eq!(load_recorder_feed_cursor(&nexus_home).acked_seq, 5);

        shutdown.cancel();
        let _ = client.await;
        let _ = server_task.await;
        feeder.shutdown().await;
    }

    #[test]
    fn retry_resets_per_attempt_request_body_and_preserves_first_seq_and_failures() {
        let mut asm = ExchangeFrameAssembler::new();
        let body1 = br#"{"messages":[{"role":"user","content":"attempt one"}]}"#;
        let body2 = br#"{"messages":[{"role":"user","content":"attempt two"}]}"#;

        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 1, "kind": "request_start", "exchangeId": "ex-retry",
                "bindingId": "b-1", "binding": { "sessionId": "s1", "program": "sample-program" },
                "attempt": 1, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]], "ts": 100
            }))
            .is_none());
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 2, "kind": "request_piece", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(body1), "ts": 101
            }))
            .is_none());
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 3, "kind": "attempt_failed", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 1, "status": 502, "reason": "bad_gateway", "ts": 102
            }))
            .is_none());
        // Proxy sends full request again under the same exchangeId for attempt 2.
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 4, "kind": "request_start", "exchangeId": "ex-retry",
                "bindingId": "b-1", "binding": { "sessionId": "s1", "program": "sample-program" },
                "attempt": 2, "method": "POST", "path": "/v1/messages", "query": "",
                "headers": [["content-type", "application/json"]], "ts": 103
            }))
            .is_none());
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 5, "kind": "request_piece", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 2, "data": BASE64.encode(body2), "ts": 104
            }))
            .is_none());
        // Stale attempt-1 piece arriving late must be ignored.
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 6, "kind": "request_piece", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 1, "data": BASE64.encode(b"stale"), "ts": 105
            }))
            .is_none());
        assert!(asm
            .ingest_frame(&json!({
                "spoolSeq": 7, "kind": "response_head", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 2, "status": 200, "headers": [], "ts": 106
            }))
            .is_none());
        let cap = asm
            .ingest_frame(&json!({
                "spoolSeq": 8, "kind": "exchange_end", "exchangeId": "ex-retry",
                "bindingId": "b-1", "attempt": 2, "ok": true, "status": 200, "ts": 107
            }))
            .expect("completed retry exchange");

        assert_eq!(cap.first_seq, 1, "must preserve first_seq across retry");
        assert_eq!(cap.attempt, 2);
        assert_eq!(cap.failed_attempts.len(), 1);
        assert_eq!(cap.failed_attempts[0].status, 502);
        assert_eq!(
            cap.request_body, body2,
            "retry request_body must contain only attempt 2 bytes (never concatenated JSON)"
        );
    }

    #[test]
    fn drain_orphans_evicts_capacity_overflow_as_explicit_truncated_exchanges() {
        let mut asm = ExchangeFrameAssembler::new();
        for i in 1..=(MAX_PENDING_EXCHANGES + 1) {
            assert!(asm
                .ingest_frame(&json!({
                    "spoolSeq": i as u64,
                    "kind": "request_start",
                    "exchangeId": format!("ex-cap-{i}"),
                    "bindingId": "b-1",
                    "binding": { "sessionId": "s1", "program": "sample-program" },
                    "attempt": 1,
                    "method": "POST",
                    "path": "/v1/messages",
                    "query": "",
                    "headers": [],
                    "ts": 1000 + i as i64
                }))
                .is_none());
        }
        let evicted = asm.drain_orphans();
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].exchange_id, "ex-cap-1");
        assert!(!evicted[0].ok);
        assert!(evicted[0].truncated);
        assert_eq!(
            evicted[0].end_reason.as_deref(),
            Some("pending_capacity_evicted")
        );
        assert_eq!(asm.open_exchange_count(), MAX_PENDING_EXCHANGES);

        // Feeding an evicted header-only exchange (empty body) into AdapterRegistryExchangeHandler
        // MUST emit an explicit durable incomplete+dropped TurnEnd piece and operator loss notice
        // (never 0 pieces advancing ACK silently).
        struct EmptyBodyAdapter;
        impl ModelExchangeAdapter for EmptyBodyAdapter {
            fn program(&self) -> &'static str {
                "sample-program"
            }
            fn supports_wire_format(&self, _format: nexus_harness_core::wire::WireFormat) -> bool {
                true
            }
            fn translate_exchange(
                &self,
                exchange: &nexus_harness_core::wire::RawProxyExchange,
                _state: &mut AdapterLaneState,
            ) -> nexus_harness_core::wire::NormalizedExchange {
                nexus_harness_core::wire::NormalizedExchange {
                    exchange_id: exchange.exchange_id.clone(),
                    attempt: exchange.attempt,
                    step_number: exchange.step_number,
                    wire_format: nexus_harness_core::wire::WireFormat::Unknown,
                    turn_id: None,
                    request_kind: nexus_harness_core::wire::RequestKind::Unknown,
                    classification_reason: "empty_body".into(),
                    caller: exchange.caller.clone(),
                    matched_prompt: None,
                    stop_reason: None,
                    awaiting_tool_result: false,
                    incomplete: true,
                    events: Vec::new(),
                    recorder_pieces: Vec::new(),
                }
            }
        }
        let mut evicted_ex = evicted[0].clone();
        evicted_ex.binding = json!({ "sessionId": "s1", "agentId": "a1", "program": "sample-program" });
        let handler = AdapterRegistryExchangeHandler::new(vec![Arc::new(EmptyBodyAdapter)]);
        let plan = handler.plan_exchange(&evicted_ex);
        assert_eq!(plan.pieces.len(), 1);
        assert_eq!(plan.pieces[0].kind, AgentUpdateKind::TurnEnd);
        assert_eq!(plan.pieces[0].data["incomplete"], true);
        assert_eq!(plan.pieces[0].data["dropped"], true);
        assert_eq!(plan.pieces[0].data["incompleteReason"], "pending_capacity_evicted");
        assert!(plan.loss_notice.is_some());
    }

    #[test]
    fn adapter_handler_state_protects_active_lanes_and_refuses_oversized_active_snapshot() {
        // 1. Active lanes are never evicted when lane count reaches capacity.
        let mut state = AdapterHandlerState::default();
        let mut active_lane = AdapterLaneState::default();
        active_lane.active_turn_id = Some("seen-turn-active".into());
        active_lane.pending_tool_call_ids.insert("toolu_keep".into());
        active_lane.consume_client_message_id("cm_keep");
        state.record_commit(None, None, "s_active\0".into(), active_lane);

        for i in 0..=MAX_TRACKED_ADAPTER_LANES {
            let mut idle = AdapterLaneState::default();
            if i % 2 == 0 {
                idle.consume_client_message_id(&format!("cm_idle_{i}"));
            }
            state.record_commit(None, None, format!("s_idle_{i}\0"), idle);
        }
        assert!(
            state.lanes.contains_key("s_active\0"),
            "active lane must never be evicted at lane capacity"
        );
        let kept = &state.lanes.get("s_active\0").unwrap().1;
        assert!(kept.is_client_message_consumed("cm_keep"));
        assert!(kept.pending_tool_call_ids.contains("toolu_keep"));

        // 2. Rejected send guard removes provisional prompt ref on drop; accepted send commits.
        let tracker = Arc::new(crate::daemon::delivery_confirmation::DeliveryConfirmationTracker::new());
        {
            let _rejected_guard = tracker.arm_delivered_prompt("s_rej", "cm_rejected_a", "same text");
            // dropped without commit() -> must be removed
        }
        assert!(tracker.recent_prompt_refs("s_rej").is_empty());
        let accepted_guard = tracker.arm_delivered_prompt("s_rej", "cm_accepted_b", "same text");
        accepted_guard.commit();
        let refs = tracker.recent_prompt_refs("s_rej");
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].client_message_id, "cm_accepted_b");

        // 3. Snapshot exceeding MAX_STATE_FILE_BYTES with active lanes only must return Err
        //    (withholding proxy ACK rather than writing an unloadable snapshot).
        let mut huge_state = AdapterHandlerState::default();
        let big_pad = "x".repeat(512 * 1024);
        for i in 0..40 {
            let mut active = AdapterLaneState::default();
            active.active_turn_id = Some(format!("seen-turn-{i}-{big_pad}"));
            huge_state.record_commit(None, None, format!("s_huge_{i}\0"), active);
        }
        let err = serialize_bounded_adapter_state(&huge_state)
            .expect_err("oversized active-only snapshot must fail instead of writing & ACKing");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
