//! Direct Core client for `nexus-proxy`'s private disk-spooled recorder feed.
//!
//! Connects to the Unix domain socket (or owner-only Windows named pipe) advertised in
//! `<NEXUS_HOME>/runtime/proxy-recorder-feed-endpoint.json`, authenticates with the private
//! token, assembles Stage 3/4/5 frames per `exchangeId`, hands completed exchanges to a
//! program-specific adapter handler, persists resulting `"seen"` pieces durably via
//! [`PactRecorderFeeder::observe_seen_durable`], and sends `{ "ack": spoolSeq }` ONLY AFTER
//! durable commit across the safe-ack watermark of all open exchanges.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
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

const PROTOCOL_VERSION: u64 = 1;
const MAX_WIRE_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_ENDPOINT_FILE_BYTES: u64 = 16 * 1024;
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
}

/// One finished piece produced by a [`ProxyExchangeHandler`] ready for [`PactRecorderFeeder::observe_seen_durable`].
#[derive(Debug, Clone, PartialEq)]
pub struct FeedPieceEmission {
    pub session_id: SessionId,
    pub kind: AgentUpdateKind,
    pub data: Value,
    pub exchange_id: String,
    pub step_number: Option<u64>,
}

const MAX_TRACKED_ADAPTER_LANES: usize = 512;
const MAX_COMMITTED_EXCHANGES: usize = 2_048;

#[derive(Default)]
struct AdapterHandlerState {
    lanes: HashMap<String, (u64, AdapterLaneState)>,
    next_use_seq: u64,
    committed_order: VecDeque<String>,
    committed_set: HashSet<String>,
}

impl AdapterHandlerState {
    fn is_committed(&self, exchange_id: &str) -> bool {
        self.committed_set.contains(exchange_id)
    }

    fn record_commit(&mut self, session_id: String, state: AdapterLaneState, exchange_id: String) {
        self.next_use_seq = self.next_use_seq.wrapping_add(1);
        let seq = self.next_use_seq;
        if self.lanes.len() >= MAX_TRACKED_ADAPTER_LANES && !self.lanes.contains_key(&session_id) {
            if let Some(oldest_key) = self
                .lanes
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(k, _)| k.clone())
            {
                self.lanes.remove(&oldest_key);
            }
        }
        self.lanes.insert(session_id, (seq, state));
        if self.committed_set.insert(exchange_id.clone()) {
            self.committed_order.push_back(exchange_id);
            while self.committed_order.len() > MAX_COMMITTED_EXCHANGES {
                if let Some(evicted) = self.committed_order.pop_front() {
                    self.committed_set.remove(&evicted);
                }
            }
        }
    }
}

/// Transactional dispatch result returned by [`ProxyExchangeHandler`].
///
/// `commit_state` is invoked ONLY AFTER every emitted piece has been durably persisted via
/// [`PactRecorderFeeder::observe_seen_durable`], ensuring a crash or spool-write failure never
/// advances per-session adapter lane state ahead of what was durably committed.
pub struct ExchangeDispatchPlan {
    pub pieces: Vec<FeedPieceEmission>,
    pub commit_state: Option<Box<dyn FnOnce() + Send>>,
}

impl ExchangeDispatchPlan {
    pub fn empty() -> Self {
        Self {
            pieces: Vec::new(),
            commit_state: None,
        }
    }

    pub fn from_pieces(pieces: Vec<FeedPieceEmission>) -> Self {
        Self {
            pieces,
            commit_state: None,
        }
    }
}

/// Pluggable Core translation handler converting a completed [`CapturedProxyExchange`] into
/// recorder pieces for adapted programs (returning an empty plan for programs without an adapter
/// so their native hooks remain the `"reported"` source).
pub trait ProxyExchangeHandler: Send + Sync {
    fn plan_exchange(&self, exchange: &CapturedProxyExchange) -> ExchangeDispatchPlan;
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
/// registered [`ModelExchangeAdapter`] for `exchange.binding.program`, and commits per-session
/// [`AdapterLaneState`] only after every emitted piece is durably spooled.
pub struct AdapterRegistryExchangeHandler {
    adapters: HashMap<String, Arc<dyn ModelExchangeAdapter>>,
    state: Arc<Mutex<AdapterHandlerState>>,
}

impl AdapterRegistryExchangeHandler {
    pub fn new(adapters: Vec<Arc<dyn ModelExchangeAdapter>>) -> Self {
        let mut by_program = HashMap::new();
        for adapter in adapters {
            by_program.insert(adapter.program().to_ascii_lowercase(), adapter);
        }
        Self {
            adapters: by_program,
            state: Arc::new(Mutex::new(AdapterHandlerState::default())),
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
        let Some(session_id) = exchange.session_id() else {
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
            prompt_refs: parse_prompt_origin_refs(&exchange.prompt_refs),
            caller: caller_from_binding(&exchange.binding, &session_id, program),
            occurred_at_ms: exchange.ts_ms,
            truncated,
        };

        let mut staged_state = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_committed(&exchange.exchange_id) {
                // Exchange already durably committed before an unacked reconnect (for example,
                // while an older interleaved exchange was still open); skip re-translating so
                // lane state never double-advances on replay.
                return ExchangeDispatchPlan::empty();
            }
            guard
                .lanes
                .get(&session_id.0)
                .map(|(_, st)| st.clone())
                .unwrap_or_default()
        };
        let normalized = adapter.translate_exchange(&raw, &mut staged_state);
        let pieces: Vec<FeedPieceEmission> = normalized
            .recorder_pieces
            .into_iter()
            .map(|piece| FeedPieceEmission {
                session_id: session_id.clone(),
                kind: piece.kind,
                data: piece.data,
                exchange_id: exchange.exchange_id.clone(),
                step_number,
            })
            .collect();

        let state = Arc::clone(&self.state);
        let sid_key = session_id.0;
        let exchange_id = exchange.exchange_id.clone();
        ExchangeDispatchPlan {
            pieces,
            commit_state: Some(Box::new(move || {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                guard.record_commit(sid_key, staged_state, exchange_id);
            })),
        }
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
    /// `MAX_PENDING_EXCHANGES` so an abandoned exchange cannot pin the proxy spool forever.
    pub fn prune_orphans(&mut self) {
        let now = Instant::now();
        self.pending
            .retain(|_, ex| now.duration_since(ex.opened_at) <= ORPHAN_EXCHANGE_TIMEOUT);
        if self.pending.len() > MAX_PENDING_EXCHANGES {
            let mut order: BTreeMap<u64, String> = BTreeMap::new();
            for (id, ex) in &self.pending {
                order.insert(ex.first_seq, id.clone());
            }
            let excess = self.pending.len().saturating_sub(MAX_PENDING_EXCHANGES);
            for (_seq, id) in order.into_iter().take(excess) {
                self.pending.remove(&id);
            }
        }
    }

    /// Ingest one decoded JSON spool record from `nexus-proxy` and return a completed exchange
    /// when `exchange_end` or `request_stopped` closes it.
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

        match kind {
            "request_start" => {
                let binding = frame.get("binding").cloned().unwrap_or(Value::Null);
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, binding.clone(), ts_ms));
                ex.last_seq = ex.last_seq.max(seq);
                if !binding.is_null() {
                    ex.binding = binding;
                }
                if let Some(a) = frame.get("attempt").and_then(Value::as_u64) {
                    ex.attempt = a as u32;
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
                self.prune_orphans();
                None
            }
            "request_piece" => {
                let ex = self
                    .pending
                    .entry(exchange_id.clone())
                    .or_insert_with(|| PendingExchange::new(seq, exchange_id, binding_id, Value::Null, ts_ms));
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
                        attempt: frame.get("attempt").and_then(Value::as_u64).unwrap_or(1) as u32,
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
                ex.last_seq = ex.last_seq.max(seq);
                if let Some(a) = frame.get("attempt").and_then(Value::as_u64) {
                    ex.attempt = a as u32;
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

/// Load persisted cursor from `<NEXUS_HOME>/runtime/proxy-recorder-feed-cursor.json`.
pub fn load_recorder_feed_cursor(nexus_home: &Path) -> RecorderFeedCursor {
    let path = nexus_home
        .join("runtime")
        .join(RECORDER_FEED_CURSOR_FILENAME);
    let Ok(meta) = std::fs::symlink_metadata(&path) else {
        return RecorderFeedCursor::default();
    };
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_ENDPOINT_FILE_BYTES {
        return RecorderFeedCursor::default();
    }
    std::fs::read(&path)
        .ok()
        .and_then(|b| serde_json::from_slice::<RecorderFeedCursor>(&b).ok())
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
    pub nexus_home: PathBuf,
    pub store: Arc<Store>,
    pub feeder: PactRecorderFeeder,
    pub handler: Arc<dyn ProxyExchangeHandler>,
    pub core_events: Option<Arc<crate::daemon::core_events::CoreEventHub>>,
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
        let _ = save_recorder_feed_cursor(&cfg.nexus_home, cursor);
        return SessionOutcome::ResetCursorAndRetry;
    }

    if !instance_id.is_empty() {
        cursor.instance_id = instance_id;
    }
    if oldest_available > cursor.acked_seq.saturating_add(1) {
        tracing::warn!(
            target: "nexus::proxy_recorder_feed",
            cursor = cursor.acked_seq,
            oldest_available,
            "proxy recorder spool evicted unacked records before reconnect"
        );
    }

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

        if let Some(completed) = assembler.ingest_frame(&frame) {
            let plan = cfg.handler.plan_exchange(&completed);
            let created = completed.ts_ms;
            for emission in plan.pieces {
                let mut destination = crate::daemon::chat_history::Destination::Pact;
                if cfg.store.has_split_authority()
                    && (emission.data.get("pieceSeq").is_some()
                        || emission.data["lateAfterEnd"] == true
                        || emission.data["scopedAfterEnd"] == true)
                {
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
                            return SessionOutcome::Disconnected { progressed: false };
                        }
                    };
                }
                match destination {
                    crate::daemon::chat_history::Destination::Pact => {
                        if let Err(reason) = cfg
                            .feeder
                            .observe_seen_durable(
                                &cfg.store,
                                &emission.session_id,
                                emission.kind,
                                &emission.data,
                                &emission.exchange_id,
                                emission.step_number,
                            )
                            .await
                        {
                            // NEVER acknowledge the proxy spool or commit adapter lane state when
                            // durable spool commit failed! Reconnecting replays from the unacked
                            // watermark.
                            tracing::warn!(
                                target: "nexus::proxy_recorder_feed",
                                exchange_id = %completed.exchange_id,
                                reason,
                                "withholding proxy recorder feed ack after durable spool commit failure"
                            );
                            return SessionOutcome::Disconnected { progressed: false };
                        }
                    }
                    crate::daemon::chat_history::Destination::Plain => {
                        if emission.kind == AgentUpdateKind::TurnEnd {
                            if let Some(hub) = cfg.core_events.as_ref() {
                                let field = |key: &str| {
                                    emission.data[key].as_str().map(str::to_string)
                                };
                                hub.publish_turn_recorded_receipt(
                                    crate::daemon::core_events::TurnRecordedReceipt {
                                        agent_id: field("agentId")
                                            .or_else(|| field("agent_id")),
                                        session_id: emission.session_id.0.clone(),
                                        helper_id: field("helperId")
                                            .or_else(|| field("helper_id")),
                                        step: emission
                                            .data["stepNumber"]
                                            .as_u64()
                                            .or(emission.step_number),
                                        step_id: field("stepId"),
                                        turn_id: field("turnId"),
                                        client_message_id: field("clientMessageId"),
                                        complete: true,
                                        expected_pieces: emission.data["pieceCount"].as_u64(),
                                        recorded_pieces: emission.data["pieceCount"].as_u64(),
                                        missing_pieces: Vec::new(),
                                        dropped: emission.data["dropped"] == true,
                                        reason: "complete_1_to_n".into(),
                                        occurred_at: created,
                                    },
                                );
                            }
                        }
                    }
                    crate::daemon::chat_history::Destination::Incomplete => {
                        tracing::warn!(
                            target: "nexus::proxy_recorder_feed",
                            exchange_id = %completed.exchange_id,
                            "withholding proxy recorder feed ack after incomplete chat_history destination"
                        );
                        return SessionOutcome::Disconnected { progressed: false };
                    }
                }
            }
            if let Some(commit) = plan.commit_state {
                commit();
            }
        }

        let safe_ack = assembler.safe_ack_seq();
        if safe_ack > cursor.acked_seq {
            let next_cursor = RecorderFeedCursor {
                version: PROTOCOL_VERSION as u32,
                instance_id: cursor.instance_id.clone(),
                acked_seq: safe_ack,
            };
            if let Err(err) = save_recorder_feed_cursor(&cfg.nexus_home, &next_cursor) {
                tracing::warn!(
                    target: "nexus::proxy_recorder_feed",
                    %err,
                    "failed to persist recorder feed cursor; withholding proxy ack"
                );
                return SessionOutcome::Disconnected { progressed: false };
            }
            let ack_msg = json!({ "ack": safe_ack }).to_string();
            let ack_res = tokio::select! {
                biased;
                _ = cfg.shutdown.cancelled() => return SessionOutcome::Shutdown,
                res = tokio::time::timeout(HANDSHAKE_TIMEOUT, write_frame(&mut writer, ack_msg.as_bytes())) => res,
            };
            if !matches!(ack_res, Ok(Ok(()))) {
                return SessionOutcome::Disconnected { progressed };
            }
            *cursor = next_cursor;
            progressed = true;
        }
    }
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
    #[tokio::test]
    async fn unix_feed_client_commits_before_ack_and_withholds_ack_on_spool_failure() {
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
    if req.get("protocol") == "nexus.processing.batch/v1":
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
                        step_number: step,
                    },
                    FeedPieceEmission {
                        session_id: sid,
                        kind: AgentUpdateKind::TurnEnd,
                        data: json!({ "turnId": "seen-t1", "pieceSeq": 2, "pieceCount": 2 }),
                        exchange_id: exchange.exchange_id.clone(),
                        step_number: step,
                    },
                ])
            }
        }

        // First connection: inject ENOSPC so durable spool commit fails -> client MUST NOT ack!
        feeder.spool().set_simulated_enospc(true);
        let shutdown = CancellationToken::new();
        let client = spawn_proxy_recorder_feed_client(ProxyRecorderFeedClientConfig {
            nexus_home: nexus_home.clone(),
            store: store.clone(),
            feeder: feeder.clone(),
            handler: Arc::new(TestTurnHandler),
            core_events: None,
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
}
