//! Raw proxy stream ingestion, caller enrichment, text-based delivery matching,
//! and numbered fan-out to local readers.
//!
//! Records follow the 5-kind + gap NDJSON wire shape shared with the SDK:
//! `start`, `request_piece`, `response_head`, `response_piece`, `end`, and `gap`.
//! Readers never hold up a single byte of model traffic; slow readers catch up
//! from the bounded ring buffer by `number`, or observe a `gap` marker if they
//! fall past the ring capacity.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use hmac::{Hmac, Mac};
use nexus_contracts::{Caller, ContractError, SessionId};
use nexus_store::repos::{
    canonical_step_dedup_key, AgentRuntimes, ConversationSteps, NewConversationStep, Sessions,
    StepStamp,
};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::{watch, Notify};

type HmacSha256 = Hmac<Sha256>;

/// Header authenticating loopback `GET /nexus/v1/stream` readers using the
/// shared 32-byte control key (`<ts_ms>.<hex_hmac>`).
pub const STREAM_PROOF_HEADER: &str = "x-nexus-stream-proof";
/// Response header naming the proxy process run (`instanceId`) so Nexus resets
/// its stream cursor cleanly when the proxy restarts without guessing.
pub const STREAM_INSTANCE_HEADER: &str = "x-nexus-stream-instance";

use crate::daemon::delivery_confirmation::{DeliveryConfirmationInput, DeliveryLifecycleMeta};
use crate::daemon::AppState;
use nexus_harness_core::wire::{
    detect_wire_format, response_chunk_has_visible_text_delta, RequestPromptScanner, WireFormat,
};

const UNKNOWN: &str = "unknown";
const MAX_RING_RECORDS: usize = 4_096;
const MAX_RING_BYTES: usize = 16 * 1024 * 1024;
const MAX_ACTIVE_EXCHANGES: usize = 1_024;
const DEFAULT_READ_LIMIT: usize = 256;
const MAX_READ_LIMIT: usize = 1_024;
const MAX_WAIT_MS: u64 = 10_000;

/// Idempotently allocate the durable conversation step for one proxied model exchange.
/// Shared by `plugin.proxy.evaluate_request` (pre-send) and `RawStreamHub::ingest` so the
/// proxy, the recorder feed, and the core raw stream carry the exact same `StepStamp`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn allocate_proxy_exchange_step(
    state: &AppState,
    session_id: &str,
    helper_id: Option<String>,
    turn_id: Option<String>,
    parent_turn_id: Option<String>,
    exchange_id: &str,
    headers: &[(String, String)],
    ts_ms: i64,
) -> Option<StepStamp> {
    if session_id.trim().is_empty() || exchange_id.trim().is_empty() {
        return None;
    }
    let provider_id = headers
        .iter()
        .find(|(k, _)| {
            let lower = k.to_ascii_lowercase();
            lower == "x-request-id"
                || lower == "anthropic-request-id"
                || lower == "x-client-request-id"
        })
        .map(|(_, v)| v.as_str());
    let dedup_key =
        canonical_step_dedup_key("model_exchange", provider_id, Some(exchange_id), Some(0));
    match ConversationSteps::new(&state.store)
        .allocate_step(NewConversationStep {
            session_id: session_id.to_string(),
            helper_id,
            turn_id: turn_id.or_else(|| Some(exchange_id.to_string())),
            parent_turn_id,
            step_id: None,
            dedup_key,
            kind: "model_exchange".to_string(),
            source: "proxy".to_string(),
            occurred_at_ms: Some(ts_ms),
            payload: None,
        })
        .await
    {
        Ok(alloc) => Some(alloc.step.stamp()),
        Err(error) => {
            tracing::error!(
                target: "nexus::conversation_steps",
                session_id = %session_id,
                exchange_id = %exchange_id,
                error = %error,
                "failed to allocate durable step number for proxied exchange"
            );
            None
        }
    }
}

/// Caller identity attached by Nexus to every raw-stream exchange.
/// Any field Nexus does not know is `"unknown"`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RawStreamCaller {
    pub agent: String,
    pub session: String,
    pub program: String,
    pub model: String,
    pub login: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

impl Default for RawStreamCaller {
    fn default() -> Self {
        Self {
            agent: UNKNOWN.to_string(),
            session: UNKNOWN.to_string(),
            program: UNKNOWN.to_string(),
            model: UNKNOWN.to_string(),
            login: UNKNOWN.to_string(),
            labels: BTreeMap::new(),
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// One numbered record on the raw proxy stream.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RawStreamRecord {
    Start {
        #[serde(default)]
        number: u64,
        #[serde(rename = "exchangeId")]
        exchange_id: String,
        #[serde(rename = "bindingId")]
        binding_id: String,
        #[serde(default)]
        ts: i64,
        method: String,
        path: String,
        #[serde(default)]
        query: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<RawStreamCaller>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<StepStamp>,
        #[serde(
            default,
            rename = "hookChanges",
            skip_serializing_if = "Vec::is_empty"
        )]
        hook_changes: Vec<crate::daemon::plugin_runtime::ProxyHookChange>,
        #[serde(
            default,
            rename = "beforeHeaders",
            skip_serializing_if = "Option::is_none"
        )]
        before_headers: Option<Vec<(String, String)>>,
        #[serde(
            default,
            rename = "beforeBodyBase64",
            skip_serializing_if = "Option::is_none"
        )]
        before_body_base64: Option<String>,
        #[serde(
            default,
            rename = "beforeBodyOmitted",
            skip_serializing_if = "is_false"
        )]
        before_body_omitted: bool,
        #[serde(
            default,
            rename = "beforeBodyBytes",
            skip_serializing_if = "Option::is_none"
        )]
        before_body_bytes: Option<usize>,
        #[serde(
            default,
            rename = "beforeBodySha256",
            skip_serializing_if = "Option::is_none"
        )]
        before_body_sha256: Option<String>,
    },
    RequestPiece {
        #[serde(default)]
        number: u64,
        #[serde(rename = "exchangeId")]
        exchange_id: String,
        #[serde(rename = "bindingId")]
        binding_id: String,
        #[serde(default)]
        ts: i64,
        data: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<RawStreamCaller>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<StepStamp>,
    },
    ResponseHead {
        #[serde(default)]
        number: u64,
        #[serde(rename = "exchangeId")]
        exchange_id: String,
        #[serde(rename = "bindingId")]
        binding_id: String,
        #[serde(default)]
        ts: i64,
        status: u16,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<RawStreamCaller>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<StepStamp>,
    },
    ResponsePiece {
        #[serde(default)]
        number: u64,
        #[serde(rename = "exchangeId")]
        exchange_id: String,
        #[serde(rename = "bindingId")]
        binding_id: String,
        #[serde(default)]
        ts: i64,
        data: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<RawStreamCaller>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<StepStamp>,
    },
    End {
        #[serde(default)]
        number: u64,
        #[serde(rename = "exchangeId")]
        exchange_id: String,
        #[serde(rename = "bindingId")]
        binding_id: String,
        #[serde(default)]
        ts: i64,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<RawStreamCaller>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<StepStamp>,
    },
    Gap {
        #[serde(rename = "oldestAvailable")]
        oldest_available: u64,
        #[serde(rename = "requestedAfter")]
        requested_after: u64,
    },
}

impl RawStreamRecord {
    pub fn number(&self) -> Option<u64> {
        match self {
            Self::Start { number, .. }
            | Self::RequestPiece { number, .. }
            | Self::ResponseHead { number, .. }
            | Self::ResponsePiece { number, .. }
            | Self::End { number, .. } => Some(*number),
            Self::Gap { .. } => None,
        }
    }

    pub fn exchange_id(&self) -> Option<&str> {
        match self {
            Self::Start { exchange_id, .. }
            | Self::RequestPiece { exchange_id, .. }
            | Self::ResponseHead { exchange_id, .. }
            | Self::ResponsePiece { exchange_id, .. }
            | Self::End { exchange_id, .. } => Some(exchange_id.as_str()),
            Self::Gap { .. } => None,
        }
    }

    pub fn caller(&self) -> Option<&RawStreamCaller> {
        match self {
            Self::Start { caller, .. }
            | Self::RequestPiece { caller, .. }
            | Self::ResponseHead { caller, .. }
            | Self::ResponsePiece { caller, .. }
            | Self::End { caller, .. } => caller.as_ref(),
            Self::Gap { .. } => None,
        }
    }

    fn set_number(&mut self, value: u64) {
        match self {
            Self::Start { number, .. }
            | Self::RequestPiece { number, .. }
            | Self::ResponseHead { number, .. }
            | Self::ResponsePiece { number, .. }
            | Self::End { number, .. } => *number = value,
            Self::Gap { .. } => {}
        }
    }

    fn set_caller(&mut self, value: RawStreamCaller) {
        match self {
            Self::Start { caller, .. }
            | Self::RequestPiece { caller, .. }
            | Self::ResponseHead { caller, .. }
            | Self::ResponsePiece { caller, .. }
            | Self::End { caller, .. } => *caller = Some(value),
            Self::Gap { .. } => {}
        }
    }

    fn set_step(&mut self, value: Option<StepStamp>) {
        match self {
            Self::Start { step, .. }
            | Self::RequestPiece { step, .. }
            | Self::ResponseHead { step, .. }
            | Self::ResponsePiece { step, .. }
            | Self::End { step, .. } => *step = value,
            Self::Gap { .. } => {}
        }
    }

    fn approx_bytes(&self) -> usize {
        match self {
            Self::Start {
                method,
                path,
                query,
                headers,
                hook_changes,
                before_headers,
                before_body_base64,
                before_body_sha256,
                ..
            } => {
                128 + method.len()
                    + path.len()
                    + query.len()
                    + headers.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
                    + hook_changes
                        .iter()
                        .map(|c| {
                            32 + c.plugin_id.len()
                                + c.action.len()
                                + c.reason.as_deref().map_or(0, str::len)
                        })
                        .sum::<usize>()
                    + before_headers.as_ref().map_or(0, |hs| {
                        hs.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
                    })
                    + before_body_base64.as_deref().map_or(0, str::len)
                    + before_body_sha256.as_deref().map_or(0, str::len)
            }
            Self::RequestPiece { data, .. } | Self::ResponsePiece { data, .. } => 96 + data.len(),
            Self::ResponseHead { headers, .. } => {
                128 + headers.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
            }
            Self::End { reason, .. } => 96 + reason.as_deref().map_or(0, str::len),
            Self::Gap { .. } => 64,
        }
    }
}

/// Route metadata recorded when Nexus opens a proxy route so incoming raw stream
/// records can be correlated to their agent, session, and program.
#[derive(Debug, Clone)]
pub struct RouteBindingMeta {
    pub agent_id: String,
    pub session_id: String,
    pub program: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug)]
struct ActiveExchange {
    caller: RawStreamCaller,
    session_id: Option<String>,
    agent_id: Option<String>,
    headed: bool,
    path: String,
    headers: Vec<(String, String)>,
    wire_format: WireFormat,
    request_stopped: bool,
    prompt_scanner: RequestPromptScanner,
    delivery_evaluated: bool,
    bound_client_message_ids: Vec<String>,
    seen_by_proxy_at_ms: Option<i64>,
    answer_begun_at_ms: Option<i64>,
    response_line_tail: Vec<u8>,
    response_status: Option<u16>,
    step: Option<StepStamp>,
}

fn hook_changes_stopped_request(
    hook_changes: &[crate::daemon::plugin_runtime::ProxyHookChange],
) -> bool {
    hook_changes.iter().any(|change| {
        matches!(
            change.action.trim().to_ascii_lowercase().as_str(),
            "stop" | "stopped" | "block" | "blocked" | "deny" | "denied" | "reject" | "rejected"
        )
    })
}

struct StoredRecord {
    number: u64,
    bytes: usize,
    record: RawStreamRecord,
}

struct Ring {
    records: VecDeque<StoredRecord>,
    total_bytes: usize,
    last_number: u64,
    max_records: usize,
    max_bytes: usize,
}

impl Ring {
    fn new(max_records: usize, max_bytes: usize) -> Self {
        Self {
            records: VecDeque::new(),
            total_bytes: 0,
            last_number: 0,
            max_records: max_records.max(1),
            max_bytes: max_bytes.max(1024),
        }
    }

    fn push(&mut self, mut record: RawStreamRecord) -> RawStreamRecord {
        self.last_number += 1;
        let num = self.last_number;
        record.set_number(num);
        let bytes = record.approx_bytes();
        self.records.push_back(StoredRecord {
            number: num,
            bytes,
            record: record.clone(),
        });
        self.total_bytes += bytes;
        while self.records.len() > self.max_records
            || (self.records.len() > 1 && self.total_bytes > self.max_bytes)
        {
            if let Some(old) = self.records.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(old.bytes);
            }
        }
        record
    }

    fn read_after(&self, after: u64, limit: usize) -> (Vec<RawStreamRecord>, u64) {
        let mut out = Vec::new();
        let cap = limit.clamp(1, MAX_READ_LIMIT);
        if let Some(oldest) = self.records.front() {
            if after > 0 && oldest.number > after.saturating_add(1) {
                out.push(RawStreamRecord::Gap {
                    oldest_available: oldest.number,
                    requested_after: after,
                });
            }
        }
        for entry in &self.records {
            if entry.number > after {
                out.push(entry.record.clone());
                if out.len() >= cap {
                    break;
                }
            }
        }
        (out, self.last_number)
    }
}

/// Daemon-wide raw proxy stream hub: binds routes to callers, matches dispatched
/// message text against raw request pieces, and fans out numbered records to readers.
pub struct RawStreamHub {
    bindings: Mutex<HashMap<String, RouteBindingMeta>>,
    exchanges: Mutex<HashMap<String, ActiveExchange>>,
    ring: Mutex<Ring>,
    notify: Notify,
}

impl Default for RawStreamHub {
    fn default() -> Self {
        Self::with_limits(MAX_RING_RECORDS, MAX_RING_BYTES)
    }
}

impl RawStreamHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(max_records: usize, max_bytes: usize) -> Self {
        Self {
            bindings: Mutex::new(HashMap::new()),
            exchanges: Mutex::new(HashMap::new()),
            ring: Mutex::new(Ring::new(max_records, max_bytes)),
            notify: Notify::new(),
        }
    }

    pub fn register_binding(&self, binding_id: impl Into<String>, meta: RouteBindingMeta) {
        let mut guard = self.bindings.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= 2_048 {
            guard.clear();
        }
        guard.insert(binding_id.into(), meta);
    }

    pub fn unregister_binding(&self, binding_id: &str) {
        if let Ok(mut guard) = self.bindings.lock() {
            guard.remove(binding_id);
        }
    }

    /// Look up the owning agent ID for an exchange seen on the raw stream (active or still in ring)
    /// so `proxy.exchange.stop` targets only that agent's proxy slot.
    pub fn agent_for_exchange(&self, exchange_id: &str) -> Option<String> {
        if let Ok(guard) = self.exchanges.lock() {
            if let Some(active) = guard.get(exchange_id) {
                if let Some(aid) = active.agent_id.as_deref().filter(|s| !s.is_empty()) {
                    return Some(aid.to_string());
                }
                if !active.caller.agent.is_empty() && active.caller.agent != "unknown" {
                    return Some(active.caller.agent.clone());
                }
            }
        }
        if let Ok(ring) = self.ring.lock() {
            for entry in ring.records.iter().rev() {
                if entry.record.exchange_id() == Some(exchange_id) {
                    if let Some(caller) = entry.record.caller() {
                        if !caller.agent.is_empty() && caller.agent != "unknown" {
                            return Some(caller.agent.clone());
                        }
                    }
                }
            }
        }
        None
    }

    pub fn last_number(&self) -> u64 {
        self.ring
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_number
    }

    pub fn read_after(&self, after: u64, limit: usize) -> (Vec<RawStreamRecord>, u64) {
        self.ring
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .read_after(after, limit)
    }

    pub async fn wait_after(
        &self,
        after: u64,
        wait: Duration,
        limit: usize,
    ) -> (Vec<RawStreamRecord>, u64) {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (records, last) = self.read_after(after, limit);
            if !records.is_empty() || wait.is_zero() {
                return (records, last);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return (Vec::new(), last);
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return self.read_after(after, limit);
            }
        }
    }

    /// Accept one raw record from the proxy, enrich with caller metadata,
    /// confirm message arrival by text in request pieces, and publish to readers.
    pub async fn ingest(&self, state: &AppState, mut record: RawStreamRecord) -> RawStreamRecord {
        if matches!(record, RawStreamRecord::Gap { .. }) {
            return record;
        }
        match &record {
            RawStreamRecord::Start {
                exchange_id,
                binding_id,
                ts,
                path,
                headers,
                caller,
                step: existing_step,
                hook_changes,
                ..
            } => {
                let (resolved_caller, session_id, agent_id, headed) =
                    self.resolve_caller(state, binding_id, caller.as_ref()).await;
                let request_stopped = hook_changes_stopped_request(hook_changes);
                let stamped = if let Some(stamp) = existing_step.clone() {
                    Some(stamp)
                } else if let Some(ref sid) = session_id {
                    let helper_id = resolved_caller.labels.get("helperId").cloned();
                    let parent_turn_id = resolved_caller.labels.get("parentTurnId").cloned();
                    let turn_id = resolved_caller
                        .labels
                        .get("turnId")
                        .cloned()
                        .or_else(|| Some(exchange_id.clone()));
                    let ts_ms = if *ts > 0 { *ts } else { nexus_common::now() };
                    allocate_proxy_exchange_step(
                        state,
                        sid,
                        helper_id,
                        turn_id,
                        parent_turn_id,
                        exchange_id,
                        headers,
                        ts_ms,
                    )
                    .await
                } else {
                    None
                };
                {
                    let mut ex = self.exchanges.lock().unwrap_or_else(|e| e.into_inner());
                    if ex.len() >= MAX_ACTIVE_EXCHANGES {
                        ex.clear();
                    }
                    ex.insert(
                        exchange_id.clone(),
                        ActiveExchange {
                            caller: resolved_caller.clone(),
                            session_id,
                            agent_id,
                            headed,
                            path: path.clone(),
                            headers: headers.clone(),
                            wire_format: detect_wire_format(path),
                            request_stopped,
                            prompt_scanner: RequestPromptScanner::new(),
                            delivery_evaluated: false,
                            bound_client_message_ids: Vec::new(),
                            seen_by_proxy_at_ms: None,
                            answer_begun_at_ms: None,
                            response_line_tail: Vec::new(),
                            response_status: None,
                            step: stamped.clone(),
                        },
                    );
                }
                record.set_caller(resolved_caller);
                record.set_step(stamped);
            }
            RawStreamRecord::RequestPiece {
                exchange_id,
                binding_id,
                ts,
                data,
                caller,
                ..
            } => {
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(data.as_bytes())
                    .unwrap_or_default();
                let mut existing_meta = self
                    .exchanges
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(exchange_id)
                    .map(|e| (e.caller.clone(), e.step.clone()));
                if existing_meta.is_none() {
                    let (resolved_caller, session_id, agent_id, headed) =
                        self.resolve_caller(state, binding_id, caller.as_ref()).await;
                    existing_meta = Some((resolved_caller.clone(), None));
                    self.exchanges
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(
                            exchange_id.clone(),
                            ActiveExchange {
                                caller: resolved_caller,
                                session_id,
                                agent_id,
                                headed,
                                path: "/v1/messages".into(),
                                headers: Vec::new(),
                                wire_format: WireFormat::Anthropic,
                                request_stopped: false,
                                prompt_scanner: RequestPromptScanner::new(),
                                delivery_evaluated: false,
                                bound_client_message_ids: Vec::new(),
                                seen_by_proxy_at_ms: None,
                                answer_begun_at_ms: None,
                                response_line_tail: Vec::new(),
                                response_status: None,
                                step: None,
                            },
                        );
                }

                let check_target = {
                    let mut ex = self.exchanges.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = ex.get_mut(exchange_id) {
                        if !entry.request_stopped && !entry.delivery_evaluated && !decoded.is_empty()
                        {
                            entry.prompt_scanner.push_bytes(&decoded);
                        }
                        if !entry.request_stopped
                            && !entry.delivery_evaluated
                            && entry.prompt_scanner.is_complete()
                        {
                            entry.delivery_evaluated = true;
                            let summary = entry.prompt_scanner.summary();
                            entry.session_id.clone().map(|sid| {
                                (
                                    sid,
                                    entry.agent_id.clone(),
                                    entry.caller.program.clone(),
                                    entry.headed,
                                    entry.path.clone(),
                                    entry.headers.clone(),
                                    entry.step.clone(),
                                    summary,
                                )
                            })
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };

                if let Some((
                    session_id,
                    agent_id,
                    program,
                    headed,
                    path,
                    headers,
                    step_stamp,
                    scanned,
                )) = check_target
                {
                    let ts_ms = if *ts > 0 { *ts } else { nexus_common::now() };
                    let matched = state
                        .delivery_confirmation
                        .match_scanned_request_prompts(
                            state,
                            &session_id,
                            &path,
                            &headers,
                            &scanned,
                        )
                        .await;
                    if !matched.is_empty() {
                        let matched_ids: Vec<String> = matched
                            .iter()
                            .map(|m| m.client_message_id.clone())
                            .collect();
                        if let Some(entry) = self
                            .exchanges
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get_mut(exchange_id)
                        {
                            entry.bound_client_message_ids = matched_ids.clone();
                            entry.seen_by_proxy_at_ms = Some(ts_ms);
                        }
                        for item in &matched {
                            let pos = state.delivery_confirmation.assign_proxy_position(
                                &session_id,
                                Some(&item.client_message_id),
                                Some(
                                    crate::daemon::delivery_confirmation::NativeDeliveryPosition {
                                        index: Some(item.message_index as u64),
                                        ts_ms: Some(ts_ms),
                                    },
                                ),
                                ts_ms,
                            );
                            let input = DeliveryConfirmationInput {
                                harness: &program,
                                session_id: &session_id,
                                agent_id: agent_id.as_deref(),
                                client_message_id: Some(&item.client_message_id),
                                provider: None,
                                proxy_routed: true,
                                headed,
                                proxy_input_seen: Some(pos),
                                transcript_seen: None,
                            };
                            let lifecycle = DeliveryLifecycleMeta {
                                stage: "in_request",
                                exchange_id: Some(exchange_id),
                                client_message_ids: &matched_ids,
                                sent_at_ms: Some(item.sent_at_ms),
                                seen_by_proxy_at_ms: Some(ts_ms),
                                step_number: step_stamp.as_ref().map(|s| s.step_number),
                                step_id: step_stamp.as_ref().map(|s| s.step_id.as_str()),
                            };
                            state
                                .delivery_confirmation
                                .confirm_with_lifecycle(&state.ws, &input, None, lifecycle)
                                .await;
                        }
                    }
                }

                let (resolved_caller, resolved_step) = match existing_meta {
                    Some((c, s)) => (c, s),
                    None => (RawStreamCaller::default(), None),
                };
                record.set_caller(resolved_caller);
                record.set_step(resolved_step);
            }
            RawStreamRecord::ResponseHead {
                exchange_id,
                binding_id,
                status,
                caller,
                ..
            } => {
                let cached = {
                    let mut ex = self.exchanges.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = ex.get_mut(exchange_id) {
                        entry.response_status = Some(*status);
                        Some((entry.caller.clone(), entry.step.clone()))
                    } else {
                        None
                    }
                };
                let (resolved_caller, resolved_step) = match cached {
                    Some((c, s)) => (c, s),
                    None => (
                        self.resolve_caller(state, binding_id, caller.as_ref()).await.0,
                        None,
                    ),
                };
                record.set_caller(resolved_caller);
                record.set_step(resolved_step);
            }
            RawStreamRecord::ResponsePiece {
                exchange_id,
                binding_id,
                ts,
                data,
                caller,
                ..
            } => {
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(data.as_bytes())
                    .unwrap_or_default();
                let (cached, first_answer_emit) = {
                    let mut ex = self.exchanges.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = ex.get_mut(exchange_id) {
                        let mut emit = None;
                        let status_ok = entry
                            .response_status
                            .is_none_or(|s| (200..300).contains(&s));
                        if status_ok
                            && !entry.bound_client_message_ids.is_empty()
                            && entry.answer_begun_at_ms.is_none()
                            && !decoded.is_empty()
                        {
                            const MAX_RESPONSE_LINE_TAIL: usize = 64 * 1024;
                            let mut combined =
                                Vec::with_capacity(entry.response_line_tail.len() + decoded.len());
                            combined.extend_from_slice(&entry.response_line_tail);
                            combined.extend_from_slice(&decoded);
                            let visible =
                                response_chunk_has_visible_text_delta(entry.wire_format, &combined);
                            if visible {
                                entry.response_line_tail.clear();
                                let ts_ms = if *ts > 0 { *ts } else { nexus_common::now() };
                                entry.answer_begun_at_ms = Some(ts_ms);
                                if let Some(sid) = entry.session_id.clone() {
                                    emit = Some((
                                        sid,
                                        entry.agent_id.clone(),
                                        entry.bound_client_message_ids.clone(),
                                        ts_ms,
                                        entry.step.clone(),
                                    ));
                                }
                            } else {
                                // Keep only the trailing partial line (bounded) so an SSE event
                                // split across chunk boundaries is detected on the next piece.
                                let tail_start = combined
                                    .iter()
                                    .rposition(|&b| b == b'\n')
                                    .map(|idx| idx + 1)
                                    .unwrap_or(0);
                                let tail = &combined[tail_start..];
                                entry.response_line_tail.clear();
                                if tail.len() <= MAX_RESPONSE_LINE_TAIL {
                                    entry.response_line_tail.extend_from_slice(tail);
                                }
                            }
                        }
                        (Some((entry.caller.clone(), entry.step.clone())), emit)
                    } else {
                        (None, None)
                    }
                };
                if let Some((sid, aid, ids, begun_ms, step_stamp)) = first_answer_emit {
                    state
                        .delivery_confirmation
                        .emit_exchange_answered(
                            &state.ws,
                            &sid,
                            aid.as_deref(),
                            exchange_id,
                            &ids,
                            Some(begun_ms),
                            None,
                            None,
                            step_stamp.as_ref().map(|s| s.step_number),
                            step_stamp.as_ref().map(|s| s.step_id.as_str()),
                        )
                        .await;
                }
                let (resolved_caller, resolved_step) = match cached {
                    Some((c, s)) => (c, s),
                    None => (
                        self.resolve_caller(state, binding_id, caller.as_ref()).await.0,
                        None,
                    ),
                };
                record.set_caller(resolved_caller);
                record.set_step(resolved_step);
            }
            RawStreamRecord::End {
                exchange_id,
                binding_id,
                ts,
                ok,
                status,
                reason,
                caller,
                ..
            } => {
                let removed = self
                    .exchanges
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(exchange_id);
                let (resolved_caller, resolved_step) = match removed {
                    Some(e) => {
                        if !e.bound_client_message_ids.is_empty() {
                            if let Some(ref sid) = e.session_id {
                                let ts_ms = if *ts > 0 { *ts } else { nexus_common::now() };
                                let effective_status = status.or(e.response_status);
                                let succeeded = *ok
                                    && effective_status.is_none_or(|s| (200..300).contains(&s));
                                if succeeded {
                                    state
                                        .delivery_confirmation
                                        .emit_exchange_answered(
                                            &state.ws,
                                            sid,
                                            e.agent_id.as_deref(),
                                            exchange_id,
                                            &e.bound_client_message_ids,
                                            e.answer_begun_at_ms,
                                            Some(ts_ms),
                                            reason.as_deref(),
                                            e.step.as_ref().map(|s| s.step_number),
                                            e.step.as_ref().map(|s| s.step_id.as_str()),
                                        )
                                        .await;
                                } else {
                                    let fail_reason = reason
                                        .as_deref()
                                        .filter(|s| !s.is_empty())
                                        .unwrap_or("exchange_failed");
                                    state
                                        .delivery_confirmation
                                        .emit_exchange_failed(
                                            &state.ws,
                                            sid,
                                            e.agent_id.as_deref(),
                                            exchange_id,
                                            &e.bound_client_message_ids,
                                            fail_reason,
                                            ts_ms,
                                        )
                                        .await;
                                }
                            }
                        }
                        (e.caller, e.step)
                    }
                    None => (
                        self.resolve_caller(state, binding_id, caller.as_ref()).await.0,
                        None,
                    ),
                };
                record.set_caller(resolved_caller);
                record.set_step(resolved_step);
            }
            RawStreamRecord::Gap { .. } => unreachable!(),
        }

        let published = self
            .ring
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(record);
        self.notify.notify_waiters();
        published
    }

    async fn resolve_caller(
        &self,
        state: &AppState,
        binding_id: &str,
        hint: Option<&RawStreamCaller>,
    ) -> (RawStreamCaller, Option<String>, Option<String>, bool) {
        let meta = self
            .bindings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(binding_id)
            .cloned();

        let clean = |s: Option<&str>| -> Option<String> {
            s.map(str::trim)
                .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case(UNKNOWN))
                .map(str::to_owned)
        };

        let mut session_id = meta
            .as_ref()
            .and_then(|m| clean(Some(&m.session_id)))
            .or_else(|| hint.and_then(|h| clean(Some(&h.session))));
        let mut agent_id = meta
            .as_ref()
            .and_then(|m| clean(Some(&m.agent_id)))
            .or_else(|| hint.and_then(|h| clean(Some(&h.agent))));
        let mut program = meta
            .as_ref()
            .and_then(|m| clean(Some(&m.program)))
            .or_else(|| hint.and_then(|h| clean(Some(&h.program))));
        let mut model = hint.and_then(|h| clean(Some(&h.model)));
        let mut login = hint.and_then(|h| clean(Some(&h.login)));
        let mut labels = meta
            .as_ref()
            .map(|m| m.labels.clone())
            .unwrap_or_default();
        if let Some(h) = hint {
            for (k, v) in &h.labels {
                labels.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }

        let mut headed = false;
        if let Some(sid) = session_id.as_deref() {
            if let Ok(Some(row)) = Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                if agent_id.is_none() {
                    agent_id = clean(row.agent_id.as_deref());
                }
                if program.is_none() {
                    program = clean(row.agent.as_deref());
                }
                headed = row
                    .transport
                    .as_deref()
                    .is_some_and(|t| t.trim().eq_ignore_ascii_case("pty"));
            }
            if let Ok(Some(rt)) = AgentRuntimes::new(&state.store)
                .find_by_runtime_id(sid)
                .await
            {
                if agent_id.is_none() {
                    agent_id = clean(Some(&rt.agent_id));
                }
                if program.is_none() {
                    program = clean(Some(&rt.harness));
                }
                if login.is_none() {
                    login = clean(rt.account_login_handle.as_deref());
                }
                if model.is_none() {
                    let slot = |slot: &nexus_contracts::model_report::ModelEvidenceSlot| match slot {
                        nexus_contracts::model_report::ModelEvidenceSlot::Observed {
                            observation,
                            ..
                        } => Some(observation.model_id.clone()),
                        _ => None,
                    };
                    model = rt.model_report.as_ref().and_then(|report| {
                        slot(&report.response_reported)
                            .or_else(|| slot(&report.turn_selected))
                            .or_else(|| slot(&report.configured))
                    });
                }
            }
        }

        if login.is_none() {
            if let (Some(aid), Some(prog)) = (agent_id.as_deref(), program.as_deref()) {
                login = crate::daemon::account_launch::lookup_account_ref(
                    &state.store,
                    aid,
                    prog,
                )
                .await;
            }
        }

        if session_id.is_none() {
            session_id = hint.and_then(|h| clean(Some(&h.session)));
        }

        let caller = RawStreamCaller {
            agent: agent_id.clone().unwrap_or_else(|| UNKNOWN.to_string()),
            session: session_id.clone().unwrap_or_else(|| UNKNOWN.to_string()),
            program: program.unwrap_or_else(|| UNKNOWN.to_string()),
            model: model.unwrap_or_else(|| UNKNOWN.to_string()),
            login: login.unwrap_or_else(|| UNKNOWN.to_string()),
            labels,
        };
        (caller, session_id, agent_id, headed)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawStreamReadRequest {
    #[serde(default)]
    pub after: u64,
    #[serde(default)]
    pub wait_ms: u64,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RawStreamReadResponse {
    pub records: Vec<RawStreamRecord>,
    pub last_number: u64,
}

pub async fn handle_ingest_rpc(
    state: &AppState,
    caller: &Caller,
    record: RawStreamRecord,
) -> Result<RawStreamRecord, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    Ok(handle_ingest_rpc_for_verified_plugin(state, record).await)
}

/// Ingest a raw stream record after the IPC layer has verified same-UID OS peer provenance and a
/// boot-scoped `nx_plg_*` credential carrying the `proxy.routing` capability.
pub async fn handle_ingest_rpc_for_verified_plugin(
    state: &AppState,
    record: RawStreamRecord,
) -> RawStreamRecord {
    state.proxy_raw_stream.ingest(state, record).await
}

pub async fn read_raw_stream_for_request(
    state: &AppState,
    req: RawStreamReadRequest,
) -> RawStreamReadResponse {
    let limit = req.limit.unwrap_or(DEFAULT_READ_LIMIT).clamp(1, MAX_READ_LIMIT);
    let wait = Duration::from_millis(req.wait_ms.min(MAX_WAIT_MS));
    let (records, last_number) = state.proxy_raw_stream.wait_after(req.after, wait, limit).await;
    RawStreamReadResponse {
        records,
        last_number,
    }
}

pub async fn handle_read_rpc(
    state: &AppState,
    caller: &Caller,
    req: RawStreamReadRequest,
) -> Result<RawStreamReadResponse, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    Ok(read_raw_stream_for_request(state, req).await)
}

/// Register route binding metadata on `state.proxy_raw_stream` from a Control v1
/// `launch` / `rebind` payload so incoming raw-stream records resolve caller fields.
pub fn register_route_binding_from_payload(state: &AppState, payload: &serde_json::Value) {
    let Some(binding) = payload.get("binding") else {
        return;
    };
    let Some(binding_id) = binding.get("bindingId").and_then(|v| v.as_str()) else {
        return;
    };
    let agent_id = binding
        .get("agentId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let session_id = binding
        .get("sessionId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let program = binding
        .get("harness")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    state.proxy_raw_stream.register_binding(
        binding_id,
        RouteBindingMeta {
            agent_id,
            session_id,
            program,
            labels: BTreeMap::new(),
        },
    );
}

/// Sign a `GET /nexus/v1/stream[?after=N]` request using the shared 32-byte control key.
pub fn sign_stream_proof(key: &[u8], path_and_query: &str, ts_ms: i64) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(format!("nexus-proxy-stream\n{path_and_query}\n{ts_ms}\n").as_bytes());
    let hex_mac: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{ts_ms}.{hex_mac}")
}

/// Connect to a stream-capable proxy's `GET /nexus/v1/stream?after=<cursor>` NDJSON
/// endpoint, reading records continuously and feeding them into `state.proxy_raw_stream`.
///
/// Stops cleanly on `404`/`405`/`501` so a proxy package that does not offer a raw stream
/// is never polled repeatedly, and backs off exponentially (`1s -> 2s -> 4s -> 8s -> 30s`)
/// on transient connection errors.
pub fn spawn_proxy_stream_consumer(
    state: AppState,
    control_port: u16,
    proxy_config_path: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;

    tokio::spawn(async move {
        let mut cursor: u64 = 0;
        let mut last_run_id: Option<String> = None;
        let mut retry_delay = Duration::from_secs(1);
        const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
        loop {
            if *shutdown.borrow() {
                return;
            }
            let key_bytes = std::fs::read(&proxy_config_path)
                .ok()
                .and_then(|raw| serde_json::from_slice::<serde_json::Value>(&raw).ok())
                .and_then(|cfg| cfg.get("controlKeyPath").and_then(|v| v.as_str()).map(PathBuf::from))
                .and_then(|path| std::fs::read(path).ok());
            let Some(key_bytes) = key_bytes else {
                let wait = retry_delay;
                retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => continue,
                    _ = shutdown.changed() => return,
                }
            };
            let path_and_query = match last_run_id.as_deref() {
                Some(run) if !run.is_empty() => format!("/nexus/v1/stream?after={cursor}&run={run}"),
                _ => format!("/nexus/v1/stream?after={cursor}"),
            };
            let proof = sign_stream_proof(&key_bytes, &path_and_query, nexus_common::now());
            let Ok(mut stream) = TcpStream::connect(("127.0.0.1", control_port)).await else {
                let wait = retry_delay;
                retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => continue,
                    _ = shutdown.changed() => return,
                }
            };
            let req = format!(
                "GET {path_and_query} HTTP/1.1\r\nHost: 127.0.0.1:{control_port}\r\n{STREAM_PROOF_HEADER}: {proof}\r\nConnection: close\r\n\r\n"
            );
            if stream.write_all(req.as_bytes()).await.is_err() {
                let wait = retry_delay;
                retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => continue,
                    _ = shutdown.changed() => return,
                }
            }
            let mut reader = BufReader::new(stream);
            let mut status_line = String::new();
            let Ok(Ok(n)) = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut status_line)).await else {
                let wait = retry_delay;
                retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => continue,
                    _ = shutdown.changed() => return,
                }
            };
            if n == 0 || !status_line.contains(" 200 ") {
                if status_line.contains(" 404 ")
                    || status_line.contains(" 405 ")
                    || status_line.contains(" 501 ")
                {
                    tracing::info!(
                        target: "nexus::proxy",
                        event = "proxy.raw_stream.unsupported",
                        control_port,
                        status = %status_line.trim(),
                        "proxy does not expose /nexus/v1/stream; stopping raw-stream consumer"
                    );
                    return;
                }
                let wait = retry_delay;
                retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                tokio::select! {
                    _ = tokio::time::sleep(wait) => continue,
                    _ = shutdown.changed() => return,
                }
            }
            retry_delay = Duration::from_secs(1);
            // Read HTTP response headers until blank line, capturing stream run ID.
            let mut chunked = false;
            let mut response_run_id: Option<String> = None;
            loop {
                let mut hdr = String::new();
                match reader.read_line(&mut hdr).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let t = hdr.trim();
                        if t.is_empty() {
                            break;
                        }
                        if let Some((name, val)) = t.split_once(':') {
                            let lower = name.trim().to_ascii_lowercase();
                            let val = val.trim();
                            if lower == "transfer-encoding"
                                && val.to_ascii_lowercase().contains("chunked")
                            {
                                chunked = true;
                            } else if lower == STREAM_INSTANCE_HEADER && !val.is_empty() {
                                response_run_id = Some(val.to_owned());
                            }
                        }
                    }
                }
            }
            // If the proxy started a new run (new instanceId), reset the cursor cleanly
            // instead of guessing from record numbers.
            if let Some(run_id) = response_run_id {
                let changed = last_run_id.as_deref() != Some(run_id.as_str());
                if changed {
                    let had_prior = last_run_id.is_some();
                    let prev_cursor = cursor;
                    last_run_id = Some(run_id);
                    cursor = 0;
                    // If we sent `after > 0` without a prior `run` param (e.g. legacy server),
                    // reconnect immediately from `after=0` so zero records of the new run are lost.
                    if !had_prior && prev_cursor > 0 {
                        continue;
                    }
                }
            }
            // Read NDJSON lines (handles both raw stream and HTTP/1.1 chunked encoding).
            let mut pending = String::new();
            loop {
                let line_opt = if chunked {
                    let mut size_line = String::new();
                    let read_res = tokio::select! {
                        r = reader.read_line(&mut size_line) => r,
                        _ = shutdown.changed() => return,
                    };
                    let Ok(n) = read_res else { break };
                    if n == 0 {
                        break;
                    }
                    let size_hex = size_line.trim().split(';').next().unwrap_or("");
                    let Ok(size) = usize::from_str_radix(size_hex, 16) else { break };
                    if size == 0 {
                        break;
                    }
                    let mut buf = vec![0u8; size];
                    let exact = tokio::select! {
                        r = tokio::io::AsyncReadExt::read_exact(&mut reader, &mut buf) => r,
                        _ = shutdown.changed() => return,
                    };
                    if exact.is_err() {
                        break;
                    }
                    let mut crlf = [0u8; 2];
                    let _ = tokio::io::AsyncReadExt::read_exact(&mut reader, &mut crlf).await;
                    pending.push_str(&String::from_utf8_lossy(&buf));
                    let mut lines = Vec::new();
                    while let Some(pos) = pending.find('\n') {
                        lines.push(pending[..pos].to_owned());
                        pending.drain(..=pos);
                    }
                    Some(lines)
                } else {
                    let mut line = String::new();
                    let read_res = tokio::select! {
                        r = reader.read_line(&mut line) => r,
                        _ = shutdown.changed() => return,
                    };
                    match read_res {
                        Ok(0) | Err(_) => break,
                        Ok(_) => Some(vec![line]),
                    }
                };
                if let Some(lines) = line_opt {
                    for raw_line in lines {
                        let trimmed = raw_line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(record) = serde_json::from_str::<RawStreamRecord>(trimmed) {
                            if let Some(num) = record.number() {
                                cursor = cursor.max(num);
                            }
                            state.proxy_raw_stream.ingest(&state, record).await;
                        }
                    }
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                _ = shutdown.changed() => return,
            }
        }
    })
}

/// Compute the deterministic local Windows named-pipe address for a given Nexus
/// runtime directory (`\\.\pipe\nexus-proxy-raw-stream-<16-hex-digest>`).
pub fn raw_stream_pipe_name(runtime_dir: &std::path::Path) -> String {
    let canonical = std::fs::canonicalize(runtime_dir).unwrap_or_else(|_| runtime_dir.to_path_buf());
    let normalized = canonical
        .to_string_lossy()
        .replace('\\', "/")
        .to_ascii_lowercase();
    let digest = nexus_common::sha256_hex(normalized.as_bytes());
    format!(r"\\.\pipe\nexus-proxy-raw-stream-{}", &digest[..16])
}

/// Write `<runtime_dir>/proxy-raw-stream-endpoint.json` with owner-private
/// permissions so local readers (including the SDK) can locate the Unix socket
/// or Windows named pipe without hard-coding paths.
fn write_raw_stream_endpoint_manifest(
    runtime_dir: &std::path::Path,
    transport: &str,
    address: &str,
) -> std::io::Result<()> {
    std::fs::create_dir_all(runtime_dir)?;
    let path = runtime_dir.join("proxy-raw-stream-endpoint.json");
    let tmp = runtime_dir.join(format!(
        "proxy-raw-stream-endpoint.json.tmp-{}",
        std::process::id()
    ));
    let body = serde_json::json!({
        "transport": transport,
        "address": address,
    })
    .to_string();
    std::fs::write(&tmp, format!("{body}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(windows)]
    let _ = std::fs::remove_file(&path);
    std::fs::rename(&tmp, &path)
}

fn constant_time_str_eq(left: &str, right: &str) -> bool {
    let left_bytes = left.as_bytes();
    let right_bytes = right.as_bytes();
    if left_bytes.is_empty() || left_bytes.len() != right_bytes.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left_byte, right_byte) in left_bytes.iter().zip(right_bytes.iter()) {
        diff |= left_byte ^ right_byte;
    }
    diff == 0
}

fn is_authorized_raw_stream_caller(state: &AppState, handshake: &serde_json::Value) -> bool {
    if let Some(plugin_token) = handshake
        .get("pluginToken")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        if state.plugin_db.as_ref().is_some_and(|db| {
            db.authenticate(plugin_token)
                .is_ok_and(|principal| state.plugin_manager.plugin_depends_on_proxy(&principal.plugin_id))
        }) {
            return true;
        }
    }
    if let Some(operator_token) = handshake
        .get("operatorToken")
        .or_else(|| handshake.get("token"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        if let Some(endpoint) =
            crate::daemon::daemon_ipc::read_daemon_ipc_endpoint(state.nexus_home_path())
        {
            if constant_time_str_eq(operator_token, &endpoint.token) {
                return true;
            }
        }
    }
    false
}

async fn serve_raw_stream_connection<S>(
    stream: S,
    state: AppState,
    mut conn_shutdown: watch::Receiver<bool>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let (read_half, mut write_half) = tokio::io::split(stream);
    let reader = BufReader::new(read_half);
    let mut limited_reader = reader.take(8 * 1024);
    let mut line = String::new();
    let handshake = match tokio::time::timeout(
        Duration::from_secs(2),
        limited_reader.read_line(&mut line),
    )
    .await
    {
        Ok(Ok(bytes_read)) if bytes_read > 0 => {
            serde_json::from_str::<serde_json::Value>(line.trim()).ok()
        }
        _ => None,
    };

    let Some(handshake_val) = handshake
        .filter(|val| val.is_object() && is_authorized_raw_stream_caller(&state, val))
    else {
        let refusal = serde_json::json!({
            "kind": "error",
            "code": "forbidden",
            "message": "raw stream requires proxy-dependent pluginToken or local operatorToken",
        })
        .to_string();
        let _ = write_half.write_all(format!("{refusal}\n").as_bytes()).await;
        let _ = write_half.flush().await;
        return;
    };

    let mut cursor = handshake_val["after"].as_u64().unwrap_or(0);
    let hub = Arc::clone(&state.proxy_raw_stream);
    loop {
        let (records, _) = tokio::select! {
            batch = hub.wait_after(cursor, Duration::from_secs(30), DEFAULT_READ_LIMIT) => batch,
            _ = conn_shutdown.changed() => break,
        };
        for record in records {
            if let Some(n) = record.number() {
                cursor = n;
            }
            let Ok(mut encoded) = serde_json::to_vec(&record) else {
                continue;
            };
            encoded.push(b'\n');
            if write_half.write_all(&encoded).await.is_err() {
                return;
            }
        }
        if write_half.flush().await.is_err() {
            return;
        }
    }
}

/// Serve NDJSON raw-stream readers over a private local Unix socket (`0o600`).
/// Readers must send one JSON auth line on connect containing either a
/// proxy-dependent `pluginToken` or the local daemon `operatorToken` (plus optional
/// `"after": N`); unauthorized callers receive a `forbidden` error and zero records.
#[cfg(unix)]
pub fn spawn_raw_stream_socket(
    state: AppState,
    runtime_dir: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::UnixListener;

    std::fs::create_dir_all(&runtime_dir)?;
    let socket_path = runtime_dir.join("proxy-raw-stream.sock");
    let _ = std::fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path)?;
    std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))?;
    let _ = write_raw_stream_endpoint_manifest(
        &runtime_dir,
        "unix",
        &socket_path.to_string_lossy(),
    );

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let conn_state = state.clone();
                    let conn_shutdown = shutdown.clone();
                    tokio::spawn(serve_raw_stream_connection(stream, conn_state, conn_shutdown));
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
        }
        let _ = std::fs::remove_file(&socket_path);
    }))
}

/// Build an owner-only Windows named-pipe instance (`FILE_ALL_ACCESS` granted
/// strictly to the current user's SID, remote clients rejected).
#[cfg(windows)]
fn create_owner_only_raw_stream_pipe(
    pipe_name: &str,
    first_instance: bool,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeServer> {
    use std::ffi::c_void;
    use std::mem::{size_of, MaybeUninit};
    use std::ptr::null_mut;
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};
    use windows_sys::Win32::Foundation::{CloseHandle, ERROR_INSUFFICIENT_BUFFER, HANDLE};
    use windows_sys::Win32::Security::{
        AddAccessAllowedAce, GetLengthSid, GetTokenInformation, InitializeAcl,
        InitializeSecurityDescriptor, SetSecurityDescriptorDacl, SetSecurityDescriptorOwner,
        ACCESS_ALLOWED_ACE, ACL, ACL_REVISION, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
        TOKEN_QUERY, TOKEN_USER, TokenUser,
    };
    use windows_sys::Win32::Storage::FileSystem::FILE_ALL_ACCESS;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    const SECURITY_DESCRIPTOR_REVISION_NUM: u32 = 1;

    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: closing a valid process token handle owned by this guard.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    let mut token: HANDLE = null_mut();
    // SAFETY: querying the current process token with read-only TOKEN_QUERY access.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let _token_guard = HandleGuard(token);

    let mut needed: u32 = 0;
    // SAFETY: probing required TOKEN_USER buffer size.
    let rc = unsafe { GetTokenInformation(token, TokenUser, null_mut(), 0, &mut needed) };
    if rc != 0 || needed == 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(err);
        }
    }
    let words = (needed as usize).div_ceil(size_of::<u64>());
    let mut token_buf = vec![0u64; words.max(1)];
    let buf_bytes = (token_buf.len() * size_of::<u64>()) as u32;
    // SAFETY: `token_buf` is 8-byte aligned and at least `needed` bytes long.
    if unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            token_buf.as_mut_ptr().cast(),
            buf_bytes,
            &mut needed,
        )
    } == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `token_buf` holds a valid `TOKEN_USER` returned by `GetTokenInformation`.
    let sid = unsafe { (*(token_buf.as_ptr() as *const TOKEN_USER)).User.Sid };
    // SAFETY: `sid` is owned by `token_buf` and valid for the remainder of this function.
    let sid_len = unsafe { GetLengthSid(sid) } as usize;
    if sid_len == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "current user SID length is zero",
        ));
    }

    let acl_bytes = size_of::<ACL>() + size_of::<ACCESS_ALLOWED_ACE>() - size_of::<u32>() + sid_len;
    let acl_words = acl_bytes.div_ceil(size_of::<u32>());
    let mut acl_buf = vec![0u32; acl_words];
    let acl_len = (acl_buf.len() * size_of::<u32>()) as u32;
    let acl_ptr = acl_buf.as_mut_ptr().cast::<ACL>();

    // SAFETY: `acl_buf` is 4-byte aligned and sized for one ACCESS_ALLOWED_ACE with `sid`.
    if unsafe { InitializeAcl(acl_ptr, acl_len, ACL_REVISION) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `acl_ptr` was initialized above and has room for `sid`.
    if unsafe { AddAccessAllowedAce(acl_ptr, ACL_REVISION, FILE_ALL_ACCESS, sid) } == 0 {
        return Err(std::io::Error::last_os_error());
    }

    let mut sd = MaybeUninit::<SECURITY_DESCRIPTOR>::zeroed();
    let sd_ptr = sd.as_mut_ptr().cast::<c_void>();
    // SAFETY: initializing stack-owned SECURITY_DESCRIPTOR before attaching owner and DACL.
    if unsafe { InitializeSecurityDescriptor(sd_ptr, SECURITY_DESCRIPTOR_REVISION_NUM) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `acl_ptr` and `sid` outlive `sd` and the `create_with_security_attributes_raw` call.
    if unsafe { SetSecurityDescriptorDacl(sd_ptr, 1, acl_ptr, 0) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: setting current user SID as the pipe owner.
    if unsafe { SetSecurityDescriptorOwner(sd_ptr, sid, 0) } == 0 {
        return Err(std::io::Error::last_os_error());
    }

    let mut sa = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd_ptr,
        bInheritHandle: 0,
    };

    let mut opts = ServerOptions::new();
    opts.pipe_mode(PipeMode::Byte).reject_remote_clients(true);
    if first_instance {
        opts.first_pipe_instance(true);
    }
    // SAFETY: `sa` points to a valid owner-only SECURITY_DESCRIPTOR whose buffers stay live
    // throughout the synchronous CreateNamedPipeW call.
    unsafe {
        opts.create_with_security_attributes_raw(
            pipe_name,
            (&mut sa as *mut SECURITY_ATTRIBUTES).cast(),
        )
    }
}

/// Serve NDJSON raw-stream readers over an owner-only local Windows named pipe.
/// Readers must send one JSON auth line on connect containing either a
/// proxy-dependent `pluginToken` or the local daemon `operatorToken`.
#[cfg(windows)]
pub fn spawn_raw_stream_socket(
    state: AppState,
    runtime_dir: PathBuf,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<tokio::task::JoinHandle<()>> {
    std::fs::create_dir_all(&runtime_dir)?;
    let pipe_name = raw_stream_pipe_name(&runtime_dir);
    let first = create_owner_only_raw_stream_pipe(&pipe_name, true)?;
    let _ = write_raw_stream_endpoint_manifest(&runtime_dir, "named_pipe", &pipe_name);

    Ok(tokio::spawn(async move {
        let mut server = first;
        loop {
            let connected = tokio::select! {
                res = server.connect() => res,
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
            };
            if connected.is_err() {
                break;
            }
            let stream = server;
            let next = match create_owner_only_raw_stream_pipe(&pipe_name, false) {
                Ok(next) => next,
                Err(_) => break,
            };
            let conn_state = state.clone();
            let conn_shutdown = shutdown.clone();
            tokio::spawn(serve_raw_stream_connection(stream, conn_state, conn_shutdown));
            server = next;
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_common::Config;
    use nexus_store::repos::{Agents, CommandIntents, DaemonState, NewAgent, NewCommandIntent, NewSession};
    use nexus_store::Store;

    async fn test_state() -> AppState {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        ConversationSteps::new(&store).ensure_schema().await.unwrap();
        AppState::wire(store, &Config::default())
    }

    #[tokio::test]
    async fn enriches_caller_and_defaults_missing_fields_to_unknown() {
        let state = test_state().await;
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: "a_stream_1".into(),
                project: "default".into(),
                name: Some("worker".into()),
                default_harness: Some("nebula".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&state.store)
            .create(NewSession {
                session_id: SessionId("s_stream_1".into()),
                name: Some("worker".into()),
                agent: Some("nebula".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: None,
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
                libsql::params!["a_stream_1", "s_stream_1"],
            )
            .await
            .unwrap();

        state.proxy_raw_stream.register_binding(
            "b_known",
            RouteBindingMeta {
                agent_id: "a_stream_1".into(),
                session_id: "s_stream_1".into(),
                program: "nebula".into(),
                labels: BTreeMap::from([("job".into(), "demo".into())]),
            },
        );

        let known = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_1".into(),
                    binding_id: "b_known".into(),
                    ts: 100,
                    method: "POST".into(),
                    path: "/v9/chat".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;

        match known {
            RawStreamRecord::Start { number, caller, .. } => {
                assert_eq!(number, 1);
                let c = caller.expect("caller attached");
                assert_eq!(c.agent, "a_stream_1");
                assert_eq!(c.session, "s_stream_1");
                assert_eq!(c.program, "nebula");
                assert_eq!(c.model, "unknown");
                assert_eq!(c.login, "unknown");
                assert_eq!(c.labels.get("job").map(String::as_str), Some("demo"));
            }
            other => panic!("unexpected record: {other:?}"),
        }

        let unknown = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_2".into(),
                    binding_id: "b_unregistered".into(),
                    ts: 101,
                    method: "GET".into(),
                    path: "/status".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;
        match unknown {
            RawStreamRecord::Start { number, caller, .. } => {
                assert_eq!(number, 2);
                let c = caller.expect("caller attached");
                assert_eq!(c, RawStreamCaller::default());
            }
            other => panic!("unexpected record: {other:?}"),
        }
    }

    #[tokio::test]
    async fn confirms_message_arrival_by_text_in_raw_request_pieces() {
        let state = test_state().await;
        let session = "s_match_1";
        let binding_epoch = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .unwrap();
        CommandIntents::new(&state.store)
            .insert_pending(NewCommandIntent {
                command_id: "cmd_match_1".into(),
                kind: nexus_store::command_kinds::harness::PROMPT.into(),
                project: "default".into(),
                caller_name: "operator".into(),
                caller_session_id: Some("local-operator".into()),
                caller_agent_id: None,
                caller_runtime_id: Some("local-operator".into()),
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("local.human".into()),
                caller_tier: Some("admin".into()),
                idempotency_key: Some("cm_match_1".into()),
                request_json: serde_json::json!({"text": "hello \"world\"\nline two"}).to_string(),
                created_at: 1000,
            })
            .await
            .unwrap();
        state.delivery_confirmation.set_session_proxy_routed(session, true);
        let fence = state.stop_fence().epoch(session);
        state
            .delivery_confirmation
            .register_dispatch(
                &state,
                session,
                Some("a_match_1"),
                Some("cm_match_1"),
                Some(&("cmd_match_1".to_string(), 1)),
                "hello \"world\"\nline two",
                1000,
                Some(&binding_epoch),
                crate::daemon::delivery_confirmation::Correlation::Fifo,
                fence,
            )
            .await;

        state.proxy_raw_stream.register_binding(
            "b_match",
            RouteBindingMeta {
                agent_id: "a_match_1".into(),
                session_id: session.into(),
                program: "nebula".into(),
                labels: BTreeMap::new(),
            },
        );

        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_m1".into(),
                    binding_id: "b_match".into(),
                    ts: 1010,
                    method: "POST".into(),
                    path: "/v9/turn".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;

        // Split the JSON-escaped payload across two request pieces.
        let payload = serde_json::json!({
            "messages": [{"role": "user", "content": "hello \"world\"\nline two"}]
        })
        .to_string();
        let mid = payload.find("world").unwrap();
        let p1 = base64::engine::general_purpose::STANDARD.encode(&payload.as_bytes()[..mid]);
        let p2 = base64::engine::general_purpose::STANDARD.encode(&payload.as_bytes()[mid..]);

        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::RequestPiece {
                    number: 0,
                    exchange_id: "ex_m1".into(),
                    binding_id: "b_match".into(),
                    ts: 1011,
                    data: p1,
                    caller: None,
                    step: None,
                },
            )
            .await;
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_match_1"));

        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::RequestPiece {
                    number: 0,
                    exchange_id: "ex_m1".into(),
                    binding_id: "b_match".into(),
                    ts: 1012,
                    data: p2,
                    caller: None,
                    step: None,
                },
            )
            .await;
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_match_1"));
    }

    #[tokio::test]
    async fn slow_reader_catches_up_by_number_and_sees_gap_when_evicted() {
        let state = test_state().await;
        let hub = RawStreamHub::with_limits(3, 64 * 1024);
        for i in 0..5 {
            hub.ingest(
                &state,
                RawStreamRecord::End {
                    number: 0,
                    exchange_id: format!("ex_{i}"),
                    binding_id: "b_1".into(),
                    ts: 2000 + i,
                    ok: true,
                    status: Some(200),
                    reason: None,
                    caller: None,
                    step: None,
                },
            )
            .await;
        }
        // Ring kept numbers 3, 4, 5. Reader at after=1 missed 2 -> gap marker + 3, 4, 5.
        let (records, last) = hub.read_after(1, 10);
        assert_eq!(last, 5);
        assert_eq!(
            records[0],
            RawStreamRecord::Gap {
                oldest_available: 3,
                requested_after: 1,
            }
        );
        let nums: Vec<u64> = records[1..].iter().filter_map(RawStreamRecord::number).collect();
        assert_eq!(nums, vec![3, 4, 5]);

        // Reader at after=3 gets 4, 5 with no gap.
        let (records2, _) = hub.read_after(3, 10);
        let nums2: Vec<u64> = records2.iter().filter_map(RawStreamRecord::number).collect();
        assert_eq!(nums2, vec![4, 5]);
    }

    #[tokio::test]
    async fn stamps_durable_step_numbers_before_readers_and_isolates_helper_streams() {
        let state = test_state().await;
        state.proxy_raw_stream.register_binding(
            "b_main",
            RouteBindingMeta {
                agent_id: "a_main".into(),
                session_id: "s_steps_1".into(),
                program: "nebula".into(),
                labels: BTreeMap::from([("turnId".into(), "turn_main_1".into())]),
            },
        );
        state.proxy_raw_stream.register_binding(
            "b_helper",
            RouteBindingMeta {
                agent_id: "a_main".into(),
                session_id: "s_steps_1".into(),
                program: "nebula".into(),
                labels: BTreeMap::from([
                    ("helperId".into(), "helper_a".into()),
                    ("parentTurnId".into(), "turn_main_1".into()),
                    ("turnId".into(), "turn_helper_1".into()),
                ]),
            },
        );

        let start1 = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_main_1".into(),
                    binding_id: "b_main".into(),
                    ts: 5000,
                    method: "POST".into(),
                    path: "/v1/messages".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;
        let end1 = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::End {
                    number: 0,
                    exchange_id: "ex_main_1".into(),
                    binding_id: "b_main".into(),
                    ts: 5050,
                    ok: true,
                    status: Some(200),
                    reason: None,
                    caller: None,
                    step: None,
                },
            )
            .await;
        let helper_start = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_helper_1".into(),
                    binding_id: "b_helper".into(),
                    ts: 5060,
                    method: "POST".into(),
                    path: "/v1/messages".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;
        let start2 = state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: "ex_main_2".into(),
                    binding_id: "b_main".into(),
                    ts: 5100,
                    method: "POST".into(),
                    path: "/v1/messages".into(),
                    query: String::new(),
                    headers: vec![],
                    caller: None,
                    step: None,
                    hook_changes: Vec::new(),
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;

        let s1 = match &start1 {
            RawStreamRecord::Start { step, .. } => step.clone().expect("start1 stamped"),
            other => panic!("unexpected: {other:?}"),
        };
        let e1 = match &end1 {
            RawStreamRecord::End { step, .. } => step.clone().expect("end1 stamped"),
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(s1.step_number, nexus_store::repos::LIVE_STEP_NUMBER_BASE);
        assert_eq!(s1.turn_id.as_deref(), Some("turn_main_1"));
        assert!(s1.helper_id.is_none());
        assert_eq!(e1, s1, "end carries the exact stamp allocated on start");

        let hs = match &helper_start {
            RawStreamRecord::Start { step, .. } => step.clone().expect("helper stamped"),
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(
            hs.step_number,
            nexus_store::repos::LIVE_STEP_NUMBER_BASE,
            "helper stream has its own sequence starting at LIVE_STEP_NUMBER_BASE"
        );
        assert_eq!(hs.helper_id.as_deref(), Some("helper_a"));
        assert_eq!(hs.parent_turn_id.as_deref(), Some("turn_main_1"));

        let s2 = match &start2 {
            RawStreamRecord::Start { step, .. } => step.clone().expect("start2 stamped"),
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(
            s2.step_number,
            nexus_store::repos::LIVE_STEP_NUMBER_BASE + 1,
            "main stream continues at LIVE_STEP_NUMBER_BASE + 1 without helper interference"
        );

        // Readers reading from the ring see the stamps already attached.
        let (ring_records, _) = state.proxy_raw_stream.read_after(0, 10);
        assert_eq!(ring_records.len(), 4);
        assert_eq!(ring_records[0], start1);
        assert_eq!(ring_records[2], helper_start);
    }

    #[tokio::test]
    async fn stream_consumer_resets_cursor_when_restarted_proxy_announces_new_run_id() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("control.key");
        std::fs::write(&key_path, [0x77u8; 32]).unwrap();
        let config_path = dir.path().join("proxy.json");
        std::fs::write(
            &config_path,
            serde_json::json!({ "controlKeyPath": key_path }).to_string(),
        )
        .unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let run_a = "aa".repeat(16);
        let run_b = "bb".repeat(16);

        let server = tokio::spawn(async move {
            // First proxy run: emits records 1, 2, 3 then closes (simulating proxy exit).
            let (mut first_stream, _) = listener.accept().await.unwrap();
            let mut first_reader = BufReader::new(&mut first_stream);
            let mut first_req_line = String::new();
            first_reader.read_line(&mut first_req_line).await.unwrap();
            loop {
                let mut hdr = String::new();
                first_reader.read_line(&mut hdr).await.unwrap();
                if hdr.trim().is_empty() {
                    break;
                }
            }
            assert!(first_req_line.starts_with("GET /nexus/v1/stream?after=0 "));
            let mut first_body = String::new();
            for n in 1u64..=3 {
                first_body.push_str(
                    &serde_json::json!({
                        "kind": "end",
                        "number": n,
                        "exchangeId": format!("ex_run_a_{n}"),
                        "bindingId": "b_run",
                        "ts": 1000 + n as i64,
                        "ok": true,
                        "status": 200
                    })
                    .to_string(),
                );
                first_body.push('\n');
            }
            let first_resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n{STREAM_INSTANCE_HEADER}: {run_a}\r\nConnection: close\r\n\r\n{first_body}"
            );
            first_stream.write_all(first_resp.as_bytes()).await.unwrap();
            drop(first_stream);

            // Second proxy run (restarted proxy, numbers start at 1 again).
            let (mut second_stream, _) = listener.accept().await.unwrap();
            let mut second_reader = BufReader::new(&mut second_stream);
            let mut second_req_line = String::new();
            second_reader.read_line(&mut second_req_line).await.unwrap();
            loop {
                let mut hdr = String::new();
                second_reader.read_line(&mut hdr).await.unwrap();
                if hdr.trim().is_empty() {
                    break;
                }
            }
            // Consumer MUST present prior run id so the restarted proxy resets effective after to 0.
            let query = second_req_line
                .split_whitespace()
                .nth(1)
                .and_then(|pq| pq.split_once('?').map(|(_, q)| q))
                .unwrap_or("");
            let mut req_after = 0u64;
            let mut req_run: Option<&str> = None;
            for part in query.split('&') {
                if let Some((k, v)) = part.split_once('=') {
                    if k == "after" {
                        req_after = v.parse().unwrap_or(0);
                    } else if k == "run" {
                        req_run = Some(v);
                    }
                }
            }
            let effective_after = match req_run {
                Some(prev) if prev != run_b => 0,
                _ => req_after,
            };
            let mut second_body = String::new();
            for n in 1u64..=2 {
                if n > effective_after {
                    second_body.push_str(
                        &serde_json::json!({
                            "kind": "end",
                            "number": n,
                            "exchangeId": format!("ex_run_b_{n}"),
                            "bindingId": "b_run",
                            "ts": 2000 + n as i64,
                            "ok": true,
                            "status": 200
                        })
                        .to_string(),
                    );
                    second_body.push('\n');
                }
            }
            let second_resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n{STREAM_INSTANCE_HEADER}: {run_b}\r\nConnection: close\r\n\r\n{second_body}"
            );
            second_stream.write_all(second_resp.as_bytes()).await.unwrap();
        });

        let state = test_state().await;
        let (tx, rx) = watch::channel(false);
        let consumer = spawn_proxy_stream_consumer(state.clone(), port, config_path, rx);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (records, _) = state.proxy_raw_stream.read_after(0, 20);
            if records.len() >= 5 {
                let ids: Vec<String> = records
                    .into_iter()
                    .filter_map(|r| match r {
                        RawStreamRecord::End { exchange_id, .. } => Some(exchange_id),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    ids,
                    vec![
                        "ex_run_a_1",
                        "ex_run_a_2",
                        "ex_run_a_3",
                        "ex_run_b_1",
                        "ex_run_b_2",
                    ]
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for restarted proxy records; saw only {:?}",
                state.proxy_raw_stream.read_after(0, 20).0
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let _ = tx.send(true);
        let _ = consumer.await;
        server.await.unwrap();
    }

    #[test]
    fn windows_named_pipe_address_is_deterministic_and_per_runtime_dir() {
        let alpha_win = raw_stream_pipe_name(std::path::Path::new(r"C:\Users\alice\.nexus\runtime"));
        let alpha_posix =
            raw_stream_pipe_name(std::path::Path::new(r"c:/users/alice/.nexus/runtime"));
        let beta_win = raw_stream_pipe_name(std::path::Path::new(r"C:\Users\bob\.nexus\runtime"));
        assert!(alpha_win.starts_with(r"\\.\pipe\nexus-proxy-raw-stream-"));
        assert_eq!(alpha_win, alpha_posix);
        assert_ne!(alpha_win, beta_win);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn raw_stream_socket_enforces_operator_or_proxy_dependent_plugin_auth() {
        use std::collections::{BTreeMap, HashMap, HashSet};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::UnixStream;

        use crate::cli::plugin_registry::{
            PluginDependency, PluginLifecycleHooks, PluginManifest, PluginRequires, PluginTier,
        };
        use crate::daemon::daemon_ipc::{daemon_ipc_endpoint_manifest_path, DaemonIpcEndpoint};
        use crate::daemon::plugin_manager::ActivePluginRuntime;
        use nexus_store::{PluginDbEngine, PluginDbPolicy, PluginStorageTier};

        let temp_home = tempfile::tempdir().expect("tempdir");
        let db_path = temp_home.path().join("nexus.db");
        let store = Arc::new(Store::open(&db_path.to_string_lossy()).await.unwrap());
        store.migrate().await.unwrap();
        let engine = PluginDbEngine::open(&db_path).expect("open plugin db");
        let mut cfg = Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store, &cfg)
            .with_plugin_db(engine)
            .with_nexus_home(temp_home.path().to_string_lossy().to_string());

        let db = state.plugin_db.as_ref().expect("plugin_db initialized");
        let issue = |plugin_id: &str, prefix: &str| {
            db.issue_credential(PluginDbPolicy {
                plugin_id: plugin_id.to_string(),
                prefix: prefix.to_string(),
                tier: PluginStorageTier::Standard,
                derived_read_tables: HashSet::new(),
                derived_read_view_prefixes: HashMap::new(),
                in_migration_hook: false,
                budget_override: None,
                read_deadline_ms: None,
            })
            .expect("issue plugin token")
        };
        let proxy_dep_token = issue("proxy-reader", "pread_");
        let unrelated_token = issue("unrelated-reader", "unrel_");

        let make_plugin = |id: &str, deps: &[&str], token: String| ActivePluginRuntime {
            id: id.to_string(),
            install_dir: PathBuf::from("/tmp"),
            binary_path: PathBuf::from("/tmp/plugin"),
            activated_binary: None,
            state_dir: id.to_string(),
            manifest: PluginManifest {
                schema_version: 2,
                id: id.to_string(),
                package: format!("@test/{id}"),
                version: "1.0.0".to_string(),
                display_name: None,
                summary: None,
                tier: PluginTier::Standard,
                cli_subcommand: None,
                commands: Vec::new(),
                binary: "bin/plugin".to_string(),
                state_dir: None,
                requires: PluginRequires::default(),
                dependencies: deps
                    .iter()
                    .map(|dep| PluginDependency {
                        plugin: (*dep).to_string(),
                        min_version: None,
                        optional: false,
                    })
                    .collect(),
                storage: None,
                provides: Vec::new(),
                hooks: Vec::new(),
                lifecycle_states: Vec::new(),
                lifecycle: PluginLifecycleHooks::default(),
                capabilities: Vec::new(),
                files: BTreeMap::new(),
                provider_protocol: None,
            },
            db_token: Some(token),
        };
        let mut active = BTreeMap::new();
        active.insert(
            "proxy-reader".to_string(),
            make_plugin("proxy-reader", &["proxy"], proxy_dep_token.clone()),
        );
        active.insert(
            "unrelated-reader".to_string(),
            make_plugin("unrelated-reader", &["identities"], unrelated_token.clone()),
        );
        state.plugin_manager.install_test_active_plugins(active);

        // Publish a made-up local operator endpoint token.
        let operator_token = "local_op_test_token_fixture";
        let endpoint = DaemonIpcEndpoint {
            version: 1,
            path: temp_home.path().join("daemon.sock"),
            token: operator_token.to_string(),
            daemon_boot_id: "boot_auth_test".to_string(),
            created_at: 1000,
            node_id: None,
        };
        std::fs::write(
            daemon_ipc_endpoint_manifest_path(temp_home.path()),
            serde_json::to_vec(&endpoint).unwrap(),
        )
        .unwrap();

        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::End {
                    number: 0,
                    exchange_id: "ex_auth_record".into(),
                    binding_id: "b_auth".into(),
                    ts: 1234,
                    ok: true,
                    status: Some(200),
                    reason: None,
                    caller: None,
                    step: None,
                },
            )
            .await;

        let runtime_dir = temp_home.path().join("runtime");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let socket_handle =
            spawn_raw_stream_socket(state.clone(), runtime_dir.clone(), shutdown_rx).unwrap();

        let manifest_raw =
            std::fs::read_to_string(runtime_dir.join("proxy-raw-stream-endpoint.json")).unwrap();
        let manifest: serde_json::Value = serde_json::from_str(&manifest_raw).unwrap();
        assert_eq!(manifest["transport"], "unix");
        let sock_path = manifest["address"].as_str().unwrap();

        // Helper: connect, send handshake, read first line and confirm EOF on refusal.
        let send_and_read = |handshake_line: String| {
            let sock = sock_path.to_string();
            async move {
                let mut stream = UnixStream::connect(&sock).await.unwrap();
                stream.write_all(handshake_line.as_bytes()).await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut first_line = String::new();
                tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut first_line))
                    .await
                    .unwrap()
                    .unwrap();
                let parsed: serde_json::Value =
                    serde_json::from_str(first_line.trim()).expect("valid JSON response line");
                (parsed, reader)
            }
        };

        // 1. Unauthenticated caller -> forbidden, then EOF (zero records leaked).
        let (anon_resp, mut anon_reader) = send_and_read("{\"after\":0}\n".to_string()).await;
        assert_eq!(anon_resp["kind"], "error");
        assert_eq!(anon_resp["code"], "forbidden");
        let mut extra = String::new();
        assert_eq!(anon_reader.read_line(&mut extra).await.unwrap(), 0);

        // 2. Wrong operator token -> forbidden, zero records leaked.
        let (bad_op_resp, mut bad_op_reader) = send_and_read(
            serde_json::json!({"after": 0, "operatorToken": "wrong_tok"}).to_string() + "\n",
        )
        .await;
        assert_eq!(bad_op_resp["kind"], "error");
        assert_eq!(bad_op_resp["code"], "forbidden");
        extra.clear();
        assert_eq!(bad_op_reader.read_line(&mut extra).await.unwrap(), 0);

        // 3. Authenticated plugin that does NOT depend on proxy -> forbidden, zero records leaked.
        let (unrel_resp, mut unrel_reader) = send_and_read(
            serde_json::json!({"after": 0, "pluginToken": unrelated_token}).to_string() + "\n",
        )
        .await;
        assert_eq!(unrel_resp["kind"], "error");
        assert_eq!(unrel_resp["code"], "forbidden");
        extra.clear();
        assert_eq!(unrel_reader.read_line(&mut extra).await.unwrap(), 0);

        // 4. Proxy-dependent plugin token -> allowed, receives buffered record.
        let (dep_resp, _dep_reader) = send_and_read(
            serde_json::json!({"after": 0, "pluginToken": proxy_dep_token}).to_string() + "\n",
        )
        .await;
        assert_eq!(dep_resp["kind"], "end");
        assert_eq!(dep_resp["exchangeId"], "ex_auth_record");

        // 5. Local operator token -> allowed, receives buffered record.
        let (op_resp, _op_reader) = send_and_read(
            serde_json::json!({"after": 0, "operatorToken": operator_token}).to_string() + "\n",
        )
        .await;
        assert_eq!(op_resp["kind"], "end");
        assert_eq!(op_resp["exchangeId"], "ex_auth_record");

        let _ = shutdown_tx.send(true);
        let _ = socket_handle.await;
    }

    #[tokio::test]
    async fn stream_consumer_stops_cleanly_on_404_without_polling() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let tmp = tempfile::tempdir().unwrap();
        let key_path = tmp.path().join("control.key");
        let cfg_path = tmp.path().join("supervisor-config.json");
        std::fs::write(&key_path, [7u8; 32]).unwrap();
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&serde_json::json!({
                "controlKeyPath": key_path.to_string_lossy()
            }))
            .unwrap(),
        )
        .unwrap();

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                hits_srv.fetch_add(1, Ordering::SeqCst);
                let _ = sock
                    .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
            }
        });

        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        let (_tx, rx) = watch::channel(false);

        let consumer = spawn_proxy_stream_consumer(state, port, cfg_path, rx);
        tokio::time::timeout(Duration::from_secs(2), consumer)
            .await
            .expect("consumer must exit promptly on 404 without polling")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "stream consumer must stop after a single 404 response"
        );
        srv.abort();
    }

    #[test]
    fn start_approx_bytes_counts_before_body_headers_and_hook_changes() {
        let mut ring = Ring::new(MAX_RING_RECORDS, MAX_RING_BYTES);
        let big_body = "A".repeat(4 * 1024 * 1024);
        for i in 0..8u64 {
            let rec = RawStreamRecord::Start {
                number: i + 1,
                exchange_id: format!("ex_{i}"),
                binding_id: "b1".to_string(),
                ts: 1_700_000_000_000 + i as i64,
                method: "POST".to_string(),
                path: "/v1/messages".to_string(),
                query: String::new(),
                headers: vec![("content-type".into(), "application/json".into())],
                caller: None,
                step: None,
                hook_changes: vec![crate::daemon::plugin_runtime::ProxyHookChange {
                    plugin_id: "audit-hook".into(),
                    action: "modified".into(),
                    reason: Some("rewrote payload".into()),
                    body_changed: true,
                    headers_changed: false,
                    upstream_changed: false,
                }],
                before_headers: Some(vec![("x-orig".into(), "v".repeat(1024))]),
                before_body_base64: Some(big_body.clone()),
                before_body_omitted: false,
                before_body_bytes: None,
                before_body_sha256: None,
            };
            assert!(
                rec.approx_bytes() > 4 * 1024 * 1024 + 1024,
                "approx_bytes must include before_body_base64, before_headers, and hook_changes"
            );
            ring.push(rec);
        }
        assert!(
            ring.total_bytes <= MAX_RING_BYTES,
            "ring total_bytes {} exceeded cap {}",
            ring.total_bytes,
            MAX_RING_BYTES
        );
        assert!(
            ring.records.len() <= 4,
            "ring must evict old large Start records instead of retaining all 8 (got {})",
            ring.records.len()
        );
    }

    #[test]
    fn start_serde_preserves_bounded_pre_hook_omission_metadata() {
        let digest = "a".repeat(64);
        let wire = serde_json::json!({
            "kind": "start",
            "number": 7,
            "exchangeId": "ex_large",
            "bindingId": "b_large",
            "ts": 1_700_000_000_001i64,
            "method": "POST",
            "path": "/v1/messages",
            "query": "",
            "headers": [["content-type", "application/json"]],
            "hookChanges": [{
                "pluginId": "body-hook",
                "action": "modified",
                "reason": "trimmed",
                "bodyChanged": true,
                "headersChanged": false,
                "upstreamChanged": false
            }],
            "beforeBodyOmitted": true,
            "beforeBodyBytes": 13_631_488usize,
            "beforeBodySha256": digest
        });
        let parsed: RawStreamRecord =
            serde_json::from_value(wire).expect("parse bounded pre-hook start record");
        match &parsed {
            RawStreamRecord::Start {
                before_body_base64,
                before_body_omitted,
                before_body_bytes,
                before_body_sha256,
                ..
            } => {
                assert!(before_body_base64.is_none());
                assert!(*before_body_omitted);
                assert_eq!(*before_body_bytes, Some(13_631_488));
                assert_eq!(before_body_sha256.as_deref(), Some(digest.as_str()));
            }
            other => panic!("expected Start, got {other:?}"),
        }
        let reencoded: serde_json::Value =
            serde_json::to_value(&parsed).expect("serialize Start record");
        assert_eq!(reencoded["beforeBodyOmitted"], serde_json::json!(true));
        assert_eq!(reencoded["beforeBodyBytes"], serde_json::json!(13_631_488));
        assert_eq!(reencoded["beforeBodySha256"], serde_json::json!(digest));
        assert!(reencoded.get("beforeBodyBase64").is_none());
    }

    async fn ingest_chunked_request(
        state: &AppState,
        exchange_id: &str,
        binding_id: &str,
        path: &str,
        ts: i64,
        hook_changes: Vec<crate::daemon::plugin_runtime::ProxyHookChange>,
        payload_bytes: &[u8],
    ) {
        state
            .proxy_raw_stream
            .ingest(
                state,
                RawStreamRecord::Start {
                    number: 0,
                    exchange_id: exchange_id.into(),
                    binding_id: binding_id.into(),
                    ts,
                    method: "POST".into(),
                    path: path.into(),
                    query: String::new(),
                    headers: vec![("content-type".into(), "application/json".into())],
                    caller: None,
                    step: None,
                    hook_changes,
                    before_headers: None,
                    before_body_base64: None,
                    before_body_omitted: false,
                    before_body_bytes: None,
                    before_body_sha256: None,
                },
            )
            .await;
        for chunk in payload_bytes.chunks(64 * 1024) {
            state
                .proxy_raw_stream
                .ingest(
                    state,
                    RawStreamRecord::RequestPiece {
                        number: 0,
                        exchange_id: exchange_id.into(),
                        binding_id: binding_id.into(),
                        ts,
                        data: base64::engine::general_purpose::STANDARD.encode(chunk),
                        caller: None,
                        step: None,
                    },
                )
                .await;
        }
    }

    #[tokio::test]
    async fn single_claude_proxy_proves_three_mid_turn_messages_and_duplicate_ok_over_five_mb_without_clocks()
    {
        use nexus_store::repos::{CommandIntents, NewCommandIntent, PromptCommandOutcome};

        let state = test_state().await;
        let session = "s_claude_midturn_5mb";
        let binding_epoch = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .unwrap();
        let fence = state.stop_fence().epoch(session);
        state
            .delivery_confirmation
            .set_session_proxy_routed(session, true);
        state.proxy_raw_stream.register_binding(
            "b_claude",
            RouteBindingMeta {
                agent_id: "a_claude".into(),
                session_id: session.into(),
                program: "claude".into(),
                labels: BTreeMap::new(),
            },
        );

        let repo = CommandIntents::new(&state.store);
        let dispatches = [
            ("cmd_init", "cm_init", "start the workspace build", 50_000_i64),
            ("cmd_m1", "cm_m1", "first mid-turn instruction", 50_010_i64),
            ("cmd_ok1", "cm_ok1", "ok", 50_020_i64),
            ("cmd_ok2", "cm_ok2", "ok", 50_020_i64),
            ("cmd_ok3", "cm_ok3", "ok", 50_020_i64),
        ];
        for (cmd_id, cm_id, text, sent_at) in &dispatches {
            repo.insert_pending(NewCommandIntent {
                command_id: (*cmd_id).into(),
                kind: nexus_store::command_kinds::harness::PROMPT.into(),
                project: "default".into(),
                caller_name: "operator".into(),
                caller_session_id: Some("local-operator".into()),
                caller_agent_id: None,
                caller_runtime_id: Some("local-operator".into()),
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("local.human".into()),
                caller_tier: Some("admin".into()),
                idempotency_key: Some((*cm_id).into()),
                request_json: serde_json::json!({"text": text, "clientMessageId": cm_id})
                    .to_string(),
                created_at: *sent_at,
            })
            .await
            .unwrap();
            let claim = repo
                .claim_next_kind(*sent_at, 60_000, nexus_store::command_kinds::harness::PROMPT)
                .await
                .unwrap()
                .unwrap();
            assert!(repo
                .mark_prompt_started_for_claim(&claim, *sent_at)
                .await
                .unwrap());
            let queued_receipt = serde_json::json!({
                "accepted": true,
                "delivered": false,
                "receipt": "native_queued",
                "sessionId": session,
                "clientMessageId": cm_id
            })
            .to_string();
            assert!(repo
                .settle_prompt_claim(
                    &claim,
                    PromptCommandOutcome::AcceptedByTransport(&queued_receipt),
                    *sent_at
                )
                .await
                .unwrap());
            state
                .delivery_confirmation
                .register_dispatch(
                    &state,
                    session,
                    Some("a_claude"),
                    Some(cm_id),
                    Some(&((*cmd_id).into(), 1)),
                    text,
                    *sent_at,
                    Some(&binding_epoch),
                    crate::daemon::delivery_confirmation::Correlation::SingleClaude,
                    fence,
                )
                .await;
        }

        let mut ws_rx = state.ws.subscribe();

        // 1. Initial turn request with REVERSED proxy clock (ts=1_000 < sent_at=50_000).
        let req1 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent for workspace alpha.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "start the workspace build" }
            ]
        }))
        .unwrap();
        ingest_chunked_request(&state, "ex_1", "b_claude", "/v1/messages", 1_000, vec![], &req1)
            .await;
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_init"));
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_m1"));
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_ok1"));

        // 2. Tool result printing raw "ok" MUST NOT false-confirm cm_ok1.
        let req2 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent for workspace alpha.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "start the workspace build" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": { "command": "echo ok" } }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu_1", "content": "ok\n" }] }
            ]
        }))
        .unwrap();
        ingest_chunked_request(&state, "ex_2", "b_claude", "/v1/messages", 1_100, vec![], &req2)
            .await;
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_ok1"));

        // 3. Helper call on the EXACT SAME model carrying "ok" with a foreign root & system prompt
        //    MUST NOT confirm cm_ok1 or corrupt the main branch baseline.
        let req_helper = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 1024,
            "system": "You are a background helper checking build logs.",
            "messages": [
                { "role": "user", "content": "ok" }
            ]
        }))
        .unwrap();
        ingest_chunked_request(
            &state,
            "ex_helper",
            "b_claude",
            "/v1/messages",
            1_200,
            vec![],
            &req_helper,
        )
        .await;
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_ok1"));

        // 4. Hook-stopped request carrying cm_m1 MUST NOT confirm delivery.
        let req_stopped = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent for workspace alpha.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "start the workspace build" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "tu_1", "content": "done\n<system-reminder>\nThe user sent a new message while you were working:\nfirst mid-turn instruction\n\nAddress this before completing your current task.\n</system-reminder>" }
                ]}
            ]
        }))
        .unwrap();
        ingest_chunked_request(
            &state,
            "ex_stopped",
            "b_claude",
            "/v1/messages",
            1_300,
            vec![crate::daemon::plugin_runtime::ProxyHookChange {
                plugin_id: "policy-hook".into(),
                action: "stop".into(),
                reason: Some("blocked".into()),
                body_changed: false,
                headers_changed: false,
                upstream_changed: false,
            }],
            &req_stopped,
        )
        .await;
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_m1"));

        // 5. Real >5 MiB forwarded request carrying 3 new mid-turn prompts:
        //    - cm_m1 inside `tool_result` `<system-reminder>` after >2 MiB of stdout containing "ok"
        //    - cm_ok1 and cm_ok2 ("ok" twice!) as sibling `<system-reminder>` blocks
        //    - with REVERSED proxy clock (ts=2_000 < sent_at=50_020).
        let huge_system = format!(
            "You are the primary coding agent for workspace alpha.\n{}",
            "S".repeat(3 * 1024 * 1024)
        );
        let huge_tool_result = format!(
            "{}ok\n<system-reminder>\nThe user sent a new message while you were working:\nfirst mid-turn instruction\n\nAddress this before completing your current task.\n</system-reminder>",
            "T".repeat(2 * 1024 * 1024 + 200 * 1024)
        );
        let req5 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": huge_system,
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "start the workspace build" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "tu_1", "content": huge_tool_result },
                    { "type": "text", "text": "<system-reminder>\nThe user sent a new message while you were working:\nok\n\nAddress this before completing your current task.\n</system-reminder>" },
                    { "type": "text", "text": "<system-reminder>\nThe user sent a new message while you were working:\nok\n\nAddress this before completing your current task.\n</system-reminder>" }
                ]}
            ]
        }))
        .unwrap();
        assert!(
            req5.len() > 5 * 1024 * 1024,
            "request must exceed 5 MiB (got {} bytes)",
            req5.len()
        );
        ingest_chunked_request(&state, "ex_5", "b_claude", "/v1/messages", 2_000, vec![], &req5)
            .await;

        // All three included messages confirm immediately; the 3rd "ok" (cm_ok3) stays open!
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_m1"));
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_ok1"));
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_ok2"));
        assert!(
            !state.delivery_confirmation.was_confirmed(session, "cm_ok3"),
            "third identical 'ok' not present in request must remain unconfirmed"
        );
        for cmd_id in ["cmd_m1", "cmd_ok1", "cmd_ok2"] {
            let saved = repo.get(cmd_id).await.unwrap().unwrap().result_json.unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&saved).unwrap()["delivered"],
                true,
                "{cmd_id} must settle to delivered: true"
            );
        }
        let ok3_saved = repo.get("cmd_ok3").await.unwrap().unwrap().result_json.unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&ok3_saved).unwrap()["delivered"],
            false
        );

        // Response streaming on ex_5: thinking delta does NOT emit answered; first text_delta
        // emits answered(answerBegunAtMs), End emits answered(answerEndedAtMs) scoped strictly
        // to ["cm_m1", "cm_ok1", "cm_ok2"].
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponseHead {
                    number: 0,
                    exchange_id: "ex_5".into(),
                    binding_id: "b_claude".into(),
                    ts: 2_050,
                    status: 200,
                    headers: vec![("content-type".into(), "text/event-stream".into())],
                    caller: None,
                    step: None,
                },
            )
            .await;
        let thinking_sse = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"hmm\"}}\n\n";
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponsePiece {
                    number: 0,
                    exchange_id: "ex_5".into(),
                    binding_id: "b_claude".into(),
                    ts: 2_060,
                    data: base64::engine::general_purpose::STANDARD.encode(thinking_sse),
                    caller: None,
                    step: None,
                },
            )
            .await;
        let text_sse = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"On it.\"}}\n\n";
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponsePiece {
                    number: 0,
                    exchange_id: "ex_5".into(),
                    binding_id: "b_claude".into(),
                    ts: 2_100,
                    data: base64::engine::general_purpose::STANDARD.encode(text_sse),
                    caller: None,
                    step: None,
                },
            )
            .await;
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::End {
                    number: 0,
                    exchange_id: "ex_5".into(),
                    binding_id: "b_claude".into(),
                    ts: 2_400,
                    ok: true,
                    status: Some(200),
                    reason: Some("end_turn".into()),
                    caller: None,
                    step: None,
                },
            )
            .await;

        // Collect all emitted DeliveryStatus events and assert per-message lifecycle shape.
        let mut events = Vec::new();
        while let Ok(frame) = ws_rx.try_recv() {
            if let Some(data) = frame.params.and_then(|p| p.get("data").cloned()) {
                events.push(data);
            }
        }
        let ex5_in_req: Vec<&serde_json::Value> = events
            .iter()
            .filter(|e| e["exchangeId"] == "ex_5" && e["stage"] == "in_request")
            .collect();
        assert_eq!(ex5_in_req.len(), 3);
        assert_eq!(
            ex5_in_req[0]["clientMessageIds"],
            serde_json::json!(["cm_m1", "cm_ok1", "cm_ok2"])
        );
        assert_eq!(ex5_in_req[0]["seenByProxyAtMs"], 2_000);

        let ex5_answered: Vec<&serde_json::Value> = events
            .iter()
            .filter(|e| e["exchangeId"] == "ex_5" && e["stage"] == "answered")
            .collect();
        assert_eq!(ex5_answered.len(), 2);
        assert_eq!(
            ex5_answered[0]["clientMessageIds"],
            serde_json::json!(["cm_m1", "cm_ok1", "cm_ok2"])
        );
        assert_eq!(ex5_answered[0]["answerBegunAtMs"], 2_100);
        assert!(ex5_answered[0].get("answerEndedAtMs").is_none());
        assert_eq!(ex5_answered[1]["answerBegunAtMs"], 2_100);
        assert_eq!(ex5_answered[1]["answerEndedAtMs"], 2_400);

        // 6. Repeating history on ex_6 (no new user prompts) MUST NOT confirm cm_ok3!
        let req6 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent for workspace alpha.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "start the workspace build" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "tu_1", "content": "done\n<system-reminder>\nThe user sent a new message while you were working:\nfirst mid-turn instruction\n\nAddress this before completing your current task.\n</system-reminder>" },
                    { "type": "text", "text": "<system-reminder>\nThe user sent a new message while you were working:\nok\n</system-reminder>" },
                    { "type": "text", "text": "<system-reminder>\nThe user sent a new message while you were working:\nok\n</system-reminder>" }
                ]},
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_2", "name": "Read", "input": {} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu_2", "content": "ok" }] }
            ]
        }))
        .unwrap();
        ingest_chunked_request(&state, "ex_6", "b_claude", "/v1/messages", 3_000, vec![], &req6)
            .await;
        assert!(
            !state.delivery_confirmation.was_confirmed(session, "cm_ok3"),
            "repeated history in ex_6 must contribute zero new occurrences"
        );
    }

    #[tokio::test]
    async fn proxy_matches_embedded_bus_ids_first_and_settles_multiple_ids_in_one_batch() {
        let state = test_state().await;
        let session = "s_bus_batch";
        let binding_epoch = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .unwrap();
        let fence = state.stop_fence().epoch(session);
        state
            .delivery_confirmation
            .set_session_proxy_routed(session, true);
        state.proxy_raw_stream.register_binding(
            "b_bus",
            RouteBindingMeta {
                agent_id: "a_bus".into(),
                session_id: session.into(),
                program: "claude".into(),
                labels: BTreeMap::new(),
            },
        );

        let bus_a = "<nexus id=\"m_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\" from=\"peer\">first mail</nexus>";
        let bus_b = "<nexus id=\"m_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\" from=\"peer\">second mail</nexus>";
        for (cm_id, text) in [
            ("cm_plain", "unrelated operator note"),
            ("cm_bus_a", bus_a),
            ("cm_bus_b", bus_b),
        ] {
            state
                .delivery_confirmation
                .register_dispatch(
                    &state,
                    session,
                    Some("a_bus"),
                    Some(cm_id),
                    Some(&(cm_id.into(), 1)),
                    text,
                    9_000,
                    Some(&binding_epoch),
                    crate::daemon::delivery_confirmation::Correlation::SingleClaude,
                    fence,
                )
                .await;
        }

        let batch_req = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "messages": [{
                "role": "user",
                "content": format!("<nexus-batch>\n{bus_a}\n{bus_b}\n</nexus-batch>")
            }]
        }))
        .unwrap();
        ingest_chunked_request(
            &state,
            "ex_bus",
            "b_bus",
            "/v1/messages",
            1_000,
            vec![],
            &batch_req,
        )
        .await;

        assert!(state.delivery_confirmation.was_confirmed(session, "cm_bus_a"));
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_bus_b"));
        assert!(!state.delivery_confirmation.was_confirmed(session, "cm_plain"));
    }

    #[tokio::test]
    async fn cold_start_resumed_chat_never_false_confirms_older_history_and_split_sse_sets_answer_begun() {
        let state = test_state().await;
        let mut ws_rx = state.ws.subscribe();
        let session = "s_cold_resume";
        let binding_epoch = DaemonState::new(&state.store)
            .runtime_binding_epoch(session)
            .await
            .unwrap();
        let fence = state.stop_fence().epoch(session);
        state
            .delivery_confirmation
            .set_session_proxy_routed(session, true);
        state.proxy_raw_stream.register_binding(
            "b_resume",
            RouteBindingMeta {
                agent_id: "a_resume".into(),
                session_id: session.into(),
                program: "claude".into(),
                labels: BTreeMap::new(),
            },
        );

        state
            .delivery_confirmation
            .register_dispatch(
                &state,
                session,
                Some("a_resume"),
                Some("cm_new_ok"),
                Some(&("cmd_new_ok".into(), 1)),
                "ok",
                10_000,
                Some(&binding_epoch),
                crate::daemon::delivery_confirmation::Correlation::SingleClaude,
                fence,
            )
            .await;

        // First request seen after daemon restart: history contains an OLD "ok" at msg 0,
        // while the latest user message (msg 2) is a bare tool_result without the new prompt yet.
        let resumed_req1 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "ok" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu_1", "content": "ok" }] }
            ]
        }))
        .unwrap();
        ingest_chunked_request(
            &state,
            "ex_res_1",
            "b_resume",
            "/v1/messages",
            1_000,
            vec![],
            &resumed_req1,
        )
        .await;
        assert!(
            !state.delivery_confirmation.was_confirmed(session, "cm_new_ok"),
            "old history turn 'ok' on cold-start resumed chat must not false-confirm pending 'ok'"
        );

        // Next request actually injects the new "ok" mid-turn reminder -> must confirm now.
        let resumed_req2 = serde_json::to_vec(&serde_json::json!({
            "model": "claude-opus-4-6",
            "max_tokens": 4096,
            "system": "You are the primary coding agent.",
            "tools": [{ "name": "Bash", "description": "Run shell commands" }],
            "messages": [
                { "role": "user", "content": "ok" },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_1", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu_1", "content": "ok" }] },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "tu_2", "name": "Read", "input": {} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "tu_2", "content": "file\n<system-reminder>\nThe user sent a new message while you were working:\nok\n</system-reminder>" }] }
            ]
        }))
        .unwrap();
        ingest_chunked_request(
            &state,
            "ex_res_2",
            "b_resume",
            "/v1/messages",
            2_000,
            vec![],
            &resumed_req2,
        )
        .await;
        assert!(state.delivery_confirmation.was_confirmed(session, "cm_new_ok"));

        // Split the SSE visible text delta across two ResponsePiece chunks and verify answerBegunAtMs fires.
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponseHead {
                    number: 0,
                    exchange_id: "ex_res_2".into(),
                    binding_id: "b_resume".into(),
                    ts: 2_050,
                    status: 200,
                    headers: vec![],
                    caller: None,
                    step: None,
                },
            )
            .await;
        let sse_prefix = b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":";
        let sse_suffix = b"{\"type\":\"text_delta\",\"text\":\"Done\"}}\n\n";
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponsePiece {
                    number: 0,
                    exchange_id: "ex_res_2".into(),
                    binding_id: "b_resume".into(),
                    ts: 2_100,
                    data: base64::engine::general_purpose::STANDARD.encode(sse_prefix),
                    caller: None,
                    step: None,
                },
            )
            .await;
        state
            .proxy_raw_stream
            .ingest(
                &state,
                RawStreamRecord::ResponsePiece {
                    number: 0,
                    exchange_id: "ex_res_2".into(),
                    binding_id: "b_resume".into(),
                    ts: 2_150,
                    data: base64::engine::general_purpose::STANDARD.encode(sse_suffix),
                    caller: None,
                    step: None,
                },
            )
            .await;

        let mut saw_answer_begun = false;
        while let Ok(frame) = ws_rx.try_recv() {
            if let Some(data) = frame.params.and_then(|p| p.get("data").cloned()) {
                if data["exchangeId"] == "ex_res_2"
                    && data["stage"] == "answered"
                    && data["answerBegunAtMs"] == 2_150
                {
                    saw_answer_begun = true;
                }
            }
        }
        assert!(
            saw_answer_begun,
            "SSE visible text delta split across ResponsePiece chunks must emit answerBegunAtMs"
        );
    }
}
