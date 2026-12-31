//! Provider wire parsing and per-program model-exchange adapter contract.
//!
//! `nexus-harness-core::wire` owns shared provider wire decoding (starting with Anthropic Messages)
//! and the [`ModelExchangeAdapter`] trait implemented by individual harness crates (such as
//! `nexus-harness-claude`). Downstream storage and live broadcast consume the normalized output
//! without knowing any provider wire protocol or agent-program quirks.

pub mod anthropic;
pub mod auxiliary;
pub mod decompress;
pub mod google;
pub mod openai;
pub mod sse;

use std::collections::{BTreeMap, BTreeSet};

use nexus_contracts::AgentUpdateKind;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub use anthropic::{
    anthropic_refusal_body, extract_clean_user_text, extract_text_from_content,
    limits_from_headers as anthropic_limits_from_headers, parse_anthropic_response_chunks,
    summarize_anthropic_request, AnthropicRequestSummary, AnthropicResponseParse,
    AnthropicStreamReader, AnthropicToolResult,
};
pub use decompress::{
    content_encoding_from_headers, decompress_body, DecompressError, DEFAULT_MAX_DECOMPRESSED_BYTES,
};
pub use google::{
    google_refusal_body, google_status_error_event, limits_from_headers as google_limits_from_headers,
    parse_google_response_chunks, summarize_google_request, GoogleRequestSummary,
    GoogleResponseParse, GoogleStreamReader, GoogleToolResult,
};
pub use openai::{
    limits_from_headers as openai_limits_from_headers, openai_refusal_body,
    openai_status_error_event, parse_openai_response_chunks, summarize_openai_request,
    OpenAiRequestSummary, OpenAiResponseParse, OpenAiStreamReader, OpenAiToolResult,
};
pub use sse::{safe_json, FramedItem, StreamFramer};

/// Fallback value used whenever Core does not know a caller attribute.
pub const UNKNOWN_FIELD: &str = "unknown";

/// Maximum inline serialized size for `original` on normalized events before eliding to `blobRef`.
pub const MAX_INLINE_ORIGINAL_BYTES: usize = 16 * 1024;

const MAX_RETRY_AFTER_MS: u64 = 3_600_000;

/// Provider wire format detected from the request path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireFormat {
    Anthropic,
    OpenAiResponses,
    OpenAiChat,
    Google,
    Unknown,
}

impl WireFormat {
    /// Canonical snake_case format name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic",
            Self::OpenAiResponses => "openai_responses",
            Self::OpenAiChat => "openai_chat",
            Self::Google => "google",
            Self::Unknown => "unknown",
        }
    }
}

/// Detect provider wire format from an HTTP request path (query string ignored).
pub fn detect_wire_format(path: &str) -> WireFormat {
    let clean = path.split('?').next().unwrap_or(path).trim();
    if clean.is_empty() {
        return WireFormat::Unknown;
    }
    if clean.ends_with("/v1/messages")
        || clean.ends_with("/messages")
        || clean.ends_with("/api/oauth/usage")
    {
        return WireFormat::Anthropic;
    }
    if clean.ends_with("/responses") {
        return WireFormat::OpenAiResponses;
    }
    if clean.ends_with("/chat/completions") {
        return WireFormat::OpenAiChat;
    }
    let lower = clean.to_ascii_lowercase();
    if lower.ends_with(":generatecontent") || lower.ends_with(":streamgeneratecontent") {
        return WireFormat::Google;
    }
    WireFormat::Unknown
}

/// Map an HTTP error status code to a normalized error kind.
pub fn error_kind_from_status(status: u16) -> Option<&'static str> {
    match status {
        401 | 403 => Some("auth"),
        408 => Some("timeout"),
        429 => Some("rate_limit"),
        503 | 529 => Some("overload"),
        500..=599 => Some("server_error"),
        _ => None,
    }
}

/// Classified role of an observed HTTP model exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Chat,
    Check,
    Suggestion,
    Helper,
    Compaction,
    Unknown,
}

impl RequestKind {
    /// Whether this exchange belongs in primary `session.history`.
    pub const fn is_history_visible(self) -> bool {
        matches!(self, Self::Chat | Self::Compaction)
    }

    /// Whether this exchange belongs on an isolated helper/subagent lane.
    pub const fn is_helper_lane(self) -> bool {
        matches!(self, Self::Helper)
    }

    /// Canonical snake_case representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Check => "check",
            Self::Suggestion => "suggestion",
            Self::Helper => "helper",
            Self::Compaction => "compaction",
            Self::Unknown => "unknown",
        }
    }
}

/// Derived cross-harness tool category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolRole {
    Shell,
    Subagent,
    Edit,
}

/// Derive a normalized [`ToolRole`] from Core's known `program` name and the machine `tool` name.
pub fn derive_tool_role(program: &str, tool_name: &str) -> Option<ToolRole> {
    let prog = program.trim().to_ascii_lowercase();
    match (prog.as_str(), tool_name) {
        ("claude", "Bash") => Some(ToolRole::Shell),
        ("claude", "Agent" | "Task") => Some(ToolRole::Subagent),
        ("claude", "Edit" | "Write") => Some(ToolRole::Edit),

        ("codex", "shell" | "exec_command") => Some(ToolRole::Shell),
        ("codex", "spawn_agent") => Some(ToolRole::Subagent),
        ("codex", "apply_patch") => Some(ToolRole::Edit),

        ("antigravity" | "agy", "run_command") => Some(ToolRole::Shell),
        ("antigravity" | "agy", "invoke_subagent") => Some(ToolRole::Subagent),
        ("antigravity" | "agy", "edit_file" | "write_file") => Some(ToolRole::Edit),

        ("opencode", "bash") => Some(ToolRole::Shell),
        ("opencode", "task") => Some(ToolRole::Subagent),
        ("opencode", "edit" | "write") => Some(ToolRole::Edit),

        ("hermes", "shell" | "bash" | "exec_command") => Some(ToolRole::Shell),
        ("hermes", "spawn_agent" | "subagent") => Some(ToolRole::Subagent),
        ("hermes", "edit" | "write" | "apply_patch") => Some(ToolRole::Edit),

        _ => None,
    }
}

/// Caller metadata populated strictly by Core from runtime registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeCaller {
    pub agent: String,
    pub session: String,
    pub program: String,
    pub model: String,
    pub login: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

impl Default for ExchangeCaller {
    fn default() -> Self {
        Self {
            agent: UNKNOWN_FIELD.to_string(),
            session: UNKNOWN_FIELD.to_string(),
            program: UNKNOWN_FIELD.to_string(),
            model: UNKNOWN_FIELD.to_string(),
            login: UNKNOWN_FIELD.to_string(),
            labels: BTreeMap::new(),
        }
    }
}

impl ExchangeCaller {
    /// The caller's explicit link, if any. A digest match alone is not an ID.
    pub fn explicit_client_message_id(&self) -> Option<&str> {
        self.labels
            .get("clientMessageId")
            .or_else(|| self.labels.get("client_message_id"))
            .map(|id| id.trim())
            .filter(|id| !id.is_empty())
    }

    /// Normalize all string fields, replacing empty/whitespace values with `"unknown"`.
    pub fn normalized(&self) -> Self {
        fn clean(s: &str) -> String {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                UNKNOWN_FIELD.to_string()
            } else {
                trimmed.to_string()
            }
        }
        Self {
            agent: clean(&self.agent),
            session: clean(&self.session),
            program: clean(&self.program),
            model: clean(&self.model),
            login: clean(&self.login),
            labels: self.labels.clone(),
        }
    }

    /// Return a normalized copy with `model` filled in when currently `"unknown"`.
    pub fn with_resolved_model(&self, model: Option<&str>) -> Self {
        let mut next = self.normalized();
        if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
            next.model = m.to_string();
        }
        next
    }
}

/// Opaque prompt provenance forwarded from Core's request-delivery layer onto the proxy feed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptOriginRef {
    pub client_message_id: String,
    pub text_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_origin: Option<String>,
    #[serde(default)]
    pub is_meta: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wakeup_source: Option<String>,
}

/// Raw captured proxy HTTP exchange passed into a [`ModelExchangeAdapter`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RawProxyExchange {
    pub exchange_id: String,
    pub attempt: u32,
    pub step_number: Option<u64>,
    pub method: String,
    pub path: String,
    pub status: Option<u16>,
    pub request_headers: Vec<(String, String)>,
    pub response_headers: Vec<(String, String)>,
    pub request_body: Vec<u8>,
    pub response_chunks: Vec<Vec<u8>>,
    pub request_blob_ref: Option<String>,
    pub response_blob_ref: Option<String>,
    pub prompt_refs: Vec<PromptOriginRef>,
    pub caller: ExchangeCaller,
    pub occurred_at_ms: i64,
    pub truncated: bool,
}

/// One normalized provider rate-limit window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RateLimitWindow {
    pub window: String,
    pub used_percent: Option<f64>,
    pub resets_at_unix_sec: Option<i64>,
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_seconds: Option<u64>,
}

/// Normalized bare event emitted by wire parsers and per-program adapters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum NormalizedEvent {
    Message {
        role: String,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    Text {
        value: String,
    },
    Thinking {
        value: String,
    },
    ToolCall {
        id: String,
        tool: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role: Option<ToolRole>,
        input: Value,
    },
    ToolResult {
        id: String,
        content: String,
        is_error: bool,
    },
    Usage {
        input: u64,
        output: u64,
        cached: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_write: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    Limit {
        windows: Vec<RateLimitWindow>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
    Error {
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
    },
    Unknown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        original: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blob_ref: Option<String>,
    },
}

/// Stamped normalized event carrying caller identity, source, sequence number, and bounded original.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StampedNormalizedEvent {
    #[serde(flatten)]
    pub event: NormalizedEvent,
    pub source: String,
    pub agent: String,
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub number: u64,
    pub caller: ExchangeCaller,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob_ref: Option<String>,
}

/// One finished piece ready to be observed by the daemon recorder feeder under the `"seen"` source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeenRecorderPiece {
    pub kind: AgentUpdateKind,
    pub data: Value,
}

/// Complete adapter translation of a single raw proxy HTTP exchange.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedExchange {
    pub exchange_id: String,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_number: Option<u64>,
    pub wire_format: WireFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub request_kind: RequestKind,
    pub classification_reason: String,
    pub caller: ExchangeCaller,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_prompt: Option<PromptOriginRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    pub awaiting_tool_result: bool,
    pub incomplete: bool,
    pub events: Vec<StampedNormalizedEvent>,
    pub recorder_pieces: Vec<SeenRecorderPiece>,
}

/// Per-session mutable lane state maintained by Core across sequential exchanges.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdapterLaneState {
    pub root_first_user_sha256: Option<String>,
    pub main_system_head_sha256: Option<String>,
    pub main_has_tools: bool,
    pub main_tool_count: usize,
    pub main_uses_streaming: bool,
    pub main_awaiting_tool_result: bool,
    pub active_turn_id: Option<String>,
    pub active_turn_client_message_id: Option<String>,
    pub active_turn_origin: Option<String>,
    pub active_turn_is_meta: bool,
    pub active_turn_wakeup_source: Option<String>,
    pub pending_tool_call_ids: BTreeSet<String>,
    pub active_turn_piece_seq: u64,
    pub completed_turn_count: usize,
    pub saw_recent_compaction: bool,
    pub next_event_number: u64,
    pub next_turn_ordinal: u64,
    /// Ordered ring of `clientMessageId`s already consumed by non-error primary turns on this lane.
    #[serde(default)]
    pub consumed_client_message_ids: Vec<String>,
    /// Total user-message count observed in the last committed primary request on this lane.
    #[serde(default)]
    pub last_observed_user_count: usize,
    /// Ordered tail of user-message SHA-256 digests from the last committed primary request so
    /// historical replays without a newly introduced user prompt never consume pending same-text refs.
    #[serde(default)]
    pub last_observed_user_tail: Vec<String>,
}

const MAX_CONSUMED_CLIENT_MESSAGE_IDS: usize = 512;
const MAX_OBSERVED_USER_TAIL: usize = 128;

impl AdapterLaneState {
    /// True when this lane currently holds an open multi-exchange turn (must not be evicted ahead
    /// of idle lanes).
    pub fn has_active_turn(&self) -> bool {
        self.active_turn_id.is_some()
            || !self.pending_tool_call_ids.is_empty()
            || self.main_awaiting_tool_result
    }

    /// True if `client_message_id` has already been consumed by a prior non-error turn on this lane.
    pub fn is_client_message_consumed(&self, client_message_id: &str) -> bool {
        let cid = client_message_id.trim();
        !cid.is_empty()
            && self
                .consumed_client_message_ids
                .iter()
                .any(|existing| existing == cid)
    }

    /// Record `client_message_id` as consumed once so equal-text subsequent prompts certify their
    /// own newly added `clientMessageId` in send order without wall clocks.
    pub fn consume_client_message_id(&mut self, client_message_id: &str) {
        let cid = client_message_id.trim();
        if cid.is_empty() || self.is_client_message_consumed(cid) {
            return;
        }
        self.consumed_client_message_ids.push(cid.to_string());
        if self.consumed_client_message_ids.len() > MAX_CONSUMED_CLIENT_MESSAGE_IDS {
            let excess = self
                .consumed_client_message_ids
                .len()
                .saturating_sub(MAX_CONSUMED_CLIENT_MESSAGE_IDS);
            self.consumed_client_message_ids.drain(..excess);
        }
    }

    /// True when `current_user_digests` introduces a new user prompt occurrence rather than
    /// replaying the exact (or prefix/unproven-rewind) user history already committed on this lane.
    pub fn has_new_user_prompt_occurrence(&self, current_user_digests: &[String]) -> bool {
        if current_user_digests.is_empty() {
            return false;
        }
        if self.last_observed_user_count == 0 {
            return true;
        }
        if current_user_digests.len() > self.last_observed_user_count {
            return true;
        }
        if current_user_digests.len() == self.last_observed_user_count {
            let tail_start = current_user_digests
                .len()
                .saturating_sub(MAX_OBSERVED_USER_TAIL);
            return &current_user_digests[tail_start..] != self.last_observed_user_tail.as_slice();
        }
        // Shorter history (`current_user_digests.len() < last_observed_user_count`):
        // - If we retain the full prior history (`last_observed_user_count <= tail.len()`), reject
        //   exact prefix rewinds while allowing genuinely compacted/replaced prefixes.
        // - If `last_observed_user_count > tail.len()` (e.g., 130 prompts seen with a 128-item
        //   retained tail), compare any overlapping region `[tail_offset..current.len()]` against
        //   the retained tail prefix, and reject unproven rewinds whose length does not exceed
        //   `tail_offset` so replaying e.g. 129 of 130 prompts is never treated as new.
        let tail_offset = self
            .last_observed_user_count
            .saturating_sub(self.last_observed_user_tail.len());
        if current_user_digests.len() <= tail_offset {
            return false;
        }
        let overlap = current_user_digests.len() - tail_offset;
        if self.last_observed_user_tail[..overlap] == current_user_digests[tail_offset..] {
            return false;
        }
        true
    }

    /// Record the user-message digest history after a non-error primary turn commit.
    ///
    /// Never regresses `last_observed_user_count` downward on an unproven rewind so a shorter
    /// replay cannot lower the baseline and make the next replay look new.
    pub fn record_observed_user_digests(&mut self, current_user_digests: &[String]) {
        if current_user_digests.is_empty() {
            return;
        }
        if current_user_digests.len() < self.last_observed_user_count
            && !self.has_new_user_prompt_occurrence(current_user_digests)
        {
            return;
        }
        self.last_observed_user_count = current_user_digests.len();
        let tail_start = current_user_digests
            .len()
            .saturating_sub(MAX_OBSERVED_USER_TAIL);
        self.last_observed_user_tail = current_user_digests[tail_start..].to_vec();
    }
    /// Allocate the next monotonic per-lane event number (1-indexed).
    pub fn next_number(&mut self) -> u64 {
        self.next_event_number = self.next_event_number.saturating_add(1);
        self.next_event_number
    }

    /// Mint a deterministic turn identifier for a new proxy-observed primary turn.
    ///
    /// Uses `exchange_id` alone when non-empty so replay after a daemon restart produces
    /// the exact same `turnId` for spool deduplication.
    pub fn mint_turn_id(&mut self, exchange_id: &str) -> String {
        let suffix = exchange_id.trim();
        if suffix.is_empty() {
            self.next_turn_ordinal = self.next_turn_ordinal.saturating_add(1);
            format!("seen-turn-{}", self.next_turn_ordinal)
        } else {
            format!("seen-turn-{suffix}")
        }
    }

    /// Allocate the next 1-indexed piece sequence number within the active recorded turn.
    pub fn next_turn_piece_seq(&mut self) -> u64 {
        self.active_turn_piece_seq = self.active_turn_piece_seq.saturating_add(1);
        self.active_turn_piece_seq
    }

    /// Clear active turn metadata once a primary turn reaches its terminal boundary.
    pub fn finish_active_turn(&mut self) {
        self.active_turn_id = None;
        self.active_turn_client_message_id = None;
        self.active_turn_origin = None;
        self.active_turn_is_meta = false;
        self.active_turn_wakeup_source = None;
        self.pending_tool_call_ids.clear();
        self.active_turn_piece_seq = 0;
        self.main_awaiting_tool_result = false;
        self.completed_turn_count = self.completed_turn_count.saturating_add(1);
    }
}

/// Per-program adapter contract implemented by individual harness crates inside Core.
pub trait ModelExchangeAdapter: Send + Sync {
    /// Stable harness program token (for example `"claude"`).
    fn program(&self) -> &'static str;

    /// Whether this adapter recognizes `format`.
    fn supports_wire_format(&self, format: WireFormat) -> bool;

    /// Translate one captured proxy HTTP exchange into normalized one-shape events and
    /// recorder-ready `"seen"` pieces. Must never panic.
    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange;

    /// Whether a zero-piece translation is a deliberate check whose interruption
    /// must not synthesize a lost-turn notice. Defaults to false.
    fn deliberate_silent_check(&self, _normalized: &NormalizedExchange) -> bool {
        false
    }
}

/// Case-insensitive HTTP header lookup returning the last non-empty value for `name`.
pub fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    let mut found = None;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case(name) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                found = Some(trimmed);
            }
        }
    }
    found
}

/// Parse `Retry-After` seconds header into bounded milliseconds.
pub fn parse_retry_after_ms(headers: &[(String, String)], _now_ms: i64) -> Option<u64> {
    let raw = header_value(headers, "retry-after")?;
    if let Ok(secs) = raw.parse::<f64>() {
        if secs.is_finite() && secs >= 0.0 {
            let ms = (secs * 1000.0).round();
            return Some((ms as u64).min(MAX_RETRY_AFTER_MS));
        }
    }
    None
}

/// Line-preserving whitespace normalization for prompt fingerprinting so `clientMessageId`
/// correlation stays exact across CRLF and whitespace variations.
pub fn normalize_prompt_text(text: &str) -> String {
    text.split(['\r', '\n'])
        .map(|line| {
            line.split([' ', '\t', '\u{a0}'])
                .filter(|word| !word.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Compute lowercase hex SHA-256 of [`normalize_prompt_text`].
pub fn prompt_text_sha256(text: &str) -> String {
    let normalized = normalize_prompt_text(text);
    let digest = Sha256::digest(normalized.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Match the originating Nexus prompt ref for an exchange:
/// 1. Explicit `clientMessageId` label on the caller is authoritative: if consumed or absent from
///    `prompt_refs`, return `None` without ever falling through to another same-text pending ref.
/// 2. Otherwise require a newly introduced user prompt occurrence (rejecting historical replays of
///    previously committed user history), then match `last_user_sha256` in send order skipping
///    consumed IDs.
pub fn match_prompt_origin_ref(
    prompt_refs: &[PromptOriginRef],
    user_message_digests: &[String],
    last_user_sha256: Option<&str>,
    caller: &ExchangeCaller,
    state: &AdapterLaneState,
) -> Option<PromptOriginRef> {
    if let Some(cid) = caller.explicit_client_message_id() {
        if state.is_client_message_consumed(cid) {
            return None;
        }
        return prompt_refs
            .iter()
            .find(|r| r.client_message_id == cid)
            .cloned();
    }
    if !state.has_new_user_prompt_occurrence(user_message_digests) {
        return None;
    }
    let hash = last_user_sha256?;
    prompt_refs
        .iter()
        .find(|r| r.text_sha256 == hash && !state.is_client_message_consumed(&r.client_message_id))
        .cloned()
}

/// A provider's user role alone does not establish who supplied this input.
/// Keep a matched prompt's own attribution independent of the surrounding turn.
pub fn attach_input_origin(
    obj: &mut serde_json::Map<String, Value>,
    origin: Option<&PromptOriginRef>,
) {
    if let Some(origin) = origin {
        origin.attach_to_input(obj);
    } else {
        obj.entry("turnOrigin").or_insert_with(|| json!("unknown"));
    }
}

impl PromptOriginRef {
    /// Attribute a user piece independently of the turn that owns its tool calls.
    pub fn attach_to_input(&self, obj: &mut serde_json::Map<String, Value>) {
        obj.insert("clientMessageId".into(), json!(self.client_message_id));
        if let Some(origin) = &self.turn_origin {
            obj.insert("turnOrigin".into(), json!(origin));
        }
        if self.is_meta {
            obj.insert("isMeta".into(), json!(true));
        }
        if let Some(source) = &self.wakeup_source {
            obj.insert("wakeupSource".into(), json!(source));
        }
    }
}

/// On a continuation, the last user text can be historical. Require both a
/// fresh occurrence and an unused reference, even under an explicit replay ID.
pub fn request_inputs<'a>(
    text: Option<&'a str>,
    matched: Option<&'a PromptOriginRef>,
    continuation: bool,
    blocks: &'a [String],
    digests: &[String],
    exchange: &'a RawProxyExchange,
    state: &AdapterLaneState,
) -> Vec<(&'a str, Option<&'a PromptOriginRef>)> {
    // Responses can interleave several parallel results and user messages.
    // Compare each occurrence to the previous request, not just the last one.
    // A missing reference leaves the fresh message unattributed.
    if continuation && detect_wire_format(&exchange.path) == WireFormat::OpenAiResponses {
        let mut inputs = Vec::new();
        let mut ids = BTreeSet::new();
        let explicit = ["clientMessageId", "client_message_id"]
            .iter()
            .any(|key| exchange.caller.labels.contains_key(*key));
        let start = digests.len().saturating_sub(blocks.len());
        for (index, block) in blocks.iter().enumerate() {
            let Some(prefix) = digests.get(..=start + index) else {
                continue;
            };
            if !state.has_new_user_prompt_occurrence(prefix) {
                continue;
            }
            let hash = prompt_text_sha256(block);
            let mut eligible = |r: &&'a PromptOriginRef| {
                r.text_sha256 == hash
                    && Some(&r.client_message_id) != state.active_turn_client_message_id.as_ref()
                    && !state.is_client_message_consumed(&r.client_message_id)
                    && ids.insert(&r.client_message_id)
            };
            let origin = if explicit {
                matched.filter(&mut eligible)
            } else {
                exchange.prompt_refs.iter().find(eligible)
            };
            inputs.push((block.as_str(), origin));
        }
        return inputs;
    }
    let Some(text) = text else { return Vec::new() };
    if !continuation {
        return vec![(text, matched)];
    }
    if blocks.is_empty() || !state.has_new_user_prompt_occurrence(digests) {
        return Vec::new();
    }
    let unused = |r: &PromptOriginRef| {
        Some(&r.client_message_id) != state.active_turn_client_message_id.as_ref()
            && !state.is_client_message_consumed(&r.client_message_id)
    };
    let explicit = ["clientMessageId", "client_message_id"]
        .iter()
        .any(|key| exchange.caller.labels.contains_key(*key));
    if let Some(origin) = matched {
        // Anthropic joins blocks into one message, while Responses reports
        // only the last message. Prefer a whole match only for the former.
        if unused(origin) && origin.text_sha256 == prompt_text_sha256(text)
            && (explicit || blocks.len() == 1 || blocks.join("\n") == text)
        {
            return vec![(text, Some(origin))];
        }
    }
    if explicit {
        // Explicit attribution was rejected. Never spend an equal sibling's ID.
        return Vec::new();
    }
    // A batch may contain several separate prompts. Keep wire boundaries
    // and assign each equal occurrence the next unused ID in dispatch order.
    let mut ids = BTreeSet::new();
    let mut inputs = Vec::new();
    for block in blocks {
        let hash = prompt_text_sha256(block);
        if let Some(origin) = exchange.prompt_refs.iter().find(|r| {
            r.text_sha256 == hash && unused(r) && ids.insert(&r.client_message_id)
        }) {
            inputs.push((block.as_str(), Some(origin)));
        }
    }
    inputs
}

/// Remove balanced `<system-reminder>...</system-reminder>` blocks injected inside user or system
/// text. Unclosed tags are preserved verbatim so real text is never dropped.
pub fn strip_system_reminders(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("<system-reminder>") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + "<system-reminder>".len()..];
        if let Some(end) = after_open.find("</system-reminder>") {
            rest = &after_open[end + "</system-reminder>".len()..];
        } else {
            out.push_str(&rest[start..]);
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out.trim().to_string()
}

/// Enforce the 16 KiB inline cap on `original` payloads, eliding oversized values to `blob_ref`.
pub fn bound_original_value(
    original: Option<Value>,
    blob_ref: Option<&str>,
) -> (Option<Value>, Option<String>) {
    let Some(val) = original else {
        return (None, blob_ref.map(ToOwned::to_owned));
    };
    let encoded_len = serde_json::to_vec(&val).map_or(usize::MAX, |v| v.len());
    if encoded_len <= MAX_INLINE_ORIGINAL_BYTES {
        (Some(val), blob_ref.map(ToOwned::to_owned))
    } else {
        (None, blob_ref.map(ToOwned::to_owned))
    }
}

/// Stamp a bare [`NormalizedEvent`] with caller identity, sequence number, and bounded original.
pub fn stamp_event(
    event: NormalizedEvent,
    caller: &ExchangeCaller,
    turn_id: Option<&str>,
    number: u64,
    original: Option<Value>,
    blob_ref: Option<&str>,
) -> StampedNormalizedEvent {
    let (bounded_original, resolved_blob_ref) = bound_original_value(original, blob_ref);
    StampedNormalizedEvent {
        event,
        source: "seen".to_string(),
        agent: caller.agent.clone(),
        session: caller.session.clone(),
        turn_id: turn_id.map(ToOwned::to_owned),
        number,
        caller: caller.clone(),
        original: bounded_original,
        blob_ref: resolved_blob_ref,
    }
}

/// Generic fallback adapter used when Core observes an unknown program or unsupported wire format.
///
/// Never panics and never drops raw bytes: unknown formats emit a bounded `unknown` event carrying
/// the `blobRef` pointer, while known wire formats (such as Anthropic) still decode their wire
/// events and honor explicit Core `promptRefs` matches.
#[derive(Debug, Default, Clone, Copy)]
pub struct FallbackExchangeAdapter;

impl ModelExchangeAdapter for FallbackExchangeAdapter {
    fn program(&self) -> &'static str {
        UNKNOWN_FIELD
    }

    fn supports_wire_format(&self, format: WireFormat) -> bool {
        format == WireFormat::Anthropic
    }

    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange {
        let format = detect_wire_format(&exchange.path);
        let mut caller = exchange.caller.normalized();
        let mut events = Vec::new();
        let mut matched_prompt = None;

        if format == WireFormat::Anthropic {
            let req_json = serde_json::from_slice::<Value>(&exchange.request_body).ok();
            let req_summary = req_json.as_ref().and_then(summarize_anthropic_request);
            if let Some(ref s) = req_summary {
                caller = caller.with_resolved_model(s.model.as_deref());
                matched_prompt = match_prompt_origin_ref(
                    &exchange.prompt_refs,
                    &s.user_message_digests,
                    s.last_user_sha256.as_deref(),
                    &caller,
                    state,
                );
            }
            for ev in anthropic_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms)
            {
                let num = state.next_number();
                events.push(stamp_event(ev, &caller, None, num, None, None));
            }
            let parsed = parse_anthropic_response_chunks(&exchange.response_chunks);
            caller = caller.with_resolved_model(parsed.model.as_deref());
            for (mut ev, orig) in parsed.events {
                if let NormalizedEvent::ToolCall { tool, role, .. } = &mut ev {
                    *role = derive_tool_role(&caller.program, tool);
                }
                let num = state.next_number();
                events.push(stamp_event(
                    ev,
                    &caller,
                    None,
                    num,
                    orig,
                    exchange.response_blob_ref.as_deref(),
                ));
            }
            let request_kind = if matched_prompt.is_some() {
                RequestKind::Chat
            } else {
                RequestKind::Unknown
            };
            return NormalizedExchange {
                exchange_id: exchange.exchange_id.clone(),
                attempt: exchange.attempt,
                step_number: exchange.step_number,
                wire_format: format,
                turn_id: None,
                request_kind,
                classification_reason: if matched_prompt.is_some() {
                    "matched_prompt_ref_unknown_program".to_string()
                } else {
                    "unknown_program_generic_wire".to_string()
                },
                caller,
                matched_prompt,
                stop_reason: parsed.stop_reason,
                awaiting_tool_result: false,
                incomplete: exchange.truncated,
                events,
                recorder_pieces: Vec::new(),
            };
        }

        let raw_preview = if !exchange.response_chunks.is_empty() {
            let joined: Vec<u8> = exchange
                .response_chunks
                .iter()
                .flat_map(|c| c.iter().copied())
                .collect();
            Some(Value::String(String::from_utf8_lossy(&joined).into_owned()))
        } else if !exchange.request_body.is_empty() {
            Some(Value::String(
                String::from_utf8_lossy(&exchange.request_body).into_owned(),
            ))
        } else {
            None
        };
        let (bounded, blob_ref) = bound_original_value(
            raw_preview,
            exchange
                .response_blob_ref
                .as_deref()
                .or(exchange.request_blob_ref.as_deref()),
        );
        let num = state.next_number();
        events.push(stamp_event(
            NormalizedEvent::Unknown {
                original: bounded.clone(),
                blob_ref: blob_ref.clone(),
            },
            &caller,
            None,
            num,
            bounded,
            blob_ref.as_deref(),
        ));

        NormalizedExchange {
            exchange_id: exchange.exchange_id.clone(),
            attempt: exchange.attempt,
            step_number: exchange.step_number,
            wire_format: format,
            turn_id: None,
            request_kind: RequestKind::Unknown,
            classification_reason: "unknown_wire_format".to_string(),
            caller,
            matched_prompt: None,
            stop_reason: None,
            awaiting_tool_result: false,
            incomplete: exchange.truncated,
            events,
            recorder_pieces: Vec::new(),
        }
    }
}

/// Build a canonical HTTP status error event when an upstream exchange returns status >= 400 and
/// did not already emit a structured provider error event.
pub fn status_error_event(status: u16, headers: &[(String, String)]) -> NormalizedEvent {
    let error_kind = error_kind_from_status(status).map(ToOwned::to_owned);
    let reason = match error_kind.as_deref() {
        Some("rate_limit") => format!("upstream rate limit (HTTP {status})"),
        Some("auth") => format!("upstream authentication failure (HTTP {status})"),
        Some("overload") => format!("upstream overloaded (HTTP {status})"),
        Some("timeout") => format!("upstream timeout (HTTP {status})"),
        _ => format!("upstream HTTP error {status}"),
    };
    let _ = headers;
    NormalizedEvent::Error {
        reason,
        error_kind,
        status: Some(status),
    }
}

/// Build a `DeliveryStatus` error piece data payload for failed upstream exchanges.
pub fn build_proxy_error_piece_data(
    session_id: &str,
    turn_id: Option<&str>,
    client_message_id: Option<&str>,
    status: Option<u16>,
    error_kind: Option<&str>,
    retry_after_ms: Option<u64>,
    reason: &str,
    occurred_at_ms: i64,
) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("kind".into(), json!("proxy_error"));
    obj.insert("tier".into(), json!("proxy"));
    obj.insert("state".into(), json!("failed"));
    obj.insert("sessionId".into(), json!(session_id));
    if let Some(tid) = turn_id {
        obj.insert("turnId".into(), json!(tid));
    }
    if let Some(cid) = client_message_id {
        obj.insert("clientMessageId".into(), json!(cid));
    }
    if let Some(s) = status {
        obj.insert("status".into(), json!(s));
    }
    if let Some(k) = error_kind {
        obj.insert("errorKind".into(), json!(k));
    }
    if let Some(ms) = retry_after_ms {
        obj.insert("retryAfterMs".into(), json!(ms));
    }
    obj.insert("reason".into(), json!(reason));
    obj.insert("ts".into(), json!(occurred_at_ms));
    Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_origin_preserves_terminal_and_linked_metadata() {
        let mut data = serde_json::Map::new();
        data.insert("turnOrigin".into(), json!("prompt"));
        attach_input_origin(&mut data, None);
        assert_eq!(data["turnOrigin"], "prompt");
        data.clear();
        attach_input_origin(&mut data, None);
        assert_eq!(data["turnOrigin"], "unknown");
        assert!(!data.contains_key("clientMessageId"));
        data.clear();
        let origin = PromptOriginRef {
            client_message_id: "bus:1".into(),
            text_sha256: String::new(),
            turn_origin: Some("bus".into()),
            is_meta: true,
            wakeup_source: Some("message".into()),
        };
        attach_input_origin(&mut data, Some(&origin));
        assert_eq!(data["clientMessageId"], "bus:1");
        assert_eq!(data["turnOrigin"], "bus");
        assert_eq!(data["isMeta"], true);
        assert_eq!(data["wakeupSource"], "message");
    }

    #[test]
    fn detects_wire_formats_and_tool_roles_from_canonical_rules() {
        assert_eq!(detect_wire_format("/v1/messages?beta=true"), WireFormat::Anthropic);
        assert_eq!(detect_wire_format("/messages"), WireFormat::Anthropic);
        assert_eq!(detect_wire_format("/api/oauth/usage"), WireFormat::Anthropic);
        assert_eq!(detect_wire_format("/v1/responses"), WireFormat::OpenAiResponses);
        assert_eq!(detect_wire_format("/v1/chat/completions"), WireFormat::OpenAiChat);
        assert_eq!(
            detect_wire_format("/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"),
            WireFormat::Google
        );
        assert_eq!(detect_wire_format("/healthz"), WireFormat::Unknown);

        assert_eq!(derive_tool_role("claude", "Bash"), Some(ToolRole::Shell));
        assert_eq!(derive_tool_role("claude", "Agent"), Some(ToolRole::Subagent));
        assert_eq!(derive_tool_role("claude", "Task"), Some(ToolRole::Subagent));
        assert_eq!(derive_tool_role("claude", "Edit"), Some(ToolRole::Edit));
        assert_eq!(derive_tool_role("claude", "Write"), Some(ToolRole::Edit));
        assert_eq!(derive_tool_role("claude", "Read"), None);
    }

    #[test]
    fn strips_system_reminders_and_normalizes_prompt_hash() {
        let raw = "<system-reminder>internal note</system-reminder>\n  Hello   world  \r\nsecond\tline\n";
        assert_eq!(strip_system_reminders(raw), "Hello   world  \r\nsecond\tline");
        let a = prompt_text_sha256(&strip_system_reminders(raw));
        let b = prompt_text_sha256("Hello world\nsecond line");
        assert_eq!(a, b);
    }

    #[test]
    fn bounds_oversized_original_to_blob_ref() {
        let huge = Value::String("x".repeat(MAX_INLINE_ORIGINAL_BYTES + 256));
        let (orig, bref) = bound_original_value(Some(huge), Some("blob:sha256:abc"));
        assert!(orig.is_none());
        assert_eq!(bref.as_deref(), Some("blob:sha256:abc"));
    }

    #[test]
    fn parses_anthropic_streaming_response_and_rate_limit_headers() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":40}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"checking\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"ls\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\" -la\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"Done.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":25}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        // Split across arbitrary 17-byte chunks to prove chunk-boundary safety.
        let chunks: Vec<Vec<u8>> = sse.as_bytes().chunks(17).map(|c| c.to_vec()).collect();
        let parsed = parse_anthropic_response_chunks(&chunks);
        assert_eq!(parsed.model.as_deref(), Some("claude-sonnet-4-6"));
        assert_eq!(parsed.message_id.as_deref(), Some("msg_1"));
        assert_eq!(parsed.stop_reason.as_deref(), Some("tool_use"));

        let kinds: Vec<&str> = parsed
            .events
            .iter()
            .map(|(ev, _)| match ev {
                NormalizedEvent::Message { .. } => "message",
                NormalizedEvent::Thinking { .. } => "thinking",
                NormalizedEvent::ToolCall { .. } => "toolCall",
                NormalizedEvent::Text { .. } => "text",
                NormalizedEvent::Usage { .. } => "usage",
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, vec!["message", "thinking", "toolCall", "text", "usage"]);

        let headers = vec![
            ("anthropic-ratelimit-unified-5h-utilization".into(), "0.42".into()),
            ("anthropic-ratelimit-unified-5h-reset".into(), "1798600000".into()),
            ("anthropic-ratelimit-unified-5h-status".into(), "allowed".into()),
            ("retry-after".into(), "12".into()),
        ];
        let limits = anthropic_limits_from_headers(&headers, 1_798_590_000_000);
        assert_eq!(limits.len(), 1);
        match &limits[0] {
            NormalizedEvent::Limit {
                windows,
                retry_after_ms,
            } => {
                assert_eq!(windows.len(), 1);
                assert_eq!(windows[0].window, "5h");
                assert_eq!(windows[0].used_percent, Some(42.0));
                assert_eq!(windows[0].resets_at_unix_sec, Some(1_798_600_000));
                assert_eq!(*retry_after_ms, Some(12_000));
            }
            other => panic!("expected limit event, got {other:?}"),
        }
    }

    #[test]
    fn matches_sdk_anthropic_format_recordings() {
        // Mirrors sdk/javascript/test/format-anthropic.test.mjs (PR #163) byte-for-byte.
        let frames = [
            json!({"type":"message_start","message":{"id":"msg_live_1","model":"claude-opus-4-6","usage":{"input_tokens":1200,"output_tokens":1,"cache_read_input_tokens":800,"cache_creation_input_tokens":100}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"plan step"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Grüße 🚀"}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":" world"}}),
            json!({"type":"content_block_stop","index":1}),
            json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"tu_1","name":"Bash"}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"com"}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"mand\":\"ls\"}"}}),
            json!({"type":"content_block_stop","index":2}),
            json!({"type":"message_delta","usage":{"output_tokens":300}}),
            json!({"type":"message_delta","usage":{"output_tokens":299}}),
            json!({"type":"message_stop"}),
        ];
        let sse: String = frames
            .iter()
            .map(|f| format!("event: {}\r\ndata: {f}\r\n\r\n", f["type"].as_str().unwrap()))
            .collect();
        let mut reader = AnthropicStreamReader::new();
        let mut events = Vec::new();
        for b in sse.as_bytes() {
            events.extend(reader.push_bytes(&[*b]).into_iter().map(|(ev, _)| ev));
        }
        events.extend(reader.finish().into_iter().map(|(ev, _)| ev));

        assert_eq!(
            events[0],
            NormalizedEvent::Message {
                role: "assistant".into(),
                text: String::new(),
                id: Some("msg_live_1".into()),
                model: Some("claude-opus-4-6".into()),
            }
        );
        assert_eq!(
            events[1],
            NormalizedEvent::Thinking {
                value: "plan step".into()
            }
        );
        let text: String = events
            .iter()
            .filter_map(|e| match e {
                NormalizedEvent::Text { value } => Some(value.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "Grüße 🚀 world");
        assert!(events.iter().any(|e| {
            matches!(
                e,
                NormalizedEvent::ToolCall { id, tool, input, .. }
                if id == "tu_1" && tool == "Bash" && input == &json!({"command":"ls"})
            )
        }));
        let usages: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                NormalizedEvent::Usage {
                    input,
                    output,
                    cached,
                    cache_write,
                    model,
                } => Some((*input, *output, *cached, *cache_write, model.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(usages.len(), 2);
        assert_eq!(
            usages[1],
            (1200, 300, 800, Some(100), Some("claude-opus-4-6".into()))
        );

        // Non-streaming JSON + broken tool JSON + error + unknown event.
        let non_stream = json!({
            "id": "msg_2",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-4-6",
            "content": [
                {"type": "text", "text": "Done."},
                {"type": "tool_use", "id": "tu_2", "name": "Read", "input": {"path": "a.txt"}}
            ],
            "usage": {"input_tokens": 50, "output_tokens": 12, "cache_read_input_tokens": 5}
        })
        .to_string();
        let parsed = parse_anthropic_response_chunks(&[non_stream.into_bytes()]);
        assert_eq!(parsed.events[0].0, NormalizedEvent::Message {
            role: "assistant".into(),
            text: "Done.".into(),
            id: Some("msg_2".into()),
            model: Some("claude-sonnet-4-6".into()),
        });
        assert!(matches!(
            &parsed.events[2].0,
            NormalizedEvent::ToolCall { id, tool, input, .. }
            if id == "tu_2" && tool == "Read" && input == &json!({"path": "a.txt"})
        ));
        assert_eq!(
            parsed.events[3].0,
            NormalizedEvent::Usage {
                input: 50,
                output: 12,
                cached: 5,
                cache_write: None,
                model: Some("claude-sonnet-4-6".into()),
            }
        );

        let broken_sse = concat!(
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_bad\",\"name\":\"Edit\"}}\n\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{bad\"}}\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n",
            "data: {\"type\":\"brand_new_event\",\"x\":1}\n\n",
        );
        let bad = parse_anthropic_response_chunks(&[broken_sse.as_bytes().to_vec()]);
        assert!(matches!(
            &bad.events[0].0,
            NormalizedEvent::ToolCall { id, tool, input, .. }
            if id == "tu_bad" && tool == "Edit" && input == &Value::String("{bad".into())
        ));
        assert_eq!(
            bad.events[1].0,
            NormalizedEvent::Error {
                reason: "Overloaded".into(),
                error_kind: Some("overloaded_error".into()),
                status: None,
            }
        );
        assert!(matches!(bad.events[2].0, NormalizedEvent::Unknown { .. }));

        // Passive rate-limit headers ignoring auth headers.
        let hdrs = vec![
            ("authorization".into(), "Bearer redacted-test-only".into()),
            ("anthropic-ratelimit-unified-5h-utilization".into(), "0.42".into()),
            ("anthropic-ratelimit-unified-5h-reset".into(), "1700003600".into()),
            ("anthropic-ratelimit-unified-5h-status".into(), "allowed".into()),
            ("anthropic-ratelimit-unified-7d-utilization".into(), "0.15".into()),
        ];
        let lim = anthropic_limits_from_headers(&hdrs, 1_700_000_000_000);
        assert_eq!(lim.len(), 1);
        match &lim[0] {
            NormalizedEvent::Limit { windows, retry_after_ms } => {
                assert_eq!(*retry_after_ms, None);
                assert_eq!(windows.len(), 2);
                assert_eq!(windows[0].window, "5h");
                assert_eq!(windows[0].used_percent, Some(42.0));
                assert_eq!(windows[0].resets_at_unix_sec, Some(1_700_003_600));
                assert_eq!(windows[0].status.as_deref(), Some("allowed"));
                assert_eq!(windows[1].window, "7d");
                assert_eq!(windows[1].used_percent, Some(15.0));
                assert_eq!(windows[1].resets_at_unix_sec, None);
                assert_eq!(windows[1].status, None);
            }
            other => panic!("expected limit, got {other:?}"),
        }

        // Refusal back in Anthropic wire shape.
        assert_eq!(
            anthropic_refusal_body("Say what this is for."),
            json!({
                "type": "error",
                "error": {
                    "type": "permission_error",
                    "message": "Say what this is for."
                }
            })
        );
    }

    #[test]
    fn fallback_adapter_preserves_unknown_format_without_dropping_bytes() {
        let mut state = AdapterLaneState::default();
        let ex = RawProxyExchange {
            exchange_id: "ex-unknown".into(),
            attempt: 1,
            step_number: Some(3),
            method: "POST".into(),
            path: "/custom/provider/chat".into(),
            status: Some(200),
            response_chunks: vec![b"{\"opaque\":true}".to_vec()],
            response_blob_ref: Some("blob:sha256:999".into()),
            caller: ExchangeCaller {
                agent: "helper-agent".into(),
                session: "s_1".into(),
                program: "custom-cli".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let norm = FallbackExchangeAdapter.translate_exchange(&ex, &mut state);
        assert_eq!(norm.wire_format, WireFormat::Unknown);
        assert_eq!(norm.request_kind, RequestKind::Unknown);
        assert_eq!(norm.events.len(), 1);
        assert!(matches!(norm.events[0].event, NormalizedEvent::Unknown { .. }));
        assert_eq!(norm.events[0].blob_ref.as_deref(), Some("blob:sha256:999"));
        assert_eq!(norm.caller.model, "unknown");
    }

    #[test]
    fn prompt_history_rejects_unproven_rewinds_beyond_retained_tail_without_regressing_baseline() {
        let mut state = AdapterLaneState::default();
        let full_130: Vec<String> = (0..130)
            .map(|i| prompt_text_sha256(&format!("user prompt number {i}")))
            .collect();
        assert!(state.has_new_user_prompt_occurrence(&full_130));
        state.record_observed_user_digests(&full_130);
        assert_eq!(state.last_observed_user_count, 130);
        assert_eq!(state.last_observed_user_tail.len(), MAX_OBSERVED_USER_TAIL);

        // Replaying the first 129 of 130 prompts must NOT look new and must NOT regress baseline.
        let first_129 = &full_130[..129];
        assert!(
            !state.has_new_user_prompt_occurrence(first_129),
            "prefix rewind of 129 of 130 prompts must be rejected as historical replay"
        );
        state.record_observed_user_digests(first_129);
        assert_eq!(
            state.last_observed_user_count, 130,
            "unproven rewind must never lower last_observed_user_count"
        );

        // Replaying only the first 2 prompts (<= tail_offset) is also an unproven rewind.
        assert!(!state.has_new_user_prompt_occurrence(&full_130[..2]));
        state.record_observed_user_digests(&full_130[..2]);
        assert_eq!(state.last_observed_user_count, 130);

        // Repeated replay of all 130 prompts is still rejected; a 131st prompt is accepted.
        assert!(!state.has_new_user_prompt_occurrence(&full_130));
        let mut with_131 = full_130.clone();
        with_131.push(prompt_text_sha256("brand new prompt 130"));
        assert!(state.has_new_user_prompt_occurrence(&with_131));
        state.record_observed_user_digests(&with_131);
        assert_eq!(state.last_observed_user_count, 131);
    }
}
