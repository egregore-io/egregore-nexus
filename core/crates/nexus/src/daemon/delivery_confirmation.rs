//! Unified Nexus delivery confirmation module (`T-1786`).
//!
//! Single authoritative delivery-confirmation rule shared across every harness
//! (`claude`, `codex`, `antigravity`/`agy`, `opencode`, `hermes`, `pi`; headed and headless):
//! 1. If the session is routed through `nexus-proxy` -> proxy `input_seen` confirms delivery.
//!    (Headed sessions may also confirm from their own transcript JSON when observed directly.)
//! 2. If the session is NOT routed through the proxy (direct, e.g. legacy Codex) -> the
//!    harness's own transcript JSON confirms delivery, headed or headless.
//!
//! Nexus owns delivery confirmation using only its own signals (proxy + harness transcript JSON)
//! and emits one canonical `DeliveryStatus` state plus the message's `nativePosition`
//! (`index` and/or `tsMs`). Nexus never reads PACT; Lens owns PACT display ordering.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId, WsEvent};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::daemon::WsSink;

/// Maximum tracked session entries before oldest-flush eviction (bounded memory).
const MAX_TRACKED_SESSIONS: usize = 1024;
/// Maximum confirmed `(session_id, client_message_id)` dedupe keys retained.
const MAX_CONFIRMED_DEDUPE: usize = 2048;
/// Maximum tail bytes read from a single transcript JSON/JSONL file per probe.
const MAX_TRANSCRIPT_TAIL_BYTES: u64 = 8 * 1024 * 1024;
/// Fixed streaming buffer size for exact incremental transcript line counting.
const LINE_COUNT_CHUNK_BYTES: usize = 64 * 1024;
/// Polling cadence for direct/no-proxy transcript confirmation watch.
const TRANSCRIPT_WATCH_POLL: Duration = Duration::from_millis(100);
/// Upper bound on how long a transcript watch polls for one delivered message.
const TRANSCRIPT_WATCH_TIMEOUT: Duration = Duration::from_secs(60);
/// Grace window after sighting a delivered message in a headless proxy-routed session's
/// transcript before falling back to transcript confirmation, so proxy `input_seen` stays
/// the primary fast signal when it fires.
const HEADLESS_PROXY_FALLBACK_DELAY: Duration = Duration::from_secs(5);
/// Allowed timestamp skew (ms) between daemon submit time and harness ISO timestamp.
const TRANSCRIPT_TS_SKEW_MS: i64 = 5_000;

/// Confirmation authority selected by the unified Nexus delivery-confirmation rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryConfirmationSource {
    Proxy,
    Transcript,
}

impl DeliveryConfirmationSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proxy => "proxy",
            Self::Transcript => "transcript",
        }
    }

    pub const fn event_kind(self) -> &'static str {
        match self {
            Self::Proxy => "input_seen",
            Self::Transcript => "transcript_seen",
        }
    }
}

/// Native position of a delivered message inside the harness/runtime stream (never PACT).
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NativeDeliveryPosition {
    /// Monotonic 0-based index/ordinal in the harness's own transcript JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<u64>,
    /// Epoch milliseconds when the proxy or harness transcript recorded the message.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<i64>,
}

/// Input signals evaluated by [`decide_delivery_confirmation`].
#[derive(Clone, Debug)]
pub struct DeliveryConfirmationInput<'a> {
    pub harness: &'a str,
    pub session_id: &'a str,
    pub agent_id: Option<&'a str>,
    pub client_message_id: Option<&'a str>,
    pub provider: Option<&'a str>,
    /// True when this session's model traffic is routed through `nexus-proxy`.
    pub proxy_routed: bool,
    /// True when this session is a headed PTY/app-server session (can also confirm via transcript JSON).
    pub headed: bool,
    /// Proxy sighting (`input_seen`) with its native timestamp/position.
    pub proxy_input_seen: Option<NativeDeliveryPosition>,
    /// Harness transcript JSON sighting with its native index/timestamp.
    pub transcript_seen: Option<NativeDeliveryPosition>,
}

/// Canonical confirmation decision produced by [`decide_delivery_confirmation`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryConfirmation {
    pub confirmed_by: DeliveryConfirmationSource,
    pub native_position: NativeDeliveryPosition,
}

/// Single authoritative Nexus delivery-confirmation function shared by every harness
/// (`claude`, `codex`, `antigravity`/`agy`, `opencode`, `hermes`, `pi`; headed and headless).
///
/// Priority chain:
/// 1. If the session is routed through the proxy -> proxy confirms delivery.
///    Headed sessions may also confirm through their transcript JSON.
/// 2. If there is no proxy (direct, e.g. legacy Codex) -> the harness's own transcript JSON
///    confirms delivery, headed or headless.
pub fn decide_delivery_confirmation(
    input: &DeliveryConfirmationInput<'_>,
) -> Option<DeliveryConfirmation> {
    if input.proxy_routed {
        if let Some(pos) = input.proxy_input_seen.clone() {
            return Some(DeliveryConfirmation {
                confirmed_by: DeliveryConfirmationSource::Proxy,
                native_position: pos,
            });
        }
        if input.headed {
            if let Some(pos) = input.transcript_seen.clone() {
                return Some(DeliveryConfirmation {
                    confirmed_by: DeliveryConfirmationSource::Transcript,
                    native_position: pos,
                });
            }
        }
        return None;
    }
    input.transcript_seen.clone().map(|pos| DeliveryConfirmation {
        confirmed_by: DeliveryConfirmationSource::Transcript,
        native_position: pos,
    })
}

/// Canonical normalized order key produced by the harness ordering provider hierarchy (`T-1803`).
/// Lens's single ordering module consumes ONLY this normalized key and never branches on harness.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedOrderKey {
    pub source: DeliveryConfirmationSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<i64>,
}

/// Parsed user row extracted by a [`HarnessOrderProvider`] from a harness transcript JSON/JSONL row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedTranscriptUserRow {
    pub text: String,
    pub explicit_index: Option<u64>,
    pub ts_ms: Option<i64>,
}

/// Shared base ordering provider hierarchy (`T-1803`):
/// - Base default implements the priority chain (proxy if installed & routed -> transcript -> arrival),
///   generic `<nexus_home>/<harness>-sessions/<sid>/transcript.jsonl` lookup, and standard `role == "user"` parsing.
/// - Each harness overrides ONLY what differs (transcript location, row schema, or proxy-route probe).
/// - Harnesses with no override (`opencode`, `hermes`, `pi`, or unknown) inherit the base unchanged.
pub trait HarnessOrderProvider: Send + Sync {
    fn harness_name(&self) -> &'static str;

    fn matches_user_row(&self, observed: &str, submitted: &str) -> bool {
        matches_delivered_user_text(observed, submitted)
    }

    fn resolve_order_key(
        &self,
        input: &DeliveryConfirmationInput<'_>,
    ) -> Option<DeliveryConfirmation> {
        decide_delivery_confirmation(input)
    }

    fn infer_proxy_routed_from_disk(
        &self,
        _nexus_home: &str,
        _session_id: &str,
        _harness_session_id: Option<&str>,
    ) -> bool {
        false
    }

    fn resolve_transcript_path(
        &self,
        nexus_home: &str,
        harness: &str,
        session_id: &str,
        _harness_session_id: Option<&str>,
    ) -> Option<PathBuf> {
        let h = harness.trim().to_ascii_lowercase();
        if h.is_empty() {
            return None;
        }
        for rel in [
            format!("{h}-sessions/{session_id}/transcript.jsonl"),
            format!("{h}-sessions/{session_id}/bridge/transcript.jsonl"),
            format!("{h}-sessions/{session_id}/session.jsonl"),
            format!("{h}-sessions/{session_id}/transcript.json"),
        ] {
            let candidate = Path::new(nexus_home).join(rel);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
        None
    }

    fn parse_transcript_user_row(&self, v: &Value) -> Option<ParsedTranscriptUserRow> {
        let role = v
            .get("role")
            .or_else(|| v.get("type"))
            .or_else(|| v.get("author"))
            .or_else(|| v.get("message").and_then(|m| m.get("role")))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !role.eq_ignore_ascii_case("user") && !role.eq_ignore_ascii_case("operator") {
            return None;
        }
        let text = v
            .get("content")
            .or_else(|| v.get("text"))
            .or_else(|| {
                v.get("message")
                    .and_then(|m| m.get("content").or_else(|| m.get("text")))
            })
            .or_else(|| v.get("parts"))
            .map(extract_content_text)
            .unwrap_or_default();
        let explicit_index = v
            .get("index")
            .or_else(|| v.get("ordinal"))
            .or_else(|| v.get("seq"))
            .and_then(Value::as_u64);
        let ts_ms = parse_timestamp_ms(
            v.get("timestamp")
                .or_else(|| v.get("ts"))
                .or_else(|| v.get("createdAt"))
                .or_else(|| v.get("created_at")),
        );
        Some(ParsedTranscriptUserRow {
            text,
            explicit_index,
            ts_ms,
        })
    }
}

struct BaseOrderProvider;
impl HarnessOrderProvider for BaseOrderProvider {
    fn harness_name(&self) -> &'static str {
        "base"
    }
}

struct ClaudeOrderProvider;
impl HarnessOrderProvider for ClaudeOrderProvider {
    fn harness_name(&self) -> &'static str {
        "claude"
    }

    fn matches_user_row(&self, observed: &str, submitted: &str) -> bool {
        use nexus_harness_claude::native::receipt::{classify_submitted_prompt, PromptReceipt};
        matches_delivered_user_text(observed, submitted)
            || matches!(
                classify_submitted_prompt(submitted, observed),
                PromptReceipt::Exact | PromptReceipt::Normalized
            )
    }

    fn resolve_transcript_path(
        &self,
        nexus_home: &str,
        _harness: &str,
        session_id: &str,
        harness_session_id: Option<&str>,
    ) -> Option<PathBuf> {
        let hook_log = Path::new(nexus_home)
            .join("claude-sessions")
            .join(session_id)
            .join("bridge")
            .join("hooks.jsonl");
        if let Some(p) = extract_transcript_path_from_hook_log(&hook_log) {
            if p.is_file() {
                return Some(p);
            }
        }
        let home_dir = nexus_common::user_home_dir();
        if let (Some(home), Some(tid)) = (
            home_dir.as_ref(),
            harness_session_id.filter(|s| !s.trim().is_empty()),
        ) {
            let projects_root = home.join(".claude").join("projects");
            if let Ok(entries) = std::fs::read_dir(&projects_root) {
                for entry in entries.flatten() {
                    let candidate = entry.path().join(format!("{tid}.jsonl"));
                    if candidate.is_file() {
                        return Some(candidate);
                    }
                }
            }
        }
        None
    }

    fn parse_transcript_user_row(&self, v: &Value) -> Option<ParsedTranscriptUserRow> {
        // Mid-turn prompts can be consumed as queued_command attachments without a user row.
        if v.get("type")?.as_str()? == "attachment" && v.get("isMeta") != Some(&Value::Bool(true)) {
            let input = nexus_harness_claude::native::transcript::transcript_user_input(v)?;
            return Some(ParsedTranscriptUserRow {
                text: input.text,
                explicit_index: None,
                ts_ms: parse_timestamp_ms(v.get("timestamp")),
            });
        }
        if v.get("type").and_then(Value::as_str) != Some("user")
            || v.get("isSidechain").and_then(Value::as_bool) == Some(true)
            || v.get("isMeta").and_then(Value::as_bool) == Some(true)
        {
            return None;
        }
        let text = v
            .get("message")
            .and_then(|m| m.get("content"))
            .map(extract_content_text)
            .unwrap_or_default();
        let ts_ms = parse_timestamp_ms(v.get("timestamp"));
        Some(ParsedTranscriptUserRow {
            text,
            explicit_index: None,
            ts_ms,
        })
    }
}

struct CodexOrderProvider;
impl HarnessOrderProvider for CodexOrderProvider {
    fn harness_name(&self) -> &'static str {
        "codex"
    }

    fn infer_proxy_routed_from_disk(
        &self,
        nexus_home: &str,
        session_id: &str,
        harness_session_id: Option<&str>,
    ) -> bool {
        if let Some(path) =
            self.resolve_transcript_path(nexus_home, "codex", session_id, harness_session_id)
        {
            if let Some(provider) =
                nexus_harness_codex::rollout_trim::rollout_session_meta_model_provider(&path)
            {
                return provider == "nexus_proxy";
            }
        }
        false
    }

    fn resolve_transcript_path(
        &self,
        nexus_home: &str,
        _harness: &str,
        session_id: &str,
        harness_session_id: Option<&str>,
    ) -> Option<PathBuf> {
        let home_dir = nexus_common::user_home_dir();
        let mut homes = Vec::new();
        let session_codex_home = Path::new(nexus_home)
            .join("codex-sessions")
            .join(session_id)
            .join("codex-home");
        if session_codex_home.is_dir() {
            homes.push(session_codex_home);
        }
        if let Some(env_home) = std::env::var_os("CODEX_HOME") {
            let p = PathBuf::from(env_home);
            if p.is_dir() {
                homes.push(p);
            }
        }
        if let Some(home) = home_dir.as_ref() {
            let default_codex = home.join(".codex");
            if default_codex.is_dir() {
                homes.push(default_codex);
            }
        }
        if let Some(tid) = harness_session_id.filter(|s| !s.trim().is_empty()) {
            for root in &homes {
                if let Some(p) =
                    nexus_harness_codex::rollout_trim::find_codex_rollout_path(root, tid)
                {
                    return Some(p);
                }
            }
        }
        let isolated_sessions = Path::new(nexus_home)
            .join("codex-sessions")
            .join(session_id)
            .join("codex-home")
            .join("sessions");
        newest_jsonl_under(&isolated_sessions, 4)
    }

    fn parse_transcript_user_row(&self, v: &Value) -> Option<ParsedTranscriptUserRow> {
        let row_type = v.get("type").and_then(Value::as_str).unwrap_or("");
        let explicit_index = v.get("ordinal").and_then(Value::as_u64);
        let ts_ms = parse_timestamp_ms(v.get("timestamp"));
        if row_type == "response_item" {
            let payload = v.get("payload")?;
            if payload.get("type").and_then(Value::as_str) != Some("message")
                || payload.get("role").and_then(Value::as_str) != Some("user")
            {
                return None;
            }
            let text = payload
                .get("content")
                .map(extract_content_text)
                .unwrap_or_default();
            Some(ParsedTranscriptUserRow {
                text,
                explicit_index,
                ts_ms,
            })
        } else if row_type == "event_msg" {
            let payload = v.get("payload")?;
            if payload.get("type").and_then(Value::as_str) != Some("user_message") {
                return None;
            }
            let text = payload
                .get("message")
                .or_else(|| payload.get("text"))
                .map(extract_content_text)
                .unwrap_or_default();
            Some(ParsedTranscriptUserRow {
                text,
                explicit_index,
                ts_ms,
            })
        } else {
            None
        }
    }
}

struct AntigravityOrderProvider;
impl HarnessOrderProvider for AntigravityOrderProvider {
    fn harness_name(&self) -> &'static str {
        "antigravity"
    }

    fn resolve_transcript_path(
        &self,
        nexus_home: &str,
        _harness: &str,
        session_id: &str,
        harness_session_id: Option<&str>,
    ) -> Option<PathBuf> {
        let bridge_transcript = Path::new(nexus_home)
            .join("antigravity-sessions")
            .join(session_id)
            .join("bridge")
            .join("transcript_full.jsonl");
        if bridge_transcript.is_file() {
            return Some(bridge_transcript);
        }
        let home_dir = nexus_common::user_home_dir();
        if let (Some(home), Some(tid)) = (
            home_dir.as_ref(),
            harness_session_id.filter(|s| !s.trim().is_empty()),
        ) {
            for sub in [".gemini/antigravity-cli/brain", ".gemini/antigravity/brain"] {
                let candidate = home.join(sub).join(tid).join("transcript_full.jsonl");
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
        None
    }

    fn parse_transcript_user_row(&self, v: &Value) -> Option<ParsedTranscriptUserRow> {
        let row_type = v
            .get("type")
            .or_else(|| v.get("event"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let role = v.get("role").and_then(Value::as_str).unwrap_or("");
        let is_user_row = row_type.eq_ignore_ascii_case("USER_INPUT")
            || row_type.eq_ignore_ascii_case("user_input")
            || role.eq_ignore_ascii_case("user");
        if !is_user_row {
            return None;
        }
        let text = v
            .get("userInput")
            .and_then(|u| u.get("items").or(Some(u)))
            .or_else(|| v.get("text"))
            .or_else(|| v.get("content"))
            .or_else(|| v.get("message").and_then(|m| m.get("content")))
            .map(extract_content_text)
            .unwrap_or_default();
        let explicit_index = v
            .get("stepIndex")
            .or_else(|| v.get("step_index"))
            .or_else(|| v.get("ordinal"))
            .and_then(Value::as_u64);
        let ts_ms = parse_timestamp_ms(
            v.get("timestamp")
                .or_else(|| v.get("ts"))
                .or_else(|| v.get("createdAt"))
                .or_else(|| v.get("created_at")),
        );
        Some(ParsedTranscriptUserRow {
            text,
            explicit_index,
            ts_ms,
        })
    }
}

struct OpenCodeOrderProvider;
impl HarnessOrderProvider for OpenCodeOrderProvider {
    fn harness_name(&self) -> &'static str {
        "opencode"
    }
}

struct HermesOrderProvider;
impl HarnessOrderProvider for HermesOrderProvider {
    fn harness_name(&self) -> &'static str {
        "hermes"
    }
}

struct PiOrderProvider;
impl HarnessOrderProvider for PiOrderProvider {
    fn harness_name(&self) -> &'static str {
        "pi"
    }
}

static BASE_ORDER_PROVIDER: BaseOrderProvider = BaseOrderProvider;
static CLAUDE_ORDER_PROVIDER: ClaudeOrderProvider = ClaudeOrderProvider;
static CODEX_ORDER_PROVIDER: CodexOrderProvider = CodexOrderProvider;
static ANTIGRAVITY_ORDER_PROVIDER: AntigravityOrderProvider = AntigravityOrderProvider;
static OPENCODE_ORDER_PROVIDER: OpenCodeOrderProvider = OpenCodeOrderProvider;
static HERMES_ORDER_PROVIDER: HermesOrderProvider = HermesOrderProvider;
static PI_ORDER_PROVIDER: PiOrderProvider = PiOrderProvider;

/// Look up the [`HarnessOrderProvider`] for `harness`. Unknown harnesses inherit the shared base.
pub fn harness_order_provider(harness: &str) -> &'static dyn HarnessOrderProvider {
    match harness.trim().to_ascii_lowercase().as_str() {
        "claude" => &CLAUDE_ORDER_PROVIDER,
        "codex" => &CODEX_ORDER_PROVIDER,
        "antigravity" | "agy" => &ANTIGRAVITY_ORDER_PROVIDER,
        "opencode" => &OPENCODE_ORDER_PROVIDER,
        "hermes" => &HERMES_ORDER_PROVIDER,
        "pi" => &PI_ORDER_PROVIDER,
        _ => &BASE_ORDER_PROVIDER,
    }
}

/// Build the canonical `WsEvent::AgentUpdate { kind: DeliveryStatus }` JSON payload for a
/// confirmed delivery. Preserves wire-compatible `state: "sent"` alongside explicit
/// `confirmed: true`, `confirmedBy: "proxy" | "transcript"`, `proxyRouted`, `nativePosition`,
/// and normalized `orderKey` (T-1786 / T-1803).
pub fn build_delivery_status_payload(
    input: &DeliveryConfirmationInput<'_>,
    decision: &DeliveryConfirmation,
) -> Value {
    let ts = decision
        .native_position
        .ts_ms
        .unwrap_or_else(nexus_common::now);
    let mut native_pos = serde_json::Map::new();
    if let Some(idx) = decision.native_position.index {
        native_pos.insert("index".into(), json!(idx));
    }
    native_pos.insert("tsMs".into(), json!(ts));

    let order_key = NormalizedOrderKey {
        source: decision.confirmed_by,
        index: decision.native_position.index,
        ts_ms: Some(ts),
    };

    let mut data = json!({
        "kind": decision.confirmed_by.event_kind(),
        "tier": decision.confirmed_by.as_str(),
        "state": "sent",
        "confirmed": true,
        "confirmedBy": decision.confirmed_by.as_str(),
        "proxyRouted": input.proxy_routed,
        "nativePosition": Value::Object(native_pos),
        "orderKey": order_key,
        "sessionId": input.session_id,
        "ts": ts,
    });
    if let Some(map) = data.as_object_mut() {
        if let Some(aid) = input.agent_id.filter(|s| !s.is_empty()) {
            map.insert("agentId".into(), json!(aid));
        }
        if let Some(cid) = input.client_message_id.filter(|s| !s.is_empty()) {
            map.insert("clientMessageId".into(), json!(cid));
        }
        if let Some(provider) = input.provider.filter(|s| !s.is_empty()) {
            map.insert("provider".into(), json!(provider));
        }
    }
    data
}

/// Pre-submit transcript file baseline captured strictly before a prompt or steer is written,
/// so the watcher only examines newly appended bytes/lines and never false-matches prior turns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TranscriptBaseline {
    pub path: PathBuf,
    pub len: u64,
    pub modified: Option<std::time::SystemTime>,
    pub line_count: u64,
}

#[derive(Default)]
struct SessionProxySequenceState {
    last_raw_index: Option<u64>,
    last_inferred_at: Option<i64>,
    high_water_index: Option<u64>,
    compacted_offset: u64,
    assigned_by_client_id: HashMap<String, NativeDeliveryPosition>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TranscriptLineCountCacheEntry {
    identity: Option<(u64, u64)>,
    head_sample: Vec<u8>,
    byte_offset: u64,
    line_count: u64,
}

mod correlation;
mod typed;
pub(crate) use typed::{SharedTracker, TypedInputs};
pub(crate) use correlation::Correlation;

const MAX_RECENT_PROMPT_REFS_PER_SESSION: usize = 32;

/// Compact correlation entry associating a Nexus-delivered prompt's normalized SHA-256
/// digest with its canonical `clientMessageId` (`cmsg_...`, `bus:...`, etc.), forwarded to
/// the direct proxy recorder without buffering request bodies or leaking prompt text.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveredPromptRef {
    pub client_message_id: String,
    pub text_sha256: String,
}

/// Shared daemon-owned tracker for per-session proxy routing, compaction-safe proxy position
/// assignment, explicit transcript path hints, confirmation deduplication, and bounded
/// direct-session transcript confirmation watches.
/// RAII guard for a `recent_prompts` entry during prompt/steer admission.
/// Ordinary sends stay private until commit. A fenced initial prompt is already
/// visible during transport, so commit only disarms its rollback.
pub struct DeliveredPromptGuard {
    tracker: Arc<DeliveryConfirmationTracker>,
    session_id: String,
    client_message_id: String,
    unpublished_text: Option<String>,
    committed: bool,
}

impl DeliveredPromptGuard {
    pub fn commit(mut self) {
        self.committed = true;
        if let Some(text) = &self.unpublished_text {
            self.tracker
                .note_delivered_prompt(&self.session_id, &self.client_message_id, text);
        }
    }
}

impl Drop for DeliveredPromptGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.tracker
                .forget_delivered_prompt(&self.session_id, &self.client_message_id);
        }
    }
}

#[derive(Default)]
pub struct DeliveryConfirmationTracker {
    proxy_routed: Mutex<HashMap<String, bool>>,
    transcript_paths: Mutex<HashMap<String, PathBuf>>,
    confirmed_keys: Mutex<HashMap<String, DeliveryConfirmationSource>>,
    typed: Mutex<std::collections::VecDeque<typed::TypedInput>>,
    typed_serial: std::sync::atomic::AtomicU64,
    sightings: Mutex<HashMap<String, typed::Sighting>>,
    pact_recorded_keys: Mutex<HashSet<String>>,
    accepting: Mutex<HashMap<String, tokio::sync::watch::Receiver<()>>>,
    dispatches: Mutex<std::collections::VecDeque<correlation::Dispatch>>,
    recent_prompts: Mutex<HashMap<String, std::collections::VecDeque<DeliveredPromptRef>>>,
    proxy_positions: Mutex<HashMap<String, SessionProxySequenceState>>,
    transcript_line_counts: Mutex<HashMap<PathBuf, TranscriptLineCountCacheEntry>>,
}

impl DeliveryConfirmationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_session_proxy_routed(&self, session_id: &str, routed: bool) {
        if let Ok(mut map) = self.proxy_routed.lock() {
            if map.len() >= MAX_TRACKED_SESSIONS && !map.contains_key(session_id) {
                map.clear();
            }
            map.insert(session_id.to_string(), routed);
        }
    }

    pub fn is_session_proxy_routed(&self, session_id: &str) -> Option<bool> {
        self.proxy_routed
            .lock()
            .ok()
            .and_then(|map| map.get(session_id).copied())
    }

    pub fn set_session_transcript_path(&self, session_id: &str, path: PathBuf) {
        if let Ok(mut map) = self.transcript_paths.lock() {
            if map.len() >= MAX_TRACKED_SESSIONS && !map.contains_key(session_id) {
                map.clear();
            }
            map.insert(session_id.to_string(), path);
        }
    }

    pub fn session_transcript_path(&self, session_id: &str) -> Option<PathBuf> {
        self.transcript_paths
            .lock()
            .ok()
            .and_then(|map| map.get(session_id).cloned())
    }

    /// Record a Nexus-admitted prompt's normalized SHA-256 and `clientMessageId` for
    /// body-free proxy-recorder correlation (`promptRefs` in `ProxyRequestDecision`).
    pub fn note_delivered_prompt(&self, session_id: &str, client_message_id: &str, text: &str) {
        let sid = session_id.trim();
        let cid = client_message_id.trim();
        if sid.is_empty() || cid.is_empty() {
            return;
        }
        let Some(digest) = correlation::fingerprint(text) else {
            return;
        };
        let Ok(mut sessions) = self.recent_prompts.lock() else {
            return;
        };
        if sessions.len() >= MAX_TRACKED_SESSIONS && !sessions.contains_key(sid) {
            sessions.clear();
        }
        let ring = sessions.entry(sid.to_string()).or_default();
        ring.retain(|entry| entry.client_message_id != cid);
        while ring.len() >= MAX_RECENT_PROMPT_REFS_PER_SESSION {
            ring.pop_front();
        }
        ring.push_back(DeliveredPromptRef {
            client_message_id: cid.to_string(),
            text_sha256: digest,
        });
    }

    /// Remove a previously noted prompt ref (for example when prompt/steer dispatch is rejected
    /// before acceptance) so a rejected send can never poison subsequent same-text attribution.
    pub fn forget_delivered_prompt(&self, session_id: &str, client_message_id: &str) {
        let sid = session_id.trim();
        let cid = client_message_id.trim();
        if sid.is_empty() || cid.is_empty() {
            return;
        }
        if let Ok(mut sessions) = self.recent_prompts.lock() {
            if let Some(ring) = sessions.get_mut(sid) {
                ring.retain(|entry| entry.client_message_id != cid);
                if ring.is_empty() {
                    sessions.remove(sid);
                }
            }
        }
    }

    /// Arm a private prompt ref for an in-flight dispatch; publishes into `recent_prompts` only
    /// when [`DeliveredPromptGuard::commit`] is called after admission succeeds.
    pub fn arm_delivered_prompt(
        self: &Arc<Self>,
        session_id: &str,
        client_message_id: &str,
        text: &str,
    ) -> DeliveredPromptGuard {
        DeliveredPromptGuard {
            tracker: Arc::clone(self),
            session_id: session_id.to_string(),
            client_message_id: client_message_id.to_string(),
            unpublished_text: Some(text.to_string()),
            committed: false,
        }
    }

    /// The proxy can request the launch reference on the first poll of the send.
    /// Publish once under the fresh launch lease, including across adapter fallback.
    pub(crate) fn announce_initial_prompt(
        self: &Arc<Self>,
        session_id: &str,
        client_message_id: &str,
        text: &str,
    ) -> DeliveredPromptGuard {
        self.note_delivered_prompt(session_id, client_message_id, text);
        DeliveredPromptGuard {
            tracker: Arc::clone(self),
            session_id: session_id.to_string(),
            client_message_id: client_message_id.to_string(),
            unpublished_text: None,
            committed: false,
        }
    }

    /// Return recent Nexus-admitted prompt correlation refs (newest last) for `session_id`.
    pub fn recent_prompt_refs(&self, session_id: &str) -> Vec<DeliveredPromptRef> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Vec::new();
        }
        self.recent_prompts
            .lock()
            .ok()
            .and_then(|sessions| sessions.get(sid).map(|ring| ring.iter().cloned().collect()))
            .unwrap_or_default()
    }

    /// Normalize and lock in a proxy-observed position for `(session_id, client_message_id)`
    /// (T-1803):
    /// - Preserves any earlier assigned position for the same `client_message_id` (immutable).
    /// - Keeps indices strictly monotonic across compaction request shrinkage.
    /// - Synthesizes a monotonic per-session proxy index when an older proxy omits `index`.
    pub fn assign_proxy_position(
        &self,
        session_id: &str,
        client_message_id: Option<&str>,
        observed: Option<NativeDeliveryPosition>,
        ts_ms: i64,
    ) -> NativeDeliveryPosition {
        let observed_ts = observed.as_ref().and_then(|p| p.ts_ms).unwrap_or(ts_ms);
        let observed_index = observed.as_ref().and_then(|p| p.index);
        let cid = client_message_id.map(str::trim).filter(|s| !s.is_empty());

        let Ok(mut sessions) = self.proxy_positions.lock() else {
            return NativeDeliveryPosition {
                index: observed_index,
                ts_ms: Some(observed_ts),
            };
        };
        if sessions.len() >= MAX_TRACKED_SESSIONS && !sessions.contains_key(session_id) {
            sessions.clear();
        }
        let state = sessions.entry(session_id.to_string()).or_default();
        if let Some(id) = cid {
            if let Some(existing) = state.assigned_by_client_id.get(id) {
                return existing.clone();
            }
        }
        let assigned_index = match observed_index {
            Some(raw) => {
                let next = match (state.last_raw_index, state.high_water_index) {
                    (None, None) => raw,
                    (None, Some(hw)) => raw.max(hw + 1),
                    (Some(prev_raw), Some(hw)) if raw < prev_raw => {
                        state.compacted_offset = (hw + 1).saturating_sub(raw);
                        state.compacted_offset.saturating_add(raw)
                    }
                    (Some(prev_raw), Some(hw)) if raw == prev_raw => {
                        if cid.is_some() {
                            // Brand-new distinct client_message_id at the same raw index
                            // (e.g. previous_response_id single-turn input or consecutive
                            // compacted turns): advance monotonically so distinct turns
                            // never collide on the same proxy index.
                            state.compacted_offset = (hw + 1).saturating_sub(raw);
                            hw + 1
                        } else {
                            hw.max(state.compacted_offset.saturating_add(raw))
                        }
                    }
                    (Some(_), Some(hw)) => (hw + 1).max(state.compacted_offset.saturating_add(raw)),
                    (Some(_), None) => raw,
                };
                state.last_raw_index = Some(raw);
                state.high_water_index = Some(state.high_water_index.map_or(next, |hw| hw.max(next)));
                next
            }
            None => {
                let next = state.high_water_index.map_or(0, |hw| hw + 1);
                state.high_water_index = Some(next);
                next
            }
        };
        let pos = NativeDeliveryPosition {
            index: Some(assigned_index),
            ts_ms: Some(observed_ts),
        };
        if let Some(id) = cid {
            if state.assigned_by_client_id.len() >= MAX_CONFIRMED_DEDUPE {
                state.assigned_by_client_id.clear();
            }
            state.assigned_by_client_id.insert(id.to_string(), pos.clone());
        }
        pos
    }

    /// Capture the current transcript file's `(path, len, mtime, line_count)` strictly BEFORE
    /// writing a prompt or steer so the watcher only inspects newly appended bytes (T-1786).
    ///
    /// Uses an incremental per-path newline cache so transcripts of any size (including files
    /// >256 KB or >8 MB) always report exact, strictly monotonic 0-based line indices without
    /// rescanning unchanged prefixes.
    pub fn capture_transcript_baseline(
        &self,
        nexus_home: &str,
        harness: &str,
        session_id: &str,
        harness_session_id: Option<&str>,
    ) -> Option<TranscriptBaseline> {
        let path = self.session_transcript_path(session_id).or_else(|| {
            resolve_transcript_path_for_session(nexus_home, harness, session_id, harness_session_id)
        })?;
        self.snapshot_transcript_baseline_cached(&path)
    }

    fn snapshot_transcript_baseline_cached(&self, path: &Path) -> Option<TranscriptBaseline> {
        let meta = std::fs::symlink_metadata(path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return None;
        }
        let len = meta.len();
        let modified = meta.modified().ok();
        let identity = transcript_file_identity(&meta);
        let cached = self
            .transcript_line_counts
            .lock()
            .ok()
            .and_then(|map| map.get(path).cloned());

        let (line_count, head_sample) = if len == 0 {
            (0, Vec::new())
        } else {
            let mut file = File::open(path).ok()?;
            let head_sample = if identity.is_none() {
                read_head_sample(&mut file, len)?
            } else {
                Vec::new()
            };
            let cache_hit = cached.as_ref().filter(|entry| {
                entry.byte_offset <= len
                    && match (entry.identity, identity) {
                        (Some(a), Some(b)) => a == b,
                        (None, None) => !entry.head_sample.is_empty() && entry.head_sample == head_sample,
                        _ => false,
                    }
            });
            let count = if let Some(entry) = cache_hit {
                if entry.byte_offset == len {
                    entry.line_count
                } else {
                    let delta = count_newlines_in_file_range(&mut file, entry.byte_offset, len)?;
                    entry.line_count.saturating_add(delta)
                }
            } else {
                count_newlines_in_file_range(&mut file, 0, len)?
            };
            (count, head_sample)
        };

        if let Ok(mut map) = self.transcript_line_counts.lock() {
            if map.len() >= MAX_TRACKED_SESSIONS && !map.contains_key(path) {
                map.clear();
            }
            map.insert(
                path.to_path_buf(),
                TranscriptLineCountCacheEntry {
                    identity,
                    head_sample,
                    byte_offset: len,
                    line_count,
                },
            );
        }

        Some(TranscriptBaseline {
            path: path.to_path_buf(),
            len,
            modified,
            line_count,
        })
    }

    /// Record a confirmation dedupe key `(session_id, client_message_id)`. Returns `false` if
    /// already confirmed (except when `client_message_id` is absent, which is never suppressed).
    fn mark_confirmed_once(
        &self,
        session_id: &str,
        client_message_id: Option<&str>,
        source: DeliveryConfirmationSource,
    ) -> bool {
        let Some(cid) = client_message_id.filter(|s| !s.is_empty()) else {
            return true;
        };
        let key = format!("{session_id}\0{cid}");
        if let Ok(mut set) = self.confirmed_keys.lock() {
            if set.contains_key(&key) {
                return false;
            }
            if set.len() >= MAX_CONFIRMED_DEDUPE {
                set.clear();
            }
            set.insert(key, source);
        }
        true
    }

    /// Record that `pact_recorded` (in_context) was observed for `(session_id, client_message_id)`
    /// without interfering with `DeliveryStatus` emission dedupe on `confirmed_keys`.
    pub(crate) fn mark_pact_recorded(&self, session_id: &str, client_message_id: Option<&str>) {
        let Some(cid) = client_message_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return;
        };
        let key = format!("{session_id}\0{cid}");
        if let Ok(mut set) = self.pact_recorded_keys.lock() {
            if set.len() >= MAX_CONFIRMED_DEDUPE {
                set.clear();
            }
            set.insert(key);
        }
    }

    /// True if `(session_id, client_message_id)` has already been confirmed delivered (via proxy
    /// `input_seen` or native transcript) or recorded in PACT (`in_context`).
    pub(crate) fn is_delivery_confirmed_or_in_context(
        &self,
        session_id: &str,
        client_message_id: &str,
    ) -> bool {
        let cid = client_message_id.trim();
        if cid.is_empty() {
            return false;
        }
        self.was_confirmed(session_id, cid) || self.was_recorded(session_id, cid)
    }

    /// The recording holds this message.
    fn was_recorded(&self, session_id: &str, id: &str) -> bool {
        self.pact_recorded_keys
            .lock()
            .is_ok_and(|set| set.contains(&format!("{session_id}\0{id}")))
    }

    fn confirmed_source(&self, session_id: &str, id: &str) -> Option<DeliveryConfirmationSource> {
        self.confirmed_keys
            .lock()
            .ok()?
            .get(&format!("{session_id}\0{id}"))
            .copied()
    }

    /// Evaluate the single shared confirmation rule and emit the canonical `DeliveryStatus`
    /// update onto `ws` if confirmed. Returns the decision when emitted.
    pub async fn confirm_and_emit(
        &self,
        ws: &WsSink,
        input: &DeliveryConfirmationInput<'_>,
    ) -> Option<DeliveryConfirmation> {
        self.confirm_with_trace(ws, input, None).await
    }

    pub(crate) async fn confirm_with_trace(
        &self,
        ws: &WsSink,
        input: &DeliveryConfirmationInput<'_>,
        trace: Option<&str>,
    ) -> Option<DeliveryConfirmation> {
        let provider = harness_order_provider(input.harness);
        let decision = provider.resolve_order_key(input)?;
        self.emit_confirmed_with_trace(ws, input, decision, trace)
            .await
    }

    async fn emit_confirmed_with_trace(
        &self,
        ws: &WsSink,
        input: &DeliveryConfirmationInput<'_>,
        decision: DeliveryConfirmation,
        trace: Option<&str>,
    ) -> Option<DeliveryConfirmation> {
        if !self.mark_confirmed_once(
            input.session_id,
            input.client_message_id,
            decision.confirmed_by,
        ) {
            return Some(decision);
        }
        let mut trace_id = trace.filter(|id| !id.is_empty()).map(str::to_owned);
        if let Some(id) = input.client_message_id {
            let dispatched = {
                let mut queue = self.dispatches.lock().unwrap_or_else(|e| e.into_inner());
                queue
                    .iter()
                    .position(|d| d.session == input.session_id && d.id == id)
                    .and_then(|pos| queue.remove(pos))
            };
            if let Some(dispatched) = dispatched {
                trace_id.get_or_insert_with(|| dispatched.command.clone());
                dispatched.settle().await;
            }
        }
        let trace_id = trace_id.unwrap_or_else(nexus_common::new_trace_id);
        let mut data = build_delivery_status_payload(input, &decision);
        data["traceId"] = json!(trace_id);
        let confirm_duration_ms = decision
            .native_position
            .ts_ms
            .map(|origin| nexus_common::now().saturating_sub(origin).max(0) as u64);
        tracing::info!(
            target: "nexus::delivery",
            event = if decision.confirmed_by == DeliveryConfirmationSource::Proxy {
                "delivery.proxy.input_seen"
            } else {
                "delivery.transcript.confirmed"
            },
            outcome = "ok",
            harness = input.harness,
            trace_id = %trace_id,
            session_id = input.session_id,
            agent_id = input.agent_id.unwrap_or(""),
            client_message_id = input.client_message_id.unwrap_or(""),
            confirmed_by = decision.confirmed_by.as_str(),
            duration_ms = confirm_duration_ms,
            native_index = ?decision.native_position.index,
            native_ts_ms = ?decision.native_position.ts_ms,
            "delivery confirmed via unified confirmation module"
        );
        tracing::info!(
            target: "nexus::delivery",
            event = "delivery.confirm.tier",
            outcome = "ok",
            tier = decision.confirmed_by.as_str(),
            harness = input.harness,
            trace_id = %trace_id,
            session_id = input.session_id,
            agent_id = input.agent_id.unwrap_or(""),
            client_message_id = input.client_message_id.unwrap_or(""),
            duration_ms = confirm_duration_ms,
            "delivery confirmed at tier"
        );
        ws.record_transcript_activity(input.session_id);
        ws.emit(WsEvent::AgentUpdate {
            session_id: SessionId(input.session_id.to_string()),
            kind: AgentUpdateKind::DeliveryStatus,
            data,
        })
        .await;
        Some(decision)
    }

    /// Spawn a bounded read-only transcript-JSON confirmation watcher after a prompt is written.
    ///
    /// Direct (non-proxy) and headed sessions confirm as soon as the delivered user message
    /// appears in the harness transcript. Headless proxy-routed sessions still treat proxy
    /// `input_seen` as the primary signal and wait through [`HEADLESS_PROXY_FALLBACK_DELAY`]
    /// after sighting the message in the transcript before emitting a fallback confirmation.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_transcript_watch_if_needed(
        self: &Arc<Self>,
        ws: WsSink,
        nexus_home: String,
        harness: String,
        session_id: String,
        agent_id: Option<String>,
        harness_session_id: Option<String>,
        headed: bool,
        supervisor_has_proxy_route: bool,
        baseline: Option<TranscriptBaseline>,
        client_message_id: Option<String>,
        delivered_text: String,
    ) {
        let clean_text = normalize_match_text(&delivered_text);
        if clean_text.is_empty() {
            return;
        }
        let explicit_proxy = self.is_session_proxy_routed(&session_id);
        let inferred_proxy = explicit_proxy.unwrap_or_else(|| {
            supervisor_has_proxy_route
                || infer_proxy_routed_from_disk(
                    &nexus_home,
                    &harness,
                    &session_id,
                    harness_session_id.as_deref(),
                )
        });
        let tracker = Arc::clone(self);
        let submitted_at_ms = nexus_common::now();
        tokio::spawn(async move {
            let watch_deadline = tokio::time::Instant::now() + TRANSCRIPT_WATCH_TIMEOUT;
            let mut last_stat: Option<(PathBuf, u64, Option<std::time::SystemTime>)> = baseline
                .as_ref()
                .map(|b| (b.path.clone(), b.len, b.modified));
            let mut pending_fallback: Option<(NativeDeliveryPosition, tokio::time::Instant)> = None;
            loop {
                // Stop early if already confirmed (e.g. proxy confirmed first).
                if let Some(cid) = client_message_id.as_deref().filter(|s| !s.is_empty()) {
                    let key = format!("{session_id}\0{cid}");
                    if tracker
                        .confirmed_keys
                        .lock()
                        .ok()
                        .is_some_and(|set| set.contains_key(&key))
                    {
                        return;
                    }
                }
                let proxy_routed = tracker
                    .is_session_proxy_routed(&session_id)
                    .unwrap_or(inferred_proxy);
                let mut found_pos = pending_fallback.as_ref().map(|(pos, _)| pos.clone());
                if found_pos.is_none() {
                    let explicit_path = tracker.session_transcript_path(&session_id);
                    let harness_c = harness.clone();
                    let nexus_home_c = nexus_home.clone();
                    let sid_c = session_id.clone();
                    let hsid_c = harness_session_id.clone();
                    let text_c = clean_text.clone();
                    let baseline_c = baseline.clone();
                    let prev_stat = last_stat.clone();
                    let probe_outcome = tokio::task::spawn_blocking(move || {
                        let path = explicit_path.or_else(|| {
                            resolve_transcript_path_for_session(
                                &nexus_home_c,
                                &harness_c,
                                &sid_c,
                                hsid_c.as_deref(),
                            )
                        })?;
                        let meta = std::fs::symlink_metadata(&path).ok()?;
                        if meta.file_type().is_symlink() || !meta.is_file() {
                            return None;
                        }
                        let cur_stat = (path.clone(), meta.len(), meta.modified().ok());
                        if prev_stat.as_ref() == Some(&cur_stat) {
                            return Some((cur_stat, None));
                        }
                        let (after_offset, line_base, min_ts) = match baseline_c.as_ref() {
                            Some(b) if b.path == path && meta.len() >= b.len => {
                                // Scan strictly newly appended bytes after the pre-submit baseline.
                                (b.len, b.line_count, None)
                            }
                            _ => {
                                // Brand-new or rotated file: enforce post-submit timestamp fence.
                                (
                                    0,
                                    0,
                                    Some(submitted_at_ms.saturating_sub(TRANSCRIPT_TS_SKEW_MS)),
                                )
                            }
                        };
                        let found = find_user_message_in_transcript_json_after(
                            &harness_c,
                            &path,
                            &text_c,
                            min_ts,
                            after_offset,
                            line_base,
                        );
                        Some((cur_stat, found))
                    })
                    .await
                    .ok()
                    .flatten();

                    if let Some((cur_stat, found)) = probe_outcome {
                        last_stat = Some(cur_stat);
                        if let Some(pos) = found {
                            found_pos = Some(pos);
                        }
                    }
                }

                let now = tokio::time::Instant::now();
                if let Some(pos) = found_pos {
                    let input = DeliveryConfirmationInput {
                        harness: &harness,
                        session_id: &session_id,
                        agent_id: agent_id.as_deref(),
                        client_message_id: client_message_id.as_deref(),
                        provider: None,
                        proxy_routed,
                        headed,
                        proxy_input_seen: None,
                        transcript_seen: Some(pos.clone()),
                    };
                    if let Some(decision) =
                        harness_order_provider(&harness).resolve_order_key(&input)
                    {
                        let _ = tracker
                            .emit_confirmed_with_trace(&ws, &input, decision, None)
                            .await;
                        return;
                    }
                    if proxy_routed && !headed {
                        // Without a stable client_message_id, mark_confirmed_once cannot dedupe
                        // a delayed transcript fallback against proxy input_seen. Keep proxy-only
                        // confirmation for unkeyed headless proxy dispatches.
                        if !client_message_id
                            .as_deref()
                            .is_some_and(|s| !s.trim().is_empty())
                        {
                            tracing::debug!(
                                target: "nexus::delivery",
                                event = "delivery.transcript.fallback_skipped_unkeyed",
                                session_id = %session_id,
                                harness = %harness,
                                "headless proxy-routed dispatch lacks client_message_id; keeping proxy-only confirmation"
                            );
                            return;
                        }
                        let fallback_at = match pending_fallback {
                            Some((_, deadline)) => deadline,
                            None => {
                                let deadline = now + HEADLESS_PROXY_FALLBACK_DELAY;
                                pending_fallback = Some((pos.clone(), deadline));
                                deadline
                            }
                        };
                        if now >= fallback_at {
                            let decision = DeliveryConfirmation {
                                confirmed_by: DeliveryConfirmationSource::Transcript,
                                native_position: pos,
                            };
                            tracing::info!(
                                target: "nexus::delivery",
                                event = "delivery.transcript.fallback",
                                session_id = %session_id,
                                harness = %harness,
                                client_message_id = client_message_id.as_deref().unwrap_or(""),
                                "headless proxy-routed session missed proxy confirmation; confirming via transcript fallback"
                            );
                            let _ = tracker
                                .emit_confirmed_with_trace(&ws, &input, decision, None)
                                .await;
                            return;
                        }
                    } else {
                        tracing::debug!(
                            target: "nexus::delivery",
                            session_id = %session_id,
                            harness = %harness,
                            "transcript watch probe skipped by unified confirmation policy"
                        );
                        return;
                    }
                }
                if pending_fallback.is_none() && now >= watch_deadline {
                    return;
                }
                tokio::time::sleep(TRANSCRIPT_WATCH_POLL).await;
            }
        });
    }
}

/// Normalize prompt text for exact/substring delivery matching across harnesses.
pub fn normalize_match_text(raw: &str) -> String {
    raw.replace("\r\n", "\n").replace('\r', "\n").trim().to_string()
}

/// Best-effort fallback when `set_session_proxy_routed` was not recorded yet (e.g. a session
/// already running across a daemon restart). Dispatches through [`harness_order_provider`].
fn infer_proxy_routed_from_disk(
    nexus_home: &str,
    harness: &str,
    session_id: &str,
    harness_session_id: Option<&str>,
) -> bool {
    harness_order_provider(harness).infer_proxy_routed_from_disk(
        nexus_home,
        session_id,
        harness_session_id,
    )
}

/// Resolve the harness's own native transcript JSON/JSONL file for a session (read-only, never PACT).
/// Dispatches through [`harness_order_provider`] so only harnesses with custom locations override.
pub fn resolve_transcript_path_for_session(
    nexus_home: &str,
    harness: &str,
    session_id: &str,
    harness_session_id: Option<&str>,
) -> Option<PathBuf> {
    harness_order_provider(harness).resolve_transcript_path(
        nexus_home,
        harness,
        session_id,
        harness_session_id,
    )
}

fn newest_jsonl_under(root: &Path, max_depth: usize) -> Option<PathBuf> {
    if !root.is_dir() {
        return None;
    }
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() && depth < max_depth {
                stack.push((path, depth + 1));
            } else if meta.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("jsonl")
            {
                if let Ok(mtime) = meta.modified() {
                    if best.as_ref().is_none_or(|(b, _)| mtime > *b) {
                        best = Some((mtime, path));
                    }
                }
            }
        }
    }
    best.map(|(_, p)| p)
}

fn extract_transcript_path_from_hook_log(hook_log: &Path) -> Option<PathBuf> {
    let meta = std::fs::symlink_metadata(hook_log).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let (tail, _) = read_bounded_tail_with_line_offset(hook_log, 256 * 1024, false)?;
    for line in tail.lines().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let tp = v
            .get("payload")
            .and_then(|p| p.get("transcript_path"))
            .or_else(|| v.get("transcript_path"))
            .and_then(Value::as_str);
        if let Some(raw) = tp.filter(|s| !s.trim().is_empty()) {
            return Some(PathBuf::from(raw));
        }
    }
    None
}

#[cfg(unix)]
fn transcript_file_identity(meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn transcript_file_identity(_meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

fn read_head_sample(file: &mut File, file_len: u64) -> Option<Vec<u8>> {
    let sample_len = file_len.min(64) as usize;
    if sample_len == 0 {
        return Some(Vec::new());
    }
    file.seek(SeekFrom::Start(0)).ok()?;
    let mut sample = vec![0u8; sample_len];
    file.read_exact(&mut sample).ok()?;
    Some(sample)
}

fn count_newlines_in_file_range(file: &mut File, from_offset: u64, to_offset: u64) -> Option<u64> {
    if to_offset <= from_offset {
        return Some(0);
    }
    file.seek(SeekFrom::Start(from_offset)).ok()?;
    let mut remaining = to_offset - from_offset;
    let mut buf = vec![0u8; LINE_COUNT_CHUNK_BYTES];
    let mut lines: u64 = 0;
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        let n = file.read(&mut buf[..to_read]).ok()?;
        if n == 0 {
            return None;
        }
        lines = lines.saturating_add(buf[..n].iter().filter(|&&b| b == b'\n').count() as u64);
        remaining -= n as u64;
    }
    Some(lines)
}

fn read_bounded_tail_with_line_offset(
    path: &Path,
    max_bytes: u64,
    count_skipped_lines: bool,
) -> Option<(String, u64)> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let len = meta.len();
    let mut file = File::open(path).ok()?;
    let mut skipped_partial = false;
    let start = if len > max_bytes {
        skipped_partial = true;
        len - max_bytes
    } else {
        0
    };
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    if skipped_partial {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let text_start = start + pos as u64 + 1;
            let skipped_lines = if count_skipped_lines {
                count_newlines_in_file_range(&mut file, 0, text_start)?
            } else {
                0
            };
            let text = String::from_utf8_lossy(&buf[pos + 1..]).into_owned();
            return Some((text, skipped_lines));
        }
        let skipped_lines = if count_skipped_lines {
            count_newlines_in_file_range(&mut file, 0, start)?
        } else {
            0
        };
        return Some((String::from_utf8_lossy(&buf).into_owned(), skipped_lines));
    }
    Some((String::from_utf8_lossy(&buf).into_owned(), 0))
}

fn read_bounded_from_offset_with_line_offset(
    path: &Path,
    after_byte_offset: u64,
    max_bytes: u64,
) -> Option<(String, u64)> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let len = meta.len();
    if after_byte_offset >= len {
        return Some((String::new(), 0));
    }
    let mut file = File::open(path).ok()?;
    let start = if len.saturating_sub(after_byte_offset) > max_bytes {
        len - max_bytes
    } else {
        after_byte_offset
    };
    let skipped_partial = start > after_byte_offset;
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    if skipped_partial {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let text_start = start + pos as u64 + 1;
            let skipped_lines = count_newlines_in_file_range(&mut file, after_byte_offset, text_start)?;
            let text = String::from_utf8_lossy(&buf[pos + 1..]).into_owned();
            return Some((text, skipped_lines));
        }
        let skipped_lines = count_newlines_in_file_range(&mut file, after_byte_offset, start)?;
        return Some((String::from_utf8_lossy(&buf).into_owned(), skipped_lines));
    }
    Some((String::from_utf8_lossy(&buf).into_owned(), 0))
}

/// Inspect a harness's own transcript JSON/JSONL file (read-only, symlink-refusing, bounded tail)
/// for a delivered user message matching `needle` (normalized) at or after `min_ts_ms`.
///
/// Supports all 6 harnesses (`claude`, `codex`, `antigravity`/`agy`, `opencode`, `hermes`, `pi`)
/// in one shared parser without per-harness confirmation forks.
pub fn find_user_message_in_transcript_json(
    harness: &str,
    path: &Path,
    needle: &str,
    min_ts_ms: Option<i64>,
) -> Option<NativeDeliveryPosition> {
    find_user_message_in_transcript_json_after(harness, path, needle, min_ts_ms, 0, 0)
}

/// Baseline-aware variant of [`find_user_message_in_transcript_json`] that seeks directly to
/// `after_byte_offset` so only newly appended JSONL bytes written after submit are examined.
pub fn find_user_message_in_transcript_json_after(
    harness: &str,
    path: &Path,
    needle: &str,
    min_ts_ms: Option<i64>,
    after_byte_offset: u64,
    line_index_base: u64,
) -> Option<NativeDeliveryPosition> {
    let clean_needle = normalize_match_text(needle);
    if clean_needle.is_empty() {
        return None;
    }
    let (tail, skipped_lines) = if after_byte_offset > 0 {
        read_bounded_from_offset_with_line_offset(path, after_byte_offset, MAX_TRANSCRIPT_TAIL_BYTES)?
    } else {
        read_bounded_tail_with_line_offset(path, MAX_TRANSCRIPT_TAIL_BYTES, true)?
    };
    let effective_line_base = line_index_base.saturating_add(skipped_lines);
    let trimmed = tail.trim();
    if trimmed.is_empty() {
        return None;
    }

    // Handle single-document JSON array transcripts (e.g. OpenCode/Hermes/pi JSON exports).
    if after_byte_offset == 0 && skipped_lines == 0 && (trimmed.starts_with('[') || trimmed.starts_with("{\"messages\"")) {
        if let Ok(doc) = serde_json::from_str::<Value>(trimmed) {
            let items = doc
                .as_array()
                .or_else(|| doc.get("messages").and_then(Value::as_array));
            if let Some(arr) = items {
                let mut found: Option<NativeDeliveryPosition> = None;
                for (idx, item) in arr.iter().enumerate() {
                    if let Some(pos) = match_user_row_value(
                        harness,
                        item,
                        idx as u64,
                        &clean_needle,
                        min_ts_ms,
                    ) {
                        found = Some(pos);
                    }
                }
                return found;
            }
        }
    }

    // Standard JSONL transcript (Claude, Codex rollout, Antigravity transcript_full, OpenCode, Hermes, pi).
    let mut found: Option<NativeDeliveryPosition> = None;
    for (idx, line) in tail.lines().enumerate() {
        let l = line.trim();
        if l.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(l) else {
            continue;
        };
        if let Some(pos) = match_user_row_value(
            harness,
            &v,
            effective_line_base + idx as u64,
            &clean_needle,
            min_ts_ms,
        ) {
            found = Some(pos);
        }
    }
    found
}

fn match_user_row_value(
    harness: &str,
    v: &Value,
    line_index: u64,
    clean_needle: &str,
    min_ts_ms: Option<i64>,
) -> Option<NativeDeliveryPosition> {
    let provider = harness_order_provider(harness);
    let parsed = provider.parse_transcript_user_row(v)?;
    if let Some(min_ts) = min_ts_ms {
        // When an unbaselined scan supplies a timestamp floor, require a timestamp >= floor
        // so timeless historical rows cannot false-match a fresh prompt.
        let row_ts = parsed.ts_ms?;
        if row_ts < min_ts {
            return None;
        }
    }
    let clean_row = normalize_match_text(&parsed.text);
    if clean_row.is_empty() {
        return None;
    }
    if provider.matches_user_row(&clean_row, clean_needle) {
        return Some(NativeDeliveryPosition {
            index: Some(parsed.explicit_index.unwrap_or(line_index)),
            ts_ms: parsed.ts_ms,
        });
    }
    None
}

/// Exact normalized equality, or exact body match inside a `<nexus>` / `<nexus-batch>` wrapper.
/// Never performs arbitrary substring matching (so short replies like `"ok"` / `"yes"` / `"1"`
/// cannot false-match unrelated prior text).
fn matches_delivered_user_text(clean_row: &str, clean_needle: &str) -> bool {
    if clean_row == clean_needle {
        return true;
    }
    if clean_row.starts_with("<nexus") {
        // Match exact body inside `<nexus ...>body</nexus>` envelopes.
        let mut rest = clean_row;
        while let Some(open) = rest.find("<nexus") {
            let after_open = &rest[open + 6..];
            let Some(gt) = after_open.find('>') else {
                break;
            };
            let body_start = &after_open[gt + 1..];
            let Some(close) = body_start.find("</nexus>") else {
                break;
            };
            if body_start[..close].trim() == clean_needle {
                return true;
            }
            rest = &body_start[close + 8..];
        }
    }
    false
}

fn extract_content_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(items) => {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Value::String(s) => out.push(s.clone()),
                    Value::Object(map) => {
                        if let Some(t) = map
                            .get("text")
                            .or_else(|| map.get("content"))
                            .or_else(|| map.get("input_text"))
                            .and_then(Value::as_str)
                        {
                            out.push(t.to_string());
                        }
                    }
                    _ => {}
                }
            }
            out.join("\n")
        }
        Value::Object(map) => map
            .get("text")
            .or_else(|| map.get("content"))
            .map(extract_content_text)
            .unwrap_or_default(),
        _ => String::new(),
    }
}

fn parse_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    let v = value?;
    if let Some(n) = v.as_i64() {
        return Some(if n < 10_000_000_000 { n * 1000 } else { n });
    }
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        if let Some(ms) = parse_rfc3339_ms(trimmed) {
            return Some(ms);
        }
        if let Ok(n) = trimmed.parse::<i64>() {
            return Some(if n < 10_000_000_000 { n * 1000 } else { n });
        }
    }
    None
}

/// Minimal dependency-free RFC3339 UTC/offset timestamp parser returning epoch milliseconds.
fn parse_rfc3339_ms(raw: &str) -> Option<i64> {
    // Expected: YYYY-MM-DDTHH:MM:SS(.frac)?(Z|+HH:MM|-HH:MM)
    let bytes = raw.as_bytes();
    if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || (bytes[10] != b'T' && bytes[10] != b' ') {
        return None;
    }
    let year: i64 = raw.get(0..4)?.parse().ok()?;
    let month: i64 = raw.get(5..7)?.parse().ok()?;
    let day: i64 = raw.get(8..10)?.parse().ok()?;
    let hour: i64 = raw.get(11..13)?.parse().ok()?;
    let min: i64 = raw.get(14..16)?.parse().ok()?;
    let sec: i64 = raw.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return None;
    }
    let mut rest = raw.get(19..)?;
    let mut ms: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let frac_len = after_dot
            .bytes()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if frac_len == 0 {
            return None;
        }
        let frac = &after_dot[..frac_len];
        let mut padded = [b'0'; 3];
        for (i, b) in frac.bytes().take(3).enumerate() {
            padded[i] = b;
        }
        ms = std::str::from_utf8(&padded).ok()?.parse().ok()?;
        rest = &after_dot[frac_len..];
    }
    let tz_offset_secs: i64 = if rest == "Z" || rest == "z" {
        0
    } else if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) && rest.as_bytes()[3] == b':' {
        let sign = if rest.starts_with('+') { 1 } else { -1 };
        let th: i64 = rest[1..3].parse().ok()?;
        let tm: i64 = rest[4..6].parse().ok()?;
        sign * (th * 3600 + tm * 60)
    } else {
        return None;
    };
    // Howard Hinnant civil-from-days inverse (UTC days since 1970-01-01).
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let total_secs = days * 86_400 + hour * 3600 + min * 60 + sec - tz_offset_secs;
    Some(total_secs * 1000 + ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn armed_prompt_ref_stays_hidden_until_admitted_commit() {
        let tracker = Arc::new(DeliveryConfirmationTracker::new());
        {
            let guard = tracker.arm_delivered_prompt("s_arm", "cm_provisional", "hello model");
            assert!(
                tracker.recent_prompt_refs("s_arm").is_empty(),
                "unadmitted provisional ref must never be snapshotted before admission"
            );
            drop(guard);
        }
        assert!(
            tracker.recent_prompt_refs("s_arm").is_empty(),
            "rejected prompt guard dropped without commit must leave recent_prompt_refs empty"
        );

        let guard = tracker.arm_delivered_prompt("s_arm", "cm_admitted", "hello model");
        assert!(tracker.recent_prompt_refs("s_arm").is_empty());
        guard.commit();
        let refs = tracker.recent_prompt_refs("s_arm");
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].client_message_id, "cm_admitted");
    }
}
