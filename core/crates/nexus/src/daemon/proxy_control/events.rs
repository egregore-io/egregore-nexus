//! Daemon-first ingestion of structured proxy delivery & upstream error events (T-1422 / D-86).
//!
//! `nexus-proxy` reports every `input_seen` sighting and upstream `proxy_error`
//! (`429`/`401`/`403`/`5xx`/`overload`/`timeout`/`network`) to the daemon over the local control
//! channel. The daemon correlates `agentId`, `sessionId`, and `clientMessageId`, logs the
//! structured event centrally for T-1414 diagnostics, and fans it out to Gateway/Lens on the
//! single authoritative `WsEvent::AgentUpdate` (`delivery_status`) stream.

use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, Caller, ContractError, SessionId, WsEvent};
use nexus_store::repos::Sessions;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::daemon::AppState;

/// Structured body-free event emitted by `nexus-proxy` for delivery confirmation, error
/// reporting, and passive usage/quota telemetry.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyDeliveryEvent {
    /// `"input_seen"`, `"proxy_error"`, `"rate_limit_wait"`, `"pact_recorded"`, `"usage_observed"`,
    /// `"quota_observed"`, or `"credential_retry_after_401"`.
    pub kind: String,
    /// Optional priority lane tag (`"recording"`, `"delivery"`, `"analytics"`).
    #[serde(default)]
    pub lane: Option<String>,
    /// Optional tier override; defaults to `"pact"` for `"pact_recorded"`, otherwise `"proxy"`.
    #[serde(default)]
    pub tier: Option<String>,
    /// Durable agent ID if known by the proxy binding.
    #[serde(default)]
    pub agent_id: Option<String>,
    /// Target Nexus session ID.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Client message correlation ID from `x-nexus-client-message-id` when present.
    #[serde(default)]
    pub client_message_id: Option<String>,
    /// Private, ephemeral proof for a direct user input. Never forwarded to clients.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_text_sha256: Option<String>,
    /// Model provider (`"anthropic"`, `"openai"`, `"google"`, etc.).
    #[serde(default)]
    pub provider: Option<String>,
    /// Harness identifier (`"claude"`, `"codex"`, `"agy"`, `"opencode"`, `"hermes"`, `"pi"`).
    #[serde(default)]
    pub harness: Option<String>,
    /// Bound immutable account reference (`acc_<ulid>`) when known at launch time.
    #[serde(default)]
    pub account_ref: Option<String>,
    /// Observed account login handle for the credential actually sent by the proxy (T-1915 Slice 3 / T-1927).
    #[serde(default)]
    pub account_login_handle: Option<String>,
    /// Human-readable proven sign-in name for the credential actually sent by the proxy.
    #[serde(default)]
    pub account_login_name: Option<String>,
    /// Bounded model identifier (e.g. `"claude-opus-4-6"`, `"gpt-5.4"`) for `usage_observed`.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional server-reported model context window size (e.g. from `fetchAvailableModels`).
    #[serde(default)]
    pub context_window_tokens: Option<u64>,
    /// Upstream HTTP status code when an HTTP response was received.
    #[serde(default)]
    pub status: Option<u16>,
    /// Structured error class: `rate_limit` | `local_contention` | `auth` | `overload` | `server_error` | `timeout` | `network`.
    #[serde(default)]
    pub error_kind: Option<String>,
    /// Underlying low-level error code observed by the proxy (e.g. `ECONNRESET`, `ERR_STREAM_PREMATURE_CLOSE`, `ETIMEDOUT`).
    #[serde(default)]
    pub error_code: Option<String>,
    /// Structured stream termination reason observed by the proxy (e.g. `upstream_error`, `upstream_aborted`, `upstream_premature_close`, `request_timeout`).
    #[serde(default)]
    pub stream_close_reason: Option<String>,
    /// Bytes received from upstream before the stream failed, when reported on a mid-stream `proxy_error`.
    #[serde(default)]
    pub bytes_in: Option<u64>,
    /// True when the failed upstream attempt used a pooled keep-alive socket.
    #[serde(default)]
    pub reused_socket: Option<bool>,
    /// True when the wait or backoff came from local per-account concurrency-slot contention rather
    /// than an upstream provider error.
    #[serde(default)]
    pub local_contention: Option<bool>,
    /// Parsed `Retry-After` delay in milliseconds when provided by upstream.
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
    /// Number of rate-limit retries performed so far for this request (T-1924).
    #[serde(default)]
    pub retry_count: Option<u32>,
    /// Wait duration in milliseconds for `rate_limit_wait` or cumulative wait on completion (T-1924).
    #[serde(default)]
    pub wait_ms: Option<u64>,
    /// True when a `proxy_error` occurred mid-stream after response headers/bytes reached the harness (T-1939).
    #[serde(default)]
    pub mid_stream: Option<bool>,
    /// True when pre-byte transient proxy retries were exhausted before emitting `proxy_error` (T-1939).
    #[serde(default)]
    pub retries_exhausted: Option<bool>,
    /// Parsed `Retry-After` delay in seconds for passive quota observations.
    #[serde(default)]
    pub retry_after_sec: Option<f64>,
    /// Request latency in milliseconds for passive usage observations.
    #[serde(default)]
    pub latency_ms: Option<u64>,
    /// Proxy-local added processing overhead in milliseconds (excluding upstream model time).
    #[serde(default)]
    pub proxy_overhead_ms: Option<u64>,
    /// Observed input tokens for `usage_observed`.
    #[serde(default)]
    pub input_tokens: Option<u64>,
    /// Observed output tokens for `usage_observed`.
    #[serde(default)]
    pub output_tokens: Option<u64>,
    /// Observed cache-read tokens for `usage_observed`.
    #[serde(default)]
    pub cache_read_tokens: Option<u64>,
    /// Observed cache-creation tokens for `usage_observed`.
    #[serde(default)]
    pub cache_creation_tokens: Option<u64>,
    /// Normalized passive rate-limit windows for `quota_observed`.
    #[serde(default)]
    pub windows: Option<Vec<serde_json::Value>>,
    /// Optional concise human-readable reason.
    #[serde(default)]
    pub reason: Option<String>,
    /// Optional end-to-end correlation ID propagated from Lens/Gateway (`x-nexus-trace-id`).
    #[serde(default)]
    pub trace_id: Option<String>,
    /// Optional proxy-observed position in the model request (`index`, `tsMs`) for T-1803 ordering.
    #[serde(default, alias = "proxyPosition")]
    pub native_position: Option<crate::daemon::delivery_confirmation::NativeDeliveryPosition>,
    /// Credential revision observed during reactive 401 refresh (`credential_retry_after_401`).
    #[serde(default)]
    pub revision: Option<u64>,
    /// Classified refresh failure kind when reactive 401 refresh fails (zero secrets).
    #[serde(default)]
    pub refresh_failure_kind: Option<String>,
    /// Ephemeral preview identifier for headed-Claude live text previews (`text_preview`, `text_preview_clear`).
    #[serde(default)]
    pub preview_id: Option<String>,
    /// Monotonic per-preview delta sequence number (`text_preview`).
    #[serde(default)]
    pub seq: Option<u64>,
    /// Unicode code-point offset preceding `delta` within `preview_id` (`text_preview`).
    #[serde(default)]
    pub offset: Option<u64>,
    /// Ephemeral assistant text preview delta (`text_preview`). Never logged or persisted.
    #[serde(default)]
    pub delta: Option<String>,
    /// True on the final preview frame of a completed response (`text_preview`).
    #[serde(default)]
    pub done: Option<bool>,
    /// Event timestamp (epoch ms); defaults to daemon `now()`.
    #[serde(default)]
    pub ts: Option<i64>,
}

/// Result returned to the proxy event reporter.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyDeliveryEventAck {
    pub accepted: bool,
    pub session_id: String,
    pub state: String,
    pub confirmed_by: String,
}

const MAX_MODEL_ID_LEN: usize = 128;
const MAX_ERROR_TOKEN_LEN: usize = 64;
const MAX_PREVIEW_ID_LEN: usize = 128;

fn sanitize_error_token(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_ERROR_TOKEN_LEN
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return None;
    }
    Some(trimmed)
}
const MAX_PREVIEW_DELTA_BYTES: usize = 65_536;
const PREVIEW_ELIGIBILITY_CACHE_TTL_MS: i64 = 5_000;
const MAX_PREVIEW_ELIGIBILITY_CACHE_ENTRIES: usize = 512;

#[derive(Clone)]
struct CachedPreviewEligibility {
    is_headed_claude: bool,
    agent_id: Option<String>,
    expires_at_ms: i64,
}

static PREVIEW_ELIGIBILITY_CACHE: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, CachedPreviewEligibility>>,
> = std::sync::OnceLock::new();

fn sanitize_preview_id(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_PREVIEW_ID_LEN
        || trimmed
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return None;
    }
    Some(trimmed)
}

async fn resolve_headed_claude_preview_target(
    state: &AppState,
    session_id: &str,
    fallback_agent_id: Option<&str>,
) -> (bool, Option<String>) {
    let now_ms = nexus_common::now();
    let cache = PREVIEW_ELIGIBILITY_CACHE
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    if let Some(hit) = cache
        .lock()
        .unwrap()
        .get(session_id)
        .filter(|entry| entry.expires_at_ms > now_ms)
        .cloned()
    {
        return (
            hit.is_headed_claude,
            hit.agent_id
                .or_else(|| fallback_agent_id.map(str::to_string)),
        );
    }

    let row = Sessions::new(&state.store)
        .find_by_session_id(&SessionId(session_id.to_string()))
        .await
        .ok()
        .flatten();
    let is_headed_claude = row.as_ref().is_some_and(|r| {
        let is_claude = r.agent.as_deref().is_some_and(|h| {
            let norm = h.trim().to_ascii_lowercase();
            norm == "claude" || norm == "claude-code"
        });
        let is_headed_pty = r
            .transport
            .as_deref()
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("pty"));
        is_claude && is_headed_pty
    });
    let resolved_agent_id = row
        .and_then(|r| r.agent_id)
        .filter(|id| !id.trim().is_empty())
        .or_else(|| fallback_agent_id.map(str::to_string));

    let mut guard = cache.lock().unwrap();
    if guard.len() >= MAX_PREVIEW_ELIGIBILITY_CACHE_ENTRIES && !guard.contains_key(session_id) {
        guard.retain(|_, v| v.expires_at_ms > now_ms);
        if guard.len() >= MAX_PREVIEW_ELIGIBILITY_CACHE_ENTRIES {
            if let Some(evict) = guard.keys().next().cloned() {
                guard.remove(&evict);
            }
        }
    }
    guard.insert(
        session_id.to_string(),
        CachedPreviewEligibility {
            is_headed_claude,
            agent_id: resolved_agent_id.clone(),
            expires_at_ms: now_ms.saturating_add(PREVIEW_ELIGIBILITY_CACHE_TTL_MS),
        },
    );
    (is_headed_claude, resolved_agent_id)
}

/// Validate a bounded model identifier (`1..=128` ASCII chars, no whitespace or control bytes)
/// so prompt/body text can never enter structured usage analytics logs.
pub fn sanitize_model_id(raw: Option<&str>) -> Option<&str> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_MODEL_ID_LEN {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return None;
    }
    if bytes.iter().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'@' | b'/' | b'+' | b'-')
    }) {
        Some(trimmed)
    } else {
        None
    }
}

/// Returns whether `harness` is verified to retry generic HTTP 429 rate-limit responses
/// internally (both headed and headless), so a retryable pre-byte 429 is never a failed turn:
/// - `claude` (`claude-code`): verified in the installed CLI runtime (Anthropic SDK
///   `RateLimitError` + `retry-after-ms` / `CLAUDE_CODE_MAX_RETRIES`) and in
///   `claude-agent-acp`, which spawns the same CLI binary via `@anthropic-ai/claude-agent-sdk`.
/// - `codex`: verified in the installed `codex-cli` binary (`request_max_retries` /
///   `stream_max_retries` + `retry_after` backoff) for both headed TUI and headless
///   `codex app-server` (`willRetry: true` handling in `nexus-harness-codex`).
/// - `agy` / `antigravity`, `opencode`, `hermes`, `pi`, and unknown harnesses return `false`
///   (unverified or known to rotate/stop on some 429s) so their existing behavior stays unchanged.
pub fn harness_self_retries_rate_limit(harness: &str) -> bool {
    matches!(
        harness.trim().to_ascii_lowercase().as_str(),
        "claude" | "claude-code" | "codex"
    )
}

fn is_local_slot_contention(event: &ProxyDeliveryEvent) -> bool {
    event.local_contention == Some(true)
        || event
            .error_kind
            .as_deref()
            .map(str::trim)
            .is_some_and(|k| k.eq_ignore_ascii_case("local_contention"))
}

fn is_hard_quota_exhaustion(event: &ProxyDeliveryEvent) -> bool {
    let kind_norm = event
        .error_kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if matches!(
        kind_norm.as_deref(),
        Some("quota_exhausted" | "usage_limit" | "resource_exhausted")
    ) {
        return true;
    }
    let Some(reason_lower) = event
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
    else {
        return false;
    };
    [
        "quota_exhausted",
        "resource_exhausted",
        "quota exceeded",
        "quota limit",
        "capacity exhausted",
        "exhausted your capacity",
        "out of quota",
        "insufficient_quota",
        "usage_limit_reached",
        "usage limit",
        "billing_disabled",
        "spending limit",
        "credit balance",
        "daily limit",
        "weekly limit",
        "5-hour",
        "7-day",
        "model_capacity_exhausted",
        "quota will reset",
        "resets at",
    ]
    .iter()
    .any(|needle| reason_lower.contains(needle))
}

fn is_retryable_rate_limit_proxy_error(event: &ProxyDeliveryEvent) -> bool {
    if event.kind.trim() != "proxy_error"
        || event.mid_stream == Some(true)
        || is_hard_quota_exhaustion(event)
    {
        return false;
    }
    let kind_norm = event
        .error_kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if kind_norm.as_deref() == Some("rate_limit") {
        return true;
    }
    event.status == Some(429)
        && !matches!(
            kind_norm.as_deref(),
            Some("auth" | "network" | "timeout" | "server_error" | "overload")
        )
}

async fn resolve_verified_event_harness(
    state: &AppState,
    session_id: &SessionId,
    event: &ProxyDeliveryEvent,
) -> Option<String> {
    if let Some(h) = event
        .harness
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(h.to_string());
    }
    if let Ok(Some(row)) = Sessions::new(&state.store)
        .find_by_session_id(session_id)
        .await
    {
        if let Some(h) = row
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(h.to_string());
        }
    }
    if let Ok(Some(rt)) = nexus_store::repos::AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session_id.0)
        .await
    {
        let h = rt.harness.trim();
        if !h.is_empty() {
            return Some(h.to_string());
        }
    }
    None
}

fn human_reason(event: &ProxyDeliveryEvent) -> Option<String> {
    if let Some(reason) = event
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(reason.to_string());
    }
    if is_local_slot_contention(event) {
        let secs = event
            .retry_after_ms
            .or(event.wait_ms)
            .map(|ms| ms.div_ceil(1000).max(1))
            .unwrap_or(1);
        return Some(format!(
            "local account concurrency slot busy; retry in {secs}s"
        ));
    }
    if event.kind == "rate_limit_wait" {
        let secs = event
            .wait_ms
            .or(event.retry_after_ms)
            .map(|ms| ms.div_ceil(1000).max(1))
            .unwrap_or(1);
        return Some(format!("rate limited, waiting {secs}s"));
    }
    if event.kind != "proxy_error" {
        return None;
    }
    let provider = event.provider.as_deref().unwrap_or("provider");
    let base = match event.error_kind.as_deref() {
        Some("rate_limit") => format!("{provider} rate limited (429)"),
        Some("auth") => match event.status {
            Some(code) => format!("{provider} authentication failed ({code})"),
            None => format!("{provider} authentication failed"),
        },
        Some("overload") => match event.status {
            Some(code) => format!("{provider} overloaded ({code})"),
            None => format!("{provider} overloaded"),
        },
        Some("server_error") => match event.status {
            Some(code) => format!("{provider} server error ({code})"),
            None => format!("{provider} server error"),
        },
        Some("timeout") => format!("{provider} request timed out"),
        Some("network") => format!("{provider} connection error"),
        _ => match event.status {
            Some(code) => format!("{provider} upstream error ({code})"),
            None => format!("{provider} upstream error"),
        },
    };
    let base = if event.mid_stream == Some(true) {
        format!("{base} (mid-stream)")
    } else {
        base
    };
    if let Some(ms) = event.retry_after_ms {
        let secs = ms.div_ceil(1000).max(1);
        return Some(format!("{base}; retry in {secs}s"));
    }
    Some(base)
}

/// Compute prompt-occupancy token count from a proxy `usage_observed` event without double-counting
/// provider-inclusive cached tokens:
/// - Anthropic Messages reports `input_tokens` EXCLUSIVE of `cache_read_input_tokens` and
///   `cache_creation_input_tokens`, so total prompt occupancy is their sum.
/// - OpenAI (Responses/Chat) and Google Gemini/CloudCode report `input_tokens`/`promptTokenCount`
///   INCLUSIVE of cached tokens, so `cache_read_tokens` is a subset of `input_tokens`.
pub fn proxy_prompt_occupancy_tokens(
    provider: Option<&str>,
    harness: Option<&str>,
    input_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    cache_creation_tokens: Option<u64>,
) -> u64 {
    let input = input_tokens.unwrap_or(0);
    let cache_read = cache_read_tokens.unwrap_or(0);
    let cache_creation = cache_creation_tokens.unwrap_or(0);
    let provider_norm = provider.map(|s| s.trim().to_ascii_lowercase());
    let harness_norm = harness.map(|s| s.trim().to_ascii_lowercase());
    let anthropic_exclusive = matches!(provider_norm.as_deref(), Some("anthropic"))
        || (provider_norm.is_none() && matches!(harness_norm.as_deref(), Some("claude")));
    if anthropic_exclusive {
        input
            .saturating_add(cache_read)
            .saturating_add(cache_creation)
    } else {
        input.max(cache_read)
    }
}

/// Update an active runtime's observed `account_login_handle` and readable `account_login_name`
/// from the credential the proxy actually sent or confirmed upstream.
///
/// `account_login_handle` is strictly a real sign-in handle/email (never `"This computer's login"`,
/// `"unknown-login"`, or raw `acc_...` IDs). `account_login_name` carries the human-facing name.
/// Only active, non-stopped runtimes are updated, and steady-state repeats are a no-op so we
/// avoid redundant SQLite writes and `RuntimeUpserted` broadcasts.
pub(crate) async fn update_runtime_account_login_from_proxy(
    state: &AppState,
    session_id: &str,
    agent_id: Option<&str>,
    account_login_handle: Option<&str>,
    account_login_name: Option<&str>,
) {
    let handle = account_login_handle.map(str::trim).filter(|s| {
        !s.is_empty()
            && s.len() <= 254
            && !s.bytes().any(|b| b.is_ascii_control())
            && !s.eq_ignore_ascii_case("unknown-login")
            && !s.eq_ignore_ascii_case("This computer's login")
            && !s.starts_with("acc_")
    });
    let name = account_login_name
        .map(str::trim)
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 254
                && !s.bytes().any(|b| b.is_ascii_control())
                && !s.eq_ignore_ascii_case("unknown-login")
                && !s.starts_with("acc_")
        })
        .or(handle);
    if handle.is_none() && name.is_none() {
        return;
    }
    let runtimes = nexus_store::repos::AgentRuntimes::new(&state.store);
    let Ok(Some(row)) = runtimes.find_by_runtime_id(session_id).await else {
        return;
    };
    if !row.active || row.stopped_at.is_some() {
        return;
    }
    let effective_existing_name = row
        .account_login_name
        .as_deref()
        .or(row.account_login_handle.as_deref());
    if row.account_login_handle.as_deref() == handle && effective_existing_name == name {
        return;
    }
    if let Err(err) = runtimes.set_account_login(session_id, handle, name).await {
        tracing::warn!(
            target: "nexus::proxy",
            session_id = %session_id,
            error = %err,
            "failed to update runtime account login from proxy event"
        );
        return;
    }
    let resolved_agent_id = agent_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&row.agent_id);
    if !resolved_agent_id.is_empty() {
        state
            .ws
            .project_runtime_binding(
                &SessionId(session_id.to_string()),
                &nexus_contracts::AgentId(resolved_agent_id.to_string()),
            )
            .await;
    }
}

/// Ingest a structured proxy delivery/error event in the daemon, correlate session/agent metadata,
/// log centrally for T-1414, and fan out `WsEvent::AgentUpdate { kind: DeliveryStatus }` to
/// Gateway and Lens.
///
/// Restricted to local human operator / trusted proxy-control callers (`FORBIDDEN` otherwise).
pub async fn ingest_proxy_event(
    state: &AppState,
    caller: &Caller,
    event: ProxyDeliveryEvent,
) -> Result<ProxyDeliveryEventAck, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    let kind = event.kind.trim();
    if kind != "input_seen"
        && kind != "proxy_error"
        && kind != "rate_limit_wait"
        && kind != "pact_recorded"
        && kind != "usage_observed"
        && kind != "quota_observed"
        && kind != "credential_retry_after_401"
        && kind != "provider_healthy"
        && kind != "text_preview"
        && kind != "text_preview_clear"
    {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "proxy.event kind must be 'input_seen', 'proxy_error', 'rate_limit_wait', 'pact_recorded', 'usage_observed', 'quota_observed', 'credential_retry_after_401', 'provider_healthy', 'text_preview', or 'text_preview_clear'".into(),
        });
    }

    let mut session_id = event
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut agent_id = event
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if let Some(sid) = session_id.as_deref() {
        if agent_id.is_none() {
            if let Ok(Some(row)) = Sessions::new(&state.store)
                .find_by_session_id(&SessionId(sid.to_string()))
                .await
            {
                agent_id = row.agent_id;
            }
        }
    } else if let Some(aid) = agent_id.as_deref() {
        if let Ok(Some(row)) = Sessions::new(&state.store).find_by_agent_id(aid).await {
            session_id = Some(row.session_id.0);
        }
    }

    let Some(resolved_session_id) = session_id else {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "proxy.event requires a resolvable sessionId or agentId".into(),
        });
    };

    let default_tier = if kind == "pact_recorded" {
        "pact"
    } else {
        "proxy"
    };
    let tier = event
        .tier
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default_tier)
        .to_string();

    if kind == "text_preview" || kind == "text_preview_clear" {
        let Some(preview_id) = sanitize_preview_id(event.preview_id.as_deref()) else {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "text preview event requires a bounded previewId".into(),
            });
        };
        let (is_headed_claude, resolved_agent_id) =
            resolve_headed_claude_preview_target(state, &resolved_session_id, agent_id.as_deref())
                .await;
        if !is_headed_claude {
            return Ok(ProxyDeliveryEventAck {
                accepted: true,
                session_id: resolved_session_id,
                state: "ignored".to_string(),
                confirmed_by: tier,
            });
        }
        // `resolve_headed_claude_preview_target` already proved this session is headed Claude;
        // avoid a per-chunk SQLite lookup on every streaming preview delta.
        let preview_program = Some("claude".to_string());
        if kind == "text_preview" {
            let delta = event.delta.unwrap_or_default();
            if delta.len() > MAX_PREVIEW_DELTA_BYTES {
                return Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: "text_preview delta exceeds 64 KiB limit".into(),
                });
            }
            let seq = event.seq.unwrap_or(0);
            let offset = event.offset.unwrap_or(0);
            let done = event.done.unwrap_or(false);
            state.core_events.publish_live_piece(
                resolved_agent_id.clone(),
                &resolved_session_id,
                None,
                None,
                preview_program,
                "text_preview",
                None,
                None,
                None,
                None,
                nexus_common::now(),
                serde_json::json!({
                    "previewId": preview_id,
                    "seq": seq,
                    "offset": offset,
                    "delta": delta,
                    "done": done,
                }),
            );
            if let Some(gw) = state.ws.gateway_stream_publisher() {
                gw.publish_text_preview(
                    &resolved_session_id,
                    resolved_agent_id.as_deref(),
                    preview_id,
                    seq,
                    offset,
                    delta,
                    done,
                );
            }
        } else {
            let reason = event
                .reason
                .as_deref()
                .map(str::trim)
                .filter(|r| {
                    matches!(
                        *r,
                        "canonical_text"
                            | "tool_call"
                            | "turn_end"
                            | "stream_abort"
                            | "runtime_stopped"
                    )
                })
                .unwrap_or("stream_abort");
            state.core_events.publish_live_piece(
                resolved_agent_id.clone(),
                &resolved_session_id,
                None,
                None,
                preview_program,
                "text_preview_clear",
                None,
                None,
                None,
                None,
                nexus_common::now(),
                serde_json::json!({
                    "previewId": preview_id,
                    "reason": reason,
                }),
            );
            if let Some(gw) = state.ws.gateway_stream_publisher() {
                gw.publish_text_preview_clear(
                    &resolved_session_id,
                    resolved_agent_id.as_deref(),
                    preview_id,
                    reason,
                );
            }
        }
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: kind.to_string(),
            confirmed_by: tier,
        });
    }

    if kind == "credential_retry_after_401" {
        let trace_id = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.credential.retry_after_401",
            outcome = "ok",
            trace_id = %trace_id,
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            revision = event.revision.unwrap_or(0),
            refresh_failure_kind = event.refresh_failure_kind.as_deref().unwrap_or(""),
            "proxy retried request once after 401 credential refresh"
        );
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "credential_retry_after_401".to_string(),
            confirmed_by: tier,
        });
    }

    if kind == "provider_healthy" {
        let released = state.release_provider_recovery_holds(
            Some(&resolved_session_id),
            event.provider.as_deref(),
            event.account_ref.as_deref(),
        );
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.provider.healthy",
            outcome = "ok",
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            released_sessions = released.len(),
            "provider health recovery signal received"
        );
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "healthy".to_string(),
            confirmed_by: tier,
        });
    }

    if kind == "usage_observed" {
        let model = sanitize_model_id(event.model.as_deref());
        let observed_at = event.ts.unwrap_or_else(nexus_common::now);
        state
            .activity_liveness
            .record_proxy_response_completed(&resolved_session_id, observed_at);
        let used_tokens = proxy_prompt_occupancy_tokens(
            event.provider.as_deref(),
            event.harness.as_deref(),
            event.input_tokens,
            event.cache_read_tokens,
            event.cache_creation_tokens,
        );
        if used_tokens > 0 || event.context_window_tokens.is_some() {
            state.model_reporting.observe_proxy_context(
                &SessionId(resolved_session_id.clone()),
                model,
                used_tokens,
                event.context_window_tokens,
                observed_at,
            );
        }
        let trace_id = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.usage.observed",
            outcome = "ok",
            trace_id = %trace_id,
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            model = model,
            context_window_tokens = event.context_window_tokens,
            status = event.status,
            duration_ms = event.latency_ms,
            latency_ms = event.latency_ms,
            proxy_overhead_ms = event.proxy_overhead_ms,
            retry_count = event.retry_count.unwrap_or(0),
            wait_ms = event.wait_ms.unwrap_or(0),
            input_tokens = event.input_tokens,
            output_tokens = event.output_tokens,
            cache_read_tokens = event.cache_read_tokens,
            cache_creation_tokens = event.cache_creation_tokens,
            "proxy passive token usage observed"
        );
        crate::daemon::auth_sign_in::clear_sign_in_if_active(
            state,
            &SessionId(resolved_session_id.clone()),
            "Authenticated upstream usage observed",
        )
        .await;
        crate::daemon::quota_exhausted::clear_quota_exhausted_on_usage(
            state,
            &SessionId(resolved_session_id.clone()),
            event.ts,
            event.status,
            "Authenticated upstream usage observed",
        )
        .await;
        update_runtime_account_login_from_proxy(
            state,
            &resolved_session_id,
            agent_id.as_deref(),
            event.account_login_handle.as_deref(),
            event.account_login_name.as_deref(),
        )
        .await;
        if event.status.is_none_or(|code| (200..300).contains(&code)) {
            let released = state.release_provider_recovery_holds(
                Some(&resolved_session_id),
                event.provider.as_deref(),
                event.account_ref.as_deref(),
            );
            if !released.is_empty() {
                tracing::info!(
                    target: "nexus::delivery",
                    event = "delivery.provider_recovery.released",
                    outcome = "ok",
                    session_id = %resolved_session_id,
                    provider = event.provider.as_deref().unwrap_or(""),
                    account_ref = event.account_ref.as_deref().unwrap_or(""),
                    released_sessions = released.len(),
                    "released provider-recovery prompt holds on successful upstream usage"
                );
            }
        }
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "observed".to_string(),
            confirmed_by: tier,
        });
    }

    if kind == "quota_observed" {
        let window_count = event.windows.as_ref().map_or(0, Vec::len);
        let observed_at = event.ts.unwrap_or_else(nexus_common::now);
        if let Some(windows) = event.windows.as_deref() {
            state.model_reporting.observe_proxy_quota(
                &SessionId(resolved_session_id.clone()),
                event.provider.as_deref(),
                event.account_ref.as_deref(),
                windows,
                observed_at,
            );
        }
        let trace_id = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.quota.observed",
            outcome = "ok",
            trace_id = %trace_id,
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            window_count,
            retry_after_sec = ?event.retry_after_sec,
            "proxy passive quota headers observed"
        );
        crate::daemon::auth_sign_in::clear_sign_in_if_active(
            state,
            &SessionId(resolved_session_id.clone()),
            "Authenticated upstream usage observed",
        )
        .await;
        update_runtime_account_login_from_proxy(
            state,
            &resolved_session_id,
            agent_id.as_deref(),
            event.account_login_handle.as_deref(),
            event.account_login_name.as_deref(),
        )
        .await;
        // Passive quota headers (`quota_observed`) are emitted even on HTTP 429 responses
        // immediately after `proxy_error` (nexus-proxy model-http.mjs:942-968); never clear
        // `quota_exhausted` on passive headers.
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "observed".to_string(),
            confirmed_by: tier,
        });
    }

    let ts = event.ts.unwrap_or_else(nexus_common::now);
    let reason = human_reason(&event);

    // Local per-account concurrency-slot contention is never an upstream provider error,
    // never marks quota_exhausted, and never requeues prompts.
    if is_local_slot_contention(&event) {
        let trace_id = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        let wait_ms = event.wait_ms.or(event.retry_after_ms).unwrap_or(0);
        state
            .activity_liveness
            .record_proxy_request_seen(&resolved_session_id, ts);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.slot.contention",
            outcome = "waiting",
            event_kind = "rate_limit_wait",
            delivery_tier = %tier,
            delivery_state = "waiting",
            trace_id = %trace_id,
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            retry_count = event.retry_count.unwrap_or(0),
            wait_ms = wait_ms,
            retry_after_ms = ?event.retry_after_ms,
            reason = reason.as_deref().unwrap_or("local account concurrency slot busy; retry in 1s"),
            "proxy local concurrency slot contention reported to daemon"
        );
        let mut data = json!({
            "kind": "rate_limit_wait",
            "tier": tier,
            "state": "waiting",
            "sessionId": resolved_session_id,
            "errorKind": "local_contention",
            "localContention": true,
            "ts": ts,
        });
        if let Some(map) = data.as_object_mut() {
            if let Some(aid) = agent_id.as_ref() {
                map.insert("agentId".into(), json!(aid));
            }
            if let Some(cid) = event.client_message_id.as_deref().filter(|s| !s.is_empty()) {
                map.insert("clientMessageId".into(), json!(cid));
            }
            if let Some(provider) = event.provider.as_deref().filter(|s| !s.is_empty()) {
                map.insert("provider".into(), json!(provider));
            }
            if let Some(harness) = event.harness.as_deref().filter(|s| !s.is_empty()) {
                map.insert("harness".into(), json!(harness));
            }
            if let Some(account_ref) = event.account_ref.as_deref().filter(|s| !s.is_empty()) {
                map.insert("accountRef".into(), json!(account_ref));
            }
            if let Some(tid) = event.trace_id.as_deref().filter(|s| !s.is_empty()) {
                map.insert("traceId".into(), json!(tid));
            }
            if let Some(retry_after_ms) = event.retry_after_ms {
                map.insert("retryAfterMs".into(), json!(retry_after_ms));
            }
            if let Some(retry_count) = event.retry_count {
                map.insert("retryCount".into(), json!(retry_count));
            }
            if let Some(w_ms) = event.wait_ms {
                map.insert("waitMs".into(), json!(w_ms));
            }
            if let Some(r) = reason.as_deref() {
                map.insert("reason".into(), json!(r));
            }
        }
        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: SessionId(resolved_session_id.clone()),
                kind: AgentUpdateKind::DeliveryStatus,
                data,
            })
            .await;
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: "waiting".to_string(),
            confirmed_by: tier,
        });
    }

    // Retryable pre-byte 429 on a harness verified to retry rate limits internally is never
    // a failed delivery, does not requeue, and does not mark quota_exhausted.
    if is_retryable_rate_limit_proxy_error(&event) {
        let resolved_sid = SessionId(resolved_session_id.clone());
        let verified_harness = resolve_verified_event_harness(state, &resolved_sid, &event).await;
        if let Some(h) = verified_harness
            .as_deref()
            .filter(|h| harness_self_retries_rate_limit(h))
        {
            let trace_id = event
                .trace_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(nexus_common::new_trace_id);
            state
                .activity_liveness
                .record_proxy_request_seen(&resolved_session_id, ts);
            tracing::info!(
                target: "nexus::proxy",
                event = "proxy.rate_limit.self_retry",
                outcome = "waiting",
                event_kind = kind,
                delivery_tier = %tier,
                delivery_state = "waiting",
                trace_id = %trace_id,
                session_id = %resolved_session_id,
                agent_id = agent_id.as_deref().unwrap_or(""),
                client_message_id = event.client_message_id.as_deref().unwrap_or(""),
                harness = h,
                provider = event.provider.as_deref().unwrap_or(""),
                account_ref = event.account_ref.as_deref().unwrap_or(""),
                status = ?event.status,
                error_kind = event.error_kind.as_deref().unwrap_or("rate_limit"),
                retry_after_ms = ?event.retry_after_ms,
                retry_count = event.retry_count.unwrap_or(0),
                wait_ms = event.wait_ms.unwrap_or(0),
                reason = reason.as_deref().unwrap_or("rate limited; harness retrying"),
                "retryable 429 suppressed for self-retrying harness"
            );
            return Ok(ProxyDeliveryEventAck {
                accepted: true,
                session_id: resolved_session_id,
                state: "waiting".to_string(),
                confirmed_by: tier,
            });
        }
    }

    let delivery_state = match kind {
        "input_seen" => "sent",
        "pact_recorded" => "in_context",
        "rate_limit_wait" => "waiting",
        _ => "failed",
    };

    if kind == "rate_limit_wait" {
        state
            .activity_liveness
            .record_proxy_request_seen(&resolved_session_id, ts);
    } else if kind == "input_seen" {
        // Headless ACP runtimes (such as agy ACP) expose authoritative protocol turn state.
        // Skip latching `proxy_request_started_ms` on out-of-band/auxiliary proxy `input_seen`
        // sightings while the ACP adapter is verified idle so background housekeeping calls
        // cannot hold presence at `busy` (`busy_without_active_turn`) for 15 minutes.
        let resolved_sid = SessionId(resolved_session_id.clone());
        let session_transport = Sessions::new(&state.store)
            .find_by_session_id(&resolved_sid)
            .await
            .ok()
            .flatten()
            .and_then(|row| row.transport);
        if !state.is_acp_session_verified_idle(&resolved_sid, session_transport.as_deref()) {
            state
                .activity_liveness
                .record_proxy_request_seen(&resolved_session_id, ts);
        }
    } else if kind == "proxy_error" {
        state
            .activity_liveness
            .record_proxy_response_completed(&resolved_session_id, ts);
    }

    let mut proxy_error_account_ref: Option<String> = None;
    let mut proxy_error_model: Option<String> = None;
    let mut proxy_error_quota_exhausted = false;
    let mut proxy_error_reset_at: Option<String> = None;
    let mut proxy_error_requeued_command_id: Option<String> = None;
    let mut proxy_error_requeued_client_message_id: Option<String> = None;

    let mut pending_quota_report: Option<crate::daemon::quota_exhausted::QuotaExhaustedInfo> = None;

    if kind == "rate_limit_wait" {
        let trace_id = event
            .trace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(nexus_common::new_trace_id);
        let wait_ms = event.wait_ms.or(event.retry_after_ms).unwrap_or(0);
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.rate_limit.wait",
            outcome = "waiting",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            trace_id = %trace_id,
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            provider = event.provider.as_deref().unwrap_or(""),
            harness = event.harness.as_deref().unwrap_or(""),
            account_ref = event.account_ref.as_deref().unwrap_or(""),
            status = ?event.status,
            retry_count = event.retry_count.unwrap_or(0),
            wait_ms = wait_ms,
            reason = reason.as_deref().unwrap_or("rate limited, waiting 1s"),
            "proxy rate limit wait reported to daemon"
        );
    } else if kind == "proxy_error" {
        let resolved_sid = SessionId(resolved_session_id.clone());
        let harness_label = event
            .harness
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| match event.provider.as_deref() {
                Some("google") | Some("google.cloudcode") => Some("agy"),
                Some("anthropic") => Some("claude"),
                Some("openai") => Some("codex"),
                other => other,
            })
            .unwrap_or("unknown");
        let (agent_name, attr_account_ref, attr_model) =
            crate::daemon::quota_exhausted::resolve_session_attribution(
                state,
                &resolved_sid,
                agent_id.as_deref(),
                harness_label,
                event.account_ref.as_deref(),
                event.model.as_deref(),
            )
            .await;
        let quota_class = crate::daemon::quota_exhausted::classify_proxy_quota_error(
            event.provider.as_deref(),
            event.status,
            event.error_kind.as_deref(),
            event.reason.as_deref(),
        );
        let reset_at = event
            .reason
            .as_deref()
            .and_then(nexus_pty::extract_quota_reset_hint)
            .or_else(|| {
                event
                    .retry_after_ms
                    .map(crate::daemon::quota_exhausted::format_retry_after_hint)
            })
            .or_else(|| {
                event
                    .retry_after_sec
                    .filter(|s| s.is_finite() && *s > 0.0)
                    .map(|s| {
                        crate::daemon::quota_exhausted::format_retry_after_hint((s * 1000.0) as u64)
                    })
            });

        proxy_error_account_ref = attr_account_ref.clone();
        proxy_error_model = attr_model.clone();
        proxy_error_quota_exhausted = quota_class.is_some();
        proxy_error_reset_at = reset_at.clone();
        let error_code = sanitize_error_token(event.error_code.as_deref());
        let stream_close_reason = sanitize_error_token(event.stream_close_reason.as_deref());
        tracing::warn!(
            target: "nexus::delivery",
            event = "delivery.proxy.error",
            outcome = "fail",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent = agent_name.as_deref().unwrap_or(""),
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            harness = harness_label,
            provider = event.provider.as_deref().unwrap_or(""),
            account_ref = attr_account_ref.as_deref().unwrap_or(""),
            model = attr_model.as_deref().unwrap_or(""),
            status = ?event.status,
            error_kind = event.error_kind.as_deref().unwrap_or(""),
            error_code = error_code.unwrap_or(""),
            stream_close_reason = stream_close_reason.unwrap_or(""),
            mid_stream = event.mid_stream.unwrap_or(false),
            bytes_in = ?event.bytes_in,
            reused_socket = ?event.reused_socket,
            quota_exhausted = quota_class.is_some(),
            reset_at = reset_at.as_deref().unwrap_or(""),
            error = reason.as_deref().unwrap_or("upstream proxy error"),
            retry_after_ms = ?event.retry_after_ms,
            retry_count = event.retry_count.unwrap_or(0),
            wait_ms = event.wait_ms.unwrap_or(0),
            "proxy upstream error reported to daemon"
        );
        if quota_class.is_some() {
            pending_quota_report = Some(crate::daemon::quota_exhausted::QuotaExhaustedInfo {
                session_id: resolved_sid.clone(),
                agent_id: agent_id.clone(),
                agent_name,
                harness: harness_label.to_string(),
                provider: event.provider.clone(),
                account_ref: attr_account_ref,
                model: attr_model,
                reset_at,
                retry_after_ms: event.retry_after_ms,
                source: "proxy_error".to_string(),
                reason: reason
                    .clone()
                    .unwrap_or_else(|| "provider quota or rate limit exhausted".to_string()),
                detected_at_ms: ts,
            });
        } else {
            let err_harness = harness_label;
            let resolved_account_ref = match attr_account_ref {
                Some(acc) => Some(acc),
                None => match agent_id.as_deref() {
                    Some(aid) => {
                        crate::daemon::account_launch::lookup_account_ref(
                            &state.store,
                            aid,
                            err_harness,
                        )
                        .await
                    }
                    None => None,
                },
            };
            if let Some(req) = crate::daemon::auth_sign_in::detect_sign_in_required(
                err_harness,
                &resolved_sid,
                agent_id.as_deref(),
                resolved_account_ref.as_deref(),
                event.reason.as_deref(),
                event.status,
                event.error_kind.as_deref(),
            ) {
                let (_, requeued) =
                    crate::daemon::auth_sign_in::report_sign_in_required_for_message(
                        state,
                        req,
                        event.client_message_id.as_deref(),
                    )
                    .await;
                if let Some(requeued) = requeued {
                    proxy_error_requeued_command_id = Some(requeued.command_id);
                    proxy_error_requeued_client_message_id = requeued.client_message_id;
                }
            } else if let Some(failure_class) =
                crate::daemon::proxy_control::route_recovery::classify_proxy_route_failure(
                    event.status,
                    event.error_kind.as_deref(),
                    event.reason.as_deref(),
                )
            {
                crate::daemon::proxy_control::route_recovery::flag_and_schedule_proxy_relaunch(
                    state,
                    resolved_sid.clone(),
                    harness_label.to_string(),
                    failure_class,
                    reason
                        .clone()
                        .unwrap_or_else(|| "proxy rejected or failed for session".to_string()),
                );
            } else if event.mid_stream != Some(true)
                && matches!(
                    event.error_kind.as_deref(),
                    Some("network" | "timeout" | "server_error" | "overload" | "rate_limit")
                )
            {
                // Requeue ONLY on positive correlation to a specific prompt (`client_message_id`)
                // whose delivery is NOT already confirmed (`in_context` / `pact_recorded` /
                // `delivered = true`). Without positive correlation, requeue nothing and log it.
                let correlated_cid = event
                    .client_message_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                match correlated_cid {
                    None => {
                        tracing::info!(
                            target: "nexus::delivery",
                            event = "delivery.provider_error.requeue_skipped",
                            reason = "uncorrelated_missing_client_message_id",
                            session_id = %resolved_session_id,
                            agent_id = agent_id.as_deref().unwrap_or(""),
                            provider = event.provider.as_deref().unwrap_or(""),
                            error_kind = event.error_kind.as_deref().unwrap_or(""),
                            "skipped provider-error prompt requeue: event has no client_message_id correlation"
                        );
                    }
                    Some(cid)
                        if state
                            .delivery_confirmation
                            .is_delivery_confirmed_or_in_context(&resolved_session_id, cid) =>
                    {
                        tracing::info!(
                            target: "nexus::delivery",
                            event = "delivery.provider_error.requeue_skipped",
                            reason = "already_confirmed_in_context",
                            session_id = %resolved_session_id,
                            agent_id = agent_id.as_deref().unwrap_or(""),
                            client_message_id = cid,
                            provider = event.provider.as_deref().unwrap_or(""),
                            error_kind = event.error_kind.as_deref().unwrap_or(""),
                            "skipped provider-error prompt requeue: prompt delivery already confirmed in context"
                        );
                    }
                    Some(cid) => {
                        let hold_reason = reason
                            .clone()
                            .unwrap_or_else(|| "provider error; queued for recovery".to_string());
                        let scope_account_only = event.error_kind.as_deref() == Some("rate_limit");
                        let had_existing_hold = state
                            .provider_recovery_hold_for_session(&resolved_session_id)
                            .is_some();
                        state.hold_prompt_for_provider_recovery(
                            resolved_session_id.clone(),
                            crate::daemon::app::ProviderRecoveryHold {
                                provider: event.provider.clone(),
                                account_ref: resolved_account_ref.clone(),
                                scope_account_only,
                                command_id: None,
                                client_message_id: Some(cid.to_string()),
                                held_at_ms: ts,
                                reason: hold_reason.clone(),
                            },
                        );
                        match nexus_store::repos::CommandIntents::new(&state.store)
                            .requeue_prompt_after_provider_error(
                                &resolved_session_id,
                                agent_id.as_deref(),
                                Some(cid),
                                ts,
                            )
                            .await
                        {
                            Ok(Some(requeued)) => {
                                state.hold_prompt_for_provider_recovery(
                                    resolved_session_id.clone(),
                                    crate::daemon::app::ProviderRecoveryHold {
                                        provider: event.provider.clone(),
                                        account_ref: resolved_account_ref.clone(),
                                        scope_account_only,
                                        command_id: Some(requeued.command_id.clone()),
                                        client_message_id: requeued.client_message_id.clone(),
                                        held_at_ms: ts,
                                        reason: hold_reason,
                                    },
                                );
                                tracing::info!(
                                    target: "nexus::delivery",
                                    event = "delivery.provider_error.requeued",
                                    outcome = "ok",
                                    session_id = %resolved_session_id,
                                    agent_id = agent_id.as_deref().unwrap_or(""),
                                    command_id = %requeued.command_id,
                                    client_message_id = requeued.client_message_id.as_deref().unwrap_or(""),
                                    provider = event.provider.as_deref().unwrap_or(""),
                                    already_pending = requeued.already_pending,
                                    "returned user prompt to pending delivery queue pending provider recovery"
                                );
                                proxy_error_requeued_command_id = Some(requeued.command_id);
                                proxy_error_requeued_client_message_id = requeued.client_message_id;
                            }
                            Ok(None) => {
                                if !had_existing_hold {
                                    state.cancel_provider_recovery_hold(&resolved_session_id);
                                }
                                tracing::info!(
                                    target: "nexus::delivery",
                                    event = "delivery.provider_error.requeue_skipped",
                                    reason = "no_unconfirmed_matching_prompt",
                                    session_id = %resolved_session_id,
                                    agent_id = agent_id.as_deref().unwrap_or(""),
                                    client_message_id = cid,
                                    provider = event.provider.as_deref().unwrap_or(""),
                                    error_kind = event.error_kind.as_deref().unwrap_or(""),
                                    "skipped provider-error prompt requeue: no unconfirmed matching prompt found"
                                );
                            }
                            Err(err) => {
                                if !had_existing_hold {
                                    state.cancel_provider_recovery_hold(&resolved_session_id);
                                }
                                tracing::warn!(
                                    target: "nexus::delivery",
                                    event = "delivery.provider_error.requeue_failed",
                                    session_id = %resolved_session_id,
                                    error = %err,
                                    "failed to return user prompt to pending queue after provider error"
                                );
                            }
                        }
                    }
                }
            }
        }
    } else if kind == "pact_recorded" {
        state
            .delivery_confirmation
            .mark_pact_recorded(&resolved_session_id, event.client_message_id.as_deref());
        if let Some(cid) = event
            .client_message_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let delivered = serde_json::json!({
                "delivered": true,
                "inContext": true,
                "pactRecorded": true,
                "sessionId": resolved_session_id,
                "clientMessageId": cid,
            });
            let _ = nexus_store::repos::CommandIntents::new(&state.store)
                .confirm_prompt_delivered_by_client_message_id(
                    &resolved_session_id,
                    cid,
                    &delivered.to_string(),
                )
                .await;
        }
        let confirm_duration_ms = event.latency_ms.or_else(|| {
            event
                .native_position
                .as_ref()
                .and_then(|pos| pos.ts_ms)
                .map(|origin| ts.saturating_sub(origin).max(0) as u64)
        });
        tracing::info!(
            target: "nexus::delivery",
            event = "delivery.pact.recorded",
            outcome = "ok",
            event_kind = kind,
            delivery_tier = %tier,
            delivery_state = delivery_state,
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            duration_ms = confirm_duration_ms,
            "pact_recorded reported to daemon"
        );
        tracing::info!(
            target: "nexus::delivery",
            event = "delivery.confirm.tier",
            outcome = "ok",
            tier = "pact",
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            session_id = %resolved_session_id,
            agent_id = agent_id.as_deref().unwrap_or(""),
            client_message_id = event.client_message_id.as_deref().unwrap_or(""),
            duration_ms = confirm_duration_ms,
            "delivery confirmed at pact tier"
        );
    } else {
        // Unified delivery-confirmation standard (T-1786): proxy-routed sessions confirm via
        // `delivery_confirmation::confirm_and_emit` so proxy and transcript confirmations emit
        // one canonical `DeliveryStatus` shape (`confirmed: true`, `confirmedBy: "proxy"`,
        // `nativePosition: { tsMs }`).
        state
            .delivery_confirmation
            .set_session_proxy_routed(&resolved_session_id, true);
        let harness_label = event
            .harness
            .as_deref()
            .or(event.provider.as_deref())
            .unwrap_or("unknown");
        let message_id = state
            .delivery_confirmation
            .proxy_message_id(state, &resolved_session_id, &event)
            .await;
        let proxy_position = state.delivery_confirmation.assign_proxy_position(
            &resolved_session_id,
            message_id.as_deref(),
            event.native_position.clone(),
            ts,
        );
        let confirm_input = crate::daemon::delivery_confirmation::DeliveryConfirmationInput {
            harness: harness_label,
            session_id: &resolved_session_id,
            agent_id: agent_id.as_deref(),
            client_message_id: message_id.as_deref(),
            provider: event.provider.as_deref(),
            proxy_routed: true,
            headed: false,
            proxy_input_seen: Some(proxy_position),
            transcript_seen: None,
        };
        let confirm_span = tracing::info_span!(
            target: "nexus::delivery",
            "proxy_confirm",
            trace_id = event.trace_id.as_deref().unwrap_or(""),
            client_message_id = message_id.as_deref().unwrap_or("")
        );
        let confirmed = {
            use tracing::Instrument as _;
            state
                .delivery_confirmation
                .confirm_with_trace(&state.ws, &confirm_input, event.trace_id.as_deref())
                .instrument(confirm_span)
                .await
        };
        if confirmed.is_none() {
            tracing::warn!(
                target: "nexus::delivery",
                session_id = %resolved_session_id,
                "proxy input_seen did not produce a delivery confirmation"
            );
        } else if let Some(cid) = message_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let delivered = serde_json::json!({
                "delivered": true,
                "inContext": true,
                "sessionId": resolved_session_id,
                "clientMessageId": cid,
            });
            let _ = nexus_store::repos::CommandIntents::new(&state.store)
                .confirm_prompt_delivered_by_client_message_id(
                    &resolved_session_id,
                    cid,
                    &delivered.to_string(),
                )
                .await;
        }
        crate::daemon::auth_sign_in::clear_sign_in_if_active(
            state,
            &SessionId(resolved_session_id.clone()),
            "Authenticated upstream request succeeded",
        )
        .await;
        return Ok(ProxyDeliveryEventAck {
            accepted: true,
            session_id: resolved_session_id,
            state: delivery_state.to_string(),
            confirmed_by: tier,
        });
    }

    let mut data = json!({
        "kind": kind,
        "tier": tier,
        "state": delivery_state,
        "sessionId": resolved_session_id,
        "ts": ts,
    });
    if let Some(map) = data.as_object_mut() {
        if let Some(aid) = agent_id.as_ref() {
            map.insert("agentId".into(), json!(aid));
        }
        if let Some(cid) = event
            .client_message_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or(proxy_error_requeued_client_message_id.as_deref())
        {
            map.insert("clientMessageId".into(), json!(cid));
        }
        if let Some(provider) = event.provider.as_deref().filter(|s| !s.is_empty()) {
            map.insert("provider".into(), json!(provider));
        }
        if let Some(harness) = event.harness.as_deref().filter(|s| !s.is_empty()) {
            map.insert("harness".into(), json!(harness));
        }
        if let Some(account_ref) = event.account_ref.as_deref().filter(|s| !s.is_empty()) {
            map.insert("accountRef".into(), json!(account_ref));
        }
        if let Some(trace_id) = event.trace_id.as_deref().filter(|s| !s.is_empty()) {
            map.insert("traceId".into(), json!(trace_id));
        }
        if let Some(status) = event.status {
            map.insert("status".into(), json!(status));
        }
        if let Some(error_kind) = event.error_kind.as_deref().filter(|s| !s.is_empty()) {
            map.insert("errorKind".into(), json!(error_kind));
        }
        if let Some(error_code) = sanitize_error_token(event.error_code.as_deref()) {
            map.insert("errorCode".into(), json!(error_code));
        }
        if let Some(stream_close_reason) =
            sanitize_error_token(event.stream_close_reason.as_deref())
        {
            map.insert("streamCloseReason".into(), json!(stream_close_reason));
        }
        if let Some(bytes_in) = event.bytes_in {
            map.insert("bytesIn".into(), json!(bytes_in));
        }
        if let Some(reused_socket) = event.reused_socket {
            map.insert("reusedSocket".into(), json!(reused_socket));
        }
        if let Some(retry_after_ms) = event.retry_after_ms {
            map.insert("retryAfterMs".into(), json!(retry_after_ms));
        }
        if let Some(retry_count) = event.retry_count {
            map.insert("retryCount".into(), json!(retry_count));
        }
        if let Some(wait_ms) = event.wait_ms {
            map.insert("waitMs".into(), json!(wait_ms));
        }
        if let Some(mid_stream) = event.mid_stream {
            map.insert("midStream".into(), json!(mid_stream));
        }
        if let Some(retries_exhausted) = event.retries_exhausted {
            map.insert("retriesExhausted".into(), json!(retries_exhausted));
        }
        if let Some(cmd_id) = proxy_error_requeued_command_id.as_deref() {
            map.insert("requeued".into(), json!(true));
            map.insert("queuedForProviderRecovery".into(), json!(true));
            map.insert("requeuedCommandId".into(), json!(cmd_id));
        }
        if let Some(r) = reason.as_deref() {
            map.insert("reason".into(), json!(r));
        }
        if let Some(acc) = proxy_error_account_ref.as_deref() {
            map.insert("accountRef".into(), json!(acc));
        }
        if let Some(model) = proxy_error_model.as_deref() {
            map.insert("model".into(), json!(model));
        }
        if proxy_error_quota_exhausted {
            map.insert("quotaExhausted".into(), json!(true));
            if let Some(reset_at) = proxy_error_reset_at.as_deref() {
                map.insert("resetAt".into(), json!(reset_at));
            }
        }
    }

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: SessionId(resolved_session_id.clone()),
            kind: AgentUpdateKind::DeliveryStatus,
            data,
        })
        .await;

    if let Some(quota_info) = pending_quota_report {
        crate::daemon::quota_exhausted::report_quota_exhausted(state, quota_info).await;
    }

    Ok(ProxyDeliveryEventAck {
        accepted: true,
        session_id: resolved_session_id,
        state: delivery_state.to_string(),
        confirmed_by: tier,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{AgentId, Locality, Tier};

    fn sample_event(kind: &str) -> ProxyDeliveryEvent {
        ProxyDeliveryEvent {
            kind: kind.into(),
            tier: Some("proxy".into()),
            agent_id: Some("a_1".into()),
            session_id: Some("s_1".into()),
            client_message_id: Some("cmsg_1".into()),
            provider: Some("anthropic".into()),
            status: if kind == "proxy_error" {
                Some(429)
            } else {
                None
            },
            error_kind: if kind == "proxy_error" {
                Some("rate_limit".into())
            } else {
                None
            },
            retry_after_ms: if kind == "proxy_error" {
                Some(15_000)
            } else {
                None
            },
            reason: None,
            ts: Some(1000),
            ..Default::default()
        }
    }

    #[test]
    fn human_reason_formats_rate_limit_with_retry_after() {
        let ev = sample_event("proxy_error");
        assert_eq!(
            human_reason(&ev).as_deref(),
            Some("anthropic rate limited (429); retry in 15s")
        );
    }

    #[test]
    fn human_reason_returns_none_for_input_seen() {
        let ev = sample_event("input_seen");
        assert_eq!(human_reason(&ev), None);
    }

    #[tokio::test]
    async fn ingest_proxy_event_rejects_non_operator_agent_caller() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
        let agent_caller = Caller {
            agent_id: Some(AgentId("a_rogue".into())),
            session: SessionId("s_agent".into()),
            name: "rogue-agent".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let err = ingest_proxy_event(&state, &agent_caller, sample_event("proxy_error"))
            .await
            .expect_err("agent caller must be rejected");
        assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN);
    }

    include!("../../../tests/unit/proxy_receipt.rs");

    #[tokio::test]
    async fn ingest_proxy_event_emits_delivery_status_on_ws_bus_for_operator() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
        let mut rx = state.ws.subscribe();
        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let ack = ingest_proxy_event(&state, &operator_caller, sample_event("proxy_error"))
            .await
            .expect("local human operator should succeed");
        assert!(ack.accepted);
        assert_eq!(ack.session_id, "s_1");
        assert_eq!(ack.state, "failed");
        let emitted = rx
            .recv()
            .await
            .expect("expected Notification on daemon bus");
        assert_eq!(emitted.method, "agent.update");
        let params = emitted.params.expect("notification params");
        assert_eq!(params["sessionId"], "s_1");
        assert_eq!(params["kind"], "delivery_status");
        assert_eq!(params["data"]["kind"], "proxy_error");
        assert_eq!(params["data"]["status"], 429);
        assert_eq!(params["data"]["retryAfterMs"], 15_000);
    }

    #[tokio::test]
    async fn ingest_proxy_event_emits_in_context_for_pact_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
        let mut rx = state.ws.subscribe();
        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "pact-recorder".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let ev = ProxyDeliveryEvent {
            kind: "pact_recorded".into(),
            tier: None,
            agent_id: Some("a_1".into()),
            session_id: Some("s_1".into()),
            client_message_id: Some("cmsg_pact_1".into()),
            provider: None,
            status: None,
            error_kind: None,
            retry_after_ms: None,
            reason: None,
            ts: Some(2000),
            ..Default::default()
        };
        let ack = ingest_proxy_event(&state, &operator_caller, ev)
            .await
            .expect("pact_recorded should succeed for local operator");
        assert!(ack.accepted);
        assert_eq!(ack.session_id, "s_1");
        assert_eq!(ack.state, "in_context");
        assert_eq!(ack.confirmed_by, "pact");
        let emitted = rx
            .recv()
            .await
            .expect("expected Notification on daemon bus");
        assert_eq!(emitted.method, "agent.update");
        let params = emitted.params.expect("notification params");
        assert_eq!(params["sessionId"], "s_1");
        assert_eq!(params["kind"], "delivery_status");
        assert_eq!(params["data"]["kind"], "pact_recorded");
        assert_eq!(params["data"]["tier"], "pact");
        assert_eq!(params["data"]["state"], "in_context");
        assert_eq!(params["data"]["clientMessageId"], "cmsg_pact_1");
        assert_eq!(params["data"]["ts"], 2000);
    }

    #[tokio::test]
    async fn all_headless_team_proxy_events_populate_context_and_quota_without_terminals() {
        use nexus_contracts::ModelObservationSink;
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        state.model_reporting.initialize().await.unwrap();

        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "nexus-proxy".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        let cases = [
            (
                "a_hl_claude",
                "s_hl_claude",
                "claude",
                "anthropic",
                "acc_claude_hl",
                "claude-opus-4-6",
                1_000_000u64,
                150_000u64,
                50_000u64,
                20_000u64,
                220_000u64,
                "5h",
                35.0,
                18_000u64,
            ),
            (
                "a_hl_agy",
                "s_hl_agy",
                "agy",
                "google",
                "acc_agy_hl",
                "gemini-3.1-pro-high",
                1_048_576u64,
                120_000u64,
                30_000u64,
                0u64,
                120_000u64,
                "5h",
                28.0,
                18_000u64,
            ),
            (
                "a_hl_codex",
                "s_hl_codex",
                "codex",
                "openai",
                "acc_codex_hl",
                "gpt-5.4",
                272_000u64,
                150_000u64,
                120_000u64,
                0u64,
                150_000u64,
                "primary",
                22.0,
                18_000u64,
            ),
        ];

        let mut handles = Vec::new();
        for (
            aid,
            sid,
            harness,
            provider,
            acc_ref,
            model,
            ctx_win,
            inp,
            cache_r,
            cache_w,
            expected_used,
            win_id,
            used_pct,
            win_secs,
        ) in cases
        {
            nexus_store::repos::AgentRuntimes::new(&store)
                .create(nexus_store::repos::NewAgentRuntime {
                    runtime_id: sid.into(),
                    agent_id: aid.into(),
                    harness: harness.into(),
                    cwd: None,
                    transport: Some("acp".into()),
                    presence: Some("online".into()),
                    active: true,
                })
                .await
                .unwrap();

            let profile = nexus_harness_antigravity::native::model_reporting::profile();
            let handle = state
                .model_reporting
                .reserve_native(AgentId(aid.into()), SessionId(sid.into()), &profile)
                .unwrap();
            assert!(state.model_reporting.commit_claim(&handle).await.unwrap());
            assert!(handle.bind_native_root(&format!("native_{sid}")));
            assert!(state
                .model_reporting
                .activate(&handle, &format!("native_{sid}")));

            ingest_proxy_event(
                &state,
                &operator_caller,
                ProxyDeliveryEvent {
                    kind: "usage_observed".into(),
                    lane: Some("analytics".into()),
                    agent_id: Some(aid.into()),
                    session_id: Some(sid.into()),
                    provider: Some(provider.into()),
                    harness: Some(harness.into()),
                    account_ref: Some(acc_ref.into()),
                    model: Some(model.into()),
                    context_window_tokens: Some(ctx_win),
                    status: Some(200),
                    latency_ms: Some(120),
                    input_tokens: Some(inp),
                    output_tokens: Some(1_000),
                    cache_read_tokens: Some(cache_r),
                    cache_creation_tokens: Some(cache_w),
                    ts: Some(1_750_000_000_000),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

            ingest_proxy_event(
                &state,
                &operator_caller,
                ProxyDeliveryEvent {
                    kind: "quota_observed".into(),
                    lane: Some("analytics".into()),
                    agent_id: Some(aid.into()),
                    session_id: Some(sid.into()),
                    provider: Some(provider.into()),
                    harness: Some(harness.into()),
                    account_ref: Some(acc_ref.into()),
                    windows: Some(vec![json!({
                        "window": win_id,
                        "usedPercent": used_pct,
                        "resetsAtUnixSec": 1_800_003_600,
                        "windowSeconds": win_secs,
                    })]),
                    ts: Some(1_750_000_001_000),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

            let mut report_opt = None;
            for _ in 0..40 {
                let row = nexus_store::repos::AgentRuntimes::new(&store)
                    .find_by_runtime_id(sid)
                    .await
                    .unwrap()
                    .unwrap();
                if let Some(parsed) = row.model_report {
                    let ctx_ok = parsed
                        .telemetry
                        .as_ref()
                        .is_some_and(|t| t.context.observation.is_some());
                    let quota_ok = parsed
                        .telemetry
                        .as_ref()
                        .is_some_and(|t| t.quota.observation.is_some());
                    if ctx_ok && quota_ok {
                        report_opt = Some(parsed);
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let report = report_opt
                .expect("expected persisted context + quota telemetry for headless runtime");
            let telemetry = report.telemetry.as_ref().unwrap();
            let ctx = telemetry.context.observation.as_ref().unwrap();
            assert_eq!(
                ctx.effective_capacity_tokens.as_ref().unwrap().value.get(),
                ctx_win
            );
            assert_eq!(ctx.used_tokens.as_ref().unwrap().value.get(), expected_used);
            assert!(ctx.remaining_percent.is_some());
            if harness == "codex" {
                // 150k / 272k = ~55% used -> 45% remaining (must NOT double-count 120k cached tokens!)
                assert_eq!(ctx.remaining_percent.as_ref().unwrap().value.get(), 45.0);
            }

            let quota = telemetry.quota.observation.as_ref().unwrap();
            assert_eq!(telemetry.quota.account_ref.as_deref(), Some(acc_ref));
            assert_eq!(quota.windows.len(), 1);
            assert_eq!(quota.windows[0].window_id.as_str(), win_id);

            // Verify subsequent used-only native update preserves effective_capacity_tokens
            if harness == "agy" {
                let planner_usage =
                    nexus_harness_antigravity::native::model_reporting::AntigravityResponseUsage {
                        input_tokens: 200_000,
                        output_tokens: 500,
                        cache_read_tokens: Some(100_000),
                    };
                let ctx_upd = planner_usage
                    .context_update(&format!("native_{sid}"), 1_750_000_002_000)
                    .unwrap();
                assert!(handle.observe_telemetry(ctx_upd));
                let mut preserved = false;
                for _ in 0..40 {
                    let row = nexus_store::repos::AgentRuntimes::new(&store)
                        .find_by_runtime_id(sid)
                        .await
                        .unwrap()
                        .unwrap();
                    if let Some(parsed) = row.model_report {
                        if let Some(c) = parsed
                            .telemetry
                            .as_ref()
                            .and_then(|t| t.context.observation.as_ref())
                        {
                            if c.used_tokens.as_ref().map(|u| u.value.get()) == Some(300_000) {
                                assert_eq!(
                                    c.effective_capacity_tokens.as_ref().unwrap().value.get(),
                                    1_048_576,
                                    "PLANNER_RESPONSE must preserve previously observed capacity"
                                );
                                assert!(c.remaining_percent.is_some());
                                preserved = true;
                                break;
                            }
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                assert!(preserved, "expected PLANNER_RESPONSE to preserve capacity");
            }

            handles.push(handle);
        }

        // Over-full proxy observation clamps remaining_percent to 0% rather than dropping it
        ingest_proxy_event(
            &state,
            &operator_caller,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                lane: Some("analytics".into()),
                agent_id: Some("a_hl_codex".into()),
                session_id: Some("s_hl_codex".into()),
                provider: Some("openai".into()),
                harness: Some("codex".into()),
                model: Some("gpt-5.4".into()),
                context_window_tokens: Some(272_000),
                input_tokens: Some(300_000),
                output_tokens: Some(500),
                ts: Some(1_750_000_005_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut clamped_zero = false;
        for _ in 0..40 {
            let row = nexus_store::repos::AgentRuntimes::new(&store)
                .find_by_runtime_id("s_hl_codex")
                .await
                .unwrap()
                .unwrap();
            if let Some(parsed) = row.model_report {
                if let Some(c) = parsed
                    .telemetry
                    .as_ref()
                    .and_then(|t| t.context.observation.as_ref())
                {
                    if c.used_tokens.as_ref().map(|u| u.value.get()) == Some(300_000) {
                        assert_eq!(c.remaining_tokens.as_ref().unwrap().value.get(), 0);
                        assert_eq!(c.remaining_percent.as_ref().unwrap().value.get(), 0.0);
                        clamped_zero = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(
            clamped_zero,
            "expected over-full proxy observation to clamp remaining_percent to 0%"
        );
        drop(handles);
    }

    #[tokio::test]
    async fn proxy_context_never_clobbers_authoritative_native_observation_and_enriches_missing_capacity(
    ) {
        use nexus_contracts::ModelObservationSink;
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        state.model_reporting.initialize().await.unwrap();

        let op = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "nexus-proxy".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        // 1) Runtime with authoritative native statusLine context (20% remaining, 180k used)
        // must NOT be overwritten by a small auxiliary/subagent proxy call (e.g. 1.5k Haiku call).
        nexus_store::repos::AgentRuntimes::new(&store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: "s_native_guard".into(),
                agent_id: "a_native_guard".into(),
                harness: "agy".into(),
                cwd: None,
                transport: Some("pty".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        let profile = nexus_harness_antigravity::native::model_reporting::profile();
        let h_guard = state
            .model_reporting
            .reserve_native(
                AgentId("a_native_guard".into()),
                SessionId("s_native_guard".into()),
                &profile,
            )
            .unwrap();
        assert!(state.model_reporting.commit_claim(&h_guard).await.unwrap());
        assert!(h_guard.bind_native_root("conv_guard"));
        assert!(state.model_reporting.activate(&h_guard, "conv_guard"));

        let snap = nexus_harness_antigravity::native::statusline::AntigravityStatuslineSnapshot {
            observed_at: 1_750_000_000_000,
            payload: json!({
                "conversation_id": "conv_guard",
                "context_window": {
                    "context_window_size": 200_000,
                    "used_percentage": 80.0,
                    "remaining_percentage": 20.0,
                    "current_usage": { "input_tokens": 160_000 }
                }
            }),
        };
        let obs =
            nexus_harness_antigravity::native::statusline::decode_context(&snap, "conv_guard")
                .unwrap()
                .unwrap();
        assert!(h_guard.observe_telemetry(
            nexus_contracts::telemetry::NativeTelemetryUpdate::Context {
                native_session_id: "conv_guard".into(),
                value: nexus_contracts::telemetry::NativeTelemetryValue::Observed(obs),
            }
        ));

        // Auxiliary 1.5k proxy call arrives on the same session route — must NOT clobber native 20%!
        ingest_proxy_event(
            &state,
            &op,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                lane: Some("analytics".into()),
                agent_id: Some("a_native_guard".into()),
                session_id: Some("s_native_guard".into()),
                provider: Some("anthropic".into()),
                harness: Some("claude".into()),
                model: Some("claude-haiku-4-5".into()),
                context_window_tokens: Some(200_000),
                input_tokens: Some(1_500),
                output_tokens: Some(50),
                ts: Some(1_750_000_001_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut verified_guard = false;
        for _ in 0..40 {
            let row = nexus_store::repos::AgentRuntimes::new(&store)
                .find_by_runtime_id("s_native_guard")
                .await
                .unwrap()
                .unwrap();
            if let Some(c) = row
                .model_report
                .and_then(|r| r.telemetry)
                .and_then(|t| t.context.observation)
            {
                assert_eq!(c.used_tokens.as_ref().unwrap().value.get(), 160_000);
                assert_eq!(c.remaining_percent.as_ref().unwrap().value.get(), 20.0);
                assert_ne!(c.metadata.source.as_str(), "nexus.proxy.usage");
                verified_guard = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(verified_guard);

        // 2) Native used-only observation (PLANNER_RESPONSE before fetchAvailableModels) gets
        // enriched with effective_capacity_tokens + derived remaining_percent without clobbering used_tokens.
        nexus_store::repos::AgentRuntimes::new(&store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: "s_native_enrich".into(),
                agent_id: "a_native_enrich".into(),
                harness: "agy".into(),
                cwd: None,
                transport: Some("pty".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        let h_enrich = state
            .model_reporting
            .reserve_native(
                AgentId("a_native_enrich".into()),
                SessionId("s_native_enrich".into()),
                &profile,
            )
            .unwrap();
        assert!(state.model_reporting.commit_claim(&h_enrich).await.unwrap());
        assert!(h_enrich.bind_native_root("conv_enrich"));
        assert!(state.model_reporting.activate(&h_enrich, "conv_enrich"));

        let planner_usage =
            nexus_harness_antigravity::native::model_reporting::AntigravityResponseUsage {
                input_tokens: 200_000,
                output_tokens: 500,
                cache_read_tokens: None,
            };
        let ctx_upd = planner_usage
            .context_update("conv_enrich", 1_750_000_002_000)
            .unwrap();
        assert!(h_enrich.observe_telemetry(ctx_upd));

        // Proxy arrives carrying fetchAvailableModels capacity=1_048_576 alongside a small 2k call:
        // must enrich capacity to 1_048_576 and keep native used=200_000 (remaining_percent=81.0).
        ingest_proxy_event(
            &state,
            &op,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                lane: Some("analytics".into()),
                agent_id: Some("a_native_enrich".into()),
                session_id: Some("s_native_enrich".into()),
                provider: Some("google".into()),
                harness: Some("agy".into()),
                model: Some("gemini-3.1-pro-high".into()),
                context_window_tokens: Some(1_048_576),
                input_tokens: Some(2_000),
                output_tokens: Some(50),
                ts: Some(1_750_000_003_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut verified_enrich = false;
        for _ in 0..40 {
            let row = nexus_store::repos::AgentRuntimes::new(&store)
                .find_by_runtime_id("s_native_enrich")
                .await
                .unwrap()
                .unwrap();
            if let Some(c) = row
                .model_report
                .and_then(|r| r.telemetry)
                .and_then(|t| t.context.observation)
            {
                if c.effective_capacity_tokens.is_some() {
                    assert_eq!(
                        c.effective_capacity_tokens.as_ref().unwrap().value.get(),
                        1_048_576
                    );
                    assert_eq!(c.used_tokens.as_ref().unwrap().value.get(), 200_000);
                    assert_eq!(c.remaining_percent.as_ref().unwrap().value.get(), 81.0);
                    assert_eq!(
                        c.metadata.source.as_str(),
                        "antigravity.transcript.planner.context"
                    );
                    verified_enrich = true;
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(
            verified_enrich,
            "expected proxy contextWindowTokens to enrich native used-only observation"
        );
        drop(h_guard);
        drop(h_enrich);
    }

    #[test]
    fn proxy_prompt_occupancy_tokens_respects_provider_cache_inclusivity() {
        // Anthropic: input excludes cache_read and cache_creation -> additive
        assert_eq!(
            proxy_prompt_occupancy_tokens(
                Some("anthropic"),
                Some("claude"),
                Some(100_000),
                Some(40_000),
                Some(10_000)
            ),
            150_000
        );
        // OpenAI / Codex: input_tokens already includes cached_tokens -> never double-count
        assert_eq!(
            proxy_prompt_occupancy_tokens(
                Some("openai"),
                Some("codex"),
                Some(150_000),
                Some(120_000),
                Some(0)
            ),
            150_000
        );
        // Google / Antigravity: promptTokenCount already includes cachedContentTokenCount -> never double-count
        assert_eq!(
            proxy_prompt_occupancy_tokens(
                Some("google"),
                Some("agy"),
                Some(120_000),
                Some(30_000),
                Some(0)
            ),
            120_000
        );
    }

    #[tokio::test]
    async fn auxiliary_proxy_model_ignored_for_context_and_never_sets_context_model() {
        use nexus_contracts::ModelObservationSink;
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        state.model_reporting.initialize().await.unwrap();

        let op = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        nexus_store::repos::AgentRuntimes::new(&store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: "s_rover_side".into(),
                agent_id: "a_rover_side".into(),
                harness: "agy".into(),
                cwd: None,
                transport: Some("acp".into()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        let profile = nexus_agent::adapter::NativeModelReportingProfile::new(
            nexus_contracts::ModelReportBackend::new("antigravity.acp").unwrap(),
            nexus_contracts::ModelEvidenceCapability::Supported,
            nexus_contracts::ModelEvidenceCapability::Unverified,
            nexus_contracts::ModelEvidenceCapability::Unverified,
        )
        .unwrap();
        let h_agy = state
            .model_reporting
            .reserve_native(
                AgentId("a_rover_side".into()),
                SessionId("s_rover_side".into()),
                &profile,
            )
            .unwrap();
        assert!(state.model_reporting.commit_claim(&h_agy).await.unwrap());
        assert!(h_agy.bind_native_root("conv_rover_side"));
        assert!(state.model_reporting.activate(&h_agy, "conv_rover_side"));
        assert!(
            h_agy.observe(nexus_contracts::model_report::NativeModelUpdate {
                native_session_id: "conv_rover_side".into(),
                field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                value: nexus_contracts::model_report::ModelEvidenceValue::Observed(
                    nexus_contracts::ModelObservation {
                        model_id: "gemini-4-neon".into(),
                        provider_id: None,
                        source: nexus_contracts::ModelObservationSource::new(
                            "antigravity.acp.config_options",
                        )
                        .unwrap(),
                        observed_at: 1_750_000_000_000,
                        native_session_id: Some("conv_rover_side".into()),
                        native_turn_id: None,
                        native_message_id: None,
                        native_reported_at: None,
                    },
                ),
            })
        );

        // Main selected-model call updates context occupancy (and never stamps obs.model).
        ingest_proxy_event(
            &state,
            &op,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                lane: Some("analytics".into()),
                agent_id: Some("a_rover_side".into()),
                session_id: Some("s_rover_side".into()),
                provider: Some("google".into()),
                harness: Some("agy".into()),
                model: Some("gemini-4-neon".into()),
                context_window_tokens: Some(1_048_576),
                input_tokens: Some(418_000),
                output_tokens: Some(300),
                cache_read_tokens: Some(415_000),
                ts: Some(1_750_000_001_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // Auxiliary Hydrogen side call (3,854 tokens) MUST be ignored by ModelReporting
        // so it neither overwrites displayed model nor clobbers the 418k context ring.
        ingest_proxy_event(
            &state,
            &op,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                lane: Some("analytics".into()),
                agent_id: Some("a_rover_side".into()),
                session_id: Some("s_rover_side".into()),
                provider: Some("google".into()),
                harness: Some("agy".into()),
                model: Some("gemini-4-hydrogen".into()),
                context_window_tokens: Some(1_048_576),
                input_tokens: Some(3_854),
                output_tokens: Some(200),
                ts: Some(1_750_000_002_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut verified = false;
        for _ in 0..40 {
            let row = nexus_store::repos::AgentRuntimes::new(&store)
                .find_by_runtime_id("s_rover_side")
                .await
                .unwrap()
                .unwrap();
            if let Some(report) = row.model_report {
                if let Some(c) = report.telemetry.and_then(|t| t.context.observation) {
                    assert!(
                        c.model.is_none(),
                        "per-call proxy model must never leak into ContextObservation.model"
                    );
                    assert_eq!(c.used_tokens.as_ref().unwrap().value.get(), 418_000);
                    match report.configured {
                        nexus_contracts::model_report::ModelEvidenceSlot::Observed {
                            observation,
                            ..
                        } => assert_eq!(observation.model_id, "gemini-4-neon"),
                        other => panic!("expected configured gemini-4-neon, got {other:?}"),
                    }
                    verified = true;
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(
            verified,
            "expected Neon context preserved and Hydrogen side call ignored"
        );

        // Verify cross-harness model matching helper for agy, Claude, and Codex.
        use crate::daemon::model_reporting::proxy_model_matches_selected;
        assert!(proxy_model_matches_selected(
            "gemini-4-neon-medium",
            "gemini-4-neon"
        ));
        assert!(!proxy_model_matches_selected(
            "gemini-4-neon-medium",
            "gemini-4-hydrogen"
        ));
        assert!(proxy_model_matches_selected("opus", "claude-opus-5-5"));
        assert!(!proxy_model_matches_selected(
            "claude-opus-5-5",
            "claude-haiku-4-5"
        ));
        assert!(!proxy_model_matches_selected("opus", "claude-haiku-4-5"));
        assert!(proxy_model_matches_selected(
            "gpt-6.3-astra",
            "openai/gpt-6.3-astra"
        ));
        assert!(!proxy_model_matches_selected("gpt-6.3-astra", "gpt-5-mini"));
        assert!(!proxy_model_matches_selected("gpt-5.4", "gpt-5.4-mini"));
        drop(h_agy);
    }

    #[test]
    fn human_reason_formats_rate_limit_wait_seconds() {
        let ev = ProxyDeliveryEvent {
            kind: "rate_limit_wait".into(),
            wait_ms: Some(4_200),
            ..Default::default()
        };
        assert_eq!(
            human_reason(&ev).as_deref(),
            Some("rate limited, waiting 5s")
        );
    }

    #[tokio::test]
    async fn ingest_proxy_event_emits_waiting_delivery_status_for_rate_limit_wait() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
        let mut rx = state.ws.subscribe();
        let operator_caller = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let ev = ProxyDeliveryEvent {
            kind: "rate_limit_wait".into(),
            lane: Some("delivery".into()),
            tier: Some("proxy".into()),
            agent_id: Some("a_agy_1".into()),
            session_id: Some("s_agy_1".into()),
            provider: Some("google".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_shared_agy".into()),
            status: Some(429),
            error_kind: Some("rate_limit".into()),
            retry_after_ms: Some(3_000),
            retry_count: Some(1),
            wait_ms: Some(3_000),
            reason: Some("rate limited, waiting 3s".into()),
            trace_id: Some("tr_t1924_wait".into()),
            ts: Some(2_000),
            ..Default::default()
        };
        let ack = ingest_proxy_event(&state, &operator_caller, ev)
            .await
            .expect("rate_limit_wait should succeed for local operator");
        assert!(ack.accepted);
        assert_eq!(ack.session_id, "s_agy_1");
        assert_eq!(ack.state, "waiting");

        let emitted = rx
            .recv()
            .await
            .expect("expected Notification on daemon bus");
        assert_eq!(emitted.method, "agent.update");
        let params = emitted.params.expect("notification params");
        assert_eq!(params["sessionId"], "s_agy_1");
        assert_eq!(params["kind"], "delivery_status");
        assert_eq!(params["data"]["kind"], "rate_limit_wait");
        assert_eq!(params["data"]["state"], "waiting");
        assert_eq!(params["data"]["reason"], "rate limited, waiting 3s");
        assert_eq!(params["data"]["waitMs"], 3_000);
        assert_eq!(params["data"]["retryCount"], 1);
        assert_eq!(params["data"]["accountRef"], "acc_shared_agy");
        assert_eq!(params["data"]["traceId"], "tr_t1924_wait");
    }

    #[tokio::test]
    async fn ingest_proxy_event_rejects_non_operator_on_rate_limit_wait() {
        let dir = tempfile::tempdir().unwrap();
        let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
        let agent_caller = Caller {
            agent_id: Some(AgentId("a_rogue".into())),
            session: SessionId("s_agent".into()),
            name: "rogue-agent".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let err = ingest_proxy_event(
            &state,
            &agent_caller,
            ProxyDeliveryEvent {
                kind: "rate_limit_wait".into(),
                session_id: Some("s_agy_1".into()),
                wait_ms: Some(2_000),
                ..Default::default()
            },
        )
        .await
        .expect_err("non-operator must be rejected");
        assert_eq!(err.code, nexus_contracts::codes::FORBIDDEN);
    }

    async fn seed_test_session(
        store: &nexus_store::Store,
        agent_id: &str,
        session_id: &str,
        name: &str,
        harness: &str,
        transport: &str,
    ) {
        nexus_store::repos::Agents::new(store)
            .create(nexus_store::repos::NewAgent {
                agent_id: agent_id.into(),
                project: "default".into(),
                name: Some(name.into()),
                default_harness: Some(harness.into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        nexus_store::repos::AgentRuntimes::new(store)
            .create(nexus_store::repos::NewAgentRuntime {
                runtime_id: session_id.into(),
                agent_id: agent_id.into(),
                harness: harness.into(),
                cwd: Some("/tmp".into()),
                transport: Some(transport.into()),
                presence: Some("busy".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(store)
            .create(nexus_store::repos::NewSession {
                session_id: SessionId(session_id.into()),
                kind: "agent".into(),
                name: Some(name.into()),
                project: "default".into(),
                client_key: None,
                agent: Some(harness.into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                cwd: Some("/tmp".into()),
                transport: Some(transport.into()),
            })
            .await
            .unwrap();
        Sessions::new(store)
            .set_agent_id(&SessionId(session_id.into()), agent_id)
            .await
            .unwrap();
        Sessions::new(store)
            .set_presence(
                &SessionId(session_id.into()),
                nexus_contracts::enums::Presence::Busy,
            )
            .await
            .unwrap();
    }

    #[test]
    fn self_retry_rate_limit_matrix_matches_verified_harnesses() {
        assert!(harness_self_retries_rate_limit("claude"));
        assert!(harness_self_retries_rate_limit("claude-code"));
        assert!(harness_self_retries_rate_limit("Claude"));
        assert!(harness_self_retries_rate_limit("codex"));
        assert!(!harness_self_retries_rate_limit("agy"));
        assert!(!harness_self_retries_rate_limit("antigravity"));
        assert!(!harness_self_retries_rate_limit("opencode"));
        assert!(!harness_self_retries_rate_limit("hermes"));
        assert!(!harness_self_retries_rate_limit("pi"));
        assert!(!harness_self_retries_rate_limit(""));
        assert!(!harness_self_retries_rate_limit("unknown"));
    }

    #[tokio::test]
    async fn retryable_429_on_self_retrying_harnesses_is_not_failed_not_requeued_not_quota_exhausted(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        let operator = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        for (harness, provider, transport, pass_harness_on_event) in [
            ("claude", "anthropic", "pty", true),
            ("claude", "anthropic", "acp", true),
            ("claude", "anthropic", "pty", false),
            ("codex", "openai", "pty", true),
            ("codex", "openai", "acp", true),
        ] {
            let sid_str = format!(
                "s_self_retry_{harness}_{transport}_{}",
                if pass_harness_on_event {
                    "explicit"
                } else {
                    "db"
                }
            );
            let aid_str = format!("a_{sid_str}");
            let cid = format!("cmsg_{sid_str}");
            let cmd_id = format!("cmd_{sid_str}");
            let sid = SessionId(sid_str.clone());

            seed_test_session(&store, &aid_str, &sid_str, &sid_str, harness, transport).await;

            let commands = nexus_store::repos::CommandIntents::new(&store);
            commands
                .insert_pending(nexus_store::repos::NewCommandIntent {
                    command_id: cmd_id.clone(),
                    kind: nexus_store::command_kinds::harness::PROMPT.into(),
                    project: "default".into(),
                    caller_name: "operator".into(),
                    caller_session_id: None,
                    caller_agent_id: None,
                    caller_runtime_id: None,
                    caller_client_key: None,
                    caller_principal_id: None,
                    caller_kind: Some("human".into()),
                    caller_tier: Some("admin".into()),
                    idempotency_key: Some(cid.clone()),
                    request_json: json!({
                        "name": sid_str,
                        "agentId": aid_str,
                        "expectedSessionId": sid_str,
                        "clientMessageId": cid,
                        "message": "keep going"
                    })
                    .to_string(),
                    created_at: 1_000,
                })
                .await
                .unwrap();
            commands
                .mark_done(
                    &cmd_id,
                    &json!({"delivered": false, "accepted": true, "receipt": "transport_written", "sessionId": sid_str, "clientMessageId": cid}).to_string(),
                    1_100,
                )
                .await
                .unwrap();

            let mut rx = state.ws.subscribe();
            let reason = format!("{provider} rate limited (429); retry in 1s");
            let ack = ingest_proxy_event(
                &state,
                &operator,
                ProxyDeliveryEvent {
                    kind: "proxy_error".into(),
                    tier: Some("proxy".into()),
                    agent_id: Some(aid_str.clone()),
                    session_id: Some(sid_str.clone()),
                    client_message_id: Some(cid.clone()),
                    provider: Some(provider.into()),
                    harness: if pass_harness_on_event {
                        Some(harness.into())
                    } else {
                        None
                    },
                    status: Some(429),
                    error_kind: Some("rate_limit".into()),
                    retry_after_ms: Some(1_000),
                    retry_count: Some(0),
                    wait_ms: Some(30_000),
                    mid_stream: Some(false),
                    retries_exhausted: Some(false),
                    reason: Some(reason),
                    ts: Some(2_000),
                    ..Default::default()
                },
            )
            .await
            .expect("retryable 429 must be accepted");

            assert!(ack.accepted);
            assert_eq!(
                ack.state, "waiting",
                "self-retrying harness ({harness}/{transport}) must not report failed state"
            );
            assert!(
                rx.try_recv().is_err(),
                "self-retrying harness ({harness}/{transport}) must not emit a failed WS delivery event"
            );
            assert!(
                crate::daemon::quota_exhausted::active_for_session(&sid).is_none(),
                "retryable 429 on {harness}/{transport} must not mark quota_exhausted"
            );
            assert!(
                !state.is_prompt_retry_held(&sid),
                "retryable 429 on {harness}/{transport} must not place a provider recovery hold"
            );
            assert_eq!(
                commands.get(&cmd_id).await.unwrap().unwrap().status,
                "done",
                "retryable 429 on {harness}/{transport} must not requeue the prompt"
            );
            let srow = Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap();
            assert_ne!(srow.presence.as_deref(), Some("quota_exhausted"));
        }
    }

    #[tokio::test]
    async fn local_slot_contention_never_fails_or_sets_quota_even_for_unverified_harness() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        let operator = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };
        let sid = SessionId("s_agy_local_slot".into());
        seed_test_session(
            &store,
            "a_agy_local_slot",
            &sid.0,
            "agy-local-slot",
            "agy",
            "acp",
        )
        .await;

        let mut rx = state.ws.subscribe();
        let ack = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "rate_limit_wait".into(),
                tier: Some("proxy".into()),
                agent_id: Some("a_agy_local_slot".into()),
                session_id: Some(sid.0.clone()),
                provider: Some("google".into()),
                harness: Some("agy".into()),
                status: None,
                error_kind: Some("local_contention".into()),
                local_contention: Some(true),
                retry_after_ms: Some(1_000),
                retry_count: Some(0),
                wait_ms: Some(30_000),
                reason: Some("local account concurrency slot busy; retry in 1s".into()),
                ts: Some(3_000),
                ..Default::default()
            },
        )
        .await
        .expect("local contention event must succeed");

        assert_eq!(ack.state, "waiting");
        assert!(crate::daemon::quota_exhausted::active_for_session(&sid).is_none());
        let emitted = rx.recv().await.expect("expected waiting notification");
        let params = emitted.params.expect("params");
        assert_eq!(params["data"]["kind"], "rate_limit_wait");
        assert_eq!(params["data"]["state"], "waiting");
        assert_eq!(params["data"]["errorKind"], "local_contention");
        assert_eq!(params["data"]["localContention"], true);
    }

    #[tokio::test]
    async fn hard_quota_mid_stream_and_unverified_harness_429_still_report_failed() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        let operator = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        // 1. Hard quota exhaustion on Claude still marks quota_exhausted and fails.
        let sid_quota = SessionId("s_claude_hard_quota".into());
        seed_test_session(
            &store,
            "a_claude_quota",
            &sid_quota.0,
            "claude-quota",
            "claude",
            "pty",
        )
        .await;
        let ack_quota = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some("a_claude_quota".into()),
                session_id: Some(sid_quota.0.clone()),
                provider: Some("anthropic".into()),
                harness: Some("claude".into()),
                status: Some(429),
                error_kind: Some("rate_limit".into()),
                reason: Some(
                    "Anthropic 5-hour usage limit reached; quota exhausted, resets at 6:00 PM"
                        .into(),
                ),
                ts: Some(4_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(ack_quota.state, "failed");
        assert!(crate::daemon::quota_exhausted::active_for_session(&sid_quota).is_some());
        crate::daemon::quota_exhausted::clear_tracked_only(&sid_quota);

        // 2. Mid-stream failure on Claude still reports failed.
        let sid_mid = SessionId("s_claude_midstream".into());
        let mut rx_mid = state.ws.subscribe();
        let ack_mid = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                session_id: Some(sid_mid.0.clone()),
                provider: Some("anthropic".into()),
                harness: Some("claude".into()),
                status: Some(429),
                error_kind: Some("rate_limit".into()),
                mid_stream: Some(true),
                ts: Some(4_100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(ack_mid.state, "failed");
        let emitted_mid = rx_mid.recv().await.expect("expected mid-stream WS failure");
        assert_eq!(emitted_mid.params.unwrap()["data"]["midStream"], true);
        crate::daemon::quota_exhausted::clear_tracked_only(&sid_mid);

        // 3. Unverified harness (agy) keeps existing upstream 429 behavior unchanged.
        let sid_agy = SessionId("s_agy_upstream_429".into());
        seed_test_session(&store, "a_agy_429", &sid_agy.0, "agy-429", "agy", "acp").await;
        let ack_agy = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some("a_agy_429".into()),
                session_id: Some(sid_agy.0.clone()),
                provider: Some("google".into()),
                harness: Some("agy".into()),
                status: Some(429),
                error_kind: Some("rate_limit".into()),
                retry_after_ms: Some(1_000),
                ts: Some(4_200),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(ack_agy.state, "failed");
        assert!(crate::daemon::quota_exhausted::active_for_session(&sid_agy).is_some());
        crate::daemon::quota_exhausted::clear_tracked_only(&sid_agy);
    }

    #[tokio::test]
    async fn proxy_error_propagates_sanitized_error_code_and_stream_close_reason() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let state = AppState::wire(store.clone(), &nexus_common::Config::default());
        let operator = Caller {
            agent_id: None,
            session: SessionId("s_op".into()),
            name: "operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: None,
            principal_id: None,
        };

        let sid = SessionId("s_codex_midstream_errcode".into());
        seed_test_session(&store, "a_codex_mid", &sid.0, "codex-mid", "codex", "acp").await;
        let mut rx = state.ws.subscribe();

        let ack = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some("a_codex_mid".into()),
                session_id: Some(sid.0.clone()),
                provider: Some("openai".into()),
                harness: Some("codex".into()),
                error_kind: Some("network".into()),
                error_code: Some("ECONNRESET".into()),
                stream_close_reason: Some("upstream_premature_close".into()),
                mid_stream: Some(true),
                bytes_in: Some(1_024),
                reused_socket: Some(false),
                ts: Some(5_000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(ack.state, "failed");
        let emitted = rx.recv().await.expect("expected WS delivery_status update");
        let data = &emitted.params.unwrap()["data"];
        assert_eq!(data["errorKind"], "network");
        assert_eq!(data["errorCode"], "ECONNRESET");
        assert_eq!(data["streamCloseReason"], "upstream_premature_close");
        assert_eq!(data["midStream"], true);
        assert_eq!(data["bytesIn"], 1_024);
        assert_eq!(data["reusedSocket"], false);

        // Unsafe characters in errorCode / streamCloseReason are dropped.
        let ack_bad = ingest_proxy_event(
            &state,
            &operator,
            ProxyDeliveryEvent {
                kind: "proxy_error".into(),
                agent_id: Some("a_codex_mid".into()),
                session_id: Some(sid.0.clone()),
                provider: Some("openai".into()),
                harness: Some("codex".into()),
                error_kind: Some("network".into()),
                error_code: Some("ECONNRESET sk-secret\n".into()),
                stream_close_reason: Some("bad reason with spaces".into()),
                mid_stream: Some(true),
                ts: Some(5_100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(ack_bad.state, "failed");
        let emitted_bad = rx.recv().await.expect("expected WS update");
        let bad_data = &emitted_bad.params.unwrap()["data"];
        assert!(bad_data.get("errorCode").is_none());
        assert!(bad_data.get("streamCloseReason").is_none());
    }
}
