//! Quota and rate-limit exhaustion tracking and attribution (T-1864).
//!
//! Unifies two authoritative sources of quota/rate-limit exhaustion across `agy`, `claude`, and
//! `codex`:
//! 1. Headed TUI screen detection (`nexus_pty::TuiSubmitStrategy::detect_quota_exhausted` and
//!    `nexus_pty::detect_codex_quota_screen`), extracting reset time when shown.
//! 2. Proxy upstream error attribution (`proxy_error` 429 / `rate_limit` / `RESOURCE_EXHAUSTED` /
//!    Google provider quota errors), attributing the failure to `account_ref` and `model`.
//!
//! Whenever quota exhaustion is detected:
//! - Session and runtime presence transition to `Presence::QuotaExhausted` (`"quota_exhausted"`),
//!   NEVER `"busy"`.
//! - A structured `warn` log (`agent.quota_exhausted`) is emitted with account, model, and reset
//!   time when known.
//! - `WsEvent::AgentStatus` (`quota_exhausted`) and `WsEvent::AgentUpdate` (`DeliveryStatus`
//!   `kind: "quota_exhausted"`) surface the state immediately to Lens and Gateway.
//! - `nexus agents doctor` reads the tracked quota state and reports `quota_exhausted` plus reset
//!   time, account, and model.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, SessionId, WsEvent};
use nexus_store::repos::{AgentRuntimes, Sessions};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::daemon::proxy_control::events::sanitize_model_id;
use crate::daemon::AppState;

/// Active quota/rate-limit exhaustion record tracked per session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaExhaustedInfo {
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// Origin of detection (`"tui_screen"` or `"proxy_error"`).
    pub source: String,
    pub reason: String,
    pub detected_at_ms: i64,
}

impl QuotaExhaustedInfo {
    fn semantically_same(&self, other: &Self) -> bool {
        self.session_id == other.session_id
            && self.harness == other.harness
            && self.provider == other.provider
            && self.account_ref == other.account_ref
            && self.model == other.model
            && self.reset_at == other.reset_at
            && self.source == other.source
            && self.reason == other.reason
    }
}

fn active_map() -> &'static Mutex<HashMap<String, QuotaExhaustedInfo>> {
    static ACTIVE: OnceLock<Mutex<HashMap<String, QuotaExhaustedInfo>>> = OnceLock::new();
    ACTIVE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Return the active quota exhaustion record for `session_id`, if any.
pub fn active_for_session(session_id: &SessionId) -> Option<QuotaExhaustedInfo> {
    active_map()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&session_id.0)
        .cloned()
}

/// Drop in-memory tracking for a session without mutating presence (used when a session stops).
pub fn clear_tracked_only(session_id: &SessionId) {
    active_map()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
}

/// Format a millisecond retry delay into a concise human-readable reset hint (`"in 45s"`,
/// `"in 5m"`, `"in 2h 15m"`).
pub fn format_retry_after_hint(retry_after_ms: u64) -> String {
    let total_secs = retry_after_ms.div_ceil(1_000).max(1);
    if total_secs < 60 {
        return format!("in {total_secs}s");
    }
    let total_mins = total_secs / 60;
    let rem_secs = total_secs % 60;
    if total_mins < 60 {
        if rem_secs > 0 && total_mins < 5 {
            return format!("in {total_mins}m {rem_secs}s");
        }
        return format!("in {total_mins}m");
    }
    let hours = total_mins / 60;
    let rem_mins = total_mins % 60;
    if rem_mins > 0 {
        format!("in {hours}h {rem_mins}m")
    } else {
        format!("in {hours}h")
    }
}

/// Classify whether a proxy upstream error represents quota or rate-limit exhaustion.
///
/// Covers explicit HTTP 429 / `rate_limit` / `quota_exhausted` errors across all providers, as
/// well as Google CloudCode / Gemini `RESOURCE_EXHAUSTED` or capacity/quota exhaustion errors
/// reported with another status code or `provider_error` class. Never classifies authentication
/// failures (`401`, `UNAUTHENTICATED`, `invalid_api_key`) as quota exhaustion.
pub fn classify_proxy_quota_error(
    provider: Option<&str>,
    status: Option<u16>,
    error_kind: Option<&str>,
    reason: Option<&str>,
) -> Option<&'static str> {
    let kind_norm = error_kind
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let reason_lower = reason
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    // Never misclassify explicit authentication errors as quota exhaustion.
    if status == Some(401)
        || (kind_norm.as_deref() == Some("auth")
            && !reason_lower.contains("resource_exhausted")
            && !reason_lower.contains("quota"))
    {
        return None;
    }

    if status == Some(429) {
        return Some("quota_exhausted");
    }

    if matches!(
        kind_norm.as_deref(),
        Some("rate_limit" | "quota_exhausted" | "usage_limit" | "resource_exhausted")
    ) {
        return Some("quota_exhausted");
    }

    let explicit_quota_reason = [
        "resource_exhausted",
        "quota_exhausted",
        "quota exceeded",
        "quota limit",
        "capacity exhausted",
        "exhausted your capacity",
        "out of quota",
        "insufficient_quota",
        "usage limit",
        "rate limit",
        "rate_limit",
        "too many requests",
        "model_capacity_exhausted",
        "quota will reset",
    ]
    .iter()
    .any(|needle| reason_lower.contains(needle));

    if explicit_quota_reason {
        return Some("quota_exhausted");
    }

    // Google CloudCode / Gemini sometimes surfaces model capacity/quota exhaustion as 503/529
    // overload with no extra error_kind beyond `overload` or `provider_error` when reason mentions
    // capacity/credits/limit.
    let is_google = provider
        .map(str::trim)
        .is_some_and(|p| p.eq_ignore_ascii_case("google") || p.to_ascii_lowercase().starts_with("google."));
    if is_google
        && (reason_lower.contains("capacity") || reason_lower.contains("quota") || reason_lower.contains("credits"))
    {
        return Some("quota_exhausted");
    }

    None
}

/// Resolve `(agent_name, account_ref, model)` attribution for a session from event metadata,
/// durable `account_bindings`, and the runtime's stored `RuntimeModelReport`.
pub async fn resolve_session_attribution(
    state: &AppState,
    session_id: &SessionId,
    agent_id: Option<&str>,
    harness: &str,
    event_account_ref: Option<&str>,
    event_model: Option<&str>,
) -> (Option<String>, Option<String>, Option<String>) {
    let session_row = Sessions::new(&state.store)
        .find_by_session_id(session_id)
        .await
        .ok()
        .flatten();
    let runtime_row = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(&session_id.0)
        .await
        .ok()
        .flatten();

    let agent_name = session_row
        .as_ref()
        .map(|row| row.display_name().to_string());
    let resolved_agent_id = agent_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| session_row.as_ref().and_then(|r| r.agent_id.clone()))
        .or_else(|| runtime_row.as_ref().map(|r| r.agent_id.clone()));

    let mut account_ref = event_account_ref
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if account_ref.is_none() {
        if let Some(aid) = resolved_agent_id.as_deref() {
            let lookup_harness = if harness.eq_ignore_ascii_case("agy") {
                "antigravity"
            } else {
                harness
            };
            account_ref =
                crate::daemon::account_launch::lookup_account_ref(&state.store, aid, lookup_harness)
                    .await;
            if account_ref.is_none() && lookup_harness != harness {
                account_ref =
                    crate::daemon::account_launch::lookup_account_ref(&state.store, aid, harness)
                        .await;
            }
        }
    }
    if account_ref.is_none() {
        account_ref = runtime_row
            .as_ref()
            .and_then(|rt| rt.model_report.as_ref())
            .and_then(|report| report.telemetry.as_ref())
            .and_then(|telemetry| telemetry.quota.account_ref.clone());
    }

    let mut model = sanitize_model_id(event_model).map(str::to_string);
    if model.is_none() {
        let slot_model = |slot: &nexus_contracts::model_report::ModelEvidenceSlot| match slot {
            nexus_contracts::model_report::ModelEvidenceSlot::Observed { observation, .. } => {
                Some(observation.model_id.clone())
            }
            _ => None,
        };
        model = runtime_row
            .as_ref()
            .and_then(|rt| rt.model_report.as_ref())
            .and_then(|report| {
                slot_model(&report.response_reported)
                    .or_else(|| slot_model(&report.turn_selected))
                    .or_else(|| slot_model(&report.configured))
            });
    }

    (agent_name, account_ref, model)
}

/// Mark a session `quota_exhausted` (never `busy`), emit a structured `warn` log with account,
/// model, and reset time, and fan out a real-time `WsEvent::AgentUpdate` to Lens/Gateway.
///
/// Returns `true` when this raised a new or updated quota exhaustion report.
pub async fn report_quota_exhausted(state: &AppState, mut info: QuotaExhaustedInfo) -> bool {
    if info.detected_at_ms == 0 {
        info.detected_at_ms = nexus_common::now();
    }
    let changed = {
        let mut guard = active_map()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.get(&info.session_id.0) {
            Some(existing) if existing.semantically_same(&info) => false,
            Some(existing) => {
                // Preserve previously known attribution/reset fields when a later signal omits them.
                if info.account_ref.is_none() {
                    info.account_ref = existing.account_ref.clone();
                }
                if info.model.is_none() {
                    info.model = existing.model.clone();
                }
                if info.reset_at.is_none() {
                    info.reset_at = existing.reset_at.clone();
                }
                if info.provider.is_none() {
                    info.provider = existing.provider.clone();
                }
                if info.agent_id.is_none() {
                    info.agent_id = existing.agent_id.clone();
                }
                if info.agent_name.is_none() {
                    info.agent_name = existing.agent_name.clone();
                }
                let updated = !existing.semantically_same(&info);
                if updated {
                    guard.insert(info.session_id.0.clone(), info.clone());
                }
                updated
            }
            None => {
                guard.insert(info.session_id.0.clone(), info.clone());
                true
            }
        }
    };

    // Always ensure durable presence reflects `quota_exhausted` (never `busy`), even if a
    // concurrent turn/activity event tried to reassert `busy`.
    if let Err(err) = state.presence.set_quota_exhausted(&info.session_id).await {
        tracing::warn!(
            target: "nexus::presence",
            session_id = %info.session_id,
            harness = %info.harness,
            error = %err,
            "failed to mark session quota_exhausted"
        );
    }

    if !changed {
        return false;
    }

    tracing::warn!(
        target: "nexus::presence",
        event = "agent.quota_exhausted",
        outcome = "fail",
        needs_attention = true,
        session_id = %info.session_id,
        agent = info.agent_name.as_deref().unwrap_or(""),
        agent_id = info.agent_id.as_deref().unwrap_or(""),
        harness = %info.harness,
        provider = info.provider.as_deref().unwrap_or(""),
        account_ref = info.account_ref.as_deref().unwrap_or(""),
        model = info.model.as_deref().unwrap_or(""),
        reset_at = info.reset_at.as_deref().unwrap_or(""),
        retry_after_ms = ?info.retry_after_ms,
        source = %info.source,
        reason = %info.reason,
        "agent hit provider quota or rate limit; presence set to quota_exhausted"
    );

    let _ = state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: info.session_id.clone(),
            kind: AgentUpdateKind::DeliveryStatus,
            data: json!({
                "kind": "quota_exhausted",
                "state": "quota_exhausted",
                "harness": info.harness,
                "provider": info.provider,
                "accountRef": info.account_ref,
                "model": info.model,
                "resetAt": info.reset_at,
                "retryAfterMs": info.retry_after_ms,
                "source": info.source,
                "reason": info.reason,
                "ts": info.detected_at_ms,
            }),
        })
        .await;

    true
}

/// Clear active quota exhaustion on observed upstream usage ONLY when the response carries an
/// explicit 2xx status (`Some(200..=299)`) AND an explicit event timestamp strictly newer than
/// the quota failure (`observed_at_ms > detected_at_ms`). Missing status/timestamp, passive quota
/// headers (`quota_observed`), and stale or error responses must never clear a live quota failure.
pub async fn clear_quota_exhausted_on_usage(
    state: &AppState,
    session_id: &SessionId,
    observed_at_ms: Option<i64>,
    status: Option<u16>,
    resolution: &str,
) -> bool {
    if !matches!(status, Some(200..=299)) {
        return false;
    }
    let Some(event_ts) = observed_at_ms else {
        return false;
    };
    if let Some(active) = active_for_session(session_id) {
        if event_ts <= active.detected_at_ms {
            return false;
        }
    }
    clear_quota_exhausted_if_active(state, session_id, resolution).await
}

/// Clear active quota exhaustion for `session_id` (after the TUI quota screen clears to a ready
/// prompt or a subsequent upstream model request succeeds with `usage_observed`), transitioning
/// `quota_exhausted -> online` and emitting a `quota_cleared` update.
pub async fn clear_quota_exhausted_if_active(
    state: &AppState,
    session_id: &SessionId,
    resolution: &str,
) -> bool {
    let removed = active_map()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);

    let cleared_presence = match state.presence.clear_quota_exhausted(session_id).await {
        Ok(changed) => changed,
        Err(err) => {
            tracing::warn!(
                target: "nexus::presence",
                session_id = %session_id,
                error = %err,
                "failed to clear quota_exhausted presence"
            );
            false
        }
    };

    if removed.is_none() && !cleared_presence {
        return false;
    }

    let harness = removed
        .as_ref()
        .map(|r| r.harness.as_str())
        .unwrap_or("unknown");
    let account_ref = removed
        .as_ref()
        .and_then(|r| r.account_ref.as_deref())
        .unwrap_or("");
    let model = removed
        .as_ref()
        .and_then(|r| r.model.as_deref())
        .unwrap_or("");
    let agent_name = removed
        .as_ref()
        .and_then(|r| r.agent_name.as_deref())
        .unwrap_or("");

    tracing::info!(
        target: "nexus::presence",
        event = "agent.quota_exhausted.cleared",
        outcome = "ok",
        session_id = %session_id,
        agent = agent_name,
        harness = harness,
        account_ref = account_ref,
        model = model,
        resolution = resolution,
        "agent quota exhaustion cleared"
    );

    let _ = state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: session_id.clone(),
            kind: AgentUpdateKind::DeliveryStatus,
            data: json!({
                "kind": "quota_cleared",
                "state": "online",
                "harness": harness,
                "accountRef": removed.as_ref().and_then(|r| r.account_ref.as_deref()),
                "model": removed.as_ref().and_then(|r| r.model.as_deref()),
                "resolution": resolution,
                "ts": nexus_common::now(),
            }),
        })
        .await;

    true
}
