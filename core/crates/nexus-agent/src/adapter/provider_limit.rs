//! Structured provider-limit classification shared by ACP adapters.
//!
//! The realtime breaker only accepts typed failures produced by harness-owned structured frames.
//! This module deliberately ignores human-visible `message`/`content` strings so visible assistant
//! text can never trip a provider hold.

use std::time::{SystemTime, UNIX_EPOCH};

use agent_client_protocol::Error;
use nexus_contracts::{HarnessId, ProviderLimitReason, ResetHint};
use serde_json::Value;

use super::{
    AdapterInjectError, AdapterOperatorAction, AdapterProviderError, AdapterProviderLimit,
};

/// Clear, unmistakable provider authentication failure reason that can be shown directly to the
/// operator (for example "Your OpenCode key has expired") instead of a generic sign-in prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearAuthReason {
    Expired,
    NoCredit,
    InvalidKey,
}

impl ClearAuthReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::NoCredit => "no_credit",
            Self::InvalidKey => "invalid_key",
        }
    }

    pub fn user_message(self, harness: &HarnessId) -> String {
        let display = harness_display_name(harness.as_str());
        match self {
            Self::Expired => format!("Your {display} key has expired"),
            Self::NoCredit => format!("Your {display} account has no credit"),
            Self::InvalidKey => format!("Your {display} key is invalid"),
        }
    }

    pub fn format_operator_action_reason(self, harness: &HarnessId) -> String {
        format!(
            "{}; auth_reason={}",
            self.user_message(harness),
            self.code()
        )
    }
}

fn harness_display_name(harness: &str) -> &str {
    let trimmed = harness.trim();
    if trimmed.eq_ignore_ascii_case("opencode") {
        "OpenCode"
    } else if trimmed.eq_ignore_ascii_case("claude") || trimmed.eq_ignore_ascii_case("claude-code")
    {
        "Claude"
    } else if trimmed.eq_ignore_ascii_case("codex") {
        "Codex"
    } else if trimmed.eq_ignore_ascii_case("agy") || trimmed.eq_ignore_ascii_case("antigravity") {
        "Antigravity"
    } else if trimmed.eq_ignore_ascii_case("hermes") {
        "Hermes"
    } else if trimmed.eq_ignore_ascii_case("pi") {
        "Pi"
    } else {
        trimmed
    }
}

/// Strictly classify clear, unmistakable provider authentication failure reasons from structured
/// error text or scrubbed harness error output. Ambiguous messages return `None` so callers keep
/// the generic sign-in message.
pub fn classify_clear_auth_reason(text: &str) -> Option<ClearAuthReason> {
    let lower = text.to_ascii_lowercase();
    if [
        "auth_reason=expired",
        "api key has expired",
        "api key expired",
        "key has expired",
        "key expired",
        "expired_api_key",
        "expired api key",
        "token has expired",
        "token expired",
        "expired_token",
        "credentials have expired",
        "credential expired",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return Some(ClearAuthReason::Expired);
    }
    if [
        "auth_reason=no_credit",
        "insufficient_balance",
        "insufficient balance",
        "insufficient_credit",
        "insufficient credit",
        "insufficient credits",
        "out of credit",
        "out of credits",
        "no credit",
        "no credits",
        "credit balance is too low",
        "credit balance too low",
        "billing_disabled",
        "billing_required",
        "payment_required",
        "payment required",
        "add credits",
        "purchase credits",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return Some(ClearAuthReason::NoCredit);
    }
    if [
        "auth_reason=invalid_key",
        "invalid_api_key",
        "invalid api key",
        "incorrect api key",
        "api key not valid",
        "api_key_invalid",
        "invalid x-api-key",
        "invalid authentication credentials",
        "malformed api key",
        "revoked api key",
        "api key has been revoked",
        "api key revoked",
        "key is invalid",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return Some(ClearAuthReason::InvalidKey);
    }
    None
}

fn find_clear_auth_reason_in_value(value: &Value) -> Option<ClearAuthReason> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let norm = normalize_key(key);
                if matches!(
                    norm.as_str(),
                    "status"
                        | "status_code"
                        | "statuscode"
                        | "http_status"
                        | "httpstatus"
                        | "http_status_code"
                        | "httpstatuscode"
                ) && child.as_i64() == Some(402)
                {
                    return Some(ClearAuthReason::NoCredit);
                }
                if let Some(reason) = find_clear_auth_reason_in_value(child) {
                    return Some(reason);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(find_clear_auth_reason_in_value),
        Value::String(text) => classify_clear_auth_reason(text),
        _ => None,
    }
}

/// Classify an ACP prompt error before the adapter collapses it to a string.
///
/// Only structured `error.data` (plus ACP's structured auth code) determines the error category;
/// once classified as an operator-action auth failure, clear provider reasons (`expired`,
/// `no_credit`, `invalid_key`) are extracted from `error.data`, `error.message`, or scrubbed
/// error stderr without exposing raw traces or credentials.
pub fn classify_acp_prompt_error(
    harness: HarnessId,
    error: &Error,
    source: &str,
) -> Option<AdapterInjectError> {
    classify_acp_prompt_error_with_context(harness, error, source, None)
}

/// Like [`classify_acp_prompt_error`], with optional scrubbed recent error stderr captured from
/// the harness subprocess for the current prompt turn.
pub fn classify_acp_prompt_error_with_context(
    harness: HarnessId,
    error: &Error,
    source: &str,
    recent_stderr: Option<&str>,
) -> Option<AdapterInjectError> {
    let code: i32 = error.code.into();
    let clear_reason = || {
        error
            .data
            .as_ref()
            .and_then(find_clear_auth_reason_in_value)
            .or_else(|| classify_clear_auth_reason(&error.message))
            .or_else(|| recent_stderr.and_then(classify_clear_auth_reason))
            .or_else(|| (code == 402).then_some(ClearAuthReason::NoCredit))
    };

    if let Some(data) = error.data.as_ref() {
        if let Some(classified) = classify_structured_payload(harness.clone(), data, source) {
            return Some(match classified {
                AdapterInjectError::OperatorAction(mut action) => {
                    if let Some(clear) = clear_reason() {
                        action.reason = clear.format_operator_action_reason(&action.harness);
                    }
                    AdapterInjectError::OperatorAction(action)
                }
                other => other,
            });
        }
        if let Some(reason) = retryable_provider_reason(data) {
            return Some(AdapterInjectError::ProviderError(AdapterProviderError {
                harness,
                reason,
                provider: find_string_field(data, &["provider", "provider_name", "providerName"]),
                model: find_string_field(data, &["model", "model_name", "modelName"]),
                retryable: true,
                source: source.to_string(),
            }));
        }
    }

    match code {
        -32000 | 401 | 402 | 403 => {
            let reason = clear_reason()
                .map(|clear| clear.format_operator_action_reason(&harness))
                .unwrap_or_else(|| format!("acp error code {code} requires operator action"));
            Some(AdapterInjectError::OperatorAction(AdapterOperatorAction {
                harness,
                reason,
                provider: None,
                model: None,
                source: source.to_string(),
            }))
        }
        429 => Some(AdapterInjectError::ProviderLimit(AdapterProviderLimit {
            harness,
            reason: ProviderLimitReason::RateLimit,
            reset_hint: None,
            provider: None,
            model: None,
            source: source.to_string(),
        })),
        503 => Some(AdapterInjectError::ProviderLimit(AdapterProviderLimit {
            harness,
            reason: ProviderLimitReason::Overloaded,
            reset_hint: None,
            provider: None,
            model: None,
            source: source.to_string(),
        })),
        _ => None,
    }
}

fn retryable_provider_reason(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let normalized_key = normalize_key(key);
                if matches!(
                    normalized_key.as_str(),
                    "errorkind" | "error_kind" | "failurekind" | "failure_kind"
                ) {
                    if let Some(token) = child.as_str() {
                        let token = normalize_token(token);
                        if token == "server_error" {
                            return Some(token);
                        }
                    }
                }
                if let Some(reason) = retryable_provider_reason(child) {
                    return Some(reason);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(retryable_provider_reason),
        _ => None,
    }
}

/// Classify an adapter-owned structured provider payload from a non-ACP surface.
///
/// This is used by headed bridge paths that already preserved a machine-readable provider error.
/// Human-visible message text must stay outside the payload passed here.
pub fn classify_structured_provider_payload(
    harness: HarnessId,
    value: &Value,
    source: &str,
) -> Option<AdapterInjectError> {
    classify_structured_payload(harness, value, source)
}

/// Classify Claude's native `StopFailure` hook fields without looking at visible transcript text.
pub fn classify_claude_stop_failure(
    error: Option<&str>,
    error_details: Option<&str>,
) -> Option<AdapterInjectError> {
    let mut data = serde_json::Map::new();
    if let Some(error) = error {
        data.insert("error".to_string(), Value::String(error.to_string()));
    }
    if let Some(details) = error_details {
        let parsed = serde_json::from_str::<Value>(details)
            .unwrap_or_else(|_| Value::String(details.to_string()));
        data.insert("error_details".to_string(), parsed);
    }
    classify_structured_payload(
        HarnessId::new("claude").expect("builtin harness id is valid"),
        &Value::Object(data),
        "claude.native.stop_failure",
    )
}

fn classify_structured_payload(
    harness: HarnessId,
    value: &Value,
    source: &str,
) -> Option<AdapterInjectError> {
    let mut observed = Observed::default();
    collect_observed(None, value, &mut observed);

    let provider = find_string_field(value, &["provider", "provider_name", "providerName"]);
    let model = find_string_field(value, &["model", "model_name", "modelName"]);
    let reset_hint = find_reset_hint(value);

    if observed.operator_action {
        let reason = find_clear_auth_reason_in_value(value)
            .map(|clear| clear.format_operator_action_reason(&harness))
            .unwrap_or_else(|| {
                observed
                    .operator_token
                    .unwrap_or_else(|| "operator_action".to_string())
            });
        return Some(AdapterInjectError::OperatorAction(AdapterOperatorAction {
            harness,
            reason,
            provider,
            model,
            source: source.to_string(),
        }));
    }

    observed.reason.map(|reason| {
        AdapterInjectError::ProviderLimit(AdapterProviderLimit {
            harness,
            reason,
            reset_hint,
            provider,
            model,
            source: source.to_string(),
        })
    })
}

#[derive(Default)]
struct Observed {
    reason: Option<ProviderLimitReason>,
    operator_action: bool,
    operator_token: Option<String>,
}

fn collect_observed(key: Option<&str>, value: &Value, observed: &mut Observed) {
    match value {
        Value::Object(map) => {
            for (child_key, child) in map {
                collect_observed(Some(child_key), child, observed);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_observed(key, item, observed);
            }
        }
        Value::String(token) => {
            if classification_key(key) {
                observe_token(token, observed);
            }
        }
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                observe_status(key, value, observed);
            }
        }
        _ => {}
    }
}

fn classification_key(key: Option<&str>) -> bool {
    let Some(key) = key else {
        return false;
    };
    matches!(
        normalize_key(key).as_str(),
        "error"
            | "code"
            | "type"
            | "reason"
            | "kind"
            | "category"
            | "failure_reason"
            | "failurereason"
            | "failure"
            | "error_code"
            | "errorcode"
            | "error_type"
            | "errortype"
            | "provider_error_code"
            | "providererrorcode"
            | "status"
            | "status_code"
            | "statuscode"
            | "http_status"
            | "httpstatus"
            | "http_status_code"
            | "httpstatuscode"
    )
}

fn observe_token(token: &str, observed: &mut Observed) {
    let token = normalize_token(token);
    let reason = match token.as_str() {
        "rate_limit"
        | "ratelimit"
        | "rate_limit_exceeded"
        | "ratelimitexceeded"
        | "rate_limit_error"
        | "ratelimiterror"
        | "too_many_requests"
        | "toomanyrequests"
        | "429" => Some(ProviderLimitReason::RateLimit),
        "usage_limit"
        | "usagelimit"
        | "usage_limit_reached"
        | "usagelimitreached"
        | "usage_limit_exceeded"
        | "usagelimitexceeded" => Some(ProviderLimitReason::UsageLimit),
        "quota" | "quota_exhausted" | "quotaexhausted" | "quota_exceeded" | "quotaexceeded"
        | "insufficient_quota" | "insufficientquota" => Some(ProviderLimitReason::QuotaExhausted),
        "overloaded"
        | "server_overloaded"
        | "serveroverloaded"
        | "provider_overloaded"
        | "provideroverloaded"
        | "service_unavailable"
        | "serviceunavailable"
        | "503" => Some(ProviderLimitReason::Overloaded),
        "auth_required"
        | "authrequired"
        | "unauthorized"
        | "invalid_api_key"
        | "invalidapikey"
        | "billing_required"
        | "billingrequired"
        | "payment_required"
        | "paymentrequired"
        | "account_disabled"
        | "accountdisabled"
        | "insufficient_balance"
        | "insufficientbalance"
        | "401"
        | "402"
        | "403" => {
            observed.operator_action = true;
            observed.operator_token = Some(token);
            None
        }
        _ => None,
    };
    if observed.reason.is_none() {
        observed.reason = reason;
    }
}

fn observe_status(key: Option<&str>, value: i64, observed: &mut Observed) {
    if !classification_key(key) {
        return;
    }
    match value {
        429 => {
            if observed.reason.is_none() {
                observed.reason = Some(ProviderLimitReason::RateLimit);
            }
        }
        503 | 529 => {
            if observed.reason.is_none() {
                observed.reason = Some(ProviderLimitReason::Overloaded);
            }
        }
        401 | 402 | 403 => {
            observed.operator_action = true;
            observed.operator_token = Some(value.to_string());
        }
        _ => {}
    }
}

fn find_string_field(value: &Value, names: &[&str]) -> Option<String> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if names
                    .iter()
                    .any(|name| normalize_key(name) == normalize_key(key))
                {
                    if let Some(value) = child.as_str().filter(|s| !s.is_empty()) {
                        return Some(value.to_string());
                    }
                }
                if let Some(found) = find_string_field(child, names) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(|item| find_string_field(item, names)),
        _ => None,
    }
}

fn find_reset_hint(value: &Value) -> Option<ResetHint> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let key = normalize_key(key);
                if let Some(ms) = parse_number_or_string(child) {
                    let unix_ms = match key.as_str() {
                        "retry_after_ms" | "retryafterms" => now_ms().saturating_add(ms.max(1)),
                        "retry_after_seconds" | "retryafterseconds" => {
                            now_ms().saturating_add(ms.saturating_mul(1000).max(1))
                        }
                        "retry_after" | "retry-after" | "retryafter" => {
                            now_ms().saturating_add(ms.saturating_mul(1000).max(1))
                        }
                        "resets_at" | "resetsat" | "reset_at" | "resetat" | "reset_time"
                        | "resettime" => absolute_ms(ms),
                        _ => {
                            if let Some(found) = find_reset_hint(child) {
                                return Some(found);
                            }
                            continue;
                        }
                    };
                    return Some(ResetHint { unix_ms });
                }
                if matches!(
                    key.as_str(),
                    "resets_at" | "resetsat" | "reset_at" | "resetat" | "reset_time" | "resettime"
                ) {
                    if let Some(unix_ms) = child.as_str().and_then(parse_rfc3339_unix_ms) {
                        return Some(ResetHint { unix_ms });
                    }
                }
                if let Some(found) = find_reset_hint(child) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(find_reset_hint),
        _ => None,
    }
}

fn parse_rfc3339_unix_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() < 20 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: u32 = s[11..13].parse().ok()?;
    let minute: u32 = s[14..16].parse().ok()?;
    let second: u32 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut rest = &s[19..];
    let mut millis: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        if frac_len == 0 {
            return None;
        }
        let frac = &after_dot[..frac_len];
        let mut padded = [b'0'; 3];
        for (i, b) in frac.bytes().take(3).enumerate() {
            padded[i] = b;
        }
        millis = std::str::from_utf8(&padded).ok()?.parse().ok()?;
        rest = &after_dot[frac_len..];
    }
    let tz_offset_secs: i64 = if rest.eq_ignore_ascii_case("Z") {
        0
    } else if rest.len() == 6
        && matches!(rest.as_bytes()[0], b'+' | b'-')
        && rest.as_bytes()[3] == b':'
    {
        let sign = if rest.as_bytes()[0] == b'-' { -1 } else { 1 };
        let tz_h: i64 = rest[1..3].parse().ok()?;
        let tz_m: i64 = rest[4..6].parse().ok()?;
        if tz_h > 23 || tz_m > 59 {
            return None;
        }
        sign * (tz_h * 3600 + tz_m * 60)
    } else {
        return None;
    };
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = month as i64;
    let d = day as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days
        .checked_mul(86_400)?
        .checked_add((hour as i64) * 3600 + (minute as i64) * 60 + (second as i64))?
        .checked_sub(tz_offset_secs)?;
    secs.checked_mul(1000)?.checked_add(millis)
}

fn parse_number_or_string(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|v| i64::try_from(v).ok()))
        .or_else(|| value.as_f64().map(|v| v as i64))
        .or_else(|| value.as_str().and_then(|v| v.parse::<i64>().ok()))
}

fn absolute_ms(value: i64) -> i64 {
    if value > 1_000_000_000_000 {
        value
    } else {
        value.saturating_mul(1000)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn normalize_key(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !matches!(ch, '-' | '.'))
        .flat_map(char::to_lowercase)
        .collect()
}

fn normalize_token(value: &str) -> String {
    value
        .trim()
        .chars()
        .map(|ch| match ch {
            '-' | ' ' | '.' => '_',
            other => other.to_ascii_lowercase(),
        })
        .collect()
}
