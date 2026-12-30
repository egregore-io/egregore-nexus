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
use nexus_store::repos::{AgentRuntimes, DaemonState, PersistedQuotaExhausted, Sessions};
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
    /// True when the refusal interrupted an active/in-progress turn rather than hitting an idle agent.
    #[serde(default)]
    pub turn_interrupted: bool,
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
            && self.retry_after_ms == other.retry_after_ms
            && self.source == other.source
            && self.reason == other.reason
            && self.turn_interrupted == other.turn_interrupted
    }
}

fn active_map() -> &'static Mutex<HashMap<String, QuotaExhaustedInfo>> {
    static ACTIVE: OnceLock<Mutex<HashMap<String, QuotaExhaustedInfo>>> = OnceLock::new();
    ACTIVE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn reset_timers() -> &'static Mutex<HashMap<String, tokio::task::JoinHandle<()>>> {
    static TIMERS: OnceLock<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>> = OnceLock::new();
    TIMERS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Known future reset deadlines per session — kept even when `NEXUS_EXTERNAL_LIMIT_RECOVERY`
/// suppresses the internal timer so early prompts never treat a timed hold as untimed.
fn timed_resets() -> &'static Mutex<HashMap<String, i64>> {
    static DEADLINES: OnceLock<Mutex<HashMap<String, i64>>> = OnceLock::new();
    DEADLINES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Sessions whose quota recovery is owned by an external SDK script (so core neither fires an
/// internal timer nor lifts overdue holds on boot reconciliation or early prompt retry).
fn external_owned() -> &'static Mutex<std::collections::HashSet<String>> {
    static OWNED: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    OWNED.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

/// True when `session_id`'s active quota hold is owned by an external recovery script.
pub fn is_externally_owned(session_id: &SessionId) -> bool {
    external_owned()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(&session_id.0)
}

/// True when `session_id` has an active future reset deadline (either owned by the internal
/// reset timer or tracked for external SDK limit recovery across restarts).
pub fn has_active_timed_reset(session_id: &SessionId) -> bool {
    if has_reset_timer(session_id) {
        return true;
    }
    let now_ms = nexus_common::now();
    timed_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&session_id.0)
        .is_some_and(|&deadline_ms| deadline_ms > now_ms)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExpiredResetMatch {
    /// Known reset hint whose reset time already fired (12-hour grace).
    Hint(Option<String>),
    /// Short retry-probe grace (30s) when trying an untimed/legacy quota_exhausted session again
    /// on the next message so a stale TUI banner can be dismissed once without blinding fresh hits.
    AnyBanner,
}

/// Sessions whose known quota reset time has already fired (or are in a brief untimed retry probe).
/// Prevents a stale TUI quota banner that stays painted on screen after reset time from re-arming a
/// 24-hour wall-clock timer or blocking delivery after the limit has lifted.
fn expired_resets() -> &'static Mutex<HashMap<String, (ExpiredResetMatch, i64)>> {
    static EXPIRED: OnceLock<Mutex<HashMap<String, (ExpiredResetMatch, i64)>>> = OnceLock::new();
    EXPIRED.get_or_init(|| Mutex::new(HashMap::new()))
}

const EXPIRED_RESET_GRACE_MS: i64 = 12 * 60 * 60 * 1_000;
const RETRY_PROBE_BANNER_GRACE_MS: i64 = 30_000;

fn normalize_reset_key(reset_at: Option<&str>) -> Option<String> {
    let mut s = reset_at?
        .trim()
        .trim_end_matches(|c: char| matches!(c, '.' | ',' | ';' | '!'))
        .to_ascii_lowercase();
    for prefix in ["resets at ", "reset at ", "resets ", "reset ", "at "] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.trim_start().to_string();
            break;
        }
    }
    (!s.is_empty()).then_some(s)
}

/// True when `session_id` already passed the reset time for this exact `reset_at` screen hint
/// (within the last 12 hours), or is inside a brief retry probe for an untimed/legacy quota hold.
pub fn is_expired_reset_screen(session_id: &SessionId, reset_at: Option<&str>) -> bool {
    let key = normalize_reset_key(reset_at);
    let now_ms = nexus_common::now();
    let mut guard = expired_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.retain(|_, (kind, ts)| {
        let grace = match kind {
            ExpiredResetMatch::Hint(_) => EXPIRED_RESET_GRACE_MS,
            ExpiredResetMatch::AnyBanner => RETRY_PROBE_BANNER_GRACE_MS,
        };
        now_ms.saturating_sub(*ts) < grace
    });
    guard.get(&session_id.0).is_some_and(|(kind, _)| match kind {
        ExpiredResetMatch::Hint(expired_key) => {
            expired_key == &key || (expired_key.is_some() && key.is_none())
        }
        ExpiredResetMatch::AnyBanner => true,
    })
}

/// True when an event-driven one-shot reset timer is currently armed for `session_id`.
pub fn has_reset_timer(session_id: &SessionId) -> bool {
    reset_timers()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(&session_id.0)
}

fn cancel_reset_timer(session_id: &SessionId) {
    if let Some(handle) = reset_timers()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0)
    {
        handle.abort();
    }
}

const MAX_RESET_TIMER_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// Compute milliseconds until a known quota reset time from `retry_after_ms` or `reset_at`
/// (`"in 45s"`, `"in 3h 45m"`, RFC3339, `"5:09 AM"`, `"at 11:00 PM"`, `"5pm (Asia/Manila)"`,
/// `"05:09"`, `"midnight"`, `"noon"`). Returns `None` if no reset time can be parsed.
pub fn parse_reset_delay_ms(
    reset_at: Option<&str>,
    retry_after_ms: Option<u64>,
    now_ms: i64,
) -> Option<u64> {
    if let Some(ms) = retry_after_ms.filter(|&ms| ms > 0) {
        return Some(ms.min(MAX_RESET_TIMER_MS));
    }
    let raw = reset_at?.trim();
    if raw.is_empty() {
        return None;
    }

    // 1. ISO-8601 / RFC3339 timestamp.
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        let diff = dt.timestamp_millis() - now_ms;
        return Some(diff.max(0).min(MAX_RESET_TIMER_MS as i64) as u64);
    }

    let cleaned = raw
        .trim_start_matches(|c: char| c.is_whitespace())
        .trim_end_matches(|c: char| matches!(c, '.' | ',' | ';' | '!' | ')'));
    let lower = cleaned.to_ascii_lowercase();

    // 2. Relative duration: "in 45s", "in 45 seconds", "in 5 minutes", "in 3h 45m", "2h 15m 10s".
    let rel_body = lower
        .strip_prefix("resets ")
        .or_else(|| lower.strip_prefix("reset "))
        .unwrap_or(&lower)
        .trim();
    let rel_body = rel_body
        .strip_prefix("in ")
        .or_else(|| rel_body.strip_prefix("after "))
        .unwrap_or(rel_body)
        .trim();
    if let Some(ms) = parse_relative_duration_ms(rel_body) {
        return Some(ms.min(MAX_RESET_TIMER_MS));
    }

    // 3. Wall-clock time with optional month/day prefix and optional timezone suffix, e.g.
    //    "5:09 AM", "resets 5:09 AM", "at 5:09 AM", "5pm (Asia/Manila)", "Dec 26, 5:09 AM",
    //    "5:09 AM UTC", "5:09 AM +08:00", "17:30", "midnight", "noon".
    let (time_part, mut tz_part) = if let Some(open) = raw.find('(') {
        let close = raw[open + 1..].find(')').map(|i| open + 1 + i);
        let tz = close
            .map(|c| raw[open + 1..c].trim())
            .filter(|s| !s.is_empty());
        (raw[..open].trim(), tz)
    } else {
        (raw, None)
    };
    let mut time_clean = time_part
        .trim()
        .trim_end_matches(|c: char| matches!(c, '.' | ',' | ';' | '!'));
    for prefix in [
        "resets at ",
        "reset at ",
        "resets ",
        "reset ",
        "try again at ",
        "available at ",
        "at ",
    ] {
        if time_clean.len() >= prefix.len()
            && time_clean[..prefix.len()].eq_ignore_ascii_case(prefix)
        {
            time_clean = time_clean[prefix.len()..].trim_start();
            break;
        }
    }

    // Optional month+day prefix like "Dec 26, 5:09 AM" or "Dec 20 4am".
    let explicit_md = parse_optional_month_day_prefix(&mut time_clean);

    // Optional trailing non-parenthesized timezone/offset token: "UTC", "GMT", "+08:00", "-05:00", "Z".
    let mut fixed_offset_secs: Option<i32> = None;
    if tz_part.is_none() {
        if let Some((head, tail)) = time_clean.rsplit_once(char::is_whitespace) {
            let tail_trim = tail.trim();
            if tail_trim.eq_ignore_ascii_case("utc")
                || tail_trim.eq_ignore_ascii_case("gmt")
                || tail_trim.eq_ignore_ascii_case("z")
            {
                fixed_offset_secs = Some(0);
                time_clean = head.trim_end();
            } else if let Some(off) = parse_numeric_tz_offset_secs(tail_trim) {
                fixed_offset_secs = Some(off);
                time_clean = head.trim_end();
            } else if tail_trim.contains('/') && tail_trim.parse::<chrono_tz::Tz>().is_ok() {
                tz_part = Some(tail_trim);
                time_clean = head.trim_end();
            }
        }
    }

    let (hour, minute) = parse_wall_clock_hm(time_clean)?;
    let now_utc = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(now_ms)?;

    if let Some(secs) = fixed_offset_secs {
        if let Some(off) = chrono::FixedOffset::east_opt(secs) {
            let now_off = now_utc.with_timezone(&off);
            return wall_clock_delay_ms(now_off, explicit_md, hour, minute);
        }
    }
    if let Some(tz_name) = tz_part {
        if let Ok(tz) = tz_name.parse::<chrono_tz::Tz>() {
            let now_tz = now_utc.with_timezone(&tz);
            return wall_clock_delay_ms(now_tz, explicit_md, hour, minute);
        }
    }
    let now_local = now_utc.with_timezone(&chrono::Local);
    wall_clock_delay_ms(now_local, explicit_md, hour, minute)
}

fn parse_optional_month_day_prefix(s: &mut &str) -> Option<(u32, u32)> {
    let trimmed = s.trim_start();
    let mut parts = trimmed.splitn(3, |c: char| c.is_whitespace() || c == ',');
    let mon_tok = parts.next()?.trim();
    let month = match mon_tok.to_ascii_lowercase().as_str() {
        "jan" | "january" => 1,
        "feb" | "february" => 2,
        "mar" | "march" => 3,
        "apr" | "april" => 4,
        "may" => 5,
        "jun" | "june" => 6,
        "jul" | "july" => 7,
        "aug" | "august" => 8,
        "sep" | "sept" | "september" => 9,
        "oct" | "october" => 10,
        "nov" | "november" => 11,
        "dec" | "december" => 12,
        _ => return None,
    };
    let rest_after_mon = trimmed[mon_tok.len()..].trim_start_matches(|c: char| c.is_whitespace() || c == '.');
    let day_end = rest_after_mon
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest_after_mon.len());
    if day_end == 0 {
        return None;
    }
    let day: u32 = rest_after_mon[..day_end].parse().ok()?;
    if day == 0 || day > 31 {
        return None;
    }
    let after_day = rest_after_mon[day_end..]
        .trim_start_matches(|c: char| matches!(c, ',' | ' ' | '\t'))
        .trim_start();
    let after_day = if after_day.len() >= 3 && after_day[..3].eq_ignore_ascii_case("at ") {
        after_day[3..].trim_start()
    } else {
        after_day
    };
    if after_day.is_empty() {
        return None;
    }
    *s = after_day;
    Some((month, day))
}

fn parse_numeric_tz_offset_secs(tok: &str) -> Option<i32> {
    let sign = match tok.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &tok[1..];
    let (h_str, m_str) = match body.split_once(':') {
        Some((h, m)) => (h, m),
        None if body.len() == 4 => (&body[..2], &body[2..]),
        None if body.len() == 2 => (body, "00"),
        _ => return None,
    };
    let h: i32 = h_str.parse().ok()?;
    let m: i32 = m_str.parse().ok()?;
    if !(0..=14).contains(&h) || !(0..60).contains(&m) {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

fn unit_seconds(unit: &str) -> Option<u64> {
    match unit {
        "s" | "sec" | "secs" | "second" | "seconds" => Some(1),
        "m" | "min" | "mins" | "minute" | "minutes" => Some(60),
        "h" | "hr" | "hrs" | "hour" | "hours" => Some(3_600),
        "d" | "day" | "days" => Some(86_400),
        _ => None,
    }
}

fn parse_relative_duration_ms(s: &str) -> Option<u64> {
    let mut total_secs: u64 = 0;
    let mut matched_any = false;
    let tokens: Vec<&str> = s
        .split_whitespace()
        .map(|t| t.trim_end_matches(|c: char| matches!(c, ',' | '.' | ';')))
        .filter(|t| !t.is_empty() && *t != "and")
        .collect();
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        let digit_end = token
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(token.len());
        if digit_end == 0 {
            return None;
        }
        let val: u64 = token[..digit_end].parse().ok()?;
        let mult = if digit_end < token.len() {
            unit_seconds(&token[digit_end..])?
        } else {
            let next = *tokens.get(i + 1)?;
            i += 1;
            unit_seconds(next)?
        };
        total_secs = total_secs.saturating_add(val.saturating_mul(mult));
        matched_any = true;
        i += 1;
    }
    (matched_any && total_secs > 0).then(|| total_secs.saturating_mul(1_000))
}

fn parse_wall_clock_hm(raw: &str) -> Option<(u32, u32)> {
    let lower = raw.trim().to_ascii_lowercase();
    if lower == "midnight" {
        return Some((0, 0));
    }
    if lower == "noon" {
        return Some((12, 0));
    }
    let (meridiem, core) = if let Some(rest) = lower.strip_suffix("am") {
        (Some(false), rest.trim())
    } else if let Some(rest) = lower.strip_suffix("pm") {
        (Some(true), rest.trim())
    } else {
        (None, lower.as_str())
    };
    let (h_str, m_str) = match core.split_once(':') {
        Some((h, m)) => (h.trim(), m.trim()),
        None => (core, "0"),
    };
    if h_str.is_empty() || !h_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if m_str.is_empty() || !m_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let mut hour: u32 = h_str.parse().ok()?;
    let minute: u32 = m_str.parse().ok()?;
    if minute >= 60 {
        return None;
    }
    match meridiem {
        Some(false) => {
            if hour == 0 || hour > 12 {
                return None;
            }
            if hour == 12 {
                hour = 0;
            }
        }
        Some(true) => {
            if hour == 0 || hour > 12 {
                return None;
            }
            if hour != 12 {
                hour += 12;
            }
        }
        None => {
            if hour >= 24 {
                return None;
            }
        }
    }
    Some((hour, minute))
}

fn wall_clock_delay_ms<Tz: chrono::TimeZone>(
    now_in_tz: chrono::DateTime<Tz>,
    explicit_md: Option<(u32, u32)>,
    hour: u32,
    minute: u32,
) -> Option<u64> {
    use chrono::{Datelike, Duration as ChronoDuration, NaiveDate, NaiveTime};
    let target_time = NaiveTime::from_hms_opt(hour, minute, 0)?;
    let today = now_in_tz.date_naive();
    let resolve = |naive: chrono::NaiveDateTime| {
        now_in_tz
            .timezone()
            .from_local_datetime(&naive)
            .earliest()
            .or_else(|| now_in_tz.timezone().from_local_datetime(&naive).latest())
    };
    let target = if let Some((month, day)) = explicit_md {
        let mut date = NaiveDate::from_ymd_opt(today.year(), month, day)?;
        let mut cand = resolve(date.and_time(target_time))?;
        if cand.clone().signed_duration_since(now_in_tz.clone()) <= ChronoDuration::seconds(-5) {
            date = NaiveDate::from_ymd_opt(today.year() + 1, month, day)?;
            cand = resolve(date.and_time(target_time))?;
        }
        cand
    } else {
        let mut cand = resolve(today.and_time(target_time))?;
        if cand.clone().signed_duration_since(now_in_tz.clone()) <= ChronoDuration::seconds(-5) {
            let tomorrow = today.succ_opt()?;
            cand = resolve(tomorrow.and_time(target_time))?;
        }
        cand
    };
    let ms = target
        .signed_duration_since(now_in_tz)
        .num_milliseconds()
        .max(0);
    Some((ms as u64).min(MAX_RESET_TIMER_MS))
}

/// Format the concise operator-facing quota waiting message for Lens and terminal notices.
pub fn format_quota_waiting_message(reset_at: Option<&str>) -> String {
    match reset_at.map(str::trim).filter(|s| !s.is_empty()) {
        Some(reset) => format!("Limit reached, back at {reset}; messages wait"),
        None => "Limit reached; messages wait".to_string(),
    }
}

fn compute_reset_at_ms(
    reset_at: Option<&str>,
    retry_after_ms: Option<u64>,
    reference_ms: i64,
) -> Option<i64> {
    let delay_ms = parse_reset_delay_ms(reset_at, retry_after_ms, reference_ms)?;
    Some(reference_ms.saturating_add(delay_ms.min(i64::MAX as u64) as i64))
}

fn to_persisted_record(
    info: &QuotaExhaustedInfo,
    reset_at_ms: Option<i64>,
    external_recovery: bool,
) -> PersistedQuotaExhausted {
    PersistedQuotaExhausted {
        session_id: info.session_id.0.clone(),
        agent_id: info.agent_id.clone(),
        agent_name: info.agent_name.clone(),
        harness: info.harness.clone(),
        provider: info.provider.clone(),
        account_ref: info.account_ref.clone(),
        model: info.model.clone(),
        reset_at: info.reset_at.clone(),
        retry_after_ms: info.retry_after_ms,
        reset_at_ms,
        source: info.source.clone(),
        reason: info.reason.clone(),
        turn_interrupted: info.turn_interrupted,
        external_recovery,
        detected_at_ms: info.detected_at_ms,
    }
}

fn from_persisted_record(rec: &PersistedQuotaExhausted) -> QuotaExhaustedInfo {
    QuotaExhaustedInfo {
        session_id: SessionId(rec.session_id.clone()),
        agent_id: rec.agent_id.clone(),
        agent_name: rec.agent_name.clone(),
        harness: rec.harness.clone(),
        provider: rec.provider.clone(),
        account_ref: rec.account_ref.clone(),
        model: rec.model.clone(),
        reset_at: rec.reset_at.clone(),
        retry_after_ms: rec.retry_after_ms,
        source: rec.source.clone(),
        reason: rec.reason.clone(),
        turn_interrupted: rec.turn_interrupted,
        detected_at_ms: rec.detected_at_ms,
    }
}

fn wake_session_after_quota_lift(state: &AppState, sid: &SessionId) {
    if let Some(wiring) = state.loop_wiring.as_ref() {
        wiring.registry.clear_provider_limited_to_idle(sid);
        wiring.ring(sid);
    }
    state.store.events().runtime_activated().signal();
    state.store.notify_command_intent_inserted();
}

fn external_limit_recovery_enabled_from_value(raw: Option<&str>) -> bool {
    raw.map(str::trim).is_some_and(|v| {
        v == "1"
            || v.eq_ignore_ascii_case("true")
            || v.eq_ignore_ascii_case("yes")
            || v.eq_ignore_ascii_case("on")
    })
}

fn external_limit_recovery_enabled() -> bool {
    external_limit_recovery_enabled_from_value(
        std::env::var("NEXUS_EXTERNAL_LIMIT_RECOVERY")
            .ok()
            .as_deref(),
    )
}

fn schedule_reset_timer_until(
    state: &AppState,
    info: &QuotaExhaustedInfo,
    reset_at_ms: Option<i64>,
    external_recovery: bool,
) {
    if external_recovery {
        external_owned()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(info.session_id.0.clone());
        match reset_at_ms {
            Some(deadline_ms) => {
                timed_resets()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(info.session_id.0.clone(), deadline_ms);
            }
            None => {
                timed_resets()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&info.session_id.0);
            }
        }
        cancel_reset_timer(&info.session_id);
        return;
    }
    external_owned()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&info.session_id.0);
    let Some(deadline_ms) = reset_at_ms else {
        timed_resets()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&info.session_id.0);
        return;
    };
    timed_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(info.session_id.0.clone(), deadline_ms);
    let delay_ms = deadline_ms
        .saturating_sub(nexus_common::now())
        .max(0)
        .min(MAX_RESET_TIMER_MS as i64) as u64;
    let sid = info.session_id.clone();
    let detected_at_ms = info.detected_at_ms;
    let reset_key = normalize_reset_key(info.reset_at.as_deref());
    let state_clone = state.clone();
    cancel_reset_timer(&sid);
    let handle = tokio::spawn(async move {
        if delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        }
        // Remove our own handle from `reset_timers()` BEFORE calling `clear_quota_exhausted_if_active`
        // so `cancel_reset_timer` inside it never aborts this very task mid-clear.
        reset_timers()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&sid.0);
        // Only clear if this exact quota report is still active (never clobber a newer hit).
        if active_for_session(&sid).is_some_and(|cur| cur.detected_at_ms == detected_at_ms) {
            // Record this reset hint as expired BEFORE clearing so a stale TUI banner still
            // painted on screen after reset time never re-arms a 24-hour wall-clock loop.
            expired_resets()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(
                    sid.0.clone(),
                    (ExpiredResetMatch::Hint(reset_key), nexus_common::now()),
                );
            clear_quota_exhausted_if_active(&state_clone, &sid, "quota_reset_time_reached").await;
            wake_session_after_quota_lift(&state_clone, &sid);
        }
    });
    reset_timers()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(info.session_id.0.clone(), handle);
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
    cancel_reset_timer(session_id);
    external_owned()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
    timed_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
    expired_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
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
    // If a TUI screen poll re-reads a stale limit banner whose reset time already fired,
    // ignore it instead of re-entering quota_exhausted and re-arming a 24h wall-clock timer.
    if info.source == "tui_screen"
        && is_expired_reset_screen(&info.session_id, info.reset_at.as_deref())
    {
        return false;
    }
    // A genuinely new proxy error or new reset window supersedes any prior expired marker.
    expired_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&info.session_id.0);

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
                if info.retry_after_ms.is_none() {
                    info.retry_after_ms = existing.retry_after_ms;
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
                if existing.turn_interrupted {
                    info.turn_interrupted = true;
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
    state.core_events.request_health_refresh();

    let reset_at_ms = compute_reset_at_ms(
        info.reset_at.as_deref(),
        info.retry_after_ms,
        info.detected_at_ms,
    );
    let external_recovery = external_limit_recovery_enabled() || is_externally_owned(&info.session_id);
    let persisted = to_persisted_record(&info, reset_at_ms, external_recovery);
    if let Err(err) = DaemonState::new(&state.store)
        .upsert_quota_exhausted(&persisted, nexus_common::now())
        .await
    {
        tracing::warn!(
            target: "nexus::presence",
            session_id = %info.session_id,
            error = %err,
            "failed to persist quota_exhausted reset state"
        );
    }

    schedule_reset_timer_until(state, &info, reset_at_ms, external_recovery);
    let waiting_message = format_quota_waiting_message(info.reset_at.as_deref());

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
        message = %waiting_message,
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
                "agentId": info.agent_id,
                "agentName": info.agent_name,
                "harness": info.harness,
                "provider": info.provider,
                "accountRef": info.account_ref,
                "model": info.model,
                "resetAt": info.reset_at,
                "retryAfterMs": info.retry_after_ms,
                "source": info.source,
                "reason": info.reason,
                "turnInterrupted": info.turn_interrupted,
                "message": waiting_message,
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
    cancel_reset_timer(session_id);
    external_owned()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
    timed_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
    let removed = active_map()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&session_id.0);
    let removed_persisted = DaemonState::new(&state.store)
        .remove_quota_exhausted(&session_id.0, nexus_common::now())
        .await
        .unwrap_or(false);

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

    if removed.is_none() && !removed_persisted && !cleared_presence {
        return false;
    }
    state.core_events.request_health_refresh();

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

/// Clear active quota exhaustion and cancel any pending reset timer for every active runtime of
/// `(agent_id, harness)` (for example after switching or detaching an account binding), then wake
/// queued delivery.
pub async fn clear_for_agent_harness(
    state: &AppState,
    agent_id: &str,
    harness: &str,
    resolution: &str,
) -> usize {
    let runtimes = match AgentRuntimes::new(&state.store)
        .list_for_agent(agent_id, false)
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(
                target: "nexus::presence",
                agent_id = %agent_id,
                harness = %harness,
                error = %err,
                "failed to list runtimes when clearing quota_exhausted after account binding change"
            );
            return 0;
        }
    };
    let target_harness = harness.trim().to_ascii_lowercase();
    let mut cleared = 0usize;
    for rt in runtimes {
        if rt.harness.trim().to_ascii_lowercase() != target_harness {
            continue;
        }
        let sid = SessionId(rt.runtime_id);
        expired_resets()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&sid.0);
        if clear_quota_exhausted_if_active(state, &sid, resolution).await {
            wake_session_after_quota_lift(state, &sid);
            cleared += 1;
        }
    }
    cleared
}

/// Reconcile durable `quota_exhausted` sessions against persisted reset times (called on daemon
/// boot and periodic presence reconciliation):
/// - Prunes persisted quota records for sessions that no longer exist or are no longer in
///   `quota_exhausted` (never modifying `offline` or other presence states).
/// - If a `quota_exhausted` session has a persisted `reset_at_ms` that has already passed, lifts
///   it back to `online`, records the reset hint as expired so stale TUI banners never re-arm a
///   24-hour loop, and wakes queued delivery.
/// - If a `quota_exhausted` session has a persisted `reset_at_ms` still in the future, restores
///   in-memory tracking and re-arms the one-shot reset timer for the remaining duration.
/// - If a `quota_exhausted` session has no known reset time (untimed or written by an older
///   version), restores any persisted attribution without arming a fake timer; the next message
///   will retry the agent via [`clear_for_next_message_retry`].
pub async fn reconcile_persisted_quota(state: &AppState) {
    let daemon_state = DaemonState::new(&state.store);
    let persisted = match daemon_state.list_quota_exhausted().await {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(
                target: "nexus::presence",
                error = %err,
                "failed to load persisted quota_exhausted state during reconciliation"
            );
            return;
        }
    };
    let sessions = match Sessions::new(&state.store).list_all().await {
        Ok(rows) => rows,
        Err(err) => {
            tracing::warn!(
                target: "nexus::presence",
                error = %err,
                "failed to list sessions during quota_exhausted reconciliation"
            );
            return;
        }
    };

    let now_ms = nexus_common::now();
    let presence_by_sid: HashMap<String, Option<String>> = sessions
        .into_iter()
        .map(|row| (row.session_id.0, row.presence))
        .collect();

    for rec in persisted {
        let sid = SessionId(rec.session_id.clone());
        let is_quota_exhausted = presence_by_sid
            .get(&rec.session_id)
            .and_then(|p| p.as_deref())
            == Some("quota_exhausted");
        if !is_quota_exhausted {
            let _ = daemon_state
                .remove_quota_exhausted(&rec.session_id, now_ms)
                .await;
            continue;
        }

        let info = from_persisted_record(&rec);
        let external_recovery = rec.external_recovery || external_limit_recovery_enabled();
        if external_recovery {
            external_owned()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(sid.0.clone());
            {
                let mut guard = active_map()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.entry(sid.0.clone()).or_insert_with(|| info.clone());
            }
            if let Some(reset_ms) = rec.reset_at_ms {
                timed_resets()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(sid.0.clone(), reset_ms);
            }
            cancel_reset_timer(&sid);
            continue;
        }
        match rec.reset_at_ms {
            Some(reset_ms) if now_ms >= reset_ms => {
                let reset_key = normalize_reset_key(rec.reset_at.as_deref());
                expired_resets()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(
                        sid.0.clone(),
                        (ExpiredResetMatch::Hint(reset_key), now_ms),
                    );
                clear_quota_exhausted_if_active(state, &sid, "quota_reset_time_passed").await;
                wake_session_after_quota_lift(state, &sid);
            }
            Some(reset_ms) => {
                {
                    let mut guard = active_map()
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    guard.entry(sid.0.clone()).or_insert_with(|| info.clone());
                }
                timed_resets()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(sid.0.clone(), reset_ms);
                if !has_reset_timer(&sid) {
                    schedule_reset_timer_until(state, &info, Some(reset_ms), false);
                }
            }
            None => {
                let mut guard = active_map()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.entry(sid.0.clone()).or_insert(info);
            }
        }
    }
}

/// When a `quota_exhausted` session has NO known future reset timer (untimed error or legacy row
/// written by an older version before reset times were persisted), clear the hold on the next
/// incoming message so Nexus tries the agent again instead of holding it forever.
///
/// Never bypasses a session with an active future reset timer.
pub async fn clear_for_next_message_retry(state: &AppState, session_id: &SessionId) -> bool {
    if has_active_timed_reset(session_id) || is_externally_owned(session_id) {
        return false;
    }
    let active = active_for_session(session_id);
    let durable_exhausted = Sessions::new(&state.store)
        .find_by_session_id(session_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|row| row.presence.as_deref() == Some("quota_exhausted"));
    if active.is_none() && !durable_exhausted {
        return false;
    }
    if external_limit_recovery_enabled() {
        return false;
    }
    if let Ok(persisted) = DaemonState::new(&state.store).list_quota_exhausted().await {
        if persisted
            .iter()
            .any(|rec| rec.session_id == session_id.0 && rec.external_recovery)
        {
            external_owned()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(session_id.0.clone());
            return false;
        }
    }
    expired_resets()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(
            session_id.0.clone(),
            (ExpiredResetMatch::AnyBanner, nexus_common::now()),
        );
    let cleared =
        clear_quota_exhausted_if_active(state, session_id, "quota_retry_on_next_message").await;
    if cleared {
        if let Some(wiring) = state.loop_wiring.as_ref() {
            wiring.registry.clear_provider_limited_to_idle(session_id);
        }
    }
    cleared
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn parse_reset_delay_handles_retry_after_relative_rfc3339_and_wall_clock() {
        let now_ms = chrono::DateTime::parse_from_rfc3339("2026-12-26T04:32:00+08:00")
            .unwrap()
            .timestamp_millis();

        assert_eq!(parse_reset_delay_ms(None, Some(45_000), now_ms), Some(45_000));
        assert_eq!(
            parse_reset_delay_ms(Some("in 3h 45m"), None, now_ms),
            Some((3 * 3600 + 45 * 60) * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("in 45s"), None, now_ms),
            Some(45_000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("2026-12-26T05:09:00+08:00"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        // "5:09 AM (Asia/Manila)" is 37 minutes after 04:32+08:00.
        assert_eq!(
            parse_reset_delay_ms(Some("5:09 AM (Asia/Manila)"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("at 5:09 AM (Asia/Manila)"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("resets 5:09 AM (Asia/Manila)"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("in 45 seconds"), None, now_ms),
            Some(45_000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("in 5 minutes"), None, now_ms),
            Some(5 * 60 * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("in 2 hours 15 minutes"), None, now_ms),
            Some((2 * 3600 + 15 * 60) * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("Dec 26, 5:09 AM (Asia/Manila)"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        // 2026-12-26T04:32:00+08:00 == 2026-12-25T20:32:00Z -> 21:09 UTC is 37m later.
        assert_eq!(
            parse_reset_delay_ms(Some("9:09 PM UTC"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        assert_eq!(
            parse_reset_delay_ms(Some("5:09 AM +08:00"), None, now_ms),
            Some(37 * 60 * 1000)
        );
        assert_eq!(
            format_quota_waiting_message(Some("5:09 AM")),
            "Limit reached, back at 5:09 AM; messages wait"
        );
        assert_eq!(
            format_quota_waiting_message(None),
            "Limit reached; messages wait"
        );
    }

    #[tokio::test]
    async fn quota_reset_timer_lifts_quota_exhausted_at_reset_time_and_wakes_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("quota_reset_timer.db");
        let store = Arc::new(
            nexus_store::Store::open(db_path.to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();

        let sid = SessionId("s_quota_timer_1".into());
        Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: sid.clone(),
                name: Some("quota-timer-worker".into()),
                agent: Some("agy".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("ck_quota_timer".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&sid, nexus_contracts::Presence::Online)
            .await
            .unwrap();

        let epoch_before = store.events().runtime_activated().epoch();
        report_quota_exhausted(
            &state,
            QuotaExhaustedInfo {
                session_id: sid.clone(),
                agent_id: None,
                agent_name: Some("quota-timer-worker".into()),
                harness: "agy".into(),
                provider: Some("google".into()),
                account_ref: Some("acc_test".into()),
                model: Some("gemini-4-neon-medium".into()),
                reset_at: Some("5:09 AM".into()),
                retry_after_ms: Some(150),
                source: "proxy_error".into(),
                reason: "quota_exhausted".into(),
                turn_interrupted: true,
                detected_at_ms: nexus_common::now(),
            },
        )
        .await;

        assert!(active_for_session(&sid).is_some());
        let row_exhausted = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row_exhausted.presence.as_deref(), Some("quota_exhausted"));

        // Wait for the event-driven reset timer (150ms) to lift quota_exhausted automatically.
        for _ in 0..40 {
            if active_for_session(&sid).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        assert!(
            active_for_session(&sid).is_none(),
            "reset timer must automatically clear active quota_exhausted record"
        );
        let row_after = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row_after.presence.as_deref(),
            Some("online"),
            "reset timer must restore presence to online"
        );
        assert!(
            store.events().runtime_activated().epoch() > epoch_before,
            "reset timer must signal runtime_activated so queued work wakes immediately"
        );
        assert!(
            is_expired_reset_screen(&sid, Some("5:09 AM")),
            "expired reset hint must be recorded so stale TUI banners never re-arm a 24h loop"
        );
        assert!(
            is_expired_reset_screen(&sid, Some("resets 5:09 AM")),
            "prefix variants like 'resets 5:09 AM' and 'at 5:09 AM' must normalize to the same expired key"
        );
        assert!(is_expired_reset_screen(&sid, Some("at 5:09 AM")));

        // Stale TUI screen re-report with the same expired reset hint must be ignored.
        let reentered = report_quota_exhausted(
            &state,
            QuotaExhaustedInfo {
                session_id: sid.clone(),
                agent_id: None,
                agent_name: Some("quota-timer-worker".into()),
                harness: "agy".into(),
                provider: Some("google".into()),
                account_ref: Some("acc_test".into()),
                model: Some("gemini-4-neon-medium".into()),
                reset_at: Some("5:09 AM".into()),
                retry_after_ms: None,
                source: "tui_screen".into(),
                reason: "quota_exhausted".into(),
                turn_interrupted: false,
                detected_at_ms: nexus_common::now(),
            },
        )
        .await;
        assert!(
            !reentered,
            "stale TUI screen with expired reset hint must NOT re-enter quota_exhausted"
        );
        assert!(active_for_session(&sid).is_none());

        // Report #1 without retry_after_ms, followed by report #2 adding retry_after_ms,
        // must treat retry_after_ms as a semantic change and arm the reset timer.
        let sid2 = SessionId("s_quota_timer_update_2".into());
        Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: sid2.clone(),
                name: Some("quota-timer-worker-2".into()),
                agent: Some("agy".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("ck_quota_timer_2".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&sid2, nexus_contracts::Presence::Online)
            .await
            .unwrap();
        let base_info = QuotaExhaustedInfo {
            session_id: sid2.clone(),
            agent_id: None,
            agent_name: Some("quota-timer-worker-2".into()),
            harness: "agy".into(),
            provider: Some("google".into()),
            account_ref: Some("acc_test".into()),
            model: Some("gemini-4-neon-medium".into()),
            reset_at: None,
            retry_after_ms: None,
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: false,
            detected_at_ms: nexus_common::now(),
        };
        assert!(report_quota_exhausted(&state, base_info.clone()).await);
        assert!(!has_reset_timer(&sid2));

        let mut updated_info = base_info;
        updated_info.retry_after_ms = Some(120);
        updated_info.turn_interrupted = true;
        assert!(
            report_quota_exhausted(&state, updated_info).await,
            "adding retry_after_ms on report #2 must be detected as a change and arm timer"
        );
        assert!(external_limit_recovery_enabled_from_value(Some("1")));
        assert!(external_limit_recovery_enabled_from_value(Some("true")));
        assert!(!external_limit_recovery_enabled_from_value(Some("0")));
        assert!(!external_limit_recovery_enabled_from_value(None));
        for _ in 0..40 {
            if active_for_session(&sid2).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            active_for_session(&sid2).is_none(),
            "timer armed on report #2 retry_after_ms must lift quota_exhausted"
        );
    }

    #[test]
    fn activity_liveness_distinguishes_in_flight_turn_from_recent_proxy_error() {
        let tracker = crate::daemon::activity_liveness::ActivityLivenessTracker::new();
        let sid = "s_proxy_error_liveness";
        let now_ms = 10_000;
        assert!(!tracker.has_in_flight_turn(sid));

        tracker.record_proxy_request_seen(sid, now_ms);
        assert!(tracker.has_in_flight_turn(sid));

        // Recording proxy_error completion updates last_progress_ms (so has_recent_progress
        // stays true), but clears the in-flight request marker so a post-completion error
        // is not misclassified as interrupting an active turn.
        tracker.record_proxy_response_completed(sid, now_ms + 50);
        assert!(tracker.has_recent_progress(sid, now_ms + 100));
        assert!(!tracker.has_in_flight_turn(sid));

        // Active tool call still counts as in flight until ended.
        tracker.record_tool_call_started(sid, Some("call_1"), now_ms + 120);
        assert!(tracker.has_in_flight_turn(sid));
        tracker.record_tool_call_finished(sid, Some("call_1"), now_ms + 140);
        assert!(!tracker.has_in_flight_turn(sid));
    }

    #[tokio::test]
    async fn external_timed_reset_survives_early_prompt_retry_and_clears_on_lift() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ext_timed_reset.db");
        let store = Arc::new(
            nexus_store::Store::open(db_path.to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();
        let sid = SessionId("s_ext_timed_reset_hold".into());
        Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: sid.clone(),
                name: Some("ext-timed-worker".into()),
                agent: Some("other".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: Some("ck_ext_timed".into()),
                cwd: None,
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&sid, nexus_contracts::Presence::QuotaExhausted)
            .await
            .unwrap();

        let future_reset_ms = nexus_common::now() + 60_000;
        let info = QuotaExhaustedInfo {
            session_id: sid.clone(),
            agent_id: None,
            agent_name: Some("ext-timed-worker".into()),
            harness: "other".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_ext".into()),
            model: None,
            reset_at: Some(chrono::DateTime::from_timestamp_millis(future_reset_ms).unwrap().to_rfc3339()),
            retry_after_ms: Some(60_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: true,
            detected_at_ms: nexus_common::now(),
        };
        active_map()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(sid.0.clone(), info.clone());
        // Simulate external SDK recovery suppressing the internal timer while recording the deadline.
        schedule_reset_timer_until(&state, &info, Some(future_reset_ms), true);
        assert!(!has_reset_timer(&sid));
        assert!(has_active_timed_reset(&sid));
        assert!(is_externally_owned(&sid));

        // Early prompt retry must NOT lift an active timed hold even with no internal timer.
        assert!(!clear_for_next_message_retry(&state, &sid).await);
        let row = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.presence.as_deref(), Some("quota_exhausted"));

        // Explicit lift clears the tracked deadline and external ownership.
        assert!(clear_quota_exhausted_if_active(&state, &sid, "test_lift").await);
        assert!(!has_active_timed_reset(&sid));
        assert!(!is_externally_owned(&sid));

        // Re-inserting and calling clear_tracked_only also removes the deadline and ownership.
        schedule_reset_timer_until(&state, &info, Some(future_reset_ms), true);
        assert!(has_active_timed_reset(&sid));
        assert!(is_externally_owned(&sid));
        clear_tracked_only(&sid);
        assert!(!has_active_timed_reset(&sid));
        assert!(!is_externally_owned(&sid));
    }

    #[tokio::test]
    async fn external_recovery_overdue_hold_and_turn_interrupted_survive_restart_and_dm() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ext_overdue_restart.db");
        let store = Arc::new(
            nexus_store::Store::open(db_path.to_str().unwrap())
                .await
                .unwrap(),
        );
        store.migrate().await.unwrap();
        let mut cfg = nexus_common::Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();

        let ext_sid = SessionId("s_ext_overdue_restart".into());
        let def_sid = SessionId("s_def_overdue_restart".into());
        for (sid, name, ck) in [
            (&ext_sid, "ext-overdue", "ck_ext_overdue"),
            (&def_sid, "def-overdue", "ck_def_overdue"),
        ] {
            Sessions::new(&store)
                .create(nexus_store::repos::NewSession {
                    session_id: sid.clone(),
                    name: Some(name.into()),
                    agent: Some("other".into()),
                    kind: "agent".into(),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: None,
                    client_key: Some(ck.into()),
                    cwd: None,
                    project: "default".into(),
                    transport: Some("pty".into()),
                })
                .await
                .unwrap();
            Sessions::new(&store)
                .set_presence(sid, nexus_contracts::Presence::QuotaExhausted)
                .await
                .unwrap();
        }

        let past_reset_ms = nexus_common::now() - 30_000;
        let past_iso = chrono::DateTime::from_timestamp_millis(past_reset_ms)
            .unwrap()
            .to_rfc3339();
        let ext_info = QuotaExhaustedInfo {
            session_id: ext_sid.clone(),
            agent_id: None,
            agent_name: Some("ext-overdue".into()),
            harness: "other".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_ext".into()),
            model: None,
            reset_at: Some(past_iso.clone()),
            retry_after_ms: Some(1_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: true,
            detected_at_ms: past_reset_ms - 1_000,
        };
        let def_info = QuotaExhaustedInfo {
            session_id: def_sid.clone(),
            agent_id: None,
            agent_name: Some("def-overdue".into()),
            harness: "other".into(),
            provider: Some("anthropic".into()),
            account_ref: Some("acc_def".into()),
            model: None,
            reset_at: Some(past_iso),
            retry_after_ms: Some(1_000),
            source: "proxy_error".into(),
            reason: "quota_exhausted".into(),
            turn_interrupted: true,
            detected_at_ms: past_reset_ms - 1_000,
        };

        let ds = DaemonState::new(&store);
        ds.upsert_quota_exhausted(&to_persisted_record(&ext_info, Some(past_reset_ms), true), past_reset_ms)
            .await
            .unwrap();
        ds.upsert_quota_exhausted(&to_persisted_record(&def_info, Some(past_reset_ms), false), past_reset_ms)
            .await
            .unwrap();

        // Simulate daemon restart (in-memory maps cleared).
        clear_tracked_only(&ext_sid);
        clear_tracked_only(&def_sid);

        // Even BEFORE reconcile_persisted_quota runs, a DM arriving between reset and script
        // release must NOT clear the externally owned hold, and handle_supervision_owned_wake
        // at reset + 30s must return true (preserving pending mail, never falling through).
        let ext_row = Sessions::new(&store)
            .find_by_session_id(&ext_sid)
            .await
            .unwrap()
            .unwrap();
        assert!(
            state.handle_supervision_owned_wake(&ext_row).await,
            "pre-reconcile wake at reset+30s must preserve pending mail for external hold"
        );
        assert!(!clear_for_next_message_retry(&state, &ext_sid).await);
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&ext_sid)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("quota_exhausted")
        );

        // Reconcile after restart:
        // - external hold stays quota_exhausted with turn_interrupted=true and external ownership
        // - default hold (external_recovery=false) lifts to online and wakes delivery
        let epoch_before = store.events().runtime_activated().epoch();
        reconcile_persisted_quota(&state).await;

        let restored_ext = active_for_session(&ext_sid).expect("external hold must be restored");
        assert!(restored_ext.turn_interrupted, "turn_interrupted must survive restart");
        assert!(is_externally_owned(&ext_sid), "external ownership must survive restart");
        assert!(!has_reset_timer(&ext_sid), "internal timer must stay suppressed");
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&ext_sid)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("quota_exhausted")
        );

        // Wake and DM arriving after reconcile while overdue (reset+30s) and waiting for script
        // must still preserve pending mail and NOT release.
        let ext_row_after = Sessions::new(&store)
            .find_by_session_id(&ext_sid)
            .await
            .unwrap()
            .unwrap();
        assert!(
            state.handle_supervision_owned_wake(&ext_row_after).await,
            "post-reconcile wake at reset+30s must preserve pending mail for external hold"
        );
        assert!(!clear_for_next_message_retry(&state, &ext_sid).await);
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&ext_sid)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("quota_exhausted")
        );

        // Default timer hold MUST still lift on overdue boot reconcile and wake delivery.
        assert!(active_for_session(&def_sid).is_none());
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&def_sid)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("online")
        );
        assert!(store.events().runtime_activated().epoch() > epoch_before);

        // Explicit cleanup leaves no global map state behind.
        assert!(clear_quota_exhausted_if_active(&state, &ext_sid, "script_released").await);
        assert!(!is_externally_owned(&ext_sid));
    }
}
