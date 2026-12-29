//! Per-message delivery timeline logging and >30s redacted hold snapshots (T-1194).
//!
//! All events emit on [`nexus_common::log::DELIVERY_TIMELINE_TARGET`] (`nexus::delivery_timeline`),
//! which [`nexus_common::init_tracing`] always admits at `INFO`/`WARN` into normal Nexus logs.
//! Every log line carries `message_id` / `message_ids` so operators can grep one message's full
//! delivery lifecycle without any custom CLI command.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use nexus_common::log::DELIVERY_TIMELINE_TARGET;
use nexus_pty::TuiSubmitStrategy;

/// Hold duration after which a redacted composer + footer snapshot is emitted.
pub const HOLD_SNAPSHOT_THRESHOLD: Duration = Duration::from_secs(30);
/// Maximum number of concurrent held-message keys tracked in memory.
const MAX_TRACKED_HELD_KEYS: usize = 512;
/// Maximum UTF-8 character budget per snapshot field (`composer` or `footer`).
const MAX_SNAPSHOT_CHARS: usize = 1024;

/// Task-local delivery trace metadata propagated across headed delivery futures.
#[derive(Clone, Debug, Default)]
pub struct DeliveryTraceContext {
    pub session_id: String,
    pub message_ids: Vec<String>,
}

tokio::task_local! {
    pub static ACTIVE_DELIVERY_TRACE: DeliveryTraceContext;
}

/// Run `fut` with the active delivery trace context bound in task-local storage.
pub async fn with_delivery_trace<F: std::future::Future>(
    session_id: impl Into<String>,
    message_ids: Vec<String>,
    fut: F,
) -> F::Output {
    ACTIVE_DELIVERY_TRACE
        .scope(
            DeliveryTraceContext {
                session_id: session_id.into(),
                message_ids,
            },
            fut,
        )
        .await
}

/// Snapshot the currently active task-local delivery trace context, if any.
pub fn current_delivery_trace() -> Option<DeliveryTraceContext> {
    ACTIVE_DELIVERY_TRACE.try_with(Clone::clone).ok()
}

fn format_ids(message_ids: &[String]) -> String {
    if message_ids.is_empty() {
        "-".to_string()
    } else {
        message_ids.join(",")
    }
}

/// Stage 1: message accepted onto the bus for delivery.
pub fn log_accepted(message_id: &str, from: &str, to: &str, kind: &str) {
    log_accepted_timed(message_id, from, to, kind, 0);
}

/// Stage 1 with explicit acceptance timing.
pub fn log_accepted_timed(message_id: &str, from: &str, to: &str, kind: &str, duration_ms: u64) {
    let trace_id = nexus_common::new_trace_id();
    let agent = to
        .strip_prefix("dm:")
        .or_else(|| to.strip_prefix("agent:"))
        .unwrap_or(to);
    tracing::info!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "accepted",
        outcome = "ok",
        trace_id = %trace_id,
        agent = %agent,
        client_message_id = %message_id,
        message_id = %message_id,
        from = %from,
        to = %to,
        kind = %kind,
        duration_ms,
        "delivery timeline: accepted"
    );
}

/// Stage 2: message batch queued/claimed for consumer delivery.
pub fn log_queued(session_id: &str, message_ids: &[String], count: usize) {
    let ids = format_ids(message_ids);
    let trace_id = nexus_common::new_trace_id();
    let head = message_ids.first().map(String::as_str).unwrap_or("");
    tracing::info!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "queued",
        outcome = "ok",
        trace_id = %trace_id,
        agent = %session_id,
        session = %session_id,
        session_id = %session_id,
        client_message_id = head,
        message_ids = %ids,
        count,
        duration_ms = 0u64,
        "delivery timeline: queued for consumer"
    );
}

/// Stage 3: headed delivery paste attempted.
pub fn log_paste_attempted(session_id: &str, label: &str, message_ids: &[String]) {
    let ids = format_ids(message_ids);
    tracing::info!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "paste_attempted",
        session = %session_id,
        label = %label,
        message_ids = %ids,
        "delivery timeline: paste attempted"
    );
}

/// Stage 4: headed delivery gate decision (typing_guard, dialog_detected + matched words,
/// composer_not_empty, agent_busy, sent, etc.).
pub fn log_gate_decision(
    session_id: &str,
    label: &str,
    message_ids: &[String],
    decision: &str,
    reason: &str,
    matched_words: Option<&str>,
) {
    let ids = format_ids(message_ids);
    let matched = matched_words.unwrap_or("-");
    tracing::info!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "gate_decision",
        session = %session_id,
        label = %label,
        message_ids = %ids,
        decision = %decision,
        reason = %reason,
        matched_words = %matched,
        "delivery timeline: gate decision"
    );
}

/// Stage 5: submit (Enter) written to the harness PTY.
pub fn log_submit_pressed(session_id: &str, label: &str, message_ids: &[String], attempt: usize) {
    let ids = format_ids(message_ids);
    tracing::info!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "submit_pressed",
        session = %session_id,
        label = %label,
        message_ids = %ids,
        attempt,
        "delivery timeline: submit pressed"
    );
}

/// Stage 6: harness receipt / delivery settlement outcome.
pub fn log_receipt(session_id: &str, message_ids: &[String], outcome: &str, detail: &str) {
    let ids = format_ids(message_ids);
    let trace_id = nexus_common::new_trace_id();
    let head = message_ids.first().map(String::as_str).unwrap_or("");
    if outcome == "uncertain" || outcome == "error" {
        tracing::warn!(
            target: DELIVERY_TIMELINE_TARGET,
            stage = "receipt",
            trace_id = %trace_id,
            agent = %session_id,
            session = %session_id,
            session_id = %session_id,
            client_message_id = head,
            message_ids = %ids,
            outcome = %outcome,
            detail = %detail,
            "delivery timeline: receipt"
        );
    } else {
        tracing::info!(
            target: DELIVERY_TIMELINE_TARGET,
            stage = "receipt",
            trace_id = %trace_id,
            agent = %session_id,
            session = %session_id,
            session_id = %session_id,
            client_message_id = head,
            message_ids = %ids,
            outcome = %outcome,
            detail = %detail,
            "delivery timeline: receipt"
        );
    }
}

#[derive(Clone, Copy, Debug)]
struct HeldEntry {
    first_held_at: Instant,
    last_snapshot_at: Option<Instant>,
}

fn held_tracker() -> &'static Mutex<HashMap<String, HeldEntry>> {
    static TRACKER: OnceLock<Mutex<HashMap<String, HeldEntry>>> = OnceLock::new();
    TRACKER.get_or_init(|| Mutex::new(HashMap::new()))
}

fn held_key(session_id: &str, message_ids: &[String]) -> String {
    let first = message_ids.first().map(String::as_str).unwrap_or("direct");
    format!("{session_id}:{first}")
}

/// Clear hold tracking once a message batch has been submitted or settled.
pub fn clear_held(session_id: &str, message_ids: &[String]) {
    let key = held_key(session_id, message_ids);
    if let Ok(mut map) = held_tracker().lock() {
        map.remove(&key);
    }
}

/// Fast-path check (no screen capture or redaction) that records the start of a hold and
/// returns `true` only once the hold has exceeded `threshold` (30s) and a snapshot is due.
pub fn is_snapshot_due(
    session_id: &str,
    message_ids: &[String],
    now: Instant,
    threshold: Duration,
) -> bool {
    let key = held_key(session_id, message_ids);
    let Ok(mut map) = held_tracker().lock() else {
        return false;
    };
    if map.len() >= MAX_TRACKED_HELD_KEYS && !map.contains_key(&key) {
        if let Some(oldest) = map
            .iter()
            .min_by_key(|(_, e)| e.first_held_at)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest);
        }
    }
    let entry = map.entry(key).or_insert(HeldEntry {
        first_held_at: now,
        last_snapshot_at: None,
    });
    if now.saturating_duration_since(entry.first_held_at) < threshold {
        return false;
    }
    entry
        .last_snapshot_at
        .is_none_or(|last| now.saturating_duration_since(last) >= threshold)
}

/// Track how long `message_ids` on `session_id` have been held; once `>= threshold` (30s) has
/// elapsed (and at most once per `threshold` thereafter), emit a `WARN` event with a redacted
/// composer and footer snapshot. Returns `true` when a snapshot event was emitted.
#[allow(clippy::too_many_arguments)]
pub fn record_held_and_maybe_snapshot(
    session_id: &str,
    message_ids: &[String],
    reason: &str,
    matched_words: Option<&str>,
    full_pane: &str,
    strategy: TuiSubmitStrategy,
    now: Instant,
    threshold: Duration,
) -> bool {
    let key = held_key(session_id, message_ids);
    let held_secs = {
        let Ok(mut map) = held_tracker().lock() else {
            return false;
        };
        if map.len() >= MAX_TRACKED_HELD_KEYS && !map.contains_key(&key) {
            // Evict the oldest entry to keep memory strictly bounded.
            if let Some(oldest) = map
                .iter()
                .min_by_key(|(_, e)| e.first_held_at)
                .map(|(k, _)| k.clone())
            {
                map.remove(&oldest);
            }
        }
        let entry = map.entry(key).or_insert(HeldEntry {
            first_held_at: now,
            last_snapshot_at: None,
        });
        let elapsed = now.saturating_duration_since(entry.first_held_at);
        if elapsed < threshold {
            return false;
        }
        if let Some(last) = entry.last_snapshot_at {
            if now.saturating_duration_since(last) < threshold {
                return false;
            }
        }
        entry.last_snapshot_at = Some(now);
        elapsed.as_secs()
    };

    let (composer, footer) = redact_composer_and_footer(full_pane, strategy);
    let ids = format_ids(message_ids);
    let matched = matched_words.unwrap_or("-");
    tracing::warn!(
        target: DELIVERY_TIMELINE_TARGET,
        stage = "held_snapshot",
        session = %session_id,
        message_ids = %ids,
        held_secs,
        reason = %reason,
        matched_words = %matched,
        composer = %composer,
        footer = %footer,
        "delivery timeline: message held >30s; redacted composer and footer snapshot"
    );
    true
}

fn is_box_rule_line(line: &str) -> bool {
    let trimmed = line.trim();
    !trimmed.is_empty()
        && trimmed.chars().all(|c| {
            matches!(
                c,
                '─' | '━'
                    | '═'
                    | '┄'
                    | '┈'
                    | '-'
                    | '_'
                    | '╭'
                    | '╮'
                    | '╰'
                    | '╯'
                    | '┌'
                    | '┐'
                    | '└'
                    | '┘'
                    | '├'
                    | '┤'
            )
        })
}

fn prompt_glyph_split(line: &str) -> Option<(&str, &str)> {
    let trimmed_start = line.trim_start();
    for glyph in ['❯', '›', '>'] {
        if let Some(rest) = trimmed_start.strip_prefix(glyph) {
            let prefix_len = line.len() - trimmed_start.len() + glyph.len_utf8();
            return Some((&line[..prefix_len], rest));
        }
    }
    None
}

fn redact_composer_line(line: &str) -> String {
    if line.trim().is_empty() || is_box_rule_line(line) {
        return line.trim_end().to_string();
    }
    if let Some((prefix, rest)) = prompt_glyph_split(line) {
        let trimmed = rest.trim();
        if trimmed.is_empty() {
            return prefix.to_string();
        }
        if trimmed.starts_with("[Pasted ") || trimmed.starts_with("[Pasted#") {
            return format!("{prefix} {}", scrub_secrets(trimmed));
        }
        return format!("{prefix} [redacted:{}ch]", trimmed.chars().count());
    }
    let trimmed = line.trim();
    if trimmed.starts_with("[Pasted ") || trimmed.starts_with("[Pasted#") {
        return scrub_secrets(trimmed);
    }
    format!("[redacted:{}ch]", trimmed.chars().count())
}

fn looks_like_secret_token(word: &str) -> bool {
    let clean =
        word.trim_matches(|c: char| matches!(c, '"' | '\'' | ',' | ';' | ')' | '(' | ']' | '['));
    if clean.starts_with("sk-")
        || clean.starts_with("ghp_")
        || clean.starts_with("gho_")
        || clean.starts_with("ghu_")
        || clean.starts_with("xoxb-")
        || clean.starts_with("xoxp-")
        || clean.starts_with("AIza")
        || clean.starts_with("tok_")
        || clean.starts_with("eyJ")
    {
        return true;
    }
    let lower = clean.to_ascii_lowercase();
    if lower.starts_with("api_key=")
        || lower.starts_with("apikey=")
        || lower.starts_with("token=")
        || lower.starts_with("password=")
        || lower.starts_with("secret=")
        || lower.starts_with("authorization=")
    {
        return true;
    }
    clean.len() >= 24
        && clean
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/' | '+' | '='))
        && clean.chars().any(|c| c.is_ascii_digit())
        && clean.chars().any(|c| c.is_ascii_alphabetic())
}

fn scrub_secrets(input: &str) -> String {
    let mut out = Vec::new();
    let mut redact_next = false;
    for token in input.split_whitespace() {
        if redact_next {
            out.push("[REDACTED]".to_string());
            redact_next = false;
            continue;
        }
        if token.eq_ignore_ascii_case("bearer") || token.eq_ignore_ascii_case("basic") {
            out.push(token.to_string());
            redact_next = true;
            continue;
        }
        if looks_like_secret_token(token) {
            out.push("[REDACTED]".to_string());
        } else {
            out.push(token.to_string());
        }
    }
    out.join(" ")
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

/// Extract and redact the composer and footer regions from a full terminal pane snapshot.
/// Preserves structural TUI chrome (prompt glyph, box borders, paste placeholder markers,
/// status/footer indicators) while redacting user/message draft text and secret tokens.
pub fn redact_composer_and_footer(
    full_pane: &str,
    _strategy: TuiSubmitStrategy,
) -> (String, String) {
    let lines: Vec<&str> = full_pane.lines().collect();
    // Locate the last prompt glyph line in the lower portion of the screen.
    let prompt_idx = lines.iter().rposition(|l| prompt_glyph_split(l).is_some());

    let (composer_slice, footer_slice) = match prompt_idx {
        Some(pidx) => {
            let start = if pidx > 0 && is_box_rule_line(lines[pidx - 1]) {
                pidx - 1
            } else {
                pidx
            };
            let mut end = (pidx + 1).min(lines.len());
            for (offset, line) in lines.iter().enumerate().skip(pidx + 1).take(12) {
                if is_box_rule_line(line) {
                    end = offset + 1;
                    break;
                }
                if line.trim().is_empty() {
                    break;
                }
                end = offset + 1;
            }
            (&lines[start..end], &lines[end..])
        }
        None => {
            let tail_start = lines.len().saturating_sub(6);
            (&lines[0..0], &lines[tail_start..])
        }
    };

    let composer = if composer_slice.is_empty() {
        "<no composer detected>".to_string()
    } else {
        composer_slice
            .iter()
            .map(|l| redact_composer_line(l))
            .collect::<Vec<_>>()
            .join(" | ")
    };

    let footer = footer_slice
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .take(6)
        .map(scrub_secrets)
        .collect::<Vec<_>>()
        .join(" | ");

    (
        truncate_chars(&composer, MAX_SNAPSHOT_CHARS),
        truncate_chars(
            if footer.is_empty() {
                "<empty>"
            } else {
                &footer
            },
            MAX_SNAPSHOT_CHARS,
        ),
    )
}
