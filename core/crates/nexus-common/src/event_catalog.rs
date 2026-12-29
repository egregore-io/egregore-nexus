//! Unified structured logging schema, event catalog, secret scrubbing, and binary drift tracking (T-1414).
//!
//! Shared across Rust core, Gateway, nexus-proxy, and Lens so every service emits and filters
//! the same JSON record fields and stable dotted event names.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::time::now;

/// Current structured log record schema version.
pub const LOG_SCHEMA_VERSION: u32 = 1;

/// Maximum bytes retained for `error.stderr_tail` (4 KiB, secret-scrubbed).
pub const MAX_STDERR_TAIL_BYTES: usize = 4096;

/// Default retention window for `debug` and `info` rows in `logs.db` (T-1901: 3 days).
pub const DEFAULT_LOG_RETENTION_DAYS: u64 = 3;

/// Default retention window for `warn` and `error` rows in `logs.db` (T-1901 / D-95: 30 days).
pub const DEFAULT_LOG_WARN_ERROR_RETENTION_DAYS: u64 = 30;

/// Default retention window before archiving rows out of `logs.db` (D-95: 30 days).
pub const DEFAULT_LOG_ARCHIVE_DAYS: u64 = DEFAULT_LOG_WARN_ERROR_RETENTION_DAYS;

/// Generate a globally unique correlation ID (`tr_<32-hex>`).
pub fn new_trace_id() -> String {
    format!("tr_{}", uuid::Uuid::new_v4().simple())
}

/// Severity level for structured log records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "debug" | "trace" => Some(Self::Debug),
            "info" => Some(Self::Info),
            "warn" | "warning" => Some(Self::Warn),
            "error" | "err" | "fatal" => Some(Self::Error),
            _ => None,
        }
    }

    pub const fn rank(self) -> u8 {
        match self {
            Self::Debug => 10,
            Self::Info => 20,
            Self::Warn => 30,
            Self::Error => 40,
        }
    }
}

/// Machine-filterable outcome of a logged action or hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogOutcome {
    Ok,
    Fail,
    Retry,
    Skip,
    Held,
    Timeout,
    Cancelled,
}

impl LogOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Fail => "fail",
            Self::Retry => "retry",
            Self::Skip => "skip",
            Self::Held => "held",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ok" | "accepted" | "delivered" => Some(Self::Ok),
            "fail" | "failed" | "error" | "rejected" => Some(Self::Fail),
            "retry" | "retried" => Some(Self::Retry),
            "skip" | "skipped" => Some(Self::Skip),
            "held" | "queued" | "uncertain" | "deferred" => Some(Self::Held),
            "timeout" | "timed_out" => Some(Self::Timeout),
            "cancelled" | "canceled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Structured error payload capturing real, unmasked causes (secret-scrubbed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LogErrorDetail {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_tail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
}

/// Canonical structured log record stored in `logs.db`, JSONL spools, and 30-day archives.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StructuredLogRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    pub v: u32,
    pub ts_ms: i64,
    pub ts: String,
    pub level: LogLevel,
    pub component: String,
    pub event: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<LogOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<LogErrorDetail>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl StructuredLogRecord {
    pub fn new(
        level: LogLevel,
        component: impl Into<String>,
        event: impl Into<String>,
        summary: impl Into<String>,
        node: impl Into<String>,
    ) -> Self {
        let ts_ms = now();
        Self {
            id: None,
            v: LOG_SCHEMA_VERSION,
            ts_ms,
            ts: format_rfc3339_ms(ts_ms),
            level,
            component: component.into(),
            event: event.into(),
            summary: scrub_secrets(&summary.into()),
            outcome: None,
            trace_id: None,
            node: node.into(),
            agent: None,
            session_id: None,
            client_message_id: None,
            duration_ms: None,
            error: None,
            data: None,
        }
    }

    pub fn sanitized(mut self) -> Self {
        self.summary = scrub_secrets(&self.summary);
        if let Some(err) = self.error.as_mut() {
            err.message = scrub_secrets(&err.message);
            if let Some(cause) = err.cause.as_ref() {
                err.cause = Some(scrub_secrets(cause));
            }
            if let Some(tail) = err.stderr_tail.as_ref() {
                err.stderr_tail = Some(truncate_stderr_tail(tail));
            }
        }
        if let Some(data) = self.data.as_mut() {
            scrub_json_value(data);
        }
        self
    }
}

/// Format an epoch millisecond timestamp as RFC3339 UTC with millisecond precision.
pub fn format_rfc3339_ms(ts_ms: i64) -> String {
    let secs = ts_ms.div_euclid(1000);
    let millis = ts_ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Format `YYYY-MM` bucket name for 30-day archive files.
pub fn archive_month_bucket(ts_ms: i64) -> String {
    let days = ts_ms.div_euclid(1000).div_euclid(86_400);
    let (year, month, _) = civil_from_days(days);
    format!("{year:04}-{month:02}")
}

/// Howard Hinnant's civil-from-days algorithm (UTC proleptic Gregorian).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Parse a relative duration (`30s`, `10m`, `2h`, `7d`), epoch ms, or RFC3339 timestamp into epoch ms.
pub fn parse_time_spec(spec: &str, now_ms: i64) -> Result<i64, String> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err("empty time specification".into());
    }
    if let Ok(epoch) = trimmed.parse::<i64>() {
        // Treat 10-digit values as seconds, larger as milliseconds.
        return Ok(if epoch.abs() < 100_000_000_000 {
            epoch * 1000
        } else {
            epoch
        });
    }
    let last = trimmed.chars().last().unwrap_or_default();
    if matches!(last, 's' | 'm' | 'h' | 'd' | 'w') && trimmed.len() >= 2 {
        let num_part = &trimmed[..trimmed.len() - 1];
        if let Ok(amount) = num_part.parse::<i64>() {
            if amount < 0 {
                return Err(format!("negative duration: {trimmed}"));
            }
            let mult_ms: i64 = match last {
                's' => 1_000,
                'm' => 60_000,
                'h' => 3_600_000,
                'd' => 86_400_000,
                'w' => 604_800_000,
                _ => unreachable!(),
            };
            return Ok(now_ms.saturating_sub(amount.saturating_mul(mult_ms)));
        }
    }
    parse_rfc3339_utc_ms(trimmed).ok_or_else(|| {
        format!("unsupported time value '{trimmed}' (expected e.g. 10m, 2h, 7d, or YYYY-MM-DDTHH:MM:SSZ)")
    })
}

fn parse_rfc3339_utc_ms(raw: &str) -> Option<i64> {
    // Minimal parser for YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS(.sss)?Z
    let s = raw
        .trim()
        .strip_suffix('Z')
        .or_else(|| raw.trim().strip_suffix('z'))
        .unwrap_or(raw.trim());
    let (date_part, time_part) = match s.split_once('T').or_else(|| s.split_once(' ')) {
        Some((d, t)) => (d, Some(t)),
        None => (s, None),
    };
    let mut d_it = date_part.split('-');
    let year: i64 = d_it.next()?.parse().ok()?;
    let month: u32 = d_it.next()?.parse().ok()?;
    let day: u32 = d_it.next()?.parse().ok()?;
    if d_it.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (hour, min, sec, millis) = if let Some(tp) = time_part {
        let (hms, frac) = match tp.split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (tp, None),
        };
        let mut t_it = hms.split(':');
        let h: i64 = t_it.next()?.parse().ok()?;
        let m: i64 = t_it.next()?.parse().ok()?;
        let sc: i64 = t_it.next().unwrap_or("0").parse().ok()?;
        if h > 23 || m > 59 || sc > 59 {
            return None;
        }
        let ms = if let Some(f) = frac {
            let digits: String = f.chars().take(3).collect();
            let padded = format!("{digits:0<3}");
            padded.parse::<i64>().ok()?
        } else {
            0
        };
        (h, m, sc, ms)
    } else {
        (0, 0, 0, 0)
    };
    let days = days_from_civil(year, month, day);
    Some(days * 86_400_000 + hour * 3_600_000 + min * 60_000 + sec * 1000 + millis)
}

/// Glob match supporting `*` (any sequence) and `?` (single char), case-insensitive on ASCII.
pub fn event_matches_glob(pattern: &str, value: &str) -> bool {
    let p: Vec<u8> = pattern.trim().to_ascii_lowercase().into_bytes();
    let v: Vec<u8> = value.trim().to_ascii_lowercase().into_bytes();
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);
    while vi < v.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == v[vi]) {
            pi += 1;
            vi += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_idx = Some(pi);
            match_idx = vi;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            vi = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

const SENSITIVE_KEY_SUBSTRINGS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "client_key",
    "authorization",
    "cookie",
    "csrf",
    "private_key",
    "access_key",
    "credential",
    "bearer",
];

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    // Safe non-secret identifier fields that happen to contain "token" or "key" in harmless contexts:
    if matches!(
        lower.as_str(),
        "token_count"
            | "input_tokens"
            | "output_tokens"
            | "cache_tokens"
            | "cache_read_tokens"
            | "cache_creation_tokens"
            | "cache_write_tokens"
            | "reasoning_tokens"
            | "total_tokens"
            | "idempotency_key"
    ) {
        return false;
    }
    SENSITIVE_KEY_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
}

/// Redact tokens, auth headers, cookies, and API keys from arbitrary log text.
pub fn scrub_secrets(input: &str) -> String {
    let mut out = input.to_string();
    // Scrub Bearer / Basic tokens
    out = scrub_prefix_token(&out, "Bearer ");
    out = scrub_prefix_token(&out, "bearer ");
    out = scrub_prefix_token(&out, "Basic ");
    out = scrub_prefix_token(&out, "basic ");
    // Scrub well-known API key / OAuth / plugin token / JWT prefixes
    for prefix in [
        "sk-ant-", "sk-proj-", "sk-", "ghp_", "gho_", "xoxb-", "xoxp-", "nx_", "ya29.", "AIza",
        "eyJ",
    ] {
        out = scrub_inline_prefix(&out, prefix);
    }
    // Scrub sensitive env/header/JSON assignments (KEY=VALUE or Key: VALUE)
    for key in [
        "NEXUS_CLIENT_KEY",
        "NEXUS_MCP_TOKEN",
        "NEXUS_PLUGIN_DB_TOKEN",
        "NEXUS_ACCOUNTS_SANDBOX_KEY_B64",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "ANTHROPIC_API_KEY",
        "OPENAI_API_KEY",
        "GEMINI_API_KEY",
        "Authorization",
        "Cookie",
        "x-nexus-csrf",
        "nexus_human",
        "nexus_csrf",
        "pluginToken",
        "access_token",
        "accessToken",
        "refresh_token",
        "refreshToken",
    ] {
        out = scrub_key_assignment(&out, key);
    }
    out
}

fn scrub_prefix_token(text: &str, prefix: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find(prefix) {
        result.push_str(&rest[..idx + prefix.len()]);
        let after = &rest[idx + prefix.len()..];
        let tok_len = after
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | '}' | ')'))
            .unwrap_or(after.len());
        if tok_len >= 6 {
            result.push_str("[REDACTED]");
            rest = &after[tok_len..];
        } else {
            result.push_str(&after[..tok_len]);
            rest = &after[tok_len..];
        }
    }
    result.push_str(rest);
    result
}

fn scrub_inline_prefix(text: &str, prefix: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(idx) = rest.find(prefix) {
        let before_ok = idx == 0
            || !rest[..idx]
                .chars()
                .next_back()
                .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
        let after = &rest[idx + prefix.len()..];
        let tok_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.')))
            .unwrap_or(after.len());
        if before_ok && tok_len >= 12 {
            result.push_str(&rest[..idx]);
            result.push_str("[REDACTED]");
            rest = &after[tok_len..];
        } else {
            result.push_str(&rest[..idx + prefix.len()]);
            rest = after;
        }
    }
    result.push_str(rest);
    result
}

fn scrub_key_assignment(text: &str, key: &str) -> String {
    let lower_text = text.to_ascii_lowercase();
    let lower_key = key.to_ascii_lowercase();
    let mut result = String::with_capacity(text.len());
    let mut offset = 0usize;
    while let Some(rel) = lower_text[offset..].find(&lower_key) {
        let pos = offset + rel;
        let after_key = pos + key.len();
        let tail = &text[after_key..];
        let sep_len = if tail.starts_with('=') {
            1
        } else if tail.starts_with(": ") {
            2
        } else if tail.starts_with(':') {
            1
        } else {
            result.push_str(&text[offset..after_key]);
            offset = after_key;
            continue;
        };
        result.push_str(&text[offset..after_key + sep_len]);
        let val_start = after_key + sep_len;
        let val_tail = &text[val_start..];
        let val_len = val_tail
            .find(|c: char| {
                matches!(c, '\n' | '\r' | ';' | '"' | '\'' | '}' | ',') || c.is_whitespace()
            })
            .unwrap_or(val_tail.len());
        if val_len > 0 {
            result.push_str("[REDACTED]");
        }
        offset = val_start + val_len;
    }
    result.push_str(&text[offset..]);
    result
}

/// Recursively scrub sensitive keys and string values inside structured JSON metadata.
pub fn scrub_json_value(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_sensitive_key(k) {
                    *v = Value::String("[REDACTED]".into());
                } else {
                    scrub_json_value(v);
                }
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_json_value(item);
            }
        }
        Value::String(s) => {
            let scrubbed = scrub_secrets(s);
            if scrubbed != *s {
                *s = scrubbed;
            }
        }
        _ => {}
    }
}

/// Keep the trailing `MAX_STDERR_TAIL_BYTES` bytes of child stderr, UTF-8 safe and secret-scrubbed.
pub fn truncate_stderr_tail(raw: &str) -> String {
    let scrubbed = scrub_secrets(raw.trim());
    if scrubbed.len() <= MAX_STDERR_TAIL_BYTES {
        return scrubbed;
    }
    let mut start = scrubbed.len() - MAX_STDERR_TAIL_BYTES;
    while start < scrubbed.len() && !scrubbed.is_char_boundary(start) {
        start += 1;
    }
    format!("…{}", &scrubbed[start..])
}

/// Canonical event catalog entry describing one stable dotted event name.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct EventCatalogEntry {
    pub event: &'static str,
    pub component: &'static str,
    pub default_level: &'static str,
    pub description: &'static str,
}

/// Single source of truth for stable dotted event names across Nexus and Lens.
pub const EVENT_CATALOG: &[EventCatalogEntry] = &[
    // daemon.*
    EventCatalogEntry { event: "daemon.boot.start", component: "daemon", default_level: "info", description: "Daemon startup initiated" },
    EventCatalogEntry { event: "daemon.boot.ready", component: "daemon", default_level: "info", description: "Daemon booted and serving IPC" },
    EventCatalogEntry { event: "daemon.shutdown", component: "daemon", default_level: "info", description: "Daemon shutdown initiated or completed" },
    EventCatalogEntry { event: "daemon.config.loaded", component: "daemon", default_level: "info", description: "Configuration loaded and effective sources resolved" },
    EventCatalogEntry { event: "daemon.dropin.checked", component: "daemon", default_level: "info", description: "Systemd/service drop-in checked" },
    EventCatalogEntry { event: "daemon.dropin.changed", component: "daemon", default_level: "warn", description: "Systemd/service drop-in created or modified" },
    EventCatalogEntry { event: "daemon.binary.snapshot", component: "daemon", default_level: "info", description: "Binary path, resolved symlink, inode, and SHA-256 recorded" },
    EventCatalogEntry { event: "daemon.binary.changed", component: "daemon", default_level: "warn", description: "Binary or symlink target changed since previous snapshot" },
    EventCatalogEntry { event: "daemon.process.reaped", component: "daemon", default_level: "warn", description: "Orphaned runtime process group swept" },
    EventCatalogEntry { event: "daemon.timer.summary", component: "daemon", default_level: "info", description: "Periodic rollup of high-frequency background timers" },
    EventCatalogEntry { event: "daemon.timer.slow", component: "daemon", default_level: "warn", description: "Background timer tick exceeded duration threshold" },
    EventCatalogEntry { event: "daemon.ipc.call", component: "daemon", default_level: "info", description: "Daemon IPC command, slow query, or failed call completed with duration_ms and trace_id" },
    EventCatalogEntry { event: "daemon.ipc.summary", component: "daemon", default_level: "info", description: "Event-driven rollup of routine fast successful daemon IPC query calls" },
    EventCatalogEntry { event: "daemon.ipc.error", component: "daemon", default_level: "warn", description: "Daemon IPC or socket frame error" },
    // agent.*
    EventCatalogEntry { event: "agent.launch.start", component: "daemon", default_level: "info", description: "Agent launch requested" },
    EventCatalogEntry { event: "agent.launch.binary_snapshot", component: "daemon", default_level: "info", description: "Harness executable path, symlink, inode, version, and SHA-256" },
    EventCatalogEntry { event: "agent.launch.binary_changed", component: "daemon", default_level: "warn", description: "Harness binary or symlink changed on disk (e.g. agy self-replace)" },
    EventCatalogEntry { event: "agent.launch.account_selected", component: "daemon", default_level: "info", description: "Account slot/binding selected for harness launch (redacted)" },
    EventCatalogEntry { event: "agent.launch.phases", component: "daemon", default_level: "info", description: "Headless ACP launch phase timings (open_session_ms, model_apply_ms, prompt_handoff_ms, total_ms)" },
    EventCatalogEntry { event: "acp.launch.initialized", component: "daemon", default_level: "info", description: "ACP harness subprocess spawn and initialize timings (process_start_ms, acp_initialize_ms)" },
    EventCatalogEntry { event: "acp.launch.session_opened", component: "daemon", default_level: "info", description: "ACP session/new open timing (session_open_ms)" },
    EventCatalogEntry { event: "agent.launch.ok", component: "daemon", default_level: "info", description: "Agent launched and registered" },
    EventCatalogEntry { event: "agent.launch.fail", component: "daemon", default_level: "error", description: "Agent launch failed with real cause" },
    EventCatalogEntry { event: "launch.ok", component: "daemon", default_level: "info", description: "Launch completed with duration_ms and trace_id" },
    EventCatalogEntry { event: "launch.fail", component: "daemon", default_level: "error", description: "Launch failed with duration_ms and trace_id" },
    EventCatalogEntry { event: "launch.loop_spawn", component: "daemon", default_level: "info", description: "Per-agent event loop spawned with trace_id" },
    EventCatalogEntry { event: "agent.exit", component: "daemon", default_level: "warn", description: "Agent process exited with exit code, signal, and stderr tail" },
    EventCatalogEntry { event: "agent.stop.start", component: "daemon", default_level: "info", description: "Agent stop requested" },
    EventCatalogEntry { event: "agent.stop.ok", component: "daemon", default_level: "info", description: "Agent stopped cleanly with duration_ms" },
    EventCatalogEntry { event: "agent.stop.fail", component: "daemon", default_level: "error", description: "Agent stop failed" },
    EventCatalogEntry { event: "agent.resume.start", component: "daemon", default_level: "info", description: "Agent resume or revive requested" },
    EventCatalogEntry { event: "agent.resume.ok", component: "daemon", default_level: "info", description: "Agent resumed and ready with duration_ms" },
    EventCatalogEntry { event: "agent.resume.fail", component: "daemon", default_level: "error", description: "Agent resume failed" },
    EventCatalogEntry { event: "agent.resume.readiness_blocked", component: "daemon", default_level: "warn", description: "Explicit operator resume refused while harness readiness prerequisite is unavailable" },
    EventCatalogEntry { event: "agent.restart", component: "daemon", default_level: "info", description: "Agent restarted" },
    EventCatalogEntry { event: "agent.revive", component: "daemon", default_level: "info", description: "Agent revived across daemon restart" },
    EventCatalogEntry { event: "agent.crash_loop", component: "daemon", default_level: "error", description: "Agent entered crash-loop backoff" },
    EventCatalogEntry { event: "agent.quota_exhausted", component: "daemon", default_level: "warn", description: "Agent hit provider quota or rate limit (TUI screen or proxy error); presence set to quota_exhausted" },
    EventCatalogEntry { event: "agent.quota_exhausted.cleared", component: "daemon", default_level: "info", description: "Agent quota exhaustion cleared after prompt recovery or successful upstream usage" },
    // session.*
    EventCatalogEntry { event: "session.register", component: "daemon", default_level: "info", description: "Session registered with daemon" },
    EventCatalogEntry { event: "session.lose", component: "daemon", default_level: "warn", description: "Session lost or disconnected" },
    EventCatalogEntry { event: "session.offline", component: "daemon", default_level: "warn", description: "Session marked offline" },
    EventCatalogEntry { event: "session.heartbeat.stale", component: "daemon", default_level: "warn", description: "Session heartbeat went stale" },
    EventCatalogEntry { event: "session.turn.state_changed", component: "daemon", default_level: "info", description: "Session busy/idle turn state transitioned" },
    EventCatalogEntry { event: "session.dead_probe", component: "daemon", default_level: "warn", description: "Dead harness probe fired" },
    // delivery.*
    EventCatalogEntry { event: "delivery.submit", component: "daemon", default_level: "info", description: "Message or prompt submitted for delivery" },
    EventCatalogEntry { event: "delivery.admit", component: "daemon", default_level: "info", description: "Delivery admitted into routing" },
    EventCatalogEntry { event: "delivery.bus.enqueued", component: "daemon", default_level: "info", description: "Bus message enqueued for recipient delivery" },
    EventCatalogEntry { event: "delivery.wake.received", component: "daemon", default_level: "info", description: "Recipient event loop woke and claimed batch with bus-to-wake duration_ms" },
    EventCatalogEntry { event: "delivery.inject.done", component: "daemon", default_level: "info", description: "Harness turn injection completed with wake-to-inject duration_ms" },
    EventCatalogEntry { event: "delivery.queue.held", component: "daemon", default_level: "info", description: "Message queued instead of delivered immediately, with reason" },
    EventCatalogEntry { event: "delivery.queue.deferred", component: "daemon", default_level: "info", description: "Pre-entry delivery deferred with explicit reason and state" },
    EventCatalogEntry { event: "delivery.queue.released", component: "daemon", default_level: "info", description: "Queued message released for delivery" },
    EventCatalogEntry { event: "delivery.paste", component: "daemon", default_level: "info", description: "Headed terminal paste attempted" },
    EventCatalogEntry { event: "delivery.submit_pressed", component: "daemon", default_level: "info", description: "Headed terminal submit key sent" },
    EventCatalogEntry { event: "delivery.proxy.input_seen", component: "proxy", default_level: "info", description: "Proxy confirmed upstream model request received input (T-1422)" },
    EventCatalogEntry { event: "delivery.transcript.confirmed", component: "daemon", default_level: "info", description: "Harness transcript confirmed message delivery" },
    EventCatalogEntry { event: "delivery.confirm.tier", component: "daemon", default_level: "info", description: "Tiered delivery confirmation latency (proxy, transcript, or pact)" },
    EventCatalogEntry { event: "delivery.proxy.error", component: "proxy", default_level: "warn", description: "Proxy reported upstream error or rate limit (T-1422)" },
    EventCatalogEntry { event: "proxy.usage.observed", component: "proxy", default_level: "info", description: "Proxy passively observed model token usage and latency" },
    EventCatalogEntry { event: "proxy.quota.observed", component: "proxy", default_level: "info", description: "Proxy passively observed provider quota window status" },
    EventCatalogEntry { event: "delivery.pact.recorded", component: "recorder", default_level: "info", description: "PACT recorder committed user input to transcript" },
    EventCatalogEntry { event: "delivery.retry", component: "daemon", default_level: "warn", description: "Delivery scheduled for retry" },
    EventCatalogEntry { event: "delivery.dead_letter", component: "daemon", default_level: "error", description: "Message moved to dead-letter queue" },
    EventCatalogEntry { event: "delivery.fail", component: "daemon", default_level: "error", description: "Delivery failed" },
    EventCatalogEntry { event: "delivery.timeout", component: "daemon", default_level: "warn", description: "Delivery confirmation timed out" },
    // recording.*
    EventCatalogEntry { event: "recording.worker.start", component: "gateway", default_level: "info", description: "Recording worker process started" },
    EventCatalogEntry { event: "recording.worker.exit", component: "gateway", default_level: "warn", description: "Recording worker exited with code, signal, and stderr tail" },
    EventCatalogEntry { event: "recording.child.start", component: "gateway", default_level: "info", description: "Persistent PACT hook child process started" },
    EventCatalogEntry { event: "recording.child.exit", component: "gateway", default_level: "error", description: "Persistent PACT hook child exited with exit code, signal, and stderr tail" },
    EventCatalogEntry { event: "recording.hook.verdict", component: "gateway", default_level: "info", description: "Hook recording verdict evaluated" },
    EventCatalogEntry { event: "recording.hotcache.gap", component: "gateway", default_level: "warn", description: "Recording HotCache gap detected" },
    EventCatalogEntry { event: "recording.hotcache.error", component: "gateway", default_level: "error", description: "Recording HotCache error" },
    EventCatalogEntry { event: "recording.write.ok", component: "gateway", default_level: "info", description: "Recording write committed with duration_ms and HotCache lag" },
    EventCatalogEntry { event: "recording.write.fail", component: "gateway", default_level: "error", description: "Recording write failed" },
    // plugin mcp hub & gateway.*
    EventCatalogEntry { event: "mcp_hub.tool.call", component: "plugin", default_level: "info", description: "MCP Hub tool call completed with duration_ms, provider, tool, and outcome" },
    EventCatalogEntry { event: "gateway.http.request", component: "gateway", default_level: "info", description: "Gateway HTTP API request completed with status and duration_ms" },
    EventCatalogEntry { event: "gateway.ipc.call", component: "gateway", default_level: "info", description: "Gateway daemon IPC call completed with duration_ms and outcome" },
    EventCatalogEntry { event: "gateway.ipc.summary", component: "gateway", default_level: "info", description: "Periodic rollup of routine high-frequency Gateway daemon IPC calls" },
    EventCatalogEntry { event: "gateway.transport.no_route", component: "gateway", default_level: "debug", description: "Transport message had no outbound lane binding or mirror route" },
    EventCatalogEntry { event: "gateway.im.event", component: "gateway", default_level: "info", description: "Gateway IM transport routing or lifecycle event" },
    // plugin.* & account.*
    EventCatalogEntry { event: "plugin.add", component: "cli", default_level: "info", description: "Plugin added" },
    EventCatalogEntry { event: "plugin.verify", component: "cli", default_level: "info", description: "Plugin archive or binary verified" },
    EventCatalogEntry { event: "plugin.enable", component: "cli", default_level: "info", description: "Plugin enabled" },
    EventCatalogEntry { event: "plugin.disable", component: "cli", default_level: "info", description: "Plugin disabled" },
    EventCatalogEntry { event: "plugin.remove", component: "cli", default_level: "info", description: "Plugin removed" },
    EventCatalogEntry { event: "plugin.worker.rpc_timing", component: "daemon", default_level: "info", description: "Nexus called a plugin: which hook or function, for which messages, how long and how it ended" },
    EventCatalogEntry { event: "daemon.events.subscriber", component: "daemon", default_level: "info", description: "A local program subscribed to events of Nexus, was told of one, was refused or left" },
    EventCatalogEntry { event: "plugin.worker.stderr", component: "daemon", default_level: "info", description: "A line a plugin wrote to its error output, as it is" },
    EventCatalogEntry { event: "plugin.hook.not_delivered", component: "daemon", default_level: "warn", description: "A plugin did not take what its hook told it" },
    EventCatalogEntry { event: "plugin.http.request", component: "gateway", default_level: "info", description: "Plugin HTTP call completed with status and duration" },
    EventCatalogEntry { event: "account.attach", component: "gateway", default_level: "info", description: "Account attached or replaced on an agent identity" },
    EventCatalogEntry { event: "account.detach", component: "gateway", default_level: "info", description: "Account detached from an agent identity" },
    EventCatalogEntry { event: "account.switch", component: "gateway", default_level: "info", description: "Account binding switched for an agent identity" },
    EventCatalogEntry { event: "account.onboard.start", component: "accounts", default_level: "info", description: "Account onboarding started" },
    EventCatalogEntry { event: "account.onboard.result", component: "accounts", default_level: "info", description: "Account onboarding finished with HTTP status/outcome" },
    EventCatalogEntry { event: "account.binding.reconciled", component: "daemon", default_level: "info", description: "Account bindings reconciled against registry" },
    // install.* & service.*
    EventCatalogEntry { event: "install.step.start", component: "installer", default_level: "info", description: "Installer or upgrade step started" },
    EventCatalogEntry { event: "install.step.ok", component: "installer", default_level: "info", description: "Installer or upgrade step succeeded" },
    EventCatalogEntry { event: "install.step.fail", component: "installer", default_level: "error", description: "Installer or upgrade step failed" },
    EventCatalogEntry { event: "service.unit.written", component: "cli", default_level: "info", description: "Systemd/launchd service unit written" },
    EventCatalogEntry { event: "service.repair", component: "cli", default_level: "info", description: "Service repair action executed" },
    EventCatalogEntry { event: "service.symlink.switched", component: "installer", default_level: "info", description: "Release current symlink updated" },
    EventCatalogEntry { event: "service.memory_limit.checked", component: "daemon", default_level: "info", description: "Memory limit drop-in verified" },
    // forwarder.* & store.*
    EventCatalogEntry { event: "forwarder.scan.summary", component: "daemon", default_level: "info", description: "Periodic rollup of forwarder child-stream scan stats (T-1043)" },
    // T-1864 registry truth & crash auto-resume
    EventCatalogEntry { event: "agent.crash.detected", component: "daemon", default_level: "warn", description: "Dead harness process detected; runtime moved to stopped/offline" },
    EventCatalogEntry { event: "agent.crash.auto_resume.ok", component: "daemon", default_level: "info", description: "Crashed agent session auto-resumed cleanly" },
    EventCatalogEntry { event: "agent.crash.auto_resume.retry", component: "daemon", default_level: "warn", description: "Crashed agent session auto-resume attempt failed; retrying with backoff" },
    EventCatalogEntry { event: "agent.crash.auto_resume.exhausted", component: "daemon", default_level: "error", description: "Crashed agent session auto-resume retries exhausted" },
    EventCatalogEntry { event: "presence.reconcile.drift", component: "daemon", default_level: "warn", description: "Periodic registry reconciliation repaired presence, os_pid, or mux adoption drift" },
    EventCatalogEntry { event: "agents.doctor.run", component: "daemon", default_level: "info", description: "Registry truth check compared stored state against observed processes and prompt readiness" },
    EventCatalogEntry { event: "forwarder.scrub.run", component: "daemon", default_level: "info", description: "Full-prefix transcript scrub completed" },
    EventCatalogEntry { event: "forwarder.scrub.revoked", component: "daemon", default_level: "warn", description: "Transcript integrity scrub failed and revoked state" },
    EventCatalogEntry { event: "store.reap.summary", component: "daemon", default_level: "info", description: "Operational table reaper summary" },
    EventCatalogEntry { event: "store.slow_query", component: "daemon", default_level: "warn", description: "Store query exceeded slow threshold" },
    EventCatalogEntry { event: "store.error", component: "daemon", default_level: "error", description: "Store query or write error" },
    // lens.*
    EventCatalogEntry { event: "lens.bridge.invoke_slow", component: "lens.bridge", default_level: "warn", description: "Lens Electron bridge invoke exceeded slow threshold" },
    EventCatalogEntry { event: "lens.bridge.invoke_timeout", component: "lens.bridge", default_level: "error", description: "Lens Electron bridge invoke timed out" },
    EventCatalogEntry { event: "lens.bridge.queue_full", component: "lens.bridge", default_level: "error", description: "Lens Electron bridge invoke queue saturated" },
    EventCatalogEntry { event: "lens.nexus.http_error", component: "lens.nexus", default_level: "warn", description: "Lens Nexus HTTP transport error" },
    EventCatalogEntry { event: "lens.nexus.ws_reconnect", component: "lens.nexus", default_level: "warn", description: "Lens Nexus WebSocket stream reconnecting or errored" },
    EventCatalogEntry { event: "lens.nexus.prompt_error", component: "lens.nexus", default_level: "error", description: "Lens Nexus prompt or send failure" },
    EventCatalogEntry { event: "lens.delivery.transition", component: "lens.ui", default_level: "info", description: "Lens UI delivery state machine transition (T-1422)" },
    // log.*
    EventCatalogEntry { event: "log.archived", component: "daemon", default_level: "info", description: "Logs older than 30 days archived out of logs.db" },
    EventCatalogEntry { event: "log.retention.run", component: "daemon", default_level: "info", description: "Automatic tiered log retention pass completed (3d debug/info, 30d warn/error) with incremental vacuum" },
    EventCatalogEntry { event: "log.spool_drained", component: "daemon", default_level: "info", description: "Emergency JSONL spool records drained into logs.db" },
    EventCatalogEntry { event: "log.dropped", component: "daemon", default_level: "warn", description: "Log writer dropped low-priority records under backpressure" },
];

/// Snapshot of a binary on disk for boot/launch drift detection (e.g. `agy` self-replace).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinarySnapshot {
    pub name: String,
    pub input_path: String,
    pub resolved_path: String,
    pub is_symlink: bool,
    pub exists: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inode: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    pub checked_at_ms: i64,
}

impl BinarySnapshot {
    /// Inspect `path` on disk (metadata, symlink target, inode, SHA-256).
    pub fn inspect(name: impl Into<String>, path: &Path) -> Self {
        let name = name.into();
        let input_path = path.display().to_string();
        let checked_at_ms = now();
        let symlink_meta = fs::symlink_metadata(path).ok();
        let is_symlink = symlink_meta
            .as_ref()
            .is_some_and(|m| m.file_type().is_symlink());
        let resolved = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let resolved_path = resolved.display().to_string();
        let meta = fs::metadata(&resolved).ok();
        let exists = meta.as_ref().is_some_and(|m| m.is_file());
        let size = meta.as_ref().map(|m| m.len());
        let mtime_ms = meta
            .as_ref()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64);
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            meta.as_ref().map(|m| m.ino())
        };
        #[cfg(not(unix))]
        let inode = None;
        let sha256 = if exists {
            hash_file_sha256(&resolved).ok()
        } else {
            None
        };
        Self {
            name,
            input_path,
            resolved_path,
            is_symlink,
            exists,
            size,
            mtime_ms,
            inode,
            sha256,
            checked_at_ms,
        }
    }

    /// True if the resolved target, inode, size, or SHA-256 changed compared to `previous`.
    pub fn changed_from(&self, previous: &Self) -> bool {
        self.resolved_path != previous.resolved_path
            || self.inode != previous.inode
            || self.size != previous.size
            || self.sha256 != previous.sha256
            || self.exists != previous.exists
    }
}

fn hash_file_sha256(path: &Path) -> std::io::Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Persists last-seen [`BinarySnapshot`]s under `$NEXUS_HOME/logs/binary-snapshots.json`
/// so boot and agent launches immediately flag unexpected binary/symlink replacements.
pub fn check_and_record_binary_snapshot(
    logs_dir: &Path,
    name: &str,
    path: &Path,
) -> (BinarySnapshot, Option<BinarySnapshot>) {
    let current = BinarySnapshot::inspect(name, path);
    let state_path: PathBuf = logs_dir.join("binary-snapshots.json");
    let mut map: BTreeMap<String, BinarySnapshot> = fs::read_to_string(&state_path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    let previous = map.get(name).cloned();
    let changed_prev = previous.filter(|prev| current.changed_from(prev));
    map.insert(name.to_string(), current.clone());
    let _ = fs::create_dir_all(logs_dir);
    if let Ok(encoded) = serde_json::to_string_pretty(&map) {
        let tmp = logs_dir.join(format!(".binary-snapshots.{}.tmp", std::process::id()));
        if fs::write(&tmp, encoded).is_ok() {
            let _ = fs::rename(&tmp, &state_path);
        }
    }
    (current, changed_prev)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches_dotted_events() {
        assert!(event_matches_glob("recording.*", "recording.child.exit"));
        assert!(event_matches_glob(
            "delivery.*.error",
            "delivery.proxy.error"
        ));
        assert!(event_matches_glob("agent.?", "agent.x"));
        assert!(!event_matches_glob("recording.*", "delivery.proxy.error"));
    }

    #[test]
    fn scrubs_secrets_from_text_and_json() {
        let raw = "Authorization: Bearer abcdef123456 NEXUS_CLIENT_KEY=secretval123 sk-ant-1234567890abcdef";
        let clean = scrub_secrets(raw);
        assert!(!clean.contains("abcdef123456"));
        assert!(!clean.contains("secretval123"));
        assert!(!clean.contains("1234567890abcdef"));
        assert!(clean.contains("[REDACTED]"));

        let mut val = serde_json::json!({
            "api_key": "topsecret",
            "token_count": 42,
            "nested": { "cookie": "nexus_human=abc", "agent": "vector" }
        });
        scrub_json_value(&mut val);
        assert_eq!(val["api_key"], "[REDACTED]");
        assert_eq!(val["token_count"], 42);
        assert_eq!(val["nested"]["cookie"], "[REDACTED]");
        assert_eq!(val["nested"]["agent"], "vector");
    }

    #[test]
    fn parses_relative_and_rfc3339_time_specs() {
        let now_ms = 1_700_000_000_000i64;
        assert_eq!(parse_time_spec("10m", now_ms).unwrap(), now_ms - 600_000);
        assert_eq!(parse_time_spec("2h", now_ms).unwrap(), now_ms - 7_200_000);
        assert_eq!(
            parse_time_spec("30d", now_ms).unwrap(),
            now_ms - 30 * 86_400_000
        );
        let iso = format_rfc3339_ms(now_ms);
        assert_eq!(parse_time_spec(&iso, now_ms).unwrap(), now_ms);
    }

    #[test]
    fn binary_snapshot_detects_replacement() {
        let dir = std::env::temp_dir().join(format!("nexus-bin-snap-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let bin = dir.join("agy");
        fs::write(&bin, b"version-1").unwrap();
        let (first, changed1) = check_and_record_binary_snapshot(&dir, "agy", &bin);
        assert!(first.exists);
        assert!(changed1.is_none());

        fs::write(&bin, b"version-2-replaced").unwrap();
        let (second, changed2) = check_and_record_binary_snapshot(&dir, "agy", &bin);
        assert!(changed2.is_some());
        assert_ne!(first.sha256, second.sha256);
        let _ = fs::remove_dir_all(&dir);
    }
}
