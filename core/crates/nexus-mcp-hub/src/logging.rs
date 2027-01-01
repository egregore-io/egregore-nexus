//! Lightweight tracing subscriber for `nexus-mcp-hub`.
//!
//! Writes human-readable lines to `stderr` (captured by `mcp-hub.log` / service manager) and
//! appends structured JSONL records to `<NEXUS_HOME>/logs/spool-mcp-hub.jsonl` so `nexus logs`
//! immediately ingests and displays MCP Hub warnings and errors via its canonical spool drainer.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Map, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

static GLOBAL_LOGS_DIR: OnceLock<Arc<RwLock<PathBuf>>> = OnceLock::new();
static GLOBAL_WRITE_STDERR: AtomicBool = AtomicBool::new(false);

fn global_logs_dir() -> Arc<RwLock<PathBuf>> {
    GLOBAL_LOGS_DIR
        .get_or_init(|| Arc::new(RwLock::new(crate::service::default_nexus_home().join("logs"))))
        .clone()
}

/// Update the `<NEXUS_HOME>/logs` directory used by the global `nexus-mcp-hub` subscriber.
pub fn set_logs_dir(dir: PathBuf) {
    if let Ok(mut guard) = global_logs_dir().write() {
        *guard = dir;
    }
}

/// Enable or disable human-readable `stderr` output on the global subscriber.
/// Disabled by default so CLI subcommands (`list`, `effective`, `--json`) never pollute stderr,
/// and enabled by `Commands::Run` when running as the long-lived MCP Hub server.
pub fn set_stderr_enabled(enabled: bool) {
    GLOBAL_WRITE_STDERR.store(enabled, Ordering::Release);
}

/// Install the global `nexus-mcp-hub` tracing subscriber once at process startup.
pub fn init_global_logging() {
    let sub = HubLogSubscriber::new_shared(global_logs_dir(), None);
    let _ = tracing::subscriber::set_global_default(sub);
}

/// Tracing subscriber that writes formatted lines to `stderr` (when enabled) and structured JSONL
/// records to `<logs_dir>/spool-mcp-hub.jsonl`.
#[derive(Clone)]
pub struct HubLogSubscriber {
    logs_dir: Arc<RwLock<PathBuf>>,
    write_stderr_override: Option<bool>,
    node: String,
    allow_debug: bool,
    released: bool,
}

impl HubLogSubscriber {
    /// Create a standalone subscriber writing to `logs_dir` (used by tests).
    pub fn new(logs_dir: PathBuf, write_stderr: bool) -> Self {
        Self::new_shared(Arc::new(RwLock::new(logs_dir)), Some(write_stderr))
    }

    fn new_shared(logs_dir: Arc<RwLock<PathBuf>>, write_stderr_override: Option<bool>) -> Self {
        let node = std::env::var("NEXUS_NODE")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());
        let allow_debug = std::env::var("RUST_LOG")
            .ok()
            .map(|v| {
                let lower = v.to_ascii_lowercase();
                lower.contains("debug") || lower.contains("trace")
            })
            .unwrap_or(false);
        Self {
            logs_dir,
            write_stderr_override,
            node,
            allow_debug,
            released: std::env::var("NEXUS_HUB_CHANNEL").as_deref() == Ok("released"),
        }
    }

    fn should_write_stderr(&self) -> bool {
        self.write_stderr_override
            .unwrap_or_else(|| GLOBAL_WRITE_STDERR.load(Ordering::Acquire))
    }
}

struct FieldCollector {
    message: Option<String>,
    fields: BTreeMap<String, Value>,
}

impl FieldCollector {
    fn new() -> Self {
        Self {
            message: None,
            fields: BTreeMap::new(),
        }
    }
}

impl Visit for FieldCollector {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(value.to_string()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let rendered = format!("{value:?}");
        let unquoted = rendered
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(&rendered);
        if field.name() == "message" {
            self.message = Some(unquoted.to_string());
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(unquoted.to_string()));
        }
    }
}

fn level_str(level: &Level) -> &'static str {
    match *level {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        Level::DEBUG | Level::TRACE => "debug",
    }
}

fn format_utc_rfc3339(ts_ms: i64) -> String {
    let secs = ts_ms.div_euclid(1000);
    let millis = ts_ms.rem_euclid(1000);
    // Civil date from Unix days (Howard Hinnant's algorithm).
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Maximum byte size of `spool-mcp-hub.jsonl` before rotating to `.old` so an undrained
/// spool can never grow unbounded on disk.
pub const MAX_SPOOL_BYTES: u64 = 4 * 1024 * 1024;

pub fn append_spool_line_bounded(logs_dir: &Path, line: &str, max_bytes: u64) {
    if fs::create_dir_all(logs_dir).is_err() {
        return;
    }
    let path = logs_dir.join("spool-mcp-hub.jsonl");
    let incoming = (line.len() as u64).saturating_add(1);
    if max_bytes > 0 {
        if let Ok(meta) = fs::metadata(&path) {
            if meta.len().saturating_add(incoming) > max_bytes {
                let rotated = logs_dir.join("spool-mcp-hub.jsonl.old");
                let _ = fs::remove_file(&rotated);
                let _ = fs::rename(&path, &rotated);
            }
        }
    }
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    if let Ok(mut file) = opts.open(&path) {
        let _ = writeln!(file, "{line}");
    }
}

fn append_spool_line(logs_dir: &Path, line: &str) {
    append_spool_line_bounded(logs_dir, line, MAX_SPOOL_BYTES);
}

// The standalone hub has no daemon tracing subscriber. Read the atomically
// replaced preference at emission, including for already-enabled callsites.
fn errors_only(logs_dir: &Path, released: bool) -> bool {
    let Some(home) = logs_dir.parent() else {
        return released;
    };
    let saved = std::fs::read_to_string(home.join("log-mode")).unwrap_or_default();
    match saved.trim().to_ascii_lowercase().as_str() {
        "errors" | "errors_only" | "errors-only" | "error" => true,
        "everything" | "all" | "info" => false,
        _ => released,
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("authorization")
        || lower.contains("cookie")
}

impl Subscriber for HubLogSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        let level = *metadata.level();
        if matches!(level, Level::ERROR | Level::WARN) {
            return true;
        }
        let target = metadata.target();
        if level == Level::INFO
            && (target == "nexus.structured"
                || target == "nexus::event"
                || target.starts_with("nexus_mcp_hub"))
        {
            return true;
        }
        self.allow_debug
            && (target == "nexus.structured"
                || target == "nexus::event"
                || target.starts_with("nexus_mcp_hub"))
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let meta = event.metadata();
        if !self.enabled(meta) {
            return;
        }
        if *meta.level() != Level::ERROR {
            let Ok(dir) = self.logs_dir.read() else { return; };
            if errors_only(&dir, self.released) {
                return;
            }
        }
        let mut collector = FieldCollector::new();
        event.record(&mut collector);

        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let ts = format_utc_rfc3339(ts_ms);
        let level = level_str(meta.level());
        let event_name = collector
            .fields
            .remove("event")
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_else(|| meta.target().to_string());
        let summary = collector
            .message
            .clone()
            .unwrap_or_else(|| event_name.clone());

        let agent = collector
            .fields
            .get("agent_id")
            .or_else(|| collector.fields.get("agent"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let session_id = collector
            .fields
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let duration_ms = collector
            .fields
            .get("elapsed_ms")
            .or_else(|| collector.fields.get("duration_ms"))
            .and_then(Value::as_i64);

        let mut data_map = Map::new();
        for (k, v) in &collector.fields {
            if is_sensitive_key(k) {
                continue;
            }
            data_map.insert(k.clone(), v.clone());
        }

        if self.should_write_stderr() {
            let mut line = format!("{ts} {} {event_name}: {summary}", level.to_ascii_uppercase());
            for (k, v) in &data_map {
                let rendered = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                line.push_str(&format!(" {k}={rendered}"));
            }
            let _ = writeln!(std::io::stderr(), "{line}");
        }

        // Write structured JSONL record to `<NEXUS_HOME>/logs/spool-mcp-hub.jsonl` for `nexus logs`.
        if matches!(*meta.level(), Level::ERROR | Level::WARN)
            || meta.target() == "nexus.structured"
            || meta.target() == "nexus::event"
        {
            let mut rec = Map::new();
            rec.insert("v".into(), json!(1));
            rec.insert("ts_ms".into(), json!(ts_ms));
            rec.insert("ts".into(), json!(ts));
            rec.insert("level".into(), json!(level));
            rec.insert("component".into(), json!("mcp-hub"));
            rec.insert("event".into(), json!(event_name));
            rec.insert("summary".into(), json!(summary));
            rec.insert("node".into(), json!(self.node));
            if let Some(a) = agent {
                rec.insert("agent".into(), json!(a));
            }
            if let Some(s) = session_id {
                rec.insert("session_id".into(), json!(s));
            }
            if let Some(d) = duration_ms {
                rec.insert("duration_ms".into(), json!(d));
            }
            if !data_map.is_empty() {
                rec.insert("data".into(), Value::Object(data_map));
            }
            if let Ok(json_line) = serde_json::to_string(&Value::Object(rec)) {
                if let Ok(dir) = self.logs_dir.read() {
                    append_spool_line(&dir, &json_line);
                }
            }
        }
    }

    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

#[cfg(test)]
mod mode_tests {
    use super::*;

    #[test]
    fn saved_mode_changes_apply_to_the_same_hub_without_draining_old_events() {
        let home = tempfile::tempdir().unwrap();
        let logs = home.path().join("logs");
        let mode = home.path().join("log-mode");
        let spool = logs.join("spool-mcp-hub.jsonl");
        assert!(errors_only(&logs, true));
        assert!(!errors_only(&logs, false));
        std::fs::write(&mode, "everything").unwrap();
        assert!(!errors_only(&logs, true));
        let sub = HubLogSubscriber::new(logs, false);
        tracing::subscriber::with_default(sub, || {
            let warn = || tracing::warn!(event = "hub.test.warning", "fixture");
            std::fs::write(&mode, "everything").unwrap();
            warn();
            let previous = std::fs::read(&spool).unwrap();
            std::fs::write(&mode, "errors\n").unwrap();
            warn();
            tracing::info!(target: "nexus.structured", event = "hub.test.info", "fixture");
            assert_eq!(std::fs::metadata(&spool).unwrap().len(), previous.len() as u64);
            tracing::error!(event = "hub.test.error", "fixture");
            std::fs::write(&mode, "everything").unwrap();
            warn();
            let output = std::fs::read_to_string(&spool).unwrap();
            assert!(output.as_bytes().starts_with(&previous));
            assert_eq!(output.lines().count(), 3);
            assert!(output.lines().nth(1).unwrap().contains("hub.test.error"));
        });
    }
}
