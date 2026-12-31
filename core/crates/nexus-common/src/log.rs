//! Tracing initialization with a non-blocking, buffered background writer and structured log sink (T-1194, T-1414).

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, BufWriter, Write};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, OnceLock, RwLock};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Record};
use tracing::{Event, Id, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::reload;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Registry;

use crate::event_catalog::{LogErrorDetail, LogLevel, LogOutcome, StructuredLogRecord};

/// Dedicated audit target for automatic ACP permission and agent-question responses.
pub const ACP_PERMISSION_AUDIT_TARGET: &str = "nexus_agent::acp::permission_audit";

/// Dedicated structured timeline target for per-message delivery evidence (T-1194).
pub const DELIVERY_TIMELINE_TARGET: &str = "nexus::delivery_timeline";

/// Dedicated target for T-1422 proxy delivery events (`input_seen`, `proxy_error`).
pub const DELIVERY_TARGET: &str = "nexus::delivery";

/// Dedicated target for proxy telemetry and lifecycle events (`proxy.usage.observed`,
/// `proxy.quota.observed`, supervisor and route-renewal events).
pub const PROXY_TARGET: &str = "nexus::proxy";

/// Dedicated target for harness sign-in / auth-required lifecycle events (T-1712).
pub const AUTH_TARGET: &str = "nexus::auth";

/// Dedicated target for explicit T-1414 structured catalog events.
pub const STRUCTURED_EVENT_TARGET: &str = "nexus::event";

/// Dedicated target for ACP harness stderr output (`T-1710`).
pub const HARNESS_STDERR_TARGET: &str = "nexus_agent::harness";

/// Bounded channel capacity for async log buffering (never blocks the delivery hot path).
const LOG_CHANNEL_CAPACITY: usize = 4096;

/// Global counter of log chunks dropped by the stderr non-blocking writer under saturation.
static STDERR_DROPPED_CHUNKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Persisted operator log-mode override file under `$NEXUS_HOME` (absent = follow channel default).
pub const LOG_MODE_FILE: &str = "log-mode";

/// Persisted operator nightly log-archive settings under `$NEXUS_HOME` (mode `0600`).
pub const LOG_ARCHIVE_SETTINGS_FILE: &str = "log-archive.json";

/// Persisted last nightly archive run summary under `$NEXUS_HOME/logs/` (mode `0600`).
pub const LOG_ARCHIVE_STATUS_FILE: &str = "archive-status.json";

/// Default maximum total size for compressed daily log archives (5 GiB).
pub const DEFAULT_LOG_ARCHIVE_MAX_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Default retention window in days for compressed daily log archives (30 days).
pub const DEFAULT_LOG_ARCHIVE_RETENTION_DAYS: u64 = 30;

/// Settings for nightly automatic log archiving.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogArchiveSettings {
    pub enabled: bool,
    pub retention_days: u64,
    pub max_size_bytes: u64,
}

impl Default for LogArchiveSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            retention_days: DEFAULT_LOG_ARCHIVE_RETENTION_DAYS,
            max_size_bytes: DEFAULT_LOG_ARCHIVE_MAX_BYTES,
        }
    }
}

impl LogArchiveSettings {
    pub fn normalized(mut self) -> Self {
        self.retention_days = self.retention_days.clamp(1, 3650);
        // Minimum 1 MiB, maximum 1 TiB.
        self.max_size_bytes = self.max_size_bytes.clamp(1024 * 1024, 1024 * 1024 * 1024 * 1024);
        self
    }
}

/// Summary of the most recent automatic archive run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogArchiveLastRun {
    pub at_ms: i64,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub archived_rows: u64,
    #[serde(default)]
    pub freed_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ok_at_ms: Option<i64>,
}

pub fn read_log_archive_settings(nexus_home: &Path) -> LogArchiveSettings {
    let path = nexus_home.join(LOG_ARCHIVE_SETTINGS_FILE);
    std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str::<LogArchiveSettings>(&s).ok())
        .map(LogArchiveSettings::normalized)
        .unwrap_or_default()
}

pub fn persist_log_archive_settings(
    nexus_home: &Path,
    settings: &LogArchiveSettings,
) -> io::Result<LogArchiveSettings> {
    let normalized = settings.clone().normalized();
    std::fs::create_dir_all(nexus_home)?;
    let path = nexus_home.join(LOG_ARCHIVE_SETTINGS_FILE);
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let body = serde_json::to_vec_pretty(&normalized)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, body)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(tmp, path)?;
    Ok(normalized)
}

pub fn read_log_archive_last_run(nexus_home: &Path) -> Option<LogArchiveLastRun> {
    let path = nexus_home.join("logs").join(LOG_ARCHIVE_STATUS_FILE);
    std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str::<LogArchiveLastRun>(&s).ok())
}

pub fn persist_log_archive_last_run(
    nexus_home: &Path,
    status: &LogArchiveLastRun,
) -> io::Result<()> {
    let logs_dir = nexus_home.join("logs");
    std::fs::create_dir_all(&logs_dir)?;
    let path = logs_dir.join(LOG_ARCHIVE_STATUS_FILE);
    let mut next = status.clone();
    if next.ok {
        next.last_ok_at_ms = Some(next.at_ms);
    } else if next.last_ok_at_ms.is_none() {
        next.last_ok_at_ms = read_log_archive_last_run(nexus_home)
            .and_then(|prev| prev.last_ok_at_ms.or_else(|| prev.ok.then_some(prev.at_ms)));
    }
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let body = serde_json::to_vec_pretty(&next)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, body)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(tmp, path)
}

/// Compute total regular-file bytes inside a directory (metadata only, never follows symlinks).
pub fn regular_dir_bytes(dir: &Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in rd.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_file() {
            total = total.saturating_add(meta.len());
        } else if meta.is_dir() {
            total = total.saturating_add(regular_dir_bytes(&path));
        }
    }
    total
}

const LOG_MODE_UNSET: u8 = 0;
const LOG_MODE_ERRORS: u8 = 1;
const LOG_MODE_EVERYTHING: u8 = 2;

static RUNTIME_LOG_MODE: AtomicU8 = AtomicU8::new(LOG_MODE_UNSET);
static FILTER_RELOAD_HANDLE: OnceLock<reload::Handle<EnvFilter, Registry>> = OnceLock::new();

/// Unified Nexus + Lens log verbosity mode (`"errors"` or `"everything"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogMode {
    /// Emit only `error` records (crashes, lost data, failed deliveries, security refusals).
    #[serde(rename = "errors")]
    ErrorsOnly,
    /// Emit full structured diagnostics (`info`+, delivery timelines, correlations).
    Everything,
}

impl LogMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ErrorsOnly => "errors",
            Self::Everything => "everything",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "errors" | "errors_only" | "errors-only" | "error" => Some(Self::ErrorsOnly),
            "everything" | "all" | "info" => Some(Self::Everything),
            _ => None,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            Self::ErrorsOnly => LOG_MODE_ERRORS,
            Self::Everything => LOG_MODE_EVERYTHING,
        }
    }

    fn from_u8(val: u8) -> Option<Self> {
        match val {
            LOG_MODE_ERRORS => Some(Self::ErrorsOnly),
            LOG_MODE_EVERYTHING => Some(Self::Everything),
            _ => None,
        }
    }
}

/// Derive the stamped release channel (`"released"`, `"canary"`, `"nightly"`, or `"dev"`).
/// Anything not explicitly stamped as released/stable counts as non-released (`"dev"`), which
/// defaults to [`LogMode::Everything`].
pub fn release_channel_for_stamp(stamp: Option<&str>) -> &'static str {
    match stamp.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("released" | "release" | "stable") => "released",
        Some("canary") => "canary",
        Some("nightly") => "nightly",
        _ => "dev",
    }
}

/// Default [`LogMode`] for an explicit packaging channel stamp.
/// Only builds explicitly stamped `"released"` / `"release"` / `"stable"` default to `ErrorsOnly`.
pub fn default_log_mode_for_channel(stamp: Option<&str>) -> LogMode {
    match release_channel_for_stamp(stamp) {
        "released" => LogMode::ErrorsOnly,
        _ => LogMode::Everything,
    }
}

/// Read the packaging-time channel stamp (`RELEASE-CHANNEL` beside the binary or compile-time
/// `NEXUS_BUILD_CHANNEL`). Never reads a runtime environment variable.
pub fn read_packaged_release_channel() -> &'static str {
    if let Some(raw) = option_env!("NEXUS_BUILD_CHANNEL") {
        let ch = release_channel_for_stamp(Some(raw));
        if ch != "dev" {
            return ch;
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(bin_dir) = exe.parent() {
            for candidate in [
                bin_dir.join("RELEASE-CHANNEL"),
                bin_dir.join("..").join("RELEASE-CHANNEL"),
            ] {
                if let Ok(text) = std::fs::read_to_string(&candidate) {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        return release_channel_for_stamp(Some(trimmed));
                    }
                }
            }
        }
    }
    "dev"
}

/// Default [`LogMode`] for this build based on its explicit packaging channel stamp.
/// Unstamped builds (including local `"0.3.10"` builds) default to [`LogMode::Everything`].
pub fn default_log_mode() -> LogMode {
    default_log_mode_for_channel(Some(read_packaged_release_channel()))
}

/// Per-minute repeat deduplicator for error/refusal logs (max 1 emission per 60s per key,
/// carrying `suppressed_count` on the next emitted record after the window expires).
const ERROR_DEDUP_WINDOW_MS: u64 = 60_000;
const ERROR_DEDUP_MAX_KEYS: usize = 512;

struct DedupEntry {
    last_emit_ms: u64,
    suppressed: u64,
}

static ERROR_DEDUP: OnceLock<RwLock<BTreeMap<String, DedupEntry>>> = OnceLock::new();

fn check_error_dedup(key: &str, now_ms: u64) -> Option<u64> {
    let lock = ERROR_DEDUP.get_or_init(|| RwLock::new(BTreeMap::new()));
    let mut map = lock.write().ok()?;
    if let Some(entry) = map.get_mut(key) {
        if now_ms.saturating_sub(entry.last_emit_ms) < ERROR_DEDUP_WINDOW_MS {
            entry.suppressed = entry.suppressed.saturating_add(1);
            return None;
        }
        let suppressed = entry.suppressed;
        entry.last_emit_ms = now_ms;
        entry.suppressed = 0;
        return Some(suppressed);
    }
    if map.len() >= ERROR_DEDUP_MAX_KEYS {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, v)| v.last_emit_ms)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
    map.insert(
        key.to_string(),
        DedupEntry {
            last_emit_ms: now_ms,
            suppressed: 0,
        },
    );
    Some(0)
}

#[cfg(test)]
fn reset_error_dedup_for_test() {
    if let Some(lock) = ERROR_DEDUP.get() {
        if let Ok(mut map) = lock.write() {
            map.clear();
        }
    }
}

fn error_dedup_key(rec: &StructuredLogRecord) -> String {
    let code = rec
        .error
        .as_ref()
        .and_then(|e| e.code.as_deref())
        .unwrap_or("");
    format!("{}|{}|{}|{}", rec.component, rec.event, rec.summary, code)
}

/// Path to the persisted operator log-mode override file under `$NEXUS_HOME`.
pub fn log_mode_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(LOG_MODE_FILE)
}

/// Read the saved operator [`LogMode`] override when present (`Ok(None)` = follow channel default).
pub fn read_log_mode(nexus_home: &Path) -> Result<Option<LogMode>, String> {
    let path = log_mode_path(nexus_home);
    let raw = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(format!("read {}: {err}", path.display())),
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    LogMode::parse(trimmed)
        .map(Some)
        .ok_or_else(|| format!("invalid log mode '{trimmed}' in {}", path.display()))
}

/// Persist (`Some(mode)`) or clear (`None`, reverting to channel default) the operator log-mode
/// override atomically under `$NEXUS_HOME/log-mode` (mode `0600`).
pub fn persist_log_mode(nexus_home: &Path, mode: Option<LogMode>) -> io::Result<()> {
    let path = log_mode_path(nexus_home);
    match mode {
        None => match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err),
        },
        Some(m) => {
            std::fs::create_dir_all(nexus_home)?;
            let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
            std::fs::write(&tmp, format!("{}\n", m.as_str()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
            }
            std::fs::rename(tmp, path)
        }
    }
}

/// Resolve the effective `(LogMode, source, channel)` for `$NEXUS_HOME`.
pub fn resolve_effective_log_mode(nexus_home: &Path) -> (LogMode, &'static str, &'static str) {
    let channel = read_packaged_release_channel();
    match read_log_mode(nexus_home) {
        Ok(Some(mode)) => (mode, "saved", channel),
        _ => (default_log_mode_for_channel(Some(channel)), "channel", channel),
    }
}

/// Current active [`LogMode`] in this process (fast atomic read).
pub fn runtime_log_mode() -> LogMode {
    LogMode::from_u8(RUNTIME_LOG_MODE.load(Ordering::Relaxed)).unwrap_or_else(default_log_mode)
}

/// Fast-path check: true when non-error log records must not be constructed or emitted.
/// Returns `false` only while uninitialized (`LOG_MODE_UNSET`) so isolated tests that install
/// a custom `EnvFilter` subscriber without calling `init_tracing()` remain unaffected.
pub fn is_errors_only() -> bool {
    RUNTIME_LOG_MODE.load(Ordering::Relaxed) == LOG_MODE_ERRORS
}

/// Build the `EnvFilter` directive string corresponding to a [`LogMode`].
pub fn filter_spec_for_mode(mode: LogMode) -> String {
    match mode {
        LogMode::ErrorsOnly => "error".to_string(),
        LogMode::Everything => default_tracing_filter_spec(None),
    }
}

/// Update the process-wide [`LogMode`] and reload the active tracing `EnvFilter` immediately
/// without restarting the daemon.
pub fn set_runtime_log_mode(mode: LogMode) {
    RUNTIME_LOG_MODE.store(mode.as_u8(), Ordering::Relaxed);
    if let Some(handle) = FILTER_RELOAD_HANDLE.get() {
        let next = EnvFilter::builder().parse_lossy(filter_spec_for_mode(mode));
        let _ = handle.reload(next);
    }
}

/// Return and reset the count of stderr log chunks dropped since last check.
pub fn take_stderr_dropped_count() -> u64 {
    STDERR_DROPPED_CHUNKS.swap(0, Ordering::Relaxed)
}

/// Sink callback receiving canonical structured log records (wired to `$NEXUS_HOME/logs/logs.db`).
pub type StructuredLogSink = Arc<dyn Fn(StructuredLogRecord) + Send + Sync>;

struct GlobalSinkState {
    component: String,
    node: String,
    sink: Option<StructuredLogSink>,
}

static GLOBAL_STRUCTURED_SINK: std::sync::OnceLock<RwLock<GlobalSinkState>> =
    std::sync::OnceLock::new();

fn sink_state() -> &'static RwLock<GlobalSinkState> {
    GLOBAL_STRUCTURED_SINK.get_or_init(|| {
        RwLock::new(GlobalSinkState {
            component: "daemon".into(),
            node: crate::node_identity::derive_node_id().unwrap_or_else(|_| "local".into()),
            sink: None,
        })
    })
}

/// Register the process-wide structured log sink (e.g., background `logs.db` writer).
pub fn register_structured_log_sink(
    component: impl Into<String>,
    node: impl Into<String>,
    sink: StructuredLogSink,
) {
    if let Ok(mut guard) = sink_state().write() {
        guard.component = component.into();
        guard.node = node.into();
        guard.sink = Some(sink);
    }
}

/// Clear the global structured log sink (used by tests and clean shutdown).
pub fn clear_structured_log_sink() {
    if let Ok(mut guard) = sink_state().write() {
        guard.sink = None;
    }
}

fn apply_error_dedup(mut record: StructuredLogRecord) -> Option<StructuredLogRecord> {
    if record.level == LogLevel::Error {
        let key = error_dedup_key(&record);
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let suppressed = check_error_dedup(&key, now_ms)?;
        if suppressed > 0 {
            let mut obj = match record.data.take() {
                Some(Value::Object(m)) => m,
                _ => serde_json::Map::new(),
            };
            obj.insert("suppressed_count".into(), json!(suppressed));
            record.data = Some(Value::Object(obj));
        }
    }
    Some(record)
}

/// Emit one canonical structured record directly into the registered `logs.db` sink (if active).
/// Drops non-error records immediately when runtime log mode is [`LogMode::ErrorsOnly`], and
/// rate-limits repeated identical error/refusal records to at most one emission per minute.
pub fn emit_structured_log(record: StructuredLogRecord) {
    if is_errors_only() && record.level != LogLevel::Error {
        return;
    }
    let Some(record) = apply_error_dedup(record) else {
        return;
    };
    let sink = sink_state()
        .read()
        .ok()
        .and_then(|guard| guard.sink.clone());
    if let Some(cb) = sink {
        cb(record.sanitized());
    }
}

/// Current component and node identity registered for structured logs.
pub fn structured_log_identity() -> (String, String) {
    sink_state()
        .read()
        .map(|g| (g.component.clone(), g.node.clone()))
        .unwrap_or_else(|_| ("daemon".into(), "local".into()))
}

/// Non-blocking `MakeWriter` backed by a bounded channel and a dedicated buffered writer thread.
#[derive(Clone)]
pub struct NonBlockingMakeWriter {
    tx: SyncSender<Vec<u8>>,
}

/// Per-event writer handle that buffers one formatted log record and dispatches it on drop/flush.
pub struct NonBlockingWriter {
    tx: SyncSender<Vec<u8>>,
    buf: Vec<u8>,
}

impl Write for NonBlockingWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let chunk = std::mem::take(&mut self.buf);
            match self.tx.try_send(chunk) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                    STDERR_DROPPED_CHUNKS.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }
}

impl Drop for NonBlockingWriter {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for NonBlockingMakeWriter {
    type Writer = NonBlockingWriter;

    fn make_writer(&'a self) -> Self::Writer {
        NonBlockingWriter {
            tx: self.tx.clone(),
            buf: Vec::with_capacity(256),
        }
    }
}

/// Spawn a dedicated background OS thread draining `capacity` log chunks into a `BufWriter<W>`
/// without `fsync`. Tracks dropped chunks instead of swallowing silently.
pub fn make_non_blocking_writer<W: Write + Send + 'static>(
    sink: W,
    capacity: usize,
) -> NonBlockingMakeWriter {
    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(capacity.max(1));
    let _ = std::thread::Builder::new()
        .name("nexus-log-writer".into())
        .spawn(move || {
            let mut out = BufWriter::with_capacity(64 * 1024, sink);
            while let Ok(first) = rx.recv() {
                if out.write_all(&first).is_err() {
                    STDERR_DROPPED_CHUNKS.fetch_add(1, Ordering::Relaxed);
                }
                while let Ok(next) = rx.try_recv() {
                    if out.write_all(&next).is_err() {
                        STDERR_DROPPED_CHUNKS.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if out.flush().is_err() {
                    STDERR_DROPPED_CHUNKS.fetch_add(1, Ordering::Relaxed);
                }
            }
            let _ = out.flush();
        });
    NonBlockingMakeWriter { tx }
}

/// Default `RUST_LOG` filter when unset: all Nexus `info`+ events enabled by default (T-1414),
/// while noisy third-party transport/SQL crates stay at `warn`.
pub const DEFAULT_NEXUS_RUST_LOG: &str =
    "info,hyper=warn,h2=warn,reqwest=warn,tower=warn,sqlx=warn,libsql=warn,tungstenite=warn,tokio_tungstenite=warn,nexus::revive=info,nexus_agent::acp=info";

/// Build the `EnvFilter` directive string used by [`init_tracing`].
pub fn default_tracing_filter_spec(rust_log: Option<&str>) -> String {
    let required = format!(
        "{ACP_PERMISSION_AUDIT_TARGET}=info,{DELIVERY_TIMELINE_TARGET}=info,{DELIVERY_TARGET}=info,{PROXY_TARGET}=info,{AUTH_TARGET}=info,{STRUCTURED_EVENT_TARGET}=info,nexus::ipc=info,nexus::launch=info,nexus::mcp_hub=info,nexus::model_switch=info,nexus_dispatch::loop=info,{HARNESS_STDERR_TARGET}=warn"
    );
    match rust_log.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => format!("{required},{raw}"),
        None => format!("{DEFAULT_NEXUS_RUST_LOG},{required}"),
    }
}

#[derive(Default, Clone)]
struct SpanFields {
    fields: BTreeMap<String, Value>,
}

struct JsonFieldVisitor {
    fields: BTreeMap<String, Value>,
}

impl JsonFieldVisitor {
    fn new() -> Self {
        Self {
            fields: BTreeMap::new(),
        }
    }
}

impl Visit for JsonFieldVisitor {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.insert(field.name().to_string(), json!(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields
            .insert(field.name().to_string(), Value::String(value.to_string()));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.fields
            .insert(field.name().to_string(), Value::String(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let rendered = format!("{value:?}");
        let unquoted = rendered
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(&rendered);
        self.fields
            .insert(field.name().to_string(), Value::String(unquoted.to_string()));
    }
}

/// Tracing layer that translates every admitted tracing event + enclosing span context
/// (`trace_id`, `agent`, `session_id`, `client_message_id`) into a [`StructuredLogRecord`]
/// for the registered `logs.db` sink.
pub struct StructuredTracingLayer;

impl<S> Layer<S> for StructuredTracingLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut visitor = JsonFieldVisitor::new();
        attrs.record(&mut visitor);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanFields {
                fields: visitor.fields,
            });
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut visitor = JsonFieldVisitor::new();
            values.record(&mut visitor);
            let mut ext = span.extensions_mut();
            if let Some(existing) = ext.get_mut::<SpanFields>() {
                existing.fields.extend(visitor.fields);
            } else {
                ext.insert(SpanFields {
                    fields: visitor.fields,
                });
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let meta = event.metadata();
        if is_errors_only() && *meta.level() != Level::ERROR {
            return;
        }
        let sink = match sink_state().read().ok().and_then(|g| g.sink.clone()) {
            Some(s) => s,
            None => return,
        };
        let (default_component, node) = structured_log_identity();
        let mut merged = BTreeMap::new();
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                if let Some(sf) = span.extensions().get::<SpanFields>() {
                    for (k, v) in &sf.fields {
                        merged.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        let mut visitor = JsonFieldVisitor::new();
        event.record(&mut visitor);
        merged.extend(visitor.fields);

        let level = match *meta.level() {
            Level::ERROR => LogLevel::Error,
            Level::WARN => LogLevel::Warn,
            Level::INFO => LogLevel::Info,
            Level::DEBUG | Level::TRACE => LogLevel::Debug,
        };

        let take_str = |map: &mut BTreeMap<String, Value>, keys: &[&str]| -> Option<String> {
            for k in keys {
                if let Some(v) = map.remove(*k) {
                    let s = match v {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && trimmed != "None" {
                        return Some(trimmed.to_string());
                    }
                }
            }
            None
        };

        let component = take_str(&mut merged, &["component"]).unwrap_or(default_component);
        let summary = take_str(&mut merged, &["summary", "message"])
            .unwrap_or_else(|| meta.target().to_string());
        let event_name = take_str(&mut merged, &["event", "event_name"])
            .unwrap_or_else(|| derive_dotted_event(meta.target(), &merged));
        let trace_id = take_str(&mut merged, &["trace_id", "traceId"]);
        let agent = take_str(
            &mut merged,
            &[
                "agent",
                "agent_name",
                "agent_id",
                "agentId",
                "target_agent_id",
                "recipient_agent_id",
            ],
        )
        .or_else(|| derive_delivery_agent_from_fields(&event_name, &merged));
        let session_id = take_str(&mut merged, &["session_id", "sessionId", "session"])
            .or_else(|| extract_session_from_acp_request_id(&merged));
        let client_message_id = take_str(&mut merged, &["client_message_id", "clientMessageId"]);
        let outcome = take_str(&mut merged, &["outcome"]).and_then(|s| LogOutcome::parse(&s));
        let duration_ms = merged
            .remove("duration_ms")
            .and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|u| u as i64)));

        let error_msg = take_str(&mut merged, &["error", "err"]);
        let error = if error_msg.is_some() || matches!(level, LogLevel::Error) {
            let msg = error_msg.unwrap_or_else(|| summary.clone());
            let code = take_str(&mut merged, &["error_code", "error_kind", "code"]);
            let exit_code = merged
                .remove("exit_code")
                .and_then(|v| v.as_i64())
                .map(|v| v as i32);
            let signal = take_str(&mut merged, &["signal"]);
            let http_status = merged
                .remove("http_status")
                .or_else(|| merged.remove("status"))
                .and_then(|v| v.as_u64())
                .and_then(|v| u16::try_from(v).ok());
            let stderr_tail = take_str(&mut merged, &["stderr_tail", "stderr"]);
            Some(LogErrorDetail {
                kind: code.clone().unwrap_or_else(|| "error".into()),
                code,
                message: msg,
                exit_code,
                signal,
                http_status,
                stderr_tail,
                cause: None,
            })
        } else {
            None
        };

        let data = if merged.is_empty() {
            None
        } else {
            let mut obj = serde_json::Map::new();
            for (k, v) in merged {
                obj.insert(k, v);
            }
            obj.insert("target".into(), Value::String(meta.target().to_string()));
            Some(Value::Object(obj))
        };

        let rec_error = error;
        let mut rec = StructuredLogRecord::new(level, component, event_name, summary, node);
        rec.outcome = outcome;
        rec.trace_id = trace_id;
        rec.agent = agent;
        rec.session_id = session_id;
        rec.client_message_id = client_message_id;
        rec.duration_ms = duration_ms;
        rec.error = rec_error;
        rec.data = data;
        // Apply the same per-minute repeat deduplicator as `emit_structured_log` so repeated
        // `tracing::error!` refusals never flood `logs.db` in Errors-only mode.
        if let Some(rec) = apply_error_dedup(rec) {
            sink(rec.sanitized());
        }
    }
}

fn extract_session_from_acp_request_id(fields: &BTreeMap<String, Value>) -> Option<String> {
    let raw = fields.get("request_id")?.as_str()?.trim();
    let rest = raw.strip_prefix("acp:")?;
    let session = rest.split(':').next()?.trim();
    if session.is_empty() {
        None
    } else {
        Some(session.to_string())
    }
}

fn derive_delivery_agent_from_fields(
    event_name: &str,
    fields: &BTreeMap<String, Value>,
) -> Option<String> {
    if !event_name.starts_with("delivery.") {
        return None;
    }
    let to = fields.get("to")?.as_str()?.trim();
    if to.is_empty() || to == "None" || to.contains(':') {
        return None;
    }
    Some(to.to_string())
}

fn derive_dotted_event(target: &str, fields: &BTreeMap<String, Value>) -> String {
    if target == DELIVERY_TARGET {
        if let Some(Value::String(kind)) = fields.get("event_kind") {
            return match kind.as_str() {
                "input_seen" => "delivery.proxy.input_seen".into(),
                "proxy_error" => "delivery.proxy.error".into(),
                other => format!("delivery.proxy.{other}"),
            };
        }
        return "delivery.event".into();
    }
    if target == DELIVERY_TIMELINE_TARGET {
        if let Some(Value::String(stage)) = fields.get("stage") {
            return format!("delivery.{stage}");
        }
        return "delivery.timeline".into();
    }
    if target == ACP_PERMISSION_AUDIT_TARGET {
        return "agent.permission.audit".into();
    }
    // Map Rust module path `nexus::daemon::routing` -> `daemon.routing`
    let cleaned = target
        .strip_prefix("nexus::")
        .or_else(|| target.strip_prefix("egregore_nexus::"))
        .unwrap_or(target);
    cleaned.replace("::", ".")
}

/// Build the production non-blocking `tracing::Subscriber` targeting `sink` (used by
/// [`init_tracing`] and latency/filter tests).
pub fn build_non_blocking_subscriber<W: Write + Send + 'static>(
    rust_log: Option<&str>,
    sink: W,
) -> impl tracing::Subscriber + Send + Sync {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::fmt;
    let spec = default_tracing_filter_spec(rust_log);
    let filter = EnvFilter::builder().parse_lossy(spec);
    let writer = make_non_blocking_writer(sink, LOG_CHANNEL_CAPACITY);
    Registry::default()
        .with(filter)
        .with(fmt::layer().with_writer(writer))
        .with(StructuredTracingLayer)
}

/// Initialize tracing once with live-reloadable [`LogMode`]. When `RUST_LOG` is explicitly set
/// (used by tests), that override seeds the initial filter while keeping the reload handle active.
pub fn init_tracing_with_mode(mode: LogMode) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::fmt;
    use tracing_subscriber::util::SubscriberInitExt;
    RUNTIME_LOG_MODE.store(mode.as_u8(), Ordering::Relaxed);
    let spec = match std::env::var("RUST_LOG").ok().filter(|s| !s.trim().is_empty()) {
        Some(raw) => default_tracing_filter_spec(Some(&raw)),
        None => filter_spec_for_mode(mode),
    };
    let filter = EnvFilter::builder().parse_lossy(spec);
    let (filter_layer, reload_handle) = reload::Layer::new(filter);
    let writer = make_non_blocking_writer(io::stderr(), LOG_CHANNEL_CAPACITY);
    let subscriber = Registry::default()
        .with(filter_layer)
        .with(fmt::layer().with_writer(writer))
        .with(StructuredTracingLayer);
    if subscriber.try_init().is_ok() {
        let _ = FILTER_RELOAD_HANDLE.set(reload_handle);
    }
}

/// Initialize tracing once using the resolved `$NEXUS_HOME` log mode (saved override or release
/// channel default). `RUST_LOG` remains honored when explicitly set (tests).
pub fn init_tracing() {
    let (mode, _, _) = resolve_effective_log_mode(&crate::config::resolve_nexus_home());
    init_tracing_with_mode(mode);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serialize tests that mutate the process-global structured log sink.
    static SINK_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn default_filter_admits_info_and_delivery_targets() {
        let spec = default_tracing_filter_spec(None);
        assert!(spec.contains("info,"));
        assert!(spec.contains("nexus::delivery=info"));
        assert!(spec.contains("nexus::delivery_timeline=info"));
        assert!(spec.contains("nexus::event=info"));
        assert!(spec.contains("nexus_agent::harness=warn"));
    }

    #[test]
    fn structured_layer_extracts_session_delivery_agent_and_permission_audit_session() {
        let _guard = SINK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let captured: Arc<std::sync::Mutex<Vec<StructuredLogRecord>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&captured);
        register_structured_log_sink(
            "daemon",
            "test-node",
            Arc::new(move |rec| {
                sink_buf.lock().unwrap().push(rec);
            }),
        );

        let subscriber = build_non_blocking_subscriber(None, io::sink());
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: DELIVERY_TIMELINE_TARGET,
                event = "delivery.accepted",
                session = "s_bea62bf8",
                to = "a_s_9e69df3a",
                "delivery accepted"
            );
            tracing::info!(
                target: ACP_PERMISSION_AUDIT_TARGET,
                event = "agent.permission.audit",
                request_id = "acp:s_bea62bf8:42",
                "permission auto-approved"
            );
            tracing::warn!(
                target: HARNESS_STDERR_TARGET,
                harness = "codex",
                agent_id = "a_s_9e69df3a",
                session_id = "s_bea62bf8",
                stderr = "sample stderr line",
                "harness stderr"
            );
        });

        let records = captured.lock().unwrap();
        let accepted = records
            .iter()
            .find(|r| r.event == "delivery.accepted")
            .expect("delivery.accepted captured");
        assert_eq!(accepted.session_id.as_deref(), Some("s_bea62bf8"));
        assert_eq!(accepted.agent.as_deref(), Some("a_s_9e69df3a"));
        assert_eq!(
            accepted
                .data
                .as_ref()
                .and_then(|d| d.get("to"))
                .and_then(|v| v.as_str()),
            Some("a_s_9e69df3a"),
            "to field must remain preserved in data_json"
        );

        let perm = records
            .iter()
            .find(|r| r.event == "agent.permission.audit")
            .expect("agent.permission.audit captured");
        assert_eq!(perm.session_id.as_deref(), Some("s_bea62bf8"));

        let stderr_rec = records
            .iter()
            .find(|r| r.summary == "harness stderr")
            .expect("harness stderr captured");
        assert_eq!(stderr_rec.agent.as_deref(), Some("a_s_9e69df3a"));
        assert_eq!(stderr_rec.session_id.as_deref(), Some("s_bea62bf8"));
        clear_structured_log_sink();
    }

    #[test]
    fn structured_layer_parses_delivery_receipt_outcomes_and_timing_fields() {
        let _guard = SINK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let captured: Arc<std::sync::Mutex<Vec<StructuredLogRecord>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_buf = Arc::clone(&captured);
        register_structured_log_sink(
            "daemon",
            "test-node",
            Arc::new(move |rec| {
                sink_buf.lock().unwrap().push(rec);
            }),
        );

        let subscriber = build_non_blocking_subscriber(None, io::sink());
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: DELIVERY_TIMELINE_TARGET,
                stage = "receipt",
                trace_id = "tr_receipt_1",
                agent = "vector",
                session = "s_vector",
                outcome = "delivered",
                duration_ms = 12u64,
                "delivery timeline: receipt"
            );
            tracing::warn!(
                target: DELIVERY_TIMELINE_TARGET,
                stage = "receipt",
                trace_id = "tr_receipt_2",
                agent = "vector",
                session = "s_vector",
                outcome = "uncertain",
                duration_ms = 25u64,
                "delivery timeline: receipt"
            );
        });

        let records = captured.lock().unwrap();
        let delivered = records
            .iter()
            .find(|r| r.trace_id.as_deref() == Some("tr_receipt_1"))
            .expect("delivered receipt captured");
        assert_eq!(delivered.event, "delivery.receipt");
        assert_eq!(delivered.outcome, Some(LogOutcome::Ok));
        assert_eq!(delivered.agent.as_deref(), Some("vector"));
        assert_eq!(delivered.duration_ms, Some(12));

        let uncertain = records
            .iter()
            .find(|r| r.trace_id.as_deref() == Some("tr_receipt_2"))
            .expect("uncertain receipt captured");
        assert_eq!(uncertain.event, "delivery.receipt");
        assert_eq!(uncertain.outcome, Some(LogOutcome::Held));
        assert_eq!(uncertain.agent.as_deref(), Some("vector"));
        assert_eq!(uncertain.duration_ms, Some(25));
        clear_structured_log_sink();
    }

    #[test]
    fn default_tracing_filter_spec_keeps_required_targets_and_caller_debug_precedence() {
        let default_spec = default_tracing_filter_spec(None);
        assert!(default_spec.contains("nexus::revive=info"));
        assert!(default_spec.contains("nexus_agent::acp=info"));

        let error_only = default_tracing_filter_spec(Some("error"));
        assert!(!error_only.contains("nexus::revive=info"));
        assert!(!error_only.contains("nexus_agent::acp=info"));
        assert!(error_only.contains(&format!("{STRUCTURED_EVENT_TARGET}=info")));
        assert!(error_only.ends_with(",error"));
        assert!(tracing_subscriber::EnvFilter::try_new(&error_only).is_ok());

        let with_debug = default_tracing_filter_spec(Some("error,nexus::delivery=debug"));
        let required_pos = with_debug
            .find("nexus::delivery=info")
            .expect("required delivery directive");
        let caller_pos = with_debug
            .find("nexus::delivery=debug")
            .expect("caller debug directive");
        assert!(
            required_pos < caller_pos,
            "caller directive must follow required defaults so debug is not downgraded to info: {with_debug}"
        );
        assert!(tracing_subscriber::EnvFilter::try_new(&with_debug).is_ok());
    }

    #[test]
    fn release_channel_defaults_only_explicit_released_to_errors_only() {
        assert_eq!(release_channel_for_stamp(Some("released")), "released");
        assert_eq!(release_channel_for_stamp(Some("stable")), "released");
        assert_eq!(default_log_mode_for_channel(Some("released")), LogMode::ErrorsOnly);
        assert_eq!(release_channel_for_stamp(Some("canary")), "canary");
        assert_eq!(default_log_mode_for_channel(Some("canary")), LogMode::Everything);
        assert_eq!(release_channel_for_stamp(Some("nightly")), "nightly");
        assert_eq!(default_log_mode_for_channel(Some("nightly")), LogMode::Everything);
        // Unstamped (including plain local "0.3.10" builds) MUST default to Everything.
        assert_eq!(release_channel_for_stamp(None), "dev");
        assert_eq!(default_log_mode_for_channel(None), LogMode::Everything);
        assert_eq!(default_log_mode_for_channel(Some("")), LogMode::Everything);
        assert_eq!(LogMode::parse("errors"), Some(LogMode::ErrorsOnly));
        assert_eq!(LogMode::parse("errors-only"), Some(LogMode::ErrorsOnly));
        assert_eq!(LogMode::parse("everything"), Some(LogMode::Everything));
        assert_eq!(LogMode::parse("bogus"), None);
    }

    #[test]
    fn error_dedup_emits_once_per_minute_and_reports_suppressed_count() {
        reset_error_dedup_for_test();
        let key = "daemon|security.refused|helper refused|-32015";
        assert_eq!(check_error_dedup(key, 1_000), Some(0));
        assert_eq!(check_error_dedup(key, 1_500), None);
        assert_eq!(check_error_dedup(key, 30_000), None);
        assert_eq!(check_error_dedup(key, 59_999), None);
        assert_eq!(check_error_dedup(key, 61_000), Some(3));
        assert_eq!(check_error_dedup(key, 62_000), None);
        reset_error_dedup_for_test();
    }

    #[test]
    fn persist_and_clear_log_mode_round_trips() {
        let dir = std::env::temp_dir().join(format!("nexus-log-mode-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(read_log_mode(&dir).unwrap(), None);
        persist_log_mode(&dir, Some(LogMode::Everything)).unwrap();
        assert_eq!(read_log_mode(&dir).unwrap(), Some(LogMode::Everything));
        let (mode, source, _) = resolve_effective_log_mode(&dir);
        assert_eq!(mode, LogMode::Everything);
        assert_eq!(source, "saved");
        persist_log_mode(&dir, Some(LogMode::ErrorsOnly)).unwrap();
        assert_eq!(read_log_mode(&dir).unwrap(), Some(LogMode::ErrorsOnly));
        persist_log_mode(&dir, None).unwrap();
        assert_eq!(read_log_mode(&dir).unwrap(), None);
        let (_, source, _) = resolve_effective_log_mode(&dir);
        assert_eq!(source, "channel");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn emit_structured_log_gates_non_errors_immediately_on_mode_switch() {
        let _guard = SINK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_raw = RUNTIME_LOG_MODE.load(Ordering::Relaxed);
        reset_error_dedup_for_test();
        let captured = Arc::new(std::sync::Mutex::new(Vec::<StructuredLogRecord>::new()));
        let sink_buf = Arc::clone(&captured);
        register_structured_log_sink(
            "daemon",
            "test-node",
            Arc::new(move |rec| sink_buf.lock().unwrap().push(rec)),
        );
        set_runtime_log_mode(LogMode::ErrorsOnly);
        emit_structured_log(StructuredLogRecord::new(
            LogLevel::Info,
            "daemon",
            "test.info",
            "suppressed info",
            "test-node",
        ));
        emit_structured_log(StructuredLogRecord::new(
            LogLevel::Warn,
            "daemon",
            "test.warn",
            "suppressed warn",
            "test-node",
        ));
        emit_structured_log(StructuredLogRecord::new(
            LogLevel::Error,
            "daemon",
            "test.error",
            "kept error",
            "test-node",
        ));
        assert_eq!(captured.lock().unwrap().len(), 1);
        assert_eq!(captured.lock().unwrap()[0].event, "test.error");

        set_runtime_log_mode(LogMode::Everything);
        emit_structured_log(StructuredLogRecord::new(
            LogLevel::Info,
            "daemon",
            "test.info.after",
            "allowed info",
            "test-node",
        ));
        assert_eq!(captured.lock().unwrap().len(), 2);
        assert_eq!(captured.lock().unwrap()[1].event, "test.info.after");

        RUNTIME_LOG_MODE.store(prev_raw, Ordering::Relaxed);
        reset_error_dedup_for_test();
        clear_structured_log_sink();
    }

    #[test]
    fn structured_tracing_layer_deduplicates_repeated_errors_within_window() {
        let _guard = SINK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_raw = RUNTIME_LOG_MODE.load(Ordering::Relaxed);
        reset_error_dedup_for_test();
        let captured = Arc::new(std::sync::Mutex::new(Vec::<StructuredLogRecord>::new()));
        let sink_buf = Arc::clone(&captured);
        register_structured_log_sink(
            "daemon",
            "test-node",
            Arc::new(move |rec| sink_buf.lock().unwrap().push(rec)),
        );
        set_runtime_log_mode(LogMode::ErrorsOnly);

        let subscriber = build_non_blocking_subscriber(Some("error"), io::sink());
        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..5 {
                tracing::error!(
                    target: STRUCTURED_EVENT_TARGET,
                    event = "security.refused",
                    code = "-32015",
                    "repeated helper refusal"
                );
            }
        });

        let records = captured.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].event, "security.refused");
        drop(records);

        RUNTIME_LOG_MODE.store(prev_raw, Ordering::Relaxed);
        reset_error_dedup_for_test();
        clear_structured_log_sink();
    }

    #[test]
    fn persist_log_archive_last_run_preserves_last_ok_across_failure() {
        let dir = std::env::temp_dir().join(format!("nexus-arch-status-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        persist_log_archive_last_run(
            &dir,
            &LogArchiveLastRun {
                at_ms: 1_000,
                ok: true,
                error: None,
                archived_rows: 12,
                freed_bytes: 2048,
                last_ok_at_ms: None,
            },
        )
        .unwrap();
        let after_ok = read_log_archive_last_run(&dir).unwrap();
        assert_eq!(after_ok.last_ok_at_ms, Some(1_000));

        persist_log_archive_last_run(
            &dir,
            &LogArchiveLastRun {
                at_ms: 2_000,
                ok: false,
                error: Some("disk full".into()),
                archived_rows: 0,
                freed_bytes: 0,
                last_ok_at_ms: None,
            },
        )
        .unwrap();
        let after_fail = read_log_archive_last_run(&dir).unwrap();
        assert!(!after_fail.ok);
        assert_eq!(after_fail.last_ok_at_ms, Some(1_000));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
