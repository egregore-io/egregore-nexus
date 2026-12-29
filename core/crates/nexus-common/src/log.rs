//! Tracing initialization with a non-blocking, buffered background writer and structured log sink (T-1194, T-1414).

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, BufWriter, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, RwLock};

use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Record};
use tracing::{Event, Id, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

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
static STDERR_DROPPED_CHUNKS: AtomicU64 = AtomicU64::new(0);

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

/// Emit one canonical structured record directly into the registered `logs.db` sink (if active).
pub fn emit_structured_log(record: StructuredLogRecord) {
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
        self.fields.insert(
            field.name().to_string(),
            Value::String(unquoted.to_string()),
        );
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

        let meta = event.metadata();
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

        let mut rec = StructuredLogRecord::new(level, component, event_name, summary, node);
        rec.outcome = outcome;
        rec.trace_id = trace_id;
        rec.agent = agent;
        rec.session_id = session_id;
        rec.client_message_id = client_message_id;
        rec.duration_ms = duration_ms;
        rec.error = error;
        rec.data = data;
        sink(rec.sanitized());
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
    use tracing_subscriber::{fmt, EnvFilter, Registry};
    let spec = default_tracing_filter_spec(rust_log);
    let filter = EnvFilter::builder().parse_lossy(spec);
    let writer = make_non_blocking_writer(sink, LOG_CHANNEL_CAPACITY);
    Registry::default()
        .with(filter)
        .with(fmt::layer().with_writer(writer))
        .with(StructuredTracingLayer)
}

/// Initialize tracing once (`RUST_LOG` env filter plus default-visible Nexus `info` events,
/// delivery events, and structured sink) using a non-blocking buffered background writer.
pub fn init_tracing() {
    use tracing_subscriber::util::SubscriberInitExt;
    let raw = std::env::var("RUST_LOG").ok();
    let _ = build_non_blocking_subscriber(raw.as_deref(), io::stderr()).try_init();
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
}
