//! Tracing initialization with a non-blocking, buffered background writer (T-1194).

use std::io::{self, BufWriter, Write};
use std::sync::mpsc::{self, SyncSender, TrySendError};

/// Dedicated audit target for automatic ACP permission and agent-question responses.
/// Always admitted at `INFO` (and `WARN`) by [`init_tracing`] even when `RUST_LOG` is unset,
/// without enabling raw ACP SDK traces or widening unrelated targets past `ERROR`.
pub const ACP_PERMISSION_AUDIT_TARGET: &str = "nexus_agent::acp::permission_audit";

/// Dedicated structured timeline target for per-message delivery evidence (T-1194).
/// Always admitted at `INFO` (and `WARN`) by [`init_tracing`] so every delivery stage
/// (`accepted`, `queued`, `paste_attempted`, `gate_decision`, `submit_pressed`, `receipt`,
/// `held_snapshot`) lands in the normal Nexus logs greppable by `message_id`.
pub const DELIVERY_TIMELINE_TARGET: &str = "nexus::delivery_timeline";

/// Bounded channel capacity for async log buffering (never blocks the delivery hot path).
const LOG_CHANNEL_CAPACITY: usize = 4096;

/// Non-blocking `MakeWriter` backed by a bounded channel and a dedicated buffered writer thread.
/// Writes enqueue into memory via `try_send` (zero synchronous disk I/O, zero `fsync`), and
/// dropped/broken pipes never block or return an error to callers.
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
                Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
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
/// without `fsync`. Sink errors are swallowed so logging failures never disrupt callers.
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
                let _ = out.write_all(&first);
                // Drain any immediately queued chunks before flushing the BufWriter once.
                while let Ok(next) = rx.try_recv() {
                    let _ = out.write_all(&next);
                }
                let _ = out.flush();
            }
            let _ = out.flush();
        });
    NonBlockingMakeWriter { tx }
}

/// Build the `EnvFilter` directive string used by [`init_tracing`].
pub fn default_tracing_filter_spec(rust_log: Option<&str>) -> String {
    match rust_log.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            format!("{ACP_PERMISSION_AUDIT_TARGET}=info,{DELIVERY_TIMELINE_TARGET}=info,{raw}")
        }
        None => {
            format!("error,{ACP_PERMISSION_AUDIT_TARGET}=info,{DELIVERY_TIMELINE_TARGET}=info")
        }
    }
}

/// Build the production non-blocking `tracing::Subscriber` targeting `sink` (used by
/// [`init_tracing`] and latency/filter tests).
pub fn build_non_blocking_subscriber<W: Write + Send + 'static>(
    rust_log: Option<&str>,
    sink: W,
) -> impl tracing::Subscriber + Send + Sync {
    use tracing_subscriber::{fmt, EnvFilter};
    let spec = default_tracing_filter_spec(rust_log);
    let filter = EnvFilter::builder().parse_lossy(spec);
    let writer = make_non_blocking_writer(sink, LOG_CHANNEL_CAPACITY);
    fmt().with_env_filter(filter).with_writer(writer).finish()
}

/// Initialize tracing once (`RUST_LOG` env filter plus default-visible ACP permission audits
/// and per-message delivery timeline logs) using a non-blocking buffered background writer.
pub fn init_tracing() {
    use tracing_subscriber::util::SubscriberInitExt;
    let raw = std::env::var("RUST_LOG").ok();
    let _ = build_non_blocking_subscriber(raw.as_deref(), io::stderr()).try_init();
}
