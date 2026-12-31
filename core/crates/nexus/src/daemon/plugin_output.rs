//! What a plugin writes to its error output goes into the event log as it is, line by line, for the
//! time `info` lines are kept there. Only there: other lines stay longer, and `daemon.log` is not cut.

use std::time::Duration;

use nexus_common::{LogLevel, StructuredLogRecord};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// The rest of a longer line is left out.
const LONGEST_LINE: usize = 16 * 1024;

/// How long the output is still read when the program has ended. It can stay open, because a program
/// started by that one has it too.
const READ_ON: Duration = Duration::from_secs(1);

/// Reads the error output of one program of a plugin. Dropped, it still reads to the end.
pub(crate) struct PluginOutput {
    /// Gone when the program has ended.
    running: oneshot::Sender<()>,
    reader: JoinHandle<()>,
}

impl PluginOutput {
    pub fn read(plugin_id: &str, output: impl AsyncRead + Unpin + Send + 'static) -> Self {
        let (running, ended) = oneshot::channel();
        let reader = tokio::spawn(read_lines(plugin_id.to_string(), output, ended));
        Self { running, reader }
    }

    /// The program has ended. Waits until its last words are in the log.
    pub async fn finish(self) {
        drop(self.running);
        if let Err(error) = self.reader.await {
            tracing::warn!(%error, "cannot read what a plugin wrote");
        }
    }
}

async fn read_lines(
    plugin_id: String,
    output: impl AsyncRead + Unpin,
    mut ended: oneshot::Receiver<()>,
) {
    let mut output = BufReader::new(output);
    let mut line = Line::default();
    let mut until: Option<Instant> = None;
    while until.is_none_or(|until| Instant::now() < until) {
        let read = tokio::select! {
            read = output.fill_buf() => read,
            _ = &mut ended, if until.is_none() => {
                until = Some(Instant::now() + READ_ON);
                continue;
            }
            () = tokio::time::sleep_until(until.unwrap_or_else(Instant::now)), if until.is_some() => {
                break;
            }
        };
        let length = match read {
            Ok(bytes) if !bytes.is_empty() => {
                for part in bytes.split_inclusive(|byte| *byte == b'\n') {
                    match part.strip_suffix(b"\n") {
                        Some(end) => {
                            line.add(end);
                            line.log(&plugin_id);
                        }
                        None => line.add(part),
                    }
                }
                bytes.len()
            }
            _ => break,
        };
        output.consume(length);
    }
    line.log(&plugin_id);
}

#[derive(Default)]
struct Line {
    bytes: Vec<u8>,
    cut: bool,
}

impl Line {
    fn add(&mut self, bytes: &[u8]) {
        let room = LONGEST_LINE - self.bytes.len();
        self.cut |= bytes.len() > room;
        self.bytes
            .extend_from_slice(&bytes[..bytes.len().min(room)]);
    }

    /// Writes the line down and starts a new one.
    fn log(&mut self, plugin_id: &str) {
        let line = std::mem::take(self);
        let text = String::from_utf8_lossy(&line.bytes);
        let text = text.trim();
        if text.is_empty() {
            return;
        }
        if nexus_common::is_errors_only() {
            return;
        }
        let (component, node) = nexus_common::structured_log_identity();
        let mut record = StructuredLogRecord::new(
            LogLevel::Info,
            component,
            "plugin.worker.stderr",
            "plugin worker stderr",
            node,
        );
        let mut data = json!({ "plugin_id": plugin_id, "line": text });
        if line.cut {
            data["cut"] = json!(true);
        }
        record.data = Some(data);
        nexus_common::emit_structured_log(record);
    }
}
