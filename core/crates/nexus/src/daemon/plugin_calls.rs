//! Everything that passes between Nexus and a plugin leaves one line in the event log here: what
//! Nexus calls in a plugin, and what a plugin asks of Nexus. The line holds names, IDs, times and
//! how it ended. It never holds what a message says, a login, a key or the words of an error.

use std::time::{Duration, Instant};

use serde_json::Value;

use crate::daemon::plugin_runtime::WorkerRpcTiming;

/// How a call ended. `detail` in the log says more closely where.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ended {
    Done,
    Refused,
    TooSlow,
    Failed,
    /// Nobody waited for the end, for example because the plugin was switched off.
    Stopped,
}

impl Ended {
    pub fn words(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Refused => "refused",
            Self::TooSlow => "too slow",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }

    /// The same in the terms `nexus logs --outcome` knows.
    fn outcome(self) -> &'static str {
        match self {
            Self::Done => "ok",
            Self::Refused | Self::Failed => "fail",
            Self::TooSlow => "timeout",
            Self::Stopped => "cancelled",
        }
    }
}

/// Why a plugin gave no answer. `detail` goes into the log, `message` to the caller only.
#[derive(Debug)]
pub(crate) struct CallFailure {
    pub ended: Ended,
    pub detail: &'static str,
    pub message: String,
}

impl CallFailure {
    /// The plugin was not asked at all, or it has answered with an error.
    pub fn is_answer_or_unasked(&self) -> bool {
        matches!(
            self.detail,
            "error" | "queue_timeout" | "stale_generation" | "spawn_error" | "spawn_timeout"
        )
    }

    pub fn failed(detail: &'static str, message: impl Into<String>) -> Self {
        Self {
            ended: Ended::Failed,
            detail,
            message: message.into(),
        }
    }

    pub fn too_slow(detail: &'static str, message: impl Into<String>) -> Self {
        Self {
            ended: Ended::TooSlow,
            detail,
            message: message.into(),
        }
    }
}

/// A call of Nexus in a plugin that is under way. It is written down when it ends, also when it is
/// dropped before.
pub(crate) struct PluginCall<'a> {
    pub plugin_id: &'a str,
    pub hook: &'a str,
    pub rpc: &'a str,
    pub trace_id: &'a str,
    /// The IDs of the messages it is about, as Nexus has them.
    pub about: String,
    /// Counts up while the same is told again.
    pub attempt: usize,
    pub timeout: Option<Duration>,
    pub timing: WorkerRpcTiming,
    started: Instant,
    written: bool,
}

impl<'a> PluginCall<'a> {
    pub fn new(plugin_id: &'a str, hook: &'a str, rpc: &'a str) -> Self {
        Self {
            plugin_id,
            hook,
            rpc,
            trace_id: "",
            about: String::new(),
            attempt: 1,
            timeout: None,
            timing: WorkerRpcTiming::default(),
            started: Instant::now(),
            written: false,
        }
    }

    pub fn ended(mut self, ended: Ended, detail: &'static str) {
        self.write(ended, detail);
    }

    fn write(&mut self, ended: Ended, detail: &'static str) {
        self.written = true;
        macro_rules! line {
            ($level:ident) => {
                tracing::$level!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.worker.rpc_timing",
                    plugin_id = %self.plugin_id,
                    direction = "to_plugin",
                    point = %self.hook,
                    rpc = %self.rpc,
                    about = %self.about,
                    trace_id = %self.trace_id,
                    attempt = self.attempt as u64,
                    queue_wait_ms = self.timing.queue_wait_ms,
                    spawn_ms = self.timing.spawn_ms,
                    rpc_ms = self.timing.rpc_ms,
                    duration_ms = self.started.elapsed().as_millis() as u64,
                    timeout_ms = self.timeout.map(|timeout| timeout.as_millis() as u64),
                    spawned = self.timing.spawned,
                    tried_again = self.attempt > 1 || self.timing.restarted,
                    outcome = ended.outcome(),
                    ended = ended.words(),
                    detail,
                    "plugin call ended"
                )
            };
        }
        match ended {
            Ended::Done | Ended::Refused | Ended::Stopped => line!(info),
            Ended::TooSlow | Ended::Failed => line!(warn),
        }
    }
}

impl Drop for PluginCall<'_> {
    fn drop(&mut self) {
        if !self.written {
            self.write(Ended::Stopped, "dropped");
        }
    }
}

/// How a call ended that the plugin has answered.
pub(crate) fn ended_with(answer: &Value) -> Ended {
    if answer.get("allow") == Some(&Value::Bool(false)) {
        Ended::Refused
    } else if answer.get("isError") == Some(&Value::Bool(true)) {
        Ended::Failed
    } else {
        Ended::Done
    }
}

/// `id` if it has the form of an ID that Nexus gives out, such as `tr_` and 32 hexadecimal digits.
/// Whoever calls can write anything into the place of an ID, and the log takes no words from there.
pub(crate) fn checked_id(id: &str) -> Option<&str> {
    let digits = match id.rsplit_once('_') {
        Some((kind, digits)) if matches!(kind, "tr" | "m" | "s" | "a" | "a_s" | "h" | "t") => {
            digits
        }
        Some(_) => return None,
        None => id,
    };
    uuid::Uuid::try_parse(digits).is_ok().then_some(id)
}

/// The name of an operation for the log. A request that Nexus has answered names a real one. One
/// that it refused can name anything, so only those plugins use are written down.
fn operation_name(operation: &str, answered: bool) -> &str {
    let known = matches!(
        operation,
        "message.post.send"
            | "notification.send"
            | "plugin.db.query"
            | "plugin.db.execute"
            | "plugin.db.batch"
            | "plugin.db.tables"
            | "plugin.db.table_digest"
            | "plugin.db.whoami"
            | "plugin.db.capability_token"
            | "plugin.retry"
            | "plugin.legacy.export_proxy_grants"
            | "plugin.legacy.export_accounts"
            | "plugin.legacy.export_identities"
            | "plugin.legacy.export_gateway_store"
            | "plugin.proxy.evaluate_request"
            | "plugin.proxy.evaluate_response"
            | "proxy.event"
            | "proxy.mode.get"
            | "proxy.raw_stream.ingest"
            | "whoami"
            | "live.subscribe"
            | "live.command"
            | "live.command.status"
            | "local.operator.proof.verify"
            | "account_binding.get"
            | "account_binding.list"
            | "plugin.mcp.list_tools"
            | "plugin.mcp.call"
            | "local.operator.token"
            | "local.reply.target"
            | "local.send.originProof"
    );
    if answered || known {
        operation
    } else {
        "other"
    }
}

/// What a plugin asked of Nexus.
pub(crate) struct PluginRequest<'a> {
    pub plugin_id: &'a str,
    pub mode: &'static str,
    pub operation: &'a str,
    pub trace_id: &'a str,
    pub duration: Duration,
    /// What it got.
    pub answer: Result<&'a Value, i32>,
}

impl PluginRequest<'_> {
    pub fn write(&self) {
        use nexus_contracts::codes;
        let ended = match self.answer {
            Ok(_) => Ended::Done,
            Err(codes::UNAUTHORIZED | codes::FORBIDDEN) => Ended::Refused,
            Err(_) => Ended::Failed,
        };
        // The message Nexus made of the request, not what the request says.
        let about = match self.answer {
            Ok(answer) if self.operation == nexus_store::command_kinds::message_post::SEND => {
                answer["messageId"].as_str().unwrap_or_default()
            }
            _ => "",
        };
        macro_rules! line {
            ($level:ident) => {
                // Without the span of the request, which holds what the caller wrote into it.
                tracing::$level!(
                    target: "nexus::ipc",
                    parent: None,
                    event = "daemon.ipc.call",
                    plugin_id = %self.plugin_id,
                    direction = "from_plugin",
                    mode = self.mode,
                    operation = %operation_name(self.operation, self.answer.is_ok()),
                    about = %about,
                    trace_id = %checked_id(self.trace_id).unwrap_or_default(),
                    duration_ms = self.duration.as_millis() as u64,
                    outcome = ended.outcome(),
                    ended = ended.words(),
                    error_code = self.answer.err(),
                    "plugin request ended"
                )
            };
        }
        match ended {
            Ended::Done => line!(info),
            _ => line!(warn),
        }
    }
}

#[cfg(test)]
mod operation_tests {
    #[test]
    fn migration_refusals_name_the_method_without_logging_arbitrary_input() {
        for method in ["plugin.legacy.export_proxy_grants", "plugin.legacy.export_accounts",
            "plugin.legacy.export_identities", "plugin.legacy.export_gateway_store"] {
            assert_eq!(super::operation_name(method, false), method);
        }
        assert_eq!(super::operation_name("unknown.caller.content", false), "other");
    }
}
