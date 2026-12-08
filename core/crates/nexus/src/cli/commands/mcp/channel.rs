//! Claude Code Channels push bridge for `nexus mcp --channel`.
//!
//! When an external Claude Code session (one Nexus did not launch) explicitly opts in via
//! `nexus mcp --channel`, this module subscribes to the caller's durable Nexus inbox subscription
//! after MCP `notifications/initialized` and pushes each incoming message as a JSON-RPC
//! `notifications/claude/channel` notification over the shared MCP stdio writer.
//!
//! Safety invariants (no silent message loss):
//! - Channel push is **opt-in (`--channel`)**: unchanged ordinary MCP clients never declare
//!   `claude/channel`, never call `inbox.subscribe`, and leave DMs pending.
//! - **Positive consumer confirmation before ACK**: writing and flushing
//!   `notifications/claude/channel` to stdout is NOT treated as delivery because Claude Code's
//!   Channels protocol has no wire-level ack and policy-disabled or no-handler consumers silently
//!   read and discard notifications. Each pushed durable batch remains unacked in
//!   [`ChannelDeliveryGate`] until the consumer proves receipt of the exact opaque `message_id`
//!   via `channel_ack(message_id=...)` or by passing `ack_message_id=...` on a successful
//!   `dm`/`post`/`reply` tool call.
//! - Managed agents (daemon-owned harnesses such as Codex app-server or Nexus-launched Claude)
//!   are rejected by the daemon on `inbox.subscribe` (`managed agent inbox is daemon-owned`).
//!   We treat that as a permanent stop for the channel loop while keeping MCP tools running.
//! - If writing a notification to stdout fails (client disconnected / broken pipe), we abort
//!   without registering or acking so the message remains deliverable.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::AsyncWrite;
use tokio::sync::{watch, Mutex, Notify};

use nexus_contracts::{codes, BatchMessage, ContractError, InboxSubscriptionBatch, Kind, Scope};

use crate::cli::commands::listen::{
    ack_subscription_batch, next_batch, split_ack, subscribe, unsubscribe,
};
use crate::cli::store_client::StoreClient;

use super::{write_framed_message, Framing};

/// Experimental MCP server capability key recognized by Claude Code Channels.
pub(crate) const CHANNEL_CAPABILITY_KEY: &str = "claude/channel";

/// JSON-RPC notification method pushed to Claude Code for each incoming Nexus message.
pub(crate) const CHANNEL_NOTIFICATION_METHOD: &str = "notifications/claude/channel";

/// MCP tool name exposed when `--channel` is enabled so consumers can explicitly confirm receipt.
pub(crate) const CHANNEL_ACK_TOOL_NAME: &str = "channel_ack";

/// Optional argument on `dm`/`post`/`reply` when `--channel` is enabled to confirm receipt atomically
/// after the reply succeeds.
pub(crate) const ACK_MESSAGE_ID_ARG: &str = "ack_message_id";

/// Server instructions delivered to Claude during `initialize` when `--channel` is enabled.
pub(crate) const CHANNEL_INSTRUCTIONS: &str = "Incoming Nexus messages arrive as <channel source=\"...\" message_id=\"...\" from=\"...\" kind=\"...\" scope=\"...\" [thread=\"...\"] [topic=\"...\"] [truncated=\"true\"]> events. Messages remain unacked until positively confirmed by exact message_id: pass `ack_message_id=<message_id>` when replying via `dm` (to=<from>), `post` (thread=<thread>), or `reply`, or call `channel_ack` (message_id=<message_id>) to confirm without replying. Fetch full truncated bodies with `read` (id=<message_id>).";

/// Tuning parameters for the MCP channel push loop.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ChannelLoopConfig {
    /// Held-receive slice timeout sent to `inbox.subscribe` / `inbox.next`.
    pub timeout_ms: u32,
    /// Minimum spacing between empty polls to prevent busy-polling if the daemon returns early.
    pub idle_poll_floor: Duration,
    /// Bounded wait for best-effort `inbox.unsubscribe` on shutdown.
    pub cleanup_wait: Duration,
    /// Drain cap per durable batch. `Some(1)` gives an atomic 1:1 push-then-confirm boundary per
    /// message so an unconfirmed or broken-pipe push never claims delivery for other messages.
    pub max_per_batch: Option<u32>,
}

impl Default for ChannelLoopConfig {
    fn default() -> Self {
        Self {
            timeout_ms: 1_000,
            idle_poll_floor: Duration::from_millis(500),
            cleanup_wait: Duration::from_millis(50),
            max_per_batch: Some(1),
        }
    }
}

enum PendingChannelState {
    Idle,
    AwaitingConfirm(InboxSubscriptionBatch),
    Acking,
}

/// Shared confirmation gate between the stdio `tools/call` loop and the channel push loop.
///
/// Holds at most one pushed durable batch awaiting positive consumer confirmation by exact
/// `message_id`. Until confirmed and committed on the daemon (`Idle`), the push loop does not
/// ack the batch or pull another batch; if the client ignores channel notifications
/// (policy-disabled / Desktop / no-handler) and disconnects, the batch is never acked and remains
/// deliverable.
pub(crate) struct ChannelDeliveryGate {
    state: Mutex<PendingChannelState>,
    confirmed: Notify,
}

impl ChannelDeliveryGate {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(PendingChannelState::Idle),
            confirmed: Notify::new(),
        }
    }

    async fn set_pending(&self, durable: InboxSubscriptionBatch) {
        let mut guard = self.state.lock().await;
        *guard = PendingChannelState::AwaitingConfirm(durable);
    }

    async fn clear_pending(&self) {
        let mut guard = self.state.lock().await;
        *guard = PendingChannelState::Idle;
    }

    /// Wait until the currently pending batch has been confirmed and acked (`Idle`), or shutdown
    /// fires. Returns `true` if confirmed, `false` if shutdown occurred first (leaving it unacked).
    async fn wait_until_confirmed(&self, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
        loop {
            let notified = self.confirmed.notified();
            tokio::pin!(notified);
            // Register with Notify BEFORE inspecting `state` so a concurrent `notify_waiters`
            // between dropping the mutex guard and entering `select!` can never be missed.
            notified.as_mut().enable();
            {
                let guard = self.state.lock().await;
                if matches!(*guard, PendingChannelState::Idle) {
                    return true;
                }
            }
            if *shutdown_rx.borrow() {
                return false;
            }
            tokio::select! {
                biased;
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        return false;
                    }
                }
                _ = &mut notified => {}
            }
        }
    }

    /// Positively confirm and ACK the pending pushed batch if and only if `message_id` matches an
    /// exact message id in that pushed batch.
    ///
    /// Returns:
    /// - `Ok(true)` when the message matched and both `split_ack` and `ack_subscription_batch`
    ///   committed on the daemon (waking the push loop for the next message).
    /// - `Ok(false)` when no pending pushed batch matches `message_id` (nothing is acked).
    /// - `Err(err)` if daemon ack fails transiently; the pending batch is restored intact so it
    ///   can still be confirmed without losing state.
    pub(crate) async fn confirm_message(
        &self,
        client: &StoreClient,
        message_id: &str,
    ) -> Result<bool, ContractError> {
        let trimmed = message_id.trim();
        if trimmed.is_empty() {
            return Ok(false);
        }
        let durable = {
            let mut guard = self.state.lock().await;
            let matches = match &*guard {
                PendingChannelState::AwaitingConfirm(batch) => {
                    batch.batch.message_ids.iter().any(|id| id.0 == trimmed)
                }
                PendingChannelState::Idle | PendingChannelState::Acking => false,
            };
            if !matches {
                return Ok(false);
            }
            match std::mem::replace(&mut *guard, PendingChannelState::Acking) {
                PendingChannelState::AwaitingConfirm(batch) => batch,
                _ => return Ok(false),
            }
        };

        let ack_result: Result<(), ContractError> = async {
            split_ack(client, &durable.batch).await?;
            ack_subscription_batch(client, &durable).await?;
            Ok(())
        }
        .await;

        match ack_result {
            Ok(()) => {
                {
                    let mut guard = self.state.lock().await;
                    *guard = PendingChannelState::Idle;
                }
                self.confirmed.notify_waiters();
                Ok(true)
            }
            Err(err) => {
                let mut guard = self.state.lock().await;
                if matches!(*guard, PendingChannelState::Acking) {
                    *guard = PendingChannelState::AwaitingConfirm(durable);
                }
                Err(err)
            }
        }
    }
}

/// Format one [`BatchMessage`] as a JSON-RPC 2.0 `notifications/claude/channel` notification.
///
/// Every key in `params.meta` strictly matches `[a-zA-Z_][a-zA-Z0-9_]*` and every value is a
/// JSON string, matching Claude Code's channel notification schema.
pub(crate) fn channel_notification_for_message(msg: &BatchMessage) -> Value {
    let mut meta = serde_json::Map::new();
    meta.insert("message_id".into(), Value::String(msg.id.0.clone()));
    meta.insert("from".into(), Value::String(msg.from.clone()));
    meta.insert("kind".into(), Value::String(kind_label(msg.kind).into()));
    meta.insert("scope".into(), Value::String(scope_label(msg.scope).into()));
    if let Some(thread) = &msg.thread {
        meta.insert("thread".into(), Value::String(thread.clone()));
    }
    if let Some(topic) = &msg.topic {
        meta.insert("topic".into(), Value::String(topic.clone()));
    }
    if msg.truncated {
        meta.insert("truncated".into(), Value::String("true".into()));
    }
    if msg.auto_reply {
        meta.insert("auto_reply".into(), Value::String("true".into()));
    }
    json!({
        "jsonrpc": "2.0",
        "method": CHANNEL_NOTIFICATION_METHOD,
        "params": {
            "content": msg.body,
            "meta": Value::Object(meta),
        }
    })
}

fn kind_label(kind: Kind) -> &'static str {
    match kind {
        Kind::Agent => "agent",
        Kind::Human => "human",
        Kind::Notification => "notification",
        Kind::App => "app",
    }
}

fn scope_label(scope: Scope) -> &'static str {
    match scope {
        Scope::Dm => "dm",
        Scope::Thread => "thread",
        Scope::Topic => "topic",
    }
}

/// True when the daemon permanently rejects inbox subscription for this caller (e.g. a managed
/// agent whose inbox is daemon-owned, or invalid caller credentials). In these cases the channel
/// loop stops cleanly while the MCP server continues serving tools.
pub(crate) fn is_permanent_channel_rejection(error: &ContractError) -> bool {
    if error.code == codes::UNAUTHORIZED {
        return true;
    }
    let message = error.message.to_lowercase();
    message.contains("managed agent inbox is daemon-owned")
        || message.contains("unauthorized")
        || message.contains("authentication")
        || message.contains("key-rejected")
        || message.contains("key rejected")
}

/// Background loop that subscribes to the caller's Nexus inbox and pushes each incoming message
/// as a `notifications/claude/channel` JSON-RPC notification over `writer`, waiting for positive
/// consumer confirmation via `gate` before advancing.
pub(crate) async fn run_channel_push_loop<W>(
    client: StoreClient,
    writer: Arc<Mutex<W>>,
    framing: Framing,
    gate: Arc<ChannelDeliveryGate>,
    mut shutdown_rx: watch::Receiver<bool>,
    config: ChannelLoopConfig,
) where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let Some(mut subscription_id) =
        subscribe_until_ready(&client, &mut shutdown_rx, &config).await
    else {
        return;
    };

    let mut consecutive_failures: u32 = 0;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let step_started = Instant::now();
        let next_result = tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            result = next_batch(&client, &subscription_id, Some(config.timeout_ms)) => result,
        };

        match next_result {
            Ok(response) => {
                consecutive_failures = 0;
                if let Some(durable) = response.batch {
                    // Register the batch in the confirmation gate BEFORE writing to stdout so a
                    // fast client that immediately sends `channel_ack` / `ack_message_id` after
                    // reading the notification can never race ahead of registration.
                    // Skip synthetic overflow-tail notes (`id == ""`, not in `batch.message_ids`)
                    // emitted by `InboxDrainer` when additional messages wait for the next batch.
                    let notifications: Vec<(String, Value)> = durable
                        .batch
                        .dms
                        .iter()
                        .chain(durable.batch.threads.iter())
                        .filter(|msg| !msg.id.0.is_empty())
                        .map(|msg| (msg.id.0.clone(), channel_notification_for_message(msg)))
                        .collect();
                    gate.set_pending(durable).await;

                    let mut write_failed = false;
                    for (message_id, notification) in &notifications {
                        let mut guard = writer.lock().await;
                        if let Err(io_err) =
                            write_framed_message(&mut *guard, notification, framing).await
                        {
                            tracing::debug!(
                                error = %io_err,
                                message_id = %message_id,
                                "stopping MCP channel push loop after stdout write failure; leaving message unacked"
                            );
                            write_failed = true;
                            break;
                        }
                    }
                    if write_failed {
                        gate.clear_pending().await;
                        break;
                    }

                    // Do NOT ack on stdout flush: wait until the consumer proves receipt of the
                    // exact message_id via channel_ack or ack_message_id (or shutdown fires).
                    if !gate.wait_until_confirmed(&mut shutdown_rx).await {
                        gate.clear_pending().await;
                        break;
                    }
                } else {
                    let elapsed = step_started.elapsed();
                    if elapsed < config.idle_poll_floor
                        && !sleep_or_shutdown(config.idle_poll_floor - elapsed, &mut shutdown_rx)
                            .await
                    {
                        break;
                    }
                }
            }
            Err(err) => {
                if is_permanent_channel_rejection(&err) {
                    tracing::debug!(
                        error = %err.message,
                        "stopping MCP channel push loop after permanent rejection"
                    );
                    return;
                }
                consecutive_failures = consecutive_failures.saturating_add(1);
                let delay = backoff_duration(consecutive_failures);
                tracing::warn!(
                    error = %err.message,
                    delay_ms = delay.as_millis() as u64,
                    attempt = consecutive_failures,
                    "MCP channel next_batch failed; retrying"
                );
                if !sleep_or_shutdown(delay, &mut shutdown_rx).await {
                    break;
                }
                match subscribe(&client, Some(config.timeout_ms), config.max_per_batch).await {
                    Ok(fresh) => {
                        subscription_id = fresh.subscription_id;
                    }
                    Err(sub_err) if is_permanent_channel_rejection(&sub_err) => {
                        tracing::debug!(
                            error = %sub_err.message,
                            "stopping MCP channel push loop after permanent resubscribe rejection"
                        );
                        return;
                    }
                    Err(sub_err) => {
                        tracing::warn!(
                            error = %sub_err.message,
                            "MCP channel resubscribe failed; will retry"
                        );
                    }
                }
            }
        }
    }

    let _ = tokio::time::timeout(config.cleanup_wait, unsubscribe(&client, &subscription_id)).await;
}

async fn subscribe_until_ready(
    client: &StoreClient,
    shutdown_rx: &mut watch::Receiver<bool>,
    config: &ChannelLoopConfig,
) -> Option<String> {
    let mut failures: u32 = 0;
    loop {
        if *shutdown_rx.borrow() {
            return None;
        }
        let sub_result = tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return None;
                }
                continue;
            }
            result = subscribe(client, Some(config.timeout_ms), config.max_per_batch) => result,
        };
        match sub_result {
            Ok(response) => return Some(response.subscription_id),
            Err(err) if is_permanent_channel_rejection(&err) => {
                tracing::debug!(
                    error = %err.message,
                    "MCP channel push disabled for this identity (permanent daemon rejection)"
                );
                return None;
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = backoff_duration(failures);
                tracing::warn!(
                    error = %err.message,
                    delay_ms = delay.as_millis() as u64,
                    attempt = failures,
                    "MCP channel initial subscribe failed; retrying"
                );
                if !sleep_or_shutdown(delay, shutdown_rx).await {
                    return None;
                }
            }
        }
    }
}

fn backoff_duration(attempt: u32) -> Duration {
    Duration::from_millis(500u64.saturating_mul(1 << attempt.min(4)))
}

/// Sleep for `delay`, returning `false` if shutdown was signaled before the timer elapsed.
async fn sleep_or_shutdown(delay: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        changed = shutdown_rx.changed() => {
            if changed.is_err() || *shutdown_rx.borrow() {
                return false;
            }
            true
        }
        _ = tokio::time::sleep(delay) => true,
    }
}
