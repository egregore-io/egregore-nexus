//! The real ACP engine shared by harness adapters such as Claude and Codex
//! (backend spec §5). It owns the `agent-client-protocol` SDK client connection to a spawned
//! harness subprocess and turns the [`super::Adapter`] contract into ACP calls:
//!
//! - [`AcpEngine::spawn_and_initialize`] launches the harness ([`HarnessCommand`]) with its
//!   stdin/stdout piped, drives the SDK background actors on a dedicated task, completes the
//!   ACP `initialize` handshake, and publishes the live connection handle.
//! - [`AcpEngine::new_session`] / [`AcpEngine::load_session`] map to ACP `session/new` /
//!   `session/load` and record the assigned `SessionId`.
//! - [`AcpEngine::inject`] maps to ACP `session/prompt`; the agent's streamed `session/update`
//!   `AgentMessageChunk`s are captured into a per-turn buffer that [`AcpEngine::take_updates`]
//!   drains as ordered [`StreamEvent`]s for relay.
//!
//! ## Turn-end detection (the bit a real codex-acp turn exercises)
//!
//! ACP signals **end-of-turn distinctly from the per-chunk stream**: the agent streams
//! `session/update` `AgentMessageChunk` *notifications* during the turn, and then completes the
//! turn by **responding to the `session/prompt` request** with a [`PromptResponse`] carrying a
//! `StopReason` (`EndTurn` / `MaxTokens` / `MaxTurnRequests` / `Refusal` / `Cancelled`). That
//! `StopReason` *is* the turn-end signal — it is what real `codex-acp` emits at its
//! `TurnComplete`/`response.completed`, and what AionCore keys off too. So [`AcpEngine::inject`]
//! drives the prompt to completion by awaiting that response and **keys turn-end off the
//! returned `StopReason`**; only once it is observed does the turn's buffered chunks become the
//! reply. Crucially the wait is **bounded** ([`TURN_TIMEOUT`]): a bridge that streams chunks but
//! never delivers the turn-end response (or whose response is lost) must surface an error, never
//! hang the per-agent event loop forever (which would also wedge every future turn).
//!
//! Concurrency mirrors the SDK's documented pattern (see its `connect_with` doc example):
//! `connect_with` runs the actors on a `tokio::spawn`ed task; its `main_fn` performs
//! `initialize`, hands the `ConnectionTo<Agent>` out, then parks on a shutdown oneshot until
//! the engine is dropped. Every request is just `connection.send_request(..).block_task()`
//! on the cloneable handle, so calls are naturally concurrent. The streamed `AgentMessageChunk`
//! notifications are dispatched **serially, in wire order, ahead of the prompt response** by the
//! SDK's single incoming-dispatch loop, so by the time `block_task()` resolves on the prompt
//! response the per-turn buffer already holds every chunk — [`AcpEngine::take_updates`] then
//! drains the complete reply.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "native_bootstrap.rs"]
pub(super) mod native_bootstrap;
pub use native_bootstrap::{
    AcpAwaitingAuthentication, AcpBootstrapPhase, AcpInitialLaunchCompletion, AcpNativeAuthPolicy,
    NativeBootstrapState,
};

use agent_client_protocol::schema::v1::{
    CancelNotification, ContentBlock, EnvVariable, HttpHeader, InitializeRequest,
    LoadSessionRequest, McpServer as SchemaMcpServer, McpServerHttp, McpServerStdio,
    NewSessionRequest, PermissionOptionKind, PromptRequest, PromptResponse,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    ResumeSessionRequest, SelectedPermissionOutcome, SessionId, SessionNotification, SessionUpdate,
    SetSessionConfigOptionRequest, SetSessionModeRequest, StopReason, TextContent, ToolCallStatus,
    ToolKind,
};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::{Agent, Client, ConnectionTo, Dispatch, Handled};
use nexus_acp_stream::{translate, StreamEvent};
use tokio::process::Command;
use tokio::sync::{oneshot, Mutex as AsyncMutex};
use tracing::{debug, info, warn};

use nexus_common::process_ids::{
    probe_process_identity, runtime_process_ids_for_pid, ProcessIdentity, ProcessIdentityProbe,
};
use nexus_common::{NexusError, RuntimeProcessIds};
use nexus_contracts::{HarnessId, TurnObservation, TurnObservationStamp, TurnState};

use super::model_metadata::{
    MetadataConnectionGuard, ModelMetadataCollector, OpenRequest, PendingMetadataRequest,
};
use super::provider_limit::{
    classify_acp_prompt_error_with_context, classify_clear_auth_reason,
};
use super::session_config::{NativeOpenKind, PendingNativeOpen};
pub use super::session_protocol::AcpBridgeLimits;
use super::{AdapterInjectError, AdapterOperatorAction};

/// Hard ceiling for the ACP `initialize` handshake when the child shows signs of life.
const INIT_TIMEOUT: Duration = Duration::from_secs(90);

/// Idle hang bound for ACP `initialize`: if the child produces no response and shows no CPU
/// activity for this window, fail fast instead of waiting out the full 90 s hard ceiling.
/// Kept strictly above 25 s so slow cold-start handshakes still complete.
const INIT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Hard ceiling for ACP `session/new`, `session/load`, and `session/resume` when the child
/// shows signs of life. Kept below the 120-second outer launch deadline.
pub(super) const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(90);

/// Idle hang bound for ACP `session/new`, `session/load`, and `session/resume`: if the child
/// produces no response and shows no CPU activity for this window, fail fast instead of waiting
/// out the full 90 s hard ceiling. Kept strictly above 45 s so slow cold boots still complete.
const SESSION_OPEN_IDLE_TIMEOUT: Duration = Duration::from_secs(50);

/// Read cumulative OS CPU time ticks for `pid` to distinguish a live child doing heavy work
/// (e.g. loading a large conversation) from a wedged/deadlocked child.
fn process_cpu_ticks(pid: u32) -> Option<u64> {
    nexus_common::process_ids::process_cpu_ticks(pid)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LivenessTimeoutKind {
    HungIdle(Duration),
    HardCeiling(Duration),
}

/// Wait until either `hard_timeout` elapses OR the child shows zero CPU progress for
/// `idle_timeout`. Active children doing real work extend up to `hard_timeout`; wedged children
/// fail at `idle_timeout`.
async fn wait_for_hang_or_hard_timeout(
    pid: Option<u32>,
    hard_timeout: Duration,
    idle_timeout: Duration,
) -> LivenessTimeoutKind {
    let idle_window = idle_timeout.min(hard_timeout);
    let now = tokio::time::Instant::now();
    let hard_deadline = now + hard_timeout;
    let mut idle_deadline = now + idle_window;
    let mut last_cpu = pid.and_then(process_cpu_ticks);
    let poll = Duration::from_secs(2).min(idle_window.max(Duration::from_millis(50)));

    loop {
        let next_limit = hard_deadline.min(idle_deadline);
        let now = tokio::time::Instant::now();
        if now >= hard_deadline {
            return LivenessTimeoutKind::HardCeiling(hard_timeout);
        }
        if now >= idle_deadline {
            return LivenessTimeoutKind::HungIdle(idle_window);
        }
        let sleep_for = (next_limit - now).min(poll);
        tokio::time::sleep(sleep_for).await;
        if let Some(cur_cpu) = pid.and_then(process_cpu_ticks) {
            if last_cpu.is_some_and(|prev| cur_cpu > prev) {
                idle_deadline = (tokio::time::Instant::now() + idle_window).min(hard_deadline);
            }
            last_cpu = Some(cur_cpu);
        }
    }
}

/// Upper bound on a single `session/prompt` turn — i.e. how long [`AcpEngine::inject`] waits for
/// the harness to deliver the turn-end [`PromptResponse`]/`StopReason` after the prompt is sent.
///
/// A model turn can legitimately run for minutes (long generations, tool loops), so this is
/// deliberately generous. Its job is **liveness, not latency**: if a bridge streams chunks but
/// never signals turn-end (a lost/never-sent prompt response — the live `codex-acp` failure mode
/// this guard exists for), `inject` must return an error so the per-agent event loop re-parks and
/// stays able to run the *next* turn, instead of blocking forever inside one wedged drain.
/// Overridable via `NEXUS_ACP_TURN_TIMEOUT_SECS` for operators with unusually long turns.
const TURN_TIMEOUT: Duration = Duration::from_secs(600);

/// Resolve the per-turn timeout, honouring `NEXUS_ACP_TURN_TIMEOUT_SECS` (seconds) if set and
/// parseable, else [`TURN_TIMEOUT`].
pub(super) fn turn_timeout() -> Duration {
    std::env::var("NEXUS_ACP_TURN_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&s| s > 0)
        .map(Duration::from_secs)
        .unwrap_or(TURN_TIMEOUT)
}

/// Stream-quiescence window: after at least one reply chunk has arrived, how long the stream must
/// stay silent (no further `session/update`) before [`AcpEngine::inject`] infers turn-end.
///
/// This is the fallback for real `codex-acp` builds that stream the reply and then go idle
/// **without** sending the `session/prompt` response (the live hang). It must be comfortably longer
/// than the inter-chunk gap of a streaming model so a mid-turn pause is never mistaken for the end,
/// yet short enough that a finished-but-unanswered turn surfaces promptly. The window only starts
/// counting **after content has streamed**, so a slow first token (the model still thinking) waits
/// on the full [`TURN_TIMEOUT`], not this.
const QUIESCENCE_WINDOW: Duration = Duration::from_secs(8);

/// Largest text delta Nexus relays from one ACP assistant update.
///
/// Some real ACP bridges coalesce a complete response into one `AgentMessageChunk`. Keeping that
/// provider framing would turn a multi-paragraph answer into one large WebSocket frame and prevent
/// clients from painting progressive content. Nexus therefore normalizes only oversized text
/// updates into bounded UTF-8 slices. Concatenating the slices is byte-for-byte identical to the
/// provider text; all non-text updates retain their original one-notification/one-event framing.
const MAX_LIVE_TEXT_DELTA_BYTES: usize = 512;

/// Grace period for harness process-tree shutdown. ACP stdio adapters commonly launch a shell /
/// node wrapper that spawns provider-specific children; stopping only the wrapper leaks the
/// descendants. The engine therefore starts each harness in its own process group and terminates
/// that group as a unit: SIGTERM first for orderly cleanup, then SIGKILL if the group does not
/// exit promptly.
const PROCESS_TREE_TERM_GRACE: Duration = Duration::from_secs(5);

/// Upper bound for waiting on process-group shutdown after escalation. Nexus deliberately does NOT
/// set `PR_SET_CHILD_SUBREAPER` process-wide on the daemon: doing so without a global `waitpid(-1)`
/// loop (which would race `Command::output()`/`.status()` and cause `ECHILD`) traps every orphaned
/// grandchild across the entire daemon subtree as a permanent zombie. Reparenting to init /
/// `systemd --user` preserves the isolated PGID, so `kill(-pgid, SIGTERM/SIGKILL)` in
/// [`terminate_child_process_tree`] still targets the entire ACP process group while init reaps
/// orphaned descendants once they exit.
const PROCESS_TREE_REAP_GRACE: Duration = Duration::from_secs(2);

/// Bounded grace window for an active `session/prompt` RPC to settle with
/// `StopReason::Cancelled` after `session/cancel` is sent before falling back to local
/// cancellation. Keeps real harnesses serialized without stranding silent/wedged bridges.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_millis(1500);

/// Grace period used by the daemon boot orphan sweep. These are already detached ACP process
/// trees whose supervising daemon died, so the sweep is intentionally shorter than a normal
/// engine-owned shutdown.
const BOOT_SWEEP_TERM_GRACE: Duration = Duration::from_millis(500);

/// Resolve the quiescence window, honouring `NEXUS_ACP_QUIESCENCE_MS` (milliseconds) if set and
/// parseable, else [`QUIESCENCE_WINDOW`].
fn quiescence_window() -> Duration {
    std::env::var("NEXUS_ACP_QUIESCENCE_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(QUIESCENCE_WINDOW)
}

/// Quiet window applied after a resumed Hermes session reports `session/load` success.
///
/// Hermes can replay historical `session/update` rows after the load response. Until that replay
/// has gone quiet, those rows are not evidence for any subsequent prompt. Keep the production
/// default aligned with the normal turn quiescence boundary; the override exists for hermetic
/// regressions only.
fn load_replay_settle_window() -> Duration {
    std::env::var("NEXUS_ACP_LOAD_REPLAY_SETTLE_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(QUIESCENCE_WINDOW)
}

#[cfg(unix)]
const SIGTERM: i32 = 15;
#[cfg(unix)]
const SIGKILL: i32 = 9;
#[cfg(unix)]
const ESRCH: i32 = 3;

#[cfg(unix)]
extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
    fn getpgrp() -> i32;
}

#[cfg(unix)]
fn current_process_group() -> i32 {
    // SAFETY: getpgrp has no preconditions and returns the caller's process group id.
    unsafe { getpgrp() }
}

#[cfg(unix)]
fn signal_process_group(pgid: u32, sig: i32) -> std::io::Result<()> {
    let pgid = i32::try_from(pgid).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("process group id {pgid} does not fit in i32"),
        )
    })?;
    if pgid <= 0 || pgid == current_process_group() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to signal unsafe process group {pgid}"),
        ));
    }
    // SAFETY: kill(2) with a negative pid signals the process group whose id is abs(pid).
    // The caller already rejects pgid 0/current group to avoid self-termination.
    let rc = unsafe { kill(-pgid, sig) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn is_missing_process_group_error(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH)
}

#[cfg(target_os = "linux")]
fn parse_proc_stat_state_and_pgrp(stat: &str) -> Option<(char, u32)> {
    let close = stat.rfind(')')?;
    let mut fields = stat[close + 1..].split_whitespace();
    // After the `(comm)` field, procfs exposes: state, ppid, pgrp, session, ...
    let state = fields.next()?.chars().next()?;
    let _ppid = fields.next()?;
    let pgrp = fields.next()?.parse::<u32>().ok()?;
    Some((state, pgrp))
}

#[cfg(target_os = "linux")]
fn process_group_has_live_member(pgid: u32) -> Option<bool> {
    let entries = std::fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        if let Some((state, pgrp)) = parse_proc_stat_state_and_pgrp(&stat) {
            if pgrp == pgid && !matches!(state, 'Z' | 'X' | 'x') {
                return Some(true);
            }
        }
    }
    Some(false)
}

#[cfg(unix)]
fn process_group_exists(pgid: u32) -> bool {
    match signal_process_group(pgid, 0) {
        Ok(()) => {
            // In minimal containers or PID namespaces where PID 1 may not reap reparented
            // descendants immediately, `kill(-pgid, 0)` still succeeds while only zombies remain.
            // Check `/proc` on Linux so teardown does not hit false timeouts on dead zombies.
            #[cfg(target_os = "linux")]
            if let Some(has_live) = process_group_has_live_member(pgid) {
                return has_live;
            }
            true
        }
        Err(error) if is_missing_process_group_error(&error) => false,
        // EPERM and other errors still prove that the process group exists.
        Err(_) => true,
    }
}

#[cfg(target_os = "linux")]
fn reap_exited_process_group_children(pgid: u32) -> usize {
    let Ok(pgid) = i32::try_from(pgid) else {
        return 0;
    };
    let mut reaped = 0;
    loop {
        let mut status = 0;
        // SAFETY: negative waitpid selects only children in this isolated process group;
        // WNOHANG prevents teardown from blocking on a still-running descendant.
        let pid = unsafe { libc::waitpid(-pgid, &mut status, libc::WNOHANG) };
        if pid <= 0 {
            return reaped;
        }
        reaped += 1;
    }
}

#[cfg(not(target_os = "linux"))]
fn reap_exited_process_group_children(_pgid: u32) -> usize {
    0
}

#[cfg(unix)]
async fn wait_for_process_group_exit(pgid: u32, grace: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        reap_exited_process_group_children(pgid);
        if !process_group_exists(pgid) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn terminate_child_process_tree(
    child: &mut tokio::process::Child,
    grace: Duration,
    context: &'static str,
) {
    #[cfg(unix)]
    {
        if let Some(pid) = child.id() {
            let shutdown_started = tokio::time::Instant::now();
            let mut direct_child_reaped = false;
            match signal_process_group(pid, SIGTERM) {
                Ok(()) => {
                    info!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        grace_ms = grace.as_millis() as u64,
                        "sent SIGTERM to ACP harness process group"
                    );
                }
                Err(e) => {
                    warn!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        error = %e,
                        "failed to send SIGTERM to ACP harness process group"
                    );
                }
            }

            match tokio::time::timeout(grace, child.wait()).await {
                Ok(Ok(status)) => {
                    direct_child_reaped = true;
                    debug!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        ?status,
                        "ACP harness process exited after SIGTERM"
                    );
                }
                Ok(Err(e)) => {
                    warn!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        error = %e,
                        "failed waiting for ACP harness after SIGTERM"
                    );
                }
                Err(_) => {
                    warn!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        grace_ms = grace.as_millis() as u64,
                        "ACP harness process group did not exit after SIGTERM; escalating"
                    );
                }
            }

            let remaining = grace.saturating_sub(shutdown_started.elapsed());
            if wait_for_process_group_exit(pid, remaining).await {
                return;
            }

            warn!(
                target: "nexus_agent::acp",
                pid,
                context,
                grace_ms = grace.as_millis() as u64,
                "ACP harness descendants survived SIGTERM after wrapper exit; escalating process group"
            );

            match signal_process_group(pid, SIGKILL) {
                Ok(()) => {
                    info!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        "sent SIGKILL to ACP harness process group"
                    );
                }
                Err(e) => {
                    warn!(
                        target: "nexus_agent::acp",
                        pid,
                        context,
                        error = %e,
                        "failed to send SIGKILL to ACP harness process group"
                    );
                    let _ = child.start_kill();
                }
            }

            if !direct_child_reaped {
                let _ = child.wait().await;
            }
            if !wait_for_process_group_exit(pid, PROCESS_TREE_REAP_GRACE).await {
                warn!(
                    target: "nexus_agent::acp",
                    pid,
                    context,
                    grace_ms = PROCESS_TREE_REAP_GRACE.as_millis() as u64,
                    "ACP harness process group remained after SIGKILL and bounded reap"
                );
            }
            return;
        }
    }

    #[cfg(not(unix))]
    {
        let _ = context;
        let _ = grace;
    }

    let _ = child.start_kill();
    let _ = child.wait().await;
}

/// This is a retained Child-handle fact, not a PID-only inference. Keep uncertainty when wait or
/// bounded descendant cleanup failed. On non-Unix platforms the owned Child handle is the tree
/// authority used by the existing termination path; no Linux process probe is substituted.
fn owned_child_cleanup_confirmed(child: &mut tokio::process::Child, pgid: Option<u32>) -> bool {
    if !matches!(child.try_wait(), Ok(Some(_))) {
        return false;
    }
    #[cfg(unix)]
    {
        pgid.is_some_and(|pgid| !process_group_exists(pgid))
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
        true
    }
}

#[cfg(unix)]
async fn terminate_lingering_process_group(pgid: u32, grace: Duration, context: &'static str) {
    reap_exited_process_group_children(pgid);
    if !process_group_exists(pgid) {
        return;
    }

    if let Err(e) = signal_process_group(pgid, SIGTERM) {
        if is_missing_process_group_error(&e) {
            return;
        }
        warn!(
            target: "nexus_agent::acp",
            pid = pgid,
            context,
            error = %e,
            "failed to send SIGTERM to lingering ACP harness process group"
        );
    }

    if wait_for_process_group_exit(pgid, grace).await {
        return;
    }

    if let Err(e) = signal_process_group(pgid, SIGKILL) {
        if is_missing_process_group_error(&e) {
            return;
        }
        warn!(
            target: "nexus_agent::acp",
            pid = pgid,
            context,
            error = %e,
            "failed to send SIGKILL to lingering ACP harness process group"
        );
    }

    if !wait_for_process_group_exit(pgid, PROCESS_TREE_REAP_GRACE).await {
        warn!(
            target: "nexus_agent::acp",
            pid = pgid,
            context,
            grace_ms = PROCESS_TREE_REAP_GRACE.as_millis() as u64,
            "lingering ACP harness process group remained after SIGKILL"
        );
    }
}

/// How [`AcpEngine::inject`]'s turn ended — used to branch the post-turn logging/result.
enum TurnEnd {
    /// The canonical ACP turn-end: the `session/prompt` request was answered (carrying a
    /// `StopReason`), or the request errored.
    Response(Result<PromptResponse, agent_client_protocol::Error>),
    /// Turn-end inferred from stream quiescence: content streamed, then no further
    /// `session/update` arrived for the quiescence window. Direct/legacy turns accept any buffered
    /// content. Observed Hermes and compatibility-fallback turns accept this only after a real
    /// renderable harness event; the synthetic accepted-input event is deliberately excluded.
    Quiescent,
    /// The bridge appended an interrupt-and-send replacement prompt, answered the cancelled
    /// request with its exact handoff diagnostic, and then emitted real replacement model output.
    /// The model-output boundary prevents retrying a prompt already present in its context.
    InterruptedPromptHandoff,
    /// Nexus successfully sent `session/cancel` for this locally active turn. ACP cancel is a
    /// notification, so some bridges leave the old `session/prompt` unanswered until a replacement
    /// arrives. This boundary releases local serialization so that replacement can be sent.
    Cancelled,
}

const INTERRUPTED_HANDOFF_DIAGNOSTIC: &str =
    "[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null";
const INTERRUPTED_HANDOFF_MESSAGE: &str =
    "Internal error: [ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null";

fn is_interrupted_prompt_handoff(error: &agent_client_protocol::Error) -> bool {
    (error.message == INTERRUPTED_HANDOFF_MESSAGE && error.data.is_none())
        || (error.message == "Internal error"
            && error.data.as_ref().and_then(serde_json::Value::as_str)
                == Some(INTERRUPTED_HANDOFF_DIAGNOSTIC))
}

/// Resolve once the reply stream has **streamed content and then gone quiet** for `window`.
///
/// Wait until the connection closes (`is_connection_disconnected` becomes true).
async fn wait_for_connection_disconnect(
    activity: &TurnActivity,
    connection_owner: Option<&str>,
) {
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if activity.is_connection_disconnected(connection_owner) {
            return;
        }
        notified.await;
    }
}

/// Waits for the first chunk (any reply content), then watches the activity counter: every new
/// `session/update` resets the window; when a full `window` elapses with no new activity and no
/// pending tool calls, returns `true`. Returns `false` immediately if the ACP connection closes
/// before quiescence is reached.
async fn wait_for_quiescence(
    activity: &TurnActivity,
    window: Duration,
    connection_owner: Option<&str>,
) -> bool {
    // Phase 1: wait until the turn has produced at least one reply chunk. Re-check under the
    // notify-then-check pattern so a chunk or disconnect between checks is never missed.
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if activity.is_connection_disconnected(connection_owner) {
            return false;
        }
        if activity.buffered_len() > 0 {
            break;
        }
        notified.await;
    }

    // Phase 2: idle-watch. Suspend while a tool call of this turn is pending; fail immediately on
    // disconnect; otherwise return true when a full quiet window elapses with no new activity.
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if activity.is_connection_disconnected(connection_owner) {
            return false;
        }
        if activity.has_pending_tool_calls() {
            notified.await;
            continue;
        }
        let before = activity.activity();
        tokio::select! {
            biased;
            () = wait_for_connection_disconnect(activity, connection_owner) => {
                return false;
            }
            () = tokio::time::sleep(window) => {
                if activity.is_connection_disconnected(connection_owner) {
                    return false;
                }
                if activity.activity() == before && !activity.has_pending_tool_calls() {
                    return true;
                }
            }
        }
    }
}

/// Resolve after this turn has produced at least one real renderable harness update and then gone
/// quiet with no pending tool calls. Returns `false` immediately if the connection closes before
/// quiescence completes. Unlike [`wait_for_quiescence`], this ignores synthetic events inserted by
/// Nexus itself.
async fn wait_for_model_quiescence(
    activity: &TurnActivity,
    model_events_before: u64,
    window: Duration,
    connection_owner: Option<&str>,
) -> bool {
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if activity.is_connection_disconnected(connection_owner) {
            return false;
        }
        if activity.model_events() > model_events_before {
            break;
        }
        notified.await;
    }

    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if activity.is_connection_disconnected(connection_owner) {
            return false;
        }
        if activity.has_pending_tool_calls() {
            notified.await;
            continue;
        }
        let before = activity.activity();
        tokio::select! {
            biased;
            () = wait_for_connection_disconnect(activity, connection_owner) => {
                return false;
            }
            () = tokio::time::sleep(window) => {
                if activity.is_connection_disconnected(connection_owner) {
                    return false;
                }
                if activity.activity() == before && !activity.has_pending_tool_calls() {
                    return true;
                }
            }
        }
    }
}

/// Bounded wait for one `_session/steering` RPC response before failing closed as uncertain.
const STEER_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounded grace window after sending `session/cancel` for a timed-out turn so a cooperative ACP
/// bridge can settle its cancelled `session/prompt` response cleanly before `turn_lock` drops.
const TIMEOUT_CANCEL_SETTLE_GRACE: Duration = Duration::from_millis(250);

/// Classification of an outbound ACP prompt against the session's advertised slash commands
/// (`available_commands_update`, T-1852).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpSlashPromptDecision {
    /// Deliver verbatim (ordinary prompt text, or a slash command advertised by the session).
    PassThrough(String),
    /// Unadvertised leading-slash text escaped as plain text (`\/...`) so no ACP bridge parses
    /// or stalls on it as a slash command.
    EscapedPlainText(String),
    /// Bare `/` (with optional whitespace only): refused before writing to ACP so it never
    /// acquires `turn_lock`, stalls the bridge, or backs up queued messages.
    Rejected { reason: String },
}

/// Inspect an outbound ACP prompt before sending it to a headless harness (T-1852).
///
/// - Normal text (including text containing Unix paths later in the message) passes through
///   unchanged.
/// - A bare `/` or `/ ` (only whitespace after `/`) is rejected before wire write.
/// - Text starting with `/` whose first command token matches one of the session's advertised
///   `available_commands` (case-insensitive, ignoring optional leading `/`) passes through
///   verbatim.
/// - Any other leading-slash text (e.g. `/unknownword`, `/ hello`, `/path/to/file`) is escaped
///   as plain text (`\/...`) so ACP bridges never hijack or stall on it as a slash command.
pub fn classify_acp_slash_prompt(
    prompt: &str,
    advertised_commands: Option<&std::collections::BTreeSet<String>>,
) -> AcpSlashPromptDecision {
    let trimmed = prompt.trim_start();
    if !trimmed.starts_with('/') {
        return AcpSlashPromptDecision::PassThrough(prompt.to_string());
    }
    let after_slash = &trimmed[1..];
    if after_slash.trim().is_empty() {
        return AcpSlashPromptDecision::Rejected {
            reason: "Bare '/' is not a valid prompt or advertised ACP slash command; enter a command name or message text.".to_string(),
        };
    }
    if after_slash.chars().next().is_some_and(char::is_whitespace) {
        return AcpSlashPromptDecision::EscapedPlainText(format!("\\{trimmed}"));
    }
    let token = after_slash.split_whitespace().next().unwrap_or("");
    let is_advertised = advertised_commands.is_some_and(|commands| {
        commands.iter().any(|cmd| {
            let normalized = cmd.trim().trim_start_matches('/');
            !normalized.is_empty() && normalized.eq_ignore_ascii_case(token)
        })
    });
    if is_advertised {
        AcpSlashPromptDecision::PassThrough(prompt.to_string())
    } else {
        AcpSlashPromptDecision::EscapedPlainText(format!("\\{trimmed}"))
    }
}

/// Wait until `timeout` elapses with ZERO advancing `turn_progress` ticks (model text/thinking,
/// tool calls, plan updates, compaction progress, or confirmed mid-turn steers). Non-model
/// bookkeeping `session/update`s (`usage_update`, `available_commands_update`, mode/config/info
/// notifications) wake `notify` for quiescence tracking without resetting this deadline, so a
/// wedged turn cannot hold `turn_lock` and back up the queue indefinitely.
///
/// While at least one tool call of the turn is `Pending` or `InProgress` (for example a long
/// build or test suite running silently), the inactivity watchdog is suspended until the last
/// pending tool call completes, fails, or is cleared on disconnect; when it finishes, a fresh
/// `timeout` window starts for the model's follow-up output.
async fn wait_for_inactivity_timeout(activity: &TurnActivity, timeout: Duration) {
    let mut deadline = tokio::time::Instant::now() + timeout;
    let mut last_progress = activity.turn_progress();
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let current = activity.turn_progress();
        if current != last_progress {
            last_progress = current;
            deadline = tokio::time::Instant::now() + timeout;
            continue;
        }
        if activity.has_pending_tool_calls() {
            notified.await;
            last_progress = activity.turn_progress();
            deadline = tokio::time::Instant::now() + timeout;
            continue;
        }
        tokio::select! {
            biased;
            () = notified => {
                let updated = activity.turn_progress();
                if updated != last_progress {
                    last_progress = updated;
                    deadline = tokio::time::Instant::now() + timeout;
                }
            }
            () = tokio::time::sleep_until(deadline) => {
                if activity.turn_progress() == last_progress && !activity.has_pending_tool_calls() {
                    return;
                }
            }
        }
    }
}

/// Best-effort `session/cancel` for a timed-out ACP turn so the bridge stops holding its own
/// session/turn queue behind the wedged prompt before Nexus releases `turn_lock` (T-1852).
/// Follows global lock order `turn_lock -> conn -> model_metadata`.
async fn cancel_timed_out_turn(
    conn_ref: &Arc<AsyncMutex<Option<LiveConn>>>,
    model_metadata: &Arc<Mutex<ModelMetadataCollector>>,
    updates: &Arc<TurnActivity>,
    model_owner: &str,
    acp_session: &str,
) -> bool {
    let cancel_future = async {
        let guard = conn_ref.lock().await;
        let Some(live) = guard.as_ref() else {
            return false;
        };
        if live.model_connection_owner != model_owner {
            return false;
        }
        let session_id = SessionId::new(acp_session.to_string());
        let mut metadata = model_metadata.lock().unwrap();
        let sent = live
            .protocol
            .send_legacy_notification(&live.connection, CancelNotification::new(session_id))
            .is_ok();
        metadata.cancel_prompt(model_owner, acp_session);
        updates.reset_block_ids();
        sent
    };
    tokio::time::timeout(TIMEOUT_CANCEL_SETTLE_GRACE, cancel_future)
        .await
        .unwrap_or(false)
}

/// Single-resolution wrapper around `prompt_turn.block_task()`.
///
/// Clears and drops the underlying future the instant it returns `Poll::Ready`, so post-timeout
/// settle waits can never re-poll an already-completed `async fn` (for example when a turn times
/// out during `steer_via_prompt` draining or post-response quiescence waiting).
struct TrackedPromptFuture<F> {
    inner: Option<std::pin::Pin<Box<F>>>,
}

impl<F: std::future::Future> TrackedPromptFuture<F> {
    fn new(fut: F) -> Self {
        Self {
            inner: Some(Box::pin(fut)),
        }
    }

    fn is_pending(&self) -> bool {
        self.inner.is_some()
    }

    async fn settle_if_pending(&mut self, grace: Duration) {
        if let Some(inner) = self.inner.take() {
            let _ = tokio::time::timeout(grace, inner).await;
        }
    }
}

impl<F: std::future::Future> std::future::Future for TrackedPromptFuture<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let Some(inner) = self.inner.as_mut() else {
            return std::task::Poll::Pending;
        };
        match inner.as_mut().poll(cx) {
            std::task::Poll::Ready(output) => {
                self.inner = None;
                std::task::Poll::Ready(output)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Wait until Hermes promotes the exact prompt from its private busy-session queue into a real
/// follow-up turn. Hermes 0.17 emits that promotion as a `UserMessageChunk` immediately before it
/// recursively invokes the model. The returned counter is the model-event boundary captured when
/// that echo arrived, so events from the older turn can never settle the promoted prompt.
/// Returns `None` immediately if the ACP connection disconnects before promotion arrives.
async fn wait_for_prompt_promotion(
    activity: &TurnActivity,
    expected_prompt: &str,
    connection_owner: Option<&str>,
) -> Option<u64> {
    loop {
        let notified = activity.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(model_events_before) = activity.prompt_promotion_boundary(expected_prompt) {
            return Some(model_events_before);
        }
        if activity.is_connection_disconnected(connection_owner) {
            return None;
        }
        notified.await;
    }
}

/// Wait until the ACP update stream remains unchanged for a complete window.
///
/// Unlike turn quiescence this intentionally does not require a first event: a resumed session
/// with no replay still crosses one bounded quiet interval, while any late replay resets it.
async fn wait_for_activity_quiescence(activity: &TurnActivity, window: Duration) {
    loop {
        let before = activity.activity();
        tokio::time::sleep(window).await;
        if activity.activity() == before {
            return;
        }
    }
}

/// The exact subprocess to spawn for a harness: program + args + working directory.
///
/// Built by the per-harness adapters (see [`super::claude`] and the codex adapter in `nexus-harness-codex`) and consumed
/// by [`AcpEngine::spawn_and_initialize`]. Captured as owned data so it is cheap to clone and
/// log, and so the spawn site stays harness-agnostic.
#[derive(Debug, Clone, Default)]
pub struct HarnessCommand {
    /// Program to exec (e.g. `npx`, `node`, or `claude` for the stream-json fallback).
    pub program: String,
    /// Arguments, in order (e.g. the ACP adapter entrypoint/package).
    pub args: Vec<String>,
    /// Working directory for the child (`None` = inherit the daemon's cwd).
    pub cwd: Option<String>,
    /// Extra environment variables to set on the child, on top of the inherited parent env. Empty
    /// for real harnesses; the hermetic tests use it to script the fake harness's reply per-child
    /// (e.g. `FAKE_ACP_REPLY=envelope`) without touching the process-global env — so parallel tests
    /// never race on a shared env var.
    pub env: Vec<(String, String)>,
}

impl HarnessCommand {
    /// Prefer a user-managed bridge. Otherwise use the matching runtime's standalone
    /// ESM entrypoint, executed by Node from the launch context, never by npx.
    pub fn external_bridge(
        harness: &str,
        binary: &str,
        cwd: Option<&std::path::Path>,
        env: &[(String, String)],
    ) -> Result<Self, String> {
        use nexus_harness_core::{
            native_acp_adapter_names, resolve_executable_in_context, NativeProcessPlatform,
        };
        let names = native_acp_adapter_names(binary, NativeProcessPlatform::current());
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        let (program, args) = match resolve_executable_in_context(binary, &names, &[], cwd, env) {
            Ok(path) => (path, Vec::new()),
            Err(_) => {
                let script = nexus_common::acp_bundle::bridge(harness)?.ok_or_else(|| {
                    format!("{binary} was not found on PATH or in the Nexus runtime; install the matching runtime or set NEXUS_{}_ACP_CMD", harness.to_ascii_uppercase())
                })?;
                let node = if cfg!(windows) { "node.exe" } else { "node" };
                let path = resolve_executable_in_context("Node.js 22+", &[node], &[], cwd, env)?;
                (path, vec![script.display().to_string()])
            }
        };
        Ok(Self {
            program: program.display().to_string(),
            args,
            cwd: cwd.map(|p| p.display().to_string()),
            ..Default::default()
        })
    }

    /// A readable one-line preview (program + args) for logs — never the env.
    fn preview(&self) -> String {
        format!("{} {}", self.program, self.args.join(" "))
    }
}

/// Capture the origin together with the resolved program: an explicit ACP command may be an
/// arbitrary bridge and must never be probed as though it were the native harness CLI.
pub struct NativeAcpLaunch {
    pub command: HarnessCommand,
    integrated: bool,
}

/// Single-sentence guidance returned when an installed OpenCode CLI predates ACP support.
pub const OPENCODE_ACP_UPGRADE_MESSAGE: &str = "Installed OpenCode is too old to support ACP; update OpenCode (for example, `opencode upgrade` or `npm install -g @opencode/cli`) and try again.";

fn opencode_missing_acp_in_output(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if !lower.contains("acp") {
        return false;
    }
    [
        "unknown command",
        "unknown subcommand",
        "unknown argument",
        "unknown option",
        "unrecognized command",
        "unrecognized subcommand",
        "unrecognized argument",
        "invalid command",
        "invalid subcommand",
        "unexpected argument",
        "no such command",
        "not a valid command",
        "command not found",
        "does not support",
        "not supported",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn opencode_help_lacks_acp(text: &str) -> bool {
    if opencode_missing_acp_in_output(text) {
        return true;
    }
    let lower = text.to_ascii_lowercase();
    let looks_like_usage = lower.contains("usage:")
        || lower.contains("\nusage\n")
        || lower.contains("commands:")
        || lower.contains("available commands")
        || lower.contains("subcommands:")
        || lower.contains("flags:");
    looks_like_usage && !lower.contains("opencode acp") && !lower.contains("agent client protocol")
}

#[cfg(unix)]
struct ProbeProcessGroupGuard(Option<u32>);

#[cfg(unix)]
impl Drop for ProbeProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            // SAFETY: child leads its own process group (`process_group(0)`).
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
}

async fn probe_opencode_lacks_acp(engine: &AcpEngine, cmd: &HarnessCommand) -> bool {
    use tokio::io::AsyncReadExt;

    let mut probe = engine.cli_probe(&cmd.program, cmd);
    probe
        .args(["acp", "--help"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    probe.process_group(0);
    #[cfg(windows)]
    probe.creation_flags(0x0800_0000);

    let Ok(mut child) = probe.spawn() else {
        return false;
    };
    #[cfg(unix)]
    let mut group_guard = ProbeProcessGroupGuard(child.id());

    let Some(stdout_pipe) = child.stdout.take() else {
        let _ = child.kill().await;
        return false;
    };
    let Some(stderr_pipe) = child.stderr.take() else {
        let _ = child.kill().await;
        return false;
    };
    let mut stdout = stdout_pipe.take(8192);
    let mut stderr = stderr_pipe.take(8192);
    let mut out = Vec::new();
    let mut err = Vec::new();
    let res = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::try_join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        )
    })
    .await;
    let Ok(Ok(_)) = res else {
        let _ = child.kill().await;
        return false;
    };
    #[cfg(unix)]
    {
        group_guard.0 = None;
    }

    let mut combined = String::from_utf8_lossy(&out).into_owned();
    if !err.is_empty() {
        if !combined.is_empty() {
            combined.push('\n');
        }
        combined.push_str(&String::from_utf8_lossy(&err));
    }
    opencode_help_lacks_acp(&combined)
}

impl NativeAcpLaunch {
    pub fn explicit(command: HarnessCommand) -> Self {
        Self {
            command,
            integrated: false,
        }
    }

    pub fn resolve(
        cwd: Option<&std::path::Path>,
        env: &[(String, String)],
        cmd_key: &str,
        args_key: &str,
        default_args: &[&str],
        native_program: impl FnOnce() -> Result<String, String>,
    ) -> Result<Self, String> {
        let (program, args, integrated) = match nexus_harness_core::resolve_acp_cmd_override(
            cmd_key,
            args_key,
            default_args,
            env,
        ) {
            Some((program, args)) => (program, args, false),
            None => (
                native_program()?,
                default_args.iter().map(|s| s.to_string()).collect(),
                true,
            ),
        };
        Ok(Self {
            command: HarnessCommand {
                program,
                args,
                cwd: cwd.map(|p| p.to_string_lossy().into_owned()),
                ..Default::default()
            },
            integrated,
        })
    }

    pub async fn spawn(&self, engine: &AcpEngine) -> Result<(), NexusError> {
        if self.integrated {
            let harness = engine.harness.as_ref().ok_or_else(|| {
                NexusError::Adapter("integrated ACP requires a harness identity".into())
            })?;
            let probe = engine.cli_probe(&self.command.program, &self.command);
            if let Err(err) = nexus_common::acp_bundle::check_native(harness.as_str(), probe).await {
                if harness.as_str() == "opencode"
                    && self.command.args.first().map(String::as_str) == Some("acp")
                    && probe_opencode_lacks_acp(engine, &self.command).await
                {
                    return Err(NexusError::PreconditionFailed {
                        message: OPENCODE_ACP_UPGRADE_MESSAGE.to_string(),
                        current_revision: None,
                    });
                }
                return Err(NexusError::Adapter(err));
            }
        }
        engine.spawn_and_initialize(&self.command).await
    }
}

/// Explicit trusted permission to execute same-process workspace bootstrap. This does not
/// remove existing process credentials, configuration or user hooks, and is not a sandbox.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AcpSessionCreation {
    #[default]
    Deny,
    RestrictedWorkspace,
}

impl AcpSessionCreation {
    /// Trusted daemon setting, never a request field. Invalid values must be surfaced by composition.
    pub fn parse_setting(value: Option<&str>) -> Result<Self, &'static str> {
        match value {
            None | Some("deny") => Ok(Self::Deny),
            Some("restricted-workspace") => Ok(Self::RestrictedWorkspace),
            _ => Err("NEXUS_ACP_SESSION_CREATION must be deny or restricted-workspace"),
        }
    }
}

/// Trusted daemon enrollment for one ACP runtime (`T-341` / `T-65` seam). Native session IDs,
/// metadata and child environment never supply this authority. Every port is bound to the captured
/// agent by the host; cloning the context preserves that exact runtime's hook scope.
#[derive(Clone)]
pub struct AcpHookContext {
    pub agent_id: nexus_contracts::AgentId,
    pub runtime_id: nexus_contracts::SessionId,
    pub record_port: Arc<dyn nexus_harness_core::HookRecordPort>,
    pub permission_port: Option<Arc<dyn nexus_harness_core::HookDecisionPort>>,
}

impl AcpHookContext {
    fn has_authority(&self) -> bool {
        !self.agent_id.0.trim().is_empty() && !self.runtime_id.0.trim().is_empty()
    }
}

impl std::fmt::Debug for AcpHookContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Ports may contain credentials or request bodies; debug output is deliberately opaque.
        formatter.write_str("AcpHookContext { .. }")
    }
}

/// Captured per-launch working directory, identity environment and primary-session setup.
/// Legacy primary new/load builders may inject Nexus MCP identity from these bus fields.
/// Public secondary creation never invokes those builders or copies session_meta/env.
#[derive(Debug, Clone, Default)]
pub struct LaunchCtx {
    /// Trusted, per-runtime hook enrollment, absent on unowned/raw adapter launches.
    pub hook_context: Option<AcpHookContext>,
    /// Trusted factory metadata, never selected from child env/session metadata.
    pub native_authentication: AcpNativeAuthPolicy,
    /// Working directory for the harness.
    pub cwd: Option<String>,
    /// Explicit trusted opt-in to same-process creation in the configured workspace.
    /// This authorizes existing workspace bootstrap; it is not a filesystem sandbox.
    pub acp_session_creation: AcpSessionCreation,
    /// Extra env applied to the child on top of the inherited parent env (the agent's identity:
    /// `NEXUS_NAME`/`NEXUS_CLIENT_KEY`/`NEXUS_PROJECT`/`NEXUS_AGENT` + a `PATH` with the `nexus`
    /// binary). The bus how-to is delivered separately as the installed `nexus-bus` **skill** (see
    /// [`crate::adapter::skill`]) — each adapter installs it into its own harness's skills dir.
    pub env: Vec<(String, String)>,
    /// Agent name for the `nexus mcp --as <name>` stdio server injected into ACP session setup.
    /// When `None`, no MCP server is injected (e.g. test-harness or admin-spawn paths).
    pub bus_name: Option<String>,
    /// Project scope for the `nexus mcp --project <project>` arg.
    pub bus_project: Option<String>,
    /// Verified runtime client key for the `nexus mcp --client-key <key>` arg.
    pub bus_client_key: Option<String>,
    /// Harness token for the `nexus mcp --agent <agent>` arg.
    pub bus_agent: Option<String>,
    /// When `true`, ACP session setup does NOT inject the stdio `nexus-bus` MCP server, even when
    /// the bus identity is present. Set by the OpenCode and Hermes adapters:
    /// opencode REJECTS a stdio MCP server in `session/new` (`-32602 Invalid params` → the session
    /// never opens, so the agent never comes online) and instead reads its MCP from OpenCode config
    /// supplied outside ACP (`OPENCODE_CONFIG_CONTENT` for ACP and headed launches).
    /// claude/codex leave this `false` and keep getting the bus over ACP. Default
    /// `false` (inject) for backward-compatible behavior.
    pub suppress_acp_mcp: bool,
    /// Use the reconnecting Hub proxy even when the ACP client supports HTTP.
    pub prefer_hub_proxy: bool,
    /// Captured prepared-factory reporting; absent for legacy/unobserved launches.
    pub model_reporting: Option<super::AdapterModelReporting>,
    /// Last validated configured model for this exact native resume root. Adapters
    /// may use it only during resume and must verify fresh native confirmation.
    pub resume_configured_model: Option<super::ResumeConfiguredModel>,
    /// Provider-specific launch configuration for both fresh and resumed ACP sessions. This
    /// carries only per-launch additions; it never grants permission to write project settings.
    /// Bootstrap augmentation accepts inline object settings, not settings-file path
    /// strings. Provider user/project files stay in their original settings sources.
    pub session_meta: Option<serde_json::Map<String, serde_json::Value>>,
    /// Optional systemd `MemoryHigh` / `MemoryMax` / `TasksMax` scope limits applied when spawning
    /// the ACP child.
    pub memory_limits: nexus_common::ScopeMemoryLimits,
    /// Ambient environment variable names explicitly removed before applying `env` (for example,
    /// `GOMEMLIMIT` when an agent is configured with `mode: "none"`).
    pub env_remove: Vec<String>,
    /// Optional scoped MCP Hub launch config replacing the legacy `nexus-bus` stdio server with
    /// a single `"nexus"` MCP entry (HTTP when `mcpCapabilities.http` is advertised, else `mcp-proxy`).
    pub mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
    /// Extra workspace directories granted to the harness alongside `cwd` (for example,
    /// Antigravity `--add-dir` targets preserved across headed -> headless mode switches).
    pub extra_workspace_dirs: Vec<String>,
    /// Optional initial ACP session/approval mode (e.g. `"auto"`, `"plan"`, `"accept-edits"`)
    /// carried across launches, resumes, and headed <-> headless mode switches. It may list several
    /// `|`-separated candidate ids (the agent's default approval mode, T-1234); the engine applies
    /// the first one the session advertises after every open, load and resume.
    pub initial_session_mode: Option<String>,
    /// Optional resolved per-agent launch configuration (`T-1103`) supplied by the Lens Nexus
    /// plugin or CLI (settings, custom non-Hub MCP servers, Hub grants, and launch-local skills).
    pub launch_config: Option<nexus_contracts::LaunchConfig>,
    /// Optional opaque account reference (`acc_<ulid>`) resolved from the daemon's neutral
    /// `account_bindings` projection at launch/revive/restart (T-1310).
    pub account_ref: Option<String>,
    /// Optional per-agent expected account handle/email verified via bounded vendor CLI probe
    /// prior to opening or resuming a harness session (T-1310, replaces global env policy).
    pub expected_account: Option<String>,
}

/// Per-turn streaming state, shared between the SDK notification handler and [`AcpEngine::inject`].
///
/// It holds the captured reply chunks **and** an activity signal so direct/legacy `inject` can
/// detect turn-end two ways:
///  1. the canonical ACP signal — the `session/prompt` response's `StopReason` (handled in
///     `inject` directly via `block_task`), and
///  2. **stream quiescence** — some real `codex-acp` builds stream the reply (and trailing
///     `usage_update`s) but then go idle **without ever sending the prompt response**
///     (confirmed live: the turn finishes, the bridge sits at 0% CPU, but `session/prompt` is left
///     unanswered forever). For those, "no further `session/update` for a quiet window after
///     content arrived" is the de-facto direct-session turn-end. Durable bus injection requires
///     the canonical prompt response instead. `last_activity` + `notify` let the compatibility
///     path watch for quiescence without polling a lock in a hot loop.
struct TurnActivity {
    /// The ordered, translated stream events captured so far this turn — the **full** ACP stream
    /// (text, thinking, tool calls, plans, available commands), not just the reply text. Each is a
    /// [`StreamEvent`] the daemon relays as a tagged `agent.update`.
    buffer: Mutex<Vec<StreamEvent>>,
    /// Bumped on **every** incoming `session/update` (renderable or not — a trailing `usage_update`
    /// still means the bridge is alive and the turn is not yet quiescent). Read by `inject` to know
    /// whether the stream advanced during a quiescence window.
    activity: std::sync::atomic::AtomicU64,
    /// Bumped ONLY on genuine model/turn progress (assistant text/thinking, tool calls, plans,
    /// compaction progress, or confirmed mid-turn steers). Read by [`wait_for_inactivity_timeout`]
    /// so non-model bookkeeping updates (`usage_update`, `available_commands_update`, mode/config)
    /// cannot reset the 600s inactivity deadline indefinitely on a wedged turn (T-1852).
    turn_progress: std::sync::atomic::AtomicU64,
    /// Number of renderable events that arrived from the harness. Synthetic accepted-input
    /// events use [`Self::push_event`] directly and do not increment this counter.
    model_events: std::sync::atomic::AtomicU64,
    /// Non-rendered ACP user echoes observed during this turn. Hermes emits the exact queued prompt
    /// as a `UserMessageChunk` when it leaves the process-private busy queue and enters the next
    /// model turn. Keep the model-event counter from that instant so later output is causally tied
    /// to the promoted prompt even if the waiter wakes after several notifications were dispatched.
    prompt_promotions: Mutex<Vec<(String, u64)>>,
    /// Pulsed alongside `activity` so a waiting `inject` wakes promptly on new stream traffic
    /// instead of sleeping out the whole window every time.
    notify: tokio::sync::Notify,
    /// Optional LIVE sink: when a turn is being relayed in realtime, each normalized renderable
    /// [`StreamEvent`] is sent here AS IT ARRIVES (in addition to buffering), so the caller can
    /// emit bounded `agent.update` deltas instead of waiting for turn-end. A provider text update
    /// may normalize into multiple deltas; other renderable updates remain one event. This is the
    /// realtime streaming path (AionUi `responseStream` model); the buffer remains for quiescence
    /// detection and a non-live fallback. Set per turn via `install_live`, dropped via
    /// `clear_live`.
    live: Mutex<LiveRelay>,
    /// Per-turn block ID tracker stamping one stable `itemId` across every chunk of a contiguous
    /// assistant text or reasoning block. Reset on turn start, turn end, error, cancel, and prompt
    /// promotion boundaries.
    block_ids: Mutex<nexus_acp_stream::AcpBlockIdTracker>,
    /// Slash-command names the live session last advertised through ACP
    /// `available_commands_update`. `None` until the first advertisement on this connection.
    /// Native commands such as `/compact` are sent only when advertised, so they never reach a
    /// harness that would read them as ordinary model text.
    advertised_commands: Mutex<Option<std::collections::BTreeSet<String>>>,
    /// Harness identity for adapter-specific ACP compatibility normalization (e.g. codex-acp
    /// compaction sentinels).
    harness: Option<HarnessId>,
    /// Keyed compaction episode tracking for ACP bridges that emit synthetic compaction notices
    /// instead of a native compaction notification.
    compaction: Mutex<AcpCompactionState>,
    /// Most recent observed context window usage (`usage.used`) and monotonic update sequence so
    /// manual ACP compactions can report before/after context size when the harness emits it.
    last_context_used_tokens: Mutex<(Option<u64>, u64)>,
    /// In-flight ACP tool calls (`Pending` / `InProgress`) scoped to the active connection and
    /// active turn so long-running silent commands suspend inactivity/quiescence waits until they
    /// finish, turn scope ends, or the connection disconnects.
    pending_tool_calls: Mutex<PendingToolCallScope>,
}

const MAX_REMEMBERED_PRIOR_TOOL_CALLS: usize = 512;

#[derive(Debug, Default)]
struct PendingToolCallScope {
    connection_owner: Option<String>,
    disconnected: bool,
    next_turn_token: u64,
    active_turn_token: Option<u64>,
    pending_ids: HashSet<String>,
    current_turn_ids: HashSet<String>,
    prior_turn_ids: HashSet<String>,
    prior_turn_order: std::collections::VecDeque<String>,
}

impl PendingToolCallScope {
    fn retire_id(&mut self, id: String) {
        if self.prior_turn_ids.insert(id.clone()) {
            self.prior_turn_order.push_back(id);
            while self.prior_turn_order.len() > MAX_REMEMBERED_PRIOR_TOOL_CALLS {
                if let Some(oldest) = self.prior_turn_order.pop_front() {
                    self.prior_turn_ids.remove(&oldest);
                }
            }
        }
    }

    fn retire_current_turn(&mut self) {
        for id in self.current_turn_ids.drain().collect::<Vec<_>>() {
            self.retire_id(id);
        }
        for id in self.pending_ids.drain().collect::<Vec<_>>() {
            self.retire_id(id);
        }
    }
}

/// RAII scope bounding pending tool-call tracking to one active turn on a live connection.
/// Bound to an exact monotonic turn token so a stale guard drop can never clear a newer turn,
/// and retires all tool IDs seen in the ending turn so late updates cannot leak into the next turn.
struct PendingToolTurnGuard {
    updates: Arc<TurnActivity>,
    token: u64,
}

impl Drop for PendingToolTurnGuard {
    fn drop(&mut self) {
        self.updates.end_turn_scope(self.token);
    }
}

const CODEX_ACP_COMPACTION_SOURCE: &str = "codex-acp";
const CODEX_ACP_COMPACTION_SENTINEL: &str =
    "*Context compacted to fit the model's context window.*";
const CODEX_ACP_COMPACTION_DEDUP_WINDOW: Duration = Duration::from_secs(5);

struct ManualCompactionEpisode {
    operation_id: String,
    source: String,
    started_at_ms: u64,
    started_emitted: bool,
    pre_tokens: Option<u64>,
    pre_usage_seq: u64,
}

#[derive(Default)]
struct AcpCompactionState {
    manual: Option<ManualCompactionEpisode>,
    last_ended_at: Option<std::time::Instant>,
}

struct ManualCompactionGuard<'a> {
    updates: &'a TurnActivity,
    armed: bool,
    detail: Option<String>,
}

impl<'a> ManualCompactionGuard<'a> {
    fn arm(updates: &'a TurnActivity, source: impl Into<String>) -> Self {
        updates.arm_manual_compaction(source.into());
        Self {
            updates,
            armed: true,
            detail: None,
        }
    }

    fn emit_started(&self) {
        self.updates.emit_armed_manual_compaction_started();
    }

    fn complete(&mut self, fallback_post_tokens: Option<u64>) {
        self.armed = false;
        self.updates.complete_manual_compaction(fallback_post_tokens);
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.updates.disarm_manual_compaction();
    }

    fn set_detail(&mut self, detail: impl Into<String>) {
        self.detail = Some(detail.into());
    }
}

impl Drop for ManualCompactionGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.updates
                .clear_unfinished_manual_compaction(self.detail.as_deref());
        }
    }
}

fn unix_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Item forwarded by [`AcpEngine`] when an ACP agent emits unsolicited `session/update`
/// notifications outside any active `session/prompt` turn (e.g. self-started background task
/// completions or reminders).
#[derive(Debug, Clone)]
pub enum UnsolicitedRelayItem {
    /// A translated, block-ID-stamped stream event arriving while no prompted turn owns the lane.
    Event(StreamEvent),
    /// Program-level completion signal (e.g. `SessionUpdate::UsageUpdate`) indicating an open
    /// unsolicited turn finished cleanly.
    ProgramEnd,
    /// Sent atomically when a new prompted turn takes ownership of the live relay, instructing
    /// the unsolicited relay to flush and seal any open self-started turn (marked incomplete)
    /// before releasing the session's FIFO projection slot.
    SealBeforePrompt,
}

/// Grace window after a cancelled prompt during which trailing `session/update` notifications
/// are attributed as late-after-end rather than starting a brand-new self-started turn.
const POST_CANCEL_LATE_GRACE: std::time::Duration = std::time::Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LiveRelayToken(u64);

#[derive(Default)]
struct LiveRelay {
    next_id: u64,
    owner: Option<LiveRelayToken>,
    sender: Option<tokio::sync::mpsc::UnboundedSender<StreamEvent>>,
    unsolicited_sender: Option<tokio::sync::mpsc::UnboundedSender<UnsolicitedRelayItem>>,
    strict_suppressed: bool,
    last_cancelled_at: Option<std::time::Instant>,
}

impl LiveRelay {
    fn install_owned(
        &mut self,
    ) -> (
        LiveRelayToken,
        tokio::sync::mpsc::UnboundedReceiver<StreamEvent>,
    ) {
        if let Some(utx) = self.unsolicited_sender.as_ref() {
            let _ = utx.send(UnsolicitedRelayItem::SealBeforePrompt);
        }
        self.last_cancelled_at = None;
        self.next_id = self.next_id.wrapping_add(1);
        let token = LiveRelayToken(self.next_id);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.owner = Some(token);
        self.sender = Some(tx);
        (token, rx)
    }

    fn install_unsolicited(
        &mut self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<UnsolicitedRelayItem> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.unsolicited_sender = Some(tx);
        rx
    }

    fn clear_unsolicited(&mut self) {
        self.unsolicited_sender = None;
    }

    fn mark_cancelled(&mut self) {
        self.last_cancelled_at = Some(std::time::Instant::now());
    }

    fn within_post_cancel_grace(&self) -> bool {
        self.last_cancelled_at
            .is_some_and(|at| at.elapsed() < POST_CANCEL_LATE_GRACE)
    }

    fn clear_owned(&mut self, token: LiveRelayToken) -> bool {
        if self.owner == Some(token) {
            self.owner = None;
            self.sender = None;
            true
        } else {
            false
        }
    }
}

struct LiveRelayGuard {
    updates: Arc<TurnActivity>,
    token: LiveRelayToken,
}

impl Drop for LiveRelayGuard {
    fn drop(&mut self) {
        self.updates.clear_live_owned(self.token);
    }
}

struct StrictBufferGuard<'a>(&'a TurnActivity);

impl Drop for StrictBufferGuard<'_> {
    fn drop(&mut self) {
        // Clear unreturned output on failure/cancellation before the turn lock is released.
        self.0.reset_buffer();
        self.0.live.lock().unwrap().strict_suppressed = false;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolCallObservation {
    Accepted,
    StalePriorTurn,
}

impl TurnActivity {
    fn new() -> Self {
        Self::for_harness(None)
    }

    fn for_harness(harness: Option<HarnessId>) -> Self {
        Self {
            buffer: Mutex::new(Vec::new()),
            activity: std::sync::atomic::AtomicU64::new(0),
            turn_progress: std::sync::atomic::AtomicU64::new(0),
            model_events: std::sync::atomic::AtomicU64::new(0),
            prompt_promotions: Mutex::new(Vec::new()),
            notify: tokio::sync::Notify::new(),
            live: Mutex::new(LiveRelay::default()),
            block_ids: Mutex::new(nexus_acp_stream::AcpBlockIdTracker::new()),
            advertised_commands: Mutex::new(None),
            harness,
            compaction: Mutex::new(AcpCompactionState::default()),
            last_context_used_tokens: Mutex::new((None, 0)),
            pending_tool_calls: Mutex::new(PendingToolCallScope::default()),
        }
    }

    fn begin_connection(&self, connection_owner: &str) {
        let mut scope = self.pending_tool_calls.lock().unwrap();
        scope.connection_owner = Some(connection_owner.to_string());
        scope.disconnected = false;
        scope.active_turn_token = None;
        scope.pending_ids.clear();
        scope.current_turn_ids.clear();
        scope.prior_turn_ids.clear();
        scope.prior_turn_order.clear();
        drop(scope);
        self.notify.notify_waiters();
    }

    fn disconnect_connection(&self, connection_owner: &str) {
        let mut scope = self.pending_tool_calls.lock().unwrap();
        if scope.connection_owner.is_none()
            || scope.connection_owner.as_deref() == Some(connection_owner)
        {
            scope.disconnected = true;
            scope.active_turn_token = None;
            scope.retire_current_turn();
            drop(scope);
            self.notify.notify_waiters();
        }
    }

    fn is_connection_disconnected(&self, connection_owner: Option<&str>) -> bool {
        let scope = self.pending_tool_calls.lock().unwrap();
        if scope.disconnected {
            return true;
        }
        if let Some(expected) = connection_owner {
            if let Some(current) = scope.connection_owner.as_deref() {
                return current != expected;
            }
        }
        false
    }

    fn begin_turn_scope(self: &Arc<Self>, connection_owner: Option<&str>) -> PendingToolTurnGuard {
        let mut scope = self.pending_tool_calls.lock().unwrap();
        scope.retire_current_turn();
        let owner_matches = match (connection_owner, scope.connection_owner.as_deref()) {
            (Some(expected), Some(current)) => expected == current,
            _ => true,
        };
        scope.next_turn_token = scope.next_turn_token.wrapping_add(1).max(1);
        let token = scope.next_turn_token;
        scope.active_turn_token = if !scope.disconnected && owner_matches {
            Some(token)
        } else {
            None
        };
        drop(scope);
        self.notify.notify_waiters();
        PendingToolTurnGuard {
            updates: Arc::clone(self),
            token,
        }
    }

    fn end_turn_scope(&self, token: u64) {
        let mut scope = self.pending_tool_calls.lock().unwrap();
        if scope.active_turn_token != Some(token) {
            return;
        }
        let had_pending = !scope.pending_ids.is_empty();
        scope.active_turn_token = None;
        scope.retire_current_turn();
        drop(scope);
        if had_pending {
            self.notify.notify_waiters();
        }
    }

    fn has_pending_tool_calls(&self) -> bool {
        let scope = self.pending_tool_calls.lock().unwrap();
        !scope.disconnected && !scope.pending_ids.is_empty()
    }

    fn clear_pending_tool_calls(&self) {
        let mut scope = self.pending_tool_calls.lock().unwrap();
        let had_pending = !scope.pending_ids.is_empty();
        if had_pending || !scope.current_turn_ids.is_empty() {
            scope.retire_current_turn();
            drop(scope);
            if had_pending {
                self.notify.notify_waiters();
            }
        }
    }

    fn observe_tool_call_status(
        &self,
        connection_owner: Option<&str>,
        update: &SessionUpdate,
    ) -> ToolCallObservation {
        let (raw_id, status) = match update {
            SessionUpdate::ToolCall(tc) => (tc.tool_call_id.0.as_ref(), Some(tc.status)),
            SessionUpdate::ToolCallUpdate(tcu) => {
                (tcu.tool_call_id.0.as_ref(), tcu.fields.status)
            }
            _ => return ToolCallObservation::Accepted,
        };
        let id = raw_id.trim();
        if id.is_empty() {
            return ToolCallObservation::Accepted;
        }
        let (changed, observation) = {
            let mut scope = self.pending_tool_calls.lock().unwrap();
            let owner_matches = match (connection_owner, scope.connection_owner.as_deref()) {
                (Some(incoming), Some(current)) => incoming == current,
                _ => true,
            };
            if !owner_matches {
                (false, ToolCallObservation::StalePriorTurn)
            } else if scope.disconnected {
                (false, ToolCallObservation::Accepted)
            } else {
                let can_track =
                    scope.active_turn_token.is_some() || scope.connection_owner.is_none();
                if !can_track {
                    // Inter-turn stray update on an idle connection: retire ID so a late
                    // continuation cannot leak into the next turn, while keeping unsolicited
                    // post-turn lifecycle handling intact.
                    scope.retire_id(id.to_string());
                    (false, ToolCallObservation::Accepted)
                } else if scope.prior_turn_ids.contains(id) {
                    // Reject late ToolCall / ToolCallUpdate belonging to a prior turn's ID so it
                    // cannot suspend, advance progress/quiescence, or leak output into the active turn.
                    (false, ToolCallObservation::StalePriorTurn)
                } else {
                    if scope.current_turn_ids.len() < MAX_REMEMBERED_PRIOR_TOOL_CALLS {
                        scope.current_turn_ids.insert(id.to_string());
                    }
                    let changed = match status {
                        Some(ToolCallStatus::Pending | ToolCallStatus::InProgress) => {
                            scope.pending_ids.len() < MAX_TRACKED_ACP_PENDING_TOOL_CALLS
                                && scope.pending_ids.insert(id.to_string())
                        }
                        Some(ToolCallStatus::Completed | ToolCallStatus::Failed) => {
                            scope.pending_ids.remove(id)
                        }
                        _ => false,
                    };
                    (changed, ToolCallObservation::Accepted)
                }
            }
        };
        if changed {
            self.notify.notify_waiters();
        }
        observation
    }

    fn is_codex_acp(&self) -> bool {
        self.harness.as_ref().is_some_and(|h| h.as_str() == "codex")
    }

    fn manual_compaction_source(&self) -> String {
        if self.is_codex_acp() {
            CODEX_ACP_COMPACTION_SOURCE.to_string()
        } else {
            format!(
                "{}-acp",
                self.harness
                    .as_ref()
                    .map(|h| h.as_str())
                    .unwrap_or("headless")
            )
        }
    }

    fn record_context_used_tokens(&self, tokens: u64) {
        let mut slot = self.last_context_used_tokens.lock().unwrap();
        slot.0 = Some(tokens);
        slot.1 = slot.1.saturating_add(1);
    }

    fn current_context_usage(&self) -> (Option<u64>, u64) {
        *self.last_context_used_tokens.lock().unwrap()
    }

    fn arm_manual_compaction(&self, source: String) {
        let (pre_tokens, pre_usage_seq) = self.current_context_usage();
        let mut state = self.compaction.lock().unwrap();
        state.last_ended_at = None;
        state.manual = Some(ManualCompactionEpisode {
            operation_id: format!("{source}-{}", uuid::Uuid::new_v4().simple()),
            source,
            started_at_ms: unix_timestamp_ms(),
            started_emitted: false,
            pre_tokens,
            pre_usage_seq,
        });
    }

    fn emit_armed_manual_compaction_started(&self) {
        let event = {
            let mut state = self.compaction.lock().unwrap();
            let Some(ep) = state.manual.as_mut() else {
                return;
            };
            if ep.started_emitted {
                return;
            }
            ep.started_emitted = true;
            let mut data = serde_json::json!({
                "operationId": ep.operation_id,
                "phase": "started",
                "source": ep.source,
                "trigger": "manual",
                "startedAt": ep.started_at_ms,
            });
            if let Some(pre) = ep.pre_tokens {
                data["preTokens"] = serde_json::json!(pre);
            }
            StreamEvent {
                kind: nexus_contracts::AgentUpdateKind::Compaction,
                data,
            }
        };
        self.reset_block_ids();
        self.push_event(event);
    }

    fn complete_manual_compaction(&self, fallback_post_tokens: Option<u64>) {
        let ended_at_ms = unix_timestamp_ms();
        let (latest_tokens, latest_seq) = self.current_context_usage();
        let event = {
            let mut state = self.compaction.lock().unwrap();
            let Some(ep) = state.manual.take() else {
                return;
            };
            if !ep.started_emitted {
                return;
            }
            state.last_ended_at = Some(std::time::Instant::now());
            let post_tokens = if latest_seq > ep.pre_usage_seq {
                latest_tokens
            } else {
                fallback_post_tokens
            };
            let duration_ms = ended_at_ms.saturating_sub(ep.started_at_ms);
            info!(
                target: "nexus_agent::acp",
                source = %ep.source,
                operation_id = %ep.operation_id,
                pre_tokens = ?ep.pre_tokens,
                post_tokens = ?post_tokens,
                duration_ms,
                "ACP manual compaction completed"
            );
            let mut data = serde_json::json!({
                "operationId": ep.operation_id,
                "phase": "ended",
                "source": ep.source,
                "trigger": "manual",
                "startedAt": ep.started_at_ms,
                "endedAt": ended_at_ms,
                "durationMs": duration_ms,
            });
            if let Some(pre) = ep.pre_tokens {
                data["preTokens"] = serde_json::json!(pre);
            }
            if let Some(post) = post_tokens {
                data["postTokens"] = serde_json::json!(post);
            }
            StreamEvent {
                kind: nexus_contracts::AgentUpdateKind::Compaction,
                data,
            }
        };
        self.reset_block_ids();
        self.push_event(event);
    }

    fn disarm_manual_compaction(&self) {
        let mut state = self.compaction.lock().unwrap();
        state.manual = None;
    }

    fn clear_unfinished_manual_compaction(&self, detail: Option<&str>) {
        let pending = {
            let mut state = self.compaction.lock().unwrap();
            state.manual.take()
        };
        let Some(ep) = pending else {
            return;
        };
        if !ep.started_emitted {
            return;
        }
        warn!(
            target: "nexus_agent::acp",
            source = %ep.source,
            operation_id = %ep.operation_id,
            detail = ?detail,
            "ACP manual compaction cleared without completing"
        );
        let mut data = serde_json::json!({
            "operationId": ep.operation_id,
            "phase": "cleared",
            "source": ep.source,
            "trigger": "manual",
            "startedAt": ep.started_at_ms,
            "endedAt": unix_timestamp_ms(),
        });
        if let Some(detail) = detail.map(str::trim).filter(|s| !s.is_empty()) {
            data["detail"] = serde_json::Value::String(detail.chars().take(500).collect());
        }
        self.reset_block_ids();
        self.push_event(StreamEvent {
            kind: nexus_contracts::AgentUpdateKind::Compaction,
            data,
        });
    }

    fn record_codex_acp_compaction(&self) {
        self.reset_block_ids();
        let ended_at_ms = unix_timestamp_ms();
        let (latest_tokens, latest_seq) = self.current_context_usage();
        let event = {
            let mut state = self.compaction.lock().unwrap();
            if let Some(ep) = state.manual.take() {
                state.last_ended_at = Some(std::time::Instant::now());
                let post_tokens = if latest_seq > ep.pre_usage_seq {
                    latest_tokens
                } else {
                    None
                };
                let mut data = serde_json::json!({
                    "operationId": ep.operation_id,
                    "phase": "ended",
                    "source": ep.source,
                    "trigger": "manual",
                    "startedAt": ep.started_at_ms,
                    "endedAt": ended_at_ms,
                    "durationMs": ended_at_ms.saturating_sub(ep.started_at_ms),
                });
                if let Some(pre) = ep.pre_tokens {
                    data["preTokens"] = serde_json::json!(pre);
                }
                if let Some(post) = post_tokens {
                    data["postTokens"] = serde_json::json!(post);
                }
                Some(StreamEvent {
                    kind: nexus_contracts::AgentUpdateKind::Compaction,
                    data,
                })
            } else if state
                .last_ended_at
                .is_some_and(|at| at.elapsed() < CODEX_ACP_COMPACTION_DEDUP_WINDOW)
            {
                None
            } else {
                state.last_ended_at = Some(std::time::Instant::now());
                Some(StreamEvent {
                    kind: nexus_contracts::AgentUpdateKind::Compaction,
                    data: serde_json::json!({
                        "operationId": format!("codex-acp-{}", uuid::Uuid::new_v4().simple()),
                        "phase": "ended",
                        "source": CODEX_ACP_COMPACTION_SOURCE,
                        "trigger": "auto",
                        "endedAt": ended_at_ms,
                    }),
                })
            }
        };
        if let Some(event) = event {
            let idx = self.push_event(event);
            self.touch_progress();
            debug!(
                target: "nexus_agent::acp",
                event_index = idx,
                "translated codex-acp compaction sentinel to keyed compaction update"
            );
        } else {
            self.touch();
            debug!(
                target: "nexus_agent::acp",
                "deduplicated back-to-back codex-acp compaction sentinel"
            );
        }
    }

    /// `None` until the session has advertised its commands; then whether `name` is among them.
    fn advertises_command(&self, name: &str) -> Option<bool> {
        self.advertised_commands
            .lock()
            .unwrap()
            .as_ref()
            .map(|names| names.contains(name))
    }

    fn reset_advertised_commands(&self) {
        *self.advertised_commands.lock().unwrap() = None;
    }

    fn reset_block_ids(&self) {
        self.block_ids.lock().unwrap().reset();
    }

    /// Begin live relay for a turn: install a fresh channel and return its receiver. Each subsequent
    /// `ingest` sends normalized renderable events here AS THEY ARRIVE (realtime). Call
    /// `clear_live` at turn-end to close the receiver.
    fn install_live(&self) -> tokio::sync::mpsc::UnboundedReceiver<StreamEvent> {
        self.clear_pending_tool_calls();
        self.live.lock().unwrap().install_owned().1
    }

    fn install_live_owned(
        &self,
    ) -> (
        LiveRelayToken,
        tokio::sync::mpsc::UnboundedReceiver<StreamEvent>,
    ) {
        self.clear_pending_tool_calls();
        self.live.lock().unwrap().install_owned()
    }

    /// End live relay: drop the sender so the receiver's `recv()` returns `None` and the drain ends.
    fn clear_live(&self) {
        let mut live = self.live.lock().unwrap();
        live.owner = None;
        live.sender = None;
        drop(live);
        self.reset_block_ids();
        self.clear_pending_tool_calls();
    }

    fn clear_live_owned(&self, token: LiveRelayToken) {
        if self.live.lock().unwrap().clear_owned(token) {
            self.reset_block_ids();
            self.clear_pending_tool_calls();
        }
    }

    fn install_unsolicited_relay(
        &self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<UnsolicitedRelayItem> {
        self.live.lock().unwrap().install_unsolicited()
    }

    fn clear_unsolicited_relay(&self) {
        self.live.lock().unwrap().clear_unsolicited();
    }

    fn mark_live_cancelled(&self) {
        self.live.lock().unwrap().mark_cancelled();
    }

    /// Ingest one incoming `session/update`: translate it (the full-stream pass-through), buffer
    /// every renderable [`StreamEvent`], and mark stream activity for **every** notification —
    /// renderable or not — so a trailing book-keeping update (e.g. `usage_update`) still resets the
    /// quiescence window (the bridge is alive). A non-renderable update is not buffered but is still
    /// counted as activity. This replaces the old AgentMessageChunk-only capture: no variant is
    /// dropped from the relayed stream now.
    #[cfg(test)]
    fn ingest(&self, update: &SessionUpdate) {
        self.ingest_for_connection(None, update);
    }

    fn ingest_for_connection(&self, connection_owner: Option<&str>, update: &SessionUpdate) {
        if self.observe_tool_call_status(connection_owner, update)
            == ToolCallObservation::StalePriorTurn
        {
            debug!(
                target: "nexus_agent::acp",
                "ignoring stale tool call notification from prior turn"
            );
            return;
        }
        if let SessionUpdate::UsageUpdate(usage) = update {
            self.record_context_used_tokens(usage.used);
        }
        if let SessionUpdate::AvailableCommandsUpdate(commands) = update {
            *self.advertised_commands.lock().unwrap() = Some(
                commands
                    .available_commands
                    .iter()
                    .map(|command| command.name.clone())
                    .collect(),
            );
        }
        if let SessionUpdate::UserMessageChunk(chunk) = update {
            self.reset_block_ids();
            if let ContentBlock::Text(text) = &chunk.content {
                self.prompt_promotions
                    .lock()
                    .unwrap()
                    .push((text.text.clone(), self.model_events()));
            }
            self.touch();
            debug!(
                target: "nexus_agent::acp",
                "captured non-rendered user-message echo for prompt correlation"
            );
            return;
        }

        if self.is_codex_acp() {
            if let SessionUpdate::AgentMessageChunk(chunk) = update {
                if chunk.meta.is_none() {
                    if let ContentBlock::Text(text) = &chunk.content {
                        if is_codex_acp_compaction_sentinel(&text.text) {
                            self.record_codex_acp_compaction();
                            return;
                        }
                    }
                }
            }
        }

        let mut events = translate_for_relay(update);
        if let Some(first) = events.first() {
            // Hermes 0.17 emits this adapter-authored status line when it has only placed the
            // prompt in a process-private queue. It is not model output and must not satisfy
            // observed-delivery quiescence. The event remains buffered/relayed so clients can
            // display the truthful harness status.
            if events.len() != 1 || !is_hermes_busy_queue_ack(first) {
                self.model_events
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            {
                let live = self.live.lock().unwrap();
                {
                    let mut tracker = self.block_ids.lock().unwrap();
                    for event in &mut events {
                        tracker.stamp(event);
                    }
                }
                if !live.strict_suppressed {
                    if let Some(tx) = live.sender.as_ref() {
                        for event in &events {
                            let _ = tx.send(event.clone());
                        }
                    } else if let Some(utx) = live.unsolicited_sender.as_ref() {
                        let post_cancel = live.within_post_cancel_grace();
                        for event in &events {
                            let mut ev = event.clone();
                            if post_cancel {
                                if let Some(obj) = ev.data.as_object_mut() {
                                    obj.insert(
                                        "lateAfterEnd".to_string(),
                                        serde_json::Value::Bool(true),
                                    );
                                    obj.insert(
                                        "scopedAfterEnd".to_string(),
                                        serde_json::Value::Bool(true),
                                    );
                                }
                            }
                            let _ = utx.send(UnsolicitedRelayItem::Event(ev));
                        }
                    }
                }
            }
            for event in events {
                let is_progress = is_turn_progress_event(&event);
                let idx = {
                    let mut buf = self.buffer.lock().unwrap();
                    buf.push(event);
                    buf.len() - 1
                };
                if is_progress {
                    self.touch_progress();
                } else {
                    self.touch();
                }
                debug!(
                    target: "nexus_agent::acp",
                    event_index = idx,
                    "captured renderable session/update (relayed as agent.update)"
                );
            }
        } else {
            if matches!(update, SessionUpdate::UsageUpdate(_)) {
                let live = self.live.lock().unwrap();
                if !live.strict_suppressed && live.sender.is_none() {
                    if let Some(utx) = live.unsolicited_sender.as_ref() {
                        let _ = utx.send(UnsolicitedRelayItem::ProgramEnd);
                    }
                }
            }
            self.touch();
            debug!(
                target: "nexus_agent::acp",
                update = ?std::mem::discriminant(update),
                "non-renderable session/update (kept stream alive, not buffered)"
            );
        }
    }

    fn push_event(&self, event: StreamEvent) -> usize {
        // LIVE relay: forward this chunk immediately (realtime streaming) if a live sink is
        // installed. Buffer it too — for quiescence detection + the non-live fallback.
        {
            let live = self.live.lock().unwrap();
            if !live.strict_suppressed {
                if let Some(tx) = live.sender.as_ref() {
                    let _ = tx.send(event.clone());
                }
            }
        }
        let idx = {
            let mut buf = self.buffer.lock().unwrap();
            buf.push(event);
            buf.len() - 1
        };
        self.touch();
        idx
    }

    /// Atomically reset streaming block IDs and push an accepted mid-turn `UserInput` event into
    /// the active live relay channel (if any). Holds `live -> block_ids` (same strict leaf order
    /// as `ingest`) so pre-steer chunks flush before `event` in the Projection Task's coalescer
    /// and all post-steer chunks receive a fresh `itemId`.
    fn push_live_user_input(&self, event: StreamEvent) -> bool {
        let relayed = {
            let live = self.live.lock().unwrap();
            self.block_ids.lock().unwrap().reset();
            if !live.strict_suppressed {
                if let Some(tx) = live.sender.as_ref() {
                    tx.send(event).is_ok()
                } else {
                    false
                }
            } else {
                false
            }
        };
        if relayed {
            self.touch_progress();
        }
        relayed
    }

    /// Mark stream activity (any `session/update` arrived) and wake a waiting `inject`.
    fn touch(&self) {
        self.activity
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Mark genuine model/turn progress (resets inactivity timeout AND advances stream activity).
    fn touch_progress(&self) {
        self.turn_progress
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        self.touch();
    }

    fn activity(&self) -> u64 {
        self.activity.load(std::sync::atomic::Ordering::Acquire)
    }

    fn turn_progress(&self) -> u64 {
        self.turn_progress
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn model_events(&self) -> u64 {
        self.model_events.load(std::sync::atomic::Ordering::Acquire)
    }

    fn buffered_len(&self) -> usize {
        self.buffer.lock().unwrap().len()
    }

    fn has_hermes_busy_queue_ack(&self) -> bool {
        self.buffer
            .lock()
            .unwrap()
            .iter()
            .any(is_hermes_busy_queue_ack)
    }

    fn prompt_promotion_boundary(&self, expected_prompt: &str) -> Option<u64> {
        self.prompt_promotions
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find_map(|(prompt, boundary)| (prompt == expected_prompt).then_some(*boundary))
    }

    /// Reset for a fresh turn: clear the buffer, promotions, block IDs, and any leftover pending
    /// tool call IDs (activity is a monotonic counter, so callers snapshot it instead of resetting).
    fn reset_buffer(&self) {
        self.buffer.lock().unwrap().clear();
        self.prompt_promotions.lock().unwrap().clear();
        self.reset_block_ids();
        self.clear_pending_tool_calls();
    }

    fn take(&self) -> Vec<StreamEvent> {
        std::mem::take(&mut *self.buffer.lock().unwrap())
    }
}

/// Translate one ACP update into the events Nexus relays. The pure ACP translator deliberately
/// preserves provider framing; this engine boundary adds one transport normalization: oversized
/// assistant text becomes bounded UTF-8 deltas so a coalescing bridge cannot collapse progressive
/// browser output into one WebSocket frame.
fn translate_for_relay(update: &SessionUpdate) -> Vec<StreamEvent> {
    let SessionUpdate::AgentMessageChunk(chunk) = update else {
        return translate(update).into_iter().collect();
    };
    let ContentBlock::Text(text) = &chunk.content else {
        return translate(update).into_iter().collect();
    };
    if text.text.len() <= MAX_LIVE_TEXT_DELTA_BYTES {
        return vec![StreamEvent::text(text.text.clone())];
    }

    let mut events = Vec::new();
    let mut start = 0;
    while start < text.text.len() {
        let mut end = (start + MAX_LIVE_TEXT_DELTA_BYTES).min(text.text.len());
        while !text.text.is_char_boundary(end) {
            end -= 1;
        }
        events.push(StreamEvent::text(&text.text[start..end]));
        start = end;
    }
    events
}

/// Hermes' exact ACP busy-session acknowledgement. This is emitted by adapter code, not the model,
/// and accompanies an immediate `EndTurn` while the submitted prompt exists only in Hermes memory.
fn is_hermes_busy_queue_ack(event: &StreamEvent) -> bool {
    event.kind == nexus_contracts::AgentUpdateKind::Text
        && event
            .data
            .get("text")
            .and_then(serde_json::Value::as_str)
            .is_some_and(is_private_queue_ack_text)
}

/// Whether a translated ACP stream event represents real model/turn progress that should reset
/// the inactivity watchdog. Non-model bookkeeping (`Commands`, `DeliveryStatus`, `UsageUpdate`,
/// mode/config updates, Hermes busy queue ACKs) returns `false` so a wedged turn cannot reset
/// the 600s inactivity deadline indefinitely (T-1852).
fn is_turn_progress_event(event: &StreamEvent) -> bool {
    if is_hermes_busy_queue_ack(event) {
        return false;
    }
    matches!(
        event.kind,
        nexus_contracts::AgentUpdateKind::Text
            | nexus_contracts::AgentUpdateKind::Thinking
            | nexus_contracts::AgentUpdateKind::ToolCall
            | nexus_contracts::AgentUpdateKind::Plan
            | nexus_contracts::AgentUpdateKind::Compaction
    )
}

fn is_private_queue_ack_text(text: &str) -> bool {
    let text = text.trim();
    text.starts_with("Queued for the next turn. (") && text.ends_with(" queued)")
}

fn is_codex_acp_compaction_sentinel(text: &str) -> bool {
    text.trim() == CODEX_ACP_COMPACTION_SENTINEL
}

fn is_queue_backed_harness(harness: Option<&HarnessId>) -> bool {
    harness.is_some_and(|h| h.as_str() == "hermes")
}

/// Exact native request captured at explicit Stop admission.
struct NativeStopFence {
    connection: String,
    owner: String,
    request: serde_json::Value,
}

/// Bounded evidence independent of caller lifetime, reply buffers and local turn locks.
/// A newer request over unresolved work permanently loses single-request completion authority
/// for this binding; no request registry or guessed native start state is maintained.
struct PromptEvidence {
    connection: String,
    owner: String,
    revision: u64,
    state: TurnState,
    current_request: Option<serde_json::Value>,
    // Retain the native request's durable wake even when a compatibility caller exits first.
    current_release_notify: Option<Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>>,
    older_unresolved: bool,
    queue_ack: bool,
    // Explicit Stop survives local cancellation, timeout, quiescence and binding replacement.
    // Only the exact native terminal below can settle this admission obligation.
    native_stop: Option<NativeStopFence>,
    engine_turn_owned: bool,
    native_stop_released: Arc<tokio::sync::Notify>,
    /// In-flight ACP tool calls observed via `session/update` (`Pending` / `InProgress`),
    /// removed on `Completed` / `Failed` or binding reset (T-1184).
    pending_tool_calls: HashSet<String>,
}

const MAX_TRACKED_ACP_PENDING_TOOL_CALLS: usize = 256;

impl PromptEvidence {
    fn new() -> Self {
        Self {
            connection: nexus_common::new_binding_id(),
            owner: nexus_common::new_binding_id(),
            revision: 0,
            state: TurnState::Unavailable,
            current_request: None,
            current_release_notify: None,
            older_unresolved: false,
            queue_ack: false,
            native_stop: None,
            engine_turn_owned: false,
            native_stop_released: Arc::default(),
            pending_tool_calls: HashSet::new(),
        }
    }

    fn reset_binding(&mut self) {
        self.owner = nexus_common::new_binding_id();
        self.revision = 0;
        if self.state != TurnState::Unavailable {
            self.state = TurnState::Unknown;
        }
        self.current_request = None;
        self.current_release_notify = None;
        self.older_unresolved = false;
        self.queue_ack = false;
        self.pending_tool_calls.clear();
    }

    fn observe_session_update(&mut self, connection_owner: &str, update: &SessionUpdate) {
        if self.connection != connection_owner || self.state == TurnState::Unavailable {
            return;
        }
        let (raw_id, status) = match update {
            SessionUpdate::ToolCall(tc) => (tc.tool_call_id.0.as_ref(), Some(tc.status)),
            SessionUpdate::ToolCallUpdate(tcu) => {
                (tcu.tool_call_id.0.as_ref(), tcu.fields.status)
            }
            _ => return,
        };
        let id = raw_id.trim();
        if id.is_empty() {
            return;
        }
        match status {
            Some(ToolCallStatus::Pending | ToolCallStatus::InProgress) => {
                if self.pending_tool_calls.len() < MAX_TRACKED_ACP_PENDING_TOOL_CALLS {
                    self.pending_tool_calls.insert(id.to_string());
                }
            }
            Some(ToolCallStatus::Completed | ToolCallStatus::Failed) => {
                self.pending_tool_calls.remove(id);
            }
            _ => {}
        }
    }

    fn submitted(&mut self, id: serde_json::Value) {
        self.older_unresolved |= self.current_request.is_some();
        self.current_request = Some(id);
        self.current_release_notify = None;
        self.queue_ack = false;
        self.state = TurnState::Unknown;
        self.revision += 1;
    }

    /// Mark an already-submitted, write-admitted prompt as natively open so observers immediately
    /// show the working indicator before the first streamed token arrives. Only applies when this
    /// exact request is still current with no unresolved older request on the same binding.
    fn mark_native_open(&mut self, owner: &str, id: &serde_json::Value) {
        if self.owner != owner
            || self.state == TurnState::Unavailable
            || self.older_unresolved
            || self.current_request.as_ref() != Some(id)
        {
            return;
        }
        if self.state != TurnState::NativeOpen {
            self.state = TurnState::NativeOpen;
            self.revision += 1;
        }
    }

    /// Clear `NativeOpen` back to `Unknown` if the local turn supervisor exits (e.g. timeout,
    /// quiescence, or unacknowledged cancel) without a wire `PromptResponse` having transitioned
    /// this request out of `NativeOpen`.
    fn clear_native_open(&mut self, owner: &str, id: &serde_json::Value) {
        if self.owner == owner
            && self.state == TurnState::NativeOpen
            && self.current_request.as_ref() == Some(id)
        {
            self.state = TurnState::Unknown;
            self.revision += 1;
        }
    }

    fn response(&mut self, id: &serde_json::Value, resolved: bool, completed: bool) {
        if self.state == TurnState::Unavailable || self.current_request.as_ref() != Some(id) {
            return;
        }
        // Clear `current_request` whenever the wire `session/prompt` request actually resolved
        // (including `StopReason::Cancelled` and JSON-RPC error responses) so `older_unresolved`
        // only latches when a genuinely unanswered older wire request overlaps a newer submission.
        // Queue-only acknowledgements pass `resolved = false` because the prompt remains pending
        // in the harness's in-process queue.
        if resolved {
            self.current_request = None;
            self.current_release_notify = None;
        }
        if completed {
            if self.native_stop.as_ref().is_some_and(|stop| {
                stop.connection == self.connection
                    && stop.owner == self.owner
                    && &stop.request == id
            }) {
                self.native_stop = None;
                self.native_stop_released.notify_waiters();
            }
            self.state = if self.older_unresolved {
                TurnState::Unknown
            } else {
                TurnState::VerifiedIdle
            };
        } else if resolved && self.state == TurnState::NativeOpen {
            self.state = TurnState::Unknown;
        }
        self.revision += 1;
    }

    fn disconnected(&mut self, connection: &str) {
        if self.connection == connection && self.state != TurnState::Unavailable {
            self.state = TurnState::Unavailable;
            self.revision += 1;
        }
    }

    fn snapshot(&self) -> TurnObservation {
        TurnObservation {
            state: self.state,
            stamp: Some(TurnObservationStamp {
                owner: self.owner.clone(),
                revision: self.revision,
            }),
            ..Default::default()
        }
    }
}

enum SteerDrainOutcome {
    Completed,
    Cancelled,
    TimedOut,
}

/// RAII guard for per-turn concurrent `steer_via_prompt` completion waiters.
/// Armed when a primary turn starts and drained/disarmed atomically before closing
/// `relay_guard`, emitting `TurnEnd`, or releasing `turn_lock`.
struct ActiveTurnSteersGuard {
    steers: Arc<Mutex<Option<Vec<oneshot::Receiver<()>>>>>,
}

impl ActiveTurnSteersGuard {
    fn arm(steers: Arc<Mutex<Option<Vec<oneshot::Receiver<()>>>>>) -> Self {
        *steers.lock().unwrap() = Some(Vec::new());
        Self { steers }
    }

    async fn drain_and_disarm(
        self,
        updates: &Arc<TurnActivity>,
        cancel_gen_ref: &Arc<std::sync::atomic::AtomicU64>,
        cancel_notify: &Arc<tokio::sync::Notify>,
        observed_cancel_gen: u64,
        cancel_settle_grace: Duration,
        timeout: Duration,
    ) -> SteerDrainOutcome {
        let mut cancelled = false;
        loop {
            let batch = {
                let mut guard = self.steers.lock().unwrap();
                let Some(list) = guard.as_mut() else {
                    return if cancelled {
                        SteerDrainOutcome::Cancelled
                    } else {
                        SteerDrainOutcome::Completed
                    };
                };
                if list.is_empty() {
                    *guard = None;
                    return if cancelled {
                        SteerDrainOutcome::Cancelled
                    } else {
                        SteerDrainOutcome::Completed
                    };
                }
                std::mem::take(list)
            };
            for mut rx in batch {
                if cancelled {
                    let _ = tokio::time::timeout(cancel_settle_grace, &mut rx).await;
                    continue;
                }
                tokio::select! {
                    biased;
                    _ = &mut rx => {}
                    () = wait_for_cancel_after_shared(cancel_gen_ref, cancel_notify, observed_cancel_gen) => {
                        cancelled = true;
                        let _ = tokio::time::timeout(cancel_settle_grace, &mut rx).await;
                    }
                    () = wait_for_inactivity_timeout(updates, timeout) => {
                        *self.steers.lock().unwrap() = None;
                        return SteerDrainOutcome::TimedOut;
                    }
                }
            }
        }
    }
}

impl Drop for ActiveTurnSteersGuard {
    fn drop(&mut self) {
        *self.steers.lock().unwrap() = None;
    }
}

impl Drop for PromptEvidence {
    fn drop(&mut self) {
        // A settlement waiter holds Weak evidence, so engine retirement cannot orphan it.
        // This teardown wake carries no terminal proof or delivery notification.
        self.native_stop_released.notify_waiters();
    }
}

/// Preserve actual turn serialization when a local caller exits before Stop's native terminal.
/// This also fences public ACP attachments, which share this mutex with engine turns.
struct NativeTurnGuard {
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
    evidence: Arc<Mutex<PromptEvidence>>,
    release_notify: Option<Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>>,
}

impl NativeTurnGuard {
    fn new(turn: tokio::sync::OwnedMutexGuard<()>, evidence: Arc<Mutex<PromptEvidence>>) -> Self {
        evidence.lock().unwrap().engine_turn_owned = true;
        Self {
            turn: Some(turn),
            evidence,
            release_notify: None,
        }
    }
}

impl Drop for NativeTurnGuard {
    fn drop(&mut self) {
        let mut facts = self.evidence.lock().unwrap();
        if facts.native_stop.is_none() {
            facts.engine_turn_owned = false;
            // Release while still excluding Stop's capture/claim. Otherwise Stop could see this
            // mutex busy after our check but before field Drop, and miss retaining the guard.
            drop(self.turn.take());
            drop(facts);
            if let Some(notify) = self.release_notify.take() {
                notify.notify_turn_released();
            }
            return;
        }
        let released = facts.native_stop_released.clone();
        let evidence = Arc::downgrade(&self.evidence);
        let turn = self.turn.take().expect("owned turn guard");
        let release_notify = self.release_notify.take();
        // Move the guard without unlocking: queued turns and raw attachments cannot race a
        // reacquisition. No timer, caller completion or connection loss can release this lock.
        tokio::spawn(async move {
            let _turn = turn;
            loop {
                let notified = released.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let Some(evidence) = evidence.upgrade() else {
                    return;
                };
                {
                    let mut facts = evidence.lock().unwrap();
                    if facts.native_stop.is_none() {
                        facts.engine_turn_owned = false;
                        // As in the synchronous Drop path, release under capture exclusion.
                        drop(_turn);
                        drop(facts);
                        if let Some(notify) = release_notify {
                            notify.notify_turn_released();
                        }
                        return;
                    }
                }
                drop(evidence);
                notified.await;
            }
        });
    }
}

/// A live, initialized ACP connection plus the harness's assigned session id.
struct LiveConn {
    protocol: Arc<super::session_protocol::Bridge>,
    model_connection_owner: String,
    /// Cloneable SDK connection handle. Outgoing requests/notifications route through the SDK's
    /// own actors, so this is used directly by every method.
    connection: ConnectionTo<Agent>,
    /// The current ACP session id (set by `session/new` or `session/load`).
    session_id: Option<SessionId>,
    configured_workspace: Option<String>,
    /// Non-blocking ordered recorder for body-free headless ACP lifecycle hook records (`T-341`).
    lifecycle_recorder: Option<Arc<AcpLifecycleRecorder>>,
    /// Dropped on engine teardown to release the background task's `main_fn`.
    _shutdown_tx: oneshot::Sender<()>,
}
impl Drop for LiveConn {
    fn drop(&mut self) {
        // All explicit removal/replacement paths retire this exact source before its
        // shutdown sender is dropped; ordinary transport EOF does not dispose this owner.
        self.protocol.retire_observation();
    }
}

/// Exact native adoption with no lock retained across caller authority awaits.
/// Synchronous finish takes the connection exclusion non-blockingly; contention
/// fails closed. Drop retracts uncommitted adoption and releases the reader lease.
pub struct AcpInitialLaunchAdoption {
    connection: Arc<AsyncMutex<Option<LiveConn>>>,
    protocol: Arc<super::session_protocol::Bridge>,
    metadata: Arc<Mutex<ModelMetadataCollector>>,
    owner: String,
    receipt: Arc<AcpInitialLaunchCompletion>,
    finished: bool,
}
impl AcpInitialLaunchAdoption {
    pub fn validate(&self) -> nexus_contracts::AcpPortResult<()> {
        let connection = self
            .connection
            .try_lock()
            .map_err(|_| nexus_contracts::AcpPortError::StaleBinding)?;
        let live = connection
            .as_ref()
            .ok_or(nexus_contracts::AcpPortError::StaleBinding)?;
        if !Arc::ptr_eq(&live.protocol, &self.protocol) {
            return Err(nexus_contracts::AcpPortError::StaleBinding);
        }
        self.protocol.validate_adoption(&self.receipt)
    }
    pub fn finish(&mut self) -> nexus_contracts::AcpPortResult<()> {
        self.finish_with(|| {})
    }
    /// Commit only infallible local publication under the caller's exact binding
    /// exclusion. Never await/reenter; the reader lease cannot fail between this
    /// publication and settlement. Known failure/deadline prevents the callback.
    pub fn finish_with(&mut self, commit: impl FnOnce()) -> nexus_contracts::AcpPortResult<()> {
        let mut connection = self
            .connection
            .try_lock()
            .map_err(|_| nexus_contracts::AcpPortError::StaleBinding)?;
        let live = connection
            .as_mut()
            .ok_or(nexus_contracts::AcpPortError::StaleBinding)?;
        if !Arc::ptr_eq(&live.protocol, &self.protocol) {
            return Err(nexus_contracts::AcpPortError::StaleBinding);
        }
        self.protocol.validate_adoption(&self.receipt)?;
        self.protocol.commit_adoption(&self.receipt, || {
            commit();
            self.metadata
                .lock()
                .unwrap()
                .adopt_initial_launch(&self.owner, self.protocol.completion_payload(&self.receipt));
        })?;
        live.session_id = Some(self.receipt.native_root().to_owned().into());
        self.finished = true;
        Ok(())
    }
}
impl Drop for AcpInitialLaunchAdoption {
    fn drop(&mut self) {
        if !self.finished {
            self.protocol.abort_adoption(&self.receipt);
        }
    }
}

/// Post-start connectivity status of the agent's Nexus MCP tools.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpToolsStatus {
    /// `true` when the MCP Hub answered `initialize` and `tools/list` with at least one tool.
    pub connected: bool,
    /// Number of tools reported by `tools/list` on the final verification check.
    pub tool_count: usize,
    /// `true` when one automatic session retry was performed after the initial check failed.
    pub retried: bool,
    /// Plain-words warning when the agent is running without its Nexus tools connected.
    pub warning: Option<String>,
}

/// The real ACP engine. One per launched harness; cheaply shareable (`Arc<dyn Adapter>` wraps it).
pub struct AcpEngine {
    native_state: Arc<Mutex<super::session_config::NativeSessionState>>,
    /// Serializes setters and session replacement, independently of active prompts.
    config_lock: AsyncMutex<()>,
    reporting: Option<super::AdapterModelReporting>,
    model_metadata: Arc<Mutex<ModelMetadataCollector>>,
    evidence: Arc<Mutex<PromptEvidence>>,
    /// The live connection, populated by [`AcpEngine::spawn_and_initialize`]. Behind an async
    /// mutex so the `&self` adapter methods can mutate the recorded session id.
    conn: Arc<AsyncMutex<Option<LiveConn>>>,
    /// Serialize prompt turns while allowing `session/cancel` to use the live connection
    /// concurrently. Holding `conn` across the prompt response used to make cancellation
    /// impossible: the cancel notification waited behind the very turn it needed to stop.
    turn_lock: Arc<AsyncMutex<()>>,
    /// Serializes prompt/steer dispatch writes against `session/cancel` settlement so a new
    /// prompt or steer never races an in-flight Stop.
    /// Global lock order: `cancel_in_flight` -> `prompt_dispatch_lock` -> `turn_lock` -> `conn`.
    prompt_dispatch_lock: Arc<AsyncMutex<()>>,
    /// Serializes concurrent `cancel_active_turn` calls (e.g., repeated Stop clicks).
    cancel_in_flight: Arc<AsyncMutex<()>>,
    /// Bounded grace period for an in-flight `session/prompt` RPC to answer after `session/cancel`
    /// before local fallback settles the turn.
    cancel_settle_grace: Duration,
    /// Per-turn completion waiters for concurrent mid-turn `session/prompt` steers (`steer_via_prompt`).
    /// `Some(vec)` while a primary turn is actively accepting steers; drained and cleared to `None`
    /// before closing `relay_guard`, emitting `TurnEnd`, or releasing `turn_lock`.
    /// Leaf lock — never held across `.await` or before any other engine mutex.
    active_turn_steers: Arc<Mutex<Option<Vec<oneshot::Receiver<()>>>>>,
    /// Strict operator prompts waiting for `turn_lock`; durable bus turns that have not sent their
    /// prompt yield to them (Lens prompts go first).
    operator_waiting: Arc<std::sync::atomic::AtomicUsize>,
    operator_released: Arc<tokio::sync::Notify>,
    bridge_limits: super::session_protocol::AcpBridgeLimits,
    native_auth_policy: AcpNativeAuthPolicy,
    // Engine-wide, not connection-wide: retained handles must fence later generations too.
    native_bootstrap_slot: Arc<tokio::sync::Semaphore>,
    /// Monotonic accepted-cancel generation. A prompt snapshots it after acquiring `turn_lock`, so
    /// a stale cancellation can never terminate the next prompt.
    cancel_generation: Arc<std::sync::atomic::AtomicU64>,
    /// Wakes the locally active prompt when `cancel_generation` advances.
    cancel_notify: Arc<tokio::sync::Notify>,
    /// Per-turn reply buffer + stream-activity signal shared with the notification handler.
    updates: Arc<TurnActivity>,
    /// Handle to the spawned child process retained for [`AcpEngine::kill`]. Populated by
    /// [`AcpEngine::spawn_and_initialize`]; cleared (taken) by the background connection task
    /// when it performs the final `child.wait()` at shutdown. Shared with the background task via
    /// `Arc<Mutex<…>>` so both sides can reach it without a channel.
    child: Arc<Mutex<Option<tokio::process::Child>>>,
    /// Kill signal sender. Set by [`AcpEngine::spawn_and_initialize`] when the harness is
    /// spawned; the matching receiver is held by `run_connection`, which owns the `Child` after
    /// `take()`. The nested sender acknowledges bounded process-group termination so
    /// [`AcpEngine::kill`] does not return while descendants are still running.
    kill_tx: Mutex<Option<tokio::sync::oneshot::Sender<oneshot::Sender<()>>>>,
    /// The OS PID of the spawned child, recorded at spawn time so tests (and diagnostics) can
    /// verify process liveness after a kill without requiring access to the `Child` handle itself.
    /// Zero if no child has been spawned yet.
    child_pid: std::sync::atomic::AtomicU32,
    /// Child process group captured from `/proc/<pid>/stat` at spawn time.
    child_pgid: std::sync::atomic::AtomicU32,
    /// Generation captured from the owned Child, never inferred from a later PID occupant.
    child_identity: Mutex<Option<ProcessIdentity>>,
    /// Set only after the owned Child has been reaped and its process group cleanup completed.
    child_exit_confirmed: Mutex<Arc<std::sync::atomic::AtomicBool>>,
    /// Optional harness identity used only to classify structured ACP prompt failures before they
    /// flatten into `session/prompt failed: ...` strings. Engines without a harness keep legacy
    /// generic error behavior.
    harness: Option<HarnessId>,
    /// Bounded initialize handshake window. Production uses [`INIT_TIMEOUT`].
    init_timeout: Duration,
    /// Bounded lifecycle request window. Production uses [`SESSION_OPEN_TIMEOUT`]; the explicit
    /// builder lets hermetic tests exercise the failure path without a minute-long wait.
    session_open_timeout: Duration,
    /// Optional per-engine override for the bounded turn ceiling (hermetic tests).
    turn_timeout_override: Option<Duration>,
    /// Optional per-engine override for `_session/steering` RPC timeout (hermetic tests).
    steer_timeout_override: Option<Duration>,
    /// Latched `true` if the connected child returned JSON-RPC `-32601` for `_session/steering`
    /// so subsequent checks fail over to turn-boundary waiting. Reset on each new connection.
    steering_unsupported: std::sync::atomic::AtomicBool,
    /// Inherited environment variables removed from the spawned child before applying
    /// [`HarnessCommand::env`].
    env_remove: Vec<String>,
    /// Trusted launch authority retained independently of the private ACP connection UUID.
    hook_context: Option<AcpHookContext>,
    /// Optional decision port for forwarding standard ACP `session/request_permission` requests
    /// (`T-118` / `T-341`). When `None`, legacy unattended auto-approval behavior is preserved.
    permission_port: Option<Arc<dyn nexus_harness_core::HookDecisionPort>>,
    /// Optional record-first port (`T-209`) for persisting observed hook/permission records
    /// before forwarding or publishing.
    hook_record_port: Option<Arc<dyn nexus_harness_core::HookRecordPort>>,
    /// Optional bounded deadline for [`Self::permission_port`] decisions before fail-closed
    /// cancellation (`None` by default = untimed wait until operator replies or runtime closes).
    permission_deadline: Option<Duration>,
    /// Bounded per-record append timeout for headless ACP lifecycle listener records (`T-341`).
    lifecycle_record_timeout: Duration,
    /// Bounded recent scrubbed error lines captured from child stderr for the current turn so
    /// generic ACP auth failures (for example OpenCode `-32000` with empty `data: {}`) can
    /// preserve clear provider reasons (`expired`, `no_credit`, `invalid_key`).
    recent_error_stderr: Arc<RecentErrorStderrRing>,
    /// Optional systemd `MemoryHigh` / `MemoryMax` scope limits applied when spawning the ACP child.
    memory_limits: nexus_common::ScopeMemoryLimits,
    /// Optional override for MCP Hub preflight warming timeouts/attempts (used in tests).
    mcp_preflight_options: Option<nexus_common::McpHubPreflightOptions>,
    /// Most recent MCP tool connectivity check result for the active session.
    mcp_tools_status: Arc<Mutex<Option<McpToolsStatus>>>,
}

impl Default for AcpEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl AcpEngine {
    /// Capture a trusted selection for subsequent launches. Existing live connections
    /// retain their original policy; this does not enable any public authentication method.
    pub fn with_native_authentication_policy(mut self, policy: AcpNativeAuthPolicy) -> Self {
        self.native_auth_policy = policy;
        self
    }

    /// Read retained, current-owner original-new failure evidence. Absence does not
    /// establish authentication/readiness: optional capture may fail admission or
    /// yield under native receive pressure. This never retries creation or attaches.
    pub async fn native_bootstrap_state(&self) -> NativeBootstrapState {
        self.conn
            .lock()
            .await
            .as_ref()
            .map(|live| live.protocol.native_bootstrap_state())
            .unwrap_or(NativeBootstrapState::NotAwaitingAuthentication)
    }

    pub async fn attach_acp(
        &self,
        target: &nexus_contracts::acp_ports::AcpSessionTarget,
    ) -> nexus_contracts::acp_ports::AcpPortResult<nexus_contracts::acp_ports::AcpAttachment> {
        let live = self.conn.lock().await;
        let live = live
            .as_ref()
            .ok_or(nexus_contracts::acp_ports::AcpPortError::StaleBinding)?;
        live.protocol
            .attach(target, live.connection.clone(), self.turn_lock.clone())
    }

    #[doc(hidden)]
    pub async fn attach_acp_observed(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        observation: super::AcpPrimaryObservation,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        let live = self.conn.lock().await;
        let live = live
            .as_ref()
            .ok_or(nexus_contracts::AcpPortError::StaleBinding)?;
        live.protocol.attach_observed(
            target,
            live.connection.clone(),
            self.turn_lock.clone(),
            Some(observation),
        )
    }

    /// Attach only to retained, exact-owner original authentication-required evidence.
    /// This never spawns, creates a native session, installs readiness or bypasses the
    /// normal root-required attachment. Public authority remains a later caller boundary.
    pub async fn attach_acp_bootstrap(
        &self,
        target: &nexus_contracts::acp_ports::AcpSessionTarget,
        proof: &AcpAwaitingAuthentication,
    ) -> nexus_contracts::acp_ports::AcpPortResult<nexus_contracts::acp_ports::AcpAttachment> {
        let live = self.conn.lock().await;
        let live = live
            .as_ref()
            .ok_or(nexus_contracts::acp_ports::AcpPortError::StaleBinding)?;
        live.protocol.attach_bootstrap(
            target,
            proof,
            live.connection.clone(),
            self.runtime_process_ids(),
        )
    }

    /// Read current same-owner bootstrap disposition; stale proof is not readiness.
    pub async fn bootstrap_phase(
        &self,
        proof: &AcpAwaitingAuthentication,
    ) -> nexus_contracts::acp_ports::AcpPortResult<AcpBootstrapPhase> {
        let live = self.conn.lock().await;
        live.as_ref()
            .ok_or(nexus_contracts::acp_ports::AcpPortError::StaleBinding)?
            .protocol
            .bootstrap_phase(proof)
    }

    /// Transfer the single owned actual native completion without promoting the Agent.
    pub async fn take_initial_launch_completion(
        &self,
        proof: &AcpAwaitingAuthentication,
    ) -> nexus_contracts::acp_ports::AcpPortResult<Option<AcpInitialLaunchCompletion>> {
        let live = self.conn.lock().await;
        live.as_ref()
            .ok_or(nexus_contracts::acp_ports::AcpPortError::StaleBinding)?
            .protocol
            .take_initial_launch_completion(proof)
    }

    /// Fence historical completion evidence against the still-current original connection.
    pub async fn validate_initial_launch_completion(
        &self,
        receipt: &AcpInitialLaunchCompletion,
    ) -> nexus_contracts::acp_ports::AcpPortResult<()> {
        let live = self.conn.lock().await;
        live.as_ref()
            .ok_or(nexus_contracts::acp_ports::AcpPortError::StaleBinding)?
            .protocol
            .validate_initial_launch_completion(receipt)
    }

    pub async fn adopt_initial_launch_completion(
        &self,
        receipt: Arc<AcpInitialLaunchCompletion>,
    ) -> nexus_contracts::AcpPortResult<AcpInitialLaunchAdoption> {
        let live = self.conn.lock().await;
        let current = live
            .as_ref()
            .ok_or(nexus_contracts::AcpPortError::StaleBinding)?;
        current.protocol.adopt_completion(&receipt)?;
        Ok(AcpInitialLaunchAdoption {
            connection: self.conn.clone(),
            protocol: current.protocol.clone(),
            metadata: self.model_metadata.clone(),
            owner: current.model_connection_owner.clone(),
            receipt,
            finished: false,
        })
    }

    pub fn with_bridge_limits(
        mut self,
        limits: AcpBridgeLimits,
    ) -> Result<Self, nexus_contracts::acp_ports::AcpPortError> {
        if !limits.valid() {
            return Err(nexus_contracts::acp_ports::AcpPortError::InvalidProfile);
        }
        self.bridge_limits = limits;
        Ok(self)
    }
    pub async fn acp_state(&self) -> Result<serde_json::Value, nexus_contracts::ContractError> {
        // Catalog-only, so commit callbacks may read it. The catalog owner is the live Bridge's
        // connection incarnation (an attachment's opt-in requires that equality); it stops being
        // reported when that Bridge disconnects. Null means no live managed connection.
        let state = self.native_state.lock().unwrap();
        let mut snapshot = state.snapshot();
        snapshot["nativeConnection"] = serde_json::json!(state.live_connection());
        Ok(snapshot)
    }

    /// Use the exact live native session. Setters serialize with replacement, not prompt turns.
    pub async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        use nexus_contracts::{codes, ContractError};
        let _config = self.config_lock.lock().await;
        let (connection, owner, session_id, protocol) = {
            let guard = self.conn.lock().await;
            let live = guard.as_ref().ok_or_else(|| ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: "native ACP is not connected".into(),
            })?;
            self.native_state
                .lock()
                .unwrap()
                .validate(method, &params)?;
            (
                live.connection.clone(),
                live.model_connection_owner.clone(),
                live.session_id.clone(),
                live.protocol.clone(),
            )
        };
        let invalid = |error: serde_json::Error| ContractError {
            code: codes::INVALID_PARAMS,
            message: error.to_string(),
        };
        let native_error = |error: agent_client_protocol::Error| nexus_contracts::RpcError {
            code: error.code.into(),
            message: error.message,
            data: error.data,
        };
        let response = match method {
            "session/set_config_option" => {
                let request: SetSessionConfigOptionRequest =
                    serde_json::from_value(params.clone()).map_err(invalid)?;
                let sent = protocol
                    .send_legacy_request(&connection, request)
                    .map_err(native_error)?;
                let typed = sent.block_task().await.map_err(native_error)?;
                self.native_state
                    .lock()
                    .unwrap()
                    .take_response(serde_json::to_value(typed).unwrap())
            }
            "session/set_mode" => {
                let request: SetSessionModeRequest =
                    serde_json::from_value(params.clone()).map_err(invalid)?;
                let sent = protocol
                    .send_legacy_request(&connection, request)
                    .map_err(native_error)?;
                let typed = sent.block_task().await.map_err(native_error)?;
                self.native_state
                    .lock()
                    .unwrap()
                    .take_response(serde_json::to_value(typed).unwrap())
            }
            "session/cancel" => {
                let request: CancelNotification =
                    serde_json::from_value(params.clone()).map_err(invalid)?;
                let mut metadata = self.model_metadata.lock().unwrap();
                protocol
                    .send_legacy_notification(&connection, request.clone())
                    .map_err(native_error)?;
                metadata.cancel_prompt(&owner, &request.session_id.0);
                self.cancel_generation
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                self.cancel_notify.notify_waiters();
                serde_json::json!({})
            }
            _ => unreachable!(),
        };
        let live = self.conn.lock().await;
        if !live.as_ref().is_some_and(|live| {
            live.model_connection_owner == owner && live.session_id == session_id
        }) {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "native ACP binding changed during call".into(),
            }
            .into());
        }
        let state = self.native_state.lock().unwrap();
        if state.owner != owner {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "native ACP connection closed during call".into(),
            }
            .into());
        }
        Ok(response)
    }

    /// A fresh, unconnected engine.
    pub fn new() -> Self {
        Self {
            native_state: Arc::new(Mutex::new(Default::default())),
            config_lock: AsyncMutex::new(()),
            reporting: None,
            model_metadata: Arc::new(Mutex::new(ModelMetadataCollector::new(None))),
            evidence: Arc::new(Mutex::new(PromptEvidence::new())),
            conn: Arc::new(AsyncMutex::new(None)),
            turn_lock: Arc::new(AsyncMutex::new(())),
            prompt_dispatch_lock: Arc::new(AsyncMutex::new(())),
            cancel_in_flight: Arc::new(AsyncMutex::new(())),
            cancel_settle_grace: CANCEL_SETTLE_GRACE,
            active_turn_steers: Arc::new(Mutex::new(None)),
            operator_waiting: Arc::default(),
            operator_released: Arc::default(),
            bridge_limits: AcpBridgeLimits::default(),
            native_auth_policy: AcpNativeAuthPolicy::Deny,
            native_bootstrap_slot: Arc::new(tokio::sync::Semaphore::new(1)),
            cancel_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            cancel_notify: Arc::new(tokio::sync::Notify::new()),
            updates: Arc::new(TurnActivity::new()),
            child: Arc::new(Mutex::new(None)),
            kill_tx: Mutex::new(None),
            child_pid: std::sync::atomic::AtomicU32::new(0),
            child_pgid: std::sync::atomic::AtomicU32::new(0),
            child_identity: Mutex::new(None),
            child_exit_confirmed: Mutex::new(Arc::new(std::sync::atomic::AtomicBool::new(false))),
            harness: None,
            init_timeout: INIT_TIMEOUT,
            session_open_timeout: SESSION_OPEN_TIMEOUT,
            turn_timeout_override: None,
            steer_timeout_override: None,
            steering_unsupported: std::sync::atomic::AtomicBool::new(false),
            env_remove: Vec::new(),
            hook_context: None,
            permission_port: None,
            hook_record_port: None,
            permission_deadline: None,
            lifecycle_record_timeout: DEFAULT_LIFECYCLE_RECORD_TIMEOUT,
            recent_error_stderr: Arc::new(RecentErrorStderrRing::new()),
            memory_limits: nexus_common::ScopeMemoryLimits::default(),
            mcp_preflight_options: None,
            mcp_tools_status: Arc::new(Mutex::new(None)),
        }
    }

    /// Override the bounded timeout and retry settings used for MCP Hub preflight warming.
    pub fn with_mcp_preflight_options(
        mut self,
        opts: nexus_common::McpHubPreflightOptions,
    ) -> Self {
        self.mcp_preflight_options = Some(opts);
        self
    }

    /// Return the most recent MCP tool connectivity status for this engine's session, if checked.
    pub fn mcp_tools_status(&self) -> Option<McpToolsStatus> {
        self.mcp_tools_status.lock().unwrap().clone()
    }

    fn effective_mcp_preflight_options(&self) -> nexus_common::McpHubPreflightOptions {
        self.mcp_preflight_options.unwrap_or_default()
    }

    /// Run a non-blocking background MCP tool availability check after a session has already
    /// opened. Never counts toward the revive attempt timeout and never reloads or terminates a
    /// loaded session.
    async fn spawn_verify_mcp_tools_after_open(&self, open_kind: &'static str, ctx: &LaunchCtx) {
        if ctx.suppress_acp_mcp {
            return;
        }
        let Some(hub) = ctx.mcp_hub.clone() else {
            return;
        };
        let opts = self.effective_mcp_preflight_options();
        let check_opts = nexus_common::McpHubPreflightOptions::single_check(opts.attempt_timeout);
        let status_slot = self.mcp_tools_status.clone();
        let harness = self
            .harness
            .as_ref()
            .map(HarnessId::as_str)
            .unwrap_or("acp")
            .to_string();
        let (recorder, sid) = {
            let guard = self.conn.lock().await;
            guard
                .as_ref()
                .map(|live| (live.lifecycle_recorder.clone(), live.session_id.clone()))
                .unwrap_or((None, None))
        };

        tokio::spawn(async move {
            match nexus_common::preflight_warm_mcp_hub(&hub, check_opts).await {
                Ok(report) if report.tool_count > 0 => {
                    tracing::info!(
                        target: "nexus_agent::acp",
                        event = "acp.mcp.verify",
                        outcome = "ok",
                        open_kind,
                        harness = %harness,
                        tool_count = report.tool_count,
                        elapsed_ms = report.elapsed_ms,
                        "MCP tools verified in background after session open"
                    );
                    *status_slot.lock().unwrap() = Some(McpToolsStatus {
                        connected: true,
                        tool_count: report.tool_count,
                        retried: false,
                        warning: None,
                    });
                }
                other => {
                    let reason = match other {
                        Ok(_) => "tool hub returned zero tools".to_string(),
                        Err(err) => err.message,
                    };
                    let warning = "This agent started without its Nexus tools connected. Check the MCP tool hub and restart the agent if tools are needed.".to_string();
                    tracing::warn!(
                        target: "nexus_agent::acp",
                        event = "acp.mcp.verify",
                        outcome = "missing_tools",
                        open_kind,
                        harness = %harness,
                        reason = %reason,
                        "{warning}"
                    );
                    if let (Some(recorder), Some(sid)) = (recorder.as_ref(), sid.as_ref()) {
                        recorder.record(
                            sid.0.as_ref(),
                            "mcp/tools_unavailable",
                            serde_json::json!({
                                "openKind": open_kind,
                                "retried": false,
                                "reason": reason,
                                "message": warning,
                            }),
                        );
                    }
                    *status_slot.lock().unwrap() = Some(McpToolsStatus {
                        connected: false,
                        tool_count: 0,
                        retried: false,
                        warning: Some(warning),
                    });
                }
            }
        });
    }

    /// Capture daemon-verified identity and hook ports before native initialization.
    /// The captured record port takes precedence over low-level test port builders.
    pub fn with_hook_context(mut self, context: Option<AcpHookContext>) -> Self {
        self.hook_context = context;
        self
    }

    /// Attach a [`nexus_harness_core::HookDecisionPort`] to forward standard ACP v1
    /// `session/request_permission` requests instead of legacy unattended auto-approval.
    pub fn with_permission_port(
        mut self,
        port: Arc<dyn nexus_harness_core::HookDecisionPort>,
    ) -> Self {
        self.permission_port = Some(port);
        self
    }

    /// Attach a record-first [`nexus_harness_core::HookRecordPort`] (`T-209` / `T-341`) to record
    /// permission requests/settlements and coarse body-free headless ACP lifecycle transitions.
    pub fn with_hook_record_port(
        mut self,
        port: Arc<dyn nexus_harness_core::HookRecordPort>,
    ) -> Self {
        self.hook_record_port = Some(port);
        self
    }

    /// Override the bounded decision deadline for [`Self::with_permission_port`].
    pub fn with_permission_deadline(mut self, deadline: Duration) -> Self {
        self.permission_deadline = Some(deadline);
        self
    }

    /// Override the bounded per-record append timeout for headless ACP lifecycle listener records
    /// emitted through [`Self::with_hook_record_port`].
    pub fn with_lifecycle_record_timeout(mut self, timeout: Duration) -> Self {
        self.lifecycle_record_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Defer model-category writes for an adapter pending authenticated verification.
    /// This does not hide native state or disable unrelated configuration. The
    /// default preserves existing admission; it is not a certification claim.
    pub fn with_model_configuration_verified(self, verified: bool) -> Self {
        self.native_state
            .lock()
            .unwrap()
            .set_model_configuration_verified(verified);
        self
    }

    /// Remove additional inherited environment variables from the spawned child before applying
    /// [`HarnessCommand::env`]. Adapters use this to strip ambient provider API keys that would
    /// hijack account-based authentication unless explicitly supplied in `ctx.env`.
    pub fn with_env_remove(mut self, keys: Vec<String>) -> Self {
        self.env_remove = keys;
        self
    }

    /// Attach systemd `MemoryHigh` / `MemoryMax` scope limits applied when spawning the ACP child.
    pub fn with_memory_limits(mut self, limits: nexus_common::ScopeMemoryLimits) -> Self {
        self.memory_limits = limits;
        self
    }

    /// Return the configured systemd scope memory limits for this ACP engine.
    pub fn memory_limits(&self) -> &nexus_common::ScopeMemoryLimits {
        &self.memory_limits
    }

    /// Seed immutable reporting before connection initialization. Only the supplied profile's
    /// verified dialect is decoded; this does not register support for any built-in harness.
    pub fn with_reporting(mut self, reporting: Option<super::AdapterModelReporting>) -> Self {
        self.model_metadata = Arc::new(Mutex::new(ModelMetadataCollector::new(reporting.clone())));
        self.reporting = reporting;
        self
    }

    pub fn reporting(&self) -> Option<&super::AdapterModelReporting> {
        self.reporting.as_ref()
    }

    /// A fresh engine that can classify structured ACP prompt failures for `harness`.
    pub fn for_harness(harness: HarnessId) -> Self {
        let mut engine = Self::new();
        engine.updates = Arc::new(TurnActivity::for_harness(Some(harness.clone())));
        engine.harness = Some(harness);
        engine
    }

    /// Read protocol evidence only; absence of a locally active call never proves native idle.
    pub fn observe_turn(&self) -> TurnObservation {
        self.evidence.lock().unwrap().snapshot()
    }

    /// Forward an accepted mid-turn `UserInput` event into the active turn's live relay channel,
    /// atomically resetting `AcpBlockIdTracker` so pre-steer text flushes first and post-steer
    /// text receives a fresh `itemId`.
    pub fn relay_mid_turn_user_input(&self, event: StreamEvent) -> bool {
        self.updates.push_live_user_input(event)
    }

    /// Positive idle check for mode-switch teardown (invoked while `turn_lock` is already held).
    /// Returns `true` for `VerifiedIdle`, OR for a freshly opened/resumed ACP session (`Unknown`)
    /// with zero active/unresolved wire prompt requests AND zero pending tool calls (T-1184).
    pub fn is_idle_for_teardown(&self) -> bool {
        let evidence = self.evidence.lock().unwrap();
        if !evidence.pending_tool_calls.is_empty() {
            return false;
        }
        match evidence.state {
            TurnState::VerifiedIdle => true,
            TurnState::Unknown => evidence.current_request.is_none() && !evidence.older_unresolved,
            TurnState::NativeOpen | TurnState::Unavailable => false,
        }
    }

    /// Number of in-flight ACP tool calls currently tracked on this binding (T-1184).
    pub fn pending_tool_call_count(&self) -> usize {
        self.evidence.lock().unwrap().pending_tool_calls.len()
    }

    /// Apply a desired ACP session mode (e.g. `"auto"`, `"plan"`, `"accept-edits"`) immediately
    /// after `session/new` or `session/resume` when advertised by the server's native catalog.
    ///
    /// Returns `Ok(true)` if the session is already in `mode_id` or the mode setter succeeded,
    /// `Ok(false)` if the connected server does not advertise `mode_id` or rejected the setter
    /// (logged as a warning rather than aborting session open/resume).
    pub async fn apply_session_mode(&self, mode_id: &str) -> Result<bool, NexusError> {
        let mode_id = mode_id.trim();
        if mode_id.is_empty() {
            return Ok(false);
        }
        let (session_id, supports_set_mode, already_mode, mode_config_opt) = {
            let guard = self.conn.lock().await;
            let Some(live) = guard.as_ref() else {
                return Ok(false);
            };
            let Some(sid) = live.session_id.as_ref() else {
                return Ok(false);
            };
            let state = self.native_state.lock().unwrap();
            let Some(session) = state.session.as_ref() else {
                return Ok(false);
            };
            let current_mode = session["modes"]["currentModeId"].as_str();
            let has_mode = session["modes"]["availableModes"]
                .as_array()
                .is_some_and(|modes| modes.iter().any(|m| m["id"].as_str() == Some(mode_id)));
            let config_opt = session["configOptions"]
                .as_array()
                .and_then(|opts| {
                    opts.iter().find(|opt| {
                        (opt["category"].as_str() == Some("mode")
                            || opt["id"].as_str() == Some("mode"))
                            && opt["options"].as_array().is_some_and(|vals| {
                                vals.iter().any(|v| v["value"].as_str() == Some(mode_id))
                            })
                    })
                })
                .and_then(|opt| {
                    let id = opt["id"].as_str()?.to_string();
                    let cur = opt["currentValue"].as_str().map(ToOwned::to_owned);
                    Some((id, cur))
                });
            (
                sid.0.to_string(),
                has_mode,
                current_mode == Some(mode_id),
                config_opt,
            )
        };

        if already_mode {
            return Ok(true);
        }
        if supports_set_mode {
            match self
                .acp_call(
                    "session/set_mode",
                    serde_json::json!({
                        "sessionId": session_id,
                        "modeId": mode_id,
                    }),
                )
                .await
            {
                Ok(_) => return Ok(true),
                Err(err) => {
                    warn!(
                        target: "nexus_agent::acp",
                        mode_id,
                        code = err.code,
                        message = %err.message,
                        "ACP session/set_mode failed; checking configOptions mode fallback"
                    );
                }
            }
        }
        if let Some((config_id, current_val)) = mode_config_opt {
            if current_val.as_deref() == Some(mode_id) {
                return Ok(true);
            }
            match self
                .acp_call(
                    "session/set_config_option",
                    serde_json::json!({
                        "sessionId": session_id,
                        "configId": config_id,
                        "value": mode_id,
                    }),
                )
                .await
            {
                Ok(_) => return Ok(true),
                Err(err) => {
                    warn!(
                        target: "nexus_agent::acp",
                        mode_id,
                        config_id,
                        code = err.code,
                        message = %err.message,
                        "ACP session/set_config_option(mode) failed; keeping server default mode"
                    );
                }
            }
        }
        Ok(false)
    }

    /// Override the ACP `initialize` handshake deadline for an embedded engine.
    pub fn with_init_timeout(mut self, timeout: Duration) -> Self {
        self.init_timeout = timeout;
        self
    }

    /// Override the ACP session-open deadline for an embedded engine.
    ///
    /// Normal adapters retain the conservative 60-second production default. This seam is also
    /// used by the hermetic liveness regressions so a deliberately silent fake bridge fails fast.
    pub fn with_session_open_timeout(mut self, timeout: Duration) -> Self {
        self.session_open_timeout = timeout;
        self
    }

    /// Override the per-turn timeout for hermetic tests without touching process-global env.
    #[doc(hidden)]
    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout_override = Some(timeout);
        self
    }

    /// Override the `_session/steering` RPC timeout for hermetic tests.
    #[doc(hidden)]
    pub fn with_steer_timeout(mut self, timeout: Duration) -> Self {
        self.steer_timeout_override = Some(timeout);
        self
    }

    /// Override the bounded grace period for `session/cancel` prompt settlement (hermetic tests).
    #[doc(hidden)]
    pub fn with_cancel_settle_grace(mut self, grace: Duration) -> Self {
        self.cancel_settle_grace = grace;
        self
    }

    /// Return the ACP server version advertised in `initialize.agentInfo.version` (if present).
    pub fn agent_info_version(&self) -> Option<String> {
        let state = self.native_state.lock().unwrap();
        let init = state.initialize.as_ref()?;
        init.pointer("/agentInfo/version")
            .or_else(|| init.pointer("/agent_info/version"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned)
    }

    /// Whether the connected ACP child advertised `_meta.steering.supported == true` during
    /// `initialize` and has not since refused `_session/steering` with `-32601`.
    pub fn supports_native_steer(&self) -> bool {
        if self
            .steering_unsupported
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return false;
        }
        let state = self.native_state.lock().unwrap();
        state
            .initialize
            .as_ref()
            .and_then(|v| v.pointer("/_meta/steering/supported"))
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    }

    fn guard_acp_prompt(&self, prompt: String, bypass_slash_guard: bool) -> Result<String, String> {
        if bypass_slash_guard {
            return Ok(prompt);
        }
        let advertised = self.updates.advertised_commands.lock().unwrap();
        match classify_acp_slash_prompt(&prompt, advertised.as_ref()) {
            AcpSlashPromptDecision::PassThrough(text) => Ok(text),
            AcpSlashPromptDecision::EscapedPlainText(escaped) => {
                debug!(
                    target: "nexus_agent::acp",
                    "escaped unadvertised leading-slash prompt as plain text before ACP dispatch"
                );
                Ok(escaped)
            }
            AcpSlashPromptDecision::Rejected { reason } => Err(reason),
        }
    }

    /// Send an ACP `_session/steering` request with `_meta.steering.idleBehavior = "promptRequired"`
    /// into the currently running turn WITHOUT acquiring `turn_lock`.
    pub async fn steer_active_turn(
        &self,
        prompt: String,
    ) -> Result<super::NativeSteerOutcome, super::NativeSteerError> {
        use super::{NativeSteerError, NativeSteerOutcome};
        use nexus_contracts::{codes, ContractError};

        if !self.supports_native_steer() {
            return Err(NativeSteerError::Unsupported);
        }
        let prompt = self.guard_acp_prompt(prompt, false).map_err(|reason| {
            NativeSteerError::RejectedBeforeWrite(ContractError {
                code: codes::INVALID_PARAMS,
                message: reason,
            })
        })?;
        if self.evidence.lock().unwrap().native_stop.is_some() {
            return Ok(NativeSteerOutcome::PromptRequired);
        }
        let (connection, connection_owner, session_id, protocol) = {
            let guard = self.conn.lock().await;
            let live = guard.as_ref().ok_or_else(|| {
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "acp engine not connected".into(),
                })
            })?;
            let session_id = live.session_id.clone().ok_or_else(|| {
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "no active session (open or resume first)".into(),
                })
            })?;
            (
                live.connection.clone(),
                live.model_connection_owner.clone(),
                session_id,
                live.protocol.clone(),
            )
        };

        let params = serde_json::json!({
            "sessionId": session_id.0,
            "prompt": [{ "type": "text", "text": prompt }],
            "_meta": {
                "steering": {
                    "idleBehavior": "promptRequired"
                }
            }
        });
        let sent = protocol
            .send_legacy_request(
                &connection,
                agent_client_protocol::UntypedMessage {
                    method: "_session/steering".into(),
                    params,
                },
            )
            .map_err(|err| {
                let code = if is_transient_acp_admission_refusal(&err) {
                    codes::ACTIVE_TURN_REQUIRED
                } else {
                    err.code.into()
                };
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code,
                    message: err.message,
                })
            })?;

        let steer_timeout = self.steer_timeout_override.unwrap_or(STEER_RPC_TIMEOUT);
        match tokio::time::timeout(steer_timeout, sent.block_task()).await {
            Ok(Ok(response)) => match response.get("outcome").and_then(serde_json::Value::as_str) {
                Some("injected") => {
                    self.updates.touch_progress();
                    Ok(NativeSteerOutcome::Injected)
                }
                Some("promptRequired") => {
                    // T-1789: The ACP server explicitly confirmed no turn is active on this live
                    // session. If `PromptEvidence` is still `Unknown` (e.g. post-restart resume)
                    // with zero active/unresolved requests and zero pending tool calls, promote to
                    // `VerifiedIdle` so `observe_turn()` clears stale busy state immediately.
                    if let Ok(mut facts) = self.evidence.lock() {
                        if facts.connection == connection_owner
                            && facts.state == TurnState::Unknown
                            && facts.current_request.is_none()
                            && !facts.older_unresolved
                            && facts.pending_tool_calls.is_empty()
                            && facts.native_stop.is_none()
                        {
                            facts.state = TurnState::VerifiedIdle;
                            facts.revision += 1;
                        }
                    }
                    Ok(NativeSteerOutcome::PromptRequired)
                }
                Some("startedNewTurn") => {
                    self.updates.touch();
                    Ok(NativeSteerOutcome::StartedNewTurn)
                }
                _ => Err(NativeSteerError::Uncertain(format!(
                    "unexpected _session/steering response: {response}"
                ))),
            },
            Ok(Err(err)) => {
                let code: i32 = err.code.into();
                if code == -32601 {
                    self.steering_unsupported
                        .store(true, std::sync::atomic::Ordering::Release);
                    Err(NativeSteerError::Unsupported)
                } else if code == -32602 || code == -32002 {
                    Err(NativeSteerError::RejectedBeforeWrite(ContractError {
                        code,
                        message: err.message,
                    }))
                } else {
                    Err(NativeSteerError::Uncertain(format!(
                        "_session/steering RPC failed after send (code {code}): {}",
                        err.message
                    )))
                }
            }
            Err(_) => Err(NativeSteerError::Uncertain(format!(
                "_session/steering timed out after {}s; delivery outcome unknown",
                steer_timeout.as_secs()
            ))),
        }
    }

    /// Inject a non-destructive mid-turn steer by sending a concurrent `session/prompt` request
    /// on the live ACP session WITHOUT sending `session/cancel` and WITHOUT acquiring `turn_lock`.
    ///
    /// Used by adapters whose ACP server natively accepts a concurrent `session/prompt` during an
    /// active turn to redirect the running agent in-place (keeping running tools/subagents alive).
    /// Returns `Ok(NativeSteerOutcome::PromptRequired)` with zero side effects when no turn is
    /// active so callers fall back cleanly to normal idle prompt submission.
    pub async fn steer_via_prompt(
        &self,
        prompt: String,
    ) -> Result<super::NativeSteerOutcome, super::NativeSteerError> {
        use super::{NativeSteerError, NativeSteerOutcome};
        use nexus_contracts::{codes, ContractError};

        if self.active_turn_steers.lock().unwrap().is_none() {
            return Ok(NativeSteerOutcome::PromptRequired);
        }
        let prompt = self.guard_acp_prompt(prompt, false).map_err(|reason| {
            NativeSteerError::RejectedBeforeWrite(ContractError {
                code: codes::INVALID_PARAMS,
                message: reason,
            })
        })?;
        let _dispatch_guard = self.prompt_dispatch_lock.lock().await;
        // Register our completion waiter atomically BEFORE committing the write to stdin.
        // If the primary turn already drained and disarmed `active_turn_steers`, return
        // `PromptRequired` with zero wire frames written. If registration succeeds, the primary
        // turn cannot drop `relay_guard`, emit `TurnEnd`, or release `turn_lock` until `done_tx`
        // resolves or drops.
        let done_tx = {
            let mut active = self.active_turn_steers.lock().unwrap();
            let Some(waiters) = active.as_mut() else {
                return Ok(NativeSteerOutcome::PromptRequired);
            };
            let (tx, rx) = oneshot::channel();
            waiters.push(rx);
            tx
        };
        let (connection, session_id, protocol) = {
            let guard = self.conn.lock().await;
            let live = guard.as_ref().ok_or_else(|| {
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "acp engine not connected".into(),
                })
            })?;
            let session_id = live.session_id.clone().ok_or_else(|| {
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "no active session (open or resume first)".into(),
                })
            })?;
            (live.connection.clone(), session_id, live.protocol.clone())
        };
        let acp_session = session_id.0.clone();
        let request = PromptRequest::new(
            session_id,
            vec![ContentBlock::Text(TextContent::new(prompt))],
        );
        let prepared = protocol
            .prepare_legacy_prompt_write(&request)
            .map_err(|message| {
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message,
                })
            })?;
        let (prompt_turn, write_admitted_rx) = protocol
            .commit_legacy_prompt_write(&connection, &acp_session, request, prepared, || true)
            .map_err(|err| {
                let message = match err {
                    super::session_protocol::PromptCommitError::AttemptClosed => {
                        "steer prompt attempt closed before adapter entry".into()
                    }
                    super::session_protocol::PromptCommitError::DisconnectedOrStaleRoot(m)
                    | super::session_protocol::PromptCommitError::Serialization(m) => m,
                };
                NativeSteerError::RejectedBeforeWrite(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message,
                })
            })?;

        let steer_timeout = self.steer_timeout_override.unwrap_or(STEER_RPC_TIMEOUT);
        match tokio::time::timeout(steer_timeout, write_admitted_rx).await {
            Ok(Ok(Ok(()))) => {
                self.updates.touch();
                // Keep `done_tx` alive until the concurrent steer `session/prompt` RPC settles so
                // the primary turn keeps `relay_guard` and `turn_lock` open across all post-req1
                // steered output until every steer response finishes.
                tokio::spawn(async move {
                    let _done = done_tx;
                    let _ = prompt_turn.block_task().await;
                });
                Ok(NativeSteerOutcome::Injected)
            }
            Ok(Ok(Err(message))) => Err(NativeSteerError::Uncertain(message)),
            Ok(Err(_)) => Err(NativeSteerError::Uncertain(
                "native ACP connection closed before steer prompt write completed".into(),
            )),
            Err(_) => Err(NativeSteerError::Uncertain(format!(
                "concurrent session/prompt steer write timed out after {}s",
                steer_timeout.as_secs()
            ))),
        }
    }

    /// Nonblocking busy check over `turn_lock`, covering both internal and public ACP turns.
    async fn lock_turn(&self, operator: bool) -> NativeTurnGuard {
        use std::sync::atomic::Ordering;
        if operator {
            struct Ticket<'a>(&'a AcpEngine);
            impl Drop for Ticket<'_> {
                fn drop(&mut self) {
                    self.0.operator_waiting.fetch_sub(1, Ordering::SeqCst);
                    self.0.operator_released.notify_waiters();
                }
            }
            self.operator_waiting.fetch_add(1, Ordering::SeqCst);
            let ticket = Ticket(self);
            let guard = NativeTurnGuard::new(
                self.turn_lock.clone().lock_owned().await,
                self.evidence.clone(),
            );
            drop(ticket);
            return guard;
        }
        loop {
            loop {
                let released = self.operator_released.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                    break;
                }
                released.await;
            }
            let guard = NativeTurnGuard::new(
                self.turn_lock.clone().lock_owned().await,
                self.evidence.clone(),
            );
            if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                return guard;
            }
        }
    }

    pub fn is_turn_busy(&self) -> bool {
        self.turn_lock.try_lock().is_err()
    }

    /// Acquire exclusive ownership of `turn_lock` without blocking, for destructive lifecycle
    /// teardown (such as mode switching) that must exclude concurrent turns while verifying idle.
    pub fn try_lock_turn_owned(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.turn_lock.clone().try_lock_owned().ok()
    }

    /// Wait until any holder of `turn_lock` releases it.
    pub async fn wait_for_turn_idle(&self) {
        let _ = self.turn_lock.lock().await;
    }

    #[doc(hidden)]
    pub async fn lock_conn_for_test(&self) -> impl Drop + '_ {
        self.conn.lock().await
    }

    #[doc(hidden)]
    pub async fn rebind_bridge_root_for_test(&self, root: &str) {
        if let Some(live) = self.conn.lock().await.as_ref() {
            live.protocol.bind_root(root);
        }
    }

    #[doc(hidden)]
    pub fn install_live_owned_for_test(
        &self,
    ) -> (u64, tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) {
        let (token, rx) = self.updates.install_live_owned();
        (token.0, rx)
    }

    #[doc(hidden)]
    pub fn clear_live_owned_for_test(&self, token: u64) {
        self.updates.clear_live_owned(LiveRelayToken(token));
    }

    #[doc(hidden)]
    pub fn push_test_event_for_test(&self, event: StreamEvent) {
        let _ = self.updates.push_event(event);
    }

    async fn terminate_timed_out_session_open(&self) {
        self.kill().await;
        // Drop the stale SDK connection as well as its shutdown sender. A resume timeout must not
        // let the service's same-connection fresh-session fallback issue another request against
        // a process tree we just reaped.
        self.conn.lock().await.take();
    }

    /// The harness's ACP session id assigned by `session/new` / `session/load` (the resume key).
    /// Persisted by the daemon so a not-fresh agent can be re-spawned and resumed via
    /// `session/load`. `None` until a session is opened.
    pub async fn acp_session_id(&self) -> Option<String> {
        self.conn
            .lock()
            .await
            .as_ref()
            .and_then(|c| c.session_id.as_ref())
            .map(|s| s.0.to_string())
    }

    /// Cancel the active ACP turn for this engine's current session.
    ///
    /// Serializes concurrent cancel calls and prompt/steer writes, sends the `session/cancel`
    /// notification, advances `cancel_generation`, and waits up to a bounded grace window for
    /// any active turn supervisor to observe the cancelled `session/prompt` response and release
    /// `turn_lock` before returning.
    pub async fn cancel_active_turn(&self) -> Result<(), NexusError> {
        let _cancel_guard = self.cancel_in_flight.lock().await;
        let _dispatch_guard = self.prompt_dispatch_lock.lock().await;
        {
            // Keep the captured connection installed through this synchronous boundary. A delayed
            // cancel must not revoke a replacement connection's prompt. Raw replies and new prompt
            // registration use the same metadata exclusion; no future poll/Drop is needed to revoke.
            let guard = self.conn.lock().await;
            let (connection, session_id, model_owner, protocol) = {
                let live = guard
                    .as_ref()
                    .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
                let session_id = live.session_id.clone().ok_or_else(|| {
                    NexusError::Adapter("no active session (open or resume first)".into())
                })?;
                (
                    live.connection.clone(),
                    session_id,
                    live.model_connection_owner.clone(),
                    live.protocol.clone(),
                )
            };
            let mut metadata = self.model_metadata.lock().unwrap();
            protocol
                .send_legacy_notification(&connection, CancelNotification::new(session_id.clone()))
                .map_err(|e| NexusError::Adapter(format!("session/cancel failed: {e}")))?;
            {
                let facts = self.evidence.lock().unwrap();
                if facts.connection == model_owner {
                    // Request IDs are protocol values, not necessarily safe log strings.
                    let request_id_hash = facts.current_request.as_ref().map(|id| {
                        nexus_common::input_receipt::sha256_hex_parts(&[
                            "acp-session-prompt",
                            &id.to_string(),
                        ])
                    });
                    info!(
                        phase = "stop.acp_cancel_enqueued",
                        at_ms = nexus_common::now(),
                        observation_owner = %facts.owner,
                        observation_revision = facts.revision,
                        request_id_hash = request_id_hash.as_deref().unwrap_or("none"),
                        "ACP cancel notification locally enqueued; awaiting bounded turn settlement"
                    );
                }
            }
            metadata.cancel_prompt(&model_owner, &session_id.0);
            self.updates.reset_block_ids();
            self.cancel_generation
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.cancel_notify.notify_waiters();
        }
        // Wait for any active turn supervisor to observe the child's cancelled prompt settlement
        // (or hit `cancel_settle_grace`) and drop `turn_lock` before returning.
        if self.turn_lock.try_lock().is_err() {
            let wait_budget = self.cancel_settle_grace + Duration::from_millis(500);
            let _ = tokio::time::timeout(wait_budget, self.turn_lock.lock()).await;
        }
        Ok(())
    }

    /// Explicit operator Stop: acknowledge native cancellation admission promptly while retaining
    /// the exact native prompt's serialization until its correlated terminal response arrives.
    /// Legacy interrupt-and-send intentionally retains `cancel_active_turn`'s local release.
    pub async fn stop_active_turn_native(&self) -> Result<(), NexusError> {
        let conn = self.conn.lock().await;
        let live = conn
            .as_ref()
            .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
        let session_id = live
            .session_id
            .clone()
            .ok_or_else(|| NexusError::Adapter("no active session".into()))?;
        let mut metadata = self.model_metadata.lock().unwrap();
        let mut facts = self.evidence.lock().unwrap();
        if facts.connection != live.model_connection_owner
            || facts.state == TurnState::Unavailable
            || facts.older_unresolved
        {
            return Err(NexusError::Adapter(
                "ACP Stop requires an unambiguous live native prompt".into(),
            ));
        }
        let request = match facts.current_request.clone() {
            Some(request) => request,
            None => {
                // T-1789: After a daemon restart / session resume (or once a turn has already
                // ended), `PromptEvidence` starts in `TurnState::Unknown` with no active
                // `current_request`, no `older_unresolved`, no pending tool calls, and no
                // unresolved `native_stop` (the same positive idle condition as
                // `is_idle_for_teardown`). Promote to `VerifiedIdle` and settle cleanly as
                // already idle instead of returning a false adapter error.
                if facts.pending_tool_calls.is_empty() && facts.native_stop.is_none() {
                    let previous_state = facts.state;
                    if facts.state != TurnState::VerifiedIdle {
                        facts.state = TurnState::VerifiedIdle;
                        facts.revision += 1;
                    }
                    info!(
                        phase = "stop.acp_already_idle",
                        at_ms = nexus_common::now(),
                        observation_owner = %facts.owner,
                        observation_revision = facts.revision,
                        ?previous_state,
                        "Explicit ACP Stop observed no active native prompt; binding is idle"
                    );
                    return Ok(());
                }
                return Err(NexusError::Adapter(
                    "ACP Stop requires an active native prompt request".into(),
                ));
            }
        };
        if let Some(stop) = facts.native_stop.as_ref() {
            return if stop.connection == facts.connection
                && stop.owner == facts.owner
                && stop.request == request
            {
                Ok(())
            } else {
                Err(NexusError::Adapter(
                    "ACP Stop remains unresolved for an earlier native binding".into(),
                ))
            };
        }
        // If the parent already quiesced, claim the free mutex BEFORE enqueueing cancel. If it
        // still owns the mutex, NativeTurnGuard transfers that same guard on local completion.
        let retained_turn = self.turn_lock.clone().try_lock_owned().ok();
        if retained_turn.is_none() && !facts.engine_turn_owned {
            return Err(NexusError::Adapter(
                "ACP Stop cannot identify the current native turn owner".into(),
            ));
        }
        live.protocol
            .send_legacy_notification(
                &live.connection,
                CancelNotification::new(session_id.clone()),
            )
            .map_err(|error| {
                warn!(
                    phase = "stop.acp_cancel_failed",
                    at_ms = nexus_common::now(),
                    observation_owner = %facts.owner,
                    observation_revision = facts.revision,
                    %error,
                    "ACP session/cancel notification failed"
                );
                NexusError::Adapter(format!("session/cancel failed: {error}"))
            })?;
        let request_id_hash = nexus_common::input_receipt::sha256_hex_parts(&[
            "acp-session-prompt",
            &request.to_string(),
        ]);
        info!(
            phase = "stop.acp_cancel_enqueued",
            at_ms = nexus_common::now(),
            observation_owner = %facts.owner,
            observation_revision = facts.revision,
            %request_id_hash,
            native_settlement_required = true,
            "Explicit ACP Stop enqueued; exact native turn admission remains held"
        );
        facts.native_stop = Some(NativeStopFence {
            connection: facts.connection.clone(),
            owner: facts.owner.clone(),
            request,
        });
        metadata.cancel_prompt(&live.model_connection_owner, &session_id.0);
        let release_notify = facts.current_release_notify.take();
        drop(facts);
        if let Some(turn) = retained_turn {
            let mut retained = NativeTurnGuard::new(turn, self.evidence.clone());
            retained.release_notify = release_notify;
            drop(retained);
        }
        // No cancel_generation change: notification admission is never terminal evidence.
        Ok(())
    }

    async fn wait_for_cancel_after(&self, observed_generation: u64) {
        wait_for_cancel_after_shared(
            &self.cancel_generation,
            &self.cancel_notify,
            observed_generation,
        )
        .await
    }

    /// Install the realtime relay channel for the turn about to be injected: each renderable
    /// `session/update` is forwarded here AS IT ARRIVES, so the caller emits bounded
    /// `agent.update` deltas (true streaming) instead of waiting for turn-end. Pair with
    /// [`AcpEngine::clear_live`].
    pub fn install_live(&self) -> tokio::sync::mpsc::UnboundedReceiver<StreamEvent> {
        self.updates.install_live()
    }

    /// Close the realtime relay channel at turn-end (drops the sender → the drain loop ends).
    pub fn clear_live(&self) {
        self.updates.clear_live();
    }

    /// Install a persistent unsolicited-update relay for `session/update` notifications that
    /// arrive while no `session/prompt` turn is active.
    pub fn install_unsolicited_relay(
        &self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<UnsolicitedRelayItem> {
        self.updates.install_unsolicited_relay()
    }

    /// Detach the persistent unsolicited-update relay (drops the sender so the relay task exits).
    pub fn clear_unsolicited_relay(&self) {
        self.updates.clear_unsolicited_relay();
    }

    /// The OS PID of the spawned harness child, or `None` if no child has been spawned.
    /// Useful for tests that need to verify process liveness after a kill without
    /// holding a reference to the `Child` handle.
    pub fn spawned_pid(&self) -> Option<u32> {
        let pid = self.child_pid.load(std::sync::atomic::Ordering::Acquire);
        if pid == 0 {
            None
        } else {
            Some(pid)
        }
    }

    /// Exact OS process tuple captured for the spawned ACP harness process group.
    pub fn runtime_process_ids(&self) -> Option<RuntimeProcessIds> {
        let os_pid = self.child_pid.load(std::sync::atomic::Ordering::Acquire);
        let os_pgid = self.child_pgid.load(std::sync::atomic::Ordering::Acquire);
        if os_pid == 0 || os_pgid == 0 {
            return None;
        }
        Some(RuntimeProcessIds { os_pid, os_pgid })
    }

    /// Physical ownership of this engine's exact spawned child. Connection/readiness caches are
    /// not exit evidence. Unreadable identities and another PID generation remain unknown until
    /// the task owning the Child positively reaps it and completes process-group cleanup.
    pub fn native_owner_alive(&self) -> Option<bool> {
        if self.spawned_pid().is_none()
            || self.child_exit_confirmed.lock().unwrap().load(std::sync::atomic::Ordering::Acquire)
        {
            return Some(false);
        }
        let expected = (*self.child_identity.lock().unwrap())?;
        match probe_process_identity(expected.ids.os_pid) {
            ProcessIdentityProbe::Found(current)
                if current.ids == expected.ids
                    && current.start_time_ticks.is_some()
                    && current.start_time_ticks == expected.start_time_ticks
                    && current.is_live =>
            {
                Some(true)
            }
            // Even a missing root may still have owned descendants; only completed cleanup
            // publishes false. The existing connection task already waits/reaps that exact Child.
            _ => None,
        }
    }

    /// True once a live connection has been established.
    pub async fn is_connected(&self) -> bool {
        self.conn.lock().await.is_some()
    }

    /// Terminate the spawned harness process group. No-op if the process has already exited or was
    /// never spawned. Called by the `kill=true` path in `admin.remove`.
    ///
    /// After initialization completes, `run_connection` owns the `Child` (it called
    /// `child_arc.take()` at startup). So this method fires a oneshot kill signal instead of
    /// directly signalling a shared Arc: the connection task receives the signal on its select
    /// branch and terminates the child's process group. This avoids any
    /// ownership race — the task that holds the child is always the one that kills it.
    ///
    /// As a backstop for the narrow window before `run_connection` takes the child (i.e. kill
    /// fires during the initialize handshake), the Arc path is still attempted first. Shutdown
    /// signals the harness's isolated process group (`SIGTERM` then `SIGKILL`) so wrapper
    /// descendants are terminated even if they reparent to init; the returned future resolves only
    /// after bounded group shutdown completes or is reported.
    pub async fn kill(&self) {
        if let Some(live) = self.conn.lock().await.as_ref() {
            live.protocol.retire_observation();
        }
        self.model_metadata.lock().unwrap().close_current();
        {
            let mut evidence = self.evidence.lock().unwrap();
            let connection = evidence.connection.clone();
            evidence.disconnected(&connection);
        }
        self.updates.reset_block_ids();
        // Backstop: if kill fires during the initialize handshake before run_connection has taken
        // the child out of the Arc, directly kill it here.
        let early_child = {
            let mut guard = self.child.lock().unwrap();
            guard.take()
        };
        let killed_early = if let Some(mut child) = early_child {
            let pgid = child.id();
            terminate_child_process_tree(&mut child, PROCESS_TREE_TERM_GRACE, "early kill").await;
            if owned_child_cleanup_confirmed(&mut child, pgid) {
                self.child_exit_confirmed.lock().unwrap().store(true, std::sync::atomic::Ordering::Release);
            }
            info!(target: "nexus_agent::acp", "kill: terminated process group via Arc (early-kill path, before run_connection took ownership)");
            true
        } else {
            false
        };
        // Primary path: signal run_connection to kill its owned child. This is what fires in the
        // normal case (connection is live, run_connection has ownership of the child).
        let tx = self.kill_tx.lock().unwrap().take();
        if let Some(tx) = tx.filter(|_| !killed_early) {
            // Ignore send errors: if the receiver is gone the connection task has already ended,
            // which means the process is already dead (or being reaped). This is a no-op.
            let (complete_tx, complete_rx) = oneshot::channel();
            if tx.send(complete_tx).is_ok() {
                let max_wait = PROCESS_TREE_TERM_GRACE + PROCESS_TREE_REAP_GRACE;
                if tokio::time::timeout(max_wait, complete_rx).await.is_err() {
                    warn!(
                        target: "nexus_agent::acp",
                        wait_ms = max_wait.as_millis() as u64,
                        "kill: process-group shutdown did not acknowledge before the bounded deadline"
                    );
                }
            }
            info!(target: "nexus_agent::acp", "kill: completed process-group shutdown via owned child");
        } else {
            debug!(target: "nexus_agent::acp", "kill: no kill signal available (already fired, or never spawned)");
        }
    }

    /// Build a CLI probe with the same provider homes, identity scrubbing and cwd as ACP.
    /// The caller supplies probe arguments; never forward ACP arguments to a version check.
    pub fn cli_probe(&self, program: &str, cmd: &HarnessCommand) -> Command {
        if cfg!(windows) && nexus_harness_core::is_windows_batch_shim(std::path::Path::new(program))
        {
            if let Ok(spec @ nexus_harness_core::WindowsCommandLaunch::Direct { .. }) =
                nexus_harness_core::resolve_windows_cmd_launch_spec(
                    program,
                    &[],
                    cmd.cwd.as_deref().map(std::path::Path::new),
                    &cmd.env,
                    true,
                )
            {
                return self.child_command_from_spec(&spec, cmd);
            }
        }
        self.child_command(program, cmd)
    }

    fn child_command_from_spec(
        &self,
        spec: &nexus_harness_core::WindowsCommandLaunch,
        cmd: &HarnessCommand,
    ) -> Command {
        let mut command = Command::from(nexus_harness_core::build_std_command(spec));
        self.configure_child_command(&mut command, cmd);
        command
    }

    fn child_command(&self, program: &str, cmd: &HarnessCommand) -> Command {
        let mut command = Command::new(program);
        self.configure_child_command(&mut command, cmd);
        command
    }

    fn configure_child_command(&self, command: &mut Command, cmd: &HarnessCommand) {
        #[cfg(target_os = "linux")]
        // SAFETY: the keyring helper issues one async-signal-safe SYS_keyctl syscall.
        unsafe {
            command.pre_exec(nexus_common::isolate_child_session_keyring_for_pre_exec);
        }
        if let Some(cwd) = &cmd.cwd {
            command.current_dir(cwd);
        }
        // Reapply only the launch's explicit runtime identity and provider home, never a
        // stale Nexus identity from the daemon or the operator shell.
        scrub_inherited_identity_env(command);
        for key in &self.env_remove {
            command.env_remove(key);
        }
        for (key, value) in &cmd.env {
            command.env(key, value);
        }
        command.kill_on_drop(true);
    }

    /// Spawn `cmd`, wire the SDK client over its stdio, and complete the ACP `initialize`
    /// handshake. On success the live connection handle is stored for subsequent
    /// `session/new` / `session/prompt`. Idempotent guard: a second call while already
    /// connected is an error (callers open exactly once per launch).
    pub async fn spawn_and_initialize(&self, cmd: &HarnessCommand) -> Result<(), NexusError> {
        if self.conn.lock().await.is_some() {
            return Err(NexusError::Adapter("acp engine already connected".into()));
        }
        self.steering_unsupported
            .store(false, std::sync::atomic::Ordering::Release);
        self.updates.reset_advertised_commands();

        let harness_label = self
            .harness
            .as_ref()
            .map(HarnessId::as_str)
            .unwrap_or("acp");
        let scope_label = cmd
            .env
            .iter()
            .rev()
            .find(|(k, _)| k == "NEXUS_AGENT_ID")
            .map(|(_, v)| v.as_str())
            .filter(|v| !v.is_empty())
            .unwrap_or(harness_label);
        let spawn_spec =
            resolve_acp_spawn_command(scope_label, cmd, &self.memory_limits).await?;

        let preview = cmd.preview();
        let mut command = self.child_command_from_spec(&spawn_spec, cmd);
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        #[cfg(unix)]
        command.process_group(0);

        // Capture configured authority before spawn/initialize can await. Re-resolving this path
        // after initialization could grant a different directory if a symlink was retargeted.
        let configured_workspace = cmd
            .cwd
            .as_deref()
            .filter(|cwd| std::path::Path::new(cwd).is_absolute())
            .and_then(|cwd| std::path::Path::new(cwd).canonicalize().ok())
            .and_then(|cwd| cwd.to_str().map(str::to_owned));

        let spawn_started = std::time::Instant::now();
        let mut child = command.spawn().map_err(|e| {
            NexusError::Adapter(format!("failed to spawn harness `{preview}`: {e}"))
        })?;
        let process_start_ms = spawn_started.elapsed().as_millis() as u64;
        let init_started = std::time::Instant::now();

        // Record the PID immediately so kill() diagnostics and tests can verify process liveness.
        if let Some(pid) = child.id() {
            *self.child_exit_confirmed.lock().unwrap() = Arc::new(std::sync::atomic::AtomicBool::new(false));
            *self.child_identity.lock().unwrap() = match probe_process_identity(pid) {
                ProcessIdentityProbe::Found(identity) => Some(identity),
                _ => None,
            };
            self.child_pid
                .store(pid, std::sync::atomic::Ordering::Release);
            if let Some(entry) = runtime_process_ids_for_pid(pid) {
                self.child_pgid
                    .store(entry.os_pgid, std::sync::atomic::Ordering::Release);
            }
        }

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| NexusError::Adapter("harness stdin unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| NexusError::Adapter("harness stdout unavailable".into()))?;

        // Drain stderr to the tracing log so a harness that dies during init leaves a trail
        // attributed to its agent, session, and harness, and capture a bounded startup snippet
        // for early-exit diagnostics.
        let startup_stderr = Arc::new(StartupStderrCapture::new());
        self.recent_error_stderr.clear();
        if let Some(stderr) = child.stderr.take() {
            let stderr_agent_id = cmd
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_AGENT_ID")
                .map(|(_, v)| v.clone())
                .filter(|v| !v.trim().is_empty());
            let stderr_session_id = cmd
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_SESSION_ID")
                .map(|(_, v)| v.clone())
                .filter(|v| !v.trim().is_empty());
            tokio::spawn(drain_stderr(
                stderr,
                harness_label.to_string(),
                stderr_agent_id,
                stderr_session_id,
                Arc::clone(&startup_stderr),
                Arc::clone(&self.recent_error_stderr),
            ));
        } else {
            startup_stderr.mark_closed();
        }

        let (init_tx, init_rx) = oneshot::channel::<Result<(), NexusError>>();
        let (ready_tx, ready_rx) = oneshot::channel::<ConnectionTo<Agent>>();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        // Fired by the background task the moment the SDK connection ends, so a harness that
        // dies during startup fails the launch immediately instead of waiting out INIT_TIMEOUT.
        let (closed_tx, closed_rx) = oneshot::channel::<()>();
        // Kill signal: engine fires the sender; run_connection awaits the receiver on its select
        // branch, terminates the owned process group, then acknowledges completion. Created here
        // so it is set before run_connection runs, guaranteeing kill() can always reach a running
        // child and await the actual teardown boundary.
        let (kill_signal_tx, kill_signal_rx) = oneshot::channel::<oneshot::Sender<()>>();
        *self.kill_tx.lock().unwrap() = Some(kill_signal_tx);

        // Store the child in the shared Arc so `kill()` can reach it during the init window
        // (before run_connection takes it out), then pass a clone to the background task which
        // takes it out when the connection starts (for child.wait() + the kill-signal branch).
        *self.child.lock().unwrap() = Some(child);
        let child_arc = Arc::clone(&self.child);

        let connection_owner = {
            let mut evidence = self.evidence.lock().unwrap();
            let native_stop = evidence.native_stop.take();
            let released = evidence.native_stop_released.clone();
            let engine_turn_owned = evidence.engine_turn_owned;
            *evidence = PromptEvidence::new();
            evidence.native_stop = native_stop;
            evidence.engine_turn_owned = engine_turn_owned;
            evidence.native_stop_released = released;
            evidence.state = TurnState::Unknown;
            evidence.connection.clone()
        };
        self.model_metadata.lock().unwrap().begin(&connection_owner);
        self.native_state.lock().unwrap().begin(&connection_owner);
        self.updates.begin_connection(&connection_owner);
        let protocol = super::session_protocol::Bridge::new(
            self.bridge_limits.clone(),
            self.native_state.clone(),
            self.model_metadata.clone(),
            connection_owner.clone(),
            self.native_auth_policy,
            self.native_bootstrap_slot.clone(),
        );
        protocol.set_promotion_timeout(self.session_open_timeout);
        if let Some(harness) = &self.harness {
            protocol.capture_backend(harness.as_str());
        }
        let harness_name = self
            .harness
            .as_ref()
            .map(|h| h.as_str().to_owned())
            .unwrap_or_else(|| "unknown".to_string());
        let authorized_hook_context = self.hook_context.as_ref().filter(|ctx| ctx.has_authority());
        let has_hook_context_authority = authorized_hook_context.is_some();
        let effective_hook_record_port = authorized_hook_context
            .map(|ctx| ctx.record_port.clone())
            .or_else(|| self.hook_record_port.clone());
        let effective_permission_port = authorized_hook_context
            .and_then(|ctx| ctx.permission_port.clone())
            .or_else(|| self.permission_port.clone());
        let effective_runtime_id = authorized_hook_context
            .map(|ctx| ctx.runtime_id.to_string())
            .unwrap_or_else(|| connection_owner.clone());
        let lifecycle_log_dispatch = tracing::dispatcher::get_default(|d| d.clone());
        let (lifecycle_recorder, lifecycle_worker) = match effective_hook_record_port.clone() {
            Some(port) => {
                let (recorder, worker) = AcpLifecycleRecorder::spawn(
                    port,
                    harness_name.clone(),
                    effective_runtime_id.clone(),
                    self.lifecycle_record_timeout,
                    lifecycle_log_dispatch,
                );
                (Some(recorder), Some(worker))
            }
            None => (None, None),
        };
        tokio::spawn(run_connection(
            stdin,
            stdout,
            child_arc,
            Arc::clone(&self.child_exit_confirmed.lock().unwrap()),
            Arc::clone(&self.updates),
            Arc::clone(&self.evidence),
            connection_owner.clone(),
            effective_runtime_id,
            has_hook_context_authority,
            self.model_metadata.clone(),
            self.native_state.clone(),
            is_queue_backed_harness(self.harness.as_ref()),
            harness_name,
            init_tx,
            ready_tx,
            shutdown_rx,
            closed_tx,
            kill_signal_rx,
            protocol.clone(),
            effective_permission_port,
            effective_hook_record_port,
            self.permission_deadline,
            lifecycle_recorder.clone(),
            lifecycle_worker,
            self.lifecycle_record_timeout,
        ));

        // Guard against future cancellation / IPC timeout while awaiting ACP initialize: if this
        // future is dropped before handshake completion, immediately signal `run_connection` to
        // terminate and reap the entire child process group (including any spawned MCP children).
        //
        // CRITICAL (R1): Do NOT `.take()` `self.child` here! `run_connection` (already spawned
        // above) owns process-group termination + reaping (`terminate_child_process_tree`). If
        // drop stole `self.child` before `run_connection`'s first poll, `run_connection` would
        // see `None` and skip group teardown, leaking forked process-group descendants.
        struct InitCancelGuard<'a> {
            kill_tx: &'a Mutex<Option<oneshot::Sender<oneshot::Sender<()>>>>,
            armed: bool,
        }
        impl Drop for InitCancelGuard<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                if let Some(tx) = self.kill_tx.lock().unwrap().take() {
                    let (complete_tx, _complete_rx) = oneshot::channel();
                    let _ = tx.send(complete_tx);
                }
            }
        }
        let mut cancel_guard = InitCancelGuard {
            kill_tx: &self.kill_tx,
            armed: true,
        };

        // Resolve as soon as any of: initialize completes, the connection closes, or the
        // handshake times out. Racing `closed_rx` is what makes a crash-on-startup harness
        // (the pipe EOFs before a response) fail fast rather than hang for `self.init_timeout`.
        let child_pid = self.runtime_process_ids().map(|p| p.os_pid);
        let init_idle = self.init_timeout.min(INIT_IDLE_TIMEOUT);
        let mut init_timed_out = false;
        let init_result: Result<(), NexusError> = tokio::select! {
            biased;
            init = init_rx => match init {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(NexusError::Adapter(
                    "harness closed before ACP initialize completed".into(),
                )),
            },
            _ = closed_rx => Err(NexusError::Adapter(format!(
                "harness `{preview}` exited before ACP initialize completed",
            ))),
            kind = wait_for_hang_or_hard_timeout(child_pid, self.init_timeout, init_idle) => {
                init_timed_out = true;
                match kind {
                    LivenessTimeoutKind::HungIdle(d) => Err(NexusError::Adapter(format!(
                        "ACP initialize hung with no signs of life for {}s for `{preview}`",
                        d.as_secs()
                    ))),
                    LivenessTimeoutKind::HardCeiling(d) => Err(NexusError::Adapter(format!(
                        "ACP initialize timed out after {}s for `{preview}`",
                        d.as_secs()
                    ))),
                }
            }
        };
        if let Err(error) = init_result {
            cancel_guard.armed = false;
            self.kill().await;
            let captured_stderr = startup_stderr.finish_and_take().await;
            if !init_timed_out
                && harness_label == "opencode"
                && cmd.args.first().map(String::as_str) == Some("acp")
                && (opencode_missing_acp_in_output(&captured_stderr)
                    || probe_opencode_lacks_acp(self, cmd).await)
            {
                return Err(NexusError::PreconditionFailed {
                    message: OPENCODE_ACP_UPGRADE_MESSAGE.to_string(),
                    current_revision: None,
                });
            }
            return Err(error);
        }
        let acp_initialize_ms = init_started.elapsed().as_millis() as u64;
        startup_stderr.stop_capturing();
        tracing::info!(
            target: "nexus_agent::acp",
            event = "acp.launch.initialized",
            outcome = "ok",
            harness = %harness_label,
            process_start_ms,
            acp_initialize_ms,
            "ACP harness process started and initialized"
        );

        let connection = match ready_rx.await {
            Ok(conn) => conn,
            Err(_) => {
                cancel_guard.armed = false;
                self.kill().await;
                return Err(NexusError::Adapter(
                    "ACP connection handle was not published".into(),
                ));
            }
        };

        let mut live = self.conn.lock().await;
        if let Some(old) = live.as_ref() {
            old.protocol.retire_observation();
        }
        *live = Some(LiveConn {
            protocol,
            model_connection_owner: connection_owner,
            connection,
            session_id: None,
            configured_workspace,
            lifecycle_recorder,
            _shutdown_tx: shutdown_tx,
        });
        cancel_guard.armed = false;
        Ok(())
    }

    /// Whether this connection's captured `initialize` response advertises
    /// `agentCapabilities.mcpCapabilities.http == true`.
    pub fn supports_mcp_http(&self) -> bool {
        self.native_state
            .lock()
            .unwrap()
            .initialize
            .as_ref()
            .and_then(|v| v.pointer("/agentCapabilities/mcpCapabilities/http"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }

    /// Open a fresh ACP session (`session/new`) rooted at `cwd`, recording the assigned id.
    ///
    /// When `ctx` carries bus identity (`bus_name`/`bus_project`) or `ctx.mcp_hub`, the nexus
    /// internal MCP server is injected into the request via
    /// [`build_new_session_request_for_capabilities`] so the launched agent receives the bus tools
    /// over ACP.
    pub async fn new_session(&self, cwd: Option<&str>, ctx: &LaunchCtx) -> Result<(), NexusError> {
        self.new_session_unmoded(cwd, ctx).await?;
        self.apply_initial_session_mode(ctx).await;
        self.spawn_verify_mcp_tools_after_open("new", ctx).await;
        Ok(())
    }

    /// Re-attach to an existing ACP session (`session/load`), then apply the launch's mode.
    pub async fn load_session(
        &self,
        resume_key: &str,
        cwd: Option<&str>,
        ctx: &LaunchCtx,
    ) -> Result<(), NexusError> {
        self.load_session_unmoded(resume_key, cwd, ctx).await?;
        self.apply_initial_session_mode(ctx).await;
        self.spawn_verify_mcp_tools_after_open("load", ctx).await;
        Ok(())
    }

    /// Resume an existing ACP session (`session/resume`), then apply the launch's mode.
    pub async fn resume_session(
        &self,
        resume_key: &str,
        cwd: Option<&str>,
        ctx: &LaunchCtx,
    ) -> Result<(), NexusError> {
        self.resume_session_unmoded(resume_key, cwd, ctx).await?;
        self.apply_initial_session_mode(ctx).await;
        self.spawn_verify_mcp_tools_after_open("resume", ctx).await;
        Ok(())
    }

    /// Apply `ctx.initial_session_mode` after the session is open (T-1234). The value may list
    /// several `|`-separated candidate mode ids; the first one the session advertises is applied.
    /// Runs after the open call returns, because the mode setter takes the config lock.
    async fn apply_initial_session_mode(&self, ctx: &LaunchCtx) {
        let Some(spec) = ctx.initial_session_mode.as_deref() else {
            return;
        };
        match self.apply_session_mode_candidates(spec).await {
            Ok(Some(applied)) => tracing::info!(
                target: "nexus::approval_mode",
                mode = %applied,
                "applied the launch approval mode to the ACP session"
            ),
            Ok(None) => tracing::warn!(
                target: "nexus::approval_mode",
                candidates = spec,
                advertised = %self.advertised_session_mode_ids().join("|"),
                "the ACP session advertises none of the requested approval modes; left unchanged"
            ),
            Err(error) => tracing::warn!(
                target: "nexus::approval_mode",
                candidates = spec,
                %error,
                "failed to apply the launch approval mode to the ACP session"
            ),
        }
    }

    /// Try each `|`-separated mode id in order; returns the id that took effect.
    /// The mode ids the live ACP session advertises (`modes.availableModes` and the mode
    /// config option's values), for diagnostics when no requested approval mode matches.
    pub fn advertised_session_mode_ids(&self) -> Vec<String> {
        let state = self.native_state.lock().unwrap();
        let Some(session) = state.session.as_ref() else {
            return Vec::new();
        };
        let mut ids: Vec<String> = session["modes"]["availableModes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| m["id"].as_str().map(str::to_owned))
            .collect();
        for opt in session["configOptions"].as_array().into_iter().flatten() {
            if opt["category"].as_str() == Some("mode") || opt["id"].as_str() == Some("mode") {
                for value in opt["options"].as_array().into_iter().flatten() {
                    if let Some(id) = value["value"].as_str() {
                        if !ids.iter().any(|known| known == id) {
                            ids.push(id.to_owned());
                        }
                    }
                }
            }
        }
        ids
    }

    pub async fn apply_session_mode_candidates(
        &self,
        spec: &str,
    ) -> Result<Option<String>, NexusError> {
        for candidate in spec.split('|').map(str::trim).filter(|id| !id.is_empty()) {
            if self.apply_session_mode(candidate).await? {
                return Ok(Some(candidate.to_string()));
            }
        }
        Ok(None)
    }

    async fn new_session_unmoded(
        &self,
        cwd: Option<&str>,
        ctx: &LaunchCtx,
    ) -> Result<(), NexusError> {
        let _config = self.config_lock.lock().await;
        validate_launch_config_for_ctx(ctx).map_err(NexusError::Invalid)?;
        let req = build_new_session_request_for_capabilities(cwd, ctx, self.supports_mcp_http());
        let open_started = std::time::Instant::now();
        {
            let mut guard = self.conn.lock().await;
            let live = guard
                .as_mut()
                .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
            live.protocol.capture_creation(
                creation_workspace(ctx)
                    .filter(|cwd| live.configured_workspace.as_ref() == Some(cwd)),
            );
            let (sent, _metadata_pending, _native_pending, bootstrap) = {
                // send_request queues synchronously. Raw response dispatch shares this mutex,
                // so even an immediate reply cannot beat its exact request/root registration.
                let mut metadata = self.model_metadata.lock().unwrap();
                let (sent, bootstrap) = live
                    .protocol
                    .send_initial_new(&live.connection, req, live.configured_workspace.clone())
                    .map_err(|_| {
                        NexusError::Adapter("native ACP session/new admission refused".into())
                    })?;
                let id = sent.id();
                let native_pending = PendingNativeOpen::new(
                    self.native_state.clone(),
                    live.model_connection_owner.clone(),
                    id.clone(),
                    NativeOpenKind::New,
                );
                metadata.register(&live.model_connection_owner, id.clone(), OpenRequest::New);
                let pending = PendingMetadataRequest::new(
                    self.model_metadata.clone(),
                    live.model_connection_owner.clone(),
                    id,
                );
                (sent, pending, native_pending, bootstrap)
            };
            let child_pid = self.runtime_process_ids().map(|p| p.os_pid);
            let open_idle = self.session_open_timeout.min(SESSION_OPEN_IDLE_TIMEOUT);
            let open_res = tokio::select! {
                biased;
                res = sent.block_task() => Ok(res),
                kind = wait_for_hang_or_hard_timeout(child_pid, self.session_open_timeout, open_idle) => Err(kind),
            };
            match open_res {
                Ok(Ok(resp)) => {
                    live.protocol.bind_root(&resp.session_id.to_string());
                    let opened_sid = resp.session_id.0.clone();
                    live.session_id = Some(resp.session_id);
                    self.evidence.lock().unwrap().reset_binding();
                    if let Some(recorder) = live.lifecycle_recorder.as_ref() {
                        recorder.record(
                            opened_sid.as_ref(),
                            "session/opened",
                            serde_json::json!({
                                "openKind": "new",
                                "nativeSessionId": opened_sid.as_ref(),
                            }),
                        );
                    }
                    let session_open_ms = open_started.elapsed().as_millis() as u64;
                    tracing::info!(
                        target: "nexus_agent::acp",
                        event = "acp.launch.session_opened",
                        outcome = "ok",
                        harness = %self.harness.as_ref().map(HarnessId::as_str).unwrap_or("acp"),
                        native_session_id = %opened_sid,
                        session_open_ms,
                        "ACP session/new opened"
                    );
                    return Ok(());
                }
                Ok(Err(error)) => {
                    if let Some(bootstrap) = &bootstrap {
                        bootstrap.confirm_native_error();
                    }
                    return Err(NexusError::Adapter(format!("session/new failed: {error}")));
                }
                Err(_) => {}
            }
        }

        self.terminate_timed_out_session_open().await;
        Err(NexusError::Adapter(format!(
            "session/new timed out after {}s",
            self.session_open_timeout.as_secs_f64()
        )))
    }

    /// Re-attach to an existing ACP session (`session/load`) by `resume_key`, rooted at `cwd`.
    async fn load_session_unmoded(
        &self,
        resume_key: &str,
        cwd: Option<&str>,
        ctx: &LaunchCtx,
    ) -> Result<(), NexusError> {
        let _config = self.config_lock.lock().await;
        validate_launch_config_for_ctx(ctx).map_err(NexusError::Invalid)?;
        let session_id = SessionId::new(resume_key);
        let request = build_load_session_request_for_capabilities(
            resume_key,
            cwd,
            ctx,
            self.supports_mcp_http(),
        );
        {
            let mut guard = self.conn.lock().await;
            let live = guard
                .as_mut()
                .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
            live.protocol.exclude_initial_authentication();
            live.protocol.capture_creation(
                creation_workspace(ctx)
                    .filter(|cwd| live.configured_workspace.as_ref() == Some(cwd)),
            );
            let (sent, _metadata_pending, _native_pending) = {
                let mut metadata = self.model_metadata.lock().unwrap();
                let sent = live
                    .protocol
                    .send_legacy_request(&live.connection, request)
                    .map_err(|_| {
                        NexusError::Adapter("native ACP session/load admission refused".into())
                    })?;
                let id = sent.id();
                let native_pending = PendingNativeOpen::new(
                    self.native_state.clone(),
                    live.model_connection_owner.clone(),
                    id.clone(),
                    NativeOpenKind::Load(resume_key.into()),
                );
                metadata.register(
                    &live.model_connection_owner,
                    id.clone(),
                    OpenRequest::Load(resume_key.into()),
                );
                let pending = PendingMetadataRequest::new(
                    self.model_metadata.clone(),
                    live.model_connection_owner.clone(),
                    id,
                );
                (sent, pending, native_pending)
            };
            let child_pid = self.runtime_process_ids().map(|p| p.os_pid);
            let open_idle = self.session_open_timeout.min(SESSION_OPEN_IDLE_TIMEOUT);
            let open_res = tokio::select! {
                biased;
                res = sent.block_task() => Ok(res),
                kind = wait_for_hang_or_hard_timeout(child_pid, self.session_open_timeout, open_idle) => Err(kind),
            };
            match open_res {
                Ok(Ok(_)) => {
                    live.protocol.bind_root(&session_id.to_string());
                    let mut evidence = self.evidence.lock().unwrap();
                    if live.session_id.as_ref() == Some(&session_id) {
                        // A load ACK on this same native session is not a lifecycle reset.
                        // It cannot forget a cancelled/dropped unresolved request.
                        if evidence.state == TurnState::VerifiedIdle {
                            evidence.state = TurnState::Unknown;
                            evidence.revision += 1;
                        }
                    } else {
                        evidence.reset_binding();
                    }
                    live.session_id = Some(session_id.clone());
                    if let Some(recorder) = live.lifecycle_recorder.as_ref() {
                        recorder.record(
                            session_id.0.as_ref(),
                            "session/opened",
                            serde_json::json!({
                                "openKind": "load",
                                "nativeSessionId": session_id.0.as_ref(),
                            }),
                        );
                    }
                }
                Ok(Err(error)) => {
                    return Err(NexusError::Adapter(format!("session/load failed: {error}")));
                }
                Err(_) => {
                    drop(guard);
                    self.terminate_timed_out_session_open().await;
                    return Err(NexusError::Adapter(format!(
                        "session/load timed out after {}s",
                        self.session_open_timeout.as_secs_f64()
                    )));
                }
            }
        }

        // Hermes may emit historical updates after acknowledging session/load. If the next prompt
        // starts immediately, its observed-delivery snapshot mistakes that replay for a fresh model
        // response and can settle mail that never reached the new context. Drain to a bounded quiet
        // boundary before exposing the resumed session to prompt injection, then discard the replay.
        if is_queue_backed_harness(self.harness.as_ref()) {
            wait_for_activity_quiescence(&self.updates, load_replay_settle_window()).await;
            self.updates.reset_buffer();
        }
        Ok(())
    }

    /// Re-attach to an existing ACP session (`session/resume`) by `resume_key`, rooted at `cwd`,
    /// without replaying historical turns.
    async fn resume_session_unmoded(
        &self,
        resume_key: &str,
        cwd: Option<&str>,
        ctx: &LaunchCtx,
    ) -> Result<(), NexusError> {
        let _config = self.config_lock.lock().await;
        validate_launch_config_for_ctx(ctx).map_err(NexusError::Invalid)?;
        let session_id = SessionId::new(resume_key);
        let request = build_resume_session_request_for_capabilities(
            resume_key,
            cwd,
            ctx,
            self.supports_mcp_http(),
        );
        {
            let mut guard = self.conn.lock().await;
            let live = guard
                .as_mut()
                .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
            if !self
                .native_state
                .lock()
                .unwrap()
                .supports_session_resume(&live.model_connection_owner)
            {
                return Err(NexusError::Adapter(
                    "session/resume not advertised in initialize agentCapabilities.sessionCapabilities.resume"
                        .into(),
                ));
            }
            live.protocol.capture_creation(
                creation_workspace(ctx)
                    .filter(|cwd| live.configured_workspace.as_ref() == Some(cwd)),
            );
            let (sent, _metadata_pending, _native_pending) = {
                let mut metadata = self.model_metadata.lock().unwrap();
                let sent = live
                    .protocol
                    .send_legacy_request(&live.connection, request)
                    .map_err(|_| {
                        NexusError::Adapter("native ACP session/resume admission refused".into())
                    })?;
                let id = sent.id();
                let native_pending = PendingNativeOpen::new(
                    self.native_state.clone(),
                    live.model_connection_owner.clone(),
                    id.clone(),
                    NativeOpenKind::Resume(resume_key.into()),
                );
                metadata.register(
                    &live.model_connection_owner,
                    id.clone(),
                    OpenRequest::Resume(resume_key.into()),
                );
                let pending = PendingMetadataRequest::new(
                    self.model_metadata.clone(),
                    live.model_connection_owner.clone(),
                    id,
                );
                (sent, pending, native_pending)
            };
            let child_pid = self.runtime_process_ids().map(|p| p.os_pid);
            let open_idle = self.session_open_timeout.min(SESSION_OPEN_IDLE_TIMEOUT);
            let open_res = tokio::select! {
                biased;
                res = sent.block_task() => Ok(res),
                kind = wait_for_hang_or_hard_timeout(child_pid, self.session_open_timeout, open_idle) => Err(kind),
            };
            match open_res {
                Ok(Ok(_)) => {
                    if !self
                        .native_state
                        .lock()
                        .unwrap()
                        .has_certified_session(&live.model_connection_owner, resume_key)
                    {
                        return Err(NexusError::Adapter(format!(
                            "session/resume did not certify native session {resume_key}"
                        )));
                    }
                    live.protocol.bind_root(&session_id.to_string());
                    let mut evidence = self.evidence.lock().unwrap();
                    if live.session_id.as_ref() == Some(&session_id) {
                        if evidence.state == TurnState::VerifiedIdle {
                            evidence.state = TurnState::Unknown;
                            evidence.revision += 1;
                        }
                    } else {
                        evidence.reset_binding();
                    }
                    live.session_id = Some(session_id.clone());
                    if let Some(recorder) = live.lifecycle_recorder.as_ref() {
                        recorder.record(
                            session_id.0.as_ref(),
                            "session/opened",
                            serde_json::json!({
                                "openKind": "resume",
                                "nativeSessionId": session_id.0.as_ref(),
                            }),
                        );
                    }
                }
                Ok(Err(error)) => {
                    return Err(NexusError::Adapter(format!(
                        "session/resume failed: {error}"
                    )));
                }
                Err(_) => {
                    drop(guard);
                    self.terminate_timed_out_session_open().await;
                    return Err(NexusError::Adapter(format!(
                        "session/resume timed out after {}s",
                        self.session_open_timeout.as_secs_f64()
                    )));
                }
            }
        }
        Ok(())
    }

    /// Inject one rendered prompt as a single ACP `session/prompt` turn and **drive it to
    /// turn-end**. Clears the per-turn buffer first; the agent's streamed `AgentMessageChunk`s
    /// accumulate there while the turn runs. After this returns, [`AcpEngine::take_updates`] drains
    /// the complete reply.
    ///
    /// ## Direct/legacy turn-end compatibility
    ///
    /// The **canonical** ACP turn-end is the harness **responding to the `session/prompt`
    /// request** with a [`PromptResponse`] carrying a `StopReason` (distinct from the per-chunk
    /// notifications). Direct/legacy calls await that response but do **not** rely on it alone:
    /// some real `codex-acp` builds stream the whole reply (chunks + a trailing `usage_update`) and
    /// then go **idle without ever sending that response** (confirmed live — the bridge sits at 0%
    /// CPU, `session/prompt` unanswered). So the wait also keys off **stream quiescence**: once at
    /// least one reply chunk has arrived, if no further `session/update` lands for
    /// [`quiescence_window`], the direct call is treated as complete. Observed durable bus delivery
    /// through [`Self::inject_with_accepted_event`] is stricter: it normally requires
    /// `PromptResponse`. Hermes 0.17 is the one compatibility exception: when it renders a real
    /// model update but leaves `session/prompt` unanswered, model-output quiescence is accepted as
    /// recipient-side delivery evidence. A hard [`turn_timeout`] ceiling prevents either path from
    /// wedging the caller.
    /// Transport-native context compaction for harnesses whose ACP session advertises a `compact`
    /// command (agy, claude-agent-acp and OpenCode do). Waits briefly for the first
    /// `available_commands_update` after session start, then sends `/compact` as that advertised
    /// command. Fails closed when the session does not advertise it, so `/compact` is never
    /// delivered as ordinary model text.
    pub async fn compact_via_advertised_command(&self) -> Result<(), AdapterInjectError> {
        self.compact_via_advertised_command_with_owned_live_relay(None)
            .await
    }

    /// Like [`AcpEngine::compact_via_advertised_command`], attaching an owned live relay so
    /// keyed `AgentUpdateKind::Compaction` lifecycle events stream out as compaction runs.
    pub async fn compact_via_advertised_command_with_owned_live_relay(
        &self,
        owned_live_relay: Option<
            Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
        >,
    ) -> Result<(), AdapterInjectError> {
        const ADVERTISEMENT_WAIT: Duration = Duration::from_secs(3);
        info!(
            target: "nexus_agent::acp",
            harness = ?self.harness,
            "starting headless ACP compact via advertised command"
        );
        let deadline = tokio::time::Instant::now() + ADVERTISEMENT_WAIT;
        let advertised = loop {
            // `touch()` wakes with `notify_waiters`, which only reaches enabled futures: enable
            // before the check so an advertisement landing in between is never missed.
            let notified = self.updates.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(advertised) = self.updates.advertises_command("compact") {
                break advertised;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                break self.updates.advertises_command("compact").unwrap_or(false);
            }
        };
        if !advertised {
            warn!(
                target: "nexus_agent::acp",
                harness = ?self.harness,
                "headless ACP compact refused: session does not advertise compact command"
            );
            return Err(AdapterInjectError::Contract(NexusError::Adapter(
                "this harness session does not advertise an ACP compact command".into(),
            )));
        }
        self.compact_with_slash_command(owned_live_relay).await
    }

    pub async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.inject_with_accepted_event(prompt, None).await
    }

    /// Like [`AcpEngine::inject`], but prepends a synthetic stream event immediately after the ACP
    /// prompt request is submitted and before assistant updates can be relayed. Presence of this
    /// event identifies durable observed delivery, which normally requires the canonical
    /// `PromptResponse`. Hermes and the pinned compatibility bridge may also settle from
    /// quiescence after a real model event. The exact interrupt-and-send handoff diagnostic may
    /// settle only after subsequent replacement model output becomes quiescent. The synthetic
    /// accepted event alone is never sufficient.
    pub async fn inject_with_accepted_event(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
    ) -> Result<(), AdapterInjectError> {
        self.inject_turn(prompt, accepted_event, false, None, false)
            .await
            .map(|_| ())
    }

    /// Like [`AcpEngine::inject_with_accepted_event`], but installs an exact-owned realtime relay
    /// channel ONLY AFTER acquiring `turn_lock`, delivering its receiver to `on_turn_owned` and
    /// releasing only its exact `LiveRelayToken` when the turn exits (normal, error, cancel, or
    /// panic). Prevents waiting legacy/bus turns from stealing live output from an active turn.
    pub async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<nexus_contracts::BusTurnOutcome, AdapterInjectError> {
        self.inject_turn(prompt, accepted_event, false, Some(on_turn_owned), false)
            .await
            .map(|(_, outcome)| outcome)
    }

    /// Run a native ACP `/compact` slash command with keyed `manual` compaction lifecycle tracking.
    pub async fn compact_with_slash_command(
        &self,
        owned_live_relay: Option<
            Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
        >,
    ) -> Result<(), AdapterInjectError> {
        let adapted: Option<
            Box<dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send>,
        > = owned_live_relay.map(|cb| {
            Box::new(move |rx: Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>| {
                if let Some(rx) = rx {
                    cb(rx);
                }
            })
                as Box<
                    dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
                >
        });
        self.inject_turn("/compact".to_string(), None, false, adapted, true)
            .await
            .map(|_| ())
    }

    /// Strict direct-observed response, with this turn's existing buffer moved out before unlock.
    /// This is completion-bound ACP evidence, not an early acceptance or remote durability ACK.
    pub async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.inject_turn(prompt, None, true, None, false)
            .await
            .map(|(events, _)| events)
    }

    async fn inject_turn(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        strict: bool,
        owned_live_relay: Option<
            Box<dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send>,
        >,
        manual_compaction: bool,
    ) -> Result<(Vec<StreamEvent>, nexus_contracts::BusTurnOutcome), AdapterInjectError> {
        let prompt = self
            .guard_acp_prompt(prompt, manual_compaction)
            .map_err(|reason| AdapterInjectError::Contract(NexusError::Adapter(reason)))?;
        // Prompt turns are serialized independently of the connection handle. Cancellation must
        // be able to acquire/clone `conn` while this turn is awaiting its response. Strict
        // operator prompts take the lock ahead of bus turns that have not sent their prompt.
        let _turn = self.lock_turn(strict).await;
        let _live_relay_guard = owned_live_relay.map(|on_turn_owned| {
            let (token, rx) = self.updates.install_live_owned();
            on_turn_owned(Some(rx));
            LiveRelayGuard {
                updates: Arc::clone(&self.updates),
                token,
            }
        });
        let _strict_buffer = if strict {
            self.updates.live.lock().unwrap().strict_suppressed = true;
            Some(StrictBufferGuard(&self.updates))
        } else {
            None
        };
        let cancel_generation = self
            .cancel_generation
            .load(std::sync::atomic::Ordering::Acquire);

        // Fresh buffer for this turn. Snapshot the (monotonic) activity counter so we measure only
        // THIS turn's stream traffic, never a stale notification from a prior turn.
        self.updates.reset_buffer();
        self.recent_error_stderr.clear();
        let activity = Arc::clone(&self.updates);
        let model_events_before = activity.model_events();

        let (connection, session_id, owner, model_owner, protocol, lifecycle_recorder) = {
            let guard = self.conn.lock().await;
            let live = guard
                .as_ref()
                .ok_or_else(|| NexusError::Adapter("acp engine not connected".into()))?;
            let session_id = live.session_id.clone().ok_or_else(|| {
                NexusError::Adapter("no active session (open or resume first)".into())
            })?;
            (
                live.connection.clone(),
                session_id,
                self.evidence.lock().unwrap().owner.clone(),
                live.model_connection_owner.clone(),
                live.protocol.clone(),
                live.lifecycle_recorder.clone(),
            )
        };
        let acp_session = session_id.0.clone();
        let _tool_turn_guard = self.updates.begin_turn_scope(Some(model_owner.as_str()));
        let require_terminal_response = strict || accepted_event.is_some();

        // The wire hop: the ACP `session/prompt` request actually leaving for the harness. A live
        // run that reaches "no usable adapter" / an empty drain never gets here — so seeing this
        // line confirms the prompt was transmitted to the subprocess.
        info!(
            target: "nexus_agent::acp",
            acp_session = %acp_session,
            prompt_len = prompt.len(),
            require_terminal_response,
            "sending ACP session/prompt; awaiting permitted turn-completion evidence"
        );
        let expected_prompt = prompt.clone();
        let mut manual_compaction_guard = if manual_compaction {
            Some(ManualCompactionGuard::arm(
                &self.updates,
                self.updates.manual_compaction_source(),
            ))
        } else {
            None
        };
        let send_result = {
            // SDK submission and actual request-id registration share this short lock. The
            // receive handler cannot race a response ahead of its evidence registration.
            // Match raw dispatch lock order: metadata before prompt evidence; no await here.
            let mut metadata = self.model_metadata.lock().unwrap();
            let mut evidence = self.evidence.lock().unwrap();
            if evidence.native_stop.is_some() {
                if !strict {
                    Err(AdapterInjectError::Deferred {
                        reason:
                            "ACP native Stop settlement is pending; prompt was not submitted"
                                .into(),
                        retry_after_ms: Some(1_000),
                    })
                } else {
                    Err(AdapterInjectError::Contract(NexusError::Adapter(
                        "ACP native Stop settlement is pending; prompt was not submitted".into(),
                    )))
                }
            } else {
                protocol
                    .send_legacy_request(
                        &connection,
                        PromptRequest::new(
                            session_id,
                            vec![ContentBlock::Text(TextContent::new(prompt))],
                        ),
                    )
                    .map_err(|err| {
                        if !strict && is_transient_acp_admission_refusal(&err) {
                            AdapterInjectError::Deferred {
                                reason: format!(
                                    "native ACP prompt admission deferred: {}",
                                    err.message
                                ),
                                retry_after_ms: Some(1_000),
                            }
                        } else {
                            AdapterInjectError::Contract(NexusError::Adapter(format!(
                                "native ACP prompt admission refused: {}",
                                err.message
                            )))
                        }
                    })
                    .map(|sent| {
                        if evidence.owner == owner && evidence.state != TurnState::Unavailable {
                            evidence.submitted(sent.id());
                        }
                        let id = serde_json::to_value(sent.id()).expect("SDK request id serializes");
                        metadata.register_prompt(&model_owner, id.clone(), &acp_session);
                        let pending = PendingMetadataRequest::new(
                            self.model_metadata.clone(),
                            model_owner.clone(),
                            id,
                        );
                        (sent, pending)
                    })
            }
        };
        let (prompt_turn, _pending_metadata) = match send_result {
            Ok(pair) => {
                if let Some(guard) = manual_compaction_guard.as_ref() {
                    guard.emit_started();
                }
                pair
            }
            Err(err) => {
                if let Some(guard) = manual_compaction_guard.as_mut() {
                    guard.disarm();
                }
                return Err(err);
            }
        };
        let steers_guard = ActiveTurnSteersGuard::arm(Arc::clone(&self.active_turn_steers));
        if let Some(event) = accepted_event {
            self.updates.push_event(event);
        }
        if let Some(recorder) = lifecycle_recorder.as_ref() {
            recorder.record(
                acp_session.as_ref(),
                "turn/started",
                serde_json::json!({
                    "nativeSessionId": acp_session.as_ref(),
                    "strict": strict,
                }),
            );
        }

        // Resolve the permitted outcomes, bounded by inactivity (not fixed wall-clock duration):
        //   (1) the canonical PromptResponse/StopReason,
        //   (2) stream quiescence after content (the idle-bridge turn-end),
        //   (3) inactivity timeout (zero stream updates or steers for `timeout` → error, never hang).
        let timeout = self.turn_timeout_override.unwrap_or_else(turn_timeout);
        let quiescence = quiescence_window();
        let mut prompt_response = TrackedPromptFuture::new(prompt_turn.block_task());
        let outcome = {
            let prompt_outcome = async {
                // Codex can stay silent until compaction finishes. Our own started
                // event must not release the turn lock after a quiet window.
                if strict || manual_compaction_guard.is_some() {
                    TurnEnd::Response((&mut prompt_response).await)
                } else if require_terminal_response && is_queue_backed_harness(self.harness.as_ref()) {
                    tokio::select! {
                        // Canonical Hermes completion remains preferred when available.
                        response = &mut prompt_response => {
                            let deferred = response.as_ref().is_ok_and(|response| {
                                response.usage.is_none() && activity.has_hermes_busy_queue_ack()
                            });
                            if deferred {
                                // Hermes acknowledged only its volatile busy-session queue. Keep the
                                // Nexus obligation unsettled until Hermes emits the exact user prompt
                                // at queue promotion, then require new model output after that causal
                                // boundary. A daemon restart or child exit before promotion ends this
                                // wait cleanly so the durable obligation is replayed.
                                let Some(promoted_at) = wait_for_prompt_promotion(
                                    &activity,
                                    &expected_prompt,
                                    Some(model_owner.as_str()),
                                )
                                .await
                                else {
                                    return TurnEnd::Response(Err(
                                        agent_client_protocol::Error::internal_error()
                                            .data("ACP connection closed before prompt promotion"),
                                    ));
                                };
                                if wait_for_model_quiescence(
                                    &activity,
                                    promoted_at,
                                    quiescence,
                                    Some(model_owner.as_str()),
                                )
                                .await
                                {
                                    TurnEnd::Quiescent
                                } else {
                                    TurnEnd::Response(Err(
                                        agent_client_protocol::Error::internal_error()
                                            .data("ACP connection closed before turn quiescence"),
                                    ))
                                }
                            } else {
                                TurnEnd::Response(response)
                            }
                        },
                        // Hermes 0.17 can render the completed model turn yet never answer
                        // `session/prompt`. A real model update followed by silence proves that the
                        // recipient processed the delivery. Synthetic accepted-input does not advance
                        // `model_events`, so an empty/provider-rejected turn cannot take this path.
                        quiescent = wait_for_model_quiescence(
                            &activity,
                            model_events_before,
                            quiescence,
                            Some(model_owner.as_str()),
                        ) => {
                            if quiescent {
                                TurnEnd::Quiescent
                            } else {
                                TurnEnd::Response(Err(
                                    agent_client_protocol::Error::internal_error()
                                        .data("ACP connection closed before turn quiescence"),
                                ))
                            }
                        },
                    }
                } else if require_terminal_response
                    && is_quiescence_compat_harness(self.harness.as_ref())
                {
                    tokio::select! {
                        // Canonical completion remains preferred when available.
                        response = &mut prompt_response => TurnEnd::Response(response),
                        // The pinned compatibility bridge can stream a complete model turn yet never
                        // answer `session/prompt`. A new renderable model event followed by silence is
                        // recipient-side evidence for this exact observed delivery; the synthetic
                        // accepted-input event does not advance `model_events`.
                        quiescent = wait_for_model_quiescence(
                            &activity,
                            model_events_before,
                            quiescence,
                            Some(model_owner.as_str()),
                        ) => {
                            if quiescent {
                                TurnEnd::Quiescent
                            } else {
                                TurnEnd::Response(Err(
                                    agent_client_protocol::Error::internal_error()
                                        .data("ACP connection closed before turn quiescence"),
                                ))
                            }
                        },
                    }
                } else if require_terminal_response {
                    // Other durable bus deliveries require the authoritative ACP terminal response.
                    // The ACP bridge has one bounded handoff exception: after cancel + replace it
                    // can append the replacement prompt, answer the cancelled request with a machine
                    // diagnostic, then stream the replacement model turn. Never retry that already-
                    // appended prompt; require a new real model event and quiescence instead.
                    let response = (&mut prompt_response).await;
                    if response
                        .as_ref()
                        .err()
                        .is_some_and(is_interrupted_prompt_handoff)
                    {
                        if wait_for_model_quiescence(
                            &activity,
                            model_events_before,
                            quiescence,
                            Some(model_owner.as_str()),
                        )
                        .await
                        {
                            TurnEnd::InterruptedPromptHandoff
                        } else {
                            TurnEnd::Response(Err(
                                agent_client_protocol::Error::internal_error()
                                    .data("ACP connection closed during prompt handoff"),
                            ))
                        }
                    } else {
                        TurnEnd::Response(response)
                    }
                } else {
                    tokio::select! {
                        // (1) Canonical: the prompt request was answered. This is the authoritative end.
                        response = &mut prompt_response => TurnEnd::Response(response),
                        // (2) Legacy/direct-drive fallback: content streamed, then the bridge fell
                        // silent. Never used by the observed durable bus-delivery seam.
                        quiescent = wait_for_quiescence(
                            &activity,
                            quiescence,
                            Some(model_owner.as_str()),
                        ) => {
                            if quiescent {
                                TurnEnd::Quiescent
                            } else {
                                TurnEnd::Response(Err(
                                    agent_client_protocol::Error::internal_error()
                                        .data("ACP connection closed before turn quiescence"),
                                ))
                            }
                        },
                    }
                }
            };
            let mut prompt_outcome = std::pin::pin!(prompt_outcome);
            tokio::select! {
                biased;
                turn_end = &mut prompt_outcome => Ok(turn_end),
                () = self.wait_for_cancel_after(cancel_generation) => {
                    match tokio::time::timeout(self.cancel_settle_grace, &mut prompt_outcome).await {
                        Ok(turn_end) => Ok(turn_end),
                        Err(_) => Ok(TurnEnd::Cancelled),
                    }
                }
                () = wait_for_inactivity_timeout(&activity, timeout) => Err(()),
            }
        };
        let outcome = if outcome.is_ok() {
            match steers_guard
                .drain_and_disarm(
                    &activity,
                    &self.cancel_generation,
                    &self.cancel_notify,
                    cancel_generation,
                    self.cancel_settle_grace,
                    timeout,
                )
                .await
            {
                SteerDrainOutcome::Completed => outcome,
                SteerDrainOutcome::Cancelled => Ok(TurnEnd::Cancelled),
                SteerDrainOutcome::TimedOut => Err(()),
            }
        } else {
            drop(steers_guard);
            outcome
        };

        let buffered = activity.buffered_len();
        let model_events = activity.model_events().saturating_sub(model_events_before);
        let (result, turn_event, turn_payload) = match outcome {
            // Hard ceiling tripped. Cancel the stalled ACP turn so the bridge stops wedging its
            // session queue, then fail the turn and release `turn_lock` so later messages flow.
            Err(_) => {
                let cancel_sent = cancel_timed_out_turn(
                    &self.conn,
                    &self.model_metadata,
                    &self.updates,
                    &model_owner,
                    acp_session.as_ref(),
                )
                .await;
                if cancel_sent && prompt_response.is_pending() {
                    let settle_grace = TIMEOUT_CANCEL_SETTLE_GRACE.min(self.cancel_settle_grace);
                    prompt_response.settle_if_pending(settle_grace).await;
                }
                warn!(
                    target: "nexus_agent::acp",
                    acp_session = %acp_session,
                    timeout_secs = timeout.as_secs(),
                    buffered_chunks = buffered,
                    require_terminal_response,
                    cancel_sent,
                    "ACP session/prompt timed out without model progress; sent session/cancel and releasing turn lock"
                );
                if let Some(guard) = manual_compaction_guard.as_mut() {
                    guard.set_detail("Compaction timed out.");
                }
                (
                    Err(AdapterInjectError::CompletionTimeout {
                        origin: acp_completion_source(self.harness.as_ref()),
                    }),
                    "turn/error",
                    serde_json::json!({
                        "nativeSessionId": acp_session.as_ref(),
                        "errorKind": "timeout",
                        "cancelSent": cancel_sent,
                    }),
                )
            }
            // (1) Canonical turn-end.
            Ok(TurnEnd::Response(Ok(response))) => {
                // Hermes may acknowledge only its private queue while unrelated model output
                // is still arriving. Neither that output nor this ACK proves strict completion.
                if strict
                    && is_queue_backed_harness(self.harness.as_ref())
                    && response.usage.is_none()
                    && activity.has_hermes_busy_queue_ack()
                {
                    (
                        Err(NexusError::Adapter(
                            "Hermes acknowledged its private queue; strict ACP completion remains unconfirmed".into(),
                        )
                        .into()),
                        "turn/error",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "errorKind": "strict_queue_unconfirmed",
                        }),
                    )
                } else if strict && response.stop_reason == StopReason::Cancelled {
                    self.updates.mark_live_cancelled();
                    (
                        Err(NexusError::Adapter("strict ACP prompt was cancelled".into()).into()),
                        "turn/error",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "errorKind": "strict_cancelled",
                        }),
                    )
                } else {
                    let provider_input_observed = response
                        .usage
                        .as_ref()
                        .is_some_and(|usage| usage.input_tokens > 0);
                    // Hermes 0.17 returns EndTurn even when its provider rejected the request before
                    // processing input. For durable bus delivery that is false success: ACP accepted
                    // the prompt, but the recipient model never processed it. A model update proves a
                    // visible response; input-token usage proves a legitimate silent turn. With
                    // neither signal, fail closed so the in-flight row becomes a terminal
                    // operator-action error and is never retried automatically. Direct/legacy drive
                    // keeps its existing empty-turn behavior.
                    if require_terminal_response
                        && is_queue_backed_harness(self.harness.as_ref())
                        && model_events == 0
                        && !provider_input_observed
                    {
                        warn!(
                            target: "nexus_agent::acp",
                            acp_session = %acp_session,
                            stop_reason = ?response.stop_reason,
                            "Hermes ACP returned EndTurn without a model update; refusing false delivery"
                        );
                        (
                            Err(AdapterInjectError::OperatorAction(AdapterOperatorAction {
                                harness: HarnessId::new("hermes")
                                    .expect("builtin harness id is valid"),
                                reason: "Hermes ACP completed without model output; provider completion was not observed"
                                    .to_string(),
                                provider: None,
                                model: None,
                                source: "hermes.acp.empty_completion".to_string(),
                            })),
                            "turn/error",
                            serde_json::json!({
                                "nativeSessionId": acp_session.as_ref(),
                                "errorKind": "empty_completion",
                            }),
                        )
                    } else {
                        info!(
                            target: "nexus_agent::acp",
                            acp_session = %acp_session,
                            stop_reason = ?response.stop_reason,
                            buffered_chunks = buffered,
                            model_events,
                            provider_input_observed,
                            "ACP turn-end received (StopReason); reply stream complete"
                        );
                        if let Some(guard) = manual_compaction_guard.as_mut() {
                            if response.stop_reason == StopReason::Cancelled {
                                guard.set_detail("Compaction was cancelled.");
                            } else if !self.updates.is_codex_acp() {
                                let fallback_post = response
                                    .usage
                                    .as_ref()
                                    .map(|usage| usage.input_tokens)
                                    .filter(|&tokens| tokens > 0);
                                guard.complete(fallback_post);
                            }
                        }
                        (
                            Ok(if response.stop_reason == StopReason::Cancelled {
                                self.updates.mark_live_cancelled();
                                nexus_contracts::BusTurnOutcome::Cancelled
                            } else {
                                nexus_contracts::BusTurnOutcome::Completed
                            }),
                            "turn/completed",
                            serde_json::json!({
                                "nativeSessionId": acp_session.as_ref(),
                                "reason": stop_reason_token(response.stop_reason),
                                "modelEvents": model_events,
                            }),
                        )
                    }
                }
            }
            Ok(TurnEnd::Response(Err(e))) => {
                warn!(target: "nexus_agent::acp", acp_session = %acp_session, error = %e, "ACP session/prompt failed");
                if let Some(guard) = manual_compaction_guard.as_mut() {
                    guard.set_detail(e.to_string());
                }
                let err_code: i32 = e.code.into();
                if matches!(err_code, -32000 | 401 | 402 | 403)
                    && classify_clear_auth_reason(&e.message).is_none()
                {
                    self.recent_error_stderr
                        .wait_briefly_if_empty(Duration::from_millis(25))
                        .await;
                }
                let recent_stderr = self.recent_error_stderr.snapshot();
                let classified = self.harness.clone().and_then(|harness| {
                    let source = format!("{harness}.acp.prompt_error");
                    classify_acp_prompt_error_with_context(
                        harness,
                        &e,
                        &source,
                        recent_stderr.as_deref(),
                    )
                });
                if let Some(classified) = classified {
                    (
                        Err(classified),
                        "turn/error",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "errorKind": "provider_limit",
                        }),
                    )
                } else {
                    (
                        Err(NexusError::Adapter(format!("session/prompt failed: {e}")).into()),
                        "turn/error",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "errorKind": "prompt_error",
                        }),
                    )
                }
            }
            // (2) Quiescence turn-end: the bridge streamed the reply and went idle without ever
            // answering session/prompt. For observed compatibility delivery, the waiter already
            // proved that at least one real model event arrived; direct calls retain legacy behavior.
            Ok(TurnEnd::Quiescent) => {
                info!(
                    target: "nexus_agent::acp",
                    acp_session = %acp_session,
                    buffered_chunks = buffered,
                    quiescence_ms = quiescence.as_millis() as u64,
                    "ACP turn-end inferred from stream quiescence (no PromptResponse; bridge went \
                     idle after streaming the reply)"
                );
                (
                    Ok(nexus_contracts::BusTurnOutcome::Completed),
                    "turn/completed",
                    serde_json::json!({
                        "nativeSessionId": acp_session.as_ref(),
                        "reason": "quiescent",
                        "modelEvents": model_events,
                    }),
                )
            }
            Ok(TurnEnd::InterruptedPromptHandoff) => {
                info!(
                    target: "nexus_agent::acp",
                    acp_session = %acp_session,
                    buffered_chunks = buffered,
                    model_events,
                    quiescence_ms = quiescence.as_millis() as u64,
                    "ACP replacement handoff completed after causal model output"
                );
                self.updates.mark_live_cancelled();
                (
                    Ok(nexus_contracts::BusTurnOutcome::Cancelled),
                    "turn/completed",
                    serde_json::json!({
                        "nativeSessionId": acp_session.as_ref(),
                        "reason": "interrupted_handoff",
                        "modelEvents": model_events,
                    }),
                )
            }
            Ok(TurnEnd::Cancelled) => {
                if strict {
                    (
                        Err(NexusError::Adapter("strict ACP prompt was interrupted".into()).into()),
                        "turn/error",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "errorKind": "strict_cancelled",
                        }),
                    )
                } else {
                    self.updates.mark_live_cancelled();
                    info!(
                        target: "nexus_agent::acp",
                        acp_session = %acp_session,
                        buffered_chunks = buffered,
                        model_events,
                        "ACP session/cancel accepted; releasing the old local turn for replacement"
                    );
                    (
                        Ok(nexus_contracts::BusTurnOutcome::Cancelled),
                        "turn/completed",
                        serde_json::json!({
                            "nativeSessionId": acp_session.as_ref(),
                            "reason": "cancelled",
                            "modelEvents": model_events,
                        }),
                    )
                }
            }
        };
        if let Some(recorder) = lifecycle_recorder.as_ref() {
            recorder.record(acp_session.as_ref(), turn_event, turn_payload);
        }
        result.map(|outcome| {
            let events = if strict {
                self.updates.take()
            } else {
                Vec::new()
            };
            (events, outcome)
        })
    }

    /// Drain the [`StreamEvent`]s captured during the most recent [`AcpEngine::inject`], in order.
    /// Called by [`super::Adapter::stream_updates`] right after `inject` returns (turn-end already
    /// observed), so the buffer holds the complete, ordered stream for the turn.
    pub fn take_updates(&self) -> Vec<StreamEvent> {
        let events = self.updates.take();
        debug!(
            target: "nexus_agent::acp",
            events = events.len(),
            "draining captured turn updates for relay"
        );
        events
    }

    /// Transport-written prompt acceptance path (global lock order:
    /// `turn_lock` -> `store.write_lock` -> `Agent.sessions` -> `conn.try_lock()` ->
    /// `model_metadata` -> `prompt_evidence` -> `updates.live` -> `updates.buffer` ->
    /// `updates.prompt_promotions` -> `Bridge.state` [true leaf]).
    pub async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
        mut session_scope: Box<dyn super::SessionAcceptanceScope>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        use nexus_contracts::ports::{
            PromptAcceptanceOutcome, PromptAcceptanceReceipt, PromptFenceDecision,
            PromptTransportReceipt,
        };
        use nexus_contracts::{codes, ContractError};

        struct OneshotPromptReceipt(oneshot::Receiver<PromptTransportReceipt>);

        #[async_trait::async_trait]
        impl PromptAcceptanceReceipt for OneshotPromptReceipt {
            async fn wait(self: Box<Self>) -> PromptTransportReceipt {
                self.0
                    .await
                    .unwrap_or_else(|_| PromptTransportReceipt::WriteUncertain {
                        code: codes::DELIVERY_UNCERTAIN,
                        message: "ACP turn supervisor exited before write confirmation".into(),
                    })
            }
        }

        // -1. Guard against bare `/` and unadvertised leading-slash prompts BEFORE acquiring
        //     `prompt_dispatch_lock` or `turn_lock` (T-1852). 0 locks, 0 wire frames on refusal.
        let prompt = match self.guard_acp_prompt(prompt, false) {
            Ok(text) => text,
            Err(reason) => {
                return PromptAcceptanceOutcome::RejectedBeforeWrite(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: reason,
                });
            }
        };

        // 0. Serialize prompt dispatch against any in-flight `cancel_active_turn` settlement or
        //    mid-turn steer write before checking `turn_lock`. Strictly outside `turn_lock`.
        let dispatch_guard = self.prompt_dispatch_lock.lock().await;

        // 1. Nonblocking turn_lock FIRST (contended -> BusyDeferred, 0 frames, no global lock held).
        let Ok(turn_guard) = self.turn_lock.clone().try_lock_owned() else {
            return PromptAcceptanceOutcome::BusyDeferred;
        };

        let turn_guard = NativeTurnGuard::new(turn_guard, self.evidence.clone());
        if self.evidence.lock().unwrap().native_stop.is_some() {
            return PromptAcceptanceOutcome::BusyDeferred;
        }

        // 2. Acquire store.write_lock and check shutdown fence.
        let fence_guard = match fence.acquire_before_shutdown().await {
            PromptFenceDecision::DeferredForShutdown => {
                return PromptAcceptanceOutcome::DeferredForShutdown;
            }
            PromptFenceDecision::Armed(guard) => guard,
        };

        let (accept_pub_tx, accept_pub_rx) = oneshot::channel::<PromptTransportReceipt>();
        let (proj_cmd_tx, proj_cmd_rx) = oneshot::channel::<super::ProjectionCommand>();
        let (native_done_tx, native_done_rx) = oneshot::channel::<super::TurnTerminalOutcome>();

        let mut turn_guard = Some(turn_guard);
        let mut fence_guard = Some(fence_guard);
        let mut accept_pub_tx = Some(accept_pub_tx);
        let mut proj_cmd_tx = Some(proj_cmd_tx);
        let mut proj_cmd_rx = Some(proj_cmd_rx);
        let mut native_done_tx = Some(native_done_tx);
        let mut native_done_rx = Some(native_done_rx);
        let mut prompt_slot = Some(prompt);

        // 3. Synchronously lock Agent.sessions -> conn.try_lock() -> metadata -> evidence ->
        //    updates.live -> updates.buffer -> updates.prompt_promotions -> Bridge.state (true leaf).
        let handoff_result = session_scope.with_verified_session(&mut |handoff| {
            // 4. Nonblocking conn.try_lock() (M1: never .await or blocking_lock under store/sessions).
            let Ok(conn_guard) = self.conn.try_lock() else {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "native ACP connection is busy (cancellation or teardown in progress)"
                        .into(),
                });
            };
            let Some(live) = conn_guard.as_ref() else {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "acp engine not connected".into(),
                });
            };
            let Some(session_id) = live.session_id.clone() else {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "no active session (open or resume first)".into(),
                });
            };
            let acp_session = session_id.0.clone();
            let model_owner = live.model_connection_owner.clone();
            let protocol = live.protocol.clone();
            let connection = live.connection.clone();
            let lifecycle_recorder = live.lifecycle_recorder.clone();
            let prompt_text = prompt_slot.take().expect("prompt present once");
            let expected_prompt = prompt_text.clone();
            let request = PromptRequest::new(
                session_id,
                vec![ContentBlock::Text(TextContent::new(prompt_text))],
            );

            // Nonblocking write-capacity & frame-limit reservation before entering leaf locks.
            let prepared = protocol
                .prepare_legacy_prompt_write(&request)
                .map_err(|message| ContractError {
                    code: codes::INTERNAL_ERROR,
                    message,
                })?;

            // 5. Acquire remaining synchronous locks in strict global order; Bridge.state is true leaf.
            let mut metadata = self.model_metadata.lock().unwrap();
            let mut evidence = self.evidence.lock().unwrap();
            if evidence.native_stop.is_some() {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "ACP native Stop settlement is pending; prompt was not submitted".into(),
                });
            }
            let evidence_owner = evidence.owner.clone();
            let mut live_relay = self.updates.live.lock().unwrap();
            let mut buffer = self.updates.buffer.lock().unwrap();
            let mut promotions = self.updates.prompt_promotions.lock().unwrap();

            // Arm pending tool-call tracking BEFORE committing the prompt write or releasing
            // locks so a fast first tool notification cannot race ahead of turn scope arming.
            // If commit fails, early return drops `tool_turn_guard` before releasing `turn_lock`.
            let tool_turn_guard = self.updates.begin_turn_scope(Some(model_owner.as_str()));

            let fg = fence_guard.as_ref().expect("fence guard held");
            let (prompt_turn, write_admitted_rx) = match protocol.commit_legacy_prompt_write(
                &connection,
                &acp_session,
                request,
                prepared,
                || fg.try_enter(),
            ) {
                Ok(pair) => pair,
                Err(super::session_protocol::PromptCommitError::AttemptClosed) => {
                    return Err(ContractError {
                        code: codes::DELIVERY_UNCERTAIN,
                        message: "prompt attempt closed before adapter entry".into(),
                    });
                }
                Err(
                    super::session_protocol::PromptCommitError::DisconnectedOrStaleRoot(message)
                    | super::session_protocol::PromptCommitError::Serialization(message),
                ) => {
                    return Err(ContractError {
                        code: codes::INTERNAL_ERROR,
                        message,
                    });
                }
            };

            // Irreversible handoff: Bridge.state is dropped; metadata/evidence/live/buffer/conn/
            // Agent.sessions/store.write_lock are ALL still held with zero .await!
            buffer.clear();
            promotions.clear();
            let model_events_before = self.updates.model_events();
            let cancel_generation = self
                .cancel_generation
                .load(std::sync::atomic::Ordering::Acquire);
            let (relay_token, relay_rx) = live_relay.install_owned();
            let prompt_req_id = prompt_turn.id();
            if evidence.owner == evidence_owner && evidence.state != TurnState::Unavailable {
                evidence.submitted(prompt_req_id.clone());
                evidence.current_release_notify = Some(fence.clone());
            }
            let req_id = serde_json::to_value(&prompt_req_id).expect("SDK request id serializes");
            metadata.register_prompt(&model_owner, req_id.clone(), &acp_session);
            let pending_metadata = PendingMetadataRequest::new(
                self.model_metadata.clone(),
                model_owner.clone(),
                req_id,
            );

            // Drop engine locks in reverse order BEFORE invoking session handoff (still holding
            // Agent.sessions, store.write_lock, and turn_lock!).
            drop(promotions);
            drop(buffer);
            drop(live_relay);
            drop(evidence);
            drop(metadata);
            drop(conn_guard);

            // Synchronously register ActiveTurnGuard, reserve projection_tail slot, and spawn
            // the Projection Task BEFORE releasing Agent.sessions / store.write_lock!
            let active_turn = handoff.commit_and_spawn_projection(
                relay_rx,
                proj_cmd_rx.take().expect("proj_cmd_rx once"),
                native_done_rx.take().expect("native_done_rx once"),
            );

            // Spawn the owned Native Turn Supervisor right here before dropping locks!
            let mut supervisor_turn_guard = turn_guard.take().expect("turn_guard once");
            supervisor_turn_guard.release_notify = Some(fence.clone());
            let supervisor_accept_tx = accept_pub_tx.take().expect("accept_pub_tx once");
            let supervisor_proj_cmd_tx = proj_cmd_tx.take().expect("proj_cmd_tx once");
            let supervisor_native_done_tx = native_done_tx.take().expect("native_done_tx once");
            let relay_guard = LiveRelayGuard {
                updates: Arc::clone(&self.updates),
                token: relay_token,
            };
            let steers_guard = ActiveTurnSteersGuard::arm(Arc::clone(&self.active_turn_steers));
            let conn_ref = Arc::clone(&self.conn);
            let model_metadata_ref = Arc::clone(&self.model_metadata);
            let updates = Arc::clone(&self.updates);
            let evidence_ref = Arc::clone(&self.evidence);
            let cancel_gen_ref = Arc::clone(&self.cancel_generation);
            let cancel_notify = Arc::clone(&self.cancel_notify);
            let harness = self.harness.clone();
            let recent_error_stderr = Arc::clone(&self.recent_error_stderr);
            recent_error_stderr.clear();
            let timeout = self.turn_timeout_override.unwrap_or_else(turn_timeout);
            let cancel_settle_grace = self.cancel_settle_grace;
            let quiescence = quiescence_window();

            tokio::spawn(async move {
                let _turn_guard = supervisor_turn_guard;
                let _active_turn = active_turn;
                let _pending_metadata = pending_metadata;
                let _tool_turn_guard = tool_turn_guard;
                let relay_guard = relay_guard;

                // Phase 1: Write admission wait (strictly after stdin.write_all + \n + flush).
                match write_admitted_rx.await {
                    Ok(Ok(())) => {
                        evidence_ref
                            .lock()
                            .unwrap()
                            .mark_native_open(&evidence_owner, &prompt_req_id);
                        if let Some(recorder) = lifecycle_recorder.as_ref() {
                            recorder.record(
                                acp_session.as_ref(),
                                "turn/started",
                                serde_json::json!({
                                    "nativeSessionId": acp_session.as_ref(),
                                    "strict": false,
                                }),
                            );
                        }
                        // Publish AcceptedWritten FIRST (decoupled from projection sink!).
                        let _ = supervisor_accept_tx.send(PromptTransportReceipt::AcceptedWritten);
                        // Nonblocking start signal to Projection Task.
                        let _ = supervisor_proj_cmd_tx.send(super::ProjectionCommand::Start);
                    }
                    Ok(Err(message)) => {
                        if let Some(recorder) = lifecycle_recorder.as_ref() {
                            recorder.record(
                                acp_session.as_ref(),
                                "turn/error",
                                serde_json::json!({
                                    "nativeSessionId": acp_session.as_ref(),
                                    "errorKind": "write_uncertain",
                                }),
                            );
                        }
                        let code = codes::DELIVERY_UNCERTAIN;
                        let _ = supervisor_accept_tx.send(PromptTransportReceipt::WriteUncertain {
                            code,
                            message: message.clone(),
                        });
                        let _ = supervisor_proj_cmd_tx.send(
                            super::ProjectionCommand::WriteUncertainError {
                                reason: super::TurnErrorReason::Disconnected,
                                code,
                                message,
                            },
                        );
                        drop(relay_guard);
                        drop(_tool_turn_guard);
                        drop(_pending_metadata);
                        drop(_active_turn);
                        drop(_turn_guard);
                        return;
                    }
                    Err(_) => {
                        if let Some(recorder) = lifecycle_recorder.as_ref() {
                            recorder.record(
                                acp_session.as_ref(),
                                "turn/error",
                                serde_json::json!({
                                    "nativeSessionId": acp_session.as_ref(),
                                    "errorKind": "write_uncertain",
                                }),
                            );
                        }
                        let code = codes::DELIVERY_UNCERTAIN;
                        let message =
                            "native ACP connection closed before prompt write completed".to_string();
                        let _ = supervisor_accept_tx.send(PromptTransportReceipt::WriteUncertain {
                            code,
                            message: message.clone(),
                        });
                        let _ = supervisor_proj_cmd_tx.send(
                            super::ProjectionCommand::WriteUncertainError {
                                reason: super::TurnErrorReason::Disconnected,
                                code,
                                message,
                            },
                        );
                        drop(relay_guard);
                        drop(_tool_turn_guard);
                        drop(_pending_metadata);
                        drop(_active_turn);
                        drop(_turn_guard);
                        return;
                    }
                }

                // Phase 2: Bounded native completion wait (independent of projection sink!).
                let mut prompt_response = TrackedPromptFuture::new(prompt_turn.block_task());
                let outcome = {
                    let prompt_outcome = async {
                        if is_queue_backed_harness(harness.as_ref()) {
                            tokio::select! {
                                response = &mut prompt_response => {
                                    let deferred = response.as_ref().is_ok_and(|response| {
                                        response.usage.is_none() && updates.has_hermes_busy_queue_ack()
                                    });
                                    if deferred {
                                        let Some(promoted_at) = wait_for_prompt_promotion(
                                            &updates,
                                            &expected_prompt,
                                            Some(model_owner.as_str()),
                                        )
                                        .await
                                        else {
                                            return TurnEnd::Response(Err(
                                                agent_client_protocol::Error::internal_error()
                                                    .data("ACP connection closed before prompt promotion"),
                                            ));
                                        };
                                        if wait_for_model_quiescence(
                                            &updates,
                                            promoted_at,
                                            quiescence,
                                            Some(model_owner.as_str()),
                                        )
                                        .await
                                        {
                                            TurnEnd::Quiescent
                                        } else {
                                            TurnEnd::Response(Err(
                                                agent_client_protocol::Error::internal_error()
                                                    .data("ACP connection closed before turn quiescence"),
                                            ))
                                        }
                                    } else {
                                        TurnEnd::Response(response)
                                    }
                                }
                                quiescent = wait_for_model_quiescence(
                                    &updates,
                                    model_events_before,
                                    quiescence,
                                    Some(model_owner.as_str()),
                                ) => {
                                    if quiescent {
                                        TurnEnd::Quiescent
                                    } else {
                                        TurnEnd::Response(Err(
                                            agent_client_protocol::Error::internal_error()
                                                .data("ACP connection closed before turn quiescence"),
                                        ))
                                    }
                                }
                            }
                        } else if is_quiescence_compat_harness(harness.as_ref()) {
                            tokio::select! {
                                response = &mut prompt_response => TurnEnd::Response(response),
                                quiescent = wait_for_model_quiescence(
                                    &updates,
                                    model_events_before,
                                    quiescence,
                                    Some(model_owner.as_str()),
                                ) => {
                                    if quiescent {
                                        TurnEnd::Quiescent
                                    } else {
                                        TurnEnd::Response(Err(
                                            agent_client_protocol::Error::internal_error()
                                                .data("ACP connection closed before turn quiescence"),
                                        ))
                                    }
                                }
                            }
                        } else {
                            let response = (&mut prompt_response).await;
                            if response
                                .as_ref()
                                .err()
                                .is_some_and(is_interrupted_prompt_handoff)
                            {
                                if wait_for_model_quiescence(
                                    &updates,
                                    model_events_before,
                                    quiescence,
                                    Some(model_owner.as_str()),
                                )
                                .await
                                {
                                    TurnEnd::InterruptedPromptHandoff
                                } else {
                                    TurnEnd::Response(Err(
                                        agent_client_protocol::Error::internal_error()
                                            .data("ACP connection closed during prompt handoff"),
                                    ))
                                }
                            } else {
                                TurnEnd::Response(response)
                            }
                        }
                    };
                    let mut prompt_outcome = std::pin::pin!(prompt_outcome);
                    tokio::select! {
                        biased;
                        turn_end = &mut prompt_outcome => Ok(turn_end),
                        () = wait_for_cancel_after_shared(&cancel_gen_ref, &cancel_notify, cancel_generation) => {
                            match tokio::time::timeout(cancel_settle_grace, &mut prompt_outcome).await {
                                Ok(turn_end) => Ok(turn_end),
                                Err(_) => Ok(TurnEnd::Cancelled),
                            }
                        }
                        () = wait_for_inactivity_timeout(&updates, timeout) => Err(()),
                    }
                };
                // Drain every registered mid-turn `steer_via_prompt` waiter and atomically disarm
                // `active_turn_steers` BEFORE closing `relay_guard`, emitting `TurnEnd`, or
                // releasing `turn_lock`.
                let outcome = if outcome.is_ok() {
                    match steers_guard
                        .drain_and_disarm(
                            &updates,
                            &cancel_gen_ref,
                            &cancel_notify,
                            cancel_generation,
                            cancel_settle_grace,
                            timeout,
                        )
                        .await
                    {
                        SteerDrainOutcome::Completed => outcome,
                        SteerDrainOutcome::Cancelled => Ok(TurnEnd::Cancelled),
                        SteerDrainOutcome::TimedOut => Err(()),
                    }
                } else {
                    drop(steers_guard);
                    outcome
                };

                let model_events = updates.model_events().saturating_sub(model_events_before);
                let terminal = match outcome {
                    Err(_) => {
                        let cancel_sent = cancel_timed_out_turn(
                            &conn_ref,
                            &model_metadata_ref,
                            &updates,
                            &model_owner,
                            acp_session.as_ref(),
                        )
                        .await;
                        if cancel_sent && prompt_response.is_pending() {
                            let settle_grace =
                                TIMEOUT_CANCEL_SETTLE_GRACE.min(cancel_settle_grace);
                            prompt_response.settle_if_pending(settle_grace).await;
                        }
                        warn!(
                            target: "nexus_agent::acp",
                            acp_session = %acp_session,
                            timeout_secs = timeout.as_secs(),
                            cancel_sent,
                            "ACP session/prompt timed out without model progress; sent session/cancel and releasing turn lock"
                        );
                        super::TurnTerminalOutcome::Error {
                            reason: super::TurnErrorReason::Timeout,
                            code: codes::INTERNAL_ERROR,
                            message: if cancel_sent {
                                format!(
                                    "ACP session/prompt timed out after {}s without model progress (session/cancel sent)",
                                    timeout.as_secs()
                                )
                            } else {
                                format!(
                                    "ACP session/prompt timed out after {}s without model progress",
                                    timeout.as_secs()
                                )
                            },
                        }
                    }
                    Ok(TurnEnd::Response(Ok(response))) => {
                        if response.stop_reason
                            == agent_client_protocol::schema::v1::StopReason::Cancelled
                        {
                            updates.mark_live_cancelled();
                            super::TurnTerminalOutcome::Error {
                                reason: super::TurnErrorReason::Cancelled,
                                code: codes::INTERNAL_ERROR,
                                message: "ACP prompt turn was cancelled".into(),
                            }
                        } else {
                            let provider_input_observed = response
                                .usage
                                .as_ref()
                                .is_some_and(|usage| usage.input_tokens > 0);
                            if is_queue_backed_harness(harness.as_ref())
                                && model_events == 0
                                && !provider_input_observed
                            {
                                super::TurnTerminalOutcome::Error {
                                    reason: super::TurnErrorReason::NativeError,
                                    code: codes::INTERNAL_ERROR,
                                    message: "ACP harness completed without model output; provider completion was not observed".into(),
                                }
                            } else {
                                super::TurnTerminalOutcome::Ok
                            }
                        }
                    }
                    Ok(TurnEnd::Response(Err(e))) => {
                        let reason = if protocol.is_disconnected() {
                            super::TurnErrorReason::Disconnected
                        } else {
                            super::TurnErrorReason::NativeError
                        };
                        let err_code: i32 = e.code.into();
                        if matches!(err_code, -32000 | 401 | 402 | 403)
                            && classify_clear_auth_reason(&e.message).is_none()
                        {
                            recent_error_stderr
                                .wait_briefly_if_empty(Duration::from_millis(25))
                                .await;
                        }
                        let recent_stderr = recent_error_stderr.snapshot();
                        let message = harness
                            .as_ref()
                            .and_then(|h| {
                                let source = format!("{h}.acp.prompt_error");
                                classify_acp_prompt_error_with_context(
                                    h.clone(),
                                    &e,
                                    &source,
                                    recent_stderr.as_deref(),
                                )
                            })
                            .and_then(|classified| match classified {
                                AdapterInjectError::OperatorAction(action)
                                    if action.reason.contains("auth_reason=") =>
                                {
                                    Some(format!(
                                        "{:?} operator action required ({})",
                                        action.harness, action.reason
                                    ))
                                }
                                _ => None,
                            })
                            .unwrap_or(e.message);
                        super::TurnTerminalOutcome::Error {
                            reason,
                            code: err_code,
                            message,
                        }
                    }
                    Ok(TurnEnd::Quiescent) | Ok(TurnEnd::InterruptedPromptHandoff) => {
                        super::TurnTerminalOutcome::Ok
                    }
                    Ok(TurnEnd::Cancelled) => super::TurnTerminalOutcome::Error {
                        reason: super::TurnErrorReason::Cancelled,
                        code: codes::INTERNAL_ERROR,
                        message: "ACP prompt turn was cancelled".into(),
                    },
                };

                if let Some(recorder) = lifecycle_recorder.as_ref() {
                    match &terminal {
                        super::TurnTerminalOutcome::Ok => {
                            recorder.record(
                                acp_session.as_ref(),
                                "turn/completed",
                                serde_json::json!({
                                    "nativeSessionId": acp_session.as_ref(),
                                    "modelEvents": model_events,
                                }),
                            );
                        }
                        super::TurnTerminalOutcome::Error { reason, .. } => {
                            recorder.record(
                                acp_session.as_ref(),
                                "turn/error",
                                serde_json::json!({
                                    "nativeSessionId": acp_session.as_ref(),
                                    "errorKind": reason.as_str(),
                                }),
                            );
                        }
                    }
                }

                // If the turn exited without a wire PromptResponse (e.g. quiescence, timeout,
                // or unacknowledged cancel), do not leave observation stuck in NativeOpen.
                evidence_ref
                    .lock()
                    .unwrap()
                    .clear_native_open(&evidence_owner, &prompt_req_id);

                // Clear ONLY our exact relay_token -> closes relay_rx for Projection Task!
                drop(relay_guard);
                drop(_tool_turn_guard);
                let _ = supervisor_native_done_tx.send(terminal);
                drop(_pending_metadata);
                drop(_active_turn);
                drop(_turn_guard);
            });

            Ok(())
        });

        // Release store.write_lock and prompt_dispatch_lock immediately after handoff.
        drop(fence_guard.take());
        drop(dispatch_guard);

        match handoff_result {
            Ok(()) => {
                PromptAcceptanceOutcome::Submitted(Box::new(OneshotPromptReceipt(accept_pub_rx)))
            }
            Err(error) => PromptAcceptanceOutcome::RejectedBeforeWrite(error),
        }
    }
}

async fn wait_for_cancel_after_shared(
    cancel_generation: &std::sync::atomic::AtomicU64,
    cancel_notify: &tokio::sync::Notify,
    observed_generation: u64,
) {
    loop {
        let notified = cancel_notify.notified();
        if cancel_generation.load(std::sync::atomic::Ordering::Acquire) != observed_generation {
            return;
        }
        notified.await;
    }
}

fn is_transient_acp_admission_refusal(err: &agent_client_protocol::Error) -> bool {
    matches!(
        err.message.as_str(),
        "native ACP request capacity refused" | "native ACP submission capacity refused"
    )
}

fn is_quiescence_compat_harness(_harness: Option<&HarnessId>) -> bool {
    // Bundled `@agentclientprotocol/codex-acp` always returns an authoritative `PromptResponse`
    // via `runTurn` -> `awaitTurnCompleted`. Exiting observed Codex turns early on an 8s quiet
    // pause (e.g. during a tool call or build) drops `turn_lock` mid-turn and leaks
    // `normal_requests` permits in `session_protocol.rs` until subsequent deliveries fail.
    // Codex now awaits the real `PromptResponse` bounded by inactivity timeout, matching Claude,
    // Antigravity, and OpenCode.
    false
}

fn acp_completion_source(harness: Option<&HarnessId>) -> String {
    let harness = harness.map(|h| h.as_str()).unwrap_or("other");
    format!("{harness}.acp.turn_completion")
}

/// Resolve an optional cwd string to an absolute path for ACP `cwd` fields (which must be a
/// path). Falls back to the process cwd, then `/`.
fn resolve_cwd(cwd: Option<&str>) -> std::path::PathBuf {
    cwd.map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| "/".into()))
}

fn creation_workspace(ctx: &LaunchCtx) -> Option<String> {
    if ctx.acp_session_creation != AcpSessionCreation::RestrictedWorkspace {
        return None;
    }
    let configured = std::path::Path::new(ctx.cwd.as_deref()?);
    if !configured.is_absolute() {
        return None;
    }
    configured.canonicalize().ok()?.to_str().map(str::to_owned)
}

/// Build a [`NewSessionRequest`] for the given working directory, optionally injecting the nexus
/// internal MCP server when bus identity is present in `ctx`.
///
/// When `ctx.bus_name`/`bus_project` are both `Some`, a single stdio MCP server is
/// appended whose command is the current `nexus` executable (falling back to the literal string
/// `"nexus"`) and whose args are:
///
/// ```text
/// mcp --as <name> --project <project> [--client-key <key>] [--agent <agent>]
/// ```
///
/// This wires the bus tools into every ACP `session/new` request so launched agents always have
/// the nexus bus available over the standard MCP channel.
pub fn build_new_session_request(cwd: Option<&str>, ctx: &LaunchCtx) -> NewSessionRequest {
    build_new_session_request_for_capabilities(cwd, ctx, false)
}

/// Build a [`NewSessionRequest`] selecting HTTP or stdio `mcp-proxy` transport for `ctx.mcp_hub`
/// according to the agent's advertised `mcpCapabilities.http`.
pub fn build_new_session_request_for_capabilities(
    cwd: Option<&str>,
    ctx: &LaunchCtx,
    supports_http: bool,
) -> NewSessionRequest {
    let root = resolve_cwd(cwd);
    NewSessionRequest::new(root)
        .mcp_servers(bus_mcp_servers_for_capabilities(ctx, supports_http))
        .meta(ctx.session_meta.clone())
}

/// Build `session/load` with the same launch-scoped Nexus MCP identity as `session/new`.
/// ACP treats MCP servers as session-setup data rather than durable provider state, so omitting
/// them on resume leaves the loaded model context pointing at a dead pre-restart MCP process.
pub fn build_load_session_request(
    resume_key: &str,
    cwd: Option<&str>,
    ctx: &LaunchCtx,
) -> LoadSessionRequest {
    build_load_session_request_for_capabilities(resume_key, cwd, ctx, false)
}

/// Build `session/load` selecting HTTP or stdio `mcp-proxy` transport for `ctx.mcp_hub`.
pub fn build_load_session_request_for_capabilities(
    resume_key: &str,
    cwd: Option<&str>,
    ctx: &LaunchCtx,
    supports_http: bool,
) -> LoadSessionRequest {
    LoadSessionRequest::new(SessionId::new(resume_key), resolve_cwd(cwd))
        .mcp_servers(bus_mcp_servers_for_capabilities(ctx, supports_http))
        .meta(ctx.session_meta.clone())
}

/// Build `session/resume` with the same launch-scoped Nexus MCP identity as `session/new`.
/// Providers that support `session/resume` reopen the conversation without replaying history.
pub fn build_resume_session_request(
    resume_key: &str,
    cwd: Option<&str>,
    ctx: &LaunchCtx,
) -> ResumeSessionRequest {
    build_resume_session_request_for_capabilities(resume_key, cwd, ctx, false)
}

/// Build `session/resume` selecting HTTP or stdio `mcp-proxy` transport for `ctx.mcp_hub`.
pub fn build_resume_session_request_for_capabilities(
    resume_key: &str,
    cwd: Option<&str>,
    ctx: &LaunchCtx,
    supports_http: bool,
) -> ResumeSessionRequest {
    ResumeSessionRequest::new(SessionId::new(resume_key), resolve_cwd(cwd))
        .mcp_servers(bus_mcp_servers_for_capabilities(ctx, supports_http))
        .meta(ctx.session_meta.clone())
}

/// Validate `ctx.launch_config` fail-closed against schema bounds and reserved names (`T-1103`,
/// Grants Slice 2b).
///
/// When `ctx.mcp_hub` is `Some`, valid entries in `launch_config.mcp_servers` have already been
/// adopted into the Hub (and added to `hub.suppressed_servers`) and are NEVER injected directly
/// into ACP `mcpServers`, so validation enforces schema/reserved-name rules without rejecting
/// adopted entries for appearing in `suppressed_servers`.
pub fn validate_launch_config_for_ctx(ctx: &LaunchCtx) -> Result<(), String> {
    if let Some(launch_cfg) = ctx.launch_config.as_ref() {
        launch_cfg.validate(&[])?;
    }
    Ok(())
}

/// Checked variant of [`bus_mcp_servers_for_capabilities`] that fails closed if
/// `ctx.launch_config` violates schema bounds or Hub suppression rules (`T-1103`).
pub fn try_bus_mcp_servers_for_capabilities(
    ctx: &LaunchCtx,
    supports_http: bool,
) -> Result<Vec<SchemaMcpServer>, String> {
    validate_launch_config_for_ctx(ctx)?;
    Ok(bus_mcp_servers_for_capabilities(ctx, supports_http))
}

/// Build the ACP `mcpServers` list for a session request given whether the harness advertised
/// `agentCapabilities.mcpCapabilities.http`.
///
/// Callers in session open/load/resume validate `ctx.launch_config` fail-closed via
/// [`validate_launch_config_for_ctx`] beforehand; direct callers that need checked errors should
/// use [`try_bus_mcp_servers_for_capabilities`].
pub fn bus_mcp_servers_for_capabilities(
    ctx: &LaunchCtx,
    supports_http: bool,
) -> Vec<SchemaMcpServer> {
    let mut servers = Vec::new();
    if ctx.suppress_acp_mcp {
        return servers;
    }
    if let Some(hub) = &ctx.mcp_hub {
        if supports_http && !ctx.prefer_hub_proxy {
            let http = McpServerHttp::new(nexus_common::MCP_HUB_ENTRY_NAME, hub.hub_url.clone())
                .headers(vec![HttpHeader::new(
                    "Authorization",
                    format!("Bearer {}", hub.token),
                )]);
            servers.push(SchemaMcpServer::Http(http));
        } else {
            let nexus_exe =
                std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("nexus"));
            let mut env_vars = mcp_store_env(ctx);
            env_vars.retain(|v| {
                v.name != nexus_common::NEXUS_MCP_URL_ENV
                    && v.name != nexus_common::NEXUS_MCP_TOKEN_ENV
            });
            env_vars.push(EnvVariable::new(
                nexus_common::NEXUS_MCP_URL_ENV,
                hub.hub_url.clone(),
            ));
            env_vars.push(EnvVariable::new(
                nexus_common::NEXUS_MCP_TOKEN_ENV,
                hub.token.clone(),
            ));
            let stdio = McpServerStdio::new(nexus_common::MCP_HUB_ENTRY_NAME, nexus_exe)
                .args(vec!["mcp-proxy".to_string()])
                .env(env_vars);
            servers.push(SchemaMcpServer::Stdio(stdio));
        }
    } else if let (Some(name), Some(project)) = (&ctx.bus_name, &ctx.bus_project) {
        let nexus_exe =
            std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("nexus"));

        let mut args = vec![
            "mcp".to_string(),
            "--as".to_string(),
            name.clone(),
            "--project".to_string(),
            project.clone(),
        ];
        if let Some(key) = &ctx.bus_client_key {
            args.push("--client-key".to_string());
            args.push(key.clone());
        }
        if let Some(agent) = &ctx.bus_agent {
            args.push("--agent".to_string());
            args.push(agent.clone());
        }

        let stdio = McpServerStdio::new("nexus-bus", nexus_exe)
            .args(args)
            .env(mcp_store_env(ctx));

        servers.push(SchemaMcpServer::Stdio(stdio));
    }

    // Grants Slice 2b (virtual Hub router): when `ctx.mcp_hub` is `Some`, every non-Hub MCP server
    // in `launch_config.mcp_servers` is adopted into the Hub (with credentials vaulted there) and
    // NEVER forwarded directly in ACP `session/new` `mcpServers`. Only legacy Hub-disabled launches
    // attach direct `launch_config.mcp_servers`.
    if ctx.mcp_hub.is_none() {
        if let Some(launch_cfg) = ctx.launch_config.as_ref() {
            if launch_cfg.validate(&[]).is_ok() {
                for (name, spec) in &launch_cfg.mcp_servers {
                    match spec {
                        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
                            let env_vars = env
                                .iter()
                                .map(|(k, v)| EnvVariable::new(k.clone(), v.clone()))
                                .collect();
                            let stdio = McpServerStdio::new(
                                name.clone(),
                                std::path::PathBuf::from(command),
                            )
                            .args(args.clone())
                            .env(env_vars);
                            servers.push(SchemaMcpServer::Stdio(stdio));
                        }
                        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
                            if supports_http {
                                let hdrs = headers
                                    .iter()
                                    .map(|(k, v)| HttpHeader::new(k.clone(), v.clone()))
                                    .collect();
                                let http =
                                    McpServerHttp::new(name.clone(), url.clone()).headers(hdrs);
                                servers.push(SchemaMcpServer::Http(http));
                            }
                        }
                    }
                }
            }
        }
    }

    servers
}

/// Daemon discovery must be explicit on the ACP MCP descriptor. Some ACP bridges launch MCP
/// children from a clean environment instead of inheriting the harness process environment.
/// Durable-store coordinates are intentionally absent: MCP reaches the sole store owner over IPC.
/// The optional Tokio worker cap is resource policy, not identity or store authority, and must
/// survive bridges that intentionally sanitize their MCP child environment.
fn mcp_store_env(ctx: &LaunchCtx) -> Vec<EnvVariable> {
    ctx.env
        .iter()
        .filter(|(key, _)| {
            matches!(
                key.as_str(),
                "NEXUS_HOME" | "NEXUS_NO_AUTOSTART" | "TOKIO_WORKER_THREADS"
            )
        })
        .map(|(key, value)| EnvVariable::new(key.clone(), value.clone()))
        .collect()
}

fn scrub_inherited_identity_env(command: &mut Command) {
    for (key, _) in std::env::vars_os() {
        if should_scrub_inherited_env(&key) {
            command.env_remove(key);
        }
    }
}

#[doc(hidden)]
pub fn should_scrub_inherited_env(key: &std::ffi::OsStr) -> bool {
    let Some(key) = key.to_str() else {
        return false;
    };
    key.starts_with("NEXUS_")
        || key.starts_with("CODEX_")
        || matches!(
            key,
            "CLAUDE_CONFIG_DIR"
                | "HERMES_HOME"
                | "OPENCODE_HOME"
                | "OPENCODE_CONFIG_DIR"
                | "OPENCODE_CONFIG_CONTENT"
                | "OPENCODE_DB"
        )
}

fn permission_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Callback invoked for each non-empty stderr line emitted by a headless ACP harness process:
/// `(harness, agent_id, session_id, line)`.
pub type HarnessStderrObserver =
    Arc<dyn Fn(&str, Option<&str>, Option<&str>, &str) + Send + Sync>;

static HARNESS_STDERR_OBSERVER: std::sync::RwLock<Option<HarnessStderrObserver>> =
    std::sync::RwLock::new(None);

/// Register (or clear) the daemon-level headless harness stderr observer (T-1738).
pub fn set_harness_stderr_observer(observer: Option<HarnessStderrObserver>) {
    if let Ok(mut slot) = HARNESS_STDERR_OBSERVER.write() {
        *slot = observer;
    }
}

struct StartupStderrCapture {
    active: std::sync::atomic::AtomicBool,
    closed_flag: std::sync::atomic::AtomicBool,
    bytes: std::sync::atomic::AtomicUsize,
    lines: Mutex<Vec<String>>,
    closed: tokio::sync::Notify,
}

impl StartupStderrCapture {
    const MAX_LINES: usize = 16;
    const MAX_BYTES: usize = 4096;

    fn new() -> Self {
        Self {
            active: std::sync::atomic::AtomicBool::new(true),
            closed_flag: std::sync::atomic::AtomicBool::new(false),
            bytes: std::sync::atomic::AtomicUsize::new(0),
            lines: Mutex::new(Vec::new()),
            closed: tokio::sync::Notify::new(),
        }
    }

    fn record_line(&self, line: &str) {
        if !self.active.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let mut lines = self.lines.lock().unwrap();
        if lines.len() >= Self::MAX_LINES {
            return;
        }
        let current_bytes = self.bytes.load(std::sync::atomic::Ordering::Relaxed);
        if current_bytes.saturating_add(line.len()) > Self::MAX_BYTES {
            return;
        }
        self.bytes
            .store(current_bytes + line.len(), std::sync::atomic::Ordering::Relaxed);
        lines.push(line.to_string());
    }

    fn mark_closed(&self) {
        self.closed_flag
            .store(true, std::sync::atomic::Ordering::Release);
        self.closed.notify_waiters();
    }

    fn stop_capturing(&self) {
        self.active
            .store(false, std::sync::atomic::Ordering::Release);
        self.lines.lock().unwrap().clear();
    }

    async fn finish_and_take(&self) -> String {
        if !self.closed_flag.load(std::sync::atomic::Ordering::Acquire) {
            let notified = self.closed.notified();
            if !self.closed_flag.load(std::sync::atomic::Ordering::Acquire) {
                let _ = tokio::time::timeout(Duration::from_millis(50), notified).await;
            }
        }
        self.active
            .store(false, std::sync::atomic::Ordering::Release);
        let taken = std::mem::take(&mut *self.lines.lock().unwrap());
        taken.join("\n")
    }
}

struct RecentErrorStderrRing {
    lines: Mutex<std::collections::VecDeque<String>>,
    notify: tokio::sync::Notify,
}

impl RecentErrorStderrRing {
    const MAX_LINES: usize = 8;
    const MAX_LINE_BYTES: usize = 512;

    fn new() -> Self {
        Self {
            lines: Mutex::new(std::collections::VecDeque::new()),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn clear(&self) {
        self.lines.lock().unwrap().clear();
    }

    fn is_relevant_error_line(line: &str) -> bool {
        if classify_clear_auth_reason(line).is_some() {
            return true;
        }
        let lower = line.to_ascii_lowercase();
        lower.contains("level=error")
            || lower.contains("ai.error")
            || lower.contains("expired")
            || lower.contains("credit")
            || lower.contains("billing")
            || lower.contains("payment")
            || lower.contains("invalid api key")
            || lower.contains("invalid_api_key")
            || lower.contains("authentication")
            || lower.contains(" 401 ")
            || lower.contains("(401 ")
            || lower.contains(" 402 ")
            || lower.contains("(402 ")
            || lower.contains(" 403 ")
            || lower.contains("(403 ")
    }

    fn record_line(&self, scrubbed: &str) {
        if !Self::is_relevant_error_line(scrubbed) {
            return;
        }
        let mut bounded = String::new();
        for ch in scrubbed.chars() {
            if bounded.len() + ch.len_utf8() > Self::MAX_LINE_BYTES {
                break;
            }
            bounded.push(ch);
        }
        let mut lines = self.lines.lock().unwrap();
        if lines.len() >= Self::MAX_LINES {
            lines.pop_front();
        }
        lines.push_back(bounded);
        drop(lines);
        self.notify.notify_waiters();
    }

    fn snapshot(&self) -> Option<String> {
        let lines = self.lines.lock().unwrap();
        if lines.is_empty() {
            return None;
        }
        Some(lines.iter().cloned().collect::<Vec<_>>().join("\n"))
    }

    async fn wait_briefly_if_empty(&self, max_wait: Duration) {
        let notified = self.notify.notified();
        if !self.lines.lock().unwrap().is_empty() {
            return;
        }
        let _ = tokio::time::timeout(max_wait, notified).await;
    }
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')
}

fn is_id_boundary_before(bytes: &[u8], idx: usize) -> bool {
    idx == 0 || !is_token_char(bytes[idx - 1])
}

fn starts_with_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(needle))
}

/// Scrub API keys, bearer/basic credentials, JWTs, secret assignments, and vendor workspace,
/// credential, account, session, and event IDs from harness stderr before logging or buffering.
pub fn scrub_harness_stderr_line(line: &str) -> String {
    const SECRET_KV_KEYS: &[&str] = &[
        "x-api-key",
        "api-key",
        "api_key",
        "apikey",
        "authorization",
        "access_token",
        "refresh_token",
        "id_token",
        "client_secret",
        "secret",
        "password",
    ];
    const REDACTED_ID_PREFIXES: &[&str] = &[
        "cred_",
        "wrk_",
        "org_",
        "acct_",
        "acc_",
        "usr_",
        "user_",
        "key_",
        "tok_",
        "ses_",
        "evt_",
        "prj_",
        "proj_",
    ];
    const REDACTED_KEY_PREFIXES: &[&str] = &[
        "sk-",
        "AIza",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "xoxr-",
        "xoxs-",
    ];

    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;

    while i < bytes.len() {
        let rest = &line[i..];

        // 1. Bearer / Basic auth headers.
        if is_id_boundary_before(bytes, i)
            && (starts_with_ignore_ascii_case(rest, "Bearer ")
                || starts_with_ignore_ascii_case(rest, "Basic "))
        {
            let scheme_len = if starts_with_ignore_ascii_case(rest, "Bearer ") {
                7
            } else {
                6
            };
            let mut end = i + scheme_len;
            while end < bytes.len() && is_token_char(bytes[end]) {
                end += 1;
            }
            if end > i + scheme_len {
                out.push_str(&line[i..i + scheme_len]);
                out.push_str("<redacted>");
                i = end;
                continue;
            }
        }

        // 2. Key-value secret fields (api_key=..., x-api-key: ..., etc.).
        if is_id_boundary_before(bytes, i) {
            let mut matched_kv = false;
            for key in SECRET_KV_KEYS {
                if starts_with_ignore_ascii_case(rest, key) {
                    let after_key = i + key.len();
                    let mut j = after_key;
                    while j < bytes.len()
                        && matches!(bytes[j], b' ' | b'"' | b'\'' | b'\\')
                    {
                        j += 1;
                    }
                    if j < bytes.len() && matches!(bytes[j], b'=' | b':') {
                        j += 1;
                        while j < bytes.len()
                            && matches!(bytes[j], b' ' | b'"' | b'\'' | b'\\')
                        {
                            j += 1;
                        }
                        let val_start = j;
                        if key.eq_ignore_ascii_case("authorization")
                            && (starts_with_ignore_ascii_case(&line[j..], "Bearer ")
                                || starts_with_ignore_ascii_case(&line[j..], "Basic "))
                        {
                            j += if starts_with_ignore_ascii_case(&line[j..], "Bearer ") {
                                7
                            } else {
                                6
                            };
                        }
                        while j < bytes.len()
                            && !bytes[j].is_ascii_whitespace()
                            && !matches!(
                                bytes[j],
                                b'"' | b'\'' | b'\\' | b',' | b'}' | b']' | b')' | b'&' | b';'
                            )
                        {
                            j += 1;
                        }
                        if j > val_start {
                            out.push_str(&line[i..val_start]);
                            out.push_str("<redacted>");
                            i = j;
                            matched_kv = true;
                            break;
                        }
                    }
                }
            }
            if matched_kv {
                continue;
            }
        }

        // 3. JWTs (`eyJ... . ... . ...`).
        if is_id_boundary_before(bytes, i) && rest.starts_with("eyJ") {
            let mut end = i;
            let mut dots = 0usize;
            while end < bytes.len() && is_token_char(bytes[end]) {
                if bytes[end] == b'.' {
                    dots += 1;
                }
                end += 1;
            }
            if dots >= 2 && end - i >= 24 {
                out.push_str("<redacted>");
                i = end;
                continue;
            }
        }

        // 4. Known API key prefixes (`sk-...`, `AIza...`, etc.).
        if is_id_boundary_before(bytes, i) {
            let mut matched_key = false;
            for prefix in REDACTED_KEY_PREFIXES {
                if rest.starts_with(prefix) {
                    let mut end = i + prefix.len();
                    while end < bytes.len() && is_token_char(bytes[end]) {
                        end += 1;
                    }
                    if end >= i + prefix.len() + 8 {
                        out.push_str("<redacted>");
                        i = end;
                        matched_key = true;
                        break;
                    }
                }
            }
            if matched_key {
                continue;
            }
        }

        // 5. Prefixed vendor workspace / credential / account / session / event IDs.
        if is_id_boundary_before(bytes, i) {
            let mut matched_id = false;
            for prefix in REDACTED_ID_PREFIXES {
                if rest.starts_with(prefix) {
                    let mut end = i + prefix.len();
                    while end < bytes.len()
                        && (bytes[end].is_ascii_alphanumeric() || matches!(bytes[end], b'_' | b'-'))
                    {
                        end += 1;
                    }
                    if end >= i + prefix.len() + 4 {
                        out.push_str(prefix);
                        out.push_str("<redacted>");
                        i = end;
                        matched_id = true;
                        break;
                    }
                }
            }
            if matched_id {
                continue;
            }
        }

        let ch = rest.chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn is_opencode_structured_info_log(harness: &str, line: &str) -> bool {
    harness == "opencode"
        && (line.contains(" level=INFO ")
            || line.contains(" level=DEBUG ")
            || line.contains(" level=TRACE "))
}

/// Forward harness stderr lines to the tracing log with agent/session/harness attribution (best-effort),
/// and notify any registered daemon stderr observer.
async fn drain_stderr(
    stderr: tokio::process::ChildStderr,
    harness: String,
    agent_id: Option<String>,
    session_id: Option<String>,
    startup_stderr: Arc<StartupStderrCapture>,
    recent_error_stderr: Arc<RecentErrorStderrRing>,
) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            let scrubbed = scrub_harness_stderr_line(trimmed);
            startup_stderr.record_line(&scrubbed);
            recent_error_stderr.record_line(&scrubbed);
            if is_opencode_structured_info_log(&harness, &scrubbed) {
                debug!(
                    target: "nexus_agent::harness",
                    harness = %harness,
                    agent_id = agent_id.as_deref().unwrap_or(""),
                    session_id = session_id.as_deref().unwrap_or(""),
                    stderr = %scrubbed,
                    "harness stderr"
                );
                continue;
            }
            warn!(
                target: "nexus_agent::harness",
                harness = %harness,
                agent_id = agent_id.as_deref().unwrap_or(""),
                session_id = session_id.as_deref().unwrap_or(""),
                stderr = %scrubbed,
                "harness stderr"
            );
            let observer = HARNESS_STDERR_OBSERVER
                .read()
                .ok()
                .and_then(|slot| slot.clone());
            if let Some(cb) = observer {
                cb(&harness, agent_id.as_deref(), session_id.as_deref(), &scrubbed);
            }
        }
    }
    startup_stderr.mark_closed();
}

/// The SDK background task: register the `session/update` + permission handlers, run the
/// `initialize` handshake, publish the connection handle, then keep the connection alive until
/// the engine drops the shutdown sender. The child is shared with the engine via an
/// `Arc<Mutex<Option<Child>>>` so `AcpEngine::kill()` can reach it; this task takes the child
/// out at teardown to perform the final `wait()` / cleanup.
///
/// The `kill_signal_rx` oneshot is fired by [`AcpEngine::kill`] to request process-tree
/// termination and carries the completion acknowledgement. This task is the exclusive owner of
/// the `Child` after it calls `child_arc.take()`, so it is the only place that can safely wait on
/// the child while also signalling and verifying the whole process group.
const PERMISSION_SETTLED_RECORD_MAX_TIMEOUT: Duration = Duration::from_secs(5);
const PERMISSION_WRITE_ACK_TIMEOUT: Duration = Duration::from_secs(6);

async fn wait_for_permission_cancel(cancel_rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *cancel_rx.borrow() {
        return;
    }
    while cancel_rx.changed().await.is_ok() {
        if *cancel_rx.borrow() {
            return;
        }
    }
    // Sender dropped (connection ended) — treat as cancelled.
}

async fn record_settled_permission_audit(
    one_shot: &nexus_harness_core::OneShotPermissionResponder,
    final_outcome: &nexus_harness_core::PermissionDecisionOutcome,
    perm_req: &nexus_harness_core::PermissionRequestRecord,
    hook_record_port: Option<&Arc<dyn nexus_harness_core::HookRecordPort>>,
    log_dispatch: &tracing::Dispatch,
    settled_record_timeout: Duration,
) {
    let audit = one_shot.audit_record(final_outcome, permission_now_ms());
    let trace_id = nexus_common::new_trace_id();
    tracing::dispatcher::with_default(log_dispatch, || {
        info!(
            target: nexus_common::log::ACP_PERMISSION_AUDIT_TARGET,
            trace_id = %trace_id,
            request_id = %audit.request_id,
            harness = %audit.harness,
            session = %audit.session_id,
            tool = %audit.tool_call_id,
            answered_by = %audit.answered_by,
            outcome = %audit.outcome_kind,
            option = audit.selected_option_id.as_deref().unwrap_or("cancelled"),
            state = ?audit.state,
            "forwarded ACP permission decision settled"
        );
    });
    if let Some(rec_port) = hook_record_port {
        let settled_record = nexus_harness_core::HarnessHookRecord {
            schema_version: nexus_harness_core::HOOK_CONTRACT_SCHEMA_VERSION,
            occurrence_id: format!(
                "acp:{}:{}:settled",
                perm_req.runtime_id, perm_req.request_id
            ),
            harness: perm_req.harness.clone(),
            mode: nexus_harness_core::HarnessMode::HeadlessAcp,
            kind: nexus_harness_core::HookKind::Listener,
            event: "session/request_permission.settled".to_string(),
            session_id: perm_req.session_id.clone(),
            runtime_id: perm_req.runtime_id.clone(),
            recorded_at_ms: audit.recorded_at_ms,
            acp_mapping: nexus_harness_core::AcpMapping::None,
            payload: serde_json::to_value(&audit).unwrap_or_else(|_| serde_json::json!({})),
        };
        match tokio::time::timeout(
            settled_record_timeout,
            rec_port.append_record(settled_record),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                tracing::dispatcher::with_default(log_dispatch, || {
                    warn!(
                        target: nexus_common::log::ACP_PERMISSION_AUDIT_TARGET,
                        trace_id = %trace_id,
                        request_id = %audit.request_id,
                        state = ?audit.state,
                        error = %err,
                        "failed to persist settled ACP permission audit record"
                    );
                });
            }
            Err(_) => {
                tracing::dispatcher::with_default(log_dispatch, || {
                    warn!(
                        target: nexus_common::log::ACP_PERMISSION_AUDIT_TARGET,
                        trace_id = %trace_id,
                        request_id = %audit.request_id,
                        state = ?audit.state,
                        timeout_ms = settled_record_timeout.as_millis() as u64,
                        "timed out persisting settled ACP permission audit record"
                    );
                });
            }
        }
    }
}

/// Bounded channel capacity for non-blocking headless ACP lifecycle hook records.
const LIFECYCLE_RECORD_CHANNEL_CAPACITY: usize = 256;

/// Default bounded timeout for persisting one headless ACP lifecycle hook record so a slow or
/// hung [`nexus_harness_core::HookRecordPort`] never stalls the ACP event stream.
const DEFAULT_LIFECYCLE_RECORD_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum grace period spent draining queued lifecycle hook records during engine teardown.
const LIFECYCLE_DRAIN_MAX_GRACE: Duration = Duration::from_millis(250);

/// Maximum character length for bounded identifiers carried in ACP lifecycle hook payloads.
const MAX_LIFECYCLE_IDENTIFIER_CHARS: usize = 128;

/// Best-effort, bounded FIFO observational recorder for strictly body-free headless ACP lifecycle
/// `HookKind::Listener` records (`T-341`).
///
/// Unlike fail-closed permission/elicitation requests (which are durably journaled record-first
/// before awaiting a decision), observational lifecycle records are enqueued asynchronously on a
/// bounded queue so slow persistence never stalls live relay; queue saturation, append failures,
/// or teardown drain timeouts drop records with explicit warnings rather than altering live turn
/// or receipt truth.
struct AcpLifecycleRecorder {
    tx: Mutex<Option<tokio::sync::mpsc::Sender<nexus_harness_core::HarnessHookRecord>>>,
    harness: String,
    runtime_id: String,
    instance_id: String,
    sequence: std::sync::atomic::AtomicU64,
    log_dispatch: tracing::Dispatch,
}

impl AcpLifecycleRecorder {
    fn spawn(
        port: Arc<dyn nexus_harness_core::HookRecordPort>,
        harness: String,
        runtime_id: String,
        append_timeout: Duration,
        log_dispatch: tracing::Dispatch,
    ) -> (Arc<Self>, tokio::task::JoinHandle<()>) {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<nexus_harness_core::HarnessHookRecord>(
            LIFECYCLE_RECORD_CHANNEL_CAPACITY,
        );
        let worker_log_dispatch = log_dispatch.clone();
        let worker = tokio::spawn(async move {
            while let Some(record) = rx.recv().await {
                let occurrence_id = record.occurrence_id.clone();
                let event = record.event.clone();
                let session_id = record.session_id.clone();
                match tokio::time::timeout(append_timeout, port.append_record(record)).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::dispatcher::with_default(&worker_log_dispatch, || {
                            warn!(
                                target: "nexus_agent::acp_hooks",
                                occurrence_id = %occurrence_id,
                                event = %event,
                                session_id = %session_id,
                                %error,
                                "failed to persist ACP lifecycle hook record"
                            );
                        });
                    }
                    Err(_) => {
                        tracing::dispatcher::with_default(&worker_log_dispatch, || {
                            warn!(
                                target: "nexus_agent::acp_hooks",
                                occurrence_id = %occurrence_id,
                                event = %event,
                                session_id = %session_id,
                                timeout_ms = append_timeout.as_millis() as u64,
                                "timed out persisting ACP lifecycle hook record"
                            );
                        });
                    }
                }
            }
        });
        let recorder = Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            harness,
            runtime_id,
            instance_id: nexus_common::new_binding_id(),
            sequence: std::sync::atomic::AtomicU64::new(0),
            log_dispatch,
        });
        (recorder, worker)
    }

    fn close(&self) {
        let _ = self.tx.lock().unwrap().take();
    }

    fn record(&self, session_id: &str, event: &str, payload: serde_json::Value) {
        let Some(tx) = self.tx.lock().unwrap().clone() else {
            return;
        };
        let seq = self
            .sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let occurrence_id = format!(
            "acp:{}:{}:{}:{}",
            self.runtime_id, self.instance_id, event, seq
        );
        let record = nexus_harness_core::HarnessHookRecord {
            schema_version: nexus_harness_core::HOOK_CONTRACT_SCHEMA_VERSION,
            occurrence_id: occurrence_id.clone(),
            harness: self.harness.clone(),
            mode: nexus_harness_core::HarnessMode::HeadlessAcp,
            kind: nexus_harness_core::HookKind::Listener,
            event: event.to_string(),
            session_id: session_id.to_string(),
            runtime_id: self.runtime_id.clone(),
            recorded_at_ms: permission_now_ms(),
            acp_mapping: nexus_harness_core::AcpMapping::SessionUpdate,
            payload,
        };
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) = tx.try_send(record) {
            tracing::dispatcher::with_default(&self.log_dispatch, || {
                warn!(
                    target: "nexus_agent::acp_hooks",
                    occurrence_id = %occurrence_id,
                    event,
                    session_id,
                    "dropped ACP lifecycle hook record because recorder queue is full"
                );
            });
        }
    }

    fn record_session_update(&self, session_id: &str, update: &SessionUpdate) {
        if let Some((event, payload)) = acp_session_update_hook_metadata(session_id, update) {
            self.record(session_id, event, payload);
        }
    }
}

fn bounded_lifecycle_token(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(
        trimmed
            .chars()
            .take(MAX_LIFECYCLE_IDENTIFIER_CHARS)
            .collect(),
    )
}

fn tool_kind_token(kind: ToolKind) -> &'static str {
    match kind {
        ToolKind::Read => "read",
        ToolKind::Edit => "edit",
        ToolKind::Delete => "delete",
        ToolKind::Move => "move",
        ToolKind::Search => "search",
        ToolKind::Execute => "execute",
        ToolKind::Think => "think",
        ToolKind::Fetch => "fetch",
        ToolKind::SwitchMode => "switch_mode",
        ToolKind::Other => "other",
        _ => "other",
    }
}

fn tool_status_token(status: ToolCallStatus) -> &'static str {
    match status {
        ToolCallStatus::Pending => "pending",
        ToolCallStatus::InProgress => "in_progress",
        ToolCallStatus::Completed => "completed",
        ToolCallStatus::Failed => "failed",
        _ => "other",
    }
}

fn stop_reason_token(reason: StopReason) -> &'static str {
    match reason {
        StopReason::EndTurn => "end_turn",
        StopReason::MaxTokens => "max_tokens",
        StopReason::MaxTurnRequests => "max_turn_requests",
        StopReason::Refusal => "refusal",
        StopReason::Cancelled => "cancelled",
        _ => "other",
    }
}

/// Map one standard ACP v1 `session/update` notification into a strictly body-free coarse
/// lifecycle `(event, payload)` pair, or `None` for streaming text/thinking/user-echo chunks
/// and status-less tool output updates.
fn acp_session_update_hook_metadata(
    session_id: &str,
    update: &SessionUpdate,
) -> Option<(&'static str, serde_json::Value)> {
    let mut payload = serde_json::Map::new();
    if let Some(root) = bounded_lifecycle_token(session_id) {
        payload.insert("nativeSessionId".into(), serde_json::Value::String(root));
    }
    match update {
        // Streaming token deltas and user echoes are deliberately excluded to prevent per-token
        // database flooding and guarantee zero prompt/reply/reasoning body leakage.
        SessionUpdate::AgentMessageChunk(_)
        | SessionUpdate::AgentThoughtChunk(_)
        | SessionUpdate::UserMessageChunk(_) => None,
        SessionUpdate::ToolCall(tc) => {
            payload.insert("updateKind".into(), serde_json::json!("tool_call"));
            if let Some(id) = bounded_lifecycle_token(tc.tool_call_id.0.as_ref()) {
                payload.insert("toolCallId".into(), serde_json::Value::String(id));
            }
            payload.insert(
                "toolKind".into(),
                serde_json::json!(tool_kind_token(tc.kind)),
            );
            payload.insert(
                "status".into(),
                serde_json::json!(tool_status_token(tc.status)),
            );
            Some((
                "session/update.tool_call",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::ToolCallUpdate(tcu) => {
            // Only emit coarse status transitions; skip content-only streaming tool chunks.
            let status = tcu.fields.status?;
            payload.insert("updateKind".into(), serde_json::json!("tool_call_update"));
            if let Some(id) = bounded_lifecycle_token(tcu.tool_call_id.0.as_ref()) {
                payload.insert("toolCallId".into(), serde_json::Value::String(id));
            }
            payload.insert(
                "status".into(),
                serde_json::json!(tool_status_token(status)),
            );
            if let Some(kind) = tcu.fields.kind {
                payload.insert("toolKind".into(), serde_json::json!(tool_kind_token(kind)));
            }
            Some((
                "session/update.tool_call_status",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::Plan(plan) => {
            payload.insert("updateKind".into(), serde_json::json!("plan"));
            payload.insert("entryCount".into(), serde_json::json!(plan.entries.len()));
            Some(("session/update.plan", serde_json::Value::Object(payload)))
        }
        SessionUpdate::CurrentModeUpdate(mode_update) => {
            payload.insert(
                "updateKind".into(),
                serde_json::json!("current_mode_update"),
            );
            if let Some(mode_id) = bounded_lifecycle_token(mode_update.current_mode_id.0.as_ref()) {
                payload.insert("modeId".into(), serde_json::Value::String(mode_id));
            }
            Some((
                "session/update.mode_changed",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::ConfigOptionUpdate(cfg_update) => {
            payload.insert(
                "updateKind".into(),
                serde_json::json!("config_option_update"),
            );
            payload.insert(
                "optionCount".into(),
                serde_json::json!(cfg_update.config_options.len()),
            );
            Some((
                "session/update.config_changed",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::AvailableCommandsUpdate(cmd_update) => {
            payload.insert(
                "updateKind".into(),
                serde_json::json!("available_commands_update"),
            );
            payload.insert(
                "commandCount".into(),
                serde_json::json!(cmd_update.available_commands.len()),
            );
            Some((
                "session/update.available_commands",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::SessionInfoUpdate(_) => {
            payload.insert(
                "updateKind".into(),
                serde_json::json!("session_info_update"),
            );
            Some((
                "session/update.session_info",
                serde_json::Value::Object(payload),
            ))
        }
        SessionUpdate::UsageUpdate(usage) => {
            payload.insert("updateKind".into(), serde_json::json!("usage_update"));
            payload.insert("used".into(), serde_json::json!(usage.used));
            payload.insert("size".into(), serde_json::json!(usage.size));
            Some(("session/update.usage", serde_json::Value::Object(payload)))
        }
        _ => None,
    }
}

const MAX_PERMISSION_RAW_INPUT_BYTES: usize = 8 * 1024;

fn bound_permission_raw_input(raw_input: Option<serde_json::Value>) -> Option<serde_json::Value> {
    let value = raw_input?;
    if serde_json::to_vec(&value).is_ok_and(|bytes| bytes.len() <= MAX_PERMISSION_RAW_INPUT_BYTES) {
        return Some(value);
    }
    match value {
        serde_json::Value::Object(map) => {
            let mut summary = serde_json::Map::new();
            summary.insert("truncated".to_string(), serde_json::Value::Bool(true));
            for (k, v) in map {
                if k == "truncated" || k.len() > 128 {
                    continue;
                }
                if let serde_json::Value::String(s) = v {
                    if s.len() <= 256 {
                        summary.insert(k, serde_json::Value::String(s));
                    }
                }
            }
            let bounded = serde_json::Value::Object(summary);
            serde_json::to_vec(&bounded)
                .ok()
                .filter(|bytes| bytes.len() <= MAX_PERMISSION_RAW_INPUT_BYTES)
                .map(|_| bounded)
        }
        _ => None,
    }
}

struct RetireOfferOnDrop {
    port: Arc<dyn nexus_harness_core::HookDecisionPort>,
    request_id: String,
    armed: bool,
}

impl RetireOfferOnDrop {
    fn new(port: Arc<dyn nexus_harness_core::HookDecisionPort>, request_id: String) -> Self {
        Self {
            port,
            request_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn retire_now(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = self.port.retire_offer(&self.request_id);
        }
    }
}

impl Drop for RetireOfferOnDrop {
    fn drop(&mut self) {
        self.retire_now();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_connection(
    stdin: tokio::process::ChildStdin,
    stdout: tokio::process::ChildStdout,
    child_arc: Arc<Mutex<Option<tokio::process::Child>>>,
    child_exit_confirmed: Arc<std::sync::atomic::AtomicBool>,
    updates: Arc<TurnActivity>,
    evidence: Arc<Mutex<PromptEvidence>>,
    connection_owner: String,
    effective_runtime_id: String,
    has_hook_context_authority: bool,
    model_metadata: Arc<Mutex<ModelMetadataCollector>>,
    native_state: Arc<Mutex<super::session_config::NativeSessionState>>,
    queue_backed: bool,
    harness_name: String,
    init_tx: oneshot::Sender<Result<(), NexusError>>,
    ready_tx: oneshot::Sender<ConnectionTo<Agent>>,
    shutdown_rx: oneshot::Receiver<()>,
    closed_tx: oneshot::Sender<()>,
    kill_signal_rx: oneshot::Receiver<oneshot::Sender<()>>,
    protocol: Arc<super::session_protocol::Bridge>,
    permission_port: Option<Arc<dyn nexus_harness_core::HookDecisionPort>>,
    hook_record_port: Option<Arc<dyn nexus_harness_core::HookRecordPort>>,
    permission_deadline: Option<Duration>,
    lifecycle_recorder: Option<Arc<AcpLifecycleRecorder>>,
    lifecycle_worker: Option<tokio::task::JoinHandle<()>>,
    lifecycle_record_timeout: Duration,
) {
    let _metadata_connection =
        MetadataConnectionGuard(model_metadata.clone(), connection_owner.clone());
    // Capture the ambient tracing dispatcher before `connect` is wrapped in `NoSubscriber`
    // (which silences raw ACP SDK wire traces) so explicit audit logs inside `on_receive_request`
    // still reach the daemon's real subscriber.
    let log_dispatch = tracing::dispatcher::get_default(|d| d.clone());
    let (transport, peer) = agent_client_protocol::Channel::duplex();
    let bridge = protocol.clone().run(stdin, stdout, peer);

    let mut init_tx = Some(init_tx);
    let mut ready_tx = Some(ready_tx);
    let mut shutdown_rx = Some(shutdown_rx);
    let (perm_cancel_tx, perm_cancel_rx) = tokio::sync::watch::channel(false);
    let perm_tasks: Arc<Mutex<tokio::task::JoinSet<()>>> =
        Arc::new(Mutex::new(tokio::task::JoinSet::new()));

    let connect = Client
        .builder()
        .name("nexus-agent")
        .on_receive_dispatch(
            {
                let evidence = evidence.clone();
                let connection_owner = connection_owner.clone();
                let model_metadata = model_metadata.clone();
                let native_state = native_state.clone();
                let protocol = protocol.clone();
                let log_dispatch = log_dispatch.clone();
                async move |dispatch: Dispatch, _cx: ConnectionTo<Agent>| {
                    // Observe valid raw native data before definitive transport
                    // claims, including stable updates unknown to the older SDK.
                    model_metadata.lock().unwrap().dispatch(&connection_owner, &dispatch);
                    if let Dispatch::Response(Ok(value), router) = &dispatch {
                        native_state.lock().unwrap().response(&connection_owner, &serde_json::to_value(router.id()).unwrap(), value);
                    }
                    let dispatch = match protocol.dispatch(dispatch) {
                        Ok(Handled::Yes) => return Ok(Handled::Yes),
                        Ok(Handled::No { message, .. }) => message,
                        Err(_) => return Ok(Handled::Yes),
                    };
                    let mut facts = evidence.lock().unwrap();
                    if facts.connection == connection_owner {
                        if let Dispatch::Response(result, router) = &dispatch {
                            if router.method() == "session/prompt" {
                                let request_id = router.id();
                                let matches_active_stop = facts.native_stop.as_ref().is_some_and(
                                    |stop| {
                                        stop.connection == facts.connection
                                            && stop.owner == facts.owner
                                            && stop.request == request_id
                                    },
                                );
                                let (resolved, completed, cancelled) = match result {
                                    Ok(value) => serde_json::from_value::<PromptResponse>(
                                        value.clone(),
                                    )
                                    .map_or((true, false, false), |response| {
                                        let cancelled = response.stop_reason
                                            == agent_client_protocol::schema::v1::StopReason::Cancelled;
                                        let queue_only_ack = !cancelled
                                            && queue_backed
                                            && response.usage.is_none()
                                            && facts.queue_ack;
                                        // Cancelled is a canonical terminal for this exact request,
                                        // even though strict delivery must still reject its outcome.
                                        // Sending cancel alone never reaches this response boundary.
                                        (!queue_only_ack, !queue_only_ack, cancelled)
                                    }),
                                    Err(err) => {
                                        let code: i32 = err.code.into();
                                        let lower_msg = err.message.to_ascii_lowercase();
                                        let explicit_cancel_error = matches_active_stop
                                            && (code == -32800
                                                || lower_msg.contains("cancel")
                                                || lower_msg.contains("abort")
                                                || lower_msg.contains("interrupt"));
                                        if explicit_cancel_error {
                                            // Explicit JSON-RPC cancellation error to the exact
                                            // stopped prompt (e.g. -32800 Request cancelled) is a
                                            // canonical terminal cancellation for that turn.
                                            (true, true, true)
                                        } else {
                                            (true, false, false)
                                        }
                                    }
                                };
                                let matched_cancelled = cancelled
                                    && facts.state != TurnState::Unavailable
                                    && facts.current_request.as_ref() == Some(&request_id);
                                facts.response(&router.id(), resolved, completed);
                                if matched_cancelled {
                                    let request_id_hash = nexus_common::input_receipt::sha256_hex_parts(&[
                                        "acp-session-prompt", &request_id.to_string(),
                                    ]);
                                    // SDK wire tracing is muted; emit only these non-secret facts
                                    // through the captured daemon subscriber, never the raw response.
                                    tracing::dispatcher::with_default(&log_dispatch, || info!(
                                        phase = "stop.acp_native_cancelled",
                                        at_ms = nexus_common::now(),
                                        observation_owner = %facts.owner,
                                        observation_revision = facts.revision,
                                        %request_id_hash,
                                        verified_idle = facts.state == TurnState::VerifiedIdle,
                                        older_unresolved = facts.older_unresolved,
                                        "Matched native ACP cancelled response"
                                    ));
                                }
                            }
                        }
                    }
                    // Observation must not claim, rewrite or settle the SDK response.
                    Ok(Handled::No { message: dispatch, retry: false })
                }
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
        .on_receive_notification(
            {
                let protocol = protocol.clone();
                let updates = Arc::clone(&updates);
                let evidence = evidence.clone();
                let connection_owner = connection_owner.clone();
                let lifecycle_recorder = lifecycle_recorder.clone();
                async move |notification: SessionNotification, _cx: ConnectionTo<Agent>| {
                    if !protocol.allows_primary_projection(&notification.session_id.to_string()) { return Ok(()); }
                    {
                        let mut facts = evidence.lock().unwrap();
                        facts.observe_session_update(&connection_owner, &notification.update);
                    }
                    if queue_backed {
                        if let SessionUpdate::AgentMessageChunk(chunk) = &notification.update {
                            if let ContentBlock::Text(text) = &chunk.content {
                                if is_private_queue_ack_text(&text.text) {
                                    let mut facts = evidence.lock().unwrap();
                                    if facts.connection == connection_owner && facts.state != TurnState::Unavailable && facts.current_request.is_some() && !facts.queue_ack {
                                        facts.queue_ack = true;
                                        facts.revision += 1;
                                    }
                                }
                            }
                        }
                    }
                    // T-341: non-blocking body-free coarse lifecycle recording before live relay.
                    // Never awaits on HookRecordPort inside the ACP incoming dispatch loop.
                    if let Some(recorder) = lifecycle_recorder.as_ref() {
                        recorder.record_session_update(
                            notification.session_id.0.as_ref(),
                            &notification.update,
                        );
                    }
                    // Full-stream pass-through: translate EVERY `session/update`
                    // and buffer every renderable one — text, thinking, tool calls, plans, the
                    // harness's available commands — no AgentMessageChunk-only drop. A
                    // non-renderable book-keeping update (mode/config/session-info/usage, or a
                    // user-echo) is not buffered, but `ingest` still bumps stream activity for it:
                    // a trailing `usage_update` after the reply means the bridge is alive, so it
                    // resets the quiescence window — otherwise we could declare turn-end mid-stream.
                    // Turn-end proper is the `session/prompt` response's StopReason (or, for bridges
                    // that never send it, quiescence once content has streamed).
                    updates.ingest_for_connection(Some(&connection_owner), &notification.update);
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            {
                let protocol = protocol.clone();
                let harness_name = harness_name.clone();
                let connection_owner = connection_owner.clone();
                let effective_runtime_id = effective_runtime_id.clone();
                let log_dispatch = log_dispatch.clone();
                let permission_port = permission_port.clone();
                let hook_record_port = hook_record_port.clone();
                let perm_cancel_rx = perm_cancel_rx.clone();
                let perm_tasks = perm_tasks.clone();
                // Forward standard ACP v1 `session/request_permission` through the enrolled
                // `HookDecisionPort` (T-118 / T-341 / T-663) when configured; otherwise fail
                // closed to Cancelled.
                async move |request: RequestPermissionRequest, responder, _cx| {
                    if let Some(port) = permission_port.clone() {
                        let protocol = protocol.clone();
                        let harness_name = harness_name.clone();
                        let connection_owner = connection_owner.clone();
                        let effective_runtime_id = effective_runtime_id.clone();
                        let log_dispatch = log_dispatch.clone();
                        let hook_record_port = hook_record_port.clone();
                        let mut perm_cancel_rx = perm_cancel_rx.clone();
                        let raw_rpc_id = responder.id().to_string();
                        let (request_id, session_id, runtime_id) = if has_hook_context_authority {
                            (
                                format!(
                                    "acp:{effective_runtime_id}:{connection_owner}:{raw_rpc_id}"
                                ),
                                effective_runtime_id.clone(),
                                effective_runtime_id.clone(),
                            )
                        } else {
                            (
                                raw_rpc_id,
                                request.session_id.0.to_string(),
                                connection_owner.clone(),
                            )
                        };
                        let options_spec: Vec<nexus_harness_core::PermissionOptionSpec> = request
                            .options
                            .iter()
                            .map(|opt| nexus_harness_core::PermissionOptionSpec {
                                option_id: opt.option_id.0.to_string(),
                                name: opt.name.clone(),
                                kind: match opt.kind {
                                    PermissionOptionKind::AllowOnce => {
                                        nexus_harness_core::PermissionOptionKindSpec::AllowOnce
                                    }
                                    PermissionOptionKind::AllowAlways => {
                                        nexus_harness_core::PermissionOptionKindSpec::AllowAlways
                                    }
                                    PermissionOptionKind::RejectOnce => {
                                        nexus_harness_core::PermissionOptionKindSpec::RejectOnce
                                    }
                                    PermissionOptionKind::RejectAlways => {
                                        nexus_harness_core::PermissionOptionKindSpec::RejectAlways
                                    }
                                    _ => nexus_harness_core::PermissionOptionKindSpec::Other,
                                },
                            })
                            .collect();
                        let perm_req = nexus_harness_core::PermissionRequestRecord {
                            request_id: request_id.clone(),
                            session_id,
                            runtime_id,
                            harness: harness_name.clone(),
                            mode: nexus_harness_core::HarnessMode::HeadlessAcp,
                            tool_call_id: request.tool_call.tool_call_id.0.to_string(),
                            tool_title: request.tool_call.fields.title.clone(),
                            options: options_spec,
                            deadline_ms: permission_deadline
                                .map(|d| d.as_millis().min(u64::MAX as u128) as u64),
                            raw_input: bound_permission_raw_input(
                                request.tool_call.fields.raw_input.clone(),
                            ),
                        };
                        let settled_record_timeout = permission_deadline.map_or(
                            PERMISSION_SETTLED_RECORD_MAX_TIMEOUT,
                            |d| d.min(PERMISSION_SETTLED_RECORD_MAX_TIMEOUT),
                        );
                        // Spawn under `perm_tasks` supervision so waiting for record IO or an
                        // operator/policy answer never deadlocks incoming notifications while
                        // still cancelling and joining cleanly on connection close/kill.
                        let mut tasks = perm_tasks.lock().unwrap();
                        while tasks.try_join_next().is_some() {}
                        tasks.spawn(async move {
                            let one_shot =
                                nexus_harness_core::OneShotPermissionResponder::new(perm_req.clone());
                            let request_deadline =
                                permission_deadline.map(|d| tokio::time::Instant::now() + d);
                            let observed_at = permission_now_ms();
                            let mut record_failed = false;
                            if let Some(rec_port) = hook_record_port.as_ref() {
                                let mut observed_payload = serde_json::json!({
                                    "requestId": perm_req.request_id,
                                    "toolCallId": perm_req.tool_call_id,
                                    "optionCount": perm_req.options.len(),
                                });
                                if let Some(ms) = perm_req.deadline_ms {
                                    observed_payload["deadlineMs"] = serde_json::json!(ms);
                                }
                                let observed_record = nexus_harness_core::HarnessHookRecord {
                                    schema_version: nexus_harness_core::HOOK_CONTRACT_SCHEMA_VERSION,
                                    occurrence_id: format!(
                                        "acp:{}:{}:observed",
                                        perm_req.runtime_id, perm_req.request_id
                                    ),
                                    harness: perm_req.harness.clone(),
                                    mode: nexus_harness_core::HarnessMode::HeadlessAcp,
                                    kind: nexus_harness_core::HookKind::Request,
                                    event: "session/request_permission".to_string(),
                                    session_id: perm_req.session_id.clone(),
                                    runtime_id: perm_req.runtime_id.clone(),
                                    recorded_at_ms: observed_at,
                                    acp_mapping: nexus_harness_core::AcpMapping::SessionRequestPermission,
                                    payload: observed_payload,
                                };
                                tokio::select! {
                                    biased;
                                    _ = wait_for_permission_cancel(&mut perm_cancel_rx) => {
                                        if one_shot.retire_before_write() {
                                            let retired = nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                                reason: nexus_harness_core::DecisionCancelReason::Disconnected,
                                                answered_by: "system:disconnected".to_string(),
                                            };
                                            record_settled_permission_audit(
                                                &one_shot,
                                                &retired,
                                                &perm_req,
                                                hook_record_port.as_ref(),
                                                &log_dispatch,
                                                settled_record_timeout,
                                            )
                                            .await;
                                        }
                                        return;
                                    }
                                    res = async {
                                        match request_deadline {
                                            Some(dl) => {
                                                tokio::time::timeout_at(
                                                    dl,
                                                    rec_port.append_record(observed_record),
                                                )
                                                .await
                                            }
                                            None => Ok(rec_port.append_record(observed_record).await),
                                        }
                                    } => {
                                        if !matches!(res, Ok(Ok(_))) {
                                            record_failed = true;
                                        }
                                    }
                                }
                            }

                            if *perm_cancel_rx.borrow() {
                                if one_shot.retire_before_write() {
                                    let retired = nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                        reason: nexus_harness_core::DecisionCancelReason::Disconnected,
                                        answered_by: "system:disconnected".to_string(),
                                    };
                                    record_settled_permission_audit(
                                        &one_shot,
                                        &retired,
                                        &perm_req,
                                        hook_record_port.as_ref(),
                                        &log_dispatch,
                                        settled_record_timeout,
                                    )
                                    .await;
                                }
                                return;
                            }

                            let candidate_outcome = if record_failed {
                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                    reason: nexus_harness_core::DecisionCancelReason::RecordWriteFailed,
                                    answered_by: "system:record_write_failed".to_string(),
                                }
                            } else if perm_req.options.is_empty() {
                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                    reason: nexus_harness_core::DecisionCancelReason::InvalidOption,
                                    answered_by: "system:empty_options".to_string(),
                                }
                            } else if request_deadline
                                .is_some_and(|dl| tokio::time::Instant::now() >= dl)
                            {
                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                    reason: nexus_harness_core::DecisionCancelReason::Timeout,
                                    answered_by: "system:timeout".to_string(),
                                }
                            } else {
                                let _ = one_shot.claim();
                                let mut retire_guard = RetireOfferOnDrop::new(
                                    port.clone(),
                                    perm_req.request_id.clone(),
                                );
                                tokio::select! {
                                    biased;
                                    _ = wait_for_permission_cancel(&mut perm_cancel_rx) => {
                                        retire_guard.retire_now();
                                        if one_shot.retire_before_write() {
                                            let retired = nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                                reason: nexus_harness_core::DecisionCancelReason::Disconnected,
                                                answered_by: "system:disconnected".to_string(),
                                            };
                                            record_settled_permission_audit(
                                                &one_shot,
                                                &retired,
                                                &perm_req,
                                                hook_record_port.as_ref(),
                                                &log_dispatch,
                                                settled_record_timeout,
                                            )
                                            .await;
                                        }
                                        return;
                                    }
                                    res = async {
                                        match request_deadline {
                                            Some(dl) => {
                                                tokio::time::timeout_at(
                                                    dl,
                                                    port.request_permission(perm_req.clone()),
                                                )
                                                .await
                                            }
                                            None => Ok(port.request_permission(perm_req.clone()).await),
                                        }
                                    } => {
                                        match res {
                                            Ok(Ok(outcome)) => {
                                                retire_guard.disarm();
                                                outcome
                                            }
                                            Ok(Err(nexus_harness_core::HookPortError::DecisionTimeout {
                                                ..
                                            }))
                                            | Err(_) => {
                                                retire_guard.retire_now();
                                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                                    reason: nexus_harness_core::DecisionCancelReason::Timeout,
                                                    answered_by: "system:timeout".to_string(),
                                                }
                                            }
                                            Ok(Err(_)) => {
                                                retire_guard.retire_now();
                                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                                    reason: nexus_harness_core::DecisionCancelReason::Disconnected,
                                                    answered_by: "system:error".to_string(),
                                                }
                                            }
                                        }
                                    }
                                }
                            };

                            if *perm_cancel_rx.borrow() {
                                if one_shot.retire_before_write() {
                                    let retired = nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                        reason: nexus_harness_core::DecisionCancelReason::Disconnected,
                                        answered_by: "system:disconnected".to_string(),
                                    };
                                    record_settled_permission_audit(
                                        &one_shot,
                                        &retired,
                                        &perm_req,
                                        hook_record_port.as_ref(),
                                        &log_dispatch,
                                        settled_record_timeout,
                                    )
                                    .await;
                                }
                                return;
                            }

                            let final_outcome = match one_shot.authorize_single_write(&candidate_outcome) {
                                Ok(()) => candidate_outcome,
                                Err(nexus_harness_core::HookPortError::InvalidOption { .. }) => {
                                    let cancel = nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                        reason: nexus_harness_core::DecisionCancelReason::InvalidOption,
                                        answered_by: "system:invalid_option".to_string(),
                                    };
                                    if one_shot.authorize_single_write(&cancel).is_err() {
                                        return;
                                    }
                                    cancel
                                }
                                Err(_) => return,
                            };

                            let acp_outcome = match &final_outcome {
                                nexus_harness_core::PermissionDecisionOutcome::Selected {
                                    option_id,
                                    ..
                                } => match request
                                    .options
                                    .iter()
                                    .find(|opt| opt.option_id.0.as_ref() == option_id.as_str())
                                {
                                    Some(opt) => RequestPermissionOutcome::Selected(
                                        SelectedPermissionOutcome::new(opt.option_id.clone()),
                                    ),
                                    None => RequestPermissionOutcome::Cancelled,
                                },
                                nexus_harness_core::PermissionDecisionOutcome::Cancelled {
                                    ..
                                } => RequestPermissionOutcome::Cancelled,
                            };

                            match protocol.send_legacy_response_with_ack(
                                responder,
                                Ok(RequestPermissionResponse::new(acp_outcome)),
                            ) {
                                Err(_) => {
                                    // Pre-write admission refusal: zero bytes were written or queued.
                                    let _ = one_shot.retire_pre_write_refusal();
                                    protocol.native_failure(
                                        "native ACP permission reply admission refused",
                                    );
                                }
                                Ok(ack_rx) => {
                                    match tokio::time::timeout(PERMISSION_WRITE_ACK_TIMEOUT, ack_rx)
                                        .await
                                    {
                                        Ok(Ok(
                                            super::session_protocol::LegacyWriteOutcome::WrittenAndFlushed,
                                        )) => {
                                            one_shot.confirm_local_write();
                                        }
                                        Ok(Ok(
                                            super::session_protocol::LegacyWriteOutcome::ClosedBeforeWrite(_),
                                        )) => {
                                            let _ = one_shot.retire_pre_write_refusal();
                                        }
                                        Ok(Ok(
                                            super::session_protocol::LegacyWriteOutcome::WriteFailedOrUncertain(_),
                                        ))
                                        | Ok(Err(_))
                                        | Err(_) => {
                                            one_shot.mark_delivery_unknown();
                                        }
                                    }
                                }
                            }

                            record_settled_permission_audit(
                                &one_shot,
                                &final_outcome,
                                &perm_req,
                                hook_record_port.as_ref(),
                                &log_dispatch,
                                settled_record_timeout,
                            )
                            .await;
                        });
                        return Ok(());
                    }

                    // Zero silent unattended auto-answer (T-118 / T-341): when no HookDecisionPort
                    // is attached, ALWAYS fail closed to Cancelled. Never auto-select options[0],
                    // AllowOnce, or AllowAlways.
                    let is_agent_question = request.tool_call.tool_call_id.0.starts_with("interaction_");
                    let request_kind = if is_agent_question {
                        "agent_question"
                    } else {
                        "permission"
                    };
                    let trace_id = nexus_common::new_trace_id();
                    tracing::dispatcher::with_default(&log_dispatch, || {
                        warn!(
                            target: nexus_common::log::ACP_PERMISSION_AUDIT_TARGET,
                            trace_id = %trace_id,
                            request_kind,
                            harness = %harness_name,
                            session = %request.session_id.0,
                            tool = %request.tool_call.tool_call_id.0,
                            option = "cancelled",
                            option_kind = "cancelled",
                            reason = "no_permission_port",
                            "cancelled unattached ACP permission request (zero silent auto-answer)"
                        );
                    });
                    if protocol
                        .send_legacy_response(
                            responder,
                            Ok(RequestPermissionResponse::new(
                                RequestPermissionOutcome::Cancelled,
                            )),
                        )
                        .is_err()
                    {
                        protocol.native_failure("native ACP permission reply admission refused");
                    }
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let protocol = protocol.clone();
                let harness_name = harness_name.clone();
                let connection_owner = connection_owner.clone();
                let effective_runtime_id = effective_runtime_id.clone();
                let permission_port = permission_port.clone();
                let perm_cancel_rx = perm_cancel_rx.clone();
                let perm_tasks = perm_tasks.clone();
                // Forward standard ACP v1 `elicitation/create` through the enrolled
                // `HookDecisionPort`; fail closed to `cancel` when unattached or on error.
                async move |request: agent_client_protocol::UntypedMessage, responder, _cx| {
                    if request.method != "elicitation/create" {
                        return Err(agent_client_protocol::Error::method_not_found());
                    }
                    let Some(port) = permission_port.clone() else {
                        let _ = protocol.send_legacy_response(
                            responder,
                            Ok(serde_json::json!({ "action": "cancel" })),
                        );
                        return Ok(());
                    };
                    let protocol = protocol.clone();
                    let harness_name = harness_name.clone();
                    let connection_owner = connection_owner.clone();
                    let effective_runtime_id = effective_runtime_id.clone();
                    let mut perm_cancel_rx = perm_cancel_rx.clone();
                    let raw_rpc_id = responder.id().to_string();
                    let (request_id, session_id, runtime_id) = if has_hook_context_authority {
                        (
                            format!("acp-elicit:{effective_runtime_id}:{connection_owner}:{raw_rpc_id}"),
                            effective_runtime_id.clone(),
                            effective_runtime_id.clone(),
                        )
                    } else {
                        let sid = request
                            .params
                            .get("sessionId")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(&connection_owner)
                            .to_string();
                        (format!("acp-elicit:{raw_rpc_id}"), sid, connection_owner.clone())
                    };
                    let hook_record = nexus_harness_core::HarnessHookRecord {
                        schema_version: nexus_harness_core::HOOK_CONTRACT_SCHEMA_VERSION,
                        occurrence_id: format!("elicit:{request_id}"),
                        harness: harness_name.clone(),
                        mode: nexus_harness_core::HarnessMode::HeadlessAcp,
                        session_id: session_id.clone(),
                        runtime_id: runtime_id.clone(),
                        kind: nexus_harness_core::HookKind::Request,
                        event: "elicitation/create".to_string(),
                        acp_mapping: nexus_harness_core::AcpMapping::ElicitationCreate,
                        recorded_at_ms: permission_now_ms(),
                        payload: serde_json::json!({
                            "requestId": request_id,
                            "mode": request.params.get("mode").and_then(serde_json::Value::as_str).unwrap_or("form"),
                        }),
                    };
                    let permission_record = nexus_harness_core::PermissionRequestRecord {
                        request_id: request_id.clone(),
                        session_id,
                        runtime_id,
                        harness: harness_name,
                        mode: nexus_harness_core::HarnessMode::HeadlessAcp,
                        tool_call_id: format!("elicitation_{request_id}"),
                        tool_title: request
                            .params
                            .get("message")
                            .and_then(serde_json::Value::as_str)
                            .map(|s| s.chars().take(120).collect()),
                        options: Vec::new(),
                        deadline_ms: permission_deadline
                            .map(|d| d.as_millis().min(u64::MAX as u128) as u64),
                        raw_input: None,
                    };
                    let elicit_req = nexus_harness_core::ElicitationRequestRecord {
                        hook_record,
                        permission_record,
                        acp_params: request.params,
                        agent_id: String::new(),
                    };
                    let mut tasks = perm_tasks.lock().unwrap();
                    while tasks.try_join_next().is_some() {}
                    tasks.spawn(async move {
                        let outcome = tokio::select! {
                            res = port.request_elicitation(elicit_req) => res,
                            _ = perm_cancel_rx.changed() => {
                                let _ = port.retire_offer(&request_id);
                                Err(nexus_harness_core::HookPortError::DecisionUnavailable(
                                    "connection closed while awaiting elicitation".into(),
                                ))
                            }
                        };
                        let response_val = match outcome {
                            Ok(nexus_harness_core::ElicitationDecisionOutcome::Answered {
                                action,
                                content,
                                ..
                            }) => {
                                let mut obj = serde_json::json!({ "action": action });
                                if let Some(c) = content {
                                    obj["content"] = c;
                                }
                                obj
                            }
                            Ok(nexus_harness_core::ElicitationDecisionOutcome::Cancelled { .. })
                            | Err(_) => serde_json::json!({ "action": "cancel" }),
                        };
                        if protocol
                            .send_legacy_response(responder, Ok(response_val))
                            .is_err()
                        {
                            protocol.native_failure("native ACP elicitation reply admission refused");
                        }
                    });
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, {
            let native_state = native_state.clone();
            let connection_owner = connection_owner.clone();
            let protocol = protocol.clone();
            async move |connection: ConnectionTo<Agent>| {
            // Step 1 — initialize handshake (the canonical place to call block_task).
            let init = match protocol.send_legacy_request(&connection, InitializeRequest::new(ProtocolVersion::LATEST)) {
                Ok(sent) => sent.block_task().await,
                Err(error) => Err(error),
            };

            let Some(tx) = init_tx.take() else {
                return Ok(());
            };
            match init {
                Ok(response) => {
                    // Capture BridgeState before the collector guard: the native reader and
                    // disconnect path use BridgeState -> NativeSessionState, including updates
                    // immediately following this initialize result.
                    let initialize = protocol.initialize().or_else(|| Some(serde_json::to_value(response).unwrap()));
                    let mut state = native_state.lock().unwrap();
                    if state.owner == connection_owner {
                        state.initialize = initialize;
                        state.revision += 1;
                    }
                    let _ = tx.send(Ok(()));
                }
                Err(_) => {
                    let _ = tx.send(Err(NexusError::Adapter("ACP initialize failed".into())));
                    return Ok(());
                }
            }

            // Step 2 — publish the connection handle so the engine can issue requests.
            if let Some(tx) = ready_tx.take() {
                if tx.send(connection).is_err() {
                    return Ok(());
                }
            }

            // Step 3 — park until the engine is dropped.
            if let Some(rx) = shutdown_rx.take() {
                let _ = rx.await;
            }
            Ok(())
        }});
    // A future-local dispatcher covers every SDK actor poll, not just creation;
    // Tokio spawned response drains are separately muted at their own polls.
    use tracing::instrument::WithSubscriber;
    let connect = async move {
        tokio::select! { result = connect.with_subscriber(tracing::subscriber::NoSubscriber::default()) => result, _ = bridge => Ok(()) }
    };

    // Take the child out of the Arc for this task's exclusive use (wait + final kill). After this
    // point the engine's Arc-based kill() path will see `None`. The primary kill path is the
    // kill_signal_rx branch below: engine.kill() fires the oneshot; we receive it here and
    // terminate the owned child's process group. The Arc backstop in kill() covers the narrow
    // window before this take() runs (init handshake phase).
    let mut child = child_arc.lock().unwrap().take();
    let child_pgid = child.as_ref().and_then(|c| c.id());

    // Race four outcomes:
    //   1. SDK connection ends normally (shutdown signal from engine drop).
    //   2. The harness process exits on its own (pipe EOFs don't always surface in the SDK loop).
    //   3. engine.kill() fires the kill signal → terminate the owned child's process group.
    //   4. (None arm) Child already killed before this task took it → just drain the SDK conn.
    let mut kill_completion: Option<oneshot::Sender<()>> = None;
    match child {
        Some(ref mut c) => {
            tokio::select! {
                biased;
                completion = kill_signal_rx => {
                    // Auth provenance must retire before the kill acknowledgement can
                    // wake another thread; disconnect is completed below asynchronously.
                    protocol.exclude_initial_authentication();
                    model_metadata.lock().unwrap().close(&connection_owner);
                    evidence.lock().unwrap().disconnected(&connection_owner);
                    // engine.kill() or InitCancelGuard fired. Terminate the whole process group so
                    // wrapper descendants cannot re-parent to init and survive the direct child.
                    terminate_child_process_tree(c, PROCESS_TREE_TERM_GRACE, "kill signal").await;
                    if let Ok(completion) = completion {
                        kill_completion = Some(completion);
                    }
                }
                result = connect => {
                    model_metadata.lock().unwrap().close(&connection_owner);
                    evidence.lock().unwrap().disconnected(&connection_owner);
                    if result.is_err() {
                        debug!("ACP connection closed with error");
                    }
                    terminate_child_process_tree(c, PROCESS_TREE_TERM_GRACE, "connection closed").await;
                }
                status = c.wait() => {
                    model_metadata.lock().unwrap().close(&connection_owner);
                    evidence.lock().unwrap().disconnected(&connection_owner);
                    debug!(?status, "harness process exited; ending ACP connection");
                    #[cfg(unix)]
                    if let Some(pgid) = child_pgid {
                        terminate_lingering_process_group(
                            pgid,
                            BOOT_SWEEP_TERM_GRACE,
                            "child exited",
                        )
                        .await;
                    }
                }
            }
        }
        None => {
            // Child was already killed (engine.kill() fired before this task ran, and the Arc
            // backstop already reaped the process group). Just drive the connection to completion so the
            // SDK actors shut down cleanly. The kill_signal_rx will fire again if kill() is called
            // a second time — ignore it via fuse (drop the receiver so it's a no-op).
            drop(kill_signal_rx);
            if connect.await.is_err() {
                debug!("ACP connection closed with error (no child)");
            }
        }
    }

    if child.as_mut().is_some_and(|child| owned_child_cleanup_confirmed(child, child_pgid)) {
        child_exit_confirmed.store(true, std::sync::atomic::Ordering::Release);
    }

    // Signal that the connection has ended, cancel all supervised permission tasks, and join them
    // before acknowledging kill completion or closing the connection.
    let _ = perm_cancel_tx.send(true);
    evidence.lock().unwrap().disconnected(&connection_owner);
    updates.reset_block_ids();
    native_state.lock().unwrap().close(&connection_owner);
    protocol.disconnect();
    updates.disconnect_connection(&connection_owner);
    let mut join_set = std::mem::take(&mut *perm_tasks.lock().unwrap());
    if !join_set.is_empty() {
        let drain_grace = permission_deadline
            .map_or(Duration::from_secs(2), |d| d.min(Duration::from_secs(2)))
            .max(Duration::from_millis(250));
        if tokio::time::timeout(drain_grace, async {
            while join_set.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            join_set.abort_all();
            while join_set.join_next().await.is_some() {}
        }
    }
    if let Some(recorder) = lifecycle_recorder.as_ref() {
        recorder.close();
    }
    if let Some(mut worker) = lifecycle_worker {
        let drain_grace = lifecycle_record_timeout.min(LIFECYCLE_DRAIN_MAX_GRACE);
        if tokio::time::timeout(drain_grace, &mut worker)
            .await
            .is_err()
        {
            worker.abort();
            let _ = worker.await;
        }
    }
    if let Some(completion) = kill_completion {
        let _ = completion.send(());
    }
    let _ = closed_tx.send(());
}

fn validate_acp_scope_memory_limits(
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<(), NexusError> {
    if let Some(high) = limits.memory_high.as_deref() {
        nexus_common::format_systemd_memory_property(high).map_err(NexusError::Adapter)?;
    }
    if let Some(max) = limits.memory_max.as_deref() {
        nexus_common::format_systemd_memory_property(max).map_err(NexusError::Adapter)?;
    }
    if let Some(tasks_max) = limits.tasks_max {
        nexus_common::format_systemd_tasks_max_property(tasks_max).map_err(NexusError::Adapter)?;
    }
    Ok(())
}

/// Build the `(program, argv)` for spawning an ACP harness subprocess, optionally wrapped in
/// a transient `systemd --user --scope` unit with `MemoryHigh`, `MemoryMax`, and `TasksMax`
/// properties.
#[doc(hidden)]
pub fn build_acp_spawn_command(
    harness_label: &str,
    cmd: &HarnessCommand,
    limits: &nexus_common::ScopeMemoryLimits,
    wrap_scope: bool,
) -> Result<(String, Vec<String>), NexusError> {
    validate_acp_scope_memory_limits(limits)?;
    if wrap_scope && !limits.is_empty() {
        return nexus_common::systemd_scope::build_systemd_user_scope_command_with_limits(
            "acp",
            harness_label,
            &cmd.program,
            &cmd.args,
            false,
            limits,
        )
        .map_err(NexusError::Adapter);
    }
    Ok((cmd.program.clone(), cmd.args.clone()))
}

async fn resolve_acp_spawn_command(
    harness_label: &str,
    cmd: &HarnessCommand,
    limits: &nexus_common::ScopeMemoryLimits,
) -> Result<nexus_harness_core::WindowsCommandLaunch, NexusError> {
    validate_acp_scope_memory_limits(limits)?;
    if !limits.is_empty() {
        if let Some((program, args)) =
            nexus_common::systemd_scope::wrap_in_systemd_user_scope_with_limits_async(
                "acp",
                harness_label,
                &cmd.program,
                &cmd.args,
                false,
                limits,
            )
            .await
            .map_err(NexusError::Adapter)?
        {
            return Ok(nexus_harness_core::WindowsCommandLaunch::Direct { program, args });
        }
    }
    nexus_harness_core::resolve_windows_cmd_launch_spec(
        &cmd.program,
        &cmd.args,
        cmd.cwd.as_deref().map(std::path::Path::new),
        &cmd.env,
        cfg!(windows),
    )
    .map_err(NexusError::Adapter)
}

#[cfg(all(test))]
#[path = "../../tests/unit/adapter_engine.rs"]
mod tests;

#[cfg(all(test))]
#[path = "../../tests/unit/codex_acp_compaction.rs"]
mod codex_acp_compaction_tests;
