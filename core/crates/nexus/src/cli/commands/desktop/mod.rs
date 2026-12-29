//! `nexus desktop` — connect desktop-app agents (OpenCode Desktop, Codex Desktop, Claude Desktop)
//! that Nexus did not launch so they can send, receive, and be woken by Nexus messages (T-1124).
//!
//! Architecture:
//! - Common identity primitive: external sessions register with `harness = "other"` and
//!   `transport = None` (matching `AppState::is_externally_drained_session`) and default
//!   `client_key = "mcp:<name>"` so the inbound wake bridge and the outbound `nexus mcp` tool
//!   server share one exact agent identity, online presence, and durable inbox.
//! - Atomic inject-then-ack: every bridge mode (`stdio` for OpenCode v2.4+ plugin, `codex` for
//!   Codex 0.174+ queue/app-server push, and `watch` fallback for Claude Desktop Code mode)
//!   subscribes with `max = Some(1)` and executes `split_ack` + `ack_subscription_batch` **only
//!   after** the desktop app confirms injection succeeded.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command as TokioCommand;
use tokio::sync::watch;

use nexus_common::now;
use nexus_common::provenance::render_identified_input_for;
use nexus_contracts::{
    codes, ContractError, InboxSubscriptionBatch, Kind, NexusBatch, RegisterRequest, Scope,
};

use crate::cli::commands::listen::{
    ack_subscription_batch, next_batch, split_ack, subscribe, unsubscribe,
};
use crate::cli::commands::mcp::{ensure_external_mcp_registered, mcp_identity};
use crate::cli::store_client::StoreClient;

/// Embedded OpenCode v2.4+ global desktop bridge plugin (`~/.config/opencode/plugins/nexus-desktop-bridge.js`).
pub const OPENCODE_DESKTOP_PLUGIN_SOURCE: &str = include_str!("opencode_desktop_plugin.js");

const MAX_CONSECUTIVE_ERRORS: u32 = 10;

/// Top-level `nexus desktop <subcommand>` commands.
#[derive(Subcommand, Debug)]
pub enum DesktopCmd {
    /// Run a durable Nexus inbox bridge for an external desktop-app agent (`stdio`, `codex`, `watch`).
    Bridge(BridgeArgs),
    /// Codex `SessionStart` hook helper: binds the active Codex thread_id for the Codex desktop bridge.
    #[command(name = "codex-session-start")]
    CodexSessionStart(CodexSessionStartArgs),
    /// Install Nexus desktop integration config/plugins for OpenCode, Codex, or Claude Desktop.
    Install(InstallArgs),
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum BridgeMode {
    /// JSON-lines inject-then-ack bridge over stdio (used by the OpenCode Desktop plugin).
    Stdio,
    /// Native Codex Desktop push (`codex queue --resume` or `codex app-server proxy`).
    Codex,
    /// Watcher fallback (streams incoming batches to stdout; for Claude Desktop or isolated apps).
    Watch,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexTransport {
    /// `codex queue --thread <id> --message <text> --resume` (default, wakes via codex daemon).
    Queue,
    /// `codex app-server proxy` JSON-RPC `thread/resume` + `turn/start`.
    #[value(name = "app-server")]
    AppServer,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesktopApp {
    /// OpenCode Desktop / CLI v2.4+ (native global plugin push via `ctx.session.prompt`).
    Opencode,
    /// Codex Desktop / CLI 0.174+ (`SessionStart` hook + `codex queue --resume` / `app-server` push).
    Codex,
    /// Claude Desktop Code mode (`nexus mcp` auto-registration + watcher fallback; channels CLI note).
    #[value(name = "claude-desktop")]
    ClaudeDesktop,
}

#[derive(Args, Debug, Clone)]
pub struct BridgeArgs {
    /// Delivery adapter mode (`stdio`, `codex`, `watch`).
    #[arg(long, value_enum)]
    pub mode: BridgeMode,
    /// Agent name on the Nexus bus.
    #[arg(long = "as", value_name = "NAME")]
    pub name: String,
    /// Nexus project name.
    #[arg(long, default_value = "default")]
    pub project: String,
    /// Explicit external client key (defaults to `mcp:<name>` to match `nexus mcp`).
    #[arg(long = "client-key", value_name = "KEY")]
    pub client_key: Option<String>,
    /// Working directory recorded on registration.
    #[arg(long, value_name = "DIR")]
    pub cwd: Option<String>,
    /// Held-receive slice timeout in milliseconds.
    #[arg(long = "timeout-ms", default_value_t = 1_000)]
    pub timeout_ms: u32,
    /// Deliver one batch and exit (useful for smoke checks or scripts).
    #[arg(long)]
    pub once: bool,
    /// Explicit Codex thread UUID or name (when `--mode codex`).
    #[arg(long, value_name = "THREAD_ID")]
    pub thread: Option<String>,
    /// Path to dynamic Codex thread binding JSON written by `codex-session-start`.
    #[arg(long = "state-file", value_name = "PATH")]
    pub state_file: Option<PathBuf>,
    /// Codex CLI binary path (default: `codex`).
    #[arg(long = "codex-bin", default_value = "codex")]
    pub codex_bin: String,
    /// Codex push transport (`queue` or `app-server`).
    #[arg(long = "codex-transport", value_enum, default_value_t = CodexTransport::Queue)]
    pub codex_transport: CodexTransport,
    /// Optional `--remote` endpoint passed to `codex queue`.
    #[arg(long = "codex-remote", value_name = "ADDR")]
    pub codex_remote: Option<String>,
    /// Optional `--sock` path passed to `codex app-server proxy`.
    #[arg(long = "codex-sock", value_name = "PATH")]
    pub codex_sock: Option<PathBuf>,
}

#[derive(Args, Debug, Clone)]
pub struct CodexSessionStartArgs {
    /// Agent name on the Nexus bus.
    #[arg(long = "as", value_name = "NAME")]
    pub name: String,
    /// Nexus project name.
    #[arg(long, default_value = "default")]
    pub project: String,
    /// Explicit external client key (defaults to `mcp:<name>`).
    #[arg(long = "client-key", value_name = "KEY")]
    pub client_key: Option<String>,
    /// Explicit state file path (defaults to `<nexus_home>/desktop/codex-<key>.json`).
    #[arg(long = "state-file", value_name = "PATH")]
    pub state_file: Option<PathBuf>,
}

#[derive(Args, Debug, Clone)]
pub struct InstallArgs {
    /// Target desktop app (`opencode`, `codex`, `claude-desktop`).
    #[arg(value_enum)]
    pub app: DesktopApp,
    /// Agent name on the Nexus bus.
    #[arg(long = "as", value_name = "NAME")]
    pub name: String,
    /// Nexus project name.
    #[arg(long, default_value = "default")]
    pub project: String,
    /// Explicit external client key (defaults to `mcp:<name>`).
    #[arg(long = "client-key", value_name = "KEY")]
    pub client_key: Option<String>,
    /// Override the app's config directory (defaults to `~/.config/opencode`, `~/.codex`, or `~/.config/Claude`).
    #[arg(long = "config-dir", value_name = "DIR")]
    pub config_dir: Option<PathBuf>,
    /// Optional workspace directory restriction for the OpenCode plugin.
    #[arg(long, value_name = "DIR")]
    pub directory: Option<String>,
    /// Explicit path to the `nexus` executable to embed in generated configs.
    #[arg(long = "nexus-bin", value_name = "PATH")]
    pub nexus_bin: Option<String>,
    /// Print planned files and snippets without modifying disk.
    #[arg(long = "dry-run")]
    pub dry_run: bool,
}

/// Tuning parameters for desktop inbox bridge loops.
#[derive(Debug, Clone)]
pub struct BridgeLoopConfig {
    pub timeout_ms: u32,
    pub idle_poll_floor: Duration,
    pub nack_backoff: Duration,
    pub cleanup_wait: Duration,
    pub max_per_batch: Option<u32>,
}

impl Default for BridgeLoopConfig {
    fn default() -> Self {
        Self {
            timeout_ms: 1_000,
            idle_poll_floor: Duration::from_millis(500),
            nack_backoff: Duration::from_millis(500),
            cleanup_wait: Duration::from_millis(100),
            max_per_batch: Some(1),
        }
    }
}

/// Persisted Codex desktop thread binding written by `nexus desktop codex-session-start`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CodexThreadBinding {
    pub thread_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum StdioClientReply {
    Ack {
        #[serde(rename = "batchId")]
        batch_id: String,
    },
    Nack {
        #[serde(rename = "batchId")]
        batch_id: String,
        #[serde(default)]
        error: Option<String>,
    },
}

/// Dispatch `nexus desktop <cmd>`.
pub async fn run(cmd: DesktopCmd, json_output: bool) -> ExitCode {
    match cmd {
        DesktopCmd::Bridge(args) => run_bridge_cli(args, json_output).await,
        DesktopCmd::CodexSessionStart(args) => run_codex_session_start(args),
        DesktopCmd::Install(args) => run_install(args, json_output),
    }
}

/// Build the canonical external desktop identity (`harness = other`, default `client_key = mcp:<name>`).
pub fn desktop_identity(
    name: &str,
    project: &str,
    client_key: Option<&str>,
    cwd: Option<&str>,
) -> RegisterRequest {
    let mut req = mcp_identity(name, project, client_key, Some("other"));
    req.kind = Some(Kind::Agent);
    req.cwd = cwd
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            std::env::current_dir()
                .ok()
                .and_then(|p| p.to_str().map(str::to_string))
        });
    req
}

/// Default dynamic Codex thread binding path under `<nexus_home>/desktop/`.
pub fn default_codex_state_file(nexus_home: &Path, client_key: &str) -> PathBuf {
    let safe: String = client_key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    nexus_home
        .join("desktop")
        .join(format!("codex-{safe}.json"))
}

fn is_permanent_bridge_rejection(err: &ContractError) -> bool {
    if err.code == codes::UNAUTHORIZED {
        return true;
    }
    let lower = err.message.to_ascii_lowercase();
    lower.contains("managed agent inbox is daemon-owned")
        || lower.contains("unauthorized")
        || lower.contains("key-rejected")
        || lower.contains("key rejected")
}

fn batch_is_empty(batch: &NexusBatch) -> bool {
    batch.dms.is_empty() && batch.threads.is_empty()
}

fn batch_messages_json(batch: &NexusBatch) -> Vec<Value> {
    batch
        .dms
        .iter()
        .chain(batch.threads.iter())
        .map(|m| {
            json!({
                "id": m.id.0,
                "from": m.from,
                "kind": m.kind.as_str(),
                "scope": match m.scope {
                    Scope::Dm => "dm",
                    Scope::Thread => "thread",
                    Scope::Topic => "topic",
                },
                "thread": m.thread,
                "topic": m.topic,
                "body": m.body,
                "truncated": m.truncated,
            })
        })
        .collect()
}

async fn run_bridge_cli(args: BridgeArgs, json_output: bool) -> ExitCode {
    let identity = desktop_identity(
        &args.name,
        &args.project,
        args.client_key.as_deref(),
        args.cwd.as_deref(),
    );
    let client = match StoreClient::from_config_with_identity(identity.clone()).await {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "error: failed to connect to Nexus store client: {}",
                err.message
            );
            return ExitCode::from(1);
        }
    };
    let config = BridgeLoopConfig {
        timeout_ms: args.timeout_ms.max(50),
        ..BridgeLoopConfig::default()
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });

    match args.mode {
        BridgeMode::Stdio => {
            let reader = BufReader::new(tokio::io::stdin());
            let writer = tokio::io::stdout();
            match run_stdio_bridge_io(
                client,
                identity,
                reader,
                writer,
                config,
                args.once,
                shutdown_rx,
            )
            .await
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::from(1)
                }
            }
        }
        BridgeMode::Watch => {
            let writer = tokio::io::stdout();
            match run_watch_bridge_io(
                client,
                identity,
                writer,
                config,
                json_output,
                args.once,
                shutdown_rx,
            )
            .await
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::from(1)
                }
            }
        }
        BridgeMode::Codex => {
            let state_file = args.state_file.clone().unwrap_or_else(|| {
                default_codex_state_file(
                    &crate::daemon::lifecycle::nexus_home(),
                    &identity.client_key,
                )
            });
            let explicit_thread = args.thread.clone();
            let codex_bin = args.codex_bin.clone();
            let codex_transport = args.codex_transport;
            let codex_remote = args.codex_remote.clone();
            let codex_sock = args.codex_sock.clone();

            let resolver = move || -> Option<String> {
                if let Some(tid) = explicit_thread
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Some(tid.to_string());
                }
                read_codex_thread_binding(&state_file).map(|b| b.thread_id)
            };
            let injector = move |thread_id: String, text: String| {
                let bin = codex_bin.clone();
                let remote = codex_remote.clone();
                let sock = codex_sock.clone();
                async move {
                    match codex_transport {
                        CodexTransport::Queue => {
                            push_via_codex_queue(&bin, &thread_id, &text, remote.as_deref()).await
                        }
                        CodexTransport::AppServer => {
                            push_via_codex_app_server(&bin, &thread_id, &text, sock.as_deref())
                                .await
                        }
                    }
                }
            };

            match run_codex_bridge_with_injector(
                client,
                identity,
                resolver,
                injector,
                config,
                args.once,
                shutdown_rx,
            )
            .await
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::from(1)
                }
            }
        }
    }
}

/// Core stdio JSON-lines bridge loop (used by the OpenCode Desktop plugin and in-memory tests).
///
/// Auto-registers the external desktop session, subscribes to its durable Nexus inbox, writes
/// one JSON batch line per message, and runs `split_ack` + `ack_subscription_batch` **only
/// after** receiving a matching `{"type":"ack","batchId":"..."}` line on `reader`.
pub async fn run_stdio_bridge_io<R, W>(
    client: StoreClient,
    identity: RegisterRequest,
    mut reader: R,
    mut writer: W,
    config: BridgeLoopConfig,
    once: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let reg = ensure_external_mcp_registered(&client, &identity)
        .await
        .map_err(|e| {
            format!(
                "failed to register external desktop identity: {}",
                e.message
            )
        })?;
    let receiver_id = reg.session_id.0.clone();

    let mut subscription_id = subscribe(&client, Some(config.timeout_ms), config.max_per_batch)
        .await
        .map_err(|e| format!("failed to subscribe to Nexus inbox: {}", e.message))?
        .subscription_id;

    let mut consecutive_failures = 0u32;
    let mut last_pushed_batch_id: Option<String> = None;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let step_started = Instant::now();
        let next = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = next_batch(&client, &subscription_id, Some(config.timeout_ms)) => res,
        };

        let durable = match next {
            Ok(resp) => {
                consecutive_failures = 0;
                resp.batch
            }
            Err(err) => {
                if is_permanent_bridge_rejection(&err) {
                    return Err(err.message);
                }
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_ERRORS {
                    return Err(format!(
                        "desktop bridge lost Nexus daemon after {consecutive_failures} errors: {}",
                        err.message
                    ));
                }
                if let Ok(resub) =
                    subscribe(&client, Some(config.timeout_ms), config.max_per_batch).await
                {
                    subscription_id = resub.subscription_id;
                }
                tokio::time::sleep(config.nack_backoff).await;
                continue;
            }
        };

        let Some(durable) = durable else {
            let elapsed = step_started.elapsed();
            if elapsed < config.idle_poll_floor {
                let remaining = config.idle_poll_floor - elapsed;
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
            continue;
        };

        if batch_is_empty(&durable.batch) {
            let _ = ack_subscription_batch(&client, &durable).await;
            continue;
        }

        // Only emit if we did not already receive an ack for this exact durable batch on an
        // earlier transient ack-write failure.
        let need_push = last_pushed_batch_id.as_deref() != Some(durable.batch_id.as_str());
        if need_push {
            let text = render_identified_input_for(&durable.batch, &receiver_id);
            let frame = json!({
                "type": "batch",
                "batchId": durable.batch_id,
                "sessionId": receiver_id,
                "text": text,
                "messages": batch_messages_json(&durable.batch),
            });
            let mut bytes = serde_json::to_vec(&frame)
                .map_err(|e| format!("failed to serialize bridge batch: {e}"))?;
            bytes.push(b'\n');
            if writer.write_all(&bytes).await.is_err() || writer.flush().await.is_err() {
                // Client disconnected before write completed — do NOT ack.
                break;
            }

            // Wait for the client plugin to confirm injection before acking.
            let mut line = String::new();
            let read_res = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                res = reader.read_line(&mut line) => res,
            };
            let n = match read_res {
                Ok(n) => n,
                Err(_) => break, // stdin broken — do NOT ack.
            };
            if n == 0 {
                // EOF before ack — do NOT ack so the message stays pending.
                break;
            }

            let parsed: Result<StdioClientReply, _> = serde_json::from_str(line.trim());
            match parsed {
                Ok(StdioClientReply::Ack { batch_id }) if batch_id == durable.batch_id => {
                    last_pushed_batch_id = Some(durable.batch_id.clone());
                }
                Ok(StdioClientReply::Nack { batch_id, error }) => {
                    tracing::warn!(
                        batch_id = %batch_id,
                        error = error.as_deref().unwrap_or("unspecified"),
                        "desktop client nacked batch; leaving unacked for retry"
                    );
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(config.nack_backoff) => {}
                    }
                    continue;
                }
                Ok(StdioClientReply::Ack { batch_id }) => {
                    tracing::warn!(
                        expected = %durable.batch_id,
                        got = %batch_id,
                        "mismatched batchId ack from desktop client; leaving unacked"
                    );
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(config.nack_backoff) => {}
                    }
                    continue;
                }
                Err(err) => {
                    tracing::warn!(%err, "malformed reply from desktop client; leaving unacked");
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(config.nack_backoff) => {}
                    }
                    continue;
                }
            }
        }

        if let Err(err) = split_ack(&client, &durable.batch).await {
            tracing::warn!(error = %err.message, "split_ack failed after client ack; will retry ack");
            tokio::time::sleep(config.nack_backoff).await;
            continue;
        }
        if let Err(err) = ack_subscription_batch(&client, &durable).await {
            tracing::warn!(error = %err.message, "ack_subscription_batch failed; will retry");
            tokio::time::sleep(config.nack_backoff).await;
            continue;
        }
        last_pushed_batch_id = None;

        if once {
            break;
        }
    }

    let _ = tokio::time::timeout(config.cleanup_wait, unsubscribe(&client, &subscription_id)).await;
    Ok(())
}

/// Core Codex desktop push loop, parameterized by a dynamic thread resolver and async injector so
/// both `codex queue --resume`, `codex app-server proxy`, and deterministic integration tests
/// share the exact same atomic inject-then-ack state machine.
pub async fn run_codex_bridge_with_injector<R, I, Fut>(
    client: StoreClient,
    identity: RegisterRequest,
    resolve_thread: R,
    inject: I,
    config: BridgeLoopConfig,
    once: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), String>
where
    R: Fn() -> Option<String>,
    I: Fn(String, String) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let reg = ensure_external_mcp_registered(&client, &identity)
        .await
        .map_err(|e| format!("failed to register external Codex identity: {}", e.message))?;
    let receiver_id = reg.session_id.0.clone();

    let mut subscription_id = subscribe(&client, Some(config.timeout_ms), config.max_per_batch)
        .await
        .map_err(|e| format!("failed to subscribe to Nexus inbox: {}", e.message))?
        .subscription_id;

    let mut consecutive_failures = 0u32;
    let mut last_injected_batch_id: Option<String> = None;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        // Do not drain messages until a Codex thread is bound; messages stay safely queued in
        // Nexus's durable inbox until the user opens a Codex Desktop/CLI thread.
        let Some(thread_id) = resolve_thread() else {
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(config.idle_poll_floor) => {}
            }
            continue;
        };

        let step_started = Instant::now();
        let next = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = next_batch(&client, &subscription_id, Some(config.timeout_ms)) => res,
        };

        let durable = match next {
            Ok(resp) => {
                consecutive_failures = 0;
                resp.batch
            }
            Err(err) => {
                if is_permanent_bridge_rejection(&err) {
                    return Err(err.message);
                }
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_ERRORS {
                    return Err(format!(
                        "codex bridge lost Nexus daemon after {consecutive_failures} errors: {}",
                        err.message
                    ));
                }
                if let Ok(resub) =
                    subscribe(&client, Some(config.timeout_ms), config.max_per_batch).await
                {
                    subscription_id = resub.subscription_id;
                }
                tokio::time::sleep(config.nack_backoff).await;
                continue;
            }
        };

        let Some(durable) = durable else {
            let elapsed = step_started.elapsed();
            if elapsed < config.idle_poll_floor {
                let remaining = config.idle_poll_floor - elapsed;
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
            continue;
        };

        if batch_is_empty(&durable.batch) {
            let _ = ack_subscription_batch(&client, &durable).await;
            continue;
        }

        if last_injected_batch_id.as_deref() != Some(durable.batch_id.as_str()) {
            let text = render_identified_input_for(&durable.batch, &receiver_id);
            if let Err(err) = inject(thread_id, text).await {
                tracing::warn!(batch_id = %durable.batch_id, error = %err, "codex push failed; leaving batch unacked");
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(config.nack_backoff) => {}
                }
                continue;
            }
            last_injected_batch_id = Some(durable.batch_id.clone());
        }

        if let Err(err) = split_ack(&client, &durable.batch).await {
            tracing::warn!(error = %err.message, "split_ack failed after codex push; will retry ack");
            tokio::time::sleep(config.nack_backoff).await;
            continue;
        }
        if let Err(err) = ack_subscription_batch(&client, &durable).await {
            tracing::warn!(error = %err.message, "ack_subscription_batch failed; will retry");
            tokio::time::sleep(config.nack_backoff).await;
            continue;
        }
        last_injected_batch_id = None;

        if once {
            break;
        }
    }

    let _ = tokio::time::timeout(config.cleanup_wait, unsubscribe(&client, &subscription_id)).await;
    Ok(())
}

/// Watcher fallback loop (for Claude Desktop Code mode or any desktop app without native push).
///
/// Auto-registers the external identity, streams rendered `<nexus-batch>` or JSON drops to
/// `writer`, and acks only after the output is flushed.
pub async fn run_watch_bridge_io<W>(
    client: StoreClient,
    identity: RegisterRequest,
    writer: W,
    config: BridgeLoopConfig,
    json_output: bool,
    once: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(), String>
where
    W: AsyncWrite + Unpin,
{
    run_watch_bridge_io_with_acker(
        client,
        identity,
        writer,
        config,
        json_output,
        once,
        shutdown_rx,
        |c, durable| {
            let c = c.clone();
            let durable = durable.clone();
            async move {
                split_ack(&c, &durable.batch).await?;
                ack_subscription_batch(&c, &durable).await?;
                Ok(())
            }
        },
    )
    .await
}

/// Watcher fallback loop parameterized by an ack closure so transient ack retries without
/// duplicate stdout writes can be exercised deterministically in tests.
pub async fn run_watch_bridge_io_with_acker<W, A, Fut>(
    client: StoreClient,
    identity: RegisterRequest,
    mut writer: W,
    config: BridgeLoopConfig,
    json_output: bool,
    once: bool,
    mut shutdown_rx: watch::Receiver<bool>,
    mut ack_batch: A,
) -> Result<(), String>
where
    W: AsyncWrite + Unpin,
    A: FnMut(&StoreClient, &InboxSubscriptionBatch) -> Fut,
    Fut: Future<Output = Result<(), ContractError>>,
{
    let reg = ensure_external_mcp_registered(&client, &identity)
        .await
        .map_err(|e| {
            format!(
                "failed to register external watcher identity: {}",
                e.message
            )
        })?;
    let receiver_id = reg.session_id.0.clone();

    let mut subscription_id = subscribe(&client, Some(config.timeout_ms), config.max_per_batch)
        .await
        .map_err(|e| format!("failed to subscribe to Nexus inbox: {}", e.message))?
        .subscription_id;

    let mut consecutive_failures = 0u32;
    let mut ack_failures = 0u32;
    let mut last_emitted_batch_id: Option<String> = None;
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let step_started = Instant::now();
        let next = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = next_batch(&client, &subscription_id, Some(config.timeout_ms)) => res,
        };
        let durable = match next {
            Ok(resp) => {
                consecutive_failures = 0;
                resp.batch
            }
            Err(err) => {
                if is_permanent_bridge_rejection(&err) {
                    return Err(err.message);
                }
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_ERRORS {
                    return Err(err.message);
                }
                if let Ok(resub) =
                    subscribe(&client, Some(config.timeout_ms), config.max_per_batch).await
                {
                    subscription_id = resub.subscription_id;
                }
                tokio::time::sleep(config.nack_backoff).await;
                continue;
            }
        };

        let Some(durable) = durable else {
            let elapsed = step_started.elapsed();
            if elapsed < config.idle_poll_floor {
                let remaining = config.idle_poll_floor - elapsed;
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
            continue;
        };

        if batch_is_empty(&durable.batch) {
            let _ = ack_subscription_batch(&client, &durable).await;
            continue;
        }

        if last_emitted_batch_id.as_deref() != Some(durable.batch_id.as_str()) {
            let text = render_identified_input_for(&durable.batch, &receiver_id);
            let mut out = if json_output {
                serde_json::to_vec(&json!({
                    "batchId": durable.batch_id,
                    "sessionId": receiver_id,
                    "text": text,
                    "messages": batch_messages_json(&durable.batch),
                }))
                .map_err(|e| format!("failed to serialize watch batch: {e}"))?
            } else {
                text.into_bytes()
            };
            out.push(b'\n');
            if writer.write_all(&out).await.is_err() || writer.flush().await.is_err() {
                break;
            }
            last_emitted_batch_id = Some(durable.batch_id.clone());
        }

        if let Err(err) = ack_batch(&client, &durable).await {
            if is_permanent_bridge_rejection(&err) {
                return Err(err.message);
            }
            ack_failures += 1;
            if ack_failures >= MAX_CONSECUTIVE_ERRORS {
                return Err(err.message);
            }
            tracing::warn!(
                batch_id = %durable.batch_id,
                error = %err.message,
                "watch bridge ack failed after emit; will retry ack without re-emitting"
            );
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = tokio::time::sleep(config.nack_backoff) => {}
            }
            continue;
        }
        ack_failures = 0;
        last_emitted_batch_id = None;

        if once {
            break;
        }
    }

    let _ = tokio::time::timeout(config.cleanup_wait, unsubscribe(&client, &subscription_id)).await;
    Ok(())
}

/// Push one `<nexus-batch>` message into a Codex thread via `codex queue --thread <id> --message <text> --resume`.
pub async fn push_via_codex_queue(
    codex_bin: &str,
    thread_id: &str,
    text: &str,
    remote: Option<&str>,
) -> Result<(), String> {
    let mut cmd = TokioCommand::new(codex_bin);
    cmd.arg("queue")
        .arg("--thread")
        .arg(thread_id)
        .arg("--message")
        .arg(text)
        .arg("--resume");
    if let Some(addr) = remote.map(str::trim).filter(|s| !s.is_empty()) {
        cmd.arg("--remote").arg(addr);
    }
    let output = cmd
        .output()
        .await
        .map_err(|e| format!("failed to execute `{codex_bin} queue`: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(format!(
            "`{codex_bin} queue` exited with {}: {} {}",
            output.status,
            stderr.trim(),
            stdout.trim()
        ));
    }
    Ok(())
}

/// Push one `<nexus-batch>` message into a Codex thread via `codex app-server proxy` JSON-RPC
/// (`initialize` -> `thread/resume` -> `turn/start`).
pub async fn push_via_codex_app_server(
    codex_bin: &str,
    thread_id: &str,
    text: &str,
    sock: Option<&Path>,
) -> Result<(), String> {
    let mut cmd = TokioCommand::new(codex_bin);
    cmd.arg("app-server").arg("proxy");
    if let Some(sock_path) = sock {
        cmd.arg("--sock").arg(sock_path);
    }
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn `{codex_bin} app-server proxy`: {e}"))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "codex app-server proxy missing stdin".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "codex app-server proxy missing stdout".to_string())?;
    let mut reader = BufReader::new(stdout);

    let rpc = |id: u64, method: &str, params: Value| -> Vec<u8> {
        let mut bytes = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .unwrap_or_default();
        bytes.push(b'\n');
        bytes
    };

    async fn read_rpc_response<R: AsyncBufRead + Unpin>(
        reader: &mut R,
        want_id: u64,
    ) -> Result<Value, String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let mut line = String::new();
            let n = tokio::time::timeout_at(deadline, reader.read_line(&mut line))
                .await
                .map_err(|_| {
                    format!("timed out waiting for codex app-server response id={want_id}")
                })?
                .map_err(|e| format!("failed reading codex app-server stdout: {e}"))?;
            if n == 0 {
                return Err(format!(
                    "codex app-server proxy closed stdout before response id={want_id}"
                ));
            }
            let Ok(val) = serde_json::from_str::<Value>(line.trim()) else {
                continue;
            };
            if val.get("id").and_then(Value::as_u64) == Some(want_id) {
                if let Some(err) = val.get("error") {
                    return Err(format!("codex app-server error on id={want_id}: {err}"));
                }
                return Ok(val);
            }
        }
    }

    let result = async {
        stdin
            .write_all(&rpc(
                1,
                "initialize",
                json!({ "clientInfo": { "name": "nexus-desktop-bridge", "version": env!("CARGO_PKG_VERSION") } }),
            ))
            .await
            .map_err(|e| format!("failed to send initialize: {e}"))?;
        stdin.flush().await.map_err(|e| e.to_string())?;
        let _ = read_rpc_response(&mut reader, 1).await?;

        stdin
            .write_all(&rpc(2, "thread/resume", json!({ "threadId": thread_id })))
            .await
            .map_err(|e| format!("failed to send thread/resume: {e}"))?;
        stdin.flush().await.map_err(|e| e.to_string())?;
        let _ = read_rpc_response(&mut reader, 2).await?;

        stdin
            .write_all(&rpc(
                3,
                "turn/start",
                json!({
                    "threadId": thread_id,
                    "input": [{ "type": "text", "text": text }],
                }),
            ))
            .await
            .map_err(|e| format!("failed to send turn/start: {e}"))?;
        stdin.flush().await.map_err(|e| e.to_string())?;
        let turn_resp = read_rpc_response(&mut reader, 3).await?;
        let turn_id = turn_resp
            .pointer("/result/turn/id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        if turn_id.is_none() {
            return Err(format!("codex turn/start missing turn.id: {turn_resp}"));
        }
        Ok(())
    }
    .await;

    drop(stdin);
    let _ = child.kill().await;
    let _ = child.wait().await;
    result
}

/// Parse Codex `SessionStart` hook JSON payload into `(thread_id, cwd)`.
pub fn parse_codex_hook_payload(raw: &str) -> Option<(String, Option<String>)> {
    let val: Value = serde_json::from_str(raw.trim()).ok()?;
    let thread_id = val
        .get("thread_id")
        .or_else(|| val.get("threadId"))
        .or_else(|| val.get("session_id"))
        .or_else(|| val.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let cwd = val
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Some((thread_id, cwd))
}

/// Atomically persist a Codex thread binding JSON file.
pub fn write_codex_thread_binding(path: &Path, binding: &CodexThreadBinding) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(binding)
        .map_err(|e| format!("failed to serialize binding: {e}"))?;
    let tmp = path.with_extension(format!("tmp.{}", uuid::Uuid::new_v4().simple()));
    std::fs::write(&tmp, bytes).map_err(|e| format!("failed to write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!(
            "failed to rename {} -> {}: {e}",
            tmp.display(),
            path.display()
        )
    })
}

/// Read the latest Codex thread binding JSON file, if present and valid.
pub fn read_codex_thread_binding(path: &Path) -> Option<CodexThreadBinding> {
    let raw = std::fs::read_to_string(path).ok()?;
    let parsed: CodexThreadBinding = serde_json::from_str(&raw).ok()?;
    if parsed.thread_id.trim().is_empty() {
        return None;
    }
    Some(parsed)
}

fn run_codex_session_start(args: CodexSessionStartArgs) -> ExitCode {
    // Safety fence: never touch Nexus-launched Codex runtimes.
    let managed = std::env::var("NEXUS_SESSION_ID")
        .ok()
        .is_some_and(|s| !s.trim().is_empty())
        || std::env::var("NEXUS_RUNTIME_CREDENTIAL")
            .ok()
            .is_some_and(|s| !s.trim().is_empty());
    if managed {
        return ExitCode::SUCCESS;
    }

    let mut raw = String::new();
    if std::io::Read::read_to_string(&mut std::io::stdin(), &mut raw).is_err() {
        return ExitCode::SUCCESS;
    }
    let Some((thread_id, cwd)) = parse_codex_hook_payload(&raw) else {
        return ExitCode::SUCCESS;
    };
    let client_key = args
        .client_key
        .unwrap_or_else(|| format!("mcp:{}", args.name));
    let state_file = args.state_file.unwrap_or_else(|| {
        default_codex_state_file(&crate::daemon::lifecycle::nexus_home(), &client_key)
    });
    let binding = CodexThreadBinding {
        thread_id,
        cwd,
        updated_at_ms: now(),
    };
    if let Err(err) = write_codex_thread_binding(&state_file, &binding) {
        eprintln!("warn: {err}");
    }
    ExitCode::SUCCESS
}

/// Summary returned by `install_desktop_config` (also rendered as JSON when `--json` is passed).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstallSummary {
    pub app: String,
    pub push_mode: String,
    pub name: String,
    pub project: String,
    pub client_key: String,
    pub dry_run: bool,
    pub written_files: Vec<String>,
    pub next_steps: Vec<String>,
}

fn resolve_nexus_bin(explicit: Option<&str>) -> String {
    if let Some(bin) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return bin.to_string();
    }
    std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(str::to_string))
        .unwrap_or_else(|| "nexus".to_string())
}

fn home_dir() -> Result<PathBuf, String> {
    std::env::var("HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| "HOME is not set; pass --config-dir explicitly".to_string())
}

fn read_json_object_or_empty(path: &Path) -> Result<serde_json::Map<String, Value>, String> {
    if !path.exists() {
        return Ok(serde_json::Map::new());
    }
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(serde_json::Map::new());
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| format!("{} is not valid JSON: {e}", path.display()))?;
    parsed
        .as_object()
        .cloned()
        .ok_or_else(|| format!("{} must contain a top-level JSON object", path.display()))
}

fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }
    let tmp = path.with_extension(format!("tmp.{}", uuid::Uuid::new_v4().simple()));
    std::fs::write(&tmp, bytes).map_err(|e| format!("failed to write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!(
            "failed to rename {} -> {}: {e}",
            tmp.display(),
            path.display()
        )
    })
}

/// Install or preview desktop integration config/plugins for one desktop app.
pub fn install_desktop_config(args: &InstallArgs) -> Result<InstallSummary, String> {
    let client_key = args
        .client_key
        .clone()
        .unwrap_or_else(|| format!("mcp:{}", args.name));
    let nexus_bin = resolve_nexus_bin(args.nexus_bin.as_deref());

    match args.app {
        DesktopApp::Opencode => {
            let config_dir = match &args.config_dir {
                Some(d) => d.clone(),
                None => {
                    let xdg = std::env::var("XDG_CONFIG_HOME")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from)
                        .unwrap_or(home_dir()?.join(".config"));
                    xdg.join("opencode")
                }
            };
            let plugin_path = config_dir.join("plugins").join("nexus-desktop-bridge.js");
            let bridge_cfg_path = config_dir.join("nexus-desktop.json");
            let opencode_json_path = config_dir.join("opencode.json");

            let mut opencode_cfg = read_json_object_or_empty(&opencode_json_path)?;
            let mcp_entry = opencode_cfg
                .entry("mcp".to_string())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            let mcp_obj = mcp_entry.as_object_mut().ok_or_else(|| {
                format!(
                    "{}: `mcp` must be a JSON object",
                    opencode_json_path.display()
                )
            })?;
            mcp_obj.insert(
                "nexus-bus".to_string(),
                json!({
                    "type": "local",
                    "enabled": true,
                    "command": [
                        nexus_bin,
                        "mcp",
                        "--as",
                        args.name,
                        "--project",
                        args.project,
                        "--client-key",
                        client_key,
                    ],
                }),
            );

            let mut bridge_cfg = json!({
                "name": args.name,
                "project": args.project,
                "clientKey": client_key,
                "nexusBin": nexus_bin,
            });
            if let Some(dir) = args
                .directory
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                bridge_cfg["directory"] = Value::String(dir.to_string());
            }
            if let Ok(home) = std::env::var("NEXUS_HOME") {
                if !home.trim().is_empty() {
                    bridge_cfg["nexusHome"] = Value::String(home.trim().to_string());
                }
            }

            if !args.dry_run {
                write_file_atomic(&plugin_path, OPENCODE_DESKTOP_PLUGIN_SOURCE.as_bytes())?;
                let cfg_bytes = serde_json::to_vec_pretty(&bridge_cfg)
                    .map_err(|e| format!("failed to serialize nexus-desktop.json: {e}"))?;
                write_file_atomic(&bridge_cfg_path, &cfg_bytes)?;
                let oc_bytes = serde_json::to_vec_pretty(&Value::Object(opencode_cfg))
                    .map_err(|e| format!("failed to serialize opencode.json: {e}"))?;
                write_file_atomic(&opencode_json_path, &oc_bytes)?;
            }

            Ok(InstallSummary {
                app: "opencode".into(),
                push_mode: "native_plugin_prompt".into(),
                name: args.name.clone(),
                project: args.project.clone(),
                client_key,
                dry_run: args.dry_run,
                written_files: vec![
                    plugin_path.display().to_string(),
                    bridge_cfg_path.display().to_string(),
                    opencode_json_path.display().to_string(),
                ],
                next_steps: vec![
                    "Open OpenCode Desktop (v2.4+) or run `opencode`: the plugin auto-registers on Nexus and wakes your active session in-process via ctx.session.prompt.".into(),
                    format!("Send a DM from another agent: nexus msg dm {} -m \"hello\"", args.name),
                ],
            })
        }
        DesktopApp::Codex => {
            let codex_home = match &args.config_dir {
                Some(d) => d.clone(),
                None => std::env::var("CODEX_HOME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from)
                    .unwrap_or(home_dir()?.join(".codex")),
            };
            let hooks_path = codex_home.join("hooks.json");
            let mut hooks_root = read_json_object_or_empty(&hooks_path)?;
            let hooks_entry = hooks_root
                .entry("hooks".to_string())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            let hooks_map = hooks_entry.as_object_mut().ok_or_else(|| {
                format!("{}: `hooks` must be a JSON object", hooks_path.display())
            })?;
            let session_start_entry = hooks_map
                .entry("SessionStart".to_string())
                .or_insert_with(|| Value::Array(Vec::new()));
            let session_start_list = session_start_entry.as_array_mut().ok_or_else(|| {
                format!(
                    "{}: `hooks.SessionStart` must be a JSON array",
                    hooks_path.display()
                )
            })?;

            let hook_command = format!(
                "{} desktop codex-session-start --as {} --project {} --client-key {}",
                shell_quote(&nexus_bin),
                shell_quote(&args.name),
                shell_quote(&args.project),
                shell_quote(&client_key),
            );
            let already_present = session_start_list.iter().any(|entry| {
                entry
                    .get("hooks")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| {
                        arr.iter().any(|h| {
                            h.get("command")
                                .and_then(Value::as_str)
                                .is_some_and(|c| codex_hook_matches_client_key(c, &client_key))
                        })
                    })
            });
            if !already_present {
                session_start_list.push(json!({
                    "hooks": [{
                        "type": "command",
                        "command": hook_command,
                    }]
                }));
            }

            if !args.dry_run {
                let bytes = serde_json::to_vec_pretty(&Value::Object(hooks_root))
                    .map_err(|e| format!("failed to serialize hooks.json: {e}"))?;
                write_file_atomic(&hooks_path, &bytes)?;
            }

            Ok(InstallSummary {
                app: "codex".into(),
                push_mode: "codex_hook_and_queue_or_app_server".into(),
                name: args.name.clone(),
                project: args.project.clone(),
                client_key: client_key.clone(),
                dry_run: args.dry_run,
                written_files: vec![hooks_path.display().to_string()],
                next_steps: vec![
                    format!(
                        "Add to {}/config.toml:\n[mcp_servers.nexus-bus]\ncommand = {:?}\nargs = [\"mcp\", \"--as\", {:?}, \"--project\", {:?}, \"--client-key\", {:?}]",
                        codex_home.display(),
                        nexus_bin,
                        args.name,
                        args.project,
                        client_key
                    ),
                    format!(
                        "Run the Codex push bridge: {} desktop bridge --mode codex --as {} --project {} --client-key {}",
                        nexus_bin, args.name, args.project, client_key
                    ),
                ],
            })
        }
        DesktopApp::ClaudeDesktop => {
            let config_dir = match &args.config_dir {
                Some(d) => d.clone(),
                None => {
                    let xdg = std::env::var("XDG_CONFIG_HOME")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from)
                        .unwrap_or(home_dir()?.join(".config"));
                    xdg.join("Claude")
                }
            };
            let cfg_path = config_dir.join("claude_desktop_config.json");
            let mut root = read_json_object_or_empty(&cfg_path)?;
            let servers_entry = root
                .entry("mcpServers".to_string())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            let servers = servers_entry.as_object_mut().ok_or_else(|| {
                format!("{}: `mcpServers` must be a JSON object", cfg_path.display())
            })?;
            servers.insert(
                "nexus-bus".to_string(),
                json!({
                    "command": nexus_bin,
                    "args": [
                        "mcp",
                        "--as",
                        args.name,
                        "--project",
                        args.project,
                        "--client-key",
                        client_key,
                    ],
                }),
            );
            if !args.dry_run {
                let bytes = serde_json::to_vec_pretty(&Value::Object(root))
                    .map_err(|e| format!("failed to serialize claude_desktop_config.json: {e}"))?;
                write_file_atomic(&cfg_path, &bytes)?;
            }

            Ok(InstallSummary {
                app: "claude-desktop".into(),
                push_mode: "watcher_fallback_desktop_or_cli_channels".into(),
                name: args.name.clone(),
                project: args.project.clone(),
                client_key: client_key.clone(),
                dry_run: args.dry_run,
                written_files: vec![cfg_path.display().to_string()],
                next_steps: vec![
                    "Claude Desktop Code mode does not pass --dangerously-load-development-channels for custom local MCP channels. Use the watcher fallback for Claude Desktop:".into(),
                    format!(
                        "{} desktop bridge --mode watch --as {} --project {} --client-key {}",
                        nexus_bin, args.name, args.project, client_key
                    ),
                    "For native channel push without a watcher, run hand-started Claude Code CLI with `--dangerously-load-development-channels server:nexus-bus`.".into(),
                ],
            })
        }
    }
}

fn shell_quote(s: &str) -> String {
    if !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b':'))
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

fn split_shell_words(input: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut in_word = false;
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' => {
                in_word = true;
                for c in chars.by_ref() {
                    if c == '\'' {
                        break;
                    }
                    current.push(c);
                }
            }
            '"' => {
                in_word = true;
                while let Some(c) = chars.next() {
                    if c == '"' {
                        break;
                    }
                    if c == '\\' {
                        if let Some(next) = chars.next() {
                            current.push(next);
                        }
                    } else {
                        current.push(c);
                    }
                }
            }
            '\\' => {
                in_word = true;
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut current));
                    in_word = false;
                }
            }
            c => {
                in_word = true;
                current.push(c);
            }
        }
    }
    if in_word {
        words.push(current);
    }
    words
}

fn codex_hook_matches_client_key(command: &str, client_key: &str) -> bool {
    let words = split_shell_words(command);
    let Some(subcmd_pos) = words
        .windows(2)
        .position(|w| w[0] == "desktop" && w[1] == "codex-session-start")
    else {
        return false;
    };
    let tail = &words[subcmd_pos + 2..];
    let mut i = 0;
    while i < tail.len() {
        if tail[i] == "--client-key" {
            if let Some(val) = tail.get(i + 1) {
                if val == client_key {
                    return true;
                }
            }
            i += 2;
            continue;
        }
        if let Some(val) = tail[i].strip_prefix("--client-key=") {
            if val == client_key {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn run_install(args: InstallArgs, json_output: bool) -> ExitCode {
    match install_desktop_config(&args) {
        Ok(summary) => {
            if json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&summary).unwrap_or_default()
                );
            } else {
                println!(
                    "{} {} integration ({}): as={} project={} client_key={}",
                    if summary.dry_run {
                        "Planned"
                    } else {
                        "Installed"
                    },
                    summary.app,
                    summary.push_mode,
                    summary.name,
                    summary.project,
                    summary.client_key,
                );
                for f in &summary.written_files {
                    println!("  file: {f}");
                }
                for step in &summary.next_steps {
                    println!("  next: {step}");
                }
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_codex_hook_payload_accepts_thread_id_and_session_id() {
        let a = parse_codex_hook_payload(r#"{"thread_id":"019a-thread","cwd":"/tmp/work"}"#)
            .expect("should parse thread_id");
        assert_eq!(a, ("019a-thread".into(), Some("/tmp/work".into())));

        let b = parse_codex_hook_payload(r#"{"session_id":"019b-sess"}"#)
            .expect("should parse session_id fallback");
        assert_eq!(b, ("019b-sess".into(), None));

        assert!(parse_codex_hook_payload("{}").is_none());
        assert!(parse_codex_hook_payload("not json").is_none());
    }

    #[test]
    fn desktop_identity_defaults_to_mcp_client_key_and_other_harness() {
        let req = desktop_identity("desk-oc", "default", None, Some("/tmp/repo"));
        assert_eq!(req.client_key, "mcp:desk-oc");
        assert_eq!(req.harness.as_str(), "other");
        assert_eq!(req.kind, Some(Kind::Agent));
        assert_eq!(req.cwd.as_deref(), Some("/tmp/repo"));
    }

    #[test]
    fn install_opencode_preserves_existing_settings_and_writes_bridge_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let oc_json = dir.path().join("opencode.json");
        std::fs::write(
            &oc_json,
            r#"{"model":"claude-sonnet-4-5","mcp":{"existing":{"type":"local","command":["echo"]}}}"#,
        )
        .unwrap();

        let summary = install_desktop_config(&InstallArgs {
            app: DesktopApp::Opencode,
            name: "desk-oc".into(),
            project: "default".into(),
            client_key: None,
            config_dir: Some(dir.path().to_path_buf()),
            directory: Some("/tmp/ws".into()),
            nexus_bin: Some("/usr/local/bin/nexus".into()),
            dry_run: false,
        })
        .unwrap();

        assert_eq!(summary.app, "opencode");
        assert_eq!(summary.push_mode, "native_plugin_prompt");

        let plugin_js =
            std::fs::read_to_string(dir.path().join("plugins/nexus-desktop-bridge.js")).unwrap();
        assert!(plugin_js.contains("export default"));
        assert!(plugin_js.contains("ctx.session.prompt"));
        assert!(plugin_js.contains("NEXUS_OPENCODE_BRIDGE_URL"));

        let merged: Value =
            serde_json::from_str(&std::fs::read_to_string(&oc_json).unwrap()).unwrap();
        assert_eq!(merged["model"], "claude-sonnet-4-5");
        assert!(merged["mcp"]["existing"].is_object());
        assert_eq!(merged["mcp"]["nexus-bus"]["type"], "local");
        assert_eq!(
            merged["mcp"]["nexus-bus"]["command"][0],
            "/usr/local/bin/nexus"
        );
    }

    #[test]
    fn install_codex_merges_session_start_hook_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let hooks_json = dir.path().join("hooks.json");
        std::fs::write(
            &hooks_json,
            r#"{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"echo existing"}]}]}}"#,
        )
        .unwrap();

        let args = InstallArgs {
            app: DesktopApp::Codex,
            name: "desk-cx".into(),
            project: "default".into(),
            client_key: Some("desktop:codex:desk-cx".into()),
            config_dir: Some(dir.path().to_path_buf()),
            directory: None,
            nexus_bin: Some("/usr/local/bin/nexus".into()),
            dry_run: false,
        };
        install_desktop_config(&args).unwrap();
        // Second call must be idempotent (no duplicate hook entry).
        install_desktop_config(&args).unwrap();

        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&hooks_json).unwrap()).unwrap();
        let list = parsed["hooks"]["SessionStart"].as_array().unwrap();
        assert_eq!(list.len(), 2, "existing hook + single nexus hook: {parsed}");
    }

    #[test]
    fn install_codex_dedup_does_not_false_match_client_key_prefix_or_other_flag() {
        let dir = tempfile::tempdir().unwrap();
        let hooks_json = dir.path().join("hooks.json");
        // Pre-existing hooks:
        // 1) A different agent whose client_key has `mcp:desk-cx` as a prefix (`mcp:desk-cx-2`).
        // 2) A different agent whose `--as` happens to contain `mcp:desk-cx`, with a different `--client-key`.
        std::fs::write(
            &hooks_json,
            r#"{"hooks":{"SessionStart":[
                {"hooks":[{"type":"command","command":"'/usr/local/bin/nexus' desktop codex-session-start --as 'desk-cx-2' --project 'default' --client-key 'mcp:desk-cx-2'"}]},
                {"hooks":[{"type":"command","command":"'/usr/local/bin/nexus' desktop codex-session-start --as 'mcp:desk-cx' --project 'default' --client-key 'mcp:other'"}]}
            ]}}"#,
        )
        .unwrap();

        let args = InstallArgs {
            app: DesktopApp::Codex,
            name: "desk-cx".into(),
            project: "default".into(),
            client_key: Some("mcp:desk-cx".into()),
            config_dir: Some(dir.path().to_path_buf()),
            directory: None,
            nexus_bin: Some("/usr/local/bin/nexus".into()),
            dry_run: false,
        };
        install_desktop_config(&args).unwrap();
        // Second call for the same exact client_key must still be idempotent.
        install_desktop_config(&args).unwrap();

        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&hooks_json).unwrap()).unwrap();
        let list = parsed["hooks"]["SessionStart"].as_array().unwrap();
        assert_eq!(
            list.len(),
            3,
            "must add hook for exact client_key 'mcp:desk-cx' without false-matching prefix or --as: {parsed}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn push_via_codex_app_server_does_not_deadlock_on_large_stderr_output() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let fake_codex = dir.path().join("fake-codex.sh");
        // Emit 256 KiB (> OS pipe buffer) to stderr before responding on stdout.
        std::fs::write(
            &fake_codex,
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             python3 -c 'import sys; sys.stderr.write(\"X\" * 262144); sys.stderr.flush()'\n\
             while IFS= read -r line; do\n\
               case \"$line\" in\n\
                 *'\"id\":1'*) echo '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}' ;;\n\
                 *'\"id\":2'*) echo '{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"thread\":{\"id\":\"t1\"}}}' ;;\n\
                 *'\"id\":3'*) echo '{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"turn\":{\"id\":\"turn_1\"}}}' ; break ;;\n\
               esac\n\
             done\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_codex, std::fs::Permissions::from_mode(0o755)).unwrap();

        let res = tokio::time::timeout(
            Duration::from_secs(3),
            push_via_codex_app_server(fake_codex.to_str().unwrap(), "t1", "hello", None),
        )
        .await;
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => panic!("push_via_codex_app_server returned error: {e}"),
            Err(_) => panic!("push_via_codex_app_server deadlocked on stderr pipe buffer"),
        }
    }

    #[test]
    fn install_claude_desktop_preserves_existing_mcp_servers() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("claude_desktop_config.json");
        std::fs::write(&cfg, r#"{"mcpServers":{"other":{"command":"foo"}}}"#).unwrap();

        let summary = install_desktop_config(&InstallArgs {
            app: DesktopApp::ClaudeDesktop,
            name: "desk-cl".into(),
            project: "default".into(),
            client_key: None,
            config_dir: Some(dir.path().to_path_buf()),
            directory: None,
            nexus_bin: Some("/usr/local/bin/nexus".into()),
            dry_run: false,
        })
        .unwrap();

        assert_eq!(
            summary.push_mode,
            "watcher_fallback_desktop_or_cli_channels"
        );
        let parsed: Value = serde_json::from_str(&std::fs::read_to_string(&cfg).unwrap()).unwrap();
        assert!(parsed["mcpServers"]["other"].is_object());
        assert_eq!(
            parsed["mcpServers"]["nexus-bus"]["command"],
            "/usr/local/bin/nexus"
        );
    }
}
