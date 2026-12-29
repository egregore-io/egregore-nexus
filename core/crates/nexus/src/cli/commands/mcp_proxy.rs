//! `nexus mcp-proxy` — stdio-to-Streamable-HTTP MCP proxy (MCP 2025-03-26).
//!
//! Bridges a harness stdio MCP transport (`Content-Length` or newline-delimited JSON) to the
//! local Nexus MCP Hub Streamable HTTP endpoint (`http://127.0.0.1:4102/mcp` by default).
//!
//! Security invariants:
//! - Accepts ONLY loopback `http://` hub URLs.
//! - Never accepts a `--token` CLI flag (`argv` must never contain bearer credentials).
//! - Reads the bearer token from `--token-fd` (Unix, `fd > 2`, read once and closed) or
//!   `NEXUS_MCP_TOKEN`, and redacts it from all logs and JSON-RPC error responses.

use std::error::Error as StdError;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Args;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::{Client, Error as HyperClientError};
use hyper_util::rt::TokioExecutor;
use nexus_common::{
    is_loopback_http_url, DEFAULT_MCP_HUB_URL, NEXUS_MCP_TOKEN_ENV, NEXUS_MCP_URL_ENV,
};
use serde_json::{json, Value};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::sync::{watch, Mutex as AsyncMutex, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const HEADER_MCP_PROTOCOL_VERSION: &str = "MCP-Protocol-Version";
const HEADER_MCP_SESSION_ID: &str = "Mcp-Session-Id";
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 1024 * 1024;
const MAX_TOKEN_BYTES: usize = 8 * 1024;
const MAX_IN_FLIGHT_REQUESTS: usize = 32;
const MAX_IN_FLIGHT_CONTROL: usize = 64;
const EOF_DRAIN_TIMEOUT: Duration = Duration::from_millis(150);
const SHUTDOWN_ABORT_TIMEOUT: Duration = Duration::from_millis(250);
const SSE_TEARDOWN_TIMEOUT: Duration = Duration::from_millis(250);
const STDOUT_FLUSH_TIMEOUT: Duration = Duration::from_millis(200);
const DIRECT_STDOUT_WRITE_TIMEOUT: Duration = Duration::from_millis(250);
const DIRECT_STDOUT_STALLED_TIMEOUT: Duration = Duration::from_millis(5);
const DIRECT_EOF_GRACE: Duration = Duration::from_millis(20);
const RETRY_BACKOFFS: [Duration; 3] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(750),
];
const DELETE_TIMEOUT: Duration = Duration::from_secs(1);
const SSE_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const SSE_MAX_BACKOFF: Duration = Duration::from_secs(2);

const JSONRPC_PARSE_ERROR: i32 = -32700;
const JSONRPC_INTERNAL_ERROR: i32 = -32603;
const JSONRPC_TRANSPORT_ERROR: i32 = -32000;
const JSONRPC_UNAUTHORIZED_ERROR: i32 = -32003;

type HttpClient = Client<HttpConnector, Full<Bytes>>;

/// `nexus mcp-proxy [--url <URL>] [--token-fd <FD>]`.
#[derive(Args, Debug)]
pub struct McpProxyArgs {
    /// Loopback Streamable HTTP MCP endpoint (defaults to NEXUS_MCP_URL or http://127.0.0.1:4102/mcp).
    #[arg(long)]
    pub url: Option<String>,
    /// Read bearer token once from an inherited file descriptor (> 2) instead of NEXUS_MCP_TOKEN.
    #[arg(long = "token-fd", value_name = "FD")]
    pub token_fd: Option<i32>,
}

/// Which stdio framing the peer is using.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Framing {
    Newline,
    ContentLength,
}

/// Resolve and validate the target MCP Hub URL from CLI flag, `NEXUS_MCP_URL`, or default.
pub fn resolve_url(url_arg: Option<&str>) -> Result<String, String> {
    let raw = match url_arg {
        Some(v) => v.trim().to_string(),
        None => std::env::var(NEXUS_MCP_URL_ENV)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_MCP_HUB_URL.to_string()),
    };
    if !is_loopback_http_url(&raw) {
        return Err(format!(
            "MCP hub URL must be a loopback http:// endpoint, got {raw:?}"
        ));
    }
    Ok(raw)
}

/// Resolve and validate the bearer token from `--token-fd` or `NEXUS_MCP_TOKEN`.
pub fn resolve_token(token_fd: Option<i32>) -> Result<String, String> {
    match token_fd {
        Some(fd) => resolve_token_from_fd(fd),
        None => {
            let raw = std::env::var(NEXUS_MCP_TOKEN_ENV).map_err(|_| {
                format!(
                    "missing {NEXUS_MCP_TOKEN_ENV} environment variable and no --token-fd provided"
                )
            })?;
            validate_bearer_token(&raw)
        }
    }
}

/// Read a bearer token once from an inherited file descriptor (`fd > 2`) and close it.
#[cfg(unix)]
pub fn resolve_token_from_fd(fd: i32) -> Result<String, String> {
    use std::io::Read as _;
    use std::os::unix::io::FromRawFd;

    if fd <= 2 {
        return Err(format!(
            "invalid --token-fd {fd}: file descriptor must be greater than 2"
        ));
    }
    // SAFETY: Caller passes an inherited descriptor (> 2) meant to be read once and closed.
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let mut buf = Vec::new();
    let mut limited = file.take((MAX_TOKEN_BYTES + 1) as u64);
    limited
        .read_to_end(&mut buf)
        .map_err(|err| format!("failed reading --token-fd {fd}: {err}"))?;
    drop(limited);
    if buf.len() > MAX_TOKEN_BYTES {
        return Err(format!(
            "bearer token from --token-fd {fd} exceeds {MAX_TOKEN_BYTES} bytes"
        ));
    }
    let raw = String::from_utf8(buf)
        .map_err(|_| format!("bearer token from --token-fd {fd} is not valid UTF-8"))?;
    validate_bearer_token(&raw)
}

/// Reject `--token-fd` on non-Unix targets with an explicit error.
#[cfg(not(unix))]
pub fn resolve_token_from_fd(_fd: i32) -> Result<String, String> {
    Err("--token-fd is only supported on Unix platforms".into())
}

fn validate_bearer_token(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MCP hub bearer token must not be empty".into());
    }
    if trimmed.len() > MAX_TOKEN_BYTES {
        return Err(format!(
            "MCP hub bearer token exceeds {MAX_TOKEN_BYTES} bytes"
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(
            "MCP hub bearer token contains invalid whitespace or control characters".into(),
        );
    }
    Ok(trimmed.to_string())
}

/// Run `nexus mcp-proxy` using process stdio and OS termination signals.
pub async fn run_mcp_proxy(args: McpProxyArgs) -> ExitCode {
    let url = match resolve_url(args.url.as_deref()) {
        Ok(url) => url,
        Err(message) => {
            eprintln!("error: {message}");
            return ExitCode::from(64);
        }
    };
    let token = match resolve_token(args.token_fd) {
        Ok(token) => token,
        Err(message) => {
            eprintln!("error: {message}");
            return ExitCode::from(64);
        }
    };

    let shutdown = CancellationToken::new();
    spawn_shutdown_signal_listener(shutdown.clone());

    let stdin = BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    run_mcp_proxy_io(url, token, stdin, stdout, shutdown).await
}

fn spawn_shutdown_signal_listener(shutdown: CancellationToken) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = signal(SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    match sigterm.as_mut() {
                        Some(s) => { s.recv().await; }
                        None => std::future::pending::<()>().await,
                    }
                } => {}
                _ = shutdown.cancelled() => return,
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = shutdown.cancelled() => return,
            }
        }
        shutdown.cancel();
    });
}

/// Testable end-to-end stdio proxy loop over arbitrary buffered `stdin` and `stdout` streams.
pub async fn run_mcp_proxy_io<R, W>(
    url: String,
    token: String,
    mut stdin: R,
    stdout: W,
    shutdown: CancellationToken,
) -> ExitCode
where
    R: AsyncBufRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send + 'static,
{
    if !is_loopback_http_url(&url) {
        eprintln!("error: MCP hub URL must be a loopback http:// endpoint");
        return ExitCode::from(64);
    }
    let token = match validate_bearer_token(&token) {
        Ok(t) => t,
        Err(message) => {
            eprintln!("error: {message}");
            return ExitCode::from(64);
        }
    };

    let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    let stdout = Arc::new(AsyncMutex::new(stdout));
    let framing_state = Arc::new(Mutex::new(Framing::Newline));
    let (session_tx, session_rx) = watch::channel::<Option<String>>(None);
    let sse_shutdown = shutdown.child_token();
    let inflight_cancel = shutdown.child_token();

    let session = Arc::new(SessionCoordinator {
        state: Mutex::new((0, None)),
        session_tx,
        session_rx,
        cached_initialize: Mutex::new(None),
        cached_initialized: Mutex::new(None),
        recovery_lock: AsyncMutex::new(()),
        sse_shutdown: sse_shutdown.clone(),
        sse_task: Mutex::new(None),
    });

    let ctx = Arc::new(ProxyContext {
        url,
        token,
        client,
        stdout,
        framing_state,
        inflight_cancel: inflight_cancel.clone(),
        stdout_failed: AtomicBool::new(false),
        session,
    });

    let work_semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT_REQUESTS));
    let control_semaphore = Arc::new(Semaphore::new(MAX_IN_FLIGHT_CONTROL));
    let mut in_flight: JoinSet<()> = JoinSet::new();
    let mut exit_code = ExitCode::SUCCESS;
    let mut saw_eof = false;
    let mut direct_stdout_stalled = false;

    loop {
        while let Some(res) = in_flight.try_join_next() {
            let _ = res;
        }
        if ctx.stdout_failed.load(Ordering::Acquire) {
            exit_code = ExitCode::from(1);
            break;
        }

        let next = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            res = read_framed_message(&mut stdin) => res,
        };

        let (msg_bytes, framing) = match next {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                saw_eof = true;
                break;
            }
            Err(err) => {
                let msg = redact_token(&format!("framing error: {err}"), &ctx.token);
                let err_resp = json_rpc_error(Value::Null, JSONRPC_INTERNAL_ERROR, &msg);
                let _ = tokio::time::timeout(
                    DIRECT_STDOUT_WRITE_TIMEOUT,
                    write_framed_value_cancellable(
                        &ctx.stdout,
                        &err_resp,
                        Framing::Newline,
                        &shutdown,
                    ),
                )
                .await;
                if !shutdown.is_cancelled() {
                    exit_code = ExitCode::from(1);
                }
                break;
            }
        };

        {
            let mut guard = ctx.framing_state.lock().unwrap_or_else(|p| p.into_inner());
            *guard = framing;
        }

        let parsed: Value = match serde_json::from_slice(&msg_bytes) {
            Ok(v) => v,
            Err(err) => {
                let msg = redact_token(&format!("invalid JSON: {err}"), &ctx.token);
                let err_resp = json_rpc_error(Value::Null, JSONRPC_PARSE_ERROR, &msg);
                let timeout = if direct_stdout_stalled {
                    DIRECT_STDOUT_STALLED_TIMEOUT
                } else {
                    DIRECT_STDOUT_WRITE_TIMEOUT
                };
                match write_direct_reader_value(
                    &mut stdin,
                    &ctx.stdout,
                    &err_resp,
                    framing,
                    &shutdown,
                    timeout,
                )
                .await
                {
                    DirectWriteOutcome::Written => {
                        direct_stdout_stalled = false;
                        continue;
                    }
                    DirectWriteOutcome::TimedOut => {
                        direct_stdout_stalled = true;
                        tracing::warn!(
                            "MCP proxy direct parse-error reply timed out on full stdout; returning to reader loop"
                        );
                        continue;
                    }
                    DirectWriteOutcome::StdinEof => {
                        saw_eof = true;
                        break;
                    }
                    DirectWriteOutcome::Cancelled => break,
                    DirectWriteOutcome::IoError => {
                        exit_code = ExitCode::from(1);
                        break;
                    }
                }
            }
        };

        let method = parsed.get("method").and_then(Value::as_str);
        if method == Some("initialize") {
            ctx.session.set_cached_initialize(msg_bytes.clone());
        } else if method == Some("notifications/initialized") {
            ctx.session.set_cached_initialized(msg_bytes.clone());
        }

        if matches!(method, Some("initialize" | "notifications/initialized")) {
            // Keep handshake serialized before concurrent dispatch while staying shutdown-aware
            // and bounding direct stdout writes so an unread pipe cannot hide subsequent EOF.
            if ctx
                .handle_inbound_message(
                    msg_bytes,
                    parsed,
                    framing,
                    Some(DIRECT_STDOUT_WRITE_TIMEOUT),
                )
                .await
                .is_err()
            {
                exit_code = ExitCode::from(1);
                break;
            }
            if shutdown.is_cancelled() {
                break;
            }
            continue;
        }

        // Control-plane frames (client JSON-RPC responses with no `method`, plus
        // `notifications/cancelled`) use an independent bounded semaphore with non-blocking
        // admission so neither full work capacity (32 held calls) nor stalled upstream control
        // POSTs (64 held controls) can ever block the sole stdin reader or unread EOF.
        let is_control = method.is_none() || method == Some("notifications/cancelled");
        let permit = if is_control {
            while let Some(res) = in_flight.try_join_next() {
                let _ = res;
            }
            match control_semaphore.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => {
                    tracing::warn!(
                        limit = MAX_IN_FLIGHT_CONTROL,
                        method = method.unwrap_or("<client-response>"),
                        "MCP proxy control-plane concurrency limit exceeded; dropping saturated control frame so reader and EOF stay unblocked"
                    );
                    continue;
                }
            }
        } else {
            // Non-blocking work admission: never block the single stdin reader on full work
            // capacity so subsequent client responses, cancellations, and EOF always advance.
            while let Some(res) = in_flight.try_join_next() {
                let _ = res;
            }
            match work_semaphore.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => {
                    if let Some(id) = parsed.get("id").filter(|v| !v.is_null()).cloned() {
                        let err_resp = json_rpc_error(
                            id,
                            JSONRPC_TRANSPORT_ERROR,
                            &format!(
                                "MCP proxy concurrency limit ({MAX_IN_FLIGHT_REQUESTS}) exceeded; retry after in-flight requests complete"
                            ),
                        );
                        let timeout = if direct_stdout_stalled {
                            DIRECT_STDOUT_STALLED_TIMEOUT
                        } else {
                            DIRECT_STDOUT_WRITE_TIMEOUT
                        };
                        match write_direct_reader_value(
                            &mut stdin,
                            &ctx.stdout,
                            &err_resp,
                            framing,
                            &shutdown,
                            timeout,
                        )
                        .await
                        {
                            DirectWriteOutcome::Written => {
                                direct_stdout_stalled = false;
                            }
                            DirectWriteOutcome::TimedOut => {
                                direct_stdout_stalled = true;
                                tracing::warn!(
                                    "MCP proxy direct overload reply timed out on full stdout; returning to reader loop"
                                );
                            }
                            DirectWriteOutcome::StdinEof => {
                                saw_eof = true;
                                break;
                            }
                            DirectWriteOutcome::Cancelled => break,
                            DirectWriteOutcome::IoError => {
                                exit_code = ExitCode::from(1);
                                break;
                            }
                        }
                    }
                    continue;
                }
            }
        };

        let task_ctx = Arc::clone(&ctx);
        in_flight.spawn(async move {
            let _permit = permit;
            if task_ctx
                .handle_inbound_message(msg_bytes, parsed, framing, None)
                .await
                .is_err()
            {
                task_ctx.stdout_failed.store(true, Ordering::Release);
            }
        });
    }

    // Drain naturally finishing tasks briefly on EOF, then cancel and abort held requests.
    if saw_eof && !shutdown.is_cancelled() && !in_flight.is_empty() {
        let drain_sleep = tokio::time::sleep(EOF_DRAIN_TIMEOUT);
        tokio::pin!(drain_sleep);
        while !in_flight.is_empty() {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = &mut drain_sleep => break,
                res = in_flight.join_next() => {
                    if res.is_none() {
                        break;
                    }
                }
            }
        }
    }

    inflight_cancel.cancel();
    if !in_flight.is_empty() {
        if saw_eof && !shutdown.is_cancelled() {
            in_flight.abort_all();
            let _ = tokio::time::timeout(Duration::from_millis(50), async {
                while in_flight.join_next().await.is_some() {}
            })
            .await;
        } else {
            let _ = tokio::time::timeout(SHUTDOWN_ABORT_TIMEOUT, async {
                while in_flight.join_next().await.is_some() {}
            })
            .await;
            if !in_flight.is_empty() {
                in_flight.abort_all();
                let _ = tokio::time::timeout(Duration::from_millis(50), async {
                    while in_flight.join_next().await.is_some() {}
                })
                .await;
            }
        }
    }

    if ctx.stdout_failed.load(Ordering::Acquire) {
        exit_code = ExitCode::from(1);
    }

    // Teardown: stop background SSE listener (aborting on timeout so no detached writer can
    // retain the stdout mutex), send best-effort DELETE, and bound final stdout flush.
    sse_shutdown.cancel();
    let sse_handle = ctx
        .session
        .sse_task
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    if let Some(mut handle) = sse_handle {
        if tokio::time::timeout(SSE_TEARDOWN_TIMEOUT, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = tokio::time::timeout(Duration::from_millis(50), handle).await;
        }
    }

    let current_sid = ctx.session.current_session_id();
    if let Some(sid) = current_sid {
        let _ = tokio::time::timeout(
            DELETE_TIMEOUT,
            send_delete_session(&ctx.client, &ctx.url, &ctx.token, &sid),
        )
        .await;
    }

    let _ = tokio::time::timeout(STDOUT_FLUSH_TIMEOUT, async {
        let mut out = ctx.stdout.lock().await;
        let _ = out.flush().await;
    })
    .await;
    exit_code
}

struct SessionCoordinator {
    state: Mutex<(u64, Option<String>)>,
    session_tx: watch::Sender<Option<String>>,
    session_rx: watch::Receiver<Option<String>>,
    cached_initialize: Mutex<Option<Vec<u8>>>,
    cached_initialized: Mutex<Option<Vec<u8>>>,
    recovery_lock: AsyncMutex<()>,
    sse_shutdown: CancellationToken,
    sse_task: Mutex<Option<JoinHandle<()>>>,
}

impl SessionCoordinator {
    fn snapshot(&self) -> (u64, Option<String>) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn current_session_id(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .1
            .clone()
    }

    fn set_session_id(&self, sid: String) {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if guard.1.as_deref() != Some(sid.as_str()) {
            guard.0 = guard.0.saturating_add(1);
            guard.1 = Some(sid.clone());
            let _ = self.session_tx.send(Some(sid));
        }
    }

    fn publish_recovered_session(&self, sid: Option<String>) {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        guard.0 = guard.0.saturating_add(1);
        guard.1 = sid.clone();
        let _ = self.session_tx.send(sid);
    }

    fn clear_session_id(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        guard.1 = None;
        let _ = self.session_tx.send(None);
    }

    fn set_cached_initialize(&self, bytes: Vec<u8>) {
        *self
            .cached_initialize
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(bytes);
    }

    fn cached_initialize(&self) -> Option<Vec<u8>> {
        self.cached_initialize
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn has_cached_initialize(&self) -> bool {
        self.cached_initialize
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    fn set_cached_initialized(&self, bytes: Vec<u8>) {
        *self
            .cached_initialized
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(bytes);
    }

    fn cached_initialized(&self) -> Option<Vec<u8>> {
        self.cached_initialized
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

struct ProxyContext<W> {
    url: String,
    token: String,
    client: HttpClient,
    stdout: Arc<AsyncMutex<W>>,
    framing_state: Arc<Mutex<Framing>>,
    inflight_cancel: CancellationToken,
    stdout_failed: AtomicBool,
    session: Arc<SessionCoordinator>,
}

impl<W: AsyncWrite + Unpin + Send + 'static> ProxyContext<W> {
    async fn write_stdout(
        &self,
        value: &Value,
        framing: Framing,
        write_timeout: Option<Duration>,
    ) -> Result<(), ()> {
        let res = match write_timeout {
            Some(limit) => match tokio::time::timeout(
                limit,
                write_framed_value_cancellable(&self.stdout, value, framing, &self.inflight_cancel),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => {
                    tracing::warn!(
                        timeout_ms = limit.as_millis() as u64,
                        "MCP proxy direct handshake stdout write timed out on full pipe; returning to reader loop"
                    );
                    return Ok(());
                }
            },
            None => {
                write_framed_value_cancellable(&self.stdout, value, framing, &self.inflight_cancel)
                    .await
            }
        };
        match res {
            Ok(()) | Err(StdoutWriteError::Cancelled) => Ok(()),
            Err(StdoutWriteError::Io(_)) => Err(()),
        }
    }

    async fn handle_inbound_message(
        &self,
        msg_bytes: Vec<u8>,
        parsed: Value,
        framing: Framing,
        write_timeout: Option<Duration>,
    ) -> Result<(), ()> {
        let method = parsed
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Only JSON-RPC requests (which carry a `method` and non-null `id`) expect responses.
        // Client JSON-RPC responses (no `method`, only `id` + `result`|`error`) must not emit
        // synthetic error replies back to stdout.
        let request_id = if method.is_some() {
            parsed.get("id").filter(|v| !v.is_null()).cloned()
        } else {
            None
        };

        let is_initialize = method.as_deref() == Some("initialize");
        let is_side_effecting = method.as_deref() == Some("tools/call");
        let resp = match self
            .post_with_retry(&msg_bytes, is_initialize, is_side_effecting)
            .await
        {
            Ok(resp) => resp,
            Err(PostRetryError::Cancelled) => return Ok(()),
            Err(PostRetryError::Message(err_msg)) => {
                if let Some(id) = request_id {
                    let err_resp = json_rpc_error(id, JSONRPC_TRANSPORT_ERROR, &err_msg);
                    self.write_stdout(&err_resp, framing, write_timeout).await?;
                }
                return Ok(());
            }
        };

        self.handle_post_response(resp, is_initialize, request_id, framing, write_timeout)
            .await
    }

    async fn post_with_retry(
        &self,
        msg_bytes: &[u8],
        is_initialize: bool,
        is_side_effecting: bool,
    ) -> Result<Response<Incoming>, PostRetryError> {
        let (mut seen_epoch, mut initial_sid) = self.session.snapshot();
        // If session recovery is currently in progress (or a previous uncertain disconnect cleared
        // the session ID), serialize behind `recovery_lock` so no concurrent first POST fires on a
        // half-initialized session before `notifications/initialized` completes.
        if !is_initialize && initial_sid.is_none() && self.session.has_cached_initialize() {
            let guard = tokio::select! {
                biased;
                _ = self.inflight_cancel.cancelled() => return Err(PostRetryError::Cancelled),
                g = self.session.recovery_lock.lock() => g,
            };
            let (cur_epoch, cur_sid) = self.session.snapshot();
            if cur_sid.is_some() {
                seen_epoch = cur_epoch;
                initial_sid = cur_sid;
                drop(guard);
            } else {
                drop(guard);
                return self
                    .recover_and_retry(seen_epoch, is_initialize, msg_bytes, true, None)
                    .await;
            }
        }
        match send_post_cancellable(
            &self.client,
            &self.url,
            &self.token,
            initial_sid.as_deref(),
            msg_bytes,
            &self.inflight_cancel,
        )
        .await
        {
            Ok(resp)
                if resp.status() == StatusCode::NOT_FOUND
                    && !is_initialize
                    && initial_sid.is_some()
                    && self.session.has_cached_initialize() =>
            {
                // MCP 2025-03-26: HTTP 404 on an active session indicates the hub expired or
                // restarted and dropped the session ID BEFORE executing the request; safe to
                // re-initialize and replay once.
                let _ = collect_body_bounded(
                    resp.into_body(),
                    MAX_ERROR_BODY_BYTES,
                    &self.inflight_cancel,
                )
                .await;
                if self.inflight_cancel.is_cancelled() {
                    return Err(PostRetryError::Cancelled);
                }
                self.recover_and_retry(seen_epoch, is_initialize, msg_bytes, true, None)
                    .await
            }
            Ok(resp) => Ok(resp),
            Err(PostSendError::Cancelled) => Err(PostRetryError::Cancelled),
            Err(PostSendError::Http(err)) if !is_transient_transport_error(&err) => {
                Err(PostRetryError::Message(redact_token(
                    &format!("MCP hub request failed: {err}"),
                    &self.token,
                )))
            }
            Err(PostSendError::Http(err)) if is_side_effecting && !err.is_connect() => {
                // TCP connect succeeded before disconnect: a side-effecting `tools/call` may have
                // already been accepted and applied by the hub. Never replay it blindly under a
                // fresh `Mcp-Session-Id`; clear stale session state for future calls and report an
                // explicit uncertain-outcome error.
                self.session.clear_session_id();
                Err(PostRetryError::Message(redact_token(
                    &format!(
                        "MCP hub disconnected after sending tools/call; outcome is uncertain and request was not replayed: {err}"
                    ),
                    &self.token,
                )))
            }
            Err(PostSendError::Http(err)) => {
                let initial_err = redact_token(&format!("MCP hub unreachable: {err}"), &self.token);
                self.recover_and_retry(
                    seen_epoch,
                    is_initialize,
                    msg_bytes,
                    false,
                    Some(initial_err),
                )
                .await
            }
        }
    }

    async fn recover_and_retry(
        &self,
        seen_epoch: u64,
        is_initialize: bool,
        msg_bytes: &[u8],
        immediate_404_replay: bool,
        initial_err: Option<String>,
    ) -> Result<Response<Incoming>, PostRetryError> {
        let guard = tokio::select! {
            biased;
            _ = self.inflight_cancel.cancelled() => return Err(PostRetryError::Cancelled),
            g = self.session.recovery_lock.lock() => g,
        };

        let (cur_epoch, cur_sid) = self.session.snapshot();
        if cur_epoch != seen_epoch {
            // Another worker already completed session recovery; retry immediately with new SID.
            drop(guard);
            return self.retry_post_once(cur_sid.as_deref(), msg_bytes).await;
        }

        let mut last_err = initial_err.unwrap_or_else(|| String::from("MCP hub unreachable"));

        if immediate_404_replay {
            match self.replay_initialize_locked().await {
                Ok(()) => {
                    let new_sid = self.session.current_session_id();
                    drop(guard);
                    return self.retry_post_once(new_sid.as_deref(), msg_bytes).await;
                }
                Err(ReplayFailure::Cancelled) => return Err(PostRetryError::Cancelled),
                Err(ReplayFailure::Fatal(msg)) => return Err(PostRetryError::Message(msg)),
                Err(ReplayFailure::Transport(msg)) => {
                    last_err = msg;
                }
            }
        }

        for backoff in RETRY_BACKOFFS {
            tokio::select! {
                biased;
                _ = self.inflight_cancel.cancelled() => return Err(PostRetryError::Cancelled),
                _ = tokio::time::sleep(backoff) => {}
            }

            if !is_initialize && self.session.has_cached_initialize() {
                match self.replay_initialize_locked().await {
                    Ok(()) => {
                        let new_sid = self.session.current_session_id();
                        drop(guard);
                        return self.retry_post_once(new_sid.as_deref(), msg_bytes).await;
                    }
                    Err(ReplayFailure::Cancelled) => return Err(PostRetryError::Cancelled),
                    Err(ReplayFailure::Transport(msg)) => {
                        last_err = msg;
                        continue;
                    }
                    Err(ReplayFailure::Fatal(msg)) => {
                        return Err(PostRetryError::Message(msg));
                    }
                }
            }

            let sid = self.session.current_session_id();
            match send_post_cancellable(
                &self.client,
                &self.url,
                &self.token,
                sid.as_deref(),
                msg_bytes,
                &self.inflight_cancel,
            )
            .await
            {
                Ok(resp) => return Ok(resp),
                Err(PostSendError::Cancelled) => return Err(PostRetryError::Cancelled),
                Err(PostSendError::Http(err)) if is_transient_transport_error(&err) => {
                    last_err = redact_token(&format!("MCP hub unreachable: {err}"), &self.token);
                }
                Err(PostSendError::Http(err)) => {
                    return Err(PostRetryError::Message(redact_token(
                        &format!("MCP hub request failed: {err}"),
                        &self.token,
                    )));
                }
            }
        }

        Err(PostRetryError::Message(last_err))
    }

    async fn retry_post_once(
        &self,
        sid: Option<&str>,
        msg_bytes: &[u8],
    ) -> Result<Response<Incoming>, PostRetryError> {
        match send_post_cancellable(
            &self.client,
            &self.url,
            &self.token,
            sid,
            msg_bytes,
            &self.inflight_cancel,
        )
        .await
        {
            Ok(resp) => Ok(resp),
            Err(PostSendError::Cancelled) => Err(PostRetryError::Cancelled),
            Err(PostSendError::Http(err)) if is_transient_transport_error(&err) => {
                Err(PostRetryError::Message(redact_token(
                    &format!("MCP hub unreachable: {err}"),
                    &self.token,
                )))
            }
            Err(PostSendError::Http(err)) => Err(PostRetryError::Message(redact_token(
                &format!("MCP hub request failed: {err}"),
                &self.token,
            ))),
        }
    }

    async fn replay_initialize_locked(&self) -> Result<(), ReplayFailure> {
        let init_bytes = self
            .session
            .cached_initialize()
            .ok_or_else(|| ReplayFailure::Fatal("missing cached initialize".into()))?;

        // Clear any stale session ID before replaying `initialize`.
        self.session.clear_session_id();

        let init_resp = send_post_cancellable(
            &self.client,
            &self.url,
            &self.token,
            None,
            &init_bytes,
            &self.inflight_cancel,
        )
        .await
        .map_err(|err| match err {
            PostSendError::Cancelled => ReplayFailure::Cancelled,
            PostSendError::Http(http_err) => {
                let msg = redact_token(
                    &format!("MCP hub reconnect failed: {http_err}"),
                    &self.token,
                );
                if is_transient_transport_error(&http_err) {
                    ReplayFailure::Transport(msg)
                } else {
                    ReplayFailure::Fatal(msg)
                }
            }
        })?;

        let status = init_resp.status();
        let new_sid = extract_session_id(init_resp.headers());
        let _ = collect_body_bounded(
            init_resp.into_body(),
            MAX_ERROR_BODY_BYTES,
            &self.inflight_cancel,
        )
        .await;
        if self.inflight_cancel.is_cancelled() {
            return Err(ReplayFailure::Cancelled);
        }
        if !status.is_success() {
            return Err(ReplayFailure::Fatal(format!(
                "MCP hub rejected re-initialization with HTTP {}",
                status.as_u16()
            )));
        }

        // Do not publish `new_sid` to concurrent workers until `notifications/initialized` replay
        // also succeeds so no first POST can race ahead on a half-initialized session.
        if let Some(inited_bytes) = self.session.cached_initialized() {
            let inited_resp = send_post_cancellable(
                &self.client,
                &self.url,
                &self.token,
                new_sid.as_deref(),
                &inited_bytes,
                &self.inflight_cancel,
            )
            .await
            .map_err(|err| match err {
                PostSendError::Cancelled => ReplayFailure::Cancelled,
                PostSendError::Http(http_err) => {
                    let msg = redact_token(
                        &format!("MCP hub reconnect failed: {http_err}"),
                        &self.token,
                    );
                    if is_transient_transport_error(&http_err) {
                        ReplayFailure::Transport(msg)
                    } else {
                        ReplayFailure::Fatal(msg)
                    }
                }
            })?;
            let inited_status = inited_resp.status();
            let _ = collect_body_bounded(
                inited_resp.into_body(),
                MAX_ERROR_BODY_BYTES,
                &self.inflight_cancel,
            )
            .await;
            if self.inflight_cancel.is_cancelled() {
                return Err(ReplayFailure::Cancelled);
            }
            if !inited_status.is_success() && inited_status != StatusCode::ACCEPTED {
                return Err(ReplayFailure::Fatal(format!(
                    "MCP hub rejected notifications/initialized replay with HTTP {}",
                    inited_status.as_u16()
                )));
            }
        }

        self.session.publish_recovered_session(new_sid.clone());
        if new_sid.is_some() {
            self.ensure_sse_listener();
        }
        Ok(())
    }

    async fn handle_post_response(
        &self,
        resp: Response<Incoming>,
        is_initialize: bool,
        request_id: Option<Value>,
        framing: Framing,
        write_timeout: Option<Duration>,
    ) -> Result<(), ()> {
        let status = resp.status();
        let maybe_sid = extract_session_id(resp.headers());
        let is_sse = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));

        if status == StatusCode::ACCEPTED {
            // Drain empty 202 body for HTTP keep-alive hygiene and emit nothing to stdout.
            let _ = collect_body_bounded(
                resp.into_body(),
                MAX_ERROR_BODY_BYTES,
                &self.inflight_cancel,
            )
            .await;
            if let Some(sid) = maybe_sid {
                self.session.set_session_id(sid);
            }
            return Ok(());
        }

        if status.is_success() {
            if let Some(sid) = maybe_sid {
                self.session.set_session_id(sid);
            }
            if is_initialize && self.session.current_session_id().is_some() {
                self.ensure_sse_listener();
            }

            if is_sse {
                self.forward_post_sse_body(resp.into_body(), request_id, framing, write_timeout)
                    .await?;
                return Ok(());
            }

            let body = match collect_body_bounded(
                resp.into_body(),
                MAX_FRAME_BYTES,
                &self.inflight_cancel,
            )
            .await
            {
                Ok(b) => b,
                Err(_) if self.inflight_cancel.is_cancelled() => return Ok(()),
                Err(err) => {
                    if let Some(id) = request_id {
                        let msg =
                            redact_token(&format!("invalid hub response: {err}"), &self.token);
                        let err_resp = json_rpc_error(id, JSONRPC_TRANSPORT_ERROR, &msg);
                        self.write_stdout(&err_resp, framing, write_timeout).await?;
                    }
                    return Ok(());
                }
            };

            let trimmed = trim_ascii_whitespace(&body);
            if trimmed.is_empty() {
                return Ok(());
            }

            match serde_json::from_slice::<Value>(trimmed) {
                Ok(mut val) => {
                    if request_id.is_none() && val.get("method").is_none() {
                        // JSON-RPC 2.0 §4.1 defense-in-depth: never emit an unsolicited reply
                        // (such as an `id: null` error from an older hub) to stdout for a client
                        // notification or client response.
                        return Ok(());
                    }
                    redact_json_value(&mut val, &self.token);
                    self.write_stdout(&val, framing, write_timeout).await?;
                }
                Err(err) => {
                    if let Some(id) = request_id {
                        let msg = redact_token(
                            &format!("hub returned malformed JSON response: {err}"),
                            &self.token,
                        );
                        let err_resp = json_rpc_error(id, JSONRPC_TRANSPORT_ERROR, &msg);
                        self.write_stdout(&err_resp, framing, write_timeout).await?;
                    }
                }
            }
            return Ok(());
        }

        // 4xx / 5xx error path
        let body = collect_body_bounded(
            resp.into_body(),
            MAX_ERROR_BODY_BYTES,
            &self.inflight_cancel,
        )
        .await
        .unwrap_or_default();
        if self.inflight_cancel.is_cancelled() {
            return Ok(());
        }
        if let Ok(mut val) = serde_json::from_slice::<Value>(trim_ascii_whitespace(&body)) {
            if is_json_rpc_error_object(&val) {
                redact_json_value(&mut val, &self.token);
                self.write_stdout(&val, framing, write_timeout).await?;
                return Ok(());
            }
        }

        if let Some(id) = request_id {
            let code = if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                JSONRPC_UNAUTHORIZED_ERROR
            } else {
                JSONRPC_TRANSPORT_ERROR
            };
            let detail = extract_error_summary(&body, &self.token);
            let message = if detail.is_empty() {
                format!("MCP hub returned HTTP {}", status.as_u16())
            } else {
                format!("MCP hub returned HTTP {}: {detail}", status.as_u16())
            };
            let err_resp = json_rpc_error(id, code, &message);
            self.write_stdout(&err_resp, framing, write_timeout).await?;
        }
        Ok(())
    }

    async fn forward_post_sse_body(
        &self,
        mut body: Incoming,
        request_id: Option<Value>,
        framing: Framing,
        write_timeout: Option<Duration>,
    ) -> Result<(), ()> {
        let mut parser = SseParser::new();
        let mut response_emitted = false;
        let mut stream_err: Option<String> = None;

        loop {
            let next_frame = tokio::select! {
                biased;
                _ = self.inflight_cancel.cancelled() => return Ok(()),
                frame = body.frame() => frame,
            };

            let Some(frame_res) = next_frame else {
                break;
            };

            let frame = match frame_res {
                Ok(f) => f,
                Err(err) => {
                    stream_err = Some(redact_token(
                        &format!("MCP hub SSE stream failed: {err}"),
                        &self.token,
                    ));
                    break;
                }
            };

            if let Ok(data) = frame.into_data() {
                match parser.push(&data) {
                    Ok(events) => {
                        for event_payload in events {
                            if self
                                .emit_sse_payload(
                                    &event_payload,
                                    request_id.as_ref(),
                                    framing,
                                    write_timeout,
                                )
                                .await?
                            {
                                response_emitted = true;
                            }
                        }
                    }
                    Err(err) => {
                        stream_err = Some(err.to_string());
                        break;
                    }
                }
            }
        }

        if stream_err.is_none() {
            match parser.finish() {
                Ok(Some(trailing)) => {
                    if self
                        .emit_sse_payload(&trailing, request_id.as_ref(), framing, write_timeout)
                        .await?
                    {
                        response_emitted = true;
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    stream_err = Some(err.to_string());
                }
            }
        }

        if !response_emitted && !self.inflight_cancel.is_cancelled() {
            if let Some(id) = request_id {
                let msg = redact_token(
                    stream_err
                        .as_deref()
                        .unwrap_or("MCP hub closed SSE stream without delivering a response"),
                    &self.token,
                );
                let err_resp = json_rpc_error(id, JSONRPC_TRANSPORT_ERROR, &msg);
                self.write_stdout(&err_resp, framing, write_timeout).await?;
            }
        }

        Ok(())
    }

    async fn emit_sse_payload(
        &self,
        payload: &str,
        request_id: Option<&Value>,
        framing: Framing,
        write_timeout: Option<Duration>,
    ) -> Result<bool, ()> {
        let trimmed = payload.trim();
        if trimmed.is_empty() {
            return Ok(false);
        }
        if let Ok(mut val) = serde_json::from_str::<Value>(trimmed) {
            let is_matching_response =
                request_id.is_some_and(|expected_id| matches_jsonrpc_response(&val, expected_id));
            redact_json_value(&mut val, &self.token);
            self.write_stdout(&val, framing, write_timeout).await?;
            return Ok(is_matching_response);
        }
        Ok(false)
    }

    fn ensure_sse_listener(&self) {
        let mut guard = self
            .session
            .sse_task
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if guard.is_some() {
            return;
        }
        let client = self.client.clone();
        let url = self.url.clone();
        let token = self.token.clone();
        let stdout = self.stdout.clone();
        let framing_state = self.framing_state.clone();
        let session_rx = self.session.session_rx.clone();
        let shutdown = self.session.sse_shutdown.clone();

        *guard = Some(tokio::spawn(async move {
            run_sse_listener(
                client,
                url,
                token,
                stdout,
                framing_state,
                session_rx,
                shutdown,
            )
            .await;
        }));
    }
}

enum PostSendError {
    Cancelled,
    Http(HyperClientError),
}

enum PostRetryError {
    Cancelled,
    Message(String),
}

enum ReplayFailure {
    Cancelled,
    Transport(String),
    Fatal(String),
}

async fn run_sse_listener<W: AsyncWrite + Unpin + Send>(
    client: HttpClient,
    url: String,
    token: String,
    stdout: Arc<AsyncMutex<W>>,
    framing_state: Arc<Mutex<Framing>>,
    mut session_rx: watch::Receiver<Option<String>>,
    shutdown: CancellationToken,
) {
    let mut backoff = SSE_INITIAL_BACKOFF;

    loop {
        if shutdown.is_cancelled() {
            return;
        }

        let sid = session_rx.borrow_and_update().clone();
        let Some(sid) = sid else {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                res = session_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                    continue;
                }
            }
        };

        let resp = tokio::select! {
            _ = shutdown.cancelled() => return,
            res = session_rx.changed() => {
                if res.is_err() {
                    return;
                }
                continue;
            }
            res = send_sse_get(&client, &url, &token, &sid) => res,
        };

        let mut should_backoff = true;
        match resp {
            Ok(response) => {
                let status = response.status();
                if status == StatusCode::METHOD_NOT_ALLOWED {
                    return;
                }
                if status.is_success() {
                    backoff = SSE_INITIAL_BACKOFF;
                    let mut body = response.into_body();
                    let mut parser = SseParser::new();
                    loop {
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            res = session_rx.changed() => {
                                if res.is_err() {
                                    return;
                                }
                                should_backoff = false;
                                break;
                            }
                            frame = body.frame() => {
                                match frame {
                                    Some(Ok(frame)) => {
                                        if let Ok(data) = frame.into_data() {
                                            let Ok(events) = parser.push(&data) else {
                                                break;
                                            };
                                            for event_payload in events {
                                                let trimmed = event_payload.trim();
                                                if trimmed.is_empty() {
                                                    continue;
                                                }
                                                if let Ok(mut val) = serde_json::from_str::<Value>(trimmed) {
                                                    redact_json_value(&mut val, &token);
                                                    let framing = *framing_state
                                                        .lock()
                                                        .unwrap_or_else(|p| p.into_inner());
                                                    if write_framed_value_cancellable(
                                                        &stdout,
                                                        &val,
                                                        framing,
                                                        &shutdown,
                                                    )
                                                    .await
                                                    .is_err()
                                                    {
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Some(Err(_)) | None => {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Err(_) => {}
        }

        if !should_backoff {
            continue;
        }

        tokio::select! {
            _ = shutdown.cancelled() => return,
            res = session_rx.changed() => {
                if res.is_err() {
                    return;
                }
            }
            _ = tokio::time::sleep(backoff) => {
                backoff = (backoff * 2).min(SSE_MAX_BACKOFF);
            }
        }
    }
}

async fn send_post_cancellable(
    client: &HttpClient,
    url: &str,
    token: &str,
    session_id: Option<&str>,
    body: &[u8],
    cancel: &CancellationToken,
) -> Result<Response<Incoming>, PostSendError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(PostSendError::Cancelled),
        res = send_post(client, url, token, session_id, body) => res.map_err(PostSendError::Http),
    }
}

async fn send_post(
    client: &HttpClient,
    url: &str,
    token: &str,
    session_id: Option<&str>,
    body: &[u8],
) -> Result<Response<Incoming>, HyperClientError> {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json, text/event-stream")
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(HEADER_MCP_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION);
    if let Some(sid) = session_id {
        builder = builder.header(HEADER_MCP_SESSION_ID, sid);
    }
    let request = builder
        .body(Full::new(Bytes::copy_from_slice(body)))
        .expect("valid POST request");
    client.request(request).await
}

async fn send_sse_get(
    client: &HttpClient,
    url: &str,
    token: &str,
    session_id: &str,
) -> Result<Response<Incoming>, HyperClientError> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(url)
        .header(ACCEPT, "text/event-stream")
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(HEADER_MCP_SESSION_ID, session_id)
        .header(HEADER_MCP_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION)
        .body(Full::new(Bytes::new()))
        .expect("valid GET request");
    client.request(request).await
}

async fn send_delete_session(
    client: &HttpClient,
    url: &str,
    token: &str,
    session_id: &str,
) -> Result<Response<Incoming>, HyperClientError> {
    let request = Request::builder()
        .method(Method::DELETE)
        .uri(url)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(HEADER_MCP_SESSION_ID, session_id)
        .header(HEADER_MCP_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION)
        .body(Full::new(Bytes::new()))
        .expect("valid DELETE request");
    client.request(request).await
}

fn extract_session_id(headers: &hyper::HeaderMap) -> Option<String> {
    headers
        .get(HEADER_MCP_SESSION_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .map(str::to_string)
}

fn is_transient_transport_error(err: &HyperClientError) -> bool {
    if err.is_connect() {
        return true;
    }
    let mut source: Option<&(dyn StdError + 'static)> = Some(err);
    while let Some(cur) = source {
        if let Some(io_err) = cur.downcast_ref::<std::io::Error>() {
            if matches!(
                io_err.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::TimedOut
            ) {
                return true;
            }
        }
        if let Some(hyper_err) = cur.downcast_ref::<hyper::Error>() {
            if hyper_err.is_closed() || hyper_err.is_incomplete_message() || hyper_err.is_timeout()
            {
                return true;
            }
        }
        source = cur.source();
    }
    false
}

async fn collect_body_bounded(
    mut body: Incoming,
    max_bytes: usize,
    cancel: &CancellationToken,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let next_frame = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("MCP proxy shutting down".to_string()),
            frame = body.frame() => frame,
        };
        let Some(frame_res) = next_frame else {
            break;
        };
        let frame = frame_res.map_err(|e| format!("failed reading HTTP body: {e}"))?;
        if let Ok(data) = frame.into_data() {
            if out.len() + data.len() > max_bytes {
                return Err(format!("HTTP response body exceeds {max_bytes} bytes"));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out)
}

struct SseParser {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    data_bytes: usize,
}

impl SseParser {
    fn new() -> Self {
        Self {
            buffer: Vec::new(),
            data_lines: Vec::new(),
            data_bytes: 0,
        }
    }

    fn reset(&mut self) {
        self.buffer.clear();
        self.data_lines.clear();
        self.data_bytes = 0;
    }

    fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>, &'static str> {
        let mut events = Vec::new();
        if self.buffer.len().saturating_add(chunk.len()) > MAX_FRAME_BYTES {
            self.reset();
            return Err("SSE event exceeds maximum frame size");
        }
        self.buffer.extend_from_slice(chunk);

        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = self.buffer.drain(..=pos).collect();
            let line = String::from_utf8_lossy(&line_bytes);
            let line = line.trim_end_matches('\n').trim_end_matches('\r');
            if let Err(err) = self.process_line(line, &mut events) {
                self.reset();
                return Err(err);
            }
        }
        Ok(events)
    }

    fn finish(&mut self) -> Result<Option<String>, &'static str> {
        if !self.buffer.is_empty() {
            let rem = std::mem::take(&mut self.buffer);
            let line = String::from_utf8_lossy(&rem);
            let line = line.trim_end_matches('\r');
            let mut events = Vec::new();
            if let Err(err) = self.process_line(line, &mut events) {
                self.reset();
                return Err(err);
            }
            if let Some(ev) = events.into_iter().next() {
                return Ok(Some(ev));
            }
        }
        if self.data_lines.is_empty() {
            Ok(None)
        } else {
            let joined = self.data_lines.join("\n");
            self.data_lines.clear();
            self.data_bytes = 0;
            Ok(Some(joined))
        }
    }

    fn process_line(&mut self, line: &str, events: &mut Vec<String>) -> Result<(), &'static str> {
        if line.is_empty() {
            if !self.data_lines.is_empty() {
                events.push(self.data_lines.join("\n"));
                self.data_lines.clear();
                self.data_bytes = 0;
            }
            return Ok(());
        }
        if line.starts_with(':') {
            return Ok(());
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let value = rest.strip_prefix(' ').unwrap_or(rest);
            let added = value
                .len()
                .saturating_add(usize::from(!self.data_lines.is_empty()));
            let next_bytes = self.data_bytes.saturating_add(added);
            if next_bytes > MAX_FRAME_BYTES {
                return Err("SSE event exceeds maximum frame size");
            }
            self.data_bytes = next_bytes;
            self.data_lines.push(value.to_string());
        }
        Ok(())
    }
}

fn parse_content_length(line: &str) -> Option<usize> {
    let (name, value) = line.split_once(':')?;
    if name.trim().eq_ignore_ascii_case("content-length") {
        value.trim().parse::<usize>().ok()
    } else {
        None
    }
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<String>> {
    let mut out = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if out.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if out.len() + take > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stdin line exceeds maximum size",
                ));
            }
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            break;
        }
        let len = available.len();
        if out.len() + len > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stdin line exceeds maximum size",
            ));
        }
        out.extend_from_slice(available);
        reader.consume(len);
    }
    String::from_utf8(out).map(Some).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stdin line is not valid UTF-8",
        )
    })
}

async fn read_framed_message<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<(Vec<u8>, Framing)>> {
    let first = loop {
        let Some(line) = read_bounded_line(reader, MAX_FRAME_BYTES).await? else {
            return Ok(None);
        };
        let trimmed = line.trim_end_matches('\n').trim_end_matches('\r');
        if trimmed.is_empty() {
            continue;
        }
        break line;
    };
    let trimmed = first.trim_end_matches('\n').trim_end_matches('\r');

    if let Some(len0) = parse_content_length(trimmed) {
        let mut len = len0;
        loop {
            let Some(line) = read_bounded_line(reader, MAX_FRAME_BYTES).await? else {
                return Ok(None);
            };
            let t = line.trim_end_matches('\n').trim_end_matches('\r');
            if t.is_empty() {
                break;
            }
            if let Some(l) = parse_content_length(t) {
                len = l;
            }
        }
        if len > MAX_FRAME_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Content-Length frame exceeds maximum size",
            ));
        }
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        return Ok(Some((buf, Framing::ContentLength)));
    }

    Ok(Some((trimmed.as_bytes().to_vec(), Framing::Newline)))
}

enum StdoutWriteError {
    Cancelled,
    Io(std::io::Error),
}

enum DirectWriteOutcome {
    Written,
    Cancelled,
    StdinEof,
    TimedOut,
    IoError,
}

/// Wait until `stdin` reaches EOF without consuming any buffered bytes, after `grace` elapses so
/// normal pipelined-write-then-EOF clients with a writable stdout always receive their direct
/// error reply first. If `stdin` still has buffered bytes ahead of EOF, stay pending so the
/// bounded write deadline governs return to the reader loop instead of dropping unread frames.
async fn wait_for_stdin_eof_after_grace<R: AsyncBufRead + Unpin>(stdin: &mut R, grace: Duration) {
    tokio::time::sleep(grace).await;
    match stdin.fill_buf().await {
        Ok(buf) if buf.is_empty() => {}
        _ => std::future::pending::<()>().await,
    }
}

/// Perform a direct reader-loop stdout write (parse error or work-overload error) that can never
/// indefinitely block observing external shutdown or stdin EOF when stdout is full and unread.
async fn write_direct_reader_value<R, W>(
    stdin: &mut R,
    stdout: &Arc<AsyncMutex<W>>,
    value: &Value,
    framing: Framing,
    shutdown: &CancellationToken,
    timeout: Duration,
) -> DirectWriteOutcome
where
    R: AsyncBufRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
{
    let write_cancel = shutdown.child_token();
    tokio::select! {
        biased;
        res = write_framed_value_cancellable(stdout, value, framing, &write_cancel) => match res {
            Ok(()) => DirectWriteOutcome::Written,
            Err(StdoutWriteError::Cancelled) => DirectWriteOutcome::Cancelled,
            Err(StdoutWriteError::Io(_)) => DirectWriteOutcome::IoError,
        },
        _ = wait_for_stdin_eof_after_grace(stdin, DIRECT_EOF_GRACE) => {
            write_cancel.cancel();
            DirectWriteOutcome::StdinEof
        }
        _ = tokio::time::sleep(timeout) => {
            write_cancel.cancel();
            DirectWriteOutcome::TimedOut
        }
    }
}

async fn write_framed_value_cancellable<W: AsyncWrite + Unpin>(
    writer: &Arc<AsyncMutex<W>>,
    value: &Value,
    framing: Framing,
    cancel: &CancellationToken,
) -> Result<(), StdoutWriteError> {
    let body = serde_json::to_vec(value)
        .map_err(|e| StdoutWriteError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
    let frame_bytes = match framing {
        Framing::ContentLength => {
            let mut buf = format!("Content-Length: {}\r\n\r\n", body.len()).into_bytes();
            buf.extend_from_slice(&body);
            buf
        }
        Framing::Newline => {
            let mut buf = Vec::with_capacity(body.len() + 1);
            buf.extend_from_slice(&body);
            buf.push(b'\n');
            buf
        }
    };
    let mut guard = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(StdoutWriteError::Cancelled),
        g = writer.lock() => g,
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(StdoutWriteError::Cancelled),
        res = async {
            guard.write_all(&frame_bytes).await?;
            guard.flush().await
        } => res.map_err(StdoutWriteError::Io),
    }
}

fn json_rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message
        }
    })
}

fn is_json_rpc_error_object(val: &Value) -> bool {
    val.get("error")
        .is_some_and(|e| e.get("code").is_some() && e.get("message").is_some())
}

fn matches_jsonrpc_response(val: &Value, expected_id: &Value) -> bool {
    val.get("method").is_none()
        && val.get("id") == Some(expected_id)
        && (val.get("result").is_some() || val.get("error").is_some())
}

fn redact_token(text: &str, token: &str) -> String {
    if token.is_empty() {
        text.to_string()
    } else {
        text.replace(token, "[REDACTED]")
    }
}

fn redact_json_value(value: &mut Value, token: &str) {
    if token.is_empty() {
        return;
    }
    match value {
        Value::String(s) => {
            if s.contains(token) {
                *s = redact_token(s, token);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                redact_json_value(item, token);
            }
        }
        Value::Object(map) => {
            for val in map.values_mut() {
                redact_json_value(val, token);
            }
        }
        _ => {}
    }
}

fn trim_ascii_whitespace(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(start, |idx| idx + 1);
    &bytes[start..end]
}

fn extract_error_summary(body: &[u8], token: &str) -> String {
    let trimmed = trim_ascii_whitespace(body);
    if trimmed.is_empty() {
        return String::new();
    }
    let raw = if let Ok(val) = serde_json::from_slice::<Value>(trimmed) {
        val.get("error")
            .and_then(|e| {
                e.as_str()
                    .or_else(|| e.get("message").and_then(Value::as_str))
            })
            .or_else(|| val.get("message").and_then(Value::as_str))
            .map(str::to_string)
            .unwrap_or_else(|| String::from_utf8_lossy(trimmed).into_owned())
    } else {
        String::from_utf8_lossy(trimmed).into_owned()
    };
    let redacted = redact_token(&raw, token);
    let mut clipped: String = redacted.chars().take(256).collect();
    if redacted.chars().count() > 256 {
        clipped.push_str("...");
    }
    clipped
}
