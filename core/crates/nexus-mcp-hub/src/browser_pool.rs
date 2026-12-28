//! Shared Playwright browser provider pool with strict per-agent context isolation (Slice 2D).
//!
//! Eliminates per-agent Playwright duplication (`O(agents)` -> `O(1)` browser process, `0 MB` idle):
//! - [`SharedPlaywrightProvider`]: Lazily supervises **at most one** `@playwright/mcp` Streamable
//!   HTTP process (`--host 127.0.0.1 --port <ephemeral> --isolated`; explicitly forbids
//!   `--shared-browser-context`), pinning a dedicated upstream `Mcp-Session-Id` (isolated
//!   `BrowserContext`) per `(verified_agent_id, verified_session_id)`.
//! - Active-call pinning prevents `reap_idle` from closing an in-flight context or killing the
//!   browser mid-call, and enforces a bounded total DELETE budget during idle teardown.
//! - Closing an agent's session sends `DELETE` for only that agent's upstream session; idle TTL
//!   reaps stale contexts and then stops the browser process group (`-pgid` `SIGTERM` -> grace ->
//!   `SIGKILL`) back to 0 MB RSS.
//! - Note on `tools/list`: `provider_summaries` skips `is_lazy_unstarted` providers, while an
//!   enabled caller calling `tools/list` triggers lazy discovery unless `static_tools` is configured.
//! - `chrome_devtools` remains per-agent for now (not wrapped in a shared pool in Slice 2D).
//!
//! Strictly client-agnostic: zero product-specific client names or assumptions.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{header, Method, Request, StatusCode, Uri};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::{watch, Mutex as AsyncMutex};
use tokio::time::Instant as TokioInstant;

use crate::http::{MCP_PROTOCOL_VERSION, MCP_SESSION_HEADER};
use crate::types::{
    validate_provider_id, wire_tool_name, HubError, McpProvider, ProviderKind, ToolCallOutcome,
    ToolCallRequest, ToolEffect, ToolSpec, VerifiedCaller, DEFAULT_BROWSER_PROVIDER_ID,
    DEFAULT_TOOL_TIMEOUT_MS, MAX_TOOL_TIMEOUT_MS,
};

/// Maximum response payload read from an upstream browser MCP HTTP server (8 MiB for screenshots).
pub const MAX_BROWSER_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// Default per-agent idle browser context TTL (seconds).
pub const DEFAULT_CONTEXT_IDLE_TTL_SEC: u64 = 600;
/// Default whole-browser idle TTL after last context closes (seconds).
pub const DEFAULT_BROWSER_IDLE_TTL_SEC: u64 = 600;
/// Default browser startup readiness timeout (ms).
pub const DEFAULT_BROWSER_STARTUP_TIMEOUT_MS: u64 = 15_000;
/// Total bounded budget across all upstream `DELETE` requests during one `reap_idle` pass.
const MAX_REAP_DELETE_BUDGET: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CallerKey {
    agent_id: String,
    session_id: String,
}

impl CallerKey {
    fn from_caller(caller: &VerifiedCaller) -> Self {
        Self {
            agent_id: caller.agent_id.clone(),
            session_id: caller.session_id.clone(),
        }
    }

    fn new(agent_id: &str, session_id: &str) -> Self {
        Self {
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
        }
    }
}

#[cfg(unix)]
fn signal_process_group(pgid: Option<u32>, sig: libc::c_int) {
    if let Some(id) = pgid {
        if id > 0 && id <= libc::pid_t::MAX as u32 {
            // SAFETY: signaling our own child's private process group (-pgid).
            unsafe {
                libc::kill(-(id as libc::pid_t), sig);
            }
        }
    }
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: Option<u32>, _sig: i32) {}

/// Configuration for [`SharedPlaywrightProvider`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaywrightPoolConfig {
    #[serde(default = "default_playwright_id")]
    pub id: String,
    #[serde(default = "default_playwright_display")]
    pub display_name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default = "default_endpoint_path")]
    pub endpoint_path: String,
    /// Per-agent browser context idle TTL in seconds (`0` = close only on session end/shutdown).
    #[serde(default = "default_context_idle_ttl")]
    pub context_idle_ttl_sec: u64,
    /// Whole-browser idle TTL in seconds once zero contexts remain (`0` = keep until shutdown).
    #[serde(default = "default_browser_idle_ttl")]
    pub browser_idle_ttl_sec: u64,
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_tool_timeout")]
    pub default_timeout_ms: u64,
    /// Optional pre-declared tool catalog so `tools/list` stays 0-process lazy until first call.
    #[serde(default)]
    pub static_tools: Option<Vec<ToolSpec>>,
}

/// Sentinel command used by [`PlaywrightPoolConfig::default_npx`] to resolve an installed
/// or npx-cached `@playwright/mcp` binary dynamically, falling back to a non-blocking
/// background install instead of stalling any agent on `npx`.
pub const PLAYWRIGHT_AUTO_RESOLVE: &str = "__nexus_auto_playwright__";

const PINNED_PLAYWRIGHT_MCP_PKG: &str = "@playwright/mcp@0.0.68";

static PLAYWRIGHT_BG_INSTALLING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

impl PlaywrightPoolConfig {
    /// Default production configuration launching `@playwright/mcp` lazily in headless isolated mode.
    /// Prefers an already-installed or npx-cached `playwright-mcp` / `mcp-server-playwright` binary,
    /// and if none is present starts a non-blocking background install instead of stalling agents.
    pub fn default_npx() -> Self {
        let command = find_installed_or_cached_playwright_binary()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| PLAYWRIGHT_AUTO_RESOLVE.to_string());
        Self {
            id: default_playwright_id(),
            display_name: default_playwright_display(),
            command,
            args: vec!["--headless".to_string(), "--isolated".to_string()],
            env: HashMap::new(),
            endpoint_path: default_endpoint_path(),
            context_idle_ttl_sec: default_context_idle_ttl(),
            browser_idle_ttl_sec: default_browser_idle_ttl(),
            startup_timeout_ms: default_startup_timeout(),
            default_timeout_ms: default_tool_timeout(),
            static_tools: None,
        }
    }
}

fn playwright_bin_names() -> &'static [&'static str] {
    #[cfg(windows)]
    {
        &[
            "mcp-server-playwright.cmd",
            "playwright-mcp.cmd",
            "mcp-server-playwright",
            "playwright-mcp",
        ]
    }
    #[cfg(not(windows))]
    {
        &["mcp-server-playwright", "playwright-mcp"]
    }
}

fn managed_playwright_install_dir() -> std::path::PathBuf {
    crate::service::default_nexus_home()
        .join("mcp-hub")
        .join("playwright-mcp")
}

/// Search an npm `_npx` cache directory (`<root>/*/node_modules/.bin/<bin>`) for the newest
/// already-cached Playwright MCP executable without invoking `npx` or touching the network.
pub fn find_playwright_binary_in_npx_root(npx_root: &std::path::Path) -> Option<std::path::PathBuf> {
    let entries = std::fs::read_dir(npx_root).ok()?;
    let mut best: Option<(std::time::SystemTime, std::path::PathBuf)> = None;
    for entry in entries.flatten() {
        let bin_dir = entry.path().join("node_modules").join(".bin");
        if !bin_dir.is_dir() {
            continue;
        }
        for name in playwright_bin_names() {
            let cand = bin_dir.join(name);
            if cand.is_file() {
                let mtime = std::fs::metadata(&cand)
                    .and_then(|m| m.modified())
                    .unwrap_or(std::time::UNIX_EPOCH);
                if best.as_ref().is_none_or(|(prev, _)| mtime > *prev) {
                    best = Some((mtime, cand));
                }
            }
        }
    }
    best.map(|(_, path)| path)
}

fn default_npx_cache_roots() -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    if let Ok(cache) = std::env::var("NPM_CONFIG_CACHE") {
        let trimmed = cache.trim();
        if !trimmed.is_empty() {
            roots.push(std::path::PathBuf::from(trimmed).join("_npx"));
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            roots.push(std::path::PathBuf::from(trimmed).join(".npm").join("_npx"));
        }
    }
    #[cfg(windows)]
    if let Ok(local_app_data) = std::env::var("LOCALAPPDATA") {
        let trimmed = local_app_data.trim();
        if !trimmed.is_empty() {
            roots.push(
                std::path::PathBuf::from(trimmed)
                    .join("npm-cache")
                    .join("_npx"),
            );
        }
    }
    roots
}

/// Find an already-installed Playwright MCP binary in PATH, in Nexus's managed pinned install
/// directory, or in npm's local `_npx` cache. Never triggers a network fetch.
pub fn find_installed_or_cached_playwright_binary() -> Option<std::path::PathBuf> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            for bin in playwright_bin_names() {
                let full = dir.join(bin);
                if full.is_file() {
                    return Some(full);
                }
            }
        }
    }
    let managed_bin = managed_playwright_install_dir()
        .join("node_modules")
        .join(".bin");
    for bin in playwright_bin_names() {
        let full = managed_bin.join(bin);
        if full.is_file() {
            return Some(full);
        }
    }
    for root in default_npx_cache_roots() {
        if let Some(found) = find_playwright_binary_in_npx_root(&root) {
            return Some(found);
        }
    }
    None
}

fn spawn_background_playwright_install() {
    if PLAYWRIGHT_BG_INSTALLING
        .compare_exchange(
            false,
            true,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_err()
    {
        return;
    }
    let install_dir = managed_playwright_install_dir();
    tokio::spawn(async move {
        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                PLAYWRIGHT_BG_INSTALLING.store(false, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let _guard = ResetGuard;
        let _ = std::fs::create_dir_all(&install_dir);
        tracing::info!(
            target: "nexus.structured",
            event = "mcp_hub.provider.bg_install_start",
            provider_id = DEFAULT_BROWSER_PROVIDER_ID,
            package = PINNED_PLAYWRIGHT_MCP_PKG,
            install_dir = %install_dir.display(),
            "Playwright MCP server not found in PATH or npx cache; installing pinned package in background"
        );
        let npm_bin = if cfg!(windows) { "npm.cmd" } else { "npm" };
        let output = Command::new(npm_bin)
            .args([
                "install",
                "--prefix",
                &install_dir.to_string_lossy(),
                "--no-audit",
                "--no-fund",
                PINNED_PLAYWRIGHT_MCP_PKG,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .await;
        match output {
            Ok(out) if out.status.success() => {
                tracing::info!(
                    target: "nexus.structured",
                    event = "mcp_hub.provider.bg_install_ok",
                    provider_id = DEFAULT_BROWSER_PROVIDER_ID,
                    package = PINNED_PLAYWRIGHT_MCP_PKG,
                    "Playwright MCP background install finished"
                );
            }
            Ok(out) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                tracing::warn!(
                    target: "nexus.structured",
                    event = "mcp_hub.provider.bg_install_failed",
                    provider_id = DEFAULT_BROWSER_PROVIDER_ID,
                    status = %out.status,
                    stderr = %stderr.trim(),
                    "Playwright MCP background install failed"
                );
            }
            Err(err) => {
                tracing::warn!(
                    target: "nexus.structured",
                    event = "mcp_hub.provider.bg_install_failed",
                    provider_id = DEFAULT_BROWSER_PROVIDER_ID,
                    error = %err,
                    "Failed to launch npm for Playwright MCP background install"
                );
            }
        }
    });
}

fn default_playwright_id() -> String {
    DEFAULT_BROWSER_PROVIDER_ID.to_string()
}

fn default_playwright_display() -> String {
    "Playwright Browser".to_string()
}

fn default_endpoint_path() -> String {
    "/mcp".to_string()
}

fn default_context_idle_ttl() -> u64 {
    DEFAULT_CONTEXT_IDLE_TTL_SEC
}

fn default_browser_idle_ttl() -> u64 {
    DEFAULT_BROWSER_IDLE_TTL_SEC
}

fn default_startup_timeout() -> u64 {
    DEFAULT_BROWSER_STARTUP_TIMEOUT_MS
}

fn default_tool_timeout() -> u64 {
    DEFAULT_TOOL_TIMEOUT_MS
}

fn validate_playwright_args(args: &[String]) -> Result<(), HubError> {
    for arg in args {
        let lower = arg.to_ascii_lowercase();
        if lower == "--shared-browser-context" || lower.starts_with("--shared-browser-context=") {
            return Err(HubError::InvalidArguments(
                "--shared-browser-context is forbidden: per-agent --isolated browser contexts are mandatory"
                    .into(),
            ));
        }
        if lower == "--port"
            || lower.starts_with("--port=")
            || lower == "--host"
            || lower.starts_with("--host=")
        {
            return Err(HubError::InvalidArguments(format!(
                "browser pool manages --host/--port automatically; remove '{arg}' from args"
            )));
        }
    }
    Ok(())
}

struct BrowserSpawnGuard {
    pgid: Option<u32>,
    child: Option<Child>,
}

impl BrowserSpawnGuard {
    fn disarm(mut self) -> (Option<u32>, Child) {
        let pgid = self.pgid.take();
        let child = self.child.take().expect("browser spawn guard child missing");
        (pgid, child)
    }

    fn kill_now_and_take_child(mut self) -> Option<Child> {
        let pgid = self.pgid.take();
        #[cfg(unix)]
        signal_process_group(pgid, libc::SIGKILL);
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            Some(child)
        } else {
            None
        }
    }
}

impl Drop for BrowserSpawnGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        signal_process_group(self.pgid.take(), libc::SIGKILL);
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
    }
}

struct RunningBrowser {
    generation: u64,
    endpoint_uri: Uri,
    pgid: Option<u32>,
    child: Child,
    last_activity: Arc<StdMutex<Instant>>,
    stopped: bool,
}

impl RunningBrowser {
    async fn stop(mut self) {
        #[cfg(unix)]
        signal_process_group(self.pgid, libc::SIGTERM);
        // Keep `self.stopped == false` across the grace await so cancellation drops into
        // `Drop` and immediately sends `-pgid` SIGKILL + `start_kill`.
        let exited = tokio::time::timeout(Duration::from_millis(250), self.child.wait()).await;
        #[cfg(unix)]
        signal_process_group(self.pgid, libc::SIGKILL);
        if !matches!(exited, Ok(Ok(_))) {
            let _ = self.child.start_kill();
        }
        self.stopped = true;
        if !matches!(exited, Ok(Ok(_))) {
            let _ = tokio::time::timeout(Duration::from_millis(500), self.child.wait()).await;
        }
    }
}

impl Drop for RunningBrowser {
    fn drop(&mut self) {
        if !self.stopped {
            #[cfg(unix)]
            signal_process_group(self.pgid, libc::SIGKILL);
            let _ = self.child.start_kill();
        }
    }
}

#[derive(Clone)]
struct BrowserHandle {
    generation: u64,
    endpoint_uri: Uri,
    last_activity: Arc<StdMutex<Instant>>,
}

struct PinnedUpstreamSession {
    generation: u64,
    upstream_session_id: String,
    last_activity: Arc<StdMutex<Instant>>,
    in_flight: Arc<AtomicUsize>,
}

/// Pins an active call against idle reaping until the call finishes or is cancelled.
struct InFlightGuard {
    provider_active: Arc<AtomicUsize>,
    session_active: Arc<AtomicUsize>,
    browser_last_activity: Arc<StdMutex<Instant>>,
    session_last_activity: Arc<StdMutex<Instant>>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let now = Instant::now();
        if let Ok(mut ts) = self.session_last_activity.lock() {
            *ts = now;
        }
        if let Ok(mut ts) = self.browser_last_activity.lock() {
            *ts = now;
        }
        self.session_active.fetch_sub(1, Ordering::AcqRel);
        self.provider_active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Ensures an upstream session created during `initialize` is cleaned up via `DELETE` if
/// `notifications/initialized` fails or the initializing future is cancelled before pinning.
struct InitSessionDeleteGuard<'a> {
    provider: &'a SharedPlaywrightProvider,
    uri: Uri,
    sid: Option<String>,
}

impl<'a> InitSessionDeleteGuard<'a> {
    fn disarm(&mut self) {
        self.sid = None;
    }
}

impl Drop for InitSessionDeleteGuard<'_> {
    fn drop(&mut self) {
        if let Some(sid) = self.sid.take() {
            let client = self.provider.client.clone();
            let uri = self.uri.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let task = handle.spawn(async move {
                    let Ok(req) = Request::builder()
                        .method(Method::DELETE)
                        .uri(uri)
                        .header(MCP_SESSION_HEADER, sid)
                        .body(Full::new(Bytes::new()))
                    else {
                        return;
                    };
                    let _ = tokio::time::timeout(Duration::from_secs(1), client.request(req)).await;
                });
                self.provider.track_cleanup(task);
            }
        }
    }
}

/// Shared single-process `@playwright/mcp --isolated` provider with per-agent context isolation.
pub struct SharedPlaywrightProvider {
    config: PlaywrightPoolConfig,
    endpoint_path: String,
    next_rpc_id: AtomicU64,
    generation_seq: AtomicU64,
    spawn_count: AtomicU64,
    active_calls: Arc<AtomicUsize>,
    browser: Arc<AsyncMutex<Option<RunningBrowser>>>,
    cached_tools: AsyncMutex<Option<Vec<ToolSpec>>>,
    tools_cached: AtomicBool,
    /// Per-caller lock map so concurrent agents initialize/invoke their own contexts in parallel.
    caller_sessions: StdMutex<HashMap<CallerKey, Arc<AsyncMutex<Option<PinnedUpstreamSession>>>>>,
    client: Client<HttpConnector, Full<Bytes>>,
    shutdown_tx: watch::Sender<bool>,
    cleanup_tasks: StdMutex<Vec<tokio::task::JoinHandle<()>>>,
    /// Backoff state after a failed browser start: `(failed_at, consecutive_failures, last_error)`.
    start_backoff: StdMutex<Option<(Instant, u32, String)>>,
}

impl Drop for SharedPlaywrightProvider {
    fn drop(&mut self) {
        self.shutdown_tx.send_replace(true);
        if let Ok(mut tasks) = self.cleanup_tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

impl SharedPlaywrightProvider {
    pub fn new(config: PlaywrightPoolConfig) -> Result<Self, HubError> {
        validate_provider_id(&config.id)?;
        validate_playwright_args(&config.args)?;
        let endpoint_path = if config.endpoint_path.starts_with('/') {
            config.endpoint_path.clone()
        } else {
            format!("/{}", config.endpoint_path)
        };
        let initial_tools = config.static_tools.clone();
        let has_initial_tools = initial_tools.is_some();
        let (shutdown_tx, _) = watch::channel(false);
        let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        Ok(Self {
            config,
            endpoint_path,
            next_rpc_id: AtomicU64::new(1),
            generation_seq: AtomicU64::new(0),
            spawn_count: AtomicU64::new(0),
            active_calls: Arc::new(AtomicUsize::new(0)),
            browser: Arc::new(AsyncMutex::new(None)),
            cached_tools: AsyncMutex::new(initial_tools),
            tools_cached: AtomicBool::new(has_initial_tools),
            caller_sessions: StdMutex::new(HashMap::new()),
            client,
            shutdown_tx,
            cleanup_tasks: StdMutex::new(Vec::new()),
            start_backoff: StdMutex::new(None),
        })
    }

    pub fn spawn_count(&self) -> u64 {
        self.spawn_count.load(Ordering::SeqCst)
    }

    pub async fn current_pid(&self) -> Option<u32> {
        let guard = self.browser.lock().await;
        guard.as_ref().and_then(|b| b.pgid)
    }

    /// Number of currently pinned caller context slots (non-blocking approximation for observability).
    pub fn active_context_count(&self) -> usize {
        let slots: Vec<Arc<AsyncMutex<Option<PinnedUpstreamSession>>>> = self
            .caller_sessions
            .lock()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default();
        slots
            .into_iter()
            .filter(|slot| slot.try_lock().map(|g| g.is_some()).unwrap_or(true))
            .count()
    }

    fn track_cleanup(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut tasks) = self.cleanup_tasks.lock() {
            tasks.retain(|h| !h.is_finished());
            tasks.push(handle);
        }
    }

    fn enqueue_browser_cleanup(&self, browser: RunningBrowser) {
        self.track_cleanup(tokio::spawn(async move {
            browser.stop().await;
        }));
    }

    fn enqueue_spawn_cleanup(&self, guard: BrowserSpawnGuard) {
        if let Some(mut child) = guard.kill_now_and_take_child() {
            self.track_cleanup(tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
            }));
        }
    }

    fn caller_slot(&self, key: &CallerKey) -> Arc<AsyncMutex<Option<PinnedUpstreamSession>>> {
        let mut map = self
            .caller_sessions
            .lock()
            .expect("caller_sessions lock poisoned");
        Arc::clone(
            map.entry(key.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(None))),
        )
    }

    async fn ensure_browser_running(
        &self,
        deadline: TokioInstant,
        timeout_ms: u64,
    ) -> Result<BrowserHandle, HubError> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        if *shutdown_rx.borrow() {
            return Err(HubError::ProviderOffline(self.config.id.clone()));
        }

        let mut guard = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                return Err(HubError::ProviderOffline(self.config.id.clone()));
            }
            lock_res = tokio::time::timeout_at(deadline, self.browser.lock()) => {
                lock_res.map_err(|_| HubError::Timeout(timeout_ms))?
            }
        };

        if *shutdown_rx.borrow() {
            return Err(HubError::ProviderOffline(self.config.id.clone()));
        }

        if let Some(running) = guard.as_mut() {
            if matches!(running.child.try_wait(), Ok(None)) {
                if let Ok(mut ts) = running.last_activity.lock() {
                    *ts = Instant::now();
                }
                return Ok(BrowserHandle {
                    generation: running.generation,
                    endpoint_uri: running.endpoint_uri.clone(),
                    last_activity: Arc::clone(&running.last_activity),
                });
            }
            if let Some(dead) = guard.take() {
                self.enqueue_browser_cleanup(dead);
            }
        }

        // Enforce exponential backoff after a failed start (30s, 60s, 120s, capped at 300s)
        // so a broken provider is never respawned on every `tools/list`.
        if let Ok(backoff_guard) = self.start_backoff.lock() {
            if let Some((failed_at, failures, ref last_err)) = *backoff_guard {
                let wait_secs = (30_u64.saturating_mul(1_u64 << failures.saturating_sub(1).min(4)))
                    .min(300);
                let elapsed = failed_at.elapsed();
                if elapsed < Duration::from_secs(wait_secs) {
                    let remaining = wait_secs.saturating_sub(elapsed.as_secs());
                    return Err(HubError::ProviderOffline(format!(
                        "provider '{}' in start backoff ({remaining}s remaining after {failures} failure(s)): {last_err}",
                        self.config.id
                    )));
                }
            }
        }

        // Reserve an ephemeral loopback port.
        let resolved_command = if self.config.command == PLAYWRIGHT_AUTO_RESOLVE {
            match find_installed_or_cached_playwright_binary() {
                Some(bin) => bin.to_string_lossy().into_owned(),
                None => {
                    spawn_background_playwright_install();
                    return Err(HubError::ProviderOffline(
                        "playwright MCP server is not cached locally yet; installing in background"
                            .to_string(),
                    ));
                }
            }
        } else {
            self.config.command.clone()
        };

        let port = reserve_ephemeral_loopback_port()?;
        let endpoint_uri: Uri = format!("http://127.0.0.1:{port}{}", self.endpoint_path)
            .parse()
            .map_err(|err| HubError::Internal(format!("invalid browser endpoint URI: {err}")))?;

        let mut cmd = Command::new(&resolved_command);
        cmd.args(&self.config.args);
        if !self.config.args.iter().any(|a| a == "--isolated") {
            cmd.arg("--isolated");
        }
        cmd.args(["--host", "127.0.0.1", "--port", &port.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }
        for (k, v) in &self.config.env {
            cmd.env(k, v);
        }

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                let reason = format!("failed to spawn shared browser '{}': {err}", self.config.id);
                self.record_start_failure(&reason);
                tracing::warn!(
                    target: "nexus.structured",
                    event = "mcp_hub.provider.start_failed",
                    provider_id = %self.config.id,
                    command = %self.config.command,
                    error = %reason,
                    "MCP provider failed to spawn"
                );
                return Err(HubError::Upstream(reason));
            }
        };
        let stderr_buf: Arc<StdMutex<String>> = Arc::new(StdMutex::new(String::new()));
        if let Some(stderr) = child.stderr.take() {
            let buf_clone = Arc::clone(&stderr_buf);
            let drain_handle = tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                let mut reader = stderr;
                let mut chunk = [0u8; 1024];
                while let Ok(n) = reader.read(&mut chunk).await {
                    if n == 0 {
                        break;
                    }
                    let text = String::from_utf8_lossy(&chunk[..n]);
                    if let Ok(mut buf) = buf_clone.lock() {
                        buf.push_str(&text);
                        if buf.len() > 4096 {
                            let mut trim = buf.len() - 4096;
                            while trim < buf.len() && !buf.is_char_boundary(trim) {
                                trim += 1;
                            }
                            buf.drain(..trim);
                        }
                    }
                }
            });
            if let Ok(mut tasks) = self.cleanup_tasks.lock() {
                tasks.push(drain_handle);
            }
        }
        let pgid = child.id();
        let mut spawn_guard = BrowserSpawnGuard {
            pgid,
            child: Some(child),
        };
        self.spawn_count.fetch_add(1, Ordering::SeqCst);

        // Wait for loopback TCP readiness under caller deadline, startup budget, and shutdown,
        // failing immediately if the child process exits early.
        let startup_cap = TokioInstant::now()
            + Duration::from_millis(self.config.startup_timeout_ms.clamp(500, MAX_TOOL_TIMEOUT_MS));
        let ready_deadline = deadline.min(startup_cap);

        let ready_res = wait_for_loopback_ready(
            port,
            ready_deadline,
            timeout_ms,
            &mut shutdown_rx,
            &mut spawn_guard.child,
        )
        .await;
        if let Err(err) = ready_res {
            // Brief yield so the stderr reader task flushes the final error lines.
            tokio::time::sleep(Duration::from_millis(25)).await;
            let stderr_tail = stderr_buf
                .lock()
                .map(|s| s.trim().to_string())
                .unwrap_or_default();
            let reason = if stderr_tail.is_empty() {
                err.to_string()
            } else {
                format!("{err}; stderr: {stderr_tail}")
            };
            self.record_start_failure(&reason);
            tracing::warn!(
                target: "nexus.structured",
                event = "mcp_hub.provider.start_failed",
                provider_id = %self.config.id,
                command = %self.config.command,
                stderr = %stderr_tail,
                error = %err,
                "MCP provider failed during startup"
            );
            self.enqueue_spawn_cleanup(spawn_guard);
            return Err(HubError::Upstream(reason));
        }

        if let Ok(mut backoff_guard) = self.start_backoff.lock() {
            *backoff_guard = None;
        }
        let (pgid, child) = spawn_guard.disarm();
        let generation = self.generation_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let last_activity = Arc::new(StdMutex::new(Instant::now()));
        let handle = BrowserHandle {
            generation,
            endpoint_uri: endpoint_uri.clone(),
            last_activity: Arc::clone(&last_activity),
        };
        *guard = Some(RunningBrowser {
            generation,
            endpoint_uri,
            pgid,
            child,
            last_activity,
            stopped: false,
        });
        Ok(handle)
    }

    fn record_start_failure(&self, reason: &str) {
        if let Ok(mut backoff_guard) = self.start_backoff.lock() {
            let next_failures = backoff_guard
                .as_ref()
                .map(|(_, count, _)| count.saturating_add(1))
                .unwrap_or(1);
            *backoff_guard = Some((Instant::now(), next_failures, reason.to_string()));
        }
    }

    async fn post_upstream_mcp(
        &self,
        uri: &Uri,
        upstream_session_id: Option<&str>,
        payload: &Value,
        expected_id: Option<u64>,
        deadline: TokioInstant,
        timeout_ms: u64,
    ) -> Result<(StatusCode, Option<String>, Option<Value>), HubError> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let body = serde_json::to_vec(payload)
            .map_err(|err| HubError::Internal(format!("serialize browser mcp req: {err}")))?;
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(uri.clone())
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream")
            .header("mcp-protocol-version", MCP_PROTOCOL_VERSION);
        if let Some(sid) = upstream_session_id {
            builder = builder.header(MCP_SESSION_HEADER, sid);
        }
        let req = builder
            .body(Full::new(Bytes::from(body)))
            .map_err(|err| HubError::Internal(format!("build browser mcp req: {err}")))?;

        let call_fut = async {
            let resp = self
                .client
                .request(req)
                .await
                .map_err(|err| HubError::Upstream(format!("browser HTTP request failed: {err}")))?;
            let status = resp.status();
            let returned_sid = resp
                .headers()
                .get(MCP_SESSION_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let collected = Limited::new(resp.into_body(), MAX_BROWSER_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|err| {
                    HubError::Upstream(format!(
                        "browser response read failed or exceeded {MAX_BROWSER_RESPONSE_BYTES} bytes: {err}"
                    ))
                })?;
            let bytes = collected.to_bytes();
            if status == StatusCode::ACCEPTED || bytes.is_empty() {
                return Ok((status, returned_sid, None));
            }
            if !status.is_success() {
                return Ok((status, returned_sid, None));
            }
            let parsed = parse_sse_or_json_rpc(&content_type, &bytes, expected_id)?;
            Ok((status, returned_sid, Some(parsed)))
        };

        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                Err(HubError::ProviderOffline(self.config.id.clone()))
            }
            res = tokio::time::timeout_at(deadline, call_fut) => {
                match res {
                    Ok(inner) => inner,
                    Err(_) => Err(HubError::Timeout(timeout_ms)),
                }
            }
        }
    }

    async fn delete_upstream_session_until(
        &self,
        uri: &Uri,
        upstream_session_id: &str,
        deadline: TokioInstant,
    ) {
        let now = TokioInstant::now();
        if now >= deadline {
            return;
        }
        let Ok(req) = Request::builder()
            .method(Method::DELETE)
            .uri(uri.clone())
            .header(MCP_SESSION_HEADER, upstream_session_id)
            .body(Full::new(Bytes::new()))
        else {
            return;
        };
        let remaining = (deadline - now).min(Duration::from_secs(1));
        let _ = tokio::time::timeout(remaining, self.client.request(req)).await;
    }

    async fn delete_upstream_session(&self, uri: &Uri, upstream_session_id: &str) {
        self.delete_upstream_session_until(
            uri,
            upstream_session_id,
            TokioInstant::now() + Duration::from_secs(1),
        )
        .await;
    }

    async fn initialize_upstream_session(
        &self,
        uri: &Uri,
        deadline: TokioInstant,
        timeout_ms: u64,
    ) -> Result<String, HubError> {
        let init_id = self.next_rpc_id.fetch_add(1, Ordering::SeqCst);
        let init_payload = json!({
            "jsonrpc": "2.0",
            "id": init_id,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "nexus-mcp-hub", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        let (status, maybe_sid, maybe_body) = self
            .post_upstream_mcp(uri, None, &init_payload, Some(init_id), deadline, timeout_ms)
            .await?;
        if !status.is_success() {
            return Err(HubError::Upstream(format!(
                "browser initialize returned HTTP {}",
                status.as_u16()
            )));
        }
        if let Some(body) = maybe_body {
            if let Some(err) = body.get("error") {
                return Err(HubError::Upstream(
                    err.get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("browser initialize error")
                        .to_string(),
                ));
            }
        }
        let sid = maybe_sid.ok_or_else(|| {
            HubError::Upstream("browser server omitted Mcp-Session-Id on initialize".into())
        })?;
        // Retain cleanup ownership across `notifications/initialized` so cancellation or error
        // never strands an unpinned upstream browser context.
        let mut cleanup_guard = InitSessionDeleteGuard {
            provider: self,
            uri: uri.clone(),
            sid: Some(sid.clone()),
        };
        let note_payload = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        });
        let (note_status, _, _) = self
            .post_upstream_mcp(uri, Some(&sid), &note_payload, None, deadline, timeout_ms)
            .await?;
        if !note_status.is_success() {
            cleanup_guard.disarm();
            self.delete_upstream_session(uri, &sid).await;
            return Err(HubError::Upstream(format!(
                "browser notifications/initialized returned HTTP {}",
                note_status.as_u16()
            )));
        }
        cleanup_guard.disarm();
        Ok(sid)
    }

    async fn acquire_caller_upstream_session(
        &self,
        caller_key: &CallerKey,
        browser: &BrowserHandle,
        deadline: TokioInstant,
        timeout_ms: u64,
        force_reinit: bool,
    ) -> Result<(String, InFlightGuard), HubError> {
        let slot = self.caller_slot(caller_key);
        let mut guard = tokio::time::timeout_at(deadline, slot.lock())
            .await
            .map_err(|_| HubError::Timeout(timeout_ms))?;

        let need_init = force_reinit
            || !matches!(guard.as_ref(), Some(pinned) if pinned.generation == browser.generation);
        if need_init {
            let sid = self
                .initialize_upstream_session(&browser.endpoint_uri, deadline, timeout_ms)
                .await?;
            *guard = Some(PinnedUpstreamSession {
                generation: browser.generation,
                upstream_session_id: sid,
                last_activity: Arc::new(StdMutex::new(Instant::now())),
                in_flight: Arc::new(AtomicUsize::new(0)),
            });
        }

        let pinned = guard.as_ref().expect("pinned upstream session initialized");
        if let Ok(mut ts) = pinned.last_activity.lock() {
            *ts = Instant::now();
        }
        self.active_calls.fetch_add(1, Ordering::AcqRel);
        pinned.in_flight.fetch_add(1, Ordering::AcqRel);
        let in_flight_guard = InFlightGuard {
            provider_active: Arc::clone(&self.active_calls),
            session_active: Arc::clone(&pinned.in_flight),
            browser_last_activity: Arc::clone(&browser.last_activity),
            session_last_activity: Arc::clone(&pinned.last_activity),
        };
        Ok((pinned.upstream_session_id.clone(), in_flight_guard))
    }
}

#[async_trait]
impl McpProvider for SharedPlaywrightProvider {
    fn id(&self) -> &str {
        &self.config.id
    }

    fn display_name(&self) -> &str {
        &self.config.display_name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::ManagedHttp
    }

    fn is_lazy_unstarted(&self) -> bool {
        !self.tools_cached.load(Ordering::Acquire) && self.spawn_count.load(Ordering::Acquire) == 0
    }

    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        self.cached_tools.try_lock().ok().and_then(|g| g.clone())
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        if let Some(cached) = self.cached_tools.lock().await.clone() {
            return Ok(cached);
        }
        let timeout_ms = self.config.default_timeout_ms.clamp(500, MAX_TOOL_TIMEOUT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(timeout_ms);
        let browser = self.ensure_browser_running(deadline, timeout_ms).await?;

        // Open a temporary discovery session and immediately DELETE it after tools/list so
        // zero idle browser contexts remain open.
        let temp_sid = self
            .initialize_upstream_session(&browser.endpoint_uri, deadline, timeout_ms)
            .await?;
        let mut temp_guard = InitSessionDeleteGuard {
            provider: self,
            uri: browser.endpoint_uri.clone(),
            sid: Some(temp_sid.clone()),
        };
        let list_id = self.next_rpc_id.fetch_add(1, Ordering::SeqCst);
        let req_payload = json!({
            "jsonrpc": "2.0",
            "id": list_id,
            "method": "tools/list",
            "params": {}
        });
        let list_res = self
            .post_upstream_mcp(
                &browser.endpoint_uri,
                Some(&temp_sid),
                &req_payload,
                Some(list_id),
                deadline,
                timeout_ms,
            )
            .await;
        temp_guard.disarm();
        self.delete_upstream_session(&browser.endpoint_uri, &temp_sid)
            .await;

        let (status, _, maybe_body) = list_res?;
        if !status.is_success() {
            return Err(HubError::Upstream(format!(
                "browser tools/list returned HTTP {}",
                status.as_u16()
            )));
        }
        let body = maybe_body.unwrap_or(Value::Null);
        let raw_tools = body
            .get("result")
            .and_then(|r| r.get("tools"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut specs = Vec::with_capacity(raw_tools.len());
        for entry in raw_tools {
            let Some(tool_id) = entry.get("name").and_then(Value::as_str) else {
                continue;
            };
            let wire_name = wire_tool_name(&self.config.id, tool_id)?;
            let description = entry
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let input_schema = entry
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            specs.push(ToolSpec {
                id: tool_id.to_string(),
                wire_name,
                provider_id: self.config.id.clone(),
                title: entry.get("title").and_then(Value::as_str).map(str::to_string),
                description,
                input_schema,
                output_schema: entry.get("outputSchema").cloned(),
                effect: ToolEffect::Write,
                annotations: entry
                    .get("annotations")
                    .and_then(|v| serde_json::from_value(v.clone()).ok()),
                resource_scope: Some(format!("mcp:{}/browse", self.config.id)),
                timeout_ms: self.config.default_timeout_ms,
            });
        }
        *self.cached_tools.lock().await = Some(specs.clone());
        self.tools_cached.store(true, Ordering::Release);
        Ok(specs)
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        let timeout_ms = if req.timeout_ms > 0 {
            req.timeout_ms
        } else {
            self.config.default_timeout_ms
        }
        .clamp(100, MAX_TOOL_TIMEOUT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(timeout_ms);
        let caller_key = CallerKey::from_caller(&req.caller);
        let browser = self.ensure_browser_running(deadline, timeout_ms).await?;

        let (mut upstream_sid, mut _in_flight_guard) = self
            .acquire_caller_upstream_session(&caller_key, &browser, deadline, timeout_ms, false)
            .await?;

        for attempt in 0..2 {
            let rpc_id = self.next_rpc_id.fetch_add(1, Ordering::SeqCst);
            let payload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "method": "tools/call",
                "params": {
                    "name": req.tool_id,
                    "arguments": req.arguments,
                }
            });
            let (status, _, maybe_body) = self
                .post_upstream_mcp(
                    &browser.endpoint_uri,
                    Some(&upstream_sid),
                    &payload,
                    Some(rpc_id),
                    deadline,
                    timeout_ms,
                )
                .await?;
            if status == StatusCode::NOT_FOUND && attempt == 0 {
                // Upstream session expired: release old pin and transparently re-initialize ONLY
                // this caller's context.
                drop(_in_flight_guard);
                let (new_sid, new_guard) = self
                    .acquire_caller_upstream_session(
                        &caller_key,
                        &browser,
                        deadline,
                        timeout_ms,
                        true,
                    )
                    .await?;
                upstream_sid = new_sid;
                _in_flight_guard = new_guard;
                continue;
            }
            if !status.is_success() {
                return Err(HubError::Upstream(format!(
                    "browser tools/call returned HTTP {}",
                    status.as_u16()
                )));
            }
            if let Ok(mut ts) = browser.last_activity.lock() {
                *ts = Instant::now();
            }
            let body = maybe_body.ok_or_else(|| {
                HubError::Upstream("browser tools/call returned empty response".into())
            })?;
            if let Some(err) = body.get("error") {
                return Err(HubError::Upstream(
                    err.get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("browser tools/call error")
                        .to_string(),
                ));
            }
            let result = body.get("result").cloned().unwrap_or(Value::Null);
            let content = result
                .get("content")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_else(|| vec![json!({ "type": "text", "text": result.to_string() })]);
            let is_error = result
                .get("isError")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let structured_content = result.get("structuredContent").cloned();
            return Ok(ToolCallOutcome {
                content,
                is_error,
                structured_content,
            });
        }
        Err(HubError::Upstream(
            "browser upstream session expired repeatedly".into(),
        ))
    }

    async fn close_caller_session(&self, agent_id: &str, session_id: &str) {
        let key = CallerKey::new(agent_id, session_id);
        let slot = self
            .caller_sessions
            .lock()
            .ok()
            .and_then(|map| map.get(&key).cloned());
        let Some(slot) = slot else {
            return;
        };
        let pinned = slot.lock().await.take();
        if let Ok(mut map) = self.caller_sessions.lock() {
            if let Some(cur) = map.get(&key) {
                if Arc::ptr_eq(cur, &slot)
                    && cur.try_lock().map(|g| g.is_none()).unwrap_or(false)
                {
                    map.remove(&key);
                }
            }
        }
        let Some(pinned) = pinned else {
            return;
        };
        let uri_opt = self.browser.try_lock().ok().and_then(|guard| {
            guard.as_ref().and_then(|b| {
                if b.generation == pinned.generation {
                    Some(b.endpoint_uri.clone())
                } else {
                    None
                }
            })
        });
        if let Some(uri) = uri_opt {
            self.delete_upstream_session(&uri, &pinned.upstream_session_id)
                .await;
        }
    }

    async fn reap_idle(&self) -> bool {
        let mut reaped_any = false;
        let ctx_ttl = self.config.context_idle_ttl_sec;
        let browser_ttl = self.config.browser_idle_ttl_sec;

        // Snapshot current browser URI + generation non-blockingly (`try_lock`).
        let browser_meta = match self.browser.try_lock() {
            Ok(guard) => guard
                .as_ref()
                .map(|b| (b.generation, b.endpoint_uri.clone())),
            Err(_) => {
                // Browser is actively starting up or shutting down — not idle.
                return false;
            }
        };

        // Phase 1: Reap idle per-agent contexts (skipping any context with an active in-flight call).
        let mut expired_sids: Vec<(u64, String)> = Vec::new();
        let mut remaining_live_contexts = 0usize;
        let entries: Vec<(CallerKey, Arc<AsyncMutex<Option<PinnedUpstreamSession>>>)> = self
            .caller_sessions
            .lock()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), Arc::clone(v))).collect())
            .unwrap_or_default();

        let mut removable_keys = Vec::new();
        for (key, slot) in entries {
            let Ok(mut guard) = slot.try_lock() else {
                remaining_live_contexts += 1;
                continue;
            };
            if let Some(pinned) = guard.as_ref() {
                if pinned.in_flight.load(Ordering::Acquire) > 0 {
                    remaining_live_contexts += 1;
                    continue;
                }
                let stale_gen = browser_meta
                    .as_ref()
                    .map(|(bgen, _)| pinned.generation != *bgen)
                    .unwrap_or(true);
                let idle_expired = ctx_ttl > 0
                    && pinned
                        .last_activity
                        .lock()
                        .map(|ts| ts.elapsed() >= Duration::from_secs(ctx_ttl))
                        .unwrap_or(false);
                if stale_gen || idle_expired {
                    if let Some(old) = guard.take() {
                        expired_sids.push((old.generation, old.upstream_session_id));
                        removable_keys.push(key);
                        reaped_any = true;
                    }
                } else {
                    remaining_live_contexts += 1;
                }
            } else {
                removable_keys.push(key);
            }
        }
        if !removable_keys.is_empty() {
            if let Ok(mut map) = self.caller_sessions.lock() {
                for key in removable_keys {
                    if let Some(slot) = map.get(&key) {
                        if slot.try_lock().map(|g| g.is_none()).unwrap_or(false) {
                            map.remove(&key);
                        }
                    }
                }
            }
        }
        if let Some((cur_gen, ref uri)) = browser_meta {
            let delete_deadline = TokioInstant::now() + MAX_REAP_DELETE_BUDGET;
            for (sgen, sid) in expired_sids {
                if TokioInstant::now() >= delete_deadline {
                    break;
                }
                if sgen == cur_gen {
                    self.delete_upstream_session_until(uri, &sid, delete_deadline)
                        .await;
                }
            }
        }

        // Phase 2: Reap whole browser process group -> 0 MB RSS when 0 contexts and 0 active calls remain.
        if browser_ttl > 0
            && remaining_live_contexts == 0
            && self.active_calls.load(Ordering::Acquire) == 0
        {
            if let Ok(mut guard) = self.browser.try_lock() {
                let should_reap = guard.as_ref().is_some_and(|b| {
                    b.last_activity
                        .lock()
                        .map(|ts| ts.elapsed() >= Duration::from_secs(browser_ttl))
                        .unwrap_or(false)
                });
                if should_reap {
                    if let Some(proc) = guard.take() {
                        drop(guard);
                        proc.stop().await;
                        reaped_any = true;
                    }
                }
            }
        }

        reaped_any
    }

    async fn shutdown(&self) {
        self.shutdown_tx.send_replace(true);
        // Clear all caller session pins.
        let slots: Vec<Arc<AsyncMutex<Option<PinnedUpstreamSession>>>> = self
            .caller_sessions
            .lock()
            .map(|mut m| m.drain().map(|(_, v)| v).collect())
            .unwrap_or_default();
        let mut sids = Vec::new();
        for slot in slots {
            if let Ok(mut guard) =
                tokio::time::timeout(Duration::from_millis(100), slot.lock()).await
            {
                if let Some(p) = guard.take() {
                    sids.push((p.generation, p.upstream_session_id));
                }
            }
        }
        if let Ok(mut guard) =
            tokio::time::timeout(Duration::from_millis(500), self.browser.lock()).await
        {
            if let Some(proc) = guard.take() {
                let bgen = proc.generation;
                let uri = proc.endpoint_uri.clone();
                drop(guard);
                let delete_deadline = TokioInstant::now() + MAX_REAP_DELETE_BUDGET;
                for (sgen, sid) in sids {
                    if TokioInstant::now() >= delete_deadline {
                        break;
                    }
                    if sgen == bgen {
                        self.delete_upstream_session_until(&uri, &sid, delete_deadline)
                            .await;
                    }
                }
                proc.stop().await;
            }
        }
        let pending_tasks: Vec<tokio::task::JoinHandle<()>> = self
            .cleanup_tasks
            .lock()
            .map(|mut t| std::mem::take(&mut *t))
            .unwrap_or_default();
        let drain_deadline = TokioInstant::now() + Duration::from_secs(1);
        for mut handle in pending_tasks {
            if tokio::time::timeout_at(drain_deadline, &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}

fn reserve_ephemeral_loopback_port() -> Result<u16, HubError> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .map_err(|err| HubError::Internal(format!("bind ephemeral loopback port: {err}")))?;
    let port = listener
        .local_addr()
        .map_err(|err| HubError::Internal(format!("read ephemeral port: {err}")))?
        .port();
    drop(listener);
    Ok(port)
}

async fn wait_for_loopback_ready(
    port: u16,
    deadline: TokioInstant,
    timeout_ms: u64,
    shutdown_rx: &mut watch::Receiver<bool>,
    child: &mut Option<Child>,
) -> Result<(), HubError> {
    loop {
        if *shutdown_rx.borrow() {
            return Err(HubError::ProviderOffline("browser shutting down".into()));
        }
        if let Some(proc) = child.as_mut() {
            if let Ok(Some(status)) = proc.try_wait() {
                return Err(HubError::Upstream(format!(
                    "browser process exited before becoming ready ({status})"
                )));
            }
        }
        if TokioInstant::now() >= deadline {
            return Err(HubError::Timeout(timeout_ms));
        }
        let connect_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                return Err(HubError::ProviderOffline("browser shutting down".into()));
            }
            res = tokio::time::timeout_at(deadline, TcpStream::connect(("127.0.0.1", port))) => res,
        };
        match connect_res {
            Ok(Ok(_stream)) => return Ok(()),
            Ok(Err(_)) => {
                let sleep_until = (TokioInstant::now() + Duration::from_millis(25)).min(deadline);
                tokio::select! {
                    biased;
                    _ = shutdown_rx.wait_for(|&s| s) => {
                        return Err(HubError::ProviderOffline("browser shutting down".into()));
                    }
                    _ = tokio::time::sleep_until(sleep_until) => {}
                }
            }
            Err(_) => return Err(HubError::Timeout(timeout_ms)),
        }
    }
}

fn parse_sse_or_json_rpc(
    content_type: &str,
    bytes: &[u8],
    expected_id: Option<u64>,
) -> Result<Value, HubError> {
    if content_type
        .to_ascii_lowercase()
        .contains("text/event-stream")
    {
        let text = String::from_utf8_lossy(bytes);
        let mut last_valid: Option<Value> = None;
        let mut data_lines: Vec<&str> = Vec::new();
        for raw_line in text.lines().chain(std::iter::once("")) {
            let line = raw_line.trim_end_matches('\r');
            if line.is_empty() {
                if !data_lines.is_empty() {
                    let joined = data_lines.join("\n");
                    data_lines.clear();
                    if let Ok(val) = serde_json::from_str::<Value>(joined.trim()) {
                        if let Some(exp) = expected_id {
                            if val.get("id").and_then(Value::as_u64) == Some(exp) {
                                return Ok(val);
                            }
                        } else if val.get("result").is_some() || val.get("error").is_some() {
                            last_valid = Some(val);
                        }
                    }
                }
                continue;
            }
            if let Some(rest) = line.strip_prefix("data:") {
                data_lines.push(rest.trim_start());
            }
        }
        if let Some(exp) = expected_id {
            return Err(HubError::Upstream(format!(
                "browser SSE response did not contain matching JSON-RPC id {exp}"
            )));
        }
        last_valid.ok_or_else(|| {
            HubError::Upstream("browser SSE response contained no JSON-RPC payload".into())
        })
    } else {
        let val: Value = serde_json::from_slice(bytes)
            .map_err(|err| HubError::Upstream(format!("invalid browser JSON response: {err}")))?;
        if let Some(exp) = expected_id {
            if val.get("id").and_then(Value::as_u64) != Some(exp) {
                return Err(HubError::Upstream(format!(
                    "browser JSON-RPC response id mismatch (expected {exp})"
                )));
            }
        }
        Ok(val)
    }
}
