//! Supervised single-instance upstream stdio MCP provider (`ManagedStdioProvider`).
//!
//! Guarantees at most ONE child process per managed provider regardless of how many concurrent
//! agents call it, with full process-tree cleanup and whole-operation deadlines:
//! - Lazy startup on first `list_tools` / `call_tool` (0 MB RSS until needed).
//! - Private Unix process group (`CommandExt::process_group(0)`) so `stop()`, `reap_if_idle()`,
//!   cancellation, and `Drop` terminate both the direct wrapper (`npm`/`sh`/`node`) AND all
//!   descendant grandchildren (`SIGTERM` -> bounded grace -> `SIGKILL` to `-pgid`).
//! - Whole-operation deadline across spawn/lock/stdin-write/flush/reply with synchronous
//!   `PendingGuard` cleanup on timeout or task cancellation.
//! - Bounded framing (`MAX_FRAME_BYTES = 16 MiB`) for both newline-delimited JSON and LSP
//!   `Content-Length` framing.
//! - Service-driven idle TTL reclamation via `McpProvider::reap_idle`.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{oneshot, watch, Mutex as AsyncMutex};
use tokio::time::Instant as TokioInstant;

use crate::types::{
    wire_tool_name, HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest,
    ToolEffect, ToolSpec, DEFAULT_TOOL_TIMEOUT_MS, MAX_TOOL_TIMEOUT_MS,
};

/// Upper bound on a single JSON-RPC frame or line read from an upstream child (16 MiB).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Configuration for one managed stdio MCP server.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedStdioConfig {
    pub id: String,
    pub display_name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Idle TTL in seconds before reaping the child process (`0` = keep alive until hub exit).
    #[serde(default)]
    pub idle_ttl_sec: u64,
    #[serde(default = "default_timeout")]
    pub default_timeout_ms: u64,
}

fn default_timeout() -> u64 {
    DEFAULT_TOOL_TIMEOUT_MS
}

type PendingMap = Arc<StdMutex<HashMap<u64, oneshot::Sender<Result<Value, HubError>>>>>;

#[cfg(unix)]
fn signal_process_group(pgid: Option<u32>, sig: libc::c_int) {
    if let Some(id) = pgid {
        if id > 0 && id <= libc::pid_t::MAX as u32 {
            // SAFETY: sending a signal to our own child's private process group (-pgid).
            unsafe {
                libc::kill(-(id as libc::pid_t), sig);
            }
        }
    }
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: Option<u32>, _sig: i32) {}

fn drain_pending(pending: &PendingMap, reason: &str) {
    if let Ok(mut guard) = pending.lock() {
        for (_, tx) in guard.drain() {
            let _ = tx.send(Err(HubError::ProviderOffline(reason.to_string())));
        }
    }
}

/// Synchronous RAII guard removing an in-flight RPC ID if the future times out or is cancelled.
struct PendingGuard {
    pending: PendingMap,
    id: u64,
    armed: bool,
}

impl PendingGuard {
    fn new(pending: PendingMap, id: u64) -> Self {
        Self {
            pending,
            id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(mut guard) = self.pending.lock() {
                guard.remove(&self.id);
            }
        }
    }
}

/// RAII guard owning a newly spawned child process group + stdout reader during `initialize`.
/// If `ensure_running()` fails or is cancelled mid-startup, `Drop` immediately aborts
/// `reader_task` and SIGKILLs the entire process group.
struct SpawnGuard {
    pgid: Option<u32>,
    child: Option<Child>,
    reader_task: Option<tokio::task::JoinHandle<()>>,
}

impl SpawnGuard {
    fn disarm(mut self) -> (Option<u32>, Child, tokio::task::JoinHandle<()>) {
        let pgid = self.pgid.take();
        let child = self.child.take().expect("spawn guard child missing");
        let reader_task = self
            .reader_task
            .take()
            .expect("spawn guard reader task missing");
        (pgid, child, reader_task)
    }

    /// Synchronously abort the reader task, SIGKILL the entire child process group, and return
    /// the `Child` handle so a retained background task can reap the exited PID without delaying
    /// a timed-out caller past its deadline.
    fn kill_now_and_take_child(mut self) -> Option<Child> {
        if let Some(task) = self.reader_task.take() {
            task.abort();
        }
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

impl Drop for SpawnGuard {
    fn drop(&mut self) {
        if let Some(task) = self.reader_task.take() {
            task.abort();
        }
        #[cfg(unix)]
        signal_process_group(self.pgid.take(), libc::SIGKILL);
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
    }
}

struct RunningProcess {
    pgid: Option<u32>,
    child: Child,
    stdin: Arc<AsyncMutex<ChildStdin>>,
    pending: PendingMap,
    reader_task: Option<tokio::task::JoinHandle<()>>,
    last_activity: Arc<StdMutex<Instant>>,
    retired: Arc<AtomicBool>,
    stopped: bool,
}

impl RunningProcess {
    async fn stop(mut self) {
        if let Some(task) = self.reader_task.take() {
            task.abort();
        }
        #[cfg(unix)]
        signal_process_group(self.pgid, libc::SIGTERM);
        // Keep `self.stopped == false` across the grace await so cancelling `stop()` mid-grace
        // drops into `Drop` and immediately sends `-pgid` SIGKILL + `start_kill` + `drain_pending`.
        let exited = tokio::time::timeout(Duration::from_millis(250), self.child.wait()).await;
        // Always SIGKILL the entire process group even if the direct wrapper already exited,
        // ensuring surviving TERM-ignoring grandchildren in the group are terminated cleanly.
        #[cfg(unix)]
        signal_process_group(self.pgid, libc::SIGKILL);
        if !matches!(exited, Ok(Ok(_))) {
            let _ = self.child.start_kill();
        }
        drain_pending(&self.pending, "upstream stopped");
        // Emergency process-group kill and pending drain are now complete; safe to disarm Drop.
        self.stopped = true;
        if !matches!(exited, Ok(Ok(_))) {
            let _ = tokio::time::timeout(Duration::from_millis(500), self.child.wait()).await;
        }
    }
}

impl Drop for RunningProcess {
    fn drop(&mut self) {
        if let Some(task) = self.reader_task.take() {
            task.abort();
        }
        if !self.stopped {
            #[cfg(unix)]
            signal_process_group(self.pgid, libc::SIGKILL);
            let _ = self.child.start_kill();
            drain_pending(&self.pending, "upstream dropped");
        }
    }
}

struct ProcessHandle {
    stdin: Arc<AsyncMutex<ChildStdin>>,
    pending: PendingMap,
    last_activity: Arc<StdMutex<Instant>>,
    retired: Arc<AtomicBool>,
}

/// One generation-pinned transaction. Its process lock prevents idle reap/restart between
/// related RPCs (for example, selecting a caller's page and acting on that page).
/// Dropping an in-flight RPC retires this generation: a timed-out action must not later run
/// against another caller's selection. Cleanup never calls `ensure_running`.
pub(crate) struct ManagedStdioTransaction<'a> {
    provider: &'a ManagedStdioProvider,
    process: tokio::sync::MutexGuard<'a, Option<RunningProcess>>,
    generation: u64,
    deadline: TokioInstant,
    timeout_ms: u64,
    in_flight: bool,
}

impl ManagedStdioTransaction<'_> {
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn retire(&mut self) {
        if let Some(proc) = self.process.take() {
            proc.retired.store(true, Ordering::Release);
            self.provider.enqueue_process_cleanup(proc);
        }
        self.in_flight = false;
    }

    /// Recheck authority after the last contended stdin wait, immediately before first write.
    pub(crate) async fn rpc(
        &mut self,
        method: &str,
        params: Value,
        admit: &(dyn Fn() -> Result<(), HubError> + Send + Sync),
    ) -> Result<Value, HubError> {
        let proc = self
            .process
            .as_mut()
            .ok_or_else(|| HubError::ProviderOffline("generation retired".into()))?;
        if proc.retired.load(Ordering::Acquire) || !matches!(proc.child.try_wait(), Ok(None)) {
            return Err(HubError::ProviderOffline("generation exited".into()));
        }
        let stdin = Arc::clone(&proc.stdin);
        let pending = Arc::clone(&proc.pending);
        let last_activity = Arc::clone(&proc.last_activity);
        let id = self.provider.next_id.fetch_add(1, Ordering::SeqCst);
        let payload = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        let mut line = serde_json::to_vec(&payload)
            .map_err(|_| HubError::Internal("serialize generation rpc".into()))?;
        line.push(b'\n');
        let mut writer = tokio::time::timeout_at(self.deadline, stdin.lock())
            .await
            .map_err(|_| HubError::Timeout(self.timeout_ms))?;
        if TokioInstant::now() >= self.deadline {
            return Err(HubError::Timeout(self.timeout_ms));
        }
        admit()?;
        let (tx, rx) = oneshot::channel();
        pending
            .lock()
            .expect("pending lock poisoned")
            .insert(id, tx);
        let mut pending_guard = PendingGuard::new(pending, id);
        self.in_flight = true;
        let result = match tokio::time::timeout_at(self.deadline, async {
            writer
                .write_all(&line)
                .await
                .map_err(|_| HubError::Upstream("generation write failed".into()))?;
            writer
                .flush()
                .await
                .map_err(|_| HubError::Upstream("generation flush failed".into()))?;
            drop(writer);
            rx.await
                .map_err(|_| HubError::ProviderOffline("generation closed".into()))?
        })
        .await
        {
            Ok(result) => result,
            Err(_) => {
                self.retire();
                return Err(HubError::Timeout(self.timeout_ms));
            }
        };
        match result {
            Ok(value) => {
                pending_guard.disarm();
                self.in_flight = false;
                if let Ok(mut ts) = last_activity.lock() {
                    *ts = Instant::now();
                }
                Ok(value)
            }
            Err(error) => {
                self.retire();
                Err(error)
            }
        }
    }
}

impl Drop for ManagedStdioTransaction<'_> {
    fn drop(&mut self) {
        if self.in_flight {
            self.retire();
        }
    }
}

/// Supervised single-process stdio MCP provider.
pub struct ManagedStdioProvider {
    config: ManagedStdioConfig,
    next_id: AtomicU64,
    spawn_count: AtomicU64,
    /// Serializes lazy spawn / reap transitions (NOT individual concurrent RPCs).
    process: Arc<AsyncMutex<Option<RunningProcess>>>,
    cached_tools: AsyncMutex<Option<Vec<ToolSpec>>>,
    /// Level-triggered shutdown signal waking any in-flight `ensure_running` / `initialize`.
    shutdown_tx: watch::Sender<bool>,
    /// Retained ownership of bounded background process-group cleanup tasks.
    cleanup_tasks: StdMutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Drop for ManagedStdioProvider {
    fn drop(&mut self) {
        self.shutdown_tx.send_replace(true);
        if let Ok(mut tasks) = self.cleanup_tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

impl ManagedStdioProvider {
    pub fn new(config: ManagedStdioConfig) -> Result<Self, HubError> {
        crate::types::validate_provider_id(&config.id)?;
        let (shutdown_tx, _) = watch::channel(false);
        Ok(Self {
            config,
            next_id: AtomicU64::new(1),
            spawn_count: AtomicU64::new(0),
            process: Arc::new(AsyncMutex::new(None)),
            cached_tools: AsyncMutex::new(None),
            shutdown_tx,
            cleanup_tasks: StdMutex::new(Vec::new()),
        })
    }

    fn track_cleanup(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut tasks) = self.cleanup_tasks.lock() {
            tasks.retain(|h| !h.is_finished());
            tasks.push(handle);
        }
    }

    fn enqueue_process_cleanup(&self, proc: RunningProcess) {
        self.track_cleanup(tokio::spawn(async move {
            proc.stop().await;
        }));
    }

    fn enqueue_spawn_cleanup(&self, guard: SpawnGuard) {
        if let Some(mut child) = guard.kill_now_and_take_child() {
            self.track_cleanup(tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
            }));
        }
    }

    /// Start or attach exactly one process generation and pin it for a bounded transaction.
    pub(crate) async fn transaction(
        &self,
        timeout_ms: u64,
    ) -> Result<ManagedStdioTransaction<'_>, HubError> {
        let bounded = timeout_ms.clamp(100, MAX_TOOL_TIMEOUT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(bounded);
        let handle = self.ensure_running(deadline, bounded).await?;
        let mut process = tokio::time::timeout_at(deadline, self.process.lock())
            .await
            .map_err(|_| HubError::Timeout(bounded))?;
        let same_alive = process.as_mut().is_some_and(|proc| {
            Arc::ptr_eq(&proc.stdin, &handle.stdin)
                && !proc.retired.load(Ordering::Acquire)
                && matches!(proc.child.try_wait(), Ok(None))
        });
        if !same_alive {
            return Err(HubError::ProviderOffline(
                "generation changed during admission".into(),
            ));
        }
        Ok(ManagedStdioTransaction {
            provider: self,
            process,
            generation: self.spawn_count(),
            deadline,
            timeout_ms: bounded,
            in_flight: false,
        })
    }

    /// Cleanup admission is no-spawn and succeeds only for the exact still-live generation.
    pub(crate) async fn existing_transaction(
        &self,
        generation: u64,
        timeout_ms: u64,
    ) -> Result<Option<ManagedStdioTransaction<'_>>, HubError> {
        let bounded = timeout_ms.clamp(100, MAX_TOOL_TIMEOUT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(bounded);
        let mut process = tokio::time::timeout_at(deadline, self.process.lock())
            .await
            .map_err(|_| HubError::Timeout(bounded))?;
        let valid = self.spawn_count() == generation
            && process.as_mut().is_some_and(|proc| {
                !proc.retired.load(Ordering::Acquire) && matches!(proc.child.try_wait(), Ok(None))
            });
        if !valid {
            return Ok(None);
        }
        Ok(Some(ManagedStdioTransaction {
            provider: self,
            process,
            generation,
            deadline,
            timeout_ms: bounded,
            in_flight: false,
        }))
    }

    /// Number of times this provider has spawned its upstream child process.
    pub fn spawn_count(&self) -> u64 {
        self.spawn_count.load(Ordering::SeqCst)
    }

    /// Currently running child PID, if spawned and alive.
    pub async fn current_pid(&self) -> Option<u32> {
        let guard = self.process.lock().await;
        guard.as_ref().and_then(|p| p.pgid)
    }

    /// Reap the child process (and its full process group) if it has been retired or if
    /// `idle_ttl_sec > 0` and it has been idle for at least that long with zero in-flight
    /// requests. Uses non-blocking `try_lock()` so a slow `initialize` never blocks the reaper.
    /// Returns `true` if a process was reaped.
    pub async fn reap_if_idle(&self) -> bool {
        let ttl = self.config.idle_ttl_sec;
        let Ok(mut guard) = self.process.try_lock() else {
            // Provider is actively spawning/initializing or shutting down — not idle.
            return false;
        };
        let should_reap = match guard.as_ref() {
            Some(proc) => {
                let retired = proc.retired.load(Ordering::Acquire);
                let inflight = proc.pending.lock().map(|m| m.len()).unwrap_or(0);
                let idle_expired = ttl > 0
                    && inflight == 0
                    && proc
                        .last_activity
                        .lock()
                        .map(|ts| ts.elapsed() >= Duration::from_secs(ttl))
                        .unwrap_or(false);
                retired || idle_expired
            }
            None => false,
        };
        if should_reap {
            if let Some(proc) = guard.take() {
                drop(guard);
                proc.stop().await;
                return true;
            }
        }
        false
    }

    /// Non-blocking invalidation of a corrupted upstream process: takes ownership immediately
    /// when uncontended (or via a retained background task if `self.process` is busy) so the
    /// timed-out caller never waits behind another task's slow `initialize` or stop grace.
    fn schedule_invalidation_if_same(&self, target_stdin: &Arc<AsyncMutex<ChildStdin>>) {
        if let Ok(mut guard) = self.process.try_lock() {
            let matches = guard
                .as_ref()
                .is_some_and(|proc| Arc::ptr_eq(&proc.stdin, target_stdin));
            if matches {
                if let Some(proc) = guard.take() {
                    drop(guard);
                    self.enqueue_process_cleanup(proc);
                }
            }
            return;
        }
        let process = Arc::clone(&self.process);
        let target = Arc::clone(target_stdin);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        self.track_cleanup(tokio::spawn(async move {
            let proc_opt = tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|&s| s) => None,
                mut guard = process.lock() => {
                    let matches = guard
                        .as_ref()
                        .is_some_and(|proc| Arc::ptr_eq(&proc.stdin, &target));
                    if matches { guard.take() } else { None }
                }
            };
            if let Some(proc) = proc_opt {
                proc.stop().await;
            }
        }));
    }

    async fn ensure_running(
        &self,
        deadline: TokioInstant,
        timeout_ms: u64,
    ) -> Result<ProcessHandle, HubError> {
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        if *shutdown_rx.borrow() {
            return Err(HubError::ProviderOffline("provider shutting down".into()));
        }

        let mut guard = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                return Err(HubError::ProviderOffline("provider shutting down".into()));
            }
            lock_res = tokio::time::timeout_at(deadline, self.process.lock()) => {
                lock_res.map_err(|_| HubError::Timeout(timeout_ms))?
            }
        };

        if *shutdown_rx.borrow() {
            return Err(HubError::ProviderOffline("provider shutting down".into()));
        }

        if let Some(proc) = guard.as_mut() {
            let retired = proc.retired.load(Ordering::Acquire);
            let alive = !retired && matches!(proc.child.try_wait(), Ok(None));
            if alive {
                if let Ok(mut ts) = proc.last_activity.lock() {
                    *ts = Instant::now();
                }
                return Ok(ProcessHandle {
                    stdin: Arc::clone(&proc.stdin),
                    pending: Arc::clone(&proc.pending),
                    last_activity: Arc::clone(&proc.last_activity),
                    retired: Arc::clone(&proc.retired),
                });
            }
            // Wrapper exited or was retired due to a corrupted stdin write: hand its process
            // group to retained bounded cleanup without burning this caller's operation deadline.
            if let Some(dead) = guard.take() {
                self.enqueue_process_cleanup(dead);
            }
        }

        let mut cmd = Command::new(&self.config.command);
        cmd.args(&self.config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }
        for (k, v) in &self.config.env {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn().map_err(|err| {
            HubError::Upstream(format!(
                "failed to spawn upstream '{}': {err}",
                self.config.id
            ))
        })?;
        let pgid = child.id();
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| HubError::Upstream("missing child stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| HubError::Upstream("missing child stdout".into()))?;

        let stdin = Arc::new(AsyncMutex::new(stdin));
        let pending: PendingMap = Arc::new(StdMutex::new(HashMap::new()));
        let reader_pending = Arc::clone(&pending);
        let reader_task = tokio::spawn(async move {
            read_stdout_loop(stdout, reader_pending).await;
        });

        let spawn_guard = SpawnGuard {
            pgid,
            child: Some(child),
            reader_task: Some(reader_task),
        };
        self.spawn_count.fetch_add(1, Ordering::SeqCst);

        // Perform MCP initialize handshake under both the whole-operation deadline and shutdown.
        let init_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let init_req = json!({
            "jsonrpc": "2.0",
            "id": init_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "nexus-mcp-hub", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        let init_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                Err(HubError::ProviderOffline("provider shutting down".into()))
            }
            res = send_rpc(&stdin, &pending, init_id, init_req, deadline, timeout_ms) => res,
        };
        if let Err(err) = init_res {
            self.enqueue_spawn_cleanup(spawn_guard);
            return Err(err);
        }

        // Send notifications/initialized within the same deadline and shutdown watch.
        let initialized = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
        let note_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&s| s) => {
                Err(HubError::ProviderOffline("provider shutting down".into()))
            }
            res = tokio::time::timeout_at(
                deadline,
                write_json_line(&stdin, &initialized),
            ) => match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(HubError::Timeout(timeout_ms)),
            },
        };
        if let Err(err) = note_res {
            self.enqueue_spawn_cleanup(spawn_guard);
            return Err(err);
        }

        let (pgid, child, reader_task) = spawn_guard.disarm();
        let last_activity = Arc::new(StdMutex::new(Instant::now()));
        let retired = Arc::new(AtomicBool::new(false));
        let proc = RunningProcess {
            pgid,
            child,
            stdin: Arc::clone(&stdin),
            pending: Arc::clone(&pending),
            reader_task: Some(reader_task),
            last_activity: Arc::clone(&last_activity),
            retired: Arc::clone(&retired),
            stopped: false,
        };
        *guard = Some(proc);
        Ok(ProcessHandle {
            stdin,
            pending,
            last_activity,
            retired,
        })
    }

    async fn rpc(&self, method: &str, params: Value, timeout_ms: u64) -> Result<Value, HubError> {
        let bounded = timeout_ms.clamp(100, MAX_TOOL_TIMEOUT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(bounded);
        let handle = self.ensure_running(deadline, bounded).await?;
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let result = send_rpc_outcome(
            &handle.stdin,
            &handle.pending,
            id,
            payload,
            deadline,
            bounded,
        )
        .await;
        match result {
            Ok(val) => {
                // Non-blocking activity timestamp update (never waits on self.process.lock()).
                if let Ok(mut ts) = handle.last_activity.lock() {
                    *ts = Instant::now();
                }
                Ok(val)
            }
            Err((err, write_corrupted)) => {
                if write_corrupted {
                    // Mark retired synchronously and hand cleanup to retained owner so this
                    // caller returns immediately at its deadline without blocking behind another
                    // initialization or stop grace period.
                    handle.retired.store(true, Ordering::Release);
                    self.schedule_invalidation_if_same(&handle.stdin);
                }
                Err(err)
            }
        }
    }
}

async fn write_json_line(
    stdin: &Arc<AsyncMutex<ChildStdin>>,
    payload: &Value,
) -> Result<(), HubError> {
    let mut line = serde_json::to_vec(payload)
        .map_err(|err| HubError::Internal(format!("serialize rpc: {err}")))?;
    line.push(b'\n');
    let mut writer = stdin.lock().await;
    writer
        .write_all(&line)
        .await
        .map_err(|err| HubError::Upstream(format!("write upstream stdin: {err}")))?;
    writer
        .flush()
        .await
        .map_err(|err| HubError::Upstream(format!("flush upstream stdin: {err}")))?;
    Ok(())
}

async fn send_rpc(
    stdin: &Arc<AsyncMutex<ChildStdin>>,
    pending: &PendingMap,
    id: u64,
    payload: Value,
    deadline: TokioInstant,
    timeout_ms: u64,
) -> Result<Value, HubError> {
    send_rpc_outcome(stdin, pending, id, payload, deadline, timeout_ms)
        .await
        .map_err(|(err, _)| err)
}

/// Whole-operation bounded RPC send + reply await.
/// Returns `Err((HubError, write_corrupted))` where `write_corrupted` is true if the failure
/// occurred while acquiring stdin or writing/flushing the frame.
async fn send_rpc_outcome(
    stdin: &Arc<AsyncMutex<ChildStdin>>,
    pending: &PendingMap,
    id: u64,
    payload: Value,
    deadline: TokioInstant,
    timeout_ms: u64,
) -> Result<Value, (HubError, bool)> {
    let (tx, rx) = oneshot::channel();
    {
        let mut map = pending.lock().expect("pending lock poisoned");
        map.insert(id, tx);
    }
    let mut guard = PendingGuard::new(Arc::clone(pending), id);

    // Phase 1: write frame under the shared whole-operation deadline.
    match tokio::time::timeout_at(deadline, write_json_line(stdin, &payload)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err((err, true)),
        Err(_) => return Err((HubError::Timeout(timeout_ms), true)),
    }

    // Phase 2: await correlated reply under the SAME whole-operation deadline.
    match tokio::time::timeout_at(deadline, rx).await {
        Ok(Ok(Ok(val))) => {
            guard.disarm();
            Ok(val)
        }
        Ok(Ok(Err(err))) => {
            guard.disarm();
            Err((err, false))
        }
        Ok(Err(_)) => {
            guard.disarm();
            Err((
                HubError::ProviderOffline("upstream closed channel".into()),
                false,
            ))
        }
        Err(_) => Err((HubError::Timeout(timeout_ms), false)),
    }
}

async fn read_stdout_loop(stdout: ChildStdout, pending: PendingMap) {
    let mut reader = BufReader::new(stdout);
    loop {
        let msg = match read_framed_json(&mut reader).await {
            Ok(Some(v)) => v,
            Ok(None) | Err(_) => break,
        };
        if let Some(id) = msg.get("id").and_then(Value::as_u64) {
            let tx = pending.lock().ok().and_then(|mut map| map.remove(&id));
            if let Some(tx) = tx {
                if let Some(err) = msg.get("error") {
                    let message = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("upstream json-rpc error");
                    let _ = tx.send(Err(HubError::Upstream(message.to_string())));
                } else {
                    let _ = tx.send(Ok(msg.get("result").cloned().unwrap_or(Value::Null)));
                }
            }
        }
    }
    drain_pending(&pending, "upstream process exited");
}

async fn read_line_bounded(
    reader: &mut BufReader<ChildStdout>,
    max_bytes: usize,
) -> Result<Option<String>, HubError> {
    let mut buf = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|err| HubError::Upstream(format!("read upstream stdout: {err}")))?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if buf.len() + take > max_bytes {
                return Err(HubError::Upstream(format!(
                    "upstream line exceeds {max_bytes} byte limit"
                )));
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            break;
        }
        let len = available.len();
        if buf.len() + len > max_bytes {
            return Err(HubError::Upstream(format!(
                "upstream line exceeds {max_bytes} byte limit"
            )));
        }
        buf.extend_from_slice(available);
        reader.consume(len);
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|_| HubError::Upstream("upstream emitted non-UTF8 stdout".into()))
}

/// Read one JSON-RPC message supporting both newline-delimited JSON and LSP `Content-Length` framing.
async fn read_framed_json(reader: &mut BufReader<ChildStdout>) -> Result<Option<Value>, HubError> {
    loop {
        let Some(line) = read_line_bounded(reader, MAX_FRAME_BYTES).await? else {
            return Ok(None);
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed
            .strip_prefix("Content-Length:")
            .or_else(|| trimmed.strip_prefix("content-length:"))
        {
            let len: usize = rest
                .trim()
                .parse()
                .map_err(|_| HubError::Upstream("invalid Content-Length header".into()))?;
            if len > MAX_FRAME_BYTES {
                return Err(HubError::Upstream(format!(
                    "Content-Length {len} exceeds {MAX_FRAME_BYTES} byte limit"
                )));
            }
            // Consume remaining headers until blank line.
            loop {
                let Some(hline) = read_line_bounded(reader, 64 * 1024).await? else {
                    return Ok(None);
                };
                if hline.trim().is_empty() {
                    break;
                }
            }
            let mut buf = vec![0u8; len];
            reader
                .read_exact(&mut buf)
                .await
                .map_err(|err| HubError::Upstream(format!("read framed body: {err}")))?;
            let val: Value = serde_json::from_slice(&buf)
                .map_err(|err| HubError::Upstream(format!("invalid JSON body: {err}")))?;
            return Ok(Some(val));
        }
        if trimmed.starts_with('{') {
            let val: Value = serde_json::from_str(trimmed)
                .map_err(|err| HubError::Upstream(format!("invalid JSON line: {err}")))?;
            return Ok(Some(val));
        }
    }
}

#[async_trait]
impl McpProvider for ManagedStdioProvider {
    fn id(&self) -> &str {
        &self.config.id
    }

    fn display_name(&self) -> &str {
        &self.config.display_name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::ManagedStdio
    }

    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        self.cached_tools.try_lock().ok().and_then(|g| g.clone())
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        if let Some(cached) = self.cached_tools.lock().await.clone() {
            return Ok(cached);
        }
        let result = self
            .rpc("tools/list", json!({}), self.config.default_timeout_ms)
            .await?;
        let raw_tools = result
            .get("tools")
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
                title: None,
                description,
                input_schema,
                output_schema: None,
                effect: ToolEffect::Read,
                annotations: None,
                resource_scope: Some(format!("mcp:{}/invoke", self.config.id)),
                timeout_ms: self.config.default_timeout_ms,
            });
        }
        *self.cached_tools.lock().await = Some(specs.clone());
        Ok(specs)
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        let timeout_ms = if req.timeout_ms > 0 {
            req.timeout_ms
        } else {
            self.config.default_timeout_ms
        };
        let result = self
            .rpc(
                "tools/call",
                json!({
                    "name": req.tool_id,
                    "arguments": req.arguments,
                }),
                timeout_ms,
            )
            .await?;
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
        Ok(ToolCallOutcome {
            content,
            is_error,
            structured_content,
        })
    }

    async fn reap_idle(&self) -> bool {
        self.reap_if_idle().await
    }

    async fn shutdown(&self) {
        self.shutdown_tx.send_replace(true);
        // In-flight `ensure_running`/`initialize` wakes immediately on `shutdown_tx` and
        // releases `self.process` after synchronous `-pgid` SIGKILL.
        if let Ok(mut guard) =
            tokio::time::timeout(Duration::from_millis(500), self.process.lock()).await
        {
            if let Some(p) = guard.take() {
                drop(guard);
                p.stop().await;
            }
        }
        // Drain retained background cleanup tasks boundedly; aborting a task mid-stop drops
        // `RunningProcess` with `stopped == false` and fires immediate `-pgid` SIGKILL.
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
