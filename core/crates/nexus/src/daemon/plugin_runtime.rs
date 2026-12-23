//! Extension point RPC runtime and persistent worker supervisor (`T-1866` Slice 4).
//!
//! Architecture boundaries:
//! - Core defines and dispatches the 7 neutral extension points in deterministic ascending
//!   `(order, plugin_id)` order with per-point timeout ceilings and open/closed failure semantics.
//! - When zero enabled plugins bind a point, core takes an O(1) in-memory no-op fast path.
//! - For `mcp.tools`, core owns ONLY the extension point dispatch; the first-party MCP Hub plugin
//!   is the sole MCP grant authority and hosts the single MCP server per Nexus-owned process.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nexus_contracts::{codes, ContractError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex as AsyncMutex;

use crate::cli::plugin_registry::{
    ExtensionPointKind, PluginFailMode, PluginTransportMode,
};
use crate::daemon::plugin_manager::{PluginManager, ResolvedExtensionBinding};

/// Hard ceiling on a single JSON-RPC response line from a plugin worker or one-shot call (1 MiB).
const MAX_PLUGIN_RPC_RESPONSE_BYTES: usize = 1024 * 1024;

/// A single MCP tool definition registered by an enabled plugin via `mcp.tools`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginMcpToolDef {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub input_schema: Value,
    #[serde(default)]
    pub plugin_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
}

/// Read a single newline-delimited line from `reader` without ever buffering more than
/// `max_bytes` bytes (prevents a hostile plugin from OOMing the daemon with an unbounded line).
async fn read_line_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, String> {
    let mut buf = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|e| format!("plugin stdout read failed: {e}"))?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(nl) = available.iter().position(|b| *b == b'\n') {
            let take = nl + 1;
            if buf.len().saturating_add(take) > max_bytes {
                return Err(format!(
                    "plugin response exceeded {} byte safety limit",
                    max_bytes
                ));
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            break;
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > max_bytes {
            return Err(format!(
                "plugin response exceeded {} byte safety limit",
                max_bytes
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|e| format!("plugin response was not valid UTF-8: {e}"))
}

const MAX_WORKER_STDERR_BYTES: usize = 2048;

/// Persistent daemon-supervised child worker communicating over stdio NDJSON JSON-RPC 2.0.
struct SupervisedWorker {
    binary_path: PathBuf,
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_tail: Arc<std::sync::Mutex<String>>,
    _stderr_task: tokio::task::JoinHandle<()>,
}

const BASE_PLUGIN_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "NEXUS_ACCOUNTS_SANDBOX_KEY_B64",
    "NEXUS_ACCOUNTS_HOST_HOME",
];

/// Additional minimal Windows system/user environment variables required by spawned plugin
/// workers and lifecycle hooks (Winsock/SChannel/CSPRNG/DLL loader, user home/temp/app
/// directories, shell/extension resolution, and OS account identity) while keeping `env_clear()`
/// strictly allowlisted.
pub(crate) const WINDOWS_PLUGIN_ENV_ALLOWLIST: &[&str] = &[
    "SystemRoot",
    "WINDIR",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
    "APPDATA",
    "LOCALAPPDATA",
    "ProgramData",
    "TEMP",
    "TMP",
    "COMSPEC",
    "PATHEXT",
    "USERNAME",
    "USERDOMAIN",
    "COMPUTERNAME",
    "NUMBER_OF_PROCESSORS",
    "PROCESSOR_ARCHITECTURE",
    "OS",
];

fn plugin_subprocess_env_entries(
    source_env: &[(String, String)],
    windows: bool,
    nexus_home: &Path,
    plugin_id: &str,
    db_token: Option<&str>,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let find_var = |wanted: &str| -> Option<&str> {
        source_env
            .iter()
            .rev()
            .find(|(k, _)| {
                if windows {
                    k.eq_ignore_ascii_case(wanted)
                } else {
                    k == wanted
                }
            })
            .map(|(_, v)| v.as_str())
    };
    for key in BASE_PLUGIN_ENV_ALLOWLIST {
        if let Some(val) = find_var(key) {
            out.push(((*key).to_string(), val.to_string()));
        }
    }
    if windows {
        for key in WINDOWS_PLUGIN_ENV_ALLOWLIST {
            if let Some(val) = find_var(key) {
                out.push(((*key).to_string(), val.to_string()));
            }
        }
    }
    out.push((
        "NEXUS_HOME".to_string(),
        nexus_home.to_string_lossy().into_owned(),
    ));
    out.push(("NEXUS_PLUGIN_ID".to_string(), plugin_id.to_string()));
    if let Some(tok) = db_token {
        out.push(("NEXUS_PLUGIN_DB_TOKEN".to_string(), tok.to_string()));
    }
    out
}

fn apply_plugin_subprocess_env(
    cmd: &mut Command,
    nexus_home: &Path,
    plugin_id: &str,
    db_token: Option<&str>,
) {
    cmd.env_clear();
    let source_env: Vec<(String, String)> = std::env::vars().collect();
    for (key, val) in
        plugin_subprocess_env_entries(&source_env, cfg!(windows), nexus_home, plugin_id, db_token)
    {
        cmd.env(key, val);
    }
}

fn build_plugin_command(binary_path: &Path) -> Result<Command, String> {
    if crate::gateway_lifecycle::is_js_script_path(binary_path) {
        let node = crate::gateway_lifecycle::resolve_node_for_launcher(binary_path).map_err(
            |e| format!("resolve node for plugin script {}: {e}", binary_path.display()),
        )?;
        let mut cmd = Command::new(node);
        cmd.arg(binary_path);
        Ok(cmd)
    } else {
        Ok(Command::new(binary_path))
    }
}

impl SupervisedWorker {
    async fn spawn(
        binary_path: &Path,
        nexus_home: &Path,
        plugin_id: &str,
        db_token: Option<&str>,
    ) -> Result<Self, String> {
        let mut cmd = build_plugin_command(binary_path)?;
        cmd.arg("--plugin-worker");
        apply_plugin_subprocess_env(&mut cmd, nexus_home, plugin_id, db_token);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("spawn plugin worker {}: {e}", binary_path.display()))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "plugin worker stdin unavailable".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "plugin worker stdout unavailable".to_string())?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| "plugin worker stderr unavailable".to_string())?;
        let stderr_tail = Arc::new(std::sync::Mutex::new(String::new()));
        let tail_clone = Arc::clone(&stderr_tail);
        let log_plugin_id = plugin_id.to_string();
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let lower = trimmed.to_ascii_lowercase();
                        let is_error_or_warn = lower.contains("error")
                            || lower.contains("fail")
                            || lower.contains("panic")
                            || lower.contains("revoked");
                        if is_error_or_warn {
                            tracing::warn!(
                                target: "nexus::event",
                                event = "plugin.worker.stderr",
                                plugin_id = %log_plugin_id,
                                line = %trimmed,
                                "plugin worker stderr"
                            );
                        } else {
                            tracing::info!(
                                target: "nexus::event",
                                event = "plugin.worker.stderr",
                                plugin_id = %log_plugin_id,
                                line = %trimmed,
                                "plugin worker stderr"
                            );
                        }
                        let mut buf = tail_clone.lock().unwrap_or_else(|p| p.into_inner());
                        if !buf.is_empty() {
                            buf.push_str(" | ");
                        }
                        buf.push_str(trimmed);
                        if buf.len() > MAX_WORKER_STDERR_BYTES {
                            let cut = buf.len() - MAX_WORKER_STDERR_BYTES;
                            let mut boundary = cut;
                            while !buf.is_char_boundary(boundary) && boundary < buf.len() {
                                boundary += 1;
                            }
                            buf.drain(..boundary);
                        }
                    }
                }
            }
        });
        Ok(Self {
            binary_path: binary_path.to_path_buf(),
            child,
            stdin,
            stdout: BufReader::new(stdout),
            stderr_tail,
            _stderr_task: stderr_task,
        })
    }

    fn recent_stderr(&self) -> String {
        self.stderr_tail
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    async fn call(&mut self, request_id: &str, request_line: &str) -> Result<Value, String> {
        self.stdin
            .write_all(request_line.as_bytes())
            .await
            .map_err(|e| format!("worker stdin write failed: {e}"))?;
        self.stdin
            .write_all(b"\n")
            .await
            .map_err(|e| format!("worker stdin newline failed: {e}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("worker stdin flush failed: {e}"))?;

        let Some(line) = read_line_bounded(&mut self.stdout, MAX_PLUGIN_RPC_RESPONSE_BYTES).await?
        else {
            // Brief yield so stderr drain task can capture the worker's final error line.
            tokio::time::sleep(Duration::from_millis(25)).await;
            let tail = self.recent_stderr();
            if tail.is_empty() {
                return Err("plugin worker closed stdout unexpectedly".into());
            }
            return Err(format!(
                "plugin worker closed stdout unexpectedly (stderr: {tail})"
            ));
        };
        parse_rpc_envelope(&line, request_id)
    }

    async fn kill(&mut self) {
        let _ = self.child.kill().await;
        self._stderr_task.abort();
        let _ = tokio::time::timeout(Duration::from_millis(200), &mut self._stderr_task).await;
    }
}

impl Drop for SupervisedWorker {
    fn drop(&mut self) {
        self._stderr_task.abort();
    }
}

struct WorkerSlot {
    generation: std::sync::atomic::AtomicU64,
    worker: AsyncMutex<Option<SupervisedWorker>>,
}

impl Default for WorkerSlot {
    fn default() -> Self {
        Self {
            generation: std::sync::atomic::AtomicU64::new(0),
            worker: AsyncMutex::new(None),
        }
    }
}

/// Pool of daemon-supervised persistent plugin worker processes (cleaned up on disable/upgrade/remove)
/// with generation fencing across disable/upgrade and cancellation-safe worker ownership.
#[derive(Default)]
pub struct PluginWorkerPool {
    workers: RwLock<HashMap<String, Arc<WorkerSlot>>>,
}

impl PluginWorkerPool {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn slot_for(&self, plugin_id: &str) -> Arc<WorkerSlot> {
        if let Some(slot) = self
            .workers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(plugin_id)
            .cloned()
        {
            return slot;
        }
        let mut map = self.workers.write().unwrap_or_else(|p| p.into_inner());
        map.entry(plugin_id.to_string())
            .or_insert_with(|| Arc::new(WorkerSlot::default()))
            .clone()
    }

    /// Kill and drop any supervised worker for `plugin_id` (called on hot disable/upgrade/remove),
    /// bumping its generation fence BEFORE acquiring the lock so in-flight callers never revive it.
    pub async fn stop_worker(&self, plugin_id: &str) {
        let slot = self
            .workers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(plugin_id)
            .cloned();
        if let Some(slot) = slot {
            slot.generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut guard = slot.worker.lock().await;
            if let Some(mut worker) = guard.take() {
                worker.kill().await;
            }
        }
    }

    /// Kill and drop every supervised worker in the pool within `budget`, bumping all generation
    /// fences up front so concurrent callers cannot revive workers during daemon shutdown.
    pub async fn stop_all_workers_with_budget(&self, budget: Duration) -> usize {
        let slots: Vec<Arc<WorkerSlot>> = self
            .workers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect();
        for slot in &slots {
            slot.generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let stopped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stop_all = async {
            let mut handles = Vec::with_capacity(slots.len());
            for slot in slots {
                let stopped = Arc::clone(&stopped);
                handles.push(async move {
                    let mut guard = slot.worker.lock().await;
                    if let Some(mut worker) = guard.take() {
                        worker.kill().await;
                        stopped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                });
            }
            for fut in handles {
                fut.await;
            }
        };
        let _ = tokio::time::timeout(budget, stop_all).await;
        stopped.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Phase-level timing breakdown recorded on every supervised plugin worker RPC (`T-1866`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkerRpcTiming {
    pub queue_wait_ms: u64,
    pub spawn_ms: u64,
    pub rpc_ms: u64,
    pub total_ms: u64,
    pub spawned: bool,
}

fn extract_trace_id<'a>(params: &'a Value, fallback_req_id: &'a str) -> &'a str {
    params
        .get("traceId")
        .or_else(|| params.get("trace_id"))
        .or_else(|| params.pointer("/input/traceId"))
        .or_else(|| params.pointer("/input/trace_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_req_id)
}

fn log_worker_rpc_timing(
    binding: &ResolvedExtensionBinding,
    trace_id: &str,
    timeout: Duration,
    timing: WorkerRpcTiming,
    outcome: &str,
) {
    let is_hot_point = matches!(
        binding.binding.point,
        ExtensionPointKind::ProxyRequest | ExtensionPointKind::SessionCredentials
    );
    if outcome != "ok" {
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.worker.rpc_timing",
            plugin_id = %binding.plugin_id,
            point = %binding.binding.point.as_str(),
            rpc = %binding.binding.rpc,
            trace_id = %trace_id,
            queue_wait_ms = timing.queue_wait_ms,
            spawn_ms = timing.spawn_ms,
            rpc_ms = timing.rpc_ms,
            total_ms = timing.total_ms,
            timeout_ms = timeout.as_millis() as u64,
            spawned = timing.spawned,
            outcome = %outcome,
            "plugin worker RPC did not succeed"
        );
    } else if is_hot_point || timing.total_ms >= 50 {
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.worker.rpc_timing",
            plugin_id = %binding.plugin_id,
            point = %binding.binding.point.as_str(),
            rpc = %binding.binding.rpc,
            trace_id = %trace_id,
            queue_wait_ms = timing.queue_wait_ms,
            spawn_ms = timing.spawn_ms,
            rpc_ms = timing.rpc_ms,
            total_ms = timing.total_ms,
            timeout_ms = timeout.as_millis() as u64,
            spawned = timing.spawned,
            outcome = %outcome,
            "plugin worker RPC completed"
        );
    } else {
        tracing::debug!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.worker.rpc_timing",
            plugin_id = %binding.plugin_id,
            point = %binding.binding.point.as_str(),
            rpc = %binding.binding.rpc,
            trace_id = %trace_id,
            queue_wait_ms = timing.queue_wait_ms,
            spawn_ms = timing.spawn_ms,
            rpc_ms = timing.rpc_ms,
            total_ms = timing.total_ms,
            timeout_ms = timeout.as_millis() as u64,
            spawned = timing.spawned,
            outcome = %outcome,
            "plugin worker RPC completed"
        );
    }
}

impl PluginWorkerPool {
    async fn invoke_worker(
        &self,
        binding: &ResolvedExtensionBinding,
        nexus_home: &Path,
        db_token: Option<&str>,
        request_id: &str,
        request_line: &str,
        timeout: Duration,
    ) -> Result<Value, String> {
        self.invoke_worker_with_trace(
            binding,
            nexus_home,
            db_token,
            request_id,
            request_id,
            request_line,
            timeout,
        )
        .await
        .map(|(val, _)| val)
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_worker_with_trace(
        &self,
        binding: &ResolvedExtensionBinding,
        nexus_home: &Path,
        db_token: Option<&str>,
        request_id: &str,
        trace_id: &str,
        request_line: &str,
        timeout: Duration,
    ) -> Result<(Value, WorkerRpcTiming), String> {
        let total_start = tokio::time::Instant::now();
        let deadline = total_start + timeout;
        let slot = self.slot_for(&binding.plugin_id);
        let gen_before = slot.generation.load(std::sync::atomic::Ordering::SeqCst);
        let mut timing = WorkerRpcTiming::default();

        // Total deadline covers BOTH queue/lock wait AND worker spawn + RPC I/O!
        let mut guard = match tokio::time::timeout_at(deadline, slot.worker.lock()).await {
            Ok(g) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                g
            }
            Err(_) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                timing.total_ms = timing.queue_wait_ms;
                log_worker_rpc_timing(binding, trace_id, timeout, timing, "queue_timeout");
                return Err(format!(
                    "plugin '{}' worker queue timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms=0, rpc_ms=0, trace_id={})",
                    binding.plugin_id,
                    timeout.as_millis(),
                    binding.binding.rpc,
                    timing.queue_wait_ms,
                    trace_id,
                ));
            }
        };

        // Generation fence: if plugin was disabled/upgraded while waiting in queue, abort cleanly!
        if slot.generation.load(std::sync::atomic::Ordering::SeqCst) != gen_before {
            timing.total_ms = total_start.elapsed().as_millis() as u64;
            log_worker_rpc_timing(binding, trace_id, timeout, timing, "stale_generation");
            return Err(format!(
                "plugin '{}' was disabled or upgraded while request was queued",
                binding.plugin_id
            ));
        }

        // Take ownership of the worker OUT of `*guard` during the async RPC call!
        // Because `SupervisedWorker` has `kill_on_drop(true)`, if this future is cancelled/dropped
        // mid-call, the child process is immediately killed and `*guard` stays `None` — a stale
        // response from an abandoned call can NEVER be read by the next caller!
        let mut worker = match guard.take() {
            Some(mut existing) => {
                if existing.binary_path == binding.binary_path
                    && existing.child.try_wait().ok().flatten().is_none()
                {
                    existing
                } else {
                    existing.kill().await;
                    let spawn_start = tokio::time::Instant::now();
                    timing.spawned = true;
                    match tokio::time::timeout_at(
                        deadline,
                        SupervisedWorker::spawn(
                            &binding.binary_path,
                            nexus_home,
                            &binding.plugin_id,
                            db_token,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(w)) => {
                            timing.spawn_ms = timing
                                .spawn_ms
                                .saturating_add(spawn_start.elapsed().as_millis() as u64);
                            w
                        }
                        Ok(Err(err)) => {
                            timing.spawn_ms = timing
                                .spawn_ms
                                .saturating_add(spawn_start.elapsed().as_millis() as u64);
                            timing.total_ms = total_start.elapsed().as_millis() as u64;
                            log_worker_rpc_timing(binding, trace_id, timeout, timing, "spawn_error");
                            return Err(err);
                        }
                        Err(_) => {
                            timing.spawn_ms = timing
                                .spawn_ms
                                .saturating_add(spawn_start.elapsed().as_millis() as u64);
                            timing.total_ms = total_start.elapsed().as_millis() as u64;
                            log_worker_rpc_timing(
                                binding,
                                trace_id,
                                timeout,
                                timing,
                                "spawn_timeout",
                            );
                            return Err(format!(
                                "plugin '{}' worker spawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms=0, trace_id={})",
                                binding.plugin_id,
                                timeout.as_millis(),
                                binding.binding.rpc,
                                timing.queue_wait_ms,
                                timing.spawn_ms,
                                trace_id,
                            ));
                        }
                    }
                }
            }
            None => {
                let spawn_start = tokio::time::Instant::now();
                timing.spawned = true;
                match tokio::time::timeout_at(
                    deadline,
                    SupervisedWorker::spawn(
                        &binding.binary_path,
                        nexus_home,
                        &binding.plugin_id,
                        db_token,
                    ),
                )
                .await
                {
                    Ok(Ok(w)) => {
                        timing.spawn_ms = timing
                            .spawn_ms
                            .saturating_add(spawn_start.elapsed().as_millis() as u64);
                        w
                    }
                    Ok(Err(err)) => {
                        timing.spawn_ms = timing
                            .spawn_ms
                            .saturating_add(spawn_start.elapsed().as_millis() as u64);
                        timing.total_ms = total_start.elapsed().as_millis() as u64;
                        log_worker_rpc_timing(binding, trace_id, timeout, timing, "spawn_error");
                        return Err(err);
                    }
                    Err(_) => {
                        timing.spawn_ms = timing
                            .spawn_ms
                            .saturating_add(spawn_start.elapsed().as_millis() as u64);
                        timing.total_ms = total_start.elapsed().as_millis() as u64;
                        log_worker_rpc_timing(binding, trace_id, timeout, timing, "spawn_timeout");
                        return Err(format!(
                            "plugin '{}' worker spawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms=0, trace_id={})",
                            binding.plugin_id,
                            timeout.as_millis(),
                            binding.binding.rpc,
                            timing.queue_wait_ms,
                            timing.spawn_ms,
                            trace_id,
                        ));
                    }
                }
            }
        };

        // Attempt the RPC; if the worker died unexpectedly (closed stdout or broken stdin pipe),
        // restart it once within the remaining deadline before failing (T-1915).
        for attempt in 0..2 {
            let rpc_start = tokio::time::Instant::now();
            match tokio::time::timeout_at(deadline, worker.call(request_id, request_line)).await {
                Ok(Ok(val)) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    // Only return the worker to the pool if the generation did not advance during call!
                    if slot.generation.load(std::sync::atomic::Ordering::SeqCst) == gen_before {
                        *guard = Some(worker);
                    } else {
                        worker.kill().await;
                    }
                    log_worker_rpc_timing(binding, trace_id, timeout, timing, "ok");
                    return Ok((val, timing));
                }
                Ok(Err(err)) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    let is_worker_crash = err.starts_with("plugin worker closed stdout unexpectedly")
                        || err.starts_with("worker stdin ");
                    worker.kill().await;
                    if is_worker_crash
                        && attempt == 0
                        && slot.generation.load(std::sync::atomic::Ordering::SeqCst) == gen_before
                        && tokio::time::Instant::now() < deadline
                    {
                        tracing::warn!(
                            target: "nexus::event",
                            event = "plugin.worker.restarting",
                            plugin_id = %binding.plugin_id,
                            rpc = %binding.binding.rpc,
                            trace_id = %trace_id,
                            reason = %err,
                            "plugin worker exited unexpectedly; respawning and retrying once"
                        );
                        let respawn_start = tokio::time::Instant::now();
                        timing.spawned = true;
                        worker = match tokio::time::timeout_at(
                            deadline,
                            SupervisedWorker::spawn(
                                &binding.binary_path,
                                nexus_home,
                                &binding.plugin_id,
                                db_token,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(w)) => {
                                timing.spawn_ms = timing
                                    .spawn_ms
                                    .saturating_add(respawn_start.elapsed().as_millis() as u64);
                                w
                            }
                            Ok(Err(spawn_err)) => {
                                timing.spawn_ms = timing
                                    .spawn_ms
                                    .saturating_add(respawn_start.elapsed().as_millis() as u64);
                                timing.total_ms = total_start.elapsed().as_millis() as u64;
                                log_worker_rpc_timing(
                                    binding,
                                    trace_id,
                                    timeout,
                                    timing,
                                    "respawn_error",
                                );
                                return Err(spawn_err);
                            }
                            Err(_) => {
                                timing.spawn_ms = timing
                                    .spawn_ms
                                    .saturating_add(respawn_start.elapsed().as_millis() as u64);
                                timing.total_ms = total_start.elapsed().as_millis() as u64;
                                log_worker_rpc_timing(
                                    binding,
                                    trace_id,
                                    timeout,
                                    timing,
                                    "respawn_timeout",
                                );
                                return Err(format!(
                                    "plugin '{}' worker respawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms={}, trace_id={})",
                                    binding.plugin_id,
                                    timeout.as_millis(),
                                    binding.binding.rpc,
                                    timing.queue_wait_ms,
                                    timing.spawn_ms,
                                    timing.rpc_ms,
                                    trace_id,
                                ));
                            }
                        };
                        continue;
                    }
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    log_worker_rpc_timing(binding, trace_id, timeout, timing, "error");
                    return Err(err);
                }
                Err(_) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    worker.kill().await;
                    log_worker_rpc_timing(binding, trace_id, timeout, timing, "rpc_timeout");
                    return Err(format!(
                        "plugin '{}' worker timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms={}, trace_id={})",
                        binding.plugin_id,
                        timeout.as_millis(),
                        binding.binding.rpc,
                        timing.queue_wait_ms,
                        timing.spawn_ms,
                        timing.rpc_ms,
                        trace_id,
                    ));
                }
            }
        }
        timing.total_ms = total_start.elapsed().as_millis() as u64;
        log_worker_rpc_timing(binding, trace_id, timeout, timing, "error");
        Err(format!(
            "plugin '{}' worker failed on '{}'",
            binding.plugin_id, binding.binding.rpc
        ))
    }
}

/// Bounded one-shot subprocess invocation (`<binary> --plugin-rpc <rpc>`).
async fn invoke_oneshot(
    binding: &ResolvedExtensionBinding,
    nexus_home: &Path,
    db_token: Option<&str>,
    request_id: &str,
    request_line: &str,
    timeout: Duration,
) -> Result<Value, String> {
    let mut cmd = build_plugin_command(&binding.binary_path)?;
    cmd.args(["--plugin-rpc", &binding.binding.rpc]);
    apply_plugin_subprocess_env(&mut cmd, nexus_home, &binding.plugin_id, db_token);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn plugin oneshot {}: {e}", binding.binary_path.display()))?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| "oneshot stdin unavailable".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "oneshot stdout unavailable".to_string())?;

    let fut = async {
        stdin
            .write_all(request_line.as_bytes())
            .await
            .map_err(|e| format!("oneshot stdin write: {e}"))?;
        stdin
            .write_all(b"\n")
            .await
            .map_err(|e| format!("oneshot stdin newline: {e}"))?;
        drop(stdin);

        let mut reader = BufReader::new(stdout);
        let line_opt = read_line_bounded(&mut reader, MAX_PLUGIN_RPC_RESPONSE_BYTES).await?;
        let status = child
            .wait()
            .await
            .map_err(|e| format!("oneshot wait: {e}"))?;
        if !status.success() {
            return Err(format!(
                "plugin '{}' oneshot exited with status {:?}",
                binding.plugin_id,
                status.code()
            ));
        }
        let Some(line) = line_opt else {
            return Err("plugin oneshot returned empty stdout".into());
        };
        parse_rpc_envelope(&line, request_id)
    };

    match tokio::time::timeout(timeout, fut).await {
        Ok(res) => res,
        Err(_) => {
            let _ = child.kill().await;
            Err(format!(
                "plugin '{}' oneshot timed out after {} ms on '{}'",
                binding.plugin_id,
                timeout.as_millis(),
                binding.binding.rpc
            ))
        }
    }
}

fn parse_rpc_envelope(line: &str, expected_id: &str) -> Result<Value, String> {
    let doc: Value = serde_json::from_str(line.trim())
        .map_err(|e| format!("invalid JSON-RPC response from plugin: {e}"))?;
    let Some(obj) = doc.as_object() else {
        return Err("plugin JSON-RPC response must be an object".into());
    };
    let reply_id = obj.get("id").and_then(|v| v.as_str());
    if reply_id != Some(expected_id) {
        return Err(format!(
            "mismatched JSON-RPC reply id: expected '{expected_id}', got {:?}",
            obj.get("id")
        ));
    }
    if let Some(err) = obj.get("error") {
        if !err.is_null() {
            let code = err.get("code").and_then(|v| v.as_str());
            let msg = err
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("plugin returned RPC error");
            return match code {
                Some(c) if !c.is_empty() => Err(format!("[{c}] {msg}")),
                _ => Err(msg.to_string()),
            };
        }
    }
    match obj.get("result") {
        Some(res) => Ok(res.clone()),
        None => Err("JSON-RPC response missing required 'result' field".into()),
    }
}

fn map_plugin_control_err(op: &str, err: String) -> ContractError {
    if let Some(rest) = err.strip_prefix('[') {
        if let Some((code_tag, msg)) = rest.split_once("] ") {
            let code = match code_tag {
                "invalid_identifier" | "invalid_arguments" => codes::INVALID_PARAMS,
                "conflict" => codes::CONFLICT,
                "permission_denied" => codes::FORBIDDEN,
                _ => codes::INTERNAL_ERROR,
            };
            return ContractError {
                code,
                message: msg.to_string(),
            };
        }
    }
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("mcp.hub.control '{op}' failed: {err}"),
    }
}

fn build_rpc_request_line(
    point: ExtensionPointKind,
    rpc: &str,
    params: &Value,
) -> (String, String) {
    let req_id = uuid::Uuid::new_v4().to_string();
    let line = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "point": point.as_str(),
        "method": rpc,
        "params": params,
    })
    .to_string();
    (req_id, line)
}

/// Proxy decision returned by `proxy.request` extension point chain.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyRequestDecision {
    #[serde(default = "default_allow_true")]
    pub allow: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_failure_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_override: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub headers_set: BTreeMap<String, String>,
    #[serde(default)]
    pub headers_unset: Vec<String>,
}

fn default_allow_true() -> bool {
    true
}

impl Default for ProxyRequestDecision {
    fn default() -> Self {
        Self {
            allow: true,
            reason: None,
            account_ref: None,
            credential_revision: None,
            credential_fingerprint: None,
            credential_state: None,
            refresh_failure_kind: None,
            upstream_url: None,
            upstream_override: None,
            headers: BTreeMap::new(),
            headers_set: BTreeMap::new(),
            headers_unset: Vec::new(),
        }
    }
}

/// Session context result assembled across `session.context` extension points in ascending order.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionContextResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_pointer_line: Option<String>,
    #[serde(default)]
    pub extra_lines: Vec<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
}

/// Session credentials assembled across `session.credentials` extension points.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCredentialsResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_scope_id: Option<String>,
    #[serde(default)]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub env_set: BTreeMap<String, String>,
    #[serde(default)]
    pub env_unset: Vec<String>,
    #[serde(default)]
    pub ephemeral_paths: Vec<String>,
    #[serde(default)]
    pub delete_once_read: bool,
    #[serde(default)]
    pub cleanup_on_exit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opaque_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_mode: Option<String>,
    #[serde(default)]
    pub passthrough: bool,
}

/// Extension point runtime dispatcher backed by [`PluginManager`] and [`PluginWorkerPool`].
pub struct PluginRuntime {
    manager: Arc<PluginManager>,
    workers: Arc<PluginWorkerPool>,
    /// Whether the local proxy supervisor is confirmed running and ready to intercept model
    /// traffic (`false` by default until `main.rs` confirms proxy supervisor readiness).
    proxy_routing_ready: Arc<AtomicBool>,
    /// Optional live proxy base URL advertised when the local proxy supervisor is ready.
    proxy_base_url: Arc<RwLock<Option<String>>>,
    /// Deduplication set for one-shot launch pass-through notices when accounts is degraded/unattached.
    degraded_passthrough_notices: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

impl PluginRuntime {
    pub fn new(
        manager: Arc<PluginManager>,
        workers: Arc<PluginWorkerPool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            manager,
            workers,
            proxy_routing_ready: Arc::new(AtomicBool::new(false)),
            proxy_base_url: Arc::new(RwLock::new(None)),
            degraded_passthrough_notices: Arc::new(std::sync::Mutex::new(
                std::collections::HashSet::new(),
            )),
        })
    }

    /// Record a launch pass-through notice key once; returns `true` only on the first occurrence.
    pub fn record_degraded_passthrough_notice_once(&self, key: &str) -> bool {
        let mut seen = self
            .degraded_passthrough_notices
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        seen.insert(key.to_string())
    }

    /// Number of distinct launch pass-through notices recorded on this runtime.
    pub fn degraded_passthrough_notice_count(&self) -> usize {
        self.degraded_passthrough_notices
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len()
    }

    /// Record whether the local proxy supervisor is live and ready to handle proxied traffic,
    /// along with its listening base URL when ready.
    pub fn set_proxy_routing_endpoint(&self, base_url: Option<String>) {
        let ready = base_url.as_deref().is_some_and(|u| !u.trim().is_empty());
        *self
            .proxy_base_url
            .write()
            .unwrap_or_else(|p| p.into_inner()) = if ready { base_url } else { None };
        self.proxy_routing_ready.store(ready, Ordering::Release);
    }

    /// True when the daemon's proxy supervisor is confirmed running and ready.
    pub fn is_proxy_routing_ready(&self) -> bool {
        self.proxy_routing_ready.load(Ordering::Acquire)
    }

    /// Live proxy base URL advertised by the daemon's proxy supervisor, if ready.
    pub fn proxy_base_url(&self) -> Option<String> {
        self.proxy_base_url
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn workers(&self) -> &Arc<PluginWorkerPool> {
        &self.workers
    }

    /// Invoke one resolved binding respecting its transport mode and tightened timeout ceiling.
    async fn invoke_binding(
        &self,
        binding: &ResolvedExtensionBinding,
        params: &Value,
    ) -> Result<Value, String> {
        let timeout = Duration::from_millis(binding.effective_timeout_ms.max(1));
        let (req_id, req_line) =
            build_rpc_request_line(binding.binding.point, &binding.binding.rpc, params);
        let trace_id = extract_trace_id(params, &req_id);
        let db_token = self.manager.db_token_for(&binding.plugin_id);
        match binding.binding.transport {
            PluginTransportMode::Oneshot => {
                invoke_oneshot(
                    binding,
                    self.manager.nexus_home(),
                    db_token.as_deref(),
                    &req_id,
                    &req_line,
                    timeout,
                )
                .await
            }
            PluginTransportMode::Worker => {
                self.workers
                    .invoke_worker_with_trace(
                        binding,
                        self.manager.nexus_home(),
                        db_token.as_deref(),
                        &req_id,
                        trace_id,
                        &req_line,
                        timeout,
                    )
                    .await
                    .map(|(val, _)| val)
            }
        }
    }

    fn handle_dispatch_error(
        binding: &ResolvedExtensionBinding,
        err: String,
    ) -> Result<(), ContractError> {
        match binding.binding.fail_mode {
            PluginFailMode::Open => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.rpc.failed_open",
                    plugin_id = %binding.plugin_id,
                    point = %binding.binding.point.as_str(),
                    rpc = %binding.binding.rpc,
                    error = %err,
                    "extension point failed open; continuing"
                );
                Ok(())
            }
            PluginFailMode::Closed => {
                tracing::error!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "plugin.rpc.failed_closed",
                    plugin_id = %binding.plugin_id,
                    point = %binding.binding.point.as_str(),
                    rpc = %binding.binding.rpc,
                    error = %err,
                    "extension point failed closed; aborting operation"
                );
                Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!(
                        "fail-closed plugin '{}' on '{}': {err}",
                        binding.plugin_id,
                        binding.binding.point.as_str()
                    ),
                })
            }
        }
    }

    /// 1. `session.resolve`: returns first non-null resolution in ascending `(order, plugin_id)` order.
    /// Zero-plugin fast path returns `Ok(None)` immediately.
    pub async fn dispatch_session_resolve(&self, params: Value) -> Result<Option<Value>, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::SessionResolve,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self.manager.has_bindings_for(ExtensionPointKind::SessionResolve) {
            return Ok(None);
        }
        for binding in self.manager.bindings_for(ExtensionPointKind::SessionResolve) {
            match self.invoke_binding(&binding, &params).await {
                Ok(val) if !val.is_null() => return Ok(Some(val)),
                Ok(_) => continue,
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(None)
    }

    /// 2. `auth.claims`: merges claims object fields in ascending `(order, plugin_id)` order.
    /// Zero-plugin fast path returns empty map immediately.
    pub async fn dispatch_auth_claims(
        &self,
        params: Value,
    ) -> Result<BTreeMap<String, Value>, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::AuthClaims,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self.manager.has_bindings_for(ExtensionPointKind::AuthClaims) {
            return Ok(BTreeMap::new());
        }
        let mut merged = BTreeMap::new();
        for binding in self.manager.bindings_for(ExtensionPointKind::AuthClaims) {
            match self.invoke_binding(&binding, &params).await {
                Ok(Value::Object(map)) => {
                    for (k, v) in map {
                        merged.insert(k, v);
                    }
                }
                Ok(Value::Null) => continue,
                Ok(_) => {
                    Self::handle_dispatch_error(
                        &binding,
                        "auth.claims result must be a JSON object or null".into(),
                    )?;
                }
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(merged)
    }

    /// 3. `session.credentials`: merges launch env overrides & opaque handle in order.
    /// Never logs credential values; fail-closed aborts launch without falling back to host defaults.
    pub async fn dispatch_session_credentials(
        &self,
        params: Value,
    ) -> Result<SessionCredentialsResult, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::SessionCredentials,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self
            .manager
            .has_bindings_for(ExtensionPointKind::SessionCredentials)
        {
            return Ok(SessionCredentialsResult::default());
        }
        let mut out = SessionCredentialsResult::default();
        for binding in self
            .manager
            .bindings_for(ExtensionPointKind::SessionCredentials)
        {
            match self.invoke_binding(&binding, &params).await {
                Ok(Value::Null) => continue,
                Ok(val) => {
                    let part = match serde_json::from_value::<SessionCredentialsResult>(val) {
                        Ok(p) => p,
                        Err(e) => {
                            Self::handle_dispatch_error(
                                &binding,
                                format!("invalid session.credentials response: {e}"),
                            )?;
                            continue;
                        }
                    };
                    out.env_overrides.extend(part.env_overrides);
                    for (k, v) in part.env_set {
                        out.env_overrides.insert(k.clone(), v.clone());
                        out.env_set.insert(k, v);
                    }
                    out.env_unset.extend(part.env_unset);
                    out.ephemeral_paths.extend(part.ephemeral_paths);
                    out.delete_once_read |= part.delete_once_read;
                    out.cleanup_on_exit |= part.cleanup_on_exit;
                    if part.credential_scope_id.is_some() {
                        out.credential_scope_id = part.credential_scope_id;
                    }
                    if part.opaque_handle.is_some() {
                        out.opaque_handle = part.opaque_handle;
                    }
                    if part.expected_handle.is_some() {
                        out.expected_handle = part.expected_handle;
                    }
                    if part.profile_mode.is_some() {
                        out.profile_mode = part.profile_mode;
                    }
                    out.passthrough |= part.passthrough;
                    if !out.env_overrides.is_empty()
                        || !out.env_set.is_empty()
                        || out.credential_scope_id.is_some()
                        || out.opaque_handle.is_some()
                    {
                        out.passthrough = false;
                    }
                }
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(out)
    }

    /// 4. `proxy.request`: evaluates allow/deny/route in ascending order; explicit `allow: false`
    /// short-circuits immediately; fail-closed aborts on plugin error.
    pub async fn dispatch_proxy_request(
        &self,
        params: Value,
    ) -> Result<ProxyRequestDecision, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::ProxyRequest,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self.manager.has_bindings_for(ExtensionPointKind::ProxyRequest) {
            return Ok(ProxyRequestDecision::default());
        }
        let mut decision = ProxyRequestDecision::default();
        for binding in self.manager.bindings_for(ExtensionPointKind::ProxyRequest) {
            match self.invoke_binding(&binding, &params).await {
                Ok(Value::Null) => continue,
                Ok(val) => {
                    let step = match serde_json::from_value::<ProxyRequestDecision>(val) {
                        Ok(s) => s,
                        Err(e) => {
                            Self::handle_dispatch_error(
                                &binding,
                                format!("invalid proxy.request response: {e}"),
                            )?;
                            continue;
                        }
                    };
                    decision.headers.extend(step.headers);
                    for (k, v) in step.headers_set {
                        decision.headers.insert(k.clone(), v.clone());
                        decision.headers_set.insert(k, v);
                    }
                    decision.headers_unset.extend(step.headers_unset);
                    if step.account_ref.is_some() {
                        decision.account_ref = step.account_ref;
                    }
                    if step.credential_revision.is_some() {
                        decision.credential_revision = step.credential_revision;
                    }
                    if step.credential_fingerprint.is_some() {
                        decision.credential_fingerprint = step.credential_fingerprint;
                    }
                    if step.credential_state.is_some() {
                        decision.credential_state = step.credential_state;
                    }
                    if step.refresh_failure_kind.is_some() {
                        decision.refresh_failure_kind = step.refresh_failure_kind;
                    }
                    if step.upstream_url.is_some() {
                        decision.upstream_url = step.upstream_url;
                    }
                    if step.upstream_override.is_some() {
                        decision.upstream_url = step.upstream_override.clone();
                        decision.upstream_override = step.upstream_override;
                    }
                    if !step.allow {
                        decision.allow = false;
                        decision.reason = step.reason.or_else(|| {
                            Some(format!("denied by plugin '{}'", binding.plugin_id))
                        });
                        return Ok(decision);
                    }
                }
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(decision)
    }

    /// 5. `session.context`: runs in ascending `(order, plugin_id)` order so higher-order plugins
    /// (e.g., PACT at 500) override lower-order plugins (e.g., identities at 100) for
    /// `startPointerLine`, while accumulating `extraLines` and `metadata`.
    pub async fn dispatch_session_context(
        &self,
        params: Value,
    ) -> Result<SessionContextResult, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::SessionContext,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self.manager.has_bindings_for(ExtensionPointKind::SessionContext) {
            return Ok(SessionContextResult::default());
        }
        let mut out = SessionContextResult::default();
        for binding in self.manager.bindings_for(ExtensionPointKind::SessionContext) {
            let step_params = json!({
                "input": params,
                "current": out,
            });
            match self.invoke_binding(&binding, &step_params).await {
                Ok(Value::Null) => continue,
                Ok(val) => {
                    match serde_json::from_value::<SessionContextResult>(val) {
                        Ok(part) => {
                            if part.start_pointer_line.is_some() {
                                out.start_pointer_line = part.start_pointer_line;
                            }
                            out.extra_lines.extend(part.extra_lines);
                            out.metadata.extend(part.metadata);
                        }
                        Err(e) => {
                            Self::handle_dispatch_error(
                                &binding,
                                format!("invalid session.context payload: {e}"),
                            )?;
                        }
                    }
                }
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(out)
    }

    /// 6. `lifecycle.transition`: broadcasts session lifecycle transition observations in order.
    /// Zero-plugin fast path returns `0` immediately.
    pub async fn dispatch_lifecycle_transition(&self, params: Value) -> Result<usize, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::LifecycleTransition,
            std::time::Duration::from_secs(30),
        )
        .await?;
        if !self
            .manager
            .has_bindings_for(ExtensionPointKind::LifecycleTransition)
        {
            return Ok(0);
        }
        let mut notified = 0usize;
        for binding in self
            .manager
            .bindings_for(ExtensionPointKind::LifecycleTransition)
        {
            match self.invoke_binding(&binding, &params).await {
                Ok(_) => notified += 1,
                Err(err) => Self::handle_dispatch_error(&binding, err)?,
            }
        }
        Ok(notified)
    }

    /// Deterministic owner resolution for `mcp.tools` shared by BOTH `list` and `call`:
    /// among all enabled bindings whose declared `toolPrefix` matches `tool_name`, choose the
    /// longest matching prefix (tie-breaking by ascending `(order, plugin_id)`).
    fn matching_prefix_owner<'a>(
        bindings: &'a [ResolvedExtensionBinding],
        tool_name: &str,
    ) -> Option<&'a ResolvedExtensionBinding> {
        bindings
            .iter()
            .filter(|b| {
                b.binding
                    .tool_prefix
                    .as_deref()
                    .is_some_and(|p| tool_name.starts_with(p))
            })
            .max_by(|a, b| {
                let len_a = a.binding.tool_prefix.as_deref().map_or(0, str::len);
                let len_b = b.binding.tool_prefix.as_deref().map_or(0, str::len);
                len_a
                    .cmp(&len_b)
                    .then_with(|| b.binding.order.cmp(&a.binding.order))
                    .then_with(|| b.plugin_id.cmp(&a.plugin_id))
            })
    }

    /// 7a. `mcp.tools` (list): queries enabled plugins binding `mcp.tools` and enforces declared
    /// `toolPrefix` namespacing (matching `call` via longest-prefix ownership).
    ///
    /// T-1923 Slice 3: MCP access grants are owned exclusively by the single MCP Hub plugin —
    /// core does NOT maintain a duplicate grant table here; `plugin.mcp.list_tools` on
    /// `daemon-ipc.sock` is restricted to the MCP Hub / strict local operator, which enforces Hub
    /// grants before surfacing tools to agents.
    pub async fn list_granted_mcp_tools(
        &self,
        caller_agent_id: Option<&str>,
        is_operator: bool,
    ) -> Result<Vec<PluginMcpToolDef>, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::McpTools,
            std::time::Duration::from_secs(30),
        )
        .await?;
        let bindings = self.manager.bindings_for(ExtensionPointKind::McpTools);
        if bindings.is_empty() {
            return Ok(Vec::new());
        }
        let mut tools = Vec::new();
        let mut seen_names = std::collections::HashSet::new();
        for binding in &bindings {
            let params = json!({
                "action": "list",
                "callerAgentId": caller_agent_id,
                "isOperator": is_operator,
            });
            match self.invoke_binding(binding, &params).await {
                Ok(val) => {
                    let raw_list = val
                        .get("tools")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    for item in raw_list {
                        let Ok(mut def) = serde_json::from_value::<PluginMcpToolDef>(item) else {
                            continue;
                        };
                        if let Some(ref required_prefix) = binding.binding.tool_prefix {
                            if !def.name.starts_with(required_prefix) {
                                tracing::warn!(
                                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                                    event = "plugin.mcp.prefix_violation",
                                    plugin_id = %binding.plugin_id,
                                    tool = %def.name,
                                    required_prefix = %required_prefix,
                                    "dropped plugin MCP tool violating declared toolPrefix"
                                );
                                continue;
                            }
                        }
                        // Ensure `list` and `call` agree on the owning provider when prefixes overlap!
                        if let Some(owner) = Self::matching_prefix_owner(&bindings, &def.name) {
                            if owner.plugin_id != binding.plugin_id {
                                continue;
                            }
                        }
                        if !seen_names.insert(def.name.clone()) {
                            continue;
                        }
                        def.plugin_id = binding.plugin_id.clone();
                        def.plugin_display_name = binding
                            .plugin_display_name
                            .clone()
                            .or_else(|| Some(binding.plugin_id.clone()));
                        tools.push(def);
                    }
                }
                Err(err) => {
                    // `mcp.tools` list always degrades open so one broken plugin never hides other
                    // plugins' tools.
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.rpc.failed_open",
                        plugin_id = %binding.plugin_id,
                        point = "mcp.tools",
                        rpc = %binding.binding.rpc,
                        error = %err,
                        "mcp.tools list failed for plugin; skipping"
                    );
                }
            }
        }
        Ok(tools)
    }

    /// 7b. `mcp.tools` (call): verifies the owning plugin is enabled in live `PluginManager` and
    /// dispatches the tool call with Hub-attested `(caller_agent_id, is_operator)`.
    ///
    /// T-1923 Slice 3: authoritative MCP grant enforcement lives strictly inside the single MCP
    /// Hub plugin; direct agent calls on `plugin.mcp.call_tool` are rejected at `daemon-ipc`.
    pub async fn call_granted_mcp_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        caller_agent_id: Option<&str>,
        is_operator: bool,
    ) -> Result<Value, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::McpTools,
            std::time::Duration::from_secs(30),
        )
        .await?;

        let bindings = self.manager.bindings_for(ExtensionPointKind::McpTools);
        if bindings.is_empty() {
            return Err(ContractError {
                code: codes::NOT_FOUND,
                message: format!("MCP tool '{tool_name}' is unavailable (no enabled plugin)"),
            });
        }

        // Match owning binding by longest declared `toolPrefix` first (matching `list`), else probe
        // prefix-less enabled `mcp.tools` bindings whose `list` advertises `tool_name`.
        let mut target: Option<ResolvedExtensionBinding> =
            Self::matching_prefix_owner(&bindings, tool_name).cloned();

        if target.is_none() {
            for b in &bindings {
                if b.binding.tool_prefix.is_some() {
                    continue;
                }
                let list_params = json!({
                    "action": "list",
                    "callerAgentId": caller_agent_id,
                    "isOperator": is_operator,
                });
                if let Ok(val) = self.invoke_binding(b, &list_params).await {
                    let found = val
                        .get("tools")
                        .and_then(|v| v.as_array())
                        .is_some_and(|arr| {
                            arr.iter()
                                .any(|t| t.get("name").and_then(|n| n.as_str()) == Some(tool_name))
                        });
                    if found {
                        target = Some(b.clone());
                        break;
                    }
                }
            }
        }

        let Some(binding) = target else {
            return Err(ContractError {
                code: codes::NOT_FOUND,
                message: format!("MCP tool '{tool_name}' not provided by any enabled plugin"),
            });
        };

        // Re-check enabled status right before dispatch (closes narrow hot-disable race).
        if !self.manager.is_enabled(&binding.plugin_id) {
            return Err(ContractError {
                code: codes::NOT_FOUND,
                message: format!(
                    "MCP tool '{tool_name}' unavailable: plugin '{}' was disabled",
                    binding.plugin_id
                ),
            });
        }

        let call_params = json!({
            "action": "call",
            "tool": tool_name,
            "arguments": arguments,
            "callerAgentId": caller_agent_id,
            "isOperator": is_operator,
        });
        self.invoke_binding(&binding, &call_params)
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("plugin '{}' MCP tool '{tool_name}' failed: {err}", binding.plugin_id),
            })
    }

    // ---- Persistent Agent Inbox Seam (capability-resolved, zero hardcoded plugin IDs) ----

    fn identities_inbox_binding(&self) -> Option<ResolvedExtensionBinding> {
        self.manager
            .bindings_for(ExtensionPointKind::McpTools)
            .into_iter()
            .find(|b| {
                b.binding.tool_prefix.as_deref() == Some("inbox__")
                    || self
                        .manager
                        .plugin_has_capability(&b.plugin_id, "identities.inbox")
            })
    }

    /// True when at least one enabled plugin provides `point`.
    pub fn has_enabled_point(&self, point: ExtensionPointKind) -> bool {
        !self.manager.bindings_for(point).is_empty()
    }

    /// True when at least one currently enabled plugin declares `capability`.
    pub fn has_enabled_capability(&self, capability: &str) -> bool {
        self.manager.has_enabled_capability(capability)
    }

    /// Wait (bounded by `timeout`) until daemon post-IPC plugin storage migrations have settled.
    pub async fn wait_for_boot_migrations(&self, timeout: std::time::Duration) -> bool {
        self.manager.wait_for_boot_migrations(timeout).await
    }

    /// Wait for post-IPC boot migrations to settle AND verify that no enabled fail-closed plugin
    /// for `point` failed boot activation/migration.
    pub async fn wait_and_check_point_ready(
        &self,
        point: ExtensionPointKind,
        timeout: std::time::Duration,
    ) -> Result<(), ContractError> {
        self.manager.wait_and_check_point_ready(point, timeout).await
    }

    /// True once daemon post-IPC plugin storage migrations have settled.
    pub fn is_boot_migrations_settled(&self) -> bool {
        self.manager.is_boot_migrations_settled()
    }

    /// Plugins that failed boot activation or migration on this runtime.
    pub fn failed_boot_plugins(&self) -> Vec<crate::daemon::plugin_manager::FailedBootPlugin> {
        self.manager.failed_boot_plugins()
    }

    /// True when the `identities` plugin is enabled and serving the persistent `inbox.db`.
    pub fn has_identities_inbox(&self) -> bool {
        self.identities_inbox_binding().is_some()
    }

    /// Dispatch a control operation (`grants.*`, `tokens.*`, `health`, `providers.list`) to the
    /// enabled `mcp.hub.control` plugin over plugin IPC (stdio worker / oneshot, zero HTTP).
    /// Returns `Ok(None)` when no plugin provides `mcp.hub.control`.
    pub async fn dispatch_mcp_hub_control(
        &self,
        op: &str,
        payload: Value,
    ) -> Result<Option<Value>, ContractError> {
        let bindings = self.manager.bindings_for(ExtensionPointKind::McpHubControl);
        let Some(binding) = bindings.into_iter().next() else {
            return Ok(None);
        };
        let params = json!({
            "op": op,
            "payload": payload,
        });
        let val = self
            .invoke_binding(&binding, &params)
            .await
            .map_err(|err| map_plugin_control_err(op, err))?;
        Ok(Some(val))
    }

    /// Hand off one undelivered addressed message from core transport into the `identities`
    /// persistent `inbox.db`. Returns `Ok(None)` when `identities` is not enabled (core then
    /// retains the undelivered message in `transport.db` until the same session resumes).
    pub async fn dispatch_inbox_handoff(&self, msg: Value) -> Result<Option<bool>, ContractError> {
        self.manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let Some(binding) = self.identities_inbox_binding() else {
            return Ok(None);
        };
        let params = json!({
            "action": "call",
            "tool": "inbox__handoff",
            "arguments": msg,
            "isOperator": true,
        });
        let val = self
            .invoke_binding(&binding, &params)
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("identities inbox handoff failed: {err}"),
            })?;
        Ok(Some(
            val.get("inserted").and_then(|v| v.as_bool()).unwrap_or(false),
        ))
    }

    /// Drain undelivered messages for `agent_id` in strict FIFO order from `inbox.db`.
    /// Returns `Ok(None)` when `identities` is not enabled.
    pub async fn dispatch_inbox_drain(
        &self,
        agent_id: &str,
        limit: usize,
    ) -> Result<Option<Vec<Value>>, ContractError> {
        self.manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let Some(binding) = self.identities_inbox_binding() else {
            return Ok(None);
        };
        let params = json!({
            "action": "call",
            "tool": "inbox__drain",
            "arguments": { "agentId": agent_id, "limit": limit },
            "isOperator": true,
        });
        let val = self
            .invoke_binding(&binding, &params)
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("identities inbox drain failed: {err}"),
            })?;
        Ok(Some(
            val.get("messages")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default(),
        ))
    }

    /// Reconcile a bounded batch after the core receipt commit. Missing or
    /// ambiguous worker responses never retire the cursor. Replaying is safe.
    pub async fn apply_inbox_receipts(
        &self,
        store: &nexus_store::Store,
    ) -> Result<usize, nexus_common::NexusError> {
        use nexus_store::repos::thread_history;
        use nexus_common::NexusError;
        let Some(binding) = self.identities_inbox_binding() else { return Ok(0); };
        if !store.has_split_authority() { return Ok(0); }
        let keys = thread_history::inbox_pending(store).await?;
        if keys.is_empty() {return Ok(0);}
        let cleanup = store.delivery_retention().dm_cleanup_on_delivery;
        let response = self.invoke_binding(&binding, &json!({
            "action":"call", "tool":"inbox__apply_receipts", "isOperator":true,
            "arguments":{"keys":keys, "cleanup":cleanup}
        })).await.map_err(|_| NexusError::Store("inbox receipt worker unavailable".into()))?;
        if response.get("verified").and_then(Value::as_u64) != Some(keys.len() as u64) {
            return Err(NexusError::Store("incomplete inbox acknowledgement".into()));
        }
        thread_history::inbox_confirm(store, &keys).await?;
        let applied = response.get("applied").and_then(serde_json::Value::as_u64);
        tracing::info!(
            target: "nexus::delivery",
            event = "delivery.inbox.applied",
            count = keys.len(),
            applied,
            cleanup
        );
        Ok(keys.len())
    }

    /// Thin-wrapper list query against `identities` persistent inbox (used by `nexus msg history`).
    /// Applies `from_name` and `before_ms` filters in SQL BEFORE `LIMIT` so older pages are never
    /// dropped.
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch_inbox_list(
        &self,
        caller_agent_id: Option<&str>,
        is_operator: bool,
        target_agent_id: Option<&str>,
        state: Option<&str>,
        from_name: Option<&str>,
        before_ms: Option<i64>,
        limit: usize,
    ) -> Result<Option<Vec<Value>>, ContractError> {
        self.dispatch_inbox_list_page(
            caller_agent_id,
            is_operator,
            target_agent_id,
            state,
            from_name,
            before_ms,
            limit,
            0,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch_inbox_list_page(
        &self,
        caller_agent_id: Option<&str>,
        is_operator: bool,
        target_agent_id: Option<&str>,
        state: Option<&str>,
        from_name: Option<&str>,
        before_ms: Option<i64>,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Vec<Value>>, ContractError> {
        self.manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let Some(binding) = self.identities_inbox_binding() else {
            return Ok(None);
        };
        let mut args = json!({ "limit": limit, "offset": offset });
        if let Some(aid) = target_agent_id {
            args["agentId"] = json!(aid);
        }
        if let Some(st) = state {
            args["state"] = json!(st);
        }
        if let Some(peer) = from_name {
            args["fromName"] = json!(peer);
        }
        if let Some(before) = before_ms {
            args["beforeMs"] = json!(before);
        }
        let params = json!({
            "action": "call",
            "tool": "inbox__list",
            "arguments": args,
            "callerAgentId": caller_agent_id,
            "isOperator": is_operator,
        });
        let val = self
            .invoke_binding(&binding, &params)
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("identities inbox list failed: {err}"),
            })?;
        Ok(Some(
            val.get("messages")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default(),
        ))
    }

    /// Direct O(1) lookup of one persistent inbox message by `messageId` via `inbox__read`.
    pub async fn dispatch_inbox_read(
        &self,
        caller_agent_id: Option<&str>,
        is_operator: bool,
        target_agent_id: Option<&str>,
        message_id: &str,
    ) -> Result<Option<Value>, ContractError> {
        self.manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let Some(binding) = self.identities_inbox_binding() else {
            return Ok(None);
        };
        let mut args = json!({ "messageId": message_id });
        if let Some(aid) = target_agent_id {
            args["agentId"] = json!(aid);
        }
        let params = json!({
            "action": "call",
            "tool": "inbox__read",
            "arguments": args,
            "callerAgentId": caller_agent_id,
            "isOperator": is_operator,
        });
        match self.invoke_binding(&binding, &params).await {
            Ok(val) => Ok(val.get("message").cloned()),
            Err(err) => {
                // `inbox__read` returns a not-found error when the message is absent from
                // persistent inbox (e.g. still only in transport.db or non-DM).
                let lower = err.to_string().to_ascii_lowercase();
                if lower.contains("not found") {
                    Ok(None)
                } else {
                    Err(ContractError {
                        code: codes::INTERNAL_ERROR,
                        message: format!("identities inbox read failed: {err}"),
                    })
                }
            }
        }
    }

    /// Thin-wrapper search query against `identities` persistent inbox (used by `nexus msg search`).
    /// Applies `from_name` and `before_ms` filters in SQL BEFORE `LIMIT`.
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch_inbox_search(
        &self,
        caller_agent_id: Option<&str>,
        is_operator: bool,
        target_agent_id: Option<&str>,
        query: &str,
        from_name: Option<&str>,
        before_ms: Option<i64>,
        limit: usize,
    ) -> Result<Option<Vec<Value>>, ContractError> {
        self.manager
            .ensure_boot_migrations_ready(std::time::Duration::from_secs(30))
            .await?;
        let Some(binding) = self.identities_inbox_binding() else {
            return Ok(None);
        };
        let mut args = json!({ "query": query, "limit": limit });
        if let Some(aid) = target_agent_id {
            args["agentId"] = json!(aid);
        }
        if let Some(peer) = from_name {
            args["fromName"] = json!(peer);
        }
        if let Some(before) = before_ms {
            args["beforeMs"] = json!(before);
        }
        let params = json!({
            "action": "call",
            "tool": "inbox__search",
            "arguments": args,
            "callerAgentId": caller_agent_id,
            "isOperator": is_operator,
        });
        let val = self
            .invoke_binding(&binding, &params)
            .await
            .map_err(|err| ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("identities inbox search failed: {err}"),
            })?;
        Ok(Some(
            val.get("messages")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default(),
        ))
    }

    /// Resolve effective identity claims (`tier`, `grants`, `status`) via `auth.claims`, with
    /// safe zero-plugin fallback (`tier: "agent"`, `grants: []`).
    pub async fn resolve_effective_claims(&self, agent_id: &str) -> Result<Value, ContractError> {
        let claims = self
            .dispatch_auth_claims(json!({ "agentId": agent_id }))
            .await?;
        if claims.is_empty() {
            return Ok(json!({
                "agentId": agent_id,
                "tier": "agent",
                "grants": [],
            }));
        }
        Ok(serde_json::to_value(claims).unwrap_or_else(|_| json!({})))
    }

    /// Resolve the session start pointer line via `session.context` (order 100 `identities`,
    /// overridable by order 500 `pact`), returning `None` when no plugin provides one.
    pub async fn resolve_session_start_pointer(
        &self,
        agent_id: &str,
        session_id: &str,
        name: Option<&str>,
    ) -> Result<Option<String>, ContractError> {
        let ctx = self
            .dispatch_session_context(json!({
                "agentId": agent_id,
                "sessionId": session_id,
                "name": name,
            }))
            .await?;
        Ok(ctx.start_pointer_line)
    }
}

#[cfg(all(test, unix))]
mod worker_restart_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn worker_pool_auto_restarts_after_unexpected_exit_and_captures_stderr() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let marker = dir.path().join("crashed-once");
        let script = dir.path().join("flaky-worker.sh");
        // First invocation crashes with a diagnostic stderr line; second succeeds.
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nif [ ! -f '{m}' ]; then\n  touch '{m}'\n  echo 'keyring locked on cold boot' >&2\n  exit 1\nfi\nwhile IFS= read -r line; do\n  echo '{{\"jsonrpc\":\"2.0\",\"id\":\"req-1\",\"result\":{{\"restarted\":true}}}}'\ndone\n",
                m = marker.display()
            ),
        )
        .expect("write script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");

        let binding = ResolvedExtensionBinding {
            plugin_id: "test-flaky".into(),
            plugin_display_name: None,
            binary_path: script.clone(),
            binding: crate::cli::plugin_registry::PluginExtensionPointBinding {
                point: ExtensionPointKind::SessionCredentials,
                rpc: "test.creds".into(),
                transport: crate::cli::plugin_registry::PluginTransportMode::Worker,
                order: 100,
                timeout_ms: 5_000,
                fail_mode: crate::cli::plugin_registry::PluginFailMode::Closed,
                tool_prefix: None,
            },
            effective_timeout_ms: 5_000,
        };

        let pool = PluginWorkerPool::new();
        let req_line = r#"{"jsonrpc":"2.0","id":"req-1","method":"test.creds","params":{}}"#;
        let result = pool
            .invoke_worker(
                &binding,
                &nexus_home,
                None,
                "req-1",
                req_line,
                Duration::from_secs(5),
            )
            .await
            .expect("worker pool must auto-restart crashed worker and succeed");
        assert_eq!(result["restarted"], json!(true));
        pool.stop_worker("test-flaky").await;
    }

    #[tokio::test]
    async fn worker_pool_completes_300ms_oauth_refresh_within_15s_ceiling() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let script = dir.path().join("slow-refresh-worker.sh");
        // Simulate a 300ms HTTPS OAuth token refresh (exceeds the old 100ms ProxyRequest ceiling).
        std::fs::write(
            &script,
            "#!/bin/sh\nwhile IFS= read -r line; do\n  sleep 0.3\n  echo '{\"jsonrpc\":\"2.0\",\"id\":\"req-slow\",\"result\":{\"allow\":true,\"credentialRevision\":2}}'\ndone\n",
        )
        .expect("write script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");

        let ceiling = ExtensionPointKind::ProxyRequest.default_timeout_ceiling_ms();
        assert!(ceiling >= 15_000, "ProxyRequest ceiling must cover bounded OAuth refresh");
        let binding = ResolvedExtensionBinding {
            plugin_id: "test-slow-refresh".into(),
            plugin_display_name: None,
            binary_path: script,
            binding: crate::cli::plugin_registry::PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "test.proxy_request".into(),
                transport: crate::cli::plugin_registry::PluginTransportMode::Worker,
                order: 100,
                timeout_ms: ceiling,
                fail_mode: crate::cli::plugin_registry::PluginFailMode::Closed,
                tool_prefix: None,
            },
            effective_timeout_ms: ceiling,
        };
        let pool = PluginWorkerPool::new();
        let req_line = r#"{"jsonrpc":"2.0","id":"req-slow","method":"test.proxy_request","params":{}}"#;
        let result = pool
            .invoke_worker(
                &binding,
                &nexus_home,
                None,
                "req-slow",
                req_line,
                Duration::from_millis(ceiling),
            )
            .await
            .expect("300ms OAuth refresh must succeed without killing worker");
        assert_eq!(result["allow"], json!(true));
        assert_eq!(result["credentialRevision"], json!(2));
        pool.stop_worker("test-slow-refresh").await;
    }

    #[tokio::test]
    async fn worker_pool_reports_queue_wait_spawn_and_rpc_timing_breakdown() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let script = dir.path().join("timed-worker.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nwhile IFS= read -r line; do\n  sleep 0.12\n  case \"$line\" in\n    *req-1*) echo '{\"jsonrpc\":\"2.0\",\"id\":\"req-1\",\"result\":{\"allow\":true}}' ;;\n    *req-2*) echo '{\"jsonrpc\":\"2.0\",\"id\":\"req-2\",\"result\":{\"allow\":true}}' ;;\n    *) echo '{\"jsonrpc\":\"2.0\",\"id\":\"req-timeout\",\"result\":{\"allow\":true}}' ;;\n  esac\ndone\n",
        )
        .expect("write script");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");

        let binding = ResolvedExtensionBinding {
            plugin_id: "proxy".into(),
            plugin_display_name: None,
            binary_path: script,
            binding: crate::cli::plugin_registry::PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "proxy.route_request".into(),
                transport: crate::cli::plugin_registry::PluginTransportMode::Worker,
                order: 200,
                timeout_ms: 5_000,
                fail_mode: crate::cli::plugin_registry::PluginFailMode::Closed,
                tool_prefix: None,
            },
            effective_timeout_ms: 5_000,
        };

        let pool = Arc::new(PluginWorkerPool::new());
        let p1 = pool.clone();
        let b1 = binding.clone();
        let h1 = nexus_home.clone();
        let t1 = tokio::spawn(async move {
            p1.invoke_worker_with_trace(
                &b1,
                &h1,
                None,
                "req-1",
                "tr_worker_1",
                r#"{"jsonrpc":"2.0","id":"req-1","method":"proxy.route_request","params":{"traceId":"tr_worker_1"}}"#,
                Duration::from_secs(5),
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        let (res2, timing2) = pool
            .invoke_worker_with_trace(
                &binding,
                &nexus_home,
                None,
                "req-2",
                "tr_worker_2",
                r#"{"jsonrpc":"2.0","id":"req-2","method":"proxy.route_request","params":{"traceId":"tr_worker_2"}}"#,
                Duration::from_secs(5),
            )
            .await
            .expect("second queued request must succeed");
        let (res1, timing1) = t1.await.unwrap().expect("first request must succeed");

        assert_eq!(res1["allow"], json!(true));
        assert_eq!(res2["allow"], json!(true));
        assert!(timing1.spawned, "first request must record cold spawn");
        assert!(timing1.rpc_ms >= 100, "first request must measure rpc_ms ({timing1:?})");
        assert!(!timing2.spawned, "second request must reuse warm worker");
        assert_eq!(timing2.spawn_ms, 0);
        assert!(
            timing2.queue_wait_ms >= 50,
            "second request must measure queue_wait_ms while waiting for first ({timing2:?})"
        );
        assert!(timing2.rpc_ms >= 100, "second request must measure rpc_ms ({timing2:?})");

        // Timeout error must include structured phase breakdown + trace_id.
        let timeout_err = pool
            .invoke_worker_with_trace(
                &binding,
                &nexus_home,
                None,
                "req-timeout",
                "tr_worker_timeout",
                r#"{"jsonrpc":"2.0","id":"req-timeout","method":"proxy.route_request","params":{}}"#,
                Duration::from_millis(40),
            )
            .await
            .expect_err("40ms timeout must trigger on 120ms worker");
        assert!(timeout_err.contains("queue_wait_ms="), "err={timeout_err}");
        assert!(timeout_err.contains("spawn_ms="), "err={timeout_err}");
        assert!(timeout_err.contains("rpc_ms="), "err={timeout_err}");
        assert!(timeout_err.contains("trace_id=tr_worker_timeout"), "err={timeout_err}");

        pool.stop_worker("proxy").await;
    }

    #[test]
    fn plugin_subprocess_env_allowlist_preserves_unix_and_adds_required_windows_vars() {
        let source = vec![
            ("Path".to_string(), r"C:\Windows\System32".to_string()),
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("HOME".to_string(), "/home/alice".to_string()),
            ("SystemRoot".to_string(), r"C:\Windows".to_string()),
            ("windir".to_string(), r"C:\Windows".to_string()),
            ("USERPROFILE".to_string(), r"C:\Users\alice".to_string()),
            ("APPDATA".to_string(), r"C:\Users\alice\AppData\Roaming".to_string()),
            ("LOCALAPPDATA".to_string(), r"C:\Users\alice\AppData\Local".to_string()),
            ("TEMP".to_string(), r"C:\Users\alice\AppData\Local\Temp".to_string()),
            ("TMP".to_string(), r"C:\Users\alice\AppData\Local\Temp".to_string()),
            ("ComSpec".to_string(), r"C:\Windows\System32\cmd.exe".to_string()),
            ("PATHEXT".to_string(), ".COM;.EXE;.BAT;.CMD".to_string()),
            ("ANTHROPIC_API_KEY".to_string(), "sk-secret".to_string()),
            ("NEXUS_CLIENT_KEY".to_string(), "nxk-secret".to_string()),
        ];
        let home = Path::new("/tmp/nexus-test-home");

        // Unix keeps exact minimal allowlist and does NOT forward Windows-only or secret vars.
        let unix_env: HashMap<String, String> =
            plugin_subprocess_env_entries(&source, false, home, "mcp-hub", Some("tok-1"))
                .into_iter()
                .collect();
        assert_eq!(unix_env.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(unix_env.get("HOME").map(String::as_str), Some("/home/alice"));
        assert_eq!(unix_env.get("NEXUS_PLUGIN_ID").map(String::as_str), Some("mcp-hub"));
        assert_eq!(unix_env.get("NEXUS_PLUGIN_DB_TOKEN").map(String::as_str), Some("tok-1"));
        assert!(!unix_env.contains_key("SystemRoot"));
        assert!(!unix_env.contains_key("USERPROFILE"));
        assert!(!unix_env.contains_key("ANTHROPIC_API_KEY"));
        assert!(!unix_env.contains_key("NEXUS_CLIENT_KEY"));

        // Windows forwards required system/user vars (case-insensitively) and strips secrets.
        let win_env: HashMap<String, String> =
            plugin_subprocess_env_entries(&source, true, home, "identities", None)
                .into_iter()
                .collect();
        assert_eq!(win_env.get("SystemRoot").map(String::as_str), Some(r"C:\Windows"));
        assert_eq!(win_env.get("WINDIR").map(String::as_str), Some(r"C:\Windows"));
        assert_eq!(win_env.get("USERPROFILE").map(String::as_str), Some(r"C:\Users\alice"));
        assert_eq!(win_env.get("COMSPEC").map(String::as_str), Some(r"C:\Windows\System32\cmd.exe"));
        assert_eq!(win_env.get("PATHEXT").map(String::as_str), Some(".COM;.EXE;.BAT;.CMD"));
        assert_eq!(win_env.get("TEMP").map(String::as_str), Some(r"C:\Users\alice\AppData\Local\Temp"));
        assert_eq!(win_env.get("NEXUS_PLUGIN_ID").map(String::as_str), Some("identities"));
        assert!(!win_env.contains_key("NEXUS_PLUGIN_DB_TOKEN"));
        assert!(!win_env.contains_key("ANTHROPIC_API_KEY"));
        assert!(!win_env.contains_key("NEXUS_CLIENT_KEY"));
    }

    #[tokio::test]
    async fn stop_all_workers_with_budget_terminates_live_workers_and_bumps_generation() {
        let pool = PluginWorkerPool::new();
        let slot = pool.slot_for("demo-worker");
        let gen_before = slot.generation.load(std::sync::atomic::Ordering::SeqCst);

        #[cfg(unix)]
        let mut cmd = {
            let mut c = Command::new("/bin/sh");
            c.args(["-c", "sleep 60"]);
            c
        };
        #[cfg(windows)]
        let mut cmd = {
            let mut c = Command::new("cmd.exe");
            c.args(["/d", "/c", "ping -n 60 127.0.0.1 >nul"]);
            c
        };
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().expect("spawn sleep child");
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let stderr = child.stderr.take().unwrap();
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            let _ = tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await;
        });
        {
            let mut guard = slot.worker.lock().await;
            *guard = Some(SupervisedWorker {
                binary_path: PathBuf::from("demo-worker"),
                child,
                stdin,
                stdout,
                stderr_tail: Arc::new(std::sync::Mutex::new(String::new())),
                _stderr_task: stderr_task,
            });
        }

        let stopped = pool
            .stop_all_workers_with_budget(Duration::from_secs(2))
            .await;
        assert_eq!(stopped, 1);
        assert!(
            slot.generation.load(std::sync::atomic::Ordering::SeqCst) > gen_before,
            "generation fence must advance on shutdown"
        );
        assert!(slot.worker.lock().await.is_none());
    }

    #[test]
    fn js_plugin_script_paths_are_detected_for_node_wrapping() {
        assert!(crate::gateway_lifecycle::is_js_script_path(Path::new(
            r"C:\Users\user\.nexus\plugins\proxy\bin\nexus-proxy.mjs"
        )));
        assert!(crate::gateway_lifecycle::is_js_script_path(Path::new(
            "worker.cjs"
        )));
        assert!(crate::gateway_lifecycle::is_js_script_path(Path::new(
            "worker.JS"
        )));
        assert!(!crate::gateway_lifecycle::is_js_script_path(Path::new(
            r"C:\Users\user\.nexus\plugins\identities\bin\nexus-identities.exe"
        )));
    }
}
