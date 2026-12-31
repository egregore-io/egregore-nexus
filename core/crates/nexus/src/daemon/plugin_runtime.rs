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
    DEFAULT_REQUEST_HOOK_MAX_BODY_BYTES, HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES,
};
use crate::daemon::plugin_calls::{self, CallFailure, Ended, PluginCall};
use crate::daemon::plugin_manager::{PluginManager, ResolvedExtensionBinding};
use crate::daemon::plugin_output::PluginOutput;
use crate::daemon::saved_data::SavedData;
use nexus_store::repos::StepStamp;

/// Exact decoded byte length of a standard base64 string without allocating a decode buffer.
fn decoded_base64_byte_len(encoded: &str) -> usize {
    let bytes = encoded.as_bytes();
    let mut non_ws = 0usize;
    let mut pad = 0usize;
    for &b in bytes {
        if b.is_ascii_whitespace() {
            continue;
        }
        non_ws += 1;
        if b == b'=' {
            pad += 1;
        } else {
            pad = 0;
        }
    }
    if non_ws == 0 {
        return 0;
    }
    let groups = non_ws / 4;
    let rem = non_ws % 4;
    let extra = match rem {
        2 => 1,
        3 => 2,
        _ => 0,
    };
    (groups * 3 + extra).saturating_sub(pad.min(2))
}

/// Hard ceiling on a single JSON-RPC response line from a plugin worker or one-shot call (1 MiB).
const MAX_PLUGIN_RPC_RESPONSE_BYTES: usize = 1024 * 1024;
/// Ceiling for `proxy.request` body-hook replies carrying a base64 replacement body up to 16 MiB.
const MAX_PLUGIN_BODY_RPC_RESPONSE_BYTES: usize = 24 * 1024 * 1024;
/// Maximum concurrent worker processes allowed for an opting `proxy.request` body-hook plugin
/// so one slow body inspection never stalls unrelated exchanges.
const MAX_CONCURRENT_BODY_WORKERS: usize = 16;
const MAX_IDLE_BODY_WORKERS: usize = 8;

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

/// Persistent daemon-supervised child worker communicating over stdio NDJSON JSON-RPC 2.0.
struct SupervisedWorker {
    binary_path: PathBuf,
    _running: RunningProgram,
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    output: Option<PluginOutput>,
}

const BASE_PLUGIN_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "NEXUS_ACCOUNTS_SANDBOX_KEY_B64",
    "NEXUS_ACCOUNTS_HOST_HOME",
    "NEXUS_ACCOUNTS_CLAUDE_BIN",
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
    if !out.iter().any(|(k, _)| k == "NEXUS_ACCOUNTS_CLAUDE_BIN") {
        if let Some(claude_bin) =
            crate::daemon::account_login::resolved_claude_bin_for_env(source_env, windows)
        {
            out.push(("NEXUS_ACCOUNTS_CLAUDE_BIN".to_string(), claude_bin));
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

pub(crate) fn apply_plugin_subprocess_env(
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

pub(crate) fn build_plugin_command(binary_path: &Path) -> Result<Command, String> {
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

/// The process numbers of the programs Nexus runs for plugins, and whose they are.
type RunningPrograms = Arc<RwLock<HashMap<u32, Arc<Program>>>>;

struct Program {
    id: String,
    start: Option<u64>,
    // A lifecycle hook can run before the new manifest is published.
    pinned: Option<(PathBuf, String)>,
}

/// Known as a program of its plugin until dropped.
pub(crate) struct RunningProgram {
    entry: Arc<Program>,
    programs: RunningPrograms,
    pid: Option<u32>,
}

impl RunningProgram {
    fn new(programs: &RunningPrograms, child: &Child, plugin_id: &str) -> Self {
        Self::track(programs, child.id(), plugin_id, None)
    }

    fn track(programs: &RunningPrograms, pid: Option<u32>, id: &str, pinned: Option<(PathBuf, String)>) -> Self {
        use crate::operator_provenance::{OsProcessProvenanceProbe, ProcessProvenanceProbe};
        let entry = Arc::new(Program {
            id: id.to_owned(),
            start: pid.and_then(|pid| OsProcessProvenanceProbe.process_start_ticks(pid)),
            pinned,
        });
        if let Some(pid) = pid {
            programs.write().unwrap_or_else(|p| p.into_inner()).insert(pid, entry.clone());
        }
        Self { programs: programs.clone(), entry, pid }
    }
}

impl Drop for RunningProgram {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            let mut programs = self.programs.write().unwrap_or_else(|p| p.into_inner());
            if programs.get(&pid).is_some_and(|entry| Arc::ptr_eq(entry, &self.entry)) {
                programs.remove(&pid);
            }
        }
    }
}

/// Why a worker gave no result. The words are for the caller; the log gets the kind only.
enum WorkerError {
    /// The program had ended before it could be asked.
    NotReached(String),
    /// The program ended without an answer.
    Stopped(String),
    /// It answered with an error, or with something that is no answer.
    Answer(String),
}

impl SupervisedWorker {
    async fn spawn(
        binary_path: &Path,
        nexus_home: &Path,
        plugin_id: &str,
        db_token: Option<&str>,
        programs: &RunningPrograms,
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
        let output = PluginOutput::read(plugin_id, stderr);
        Ok(Self {
            binary_path: binary_path.to_path_buf(),
            _running: RunningProgram::new(programs, &child, plugin_id),
            child,
            stdin,
            stdout: BufReader::new(stdout),
            output: Some(output),
        })
    }

    async fn call(
        &mut self,
        request_id: &str,
        request_line: &str,
        max_response_bytes: usize,
    ) -> Result<Value, WorkerError> {
        self.stdin
            .write_all(request_line.as_bytes())
            .await
            .map_err(|e| WorkerError::NotReached(format!("worker stdin write failed: {e}")))?;
        self.stdin
            .write_all(b"\n")
            .await
            .map_err(|e| WorkerError::NotReached(format!("worker stdin newline failed: {e}")))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| WorkerError::NotReached(format!("worker stdin flush failed: {e}")))?;

        let Some(line) = read_line_bounded(&mut self.stdout, max_response_bytes)
            .await
            .map_err(WorkerError::Answer)?
        else {
            return Err(WorkerError::Stopped(
                "plugin worker closed stdout unexpectedly; `nexus logs --event plugin.worker.stderr` \
                 shows what it wrote"
                    .into(),
            ));
        };
        parse_rpc_envelope(&line, request_id).map_err(WorkerError::Answer)
    }

    async fn kill(&mut self) {
        let _ = self.child.kill().await;
        if let Some(output) = self.output.take() {
            output.finish().await;
        }
    }
}

struct WorkerSlot {
    generation: std::sync::atomic::AtomicU64,
    worker: AsyncMutex<Option<SupervisedWorker>>,
    idle_body_workers: AsyncMutex<Vec<SupervisedWorker>>,
    body_worker_permits: Arc<tokio::sync::Semaphore>,
}

impl Default for WorkerSlot {
    fn default() -> Self {
        Self {
            generation: std::sync::atomic::AtomicU64::new(0),
            worker: AsyncMutex::new(None),
            idle_body_workers: AsyncMutex::new(Vec::new()),
            body_worker_permits: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_BODY_WORKERS,
            )),
        }
    }
}

/// Pool of daemon-supervised persistent plugin worker processes (cleaned up on disable/upgrade/remove)
/// with generation fencing across disable/upgrade and cancellation-safe worker ownership.
#[derive(Default)]
pub struct PluginWorkerPool {
    workers: RwLock<HashMap<String, Arc<WorkerSlot>>>,
    programs: RunningPrograms,
    /// By plugin, what its programs show when they send through somebody else.
    origin_proofs: RwLock<HashMap<String, String>>,
}

impl PluginWorkerPool {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The plugin one of these processes belongs to. `pids` are a process and its ancestors.
    pub fn plugin_of(&self, pids: impl IntoIterator<Item = u32>) -> Option<String> {
        let programs = self.programs.read().unwrap_or_else(|p| p.into_inner());
        pids.into_iter().find_map(|pid| programs.get(&pid).map(|program| program.id.clone()))
    }

    #[cfg(test)]
    pub(crate) fn track_worker(&self, child: &Child, id: &str) -> RunningProgram {
        RunningProgram::new(&self.programs, child, id)
    }

    pub(crate) fn track_pinned(&self, pid: u32, id: &str, path: &Path, digest: String) -> RunningProgram {
        RunningProgram::track(&self.programs, Some(pid), id, Some((path.to_owned(), digest)))
    }

    /// Only the direct child is a principal. Parent walks are for attribution, never authority.
    pub(crate) fn direct_program(
        &self, manager: &PluginManager, pid: u32, probe: &dyn crate::operator_provenance::ProcessProvenanceProbe,
    ) -> Result<Option<String>, &'static str> {
        let Some(program) = self.programs.read().unwrap_or_else(|p| p.into_inner()).get(&pid).cloned() else {
            return Ok(None);
        };
        if !matches!(program.id.as_str(), "accounts" | "identities" | "lens" | "gateway" | "proxy") {
            return Ok(None);
        }
        let start = program.start.ok_or("missing plugin process start")?;
        if probe.process_start_ticks(pid) != Some(start) {
            return Err("plugin process changed");
        }
        let (path, digest) = program.pinned.clone().or_else(|| manager.active_program(&program.id))
            .ok_or("plugin is not active")?;
        let exe = probe.process_exe(pid).ok_or("missing plugin executable")?;
        let js = crate::gateway_lifecycle::is_js_script_path(&path);
        let expected = if js {
            let script = probe.launcher_script(pid).ok_or("missing plugin command")?;
            if !launcher_script_matches(&script, &path) {
                return Err("unexpected plugin script");
            }
            crate::gateway_lifecycle::resolve_node_for_launcher(&path).map_err(|_| "missing plugin launcher")?
        } else {
            path.clone()
        };
        #[cfg(target_os = "linux")]
        let expected = if js && program.id == "gateway" && (expected.ends_with("resources/nexus/node-runtime/node")
            || exe.file_name().is_some_and(|n| n == "egregore-lens")) {
            let daemon = std::env::current_exe().and_then(std::fs::canonicalize)
                .map_err(|_| "missing daemon image")?;
            let runtime = daemon.parent().and_then(Path::parent).ok_or("missing daemon runtime")?;
            super::handle_binding::gateway_node::packaged_image(runtime, &expected, &exe, pid)
                .ok_or("unverified packaged Gateway launcher")?
        } else {
            expected
        };
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let running = std::fs::metadata(format!("/proc/{pid}/exe")).map_err(|_| "missing plugin image")?;
            let registered = std::fs::metadata(&expected).map_err(|_| "missing plugin file")?;
            if (running.dev(), running.ino()) != (registered.dev(), registered.ino()) {
                return Err("plugin image replaced");
            }
        }
        if expected.canonicalize().map_err(|_| "missing plugin path")? != exe.canonicalize().map_err(|_| "missing plugin image")?
            || probe.file_sha256(&path).as_deref() != Some(digest.as_str())
            || probe.process_start_ticks(pid) != Some(start) {
            return Err("plugin executable changed");
        }
        Ok(Some(program.id.clone()))
    }

    /// What the Gateway hands on so that Nexus knows the message comes from this plugin. Give it
    /// only to a program that is proven to belong to the plugin.
    pub fn origin_proof(&self, plugin_id: &str) -> String {
        self.origin_proofs
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .entry(plugin_id.to_string())
            .or_insert_with(|| uuid::Uuid::new_v4().to_string())
            .clone()
    }

    pub fn plugin_with_proof(&self, proof: &str) -> Option<String> {
        self.origin_proofs
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(_, known)| *known == proof)
            .map(|(plugin, _)| plugin.clone())
    }

    pub fn runs_programs(&self) -> bool {
        !self
            .programs
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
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
            drop(guard);
            let mut idle = slot.idle_body_workers.lock().await;
            for mut worker in idle.drain(..) {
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
                    drop(guard);
                    let mut idle = slot.idle_body_workers.lock().await;
                    for mut worker in idle.drain(..) {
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
    /// The program had stopped, was started again and got the same call a second time.
    pub restarted: bool,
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

impl PluginWorkerPool {
    #[allow(clippy::too_many_arguments)]
    async fn call_body_worker_concurrent(
        &self,
        binding: &ResolvedExtensionBinding,
        nexus_home: &Path,
        db_token: Option<&str>,
        request_id: &str,
        trace_id: &str,
        request_line: &str,
        timeout: Duration,
        max_response_bytes: usize,
        timing: &mut WorkerRpcTiming,
    ) -> Result<Value, CallFailure> {
        let total_start = tokio::time::Instant::now();
        let deadline = total_start + timeout;
        let slot = self.slot_for(&binding.plugin_id);
        let gen_before = slot.generation.load(std::sync::atomic::Ordering::SeqCst);

        let _permit = match tokio::time::timeout_at(
            deadline,
            Arc::clone(&slot.body_worker_permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                permit
            }
            Ok(Err(_)) => {
                timing.total_ms = total_start.elapsed().as_millis() as u64;
                return Err(CallFailure::failed(
                    "pool_closed",
                    format!("plugin '{}' worker pool closed", binding.plugin_id),
                ));
            }
            Err(_) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                timing.total_ms = timing.queue_wait_ms;
                return Err(CallFailure::too_slow(
                    "queue_timeout",
                    format!(
                        "plugin '{}' worker queue timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms=0, rpc_ms=0, trace_id={})",
                        binding.plugin_id,
                        timeout.as_millis(),
                        binding.binding.rpc,
                        timing.queue_wait_ms,
                        trace_id,
                    ),
                ));
            }
        };

        if slot.generation.load(std::sync::atomic::Ordering::SeqCst) != gen_before {
            timing.total_ms = total_start.elapsed().as_millis() as u64;
            return Err(CallFailure::failed(
                "stale_generation",
                format!(
                    "plugin '{}' was disabled or upgraded while request was queued",
                    binding.plugin_id
                ),
            ));
        }

        // Pop an idle worker if available (lock held only for microseconds, never across RPC await).
        let candidate = {
            let mut idle = slot.idle_body_workers.lock().await;
            idle.pop()
        };
        let mut worker = match candidate {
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
                            &self.programs,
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
                            timing.total_ms = total_start.elapsed().as_millis() as u64;
                            return Err(CallFailure::failed("spawn_error", err));
                        }
                        Err(_) => {
                            timing.total_ms = total_start.elapsed().as_millis() as u64;
                            return Err(CallFailure::too_slow(
                                "spawn_timeout",
                                format!(
                                    "plugin '{}' worker spawn timed out after {} ms on '{}'",
                                    binding.plugin_id,
                                    timeout.as_millis(),
                                    binding.binding.rpc,
                                ),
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
                        &self.programs,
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
                        timing.total_ms = total_start.elapsed().as_millis() as u64;
                        return Err(CallFailure::failed("spawn_error", err));
                    }
                    Err(_) => {
                        timing.total_ms = total_start.elapsed().as_millis() as u64;
                        return Err(CallFailure::too_slow(
                            "spawn_timeout",
                            format!(
                                "plugin '{}' worker spawn timed out after {} ms on '{}'",
                                binding.plugin_id,
                                timeout.as_millis(),
                                binding.binding.rpc,
                            ),
                        ));
                    }
                }
            }
        };

        for attempt in 0..2 {
            let rpc_start = tokio::time::Instant::now();
            match tokio::time::timeout_at(
                deadline,
                worker.call(request_id, request_line, max_response_bytes),
            )
            .await
            {
                Ok(Ok(val)) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    let mut idle = slot.idle_body_workers.lock().await;
                    if slot.generation.load(std::sync::atomic::Ordering::SeqCst) == gen_before
                        && idle.len() < MAX_IDLE_BODY_WORKERS
                    {
                        idle.push(worker);
                    } else {
                        drop(idle);
                        worker.kill().await;
                    }
                    return Ok(val);
                }
                Ok(Err(err)) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    let (stopped, detail, err) = match err {
                        WorkerError::NotReached(err) => (true, "not reached", err),
                        WorkerError::Stopped(err) => (true, "stopped", err),
                        WorkerError::Answer(err) => (false, "error", err),
                    };
                    worker.kill().await;
                    if stopped
                        && attempt == 0
                        && slot.generation.load(std::sync::atomic::Ordering::SeqCst) == gen_before
                        && tokio::time::Instant::now() < deadline
                    {
                        timing.spawned = true;
                        timing.restarted = true;
                        worker = match tokio::time::timeout_at(
                            deadline,
                            SupervisedWorker::spawn(
                                &binding.binary_path,
                                nexus_home,
                                &binding.plugin_id,
                                db_token,
                                &self.programs,
                            ),
                        )
                        .await
                        {
                            Ok(Ok(w)) => w,
                            Ok(Err(spawn_err)) => {
                                timing.total_ms = total_start.elapsed().as_millis() as u64;
                                return Err(CallFailure::failed("respawn_error", spawn_err));
                            }
                            Err(_) => {
                                timing.total_ms = total_start.elapsed().as_millis() as u64;
                                return Err(CallFailure::too_slow(
                                    "respawn_timeout",
                                    format!(
                                        "plugin '{}' worker respawn timed out after {} ms on '{}'",
                                        binding.plugin_id,
                                        timeout.as_millis(),
                                        binding.binding.rpc,
                                    ),
                                ));
                            }
                        };
                        continue;
                    }
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    return Err(CallFailure::failed(detail, err));
                }
                Err(_) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    worker.kill().await;
                    return Err(CallFailure::too_slow(
                        "rpc_timeout",
                        format!(
                            "plugin '{}' worker timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms={}, trace_id={})",
                            binding.plugin_id,
                            timeout.as_millis(),
                            binding.binding.rpc,
                            timing.queue_wait_ms,
                            timing.spawn_ms,
                            timing.rpc_ms,
                            trace_id,
                        ),
                    ));
                }
            }
        }
        timing.total_ms = total_start.elapsed().as_millis() as u64;
        Err(CallFailure::failed(
            "error",
            format!(
                "plugin '{}' worker failed on '{}'",
                binding.plugin_id, binding.binding.rpc
            ),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_worker(
        &self,
        binding: &ResolvedExtensionBinding,
        nexus_home: &Path,
        db_token: Option<&str>,
        request_id: &str,
        trace_id: &str,
        request_line: &str,
        timeout: Duration,
        max_response_bytes: usize,
        timing: &mut WorkerRpcTiming,
    ) -> Result<Value, CallFailure> {
        if binding.binding.point == ExtensionPointKind::ProxyRequest && binding.binding.include_body
        {
            return self
                .call_body_worker_concurrent(
                    binding,
                    nexus_home,
                    db_token,
                    request_id,
                    trace_id,
                    request_line,
                    timeout,
                    max_response_bytes,
                    timing,
                )
                .await;
        }
        let total_start = tokio::time::Instant::now();
        let deadline = total_start + timeout;
        let slot = self.slot_for(&binding.plugin_id);
        let gen_before = slot.generation.load(std::sync::atomic::Ordering::SeqCst);

        // Total deadline covers BOTH queue/lock wait AND worker spawn + RPC I/O!
        let mut guard = match tokio::time::timeout_at(deadline, slot.worker.lock()).await {
            Ok(g) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                g
            }
            Err(_) => {
                timing.queue_wait_ms = total_start.elapsed().as_millis() as u64;
                timing.total_ms = timing.queue_wait_ms;
                return Err(CallFailure::too_slow("queue_timeout", format!(
                    "plugin '{}' worker queue timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms=0, rpc_ms=0, trace_id={})",
                    binding.plugin_id,
                    timeout.as_millis(),
                    binding.binding.rpc,
                    timing.queue_wait_ms,
                    trace_id,
                )));
            }
        };

        // Generation fence: if plugin was disabled/upgraded while waiting in queue, abort cleanly!
        if slot.generation.load(std::sync::atomic::Ordering::SeqCst) != gen_before {
            timing.total_ms = total_start.elapsed().as_millis() as u64;
            return Err(CallFailure::failed("stale_generation", format!(
                "plugin '{}' was disabled or upgraded while request was queued",
                binding.plugin_id
            )));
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
                            &self.programs,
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
                            return Err(CallFailure::failed("spawn_error", err));
                        }
                        Err(_) => {
                            timing.spawn_ms = timing
                                .spawn_ms
                                .saturating_add(spawn_start.elapsed().as_millis() as u64);
                            timing.total_ms = total_start.elapsed().as_millis() as u64;
                            return Err(CallFailure::too_slow("spawn_timeout", format!(
                                "plugin '{}' worker spawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms=0, trace_id={})",
                                binding.plugin_id,
                                timeout.as_millis(),
                                binding.binding.rpc,
                                timing.queue_wait_ms,
                                timing.spawn_ms,
                                trace_id,
                            )));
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
                        &self.programs,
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
                        return Err(CallFailure::failed("spawn_error", err));
                    }
                    Err(_) => {
                        timing.spawn_ms = timing
                            .spawn_ms
                            .saturating_add(spawn_start.elapsed().as_millis() as u64);
                        timing.total_ms = total_start.elapsed().as_millis() as u64;
                        return Err(CallFailure::too_slow("spawn_timeout", format!(
                            "plugin '{}' worker spawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms=0, trace_id={})",
                            binding.plugin_id,
                            timeout.as_millis(),
                            binding.binding.rpc,
                            timing.queue_wait_ms,
                            timing.spawn_ms,
                            trace_id,
                        )));
                    }
                }
            }
        };

        // Attempt the RPC; if the worker died unexpectedly (closed stdout or broken stdin pipe),
        // restart it once within the remaining deadline before failing (T-1915).
        for attempt in 0..2 {
            let rpc_start = tokio::time::Instant::now();
            match tokio::time::timeout_at(
                deadline,
                worker.call(request_id, request_line, max_response_bytes),
            )
            .await
            {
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
                    return Ok(val);
                }
                Ok(Err(err)) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    let (stopped, detail, err) = match err {
                        WorkerError::NotReached(err) => (true, "not reached", err),
                        WorkerError::Stopped(err) => (true, "stopped", err),
                        WorkerError::Answer(err) => (false, "error", err),
                    };
                    worker.kill().await;
                    if stopped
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
                            reason = detail,
                            "plugin worker exited unexpectedly; respawning and retrying once"
                        );
                        let respawn_start = tokio::time::Instant::now();
                        timing.spawned = true;
                        timing.restarted = true;
                        worker = match tokio::time::timeout_at(
                            deadline,
                            SupervisedWorker::spawn(
                                &binding.binary_path,
                                nexus_home,
                                &binding.plugin_id,
                                db_token,
                                &self.programs,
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
                                return Err(CallFailure::failed("respawn_error", spawn_err));
                            }
                            Err(_) => {
                                timing.spawn_ms = timing
                                    .spawn_ms
                                    .saturating_add(respawn_start.elapsed().as_millis() as u64);
                                timing.total_ms = total_start.elapsed().as_millis() as u64;
                                return Err(CallFailure::too_slow("respawn_timeout", format!(
                                    "plugin '{}' worker respawn timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms={}, trace_id={})",
                                    binding.plugin_id,
                                    timeout.as_millis(),
                                    binding.binding.rpc,
                                    timing.queue_wait_ms,
                                    timing.spawn_ms,
                                    timing.rpc_ms,
                                    trace_id,
                                )));
                            }
                        };
                        continue;
                    }
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    return Err(CallFailure::failed(detail, err));
                }
                Err(_) => {
                    timing.rpc_ms = timing
                        .rpc_ms
                        .saturating_add(rpc_start.elapsed().as_millis() as u64);
                    timing.total_ms = total_start.elapsed().as_millis() as u64;
                    worker.kill().await;
                    return Err(CallFailure::too_slow("rpc_timeout", format!(
                        "plugin '{}' worker timed out after {} ms on '{}' (queue_wait_ms={}, spawn_ms={}, rpc_ms={}, trace_id={})",
                        binding.plugin_id,
                        timeout.as_millis(),
                        binding.binding.rpc,
                        timing.queue_wait_ms,
                        timing.spawn_ms,
                        timing.rpc_ms,
                        trace_id,
                    )));
                }
            }
        }
        timing.total_ms = total_start.elapsed().as_millis() as u64;
        Err(CallFailure::failed("error", format!(
            "plugin '{}' worker failed on '{}'",
            binding.plugin_id, binding.binding.rpc
        )))
    }
}

/// Bounded one-shot subprocess invocation (`<binary> --plugin-rpc <rpc>`).
#[allow(clippy::too_many_arguments)]
async fn invoke_oneshot(
    programs: &RunningPrograms,
    binding: &ResolvedExtensionBinding,
    nexus_home: &Path,
    db_token: Option<&str>,
    request_id: &str,
    request_line: &str,
    timeout: Duration,
    max_response_bytes: usize,
) -> Result<Value, CallFailure> {
    let mut cmd = build_plugin_command(&binding.binary_path)
        .map_err(|error| CallFailure::failed("spawn_error", error))?;
    cmd.args(["--plugin-rpc", &binding.binding.rpc]);
    apply_plugin_subprocess_env(&mut cmd, nexus_home, &binding.plugin_id, db_token);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|e| {
            let program = binding.binary_path.display();
            CallFailure::failed("spawn_error", format!("spawn plugin oneshot {program}: {e}"))
        })?;
    let _running = RunningProgram::new(programs, &child, &binding.plugin_id);
    let output = child
        .stderr
        .take()
        .map(|stderr| PluginOutput::read(&binding.plugin_id, stderr));

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| CallFailure::failed("spawn_error", "oneshot stdin unavailable"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| CallFailure::failed("spawn_error", "oneshot stdout unavailable"))?;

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
        let line_opt = read_line_bounded(&mut reader, max_response_bytes).await?;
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

    let result = match tokio::time::timeout(timeout, fut).await {
        // It has run, so it may have saved something, whatever it says then.
        Ok(res) => res.map_err(|error| CallFailure::failed("failed", error)),
        Err(_) => {
            let _ = child.kill().await;
            Err(CallFailure::too_slow(
                "rpc_timeout",
                format!(
                    "plugin '{}' oneshot timed out after {} ms on '{}'",
                    binding.plugin_id,
                    timeout.as_millis(),
                    binding.binding.rpc
                ),
            ))
        }
    };
    if let (Err(_), Some(output)) = (&result, output) {
        output.finish().await;
    }
    result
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

/// Audit record of one non-auth plugin modifying or stopping a proxied request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyHookChange {
    pub plugin_id: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub body_changed: bool,
    #[serde(default)]
    pub headers_changed: bool,
    #[serde(default)]
    pub upstream_changed: bool,
}

/// Proxy decision returned by `proxy.request` extension point chain.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyRequestDecision {
    #[serde(default = "default_allow_true")]
    pub allow: bool,
    #[serde(default)]
    pub need_body: bool,
    #[serde(default)]
    pub passthrough: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default)]
    pub modified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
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
    pub headers_append: BTreeMap<String, String>,
    #[serde(default)]
    pub headers_unset: Vec<String>,
    #[serde(default)]
    pub redact_headers: Vec<String>,
    #[serde(default)]
    pub redact_query_params: Vec<String>,
    #[serde(default)]
    pub retry_on_statuses: Vec<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_token: Option<String>,
    #[serde(default)]
    pub inspect_response: bool,
    #[serde(default)]
    pub request_fail_closed: bool,
    #[serde(default)]
    pub response_fail_closed: bool,
    #[serde(default)]
    pub request_include_body: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_max_body_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_body_base64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_content_encoding: Option<String>,
    #[serde(default)]
    pub clear_content_encoding: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_changes: Vec<ProxyHookChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<StepStamp>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prompt_refs: Vec<crate::daemon::delivery_confirmation::DeliveredPromptRef>,
}

fn default_allow_true() -> bool {
    true
}

impl Default for ProxyRequestDecision {
    fn default() -> Self {
        Self {
            allow: true,
            need_body: false,
            passthrough: false,
            status: None,
            body: None,
            reason: None,
            actor: None,
            modified: false,
            account_ref: None,
            login_handle: None,
            login_name: None,
            project_id: None,
            credential_revision: None,
            credential_fingerprint: None,
            credential_state: None,
            refresh_failure_kind: None,
            upstream_url: None,
            upstream_override: None,
            headers: BTreeMap::new(),
            headers_set: BTreeMap::new(),
            headers_append: BTreeMap::new(),
            headers_unset: Vec::new(),
            redact_headers: Vec::new(),
            redact_query_params: Vec::new(),
            retry_on_statuses: Vec::new(),
            retry_token: None,
            inspect_response: false,
            request_fail_closed: false,
            response_fail_closed: false,
            request_include_body: false,
            request_max_body_bytes: None,
            replace_body_base64: None,
            replace_content_encoding: None,
            clear_content_encoding: false,
            hook_changes: Vec::new(),
            step: None,
            prompt_refs: Vec::new(),
        }
    }
}

/// Action returned by a `proxy.response` extension point hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyResponseAction {
    #[default]
    Pass,
    Hold,
    Replace,
    Stop,
}

/// Proxy decision returned by `proxy.response` extension point chain.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyResponseDecision {
    #[serde(default)]
    pub action: ProxyResponseAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    #[serde(default)]
    pub headers_set: BTreeMap<String, String>,
    #[serde(default)]
    pub headers_unset: Vec<String>,
    #[serde(default)]
    pub modified: bool,
    #[serde(default)]
    pub response_fail_closed: bool,
}

fn validate_base64_bytes(encoded: &str) -> Result<(), String> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map(|_| ())
        .map_err(|err| format!("invalid base64 payload: {err}"))
}

/// Strictly validate a `proxy.request` upstream override URL.
/// Requires `https://`, non-empty host (with optional valid port), no `@` userinfo,
/// no `?` query or `#` fragment, no whitespace/control characters, and no `.` / `..` path segments.
/// Returns `(normalized_url, host_or_host_port)`.
fn validate_proxy_upstream_override(raw: &str) -> Result<(String, String), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 {
        return Err("upstream override must be 1..=2048 bytes".into());
    }
    if trimmed.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err("upstream override contains whitespace or control characters".into());
    }
    let (scheme, rest, default_port) = if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", r, 443u16)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        ("http", r, 80u16)
    } else {
        return Err(
            "upstream override must use https:// (http:// is allowed only for loopback hosts)"
                .into(),
        );
    };
    if rest.contains('?') || rest.contains('#') || rest.contains('\\') {
        return Err("upstream override must not contain query, fragment, or backslash".into());
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err("upstream override host must not be empty".into());
    }
    if authority.contains('@') {
        return Err("upstream override must not contain userinfo".into());
    }
    let (normalized_authority, is_loopback) = if authority.starts_with('[') {
        let Some(end_bracket) = authority.find(']') else {
            return Err("upstream override IPv6 host missing closing bracket".into());
        };
        let ip_text = &authority[1..end_bracket];
        let ip: std::net::Ipv6Addr = ip_text
            .parse()
            .map_err(|_| "upstream override contains invalid IPv6 host".to_string())?;
        let after = &authority[end_bracket + 1..];
        let norm = if after.is_empty() {
            format!("[{ip}]")
        } else if let Some(port_str) = after.strip_prefix(':') {
            let port: u16 = port_str
                .parse()
                .map_err(|_| "upstream override contains invalid port".to_string())?;
            if port == 0 || port.to_string() != port_str {
                return Err("upstream override port must be canonical 1..=65535".into());
            }
            if port == default_port {
                format!("[{ip}]")
            } else {
                format!("[{ip}]:{port}")
            }
        } else {
            return Err("upstream override has trailing characters after IPv6 host".into());
        };
        (norm, ip.is_loopback())
    } else {
        let (host_raw, port_opt) = match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        };
        if host_raw.is_empty()
            || host_raw.starts_with('.')
            || host_raw.ends_with('.')
            || host_raw.contains("..")
            || !host_raw
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err("upstream override contains invalid hostname".into());
        }
        let host = host_raw.to_ascii_lowercase();
        let loopback = host == "localhost"
            || host
                .parse::<std::net::Ipv4Addr>()
                .is_ok_and(|ip| ip.is_loopback());
        let norm = if let Some(port_str) = port_opt {
            let port: u16 = port_str
                .parse()
                .map_err(|_| "upstream override contains invalid port".to_string())?;
            if port == 0 || port.to_string() != port_str {
                return Err("upstream override port must be canonical 1..=65535".into());
            }
            if port == default_port {
                host
            } else {
                format!("{host}:{port}")
            }
        } else {
            host
        };
        (norm, loopback)
    };
    if scheme == "http" && !is_loopback {
        return Err(
            "upstream override must use https:// (http:// is allowed only for loopback hosts)"
                .into(),
        );
    }

    let clean_path = path.trim_end_matches('/');
    if clean_path.len() > 1024 {
        return Err("upstream override path exceeds 1024 bytes".into());
    }
    if !clean_path.is_empty() {
        let after_slash = clean_path.strip_prefix('/').unwrap_or(clean_path);
        for seg in after_slash.split('/') {
            if seg.is_empty() || seg == "." || seg == ".." {
                return Err("upstream override path contains empty or dot traversal segment".into());
            }
            let lower = seg.to_ascii_lowercase();
            if lower.contains("%2e") || lower.contains("%2f") || lower.contains("%5c") {
                return Err("upstream override path contains encoded traversal characters".into());
            }
            if !seg
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'~' | b'-' | b'.'))
            {
                return Err("upstream override path contains disallowed character".into());
            }
        }
    }

    let normalized_url = format!("{scheme}://{normalized_authority}{clean_path}");
    Ok((normalized_url, normalized_authority))
}

fn remove_header_ci(map: &mut BTreeMap<String, String>, target: &str) {
    let keys: Vec<String> = map
        .keys()
        .filter(|k| k.eq_ignore_ascii_case(target))
        .cloned()
        .collect();
    for key in keys {
        map.remove(&key);
    }
}

fn merge_comma_header_tokens(existing: Option<&str>, extra: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(prev) = existing {
        for token in prev.split(',').map(str::trim).filter(|t| !t.is_empty()) {
            if !parts.iter().any(|p| p == token) {
                parts.push(token.to_owned());
            }
        }
    }
    for token in extra.split(',').map(str::trim).filter(|t| !t.is_empty()) {
        if !parts.iter().any(|p| p == token) {
            parts.push(token.to_owned());
        }
    }
    parts.join(",")
}

fn apply_header_mutations_to_params(
    current_params: &mut Value,
    headers_unset: &[String],
    headers_set: &BTreeMap<String, String>,
    headers_append: &BTreeMap<String, String>,
) {
    let Some(root) = current_params.as_object_mut() else {
        return;
    };
    if headers_unset.is_empty() && headers_set.is_empty() && headers_append.is_empty() {
        return;
    }

    if let Some(Value::Object(header_map)) = root.get_mut("headers") {
        for name in headers_unset {
            let matching: Vec<String> = header_map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(name))
                .cloned()
                .collect();
            for key in matching {
                header_map.remove(&key);
            }
        }
        for (name, val) in headers_set {
            let matching: Vec<String> = header_map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(name))
                .cloned()
                .collect();
            for key in matching {
                header_map.remove(&key);
            }
            header_map.insert(name.clone(), Value::String(val.clone()));
        }
        for (name, extra) in headers_append {
            let matching: Vec<String> = header_map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(name))
                .cloned()
                .collect();
            let mut combined = String::new();
            for key in &matching {
                if let Some(existing) = header_map.get(key).and_then(Value::as_str) {
                    combined = merge_comma_header_tokens(
                        (!combined.is_empty()).then_some(combined.as_str()),
                        existing,
                    );
                }
            }
            let merged = merge_comma_header_tokens(
                (!combined.is_empty()).then_some(combined.as_str()),
                extra,
            );
            for key in matching {
                header_map.remove(&key);
            }
            if !merged.is_empty() {
                header_map.insert(name.clone(), Value::String(merged));
            }
        }
        return;
    }

    let mut pairs: Vec<(String, String)> = root
        .get("headers")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let pair = item.as_array()?;
                    if pair.len() != 2 {
                        return None;
                    }
                    Some((pair[0].as_str()?.to_owned(), pair[1].as_str()?.to_owned()))
                })
                .collect()
        })
        .unwrap_or_default();

    for name in headers_unset {
        pairs.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    }
    for (name, val) in headers_set {
        pairs.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        pairs.push((name.clone(), val.clone()));
    }
    for (name, extra) in headers_append {
        let mut combined = String::new();
        for (k, v) in &pairs {
            if k.eq_ignore_ascii_case(name) {
                combined = merge_comma_header_tokens(
                    (!combined.is_empty()).then_some(combined.as_str()),
                    v,
                );
            }
        }
        let merged = merge_comma_header_tokens(
            (!combined.is_empty()).then_some(combined.as_str()),
            extra,
        );
        pairs.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        if !merged.is_empty() {
            pairs.push((name.clone(), merged));
        }
    }

    root.insert(
        "headers".to_string(),
        Value::Array(
            pairs
                .into_iter()
                .map(|(k, v)| Value::Array(vec![Value::String(k), Value::String(v)]))
                .collect(),
        ),
    );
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
    /// Whether the local legacy proxy supervisor is confirmed running and ready.
    proxy_routing_ready: Arc<AtomicBool>,
    /// Optional live legacy proxy base URL advertised when ready.
    proxy_base_url: Arc<RwLock<Option<String>>>,
    /// Whether the side-by-side generic proxy supervisor is confirmed running and ready.
    generic_proxy_routing_ready: Arc<AtomicBool>,
    /// Optional live generic proxy base URL advertised when ready.
    generic_proxy_base_url: Arc<RwLock<Option<String>>>,
    /// Deduplication set for one-shot launch pass-through notices when accounts is degraded/unattached.
    degraded_passthrough_notices: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// Who hears that a plugin has saved something.
    saved: Arc<SavedData>,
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
            generic_proxy_routing_ready: Arc::new(AtomicBool::new(false)),
            generic_proxy_base_url: Arc::new(RwLock::new(None)),
            degraded_passthrough_notices: Arc::new(std::sync::Mutex::new(
                std::collections::HashSet::new(),
            )),
            saved: Arc::default(),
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

    /// Record whether the local legacy proxy supervisor is live and ready to handle proxied
    /// traffic, along with its listening base URL when ready.
    pub fn set_proxy_routing_endpoint(&self, base_url: Option<String>) {
        self.set_proxy_routing_endpoint_for(
            crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy,
            base_url,
        );
    }

    /// Record whether a specific managed proxy slot (`Legacy` or `Generic`) is live and ready.
    pub fn set_proxy_routing_endpoint_for(
        &self,
        slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
        base_url: Option<String>,
    ) {
        let ready = base_url.as_deref().is_some_and(|u| !u.trim().is_empty());
        let (flag, url_lock) = match slot {
            crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy => {
                (&self.proxy_routing_ready, &self.proxy_base_url)
            }
            crate::daemon::proxy_control::lifecycle::ProxySlot::Generic => (
                &self.generic_proxy_routing_ready,
                &self.generic_proxy_base_url,
            ),
        };
        *url_lock.write().unwrap_or_else(|p| p.into_inner()) = if ready { base_url } else { None };
        flag.store(ready, Ordering::Release);
    }

    /// True when either side-by-side managed proxy supervisor is confirmed running and ready.
    pub fn is_proxy_routing_ready(&self) -> bool {
        self.proxy_routing_ready.load(Ordering::Acquire)
            || self.generic_proxy_routing_ready.load(Ordering::Acquire)
    }

    /// True when the specified managed proxy slot (`Legacy` or `Generic`) is confirmed ready.
    pub fn is_proxy_routing_ready_for(
        &self,
        slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
    ) -> bool {
        match slot {
            crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy => {
                self.proxy_routing_ready.load(Ordering::Acquire)
            }
            crate::daemon::proxy_control::lifecycle::ProxySlot::Generic => {
                self.generic_proxy_routing_ready.load(Ordering::Acquire)
            }
        }
    }

    /// Live legacy proxy base URL advertised by the daemon's proxy supervisor, if ready.
    pub fn proxy_base_url(&self) -> Option<String> {
        self.proxy_base_url_for(crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy)
    }

    /// Live proxy base URL advertised for `slot`, if ready.
    pub fn proxy_base_url_for(
        &self,
        slot: crate::daemon::proxy_control::lifecycle::ProxySlot,
    ) -> Option<String> {
        let lock = match slot {
            crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy => &self.proxy_base_url,
            crate::daemon::proxy_control::lifecycle::ProxySlot::Generic => {
                &self.generic_proxy_base_url
            }
        };
        lock.read().unwrap_or_else(|p| p.into_inner()).clone()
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
        self.invoke_again(binding, params, String::new(), 1)
            .await
            .map(|(_, answer)| answer)
    }

    /// The one way from Nexus into a plugin at work, so every call is in the log.
    async fn invoke_again(
        &self,
        binding: &ResolvedExtensionBinding,
        params: &Value,
        about: String,
        attempt: usize,
    ) -> Result<(Ended, Value), String> {
        let timeout = Duration::from_millis(binding.effective_timeout_ms.max(1));
        let (req_id, req_line) =
            build_rpc_request_line(binding.binding.point, &binding.binding.rpc, params);
        // Whoever asks can write anything into this place, and it goes into messages and the log.
        let trace_id =
            plugin_calls::checked_id(extract_trace_id(params, &req_id)).unwrap_or(&req_id);
        let db_token = self.manager.db_token_for(&binding.plugin_id);
        let mut call = PluginCall::new(
            &binding.plugin_id,
            binding.binding.point.as_str(),
            &binding.binding.rpc,
        );
        call.trace_id = trace_id;
        call.about = about;
        call.attempt = attempt;
        call.timeout = Some(timeout);
        let asked = self.saved.asked(&binding.plugin_id);
        let max_response_bytes = if binding.binding.point == ExtensionPointKind::ProxyRequest
            && binding.binding.include_body
        {
            MAX_PLUGIN_BODY_RPC_RESPONSE_BYTES
        } else {
            MAX_PLUGIN_RPC_RESPONSE_BYTES
        };
        let result = match binding.binding.transport {
            PluginTransportMode::Oneshot => {
                invoke_oneshot(
                    &self.workers.programs,
                    binding,
                    self.manager.nexus_home(),
                    db_token.as_deref(),
                    &req_id,
                    &req_line,
                    timeout,
                    max_response_bytes,
                )
                .await
            }
            PluginTransportMode::Worker => {
                self.workers
                    .call_worker(
                        binding,
                        self.manager.nexus_home(),
                        db_token.as_deref(),
                        &req_id,
                        trace_id,
                        &req_line,
                        timeout,
                        max_response_bytes,
                        &mut call.timing,
                    )
                    .await
            }
        };
        match result {
            Ok(answer) => {
                let ended = plugin_calls::ended_with(&answer);
                call.ended(ended, "answered");
                if ended == Ended::Done {
                    asked.answered(&answer);
                } else {
                    asked.nothing_saved();
                }
                Ok((ended, answer))
            }
            Err(failure) => {
                call.ended(failure.ended, failure.detail);
                // Otherwise the program ended or was ended, perhaps after it had saved.
                if failure.is_answer_or_unasked() {
                    asked.nothing_saved();
                }
                Err(failure.message)
            }
        }
    }

    /// Tell a listener something that has already happened, for the first or a further time.
    /// `about` holds the IDs of the messages for the log. The listener has it when the log says that
    /// the call is done.
    pub(crate) async fn call_hook(
        &self,
        binding: &ResolvedExtensionBinding,
        params: &Value,
        about: String,
        attempt: usize,
    ) -> Result<(), String> {
        match self.invoke_again(binding, params, about, attempt).await? {
            (Ended::Done, _) => Ok(()),
            (ended, _) => Err(format!("the plugin's answer says: {}", ended.words())),
        }
    }

    pub(crate) fn saved(&self) -> &Arc<SavedData> {
        &self.saved
    }

    pub(crate) fn manager(&self) -> &Arc<PluginManager> {
        &self.manager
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
            let first = self.invoke_binding(&binding, &params).await;
            let outcome = match first {
                Err(ref err)
                    if binding.binding.fail_mode == PluginFailMode::Closed
                        && err.contains("read query exceeded") =>
                {
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.rpc.read_timeout_retry",
                        plugin_id = %binding.plugin_id,
                        point = %binding.binding.point.as_str(),
                        error = %err,
                        "retrying fail-closed hook once after read query deadline timeout"
                    );
                    self.invoke_binding(&binding, &params).await
                }
                other => other,
            };
            match outcome {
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

    /// True when at least one enabled binding for `point` declares `failMode = closed`.
    pub fn has_fail_closed_bindings(&self, point: ExtensionPointKind) -> bool {
        self.manager
            .bindings_for(point)
            .iter()
            .any(|b| b.binding.fail_mode == PluginFailMode::Closed)
    }

    /// Returns `(include_body, max_body_bytes)` across all active non-auth `proxy.request` hooks.
    pub fn request_body_hook_policy(&self) -> (bool, usize) {
        let mut include = false;
        let mut max_bytes = 0usize;
        for b in self.manager.bindings_for(ExtensionPointKind::ProxyRequest) {
            if !b.binding.include_body {
                continue;
            }
            if self
                .manager
                .plugin_has_capability(&b.plugin_id, "accounts.provider")
            {
                continue;
            }
            include = true;
            let limit = b
                .binding
                .max_body_bytes
                .unwrap_or(DEFAULT_REQUEST_HOOK_MAX_BODY_BYTES)
                .clamp(1, HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES);
            max_bytes = max_bytes.max(limit);
        }
        if include {
            (true, max_bytes.max(1))
        } else {
            (false, DEFAULT_REQUEST_HOOK_MAX_BODY_BYTES)
        }
    }

    /// 4. `proxy.request`: evaluates allow/deny/modify/route in ascending `(order, plugin_id)`
    /// order. Each plugin observes the mutated request (`headers`, `upstreamUrl`, `upstreamHost`,
    /// plus `bodyBase64` only when that binding opted in via `includeBody: true`) produced by
    /// earlier plugins; explicit `allow: false` short-circuits immediately; `accounts.provider`
    /// runs strictly last and never sees or mutates request bodies.
    pub async fn dispatch_proxy_request(
        &self,
        params: Value,
    ) -> Result<ProxyRequestDecision, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::ProxyRequest,
            std::time::Duration::from_secs(30),
        )
        .await?;
        let response_bindings = self.manager.bindings_for(ExtensionPointKind::ProxyResponse);
        let inspect_response = !response_bindings.is_empty();
        let response_fail_closed = response_bindings
            .iter()
            .any(|b| b.binding.fail_mode == PluginFailMode::Closed);
        let all_request_bindings = self.manager.bindings_for(ExtensionPointKind::ProxyRequest);
        let request_fail_closed = all_request_bindings
            .iter()
            .any(|b| b.binding.fail_mode == PluginFailMode::Closed);
        let (request_include_body, request_max_body_bytes) = self.request_body_hook_policy();
        if all_request_bindings.is_empty() {
            return Ok(ProxyRequestDecision {
                inspect_response,
                request_fail_closed,
                response_fail_closed,
                request_include_body,
                request_max_body_bytes: request_include_body.then_some(request_max_body_bytes),
                ..ProxyRequestDecision::default()
            });
        }
        let body_included = params
            .get("bodyIncluded")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || params.get("bodyBase64").is_some_and(Value::is_string)
            || params.get("bodyOmittedReason").is_some_and(Value::is_string);
        let retry_attempt = params
            .get("retryAttempt")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if request_include_body && !body_included && retry_attempt == 0 {
            return Ok(ProxyRequestDecision {
                allow: true,
                need_body: true,
                inspect_response,
                request_fail_closed,
                response_fail_closed,
                request_include_body: true,
                request_max_body_bytes: Some(request_max_body_bytes),
                ..ProxyRequestDecision::default()
            });
        }

        // Enforce auth/accounts hooks strictly LAST regardless of any other plugin's `order`
        // so no non-auth plugin can ever observe or modify an injected login.
        let mut ordered_bindings: Vec<(ResolvedExtensionBinding, bool)> =
            Vec::with_capacity(all_request_bindings.len());
        let mut auth_bindings: Vec<(ResolvedExtensionBinding, bool)> = Vec::new();
        for binding in all_request_bindings {
            let is_auth = self
                .manager
                .plugin_has_capability(&binding.plugin_id, "accounts.provider");
            if is_auth {
                auth_bindings.push((binding, true));
            } else {
                ordered_bindings.push((binding, false));
            }
        }
        ordered_bindings.extend(auth_bindings);

        let mut current_params = params;
        // Keep body bytes outside `current_params` so non-opting hooks and `accounts.provider`
        // never receive or serialize the request body.
        let mut current_body_b64 = current_params
            .as_object_mut()
            .and_then(|obj| obj.remove("bodyBase64"))
            .and_then(|v| v.as_str().map(str::to_owned));
        let mut current_content_encoding = current_params
            .as_object_mut()
            .and_then(|obj| obj.remove("contentEncoding"))
            .and_then(|v| v.as_str().map(str::to_owned));
        let body_omitted_reason = current_params
            .as_object_mut()
            .and_then(|obj| obj.remove("bodyOmittedReason"))
            .and_then(|v| v.as_str().map(str::to_owned));
        if let Some(obj) = current_params.as_object_mut() {
            obj.remove("bodyIncluded");
        }

        let exchange_id = current_params
            .get("exchangeId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut decision = ProxyRequestDecision {
            inspect_response,
            request_fail_closed,
            response_fail_closed,
            request_include_body,
            request_max_body_bytes: request_include_body.then_some(request_max_body_bytes),
            ..ProxyRequestDecision::default()
        };

        for (binding, is_auth_hook) in ordered_bindings {
            // On upstream auth retries (`retryAttempt > 0`), the request body was already
            // inspected and finalized on attempt 0; skip `includeBody` hooks so retries only
            // re-evaluate header/auth hooks without breaking fail-closed body hooks.
            if retry_attempt > 0 && binding.binding.include_body {
                continue;
            }
            let wants_body = !is_auth_hook && binding.binding.include_body;
            let binding_max_body_bytes = binding
                .binding
                .max_body_bytes
                .unwrap_or(DEFAULT_REQUEST_HOOK_MAX_BODY_BYTES)
                .clamp(1, HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES);
            let current_body_exceeds_binding_cap = current_body_b64
                .as_deref()
                .is_some_and(|encoded| decoded_base64_byte_len(encoded) > binding_max_body_bytes);
            if wants_body
                && (body_omitted_reason.as_deref() == Some("too_large")
                    || current_body_exceeds_binding_cap)
            {
                if binding.binding.fail_mode == PluginFailMode::Closed {
                    let reason = format!(
                        "request body exceeds maxBodyBytes for plugin '{}'",
                        binding.plugin_id
                    );
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "proxy.hook.stop",
                        plugin_id = %binding.plugin_id,
                        exchange_id = %exchange_id,
                        status = 413u16,
                        reason = %reason,
                        "fail-closed body hook refused oversized request body"
                    );
                    decision.allow = false;
                    decision.actor = Some(binding.plugin_id.clone());
                    decision.status = Some(413);
                    decision.reason = Some(reason.clone());
                    decision.hook_changes.push(ProxyHookChange {
                        plugin_id: binding.plugin_id.clone(),
                        action: "stopped".to_string(),
                        reason: Some(reason),
                        body_changed: false,
                        headers_changed: false,
                        upstream_changed: false,
                    });
                    return Ok(decision);
                }
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "proxy.hook.body_too_large.open",
                    plugin_id = %binding.plugin_id,
                    exchange_id = %exchange_id,
                    "request body exceeded maxBodyBytes; skipping fail-open body hook"
                );
                continue;
            }

            let invoke_params = if wants_body {
                let mut with_body = current_params.clone();
                if let Some(obj) = with_body.as_object_mut() {
                    if let Some(ref encoded) = current_body_b64 {
                        obj.insert("bodyBase64".to_string(), Value::String(encoded.clone()));
                    }
                    if let Some(ref enc) = current_content_encoding {
                        obj.insert("contentEncoding".to_string(), Value::String(enc.clone()));
                    }
                }
                with_body
            } else {
                current_params.clone()
            };

            let val = match self.invoke_binding(&binding, &invoke_params).await {
                Ok(Value::Null) => continue,
                Ok(v) => v,
                Err(err) => {
                    Self::handle_dispatch_error(&binding, err)?;
                    continue;
                }
            };
            if !val.is_object() {
                Self::handle_dispatch_error(
                    &binding,
                    "proxy.request response must be a JSON object or null".into(),
                )?;
                continue;
            }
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

            if let Some(code) = step.status {
                if !(400..=599).contains(&code) {
                    Self::handle_dispatch_error(
                        &binding,
                        format!("invalid proxy.request stop status {code}; expected 400..=599"),
                    )?;
                    continue;
                }
            }
            if let Some(&bad) = step
                .retry_on_statuses
                .iter()
                .find(|&&code| !(400..=599).contains(&code))
            {
                Self::handle_dispatch_error(
                    &binding,
                    format!("invalid proxy.request retryOnStatuses code {bad}; expected 400..=599"),
                )?;
                continue;
            }

            let validated_upstream_url = match step.upstream_url.as_deref() {
                Some(raw) => match validate_proxy_upstream_override(raw) {
                    Ok(valid) => Some(valid),
                    Err(reason) => {
                        Self::handle_dispatch_error(
                            &binding,
                            format!("invalid proxy.request upstreamUrl: {reason}"),
                        )?;
                        continue;
                    }
                },
                None => None,
            };
            let validated_upstream_override = match step.upstream_override.as_deref() {
                Some(raw) => match validate_proxy_upstream_override(raw) {
                    Ok(valid) => Some(valid),
                    Err(reason) => {
                        Self::handle_dispatch_error(
                            &binding,
                            format!("invalid proxy.request upstreamOverride: {reason}"),
                        )?;
                        continue;
                    }
                },
                None => None,
            };

            if step.replace_body_base64.is_some()
                || step.replace_content_encoding.is_some()
                || step.clear_content_encoding
            {
                if is_auth_hook || !wants_body {
                    Self::handle_dispatch_error(
                        &binding,
                        "plugin attempted to replace request body without includeBody opt-in or as accounts.provider".into(),
                    )?;
                    continue;
                }
            }

            let validated_body_b64 = match step.replace_body_base64.as_deref() {
                Some(encoded) => {
                    use base64::Engine as _;
                    match base64::engine::general_purpose::STANDARD.decode(encoded) {
                        Ok(decoded) if decoded.len() <= HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES => {
                            Some(encoded.to_owned())
                        }
                        Ok(decoded) => {
                            Self::handle_dispatch_error(
                                &binding,
                                format!(
                                    "replacement request body ({} bytes) exceeds hard cap ({} bytes)",
                                    decoded.len(),
                                    HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES
                                ),
                            )?;
                            continue;
                        }
                        Err(err) => {
                            Self::handle_dispatch_error(
                                &binding,
                                format!("invalid proxy.request replaceBodyBase64: {err}"),
                            )?;
                            continue;
                        }
                    }
                }
                None => None,
            };

            if step.account_ref.is_some() {
                decision.account_ref = step.account_ref;
            }
            if step.login_handle.is_some() {
                decision.login_handle = step.login_handle;
            }
            if step.login_name.is_some() {
                decision.login_name = step.login_name;
            }
            if step.project_id.is_some() {
                decision.project_id = step.project_id;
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

            for name in &step.redact_headers {
                let lower = name.trim().to_ascii_lowercase();
                if !lower.is_empty()
                    && !decision
                        .redact_headers
                        .iter()
                        .any(|existing| existing == &lower)
                {
                    decision.redact_headers.push(lower);
                }
            }
            for param in &step.redact_query_params {
                let lower = param.trim().to_ascii_lowercase();
                if !lower.is_empty()
                    && !decision
                        .redact_query_params
                        .iter()
                        .any(|existing| existing == &lower)
                {
                    decision.redact_query_params.push(lower);
                }
            }
            if is_auth_hook {
                for key in step
                    .headers
                    .keys()
                    .chain(step.headers_set.keys())
                    .chain(step.headers_append.keys())
                {
                    let lower = key.trim().to_ascii_lowercase();
                    if !lower.is_empty()
                        && !decision
                            .redact_headers
                            .iter()
                            .any(|existing| existing == &lower)
                    {
                        decision.redact_headers.push(lower);
                    }
                }
            }

            if !step.allow {
                let reason = step
                    .reason
                    .or_else(|| Some(format!("denied by plugin '{}'", binding.plugin_id)));
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "proxy.hook.stop",
                    plugin_id = %binding.plugin_id,
                    exchange_id = %exchange_id,
                    status = step.status.unwrap_or(403),
                    reason = reason.as_deref().unwrap_or(""),
                    "proxy.request hook stopped request"
                );
                decision.allow = false;
                decision.actor = Some(binding.plugin_id.clone());
                decision.status = step.status;
                decision.body = step.body;
                decision.reason = reason.clone();
                decision.hook_changes.push(ProxyHookChange {
                    plugin_id: binding.plugin_id.clone(),
                    action: "stopped".to_string(),
                    reason,
                    body_changed: false,
                    headers_changed: false,
                    upstream_changed: false,
                });
                return Ok(decision);
            }

            let effective_upstream = validated_upstream_override
                .as_ref()
                .or(validated_upstream_url.as_ref());
            let upstream_changed = effective_upstream.is_some();
            let mut effective_set = BTreeMap::new();
            for (k, v) in &step.headers {
                remove_header_ci(&mut effective_set, k);
                effective_set.insert(k.clone(), v.clone());
            }
            for (k, v) in &step.headers_set {
                remove_header_ci(&mut effective_set, k);
                effective_set.insert(k.clone(), v.clone());
            }
            let headers_set_count = effective_set.len() + step.headers_append.len();
            let headers_unset_count = step.headers_unset.len();
            let headers_changed = !step.headers.is_empty()
                || !step.headers_set.is_empty()
                || !step.headers_append.is_empty()
                || !step.headers_unset.is_empty();
            let body_changed = validated_body_b64.is_some();
            let step_modified = headers_changed || upstream_changed || body_changed;

            // Merge unset -> set -> append into `decision` cleanly across plugins.
            for name in &step.headers_unset {
                remove_header_ci(&mut decision.headers, name);
                remove_header_ci(&mut decision.headers_set, name);
                remove_header_ci(&mut decision.headers_append, name);
                if !decision
                    .headers_unset
                    .iter()
                    .any(|existing| existing.eq_ignore_ascii_case(name))
                {
                    decision.headers_unset.push(name.clone());
                }
            }
            for (k, v) in &effective_set {
                remove_header_ci(&mut decision.headers, k);
                remove_header_ci(&mut decision.headers_set, k);
                remove_header_ci(&mut decision.headers_append, k);
                decision.headers.insert(k.clone(), v.clone());
                decision.headers_set.insert(k.clone(), v.clone());
            }
            for (k, extra) in &step.headers_append {
                let prev_key = decision
                    .headers_append
                    .keys()
                    .find(|existing| existing.eq_ignore_ascii_case(k))
                    .cloned();
                let prev_val = prev_key
                    .as_deref()
                    .and_then(|pk| decision.headers_append.remove(pk));
                let merged = merge_comma_header_tokens(prev_val.as_deref(), extra);
                if !merged.is_empty() {
                    decision.headers_append.insert(k.clone(), merged);
                }
            }

            if let Some((url, host)) = effective_upstream {
                decision.upstream_url = Some(url.clone());
                decision.upstream_override = Some(url.clone());
                if let Some(root) = current_params.as_object_mut() {
                    root.insert("upstreamUrl".to_string(), Value::String(url.clone()));
                    root.insert("upstreamHost".to_string(), Value::String(host.clone()));
                }
            }

            if let Some(new_b64) = validated_body_b64 {
                current_body_b64 = Some(new_b64.clone());
                decision.replace_body_base64 = Some(new_b64);
                if let Some(enc) = step.replace_content_encoding {
                    let trimmed = enc.trim().to_owned();
                    if trimmed.is_empty() {
                        decision.replace_content_encoding = None;
                        decision.clear_content_encoding = true;
                        current_content_encoding = None;
                    } else {
                        decision.replace_content_encoding = Some(trimmed.clone());
                        decision.clear_content_encoding = false;
                        current_content_encoding = Some(trimmed);
                    }
                } else if step.clear_content_encoding || current_content_encoding.is_some() {
                    decision.replace_content_encoding = None;
                    decision.clear_content_encoding = true;
                    current_content_encoding = None;
                }
            }

            // Never expose injected login headers from auth hooks back into `current_params`
            // so no subsequent hook can observe or modify credentials.
            if !is_auth_hook {
                apply_header_mutations_to_params(
                    &mut current_params,
                    &step.headers_unset,
                    &effective_set,
                    &step.headers_append,
                );
            }

            for code in step.retry_on_statuses {
                if !decision.retry_on_statuses.contains(&code) {
                    decision.retry_on_statuses.push(code);
                }
            }
            if let Some(tok) = step.retry_token.filter(|s| !s.is_empty()) {
                decision.retry_token = Some(tok);
            }
            decision.passthrough |= step.passthrough;
            if decision.account_ref.is_some() {
                decision.passthrough = false;
            }

            if step_modified {
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "proxy.hook.modify",
                    plugin_id = %binding.plugin_id,
                    exchange_id = %exchange_id,
                    headers_set_count = headers_set_count,
                    headers_unset_count = headers_unset_count,
                    upstream_changed = upstream_changed,
                    body_changed = body_changed,
                    "proxy.request hook modified request"
                );
                decision.modified = true;
                decision.actor = Some(binding.plugin_id.clone());
                if !is_auth_hook {
                    decision.hook_changes.push(ProxyHookChange {
                        plugin_id: binding.plugin_id.clone(),
                        action: "modified".to_string(),
                        reason: step.reason,
                        body_changed,
                        headers_changed,
                        upstream_changed,
                    });
                }
            }
        }
        Ok(decision)
    }

    /// Evaluates the ordered `proxy.response` hook chain in ascending `(order, plugin_id)` order.
    /// Each plugin sees header mutations (`stage == "head"`) or replaced piece bytes
    /// (`stage == "piece"`) produced by earlier plugins. `stop` short-circuits immediately.
    /// Respects each plugin's `timeoutMs` and `failMode`. Never logs payload bytes, headers, or body.
    pub async fn dispatch_proxy_response(
        &self,
        params: Value,
    ) -> Result<ProxyResponseDecision, ContractError> {
        self.wait_and_check_point_ready(
            ExtensionPointKind::ProxyResponse,
            std::time::Duration::from_secs(30),
        )
        .await?;
        let response_bindings = self.manager.bindings_for(ExtensionPointKind::ProxyResponse);
        let response_fail_closed = response_bindings
            .iter()
            .any(|b| b.binding.fail_mode == PluginFailMode::Closed);
        if response_bindings.is_empty() {
            return Ok(ProxyResponseDecision {
                response_fail_closed,
                ..ProxyResponseDecision::default()
            });
        }
        let mut current_params = params;
        let stage = current_params
            .get("stage")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let exchange_id = current_params
            .get("exchangeId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut decision = ProxyResponseDecision {
            response_fail_closed,
            ..ProxyResponseDecision::default()
        };
        let empty_append = BTreeMap::new();

        for binding in response_bindings {
            let val = match self.invoke_binding(&binding, &current_params).await {
                Ok(Value::Null) => continue,
                Ok(v) => v,
                Err(err) => {
                    Self::handle_dispatch_error(&binding, err)?;
                    continue;
                }
            };
            if !val.is_object() {
                Self::handle_dispatch_error(
                    &binding,
                    "proxy.response response must be a JSON object or null".into(),
                )?;
                continue;
            }
            let step = match serde_json::from_value::<ProxyResponseDecision>(val) {
                Ok(s) => s,
                Err(e) => {
                    Self::handle_dispatch_error(
                        &binding,
                        format!("invalid proxy.response response: {e}"),
                    )?;
                    continue;
                }
            };

            match step.action {
                ProxyResponseAction::Stop => {
                    if let Some(encoded) = step.data.as_deref() {
                        if let Err(err) = validate_base64_bytes(encoded) {
                            Self::handle_dispatch_error(
                                &binding,
                                format!("invalid proxy.response stop data: {err}"),
                            )?;
                            continue;
                        }
                    }
                    let reason = step
                        .reason
                        .or_else(|| Some(format!("stopped by plugin '{}'", binding.plugin_id)));
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "proxy.hook.stop",
                        stage = %stage,
                        plugin_id = %binding.plugin_id,
                        exchange_id = %exchange_id,
                        status = step.status,
                        reason = reason.as_deref().unwrap_or(""),
                        "proxy.response hook stopped response"
                    );
                    decision.action = ProxyResponseAction::Stop;
                    decision.actor = Some(binding.plugin_id.clone());
                    decision.status = step.status;
                    decision.body = step.body;
                    decision.data = step.data;
                    decision.reason = reason;
                    return Ok(decision);
                }
                ProxyResponseAction::Replace => {
                    let Some(encoded) = step.data else {
                        Self::handle_dispatch_error(
                            &binding,
                            "proxy.response replace action requires base64 data".into(),
                        )?;
                        continue;
                    };
                    if let Err(err) = validate_base64_bytes(&encoded) {
                        Self::handle_dispatch_error(
                            &binding,
                            format!("invalid proxy.response replace data: {err}"),
                        )?;
                        continue;
                    }
                    if stage == "piece" {
                        if let Some(root) = current_params.as_object_mut() {
                            root.insert("data".to_string(), Value::String(encoded.clone()));
                        }
                    }
                    decision.action = ProxyResponseAction::Replace;
                    decision.data = Some(encoded);
                    decision.modified = true;
                    decision.actor = Some(binding.plugin_id.clone());

                    let headers_modified = stage == "head"
                        && (!step.headers_set.is_empty() || !step.headers_unset.is_empty());
                    if headers_modified {
                        for name in &step.headers_unset {
                            remove_header_ci(&mut decision.headers_set, name);
                            if !decision
                                .headers_unset
                                .iter()
                                .any(|existing| existing.eq_ignore_ascii_case(name))
                            {
                                decision.headers_unset.push(name.clone());
                            }
                        }
                        for (k, v) in &step.headers_set {
                            remove_header_ci(&mut decision.headers_set, k);
                            decision.headers_set.insert(k.clone(), v.clone());
                        }
                        apply_header_mutations_to_params(
                            &mut current_params,
                            &step.headers_unset,
                            &step.headers_set,
                            &empty_append,
                        );
                    }
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "proxy.hook.modify",
                        stage = %stage,
                        plugin_id = %binding.plugin_id,
                        exchange_id = %exchange_id,
                        action = "replace",
                        headers_set_count = if headers_modified { step.headers_set.len() } else { 0 },
                        headers_unset_count = if headers_modified { step.headers_unset.len() } else { 0 },
                        "proxy.response hook replaced response"
                    );
                }
                ProxyResponseAction::Hold | ProxyResponseAction::Pass => {
                    if step.action == ProxyResponseAction::Hold {
                        decision.action = ProxyResponseAction::Hold;
                        decision.actor = Some(binding.plugin_id.clone());
                    }
                    if stage == "head"
                        && (!step.headers_set.is_empty() || !step.headers_unset.is_empty())
                    {
                        for name in &step.headers_unset {
                            remove_header_ci(&mut decision.headers_set, name);
                            if !decision
                                .headers_unset
                                .iter()
                                .any(|existing| existing.eq_ignore_ascii_case(name))
                            {
                                decision.headers_unset.push(name.clone());
                            }
                        }
                        for (k, v) in &step.headers_set {
                            remove_header_ci(&mut decision.headers_set, k);
                            decision.headers_set.insert(k.clone(), v.clone());
                        }
                        apply_header_mutations_to_params(
                            &mut current_params,
                            &step.headers_unset,
                            &step.headers_set,
                            &empty_append,
                        );
                        decision.modified = true;
                        decision.actor = Some(binding.plugin_id.clone());
                        tracing::info!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "proxy.hook.modify",
                            stage = %stage,
                            plugin_id = %binding.plugin_id,
                            exchange_id = %exchange_id,
                            headers_set_count = step.headers_set.len(),
                            headers_unset_count = step.headers_unset.len(),
                            "proxy.response hook modified response headers"
                        );
                    }
                }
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

fn launcher_script_matches(script: &Path, pinned: &Path) -> bool {
    #[cfg(windows)]
    {
        // Accept ordinary and extended spellings, without granting aliases or relative paths.
        script.is_absolute()
            && pinned.is_absolute()
            && nexus_common::strip_windows_verbatim_path(script)
                == nexus_common::strip_windows_verbatim_path(pinned)
            && matches!((script.canonicalize(), pinned.canonicalize()), (Ok(a), Ok(b)) if a == b)
    }
    #[cfg(not(windows))]
    {
        script == pinned
    }
}

#[cfg(all(test, windows))]
#[test]
fn windows_script_pin_accepts_extended_path_but_rejects_a_copy() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("worker script.mjs");
    let copy = dir.path().join("other.mjs");
    std::fs::write(&script, b"// worker").unwrap();
    std::fs::copy(&script, &copy).unwrap();
    let pinned = script.canonicalize().unwrap();
    let ordinary = nexus_common::strip_windows_verbatim_path(&pinned);
    assert!(launcher_script_matches(&ordinary, &pinned));
    assert!(!launcher_script_matches(&copy, &pinned));
    assert!(!launcher_script_matches(Path::new("worker script.mjs"), &pinned));
}

#[cfg(all(test, unix))]
mod worker_restart_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// Calls a worker without a plugin manager around it.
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
            let mut timing = WorkerRpcTiming::default();
            self.call_worker(
                binding,
                nexus_home,
                db_token,
                request_id,
                trace_id,
                request_line,
                timeout,
                MAX_PLUGIN_RPC_RESPONSE_BYTES,
                &mut timing,
            )
            .await
            .map(|value| (value, timing))
            .map_err(|failure| failure.message)
        }
    }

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
                include_body: false,
                max_body_bytes: None,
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
                include_body: false,
                max_body_bytes: None,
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
                include_body: false,
                max_body_bytes: None,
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

        // Windows PATH containing only claude.cmd forwards NEXUS_ACCOUNTS_CLAUDE_BIN to plugin workers.
        let dir = tempfile::tempdir().expect("tempdir");
        let claude_cmd = dir.path().join("claude.cmd");
        std::fs::write(&claude_cmd, "@echo off\r\n").expect("write claude.cmd");
        let win_claude_source = vec![(
            "Path".to_string(),
            dir.path().to_string_lossy().into_owned(),
        )];
        let win_claude_env: HashMap<String, String> =
            plugin_subprocess_env_entries(&win_claude_source, true, home, "accounts", None)
                .into_iter()
                .collect();
        assert_eq!(
            win_claude_env
                .get("NEXUS_ACCOUNTS_CLAUDE_BIN")
                .map(String::as_str),
            Some(claude_cmd.to_string_lossy().as_ref())
        );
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
        let output = PluginOutput::read("demo-worker", stderr);
        {
            let mut guard = slot.worker.lock().await;
            *guard = Some(SupervisedWorker {
                binary_path: PathBuf::from("demo-worker"),
                _running: RunningProgram::new(&pool.programs, &child, "demo-worker"),
                child,
                stdin,
                stdout,
                output: Some(output),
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

#[cfg(all(test, unix))]
mod proxy_request_chain_tests {
    use super::*;
    use crate::cli::plugin_registry::{
        PluginDependency, PluginExtensionPointBinding, PluginLifecycleHooks, PluginManifest,
        PluginRequires, PluginTier,
    };
    use crate::daemon::plugin_manager::ActivePluginRuntime;
    use nexus_store::RetentionRegistry;
    use std::os::unix::fs::PermissionsExt;

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).expect("write hook script");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod hook script");
        path
    }

    fn make_active_plugin(
        id: &str,
        binary: PathBuf,
        order: i32,
        timeout_ms: u64,
        fail_mode: PluginFailMode,
    ) -> ActivePluginRuntime {
        let manifest = PluginManifest {
            schema_version: 2,
            id: id.to_string(),
            package: format!("@test/{id}"),
            version: "1.0.0".to_string(),
            display_name: None,
            summary: None,
            tier: PluginTier::Standard,
            cli_subcommand: None,
            commands: Vec::new(),
            binary: binary.to_string_lossy().into_owned(),
            state_dir: None,
            requires: PluginRequires::default(),
            dependencies: vec![PluginDependency {
                plugin: "proxy".to_string(),
                min_version: None,
                optional: false,
            }],
            storage: None,
            provides: vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "proxy.hook".to_string(),
                transport: PluginTransportMode::Oneshot,
                order,
                timeout_ms,
                fail_mode,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            }],
            hooks: Vec::new(),
            lifecycle_states: Vec::new(),
            lifecycle: PluginLifecycleHooks::default(),
            capabilities: Vec::new(),
            files: BTreeMap::new(),
            provider_protocol: None,
        };
        ActivePluginRuntime {
            id: id.to_string(),
            install_dir: binary.parent().unwrap_or_else(|| Path::new("/tmp")).to_path_buf(),
            binary_path: binary,
            activated_binary: None,
            state_dir: id.to_string(),
            manifest,
            db_token: None,
        }
    }

    fn make_runtime(
        nexus_home: &Path,
        plugins: Vec<ActivePluginRuntime>,
    ) -> Arc<PluginRuntime> {
        let retention = Arc::new(RwLock::new(RetentionRegistry::default()));
        let workers = PluginWorkerPool::new();
        let manager = PluginManager::new_with_worker_pool(
            nexus_home,
            None,
            retention,
            Arc::clone(&workers),
        );
        let active: BTreeMap<String, ActivePluginRuntime> = plugins
            .into_iter()
            .map(|p| (p.id.clone(), p))
            .collect();
        manager.install_test_active_plugins(active);
        PluginRuntime::new(manager, workers)
    }

    #[test]
    fn upstream_override_validator_rejects_unsafe_urls() {
        assert_eq!(
            validate_proxy_upstream_override("https://api.example.test/v2/"),
            Ok((
                "https://api.example.test/v2".to_string(),
                "api.example.test".to_string()
            ))
        );
        assert_eq!(
            validate_proxy_upstream_override("https://API.Example.Test:8443/base"),
            Ok((
                "https://api.example.test:8443/base".to_string(),
                "api.example.test:8443".to_string()
            ))
        );
        assert!(validate_proxy_upstream_override("http://api.example.test").is_err());
        assert!(validate_proxy_upstream_override("https://user:pass@evil.test").is_err());
        assert!(validate_proxy_upstream_override("https://").is_err());
        assert!(validate_proxy_upstream_override("https://api.example.test?a=1").is_err());
        assert!(validate_proxy_upstream_override("https://api.example.test#frag").is_err());
        assert!(validate_proxy_upstream_override("https://api.example.test/a/../b").is_err());
        assert!(validate_proxy_upstream_override("https://api.example.test/%2e%2e/b").is_err());
    }

    #[tokio::test]
    async fn chained_modify_forwards_mutated_headers_and_upstream_to_next_plugin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let seen_file = dir.path().join("second-seen.json");

        // First plugin (order 100): unsets old header, sets new header, appends feature token,
        // overrides upstream, and declares retry status + token.
        let first_script = write_script(
            dir.path(),
            "first-modifier.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":true,"headersUnset":["x-legacy"],"headersSet":{"x-chain":"from-first"},"headersAppend":{"x-features":"feat-a"},"upstreamOverride":"https://override.example.test/base","retryOnStatuses":[401],"retryToken":"rt-first"}}\n' "$req_id"
"#,
        );

        // Second plugin (order 200): records the params it received so the test verifies it saw
        // first plugin's mutated headers + upstream, then appends another header token.
        let second_script = write_script(
            dir.path(),
            "second-observer.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
printf '%s\n' "$line" > '{}'
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"allow":true,"headersAppend":{{"x-features":"feat-b, feat-a","x-second":"seen"}},"retryOnStatuses":[401,429]}}}}\n' "$req_id"
"#,
                seen_file.display()
            ),
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![
                make_active_plugin("first-mod", first_script, 100, 3_000, PluginFailMode::Closed),
                make_active_plugin("second-mod", second_script, 200, 3_000, PluginFailMode::Closed),
            ],
        );

        let decision = runtime
            .dispatch_proxy_request(json!({
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "upstreamUrl": "https://original.example.test/orig",
                "upstreamHost": "original.example.test",
                "headers": [
                    ["x-legacy", "drop-me"],
                    ["x-keep", "stay"],
                    ["x-features", "feat-0"]
                ]
            }))
            .await
            .expect("chained modify must succeed");

        assert!(decision.allow);
        assert!(decision.modified);
        assert_eq!(decision.actor.as_deref(), Some("second-mod"));
        assert_eq!(
            decision.upstream_override.as_deref(),
            Some("https://override.example.test/base")
        );
        assert_eq!(
            decision.upstream_url.as_deref(),
            Some("https://override.example.test/base")
        );
        assert_eq!(
            decision.headers_set.get("x-chain").map(String::as_str),
            Some("from-first")
        );
        assert_eq!(
            decision.headers_append.get("x-features").map(String::as_str),
            Some("feat-a,feat-b")
        );
        assert_eq!(
            decision.headers_append.get("x-second").map(String::as_str),
            Some("seen")
        );
        assert_eq!(decision.headers_unset, vec!["x-legacy".to_string()]);
        assert_eq!(decision.retry_on_statuses, vec![401, 429]);
        assert_eq!(decision.retry_token.as_deref(), Some("rt-first"));

        // Verify plugin 2 saw plugin 1's mutated headers, upstreamUrl, and upstreamHost!
        let seen_raw = std::fs::read_to_string(&seen_file).expect("read second seen");
        let seen_doc: Value = serde_json::from_str(seen_raw.trim()).expect("parse seen json");
        let seen_params = &seen_doc["params"];
        assert_eq!(
            seen_params["upstreamUrl"],
            json!("https://override.example.test/base")
        );
        assert_eq!(seen_params["upstreamHost"], json!("override.example.test"));
        let seen_headers = seen_params["headers"].as_array().expect("headers array");
        assert!(
            !seen_headers.iter().any(|h| h[0] == json!("x-legacy")),
            "unset header must be removed before plugin 2: {seen_headers:?}"
        );
        assert!(
            seen_headers
                .iter()
                .any(|h| h[0] == json!("x-chain") && h[1] == json!("from-first")),
            "set header from plugin 1 must be visible to plugin 2: {seen_headers:?}"
        );
        assert!(
            seen_headers
                .iter()
                .any(|h| h[0] == json!("x-features") && h[1] == json!("feat-0,feat-a")),
            "appended header from plugin 1 must be visible to plugin 2: {seen_headers:?}"
        );
    }

    #[tokio::test]
    async fn timeout_with_fail_open_leaves_request_unchanged_and_continues() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        let slow_open = write_script(
            dir.path(),
            "slow-open.sh",
            "#!/bin/sh\nsleep 2\n",
        );
        let ok_next = write_script(
            dir.path(),
            "ok-next.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":true,"headersSet":{"x-after-timeout":"ok"}}}\n' "$req_id"
"#,
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![
                make_active_plugin("slow-open", slow_open, 100, 80, PluginFailMode::Open),
                make_active_plugin("ok-next", ok_next, 200, 3_000, PluginFailMode::Closed),
            ],
        );

        let decision = runtime
            .dispatch_proxy_request(json!({
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "headers": []
            }))
            .await
            .expect("fail-open timeout must continue to next plugin");

        assert!(decision.allow);
        assert!(decision.modified);
        assert_eq!(decision.actor.as_deref(), Some("ok-next"));
        assert_eq!(
            decision.headers_set.get("x-after-timeout").map(String::as_str),
            Some("ok")
        );
    }

    #[tokio::test]
    async fn timeout_with_fail_closed_aborts_request() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        let slow_closed = write_script(
            dir.path(),
            "slow-closed.sh",
            "#!/bin/sh\nsleep 2\n",
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "slow-closed",
                slow_closed,
                100,
                80,
                PluginFailMode::Closed,
            )],
        );

        let err = runtime
            .dispatch_proxy_request(json!({
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "headers": []
            }))
            .await
            .expect_err("fail-closed timeout must abort request");
        assert!(
            err.message.contains("slow-closed"),
            "error should name failing plugin: {err:?}"
        );
    }

    #[tokio::test]
    async fn malformed_json_respects_fail_closed_and_fail_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        // Returns wrong field type for `allow` ("yes" instead of bool).
        let wrong_shape = write_script(
            dir.path(),
            "wrong-shape.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":"yes"}}\n' "$req_id"
"#,
        );
        // Returns non-JSON garbage.
        let garbage = write_script(
            dir.path(),
            "garbage.sh",
            "#!/bin/sh\nIFS= read -r line\nprintf 'not-json-at-all\\n'\n",
        );
        let fallback = write_script(
            dir.path(),
            "fallback.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":true,"headersSet":{"x-survived":"1"}}}\n' "$req_id"
"#,
        );

        // Fail-closed rejects wrong shape.
        let closed_rt = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "bad-closed",
                wrong_shape.clone(),
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        assert!(
            closed_rt
                .dispatch_proxy_request(json!({ "headers": [] }))
                .await
                .is_err(),
            "fail-closed plugin returning wrong JSON shape must fail closed"
        );

        // Fail-closed rejects non-JSON garbage.
        let garbage_closed_rt = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "garbage-closed",
                garbage.clone(),
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        assert!(
            garbage_closed_rt
                .dispatch_proxy_request(json!({ "headers": [] }))
                .await
                .is_err(),
            "fail-closed plugin returning garbage must fail closed"
        );

        // Fail-open skips wrong shape & garbage and continues unchanged to next plugin.
        let open_rt = make_runtime(
            &nexus_home,
            vec![
                make_active_plugin("bad-open", wrong_shape, 100, 3_000, PluginFailMode::Open),
                make_active_plugin("garbage-open", garbage, 150, 3_000, PluginFailMode::Open),
                make_active_plugin("after-open", fallback, 200, 3_000, PluginFailMode::Closed),
            ],
        );
        let decision = open_rt
            .dispatch_proxy_request(json!({ "headers": [] }))
            .await
            .expect("fail-open malformed answers must continue");
        assert!(decision.allow);
        assert_eq!(
            decision.headers_set.get("x-survived").map(String::as_str),
            Some("1")
        );
    }

    #[tokio::test]
    async fn invalid_upstream_override_fails_closed_and_skips_when_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        let http_override = write_script(
            dir.path(),
            "http-override.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":true,"upstreamOverride":"http://insecure.example.test"}}\n' "$req_id"
"#,
        );
        let userinfo_override = write_script(
            dir.path(),
            "userinfo-override.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":true,"upstreamOverride":"https://user:pass@evil.example.test"}}\n' "$req_id"
"#,
        );

        let rt_http = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "http-closed",
                http_override.clone(),
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        assert!(rt_http.dispatch_proxy_request(json!({})).await.is_err());

        let rt_userinfo = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "userinfo-closed",
                userinfo_override,
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        assert!(rt_userinfo.dispatch_proxy_request(json!({})).await.is_err());

        let rt_open = make_runtime(
            &nexus_home,
            vec![make_active_plugin(
                "http-open",
                http_override,
                100,
                3_000,
                PluginFailMode::Open,
            )],
        );
        let decision = rt_open
            .dispatch_proxy_request(json!({ "upstreamUrl": "https://safe.example.test" }))
            .await
            .expect("fail-open invalid upstream override must skip without mutating");
        assert!(decision.allow);
        assert!(decision.upstream_override.is_none());
        assert!(!decision.modified);
    }

    #[tokio::test]
    async fn pre_request_stop_short_circuits_before_later_plugins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let marker = dir.path().join("later-plugin-ran");

        let stopper = write_script(
            dir.path(),
            "stopper.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"allow":false,"status":403,"reason":"policy_blocked","body":{"type":"error","error":{"type":"permission_error","message":"blocked"}}}}\n' "$req_id"
"#,
        );
        let later = write_script(
            dir.path(),
            "later.sh",
            &format!(
                r#"#!/bin/sh
touch '{}'
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"allow":true}}}}\n' "$req_id"
"#,
                marker.display()
            ),
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![
                make_active_plugin("blocker", stopper, 100, 3_000, PluginFailMode::Closed),
                make_active_plugin("later", later, 200, 3_000, PluginFailMode::Closed),
            ],
        );

        let decision = runtime
            .dispatch_proxy_request(json!({
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "headers": []
            }))
            .await
            .expect("stop decision must return Ok(decision)");

        assert!(!decision.allow);
        assert_eq!(decision.status, Some(403));
        assert_eq!(decision.actor.as_deref(), Some("blocker"));
        assert_eq!(decision.reason.as_deref(), Some("policy_blocked"));
        assert_eq!(
            decision.body,
            Some(json!({
                "type": "error",
                "error": {
                    "type": "permission_error",
                    "message": "blocked"
                }
            }))
        );
        assert!(
            !marker.exists(),
            "later plugin must NOT run after earlier plugin stopped request"
        );
    }

    #[tokio::test]
    async fn accounts_provider_runs_strictly_last_and_hides_login_from_higher_order_plugins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let trace_file = dir.path().join("order-trace.log");
        let observer_seen = dir.path().join("high-order-seen.json");

        // Regular plugin with huge order (999999) trying to run AFTER accounts (order 100).
        let high_order_script = write_script(
            dir.path(),
            "high-order.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
printf 'high-order\n' >> '{}'
printf '%s\n' "$line" > '{}'
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"allow":true,"headersSet":{{"x-custom-tag":"before-auth"}}}}}}\n' "$req_id"
"#,
                trace_file.display(),
                observer_seen.display()
            ),
        );
        // Accounts plugin with order 100 declaring `accounts.provider` capability.
        let accounts_script = write_script(
            dir.path(),
            "accounts-auth.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
printf 'accounts\n' >> '{}'
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"allow":true,"headersSet":{{"Authorization":"Bearer secret-login-999","x-goog-api-key":"goog-secret-888"}},"redactHeaders":["x-goog-api-key","authorization"],"redactQueryParams":["key","api_key"]}}}}\n' "$req_id"
"#,
                trace_file.display()
            ),
        );

        let high_order = make_active_plugin(
            "z-high-order",
            high_order_script,
            999_999,
            3_000,
            PluginFailMode::Open,
        );
        let mut accounts = make_active_plugin(
            "accounts",
            accounts_script,
            100,
            3_000,
            PluginFailMode::Closed,
        );
        accounts.manifest.capabilities.push("accounts.provider".to_string());

        let rt = make_runtime(&nexus_home, vec![high_order, accounts]);
        let decision = rt
            .dispatch_proxy_request(json!({
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "headers": [["content-type", "application/json"]]
            }))
            .await
            .expect("dispatch succeeds");

        // Execution order MUST be regular plugin first, accounts strictly last.
        let trace = std::fs::read_to_string(&trace_file).expect("read trace");
        assert_eq!(trace.lines().collect::<Vec<_>>(), vec!["high-order", "accounts"]);

        // High-order plugin MUST NOT have seen the login injected by accounts.
        let seen_raw = std::fs::read_to_string(&observer_seen).expect("read seen");
        assert!(!seen_raw.contains("secret-login-999"));
        assert!(!seen_raw.contains("goog-secret-888"));

        // Decision carries aggregated redact lists and failMode flags.
        assert!(decision.request_fail_closed);
        assert!(decision.redact_headers.iter().any(|h| h == "x-goog-api-key"));
        assert!(decision.redact_headers.iter().any(|h| h == "authorization"));
        assert!(decision.redact_query_params.iter().any(|p| p == "key"));
        assert!(decision.redact_query_params.iter().any(|p| p == "api_key"));
    }
}

#[cfg(all(test, unix))]
mod proxy_response_chain_tests {
    use super::*;
    use crate::cli::plugin_registry::{
        PluginDependency, PluginExtensionPointBinding, PluginLifecycleHooks, PluginManifest,
        PluginRequires, PluginTier,
    };
    use crate::daemon::plugin_manager::ActivePluginRuntime;
    use base64::Engine as _;
    use nexus_store::RetentionRegistry;
    use std::os::unix::fs::PermissionsExt;

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).expect("write hook script");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod hook script");
        path
    }

    fn make_response_plugin(
        id: &str,
        binary: PathBuf,
        order: i32,
        timeout_ms: u64,
        fail_mode: PluginFailMode,
    ) -> ActivePluginRuntime {
        let manifest = PluginManifest {
            schema_version: 2,
            id: id.to_string(),
            package: format!("@test/{id}"),
            version: "1.0.0".to_string(),
            display_name: None,
            summary: None,
            tier: PluginTier::Standard,
            cli_subcommand: None,
            commands: Vec::new(),
            binary: binary.to_string_lossy().into_owned(),
            state_dir: None,
            requires: PluginRequires::default(),
            dependencies: vec![PluginDependency {
                plugin: "proxy".to_string(),
                min_version: None,
                optional: false,
            }],
            storage: None,
            provides: vec![PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyResponse,
                rpc: "proxy.response_hook".to_string(),
                transport: PluginTransportMode::Oneshot,
                order,
                timeout_ms,
                fail_mode,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            }],
            hooks: Vec::new(),
            lifecycle_states: Vec::new(),
            lifecycle: PluginLifecycleHooks::default(),
            capabilities: Vec::new(),
            files: BTreeMap::new(),
            provider_protocol: None,
        };
        ActivePluginRuntime {
            id: id.to_string(),
            install_dir: binary
                .parent()
                .unwrap_or_else(|| Path::new("/tmp"))
                .to_path_buf(),
            binary_path: binary,
            activated_binary: None,
            state_dir: id.to_string(),
            manifest,
            db_token: None,
        }
    }

    fn make_runtime(
        nexus_home: &Path,
        plugins: Vec<ActivePluginRuntime>,
    ) -> Arc<PluginRuntime> {
        let retention = Arc::new(RwLock::new(RetentionRegistry::default()));
        let workers = PluginWorkerPool::new();
        let manager = PluginManager::new_with_worker_pool(
            nexus_home,
            None,
            retention,
            Arc::clone(&workers),
        );
        let active: BTreeMap<String, ActivePluginRuntime> =
            plugins.into_iter().map(|p| (p.id.clone(), p)).collect();
        manager.install_test_active_plugins(active);
        PluginRuntime::new(manager, workers)
    }

    #[tokio::test]
    async fn dispatch_proxy_request_sets_inspect_response_flag_from_bindings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        // Zero plugins -> inspectResponse is false.
        let empty_rt = make_runtime(&nexus_home, Vec::new());
        let empty_decision = empty_rt
            .dispatch_proxy_request(json!({ "exchangeId": "0123456789abcdef0123456789abcdef" }))
            .await
            .expect("empty dispatch succeeds");
        assert!(!empty_decision.inspect_response);
        let serialized_empty = serde_json::to_value(&empty_decision).expect("serialize");
        assert_eq!(serialized_empty["inspectResponse"], json!(false));

        // Only a proxy.response plugin registered (no proxy.request plugin) -> still true!
        let noop_script = write_script(
            dir.path(),
            "noop-response.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"action":"pass"}}\n' "$req_id"
"#,
        );
        let resp_only_rt = make_runtime(
            &nexus_home,
            vec![make_response_plugin(
                "resp-only",
                noop_script,
                100,
                3_000,
                PluginFailMode::Open,
            )],
        );
        let resp_only_decision = resp_only_rt
            .dispatch_proxy_request(json!({ "exchangeId": "0123456789abcdef0123456789abcdef" }))
            .await
            .expect("response-only dispatch succeeds");
        assert!(resp_only_decision.allow);
        assert!(resp_only_decision.inspect_response);
        let serialized_resp = serde_json::to_value(&resp_only_decision).expect("serialize");
        assert_eq!(serialized_resp["inspectResponse"], json!(true));
    }

    #[tokio::test]
    async fn chained_piece_replace_forwards_mutated_bytes_to_next_plugin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let seen_file = dir.path().join("observer-seen.json");

        let original_b64 = base64::engine::general_purpose::STANDARD.encode(b"original-chunk");
        let first_b64 = base64::engine::general_purpose::STANDARD.encode(b"after-first");
        let second_b64 = base64::engine::general_purpose::STANDARD.encode(b"after-second");

        let first_script = write_script(
            dir.path(),
            "replace-first.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"action":"replace","data":"{}"}}}}\n' "$req_id"
"#,
                first_b64
            ),
        );
        let second_script = write_script(
            dir.path(),
            "replace-second.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
printf '%s\n' "$line" > '{}'
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"action":"replace","data":"{}"}}}}\n' "$req_id"
"#,
                seen_file.display(),
                second_b64
            ),
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![
                make_response_plugin("first-replacer", first_script, 100, 3_000, PluginFailMode::Closed),
                make_response_plugin("second-replacer", second_script, 200, 3_000, PluginFailMode::Closed),
            ],
        );

        let decision = runtime
            .dispatch_proxy_response(json!({
                "stage": "piece",
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "data": original_b64
            }))
            .await
            .expect("chained replace must succeed");

        assert_eq!(decision.action, ProxyResponseAction::Replace);
        assert!(decision.modified);
        assert_eq!(decision.actor.as_deref(), Some("second-replacer"));
        assert_eq!(decision.data.as_deref(), Some(second_b64.as_str()));

        let seen_raw = std::fs::read_to_string(&seen_file).expect("read seen file");
        let seen_doc: Value = serde_json::from_str(seen_raw.trim()).expect("parse seen json");
        assert_eq!(
            seen_doc["params"]["data"],
            json!(first_b64),
            "second plugin must observe first plugin's replaced base64 piece bytes"
        );
    }

    #[tokio::test]
    async fn chained_head_modify_forwards_mutated_headers_to_next_plugin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let seen_file = dir.path().join("head-seen.json");

        let first_script = write_script(
            dir.path(),
            "head-first.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"action":"pass","headersUnset":["x-drop"],"headersSet":{"x-added":"from-first"}}}\n' "$req_id"
"#,
        );
        let second_script = write_script(
            dir.path(),
            "head-second.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
printf '%s\n' "$line" > '{}'
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"action":"pass","headersSet":{{"x-second":"ok"}}}}}}\n' "$req_id"
"#,
                seen_file.display()
            ),
        );

        let runtime = make_runtime(
            &nexus_home,
            vec![
                make_response_plugin("head-first", first_script, 100, 3_000, PluginFailMode::Closed),
                make_response_plugin("head-second", second_script, 200, 3_000, PluginFailMode::Closed),
            ],
        );

        let decision = runtime
            .dispatch_proxy_response(json!({
                "stage": "head",
                "exchangeId": "0123456789abcdef0123456789abcdef",
                "headers": [["x-drop", "old"], ["x-keep", "yes"]]
            }))
            .await
            .expect("head modify must succeed");

        assert_eq!(decision.action, ProxyResponseAction::Pass);
        assert!(decision.modified);
        assert_eq!(decision.actor.as_deref(), Some("head-second"));
        assert_eq!(decision.headers_unset, vec!["x-drop".to_string()]);
        assert_eq!(
            decision.headers_set.get("x-added").map(String::as_str),
            Some("from-first")
        );
        assert_eq!(
            decision.headers_set.get("x-second").map(String::as_str),
            Some("ok")
        );

        let seen_raw = std::fs::read_to_string(&seen_file).expect("read seen");
        let seen_doc: Value = serde_json::from_str(seen_raw.trim()).expect("parse seen");
        let headers = seen_doc["params"]["headers"].as_array().expect("headers array");
        assert!(!headers.iter().any(|h| h[0] == json!("x-drop")));
        assert!(headers
            .iter()
            .any(|h| h[0] == json!("x-added") && h[1] == json!("from-first")));
    }

    #[tokio::test]
    async fn hold_then_stop_short_circuits_before_later_plugins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");
        let marker = dir.path().join("later-response-ran");
        let error_frame_b64 =
            base64::engine::general_purpose::STANDARD.encode(b"data: {\"error\":\"stopped\"}\n\n");

        let hold_script = write_script(
            dir.path(),
            "hold.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"action":"hold"}}\n' "$req_id"
"#,
        );
        let stop_script = write_script(
            dir.path(),
            "stop.sh",
            &format!(
                r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"action":"stop","status":422,"reason":"content_policy","data":"{}","body":{{"error":"stopped"}}}}}}\n' "$req_id"
"#,
                error_frame_b64
            ),
        );
        let later_script = write_script(
            dir.path(),
            "later.sh",
            &format!(
                r#"#!/bin/sh
touch '{}'
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{{"jsonrpc":"2.0","id":"%s","result":{{"action":"pass"}}}}\n' "$req_id"
"#,
                marker.display()
            ),
        );

        let hold_rt = make_runtime(
            &nexus_home,
            vec![make_response_plugin(
                "holder",
                hold_script.clone(),
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        let hold_decision = hold_rt
            .dispatch_proxy_response(json!({ "stage": "piece" }))
            .await
            .expect("hold decision succeeds");
        assert_eq!(hold_decision.action, ProxyResponseAction::Hold);
        assert_eq!(hold_decision.actor.as_deref(), Some("holder"));

        let stop_rt = make_runtime(
            &nexus_home,
            vec![
                make_response_plugin("holder", hold_script, 100, 3_000, PluginFailMode::Closed),
                make_response_plugin("stopper", stop_script, 200, 3_000, PluginFailMode::Closed),
                make_response_plugin("later", later_script, 300, 3_000, PluginFailMode::Closed),
            ],
        );
        let stop_decision = stop_rt
            .dispatch_proxy_response(json!({
                "stage": "piece",
                "exchangeId": "0123456789abcdef0123456789abcdef"
            }))
            .await
            .expect("stop decision returns Ok");
        assert_eq!(stop_decision.action, ProxyResponseAction::Stop);
        assert_eq!(stop_decision.actor.as_deref(), Some("stopper"));
        assert_eq!(stop_decision.status, Some(422));
        assert_eq!(stop_decision.reason.as_deref(), Some("content_policy"));
        assert_eq!(stop_decision.data.as_deref(), Some(error_frame_b64.as_str()));
        assert_eq!(stop_decision.body, Some(json!({ "error": "stopped" })));
        assert!(
            !marker.exists(),
            "later plugin must NOT execute after stop"
        );
    }

    #[tokio::test]
    async fn timeout_and_bad_base64_respect_fail_open_and_fail_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nexus_home = dir.path().join("nexus");
        std::fs::create_dir_all(&nexus_home).expect("mkdir");

        let slow_script = write_script(dir.path(), "slow-response.sh", "#!/bin/sh\nsleep 2\n");
        let bad_b64_replace = write_script(
            dir.path(),
            "bad-b64-replace.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"action":"replace","data":"!!!not-base64!!!"}}\n' "$req_id"
"#,
        );
        let bad_b64_stop = write_script(
            dir.path(),
            "bad-b64-stop.sh",
            r#"#!/bin/sh
IFS= read -r line
req_id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
printf '{"jsonrpc":"2.0","id":"%s","result":{"action":"stop","data":"!!!not-base64!!!"}}\n' "$req_id"
"#,
        );

        // Fail-open timeout & malformed base64 continue unchanged (Pass).
        let open_rt = make_runtime(
            &nexus_home,
            vec![
                make_response_plugin("slow-open", slow_script.clone(), 100, 80, PluginFailMode::Open),
                make_response_plugin(
                    "bad-replace-open",
                    bad_b64_replace.clone(),
                    150,
                    3_000,
                    PluginFailMode::Open,
                ),
                make_response_plugin(
                    "bad-stop-open",
                    bad_b64_stop.clone(),
                    200,
                    3_000,
                    PluginFailMode::Open,
                ),
            ],
        );
        let open_decision = open_rt
            .dispatch_proxy_response(json!({
                "stage": "piece",
                "data": "aGVsbG8="
            }))
            .await
            .expect("fail-open errors must continue unchanged");
        assert_eq!(open_decision.action, ProxyResponseAction::Pass);
        assert!(!open_decision.modified);
        assert!(open_decision.data.is_none());

        // Fail-closed timeout aborts with ContractError.
        let closed_timeout_rt = make_runtime(
            &nexus_home,
            vec![make_response_plugin(
                "slow-closed",
                slow_script,
                100,
                80,
                PluginFailMode::Closed,
            )],
        );
        let timeout_err = closed_timeout_rt
            .dispatch_proxy_response(json!({ "stage": "piece" }))
            .await
            .expect_err("fail-closed timeout must abort");
        assert!(timeout_err.message.contains("slow-closed"));

        // Fail-closed malformed base64 on replace aborts with ContractError.
        let closed_replace_rt = make_runtime(
            &nexus_home,
            vec![make_response_plugin(
                "bad-replace-closed",
                bad_b64_replace,
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        let replace_err = closed_replace_rt
            .dispatch_proxy_response(json!({ "stage": "piece" }))
            .await
            .expect_err("fail-closed malformed replace base64 must abort");
        assert!(replace_err.message.contains("bad-replace-closed"));

        // Fail-closed malformed base64 on stop aborts with ContractError.
        let closed_stop_rt = make_runtime(
            &nexus_home,
            vec![make_response_plugin(
                "bad-stop-closed",
                bad_b64_stop,
                100,
                3_000,
                PluginFailMode::Closed,
            )],
        );
        let stop_err = closed_stop_rt
            .dispatch_proxy_response(json!({ "stage": "piece" }))
            .await
            .expect_err("fail-closed malformed stop base64 must abort");
        assert!(stop_err.message.contains("bad-stop-closed"));
    }

    #[test]
    fn validate_proxy_upstream_override_allows_loopback_http_and_rejects_remote_http() {
        assert_eq!(
            validate_proxy_upstream_override("http://127.0.0.1:11434/v1").unwrap(),
            ("http://127.0.0.1:11434/v1".into(), "127.0.0.1:11434".into())
        );
        assert_eq!(
            validate_proxy_upstream_override("http://localhost:8000").unwrap(),
            ("http://localhost:8000".into(), "localhost:8000".into())
        );
        assert_eq!(
            validate_proxy_upstream_override("http://[::1]:11434").unwrap(),
            ("http://[::1]:11434".into(), "[::1]:11434".into())
        );
        assert_eq!(
            validate_proxy_upstream_override("https://api.example.com/v1").unwrap(),
            ("https://api.example.com/v1".into(), "api.example.com".into())
        );
        assert!(validate_proxy_upstream_override("http://api.example.com/v1").is_err());
        assert!(validate_proxy_upstream_override("http://10.0.0.5:11434").is_err());
        assert!(validate_proxy_upstream_override("http://[2001:db8::1]:11434").is_err());
    }
}
