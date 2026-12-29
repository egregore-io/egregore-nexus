//! Cross-platform execution for scheduled script jobs and long-running supervised
//! watcher jobs.
//!
//! - Unix: places each child in its own process group (`setpgid(0, 0)`) and tears down
//!   the whole group with `SIGTERM`, a short grace window, then `SIGKILL`.
//! - Windows: assigns each child to a dedicated Job Object configured with
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and terminates via `TerminateJobObject`
//!   (no `SIGTERM`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nexus_store::repos::scheduled_jobs::{ScheduledJobRow, ScheduledJobs};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{watch, Notify, Semaphore};

use crate::daemon::app::AppState;
use crate::daemon::jobs::{deliver_job_message_for_source, now_ms};

pub const MAX_SCRIPT_OUTPUT_BYTES: usize = 16 * 1024;
const MAX_CONCURRENT_SCRIPTS: usize = 4;
const WATCHER_HEALTHY_RESET_SECS: u64 = 60;
const WATCHER_MAX_BACKOFF_MS: u64 = 60_000;
const WATCHER_BURST_FLUSH_MS: u64 = 400;
const WATCHER_DRAIN_AFTER_EXIT_MS: u64 = 500;
const WATCHER_WINDOW_SECS: u64 = 60;
const MAX_WATCHER_LINE_EXCERPT: usize = 512;
const MAX_WATCHER_RAW_LINE_BYTES: usize = 64 * 1024;

/// Outcome of a single bounded script execution.
#[derive(Debug, Clone)]
pub struct ScriptRunOutcome {
    pub exit_code: Option<i64>,
    pub timed_out: bool,
    pub duration_ms: i64,
    pub output_hash: String,
    pub output_excerpt: String,
    pub output_non_empty: bool,
    pub spawn_error: Option<String>,
}

/// Build a clean, minimal environment for a script or watcher child process.
/// Strips Nexus daemon credentials, signing keys, and provider API keys while
/// preserving a usable OS `PATH` and baseline user variables on Unix and Windows.
pub fn build_safe_job_env(job: &ScheduledJobRow) -> Vec<(String, String)> {
    #[cfg(unix)]
    const ALLOWED_KEYS: &[&str] = &[
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TMPDIR",
        "XDG_RUNTIME_DIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
    ];
    #[cfg(windows)]
    const ALLOWED_KEYS: &[&str] = &[
        "PATH",
        "Path",
        "SystemRoot",
        "SYSTEMROOT",
        "COMSPEC",
        "ComSpec",
        "PATHEXT",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
        "ProgramFiles",
        "ProgramFiles(x86)",
        "ProgramData",
    ];

    let mut env = Vec::new();
    let mut has_path = false;
    for &key in ALLOWED_KEYS {
        if let Ok(val) = std::env::var(key) {
            if !val.is_empty() {
                if key.eq_ignore_ascii_case("PATH") {
                    if has_path {
                        continue;
                    }
                    has_path = true;
                }
                env.push((key.to_string(), val));
            }
        }
    }
    if !has_path {
        #[cfg(unix)]
        env.push((
            "PATH".into(),
            "/usr/local/bin:/usr/bin:/bin".into(),
        ));
        #[cfg(windows)]
        env.push((
            "PATH".into(),
            r"C:\Windows\System32;C:\Windows;C:\Windows\System32\Wbem".into(),
        ));
    }
    env.push(("NEXUS_JOB_ID".into(), job.id.clone()));
    env.push(("NEXUS_JOB_NAME".into(), job.name.clone()));
    env
}

/// Preserve the **end (tail)** of captured output up to `max_bytes` so failure
/// diagnostics printed at exit are never truncated away.
pub fn tail_excerpt(bytes: &[u8], max_bytes: usize) -> String {
    if bytes.is_empty() || max_bytes == 0 {
        return String::new();
    }
    if bytes.len() <= max_bytes {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let dropped = bytes.len() - max_bytes;
    let prefix = format!("[... truncated {dropped} leading bytes ...]\n");
    let keep = max_bytes.saturating_sub(prefix.len());
    let start = bytes.len().saturating_sub(keep);
    let tail = String::from_utf8_lossy(&bytes[start..]);
    format!("{prefix}{tail}")
}

/// Bounded ring buffer that tracks the SHA-256 of the entire stream while keeping
/// only the trailing `cap` bytes in memory.
struct TailCapture {
    ring: VecDeque<u8>,
    cap: usize,
    total_bytes: usize,
    hasher: Sha256,
}

impl TailCapture {
    fn new(cap: usize) -> Self {
        Self {
            ring: VecDeque::with_capacity(cap.min(MAX_SCRIPT_OUTPUT_BYTES + 64)),
            cap,
            total_bytes: 0,
            hasher: Sha256::new(),
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.total_bytes = self.total_bytes.saturating_add(chunk.len());
        self.hasher.update(chunk);
        if self.cap == 0 {
            return;
        }
        if chunk.len() >= self.cap {
            self.ring.clear();
            self.ring.extend(&chunk[chunk.len() - self.cap..]);
            return;
        }
        let overflow = self.ring.len() + chunk.len();
        if overflow > self.cap {
            let drain = overflow - self.cap;
            self.ring.drain(..drain);
        }
        self.ring.extend(chunk);
    }

    fn finish(self) -> (String, String, bool) {
        let hash = hex::encode(self.hasher.finalize());
        let bytes: Vec<u8> = self.ring.into_iter().collect();
        let non_empty = bytes.iter().any(|b| !b.is_ascii_whitespace()) || self.total_bytes > 0;
        let excerpt = if self.total_bytes > self.cap {
            let dropped = self.total_bytes - bytes.len();
            let prefix = format!("[... truncated {dropped} leading bytes ...]\n");
            let keep = self.cap.saturating_sub(prefix.len());
            let start = bytes.len().saturating_sub(keep);
            format!("{prefix}{}", String::from_utf8_lossy(&bytes[start..]))
        } else {
            String::from_utf8_lossy(&bytes).into_owned()
        };
        (hash, excerpt, non_empty)
    }
}

async fn drain_reader_into<R: AsyncRead + Unpin>(
    mut reader: R,
    capture: Arc<Mutex<TailCapture>>,
) {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Ok(mut guard) = capture.lock() {
                    guard.push(&buf[..n]);
                }
            }
        }
    }
}

/// Cross-platform child process boundary: process group on Unix, Job Object on Windows.
struct ChildProcessGuard {
    #[cfg(unix)]
    pgid: Option<i32>,
    #[cfg(windows)]
    job: windows_sys::Win32::Foundation::HANDLE,
    #[cfg(windows)]
    armed: bool,
}

#[cfg(windows)]
unsafe impl Send for ChildProcessGuard {}
#[cfg(windows)]
unsafe impl Sync for ChildProcessGuard {}

impl ChildProcessGuard {
    fn configure_command(cmd: &mut Command) {
        #[cfg(unix)]
        {
            // Place the child in its own process group so timeout/shutdown terminates
            // both the child and any grandchildren it spawns.
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setpgid(0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        #[cfg(not(unix))]
        let _ = cmd;
    }

    fn attach(child: &Child) -> Self {
        #[cfg(unix)]
        {
            let pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
            Self { pgid }
        }
        #[cfg(windows)]
        {
            use std::mem::{size_of, zeroed};
            use std::ptr;
            use windows_sys::Win32::Foundation::CloseHandle;
            use windows_sys::Win32::System::JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
                SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            };

            let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
            if job.is_null() {
                return Self {
                    job: ptr::null_mut(),
                    armed: false,
                };
            }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let configured = unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const _,
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            };
            let assigned = configured != 0
                && child
                    .raw_handle()
                    .map(|h| unsafe { AssignProcessToJobObject(job, h as _) } != 0)
                    .unwrap_or(false);
            if !assigned {
                unsafe { CloseHandle(job) };
                return Self {
                    job: ptr::null_mut(),
                    armed: false,
                };
            }
            Self { job, armed: true }
        }
    }

    async fn terminate_tree(&mut self, child: &mut Child) {
        #[cfg(unix)]
        {
            if let Some(pgid) = self.pgid {
                unsafe {
                    libc::kill(-pgid, libc::SIGTERM);
                }
                let grace = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                if grace.is_err() {
                    unsafe {
                        libc::kill(-pgid, libc::SIGKILL);
                    }
                    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                } else {
                    // Leader exited during SIGTERM grace, but descendants that ignore
                    // SIGTERM may still be alive in the process group. Reap them too.
                    let deadline = Instant::now() + Duration::from_millis(200);
                    while Instant::now() < deadline {
                        if unsafe { libc::kill(-pgid, 0) } != 0 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    if unsafe { libc::kill(-pgid, 0) } == 0 {
                        unsafe {
                            libc::kill(-pgid, libc::SIGKILL);
                        }
                        let reap_deadline = Instant::now() + Duration::from_millis(200);
                        while Instant::now() < reap_deadline {
                            if unsafe { libc::kill(-pgid, 0) } != 0 {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                }
            } else {
                let _ = child.start_kill();
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            }
            self.pgid = None;
        }
        #[cfg(windows)]
        {
            if self.armed && !self.job.is_null() {
                unsafe {
                    windows_sys::Win32::System::JobObjects::TerminateJobObject(self.job, 1);
                }
                self.armed = false;
            }
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }
    }

    fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
        #[cfg(windows)]
        {
            self.armed = false;
        }
    }
}

impl Drop for ChildProcessGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            if let Some(pgid) = self.pgid.take() {
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
        }
        #[cfg(windows)]
        {
            if !self.job.is_null() {
                if self.armed {
                    unsafe {
                        windows_sys::Win32::System::JobObjects::TerminateJobObject(self.job, 1);
                    }
                }
                unsafe {
                    windows_sys::Win32::Foundation::CloseHandle(self.job);
                }
            }
        }
    }
}

fn prepare_command(job: &ScheduledJobRow) -> Result<Command, String> {
    let program = job
        .program
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "script job requires program".to_string())?;
    let mut cmd = Command::new(program);
    if let Some(args) = job.args.as_ref() {
        cmd.args(args);
    }
    if let Some(cwd) = job
        .cwd
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cmd.current_dir(cwd);
    }
    cmd.env_clear();
    cmd.envs(build_safe_job_env(job));
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);
    ChildProcessGuard::configure_command(&mut cmd);
    Ok(cmd)
}

/// Execute a single scheduled script job with clean env, timeout, and process-tree cleanup.
pub async fn run_script_process(
    job: &ScheduledJobRow,
    shutdown: Arc<Notify>,
) -> ScriptRunOutcome {
    let started = Instant::now();
    let timeout_secs = job.timeout_secs.unwrap_or(60).clamp(1, 600) as u64;
    let mut cmd = match prepare_command(job) {
        Ok(c) => c,
        Err(err) => {
            return ScriptRunOutcome {
                exit_code: None,
                timed_out: false,
                duration_ms: 0,
                output_hash: String::new(),
                output_excerpt: String::new(),
                output_non_empty: false,
                spawn_error: Some(err),
            };
        }
    };

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            return ScriptRunOutcome {
                exit_code: None,
                timed_out: false,
                duration_ms: started.elapsed().as_millis() as i64,
                output_hash: String::new(),
                output_excerpt: String::new(),
                output_non_empty: false,
                spawn_error: Some(format!("failed to spawn {}: {err}", job.program.as_deref().unwrap_or(""))),
            };
        }
    };
    let mut guard = ChildProcessGuard::attach(&child);

    // Bound stdout and stderr independently so heavy stdout padding cannot evict final stderr.
    let stream_cap = MAX_SCRIPT_OUTPUT_BYTES / 2;
    let stdout_cap = Arc::new(Mutex::new(TailCapture::new(stream_cap)));
    let stderr_cap = Arc::new(Mutex::new(TailCapture::new(stream_cap)));
    let stdout_task = child
        .stdout
        .take()
        .map(|out| tokio::spawn(drain_reader_into(out, stdout_cap.clone())));
    let stderr_task = child
        .stderr
        .take()
        .map(|err| tokio::spawn(drain_reader_into(err, stderr_cap.clone())));

    let mut timed_out = false;
    let mut interrupted = false;
    let exit_status = tokio::select! {
        res = child.wait() => res.ok(),
        _ = tokio::time::sleep(Duration::from_secs(timeout_secs)) => {
            timed_out = true;
            guard.terminate_tree(&mut child).await;
            None
        }
        _ = shutdown.notified() => {
            interrupted = true;
            guard.terminate_tree(&mut child).await;
            None
        }
    };
    if !timed_out && !interrupted {
        guard.terminate_tree(&mut child).await;
    }

    if let Some(t) = stdout_task {
        let _ = tokio::time::timeout(Duration::from_secs(1), t).await;
    }
    if let Some(t) = stderr_task {
        let _ = tokio::time::timeout(Duration::from_secs(1), t).await;
    }

    let (out_hash, out_excerpt, out_non_empty) = Arc::try_unwrap(stdout_cap)
        .ok()
        .and_then(|m| m.into_inner().ok())
        .map(|cap| cap.finish())
        .unwrap_or_else(|| (String::new(), String::new(), false));
    let (err_hash, err_excerpt, err_non_empty) = Arc::try_unwrap(stderr_cap)
        .ok()
        .and_then(|m| m.into_inner().ok())
        .map(|cap| cap.finish())
        .unwrap_or_else(|| (String::new(), String::new(), false));
    let output_non_empty = out_non_empty || err_non_empty;
    let output_hash = if err_non_empty {
        let mut combined = Sha256::new();
        combined.update(out_hash.as_bytes());
        combined.update(b"\0");
        combined.update(err_hash.as_bytes());
        hex::encode(combined.finalize())
    } else {
        out_hash
    };
    let output_excerpt = match (out_non_empty, err_non_empty) {
        (true, true) => {
            const SEP: &str = "\n[stderr]\n";
            let out_trimmed = out_excerpt.trim_end();
            let err_trimmed = err_excerpt.trim_end();
            let avail = MAX_SCRIPT_OUTPUT_BYTES.saturating_sub(SEP.len());
            let half = avail / 2;
            let (out_cap, err_cap) = if out_trimmed.len() <= half {
                (out_trimmed.len(), avail - out_trimmed.len())
            } else if err_trimmed.len() <= avail - half {
                (avail - err_trimmed.len(), err_trimmed.len())
            } else {
                (half, avail - half)
            };
            let out_part = trim_str_tail(out_trimmed, out_cap);
            let err_part = trim_str_tail(err_trimmed, err_cap);
            format!("{out_part}{SEP}{err_part}")
        }
        (true, false) => trim_str_tail(&out_excerpt, MAX_SCRIPT_OUTPUT_BYTES),
        (false, true) => trim_str_tail(&err_excerpt, MAX_SCRIPT_OUTPUT_BYTES),
        (false, false) => String::new(),
    };

    let exit_code = exit_status.and_then(|s| s.code()).map(i64::from);
    let spawn_error = if interrupted {
        Some("interrupted by daemon shutdown".to_string())
    } else if timed_out {
        Some(format!("script timed out after {timeout_secs}s"))
    } else {
        None
    };

    ScriptRunOutcome {
        exit_code,
        timed_out,
        duration_ms: started.elapsed().as_millis() as i64,
        output_hash,
        output_excerpt,
        output_non_empty,
        spawn_error,
    }
}

/// Parsed output line from a long-running watcher process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedWatcherLine {
    pub summary: String,
    pub body: String,
    pub delivery: String,
}

/// Parse one stdout line from a watcher: supports either plain text or a JSON
/// object `{ "title"?, "text", "delivery"?: "wake"|"quiet" }` (also accepting
/// `summary`, `body`, and boolean `wake`).
pub fn parse_watcher_line(job: &ScheduledJobRow, raw_line: &str) -> Option<ParsedWatcherLine> {
    let trimmed = raw_line.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('{') && trimmed.ends_with('}') {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
            let text = map
                .get("text")
                .or_else(|| map.get("body"))
                .or_else(|| map.get("message"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(body) = text {
                let summary = map
                    .get("title")
                    .or_else(|| map.get("summary"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("Watcher: {}", job.name));
                let delivery = if let Some(d) = map.get("delivery").and_then(Value::as_str) {
                    if d.eq_ignore_ascii_case("quiet") {
                        "quiet".to_string()
                    } else {
                        "wake".to_string()
                    }
                } else if let Some(wake) = map.get("wake").and_then(Value::as_bool) {
                    if wake { "wake" } else { "quiet" }.to_string()
                } else {
                    job.delivery.clone()
                };
                return Some(ParsedWatcherLine {
                    summary,
                    body: body.to_string(),
                    delivery,
                });
            }
        }
    }
    Some(ParsedWatcherLine {
        summary: format!("Watcher: {}", job.name),
        body: trimmed.to_string(),
        delivery: job.delivery.clone(),
    })
}

fn truncate_excerpt(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    const ELLIPSIS: &str = "…";
    if max_bytes <= ELLIPSIS.len() {
        let mut end = max_bytes;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_string();
    }
    let mut end = max_bytes - ELLIPSIS.len();
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ELLIPSIS}", &s[..end])
}

/// Keep strictly the last `max_bytes` UTF-8 bytes of `s` without exceeding `max_bytes`.
fn trim_str_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut start = s.len().saturating_sub(max_bytes);
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    s[start..].to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WatcherSpecKey {
    program: Option<String>,
    args: Option<Vec<String>>,
    cwd: Option<String>,
    target: String,
    delivery: String,
    max_events_per_minute: Option<i64>,
    restart_initial_backoff_ms: Option<i64>,
}

impl WatcherSpecKey {
    fn from_job(job: &ScheduledJobRow) -> Self {
        Self {
            program: job.program.clone(),
            args: job.args.clone(),
            cwd: job.cwd.clone(),
            target: job.target.clone(),
            delivery: job.delivery.clone(),
            max_events_per_minute: job.max_events_per_minute,
            restart_initial_backoff_ms: job.restart_initial_backoff_ms,
        }
    }
}

struct RunningWatcher {
    spec: WatcherSpecKey,
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

/// Manages single-flight script execution slots and long-running supervised watchers.
pub struct JobExecutionRuntime {
    script_semaphore: Arc<Semaphore>,
    in_flight_scripts: Mutex<HashSet<String>>,
    watchers: Mutex<HashMap<String, RunningWatcher>>,
    reconcile_lock: tokio::sync::Mutex<()>,
}

impl Default for JobExecutionRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl JobExecutionRuntime {
    pub fn new() -> Self {
        Self {
            script_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_SCRIPTS)),
            in_flight_scripts: Mutex::new(HashSet::new()),
            watchers: Mutex::new(HashMap::new()),
            reconcile_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn try_acquire_script_slot(&self, job_id: &str) -> bool {
        let Ok(mut set) = self.in_flight_scripts.lock() else {
            return false;
        };
        set.insert(job_id.to_string())
    }

    pub fn release_script_slot(&self, job_id: &str) {
        if let Ok(mut set) = self.in_flight_scripts.lock() {
            set.remove(job_id);
        }
    }

    pub fn script_semaphore(&self) -> Arc<Semaphore> {
        self.script_semaphore.clone()
    }

    /// Reconcile supervised watcher tasks against the enabled approved watchers in SQLite.
    /// Latches cancellation and joins any stopped/replaced watcher task before spawning its replacement.
    pub async fn reconcile_watchers(&self, state: &Arc<AppState>) {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        let desired = match ScheduledJobs::new(&state.store).list_enabled_watchers().await {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load enabled watcher jobs");
                return;
            }
        };
        let desired_map: HashMap<String, ScheduledJobRow> =
            desired.into_iter().map(|j| (j.id.clone(), j)).collect();

        let mut to_stop = Vec::new();
        let mut pending_spawn = Vec::new();
        {
            let Ok(mut running) = self.watchers.lock() else {
                return;
            };
            let existing_ids: Vec<String> = running.keys().cloned().collect();
            for id in existing_ids {
                match desired_map.get(&id) {
                    Some(job) => {
                        let key = WatcherSpecKey::from_job(job);
                        if running.get(&id).is_some_and(|r| r.spec != key) {
                            if let Some(old) = running.remove(&id) {
                                let _ = old.stop.send(true);
                                to_stop.push(old.join);
                            }
                            pending_spawn.push((job.clone(), key));
                        }
                    }
                    None => {
                        if let Some(old) = running.remove(&id) {
                            let _ = old.stop.send(true);
                            to_stop.push(old.join);
                        }
                    }
                }
            }
            for (id, job) in desired_map {
                if !running.contains_key(&id) {
                    let key = WatcherSpecKey::from_job(&job);
                    pending_spawn.push((job, key));
                }
            }
        }

        // Wait for every removed/replaced watcher task to exit before spawning replacements
        // so pause/replace never runs two instances of the same watcher concurrently.
        for join in to_stop {
            let _ = tokio::time::timeout(Duration::from_secs(6), join).await;
        }

        if pending_spawn.is_empty() {
            return;
        }
        let Ok(mut running) = self.watchers.lock() else {
            return;
        };
        for (job, key) in pending_spawn {
            if running.contains_key(&job.id) {
                continue;
            }
            let (stop_tx, stop_rx) = watch::channel(false);
            let state_clone = state.clone();
            let id = job.id.clone();
            let join = tokio::spawn(async move {
                supervise_watcher_loop(state_clone, job, stop_rx).await;
            });
            running.insert(
                id,
                RunningWatcher {
                    spec: key,
                    stop: stop_tx,
                    join,
                },
            );
        }
    }

    pub fn stop_all_watchers(&self) {
        if let Ok(mut running) = self.watchers.lock() {
            for (_, watcher) in running.drain() {
                let _ = watcher.stop.send(true);
            }
        }
    }
}

struct WatcherRateLimiter {
    max_per_minute: usize,
    window_start: Instant,
    sent_in_window: usize,
    suppressed_count: usize,
    last_suppressed_excerpt: Option<String>,
}

impl WatcherRateLimiter {
    fn new(max_per_minute: i64) -> Self {
        Self {
            max_per_minute: max_per_minute.clamp(1, 600) as usize,
            window_start: Instant::now(),
            sent_in_window: 0,
            suppressed_count: 0,
            last_suppressed_excerpt: None,
        }
    }

    fn record_line(&mut self, body: &str) -> bool {
        if self.window_start.elapsed() >= Duration::from_secs(WATCHER_WINDOW_SECS) {
            self.window_start = Instant::now();
            self.sent_in_window = 0;
        }
        if self.sent_in_window < self.max_per_minute {
            self.sent_in_window += 1;
            true
        } else {
            self.suppressed_count += 1;
            self.last_suppressed_excerpt = Some(truncate_excerpt(body, MAX_WATCHER_LINE_EXCERPT));
            false
        }
    }

    fn take_summary(&mut self, job_name: &str) -> Option<(String, String)> {
        if self.suppressed_count == 0 {
            return None;
        }
        let count = self.suppressed_count;
        let last = self.last_suppressed_excerpt.take().unwrap_or_default();
        self.suppressed_count = 0;
        let summary = format!("Watcher: {job_name} (+{count} suppressed)");
        let body = if last.is_empty() {
            format!("Suppressed {count} additional lines from watcher '{job_name}' (rate limit).")
        } else {
            format!(
                "Suppressed {count} additional lines from watcher '{job_name}' (rate limit). Last line: {last}"
            )
        };
        Some((summary, body))
    }
}

async fn wait_for_stop(stop_rx: &mut watch::Receiver<bool>) {
    if *stop_rx.borrow() {
        return;
    }
    while stop_rx.changed().await.is_ok() {
        if *stop_rx.borrow() {
            return;
        }
    }
}

/// Read one newline-delimited watcher line without allowing unbounded memory growth
/// or losing partial bytes when cancelled inside `tokio::select!`.
/// Bytes beyond `max_bytes` are discarded until the next `\n` (or EOF).
async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
    pending: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            if pending.is_empty() {
                return Ok(None);
            }
            let out = std::mem::take(pending);
            return Ok(Some(String::from_utf8_lossy(&out).into_owned()));
        }
        if let Some(pos) = buf.iter().position(|b| *b == b'\n') {
            if pending.len() < max_bytes {
                let take = pos.min(max_bytes - pending.len());
                pending.extend_from_slice(&buf[..take]);
            }
            reader.consume(pos + 1);
            if pending.last() == Some(&b'\r') {
                pending.pop();
            }
            let out = std::mem::take(pending);
            return Ok(Some(String::from_utf8_lossy(&out).into_owned()));
        }
        if pending.len() < max_bytes {
            let take = buf.len().min(max_bytes - pending.len());
            pending.extend_from_slice(&buf[..take]);
        }
        let consumed = buf.len();
        reader.consume(consumed);
    }
}

async fn supervise_watcher_loop(
    state: Arc<AppState>,
    job: ScheduledJobRow,
    mut stop_rx: watch::Receiver<bool>,
) {
    let initial_backoff_ms = job
        .restart_initial_backoff_ms
        .unwrap_or(1000)
        .clamp(100, WATCHER_MAX_BACKOFF_MS as i64) as u64;
    let mut backoff_ms = initial_backoff_ms;
    let mut restart_count = job.restart_count.unwrap_or(0);
    let mut limiter = WatcherRateLimiter::new(job.max_events_per_minute.unwrap_or(20));

    loop {
        if *stop_rx.borrow() {
            let _ = ScheduledJobs::new(&state.store)
                .update_watcher_state(
                    &job.id,
                    None,
                    None,
                    None,
                    Some(restart_count),
                    Some("stopped"),
                    None,
                    now_ms(),
                )
                .await;
            return;
        }
        let mut cmd = match prepare_command(&job) {
            Ok(c) => c,
            Err(err) => {
                let _ = ScheduledJobs::new(&state.store)
                    .update_watcher_state(
                        &job.id,
                        None,
                        None,
                        None,
                        Some(restart_count),
                        Some("failed"),
                        Some(&err),
                        now_ms(),
                    )
                    .await;
                return;
            }
        };

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let msg = format!("watcher spawn failed: {err}");
                restart_count += 1;
                let _ = ScheduledJobs::new(&state.store)
                    .update_watcher_state(
                        &job.id,
                        None,
                        None,
                        None,
                        Some(restart_count),
                        Some("failed"),
                        Some(&msg),
                        now_ms(),
                    )
                    .await;
                let stopped = tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => false,
                    _ = wait_for_stop(&mut stop_rx) => true,
                    _ = state.shutdown_requested.notified() => true,
                };
                if stopped {
                    let _ = ScheduledJobs::new(&state.store)
                        .update_watcher_state(
                            &job.id,
                            None,
                            None,
                            None,
                            Some(restart_count),
                            Some("stopped"),
                            None,
                            now_ms(),
                        )
                        .await;
                    return;
                }
                backoff_ms = (backoff_ms.saturating_mul(2)).min(WATCHER_MAX_BACKOFF_MS);
                continue;
            }
        };

        let mut guard = ChildProcessGuard::attach(&child);
        let run_started_instant = Instant::now();
        let run_started_ms = now_ms();
        let _ = ScheduledJobs::new(&state.store)
            .update_watcher_state(
                &job.id,
                Some(run_started_ms),
                None,
                None,
                Some(restart_count),
                Some("running"),
                None,
                run_started_ms,
            )
            .await;

        let stdout = child.stdout.take();
        let stderr_task = child.stderr.take().map(|err_pipe| {
            let cap = Arc::new(Mutex::new(TailCapture::new(4096)));
            let cap_clone = cap.clone();
            let handle = tokio::spawn(drain_reader_into(err_pipe, cap_clone));
            (handle, cap)
        });

        let mut lines = stdout.map(BufReader::new);
        let mut pending_line = Vec::new();
        let mut stopped_by_control = false;
        let mut burst_flush_deadline: Option<tokio::time::Instant> = None;
        let mut leader_exit_status: Option<std::process::ExitStatus> = None;
        let mut exit_drain_deadline: Option<tokio::time::Instant> = None;

        loop {
            if let Some(ref mut reader) = lines {
                let flush_fut = async {
                    if let Some(deadline) = burst_flush_deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                let drain_fut = async {
                    if let Some(deadline) = exit_drain_deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                tokio::select! {
                    res = child.wait(), if leader_exit_status.is_none() => {
                        if let Ok(status) = res {
                            leader_exit_status = Some(status);
                        }
                        // A background child may still hold stdout open after the leader exits;
                        // bound draining so we always terminate the process group and restart.
                        exit_drain_deadline = Some(
                            tokio::time::Instant::now()
                                + Duration::from_millis(WATCHER_DRAIN_AFTER_EXIT_MS),
                        );
                    }
                    line_res = read_bounded_line(reader, MAX_WATCHER_RAW_LINE_BYTES, &mut pending_line) => {
                        match line_res {
                            Ok(Some(raw_line)) => {
                                if let Some(parsed) = parse_watcher_line(&job, &raw_line) {
                                    let seen_ms = now_ms();
                                    let excerpt = truncate_excerpt(&parsed.body, MAX_WATCHER_LINE_EXCERPT);
                                    let _ = ScheduledJobs::new(&state.store)
                                        .update_watcher_state(
                                            &job.id,
                                            Some(run_started_ms),
                                            Some(seen_ms),
                                            Some(&excerpt),
                                            Some(restart_count),
                                            Some("running"),
                                            None,
                                            seen_ms,
                                        )
                                        .await;
                                    if !job.target.trim().is_empty() {
                                        if limiter.record_line(&parsed.body) {
                                            let _ = deliver_job_message_for_source(
                                                &state,
                                                Some(&job.id),
                                                Some(&job.name),
                                                Some(&job.message),
                                                &job.target,
                                                &parsed.summary,
                                                &parsed.body,
                                                &parsed.delivery,
                                            )
                                            .await;
                                        } else {
                                            burst_flush_deadline = Some(
                                                tokio::time::Instant::now()
                                                    + Duration::from_millis(WATCHER_BURST_FLUSH_MS),
                                            );
                                        }
                                    }
                                }
                            }
                            Ok(None) | Err(_) => {
                                break;
                            }
                        }
                    }
                    _ = flush_fut => {
                        burst_flush_deadline = None;
                        if let Some((summary, body)) = limiter.take_summary(&job.name) {
                            if !job.target.trim().is_empty() {
                                let _ = deliver_job_message_for_source(
                                    &state,
                                    Some(&job.id),
                                    Some(&job.name),
                                    Some(&job.message),
                                    &job.target,
                                    &summary,
                                    &body,
                                    &job.delivery,
                                )
                                .await;
                            }
                        }
                    }
                    _ = drain_fut => {
                        // Do one bounded catch-up read pass for lines already buffered in the pipe.
                        let catchup_end = tokio::time::Instant::now() + Duration::from_millis(100);
                        for _ in 0..32 {
                            let rem = catchup_end.saturating_duration_since(tokio::time::Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            match tokio::time::timeout(
                                rem.min(Duration::from_millis(20)),
                                read_bounded_line(reader, MAX_WATCHER_RAW_LINE_BYTES, &mut pending_line),
                            )
                            .await
                            {
                                Ok(Ok(Some(raw_line))) => {
                                    if let Some(parsed) = parse_watcher_line(&job, &raw_line) {
                                        let seen_ms = now_ms();
                                        let excerpt = truncate_excerpt(&parsed.body, MAX_WATCHER_LINE_EXCERPT);
                                        let _ = ScheduledJobs::new(&state.store)
                                            .update_watcher_state(
                                                &job.id,
                                                Some(run_started_ms),
                                                Some(seen_ms),
                                                Some(&excerpt),
                                                Some(restart_count),
                                                Some("running"),
                                                None,
                                                seen_ms,
                                            )
                                            .await;
                                        if !job.target.trim().is_empty() {
                                            if limiter.record_line(&parsed.body) {
                                                let _ = deliver_job_message_for_source(
                                                    &state,
                                                    Some(&job.id),
                                                    Some(&job.name),
                                                    Some(&job.message),
                                                    &job.target,
                                                    &parsed.summary,
                                                    &parsed.body,
                                                    &parsed.delivery,
                                                )
                                                .await;
                                            }
                                        }
                                    }
                                }
                                _ => break,
                            }
                        }
                        break;
                    }
                    _ = wait_for_stop(&mut stop_rx) => {
                        stopped_by_control = true;
                        break;
                    }
                    _ = state.shutdown_requested.notified() => {
                        stopped_by_control = true;
                        break;
                    }
                }
            } else {
                break;
            }
        }

        // Flush any pending rate-limit summary before exiting or restarting.
        if let Some((summary, body)) = limiter.take_summary(&job.name) {
            if !job.target.trim().is_empty() {
                let _ = deliver_job_message_for_source(
                    &state,
                    Some(&job.id),
                    Some(&job.name),
                    Some(&job.message),
                    &job.target,
                    &summary,
                    &body,
                    &job.delivery,
                )
                .await;
            }
        }

        if stopped_by_control {
            guard.terminate_tree(&mut child).await;
            let _ = ScheduledJobs::new(&state.store)
                .update_watcher_state(
                    &job.id,
                    None,
                    None,
                    None,
                    Some(restart_count),
                    Some("stopped"),
                    None,
                    now_ms(),
                )
                .await;
            return;
        }

        let exit_status = if let Some(status) = leader_exit_status {
            Some(status)
        } else {
            tokio::select! {
                res = tokio::time::timeout(Duration::from_secs(2), child.wait()) => {
                    res.ok().and_then(|r| r.ok())
                }
                _ = wait_for_stop(&mut stop_rx) => {
                    stopped_by_control = true;
                    None
                }
                _ = state.shutdown_requested.notified() => {
                    stopped_by_control = true;
                    None
                }
            }
        };
        if stopped_by_control || *stop_rx.borrow() {
            guard.terminate_tree(&mut child).await;
            let _ = ScheduledJobs::new(&state.store)
                .update_watcher_state(
                    &job.id,
                    None,
                    None,
                    None,
                    Some(restart_count),
                    Some("stopped"),
                    None,
                    now_ms(),
                )
                .await;
            return;
        }
        // Always clean up the entire process group before every restart so children spawned by a
        // leader that exited normally can never survive into the next run.
        guard.terminate_tree(&mut child).await;
        let stderr_tail = if let Some((h, cap)) = stderr_task {
            let _ = tokio::time::timeout(Duration::from_millis(300), h).await;
            Arc::try_unwrap(cap)
                .ok()
                .and_then(|m| m.into_inner().ok())
                .map(|c| c.finish().1)
                .unwrap_or_default()
        } else {
            String::new()
        };

        if run_started_instant.elapsed() >= Duration::from_secs(WATCHER_HEALTHY_RESET_SECS) {
            backoff_ms = initial_backoff_ms;
        }
        restart_count += 1;
        let err_msg = match exit_status.and_then(|s| s.code()) {
            Some(code) if !stderr_tail.trim().is_empty() => {
                format!("watcher exited with code {code}: {}", stderr_tail.trim())
            }
            Some(code) => format!("watcher exited with code {code}"),
            None => "watcher exited unexpectedly".to_string(),
        };
        let _ = ScheduledJobs::new(&state.store)
            .update_watcher_state(
                &job.id,
                None,
                None,
                None,
                Some(restart_count),
                Some("restarting"),
                Some(&err_msg),
                now_ms(),
            )
            .await;

        let stopped = tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => false,
            _ = wait_for_stop(&mut stop_rx) => true,
            _ = state.shutdown_requested.notified() => true,
        };
        if stopped {
            let _ = ScheduledJobs::new(&state.store)
                .update_watcher_state(
                    &job.id,
                    None,
                    None,
                    None,
                    Some(restart_count),
                    Some("stopped"),
                    None,
                    now_ms(),
                )
                .await;
            return;
        }
        backoff_ms = (backoff_ms.saturating_mul(2)).min(WATCHER_MAX_BACKOFF_MS);
    }
}
