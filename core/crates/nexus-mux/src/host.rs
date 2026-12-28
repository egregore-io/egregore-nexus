use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use portable_pty::{native_pty_system, CommandBuilder, MasterPty, PtySize};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch, Notify};

use crate::manifest::{remove_manifest, write_manifest, MuxManifest};
use crate::protocol::{
    read_client_frame, write_host_frame, ClientFrame, ClientRole, HostFrame,
};
use crate::transport::{MuxListener, MuxStream};
use crate::vt::{MuxScreen, ScreenCommit};
use crate::{
    detached_pty_size, MuxError, DEFAULT_SCROLLBACK_LINES, MIN_DRIVER_COLS, MIN_DRIVER_ROWS,
    DEFAULT_SNAPSHOT_SCROLLBACK_LINES, PROTOCOL_VERSION,
};

const SUBSCRIBER_QUEUE_CAP: usize = 8192;

/// Per-program behavior when a viewer presses `Ctrl+C` (`0x03`) inside a terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewerCtrlCRule {
    /// Plain shell / non-agent terminal: forward `0x03` unchanged.
    #[default]
    PassThrough,
    /// Agent terminal: never forward raw `0x03` to the child. Clear typed input using
    /// `clear_input_bytes` when text is present; drop `0x03` when empty or pressed again.
    DropOrClearInput,
}

/// Filter viewer input bytes according to the configured `Ctrl+C` (`0x03`) rule.
///
/// Tracks whether the viewer currently has unsent text in the input box so a first `Ctrl+C`
/// clears typed text (when `clear_input_bytes` is configured), while an empty input box or
/// repeated `Ctrl+C` drops `0x03` completely without killing the program or stopping a turn.
pub fn filter_viewer_ctrl_c(
    rule: ViewerCtrlCRule,
    clear_input_bytes: Option<&[u8]>,
    has_typed_text: &mut bool,
    bytes: &[u8],
) -> Vec<u8> {
    if rule == ViewerCtrlCRule::PassThrough {
        return bytes.to_vec();
    }
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            0x03 => {
                if *has_typed_text {
                    if let Some(seq) = clear_input_bytes.filter(|s| !s.is_empty()) {
                        out.extend_from_slice(seq);
                    }
                    *has_typed_text = false;
                }
            }
            b'\r' | b'\n' | 0x1b => {
                *has_typed_text = false;
                out.push(b);
            }
            0x20..=0x7e | 0x80..=0xff => {
                *has_typed_text = true;
                out.push(b);
            }
            _ => {
                out.push(b);
            }
        }
    }
    out
}

/// Launch specification passed to `nexus mux-host --spec <path>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MuxHostConfig {
    pub session_id: String,
    pub nexus_home: PathBuf,
    pub socket_path: String,
    pub token: String,
    pub scope_unit: Option<String>,
    pub cols: u16,
    pub rows: u16,
    pub scrollback_lines: usize,
    pub snapshot_scrollback_lines: usize,
    pub cwd: Option<PathBuf>,
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub env_remove: Vec<String>,
    #[serde(default)]
    pub ctrl_c_rule: ViewerCtrlCRule,
    #[serde(default)]
    pub clear_input_bytes: Option<Vec<u8>>,
}

impl MuxHostConfig {
    pub fn new(
        session_id: impl Into<String>,
        nexus_home: impl Into<PathBuf>,
        socket_path: impl Into<String>,
        token: impl Into<String>,
        program: impl Into<String>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            nexus_home: nexus_home.into(),
            socket_path: socket_path.into(),
            token: token.into(),
            scope_unit: None,
            cols: detached_pty_size().0,
            rows: detached_pty_size().1,
            scrollback_lines: DEFAULT_SCROLLBACK_LINES,
            snapshot_scrollback_lines: DEFAULT_SNAPSHOT_SCROLLBACK_LINES,
            cwd: None,
            program: program.into(),
            args: Vec::new(),
            env: Vec::new(),
            env_remove: Vec::new(),
            ctrl_c_rule: ViewerCtrlCRule::PassThrough,
            clear_input_bytes: None,
        }
    }
}

struct Subscriber {
    role: ClientRole,
    tx: mpsc::Sender<HostFrame>,
    evict_tx: Option<oneshot::Sender<()>>,
}

struct HostInner {
    screen: MuxScreen,
    seq: u64,
    viewer_input_seq: u64,
    viewer_key_seq: u64,
    viewer_has_typed_text: bool,
    subscribers: HashMap<u64, Subscriber>,
    active_driver: Option<u64>,
    child_alive: bool,
    exit_code: Option<i32>,
    manifest: MuxManifest,
}

#[doc(hidden)]
#[derive(Clone, Default)]
pub struct MuxHostTestHooks {
    pub subscriber_queue_cap: Option<usize>,
    pub pause_daemon_writer: Option<watch::Receiver<bool>>,
    pub daemon_queue_full_notify: Option<Arc<Notify>>,
}

struct HostShared {
    config: MuxHostConfig,
    child_pid: Option<u32>,
    inner: Mutex<HostInner>,
    /// Serializes child signaling against reaping so a recycled PID can never be signaled
    /// after `child.wait()` releases it to the OS.
    reap_guard: Mutex<bool>,
    master: Mutex<Box<dyn MasterPty + Send>>,
    writer: Mutex<Box<dyn Write + Send>>,
    /// Serializes all physical PTY writes and host viewer-watermark mutations across viewers
    /// and fenced Daemon requests. Never held across `.await`.
    pty_write_lock: Mutex<()>,
    next_client_id: AtomicU64,
    killing: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    subscriber_queue_cap: usize,
    pause_daemon_writer: Option<watch::Receiver<bool>>,
    daemon_queue_full_notify: Option<Arc<Notify>>,
}

impl HostShared {
    /// Publish only bytes represented in the canonical screen. Sync bodies stay held until
    /// the native VT processor commits them, including its bounded quiet-stream timeout.
    fn flush_expired_output_at(&self, now: Instant) {
        let replies = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(commit) = guard.screen.finish_expired_synchronized_update(now) else {
                return;
            };
            publish_screen_commit_locked(
                &mut guard,
                commit,
                self.daemon_queue_full_notify.as_deref(),
            )
        };
        if !replies.is_empty() {
            let _write_guard = self
                .pty_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for reply in replies {
                let _ = self.write_pty(&reply);
            }
        }
    }

    fn write_pty(&self, bytes: &[u8]) -> Result<(), MuxError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut w = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        w.write_all(bytes)?;
        w.flush()?;
        Ok(())
    }

    fn apply_resize(&self, cols: u16, rows: u16) -> Result<(), MuxError> {
        let cols = cols.clamp(crate::vt::MIN_COLS, crate::vt::MAX_COLS);
        let rows = rows.clamp(crate::vt::MIN_ROWS, crate::vt::MAX_ROWS);
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if guard.screen.size() == (cols, rows) {
                return Ok(());
            }
            {
                let master = self.master.lock().unwrap_or_else(|e| e.into_inner());
                master
                    .resize(PtySize {
                        rows,
                        cols,
                        pixel_width: 0,
                        pixel_height: 0,
                    })
                    .map_err(|e| MuxError::Pty(e.to_string()))?;
            }
            guard.screen.resize(cols, rows);
            guard.manifest.cols = cols;
            guard.manifest.rows = rows;
            let _ = write_manifest(&self.config.nexus_home, &guard.manifest);
            let frame = HostFrame::Resize { cols, rows };
            broadcast_locked(
                &mut guard,
                frame,
                self.daemon_queue_full_notify.as_deref(),
            );
        }
        Ok(())
    }

    fn send_signal(&self, sig: i32) {
        #[cfg(unix)]
        if let Some(pid) = self.child_pid {
            let reaped = self.reap_guard.lock().unwrap_or_else(|e| e.into_inner());
            if *reaped {
                return;
            }
            let pgid = -(pid as libc::pid_t);
            unsafe {
                if libc::kill(pgid, sig) != 0 {
                    libc::kill(pid as libc::pid_t, sig);
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = sig;
        }
    }

    fn initiate_kill(self: &Arc<Self>) {
        if self.killing.swap(true, Ordering::SeqCst) {
            return;
        }
        #[cfg(unix)]
        if let Some(pid) = self.child_pid {
            let shared = self.clone();
            std::thread::spawn(move || {
                {
                    let reaped = shared.reap_guard.lock().unwrap_or_else(|e| e.into_inner());
                    if *reaped {
                        return;
                    }
                    let pgid = -(pid as libc::pid_t);
                    unsafe {
                        if libc::kill(pgid, libc::SIGHUP) != 0 {
                            libc::kill(pid as libc::pid_t, libc::SIGHUP);
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(300));
                {
                    let reaped = shared.reap_guard.lock().unwrap_or_else(|e| e.into_inner());
                    if *reaped {
                        return;
                    }
                    let pgid = -(pid as libc::pid_t);
                    unsafe {
                        if libc::kill(pgid, 0) == 0 {
                            libc::kill(pgid, libc::SIGKILL);
                        }
                        if libc::kill(pid as libc::pid_t, 0) == 0 {
                            libc::kill(pid as libc::pid_t, libc::SIGKILL);
                        }
                    }
                }
            });
        }
        #[cfg(windows)]
        if let Some(pid) = self.child_pid {
            let shared = self.clone();
            std::thread::spawn(move || {
                let reaped = shared.reap_guard.lock().unwrap_or_else(|e| e.into_inner());
                if *reaped {
                    return;
                }
                let _ = std::process::Command::new("taskkill")
                    .args(["/PID", &pid.to_string(), "/T", "/F"])
                    .output();
            });
        }
    }

    fn mark_child_exited(&self, exit_code: Option<i32>) {
        // Close any already-buffered sync update before Exit. The inherited reaper/PTY-reader
        // drain race is separate: this does not certify that all final child bytes were read.
        self.flush_expired_output_at(Instant::now() + Duration::from_secs(1));
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !guard.child_alive {
                return;
            }
            guard.child_alive = false;
            guard.exit_code = exit_code;
            broadcast_locked(
                &mut guard,
                HostFrame::Exit { exit_code },
                self.daemon_queue_full_notify.as_deref(),
            );
        }
        let _ = self.shutdown_tx.send(true);
    }
}

fn evict_subscribers_locked(inner: &mut HostInner, dropped: Vec<u64>) {
    for id in dropped {
        if let Some(mut sub) = inner.subscribers.remove(&id) {
            if let Some(tx) = sub.evict_tx.take() {
                let _ = tx.send(());
            }
        }
        if inner.active_driver == Some(id) {
            inner.active_driver = None;
        }
    }
}

fn publish_screen_commit_locked(
    inner: &mut HostInner,
    commit: ScreenCommit,
    full_notify: Option<&Notify>,
) -> Vec<Vec<u8>> {
    if !commit.bytes.is_empty() {
        inner.seq = inner.seq.saturating_add(1);
        let seq = inner.seq;
        broadcast_locked(
            inner,
            HostFrame::Output {
                seq,
                bytes: commit.bytes,
            },
            full_notify,
        );
    }
    commit.replies
}

fn broadcast_locked(
    inner: &mut HostInner,
    frame: HostFrame,
    daemon_queue_full_notify: Option<&Notify>,
) {
    let mut dropped = Vec::new();
    for (&id, sub) in &inner.subscribers {
        match sub.tx.try_send(frame.clone()) {
            Ok(()) => {
                if sub.role == ClientRole::Daemon && sub.tx.capacity() == 0 {
                    if let Some(notify) = daemon_queue_full_notify {
                        notify.notify_waiters();
                    }
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => dropped.push(id),
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Fail closed on queue saturation for EVERY role (including Daemon): evict the
                // lagged subscriber immediately so its socket closes cleanly and the client
                // reconnects for a fresh atomic Snapshot rather than silently consuming gaps.
                tracing::warn!(
                    client_id = id,
                    role = ?sub.role,
                    "mux subscriber queue full; disconnecting lagged client for resnapshot"
                );
                dropped.push(id);
            }
        }
    }
    evict_subscribers_locked(inner, dropped);
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// CLI entrypoint for `nexus mux-host --spec <path>`.
///
/// Immediately reads and deletes the `0600` ephemeral launch spec file so tokens and
/// environment variables never appear on `/proc/<pid>/cmdline`.
pub async fn run_mux_host_from_args(args: &[String]) -> Result<(), MuxError> {
    let mut spec_path: Option<PathBuf> = None;
    let mut i = 0;
    while i < args.len() {
        if args[i] == "-h" || args[i] == "--help" {
            println!("Usage: nexus mux-host --spec <path>");
            println!("Internal per-agent PTY multiplexer host process.");
            return Ok(());
        } else if args[i] == "--spec" && i + 1 < args.len() {
            spec_path = Some(PathBuf::from(&args[i + 1]));
            i += 2;
        } else if let Some(rest) = args[i].strip_prefix("--spec=") {
            spec_path = Some(PathBuf::from(rest));
            i += 1;
        } else {
            return Err(MuxError::Protocol(format!(
                "unknown mux-host argument: {}",
                args[i]
            )));
        }
    }
    let spec_path =
        spec_path.ok_or_else(|| MuxError::Protocol("mux-host requires --spec <path>".into()))?;
    let raw = std::fs::read(&spec_path)?;
    let _ = std::fs::remove_file(&spec_path);
    let config: MuxHostConfig = serde_json::from_slice(&raw)
        .map_err(|e| MuxError::InvalidManifest(format!("invalid mux-host spec: {e}")))?;
    run_mux_host(config).await
}

/// Run a live `nexus mux-host` server until its child exits (or is killed).
pub async fn run_mux_host(config: MuxHostConfig) -> Result<(), MuxError> {
    run_mux_host_inner(
        config,
        |f| {
            std::thread::Builder::new()
                .name("mux-child-reaper".into())
                .spawn(f)
        },
        |_| {},
        MuxHostTestHooks::default(),
    )
    .await
}

#[doc(hidden)]
pub async fn run_mux_host_with_hooks_for_test(
    config: MuxHostConfig,
    hooks: MuxHostTestHooks,
) -> Result<(), MuxError> {
    run_mux_host_inner(
        config,
        |f| {
            std::thread::Builder::new()
                .name("mux-child-reaper".into())
                .spawn(f)
        },
        |_| {},
        hooks,
    )
    .await
}

#[doc(hidden)]
pub async fn run_mux_host_with_reaper_spawner_for_test<F, P>(
    config: MuxHostConfig,
    spawn_reaper: F,
    on_child_pid: P,
) -> Result<(), MuxError>
where
    F: FnOnce(Box<dyn FnOnce() + Send + 'static>) -> std::io::Result<std::thread::JoinHandle<()>>,
    P: FnOnce(Option<u32>),
{
    run_mux_host_inner(config, spawn_reaper, on_child_pid, MuxHostTestHooks::default()).await
}

#[doc(hidden)]
pub fn reap_with_pinned_handle<H>(
    wait_fn: impl FnOnce(&mut H) -> Option<i32>,
    reap_guard: &Mutex<bool>,
    mut handle: H,
) -> Option<i32> {
    let code = wait_fn(&mut handle);
    {
        let mut reaped = reap_guard.lock().unwrap_or_else(|e| e.into_inner());
        *reaped = true;
    }
    drop(handle);
    code
}

fn reap_child_loop(
    shared_reaper: &Arc<HostShared>,
    child: Box<dyn portable_pty::Child + Send + Sync>,
    reader_done: Arc<(Mutex<bool>, std::sync::Condvar)>,
) {
    #[cfg(unix)]
    let code = {
        let mut child = child;
        if let Some(pid) = shared_reaper.child_pid {
            loop {
                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                let rc = unsafe {
                    libc::waitid(
                        libc::P_PID,
                        pid as libc::id_t,
                        &mut info,
                        libc::WEXITED | libc::WNOWAIT,
                    )
                };
                if rc == 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
        }
        let mut reaped = shared_reaper
            .reap_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *reaped = true;
        match child.wait() {
            Ok(status) => Some(status.exit_code() as i32),
            Err(_) => None,
        }
    };
    #[cfg(not(unix))]
    let code = reap_with_pinned_handle(
        |child| match child.wait() {
            Ok(status) => Some(status.exit_code() as i32),
            Err(_) => None,
        },
        &shared_reaper.reap_guard,
        child,
    );
    // Allow the PTY reader thread to finish draining final child output before emitting Exit.
    let (done_lock, done_cv) = &*reader_done;
    let mut done = done_lock.lock().unwrap_or_else(|e| e.into_inner());
    let drain_deadline = Instant::now() + Duration::from_millis(150);
    while !*done {
        let Some(remaining) = drain_deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let (guard, timeout) = done_cv
            .wait_timeout(done, remaining)
            .unwrap_or_else(|e| e.into_inner());
        done = guard;
        if timeout.timed_out() {
            break;
        }
    }
    drop(done);
    shared_reaper.mark_child_exited(code);
}

async fn run_mux_host_inner<F, P>(
    config: MuxHostConfig,
    spawn_reaper: F,
    on_child_pid: P,
    hooks: MuxHostTestHooks,
) -> Result<(), MuxError>
where
    F: FnOnce(Box<dyn FnOnce() + Send + 'static>) -> std::io::Result<std::thread::JoinHandle<()>>,
    P: FnOnce(Option<u32>),
{
    #[cfg(unix)]
    unsafe {
        // Ignore SIGHUP so daemon shutdown/restart never kills the live PTY host.
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
    }

    let cols = config.cols.clamp(crate::vt::MIN_COLS, crate::vt::MAX_COLS);
    let rows = config.rows.clamp(crate::vt::MIN_ROWS, crate::vt::MAX_ROWS);

    // Bind IPC listener BEFORE spawning the child process so a bind collision or
    // permission error never leaks an orphaned harness child.
    let mut listener = MuxListener::bind(&config.socket_path)?;

    let pty_system = native_pty_system();
    let pair = pty_system
        .openpty(PtySize {
            rows,
            cols,
            pixel_width: 0,
            pixel_height: 0,
        })
        .map_err(|e| MuxError::Pty(e.to_string()))?;

    let mut cmd = CommandBuilder::new(&config.program);
    cmd.args(&config.args);
    if let Some(cwd) = &config.cwd {
        cmd.cwd(cwd);
    }
    for key in &config.env_remove {
        cmd.env_remove(key);
    }
    for (k, v) in &config.env {
        cmd.env(k, v);
    }

    let child = pair
        .slave
        .spawn_command(cmd)
        .map_err(|e| MuxError::Spawn(e.to_string()))?;
    // Drop slave immediately in host process so EOF propagates cleanly on child exit.
    drop(pair.slave);

    // Kill and reap the child if any fallible setup step below (reader/writer/thread/manifest)
    // fails before ownership is handed to the reaper thread.
    struct SetupChildGuard(Option<Box<dyn portable_pty::Child + Send + Sync>>);
    impl Drop for SetupChildGuard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
    let mut child_guard = SetupChildGuard(Some(child));

    let child_pid = child_guard.0.as_ref().and_then(|c| c.process_id());
    on_child_pid(child_pid);
    let mut reader = pair
        .master
        .try_clone_reader()
        .map_err(|e| MuxError::Pty(e.to_string()))?;
    let writer = pair
        .master
        .take_writer()
        .map_err(|e| MuxError::Pty(e.to_string()))?;

    let host_exe = std::env::current_exe()
        .ok()
        .map(|p| std::fs::canonicalize(&p).unwrap_or(p))
        .map(|p| p.to_string_lossy().into_owned());
    let manifest = MuxManifest {
        session_id: config.session_id.clone(),
        pid: std::process::id(),
        child_pid,
        scope_unit: config.scope_unit.clone(),
        socket_path: config.socket_path.clone(),
        token: config.token.clone(),
        protocol_version: PROTOCOL_VERSION,
        cols,
        rows,
        created_at_ms: now_ms(),
        host_exe,
        host_version: Some(env!("CARGO_PKG_VERSION").to_string()),
    };

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let shared = Arc::new(HostShared {
        config: config.clone(),
        child_pid,
        inner: Mutex::new(HostInner {
            screen: MuxScreen::new(cols, rows, config.scrollback_lines),
            seq: 0,
            viewer_input_seq: 0,
            viewer_key_seq: 0,
            viewer_has_typed_text: false,
            subscribers: HashMap::new(),
            active_driver: None,
            child_alive: true,
            exit_code: None,
            manifest: manifest.clone(),
        }),
        reap_guard: Mutex::new(false),
        master: Mutex::new(pair.master),
        writer: Mutex::new(writer),
        pty_write_lock: Mutex::new(()),
        next_client_id: AtomicU64::new(1),
        killing: AtomicBool::new(false),
        shutdown_tx,
        subscriber_queue_cap: hooks
            .subscriber_queue_cap
            .unwrap_or(SUBSCRIBER_QUEUE_CAP)
            .max(1),
        pause_daemon_writer: hooks.pause_daemon_writer,
        daemon_queue_full_notify: hooks.daemon_queue_full_notify,
    });

    // Dedicated blocking PTY output reader thread.
    let reader_done = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let reader_done_tx = reader_done.clone();
    let shared_reader = shared.clone();
    std::thread::Builder::new()
        .name("mux-pty-reader".into())
        .spawn(move || {
            let mut buf = [0u8; 8192];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let chunk = buf[..n].to_vec();
                        let pty_replies = {
                            let mut guard = shared_reader
                                .inner
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            let commit = guard.screen.feed_committed(&chunk);
                            publish_screen_commit_locked(
                                &mut guard,
                                commit,
                                shared_reader.daemon_queue_full_notify.as_deref(),
                            )
                        };
                        if !pty_replies.is_empty() {
                            let _write_guard = shared_reader
                                .pty_write_lock
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            for reply in pty_replies {
                                let _ = shared_reader.write_pty(&reply);
                            }
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            // PTY EOF/error ends output streaming only; child process exit authority belongs
            // strictly to `mux-child-reaper` (`child.wait()`).
            let (done_lock, done_cv) = &*reader_done_tx;
            *done_lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            done_cv.notify_all();
        })
        .map_err(|e| MuxError::Spawn(format!("spawn mux-pty-reader: {e}")))?;

    // Dedicated blocking child reaper thread: retain `SetupChildGuard` across `spawn_reaper`
    // so a thread-spawn failure kills and reaps the child rather than leaking an orphan.
    let shared_reaper = shared.clone();
    spawn_reaper(Box::new(move || {
        let child = child_guard
            .0
            .take()
            .expect("child still owned by setup guard");
        reap_child_loop(&shared_reaper, child, reader_done);
    }))
    .map_err(|e| MuxError::Spawn(format!("spawn mux-child-reaper: {e}")))?;

    // Publish the discovery manifest only after both reader and reaper threads have spawned.
    if let Err(err) = write_manifest(&config.nexus_home, &manifest) {
        shared.initiate_kill();
        return Err(err);
    }

    let mut sync_poll = tokio::time::interval(Duration::from_millis(25));
    sync_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = sync_poll.tick() => shared.flush_expired_output_at(Instant::now()),
            accept_res = listener.accept() => {
                match accept_res {
                    Ok(stream) => {
                        let shared_client = shared.clone();
                        tokio::spawn(async move {
                            let _ = handle_client(shared_client, stream).await;
                        });
                    }
                    Err(err) => {
                        tracing::warn!(%err, "mux-host accept failed");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    // If the child exited before the spawning client could connect and observe its final
    // screen/exit state, keep accepting briefly so initial attach succeeds instead of timing out.
    if shared.next_client_id.load(Ordering::Relaxed) == 1 {
        let initial_attach_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(initial_attach_deadline) => break,
                accept_res = listener.accept() => {
                    if let Ok(stream) = accept_res {
                        let shared_client = shared.clone();
                        tokio::spawn(async move {
                            let _ = handle_client(shared_client, stream).await;
                        });
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        break;
                    }
                }
            }
        }
    }

    // Withdraw discovery and listener immediately so new attach/adoption probes do not see a
    // dying host, while keeping connected client tasks alive briefly to flush the final Exit frame.
    let _ = remove_manifest(&config.nexus_home, &config.session_id);
    drop(listener);
    tokio::time::sleep(Duration::from_millis(60)).await;
    Ok(())
}

async fn wait_pause_changed(pause: &mut Option<watch::Receiver<bool>>) {
    match pause.as_mut() {
        Some(rx) => {
            let _ = rx.changed().await;
        }
        None => std::future::pending().await,
    }
}

async fn handle_client(shared: Arc<HostShared>, stream: MuxStream) -> Result<(), MuxError> {
    let (mut reader, mut writer) = tokio::io::split(stream);

    // 1. Authenticate and validate wire protocol version before registering subscriber or Snapshot.
    let role = match read_client_frame(&mut reader).await? {
        ClientFrame::Auth {
            token,
            role,
            protocol_version,
        } => {
            if !constant_time_eq(&token, &shared.config.token) {
                let _ =
                    write_host_frame(&mut writer, &HostFrame::Error("unauthorized".into())).await;
                return Err(MuxError::Unauthorized("invalid mux token".into()));
            }
            if protocol_version != PROTOCOL_VERSION {
                let _ = write_host_frame(
                    &mut writer,
                    &HostFrame::Error(format!(
                        "unsupported protocol version {protocol_version}; host requires {PROTOCOL_VERSION}"
                    )),
                )
                .await;
                return Err(MuxError::UnsupportedProtocolVersion {
                    expected: PROTOCOL_VERSION,
                    actual: protocol_version,
                });
            }
            role
        }
        _ => {
            let _ = write_host_frame(&mut writer, &HostFrame::Error("unauthorized".into())).await;
            return Err(MuxError::Unauthorized("invalid mux token".into()));
        }
    };

    let mut pause_daemon_writer = if role == ClientRole::Daemon {
        shared.pause_daemon_writer.clone()
    } else {
        None
    };
    if let Some(ref mut pause_rx) = pause_daemon_writer {
        let mut shutdown_rx = shared.shutdown_tx.subscribe();
        while *pause_rx.borrow_and_update() {
            if *shutdown_rx.borrow() {
                return Ok(());
            }
            tokio::select! {
                res = pause_rx.changed() => {
                    if res.is_err() {
                        return Ok(());
                    }
                }
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
            }
        }
    }

    // 2. Atomically register subscriber + capture sequence-stamped Snapshot under one lock.
    let client_id = shared.next_client_id.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel::<HostFrame>(shared.subscriber_queue_cap);
    let (evict_tx, mut evict_rx) = oneshot::channel::<()>();

    let seed = {
        let mut guard = shared.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.screen.at_snapshot_boundary() {
            None
        } else {
            guard.subscribers.insert(
                client_id,
                Subscriber {
                    role,
                    tx,
                    evict_tx: Some(evict_tx),
                },
            );
            if role == ClientRole::Driver {
                guard.active_driver = Some(client_id);
            }
            let (cols, rows) = guard.screen.size();
            let seq = guard.seq;
            let viewer_input_seq = guard.viewer_input_seq;
            let viewer_key_seq = guard.viewer_key_seq;
            let bytes = guard
                .screen
                .serialize_snapshot(shared.config.snapshot_scrollback_lines);
            let hello = HostFrame::Hello {
                session_id: shared.config.session_id.clone(),
                protocol_version: PROTOCOL_VERSION,
                cols,
                rows,
                child_pid: shared.child_pid,
                child_alive: guard.child_alive,
            };
            let snapshot = HostFrame::Snapshot {
                seq,
                viewer_input_seq,
                viewer_key_seq,
                cols,
                rows,
                bytes,
            };
            Some((hello, snapshot, seq, viewer_input_seq))
        }
    };

    let Some((hello, snapshot_frame, snapshot_seq, snapshot_viewer_input_seq)) = seed else {
        // A new parser cannot continue a synchronized/CSI/UTF-8 prefix it never received.
        // Refuse this one attachment rather than seeding a mixed-generation screen.
        let _ = write_host_frame(
            &mut writer,
            &HostFrame::Error("terminal repaint pending".into()),
        )
        .await;
        return Err(MuxError::Protocol("terminal repaint pending".into()));
    };

    if write_host_frame(&mut writer, &hello).await.is_err()
        || write_host_frame(&mut writer, &snapshot_frame).await.is_err()
    {
        unregister_client(&shared, client_id);
        return Ok(());
    }

    // 3. Concurrent write-to-client + read-from-client loops.
    let mut writer_task = tokio::spawn(async move {
        loop {
            if let Some(ref mut pause_rx) = pause_daemon_writer {
                while *pause_rx.borrow_and_update() {
                    tokio::select! {
                        biased;
                        _ = &mut evict_rx => return,
                        res = pause_rx.changed() => {
                            if res.is_err() {
                                return;
                            }
                        }
                    }
                }
            }
            let frame = tokio::select! {
                biased;
                _ = &mut evict_rx => break,
                _ = wait_pause_changed(&mut pause_daemon_writer), if pause_daemon_writer.is_some() => continue,
                maybe_frame = rx.recv() => match maybe_frame {
                    Some(frame) => frame,
                    None => break,
                }
            };
            if let HostFrame::Output { seq, .. } = &frame {
                if *seq <= snapshot_seq {
                    continue;
                }
            }
            if let HostFrame::ViewerInput { seq, .. } = &frame {
                if *seq <= snapshot_viewer_input_seq {
                    continue;
                }
            }
            tokio::select! {
                biased;
                _ = &mut evict_rx => break,
                res = write_host_frame(&mut writer, &frame) => {
                    if res.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let shared_in = shared.clone();
    let mut reader_task = tokio::spawn(async move {
        loop {
            match read_client_frame(&mut reader).await {
                Ok(ClientFrame::Input(bytes)) => {
                    // Serialize viewer watermark updates + ViewerInput broadcast + PTY writes
                    // under `pty_write_lock` (never held across `.await`), so fenced Daemon
                    // writes are strictly ordered either before or after each viewer write.
                    let _write_guard = shared_in
                        .pty_write_lock
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if role == ClientRole::Driver || (role != ClientRole::Daemon && !bytes.is_empty()) {
                        let mut guard =
                            shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                        if role == ClientRole::Driver {
                            guard.active_driver = Some(client_id);
                        }
                        if role != ClientRole::Daemon && !bytes.is_empty() {
                            let key_bearing = crate::protocol::bytes_contain_key_input(&bytes);
                            guard.viewer_input_seq = guard.viewer_input_seq.saturating_add(1);
                            if key_bearing {
                                guard.viewer_key_seq = guard.viewer_key_seq.saturating_add(1);
                            }
                            let frame = HostFrame::ViewerInput {
                                seq: guard.viewer_input_seq,
                                key_seq: guard.viewer_key_seq,
                                key_bearing,
                            };
                            let mut dropped = Vec::new();
                            for (&id, sub) in &guard.subscribers {
                                if sub.role == ClientRole::Daemon {
                                    match sub.tx.try_send(frame.clone()) {
                                        Ok(()) => {
                                            if sub.tx.capacity() == 0 {
                                                if let Some(notify) =
                                                    shared_in.daemon_queue_full_notify.as_deref()
                                                {
                                                    notify.notify_waiters();
                                                }
                                            }
                                        }
                                        Err(mpsc::error::TrySendError::Closed(_)) => {
                                            dropped.push(id);
                                        }
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            tracing::warn!(
                                                client_id = id,
                                                role = ?sub.role,
                                                "mux daemon subscriber queue full on ViewerInput; disconnecting lagged daemon for resnapshot"
                                            );
                                            dropped.push(id);
                                        }
                                    }
                                }
                            }
                            evict_subscribers_locked(&mut guard, dropped);
                        }
                    }
                    let bytes_to_write = if role != ClientRole::Daemon && !bytes.is_empty() {
                        let mut guard =
                            shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                        filter_viewer_ctrl_c(
                            shared_in.config.ctrl_c_rule,
                            shared_in.config.clear_input_bytes.as_deref(),
                            &mut guard.viewer_has_typed_text,
                            &bytes,
                        )
                    } else {
                        bytes
                    };
                    if !bytes_to_write.is_empty() {
                        let _ = shared_in.write_pty(&bytes_to_write);
                    }
                }
                Ok(ClientFrame::FencedInput {
                    request_id,
                    expected_viewer_seq,
                    data,
                }) => {
                    let (applied, current_seq, current_key_seq) = {
                        let _write_guard = shared_in
                            .pty_write_lock
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        let (current_seq, current_key_seq) = {
                            let guard = shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                            (guard.viewer_input_seq, guard.viewer_key_seq)
                        };
                        let applied =
                            if role == ClientRole::Daemon && current_seq == expected_viewer_seq {
                                shared_in.write_pty(&data).is_ok()
                            } else {
                                false
                            };
                        (applied, current_seq, current_key_seq)
                    };
                    let reply = HostFrame::FencedInputResult {
                        request_id,
                        applied,
                        viewer_input_seq: current_seq,
                        viewer_key_seq: current_key_seq,
                    };
                    let mut guard = shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(sub) = guard.subscribers.get(&client_id) {
                        if sub.tx.try_send(reply).is_err() {
                            evict_subscribers_locked(&mut guard, vec![client_id]);
                            break;
                        }
                    } else {
                        break;
                    }
                }
                Ok(ClientFrame::Resize { cols, rows }) => {
                    let allowed = match role {
                        ClientRole::Daemon => true,
                        ClientRole::Observer => false,
                        ClientRole::Driver => {
                            let mut guard =
                                shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                            if guard.active_driver.is_none() {
                                guard.active_driver = Some(client_id);
                            }
                            guard.active_driver == Some(client_id)
                        }
                    };
                    if allowed {
                        let (cols, rows) = if role == ClientRole::Driver {
                            (cols.max(MIN_DRIVER_COLS), rows.max(MIN_DRIVER_ROWS))
                        } else {
                            (cols, rows)
                        };
                        let _ = shared_in.apply_resize(cols, rows);
                    }
                }
                Ok(ClientFrame::QueryScreen) => {
                    let mut guard = shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                    let state = guard
                        .screen
                        .screen_state(guard.child_alive, shared_in.child_pid);
                    if let Some(sub) = guard.subscribers.get(&client_id) {
                        if sub.tx.try_send(HostFrame::ScreenState(state)).is_err() {
                            guard.subscribers.remove(&client_id);
                            if guard.active_driver == Some(client_id) {
                                guard.active_driver = None;
                            }
                            break;
                        }
                    }
                }
                Ok(ClientFrame::Signal(sig)) => {
                    if matches!(role, ClientRole::Daemon | ClientRole::Driver) {
                        shared_in.send_signal(sig);
                    }
                }
                Ok(ClientFrame::Kill) => {
                    if role == ClientRole::Daemon {
                        shared_in.initiate_kill();
                    }
                }
                Ok(ClientFrame::Ping) => {
                    let mut guard = shared_in.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(sub) = guard.subscribers.get(&client_id) {
                        if sub.tx.try_send(HostFrame::Pong).is_err() {
                            guard.subscribers.remove(&client_id);
                            if guard.active_driver == Some(client_id) {
                                guard.active_driver = None;
                            }
                            break;
                        }
                    }
                }
                Ok(ClientFrame::Auth { .. }) => {}
                Err(_) => break,
            }
        }
    });

    tokio::select! {
        _ = &mut writer_task => {
            reader_task.abort();
            let _ = reader_task.await;
        }
        _ = &mut reader_task => {
            writer_task.abort();
            let _ = writer_task.await;
        }
    }

    unregister_client(&shared, client_id);
    Ok(())
}

fn unregister_client(shared: &HostShared, client_id: u64) {
    let restore_detached = {
        let mut guard = shared.inner.lock().unwrap_or_else(|e| e.into_inner());
        let removed = guard.subscribers.remove(&client_id);
        if guard.active_driver == Some(client_id) {
            guard.active_driver = None;
        }
        let was_driver = removed
            .as_ref()
            .is_some_and(|sub| sub.role == ClientRole::Driver);
        let any_driver_left = guard
            .subscribers
            .values()
            .any(|sub| sub.role == ClientRole::Driver);
        was_driver && !any_driver_left && guard.child_alive
    };
    if restore_detached {
        let (cols, rows) = detached_pty_size();
        let _ = shared.apply_resize(cols, rows);
    }
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
