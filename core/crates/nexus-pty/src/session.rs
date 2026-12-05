use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(unix)]
use std::sync::MutexGuard;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[cfg(any(not(unix), test))]
use portable_pty::ChildKiller;
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize};
use tokio::sync::{broadcast, mpsc};

const LOSSLESS_CHANNEL_CAPACITY: usize = 4096;

#[derive(Debug, thiserror::Error)]
pub enum PtyError {
    #[error("pty spawn failed: {0}")]
    Spawn(String),
    #[error("mux host already running: {0}")]
    HostAlreadyRunning(String),
    #[error("pty io error: {0}")]
    Io(String),
    #[error("pty closed")]
    Closed,
    #[error("human input interrupted automated write (expected mux_viewer_seq={expected}, current={actual})")]
    HumanInputInterrupted { expected: u64, actual: u64 },
    #[error("fenced automated write rejected: {0}")]
    FencedWriteRejected(String),
}

#[cfg(unix)]
const SIGHUP_GRACE: Duration = Duration::from_millis(200);
const KILL_REAP_GRACE: Duration = Duration::from_millis(200);
#[cfg(unix)]
const FALLBACK_REAP_POLL_INTERVAL: Duration = Duration::from_millis(10);

#[cfg(unix)]
enum WaitidOutcome {
    /// The child has terminated and remains waitable (`WNOWAIT`) until `try_wait()` reaps it.
    Waitable,
    /// `ECHILD`: the child was already reaped (for example by `try_reap()`).
    NoChild,
    /// `waitid` is unavailable or disallowed in this environment; fall back to `try_reap` polling.
    Unsupported,
}

#[cfg(unix)]
fn wait_until_waitable_unix(pid: u32) -> WaitidOutcome {
    loop {
        // SAFETY: `siginfo_t` is a C POD struct zero-initialized before passing to `waitid`.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: `waitid(P_PID, pid, &mut info, WEXITED | WNOWAIT)` blocks strictly on this
        // direct child `pid` without reaping it (`WNOWAIT`), keeping the PID reserved until
        // `ReapingChild::try_reap` locks `self.child` and collects its status.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            return WaitidOutcome::Waitable;
        }
        match std::io::Error::last_os_error().raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::ECHILD) => return WaitidOutcome::NoChild,
            _ => return WaitidOutcome::Unsupported,
        }
    }
}

#[cfg(unix)]
fn is_already_gone_io_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::NotFound
        || err.kind() == std::io::ErrorKind::InvalidInput
        || err.raw_os_error() == Some(libc::ESRCH)
}

#[cfg(unix)]
fn force_kill_unix(child: &(dyn Child + Send + Sync)) -> std::io::Result<()> {
    if let Some(pid) = child.process_id() {
        // SAFETY: Called while `ReapingChild.child` is locked and `Some(_)`, so `pid` has not
        // yet been reaped and cannot have been recycled by the kernel.
        let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Owns the spawned `portable_pty::Child` and drives autonomous direct-child reaping independently
/// of PTY reader EOF, status polling, or `PtySession::drop`.
#[cfg(unix)]
struct ReapingChild {
    /// Holds the live `portable_pty::Child` until reaped. NEVER locked across a blocking wait or
    /// sleep so `kill()` and `child_alive()` never block behind child wait, and signaling while
    /// locked can never race PID reuse.
    child: Mutex<Option<Box<dyn Child + Send + Sync>>>,
    exited: AtomicBool,
    reaper_active: AtomicBool,
    exit_cvar: Condvar,
}

#[cfg(unix)]
impl ReapingChild {
    fn spawn(child: Box<dyn Child + Send + Sync>) -> Arc<Self> {
        let pid = child.process_id();
        let reaping = Arc::new(Self {
            child: Mutex::new(Some(child)),
            exited: AtomicBool::new(false),
            reaper_active: AtomicBool::new(true),
            exit_cvar: Condvar::new(),
        });

        let reaper_ref = Arc::clone(&reaping);
        if std::thread::Builder::new()
            .name("pty-reaper".into())
            .spawn(move || {
                reaper_ref.run_reaper_loop(pid);
            })
            .is_err()
        {
            reaping.reaper_active.store(false, Ordering::Release);
        }

        reaping
    }

    fn run_reaper_loop(&self, pid: Option<u32>) {
        if let Some(pid) = pid {
            loop {
                if self.exited.load(Ordering::Acquire) {
                    return;
                }
                match wait_until_waitable_unix(pid) {
                    WaitidOutcome::Waitable => {
                        if self.try_reap() {
                            return;
                        }
                        std::thread::sleep(FALLBACK_REAP_POLL_INTERVAL);
                    }
                    WaitidOutcome::NoChild => {
                        if self.try_reap() {
                            return;
                        }
                        break;
                    }
                    WaitidOutcome::Unsupported => break,
                }
            }
        }

        while !self.try_reap() {
            std::thread::sleep(FALLBACK_REAP_POLL_INTERVAL);
        }
    }

    fn finish_reap_locked(&self, guard: &mut Option<Box<dyn Child + Send + Sync>>) {
        let _ = guard.take();
        self.exited.store(true, Ordering::Release);
        self.exit_cvar.notify_all();
    }

    /// Non-blocking reap check. Returns `true` if the child is already reaped (or was reaped now,
    /// or its lock/handle is unusable), and `false` if the child is still running.
    fn try_reap(&self) -> bool {
        if self.exited.load(Ordering::Acquire) {
            return true;
        }
        let Ok(mut guard) = self.child.lock() else {
            self.exited.store(true, Ordering::Release);
            self.exit_cvar.notify_all();
            return true;
        };
        let Some(child) = guard.as_mut() else {
            self.exited.store(true, Ordering::Release);
            self.exit_cvar.notify_all();
            return true;
        };
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => {
                self.finish_reap_locked(&mut guard);
                true
            }
            Ok(None) => false,
        }
    }

    fn is_alive(&self) -> bool {
        !self.try_reap()
    }

    fn wait_for_reap_locked<'a>(
        &'a self,
        guard: MutexGuard<'a, Option<Box<dyn Child + Send + Sync>>>,
        timeout: Duration,
    ) -> MutexGuard<'a, Option<Box<dyn Child + Send + Sync>>> {
        if self.reaper_active.load(Ordering::Acquire) {
            let (guard, _) = self
                .exit_cvar
                .wait_timeout_while(guard, timeout, |slot| slot.is_some())
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            return guard;
        }

        drop(guard);
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.try_reap() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        self.child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn kill_and_reap(&self) -> Result<(), PtyError> {
        if self.exited.load(Ordering::Acquire) {
            return Ok(());
        }

        let mut guard = self.child.lock().map_err(|_| PtyError::Closed)?;
        let initial_res = {
            let Some(child) = guard.as_mut() else {
                self.exited.store(true, Ordering::Release);
                return Ok(());
            };
            if matches!(child.try_wait(), Ok(Some(_)) | Err(_)) {
                self.finish_reap_locked(&mut guard);
                return Ok(());
            }
            // Send initial SIGHUP while holding `self.child` (never across sleeps) so PID reuse
            // is impossible, then release the lock via `Condvar` while waiting for the reaper.
            let mut killer = child.clone_killer();
            match killer.kill() {
                Ok(()) => Ok(()),
                Err(err) if is_already_gone_io_error(&err) => Ok(()),
                Err(err) => Err(PtyError::Io(err.to_string())),
            }
        };

        guard = self.wait_for_reap_locked(guard, SIGHUP_GRACE);
        if guard.is_none() {
            return initial_res;
        }
        if let Some(child) = guard.as_mut() {
            if matches!(child.try_wait(), Ok(Some(_)) | Err(_)) {
                self.finish_reap_locked(&mut guard);
                return initial_res;
            }
        }

        // Child survived SIGHUP (e.g. `trap '' HUP`) and is still un-reaped; escalate to SIGKILL.
        let kill_res = match guard.as_ref() {
            Some(child) => match force_kill_unix(child.as_ref()) {
                Ok(()) => Ok(()),
                Err(err) if is_already_gone_io_error(&err) => Ok(()),
                Err(err) => Err(PtyError::Io(err.to_string())),
            },
            None => return initial_res,
        };

        guard = self.wait_for_reap_locked(guard, KILL_REAP_GRACE);
        if let Some(child) = guard.as_mut() {
            if matches!(child.try_wait(), Ok(Some(_)) | Err(_)) {
                self.finish_reap_locked(&mut guard);
            }
        }

        kill_res.and(initial_res)
    }
}

#[cfg(unix)]
impl Drop for ReapingChild {
    fn drop(&mut self) {
        let child = match self.child.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        let Some(mut child) = child else {
            return;
        };
        if matches!(child.try_wait(), Ok(None)) {
            // Fallback only if the spawn-time reaper thread could not be created.
            let _ = std::thread::Builder::new()
                .name("pty-reaper".into())
                .spawn(move || {
                    let _ = child.wait();
                });
        }
    }
}

#[cfg(not(unix))]
type ReapingChild = NonUnixReapingChild;

// Compile the portable branch in unit tests on Unix too, so resource-failure handling
// can be exercised without exhausting OS threads or requiring a Windows host.
#[cfg(any(not(unix), test))]
struct NonUnixReapingChild {
    killer: Mutex<Option<Box<dyn ChildKiller + Send + Sync>>>,
    exited: AtomicBool,
    exit_cvar: Condvar,
}

#[cfg(any(not(unix), test))]
impl NonUnixReapingChild {
    fn spawn(child: Box<dyn Child + Send + Sync>) -> Result<Arc<Self>, PtyError> {
        Self::spawn_with(child, |job| {
            std::thread::Builder::new()
                .name("pty-reaper".into())
                .spawn(job)
                .map(|_| ())
        })
    }

    fn spawn_with(
        mut child: Box<dyn Child + Send + Sync>,
        start: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<()>,
    ) -> Result<Arc<Self>, PtyError> {
        let killer = child.clone_killer();
        let reaping = Arc::new(Self {
            killer: Mutex::new(Some(killer)),
            exited: AtomicBool::new(false),
            exit_cvar: Condvar::new(),
        });

        let reaper_ref = Arc::clone(&reaping);
        if let Err(error) = start(Box::new(move || {
            let _ = child.wait();
            reaper_ref.mark_exited();
        })) {
            // The failed starter drops its closure and child handle. Use the retained
            // killer for best-effort cleanup, but never block this thread in child.wait()
            // or publish a session whose exit can no longer be observed.
            let cleanup = {
                let mut guard = reaping
                    .killer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                match guard.as_mut() {
                    Some(killer) => killer.kill(),
                    None => Ok(()),
                }
            };
            reaping.mark_exited();
            let detail = cleanup
                .err()
                .map(|error| format!("; child cleanup failed: {error}"))
                .unwrap_or_default();
            return Err(PtyError::Spawn(format!(
                "PTY reaper thread could not start: {error}{detail}"
            )));
        }

        Ok(reaping)
    }

    fn mark_exited(&self) {
        let mut guard = self
            .killer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = guard.take();
        self.exited.store(true, Ordering::Release);
        self.exit_cvar.notify_all();
    }

    fn is_alive(&self) -> bool {
        !self.exited.load(Ordering::Acquire)
    }

    fn kill_and_reap(&self) -> Result<(), PtyError> {
        if self.exited.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut guard = self.killer.lock().map_err(|_| PtyError::Closed)?;
        let kill_res = match guard.as_mut() {
            Some(killer) => killer.kill().map_err(|e| PtyError::Io(e.to_string())),
            None => return Ok(()),
        };
        let (guard, _) = self
            .exit_cvar
            .wait_timeout_while(guard, KILL_REAP_GRACE, |slot| slot.is_some())
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.is_none() {
            Ok(())
        } else {
            kill_res
        }
    }
}

/// A native harness running in a daemon-owned PTY. Owns the master end: write injects input,
/// `subscribe` fans the harness's terminal output to any number of readers (the operator's
/// attached terminal AND the transcript path's not needed here — output bytes are the raw TTY).
#[derive(Clone)]
pub struct PtySession {
    // Field order is intentional: `master` and `writer` drop BEFORE `child` so PTY master fds
    // close before `PtySession`'s `Arc<ReapingChild>` handle is released.
    master: Arc<Mutex<Box<dyn MasterPty + Send>>>,
    writer: Arc<Mutex<Box<dyn std::io::Write + Send>>>,
    child: Arc<ReapingChild>,
    out_tx: Arc<Mutex<Option<broadcast::Sender<Vec<u8>>>>>,
    lossless_sinks: Arc<Mutex<Vec<mpsc::Sender<Vec<u8>>>>>,
    child_pid: Option<u32>,
}

#[cfg(target_os = "linux")]
fn command_program_resolvable(program: &str, path_env: Option<&std::ffi::OsStr>) -> bool {
    let path = std::path::Path::new(program);
    if path.components().count() > 1 {
        return path.is_file();
    }
    let Some(paths) = path_env else {
        return false;
    };
    std::env::split_paths(paths).any(|dir| dir.join(program).is_file())
}

#[cfg(target_os = "linux")]
fn maybe_wrap_command_in_systemd_scope(cmd: &mut CommandBuilder) {
    if cmd.get_env(crate::systemd_scope::NO_SYSTEMD_SCOPE_ENV) == Some(std::ffi::OsStr::new("1")) {
        return;
    }
    let path_env = cmd.get_env("PATH");
    let has_user_bus_env = cmd
        .get_env("DBUS_SESSION_BUS_ADDRESS")
        .is_some_and(|v| !v.is_empty())
        || cmd
            .get_env("XDG_RUNTIME_DIR")
            .is_some_and(|v| !v.is_empty());
    if path_env.is_none() || !has_user_bus_env {
        return;
    }
    let argv = cmd.get_argv();
    let Some(first) = argv.first() else {
        return;
    };
    let Some(program) = first.to_str() else {
        return;
    };
    if !command_program_resolvable(program, path_env) {
        return;
    }
    let Some(args) = argv[1..]
        .iter()
        .map(|arg| arg.to_str().map(str::to_owned))
        .collect::<Option<Vec<String>>>()
    else {
        return;
    };
    let unit_name = std::path::Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("proc");
    if let Some((wrapper, wrapper_args)) =
        crate::systemd_scope::wrap_in_systemd_user_scope("pty", unit_name, program, &args)
    {
        let mut next_argv = Vec::with_capacity(1 + wrapper_args.len());
        next_argv.push(std::ffi::OsString::from(wrapper));
        next_argv.extend(wrapper_args.into_iter().map(std::ffi::OsString::from));
        *cmd.get_argv_mut() = next_argv;
    }
}

impl PtySession {
    pub fn spawn(mut cmd: CommandBuilder, size: PtySize) -> Result<PtySession, PtyError> {
        #[cfg(target_os = "linux")]
        maybe_wrap_command_in_systemd_scope(&mut cmd);

        let pty = portable_pty::native_pty_system()
            .openpty(size)
            .map_err(|e| PtyError::Spawn(e.to_string()))?;
        let child = pty
            .slave
            .spawn_command(cmd)
            .map_err(|e| PtyError::Spawn(e.to_string()))?;
        let child_pid = child.process_id();
        #[cfg(unix)]
        let child = ReapingChild::spawn(child);
        #[cfg(not(unix))]
        let child = ReapingChild::spawn(child)?;
        // The slave handle must be dropped after spawn so the child owns the only slave fd
        // (otherwise EOF never propagates when the child exits).
        drop(pty.slave);

        let mut reader = pty
            .master
            .try_clone_reader()
            .map_err(|e| PtyError::Io(e.to_string()))?;
        let writer = pty
            .master
            .take_writer()
            .map_err(|e| PtyError::Io(e.to_string()))?;
        // External viewers use a bounded lossy broadcast so slow attachments cannot stall the
        // PTY reader. The in-process screen model attaches through bounded lossless `mpsc` sinks
        // that backpressure the reader OS thread instead of dropping bytes.
        let (tx, _) = broadcast::channel::<Vec<u8>>(4096);
        let out_tx = Arc::new(Mutex::new(Some(tx.clone())));
        let lossless_sinks: Arc<Mutex<Vec<mpsc::Sender<Vec<u8>>>>> =
            Arc::new(Mutex::new(Vec::new()));

        struct CloseSessionOutputsOnExit {
            out_tx: Arc<Mutex<Option<broadcast::Sender<Vec<u8>>>>>,
            sinks: Arc<Mutex<Vec<mpsc::Sender<Vec<u8>>>>>,
        }

        impl Drop for CloseSessionOutputsOnExit {
            fn drop(&mut self) {
                if let Ok(mut guard) = self.out_tx.lock() {
                    drop(guard.take());
                }
                if let Ok(mut guard) = self.sinks.lock() {
                    guard.clear();
                }
            }
        }

        // Blocking reader on a dedicated thread → lossless sinks + broadcast. PTY reads are
        // blocking; keep them off the async runtime. Direct-child reaping is owned independently
        // by `ReapingChild`.
        let out_tx_slot = Arc::clone(&out_tx);
        let sinks = Arc::clone(&lossless_sinks);
        std::thread::spawn(move || {
            use std::io::Read;
            let _close_outputs = CloseSessionOutputsOnExit {
                out_tx: out_tx_slot,
                sinks: Arc::clone(&sinks),
            };
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let chunk = buf[..n].to_vec();
                        let snapshot = match sinks.lock() {
                            Ok(mut guard) => {
                                guard.retain(|sink| !sink.is_closed());
                                guard.clone()
                            }
                            Err(_) => Vec::new(),
                        };
                        if !snapshot.is_empty() {
                            let mut failed = Vec::new();
                            for sink in snapshot {
                                if sink.blocking_send(chunk.clone()).is_err() {
                                    failed.push(sink);
                                }
                            }
                            if !failed.is_empty() {
                                if let Ok(mut guard) = sinks.lock() {
                                    guard.retain(|sink| {
                                        !sink.is_closed()
                                            && !failed.iter().any(|dead| sink.same_channel(dead))
                                    });
                                }
                            }
                        }
                        let _ = tx.send(chunk);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        });

        Ok(PtySession {
            master: Arc::new(Mutex::new(pty.master)),
            writer: Arc::new(Mutex::new(writer)),
            child,
            out_tx,
            lossless_sinks,
            child_pid,
        })
    }

    pub fn write(&self, bytes: &[u8]) -> Result<(), PtyError> {
        use std::io::Write;
        let mut w = self.writer.lock().map_err(|_| PtyError::Closed)?;
        w.write_all(bytes)
            .map_err(|e| PtyError::Io(e.to_string()))?;
        w.flush().map_err(|e| PtyError::Io(e.to_string()))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Vec<u8>> {
        if let Ok(guard) = self.out_tx.lock() {
            if let Some(tx) = guard.as_ref() {
                return tx.subscribe();
            }
        }
        let (_tx, rx) = broadcast::channel(1);
        rx
    }

    /// Subscribe to the bounded lossless in-process output stream.
    pub fn subscribe_lossless(&self) -> mpsc::Receiver<Vec<u8>> {
        let Ok(out_guard) = self.out_tx.lock() else {
            let (_tx, rx) = mpsc::channel(1);
            return rx;
        };
        if out_guard.is_none() {
            let (_tx, rx) = mpsc::channel(1);
            return rx;
        }
        let (tx, rx) = mpsc::channel(LOSSLESS_CHANNEL_CAPACITY);
        if let Ok(mut sinks) = self.lossless_sinks.lock() {
            sinks.retain(|sink| !sink.is_closed());
            sinks.push(tx);
        }
        rx
    }

    pub fn resize(&self, rows: u16, cols: u16) -> Result<(), PtyError> {
        let m = self.master.lock().map_err(|_| PtyError::Closed)?;
        m.resize(PtySize {
            rows,
            cols,
            pixel_width: 0,
            pixel_height: 0,
        })
        .map_err(|e| PtyError::Io(e.to_string()))
    }

    /// The pty's current winsize — the authoritative terminal size for viewers.
    pub fn winsize(&self) -> Option<PtySize> {
        let m = self.master.lock().ok()?;
        m.get_size().ok()
    }

    pub fn child_pid(&self) -> Option<u32> {
        self.child_pid
    }

    pub fn kill(&self) -> Result<(), PtyError> {
        self.child.kill_and_reap()
    }

    /// Whether the spawned child is still running. Non-blocking; returns `false` once the child
    /// has been reaped or exited.
    pub fn child_alive(&self) -> bool {
        self.child.is_alive()
    }

    /// Check whether this raw PTY session's child process and master/writer handles are healthy.
    pub fn check_input_health(&self) -> crate::InputHealth {
        if !self.child_alive() {
            return crate::InputHealth::Dead;
        }
        if self.master.is_poisoned() || self.writer.is_poisoned() {
            return crate::InputHealth::Unresponsive(
                "pty master or writer handle is poisoned".into(),
            );
        }
        crate::InputHealth::Healthy
    }
}

#[cfg(test)]
#[path = "../tests/unit/non_unix_child_reaping.rs"]
mod non_unix_child_reaping;

#[cfg(all(test, unix))]
#[path = "../tests/unit/session_io.rs"]
mod tests;
