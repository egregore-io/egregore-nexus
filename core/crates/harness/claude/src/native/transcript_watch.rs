//! Event-driven transcript file watcher (`inotify` on Linux, graceful timer fallback elsewhere).
//!
//! Watches both each target's parent directory (catching atomic-rename replacements and newly
//! created files) and the file itself when present, draining all pending events to `EAGAIN` before
//! waking the forwarder loop. When `inotify` is unavailable (non-Linux platforms or FD/watch
//! exhaustion), `wait()` pends indefinitely so the caller's fallback timer drives cheap `stat`-skip
//! polling.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(target_os = "linux")]
mod imp {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd};
    use std::path::{Path, PathBuf};

    use tokio::io::unix::AsyncFd;

    const DIR_WATCH_MASK: u32 = libc::IN_MODIFY
        | libc::IN_CLOSE_WRITE
        | libc::IN_MOVED_TO
        | libc::IN_CREATE
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF
        | libc::IN_ATTRIB;

    const FILE_WATCH_MASK: u32 = libc::IN_MODIFY
        | libc::IN_CLOSE_WRITE
        | libc::IN_ATTRIB
        | libc::IN_DELETE_SELF
        | libc::IN_MOVE_SELF;

    const MAX_BATCHED_EVENTS: usize = 512;

    #[repr(C, align(8))]
    struct AlignedEventBuf([u8; 4096]);

    struct WatchTarget {
        path: PathBuf,
        parent: PathBuf,
        file_name: Vec<u8>,
        parent_wd: Option<libc::c_int>,
        file_wd: Option<libc::c_int>,
    }

    impl WatchTarget {
        fn new(path: PathBuf) -> Self {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            let file_name = path
                .file_name()
                .map(|name| name.as_bytes().to_vec())
                .unwrap_or_default();
            Self {
                path,
                parent,
                file_name,
                parent_wd: None,
                file_wd: None,
            }
        }
    }

    pub struct WatcherInner {
        fd: Option<AsyncFd<OwnedFd>>,
        targets: Vec<WatchTarget>,
    }

    fn path_to_cstring(path: &Path) -> Option<CString> {
        CString::new(path.as_os_str().as_bytes()).ok()
    }

    fn add_watch(raw_fd: libc::c_int, path: &Path, mask: u32) -> Option<libc::c_int> {
        let c_path = path_to_cstring(path)?;
        // SAFETY: `raw_fd` is a valid inotify fd owned by `WatcherInner`, and `c_path` is a
        // valid NUL-terminated C string for the duration of the call.
        let wd = unsafe { libc::inotify_add_watch(raw_fd, c_path.as_ptr(), mask) };
        (wd >= 0).then_some(wd)
    }

    fn rm_watch(raw_fd: libc::c_int, wd: libc::c_int) {
        // SAFETY: `raw_fd` is a valid inotify fd owned by `WatcherInner`.
        unsafe {
            let _ = libc::inotify_rm_watch(raw_fd, wd);
        }
    }

    impl WatcherInner {
        pub fn new(paths: Vec<PathBuf>) -> Self {
            // SAFETY: `inotify_init1` takes only flag bits and returns a fresh fd or -1.
            let raw_fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            let fd = if raw_fd >= 0 {
                // SAFETY: `raw_fd >= 0` is a newly opened, uniquely owned file descriptor.
                let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
                AsyncFd::new(owned).ok()
            } else {
                None
            };
            let targets = paths.into_iter().map(WatchTarget::new).collect();
            let mut this = Self { fd, targets };
            this.ensure_armed();
            this
        }

        pub fn set_path(&mut self, index: usize, path: &Path) {
            if let Some(target) = self.targets.get(index) {
                if target.path == path {
                    return;
                }
            } else {
                return;
            }
            if let Some(raw_fd) = self.fd.as_ref().map(|fd| fd.get_ref().as_raw_fd()) {
                let old_file_wd = self.targets[index].file_wd.take();
                let old_parent_wd = self.targets[index].parent_wd.take();
                if let Some(wd) = old_file_wd {
                    if !self.wd_still_used(wd) {
                        rm_watch(raw_fd, wd);
                    }
                }
                if let Some(wd) = old_parent_wd {
                    if !self.wd_still_used(wd) {
                        rm_watch(raw_fd, wd);
                    }
                }
            }
            self.targets[index] = WatchTarget::new(path.to_path_buf());
            self.ensure_armed();
        }

        fn wd_still_used(&self, wd: libc::c_int) -> bool {
            self.targets
                .iter()
                .any(|t| t.parent_wd == Some(wd) || t.file_wd == Some(wd))
        }

        pub fn ensure_armed(&mut self) {
            let Some(ref async_fd) = self.fd else {
                return;
            };
            let raw_fd = async_fd.get_ref().as_raw_fd();
            for target in &mut self.targets {
                if target.parent_wd.is_none() {
                    target.parent_wd = add_watch(raw_fd, &target.parent, DIR_WATCH_MASK);
                }
                if target.file_wd.is_none() {
                    target.file_wd = add_watch(raw_fd, &target.path, FILE_WATCH_MASK);
                }
            }
        }

        pub fn is_armed(&self) -> bool {
            self.fd.is_some()
                && self
                    .targets
                    .iter()
                    .any(|t| t.parent_wd.is_some() || t.file_wd.is_some())
        }

        fn clear_wd(&mut self, wd: libc::c_int) -> bool {
            let mut matched = false;
            for target in &mut self.targets {
                if target.parent_wd == Some(wd) {
                    target.parent_wd = None;
                    matched = true;
                }
                if target.file_wd == Some(wd) {
                    target.file_wd = None;
                    matched = true;
                }
            }
            matched
        }

        fn rearm_all_file_wds(&mut self) {
            let Some(raw_fd) = self.fd.as_ref().map(|fd| fd.get_ref().as_raw_fd()) else {
                return;
            };
            let mut removed = Vec::new();
            for target in &mut self.targets {
                if let Some(wd) = target.file_wd.take() {
                    if !removed.contains(&wd) {
                        removed.push(wd);
                    }
                }
            }
            for wd in removed {
                if !self.wd_still_used(wd) {
                    rm_watch(raw_fd, wd);
                }
            }
            self.ensure_armed();
        }

        fn process_event(&mut self, wd: i32, mask: u32, name: &[u8]) -> (bool, bool) {
            if mask & libc::IN_Q_OVERFLOW != 0 {
                return (true, true);
            }
            if mask & libc::IN_IGNORED != 0 {
                let matched = self.clear_wd(wd);
                return (matched, true);
            }
            let mut relevant = false;
            let mut needs_rearm = false;
            let mut rearm_file_indices = Vec::new();
            let mut rearm_parent_indices = Vec::new();
            for (idx, target) in self.targets.iter().enumerate() {
                if target.file_wd == Some(wd) {
                    relevant = true;
                    if mask & (libc::IN_DELETE_SELF | libc::IN_MOVE_SELF) != 0 {
                        needs_rearm = true;
                        rearm_file_indices.push(idx);
                    }
                } else if target.parent_wd == Some(wd) {
                    if mask & (libc::IN_DELETE_SELF | libc::IN_MOVE_SELF) != 0 {
                        relevant = true;
                        needs_rearm = true;
                        rearm_parent_indices.push(idx);
                    } else if !target.file_name.is_empty() && name == target.file_name.as_slice() {
                        relevant = true;
                        if mask & (libc::IN_CREATE | libc::IN_MOVED_TO) != 0 {
                            needs_rearm = true;
                            rearm_file_indices.push(idx);
                        }
                    }
                }
            }
            if let Some(raw_fd) = self.fd.as_ref().map(|fd| fd.get_ref().as_raw_fd()) {
                for idx in rearm_file_indices {
                    if let Some(old_wd) = self.targets[idx].file_wd.take() {
                        if !self.wd_still_used(old_wd) {
                            rm_watch(raw_fd, old_wd);
                        }
                    }
                }
                for idx in rearm_parent_indices {
                    if let Some(old_wd) = self.targets[idx].parent_wd.take() {
                        if !self.wd_still_used(old_wd) {
                            rm_watch(raw_fd, old_wd);
                        }
                    }
                }
            }
            (relevant, needs_rearm)
        }

        pub async fn wait(&mut self) {
            let mut buf = AlignedEventBuf([0u8; 4096]);
            let header_size = std::mem::size_of::<libc::inotify_event>();
            loop {
                self.ensure_armed();
                let Some(ref async_fd) = self.fd else {
                    std::future::pending::<()>().await;
                    return;
                };
                if !self.is_armed() {
                    std::future::pending::<()>().await;
                    return;
                }
                let Ok(mut guard) = async_fd.readable().await else {
                    self.fd = None;
                    std::future::pending::<()>().await;
                    return;
                };
                let raw_fd = guard.get_inner().as_raw_fd();
                let mut events: Vec<(i32, u32, Vec<u8>)> = Vec::new();
                let mut overflow = false;
                let mut failed = false;
                loop {
                    if events.len() >= MAX_BATCHED_EVENTS {
                        break;
                    }
                    // SAFETY: `raw_fd` is valid and `buf.0` provides `buf.0.len()` writable bytes.
                    let n = unsafe {
                        libc::read(
                            raw_fd,
                            buf.0.as_mut_ptr().cast::<libc::c_void>(),
                            buf.0.len(),
                        )
                    };
                    if n < 0 {
                        let err = std::io::Error::last_os_error();
                        match err.raw_os_error() {
                            Some(code) if code == libc::EAGAIN || code == libc::EWOULDBLOCK => {
                                guard.clear_ready();
                                break;
                            }
                            Some(libc::EINTR) => continue,
                            _ => {
                                failed = true;
                                break;
                            }
                        }
                    }
                    if n == 0 {
                        guard.clear_ready();
                        break;
                    }
                    let bytes_read = n as usize;
                    let mut offset = 0usize;
                    while offset + header_size <= bytes_read {
                        // SAFETY: `offset + header_size <= bytes_read` guarantees the header lies
                        // within the initialized prefix returned by `read`.
                        let event = unsafe {
                            std::ptr::read_unaligned(
                                buf.0.as_ptr().add(offset).cast::<libc::inotify_event>(),
                            )
                        };
                        let name_len = event.len as usize;
                        let Some(total) = header_size.checked_add(name_len) else {
                            break;
                        };
                        if offset + total > bytes_read {
                            break;
                        }
                        let raw_name = &buf.0[offset + header_size..offset + total];
                        let name = raw_name.split(|&b| b == 0).next().unwrap_or(&[]);
                        if event.mask & libc::IN_Q_OVERFLOW != 0 {
                            overflow = true;
                        }
                        events.push((event.wd, event.mask, name.to_vec()));
                        offset += total;
                    }
                }
                drop(guard);
                if failed {
                    self.fd = None;
                    std::future::pending::<()>().await;
                    return;
                }
                let mut relevant = false;
                let mut needs_rearm = false;
                for (wd, mask, name) in events {
                    let (ev_rel, ev_rearm) = self.process_event(wd, mask, &name);
                    relevant |= ev_rel;
                    needs_rearm |= ev_rearm;
                }
                if overflow {
                    self.rearm_all_file_wds();
                } else if needs_rearm {
                    self.ensure_armed();
                }
                if relevant {
                    return;
                }
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::path::{Path, PathBuf};

    pub struct WatcherInner;

    impl WatcherInner {
        pub fn new(_paths: Vec<PathBuf>) -> Self {
            Self
        }

        pub fn set_path(&mut self, _index: usize, _path: &Path) {}

        pub fn ensure_armed(&mut self) {}

        pub fn is_armed(&self) -> bool {
            false
        }

        pub async fn wait(&mut self) {
            std::future::pending::<()>().await;
        }
    }
}

/// RAII-safe file watcher for Claude bridge/transcript logs.
///
/// On Linux this uses `inotify_init1(IN_NONBLOCK | IN_CLOEXEC)` + `AsyncFd<OwnedFd>` to wake
/// immediately on appends, creations, and atomic-rename replacements; on other platforms (or if
/// inotify cannot initialize/watch), `wait()` pends cleanly so the fallback timer drives polling.
pub struct TranscriptFileWatcher {
    inner: imp::WatcherInner,
}

impl TranscriptFileWatcher {
    /// Create a watcher for a single file path.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            inner: imp::WatcherInner::new(vec![path.into()]),
        }
    }

    /// Create a watcher for the standard Claude native bridge logs and default transcript path.
    pub fn from_bridge_paths(paths: &crate::native::bridge::ClaudeNativeBridgePaths) -> Self {
        Self::new_many([
            &paths.hook_log_path,
            &paths.message_delta_log_path,
            &crate::native::forwarder::default_transcript_path(paths),
        ])
    }

    /// Create a watcher tracking a fixed list of paths on a single `inotify` descriptor.
    pub fn new_many<I, P>(paths: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self {
            inner: imp::WatcherInner::new(paths.into_iter().map(Into::into).collect()),
        }
    }

    /// Update the watched path at `index` (no-op if unchanged or out of range).
    pub fn set_path(&mut self, index: usize, path: impl AsRef<Path>) {
        self.inner.set_path(index, path.as_ref());
    }

    /// Re-attempt arming any missing watches (for paths whose parent/file appeared later).
    pub fn ensure_armed(&mut self) {
        self.inner.ensure_armed();
    }

    /// Whether at least one OS watch descriptor is currently armed.
    pub fn is_armed(&self) -> bool {
        self.inner.is_armed()
    }

    /// Wait until a relevant change occurs on any watched path (cancel-safe).
    pub async fn wait(&mut self) {
        self.inner.wait().await;
    }

    /// Wait for either a watched file event or `timeout` to elapse.
    pub async fn wait_with_timeout(&mut self, timeout: Duration) {
        self.ensure_armed();
        tokio::select! {
            _ = self.wait() => {}
            _ = tokio::time::sleep(timeout) => {}
        }
    }

    /// Enable `notify.notified()`, evaluate `check()`, and if `true` wait for a watched file
    /// event, `notify`, or `timeout`.
    pub async fn wait_on_notify(
        &mut self,
        timeout: Duration,
        notify: &tokio::sync::Notify,
        check: impl FnOnce() -> bool,
    ) {
        self.ensure_armed();
        let wake = notify.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        if check() {
            tokio::select! {
                _ = self.wait() => {}
                _ = tokio::time::timeout(timeout, wake) => {}
            }
        }
    }

    /// Wait for a watched file event, `notify` wakeup, or `timeout` to elapse.
    pub async fn wait_or_future(&mut self, timeout: Duration, fut: impl Future<Output = ()>) {
        self.ensure_armed();
        tokio::select! {
            _ = self.wait() => {}
            _ = tokio::time::timeout(timeout, fut) => {}
        }
    }
}
