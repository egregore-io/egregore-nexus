//! Fail-closed local-operator provenance classifier for Daemon IPC and CLI ambient fallback.
//!
//! Verifies whether a calling OS process is running inside a managed Nexus agent cgroup scope
//! (any `nexus-<kind>-*.scope` Nexus creates: mux, pty, acp, codex, opencode, hermes, agent, …) or
//! descends from a known AI harness (`claude`, `codex`, `opencode`, `agy`, `antigravity`, `gemini`,
//! `hermes`, or `nexus mux-host`). Both checks fail closed before any `local-operator` authority
//! is granted.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

mod windows_console;
pub(crate) use windows_console::verified_windows_console;
#[cfg(windows)]
pub(crate) use windows_console::shell_pid;

const MAX_ANCESTOR_DEPTH: usize = 64;
const MAX_SCRIPT_HASH_BYTES: u64 = 512 * 1024 * 1024;
const FILE_HASH_CACHE_MAX_ENTRIES: usize = 256;

const INTERACTIVE_SHELL_NAMES: &[&str] = &[
    "bash", "zsh", "fish", "sh", "dash", "ash", "ksh", "mksh", "tcsh", "csh", "nu", "elvish",
    "pwsh",
];

const SCRIPT_INTERPRETER_NAMES: &[&str] = &[
    "python", "node", "nodejs", "bun", "deno", "ruby", "perl", "php", "awk", "gawk", "mawk", "lua",
    "pwsh",
];

const INFRASTRUCTURE_PARENT_NAMES: &[&str] = &[
    "systemd",
    "init",
    "kitty",
    "alacritty",
    "wezterm-gui",
    "wezterm",
    "gnome-terminal-server",
    "gnome-terminal",
    "konsole",
    "xterm",
    "foot",
    "ghostty",
    "tmux",
    "tmux: server",
    "screen",
    "sshd",
    "login",
    "su",
    "sudo",
];

/// Every transient scope Nexus creates is `nexus-<kind>-<name>-<pid>-<n>.scope`
/// (nexus-common/nexus-pty `systemd_scope`). Any of them hosts agent code or its descendants, and
/// a descendant that detaches keeps the scope's cgroup, so the rule matches the whole family rather
/// than a list of kinds (a fixed list missed `nexus-acp-*` and `nexus-pty-*`). Nexus services
/// (`nexus-daemon.service`, `nexus-gateway.service`) are units, not scopes, and stay eligible.
const MANAGED_AGENT_SCOPE_PREFIX: &str = "nexus-";
const MANAGED_AGENT_SCOPE_SUFFIX: &str = ".scope";

fn is_managed_agent_scope_segment(segment: &str) -> bool {
    segment.len() > MANAGED_AGENT_SCOPE_PREFIX.len() + MANAGED_AGENT_SCOPE_SUFFIX.len()
        && segment.starts_with(MANAGED_AGENT_SCOPE_PREFIX)
        && segment.ends_with(MANAGED_AGENT_SCOPE_SUFFIX)
}

const DIRECT_HARNESS_NAMES: &[&str] = &[
    "claude",
    "claude-code",
    "claude-agent-acp",
    "claude-agent-ac",
    "codex",
    "codex-acp",
    "opencode",
    "agy",
    "antigravity",
    "gemini",
    "hermes",
];

/// Provenance of a caller attempting to act as `local-operator`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerProvenance {
    /// Connected over a Unix domain socket with kernel `SO_PEERCRED`.
    UnixSocket { pid: Option<u32>, uid: Option<u32> },
    /// Connected over a Windows named pipe with `GetNamedPipeClientProcessId`.
    WindowsNamedPipe { pid: Option<u32> },
    /// Current CLI process checking its own OS provenance before falling back to `local-operator`.
    CurrentProcess,
    /// Socket/pipe peer credentials could not be obtained from the OS; always fails closed.
    Missing,
    /// Platform without peer-PID provenance support (e.g. Windows named pipe without PID lookup).
    Unknown,
    /// Non-socket in-process unit test entrypoint (`daemon_ipc::handle_request`).
    /// Never constructed by any socket or named-pipe listener.
    InProcessTest,
}

impl PeerProvenance {
    pub(crate) fn pid(&self) -> Option<u32> {
        match self {
            Self::UnixSocket { pid, .. } | Self::WindowsNamedPipe { pid } => *pid,
            Self::CurrentProcess => Some(std::process::id()),
            _ => None,
        }
    }

    // Capture OS facts only. Managed runtime ownership and permissions remain live.
    pub(crate) fn ancestry(&self, probe: &dyn ProcessProvenanceProbe) -> impl ProcessProvenanceProbe + 'static {
        struct Ancestry(Option<u32>, Vec<ProcessSnapshot>);
        impl ProcessProvenanceProbe for Ancestry {
            fn current_euid(&self) -> Option<u32> { self.0 }
            fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
                self.1.iter().find(|p| p.pid == pid).cloned().ok_or_else(|| "missing process".into())
            }
        }
        let mut rows = Vec::new();
        let mut next = self.pid();
        while let Some(pid) = next {
            let Ok(row) = probe.inspect_process(pid) else { break };
            next = row.ppid.filter(|&parent| parent != 0 && parent != pid && pid != 1);
            rows.push(row);
            if rows.len() == MAX_ANCESTOR_DEPTH { break; }
        }
        Ancestry(probe.current_euid(), rows)
    }
}

/// Reason a caller was refused implicit `local-operator` authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperatorDeniedReason {
    ManagedAgentScope(String),
    HarnessAncestor(String),
    MissingPeerProvenance,
    PeerUidMismatch { peer_uid: u32, daemon_uid: u32 },
}

impl OperatorDeniedReason {
    /// Actionable user-facing refusal message.
    pub fn message(&self) -> String {
        match self {
            Self::ManagedAgentScope(scope) => format!(
                "operator authority refused: caller is running inside a managed Nexus agent scope ({scope}) without agent credentials; restore agent credentials or run from the operator's own terminal"
            ),
            Self::HarnessAncestor(name) => format!(
                "operator authority refused: caller is running under AI harness '{name}' without agent credentials; adopt this session ('nexus adopt') or launch it through Nexus with its own agent credential"
            ),
            Self::MissingPeerProvenance => {
                "operator authority refused: unable to verify socket peer credentials".to_string()
            }
            Self::PeerUidMismatch {
                peer_uid,
                daemon_uid,
            } => format!(
                "operator authority refused: socket peer uid ({peer_uid}) does not match daemon uid ({daemon_uid})"
            ),
        }
    }
}

/// Snapshot of a single OS process inspected during provenance verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessSnapshot {
    pub pid: u32,
    pub ppid: Option<u32>,
    pub comm: Option<String>,
    pub cmdline: Vec<String>,
    pub cgroup_text: Option<String>,
}

/// Controlling terminal & foreground process-group state for an OS process (T-1241).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessTtyInfo {
    /// Controlling terminal device number (`0` when detached / headless / systemd service).
    pub tty_nr: i32,
    /// Process group ID of the calling process.
    pub pgrp: i32,
    /// Foreground process group ID of the controlling terminal (`<= 0` when none).
    pub tpgid: i32,
}

impl ProcessTtyInfo {
    pub fn has_tty(self) -> bool {
        self.tty_nr != 0
    }

    pub fn is_foreground(self) -> bool {
        self.tty_nr != 0 && self.tpgid > 0 && self.pgrp == self.tpgid
    }
}

/// OS-verified peer credential summary extracted on every daemon IPC call (T-1241 Slice 1 / T-1225).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerCredentialsSummary {
    pub pid: Option<u32>,
    pub uid: Option<u32>,
    pub exe: Option<String>,
    pub comm: Option<String>,
    pub systemd_unit: Option<String>,
    pub cgroup_scope: Option<String>,
    pub harness_ancestor: Option<String>,
    pub has_tty: Option<bool>,
    pub is_foreground_tty: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_comm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_is_interactive_shell: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_sha256: Option<String>,
    pub ancestry_pids: Vec<u32>,
}

/// Abstraction over OS process inspection so unit and socket tests can inject synthetic process
/// trees and cgroup contents without needing root or systemd.
pub trait ProcessProvenanceProbe: Send + Sync {
    fn current_euid(&self) -> Option<u32>;
    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String>;
    /// First argument of a directly supervised script launcher.
    fn launcher_script(&self, pid: u32) -> Option<PathBuf> {
        self.inspect_process(pid)
            .ok()?
            .cmdline
            .get(1)
            .map(PathBuf::from)
    }
    /// Windows has no controlling terminal: `windows_console` decides there who is a person.
    fn has_windows_consoles(&self) -> bool {
        false
    }
    fn desktop_shell_pid(&self) -> Option<u32> {
        None
    }
    /// The whole command line of a shell, read only to classify it and never logged.
    fn shell_arguments(&self, _pid: u32) -> Option<Vec<String>> {
        None
    }
    /// Resolve the executable path of `pid` (e.g. `/proc/<pid>/exe` on Linux).
    fn process_exe(&self, _pid: u32) -> Option<std::path::PathBuf> {
        None
    }
    /// Resolve the working directory of `pid` (e.g. `/proc/<pid>/cwd` on Linux) for resolving
    /// relative script arguments such as `./notify-install.sh`.
    fn process_cwd(&self, _pid: u32) -> Option<std::path::PathBuf> {
        None
    }
    /// Compute the SHA-256 hex digest of a regular script file on disk (bounded to 16 MiB).
    fn file_sha256(&self, path: &Path) -> Option<String> {
        compute_file_sha256(path)
    }
    /// Kernel process start timestamp used to defeat OS PID reuse (`start_time_ticks` on Linux,
    /// `FILETIME` creation ticks on Windows, Unix microseconds on macOS).
    fn process_start_ticks(&self, _pid: u32) -> Option<u64> {
        None
    }
    /// Controlling terminal & foreground process group state for `pid` when available on this OS.
    fn process_tty(&self, _pid: u32) -> Option<ProcessTtyInfo> {
        None
    }
}

/// Compute lowercase 64-hex SHA-256 for a regular file by streaming (no symlink follow on Unix).
///
/// Bounded to 512 MiB so large host binaries such as Electron or native runtimes verify cleanly
/// without buffering the entire file in memory. On Unix, repeated calls for an unchanged inode
/// (`dev`, `ino`, `len`, `mtime`, `ctime`) reuse a bounded in-memory digest cache.
pub fn compute_file_sha256(path: &Path) -> Option<String> {
    compute_file_sha256_with_cap(path, MAX_SCRIPT_HASH_BYTES)
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct FileHashCacheKey {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

#[cfg(unix)]
impl FileHashCacheKey {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt as _;
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            ctime: meta.ctime(),
            ctime_nsec: meta.ctime_nsec(),
        }
    }
}

#[cfg(unix)]
fn file_hash_cache() -> &'static std::sync::Mutex<std::collections::HashMap<FileHashCacheKey, String>>
{
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<FileHashCacheKey, String>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

#[cfg(unix)]
fn cached_file_sha256(key: FileHashCacheKey) -> Option<String> {
    file_hash_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned()
}

#[cfg(unix)]
fn store_file_sha256(key: FileHashCacheKey, digest: String) {
    let mut guard = file_hash_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.len() >= FILE_HASH_CACHE_MAX_ENTRIES && !guard.contains_key(&key) {
        if let Some(evict) = guard.keys().next().copied() {
            guard.remove(&evict);
        }
    }
    guard.insert(key, digest);
}

#[cfg(test)]
static TEST_FILE_HASH_READS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn compute_file_sha256_with_cap(path: &Path, max_bytes: u64) -> Option<String> {
    use std::io::Read as _;

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        // `O_NONBLOCK` ensures opening a FIFO cannot stall before `meta.is_file()` rejects it.
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > max_bytes {
        return None;
    }
    let expected_len = meta.len();
    #[cfg(unix)]
    let cache_key = FileHashCacheKey::from_metadata(&meta);
    #[cfg(unix)]
    if let Some(hit) = cached_file_sha256(cache_key) {
        return Some(hit);
    }
    #[cfg(test)]
    TEST_FILE_HASH_READS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total_read: u64 = 0;
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        total_read = total_read.checked_add(n as u64)?;
        if total_read > max_bytes || total_read > expected_len {
            return None;
        }
        hasher.update(&buf[..n]);
    }
    if total_read != expected_len {
        return None;
    }
    let after = file.metadata().ok()?;
    if !after.is_file() || after.len() != expected_len {
        return None;
    }
    #[cfg(unix)]
    if FileHashCacheKey::from_metadata(&after) != cache_key {
        return None;
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    #[cfg(unix)]
    store_file_sha256(cache_key, hex.clone());
    Some(hex)
}

/// Default OS-backed provenance probe (`/proc` on Linux, `ps` on macOS, Toolhelp32 on Windows).
#[derive(Debug, Default, Clone, Copy)]
pub struct OsProcessProvenanceProbe;

impl ProcessProvenanceProbe for OsProcessProvenanceProbe {
    fn current_euid(&self) -> Option<u32> {
        #[cfg(unix)]
        {
            // SAFETY: `geteuid()` is always safe to call on Unix.
            Some(unsafe { libc::geteuid() })
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        inspect_os_process(pid)
    }

    #[cfg(windows)]
    fn launcher_script(&self, pid: u32) -> Option<PathBuf> {
        windows_launcher_script(pid)
    }

    #[cfg(windows)]
    fn has_windows_consoles(&self) -> bool {
        true
    }

    #[cfg(windows)]
    fn desktop_shell_pid(&self) -> Option<u32> {
        shell_pid()
    }

    #[cfg(windows)]
    fn shell_arguments(&self, pid: u32) -> Option<Vec<String>> {
        let args = windows_process_arguments(pid)?;
        Some(args.iter().map(|arg| arg.to_string_lossy().into_owned()).collect())
    }

    fn process_exe(&self, pid: u32) -> Option<std::path::PathBuf> {
        os_process_exe(pid)
    }

    fn process_cwd(&self, pid: u32) -> Option<std::path::PathBuf> {
        #[cfg(target_os = "linux")]
        {
            if pid == 0 {
                return None;
            }
            std::fs::read_link(format!("/proc/{pid}/cwd")).ok()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            None
        }
    }

    fn process_start_ticks(&self, pid: u32) -> Option<u64> {
        os_process_start_ticks(pid)
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        os_process_tty(pid)
    }
}

#[cfg(target_os = "linux")]
fn os_process_exe(pid: u32) -> Option<std::path::PathBuf> {
    if pid == 0 {
        return None;
    }
    std::fs::read_link(format!("/proc/{pid}/exe")).ok()
}

#[cfg(target_os = "macos")]
fn os_process_exe(pid: u32) -> Option<std::path::PathBuf> {
    if pid == 0 {
        return None;
    }
    unsafe extern "C" {
        fn proc_pidpath(
            pid: libc::c_int,
            buffer: *mut libc::c_void,
            buffersize: u32,
        ) -> libc::c_int;
    }
    // PROC_PIDPATHINFO_MAXSIZE is 4 * MAXPATHLEN (4096) on macOS.
    let mut buf = vec![0u8; 4096];
    let len = unsafe { proc_pidpath(pid as libc::c_int, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if len <= 0 {
        return None;
    }
    let path = std::str::from_utf8(&buf[..len as usize]).ok()?;
    (!path.is_empty()).then(|| std::path::PathBuf::from(path))
}

#[cfg(windows)]
fn os_process_exe(pid: u32) -> Option<std::path::PathBuf> {
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, ERROR_INSUFFICIENT_BUFFER, WAIT_TIMEOUT,
    };
    use windows_sys::Win32::System::Threading::{
        OpenProcess, QueryFullProcessImageNameW, WaitForSingleObject,
        PROCESS_NAME_WIN32, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    };

    if pid == 0 {
        return None;
    }
    // SAFETY: requests query and wait rights only; handle is checked and closed exactly once.
    let handle = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if handle.is_null() {
        return None;
    }
    let mut result = None;
    let mut cap = 1024usize;
    while cap <= 32 * 1024 {
        let mut image = vec![0u16; cap];
        let mut image_len = image.len() as u32;
        // SAFETY: `image` is writable for `image_len` UTF-16 code units.
        let named = unsafe {
            QueryFullProcessImageNameW(
                handle,
                PROCESS_NAME_WIN32,
                image.as_mut_ptr(),
                &mut image_len,
            )
        };
        if named != 0 {
            // SAFETY: zero-time wait only observes whether the held process handle is still alive.
            if unsafe { WaitForSingleObject(handle, 0) } == WAIT_TIMEOUT {
                let text = String::from_utf16_lossy(&image[..image_len as usize]);
                if !text.is_empty() {
                    result = Some(std::path::PathBuf::from(text));
                }
            }
            break;
        }
        // SAFETY: reads this thread's last error set by QueryFullProcessImageNameW.
        if unsafe { GetLastError() } != ERROR_INSUFFICIENT_BUFFER {
            break;
        }
        cap *= 2;
    }
    // SAFETY: `handle` came from OpenProcess and is closed exactly once.
    unsafe {
        CloseHandle(handle);
    }
    result
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn os_process_exe(_pid: u32) -> Option<std::path::PathBuf> {
    None
}

#[cfg(target_os = "linux")]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .map_err(|e| format!("read /proc/{pid}/stat: {e}"))?;
    let (comm, ppid) = parse_proc_stat_comm_and_ppid(&stat)
        .ok_or_else(|| format!("malformed /proc/{pid}/stat"))?;
    let cmdline = match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(bytes) => parse_proc_cmdline(&bytes),
        Err(e) => return Err(format!("read /proc/{pid}/cmdline: {e}")),
    };
    let cgroup_text = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .map_err(|e| format!("read /proc/{pid}/cgroup: {e}"))?;
    Ok(ProcessSnapshot {
        pid,
        ppid: Some(ppid),
        comm: Some(comm),
        cmdline,
        cgroup_text: Some(cgroup_text),
    })
}

#[cfg(target_os = "macos")]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    let header = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "ppid=,comm="])
        .output()
        .map_err(|e| format!("run ps for pid {pid}: {e}"))?;
    if !header.status.success() {
        return Err(format!("ps exited with {} for pid {pid}", header.status));
    }
    let header_str = String::from_utf8_lossy(&header.stdout);
    let trimmed = header_str.trim();
    if trimmed.is_empty() {
        return Err(format!("process {pid} not found in ps"));
    }
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let ppid = parts
        .next()
        .and_then(|s| s.trim().parse::<u32>().ok());
    let comm = parts
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let args_out = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "args="])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| {
            String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    Ok(ProcessSnapshot {
        pid,
        ppid,
        comm,
        cmdline: args_out,
        cgroup_text: None,
    })
}

/// Query only tracked launcher children. Keep arguments out of ancestry snapshots and logs.
#[cfg(windows)]
fn windows_launcher_script(pid: u32) -> Option<PathBuf> {
    windows_process_arguments(pid)?.into_iter().nth(1).map(PathBuf::from)
}

/// The command line of a process that is still running.
#[cfg(windows)]
fn windows_process_arguments(pid: u32) -> Option<Vec<std::ffi::OsString>> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::Foundation::WAIT_TIMEOUT;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    };

    // SAFETY: only query and wait rights, with ownership transferred once on success.
    let handle = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if handle.is_null() {
        return None;
    }
    // SAFETY: OpenProcess returned a new valid handle.
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    let args = windows_arguments(&windows_command_line(&handle)?)?;
    // SAFETY: the owned handle is live for the duration of this wait.
    (unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } == WAIT_TIMEOUT).then_some(args)
}

#[cfg(windows)]
pub(crate) fn windows_command_line(handle: &std::os::windows::io::OwnedHandle) -> Option<Vec<u16>> {
    use std::mem::size_of;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Wdk::System::Threading::{
        NtQueryInformationProcess, ProcessCommandLineInformation,
    };
    use windows_sys::Win32::Foundation::UNICODE_STRING;
    // A UNICODE_STRING length is in bytes and fits in a u16. Align the header to a pointer.
    let header = size_of::<UNICODE_STRING>();
    let capacity = header + 65536;
    let mut storage = vec![0usize; capacity / size_of::<usize>()];
    let mut written = 0;
    // SAFETY: storage is aligned for UNICODE_STRING and writable for capacity bytes.
    let status = unsafe {
        NtQueryInformationProcess(
            handle.as_raw_handle(),
            ProcessCommandLineInformation,
            storage.as_mut_ptr().cast(),
            capacity as u32,
            &mut written,
        )
    };
    if status < 0 || !(header..=capacity).contains(&(written as usize)) {
        return None;
    }
    // SAFETY: the successful query wrote at least one aligned header.
    let line = unsafe { &*storage.as_ptr().cast::<UNICODE_STRING>() };
    let offset = (line.Buffer as usize).checked_sub(storage.as_ptr() as usize)?;
    let bytes = usize::from(line.Length);
    if offset < header
        || offset % 2 != 0
        || bytes % 2 != 0
        || bytes == 0
        || offset.checked_add(bytes)? > written as usize
    {
        return None;
    }
    // SAFETY: offset and length describe an aligned range inside initialized storage.
    let words = unsafe {
        std::slice::from_raw_parts(storage.as_ptr().cast::<u16>().add(offset / 2), bytes / 2)
    };
    Some(words.to_vec())
}

#[cfg(windows)]
pub(crate) fn windows_arguments(words: &[u16]) -> Option<Vec<std::ffi::OsString>> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::UI::Shell::CommandLineToArgvW;

    if words.is_empty() || words.contains(&0) {
        return None;
    }
    let mut line = words.to_vec();
    line.push(0);
    let mut count = 0;
    // SAFETY: line is NUL terminated and count is writable.
    let argv = unsafe { CommandLineToArgvW(line.as_ptr(), &mut count) };
    if argv.is_null() {
        return None;
    }
    let args = (0..count)
        .map(|index| {
            // SAFETY: each argument exists and is NUL terminated until LocalFree.
            unsafe {
                let arg = *argv.add(index as usize);
                let mut len = 0;
                while *arg.add(len) != 0 {
                    len += 1;
                }
                std::ffi::OsString::from_wide(std::slice::from_raw_parts(arg, len))
            }
        })
        .collect();
    // SAFETY: the entire argument array is one LocalFree allocation.
    unsafe { LocalFree(argv.cast()) };
    Some(args)
}

/// Read one live process without listing every process on the computer. Each IPC call walks the
/// caller's ancestors several times, so the lookup has to stay cheap. Returns `None` only when
/// Windows denies this user access to the process; every other failure is a refusal.
#[cfg(windows)]
fn query_windows_process(pid: u32) -> Option<Result<ProcessSnapshot, String>> {
    use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, ERROR_ACCESS_DENIED};
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    };

    // SAFETY: requests query and wait rights only; the handle is checked and closed exactly once.
    let handle = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if handle.is_null() {
        // SAFETY: reads this thread's last error, set by the failed OpenProcess above.
        let error = unsafe { GetLastError() };
        return (error != ERROR_ACCESS_DENIED)
            .then(|| Err(format!("open process {pid}: Windows error {error}")));
    }
    let snapshot = read_open_windows_process(handle, pid);
    // SAFETY: `handle` was returned by OpenProcess and is closed exactly once.
    unsafe {
        CloseHandle(handle);
    }
    Some(snapshot)
}

/// Read parent and program of an opened process, then prove on the same handle that it still runs.
/// An exit code cannot prove that: a process may end with the value Windows uses for "running".
#[cfg(windows)]
fn read_open_windows_process(
    handle: windows_sys::Win32::Foundation::HANDLE,
    pid: u32,
) -> Result<ProcessSnapshot, String> {
    use windows_sys::Wdk::System::Threading::{NtQueryInformationProcess, ProcessBasicInformation};
    use windows_sys::Win32::Foundation::WAIT_TIMEOUT;
    use windows_sys::Win32::System::Threading::{
        QueryFullProcessImageNameW, WaitForSingleObject, PROCESS_BASIC_INFORMATION,
        PROCESS_NAME_WIN32,
    };

    // SAFETY: an all-zero PROCESS_BASIC_INFORMATION is a valid value for this plain C struct.
    let mut basic: PROCESS_BASIC_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: `basic` is writable for exactly the length passed with it.
    let status = unsafe {
        NtQueryInformationProcess(
            handle,
            ProcessBasicInformation,
            (&raw mut basic).cast(),
            std::mem::size_of::<PROCESS_BASIC_INFORMATION>() as u32,
            std::ptr::null_mut(),
        )
    };
    if status < 0 {
        return Err(format!("query process {pid}: status {status:#x}"));
    }
    let mut image = [0u16; 1024];
    let mut image_len = image.len() as u32;
    // SAFETY: `image` is writable for `image_len` characters.
    let named = unsafe {
        QueryFullProcessImageNameW(
            handle,
            PROCESS_NAME_WIN32,
            image.as_mut_ptr(),
            &mut image_len,
        )
    };
    if named == 0 {
        return Err(format!(
            "query program of process {pid}: {}",
            std::io::Error::last_os_error()
        ));
    }
    let image = String::from_utf16_lossy(&image[..image_len as usize]);
    let exe_name = image.rsplit('\\').next().unwrap_or_default().to_owned();
    if exe_name.is_empty() {
        return Err(format!("process {pid} has no program name"));
    }
    // SAFETY: a zero-time wait only reads the state of the held handle.
    if unsafe { WaitForSingleObject(handle, 0) } != WAIT_TIMEOUT {
        return Err(format!("process {pid} is not provably running"));
    }
    Ok(ProcessSnapshot {
        pid,
        ppid: Some(basic.InheritedFromUniqueProcessId as u32),
        comm: Some(exe_name.clone()),
        cmdline: vec![exe_name],
        cgroup_text: None,
    })
}

#[cfg(windows)]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    query_windows_process(pid).unwrap_or_else(|| list_windows_process(pid))
}

#[cfg(windows)]
fn list_windows_process(pid: u32) -> Result<ProcessSnapshot, String> {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
        TH32CS_SNAPPROCESS,
    };

    // SAFETY: CreateToolhelp32Snapshot takes a valid flag and returns a handle we close before returning.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE || snapshot.is_null() {
        return Err(format!(
            "CreateToolhelp32Snapshot failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    let mut entry: PROCESSENTRY32W = unsafe { std::mem::zeroed() };
    entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
    let mut found: Option<ProcessSnapshot> = None;
    // SAFETY: `snapshot` is valid and `entry.dwSize` is initialized to the exact struct size.
    if unsafe { Process32FirstW(snapshot, &mut entry) } != 0 {
        loop {
            if entry.th32ProcessID == pid {
                let nul = entry
                    .szExeFile
                    .iter()
                    .position(|&c| c == 0)
                    .unwrap_or(entry.szExeFile.len());
                let exe_name = String::from_utf16_lossy(&entry.szExeFile[..nul]);
                let comm = (!exe_name.is_empty()).then_some(exe_name.clone());
                let cmdline = if exe_name.is_empty() {
                    Vec::new()
                } else {
                    vec![exe_name]
                };
                found = Some(ProcessSnapshot {
                    pid,
                    ppid: Some(entry.th32ParentProcessID),
                    comm,
                    cmdline,
                    cgroup_text: None,
                });
                break;
            }
            if unsafe { Process32NextW(snapshot, &mut entry) } == 0 {
                break;
            }
        }
    }
    // SAFETY: `snapshot` was returned by CreateToolhelp32Snapshot and is closed exactly once.
    unsafe {
        CloseHandle(snapshot);
    }
    found.ok_or_else(|| format!("process {pid} not found in Windows process snapshot"))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn inspect_os_process(pid: u32) -> Result<ProcessSnapshot, String> {
    if pid == 0 {
        return Err("pid 0 is invalid".to_string());
    }
    Err(format!(
        "process inspection unsupported on this platform for pid {pid}"
    ))
}

fn os_process_start_ticks(pid: u32) -> Option<u64> {
    nexus_common::process_ids::process_identity_for_pid(pid)
        .filter(|id| id.is_live)
        .and_then(|id| id.start_time_ticks)
}

#[cfg(target_os = "linux")]
fn os_process_tty(pid: u32) -> Option<ProcessTtyInfo> {
    if pid == 0 {
        return None;
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, _, tty) = parse_proc_stat_fields(&stat)?;
    Some(tty)
}

#[cfg(not(target_os = "linux"))]
fn os_process_tty(_pid: u32) -> Option<ProcessTtyInfo> {
    None
}

/// Check whether the current CLI process is eligible for implicit `local-operator` fallback.
pub fn check_current_process_operator_eligibility() -> Result<(), OperatorDeniedReason> {
    verify_operator_provenance(&PeerProvenance::CurrentProcess)
}

/// Verify operator provenance for a socket peer or current process using the real OS probe.
pub fn verify_operator_provenance(provenance: &PeerProvenance) -> Result<(), OperatorDeniedReason> {
    verify_operator_provenance_with_probe(provenance, &OsProcessProvenanceProbe)
}

/// Verify operator provenance using an explicit [`ProcessProvenanceProbe`].
pub fn verify_operator_provenance_with_probe(
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), OperatorDeniedReason> {
    match provenance {
        PeerProvenance::InProcessTest | PeerProvenance::Unknown => Ok(()),
        PeerProvenance::Missing => Err(OperatorDeniedReason::MissingPeerProvenance),
        PeerProvenance::UnixSocket { pid, uid } => {
            let Some(peer_uid) = *uid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            if let Some(daemon_uid) = probe.current_euid() {
                if peer_uid != daemon_uid {
                    return Err(OperatorDeniedReason::PeerUidMismatch {
                        peer_uid,
                        daemon_uid,
                    });
                }
            }
            let Some(peer_pid) = *pid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            verify_pid_operator_eligibility_with_probe(peer_pid, probe)
        }
        PeerProvenance::WindowsNamedPipe { pid } => {
            let Some(peer_pid) = *pid else {
                return Err(OperatorDeniedReason::MissingPeerProvenance);
            };
            verify_pid_operator_eligibility_with_probe(peer_pid, probe)
        }
        PeerProvenance::CurrentProcess => {
            verify_pid_operator_eligibility_with_probe(std::process::id(), probe)
        }
    }
}

/// Check a specific OS PID's cgroup and ancestor chain using the default OS probe.
pub fn check_peer_operator_eligibility(pid: u32) -> Result<(), OperatorDeniedReason> {
    verify_pid_operator_eligibility_with_probe(pid, &OsProcessProvenanceProbe)
}

/// Check a specific OS PID's cgroup and ancestor chain using an explicit probe.
pub fn verify_pid_operator_eligibility_with_probe(
    pid: u32,
    probe: &dyn ProcessProvenanceProbe,
) -> Result<(), OperatorDeniedReason> {
    let start = probe
        .inspect_process(pid)
        .map_err(|_| OperatorDeniedReason::MissingPeerProvenance)?;

    if let Some(cgroup) = start.cgroup_text.as_deref() {
        if let Some(scope) = classify_managed_scope_from_cgroup(cgroup) {
            return Err(OperatorDeniedReason::ManagedAgentScope(scope));
        }
    }

    if let Some(harness) = classify_process_harness(start.comm.as_deref(), &start.cmdline) {
        return Err(OperatorDeniedReason::HarnessAncestor(harness));
    }

    let mut visited = HashSet::new();
    visited.insert(start.pid);

    let mut next_pid = start.ppid;
    for _ in 1..MAX_ANCESTOR_DEPTH {
        let Some(cur_pid) = next_pid else {
            break;
        };
        if cur_pid == 0 || !visited.insert(cur_pid) {
            break;
        }
        let Ok(snapshot) = probe.inspect_process(cur_pid) else {
            // An intermediate ancestor may exit mid-walk; stop cleanly once the peer itself
            // was already verified.
            break;
        };
        if let Some(harness) = classify_process_harness(snapshot.comm.as_deref(), &snapshot.cmdline)
        {
            return Err(OperatorDeniedReason::HarnessAncestor(harness));
        }
        if cur_pid == 1 {
            break;
        }
        next_pid = snapshot.ppid;
    }

    Ok(())
}

/// Extract OS-verified peer credentials (`SO_PEERCRED` / `GetNamedPipeClientProcessId`, exe,
/// systemd `.service`/`.timer` unit, managed `.scope`, AI harness ancestor, TTY/foreground state,
/// and bounded ancestry chain) for T-1241 audit & provenance classification.
pub fn extract_peer_credentials(
    provenance: &PeerProvenance,
    probe: &dyn ProcessProvenanceProbe,
) -> PeerCredentialsSummary {
    let (pid, uid) = match provenance {
        PeerProvenance::UnixSocket { pid, uid } => (*pid, *uid),
        PeerProvenance::WindowsNamedPipe { pid } => (*pid, None),
        PeerProvenance::CurrentProcess => (Some(std::process::id()), probe.current_euid()),
        PeerProvenance::Missing | PeerProvenance::Unknown | PeerProvenance::InProcessTest => {
            return PeerCredentialsSummary::default();
        }
    };
    let Some(peer_pid) = pid else {
        return PeerCredentialsSummary {
            pid: None,
            uid,
            ..Default::default()
        };
    };

    let exe = probe
        .process_exe(peer_pid)
        .map(|p| p.to_string_lossy().into_owned());
    let tty = probe.process_tty(peer_pid);
    let mut summary = PeerCredentialsSummary {
        pid: Some(peer_pid),
        uid,
        exe,
        has_tty: tty.map(ProcessTtyInfo::has_tty),
        is_foreground_tty: tty.map(ProcessTtyInfo::is_foreground),
        // A parent that has ended proves no person where there is no terminal to ask.
        parent_is_interactive_shell: probe.has_windows_consoles().then_some(false),
        ..Default::default()
    };

    let Ok(start) = probe.inspect_process(peer_pid) else {
        return summary;
    };
    summary.comm = start.comm.clone();
    if let Some(cgroup) = start.cgroup_text.as_deref() {
        summary.cgroup_scope = classify_managed_scope_from_cgroup(cgroup);
        summary.systemd_unit = classify_systemd_unit_from_cgroup(cgroup);
    }
    summary.harness_ancestor = classify_process_harness(start.comm.as_deref(), &start.cmdline);

    // If the connecting peer itself is a script/interpreter (not the `nexus` binary), extract its
    // script path directly from the peer process.
    let start_cwd = probe.process_cwd(peer_pid);
    let start_exe = summary.exe.as_deref().map(PathBuf::from);
    if !is_nexus_cli_process(start.comm.as_deref(), &start.cmdline) {
        summary.script_path =
            extract_script_path_from_process(&start, start_cwd.as_deref(), start_exe.as_deref());
    }

    let mut visited = HashSet::new();
    visited.insert(start.pid);
    let mut next_pid = start.ppid;
    let mut parent_checked = false;
    let mut stop_script_walk = false;
    for _ in 1..MAX_ANCESTOR_DEPTH {
        let Some(cur_pid) = next_pid else {
            break;
        };
        if cur_pid == 0 || !visited.insert(cur_pid) {
            break;
        }
        if summary.ancestry_pids.len() < 16 {
            summary.ancestry_pids.push(cur_pid);
        }
        let Ok(snapshot) = probe.inspect_process(cur_pid) else {
            break;
        };
        let is_interactive_shell = if !probe.has_windows_consoles() {
            classify_interactive_shell(snapshot.comm.as_deref(), &snapshot.cmdline)
        } else {
            let asked = !parent_checked || (!stop_script_walk && summary.script_path.is_none());
            asked && windows_console::person_sits_at(&snapshot, probe)
                && (parent_checked || windows_console::older_than(&snapshot, &start, probe))
        };
        if !parent_checked {
            parent_checked = true;
            summary.parent_pid = Some(cur_pid);
            summary.parent_comm = snapshot.comm.clone();
            summary.parent_is_interactive_shell = Some(is_interactive_shell);
        }
        if !stop_script_walk && summary.script_path.is_none() {
            if is_interactive_shell
                || cur_pid == 1
                || is_infrastructure_parent(snapshot.comm.as_deref(), &snapshot.cmdline)
            {
                stop_script_walk = true;
            } else {
                let cwd = probe.process_cwd(cur_pid);
                let exe = probe.process_exe(cur_pid);
                if let Some(path) =
                    extract_script_path_from_process(&snapshot, cwd.as_deref(), exe.as_deref())
                {
                    summary.script_path = Some(path);
                }
            }
        }
        if summary.harness_ancestor.is_none() {
            summary.harness_ancestor =
                classify_process_harness(snapshot.comm.as_deref(), &snapshot.cmdline);
        }
        if cur_pid == 1 {
            break;
        }
        next_pid = snapshot.ppid;
    }

    if let Some(path) = summary.script_path.as_deref() {
        summary.script_sha256 = probe.file_sha256(Path::new(path));
    }

    summary
}

fn normalized_shell_basename(raw: &str) -> String {
    let base = normalized_exec_basename(raw);
    base.strip_prefix('-').unwrap_or(&base).to_string()
}

fn is_nexus_cli_process(comm: Option<&str>, cmdline: &[String]) -> bool {
    let first_argv = cmdline.first().map(|s| normalized_exec_basename(s));
    let comm_base = comm.map(normalized_exec_basename);
    first_argv.as_deref() == Some("nexus") || comm_base.as_deref() == Some("nexus")
}

fn is_infrastructure_parent(comm: Option<&str>, cmdline: &[String]) -> bool {
    let first_argv = cmdline.first().map(|s| normalized_shell_basename(s));
    let comm_base = comm.map(normalized_shell_basename);
    first_argv
        .as_deref()
        .is_some_and(|b| INFRASTRUCTURE_PARENT_NAMES.contains(&b))
        || comm_base
            .as_deref()
            .is_some_and(|b| INFRASTRUCTURE_PARENT_NAMES.contains(&b))
}

fn is_known_shell(comm: Option<&str>, cmdline: &[String]) -> bool {
    let first_argv = cmdline.first().map(|s| normalized_shell_basename(s));
    let comm_base = comm.map(normalized_shell_basename);
    first_argv
        .as_deref()
        .is_some_and(|b| INTERACTIVE_SHELL_NAMES.contains(&b))
        || comm_base
            .as_deref()
            .is_some_and(|b| INTERACTIVE_SHELL_NAMES.contains(&b))
}

fn is_script_interpreter(basename: &str) -> bool {
    SCRIPT_INTERPRETER_NAMES.contains(&basename) || basename.starts_with("python3")
}

/// True ONLY when a process is an interactive shell session (e.g. `-bash`, `/bin/zsh`, `fish`)
/// with NO `-c`/`--command` flag and NO positional script file argument (T-1225).
pub fn classify_interactive_shell(comm: Option<&str>, cmdline: &[String]) -> bool {
    if !is_known_shell(comm, cmdline) {
        return false;
    }
    if cmdline.is_empty() {
        return false;
    }
    let mut skip_next = false;
    let mut after_double_dash = false;
    for arg in cmdline.iter().skip(1) {
        if skip_next {
            skip_next = false;
            continue;
        }
        if after_double_dash {
            // Any positional argument after `--` is a script path (or `-s` arg), not interactive.
            return false;
        }
        if arg == "--" {
            after_double_dash = true;
            continue;
        }
        if arg == "-c" || arg == "--command" || arg.starts_with("--command=") {
            return false;
        }
        if matches!(
            arg.as_str(),
            "-o" | "+o" | "-O" | "+O" | "--rcfile" | "--init-file"
        ) {
            skip_next = true;
            continue;
        }
        if arg.starts_with("--") {
            continue;
        }
        if (arg.starts_with('-') || arg.starts_with('+')) && arg.len() > 1 {
            // Combined short flags like `-lc` or `-ec` include `c` (non-interactive command).
            if arg.starts_with('-') && arg[1..].contains('c') {
                return false;
            }
            continue;
        }
        // Any non-option positional argument is a script file being executed by the shell.
        return false;
    }
    true
}

fn extract_shell_script_arg(cmdline: &[String]) -> Option<&str> {
    let mut skip_next = false;
    let mut after_double_dash = false;
    for arg in cmdline.iter().skip(1) {
        if skip_next {
            skip_next = false;
            continue;
        }
        if after_double_dash {
            return (!arg.is_empty() && arg != "-").then_some(arg.as_str());
        }
        if arg == "--" {
            after_double_dash = true;
            continue;
        }
        if arg == "-c" || arg == "--command" || arg.starts_with("--command=") {
            return None;
        }
        if matches!(
            arg.as_str(),
            "-o" | "+o" | "-O" | "+O" | "--rcfile" | "--init-file"
        ) {
            skip_next = true;
            continue;
        }
        if arg.starts_with("--") {
            continue;
        }
        if (arg.starts_with('-') || arg.starts_with('+')) && arg.len() > 1 {
            if arg.starts_with('-') && arg[1..].contains('c') {
                return None;
            }
            continue;
        }
        return (!arg.is_empty() && arg != "-").then_some(arg.as_str());
    }
    None
}

fn is_python_interpreter(base: &str) -> bool {
    let lower = base.to_ascii_lowercase();
    lower == "python"
        || lower.starts_with("python3")
        || lower.starts_with("python2")
        || lower == "pypy"
        || lower.starts_with("pypy3")
}

fn extract_interpreter_script_arg(cmdline: &[String], is_python: bool) -> Option<&str> {
    let mut skip_next = false;
    let mut after_double_dash = false;
    for arg in cmdline.iter().skip(1) {
        if skip_next {
            skip_next = false;
            continue;
        }
        if after_double_dash {
            return (!arg.is_empty() && arg != "-").then_some(arg.as_str());
        }
        if arg == "--" {
            after_double_dash = true;
            continue;
        }
        if matches!(arg.as_str(), "-c" | "-e" | "-m" | "--eval" | "--command")
            || (is_python && arg.starts_with("-m") && arg.len() > 2)
        {
            return None;
        }
        if is_python {
            if matches!(arg.as_str(), "-W" | "-X" | "--check-hash-based-pycs") {
                skip_next = true;
                continue;
            }
        } else if matches!(arg.as_str(), "-W" | "-X" | "-r" | "--require" | "-I" | "-f") {
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') && arg.len() > 1 {
            continue;
        }
        return (!arg.is_empty() && arg != "-").then_some(arg.as_str());
    }
    None
}

/// Extract the module name when a Python process is launched via `python -m <module>`,
/// returning `None` for non-Python or non-`-m` invocations.
pub fn extract_python_module_from_process(snapshot: &ProcessSnapshot) -> Option<String> {
    let argv0_base = snapshot.cmdline.first().map(|s| normalized_exec_basename(s));
    let comm_base = snapshot.comm.as_deref().map(normalized_exec_basename);
    let is_py = argv0_base.as_deref().is_some_and(is_python_interpreter)
        || comm_base.as_deref().is_some_and(is_python_interpreter);
    if !is_py {
        return None;
    }
    let mut skip_next = false;
    let mut iter = snapshot.cmdline.iter().skip(1);
    while let Some(arg) = iter.next() {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            return None;
        }
        if arg == "-m" {
            let module = iter.next()?.trim();
            return (!module.is_empty()).then(|| module.to_string());
        }
        if let Some(inline_mod) = arg.strip_prefix("-m") {
            let module = inline_mod.trim();
            return (!module.is_empty()).then(|| module.to_string());
        }
        if matches!(arg.as_str(), "-c") {
            return None;
        }
        if matches!(arg.as_str(), "-W" | "-X" | "--check-hash-based-pycs") {
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') && arg.len() > 1 {
            continue;
        }
        return None;
    }
    None
}

fn resolve_script_candidate(raw: &str, cwd: Option<&Path>) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    let path = Path::new(trimmed);
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else if let Some(dir) = cwd {
        dir.join(path)
    } else {
        return Some(trimmed.to_string());
    };
    let resolved = std::fs::canonicalize(&abs).unwrap_or(abs);
    Some(resolved.to_string_lossy().into_owned())
}

/// Extract the verified script or service executable path from an OS process snapshot (T-1225).
pub fn extract_script_path_from_process(
    snapshot: &ProcessSnapshot,
    cwd: Option<&Path>,
    exe: Option<&Path>,
) -> Option<String> {
    if is_known_shell(snapshot.comm.as_deref(), &snapshot.cmdline) {
        let arg = extract_shell_script_arg(&snapshot.cmdline)?;
        return resolve_script_candidate(arg, cwd);
    }
    // The packaged Node shim execs Lens with the Gateway script as argv[1].
    // Attribute only this script shape. Package, service and digest checks
    // still decide whether this peer can act as the Gateway.
    #[cfg(target_os = "linux")]
    if exe.and_then(Path::file_name).is_some_and(|n| n == "egregore-lens") {
        if let Some(arg) = snapshot.cmdline.get(1).filter(|s| {
            Path::new(s).is_absolute() && Path::new(s).ends_with("scripts/nexus-gateway.mjs")
        }) {
            return resolve_script_candidate(arg, cwd);
        }
    }
    let first_argv_base = snapshot.cmdline.first().map(|s| normalized_exec_basename(s));
    let comm_base = snapshot.comm.as_deref().map(normalized_exec_basename);
    if first_argv_base.as_deref().is_some_and(is_script_interpreter)
        || comm_base.as_deref().is_some_and(is_script_interpreter)
    {
        let is_py = first_argv_base.as_deref().is_some_and(is_python_interpreter)
            || comm_base.as_deref().is_some_and(is_python_interpreter);
        let arg = extract_interpreter_script_arg(&snapshot.cmdline, is_py)?;
        return resolve_script_candidate(arg, cwd);
    }
    if is_infrastructure_parent(snapshot.comm.as_deref(), &snapshot.cmdline)
        || is_nexus_cli_process(snapshot.comm.as_deref(), &snapshot.cmdline)
    {
        return None;
    }
    if let Some(exe_path) = exe {
        if exe_path.is_absolute() {
            return Some(exe_path.to_string_lossy().into_owned());
        }
    }
    snapshot
        .cmdline
        .first()
        .and_then(|raw| resolve_script_candidate(raw, cwd))
}

/// Parse Linux `/proc/<pid>/stat` into `(comm, ppid, ProcessTtyInfo)`.
pub fn parse_proc_stat_fields(stat: &str) -> Option<(String, u32, ProcessTtyInfo)> {
    let open = stat.find('(')?;
    let close = stat.rfind(") ")?;
    if close <= open {
        return None;
    }
    let comm = stat[open + 1..close].to_string();
    let after = stat.get(close + 2..)?;
    let mut fields = after.split_whitespace();
    let _state = fields.next()?; // field 3
    let ppid = fields.next()?.parse::<u32>().ok()?; // field 4
    let pgrp = fields.next()?.parse::<i32>().ok()?; // field 5
    let _session = fields.next()?; // field 6
    let tty_nr = fields.next()?.parse::<i32>().ok()?; // field 7
    let tpgid = fields.next()?.parse::<i32>().ok()?; // field 8
    Some((
        comm,
        ppid,
        ProcessTtyInfo {
            tty_nr,
            pgrp,
            tpgid,
        },
    ))
}

/// Parse Linux `/proc/<pid>/stat` into `(comm, ppid)`.
pub fn parse_proc_stat_comm_and_ppid(stat: &str) -> Option<(String, u32)> {
    let open = stat.find('(')?;
    let close = stat.rfind(") ")?;
    if close <= open {
        return None;
    }
    let comm = stat[open + 1..close].to_string();
    let after = stat.get(close + 2..)?;
    let mut fields = after.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    Some((comm, ppid))
}

/// Extract the innermost non-manager systemd `.service` or `.timer` unit from `/proc/<pid>/cgroup`.
///
/// Interactive desktop terminals under `user@1000.service/app.slice/app-gnome-kitty-10729.scope`
/// return `None` because their innermost unit is a `.scope` (and `user@*.service` is the systemd
/// user manager, not an application service).
pub fn classify_systemd_unit_from_cgroup(cgroup_text: &str) -> Option<String> {
    for line in cgroup_text.lines() {
        let trimmed_line = line.trim();
        if trimmed_line.is_empty() {
            continue;
        }
        let mut parts = trimmed_line.splitn(3, ':');
        let _id = parts.next();
        let _controllers = parts.next();
        let Some(path) = parts.next() else {
            continue;
        };
        for segment in path.split('/').rev() {
            let segment = segment.trim();
            if segment.is_empty() {
                continue;
            }
            if segment.ends_with(".scope") {
                break;
            }
            if (segment.ends_with(".service") || segment.ends_with(".timer"))
                && !segment.starts_with("user@")
            {
                return Some(segment.to_string());
            }
        }
    }
    None
}

/// Parse NUL-delimited `/proc/<pid>/cmdline` bytes into an argument list.
pub fn parse_proc_cmdline(bytes: &[u8]) -> Vec<String> {
    let mut args: Vec<String> = bytes
        .split(|&b| b == 0)
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect();
    while args.last().is_some_and(String::is_empty) {
        args.pop();
    }
    args
}

/// Inspect Linux `/proc/<pid>/cgroup` v1/v2 lines for a managed Nexus agent scope segment.
pub fn classify_managed_scope_from_cgroup(cgroup_text: &str) -> Option<String> {
    for line in cgroup_text.lines() {
        let trimmed_line = line.trim();
        if trimmed_line.is_empty() {
            continue;
        }
        let mut parts = trimmed_line.splitn(3, ':');
        let _id = parts.next();
        let _controllers = parts.next();
        let Some(path) = parts.next() else {
            continue;
        };
        for segment in path.split('/') {
            let segment = segment.trim();
            if segment.is_empty() {
                continue;
            }
            if is_managed_agent_scope_segment(segment) {
                return Some(segment.to_string());
            }
        }
    }
    None
}

/// Classify whether a process (`comm` and `cmdline`) is a known AI harness or `nexus mux-host`.
pub fn classify_process_harness(comm: Option<&str>, cmdline: &[String]) -> Option<String> {
    let first_argv_base = cmdline.first().map(|s| normalized_exec_basename(s));
    let comm_base = comm.map(normalized_exec_basename);

    if first_argv_base.as_deref() == Some("nexus") || comm_base.as_deref() == Some("nexus") {
        if cmdline.get(1).map(|s| s.trim()) == Some("mux-host") {
            return Some("nexus mux-host".to_string());
        }
    }

    if let Some(base) = first_argv_base.as_deref() {
        if DIRECT_HARNESS_NAMES.contains(&base) {
            return Some(base.to_string());
        }
    }
    if let Some(base) = comm_base.as_deref() {
        if DIRECT_HARNESS_NAMES.contains(&base) {
            return Some(base.to_string());
        }
    }

    let launcher = first_argv_base
        .as_deref()
        .filter(|base| is_runtime_launcher(base))
        .or_else(|| comm_base.as_deref().filter(|base| is_runtime_launcher(base)));

    if let Some(launcher) = launcher {
        for target in interpreter_program_targets(launcher, cmdline.get(1..).unwrap_or(&[])) {
            if let Some(harness) = classify_harness_target(target) {
                return Some(harness);
            }
        }
    }

    None
}

fn node_option_takes_value(flag: &str) -> bool {
    matches!(
        flag,
        "-r" | "--require"
            | "--import"
            | "--loader"
            | "--experimental-loader"
            | "-C"
            | "--conditions"
            | "--env-file"
            | "--env-file-if-exists"
            | "--diagnostic-dir"
            | "--heapsnapshot-signal"
            | "--icu-data-dir"
            | "--input-type"
            | "--inspect-publish-uid"
            | "--max-http-header-size"
            | "--openssl-config"
            | "--redirect-warnings"
            | "--report-directory"
            | "--report-filename"
            | "--report-signal"
            | "--title"
            | "--tls-cipher-list"
            | "--trace-event-categories"
            | "--trace-event-file-pattern"
            | "--unhandled-rejections"
            | "--use-largepages"
            | "--v8-pool-size"
            | "--watch-path"
    )
}

fn bun_or_deno_option_takes_value(flag: &str) -> bool {
    matches!(
        flag,
        "-r" | "--preload"
            | "-c"
            | "--config"
            | "--cwd"
            | "--env-file"
            | "--conditions"
            | "--import-map"
            | "--location"
            | "--v8-flags"
    )
}

fn pkg_runner_option_takes_value(launcher: &str, flag: &str) -> bool {
    match launcher {
        "npx" | "pnpx" => matches!(flag, "-c" | "--call" | "--cache" | "--userconfig" | "--prefix"),
        "uvx" => matches!(
            flag,
            "--with"
                | "--with-editable"
                | "--with-requirements"
                | "-p"
                | "--python"
                | "--index-url"
                | "--extra-index-url"
                | "--cache-dir"
                | "--directory"
                | "-C"
                | "--config-file"
        ),
        _ => false,
    }
}

/// Extract the program/script/module target(s) executed by a runtime launcher, stopping at the
/// program target so arguments passed TO that program (e.g. `nexus launch codex` or
/// `nexus msg dm codex`) are never inspected as the process's own identity.
fn interpreter_program_targets<'a>(launcher: &str, args: &'a [String]) -> Vec<&'a str> {
    let mut targets = Vec::new();
    let mut i = 0;

    if matches!(launcher, "node" | "nodejs") {
        while i < args.len() {
            let arg = args[i].as_str();
            if arg == "--" {
                if let Some(script) = args.get(i + 1) {
                    targets.push(script.as_str());
                }
                break;
            }
            if matches!(arg, "-e" | "--eval" | "-p" | "--print") {
                break;
            }
            if node_option_takes_value(arg) {
                i += 2;
                continue;
            }
            if arg.starts_with('-') {
                i += 1;
                continue;
            }
            targets.push(arg);
            break;
        }
        return targets;
    }

    if launcher == "python" || launcher.starts_with("python3") {
        while i < args.len() {
            let arg = args[i].as_str();
            if arg == "--" {
                if let Some(script) = args.get(i + 1) {
                    targets.push(script.as_str());
                }
                break;
            }
            if arg == "-m" {
                if let Some(module) = args.get(i + 1) {
                    targets.push(module.as_str());
                }
                break;
            }
            if arg == "-c" {
                break;
            }
            if matches!(arg, "-W" | "-X" | "--check-hash-based-pycs") {
                i += 2;
                continue;
            }
            if arg.starts_with('-') {
                i += 1;
                continue;
            }
            targets.push(arg);
            break;
        }
        return targets;
    }

    if matches!(launcher, "bun" | "deno") {
        let mut consumed_subcmd = false;
        while i < args.len() {
            let arg = args[i].as_str();
            if arg == "--" {
                if let Some(script) = args.get(i + 1) {
                    targets.push(script.as_str());
                }
                break;
            }
            if matches!(arg, "-e" | "--eval" | "-p" | "--print") {
                break;
            }
            if bun_or_deno_option_takes_value(arg) {
                i += 2;
                continue;
            }
            if arg.starts_with('-') {
                i += 1;
                continue;
            }
            if !consumed_subcmd
                && ((launcher == "bun" && matches!(arg, "run" | "x"))
                    || (launcher == "deno" && arg == "run"))
            {
                consumed_subcmd = true;
                i += 1;
                continue;
            }
            targets.push(arg);
            break;
        }
        return targets;
    }

    if matches!(launcher, "npx" | "pnpx" | "uvx") {
        while i < args.len() {
            let arg = args[i].as_str();
            if arg == "--" {
                if let Some(cmd) = args.get(i + 1) {
                    targets.push(cmd.as_str());
                }
                break;
            }
            if (matches!(launcher, "npx" | "pnpx") && matches!(arg, "-p" | "--package"))
                || (launcher == "uvx" && arg == "--from")
            {
                if let Some(pkg) = args.get(i + 1) {
                    targets.push(pkg.as_str());
                }
                i += 2;
                continue;
            }
            if let Some(pkg) = arg
                .strip_prefix("--package=")
                .or_else(|| arg.strip_prefix("--from="))
            {
                targets.push(pkg);
                i += 1;
                continue;
            }
            if pkg_runner_option_takes_value(launcher, arg) {
                i += 2;
                continue;
            }
            if arg.starts_with('-') {
                i += 1;
                continue;
            }
            targets.push(arg);
            break;
        }
        return targets;
    }

    targets
}

fn classify_harness_target(target: &str) -> Option<String> {
    let lower = target.trim().replace('\\', "/").to_ascii_lowercase();
    if lower.is_empty() {
        return None;
    }
    if lower.contains("@anthropic-ai/claude-code") {
        return Some("claude".to_string());
    }
    if lower.contains("claude-code") {
        return Some("claude-code".to_string());
    }
    if lower.contains("claude-agent-acp") {
        return Some("claude-agent-acp".to_string());
    }
    if lower.contains("codex") {
        return Some("codex".to_string());
    }
    if lower.contains("opencode") {
        return Some("opencode".to_string());
    }
    if lower.contains("antigravity") {
        return Some("antigravity".to_string());
    }
    if lower.contains("hermes") {
        return Some("hermes".to_string());
    }
    if lower.contains("gemini-cli") {
        return Some("gemini".to_string());
    }
    let base = lower.rsplit('/').next().unwrap_or(&lower);
    let stem = base
        .strip_suffix(".exe")
        .or_else(|| base.strip_suffix(".cmd"))
        .or_else(|| base.strip_suffix(".bat"))
        .or_else(|| base.strip_suffix(".mjs"))
        .or_else(|| base.strip_suffix(".cjs"))
        .or_else(|| base.strip_suffix(".js"))
        .or_else(|| base.strip_suffix(".ts"))
        .or_else(|| base.strip_suffix(".py"))
        .unwrap_or(base);
    if DIRECT_HARNESS_NAMES.contains(&stem) {
        return Some(stem.to_string());
    }
    None
}

fn is_runtime_launcher(basename: &str) -> bool {
    matches!(
        basename,
        "node" | "nodejs" | "bun" | "deno" | "npx" | "pnpx" | "uvx" | "python"
    ) || basename.starts_with("python3")
}

fn normalized_exec_basename(raw: &str) -> String {
    let after_slash = raw.rsplit(['/', '\\']).next().unwrap_or(raw);
    let lower = after_slash.trim().to_ascii_lowercase();
    lower.strip_suffix(".exe").unwrap_or(&lower).to_string()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    struct MockProbe {
        euid: Option<u32>,
        procs: HashMap<u32, ProcessSnapshot>,
    }

    impl ProcessProvenanceProbe for MockProbe {
        fn current_euid(&self) -> Option<u32> {
            self.euid
        }

        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            self.procs
                .get(&pid)
                .cloned()
                .ok_or_else(|| format!("missing mock pid {pid}"))
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_launcher_reads_only_the_first_argument() {
        let line = r#""C:\Program Files\node.exe" "C:\Program Files\Δ\worker.mjs" --worker"#;
        let words: Vec<u16> = line.encode_utf16().collect();
        assert_eq!(
            windows_arguments(&words).unwrap()[1],
            std::ffi::OsString::from(r"C:\Program Files\Δ\worker.mjs")
        );
        use std::process::{Command, Stdio};
        let mut child = Command::new("cmd.exe")
            .args(["/D", "/Q"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let first = windows_launcher_script(child.id());
        child.wait().unwrap(); // Closing stdin lets the command interpreter exit.
        assert_eq!(first, Some(PathBuf::from("/D")));
    }

    #[cfg(windows)]
    #[test]
    fn windows_process_query_agrees_with_the_process_list() {
        // This test and every ancestor it can read.
        let mut pid = std::process::id();
        let mut compared = 0;
        while let Ok(listed) = list_windows_process(pid) {
            match query_windows_process(pid) {
                Some(queried) => {
                    assert_eq!(queried, Ok(listed.clone()));
                    compared += 1;
                }
                None => assert!(compared > 0, "own process must be readable"),
            }
            match listed.ppid {
                Some(parent) if parent != 0 && parent != pid => pid = parent,
                _ => break,
            }
        }
        assert!(compared >= 2, "own process and its parent must be readable");
    }

    #[cfg(windows)]
    #[test]
    fn ended_windows_process_is_refused_whatever_its_exit_code() {
        // 259 is the value Windows reports as the exit code of a running process.
        for code in ["0", "259"] {
            let mut child = std::process::Command::new("cmd")
                .args(["/c", "exit", code])
                .spawn()
                .unwrap();
            assert_eq!(child.wait().unwrap().code(), code.parse().ok());
            // `child` keeps a handle open, so the ended process can still be opened and queried.
            assert!(matches!(query_windows_process(child.id()), Some(Err(_))));
            assert!(inspect_os_process(child.id()).is_err());
        }
    }

    #[cfg(windows)]
    #[test]
    fn failed_query_of_an_opened_windows_process_is_refused() {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE};
        let pid = std::process::id();
        // This handle opens but may not be queried.
        let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
        assert!(!handle.is_null());
        assert!(read_open_windows_process(handle, pid).is_err());
        unsafe { CloseHandle(handle) };
    }

    #[test]
    fn cgroup_classifier_rejects_managed_agent_scopes_and_allows_gateway_and_terminals() {
        assert_eq!(
            classify_managed_scope_from_cgroup(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mux-s_triage-1538-5.scope\n"
            )
            .as_deref(),
            Some("nexus-mux-s_triage-1538-5.scope")
        );
        for prefix in [
            "nexus-codex-s_1-100-1.scope",
            "nexus-opencode-s_2-200-1.scope",
            "nexus-hermes-s_3-300-1.scope",
            "nexus-agent-s_4-400-1.scope",
        ] {
            let cgroup_entry = format!("12:memory:/user.slice/app.slice/{prefix}\n");
            assert_eq!(
                classify_managed_scope_from_cgroup(&cgroup_entry).as_deref(),
                Some(prefix)
            );
        }

        for allowed in [
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n",
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n",
            "0::/user.slice/user-1000.slice/session-2.scope\n",
            "0::/system.slice/buildbox-runner.service\n",
        ] {
            assert_eq!(classify_managed_scope_from_cgroup(allowed), None, "{allowed}");
        }
    }

    #[test]
    fn proc_stat_and_cmdline_parsing_handles_spaces_in_comm() {
        let stat = "4210 (Web Content (1)) S 1414 4210 1414 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 12345 0 0";
        assert_eq!(
            parse_proc_stat_comm_and_ppid(stat),
            Some(("Web Content (1)".to_string(), 1414))
        );
        assert_eq!(
            parse_proc_cmdline(b"/usr/local/bin/nexus\0whoami\0\0"),
            vec!["/usr/local/bin/nexus".to_string(), "whoami".to_string()]
        );
    }

    #[test]
    fn process_harness_classifier_matches_harnesses_and_mux_host_only() {
        assert_eq!(
            classify_process_harness(Some("claude"), &["/usr/bin/claude".into()]).as_deref(),
            Some("claude")
        );
        assert_eq!(
            classify_process_harness(Some("Codex.exe"), &[]).as_deref(),
            Some("codex")
        );
        assert_eq!(
            classify_process_harness(
                Some("node"),
                &[
                    "node".into(),
                    "/home/user/.npm/_npx/123/node_modules/@anthropic-ai/claude-code/cli.js".into(),
                ],
            )
            .as_deref(),
            Some("claude")
        );
        assert_eq!(
            classify_process_harness(
                Some("python3.12"),
                &["python3".into(), "-m".into(), "hermes_agent".into()],
            )
            .as_deref(),
            Some("hermes")
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "mux-host".into(), "--spec".into(), "/tmp/s.json".into()],
            )
            .as_deref(),
            Some("nexus mux-host")
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "whoami".into()],
            ),
            None
        );
        assert_eq!(
            classify_process_harness(
                Some("nexus"),
                &["nexus".into(), "daemon".into(), "run".into()],
            ),
            None
        );
    }

    #[test]
    fn interpreter_classifier_checks_script_target_not_later_arguments() {
        // Operator running npm-installed nexus CLI with harness names in later arguments
        // (including an agent merely named "codex") must NOT be classified as a harness.
        for (comm, cmdline) in [
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "launch",
                    "--name",
                    "hl-codex",
                    "codex",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "msg",
                    "dm",
                    "hl-codex",
                    "hello",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "msg",
                    "dm",
                    "codex",
                    "hello",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "launch",
                    "antigravity",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "launch",
                    "opencode",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "launch",
                    "hermes",
                ],
            ),
            (
                "node",
                vec![
                    "node",
                    "--require",
                    "/tmp/preload.js",
                    "/usr/local/lib/node_modules/@egregore/nexus/bin/nexus.mjs",
                    "msg",
                    "dm",
                    "codex",
                ],
            ),
            (
                "node.exe",
                vec![
                    r"C:\Program Files\nodejs\node.exe",
                    r"C:\Users\operator\AppData\Roaming\npm\node_modules\@egregore\nexus\bin\nexus.mjs",
                    "launch",
                    "codex",
                ],
            ),
            (
                "python3",
                vec!["python3", "-u", "/usr/local/bin/helper.py", "--agent", "codex"],
            ),
        ] {
            let owned: Vec<String> = cmdline.into_iter().map(String::from).collect();
            assert_eq!(
                classify_process_harness(Some(comm), &owned),
                None,
                "operator command must not be classified as a harness: {owned:?}"
            );
        }

        // Real harnesses — native and interpreter-hosted, Linux and Windows, including
        // interpreter options before the script — MUST remain classified as harnesses.
        for (comm, cmdline, expected) in [
            ("claude", vec!["/usr/bin/claude"], "claude"),
            ("codex.exe", vec![r"C:\Tools\codex.exe"], "codex"),
            ("agy.exe", vec![r"C:\Tools\agy.exe"], "agy"),
            ("opencode", vec!["/usr/local/bin/opencode"], "opencode"),
            ("hermes", vec!["/usr/local/bin/hermes"], "hermes"),
            (
                "node",
                vec![
                    "node",
                    "--require",
                    "/tmp/preload.js",
                    "/opt/node_modules/@anthropic-ai/claude-code/cli.js",
                    "--print",
                ],
                "claude",
            ),
            (
                "node",
                vec![
                    "node",
                    "-r",
                    "./shim.js",
                    "/opt/node_modules/@openai/codex/bin/codex.js",
                    "exec",
                ],
                "codex",
            ),
            (
                "node.exe",
                vec![
                    r"C:\Program Files\nodejs\node.exe",
                    r"C:\Users\operator\AppData\Roaming\npm\node_modules\@anthropic-ai\claude-code\cli.js",
                ],
                "claude",
            ),
            (
                "node.exe",
                vec![
                    r"C:\Program Files\nodejs\node.exe",
                    r"C:\Users\operator\AppData\Roaming\npm\node_modules\@openai\codex\bin\codex.js",
                ],
                "codex",
            ),
            (
                "node",
                vec![
                    "node",
                    "/usr/local/lib/node_modules/@google/gemini-cli/dist/index.js",
                ],
                "gemini",
            ),
            (
                "node",
                vec!["node", "/usr/local/lib/node_modules/opencode/bin/opencode.js"],
                "opencode",
            ),
            (
                "node",
                vec!["node", "/opt/antigravity/bin/cli.js"],
                "antigravity",
            ),
            (
                "python3.12",
                vec!["python3", "-u", "-W", "ignore", "-m", "hermes_agent", "--serve"],
                "hermes",
            ),
            ("npx", vec!["npx", "-y", "@openai/codex", "--help"], "codex"),
            (
                "uvx",
                vec!["uvx", "--from", "hermes-agent", "hermes", "--help"],
                "hermes",
            ),
        ] {
            let owned: Vec<String> = cmdline.into_iter().map(String::from).collect();
            assert_eq!(
                classify_process_harness(Some(comm), &owned).as_deref(),
                Some(expected),
                "real harness must be classified as {expected}: {owned:?}"
            );
        }
    }

    #[test]
    fn ancestry_walk_denies_harness_in_kitty_and_allows_clean_terminal_chain() {
        let mut procs = HashMap::new();
        procs.insert(
            1,
            ProcessSnapshot {
                pid: 1,
                ppid: Some(0),
                comm: Some("systemd".into()),
                cmdline: vec!["/sbin/init".into()],
                cgroup_text: Some("0::/init.scope\n".into()),
            },
        );
        procs.insert(
            100,
            ProcessSnapshot {
                pid: 100,
                ppid: Some(1),
                comm: Some("kitty".into()),
                cmdline: vec!["/usr/bin/kitty".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            101,
            ProcessSnapshot {
                pid: 101,
                ppid: Some(100),
                comm: Some("tmux".into()),
                cmdline: vec!["tmux".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            102,
            ProcessSnapshot {
                pid: 102,
                ppid: Some(101),
                comm: Some("zsh".into()),
                cmdline: vec!["-zsh".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            103,
            ProcessSnapshot {
                pid: 103,
                ppid: Some(102),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            200,
            ProcessSnapshot {
                pid: 200,
                ppid: Some(102),
                comm: Some("claude".into()),
                cmdline: vec!["claude".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            201,
            ProcessSnapshot {
                pid: 201,
                ppid: Some(200),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/app-gnome-kitty-10729.scope\n".into()),
            },
        );
        procs.insert(
            300,
            ProcessSnapshot {
                pid: 300,
                ppid: Some(1),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "whoami".into()],
                cgroup_text: Some("0::/user.slice/app.slice/nexus-mux-s_triage-1538-5.scope\n".into()),
            },
        );

        let probe = MockProbe {
            euid: Some(1000),
            procs,
        };

        assert_eq!(
            verify_operator_provenance_with_probe(
                &PeerProvenance::UnixSocket {
                    pid: Some(103),
                    uid: Some(1000),
                },
                &probe,
            ),
            Ok(())
        );

        let denied_harness = verify_operator_provenance_with_probe(
            &PeerProvenance::UnixSocket {
                pid: Some(201),
                uid: Some(1000),
            },
            &probe,
        )
        .unwrap_err();
        assert_eq!(
            denied_harness,
            OperatorDeniedReason::HarnessAncestor("claude".into())
        );
        assert!(denied_harness.message().contains("nexus adopt"));

        let denied_scope = verify_operator_provenance_with_probe(
            &PeerProvenance::UnixSocket {
                pid: Some(300),
                uid: Some(1000),
            },
            &probe,
        )
        .unwrap_err();
        assert_eq!(
            denied_scope,
            OperatorDeniedReason::ManagedAgentScope("nexus-mux-s_triage-1538-5.scope".into())
        );

        assert_eq!(
            verify_operator_provenance_with_probe(&PeerProvenance::Missing, &probe),
            Err(OperatorDeniedReason::MissingPeerProvenance)
        );
        assert_eq!(
            verify_operator_provenance_with_probe(
                &PeerProvenance::UnixSocket {
                    pid: Some(103),
                    uid: Some(1001),
                },
                &probe,
            ),
            Err(OperatorDeniedReason::PeerUidMismatch {
                peer_uid: 1001,
                daemon_uid: 1000,
            })
        );
    }

    #[test]
    fn ancestry_walk_guards_against_cycles() {
        let mut procs = HashMap::new();
        procs.insert(
            50,
            ProcessSnapshot {
                pid: 50,
                ppid: Some(51),
                comm: Some("zsh".into()),
                cmdline: vec!["zsh".into()],
                cgroup_text: Some("0::/user.slice/session-1.scope\n".into()),
            },
        );
        procs.insert(
            51,
            ProcessSnapshot {
                pid: 51,
                ppid: Some(50),
                comm: Some("tmux".into()),
                cmdline: vec!["tmux".into()],
                cgroup_text: Some("0::/user.slice/session-1.scope\n".into()),
            },
        );
        let probe = MockProbe {
            euid: Some(1000),
            procs,
        };
        assert_eq!(
            verify_pid_operator_eligibility_with_probe(50, &probe),
            Ok(())
        );
    }

    #[test]
    fn compute_file_sha256_streams_enforces_cap_and_refreshes_on_change() {
        use std::io::Write as _;
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().expect("tempdir");
        let file_path = dir.path().join("bin");
        let first = b"first-binary-payload";
        std::fs::write(&file_path, first).expect("write first");
        let expected_first: String = Sha256::digest(first)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let reads_before = TEST_FILE_HASH_READS.load(Ordering::SeqCst);
        assert_eq!(compute_file_sha256(&file_path), Some(expected_first.clone()));
        let reads_after_first = TEST_FILE_HASH_READS.load(Ordering::SeqCst);
        assert_eq!(reads_after_first - reads_before, 1);

        // Cache hit on unchanged file must perform zero additional reads.
        assert_eq!(compute_file_sha256(&file_path), Some(expected_first.clone()));
        #[cfg(unix)]
        assert_eq!(TEST_FILE_HASH_READS.load(Ordering::SeqCst), reads_after_first);

        // Over-cap file returns None instead of allocating/reading.
        assert_eq!(compute_file_sha256_with_cap(&file_path, 4), None);

        // Same-length edit must invalidate the cache, produce the new digest, and cause
        // `verify_peer_system_fingerprint` to refuse the changed binary/script.
        let peer_exe = PeerCredentialsSummary {
            pid: None,
            uid: None,
            exe: Some(file_path.to_string_lossy().into_owned()),
            comm: None,
            systemd_unit: None,
            cgroup_scope: None,
            harness_ancestor: None,
            has_tty: None,
            is_foreground_tty: None,
            parent_pid: None,
            parent_comm: None,
            parent_is_interactive_shell: None,
            script_path: None,
            script_sha256: None,
            ancestry_pids: Vec::new(),
        };
        let empty_probe = MockProbe {
            euid: Some(1000),
            procs: Default::default(),
        };
        assert_eq!(
            crate::daemon::process_identity::verify_peer_system_fingerprint(
                &file_path.to_string_lossy(),
                &expected_first,
                &peer_exe,
                &empty_probe,
            ),
            crate::daemon::process_identity::SystemFingerprintVerification::Matched,
        );
        std::thread::sleep(std::time::Duration::from_millis(15));
        let same_len = b"OTHER-binary-payload";
        assert_eq!(same_len.len(), first.len());
        std::fs::write(&file_path, same_len).expect("write same-len edit");
        let expected_same_len: String = Sha256::digest(same_len)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(compute_file_sha256(&file_path), Some(expected_same_len));
        #[cfg(unix)]
        assert_eq!(TEST_FILE_HASH_READS.load(Ordering::SeqCst), reads_after_first + 1);
        assert_eq!(
            crate::daemon::process_identity::verify_peer_system_fingerprint(
                &file_path.to_string_lossy(),
                &expected_first,
                &peer_exe,
                &empty_probe,
            ),
            crate::daemon::process_identity::SystemFingerprintVerification::Mismatch {
                reason: "peer_sha256_mismatch",
            },
        );

        // Modified length invalidates cache as well.
        std::thread::sleep(std::time::Duration::from_millis(15));
        let second = b"second-binary-payload-updated";
        std::fs::write(&file_path, second).expect("write second");
        let expected_second: String = Sha256::digest(second)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(compute_file_sha256(&file_path), Some(expected_second));

        // >64 MiB fixture (exceeds prior 64 MiB and 16 MiB caps) hashes cleanly and caches.
        let large_path = dir.path().join("large-bin");
        let chunk = vec![0x5a_u8; 1024 * 1024];
        let mut expected_hasher = Sha256::new();
        {
            let mut f = std::fs::File::create(&large_path).expect("create large");
            for _ in 0..65 {
                f.write_all(&chunk).expect("write chunk");
                expected_hasher.update(&chunk);
            }
            f.flush().expect("flush large");
        }
        let expected_large: String = expected_hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let reads_before_large = TEST_FILE_HASH_READS.load(Ordering::SeqCst);
        assert_eq!(compute_file_sha256(&large_path), Some(expected_large.clone()));
        assert_eq!(compute_file_sha256(&large_path), Some(expected_large));
        #[cfg(unix)]
        assert_eq!(TEST_FILE_HASH_READS.load(Ordering::SeqCst), reads_before_large + 1);

        // Symlinks and FIFOs are rejected without blocking on Unix.
        #[cfg(unix)]
        {
            let link_path = dir.path().join("bin-link");
            std::os::unix::fs::symlink(&file_path, &link_path).expect("symlink");
            assert_eq!(compute_file_sha256(&link_path), None);

            let fifo_path = dir.path().join("bin-fifo");
            let c_fifo = std::ffi::CString::new(fifo_path.to_string_lossy().as_bytes()).unwrap();
            let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo failed");
            assert_eq!(compute_file_sha256(&fifo_path), None);
        }
    }

    #[test]
    fn os_process_exe_resolves_current_process_binary() {
        let probe = OsProcessProvenanceProbe;
        assert_eq!(probe.process_exe(0), None);
        let expected = std::fs::canonicalize(std::env::current_exe().expect("current_exe"))
            .expect("canonicalize current_exe");
        let observed = probe
            .process_exe(std::process::id())
            .expect("process_exe should resolve current process");
        let observed_canon = std::fs::canonicalize(&observed).expect("canonicalize observed exe");
        assert_eq!(observed_canon, expected);
    }
}
