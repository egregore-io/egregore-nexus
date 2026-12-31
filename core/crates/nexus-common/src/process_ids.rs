//! OS process-id helpers shared by launchers and the store.
//!
//! Runtime rows persist the root process PID and process-group id so operator/debug tooling can see
//! which OS process tree Nexus spawned and stop paths can target the same process group.

/// Durable OS process ids for a launched runtime process group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeProcessIds {
    pub os_pid: u32,
    pub os_pgid: u32,
}

/// Process-group and start-time identity for an observed OS process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub ids: RuntimeProcessIds,
    /// Kernel start time, comparable only on the same host and platform.
    /// Linux uses ticks since boot, Windows uses creation FILETIME and macOS uses Unix microseconds.
    pub start_time_ticks: Option<u64>,
    pub is_live: bool,
}

/// Typed three-state result of probing an OS process identity.
///
/// Distinguishes positive kernel disappearance (`NotFound`) from read, parse,
/// or platform-support uncertainty (`Unavailable`) so callers never treat
/// an unreadable or unsupported probe as proof of process death.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessIdentityProbe {
    Found(ProcessIdentity),
    NotFound,
    Unavailable(String),
}

impl RuntimeProcessIds {
    /// Build process ids only when both stored columns are present and in range.
    pub fn from_parts(os_pid: Option<i64>, os_pgid: Option<i64>) -> Option<Self> {
        Some(Self {
            os_pid: u32::try_from(os_pid?).ok()?,
            os_pgid: u32::try_from(os_pgid?).ok()?,
        })
    }
}

/// Probe the OS process identity for `pid`, separating positive absence from
/// read, parse, or platform-support uncertainty.
pub fn probe_process_identity(pid: u32) -> ProcessIdentityProbe {
    if pid == 0 {
        return ProcessIdentityProbe::Unavailable("pid 0 is invalid".to_string());
    }
    #[cfg(target_os = "linux")]
    {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(stat) => match parse_linux_proc_stat_identity(&stat, pid) {
                Some(ident) => ProcessIdentityProbe::Found(ident),
                None => ProcessIdentityProbe::Unavailable(format!("malformed /proc/{pid}/stat")),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => ProcessIdentityProbe::NotFound,
            Err(e) => ProcessIdentityProbe::Unavailable(format!("read /proc/{pid}/stat: {e}")),
        }
    }
    #[cfg(any(windows, target_os = "macos"))]
    {
        native_process_identity(pid)
    }
    #[cfg(not(any(target_os = "linux", windows, target_os = "macos")))]
    {
        ProcessIdentityProbe::Unavailable(
            "process identity probe unsupported on this platform".to_string(),
        )
    }
}

/// Read the current process ids for `pid`.
#[cfg(target_os = "linux")]
pub fn runtime_process_ids_for_pid(pid: u32) -> Option<RuntimeProcessIds> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_linux_proc_stat_process_ids(&stat, pid)
}

/// Read the current process identity (process group, start time, and liveness) for `pid`.
pub fn process_identity_for_pid(pid: u32) -> Option<ProcessIdentity> {
    match probe_process_identity(pid) {
        ProcessIdentityProbe::Found(ident) => Some(ident),
        ProcessIdentityProbe::NotFound | ProcessIdentityProbe::Unavailable(_) => None,
    }
}

#[cfg(windows)]
fn windows_process_times(
    handle: windows_sys::Win32::Foundation::HANDLE,
) -> std::io::Result<(u64, u64)> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::GetProcessTimes;

    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: both callers keep the process handle open and all outputs are separate FILETIMEs.
    if unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let ticks = |ft: FILETIME| (u64::from(ft.dwHighDateTime) << 32) | u64::from(ft.dwLowDateTime);
    Ok((ticks(creation), ticks(kernel).saturating_add(ticks(user))))
}

#[cfg(windows)]
fn open_windows_process(pid: u32) -> std::io::Result<std::os::windows::io::OwnedHandle> {
    use std::os::windows::io::{FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    };
    // SAFETY: non-inheritable handle with query and wait access only.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: OpenProcess transferred a unique, non-null handle to us.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

#[cfg(windows)]
fn windows_process_live(handle: &std::os::windows::io::OwnedHandle) -> Option<bool> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
    use windows_sys::Win32::System::Threading::WaitForSingleObject;

    // SAFETY: poll the borrowed process handle without blocking. A process can exit
    // with code STILL_ACTIVE, so only the wait state decides liveness.
    match unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) } {
        WAIT_TIMEOUT => Some(true),
        WAIT_OBJECT_0 => Some(false),
        _ => None,
    }
}

#[cfg(windows)]
fn native_process_identity(pid: u32) -> ProcessIdentityProbe {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::ERROR_INVALID_PARAMETER;
    let handle = match open_windows_process(pid) {
        Ok(handle) => handle,
        Err(err) if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) => {
            return ProcessIdentityProbe::NotFound;
        }
        Err(err) => return ProcessIdentityProbe::Unavailable(err.to_string()),
    };
    let start = match windows_process_times(handle.as_raw_handle()) {
        Ok((start, _)) if start != 0 => start,
        Ok(_) => return ProcessIdentityProbe::Unavailable("missing process creation time".into()),
        Err(err) => return ProcessIdentityProbe::Unavailable(err.to_string()),
    };
    let Some(is_live) = windows_process_live(&handle) else {
        return ProcessIdentityProbe::Unavailable("process wait failed".into());
    };
    ProcessIdentityProbe::Found(ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: pid,
            os_pgid: pid,
        },
        start_time_ticks: Some(start),
        is_live,
    })
}

#[cfg(target_os = "macos")]
fn native_process_identity(pid: u32) -> ProcessIdentityProbe {
    let Ok(raw_pid) = i32::try_from(pid) else {
        return ProcessIdentityProbe::Unavailable("invalid process id".into());
    };
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: __error points to this thread's errno. Clear stale errors before
    // probing so only this call can confirm that the PID is gone. The flavor
    // selects proc_bsdinfo and the writable buffer has exactly that size.
    let count = unsafe {
        *libc::__error() = 0;
        libc::proc_pidinfo(
            raw_pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if count <= 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
        return ProcessIdentityProbe::NotFound;
    }
    if count != size {
        return ProcessIdentityProbe::Unavailable("incomplete process information".into());
    }
    // SAFETY: the kernel returned a complete BSD record.
    let info = unsafe { info.assume_init() };
    let start = info
        .pbi_start_tvsec
        .checked_mul(1_000_000)
        .and_then(|seconds| seconds.checked_add(info.pbi_start_tvusec));
    let Some(start) = start.filter(|&value| value > 0 && info.pbi_start_tvusec < 1_000_000) else {
        return ProcessIdentityProbe::Unavailable("invalid process start time".into());
    };
    if info.pbi_pid != pid || info.pbi_pgid == 0 {
        return ProcessIdentityProbe::Unavailable("invalid process identity".into());
    }
    let is_live = match info.pbi_status {
        libc::SRUN | libc::SSLEEP | libc::SSTOP => true,
        libc::SZOMB => false,
        _ => return ProcessIdentityProbe::Unavailable("unknown process status".into()),
    };
    ProcessIdentityProbe::Found(ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: pid,
            os_pgid: info.pbi_pgid,
        },
        start_time_ticks: Some(start),
        is_live,
    })
}

/// Return whether `pid` refers to a currently live OS process.
///
/// - On Unix: `kill(pid, 0) == 0 || errno == EPERM`.
/// - On Windows: poll a process handle, treating access denied like Unix EPERM.
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        if raw_pid <= 0 {
            return false;
        }
        // SAFETY: signal 0 checks process existence without delivering a signal.
        let rc = unsafe { libc::kill(raw_pid, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;
        match open_windows_process(pid) {
            Ok(handle) => windows_process_live(&handle) == Some(true),
            // Existence only. Access denied never proves a process identity.
            Err(err) => err.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

/// Read the current process ids for a live process.
#[cfg(any(windows, target_os = "macos"))]
pub fn runtime_process_ids_for_pid(pid: u32) -> Option<RuntimeProcessIds> {
    process_identity_for_pid(pid)
        .filter(|identity| identity.is_live)
        .map(|identity| identity.ids)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn runtime_process_ids_for_pid(_pid: u32) -> Option<RuntimeProcessIds> {
    None
}

#[cfg(target_os = "linux")]
fn linux_proc_stat_fields(stat: &str) -> Option<Vec<&str>> {
    let close = stat.rfind(") ")?;
    let after = stat.get(close + 2..)?;
    Some(after.split_whitespace().collect())
}

/// Parse Linux `/proc/<pid>/stat` into a PID/PGID tuple (retaining zombie roots for group cleanup).
#[cfg(target_os = "linux")]
pub fn parse_linux_proc_stat_process_ids(stat: &str, pid: u32) -> Option<RuntimeProcessIds> {
    let fields = linux_proc_stat_fields(stat)?;
    // Field 5 (`pgrp`) is fields[2] because fields[0] is field 3 (`state`).
    let os_pgid = fields.get(2)?.parse::<u32>().ok()?;
    Some(RuntimeProcessIds {
        os_pid: pid,
        os_pgid,
    })
}

/// Parse Linux `/proc/<pid>/stat` into a full [`ProcessIdentity`] with start-time generation and liveness.
#[cfg(target_os = "linux")]
pub fn parse_linux_proc_stat_identity(stat: &str, pid: u32) -> Option<ProcessIdentity> {
    let fields = linux_proc_stat_fields(stat)?;
    // Field 3 (`state`) is fields[0], field 5 (`pgrp`) is fields[2], field 22 (`starttime`) is fields[19].
    let state = *fields.first()?;
    let os_pgid = fields.get(2)?.parse::<u32>().ok()?;
    let start_time_ticks = fields.get(19)?.parse::<u64>().ok()?;
    let is_live = !matches!(state, "Z" | "X" | "x");
    Some(ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: pid,
            os_pgid,
        },
        start_time_ticks: Some(start_time_ticks),
        is_live,
    })
}

/// Kernel evidence for a daemon child. No credentials or complete environment are retained.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RuntimeOwner {
    pub home: std::path::PathBuf,
    pub pid: u32,
    pub pgid: u32,
    pub start_ticks: u64,
    pub boot_id: String,
    pub cgroup: String,
}

impl RuntimeOwner {
    #[cfg(target_os = "linux")]
    pub fn observe(
        ids: RuntimeProcessIds,
        home: &std::path::Path,
        registering: bool,
    ) -> Option<Self> {
        use std::os::unix::ffi::OsStrExt;
        let pid = ids.os_pid;
        if pid <= 1 || pid == std::process::id() || ids.os_pgid != pid {
            return None;
        }
        let first = process_identity_for_pid(pid)?;
        if first.ids != ids || !first.is_live {
            return None;
        }
        let proc = std::path::PathBuf::from(format!("/proc/{pid}"));
        if registering {
            let stat = std::fs::read_to_string(proc.join("stat")).ok()?;
            let parent = stat
                .rsplit_once(") ")?
                .1
                .split_whitespace()
                .nth(1)?
                .parse::<u32>()
                .ok()?;
            if parent != std::process::id() {
                return None;
            }
        }
        let home = home.canonicalize().ok()?;
        let env = std::fs::read(proc.join("environ")).ok()?;
        let mut homes = env
            .split(|b| *b == 0)
            .filter_map(|e| e.strip_prefix(b"NEXUS_HOME="));
        let child = std::path::Path::new(std::ffi::OsStr::from_bytes(homes.next()?));
        if !child.is_absolute() || child.canonicalize().ok()? != home || homes.next().is_some() {
            return None;
        }
        let cgroup = std::fs::read_to_string(proc.join("cgroup")).ok()?;
        let boot_id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()?
            .trim()
            .to_owned();
        if cgroup.trim().is_empty() || boot_id.is_empty() || first != process_identity_for_pid(pid)?
        {
            return None;
        }
        Some(Self {
            home,
            pid,
            pgid: ids.os_pgid,
            start_ticks: first.start_time_ticks?,
            boot_id,
            cgroup,
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn observe(_: RuntimeProcessIds, _: &std::path::Path, _: bool) -> Option<Self> {
        None
    }
}

/// Read cumulative OS CPU time ticks for `pid` (`utime + stime` on Linux, `kernel + user`
/// 100 ns ticks on Windows) so launchers can distinguish an active slow child from a hung one.
pub fn process_cpu_ticks(pid: u32) -> Option<u64> {
    if pid == 0 {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let fields = linux_proc_stat_fields(&stat)?;
        // Field 14 (`utime`) is fields[11], field 15 (`stime`) is fields[12].
        let utime = fields.get(11)?.parse::<u64>().ok()?;
        let stime = fields.get(12)?.parse::<u64>().ok()?;
        Some(utime.saturating_add(stime))
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        // SAFETY: non-inheritable query handle, checked before taking ownership.
        let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if raw.is_null() {
            return None;
        }
        // SAFETY: the non-null handle is uniquely owned and closed on drop.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        windows_process_times(handle.as_raw_handle())
            .ok()
            .map(|(_, cpu)| cpu)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = pid;
        None
    }
}

#[cfg(test)]
mod pid_liveness_tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn live_process_has_a_stable_nonzero_start_time() {
        let pid = std::process::id();
        let first = process_identity_for_pid(pid).expect("current process identity");
        assert_eq!(first.ids.os_pid, pid);
        assert!(first.is_live);
        assert!(first.start_time_ticks.is_some_and(|ticks| ticks > 0));
        assert_eq!(
            probe_process_identity(pid),
            ProcessIdentityProbe::Found(first)
        );
        assert_eq!(process_identity_for_pid(pid), Some(first));
        assert!(process_identity_for_pid(0).is_none());
        assert!(process_identity_for_pid(u32::MAX).is_none());
    }

    #[test]
    fn is_pid_alive_checks_real_process_status() {
        assert!(!is_pid_alive(0));
        assert!(is_pid_alive(std::process::id()));
        assert!(!is_pid_alive(u32::MAX));
    }
}
