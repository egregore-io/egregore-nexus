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
    #[cfg(not(target_os = "linux"))]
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
#[cfg(target_os = "linux")]
pub fn process_identity_for_pid(pid: u32) -> Option<ProcessIdentity> {
    match probe_process_identity(pid) {
        ProcessIdentityProbe::Found(ident) => Some(ident),
        ProcessIdentityProbe::NotFound | ProcessIdentityProbe::Unavailable(_) => None,
    }
}

/// Read the current process identity (process group, start time, and liveness) for `pid`.
#[cfg(not(target_os = "linux"))]
pub fn process_identity_for_pid(pid: u32) -> Option<ProcessIdentity> {
    runtime_process_ids_for_pid(pid).map(|ids| ProcessIdentity {
        ids,
        start_time_ticks: None,
        is_live: true,
    })
}

/// Return whether `pid` refers to a currently live OS process.
///
/// - On Unix: `kill(pid, 0) == 0 || errno == EPERM`.
/// - On Windows: `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` + `GetExitCodeProcess == STILL_ACTIVE`.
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
        if runtime_process_ids_for_pid(pid).is_some() {
            return true;
        }
        // Mirror Unix EPERM: ERROR_ACCESS_DENIED (5) from OpenProcess means a live
        // elevated or other-user process exists at this PID.
        std::io::Error::last_os_error().raw_os_error() == Some(5)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

/// Read the current process ids for `pid`.
#[cfg(windows)]
pub fn runtime_process_ids_for_pid(pid: u32) -> Option<RuntimeProcessIds> {
    use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };

    // SAFETY: OpenProcess is called with a non-inheritable, query-only handle. The handle is
    // checked for null, passed to GetExitCodeProcess, and closed exactly once before returning.
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return None;
    }
    let mut exit_code = 0;
    // SAFETY: `handle` is valid and `exit_code` points to writable stack storage.
    let queried = unsafe { GetExitCodeProcess(handle, &mut exit_code) } != 0;
    // SAFETY: `handle` was returned by OpenProcess and has not been closed yet.
    unsafe {
        CloseHandle(handle);
    }
    if !queried || exit_code != STILL_ACTIVE as u32 {
        return None;
    }
    Some(RuntimeProcessIds {
        os_pid: pid,
        // Windows has no POSIX process-group id. The root PID is the stable tree token used by
        // the Windows supervisor, which owns and terminates the direct child handle.
        os_pgid: pid,
    })
}

/// Read the current process ids for `pid`.
#[cfg(not(any(target_os = "linux", windows)))]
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
        use windows_sys::Win32::Foundation::{CloseHandle, FILETIME};
        use windows_sys::Win32::System::Threading::{
            GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        // SAFETY: OpenProcess with query-only access; handle is checked and closed exactly once.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return None;
        }
        let zero = || FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        };
        let (mut creation, mut exit, mut kernel, mut user) = (zero(), zero(), zero(), zero());
        let ok =
            unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) }
                != 0;
        unsafe {
            CloseHandle(handle);
        }
        if !ok {
            return None;
        }
        let to_u64 = |ft: FILETIME| ((ft.dwHighDateTime as u64) << 32) | (ft.dwLowDateTime as u64);
        Some(to_u64(kernel).saturating_add(to_u64(user)))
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

    #[test]
    fn is_pid_alive_checks_real_process_status() {
        assert!(!is_pid_alive(0));
        assert!(is_pid_alive(std::process::id()));
        assert!(!is_pid_alive(u32::MAX));
    }
}
