//! Linux kernel session keyring isolation for daemon-spawned agent subtrees.
//!
//! Spawning a child process inside `CommandExt::pre_exec` with
//! [`isolate_child_session_keyring_for_pre_exec`] moves the child into a fresh anonymous
//! `_ses` keyring via `SYS_keyctl(KEYCTL_JOIN_SESSION_KEYRING, NULL)`, preventing spawned
//! agent trees from reading any credentials placed in the parent/daemon session keyring.

/// Create and join a fresh anonymous Linux session keyring (`_ses`) for the current process.
///
/// Safe to call inside `CommandExt::pre_exec` on Linux because it issues a single raw
/// `SYS_keyctl` syscall with no heap allocations or locks.
#[cfg(target_os = "linux")]
pub fn join_anonymous_session_keyring() -> std::io::Result<i32> {
    const KEYCTL_JOIN_SESSION_KEYRING: libc::c_long = 1;
    // SAFETY: `SYS_keyctl(KEYCTL_JOIN_SESSION_KEYRING, NULL)` is async-signal-safe and
    // creates/joins a fresh empty anonymous session keyring for the calling process.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_JOIN_SESSION_KEYRING,
            0usize,
            0usize,
            0usize,
            0usize,
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(rc as i32)
}

/// Async-signal-safe session keyring isolation helper for `CommandExt::pre_exec`.
///
/// Ignores `ENOSYS` and `EPERM` so heavily restricted seccomp containers that block `keyctl`
/// do not fail to spawn child processes, while still isolating standard Linux/systemd hosts.
#[cfg(target_os = "linux")]
pub fn isolate_child_session_keyring_for_pre_exec() -> std::io::Result<()> {
    match join_anonymous_session_keyring() {
        Ok(_) => Ok(()),
        Err(err) if matches!(err.raw_os_error(), Some(libc::ENOSYS) | Some(libc::EPERM)) => {
            Ok(())
        }
        Err(err) => Err(err),
    }
}

/// No-op session keyring isolation helper on non-Linux platforms.
#[cfg(not(target_os = "linux"))]
pub fn isolate_child_session_keyring_for_pre_exec() -> std::io::Result<()> {
    Ok(())
}
