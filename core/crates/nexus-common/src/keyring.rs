//! Linux kernel session keyring helpers for operator credentials and agent isolation.
//!
//! Spawning a child process inside `CommandExt::pre_exec` with
//! [`isolate_child_session_keyring_for_pre_exec`] moves the child into a fresh anonymous
//! `_ses` keyring via `SYS_keyctl(KEYCTL_JOIN_SESSION_KEYRING, NULL)`, preventing spawned
//! agent trees from reading any credentials placed in the parent/daemon session keyring.
//!
//! On Linux, [`publish_session_operator_secret`] and [`read_session_operator_secret`] store and
//! retrieve the daemon's per-boot `nx_op_...` operator secret in the inherited `@s` session
//! keyring (`KEY_SPEC_SESSION_KEYRING`) keyed by a deterministic hash of `nexus_home`.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

#[cfg(target_os = "linux")]
const KEY_SPEC_SESSION_KEYRING: libc::c_long = -3;
#[cfg(target_os = "linux")]
const KEYCTL_JOIN_SESSION_KEYRING: libc::c_long = 1;
#[cfg(target_os = "linux")]
const KEYCTL_SEARCH: libc::c_long = 10;
#[cfg(target_os = "linux")]
const KEYCTL_READ: libc::c_long = 11;

/// Compute the deterministic `@s` user-key description for `nexus_home`.
///
/// Canonicalizes `nexus_home` (when possible) and hashes it with SHA-256 so parallel test
/// daemons or multiple `NEXUS_HOME` directories on one host never collide in `@s`.
pub fn operator_secret_key_desc(nexus_home: &Path) -> String {
    let canonical = canonicalize_nexus_home(nexus_home);
    let digest = Sha256::digest(canonical.to_string_lossy().as_bytes());
    let mut hex = String::with_capacity(32);
    for byte in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    format!("nexus:operator-secret:{hex}")
}

fn canonicalize_nexus_home(nexus_home: &Path) -> PathBuf {
    if let Ok(path) = std::fs::canonicalize(nexus_home) {
        return path;
    }
    if nexus_home.is_relative() {
        if let Ok(cwd) = std::env::current_dir() {
            return cwd.join(nexus_home);
        }
    }
    nexus_home.to_path_buf()
}

/// Publish the per-boot operator secret into the inherited Linux `@s` session keyring.
///
/// Returns `Ok(true)` when stored in `@s`, `Ok(false)` when kernel keyring syscalls are blocked
/// or restricted (`ENOSYS`, `EPERM`, `EACCES`, `EDQUOT`) so seccomp/container environments still
/// boot cleanly, and `Err(...)` on invalid input or unexpected OS failure.
#[cfg(target_os = "linux")]
pub fn publish_session_operator_secret(nexus_home: &Path, secret: &str) -> Result<bool, String> {
    if secret.is_empty() || secret.contains('\0') {
        return Err("operator secret must be non-empty and free of NUL bytes".to_string());
    }
    let key_type = std::ffi::CString::new("user").expect("static key type");
    let desc = std::ffi::CString::new(operator_secret_key_desc(nexus_home))
        .map_err(|e| format!("invalid keyring description: {e}"))?;
    // SAFETY: `SYS_add_key` reads the NUL-terminated `key_type` and `desc` strings and `secret.len()`
    // bytes from `secret.as_ptr()` into `KEY_SPEC_SESSION_KEYRING` (`-3`).
    let rc = unsafe {
        libc::syscall(
            libc::SYS_add_key,
            key_type.as_ptr(),
            desc.as_ptr(),
            secret.as_ptr(),
            secret.len(),
            KEY_SPEC_SESSION_KEYRING,
        )
    };
    if rc >= 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    if matches!(
        err.raw_os_error(),
        Some(libc::ENOSYS) | Some(libc::EPERM) | Some(libc::EACCES) | Some(libc::EDQUOT)
    ) {
        return Ok(false);
    }
    Err(format!("SYS_add_key failed for operator secret: {err}"))
}

/// Non-Linux stub for publishing the session operator secret (falls back to daemon IPC).
#[cfg(not(target_os = "linux"))]
pub fn publish_session_operator_secret(_nexus_home: &Path, _secret: &str) -> Result<bool, String> {
    Ok(false)
}

/// Read the per-boot operator secret from the caller's Linux `@s` session keyring.
///
/// Returns `None` if `@s` is isolated, empty, or kernel keyring syscalls are unavailable.
#[cfg(target_os = "linux")]
pub fn read_session_operator_secret(nexus_home: &Path) -> Option<String> {
    let key_type = std::ffi::CString::new("user").ok()?;
    let desc = std::ffi::CString::new(operator_secret_key_desc(nexus_home)).ok()?;
    // SAFETY: `KEYCTL_SEARCH` searches only `KEY_SPEC_SESSION_KEYRING` (`-3`) without invoking any
    // usermode request-key upcall, and reads NUL-terminated C strings.
    let key_id = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_SEARCH,
            KEY_SPEC_SESSION_KEYRING,
            key_type.as_ptr(),
            desc.as_ptr(),
            0usize,
        )
    };
    if key_id < 0 {
        return None;
    }
    let mut buf = vec![0u8; 256];
    let rc = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_READ,
            key_id,
            buf.as_mut_ptr(),
            buf.len(),
            0usize,
        )
    };
    if rc <= 0 {
        return None;
    }
    let mut len = rc as usize;
    if len > buf.len() {
        buf.resize(len, 0);
        let retry = unsafe {
            libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_READ,
                key_id,
                buf.as_mut_ptr(),
                buf.len(),
                0usize,
            )
        };
        if retry <= 0 {
            return None;
        }
        len = (retry as usize).min(buf.len());
    }
    buf.truncate(len);
    String::from_utf8(buf).ok().filter(|s| !s.is_empty())
}

/// Non-Linux stub for reading the session operator secret.
#[cfg(not(target_os = "linux"))]
pub fn read_session_operator_secret(_nexus_home: &Path) -> Option<String> {
    None
}

/// Create and join a fresh anonymous Linux session keyring (`_ses`) for the current process.
///
/// Safe to call inside `CommandExt::pre_exec` on Linux because it issues a single raw
/// `SYS_keyctl` syscall with no heap allocations or locks.
#[cfg(target_os = "linux")]
pub fn join_anonymous_session_keyring() -> std::io::Result<i32> {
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

#[cfg(test)]
mod tests {
    use super::*;

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("nexus-keyring-test-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn operator_secret_key_desc_is_deterministic_and_scoped_by_nexus_home() {
        let dir_a = TestTempDir::new();
        let dir_b = TestTempDir::new();
        let desc_a1 = operator_secret_key_desc(dir_a.path());
        let desc_a2 = operator_secret_key_desc(dir_a.path());
        let desc_b = operator_secret_key_desc(dir_b.path());
        assert!(desc_a1.starts_with("nexus:operator-secret:"));
        assert_eq!(desc_a1, desc_a2);
        assert_ne!(desc_a1, desc_b);

        #[cfg(unix)]
        {
            let link = dir_b.path().join("alias-home");
            std::os::unix::fs::symlink(dir_a.path(), &link).unwrap();
            assert_eq!(operator_secret_key_desc(&link), desc_a1);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn session_operator_secret_round_trips_and_isolates_child_keyring() {
        use std::os::unix::process::CommandExt as _;

        let home = TestTempDir::new();
        let published = publish_session_operator_secret(home.path(), "nx_op_test_secret_v1")
            .expect("publish must not error");
        if !published {
            assert_eq!(read_session_operator_secret(home.path()), None);
            return;
        }
        assert_eq!(
            read_session_operator_secret(home.path()).as_deref(),
            Some("nx_op_test_secret_v1")
        );

        // Updating the key for the same nexus_home replaces the secret cleanly.
        assert_eq!(
            publish_session_operator_secret(home.path(), "nx_op_test_secret_v2"),
            Ok(true)
        );
        assert_eq!(
            read_session_operator_secret(home.path()).as_deref(),
            Some("nx_op_test_secret_v2")
        );

        // Isolated child created via pre_exec cannot see parent @s operator secret.
        let exe = std::env::current_exe().unwrap();
        let out = home.path().join("isolated-read.txt");
        let mut cmd = std::process::Command::new(exe);
        cmd.args([
            "keyring::tests::keyring_isolated_child_probe",
            "--exact",
            "--nocapture",
        ]);
        cmd.env("NEXUS_KEYRING_PROBE_HOME", home.path());
        cmd.env("NEXUS_KEYRING_PROBE_OUT", &out);
        unsafe {
            cmd.pre_exec(isolate_child_session_keyring_for_pre_exec);
        }
        let status = cmd.status().unwrap();
        assert!(status.success());
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "NONE");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn keyring_isolated_child_probe() {
        let Ok(home) = std::env::var("NEXUS_KEYRING_PROBE_HOME") else {
            return;
        };
        let out = std::env::var("NEXUS_KEYRING_PROBE_OUT").unwrap();
        let val = read_session_operator_secret(Path::new(&home)).unwrap_or_else(|| "NONE".into());
        std::fs::write(out, val).unwrap();
    }
}
