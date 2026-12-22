//! Linux kernel session keyring helpers for operator credentials and agent isolation.
//!
//! Spawning a child process inside `CommandExt::pre_exec` with
//! [`isolate_child_session_keyring_for_pre_exec`] moves the child into a fresh anonymous
//! `_ses` keyring via `SYS_keyctl(KEYCTL_JOIN_SESSION_KEYRING, NULL)`, preventing spawned
//! agent trees from reading any credentials placed in the parent/daemon session keyring.
//!
//! On Linux, [`publish_session_operator_secret`] and [`read_session_operator_secret`] store and
//! retrieve the daemon's per-boot `nx_op_...` operator secret in the inherited `@s` session
//! keyring (`KEY_SPEC_SESSION_KEYRING`) keyed by a deterministic hash of `nexus_home`. Every
//! published key carries a finite kernel timeout (`KEYCTL_SET_TIMEOUT`) refreshed while the
//! daemon is alive and is explicitly unlinked and invalidated on shutdown via
//! [`remove_session_operator_secret`] / [`remove_session_operator_secret_by_desc`], preventing
//! orphaned keys from accumulating toward `kernel.keys.maxkeys`.

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// Default finite lease duration (in seconds) for a `nexus:operator-secret:*` Linux kernel key.
///
/// Even if a daemon is `SIGKILL`ed or crashes without running shutdown cleanup, the kernel
/// automatically expires and garbage-collects the key after this lease elapses.
pub const DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS: u32 = 300;

/// Interval (in seconds) at which a running daemon renews its session keyring operator-secret
/// lease before [`DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS`] expires.
pub const DEFAULT_OPERATOR_SECRET_KEY_REFRESH_SECS: u64 = 120;

#[cfg(target_os = "linux")]
const KEY_SPEC_SESSION_KEYRING: libc::c_long = -3;
#[cfg(target_os = "linux")]
const KEYCTL_JOIN_SESSION_KEYRING: libc::c_long = 1;
#[cfg(target_os = "linux")]
const KEYCTL_REVOKE: libc::c_long = 3;
#[cfg(target_os = "linux")]
const KEYCTL_UNLINK: libc::c_long = 9;
#[cfg(target_os = "linux")]
const KEYCTL_SEARCH: libc::c_long = 10;
#[cfg(target_os = "linux")]
const KEYCTL_READ: libc::c_long = 11;
#[cfg(target_os = "linux")]
const KEYCTL_SET_TIMEOUT: libc::c_long = 15;
#[cfg(target_os = "linux")]
const KEYCTL_INVALIDATE: libc::c_long = 21;

/// Compute the deterministic `@s` user-key description for `nexus_home`.
///
/// Canonicalizes `nexus_home` (when possible) and hashes it with SHA-256 so parallel test
/// daemons or multiple `NEXUS_HOME` directories on one host never collide in `@s`, while
/// restarts of the same `nexus_home` reuse a single key slot in place.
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

#[cfg(target_os = "linux")]
fn unlink_and_invalidate_key(key_id: libc::c_long) -> bool {
    // Invalidate (or revoke + expire) FIRST while the process still possesses `key_id` via `@s`:
    // `SYS_add_key("user", ...)` creates keys with default permissions `0x3f010000` (possessor=ALL,
    // user=VIEW only), so unlinking before invalidating would strip possession and fail EACCES.
    // SAFETY: `key_id` is a valid key serial obtained from `SYS_add_key` or `KEYCTL_SEARCH`.
    let invalidated = unsafe {
        let inv = libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_INVALIDATE,
            key_id,
            0usize,
            0usize,
            0usize,
        );
        if inv < 0 {
            let _ = libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_REVOKE,
                key_id,
                0usize,
                0usize,
                0usize,
            );
            let _ = libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_SET_TIMEOUT,
                key_id,
                1usize,
                0usize,
                0usize,
            );
        }
        let _ = libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_UNLINK,
            key_id,
            KEY_SPEC_SESSION_KEYRING,
            0usize,
            0usize,
        );
        inv == 0
    };
    invalidated
}

fn validate_publish_inputs(desc: &str, secret: &str, ttl_secs: u32) -> Result<(), String> {
    if secret.is_empty() || secret.contains('\0') {
        return Err("operator secret must be non-empty and free of NUL bytes".to_string());
    }
    if desc.is_empty() || desc.contains('\0') {
        return Err("operator secret keyring description must be non-empty".to_string());
    }
    if ttl_secs == 0 {
        return Err("operator secret keyring TTL must be greater than zero seconds".to_string());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn publish_by_desc_with_ttl_raw(
    desc: &str,
    secret: &str,
    ttl_secs: u32,
) -> Result<Option<i32>, String> {
    validate_publish_inputs(desc, secret, ttl_secs)?;
    let key_type = std::ffi::CString::new("user").expect("static key type");
    let desc_c = std::ffi::CString::new(desc)
        .map_err(|e| format!("invalid keyring description: {e}"))?;
    // SAFETY: `SYS_add_key` reads the NUL-terminated `key_type` and `desc_c` strings and
    // `secret.len()` bytes from `secret.as_ptr()` into `KEY_SPEC_SESSION_KEYRING` (`-3`).
    // If a key with the same type and description already exists in `@s`, Linux updates its
    // payload in place and returns the same key serial (reusing the slot).
    let key_id = unsafe {
        libc::syscall(
            libc::SYS_add_key,
            key_type.as_ptr(),
            desc_c.as_ptr(),
            secret.as_ptr(),
            secret.len(),
            KEY_SPEC_SESSION_KEYRING,
        )
    };
    if key_id < 0 {
        let err = std::io::Error::last_os_error();
        if matches!(
            err.raw_os_error(),
            Some(libc::ENOSYS) | Some(libc::EPERM) | Some(libc::EACCES) | Some(libc::EDQUOT)
        ) {
            return Ok(None);
        }
        return Err(format!("SYS_add_key failed for operator secret: {err}"));
    }

    // Apply a finite kernel timeout immediately so a crashed or `SIGKILL`ed daemon can never
    // leave a permanent key behind in `@s`. If setting the timeout fails, immediately unlink and
    // invalidate the key instead of leaving an untimed key in the user's quota.
    // SAFETY: `key_id >= 0` is a valid key serial and `ttl_secs > 0` sets a finite timeout.
    let timeout_rc = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_SET_TIMEOUT,
            key_id,
            ttl_secs as libc::c_ulong,
            0usize,
            0usize,
        )
    };
    if timeout_rc < 0 {
        let err = std::io::Error::last_os_error();
        unlink_and_invalidate_key(key_id);
        if matches!(
            err.raw_os_error(),
            Some(libc::ENOSYS) | Some(libc::EPERM) | Some(libc::EACCES)
        ) {
            return Ok(None);
        }
        return Err(format!(
            "KEYCTL_SET_TIMEOUT failed for operator secret: {err}"
        ));
    }
    Ok(Some(key_id as i32))
}

/// Publish the per-boot operator secret into the inherited Linux `@s` session keyring with the
/// default finite lease ([`DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS`]).
///
/// Returns `Ok(true)` when stored in `@s`, `Ok(false)` when kernel keyring syscalls are blocked
/// or restricted (`ENOSYS`, `EPERM`, `EACCES`, `EDQUOT`) so seccomp/container environments still
/// boot cleanly, and `Err(...)` on invalid input or unexpected OS failure.
pub fn publish_session_operator_secret(nexus_home: &Path, secret: &str) -> Result<bool, String> {
    publish_session_operator_secret_with_ttl(
        nexus_home,
        secret,
        DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS,
    )
}

/// Publish the per-boot operator secret into the inherited Linux `@s` session keyring with an
/// explicit finite timeout in seconds (`ttl_secs > 0`).
pub fn publish_session_operator_secret_with_ttl(
    nexus_home: &Path,
    secret: &str,
    ttl_secs: u32,
) -> Result<bool, String> {
    let desc = operator_secret_key_desc(nexus_home);
    publish_session_operator_secret_by_desc_with_ttl(&desc, secret, ttl_secs)
}

/// Publish or refresh the per-boot operator secret under a precomputed `operator_secret_key_desc`
/// with a finite timeout in seconds (`ttl_secs > 0`).
///
/// Reuses the existing kernel key serial in place when called repeatedly with the same `desc`,
/// and avoids path re-canonicalization drift if `nexus_home` is later deleted.
#[cfg(target_os = "linux")]
pub fn publish_session_operator_secret_by_desc_with_ttl(
    desc: &str,
    secret: &str,
    ttl_secs: u32,
) -> Result<bool, String> {
    Ok(publish_by_desc_with_ttl_raw(desc, secret, ttl_secs)?.is_some())
}

/// Non-Linux stub for publishing the session operator secret by description.
/// Validates inputs identically to Linux so cross-platform callers fail consistently on bad inputs.
#[cfg(not(target_os = "linux"))]
pub fn publish_session_operator_secret_by_desc_with_ttl(
    desc: &str,
    secret: &str,
    ttl_secs: u32,
) -> Result<bool, String> {
    validate_publish_inputs(desc, secret, ttl_secs)?;
    Ok(false)
}

/// Unlink and invalidate the `nexus:operator-secret:*` key for `nexus_home` from `@s`.
///
/// Returns `Ok(true)` if a key was found and removed, `Ok(false)` if no key was present or
/// kernel keyring syscalls are unavailable.
pub fn remove_session_operator_secret(nexus_home: &Path) -> Result<bool, String> {
    let desc = operator_secret_key_desc(nexus_home);
    remove_session_operator_secret_by_desc(&desc)
}

/// Unlink and invalidate a `nexus:operator-secret:*` key from `@s` using its precomputed
/// description string (works even after the corresponding `nexus_home` directory has been deleted).
#[cfg(target_os = "linux")]
pub fn remove_session_operator_secret_by_desc(desc: &str) -> Result<bool, String> {
    if desc.is_empty() || desc.contains('\0') {
        return Ok(false);
    }
    let key_type = std::ffi::CString::new("user").expect("static key type");
    let desc_c = std::ffi::CString::new(desc)
        .map_err(|e| format!("invalid keyring description: {e}"))?;
    // SAFETY: `KEYCTL_SEARCH` searches only `KEY_SPEC_SESSION_KEYRING` (`-3`) without upcall.
    let key_id = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_SEARCH,
            KEY_SPEC_SESSION_KEYRING,
            key_type.as_ptr(),
            desc_c.as_ptr(),
            0usize,
        )
    };
    if key_id < 0 {
        let err = std::io::Error::last_os_error();
        if matches!(
            err.raw_os_error(),
            Some(libc::ENOKEY)
                | Some(libc::EKEYEXPIRED)
                | Some(libc::EKEYREVOKED)
                | Some(libc::ENOSYS)
                | Some(libc::EPERM)
                | Some(libc::EACCES)
        ) {
            return Ok(false);
        }
        return Err(format!("KEYCTL_SEARCH failed while removing key: {err}"));
    }
    unlink_and_invalidate_key(key_id);
    Ok(true)
}

/// Non-Linux stub for removing the session operator secret.
#[cfg(not(target_os = "linux"))]
pub fn remove_session_operator_secret_by_desc(_desc: &str) -> Result<bool, String> {
    Ok(false)
}

/// Read the per-boot operator secret from the caller's Linux `@s` session keyring.
///
/// Returns `None` if `@s` is isolated, empty, expired, or kernel keyring syscalls are unavailable.
#[cfg(target_os = "linux")]
pub fn read_session_operator_secret(nexus_home: &Path) -> Option<String> {
    read_session_operator_secret_by_desc(&operator_secret_key_desc(nexus_home))
}

#[cfg(target_os = "linux")]
fn read_session_operator_secret_by_desc(desc: &str) -> Option<String> {
    let key_type = std::ffi::CString::new("user").ok()?;
    let desc_c = std::ffi::CString::new(desc).ok()?;
    // SAFETY: `KEYCTL_SEARCH` searches only `KEY_SPEC_SESSION_KEYRING` (`-3`) without invoking any
    // usermode request-key upcall, and reads NUL-terminated C strings.
    let key_id = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_SEARCH,
            KEY_SPEC_SESSION_KEYRING,
            key_type.as_ptr(),
            desc_c.as_ptr(),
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

    #[cfg(target_os = "linux")]
    struct KeyCleanupGuard(String);

    #[cfg(target_os = "linux")]
    impl Drop for KeyCleanupGuard {
        fn drop(&mut self) {
            let _ = remove_session_operator_secret_by_desc(&self.0);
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

    #[test]
    fn zero_ttl_is_rejected_so_permanent_keys_cannot_be_created() {
        let home = TestTempDir::new();
        let err = publish_session_operator_secret_with_ttl(home.path(), "nx_op_secret", 0)
            .expect_err("zero TTL would make key permanent and must be rejected");
        assert!(err.contains("greater than zero"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn session_operator_secret_round_trips_reuses_slot_cleans_up_and_isolates_child_keyring() {
        use std::os::unix::process::CommandExt as _;

        let home = TestTempDir::new();
        let desc = operator_secret_key_desc(home.path());
        let _guard = KeyCleanupGuard(desc.clone());

        let first_id = publish_by_desc_with_ttl_raw(&desc, "nx_op_test_secret_v1", 60)
            .expect("publish must not error");
        let Some(first_id) = first_id else {
            assert_eq!(read_session_operator_secret(home.path()), None);
            return;
        };
        assert_eq!(
            read_session_operator_secret(home.path()).as_deref(),
            Some("nx_op_test_secret_v1")
        );

        // Updating the key for the same nexus_home reuses the exact same kernel key serial.
        let second_id = publish_by_desc_with_ttl_raw(&desc, "nx_op_test_secret_v2", 60)
            .expect("republish must not error")
            .expect("key serial on republish");
        assert_eq!(
            first_id, second_id,
            "republishing for the same home must reuse the existing kernel key slot"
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

        // Explicit removal invalidates while still possessing the key, then unlinks it, even if
        // the home directory was already deleted first.
        let home_path = home.path().to_path_buf();
        drop(home);
        assert!(!home_path.exists());
        assert!(
            unlink_and_invalidate_key(libc::c_long::from(second_id)),
            "KEYCTL_INVALIDATE must succeed while the process still possesses the key in @s"
        );
        assert_eq!(read_session_operator_secret_by_desc(&desc), None);
        assert_eq!(remove_session_operator_secret_by_desc(&desc), Ok(false));

        // Verify remove_session_operator_secret_by_desc round-trip removal as well.
        let third_id = publish_by_desc_with_ttl_raw(&desc, "nx_op_test_secret_v3", 60)
            .expect("third publish")
            .expect("key serial on third publish");
        assert_ne!(third_id, 0);
        assert_eq!(remove_session_operator_secret_by_desc(&desc), Ok(true));
        assert_eq!(read_session_operator_secret_by_desc(&desc), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn session_operator_secret_expires_automatically_when_ttl_elapses() {
        let home = TestTempDir::new();
        let desc = operator_secret_key_desc(home.path());
        let _guard = KeyCleanupGuard(desc.clone());

        let published = publish_session_operator_secret_by_desc_with_ttl(
            &desc,
            "nx_op_short_ttl_secret",
            1,
        )
        .expect("publish must not error");
        if !published {
            return;
        }
        assert_eq!(
            read_session_operator_secret_by_desc(&desc).as_deref(),
            Some("nx_op_short_ttl_secret")
        );
        std::thread::sleep(std::time::Duration::from_millis(2200));
        assert_eq!(
            read_session_operator_secret_by_desc(&desc),
            None,
            "operator secret key must expire automatically when its finite TTL elapses"
        );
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
