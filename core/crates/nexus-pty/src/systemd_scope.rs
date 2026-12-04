//! Transient `systemd --user` scope wrapping for daemon-spawned terminal processes.
//!
//! When the Nexus daemon runs inside a `systemd --user` service unit (such as
//! `nexus-daemon.service`), stopping or restarting that service sends SIGTERM/SIGKILL to every
//! process left inside the service cgroup. Wrapping spawned terminal servers/processes in their
//! own transient `.scope` unit places them outside the daemon service cgroup so restarts do not
//! kill live interactive agents.

use std::sync::atomic::{AtomicU64, Ordering};

/// Opt-out environment variable that disables transient user-scope wrapping.
pub const NO_SYSTEMD_SCOPE_ENV: &str = "NEXUS_NO_SYSTEMD_SCOPE";

static UNIT_NONCE: AtomicU64 = AtomicU64::new(1);

fn sanitize_unit_component(raw: &str, max_len: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_len));
    for ch in raw.chars() {
        if out.len() >= max_len {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches(['_', '-']);
    if trimmed.is_empty() {
        "unit".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Build the `systemd-run --user --scope` argv wrapping `program` and `args`.
///
/// Always uses `--quiet --collect` and a unique `--unit=nexus-<kind>-<sanitized>-<nonce>.scope`
/// so transient scopes never collide and are automatically garbage-collected on exit.
pub fn build_systemd_user_scope_command(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
) -> (String, Vec<String>) {
    let kind_part = sanitize_unit_component(kind, 16);
    let name_part = sanitize_unit_component(name, 48);
    let nonce = UNIT_NONCE.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let unit = format!("nexus-{kind_part}-{name_part}-{pid}-{nonce}.scope");

    let mut wrapped = Vec::with_capacity(7 + args.len());
    wrapped.push("--user".to_string());
    wrapped.push("--scope".to_string());
    wrapped.push("--quiet".to_string());
    wrapped.push("--collect".to_string());
    wrapped.push(format!("--unit={unit}"));
    wrapped.push("--property=Before=nexus-daemon.service".to_string());
    wrapped.push("--".to_string());
    wrapped.push(program.to_string());
    wrapped.extend(args.iter().cloned());

    ("systemd-run".to_string(), wrapped)
}

#[cfg(target_os = "linux")]
fn find_in_path(binary: &str) -> bool {
    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            if dir.join(binary).is_file() {
                return true;
            }
        }
    }
    std::path::Path::new("/usr/bin/systemd-run").is_file()
        || std::path::Path::new("/bin/systemd-run").is_file()
}

#[cfg(target_os = "linux")]
fn user_bus_socket_present() -> bool {
    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some_and(|value| !value.is_empty()) {
        return true;
    }
    // SAFETY: `geteuid` is always safe to call and has no failure modes.
    let uid = unsafe { libc::geteuid() };
    std::path::Path::new(&format!("/run/user/{uid}/bus")).exists()
}

#[cfg(target_os = "linux")]
fn probe_systemd_user_scope_available() -> bool {
    if !find_in_path("systemd-run") || !user_bus_socket_present() {
        return false;
    }
    // Verify once per process that the user systemd manager actually permits creating a transient
    // scope (containers, sandboxes, and CI runners may expose a socket path without access).
    let nonce = UNIT_NONCE.fetch_add(1, Ordering::Relaxed);
    let unit = format!("nexus-probe-{}-{nonce}.scope", std::process::id());
    std::process::Command::new("systemd-run")
        .args([
            "--user",
            "--scope",
            "--quiet",
            "--collect",
            &format!("--unit={unit}"),
            "--",
            "true",
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn systemd_user_scope_available() -> bool {
    static AVAILABLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *AVAILABLE.get_or_init(probe_systemd_user_scope_available)
}

/// Optionally wrap `program` + `args` in a transient `systemd --user --scope` unit on Linux.
///
/// Returns `None` (caller should spawn directly) when:
/// - not running on Linux,
/// - `NEXUS_NO_SYSTEMD_SCOPE=1` is set in the environment, or
/// - `systemd-run --user --scope` is unavailable in the current environment.
pub fn wrap_in_systemd_user_scope(
    kind: &str,
    name: &str,
    program: &str,
    args: &[String],
) -> Option<(String, Vec<String>)> {
    if std::env::var(NO_SYSTEMD_SCOPE_ENV).ok().as_deref() == Some("1") {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        if !systemd_user_scope_available() {
            return None;
        }
        Some(build_systemd_user_scope_command(kind, name, program, args))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (kind, name, program, args);
        None
    }
}
