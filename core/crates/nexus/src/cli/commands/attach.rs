//! `nexus attach <name>` — attach to a local headed harness terminal session.
//!
//! Session output is rendered by store-backed `/agent` views, while terminal attach is a purely
//! local operation for headed harnesses.

use std::process::ExitCode;

use clap::Args;
use nexus_contracts::{codes, ContractError, SessionId};
use nexus_store::command_kinds;
use serde_json::json;

use crate::cli::read_client::{PtyAttachDescriptor, ReadClient};
use crate::cli::store_client::StoreClient;

/// `nexus attach <name>` — attach the operator's terminal to a headed harness terminal session.
#[derive(Args, Debug)]
pub struct AttachArgs {
    /// Agent name or Nexus session id for the headed runtime.
    pub name: String,
    /// Print displaced drafts from this live terminal binding as a JSON array.
    #[arg(long)]
    pub saved_drafts: bool,
}

/// Resolve a headed runtime from the store and attach to its local terminal session.
///
/// Attach is a pure viewer operation: it never launches, revives or resumes a runtime. When the
/// stored runtime has no live local terminal target, or no attach descriptor can be resolved, it
/// exits non-zero without submitting any daemon command. Bringing a stopped runtime back is the
/// explicit operator `nexus resume`, which addresses the exact canonical session.
pub async fn attach(
    store: &StoreClient,
    read: &ReadClient,
    a: AttachArgs,
    _json: bool,
) -> ExitCode {
    match read.pty_attach_descriptor(&a.name).await {
        Ok(descriptor) if a.saved_drafts => {
            if let Err(error) = record_attach_event(store, &descriptor.session_id).await {
                eprintln!("error: {}", error.message);
                return ExitCode::from(1);
            }
            super::terminal_client::print_saved_drafts(descriptor.session_id).await
        }
        Err(error) if a.saved_drafts => {
            eprintln!("error: {}", error.message);
            ExitCode::from(1)
        }
        Ok(descriptor) => match local_attach_target_is_live(&descriptor) {
            Some(false) => refuse_attach(&a.name, None),
            Some(true) | None => record_then_exec_pty_attach(store, &descriptor).await,
        },
        Err(e) => refuse_attach(&a.name, Some(&e)),
    }
}

fn refuse_attach(target: &str, cause: Option<&ContractError>) -> ExitCode {
    eprintln!("error: {}", attach_refusal_message(target, cause));
    ExitCode::from(1)
}

/// Explain why `nexus attach` refused, naming the explicit resume command instead of reviving.
///
/// `cause` is the descriptor lookup failure, when there was one; without it the stored runtime
/// resolved but its local terminal target is not live.
pub fn attach_refusal_message(target: &str, cause: Option<&ContractError>) -> String {
    match cause {
        Some(error) => format!(
            "{}\nhint: attach never starts a runtime; if {target} is stopped, run `nexus resume {target}` first",
            error.message
        ),
        None => format!(
            "{target} has no live local terminal target; attach never starts a runtime. Run `nexus resume {target}`, then `nexus attach {target}`"
        ),
    }
}

/// Record the metadata-only `attach` lifecycle event before yielding the process to the terminal
/// backend. The daemon command enforces that only the operator or the session itself can publish
/// the event; a failed record stops the attach so terminal takeovers are not silent.
pub async fn record_then_exec_pty_attach(
    store: &StoreClient,
    descriptor: &PtyAttachDescriptor,
) -> ExitCode {
    if let Err(error) = record_attach_event(store, &descriptor.session_id).await {
        eprintln!(
            "error: could not record attach lifecycle event: {}",
            attach_lifecycle_error_message(&descriptor.session_id, &error)
        );
        return ExitCode::from(1);
    }
    exec_pty_attach(descriptor)
}

/// Submit the daemon-managed attach lifecycle command for a Nexus session id.
pub async fn record_attach_event(
    store: &StoreClient,
    session: &SessionId,
) -> Result<(), ContractError> {
    let _: serde_json::Value = store
        .command(
            command_kinds::identity::ATTACH,
            &json!({ "sessionId": session.0.clone() }),
        )
        .await?;
    Ok(())
}

/// Take over a local headed harness using its backend-provided attach descriptor.
///
/// On Unix we `exec` so the operator's process becomes the `nexus terminal-client` viewer directly
/// in the current terminal/pane — working seamlessly inside tmux, screen, or any terminal emulator
/// with zero nested-tmux workaround and no hijacked detach key.
///
/// For the built-in `mux` `terminal-client` viewer, always resolve the program to the currently
/// running executable (including `/proc/self/exe` on Linux after an in-place update replaced the
/// binary on disk) so attaching works with an empty `PATH` and never launches a different version.
pub fn exec_pty_attach(descriptor: &PtyAttachDescriptor) -> ExitCode {
    let backend = descriptor.backend.as_str();
    let argv = descriptor.argv.as_slice();
    let Some((bin, rest)) = argv.split_first() else {
        eprintln!("error: empty {backend} attach argv");
        return ExitCode::from(1);
    };

    let program = resolve_attach_program(backend, bin, rest);
    eprintln!("{}", attach_banner(backend));
    let mut cmd = std::process::Command::new(&program);
    cmd.args(rest);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        let err = cmd.exec();
        eprintln!(
            "error: failed to exec {backend} attach ({}): {err}",
            program.to_string_lossy()
        );
        ExitCode::from(1)
    }
    #[cfg(not(unix))]
    {
        match cmd.status() {
            Ok(s) if s.success() => ExitCode::SUCCESS,
            Ok(_) => ExitCode::from(1),
            Err(e) => {
                eprintln!(
                    "error: failed to run {backend} attach ({}): {e}",
                    program.to_string_lossy()
                );
                ExitCode::from(1)
            }
        }
    }
}

fn resolve_current_exe_for_exec(
    current_exe: std::io::Result<std::path::PathBuf>,
) -> Option<std::ffi::OsString> {
    match current_exe {
        Ok(path) => {
            #[cfg(target_os = "linux")]
            {
                if path
                    .as_os_str()
                    .to_string_lossy()
                    .ends_with(" (deleted)")
                {
                    return Some(std::ffi::OsString::from("/proc/self/exe"));
                }
            }
            Some(path.into_os_string())
        }
        Err(_) => {
            #[cfg(target_os = "linux")]
            {
                Some(std::ffi::OsString::from("/proc/self/exe"))
            }
            #[cfg(not(target_os = "linux"))]
            {
                None
            }
        }
    }
}

fn resolve_attach_program(backend: &str, bin: &str, rest: &[String]) -> std::ffi::OsString {
    let is_self_terminal_client = rest.first().map(String::as_str) == Some("terminal-client")
        && (backend == "mux" || bin == "nexus");
    if is_self_terminal_client {
        if let Some(exe) = resolve_current_exe_for_exec(std::env::current_exe()) {
            return exe;
        }
    }
    std::ffi::OsString::from(bin)
}

pub(super) fn attach_banner(backend: &str) -> String {
    format!("[attach] attaching via {backend} (close terminal/pane to detach; agent keeps running) ...")
}

fn attach_lifecycle_error_message(session: &SessionId, error: &ContractError) -> String {
    if error.code == codes::UNAUTHORIZED {
        return format!(
            "{} (attach lifecycle events are operator/self-gated for session {}; use an operator client or attach only your own session)",
            error.message, session.0
        );
    }
    error.message.clone()
}

fn liveness_probe_argv(descriptor: &PtyAttachDescriptor) -> Option<&[String]> {
    descriptor.liveness_argv.as_deref()
}

fn local_attach_target_is_live(descriptor: &PtyAttachDescriptor) -> Option<bool> {
    if matches!(descriptor.backend.as_str(), "mux" | "raw-pty") {
        return raw_pty_attach_target_is_live(descriptor);
    }
    let argv = liveness_probe_argv(descriptor)?;
    let (bin, rest) = argv.split_first()?;
    match std::process::Command::new(bin)
        .args(rest)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
    {
        Ok(status) => Some(status.success()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(false),
        Err(_) => None,
    }
}

#[cfg(unix)]
fn raw_pty_attach_target_is_live(descriptor: &PtyAttachDescriptor) -> Option<bool> {
    let session = descriptor
        .argv
        .get(2)
        .filter(|s| !s.is_empty())
        .unwrap_or(&descriptor.session_id.0);
    let Some(endpoint) = crate::daemon::terminal_socket::read_terminal_endpoint_manifest(
        &SessionId(session.clone()),
    ) else {
        return Some(false);
    };
    if std::os::unix::net::UnixStream::connect(&endpoint.path).is_err() {
        return Some(false);
    }
    if descriptor.backend == "mux" {
        let nexus_home = nexus_common::resolve_nexus_home();
        let Ok(Some(manifest)) = nexus_mux::read_manifest(&nexus_home, &descriptor.session_id.0)
        else {
            return Some(false);
        };
        if std::os::unix::net::UnixStream::connect(&manifest.socket_path).is_err() {
            return Some(false);
        }
    }
    Some(true)
}

/// A named pipe exists only while its server holds an instance open, so `open` succeeding — or
/// failing because every instance is momentarily busy — means the daemon is serving it.
#[cfg(windows)]
fn raw_pty_attach_target_is_live(descriptor: &PtyAttachDescriptor) -> Option<bool> {
    use windows_sys::Win32::Foundation::{ERROR_FILE_NOT_FOUND, ERROR_PIPE_BUSY};

    let session = descriptor
        .argv
        .get(2)
        .filter(|s| !s.is_empty())
        .unwrap_or(&descriptor.session_id.0);
    let Some(endpoint) = crate::daemon::terminal_socket::read_terminal_endpoint_manifest(
        &SessionId(session.clone()),
    ) else {
        return Some(false);
    };
    let endpoint_live = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&endpoint.path)
    {
        Ok(_) => true,
        Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => true,
        Err(e) if e.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) => false,
        Err(_) => return None,
    };
    if !endpoint_live {
        return Some(false);
    }
    if descriptor.backend == "mux" {
        let nexus_home = nexus_common::resolve_nexus_home();
        let Ok(Some(manifest)) = nexus_mux::read_manifest(&nexus_home, &descriptor.session_id.0)
        else {
            return Some(false);
        };
        return match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&manifest.socket_path)
        {
            Ok(_) => Some(true),
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => Some(true),
            Err(e) if e.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) => Some(false),
            Err(_) => None,
        };
    }
    Some(true)
}

#[cfg(not(any(unix, windows)))]
fn raw_pty_attach_target_is_live(_descriptor: &PtyAttachDescriptor) -> Option<bool> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::read_client::PtyAttachDescriptor;
    use nexus_contracts::SessionId;

    #[test]
    fn local_attach_liveness_uses_descriptor_probe_argv() {
        let descriptor = PtyAttachDescriptor {
            session_id: SessionId("s_future".to_string()),
            backend: "future".to_string(),
            argv: vec!["future-attach".to_string(), "opaque-target".to_string()],
            liveness_argv: Some(vec![
                "future-probe".to_string(),
                "opaque-target".to_string(),
            ]),
        };

        assert_eq!(
            liveness_probe_argv(&descriptor),
            Some(["future-probe".to_string(), "opaque-target".to_string()].as_slice())
        );
    }

    #[test]
    fn attach_lifecycle_unauthorized_message_explains_operator_self_gate() {
        let message = attach_lifecycle_error_message(
            &SessionId("s_other_agent".to_string()),
            &ContractError {
                code: codes::UNAUTHORIZED,
                message: "unauthorized".to_string(),
            },
        );

        assert!(message.contains("operator/self-gated"), "{message}");
        assert!(message.contains("s_other_agent"), "{message}");
        assert!(
            message.contains("attach only your own session"),
            "{message}"
        );
    }

    #[test]
    fn dead_tmux_descriptor_is_not_treated_as_live() {
        let descriptor = PtyAttachDescriptor {
            session_id: SessionId("s_dead_tmux_attach".to_string()),
            backend: "tmux".to_string(),
            argv: vec!["tmux".to_string(), "attach".to_string()],
            liveness_argv: Some(vec!["false".to_string()]),
        };

        assert_eq!(local_attach_target_is_live(&descriptor), Some(false));
    }

    #[cfg(unix)]
    #[test]
    fn stale_raw_pty_manifest_is_not_treated_as_live() {
        let dir =
            std::env::temp_dir().join(format!("nexus-attach-dead-raw-{}", std::process::id()));
        let dir_s = dir.to_string_lossy().to_string();
        let _env = crate::cli::ambient::TestEnvGuard::new(&[(
            "NEXUS_TERMINAL_MANIFEST_DIR",
            Some(dir_s.as_str()),
        )]);
        let session = SessionId("s_dead_raw_attach".to_string());
        let manifest_path =
            crate::daemon::terminal_socket::terminal_endpoint_manifest_path(&session);
        std::fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
        std::fs::write(
            &manifest_path,
            format!(
                r#"{{"session_id":"{}","path":"{}/missing.sock","token":"tok"}}"#,
                session.0,
                dir.display()
            ),
        )
        .unwrap();
        let descriptor = PtyAttachDescriptor {
            session_id: session.clone(),
            backend: "mux".to_string(),
            argv: vec![
                "nexus".to_string(),
                "terminal-client".to_string(),
                session.0.clone(),
            ],
            liveness_argv: None,
        };

        assert_eq!(local_attach_target_is_live(&descriptor), Some(false));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn mux_attach_target_requires_both_terminal_and_mux_sockets_live() {
        let tmp = tempfile::Builder::new()
            .prefix("nxa-")
            .tempdir_in("/tmp")
            .unwrap();
        let term_dir = tmp.path().join("term");
        let nexus_home = tmp.path().join("nh");
        std::fs::create_dir_all(&term_dir).unwrap();
        std::fs::create_dir_all(&nexus_home).unwrap();
        let term_dir_s = term_dir.to_string_lossy().into_owned();
        let nexus_home_s = nexus_home.to_string_lossy().into_owned();
        let _env = crate::cli::ambient::TestEnvGuard::new(&[
            ("NEXUS_TERMINAL_MANIFEST_DIR", Some(term_dir_s.as_str())),
            ("NEXUS_HOME", Some(nexus_home_s.as_str())),
        ]);

        let session = SessionId("s_mux_live_check".to_string());
        let term_sock = tmp.path().join("term.sock");
        let _term_listener = std::os::unix::net::UnixListener::bind(&term_sock).unwrap();
        let manifest_path =
            crate::daemon::terminal_socket::terminal_endpoint_manifest_path(&session);
        std::fs::write(
            &manifest_path,
            format!(
                r#"{{"session_id":"{}","path":"{}","token":"tok"}}"#,
                session.0,
                term_sock.display()
            ),
        )
        .unwrap();

        let mux_desc = PtyAttachDescriptor {
            session_id: session.clone(),
            backend: "mux".to_string(),
            argv: vec![
                "nexus".to_string(),
                "terminal-client".to_string(),
                session.0.clone(),
            ],
            liveness_argv: None,
        };
        let raw_desc = PtyAttachDescriptor {
            backend: "raw-pty".to_string(),
            ..mux_desc.clone()
        };

        // Without a mux manifest, raw-pty is live but mux must treat the target as dead.
        assert_eq!(local_attach_target_is_live(&raw_desc), Some(true));
        assert_eq!(local_attach_target_is_live(&mux_desc), Some(false));

        // With a stale mux manifest pointing at a missing socket, mux is still dead.
        let mux_sock = tmp.path().join("mux.sock");
        let mux_manifest = nexus_mux::MuxManifest {
            session_id: session.0.clone(),
            pid: 99999,
            child_pid: Some(99998),
            scope_unit: None,
            socket_path: mux_sock.to_string_lossy().into_owned(),
            token: "mux-tok".to_string(),
            protocol_version: nexus_mux::PROTOCOL_VERSION,
            cols: 80,
            rows: 24,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        nexus_mux::write_manifest(&nexus_home, &mux_manifest).unwrap();
        assert_eq!(local_attach_target_is_live(&mux_desc), Some(false));

        // Once both the terminal socket and mux socket are connectable, mux is live.
        let _mux_listener = std::os::unix::net::UnixListener::bind(&mux_sock).unwrap();
        assert_eq!(local_attach_target_is_live(&mux_desc), Some(true));
    }

    #[test]
    fn mux_attach_descriptor_and_exec_use_current_exe_with_empty_path() {
        let session = SessionId("s_current_exe_attach".to_string());
        let desc = crate::cli::read_client::mux_attach_descriptor(&session);
        assert_eq!(desc.backend, "mux");
        assert_eq!(desc.argv.get(1).map(String::as_str), Some("terminal-client"));
        assert_eq!(desc.argv.get(2).map(String::as_str), Some(session.0.as_str()));

        let expected = resolve_current_exe_for_exec(std::env::current_exe()).unwrap();
        #[cfg(not(target_os = "linux"))]
        assert_eq!(std::ffi::OsString::from(&desc.argv[0]), expected);
        #[cfg(target_os = "linux")]
        if expected != std::ffi::OsStr::new("/proc/self/exe") {
            assert_eq!(std::ffi::OsString::from(&desc.argv[0]), expected);
        }

        // Bare "nexus" (older descriptor) or another version's path both resolve to the running exe.
        let from_bare = resolve_attach_program(
            "mux",
            "nexus",
            &["terminal-client".to_string(), session.0.clone()],
        );
        assert_eq!(from_bare, expected);

        let from_other = resolve_attach_program(
            "mux",
            "/opt/other-version/bin/nexus",
            &["terminal-client".to_string(), session.0.clone()],
        );
        assert_eq!(from_other, expected);

        // Non-self backends remain untouched.
        let tmux = resolve_attach_program(
            "tmux",
            "tmux",
            &["attach-session".to_string(), "-t".to_string(), "s".to_string()],
        );
        assert_eq!(tmux, std::ffi::OsString::from("tmux"));

        // Resolved executable runs cleanly even with an empty PATH.
        let status = std::process::Command::new(&from_bare)
            .arg("--help")
            .env("PATH", "")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("resolved current executable must spawn with empty PATH");
        assert!(status.success(), "expected exit 0, got {status}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn resolve_current_exe_falls_back_to_proc_self_exe_when_replaced() {
        let deleted = resolve_current_exe_for_exec(Ok(std::path::PathBuf::from(
            "/opt/stage/bin/nexus (deleted)",
        )));
        assert_eq!(deleted, Some(std::ffi::OsString::from("/proc/self/exe")));

        let failed = resolve_current_exe_for_exec(Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "missing",
        )));
        assert_eq!(failed, Some(std::ffi::OsString::from("/proc/self/exe")));

        let normal = resolve_current_exe_for_exec(Ok(std::path::PathBuf::from(
            "/opt/stage/bin/nexus",
        )));
        assert_eq!(
            normal,
            Some(std::ffi::OsString::from("/opt/stage/bin/nexus"))
        );
    }
}
