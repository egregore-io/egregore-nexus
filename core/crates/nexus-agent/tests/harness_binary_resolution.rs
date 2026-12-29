//! Tests for T-799 binary resolution in OpenCode and Hermes headless ACP adapters.
#![cfg(unix)]

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use nexus_agent::adapter::hermes::{hermes_command_in_context, HermesAdapter};
use nexus_agent::adapter::opencode::{opencode_command_in_context, OpenCodeAdapter};
use nexus_agent::{Adapter, LaunchCtx};

async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

struct EnvRestore(Vec<(&'static str, Option<OsString>)>);

impl EnvRestore {
    fn capture(keys: &[&'static str]) -> Self {
        Self(keys.iter().map(|k| (*k, std::env::var_os(k))).collect())
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..) {
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-t799-agent-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(unix)]
fn write_executable(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn opencode_adapter_honors_nexus_opencode_bin_ignores_empty_acp_cmd_and_rejects_relative() {
    let _lock = env_lock().await;
    let _restore = EnvRestore::capture(&[
        "NEXUS_OPENCODE_ACP_CMD",
        "NEXUS_OPENCODE_ACP_ARGS",
        "NEXUS_OPENCODE_BIN",
        "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
        "NEXUS_SKIP_AGENT_HOOK_INSTALL",
    ]);
    for key in [
        "NEXUS_OPENCODE_ACP_CMD",
        "NEXUS_OPENCODE_ACP_ARGS",
        "NEXUS_OPENCODE_BIN",
    ] {
        std::env::remove_var(key);
    }
    std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
    std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");

    let root = temp_dir("opencode");
    let custom_bin = root.join("custom-opencode");
    write_executable(&custom_bin, "#!/bin/sh\nexit 0\n");
    let custom_canon = std::fs::canonicalize(&custom_bin).unwrap_or_else(|_| custom_bin.clone());

    // Empty NEXUS_OPENCODE_ACP_CMD is ignored and falls through to NEXUS_OPENCODE_BIN.
    let env = vec![
        ("NEXUS_OPENCODE_ACP_CMD".into(), "   ".into()),
        (
            "NEXUS_OPENCODE_BIN".into(),
            custom_bin.to_string_lossy().into_owned(),
        ),
        ("PATH".into(), String::new()),
    ];
    let cmd = opencode_command_in_context(Some(&root), &env).unwrap();
    assert_eq!(cmd.program, custom_canon.to_string_lossy());
    assert_eq!(cmd.args, vec!["acp", "--print-logs"]);

    let adapter = OpenCodeAdapter::new(LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env,
        ..Default::default()
    });
    assert_eq!(adapter.command().program, custom_canon.to_string_lossy());
    assert_eq!(adapter.command().args, vec!["acp", "--print-logs"]);

    // Relative NEXUS_OPENCODE_BIN fails closed on open_session.
    let bad_adapter = OpenCodeAdapter::new(LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![
            ("NEXUS_OPENCODE_BIN".into(), "./custom-opencode".into()),
            ("PATH".into(), root.display().to_string()),
        ],
        ..Default::default()
    });
    let err = bad_adapter
        .open_session()
        .await
        .expect_err("relative NEXUS_OPENCODE_BIN must fail closed");
    assert!(
        err.to_string()
            .contains("must be an absolute executable path"),
        "{err}"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn hermes_adapter_honors_nexus_hermes_bin_ignores_empty_acp_cmd_and_fails_closed() {
    let _lock = env_lock().await;
    let _restore = EnvRestore::capture(&[
        "NEXUS_HERMES_ACP_CMD",
        "NEXUS_HERMES_ACP_ARGS",
        "NEXUS_HERMES_BIN",
        "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
        "NEXUS_SKIP_AGENT_HOOK_INSTALL",
    ]);
    for key in [
        "NEXUS_HERMES_ACP_CMD",
        "NEXUS_HERMES_ACP_ARGS",
        "NEXUS_HERMES_BIN",
    ] {
        std::env::remove_var(key);
    }
    std::env::set_var("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1");
    std::env::set_var("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1");

    let root = temp_dir("hermes");
    let custom_bin = root.join("custom-hermes");
    write_executable(&custom_bin, "#!/bin/sh\nexit 0\n");
    let custom_canon = std::fs::canonicalize(&custom_bin).unwrap_or_else(|_| custom_bin.clone());

    // Empty NEXUS_HERMES_ACP_CMD is ignored and falls through to NEXUS_HERMES_BIN.
    let env = vec![
        ("NEXUS_HERMES_ACP_CMD".into(), "".into()),
        (
            "NEXUS_HERMES_BIN".into(),
            custom_bin.to_string_lossy().into_owned(),
        ),
        ("PATH".into(), String::new()),
    ];
    let cmd = hermes_command_in_context(Some(&root), &env).unwrap();
    assert_eq!(cmd.program, custom_canon.to_string_lossy());
    assert_eq!(cmd.args, vec!["acp", "--accept-hooks"]);

    let adapter = HermesAdapter::new(LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env,
        ..Default::default()
    });
    assert_eq!(adapter.command().program, custom_canon.to_string_lossy());
    assert_eq!(adapter.command().args, vec!["acp", "--accept-hooks"]);

    // Missing hermes on PATH fails closed with actionable error.
    let empty_dir = root.join("empty");
    std::fs::create_dir_all(&empty_dir).unwrap();
    let missing_adapter = HermesAdapter::new(LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![("PATH".into(), empty_dir.display().to_string())],
        ..Default::default()
    });
    let err = missing_adapter
        .open_session()
        .await
        .expect_err("missing hermes must fail closed");
    let msg = err.to_string();
    assert!(msg.contains("hermes"), "{msg}");
    assert!(msg.contains("NEXUS_HERMES_BIN"), "{msg}");

    // Relative NEXUS_HERMES_BIN fails closed without falling back to PATH.
    let bad_adapter = HermesAdapter::new(LaunchCtx {
        cwd: Some(root.to_string_lossy().into_owned()),
        env: vec![("NEXUS_HERMES_BIN".into(), "./custom-hermes".into())],
        ..Default::default()
    });
    let rel_err = bad_adapter
        .open_session()
        .await
        .expect_err("relative NEXUS_HERMES_BIN must fail closed");
    assert!(
        rel_err
            .to_string()
            .contains("must be an absolute executable path"),
        "{rel_err}"
    );

    let _ = std::fs::remove_dir_all(&root);
}
