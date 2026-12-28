#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use nexus_agent::adapter::engine::{HarnessCommand, OPENCODE_ACP_UPGRADE_MESSAGE};
use nexus_agent::adapter::{Adapter, OpenCodeAdapter};
use nexus_common::NexusError;

fn write_executable_script(name: &str, body: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "nexus-opencode-legacy-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("opencode");
    std::fs::write(&script, body).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    (dir, script)
}

#[tokio::test]
async fn legacy_opencode_unknown_acp_command_on_stderr_returns_plain_update_sentence() {
    let (dir, script) = write_executable_script(
        "stderr-unknown",
        "#!/bin/sh\necho \"Error: unknown command 'acp' for opencode\" >&2\nexit 1\n",
    );
    let adapter = OpenCodeAdapter::with_command(HarnessCommand {
        program: script.to_string_lossy().into_owned(),
        args: vec!["acp".into()],
        ..Default::default()
    });
    let err = adapter
        .open_session()
        .await
        .expect_err("legacy opencode without acp must fail");
    let _ = std::fs::remove_dir_all(&dir);

    match err {
        NexusError::PreconditionFailed { message, .. } => {
            assert_eq!(message, OPENCODE_ACP_UPGRADE_MESSAGE);
        }
        other => panic!("expected PreconditionFailed with update sentence, got: {other:?}"),
    }
}

#[tokio::test]
async fn legacy_opencode_printing_top_level_usage_on_stdout_returns_plain_update_sentence() {
    let (dir, script) = write_executable_script(
        "stdout-usage",
        "#!/bin/sh\necho \"Usage: opencode [options] [prompt]\"\necho \"Commands:\"\necho \"  run   Run a prompt\"\nexit 0\n",
    );
    let adapter = OpenCodeAdapter::with_command(HarnessCommand {
        program: script.to_string_lossy().into_owned(),
        args: vec!["acp".into()],
        ..Default::default()
    });
    let err = adapter
        .open_session()
        .await
        .expect_err("legacy opencode printing top-level usage must fail");
    let _ = std::fs::remove_dir_all(&dir);

    match err {
        NexusError::PreconditionFailed { message, .. } => {
            assert_eq!(message, OPENCODE_ACP_UPGRADE_MESSAGE);
        }
        other => panic!("expected PreconditionFailed with update sentence, got: {other:?}"),
    }
}

#[tokio::test]
async fn modern_opencode_crashing_on_startup_is_not_misclassified_as_outdated() {
    let (dir, script) = write_executable_script(
        "modern-crash",
        r#"#!/bin/sh
if [ "$1" = "acp" ] && [ "$2" = "--help" ]; then
  echo "DESCRIPTION"
  echo "  Start an Agent Client Protocol server"
  echo "USAGE"
  echo "  opencode acp [flags]"
  exit 0
fi
echo "fatal: broken config file" >&2
exit 1
"#,
    );
    let adapter = OpenCodeAdapter::with_command(HarnessCommand {
        program: script.to_string_lossy().into_owned(),
        args: vec!["acp".into()],
        ..Default::default()
    });
    let err = adapter
        .open_session()
        .await
        .expect_err("crashing modern opencode must fail");
    let _ = std::fs::remove_dir_all(&dir);

    match err {
        NexusError::Adapter(msg) => {
            assert!(
                msg.contains("before ACP initialize completed"),
                "unexpected error message: {msg}"
            );
        }
        other => panic!("modern opencode crash must stay Adapter error, got: {other:?}"),
    }
}
