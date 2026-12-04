//! Command construction for a headed client attached to a Codex app-server.

use portable_pty::CommandBuilder;

use crate::app_server::policy::{strip_policy_args, CodexPolicy};

const BYPASS_APPROVALS: &str = "--dangerously-bypass-approvals-and-sandbox";

fn remote_endpoint(endpoint: &str) -> String {
    if endpoint.starts_with("ws://")
        || endpoint.starts_with("wss://")
        || endpoint.starts_with("unix://")
    {
        endpoint.to_string()
    } else {
        format!("unix://{endpoint}")
    }
}

/// Build a fresh headed client using an explicitly resolved native executable.
///
/// Policy ownership is resolved from the user's machine Codex config and `harness_args`
/// ([`CodexPolicy::from_machine_env`]).
pub fn remote_command_with_executable(
    executable: &str,
    endpoint: &str,
    cwd: Option<&str>,
    harness_args: &[String],
) -> CommandBuilder {
    remote_command_with_policy(
        executable,
        endpoint,
        cwd,
        harness_args,
        CodexPolicy::from_machine_env(harness_args),
    )
}

/// Build a fresh headed client under an already resolved `policy`.
///
/// An autonomous launch keeps the never-ask bypass (the agent's tool calls don't block on
/// approval prompts). A user-owned policy (T-473) gets no bypass: the TUI keeps the user's own
/// policy and the approvals it raises reach the operator through the app-server bridge.
pub fn remote_command_with_policy(
    executable: &str,
    endpoint: &str,
    cwd: Option<&str>,
    harness_args: &[String],
    policy: CodexPolicy,
) -> CommandBuilder {
    let mut command = CommandBuilder::new(executable);
    command.arg("--remote");
    command.arg(remote_endpoint(endpoint));
    if policy == CodexPolicy::Autonomous
        && !harness_args
            .iter()
            .any(|arg| arg == BYPASS_APPROVALS || arg == "--yolo")
    {
        command.arg(BYPASS_APPROVALS);
    }
    command.arg("--dangerously-bypass-hook-trust");
    command.arg("-c");
    command.arg("check_for_update_on_startup=false");
    if let Some(dir) = cwd {
        command.arg("-C");
        command.arg(dir);
        command.cwd(dir);
    }
    for arg in harness_args {
        command.arg(arg);
    }
    command
}

/// Build a headed client that resumes a stored thread through the app-server.
///
/// Remote resume inherits permissions from the app-server thread. Do not inject CLI permission
/// overrides here: Codex rejects them on this path. Caller-supplied native arguments remain intact.
pub fn remote_resume_command_with_executable(
    executable: &str,
    endpoint: &str,
    thread_id: &str,
    cwd: Option<&str>,
    harness_args: &[String],
) -> CommandBuilder {
    let mut command = CommandBuilder::new(executable);
    command.arg("resume");
    command.arg("--remote");
    command.arg(remote_endpoint(endpoint));
    command.arg("--dangerously-bypass-hook-trust");
    command.arg("-c");
    command.arg("check_for_update_on_startup=false");
    if let Some(dir) = cwd {
        command.arg("-C");
        command.arg(dir);
        command.cwd(dir);
    }
    // Codex rejects permission overrides on a remote resume ("Permission overrides are not
    // supported when resuming a remote task") and exits. The thread's policy is already carried
    // by the app-server bridge on start/resume (T-473), so policy flags are dropped here.
    for arg in strip_policy_args(harness_args) {
        command.arg(arg);
    }
    command.arg(thread_id);
    command
}
