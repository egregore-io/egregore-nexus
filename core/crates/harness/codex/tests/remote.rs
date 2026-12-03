use nexus_harness_codex::{
    remote_command_with_executable, remote_command_with_policy,
    remote_resume_command_with_executable, CodexPolicy,
};

fn argv(command: portable_pty::CommandBuilder) -> Vec<String> {
    command
        .get_argv()
        .iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn native_windows_executable_preserves_loopback_endpoint() {
    let args = argv(remote_command_with_executable(
        "C:\\tools\\codex.exe",
        "ws://127.0.0.1:43127",
        Some("C:\\workspace"),
        &[],
    ));

    assert_eq!(
        args.first().map(String::as_str),
        Some("C:\\tools\\codex.exe")
    );
    assert!(args
        .windows(2)
        .any(|pair| pair == ["--remote", "ws://127.0.0.1:43127"]));
}

#[test]
fn resume_places_native_tail_before_thread_id() {
    let thread_id = "00000000-0000-4000-8000-000000000104";
    let args = argv(remote_resume_command_with_executable(
        "/usr/bin/codex",
        "/tmp/codex.sock",
        thread_id,
        Some("/work/project"),
        &["--model".to_string(), "gpt-5-codex".to_string()],
    ));

    let model = args
        .iter()
        .position(|argument| argument == "--model")
        .expect("model flag");
    let thread = args
        .iter()
        .position(|argument| argument == thread_id)
        .expect("thread id");
    assert!(model < thread);
    assert_eq!(args.get(model + 1).map(String::as_str), Some("gpt-5-codex"));
    assert!(args
        .windows(2)
        .any(|pair| pair == ["--remote", "unix:///tmp/codex.sock"]));
}

#[test]
fn remote_resume_inherits_server_permissions() {
    let args = argv(remote_resume_command_with_executable(
        "codex",
        "/tmp/codex.sock",
        "stored-thread",
        None,
        &[],
    ));
    assert!(
        !args
            .iter()
            .any(|arg| arg == "--dangerously-bypass-approvals-and-sandbox"),
        "{args:?}"
    );
}

const BYPASS: &str = "--dangerously-bypass-approvals-and-sandbox";

/// T-473: an autonomous launch keeps today's never-ask TUI bypass; startup hygiene stays.
#[test]
fn autonomous_remote_tui_keeps_todays_bypass() {
    let args = argv(remote_command_with_policy(
        "codex",
        "/tmp/codex.sock",
        None,
        &[],
        CodexPolicy::Autonomous,
    ));
    assert_eq!(
        args.iter().filter(|arg| *arg == BYPASS).count(),
        1,
        "{args:?}"
    );
    assert!(args
        .iter()
        .any(|arg| arg == "--dangerously-bypass-hook-trust"));
    assert!(args
        .iter()
        .any(|arg| arg == "check_for_update_on_startup=false"));

    // A user-supplied bypass is not duplicated.
    let args = argv(remote_command_with_policy(
        "codex",
        "/tmp/codex.sock",
        None,
        &[BYPASS.to_string()],
        CodexPolicy::Autonomous,
    ));
    assert_eq!(
        args.iter().filter(|arg| *arg == BYPASS).count(),
        1,
        "{args:?}"
    );
}

/// T-473: a user-owned policy gets no bypass; the user's own flags pass through unchanged.
#[test]
fn user_owned_remote_tui_keeps_the_users_policy() {
    let user = vec!["--ask-for-approval".to_string(), "on-request".to_string()];
    let args = argv(remote_command_with_policy(
        "codex",
        "/tmp/codex.sock",
        None,
        &user,
        CodexPolicy::resolve(None, &user),
    ));
    assert!(!args.iter().any(|arg| arg == BYPASS), "{args:?}");
    assert!(args
        .windows(2)
        .any(|pair| pair == ["--ask-for-approval", "on-request"]));
}

/// T-473: Codex exits on permission overrides during a remote resume. Policy flags are dropped
/// from the resume tail (the app-server thread carries the policy); other native args stay in order.
#[test]
fn remote_resume_drops_policy_flags_and_keeps_the_rest() {
    let tail: Vec<String> = [
        "--sandbox",
        "read-only",
        "--model",
        "gpt-5-codex",
        "-a",
        "on-request",
        "-c",
        "approval_policy=\"never\"",
        "-c",
        "model_reasoning_effort=high",
        "--ask-for-approval=untrusted",
        "--full-auto",
        BYPASS,
        "--config=sandbox_mode=read-only",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let args = argv(remote_resume_command_with_executable(
        "codex",
        "/tmp/codex.sock",
        "stored-thread",
        None,
        &tail,
    ));
    for banned in [
        "--sandbox",
        "read-only",
        "-a",
        "on-request",
        "approval_policy=\"never\"",
        "--ask-for-approval=untrusted",
        "--full-auto",
        BYPASS,
        "--config=sandbox_mode=read-only",
    ] {
        assert!(
            !args.iter().any(|arg| arg == banned),
            "{banned} kept: {args:?}"
        );
    }
    let kept: Vec<&str> = args
        .iter()
        .map(String::as_str)
        .skip_while(|arg| *arg != "--model")
        .collect();
    assert_eq!(
        kept,
        [
            "--model",
            "gpt-5-codex",
            "-c",
            "model_reasoning_effort=high",
            "stored-thread"
        ]
    );
}
