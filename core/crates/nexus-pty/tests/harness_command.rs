use nexus_pty::command::harness_command;

fn argv(command: portable_pty::CommandBuilder) -> Vec<String> {
    command
        .get_argv()
        .iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn claude_command_wires_the_nexus_bus_mcp_and_is_interactive() {
    let args = argv(harness_command(
        "claude",
        "alpha",
        "default",
        "/usr/bin/nexus",
        None,
    ));

    assert!(!args.iter().any(|argument| argument == "--print"));
    assert!(!args.iter().any(|argument| argument == "--output-format"));
    let joined = args.join(" ");
    assert!(joined.contains("--mcp-config"));
    assert!(joined.contains("\"--as\""));
    assert!(joined.contains("alpha"));
}

#[test]
fn codex_command_uses_c_override_not_mcp_config() {
    let args = argv(harness_command(
        "codex",
        "alpha",
        "lens",
        "/usr/bin/nexus",
        None,
    ));

    let override_index = args
        .iter()
        .position(|argument| argument == "-c")
        .expect("Codex must pass a -c override");
    assert!(args[override_index + 1].starts_with("mcp_servers.nexus-bus="));
    assert!(args
        .iter()
        .any(|argument| argument == "--dangerously-bypass-approvals-and-sandbox"));
    assert!(!args.iter().any(|argument| argument == "--mcp-config"));
}

#[test]
fn opencode_command_is_bare() {
    let args = argv(harness_command(
        "opencode",
        "alpha",
        "qa",
        "/usr/bin/nexus",
        None,
    ));

    assert_eq!(args, ["opencode"]);
}

#[test]
fn hermes_command_uses_gateway_run() {
    let args = argv(harness_command(
        "hermes",
        "alpha",
        "qa",
        "/usr/bin/nexus",
        None,
    ));

    assert_eq!(args, ["hermes", "gateway", "run"]);
}

#[test]
fn resolved_absolute_executable_paths_preserve_harness_arguments() {
    let claude_args = argv(harness_command(
        "/opt/custom/bin/claude",
        "alpha",
        "default",
        "/usr/bin/nexus",
        None,
    ));
    assert_eq!(claude_args[0], "/opt/custom/bin/claude");
    assert!(claude_args.iter().any(|arg| arg == "--mcp-config"));

    let codex_args = argv(harness_command(
        "/opt/custom/bin/codex",
        "alpha",
        "lens",
        "/usr/bin/nexus",
        None,
    ));
    assert_eq!(codex_args[0], "/opt/custom/bin/codex");
    assert!(codex_args.iter().any(|arg| arg == "-c"));

    let hermes_args = argv(harness_command(
        "/opt/custom/bin/hermes",
        "alpha",
        "qa",
        "/usr/bin/nexus",
        None,
    ));
    assert_eq!(hermes_args, ["/opt/custom/bin/hermes", "gateway", "run"]);
}
