use clap::Parser;
use nexus::cli::Cli;

fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).unwrap()
}

#[test]
fn agents_identity_commands_parse() {
    parse(&["agents", "create", "blake", "--harness", "codex"]);
    parse(&["agents", "show", "blake"]);
    parse(&[
        "agents",
        "credentials",
        "create",
        "blake",
        "--purpose",
        "runtime",
        "--label",
        "local",
    ]);
    parse(&["agents", "credentials", "revoke", "cred_123"]);
    parse(&["agents", "runtimes", "blake"]);
}

#[test]
fn t1234_agents_update_takes_an_approval_mode() {
    for mode in ["auto", "accept-edits", "ask", "skip-all"] {
        parse(&["agents", "update", "blake", "--mode", mode]);
    }
    parse(&["agents", "update", "blake", "--auto-reply", "off"]);
    parse(&[
        "agents",
        "update",
        "blake",
        "--mode",
        "ask",
        "--auto-reply",
        "all",
    ]);
    let invalid = |args: &[&str]| {
        Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).is_err()
    };
    assert!(invalid(&["agents", "update", "blake", "--mode", "yolo"]));
    assert!(
        invalid(&["agents", "update", "blake"]),
        "at least one setting is required"
    );
}
