#![cfg(test)]

use super::*;
use clap::Parser;

fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).unwrap()
}

#[test]
fn clap_parses_every_documented_subcommand() {
    parse(&["launch", "claude"]);
    parse(&["launch", "claude", "--detach"]);
    parse(&["register", "--name", "ben"]);
    parse(&["whoami"]);
    parse(&["resume", "claude"]);
    parse(&["resume", "s_123"]);
    parse(&["attach", "claude"]);
    parse(&["members"]);
    parse(&["members", "--include-offline", "--presence"]);
    parse(&["threads", "--mine"]);
    parse(&["topics", "--subscribed"]);
    parse(&["dm", "ben", "-m", "hi"]);
    parse(&["dm", "ben", "--stdin"]);
    parse(&["post", "backend", "-m", "plan"]);
    parse(&["post", "backend", "--stdin"]);
    parse(&["reply", "-m", "on it"]);
    parse(&["reply", "--stdin"]);
    parse(&["publish", "ci", "-m", "green"]);
    parse(&["publish", "ci", "--stdin"]);
    parse(&["send", "--to", "ben", "-m", "hi"]);
    parse(&["send", "--to", "ben", "--stdin"]);
    parse(&["thread", "new", "backend", "--member", "dylan"]);
    parse(&["thread", "join", "backend"]);
    parse(&["thread", "leave", "backend"]);
    parse(&["thread", "archive", "backend"]);
    parse(&["thread", "delete", "backend"]);
    parse(&["thread", "members", "backend"]);
    parse(&["status", "paused", "--work", "compacting"]);
    parse(&["status"]);
    parse(&["subscribe", "ci", "--group", "workers"]);
    parse(&["unsubscribe", "ci"]);
    parse(&["search", "auth refactor", "--hybrid", "--with", "ben"]);
    parse(&["history", "--with", "ben", "--limit", "50"]);
    parse(&["read", "m_01"]);
    parse(&["admin", "route", "n_01", "--to", "ben"]);
    parse(&["admin", "spawn", "codex", "--name", "dylan"]);
    parse(&["admin", "remove", "dylan"]);
    parse(&["admin", "delete", "dylan"]);
    parse(&["admin", "channel", "create", "ci"]);
    parse(&["admin", "assign-role", "ben", "lead"]);
    parse(&["admin", "assign-project", "ben", "--project", "lens"]);
    parse(&["admin", "grant-tier", "ben", "admin"]);
    parse(&["admin", "monitor", "--follow"]);
    parse(&["source", "register", "gh-ci", "--topic", "ci.events"]);
    parse(&["source", "ls"]);
    parse(&["source", "show", "gh-ci"]);
    parse(&["source", "enable", "gh-ci"]);
    parse(&["source", "disable", "gh-ci"]);
    parse(&["source", "rotate", "gh-ci"]);
    parse(&["source", "rm", "gh-ci"]);
    parse(&["push", "myapp", "-m", "deploy done"]);
    parse(&[
        "push",
        "myapp",
        "--topic",
        "ci",
        "--summary",
        "s",
        "-m",
        "body",
    ]);
    parse(&["push", "myapp", "--json"]);
    parse(&["agents", "list"]);
    parse(&["listen"]);
    parse(&["listen", "--timeout-ms", "5000", "--max", "10", "--once"]);
    parse(&["mcp", "--as", "alpha", "--project", "lens"]);
    parse(&["mcp-hub"]);
    parse(&["mcp-hub", "run", "--bind", "127.0.0.1:4102"]);
    parse(&["mcp-hub", "run", "--bind", "127.0.0.1:4102", "--allow-stub-broker"]);
    parse(&["mcp-hub", "doctor"]);
    parse(&["mcp-hub", "install"]);
    parse(&["mcp-hub", "install", "--bind", "127.0.0.1:4102", "--no-playwright"]);
    parse(&["mcp-hub", "uninstall"]);
    parse(&["mcp-hub", "start"]);
    parse(&["mcp-hub", "stop"]);
    parse(&["mcp-hub", "restart"]);
    parse(&["mcp-hub", "status"]);
    parse(&["--json", "whoami"]);
}

#[test]
fn assign_project_parses_name_and_project_flag() {
    let cli = parse(&["admin", "assign-project", "ben", "--project", "lens"]);
    match cli.command {
        Command::Admin(commands::admin::AdminCmd::AssignProject { name, project }) => {
            assert_eq!(name, "ben");
            assert_eq!(project, "lens");
        }
        other => panic!("expected AssignProject, got {:?}", other),
    }
}

#[test]
fn admin_route_help_names_notification_audit_id() {
    use clap::CommandFactory;

    let mut command = Cli::command();
    let admin = command
        .find_subcommand_mut("admin")
        .expect("admin subcommand");
    let route = admin
        .find_subcommand_mut("route")
        .expect("admin route subcommand");
    let mut help = Vec::new();
    route.write_long_help(&mut help).unwrap();
    let help = String::from_utf8(help).unwrap();

    assert!(help.contains("notification audit id"), "{help}");
}

#[test]
fn agents_list_parses_correctly() {
    let cli = parse(&["agents", "list"]);
    assert!(matches!(
        cli.command,
        Command::Agents(commands::agents::AgentsCmd::List)
    ));
}

#[test]
fn json_flag_is_global_and_parsed() {
    let cli = parse(&["--json", "whoami"]);
    assert!(cli.global.json);
    let cli2 = parse(&["whoami", "--json"]);
    assert!(cli2.global.json);
}

const MESSAGING: [&str; 14] = [
    "dm",
    "post",
    "reply",
    "publish",
    "send",
    "notify",
    "read",
    "history",
    "search",
    "listen",
    "threads",
    "topics",
    "subscribe",
    "unsubscribe",
];

/// Each flat pre-1.0 form and its `nexus msg` form, with identical arguments.
const MESSAGING_CASES: [&[&str]; 14] = [
    &["dm", "ben", "-m", "hi"],
    &["post", "backend", "--stdin"],
    &["reply", "-m", "on it"],
    &["publish", "ci", "-m", "green"],
    &["send", "--to", "ben", "-m", "hi"],
    &["notify", "--target", "thread:release", "build finished"],
    &["read", "m_01"],
    &["history", "--with", "ben", "--limit", "50"],
    &["search", "auth refactor", "--hybrid", "--with", "ben"],
    &["listen", "--timeout-ms", "5000", "--max", "10", "--once"],
    &["threads", "--mine"],
    &["topics", "--subscribed"],
    &["subscribe", "ci", "--group", "workers"],
    &["unsubscribe", "ci"],
];

fn msg_args(cli: Cli) -> String {
    match cli.command {
        Command::Msg(cmd) => format!("{cmd:?}"),
        other => panic!("expected nexus msg, got {other:?}"),
    }
}

/// The hidden flat alias, rewritten as the `MsgCmd` it forwards to.
fn flat_as_msg(cli: Cli) -> String {
    let cmd = match cli.command {
        Command::Dm(a) => MsgCmd::Dm(a),
        Command::Post(a) => MsgCmd::Post(a),
        Command::Reply(a) => MsgCmd::Reply(a),
        Command::Publish(a) => MsgCmd::Publish(a),
        Command::Send(a) => MsgCmd::Send(a),
        Command::Notify(a) => MsgCmd::Notify(a),
        Command::Read(a) => MsgCmd::Read(a),
        Command::History(a) => MsgCmd::History(a),
        Command::Search(a) => MsgCmd::Search(a),
        Command::Listen(a) => MsgCmd::Listen(a),
        Command::Threads(a) => MsgCmd::Threads(a),
        Command::Topics(a) => MsgCmd::Topics(a),
        Command::Subscribe(a) => MsgCmd::Subscribe(a),
        Command::Unsubscribe(a) => MsgCmd::Unsubscribe(a),
        other => panic!("expected a flat messaging alias, got {other:?}"),
    };
    format!("{cmd:?}")
}

#[test]
fn msg_group_and_flat_aliases_parse_identical_arguments() {
    for case in MESSAGING_CASES {
        let flat = flat_as_msg(parse(case));
        let grouped = msg_args(parse(&[&["msg"][..], case].concat()));
        assert_eq!(flat, grouped, "{case:?}");
    }
}

#[test]
fn global_flags_apply_inside_the_msg_group() {
    let cli = parse(&["msg", "read", "m_01", "--json"]);
    assert!(cli.global.json);
    let cli = parse(&["--json", "-q", "msg", "dm", "ben", "-m", "hi"]);
    assert!(cli.global.json && cli.global.quiet);
}

#[test]
fn thread_list_is_the_canonical_thread_lister() {
    let cli = parse(&["thread", "list", "--mine"]);
    match cli.command {
        Command::Thread(commands::threads::ThreadCmd::List(args)) => assert!(args.mine),
        other => panic!("expected thread list, got {other:?}"),
    }
    let cli = parse(&["msg", "threads", "--mine"]);
    assert!(matches!(cli.command, Command::Msg(MsgCmd::Threads(ref a)) if a.mine));
}

/// Subcommand names listed in a clap help page's `Commands:` section.
fn listed_commands(help: &str) -> Vec<String> {
    help.lines()
        .skip_while(|line| !line.starts_with("Commands:"))
        .skip(1)
        .take_while(|line| line.starts_with("  ") || line.is_empty())
        .filter(|line| line.starts_with("  ") && !line.starts_with("   "))
        .filter_map(|line| line.split_whitespace().next().map(str::to_owned))
        .collect()
}

fn help_of(path: &[&str]) -> String {
    use clap::CommandFactory;

    let mut command = Cli::command();
    let mut current = &mut command;
    for name in path {
        current = current
            .find_subcommand_mut(name)
            .unwrap_or_else(|| panic!("{name} subcommand"));
    }
    let mut help = Vec::new();
    current.write_help(&mut help).unwrap();
    String::from_utf8(help).unwrap()
}

#[test]
fn root_help_lists_msg_and_hides_the_flat_messaging_commands() {
    let listed = listed_commands(&help_of(&[]));
    assert!(listed.iter().any(|name| name == "msg"), "{listed:?}");
    assert!(listed.iter().any(|name| name == "thread"), "{listed:?}");
    for name in MESSAGING {
        assert!(
            !listed.iter().any(|listed| listed == name),
            "{name} in {listed:?}"
        );
    }
}

#[test]
fn msg_help_lists_all_fourteen_messaging_commands() {
    let listed = listed_commands(&help_of(&["msg"]));
    for name in MESSAGING {
        assert!(
            listed.iter().any(|listed| listed == name),
            "{name} missing from {listed:?}"
        );
    }
}

#[test]
fn thread_help_lists_list() {
    let listed = listed_commands(&help_of(&["thread"]));
    assert!(listed.iter().any(|name| name == "list"), "{listed:?}");
}
