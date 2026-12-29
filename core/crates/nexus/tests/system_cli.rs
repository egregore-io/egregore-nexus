//! T-898: `nexus admin scripts list|show|revoke|restore` (thin operator CLI over the slice-1
//! daemon IPC methods). Slice 2 shipped it as `nexus system`; Owner 12-10 moved it under
//! `nexus admin scripts` with no alias.

#![recursion_limit = "256"]

use std::sync::Arc;

use clap::Parser;
use nexus::cli::ambient::with_test_env_vars;
use nexus::cli::commands::admin::AdminCmd;
use nexus::cli::commands::admin_scripts::{self as scripts, ScriptNameArgs, ScriptsCmd};
use nexus::cli::{Cli, Command};
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{ProcessProvenanceProbe, ProcessSnapshot};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::{json, Value};

const SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).unwrap()
}

fn scripts_cmd(args: &[&str]) -> ScriptsCmd {
    match parse(args).command {
        Command::Admin(AdminCmd::Scripts(a)) => scripts::resolve_admin_scripts_cmd(a).unwrap(),
        _ => panic!("not an admin scripts command"),
    }
}

fn name_args(name: &str) -> ScriptNameArgs {
    ScriptNameArgs { name: name.into() }
}

#[test]
fn scripts_verbs_parse_with_json_in_either_position() {
    assert_eq!(scripts_cmd(&["admin", "scripts", "list"]), ScriptsCmd::List);
    assert_eq!(
        scripts_cmd(&["admin", "scripts", "show", "backup-job"]),
        ScriptsCmd::Show(name_args("backup-job"))
    );
    assert_eq!(
        scripts_cmd(&["admin", "scripts", "revoke", "backup-job"]),
        ScriptsCmd::Revoke(name_args("backup-job"))
    );
    assert_eq!(
        scripts_cmd(&["admin", "scripts", "restore", "backup-job"]),
        ScriptsCmd::Restore(name_args("backup-job"))
    );
    assert!(parse(&["--json", "admin", "scripts", "list"]).global.json);
    assert!(parse(&["admin", "scripts", "list", "--json"]).global.json);
}

#[test]
fn deferred_subcommands_and_missing_names_are_rejected() {
    for args in [
        &["admin", "scripts", "scope", "backup-job"][..],
        &["admin", "scripts", "export", "backup-job"][..],
        &["admin", "scripts", "ensure", "backup-job"][..],
        &["admin", "scripts", "show"][..],
        &["admin", "scripts", "revoke"][..],
    ] {
        assert!(
            Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied())).is_err(),
            "{args:?} must not parse"
        );
    }
}

#[test]
fn requests_map_to_the_slice_one_daemon_methods() {
    assert_eq!(
        scripts::method_and_params(&ScriptsCmd::List),
        ("local.system.list", Value::Null)
    );
    assert_eq!(
        scripts::method_and_params(&ScriptsCmd::Show(name_args("a"))),
        ("local.system.show", json!({"name": "a"}))
    );
    assert_eq!(
        scripts::method_and_params(&ScriptsCmd::Revoke(name_args("a"))),
        ("local.system.revoke", json!({"name": "a"}))
    );
    assert_eq!(
        scripts::method_and_params(&ScriptsCmd::Restore(name_args("a"))),
        ("local.system.restore", json!({"name": "a"}))
    );
}

#[test]
fn human_rendering_is_concise_and_names_the_essentials() {
    let list = json!([{
        "agentId": "a_1", "name": "backup-job", "owner": "Owner", "state": "active",
        "fingerprint": {"path": "/opt/backup.py", "sha256": SHA},
        "lastSeenAt": null, "createdAt": 1
    }]);
    let text = scripts::render(&ScriptsCmd::List, &list);
    assert!(text.contains("backup-job"), "{text}");
    assert!(text.contains("active"), "{text}");
    assert!(text.contains("NAME"), "header row: {text}");
    assert_eq!(
        scripts::render(&ScriptsCmd::List, &json!([])),
        "no system identities"
    );

    let show = json!({
        "agentId": "a_1", "name": "backup-job", "owner": "Owner", "state": "revoked",
        "fingerprint": {"path": "/opt/backup.py", "sha256": SHA},
        "lastSeenAt": null, "createdAt": 1,
        "activity": [{"event": "created", "at": 1}, {"event": "revoked", "at": 2}]
    });
    let text = scripts::render(&ScriptsCmd::Show(name_args("backup-job")), &show);
    assert!(
        text.contains("backup-job") && text.contains("revoked"),
        "{text}"
    );
    assert!(text.contains("/opt/backup.py"), "{text}");
    assert!(
        text.contains("created") && text.contains("revoked"),
        "{text}"
    );

    let revoked = json!({"agentId": "a_1", "name": "backup-job", "state": "revoked", "revokedCredentials": 2});
    let text = scripts::render(&ScriptsCmd::Revoke(name_args("backup-job")), &revoked);
    assert!(
        text.contains("backup-job") && text.contains("revoked"),
        "{text}"
    );
    assert!(text.contains('2'), "{text}");
    let restored = json!({"agentId": "a_1", "name": "backup-job", "state": "active"});
    let text = scripts::render(&ScriptsCmd::Restore(name_args("backup-job")), &restored);
    assert!(
        text.contains("backup-job") && text.contains("active"),
        "{text}"
    );
}

#[test]
fn agent_shells_are_refused_before_any_daemon_call() {
    // A full agent identity, a bare agent-shell marker, and a half identity must all refuse.
    for vars in [
        vec![
            ("NEXUS_NAME", Some("clara")),
            ("NEXUS_CLIENT_KEY", Some("ck_clara")),
        ],
        vec![
            ("NEXUS_NAME", None),
            ("NEXUS_CLIENT_KEY", None),
            ("CLAUDECODE", Some("1")),
        ],
        vec![("NEXUS_NAME", Some("clara")), ("NEXUS_CLIENT_KEY", None)],
    ] {
        let mut env = vec![
            ("NEXUS_AGENT_ID", None),
            ("NEXUS_SESSION_ID", None),
            ("NEXUS_AGENT", None),
            ("NEXUS_MCP_TOKEN", None),
            ("CLAUDECODE", None),
        ];
        env.extend(vars);
        let home = tempfile::tempdir().unwrap();
        let home_path = home.path().to_path_buf();
        let error = with_test_env_vars(&env, || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(scripts::execute(&home_path, &ScriptsCmd::List))
        })
        .expect_err("agent shell must be refused");
        assert_eq!(error.code, codes::UNAUTHORIZED, "{}", error.message);
    }
}

struct CleanProbe {
    pid: u32,
    euid: u32,
}

impl ProcessProvenanceProbe for CleanProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        if pid == self.pid {
            return Ok(ProcessSnapshot {
                pid,
                ppid: Some(1),
                comm: Some("nexus".into()),
                cmdline: vec!["nexus".into(), "admin".into(), "scripts".into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-kitty-1.scope\n"
                        .into(),
                ),
            });
        }
        if pid == 1 {
            return Ok(ProcessSnapshot {
                pid,
                ppid: None,
                comm: Some("systemd".into()),
                cmdline: vec!["/sbin/init".into()],
                cgroup_text: Some("0::/init.scope\n".into()),
            });
        }
        Err(format!("unknown pid {pid}"))
    }
}

fn operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Owner".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn current_euid() -> u32 {
    #[cfg(unix)]
    {
        unsafe { libc::geteuid() }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

#[tokio::test]
async fn cli_round_trips_against_a_live_daemon_ipc() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let home = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t898-cli".into(),
        home.path(),
        Arc::new(CleanProbe {
            pid: std::process::id(),
            euid: current_euid(),
        }),
    )
    .unwrap();

    // The SDK side (not the CLI) creates the identity.
    let ensured = daemon_ipc::call_daemon_ipc(
        home.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "ensure".into(),
            caller: Some(operator()),
            call: DaemonIpcCall::Query {
                method: "local.system.ensure".into(),
                params: json!({"name": "backup-job",
                    "fingerprint": {"path": "/opt/backup.py", "sha256": SHA}}),
            },
        },
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(ensured.error.is_none(), "{:?}", ensured.error);

    let list = scripts::execute_as_operator(home.path(), &ScriptsCmd::List)
        .await
        .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["name"], "backup-job");
    assert_eq!(list[0]["state"], "active");

    let show =
        scripts::execute_as_operator(home.path(), &ScriptsCmd::Show(name_args("backup-job")))
            .await
            .unwrap();
    assert_eq!(show["fingerprint"]["path"], "/opt/backup.py");
    assert!(show["activity"].as_array().unwrap().len() >= 1);

    let revoked =
        scripts::execute_as_operator(home.path(), &ScriptsCmd::Revoke(name_args("backup-job")))
            .await
            .unwrap();
    assert_eq!(revoked["state"], "revoked");
    let show =
        scripts::execute_as_operator(home.path(), &ScriptsCmd::Show(name_args("backup-job")))
            .await
            .unwrap();
    assert_eq!(show["state"], "revoked");

    let restored =
        scripts::execute_as_operator(home.path(), &ScriptsCmd::Restore(name_args("backup-job")))
            .await
            .unwrap();
    assert_eq!(restored["state"], "active");

    let missing =
        scripts::execute_as_operator(home.path(), &ScriptsCmd::Show(name_args("no-such-job")))
            .await
            .expect_err("unknown identity is an error");
    assert!(!missing.message.is_empty());

    ipc.shutdown().await;
}

/// script management lives under `nexus admin scripts`; `nexus system` is removed
/// outright (no alias).
#[test]
fn script_management_lives_under_admin_scripts_and_nexus_system_is_gone() {
    let parse_result =
        |args: &[&str]| Cli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied()));
    for args in [
        &["admin", "scripts", "list"][..],
        &["admin", "scripts", "show", "backup-job"][..],
        &["admin", "scripts", "revoke", "backup-job"][..],
        &["admin", "scripts", "restore", "backup-job"][..],
        &["admin", "scripts", "list", "--json"][..],
    ] {
        assert!(parse_result(args).is_ok(), "{args:?} must parse");
    }
    for args in [
        &["system", "list"][..],
        &["system", "show", "backup-job"][..],
    ] {
        assert!(parse_result(args).is_err(), "{args:?} must no longer parse");
    }
}
