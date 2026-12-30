//! T-1225 + T-940 integration tests:
//! - Interactive-shell parent check (closes the 12-20 `notify-install.sh` foreground-terminal gap)
//! - Log-only default mode (every switch OFF): zero DB writes, zero behavioral change for every
//!   T-1225 caller inventory class, structured audit telemetry emitted
//! - Enforced `enforce_script_identity`: auto-register + attribute scripts & systemd services to
//!   their own `Tier::System` identity, override `--source`, block revoked identities fail-closed
//! - Manual registration (`nexus admin scripts --register` / `local.system.register`): no warning
//!   envelope when unchanged; flags `contentChanged` + warns when modified on disk
//! - T-940 verified `Kind::System` (`agent | human | system`), separate `via` and `node` fields,
//!   legacy `notification`/`app` read-compat, wire `_daemonProvenance` spoofing strip, and ACL cap

#[path = "support/safe_cleanup.rs"]
mod safe_cleanup;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::Parser;
use nexus::cli::commands::admin::AdminCmd;
use nexus::cli::commands::admin_scripts::{self as scripts, ScriptRegisterArgs, ScriptsCmd};
use nexus::cli::{Cli, Command};
use nexus::daemon::process_identity::{IdentityAuditEventKind, ProcessIdentityPolicy};
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus::operator_provenance::{
    compute_file_sha256, PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot, ProcessTtyInfo,
};
use nexus_common::provenance::{is_plain_user_dm, render_batch_for};
use nexus_common::Config;
use nexus_contracts::{
    codes, entity_kind, BatchCounts, BatchMessage, Caller, DaemonIpcCall, DaemonIpcCaller,
    DaemonIpcRequest, Kind, Locality, MessageId, NexusBatch, Scope, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{Agents, Messages, NewAgent, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

const TEST_IPC_TOKEN: &str = "t1225-t940-test-token";
const TEST_BOOT_ID: &str = "boot-t1225-t940";

struct SyntheticProbe {
    euid: u32,
    procs: HashMap<u32, ProcessSnapshot>,
    exes: HashMap<u32, PathBuf>,
    cwds: HashMap<u32, PathBuf>,
    ttys: HashMap<u32, ProcessTtyInfo>,
}

impl SyntheticProbe {
    fn new(euid: u32) -> Self {
        let mut s = Self {
            euid,
            procs: HashMap::new(),
            exes: HashMap::new(),
            cwds: HashMap::new(),
            ttys: HashMap::new(),
        };
        s.add_proc(
            1,
            Some(0),
            "systemd",
            vec!["/sbin/init".into()],
            Some("0::/init.scope\n".into()),
            Some("/sbin/init"),
            None,
            None,
        );
        s
    }

    #[allow(clippy::too_many_arguments)]
    fn add_proc(
        &mut self,
        pid: u32,
        ppid: Option<u32>,
        comm: &str,
        cmdline: Vec<String>,
        cgroup_text: Option<String>,
        exe: Option<&str>,
        cwd: Option<&Path>,
        tty: Option<ProcessTtyInfo>,
    ) {
        self.procs.insert(
            pid,
            ProcessSnapshot {
                pid,
                ppid,
                comm: Some(comm.to_string()),
                cmdline,
                cgroup_text,
            },
        );
        if let Some(exe) = exe {
            self.exes.insert(pid, PathBuf::from(exe));
        }
        if let Some(cwd) = cwd {
            self.cwds.insert(pid, cwd.to_path_buf());
        }
        if let Some(tty) = tty {
            self.ttys.insert(pid, tty);
        }
    }
}

impl ProcessProvenanceProbe for SyntheticProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        self.procs
            .get(&pid)
            .cloned()
            .ok_or_else(|| format!("missing pid {pid}"))
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        self.exes.get(&pid).cloned()
    }

    fn process_cwd(&self, pid: u32) -> Option<PathBuf> {
        self.cwds.get(&pid).cloned()
    }

    fn process_tty(&self, pid: u32) -> Option<ProcessTtyInfo> {
        self.ttys.get(&pid).copied()
    }
}

async fn test_state_with_worker() -> (AppState, tokio::task::JoinHandle<()>) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    nexus_store::repos::DaemonState::new(&store)
        .set_boot_epoch("epoch-t1225", nexus_common::now())
        .await
        .unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    *state.process_identity_policy.write().unwrap() = ProcessIdentityPolicy::log_only();

    // Seed recipient agent `triage`.
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_triage".into(),
            project: "default".into(),
            name: Some("triage".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_triage".into()),
            name: Some("triage".into()),
            agent: Some("claude".into()),
            kind: "local.agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_triage".into()),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_triage".into()), "a_triage")
        .await
        .unwrap();

    let worker = command_worker::spawn(state.clone());
    (state, worker)
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Operator User".into()),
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

fn dm_command_req(id: &str, body: &str, extra: Option<serde_json::Value>) -> DaemonIpcRequest {
    let mut params = json!({
        "to": { "verb": "dm", "name": "triage" },
        "body": body,
    });
    if let (Some(obj), Some(extra_obj)) = (params.as_object_mut(), extra.and_then(|v| v.as_object().cloned())) {
        for (k, v) in extra_obj {
            obj.insert(k, v);
        }
    }
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Command {
            command_id: format!("cmd_{id}"),
            kind: nexus_store::command_kinds::message_post::SEND.into(),
            params,
            idempotency_key: Some(format!("idem_{id}")),
        },
    }
}

fn notify_command_req(id: &str, source: Option<&str>, body: &str) -> DaemonIpcRequest {
    let mut params = json!({
        "target": { "kind": "name", "name": "triage" },
        "body": body,
    });
    if let Some(src) = source {
        params["source"] = json!(src);
    }
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Command {
            command_id: format!("cmd_{id}"),
            kind: nexus_store::command_kinds::notification::SEND.into(),
            params,
            idempotency_key: Some(format!("idem_{id}")),
        },
    }
}

fn query_req(id: &str, method: &str, params: serde_json::Value) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

#[test]
fn cli_parses_both_flag_and_subcommand_register_forms() {
    let cli_flag = Cli::try_parse_from([
        "nexus",
        "admin",
        "scripts",
        "--register",
        "/tmp/a.sh",
        "/tmp/b.sh",
    ])
    .expect("parse --register form");
    let cmd_flag = match cli_flag.command {
        Command::Admin(AdminCmd::Scripts(args)) => scripts::resolve_admin_scripts_cmd(args).unwrap(),
        _ => panic!("expected admin scripts"),
    };
    assert_eq!(
        cmd_flag,
        ScriptsCmd::Register(ScriptRegisterArgs {
            name: None,
            unit: None,
            parent: None,
            paths: vec![PathBuf::from("/tmp/a.sh"), PathBuf::from("/tmp/b.sh")],
        })
    );

    let cli_sub = Cli::try_parse_from([
        "nexus",
        "admin",
        "scripts",
        "register",
        "--name",
        "install-notifier",
        "/tmp/notify-install.sh",
    ])
    .expect("parse register subcommand form");
    let cmd_sub = match cli_sub.command {
        Command::Admin(AdminCmd::Scripts(args)) => scripts::resolve_admin_scripts_cmd(args).unwrap(),
        _ => panic!("expected admin scripts"),
    };
    assert_eq!(
        cmd_sub,
        ScriptsCmd::Register(ScriptRegisterArgs {
            name: Some("install-notifier".into()),
            unit: None,
            parent: None,
            paths: vec![PathBuf::from("/tmp/notify-install.sh")],
        })
    );
}

#[test]
fn kind_canonical_compat_and_acl_enforcement() {
    assert_eq!(Kind::Agent.canonical(), Kind::Agent);
    assert_eq!(Kind::Human.canonical(), Kind::Human);
    assert_eq!(Kind::System.canonical(), Kind::System);
    assert_eq!(Kind::Notification.canonical(), Kind::System);
    assert_eq!(Kind::App.canonical(), Kind::Human);

    assert_eq!(entity_kind::parse("local.system"), Some((Locality::Local, Kind::System)));
    assert_eq!(
        entity_kind::parse_canonical("local.notification"),
        Some((Locality::Local, Kind::System))
    );
    assert_eq!(
        entity_kind::parse_canonical("local.app"),
        Some((Locality::Local, Kind::Human))
    );

    // Even if a legacy caller carried Tier::Admin, verified Kind::System / Kind::Notification
    // must be strictly capped at system reach (list A) and denied admin-only actions.
    let misconfigured_system = Caller {
        agent_id: None,
        session: SessionId("sys:test".into()),
        name: "script".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    for kind in [Kind::System, Kind::Notification] {
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "message.send").is_ok());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "message.reach").is_ok());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "thread.write").is_ok());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "admin").is_err());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "agent.admin").is_err());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "agent.lifecycle").is_err());
        assert!(nexus_identity::permissions::authorize_with_kind(&misconfigured_system, kind, "source.manage").is_err());
    }

    // Verified Kind::System DMs never strip to plain user DM text; rendered batch carries via & node.
    let batch = NexusBatch {
        counts: BatchCounts { dms: 1, thread: 0, total: 1 },
        dms: vec![BatchMessage {
            id: MessageId("m_sys_1".into()),
            from: "install-notifier".into(),
            kind: Kind::System,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "install finished".into(),
            truncated: false,
            auto_reply: false,
            relay: None,
            via: Some("cli-script".into()),
            node: Some("local".into()),
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId("m_sys_1".into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId("m_sys_1".into())],
    };
    let rendered = render_batch_for(&batch, "s_triage");
    assert!(rendered.contains(r#"from="install-notifier""#));
    assert!(rendered.contains(r#"kind="system""#));
    assert!(rendered.contains(r#"via="cli-script""#));
    assert!(rendered.contains(r#"node="local""#));
    assert!(!is_plain_user_dm(&nexus_contracts::Provenance {
        from: "install-notifier".into(),
        kind: Kind::System,
        locality: Locality::Local,
        access: None,
        via: Some("cli-script".into()),
        node: Some("local".into()),
        thread: None,
        topic: None,
        stamp: None,
    }));
}

#[tokio::test]
async fn foreground_terminal_script_log_only_then_enforced_auto_register_manual_register_and_revoke() {
    let (state, worker) = test_state_with_worker().await;
    let tmp = std::env::temp_dir().join(format!("nexus-t1225-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script_file = tmp.join("notify-install.sh");
    std::fs::write(&script_file, "#!/bin/bash\nnexus dm triage \"install finished\"\n").unwrap();
    let script_path = std::fs::canonicalize(&script_file).unwrap();
    let script_path_str = script_path.to_string_lossy().into_owned();
    let initial_sha = compute_file_sha256(&script_path).expect("hash script v1");

    let mut probe = SyntheticProbe::new(1000);
    // Interactive bash (pid 100) in Owner's kitty terminal
    probe.add_proc(
        100,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 100, tpgid: 102 }),
    );
    // Direct Owner `nexus` invocation under interactive bash (pid 101)
    probe.add_proc(
        101,
        Some(100),
        "nexus",
        vec!["nexus".into(), "dm".into(), "triage".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 101, tpgid: 101 }),
    );
    // Exact 12-20 incident: `notify-install.sh` running IN THE FOREGROUND of Owner's terminal!
    // pid 102 = bash ./notify-install.sh -> pid 103 = nexus dm triage
    probe.add_proc(
        102,
        Some(100),
        "bash",
        vec!["/bin/bash".into(), "./notify-install.sh".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 102, tpgid: 102 }),
    );
    probe.add_proc(
        103,
        Some(102),
        "nexus",
        vec!["nexus".into(), "dm".into(), "triage".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 102, tpgid: 102 }),
    );
    // Systemd user timer service `triage-review-check-reminder.service`
    probe.add_proc(
        200,
        Some(1),
        "nexus",
        vec!["nexus".into(), "notify".into(), "--source".into(), "review-check-reminder".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/triage-review-check-reminder.service\n".into()),
        Some("/usr/local/bin/nexus"),
        None,
        Some(ProcessTtyInfo { tty_nr: 0, pgrp: 200, tpgid: -1 }),
    );

    let operator_peer = PeerProvenance::UnixSocket { pid: Some(101), uid: Some(1000) };
    let script_peer = PeerProvenance::UnixSocket { pid: Some(103), uid: Some(1000) };
    let systemd_peer = PeerProvenance::UnixSocket { pid: Some(200), uid: Some(1000) };

    // === 1. DEFAULT LOG-ONLY MODE (all switches OFF) ===
    // Foreground script sends DM -> succeeds with ZERO behavioral change and ZERO DB system identities created!
    let log_only_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("log-only-script", "install finished (log-only)", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(log_only_resp.error.is_none(), "log-only script send must succeed: {log_only_resp:?}");
    let log_only_id = MessageId(log_only_resp.result.unwrap()["messageId"].as_str().unwrap().into());
    let log_only_msg = Messages::new(&state.store).get("default", &log_only_id).await.unwrap().unwrap();
    assert_eq!(log_only_msg.from, "Operator User");
    assert_eq!(log_only_msg.provenance.kind, Kind::Human);

    let list_log_only = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("list-log-only", "local.system.list", serde_json::Value::Null),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(list_log_only.result.unwrap().as_array().unwrap().len(), 0, "log-only must not write system identities");

    let snap = state.process_identity_auditor.snapshot(50);
    assert_eq!(snap.counts.script_would_attribute, 1);
    assert_eq!(snap.counts.provenance_would_change, 1);
    assert!(snap.events.iter().any(|e| {
        e.event_kind == IdentityAuditEventKind::ScriptWouldAttribute
            && e.reason == "unregistered_script"
            && e.peer.script_path.as_deref() == Some(script_path_str.as_str())
            && e.peer.script_sha256.as_deref() == Some(initial_sha.as_str())
            && e.peer.parent_is_interactive_shell == Some(false)
    }));

    // === 2. ENFORCE SCRIPT IDENTITY + ENVELOPE (auto-register + never send as Owner + strip smuggled _daemonProvenance) ===
    {
        let mut policy = state.process_identity_policy.write().unwrap();
        policy.enforce_script_identity = true;
        policy.enforce_script_envelope = true;
        policy.enforce_provenance_kind = true;
    }

    // Script attempts to smuggle `_daemonProvenance` claiming human/lens -> daemon strips it and stamps verified system/cli-script/local!
    let enforced_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req(
            "enforced-script-auto",
            "install finished",
            Some(json!({
                "_daemonProvenance": { "kind": "human", "via": "lens", "node": "spoofed" }
            })),
        ),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(enforced_resp.error.is_none(), "enforced auto-registered script send must succeed: {enforced_resp:?}");
    let enforced_id = MessageId(enforced_resp.result.unwrap()["messageId"].as_str().unwrap().into());
    let enforced_msg = Messages::new(&state.store).get("default", &enforced_id).await.unwrap().unwrap();
    assert_eq!(enforced_msg.from, script_path_str, "script must send as itself, never Owner");
    assert_eq!(enforced_msg.provenance.kind, Kind::System);
    assert_eq!(enforced_msg.provenance.via.as_deref(), Some("cli-script"));
    assert_eq!(enforced_msg.provenance.node.as_deref(), Some("local"));
    assert_eq!(
        enforced_msg.body,
        format!("<nexus-script source=\"{script_path_str}\" registered=\"false\">install finished</nexus-script>")
    );

    // Script calling `whoami` sees its own system identity, NOT Owner; operator-only queries are FORBIDDEN!
    let script_whoami = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("script-whoami", "whoami", json!({})),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let who = script_whoami.result.unwrap();
    assert_eq!(who["name"], script_path_str);
    assert_eq!(who["tier"], "system");
    assert_eq!(who["role"], "system");

    let script_admin_denied = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("script-admin", "local.system.list", serde_json::Value::Null),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(script_admin_denied.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // Systemd unit calling `nexus notify --source spoofed-owner` -> daemon overrides `--source`, stamps `Kind::System` + `via="systemd"`.
    let systemd_notify = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        notify_command_req("systemd-notify", Some("Operator User"), "review check tick"),
        &systemd_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(systemd_notify.error.is_none(), "systemd notify must succeed: {systemd_notify:?}");
    let systemd_id = MessageId(systemd_notify.result.unwrap()["messageId"].as_str().unwrap().into());
    let systemd_msg = Messages::new(&state.store).get("default", &systemd_id).await.unwrap().unwrap();
    assert_eq!(systemd_msg.from, "triage-review-check-reminder", "daemon must override spoofed --source");
    assert_eq!(systemd_msg.provenance.kind, Kind::System);
    assert_eq!(systemd_msg.provenance.via.as_deref(), Some("systemd"));
    assert_eq!(systemd_msg.provenance.node.as_deref(), Some("local"));

    // === 3. MANUAL REGISTRATION (`local.system.register`) CLEARS WARNING ENVELOPE & DETECTS CONTENT CHANGE ===
    let reg_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "manual-register",
            "local.system.register",
            json!({
                "name": "install-notifier",
                "fingerprint": { "path": script_path_str, "sha256": initial_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg_resp.error.is_none(), "operator manual register must succeed: {reg_resp:?}");
    assert_eq!(reg_resp.result.as_ref().unwrap()["registrationMode"], "manual");
    assert_eq!(reg_resp.result.as_ref().unwrap()["contentChanged"], false);

    // Send from manually registered unchanged script -> NO warning envelope!
    let clean_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("manual-clean-send", "clean deploy notice", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(clean_resp.error.is_none());
    let clean_id = MessageId(clean_resp.result.unwrap()["messageId"].as_str().unwrap().into());
    let clean_msg = Messages::new(&state.store).get("default", &clean_id).await.unwrap().unwrap();
    assert_eq!(clean_msg.body, "clean deploy notice", "manually registered unchanged script must have no warning envelope");
    assert_eq!(clean_msg.provenance.kind, Kind::System);

    // Modify the script on disk -> with enforce_script_identity on, daemon flags `contentChanged: true`
    // and refuses sends until the operator re-approves the updated script content.
    let updated_script = "#!/bin/bash\n# modified\nnexus dm triage \"tampered\"\n";
    std::fs::write(&script_file, updated_script).unwrap();
    let changed_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("manual-changed-send", "tampered", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        changed_resp.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "modified script must be refused while enforce_script_identity is on: {changed_resp:?}"
    );
    assert!(
        changed_resp
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("content changed")),
        "refusal message must explain content changed: {changed_resp:?}"
    );

    let show_changed = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-changed", "local.system.show", json!({ "name": script_path_str })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(show_changed.result.as_ref().unwrap()["contentChanged"], true);

    // With enforce_script_identity off, the existing report-only behavior stays intact (not refused).
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = false;
    }
    let off_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("manual-changed-send-off", "soak notice", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        off_resp.error.is_none(),
        "enforcement off must not refuse previously accepted caller: {off_resp:?}"
    );
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = true;
    }

    // Re-approve the updated script hash via local.system.refresh -> sends succeed cleanly again.
    let updated_sha = nexus_common::sha256_hex(updated_script.as_bytes());
    let refresh_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "manual-refresh",
            "local.system.refresh",
            json!({
                "name": script_path_str,
                "fingerprint": { "path": script_path_str, "sha256": updated_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(refresh_resp.error.is_none(), "operator refresh must succeed: {refresh_resp:?}");
    assert_eq!(refresh_resp.result.as_ref().unwrap()["contentChanged"], false);

    let reapproved_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("manual-reapproved-send", "reapproved deploy notice", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reapproved_resp.error.is_none(), "re-approved script must send again: {reapproved_resp:?}");
    let reapproved_id = MessageId(reapproved_resp.result.unwrap()["messageId"].as_str().unwrap().into());
    let reapproved_msg = Messages::new(&state.store).get("default", &reapproved_id).await.unwrap().unwrap();
    assert_eq!(reapproved_msg.body, "reapproved deploy notice");
    assert_eq!(reapproved_msg.provenance.kind, Kind::System);

    // === 4. REVOKING SCRIPT DENIES SUBSEQUENT SENDS FAIL-CLOSED ===
    let revoke_resp = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("revoke-script", "local.system.revoke", json!({ "name": script_path_str })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(revoke_resp.error.is_none());

    let denied_after_revoke = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("revoked-send", "should fail", None),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(denied_after_revoke.error.as_ref().map(|e| e.code), Some(codes::FORBIDDEN));

    // === 5. INTERACTIVE FOREGROUND OWNER CONTINUES WORKING WITH ZERO WARNING ENVELOPE ===
    state.process_identity_policy.write().unwrap().enforce_operator_tty = true;
    let operator_dm = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        dm_command_req("owner-interactive-dm", "hello from Owner", None),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(operator_dm.error.is_none(), "interactive foreground Owner must always succeed: {operator_dm:?}");
    let operator_id = MessageId(operator_dm.result.unwrap()["messageId"].as_str().unwrap().into());
    let operator_msg = Messages::new(&state.store).get("default", &operator_id).await.unwrap().unwrap();
    assert_eq!(operator_msg.from, "Operator User");
    assert_eq!(operator_msg.provenance.kind, Kind::Human);
    assert_eq!(operator_msg.provenance.via.as_deref(), Some("cli"));
    assert_eq!(operator_msg.provenance.node.as_deref(), Some("local"));
    assert_eq!(operator_msg.body, "hello from Owner");

    worker.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn inventory_notify_callers_never_stamp_human_with_switches_off_or_on() {
    let tmp = std::env::temp_dir().join(format!(
        "nexus-notify-inv-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let pm_script = tmp.join("pm-notice.sh");
    let install_script = tmp.join("install-notifier.sh");
    std::fs::write(&pm_script, "#!/usr/bin/env bash\nnexus msg notify --source pm-notice\n")
        .unwrap();
    std::fs::write(
        &install_script,
        "#!/usr/bin/env bash\nnexus msg notify --source install-notifier\n",
    )
    .unwrap();

    let (state, worker) = test_state_with_worker().await;
    let mut probe = SyntheticProbe::new(1000);

    // 1. Systemd user timer (`review-check-reminder`)
    probe.add_proc(
        201,
        Some(1),
        "nexus",
        vec![
            "nexus".into(),
            "msg".into(),
            "notify".into(),
            "--source".into(),
            "review-check-reminder".into(),
        ],
        Some(
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/triage-review-check-reminder.service\n"
                .into(),
        ),
        Some("/usr/local/bin/nexus"),
        None,
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 201,
            tpgid: -1,
        }),
    );

    // 2. Background / headless script (`pm-notice`)
    probe.add_proc(
        202,
        Some(1),
        "bash",
        vec!["/bin/bash".into(), pm_script.to_string_lossy().into_owned()],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 202,
            tpgid: -1,
        }),
    );
    probe.add_proc(
        203,
        Some(202),
        "nexus",
        vec![
            "nexus".into(),
            "msg".into(),
            "notify".into(),
            "--source".into(),
            "pm-notice".into(),
        ],
        Some("0::/user.slice/user-1000.slice/session-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 202,
            tpgid: -1,
        }),
    );

    // 3. Foreground terminal script (`install-notifier`, has TTY + foreground, parent is script not shell)
    probe.add_proc(
        204,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 34817,
            pgrp: 204,
            tpgid: 205,
        }),
    );
    probe.add_proc(
        205,
        Some(204),
        "bash",
        vec!["/bin/bash".into(), "./install-notifier.sh".into()],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 34817,
            pgrp: 205,
            tpgid: 205,
        }),
    );
    probe.add_proc(
        206,
        Some(205),
        "nexus",
        vec![
            "nexus".into(),
            "msg".into(),
            "notify".into(),
            "--source".into(),
            "install-notifier".into(),
        ],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 34817,
            pgrp: 205,
            tpgid: 205,
        }),
    );

    // 4. Interactive human shell running `nexus msg notify --source manual-notice`
    probe.add_proc(
        207,
        Some(204),
        "nexus",
        vec![
            "nexus".into(),
            "msg".into(),
            "notify".into(),
            "--source".into(),
            "manual-notice".into(),
        ],
        Some("0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 34817,
            pgrp: 207,
            tpgid: 207,
        }),
    );

    // 5. Cron / non-TTY binary (`buildbox-watch`, no TTY, no systemd unit)
    probe.add_proc(
        208,
        Some(1),
        "nexus",
        vec![
            "nexus".into(),
            "msg".into(),
            "notify".into(),
            "--source".into(),
            "buildbox-watch".into(),
        ],
        Some("0::/user.slice/user-1000.slice/session-2.scope\n".into()),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo {
            tty_nr: 0,
            pgrp: 208,
            tpgid: -1,
        }),
    );

    let inventory: &[(&str, u32, &str, Kind, Option<&str>)] = &[
        ("review-check-reminder", 201, "review-check-reminder", Kind::System, Some("systemd")),
        ("pm-notice", 203, "pm-notice", Kind::System, Some("cli-script")),
        ("install-notifier", 206, "install-notifier", Kind::System, Some("cli-script")),
        ("manual-notice", 207, "manual-notice", Kind::Notification, Some("cli")),
        ("buildbox-watch", 208, "buildbox-watch", Kind::System, Some("cli-script")),
    ];

    // === PHASE A: ALL SWITCHES OFF (default .72/.73 soak mode) ===
    // Every caller in the T-1225 inventory must keep pre-.72 behavior: `kind="notification"`
    // (NEVER `kind="human"`) and `--source` preserved verbatim.
    for (label, pid, source, _, _) in inventory {
        let peer = PeerProvenance::UnixSocket {
            pid: Some(*pid),
            uid: Some(1000),
        };
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            notify_command_req(&format!("off-{label}"), Some(source), &format!("tick from {label}")),
            &peer,
            &probe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert!(
            resp.error.is_none(),
            "switches-off notify for {label} must succeed: {resp:?}"
        );
        let msg_id = MessageId(resp.result.unwrap()["messageId"].as_str().unwrap().into());
        let msg = Messages::new(&state.store)
            .get("default", &msg_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            msg.from, *source,
            "switches-off notify for {label} must preserve --source"
        );
        assert_eq!(
            msg.provenance.kind,
            Kind::Notification,
            "switches-off notify for {label} must be Kind::Notification, NEVER Kind::Human"
        );
    }

    // === PHASE B: T-940 + T-1225 ENFORCEMENT SWITCHES ON ===
    {
        let mut policy = state.process_identity_policy.write().unwrap();
        policy.enforce_provenance_kind = true;
        policy.enforce_script_identity = true;
    }
    for (label, pid, source, expected_kind, expected_via) in inventory {
        let peer = PeerProvenance::UnixSocket {
            pid: Some(*pid),
            uid: Some(1000),
        };
        let resp = daemon_ipc::handle_request_with_key_proof(
            &state,
            TEST_IPC_TOKEN,
            notify_command_req(&format!("on-{label}"), Some(source), &format!("enforced tick from {label}")),
            &peer,
            &probe,
            TEST_BOOT_ID,
            None,
        )
        .await;
        assert!(
            resp.error.is_none(),
            "switches-on notify for {label} must succeed: {resp:?}"
        );
        let msg_id = MessageId(resp.result.unwrap()["messageId"].as_str().unwrap().into());
        let msg = Messages::new(&state.store)
            .get("default", &msg_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            msg.provenance.kind, *expected_kind,
            "switches-on notify for {label} must stamp {expected_kind:?}, NEVER Kind::Human"
        );
        assert_eq!(
            msg.provenance.via.as_deref(),
            *expected_via,
            "switches-on notify for {label} must stamp verified via"
        );
    }

    worker.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

fn script_owner_uid(path: &Path) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).expect("stat script file").uid()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        1000
    }
}

#[tokio::test]
async fn session_key_changed_script_refused_without_ancestry_or_systemd_and_recovers_after_refresh() {
    let (state, worker) = test_state_with_worker().await;
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = true;
        p.enforce_process_ancestry = false;
        p.enforce_operator_tty = false;
    }

    let tmp = std::env::temp_dir().join(format!(
        "nexus-session-key-changed-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let script_file = tmp.join("plain-helper.sh");
    let initial_script = "#!/bin/sh\necho initial\n";
    std::fs::write(&script_file, initial_script).unwrap();
    let script_path = std::fs::canonicalize(&script_file).unwrap();
    let script_path_str = script_path.to_string_lossy().into_owned();
    let initial_sha = compute_file_sha256(&script_path).expect("hash script v1");

    let uid = script_owner_uid(&script_file);
    let cgroup = format!(
        "0::/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/app-gnome-kitty-1.scope\n"
    );
    let mut probe = SyntheticProbe::new(uid);
    probe.add_proc(
        700,
        Some(1),
        "bash",
        vec!["/bin/bash".into(), script_path_str.clone()],
        None,
        Some("/usr/bin/bash"),
        Some(&tmp),
        None,
    );
    probe.add_proc(
        790,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some(cgroup.clone()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 790, tpgid: 800 }),
    );
    probe.add_proc(
        800,
        Some(790),
        "nexus",
        vec!["nexus".into(), "admin".into(), "scripts".into()],
        Some(cgroup),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 800, tpgid: 800 }),
    );
    let operator_peer = PeerProvenance::UnixSocket {
        pid: Some(800),
        uid: Some(uid),
    };
    let script_peer = PeerProvenance::UnixSocket {
        pid: Some(700),
        uid: Some(uid),
    };

    let reg = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "reg-plain",
            "local.system.register",
            json!({
                "name": "plain-helper",
                "fingerprint": { "path": script_path_str, "sha256": initial_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {reg:?}");

    let mint = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("mint-plain", "local.system.mint", json!({ "name": "plain-helper" })),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(mint.error.is_none(), "mint failed: {mint:?}");
    let mint_body = mint.result.unwrap();
    let client_key = mint_body["clientKey"].as_str().unwrap().to_string();
    let session_id = mint_body["sessionId"].as_str().unwrap().to_string();
    let agent_id = mint_body["agentId"].as_str().unwrap().to_string();

    let session_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("plain-helper".into()),
            project: "default".into(),
            session_id: Some(session_id.clone()),
            agent_id: Some(agent_id.clone()),
            runtime_id: Some(session_id.clone()),
            client_key: Some(client_key.clone()),
            kind: Kind::System,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::System,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: json!({}),
        },
    };

    let clean = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-clean"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(clean.error.is_none(), "clean session-key call must succeed: {clean:?}");

    let updated_script = "#!/bin/sh\necho changed\n";
    std::fs::write(&script_file, updated_script).unwrap();
    let refused = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-changed-on"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        refused.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "changed session-key script must be refused: {refused:?}"
    );
    assert!(
        refused
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("content changed")),
        "unexpected refusal message: {refused:?}"
    );

    // Persisted flag must be visible via local.system.show.
    let show_flagged = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-plain-flagged", "local.system.show", json!({ "name": "plain-helper" })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(show_flagged.result.as_ref().unwrap()["contentChanged"], true);

    // Restoring original bytes must stay refused until explicit refresh re-approves it.
    std::fs::write(&script_file, initial_script).unwrap();
    let restored_still_refused = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-restored-still-refused"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        restored_still_refused.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "restoring original bytes must stay refused until refresh: {restored_still_refused:?}"
    );
    std::fs::write(&script_file, updated_script).unwrap();

    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = false;
    }
    let report_only = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-changed-off"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        report_only.error.is_none(),
        "report-only session-key call must not be refused: {report_only:?}"
    );

    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = true;
    }
    let updated_sha = compute_file_sha256(&script_path).expect("hash script v2");
    let refresh = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "refresh-plain",
            "local.system.refresh",
            json!({
                "name": "plain-helper",
                "fingerprint": { "path": script_path_str, "sha256": updated_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(refresh.error.is_none(), "refresh failed: {refresh:?}");

    let recovered = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-recovered"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        recovered.error.is_none(),
        "re-approved session-key call must succeed: {recovered:?}"
    );

    worker.abort();
    let _ = safe_cleanup::remove_dir_all_within(&std::env::temp_dir(), &tmp);
}

#[tokio::test]
async fn session_key_report_only_preserves_record_and_fresh_513mib_unreadable_flags_strict() {
    let (state, worker) = test_state_with_worker().await;
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = false;
        p.enforce_process_ancestry = false;
        p.enforce_operator_tty = false;
    }

    let tmp = std::env::temp_dir().join(format!(
        "nexus-session-key-ro-513mib-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let script_file = tmp.join("report-only-helper.sh");
    let initial_script = "#!/bin/sh\necho v1\n";
    std::fs::write(&script_file, initial_script).unwrap();
    let script_path = std::fs::canonicalize(&script_file).unwrap();
    let script_path_str = script_path.to_string_lossy().into_owned();
    let initial_sha = compute_file_sha256(&script_path).expect("hash script v1");

    let uid = script_owner_uid(&script_file);
    let cgroup = format!(
        "0::/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/app-gnome-kitty-1.scope\n"
    );
    let mut probe = SyntheticProbe::new(uid);
    probe.add_proc(
        701,
        Some(1),
        "bash",
        vec!["/bin/bash".into(), script_path_str.clone()],
        None,
        Some("/usr/bin/bash"),
        Some(&tmp),
        None,
    );
    probe.add_proc(
        791,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some(cgroup.clone()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 791, tpgid: 801 }),
    );
    probe.add_proc(
        801,
        Some(791),
        "nexus",
        vec!["nexus".into(), "admin".into(), "scripts".into()],
        Some(cgroup),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 801, tpgid: 801 }),
    );
    let operator_peer = PeerProvenance::UnixSocket {
        pid: Some(801),
        uid: Some(uid),
    };
    let script_peer = PeerProvenance::UnixSocket {
        pid: Some(701),
        uid: Some(uid),
    };

    let reg = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "reg-ro",
            "local.system.register",
            json!({
                "name": "ro-helper",
                "delegationScope": "full_operator",
                "fingerprint": { "path": script_path_str, "sha256": initial_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {reg:?}");

    let mint = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("mint-ro", "local.system.mint", json!({ "name": "ro-helper" })),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(mint.error.is_none(), "mint failed: {mint:?}");
    let mint_body = mint.result.unwrap();
    let client_key = mint_body["clientKey"].as_str().unwrap().to_string();
    let session_id = mint_body["sessionId"].as_str().unwrap().to_string();
    let agent_id = mint_body["agentId"].as_str().unwrap().to_string();

    let session_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("ro-helper".into()),
            project: "default".into(),
            session_id: Some(session_id.clone()),
            agent_id: Some(agent_id.clone()),
            runtime_id: Some(session_id.clone()),
            client_key: Some(client_key.clone()),
            kind: Kind::System,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::System,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: json!({}),
        },
    };

    // Report-only mismatch must NOT persist contentChanged or drop delegation.
    std::fs::write(&script_file, "#!/bin/sh\necho transient-change\n").unwrap();
    let ro_changed = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-ro-changed"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(ro_changed.error.is_none(), "report-only mismatch must succeed: {ro_changed:?}");

    // Report-only unreadable file (>512 MiB sparse fixture) must NOT persist or drop delegation.
    std::fs::File::create(&script_file)
        .unwrap()
        .set_len(513 * 1024 * 1024)
        .unwrap();
    let ro_unreadable = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-ro-unreadable"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(
        ro_unreadable.error.is_none(),
        "report-only unreadable script must succeed: {ro_unreadable:?}"
    );

    let show_clean = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-ro-clean", "local.system.show", json!({ "name": "ro-helper" })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    let clean_body = show_clean.result.unwrap();
    assert_eq!(clean_body["contentChanged"], false);
    assert_eq!(clean_body["delegationScope"], "full_operator");
    assert!(clean_body["delegationDropReason"].is_null());

    // Now enable strict enforcement on this fresh clean identity with the sparse 513 MiB file.
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = true;
    }
    let strict_unreadable = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-strict-513mib"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        strict_unreadable.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "strict 513 MiB unreadable script must fail closed: {strict_unreadable:?}"
    );
    assert!(
        strict_unreadable
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("peer_file_unreadable")),
        "expected peer_file_unreadable in error message: {strict_unreadable:?}"
    );

    let show_flagged = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-ro-flagged", "local.system.show", json!({ "name": "ro-helper" })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(show_flagged.error.is_none(), "show failed: {show_flagged:?}");
    let flagged_body = show_flagged.result.unwrap();
    assert_eq!(flagged_body["contentChanged"], true);
    assert_eq!(flagged_body["delegationDropReason"], "content_changed");

    worker.abort();
    let _ = safe_cleanup::remove_dir_all_within(&std::env::temp_dir(), &tmp);
}

#[tokio::test]
async fn session_key_storage_failure_is_surfaced_and_stale_revision_refused() {
    let (state, worker) = test_state_with_worker().await;
    {
        let mut p = state.process_identity_policy.write().unwrap();
        p.enforce_script_identity = true;
        p.enforce_process_ancestry = false;
        p.enforce_operator_tty = false;
    }

    let tmp = std::env::temp_dir().join(format!(
        "nexus-session-key-storage-fail-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let script_file = tmp.join("storage-fail-helper.sh");
    let initial_script = "#!/bin/sh\necho v1\n";
    std::fs::write(&script_file, initial_script).unwrap();
    let script_path = std::fs::canonicalize(&script_file).unwrap();
    let script_path_str = script_path.to_string_lossy().into_owned();
    let initial_sha = compute_file_sha256(&script_path).expect("hash script v1");

    let uid = script_owner_uid(&script_file);
    let cgroup = format!(
        "0::/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/app-gnome-kitty-1.scope\n"
    );
    let mut probe = SyntheticProbe::new(uid);
    probe.add_proc(
        702,
        Some(1),
        "bash",
        vec!["/bin/bash".into(), script_path_str.clone()],
        None,
        Some("/usr/bin/bash"),
        Some(&tmp),
        None,
    );
    probe.add_proc(
        792,
        Some(1),
        "bash",
        vec!["-bash".into()],
        Some(cgroup.clone()),
        Some("/usr/bin/bash"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 792, tpgid: 802 }),
    );
    probe.add_proc(
        802,
        Some(792),
        "nexus",
        vec!["nexus".into(), "admin".into(), "scripts".into()],
        Some(cgroup),
        Some("/usr/local/bin/nexus"),
        Some(&tmp),
        Some(ProcessTtyInfo { tty_nr: 34817, pgrp: 802, tpgid: 802 }),
    );
    let operator_peer = PeerProvenance::UnixSocket {
        pid: Some(802),
        uid: Some(uid),
    };
    let script_peer = PeerProvenance::UnixSocket {
        pid: Some(702),
        uid: Some(uid),
    };

    let reg = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "reg-sf",
            "local.system.register",
            json!({
                "name": "sf-helper",
                "delegationScope": "full_operator",
                "fingerprint": { "path": script_path_str, "sha256": initial_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {reg:?}");

    let mint = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("mint-sf", "local.system.mint", json!({ "name": "sf-helper" })),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(mint.error.is_none(), "mint failed: {mint:?}");
    let mint_body = mint.result.unwrap();
    let client_key = mint_body["clientKey"].as_str().unwrap().to_string();
    let session_id = mint_body["sessionId"].as_str().unwrap().to_string();
    let agent_id = mint_body["agentId"].as_str().unwrap().to_string();

    let session_req = |id: &str| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: TEST_IPC_TOKEN.into(),
        request_id: id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("sf-helper".into()),
            project: "default".into(),
            session_id: Some(session_id.clone()),
            agent_id: Some(agent_id.clone()),
            runtime_id: Some(session_id.clone()),
            client_key: Some(client_key.clone()),
            kind: Kind::System,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: Tier::System,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: json!({}),
        },
    };

    // Simulate a DB write failure during persistence.
    state
        .store
        .identity_conn()
        .execute(
            "CREATE TRIGGER fail_agent_meta_update BEFORE UPDATE ON agents \
             BEGIN SELECT RAISE(ABORT, 'forced write failure'); END;",
            (),
        )
        .await
        .unwrap();
    std::fs::write(&script_file, "#!/bin/sh\necho v2\n").unwrap();
    let failed = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        session_req("sesskey-storage-fail"),
        &script_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(
        failed.error.as_ref().map(|e| e.code),
        Some(codes::INTERNAL_ERROR),
        "storage failure must be surfaced: {failed:?}"
    );
    assert!(
        failed
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("forced write failure")),
        "expected storage error text: {failed:?}"
    );

    let show_after_fail = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-sf-fail", "local.system.show", json!({ "name": "sf-helper" })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(show_after_fail.result.unwrap()["contentChanged"], false);

    // Drop the trigger and prove a stale expected_revision cannot overwrite a concurrent refresh.
    state
        .store
        .identity_conn()
        .execute("DROP TRIGGER fail_agent_meta_update;", ())
        .await
        .unwrap();
    let before = nexus_store::repos::Metadata::new(&state.store)
        .get("", nexus_store::repos::MetadataEntity::Agent, &agent_id)
        .await
        .unwrap();
    let updated_sha = compute_file_sha256(&script_path).expect("hash updated script");
    let refresh = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req(
            "refresh-sf",
            "local.system.refresh",
            json!({
                "name": "sf-helper",
                "fingerprint": { "path": script_path_str, "sha256": updated_sha }
            }),
        ),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert!(refresh.error.is_none(), "refresh failed: {refresh:?}");
    let stale_write = nexus_store::repos::Metadata::new(&state.store)
        .merge_patch(
            "",
            nexus_store::repos::MetadataEntity::Agent,
            &agent_id,
            &json!({ "nexusSystem": { "contentChanged": true } }),
            Some(before.revision),
        )
        .await;
    assert!(
        matches!(stale_write, Err(nexus_common::NexusError::PreconditionFailed { .. })),
        "stale revision write must be rejected: {stale_write:?}"
    );
    let show_after_refresh = daemon_ipc::handle_request_with_key_proof(
        &state,
        TEST_IPC_TOKEN,
        query_req("show-sf-refreshed", "local.system.show", json!({ "name": "sf-helper" })),
        &operator_peer,
        &probe,
        TEST_BOOT_ID,
        None,
    )
    .await;
    assert_eq!(show_after_refresh.result.unwrap()["contentChanged"], false);

    worker.abort();
    let _ = safe_cleanup::remove_dir_all_within(&std::env::temp_dir(), &tmp);
}
