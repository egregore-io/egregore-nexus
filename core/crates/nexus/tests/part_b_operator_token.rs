#![recursion_limit = "256"]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{extract::State, http::HeaderMap, routing::get, Json, Router};
use nexus::cli::ambient::with_test_env_vars;
use nexus::cli::commands::device::{self, DeviceCmd};
use nexus::cli::commands::gateway::{self, GatewayCmd, GatewayHooksCmd};
use nexus::cli::commands::link::{self, LinkCmd};
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus::operator_provenance::{PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot};
use nexus_common::Config;
use nexus_contracts::{
    codes, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DeviceCallerAuthority,
    HarnessId, Kind, Locality, RegisterRequest, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::Store;
use serde_json::{json, Value};

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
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

fn owner_passkey_ipc_caller(session_id: &str, principal_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Owner Passkey".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("owner".into()),
        principal_id: Some(principal_id.into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn owner_passkey_domain_caller(session_id: &str, principal_id: &str) -> Caller {
    Caller {
        agent_id: None,
        session: SessionId(session_id.into()),
        name: "Owner Passkey".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::External,
        access: Some("owner".into()),
        principal_id: Some(principal_id.into()),
    }
}

fn device_ipc_caller(device_id: &str, session_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Owner Phone".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: Some(format!("device:{device_id}")),
        tier: Tier::Agent,
        device_authority: Some(DeviceCallerAuthority {
            device_id: device_id.into(),
            session_id: session_id.into(),
            key_epoch: 1,
            policy_revision: 1,
            grant_revision: 1,
            operation_id: Some("op_1".into()),
        }),
    }
}

fn peer_talk_ipc_caller(link_ns: &str, label: &str, sender: &str) -> DaemonIpcCaller {
    let identity = format!("peer:{link_ns}:{sender}");
    DaemonIpcCaller {
        name: Some(format!("{sender}@{label}")),
        project: "default".into(),
        session_id: Some(identity.clone()),
        runtime_id: Some(identity.clone()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some("peer".into()),
        principal_id: Some(identity),
        tier: Tier::Agent,
        device_authority: None,
    }
}

struct SyntheticPeerProbe {
    peer_pid: u32,
    euid: u32,
    cgroup_text: String,
    ancestors: Vec<(u32, String, Vec<String>)>,
}

impl ProcessProvenanceProbe for SyntheticPeerProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(self.euid)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        if pid == self.peer_pid {
            let (first_comm, first_cmd) = self
                .ancestors
                .first()
                .map(|(_, c, cmd)| (c.clone(), cmd.clone()))
                .unwrap_or_else(|| ("nexus".into(), vec!["nexus".into(), "whoami".into()]));
            let ppid = self.ancestors.get(1).map(|(p, _, _)| *p);
            return Ok(ProcessSnapshot {
                pid,
                ppid,
                comm: Some(first_comm),
                cmdline: first_cmd,
                cgroup_text: Some(self.cgroup_text.clone()),
            });
        }
        if let Some(pos) = self.ancestors.iter().position(|(p, _, _)| *p == pid) {
            let ppid = self.ancestors.get(pos + 1).map(|(p, _, _)| *p);
            let (_, comm, cmdline) = &self.ancestors[pos];
            return Ok(ProcessSnapshot {
                pid,
                ppid,
                comm: Some(comm.clone()),
                cmdline: cmdline.clone(),
                cgroup_text: Some(self.cgroup_text.clone()),
            });
        }
        Err(format!("unknown synthetic pid {pid}"))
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

fn clean_terminal_probe() -> Arc<dyn ProcessProvenanceProbe> {
    let my_pid = std::process::id();
    let my_uid = current_euid();
    Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n"
                .into(),
        ancestors: vec![
            (my_pid, "nexus".into(), vec!["nexus".into(), "status".into()]),
            (9000, "zsh".into(), vec!["-zsh".into()]),
            (8998, "kitty".into(), vec!["/usr/bin/kitty".into()]),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    })
}

fn gateway_service_probe() -> Arc<dyn ProcessProvenanceProbe> {
    let my_pid = std::process::id();
    let my_uid = current_euid();
    Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n"
                .into(),
        ancestors: vec![
            (
                my_pid,
                "node".into(),
                vec!["node".into(), "/usr/lib/nexus-gateway/dist/index.js".into()],
            ),
            (
                1414,
                "systemd".into(),
                vec!["/lib/systemd/systemd".into(), "--user".into()],
            ),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    })
}

async fn ipc_query(
    home: &Path,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> Result<Value, (i32, String)> {
    let resp = daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("req-{}", uuid::Uuid::new_v4()),
            caller,
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
        Duration::from_secs(5),
    )
    .await
    .expect("daemon ipc query transport");
    match (resp.result, resp.error) {
        (Some(result), None) => Ok(result),
        (_, Some(err)) => Err((err.code, err.message)),
        _ => panic!("empty daemon ipc response"),
    }
}

async fn register_headed_agent(state: &AppState, name: &str, client_key: &str) -> (String, String) {
    let reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: HarnessId::new("claude").unwrap(),
            harness_session_id: format!("hs_{client_key}"),
            project: "default".into(),
            client_key: client_key.into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: Some("/tmp".into()),
        })
        .await
        .expect("register agent");
    (reg.agent_id.expect("agent id").0, reg.session_id.0)
}

#[tokio::test]
async fn non_agent_operator_gets_ephemeral_token_and_boot_id_from_local_operator_token_ipc() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state.clone(),
        "boot-t1108-b-op-1".into(),
        temp.path(),
        clean_terminal_probe(),
    )
    .unwrap();

    let payload = ipc_query(
        temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect("eligible local operator must obtain local.operator.token");

    let token = payload["token"]
        .as_str()
        .expect("token string must be present");
    assert!(
        token.starts_with("nx_op_") && token.len() > 20,
        "unexpected operator token format: {token}"
    );
    assert_eq!(payload["daemonBootId"], "boot-t1108-b-op-1");
    assert!(
        payload["name"]
            .as_str()
            .is_some_and(|n| !n.trim().is_empty()),
        "operator name must be non-empty: {payload}"
    );
    assert_eq!(payload["project"], "default");

    let second = ipc_query(
        temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect("repeated local.operator.token query");
    assert_eq!(second["token"], token);

    // Operator secret must stay in daemon RAM / kernel @s keyring, never persisted on disk.
    for entry in std::fs::read_dir(temp.path()).unwrap() {
        let entry = entry.unwrap();
        if entry.path().is_file() {
            let content = std::fs::read_to_string(entry.path()).unwrap_or_default();
            assert!(
                !content.contains(token),
                "operator secret must never be written to disk ({})",
                entry.path().display()
            );
        }
    }

    ipc.shutdown().await;

    // A new daemon boot must mint a distinct per-boot secret.
    let state2 = test_state().await;
    let temp2 = tempfile::tempdir().unwrap();
    let ipc2 = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state2,
        "boot-t1108-b-op-2".into(),
        temp2.path(),
        clean_terminal_probe(),
    )
    .unwrap();
    let next = ipc_query(
        temp2.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect("second daemon boot token");
    assert_ne!(next["token"], token);
    assert_eq!(next["daemonBootId"], "boot-t1108-b-op-2");
    ipc2.shutdown().await;
}

#[tokio::test]
async fn agent_and_non_operator_callers_are_denied_on_local_operator_token_and_child_keyring_isolated(
) {
    let my_pid = std::process::id();
    let my_uid = current_euid();

    // 1. Agent cgroup scope claiming local-operator is refused before handle_query.
    let scope_state = test_state().await;
    let scope_temp = tempfile::tempdir().unwrap();
    let scope_probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mux-s_alpha-1.scope\n"
                .into(),
        ancestors: vec![
            (
                my_pid,
                "nexus".into(),
                vec!["nexus".into(), "status".into()],
            ),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    });
    let scope_ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        scope_state,
        "boot-t1108-b-scope".into(),
        scope_temp.path(),
        scope_probe,
    )
    .unwrap();
    let err = ipc_query(
        scope_temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect_err("agent cgroup claiming local-operator must be refused");
    assert_eq!(err.0, codes::UNAUTHORIZED);
    assert!(err.1.contains("operator authority refused"), "{}", err.1);
    scope_ipc.shutdown().await;

    // 2. Harness ancestor claiming local-operator is refused before handle_query.
    let harness_state = test_state().await;
    let harness_temp = tempfile::tempdir().unwrap();
    let harness_probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n"
                .into(),
        ancestors: vec![
            (
                my_pid,
                "nexus".into(),
                vec!["nexus".into(), "status".into()],
            ),
            (9001, "claude".into(), vec!["claude".into()]),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    });
    let harness_ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        harness_state,
        "boot-t1108-b-harness".into(),
        harness_temp.path(),
        harness_probe,
    )
    .unwrap();
    let err = ipc_query(
        harness_temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect_err("harness ancestor claiming local-operator must be refused");
    assert_eq!(err.0, codes::UNAUTHORIZED);
    assert!(err.1.contains("operator authority refused"), "{}", err.1);
    harness_ipc.shutdown().await;

    // 3. Non-operator callers (None, registered agent, device, peer, owner-passkey) get FORBIDDEN.
    let state = test_state().await;
    let (_, _) = register_headed_agent(&state, "alpha", "ck_alpha_operator").await;
    let clean_temp = tempfile::tempdir().unwrap();
    let clean_ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-b-nonop".into(),
        clean_temp.path(),
        clean_terminal_probe(),
    )
    .unwrap();

    let registered_agent_caller = DaemonIpcCaller {
        name: Some("alpha".into()),
        project: "default".into(),
        session_id: None,
        runtime_id: None,
        agent_id: None,
        client_key: Some("ck_alpha_operator".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    };

    for bad_caller in [
        None,
        Some(registered_agent_caller),
        Some(device_ipc_caller("dev_1", "dvs_1")),
        Some(peer_talk_ipc_caller("link1", "box", "alpha")),
        Some(owner_passkey_ipc_caller("dvs_owner_1", "owner:dev_owner_1")),
    ] {
        let err = ipc_query(
            clean_temp.path(),
            bad_caller.clone(),
            "local.operator.token",
            json!({}),
        )
        .await
        .expect_err("non-operator caller must get FORBIDDEN on local.operator.token");
        assert_eq!(err.0, codes::FORBIDDEN, "caller={bad_caller:?} err={err:?}");
    }

    // 4. Keyring isolation check: if daemon published to @s, parent can read it and an isolated
    //    child spawned with `isolate_child_session_keyring_for_pre_exec` gets `None` + distinct _ses.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt as _;
        const KEYCTL_GET_KEYRING_ID: libc::c_long = 0;
        const KEY_SPEC_SESSION_KEYRING: libc::c_long = -3;
        if let Some(secret) = nexus_common::read_session_operator_secret(clean_temp.path()) {
            assert!(secret.starts_with("nx_op_"));
            let parent_ses = unsafe {
                libc::syscall(
                    libc::SYS_keyctl,
                    KEYCTL_GET_KEYRING_ID,
                    KEY_SPEC_SESSION_KEYRING,
                    0i32,
                    0usize,
                    0usize,
                )
            };
            let exe = std::env::current_exe().unwrap();
            let out_file = clean_temp.path().join("isolated-keyring-check.txt");
            let mut cmd = std::process::Command::new(exe);
            cmd.args(["isolated_keyring_child_probe", "--exact", "--nocapture"]);
            cmd.env("NEXUS_T1108B_HOME", clean_temp.path());
            cmd.env("NEXUS_T1108B_OUT", &out_file);
            unsafe {
                cmd.pre_exec(nexus_common::isolate_child_session_keyring_for_pre_exec);
            }
            let status = cmd.status().unwrap();
            assert!(status.success());
            let observed = std::fs::read_to_string(&out_file).unwrap();
            let (child_ses, child_read) = observed.split_once(':').expect("child probe format");
            assert_ne!(
                child_ses,
                parent_ses.to_string(),
                "child must have distinct _ses keyring"
            );
            assert_eq!(
                child_read, "NONE",
                "isolated child must not read parent @s secret"
            );
        }
    }

    clean_ipc.shutdown().await;

    // 5. Daemon shutdown must unlink and invalidate the @s operator secret key immediately
    //    so stopped or deleted homes never leave orphaned keys toward kernel.keys.maxkeys.
    #[cfg(target_os = "linux")]
    {
        assert_eq!(
            nexus_common::read_session_operator_secret(clean_temp.path()),
            None,
            "daemon shutdown must remove the @s operator secret key immediately"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn isolated_keyring_child_probe() {
    let Ok(home) = std::env::var("NEXUS_T1108B_HOME") else {
        return;
    };
    let out_file = std::env::var("NEXUS_T1108B_OUT").unwrap();
    const KEYCTL_GET_KEYRING_ID: libc::c_long = 0;
    const KEY_SPEC_SESSION_KEYRING: libc::c_long = -3;
    let child_ses = unsafe {
        libc::syscall(
            libc::SYS_keyctl,
            KEYCTL_GET_KEYRING_ID,
            KEY_SPEC_SESSION_KEYRING,
            0i32,
            0usize,
            0usize,
        )
    };
    let secret = nexus_common::read_session_operator_secret(Path::new(&home))
        .unwrap_or_else(|| "NONE".into());
    std::fs::write(out_file, format!("{child_ses}:{secret}")).unwrap();
}

#[tokio::test]
async fn gateway_owner_passkey_is_accepted_on_ipc_and_admin_while_device_peer_talk_and_untrusted_stay_denied(
) {
    let state = test_state().await;
    let (_alpha_id, alpha_session) =
        register_headed_agent(&state, "alpha", "ck_alpha_owner_test").await;
    let temp = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state.clone(),
        "boot-t1108-b-owner".into(),
        temp.path(),
        gateway_service_probe(),
    )
    .unwrap();
    let worker = command_worker::spawn(state.clone());

    // Ensure alpha has an attachable PTY transport row so local.terminal.describe succeeds end-to-end.
    state
        .store
        .identity_conn()
        .execute(
            "UPDATE sessions SET transport = 'pty' WHERE session_id = ?1",
            libsql::params![alpha_session.clone()],
        )
        .await
        .unwrap();

    let owner_ipc = owner_passkey_ipc_caller("dvs_1", "owner:dev_1");
    let owner_domain = owner_passkey_domain_caller("dvs_1", "owner:dev_1");

    // 1. Admin human authorization vs local-operator Locality::Local boundary:
    //    - owner-passkey domain caller succeeds on assign_agent_role (uses caller_is_human_admin),
    //    - while send_now (strictly local-operator / Locality::Local) refuses owner-passkey.
    state
        .assign_agent_role(
            &owner_domain,
            nexus_contracts::AssignRoleRequest {
                agent_id: Some(nexus_contracts::AgentId(_alpha_id.clone())),
                name: "alpha".into(),
                role: "reviewer".into(),
            },
        )
        .await
        .expect("owner-passkey domain caller must pass caller_is_human_admin on assign_agent_role");

    let send_now_err = ipc_query(
        temp.path(),
        Some(owner_ipc.clone()),
        "send_now",
        json!({ "agentId": _alpha_id, "name": "alpha", "expectedSessionId": alpha_session }),
    )
    .await
    .expect_err("owner-passkey caller (External) must NOT pass local-operator-only send_now");
    assert_eq!(send_now_err.0, codes::UNAUTHORIZED);

    // 2. IPC queries accepted for owner-passkey caller.
    let whoami = ipc_query(temp.path(), Some(owner_ipc.clone()), "whoami", json!({}))
        .await
        .expect("owner-passkey whoami must succeed");
    assert_eq!(whoami["sessionId"], "dvs_1");
    assert_eq!(whoami["tier"], "admin");

    let members = ipc_query(
        temp.path(),
        Some(owner_ipc.clone()),
        "members",
        json!({ "project": "default" }),
    )
    .await
    .expect("owner-passkey members query must succeed");
    assert!(members["members"].is_array(), "{members}");

    // 3. Terminal query (local.terminal.describe + local.terminal.switchSession) accepted.
    let terminal = ipc_query(
        temp.path(),
        Some(owner_ipc.clone()),
        "local.terminal.describe",
        json!({ "target": alpha_session }),
    )
    .await
    .expect("owner-passkey local.terminal.describe must succeed");
    assert_eq!(terminal["sessionId"], alpha_session);

    let switched = ipc_query(
        temp.path(),
        Some(owner_ipc.clone()),
        "local.terminal.switchSession",
        json!({ "target": "alpha" }),
    )
    .await
    .expect("owner-passkey local.terminal.switchSession must succeed");
    assert_eq!(switched, alpha_session);

    // 4. Session queue read (resolve_queue_requester) accepted.
    let queue_snapshot = ipc_query(
        temp.path(),
        Some(owner_ipc.clone()),
        "local.sessionQueue.read",
        json!({
            "project": "default",
            "requester": owner_ipc.clone(),
            "name": "alpha",
            "agentId": _alpha_id,
            "expectedSessionId": alpha_session,
        }),
    )
    .await
    .expect("owner-passkey local.sessionQueue.read must succeed");
    assert_eq!(queue_snapshot["sessionId"], alpha_session);

    // 5. Command acceptance + command_worker execution accepted for owner-passkey caller.
    let send_resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "owner-send-cmd".into(),
            caller: Some(owner_ipc.clone()),
            call: DaemonIpcCall::Command {
                command_id: "cmd-owner-send-1".into(),
                kind: command_kinds::message_post::SEND.into(),
                params: json!({
                    "to": { "verb": "dm", "agentId": _alpha_id, "name": "alpha" },
                    "body": "hello from verified owner passkey",
                }),
                idempotency_key: Some("idem-owner-send-1".into()),
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(
        send_resp.error.is_none(),
        "owner-passkey command execution failed: {:?}",
        send_resp.error
    );
    let send_result = send_resp.result.expect("owner-passkey DM send result");
    assert!(
        send_result
            .get("messageId")
            .and_then(Value::as_str)
            .is_some(),
        "expected messageId in owner-passkey DM send result: {send_result}"
    );

    let row = nexus_store::repos::CommandIntents::new(&state.store)
        .get("cmd-owner-send-1")
        .await
        .unwrap()
        .expect("persisted owner command intent row");
    assert_eq!(row.caller_session_id.as_deref(), Some("dvs_1"));
    assert_eq!(row.caller_principal_id.as_deref(), Some("owner:dev_1"));

    // Owner passkey also passes admin.evict end-to-end through command_worker + identity_admin.
    let evict_resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "owner-evict-cmd".into(),
            caller: Some(owner_ipc.clone()),
            call: DaemonIpcCall::Command {
                command_id: "cmd-owner-evict-1".into(),
                kind: command_kinds::admin::EVICT.into(),
                params: json!({ "agentId": _alpha_id, "name": "alpha" }),
                idempotency_key: Some("idem-owner-evict-1".into()),
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(
        evict_resp.error.is_none(),
        "owner-passkey admin.evict failed: {:?}",
        evict_resp.error
    );

    // 6. Negative controls: device, peer:talk, forged client_key, malformed owner, untrusted socket.
    let device_err = ipc_query(
        temp.path(),
        Some(device_ipc_caller("dev_1", "dvs_dev_1")),
        "local.terminal.describe",
        json!({ "target": alpha_session }),
    )
    .await
    .expect_err("device caller must be denied on local.terminal.describe");
    assert_eq!(device_err.0, codes::UNAUTHORIZED);

    let peer_talk_err = ipc_query(
        temp.path(),
        Some(peer_talk_ipc_caller("link1", "box", "alpha")),
        "local.terminal.describe",
        json!({ "target": alpha_session }),
    )
    .await
    .expect_err("peer:talk caller must be denied on local.terminal.describe");
    assert_eq!(peer_talk_err.0, codes::UNAUTHORIZED);

    let mut forged_ck = owner_ipc.clone();
    forged_ck.client_key = Some("ck_forged".into());
    let forged_ck_err = ipc_query(temp.path(), Some(forged_ck), "members", json!({}))
        .await
        .expect_err("owner caller carrying forged client_key must be denied");
    assert_eq!(forged_ck_err.0, codes::UNAUTHORIZED);

    let mut local_locality_owner = owner_ipc.clone();
    local_locality_owner.locality = Locality::Local;
    let local_err = ipc_query(
        temp.path(),
        Some(local_locality_owner),
        "local.terminal.describe",
        json!({ "target": alpha_session }),
    )
    .await
    .expect_err("owner caller claiming Locality::Local must be denied");
    assert_eq!(local_err.0, codes::UNAUTHORIZED);

    // Untrusted socket provenance (PeerProvenance::Missing) claiming owner-passkey must be denied.
    let untrusted_resp = daemon_ipc::handle_request_with_provenance(
        &state,
        &ipc.endpoint().token,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: ipc.endpoint().token.clone(),
            request_id: "owner-untrusted-sock".into(),
            caller: Some(owner_ipc),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: json!({}),
            },
        },
        &PeerProvenance::Missing,
        clean_terminal_probe().as_ref(),
    )
    .await;
    assert_eq!(
        untrusted_resp
            .error
            .expect("untrusted socket must fail")
            .code,
        codes::UNAUTHORIZED
    );

    command_worker::begin_shutdown(&state).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
    ipc.shutdown().await;
}

#[derive(Clone, Default)]
struct CapturedHeaders {
    operator_tokens: Arc<Mutex<Vec<Option<String>>>>,
}

async fn mock_ok_json(State(captured): State<CapturedHeaders>, headers: HeaderMap) -> Json<Value> {
    let tok = headers
        .get("x-nexus-operator-token")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    captured.operator_tokens.lock().unwrap().push(tok);
    Json(json!({
        "devices": [],
        "links": [],
        "generation": "1",
        "hooks": [],
        "errors": []
    }))
}

#[tokio::test]
async fn gateway_read_client_attaches_operator_token_when_eligible_and_omits_in_agent_env() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-b-cli".into(),
        temp.path(),
        clean_terminal_probe(),
    )
    .unwrap();

    let expected_token = ipc_query(
        temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect("obtain expected operator token")["token"]
        .as_str()
        .unwrap()
        .to_string();

    let captured = CapturedHeaders::default();
    let app = Router::new()
        .route("/api/v1/devices", get(mock_ok_json))
        .route("/api/v1/links", get(mock_ok_json))
        .route("/api/v1/hooks", get(mock_ok_json))
        .with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    std::fs::write(
        temp.path().join("gateway.json"),
        serde_json::to_vec(&json!({
            "pid": std::process::id(),
            "url": format!("http://{addr}")
        }))
        .unwrap(),
    )
    .unwrap();

    let home_str = temp.path().to_str().unwrap().to_string();

    // 1. Eligible operator environment (no NEXUS_REST_TOKEN, no agent markers).
    let home_for_eligible = home_str.clone();
    tokio::task::spawn_blocking(move || {
        with_test_env_vars(
            &[
                ("NEXUS_HOME", Some(&home_for_eligible)),
                ("NEXUS_REST_TOKEN", None),
                ("NEXUS_NAME", None),
                ("NEXUS_AGENT_ID", None),
                ("NEXUS_CLIENT_KEY", None),
                ("NEXUS_SESSION_ID", None),
                ("NEXUS_AGENT", None),
                ("NEXUS_MCP_TOKEN", None),
                ("CLAUDECODE", None),
                ("CODEX_THREAD_ID", None),
                ("OPENCODE_SESSION_ID", None),
                ("ANTIGRAVITY_AGENT", None),
                ("GEMINI_CLI_SESSION_ID", None),
                ("HERMES_SESSION_ID", None),
            ],
            || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let rc1 = device::run(DeviceCmd::List, true).await;
                    assert_eq!(rc1, std::process::ExitCode::SUCCESS);
                    let rc2 = link::run(LinkCmd::List, true).await;
                    assert_eq!(rc2, std::process::ExitCode::SUCCESS);
                    let rc3 = gateway::run(GatewayCmd::Hooks(GatewayHooksCmd::List), true).await;
                    assert_eq!(rc3, std::process::ExitCode::SUCCESS);
                });
            },
        );
    })
    .await
    .unwrap();

    {
        let tokens = captured.operator_tokens.lock().unwrap();
        assert_eq!(tokens.len(), 3);
        for tok in tokens.iter() {
            assert_eq!(
                tok.as_deref(),
                Some(expected_token.as_str()),
                "eligible local admin HTTP call must carry x-nexus-operator-token"
            );
        }
    }
    captured.operator_tokens.lock().unwrap().clear();

    // 2. Ineligible agent environment (CLAUDECODE=1 or registered agent credentials or NEXUS_REST_TOKEN).
    for (marker_key, marker_val) in [
        ("CLAUDECODE", "1"),
        ("NEXUS_CLIENT_KEY", "ck_agent_1"),
        ("NEXUS_REST_TOKEN", "bearer_explicit"),
    ] {
        let home_for_ineligible = home_str.clone();
        tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[
                    ("NEXUS_HOME", Some(&home_for_ineligible)),
                    ("NEXUS_REST_TOKEN", None),
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("CLAUDECODE", None),
                    (marker_key, Some(marker_val)),
                ],
                || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async {
                        let _ = device::run(DeviceCmd::List, true).await;
                    });
                },
            );
        })
        .await
        .unwrap();
    }

    {
        let tokens = captured.operator_tokens.lock().unwrap();
        assert_eq!(tokens.len(), 3);
        for tok in tokens.iter() {
            assert!(
                tok.is_none(),
                "ineligible/bearer env must NOT attach x-nexus-operator-token: {tok:?}"
            );
        }
    }

    server.abort();
    ipc.shutdown().await;
}

#[tokio::test]
async fn reparented_nexus_acp_descendant_is_denied_on_local_operator_token() {
    use nexus::operator_provenance::classify_managed_scope_from_cgroup;

    const LIVE_ACP_SCOPE: &str = "nexus-acp-a_s_55555555555555555555555555555555-2285789-2.scope";
    let live_cgroup =
        format!("0::/user.slice/user-1000.slice/user@1000.service/app.slice/{LIVE_ACP_SCOPE}\n");
    assert_eq!(
        classify_managed_scope_from_cgroup(&live_cgroup).as_deref(),
        Some(LIVE_ACP_SCOPE)
    );

    let my_pid = std::process::id();
    let my_uid = current_euid();
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let reparented_probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text: live_cgroup,
        // Reparented directly to PID 1 / systemd --user with zero AI harness ancestors.
        ancestors: vec![
            (
                my_pid,
                "sh".into(),
                vec!["sh".into(), "-c".into(), "nexus status".into()],
            ),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    });
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-b-reparented-acp".into(),
        temp.path(),
        reparented_probe,
    )
    .unwrap();
    let err = ipc_query(
        temp.path(),
        Some(local_operator_caller()),
        "local.operator.token",
        json!({}),
    )
    .await
    .expect_err("reparented nexus-acp descendant must be denied on local.operator.token");
    assert!(
        err.0 == codes::UNAUTHORIZED || err.0 == codes::FORBIDDEN,
        "unexpected error code: {err:?}"
    );
    assert!(err.1.contains("operator authority refused"), "{}", err.1);
    assert!(err.1.contains(LIVE_ACP_SCOPE), "{}", err.1);
    ipc.shutdown().await;
}
