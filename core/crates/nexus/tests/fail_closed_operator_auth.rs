#[cfg(unix)]
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::ambient::with_test_env_vars;
use nexus::daemon::{daemon_ipc, AppState};
use nexus::operator_provenance::{ProcessProvenanceProbe, ProcessSnapshot};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Locality,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::CommandIntents;
use nexus_store::Store;
use serde::{Deserialize, Serialize};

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

#[derive(Debug, Serialize, Deserialize)]
struct IpcProbeOutput {
    whoami: DaemonIpcResponse,
    send: DaemonIpcResponse,
}

#[derive(Debug, Serialize, Deserialize)]
struct CliAmbientOutput {
    status: String,
    code: Option<i32>,
    message: Option<String>,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Serialize, Deserialize)]
struct KeyringProbeOutput {
    child_ses_id: i32,
    search_rc: i64,
    search_errno: i32,
}

#[cfg(target_os = "linux")]
mod linux_keyctl {
    pub const KEYCTL_GET_KEYRING_ID: libc::c_long = 0;
    pub const KEYCTL_REVOKE: libc::c_long = 3;
    pub const KEYCTL_UNLINK: libc::c_long = 9;
    pub const KEYCTL_SEARCH: libc::c_long = 10;
    pub const KEYCTL_READ: libc::c_long = 11;
    pub const KEYCTL_SET_TIMEOUT: libc::c_long = 15;
    pub const KEYCTL_INVALIDATE: libc::c_long = 21;
    pub const KEY_SPEC_SESSION_KEYRING: libc::c_long = -3;

    pub struct SessionKeyGuard(pub i32);

    impl Drop for SessionKeyGuard {
        fn drop(&mut self) {
            unsafe {
                // Invalidate FIRST while still possessing the key via @s, then unlink.
                let inv = libc::syscall(
                    libc::SYS_keyctl,
                    KEYCTL_INVALIDATE,
                    libc::c_long::from(self.0),
                    0usize,
                    0usize,
                    0usize,
                );
                if inv < 0 {
                    let _ = libc::syscall(
                        libc::SYS_keyctl,
                        KEYCTL_REVOKE,
                        libc::c_long::from(self.0),
                        0usize,
                        0usize,
                        0usize,
                    );
                }
                let _ = libc::syscall(
                    libc::SYS_keyctl,
                    KEYCTL_UNLINK,
                    libc::c_long::from(self.0),
                    KEY_SPEC_SESSION_KEYRING,
                    0usize,
                    0usize,
                );
            }
        }
    }

    pub fn get_session_keyring_id(create: bool) -> std::io::Result<i32> {
        let rc = unsafe {
            libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_GET_KEYRING_ID,
                KEY_SPEC_SESSION_KEYRING,
                libc::c_long::from(i32::from(create)),
                0usize,
                0usize,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error());
        }
        unsafe {
            let _ = libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_SET_TIMEOUT,
                rc,
                60usize,
                0usize,
                0usize,
            );
        }
        Ok(rc as i32)
    }

    pub fn add_user_key_to_session(description: &str, payload: &str) -> std::io::Result<i32> {
        let key_type = std::ffi::CString::new("user").unwrap();
        let desc = std::ffi::CString::new(description).unwrap();
        let rc = unsafe {
            libc::syscall(
                libc::SYS_add_key,
                key_type.as_ptr(),
                desc.as_ptr(),
                payload.as_ptr(),
                payload.len(),
                KEY_SPEC_SESSION_KEYRING,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error());
        }
        unsafe {
            let _ = libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_SET_TIMEOUT,
                rc,
                60usize,
                0usize,
                0usize,
            );
        }
        Ok(rc as i32)
    }

    pub fn search_session_user_key(description: &str) -> Result<i32, i32> {
        let key_type = std::ffi::CString::new("user").unwrap();
        let desc = std::ffi::CString::new(description).unwrap();
        let rc = unsafe {
            libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_SEARCH,
                KEY_SPEC_SESSION_KEYRING,
                key_type.as_ptr(),
                desc.as_ptr(),
                0usize,
            )
        };
        if rc < 0 {
            Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(-1))
        } else {
            Ok(rc as i32)
        }
    }

    pub fn read_key_string(key_id: i32) -> std::io::Result<String> {
        let mut buf = [0u8; 256];
        let rc = unsafe {
            libc::syscall(
                libc::SYS_keyctl,
                KEYCTL_READ,
                libc::c_long::from(key_id),
                buf.as_mut_ptr(),
                buf.len(),
                0usize,
            )
        };
        if rc < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let len = (rc as usize).min(buf.len());
        Ok(String::from_utf8_lossy(&buf[..len]).into_owned())
    }
}

#[tokio::test]
async fn child_helper() {
    let Ok(role) = std::env::var("NEXUS_T1108_CHILD_ROLE") else {
        return;
    };
    let out_path = PathBuf::from(std::env::var("NEXUS_T1108_OUT").expect("NEXUS_T1108_OUT"));

    match role.as_str() {
        "ipc_probe" => {
            let home = PathBuf::from(std::env::var("NEXUS_T1108_HOME").expect("NEXUS_T1108_HOME"));
            let whoami = daemon_ipc::call_daemon_ipc(
                &home,
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: "t1108-child-whoami".into(),
                    caller: Some(local_operator_caller()),
                    call: DaemonIpcCall::Query {
                        method: "whoami".into(),
                        params: serde_json::json!({}),
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .expect("call whoami over daemon IPC");

            let send = daemon_ipc::call_daemon_ipc(
                &home,
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: "t1108-child-send".into(),
                    caller: Some(local_operator_caller()),
                    call: DaemonIpcCall::Command {
                        command_id: "cmd-t1108-child-send".into(),
                        kind: nexus_store::command_kinds::message_post::SEND.into(),
                        params: serde_json::json!({
                            "target": "general",
                            "text": "forged operator post"
                        }),
                        idempotency_key: None,
                    },
                },
                Duration::from_secs(5),
            )
            .await
            .expect("call message.post.send over daemon IPC");

            let payload = serde_json::to_vec(&IpcProbeOutput { whoami, send }).unwrap();
            std::fs::write(&out_path, payload).unwrap();
        }
        "cli_ambient_probe" => {
            let out = with_test_env_vars(
                &[
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("NEXUS_SESSION_ID", None),
                    ("NEXUS_AGENT", None),
                    ("NEXUS_MCP_TOKEN", None),
                    ("CODEX_THREAD_ID", None),
                    ("CODEX_SESSION_ID", None),
                    ("CODEX_SANDBOX", None),
                    ("CLAUDECODE", None),
                    ("CLAUDE_CODE_SESSION_ID", None),
                    ("CLAUDE_CODE_ENTRYPOINT", None),
                    ("ANTIGRAVITY_AGENT", None),
                    ("ANTIGRAVITY_CONVERSATION_ID", None),
                    ("OPENCODE_SESSION_ID", None),
                    ("OPENCODE_SERVER_URL", None),
                    ("GEMINI_CLI_SESSION_ID", None),
                    ("HERMES_SESSION_ID", None),
                    ("HERMES_AGENT", None),
                ],
                || match nexus::cli::ambient::identity_from_env_result() {
                    Ok(None) => CliAmbientOutput {
                        status: "ok_none".into(),
                        code: None,
                        message: None,
                    },
                    Ok(Some(_)) => CliAmbientOutput {
                        status: "ok_some".into(),
                        code: None,
                        message: None,
                    },
                    Err(err) => CliAmbientOutput {
                        status: "err".into(),
                        code: Some(err.code),
                        message: Some(err.message),
                    },
                },
            );
            std::fs::write(&out_path, serde_json::to_vec(&out).unwrap()).unwrap();
        }
        #[cfg(target_os = "linux")]
        "keyring_probe" => {
            let child_ses_id = linux_keyctl::get_session_keyring_id(false).unwrap_or(-1);
            let probe_desc = std::env::var("NEXUS_KEYRING_PROBE_DESC")
                .unwrap_or_else(|_| "nexus-t1108-parent-secret".to_string());
            let (search_rc, search_errno) = match linux_keyctl::search_session_user_key(&probe_desc)
            {
                Ok(key_id) => (i64::from(key_id), 0),
                Err(errno) => (-1, errno),
            };
            let payload = serde_json::to_vec(&KeyringProbeOutput {
                child_ses_id,
                search_rc,
                search_errno,
            })
            .unwrap();
            let tmp = out_path.with_extension("tmp");
            std::fs::write(&tmp, payload).unwrap();
            std::fs::rename(&tmp, &out_path).unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        other => panic!("unexpected NEXUS_T1108_CHILD_ROLE: {other}"),
    }
}

#[cfg(unix)]
fn spawn_harness_child(
    harness_arg0: &str,
    role: &str,
    out_path: &Path,
    nexus_home: Option<&Path>,
) -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(exe);
    cmd.arg0(harness_arg0);
    cmd.args(["child_helper", "--exact", "--nocapture"]);
    cmd.env("NEXUS_T1108_CHILD_ROLE", role);
    cmd.env("NEXUS_T1108_OUT", out_path);
    if let Some(home) = nexus_home {
        cmd.env("NEXUS_T1108_HOME", home);
    }
    cmd.spawn().expect("spawn harness child")
}

#[cfg(unix)]
#[tokio::test]
async fn red1_socket_peer_under_harness_cannot_claim_local_operator() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state, "boot-t1108-red1".into(), temp.path()).unwrap();

    for harness in ["claude", "codex", "opencode", "agy"] {
        let out_path = temp.path().join(format!("ipc-{harness}.json"));
        let mut child = spawn_harness_child(harness, "ipc_probe", &out_path, Some(temp.path()));
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "{harness} child helper exited {status}");

        let output: IpcProbeOutput =
            serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap();

        let whoami_err = output.whoami.error.as_ref().unwrap_or_else(|| {
            panic!(
                "{harness} peer claiming local-operator on whoami MUST be refused, got result: {:?}",
                output.whoami.result
            )
        });
        assert_eq!(whoami_err.code, codes::UNAUTHORIZED);
        assert!(
            whoami_err.message.contains("operator authority refused"),
            "unexpected whoami error for {harness}: {}",
            whoami_err.message
        );
        assert!(
            whoami_err.message.contains("nexus adopt"),
            "expected adoption hint for {harness}: {}",
            whoami_err.message
        );

        let send_err = output.send.error.as_ref().unwrap_or_else(|| {
            panic!(
                "{harness} peer claiming local-operator on message.post.send MUST be refused, got result: {:?}",
                output.send.result
            )
        });
        assert_eq!(send_err.code, codes::UNAUTHORIZED);
    }

    ipc.shutdown().await;
}

#[tokio::test]
async fn red2_cli_ambient_refuses_harness_process_and_extended_markers() {
    for (marker, value) in [
        ("OPENCODE_SESSION_ID", "oc_sess_123"),
        ("OPENCODE_SERVER_URL", "http://127.0.0.1:4096"),
        ("GEMINI_CLI_SESSION_ID", "gemini_sess_123"),
        ("HERMES_SESSION_ID", "hermes_sess_123"),
        ("HERMES_AGENT", "1"),
    ] {
        with_test_env_vars(
            &[
                ("NEXUS_NAME", None),
                ("NEXUS_AGENT_ID", None),
                ("NEXUS_CLIENT_KEY", None),
                ("NEXUS_SESSION_ID", None),
                ("NEXUS_AGENT", None),
                ("NEXUS_MCP_TOKEN", None),
                ("OPENCODE_SESSION_ID", None),
                ("OPENCODE_SERVER_URL", None),
                ("GEMINI_CLI_SESSION_ID", None),
                ("HERMES_SESSION_ID", None),
                ("HERMES_AGENT", None),
                (marker, Some(value)),
            ],
            || {
                let err = nexus::cli::ambient::identity_from_env_result()
                    .expect_err("extended harness shell marker must fail closed");
                assert_eq!(err.code, codes::UNAUTHORIZED);
                assert!(err.message.contains(marker));
            },
        );
    }

    #[cfg(unix)]
    {
        let temp = tempfile::tempdir().unwrap();
        let out_path = temp.path().join("cli-ambient.json");
        let mut child = spawn_harness_child("claude", "cli_ambient_probe", &out_path, None);
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "cli_ambient_probe child exited {status}");

        let output: CliAmbientOutput =
            serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap();
        assert_eq!(
            output.status, "err",
            "CLI invoked under claude without env markers MUST fail closed, got {output:?}"
        );
        assert_eq!(output.code, Some(codes::UNAUTHORIZED));
        assert!(output
            .message
            .as_deref()
            .unwrap_or("")
            .contains("nexus adopt"));
    }
}

#[tokio::test]
async fn red3_socket_rejects_caller_none_on_protected_command_before_durable_enqueue() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let ipc =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-t1108-red3".into(), temp.path()).unwrap();

    let resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "t1108-caller-none".into(),
            caller: None,
            call: DaemonIpcCall::Enqueue {
                command_id: "cmd-t1108-caller-none".into(),
                kind: nexus_store::command_kinds::message_post::SEND.into(),
                params: serde_json::json!({
                    "target": "general",
                    "text": "unauthenticated enqueue"
                }),
                idempotency_key: None,
                retry_failed: false,
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let err = resp
        .error
        .expect("caller: None on protected command over socket must fail closed");
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(CommandIntents::new(&state.store)
        .get("cmd-t1108-caller-none")
        .await
        .unwrap()
        .is_none());

    ipc.shutdown().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn red4_mux_spawned_child_gets_isolated_session_keyring() {
    let parent_ses_id = linux_keyctl::get_session_keyring_id(true).expect("parent session keyring");
    let probe_desc = format!("nexus-mux-probe-{}", uuid::Uuid::new_v4().simple());
    let secret_key_id = linux_keyctl::add_user_key_to_session(&probe_desc, "super-secret-token")
        .expect("add secret key to parent session keyring");
    let _secret_guard = linux_keyctl::SessionKeyGuard(secret_key_id);
    assert_eq!(
        linux_keyctl::read_key_string(secret_key_id).unwrap(),
        "super-secret-token"
    );

    let temp = tempfile::tempdir().unwrap();
    let out_path = temp.path().join("keyring-probe.json");
    let nexus_bin = PathBuf::from(env!("CARGO_BIN_EXE_nexus"));
    let child_exe = std::env::current_exe().unwrap();

    let mut req = nexus_mux::SpawnMuxRequest::new(
        nexus_bin,
        "s_t1108_keyring",
        temp.path().to_path_buf(),
        child_exe.to_string_lossy().into_owned(),
    );
    req.args = vec![
        "child_helper".into(),
        "--exact".into(),
        "--nocapture".into(),
    ];
    req.env = vec![
        ("NEXUS_T1108_CHILD_ROLE".into(), "keyring_probe".into()),
        ("NEXUS_KEYRING_PROBE_DESC".into(), probe_desc),
        (
            "NEXUS_T1108_OUT".into(),
            out_path.to_string_lossy().into_owned(),
        ),
    ];

    let (_manifest, client, _hello, _snapshot, _events) = nexus_mux::spawn_detached_mux_host(req)
        .await
        .expect("spawn_detached_mux_host");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !out_path.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let output: KeyringProbeOutput = serde_json::from_slice(
        &std::fs::read(&out_path).expect("child keyring probe output file must exist"),
    )
    .unwrap();

    client.kill().await.ok();

    assert_ne!(
        output.child_ses_id, parent_ses_id,
        "spawned child must NOT inherit parent session keyring id {parent_ses_id}"
    );
    assert!(
        output.search_rc < 0 && output.search_errno == libc::ENOKEY,
        "child must NOT be able to search/read parent session key, got rc={} errno={}",
        output.search_rc,
        output.search_errno
    );
}

#[tokio::test]
async fn clean_terminal_socket_peer_allows_local_operator() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let ipc = daemon_ipc::spawn_daemon_ipc(state, "boot-t1108-clean".into(), temp.path()).unwrap();

    let resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "t1108-clean-whoami".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::json!({}),
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    assert!(
        resp.error.is_none(),
        "clean terminal should succeed: {resp:?}"
    );
    let whoami = resp.result.unwrap();
    assert_eq!(whoami["sessionId"], "local-operator");
    assert_eq!(whoami["tier"], "admin");

    ipc.shutdown().await;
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

#[tokio::test]
async fn socket_peer_in_managed_nexus_mux_scope_is_refused() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let my_pid = std::process::id();
    let my_uid = current_euid();
    let probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-mux-s_triage-1538-5.scope\n"
                .into(),
        ancestors: vec![
            (my_pid, "nexus".into(), vec!["nexus".into(), "whoami".into()]),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    });
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-mux-scope".into(),
        temp.path(),
        probe,
    )
    .unwrap();

    for call in [
        DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::json!({}),
        },
        DaemonIpcCall::Command {
            command_id: "cmd-t1108-mux-scope-send".into(),
            kind: nexus_store::command_kinds::message_post::SEND.into(),
            params: serde_json::json!({
                "target": "general",
                "text": "forged from managed scope"
            }),
            idempotency_key: None,
        },
    ] {
        let resp = daemon_ipc::call_daemon_ipc(
            temp.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "t1108-mux-scope".into(),
                caller: Some(local_operator_caller()),
                call,
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let err = resp.error.expect("managed scope must be refused");
        assert_eq!(err.code, codes::UNAUTHORIZED);
        assert!(err.message.contains("nexus-mux-s_triage-1538-5.scope"));
        assert!(err.message.contains("restore agent credentials"));
    }

    ipc.shutdown().await;
}

#[tokio::test]
async fn socket_peer_in_kitty_under_claude_ancestor_is_refused_with_adoption_hint() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let my_pid = std::process::id();
    let my_uid = current_euid();
    let probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid,
        cgroup_text:
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n"
                .into(),
        ancestors: vec![
            (my_pid, "nexus".into(), vec!["nexus".into(), "whoami".into()]),
            (9001, "claude".into(), vec!["claude".into()]),
            (9000, "zsh".into(), vec!["-zsh".into()]),
            (8999, "tmux".into(), vec!["tmux".into()]),
            (8998, "kitty".into(), vec!["/usr/bin/kitty".into()]),
            (1, "systemd".into(), vec!["/sbin/init".into()]),
        ],
    });
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-kitty-claude".into(),
        temp.path(),
        probe,
    )
    .unwrap();

    let resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "t1108-kitty-claude".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::json!({}),
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let err = resp
        .error
        .expect("kitty terminal running claude must refuse ambient operator");
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(err.message.contains("AI harness 'claude'"));
    assert!(err.message.contains("nexus adopt"));

    ipc.shutdown().await;
}

#[tokio::test]
async fn socket_peer_in_kitty_and_gateway_service_allows_local_operator() {
    let my_pid = std::process::id();
    let my_uid = current_euid();

    for (cgroup_text, ancestors) in [
        (
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n",
            vec![
                (my_pid, "nexus".into(), vec!["nexus".into(), "whoami".into()]),
                (9000, "zsh".into(), vec!["-zsh".into()]),
                (8999, "tmux".into(), vec!["tmux".into()]),
                (8998, "kitty".into(), vec!["/usr/bin/kitty".into()]),
                (1, "systemd".into(), vec!["/sbin/init".into()]),
            ],
        ),
        (
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n",
            vec![
                (
                    my_pid,
                    "node".into(),
                    vec!["node".into(), "/usr/lib/nexus-gateway/dist/index.js".into()],
                ),
                (1414, "systemd".into(), vec!["/lib/systemd/systemd".into(), "--user".into()]),
                (1, "systemd".into(), vec!["/sbin/init".into()]),
            ],
        ),
    ] {
        let state = test_state().await;
        let temp = tempfile::tempdir().unwrap();
        let probe = Arc::new(SyntheticPeerProbe {
            peer_pid: my_pid,
            euid: my_uid,
            cgroup_text: cgroup_text.into(),
            ancestors,
        });
        let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
            state,
            "boot-t1108-allowed".into(),
            temp.path(),
            probe,
        )
        .unwrap();

        let resp = daemon_ipc::call_daemon_ipc(
            temp.path(),
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: "t1108-allowed-whoami".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "whoami".into(),
                    params: serde_json::json!({}),
                },
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(resp.error.is_none(), "allowed peer should succeed: {resp:?}");
        let whoami = resp.result.unwrap();
        assert_eq!(whoami["sessionId"], "local-operator");
        assert_eq!(whoami["tier"], "admin");

        ipc.shutdown().await;
    }
}

#[tokio::test]
async fn socket_peer_with_uid_mismatch_is_refused() {
    let state = test_state().await;
    let temp = tempfile::tempdir().unwrap();
    let my_pid = std::process::id();
    let my_uid = current_euid();
    let probe = Arc::new(SyntheticPeerProbe {
        peer_pid: my_pid,
        euid: my_uid.wrapping_add(1),
        cgroup_text: "0::/user.slice/session-2.scope\n".into(),
        ancestors: vec![(
            my_pid,
            "nexus".into(),
            vec!["nexus".into(), "whoami".into()],
        )],
    });
    let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
        state,
        "boot-t1108-uid".into(),
        temp.path(),
        probe,
    )
    .unwrap();

    let resp = daemon_ipc::call_daemon_ipc(
        temp.path(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: "t1108-uid-mismatch".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::json!({}),
            },
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let err = resp.error.expect("uid mismatch must fail closed");
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(err.message.contains("does not match daemon uid"));

    ipc.shutdown().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn pre_exec_keyring_isolation_gives_child_distinct_keyring() {
    let parent_ses_id = linux_keyctl::get_session_keyring_id(true).expect("parent session keyring");
    let probe_desc = format!("nexus-preexec-probe-{}", uuid::Uuid::new_v4().simple());
    let secret_key_id = linux_keyctl::add_user_key_to_session(&probe_desc, "super-secret-token")
        .expect("add secret key to parent session keyring");
    let _secret_guard = linux_keyctl::SessionKeyGuard(secret_key_id);

    let temp = tempfile::tempdir().unwrap();
    let out_path = temp.path().join("pre-exec-keyring.json");
    let exe = std::env::current_exe().unwrap();
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["child_helper", "--exact", "--nocapture"]);
    cmd.env("NEXUS_T1108_CHILD_ROLE", "keyring_probe");
    cmd.env("NEXUS_KEYRING_PROBE_DESC", &probe_desc);
    cmd.env("NEXUS_T1108_OUT", &out_path);
    unsafe {
        cmd.pre_exec(nexus_common::isolate_child_session_keyring_for_pre_exec);
    }
    let mut child = cmd.spawn().unwrap();
    let status = tokio::task::spawn_blocking(move || child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "pre_exec child exited {status}");

    let output: KeyringProbeOutput =
        serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap();
    assert_ne!(output.child_ses_id, parent_ses_id);
    assert!(output.search_rc < 0 && output.search_errno == libc::ENOKEY);
}

/// T-1108 P1-1 (Indigo review of Part B, 12-09): headless ACP agents run in
/// `nexus-acp-<agent>-<pid>-<n>.scope` (nexus-agent engine scope kind "acp"), which the managed
/// scope list missed. A child that detaches (`setsid`/`nohup &`) is reparented to the systemd user
/// manager, so the harness ancestor walk finds nothing, while the cgroup still names the agent
/// scope. Every Nexus-created `nexus-*.scope` must be refused, including kinds added later.
#[tokio::test]
async fn detached_child_of_any_managed_nexus_scope_is_refused_operator_authority() {
    let scopes = [
        // The live shape: nimbus's headless agy on batch7.
        "nexus-acp-a_s_55555555555555555555555555555555-2285789-2.scope",
        // Headed PTY sessions (nexus-pty systemd_scope kind "pty").
        "nexus-pty-s_headed-4242-1.scope",
        // A scope kind that does not exist yet: the rule must not be a fixed prefix list.
        "nexus-futurekind-a_s_next-77-3.scope",
    ];
    for scope in scopes {
        let state = test_state().await;
        let temp = tempfile::tempdir().unwrap();
        let my_pid = std::process::id();
        let my_uid = current_euid();
        let probe = Arc::new(SyntheticPeerProbe {
            peer_pid: my_pid,
            euid: my_uid,
            cgroup_text: format!(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/{scope}\n"
            ),
            // A detached shell: its parent is the systemd user manager, not the harness.
            ancestors: vec![
                (
                    my_pid,
                    "sh".into(),
                    vec!["sh".into(), "-c".into(), "nexus whoami".into()],
                ),
                (
                    1414,
                    "systemd".into(),
                    vec!["/lib/systemd/systemd".into(), "--user".into()],
                ),
            ],
        });
        let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
            state,
            format!("boot-t1108-detached-{}", scope.len()),
            temp.path(),
            probe,
        )
        .unwrap();
        for call in [
            DaemonIpcCall::Query {
                method: "whoami".into(),
                params: serde_json::json!({}),
            },
            DaemonIpcCall::Command {
                command_id: format!("cmd-t1108-detached-{}", scope.len()),
                kind: nexus_store::command_kinds::message_post::SEND.into(),
                params: serde_json::json!({ "target": "general", "text": "forged from a detached agent child" }),
                idempotency_key: None,
            },
        ] {
            let resp = daemon_ipc::call_daemon_ipc(
                temp.path(),
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: "t1108-detached".into(),
                    caller: Some(local_operator_caller()),
                    call,
                },
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let err = resp
                .error
                .unwrap_or_else(|| panic!("{scope}: detached agent child must be refused"));
            assert_eq!(err.code, codes::UNAUTHORIZED, "{scope}");
            assert!(err.message.contains(scope), "{scope}: {}", err.message);
        }
        ipc.shutdown().await;
    }
}

/// The general rule refuses only Nexus-created scopes: services and other apps' scopes stay
/// eligible (the operator's terminal, the Gateway service, the daemon service).
#[test]
fn managed_scope_rule_is_general_but_leaves_services_and_terminals_eligible() {
    use nexus::operator_provenance::classify_managed_scope_from_cgroup;
    for managed in [
        "nexus-acp-a_s_x-1-1.scope",
        "nexus-pty-s_y-2-1.scope",
        "nexus-mux-s_z-3-1.scope",
        "nexus-anything-else-4-1.scope",
    ] {
        let line =
            format!("0::/user.slice/user-1000.slice/user@1000.service/app.slice/{managed}\n");
        assert_eq!(
            classify_managed_scope_from_cgroup(&line).as_deref(),
            Some(managed)
        );
    }
    for allowed in [
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-gateway.service\n",
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-daemon.service\n",
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-10729.scope\n",
        "0::/user.slice/user-1000.slice/session-2.scope\n",
    ] {
        assert_eq!(
            classify_managed_scope_from_cgroup(allowed),
            None,
            "{allowed}"
        );
    }
}
