//! Isolated adopted Claude PTY + real `GatewayStreamSocket` + `DaemonApp` boot regression tests
//! for the T-1161 same-thread `std::sync::Mutex` re-entrancy deadlock (`resolve_model_source` ->
//! `notify_model_state` -> `switch_state_with_active`).
//!
//! All tests run inside isolated `tempfile` `NEXUS_HOME` directories and NEVER touch live
//! `~/.local/state/nexus`, live `~/.nexus`, or any live daemon/Gateway/DB.
#![cfg(unix)]

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::cli::ambient::TestEnvGuard;
use nexus::daemon::daemon_ipc::{call_daemon_ipc, spawn_daemon_ipc};
use nexus::daemon::gateway_stream_socket::{
    read_gateway_stream_endpoint_manifest, spawn_gateway_stream_socket, write_gateway_client_frame,
    GatewayStreamClientFrame, GatewayStreamEndpoint, GatewayStreamFrame, GatewayStreamPublisher,
};
use nexus::daemon::hook_decisions::HookDecisionBroker;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{
    ports::AgentTurnExecutionPort, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind,
    Locality, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_harness_claude::native::bridge::ClaudeNativeBridgePaths;
use nexus_harness_claude::storage::{ClaudeRuntimeLaunch, ClaudeRuntimeStateRepo};
use nexus_mux::MuxHostConfig;
use nexus_pty::MuxHarness;
use nexus_store::repos::{
    AgentRuntimes, Agents, IdentitySessions, NewAgent, NewAgentRuntime, NewIdentitySession,
    NewSession, Sessions,
};
use nexus_store::{DaemonStore, Store};
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream;

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");

async fn read_gateway_frame(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
) -> GatewayStreamFrame {
    let len = reader.read_u32().await.unwrap() as usize;
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await.unwrap();
    serde_json::from_slice(&payload).unwrap()
}

async fn spawn_claude_mux_host(home: &Path, sid: &str) -> MuxHarness {
    let socket = nexus_mux::mux_socket_path(home, sid);
    let mut cfg = MuxHostConfig::new(
        sid,
        home,
        socket,
        uuid::Uuid::new_v4().to_string(),
        "/bin/sh",
    );
    cfg.args = vec!["-c".into(), "exec sleep 120".into()];
    cfg.cwd = Some(home.to_path_buf());
    MuxHarness::spawn_in_process(cfg).await.unwrap()
}

async fn seed_adopted_claude_runtime(
    store: &Store,
    home: &Path,
    sid: &str,
    aid: &str,
    name: &str,
    native_sid: &str,
    seed_session_row: bool,
) -> ClaudeNativeBridgePaths {
    let cwd = home.to_string_lossy().into_owned();
    Agents::new(store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    if seed_session_row {
        Sessions::new(store)
            .create(NewSession {
                session_id: SessionId(sid.into()),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some(native_sid.into()),
                client_key: Some(format!("ck_{sid}")),
                cwd: Some(cwd.clone()),
                project: "default".into(),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(store)
            .set_agent_id(&SessionId(sid.into()), aid)
            .await
            .unwrap();
    }
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.into(),
            agent_id: aid.into(),
            harness: "claude".into(),
            cwd: Some(cwd.clone()),
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    IdentitySessions::new(store)
        .upsert(NewIdentitySession {
            runtime_id: sid.into(),
            agent_id: aid.into(),
            project: "default".into(),
            harness: "claude".into(),
            mode: "headed".into(),
            backend: Some("mux".into()),
            cwd: Some(cwd.clone()),
            native_resume_key: Some(native_sid.into()),
            client_key: Some(format!("ck_{sid}")),
        })
        .await
        .unwrap();

    let paths = ClaudeNativeBridgePaths::new(home, &SessionId(sid.into()));
    std::fs::create_dir_all(&paths.bridge_dir).unwrap();
    let transcript = paths.bridge_dir.join(format!("{native_sid}.jsonl"));
    std::fs::write(&transcript, b"").unwrap();
    std::fs::write(
        &paths.hook_log_path,
        format!(
            "{}\n",
            json!({
                "event": "SessionStart",
                "payload": {
                    "hook_event_name": "SessionStart",
                    "session_id": native_sid,
                    "transcript_path": transcript,
                }
            })
        ),
    )
    .unwrap();
    ClaudeRuntimeStateRepo::new(store)
        .upsert_launch(ClaudeRuntimeLaunch {
            runtime_id: SessionId(sid.into()),
            bridge_dir: paths.bridge_dir.clone(),
            claude_session_id: Some(native_sid.into()),
            launch_cwd: home.to_path_buf(),
            transcript_path: Some(transcript),
            bridge_pid: None,
            hook_pids_json: None,
        })
        .await
        .unwrap();
    paths
}

fn local_operator_whoami_request(request_id: &str) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: request_id.into(),
        caller: Some(DaemonIpcCaller {
            name: Some("Local Operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "whoami".into(),
            params: json!({}),
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_thread_adopted_claude_boot_with_real_gateway_stream_and_ipc_never_deadlocks() {
    let dir = tempfile::Builder::new()
        .prefix("t1161-boot-")
        .tempdir()
        .unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);

    let sid = "s_adopted_beacon";
    let aid = "a_adopted_beacon";
    let native_sid = "native-beacon";
    let native_host = spawn_claude_mux_host(dir.path(), sid).await;

    let daemon_store = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let paths =
        seed_adopted_claude_runtime(&store, dir.path(), sid, aid, "beacon", native_sid, true).await;

    // 1. Start real GatewayStreamSocket BEFORE booting AppState so we observe the exact
    //    boot-time `SessionModelState` frame emitted during `adopt_active_pty_runtimes()`.
    let boot_epoch = format!("boot_t1161_{}", std::process::id());
    let publisher = GatewayStreamPublisher::new(128);
    let _gateway_stream_handle =
        spawn_gateway_stream_socket(store.clone(), publisher.clone(), boot_epoch.clone()).unwrap();
    let endpoint = read_gateway_stream_endpoint_manifest().unwrap();
    let mut gw_client = UnixStream::connect(&endpoint.path).await.unwrap();
    write_gateway_client_frame(
        &mut gw_client,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: endpoint.token.clone(),
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(2), read_gateway_frame(&mut gw_client))
        .await
        .expect("gateway stream ready frame");
    assert!(matches!(ready, GatewayStreamFrame::Ready { .. }));

    // 2. Wire AppState identically to production `main.rs:250` with `Some(gateway_stream)` and
    //    `Some(hook_decisions_broker)`, plus real `spawn_daemon_ipc`.
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let state = AppState::wire_pty_with_gateway_stream_and_hook_decisions(
        store.clone(),
        &Config::default(),
        Some(publisher),
        Some(broker),
    );
    let _ipc_handle = spawn_daemon_ipc(state.clone(), boot_epoch, dir.path()).unwrap();

    // 3. Boot adoption MUST complete immediately without self-deadlocking Worker #1 inside
    //    `attach_claude_model_reporting` -> `resolve_model_source` -> `notify_model_state`.
    tokio::time::timeout(
        Duration::from_secs(5),
        state.wait_for_runtime_identity_ready(),
    )
    .await
    .expect("wait_for_runtime_identity_ready timed out (boot deadlock)")
    .unwrap();

    // 4. Concurrently exercise `active_turn_sessions()`, real `daemon-ipc.sock` `whoami`,
    //    real `gateway-stream.sock` frame delivery, and `statusline` / `observe_hooks` updates.
    let (active_turns, ipc_whoami, boot_model_frame) =
        tokio::time::timeout(Duration::from_secs(5), async {
            let active_fut = async {
                state
                    .pty_supervisor()
                    .unwrap()
                    .transport()
                    .active_turn_sessions()
            };
            let ipc_fut = call_daemon_ipc(
                dir.path(),
                local_operator_whoami_request("t1161-boot-whoami"),
                Duration::from_secs(3),
            );
            let gw_fut = async {
                loop {
                    if let GatewayStreamFrame::SessionModelState {
                        session_id,
                        state: model_state,
                        ..
                    } = read_gateway_frame(&mut gw_client).await
                    {
                        if session_id == sid {
                            break model_state;
                        }
                    }
                }
            };
            tokio::join!(active_fut, ipc_fut, gw_fut)
        })
        .await
        .expect("concurrent active_turn_sessions / IPC whoami / gateway_stream stalled!");

    assert!(active_turns.is_empty());
    let whoami_resp = ipc_whoami.expect("daemon IPC whoami must succeed immediately");
    assert!(
        whoami_resp.error.is_none() && whoami_resp.result.is_some(),
        "daemon IPC whoami returned error: {:?}",
        whoami_resp.error
    );
    assert_eq!(boot_model_frame["nativeSessionId"], native_sid);
    assert_eq!(boot_model_frame["backend"], "headed");

    // Verify subsequent live statusline push on the adopted runtime also reaches gateway-stream.sock
    // without deadlocking.
    std::fs::write(
        &paths.statusline_path,
        json!({
            "observedAt": 1_700_000_000_000_i64,
            "payload": {
                "session_id": native_sid,
                "model": {"id": "claude-opus-4-6", "display_name": "Opus 4.6"},
                "effort": {"level": "medium"}
            }
        })
        .to_string(),
    )
    .unwrap();
    let statusline_frame = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id,
                state: model_state,
                ..
            } = read_gateway_frame(&mut gw_client).await
            {
                if session_id == sid && model_state["reportedActive"].is_object() {
                    break model_state;
                }
            }
        }
    })
    .await
    .expect("statusline SessionModelState frame after adopted boot");
    assert_eq!(
        statusline_frame["reportedActive"]["modelId"],
        "claude-opus-4-6"
    );

    // 5. Graceful shutdown must finish immediately (not hang for 60s SIGKILL).
    tokio::time::timeout(
        Duration::from_secs(5),
        state.teardown_owned_transports_for_shutdown(),
    )
    .await
    .expect("teardown_owned_transports_for_shutdown timed out!");
    assert!(
        native_host.is_alive(),
        "adopted Claude mux host must stay alive across clean daemon detach"
    );
    native_host.kill().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_nexus_binary_boot_adopts_claude_pty_and_responds_to_whoami() {
    let dir = tempfile::Builder::new()
        .prefix("t1161-bin-")
        .tempdir()
        .unwrap();
    let home = dir.path().join("home");
    let nexus_home = dir.path().join("nexus");
    let tmp_dir = dir.path().join("tmp");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let sid = "s_adopted_bin_beacon";
    let aid = "a_adopted_bin_beacon";
    let native_sid = "native-bin-beacon";

    let native_host = spawn_claude_mux_host(&nexus_home, sid).await;
    let paths = {
        let daemon_store = DaemonStore::open(nexus_home.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon_store.compatibility_store());
        seed_adopted_claude_runtime(
            &store,
            &nexus_home,
            sid,
            aid,
            "bin-beacon",
            native_sid,
            false,
        )
        .await
    };

    let log_path = dir.path().join("daemon.log");
    let log_file = std::fs::File::create(&log_path).unwrap();
    let err_file = log_file.try_clone().unwrap();

    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let shared_tmp_dir = std::env::temp_dir();
    let mut daemon_child = Command::new(NEXUS_BIN)
        .args(["daemon", "run"])
        .env_clear()
        .env("PATH", &path_env)
        .env("HOME", &home)
        .env("NEXUS_HOME", &nexus_home)
        .env("TMPDIR", &shared_tmp_dir)
        .env("NEXUS_NO_AUTOSTART", "1")
        .env("NEXUS_NO_SETUP", "1")
        .env("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL", "1")
        .env("NEXUS_SKIP_AGENT_HOOK_INSTALL", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(err_file))
        .spawn()
        .expect("spawn isolated nexus daemon run");

    let run_cli = |args: &[&str]| {
        let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        let path_env = path_env.clone();
        let home = home.clone();
        let nexus_home = nexus_home.clone();
        let tmp_dir = shared_tmp_dir.clone();
        tokio::task::spawn_blocking(move || {
            Command::new(NEXUS_BIN)
                .args(&args)
                .env_clear()
                .env("PATH", &path_env)
                .env("HOME", &home)
                .env("NEXUS_HOME", &nexus_home)
                .env("TMPDIR", &tmp_dir)
                .env("NEXUS_NO_AUTOSTART", "1")
                .stdin(Stdio::null())
                .output()
                .expect("run isolated nexus cli")
        })
    };

    // Wait for `nexus --json whoami` AND `nexus daemon status` to succeed against the isolated
    // daemon that just booted and adopted the live Claude PTY runtime.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut whoami_ok = false;
    while Instant::now() < deadline {
        if let Ok(Some(status)) = daemon_child.try_wait() {
            let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("isolated nexus daemon exited prematurely ({status}):\n{logs}");
        }
        let whoami = run_cli(&["--json", "whoami"]).await.unwrap();
        let status = run_cli(&["daemon", "status"]).await.unwrap();
        let status_text = String::from_utf8_lossy(&status.stdout);
        if whoami.status.success()
            && status.status.success()
            && status_text.contains("daemon: running")
        {
            whoami_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if !whoami_ok {
        let _ = daemon_child.kill();
        let _ = daemon_child.wait();
        let _ = native_host.kill();
        let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
        panic!("isolated nexus binary wedged on adopted Claude PTY boot:\n{logs}");
    }

    // Verify the adopted Claude PTY runtime is live & present via IPC (`nexus --json agents list`).
    let agents_out = run_cli(&["--json", "agents", "list"]).await.unwrap();
    assert!(
        agents_out.status.success(),
        "isolated `agents list` failed: {}",
        String::from_utf8_lossy(&agents_out.stderr)
    );
    let agents_json: serde_json::Value =
        serde_json::from_slice(&agents_out.stdout).expect("parse agents list json");
    let adopted_row = agents_json["members"]
        .as_array()
        .and_then(|rows| rows.iter().find(|r| r["sessionId"] == sid))
        .unwrap_or_else(|| {
            let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("adopted Claude runtime {sid} missing from agents list: {agents_json}\nlogs:\n{logs}");
        });
    assert_eq!(adopted_row["presence"], "online");

    // Connect to the real `gateway-stream.sock` manifest written by the isolated daemon binary,
    // send `Hello`, trigger a live statusline update on the adopted Claude runtime, and assert
    // `SessionModelState` arrives over the real Unix socket!
    let gw_manifest_raw =
        std::fs::read_to_string(nexus_home.join("gateway-stream-endpoint.json")).unwrap();
    let gw_endpoint: GatewayStreamEndpoint = serde_json::from_str(&gw_manifest_raw).unwrap();
    let mut gw_client = UnixStream::connect(&gw_endpoint.path).await.unwrap();
    write_gateway_client_frame(
        &mut gw_client,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: gw_endpoint.token,
            subscriptions: vec![],
            hooks: None,
        },
    )
    .await
    .unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(2), read_gateway_frame(&mut gw_client))
        .await
        .expect("isolated binary gateway stream ready");
    assert!(matches!(ready, GatewayStreamFrame::Ready { .. }));

    std::fs::write(
        &paths.statusline_path,
        json!({
            "observedAt": 1_700_000_000_000_i64,
            "payload": {
                "session_id": native_sid,
                "model": {"id": "claude-opus-4-6", "display_name": "Opus 4.6"},
                "effort": {"level": "high"}
            }
        })
        .to_string(),
    )
    .unwrap();

    let model_state = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let GatewayStreamFrame::SessionModelState {
                session_id, state, ..
            } = read_gateway_frame(&mut gw_client).await
            {
                if session_id == sid && state["reportedActive"].is_object() {
                    break state;
                }
            }
        }
    })
    .await
    .expect("isolated binary must emit SessionModelState on gateway-stream.sock");
    assert_eq!(model_state["nativeSessionId"], native_sid);
    assert_eq!(model_state["reportedActive"]["modelId"], "claude-opus-4-6");

    // Clean shutdown via `nexus daemon stop` must finish well under 5s (never 60s hang).
    let stop_start = Instant::now();
    let stop_out = run_cli(&["daemon", "stop"]).await.unwrap();
    assert!(
        stop_out.status.success(),
        "isolated `nexus daemon stop` failed: {}",
        String::from_utf8_lossy(&stop_out.stderr)
    );
    let stop_deadline = Instant::now() + Duration::from_secs(6);
    let exited = loop {
        if let Ok(Some(status)) = daemon_child.try_wait() {
            break Some(status);
        }
        if Instant::now() >= stop_deadline {
            break None;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    if exited.is_none() {
        let _ = daemon_child.kill();
        let _ = daemon_child.wait();
        let _ = native_host.kill();
        panic!("isolated nexus daemon failed to exit cleanly on `daemon stop`");
    }
    assert!(
        stop_start.elapsed() < Duration::from_secs(6),
        "daemon stop took {:?}",
        stop_start.elapsed()
    );
    let _ = native_host.kill();
}
