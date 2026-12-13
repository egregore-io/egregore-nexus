//! T-1109: Agents keep their `nexus-bus` MCP tools across `nexus-daemon` restarts (and across
//! `nexus-mcp-hub` restarts on its fixed loopback port) without relaunching the agent.

#![cfg(unix)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus::cli::commands::mcp_hub::{BoundHubServer, McpHubRunArgs};
use nexus::cli::commands::mcp_proxy::run_mcp_proxy_io;
use nexus::daemon::mcp_hub_client::{issue_launch_token_with_required, HubTokenIssueParams};
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus::mcp_hub_service::{
    launchd_plist, systemd_unit, validate_service_bind, windows_registration, windows_runner,
    McpHubServiceSpec,
};
use nexus_common::Config;
use nexus_contracts::{HarnessId, SessionId};
use nexus_mcp_hub::DEFAULT_HUB_BIND;
use nexus_store::repos::{DaemonState, IdentitySessions, Messages, NewIdentitySession};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::sync::CancellationToken;

type HttpClient = Client<HttpConnector, Full<Bytes>>;

fn reserve_free_loopback_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback probe");
    listener.local_addr().unwrap().port()
}

async fn post_mcp(
    client: &HttpClient,
    url: &str,
    bearer: &str,
    session_id: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json, text/event-stream")
        .header(AUTHORIZATION, format!("Bearer {bearer}"))
        .header("MCP-Protocol-Version", "2025-03-26");
    if let Some(sid) = session_id {
        builder = builder.header("Mcp-Session-Id", sid);
    }
    let req = builder
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();
    let resp = client.request(req).await.expect("MCP HTTP POST failed");
    let status = resp.status();
    let returned_sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let raw = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = if raw.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&raw).unwrap_or_else(|err| {
            panic!(
                "invalid JSON from MCP hub (status {status}): {err}: {}",
                String::from_utf8_lossy(&raw)
            )
        })
    };
    (status, returned_sid, parsed)
}

async fn seed_headed_pty_agent(
    state: &AppState,
    session_id: &str,
    agent_id: &str,
    name: &str,
    client_key: &str,
) -> SessionId {
    let sid = SessionId(session_id.to_string());
    state
        .register_and_wake(
            &sid,
            agent_id,
            Some(name),
            "default",
            HarnessId::new("claude").unwrap(),
            None,
            client_key,
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    IdentitySessions::new(&state.store)
        .upsert(NewIdentitySession {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.to_string(),
            project: "default".into(),
            harness: "claude".into(),
            mode: "headed".into(),
            backend: Some("mux".into()),
            cwd: Some("/tmp".into()),
            native_resume_key: None,
            client_key: Some(client_key.to_string()),
        })
        .await
        .unwrap();
    sid
}

async fn start_test_daemon(
    id_db: &Path,
    nexus_home: &Path,
    boot_id: &str,
) -> (
    DaemonStore,
    AppState,
    tokio::task::JoinHandle<()>,
    daemon_ipc::DaemonIpcHandle,
) {
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let mut cfg = Config::default();
    cfg.revive_on_startup = false;
    let state = AppState::wire_pty(store, &cfg)
        .with_nexus_home(nexus_home.to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    DaemonState::new(&state.store)
        .set_boot_epoch(boot_id, nexus_common::now())
        .await
        .unwrap();
    let worker = command_worker::spawn(state.clone());
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.to_string(), nexus_home).unwrap();
    (daemon_store, state, worker, ipc)
}

async fn send_proxy_line(
    writer: &mut tokio::io::DuplexStream,
    reader: &mut BufReader<tokio::io::DuplexStream>,
    payload: Value,
) -> Value {
    let line = format!("{}\n", serde_json::to_string(&payload).unwrap());
    writer.write_all(line.as_bytes()).await.unwrap();
    writer.flush().await.unwrap();
    let mut resp_line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut resp_line))
        .await
        .expect("timed out reading mcp-proxy response")
        .unwrap();
    assert!(n > 0, "unexpected EOF from mcp-proxy");
    serde_json::from_str(&resp_line).unwrap_or_else(|err| {
        panic!("invalid JSON line from mcp-proxy: {err}: {resp_line:?}")
    })
}

#[test]
fn mcp_hub_service_unit_uses_fixed_port_and_outlives_daemon() {
    assert_eq!(DEFAULT_HUB_BIND, "127.0.0.1:4102");

    // Fixed loopback addresses pass validation; ephemeral port 0 and non-loopback fail closed.
    assert_eq!(
        validate_service_bind("127.0.0.1:4102").unwrap().to_string(),
        "127.0.0.1:4102"
    );
    assert_eq!(
        validate_service_bind("[::1]:4102").unwrap().to_string(),
        "[::1]:4102"
    );
    assert!(
        validate_service_bind("127.0.0.1:0").is_err(),
        "ephemeral port 0 must be rejected for installed MCP hub service"
    );
    assert!(
        validate_service_bind("[::1]:0").is_err(),
        "IPv6 ephemeral port 0 must be rejected for installed MCP hub service"
    );
    assert!(
        validate_service_bind("0.0.0.0:4102").is_err(),
        "non-loopback bind must be rejected"
    );
    assert!(
        validate_service_bind("192.168.1.1:4102").is_err(),
        "LAN bind must be rejected"
    );

    let spec = McpHubServiceSpec {
        executable: PathBuf::from("/opt/egregore/bin/nexus"),
        home: PathBuf::from("/home/alice/.nexus"),
        bind: validate_service_bind(DEFAULT_HUB_BIND).unwrap(),
        path: "/usr/local/bin:/usr/bin".into(),
        no_playwright: false,
        chrome_devtools: false,
    };
    spec.validate().unwrap();
    assert!(!spec.args().iter().any(|arg| arg == "--chrome-devtools"));
    let chrome_spec = McpHubServiceSpec {
        chrome_devtools: true,
        ..spec.clone()
    };
    assert!(chrome_spec
        .args()
        .iter()
        .any(|arg| arg == "--chrome-devtools"));

    let unit = systemd_unit(&spec);
    assert!(unit.contains("After=nexus-daemon.service"));
    assert!(unit.contains("Restart=on-failure"));
    assert!(unit.contains("UMask=0077"));
    assert!(unit.contains("\"--bind\" \"127.0.0.1:4102\""));
    assert!(
        !unit.contains("PartOf="),
        "nexus-mcp-hub.service must NOT declare PartOf= so it outlives daemon restarts:\n{unit}"
    );
    assert!(
        !unit.contains("BindsTo="),
        "nexus-mcp-hub.service must NOT declare BindsTo=:\n{unit}"
    );
    assert!(
        !unit.contains("Requires="),
        "nexus-mcp-hub.service must NOT declare Requires=:\n{unit}"
    );

    let plist = launchd_plist(&spec);
    assert!(plist.contains("<string>io.egregore.nexus.mcp-hub</string>"));
    assert!(plist.contains("<string>127.0.0.1:4102</string>"));
    assert!(plist.contains("<key>Umask</key><integer>63</integer>"));

    let ps_runner = windows_runner(&spec);
    assert!(ps_runner.contains("'127.0.0.1:4102'"));
    let ps_reg = windows_registration(&spec);
    assert!(ps_reg.contains("EgregoreNexusMcpHub"));

    let bad_spec = McpHubServiceSpec {
        home: PathBuf::from("/tmp/bad\nhome"),
        ..spec
    };
    assert!(bad_spec.validate().is_err());
}

/// Core T-1109 end-to-end proof:
/// Restart `nexus-daemon` on a test home while an agent (`alice`) is connected to `nexus-mcp-hub`
/// (both via direct Streamable HTTP with an active `Mcp-Session-Id` AND via `nexus mcp-proxy`).
/// Without restarting the hub or relaunching `alice`, her `nexus_bus` MCP calls (`members` + `dm`)
/// keep working on the exact same URL, token, and session against the restarted daemon.
#[tokio::test]
async fn agent_mcp_bus_calls_survive_daemon_restart_without_relaunch() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let id_db = root.path().join("identity.db");

    // 1. Start Daemon #1 on the test home.
    let (daemon_store1, state1, worker1, ipc1) =
        start_test_daemon(&id_db, &nexus_home, "boot-t1109-1").await;
    let boot1_token = ipc1.endpoint().token.clone();

    // 2. Start independent MCP Hub on a fixed non-zero loopback port targeting the test home.
    let hub_port = reserve_free_loopback_port();
    let fixed_bind = format!("127.0.0.1:{hub_port}");
    let hub_args = McpHubRunArgs {
        bind: fixed_bind.clone(),
        node: Some("test-node".into()),
        nexus_home: Some(nexus_home.clone()),
        state_dir: Some(nexus_home.join("mcp-hub")),
        allow_stub_broker: false,
        no_playwright: true,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };
    let bound_hub = BoundHubServer::prepare(&hub_args)
        .await
        .expect("prepare MCP hub on fixed loopback port");
    assert_eq!(bound_hub.local_addr.to_string(), fixed_bind);
    let hub_shutdown = CancellationToken::new();
    let hub_shutdown_sig = hub_shutdown.clone();
    let hub_task = tokio::spawn(async move {
        bound_hub
            .serve_until(async move { hub_shutdown_sig.cancelled().await })
            .await
    });

    // 3. Register two adoptable headed PTY agents and issue alice's real MCP Hub launch token.
    let alice_sid = seed_headed_pty_agent(&state1, "s_alice", "a_alice", "alice", "ck_alice").await;
    let _peer_sid = seed_headed_pty_agent(&state1, "s_bravo", "a_bravo", "bravo", "ck_bravo").await;

    let alice_cfg = issue_launch_token_with_required(
        &nexus_home,
        &HubTokenIssueParams {
            agent_id: "a_alice".into(),
            session_id: alice_sid.0.clone(),
            incarnation_id: "inc_alice_1".into(),
            name: "alice".into(),
            project: "default".into(),
            role: Some("worker".into()),
            harness: Some("claude".into()),
            client_key: Some("ck_alice".into()),
        },
        true,
    )
    .await
    .unwrap()
    .expect("hub launch config must be issued");
    let expected_url = format!("http://127.0.0.1:{hub_port}/mcp");
    assert_eq!(alice_cfg.hub_url, expected_url);

    // 4A. Connect direct Streamable HTTP MCP client as alice and verify bus calls BEFORE restart.
    let http: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    let (status, mcp_sid, init_body) = post_mcp(
        &http,
        &alice_cfg.hub_url,
        &alice_cfg.token,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-agent-direct", "version": "1.0" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "init failed: {init_body}");
    let mcp_sid = mcp_sid.expect("hub must return Mcp-Session-Id");
    let (status, _, _) = post_mcp(
        &http,
        &alice_cfg.hub_url,
        &alice_cfg.token,
        Some(&mcp_sid),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, _, members_before) = post_mcp(
        &http,
        &alice_cfg.hub_url,
        &alice_cfg.token,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "nexus_bus__members", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "members before restart: {members_before}");
    assert_ne!(members_before["result"]["isError"], json!(true));
    let text_before = members_before["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(text_before.contains("alice") && text_before.contains("bravo"));

    // 4B. Also connect a live `nexus mcp-proxy` stdio bridge as alice BEFORE daemon restart.
    let (mut client_to_proxy, proxy_stdin) = tokio::io::duplex(64 * 1024);
    let (proxy_stdout, client_from_proxy) = tokio::io::duplex(64 * 1024);
    let mut proxy_reader = BufReader::new(client_from_proxy);
    let proxy_shutdown = CancellationToken::new();
    let proxy_url = alice_cfg.hub_url.clone();
    let proxy_token = alice_cfg.token.clone();
    let proxy_shutdown_task = proxy_shutdown.clone();
    let proxy_task = tokio::spawn(async move {
        run_mcp_proxy_io(
            proxy_url,
            proxy_token,
            BufReader::new(proxy_stdin),
            proxy_stdout,
            proxy_shutdown_task,
        )
        .await
    });
    let proxy_init = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-agent-proxy", "version": "1.0" }
            }
        }),
    )
    .await;
    assert!(proxy_init.get("result").is_some(), "proxy init: {proxy_init}");
    client_to_proxy
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await
        .unwrap();
    client_to_proxy.flush().await.unwrap();

    let proxy_members_before = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": { "name": "nexus_bus__members", "arguments": {} }
        }),
    )
    .await;
    assert_ne!(
        proxy_members_before["result"]["isError"],
        json!(true),
        "proxy members before restart: {proxy_members_before}"
    );

    // 5. RESTART `nexus-daemon` on the SAME test home while MCP Hub and alice stay untouched!
    command_worker::begin_shutdown(&state1).await;
    let _ = worker1.await;
    state1.teardown_owned_transports_for_shutdown().await;
    ipc1.shutdown().await;
    drop(state1);
    drop(daemon_store1);

    // Hub stayed alive on the exact same fixed port across daemon shutdown.
    let hub_doc: Value = serde_json::from_slice(
        &std::fs::read(nexus_home.join("mcp-hub").join("hub.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(hub_doc["bindAddr"], fixed_bind);
    assert_eq!(hub_doc["mcpUrl"], expected_url);

    // Boot Daemon #2 on the SAME test home + identity.db (new IPC socket & new boot token).
    let (daemon_store2, state2, worker2, ipc2) =
        start_test_daemon(&id_db, &nexus_home, "boot-t1109-2").await;
    assert_ne!(
        ipc2.endpoint().token,
        boot1_token,
        "restarted daemon must publish a fresh IPC boot token"
    );

    // 6A. WITHOUT relaunching alice or re-initializing MCP: direct Streamable HTTP calls work!
    let (status, _, members_after) = post_mcp(
        &http,
        &alice_cfg.hub_url,
        &alice_cfg.token,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "nexus_bus__members", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "members after restart: {members_after}");
    assert_ne!(members_after["result"]["isError"], json!(true));
    let text_after = members_after["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        text_after.contains("alice") && text_after.contains("bravo"),
        "expected restored roster after daemon restart, got: {text_after}"
    );

    let (status, _, dm_after) = post_mcp(
        &http,
        &alice_cfg.hub_url,
        &alice_cfg.token,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "nexus_bus__dm",
                "arguments": {
                    "to": "bravo",
                    "message": "direct mcp dm after daemon restart"
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "dm after restart: {dm_after}");
    assert!(
        dm_after.get("error").is_none(),
        "dm after daemon restart returned RPC error: {dm_after}"
    );
    assert_ne!(
        dm_after["result"]["isError"],
        json!(true),
        "dm after daemon restart must succeed: {dm_after}"
    );
    let dm_text = dm_after["result"]["content"][0]["text"].as_str().unwrap();
    let dm_payload: Value = serde_json::from_str(dm_text).unwrap();
    let dm_id = dm_payload["messageId"]
        .as_str()
        .expect("dm response must include messageId");
    let stored = Messages::new(&state2.store)
        .get("default", &nexus_contracts::MessageId(dm_id.to_string()))
        .await
        .unwrap()
        .expect("DM sent via MCP after daemon restart must persist in Daemon #2");
    assert_eq!(stored.from, "alice");
    assert_eq!(stored.body, "direct mcp dm after daemon restart");

    // 6B. Already-running `nexus mcp-proxy` stdio bridge ALSO works without relaunch!
    let proxy_dm_after = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "nexus_bus__dm",
                "arguments": {
                    "to": "bravo",
                    "message": "proxy mcp dm after daemon restart"
                }
            }
        }),
    )
    .await;
    assert!(
        proxy_dm_after.get("error").is_none(),
        "proxy dm after daemon restart returned RPC error: {proxy_dm_after}"
    );
    assert_ne!(
        proxy_dm_after["result"]["isError"],
        json!(true),
        "proxy dm after daemon restart must succeed: {proxy_dm_after}"
    );
    let proxy_dm_text = proxy_dm_after["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let proxy_dm_payload: Value = serde_json::from_str(proxy_dm_text).unwrap();
    let proxy_dm_id = proxy_dm_payload["messageId"].as_str().unwrap();
    let stored_proxy = Messages::new(&state2.store)
        .get("default", &nexus_contracts::MessageId(proxy_dm_id.to_string()))
        .await
        .unwrap()
        .expect("proxy DM sent after daemon restart must persist in Daemon #2");
    assert_eq!(stored_proxy.from, "alice");
    assert_eq!(stored_proxy.body, "proxy mcp dm after daemon restart");

    // Clean shutdown.
    proxy_shutdown.cancel();
    drop(client_to_proxy);
    let _ = proxy_task.await;
    hub_shutdown.cancel();
    let _ = hub_task.await;
    command_worker::begin_shutdown(&state2).await;
    let _ = worker2.await;
    state2.teardown_owned_transports_for_shutdown().await;
    ipc2.shutdown().await;
    drop(state2);
    drop(daemon_store2);
}

/// Secondary T-1109 proof:
/// Even if `nexus-mcp-hub` itself restarts (e.g., upgrade/crash), binding the SAME fixed loopback
/// port and reloading persisted `tokens.json` lets an already-running `nexus mcp-proxy` reconnect
/// transparently on the same URL with the same token without relaunching the agent.
#[tokio::test]
async fn mcp_hub_restart_on_same_fixed_port_preserves_tokens_and_proxy_recovers() {
    let root = tempfile::tempdir().unwrap();
    let nexus_home = root.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let id_db = root.path().join("identity.db");

    let (daemon_store, state, worker, ipc) =
        start_test_daemon(&id_db, &nexus_home, "boot-t1109-hub-restart").await;
    let alice_sid = seed_headed_pty_agent(&state, "s_alice2", "a_alice2", "alice", "ck_alice2").await;
    let _peer_sid = seed_headed_pty_agent(&state, "s_bravo2", "a_bravo2", "bravo", "ck_bravo2").await;

    let hub_port = reserve_free_loopback_port();
    let fixed_bind = format!("127.0.0.1:{hub_port}");
    let make_hub_args = || McpHubRunArgs {
        bind: fixed_bind.clone(),
        node: Some("test-node".into()),
        nexus_home: Some(nexus_home.clone()),
        state_dir: Some(nexus_home.join("mcp-hub")),
        allow_stub_broker: false,
        no_playwright: true,
        chrome_devtools: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
    };

    // Start Hub #1 on fixed port.
    let bound1 = BoundHubServer::prepare(&make_hub_args()).await.unwrap();
    let hub1_shutdown = CancellationToken::new();
    let hub1_sig = hub1_shutdown.clone();
    let hub1_task = tokio::spawn(async move {
        bound1
            .serve_until(async move { hub1_sig.cancelled().await })
            .await
    });

    let alice_cfg = issue_launch_token_with_required(
        &nexus_home,
        &HubTokenIssueParams {
            agent_id: "a_alice2".into(),
            session_id: alice_sid.0.clone(),
            incarnation_id: "inc_alice2_1".into(),
            name: "alice".into(),
            project: "default".into(),
            role: Some("worker".into()),
            harness: Some("claude".into()),
            client_key: Some("ck_alice2".into()),
        },
        true,
    )
    .await
    .unwrap()
    .unwrap();

    // Connect live `nexus mcp-proxy` to Hub #1.
    let (mut client_to_proxy, proxy_stdin) = tokio::io::duplex(64 * 1024);
    let (proxy_stdout, client_from_proxy) = tokio::io::duplex(64 * 1024);
    let mut proxy_reader = BufReader::new(client_from_proxy);
    let proxy_shutdown = CancellationToken::new();
    let proxy_shutdown_task = proxy_shutdown.clone();
    let proxy_url = alice_cfg.hub_url.clone();
    let proxy_token = alice_cfg.token.clone();
    let proxy_task = tokio::spawn(async move {
        run_mcp_proxy_io(
            proxy_url,
            proxy_token,
            BufReader::new(proxy_stdin),
            proxy_stdout,
            proxy_shutdown_task,
        )
        .await
    });

    let init = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-proxy-hub-restart", "version": "1.0" }
            }
        }),
    )
    .await;
    assert!(init.get("result").is_some());
    client_to_proxy
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await
        .unwrap();
    client_to_proxy.flush().await.unwrap();

    let before = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "nexus_bus__members", "arguments": {} }
        }),
    )
    .await;
    assert_ne!(before["result"]["isError"], json!(true));

    // Stop Hub #1 cleanly and start Hub #2 on the EXACT SAME fixed port.
    hub1_shutdown.cancel();
    hub1_task.await.unwrap().unwrap();

    let bound2 = BoundHubServer::prepare(&make_hub_args()).await.unwrap();
    assert_eq!(bound2.local_addr.to_string(), fixed_bind);
    let hub2_shutdown = CancellationToken::new();
    let hub2_sig = hub2_shutdown.clone();
    let hub2_task = tokio::spawn(async move {
        bound2
            .serve_until(async move { hub2_sig.cancelled().await })
            .await
    });

    // Without relaunching proxy or re-issuing token, proxy transparently recovers on 404 and succeeds!
    let after = send_proxy_line(
        &mut client_to_proxy,
        &mut proxy_reader,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "nexus_bus__dm",
                "arguments": {
                    "to": "bravo",
                    "message": "survived hub restart on fixed port"
                }
            }
        }),
    )
    .await;
    assert!(
        after.get("error").is_none(),
        "proxy dm after hub restart returned RPC error: {after}"
    );
    assert_ne!(
        after["result"]["isError"],
        json!(true),
        "proxy must recover transparently after hub restart on same fixed port: {after}"
    );
    let dm_text = after["result"]["content"][0]["text"].as_str().unwrap();
    let dm_payload: Value = serde_json::from_str(dm_text).unwrap();
    let dm_id = dm_payload["messageId"].as_str().unwrap();
    let stored = Messages::new(&state.store)
        .get("default", &nexus_contracts::MessageId(dm_id.to_string()))
        .await
        .unwrap()
        .expect("DM after hub restart on same fixed port must persist");
    assert_eq!(stored.body, "survived hub restart on fixed port");

    proxy_shutdown.cancel();
    drop(client_to_proxy);
    let _ = proxy_task.await;
    hub2_shutdown.cancel();
    let _ = hub2_task.await;
    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
    state.teardown_owned_transports_for_shutdown().await;
    ipc.shutdown().await;
    drop(state);
    drop(daemon_store);
}
