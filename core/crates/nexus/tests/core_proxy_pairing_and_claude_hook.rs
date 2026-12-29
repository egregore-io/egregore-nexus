//! Real Core-to-proxy pairing, explicit proxy_not_installed / proxy_unavailable refusals,
//! Core packageRoot-overlap rejection, and live headed Claude outgoing model-text hook e2e.
//! Runs entirely in an isolated temporary NEXUS_HOME (never touches ~/.nexus or port 4100).

#![cfg(unix)]

use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::proxy_control::claude_route::{prepare_claude_proxy_route, restore_proxy_route};
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{new_proxy_opaque_id, sha256_hex, Config};
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{CommandIntents, DaemonState, NewCommandIntent};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn free_loopback_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn operator() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("transport".into()),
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

async fn make_isolated_state(home: &Path) -> AppState {
    let store = Arc::new(Store::open(":memory:").await.expect("open store"));
    store.migrate().await.expect("migrate");
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1010_e2e", 1)
        .await
        .expect("set boot epoch");
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(home.to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();
    state
}

async fn query_status(state: &AppState) -> Value {
    let resp = daemon_ipc::handle_request(
        state,
        "t1010-e2e-boot",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "t1010-e2e-boot".into(),
            request_id: format!("status-{}", new_proxy_opaque_id()),
            caller: Some(operator()),
            call: DaemonIpcCall::Query {
                method: "plugin.status".into(),
                params: json!({ "pluginId": "egregore.proxy" }),
            },
        },
    )
    .await;
    assert!(
        resp.error.is_none(),
        "plugin.status error: {:?}",
        resp.error
    );
    resp.result.expect("plugin.status result")
}

async fn run_register_command(
    state: &AppState,
    request: Value,
) -> nexus_store::repos::CommandIntentRow {
    let id = format!("cmd_reg_{}", new_proxy_opaque_id());
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: id.clone(),
            kind: "plugin.register".into(),
            project: "default".into(),
            caller_name: "transport".into(),
            caller_session_id: Some("local-operator".into()),
            caller_runtime_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: Some(id.clone()),
            request_json: request.to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .expect("insert pending plugin.register");
    assert!(command_worker::process_next(state).await.unwrap());
    CommandIntents::new(&state.store)
        .get(&id)
        .await
        .unwrap()
        .unwrap()
}

fn proxy_repo_path() -> PathBuf {
    if let Ok(path) = std::env::var("NEXUS_PROXY_REPO_DIR") {
        return PathBuf::from(path);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../../nexus-proxy")
}

fn create_private_temp_dir(prefix: &str) -> PathBuf {
    let base = std::env::temp_dir();
    let dir = base.join(format!("{prefix}-{}", new_proxy_opaque_id()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).expect("chmod 0700");
    std::fs::canonicalize(&dir).expect("canonicalize temp dir")
}

fn generate_self_signed_tls(dir: &Path) -> (PathBuf, PathBuf) {
    let key_path = dir.join("upstream.key.pem");
    let cert_path = dir.join("upstream.cert.pem");
    let status = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            key_path.to_str().unwrap(),
            "-out",
            cert_path.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run openssl");
    assert!(status.success(), "openssl cert generation failed");
    (key_path, cert_path)
}

async fn http1_post_json(
    port: u16,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect model listener");
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write HTTP request");
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .expect("read HTTP response");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .expect("HTTP response separator");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, resp_body.to_string())
}

#[tokio::test]
async fn core_rejects_package_root_overlapping_plugin_tree_before_key_provisioning() {
    let root = create_private_temp_dir("t1010-overlap");
    let home = root.join("home");
    let plugin_root = home.join("plugins/egregore.proxy");
    std::fs::create_dir_all(plugin_root.join("bin")).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(home.join("plugins"), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&plugin_root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(
        plugin_root.join("bin"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();

    std::fs::write(
        plugin_root.join("package.json"),
        r#"{"name":"@egregore/nexus-proxy","version":"0.0.0-dev.1","bin":{"nexus-proxy":"bin/nexus-proxy.mjs"}}"#,
    )
    .unwrap();
    std::fs::set_permissions(
        plugin_root.join("package.json"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    std::fs::write(
        plugin_root.join("bin/nexus-proxy.mjs"),
        "#!/usr/bin/env node\n",
    )
    .unwrap();
    std::fs::set_permissions(
        plugin_root.join("bin/nexus-proxy.mjs"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();

    let manifest_path = root.join("external.manifest.json");
    let manifest_bytes = serde_json::to_vec(&json!({
        "pluginInterface": 1,
        "id": "egregore.proxy",
        "package": "@egregore/nexus-proxy",
        "version": "0.0.0-dev.1",
        "capabilities": ["model.proxy", "health"],
        "protocols": ["anthropic.messages"],
        "controlEndpoint": { "transport": "http", "host": "127.0.0.1", "port": free_loopback_port() },
        "modelListener": { "scheme": "http", "host": "127.0.0.1", "port": free_loopback_port() }
    }))
    .unwrap();
    std::fs::write(&manifest_path, &manifest_bytes).unwrap();
    std::fs::set_permissions(&manifest_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    let state = make_isolated_state(&home).await;
    let row = run_register_command(
        &state,
        json!({
            "schemaVersion": 1,
            "kind": "plugin.register",
            "manifestPath": manifest_path.to_string_lossy(),
            "packageRoot": plugin_root.to_string_lossy(),
            "manifestSha256": sha256_hex(&manifest_bytes),
            "grant": ["model.proxy", "health"],
            "expectedRegistryRevision": 0,
        }),
    )
    .await;
    assert_eq!(
        row.status, "error",
        "Core must refuse overlapping packageRoot: {row:?}"
    );
    assert!(
        !plugin_root.join("grants").exists(),
        "Core must not create grants/ or provision control.key on overlap refusal"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn isolated_core_to_proxy_pairing_refusals_and_live_claude_outgoing_text_hook() {
    let proxy_repo = proxy_repo_path();
    assert!(
        proxy_repo.join("bin/nexus-proxy.mjs").is_file(),
        "nexus-proxy repo not found at {}",
        proxy_repo.display()
    );

    let root = create_private_temp_dir("t1010-e2e");
    let home = root.join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let state = make_isolated_state(&home).await;

    // 1. Before registration: explicit proxy_not_installed refusal (no silent direct fallback).
    let absent_status = query_status(&state).await;
    assert_eq!(absent_status["state"], "absent");
    assert_eq!(absent_status["error"]["code"], "proxy_not_installed");

    let absent_route_err = prepare_claude_proxy_route(&state, "a_c1", "s_c1", "r_c1")
        .await
        .err()
        .expect("must refuse before install");
    assert!(
        absent_route_err.message.starts_with("proxy_not_installed:"),
        "expected proxy_not_installed refusal, got: {}",
        absent_route_err.message
    );

    // 2. Start a local TLS fake Anthropic upstream to capture forwarded requests.
    let (tls_key, tls_cert) = generate_self_signed_tls(&root);
    let capture_path = root.join("upstream-captured.json");
    let upstream_script = r#"
const fs = require("node:fs");
const https = require("node:https");
const [keyPath, certPath, capturePath] = process.argv.slice(1);
const server = https.createServer({
  key: fs.readFileSync(keyPath),
  cert: fs.readFileSync(certPath),
}, (req, res) => {
  const chunks = [];
  req.on("data", c => chunks.push(c));
  req.on("end", () => {
    const body = Buffer.concat(chunks).toString("utf8");
    fs.writeFileSync(capturePath, JSON.stringify({
      url: req.url,
      headers: req.headers,
      body: JSON.parse(body),
    }));
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.end("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
  });
});
server.listen(0, "127.0.0.1", () => {
  process.stdout.write(JSON.stringify({ port: server.address().port }) + "\n");
});
process.on("SIGTERM", () => server.close(() => process.exit(0)));
"#;
    let mut upstream_child = tokio::process::Command::new("node")
        .args([
            "-e",
            upstream_script,
            tls_key.to_str().unwrap(),
            tls_cert.to_str().unwrap(),
            capture_path.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn fake TLS Anthropic upstream");
    let mut upstream_stdout = BufReader::new(upstream_child.stdout.take().unwrap()).lines();
    let upstream_ready_line =
        tokio::time::timeout(Duration::from_secs(5), upstream_stdout.next_line())
            .await
            .expect("upstream ready timeout")
            .expect("read upstream line")
            .expect("upstream printed port");
    let upstream_port = serde_json::from_str::<Value>(&upstream_ready_line).unwrap()["port"]
        .as_u64()
        .unwrap() as u16;

    // 3. Stage an isolated disjoint package copy of nexus-proxy (0700/0600 owner-private).
    let pkg_dir = root.join("pkg");
    std::fs::create_dir_all(pkg_dir.join("bin")).unwrap();
    std::fs::create_dir_all(pkg_dir.join("src")).unwrap();
    std::fs::create_dir_all(pkg_dir.join("schemas/v1")).unwrap();
    for d in [
        &pkg_dir,
        &pkg_dir.join("bin"),
        &pkg_dir.join("src"),
        &pkg_dir.join("schemas"),
        &pkg_dir.join("schemas/v1"),
    ] {
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let copy_file = |rel: &str, mode: u32| {
        let dst = pkg_dir.join(rel);
        std::fs::copy(proxy_repo.join(rel), &dst).expect(rel);
        std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    copy_file("package.json", 0o600);
    copy_file("bin/nexus-proxy.mjs", 0o700);
    for entry in std::fs::read_dir(proxy_repo.join("src")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name.ends_with(".mjs") {
            copy_file(&format!("src/{name}"), 0o600);
        }
    }
    for entry in std::fs::read_dir(proxy_repo.join("schemas/v1")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name.ends_with(".json") {
            copy_file(&format!("schemas/v1/{name}"), 0o600);
        }
    }

    // 4. Perform real Core registration via command_worker::process_next.
    let control_port = free_loopback_port();
    let model_port = free_loopback_port();
    let plugin_root = home.join("plugins/egregore.proxy");
    std::fs::create_dir_all(&plugin_root).unwrap();
    std::fs::set_permissions(home.join("plugins"), std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&plugin_root, std::fs::Permissions::from_mode(0o700)).unwrap();

    let config_path = plugin_root.join("proxy.json");
    let manifest_path = plugin_root.join("proxy.json.manifest.json");
    let state_dir = plugin_root.join("proxy.json.state");

    let manifest_bytes = serde_json::to_vec(&json!({
        "pluginInterface": 1,
        "id": "egregore.proxy",
        "package": "@egregore/nexus-proxy",
        "version": "0.0.0-dev.1",
        "capabilities": ["model.proxy", "health"],
        "protocols": ["anthropic.messages"],
        "controlEndpoint": { "transport": "http", "host": "127.0.0.1", "port": control_port },
        "modelListener": { "scheme": "http", "host": "127.0.0.1", "port": model_port }
    }))
    .unwrap();
    std::fs::write(&manifest_path, &manifest_bytes).unwrap();
    std::fs::set_permissions(&manifest_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let manifest_sha = sha256_hex(&manifest_bytes);

    let reg_row = run_register_command(
        &state,
        json!({
            "schemaVersion": 1,
            "kind": "plugin.register",
            "manifestPath": manifest_path.to_string_lossy(),
            "packageRoot": pkg_dir.to_string_lossy(),
            "manifestSha256": manifest_sha,
            "grant": ["model.proxy", "health"],
            "expectedRegistryRevision": 0,
        }),
    )
    .await;
    assert_eq!(
        reg_row.status, "done",
        "Core registration failed: {reg_row:?}"
    );
    let reg_receipt: Value = serde_json::from_str(reg_row.result_json.as_deref().unwrap()).unwrap();
    let grant_id = reg_receipt["grantId"].as_str().unwrap().to_string();

    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let control_key_path = plugin_root
        .join("grants")
        .join(&grant_id)
        .join("control.key");
    let proxy_config = json!({
        "pluginInterface": 1,
        "grantId": grant_id,
        "manifestDigest": manifest_sha,
        "manifestPath": manifest_path.to_string_lossy(),
        "controlKeyPath": control_key_path.to_string_lossy(),
        "stateDirectory": state_dir.to_string_lossy(),
        "upstreams": {
            "anthropic.messages": {
                "origin": format!("https://127.0.0.1:{upstream_port}"),
                "basePath": ""
            }
        }
    });
    std::fs::write(&config_path, serde_json::to_vec(&proxy_config).unwrap()).unwrap();
    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    // 5. While proxy is registered but NOT running: explicit proxy_unavailable refusal.
    let unavail_status = query_status(&state).await;
    assert_eq!(unavail_status["state"], "unavailable");
    assert_eq!(unavail_status["error"]["code"], "proxy_unavailable");

    let unavail_err = prepare_claude_proxy_route(&state, "a_c1", "s_c1", "r_c1")
        .await
        .err()
        .expect("must refuse while proxy is stopped");
    assert!(
        unavail_err.message.starts_with("proxy_unavailable:"),
        "expected proxy_unavailable refusal, got: {}",
        unavail_err.message
    );

    // 6. Start the REAL standalone nexus-proxy process with our live Claude outgoing text hook!
    let mut proxy_child = tokio::process::Command::new("node")
        .args([
            pkg_dir.join("bin/nexus-proxy.mjs").to_str().unwrap(),
            "--config",
            config_path.to_str().unwrap(),
            "--claude-outgoing-text-prefix",
            "[nexus-hook] ",
        ])
        .env("NODE_EXTRA_CA_CERTS", tls_cert.to_str().unwrap())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn standalone nexus-proxy");
    let mut proxy_stdout = BufReader::new(proxy_child.stdout.take().unwrap()).lines();
    let ready_line = tokio::time::timeout(Duration::from_secs(5), proxy_stdout.next_line())
        .await
        .expect("proxy ready timeout")
        .expect("read proxy ready line")
        .expect("proxy printed ready JSON");
    let ready_json: Value = serde_json::from_str(&ready_line).expect("parse ready JSON");
    assert_eq!(ready_json["status"], "ready");
    let live_instance_id = ready_json["instanceId"].as_str().unwrap().to_string();

    // 7. Core plugin.status authenticates HMAC v1 health and reports Ready!
    let ready_status = query_status(&state).await;
    assert_eq!(
        ready_status["state"], "ready",
        "expected ready: {ready_status}"
    );
    assert_eq!(ready_status["health"]["instanceId"], live_instance_id);
    assert_eq!(
        ready_status["health"]["protocols"],
        json!(["anthropic.messages"])
    );

    // 8. Prepare live headed Claude proxy route (launch + renew + witness acker) and send
    //    a real Claude /v1/messages request through ANTHROPIC_BASE_URL!
    let route = prepare_claude_proxy_route(
        &state,
        "a_headed_claude",
        "s_headed_claude",
        "r_headed_claude",
    )
    .await
    .expect("prepare headed Claude proxy route");
    assert!(
        route
            .base_url
            .starts_with(&format!("http://127.0.0.1:{model_port}/a/"))
            && route.base_url.ends_with("/claude"),
        "unexpected ANTHROPIC_BASE_URL: {}",
        route.base_url
    );
    let url_path = route
        .base_url
        .strip_prefix(&format!("http://127.0.0.1:{model_port}"))
        .unwrap();
    let messages_path = format!("{url_path}/v1/messages");

    let claude_req_body = serde_json::to_string(&json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 256,
        "system": "be brief",
        "tools": [{"name": "bash", "input_schema": {"type": "object"}}],
        "messages": [
            {"role": "user", "content": "hello from headed claude"}
        ]
    }))
    .unwrap();
    let (http_status, resp_body) = http1_post_json(
        model_port,
        &messages_path,
        &[
            ("x-api-key", "sk-ant-native-live"),
            ("anthropic-version", "2023-06-01"),
        ],
        &claude_req_body,
    )
    .await;
    assert_eq!(http_status, 200, "unexpected proxy response: {resp_body}");
    assert!(
        resp_body.contains("message_stop"),
        "SSE response must stream untouched: {resp_body}"
    );

    // Verify upstream received the outgoing model-text hook mutation + preserved native auth/tools!
    let captured: Value =
        serde_json::from_str(&std::fs::read_to_string(&capture_path).expect("captured file"))
            .expect("parse captured JSON");
    assert_eq!(captured["url"], "/v1/messages");
    assert_eq!(captured["headers"]["x-api-key"], "sk-ant-native-live");
    assert_eq!(captured["headers"]["anthropic-version"], "2023-06-01");
    assert_eq!(captured["body"]["system"], "be brief");
    assert_eq!(captured["body"]["tools"][0]["name"], "bash");
    assert_eq!(
        captured["body"]["messages"][0]["content"],
        "[nexus-hook] hello from headed claude"
    );

    // 9. Attach route to a real PtySupervisor and verify kill_and_wait detaches + retires it
    //    on the live proxy (stopping renewals and refusing subsequent requests 503).
    let supervisor = nexus::daemon::pty_supervisor::PtySupervisor::new();
    let sid = nexus_contracts::SessionId("s_headed_claude".into());
    supervisor.attach_claude_proxy_route(sid.clone(), route);
    assert!(supervisor.claude_proxy_base_url(&sid).is_some());
    let _ = supervisor.kill_and_wait(&sid).await;
    assert!(
        supervisor.claude_proxy_base_url(&sid).is_none(),
        "PtySupervisor::kill_and_wait must detach the Claude proxy route"
    );
    let (retired_status, retired_body) =
        http1_post_json(model_port, &messages_path, &[], &claude_req_body).await;
    assert_eq!(
        retired_status, 503,
        "killed supervisor route must refuse subsequent requests: {retired_body}"
    );

    // 10. Also verify synchronous PtySupervisor::kill detaches and retires a second live route.
    let route2 = prepare_claude_proxy_route(
        &state,
        "a_headed_claude_2",
        "s_headed_claude_2",
        "r_headed_claude_2",
    )
    .await
    .expect("prepare second headed Claude proxy route");
    let url_path2 = route2
        .base_url
        .strip_prefix(&format!("http://127.0.0.1:{model_port}"))
        .unwrap()
        .to_string();
    let sid2 = nexus_contracts::SessionId("s_headed_claude_2".into());
    supervisor.attach_claude_proxy_route(sid2.clone(), route2);
    assert!(supervisor.claude_proxy_base_url(&sid2).is_some());
    let _ = supervisor.kill(&sid2);
    assert!(
        supervisor.claude_proxy_base_url(&sid2).is_none(),
        "PtySupervisor::kill must synchronously detach the Claude proxy route"
    );
    // Give the background retire task a moment to complete against the local loopback proxy.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let (retired_status2, retired_body2) = http1_post_json(
        model_port,
        &format!("{url_path2}/v1/messages"),
        &[],
        &claude_req_body,
    )
    .await;
    assert_eq!(
        retired_status2, 503,
        "sync-killed supervisor route must refuse subsequent requests: {retired_body2}"
    );

    // 11. Graceful daemon restart preserving a surviving mux child (T-1010 r3):
    //     prepare a route under core_epoch=1, serve a real Claude request (acking the first
    //     witness), simulate graceful shutdown (drop without retire), bump core_epoch=2, restore
    //     the lease via Control v1 rebind, and prove the inherited ANTHROPIC_BASE_URL still serves
    //     requests until explicit retire (after which restore fails closed).
    let route3 = prepare_claude_proxy_route(
        &state,
        "a_headed_claude_3",
        "s_headed_claude_3",
        "r_headed_claude_3",
    )
    .await
    .expect("prepare third headed Claude proxy route for warm-restart adoption");
    let url_path3 = route3
        .base_url
        .strip_prefix(&format!("http://127.0.0.1:{model_port}"))
        .unwrap()
        .to_string();
    let messages_path3 = format!("{url_path3}/v1/messages");
    let (pre_restart_status, pre_restart_body) = http1_post_json(
        model_port,
        &messages_path3,
        &[
            ("x-api-key", "sk-ant-native-live"),
            ("anthropic-version", "2023-06-01"),
        ],
        &claude_req_body,
    )
    .await;
    assert_eq!(
        pre_restart_status, 200,
        "pre-restart request must succeed: {pre_restart_body}"
    );
    // Give the background witness_ack a moment to persist firstRequestWitnessId before shutdown.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Graceful daemon shutdown with surviving mux child: drop route without retiring.
    drop(route3);

    // Warm daemon restart bumps core_epoch from 1 -> 2.
    DaemonState::new(&state.store)
        .set_boot_epoch("boot_t1010_e2e_warm_restart", 2)
        .await
        .expect("bump boot epoch for warm restart");

    let restored_route = restore_proxy_route(
        &state,
        "a_headed_claude_3",
        "s_headed_claude_3",
        "r_headed_claude_3",
    )
    .await
    .expect("restore_proxy_route must rebind surviving Claude route across warm restart");
    assert_eq!(
        restored_route.base_url,
        format!("http://127.0.0.1:{model_port}{url_path3}")
    );

    // Adopted child's inherited ANTHROPIC_BASE_URL continues working under the restored lease.
    let (post_restart_status, post_restart_body) = http1_post_json(
        model_port,
        &messages_path3,
        &[
            ("x-api-key", "sk-ant-native-live"),
            ("anthropic-version", "2023-06-01"),
        ],
        &claude_req_body,
    )
    .await;
    assert_eq!(
        post_restart_status, 200,
        "post-restart adopted route must serve requests: {post_restart_body}"
    );

    // Explicit retire cleans up the restored route (using bumped ownershipRevision=2) and its
    // persisted record; subsequent requests fail 503 and re-adoption fails closed.
    restored_route
        .retire()
        .await
        .expect("retire restored route cleanly");
    let (retired_status3, retired_body3) =
        http1_post_json(model_port, &messages_path3, &[], &claude_req_body).await;
    assert_eq!(
        retired_status3, 503,
        "retired restored route must refuse subsequent requests: {retired_body3}"
    );
    let err = restore_proxy_route(
        &state,
        "a_headed_claude_3",
        "s_headed_claude_3",
        "r_headed_claude_3",
    )
    .await
    .err()
    .expect("restore_proxy_route must fail closed once route record is retired/missing");
    assert!(
        err.message.contains("proxy_unavailable"),
        "expected proxy_unavailable on missing/retired route record, got: {}",
        err.message
    );

    let _ = proxy_child.kill().await;
    let _ = upstream_child.kill().await;
    let _ = std::fs::remove_dir_all(&root);
}
