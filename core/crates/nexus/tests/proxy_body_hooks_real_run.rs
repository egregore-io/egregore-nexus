//! Real-process end-to-end verification of opt-in `proxy.request` body hooks across
//! a real `nexus daemon run` process, a real `nexus-proxy` binary, a real stand-in HTTPS
//! model server, real body-mutating and auth plugins, and real process kills (`SIGKILL`
//! of `nexus-proxy` followed by `SIGKILL` + restart of `nexus`).
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use nexus::cli::plugin_registry::{
    add_plugin, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginTier, PluginTransportMode,
    ACCOUNTS_PROVIDER_CAPABILITY, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::daemon_ipc::{
    read_daemon_ipc_endpoint, read_response_frame, write_request_frame,
};
use nexus::daemon::proxy_control::{
    sign_control, ControlDirection, ControlKey, UnsignedControlProof, CONTROL_PROOF_HEADER,
};
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, PluginInterfaceVersion,
    ProxyControlOperation, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::ConversationSteps;
use nexus_store::Store;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn pid(&self) -> u32 {
        self.0.as_ref().expect("child running").id()
    }

    fn kill_now(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn require_paired_proxy_binary() -> PathBuf {
    if let Ok(explicit) = std::env::var("NEXUS_REAL_PROXY_BIN") {
        let trimmed = explicit.trim();
        assert!(
            !trimmed.is_empty(),
            "NEXUS_REAL_PROXY_BIN is set but empty; pass a built nexus-proxy binary path"
        );
        let p = PathBuf::from(trimmed);
        assert!(
            p.is_file(),
            "NEXUS_REAL_PROXY_BIN does not point to an existing file: {}",
            p.display()
        );
        return p;
    }
    if let Ok(manifest_raw) = std::env::var("NEXUS_REAL_PROXY_MANIFEST") {
        let trimmed = manifest_raw.trim();
        assert!(
            !trimmed.is_empty(),
            "NEXUS_REAL_PROXY_MANIFEST is set but empty; pass the paired nexus-proxy Cargo.toml path"
        );
        let manifest_path = PathBuf::from(trimmed);
        assert!(
            manifest_path.is_file(),
            "NEXUS_REAL_PROXY_MANIFEST does not point to an existing Cargo.toml: {}",
            manifest_path.display()
        );
        // Build with `--release` (opt-level=z, lto=fat, strip=true) so the native binary
        // fits under `MAX_PROXY_INSTALLATION_FILE_BYTES` (5 MiB) just as in production.
        let status = Command::new("cargo")
            .args(["build", "--release", "--manifest-path"])
            .arg(&manifest_path)
            .args(["--bin", "nexus-proxy"])
            .status()
            .expect("run cargo build --release for paired nexus-proxy");
        assert!(
            status.success(),
            "cargo build --release nexus-proxy failed for {}",
            manifest_path.display()
        );
        if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
            let in_target = PathBuf::from(&target_dir).join("release/nexus-proxy");
            if in_target.is_file() {
                return in_target;
            }
        }
        let repo_root = manifest_path
            .parent()
            .expect("manifest path must have parent directory");
        let built = repo_root.join("target/release/nexus-proxy");
        assert!(
            built.is_file(),
            "paired nexus-proxy release binary missing after build: {}",
            built.display()
        );
        return built;
    }
    panic!(
        "real-run integration test requires an explicit paired nexus-proxy binary via \
         NEXUS_REAL_PROXY_BIN or NEXUS_REAL_PROXY_MANIFEST"
    );
}

fn generate_tls_certs(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let ca = dir.join("ca.pem");
    let ca_key = dir.join("ca.key");
    let leaf = dir.join("leaf.pem");
    let leaf_key = dir.join("leaf.key");
    let csr = dir.join("leaf.csr");
    let ext = dir.join("leaf.ext");
    let run = |args: &[&str]| {
        let status = Command::new("/usr/bin/openssl")
            .args(args)
            .current_dir(dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("openssl runs");
        assert!(status.success(), "openssl failed for {args:?}");
    };
    run(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca.to_str().unwrap(),
        "-days",
        "1",
        "-sha256",
        "-subj",
        "/CN=Disposable Real Run CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);
    run(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        leaf_key.to_str().unwrap(),
        "-out",
        csr.to_str().unwrap(),
        "-subj",
        "/CN=127.0.0.1",
        "-sha256",
    ]);
    fs::write(
        &ext,
        b"subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();
    run(&[
        "x509",
        "-req",
        "-in",
        csr.to_str().unwrap(),
        "-CA",
        ca.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        leaf.to_str().unwrap(),
        "-days",
        "1",
        "-sha256",
        "-extfile",
        ext.to_str().unwrap(),
    ]);
    (ca, leaf, leaf_key)
}

fn start_standin_model_server(
    dir: &Path,
    port: u16,
    cert: &Path,
    key: &Path,
    log_path: &Path,
) -> ChildGuard {
    let script = dir.join("standin_model.py");
    fs::write(
        &script,
        r#"#!/usr/bin/env python3
import base64, http.server, json, ssl, sys

port = int(sys.argv[1])
cert_path = sys.argv[2]
key_path = sys.argv[3]
log_path = sys.argv[4]

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, fmt, *args):
        pass
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        rec = {
            "path": self.path,
            "headers": [[k, v] for k, v in self.headers.items()],
            "bodyBase64": base64.b64encode(body).decode("ascii"),
        }
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
            fh.flush()
        resp = b'{"ok":true,"model":"stand-in"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(resp)

server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
server.socket = ctx.wrap_socket(server.socket, server_side=True)
server.serve_forever()
"#,
    )
    .unwrap();
    let child = Command::new("python3")
        .arg(&script)
        .arg(port.to_string())
        .arg(cert)
        .arg(key)
        .arg(log_path)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn stand-in model server");
    ChildGuard::new(child)
}

async fn install_plugin(
    staging: &Path,
    nexus_home: &Path,
    nexus_bin: &Path,
    plugin_id: &str,
    capabilities: Vec<String>,
    provides: Vec<PluginExtensionPointBinding>,
    script: &str,
) {
    let pkg = staging.join(format!("pkg-{plugin_id}"));
    let binary = format!("bin/{plugin_id}");
    let bin_path = pkg.join(&binary);
    fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
    fs::write(&bin_path, script).unwrap();
    fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert(binary.clone(), digest);
    let manifest = PluginManifest {
        schema_version: 2,
        id: plugin_id.to_string(),
        package: format!("test-{plugin_id}"),
        version: "0.1.0".to_string(),
        display_name: Some(plugin_id.to_string()),
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: Vec::new(),
        binary,
        state_dir: Some(plugin_id.to_string()),
        requires: PluginRequires::default(),
        dependencies: Vec::new(),
        storage: None,
        provides,
        hooks: Vec::new(),
        lifecycle_states: Vec::new(),
        lifecycle: PluginLifecycleHooks::default(),
        capabilities,
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    add_plugin(nexus_home, pkg.to_str().unwrap(), None, true, true, nexus_bin)
        .await
        .expect("install plugin");
}

fn spawn_real_nexus(home: &Path, ca_path: &Path) -> ChildGuard {
    let child = Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["daemon", "run"])
        .env_clear()
        .env("HOME", home)
        .env("NEXUS_HOME", home)
        .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
        .env("NEXUS_NO_AUTOSTART", "1")
        .env("NEXUS_NO_SETUP", "1")
        .env("NODE_EXTRA_CA_CERTS", ca_path)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .current_dir(home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn real nexus daemon");
    ChildGuard::new(child)
}

async fn daemon_ipc_query(home: &Path, method: &str, params: Value) -> Value {
    let endpoint = read_daemon_ipc_endpoint(home).expect("daemon ipc endpoint");
    let mut stream = UnixStream::connect(&endpoint.path)
        .await
        .expect("connect daemon ipc");
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: endpoint.token,
        caller: Some(DaemonIpcCaller {
            name: Some("operator".into()),
            project: "default".into(),
            session_id: Some("local-operator".into()),
            agent_id: None,
            runtime_id: Some("local-operator".into()),
            client_key: None,
            kind: Kind::Human,
            locality: Locality::Local,
            access: Some("local-operator".into()),
            principal_id: Some("local:operator".into()),
            tier: Tier::Admin,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    write_request_frame(&mut stream, &req).await.unwrap();
    let resp = read_response_frame(&mut stream).await.unwrap();
    assert!(resp.error.is_none(), "daemon ipc {method} failed: {:?}", resp.error);
    resp.result.expect("ipc result")
}

async fn wait_daemon_and_generic_proxy_ready(home: &Path) -> (u16, u16, PathBuf, PathBuf, PathBuf) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(ep) = read_daemon_ipc_endpoint(home) {
                if UnixStream::connect(&ep.path).await.is_ok() {
                    let mode = daemon_ipc_query(home, "proxy.mode.get", json!({})).await;
                    if mode["slots"]["generic"]["proxyOn"] == json!(true) {
                        let managed_path =
                            home.join("runtime/proxy-generic-supervisor/managed.json");
                        if managed_path.is_file() {
                            let cfg_path =
                                home.join("runtime/proxy-generic-supervisor/supervisor-config.json");
                            let cfg: Value =
                                serde_json::from_slice(&fs::read(&cfg_path).unwrap()).unwrap();
                            let manifest_path =
                                PathBuf::from(cfg["manifestPath"].as_str().unwrap());
                            let manifest: Value =
                                serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
                            let control_port =
                                manifest["controlEndpoint"]["port"].as_u64().unwrap() as u16;
                            let model_port =
                                manifest["modelListener"]["port"].as_u64().unwrap() as u16;
                            let key_path = PathBuf::from(cfg["controlKeyPath"].as_str().unwrap());
                            return (control_port, model_port, cfg_path, manifest_path, key_path);
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("real nexus daemon and generic nexus-proxy did not become ready in time")
}

#[allow(clippy::too_many_arguments)]
async fn proxy_control_call(
    control_port: u16,
    key: &ControlKey,
    grant_id: &str,
    manifest_digest: &str,
    instance_id: Option<&str>,
    core_epoch: u64,
    op: ProxyControlOperation,
    payload: Value,
    nonce_num: u64,
) -> Value {
    let body = payload.to_string().into_bytes();
    let now = now_ms();
    let unsigned = UnsignedControlProof {
        plugin_interface: PluginInterfaceVersion::V1,
        direction: ControlDirection::CoreToPlugin,
        grant_id: grant_id.to_string(),
        manifest_digest: manifest_digest.to_string(),
        request_id: format!("{nonce_num:032x}"),
        issued_at_ms: now,
        expires_at_ms: now + 30_000,
        nonce: format!("{:032x}", nonce_num + 9_000_000),
        instance_id: instance_id.map(str::to_owned),
        core_epoch,
        operation: op,
        status: None,
        request_digest: None,
    };
    let signed = sign_control(
        unsigned,
        "POST",
        &format!("/nexus/v1/{}", op.as_str()),
        &body,
        key,
    )
    .unwrap();
    let mut conn = TcpStream::connect(("127.0.0.1", control_port))
        .await
        .unwrap();
    let req = format!(
        "POST /nexus/v1/{} HTTP/1.1\r\nHost: 127.0.0.1:{control_port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{CONTROL_PROOF_HEADER}: {}\r\nConnection: close\r\n\r\n",
        op.as_str(),
        body.len(),
        signed.header,
    );
    conn.write_all(req.as_bytes()).await.unwrap();
    conn.write_all(&body).await.unwrap();
    let mut reply = Vec::new();
    conn.read_to_end(&mut reply).await.unwrap();
    let text = String::from_utf8(reply).unwrap();
    let (head, body_str) = text.split_once("\r\n\r\n").expect("http reply");
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "proxy control {} failed: {head}\n{body_str}",
        op.as_str()
    );
    serde_json::from_str(body_str).unwrap()
}

async fn send_agent_post(model_port: u16, route_token: &str, path: &str, body: &[u8]) -> String {
    let mut conn = TcpStream::connect(("127.0.0.1", model_port)).await.unwrap();
    let req = format!(
        "POST /a/{route_token}/v1{path} HTTP/1.1\r\nHost: 127.0.0.1:{model_port}\r\nAuthorization: Bearer client-stale-login\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    conn.write_all(req.as_bytes()).await.unwrap();
    conn.write_all(body).await.unwrap();
    let mut out = Vec::new();
    conn.read_to_end(&mut out).await.unwrap();
    String::from_utf8_lossy(&out).into_owned()
}

async fn open_and_prime_route(
    control_port: u16,
    model_port: u16,
    key: &ControlKey,
    grant_id: &str,
    manifest_digest: &str,
    core_epoch: u64,
    upstream_port: u16,
    binding_id: &str,
    route_token: &str,
    nonce: &mut u64,
) {
    let health = proxy_control_call(
        control_port,
        key,
        grant_id,
        manifest_digest,
        None,
        core_epoch,
        ProxyControlOperation::Health,
        json!({}),
        *nonce,
    )
    .await;
    *nonce += 1;
    let instance_id = health["instanceId"].as_str().unwrap().to_owned();
    let _ = proxy_control_call(
        control_port,
        key,
        grant_id,
        manifest_digest,
        Some(&instance_id),
        core_epoch,
        ProxyControlOperation::Launch,
        json!({
            "binding": {
                "bindingId": binding_id,
                "agentId": "a_s_real_agent",
                "sessionId": "s_real_agent",
                "runtimeId": "rt_real_agent",
                "incarnation": 1,
                "launchGeneration": 1,
                "harness": "demo"
            },
            "routeToken": route_token,
            "routeSuffix": "v1",
            "upstream": {
                "origin": format!("https://127.0.0.1:{upstream_port}"),
                "basePath": ""
            },
            "ownershipRevision": 1,
            "leaseExpiresAtMs": now_ms() + 60_000,
            "nativeInstanceDigest": null
        }),
        *nonce,
    )
    .await;
    *nonce += 1;
    let _ = proxy_control_call(
        control_port,
        key,
        grant_id,
        manifest_digest,
        Some(&instance_id),
        core_epoch,
        ProxyControlOperation::Renew,
        json!({
            "bindingId": binding_id,
            "ownershipRevision": 1,
            "nativeInstanceDigest": "d4".repeat(32),
            "leaseExpiresAtMs": now_ms() + 60_000
        }),
        *nonce,
    )
    .await;
    *nonce += 1;

    let tok = route_token.to_string();
    let prime = tokio::spawn(async move {
        let resp = send_agent_post(model_port, &tok, "/warmup", b"{\"warmup\":true}").await;
        assert!(resp.starts_with("HTTP/1.1 200"), "warmup failed: {resp}");
    });
    let next = proxy_control_call(
        control_port,
        key,
        grant_id,
        manifest_digest,
        Some(&instance_id),
        core_epoch,
        ProxyControlOperation::WitnessNext,
        json!({"bindingId": binding_id, "afterWitnessId": null, "waitMs": 5_000}),
        *nonce,
    )
    .await;
    *nonce += 1;
    let witness_id = next["witness"]["witnessId"].as_str().unwrap().to_owned();
    let _ = proxy_control_call(
        control_port,
        key,
        grant_id,
        manifest_digest,
        Some(&instance_id),
        core_epoch,
        ProxyControlOperation::WitnessAck,
        json!({"bindingId": binding_id, "witnessId": witness_id, "ownershipRevision": 1}),
        *nonce,
    )
    .await;
    *nonce += 1;
    prime.await.unwrap();
}

fn find_proxy_pid_for_home(home: &Path) -> Option<u32> {
    let needle = home.join("runtime/proxy-generic-supervisor/supervisor-config.json");
    let needle_str = needle.to_string_lossy();
    for entry in fs::read_dir("/proc").ok()?.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(cmdline) = fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        let text = String::from_utf8_lossy(&cmdline);
        if text.contains("nexus-proxy") && text.contains(needle_str.as_ref()) {
            return Some(pid);
        }
    }
    None
}

#[tokio::test]
#[ignore = "requires explicit paired nexus-proxy via NEXUS_REAL_PROXY_BIN or NEXUS_REAL_PROXY_MANIFEST"]
async fn real_nexus_and_real_proxy_body_hooks_survive_proxy_and_nexus_kills() {
    let proxy_bin = require_paired_proxy_binary();
    // Use `/tmp` directly so Unix socket paths stay well under Linux SUN_LEN (108 bytes)
    // even when TMPDIR points to a long build workspace path.
    let tmp = tempfile::Builder::new()
        .prefix("nx-real-")
        .tempdir_in("/tmp")
        .unwrap();
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let home = tmp.path().join("h");
    fs::create_dir_all(&home).unwrap();
    fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();

    // Package the real nexus-proxy binary into the isolated home's generic proxy slot.
    let generic_pkg = home.join("plugins/egregore.proxy.generic/package");
    fs::create_dir_all(generic_pkg.join("bin")).unwrap();
    fs::write(
        generic_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy-generic",
            "version": "0.3.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy" }
        }))
        .unwrap(),
    )
    .unwrap();
    let dst_proxy = generic_pkg.join("bin/nexus-proxy");
    fs::copy(&proxy_bin, &dst_proxy).unwrap();
    fs::set_permissions(&dst_proxy, fs::Permissions::from_mode(0o700)).unwrap();

    let staging = tmp.path().join("staging");
    fs::create_dir_all(&staging).unwrap();
    let nexus_bin = PathBuf::from(env!("CARGO_BIN_EXE_nexus"));

    // Install real opting body-mutator plugin (order 10) + auth plugin (order 1, runs LAST).
    install_plugin(
        &staging,
        &home,
        &nexus_bin,
        "body-editor",
        vec![],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "edit".into(),
            transport: PluginTransportMode::Worker,
            order: 10,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: true,
            max_body_bytes: Some(1024 * 1024),
        }],
        r#"#!/usr/bin/env python3
import base64, json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    path = params.get("path", "")
    if path.endswith("/warmup"):
        res = {"allow": True}
    else:
        body = base64.b64decode(params.get("bodyBase64", ""))
        mutated = body.replace(b"secret-input", b"rewritten-by-real-hook")
        res = {
            "allow": True,
            "reason": "rewrote body",
            "replaceBodyBase64": base64.b64encode(mutated).decode("ascii"),
        }
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    install_plugin(
        &staging,
        &home,
        &nexus_bin,
        "auth-injector",
        vec![ACCOUNTS_PROVIDER_CAPABILITY.to_string()],
        vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::ProxyRequest,
            rpc: "inject".into(),
            transport: PluginTransportMode::Worker,
            order: 1,
            timeout_ms: 5_000,
            fail_mode: PluginFailMode::Closed,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        }],
        r#"#!/usr/bin/env python3
import json, sys
for raw in sys.stdin:
    req = json.loads(raw)
    params = req.get("params") or {}
    if "bodyBase64" in params:
        res = {"allow": False, "reason": "body leaked to auth plugin"}
    else:
        res = {"allow": True, "headersSet": {"authorization": "Bearer real-injected-login"}}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": res}) + "\n")
    sys.stdout.flush()
"#,
    )
    .await;

    // Stand-in HTTPS model server that writes every received request byte-for-byte to disk.
    let (ca_path, leaf_cert, leaf_key) = generate_tls_certs(tmp.path());
    let model_upstream_port = free_port();
    let model_log = tmp.path().join("standin-model.jsonl");
    let _model_srv = start_standin_model_server(
        tmp.path(),
        model_upstream_port,
        &leaf_cert,
        &leaf_key,
        &model_log,
    );
    tokio::time::sleep(Duration::from_millis(300)).await;

    // 1. Start the REAL Nexus daemon in its isolated home; it spawns the REAL nexus-proxy.
    let mut nexus_proc = spawn_real_nexus(&home, &ca_path);
    let (control_port, model_port, cfg_path, manifest_path, key_path) =
        wait_daemon_and_generic_proxy_ready(&home).await;
    // Hot-enable both plugins while the real daemon and real proxy are already running.
    daemon_ipc_query(
        &home,
        "plugin.enable",
        json!({ "pluginId": "body-editor", "yes": true }),
    )
    .await;
    daemon_ipc_query(
        &home,
        "plugin.enable",
        json!({ "pluginId": "auth-injector", "yes": true }),
    )
    .await;
    let cfg: Value = serde_json::from_slice(&fs::read(&cfg_path).unwrap()).unwrap();
    let grant_id = cfg["grantId"].as_str().unwrap().to_owned();
    let manifest_digest = cfg["manifestDigest"].as_str().unwrap().to_owned();
    let key = ControlKey::from_bytes(&fs::read(&key_path).unwrap()).unwrap();
    let _ = manifest_path;

    let store = Store::open(home.join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let core_epoch = nexus_store::repos::DaemonState::new(&store)
        .current_core_epoch()
        .await
        .unwrap();
    let mut nonce = 1u64;

    let binding_first = "10".repeat(16);
    let token_first = "aa".repeat(32);
    open_and_prime_route(
        control_port,
        model_port,
        &key,
        &grant_id,
        &manifest_digest,
        core_epoch,
        model_upstream_port,
        &binding_first,
        &token_first,
        &mut nonce,
    )
    .await;

    // Stand-in agent sends first real request; hook rewrites body and auth injects login.
    let original_body = br#"{"msg":"secret-input","turn":"first"}"#;
    let expected_body = br#"{"msg":"rewritten-by-real-hook","turn":"first"}"#;
    let resp = send_agent_post(model_port, &token_first, "/messages", original_body).await;
    assert!(resp.starts_with("HTTP/1.1 200"), "first request failed: {resp}");

    // Verify stand-in model received mutated bytes byte-for-byte + injected login header.
    let model_lines: Vec<Value> = fs::read_to_string(&model_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let first_model_rec = model_lines
        .iter()
        .rev()
        .find(|r| r["path"].as_str().unwrap_or("").ends_with("/messages"))
        .expect("stand-in model recorded /messages");
    let model_got_body = base64::engine::general_purpose::STANDARD
        .decode(first_model_rec["bodyBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(model_got_body, expected_body);
    let model_auth = first_model_rec["headers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p[0].as_str().unwrap_or("").eq_ignore_ascii_case("authorization"))
        .map(|p| p[1].as_str().unwrap_or(""))
        .unwrap_or("");
    assert_eq!(model_auth, "Bearer real-injected-login");

    // Verify real Nexus raw stream received post-hook body (byte-for-byte match with model),
    // zero logins, audit hookChanges + beforeBodyBase64, and durable stepNumber.
    let raw_reply = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let res = daemon_ipc_query(
                &home,
                "proxy.raw_stream.read",
                json!({ "after": 0, "limit": 100 }),
            )
            .await;
            let records = res["records"].as_array().cloned().unwrap_or_default();
            if records
                .iter()
                .any(|r| r["kind"] == "start" && r["path"].as_str().unwrap_or("").ends_with("/messages"))
                && records.iter().any(|r| r["kind"] == "end")
            {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("raw stream never delivered /messages exchange");
    let start_rec = raw_reply
        .iter()
        .find(|r| r["kind"] == "start" && r["path"].as_str().unwrap_or("").ends_with("/messages"))
        .unwrap();
    let ex_first = start_rec["exchangeId"].as_str().unwrap();
    let step_first = start_rec["step"]["stepNumber"]
        .as_u64()
        .expect("stepNumber stamped");
    assert!(step_first >= 1_000_000_000);
    assert_eq!(start_rec["hookChanges"][0]["pluginId"], json!("body-editor"));
    assert_eq!(start_rec["hookChanges"][0]["bodyChanged"], json!(true));
    let audited_before = base64::engine::general_purpose::STANDARD
        .decode(start_rec["beforeBodyBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(audited_before, original_body);
    let raw_all_text = serde_json::to_string(&raw_reply).unwrap();
    assert!(!raw_all_text.contains("real-injected-login"));
    assert!(!raw_all_text.contains("client-stale-login"));

    let mut streamed_body = Vec::new();
    for rec in raw_reply
        .iter()
        .filter(|r| r["kind"] == "request_piece" && r["exchangeId"] == ex_first)
    {
        streamed_body.extend(
            base64::engine::general_purpose::STANDARD
                .decode(rec["data"].as_str().unwrap())
                .unwrap(),
        );
    }
    assert_eq!(
        streamed_body, model_got_body,
        "recorded request bytes must match stand-in model byte for byte"
    );

    // 1b. Send a >256 KiB payload and verify real nexus-proxy omits beforeBodyBase64 and emits
    // bounded omission metadata (beforeBodyOmitted, beforeBodyBytes, beforeBodySha256) preserved
    // end-to-end by Nexus RawStreamHub.
    let large_pad = "x".repeat(300 * 1024);
    let large_original = format!(r#"{{"msg":"secret-input","pad":"{large_pad}"}}"#).into_bytes();
    let large_expected =
        format!(r#"{{"msg":"rewritten-by-real-hook","pad":"{large_pad}"}}"#).into_bytes();
    let large_original_sha = hex::encode(Sha256::digest(&large_original));
    let large_resp = send_agent_post(model_port, &token_first, "/messages-large", &large_original).await;
    assert!(
        large_resp.starts_with("HTTP/1.1 200"),
        "large request failed: {large_resp}"
    );
    let model_lines_after_large: Vec<Value> = fs::read_to_string(&model_log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let large_model_rec = model_lines_after_large
        .iter()
        .rev()
        .find(|r| r["path"].as_str().unwrap_or("").ends_with("/messages-large"))
        .expect("stand-in model recorded /messages-large");
    let large_model_body = base64::engine::general_purpose::STANDARD
        .decode(large_model_rec["bodyBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(large_model_body, large_expected);
    let raw_reply_large = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let res = daemon_ipc_query(
                &home,
                "proxy.raw_stream.read",
                json!({ "after": 0, "limit": 200 }),
            )
            .await;
            let records = res["records"].as_array().cloned().unwrap_or_default();
            if records
                .iter()
                .any(|r| r["kind"] == "start" && r["path"].as_str().unwrap_or("").ends_with("/messages-large"))
            {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("raw stream never delivered /messages-large exchange");
    let large_start = raw_reply_large
        .iter()
        .find(|r| r["kind"] == "start" && r["path"].as_str().unwrap_or("").ends_with("/messages-large"))
        .unwrap();
    assert!(
        large_start.get("beforeBodyBase64").is_none(),
        "real proxy + daemon must omit beforeBodyBase64 for >256 KiB pre-hook bodies"
    );
    assert_eq!(large_start["beforeBodyOmitted"], json!(true));
    assert_eq!(large_start["beforeBodyBytes"], json!(large_original.len()));
    assert_eq!(large_start["beforeBodySha256"], json!(large_original_sha));

    // 2. Kill the REAL nexus-proxy with SIGKILL and verify real Nexus restarts it cleanly.
    let old_proxy_pid = find_proxy_pid_for_home(&home).expect("find running nexus-proxy pid");
    unsafe {
        libc::kill(old_proxy_pid as i32, libc::SIGKILL);
    }
    let new_proxy_pid = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pid) = find_proxy_pid_for_home(&home) {
                if pid != old_proxy_pid {
                    let mode = daemon_ipc_query(&home, "proxy.mode.get", json!({})).await;
                    if mode["slots"]["generic"]["proxyOn"] == json!(true) {
                        return pid;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("nexus supervisor did not restart killed nexus-proxy");
    assert_ne!(new_proxy_pid, old_proxy_pid);

    let binding_second = "20".repeat(16);
    let token_second = "bb".repeat(32);
    open_and_prime_route(
        control_port,
        model_port,
        &key,
        &grant_id,
        &manifest_digest,
        core_epoch,
        model_upstream_port,
        &binding_second,
        &token_second,
        &mut nonce,
    )
    .await;
    let resp_after_proxy_kill = send_agent_post(
        model_port,
        &token_second,
        "/messages",
        br#"{"msg":"secret-input","turn":"after-proxy-kill"}"#,
    )
    .await;
    assert!(
        resp_after_proxy_kill.starts_with("HTTP/1.1 200"),
        "post-proxy-kill request failed: {resp_after_proxy_kill}"
    );

    // 3. Kill the REAL Nexus daemon with SIGKILL and restart it in the same home.
    let old_nexus_pid = nexus_proc.pid();
    nexus_proc.kill_now();
    // Ensure old proxy child from previous daemon is cleaned up if still exiting.
    if let Some(pid) = find_proxy_pid_for_home(&home) {
        unsafe {
            libc::kill(pid as i32, libc::SIGKILL);
        }
    }
    let mut nexus_restarted = spawn_real_nexus(&home, &ca_path);
    assert_ne!(nexus_restarted.pid(), old_nexus_pid);
    let (ctrl_port_after, model_port_after, cfg_after, _, key_after_path) =
        wait_daemon_and_generic_proxy_ready(&home).await;
    let cfg_after_val: Value = serde_json::from_slice(&fs::read(&cfg_after).unwrap()).unwrap();
    let key_after = ControlKey::from_bytes(&fs::read(&key_after_path).unwrap()).unwrap();
    let epoch_after = nexus_store::repos::DaemonState::new(&store)
        .current_core_epoch()
        .await
        .unwrap();

    let binding_third = "30".repeat(16);
    let token_third = "cc".repeat(32);
    open_and_prime_route(
        ctrl_port_after,
        model_port_after,
        &key_after,
        cfg_after_val["grantId"].as_str().unwrap(),
        cfg_after_val["manifestDigest"].as_str().unwrap(),
        epoch_after,
        model_upstream_port,
        &binding_third,
        &token_third,
        &mut nonce,
    )
    .await;
    let resp_after_nexus_kill = send_agent_post(
        model_port_after,
        &token_third,
        "/messages",
        br#"{"msg":"secret-input","turn":"after-nexus-kill"}"#,
    )
    .await;
    assert!(
        resp_after_nexus_kill.starts_with("HTTP/1.1 200"),
        "post-nexus-kill request failed: {resp_after_nexus_kill}"
    );

    // Durable step numbers in nexus.db must advance monotonically across both kills.
    let steps = ConversationSteps::new(&store)
        .list_steps("s_real_agent", None, 0, 20)
        .await
        .unwrap();
    assert!(
        steps.len() >= 6,
        "expected warmup + /messages steps across 3 boots, got {}",
        steps.len()
    );
    for pair in steps.windows(2) {
        assert!(
            pair[1].step_number > pair[0].step_number,
            "step numbers must stay strictly monotonic across kills: {:?}",
            steps.iter().map(|s| s.step_number).collect::<Vec<_>>()
        );
    }

    nexus_restarted.kill_now();
}
