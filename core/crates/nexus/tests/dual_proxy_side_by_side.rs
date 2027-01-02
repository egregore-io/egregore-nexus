//! End-to-end verification of side-by-side legacy and generic proxy packages:
//! - Both packages provisioned simultaneously on distinct grants and loopback ports.
//! - One agent on the legacy proxy (default) and one agent on the generic proxy at the same time,
//!   each sending model requests through its chosen proxy with its own bound account login.
//! - Switching an agent from legacy to generic and back to legacy takes effect on its next start.
//! - Raw stream flows from the generic proxy enriched with caller identity; legacy proxy is never
//!   polled for `/nexus/v1/stream` and a 404 stops any stream consumer cleanly.
//! - Active-turn interruption on proxy death stops every active turn routed through the dead
//!   proxy slot (both legacy and generic) without interrupting turns on the sibling proxy.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use nexus::daemon::account_launch::{
    resolve_agent_proxy_slot_enabled, resolve_launch_account_with_proxy_context,
    resolve_launch_proxy_decision_for_agent_slot, ProxyLaunchContext,
};
use nexus::daemon::proxy_control::claude_route::prepare_claude_proxy_route;
use nexus::daemon::proxy_control::client::system_clock_ms;
use nexus::daemon::proxy_control::hmac_signing::decode_control_header;
use nexus::daemon::proxy_control::lifecycle::{
    handle_exchange_stop_rpc, handle_mode_get_rpc, handle_mode_set_rpc,
    stop_active_proxy_routed_turns_for, ProxyExchangeStopRequest, ProxyMode, ProxyModeGetRequest,
    ProxyModeSetRequest, ProxySlot,
};
use nexus::daemon::proxy_control::raw_stream::{
    spawn_proxy_stream_consumer, RawStreamRecord, RouteBindingMeta, STREAM_INSTANCE_HEADER,
};
use nexus::daemon::proxy_control::supervisor::{
    advance_recovery_or_interrupt_on_degraded, discover_proxy_package_dir_for,
    ensure_managed_proxy_provisioned_for, spawn_proxy_supervisor, ProvisionedProxy,
};
use nexus::daemon::proxy_control::{
    sign_control, ControlDirection, ControlKey, UnsignedControlProof, CONTROL_PROOF_HEADER,
};
use nexus::daemon::AppState;
use nexus_common::{new_proxy_opaque_id, Config};
use nexus_contracts::ports::PortResult;
use nexus_contracts::{
    AgentTurnExecutionPort, Caller, Locality, NexusBatch, PluginInterfaceVersion,
    ProxyControlOperation, RemoveRequest, RemoveResponse, SessionId, SpawnRequest, SpawnResponse,
    SteerCapability, Tier,
};
use nexus_store::repos::proxy_state::ProxyState;
use nexus_store::repos::{Agents, DaemonState, NewAgent};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch};

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "Operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: None,
    }
}

#[derive(Clone)]
struct RouteBindingEntry {
    binding_id: String,
    agent_id: String,
    account_ref: Option<String>,
}

struct LiveMockProxy {
    control_task: tokio::task::JoinHandle<()>,
    model_task: tokio::task::JoinHandle<()>,
    stream_hits: Arc<AtomicUsize>,
}

impl LiveMockProxy {
    fn abort(self) {
        self.control_task.abort();
        self.model_task.abort();
    }
}

async fn start_mock_proxy(
    slot: ProxySlot,
    provisioned: &ProvisionedProxy,
    core_epoch: u64,
    upstream_port: u16,
    login_prefix: &'static str,
) -> LiveMockProxy {
    let cfg: Value =
        serde_json::from_slice(&std::fs::read(&provisioned.proxy_config_path).unwrap()).unwrap();
    let grant_id = cfg["grantId"].as_str().unwrap().to_string();
    let manifest_digest = cfg["manifestDigest"].as_str().unwrap().to_string();
    let key_bytes = std::fs::read(cfg["controlKeyPath"].as_str().unwrap()).unwrap();
    let control_key = ControlKey::from_bytes(&key_bytes).unwrap();
    let instance_id = new_proxy_opaque_id();
    let routes: Arc<Mutex<HashMap<String, RouteBindingEntry>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let stream_hits = Arc::new(AtomicUsize::new(0));
    let (stream_tx, _) = broadcast::channel::<String>(64);
    let stream_seq = Arc::new(AtomicUsize::new(1));

    // Control v1 listener
    let ctrl_listener = TcpListener::bind(("127.0.0.1", provisioned.control_port))
        .await
        .expect("bind control port");
    let routes_ctrl = Arc::clone(&routes);
    let stream_hits_ctrl = Arc::clone(&stream_hits);
    let stream_tx_ctrl = stream_tx.clone();
    let instance_ctrl = instance_id.clone();
    let control_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = ctrl_listener.accept().await else {
                break;
            };
            let key = control_key.clone();
            let grant = grant_id.clone();
            let digest = manifest_digest.clone();
            let inst = instance_ctrl.clone();
            let routes_req = Arc::clone(&routes_ctrl);
            let hits_req = Arc::clone(&stream_hits_ctrl);
            let tx_req = stream_tx_ctrl.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                            let key = key.clone();
                            let grant = grant.clone();
                            let digest = digest.clone();
                            let inst = inst.clone();
                            let routes_req = Arc::clone(&routes_req);
                            let hits_req = Arc::clone(&hits_req);
                            let tx_req = tx_req.clone();
                            async move {
                                let path = req.uri().path().to_string();
                                if path == "/nexus/v1/stream" {
                                    hits_req.fetch_add(1, Ordering::SeqCst);
                                    if slot == ProxySlot::Legacy {
                                        return Ok::<_, std::convert::Infallible>(
                                            hyper::Response::builder()
                                                .status(404)
                                                .body(Full::new(Bytes::new()))
                                                .unwrap(),
                                        );
                                    }
                                    let mut rx = tx_req.subscribe();
                                    // Emit one buffered line once traffic arrives (test awaits first event).
                                    let line = tokio::time::timeout(
                                        Duration::from_secs(5),
                                        rx.recv(),
                                    )
                                    .await
                                    .ok()
                                    .and_then(Result::ok)
                                    .unwrap_or_default();
                                    return Ok(hyper::Response::builder()
                                        .status(200)
                                        .header("content-type", "application/x-ndjson")
                                        .header(STREAM_INSTANCE_HEADER, inst)
                                        .body(Full::new(Bytes::from(line)))
                                        .unwrap());
                                }

                                let header = req
                                    .headers()
                                    .get(CONTROL_PROOF_HEADER)
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                                    .to_owned();
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                let proof = decode_control_header(&header).unwrap();
                                let req_op = match path.as_str() {
                                    "/nexus/v1/health" => ProxyControlOperation::Health,
                                    "/nexus/v1/launch" => ProxyControlOperation::Launch,
                                    "/nexus/v1/renew" => ProxyControlOperation::Renew,
                                    "/nexus/v1/rebind" => ProxyControlOperation::Rebind,
                                    "/nexus/v1/retire" => ProxyControlOperation::Retire,
                                    "/nexus/v1/witness.next" => ProxyControlOperation::WitnessNext,
                                    "/nexus/v1/witness.ack" => ProxyControlOperation::WitnessAck,
                                    _ => ProxyControlOperation::Health,
                                };
                                let verified = sign_control(
                                    UnsignedControlProof {
                                        plugin_interface: PluginInterfaceVersion::V1,
                                        direction: proof.direction,
                                        grant_id: grant.clone(),
                                        manifest_digest: digest.clone(),
                                        request_id: proof.request_id.clone(),
                                        issued_at_ms: proof.issued_at_ms,
                                        expires_at_ms: proof.expires_at_ms,
                                        nonce: proof.nonce.clone(),
                                        instance_id: proof.instance_id.clone(),
                                        core_epoch,
                                        operation: req_op,
                                        status: None,
                                        request_digest: None,
                                    },
                                    "POST",
                                    &path,
                                    &body,
                                    &key,
                                )
                                .unwrap();

                                let resp_json = match req_op {
                                    ProxyControlOperation::Health => json!({
                                        "pluginInterface": 1,
                                        "instanceId": inst,
                                        "protocols": [
                                            "anthropic.messages",
                                            "openai.responses",
                                            "google.cloudcode",
                                            "openai.chat"
                                        ]
                                    }),
                                    ProxyControlOperation::Launch => {
                                        let payload: Value =
                                            serde_json::from_slice(&body).unwrap_or(Value::Null);
                                        let token = payload["routeToken"]
                                            .as_str()
                                            .unwrap_or("")
                                            .to_string();
                                        let binding_id = payload["binding"]["bindingId"]
                                            .as_str()
                                            .unwrap_or("")
                                            .to_string();
                                        let agent_id = payload["binding"]["agentId"]
                                            .as_str()
                                            .unwrap_or("")
                                            .to_string();
                                        let account_ref = payload["binding"]["accountRef"]
                                            .as_str()
                                            .map(str::to_string);
                                        routes_req.lock().unwrap().insert(
                                            token,
                                            RouteBindingEntry {
                                                binding_id: binding_id.clone(),
                                                agent_id,
                                                account_ref,
                                            },
                                        );
                                        json!({
                                            "pluginInterface": 1,
                                            "bindingId": binding_id,
                                            "ownershipRevision": 1,
                                            "state": "active"
                                        })
                                    }
                                    ProxyControlOperation::WitnessNext => json!({
                                        "pluginInterface": 1,
                                        "witness": null
                                    }),
                                    _ => json!({
                                        "pluginInterface": 1,
                                        "ok": true
                                    }),
                                };
                                let resp_bytes = serde_json::to_vec(&resp_json).unwrap();
                                let now = system_clock_ms();
                                let reply = sign_control(
                                    UnsignedControlProof {
                                        plugin_interface: PluginInterfaceVersion::V1,
                                        direction: ControlDirection::PluginToCore,
                                        grant_id: grant,
                                        manifest_digest: digest,
                                        request_id: verified.proof.request_id,
                                        issued_at_ms: now,
                                        expires_at_ms: now + 10_000,
                                        nonce: new_proxy_opaque_id(),
                                        instance_id: Some(inst),
                                        core_epoch,
                                        operation: req_op,
                                        status: Some(200),
                                        request_digest: Some(verified.message_digest),
                                    },
                                    "POST",
                                    &path,
                                    &resp_bytes,
                                    &key,
                                )
                                .unwrap();
                                Ok(hyper::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/json")
                                    .header(CONTROL_PROOF_HEADER, reply.header)
                                    .body(Full::new(Bytes::from(resp_bytes)))
                                    .unwrap())
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    // Model listener forwarding to mock upstream with each proxy slot's injected login.
    let model_listener = TcpListener::bind(("127.0.0.1", provisioned.model_port))
        .await
        .expect("bind model port");
    let routes_model = Arc::clone(&routes);
    let stream_tx_model = stream_tx.clone();
    let stream_seq_model = Arc::clone(&stream_seq);
    let model_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = model_listener.accept().await else {
                break;
            };
            let routes_req = Arc::clone(&routes_model);
            let tx_req = stream_tx_model.clone();
            let seq_req = Arc::clone(&stream_seq_model);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                            let routes_req = Arc::clone(&routes_req);
                            let tx_req = tx_req.clone();
                            let seq_req = Arc::clone(&seq_req);
                            async move {
                                let path = req.uri().path().to_string();
                                let parts: Vec<&str> = path.split('/').collect();
                                // /a/<token>/claude/...
                                let token = parts.get(2).copied().unwrap_or("");
                                let entry = routes_req.lock().unwrap().get(token).cloned();
                                let Some(entry) = entry else {
                                    return Ok::<_, std::convert::Infallible>(
                                        hyper::Response::builder()
                                            .status(404)
                                            .body(Full::new(Bytes::from_static(b"unknown route")))
                                            .unwrap(),
                                    );
                                };
                                let _body = req.into_body().collect().await.unwrap().to_bytes();
                                let injected_login = format!(
                                    "{}:{}",
                                    login_prefix,
                                    entry
                                        .account_ref
                                        .as_deref()
                                        .unwrap_or(entry.agent_id.as_str())
                                );
                                // Forward to mock upstream with injected login header.
                                let mut up =
                                    TcpStream::connect(("127.0.0.1", upstream_port)).await.unwrap();
                                let up_req = format!(
                                    "POST /v1/messages HTTP/1.1\r\nHost: 127.0.0.1:{upstream_port}\r\nx-api-key: {injected_login}\r\nx-proxy-slot: {}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
                                    slot.as_str()
                                );
                                up.write_all(up_req.as_bytes()).await.unwrap();
                                let mut up_resp = Vec::new();
                                let _ = up.read_to_end(&mut up_resp).await;

                                if slot == ProxySlot::Generic {
                                    let n = seq_req.fetch_add(1, Ordering::SeqCst) as u64;
                                    let rec = RawStreamRecord::Start {
                                        number: n,
                                        exchange_id: new_proxy_opaque_id(),
                                        binding_id: entry.binding_id.clone(),
                                        ts: system_clock_ms() as i64,
                                        method: "POST".into(),
                                        path: "/v1/messages".into(),
                                        query: String::new(),
                                        headers: vec![],
                                        caller: None,
                                        step: None,
                                        hook_changes: Vec::new(),
                                        before_headers: None,
                                        before_body_base64: None,
                                        before_body_omitted: false,
                                        before_body_bytes: None,
                                        before_body_sha256: None,
                                    };
                                    let line = format!("{}\n", serde_json::to_string(&rec).unwrap());
                                    let _ = tx_req.send(line);
                                }

                                Ok(hyper::Response::builder()
                                    .status(200)
                                    .header("x-served-by-slot", slot.as_str())
                                    .header("x-applied-login", injected_login)
                                    .body(Full::new(Bytes::from_static(b"{\"ok\":true}")))
                                    .unwrap())
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    LiveMockProxy {
        control_task,
        model_task,
        stream_hits,
    }
}

struct StubTurnPort {
    active: Mutex<Vec<SessionId>>,
    interrupted: Mutex<Vec<SessionId>>,
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for StubTurnPort {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }
    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!()
    }
    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!()
    }
    async fn prompt(&self, _recipient: &SessionId, _text: String) -> PortResult<()> {
        Ok(())
    }
    fn steer_capability(&self, _recipient: &SessionId) -> SteerCapability {
        SteerCapability::InterruptAndSend
    }
    fn active_turn_sessions(&self) -> Vec<SessionId> {
        self.active.lock().unwrap().clone()
    }
    async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        self.interrupted.lock().unwrap().push(recipient.clone());
        Ok(())
    }
}

#[tokio::test]
async fn legacy_and_generic_proxies_run_side_by_side_with_per_agent_choice_and_logins() {
    let temp_home = tempfile::tempdir().expect("tempdir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }

    // Install both packages side by side under temp NEXUS_HOME.
    let legacy_pkg = temp_home.path().join("plugins/egregore.proxy/package");
    std::fs::create_dir_all(legacy_pkg.join("bin")).unwrap();
    std::fs::write(
        legacy_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy",
            "version": "0.1.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(legacy_pkg.join("bin/nexus-proxy.mjs"), b"#!/usr/bin/env node\n").unwrap();

    let generic_pkg = temp_home
        .path()
        .join("plugins/egregore.proxy.generic/package");
    std::fs::create_dir_all(generic_pkg.join("bin")).unwrap();
    std::fs::write(
        generic_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy-generic",
            "version": "0.2.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy" }
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(generic_pkg.join("bin/nexus-proxy"), b"\x7fELF native proxy").unwrap();

    let db_path = temp_home.path().join("nexus.db");
    let store = Arc::new(
        Store::open(db_path.to_str().expect("utf8 temp db path"))
            .await
            .unwrap(),
    );
    store.migrate().await.unwrap();

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());

    // Provision both proxies side by side.
    let leg_prov = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Legacy)
        .await
        .unwrap()
        .expect("legacy provisioned");
    let gen_prov = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Generic)
        .await
        .unwrap()
        .expect("generic provisioned");
    assert_ne!(leg_prov.model_port, gen_prov.model_port);
    assert_ne!(leg_prov.control_port, gen_prov.control_port);

    let core_epoch = DaemonState::new(&state.store)
        .current_core_epoch()
        .await
        .unwrap();

    // Start mock upstream collecting (proxy_slot, api_key) headers received.
    let up_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let upstream_port = up_listener.local_addr().unwrap().port();
    let seen_upstream: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_up_srv = Arc::clone(&seen_upstream);
    let up_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = up_listener.accept().await else {
                break;
            };
            let seen_req = Arc::clone(&seen_up_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..n]);
                let mut key = String::new();
                let mut slot = String::new();
                for line in text.lines() {
                    if let Some(v) = line.strip_prefix("x-api-key:") {
                        key = v.trim().to_string();
                    } else if let Some(v) = line.strip_prefix("x-proxy-slot:") {
                        slot = v.trim().to_string();
                    }
                }
                seen_req.lock().unwrap().push((slot, key));
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                    .await;
            });
        }
    });

    // Start BOTH live mock proxies simultaneously on their provisioned ports.
    let leg_proxy = start_mock_proxy(
        ProxySlot::Legacy,
        &leg_prov,
        core_epoch,
        upstream_port,
        "legacy-login",
    )
    .await;
    let gen_proxy = start_mock_proxy(
        ProxySlot::Generic,
        &gen_prov,
        core_epoch,
        upstream_port,
        "generic-hook-login",
    )
    .await;

    // Mark both slots healthy and connect raw-stream consumer ONLY to generic.
    state.proxy_lifecycle_for(ProxySlot::Legacy).mark_healthy();
    state.proxy_lifecycle_for(ProxySlot::Generic).mark_healthy();
    state.plugin_runtime.set_proxy_routing_endpoint_for(
        ProxySlot::Legacy,
        Some(format!("http://127.0.0.1:{}", leg_prov.model_port)),
    );
    state.plugin_runtime.set_proxy_routing_endpoint_for(
        ProxySlot::Generic,
        Some(format!("http://127.0.0.1:{}", gen_prov.model_port)),
    );
    let (stream_shutdown_tx, stream_shutdown_rx) = watch::channel(false);
    let stream_task = spawn_proxy_stream_consumer(
        state.clone(),
        gen_prov.control_port,
        gen_prov.proxy_config_path.clone(),
        stream_shutdown_rx,
    );
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Create two agents with distinct bound accounts.
    let op = local_operator();
    for (aid, acct) in [
        ("agent_legacy_one", "acct_legacy_alpha"),
        ("agent_generic_two", "acct_generic_beta"),
    ] {
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(aid.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings (agent_id, harness, account_id, provider_id, profile_mode, status, updated_at) VALUES (?1, 'claude', ?2, 'accounts', 'isolated', 'active', 1)",
                (aid, acct),
            )
            .await
            .unwrap();
    }

    // Explicitly select legacy for agent_legacy_one and generic for agent_generic_two.
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_legacy_one".into()),
            proxy_choice: Some("legacy".into()),
            reason: None,
        },
    )
    .await
    .unwrap();
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_generic_two".into()),
            proxy_choice: Some("generic".into()),
            reason: None,
        },
    )
    .await
    .unwrap();

    // Prepare Claude routes for BOTH agents at the same time.
    let route_legacy =
        prepare_claude_proxy_route(&state, "agent_legacy_one", "sess_leg_1", "rt_leg_1")
            .await
            .expect("legacy route prepared");
    let route_generic =
        prepare_claude_proxy_route(&state, "agent_generic_two", "sess_gen_1", "rt_gen_1")
            .await
            .expect("generic route prepared");

    assert!(
        route_legacy
            .base_url
            .starts_with(&format!("http://127.0.0.1:{}/", leg_prov.model_port)),
        "default agent must route to legacy proxy port: {}",
        route_legacy.base_url
    );
    assert!(
        route_generic
            .base_url
            .starts_with(&format!("http://127.0.0.1:{}/", gen_prov.model_port)),
        "generic-selected agent must route to generic proxy port: {}",
        route_generic.base_url
    );

    // Send model requests through BOTH routes at the same time and verify each gets its own login!
    let send_post = |base_url: String| async move {
        let rest = base_url.strip_prefix("http://127.0.0.1:").unwrap();
        let (port_s, path_prefix) = rest.split_once('/').unwrap();
        let port: u16 = port_s.parse().unwrap();
        let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let req = format!(
            "POST /{path_prefix}/v1/messages HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        let _ = s.read_to_end(&mut out).await;
        String::from_utf8_lossy(&out).into_owned()
    };
    let (resp_leg, resp_gen) = tokio::join!(
        send_post(route_legacy.base_url.clone()),
        send_post(route_generic.base_url.clone()),
    );
    assert!(resp_leg.contains("200 OK"), "legacy response: {resp_leg}");
    assert!(resp_gen.contains("200 OK"), "generic response: {resp_gen}");

    let observed = seen_upstream.lock().unwrap().clone();
    assert!(
        observed.contains(&(
            "legacy".to_string(),
            "legacy-login:acct_legacy_alpha".to_string()
        )),
        "upstream must see legacy agent's login via legacy proxy: {observed:?}"
    );
    assert!(
        observed.contains(&(
            "generic".to_string(),
            "generic-hook-login:acct_generic_beta".to_string()
        )),
        "upstream must see generic agent's login via generic proxy: {observed:?}"
    );

    // Verify raw stream enriched with generic agent caller, and legacy proxy got ZERO stream polls.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut matched_generic_caller = false;
    let mut last_records = Vec::new();
    while tokio::time::Instant::now() < deadline {
        let (records, _) = state.proxy_raw_stream.read_after(0, 100);
        if records.iter().any(|r| match r {
            RawStreamRecord::Start {
                caller: Some(c), ..
            } => c.agent == "agent_generic_two",
            _ => false,
        }) {
            matched_generic_caller = true;
            break;
        }
        last_records = records;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        leg_proxy.stream_hits.load(Ordering::SeqCst),
        0,
        "legacy proxy must never be polled for /nexus/v1/stream"
    );
    assert!(
        matched_generic_caller,
        "raw stream must capture generic agent traffic enriched with caller identity: {last_records:?}"
    );

    // Switch agent_legacy_one to generic -> takes effect at its next start, and back to legacy!
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_legacy_one".into()),
            proxy_choice: Some("generic".into()),
            reason: None,
        },
    )
    .await
    .unwrap();
    let route_switched =
        prepare_claude_proxy_route(&state, "agent_legacy_one", "sess_leg_2", "rt_leg_2")
            .await
            .expect("switched route prepared");
    assert!(
        route_switched
            .base_url
            .starts_with(&format!("http://127.0.0.1:{}/", gen_prov.model_port)),
        "switching to generic must take effect on next start"
    );

    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_legacy_one".into()),
            proxy_choice: Some("legacy".into()),
            reason: None,
        },
    )
    .await
    .unwrap();
    let route_back =
        prepare_claude_proxy_route(&state, "agent_legacy_one", "sess_leg_3", "rt_leg_3")
            .await
            .expect("reverted route prepared");
    assert!(
        route_back
            .base_url
            .starts_with(&format!("http://127.0.0.1:{}/", leg_prov.model_port)),
        "switching back to legacy must take effect on next start"
    );

    // Verify `proxy.mode.get` reports both slots accurately.
    let mode_gen = handle_mode_get_rpc(
        &state,
        &op,
        ProxyModeGetRequest {
            agent_id: Some("agent_generic_two".into()),
            proxy_choice: None,
        },
    )
    .await
    .unwrap();
    assert!(mode_gen.proxy_on);
    assert_eq!(mode_gen.agent_proxy_choice, Some(ProxySlot::Generic));
    assert!(mode_gen.slots.legacy.proxy_on);
    assert!(mode_gen.slots.generic.proxy_on);

    // Verify both grants remain active in ProxyState simultaneously.
    let grants = ProxyState::new(&state.store).list_grants().await.unwrap();
    assert_eq!(grants.len(), 2);

    // Clean up background tasks.
    let _ = stream_shutdown_tx.send(true);
    let _ = stream_task.await;
    route_legacy.retire_in_background();
    route_generic.retire_in_background();
    route_switched.retire_in_background();
    route_back.retire_in_background();
    leg_proxy.abort();
    gen_proxy.abort();
    up_task.abort();
}

#[tokio::test]
async fn proxy_death_stops_only_active_turns_on_the_dead_proxy_slot() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let stub = Arc::new(StubTurnPort {
        active: Mutex::new(vec![
            SessionId("s_turn_legacy".into()),
            SessionId("s_turn_generic".into()),
            SessionId("s_turn_direct".into()),
        ]),
        interrupted: Mutex::new(Vec::new()),
    });
    let state = AppState::wire_with_turn_exec(store, &Config::default(), stub.clone());
    state.record_session_proxy_slot(&SessionId("s_turn_legacy".into()), ProxySlot::Legacy);
    state.record_session_proxy_slot(&SessionId("s_turn_generic".into()), ProxySlot::Generic);

    // Legacy proxy dies -> interrupts ONLY s_turn_legacy (today's proxy too!).
    let stopped_leg = stop_active_proxy_routed_turns_for(&state, ProxySlot::Legacy).await;
    assert_eq!(stopped_leg, 1);
    assert_eq!(
        *stub.interrupted.lock().unwrap(),
        vec![SessionId("s_turn_legacy".into())]
    );

    // Generic proxy dies -> interrupts ONLY s_turn_generic; direct session untouched.
    let stopped_gen = stop_active_proxy_routed_turns_for(&state, ProxySlot::Generic).await;
    assert_eq!(stopped_gen, 1);
    assert_eq!(
        *stub.interrupted.lock().unwrap(),
        vec![
            SessionId("s_turn_legacy".into()),
            SessionId("s_turn_generic".into()),
        ]
    );
}

#[tokio::test]
async fn slot_aware_proxy_enabled_isolates_legacy_and_generic_agents() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default());
    let op = local_operator();

    for aid in ["agent_slot_legacy", "agent_slot_generic"] {
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(aid.into()),
                default_harness: Some("codex".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_slot_legacy".into()),
            proxy_choice: Some("legacy".into()),
            reason: None,
        },
    )
    .await
    .unwrap();
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_slot_generic".into()),
            proxy_choice: Some("generic".into()),
            reason: None,
        },
    )
    .await
    .unwrap();

    // Only Generic is healthy and globally enabled; Legacy is toggled off.
    state
        .proxy_lifecycle_for(ProxySlot::Legacy)
        .set_global_enabled(false, Some("legacy_off".into()));
    state
        .proxy_lifecycle_for(ProxySlot::Generic)
        .set_global_enabled(true, None);
    state.proxy_lifecycle_for(ProxySlot::Generic).mark_healthy();
    state
        .plugin_runtime
        .set_proxy_routing_endpoint_for(ProxySlot::Legacy, None);
    state.plugin_runtime.set_proxy_routing_endpoint_for(
        ProxySlot::Generic,
        Some("http://127.0.0.1:49999".into()),
    );

    let (leg_slot, leg_enabled) = resolve_agent_proxy_slot_enabled(
        &state.store,
        "agent_slot_legacy",
        &state.proxy_lifecycle,
        &state.generic_proxy_lifecycle,
    )
    .await;
    let (gen_slot, gen_enabled) = resolve_agent_proxy_slot_enabled(
        &state.store,
        "agent_slot_generic",
        &state.proxy_lifecycle,
        &state.generic_proxy_lifecycle,
    )
    .await;
    assert_eq!((leg_slot, leg_enabled), (ProxySlot::Legacy, false));
    assert_eq!((gen_slot, gen_enabled), (ProxySlot::Generic, true));

    // Slot-aware Codex decision respects ONLY each agent's own slot, never "legacy || generic".
    let active_ctx = ProxyLaunchContext::Active {
        base_url: "http://127.0.0.1:49999/a/token/codex".into(),
    };
    let leg_dec = resolve_launch_proxy_decision_for_agent_slot(
        "codex",
        leg_enabled,
        Some(leg_slot),
        &state.plugin_runtime,
        &active_ctx,
    );
    let gen_dec = resolve_launch_proxy_decision_for_agent_slot(
        "codex",
        gen_enabled,
        Some(gen_slot),
        &state.plugin_runtime,
        &active_ctx,
    );
    assert!(!leg_dec.supervisor_ready);
    assert!(!leg_dec.proxy_routing_enabled);
    assert!(gen_dec.supervisor_ready);

    // Flip: Legacy on, Generic off -> Generic agent disabled, Legacy agent enabled.
    state
        .proxy_lifecycle_for(ProxySlot::Legacy)
        .set_global_enabled(true, None);
    state
        .proxy_lifecycle_for(ProxySlot::Generic)
        .set_global_enabled(false, Some("generic_off".into()));
    assert_eq!(
        resolve_agent_proxy_slot_enabled(
            &state.store,
            "agent_slot_legacy",
            &state.proxy_lifecycle,
            &state.generic_proxy_lifecycle,
        )
        .await,
        (ProxySlot::Legacy, true)
    );
    assert_eq!(
        resolve_agent_proxy_slot_enabled(
            &state.store,
            "agent_slot_generic",
            &state.proxy_lifecycle,
            &state.generic_proxy_lifecycle,
        )
        .await,
        (ProxySlot::Generic, false)
    );
}

#[tokio::test]
async fn attached_account_waits_for_recovery_and_fails_closed_without_proxy_while_unattached_starts_direct() {
    let temp_home = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());

    for aid in ["agent_bound_acct", "agent_unattached"] {
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(aid.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
    }
    // Core isolated binding with no direct local folder -> MUST NOT fall back to host login!
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json, status, updated_at)
             VALUES ('agent_bound_acct', 'claude', 'acct_isolated_only', 'accounts', 'isolated', '{}', 'active', 1)",
            (),
        )
        .await
        .unwrap();

    // 1. Recovery wait settles immediately when the slot marks healthy.
    let lc = state.proxy_lifecycle_for(ProxySlot::Legacy).clone();
    assert_eq!(lc.mode(), ProxyMode::Recovering);
    let waiter = tokio::spawn({
        let lc = lc.clone();
        async move { lc.wait_until_settled(Duration::from_secs(2)).await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    lc.mark_healthy();
    assert_eq!(waiter.await.unwrap(), ProxyMode::On);

    // 2. When proxy is inactive (e.g. degraded/off/switched to absent slot), an agent with an
    //    attached isolated account fails closed even without a SessionCredentials plugin.
    let err = resolve_launch_account_with_proxy_context(
        &state.store,
        temp_home.path(),
        "agent_bound_acct",
        Some("s_bound"),
        "claude",
        Some(&state.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect_err("attached isolated account must fail closed when proxy is inactive");
    assert!(
        err.to_string().contains("refusing to risk falling back"),
        "plain fail-closed reason expected, got: {err}"
    );

    // 3. An agent without an attached account starts direct cleanly when proxy is inactive.
    let ok = resolve_launch_account_with_proxy_context(
        &state.store,
        temp_home.path(),
        "agent_unattached",
        Some("s_free"),
        "claude",
        Some(&state.plugin_runtime),
        ProxyLaunchContext::Inactive,
    )
    .await
    .expect("unattached agent must be allowed to start direct when proxy is inactive");
    assert!(ok.account_ref.is_none());
}

#[tokio::test]
async fn absent_generic_package_settles_to_off_and_rejects_wrong_slot_package_name() {
    let temp_home = tempfile::tempdir().expect("tempdir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }

    // Place a LEGACY-named package inside the generic plugin directory -> MUST be rejected.
    let bad_generic_pkg = temp_home
        .path()
        .join("plugins/egregore.proxy.generic/package");
    std::fs::create_dir_all(bad_generic_pkg.join("bin")).unwrap();
    std::fs::write(
        bad_generic_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy",
            "version": "0.1.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(bad_generic_pkg.join("bin/nexus-proxy.mjs"), b"#!/usr/bin/env node\n").unwrap();

    assert!(
        discover_proxy_package_dir_for(temp_home.path(), ProxySlot::Generic).is_none(),
        "generic slot must reject package.json with legacy package name"
    );

    // Booting supervisor with no valid packages settles BOTH slots to Off (never stuck Recovering).
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());
    let handle = spawn_proxy_supervisor(state.clone()).await.unwrap();
    let handle = handle.expect("unused legacy slot remains available for a later selection");
    assert!(handle.provisioned().is_none());
    let legacy = state.proxy_lifecycle_for(ProxySlot::Legacy);
    assert_eq!(legacy.mode(), ProxyMode::Off);
    assert!(legacy.last_reason().is_none());
    enable_legacy_slot(&state).await;
    assert_eq!(legacy.wait_until_settled(Duration::from_secs(3)).await, ProxyMode::Off);
    assert_eq!(legacy.last_reason().as_deref(), Some("managed_proxy_unavailable"));
    handle.shutdown_with_budget(Duration::from_secs(1)).await;
    assert_eq!(
        state.proxy_lifecycle_for(ProxySlot::Generic).mode(),
        ProxyMode::Off
    );
    let reason = state.proxy_lifecycle_for(ProxySlot::Generic).last_reason().unwrap();
    assert!(reason.starts_with("managed_proxy_unavailable: no native proxy package found"));
    assert!(reason.contains("never falling back silently to legacy"));
}

#[tokio::test]
async fn exchange_stop_targets_only_owning_agent_slot_without_cross_slot_fallback() {
    let temp_home = tempfile::tempdir().expect("tempdir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }
    // Install ONLY the generic package so generic has an active grant while legacy is absent.
    let generic_pkg = temp_home
        .path()
        .join("plugins/egregore.proxy.generic/package");
    std::fs::create_dir_all(generic_pkg.join("bin")).unwrap();
    std::fs::write(
        generic_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy-generic",
            "version": "0.2.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy" }
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(generic_pkg.join("bin/nexus-proxy"), b"\x7fELF native proxy").unwrap();

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());
    let _gen_prov = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Generic)
        .await
        .unwrap()
        .expect("generic provisioned");

    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "agent_on_legacy".into(),
            project: "default".into(),
            name: Some("agent_on_legacy".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let op = local_operator();
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: None,
            agent_id: Some("agent_on_legacy".into()),
            proxy_choice: Some("legacy".into()),
            reason: None,
        },
    )
    .await
    .unwrap();

    // Register a stream binding + exchange owned by `agent_on_legacy` (explicitly on Legacy).
    let ex_id = new_proxy_opaque_id();
    let binding_id = new_proxy_opaque_id();
    state.proxy_raw_stream.register_binding(
        binding_id.clone(),
        RouteBindingMeta {
            agent_id: "agent_on_legacy".into(),
            session_id: "s_leg_ex".into(),
            program: "claude".into(),
            labels: Default::default(),
        },
    );
    state
        .proxy_raw_stream
        .ingest(
            &state,
            RawStreamRecord::Start {
                number: 1,
                exchange_id: ex_id.clone(),
                binding_id,
                ts: system_clock_ms() as i64,
                method: "POST".into(),
                path: "/v1/messages".into(),
                query: String::new(),
                headers: vec![],
                caller: None,
                step: None,
                hook_changes: Vec::new(),
                before_headers: None,
                before_body_base64: None,
                before_body_omitted: false,
                before_body_bytes: None,
                before_body_sha256: None,
            },
        )
        .await;

    // Stopping that exchange MUST target Legacy ONLY (and fail because Legacy is absent, never
    // silently routing to the Generic slot!).
    let err = handle_exchange_stop_rpc(
        &state,
        &op,
        ProxyExchangeStopRequest {
            exchange_id: ex_id,
            reason: Some("cancel".into()),
            agent_id: None,
            proxy_choice: None,
        },
    )
    .await
    .expect_err("exchange owned by legacy agent must not fall back to generic slot");
    assert!(
        err.message.contains("slot=legacy"),
        "error must identify the agent's own slot (legacy), got: {}",
        err.message
    );
}

#[cfg(unix)]
fn install_standin_legacy_proxy_package(nexus_home: &std::path::Path, state_dir: &std::path::Path) {
    let legacy_pkg = nexus_home.join("plugins/egregore.proxy/package");
    std::fs::create_dir_all(legacy_pkg.join("bin")).unwrap();
    std::fs::write(
        legacy_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy",
            "version": "0.1.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
        }))
        .unwrap(),
    )
    .unwrap();

    let state_dir_json = serde_json::to_string(&state_dir.to_string_lossy().to_string()).unwrap();
    let script = format!(
        r#"#!/usr/bin/env node
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";

const stateDir = {state_dir_json};
const cfgIdx = process.argv.indexOf("--config");
if (cfgIdx < 0 || !process.argv[cfgIdx + 1]) {{
  process.stderr.write("missing --config\n");
  process.exit(2);
}}
const cfg = JSON.parse(fs.readFileSync(process.argv[cfgIdx + 1], "utf8"));
const manifest = JSON.parse(fs.readFileSync(cfg.manifestPath, "utf8"));
const key = fs.readFileSync(cfg.controlKeyPath);
const instanceId = crypto.randomBytes(16).toString("hex");
const controlPort = manifest.controlEndpoint.port;
const modelPort = manifest.modelListener.port;
const protocols = manifest.protocols;

function encodeLenField(value) {{
  const buf = Buffer.from(String(value), "utf8");
  const len = Buffer.alloc(4);
  len.writeUInt32BE(buf.length, 0);
  return Buffer.concat([len, buf]);
}}

function signingBytes(proof, method, reqPath, bodyBuf) {{
  const domain = proof.direction === "core-to-plugin"
    ? "nexus-proxy/control/v1/core-to-plugin"
    : "nexus-proxy/control/v1/plugin-to-core";
  const bodyDigest = crypto.createHash("sha256").update(bodyBuf).digest("hex");
  const fields = [
    domain,
    String(proof.pluginInterface),
    proof.grantId,
    proof.manifestDigest,
    proof.requestId,
    String(proof.issuedAtMs),
    String(proof.expiresAtMs),
    proof.nonce,
    proof.instanceId ?? "",
    String(proof.coreEpoch),
    proof.operation,
    method,
    reqPath,
    proof.status == null ? "" : String(proof.status),
    proof.requestDigest ?? "",
    bodyDigest,
  ];
  return Buffer.concat(fields.map(encodeLenField));
}}

const ctrlServer = http.createServer((req, res) => {{
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {{
    const bodyBuf = Buffer.concat(chunks);
    const hdr = req.headers["x-nexus-control-proof"];
    if (!hdr || Array.isArray(hdr)) {{
      res.writeHead(401);
      res.end();
      return;
    }}
    const reqProof = JSON.parse(Buffer.from(hdr, "base64url").toString("utf8"));
    const reqSigning = signingBytes(reqProof, "POST", req.url, bodyBuf);
    const reqDigest = crypto.createHash("sha256").update(reqSigning).digest("hex");
    const respObj = req.url === "/nexus/v1/health"
      ? {{ pluginInterface: 1, instanceId, protocols }}
      : {{ pluginInterface: 1, ok: true }};
    const respBuf = Buffer.from(JSON.stringify(respObj), "utf8");
    const now = Date.now();
    const replyProof = {{
      pluginInterface: 1,
      direction: "plugin-to-core",
      grantId: cfg.grantId,
      manifestDigest: cfg.manifestDigest,
      requestId: reqProof.requestId,
      issuedAtMs: now,
      expiresAtMs: now + 15000,
      nonce: crypto.randomBytes(16).toString("hex"),
      instanceId,
      coreEpoch: reqProof.coreEpoch,
      operation: reqProof.operation,
      status: 200,
      requestDigest: reqDigest,
      mac: "0".repeat(64),
    }};
    const replySigning = signingBytes(replyProof, "POST", req.url, respBuf);
    replyProof.mac = crypto.createHmac("sha256", key).update(replySigning).digest("hex");
    const replyHdr = Buffer.from(JSON.stringify(replyProof), "utf8").toString("base64url");
    res.writeHead(200, {{
      "content-type": "application/json",
      "x-nexus-control-proof": replyHdr,
    }});
    res.end(respBuf);
  }});
}});

const modelServer = http.createServer((req, res) => {{
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {{
    const stallFile = path.join(stateDir, "stall-first");
    if (fs.existsSync(stallFile)) {{
      try {{ fs.unlinkSync(stallFile); }} catch {{}}
      res.writeHead(200, {{ "content-type": "text/plain" }});
      res.write("START:");
      fs.writeFileSync(path.join(stateDir, "in-flight-pid"), String(process.pid));
      // Hold socket open mid-answer until test kills this proxy process.
      return;
    }}
    res.writeHead(200, {{ "content-type": "text/plain" }});
    res.end("ENDRIVER");
  }});
}});

ctrlServer.listen(controlPort, "127.0.0.1", () => {{
  modelServer.listen(modelPort, "127.0.0.1", () => {{
    const tok = process.env.NEXUS_PLUGIN_DB_TOKEN || "";
    fs.appendFileSync(path.join(stateDir, "pids.log"), `${{process.pid}} ${{tok}}\n`);
    process.stdout.write(JSON.stringify({{ status: "ready", pid: process.pid }}) + "\n");
  }});
}});

process.on("SIGTERM", () => {{
  try {{ ctrlServer.close(); }} catch {{}}
  try {{ modelServer.close(); }} catch {{}}
  process.exit(0);
}});
"#
    );
    std::fs::write(legacy_pkg.join("bin/nexus-proxy.mjs"), script).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_crash_mid_turn_leaves_turn_running_and_retrying_standin_finishes_answer() {
    use nexus_contracts::{AgentUpdateKind, WsEvent};

    let temp_home = tempfile::tempdir_in("/tmp").expect("tempdir_in(/tmp)");
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }
    let state_dir = temp_home.path().join("standin-state");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::write(state_dir.join("stall-first"), b"1").unwrap();
    install_standin_legacy_proxy_package(temp_home.path(), &state_dir);

    let db_path = temp_home.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_retrying_standin".into());
    let stub = Arc::new(StubTurnPort {
        active: Mutex::new(vec![sid.clone()]),
        interrupted: Mutex::new(Vec::new()),
    });
    let state = AppState::wire_with_turn_exec(store, &Config::default(), stub.clone())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());
    state.record_session_proxy_slot(&sid, ProxySlot::Legacy);
    let mut ws_rx = state.ws.subscribe();

    let mut handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor")
        .expect("supervisor handle");
    handle
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("initial stand-in proxy ready");
    let model_port = handle.provisioned().expect("provisioned").model_port;

    // Stand-in harness task that sends a model request and retries when the proxy connection
    // drops mid-stream (matching Claude's retry behavior on transient proxy loss).
    let client_task = tokio::spawn(async move {
        let mut attempts = 0usize;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            attempts += 1;
            assert!(
                tokio::time::Instant::now() < deadline,
                "stand-in retrying request timed out after {attempts} attempts"
            );
            let Ok(mut stream) = TcpStream::connect(("127.0.0.1", model_port)).await else {
                tokio::time::sleep(Duration::from_millis(80)).await;
                continue;
            };
            let req = format!(
                "POST /v1/messages HTTP/1.1\r\nHost: 127.0.0.1:{model_port}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            );
            if stream.write_all(req.as_bytes()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(80)).await;
                continue;
            }
            let mut raw = Vec::new();
            let _ = stream.read_to_end(&mut raw).await;
            let text = String::from_utf8_lossy(&raw).into_owned();
            if text.contains("ENDRIVER") {
                return (attempts, text);
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
    });

    // Wait for attempt 1 to be mid-answer inside the first proxy child, then SIGKILL it.
    let in_flight_path = state_dir.join("in-flight-pid");
    let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let first_pid: i32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&in_flight_path) {
            if let Ok(pid) = raw.trim().parse::<i32>() {
                break pid;
            }
        }
        assert!(
            tokio::time::Instant::now() < kill_deadline,
            "stand-in request never reached proxy before kill"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    unsafe {
        libc::kill(first_pid as libc::pid_t, libc::SIGKILL);
    }

    // Stand-in must retry and finish cleanly once the supervisor respawns the proxy on the same port.
    let (attempts, response) = tokio::time::timeout(Duration::from_secs(10), client_task)
        .await
        .expect("stand-in task must complete")
        .expect("stand-in task panicked");
    assert!(
        attempts >= 2,
        "stand-in should have retried after mid-turn kill (attempts={attempts})"
    );
    assert!(response.contains("ENDRIVER"), "unexpected response: {response}");

    // Active turn must NOT have been interrupted and NO turn_error chat notice may be emitted.
    assert!(
        stub.interrupted.lock().unwrap().is_empty(),
        "mid-turn proxy crash with quick recovery must not interrupt active turn: {:?}",
        stub.interrupted.lock().unwrap()
    );
    while let Ok(notif) = ws_rx.try_recv() {
        if let Ok(WsEvent::AgentUpdate {
            kind: AgentUpdateKind::DeliveryStatus,
            data,
            ..
        }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
        {
            assert_ne!(
                data.get("kind").and_then(Value::as_str),
                Some("turn_error"),
                "unexpected turn_error notice during transient proxy recovery: {data}"
            );
        }
    }

    handle.shutdown_with_budget(Duration::from_secs(2)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_stayed_away_and_intentional_switch_off_interrupt_turn_with_chat_notice() {
    use nexus_contracts::{AgentUpdateKind, Notification, WsEvent};
    use nexus_store::repos::{NewSession, Sessions};

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let s_leg = SessionId("s_degraded_legacy".into());
    let s_gen = SessionId("s_degraded_generic".into());
    let s_agent_off = SessionId("s_agent_switched_off".into());
    let s_agent_stay = SessionId("s_agent_stays_on".into());

    for (aid, sid) in [
        ("agent_opt_off", &s_agent_off),
        ("agent_stays_on", &s_agent_stay),
    ] {
        Agents::new(&store)
            .create(NewAgent {
                agent_id: aid.into(),
                project: "default".into(),
                name: Some(aid.into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                name: Some(aid.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: "agent".into(),
                harness_session_id: None,
                client_key: None,
                cwd: None,
                project: "default".into(),
                transport: Some("acp".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store).set_agent_id(sid, aid).await.unwrap();
    }

    let stub = Arc::new(StubTurnPort {
        active: Mutex::new(vec![
            s_leg.clone(),
            s_gen.clone(),
            s_agent_off.clone(),
            s_agent_stay.clone(),
        ]),
        interrupted: Mutex::new(Vec::new()),
    });
    let state = AppState::wire_with_turn_exec(store, &Config::default(), stub.clone());
    state.record_session_proxy_slot(&s_leg, ProxySlot::Legacy);
    state.record_session_proxy_slot(&s_gen, ProxySlot::Generic);
    state.record_session_proxy_slot(&s_agent_off, ProxySlot::Generic);
    state.record_session_proxy_slot(&s_agent_stay, ProxySlot::Generic);
    let mut ws_rx = state.ws.subscribe();

    let drain_turn_errors = |rx: &mut broadcast::Receiver<Notification>| -> Vec<(String, Value)> {
        let mut out = Vec::new();
        while let Ok(notif) = rx.try_recv() {
            if let Ok(WsEvent::AgentUpdate {
                session_id,
                kind: AgentUpdateKind::DeliveryStatus,
                data,
            }) = serde_json::from_value::<WsEvent>(notif.params.unwrap_or_default())
            {
                if data.get("kind").and_then(Value::as_str) == Some("turn_error") {
                    out.push((session_id.0, data));
                }
            }
        }
        out
    };

    // 1. Rapid recovery attempts 1..=6 stay in Recovering: ZERO turns interrupted, ZERO chat notices.
    state.proxy_lifecycle_for(ProxySlot::Legacy).mark_healthy();
    for attempt in 1..=6 {
        let delay = advance_recovery_or_interrupt_on_degraded(&state, ProxySlot::Legacy)
            .await
            .expect("recovery delay expected");
        assert!(delay <= Duration::from_secs(8), "attempt {attempt} delay {delay:?}");
        assert_eq!(
            state.proxy_lifecycle_for(ProxySlot::Legacy).mode(),
            ProxyMode::Recovering
        );
        assert!(
            stub.interrupted.lock().unwrap().is_empty(),
            "attempt {attempt} must not interrupt active turns"
        );
        assert!(drain_turn_errors(&mut ws_rx).is_empty());
    }

    // 2. Attempt 7 exhausts recovery -> Degraded: interrupts ONLY Legacy's turn AND posts plain chat notice.
    let _ = advance_recovery_or_interrupt_on_degraded(&state, ProxySlot::Legacy).await;
    assert_eq!(
        state.proxy_lifecycle_for(ProxySlot::Legacy).mode(),
        ProxyMode::Degraded
    );
    assert_eq!(*stub.interrupted.lock().unwrap(), vec![s_leg.clone()]);
    let degraded_notices = drain_turn_errors(&mut ws_rx);
    assert_eq!(degraded_notices.len(), 1);
    assert_eq!(degraded_notices[0].0, s_leg.0);
    assert_eq!(degraded_notices[0].1["reason"], "proxy_unavailable");
    assert!(
        degraded_notices[0].1["message"]
            .as_str()
            .unwrap_or("")
            .contains("proxy"),
        "expected plain chat notice explaining proxy stayed away: {:?}",
        degraded_notices[0].1
    );

    // Subsequent degraded retry does not spam duplicate interrupts/notices.
    stub.interrupted.lock().unwrap().clear();
    let _ = advance_recovery_or_interrupt_on_degraded(&state, ProxySlot::Legacy).await;
    assert!(stub.interrupted.lock().unwrap().is_empty());
    assert!(drain_turn_errors(&mut ws_rx).is_empty());

    // 3. Intentional per-agent switch-off interrupts ONLY that agent's active turn with plain chat notice.
    let op = local_operator();
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: Some(false),
            agent_id: Some("agent_opt_off".into()),
            proxy_choice: None,
            reason: Some("operator_off".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(*stub.interrupted.lock().unwrap(), vec![s_agent_off.clone()]);
    let agent_off_notices = drain_turn_errors(&mut ws_rx);
    assert_eq!(agent_off_notices.len(), 1);
    assert_eq!(agent_off_notices[0].0, s_agent_off.0);
    assert_eq!(agent_off_notices[0].1["reason"], "proxy_switched_off");
    assert!(
        agent_off_notices[0].1["message"]
            .as_str()
            .unwrap_or("")
            .contains("switched off"),
        "expected plain chat notice explaining proxy was switched off: {:?}",
        agent_off_notices[0].1
    );

    // 4. Intentional global switch-off for Generic interrupts remaining Generic turns with plain chat notice.
    stub.active
        .lock()
        .unwrap()
        .retain(|s| s != &s_leg && s != &s_agent_off);
    stub.interrupted.lock().unwrap().clear();
    handle_mode_set_rpc(
        &state,
        &op,
        ProxyModeSetRequest {
            enabled: Some(false),
            agent_id: None,
            proxy_choice: Some("generic".into()),
            reason: Some("operator_global_off".into()),
        },
    )
    .await
    .unwrap();
    let interrupted = stub.interrupted.lock().unwrap().clone();
    assert!(interrupted.contains(&s_gen));
    assert!(interrupted.contains(&s_agent_stay));
    let global_off_notices = drain_turn_errors(&mut ws_rx);
    assert_eq!(global_off_notices.len(), 2);
    for (_, data) in &global_off_notices {
        assert_eq!(data["reason"], "proxy_switched_off");
        assert!(data["message"].as_str().unwrap_or("").contains("switched off"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn token_rotation_waits_for_active_turn_before_recycling_managed_proxy() {
    use nexus::cli::plugin_registry::{add_plugin, PLUGIN_MANIFEST_FILENAME};
    use nexus::daemon::daemon_ipc;
    use nexus_contracts::{
        DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, DAEMON_IPC_PROTOCOL_VERSION,
    };
    use sha2::{Digest, Sha256};

    let temp_home = tempfile::tempdir_in("/tmp").expect("tempdir_in(/tmp)");
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }
    let state_dir = temp_home.path().join("standin-state");
    std::fs::create_dir_all(&state_dir).unwrap();
    install_standin_legacy_proxy_package(temp_home.path(), &state_dir);

    let db_path = temp_home.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_active_token_turn".into());
    let stub = Arc::new(StubTurnPort {
        active: Mutex::new(vec![sid.clone()]),
        interrupted: Mutex::new(Vec::new()),
    });
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_with_turn_exec(store, &cfg, stub.clone())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());
    state.record_session_proxy_slot(&sid, ProxySlot::Legacy);

    let mut handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor")
        .expect("supervisor handle");
    handle
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("initial stand-in proxy ready");

    let read_pids = || -> Vec<(i32, String)> {
        std::fs::read_to_string(state_dir.join("pids.log"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| {
                let mut parts = line.splitn(2, ' ');
                let pid = parts.next()?.trim().parse::<i32>().ok()?;
                let tok = parts.next().unwrap_or("").trim().to_string();
                Some((pid, tok))
            })
            .collect()
    };
    let initial_pids = read_pids();
    assert_eq!(initial_pids.len(), 1, "expected 1 initial proxy pid: {initial_pids:?}");
    let first_pid = initial_pids[0].0;

    // Install and enable a plugin declaring `proxy.routing` + storage so its DB token rotates
    // while `s_active_token_turn` is still running.
    let pkg_dir = temp_home.path().join("pkg-proxy-routing-stub");
    let bin_dir = pkg_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let script = bin_dir.join("fake-proxy-routing.py");
    let script_body = "#!/usr/bin/env python3\nimport sys\nfor _ in sys.stdin:\n    pass\n";
    std::fs::write(&script, script_body).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let script_sha = format!("{:x}", Sha256::digest(script_body.as_bytes()));
    let manifest_val = json!({
        "schemaVersion": 2,
        "id": "routing-stub",
        "package": "@egregore/routing-stub",
        "displayName": "Routing Stub",
        "version": "0.1.0",
        "tier": "standard",
        "binary": "bin/fake-proxy-routing.py",
        "capabilities": ["proxy.routing"],
        "storage": {
            "prefix": "rstub_",
            "tables": { "rstub_items": { "retention": "keep" } }
        },
        "files": { "bin/fake-proxy-routing.py": script_sha }
    });
    std::fs::write(
        pkg_dir.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest_val).unwrap(),
    )
    .unwrap();
    add_plugin(
        temp_home.path(),
        pkg_dir.to_str().unwrap(),
        None,
        true,
        true,
        &std::path::PathBuf::from("nexus"),
    )
    .await
    .expect("add fake routing-stub plugin");

    let enable_resp = daemon_ipc::handle_request(
        &state,
        "test-token-rot-tok",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: uuid::Uuid::new_v4().to_string(),
            token: "test-token-rot-tok".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("operator".into()),
                project: "default".into(),
                session_id: Some("local-operator".into()),
                agent_id: None,
                runtime_id: Some("local-operator".into()),
                client_key: None,
                kind: Kind::Human,
                locality: Locality::Local,
                access: Some("local".into()),
                principal_id: Some("local:operator".into()),
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "plugin.enable".into(),
                params: json!({ "pluginId": "routing-stub", "yes": true }),
            },
        },
    )
    .await;
    assert!(
        enable_resp.error.is_none(),
        "enable routing-stub plugin failed: {:?}",
        enable_resp.error
    );
    assert!(
        state
            .plugin_manager
            .db_token_for_capability("proxy.routing")
            .is_some(),
        "enabling routing-stub must mint a proxy.routing plugin DB token"
    );

    // While the turn is still active, the managed proxy MUST NOT recycle or interrupt the turn.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let during_turn_pids = read_pids();
    assert_eq!(
        during_turn_pids.len(),
        1,
        "token rotation must wait for active turn end before recycling proxy child: {during_turn_pids:?}"
    );
    assert_eq!(during_turn_pids[0].0, first_pid);
    assert!(stub.interrupted.lock().unwrap().is_empty());

    // Finish the active turn -> supervisor must now recycle the proxy child with the new token.
    stub.active.lock().unwrap().clear();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let pids = read_pids();
        if pids.len() >= 2 && pids.last().unwrap().0 != first_pid {
            assert!(
                !pids.last().unwrap().1.is_empty(),
                "recycled proxy child must receive the rotated NEXUS_PLUGIN_DB_TOKEN"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "supervisor did not recycle proxy after active turn ended (pids={pids:?})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    handle.shutdown_with_budget(Duration::from_secs(2)).await;
}

#[test]
fn oversized_standing_instructions_omitted_from_proxy_control_payload() {
    use nexus::daemon::proxy_control::{hmac_signing::MAX_BODY_BYTES, insert_standing_instructions};
    use nexus_common::save_launch_config_snapshot;
    use nexus_contracts::{LaunchConfig, LaunchStandingInstructions};

    let tmp = tempfile::tempdir().unwrap();
    let short_sid = SessionId("s_short_instr".into());
    save_launch_config_snapshot(
        tmp.path(),
        &short_sid,
        &LaunchConfig {
            instructions: Some(LaunchStandingInstructions {
                text: "concise team instructions".into(),
                sha256: Some("abc".into()),
                role_id: None,
                project_id: None,
                version_tag: None,
            }),
            ..LaunchConfig::default()
        },
    )
    .unwrap();
    let mut small_payload = json!({
        "binding": { "bindingId": "b_small", "sessionId": short_sid.0 },
        "routeToken": "tok_small"
    });
    insert_standing_instructions(&mut small_payload, tmp.path(), &short_sid.0);
    assert_eq!(
        small_payload["standingInstructions"]["text"],
        "concise team instructions"
    );

    let max_sid = SessionId("s_max_instr".into());
    let full_64k = "a".repeat(65_536);
    save_launch_config_snapshot(
        tmp.path(),
        &max_sid,
        &LaunchConfig {
            instructions: Some(LaunchStandingInstructions {
                text: full_64k,
                sha256: Some("deadbeef".into()),
                role_id: Some("role".into()),
                project_id: Some("proj".into()),
                version_tag: Some("tag".into()),
            }),
            ..LaunchConfig::default()
        },
    )
    .unwrap();
    let mut large_payload = json!({
        "binding": { "bindingId": "b_large", "sessionId": max_sid.0 },
        "routeToken": "tok_large"
    });
    insert_standing_instructions(&mut large_payload, tmp.path(), &max_sid.0);
    assert!(
        large_payload.get("standingInstructions").is_none(),
        "64 KiB standing instructions must be omitted so control payload fits within MAX_BODY_BYTES"
    );
    let encoded_len = serde_json::to_vec(&large_payload).unwrap().len();
    assert!(
        encoded_len <= MAX_BODY_BYTES,
        "launch payload must stay <= MAX_BODY_BYTES ({encoded_len})"
    );
}

async fn enable_legacy_slot(state: &AppState) {
    handle_mode_set_rpc(
        state,
        &local_operator(),
        ProxyModeSetRequest {
            agent_id: None,
            proxy_choice: Some("legacy".into()),
            enabled: Some(true),
            reason: None,
        },
    )
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn external_proxy_grant_stays_enabled_when_managed_package_absent() {
    check_external_legacy_grant(false).await;
}

#[cfg(unix)]
#[tokio::test]
async fn named_legacy_enable_restores_external_grant_instead_of_starting_node() {
    check_external_legacy_grant(true).await;
}

#[cfg(unix)]
async fn check_external_legacy_grant(install_package: bool) {
    use nexus_contracts::{ProxyCapability, ProxyProtocol};
    use nexus_store::repos::proxy_state::{
        ProxyArtifactFile, ProxyGrantRecord, ProxyGrantStatus, ProxyInstallation,
    };

    let tmp = tempfile::tempdir().unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700));
    }
    let db_path = tmp.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();

    if install_package {
        install_standin_legacy_proxy_package(tmp.path(), tmp.path());
    }
    // The external operator owns this slot, even when a package is also available.
    let tx = store.begin_identity_write_txn("test_ext_grant").await.unwrap();
    ProxyState::new(&store)
        .register_in_txn(
            &tx,
            0,
            ProxyGrantRecord {
                grant_id: "g_external_operator".into(),
                plugin_id: ProxySlot::Legacy.plugin_id().into(),
                manifest_digest: "0".repeat(64),
                interface_version: PluginInterfaceVersion::V1,
                control_endpoint: "http://127.0.0.1:42999/nexus/v1".into(),
                model_listener: "http://127.0.0.1:42998".into(),
                capabilities: vec![ProxyCapability::ModelProxy],
                protocols: vec![ProxyProtocol::AnthropicMessages],
                control_secret_path: tmp
                    .path()
                    .join("external.key")
                    .to_string_lossy()
                    .into_owned(),
                installation: Some(ProxyInstallation {
                    package_root: tmp.path().to_string_lossy().into_owned(),
                    manifest_path: tmp
                        .path()
                        .join("manifest.json")
                        .to_string_lossy()
                        .into_owned(),
                    package_version: "0.3.5".into(),
                    files: vec![ProxyArtifactFile {
                        path: "manifest.json".into(),
                        sha256: "0".repeat(64),
                    }],
                }),
                status: ProxyGrantStatus::Active {},
                created_at_ms: 1_000,
                updated_at_ms: 1_000,
            },
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(tmp.path().to_string_lossy().to_string());
    let handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor");
    let handle = handle.expect("the listener must follow later changes to the slot");
    let lifecycle = state.proxy_lifecycle_for(ProxySlot::Legacy);
    if install_package {
        assert_eq!(lifecycle.mode(), ProxyMode::Off);
        assert!(lifecycle.last_reason().is_none());
        enable_legacy_slot(&state).await;
    }
    assert_eq!(lifecycle.wait_until_settled(Duration::from_secs(3)).await, ProxyMode::On);
    let endpoint = state.plugin_runtime.proxy_base_url().unwrap();
    assert!(lifecycle.has_live_supervisor());
    handle_mode_set_rpc(
        &state,
        &local_operator(),
        ProxyModeSetRequest {
            agent_id: None,
            proxy_choice: Some("legacy".into()),
            enabled: Some(false),
            reason: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(lifecycle.mode(), ProxyMode::Off);
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.plugin_runtime.proxy_base_url().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    enable_legacy_slot(&state).await;
    assert_eq!(lifecycle.wait_until_settled(Duration::from_secs(3)).await, ProxyMode::On);
    assert_eq!(state.plugin_runtime.proxy_base_url(), Some(endpoint));
    assert!(handle.provisioned().is_none());
    handle.shutdown_with_budget(Duration::from_secs(1)).await;
    assert!(
        state.proxy_lifecycle_for(ProxySlot::Legacy).is_global_enabled(),
        "external operator egregore.proxy grant must stay globally enabled at boot"
    );
    assert_eq!(
        state.proxy_lifecycle_for(ProxySlot::Legacy).mode(),
        ProxyMode::On
    );
    assert!(
        state
            .plugin_runtime
            .is_proxy_routing_ready_for(ProxySlot::Legacy),
        "external operator grant model_listener must be published as routing-ready"
    );
    assert!(
        !state
            .proxy_lifecycle_for(ProxySlot::Generic)
            .is_global_enabled(),
        "absent generic slot without grant must remain switched off"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn unsafe_proxy_dir_permissions_settle_to_degraded() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let bad_home = tmp.path().join("world-group-writable-home");
    std::fs::create_dir_all(&bad_home).unwrap();
    // Provision first while directory is private, then widen permissions to 0o775 to simulate
    // an unsafe ancestor directory at supervisor spawn time.
    std::fs::set_permissions(&bad_home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let state_dir = bad_home.join("standin-state");
    std::fs::create_dir_all(&state_dir).unwrap();
    install_standin_legacy_proxy_package(&bad_home, &state_dir);

    let db_path = bad_home.join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(bad_home.to_string_lossy().to_string());

    let _ = ensure_managed_proxy_provisioned_for(&state, ProxySlot::Legacy)
        .await
        .expect("provision")
        .expect("provisioned");
    std::fs::set_permissions(&bad_home, std::fs::Permissions::from_mode(0o775)).unwrap();

    legacy_proxy_choice::select_legacy(&state.store).await;
    let handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor")
        .expect("handle");

    let settled = state
        .proxy_lifecycle_for(ProxySlot::Legacy)
        .wait_until_settled(Duration::from_secs(3))
        .await;
    assert_eq!(
        settled,
        ProxyMode::Degraded,
        "unsafe ancestor directory permissions must transition slot to Degraded instead of trapping in Recovering"
    );
    handle.shutdown_with_budget(Duration::from_secs(2)).await;
    let _ = std::fs::set_permissions(&bad_home, std::fs::Permissions::from_mode(0o700));
}

#[tokio::test]
async fn conversation_steps_read_enforces_session_ownership_and_admin_auth() {
    use nexus::daemon::daemon_ipc;
    use nexus_contracts::{
        DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, DAEMON_IPC_PROTOCOL_VERSION,
    };
    use nexus_store::repos::{ConversationSteps, NewConversationStep, NewSession, Sessions};

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    for (aid, name) in [("a_owner", "owner"), ("a_other", "intruder")] {
        Agents::new(&store)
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
    }
    let target_sid = SessionId("s_owner_session".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: target_sid.clone(),
            name: Some("owner".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_owner_steps".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&target_sid, "a_owner")
        .await
        .unwrap();
    let other_sid = SessionId("s_other_session".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: other_sid.clone(),
            name: Some("intruder".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("ck_other_steps".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&other_sid, "a_other")
        .await
        .unwrap();
    ConversationSteps::new(&store)
        .allocate_step(NewConversationStep {
            session_id: target_sid.0.clone(),
            helper_id: None,
            turn_id: None,
            parent_turn_id: None,
            step_id: None,
            dedup_key: Some("m_1".into()),
            kind: "turn_message".into(),
            source: "test".into(),
            occurred_at_ms: None,
            payload: None,
        })
        .await
        .unwrap();

    let state = AppState::wire(store, &Config::default());
    let call_method = |caller: DaemonIpcCaller, method: &str| {
        let state = state.clone();
        let method = method.to_string();
        let sid = target_sid.0.clone();
        async move {
            daemon_ipc::handle_request(
                &state,
                "steps-auth-tok",
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    request_id: uuid::Uuid::new_v4().to_string(),
                    token: "steps-auth-tok".into(),
                    caller: Some(caller),
                    call: DaemonIpcCall::Query {
                        method,
                        params: json!({ "sessionId": sid }),
                    },
                },
            )
            .await
        }
    };

    let other_agent = DaemonIpcCaller {
        name: Some("intruder".into()),
        project: "default".into(),
        session_id: Some("s_other_session".into()),
        agent_id: Some("a_other".into()),
        runtime_id: Some("s_other_session".into()),
        client_key: Some("ck_other_steps".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:a_other".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let list_denied = call_method(other_agent.clone(), "conversation.steps.list").await;
    assert!(
        list_denied.error.is_some(),
        "other agent must be refused on conversation.steps.list: {list_denied:?}"
    );
    assert!(
        list_denied
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("not authorized"),
        "expected authorization refusal, got: {:?}",
        list_denied.error
    );
    let helpers_denied = call_method(other_agent, "conversation.steps.helpers").await;
    assert!(
        helpers_denied.error.is_some(),
        "other agent must be refused on conversation.steps.helpers: {helpers_denied:?}"
    );
    assert!(
        helpers_denied
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("not authorized"),
        "expected authorization refusal, got: {:?}",
        helpers_denied.error
    );

    let owner_agent = DaemonIpcCaller {
        name: Some("owner".into()),
        project: "default".into(),
        session_id: Some(target_sid.0.clone()),
        agent_id: Some("a_owner".into()),
        runtime_id: Some(target_sid.0.clone()),
        client_key: Some("ck_owner_steps".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:a_owner".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let owner_list = call_method(owner_agent.clone(), "conversation.steps.list").await;
    assert!(
        owner_list.error.is_none(),
        "owning session must succeed on conversation.steps.list: {:?}",
        owner_list.error
    );
    let owner_helpers = call_method(owner_agent, "conversation.steps.helpers").await;
    assert!(
        owner_helpers.error.is_none(),
        "owning session must succeed on conversation.steps.helpers: {:?}",
        owner_helpers.error
    );

    let admin = DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    };
    let admin_list = call_method(admin, "conversation.steps.list").await;
    assert!(
        admin_list.error.is_none(),
        "admin operator must succeed on conversation.steps.list: {:?}",
        admin_list.error
    );
}

#[cfg(unix)]
fn install_deferred_rebind_standin_proxy_package(
    nexus_home: &std::path::Path,
    state_dir: &std::path::Path,
) {
    let legacy_pkg = nexus_home.join("plugins/egregore.proxy/package");
    std::fs::create_dir_all(legacy_pkg.join("bin")).unwrap();
    std::fs::write(
        legacy_pkg.join("package.json"),
        serde_json::to_vec_pretty(&json!({
            "name": "@egregore/nexus-proxy",
            "version": "0.1.0",
            "bin": { "nexus-proxy": "bin/nexus-proxy.mjs" }
        }))
        .unwrap(),
    )
    .unwrap();
    let state_dir_json = serde_json::to_string(&state_dir.to_string_lossy().into_owned()).unwrap();
    let script = format!(
        r#"#!/usr/bin/env node
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";

const stateDir = {state_dir_json};
const cfgIdx = process.argv.indexOf("--config");
const cfg = JSON.parse(fs.readFileSync(process.argv[cfgIdx + 1], "utf8"));
const manifest = JSON.parse(fs.readFileSync(cfg.manifestPath, "utf8"));
const key = fs.readFileSync(cfg.controlKeyPath);
const instanceId = crypto.randomBytes(16).toString("hex");
const controlPort = manifest.controlEndpoint.port;
const modelPort = manifest.modelListener.port;
const protocols = manifest.protocols;
const deferModel = process.env.NEXUS_PROXY_DEFER_MODEL_LISTENER === "1";
const routes = new Map();

function encodeLenField(value) {{
  const buf = Buffer.from(String(value), "utf8");
  const len = Buffer.alloc(4);
  len.writeUInt32BE(buf.length, 0);
  return Buffer.concat([len, buf]);
}}

function signingBytes(proof, method, reqPath, bodyBuf) {{
  const domain = proof.direction === "core-to-plugin"
    ? "nexus-proxy/control/v1/core-to-plugin"
    : "nexus-proxy/control/v1/plugin-to-core";
  const bodyDigest = crypto.createHash("sha256").update(bodyBuf).digest("hex");
  const fields = [
    domain,
    String(proof.pluginInterface),
    proof.grantId,
    proof.manifestDigest,
    proof.requestId,
    String(proof.issuedAtMs),
    String(proof.expiresAtMs),
    proof.nonce,
    proof.instanceId ?? "",
    String(proof.coreEpoch),
    proof.operation,
    method,
    reqPath,
    proof.status == null ? "" : String(proof.status),
    proof.requestDigest ?? "",
    bodyDigest,
  ];
  return Buffer.concat(fields.map(encodeLenField));
}}

function signReply(reqProof, reqPath, bodyBuf, status, respObj) {{
  const reqSigning = signingBytes(reqProof, "POST", reqPath, bodyBuf);
  const reqDigest = crypto.createHash("sha256").update(reqSigning).digest("hex");
  const respBuf = Buffer.from(JSON.stringify(respObj), "utf8");
  const now = Date.now();
  const replyProof = {{
    pluginInterface: 1,
    direction: "plugin-to-core",
    grantId: cfg.grantId,
    manifestDigest: cfg.manifestDigest,
    requestId: reqProof.requestId,
    issuedAtMs: now,
    expiresAtMs: now + 15000,
    nonce: crypto.randomBytes(16).toString("hex"),
    instanceId,
    coreEpoch: reqProof.coreEpoch,
    operation: reqProof.operation,
    status,
    requestDigest: reqDigest,
    mac: "0".repeat(64),
  }};
  const replySigning = signingBytes(replyProof, "POST", reqPath, respBuf);
  replyProof.mac = crypto.createHmac("sha256", key).update(replySigning).digest("hex");
  const replyHdr = Buffer.from(JSON.stringify(replyProof), "utf8").toString("base64url");
  return {{ respBuf, replyHdr }};
}}

const ctrlServer = http.createServer((req, res) => {{
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {{
    const bodyBuf = Buffer.concat(chunks);
    const hdr = req.headers["x-nexus-control-proof"];
    if (!hdr || Array.isArray(hdr)) {{
      res.writeHead(401);
      res.end();
      return;
    }}
    const reqProof = JSON.parse(Buffer.from(hdr, "base64url").toString("utf8"));
    const payload = bodyBuf.length > 0 ? JSON.parse(bodyBuf.toString("utf8")) : {{}};
    fs.appendFileSync(
      path.join(stateDir, "control-calls.jsonl"),
      JSON.stringify({{ pid: process.pid, op: reqProof.operation }}) + "\n",
    );
    let respObj;
    if (reqProof.operation === "health") {{
      respObj = {{ pluginInterface: 1, instanceId, protocols }};
    }} else if (reqProof.operation === "launch") {{
      routes.set(payload.routeToken, payload.binding);
      respObj = {{
        bindingId: payload.binding.bindingId,
        instanceId,
        descriptor: {{ protocol: payload.protocol, routeSuffix: payload.routeSuffix }},
        leaseExpiresAtMs: payload.leaseExpiresAtMs,
      }};
    }} else if (reqProof.operation === "renew") {{
      respObj = {{
        bindingId: payload.bindingId,
        leaseExpiresAtMs: payload.leaseExpiresAtMs,
      }};
    }} else if (reqProof.operation === "rebind") {{
      routes.set(payload.routeToken, payload.binding);
      respObj = {{
        bindingId: payload.binding.bindingId,
        leaseExpiresAtMs: payload.leaseExpiresAtMs,
        firstRequestWitnessId: payload.firstRequestWitnessId ?? null,
      }};
    }} else if (reqProof.operation === "witness.next") {{
      respObj = {{ bindingId: payload.bindingId, witness: null }};
    }} else if (reqProof.operation === "retire") {{
      respObj = {{ bindingId: payload.bindingId, retired: true }};
    }} else {{
      respObj = {{ ok: true }};
    }}
    const {{ respBuf, replyHdr }} = signReply(reqProof, req.url, bodyBuf, 200, respObj);
    res.writeHead(200, {{
      "content-type": "application/json",
      "x-nexus-control-proof": replyHdr,
    }});
    res.end(respBuf);
  }});
}});

const modelServer = http.createServer((req, res) => {{
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {{
    const match = /^\/a\/([^/]+)\/claude\//.exec(req.url || "");
    const token = match ? match[1] : "";
    if (!token || !routes.has(token)) {{
      const body = JSON.stringify({{ error: {{ code: "proxy_route_unknown" }} }});
      res.writeHead(503, {{ "content-type": "application/json", "content-length": Buffer.byteLength(body) }});
      res.end(body);
      return;
    }}
    const stallFile = path.join(stateDir, "stall-first");
    if (fs.existsSync(stallFile)) {{
      res.writeHead(200, {{ "content-type": "text/plain" }});
      res.write("START:");
      fs.writeFileSync(path.join(stateDir, "in-flight", token), String(process.pid));
      // Keep socket open mid-answer until the test SIGKILLs this proxy child.
      return;
    }}
    res.writeHead(200, {{ "content-type": "text/plain" }});
    res.end(`ENDRIVER:${{token}}`);
  }});
}});

let modelOpened = false;
function openModel() {{
  if (modelOpened) return;
  modelOpened = true;
  modelServer.listen(modelPort, "127.0.0.1", () => {{
    process.stdout.write(JSON.stringify({{ status: "model_ready", pid: process.pid }}) + "\n");
  }});
}}

ctrlServer.listen(controlPort, "127.0.0.1", () => {{
  fs.appendFileSync(path.join(stateDir, "pids.log"), `${{process.pid}}\n`);
  if (deferModel) {{
    let buf = "";
    process.stdin.setEncoding("utf8");
    process.stdin.resume();
    process.stdin.on("data", (chunk) => {{
      buf += chunk;
      let nl = buf.indexOf("\n");
      while (nl !== -1) {{
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (line === "open_model_listener") openModel();
        nl = buf.indexOf("\n");
      }}
    }});
    process.stdin.once("end", () => process.exit(0));
    process.stdout.write(JSON.stringify({{ status: "ready", modelDeferred: true, pid: process.pid }}) + "\n");
  }} else {{
    modelServer.listen(modelPort, "127.0.0.1", () => {{
      process.stdout.write(JSON.stringify({{ status: "ready", pid: process.pid }}) + "\n");
    }});
  }}
}});

process.on("SIGTERM", () => {{
  try {{ ctrlServer.close(); }} catch {{}}
  try {{ modelServer.close(); }} catch {{}}
  process.exit(0);
}});
"#
    );
    std::fs::write(legacy_pkg.join("bin/nexus-proxy.mjs"), script).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn ten_running_agents_resume_after_proxy_kill_with_zero_startup_503() {
    use nexus::daemon::proxy_control::claude_route::prepare_claude_proxy_route;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Barrier;

    const AGENT_COUNT: usize = 10;
    let temp_home = tempfile::tempdir_in("/tmp").expect("tempdir_in(/tmp)");
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(temp_home.path(), std::fs::Permissions::from_mode(0o700));
    }
    let state_dir = temp_home.path().join("ten-agent-state");
    let in_flight_dir = state_dir.join("in-flight");
    std::fs::create_dir_all(&in_flight_dir).unwrap();
    let stall_file = state_dir.join("stall-first");
    std::fs::write(&stall_file, b"1").unwrap();
    install_deferred_rebind_standin_proxy_package(temp_home.path(), &state_dir);

    let db_path = temp_home.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire_pty(store, &Config::default())
        .with_nexus_home(temp_home.path().to_string_lossy().to_string());
    let pty = state.pty_supervisor().expect("wire_pty provides PtySupervisor").clone();

    legacy_proxy_choice::select_legacy(&state.store).await;
    let mut handle = spawn_proxy_supervisor(state.clone())
        .await
        .expect("spawn_proxy_supervisor")
        .expect("supervisor handle");
    handle
        .wait_initial_ready(Duration::from_secs(10))
        .await
        .expect("initial proxy ready");
    let model_port = handle.provisioned().expect("provisioned").model_port;

    let mut agent_routes = Vec::with_capacity(AGENT_COUNT);
    for idx in 1..=AGENT_COUNT {
        let aid = format!("agent_ten_{idx:02}");
        let sid = SessionId(format!("s_ten_{idx:02}"));
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: aid.clone(),
                project: "default".into(),
                name: Some(aid.clone()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        nexus_store::repos::Metadata::new(&state.store)
            .set_agent_proxy_choice(&aid, "legacy")
            .await
            .unwrap();
        let route = prepare_claude_proxy_route(&state, &aid, &sid.0, &sid.0)
            .await
            .expect("prepare_claude_proxy_route");
        let base_url = route.base_url.clone();
        let token = base_url
            .split("/a/")
            .nth(1)
            .and_then(|rest| rest.split('/').next())
            .expect("route token in base_url")
            .to_string();
        pty.attach_claude_proxy_route(sid, route);
        agent_routes.push((aid, token));
    }

    let kill_time = Arc::new(Mutex::new(None::<std::time::Instant>));
    let kill_started = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(AGENT_COUNT));
    let mut client_tasks = Vec::with_capacity(AGENT_COUNT);

    for (aid, token) in agent_routes.clone() {
        let kill_time = Arc::clone(&kill_time);
        let kill_started = Arc::clone(&kill_started);
        let barrier = Arc::clone(&start_barrier);
        client_tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut conn_refused = 0usize;
            let mut status_503 = 0usize;
            let mut other_errors = Vec::new();
            let mut attempts = 0usize;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                attempts += 1;
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{aid} timed out after {attempts} attempts (conn_refused={conn_refused}, 503={status_503}, errors={other_errors:?})"
                );
                let mut stream = match TcpStream::connect(("127.0.0.1", model_port)).await {
                    Ok(s) => s,
                    Err(err) => {
                        if err.kind() == std::io::ErrorKind::ConnectionRefused {
                            conn_refused += 1;
                        }
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        continue;
                    }
                };
                let req = format!(
                    "POST /a/{token}/claude/v1/messages HTTP/1.1\r\nHost: 127.0.0.1:{model_port}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                );
                if stream.write_all(req.as_bytes()).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    continue;
                }
                let mut raw = Vec::new();
                let _ = stream.read_to_end(&mut raw).await;
                let text = String::from_utf8_lossy(&raw).into_owned();
                if text.starts_with("HTTP/1.1 503") {
                    status_503 += 1;
                } else if text.contains(&format!("ENDRIVER:{token}")) {
                    let elapsed_ms = kill_time
                        .lock()
                        .unwrap()
                        .map(|t| t.elapsed().as_millis())
                        .unwrap_or(0);
                    return (aid, attempts, conn_refused, status_503, other_errors, elapsed_ms);
                } else if kill_started.load(Ordering::SeqCst)
                    && !text.is_empty()
                    && !text.starts_with("HTTP/1.1 200")
                {
                    other_errors.push(text.lines().next().unwrap_or("").to_string());
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }));
    }

    // Wait until all 10 agents are simultaneously mid-turn inside the first proxy child.
    let mid_turn_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let first_pid: i32 = loop {
        let mut pids = Vec::new();
        for (_, token) in &agent_routes {
            if let Ok(raw) = std::fs::read_to_string(in_flight_dir.join(token)) {
                if let Ok(pid) = raw.trim().parse::<i32>() {
                    pids.push(pid);
                }
            }
        }
        if pids.len() == AGENT_COUNT {
            break pids[0];
        }
        assert!(
            tokio::time::Instant::now() < mid_turn_deadline,
            "only {}/{AGENT_COUNT} agents reached mid-turn before kill",
            pids.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let _ = std::fs::remove_file(&stall_file);
    *kill_time.lock().unwrap() = Some(std::time::Instant::now());
    kill_started.store(true, Ordering::SeqCst);
    unsafe {
        libc::kill(first_pid as libc::pid_t, libc::SIGKILL);
    }

    let mut timings = Vec::with_capacity(AGENT_COUNT);
    for task in client_tasks {
        let (aid, attempts, conn_refused, status_503, other_errors, elapsed_ms) =
            tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .expect("agent task timed out")
                .expect("agent task panicked");
        assert_eq!(
            status_503, 0,
            "{aid} received {status_503} startup 503 responses instead of immediate connection refusal"
        );
        assert!(
            other_errors.is_empty(),
            "{aid} received unexpected non-200 error responses during recovery: {other_errors:?}"
        );
        assert!(attempts >= 2, "{aid} should have retried after kill");
        assert!(
            elapsed_ms < 5_000,
            "{aid} took too long to resume after proxy kill: {elapsed_ms}ms"
        );
        eprintln!(
            "ten-agent proxy-kill recovery: {aid} resumed in {elapsed_ms}ms (attempts={attempts}, conn_refused={conn_refused}, status_503={status_503})"
        );
        timings.push((aid, elapsed_ms));
    }

    // Verify the restarted proxy ran exactly 1 health check and rebound all 10 routes before opening model port.
    let pids_raw = std::fs::read_to_string(state_dir.join("pids.log")).unwrap();
    let restarted_pid: i32 = pids_raw
        .lines()
        .filter_map(|l| l.trim().parse::<i32>().ok())
        .find(|&p| p != first_pid)
        .expect("restarted proxy pid must appear in pids.log");
    let calls_raw = std::fs::read_to_string(state_dir.join("control-calls.jsonl")).unwrap();
    let mut restarted_health = 0usize;
    let mut restarted_rebind = 0usize;
    for line in calls_raw.lines() {
        if let Ok(v) = serde_json::from_str::<Value>(line) {
            if v.get("pid").and_then(Value::as_i64) == Some(restarted_pid as i64) {
                match v.get("op").and_then(Value::as_str) {
                    Some("health") => restarted_health += 1,
                    Some("rebind") => restarted_rebind += 1,
                    _ => {}
                }
            }
        }
    }
    assert_eq!(
        restarted_health, 1,
        "restarted proxy must be health-checked once (not once per agent), got {restarted_health}"
    );
    assert_eq!(
        restarted_rebind, AGENT_COUNT,
        "all {AGENT_COUNT} active routes must be rebound before model port opens, got {restarted_rebind}"
    );

    handle.shutdown_with_budget(Duration::from_secs(2)).await;
}

#[path = "support/legacy_proxy_choice.rs"]
mod legacy_proxy_choice;
