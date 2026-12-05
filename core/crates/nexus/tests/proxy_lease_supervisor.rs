//! Integration tests for Nexus Proxy Control v1 Client and Lease/Witness Supervisor
//! (T-1010 Slice 2).

use std::convert::Infallible;
use std::net::SocketAddr;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use nexus::daemon::proxy_control::{
    native_birth_witness_digest, sign_control, verify_control, ControlClient, ControlClientConfig,
    ControlDirection, ControlEndpoint, ControlKey, ControlProof, ControlReplayFence,
    ControlRetireReason, ControlWitness, ExpectedControlContext, IssuedProxyRouteGuard,
    LaunchProxyRouteParams, ProxySupervisor, ProxySupervisorConfig, RebindProxyRouteParams,
    UnsignedControlProof, CONTROL_PROOF_HEADER, DEFAULT_LEASE_TTL_MS,
};
use nexus_common::{new_proxy_opaque_id, new_proxy_route_token, sha256_hex};
use nexus_contracts::{
    NativeBirthWitness, PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode,
    ProxyErrorCode, ProxyHarness, ProxyProtocol, ProxyTurnBoundaryEvent, ProxyTurnPhase,
};
use nexus_store::repos::command_intents::NewCommandIntent;
use nexus_store::repos::proxy_state::{
    FirstRequestWitnessState, LeaseStatus, NewProxyGrant, ProxyState, ReservationState,
};
use nexus_store::repos::{CommandIntents, DaemonState};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const TEST_TIMEOUT: Duration = Duration::from_secs(4);
const TEST_KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

struct HoldGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    error_code: Option<ProxyControlRefusalCode>,
}

impl HoldGate {
    fn new(
        error_code: Option<ProxyControlRefusalCode>,
    ) -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        (
            Self {
                entered: entered_tx,
                release: release_rx,
                error_code,
            },
            entered_rx,
            release_tx,
        )
    }
}

#[derive(Clone)]
struct MockPluginBehavior {
    grant_id: String,
    manifest_digest: String,
    key: ControlKey,
    clock: Arc<AtomicU64>,
    instance_id: Arc<Mutex<String>>,
    protocols: Vec<ProxyProtocol>,
    core_epoch: Arc<AtomicU64>,
    replay_fence: Arc<Mutex<ControlReplayFence>>,
    wrong_launch_descriptor: Arc<AtomicBool>,
    duplicate_reply_header: Arc<AtomicBool>,
    renew_refusal: Arc<Mutex<Option<ProxyControlRefusalCode>>>,
    next_witness: Arc<Mutex<Option<ControlWitness>>>,
    witness_delay_ms: Arc<AtomicU64>,
    witness_clock_step_ms: Arc<AtomicU64>,
    ack_gate: Arc<Mutex<Option<HoldGate>>>,
    retire_gate: Arc<Mutex<Option<HoldGate>>>,
    witness_next_refusal: Arc<Mutex<Option<ProxyControlRefusalCode>>>,
    recorded_ops: Arc<Mutex<Vec<(ProxyControlOperation, Value)>>>,
}

impl MockPluginBehavior {
    fn new(
        grant_id: String,
        manifest_digest: String,
        instance_id: String,
        clock: Arc<AtomicU64>,
    ) -> Self {
        Self {
            grant_id,
            manifest_digest,
            key: ControlKey::from_hex(TEST_KEY_HEX).unwrap(),
            clock,
            instance_id: Arc::new(Mutex::new(instance_id)),
            protocols: vec![
                ProxyProtocol::AnthropicMessages,
                ProxyProtocol::OpenaiResponses,
            ],
            core_epoch: Arc::new(AtomicU64::new(1)),
            replay_fence: Arc::new(Mutex::new(ControlReplayFence::default())),
            wrong_launch_descriptor: Arc::new(AtomicBool::new(false)),
            duplicate_reply_header: Arc::new(AtomicBool::new(false)),
            renew_refusal: Arc::new(Mutex::new(None)),
            next_witness: Arc::new(Mutex::new(None)),
            witness_delay_ms: Arc::new(AtomicU64::new(0)),
            witness_clock_step_ms: Arc::new(AtomicU64::new(0)),
            ack_gate: Arc::new(Mutex::new(None)),
            retire_gate: Arc::new(Mutex::new(None)),
            witness_next_refusal: Arc::new(Mutex::new(None)),
            recorded_ops: Arc::new(Mutex::new(Vec::new())),
        }
    }

    async fn handle(&self, req: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
        let method = req.method().as_str().to_string();
        let path = req.uri().path().to_string();
        let proof_header = req
            .headers()
            .get_all(CONTROL_PROOF_HEADER)
            .iter()
            .collect::<Vec<_>>();
        if proof_header.len() != 1 {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Full::new(Bytes::from_static(b"{}")))
                .unwrap();
        }
        let header_str = proof_header[0].to_str().unwrap_or("").to_string();
        let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();

        let current_instance = self.instance_id.lock().unwrap().clone();
        let expected = ExpectedControlContext {
            direction: ControlDirection::CoreToPlugin,
            grant_id: self.grant_id.clone(),
            manifest_digest: self.manifest_digest.clone(),
            core_epoch: self.core_epoch.load(Ordering::SeqCst),
            instance_id: Some(current_instance.clone()),
            allow_health_discovery: true,
            request_id: None,
            request_digest: None,
        };
        let now_ms = self.clock.load(Ordering::SeqCst);
        let verified = {
            let mut fence = self.replay_fence.lock().unwrap();
            match verify_control(
                &header_str,
                &method,
                &path,
                None,
                &body,
                &self.key,
                &expected,
                now_ms,
                &mut fence,
            ) {
                Ok(v) => v,
                Err(err) => {
                    return self.signed_error_reply(
                        ProxyControlOperation::Health,
                        &new_proxy_opaque_id(),
                        &sha256_hex(b""),
                        &current_instance,
                        403,
                        err.code,
                    );
                }
            }
        };

        let op = verified.proof.operation;
        self.recorded_ops
            .lock()
            .unwrap()
            .push((op, verified.payload.clone()));

        let (status, reply_value) = match op {
            ProxyControlOperation::Health => (
                200,
                json!({
                    "pluginInterface": 1,
                    "instanceId": current_instance,
                    "protocols": self.protocols.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
                }),
            ),
            ProxyControlOperation::Launch => {
                let descriptor = if self.wrong_launch_descriptor.load(Ordering::SeqCst) {
                    json!({
                        "protocol": "anthropic.messages",
                        "routeSuffix": "claude",
                    })
                } else {
                    json!({
                        "protocol": verified.payload["protocol"],
                        "routeSuffix": verified.payload["routeSuffix"],
                    })
                };
                (
                    200,
                    json!({
                        "bindingId": verified.payload["binding"]["bindingId"],
                        "instanceId": current_instance,
                        "descriptor": descriptor,
                        "leaseExpiresAtMs": verified.payload["leaseExpiresAtMs"],
                    }),
                )
            }
            ProxyControlOperation::Renew => {
                if let Some(code) = *self.renew_refusal.lock().unwrap() {
                    (409, json!({ "error": { "code": code.as_str() } }))
                } else {
                    (
                        200,
                        json!({
                            "bindingId": verified.payload["bindingId"],
                            "leaseExpiresAtMs": verified.payload["leaseExpiresAtMs"],
                        }),
                    )
                }
            }
            ProxyControlOperation::Rebind => (
                200,
                json!({
                    "bindingId": verified.payload["binding"]["bindingId"],
                    "leaseExpiresAtMs": verified.payload["leaseExpiresAtMs"],
                    "firstRequestWitnessId": verified.payload["firstRequestWitnessId"],
                }),
            ),
            ProxyControlOperation::Retire => {
                let gate = self.retire_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    let _ = gate.entered.send(());
                    let _ = gate.release.await;
                    if let Some(code) = gate.error_code {
                        (409, json!({ "error": { "code": code.as_str() } }))
                    } else {
                        (
                            200,
                            json!({
                                "bindingId": verified.payload["bindingId"],
                                "retired": true,
                            }),
                        )
                    }
                } else {
                    (
                        200,
                        json!({
                            "bindingId": verified.payload["bindingId"],
                            "retired": true,
                        }),
                    )
                }
            }
            ProxyControlOperation::WitnessNext => {
                let refusal_code = *self.witness_next_refusal.lock().unwrap();
                if let Some(code) = refusal_code {
                    (409, json!({ "error": { "code": code.as_str() } }))
                } else {
                    let delay = self.witness_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    let step = self.witness_clock_step_ms.load(Ordering::SeqCst);
                    if step > 0 {
                        self.clock.fetch_add(step, Ordering::SeqCst);
                    }
                    let witness_val = self
                        .next_witness
                        .lock()
                        .unwrap()
                        .take()
                        .map(|w| serde_json::to_value(w).unwrap())
                        .unwrap_or(Value::Null);
                    (
                        200,
                        json!({
                            "bindingId": verified.payload["bindingId"],
                            "witness": witness_val,
                        }),
                    )
                }
            }
            ProxyControlOperation::WitnessAck => {
                let gate = self.ack_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    let _ = gate.entered.send(());
                    let _ = gate.release.await;
                    if let Some(code) = gate.error_code {
                        (409, json!({ "error": { "code": code.as_str() } }))
                    } else {
                        (
                            200,
                            json!({
                                "bindingId": verified.payload["bindingId"],
                                "witnessId": verified.payload["witnessId"],
                                "acknowledged": true,
                            }),
                        )
                    }
                } else {
                    (
                        200,
                        json!({
                            "bindingId": verified.payload["bindingId"],
                            "witnessId": verified.payload["witnessId"],
                            "acknowledged": true,
                        }),
                    )
                }
            }
            ProxyControlOperation::TurnBoundary => (
                200,
                json!({
                    "boundaryId": verified.payload["boundaryId"],
                    "accepted": true,
                }),
            ),
        };

        self.signed_reply(
            &verified.proof,
            &verified.message_digest,
            &current_instance,
            status,
            &reply_value,
        )
    }

    fn signed_error_reply(
        &self,
        op: ProxyControlOperation,
        req_id: &str,
        req_digest: &str,
        instance_id: &str,
        status: u16,
        code: ProxyControlRefusalCode,
    ) -> Response<Full<Bytes>> {
        let now_ms = self.clock.load(Ordering::SeqCst);
        let body = serde_json::to_vec(&json!({ "error": { "code": code.as_str() } })).unwrap();
        let signed = sign_control(
            UnsignedControlProof {
                plugin_interface: PluginInterfaceVersion::V1,
                direction: ControlDirection::PluginToCore,
                grant_id: self.grant_id.clone(),
                manifest_digest: self.manifest_digest.clone(),
                request_id: req_id.to_string(),
                issued_at_ms: now_ms,
                expires_at_ms: now_ms + 20_000,
                nonce: new_proxy_opaque_id(),
                instance_id: Some(instance_id.to_string()),
                core_epoch: self.core_epoch.load(Ordering::SeqCst),
                operation: op,
                status: Some(status),
                request_digest: Some(req_digest.to_string()),
            },
            "POST",
            op.http_path(),
            &body,
            &self.key,
        )
        .unwrap();
        Response::builder()
            .status(status)
            .header(CONTROL_PROOF_HEADER, signed.header)
            .body(Full::new(Bytes::from(body)))
            .unwrap()
    }

    fn signed_reply(
        &self,
        req_proof: &ControlProof,
        req_digest: &str,
        instance_id: &str,
        status: u16,
        payload: &Value,
    ) -> Response<Full<Bytes>> {
        let now_ms = self.clock.load(Ordering::SeqCst);
        let body = serde_json::to_vec(payload).unwrap();
        let signed = sign_control(
            UnsignedControlProof {
                plugin_interface: PluginInterfaceVersion::V1,
                direction: ControlDirection::PluginToCore,
                grant_id: self.grant_id.clone(),
                manifest_digest: self.manifest_digest.clone(),
                request_id: req_proof.request_id.clone(),
                issued_at_ms: now_ms,
                expires_at_ms: now_ms + 20_000,
                nonce: new_proxy_opaque_id(),
                instance_id: Some(instance_id.to_string()),
                core_epoch: req_proof.core_epoch,
                operation: req_proof.operation,
                status: Some(status),
                request_digest: Some(req_digest.to_string()),
            },
            "POST",
            req_proof.operation.http_path(),
            &body,
            &self.key,
        )
        .unwrap();

        let mut builder = Response::builder()
            .status(status)
            .header(CONTROL_PROOF_HEADER, signed.header.clone());
        if self.duplicate_reply_header.load(Ordering::SeqCst) {
            builder = builder.header(CONTROL_PROOF_HEADER, signed.header);
        }
        builder.body(Full::new(Bytes::from(body))).unwrap()
    }
}

async fn spawn_http_mock_server(
    behavior: Arc<MockPluginBehavior>,
) -> (ControlEndpoint, CancellationToken) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = task_cancel.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let b = behavior.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req| {
                            let b = b.clone();
                            async move { Ok::<_, Infallible>(b.handle(req).await) }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            }
        }
    });
    (
        ControlEndpoint::Http {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
        },
        cancel,
    )
}

#[cfg(unix)]
async fn spawn_unix_mock_server(
    behavior: Arc<MockPluginBehavior>,
    sock_path: PathBuf,
) -> (ControlEndpoint, CancellationToken) {
    let listener = UnixListener::bind(&sock_path).unwrap();
    std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = task_cancel.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let b = behavior.clone();
                    tokio::spawn(async move {
                        let svc = service_fn(move |req| {
                            let b = b.clone();
                            async move { Ok::<_, Infallible>(b.handle(req).await) }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), svc)
                            .await;
                    });
                }
            }
        }
    });
    (
        ControlEndpoint::Unix {
            path: sock_path.to_string_lossy().into_owned(),
        },
        cancel,
    )
}

async fn setup_store_with_grant(grant_id: &str, manifest_digest: &str) -> (Arc<Store>, u64) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let epoch = DaemonState::new(&store)
        .advance_core_epoch(1_000)
        .await
        .unwrap();
    ProxyState::new(&store)
        .register_grant(
            NewProxyGrant {
                grant_id: grant_id.to_string(),
                plugin_id: "egregore.nexus-proxy".to_string(),
                manifest_digest: manifest_digest.to_string(),
                interface_version: PluginInterfaceVersion::V1,
                control_endpoint: "http://127.0.0.1:4101".to_string(),
                model_listener: "http://127.0.0.1:4100".to_string(),
                capabilities: vec!["model.proxy".to_string(), "health".to_string()],
                protocols: vec![
                    "anthropic.messages".to_string(),
                    "openai.responses".to_string(),
                ],
                control_secret_path: format!("/tmp/{grant_id}.secret"),
            },
            1_000,
        )
        .await
        .unwrap();
    (store, epoch)
}

fn sample_birth_witness(pid: u32, thread: &str) -> NativeBirthWitness {
    NativeBirthWitness {
        host_boot_id: "boot-uuid-t1010".to_string(),
        pid,
        pgid: Some(pid),
        start_time_ticks: 987654,
        socket_path: Some(format!("/tmp/runtime-{pid}.sock")),
        socket_dev: Some(11),
        socket_ino: Some(222 + u64::from(pid)),
        mux_verified: true,
        exact_native_thread_id: Some(thread.to_string()),
        runtime_binding_epoch: 1,
    }
}

fn make_client(
    grant_id: &str,
    manifest_digest: &str,
    endpoint: ControlEndpoint,
    core_epoch: u64,
    clock: &Arc<AtomicU64>,
) -> Arc<ControlClient> {
    let c = clock.clone();
    Arc::new(
        ControlClient::new(ControlClientConfig {
            grant_id: grant_id.to_string(),
            manifest_digest: manifest_digest.to_string(),
            endpoint,
            core_epoch,
            control_key: ControlKey::from_hex(TEST_KEY_HEX).unwrap(),
            expected_instance_id: None,
            envelope_ttl_ms: 20_000,
            request_timeout_ms: 1_500,
            replay_fence_capacity: 512,
            clock: Some(Arc::new(move || c.load(Ordering::SeqCst))),
        })
        .unwrap(),
    )
}

fn make_supervisor(store: Arc<Store>, clock: &Arc<AtomicU64>) -> Arc<ProxySupervisor> {
    let c = clock.clone();
    Arc::new(ProxySupervisor::new(
        store,
        ProxySupervisorConfig {
            lease_ttl_ms: 60_000,
            renewal_interval_ms: 25,
            witness_deadline_ms: 15_000,
            witness_poll_wait_ms: 200,
            clock: Some(Arc::new(move || c.load(Ordering::SeqCst))),
        },
    ))
}

#[tokio::test]
async fn launch_ack_descriptor_mismatch_refuses_and_raii_guard_retires_reservation() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-v1");
        let inst_id = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_id,
            clock.clone(),
        ));
        mock.wrong_launch_descriptor.store(true, Ordering::SeqCst);
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;

        let client = make_client(&grant_id, &manifest_digest, endpoint, epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        // 1. Launch Codex, plugin returns Claude descriptor -> MUST refuse ProxyRouteUnenforceable!
        let bad_binding_id = new_proxy_opaque_id();
        let err = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_codex".into(),
                    session_id: "s_codex".into(),
                    runtime_id: "rt_codex".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: Some(bad_binding_id.clone()),
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);

        // Guard retired the pre-spawn reservation cleanly.
        let retired_row = ProxyState::new(&store)
            .get_binding(&bad_binding_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            retired_row.reservation,
            ReservationState::TerminallyRetired { .. }
        ));

        // 2. Valid descriptor launch, then drop PreparedProxyLaunch guard without committing ->
        //    RAII Drop retires the Pending reservation cleanly.
        mock.wrong_launch_descriptor.store(false, Ordering::SeqCst);
        let dropped_binding_id = new_proxy_opaque_id();
        let prepared = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_codex".into(),
                    session_id: "s_codex2".into(),
                    runtime_id: "rt_codex2".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: Some(dropped_binding_id.clone()),
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        assert!(prepared.guard.is_armed());
        assert_eq!(prepared.route_token.len(), 64);
        assert_eq!(format!("{:?}", prepared.route_url), "[REDACTED]");
        drop(prepared);

        tokio::time::sleep(Duration::from_millis(80)).await;
        let dropped_row = ProxyState::new(&store)
            .get_binding(&dropped_binding_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            dropped_row.reservation,
            ReservationState::TerminallyRetired { .. }
        ));

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[cfg(not(unix))]
#[tokio::test]
async fn unix_endpoint_refuses_cleanly_on_non_unix_platform() {
    let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
    let client = make_client(
        &new_proxy_opaque_id(),
        &sha256_hex(b"manifest-win"),
        ControlEndpoint::Unix {
            path: "/tmp/nexus-proxy.sock".to_string(),
        },
        1,
        &clock,
    );
    let err = client.health_discover().await.unwrap_err();
    assert_eq!(err.to_proxy_error_code(), ProxyErrorCode::ProxyUnavailable);
    assert!(err.detail.contains("unsupported"));
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_transport_security_and_duplicate_header_rejection() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-uds");
        let inst_id = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let temp_dir = tempfile::TempDir::new().unwrap();
        std::fs::set_permissions(temp_dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let sock_path = temp_dir.path().join("control.sock");

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_id.clone(),
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_unix_mock_server(mock.clone(), sock_path.clone()).await;

        let client = make_client(&grant_id, &manifest_digest, endpoint.clone(), epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        let mut prepared = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_claude".into(),
                    session_id: "s_claude".into(),
                    runtime_id: "rt_claude".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Claude,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let binding_id = prepared.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut prepared.guard, sample_birth_witness(4100, "thr_c1"))
            .await
            .unwrap();
        assert!(!prepared.guard.is_armed());

        // Duplicate x-nexus-control-proof header in reply -> MUST refuse!
        mock.duplicate_reply_header.store(true, Ordering::SeqCst);
        let dup_err = client.health().await.unwrap_err();
        assert_eq!(
            dup_err.to_proxy_error_code(),
            ProxyErrorCode::ProxyUnavailable
        );
        mock.duplicate_reply_header.store(false, Ordering::SeqCst);

        // Relaxing Unix socket permissions to 0o644 -> defense-in-depth refuses before connect!
        std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let perm_err = client.health().await.unwrap_err();
        assert_eq!(
            perm_err.to_proxy_error_code(),
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        // Symlink to Unix socket -> MUST refuse!
        let symlink_path = temp_dir.path().join("symlink.sock");
        std::os::unix::fs::symlink(&sock_path, &symlink_path).unwrap();
        let sym_client = make_client(
            &grant_id,
            &manifest_digest,
            ControlEndpoint::Unix {
                path: symlink_path.to_string_lossy().into_owned(),
            },
            epoch,
            &clock,
        );
        let sym_err = sym_client.health_discover().await.unwrap_err();
        assert_eq!(
            sym_err.to_proxy_error_code(),
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        // Restore 0o600 and retire cleanly.
        std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let retired = supervisor
            .retire_route(&client, &binding_id, ControlRetireReason::Exit)
            .await
            .unwrap();
        assert!(matches!(
            retired.reservation,
            ReservationState::TerminallyRetired { .. }
        ));

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lease_renewal_cadence_expiry_suspension_and_instance_mismatch_recovery() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-lease");
        let inst_1 = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_1.clone(),
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;

        let client = make_client(&grant_id, &manifest_digest, endpoint, epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        let mut prepared = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_lease".into(),
                    session_id: "s_lease".into(),
                    runtime_id: "rt_lease".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let binding_id = prepared.binding.binding_id.clone();
        let route_token = prepared.route_token.clone();
        let witness = sample_birth_witness(5100, "thr_lease");
        supervisor
            .commit_materialized_binding(&mut prepared.guard, witness.clone())
            .await
            .unwrap();

        // Advance +15s twice and renew -> 60s lease extends cleanly.
        clock.fetch_add(15_000, Ordering::SeqCst);
        let r1 = supervisor.renew_once(&client, &binding_id).await.unwrap();
        assert_eq!(r1.lease.status, LeaseStatus::Active);
        assert_eq!(r1.lease.expires_at_ms, 1_700_000_015_000 + 60_000);

        // Background renewal loop runs cleanly and stops on cancel.
        let loop_cancel = CancellationToken::new();
        let handle = supervisor.spawn_lease_renewal_loop(
            client.clone(),
            binding_id.clone(),
            loop_cancel.clone(),
        );
        tokio::time::sleep(Duration::from_millis(65)).await;
        loop_cancel.cancel();
        let _ = handle.await;

        // Advance past 60s expiry -> renew_once suspends admissions (non-terminal ProxyRouteExpired).
        clock.fetch_add(61_000, Ordering::SeqCst);
        let exp_err = supervisor
            .renew_once(&client, &binding_id)
            .await
            .unwrap_err();
        assert_eq!(exp_err.code, ProxyErrorCode::ProxyRouteExpired);
        assert_eq!(
            ProxyState::new(&store)
                .check_binding_admission(&binding_id, clock.load(Ordering::SeqCst) as i64)
                .await
                .unwrap(),
            Err(ProxyErrorCode::ProxyRouteExpired)
        );

        // Plugin restarts with a new instanceId -> same-token rebind + recover_lease_after_rebind
        // restores Active admission.
        let inst_2 = new_proxy_opaque_id();
        *mock.instance_id.lock().unwrap() = inst_2.clone();
        supervisor
            .rebind_route(
                &client,
                RebindProxyRouteParams {
                    binding_id: binding_id.clone(),
                    observed_witness: witness.clone(),
                    route_token: route_token.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        let recovered = supervisor
            .recover_lease_after_rebind(&client, &binding_id)
            .await
            .unwrap();
        assert_eq!(recovered.lease.status, LeaseStatus::Active);
        assert_eq!(recovered.control_claim.plugin_instance_id, inst_2);

        // Simulate plugin instanceId mismatch during renew -> immediate suspension (ProxyRouteExpired).
        *mock.renew_refusal.lock().unwrap() = Some(ProxyControlRefusalCode::ProxyInstanceChanged);
        let inst_err = supervisor
            .renew_once(&client, &binding_id)
            .await
            .unwrap_err();
        assert_eq!(inst_err.code, ProxyErrorCode::ProxyRouteExpired);
        assert_eq!(
            ProxyState::new(&store)
                .check_binding_admission(&binding_id, clock.load(Ordering::SeqCst) as i64)
                .await
                .unwrap(),
            Err(ProxyErrorCode::ProxyRouteExpired)
        );
        *mock.renew_refusal.lock().unwrap() = None;

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn core_restart_strict_birth_witness_rebind_preserves_verified_without_activating_lease() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-rebind");
        let inst_1 = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_1.clone(),
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;

        let client1 = make_client(
            &grant_id,
            &manifest_digest,
            endpoint.clone(),
            epoch1,
            &clock,
        );
        let sup1 = make_supervisor(store.clone(), &clock);

        let mut prepared = sup1
            .prepare_and_launch(
                &client1,
                LaunchProxyRouteParams {
                    agent_id: "a_rebind".into(),
                    session_id: "s_rebind".into(),
                    runtime_id: "rt_rebind".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let binding_id = prepared.binding.binding_id.clone();
        let route_token = prepared.route_token.clone();
        let witness = sample_birth_witness(6200, "thr_orig");
        sup1.commit_materialized_binding(&mut prepared.guard, witness.clone())
            .await
            .unwrap();

        // Prove first-request witness before core restart.
        let native_digest = native_birth_witness_digest(&witness).unwrap();
        let w_id = new_proxy_opaque_id();
        *mock.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: w_id.clone(),
            binding_id: binding_id.clone(),
            native_instance_digest: native_digest,
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"first-req"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let verified_binding = sup1
            .await_and_verify_first_request_witness(
                &client1,
                &binding_id,
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap();
        assert!(matches!(
            verified_binding.witness,
            FirstRequestWitnessState::Verified { .. }
        ));

        // Core restarts (epoch 1 -> 2) and lease expires while core was down.
        clock.fetch_add(70_000, Ordering::SeqCst);
        let now_i64 = clock.load(Ordering::SeqCst) as i64;
        ProxyState::new(&store)
            .expire_leases_as_of(now_i64)
            .await
            .unwrap();
        let epoch2 = DaemonState::new(&store)
            .advance_core_epoch(now_i64)
            .await
            .unwrap();
        mock.core_epoch.store(epoch2, Ordering::SeqCst);

        let client2 = make_client(&grant_id, &manifest_digest, endpoint, epoch2, &clock);
        let sup2 = make_supervisor(store.clone(), &clock);

        // Weak/mismatched NativeBirthWitness MUST refuse!
        let mut wrong_witness = witness.clone();
        wrong_witness.start_time_ticks += 1;
        let weak_err = sup2
            .rebind_route(
                &client2,
                RebindProxyRouteParams {
                    binding_id: binding_id.clone(),
                    observed_witness: wrong_witness,
                    route_token: route_token.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(weak_err.code, ProxyErrorCode::ProxyRouteUnenforceable);

        // Wrong route token MUST refuse!
        let tok_err = sup2
            .rebind_route(
                &client2,
                RebindProxyRouteParams {
                    binding_id: binding_id.clone(),
                    observed_witness: witness.clone(),
                    route_token: new_proxy_route_token(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(tok_err.code, ProxyErrorCode::ProxyRouteUnenforceable);

        // Exact NativeBirthWitness + same token rebind succeeds, preserves Verified witness,
        // and does NOT imply Active lease until explicit renew!
        let rebound = sup2
            .rebind_route(
                &client2,
                RebindProxyRouteParams {
                    binding_id: binding_id.clone(),
                    observed_witness: witness,
                    route_token,
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            rebound.witness,
            FirstRequestWitnessState::Verified { .. }
        ));
        assert_eq!(rebound.lease.status, LeaseStatus::SuspendedExpired);
        assert_eq!(
            ProxyState::new(&store)
                .check_binding_admission(&binding_id, clock.load(Ordering::SeqCst) as i64)
                .await
                .unwrap(),
            Err(ProxyErrorCode::ProxyRouteExpired)
        );

        let resumed = sup2
            .recover_lease_after_rebind(&client2, &binding_id)
            .await
            .unwrap();
        assert_eq!(resumed.lease.status, LeaseStatus::Active);
        let adm = ProxyState::new(&store)
            .check_binding_admission(&binding_id, clock.load(Ordering::SeqCst) as i64)
            .await
            .unwrap()
            .unwrap();
        assert!(adm.witness_verified);

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn witness_long_poll_ack_and_quarantine_cancels_intents_without_kill() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-witness");
        let inst_id = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_id,
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;
        let client = make_client(&grant_id, &manifest_digest, endpoint, epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        // Case A: long-poll witness + explicit ack before forward.
        let mut p_ok = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_ok".into(),
                    session_id: "s_ok".into(),
                    runtime_id: "rt_ok".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Claude,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_ok = p_ok.binding.binding_id.clone();
        let w_ok = sample_birth_witness(7100, "thr_ok");
        supervisor
            .commit_materialized_binding(&mut p_ok.guard, w_ok.clone())
            .await
            .unwrap();

        mock.witness_delay_ms.store(40, Ordering::SeqCst);
        let witness_id = new_proxy_opaque_id();
        *mock.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: witness_id.clone(),
            binding_id: b_ok.clone(),
            native_instance_digest: native_birth_witness_digest(&w_ok).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"ok-payload"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let verified = supervisor
            .await_and_verify_first_request_witness(
                &client,
                &b_ok,
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap();
        assert!(matches!(
            verified.witness,
            FirstRequestWitnessState::Verified { .. }
        ));
        assert!(mock
            .recorded_ops
            .lock()
            .unwrap()
            .iter()
            .any(|(op, _)| *op == ProxyControlOperation::WitnessAck));

        // Case B: mismatched witness -> quarantine + cancel durable & staged intents.
        mock.witness_delay_ms.store(0, Ordering::SeqCst);
        let mut p_bad = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_bad".into(),
                    session_id: "s_bad".into(),
                    runtime_id: "rt_bad".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_bad = p_bad.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_bad.guard, sample_birth_witness(7200, "thr_bad"))
            .await
            .unwrap();
        supervisor.stage_unapplied_edit_intent(&b_bad, "edit_intent_1");
        CommandIntents::new(&store)
            .insert_pending(NewCommandIntent {
                command_id: "cmd_prompt_bad_1".to_string(),
                kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
                project: "default".to_string(),
                caller_name: "operator".to_string(),
                caller_session_id: Some("s_operator".to_string()),
                caller_agent_id: None,
                caller_runtime_id: Some("s_operator".to_string()),
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("local.human".to_string()),
                caller_tier: None,
                idempotency_key: None,
                request_json: json!({
                    "name": "bad_agent",
                    "agentId": "a_bad",
                    "expectedSessionId": "s_bad",
                    "text": "hi"
                })
                .to_string(),
                created_at: clock.load(Ordering::SeqCst) as i64,
            })
            .await
            .unwrap();

        *mock.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: b_bad.clone(),
            native_instance_digest: sha256_hex(b"wrong-native-instance"),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"bad-payload"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let q_err = supervisor
            .await_and_verify_first_request_witness(
                &client,
                &b_bad,
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap_err();
        assert_eq!(q_err.code, ProxyErrorCode::ProxyRouteUnenforceable);
        assert!(supervisor.staged_unapplied_edit_intents(&b_bad).is_empty());
        let cmd_row = CommandIntents::new(&store)
            .get("cmd_prompt_bad_1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cmd_row.status, "cancelled");
        assert_eq!(
            ProxyState::new(&store)
                .check_binding_admission(&b_bad, clock.load(Ordering::SeqCst) as i64)
                .await
                .unwrap(),
            Err(ProxyErrorCode::ProxyRouteUnenforceable)
        );

        // Case C: 15s absence -> quarantine.
        let mut p_miss = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_miss".into(),
                    session_id: "s_miss".into(),
                    runtime_id: "rt_miss".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_miss = p_miss.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_miss.guard, sample_birth_witness(7300, "thr_miss"))
            .await
            .unwrap();
        let started_at = clock.load(Ordering::SeqCst) as i64;
        // Each witness.next poll advances the deterministic test clock by 5.5s with null
        // witness so the polling loop runs 3 times before crossing the 15s deadline.
        mock.witness_clock_step_ms.store(5_500, Ordering::SeqCst);
        let miss_err = supervisor
            .await_and_verify_first_request_witness(&client, &b_miss, started_at)
            .await
            .unwrap_err();
        assert_eq!(miss_err.code, ProxyErrorCode::ProxyRouteUnenforceable);
        mock.witness_clock_step_ms.store(0, Ordering::SeqCst);

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn turn_boundary_emission_interrupt_preservation_and_two_agent_isolation() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-turns");
        let inst_id = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_id,
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;
        let client = make_client(&grant_id, &manifest_digest, endpoint, epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        let mut p_a = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "agent_a".into(),
                    session_id: "sess_a".into(),
                    runtime_id: "rt_a".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Claude,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_a = p_a.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_a.guard, sample_birth_witness(8100, "thr_a"))
            .await
            .unwrap();

        let mut p_b = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "agent_b".into(),
                    session_id: "sess_b".into(),
                    runtime_id: "rt_b".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_b = p_b.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_b.guard, sample_birth_witness(8200, "thr_b"))
            .await
            .unwrap();

        // Cross-agent scoping mismatch MUST refuse (route token never implies turn identity).
        let cross_err = supervisor
            .emit_turn_boundary(
                &client,
                &b_a,
                &ProxyTurnBoundaryEvent {
                    agent_id: "agent_b".into(),
                    session_id: "sess_b".into(),
                    runtime_id: "rt_b".into(),
                    incarnation: "1".to_string(),
                    launch_generation: 1,
                    turn_id: "turn_b1".to_string(),
                    native_thread_id: Some("thr_b".to_string()),
                    phase: ProxyTurnPhase::Started,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(cross_err.code, ProxyErrorCode::ProxyRouteUnenforceable);

        // Emit Started + Interrupted + Completed for Agent A.
        for phase in [
            ProxyTurnPhase::Started,
            ProxyTurnPhase::Interrupted,
            ProxyTurnPhase::Completed,
        ] {
            let ack = supervisor
                .emit_turn_boundary(
                    &client,
                    &b_a,
                    &ProxyTurnBoundaryEvent {
                        agent_id: "agent_a".into(),
                        session_id: "sess_a".into(),
                        runtime_id: "rt_a".into(),
                        incarnation: "1".to_string(),
                        launch_generation: 1,
                        turn_id: "turn_a1".to_string(),
                        native_thread_id: Some("thr_a".to_string()),
                        phase,
                    },
                )
                .await
                .unwrap();
            assert!(ack.accepted);
        }

        // Ordinary turn interrupt did NOT retire or suspend Agent A's route.
        let now_i64 = clock.load(Ordering::SeqCst) as i64;
        assert!(ProxyState::new(&store)
            .check_binding_admission(&b_a, now_i64)
            .await
            .unwrap()
            .is_ok());

        // Quarantine Agent A -> Agent B remains Active and isolated!
        supervisor
            .quarantine_binding(&b_a, "isolated fault", now_i64)
            .await
            .unwrap();
        assert_eq!(
            ProxyState::new(&store)
                .check_binding_admission(&b_a, now_i64)
                .await
                .unwrap(),
            Err(ProxyErrorCode::ProxyRouteUnenforceable)
        );
        assert!(ProxyState::new(&store)
            .check_binding_admission(&b_b, now_i64)
            .await
            .unwrap()
            .is_ok());

        // Emitting turn boundary on quarantined Agent A refuses.
        let post_q_err = supervisor
            .emit_turn_boundary(
                &client,
                &b_a,
                &ProxyTurnBoundaryEvent {
                    agent_id: "agent_a".into(),
                    session_id: "sess_a".into(),
                    runtime_id: "rt_a".into(),
                    incarnation: "1".to_string(),
                    launch_generation: 1,
                    turn_id: "turn_a2".to_string(),
                    native_thread_id: Some("thr_a".to_string()),
                    phase: ProxyTurnPhase::Started,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(post_q_err.code, ProxyErrorCode::ProxyRouteUnenforceable);

        shutdown.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn verified_witness_fast_path_enforces_current_admission_and_claim_cas() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r2");
        let inst1 = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;

        let mock1 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst1.clone(),
            clock.clone(),
        ));
        let (endpoint1, shutdown1) = spawn_http_mock_server(mock1.clone()).await;
        let client1 = make_client(
            &grant_id,
            &manifest_digest,
            endpoint1.clone(),
            epoch1,
            &clock,
        );
        let supervisor = make_supervisor(store.clone(), &clock);

        // 1. Launch, materialize, and verify a route.
        let tok1 = new_proxy_route_token();
        let w1 = sample_birth_witness(9100, "thr_r2_1");
        let mut p1 = supervisor
            .prepare_and_launch(
                &client1,
                LaunchProxyRouteParams {
                    agent_id: "a_r2".into(),
                    session_id: "s_r2".into(),
                    runtime_id: "rt_r2".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok1.clone()),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b1 = p1.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p1.guard, w1.clone())
            .await
            .unwrap();
        *mock1.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: b1.clone(),
            native_instance_digest: native_birth_witness_digest(&w1).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"r2-ok"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let started_at = clock.load(Ordering::SeqCst) as i64;
        supervisor
            .await_and_verify_first_request_witness(&client1, &b1, started_at)
            .await
            .unwrap();

        // Matching current fast-path passes.
        assert!(supervisor
            .await_and_verify_first_request_witness(&client1, &b1, started_at)
            .await
            .is_ok());

        // Verified + expired lease MUST fail fast-path with ProxyRouteExpired.
        let exp_clock = clock.load(Ordering::SeqCst) + (DEFAULT_LEASE_TTL_MS as u64) + 1;
        clock.store(exp_clock, Ordering::SeqCst);
        let expired_err = supervisor
            .await_and_verify_first_request_witness(&client1, &b1, started_at)
            .await
            .unwrap_err();
        assert_eq!(expired_err.code, ProxyErrorCode::ProxyRouteExpired);

        // Rebind to epoch2 + inst2 -> old client1 (old epoch/instance) MUST fail Verified fast-path!
        clock.store(1_700_000_005_000, Ordering::SeqCst);
        let epoch2 = DaemonState::new(&store)
            .advance_core_epoch(clock.load(Ordering::SeqCst) as i64)
            .await
            .unwrap();
        let inst2 = new_proxy_opaque_id();
        let mock2 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst2.clone(),
            clock.clone(),
        ));
        mock2.core_epoch.store(epoch2, Ordering::SeqCst);
        let (endpoint2, shutdown2) = spawn_http_mock_server(mock2.clone()).await;
        let client2 = make_client(
            &grant_id,
            &manifest_digest,
            endpoint2.clone(),
            epoch2,
            &clock,
        );
        supervisor
            .rebind_route(
                &client2,
                RebindProxyRouteParams {
                    binding_id: b1.clone(),
                    observed_witness: w1.clone(),
                    route_token: tok1.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        supervisor
            .recover_lease_after_rebind(&client2, &b1)
            .await
            .unwrap();
        assert_eq!(
            supervisor
                .await_and_verify_first_request_witness(&client1, &b1, started_at)
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyUnavailable
        );
        // Current client2 passes Verified fast-path.
        assert!(supervisor
            .await_and_verify_first_request_witness(&client2, &b1, started_at)
            .await
            .is_ok());

        // Verified + retired binding MUST fail fast-path.
        supervisor
            .retire_route(&client2, &b1, ControlRetireReason::Exit)
            .await
            .unwrap();
        assert_eq!(
            supervisor
                .await_and_verify_first_request_witness(&client2, &b1, started_at)
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        // Verified + revoked grant MUST fail fast-path.
        let tok_rev = new_proxy_route_token();
        let w_rev = sample_birth_witness(9101, "thr_r2_rev");
        let mut p_rev = supervisor
            .prepare_and_launch(
                &client2,
                LaunchProxyRouteParams {
                    agent_id: "a_r2_rev".into(),
                    session_id: "s_r2_rev".into(),
                    runtime_id: "rt_r2_rev".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok_rev),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let b_rev = p_rev.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_rev.guard, w_rev.clone())
            .await
            .unwrap();
        *mock2.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: b_rev.clone(),
            native_instance_digest: native_birth_witness_digest(&w_rev).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"rev-ok"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        supervisor
            .await_and_verify_first_request_witness(&client2, &b_rev, started_at)
            .await
            .unwrap();
        ProxyState::new(&store)
            .revoke_grant(
                &grant_id,
                "admin revoke",
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap();
        assert_eq!(
            supervisor
                .await_and_verify_first_request_witness(&client2, &b_rev, started_at)
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        shutdown1.cancel();
        shutdown2.cancel();

        // 2. Concurrent race controls (R2):
        //    (a) Hold A's witness.ack (both old-success AND old-error), complete B's rebind +
        //        current ACK (same-epoch/new-instance AND new-epoch variants), release A, prove B
        //        remains Verified and unquarantined.
        //    (b) Hold A's retire_route, complete B's rebind + current ACK, release A, prove B is
        //        NOT terminally retired!
        for (old_ack_err, same_epoch_new_instance) in [
            (None, true),
            (
                Some(ProxyControlRefusalCode::ProxyRouteUnenforceable),
                false,
            ),
        ] {
            let gid = new_proxy_opaque_id();
            let digest = sha256_hex(b"manifest-race");
            let inst_a = new_proxy_opaque_id();
            let clk = Arc::new(AtomicU64::new(1_700_000_100_000));
            let (st, ep_a) = setup_store_with_grant(&gid, &digest).await;
            let m_a = Arc::new(MockPluginBehavior::new(
                gid.clone(),
                digest.clone(),
                inst_a.clone(),
                clk.clone(),
            ));
            let (ep_url_a, stop_a) = spawn_http_mock_server(m_a.clone()).await;
            let cl_a = make_client(&gid, &digest, ep_url_a, ep_a, &clk);
            let sup = make_supervisor(st.clone(), &clk);

            let tok = new_proxy_route_token();
            let w_race = sample_birth_witness(9200, "thr_race");
            let mut prep = sup
                .prepare_and_launch(
                    &cl_a,
                    LaunchProxyRouteParams {
                        agent_id: "a_race".into(),
                        session_id: "s_race".into(),
                        runtime_id: "rt_race".into(),
                        incarnation: 1,
                        launch_generation: 1,
                        harness: ProxyHarness::Codex,
                        ownership_revision: None,
                        binding_id: None,
                        route_token: Some(tok.clone()),
                        route_token_path: None,
                    },
                )
                .await
                .unwrap();
            let bid = prep.binding.binding_id.clone();
            sup.commit_materialized_binding(&mut prep.guard, w_race.clone())
                .await
                .unwrap();

            // Hold A inside witness.ack.
            let (gate_ack, ack_entered, ack_release) = HoldGate::new(old_ack_err);
            *m_a.ack_gate.lock().unwrap() = Some(gate_ack);
            *m_a.next_witness.lock().unwrap() = Some(ControlWitness {
                witness_id: new_proxy_opaque_id(),
                binding_id: bid.clone(),
                native_instance_digest: native_birth_witness_digest(&w_race).unwrap(),
                request_id: new_proxy_opaque_id(),
                payload_digest: sha256_hex(b"race-a"),
                observed_at_ms: clk.load(Ordering::SeqCst),
            });
            let sup_a = sup.clone();
            let cl_a_bg = cl_a.clone();
            let bid_a = bid.clone();
            let t0 = clk.load(Ordering::SeqCst) as i64;
            let task_a = tokio::spawn(async move {
                sup_a
                    .await_and_verify_first_request_witness(&cl_a_bg, &bid_a, t0)
                    .await
            });
            ack_entered.await.unwrap();

            // While A is parked on witness.ack, B wins rebind + current witness.ack.
            let ep_b = if same_epoch_new_instance {
                ep_a
            } else {
                DaemonState::new(&st)
                    .advance_core_epoch(clk.load(Ordering::SeqCst) as i64)
                    .await
                    .unwrap()
            };
            let inst_b = new_proxy_opaque_id();
            let m_b = Arc::new(MockPluginBehavior::new(
                gid.clone(),
                digest.clone(),
                inst_b.clone(),
                clk.clone(),
            ));
            m_b.core_epoch.store(ep_b, Ordering::SeqCst);
            let (ep_url_b, stop_b) = spawn_http_mock_server(m_b.clone()).await;
            let cl_b = make_client(&gid, &digest, ep_url_b, ep_b, &clk);
            sup.rebind_route(
                &cl_b,
                RebindProxyRouteParams {
                    binding_id: bid.clone(),
                    observed_witness: w_race.clone(),
                    route_token: tok.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
            let b_wit_id = new_proxy_opaque_id();
            *m_b.next_witness.lock().unwrap() = Some(ControlWitness {
                witness_id: b_wit_id.clone(),
                binding_id: bid.clone(),
                native_instance_digest: native_birth_witness_digest(&w_race).unwrap(),
                request_id: new_proxy_opaque_id(),
                payload_digest: sha256_hex(b"race-b"),
                observed_at_ms: clk.load(Ordering::SeqCst),
            });
            let b_verified = sup
                .await_and_verify_first_request_witness(&cl_b, &bid, t0 + 10)
                .await
                .unwrap();
            assert_eq!(b_verified.control_claim.plugin_instance_id, inst_b);
            assert_eq!(b_verified.control_claim.ownership_revision, 2);

            // Release A's old ACK (success or failure); A must fail and B must remain Verified!
            let _ = ack_release.send(());
            assert!(task_a.await.unwrap().is_err());

            let after_ack = ProxyState::new(&st)
                .get_binding(&bid)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after_ack.control_claim.plugin_instance_id, inst_b);
            assert_eq!(after_ack.control_claim.ownership_revision, 2);
            assert!(matches!(
                after_ack.witness,
                FirstRequestWitnessState::Verified {
                    ref operation_id, ..
                } if operation_id == &b_wit_id
            ));

            // Hold old retire_route (owned by cl_b, rev 2) while C rebinds to rev 3!
            let (gate_retire, ret_entered, ret_release) = HoldGate::new(None);
            *m_b.retire_gate.lock().unwrap() = Some(gate_retire);
            let sup_ret = sup.clone();
            let cl_b_bg = cl_b.clone();
            let bid_ret = bid.clone();
            let ret_task = tokio::spawn(async move {
                sup_ret
                    .retire_route(&cl_b_bg, &bid_ret, ControlRetireReason::Crash)
                    .await
            });
            ret_entered.await.unwrap();

            let ep_c = DaemonState::new(&st)
                .advance_core_epoch((clk.load(Ordering::SeqCst) + 50) as i64)
                .await
                .unwrap();
            let inst_c = new_proxy_opaque_id();
            let m_c = Arc::new(MockPluginBehavior::new(
                gid.clone(),
                digest.clone(),
                inst_c.clone(),
                clk.clone(),
            ));
            m_c.core_epoch.store(ep_c, Ordering::SeqCst);
            let (ep_url_c, stop_c) = spawn_http_mock_server(m_c.clone()).await;
            let cl_c = make_client(&gid, &digest, ep_url_c, ep_c, &clk);
            sup.rebind_route(
                &cl_c,
                RebindProxyRouteParams {
                    binding_id: bid.clone(),
                    observed_witness: w_race,
                    route_token: tok,
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();

            // Release stale retire_route; it MUST fail CAS and leave C non-retired!
            let _ = ret_release.send(());
            assert!(ret_task.await.unwrap().is_err());
            let after_retire = ProxyState::new(&st)
                .get_binding(&bid)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                after_retire.reservation,
                ReservationState::Materialized(_)
            ));
            assert_eq!(after_retire.control_claim.ownership_revision, 3);
            assert_eq!(after_retire.control_claim.plugin_instance_id, inst_c);

            // Stale armed guard capturing rev 1 cannot retire winning rev 3!
            let stale_clk = clk.clone();
            let mut stale_guard = IssuedProxyRouteGuard::arm(
                st.clone(),
                cl_a.clone(),
                bid.clone(),
                nexus_store::repos::proxy_state::ExpectedControlClaim {
                    grant_id: gid.clone(),
                    manifest_digest: digest.clone(),
                    core_epoch: ep_a,
                    plugin_instance_id: inst_a.clone(),
                    ownership_revision: 1,
                },
                Arc::new(move || stale_clk.load(Ordering::SeqCst)),
            );
            stale_guard.retire_now(ControlRetireReason::Crash).await;
            let after_stale_guard = ProxyState::new(&st)
                .get_binding(&bid)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                after_stale_guard.reservation,
                ReservationState::Materialized(_)
            ));
            assert_eq!(after_stale_guard.control_claim.ownership_revision, 3);

            stop_a.cancel();
            stop_b.cancel();
            stop_c.cancel();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn witness_ack_held_across_deadline_refuses_and_quarantines_without_backdating() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        // Part A: ACK held across deadline must refuse, never backdate to deadline_ms, and
        // quarantine with recoverable_attempt_timeout = true.
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r3");
        let inst_id = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_200_000));
        let (store, epoch) = setup_store_with_grant(&grant_id, &manifest_digest).await;
        let mock = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_id.clone(),
            clock.clone(),
        ));
        let (endpoint, shutdown) = spawn_http_mock_server(mock.clone()).await;
        let client = make_client(&grant_id, &manifest_digest, endpoint, epoch, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        let w = sample_birth_witness(9300, "thr_r3");
        let mut p = supervisor
            .prepare_and_launch(
                &client,
                LaunchProxyRouteParams {
                    agent_id: "a_r3".into(),
                    session_id: "s_r3".into(),
                    runtime_id: "rt_r3".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: None,
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let bid = p.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p.guard, w.clone())
            .await
            .unwrap();

        let (gate_ack, ack_entered, ack_release) = HoldGate::new(None);
        *mock.ack_gate.lock().unwrap() = Some(gate_ack);
        *mock.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: bid.clone(),
            native_instance_digest: native_birth_witness_digest(&w).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"r3-late"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });

        let started_at = clock.load(Ordering::SeqCst) as i64;
        let sup_bg = supervisor.clone();
        let cl_bg = client.clone();
        let bid_bg = bid.clone();
        let waiter = tokio::spawn(async move {
            sup_bg
                .await_and_verify_first_request_witness(&cl_bg, &bid_bg, started_at)
                .await
        });
        ack_entered.await.unwrap();

        // Advance clock past the 15s witness deadline while witness.ack is in flight!
        clock.fetch_add(16_000, Ordering::SeqCst);
        let _ = ack_release.send(());

        let err = waiter.await.unwrap().unwrap_err();
        assert_eq!(err.code, ProxyErrorCode::ProxyRouteUnenforceable);
        let row = ProxyState::new(&store)
            .get_binding(&bid)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            row.witness,
            FirstRequestWitnessState::QuarantinedUnenforceable {
                recoverable_attempt_timeout: true,
                ..
            }
        ));
        // Subsequent gate call MUST fail, never see a backdated Verified.
        assert_eq!(
            supervisor
                .await_and_verify_first_request_witness(&client, &bid, started_at)
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        // Part B: If a new owner B wins during A's held-across-deadline ACK, releasing A's late
        // ACK must fail for A and MUST NOT quarantine B!
        let epoch2 = DaemonState::new(&store)
            .advance_core_epoch(clock.load(Ordering::SeqCst) as i64)
            .await
            .unwrap();
        let inst2 = new_proxy_opaque_id();
        let mock2 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst2.clone(),
            clock.clone(),
        ));
        mock2.core_epoch.store(epoch2, Ordering::SeqCst);
        let (ep2, shutdown2) = spawn_http_mock_server(mock2.clone()).await;
        let client2 = make_client(&grant_id, &manifest_digest, ep2, epoch2, &clock);

        let tok_b = new_proxy_route_token();
        let w_b = sample_birth_witness(9301, "thr_r3_b");
        let mut p_b = supervisor
            .prepare_and_launch(
                &client2,
                LaunchProxyRouteParams {
                    agent_id: "a_r3b".into(),
                    session_id: "s_r3b".into(),
                    runtime_id: "rt_r3b".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok_b.clone()),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let bid_b = p_b.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p_b.guard, w_b.clone())
            .await
            .unwrap();

        let (gate_a2, a2_entered, a2_release) = HoldGate::new(None);
        *mock2.ack_gate.lock().unwrap() = Some(gate_a2);
        *mock2.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: bid_b.clone(),
            native_instance_digest: native_birth_witness_digest(&w_b).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"r3-race"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let started_b1 = clock.load(Ordering::SeqCst) as i64;
        let sup_b1 = supervisor.clone();
        let cl_b1 = client2.clone();
        let bid_b1 = bid_b.clone();
        let task_b1 = tokio::spawn(async move {
            sup_b1
                .await_and_verify_first_request_witness(&cl_b1, &bid_b1, started_b1)
                .await
        });
        a2_entered.await.unwrap();

        // Advance clock past A2's deadline, then have new owner B3 rebind and verify in-deadline!
        clock.fetch_add(16_000, Ordering::SeqCst);
        let epoch3 = DaemonState::new(&store)
            .advance_core_epoch(clock.load(Ordering::SeqCst) as i64)
            .await
            .unwrap();
        let inst3 = new_proxy_opaque_id();
        let mock3 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst3.clone(),
            clock.clone(),
        ));
        mock3.core_epoch.store(epoch3, Ordering::SeqCst);
        let (ep3, shutdown3) = spawn_http_mock_server(mock3.clone()).await;
        let client3 = make_client(&grant_id, &manifest_digest, ep3, epoch3, &clock);
        supervisor
            .rebind_route(
                &client3,
                RebindProxyRouteParams {
                    binding_id: bid_b.clone(),
                    observed_witness: w_b.clone(),
                    route_token: tok_b,
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        let b3_wit = new_proxy_opaque_id();
        *mock3.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: b3_wit.clone(),
            binding_id: bid_b.clone(),
            native_instance_digest: native_birth_witness_digest(&w_b).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"r3-winner"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let started_b3 = clock.load(Ordering::SeqCst) as i64;
        supervisor
            .await_and_verify_first_request_witness(&client3, &bid_b, started_b3)
            .await
            .unwrap();

        let _ = a2_release.send(());
        assert!(task_b1.await.unwrap().is_err());

        let winner_row = ProxyState::new(&store)
            .get_binding(&bid_b)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(winner_row.control_claim.plugin_instance_id, inst3);
        assert!(matches!(
            winner_row.witness,
            FirstRequestWitnessState::Verified {
                ref operation_id, ..
            } if operation_id == &b3_wit
        ));

        shutdown.cancel();
        shutdown2.cancel();
        shutdown3.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn recoverable_witness_timeout_rebinds_and_recovers_with_fresh_witness() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r5");
        let inst1 = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_300_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;
        let mock1 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst1.clone(),
            clock.clone(),
        ));
        let (ep1, shutdown1) = spawn_http_mock_server(mock1.clone()).await;
        let client1 = make_client(&grant_id, &manifest_digest, ep1, epoch1, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        let tok = new_proxy_route_token();
        let w = sample_birth_witness(9500, "thr_r5");
        let mut p = supervisor
            .prepare_and_launch(
                &client1,
                LaunchProxyRouteParams {
                    agent_id: "a_r5".into(),
                    session_id: "s_r5".into(),
                    runtime_id: "rt_r5".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok.clone()),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let bid = p.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p.guard, w.clone())
            .await
            .unwrap();

        // Simulate Core/control outage across the 15s witness deadline -> recoverable quarantine.
        let started_1 = clock.load(Ordering::SeqCst) as i64;
        mock1.witness_clock_step_ms.store(5_500, Ordering::SeqCst);
        let miss_err = supervisor
            .await_and_verify_first_request_witness(&client1, &bid, started_1)
            .await
            .unwrap_err();
        assert_eq!(miss_err.code, ProxyErrorCode::ProxyRouteUnenforceable);
        mock1.witness_clock_step_ms.store(0, Ordering::SeqCst);

        // New Core epoch + new plugin instance recovers exact same-native/same-token binding.
        let epoch2 = DaemonState::new(&store)
            .advance_core_epoch(clock.load(Ordering::SeqCst) as i64)
            .await
            .unwrap();
        let inst2 = new_proxy_opaque_id();
        let mock2 = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst2.clone(),
            clock.clone(),
        ));
        mock2.core_epoch.store(epoch2, Ordering::SeqCst);
        let (ep2, shutdown2) = spawn_http_mock_server(mock2.clone()).await;
        let client2 = make_client(&grant_id, &manifest_digest, ep2, epoch2, &clock);

        // Changed native witness MUST still be refused.
        let mut bad_w = w.clone();
        bad_w.start_time_ticks += 1;
        assert_eq!(
            supervisor
                .rebind_route(
                    &client2,
                    RebindProxyRouteParams {
                        binding_id: bid.clone(),
                        observed_witness: bad_w,
                        route_token: tok.clone(),
                        incarnation: 1,
                        harness: ProxyHarness::Codex,
                    },
                )
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        let rebound = supervisor
            .rebind_route(
                &client2,
                RebindProxyRouteParams {
                    binding_id: bid.clone(),
                    observed_witness: w.clone(),
                    route_token: tok.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            rebound.witness,
            FirstRequestWitnessState::Pending {
                activity_started_at_ms: None,
                deadline_ms: None,
            }
        );
        supervisor
            .recover_lease_after_rebind(&client2, &bid)
            .await
            .unwrap();

        // Fresh witness on recovered claim succeeds cleanly.
        let fresh_wit = new_proxy_opaque_id();
        *mock2.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: fresh_wit.clone(),
            binding_id: bid.clone(),
            native_instance_digest: native_birth_witness_digest(&w).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"r5-recovered"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let verified = supervisor
            .await_and_verify_first_request_witness(
                &client2,
                &bid,
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap();
        assert!(matches!(
            verified.witness,
            FirstRequestWitnessState::Verified {
                ref operation_id, ..
            } if operation_id == &fresh_wit
        ));

        // Permanent mismatch quarantine and terminal retirement stay unrecoverable.
        supervisor
            .quarantine_binding(
                &bid,
                "permanent configuration fault",
                clock.load(Ordering::SeqCst) as i64,
            )
            .await
            .unwrap();
        assert_eq!(
            supervisor
                .rebind_route(
                    &client2,
                    RebindProxyRouteParams {
                        binding_id: bid.clone(),
                        observed_witness: w.clone(),
                        route_token: tok.clone(),
                        incarnation: 1,
                        harness: ProxyHarness::Codex,
                    },
                )
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        supervisor
            .retire_route(&client2, &bid, ControlRetireReason::Exit)
            .await
            .unwrap();
        assert_eq!(
            supervisor
                .rebind_route(
                    &client2,
                    RebindProxyRouteParams {
                        binding_id: bid,
                        observed_witness: w,
                        route_token: tok,
                        incarnation: 1,
                        harness: ProxyHarness::Codex,
                    },
                )
                .await
                .unwrap_err()
                .code,
            ProxyErrorCode::ProxyRouteUnenforceable
        );

        shutdown1.cancel();
        shutdown2.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn epoch_advance_before_rebind_rejects_held_cleanup_and_drop_before_b_rebinds() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        for held_retire_err in [None, Some(ProxyControlRefusalCode::ProxyRouteUnknown)] {
            let grant_id = new_proxy_opaque_id();
            let manifest_digest = sha256_hex(b"manifest-r3-s1");
            let inst1 = new_proxy_opaque_id();
            let clock = Arc::new(AtomicU64::new(1_700_000_400_000));
            let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;
            let mock1 = Arc::new(MockPluginBehavior::new(
                grant_id.clone(),
                manifest_digest.clone(),
                inst1.clone(),
                clock.clone(),
            ));
            let (ep1, shutdown1) = spawn_http_mock_server(mock1.clone()).await;
            let client1 = make_client(&grant_id, &manifest_digest, ep1, epoch1, &clock);
            let supervisor = make_supervisor(store.clone(), &clock);

            // Valid current-epoch failed-launch cleanup (before ACK) MUST still succeed cleanly.
            let tok_fail = new_proxy_route_token();
            let mut fail_launch = supervisor
                .prepare_and_launch(
                    &client1,
                    LaunchProxyRouteParams {
                        agent_id: "a_fail".into(),
                        session_id: "s_fail".into(),
                        runtime_id: "rt_fail".into(),
                        incarnation: 1,
                        launch_generation: 1,
                        harness: ProxyHarness::Codex,
                        ownership_revision: None,
                        binding_id: None,
                        route_token: Some(tok_fail),
                        route_token_path: None,
                    },
                )
                .await
                .unwrap();
            let fail_bid = fail_launch.binding.binding_id.clone();
            fail_launch
                .guard
                .retire_now(ControlRetireReason::Crash)
                .await;
            assert!(matches!(
                ProxyState::new(&store)
                    .get_binding(&fail_bid)
                    .await
                    .unwrap()
                    .unwrap()
                    .reservation,
                ReservationState::TerminallyRetired { .. }
            ));

            // Launch + materialize live binding on epoch 1, plus arm a Drop guard holding epoch-1 claim
            // and insert a pending harness intent targeting (a_s1, s_s1).
            let tok = new_proxy_route_token();
            let w = sample_birth_witness(9600, "thr_s1");
            let mut p = supervisor
                .prepare_and_launch(
                    &client1,
                    LaunchProxyRouteParams {
                        agent_id: "a_s1".into(),
                        session_id: "s_s1".into(),
                        runtime_id: "rt_s1".into(),
                        incarnation: 1,
                        launch_generation: 1,
                        harness: ProxyHarness::Codex,
                        ownership_revision: None,
                        binding_id: None,
                        route_token: Some(tok.clone()),
                        route_token_path: None,
                    },
                )
                .await
                .unwrap();
            let bid = p.binding.binding_id.clone();
            let old_claim = p.binding.control_claim_fence();
            supervisor
                .commit_materialized_binding(&mut p.guard, w.clone())
                .await
                .unwrap();

            let intents = CommandIntents::new(&store);
            intents
                .insert_pending(NewCommandIntent {
                    command_id: "cmd_s1_keep".to_string(),
                    kind: nexus_store::command_kinds::harness::PROMPT.to_string(),
                    project: "default".to_string(),
                    caller_name: "operator".to_string(),
                    caller_session_id: Some("s_operator".to_string()),
                    caller_agent_id: None,
                    caller_runtime_id: Some("s_operator".to_string()),
                    caller_client_key: None,
                    caller_principal_id: None,
                    caller_kind: Some("local.human".to_string()),
                    caller_tier: None,
                    idempotency_key: None,
                    request_json: json!({
                        "agentId": "a_s1",
                        "expectedSessionId": "s_s1",
                        "text": "survive obsolete cleanup"
                    })
                    .to_string(),
                    created_at: clock.load(Ordering::SeqCst) as i64,
                })
                .await
                .unwrap();

            // Hold old A retire_route before epoch advances and BEFORE B rebinds.
            let (gate_retire, ret_entered, ret_release) = HoldGate::new(held_retire_err);
            *mock1.retire_gate.lock().unwrap() = Some(gate_retire);
            let sup_ret = supervisor.clone();
            let cl_ret = client1.clone();
            let bid_ret = bid.clone();
            let ret_task = tokio::spawn(async move {
                sup_ret
                    .retire_route(&cl_ret, &bid_ret, ControlRetireReason::Crash)
                    .await
            });
            ret_entered.await.unwrap();

            // Advance Core epoch 1 -> 2 BEFORE B rebinds the still-epoch-1 row!
            let epoch2 = DaemonState::new(&store)
                .advance_core_epoch((clock.load(Ordering::SeqCst) + 10) as i64)
                .await
                .unwrap();

            // Drop an old epoch-1 guard while row is still epoch 1 (before B rebinds).
            let clk_drop = clock.clone();
            let old_drop_guard = IssuedProxyRouteGuard::arm(
                store.clone(),
                client1.clone(),
                bid.clone(),
                old_claim.clone(),
                Arc::new(move || clk_drop.load(Ordering::SeqCst)),
            );
            drop(old_drop_guard);
            tokio::task::yield_now().await;

            // Release held retire_route and attempt obsolete quarantine_binding_for_claim.
            let _ = ret_release.send(());
            assert!(ret_task.await.unwrap().is_err());
            assert!(supervisor
                .quarantine_binding_for_claim(
                    &bid,
                    &old_claim,
                    "obsolete epoch-1 quarantine",
                    clock.load(Ordering::SeqCst) as i64,
                    false,
                )
                .await
                .is_err());

            // Row MUST still be Materialized (unretired, unquarantined) and pending intent uncancelled.
            let row_mid = ProxyState::new(&store)
                .get_binding(&bid)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                row_mid.reservation,
                ReservationState::Materialized(_)
            ));
            assert!(matches!(
                row_mid.witness,
                FirstRequestWitnessState::Pending { .. }
            ));
            assert_eq!(
                intents.get("cmd_s1_keep").await.unwrap().unwrap().status,
                "pending"
            );

            // Same-native B on epoch 2 rebinds cleanly!
            let inst2 = new_proxy_opaque_id();
            let mock2 = Arc::new(MockPluginBehavior::new(
                grant_id.clone(),
                manifest_digest.clone(),
                inst2.clone(),
                clock.clone(),
            ));
            mock2.core_epoch.store(epoch2, Ordering::SeqCst);
            let (ep2, shutdown2) = spawn_http_mock_server(mock2.clone()).await;
            let client2 = make_client(&grant_id, &manifest_digest, ep2, epoch2, &clock);
            let rebound = supervisor
                .rebind_route(
                    &client2,
                    RebindProxyRouteParams {
                        binding_id: bid.clone(),
                        observed_witness: w.clone(),
                        route_token: tok,
                        incarnation: 1,
                        harness: ProxyHarness::Codex,
                    },
                )
                .await
                .unwrap();
            assert_eq!(rebound.control_claim.core_epoch, epoch2);
            assert_eq!(rebound.control_claim.plugin_instance_id, inst2);

            shutdown1.cancel();
            shutdown2.cancel();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn retained_verified_fast_paths_reject_concurrent_same_epoch_rebind() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r3-verified");
        let inst_a = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_500_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;
        let mock_a = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_a.clone(),
            clock.clone(),
        ));
        let (ep_a, shutdown_a) = spawn_http_mock_server(mock_a.clone()).await;
        let client_a = make_client(&grant_id, &manifest_digest, ep_a, epoch1, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        // 1. Retained-Verified fast-path (:1047): A reads Verified binding, pauses before returning;
        //    B rebinds the SAME durable epoch to inst_b/rev2. Resumed A MUST refuse!
        let tok1 = new_proxy_route_token();
        let w1 = sample_birth_witness(9700, "thr_v1");
        let mut p1 = supervisor
            .prepare_and_launch(
                &client_a,
                LaunchProxyRouteParams {
                    agent_id: "a_v1".into(),
                    session_id: "s_v1".into(),
                    runtime_id: "rt_v1".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok1.clone()),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let bid1 = p1.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p1.guard, w1.clone())
            .await
            .unwrap();

        *mock_a.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: bid1.clone(),
            native_instance_digest: native_birth_witness_digest(&w1).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"v1-init"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        let t0 = clock.load(Ordering::SeqCst) as i64;
        supervisor
            .await_and_verify_first_request_witness(&client_a, &bid1, t0)
            .await
            .unwrap();

        let (entered1_tx, entered1_rx) = oneshot::channel();
        let (release1_tx, release1_rx) = oneshot::channel();
        let sup1 = supervisor.clone();
        let cl1 = client_a.clone();
        let bid1_bg = bid1.clone();
        let task_a1 = tokio::spawn(async move {
            sup1.await_and_verify_first_request_witness_paused_on_retained_verified_for_test(
                &cl1,
                &bid1_bg,
                t0,
                entered1_tx,
                release1_rx,
            )
            .await
        });
        entered1_rx.await.unwrap();

        let inst_b = new_proxy_opaque_id();
        let mock_b = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_b.clone(),
            clock.clone(),
        ));
        mock_b.core_epoch.store(epoch1, Ordering::SeqCst);
        let (ep_b, shutdown_b) = spawn_http_mock_server(mock_b.clone()).await;
        let client_b = make_client(&grant_id, &manifest_digest, ep_b, epoch1, &clock);
        supervisor
            .rebind_route(
                &client_b,
                RebindProxyRouteParams {
                    binding_id: bid1.clone(),
                    observed_witness: w1.clone(),
                    route_token: tok1.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        supervisor
            .recover_lease_after_rebind(&client_b, &bid1)
            .await
            .unwrap();

        let _ = release1_tx.send(());
        assert_eq!(
            task_a1.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyUnavailable
        );
        // Current owner B passes cleanly.
        let b_ok = supervisor
            .await_and_verify_first_request_witness(&client_b, &bid1, t0)
            .await
            .unwrap();
        assert_eq!(b_ok.control_claim.plugin_instance_id, inst_b);
        assert_eq!(b_ok.control_claim.ownership_revision, 2);

        // 2. Armed-Verified fast-path (:1082): binding transitions Pending -> Verified under inst_a
        //    so mark_first_request_activity_started returns Verified; A pauses before returning;
        //    B rebinds the SAME durable epoch to inst_b/rev2. Resumed A MUST refuse!
        let tok2 = new_proxy_route_token();
        let w2 = sample_birth_witness(9701, "thr_v2");
        let mut p2 = supervisor
            .prepare_and_launch(
                &client_a,
                LaunchProxyRouteParams {
                    agent_id: "a_v2".into(),
                    session_id: "s_v2".into(),
                    runtime_id: "rt_v2".into(),
                    incarnation: 1,
                    launch_generation: 1,
                    harness: ProxyHarness::Codex,
                    ownership_revision: None,
                    binding_id: None,
                    route_token: Some(tok2.clone()),
                    route_token_path: None,
                },
            )
            .await
            .unwrap();
        let bid2 = p2.binding.binding_id.clone();
        supervisor
            .commit_materialized_binding(&mut p2.guard, w2.clone())
            .await
            .unwrap();

        let (before_arm_entered_tx, before_arm_entered_rx) = oneshot::channel();
        let (before_arm_release_tx, before_arm_release_rx) = oneshot::channel();
        let (armed_entered_tx, armed_entered_rx) = oneshot::channel();
        let (armed_release_tx, armed_release_rx) = oneshot::channel();
        let sup2 = supervisor.clone();
        let cl2 = client_a.clone();
        let bid2_bg = bid2.clone();
        let task_a2 = tokio::spawn(async move {
            sup2.await_and_verify_first_request_witness_paused_on_armed_verified_for_test(
                &cl2,
                &bid2_bg,
                t0,
                before_arm_entered_tx,
                before_arm_release_rx,
                armed_entered_tx,
                armed_release_rx,
            )
            .await
        });
        before_arm_entered_rx.await.unwrap();

        // While task_a2 saw Pending and is paused before mark_first_request_activity_started,
        // same owner client_a verifies bid2 so mark_first_request_activity_started returns Verified.
        *mock_a.next_witness.lock().unwrap() = Some(ControlWitness {
            witness_id: new_proxy_opaque_id(),
            binding_id: bid2.clone(),
            native_instance_digest: native_birth_witness_digest(&w2).unwrap(),
            request_id: new_proxy_opaque_id(),
            payload_digest: sha256_hex(b"v2-init"),
            observed_at_ms: clock.load(Ordering::SeqCst),
        });
        supervisor
            .await_and_verify_first_request_witness(&client_a, &bid2, t0)
            .await
            .unwrap();

        let _ = before_arm_release_tx.send(());
        armed_entered_rx.await.unwrap();

        // Now task_a2 is paused at the armed-Verified return (:1082). B rebinds same durable epoch!
        supervisor
            .rebind_route(
                &client_b,
                RebindProxyRouteParams {
                    binding_id: bid2.clone(),
                    observed_witness: w2.clone(),
                    route_token: tok2.clone(),
                    incarnation: 1,
                    harness: ProxyHarness::Codex,
                },
            )
            .await
            .unwrap();
        supervisor
            .recover_lease_after_rebind(&client_b, &bid2)
            .await
            .unwrap();

        let _ = armed_release_tx.send(());
        assert_eq!(
            task_a2.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyUnavailable
        );
        let b2_ok = supervisor
            .await_and_verify_first_request_witness(&client_b, &bid2, t0)
            .await
            .unwrap();
        assert_eq!(b2_ok.control_claim.plugin_instance_id, inst_b);
        assert_eq!(b2_ok.control_claim.ownership_revision, 2);

        shutdown_a.cancel();
        shutdown_b.cancel();
    })
    .await
    .unwrap();
}

async fn launch_and_materialize_clock_test_binding(
    supervisor: &ProxySupervisor,
    client: &ControlClient,
    tag: &str,
    pid: u32,
) -> (String, NativeBirthWitness) {
    let witness = sample_birth_witness(pid, &format!("thr_{tag}"));
    let mut prep = supervisor
        .prepare_and_launch(
            client,
            LaunchProxyRouteParams {
                agent_id: format!("a_{tag}"),
                session_id: format!("s_{tag}"),
                runtime_id: format!("rt_{tag}"),
                incarnation: 1,
                launch_generation: 1,
                harness: ProxyHarness::Codex,
                ownership_revision: None,
                binding_id: None,
                route_token: Some(new_proxy_route_token()),
                route_token_path: None,
            },
        )
        .await
        .unwrap();
    let binding_id = prep.binding.binding_id.clone();
    supervisor
        .commit_materialized_binding(&mut prep.guard, witness.clone())
        .await
        .unwrap();
    (binding_id, witness)
}

async fn verify_witness_via_mock(
    supervisor: &ProxySupervisor,
    client: &ControlClient,
    mock: &MockPluginBehavior,
    clock: &AtomicU64,
    binding_id: &str,
    witness: &NativeBirthWitness,
    payload_tag: &[u8],
    activity_started_at_ms: i64,
) -> nexus_store::repos::proxy_state::ProxyRouteBinding {
    *mock.next_witness.lock().unwrap() = Some(ControlWitness {
        witness_id: new_proxy_opaque_id(),
        binding_id: binding_id.to_string(),
        native_instance_digest: native_birth_witness_digest(witness).unwrap(),
        request_id: new_proxy_opaque_id(),
        payload_digest: sha256_hex(payload_tag),
        observed_at_ms: clock.load(Ordering::SeqCst),
    });
    supervisor
        .await_and_verify_first_request_witness(client, binding_id, activity_started_at_ms)
        .await
        .unwrap()
}

#[tokio::test]
async fn retained_verified_fast_path_evaluates_lease_under_held_writer_and_before_return() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r4-retained-clock");
        let inst_a = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_600_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;
        let mock_a = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_a.clone(),
            clock.clone(),
        ));
        let (ep_a, shutdown_a) = spawn_http_mock_server(mock_a.clone()).await;
        let client_a = make_client(&grant_id, &manifest_digest, ep_a, epoch1, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        // 1. Held identity writer expires lease while verify_coherent_retained_witness_admission
        //    waits on begin_identity_write_txn (no rebind): MUST return ProxyRouteExpired.
        let t0 = clock.load(Ordering::SeqCst) as i64;
        let (bid1, w1) =
            launch_and_materialize_clock_test_binding(&supervisor, &client_a, "rc1", 9800).await;
        let verified1 = verify_witness_via_mock(
            &supervisor,
            &client_a,
            &mock_a,
            &clock,
            &bid1,
            &w1,
            b"rc1-init",
            t0,
        )
        .await;
        let expires_at1 = verified1.lease.expires_at_ms;

        let (entered1_tx, entered1_rx) = oneshot::channel();
        let (release1_tx, release1_rx) = oneshot::channel();
        let sup1 = supervisor.clone();
        let cl1 = client_a.clone();
        let bid1_bg = bid1.clone();
        let task_neg = tokio::spawn(async move {
            sup1.await_and_verify_first_request_witness_paused_on_retained_verified_for_test(
                &cl1,
                &bid1_bg,
                t0,
                entered1_tx,
                release1_rx,
            )
            .await
        });
        entered1_rx.await.unwrap();

        let held_txn_neg = store
            .begin_identity_write_txn("test_hold_retained_neg")
            .await
            .unwrap();
        let _ = release1_tx.send(());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!task_neg.is_finished());
        clock.store(expires_at1 as u64, Ordering::SeqCst);
        held_txn_neg.commit().await.unwrap();
        assert_eq!(
            task_neg.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyRouteExpired
        );

        // 2. Held identity writer where clock stays strictly before expires_at_ms (no rebind):
        //    current-owner positive control returns Ok(Verified).
        clock.store((expires_at1 + 10_000) as u64, Ordering::SeqCst);
        let t1 = clock.load(Ordering::SeqCst) as i64;
        let (bid2, w2) =
            launch_and_materialize_clock_test_binding(&supervisor, &client_a, "rc2", 9801).await;
        let verified2 = verify_witness_via_mock(
            &supervisor,
            &client_a,
            &mock_a,
            &clock,
            &bid2,
            &w2,
            b"rc2-init",
            t1,
        )
        .await;
        let expires_at2 = verified2.lease.expires_at_ms;

        let (entered2_tx, entered2_rx) = oneshot::channel();
        let (release2_tx, release2_rx) = oneshot::channel();
        let sup2 = supervisor.clone();
        let cl2 = client_a.clone();
        let bid2_bg = bid2.clone();
        let task_pos = tokio::spawn(async move {
            sup2.await_and_verify_first_request_witness_paused_on_retained_verified_for_test(
                &cl2,
                &bid2_bg,
                t1,
                entered2_tx,
                release2_rx,
            )
            .await
        });
        entered2_rx.await.unwrap();

        let held_txn_pos = store
            .begin_identity_write_txn("test_hold_retained_pos")
            .await
            .unwrap();
        let _ = release2_tx.send(());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!task_pos.is_finished());
        clock.store((t1 + 2_000) as u64, Ordering::SeqCst);
        held_txn_pos.commit().await.unwrap();
        let ok = task_pos.await.unwrap().unwrap();
        assert_eq!(ok.binding_id, bid2);
        assert_eq!(ok.control_claim.plugin_instance_id, inst_a);

        // 3. Post-commit held return: transaction committed while lease was valid, then clock
        //    expires right before return_now check (no rebind): MUST return ProxyRouteExpired.
        let (post_entered_tx, post_entered_rx) = oneshot::channel();
        let (post_release_tx, post_release_rx) = oneshot::channel();
        let sup3 = supervisor.clone();
        let cl3 = client_a.clone();
        let bid3_bg = bid2.clone();
        let task_post = tokio::spawn(async move {
            sup3.await_and_verify_first_request_witness_paused_after_retained_verified_commit_for_test(
                &cl3,
                &bid3_bg,
                t1,
                post_entered_tx,
                post_release_rx,
            )
            .await
        });
        post_entered_rx.await.unwrap();
        clock.store(expires_at2 as u64, Ordering::SeqCst);
        let _ = post_release_tx.send(());
        assert_eq!(
            task_post.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyRouteExpired
        );

        shutdown_a.cancel();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn armed_verified_fast_path_evaluates_lease_under_held_writer_and_before_return() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let grant_id = new_proxy_opaque_id();
        let manifest_digest = sha256_hex(b"manifest-r4-armed-clock");
        let inst_a = new_proxy_opaque_id();
        let clock = Arc::new(AtomicU64::new(1_700_000_700_000));
        let (store, epoch1) = setup_store_with_grant(&grant_id, &manifest_digest).await;
        let mock_a = Arc::new(MockPluginBehavior::new(
            grant_id.clone(),
            manifest_digest.clone(),
            inst_a.clone(),
            clock.clone(),
        ));
        let (ep_a, shutdown_a) = spawn_http_mock_server(mock_a.clone()).await;
        let client_a = make_client(&grant_id, &manifest_digest, ep_a, epoch1, &clock);
        let supervisor = make_supervisor(store.clone(), &clock);

        // 1. Held identity writer expires lease while armed-Verified fast-path waits on
        //    begin_identity_write_txn (no rebind): MUST return ProxyRouteExpired.
        let t0 = clock.load(Ordering::SeqCst) as i64;
        let (bid1, w1) =
            launch_and_materialize_clock_test_binding(&supervisor, &client_a, "ac1", 9810).await;
        let (before_arm_entered1_tx, before_arm_entered1_rx) = oneshot::channel();
        let (before_arm_release1_tx, before_arm_release1_rx) = oneshot::channel();
        let (armed_entered1_tx, armed_entered1_rx) = oneshot::channel();
        let (armed_release1_tx, armed_release1_rx) = oneshot::channel();
        let sup1 = supervisor.clone();
        let cl1 = client_a.clone();
        let bid1_bg = bid1.clone();
        let task_neg = tokio::spawn(async move {
            sup1.await_and_verify_first_request_witness_paused_on_armed_verified_for_test(
                &cl1,
                &bid1_bg,
                t0,
                before_arm_entered1_tx,
                before_arm_release1_rx,
                armed_entered1_tx,
                armed_release1_rx,
            )
            .await
        });
        before_arm_entered1_rx.await.unwrap();

        let verified1 = verify_witness_via_mock(
            &supervisor,
            &client_a,
            &mock_a,
            &clock,
            &bid1,
            &w1,
            b"ac1-init",
            t0,
        )
        .await;
        let expires_at1 = verified1.lease.expires_at_ms;
        let _ = before_arm_release1_tx.send(());
        armed_entered1_rx.await.unwrap();

        let held_txn_neg = store
            .begin_identity_write_txn("test_hold_armed_neg")
            .await
            .unwrap();
        let _ = armed_release1_tx.send(());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!task_neg.is_finished());
        clock.store(expires_at1 as u64, Ordering::SeqCst);
        held_txn_neg.commit().await.unwrap();
        assert_eq!(
            task_neg.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyRouteExpired
        );

        // 2. Held identity writer where clock stays strictly before expires_at_ms (no rebind):
        //    current-owner positive control returns Ok(Verified).
        clock.store((expires_at1 + 10_000) as u64, Ordering::SeqCst);
        let t1 = clock.load(Ordering::SeqCst) as i64;
        let (bid2, w2) =
            launch_and_materialize_clock_test_binding(&supervisor, &client_a, "ac2", 9811).await;
        let (before_arm_entered2_tx, before_arm_entered2_rx) = oneshot::channel();
        let (before_arm_release2_tx, before_arm_release2_rx) = oneshot::channel();
        let (armed_entered2_tx, armed_entered2_rx) = oneshot::channel();
        let (armed_release2_tx, armed_release2_rx) = oneshot::channel();
        let sup2 = supervisor.clone();
        let cl2 = client_a.clone();
        let bid2_bg = bid2.clone();
        let task_pos = tokio::spawn(async move {
            sup2.await_and_verify_first_request_witness_paused_on_armed_verified_for_test(
                &cl2,
                &bid2_bg,
                t1,
                before_arm_entered2_tx,
                before_arm_release2_rx,
                armed_entered2_tx,
                armed_release2_rx,
            )
            .await
        });
        before_arm_entered2_rx.await.unwrap();

        let verified2 = verify_witness_via_mock(
            &supervisor,
            &client_a,
            &mock_a,
            &clock,
            &bid2,
            &w2,
            b"ac2-init",
            t1,
        )
        .await;
        let expires_at2 = verified2.lease.expires_at_ms;
        let _ = before_arm_release2_tx.send(());
        armed_entered2_rx.await.unwrap();

        let held_txn_pos = store
            .begin_identity_write_txn("test_hold_armed_pos")
            .await
            .unwrap();
        let _ = armed_release2_tx.send(());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!task_pos.is_finished());
        clock.store((t1 + 2_000) as u64, Ordering::SeqCst);
        held_txn_pos.commit().await.unwrap();
        let ok = task_pos.await.unwrap().unwrap();
        assert_eq!(ok.binding_id, bid2);
        assert_eq!(ok.control_claim.plugin_instance_id, inst_a);

        // 3. Post-commit held return on armed-Verified fast-path (no rebind):
        //    MUST return ProxyRouteExpired.
        clock.store((expires_at2 + 10_000) as u64, Ordering::SeqCst);
        let t2 = clock.load(Ordering::SeqCst) as i64;
        let (bid3, w3) =
            launch_and_materialize_clock_test_binding(&supervisor, &client_a, "ac3", 9812).await;
        let (before_arm_entered3_tx, before_arm_entered3_rx) = oneshot::channel();
        let (before_arm_release3_tx, before_arm_release3_rx) = oneshot::channel();
        let (post_entered3_tx, post_entered3_rx) = oneshot::channel();
        let (post_release3_tx, post_release3_rx) = oneshot::channel();
        let sup3 = supervisor.clone();
        let cl3 = client_a.clone();
        let bid3_bg = bid3.clone();
        let task_post = tokio::spawn(async move {
            sup3.await_and_verify_first_request_witness_paused_after_armed_verified_commit_for_test(
                &cl3,
                &bid3_bg,
                t2,
                before_arm_entered3_tx,
                before_arm_release3_rx,
                post_entered3_tx,
                post_release3_rx,
            )
            .await
        });
        before_arm_entered3_rx.await.unwrap();

        let verified3 = verify_witness_via_mock(
            &supervisor,
            &client_a,
            &mock_a,
            &clock,
            &bid3,
            &w3,
            b"ac3-init",
            t2,
        )
        .await;
        let expires_at3 = verified3.lease.expires_at_ms;
        let _ = before_arm_release3_tx.send(());
        post_entered3_rx.await.unwrap();

        clock.store(expires_at3 as u64, Ordering::SeqCst);
        let _ = post_release3_tx.send(());
        assert_eq!(
            task_post.await.unwrap().unwrap_err().code,
            ProxyErrorCode::ProxyRouteExpired
        );

        shutdown_a.cancel();
    })
    .await
    .unwrap();
}
