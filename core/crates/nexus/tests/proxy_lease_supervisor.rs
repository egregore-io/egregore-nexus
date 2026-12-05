//! Integration tests for Nexus Proxy Control v1 Client and Lease/Witness Supervisor
//! (T-1010 Slice 2).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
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
    ControlRetireReason, ControlWitness, ExpectedControlContext, LaunchProxyRouteParams,
    ProxySupervisor, ProxySupervisorConfig, RebindProxyRouteParams, UnsignedControlProof,
    CONTROL_PROOF_HEADER,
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
use tokio::net::{TcpListener, UnixListener};
use tokio_util::sync::CancellationToken;

const TEST_TIMEOUT: Duration = Duration::from_secs(4);
const TEST_KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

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
            ProxyControlOperation::Retire => (
                200,
                json!({
                    "bindingId": verified.payload["bindingId"],
                    "retired": true,
                }),
            ),
            ProxyControlOperation::WitnessNext => {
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
            ProxyControlOperation::WitnessAck => (
                200,
                json!({
                    "bindingId": verified.payload["bindingId"],
                    "witnessId": verified.payload["witnessId"],
                    "acknowledged": true,
                }),
            ),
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
                caller_session_id: Some("s_bad".to_string()),
                caller_agent_id: Some("a_bad".to_string()),
                caller_runtime_id: Some("rt_bad".to_string()),
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("local.human".to_string()),
                caller_tier: None,
                idempotency_key: None,
                request_json: json!({"agentId": "a_bad", "sessionId": "s_bad", "text": "hi"})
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
