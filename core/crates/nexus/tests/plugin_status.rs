//! Reader-only restored projection. Raw store seeding is a disposable test fixture, not a shipped setup path.
//! Repository registration fixtures do not qualify actual operator/standalone setup.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use nexus::daemon::proxy_control::hmac_signing::{
    decode_control_header, MAX_CLOCK_SKEW_MS, MAX_ENVELOPE_LIFETIME_MS,
};
use nexus::daemon::proxy_control::{
    sign_control, ControlDirection, ControlKey, ControlReplayFence, UnsignedControlProof,
    CONTROL_PROOF_HEADER,
};
use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::ProxyControlOperation;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, PluginInterfaceVersion, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::sync::Notify;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    state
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

async fn query(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
) -> nexus_contracts::DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "discovery-test-boot",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "discovery-test-boot".into(),
            request_id: "inspect-plugin".into(),
            caller,
            call: DaemonIpcCall::Query {
                method: "plugin.status".into(),
                params: json!({"pluginId":"egregore.proxy"}),
            },
        },
    )
    .await
}

// Test-only fixture setup uses the base Store connection; the reader exports no writer.
async fn seed_key(state: &AppState, key: &str, value: String) {
    state.store.identity_conn().execute(
        "INSERT INTO daemon_state(key,value,updated_at) VALUES(?1,?2,1000) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        libsql::params![key,value],
    ).await.unwrap();
}
async fn registry(state: &AppState) -> Value {
    let mut rows = state
        .store
        .identity_conn()
        .query(
            "SELECT value FROM daemon_state WHERE key='proxy_grants_state'",
            libsql::params![],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    serde_json::from_str(&row.get::<String>(0).unwrap()).unwrap()
}
async fn seed_registry(state: &AppState, value: Value) {
    seed_key(state, "proxy_grants_state", value.to_string()).await;
}
async fn revoke_fixture(state: &AppState) {
    let mut value = registry(state).await;
    value["grants"][0]["status"] =
        json!({"state":"revoked","reason":"fixture revoke","revoked_at_ms":1002});
    seed_registry(state, value).await;
}
fn grant_fixture(digest: &str, endpoint: String, secret: String) -> Value {
    json!({"grantId":"0123456789abcdef0123456789abcdef","pluginId":"egregore.proxy",
        "manifestDigest":digest,"interfaceVersion":"v1","controlEndpoint":endpoint,
        "modelListener":"http://127.0.0.1:11","capabilities":["model.proxy","health"],
        "protocols":["anthropic.messages","openai.responses"],"controlSecretPath":secret,
        "status":{"state":"active"},"createdAtMs":1000,"updatedAtMs":1000})
}
async fn legacy_grant(state: &AppState) {
    seed_registry(state,json!({"grants":[grant_fixture(&"a".repeat(64),"http://127.0.0.1:9".into(),"/private/not-readable/control.secret".into())]})).await;
}

fn result(response: nexus_contracts::DaemonIpcResponse) -> Value {
    assert!(response.error.is_none(), "{response:?}");
    response.result.expect("typed status response")
}

#[tokio::test]
async fn absent_proxy_is_distinct_from_an_unverified_registered_installation() {
    let state = state().await;
    let absent = result(query(&state, Some(operator())).await);
    assert_eq!(absent["schemaVersion"], 1);
    assert_eq!(absent["pluginId"], "egregore.proxy");
    assert_eq!(absent["state"], "absent");
    assert_eq!(absent["error"]["code"], "proxy_not_installed");

    legacy_grant(&state).await;
    let unavailable = result(query(&state, Some(operator())).await);
    assert_eq!(unavailable["state"], "unavailable");
    assert_eq!(unavailable["error"]["code"], "proxy_unavailable");
    let output = unavailable.to_string();
    assert!(!output.contains("/private"));
    assert!(!output.contains("control.secret"));
    assert!(!output.contains("127.0.0.1"));
    assert!(!output.contains("controlSecretPath"));
}

#[tokio::test]
async fn revoked_registration_is_not_reported_absent_or_ready() {
    let state = state().await;
    legacy_grant(&state).await;
    revoke_fixture(&state).await;
    let value = result(query(&state, Some(operator())).await);
    assert_eq!(value["state"], "unavailable");
    assert_eq!(value["error"]["code"], "proxy_unavailable");
}

#[tokio::test]
async fn possession_of_the_boot_token_does_not_authorize_discovery() {
    let state = state().await;
    assert!(query(&state, None).await.error.is_some());
    let mut unregistered = operator();
    unregistered.kind = Kind::Agent;
    unregistered.tier = Tier::Agent;
    unregistered.session_id = Some("unregistered".into());
    unregistered.runtime_id = Some("unregistered".into());
    unregistered.client_key = Some("made-up-key".into());
    assert!(query(&state, Some(unregistered)).await.error.is_some());
}

// The reduced historical Control v1 codec is exercised over a disposable TCP socket.
// Raw fixture-only registration and epoch seeding do not constitute a production setup path.
struct InstalledFixture {
    _root: tempfile::TempDir,
    artifact: std::path::PathBuf,
    manifest: std::path::PathBuf,
    secret: std::path::PathBuf,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    requests: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for InstalledFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl InstalledFixture {
    async fn new(state: &AppState, held: bool, protocols: Vec<&str>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let home = state.nexus_home_path().to_path_buf();
        std::fs::create_dir_all(&home).unwrap();
        let root = tempfile::tempdir_in(&home).unwrap();
        let root_path = root.path().canonicalize().unwrap();
        let package = root_path.join("package");
        std::fs::create_dir(&package).unwrap();
        let artifact = package.join("index.mjs");
        std::fs::write(&artifact, b"// immutable fixture artifact\n").unwrap();
        let package_json = br#"{"name":"@egregore/nexus-proxy","version":"0.0.0-test","bin":{"nexus-proxy":"index.mjs"}}"#;
        std::fs::write(package.join("package.json"), package_json).unwrap();
        let manifest = json!({
            "pluginInterface":1,"id":"egregore.proxy","package":"@egregore/nexus-proxy",
            "version":"0.0.0-test", "controlEndpoint":{"transport":"http","host":"127.0.0.1","port":port},
            "modelListener":{"scheme":"http","host":"127.0.0.1","port":11},
            "capabilities":["model.proxy","health"],"protocols":["anthropic.messages","openai.responses"]
        });
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        let manifest_path = root_path.join("manifest.json");
        std::fs::write(&manifest_path, &manifest_bytes).unwrap();
        let secret = root_path.join("control.secret");
        let key_hex = "11".repeat(32);
        // STALE HEX64 file fixture: the operator setup contract now provisions exactly raw32.
        std::fs::write(&secret, hex::decode(&key_hex).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&package, std::fs::Permissions::from_mode(0o700)).unwrap();
            for path in [&artifact, &package.join("package.json")] {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
            }
            for path in [&manifest_path, &secret] {
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
        }
        // The positive installation fixture supplies exactly the ownership/path preconditions
        // required of operator registration, independent of the builder's TMPDIR and umask.
        for (path, private) in [
            (&artifact, false),
            (&package.join("package.json"), false),
            (&manifest_path, true),
            (&secret, true),
        ] {
            nexus_common::read_proxy_owned_file(path, 65536, private).expect("valid fixture file");
        }
        let typed_manifest: nexus::daemon::proxy_control::ControlManifest =
            serde_json::from_value(manifest.clone()).unwrap();
        assert_eq!(serde_json::to_value(typed_manifest).unwrap(), manifest);
        let digest = sha256_hex(&manifest_bytes);
        let mut grant_json = grant_fixture(
            &digest,
            format!("http://127.0.0.1:{port}"),
            secret.to_str().unwrap().into(),
        );
        grant_json["installation"] = json!({
            "packageRoot":package,"manifestPath":manifest_path,"packageVersion":"0.0.0-test",
            "files":[
                {"path":"index.mjs","sha256":sha256_hex(b"// immutable fixture artifact\n")},
                {"path":"package.json","sha256":sha256_hex(package_json)}
            ]
        });
        seed_registry(state, json!({"grants":[grant_json]})).await;
        let epoch = 1;
        seed_key(state, "core_epoch", epoch.to_string()).await;
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let requests = Arc::new(AtomicUsize::new(0));
        let (request_count, hit, gate) = (requests.clone(), entered.clone(), release.clone());
        let protocols: Vec<String> = protocols.into_iter().map(str::to_owned).collect();
        let server = tokio::spawn(async move {
            let key = ControlKey::from_hex(&key_hex).unwrap();
            let replay = Arc::new(std::sync::Mutex::new(ControlReplayFence::default()));
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (digest, key, replay, request_count, hit, gate, protocols) = (
                    digest.clone(),
                    key.clone(),
                    replay.clone(),
                    request_count.clone(),
                    hit.clone(),
                    gate.clone(),
                    protocols.clone(),
                );
                let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let (digest, key, replay, request_count, hit, gate, protocols) = (
                        digest.clone(),
                        key.clone(),
                        replay.clone(),
                        request_count.clone(),
                        hit.clone(),
                        gate.clone(),
                        protocols.clone(),
                    );
                    async move {
                        let header = req.headers()[CONTROL_PROOF_HEADER]
                            .to_str()
                            .unwrap()
                            .to_owned();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        let now = nexus::daemon::proxy_control::client::system_clock_ms();
                        // NEEDS REWORK: the reader no longer ships a plugin-server verifier.
                        // Preserve the fake peer's exact request scope/body/time/MAC/replay checks
                        // using canonical decoding/framing/signing primitives, not a second verifier.
                        let proof = decode_control_header(&header).unwrap();
                        assert_eq!(proof.direction, ControlDirection::CoreToPlugin);
                        assert_eq!(proof.grant_id, "0123456789abcdef0123456789abcdef");
                        assert_eq!(proof.manifest_digest, digest);
                        assert_eq!(proof.core_epoch, epoch);
                        assert_eq!(proof.instance_id, None);
                        assert_eq!(proof.status, None);
                        assert_eq!(proof.request_digest, None);
                        assert_eq!(body.as_ref(), b"{}");
                        assert!(proof.issued_at_ms <= now.saturating_add(MAX_CLOCK_SKEW_MS));
                        assert!(
                            proof.expires_at_ms > now
                                && proof.expires_at_ms - proof.issued_at_ms
                                    <= MAX_ENVELOPE_LIFETIME_MS
                        );
                        let verified = sign_control(
                            UnsignedControlProof {
                                plugin_interface: PluginInterfaceVersion::V1,
                                direction: proof.direction,
                                grant_id: proof.grant_id.clone(),
                                manifest_digest: digest.clone(),
                                request_id: proof.request_id.clone(),
                                issued_at_ms: proof.issued_at_ms,
                                expires_at_ms: proof.expires_at_ms,
                                nonce: proof.nonce.clone(),
                                instance_id: None,
                                core_epoch: epoch,
                                operation: ProxyControlOperation::Health,
                                status: None,
                                request_digest: None,
                            },
                            "POST",
                            "/nexus/v1/health",
                            &body,
                            &key,
                        )
                        .unwrap();
                        assert_eq!(verified.proof, proof);
                        assert_eq!(verified.header, header);
                        replay.lock().unwrap().consume(&proof, now).unwrap();
                        request_count.fetch_add(1, Ordering::SeqCst);
                        hit.notify_one();
                        if held {
                            gate.notified().await;
                        }
                        let body = serde_json::to_vec(&json!({"pluginInterface":1,
                            "instanceId":"abcdef0123456789abcdef0123456789","protocols":protocols}))
                        .unwrap();
                        let now = nexus::daemon::proxy_control::client::system_clock_ms();
                        let reply = sign_control(
                            UnsignedControlProof {
                                plugin_interface: PluginInterfaceVersion::V1,
                                direction: ControlDirection::PluginToCore,
                                grant_id: verified.proof.grant_id,
                                manifest_digest: digest,
                                request_id: verified.proof.request_id,
                                issued_at_ms: now,
                                expires_at_ms: now + 10000,
                                nonce: new_proxy_opaque_id(),
                                instance_id: Some("abcdef0123456789abcdef0123456789".into()),
                                core_epoch: epoch,
                                operation: ProxyControlOperation::Health,
                                status: Some(200),
                                request_digest: Some(verified.message_digest),
                            },
                            "POST",
                            "/nexus/v1/health",
                            &body,
                            &key,
                        )
                        .unwrap();
                        Ok::<_, std::convert::Infallible>(
                            hyper::Response::builder()
                                .status(200)
                                .header(CONTROL_PROOF_HEADER, reply.header)
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            }
        });
        Self {
            _root: root,
            artifact,
            manifest: manifest_path,
            secret,
            entered,
            release,
            requests,
            server,
        }
    }
}

#[tokio::test]
async fn ready_requires_exact_artifact_manifest_and_authenticated_health() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["state"], "ready");
    assert_eq!(
        status["health"]["instanceId"],
        "abcdef0123456789abcdef0123456789"
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
    std::fs::write(&fixture.artifact, b"// replaced artifact\n").unwrap();
    assert_eq!(
        result(query(&state, Some(operator())).await)["state"],
        "unavailable"
    );
    assert_eq!(
        fixture.requests.load(Ordering::SeqCst),
        1,
        "bad artifacts must refuse before health"
    );
}

#[tokio::test]
async fn advertised_protocols_must_equal_the_registered_set() {
    let state = state().await;
    let _fixture = InstalledFixture::new(&state, false, vec!["anthropic.messages"]).await;
    assert_eq!(
        result(query(&state, Some(operator())).await)["state"],
        "unavailable"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_shared_secret_file_does_not_authorize_health() {
    use std::os::unix::fs::PermissionsExt;
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::set_permissions(&fixture.secret, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        result(query(&state, Some(operator())).await)["state"],
        "unavailable"
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn delayed_health_cannot_publish_ready_after_revocation_or_epoch_change() {
    for revoke in [true, false] {
        let state = state().await;
        let fixture =
            InstalledFixture::new(&state, true, vec!["anthropic.messages", "openai.responses"])
                .await;
        let pending_state = state.clone();
        let task = tokio::spawn(async move { query(&pending_state, Some(operator())).await });
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            fixture.entered.notified(),
        )
        .await
        .unwrap();
        if revoke {
            revoke_fixture(&state).await;
        } else {
            seed_key(&state, "core_epoch", "2".into()).await;
        }
        fixture.release.notify_one();
        let status = result(task.await.unwrap());
        assert_eq!(status["state"], "unavailable");
    }
}

#[tokio::test]
async fn delayed_health_does_not_survive_an_artifact_replacement() {
    let state = state().await;
    let fixture =
        InstalledFixture::new(&state, true, vec!["anthropic.messages", "openai.responses"]).await;
    let pending_state = state.clone();
    let task = tokio::spawn(async move { query(&pending_state, Some(operator())).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.entered.notified(),
    )
    .await
    .unwrap();
    std::fs::write(&fixture.artifact, b"// artifact changed during health\n").unwrap();
    fixture.release.notify_one();
    assert_eq!(result(task.await.unwrap())["state"], "unavailable");
}

#[tokio::test]
async fn delayed_health_cannot_ignore_a_new_competing_grant() {
    let state = state().await;
    let fixture =
        InstalledFixture::new(&state, true, vec!["anthropic.messages", "openai.responses"]).await;
    let pending_state = state.clone();
    let task = tokio::spawn(async move { query(&pending_state, Some(operator())).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.entered.notified(),
    )
    .await
    .unwrap();
    let mut value = registry(&state).await;
    let mut second = value["grants"][0].clone();
    second["grantId"] = "fedcba9876543210fedcba9876543210".into();
    value["grants"].as_array_mut().unwrap().push(second);
    seed_registry(&state, value).await;
    fixture.release.notify_one();
    assert_eq!(result(task.await.unwrap())["state"], "unavailable");
}

#[tokio::test]
async fn a_registered_caller_revoked_during_health_cannot_publish_a_status() {
    let state = state().await;
    let registered = state
        .identity
        .register(nexus_contracts::RegisterRequest {
            agent_id: None,
            name: Some("proxy-reader".into()),
            harness: nexus_contracts::HarnessId::new("other").unwrap(),
            harness_session_id: "proxy-reader-native".into(),
            project: "default".into(),
            client_key: "fixture-proxy-reader-key".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    let mut caller = operator();
    caller.name = Some("proxy-reader".into());
    caller.kind = Kind::Agent;
    caller.tier = Tier::Agent;
    caller.session_id = Some(registered.session_id.0.clone());
    caller.runtime_id = Some(registered.session_id.0.clone());
    caller.agent_id = registered.agent_id.map(|id| id.0);
    caller.client_key = Some("fixture-proxy-reader-key".into());
    let fixture =
        InstalledFixture::new(&state, true, vec!["anthropic.messages", "openai.responses"]).await;
    let pending_state = state.clone();
    let task = tokio::spawn(async move { query(&pending_state, Some(caller)).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.entered.notified(),
    )
    .await
    .unwrap();
    nexus_store::repos::Sessions::new(&state.store)
        .clear_client_key(&registered.session_id)
        .await
        .unwrap();
    fixture.release.notify_one();
    let response = task.await.unwrap();
    assert!(response.result.is_none());
    assert_eq!(
        response.error.unwrap().code,
        nexus_contracts::codes::UNAUTHORIZED
    );
}

#[cfg(unix)]
#[tokio::test]
async fn real_cli_reports_verified_ready_through_daemon_ipc_without_command_intents() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    let home = tempfile::tempdir().unwrap();
    let _ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "fixture-cli-boot".into(), home.path())
        .unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_nexus"))
        .args(["plugin", "status", "egregore.proxy", "--json"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", home.path())
        .env("NEXUS_HOME", home.path())
        .current_dir(home.path())
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let status: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["state"], "ready");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
    let mut rows = state
        .store
        .conn
        .query("SELECT COUNT(*) FROM command_intents", ())
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn registered_plugin_files_missing_artifact_is_not_installed() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::remove_file(&fixture.artifact).unwrap();
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["error"]["code"], "proxy_not_installed");
    assert_eq!(status["state"], "absent");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn registered_plugin_files_missing_manifest_is_not_installed() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::remove_file(&fixture.manifest).unwrap();
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["error"]["code"], "proxy_not_installed");
    assert_eq!(status["state"], "absent");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn missing_control_key_is_unverified_not_an_absent_plugin() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::remove_file(&fixture.secret).unwrap();
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["error"]["code"], "proxy_unavailable");
    assert_eq!(status["state"], "unavailable");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn registered_plugin_files_dangling_manifest_symlink_is_unavailable() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::remove_file(&fixture.manifest).unwrap();
    std::os::unix::fs::symlink(
        fixture.manifest.with_extension("missing"),
        &fixture.manifest,
    )
    .unwrap();
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["error"]["code"], "proxy_unavailable");
    assert_eq!(status["state"], "unavailable");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn registered_plugin_files_removed_during_health_are_not_installed() {
    let state = state().await;
    let fixture =
        InstalledFixture::new(&state, true, vec!["anthropic.messages", "openai.responses"]).await;
    let pending_state = state.clone();
    let task = tokio::spawn(async move { query(&pending_state, Some(operator())).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.entered.notified(),
    )
    .await
    .unwrap();
    std::fs::remove_file(&fixture.artifact).unwrap();
    fixture.release.notify_one();
    let status = result(task.await.unwrap());
    assert_eq!(status["error"]["code"], "proxy_not_installed");
    assert_eq!(status["state"], "absent");
}

#[tokio::test]
async fn unknown_registry_record_status_or_installation_fields_refuse_before_health() {
    for scope in ["registry", "record", "status", "installation"] {
        let state = state().await;
        let fixture = InstalledFixture::new(
            &state,
            false,
            vec!["anthropic.messages", "openai.responses"],
        )
        .await;
        let mut value = registry(&state).await;
        match scope {
            "registry" => value["futureRestriction"] = true.into(),
            "record" => value["grants"][0]["futureRestriction"] = true.into(),
            "status" => value["grants"][0]["status"]["futureRestriction"] = true.into(),
            _ => value["grants"][0]["installation"]["futureRestriction"] = true.into(),
        }
        seed_registry(&state, value).await;
        assert_eq!(
            result(query(&state, Some(operator())).await)["state"],
            "unavailable",
            "{scope}"
        );
        assert_eq!(fixture.requests.load(Ordering::SeqCst), 0, "{scope}");
    }
}

#[tokio::test]
async fn mixed_missing_and_tampered_or_extra_files_are_unavailable_not_absent() {
    for scenario in ["package", "extra", "manifest"] {
        let state = state().await;
        let fixture = InstalledFixture::new(
            &state,
            false,
            vec!["anthropic.messages", "openai.responses"],
        )
        .await;
        std::fs::remove_file(&fixture.artifact).unwrap();
        match scenario {
            "package" => std::fs::write(
                fixture.artifact.parent().unwrap().join("package.json"),
                b"{}" as &[u8],
            )
            .unwrap(),
            "extra" => std::fs::write(
                fixture.artifact.parent().unwrap().join("extra.mjs"),
                b"// extra" as &[u8],
            )
            .unwrap(),
            _ => std::fs::write(&fixture.manifest, b"{}" as &[u8]).unwrap(),
        }
        let status = result(query(&state, Some(operator())).await);
        assert_eq!(status["state"], "unavailable", "{scenario}");
        assert_eq!(status["error"]["code"], "proxy_unavailable", "{scenario}");
        assert_eq!(fixture.requests.load(Ordering::SeqCst), 0, "{scenario}");
    }
}

#[tokio::test]
async fn installed_fixture_without_an_authored_epoch_is_unavailable_without_health() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    state
        .store
        .identity_conn()
        .execute(
            "DELETE FROM daemon_state WHERE key='core_epoch'",
            libsql::params![],
        )
        .await
        .unwrap();
    assert_eq!(
        result(query(&state, Some(operator())).await)["state"],
        "unavailable"
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn package_walk_stops_at_its_cumulative_byte_limit_without_a_full_preread() {
    use std::collections::BTreeSet;
    use std::io::Read;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    let bytes = vec![b'x'; 4 * 1024 * 1024];
    let digest = sha256_hex(&bytes);
    let mut value = registry(&state).await;
    let mut paths = Vec::new();
    for index in 0..7 {
        let relative = format!("bulk-{index}.mjs");
        let path = fixture.artifact.parent().unwrap().join(&relative);
        std::fs::write(&path, &bytes).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        assert_eq!(
            nexus_common::read_proxy_owned_file(&path, 4 * 1024 * 1024, false)
                .expect("bulk fixture must pass the real ownership/size reader")
                .len(),
            bytes.len()
        );
        value["grants"][0]["installation"]["files"]
            .as_array_mut()
            .unwrap()
            .push(json!({"path":relative,"sha256":digest}));
        paths.push(path);
    }
    seed_registry(&state, value).await;
    nexus_store::repos::proxy_state::ProxyState::new(&state.store)
        .list_grants()
        .await
        .expect("bulk fixture must pass the real closed registry reader");
    // IN_ACCESS observes actual reads even on noatime filesystems. A single bounded walk can
    // read at most five 4 MiB files before rejecting >16 MiB; a redundant pre-read opens all7.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0);
    let mut watcher = unsafe { std::fs::File::from_raw_fd(fd) };
    for path in paths {
        let path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert!(unsafe { libc::inotify_add_watch(fd, path.as_ptr(), libc::IN_ACCESS) } >= 0);
    }
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["state"], "unavailable");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
    let mut seen = BTreeSet::new();
    let mut bytes = [0u8; 8192];
    loop {
        match watcher.read(&mut bytes) {
            Ok(0) => break,
            Ok(count) => {
                let mut offset = 0;
                while offset + std::mem::size_of::<libc::inotify_event>() <= count {
                    let event = unsafe {
                        std::ptr::read_unaligned(
                            bytes.as_ptr().add(offset).cast::<libc::inotify_event>(),
                        )
                    };
                    if event.mask & libc::IN_ACCESS != 0 {
                        seen.insert(event.wd);
                    }
                    offset += std::mem::size_of::<libc::inotify_event>() + event.len as usize;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("fixture inotify read failed: {error}"),
        }
    }
    assert!(
        !seen.is_empty(),
        "fixture must observe actual package reads"
    );
    assert!(
        seen.len() <= 5,
        "bounded walk read {} bulk files: a redundant pre-read exceeded the aggregate budget",
        seen.len()
    );
}

#[tokio::test]
async fn legacy_hex_key_file_is_refused_instead_of_silently_autodetected() {
    let state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    std::fs::write(&fixture.secret, "11".repeat(32)).unwrap();
    let status = result(query(&state, Some(operator())).await);
    assert_eq!(status["state"], "unavailable");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

async fn registration_command(
    state: &AppState,
    request: Value,
    id: &str,
    agent: bool,
) -> nexus_store::repos::CommandIntentRow {
    use nexus_store::repos::{CommandIntents, NewCommandIntent};
    // Explicit repository operator fixture, not a claimed OS-peer/operator qualification.
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: id.into(),
            kind: "plugin.register".into(),
            project: "default".into(),
            caller_name: "transport".into(),
            caller_session_id: Some("local-operator".into()),
            caller_runtime_id: Some("local-operator".into()),
            caller_agent_id: if agent { Some("a_test".into()) } else { None },
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some(if agent { "agent" } else { "human" }.into()),
            caller_tier: Some(if agent { "agent" } else { "admin" }.into()),
            idempotency_key: Some(id.into()),
            request_json: request.to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(state)
        .await
        .unwrap());
    CommandIntents::new(&state.store)
        .get(id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn registration_first_caller_commits_one_raw_key_and_receipt_then_refuses_stale_or_active_cas(
) {
    let mut state = state().await;
    let fixture = InstalledFixture::new(
        &state,
        false,
        vec!["anthropic.messages", "openai.responses"],
    )
    .await;
    let home = fixture._root.path().join("daemon-home");
    std::fs::create_dir(&home).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    state = state.with_nexus_home(home.to_string_lossy().into_owned());
    state
        .store
        .identity_conn()
        .execute(
            "DELETE FROM daemon_state WHERE key='proxy_grants_state'",
            (),
        )
        .await
        .unwrap();
    let req = json!({"schemaVersion":1,"kind":"plugin.register","manifestPath":fixture.manifest,
        "packageRoot":fixture.artifact.parent().unwrap(),"manifestSha256":sha256_hex(&std::fs::read(&fixture.manifest).unwrap()),
        "grant":["model.proxy","health"],"expectedRegistryRevision":0});
    let row = registration_command(&state, req.clone(), "register-once", false).await;
    assert_eq!(row.status, "done", "{:?}", row.error_json);
    let receipt: Value = serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(receipt["registryRevision"], 1);
    let grant_id = receipt["grantId"].as_str().unwrap();
    let key = home
        .join("plugins/egregore.proxy/grants")
        .join(grant_id)
        .join("control.key");
    assert_eq!(std::fs::read(&key).unwrap().len(), 32);
    assert!(!row.result_json.as_deref().unwrap().contains("control.key"));
    let stored = registry(&state).await;
    assert_eq!(stored["grants"].as_array().unwrap().len(), 1);
    let stale = registration_command(&state, req.clone(), "stale", false).await;
    assert_eq!(stale.status, "error");
    let mut active = req;
    active["expectedRegistryRevision"] = 1.into();
    let active = registration_command(&state, active, "active", false).await;
    assert_eq!(active.status, "error");
    assert_eq!(
        std::fs::read_dir(home.join("plugins/egregore.proxy/grants"))
            .unwrap()
            .count(),
        1
    );
    // A real DB failure AFTER possible key publication is unknown, not a clean refusal/retry.
    state.store.identity_conn().execute_batch("DELETE FROM daemon_state WHERE key='proxy_grants_state'; CREATE TRIGGER reject_registration BEFORE INSERT ON daemon_state WHEN NEW.key='proxy_grants_state' BEGIN SELECT RAISE(ABORT,'fixture registry failure'); END;").await.unwrap();
    let mut retry = serde_json::from_str::<Value>(&row.request_json).unwrap();
    retry["expectedRegistryRevision"] = 0.into();
    let failed = registration_command(&state, retry, "after-publication", false).await;
    assert_eq!(failed.status, "error");
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], nexus_contracts::codes::DELIVERY_UNCERTAIN);
    assert_eq!(
        std::fs::read_dir(home.join("plugins/egregore.proxy/grants"))
            .unwrap()
            .count(),
        2,
        "unknown files must be preserved"
    );
    nexus_store::repos::CommandIntents::new(&state.store)
        .reap_terminal_older_than(nexus_common::now() + 1000)
        .await
        .unwrap();
    assert_eq!(
        nexus_store::repos::CommandIntents::new(&state.store)
            .get("after-publication")
            .await
            .unwrap()
            .unwrap(),
        failed
    );
}

#[tokio::test]
async fn direct_registration_without_worker_claim_and_non_operator_callers_have_no_effects() {
    let state = state().await;
    let root = tempfile::tempdir().unwrap();
    let state = state.with_nexus_home(root.path().to_string_lossy().into_owned());
    let req: nexus_contracts::RegisterPlugin = serde_json::from_value(json!({"schemaVersion":1,"kind":"plugin.register",
        "manifestPath":root.path().join("missing.json"),"packageRoot":root.path().join("missing-package"),
        "manifestSha256":"a".repeat(64),"grant":["health","model.proxy"],"expectedRegistryRevision":0})).unwrap();
    for (tier, locality, agent_id) in [
        (Tier::Admin, Locality::Local, None),
        (
            Tier::Agent,
            Locality::Local,
            Some(nexus_contracts::AgentId("a_fixture".into())),
        ),
        (Tier::Admin, Locality::External, None),
    ] {
        let caller = nexus_contracts::Caller {
            session: nexus_contracts::SessionId("local-operator".into()),
            name: "fixture".into(),
            project: "default".into(),
            tier,
            locality,
            agent_id,
            access: None,
            principal_id: None,
        };
        let error =
            nexus::daemon::proxy_control::registration::register(&state, &caller, req.clone())
                .await
                .unwrap_err();
        assert_eq!(error.code, nexus_contracts::codes::FORBIDDEN);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn registration_pre_effect_rejects_malformed_semver_even_when_manifest_matches_package() {
    for version in [
        "01.2.3",
        "1.2",
        "1.2.3-01",
        "1.2.3+",
        "1.2.3\n",
        "18446744073709551616.1.2",
    ] {
        let mut state = state().await;
        let fixture = InstalledFixture::new(
            &state,
            false,
            vec!["anthropic.messages", "openai.responses"],
        )
        .await;
        let home = fixture._root.path().join("grammar-home");
        std::fs::create_dir(&home).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        state = state.with_nexus_home(home.to_string_lossy().into_owned());
        state
            .store
            .identity_conn()
            .execute(
                "DELETE FROM daemon_state WHERE key='proxy_grants_state'",
                (),
            )
            .await
            .unwrap();
        let request = registration_version_request(&fixture, version);
        let row = registration_command(&state, request, "invalid-version", false).await;
        assert_eq!(
            row.status, "error",
            "malformed but matching version {version:?} must refuse before key publication"
        );
        assert!(!home.join("plugins").exists());
    }
}

fn registration_version_request(fixture: &InstalledFixture, version: &str) -> Value {
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&fixture.manifest).unwrap()).unwrap();
    manifest["version"] = version.into();
    std::fs::write(&fixture.manifest, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let package = fixture.artifact.parent().unwrap();
    let package_json = package.join("package.json");
    let mut metadata: Value =
        serde_json::from_slice(&std::fs::read(&package_json).unwrap()).unwrap();
    metadata["version"] = version.into();
    std::fs::write(package_json, serde_json::to_vec(&metadata).unwrap()).unwrap();
    json!({"schemaVersion":1,"kind":"plugin.register","manifestPath":fixture.manifest,"packageRoot":package,
        "manifestSha256":sha256_hex(&std::fs::read(&fixture.manifest).unwrap()),"grant":["health","model.proxy"],"expectedRegistryRevision":0})
}

#[tokio::test]
async fn registration_profile_preserves_exact_valid_prerelease_and_build_versions() {
    for version in ["0.0.0-0", "1.2.3-rc.1+build.005"] {
        let state = state().await;
        let fixture = InstalledFixture::new(
            &state,
            false,
            vec!["anthropic.messages", "openai.responses"],
        )
        .await;
        let home = fixture._root.path().join("profile-home");
        std::fs::create_dir(&home).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let state = state.with_nexus_home(home.to_string_lossy().into_owned());
        state
            .store
            .identity_conn()
            .execute(
                "DELETE FROM daemon_state WHERE key='proxy_grants_state'",
                (),
            )
            .await
            .unwrap();
        let row = registration_command(
            &state,
            registration_version_request(&fixture, version),
            "version-identity",
            false,
        )
        .await;
        assert_eq!(row.status, "done", "{:?}", row.error_json);
        let receipt: Value = serde_json::from_str(row.result_json.as_deref().unwrap()).unwrap();
        assert_eq!(receipt["packageVersion"], version);
        assert_eq!(
            registry(&state).await["grants"][0]["installation"]["packageVersion"],
            version
        );
    }
}
