use nexus::daemon::{
    daemon_ipc::{self, serve_connection},
    AppState,
};
use nexus_common::Config;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::*;
use nexus_store::{
    repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions},
    Store,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct Native {
    attaches: AtomicUsize,
    live: std::sync::Mutex<Option<(Arc<Driver>, tokio::sync::mpsc::Receiver<AcpDriverMessage>)>>,
}

struct ControlledPromotion {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    committed: std::sync::atomic::AtomicBool,
    dropped: Arc<std::sync::atomic::AtomicBool>,
    finish_entered: tokio::sync::Notify,
    finish: tokio::sync::Semaphore,
    park_finish: bool,
}
struct PromotionDrop(Arc<std::sync::atomic::AtomicBool>);
struct FailWriter {
    stream: tokio::io::DuplexStream,
    fail: Arc<std::sync::atomic::AtomicBool>,
}
impl tokio::io::AsyncRead for FailWriter {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}
impl tokio::io::AsyncWrite for FailWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.fail.load(Ordering::SeqCst) {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
impl Drop for PromotionDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
#[async_trait::async_trait]
impl AcpBootstrapPromotion for ControlledPromotion {
    async fn promote(&self, guard: &dyn AcpBootstrapPromotionGuard) -> AcpPortResult<()> {
        let _drop = PromotionDrop(self.dropped.clone());
        guard.validate_current_admin_control().await?;
        self.entered.notify_one();
        self.release.acquire().await.unwrap().forget();
        guard.validate_current_admin_control().await?;
        if guard.is_retired() {
            return Err(AcpPortError::StaleBinding);
        }
        self.committed.store(true, Ordering::SeqCst);
        if self.park_finish {
            self.finish_entered.notify_one();
            self.finish.acquire().await.unwrap().forget();
        }
        Ok(())
    }
}
struct BootstrapPort {
    attachment: std::sync::Mutex<Option<AcpAttachment>>,
    promotion: Arc<ControlledPromotion>,
}
#[async_trait::async_trait]
impl AcpSessionPort for BootstrapPort {
    async fn attach_acp_bootstrap(
        &self,
        _: &Caller,
        _: &AcpSessionTarget,
    ) -> AcpPortResult<AcpBootstrapAttachment> {
        Ok(AcpBootstrapAttachment {
            attachment: self
                .attachment
                .lock()
                .unwrap()
                .take()
                .ok_or(AcpPortError::Closed)?,
            promotion: self.promotion.clone(),
        })
    }
}

#[tokio::test]
async fn blocked_bootstrap_promotion_observes_reader_exit_shutdown_and_canonical_admin_retirement()
{
    use tokio::io::AsyncReadExt;
    for cause in [
        "reader",
        "writer",
        "shutdown",
        "admin",
        "duplicate",
        "reader-final-boundary",
    ] {
        let home = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(home.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let (mut state, _) =
            fixture_agent_store("channel-agent", Arc::new(daemon.compatibility_store())).await;
        Sessions::new(&state.store)
            .set_tier(&SessionId("channel-runtime".into()), "admin")
            .await
            .unwrap();
        // Controlled port only: these store constants are not a native child/process witness.
        // acp_initial_launch exercises actual launcher-captured tuples independently.
        AgentRuntimes::new(&state.store)
            .set_process_ids(
                "channel-runtime",
                nexus_common::RuntimeProcessIds {
                    os_pid: 41,
                    os_pgid: 41,
                },
            )
            .await
            .unwrap();
        nexus_store::repos::IdentitySessions::new(&state.store)
            .upsert(nexus_store::repos::NewIdentitySession {
                runtime_id: "channel-runtime".into(),
                agent_id: "channel-agent".into(),
                project: "demo".into(),
                harness: "claude".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: None,
                native_resume_key: None,
                client_key: None,
            })
            .await
            .unwrap();
        let (sent, mut observed) = tokio::sync::mpsc::channel(8);
        let (incoming, rx) = tokio::sync::mpsc::channel(8);
        let driver = Arc::new(Driver {
            sent,
            revoked: Default::default(),
            wake: Default::default(),
            closed: AtomicUsize::new(0),
            received: Default::default(),
            stall_close: Default::default(),
            close_entered: Default::default(),
            close_release: Default::default(),
        });
        let promotion = Arc::new(ControlledPromotion {
            entered: Default::default(),
            release: tokio::sync::Semaphore::new(0),
            committed: Default::default(),
            dropped: Default::default(),
            finish_entered: Default::default(),
            finish: tokio::sync::Semaphore::new(0),
            park_finish: cause == "reader-final-boundary",
        });
        let target = AcpSessionTarget {
            agent_id: AgentId("channel-agent".into()),
            runtime_id: SessionId("channel-runtime".into()),
            session_id: SessionId("channel-runtime".into()),
            conversation_id: None,
        };
        let attachment = AcpAttachment::new(
            target,
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::NativeAcp,
                send_methods: ["initialize", "authenticate", "_nexus/resume_initial_launch"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                limitations: vec![],
                live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
            },
            driver.clone(),
            Box::new(Receiver {
                rx,
                driver: driver.clone(),
            }),
        )
        .unwrap();
        state.acp_sessions = Arc::new(BootstrapPort {
            attachment: std::sync::Mutex::new(Some(attachment)),
            promotion: promotion.clone(),
        });
        let mut listener = Some(
            daemon_ipc::spawn_daemon_ipc(state.clone(), "bootstrap-fixture".into(), home.path())
                .unwrap(),
        );
        let (mut client, server) = tokio::io::duplex(1024);
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut task = tokio::spawn(serve_connection(
            FailWriter {
                stream: server,
                fail: fail.clone(),
            },
            state.clone(),
            "boot".into(),
        ));
        let mut open = request();
        open.caller.as_mut().unwrap().tier = Tier::Admin;
        let DaemonIpcCall::Query { params, .. } = &mut open.call else {
            unreachable!()
        };
        params["intent"] = json!("initial-launch-authentication");
        daemon_ipc::write_request_frame(&mut client, &open)
            .await
            .unwrap();
        assert!(daemon_ipc::read_response_frame(&mut client)
            .await
            .unwrap()
            .error
            .is_none());
        write_raw(
            &mut client,
            r#"{"jsonrpc":"2.0","id":1e0,"method":"_nexus/resume_initial_launch","params":{}}"#,
        )
        .await;
        let original = observed.recv().await.unwrap();
        incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,&json!({"jsonrpc":"2.0","id":original.id().unwrap(),"result":{"nativeSessionCreated":true,"promotionRequired":true}}).to_string()).unwrap())).await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            promotion.entered.notified(),
        )
        .await
        .unwrap();
        let mut held_boundary = None;
        match cause {
            "reader-final-boundary" => {
                promotion.release.add_permits(1);
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    promotion.finish_entered.notified(),
                )
                .await
                .unwrap();
                held_boundary = Some(hold_lifecycle_boundary(&mut state).await);
                promotion.finish.add_permits(1);
                // The released operation polls to Done and enters the blocked final boundary.
                for _ in 0..4 {
                    tokio::task::yield_now().await;
                }
                drop(client);
            }
            "reader" => {
                drop(client);
            }
            "shutdown" => {
                listener.take().unwrap().shutdown().await;
                drop(client);
            }
            "writer" => {
                fail.store(true, Ordering::SeqCst);
                incoming
                    .send(AcpDriverMessage::Message(
                        AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"_fixture/notice"}"#)
                            .unwrap(),
                    ))
                    .await
                    .unwrap();
                let mut byte = [0];
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
                drop(client);
            }
            "duplicate" => {
                write_raw(&mut client,r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#).await;
                let mut byte = [0];
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
                        .await
                        .expect("public helper remains outstanding until promotion completes")
                        .unwrap(),
                    0
                );
                drop(client);
            }
            _ => {
                Sessions::new(&state.store)
                    .set_tier(&SessionId("channel-runtime".into()), "agent")
                    .await
                    .unwrap();
                promotion.release.add_permits(1);
                let mut byte = [0];
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
                drop(client);
            }
        }
        let joined = tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await;
        if let Some((held, holder)) = held_boundary {
            held.release.notify_one();
            holder.await.unwrap();
        }
        if joined.is_err() {
            (&mut task).await.unwrap().unwrap();
        }
        if let Some(listener) = listener.take() {
            listener.shutdown().await;
        }
        joined
            .expect("reader exit must interrupt selected final validation")
            .unwrap()
            .unwrap();
        assert_eq!(
            promotion.committed.load(Ordering::SeqCst),
            cause == "reader-final-boundary",
            "{cause}"
        );
        assert!(
            promotion.dropped.load(Ordering::SeqCst),
            "promotion joined: {cause}"
        );
        assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
        // Listener shutdown already consumed the handle in that arm. Other handles revoke on Drop.
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for Native {
    async fn attach_acp(
        &self,
        _: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        self.attaches.fetch_add(1, Ordering::SeqCst);
        if target
            .conversation_id
            .as_deref()
            .is_some_and(|s| s != "primary")
        {
            return Err(AcpPortError::InvalidTarget);
        }
        let mut target = target.clone();
        target.conversation_id = Some("primary".into());
        let Some((driver, rx)) = self.live.lock().unwrap().take() else {
            return Err(AcpPortError::Unsupported);
        };
        AcpAttachment::new(
            target.clone(),
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::NativeAcp,
                send_methods: ["initialize", "session/prompt", "session/cancel"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                limitations: vec!["fixture".into()],
                live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
            },
            driver.clone(),
            Box::new(Receiver { rx, driver }),
        )
    }
}
struct Driver {
    sent: tokio::sync::mpsc::Sender<AcpMessage>,
    revoked: std::sync::atomic::AtomicBool,
    wake: tokio::sync::Notify,
    closed: AtomicUsize,
    received: tokio::sync::Notify,
    stall_close: std::sync::atomic::AtomicBool,
    close_entered: tokio::sync::Notify,
    close_release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl AcpMessageSender for Driver {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.sent
            .send(message)
            .await
            .map_err(|_| AcpPortError::Closed)
    }
    fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
        self.wake.notify_waiters();
    }
    async fn close(&self) -> AcpPortResult<()> {
        if self.stall_close.load(Ordering::SeqCst) {
            self.close_entered.notify_one();
            self.close_release.notified().await;
        }
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Receiver {
    rx: tokio::sync::mpsc::Receiver<AcpDriverMessage>,
    driver: Arc<Driver>,
}
#[async_trait::async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        let wake = self.driver.wake.notified();
        if self.driver.revoked.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let message = tokio::select! {message=self.rx.recv()=>message,_=wake=>None};
        if message.is_some() {
            self.driver.received.notify_one();
        }
        Ok(message)
    }
}
struct Responder(tokio::sync::mpsc::Sender<AcpMessage>);
#[async_trait::async_trait]
impl AcpRequestResponder for Responder {
    async fn answer(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.0.send(message).await.map_err(|_| AcpPortError::Closed)
    }
}
async fn live() -> (
    AppState,
    Arc<Driver>,
    tokio::sync::mpsc::Sender<AcpDriverMessage>,
    tokio::sync::mpsc::Receiver<AcpMessage>,
) {
    let (state, native) = fixture().await;
    let (sent, observed) = tokio::sync::mpsc::channel(16);
    let (incoming, rx) = tokio::sync::mpsc::channel(16);
    let driver = Arc::new(Driver {
        sent,
        revoked: Default::default(),
        wake: Default::default(),
        closed: AtomicUsize::new(0),
        received: Default::default(),
        stall_close: Default::default(),
        close_entered: Default::default(),
        close_release: Default::default(),
    });
    *native.live.lock().unwrap() = Some((driver.clone(), rx));
    (state, driver, incoming, observed)
}
async fn write_raw(client: &mut tokio::io::DuplexStream, raw: &str) {
    use tokio::io::AsyncWriteExt;
    // Force partial writes even when the stream still has room.
    let frame = [&(raw.len() as u32).to_be_bytes()[..], raw.as_bytes()].concat();
    for piece in frame.chunks(7) {
        client.write_all(piece).await.unwrap();
    }
}
async fn read_raw(client: &mut tokio::io::DuplexStream) -> AcpMessage {
    use tokio::io::AsyncReadExt;
    let n = client.read_u32().await.unwrap() as usize;
    let mut data = vec![0; n];
    client.read_exact(&mut data).await.unwrap();
    AcpMessage::parse(1, std::str::from_utf8(&data).unwrap()).unwrap()
}
async fn fixture() -> (AppState, Arc<Native>) {
    fixture_agent("channel-agent").await
}
async fn fixture_agent(agent_id: &str) -> (AppState, Arc<Native>) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    fixture_agent_store(agent_id, store).await
}
async fn fixture_agent_store(agent_id: &str, store: Arc<Store>) -> (AppState, Arc<Native>) {
    let mut state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "demo".into(),
            name: Some("channel".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("channel-runtime".into()),
            name: Some("channel".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("channel-key".into()),
            cwd: None,
            project: "demo".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("channel-runtime".into()), agent_id)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "channel-runtime".into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    let native = Arc::new(Native::default());
    state.acp_sessions = native.clone();
    (state, native)
}
fn request() -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "boot".into(),
        request_id: "open".into(),
        caller: Some(DaemonIpcCaller {
            name: Some("channel".into()),
            project: "demo".into(),
            session_id: Some("channel-runtime".into()),
            runtime_id: Some("channel-runtime".into()),
            agent_id: Some("channel-agent".into()),
            client_key: Some("channel-key".into()),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: "agent.acp.channel.open".into(),
            params: json!({"protocolVersion":1,"agentId":"channel-agent","runtimeId":"channel-runtime","sessionId":"channel-runtime","access":"control"}),
        },
    }
}
async fn exchange(state: AppState, request: DaemonIpcRequest) -> DaemonIpcResponse {
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request)
        .await
        .unwrap();
    let response = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    drop(client);
    task.await.unwrap().unwrap();
    response
}
#[tokio::test]
async fn authenticated_exact_channel_reaches_existing_native_port_without_launching() {
    let (state, native) = fixture().await;
    let response = exchange(state, request()).await;
    assert!(response.error.is_some()); // The native fixture truthfully has no live attachment.
    assert_eq!(native.attaches.load(Ordering::SeqCst), 1);
}

#[test]
fn session_creation_production_composition_captures_operator_policy_in_both_agent_paths() {
    let source = include_str!("../src/daemon/app.rs");
    let active: String = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(str::chars)
        .filter(|ch| !ch.is_ascii_whitespace())
        .collect();
    let active = active.replace(",)", ")"); // Formatting-only trailing argument commas.

    assert_eq!(
        active.matches("Agent::new(").count(),
        2,
        "expected exactly two production Agent construction paths in daemon/app.rs"
    );

    let agent_chains: Vec<&str> = active
        .split("Arc::new(Agent::new(registry,identity.clone(),events.clone())")
        .skip(1)
        .map(|tail| tail.split(';').next().unwrap_or(tail))
        .collect();
    assert_eq!(
        agent_chains.len(),
        2,
        "both actual Agent construction paths must use the production Agent::new composition"
    );
    for (idx, chain) in agent_chains.iter().enumerate() {
        assert!(
            chain.contains(".with_acp_session_creation(acp_creation_policy())"),
            "Agent construction path {idx} must capture acp_creation_policy()"
        );
        assert!(
            chain.contains(".with_native_authentication_policy(acp_authentication_policy())"),
            "Agent construction path {idx} must capture acp_authentication_policy()"
        );
    }
}

#[tokio::test]
async fn session_creation_service_captures_trusted_policy_before_adapter_factory() {
    use nexus_agent::adapter::engine::AcpSessionCreation;
    let (state, _) = fixture().await;
    let captured = Arc::new(std::sync::Mutex::new(None));
    let mut registry = nexus_agent::AdapterRegistry::new();
    let copy = captured.clone();
    registry.register(
        &HarnessId::new("fixture").unwrap(),
        Arc::new(move |ctx| {
            *copy.lock().unwrap() = Some(ctx);
            Arc::new(nexus_agent::MockAdapter::new())
        }),
    );
    let service =
        nexus_agent::Agent::new(registry, state.identity.clone(), Arc::new(state.ws.clone()))
            .with_acp_session_creation(AcpSessionCreation::RestrictedWorkspace);
    service
        .open_session_for(
            "channel-runtime".into(),
            "channel",
            "demo",
            HarnessId::new("fixture").unwrap(),
            Some("/tmp".into()),
            vec![],
            None,
        )
        .await
        .unwrap();
    let captured = captured.lock().unwrap();
    let ctx = captured.as_ref().unwrap();
    assert_eq!(
        ctx.acp_session_creation,
        AcpSessionCreation::RestrictedWorkspace
    );
    assert_eq!(ctx.cwd.as_deref(), Some("/tmp"));
}

#[tokio::test]
async fn session_creation_actual_service_adapter_and_ipc_preserve_primary_registration() {
    use futures::FutureExt;
    use nexus_agent::adapter::engine::{AcpSessionCreation, HarnessCommand};
    use nexus_agent::Adapter;
    let (mut state, _) = fixture_agent("a_creation").await;
    let adapter = Arc::new(std::sync::Mutex::new(None::<Arc<dyn Adapter>>));
    let capture = adapter.clone();
    let mut registry = nexus_agent::AdapterRegistry::new();
    registry.register(
        &HarnessId::new("fixture").unwrap(),
        Arc::new(move |ctx| {
            let native: Arc<dyn Adapter> =
                Arc::new(nexus_agent::adapter::spawn_spec::SpawnSpecAdapter::new(
                    HarnessId::new("fixture").unwrap(),
                    HarnessCommand {
                        program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                        env: vec![
                            ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
                            ("FAKE_ACP_PROTOCOL_PERMISSION".into(), "1".into()),
                            ("FAKE_ACP_PROTOCOL_SPLIT_WRITES".into(), "1".into()),
                        ],
                        ..Default::default()
                    },
                    ctx,
                ));
            *capture.lock().unwrap() = Some(native.clone());
            native
        }),
    );
    let service = Arc::new(
        nexus_agent::Agent::new(registry, state.identity.clone(), Arc::new(state.ws.clone()))
            .with_acp_session_creation(AcpSessionCreation::RestrictedWorkspace),
    );
    service
        .open_session_for(
            "channel-runtime".into(),
            "channel",
            "demo",
            HarnessId::new("fixture").unwrap(),
            Some("/tmp".into()),
            vec![],
            None,
        )
        .await
        .unwrap();
    let native = adapter.lock().unwrap().clone().unwrap();
    let primary = native.acp_session_id().await;
    let processes = native.runtime_process_ids();
    let registered = Sessions::new(&state.store)
        .find_by_session_id(&SessionId("channel-runtime".into()))
        .await
        .unwrap()
        .unwrap();
    state.acp_sessions = service;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), std::panic::AssertUnwindSafe(async {
    let mut open = request();
    open.caller.as_mut().unwrap().agent_id = Some("a_creation".into());
    if let DaemonIpcCall::Query { params, .. } = &mut open.call {
        params["agentId"] = json!("a_creation");
    }
    daemon_ipc::write_request_frame(&mut client, &open)
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert!(ack.error.is_none(), "{ack:?}");
    write_raw(&mut client, r#"{"jsonrpc":"2.0","id":"public-init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).await;
    let initialized = read_raw(&mut client).await;
    assert_eq!(initialized.value()["id"], "public-init");
    assert_eq!(initialized.value()["result"]["protocolVersion"], 1);
    write_raw(&mut client, r#"{"jsonrpc":"2.0","id":1e0,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#).await;
    let created = read_raw(&mut client).await;
    assert!(created.raw_json().contains("\"id\":1e0"));
    let alias = created.value()["result"]["sessionId"].as_str().unwrap();
    write_raw(&mut client, &format!(r#"{{"jsonrpc":"2.0","id":null,"method":"session/prompt","params":{{"sessionId":"{alias}","prompt":[{{"type":"text","text":"fixture only"}}]}}}}"#)).await;
    let permission = read_raw(&mut client).await;
    assert_eq!(permission.value()["params"]["sessionId"], alias);
    write_raw(&mut client, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#, permission.id().unwrap())).await;
    let result = read_raw(&mut client).await;
    let after = Sessions::new(&state.store)
        .find_by_session_id(&SessionId("channel-runtime".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.value()["result"]["stopReason"], "end_turn");
    assert_eq!(native.acp_session_id().await, primary);
    assert_eq!(after.harness_session_id, registered.harness_session_id);
    assert_eq!(after.client_key, registered.client_key);
    assert_eq!(native.runtime_process_ids(), processes, "creation must use the captured existing native process");
    }).catch_unwind()).await;
    drop(client);
    let joined = task.await;
    native.kill().await;
    outcome
        .expect("disposable creation proof must complete before cleanup deadline")
        .unwrap();
    joined.unwrap().unwrap();
}
#[tokio::test]
async fn unknown_principal_wrong_token_and_binding_have_zero_native_effects() {
    let (state, native) = fixture().await;
    for case in 0..6 {
        let mut req = request();
        match case {
            0 => req.caller.as_mut().unwrap().client_key = Some("unknown".into()),
            1 => req.token = "wrong".into(),
            2 => req.caller = None,
            3 => req.caller.as_mut().unwrap().runtime_id = Some("old".into()),
            4 => {
                if let DaemonIpcCall::Query { params, .. } = &mut req.call {
                    params["runtimeId"] = json!("old");
                }
            }
            _ => {
                if let DaemonIpcCall::Query { params, .. } = &mut req.call {
                    params["sessionId"] = json!("old");
                }
            }
        }
        assert!(exchange(state.clone(), req).await.error.is_some());
    }
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn ack_then_plain_acp_preserves_ids_and_callbacks_progress_while_prompt_pending() {
    let (state, driver, incoming, mut observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert!(ack.error.is_none(), "{ack:?}");
    assert_eq!(ack.result.as_ref().unwrap()["framing"], "u32be-jsonrpc");
    for id in [
        "null",
        "\"original\"",
        "9007199254740993",
        "-9223372036854775808",
        "-0",
        "1e0",
    ] {
        write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"hello"}}]}}}}"#)).await;
        let prompt = tokio::time::timeout(std::time::Duration::from_secs(2), observed.recv())
            .await
            .expect("native prompt admission")
            .unwrap();
        assert_eq!(prompt.method(), Some("session/prompt"));
        let callback=AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":42,"method":"_permission","params":{"token":900719925474099312345678901234567890,"nullable":null}}"#).unwrap();
        let (answer, mut answers) = tokio::sync::mpsc::channel(1);
        incoming
            .send(AcpDriverMessage::Request {
                message: callback,
                responder: Arc::new(Responder(answer)),
            })
            .await
            .unwrap();
        let callback =
            tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
                .await
                .expect("callback disclosure");
        assert_ne!(callback.id(), Some(&json!(42)));
        write_raw(
            &mut client,
            &format!(
                r#"{{"jsonrpc":"2.0","id":{},"result":{{"ok":true}}}}"#,
                callback.id().unwrap()
            ),
        )
        .await;
        let answer = tokio::time::timeout(std::time::Duration::from_secs(2), answers.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer.id(), Some(&json!(42)));
        incoming
            .send(AcpDriverMessage::Message(
                AcpMessage::parse(
                    1,
                    &format!(
                        r#"{{"jsonrpc":"2.0","id":{},"result":{{"stopReason":"end_turn"}}}}"#,
                        prompt.id().unwrap()
                    ),
                )
                .unwrap(),
            ))
            .await
            .unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
            .await
            .expect("prompt result");
        assert!(
            result.raw_json().contains(&format!("\"id\":{id}")),
            "{}",
            result.raw_json()
        );
    }
    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unknown_response_id_closes_without_response_to_response() {
    use tokio::io::AsyncReadExt;
    let (state, driver, _incoming, _observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"unknown","result":{}}"#,
    )
    .await;
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

/// The ordinary fixture driver behind a test-chosen send profile, optionally supporting the
/// server-only descriptor seam with a fixed connection incarnation.
struct Offered {
    methods: Vec<&'static str>,
    connection: Option<&'static str>,
    accepts: Arc<AtomicUsize>,
    live: std::sync::Mutex<Option<(Arc<Driver>, tokio::sync::mpsc::Receiver<AcpDriverMessage>)>>,
}
struct Seam {
    driver: Arc<Driver>,
    connection: Option<&'static str>,
    accepts: Arc<AtomicUsize>,
}
#[async_trait::async_trait]
impl AcpMessageSender for Seam {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.driver.send(message).await
    }
    fn revoke(&self) {
        self.driver.revoke()
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.driver.close().await
    }
    fn accept_context_descriptors(&self) -> Option<AcpContextSeam> {
        self.accepts.fetch_add(1, Ordering::SeqCst);
        AcpContextSeam::new(self.connection?, "fixture-backend")
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for Offered {
    async fn attach_acp(
        &self,
        _: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        let mut target = target.clone();
        target.conversation_id = Some("primary".into());
        let (driver, rx) = self
            .live
            .lock()
            .unwrap()
            .take()
            .ok_or(AcpPortError::Unsupported)?;
        AcpAttachment::new(
            target,
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::NativeAcp,
                send_methods: self.methods.iter().map(|m| m.to_string()).collect(),
                limitations: vec!["fixture".into()],
                live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
            },
            Arc::new(Seam {
                driver: driver.clone(),
                connection: self.connection,
                accepts: self.accepts.clone(),
            }),
            Box::new(Receiver { rx, driver }),
        )
    }
}
async fn offered(
    methods: &[&'static str],
    connection: Option<&'static str>,
) -> (
    AppState,
    Arc<Driver>,
    tokio::sync::mpsc::Sender<AcpDriverMessage>,
    tokio::sync::mpsc::Receiver<AcpMessage>,
    Arc<AtomicUsize>,
) {
    let (mut state, _native) = fixture().await;
    let (sent, observed) = tokio::sync::mpsc::channel(16);
    let (incoming, rx) = tokio::sync::mpsc::channel(16);
    let driver = Arc::new(Driver {
        sent,
        revoked: Default::default(),
        wake: Default::default(),
        closed: AtomicUsize::new(0),
        received: Default::default(),
        stall_close: Default::default(),
        close_entered: Default::default(),
        close_release: Default::default(),
    });
    let accepts = Arc::new(AtomicUsize::new(0));
    state.acp_sessions = Arc::new(Offered {
        methods: methods.to_vec(),
        connection,
        accepts: accepts.clone(),
        live: std::sync::Mutex::new(Some((driver.clone(), rx))),
    });
    (state, driver, incoming, observed, accepts)
}

#[tokio::test]
async fn public_reserved_internal_methods_never_reach_native_even_when_a_profile_offers_them() {
    use tokio::io::AsyncReadExt;
    let (state, driver, _incoming, mut observed, _) =
        offered(&["initialize", "_nexus/internal/context_descriptor"], None).await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(&mut client, r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"_nexus/internal/context_descriptor","params":{"version":1}}"#).await;
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::select! {
            native=observed.recv()=>Err(native.map(|m|m.raw_json().to_owned())),
            frame=read_raw(&mut client)=>Ok(frame),
        }
    })
    .await
    .unwrap();
    let refusal = outcome.expect("reserved public request reached native");
    assert_eq!(refusal.value()["error"]["code"], -32601);
    assert!(refusal.raw_json().contains("\"id\":9007199254740993"));
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"version":1}}"#,
    )
    .await;
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0,
        "a reserved public notification closes the channel without a reply"
    );
    task.await.unwrap().unwrap();
    assert!(
        observed.try_recv().is_err(),
        "reserved public frames must never reach native"
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn reserved_internal_methods_on_the_raw_driver_path_close_without_being_written() {
    use tokio::io::AsyncReadExt;
    for as_request in [false, true] {
        let (state, driver, incoming, _observed) = live().await;
        let (mut client, server) = tokio::io::duplex(1024);
        let task = tokio::spawn(serve_connection(server, state, "boot".into()));
        daemon_ipc::write_request_frame(&mut client, &request())
            .await
            .unwrap();
        assert!(daemon_ipc::read_response_frame(&mut client)
            .await
            .unwrap()
            .error
            .is_none());
        let (answer, _answers) = tokio::sync::mpsc::channel(1);
        let frame = if as_request {
            AcpDriverMessage::Request {
                message: AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":7,"method":"_nexus/internal/context_descriptor","params":{"version":1}}"#).unwrap(),
                responder: Arc::new(Responder(answer)),
            }
        } else {
            AcpDriverMessage::Message(AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"version":1,"publicSessionId":"context-forged","nativeContextId":"forged-root","nativeConnection":"forged-connection","backendId":"forged","provenance":"native-session-new","responseId":1}}"#).unwrap())
        };
        incoming.send(frame).await.unwrap();
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
            "a raw reserved frame is a protocol failure, never written (request: {as_request})"
        );
        task.await.unwrap().unwrap();
        assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    }
}

/// Today's exact channel ACK for the ordinary fixture profile, captured from df69921.
const LEGACY_ACK: &str = r#"{"version":1,"protocolVersion":1,"target":{"agentId":"channel-agent","runtimeId":"channel-runtime","sessionId":"channel-runtime","conversationId":"primary"},"access":"control","backend":"native-acp","sendMethods":["initialize","session/cancel","session/prompt"],"limitations":["fixture","Controller-only live attachment; non-owning observation is unsupported. Closing revokes attachment writes, never cancels an emitted native prompt."],"profile":{"protocolVersion":1,"liveBufferCapacity":8},"framing":"u32be-jsonrpc","limits":{"maxFrameBytes":16777216,"queuedFramesPerDirection":16,"maxIngressQueuedBytes":33554432,"maxEgressQueuedBytes":33554432,"maxQueuedBytes":67108864,"maxRetainedOutboundBytes":33554432,"maxRetainedCallbackBytes":33554432,"maxAdmissionBytes":33554432,"maxInflightRequests":32,"maxCallbacks":32}}"#;
fn opened(flag: Option<serde_json::Value>) -> DaemonIpcRequest {
    let mut open = request();
    if let (Some(flag), DaemonIpcCall::Query { params, .. }) = (flag, &mut open.call) {
        params["acceptsContextDescriptor"] = flag;
    }
    open
}

#[tokio::test]
async fn channel_ack_is_byte_identical_unless_the_descriptor_seam_is_negotiated() {
    let (state, ..) = live().await;
    let legacy = exchange(state, request()).await;
    assert_eq!(
        serde_json::to_string(legacy.result.as_ref().expect("legacy ack")).unwrap(),
        LEGACY_ACK
    );
    for (flag, connection) in [
        (None, Some("fixture-connection")),
        (Some(json!(false)), Some("fixture-connection")),
        (Some(json!(true)), None),
    ] {
        let (state, _driver, _incoming, _observed, accepts) = offered(
            &["initialize", "session/prompt", "session/cancel"],
            connection,
        )
        .await;
        let response = exchange(state, opened(flag.clone())).await;
        assert!(response.error.is_none(), "{flag:?}: {response:?}");
        assert_eq!(
            serde_json::to_string(response.result.as_ref().unwrap()).unwrap(),
            LEGACY_ACK,
            "{flag:?}"
        );
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            usize::from(flag == Some(json!(true))),
            "the driver is asked to opt in only when the request did: {flag:?}"
        );
    }
}

#[tokio::test]
async fn negotiated_seam_adds_only_its_capability_and_the_captured_connection_to_the_ack() {
    let (state, .., accepts) = offered(
        &["initialize", "session/prompt", "session/cancel"],
        Some("fixture-connection"),
    )
    .await;
    let response = exchange(state, opened(Some(json!(true)))).await;
    let mut ack = response.result.expect("negotiated ack");
    assert_eq!(ack["descriptorSeam"], 1);
    assert_eq!(ack["nativeConnection"], "fixture-connection");
    assert_eq!(ack["backendId"], "fixture-backend");
    // Exactly the legacy bytes, then the seam's three fields in this order.
    assert_eq!(
        serde_json::to_string(&ack).unwrap(),
        format!(
            r#"{},"descriptorSeam":1,"nativeConnection":"fixture-connection","backendId":"fixture-backend"}}"#,
            &LEGACY_ACK[..LEGACY_ACK.len() - 1]
        )
    );
    let fields = ack.as_object_mut().unwrap();
    fields.remove("descriptorSeam");
    fields.remove("nativeConnection");
    fields.remove("backendId");
    assert_eq!(serde_json::to_string(&ack).unwrap(), LEGACY_ACK);
    assert_eq!(accepts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn negotiated_descriptor_precedes_its_response_with_the_client_id_lexeme() {
    use tokio::io::AsyncReadExt;
    let (state, driver, incoming, mut observed, _) = offered(
        &["initialize", "session/new", "session/prompt"],
        Some("fixture-connection"),
    )
    .await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &opened(Some(json!(true))))
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert_eq!(ack.result.unwrap()["descriptorSeam"], 1);
    for id in ["9007199254740993", "1e0", "-0", "\"client\"", "null"] {
        write_raw(&mut client, &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/new","params":{{"cwd":"/tmp","mcpServers":[]}}}}"#)).await;
        let native = tokio::time::timeout(std::time::Duration::from_secs(2), observed.recv())
            .await
            .unwrap()
            .unwrap();
        let response = AcpMessage::parse(1, &format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"sessionId":"context-fixture","_meta":{{"n":1e30}}}}}}"#, native.id().unwrap())).unwrap();
        let descriptor = AcpContextDescriptor::new(
            &response,
            "native-root",
            "fixture-connection",
            "fixture-backend",
        )
        .unwrap();
        incoming
            .send(AcpDriverMessage::ContextDescriptor(descriptor))
            .await
            .unwrap();
        incoming
            .send(AcpDriverMessage::Message(response))
            .await
            .unwrap();
        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
            .await
            .unwrap();
        assert_eq!(
            frame.raw_json(),
            format!(
                r#"{{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{{"version":1,"publicSessionId":"context-fixture","nativeContextId":"native-root","nativeConnection":"fixture-connection","backendId":"fixture-backend","provenance":"native-session-new","responseId":{id}}}}}"#
            )
        );
        let public = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
            .await
            .unwrap();
        assert!(
            public.raw_json().contains(&format!("\"id\":{id}")),
            "{}",
            public.raw_json()
        );
        assert!(public.raw_json().contains("1e30"));
        assert_eq!(public.value()["result"]["sessionId"], "context-fixture");
    }
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#).await;
    let native = tokio::time::timeout(std::time::Duration::from_secs(2), observed.recv())
        .await
        .unwrap()
        .unwrap();
    let forged = AcpMessage::parse(
        1,
        &format!(
            r#"{{"jsonrpc":"2.0","id":{},"result":{{"sessionId":"context-forged"}}}}"#,
            native.id().unwrap()
        ),
    )
    .unwrap();
    incoming
        .send(AcpDriverMessage::ContextDescriptor(
            AcpContextDescriptor::new(&forged, "native-root", "fixture-connection", "b").unwrap(),
        ))
        .await
        .unwrap();
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0,
        "a descriptor not preceding an outstanding session/new is a protocol failure"
    );
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn real_native_session_new_descriptor_carries_the_ack_connection_through_core_socket() {
    use nexus_agent::adapter::engine::{AcpEngine, AcpSessionCreation, HarnessCommand, LaunchCtx};
    let (mut state, _native) = fixture().await;
    let engine = Arc::new(AcpEngine::for_harness(
        HarnessId::new("fixture-backend").unwrap(),
    ));
    engine
        .spawn_and_initialize(&HarnessCommand {
            program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
            cwd: Some("/tmp".into()),
            env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .new_session(
            Some("/tmp"),
            &LaunchCtx {
                cwd: Some("/tmp".into()),
                acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    state.acp_sessions = Arc::new(EnginePort(engine.clone()));
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &opened(Some(json!(true))))
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    let ack = ack.result.expect("negotiated ack");
    let connection = ack["nativeConnection"].as_str().map(str::to_owned);
    if connection.is_none() {
        engine.kill().await;
    }
    let connection = connection.expect("managed native connection incarnation in the ACK");
    let backend = ack["backendId"].clone();
    assert_eq!(ack["descriptorSeam"], 1);
    assert_eq!(
        engine.acp_state().await.unwrap()["nativeConnection"],
        connection.as_str(),
        "ACK and agent.acp.state read the same captured Bridge"
    );
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}"#).await;
    let initialized =
        tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
            .await
            .unwrap();
    assert_eq!(initialized.value()["result"]["protocolVersion"], 1);
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":1e0,"method":"session/new","params":{"cwd":"/tmp","mcpServers":[]}}"#,
    )
    .await;
    let descriptor = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    let created = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    drop(client);
    task.await.unwrap().unwrap();
    engine.kill().await;
    assert_eq!(
        descriptor.method(),
        Some("_nexus/internal/context_descriptor"),
        "{}",
        descriptor.raw_json()
    );
    let params = &descriptor.value()["params"];
    assert_eq!(params["version"], 1);
    assert_eq!(params["nativeConnection"], connection.as_str());
    assert_eq!(params["nativeContextId"], "fake-session-1-secondary-2");
    assert_eq!(params["backendId"], "fixture-backend");
    assert_eq!(
        params["backendId"], backend,
        "the negotiated ACK certifies the same backend id this channel's descriptor carries"
    );
    assert_eq!(params["provenance"], "native-session-new");
    assert!(descriptor.raw_json().contains("\"responseId\":1e0"));
    assert!(created.raw_json().contains("\"id\":1e0"));
    assert_eq!(
        params["publicSessionId"],
        created.value()["result"]["sessionId"]
    );
    assert!(params["publicSessionId"]
        .as_str()
        .unwrap()
        .starts_with("context-"));
    assert!(!created.raw_json().contains("fake-session-1-secondary-2"));
}

#[tokio::test]
async fn negotiated_ack_backend_is_the_captured_engine_harness_id_after_its_connection() {
    use nexus_agent::adapter::engine::{AcpEngine, AcpSessionCreation, HarnessCommand, LaunchCtx};
    let mut acks = Vec::new();
    for harness in ["fixture-backend", "fixture-backend-two"] {
        let (mut state, _native) = fixture().await;
        let engine = Arc::new(AcpEngine::for_harness(HarnessId::new(harness).unwrap()));
        engine
            .spawn_and_initialize(&HarnessCommand {
                program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                cwd: Some("/tmp".into()),
                env: vec![("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into())],
                ..Default::default()
            })
            .await
            .unwrap();
        engine
            .new_session(
                Some("/tmp"),
                &LaunchCtx {
                    cwd: Some("/tmp".into()),
                    acp_session_creation: AcpSessionCreation::RestrictedWorkspace,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        state.acp_sessions = Arc::new(EnginePort(engine.clone()));
        let response = exchange(state, opened(Some(json!(true)))).await;
        engine.kill().await;
        let ack = response.result.expect("negotiated ack");
        let keys: Vec<_> = ack.as_object().unwrap().keys().cloned().collect();
        assert_eq!(
            keys[keys.len() - 4..],
            ["limits", "descriptorSeam", "nativeConnection", "backendId"],
            "backendId is appended after nativeConnection; the rest keeps its order"
        );
        assert!(ack["nativeConnection"].is_string());
        assert_eq!(
            ack["backendId"], harness,
            "the ACK's backend is the captured engine's harness id"
        );
        acks.push(ack);
    }
    assert_ne!(
        acks[0]["backendId"], acks[1]["backendId"],
        "a second engine with a different harness id certifies a different backend"
    );
}

#[tokio::test]
async fn observe_and_unknown_context_are_refused_before_owning_native_callbacks() {
    let (state, native) = fixture().await;
    let mut observe = request();
    if let DaemonIpcCall::Query { params, .. } = &mut observe.call {
        params["access"] = json!("observe");
    }
    assert!(exchange(state.clone(), observe).await.error.is_some());
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
    let mut unknown = request();
    if let DaemonIpcCall::Query { params, .. } = &mut unknown.call {
        params["conversationId"] = json!("unknown-native-context");
    }
    assert!(exchange(state, unknown).await.error.is_some());
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_revokes_and_awaits_live_channel_attachment() {
    use tokio::io::AsyncReadExt;
    let (state, driver, _incoming, _observed) = live().await;
    let home = tempfile::tempdir().unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "channel-boot".into(), home.path()).unwrap();
    let mut client = tokio::net::UnixStream::connect(&handle.endpoint().path)
        .await
        .unwrap();
    let mut req = request();
    req.token = handle.endpoint().token.clone();
    daemon_ipc::write_request_frame(&mut client, &req)
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    tokio::time::timeout(std::time::Duration::from_secs(2), handle.shutdown())
        .await
        .unwrap();
    assert!(driver.revoked.load(Ordering::SeqCst));
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    let mut byte = [0];
    assert_eq!(client.read(&mut byte).await.unwrap(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn dropping_listener_synchronously_revokes_then_drains_owned_channel() {
    use tokio::io::AsyncReadExt;
    let (state, driver, _incoming, _observed) = live().await;
    let home = tempfile::tempdir().unwrap();
    let handle = daemon_ipc::spawn_daemon_ipc(state, "drop-boot".into(), home.path()).unwrap();
    let mut client = tokio::net::UnixStream::connect(&handle.endpoint().path)
        .await
        .unwrap();
    let mut req = request();
    req.token = handle.endpoint().token.clone();
    daemon_ipc::write_request_frame(&mut client, &req)
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    drop(handle);
    assert!(
        driver.revoked.load(Ordering::SeqCst),
        "Drop must revoke native scope synchronously"
    );
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn callback_answer_does_not_wait_for_a_blocked_output_frame() {
    use tokio::io::AsyncReadExt;
    let (state, driver, incoming, _observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let (answer, mut answers) = tokio::sync::mpsc::channel(1);
    incoming
        .send(AcpDriverMessage::Request {
            message: AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":42,"method":"_permission"}"#)
                .unwrap(),
            responder: Arc::new(Responder(answer)),
        })
        .await
        .unwrap();
    let callback = read_raw(&mut client).await;
    let raw = format!(
        r#"{{"jsonrpc":"2.0","method":"_update","params":{{"text":"{}"}}}}"#,
        "x".repeat(64 * 1024)
    );
    incoming
        .send(AcpDriverMessage::Message(
            AcpMessage::parse(1, &raw).unwrap(),
        ))
        .await
        .unwrap();
    // Read only the header: the server's single writer is now stuck on this large body.
    assert!(client.read_u32().await.unwrap() > 1024);
    write_raw(
        &mut client,
        &format!(
            r#"{{"jsonrpc":"2.0","id":{},"result":{{}}}}"#,
            callback.id().unwrap()
        ),
    )
    .await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), answers.recv())
            .await
            .unwrap()
            .unwrap()
            .id(),
        Some(&json!(42))
    );
    drop(client);
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retired_runtime_cannot_answer_or_disclose_a_callback() {
    use tokio::io::AsyncReadExt;
    let (state, driver, incoming, _observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let (answer, mut answers) = tokio::sync::mpsc::channel(1);
    incoming
        .send(AcpDriverMessage::Request {
            message: AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":42,"method":"_permission"}"#)
                .unwrap(),
            responder: Arc::new(Responder(answer)),
        })
        .await
        .unwrap();
    let callback = read_raw(&mut client).await;
    AgentRuntimes::new(&state.store)
        .set_active("channel-runtime", false)
        .await
        .unwrap();
    write_raw(
        &mut client,
        &format!(
            r#"{{"jsonrpc":"2.0","id":{},"result":{{}}}}"#,
            callback.id().unwrap()
        ),
    )
    .await;
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(answers.recv().await.is_none());
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn oversized_and_legacy_frames_close_before_native_submission() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for legacy in [false, true] {
        let (state, driver, _incoming, mut observed) = live().await;
        let (mut client, server) = tokio::io::duplex(1024);
        let task = tokio::spawn(serve_connection(server, state, "boot".into()));
        daemon_ipc::write_request_frame(&mut client, &request())
            .await
            .unwrap();
        assert!(daemon_ipc::read_response_frame(&mut client)
            .await
            .unwrap()
            .error
            .is_none());
        if legacy {
            daemon_ipc::write_request_frame(&mut client, &request())
                .await
                .unwrap();
        } else {
            client.write_u32(16 * 1024 * 1024 + 1).await.unwrap();
        }
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        task.await.unwrap().unwrap();
        assert!(observed.try_recv().is_err());
        assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn ack_write_failure_closes_and_joins_attachment() {
    let (state, driver, _incoming, _observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    drop(client);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(driver.revoked.load(Ordering::SeqCst));
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stale_callback_id_cannot_answer_a_reused_native_wire_id() {
    use tokio::io::AsyncReadExt;
    let (state, driver, incoming, _observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let mut first = None;
    for _ in 0..2 {
        let (answer, mut answers) = tokio::sync::mpsc::channel(1);
        incoming
            .send(AcpDriverMessage::Request {
                message: AcpMessage::parse(
                    1,
                    r#"{"jsonrpc":"2.0","id":42,"method":"_permission"}"#,
                )
                .unwrap(),
                responder: Arc::new(Responder(answer)),
            })
            .await
            .unwrap();
        let callback = read_raw(&mut client).await;
        let response_id = first
            .clone()
            .unwrap_or_else(|| callback.id().unwrap().clone());
        write_raw(
            &mut client,
            &format!(r#"{{"jsonrpc":"2.0","id":{response_id},"result":{{}}}}"#),
        )
        .await;
        if first.is_none() {
            assert!(answers.recv().await.is_some());
            first = callback.id().cloned();
        } else {
            assert_ne!(first.as_ref(), callback.id());
            assert!(answers.recv().await.is_none());
        }
    }
    let mut byte = [0];
    assert_eq!(client.read(&mut byte).await.unwrap(), 0);
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

struct EnginePort(Arc<nexus_agent::adapter::engine::AcpEngine>);

struct OnlyAttachment(std::sync::Mutex<Option<AcpAttachment>>);
#[async_trait::async_trait]
impl AcpSessionPort for OnlyAttachment {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.0.lock().unwrap().take().ok_or(AcpPortError::Closed)
    }
}
struct HeldSend {
    driver: Arc<Driver>,
    release: tokio::sync::Semaphore,
    entered: tokio::sync::Notify,
    fail_prompt: std::sync::atomic::AtomicBool,
    hold_cancel: std::sync::atomic::AtomicBool,
    cancel_entered: tokio::sync::Notify,
    cancel_release: tokio::sync::Semaphore,
}
#[async_trait::async_trait]
impl AcpMessageSender for HeldSend {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        let prompt = message.method() == Some("session/prompt");
        let cancel = message.method() == Some("session/cancel");
        if prompt && self.fail_prompt.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
            return Err(AcpPortError::Closed); // definitively no driver submission
        }
        self.driver.send(message).await?;
        if prompt {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        if cancel && self.hold_cancel.load(Ordering::SeqCst) {
            self.cancel_entered.notify_one();
            self.cancel_release.acquire().await.unwrap().forget();
        }
        Ok(())
    }
    fn revoke(&self) {
        self.driver.revoke();
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.driver.close().await
    }
}

async fn dependent_native(observed: &mut tokio::sync::mpsc::Receiver<AcpMessage>) -> AcpMessage {
    tokio::time::timeout(std::time::Duration::from_secs(3), observed.recv())
        .await
        .unwrap()
        .unwrap()
}
async fn dependent_frame(client: &mut tokio::io::DuplexStream) -> AcpMessage {
    tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(client))
        .await
        .unwrap()
}
async fn held_connection() -> (
    AppState,
    Arc<HeldSend>,
    tokio::sync::mpsc::Sender<AcpDriverMessage>,
    tokio::sync::mpsc::Receiver<AcpMessage>,
) {
    // Controlled contexts exercise Core matching only; the real engine fixture
    // below separately proves native primary write/callback/cancel behavior.
    let (mut state, _) = fixture().await;
    let (sent, observed) = tokio::sync::mpsc::channel(8);
    let (incoming, rx) = tokio::sync::mpsc::channel(8);
    let driver = Arc::new(Driver {
        sent,
        revoked: Default::default(),
        wake: Default::default(),
        closed: Default::default(),
        received: Default::default(),
        stall_close: Default::default(),
        close_entered: Default::default(),
        close_release: Default::default(),
    });
    let held = Arc::new(HeldSend {
        driver: driver.clone(),
        release: tokio::sync::Semaphore::new(0),
        entered: Default::default(),
        fail_prompt: Default::default(),
        hold_cancel: Default::default(),
        cancel_entered: Default::default(),
        cancel_release: tokio::sync::Semaphore::new(0),
    });
    state.acp_sessions = Arc::new(OnlyAttachment(std::sync::Mutex::new(Some(
        AcpAttachment::new(
            AcpSessionTarget {
                agent_id: "channel-agent".into(),
                runtime_id: "channel-runtime".into(),
                session_id: "channel-runtime".into(),
                conversation_id: Some("primary".into()),
            },
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::NativeAcp,
                send_methods: [
                    "initialize",
                    "session/prompt",
                    "session/cancel",
                    "session/set_mode",
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                limitations: vec![],
                live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
            },
            held.clone(),
            Box::new(Receiver {
                rx,
                driver: driver.clone(),
            }),
        )
        .unwrap(),
    ))));
    (state, held, incoming, observed)
}
#[tokio::test]
async fn keyed_native_prompt_confirms_write_before_output_and_replays_without_resending() {
    let (mut state, held, _incoming, mut observed) = held_connection().await;
    let (mut client, task) = held_open(&state).await;
    let request = |id: &str, text: &str| {
        json!({
            "jsonrpc":"2.0","id":id,"method":"session/prompt",
            "params":{"sessionId":"primary","prompt":[{"type":"text","text":text}],
                      "_meta":{"nexus":{"clientMessageId":"first-message"}}}
        })
        .to_string()
    };
    write_raw(&mut client, &request("original", "hello")).await;
    let _prompt = dependent_native(&mut observed).await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), read_raw(&mut client))
            .await
            .is_err()
    );
    // The native driver has the prompt, but its completion is still held. Retire
    // the public socket and wait until its dispatcher has revoked the driver.
    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !held.driver.revoked.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    held.release.add_permits(1);
    task.await.unwrap().unwrap();
    let (fresh, _driver, _incoming_again, mut retry_writes) = held_connection().await;
    state.acp_sessions = fresh.acp_sessions;
    let (mut client, task) = held_open(&state).await;
    write_raw(&mut client, &request("retry", "hello")).await;
    let replay = dependent_frame(&mut client).await;
    assert_eq!(replay.method(), Some("_nexus/session/reception"));
    assert_eq!(replay.value()["params"]["stage"], "terminal_received");
    assert_eq!(replay.value()["params"]["requestId"], "retry");
    assert_eq!(replay.value()["params"]["admission"], "written");
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .await;
    write_raw(&mut client, &request("changed", "different")).await;
    assert!(dependent_frame(&mut client).await.value()["error"].is_object());
    assert!(retry_writes.try_recv().is_err());
    assert!(observed.try_recv().is_err());
    drop(client);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ordered_cancel_depends_on_held_prompt_send_without_closing_or_blocking_ingress() {
    let (state, held, incoming, mut observed) = held_connection().await;
    let driver = held.driver.clone();
    let (mut client, server) = tokio::io::duplex(1024);
    let mut bridge = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"held"}]}}"#).await;
    held.entered.notified().await;
    let prompt = dependent_native(&mut observed).await;
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .await;
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"probe","method":"initialize","params":{"protocolVersion":1}}"#,
    )
    .await;
    let probe = tokio::select! {
        result=observed.recv()=>result,
        result=&mut bridge=>{result.unwrap().unwrap();None},
        _=tokio::time::sleep(std::time::Duration::from_secs(3))=>None,
    };
    let alive = probe
        .as_ref()
        .is_some_and(|m| m.method() == Some("initialize"));
    if alive {
        assert!(
            observed.try_recv().is_err(),
            "cancel cannot overtake held prompt completion"
        );
        held.release.add_permits(1);
        let cancel = tokio::time::timeout(std::time::Duration::from_secs(3), observed.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancel.method(), Some("session/cancel"));
        incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,&json!({"jsonrpc":"2.0","id":prompt.id().unwrap(),"result":{"stopReason":"cancelled"}}).to_string()).unwrap())).await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
            .await
            .unwrap();
        assert!(result.raw_json().contains("1e0"));
    }
    drop(client);
    if !bridge.is_finished() {
        tokio::time::timeout(std::time::Duration::from_secs(3), &mut bridge)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    assert!(
        alive,
        "ordered cancel closed the channel while its exact prompt send was pending"
    );
}

#[tokio::test]
async fn completed_owner_survives_delayed_cancel_authority_without_dispatcher_gate_deadlock() {
    let (mut state, held, incoming, mut observed) = held_connection().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let mut bridge = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"old"}]}}"#).await;
    held.entered.notified().await;
    let original = dependent_native(&mut observed).await;
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .await;
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"probe","method":"initialize","params":{"protocolVersion":1}}"#,
    )
    .await;
    assert_eq!(
        dependent_native(&mut observed).await.method(),
        Some("initialize")
    );
    incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,&json!({"jsonrpc":"2.0","id":original.id().unwrap(),"result":{"stopReason":"end_turn","_meta":{"exact":9007199254740993i64}}}).to_string()).unwrap())).await.unwrap();
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(terminal.value()["result"]["stopReason"], "end_turn");
    assert!(terminal.raw_json().contains("1e0"));
    held.driver.received.notified().await; // consume the exact terminal receipt signal
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"successor"}]}}"#).await;
    let refusal = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    assert!(refusal.value().get("error").is_some());
    assert!(
        observed.try_recv().is_err(),
        "successor cannot enter while dependent cancel remains"
    );
    let (gate, holder) = hold_lifecycle_boundary(&mut state).await;
    held.release.add_permits(1);
    incoming
        .send(AcpDriverMessage::Message(
            AcpMessage::parse(1, r#"{"jsonrpc":"2.0","method":"_fixture/notice"}"#).unwrap(),
        ))
        .await
        .unwrap();
    // Biased operations poll original Done::Send, then its dependent authority
    // waiter, before taking this native input. No scheduler sleep/polling oracle.
    held.driver.received.notified().await;
    gate.release.notify_one();
    holder.await.unwrap();
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), &mut bridge).await;
    let independent = joined.is_ok();
    drop(client);
    if let Ok(result) = joined {
        result.unwrap().unwrap();
    } else {
        tokio::time::timeout(std::time::Duration::from_secs(3), &mut bridge)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert!(
        observed.try_recv().is_err(),
        "completed owner must produce zero cancel/successor native admissions"
    );
    assert!(
        independent,
        "selected native validation must not stop polling the earlier cancel authority waiter"
    );
}

async fn held_open(
    state: &AppState,
) -> (
    tokio::io::DuplexStream,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let (mut client, server) = tokio::io::duplex(1024);
    let bridge = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    (client, bridge)
}
async fn test_result(
    incoming: &tokio::sync::mpsc::Sender<AcpDriverMessage>,
    request: &AcpMessage,
    result: serde_json::Value,
) {
    incoming
        .send(AcpDriverMessage::Message(
            AcpMessage::parse(
                1,
                &json!({"jsonrpc":"2.0","id":request.id().unwrap(),"result":result}).to_string(),
            )
            .unwrap(),
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn cancel_flush_retains_owner_but_not_callback_config_or_update_progress() {
    let (state, held, incoming, mut observed) = held_connection().await;
    held.hold_cancel.store(true, Ordering::SeqCst);
    let (mut client, bridge) = held_open(&state).await;
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"old"}]}}"#).await;
    held.entered.notified().await;
    let original = dependent_native(&mut observed).await;
    held.release.add_permits(1);
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#,
    )
    .await;
    held.cancel_entered.notified().await;
    assert_eq!(
        dependent_native(&mut observed).await.method(),
        Some("session/cancel")
    );
    test_result(&incoming, &original, json!({"stopReason":"end_turn"})).await;
    assert_eq!(
        dependent_frame(&mut client).await.value()["result"]["stopReason"],
        "end_turn"
    );
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"refuse not queue"}]}}"#).await;
    assert!(dependent_frame(&mut client)
        .await
        .value()
        .get("error")
        .is_some());
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":"config","method":"session/set_mode","params":{"sessionId":"primary","modeId":"offered-test-mode"}}"#).await;
    let config = dependent_native(&mut observed).await;
    assert_eq!(config.method(), Some("session/set_mode"));
    test_result(&incoming, &config, json!({})).await;
    assert_eq!(
        dependent_frame(&mut client).await.id(),
        Some(&json!("config"))
    );
    let permission=AcpMessage::parse(1,r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"test"},"options":[{"optionId":"allow-once","name":"Once","kind":"allow_once"}]}}"#).unwrap();
    incoming
        .send(AcpDriverMessage::Request {
            message: permission,
            responder: Arc::new(Responder(held.driver.sent.clone())),
        })
        .await
        .unwrap();
    let callback = dependent_frame(&mut client).await;
    write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#,callback.id().unwrap())).await;
    assert_eq!(
        dependent_native(&mut observed).await.id(),
        Some(&json!(9007199254740993i64))
    );
    incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"duplex"}}}}"#).unwrap())).await.unwrap();
    assert_eq!(
        dependent_frame(&mut client).await.method(),
        Some("session/update")
    );
    held.cancel_release.add_permits(1);
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"barrier","method":"initialize","params":{"protocolVersion":1}}"#,
    )
    .await;
    let barrier = dependent_native(&mut observed).await;
    assert_eq!(barrier.method(), Some("initialize"));
    test_result(&incoming, &barrier, json!({"protocolVersion":1})).await;
    let _ = dependent_frame(&mut client).await;
    held.release.add_permits(1);
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"new after settle"}]}}"#).await;
    let successor = dependent_native(&mut observed).await;
    assert_eq!(successor.method(), Some("session/prompt"));
    test_result(&incoming, &successor, json!({"stopReason":"end_turn"})).await;
    assert_eq!(dependent_frame(&mut client).await.id(), Some(&json!(3)));
    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(3), bridge)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(held.driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dependent_cancel_context_failure_authority_shutdown_and_control_limits_are_zero_effect() {
    for cause in [
        "wrong-primary",
        "wrong-child",
        "failed-unemitted",
        "caller-retired",
        "shutdown",
        "third-control",
    ] {
        let (state, held, _incoming, mut observed) = held_connection().await;
        held.fail_prompt
            .store(cause == "failed-unemitted", Ordering::SeqCst);
        let (mut client, mut bridge) = held_open(&state).await;
        let context = if cause == "wrong-child" {
            "context-child"
        } else {
            "primary"
        };
        write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"{context}","prompt":[{{"type":"text","text":"owned"}}]}}}}"#)).await;
        held.entered.notified().await;
        if cause != "failed-unemitted" {
            assert_eq!(
                dependent_native(&mut observed).await.method(),
                Some("session/prompt")
            );
        }
        let cancel_context = if cause == "wrong-primary" {
            "context-child"
        } else {
            "primary"
        };
        let cancel = format!(
            r#"{{"jsonrpc":"2.0","method":"session/cancel","params":{{"sessionId":"{cancel_context}"}}}}"#
        );
        write_raw(&mut client, &cancel).await;
        if !cause.starts_with("wrong-") {
            if cause == "third-control" {
                write_raw(&mut client, &cancel).await;
            }
            write_raw(&mut client,r#"{"jsonrpc":"2.0","id":"probe","method":"initialize","params":{"protocolVersion":1}}"#).await;
            assert_eq!(
                dependent_native(&mut observed).await.method(),
                Some("initialize"),
                "{cause}"
            );
            match cause {
                "third-control" => write_raw(&mut client, &cancel).await,
                "caller-retired" => {
                    Sessions::new(&state.store)
                        .set_tier(&SessionId("channel-runtime".into()), "admin")
                        .await
                        .unwrap();
                    held.release.add_permits(1);
                }
                "shutdown" => {
                    let home = tempfile::tempdir().unwrap();
                    daemon_ipc::spawn_daemon_ipc(
                        state.clone(),
                        "dependent-fixture".into(),
                        home.path(),
                    )
                    .unwrap()
                    .shutdown()
                    .await;
                }
                _ => held.release.add_permits(1),
            }
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), &mut bridge)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            observed.try_recv().is_err(),
            "no native cancel/successor ({cause})"
        );
        assert_eq!(held.driver.closed.load(Ordering::SeqCst), 1, "{cause}");
        drop(client);
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for EnginePort {
    async fn attach_acp(
        &self,
        _: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        self.0.attach_acp(target).await
    }
}

#[tokio::test]
async fn real_native_fake_peer_permission_exchange_uses_exact_ticket_through_core_socket() {
    use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
    let (mut state, _native) = fixture().await;
    let engine = Arc::new(AcpEngine::new());
    engine
        .spawn_and_initialize(&HarnessCommand {
            program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
            env: vec![
                ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
                ("FAKE_ACP_PROTOCOL_PERMISSION".into(), "1".into()),
                ("FAKE_ACP_PROTOCOL_SPLIT_WRITES".into(), "1".into()),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .unwrap();
    state.acp_sessions = Arc::new(EnginePort(engine.clone()));
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert!(ack.error.is_none(), "{ack:?}");
    assert_eq!(ack.result.unwrap()["target"]["conversationId"], "primary");
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"fixture only"}]}}"#).await;
    let permission = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(permission.method(), Some("session/request_permission"));
    assert!(permission.id().unwrap().is_string());
    write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}}}}}}"#,permission.id().unwrap())).await;
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(result.value()["result"]["stopReason"], "end_turn");
    assert!(result.raw_json().contains("\"id\":1e0"));
    assert_eq!(
        result.value()["result"]["_meta"]["permission_response"]["id"],
        json!(9007199254740993i64)
    );
    drop(client);
    task.await.unwrap().unwrap();
    engine.kill().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn real_native_partial_prompt_write_keeps_ordered_cancel_and_callback_ingress_owned() {
    use futures::FutureExt;
    use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let capacity: usize = std::fs::read_to_string("/proc/sys/fs/pipe-max-size")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // The fake's default BufReader can read ahead 8 KiB after consuming its one
    // parsed prefix byte. Even that plus the pipe ceiling cannot hold this frame.
    assert!(
        capacity + 8 * 1024 < 2 * 1024 * 1024,
        "fixture requires pipe ceiling + read-ahead below its bounded prompt"
    );
    for native_eof in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let gate_path = home.path().join("native-gate.sock");
        let listener = tokio::net::UnixListener::bind(&gate_path).unwrap();
        let witness = home.path().join("wire.ndjson");
        let engine = Arc::new(AcpEngine::new());
        engine
            .spawn_and_initialize(&HarnessCommand {
                program: env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
                env: vec![
                    ("FAKE_ACP_SESSION_PROTOCOL".into(), "1".into()),
                    (
                        "FAKE_ACP_PROTOCOL_PREFIX_BARRIER".into(),
                        gate_path.to_string_lossy().into(),
                    ),
                    ("FAKE_ACP_PROTOCOL_PREFIX_PERMISSION".into(), "1".into()),
                    ("FAKE_ACP_PROTOCOL_HOLD_PROMPT".into(), "1".into()),
                    (
                        "FAKE_ACP_PROTOCOL_WIRE_WITNESS".into(),
                        witness.to_string_lossy().into(),
                    ),
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        engine
            .new_session(None, &LaunchCtx::default())
            .await
            .unwrap();
        let (mut state, _) = fixture().await;
        state.acp_sessions = Arc::new(EnginePort(engine.clone()));
        let (mut client, server) = tokio::io::duplex(1024);
        let mut bridge = tokio::spawn(serve_connection(server, state, "boot".into()));
        daemon_ipc::write_request_frame(&mut client, &request())
            .await
            .unwrap();
        assert!(daemon_ipc::read_response_frame(&mut client)
            .await
            .unwrap()
            .error
            .is_none());
        // Default child-stdio pipe is not enlarged by AcpEngine. On Linux its capacity
        // is <= pipe-max-size; this frame deliberately exceeds that actual ceiling.
        let raw = format!(
            r#"{{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{}"}}]}}}}"#,
            "x".repeat(2 * 1024 * 1024)
        );
        // Write the large test frame without seven-byte fixture chunking overhead.
        client.write_u32(raw.len() as u32).await.unwrap();
        client.write_all(raw.as_bytes()).await.unwrap();
        let (mut gate, _) =
            tokio::time::timeout(std::time::Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap();
        let mut byte = [0];
        gate.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte, b"P"[0..1]);
        let outcome=std::panic::AssertUnwindSafe(async {
    let held=tokio::time::timeout(std::time::Duration::from_secs(3),read_raw(&mut client)).await.unwrap();
    assert_eq!(held.method(),Some("_fixture/native_write_held"));
    // Cancel is sent while native stdin has consumed only a prefix, not after any
    // prompt receipt/result. Native callback delivery is independent of that write.
    write_raw(&mut client,r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#).await;
    let permission=tokio::time::timeout(std::time::Duration::from_secs(3),read_raw(&mut client)).await.unwrap();
    assert_eq!(permission.method(),Some("session/request_permission"));
    write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":{},"result":{{"outcome":{{"outcome":"selected","optionId":"allow-once"}},"_meta":{{"coreExplicitPrefixAnswer":1e0}}}}}}"#,permission.id().unwrap())).await;
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":"probe","method":"initialize","params":{"protocolVersion":1}}"#).await;
    let probe=tokio::time::timeout(std::time::Duration::from_secs(3),read_raw(&mut client)).await;
    // Always release before asserting/closing; attachment close joins owned native writes.
    gate.write_all(if native_eof {b"X"} else {b"R"}).await.unwrap();
    let survived=probe.as_ref().is_ok_and(|p|p.method().is_none() && p.id()==Some(&json!("probe")));
    let result=if survived && !native_eof {Some(tokio::time::timeout(std::time::Duration::from_secs(3),read_raw(&mut client)).await.unwrap())} else {None};
    (survived,result)
    }).catch_unwind().await;
        // Release and join even when the behavioral assertion/decoder fails on old source.
        let _ = gate.write_all(b"R").await;
        let independently_closed = if native_eof {
            tokio::time::timeout(std::time::Duration::from_secs(3), &mut bridge)
                .await
                .ok()
        } else {
            None
        };
        let mut remaining = Vec::new();
        if native_eof && independently_closed.is_some() {
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                client.read_to_end(&mut remaining),
            )
            .await
            .unwrap()
            .unwrap();
        }
        drop(client);
        if independently_closed.is_none() {
            tokio::time::timeout(std::time::Duration::from_secs(3), &mut bridge)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        engine.kill().await;
        let (survived, result) = outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        assert!(survived,"early cancel must preserve update/callback delivery and cached RPC ingress while the real native write is held");
        let wire = std::fs::read_to_string(witness).unwrap();
        let frames: Vec<serde_json::Value> = wire
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        if native_eof {
            independently_closed
                .expect("partial native write failure must close/join without peer EOF")
                .unwrap()
                .unwrap();
            assert!(
                !remaining
                    .windows(b"\"cancelled\"".len())
                    .any(|bytes| bytes == b"\"cancelled\""),
                "never synthesize a cancelled result after partial native EOF"
            );
            assert!(frames.iter().all(|f| f["method"] != "session/cancel"));
            continue;
        }
        assert_eq!(result.unwrap().value()["result"]["stopReason"], "cancelled");
        assert!(wire.contains("\"coreExplicitPrefixAnswer\":1e0"));
        let prompt = frames
            .iter()
            .position(|f| f["method"] == "session/prompt")
            .unwrap();
        let cancel = frames
            .iter()
            .position(|f| f["method"] == "session/cancel")
            .unwrap();
        assert!(prompt < cancel);
        assert_eq!(
            frames
                .iter()
                .filter(|f| f["method"] == "session/cancel")
                .count(),
            1
        );
        assert!(
        frames.iter().any(|f| f["id"] == json!(9007199254740993i64)
            && f["result"]["outcome"]["optionId"] == "allow-once"
            && f["result"]["_meta"]
                .get("coreExplicitPrefixAnswer")
                .is_some()),
        "exact explicit callback answer, not AutoApprove, flushes only after native writer release"
    );
    }
}

/// Opt-in cross-process proof endpoint: an empty disposable temp home, in-memory Store, and the
/// Cargo-built native fake peer only. `proof-ready.json` never contains the endpoint boot token.
#[tokio::test]
#[ignore = "explicit disposable Core/Gateway live ACP channel proof fixture"]
async fn disposable_core_channel_endpoint_fixture() {
    disposable_core_channel_fixture(false).await
}

/// The same disposable endpoint with the context-descriptor seam supportable: an engine-backed
/// driver built with a harness id, public secondary creation granted only in the disposable
/// home, and `agent.acp.state` read from that same engine as the production adapter registry
/// does. `proof-ready.json` additionally names the workspace a client `session/new` must use.
#[tokio::test]
#[ignore = "explicit disposable Core/Gateway live ACP context-descriptor proof fixture"]
async fn disposable_core_channel_context_fixture() {
    disposable_core_channel_fixture(true).await
}

/// Fixture composition only: the daemon state read reaches the attached engine. This fixture
/// never executes bus turns, launches or removals.
struct EngineState(Arc<nexus_agent::adapter::engine::AcpEngine>);
#[async_trait::async_trait]
impl AgentTurnExecutionPort for EngineState {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        Err(not_in_fixture())
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        Err(not_in_fixture())
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        Err(not_in_fixture())
    }
    async fn acp_state(&self, _: &SessionId) -> PortResult<serde_json::Value> {
        self.0.acp_state().await
    }
}
fn not_in_fixture() -> ContractError {
    ContractError {
        code: codes::METHOD_NOT_FOUND,
        message: "not part of the disposable channel fixture".into(),
    }
}

async fn disposable_core_channel_fixture(context: bool) {
    use nexus_agent::adapter::engine::{AcpEngine, AcpSessionCreation, HarnessCommand, LaunchCtx};
    use std::{
        io::Write,
        path::{Component, PathBuf},
        time::Duration,
    };
    let home = PathBuf::from(
        std::env::var("ACP_CHANNEL_PROOF_HOME")
            .expect("ACP_CHANNEL_PROOF_HOME must name an empty disposable temp directory"),
    );
    assert!(
        home.is_absolute()
            && !home
                .components()
                .any(|part| matches!(part, Component::ParentDir)),
        "fixture home must be an absolute temp path without parent traversal"
    );
    let temp = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let parent = std::fs::canonicalize(home.parent().expect("fixture home parent")).unwrap();
    assert!(
        parent.starts_with(&temp),
        "fixture home must be inside the disposable temp directory"
    );
    match std::fs::symlink_metadata(&home) {
        Ok(metadata) => assert!(
            metadata.is_dir() && !metadata.file_type().is_symlink(),
            "fixture home must be a real directory"
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir(&home).unwrap()
        }
        Err(error) => panic!("fixture home validation failed: {error}"),
    }
    let home = std::fs::canonicalize(home).unwrap();
    assert!(
        home != temp
            && home.starts_with(&temp)
            && std::fs::read_dir(&home).unwrap().next().is_none(),
        "fixture home must be empty and disposable; never use a live Nexus home"
    );
    if let Some(ambient_home) = std::env::var_os("NEXUS_HOME") {
        assert_eq!(
            PathBuf::from(ambient_home),
            home,
            "unset inherited NEXUS_HOME or explicitly select the disposable proof home"
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    // Only the context mode builds the driver with a harness id, which the seam requires.
    let engine = Arc::new(if context {
        AcpEngine::for_harness(HarnessId::new("fixture-backend").unwrap())
    } else {
        AcpEngine::new()
    });
    let workspace = home.display().to_string();
    let mut listener = None;
    let ready = home.join("proof-ready.json");
    let ready_tmp = home.join("proof-ready.json.tmp");
    let outcome=tokio::time::timeout(Duration::from_secs(60),async {
        let (mut state,_native)=fixture().await;
        // AcpEngine scrubs inherited NEXUS_*/harness-home identity before these explicit flags.
        let mut env:Vec<(String,String)>=vec![("FAKE_ACP_SESSION_PROTOCOL".into(),"1".into()),("FAKE_ACP_PROTOCOL_PERMISSION".into(),"1".into()),("FAKE_ACP_PROTOCOL_SPLIT_WRITES".into(),"1".into())];
        // Context mode only: each primary prompt first emits native lookalikes of the
        // Gateway-owned `_nexus/context/` methods (one with an escaped spelling), then an
        // ordinary extension notice as a barrier, before its permission callback.
        if context {
            env.push(("FAKE_ACP_PROTOCOL_NOTIFICATIONS".into(),r#"[{"jsonrpc":"2.0","method":"_nexus/context/alias","params":{"sessionId":"fake-session-1","alias":"acp_22222222-2222-4222-8222-222222222222"}},{"jsonrpc":"2.0","method":"_nexus/context/alias","params":{"sessionId":"fake-session-1","alias":"acp_33333333-3333-4333-8333-333333333333"}},{"jsonrpc":"2.0","method":"_nexus/context/resolve","params":{"sessionId":"fake-session-1","alias":"acp_22222222-2222-4222-8222-222222222222"}},{"jsonrpc":"2.0","method":"_fixture/after_lookalike","params":{"sessionId":"fake-session-1"}}]"#.into()));
        }
        engine.spawn_and_initialize(&HarnessCommand {
            program:env!("CARGO_BIN_EXE_nexus_model_fixture_acp").into(),
            cwd:Some(workspace.clone()),
            env,
            ..Default::default()
        }).await.map_err(|error|error.to_string())?;
        if context {
            engine.new_session(Some(&workspace),&LaunchCtx {cwd:Some(workspace.clone()),acp_session_creation:AcpSessionCreation::RestrictedWorkspace,..Default::default()}).await.map_err(|error|error.to_string())?;
            state.agent=Arc::new(EngineState(engine.clone()));
        } else {
            engine.new_session(None,&LaunchCtx::default()).await.map_err(|error|error.to_string())?;
        }
        state.acp_sessions=Arc::new(EnginePort(engine.clone()));
        listener=Some(daemon_ipc::spawn_daemon_ipc(state,"disposable-core-channel-proof".into(),&home).map_err(|error|error.to_string())?);
        let mut public=json!({"version":1,"binding":{"agentId":"channel-agent","runtimeId":"channel-runtime","sessionId":"channel-runtime"},"conversationId":"primary","caller":request().caller.expect("fixture caller"),"stopFile":"stop"});
        if context {public["workspace"]=json!(workspace);}
        let mut options=std::fs::OpenOptions::new();options.write(true).create_new(true);
        #[cfg(unix)] {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file=options.open(&ready_tmp).map_err(|error|error.to_string())?;
        file.write_all(serde_json::to_string(&public).unwrap().as_bytes()).map_err(|error|error.to_string())?;
        file.sync_all().map_err(|error|error.to_string())?;
        std::fs::rename(&ready_tmp,&ready).map_err(|error|error.to_string())?;
        println!("ACP_CHANNEL_PROOF_READY {}",home.display());
        while !home.join("stop").exists() {tokio::time::sleep(Duration::from_millis(20)).await;}
        Ok::<(),String>(())
    }).await;
    // Revoke and join socket/attachment writes before terminating the fixture-owned fake peer.
    if let Some(listener) = listener.take() {
        listener.shutdown().await;
    }
    #[cfg(target_os = "linux")]
    let pid = engine.spawned_pid();
    engine.kill().await;
    let actor_joined = tokio::time::timeout(Duration::from_secs(2), async {
        while !engine.acp_state().await.expect("native teardown snapshot")["initialize"].is_null() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let _ = std::fs::remove_file(&ready);
    let _ = std::fs::remove_file(&ready_tmp);
    assert!(
        actor_joined.is_ok(),
        "fixture native connection teardown did not settle after owned kill"
    );
    #[cfg(target_os = "linux")]
    if let Some(pid) = pid {
        assert!(
            nexus_common::process_ids::runtime_process_ids_for_pid(pid).is_none(),
            "fixture-owned native peer must be reaped before returning"
        );
    }
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(error)) => panic!("disposable channel fixture failed after cleanup: {error}"),
        Err(_) => panic!(
            "disposable channel fixture needs stop within 60 seconds; owned cleanup completed"
        ),
    }
}

#[tokio::test]
async fn wrong_direction_requests_are_correlated_without_native_effects() {
    let (state, _driver, _incoming, mut observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(&mut client,r#"{"jsonrpc":"2.0","id":null,"method":"fs/read_text_file","params":{"sessionId":"primary","path":"/fixture-only"}}"#).await;
    let rejected = read_raw(&mut client).await;
    assert_eq!(rejected.id(), Some(&json!(null)));
    assert_eq!(rejected.value()["error"]["code"], -32601);
    assert!(observed.try_recv().is_err());
    drop(client);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn unsupported_and_malformed_cancel_notifications_close_without_answer_or_effect() {
    use tokio::io::AsyncReadExt;
    // T-1214: a well-formed unowned `session/cancel` is now a no-op that keeps the channel open
    // (idle_and_after_turn_cancel_notifications_are_noops_that_keep_the_channel_open). Unsupported
    // notifications and malformed cancels still fail-close.
    for raw in [
        r#"{"jsonrpc":"2.0","method":"_unsupported_notice"}"#,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{}}"#,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":""}}"#,
        r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":7}}"#,
    ] {
        let (state, driver, _incoming, mut observed) = live().await;
        let (mut client, server) = tokio::io::duplex(1024);
        let task = tokio::spawn(serve_connection(server, state, "boot".into()));
        daemon_ipc::write_request_frame(&mut client, &request())
            .await
            .unwrap();
        assert!(daemon_ipc::read_response_frame(&mut client)
            .await
            .unwrap()
            .error
            .is_none());
        write_raw(&mut client, raw).await;
        let mut byte = [0];
        let eof =
            tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte)).await;
        drop(client);
        task.await.unwrap().unwrap();
        assert!(
            eof.is_ok(),
            "unsupported notification must explicitly fail-close, never silently disappear"
        );
        assert_eq!(
            eof.unwrap().unwrap(),
            0,
            "notification must not receive an error or result frame"
        );
        assert!(observed.try_recv().is_err());
        assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    }
}

/// T-1214: ACP `session/cancel` is a notification. With nothing of ours in flight (an
/// idle attachment, or a turn that has already ended: a Stop racing the turn end) it is a no-op:
/// never forwarded to native, never answered, and the channel stays open for the next prompt.
#[tokio::test]
async fn idle_and_after_turn_cancel_notifications_are_noops_that_keep_the_channel_open() {
    let (state, driver, incoming, mut observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let cancel = r#"{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}"#;
    // Round 1: cancel while idle. Round 2: cancel right after round 1's turn ended.
    for (round, text) in [(1, "after idle cancel"), (2, "after post-turn cancel")] {
        write_raw(&mut client, cancel).await;
        write_raw(&mut client, &format!(r#"{{"jsonrpc":"2.0","id":"p{round}","method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"text","text":"{text}"}}]}}}}"#)).await;
        let forwarded = tokio::time::timeout(std::time::Duration::from_secs(2), observed.recv())
            .await
            .expect("the channel must stay open and admit the next prompt")
            .unwrap();
        assert_eq!(
            forwarded.method(),
            Some("session/prompt"),
            "an unowned cancel must never reach native (round {round})"
        );
        incoming
            .send(AcpDriverMessage::Message(
                AcpMessage::parse(
                    1,
                    &format!(
                        r#"{{"jsonrpc":"2.0","id":{},"result":{{"stopReason":"end_turn"}}}}"#,
                        forwarded.id().unwrap()
                    ),
                )
                .unwrap(),
            ))
            .await
            .unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
            .await
            .expect("prompt result, never a reply to the cancel notification");
        assert_eq!(
            result.id(),
            Some(&json!(format!("p{round}"))),
            "{}",
            result.raw_json()
        );
        assert_eq!(result.value()["result"]["stopReason"], "end_turn");
    }
    assert!(
        observed.try_recv().is_err(),
        "no native effect from either cancel"
    );
    assert_eq!(
        driver.closed.load(Ordering::SeqCst),
        0,
        "channel must still be open"
    );
    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn numerically_ambiguous_outstanding_ids_close_without_second_submission() {
    use tokio::io::AsyncReadExt;
    let (state, _driver, _incoming, mut observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    for id in ["-0", "0e0"] {
        write_raw(&mut client,&format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"session/prompt","params":{{"sessionId":"primary","prompt":[]}}}}"#)).await;
        if id == "-0" {
            assert!(observed.recv().await.is_some());
        }
    }
    let mut byte = [0];
    assert_eq!(client.read(&mut byte).await.unwrap(), 0);
    task.await.unwrap().unwrap();
    assert!(observed.try_recv().is_err());
}

#[tokio::test]
async fn production_frame_ceiling_preserves_large_image_capacity() {
    use tokio::io::AsyncWriteExt;
    let (state, _driver, _incoming, mut observed) = live().await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert_eq!(
        ack.result.unwrap()["limits"]["maxFrameBytes"],
        16 * 1024 * 1024
    );
    let raw = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{{"sessionId":"primary","prompt":[{{"type":"image","mimeType":"image/png","data":"{}"}}]}}}}"#,
        "A".repeat(1024 * 1024 + 4)
    );
    AcpMessage::parse(1, &raw).unwrap();
    client.write_u32(raw.len() as u32).await.unwrap();
    client.write_all(raw.as_bytes()).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(3), observed.recv())
            .await
            .unwrap()
            .unwrap()
            .raw_json()
            .len()
            > 1024 * 1024
    );
    drop(client);
    task.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_also_unblocks_a_legacy_ack_writer_without_changing_ordinary_framing() {
    use tokio::io::AsyncReadExt;
    for bad_open in [false, true] {
        let (state, _native) = fixture().await;
        let home = tempfile::tempdir().unwrap();
        let handle =
            daemon_ipc::spawn_daemon_ipc(state.clone(), "ordinary-boot".into(), home.path())
                .unwrap();
        let (mut client, server) = tokio::io::duplex(1);
        let mut task = tokio::spawn(serve_connection(server, state, "boot".into()));
        let mut req = request();
        if bad_open {
            req.token = "stale".into();
        } else {
            req.call = DaemonIpcCall::Query {
                method: "whoami".into(),
                params: json!({}),
            };
        }
        daemon_ipc::write_request_frame(&mut client, &req)
            .await
            .unwrap();
        client.read_u8().await.unwrap(); // The writer has begun its ACK and is now blocked.
        handle.shutdown().await;
        let joined = tokio::time::timeout(std::time::Duration::from_secs(2), &mut task).await;
        if joined.is_err() {
            task.abort();
            let _ = task.await;
        }
        assert!(
            joined.is_ok(),
            "shutdown must not retain a blocked one-response IPC writer"
        );
    }
}

async fn delegate(state: &AppState, role: &str) -> DaemonIpcCaller {
    use nexus_store::repos::{AgentAccessGrants, NewAgentAccessGrant};
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("delegate".into()),
            name: Some("delegate".into()),
            agent: None,
            kind: "human".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("delegate-key".into()),
            cwd: None,
            project: "demo".into(),
            transport: None,
        })
        .await
        .unwrap();
    AgentAccessGrants::new(&state.store)
        .grant(NewAgentAccessGrant {
            agent_id: "channel-agent".into(),
            principal_project: "demo".into(),
            principal_name: "delegate".into(),
            principal_session_id: Some("delegate".into()),
            principal_agent_id: None,
            role: role.into(),
            granted_by_name: "operator".into(),
            granted_by_project: "demo".into(),
        })
        .await
        .unwrap();
    DaemonIpcCaller {
        name: Some("delegate".into()),
        project: "demo".into(),
        session_id: Some("delegate".into()),
        runtime_id: Some("delegate".into()),
        agent_id: None,
        client_key: Some("delegate-key".into()),
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

#[tokio::test]
async fn bound_viewer_cannot_request_control_or_claim_callback_authority() {
    let (state, native) = fixture().await;
    let mut req = request();
    req.caller = Some(delegate(&state, "viewer").await);
    assert_eq!(
        exchange(state.clone(), req.clone())
            .await
            .error
            .unwrap()
            .code,
        codes::UNAUTHORIZED
    );
    if let DaemonIpcCall::Query { params, .. } = &mut req.call {
        params["access"] = json!("observe");
    }
    assert!(exchange(state, req).await.error.is_some());
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn revoked_coowner_grant_cannot_answer_an_already_disclosed_callback() {
    use tokio::io::AsyncReadExt;
    let (state, driver, incoming, _observed) = live().await;
    let mut req = request();
    req.caller = Some(delegate(&state, "co_owner").await);
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &req)
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let (answer, mut answers) = tokio::sync::mpsc::channel(1);
    incoming
        .send(AcpDriverMessage::Request {
            message: AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":42,"method":"_permission"}"#)
                .unwrap(),
            responder: Arc::new(Responder(answer)),
        })
        .await
        .unwrap();
    let callback = read_raw(&mut client).await;
    nexus_store::repos::AgentAccessGrants::new(&state.store)
        .revoke("channel-agent", "demo", "delegate")
        .await
        .unwrap();
    write_raw(
        &mut client,
        &format!(
            r#"{{"jsonrpc":"2.0","id":{},"result":{{}}}}"#,
            callback.id().unwrap()
        ),
    )
    .await;
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(answers.recv().await.is_none());
    task.await.unwrap().unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn exact_trusted_local_operator_proof_reaches_native_but_lookalikes_do_not() {
    let (state, native) = fixture().await;
    let mut req = request();
    let proof = DaemonIpcCaller {
        name: Some("operator".into()),
        project: "demo".into(),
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
    };
    req.caller = Some(proof.clone());
    assert!(exchange(state.clone(), req.clone()).await.error.is_some());
    assert_eq!(native.attaches.load(Ordering::SeqCst), 1);
    for proof in [
        DaemonIpcCaller {
            locality: Locality::External,
            ..proof.clone()
        },
        DaemonIpcCaller {
            agent_id: Some("forged".into()),
            ..proof.clone()
        },
        DaemonIpcCaller {
            runtime_id: Some("old".into()),
            ..proof
        },
    ] {
        req.caller = Some(proof);
        assert_eq!(
            exchange(state.clone(), req.clone())
                .await
                .error
                .unwrap()
                .code,
            codes::UNAUTHORIZED
        );
    }
    assert_eq!(native.attaches.load(Ordering::SeqCst), 1);
}

#[derive(Default)]
struct HeldLifecycleBoundary {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl AgentTurnExecutionPort for HeldLifecycleBoundary {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("not a prompt fixture")
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("must not launch")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("must not remove")
    }
    async fn acp_call(
        &self,
        _: &SessionId,
        _: &str,
        _: serde_json::Value,
    ) -> Result<serde_json::Value, RpcError> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(json!({}))
    }
    async fn acp_state(&self, _: &SessionId) -> PortResult<serde_json::Value> {
        Ok(json!({}))
    }
}
async fn hold_lifecycle_boundary(
    state: &mut AppState,
) -> (Arc<HeldLifecycleBoundary>, tokio::task::JoinHandle<()>) {
    let held = Arc::new(HeldLifecycleBoundary::default());
    state.agent = held.clone();
    let state = state.clone();
    let task = tokio::spawn(async move {
        // Hold the canonical runtime_revive_gate via acp_session_call (read-only
        // acp_session_state intentionally stopped acquiring that gate).
        state
            .acp_session_call(
                // The local operator (a human admin): since T-1234 2(b) a non-human admin's reach
                // stops at protected agents, and this fixture's runtime is admin-tier.
                &Caller {
                    agent_id: None,
                    session: SessionId("local-operator".into()),
                    name: "operator".into(),
                    project: "demo".into(),
                    tier: Tier::Admin,
                    locality: Locality::Local,
                    access: None,
                    principal_id: None,
                },
                nexus::daemon::services::acp_session::CallRequest {
                    agent_id: "channel-agent".into(),
                    expected_session_id: "channel-runtime".into(),
                    method: "session/set_mode".into(),
                    params: json!({"sessionId": "channel-runtime", "modeId": "default"}),
                },
            )
            .await
            .unwrap();
    });
    held.entered.notified().await;
    (held, task)
}

#[cfg(unix)]
async fn connect_listener(
    state: AppState,
) -> (
    tempfile::TempDir,
    daemon_ipc::DaemonIpcHandle,
    tokio::net::UnixStream,
) {
    let home = tempfile::tempdir().unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state, "stalled-boundary".into(), home.path()).unwrap();
    let mut client = tokio::net::UnixStream::connect(&handle.endpoint().path)
        .await
        .unwrap();
    let mut req = request();
    req.token = handle.endpoint().token.clone();
    daemon_ipc::write_request_frame(&mut client, &req)
        .await
        .unwrap();
    (home, handle, client)
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_does_not_wait_for_an_open_blocked_at_the_lifecycle_gate() {
    let (mut state, native) = fixture().await;
    let (held, holder) = hold_lifecycle_boundary(&mut state).await;
    let (_home, handle, mut client) = connect_listener(state).await;
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(30),
        daemon_ipc::read_response_frame(&mut client)
    )
    .await
    .is_err());
    let joined = tokio::time::timeout(std::time::Duration::from_secs(1), handle.shutdown()).await;
    held.release.notify_one();
    holder.await.unwrap();
    assert!(
        joined.is_ok(),
        "shutdown must interrupt accepted open before lifecycle gate acquisition"
    );
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
}

struct PendingAttach {
    entered: tokio::sync::Notify,
    dropped: std::sync::atomic::AtomicBool,
}
struct AttachPoll<'a>(&'a std::sync::atomic::AtomicBool);
impl Drop for AttachPoll<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for PendingAttach {
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        let _poll = AttachPoll(&self.dropped);
        self.entered.notify_one();
        // Deliberately stalled BEFORE obtaining any attachment or native effect.
        std::future::pending().await
    }
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_cancels_a_preownership_backend_attach_without_waiting_for_it() {
    let (mut state, native) = fixture().await;
    let stalled = Arc::new(PendingAttach {
        entered: Default::default(),
        dropped: Default::default(),
    });
    state.acp_sessions = stalled.clone();
    let (_home, handle, _client) = connect_listener(state).await;
    stalled.entered.notified().await;
    let joined = tokio::time::timeout(std::time::Duration::from_secs(1), handle.shutdown()).await;
    assert!(
        joined.is_ok(),
        "shutdown must interrupt the backend's preownership attach wait"
    );
    assert!(stalled.dropped.load(Ordering::SeqCst));
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_interrupts_a_selected_incoming_disclosure_boundary_while_gate_is_held() {
    let (mut state, driver, incoming, _observed) = live().await;
    let (_home, handle, mut client) = connect_listener(state.clone()).await;
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    let (held, holder) = hold_lifecycle_boundary(&mut state).await;
    incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,r#"{"jsonrpc":"2.0","method":"_fixture/disclosure","params":{"private":"must not disclose"}}"#).unwrap())).await.unwrap();
    driver.received.notified().await;
    let joined = tokio::time::timeout(std::time::Duration::from_secs(1), handle.shutdown()).await;
    held.release.notify_one();
    holder.await.unwrap();
    assert!(
        joined.is_ok(),
        "selected native receive must not retain an uncancellable validation/gate wait"
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    use tokio::io::AsyncReadExt;
    let mut byte = [0];
    assert_eq!(client.read(&mut byte).await.unwrap(), 0);
}

#[cfg(unix)]
struct ShutdownOnReady {
    inner: Arc<dyn AcpSessionPort>,
    handle: std::sync::Mutex<Option<daemon_ipc::DaemonIpcHandle>>,
}
#[cfg(unix)]
#[async_trait::async_trait]
impl AcpSessionPort for ShutdownOnReady {
    async fn attach_acp(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        let attachment = self.inner.attach_acp(caller, target).await?;
        drop(self.handle.lock().unwrap().take()); // Shutdown exactly as owned attachment becomes Ready.
        Ok(attachment)
    }
}
#[cfg(unix)]
#[tokio::test]
async fn shutdown_after_attach_ownership_explicitly_closes_before_open_returns() {
    let (mut state, driver, _incoming, _observed) = live().await;
    driver.stall_close.store(true, Ordering::SeqCst);
    let ready = Arc::new(ShutdownOnReady {
        inner: state.acp_sessions.clone(),
        handle: Default::default(),
    });
    state.acp_sessions = ready.clone();
    let home = tempfile::tempdir().unwrap();
    *ready.handle.lock().unwrap() = Some(
        daemon_ipc::spawn_daemon_ipc(state.clone(), "ready-ownership".into(), home.path()).unwrap(),
    );
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        driver.close_entered.notified(),
    )
    .await
    .unwrap();
    assert!(
        !task.is_finished(),
        "open must retain owned attachment while explicit close is pending"
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 0);
    driver.close_release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(driver.revoked.load(Ordering::SeqCst));
    assert_eq!(
        driver.closed.load(Ordering::SeqCst),
        1,
        "owned Ready attachment must be close-joined, not merely dropped"
    );
}

struct RetiredOnReady(Arc<dyn AcpSessionPort>);
#[async_trait::async_trait]
impl AcpSessionPort for RetiredOnReady {
    async fn attach_acp(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        let attachment = self.0.attach_acp(caller, target).await?;
        attachment.revoke();
        Ok(attachment) // Acquired cleanup ownership, not a live success.
    }
}

#[cfg(unix)]
#[tokio::test]
async fn revoked_ready_is_not_acknowledged_and_shutdown_joins_its_blocked_cleanup() {
    let (mut state, driver, _incoming, mut observed) = live().await;
    driver.stall_close.store(true, Ordering::SeqCst);
    state.acp_sessions = Arc::new(RetiredOnReady(state.acp_sessions.clone()));
    let (_home, handle, mut client) = connect_listener(state).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        driver.close_entered.notified(),
    )
    .await
    .unwrap();
    let early_ack = tokio::time::timeout(
        std::time::Duration::from_millis(30),
        daemon_ipc::read_response_frame(&mut client),
    )
    .await;
    let mut shutdown = tokio::spawn(handle.shutdown());
    let premature = tokio::time::timeout(std::time::Duration::from_millis(30), &mut shutdown).await;
    driver.close_release.notify_one();
    if premature.is_err() {
        tokio::time::timeout(std::time::Duration::from_secs(1), shutdown)
            .await
            .unwrap()
            .unwrap();
    }
    assert!(
        early_ack.is_err(),
        "retired Ready ownership must not become a successful wire ACK"
    );
    assert!(
        premature.is_err(),
        "shutdown must join the acquired attachment's blocked close"
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    assert!(observed.try_recv().is_err());
}

struct GatedHeadedAcquire {
    inner: Arc<dyn AcpSessionPort>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl nexus_pty::HarnessInput for GatedHeadedAcquire {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("must not submit terminal text");
    }
    async fn attach_acp(&self, target: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.entered.notify_one();
        self.release.notified().await; // Still pre-ownership.
        self.inner
            .attach_acp(
                &Caller {
                    agent_id: None,
                    session: "operator".into(),
                    name: "operator".into(),
                    project: "demo".into(),
                    tier: Tier::Admin,
                    locality: Locality::Local,
                    access: None,
                    principal_id: None,
                },
                target,
            )
            .await
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stale_same_arc_headed_acquisition_hands_off_cleanup_for_shutdown_to_join() {
    use nexus::daemon::{pty_transport::PtyTransport, routed_acp_sessions::RoutedAcpSessionPort};
    let (mut state, driver, _incoming, mut observed) = live().await;
    driver.stall_close.store(true, Ordering::SeqCst);
    let input = Arc::new(GatedHeadedAcquire {
        inner: state.acp_sessions.clone(),
        entered: Default::default(),
        release: Default::default(),
    });
    let pty = PtyTransport::default();
    pty.bind("channel-runtime".into(), input.clone());
    state.acp_sessions = Arc::new(RoutedAcpSessionPort::new(
        pty.clone(),
        state.acp_sessions.clone(),
        |_| false,
    ));
    let (_home, handle, mut client) = connect_listener(state).await;
    tokio::time::timeout(std::time::Duration::from_secs(1), input.entered.notified())
        .await
        .unwrap();
    pty.bind("channel-runtime".into(), input.clone());
    input.release.notify_one();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        driver.close_entered.notified(),
    )
    .await
    .unwrap();
    let early_ack = tokio::time::timeout(
        std::time::Duration::from_millis(30),
        daemon_ipc::read_response_frame(&mut client),
    )
    .await;
    let mut shutdown = tokio::spawn(handle.shutdown());
    let premature = tokio::time::timeout(std::time::Duration::from_millis(30), &mut shutdown).await;
    driver.close_release.notify_one();
    if premature.is_err() {
        tokio::time::timeout(std::time::Duration::from_secs(1), shutdown)
            .await
            .unwrap()
            .unwrap();
    }
    assert!(
        early_ack.is_err(),
        "retired headed acquisition cannot receive success ACK"
    );
    assert!(
        premature.is_err(),
        "shutdown must retain the acquired scope until close is joined"
    );
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
    assert!(observed.try_recv().is_err());
}
struct SettlementWriter {
    stream: tokio::io::DuplexStream,
    gate: Arc<SettlementGate>,
}
struct SettlementGate {
    entered: tokio::sync::Notify,
    allowance: AtomicUsize,
    written: AtomicUsize,
    flush: std::sync::atomic::AtomicBool,
    fail: std::sync::atomic::AtomicBool,
    wake: futures::task::AtomicWaker,
}
impl SettlementGate {
    fn release(&self) {
        self.allowance.store(usize::MAX, Ordering::SeqCst);
        self.flush.store(true, Ordering::SeqCst);
        self.wake.wake();
    }
}
impl tokio::io::AsyncRead for SettlementWriter {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}
impl tokio::io::AsyncWrite for SettlementWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.gate.wake.register(cx.waker());
        if self.gate.fail.load(Ordering::SeqCst) {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        let n = self.gate.allowance.load(Ordering::SeqCst).min(buf.len());
        if n == 0 {
            self.gate.entered.notify_one();
            return std::task::Poll::Pending;
        }
        match std::pin::Pin::new(&mut self.stream).poll_write(cx, &buf[..n]) {
            std::task::Poll::Ready(Ok(n)) => {
                self.gate.allowance.fetch_sub(n, Ordering::SeqCst);
                self.gate.written.fetch_add(n, Ordering::SeqCst);
                std::task::Poll::Ready(Ok(n))
            }
            result => result,
        }
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.gate.wake.register(cx.waker());
        if self.gate.fail.load(Ordering::SeqCst) {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        if !self.gate.flush.load(Ordering::SeqCst) {
            self.gate.entered.notify_one();
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn helper_id_stays_owned_until_public_writer_settles() {
    for cause in [
        "write",
        "partial",
        "flush",
        "failure",
        "shutdown",
        "reuse",
        "native-error",
    ] {
        let home = tempfile::tempdir().unwrap();
        let daemon =
            nexus_store::DaemonStore::open(home.path().join("identity.db").to_str().unwrap())
                .await
                .unwrap();
        let (mut state, _) =
            fixture_agent_store("channel-agent", Arc::new(daemon.compatibility_store())).await;
        Sessions::new(&state.store)
            .set_tier(&SessionId("channel-runtime".into()), "admin")
            .await
            .unwrap();
        AgentRuntimes::new(&state.store)
            .set_process_ids(
                "channel-runtime",
                nexus_common::RuntimeProcessIds {
                    os_pid: 41,
                    os_pgid: 41,
                },
            )
            .await
            .unwrap();
        nexus_store::repos::IdentitySessions::new(&state.store)
            .upsert(nexus_store::repos::NewIdentitySession {
                runtime_id: "channel-runtime".into(),
                agent_id: "channel-agent".into(),
                project: "demo".into(),
                harness: "claude".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: None,
                native_resume_key: None,
                client_key: None,
            })
            .await
            .unwrap();
        let (sent, mut observed) = tokio::sync::mpsc::channel(8);
        let (incoming, rx) = tokio::sync::mpsc::channel(8);
        let driver = Arc::new(Driver {
            sent,
            revoked: Default::default(),
            wake: Default::default(),
            closed: Default::default(),
            received: Default::default(),
            stall_close: Default::default(),
            close_entered: Default::default(),
            close_release: Default::default(),
        });
        let promotion = Arc::new(ControlledPromotion {
            entered: Default::default(),
            release: tokio::sync::Semaphore::new(1),
            committed: Default::default(),
            dropped: Default::default(),
            finish_entered: Default::default(),
            finish: tokio::sync::Semaphore::new(0),
            park_finish: false,
        });
        let target = AcpSessionTarget {
            agent_id: "channel-agent".into(),
            runtime_id: "channel-runtime".into(),
            session_id: "channel-runtime".into(),
            conversation_id: None,
        };
        let attachment = AcpAttachment::new(
            target,
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::NativeAcp,
                send_methods: ["initialize", "_nexus/resume_initial_launch"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                limitations: vec![],
                live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
            },
            driver.clone(),
            Box::new(Receiver {
                rx,
                driver: driver.clone(),
            }),
        )
        .unwrap();
        state.acp_sessions = Arc::new(BootstrapPort {
            attachment: std::sync::Mutex::new(Some(attachment)),
            promotion,
        });
        let open = request();
        let mut evidence = open.caller.unwrap();
        evidence.tier = Tier::Admin;
        let params = json!({"protocolVersion":1,"agentId":"channel-agent","runtimeId":"channel-runtime","sessionId":"channel-runtime","access":"control","intent":"initial-launch-authentication"});
        let (authority, attachment, _) =
            nexus::daemon::services::acp_channel::open(&state, Some(evidence), params)
                .await
                .unwrap();
        let (mut client, stream) = tokio::io::duplex(1024);
        let gate = Arc::new(SettlementGate {
            entered: Default::default(),
            allowance: AtomicUsize::new(match cause {
                "partial" => 7,
                "flush" => usize::MAX,
                _ => 0,
            }),
            written: Default::default(),
            flush: Default::default(),
            fail: Default::default(),
            wake: Default::default(),
        });
        let mut bridge = tokio::spawn(nexus::daemon::acp_channel_socket::run(
            SettlementWriter {
                stream,
                gate: gate.clone(),
            },
            authority,
            attachment,
        ));
        write_raw(
            &mut client,
            r#"{"jsonrpc":"2.0","id":1e0,"method":"_nexus/resume_initial_launch","params":{}}"#,
        )
        .await;
        let original = observed.recv().await.unwrap();
        let response = if cause == "native-error" {
            json!({"jsonrpc":"2.0","id":original.id().unwrap(),"error":{"code":-32000,"message":"native refusal"}})
        } else {
            json!({"jsonrpc":"2.0","id":original.id().unwrap(),"result":{"nativeSessionCreated":true,"promotionRequired":true}})
        };
        incoming
            .send(AcpDriverMessage::Message(
                AcpMessage::parse(1, &response.to_string()).unwrap(),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), gate.entered.notified())
            .await
            .unwrap();
        match cause {
            "partial" => assert_eq!(gate.written.load(Ordering::SeqCst), 7),
            "flush" => assert!(gate.written.load(Ordering::SeqCst) > 4),
            _ => assert_eq!(gate.written.load(Ordering::SeqCst), 0),
        }
        if cause == "reuse" {
            gate.release();
            let response =
                tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
                    .await
                    .unwrap();
            assert!(
                response.raw_json().contains("1e0")
                    && response.raw_json().contains("agentPromoted")
            );
            write_raw(
                &mut client,
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#,
            )
            .await;
            let reused = tokio::time::timeout(std::time::Duration::from_secs(2), observed.recv())
                .await
                .unwrap()
                .unwrap();
            assert_ne!(original.id(), reused.id());
            incoming.send(AcpDriverMessage::Message(AcpMessage::parse(1,&json!({"jsonrpc":"2.0","id":reused.id().unwrap(),"result":{"protocolVersion":1}}).to_string()).unwrap())).await.unwrap();
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
                    .await
                    .unwrap()
                    .raw_json()
                    .contains("\"id\":1")
            );
        } else if cause == "failure" {
            gate.fail.store(true, Ordering::SeqCst);
            gate.wake.wake();
        } else if cause == "shutdown" {
            daemon_ipc::spawn_daemon_ipc(state.clone(), "settlement-fixture".into(), home.path())
                .unwrap()
                .shutdown()
                .await;
        } else {
            // The helper reply has not settled, even if some/all bytes escaped before
            // the held flush. Its numeric-equivalent ID remains outstanding after Ready.
            write_raw(
                &mut client,
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}"#,
            )
            .await;
            let (reused, closed) = tokio::select! {
                result=observed.recv()=>(result.is_some(),false),
                result=&mut bridge=>{result.unwrap().unwrap();(false,true)},
                _=tokio::time::sleep(std::time::Duration::from_secs(2))=>(false,false),
            };
            drop(client);
            if !closed {
                tokio::time::timeout(std::time::Duration::from_secs(2), bridge)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            }
            assert!(
                !reused,
                "public helper ID was reused before writer settlement ({cause})"
            );
            assert!(
                closed,
                "duplicate must close without depending on peer EOF ({cause})"
            );
            assert_eq!(driver.closed.load(Ordering::SeqCst), 1, "{cause}");
            continue;
        }
        if matches!(cause, "failure" | "shutdown") {
            tokio::time::timeout(std::time::Duration::from_secs(2), &mut bridge)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(driver.closed.load(Ordering::SeqCst), 1, "{cause}");
            drop(client);
            continue;
        }
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), bridge)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(driver.closed.load(Ordering::SeqCst), 1, "{cause}");
    }
}

#[tokio::test]
async fn session_queue_snapshot_edit_reorder_cancel_and_conflict_on_live_channel() {
    use nexus_store::repos::{CommandIntents, NewCommandIntent};

    let (state, driver, _incoming, mut observed) = live().await;
    let intents = CommandIntents::new(&state.store);
    for (cmd_id, text, created_at, agent_id, session_id) in [
        (
            "cmd_q1",
            "first queued",
            1000,
            "channel-agent",
            "channel-runtime",
        ),
        (
            "cmd_q2",
            "second queued",
            2000,
            "channel-agent",
            "channel-runtime",
        ),
        (
            "cmd_foreign",
            "other agent",
            1500,
            "other-agent",
            "other-runtime",
        ),
    ] {
        intents
            .insert_pending(NewCommandIntent {
                command_id: cmd_id.into(),
                kind: "harness.prompt".into(),
                project: "demo".into(),
                caller_name: "channel".into(),
                caller_session_id: Some("channel-runtime".into()),
                caller_agent_id: Some("channel-agent".into()),
                caller_runtime_id: Some("channel-runtime".into()),
                caller_client_key: Some("channel-key".into()),
                caller_principal_id: None,
                caller_kind: Some("agent".into()),
                caller_tier: Some("agent".into()),
                idempotency_key: None,
                request_json: json!({
                    "agentId": agent_id,
                    "expectedSessionId": session_id,
                    "name": "channel",
                    "text": text,
                })
                .to_string(),
                created_at,
            })
            .await
            .unwrap();
    }

    let (mut client, server) = tokio::io::duplex(64 * 1024);
    let bridge = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    let ack = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    assert!(ack.error.is_none(), "open failed: {ack:?}");

    // 1. Snapshot preserves exact large raw numeric ID and returns only this channel's rows.
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":9007199254740993,"method":"_nexus/session/queue/snapshot","params":{"sessionId":"primary"}}"#,
    )
    .await;
    let snap = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert!(snap.raw_json().contains("\"id\":9007199254740993"));
    let cmds = snap.value()["result"]["commands"].as_array().unwrap();
    assert_eq!(
        cmds.len(),
        2,
        "must not disclose foreign agent queue rows: {cmds:?}"
    );
    assert_eq!(cmds[0]["commandId"], "cmd_q1");
    assert_eq!(cmds[1]["commandId"], "cmd_q2");
    assert!(snap.value()["result"]["observation"].is_object());
    let first_rev = cmds[0]["revision"].as_i64().unwrap();
    let second_rev = cmds[1]["revision"].as_i64().unwrap();

    // 2. Edit cmd_q1 via CAS mutation.
    write_raw(
        &mut client,
        &json!({
            "jsonrpc": "2.0",
            "id": "m-edit",
            "method": "_nexus/session/queue/mutate",
            "params": {
                "sessionId": "primary",
                "action": "edit",
                "clientMutationId": "mut-edit-1",
                "commandId": "cmd_q1",
                "expectedRevision": first_rev,
                "text": "first edited",
            }
        })
        .to_string(),
    )
    .await;
    let edited = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(edited.value()["id"], "m-edit");
    assert!(
        edited.value().get("error").is_none(),
        "edit failed: {}",
        edited.raw_json()
    );
    let first_rev_after = edited.value()["result"]["revision"].as_i64().unwrap();
    assert!(first_rev_after > first_rev);

    // 3. Stale expectedRevision returns -32000 conflict with structured data without closing channel.
    write_raw(
        &mut client,
        &json!({
            "jsonrpc": "2.0",
            "id": "m-conflict",
            "method": "_nexus/session/queue/mutate",
            "params": {
                "sessionId": "primary",
                "action": "edit",
                "clientMutationId": "mut-edit-stale",
                "commandId": "cmd_q1",
                "expectedRevision": first_rev,
                "text": "should conflict",
            }
        })
        .to_string(),
    )
    .await;
    let conflict = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(conflict.value()["id"], "m-conflict");
    assert_eq!(conflict.value()["error"]["code"], -32000);
    assert!(conflict.value()["error"]["data"].is_object());

    // 4. Reorder [cmd_q2, cmd_q1] then cancel cmd_q2.
    write_raw(
        &mut client,
        &json!({
            "jsonrpc": "2.0",
            "id": "m-reorder",
            "method": "_nexus/session/queue/mutate",
            "params": {
                "sessionId": "primary",
                "action": "reorder",
                "clientMutationId": "mut-reorder-1",
                "commandIds": ["cmd_q2", "cmd_q1"],
                "expectedRevisions": [
                    {"commandId": "cmd_q2", "revision": second_rev},
                    {"commandId": "cmd_q1", "revision": first_rev_after},
                ],
            }
        })
        .to_string(),
    )
    .await;
    let reordered = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert!(
        reordered.value().get("error").is_none(),
        "reorder failed: {}",
        reordered.raw_json()
    );

    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"snap2","method":"_nexus/session/queue/snapshot","params":{"sessionId":"primary"}}"#,
    )
    .await;
    let snap2 = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    let cmds2 = snap2.value()["result"]["commands"].as_array().unwrap();
    assert_eq!(cmds2[0]["commandId"], "cmd_q2");
    assert_eq!(cmds2[1]["commandId"], "cmd_q1");
    assert_eq!(cmds2[1]["text"], "first edited");
    let second_rev_after = cmds2[0]["revision"].as_i64().unwrap();

    write_raw(
        &mut client,
        &json!({
            "jsonrpc": "2.0",
            "id": "m-cancel",
            "method": "_nexus/session/queue/mutate",
            "params": {
                "sessionId": "primary",
                "action": "cancel",
                "clientMutationId": "mut-cancel-1",
                "commandId": "cmd_q2",
                "expectedRevision": second_rev_after,
            }
        })
        .to_string(),
    )
    .await;
    let cancelled = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(cancelled.value()["result"]["state"], "cancelled");

    // 5. Foreign selector fields or non-primary sessionId are rejected with -32602.
    for (id, payload) in [
        (
            "bad-snap",
            r#"{"jsonrpc":"2.0","id":"bad-snap","method":"_nexus/session/queue/snapshot","params":{"sessionId":"primary","agentId":"other-agent"}}"#,
        ),
        (
            "bad-sid",
            r#"{"jsonrpc":"2.0","id":"bad-sid","method":"_nexus/session/queue/snapshot","params":{"sessionId":"secondary"}}"#,
        ),
        (
            "bad-mut",
            r#"{"jsonrpc":"2.0","id":"bad-mut","method":"_nexus/session/queue/mutate","params":{"sessionId":"primary","agentId":"other-agent","action":"cancel","clientMutationId":"m","commandId":"cmd_foreign","expectedRevision":1}}"#,
        ),
    ] {
        write_raw(&mut client, payload).await;
        let rej = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
            .await
            .unwrap();
        assert_eq!(rej.value()["id"], id);
        assert_eq!(
            rej.value()["error"]["code"],
            -32602,
            "expected -32602 for {id}: {}",
            rej.raw_json()
        );
    }

    // Core-local queue methods never forward to the underlying driver.
    assert!(observed.try_recv().is_err());

    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(2), bridge)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn session_queue_is_refused_on_bootstrap_channel() {
    let home = tempfile::tempdir().unwrap();
    let daemon = nexus_store::DaemonStore::open(home.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let (mut state, _) =
        fixture_agent_store("channel-agent", Arc::new(daemon.compatibility_store())).await;
    let (sent, _observed) = tokio::sync::mpsc::channel(8);
    let (_tx, _rx) = tokio::sync::mpsc::channel(4);
    let driver = Arc::new(Driver {
        sent,
        revoked: Default::default(),
        wake: Default::default(),
        closed: AtomicUsize::new(0),
        received: Default::default(),
        stall_close: Default::default(),
        close_entered: Default::default(),
        close_release: Default::default(),
    });
    Sessions::new(&state.store)
        .set_tier(&SessionId("channel-runtime".into()), "admin")
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .set_process_ids(
            "channel-runtime",
            nexus_common::RuntimeProcessIds {
                os_pid: 41,
                os_pgid: 41,
            },
        )
        .await
        .unwrap();
    nexus_store::repos::IdentitySessions::new(&state.store)
        .upsert(nexus_store::repos::NewIdentitySession {
            runtime_id: "channel-runtime".into(),
            agent_id: "channel-agent".into(),
            project: "demo".into(),
            harness: "claude".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: None,
            native_resume_key: None,
            client_key: None,
        })
        .await
        .unwrap();
    let target = AcpSessionTarget {
        agent_id: AgentId("channel-agent".into()),
        runtime_id: SessionId("channel-runtime".into()),
        session_id: SessionId("channel-runtime".into()),
        conversation_id: None,
    };
    let attachment = AcpAttachment::new(
        target,
        AcpCapabilityProfile {
            protocol_version: 1,
            backend: AcpSessionBackend::NativeAcp,
            send_methods: ["initialize", "authenticate", "_nexus/resume_initial_launch"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            limitations: vec![],
            live_buffer_capacity: std::num::NonZeroUsize::new(8).unwrap(),
        },
        driver.clone(),
        Box::new(Receiver {
            rx: _rx,
            driver: driver.clone(),
        }),
    )
    .unwrap();
    let promotion = Arc::new(ControlledPromotion {
        entered: Default::default(),
        release: tokio::sync::Semaphore::new(0),
        committed: Default::default(),
        dropped: Default::default(),
        finish_entered: Default::default(),
        finish: tokio::sync::Semaphore::new(0),
        park_finish: false,
    });
    state.acp_sessions = Arc::new(BootstrapPort {
        attachment: std::sync::Mutex::new(Some(attachment)),
        promotion,
    });
    let (mut client, server) = tokio::io::duplex(16 * 1024);
    let bridge = tokio::spawn(serve_connection(server, state.clone(), "boot".into()));
    let mut open = request();
    open.caller.as_mut().unwrap().tier = Tier::Admin;
    if let DaemonIpcCall::Query { params, .. } = &mut open.call {
        params["intent"] = json!("initial-launch-authentication");
    }
    daemon_ipc::write_request_frame(&mut client, &open)
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());

    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"boot-q","method":"_nexus/session/queue/snapshot","params":{"sessionId":"primary"}}"#,
    )
    .await;
    let resp = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap();
    assert_eq!(resp.value()["id"], "boot-q");
    assert_eq!(resp.value()["error"]["code"], -32601);

    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(2), bridge)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

// --- T-1234: agent.acp.channel.open is served before the ordinary request path, so it must apply
// the same session-handle process binding. A handle copied into an unrelated process (plus the
// IPC token, which any same-user process can read) must not open a control channel.

struct HandleTreeProbe {
    parents: std::collections::HashMap<u32, u32>,
}

impl nexus::operator_provenance::ProcessProvenanceProbe for HandleTreeProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }
    fn inspect_process(
        &self,
        pid: u32,
    ) -> Result<nexus::operator_provenance::ProcessSnapshot, String> {
        let ppid = *self
            .parents
            .get(&pid)
            .ok_or_else(|| format!("no such process {pid}"))?;
        Ok(nexus::operator_provenance::ProcessSnapshot {
            pid,
            ppid: Some(ppid),
            comm: Some("bash".into()),
            cmdline: Vec::new(),
            cgroup_text: None,
        })
    }
}

async fn exchange_from(
    state: AppState,
    request: DaemonIpcRequest,
    peer_pid: u32,
) -> DaemonIpcResponse {
    let (mut client, server) = tokio::io::duplex(1024);
    let probe: Arc<dyn nexus::operator_provenance::ProcessProvenanceProbe> =
        Arc::new(HandleTreeProbe {
            parents: [(1, 0), (4000, 1), (4050, 4000), (9000, 1)].into(),
        });
    let task = tokio::spawn(daemon_ipc::serve_connection_with_provenance(
        server,
        state,
        "boot".into(),
        nexus::operator_provenance::PeerProvenance::UnixSocket {
            pid: Some(peer_pid),
            uid: Some(1000),
        },
        probe,
    ));
    daemon_ipc::write_request_frame(&mut client, &request)
        .await
        .unwrap();
    let response = daemon_ipc::read_response_frame(&mut client).await.unwrap();
    drop(client);
    task.await.unwrap().unwrap();
    response
}

async fn bound_fixture() -> (AppState, Arc<Native>) {
    let (state, native) = fixture().await;
    AgentRuntimes::new(&state.store)
        .set_process_ids(
            "channel-runtime",
            nexus_common::RuntimeProcessIds {
                os_pid: 4000,
                os_pgid: 4000,
            },
        )
        .await
        .unwrap();
    (state, native)
}

#[tokio::test]
async fn channel_open_refuses_a_bound_handle_from_outside_the_launched_tree() {
    let (state, native) = bound_fixture().await;
    let response = exchange_from(state, request(), 9000).await;
    let error = response
        .error
        .expect("a copied handle must not open an ACP channel");
    assert!(
        error.message.contains("session handle refused"),
        "{}",
        error.message
    );
    assert_eq!(native.attaches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn channel_open_accepts_a_bound_handle_from_inside_the_launched_tree() {
    let (state, native) = bound_fixture().await;
    let _ = exchange_from(state, request(), 4050).await;
    assert_eq!(native.attaches.load(Ordering::SeqCst), 1);
}

/// T-1234 security hold: send-now presses a harness key in the agent's terminal, an operator
/// control like the `send_now` RPC. Over the daemon ACP channel it is refused from anyone but the
/// verified local operator, even a controller with full channel access whose profile offers it.
#[tokio::test]
async fn send_queued_now_over_the_daemon_channel_is_operator_only() {
    let (state, _driver, _incoming, mut observed, _accepts) =
        offered(&["initialize", "_nexus/session/send_queued_now"], None).await;
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(serve_connection(server, state, "boot".into()));
    // The default request is the target agent itself, with control access.
    daemon_ipc::write_request_frame(&mut client, &request())
        .await
        .unwrap();
    assert!(daemon_ipc::read_response_frame(&mut client)
        .await
        .unwrap()
        .error
        .is_none());
    write_raw(
        &mut client,
        r#"{"jsonrpc":"2.0","id":"now","method":"_nexus/session/send_queued_now","params":{"sessionId":"primary"}}"#,
    )
    .await;
    // Bounded: without the guard the frame reaches the harness, which never answers here.
    let rejected = tokio::time::timeout(std::time::Duration::from_secs(2), read_raw(&mut client))
        .await
        .unwrap_or_else(|_| {
            panic!("send-now from a non-operator was not refused (it was forwarded to the harness)")
        });
    assert_eq!(rejected.id(), Some(&json!("now")));
    assert_eq!(rejected.value()["error"]["code"], -32601);
    assert!(
        observed.try_recv().is_err(),
        "send-now must never reach the harness for a non-operator"
    );
    drop(client);
    task.await.unwrap().unwrap();
}
