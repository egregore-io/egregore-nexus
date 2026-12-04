//! Shared headed seams only; controlled backends do not establish provider/media support.
use nexus::daemon::routed_acp_sessions::RoutedAcpSessionPort;
use nexus::daemon::{pty_transport::PtyTransport, routing_turn_exec::RoutingTurnExec};
use nexus_contracts::*;
use nexus_harness_codex::CodexAppServerTransport;
use nexus_pty::HarnessInput;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

#[derive(Default)]
struct Headless(AtomicUsize);
#[async_trait::async_trait]
impl AcpSessionPort for Headless {
    async fn attach_acp_bootstrap(
        &self,
        _: &Caller,
        _: &AcpSessionTarget,
    ) -> AcpPortResult<AcpBootstrapAttachment> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(AcpPortError::Unsupported)
    }
    async fn attach_acp(&self, _: &Caller, _: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(AcpPortError::Unsupported)
    }
}

#[tokio::test]
async fn bootstrap_never_falls_through_an_existing_headed_or_priority_owner() {
    for priority in [false, true] {
        let pty = PtyTransport::default();
        if !priority {
            pty.bind(target().session_id, Arc::new(ConfigInput::default()));
        }
        let headless = Arc::new(Headless::default());
        let routed = RoutedAcpSessionPort::new(pty, headless.clone(), move |_| priority);
        assert!(matches!(
            routed.attach_acp_bootstrap(&caller(), &target()).await,
            Err(AcpPortError::Unsupported)
        ));
        assert_eq!(headless.0.load(Ordering::SeqCst), 0);
    }
}
#[async_trait::async_trait]
impl AgentTurnExecutionPort for Headless {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("no turn");
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("no launch");
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("no remove");
    }
    async fn acp_state(&self, _: &SessionId) -> PortResult<Value> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"backend":"headless"}))
    }
    async fn acp_call(&self, _: &SessionId, _: &str, _: Value) -> Result<Value, RpcError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"backend":"headless"}))
    }
}
#[derive(Default)]
struct ConfigInput(AtomicUsize);
#[async_trait::async_trait]
impl HarnessInput for ConfigInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("config never submits text");
    }
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        ["session/set_mode"].into()
    }
    async fn acp_state(&self) -> PortResult<Value> {
        Ok(json!({"backend":"controlled-headed","methods":["session/set_mode"]}))
    }
    async fn acp_call(&self, method: &str, _: Value) -> Result<Value, RpcError> {
        assert_eq!(method, "session/set_mode");
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"configured":true}))
    }
}

#[tokio::test]
async fn captured_headed_configuration_routes_only_implemented_methods_without_headless_fallback() {
    let pty = PtyTransport::default();
    let session = SessionId("headed".into());
    let input = Arc::new(ConfigInput::default());
    pty.bind(session.clone(), input.clone());
    let headless = Arc::new(Headless::default());
    let router = RoutingTurnExec::new(CodexAppServerTransport::new(), pty, headless.clone());
    assert_eq!(
        router.acp_state(&session).await.unwrap()["backend"],
        "controlled-headed"
    );
    assert_eq!(
        router
            .acp_call(
                &session,
                "session/set_mode",
                json!({"sessionId":"headed","modeId":"safe"})
            )
            .await
            .unwrap(),
        json!({"configured":true})
    );
    assert_eq!(
        router
            .acp_call(&session, "session/cancel", json!({"sessionId":"headed"}))
            .await
            .unwrap_err()
            .code,
        codes::METHOD_NOT_FOUND
    );
    assert_eq!(input.0.load(Ordering::SeqCst), 1);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

struct GatedStateInput {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl HarnessInput for GatedStateInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("no text effects");
    }
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        ["session/set_mode"].into()
    }
    async fn acp_state(&self) -> PortResult<Value> {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(json!({"backend":"old-private-state"}))
    }
    async fn acp_call(&self, _: &str, _: Value) -> Result<Value, RpcError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({}))
    }
}

#[tokio::test]
async fn same_backend_reregistration_rejects_old_disclosure_without_blocking_control() {
    let pty = PtyTransport::default();
    let session = SessionId("headed".into());
    let input = Arc::new(GatedStateInput {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
        calls: AtomicUsize::new(0),
    });
    pty.bind(session.clone(), input.clone());
    let router = Arc::new(RoutingTurnExec::new(
        CodexAppServerTransport::new(),
        pty.clone(),
        Arc::new(Headless::default()),
    ));
    let reader = {
        let router = router.clone();
        let session = session.clone();
        tokio::spawn(async move { router.acp_state(&session).await })
    };
    input.entered.acquire().await.unwrap().forget();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        router.acp_call(&session, "session/set_mode", json!({})),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(input.calls.load(Ordering::SeqCst), 1);
    pty.bind(session, input.clone()); // Same Arc, different registration occurrence.
    input.release.add_permits(1);
    let error = reader.await.unwrap().unwrap_err();
    assert_eq!(error.code, codes::INVALID_PARAMS);
    assert!(!error.message.contains("old-private-state"));
    assert_eq!(input.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn prethread_headed_codex_does_not_fall_back_to_headless_config() {
    let codex = CodexAppServerTransport::new();
    let session = SessionId("prethread".into());
    codex.mark_live_with_pid(session.clone(), std::process::id());
    let headless = Arc::new(Headless::default());
    let router = RoutingTurnExec::new(codex, PtyTransport::default(), headless.clone());
    let state = router.acp_state(&session).await.unwrap();
    assert_eq!(state["backend"], "headed");
    assert!(
        state["reason"].as_str().is_some(),
        "pre-thread catalog must explain why it is unavailable"
    );
    assert_eq!(state["methods"], json!([]));
    assert_eq!(
        router
            .acp_call(&session, "session/cancel", json!({}))
            .await
            .unwrap_err()
            .code,
        codes::METHOD_NOT_FOUND
    );
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn genuine_headless_configuration_keeps_its_existing_route() {
    let headless = Arc::new(Headless::default());
    let router = RoutingTurnExec::new(
        CodexAppServerTransport::new(),
        PtyTransport::default(),
        headless.clone(),
    );
    let session = SessionId("headless".into());
    assert_eq!(
        router.acp_state(&session).await.unwrap()["backend"],
        "headless"
    );
    assert_eq!(
        router
            .acp_call(&session, "session/cancel", json!({}))
            .await
            .unwrap()["backend"],
        "headless"
    );
    assert_eq!(headless.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn queued_native_switch_never_reaches_the_headless_adapter() {
    let headless = Arc::new(Headless::default());
    let router = RoutingTurnExec::new(
        CodexAppServerTransport::new(),
        PtyTransport::default(),
        headless.clone(),
    );
    let result = router
        .acp_call(
            &SessionId("headless".into()),
            "_nexus/session/queue_model_switch",
            json!({"sessionId":"headless","modelId":"sonnet"}),
        )
        .await;
    assert_eq!(result.unwrap_err().code, codes::METHOD_NOT_FOUND);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: "a".into(),
        runtime_id: "r".into(),
        session_id: "r".into(),
        conversation_id: Some("primary".into()),
    }
}
fn caller() -> Caller {
    Caller {
        agent_id: None,
        session: "operator".into(),
        name: "operator".into(),
        project: "demo".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

#[derive(Default)]
struct Driver {
    revoked: AtomicUsize,
    closed: AtomicUsize,
    sent: AtomicUsize,
}
#[async_trait::async_trait]
impl AcpMessageSender for Driver {
    async fn send(&self, _: nexus_contracts::acp::AcpMessage) -> AcpPortResult<()> {
        self.sent.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn revoke(&self) {
        self.revoked.fetch_add(1, Ordering::SeqCst);
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct Receiver;
#[async_trait::async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        std::future::pending().await
    }
}

struct AttachInput {
    driver: Arc<Driver>,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    gated: bool,
    attaches: AtomicUsize,
}
impl AttachInput {
    fn new(gated: bool) -> Self {
        Self {
            driver: Arc::new(Driver::default()),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            gated,
            attaches: AtomicUsize::new(0),
        }
    }
}
#[async_trait::async_trait]
impl HarnessInput for AttachInput {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("no text submit");
    }
    async fn attach_acp(&self, target: &AcpSessionTarget) -> AcpPortResult<AcpAttachment> {
        self.attaches.fetch_add(1, Ordering::SeqCst);
        self.entered.add_permits(1);
        if self.gated {
            self.release.acquire().await.unwrap().forget();
        }
        AcpAttachment::new(
            target.clone(),
            AcpCapabilityProfile {
                protocol_version: 1,
                backend: AcpSessionBackend::StructuredBridge,
                send_methods: ["session/prompt".into()].into(),
                limitations: vec!["controlled shared seam only".into()],
                live_buffer_capacity: std::num::NonZeroUsize::new(1).unwrap(),
            },
            self.driver.clone(),
            Box::new(Receiver),
        )
    }
}

// Controlled native registrations, not provider qualification. Each bind creates a new
// occurrence even when the exact same backend Arc is registered again.
struct PriorityOccurrence {
    input: Arc<AttachInput>,
    live: Mutex<PriorityOccurrenceState>,
}
struct PriorityOccurrenceState {
    current: bool,
    sender: Option<AcpSender>,
}
impl PriorityOccurrence {
    fn retire(&self) {
        let mut live = self.live.lock().unwrap();
        live.current = false;
        if let Some(sender) = live.sender.take() {
            sender.revoke();
        }
    }
}
#[derive(Default)]
struct PriorityPort {
    registration: Mutex<Option<Arc<PriorityOccurrence>>>,
    calls: AtomicUsize,
    bootstraps: AtomicUsize,
    received: Mutex<Vec<(Caller, AcpSessionTarget)>>,
    error: Option<AcpPortError>,
}
impl PriorityPort {
    fn bind(&self, input: Arc<AttachInput>) {
        let mut registration = self.registration.lock().unwrap();
        if let Some(old) = registration.take() {
            old.retire();
        }
        *registration = Some(Arc::new(PriorityOccurrence {
            input,
            live: Mutex::new(PriorityOccurrenceState {
                current: true,
                sender: None,
            }),
        }));
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for PriorityPort {
    async fn attach_acp_bootstrap(
        &self,
        _: &Caller,
        _: &AcpSessionTarget,
    ) -> AcpPortResult<AcpBootstrapAttachment> {
        self.bootstraps.fetch_add(1, Ordering::SeqCst);
        panic!("existing priority bindings must never bootstrap")
    }
    async fn attach_acp(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        // Capture the provider's actual occurrence BEFORE its first await. The router
        // cannot infer this identity from a presence Boolean or the input Arc.
        let registration = self.registration.lock().unwrap().clone();
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.received
            .lock()
            .unwrap()
            .push((caller.clone(), target.clone()));
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let registration = registration.ok_or(AcpPortError::Unsupported)?;
        let attachment = registration.input.attach_acp(target).await?;
        let mut live = registration.live.lock().unwrap();
        if !live.current {
            attachment.revoke();
        } else if let Some(old) = live.sender.replace(attachment.sender()) {
            old.revoke();
        }
        Ok(attachment)
    }
}

#[tokio::test]
async fn capable_priority_port_wins_without_changing_exact_caller_or_target() {
    for headed in [false, true] {
        let pty = PtyTransport::default();
        let lower = Arc::new(AttachInput::new(false));
        if headed {
            pty.bind(target().session_id, lower.clone());
        }
        let headless = Arc::new(Headless::default());
        let priority = Arc::new(PriorityPort::default());
        let input = Arc::new(AttachInput::new(false));
        priority.bind(input.clone());
        let routed = RoutedAcpSessionPort::new(pty, headless.clone(), |session| {
            session == &target().session_id
        })
        .with_priority_port(priority.clone());
        let mut exact_caller = caller();
        exact_caller.agent_id = Some("caller-agent".into());
        exact_caller.access = Some("agent:read agent:configure".into());
        exact_caller.principal_id = Some("certified-principal".into());
        let mut exact_target = target();
        exact_target.runtime_id = "distinct-runtime".into();
        exact_target.conversation_id = Some("distinct-public-context".into());
        let attachment = routed
            .attach_acp(&exact_caller, &exact_target)
            .await
            .unwrap();
        assert!(!attachment.is_revoked());
        assert_eq!(attachment.target(), &exact_target);
        assert_eq!(
            *priority.received.lock().unwrap(),
            [(exact_caller, exact_target)]
        );
        assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
        assert_eq!(input.attaches.load(Ordering::SeqCst), 1);
        assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
        assert_eq!(headless.0.load(Ordering::SeqCst), 0);
        attachment.close().await.unwrap();
        assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn priority_port_errors_are_returned_once_without_any_lower_priority_fallback() {
    for error in [
        AcpPortError::Unsupported,
        AcpPortError::StaleBinding,
        AcpPortError::Closed,
        AcpPortError::InvalidTarget,
        AcpPortError::InvalidProfile,
        AcpPortError::UnsupportedMethod,
        AcpPortError::InvalidMessageKind,
        AcpPortError::InvalidResponse(nexus_contracts::acp::AcpValidationError::ResponseMismatch),
        AcpPortError::ForeignRequest,
        AcpPortError::RequestAlreadyAnswered,
        AcpPortError::StreamGap,
        AcpPortError::Rpc(RpcError {
            code: codes::UNAUTHORIZED,
            message: "exact provider admission error".into(),
            data: Some(json!({"denied":true})),
        }),
    ] {
        for headed in [false, true] {
            let pty = PtyTransport::default();
            let lower = Arc::new(AttachInput::new(false));
            if headed {
                pty.bind(target().session_id, lower.clone());
            }
            let headless = Arc::new(Headless::default());
            let priority = Arc::new(PriorityPort {
                error: Some(error.clone()),
                ..Default::default()
            });
            let routed = RoutedAcpSessionPort::new(pty, headless.clone(), |_| true)
                .with_priority_port(priority.clone());
            assert_eq!(
                routed.attach_acp(&caller(), &target()).await.unwrap_err(),
                error
            );
            assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
            assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
            assert_eq!(headless.0.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn injected_priority_precontext_refuses_fallback_without_a_native_registration() {
    let pty = PtyTransport::default();
    let lower = Arc::new(AttachInput::new(false));
    pty.bind(target().session_id, lower.clone());
    let headless = Arc::new(Headless::default());
    let priority = Arc::new(PriorityPort::default());
    let routed = RoutedAcpSessionPort::new(pty, headless.clone(), |_| true)
        .with_priority_port(priority.clone());
    assert_eq!(
        routed.attach_acp(&caller(), &target()).await.unwrap_err(),
        AcpPortError::Unsupported
    );
    assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
    assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn bootstrap_never_calls_an_injected_capable_priority_port() {
    for (headed, priority_present) in [(true, false), (false, true), (true, true)] {
        let pty = PtyTransport::default();
        let lower = Arc::new(AttachInput::new(false));
        if headed {
            pty.bind(target().session_id, lower.clone());
        }
        let headless = Arc::new(Headless::default());
        let priority = Arc::new(PriorityPort::default());
        priority.bind(Arc::new(AttachInput::new(false)));
        let routed = RoutedAcpSessionPort::new(pty, headless.clone(), move |_| priority_present)
            .with_priority_port(priority.clone());
        assert_eq!(
            routed
                .attach_acp_bootstrap(&caller(), &target())
                .await
                .err(),
            Some(AcpPortError::Unsupported)
        );
        assert_eq!(priority.bootstraps.load(Ordering::SeqCst), 0);
        assert_eq!(priority.calls.load(Ordering::SeqCst), 0);
        assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
        assert_eq!(headless.0.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn pending_priority_disappearance_returns_revoked_ready_for_explicit_close_not_fallback() {
    let pty = PtyTransport::default();
    let lower = Arc::new(AttachInput::new(false));
    pty.bind(target().session_id, lower.clone());
    let headless = Arc::new(Headless::default());
    let input = Arc::new(AttachInput::new(true));
    let priority = Arc::new(PriorityPort::default());
    priority.bind(input.clone());
    let present = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let predicate = present.clone();
    let routed = RoutedAcpSessionPort::new(pty, headless.clone(), move |_| {
        predicate.load(Ordering::SeqCst)
    })
    .with_priority_port(priority.clone());
    let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
    input.entered.acquire().await.unwrap().forget();
    // Isolate the router's known-presence fence from provider occurrence retirement.
    present.store(false, Ordering::SeqCst);
    input.release.add_permits(1);
    let attachment = pending.await.unwrap().unwrap();
    assert!(attachment.is_revoked());
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 0);
    assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
    assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
    attachment.close().await.unwrap();
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pending_priority_replacement_is_fenced_by_provider_occurrence_without_successor_acquire() {
    for same_backend in [false, true] {
        let input = Arc::new(AttachInput::new(true));
        let successor = if same_backend {
            input.clone()
        } else {
            Arc::new(AttachInput::new(false))
        };
        let priority = Arc::new(PriorityPort::default());
        priority.bind(input.clone());
        let headless = Arc::new(Headless::default());
        let routed = RoutedAcpSessionPort::new(PtyTransport::default(), headless.clone(), |_| true)
            .with_priority_port(priority.clone());
        let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
        input.entered.acquire().await.unwrap().forget();
        priority.bind(successor.clone());
        input.release.add_permits(1);
        let attachment = pending.await.unwrap().unwrap();
        assert!(attachment.is_revoked());
        assert_eq!(input.driver.closed.load(Ordering::SeqCst), 0);
        assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
        assert_eq!(input.attaches.load(Ordering::SeqCst), 1);
        assert_eq!(
            successor.attaches.load(Ordering::SeqCst),
            usize::from(same_backend)
        );
        assert_eq!(headless.0.load(Ordering::SeqCst), 0);
        attachment.close().await.unwrap();
        assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn same_backend_priority_reregistration_revokes_already_acquired_scope() {
    let input = Arc::new(AttachInput::new(false));
    let priority = Arc::new(PriorityPort::default());
    priority.bind(input.clone());
    let routed = RoutedAcpSessionPort::new(
        PtyTransport::default(),
        Arc::new(Headless::default()),
        |_| true,
    )
    .with_priority_port(priority.clone());
    let attachment = routed.attach_acp(&caller(), &target()).await.unwrap();
    assert!(!attachment.is_revoked());
    priority.bind(input.clone());
    assert!(attachment.is_revoked());
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 0);
    assert_eq!(priority.calls.load(Ordering::SeqCst), 1);
    attachment.close().await.unwrap();
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
}

struct HeadlessAttachInput(Arc<AttachInput>);
#[async_trait::async_trait]
impl AcpSessionPort for HeadlessAttachInput {
    async fn attach_acp(
        &self,
        _: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        self.0.attach_acp(target).await
    }
}

#[tokio::test]
async fn priority_presence_without_a_provider_blocks_capable_lower_routes() {
    for headed in [false, true] {
        let pty = PtyTransport::default();
        let lower = Arc::new(AttachInput::new(false));
        if headed {
            pty.bind(target().session_id, lower.clone());
        }
        let routed =
            RoutedAcpSessionPort::new(pty, Arc::new(HeadlessAttachInput(lower.clone())), |_| true);
        assert_eq!(
            routed.attach_acp(&caller(), &target()).await.unwrap_err(),
            AcpPortError::Unsupported
        );
        assert_eq!(lower.attaches.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn injected_priority_port_is_not_called_when_the_exact_target_has_no_priority_owner() {
    for headed in [false, true] {
        let pty = PtyTransport::default();
        let lower = Arc::new(AttachInput::new(false));
        if headed {
            pty.bind(target().session_id, lower.clone());
        }
        let priority = Arc::new(PriorityPort::default());
        let input = Arc::new(AttachInput::new(false));
        priority.bind(input.clone());
        let routed = RoutedAcpSessionPort::new(
            pty,
            Arc::new(HeadlessAttachInput(lower.clone())),
            |session| session == &SessionId("other-priority-session".into()),
        )
        .with_priority_port(priority.clone());
        let attachment = routed.attach_acp(&caller(), &target()).await.unwrap();
        assert!(!attachment.is_revoked());
        assert_eq!(attachment.target(), &target());
        assert_eq!(lower.attaches.load(Ordering::SeqCst), 1);
        assert_eq!(priority.calls.load(Ordering::SeqCst), 0);
        assert_eq!(input.attaches.load(Ordering::SeqCst), 0);
        attachment.close().await.unwrap();
        assert_eq!(lower.driver.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn injected_priority_appearance_retires_pending_lower_scope_without_successor_acquire() {
    for headed in [false, true] {
        let pty = PtyTransport::default();
        let lower = Arc::new(AttachInput::new(true));
        if headed {
            pty.bind(target().session_id, lower.clone());
        }
        let priority = Arc::new(PriorityPort::default());
        let successor = Arc::new(AttachInput::new(false));
        priority.bind(successor.clone());
        let present = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let predicate = present.clone();
        let routed = RoutedAcpSessionPort::new(
            pty,
            Arc::new(HeadlessAttachInput(lower.clone())),
            move |_| predicate.load(Ordering::SeqCst),
        )
        .with_priority_port(priority.clone());
        let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
        lower.entered.acquire().await.unwrap().forget();
        present.store(true, Ordering::SeqCst);
        lower.release.add_permits(1);
        let attachment = pending.await.unwrap().unwrap();
        assert!(attachment.is_revoked());
        assert_eq!(lower.driver.closed.load(Ordering::SeqCst), 0);
        assert_eq!(lower.attaches.load(Ordering::SeqCst), 1);
        assert_eq!(priority.calls.load(Ordering::SeqCst), 0);
        assert_eq!(successor.attaches.load(Ordering::SeqCst), 0);
        attachment.close().await.unwrap();
        assert_eq!(lower.driver.closed.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn headed_attachment_replaces_bypass_and_binding_replacement_revokes_old_sender() {
    let pty = PtyTransport::default();
    let input = Arc::new(AttachInput::new(false));
    pty.bind(target().session_id, input.clone());
    let headless = Arc::new(Headless::default());
    let routed = RoutedAcpSessionPort::new(pty.clone(), headless.clone(), |_| false);
    let attachment = routed.attach_acp(&caller(), &target()).await.unwrap();
    assert!(!attachment.is_revoked());
    pty.bind(target().session_id, input.clone()); // Same backend, new binding identity.
    assert!(attachment.is_revoked());
    assert_eq!(attachment.sender().send(nexus_contracts::acp::AcpMessage::parse(1, r#"{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}"#).unwrap()).await, Err(AcpPortError::Closed));
    attachment.close().await.unwrap();
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
    assert_eq!(input.driver.sent.load(Ordering::SeqCst), 0);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn pending_same_arc_registration_returns_revoked_owned_ready_without_rerouting_or_joining() {
    let pty = PtyTransport::default();
    let input = Arc::new(AttachInput::new(true));
    pty.bind(target().session_id, input.clone());
    let headless = Arc::new(Headless::default());
    let routed = Arc::new(RoutedAcpSessionPort::new(
        pty.clone(),
        headless.clone(),
        |_| false,
    ));
    let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
    input.entered.acquire().await.unwrap().forget();
    pty.bind(target().session_id, input.clone());
    input.release.add_permits(1);
    let retired = pending.await.unwrap().unwrap();
    assert!(retired.is_revoked());
    assert_eq!(input.attaches.load(Ordering::SeqCst), 1);
    assert_eq!(
        input.driver.closed.load(Ordering::SeqCst),
        0,
        "Ready transfers cleanup ownership to caller"
    );
    retired.close().await.unwrap();
    assert_eq!(input.driver.closed.load(Ordering::SeqCst), 1);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unsupported_headed_and_prethread_never_invoke_headless_attachment() {
    struct Unsupported;
    #[async_trait::async_trait]
    impl HarnessInput for Unsupported {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            panic!("no terminal effect");
        }
    }
    let pty = PtyTransport::default();
    pty.bind(target().session_id, Arc::new(Unsupported));
    let headless = Arc::new(Headless::default());
    let codex = CodexAppServerTransport::new();
    let priority = codex.clone();
    let routed = RoutedAcpSessionPort::new(pty, headless.clone(), move |session| {
        priority.is_bound(session) || priority.is_app_server_live(session)
    });
    assert_eq!(
        routed.attach_acp(&caller(), &target()).await.unwrap_err(),
        AcpPortError::Unsupported
    );
    codex.mark_live_with_pid(target().session_id, std::process::id());
    assert_eq!(
        routed.attach_acp(&caller(), &target()).await.unwrap_err(),
        AcpPortError::Unsupported
    );
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
    let mut unbound = target();
    unbound.session_id = "genuine-headless".into();
    assert_eq!(
        routed.attach_acp(&caller(), &unbound).await.unwrap_err(),
        AcpPortError::Unsupported
    );
    assert_eq!(headless.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn registration_retirement_invalidates_observation_owner_once() {
    struct Input(AtomicUsize);
    #[async_trait::async_trait]
    impl HarnessInput for Input {
        async fn send_turn(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn invalidate_observation_owner(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let input = Arc::new(Input(AtomicUsize::new(0)));
    let pty = PtyTransport::default();
    pty.bind(target().session_id, input.clone());
    pty.bind(target().session_id, input.clone());
    assert_eq!(input.0.load(Ordering::SeqCst), 1);
    drop(pty);
    assert_eq!(input.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn priority_owner_published_during_acquisition_revokes_the_captured_scope_without_rerouting()
{
    let pty = PtyTransport::default();
    let input = Arc::new(AttachInput::new(true));
    pty.bind(target().session_id, input.clone());
    let priority = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let headless = Arc::new(Headless::default());
    let blocked = priority.clone();
    let routed = RoutedAcpSessionPort::new(pty.clone(), headless.clone(), move |_| {
        blocked.load(Ordering::SeqCst)
    });
    let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
    input.entered.acquire().await.unwrap().forget();
    priority.store(true, Ordering::SeqCst);
    input.release.add_permits(1);
    let acquired = pending.await.unwrap().unwrap();
    let revoked = acquired.is_revoked();
    acquired.close().await.unwrap();
    assert!(
        revoked,
        "a new higher-priority owner must invalidate pending lower-priority acquisition"
    );
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
    assert_eq!(input.attaches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn headed_binding_published_during_headless_acquisition_does_not_accept_old_scope() {
    struct PendingHeadless(Arc<AttachInput>);
    #[async_trait::async_trait]
    impl AcpSessionPort for PendingHeadless {
        async fn attach_acp(
            &self,
            _: &Caller,
            target: &AcpSessionTarget,
        ) -> AcpPortResult<AcpAttachment> {
            self.0.attach_acp(target).await
        }
    }
    let pty = PtyTransport::default();
    let input = Arc::new(AttachInput::new(true));
    let routed = RoutedAcpSessionPort::new(
        pty.clone(),
        Arc::new(PendingHeadless(input.clone())),
        |_| false,
    );
    let pending = tokio::spawn(async move { routed.attach_acp(&caller(), &target()).await });
    input.entered.acquire().await.unwrap().forget();
    let successor = Arc::new(ConfigInput::default());
    pty.bind(target().session_id, successor.clone());
    input.release.add_permits(1);
    let acquired = pending.await.unwrap().unwrap();
    let revoked = acquired.is_revoked();
    acquired.close().await.unwrap();
    assert!(
        revoked,
        "an acquired headless scope must not replace a newly published headed binding"
    );
    assert_eq!(successor.0.load(Ordering::SeqCst), 0);
    assert_eq!(input.attaches.load(Ordering::SeqCst), 1);
}

struct GatedConfiguration {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    reads: AtomicUsize,
    accepted_calls: AtomicUsize,
}
impl GatedConfiguration {
    fn new() -> Self {
        Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            reads: AtomicUsize::new(0),
            accepted_calls: AtomicUsize::new(0),
        }
    }
    async fn read(&self) -> PortResult<Value> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(json!({"private":"old-backend-secret"}))
    }
    async fn mutate(&self) -> Result<Value, RpcError> {
        // Controlled acceptance witness BEFORE the route changes: suppressing the result cannot
        // prove this mutation had no effect, undo it, or authorize a replay against the successor.
        self.accepted_calls.fetch_add(1, Ordering::SeqCst);
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(json!({"private":"old-backend-secret"}))
    }
}
#[async_trait::async_trait]
impl HarnessInput for GatedConfiguration {
    async fn send_turn(&self, _: &str) -> Result<(), String> {
        panic!("configuration must not submit text");
    }
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        ["session/set_mode"].into()
    }
    async fn acp_state(&self) -> PortResult<Value> {
        self.read().await
    }
    async fn acp_call(&self, _: &str, _: Value) -> Result<Value, RpcError> {
        self.mutate().await
    }
}
#[async_trait::async_trait]
impl AgentTurnExecutionPort for GatedConfiguration {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("no turn");
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        panic!("no launch");
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("no remove");
    }
    async fn acp_state(&self, _: &SessionId) -> PortResult<Value> {
        self.read().await
    }
    async fn acp_call(&self, _: &SessionId, _: &str, _: Value) -> Result<Value, RpcError> {
        self.mutate().await
    }
}
fn pending_configuration(
    router: Arc<RoutingTurnExec>,
    session: SessionId,
    write: bool,
) -> tokio::task::JoinHandle<Result<Value, RpcError>> {
    tokio::spawn(async move {
        if write {
            router
                .acp_call(
                    &session,
                    "session/set_mode",
                    json!({"sessionId":session.0,"modeId":"safe"}),
                )
                .await
        } else {
            router.acp_state(&session).await.map_err(Into::into)
        }
    })
}
fn assert_configuration_route_changed(result: Result<Value, RpcError>, write: bool) {
    let error =
        result.expect_err("old backend result must not be disclosed after priority changes");
    assert_eq!(
        error.code,
        if write {
            codes::INTERNAL_ERROR
        } else {
            codes::INVALID_PARAMS
        }
    );
    assert!(!error.message.contains("old-backend-secret"));
    assert!(
        error.data.is_none(),
        "no old native payload may escape through error data"
    );
    if write {
        assert!(error.message.contains("outcome unknown"));
        assert!(error.message.contains("do not retry automatically"));
    }
}

async fn headed_configuration_priority_change(write: bool) {
    let session = target().session_id;
    let input = Arc::new(GatedConfiguration::new());
    let pty = PtyTransport::default();
    pty.bind(session.clone(), input.clone());
    let priority = CodexAppServerTransport::new();
    let headless = Arc::new(Headless::default());
    let router = Arc::new(RoutingTurnExec::new(
        priority.clone(),
        pty,
        headless.clone(),
    ));
    let pending = pending_configuration(router.clone(), session.clone(), write);
    input.entered.acquire().await.unwrap().forget();
    priority.mark_live_with_pid(session, std::process::id());
    input.release.add_permits(1);
    assert_configuration_route_changed(pending.await.unwrap(), write);
    assert_eq!(
        input.accepted_calls.load(Ordering::SeqCst),
        usize::from(write)
    );
    assert_eq!(input.reads.load(Ordering::SeqCst), usize::from(!write));
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

async fn headless_configuration_priority_change(publish_priority: bool, write: bool) {
    let session = target().session_id;
    let old = Arc::new(GatedConfiguration::new());
    let successor = Arc::new(ConfigInput::default());
    let pty = PtyTransport::default();
    let priority = CodexAppServerTransport::new();
    let router = Arc::new(RoutingTurnExec::new(
        priority.clone(),
        pty.clone(),
        old.clone(),
    ));
    let pending = pending_configuration(router.clone(), session.clone(), write);
    old.entered.acquire().await.unwrap().forget();
    if publish_priority {
        priority.mark_live_with_pid(session, std::process::id());
    } else {
        pty.bind(session, successor.clone());
    }
    old.release.add_permits(1);
    assert_configuration_route_changed(pending.await.unwrap(), write);
    assert_eq!(
        old.accepted_calls.load(Ordering::SeqCst),
        usize::from(write)
    );
    assert_eq!(old.reads.load(Ordering::SeqCst), usize::from(!write));
    assert_eq!(successor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn priority_change_during_headed_configuration_read_suppresses_old_state() {
    headed_configuration_priority_change(false).await;
}
#[tokio::test]
async fn priority_change_during_headed_configuration_call_reports_uncertainty() {
    headed_configuration_priority_change(true).await;
}
#[tokio::test]
async fn headed_change_during_headless_configuration_read_suppresses_old_state() {
    headless_configuration_priority_change(false, false).await;
}
#[tokio::test]
async fn headed_change_during_headless_configuration_call_reports_uncertainty() {
    headless_configuration_priority_change(false, true).await;
}
#[tokio::test]
async fn priority_change_during_headless_configuration_read_suppresses_old_state() {
    headless_configuration_priority_change(true, false).await;
}
#[tokio::test]
async fn priority_change_during_headless_configuration_call_reports_uncertainty() {
    headless_configuration_priority_change(true, true).await;
}

#[tokio::test]
async fn same_arc_registration_change_during_call_reports_uncertainty_without_replay() {
    let pty = PtyTransport::default();
    let session = target().session_id;
    let input = Arc::new(GatedConfiguration::new());
    pty.bind(session.clone(), input.clone());
    let headless = Arc::new(Headless::default());
    let router = Arc::new(RoutingTurnExec::new(
        CodexAppServerTransport::new(),
        pty.clone(),
        headless.clone(),
    ));
    let pending = pending_configuration(router.clone(), session.clone(), true);
    input.entered.acquire().await.unwrap().forget();
    pty.bind(session, input.clone());
    input.release.add_permits(1);
    assert_configuration_route_changed(pending.await.unwrap(), true);
    assert_eq!(input.accepted_calls.load(Ordering::SeqCst), 1);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unchanged_pending_configuration_keeps_exact_original_result_and_single_admission() {
    for headed in [false, true] {
        for write in [false, true] {
            let session = target().session_id;
            let input = Arc::new(GatedConfiguration::new());
            let pty = PtyTransport::default();
            if headed {
                pty.bind(session.clone(), input.clone());
            }
            let router = Arc::new(RoutingTurnExec::new(
                CodexAppServerTransport::new(),
                pty,
                input.clone(),
            ));
            let pending = pending_configuration(router.clone(), session, write);
            input.entered.acquire().await.unwrap().forget();
            input.release.add_permits(1);
            assert_eq!(
                pending.await.unwrap().unwrap(),
                json!({"private":"old-backend-secret"})
            );
            assert_eq!(
                input.accepted_calls.load(Ordering::SeqCst),
                usize::from(write)
            );
            assert_eq!(input.reads.load(Ordering::SeqCst), usize::from(!write));
        }
    }
}

#[tokio::test]
async fn existing_priority_owner_refuses_configuration_before_backend_admission() {
    let session = target().session_id;
    let input = Arc::new(GatedConfiguration::new());
    let pty = PtyTransport::default();
    pty.bind(session.clone(), input.clone());
    let priority = CodexAppServerTransport::new();
    priority.mark_live_with_pid(session.clone(), std::process::id());
    let headless = Arc::new(Headless::default());
    let router = RoutingTurnExec::new(priority, pty, headless.clone());
    assert_eq!(
        router.acp_state(&session).await.unwrap()["methods"],
        json!([])
    );
    assert_eq!(
        router
            .acp_call(&session, "session/set_mode", json!({}))
            .await
            .unwrap_err()
            .code,
        codes::METHOD_NOT_FOUND
    );
    assert_eq!(input.reads.load(Ordering::SeqCst), 0);
    assert_eq!(input.accepted_calls.load(Ordering::SeqCst), 0);
    assert_eq!(headless.0.load(Ordering::SeqCst), 0);
}
