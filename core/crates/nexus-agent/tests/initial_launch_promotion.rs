//! Disposable Agent/native ownership witnesses; no provider or Core availability claim.
use async_trait::async_trait;
use nexus_agent::{
    adapter::{
        engine::{AcpEngine, AcpNativeAuthPolicy, HarnessCommand, LaunchCtx},
        OpenCodeAdapter,
    },
    service::{
        DeferredInitialLaunchLifecycle, InitialLaunchCandidate, InitialLaunchOpen,
        InitialLaunchPhase, PreparedInitialLaunchLifecycle,
    },
    Adapter, AdapterRegistry, Agent,
};
use nexus_contracts::{acp::AcpMessage, *};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

struct Identity;
#[async_trait]
impl IdentityPort for Identity {
    async fn register(&self, _: RegisterRequest) -> PortResult<RegisterResponse> {
        unimplemented!()
    }
    async fn whoami(&self, _: &Caller) -> PortResult<Whoami> {
        unimplemented!()
    }
    async fn resolve(&self, _: &str, _: &str) -> PortResult<Caller> {
        Ok(caller())
    }
    async fn members(&self, _: &Caller, _: MemberListRequest) -> PortResult<MemberListResponse> {
        unimplemented!()
    }
    async fn status(&self, _: &Caller, _: StatusRequest) -> PortResult<StatusResponse> {
        unimplemented!()
    }
    async fn heartbeat(&self, _: &Caller) -> PortResult<HeartbeatResponse> {
        unimplemented!()
    }
    async fn assign_project(&self, _: &str, _: &str) -> PortResult<AssignProjectResponse> {
        unimplemented!()
    }
}
struct Events;
struct Guard;
#[async_trait]
impl AcpBootstrapPromotionGuard for Guard {
    async fn validate_current_admin_control(&self) -> AcpPortResult<()> {
        Ok(())
    }
    fn is_retired(&self) -> bool {
        false
    }
}
#[async_trait]
impl EventSink for Events {
    async fn emit(&self, _: WsEvent) {}
}
fn session() -> SessionId {
    SessionId("s-fixture".into())
}
fn caller() -> Caller {
    Caller {
        agent_id: Some(AgentId("a-fixture".into())),
        session: session(),
        name: "fixture".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}
fn target() -> AcpSessionTarget {
    AcpSessionTarget {
        agent_id: AgentId("a-fixture".into()),
        runtime_id: session(),
        session_id: session(),
        conversation_id: None,
    }
}
fn request(id: &str, method: &str, params: &str) -> AcpMessage {
    AcpMessage::parse(
        1,
        &format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"{method}","params":{params}}}"#),
    )
    .unwrap()
}
async fn receive(channel: &mut AcpAttachment) -> AcpMessage {
    tokio::time::timeout(Duration::from_secs(2), channel.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .message()
        .clone()
}

struct Life {
    pending_available: AtomicBool,
    entered: Notify,
    release: Semaphore,
    park: AtomicBool,
    revoked: AtomicBool,
    prepares: AtomicUsize,
    activated: AtomicBool,
    prepared_drops: AtomicUsize,
}
impl Default for Life {
    fn default() -> Self {
        Self {
            pending_available: AtomicBool::new(true),
            entered: Notify::new(),
            release: Semaphore::new(0),
            park: AtomicBool::new(false),
            revoked: AtomicBool::new(false),
            prepares: AtomicUsize::new(0),
            activated: AtomicBool::new(false),
            prepared_drops: AtomicUsize::new(0),
        }
    }
}
struct Prepared(Arc<Life>);
impl Drop for Prepared {
    fn drop(&mut self) {
        self.0.prepared_drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl PreparedInitialLaunchLifecycle for Prepared {
    fn activate(&mut self, c: &InitialLaunchCandidate) -> PortResult<()> {
        assert_eq!(c.native_root(), "created-root");
        assert_eq!(c.session_id(), &session());
        self.0.activated.store(true, Ordering::SeqCst);
        Ok(())
    }
}
struct Lifecycle(Arc<Life>);
#[async_trait]
impl DeferredInitialLaunchLifecycle for Lifecycle {
    fn pending_bootstrap_available(&self) -> bool {
        self.0.pending_available.load(Ordering::Acquire)
    }
    async fn prepare(
        &self,
        c: &InitialLaunchCandidate,
    ) -> PortResult<Box<dyn PreparedInitialLaunchLifecycle>> {
        assert_eq!(c.native_root(), "created-root");
        self.0.prepares.fetch_add(1, Ordering::SeqCst);
        self.0.entered.notify_one();
        if self.0.park.load(Ordering::SeqCst) {
            self.0.release.acquire().await.unwrap().forget();
        }
        Ok(Box::new(Prepared(self.0.clone())))
    }
    fn revoke(&self) {
        self.0.revoked.store(true, Ordering::SeqCst);
    }
}
fn agent(grant: bool) -> Agent {
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(|ctx| {
            Arc::new(OpenCodeAdapter::with_command_and_context(
                fixture_command(),
                ctx,
            )) as Arc<dyn Adapter>
        }),
        profile(),
    );
    let agent = Agent::new(registry, Arc::new(Identity), Arc::new(Events));
    if grant {
        agent.with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods)
    } else {
        agent
    }
}
fn fixture_command() -> HarnessCommand {
    HarnessCommand { program:env!("CARGO_BIN_EXE_fake_acp_agent").into(),env:vec![
   ("FAKE_ACP_SESSION_PROTOCOL".into(),"1".into()),
   ("FAKE_ACP_PROTOCOL_INITIALIZE_RESULT".into(),r#"{"protocolVersion":1,"authMethods":[{"id":"ok","name":"OK"}]}"#.into()),
   ("FAKE_ACP_PROTOCOL_INITIAL_NEW_ERROR".into(),r#"{"code":-32000,"message":"auth"}"#.into()),
   ("FAKE_ACP_PROTOCOL_CREATION_RESULT".into(),r#"{"sessionId":"created-root","configOptions":[{"id":"model","name":"Model","category":"model","type":"select","currentValue":"before","options":[{"value":"before","name":"Before"}]}]}"#.into()),
   ("FAKE_ACP_PROTOCOL_CREATION_UPDATES".into(),r#"[{"sessionId":"created-root","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"model","name":"Model","category":"model","type":"select","currentValue":"after","options":[{"value":"after","name":"After"}]}]}}]"#.into()),
  ],..Default::default() }
}
fn profile() -> nexus_agent::adapter::AdapterModelReportingProfile {
    nexus_agent::adapter::AdapterModelReportingProfile::new(
        ModelReportBackend::new("inert-test").unwrap(),
        ModelEvidenceCapability::Supported,
        ModelEvidenceCapability::Unsupported,
        ModelEvidenceCapability::Unsupported,
        nexus_agent::adapter::AcpModelMetadataDialect::ConfigOptions {
            source: ModelObservationSource::new("fixture-config").unwrap(),
        },
    )
    .unwrap()
}
struct Sink {
    identity: model_report::ModelProfileIdentity,
    revoked: AtomicBool,
    models: Mutex<Vec<String>>,
    life: Arc<Life>,
    premature: AtomicBool,
}
impl model_report::ModelObservationSink for Sink {
    fn accepts_profile(&self, p: &model_report::ModelProfileIdentity) -> bool {
        !self.revoked.load(Ordering::SeqCst) && self.identity.matches(p)
    }
    fn bind_native_root(&self, root: &str) -> bool {
        root == "created-root" && !self.revoked.load(Ordering::SeqCst)
    }
    fn observe(&self, u: model_report::NativeModelUpdate) -> bool {
        if self.revoked.load(Ordering::SeqCst) {
            return false;
        }
        if !self.life.activated.load(Ordering::SeqCst) {
            self.premature.store(true, Ordering::SeqCst);
        }
        if let model_report::ModelEvidenceValue::Observed(v) = u.value {
            self.models.lock().unwrap().push(v.model_id);
        }
        true
    }
    fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
    }
}
async fn open(
    agent: &Agent,
    life: Arc<Life>,
    initial_prompt: bool,
) -> PortResult<InitialLaunchOpen> {
    agent
        .open_initial_session_for(
            session(),
            "fixture",
            "default",
            agent.prepare_adapter(&HarnessId::new("opencode").unwrap())?,
            Some("/tmp".into()),
            vec![("NEXUS_ACP_AUTHENTICATION".into(), "agent-methods".into())],
            None,
            initial_prompt,
            Arc::new(Lifecycle(life)),
        )
        .await
}

#[tokio::test]
async fn pending_process_receipt_is_captured_and_exact_registration_owned() {
    let agent = agent(true);
    let pending = open(&agent, Arc::new(Life::default()), false)
        .await
        .unwrap();
    let InitialLaunchOpen::AwaitingAuthentication(receipt) = pending else {
        panic!("pending launch expected")
    };
    assert_eq!(receipt.session_id(), &session());
    let ids = receipt.process_ids().expect("original managed spawn tuple");
    assert!(ids.os_pid > 0 && ids.os_pgid > 0);
    assert!(agent.validate_pending_initial_launch(&receipt).is_ok());
    assert!(!format!("{receipt:?}").contains(&ids.os_pid.to_string()));
    // Reusing the same public session is a different registration occurrence.
    open(&agent, Arc::new(Life::default()), false)
        .await
        .unwrap();
    assert!(agent.validate_pending_initial_launch(&receipt).is_err());
    agent.detach_session(&session(), true).await;
}

#[tokio::test]
async fn pending_certification_is_exact_lifecycle_scoped_and_not_tuple_presence() {
    let agent = agent(true);
    let old = Arc::new(Life::default());
    old.pending_available.store(false, Ordering::Release);
    let InitialLaunchOpen::AwaitingAuthentication(pending) =
        open(&agent, old.clone(), false).await.unwrap()
    else {
        panic!("pending launch expected")
    };
    assert!(pending.process_ids().is_some());
    assert!(agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .is_err());
    old.pending_available.store(true, Ordering::Release);
    let bootstrap = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    bootstrap.attachment.close().await.unwrap();

    let successor = Arc::new(Life::default());
    successor.pending_available.store(false, Ordering::Release);
    open(&agent, successor.clone(), false).await.unwrap();
    // Completing or revoking the retired lifecycle cannot certify the successor.
    old.pending_available.store(true, Ordering::Release);
    assert!(agent.validate_pending_initial_launch(&pending).is_err());
    assert!(agent
        .with_pending_initial_launch(&pending, || {
            successor.pending_available.store(true, Ordering::Release);
        })
        .is_err());
    assert!(agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .is_err());
    assert!(!agent.can_respawn(&session()));
    successor.pending_available.store(true, Ordering::Release);
    let bootstrap = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    bootstrap.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}

#[tokio::test]
async fn original_sink_is_retained_until_removal_and_deferred_owner_has_no_agent_cycle() {
    let agent = Arc::new(agent(true));
    let life = Arc::new(Life::default());
    let prepared = agent
        .prepare_adapter(&HarnessId::new("opencode").unwrap())
        .unwrap();
    let sink = Arc::new(Sink {
        identity: prepared.profile().unwrap().identity().clone(),
        revoked: AtomicBool::new(false),
        models: Mutex::new(Vec::new()),
        life: life.clone(),
        premature: AtomicBool::new(false),
    });
    agent
        .open_initial_session_for(
            session(),
            "fixture",
            "default",
            prepared,
            Some("/tmp".into()),
            vec![],
            Some(sink.clone()),
            false,
            Arc::new(Lifecycle(life.clone())),
        )
        .await
        .unwrap();
    assert!(!sink.revoked.load(Ordering::SeqCst));
    let attached = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    let weak = Arc::downgrade(&agent);
    drop(agent);
    assert!(weak.upgrade().is_none());
    assert!(sink.revoked.load(Ordering::SeqCst));
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(attached.promotion.promote(&Guard).await.is_err());
    attached.attachment.close().await.unwrap();
}

struct Revocable {
    revoked: AtomicBool,
    retired: AtomicBool,
}
#[async_trait]
impl AcpBootstrapPromotionGuard for Revocable {
    async fn validate_current_admin_control(&self) -> AcpPortResult<()> {
        if self.revoked.load(Ordering::SeqCst) {
            Err(AcpPortError::StaleBinding)
        } else {
            Ok(())
        }
    }
    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
    }
}
#[tokio::test]
async fn authority_and_known_retirement_after_blocked_prepare_prevent_adoption() {
    for retire in [false, true] {
        let agent = agent(true);
        let life = Arc::new(Life::default());
        life.park.store(true, Ordering::SeqCst);
        open(&agent, life.clone(), false).await.unwrap();
        let attached = created(&agent).await;
        let guard = Arc::new(Revocable {
            revoked: AtomicBool::new(false),
            retired: AtomicBool::new(false),
        });
        let g = guard.clone();
        let promotion = attached.promotion.clone();
        let pending = tokio::spawn(async move { promotion.promote(g.as_ref()).await });
        life.entered.notified().await;
        if retire {
            guard.retired.store(true, Ordering::SeqCst);
        } else {
            guard.revoked.store(true, Ordering::SeqCst);
        }
        life.release.add_permits(1);
        assert!(pending.await.unwrap().is_err());
        assert!(!life.activated.load(Ordering::SeqCst));
        assert_eq!(life.prepared_drops.load(Ordering::SeqCst), 1);
        assert_eq!(
            agent.session_phase(&session()),
            Some(InitialLaunchPhase::PromotionFailed)
        );
        assert!(!agent.can_respawn(&session()));
        attached.attachment.close().await.unwrap();
        agent.detach_session(&session(), true).await;
    }
}

#[tokio::test]
async fn cancelled_prepare_releases_original_owner_and_permanently_fences_promotion() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    life.park.store(true, Ordering::SeqCst);
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let promotion = attached.promotion.clone();
    let pending = tokio::spawn(async move { promotion.promote(&Guard).await });
    life.entered.notified().await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    assert!(life.revoked.load(Ordering::SeqCst));
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::PromotionFailed)
    );
    assert!(attached.promotion.promote(&Guard).await.is_err());
    assert!(!agent.is_live(&session()));
    attached.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}

struct FinalValidationGate {
    calls: AtomicUsize,
    entered: Notify,
    release: Semaphore,
}
#[async_trait]
impl AcpBootstrapPromotionGuard for FinalValidationGate {
    async fn validate_current_admin_control(&self) -> AcpPortResult<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 2 {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        Ok(())
    }
    fn is_retired(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn cancellation_after_native_adoption_drops_prepared_guard_without_ready_publication() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let guard = Arc::new(FinalValidationGate {
        calls: AtomicUsize::new(0),
        entered: Notify::new(),
        release: Semaphore::new(0),
    });
    let g = guard.clone();
    let promotion = attached.promotion.clone();
    let pending = tokio::spawn(async move { promotion.promote(g.as_ref()).await });
    tokio::time::timeout(Duration::from_secs(2), guard.entered.notified())
        .await
        .unwrap();
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::Promoting)
    );
    assert!(agent.attach_acp(&caller(), &target()).await.is_err());
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    assert_eq!(life.prepared_drops.load(Ordering::SeqCst), 1);
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(!life.activated.load(Ordering::SeqCst));
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::PromotionFailed)
    );
    assert!(!agent.is_live(&session()));
    assert!(!agent.can_respawn(&session()));
    assert!(attached.promotion.promote(&Guard).await.is_err());
    attached.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}

#[tokio::test]
async fn scope_close_ends_blocked_first_authority_validation() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let guard = Arc::new(FinalValidationGate {
        calls: AtomicUsize::new(2),
        entered: Notify::new(),
        release: Semaphore::new(0),
    });
    let g = guard.clone();
    let promotion = attached.promotion.clone();
    let mut pending = tokio::spawn(async move { promotion.promote(g.as_ref()).await });
    tokio::time::timeout(Duration::from_secs(2), guard.entered.notified())
        .await
        .unwrap();
    attached.attachment.close().await.unwrap();
    let completed = tokio::time::timeout(Duration::from_millis(250), &mut pending).await;
    let stopped = matches!(completed, Ok(Ok(Err(_))));
    let phase = agent.session_phase(&session());
    if !pending.is_finished() {
        pending.abort();
        let _ = pending.await;
    }
    agent.detach_session(&session(), true).await;
    assert!(
        stopped,
        "scope close left first authority await pending: {phase:?}"
    );
    assert_eq!(phase, Some(InitialLaunchPhase::PromotionFailed));
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(!life.activated.load(Ordering::SeqCst));
}

struct TakeGate {
    entered: Notify,
    release: Semaphore,
}
// Only the two cancellation controls below use this wrapper. Existing witnesses
// continue exercising the production OpenCode Adapter delegation unchanged.
struct TimedNativeFixture {
    engine: AcpEngine,
    ctx: LaunchCtx,
    take: Option<Arc<TakeGate>>,
}
#[async_trait]
impl Adapter for TimedNativeFixture {
    async fn open_session(&self) -> Result<(), nexus_common::NexusError> {
        self.engine.spawn_and_initialize(&fixture_command()).await?;
        self.engine.new_session(Some("/tmp"), &self.ctx).await
    }
    async fn resume(&self, _: &str) -> Result<(), nexus_common::NexusError> {
        unreachable!("fixture never resumes")
    }
    async fn inject(&self, _: String) -> Result<(), nexus_agent::adapter::AdapterInjectError> {
        unreachable!("fixture never injects")
    }
    async fn stream_updates(
        &self,
    ) -> Result<Vec<nexus_agent::StreamEvent>, nexus_common::NexusError> {
        unreachable!("fixture never streams a prompt")
    }
    async fn native_bootstrap_state(&self) -> nexus_agent::adapter::engine::NativeBootstrapState {
        self.engine.native_bootstrap_state().await
    }
    async fn attach_acp_bootstrap(
        &self,
        target: &AcpSessionTarget,
        proof: &nexus_agent::adapter::engine::AcpAwaitingAuthentication,
    ) -> AcpPortResult<AcpAttachment> {
        self.engine.attach_acp_bootstrap(target, proof).await
    }
    async fn take_initial_launch_completion(
        &self,
        proof: &nexus_agent::adapter::engine::AcpAwaitingAuthentication,
    ) -> AcpPortResult<Option<nexus_agent::adapter::engine::AcpInitialLaunchCompletion>> {
        if let Some(gate) = &self.take {
            gate.entered.notify_one();
            gate.release.acquire().await.unwrap().forget();
        }
        self.engine.take_initial_launch_completion(proof).await
    }
    async fn kill(&self) {
        self.engine.kill().await;
    }
}
fn timed_agent(timeout: Duration, take: Option<Arc<TakeGate>>) -> Agent {
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx| {
            Arc::new(TimedNativeFixture {
                engine: AcpEngine::new()
                    .with_native_authentication_policy(ctx.native_authentication)
                    .with_session_open_timeout(timeout),
                ctx,
                take: take.clone(),
            }) as Arc<dyn Adapter>
        }),
        profile(),
    );
    Agent::new(registry, Arc::new(Identity), Arc::new(Events))
        .with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods)
}

#[tokio::test]
async fn exact_native_deadline_ends_blocked_first_authority_validation() {
    let agent = timed_agent(Duration::from_millis(500), None);
    let life = Arc::new(Life::default());
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let guard = Arc::new(FinalValidationGate {
        calls: AtomicUsize::new(2),
        entered: Notify::new(),
        release: Semaphore::new(0),
    });
    let g = guard.clone();
    let promotion = attached.promotion.clone();
    let mut pending = tokio::spawn(async move { promotion.promote(g.as_ref()).await });
    tokio::time::timeout(Duration::from_secs(2), guard.entered.notified())
        .await
        .unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(2), &mut pending).await;
    let stopped = matches!(completed, Ok(Ok(Err(_))));
    let phase = agent.session_phase(&session());
    if !pending.is_finished() {
        pending.abort();
        let _ = pending.await;
    }
    attached.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
    assert!(
        stopped,
        "actual native deadline did not cancel first authority await"
    );
    assert_eq!(phase, Some(InitialLaunchPhase::PromotionFailed));
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(!life.activated.load(Ordering::SeqCst));
}

#[tokio::test]
async fn scope_close_ends_blocked_completion_acquisition() {
    let gate = Arc::new(TakeGate {
        entered: Notify::new(),
        release: Semaphore::new(0),
    });
    let agent = timed_agent(Duration::from_secs(60), Some(gate.clone()));
    let life = Arc::new(Life::default());
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let promotion = attached.promotion.clone();
    let mut pending = tokio::spawn(async move { promotion.promote(&Guard).await });
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    attached.attachment.close().await.unwrap();
    let completed = tokio::time::timeout(Duration::from_millis(250), &mut pending).await;
    let stopped = matches!(completed, Ok(Ok(Err(_))));
    let phase = agent.session_phase(&session());
    if !pending.is_finished() {
        pending.abort();
        let _ = pending.await;
    }
    agent.detach_session(&session(), true).await;
    assert!(
        stopped,
        "scope close did not cancel completion acquisition await"
    );
    assert_eq!(phase, Some(InitialLaunchPhase::PromotionFailed));
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(!life.activated.load(Ordering::SeqCst));
}

#[tokio::test]
async fn original_snapshot_and_immediate_following_update_preserve_order_after_original_observer_activation(
) {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    let prepared = agent
        .prepare_adapter(&HarnessId::new("opencode").unwrap())
        .unwrap();
    let sink = Arc::new(Sink {
        identity: prepared.profile().unwrap().identity().clone(),
        revoked: AtomicBool::new(false),
        models: Mutex::new(Vec::new()),
        life: life.clone(),
        premature: AtomicBool::new(false),
    });
    agent
        .open_initial_session_for(
            session(),
            "fixture",
            "default",
            prepared,
            Some("/tmp".into()),
            vec![],
            Some(sink.clone()),
            false,
            Arc::new(Lifecycle(life.clone())),
        )
        .await
        .unwrap();
    let attached = created(&agent).await;
    assert!(sink.models.lock().unwrap().is_empty());
    attached.promotion.promote(&Guard).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while sink.models.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*sink.models.lock().unwrap(), ["before", "after"]);
    assert!(!sink.premature.load(Ordering::SeqCst));
    assert_eq!(
        agent.acp_state(&session()).await.unwrap()["session"]["configOptions"][0]["currentValue"],
        "after"
    );
    attached.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
    assert!(sink.revoked.load(Ordering::SeqCst));
}

#[tokio::test]
async fn never_polled_open_owns_and_revokes_original_deferred_lifecycle() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    let future = agent.open_initial_session_for(
        session(),
        "fixture",
        "default",
        agent
            .prepare_adapter(&HarnessId::new("opencode").unwrap())
            .unwrap(),
        None,
        vec![],
        None,
        false,
        Arc::new(Lifecycle(life.clone())),
    );
    drop(future);
    assert!(life.revoked.load(Ordering::SeqCst));
    assert!(!agent.has_session(&session()));
}

#[tokio::test]
async fn dropping_only_the_promotion_owner_fails_the_retained_launch_without_ready_or_retry() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    open(&agent, life.clone(), false).await.unwrap();
    let AcpBootstrapAttachment {
        attachment,
        promotion,
    } = created(&agent).await;
    drop(promotion);
    assert!(life.revoked.load(Ordering::SeqCst));
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::PromotionFailed)
    );
    assert!(!agent.is_live(&session()));
    assert!(!agent.can_respawn(&session()));
    attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}
#[tokio::test]
async fn stale_unclaimed_promotion_owner_cannot_revoke_or_promote_a_successor_scope() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    let prepared = agent
        .prepare_adapter(&HarnessId::new("opencode").unwrap())
        .unwrap();
    let sink = Arc::new(Sink {
        identity: prepared.profile().unwrap().identity().clone(),
        revoked: AtomicBool::new(false),
        models: Mutex::new(Vec::new()),
        life: life.clone(),
        premature: AtomicBool::new(false),
    });
    agent
        .open_initial_session_for(
            session(),
            "fixture",
            "default",
            prepared,
            Some("/tmp".into()),
            vec![],
            Some(sink.clone()),
            false,
            Arc::new(Lifecycle(life.clone())),
        )
        .await
        .unwrap();
    let old = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    old.attachment.close().await.unwrap();
    let mut successor = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    assert!(old.promotion.promote(&Guard).await.is_err());
    drop(old.promotion);
    assert!(!life.revoked.load(Ordering::SeqCst));
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::AwaitingAuthentication)
    );
    drive_created(&mut successor).await;
    successor.promotion.promote(&Guard).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while sink.models.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*sink.models.lock().unwrap(), ["before", "after"]);
    assert!(!sink.revoked.load(Ordering::SeqCst));
    assert!(!sink.premature.load(Ordering::SeqCst));
    assert_eq!(
        agent.acp_state(&session()).await.unwrap()["session"]["sessionId"],
        "created-root"
    );
    successor.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}
async fn created(agent: &Agent) -> AcpBootstrapAttachment {
    let mut attached = agent
        .attach_acp_bootstrap(&caller(), &target())
        .await
        .unwrap();
    drive_created(&mut attached).await;
    attached
}
async fn drive_created(attached: &mut AcpBootstrapAttachment) {
    for request in [
        request(
            "1",
            "initialize",
            r#"{"protocolVersion":1,"clientCapabilities":{}}"#,
        ),
        request("1e0", "authenticate", r#"{"methodId":"ok"}"#),
        request("9007199254740993", "_nexus/resume_initial_launch", "{}"),
    ] {
        attached
            .attachment
            .sender()
            .send(request.clone())
            .await
            .unwrap();
        let response = receive(&mut attached.attachment).await;
        response.validate_response_to(&request).unwrap();
    }
}

#[tokio::test]
async fn grant_is_default_deny_and_initial_prompt_is_excluded_before_retention() {
    for (grant, prompt) in [(false, false), (true, true)] {
        let agent = agent(grant);
        let life = Arc::new(Life::default());
        assert!(open(&agent, life.clone(), prompt).await.is_err());
        assert_eq!(
            agent.session_phase(&session()),
            Some(InitialLaunchPhase::Errored)
        );
        assert!(agent
            .attach_acp_bootstrap(&caller(), &target())
            .await
            .is_err());
        assert!(life.revoked.load(Ordering::SeqCst));
        agent.detach_session(&session(), true).await;
    }
}
#[tokio::test]
async fn retained_launch_is_noninjectable_then_exact_one_shot_promotion_installs_actual_primary() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    assert!(matches!(
        open(&agent, life.clone(), false).await.unwrap(),
        InitialLaunchOpen::AwaitingAuthentication(_)
    ));
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::AwaitingAuthentication)
    );
    assert!(!agent.is_live(&session()));
    assert!(!agent.can_respawn(&session()));
    assert!(!life.revoked.load(Ordering::SeqCst));
    let attached = created(&agent).await;
    attached.promotion.promote(&Guard).await.unwrap();
    assert!(agent.is_live(&session()));
    assert!(life.activated.load(Ordering::SeqCst));
    assert_eq!(life.prepares.load(Ordering::SeqCst), 1);
    assert!(attached.promotion.promote(&Guard).await.is_err());
    attached.attachment.close().await.unwrap();
    let primary = agent.attach_acp(&caller(), &target()).await.unwrap();
    assert_eq!(primary.target().conversation_id.as_deref(), Some("primary"));
    primary.close().await.unwrap();
    agent.detach_session(&session(), true).await;
}
#[tokio::test]
async fn removal_during_prepare_revokes_original_owner_and_never_publishes_ready() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    life.park.store(true, Ordering::SeqCst);
    open(&agent, life.clone(), false).await.unwrap();
    let attached = created(&agent).await;
    let promotion = attached.promotion.clone();
    let pending = tokio::spawn(async move { promotion.promote(&Guard).await });
    life.entered.notified().await;
    assert_eq!(
        agent.session_phase(&session()),
        Some(InitialLaunchPhase::Promoting)
    );
    agent.detach_session(&session(), true).await;
    assert!(life.revoked.load(Ordering::SeqCst));
    life.release.add_permits(1);
    assert!(pending.await.unwrap().is_err());
    assert!(!agent.is_live(&session()));
    attached.attachment.close().await.unwrap();
}

#[tokio::test]
async fn ready_session_can_respawn_after_external_process_death() {
    let agent = agent(true);
    let life = Arc::new(Life::default());
    assert!(matches!(
        open(&agent, life.clone(), false).await.unwrap(),
        InitialLaunchOpen::AwaitingAuthentication(_)
    ));
    assert!(!agent.can_respawn(&session()));
    let attached = created(&agent).await;
    attached.promotion.promote(&Guard).await.unwrap();
    assert_eq!(agent.session_phase(&session()), Some(InitialLaunchPhase::Ready));
    assert!(agent.is_live(&session()));
    // Once promoted to Ready, a dead adapter must never be blocked as "retained and not Ready".
    assert!(agent.can_respawn(&session()));
    attached.attachment.close().await.unwrap();
    agent.detach_session(&session(), true).await;
    assert!(agent.can_respawn(&session()));
}

#[tokio::test]
async fn initial_launch_loads_saved_launch_config_instructions_for_fresh_headless_session() {
    struct TempDirGuard(std::path::PathBuf);
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let tmp_path = std::env::temp_dir().join(format!(
        "nexus-agent-init-cfg-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_path).unwrap();
    let _tmp_guard = TempDirGuard(tmp_path.clone());
    let sid = session();
    let instructions_text = "x".repeat(65_536);
    let saved = LaunchConfig {
        instructions: Some(LaunchStandingInstructions {
            text: instructions_text.clone(),
            sha256: None,
            role_id: Some("builder".into()),
            project_id: Some("default".into()),
            version_tag: None,
        }),
        ..LaunchConfig::default()
    };
    nexus_common::save_launch_config_snapshot(&tmp_path, &sid, &saved).unwrap();

    let captured_instructions: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let cap = captured_instructions.clone();
    let mut registry = AdapterRegistry::new();
    registry.register_observed(
        &HarnessId::new("opencode").unwrap(),
        Arc::new(move |ctx: LaunchCtx| {
            let text = ctx
                .launch_config
                .as_ref()
                .and_then(|c| c.instructions.as_ref())
                .map(|i| i.text.clone());
            *cap.lock().unwrap() = text;
            Arc::new(OpenCodeAdapter::with_command_and_context(
                fixture_command(),
                ctx,
            )) as Arc<dyn Adapter>
        }),
        profile(),
    );
    let agent = Agent::new(registry, Arc::new(Identity), Arc::new(Events))
        .with_native_authentication_policy(AcpNativeAuthPolicy::AgentMethods);
    let prepared = agent
        .prepare_adapter(&HarnessId::new("opencode").unwrap())
        .unwrap();
    let life = Arc::new(Life::default());
    agent
        .open_initial_session_for(
            sid,
            "fixture",
            "default",
            prepared,
            Some(tmp_path.to_string_lossy().into_owned()),
            vec![(
                "NEXUS_HOME".into(),
                tmp_path.to_string_lossy().into_owned(),
            )],
            None,
            false,
            Arc::new(Lifecycle(life)),
        )
        .await
        .unwrap();

    let got = captured_instructions
        .lock()
        .unwrap()
        .clone()
        .expect("fresh headless launch must load saved launch_config instructions");
    assert_eq!(got.len(), 65_536);
    assert_eq!(got, instructions_text);
}
