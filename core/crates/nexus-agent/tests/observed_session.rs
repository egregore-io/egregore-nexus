//! Actual Agent service with inert adapters: captured open/entry ownership, not native execution.
use async_trait::async_trait;
use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
use nexus_agent::service::OpenedSession;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, Agent, StreamEvent};
use nexus_common::NexusError;
use nexus_contracts::model_report::{
    ModelObservationSink, ModelProfileIdentity, NativeModelUpdate,
};
use nexus_contracts::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;

struct Identity(bool);
#[async_trait]
impl IdentityPort for Identity {
    async fn register(&self, _: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unimplemented!()
    }
    async fn whoami(&self, _: &Caller) -> Result<Whoami, ContractError> {
        unimplemented!()
    }
    async fn resolve(&self, _: &str, _: &str) -> Result<Caller, ContractError> {
        if !self.0 {
            return Err(ContractError {
                code: codes::NOT_FOUND,
                message: "absent".into(),
            });
        }
        Ok(Caller {
            agent_id: None,
            session: sid(),
            name: "agent".into(),
            project: "default".into(),
            tier: Tier::Agent,
            locality: Default::default(),
            access: None,
            principal_id: None,
        })
    }
    async fn members(
        &self,
        _: &Caller,
        _: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unimplemented!()
    }
    async fn status(&self, _: &Caller, _: StatusRequest) -> Result<StatusResponse, ContractError> {
        unimplemented!()
    }
    async fn heartbeat(&self, _: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unimplemented!()
    }
    async fn assign_project(
        &self,
        _: &str,
        _: &str,
    ) -> Result<AssignProjectResponse, ContractError> {
        unimplemented!()
    }
}

struct Sink {
    identity: ModelProfileIdentity,
    closed: AtomicBool,
}
impl ModelObservationSink for Sink {
    fn accepts_profile(&self, p: &ModelProfileIdentity) -> bool {
        !self.closed.load(Ordering::SeqCst) && self.identity.matches(p)
    }
    fn bind_native_root(&self, _: &str) -> bool {
        !self.closed.load(Ordering::SeqCst)
    }
    fn observe(&self, _: NativeModelUpdate) -> bool {
        !self.closed.load(Ordering::SeqCst)
    }
    fn revoke(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}
impl Sink {
    fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

struct Events {
    entered: Notify,
    release: Semaphore,
    park_spawn: AtomicBool,
    events: Mutex<Vec<WsEvent>>,
}
impl Default for Events {
    fn default() -> Self {
        Self {
            entered: Notify::new(),
            release: Semaphore::new(0),
            park_spawn: AtomicBool::new(false),
            events: Mutex::new(Vec::new()),
        }
    }
}
#[async_trait]
impl EventSink for Events {
    async fn emit(&self, event: WsEvent) {
        if matches!(event, WsEvent::AgentSpawned { .. }) && self.park_spawn.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        self.events.lock().unwrap().push(event);
    }
}

struct Native {
    sink: Arc<Sink>,
    entered: Notify,
    release: Semaphore,
    park: AtomicBool,
    fail: AtomicBool,
    resume_fail: AtomicBool,
    opens: AtomicUsize,
    resumes: AtomicUsize,
    news: AtomicUsize,
    kills: AtomicUsize,
    root: Mutex<Option<String>>,
    park_root: AtomicBool,
    root_entered: Notify,
    root_release: Semaphore,
    park_kill: AtomicBool,
    kill_entered: Notify,
    kill_release: Semaphore,
    injected_turns: AtomicUsize,
}
#[async_trait]
impl Adapter for Native {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        if self.park.load(Ordering::SeqCst) {
            self.release.acquire().await.unwrap().forget();
        }
        if self.fail.load(Ordering::SeqCst) {
            Err(NexusError::Adapter("native open cause".into()))
        } else {
            Ok(())
        }
    }
    async fn resume(&self, key: &str) -> Result<(), NexusError> {
        self.resumes.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        if self.park.load(Ordering::SeqCst) {
            self.release.acquire().await.unwrap().forget();
        }
        if key == "invalid-model" {
            return Err(NexusError::Invalid("model missing from catalog".into()));
        }
        if self.resume_fail.load(Ordering::SeqCst) {
            Err(NexusError::Adapter("load cause".into()))
        } else {
            Ok(())
        }
    }
    async fn new_session_only(&self) -> Result<(), NexusError> {
        self.news.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn inject(&self, _: String) -> Result<(), AdapterInjectError> {
        self.injected_turns.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(vec![])
    }
    async fn acp_session_id(&self) -> Option<String> {
        self.root_entered.notify_one();
        if self.park_root.load(Ordering::SeqCst) {
            self.root_release.acquire().await.unwrap().forget();
        }
        self.root.lock().unwrap().clone()
    }
    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        Some(nexus_common::RuntimeProcessIds {
            os_pid: 123,
            os_pgid: 456,
        })
    }
    async fn kill(&self) {
        assert!(self.sink.closed(), "observer closes before native kill");
        self.kill_entered.notify_one();
        if self.park_kill.load(Ordering::SeqCst) {
            self.kill_release.acquire().await.unwrap().forget();
        }
        self.kills.fetch_add(1, Ordering::SeqCst);
    }
}

struct Fixture {
    agent: Agent,
    sink: Arc<Sink>,
    native: Arc<Native>,
    events: Arc<Events>,
    calls: Arc<AtomicUsize>,
    injected: Arc<AtomicBool>,
}
fn sid() -> SessionId {
    SessionId("s_observed".into())
}
fn kind() -> HarnessId {
    HarnessId::new("observed-test").unwrap()
}
fn profile() -> AdapterModelReportingProfile {
    AdapterModelReportingProfile::new(
        ModelReportBackend::new("inert-test").unwrap(),
        ModelEvidenceCapability::Supported,
        ModelEvidenceCapability::Unsupported,
        ModelEvidenceCapability::Unsupported,
        AcpModelMetadataDialect::ConfigOptions {
            source: ModelObservationSource::new("inert-config").unwrap(),
        },
    )
    .unwrap()
}
fn fixture(resolves: bool, panic_factory: bool) -> Fixture {
    let profile = profile();
    let sink = Arc::new(Sink {
        identity: profile.identity().clone(),
        closed: AtomicBool::new(false),
    });
    let native = Arc::new(Native {
        sink: sink.clone(),
        entered: Notify::new(),
        release: Semaphore::new(0),
        park: AtomicBool::new(false),
        fail: AtomicBool::new(false),
        resume_fail: AtomicBool::new(false),
        opens: AtomicUsize::new(0),
        resumes: AtomicUsize::new(0),
        news: AtomicUsize::new(0),
        kills: AtomicUsize::new(0),
        root: Mutex::new(Some("actual-native-root".into())),
        park_root: AtomicBool::new(false),
        root_entered: Notify::new(),
        root_release: Semaphore::new(0),
        park_kill: AtomicBool::new(false),
        kill_entered: Notify::new(),
        kill_release: Semaphore::new(0),
        injected_turns: AtomicUsize::new(0),
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let injected = Arc::new(AtomicBool::new(false));
    let mut registry = AdapterRegistry::new();
    let (n, c, i) = (native.clone(), calls.clone(), injected.clone());
    registry.register_observed(
        &kind(),
        Arc::new(move |ctx| {
            c.fetch_add(1, Ordering::SeqCst);
            assert!(!panic_factory, "factory cause");
            i.store(ctx.model_reporting.is_some(), Ordering::SeqCst);
            n.clone()
        }),
        profile,
    );
    let events = Arc::new(Events::default());
    Fixture {
        agent: Agent::new(registry, Arc::new(Identity(resolves)), events.clone()),
        sink,
        native,
        events,
        calls,
        injected,
    }
}
async fn open(f: &Fixture, resume: Option<&str>) -> Result<OpenedSession, ContractError> {
    f.agent
        .open_session_for_observed(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            resume,
            f.sink.clone(),
        )
        .await
}

fn spawn_cancellable_open(
    f: &Fixture,
    resume: bool,
    shutdown: CancellationToken,
    attempt: CancellationToken,
) -> tokio::task::JoinHandle<Result<nexus_agent::service::UnpublishedAcpSession, ContractError>> {
    let agent = f.agent.clone();
    let sink = f.sink.clone();
    tokio::spawn(async move {
        agent
            .spawn_unpublished_session_with_resume_policy_cancellable(
                sid(),
                "agent",
                "default",
                agent.prepare_adapter(&kind()).unwrap(),
                None,
                vec![],
                resume.then_some("actual-native-root"),
                Some(sink),
                None,
                nexus_agent::service::AcpResumeFallback::RefuseFreshSession,
                shutdown,
                attempt,
            )
            .await
    })
}

#[tokio::test]
async fn cancellable_unpublished_open_revokes_and_awaits_exact_native_cleanup() {
    for shutdown_wins in [false, true] {
        for resume in [false, true] {
            let f = fixture(false, false);
            f.native.park.store(true, Ordering::SeqCst);
            f.native.park_kill.store(true, Ordering::SeqCst);
            let shutdown = CancellationToken::new();
            let attempt = CancellationToken::new();
            let opening = spawn_cancellable_open(&f, resume, shutdown.clone(), attempt.clone());
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                f.native.entered.notified(),
            )
            .await
            .expect("native open entered");
            if shutdown_wins {
                shutdown.cancel();
            } else {
                attempt.cancel();
            }
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                f.native.kill_entered.notified(),
            )
            .await
            .expect("cancelled adapter must be explicitly disposed");
            assert!(f.sink.closed());
            assert!(
                !opening.is_finished(),
                "cancellation must await native cleanup"
            );
            assert!(!f.agent.has_session(&sid()));
            assert!(f.events.events.lock().unwrap().is_empty());
            f.native.kill_release.add_permits(1);
            let result = tokio::time::timeout(std::time::Duration::from_secs(1), opening)
                .await
                .expect("cleanup settles")
                .expect("open task joins");
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("cancelled open must never become publishable"),
            };
            assert_eq!(error.code, codes::INTERNAL_ERROR);
            assert_eq!(
                error.message,
                if shutdown_wins {
                    "daemon is shutting down"
                } else {
                    "runtime was stopped by operator"
                }
            );
            assert_eq!(f.native.kills.load(Ordering::SeqCst), 1);
            assert_eq!(f.native.opens.load(Ordering::SeqCst), usize::from(!resume));
            assert_eq!(f.native.resumes.load(Ordering::SeqCst), usize::from(resume));
            assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
            assert_eq!(f.native.injected_turns.load(Ordering::SeqCst), 0);
            assert!(!f.agent.has_session(&sid()));
        }
    }
}

#[tokio::test]
async fn cancellation_during_native_id_read_disposes_old_adapter_without_killing_successor() {
    for shutdown_wins in [false, true] {
        let old = fixture(false, false);
        old.native.park_root.store(true, Ordering::SeqCst);
        let shutdown = CancellationToken::new();
        let attempt = CancellationToken::new();
        let opening = spawn_cancellable_open(&old, false, shutdown.clone(), attempt.clone());
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            old.native.root_entered.notified(),
        )
        .await
        .expect("native id acquisition entered");
        let new = fixture(false, false);
        let current = old
            .agent
            .open_session_for_observed(
                sid(),
                "replacement",
                "default",
                new.agent.prepare_adapter(&kind()).unwrap(),
                None,
                vec![],
                None,
                new.sink.clone(),
            )
            .await
            .unwrap();
        let prior_events = old.events.events.lock().unwrap().len();
        if shutdown_wins {
            shutdown.cancel();
        } else {
            attempt.cancel();
        }
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), opening)
            .await
            .expect("cancellation must not wait for native id acquisition")
            .expect("open task joins");
        assert!(result.is_err());
        assert!(old.sink.closed());
        assert_eq!(old.native.kills.load(Ordering::SeqCst), 1);
        assert_eq!(new.native.kills.load(Ordering::SeqCst), 0);
        assert!(!new.sink.closed());
        assert_eq!(
            old.agent.with_current_binding(&current, || true),
            Some(true)
        );
        assert_eq!(old.events.events.lock().unwrap().len(), prior_events);
        assert_eq!(old.native.injected_turns.load(Ordering::SeqCst), 0);
        assert_eq!(new.native.injected_turns.load(Ordering::SeqCst), 0);
        old.agent.detach_opened_session(&current, true).await;
    }
}

#[tokio::test]
async fn unpublished_native_cleanup_timeout_is_reported_without_publication() {
    for failed_open in [false, true] {
        let f = fixture(false, false);
        f.native.park.store(!failed_open, Ordering::SeqCst);
        f.native.fail.store(failed_open, Ordering::SeqCst);
        f.native.park_kill.store(true, Ordering::SeqCst);
        let attempt = CancellationToken::new();
        let opening = spawn_cancellable_open(&f, false, CancellationToken::new(), attempt.clone());
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            f.native.entered.notified(),
        )
        .await
        .expect("native open entered");
        if !failed_open {
            attempt.cancel();
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            f.native.kill_entered.notified(),
        )
        .await
        .expect("exact adapter cleanup entered");
        let result = tokio::time::timeout(std::time::Duration::from_secs(7), opening)
            .await
            .expect("cleanup deadline bounds return")
            .expect("open task joins");
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("uncertain cleanup cannot publish"),
        };
        assert_eq!(
            error.message,
            "unpublished ACP cancellation cleanup timed out"
        );
        assert_eq!(
            f.native.kills.load(Ordering::SeqCst),
            0,
            "no completed cleanup is claimed"
        );
        assert!(f.sink.closed());
        assert!(!f.agent.has_session(&sid()));
        assert!(f.events.events.lock().unwrap().is_empty());
        assert_eq!(f.native.injected_turns.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn uncancelled_unpublished_open_retains_native_root_and_publishes_normally() {
    let f = fixture(false, false);
    let unpublished =
        spawn_cancellable_open(&f, true, CancellationToken::new(), CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(unpublished.native_root(), Some("actual-native-root"));
    assert!(!unpublished.used_fresh_fallback());
    assert!(!f.agent.has_session(&sid()));
    assert!(!f.sink.closed());
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 0);
    let fence = f.agent.capture_session_publication(&unpublished);
    let current = match f
        .agent
        .publish_session_after_identity_commit(unpublished, &fence)
        .await
    {
        Ok(current) => current,
        Err(_) => panic!("uncontested open must publish"),
    };
    assert_eq!(f.agent.with_current_binding(&current, || true), Some(true));
    assert!(!f.sink.closed());
    assert_eq!(f.native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
    assert_eq!(f.native.injected_turns.load(Ordering::SeqCst), 0);
    f.agent.detach_opened_session(&current, true).await;
}

fn spawn_open(f: &Fixture) -> tokio::task::JoinHandle<Result<OpenedSession, ContractError>> {
    let agent = f.agent.clone();
    let sink = f.sink.clone();
    tokio::spawn(async move {
        agent
            .open_session_for_observed(
                sid(),
                "agent",
                "default",
                agent.prepare_adapter(&kind()).unwrap(),
                None,
                vec![],
                None,
                sink,
            )
            .await
    })
}
async fn entered(n: &Notify) {
    tokio::time::timeout(std::time::Duration::from_secs(2), n.notified())
        .await
        .expect("actual operation entered gate");
}

#[test]
fn dropping_never_polled_open_revokes_before_factory() {
    let f = fixture(false, false);
    drop(f.agent.open_session_for_observed(
        sid(),
        "agent",
        "default",
        f.agent.prepare_adapter(&kind()).unwrap(),
        None,
        vec![],
        None,
        f.sink.clone(),
    ));
    assert!(f.sink.closed());
    assert_eq!(f.calls.load(Ordering::SeqCst), 0);
    assert!(!f.agent.has_session(&sid()));
}

#[tokio::test]
async fn cancellation_during_open_closes_captured_observer_without_binding() {
    let f = fixture(false, false);
    f.native.park.store(true, Ordering::SeqCst);
    let task = spawn_open(&f);
    entered(&f.native.entered).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(f.sink.closed());
    assert!(!f.agent.has_session(&sid()));
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn success_carries_actual_root_and_replacement_invalidates_exact_receipt() {
    let f = fixture(false, false);
    let receipt = open(&f, None).await.unwrap();
    assert!(f.injected.load(Ordering::SeqCst));
    assert_eq!(receipt.native_root(), Some("actual-native-root"));
    assert_eq!(
        receipt.process_ids(),
        Some(nexus_common::RuntimeProcessIds {
            os_pid: 123,
            os_pgid: 456
        })
    );
    assert!(!f.sink.closed());
    assert_eq!(f.agent.with_current_binding(&receipt, || 42), Some(42));
    f.agent
        .bind_session(sid(), "replacement", "default", f.native.clone(), false);
    assert!(f.sink.closed());
    assert_eq!(f.agent.with_current_binding(&receipt, || 42), None);
    assert!(f.agent.is_live(&sid()));
}

#[tokio::test]
async fn failed_open_retains_errored_entry_but_revokes_observer() {
    let f = fixture(false, false);
    f.native.fail.store(true, Ordering::SeqCst);
    let error = match open(&f, None).await {
        Err(e) => e,
        Ok(_) => panic!("expected failure"),
    };
    assert!(error.message.contains("native open cause"));
    assert!(f.sink.closed());
    assert!(f.agent.has_session(&sid()));
    assert!(!f.agent.is_live(&sid()));
    assert!(matches!(
        f.events.events.lock().unwrap().as_slice(),
        [WsEvent::AgentStatus {
            presence: Presence::Offline,
            paused: false,
            ..
        }]
    ));
}

#[tokio::test]
async fn factory_panic_revokes_pending_observer() {
    let f = fixture(false, true);
    let error = match spawn_open(&f).await {
        Err(e) => e,
        Ok(_) => panic!("factory must panic"),
    };
    assert!(error.is_panic());
    assert!(f.sink.closed());
    assert!(!f.agent.has_session(&sid()));
}

#[tokio::test]
async fn foreign_profile_rejects_before_factory_and_revokes_only_supplied_sink() {
    let f = fixture(false, false);
    let foreign = Arc::new(Sink {
        identity: profile().identity().clone(),
        closed: AtomicBool::new(false),
    });
    let result = f
        .agent
        .open_session_for_observed(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            foreign.clone(),
        )
        .await;
    assert!(result.is_err());
    assert!(foreign.closed());
    assert!(!f.sink.closed());
    assert_eq!(f.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn resume_fallback_keeps_captured_adapter_and_actual_new_root() {
    let f = fixture(false, false);
    f.native.resume_fail.store(true, Ordering::SeqCst);
    let receipt = open(&f, Some("not-the-actual-root")).await.unwrap();
    assert_eq!(receipt.native_root(), Some("actual-native-root"));
    assert_eq!(f.calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.news.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn invalid_resume_configuration_never_falls_back_to_a_fresh_session() {
    let f = fixture(false, false);
    let Err(error) = open(&f, Some("invalid-model")).await else {
        panic!("invalid model must fail the launch");
    };
    assert!(error.message.contains("model missing from catalog"));
    assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
    assert!(!f.agent.is_live(&sid()));
}

#[tokio::test]
async fn detach_closes_before_optional_kill() {
    for kill in [false, true] {
        let f = fixture(false, false);
        let receipt = open(&f, None).await.unwrap();
        assert!(f.agent.detach_session(&sid(), kill).await);
        assert!(f.sink.closed());
        assert_eq!(f.agent.with_current_binding(&receipt, || ()), None);
        assert_eq!(f.native.kills.load(Ordering::SeqCst), usize::from(kill));
        assert!(!f.agent.detach_session(&sid(), kill).await);
    }
}

#[tokio::test]
async fn both_remove_selectors_close_before_kill() {
    for resolves in [false, true] {
        let f = fixture(resolves, false);
        open(&f, None).await.unwrap();
        let result = f
            .agent
            .remove(RemoveRequest {
                agent_id: None,
                name: "agent".into(),
                kill: true,
            })
            .await
            .unwrap();
        assert_eq!(result.status, "removed");
        assert!(f.sink.closed());
        assert_eq!(f.native.kills.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn cancellation_at_final_event_closes_observer_but_retains_bound_delivery_effect() {
    let f = fixture(false, false);
    f.events.park_spawn.store(true, Ordering::SeqCst);
    let task = spawn_open(&f);
    entered(&f.events.entered).await;
    assert!(f.agent.is_live(&sid()));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(f.sink.closed());
    assert!(f.agent.is_live(&sid()));
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn old_final_event_completion_cannot_certify_replaced_entry() {
    let f = fixture(false, false);
    f.events.park_spawn.store(true, Ordering::SeqCst);
    let task = spawn_open(&f);
    entered(&f.events.entered).await;
    f.agent
        .bind_session(sid(), "replacement", "default", f.native.clone(), false);
    f.events.release.add_permits(1);
    let receipt = task.await.unwrap().unwrap();
    assert!(f.sink.closed());
    assert_eq!(f.agent.with_current_binding(&receipt, || ()), None);
}

#[tokio::test]
async fn cancel_old_after_observed_replacement_preserves_new_sink_and_binding() {
    let old = fixture(false, false);
    old.events.park_spawn.store(true, Ordering::SeqCst);
    let task = spawn_open(&old);
    entered(&old.events.entered).await;
    // The OLD operation has already bound, and is parked only in its final publication.
    old.events.park_spawn.store(false, Ordering::SeqCst);
    let new = fixture(false, false);
    let receipt = old
        .agent
        .open_session_for_observed(
            sid(),
            "agent",
            "default",
            new.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            new.sink.clone(),
        )
        .await
        .unwrap();
    assert!(old.sink.closed());
    assert!(!new.sink.closed());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(!new.sink.closed());
    assert_eq!(old.agent.with_current_binding(&receipt, || 1), Some(1));
    assert!(old.agent.detach_session(&sid(), true).await);
    assert!(new.sink.closed());
    assert_eq!(new.native.kills.load(Ordering::SeqCst), 1);
    assert_eq!(old.native.kills.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exact_receipt_detach_closes_and_kills_only_its_current_binding() {
    let old = fixture(false, false);
    let stale = open(&old, None).await.unwrap();
    let new = fixture(false, false);
    let current = old
        .agent
        .open_session_for_observed(
            sid(),
            "agent",
            "default",
            new.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            new.sink.clone(),
        )
        .await
        .unwrap();
    assert!(old.sink.closed());
    assert!(!old.agent.detach_opened_session(&stale, true).await);
    assert!(old.agent.is_live(&sid()));
    assert!(!new.sink.closed());
    assert_eq!(
        old.agent.with_current_binding(&current, || true),
        Some(true)
    );
    assert_eq!(old.native.kills.load(Ordering::SeqCst), 0);
    assert_eq!(new.native.kills.load(Ordering::SeqCst), 0);
    assert!(old.agent.detach_opened_session(&current, true).await);
    assert!(!old.agent.has_session(&sid()));
    assert!(new.sink.closed());
    assert_eq!(new.native.kills.load(Ordering::SeqCst), 1);
    assert!(!old.agent.detach_opened_session(&current, true).await);
    assert_eq!(new.native.kills.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn staged_native_open_is_not_bound_or_announced_when_identity_is_refused() {
    let f = fixture(false, false);
    let unpublished = f
        .agent
        .spawn_unpublished_session(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            Some(f.sink.clone()),
        )
        .await
        .unwrap();
    assert_eq!(unpublished.native_root(), Some("actual-native-root"));
    assert_eq!(unpublished.session_id(), &sid());
    assert!(!f.agent.has_session(&sid()));
    assert!(!f
        .events
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| matches!(event, WsEvent::AgentSpawned { .. })));
    unpublished.dispose_loser().await;
    assert!(f.sink.closed());
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 1);
    assert!(!f.agent.has_session(&sid()));
}

#[tokio::test]
async fn staged_publication_cannot_replace_a_newer_binding_after_identity_await() {
    let old = fixture(false, false);
    let unpublished = old
        .agent
        .spawn_unpublished_session(
            sid(),
            "agent",
            "default",
            old.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            Some(old.sink.clone()),
        )
        .await
        .unwrap();
    let fence = old.agent.capture_session_publication(&unpublished);
    let new = fixture(false, false);
    let current = old
        .agent
        .open_session_for_observed(
            sid(),
            "replacement",
            "default",
            new.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            None,
            new.sink.clone(),
        )
        .await
        .unwrap();
    let prior_events = old.events.events.lock().unwrap().len();
    let refused = match old
        .agent
        .publish_session_after_identity_commit(unpublished, &fence)
        .await
    {
        Err(unpublished) => unpublished,
        Ok(_) => panic!("stale staged entry must not publish"),
    };
    refused.dispose_loser().await;
    assert_eq!(old.events.events.lock().unwrap().len(), prior_events);
    assert_eq!(
        old.agent.with_current_binding(&current, || true),
        Some(true)
    );
    assert!(!new.sink.closed());
    assert_eq!(old.native.kills.load(Ordering::SeqCst), 1);
    assert_eq!(new.native.kills.load(Ordering::SeqCst), 0);
    // This service-only test has no durable identity writer; the AppState fixture
    // separately audits roots on transaction refusal and prior-root replacement.
    old.agent.detach_opened_session(&current, true).await;
}

#[tokio::test]
async fn unpublished_fresh_fallback_requires_own_failed_no_hint_resume() {
    let f = fixture(false, false);
    f.native.resume_fail.store(true, Ordering::SeqCst);
    let unpublished = f
        .agent
        .spawn_unpublished_session(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            Some("old-native-root"),
            Some(f.sink.clone()),
        )
        .await
        .unwrap();
    assert!(unpublished.used_fresh_fallback());
    assert_eq!(f.native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.news.load(Ordering::SeqCst), 1);
    assert!(!f.agent.has_session(&sid()));
    unpublished.dispose_loser().await;
    let f = fixture(false, false);
    let unpublished = f
        .agent
        .spawn_unpublished_session(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            Some("old-native-root"),
            Some(f.sink.clone()),
        )
        .await
        .unwrap();
    assert!(
        !unpublished.used_fresh_fallback(),
        "changed native root alone is not fallback proof"
    );
    assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
    unpublished.dispose_loser().await;
    let f = fixture(false, false);
    f.native.resume_fail.store(true, Ordering::SeqCst);
    let rejected = f
        .agent
        .spawn_unpublished_session_with_resume_model(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            Some("old-native-root"),
            Some(f.sink.clone()),
            Some(
                nexus_agent::adapter::ResumeConfiguredModel::new(
                    "old-native-root".into(),
                    "native-model".into(),
                )
                .unwrap(),
            ),
        )
        .await;
    assert!(
        rejected.is_err(),
        "a configured-model hint may never fall back on an adapter error"
    );
    assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn t158_explicit_resume_refuses_fresh_session_fallback_on_transient_adapter_error() {
    use nexus_agent::service::AcpResumeFallback;

    let f = fixture(false, false);
    f.native.resume_fail.store(true, Ordering::SeqCst);
    let rejected = f
        .agent
        .spawn_unpublished_session_with_resume_policy(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            Some("old-native-root"),
            Some(f.sink.clone()),
            None,
            AcpResumeFallback::RefuseFreshSession,
        )
        .await;
    assert!(
        rejected.is_err(),
        "T-158: explicit ACP resume must fail closed instead of falling back to session/new"
    );
    assert_eq!(f.native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.native.news.load(Ordering::SeqCst),
        0,
        "explicit ACP resume must never call new_session_only on transient resume failure"
    );
    assert_eq!(f.native.kills.load(Ordering::SeqCst), 1);
    assert!(f.sink.closed());
    assert!(!f.agent.has_session(&sid()));

    // Positive control: when adapter.resume succeeds, RefuseFreshSession returns the resumed session.
    let f = fixture(false, false);
    let unpublished = f
        .agent
        .spawn_unpublished_session_with_resume_policy(
            sid(),
            "agent",
            "default",
            f.agent.prepare_adapter(&kind()).unwrap(),
            None,
            vec![],
            Some("actual-native-root"),
            Some(f.sink.clone()),
            None,
            AcpResumeFallback::RefuseFreshSession,
        )
        .await
        .unwrap();
    assert!(!unpublished.used_fresh_fallback());
    assert_eq!(unpublished.native_root(), Some("actual-native-root"));
    assert_eq!(f.native.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(f.native.news.load(Ordering::SeqCst), 0);
    unpublished.dispose_loser().await;
}

#[tokio::test]
async fn absent_native_root_is_not_synthesized_from_resume_or_name() {
    let f = fixture(false, false);
    *f.native.root.lock().unwrap() = None;
    let receipt = open(&f, Some("suggested-resume-root")).await.unwrap();
    assert_eq!(receipt.native_root(), None);
    assert!(!f.sink.closed());
    // This receipt does not authorize model activation: its later caller requires an actual root.
    assert_eq!(f.agent.with_current_binding(&receipt, || ()), Some(()));
}

#[tokio::test]
async fn legacy_open_does_not_inject_or_close_unrelated_reporting() {
    let f = fixture(false, false);
    let ledger = f
        .agent
        .open_session_for(sid(), "agent", "default", kind(), None, vec![], None)
        .await
        .unwrap();
    assert_eq!(
        ledger,
        Some(nexus_common::RuntimeProcessIds {
            os_pid: 123,
            os_pgid: 456
        })
    );
    assert!(!f.injected.load(Ordering::SeqCst));
    assert!(!f.sink.closed());
    assert!(f.agent.detach_session(&sid(), false).await);
    assert!(!f.sink.closed());
}
