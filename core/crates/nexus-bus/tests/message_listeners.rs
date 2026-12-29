//! Who is noted for an accepted message, and when the listeners are woken.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_bus::Bus;
use nexus_contracts::ack::{AckRequest, AckResponse, AckThreadsRequest};
use nexus_contracts::batch::{ConsumeRequest, NexusBatch};
use nexus_contracts::events::WsEvent;
use nexus_contracts::hooks::{
    DeliveryTiming, HookAction, HookBeforeSendRequest, HookBeforeSendResult,
};
use nexus_contracts::ports::{
    BusPort, Caller, DispatchPort, EventSink, IdentityPort, MessageHookPort, PortResult,
};
use nexus_contracts::register::{
    HeartbeatResponse, MemberListRequest, MemberListResponse, RegisterRequest, RegisterResponse,
    StatusRequest, StatusResponse, Whoami,
};
use nexus_contracts::{
    codes, AcceptedMessageListeners, AgentId, ContractError, GatewayProjectionEffect, Kind,
    Locality, MessageId, SendRequest, SendTarget, SessionId, Tier,
};
use nexus_store::repos::HookNotices;
use nexus_store::{DaemonStore, Store};
use tokio::sync::Semaphore;

const HOOK: &str = "message.accepted";

#[derive(Default)]
struct Listeners {
    plugins: Mutex<Vec<String>>,
    woken: AtomicUsize,
}

impl Listeners {
    fn set(&self, plugins: &[&str]) {
        *self.plugins.lock().unwrap() = plugins.iter().map(ToString::to_string).collect();
    }
}

impl AcceptedMessageListeners for Listeners {
    fn listeners(&self) -> Vec<String> {
        self.plugins.lock().unwrap().clone()
    }

    fn noted(&self) {
        self.woken.fetch_add(1, Ordering::SeqCst);
    }
}

/// Stops everyone who comes by until it is opened.
struct Barrier {
    reached: Semaphore,
    open: Semaphore,
}

impl Barrier {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            reached: Semaphore::new(0),
            open: Semaphore::new(0),
        })
    }

    async fn pass(&self) {
        self.reached.add_permits(1);
        self.open.acquire().await.unwrap().forget();
    }

    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.reached.acquire())
            .await
            .expect("nobody came by")
            .unwrap()
            .forget();
    }
}

/// Where a send is held up, if at all.
#[derive(Default)]
struct Outside {
    before_send: Option<Arc<Barrier>>,
    projection: Option<Arc<Barrier>>,
}

#[async_trait]
impl MessageHookPort for Outside {
    async fn before_send(
        &self,
        request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        if let Some(barrier) = &self.before_send {
            barrier.pass().await;
        }
        Ok(HookBeforeSendResult {
            evaluation_id: request.evaluation_id,
            action: HookAction::Continue,
            message: request.message,
            timing: Some(DeliveryTiming::Interrupt),
            executed_by: Vec::new(),
        })
    }
}

#[async_trait]
impl EventSink for Outside {
    async fn emit(&self, _event: WsEvent) {}

    async fn project(&self, _effect: GatewayProjectionEffect) {
        if let Some(barrier) = &self.projection {
            barrier.pass().await;
        }
    }
}

#[async_trait]
impl DispatchPort for Outside {
    async fn enqueue(&self, _recipient: &SessionId, _message: &MessageId) -> PortResult<()> {
        Ok(())
    }

    async fn consume(&self, _caller: &Caller, _req: ConsumeRequest) -> PortResult<NexusBatch> {
        unreachable!()
    }

    async fn ack(&self, _caller: &Caller, _req: AckRequest) -> PortResult<AckResponse> {
        unreachable!()
    }

    async fn ack_threads(
        &self,
        _caller: &Caller,
        _req: AckThreadsRequest,
    ) -> PortResult<AckResponse> {
        unreachable!()
    }
}

/// Nobody has a name, so the only one to write to is the person at the computer.
#[async_trait]
impl IdentityPort for Outside {
    async fn resolve(&self, _project: &str, name: &str) -> PortResult<Caller> {
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: name.into(),
        })
    }

    async fn register(&self, _req: RegisterRequest) -> PortResult<RegisterResponse> {
        unreachable!()
    }

    async fn whoami(&self, _caller: &Caller) -> PortResult<Whoami> {
        unreachable!()
    }

    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> PortResult<MemberListResponse> {
        unreachable!()
    }

    async fn status(&self, _caller: &Caller, _req: StatusRequest) -> PortResult<StatusResponse> {
        unreachable!()
    }

    async fn heartbeat(&self, _caller: &Caller) -> PortResult<HeartbeatResponse> {
        unreachable!()
    }

    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> PortResult<nexus_contracts::AssignProjectResponse> {
        unreachable!()
    }
}

struct Scene {
    _directory: tempfile::TempDir,
    store: Arc<Store>,
    bus: Arc<Bus>,
    listeners: Arc<Listeners>,
}

impl Scene {
    async fn new(outside: Outside) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nexus.db");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let outside = Arc::new(outside);
        let bus = Arc::new(Bus::new_with_message_hooks(
            store.clone(),
            outside.clone(),
            outside.clone(),
            outside.clone(),
            outside,
        ));
        let listeners = Arc::new(Listeners::default());
        bus.set_message_listeners(listeners.clone());
        Self {
            _directory: directory,
            store,
            bus,
            listeners,
        }
    }

    /// Sends in the background, as somebody who is not waited for.
    fn send(&self) -> tokio::task::JoinHandle<String> {
        self.send_body("hello")
    }

    fn send_body(&self, body: &str) -> tokio::task::JoinHandle<String> {
        let bus = self.bus.clone();
        let body = body.to_string();
        tokio::spawn(async move {
            let caller = Caller {
                agent_id: Some(AgentId("a_alpha".into())),
                session: SessionId("s_alpha".into()),
                name: "alpha".into(),
                project: "default".into(),
                tier: Tier::Agent,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            };
            let request = SendRequest {
                to: SendTarget::dm_name("operator"),
                summary: None,
                body,
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            };
            let ack = bus.send_with_kind(&caller, request, Kind::Agent).await;
            ack.unwrap().message_id.0
        })
    }

    async fn waiting(&self, plugin: &str) -> Vec<String> {
        let notices = HookNotices::new(&self.store, HOOK);
        let due = notices.due(plugin, 10, 1 << 20).await.unwrap();
        due.iter()
            .map(|notice| notice.payload["messageId"].as_str().unwrap().to_string())
            .collect()
    }
}

#[tokio::test]
async fn a_plugin_switched_on_while_a_hook_is_asked_hears_of_the_message() {
    let asked = Barrier::new();
    let scene = Scene::new(Outside {
        before_send: Some(asked.clone()),
        ..Default::default()
    })
    .await;
    let sending = scene.send();
    asked.reached().await;

    scene.listeners.set(&["diary"]);
    asked.open.add_permits(1);

    let message = sending.await.unwrap();
    assert_eq!(scene.waiting("diary").await, [message]);
}

#[tokio::test]
async fn a_plugin_switched_on_while_the_message_waits_to_be_written_hears_of_it() {
    let scene = Scene::new(Outside::default()).await;
    let writing = scene.store.write_lock().lock_owned().await;
    let sending = scene.send();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!sending.is_finished());

    scene.listeners.set(&["diary"]);
    drop(writing);

    let message = sending.await.unwrap();
    assert_eq!(scene.waiting("diary").await, [message]);
}

#[tokio::test]
async fn nothing_is_noted_after_the_cleanup_for_a_plugin_switched_off_meanwhile() {
    let asked = Barrier::new();
    let scene = Scene::new(Outside {
        before_send: Some(asked.clone()),
        ..Default::default()
    })
    .await;
    scene.listeners.set(&["diary"]);
    let sending = scene.send();
    asked.reached().await;

    scene.listeners.set(&[]);
    let notices = HookNotices::new(&scene.store, HOOK);
    notices.keep_only(&[]).await.unwrap();
    asked.open.add_permits(1);
    sending.await.unwrap();
    scene.listeners.set(&["diary"]);

    assert!(scene.waiting("diary").await.is_empty());
}

#[tokio::test]
async fn listeners_are_woken_with_the_commit_also_when_the_sender_is_gone() {
    let projected = Barrier::new();
    let scene = Scene::new(Outside {
        projection: Some(projected.clone()),
        ..Default::default()
    })
    .await;
    scene.listeners.set(&["diary"]);
    let sending = scene.send();
    projected.reached().await;

    sending.abort();
    assert!(sending.await.unwrap_err().is_cancelled());

    assert_eq!(scene.waiting("diary").await.len(), 1);
    assert_eq!(scene.listeners.woken.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn accepted_message_notices_carry_monotonic_step_numbers_before_listeners_see_them() {
    let scene = Scene::new(Outside::default()).await;
    scene.listeners.set(&["diary"]);

    let m1 = scene.send_body("first message").await.unwrap();
    let m2 = scene.send_body("second message").await.unwrap();

    let notices = HookNotices::new(&scene.store, HOOK);
    let due = notices.due("diary", 10, 1 << 20).await.unwrap();
    assert_eq!(due.len(), 2);
    assert_eq!(due[0].payload["messageId"].as_str(), Some(m1.as_str()));
    assert_eq!(due[0].payload["stepNumber"].as_i64(), Some(1_000_000_000));
    assert!(due[0].payload["stepId"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert_eq!(due[0].payload["turnId"].as_str(), Some(m1.as_str()));

    assert_eq!(due[1].payload["messageId"].as_str(), Some(m2.as_str()));
    assert_eq!(due[1].payload["stepNumber"].as_i64(), Some(1_000_000_001));
    assert!(due[1].payload["stepId"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert_ne!(due[0].payload["stepId"], due[1].payload["stepId"]);
    assert_eq!(due[1].payload["turnId"].as_str(), Some(m2.as_str()));
}

#[tokio::test]
async fn bus_messages_receive_durable_step_numbers_even_with_zero_plugin_listeners() {
    let scene = Scene::new(Outside::default()).await;
    // Deliberately zero plugin listeners registered.
    scene.listeners.set(&[]);

    let m1 = scene.send_body("no listener one").await.unwrap();
    let m2 = scene.send_body("no listener two").await.unwrap();

    // Check durable steps in nexus.db via ConversationSteps directly.
    let mut rows = scene
        .store
        .identity_conn()
        .query(
            "SELECT session_id, step_number, turn_id, source FROM conversation_steps ORDER BY step_number ASC",
            (),
        )
        .await
        .unwrap();
    let mut steps = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        let sid: String = row.get(0).unwrap();
        let num: i64 = row.get(1).unwrap();
        let turn: Option<String> = row.get(2).unwrap();
        let src: String = row.get(3).unwrap();
        steps.push((sid, num, turn, src));
    }
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0].1, 1_000_000_000);
    assert_eq!(steps[0].2.as_deref(), Some(m1.as_str()));
    assert_eq!(steps[0].3, "bus");
    assert_eq!(steps[1].1, 1_000_000_001);
    assert_eq!(steps[1].2.as_deref(), Some(m2.as_str()));
    assert_eq!(steps[1].3, "bus");
}

#[tokio::test]
async fn bus_message_delivers_when_step_table_is_unavailable_or_slow() {
    let scene = Scene::new(Outside::default()).await;
    scene.listeners.set(&[]);

    // 1. Slow nexus.db (write lock held > 50ms): send must NOT hang or abort.
    let slow_guard = scene.store.lock_identity_write().await;
    let started = std::time::Instant::now();
    let slow_mid = scene.send_body("deliver during slow store").await.unwrap();
    assert!(!slow_mid.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "slow step allocation must not stall bus message delivery"
    );
    drop(slow_guard);

    // 2. Broken/unavailable step table: send must STILL deliver cleanly (never ?-abort).
    scene
        .store
        .identity_conn()
        .execute("DROP TABLE conversation_steps", ())
        .await
        .unwrap();
    let broken_mid = scene
        .send_body("deliver when step table missing")
        .await
        .unwrap();
    assert!(!broken_mid.is_empty());
}
