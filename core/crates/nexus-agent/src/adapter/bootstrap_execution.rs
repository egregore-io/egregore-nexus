//! Rootless, exact-owner native bootstrap control. This is not primary readiness.
//! One retained proof spans engine generations; one operation and one lifetime create
//! are retained here. Every stored raw copy has its own existing shared-native-budget
//! reservation (three times encoded text, not RSS/decoded-intermediate accounting).
use super::*;
use crate::adapter::engine::native_bootstrap::AcpAwaitingAuthentication;
use nexus_common::process_ids::RuntimeProcessIds;
use std::time::Duration;

pub(in crate::adapter) struct PromotionLatch {
    state: Mutex<u8>,
    changed: Notify,
    deadline: tokio::time::Instant,
}
impl PromotionLatch {
    fn new(timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(0),
            changed: Notify::new(),
            deadline: tokio::time::Instant::now() + timeout,
        })
    }
    pub(in crate::adapter) fn fail(&self) {
        let mut state = self.state.lock().unwrap();
        if *state != 2 {
            *state = 3;
        }
        drop(state);
        self.changed.notify_waiters();
    }
    pub(in crate::adapter) fn valid(&self) -> bool {
        *self.state.lock().unwrap() < 2 && tokio::time::Instant::now() < self.deadline
    }
    pub(in crate::adapter) fn adopt(&self) -> AcpPortResult<()> {
        let mut state = self.state.lock().unwrap();
        if *state != 0 || tokio::time::Instant::now() >= self.deadline {
            return Err(AcpPortError::StaleBinding);
        }
        *state = 1;
        Ok(())
    }
    pub(in crate::adapter) fn finish<T>(&self, apply: impl FnOnce() -> T) -> AcpPortResult<T> {
        let mut state = self.state.lock().unwrap();
        if *state != 1 || tokio::time::Instant::now() >= self.deadline {
            return Err(AcpPortError::StaleBinding);
        }
        let held = apply();
        *state = 2;
        drop(state);
        self.changed.notify_waiters();
        Ok(held)
    }
    async fn wait(&self, bridge: &Bridge) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let stopped = bridge.stop.notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            if *self.state.lock().unwrap() >= 2 {
                return;
            }
            tokio::select! { _=&mut changed=>{}, _=&mut stopped=>{self.fail();return;}, _=tokio::time::sleep_until(self.deadline)=>{self.fail();return;} }
        }
    }
    pub(in crate::adapter) async fn failed(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if *self.state.lock().unwrap() == 3 {
                return;
            }
            tokio::select! {_=&mut changed=>{},_=tokio::time::sleep_until(self.deadline)=>{self.fail();return;}}
        }
    }
}

const MAX_CONTROL_ATTEMPTS: usize = 8;
const RESUME: &str = "_nexus/resume_initial_launch";

fn agent_method(method: &Value) -> bool {
    method
        .get("type")
        .is_none_or(|kind| kind.as_str() == Some("agent"))
}
fn selected_method(methods: &[Value], id: &str) -> bool {
    let mut matching = methods
        .iter()
        .filter(|method| method["id"].as_str() == Some(id));
    matching.next().is_some_and(agent_method) && matching.next().is_none()
}
fn has_agent_method(result: &Value) -> bool {
    let Some(methods) = result["authMethods"].as_array() else {
        return false;
    };
    let mut ids = HashMap::new();
    for method in methods {
        if let Some(id) = method["id"].as_str() {
            ids.entry(id)
                .and_modify(|valid| *valid = None)
                .or_insert(Some(agent_method(method)));
        }
    }
    ids.values().any(|valid| *valid == Some(true))
}

/// State of the retained original launch, not a generic errored/ready classification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcpBootstrapPhase {
    AwaitingAuthentication,
    Authenticating,
    AuthenticatedNoSession,
    LoggingOut,
    CreatingInitialSession,
    NativeSessionCreated,
    InitialCreationFailed,
    OutcomeUnknown,
}

/// Owned actual native completion. It neither installs a primary root nor promotes
/// an Agent. Captured process IDs are spawn evidence, never a liveness assertion.
/// Holding this receipt also holds the original evidence slot and both raw budgets.
pub struct AcpInitialLaunchCompletion {
    root: String,
    process_ids: Option<RuntimeProcessIds>,
    proof: AcpAwaitingAuthentication,
    instance: Arc<()>,
    _response: AcpMessage,
    _response_bytes: WriteReservation,
    _root_bytes: WriteReservation,
    pub(in crate::adapter) latch: Arc<PromotionLatch>,
}
impl Drop for AcpInitialLaunchCompletion {
    fn drop(&mut self) {
        self.latch.fail();
    }
}
impl AcpInitialLaunchCompletion {
    pub(crate) fn cancel_promotion(&self) {
        self.latch.fail();
    }
    pub fn native_root(&self) -> &str {
        &self.root
    }
    pub fn process_ids(&self) -> Option<RuntimeProcessIds> {
        self.process_ids
    }
}
impl std::fmt::Debug for AcpInitialLaunchCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AcpInitialLaunchCompletion { .. }")
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Authenticate,
    Logout,
    Create,
}
struct Operation {
    key: String,
    instance: Arc<()>,
    kind: Kind,
    original: AcpMessage,
    scope: Weak<BootstrapScope>,
    _bytes: WriteReservation,
    _public_bytes: OwnedSemaphorePermit,
}
pub(in crate::adapter) struct Execution {
    phase: AcpBootstrapPhase,
    scope: Weak<BootstrapScope>,
    operation: Option<Operation>,
    controls: usize,
    creation_spent: bool,
    completion: Option<AcpInitialLaunchCompletion>,
    completed_instance: Option<Arc<()>>,
    process_ids: Option<RuntimeProcessIds>,
    latch: Option<Arc<PromotionLatch>>,
    adoption_bytes: Option<[WriteReservation; 4]>,
}
impl Default for Execution {
    fn default() -> Self {
        Self {
            phase: AcpBootstrapPhase::AwaitingAuthentication,
            scope: Weak::new(),
            operation: None,
            controls: 0,
            creation_spent: false,
            completion: None,
            completed_instance: None,
            process_ids: None,
            latch: None,
            adoption_bytes: None,
        }
    }
}
impl Execution {
    pub(super) fn primary_available(&self) -> bool {
        self.latch
            .as_ref()
            .is_none_or(|latch| *latch.state.lock().unwrap() == 2)
    }
    pub(in crate::adapter) fn retire(&mut self) {
        if let Some(latch) = &self.latch {
            latch.fail();
        }
        if let Some(scope) = self.scope.upgrade() {
            scope.fail(AcpPortError::StaleBinding);
        }
        self.phase = AcpBootstrapPhase::OutcomeUnknown;
        self.operation = None;
        self.completion = None;
        self.completed_instance = None;
        self.adoption_bytes = None;
    }
    pub(in crate::adapter) fn awaiting_authentication(&self) -> bool {
        self.phase == AcpBootstrapPhase::AwaitingAuthentication
    }
    pub(super) fn unemitted(&mut self, key: &str) {
        if self.operation.as_ref().is_some_and(|op| op.key == key) {
            self.operation.take();
            // A consumed attempt is never rearmed, even if definitively unwritten.
            self.phase = AcpBootstrapPhase::OutcomeUnknown;
        }
    }
}

struct BootstrapQueued {
    message: AcpMessage,
    _bytes: WriteReservation,
    _public_bytes: OwnedSemaphorePermit,
}
struct BootstrapScope {
    revoked: AtomicBool,
    initialized: AtomicBool,
    admission: Mutex<()>,
    failure: Mutex<Option<AcpPortError>>,
    wake: Notify,
    joined: Notify,
    admissions: AtomicUsize,
    tx: mpsc::Sender<BootstrapQueued>,
    bytes: Arc<Semaphore>,
    ingress: Arc<Semaphore>,
    latch: Mutex<Weak<PromotionLatch>>,
}
impl BootstrapScope {
    fn check(&self) -> AcpPortResult<()> {
        if self.revoked.load(Ordering::Acquire) {
            Err(AcpPortError::Closed)
        } else {
            Ok(())
        }
    }
    fn fail(&self, error: AcpPortError) {
        let _admission = self.admission.lock().unwrap();
        if !self.revoked.swap(true, Ordering::AcqRel) {
            *self.failure.lock().unwrap() = Some(error);
        }
        self.wake.notify_waiters();
        if let Some(latch) = self.latch.lock().unwrap().upgrade() {
            latch.fail();
        }
    }
    fn push(&self, bridge: &Bridge, message: AcpMessage) -> AcpPortResult<()> {
        self.check()?;
        if message.raw_json().len() > bridge.limits.public_frame_bytes {
            return Err(AcpPortError::StreamGap);
        }
        let public = self
            .bytes
            .clone()
            .try_acquire_many_owned(message.raw_json().len() as u32)
            .map_err(|_| AcpPortError::StreamGap)?;
        let bytes = bridge
            .reserve_write(message.raw_json(), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        self.tx
            .try_send(BootstrapQueued {
                message,
                _bytes: bytes,
                _public_bytes: public,
            })
            .map_err(|_| AcpPortError::StreamGap)
    }
}
struct BootstrapAdmission(Arc<BootstrapScope>);
impl BootstrapAdmission {
    fn new(scope: &Arc<BootstrapScope>) -> Self {
        scope.admissions.fetch_add(1, Ordering::AcqRel);
        Self(scope.clone())
    }
}
impl Drop for BootstrapAdmission {
    fn drop(&mut self) {
        self.0.admissions.fetch_sub(1, Ordering::AcqRel);
        self.0.joined.notify_waiters();
    }
}
pub(super) struct BootstrapWrite {
    scope: Weak<BootstrapScope>,
    admitted: Option<oneshot::Sender<AcpPortResult<()>>>,
    _join: BootstrapAdmission,
}
impl BootstrapWrite {
    pub(super) fn revoked(&self) -> bool {
        self.scope.upgrade().is_none_or(|scope| {
            let _commit = scope.admission.lock().unwrap();
            scope.check().is_err()
        })
    }
    pub(super) fn settle(&mut self, result: AcpPortResult<()>) {
        if let Some(tx) = self.admitted.take() {
            let _ = tx.send(result);
        }
    }
}

impl Bridge {
    fn validate_bootstrap<'a>(
        &self,
        state: &'a State,
        proof: &AcpAwaitingAuthentication,
    ) -> AcpPortResult<&'a Bootstrap> {
        if !state.connected
            || state.root.is_some()
            || self.native_state.lock().unwrap().owner != self.owner
        {
            return Err(AcpPortError::StaleBinding);
        }
        let bootstrap = state.bootstrap.as_ref().ok_or(AcpPortError::StaleBinding)?;
        if !bootstrap.awaiting.as_ref().is_some_and(|current| {
            Arc::ptr_eq(&current.0, &proof.0)
                && current.0.owner == self.owner
                && Arc::ptr_eq(&current.0.instance, &proof.0.instance)
        }) {
            return Err(AcpPortError::StaleBinding);
        }
        Ok(bootstrap)
    }
    pub(in crate::adapter) fn bootstrap_phase(
        &self,
        proof: &AcpAwaitingAuthentication,
    ) -> AcpPortResult<AcpBootstrapPhase> {
        let state = self.state.lock().unwrap();
        Ok(self.validate_bootstrap(&state, proof)?.execution.phase)
    }
    pub(in crate::adapter) fn take_initial_launch_completion(
        &self,
        proof: &AcpAwaitingAuthentication,
    ) -> AcpPortResult<Option<AcpInitialLaunchCompletion>> {
        let mut state = self.state.lock().unwrap();
        self.validate_bootstrap(&state, proof)?;
        Ok(state
            .bootstrap
            .as_mut()
            .unwrap()
            .execution
            .completion
            .take())
    }
    pub(in crate::adapter) fn validate_initial_launch_completion(
        &self,
        receipt: &AcpInitialLaunchCompletion,
    ) -> AcpPortResult<()> {
        let state = self.state.lock().unwrap();
        let bootstrap = self.validate_bootstrap(&state, &receipt.proof)?;
        if bootstrap.execution.phase != AcpBootstrapPhase::NativeSessionCreated
            || !bootstrap
                .execution
                .completed_instance
                .as_ref()
                .is_some_and(|instance| Arc::ptr_eq(instance, &receipt.instance))
        {
            return Err(AcpPortError::StaleBinding);
        }
        Ok(())
    }
    pub(in crate::adapter) fn attach_bootstrap(
        self: &Arc<Self>,
        target: &AcpSessionTarget,
        proof: &AcpAwaitingAuthentication,
        connection: ConnectionTo<Agent>,
        process_ids: Option<RuntimeProcessIds>,
    ) -> AcpPortResult<AcpAttachment> {
        if target.conversation_id.is_some() {
            return Err(AcpPortError::InvalidTarget);
        }
        let mut state = self.state.lock().unwrap();
        let bootstrap = self.validate_bootstrap(&state, proof)?;
        if bootstrap
            .execution
            .scope
            .upgrade()
            .is_some_and(|s| !s.revoked.load(Ordering::Acquire))
        {
            return Err(local_error("ACP bootstrap attachment is busy"));
        }
        let initialize = state.initialize.as_ref().ok_or(AcpPortError::Unsupported)?;
        if super::super::raw_transport::exact_integer(
            &initialize.value()["result"]["protocolVersion"],
        ) != Ok(1)
        {
            return Err(AcpPortError::Unsupported);
        }
        let logout =
            initialize.value()["result"]["agentCapabilities"]["auth"]["logout"].is_object();
        let mut methods = BTreeSet::from(["initialize".into(), RESUME.into()]);
        if has_agent_method(&initialize.value()["result"]) {
            methods.insert("authenticate".into());
        }
        if logout {
            methods.insert("logout".into());
        }
        let (tx, rx) = mpsc::channel(self.limits.receive_frames);
        let scope = Arc::new(BootstrapScope {
            revoked: AtomicBool::new(false),
            initialized: AtomicBool::new(false),
            admission: Mutex::new(()),
            failure: Mutex::new(None),
            wake: Notify::new(),
            joined: Notify::new(),
            admissions: AtomicUsize::new(0),
            tx,
            bytes: Arc::new(Semaphore::new(self.limits.receive_bytes)),
            ingress: Arc::new(Semaphore::new(self.limits.public_queued_bytes)),
            latch: Mutex::new(Weak::new()),
        });
        let execution = &mut state.bootstrap.as_mut().unwrap().execution;
        execution.scope = Arc::downgrade(&scope);
        execution.process_ids = process_ids;
        let profile = AcpCapabilityProfile {
            protocol_version: 1, backend: AcpSessionBackend::NativeAcp, send_methods: methods,
            live_buffer_capacity: NonZeroUsize::new(self.limits.receive_frames).unwrap(),
            limitations: vec!["Rootless original-launch control only; cached initialize, exact offered default/agent auth, object-advertised logout. No terminal workflow, ready primary, auth credential discovery, native capability upgrade or automatic creation. Explicit private resume helper reuses original captured launch intent once after actual authentication success; completion requires separate promotion. Eight combined lifetime auth/logout attempts, one active operation. Scope close does not cancel native operations or replay them. Native/shared admission bounds encoded text, not RSS.".into()],
        };
        let driver = Arc::new(BootstrapDriver {
            bridge: self.clone(),
            scope: scope.clone(),
            proof: proof.clone(),
            connection,
        });
        AcpAttachment::new(
            target.clone(),
            profile,
            driver,
            Box::new(BootstrapReceiver {
                scope,
                rx,
                held: None,
            }),
        )
    }

    /// Called under BridgeState before consuming the exact native request instance.
    pub(super) fn bootstrap_response(
        &self,
        state: &mut State,
        message: &AcpMessage,
        instance: &Arc<()>,
    ) {
        let Some(bootstrap) = state.bootstrap.as_mut() else {
            return;
        };
        let execution = &mut bootstrap.execution;
        if !execution.operation.as_ref().is_some_and(|op| {
            op.key == id_key(message.id().unwrap()) && Arc::ptr_eq(&op.instance, instance)
        }) {
            return;
        }
        let operation = execution.operation.take().unwrap();
        let scope = operation
            .scope
            .upgrade()
            .filter(|s| !s.revoked.load(Ordering::Acquire));
        // Unknown until actual native correlation/schema establishes a definitive
        // disposition. A later public queue failure does not erase that fact.
        execution.phase = AcpBootstrapPhase::OutcomeUnknown;
        let result = (|| {
            if self.native_state.lock().unwrap().owner != self.owner {
                return Err(AcpPortError::StaleBinding);
            }
            let raw = original_id(message.raw_json(), operation.original.raw_json())
                .map_err(|_| AcpPortError::InvalidMessageKind)?;
            let public =
                AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::InvalidMessageKind)?;
            if operation.kind != Kind::Create {
                public
                    .validate_response_to(&operation.original)
                    .map_err(AcpPortError::InvalidResponse)?;
                // Stable named auth/logout require an actual object result, never null/coercion.
                if message.value().get("error").is_some() {
                    execution.phase = AcpBootstrapPhase::AwaitingAuthentication;
                } else if message.value()["result"].is_object() {
                    execution.phase = if operation.kind == Kind::Authenticate {
                        AcpBootstrapPhase::AuthenticatedNoSession
                    } else {
                        AcpBootstrapPhase::AwaitingAuthentication
                    };
                } else {
                    return Err(AcpPortError::InvalidMessageKind);
                }
                if let Some(scope) = &scope {
                    scope.push(self, public)?;
                }
            } else if message.value().get("error").is_some() {
                execution.phase = AcpBootstrapPhase::InitialCreationFailed;
                if let Some(scope) = &scope {
                    scope.push(self, public)?;
                }
            } else {
                // Validate against the ACTUAL original native method, not the private helper.
                let proof = bootstrap
                    .awaiting
                    .as_ref()
                    .ok_or(AcpPortError::StaleBinding)?;
                let expected = edit(proof.0.request.raw_json(), message.id(), None)
                    .map_err(|_| AcpPortError::InvalidMessageKind)?;
                let expected = AcpMessage::parse(1, &expected)
                    .map_err(|_| AcpPortError::InvalidMessageKind)?;
                message
                    .validate_response_to(&expected)
                    .map_err(AcpPortError::InvalidResponse)?;
                let root = message.value()["result"]["sessionId"]
                    .as_str()
                    .filter(|root| {
                        !root.trim().is_empty()
                            && root.len() <= MAX_NATIVE_CONTEXT_ID_BYTES
                            && !root.chars().any(char::is_control)
                    })
                    .ok_or(AcpPortError::InvalidTarget)?;
                let response_bytes = self
                    .reserve_write(message.raw_json(), false)
                    .map_err(|_| AcpPortError::StreamGap)?;
                let root_bytes = self
                    .reserve_write(root, false)
                    .map_err(|_| AcpPortError::StreamGap)?;
                let latch = PromotionLatch::new(*self.promotion_timeout.lock().unwrap());
                if let Some(scope) = &scope {
                    *scope.latch.lock().unwrap() = Arc::downgrade(&latch);
                } else {
                    latch.fail();
                }
                execution.latch = Some(latch.clone());
                *proof.0.promotion.lock().unwrap() = Arc::downgrade(&latch);
                execution.completion = Some(AcpInitialLaunchCompletion {
                    root: root.into(),
                    process_ids: execution.process_ids,
                    proof: proof.clone(),
                    instance: operation.instance.clone(),
                    _response: message.clone(),
                    _response_bytes: response_bytes,
                    _root_bytes: root_bytes,
                    latch,
                });
                execution.completed_instance = Some(operation.instance.clone());
                execution.phase = AcpBootstrapPhase::NativeSessionCreated;
                let raw = original_id(r#"{"jsonrpc":"2.0","id":null,"result":{"nativeSessionCreated":true,"promotionRequired":true}}"#, operation.original.raw_json())
                    .map_err(|_| AcpPortError::InvalidMessageKind)?;
                let ack =
                    AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::InvalidMessageKind)?;
                if let Some(scope) = &scope {
                    scope.push(self, ack)?;
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            if let Some(scope) = scope {
                scope.fail(error);
            }
        }
    }

    pub(super) async fn await_bootstrap_promotion(&self) {
        let latch = self
            .state
            .lock()
            .unwrap()
            .bootstrap
            .as_ref()
            .and_then(|b| b.execution.latch.clone());
        if let Some(latch) = latch {
            latch.wait(self).await;
            if *latch.state.lock().unwrap() == 3 {
                // Retract private staged adoption before the sole reader can process
                // any following update. No queue, new task or observer upgrade.
                let mut state = self.state.lock().unwrap();
                let matched = state.bootstrap.as_ref().is_some_and(|b| {
                    b.execution.completed_instance.is_some()
                        && b.execution
                            .latch
                            .as_ref()
                            .is_some_and(|current| Arc::ptr_eq(current, &latch))
                });
                if matched {
                    state.root = None;
                    state.bootstrap.as_mut().unwrap().execution.adoption_bytes = None;
                    let mut catalog = self.native_state.lock().unwrap();
                    if catalog.owner == self.owner {
                        catalog.session = None;
                    }
                }
            }
        }
    }

    pub(in crate::adapter) fn adopt_completion(
        &self,
        receipt: &AcpInitialLaunchCompletion,
    ) -> AcpPortResult<()> {
        self.validate_initial_launch_completion(receipt)?;
        // Distinct copies: native catalog result, Bridge root, LiveConn root,
        // and collector root. The last two are charged before final publication,
        // even when reporting is disabled. Receipt copies retain separate leases.
        // These are encoded-text charges, not RSS/decoded-object memory limits.
        let snapshot = self
            .reserve_write(receipt._response.raw_json(), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        let root = self
            .reserve_write(receipt.native_root(), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        let live_root = self
            .reserve_write(receipt.native_root(), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        let collector_root = self
            .reserve_write(receipt.native_root(), false)
            .map_err(|_| AcpPortError::StreamGap)?;
        receipt.latch.adopt()?;
        let mut state = self.state.lock().unwrap();
        self.validate_bootstrap(&state, &receipt.proof)?;
        if !receipt.latch.valid() {
            return Err(AcpPortError::StaleBinding);
        }
        // Reserve and validate only. No normal root/catalog/control admission may
        // become visible until the exact promotion lease commits.
        state.bootstrap.as_mut().unwrap().execution.adoption_bytes =
            Some([snapshot, root, live_root, collector_root]);
        Ok(())
    }
    pub(in crate::adapter) fn validate_adoption(
        &self,
        receipt: &AcpInitialLaunchCompletion,
    ) -> AcpPortResult<()> {
        let state = self.state.lock().unwrap();
        if !state.connected
            || state.root.is_some()
            || self.native_state.lock().unwrap().owner != self.owner
            || !receipt.latch.valid()
            || !state
                .bootstrap
                .as_ref()
                .filter(|b| b.execution.adoption_bytes.is_some())
                .and_then(|b| b.execution.completed_instance.as_ref())
                .is_some_and(|i| Arc::ptr_eq(i, &receipt.instance))
        {
            return Err(AcpPortError::StaleBinding);
        }
        Ok(())
    }
    pub(in crate::adapter) fn commit_adoption(
        &self,
        receipt: &AcpInitialLaunchCompletion,
        apply: impl FnOnce(),
    ) -> AcpPortResult<()> {
        let mut state = self.state.lock().unwrap();
        let bootstrap = self.validate_bootstrap(&state, &receipt.proof)?;
        if bootstrap.execution.adoption_bytes.is_none()
            || !bootstrap
                .execution
                .completed_instance
                .as_ref()
                .is_some_and(|instance| Arc::ptr_eq(instance, &receipt.instance))
        {
            return Err(AcpPortError::StaleBinding);
        }
        // Bridge exclusion makes root publication atomic to primary attachment.
        // The held lease settles catalog publication and Agent Ready together;
        // normal typed controls have no session catalog before this boundary.
        receipt
            .latch
            .finish(|| {
                state.root = Some(receipt.root.clone());
                drop(state);
                apply();
                let mut catalog = self.native_state.lock().unwrap();
                catalog.session = Some(receipt._response.value()["result"].clone());
                catalog.revision += 1;
                // Retain snapshot exclusion until finish has committed the lease.
                // No observer/Agent callback runs while this catalog lock is held.
                catalog
            })
            .map(drop)
    }
    pub(in crate::adapter) fn abort_adoption(&self, receipt: &AcpInitialLaunchCompletion) {
        receipt.latch.fail();
        let mut state = self.state.lock().unwrap();
        if state
            .bootstrap
            .as_ref()
            .and_then(|b| b.execution.completed_instance.as_ref())
            .is_some_and(|i| Arc::ptr_eq(i, &receipt.instance))
        {
            state.root = None;
            state.bootstrap.as_mut().unwrap().execution.adoption_bytes = None;
            let mut catalog = self.native_state.lock().unwrap();
            if catalog.owner == self.owner {
                catalog.session = None;
            }
        }
    }

    pub(in crate::adapter) fn completion_payload<'a>(
        &self,
        receipt: &'a AcpInitialLaunchCompletion,
    ) -> &'a Value {
        &receipt._response.value()["result"]
    }
}

struct BootstrapDriver {
    bridge: Arc<Bridge>,
    scope: Arc<BootstrapScope>,
    proof: AcpAwaitingAuthentication,
    connection: ConnectionTo<Agent>,
}
#[async_trait]
impl AcpMessageSender for BootstrapDriver {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.scope.check()?;
        if message.kind() != AcpMessageKind::Request {
            return Err(AcpPortError::InvalidMessageKind);
        }
        if message.raw_json().len() > self.bridge.limits.public_frame_bytes {
            return Err(AcpPortError::StreamGap);
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.bridge.state.lock().unwrap();
            let _admission = self.scope.admission.lock().unwrap();
            self.scope.check()?;
            let bootstrap = self.bridge.validate_bootstrap(&state, &self.proof)?;
            if !Weak::ptr_eq(&bootstrap.execution.scope, &Arc::downgrade(&self.scope)) {
                return Err(AcpPortError::StaleBinding);
            }
            let method = message.method().unwrap();
            if method == "initialize" {
                if super::super::raw_transport::exact_integer(
                    &message.value()["params"]["protocolVersion"],
                ) != Ok(1)
                {
                    return Err(AcpPortError::Unsupported);
                }
                let raw = cached_initialize(
                    state
                        .initialize
                        .as_ref()
                        .ok_or(AcpPortError::Unsupported)?
                        .raw_json(),
                    message.raw_json(),
                    CachedInitializeProfile::Bootstrap,
                )
                .map_err(|_| AcpPortError::InvalidMessageKind)?;
                let public =
                    AcpMessage::parse(1, &raw).map_err(|_| AcpPortError::InvalidMessageKind)?;
                self.scope.push(&self.bridge, public)?;
                self.scope.initialized.store(true, Ordering::Release);
                return Ok(());
            }
            if !self.scope.initialized.load(Ordering::Acquire) {
                return Err(AcpPortError::Unsupported);
            }
            let execution = &bootstrap.execution;
            if execution.operation.is_some()
                || execution.creation_spent
                || execution.phase == AcpBootstrapPhase::OutcomeUnknown
            {
                return Err(local_error("native bootstrap operation unavailable"));
            }
            let kind = match method {
                "authenticate" => {
                    let id = message.value()["params"]["methodId"]
                        .as_str()
                        .ok_or(AcpPortError::InvalidMessageKind)?;
                    let methods = state.initialize.as_ref().unwrap().value()["result"]
                        ["authMethods"]
                        .as_array()
                        .ok_or(AcpPortError::Unsupported)?;
                    if !selected_method(methods, id) {
                        return Err(AcpPortError::Unsupported);
                    }
                    Kind::Authenticate
                }
                "logout" => {
                    if !state.initialize.as_ref().unwrap().value()["result"]["agentCapabilities"]
                        ["auth"]["logout"]
                        .is_object()
                    {
                        return Err(AcpPortError::Unsupported);
                    }
                    Kind::Logout
                }
                RESUME => {
                    if !message.value()["params"]
                        .as_object()
                        .is_some_and(|v| v.is_empty())
                        || execution.phase != AcpBootstrapPhase::AuthenticatedNoSession
                    {
                        return Err(AcpPortError::Unsupported);
                    }
                    Kind::Create
                }
                _ => return Err(AcpPortError::UnsupportedMethod),
            };
            if kind != Kind::Create && execution.controls >= MAX_CONTROL_ATTEMPTS {
                return Err(AcpPortError::StreamGap);
            }
            let public_bytes = self
                .scope
                .ingress
                .clone()
                .try_acquire_many_owned(message.raw_json().len() as u32)
                .map_err(|_| AcpPortError::StreamGap)?;
            let retained = self
                .bridge
                .reserve_write(message.raw_json(), false)
                .map_err(|_| AcpPortError::StreamGap)?;
            let template = if kind == Kind::Create {
                &self.proof.0.request
            } else {
                &message
            };
            let preview = edit(
                template.raw_json(),
                Some(&Value::String(
                    "00000000-0000-0000-0000-000000000000".into(),
                )),
                None,
            )
            .map_err(|_| AcpPortError::InvalidMessageKind)?;
            let reservation = self
                .bridge
                .reserve_write(&preview, false)
                .map_err(|_| AcpPortError::StreamGap)?;
            let slot = self
                .bridge
                .inbound_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| AcpPortError::StreamGap)?;
            let normal = self
                .bridge
                .normal_requests
                .clone()
                .try_acquire_owned()
                .map_err(|_| AcpPortError::StreamGap)?;
            let untyped = UntypedMessage {
                method: template.method().unwrap().into(),
                params: template.value()["params"].clone(),
            };
            let sent = tracing::subscriber::with_default(
                tracing::subscriber::NoSubscriber::default(),
                || self.connection.send_request(untyped),
            );
            let id = sent.id();
            let raw =
                edit(&preview, Some(&id), None).map_err(|_| AcpPortError::InvalidMessageKind)?;
            let instance = Arc::new(());
            let key = id_key(&id);
            let execution = &mut state.bootstrap.as_mut().unwrap().execution;
            if kind == Kind::Create {
                execution.creation_spent = true;
                execution.phase = AcpBootstrapPhase::CreatingInitialSession;
            } else {
                execution.controls += 1;
                execution.phase = if kind == Kind::Authenticate {
                    AcpBootstrapPhase::Authenticating
                } else {
                    AcpBootstrapPhase::LoggingOut
                };
            }
            execution.operation = Some(Operation {
                key: key.clone(),
                instance: instance.clone(),
                kind,
                original: message,
                scope: Arc::downgrade(&self.scope),
                _bytes: retained,
                _public_bytes: public_bytes,
            });
            state.native_requests.insert(
                key.clone(),
                NativeRequest {
                    method: template_method(kind).into(),
                    instance,
                    _slot: slot,
                    _normal_slot: Some(normal),
                },
            );
            state.legacy_writes.insert(
                format!("request:{key}"),
                LegacyWrite {
                    raw,
                    _reservation: reservation,
                    admitted: None,
                    outcome: None,
                    primary: None,
                    bootstrap: Some(BootstrapWrite {
                        scope: Arc::downgrade(&self.scope),
                        admitted: Some(tx),
                        _join: BootstrapAdmission::new(&self.scope),
                    }),
                },
            );
            sent.detach();
        }
        rx.await.map_err(|_| AcpPortError::StaleBinding)?
    }
    fn revoke(&self) {
        self.scope.fail(AcpPortError::Closed);
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.revoke();
        loop {
            let joined = self.scope.joined.notified();
            tokio::pin!(joined);
            joined.as_mut().enable();
            if self.scope.admissions.load(Ordering::Acquire) == 0 {
                return Ok(());
            }
            joined.await;
        }
    }
}
fn template_method(kind: Kind) -> &'static str {
    match kind {
        Kind::Authenticate => "authenticate",
        Kind::Logout => "logout",
        Kind::Create => "session/new",
    }
}
struct BootstrapReceiver {
    scope: Arc<BootstrapScope>,
    rx: mpsc::Receiver<BootstrapQueued>,
    held: Option<BootstrapQueued>,
}
#[async_trait]
impl AcpMessageReceiver for BootstrapReceiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        self.held.take();
        let notified = self.scope.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        self.scope.check()?;
        let queued = tokio::select! { biased; _ = &mut notified => return Err(self.scope.failure.lock().unwrap().clone().unwrap_or(AcpPortError::Closed)), value = self.rx.recv() => value };
        self.held = queued;
        Ok(self
            .held
            .as_ref()
            .map(|v| AcpDriverMessage::Message(v.message.clone())))
    }
}

#[path = "../../tests/unit/adapter_bootstrap_execution.rs"]
mod tests;
