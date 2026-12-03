//! Opt-in scoped native terminal and ordered update evidence.
//!
//! Arming reserves a prospective start, not a turn on the thread. Only an actual
//! correlated native reply binds the turn; earlier terminals are bounded UNOWNED
//! candidates. The raw-turn bridge reserves IDs from the same JsonRpc allocator
//! and owner-fences emission. This does not fix legacy queues or provide recovery.

pub use super::raw_budget::RawEvidence;
use super::raw_budget::{ChargedString, OperationLease, RawBudget};
use nexus_contracts::acp::AcpMessage;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{oneshot, Notify};

/// One binding registration occurrence, not merely a reusable backend/thread.
/// The future adapter must retire this identity when its binding is revoked.
#[derive(Clone, Default)]
pub struct CapturedOwner(Arc<Mutex<OwnerState>>);
#[derive(Default)]
struct OwnerState {
    high_water: Option<u64>,
    unavailable: Option<Unavailable>,
    observer: Option<Weak<Inner>>,
}
impl CapturedOwner {
    pub fn new() -> Self {
        Self::default()
    }
    fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Per-observer simultaneous retention limits. Defaults: 8 outstanding leases,
/// 64 retained frames, 32 MiB retained payload/identity text, 16 MiB per frame.
/// Fixed structures are additionally bounded by those counts. Parsing uses one
/// bounded transient frame under the collector lock; the pre-existing native
/// WebSocket size/legacy queues are separate and are not qualified by this cap.
pub struct TerminalLimits {
    pub max_arms: usize,
    pub max_frames: usize,
    pub max_bytes: usize,
    pub max_frame_bytes: usize,
}
impl Default for TerminalLimits {
    fn default() -> Self {
        Self {
            max_arms: 8,
            max_frames: 64,
            max_bytes: 32 << 20,
            max_frame_bytes: 16 << 20,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    Capacity,
    InvalidStart,
    Retired,
    Closed,
    Malformed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalStatus {
    Completed,
    Interrupted,
    Failed,
}

pub enum NativeOutcome {
    Terminal {
        status: TerminalStatus,
        terminal: RawEvidence,
        start: RawEvidence,
        request: RawEvidence,
    },
    StartRejected {
        response: RawEvidence,
        request: RawEvidence,
    },
}
struct Budget {
    pool: RawBudget,
}
impl Budget {
    fn text(&self, text: &str) -> Result<ChargedString, Unavailable> {
        self.pool.text(text).map_err(|_| Unavailable::Capacity)
    }
    fn frame(&self, raw: &str, operation: &OperationLease) -> Result<RawEvidence, Unavailable> {
        self.pool
            .frame(raw, Some(operation))
            .map_err(|_| Unavailable::Capacity)
    }
}
struct Candidate {
    turn: ChargedString,
    status: Option<TerminalStatus>,
    frame: RawEvidence,
}
/// Evidence is moved, never cloned. Frame/byte permits bound this synchronous
/// reader-local queue together with the unowned candidates and raw request lane.
#[derive(Default)]
pub(super) struct UpdateQueue {
    state: Mutex<(VecDeque<RawEvidence>, bool)>,
    changed: Notify,
}
impl UpdateQueue {
    fn push(&self, evidence: RawEvidence) {
        self.state.lock().unwrap().0.push_back(evidence);
        self.changed.notify_one();
    }
    fn finish(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_one();
    }
    pub async fn next(&self) -> Option<RawEvidence> {
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().unwrap();
                if let Some(frame) = state.0.pop_front() {
                    return Some(frame);
                }
                if state.1 {
                    return None;
                }
            }
            changed.await;
        }
    }
}
struct BoundTurn {
    turn: Arc<ChargedString>,
    start: RawEvidence,
}
struct Registration {
    key: Arc<()>,
    owner: CapturedOwner,
    id: u64,
    thread: ChargedString,
    request: Option<RawEvidence>,
    bound: Option<BoundTurn>,
    candidates: Vec<Candidate>,
    capture_updates: bool,
    updates: Arc<UpdateQueue>,
    sender: oneshot::Sender<Result<NativeOutcome, Unavailable>>,
    operation: OperationLease,
}
struct Inner {
    budget: Budget,
    arms: Mutex<Vec<Registration>>,
}
pub struct TerminalObserver {
    inner: Arc<Inner>,
}

impl TerminalObserver {
    pub fn new(limits: TerminalLimits) -> Result<Self, Unavailable> {
        let pool = RawBudget::new(
            limits.max_arms,
            limits.max_frames,
            limits.max_bytes,
            limits.max_frame_bytes,
        )
        .map_err(|_| Unavailable::Capacity)?;
        Ok(Self::with_budget(pool))
    }
    pub(super) fn with_budget(pool: RawBudget) -> Self {
        Self {
            inner: Arc::new(Inner {
                budget: Budget { pool },
                arms: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Native IDs must be increasing decimal u64 tokens from the same client's
    /// allocator. No manual turn binding or string IDs. A valid attempted arm
    /// spends its high-water mark even if capacity refuses it. Only one unbound
    /// start is allowed per owner/thread. Resources are simultaneous, reusable.
    pub fn arm_start(
        &self,
        owner: &CapturedOwner,
        thread: &str,
        raw: &str,
    ) -> Result<ArmedStart, Unavailable> {
        self.arm_with_operation(owner, thread, raw, None)
    }
    pub(super) fn arm_with_operation(
        &self,
        owner: &CapturedOwner,
        thread: &str,
        raw: &str,
        operation: Option<&OperationLease>,
    ) -> Result<ArmedStart, Unavailable> {
        self.arm_with_mode(owner, thread, raw, operation, false)
    }
    /// Only the raw driver has an update consumer. Preserve the public terminal
    /// collector's historical retention behavior unless this mode is requested.
    pub(super) fn arm_with_updates(
        &self,
        owner: &CapturedOwner,
        thread: &str,
        raw: &str,
        operation: &OperationLease,
    ) -> Result<ArmedStart, Unavailable> {
        self.arm_with_mode(owner, thread, raw, Some(operation), true)
    }
    fn arm_with_mode(
        &self,
        owner: &CapturedOwner,
        thread: &str,
        raw: &str,
        operation: Option<&OperationLease>,
        capture_updates: bool,
    ) -> Result<ArmedStart, Unavailable> {
        let mut arms = self.inner.arms.lock().unwrap();
        let mut authority = owner.0.lock().unwrap();
        if let Some(reason) = authority.unavailable {
            return Err(reason);
        }
        let observer = Arc::downgrade(&self.inner);
        if authority
            .observer
            .as_ref()
            .is_some_and(|bound| !bound.ptr_eq(&observer))
        {
            return Err(Unavailable::InvalidStart);
        }
        if raw.len() > self.inner.budget.pool.max_frame() {
            return Err(Unavailable::Capacity);
        }
        let message = decode(raw).map_err(|_| Unavailable::InvalidStart)?;
        let object = message.value()["params"]
            .as_object()
            .ok_or(Unavailable::InvalidStart)?;
        let id = native_id(object.get("id")).ok_or(Unavailable::InvalidStart)?;
        if thread.is_empty()
            || object.get("method").and_then(Value::as_str) != Some("turn/start")
            || object
                .get("params")
                .and_then(|p| p.get("threadId"))
                .and_then(Value::as_str)
                != Some(thread)
            || object.contains_key("result")
            || object.contains_key("error")
            || authority.high_water.is_some_and(|previous| id <= previous)
        {
            return Err(Unavailable::InvalidStart);
        }
        authority.high_water = Some(id);
        authority.observer = Some(observer);
        if arms
            .iter()
            .any(|arm| arm.owner.same(owner) && arm.thread.value == thread && arm.bound.is_none())
        {
            return Err(Unavailable::Capacity);
        }
        let slot = match operation {
            Some(op) if self.inner.budget.pool.owns(op) => op.clone(),
            Some(_) => return Err(Unavailable::InvalidStart),
            None => self
                .inner
                .budget
                .pool
                .operation()
                .map_err(|_| Unavailable::Capacity)?,
        };
        let thread = self.inner.budget.text(thread)?;
        let request = self
            .inner
            .budget
            .pool
            .frame(raw, Some(&slot))
            .map_err(|_| Unavailable::Capacity)?;
        let key = Arc::new(());
        let (sender, receiver) = oneshot::channel();
        let updates = Arc::new(UpdateQueue::default());
        arms.push(Registration {
            key: key.clone(),
            owner: owner.clone(),
            id,
            thread,
            request: Some(request),
            bound: None,
            candidates: Vec::new(),
            capture_updates,
            updates: updates.clone(),
            sender,
            operation: slot.clone(),
        });
        Ok(ArmedStart {
            inner: Arc::downgrade(&self.inner),
            key,
            owner: owner.clone(),
            receiver: Some(receiver),
            _slot: slot,
            updates,
        })
    }

    /// Actual inbound text, before generic Value decoding. No matching arm means
    /// no parsing, retained copies, history or allocation. Overflow only fails
    /// evidence; it never cancels a turn/disconnects native or changes callbacks.
    pub fn observe_raw(&self, owner: &CapturedOwner, raw: &str) {
        let mut arms = self.inner.arms.lock().unwrap();
        if !arms.iter().any(|arm| arm.owner.same(owner)) {
            return;
        }
        let parsed = if raw.len() > self.inner.budget.pool.max_frame() {
            Err(Unavailable::Capacity)
        } else {
            decode(raw)
        };
        let parsed = match parsed {
            Ok(parsed) => parsed,
            Err(reason) => {
                fail_owner(&mut arms, owner, reason);
                return;
            }
        };
        let object = match parsed.value()["params"].as_object() {
            Some(object) => object,
            None => {
                fail_owner(&mut arms, owner, Unavailable::Malformed);
                return;
            }
        };
        // Work backwards: retaining one registration must not skip a swapped-in
        // arm or inspect the same arm twice when several starts are active.
        for index in (0..arms.len()).rev() {
            if !arms[index].owner.same(owner) {
                continue;
            }
            let mut arm = arms.swap_remove(index);
            match observe(&self.inner.budget, &mut arm, object, raw) {
                Ok(Some(outcome)) => {
                    arm.updates.finish();
                    let _ = arm.sender.send(Ok(outcome));
                }
                Err(reason) => {
                    arm.updates.finish();
                    let _ = arm.sender.send(Err(reason));
                }
                Ok(None) => arms.push(arm),
            }
        }
    }
    pub fn retire_owner(&self, owner: &CapturedOwner) {
        self.end_owner(owner, Unavailable::Retired);
    }
    pub fn disconnect(&self, owner: &CapturedOwner) {
        self.end_owner(owner, Unavailable::Closed);
    }
    fn end_owner(&self, owner: &CapturedOwner, reason: Unavailable) {
        let mut arms = self.inner.arms.lock().unwrap();
        let mut state = owner.0.lock().unwrap();
        if state
            .observer
            .as_ref()
            .is_some_and(|bound| !bound.ptr_eq(&Arc::downgrade(&self.inner)))
        {
            return;
        }
        let reason = *state.unavailable.get_or_insert(reason);
        fail_owner(&mut arms, owner, reason);
    }
}

fn fail_owner(arms: &mut Vec<Registration>, owner: &CapturedOwner, reason: Unavailable) {
    let mut index = 0;
    while index < arms.len() {
        if arms[index].owner.same(owner) {
            let arm = arms.swap_remove(index);
            arm.updates.finish();
            let _ = arm.sender.send(Err(reason));
        } else {
            index += 1;
        }
    }
}

// A1 provides duplicate-key/private-token-safe decoding. Native messages need
// not include jsonrpc; put the original object in an unknown ACP method's params
// for inspection only. Retained evidence always uses the original native text.
pub(super) fn decode(raw: &str) -> Result<AcpMessage, Unavailable> {
    let message = AcpMessage::parse(
        1,
        &format!(r#"{{"jsonrpc":"2.0","method":"_native_observation","params":{raw}}}"#),
    )
    .map_err(|_| Unavailable::Malformed)?;
    let native = message.value()["params"]
        .as_object()
        .ok_or(Unavailable::Malformed)?;
    // The safe wrapper decoder does not validate the enclosed native envelope.
    // Preserve unknown extension fields, but never treat contradictory reserved
    // request/notification/response fields as native completion evidence.
    let method = native.contains_key("method");
    let result = native.contains_key("result");
    let error = native.contains_key("error");
    if native
        .get("jsonrpc")
        .is_some_and(|version| version.as_str() != Some("2.0"))
        || (method && (native["method"].as_str().is_none() || result || error))
        || (!method
            && (result || error)
            && (result == error || !native.contains_key("id") || native.contains_key("params")))
    {
        return Err(Unavailable::Malformed);
    }
    Ok(message)
}
fn native_id(value: Option<&Value>) -> Option<u64> {
    let token = value?.as_number()?.to_string();
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    token.parse().ok()
}
fn observe(
    budget: &Budget,
    arm: &mut Registration,
    object: &serde_json::Map<String, Value>,
    raw: &str,
) -> Result<Option<NativeOutcome>, Unavailable> {
    if !object.contains_key("method") && native_id(object.get("id")) == Some(arm.id) {
        if arm.bound.is_some()
            || object.contains_key("params")
            || object.contains_key("result") == object.contains_key("error")
        {
            return Err(Unavailable::Malformed);
        }
        let response = budget.frame(raw, &arm.operation)?;
        if object.contains_key("error") {
            let error = &object["error"];
            if error.get("code").and_then(Value::as_i64).is_none()
                || error.get("message").and_then(Value::as_str).is_none()
            {
                return Err(Unavailable::Malformed);
            }
            return Ok(Some(NativeOutcome::StartRejected {
                response,
                request: arm.request.take().unwrap(),
            }));
        }
        let turn = object["result"]
            .get("turn")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or(Unavailable::Malformed)?;
        for candidate in arm.candidates.drain(..) {
            if candidate.turn.value != turn {
                continue;
            }
            if let Some(status) = candidate.status {
                return Ok(Some(NativeOutcome::Terminal {
                    status,
                    terminal: candidate.frame,
                    start: response,
                    request: arm.request.take().unwrap(),
                }));
            }
            arm.updates.push(candidate.frame);
        }
        arm.bound = Some(BoundTurn {
            turn: Arc::new(budget.text(turn)?),
            start: response,
        });
    } else if matches!(
        object.get("method").and_then(Value::as_str),
        Some("turn/completed" | "error")
    ) && !object.contains_key("id")
    {
        let params = &object["params"];
        if params.get("threadId").and_then(Value::as_str) != Some(&arm.thread.value) {
            return Ok(None);
        }
        let final_error = object["method"].as_str() == Some("error");
        let turn = if final_error {
            params.get("turnId")
        } else {
            params.get("turn").and_then(|t| t.get("id"))
        }
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or(Unavailable::Malformed)?;
        if arm
            .bound
            .as_ref()
            .is_some_and(|bound| bound.turn.value != turn)
        {
            return Ok(None);
        }
        let status = if final_error {
            if params["willRetry"].as_bool() == Some(true) {
                return Ok(None);
            }
            if params["willRetry"].as_bool() != Some(false)
                || params["error"]["message"].as_str().is_none()
            {
                return Err(Unavailable::Malformed);
            }
            TerminalStatus::Failed
        } else {
            match params["turn"].get("status").and_then(Value::as_str) {
                Some("completed") => TerminalStatus::Completed,
                Some("interrupted") => TerminalStatus::Interrupted,
                Some("failed") => TerminalStatus::Failed,
                _ => return Err(Unavailable::Malformed),
            }
        };
        let frame = budget.frame(raw, &arm.operation)?;
        if let Some(bound) = arm.bound.take() {
            return Ok(Some(NativeOutcome::Terminal {
                status,
                terminal: frame,
                start: bound.start,
                request: arm.request.take().unwrap(),
            }));
        }
        if arm
            .candidates
            .iter()
            .any(|candidate| candidate.turn.value == turn && candidate.status.is_some())
        {
            return Err(Unavailable::Malformed);
        }
        arm.candidates.push(Candidate {
            turn: budget.text(turn)?,
            status: Some(status),
            frame,
        });
    } else if arm.capture_updates
        && matches!(
            object.get("method").and_then(Value::as_str),
            Some("item/agentMessage/delta" | "item/started" | "item/completed")
        )
        && !object.contains_key("id")
    {
        let params = &object["params"];
        if params.get("threadId").and_then(Value::as_str) != Some(&arm.thread.value) {
            return Ok(None);
        }
        // Never infer turn identity from the active thread or a human item.
        // This subset requires explicit native thread+turn identity.
        let Some(turn) = params
            .get("turnId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        else {
            return Err(Unavailable::Malformed);
        };
        if arm
            .bound
            .as_ref()
            .is_some_and(|bound| bound.turn.value != turn)
        {
            return Ok(None);
        }
        let frame = budget.frame(raw, &arm.operation)?;
        if arm.bound.is_some() {
            arm.updates.push(frame);
        } else {
            arm.candidates.push(Candidate {
                turn: budget.text(turn)?,
                status: None,
                frame,
            });
        }
    }
    Ok(None)
}

pub struct ArmedStart {
    inner: Weak<Inner>,
    key: Arc<()>,
    owner: CapturedOwner,
    receiver: Option<oneshot::Receiver<Result<NativeOutcome, Unavailable>>>,
    _slot: OperationLease,
    updates: Arc<UpdateQueue>,
}
impl ArmedStart {
    pub(super) fn updates(&self) -> Arc<UpdateQueue> {
        self.updates.clone()
    }
    pub(super) fn bound_turn(&self) -> Option<Arc<ChargedString>> {
        let inner = self.inner.upgrade()?;
        let arms = inner.arms.lock().unwrap();
        arms.iter()
            .find(|arm| Arc::ptr_eq(&arm.key, &self.key))?
            .bound
            .as_ref()
            .map(|bound| bound.turn.clone())
    }
    pub(super) fn try_outcome(&mut self) -> Option<Result<NativeOutcome, Unavailable>> {
        match self.receiver.as_mut()?.try_recv() {
            Ok(outcome) => Some(outcome),
            Err(oneshot::error::TryRecvError::Closed) => Some(Err(Unavailable::Closed)),
            Err(oneshot::error::TryRecvError::Empty) => None,
        }
    }
    pub async fn wait(mut self) -> Result<NativeOutcome, Unavailable> {
        let result = self
            .receiver
            .take()
            .unwrap()
            .await
            .map_err(|_| Unavailable::Closed)?;
        let _inner = self.inner.upgrade().ok_or(Unavailable::Closed)?;
        // No OwnerState guard may reach Drop's collector lock (all mutation
        // paths use collector -> owner order).
        let unavailable = self.owner.0.lock().unwrap().unavailable;
        if let Some(reason) = unavailable {
            return Err(reason);
        }
        result
    }
}
impl Drop for ArmedStart {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            let mut arms = inner.arms.lock().unwrap();
            if let Some(index) = arms.iter().position(|arm| Arc::ptr_eq(&arm.key, &self.key)) {
                arms.swap_remove(index);
            }
        }
    }
}
