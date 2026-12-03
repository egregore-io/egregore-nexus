//! Same-client raw start, ordered update and actual terminal composition.
//! Native ownership/correlation stays with this client even when its scoped ACP
//! consumer closes. Policy grants and public mapping live in `acp_session`;
//! callbacks, native interruption, recovery and replay do not belong here.
use super::client::CodexAppServerClient;
use super::jsonrpc::{CodexRpcError, RawObserver};
use super::raw_budget::{ChargedString, OperationLease};
use super::raw_requests::{
    NativeReply, RawRequestClass, RawRequestError, RawRequestLane, RawRequestLease,
};
use super::raw_terminal::{
    decode, ArmedStart, CapturedOwner, NativeOutcome, TerminalObserver, Unavailable, UpdateQueue,
};
use super::turn_completion::CodexTurnTracker;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

pub(super) struct RawTurnState {
    owner: CodexTurnTracker,
    thread: ChargedString,
    native_owner: CapturedOwner,
    observer: TerminalObserver,
    records: Mutex<Vec<Record>>,
    start_unsettled: AtomicBool,
}
struct Record {
    armed: Option<ArmedStart>,
    sender: Option<oneshot::Sender<Result<NativeOutcome, RawRequestError>>>,
    // Retained even if the waiting caller is gone or evidence became unknown.
    // Actual native terminal/start error or EOF, not cancellation, retires it.
    _operation: OperationLease,
    start_published: bool,
}
impl RawTurnState {
    pub(super) fn start_unsettled(&self) -> bool {
        self.start_unsettled.load(Ordering::Acquire)
    }
    fn observe(&self, raw: &str) {
        self.observer.observe_raw(&self.native_owner, raw);
        let proofs: Vec<_> = self
            .records
            .lock()
            .unwrap()
            .iter_mut()
            .filter_map(|record| {
                if record.start_published {
                    return None;
                }
                let turn = record.armed.as_ref()?.bound_turn()?;
                record.start_published = true;
                Some(turn)
            })
            .collect();
        for turn in proofs {
            self.owner
                .record_turn_start_acceptance(&self.thread.value, &turn.value);
            self.start_unsettled.store(false, Ordering::Release);
        }
        let mut records = self.records.lock().unwrap();
        let mut settled = Vec::new();
        for index in (0..records.len()).rev() {
            let Some(result) = records[index]
                .armed
                .as_mut()
                .and_then(ArmedStart::try_outcome)
            else {
                continue;
            };
            match result {
                Ok(outcome) => {
                    let mut record = records.swap_remove(index);
                    settled.push((record.sender.take(), outcome, record.start_published));
                }
                Err(reason) => {
                    let record = &mut records[index];
                    record.armed.take();
                    if let Some(sender) = record.sender.take() {
                        let _ = sender.send(Err(if reason == Unavailable::Capacity {
                            RawRequestError::Capacity
                        } else {
                            RawRequestError::Unknown
                        }));
                    }
                    // No trustworthy native settlement: keep the operation spent
                    // until EOF. Never re-arm, retry, cancel, or infer success.
                }
            }
        }
        drop(records);
        for (sender, outcome, published) in settled {
            if let NativeOutcome::Terminal { start, .. } = &outcome {
                if !published {
                    if let Ok(parsed) = decode(start.raw()) {
                        if let Some(turn) =
                            parsed.value()["params"]["result"]["turn"]["id"].as_str()
                        {
                            self.owner
                                .record_turn_start_acceptance(&self.thread.value, turn);
                        }
                    }
                }
            }
            if !published {
                self.start_unsettled.store(false, Ordering::Release);
            }
            if let Some(sender) = sender {
                let _ = sender.send(Ok(outcome));
            }
        }
    }
    fn close(&self) {
        self.observer.disconnect(&self.native_owner);
        for mut record in self.records.lock().unwrap().drain(..) {
            if let Some(sender) = record.sender.take() {
                let _ = sender.send(Err(RawRequestError::Unknown));
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct RawTurnClient {
    client: Arc<CodexAppServerClient>,
    state: Arc<RawTurnState>,
}
impl RawTurnClient {
    pub(super) fn start_unsettled(&self) -> bool {
        self.state.start_unsettled()
    }
    pub(super) fn budget(&self) -> Result<super::raw_budget::RawBudget, RawRequestError> {
        Ok(RawRequestLane::get(&self.client.rpc.raw_lane)?.data.clone())
    }
    pub(super) fn thread(&self) -> &str {
        &self.state.thread.value
    }
    pub fn capture(client: &Arc<CodexAppServerClient>) -> Result<Self, RawRequestError> {
        let owner = client.origin_tracker().ok_or(RawRequestError::Closed)?;
        owner
            .admit(|| Ok(()))
            .map_err(|_| RawRequestError::Closed)?;
        let thread = client
            .attached_threads()
            .first()
            .cloned()
            .ok_or(RawRequestError::Closed)?;
        let mut stored = client.raw_turns.lock().unwrap();
        if let Some(state) = stored.as_ref() {
            if !state.owner.same_owner(&owner) || state.thread.value != thread {
                return Err(RawRequestError::Closed);
            }
            return Ok(Self {
                client: client.clone(),
                state: state.clone(),
            });
        }
        let lane = RawRequestLane::get(&client.rpc.raw_lane)?;
        let state = Arc::new(RawTurnState {
            owner,
            thread: lane
                .data
                .text(&thread)
                .map_err(|_| RawRequestError::Capacity)?,
            native_owner: CapturedOwner::new(),
            observer: TerminalObserver::with_budget(lane.data.clone()),
            records: Mutex::new(Vec::new()),
            start_unsettled: AtomicBool::new(false),
        });
        let frame = Arc::downgrade(&state);
        let closed = Arc::downgrade(&state);
        client
            .rpc
            .install_raw_observer(RawObserver::new(
                Arc::new(move |raw| {
                    if let Some(state) = frame.upgrade() {
                        state.observe(raw);
                    }
                }),
                Arc::new(move || {
                    if let Some(state) = closed.upgrade() {
                        state.close();
                    }
                }),
            ))
            .map_err(|_| RawRequestError::Closed)?;
        *stored = Some(state.clone());
        Ok(Self {
            client: client.clone(),
            state,
        })
    }
    pub fn prepare(&self, params: &str) -> Result<OwnedRawTurn, RawRequestError> {
        if self.state.owner.is_revoked() {
            return Err(RawRequestError::Closed);
        }
        if params.len() > 16 << 20 {
            return Err(RawRequestError::Capacity);
        }
        // Reserve before this additional preflight, including concurrent callers.
        let request =
            self.client
                .rpc
                .prepare_raw_request(RawRequestClass::Data, "turn/start", params)?;
        let parsed = decode(&format!(r#"{{"method":"_params","params":{params}}}"#))
            .map_err(|_| RawRequestError::InvalidParams)?;
        let params_value = &parsed.value()["params"]["params"];
        if params_value
            .get("threadId")
            .and_then(serde_json::Value::as_str)
            != Some(self.state.thread.value.as_str())
            || !params_value
                .get("input")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|input| {
                    !input.is_empty()
                        && input.iter().all(|item| {
                            item.get("type").and_then(serde_json::Value::as_str) == Some("text")
                                && item.get("text").is_some_and(serde_json::Value::is_string)
                        })
                })
        {
            return Err(RawRequestError::InvalidParams);
        }
        Ok(OwnedRawTurn {
            captured: self.clone(),
            request: Some(request),
            terminal: None,
            updates: None,
        })
    }
}

pub(super) struct OwnedRawTurn {
    captured: RawTurnClient,
    request: Option<RawRequestLease>,
    terminal: Option<oneshot::Receiver<Result<NativeOutcome, RawRequestError>>>,
    updates: Option<Arc<UpdateQueue>>,
}
impl OwnedRawTurn {
    pub async fn next_update(
        &mut self,
    ) -> Result<Option<super::raw_terminal::RawEvidence>, RawRequestError> {
        let updates = self.updates.as_ref().ok_or(RawRequestError::Closed)?;
        tokio::select! { biased;
            _ = self.captured.state.owner.revoked() => Err(RawRequestError::Closed),
            update = updates.next() => {
                if self.captured.state.owner.is_revoked() { Err(RawRequestError::Closed) } else { Ok(update) }
            }
        }
    }
    pub async fn emit(&mut self) -> Result<(), RawRequestError> {
        let request = self
            .request
            .as_mut()
            .ok_or(RawRequestError::AlreadyEmitted)?;
        if request.emission_attempted() {
            return Err(RawRequestError::AlreadyEmitted);
        }
        let state = self.captured.state.clone();
        let (sender, receiver) = oneshot::channel();
        let mut sender = Some(sender);
        let mut arm_error = None;
        let mut updates = None;
        let result = self
            .captured
            .client
            .rpc
            .emit_raw(request, |prepared, submit| {
                state.owner.admit(|| {
                    if state.start_unsettled.swap(true, Ordering::AcqRel) {
                        arm_error = Some(RawRequestError::Capacity);
                        return Err(CodexRpcError::Closed);
                    }
                    let armed = state
                        .observer
                        .arm_with_updates(
                            &state.native_owner,
                            &state.thread.value,
                            prepared.raw_request(),
                            prepared.operation,
                        )
                        .map_err(|_| {
                            state.start_unsettled.store(false, Ordering::Release);
                            arm_error = Some(RawRequestError::Capacity);
                            CodexRpcError::Closed
                        })?;
                    updates = Some(armed.updates());
                    state.records.lock().unwrap().push(Record {
                        armed: Some(armed),
                        sender: sender.take(),
                        _operation: prepared.operation.clone(),
                        start_published: false,
                    });
                    submit()
                })
            })
            .await;
        self.terminal = Some(receiver);
        self.updates = updates;
        if let Some(error) = arm_error {
            return Err(error);
        }
        result
    }
    pub async fn reply(&mut self) -> Result<NativeReply, RawRequestError> {
        let request = self.request.take().ok_or(RawRequestError::AlreadyEmitted)?;
        let result = tokio::select! {biased; _=self.captured.state.owner.revoked()=>return Err(RawRequestError::Closed), result=request.reply()=>result};
        if self.captured.state.owner.is_revoked() {
            return Err(RawRequestError::Closed);
        }
        result
    }
    pub async fn terminal(mut self) -> Result<NativeOutcome, RawRequestError> {
        let receiver = self.terminal.take().ok_or(RawRequestError::Closed)?;
        let result = tokio::select! {biased; _=self.captured.state.owner.revoked()=>return Err(RawRequestError::Closed), result=receiver=>result.map_err(|_|RawRequestError::Unknown)?};
        if self.captured.state.owner.is_revoked() {
            return Err(RawRequestError::Closed);
        }
        result
    }
}
