//! Optional bounded raw requests. This is not public ACP authority or a driver.
//! No response/callback claims except exact responses to this lane's emitted IDs.
#![allow(dead_code)] // Deliberately internal and unused by production until qualified.
use super::jsonrpc::{CodexRpcError, JsonRpc};
use super::raw_budget::{FrameCharge, OperationLease, RawBudget, RawEvidence};
use super::raw_terminal::decode;
use futures::{Sink, SinkExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;

const ID_PREFIX: &str = r#"{"jsonrpc":"2.0","id":"#;
const PLACEHOLDER: &str = "18446744073709551615";
#[derive(Clone, Copy)]
pub(super) enum RawRequestClass {
    Data,
    Control,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RawRequestError {
    Capacity,
    InvalidParams,
    Closed,
    Unknown,
    AlreadyEmitted,
}
pub(super) struct RawReply {
    request: Arc<RawEvidence>,
    response: RawEvidence,
    _wire: FrameCharge,
}
impl RawReply {
    pub fn raw(&self) -> &str {
        self.response.raw()
    }
    pub fn request_raw(&self) -> &str {
        self.request.raw()
    }
}
pub(super) enum NativeReply {
    Result(RawReply),
    Error(RawReply),
}
pub(super) struct RawEmission<'a> {
    request: &'a RawEvidence,
    pub operation: &'a OperationLease,
}
impl RawEmission<'_> {
    pub fn raw_request(&self) -> &str {
        self.request.raw()
    }
}
struct PendingRaw {
    request: Arc<RawEvidence>,
    operation: OperationLease,
    budget: RawBudget,
    wire: FrameCharge,
    sender: Option<oneshot::Sender<Result<NativeReply, RawRequestError>>>,
}
struct LaneState {
    closed: bool,
    pending: HashMap<u64, PendingRaw>,
}
pub(super) struct RawRequestLane {
    pub data: RawBudget,
    control: RawBudget,
    state: Mutex<LaneState>,
}
#[derive(Default)]
pub(super) struct RawLaneSlot {
    pub closed: bool,
    pub lane: Option<Arc<RawRequestLane>>,
}
pub(super) type SharedRawLane = Arc<Mutex<RawLaneSlot>>;
impl RawRequestLane {
    fn new() -> Self {
        Self {
            data: RawBudget::new(8, 64, 32 << 20, 16 << 20).unwrap(),
            control: RawBudget::new(4, 4, 64 << 10, 16 << 10).unwrap(),
            state: Mutex::new(LaneState {
                closed: false,
                pending: HashMap::new(),
            }),
        }
    }
    pub fn get(slot: &SharedRawLane) -> Result<Arc<Self>, RawRequestError> {
        let mut slot = slot.lock().unwrap();
        if slot.closed {
            return Err(RawRequestError::Closed);
        }
        Ok(slot
            .lane
            .get_or_insert_with(|| Arc::new(Self::new()))
            .clone())
    }
    pub fn close(slot: &SharedRawLane) {
        let lane = {
            let mut slot = slot.lock().unwrap();
            slot.closed = true;
            slot.lane.clone()
        };
        if let Some(lane) = lane {
            let mut state = lane.state.lock().unwrap();
            state.closed = true;
            for (_, pending) in state.pending.drain() {
                if let Some(sender) = pending.sender {
                    let _ = sender.send(Err(RawRequestError::Unknown));
                }
            }
        }
    }
    /// Reader-local, before generic Value decoding. Callback IDs are an entirely
    /// different direction; never consume a frame with a method field.
    pub fn observe(slot: &SharedRawLane, raw: &str) {
        let lane = slot.lock().unwrap().lane.clone();
        let Some(lane) = lane else {
            return;
        };
        // Do not parse/copy passive traffic or oversized unknown legacy frames.
        if lane.state.lock().unwrap().pending.is_empty() {
            return;
        }
        let parsed = if raw.len() > 16 << 20 {
            None
        } else {
            decode(raw).ok()
        };
        let Some(message) = parsed else {
            // Ambiguous framing cannot become successful evidence on a later
            // corrected reply. Keep uncertain correlations/charges until actual
            // valid response or EOF, but fail each consumer exactly once.
            for pending in lane.state.lock().unwrap().pending.values_mut() {
                if let Some(sender) = pending.sender.take() {
                    let _ = sender.send(Err(RawRequestError::Unknown));
                }
            }
            return;
        };
        let native = &message.value()["params"];
        if native.get("method").is_some() {
            return;
        }
        if native.get("result").is_some() == native.get("error").is_some() {
            return;
        }
        let Some(id) = native.get("id").and_then(Value::as_u64) else {
            return;
        };
        if let Some(error) = native.get("error") {
            if error.get("code").and_then(Value::as_i64).is_none()
                || error.get("message").and_then(Value::as_str).is_none()
            {
                // A malformed exact response is uncertainty, not a native
                // error or permission to accept a later correction as success.
                // Keep the correlation and all charges until settlement/EOF.
                if let Some(pending) = lane.state.lock().unwrap().pending.get_mut(&id) {
                    if let Some(sender) = pending.sender.take() {
                        let _ = sender.send(Err(RawRequestError::Unknown));
                    }
                }
                return;
            }
        }
        let pending = lane.state.lock().unwrap().pending.remove(&id);
        let Some(pending) = pending else {
            return;
        };
        let result = pending
            .budget
            .frame(raw, Some(&pending.operation))
            .map_err(|_| RawRequestError::Unknown)
            .map(|response| {
                let reply = RawReply {
                    request: pending.request,
                    response,
                    _wire: pending.wire,
                };
                if native.get("error").is_some() {
                    NativeReply::Error(reply)
                } else {
                    NativeReply::Result(reply)
                }
            });
        if let Some(sender) = pending.sender {
            let _ = sender.send(result);
        }
    }
}

pub(super) struct RawRequestLease {
    lane: Arc<RawRequestLane>,
    budget: RawBudget,
    pub operation: OperationLease,
    prepared: Option<RawEvidence>,
    id: Option<u64>,
    receiver: Option<oneshot::Receiver<Result<NativeReply, RawRequestError>>>,
}
impl RawRequestLease {
    pub fn emission_attempted(&self) -> bool {
        self.id.is_some()
    }
    pub async fn reply(mut self) -> Result<NativeReply, RawRequestError> {
        self.receiver
            .take()
            .ok_or(RawRequestError::Closed)?
            .await
            .map_err(|_| RawRequestError::Unknown)?
    }
}
// No drop removal after admission: a cancelled caller cannot retract native
// work or free its bounded correlation. Reader result/EOF alone retires it.

impl JsonRpc {
    pub(super) fn prepare_raw_request(
        &self,
        class: RawRequestClass,
        method: &str,
        params: &str,
    ) -> Result<RawRequestLease, RawRequestError> {
        let lane = RawRequestLane::get(&self.raw_lane)?;
        let budget = match class {
            RawRequestClass::Data => lane.data.clone(),
            RawRequestClass::Control => lane.control.clone(),
        };
        if params.len() > budget.max_frame() || method.len() > budget.max_frame() {
            return Err(RawRequestError::Capacity);
        }
        // Bound simultaneous preflight decoding as well as emitted requests.
        let operation = budget.operation().map_err(|_| RawRequestError::Capacity)?;
        // Safe unique-key decoder; preserve the ORIGINAL params, never serialize
        // the parsed Value (numeric token/private-map identity must survive).
        let parsed = decode(&format!(r#"{{"method":"_params","params":{params}}}"#))
            .map_err(|_| RawRequestError::InvalidParams)?;
        if !parsed.value()["params"]["params"].is_object() {
            return Err(RawRequestError::InvalidParams);
        }
        let method = serde_json::to_string(method).map_err(|_| RawRequestError::InvalidParams)?;
        let length = ID_PREFIX.len()
            + PLACEHOLDER.len()
            + ",\"method\":".len()
            + method.len()
            + ",\"params\":".len()
            + params.len()
            + 1;
        if length > budget.max_frame() {
            return Err(RawRequestError::Capacity);
        }
        let raw = format!("{ID_PREFIX}{PLACEHOLDER},\"method\":{method},\"params\":{params}}}");
        let prepared = budget
            .frame(&raw, Some(&operation))
            .map_err(|_| RawRequestError::Capacity)?;
        Ok(RawRequestLease {
            lane,
            budget,
            operation,
            prepared: Some(prepared),
            id: None,
            receiver: None,
        })
    }
    pub(super) async fn emit_raw(
        &self,
        request: &mut RawRequestLease,
        admit: impl FnOnce(
            &RawEmission<'_>,
            &mut dyn FnMut() -> Result<(), CodexRpcError>,
        ) -> Result<(), CodexRpcError>,
    ) -> Result<(), RawRequestError> {
        let lane = RawRequestLane::get(&self.raw_lane)?;
        if !Arc::ptr_eq(&lane, &request.lane) {
            return Err(RawRequestError::Closed);
        }
        if request.id.is_some() {
            return Err(RawRequestError::AlreadyEmitted);
        }
        let mut writer = self.writer.lock().await;
        futures::future::poll_fn(|cx| std::pin::Pin::new(&mut *writer).poll_ready(cx))
            .await
            .map_err(|_| RawRequestError::Closed)?;
        let id = self.allocate_id().map_err(|_| RawRequestError::Closed)?;
        request.id = Some(id);
        let mut frame = request
            .prepared
            .take()
            .ok_or(RawRequestError::AlreadyEmitted)?;
        frame.raw.replace_range(
            ID_PREFIX.len()..ID_PREFIX.len() + PLACEHOLDER.len(),
            &id.to_string(),
        );
        // Pay for the separate String transferred into tungstenite, retaining
        // its charge across a dropped flush future until native reply or EOF.
        let wire = request
            .budget
            .charge(frame.raw().len())
            .map_err(|_| RawRequestError::Capacity)?;
        let mut message = Some(Message::Text(frame.raw().to_owned().into()));
        let frame = Arc::new(frame);
        let emission = RawEmission {
            request: &frame,
            operation: &request.operation,
        };
        let (sender, receiver) = oneshot::channel();
        let mut pending = Some(PendingRaw {
            request: frame.clone(),
            operation: request.operation.clone(),
            budget: request.budget.clone(),
            wire,
            sender: Some(sender),
        });
        let mut submitted = false;
        admit(&emission, &mut || {
            let mut state = lane.state.lock().unwrap();
            if state.closed || submitted {
                return Err(CodexRpcError::Closed);
            }
            state
                .pending
                .insert(id, pending.take().ok_or(CodexRpcError::Closed)?);
            // Mark BEFORE the possibly-uncertain sink attempt. No await here.
            submitted = true;
            std::pin::Pin::new(&mut *writer)
                .start_send(message.take().ok_or(CodexRpcError::Closed)?)
                .map_err(|_| CodexRpcError::Closed)
        })
        .map_err(|_| {
            if submitted {
                RawRequestError::Unknown
            } else {
                RawRequestError::Closed
            }
        })?;
        if !submitted {
            return Err(RawRequestError::Closed);
        }
        request.receiver = Some(receiver);
        writer.flush().await.map_err(|_| RawRequestError::Unknown)
    }
}
