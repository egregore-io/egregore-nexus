//! Optional canonical projection of one native-owned primary prompt. This is not an ACP
//! recorder: bounded loss retires this projection, never the native/public transport.
use crate::active_turns::{ActiveTurnGuard, ActiveTurnTracker};
use nexus_contracts::{
    acp::AcpMessage, AcpSessionTarget, AgentUpdateKind, Caller, EventSink, WsEvent,
};
use serde::Serialize;
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::BTreeMap,
    io::Write,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const MAX_ITEMS: usize = 16;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_EVENT_BYTES: usize = 8 * 1024 * 1024;
const META: &str = "io.egregore.nexus/acpObservation";

/// Private Agent binding lifetime; public observer close is deliberately unrelated.
pub(crate) struct SessionBinding {
    retired: CancellationToken,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}
impl Default for SessionBinding {
    fn default() -> Self {
        Self {
            retired: CancellationToken::new(),
            slots: Arc::new(Semaphore::new(MAX_ITEMS)),
            bytes: Arc::new(Semaphore::new(MAX_BYTES)),
        }
    }
}
impl SessionBinding {
    pub(crate) fn retire(&self) {
        self.retired.cancel();
    }
}

/// Trusted Agent-only observation context, transported through adapter delegation.
/// No public constructor: native adapters must not derive authority from ACP `_meta`.
#[doc(hidden)]
#[derive(Clone)]
pub struct AcpPrimaryObservation {
    events: Arc<dyn EventSink>,
    target: AcpSessionTarget,
    caller: Value,
    binding: Arc<SessionBinding>,
    active: ActiveTurnTracker,
}
impl AcpPrimaryObservation {
    pub(crate) fn new(
        events: Arc<dyn EventSink>,
        target: AcpSessionTarget,
        caller: &Caller,
        binding: Arc<SessionBinding>,
        active: ActiveTurnTracker,
    ) -> Self {
        Self {
            events,
            target,
            caller: json!({"agentId":caller.agent_id,"sessionId":caller.session,"name":caller.name,"principalId":caller.principal_id}),
            binding,
            active,
        }
    }
    pub(super) fn begin(
        &self,
        original: &AcpMessage,
        native_owner: &str,
        native_root: &str,
        native_request_id_json: &str,
        native_retired: CancellationToken,
    ) -> (ActiveTurnGuard, Option<Arc<PromptProjection>>) {
        // Accounting belongs to native Pending even when optional projection cannot fit.
        let active = self.active.begin(&self.target.session_id);
        let projection = self.start(
            original,
            native_owner,
            native_root,
            native_request_id_json,
            native_retired,
        );
        (active, projection)
    }
    fn start(
        &self,
        original: &AcpMessage,
        native_owner: &str,
        native_root: &str,
        native_request_id_json: &str,
        native_retired: CancellationToken,
    ) -> Option<Arc<PromptProjection>> {
        if self.binding.retired.is_cancelled() {
            return None;
        }
        // Preflight before cloning evidence or constructing a structured projection.
        if original.raw_json().len() > MAX_EVENT_BYTES {
            loss("input_frame_limit");
            return None;
        }
        let content = original_prompt_array(original.raw_json()).or_else(|| {
            loss("input_content_extraction");
            None
        })?;
        let text_blocks = || {
            original.value()["params"]["prompt"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| {
                    (block["type"] == "text")
                        .then(|| block["text"].as_str())
                        .flatten()
                })
        };
        let metadata = json!({"source":"native_primary_acp","boundary":"local_write_flushed","acceptance":"not_observed","caller":self.caller,"target":{"agentId":self.target.agent_id,"runtimeId":self.target.runtime_id,"sessionId":self.target.session_id,"conversationId":"primary"},"nativeOwner":native_owner,"nativeRoot":native_root,"nativeRequestIdJson":native_request_id_json});
        let (tx, mut rx) = mpsc::channel::<ReservedEvent>(MAX_ITEMS);
        let (written, mut write_outcome) = watch::channel(false);
        let projection = Arc::new(PromptProjection {
            tx: Mutex::new(Some(tx)),
            // Native settlement can precede this drain. Old queued/in-flight payloads
            // stay charged across subsequent prompts and public reattachments.
            slots: self.binding.slots.clone(),
            bytes: self.binding.bytes.clone(),
            stopped: CancellationToken::new(),
            write_started: AtomicBool::new(false),
            written,
            session: self.target.session_id.clone(),
            metadata,
            block_ids: Mutex::new(nexus_acp_stream::AcpBlockIdTracker::new()),
        });
        let client_message_id = format!("acp_prompt_{}", uuid::Uuid::new_v4().simple());
        let empty = WsEvent::AgentUpdate {
            session_id: self.target.session_id.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({"text":"","clientMessageId":&client_message_id,"originalContentJson":"","_meta":{META:projection.metadata}}),
        };
        // Exact escaped envelope size without copying the raw array or joined text. The
        // reservation exists before either payload is allocated, including the write gate.
        let mut size = encoded_size(&empty)?.checked_add(encoded_size(content)?.checked_sub(2)?)?;
        for (index, text) in text_blocks().enumerate() {
            size = size
                .checked_add(encoded_size(text)?.checked_sub(2)?)?
                .checked_add(if index > 0 { 2 } else { 0 })?;
        }
        drop(empty);
        let reservation = projection.reserve(size)?;
        let text = text_blocks().collect::<Vec<_>>().join("\n");
        let input = WsEvent::AgentUpdate {
            session_id: self.target.session_id.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({"text":text,"clientMessageId":client_message_id,"originalContentJson":content,"_meta":{META:projection.metadata}}),
        };
        if !projection.push_reserved(input, reservation) {
            return None;
        }
        let stopped = projection.stopped.clone();
        let retired = self.binding.retired.clone();
        let events = self.events.clone();
        tokio::spawn(async move {
            // Input is first in the queue, but nothing is emitted for refused/uncertain writes.
            while !*write_outcome.borrow_and_update() {
                tokio::select! {
                    biased;
                    _ = retired.cancelled() => return,
                    _ = native_retired.cancelled() => return,
                    _ = stopped.cancelled() => return,
                    changed = write_outcome.changed() => if changed.is_err() { return; },
                }
            }
            loop {
                let event = tokio::select! {
                    biased;
                    _ = retired.cancelled() => return,
                    _ = native_retired.cancelled() => return,
                    _ = stopped.cancelled() => return,
                    event = rx.recv() => match event { Some(event) => event, None => return },
                };
                // Permits remain charged throughout the sink await, including encoded retained
                // evidence. Retirement is cooperative: it cannot undo a hook/append already run.
                let ReservedEvent {
                    event,
                    _slots,
                    _bytes,
                } = event;
                tokio::select! {
                    biased;
                    _ = retired.cancelled() => return,
                    _ = native_retired.cancelled() => return,
                    _ = stopped.cancelled() => return,
                    result = tokio::time::timeout(Duration::from_secs(5), events.emit(event)) => {
                        if result.is_err() { loss("sink_deadline"); stopped.cancel(); return; }
                    },
                }
                drop((_slots, _bytes));
            }
        });
        Some(projection)
    }
}
struct ReservedEvent {
    event: WsEvent,
    _slots: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}
/// Escaped JSON keys need owned decoded strings; every value, including the complete
/// prompt array, remains a borrowed slice of the admitted original wire.
fn original_prompt_array(raw: &str) -> Option<&str> {
    let root: BTreeMap<String, &RawValue> = serde_json::from_str(raw).ok()?;
    let params: BTreeMap<String, &RawValue> =
        serde_json::from_str(root.get("params")?.get()).ok()?;
    Some(params.get("prompt").copied()?.get())
}
struct Reservation {
    slots: OwnedSemaphorePermit,
    bytes: OwnedSemaphorePermit,
}
pub(super) struct PromptProjection {
    tx: Mutex<Option<mpsc::Sender<ReservedEvent>>>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    stopped: CancellationToken,
    write_started: AtomicBool,
    written: watch::Sender<bool>,
    session: nexus_contracts::SessionId,
    metadata: Value,
    block_ids: Mutex<nexus_acp_stream::AcpBlockIdTracker>,
}
fn loss(reason: &'static str) {
    tracing::warn!(target:"nexus_agent::acp", reason, "optional primary ACP canonical observation stopped; native execution unchanged");
}
impl PromptProjection {
    pub(super) fn start_write(&self) {
        self.write_started.store(true, Ordering::Release);
    }
    pub(super) fn written(&self) {
        self.written.send_replace(true);
    }
    pub(super) fn stop(&self, reason: &'static str) {
        if !self.stopped.is_cancelled() {
            loss(reason);
            self.stopped.cancel();
        }
        self.finish();
    }
    pub(super) fn finish(&self) {
        self.tx.lock().unwrap().take();
    }
    fn reserve(&self, size: usize) -> Option<Reservation> {
        if self.stopped.is_cancelled() {
            return None;
        }
        if size > MAX_EVENT_BYTES {
            self.stop("event_envelope_limit");
            return None;
        }
        // Charge the retained structured event plus a complete encoded copy, not just the
        // unescaped raw evidence. The sink's own storage is outside this per-prompt budget.
        let charge = size
            .checked_mul(2)
            .and_then(|size| u32::try_from(size).ok());
        let reservation = charge.and_then(|charge| {
            Some((
                self.slots.clone().try_acquire_owned().ok()?,
                self.bytes.clone().try_acquire_many_owned(charge).ok()?,
            ))
        });
        let Some((slots, bytes)) = reservation else {
            self.stop("retained_capacity");
            return None;
        };
        Some(Reservation { slots, bytes })
    }
    fn push_reserved(&self, event: WsEvent, mut reservation: Reservation) -> bool {
        let Some(size) = encoded_size(&event)
            .filter(|size| *size <= MAX_EVENT_BYTES && size * 2 <= reservation.bytes.num_permits())
        else {
            self.stop("event_envelope_limit");
            return false;
        };
        // Release only conservative preflight slack. Exact event charge is held through emit.
        let slack = reservation.bytes.num_permits() - size * 2;
        drop(reservation.bytes.split(slack));
        let Reservation {
            slots: _slots,
            bytes: _bytes,
        } = reservation;
        let sent = self.tx.lock().unwrap().as_ref().is_some_and(|tx| {
            tx.try_send(ReservedEvent {
                event,
                _slots,
                _bytes,
            })
            .is_ok()
        });
        if !sent {
            self.stop("queue_closed_or_full");
        }
        sent
    }
    pub(super) fn update(&self, message: &AcpMessage) {
        if self.stopped.is_cancelled()
            || !self.write_started.load(Ordering::Acquire)
            || message.method() != Some("session/update")
        {
            return;
        }
        if message.raw_json().len() > MAX_EVENT_BYTES {
            self.stop("update_frame_limit");
            return;
        }
        // Conservative selected-projection preflight, still under the exact same envelope cap.
        // Unknown/non-renderable oversized details may retire optional capture early; this is
        // not a promise to capture every otherwise-valid ACP frame below a raw byte threshold.
        let size = encoded_size(message.raw_json())
            .and_then(|raw| {
                raw.checked_add(
                    portable_size(&message.value()["params"]["update"], 0)?.checked_mul(2)?,
                )
            })
            .and_then(|size| size.checked_add(encoded_size(&self.metadata)?))
            .and_then(|size| size.checked_add(2048));
        let Some(reservation) = size.and_then(|size| self.reserve(size)) else {
            self.stop("update_preflight_limit");
            return;
        };
        let mut omitted = false;
        let portable = portable(&message.value()["params"]["update"], 0, &mut omitted);
        let Ok(update) =
            serde_json::from_value::<agent_client_protocol::schema::v1::SessionUpdate>(portable)
        else {
            return;
        };
        let Some(mut event) = nexus_acp_stream::translate(&update) else {
            return;
        };
        self.block_ids.lock().unwrap().stamp(&mut event);
        let mut data = event.data;
        let mut metadata = self.metadata.clone();
        metadata["boundary"] = json!("native_update_received");
        metadata["originalMessageJson"] = json!(message.raw_json());
        metadata["selectedProjectionOmittedNonportableValues"] = json!(omitted);
        data["_meta"] = json!({META:metadata});
        self.push_reserved(
            WsEvent::AgentUpdate {
                session_id: self.session.clone(),
                kind: event.kind,
                data,
            },
            reservation,
        );
    }
    /// Only the raw reader with exact native request correlation may call this. Drop/close/EOF
    /// never constructs a successful terminal event.
    pub(super) fn response(&self, message: &AcpMessage) {
        if self.stopped.is_cancelled() {
            self.finish();
            return;
        }
        if let Some(reason) = message.value()["result"]["stopReason"].as_str() {
            if message.raw_json().len() > MAX_EVENT_BYTES {
                self.stop("result_frame_limit");
                return;
            }
            let size = encoded_size(message.raw_json())
                .and_then(|size| size.checked_add(encoded_size(&self.metadata)?))
                .and_then(|size| size.checked_add(1024));
            let Some(reservation) = size.and_then(|size| self.reserve(size)) else {
                self.stop("result_preflight_limit");
                return;
            };
            let mut metadata = self.metadata.clone();
            metadata["boundary"] = json!("native_prompt_result_received");
            metadata["originalMessageJson"] = json!(message.raw_json());
            self.push_reserved(
                WsEvent::AgentUpdate {
                    session_id: self.session.clone(),
                    kind: AgentUpdateKind::TurnEnd,
                    data: json!({"stopReason":reason,"_meta":{META:metadata}}),
                },
                reservation,
            );
        } else {
            loss("native_prompt_error_or_invalid_result");
        }
        self.finish();
    }
}

/// The opaque original remains authoritative. Selected renderable fields cannot carry arbitrary
/// precision serde tokens, non-finite/-0 numbers or deep trees into portable outer JSON.
fn portable(value: &Value, depth: usize, omitted: &mut bool) -> Value {
    if depth >= 48 {
        *omitted = true;
        return json!("[omitted: nonportable projection]");
    }
    match value {
        Value::Number(number) if nonportable_number(number) => {
            *omitted = true;
            json!("[omitted: nonportable projection]")
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|v| portable(v, depth + 1, omitted))
                .collect(),
        ),
        Value::Object(fields) => {
            let mut result = serde_json::Map::new();
            for (key, value) in fields {
                if key.starts_with("$serde_json::private::") {
                    // Serde's generic Value visitor treats these ordinary input keys as
                    // private tokens. Keep them only in the opaque original, never reparse.
                    *omitted = true;
                } else {
                    result.insert(key.clone(), portable(value, depth + 1, omitted));
                }
            }
            Value::Object(result)
        }
        other => other.clone(),
    }
}
/// Encoded portable tree size, computed without constructing or reparsing a lossy SDK copy.
fn portable_size(value: &Value, depth: usize) -> Option<usize> {
    if depth >= 48 {
        return encoded_size("[omitted: nonportable projection]");
    }
    match value {
        Value::Number(number) if nonportable_number(number) => {
            encoded_size("[omitted: nonportable projection]")
        }
        Value::Array(items) => items
            .iter()
            .try_fold(2 + items.len().saturating_sub(1), |size, item| {
                size.checked_add(portable_size(item, depth + 1)?)
            }),
        Value::Object(fields) => {
            let mut size = 2usize;
            let mut first = true;
            for (key, value) in fields
                .iter()
                .filter(|(key, _)| !key.starts_with("$serde_json::private::"))
            {
                size = size
                    .checked_add(usize::from(!first))?
                    .checked_add(encoded_size(key)?)?
                    .checked_add(1)?
                    .checked_add(portable_size(value, depth + 1)?)?;
                first = false;
            }
            Some(size)
        }
        other => encoded_size(other),
    }
}
fn nonportable_number(number: &serde_json::Number) -> bool {
    number
        .as_f64()
        .is_none_or(|n| !n.is_finite() || (n == 0.0 && n.is_sign_negative()))
        || exceeds_exact_magnitude(number)
}
/// Compare the already-valid decimal token to 2^53-1 without rounding its fractional
/// tail into the boundary. Exponent arithmetic saturates; no decimal expansion is allocated.
fn exceeds_exact_magnitude(number: &serde_json::Number) -> bool {
    const BOUND: &[u8] = b"9007199254740991";
    let unsigned = number.as_str().trim_start_matches('-');
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let digits = mantissa.bytes().filter(|byte| *byte != b'.');
    let leading_zeros = digits.clone().take_while(|byte| *byte == b'0').count();
    let mut significant = digits.skip(leading_zeros).peekable();
    if significant.peek().is_none() {
        return false;
    }
    let exponent = exponent.parse::<i64>().unwrap_or_else(|_| {
        if exponent.starts_with('-') {
            i64::MIN
        } else {
            i64::MAX
        }
    });
    let integer_digits = mantissa.find('.').unwrap_or(mantissa.len()) as i64;
    let magnitude_digits = exponent
        .saturating_add(integer_digits)
        .saturating_sub(leading_zeros as i64);
    if magnitude_digits != BOUND.len() as i64 {
        return magnitude_digits > BOUND.len() as i64;
    }
    for bound in BOUND {
        match significant.next().unwrap_or(b'0').cmp(bound) {
            std::cmp::Ordering::Less => return false,
            std::cmp::Ordering::Greater => return true,
            std::cmp::Ordering::Equal => {}
        }
    }
    significant.any(|byte| byte != b'0')
}
fn encoded_size<T: Serialize + ?Sized>(event: &T) -> Option<usize> {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("size overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, event).ok()?;
    Some(count.0)
}
