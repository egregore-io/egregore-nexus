//! Limited, explicitly trusted headed Codex ACP bridge.
use super::{
    raw_budget::{ChargedString, FrameCharge, RawBudget},
    raw_requests::RawRequestError,
    raw_terminal::{NativeOutcome, TerminalStatus},
    transport::AcpBinding,
    CodexAppServerTransport,
};
use nexus_contracts::{
    acp::{AcpMessage, AcpMessageKind},
    *,
};
use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
#[path = "acp_session_mapping.rs"]
mod mapping;
type Policy = dyn Fn(&Caller, &AcpSessionTarget) -> bool + Send + Sync;
/// Existing headed registration only. Construction grants no unattended authority.
/// The explicit policy is trusted daemon composition, not a wire capability or
/// an inference from native approval mode. Native callbacks keep their old owner.
pub struct CodexAcpSessionPort {
    transport: CodexAppServerTransport,
    unattended: Arc<Policy>,
}
impl CodexAcpSessionPort {
    pub fn new(transport: CodexAppServerTransport) -> Self {
        Self::with_unattended_policy(transport, Arc::new(|_, _| false))
    }
    pub fn with_unattended_policy(
        transport: CodexAppServerTransport,
        unattended: Arc<Policy>,
    ) -> Self {
        Self {
            transport,
            unattended,
        }
    }
}
#[async_trait::async_trait]
impl AcpSessionPort for CodexAcpSessionPort {
    async fn attach_acp(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        // Deny before activating the raw observer or retaining any native scope.
        if !(self.unattended)(caller, target) {
            return Err(AcpPortError::Unsupported);
        }
        let valid = |id: &str| !id.trim().is_empty() && !id.chars().any(char::is_control);
        if !valid(&target.agent_id.0)
            || !valid(&target.runtime_id.0)
            || !valid(&target.session_id.0)
            || target.runtime_id != target.session_id
            || target
                .conversation_id
                .as_deref()
                .is_some_and(|id| id != "primary")
        {
            return Err(AcpPortError::InvalidTarget);
        }
        let binding = self.transport.capture_acp_binding(&target.session_id)?;
        let budget = binding.raw.budget().map_err(local)?;
        let state = Arc::new(State {
            binding,
            budget,
            queue: Mutex::new(Queue::default()),
            changed: Notify::new(),
            cancelled: CancellationToken::new(),
            initialized: AtomicBool::new(false),
            busy: AtomicBool::new(false),
            task: Mutex::new(None),
        });
        let attachment = AcpAttachment::new(target.clone(), AcpCapabilityProfile {
            protocol_version: 1, backend: AcpSessionBackend::StructuredBridge,
            send_methods: ["initialize".into(), "session/prompt".into()].into_iter().collect(),
            limitations: vec!["Existing public primary only; nonempty ordered text blocks only".into(), "Explicit trusted unattended grant required; native callbacks remain on the legacy forwarder, not ACP permissions".into(), "No images, audio, resources, authentication, new/load, configuration, cancel, or client-controlled callbacks".into(), "Explicit native mapping, not raw ACP transparency; source profile only, managed/installed provider qualification pending".into()],
            live_buffer_capacity: NonZeroUsize::new(64).unwrap(),
        }, Arc::new(Sender(state.clone())), Box::new(Receiver(state.clone())))?;
        if state.binding.tracker.is_revoked() {
            attachment.revoke();
        }
        Ok(attachment)
    }
}
struct Queued {
    raw: String,
    _charge: FrameCharge,
}
#[derive(Default)]
struct Queue {
    frames: VecDeque<Queued>,
    failure: Option<AcpPortError>,
}
struct State {
    binding: AcpBinding,
    budget: RawBudget,
    queue: Mutex<Queue>,
    changed: Notify,
    cancelled: CancellationToken,
    initialized: AtomicBool,
    busy: AtomicBool,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}
fn local(error: RawRequestError) -> AcpPortError {
    match error {
        RawRequestError::Capacity => AcpPortError::StreamGap,
        RawRequestError::Closed => AcpPortError::StaleBinding,
        RawRequestError::InvalidParams | RawRequestError::AlreadyEmitted => {
            AcpPortError::UnsupportedMethod
        }
        RawRequestError::Unknown => AcpPortError::Rpc(RpcError {
            code: -32004,
            message: "Codex native outcome unknown".into(),
            data: None,
        }),
    }
}
fn busy() -> AcpPortError {
    AcpPortError::Rpc(RpcError {
        code: -32004,
        message: "Codex start is busy or unsettled".into(),
        data: None,
    })
}
impl State {
    fn check(&self) -> AcpPortResult<()> {
        if self.cancelled.is_cancelled() {
            Err(AcpPortError::Closed)
        } else if self.binding.tracker.is_revoked() {
            Err(AcpPortError::StaleBinding)
        } else if let Some(error) = &self.queue.lock().unwrap().failure {
            Err(error.clone())
        } else {
            Ok(())
        }
    }
    fn fail(&self, error: AcpPortError) {
        let mut queue = self.queue.lock().unwrap();
        queue.frames.clear();
        queue.failure.get_or_insert(error);
        self.changed.notify_one();
    }
    // The reservation precedes serialization/allocation. The queue owns a raw
    // mapped copy only; ACP decoding happens on transfer to the consumer.
    fn enqueue(&self, bound: usize, build: impl FnOnce() -> String) -> AcpPortResult<()> {
        self.check()?;
        let charge = self
            .budget
            .charge(bound)
            .map_err(|_| AcpPortError::StreamGap)?;
        let mut queue = self.queue.lock().unwrap();
        if self.cancelled.is_cancelled() {
            return Err(AcpPortError::Closed);
        }
        if self.binding.tracker.is_revoked() {
            return Err(AcpPortError::StaleBinding);
        }
        if let Some(error) = &queue.failure {
            return Err(error.clone());
        }
        if queue.frames.len() >= 64 {
            return Err(AcpPortError::StreamGap);
        }
        let raw = build();
        if raw.len() > bound {
            return Err(AcpPortError::StreamGap);
        }
        queue.frames.push_back(Queued {
            raw,
            _charge: charge,
        });
        self.changed.notify_one();
        Ok(())
    }
    async fn prompt(
        self: Arc<Self>,
        public_id: ChargedString,
        mut turn: super::raw_turn::OwnedRawTurn,
        start_guard: tokio::sync::OwnedMutexGuard<()>,
    ) {
        let result = async {
            turn.emit().await.map_err(local)?;
            // ACK is admission evidence only; the collector publishes its exact
            // native turn to the legacy tracker before completing this reply.
            if let Err(reply_error) = turn.reply().await {
                // The native request lane can also reject an oversized frame.
                // Do not let that generic unknown mask the collector's known
                // capacity failure (and never infer success from either ACK).
                let error = match turn.terminal().await {
                    Err(RawRequestError::Capacity) => RawRequestError::Capacity,
                    _ => reply_error,
                };
                return Err(local(error));
            }
            drop(start_guard);
            while let Some(native) = turn.next_update().await.map_err(local)? {
                mapping::update(&self, native.raw())?;
            }
            let outcome = turn.terminal().await.map_err(local)?;
            mapping::outcome(&self, &public_id.value, outcome)
        };
        tokio::select! { biased;
            _ = self.cancelled.cancelled() => {},
            _ = self.binding.tracker.revoked() => {},
            result = result => if let Err(error) = result { self.fail(error); },
        }
        self.busy.store(false, Ordering::Release);
    }
}
#[async_trait::async_trait]
impl AcpMessageSender for Sender {
    async fn send(&self, message: AcpMessage) -> AcpPortResult<()> {
        self.check()?;
        if message.kind() != AcpMessageKind::Request {
            return Err(AcpPortError::InvalidMessageKind);
        }
        if message.raw_json().len() > 16 << 20 {
            return Err(AcpPortError::StreamGap);
        }
        match message.method() {
            Some("initialize") => {
                if self.initialized.load(Ordering::Acquire) {
                    return Err(AcpPortError::UnsupportedMethod);
                }
                mapping::initialize(self, &message)?;
                self.initialized.store(true, Ordering::Release);
                Ok(())
            }
            Some("session/prompt") => {
                if !self.initialized.load(Ordering::Acquire) {
                    return Err(AcpPortError::UnsupportedMethod);
                }
                mapping::validate_prompt(&message)?;
                let _input_charge = self
                    .budget
                    .charge(message.raw_json().len())
                    .map_err(|_| AcpPortError::StreamGap)?;
                let start_guard = self
                    .binding
                    .start_lock
                    .clone()
                    .try_lock_owned()
                    .map_err(|_| busy())?;
                if self.binding.raw.start_unsettled()
                    || self
                        .binding
                        .tracker
                        .active_turn_id(self.binding.raw.thread())
                        .is_some()
                    || self.busy.swap(true, Ordering::AcqRel)
                {
                    return Err(busy());
                }
                let prepared = mapping::prepare(self, &message);
                let turn = match prepared {
                    Ok(turn) => turn,
                    Err(error) => {
                        self.busy.store(false, Ordering::Release);
                        return Err(error);
                    }
                };
                // Native request evidence already owns the mapped prompt. Keep
                // only the exact charged public ID during the long turn, not a
                // second original raw+typed prompt projection.
                let public_id = self
                    .budget
                    .text(mapping::request_id(&message)?)
                    .map_err(|_| AcpPortError::StreamGap)?;
                let mut task = self.task.lock().unwrap();
                self.check()?;
                *task = Some(tokio::spawn(self.0.clone().prompt(
                    public_id,
                    turn,
                    start_guard,
                )));
                Ok(())
            }
            _ => Err(AcpPortError::UnsupportedMethod),
        }
    }
    fn revoke(&self) {
        self.cancelled.cancel();
        self.queue.lock().unwrap().frames.clear();
        self.changed.notify_waiters();
    }
    async fn close(&self) -> AcpPortResult<()> {
        self.revoke();
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            task.await.map_err(|_| local(RawRequestError::Unknown))?;
        }
        Ok(())
    }
}
struct Sender(Arc<State>);
impl std::ops::Deref for Sender {
    type Target = Arc<State>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
struct Receiver(Arc<State>);
#[async_trait::async_trait]
impl AcpMessageReceiver for Receiver {
    async fn recv(&mut self) -> AcpPortResult<Option<AcpDriverMessage>> {
        loop {
            let changed = self.0.changed.notified();
            self.0.check()?;
            {
                let mut queue = self.0.queue.lock().unwrap();
                if let Some(error) = &queue.failure {
                    return Err(error.clone());
                }
                if let Some(frame) = queue.frames.pop_front() {
                    drop(queue);
                    let message = AcpMessage::parse(1, &frame.raw)
                        .map_err(|_| local(RawRequestError::Unknown))?;
                    self.0.check()?;
                    return Ok(Some(AcpDriverMessage::Message(message)));
                }
            }
            tokio::select! { biased;
                _ = self.0.cancelled.cancelled() => return Ok(None),
                _ = self.0.binding.tracker.revoked() => return Err(AcpPortError::StaleBinding),
                _ = changed => {},
            }
        }
    }
}

#[cfg(all(test, unix))]
#[path = "../../tests/unit/acp_session_pressure_replacement.rs"]
mod pressure_replacement_tests;
