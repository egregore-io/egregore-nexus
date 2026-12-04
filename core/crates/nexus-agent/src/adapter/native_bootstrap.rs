//! Bounded original-bootstrap provenance shared with explicit native bootstrap control.
//! Reservations account for encoded text with the bridge's conservative copy factor;
//! they are not an RSS bound or a bound on transient decoded allocator overhead.
use nexus_contracts::acp::AcpMessage;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OwnedSemaphorePermit;

pub use super::super::session_protocol::bootstrap_execution::{
    AcpBootstrapPhase, AcpInitialLaunchCompletion,
};
use super::super::session_protocol::bootstrap_execution::{Execution, PromotionLatch};
use super::super::session_protocol::{Bridge, WriteReservation};

/// Trusted per-launch selection; no public protocol authority is implied.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AcpNativeAuthPolicy {
    #[default]
    Deny,
    AgentMethods,
}

/// Immutable historical evidence. Holding it grants no authority, keeps its encoded-text
/// admission charged, and does not keep the connection alive. A future operation must
/// revalidate its owner and request instance against the live connection.
#[derive(Clone)]
pub struct AcpAwaitingAuthentication(pub(in crate::adapter) Arc<Evidence>);
impl AcpAwaitingAuthentication {
    /// Observe the exact original create's lease without acquiring the engine's
    /// async connection lock. Missing completion is not a promotion opportunity.
    pub(crate) async fn promotion_failed(&self) {
        let latch = self.0.promotion.lock().unwrap().upgrade();
        if let Some(latch) = latch {
            latch.failed().await;
        }
    }
    /// The actual correlated native reply, never a reconstructed SDK error.
    pub fn native_error(&self) -> &AcpMessage {
        &self.0.error
    }
}
impl std::fmt::Debug for AcpAwaitingAuthentication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AcpAwaitingAuthentication { .. }")
    }
}

/// A native-only bootstrap observation, not a ready agent or a public attachment.
#[derive(Clone, Debug)]
pub enum NativeBootstrapState {
    NotAwaitingAuthentication,
    AwaitingAuthentication(AcpAwaitingAuthentication),
}

// Original workspace/MCP/meta and correlation stay private even to public handle holders.
// Explicit same-connection continuation reuses the complete raw request privately;
// no API reconstructs or returns original workspace/MCP/meta values.
pub(in crate::adapter) struct Evidence {
    error: AcpMessage,
    pub(in crate::adapter) request: AcpMessage,
    pub(in crate::adapter) owner: String,
    _workspace: Option<String>,
    _policy: AcpNativeAuthPolicy,
    pub(in crate::adapter) instance: Arc<()>,
    pub(in crate::adapter) promotion: Mutex<Weak<PromotionLatch>>,
    _slot: OwnedSemaphorePermit,
    _request_bytes: WriteReservation,
    _error_bytes: WriteReservation,
}

struct Pending {
    request: AcpMessage,
    owner: String,
    workspace: Option<String>,
    instance: Arc<()>,
    slot: OwnedSemaphorePermit,
    request_bytes: WriteReservation,
    candidate: Option<(AcpMessage, WriteReservation)>,
    native_error_delivered: bool,
}

pub(in crate::adapter) struct Bootstrap {
    eligible: bool,
    pending: Option<Pending>,
    pub(in crate::adapter) awaiting: Option<AcpAwaitingAuthentication>,
    pub(in crate::adapter) execution: Execution,
}

impl Bootstrap {
    pub fn new(policy: AcpNativeAuthPolicy) -> Self {
        Self {
            eligible: policy == AcpNativeAuthPolicy::AgentMethods,
            pending: None,
            awaiting: None,
            execution: Execution::default(),
        }
    }

    /// Even an unadmitted/cancelled first attempt consumes eligibility permanently.
    pub fn attempt(&mut self) -> bool {
        self.execution.retire();
        self.pending = None;
        self.awaiting = None;
        std::mem::replace(&mut self.eligible, false)
    }

    pub fn retire(&mut self) {
        self.attempt();
    }

    /// Optional pending provenance must not crowd out ordinary native receive admission.
    /// External confirmed handles, in contrast, retain their own charges until dropped.
    pub fn discard_pending(&mut self) {
        self.pending = None;
    }

    pub fn register(
        &mut self,
        request: AcpMessage,
        owner: String,
        workspace: Option<String>,
        instance: Arc<()>,
        slot: OwnedSemaphorePermit,
        request_bytes: WriteReservation,
    ) {
        self.pending = Some(Pending {
            request,
            owner,
            workspace,
            instance,
            slot,
            request_bytes,
            candidate: None,
            native_error_delivered: false,
        });
    }

    pub fn matches(&self, message: &AcpMessage, instance: &Arc<()>, owner: &str) -> bool {
        self.pending.as_ref().is_some_and(|p| {
            p.owner == owner
                && Arc::ptr_eq(&p.instance, instance)
                && message.id() == p.request.id()
                && message.validate_response_to(&p.request).is_ok()
                && super::super::raw_transport::exact_integer(&message.value()["error"]["code"])
                    == Ok(-32000)
        })
    }

    pub fn observe(&mut self, message: AcpMessage, reservation: WriteReservation) {
        if let Some(pending) = self.pending.as_mut() {
            pending.candidate = Some((message, reservation));
        }
    }

    pub fn needs_native_error_delivery(
        &self,
        id: &serde_json::Value,
        method: &str,
        owner: &str,
    ) -> bool {
        self.pending.as_ref().is_some_and(|p| {
            p.owner == owner
                && method == "session/new"
                && p.request.id() == Some(id)
                && p.candidate.is_some()
                && !p.native_error_delivered
        })
    }

    pub fn native_error_delivered(&mut self) {
        if let Some(pending) = self.pending.as_mut() {
            pending.native_error_delivered = true;
        }
    }

    pub fn confirm(&mut self, instance: &Arc<()>, owner: &str) {
        let Some(p) = self.pending.take() else {
            return;
        };
        if p.owner != owner || !Arc::ptr_eq(&p.instance, instance) || !p.native_error_delivered {
            return;
        }
        let Some((error, error_bytes)) = p.candidate else {
            return;
        };
        self.execution = Execution::default();
        self.awaiting = Some(AcpAwaitingAuthentication(Arc::new(Evidence {
            error,
            request: p.request,
            owner: p.owner,
            _workspace: p.workspace,
            _policy: AcpNativeAuthPolicy::AgentMethods,
            instance: p.instance,
            promotion: Mutex::new(Weak::new()),
            _slot: p.slot,
            _request_bytes: p.request_bytes,
            _error_bytes: error_bytes,
        })));
    }

    pub fn cancel(&mut self, instance: &Arc<()>) {
        if self
            .pending
            .as_ref()
            .is_some_and(|p| Arc::ptr_eq(&p.instance, instance))
        {
            self.pending = None;
        }
    }

    pub fn snapshot(&self) -> NativeBootstrapState {
        if !self.execution.awaiting_authentication() {
            return NativeBootstrapState::NotAwaitingAuthentication;
        }
        self.awaiting
            .clone()
            .map(NativeBootstrapState::AwaitingAuthentication)
            .unwrap_or(NativeBootstrapState::NotAwaitingAuthentication)
    }
}

/// Engine waiter ownership, independent of the SDK's retained request future.
pub(in crate::adapter) struct Capture {
    bridge: Weak<Bridge>,
    instance: Arc<()>,
}
impl Capture {
    pub fn new(bridge: &Arc<Bridge>, instance: Arc<()>) -> Self {
        Self {
            bridge: Arc::downgrade(bridge),
            instance,
        }
    }
    /// Called synchronously only in the original waiter's actual error branch.
    pub fn confirm_native_error(&self) {
        if let Some(bridge) = self.bridge.upgrade() {
            bridge.confirm_bootstrap(&self.instance);
        }
    }
}
impl Drop for Capture {
    fn drop(&mut self) {
        if let Some(bridge) = self.bridge.upgrade() {
            bridge.cancel_bootstrap(&self.instance);
        }
    }
}
