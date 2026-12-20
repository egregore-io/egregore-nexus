//! Live protocol routing to existing bound owners, independent of legacy text-turn dispatch.
//! An owner that does not implement ACP is unsupported, never a lower-priority fallback.
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use nexus_contracts::{
    AcpAttachment, AcpPortError, AcpPortResult, AcpSessionPort, AcpSessionTarget, Caller, SessionId,
};

use super::pty_transport::PtyTransport;

pub struct RoutedAcpSessionPort {
    pty: PtyTransport,
    headless: Arc<dyn AcpSessionPort>,
    priority_binding: Arc<dyn Fn(&SessionId) -> bool + Send + Sync>,
    priority: Option<Arc<dyn AcpSessionPort>>,
    headed_updates: Option<super::gateway_stream_socket::GatewayStreamPublisher>,
    headed_requests: Option<Arc<OnceLock<Arc<dyn super::headed_acp::HeadedRequestPort>>>>,
    internal_headed_dispatch: bool,
}

impl RoutedAcpSessionPort {
    pub fn new(
        pty: PtyTransport,
        headless: Arc<dyn AcpSessionPort>,
        priority_binding: impl Fn(&SessionId) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            pty,
            headless,
            priority_binding: Arc::new(priority_binding),
            priority: None,
            headed_updates: None,
            headed_requests: None,
            internal_headed_dispatch: false,
        }
    }

    /// Trusted daemon-internal dispatch mode: uses internal attachment ownership (so daemon bus
    /// delivery never evicts an external client's live ACP attachment) and internal native bridge
    /// hooks. Never enabled on external client-facing `acp_sessions`.
    pub fn with_internal_headed_dispatch(mut self) -> Self {
        self.internal_headed_dispatch = true;
        self
    }

    /// Trusted startup grant for the harness-neutral headed bridge. A headed binding whose own
    /// attach is unsupported, and which opted in, attaches through `headed_acp` using this
    /// existing agent.update projection. Without a grant or projection it stays unsupported.
    pub fn with_headed_terminal(
        mut self,
        policy: super::headed_acp::HeadedAcpPolicy,
        updates: Option<super::gateway_stream_socket::GatewayStreamPublisher>,
    ) -> Self {
        self.headed_updates =
            updates.filter(|_| policy == super::headed_acp::HeadedAcpPolicy::ExistingNativePolicy);
        self
    }

    /// Late-bound slot for the daemon's single-settlement permission/elicitation broker.
    pub fn with_headed_requests_slot(
        mut self,
        slot: Arc<OnceLock<Arc<dyn super::headed_acp::HeadedRequestPort>>>,
    ) -> Self {
        self.headed_requests = Some(slot);
        self
    }

    /// Attach a concrete request port directly (used by unit/integration tests).
    pub fn with_headed_requests(
        mut self,
        requests: Arc<dyn super::headed_acp::HeadedRequestPort>,
    ) -> Self {
        let slot = Arc::new(OnceLock::new());
        let _ = slot.set(requests);
        self.headed_requests = Some(slot);
        self
    }

    /// Attach through the existing priority owner when the exact target's presence predicate
    /// is true. Without an injected port, priority bindings remain unsupported.
    ///
    /// The provider must capture its actual native registration before its first await and
    /// own occurrence retirement and emission fences, including re-registration of the same
    /// backend. The presence predicate is not registration identity. Retired acquired handles
    /// must return revoked Ready ownership for explicit caller close/join, never hidden cleanup
    /// inside cancellable acquisition. This injection does not enable bootstrap on a bound owner.
    pub fn with_priority_port(mut self, priority: Arc<dyn AcpSessionPort>) -> Self {
        self.priority = Some(priority);
        self
    }
}

#[async_trait]
impl AcpSessionPort for RoutedAcpSessionPort {
    async fn attach_acp_bootstrap(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<nexus_contracts::AcpBootstrapAttachment> {
        if (self.priority_binding)(&target.session_id) || self.pty.is_bound(&target.session_id) {
            return Err(AcpPortError::Unsupported);
        }
        let owned = self.headless.attach_acp_bootstrap(caller, target).await?;
        if (self.priority_binding)(&target.session_id) || self.pty.is_bound(&target.session_id) {
            owned.attachment.revoke();
        }
        Ok(owned)
    }
    async fn attach_acp(
        &self,
        caller: &Caller,
        target: &AcpSessionTarget,
    ) -> AcpPortResult<AcpAttachment> {
        // Priority presence includes pre-context windows: a missing/unsupported provider must
        // still block fallback. Dispatch once; provider errors never authorize another route.
        if (self.priority_binding)(&target.session_id) {
            let attachment = self
                .priority
                .as_ref()
                .ok_or(AcpPortError::Unsupported)?
                .attach_acp(caller, target)
                .await?;
            if !(self.priority_binding)(&target.session_id) {
                attachment.revoke();
            }
            // Ready owns cleanup even after known disappearance. Native occurrence replacement
            // (including disappearance/reappearance) remains the captured provider's fence.
            return Ok(attachment);
        }
        if let Some(input) = self.pty.capture_acp_input(&target.session_id) {
            let attachment = match input.attach_acp(target).await {
                // The binding's own lane is unsupported: the granted harness-neutral bridge may
                // serve it only when that exact registration opted in. Never a headless route.
                Err(AcpPortError::Unsupported) => {
                    let (Some(updates), Some(port)) = (
                        self.headed_updates.as_ref(),
                        self.pty.capture_headed_turns(&target.session_id),
                    ) else {
                        return Err(AcpPortError::Unsupported);
                    };
                    let requests = self
                        .headed_requests
                        .as_ref()
                        .and_then(|slot| slot.get().cloned());
                    let updates_src = super::headed_acp::HeadedUpdateSource::from_publisher(
                        updates,
                        &target.session_id.0,
                    );
                    let attachment = if self.internal_headed_dispatch {
                        super::headed_acp::attach_internal_with_requests(
                            port,
                            target,
                            updates_src,
                            requests,
                        )?
                    } else {
                        super::headed_acp::attach_with_requests(
                            port,
                            target,
                            updates_src,
                            requests,
                        )?
                    };
                    // Ownership has been acquired; retirement of this registration revokes it.
                    if self.internal_headed_dispatch {
                        input.own_internal_attachment(&attachment);
                    } else {
                        input.own_attachment(&attachment);
                    }
                    attachment
                }
                other => other?,
            };
            if (self.priority_binding)(&target.session_id) {
                attachment.revoke();
            }
            return Ok(attachment);
        }
        let attachment = self.headless.attach_acp(caller, target).await?;
        // A newly published higher-priority binding invalidates this captured acquisition; it
        // must not cause a second acquisition against the successor. Ready still owns cleanup.
        if (self.priority_binding)(&target.session_id) || self.pty.is_bound(&target.session_id) {
            attachment.revoke();
        }
        Ok(attachment)
    }
}
