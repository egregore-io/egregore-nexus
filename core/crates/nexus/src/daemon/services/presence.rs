//! Connection-owned presence support.
//!
//! Presence truth for daemon-owned harnesses is the live transport registry. The durable
//! `sessions.presence` and `agent_runtimes.presence` columns are materialized projections written
//! through [`PresenceWriter`]. Every effective online/offline transition emits one `agent.status`
//! fact after the store converges; [`WsSink`](crate::daemon::app::WsSink) orders those facts for
//! the Gateway's ephemeral `sys.agent.status` producer. CLI/MCP peers remain heartbeat-derived
//! because they have no daemon transport handle.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nexus_common::presence::presence_token;
use nexus_common::{now, NexusError};
use nexus_contracts::{EventSink, Presence, SessionId, WsEvent};
use nexus_identity::{RuntimeActivation, RuntimeActivationError, RuntimeActivationRequest};
use nexus_store::repos::{
    agent_runtimes::{
        ExactRuntimeStop, ExpectedRuntimeBinding, NewAgentRuntime, SelectedRuntimeActivation,
    },
    AgentRuntimes, Inbox, Sessions,
};
use nexus_store::types::{AgentRuntimeRow, SessionRow};
use nexus_store::Store;

use crate::daemon::model_reporting::{ModelPurgeError, ModelReporting};
use nexus_store::repos::sessions::SelectedIdentityPurge;

pub(crate) enum PresencePurgeOutcome {
    Legacy(Vec<nexus_store::repos::PurgedDeliveryObligation>),
    Managed(SelectedIdentityPurge),
}

pub(crate) enum PresencePurgeError {
    Legacy(NexusError),
    Managed(ModelPurgeError),
}

impl PresencePurgeError {
    pub(crate) fn into_nexus_error(self) -> NexusError {
        let error = match self {
            Self::Legacy(cause) => return cause,
            Self::Managed(error) => error,
        };
        // Keep the actual receipt/failure until this existing public-error boundary. Native
        // release may already have happened even when coordinator submission was rejected.
        let context = match error {
            ModelPurgeError::BeforeStore { cause } => format!("{cause}; purge rejected before identity store"),
            ModelPurgeError::Store { failure, settlement_error } => format!(
                "{}; identity purge commit state {:?}; settlement error: {:?}",
                failure.cause(), failure.commit_state(), settlement_error),
            ModelPurgeError::AfterStore { receipt, cause } => match receipt {
                SelectedIdentityPurge::Purged(receipt) => format!(
                    "{cause}; identity purge committed for {}; transport/settlement incomplete or uncertain",
                    receipt.session_id().0),
                SelectedIdentityPurge::SelectionChanged => format!(
                    "{cause}; identity purge selection changed; no deletion receipt"),
            },
            ModelPurgeError::OutcomeUnavailable { cause } => format!(
                "{cause}; identity purge outcome unavailable; deletion may have committed"),
        };
        NexusError::Store(context)
    }
}

/// In-memory transport dimensions that can make a daemon-owned session present.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TransportHandle {
    EventLoop,
    NativeForwarder(String),
    RawStream,
}

/// Daemon-local registry of live transport handles per session.
#[derive(Clone, Default)]
pub(crate) struct TransportRegistry {
    inner: Arc<Mutex<TransportInstances>>,
}

// Allocation identity distinguishes attachments even when their handle values are equal.
type TransportInstances = HashMap<SessionId, BTreeMap<TransportHandle, Arc<()>>>;

/// Immutable capture of attachment instances, shared cheaply by clones.
///
/// Captures keep their markers alive until dropped; the registry retains only current instances,
/// with no retired marker history. This is transport identity, not native-process ownership.
#[derive(Clone)]
pub(crate) struct TransportSnapshot {
    instances: Arc<TransportInstances>,
}

impl TransportRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Every attach creates a fresh instance, including replacement of an equal handle.
    pub(crate) fn attach(&self, session: &SessionId, handle: TransportHandle) {
        self.inner
            .lock()
            .expect("transport registry poisoned")
            .entry(session.clone())
            .or_default()
            .insert(handle, Arc::new(()));
    }

    /// Capture all current instances under the registry lock, before selecting stale candidates.
    pub(crate) fn snapshot(&self) -> TransportSnapshot {
        let inner = self.inner.lock().expect("transport registry poisoned");
        TransportSnapshot {
            instances: Arc::new(inner.clone()),
        }
    }

    /// Exact set equality, including captured absence and equal-handle replacement identity.
    pub(crate) fn matches_captured(
        &self,
        session: &SessionId,
        snapshot: &TransportSnapshot,
    ) -> bool {
        let inner = self.inner.lock().expect("transport registry poisoned");
        match (inner.get(session), snapshot.instances.get(session)) {
            (None, None) => true,
            (Some(current), Some(old)) => {
                current.len() == old.len()
                    && current.iter().all(|(key, value)| {
                        old.get(key)
                            .is_some_and(|captured| Arc::ptr_eq(value, captured))
                    })
            }
            _ => false,
        }
    }

    /// Remove only this session's instances that still match the capture by allocation identity.
    ///
    /// Returns true if any captured instance was removed, not whether the session became absent.
    /// Attachments added or replaced after capture survive, including equal-valued handles.
    pub(crate) fn detach_captured(
        &self,
        session: &SessionId,
        snapshot: &TransportSnapshot,
    ) -> bool {
        let Some(captured) = snapshot.instances.get(session) else {
            return false;
        };
        let mut inner = self.inner.lock().expect("transport registry poisoned");
        let Some(handles) = inner.get_mut(session) else {
            return false;
        };
        let before = handles.len();
        handles.retain(|handle, instance| {
            !captured
                .get(handle)
                .is_some_and(|old| Arc::ptr_eq(old, instance))
        });
        let removed = handles.len() != before;
        if handles.is_empty() {
            inner.remove(session);
        }
        removed
    }

    pub(crate) fn detach(&self, session: &SessionId, handle: &TransportHandle) {
        let mut inner = self.inner.lock().expect("transport registry poisoned");
        if let Some(handles) = inner.get_mut(session) {
            handles.remove(handle);
            if handles.is_empty() {
                inner.remove(session);
            }
        }
    }

    pub(crate) fn detach_all(&self, session: &SessionId) {
        self.inner
            .lock()
            .expect("transport registry poisoned")
            .remove(session);
    }

    pub(crate) fn is_present(&self, session: &SessionId) -> bool {
        self.inner
            .lock()
            .expect("transport registry poisoned")
            .get(session)
            .map(|handles| !handles.is_empty())
            .unwrap_or(false)
    }
}

/// Deterministic test seam for holding or faulting internal `recover_online_checked_under_transition`
/// boundaries (after DB reads/writes, before `AgentStatus::Online` publication).
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct CheckedRecoveryTestHook {
    /// `(entered, release)` fired after `find_by_session_id` and before any Online write/emit.
    pub before_write: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    /// `(entered, release)` fired after `sessions.set_presence(Online)` and before runtime/emit.
    pub after_session_write: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    /// Inject a partial-write store failure after `sessions.set_presence(Online)`.
    pub fail_runtime_write: bool,
    /// Inject a rollback failure during partial-write compensation.
    pub fail_compensation: bool,
}

/// Error returned by [`PresenceWriter::recover_online_checked_under_transition`].
#[derive(Debug)]
pub(crate) enum CheckedOnlineRecoveryError<E> {
    /// Exact witness/authorization check failed before Online publication (or after a verified
    /// clean compensation rollback with zero `Online` event emitted).
    WitnessLost(E),
    /// A storage failure occurred during recovery OR during rollback compensation.
    Store(NexusError),
}

/// Sole daemon-side writer for materialized harness presence columns.
#[derive(Clone)]
pub(crate) struct PresenceWriter {
    store: Arc<Store>,
    events: Arc<dyn EventSink>,
    registry: TransportRegistry,
    model_reporting: Option<Arc<ModelReporting>>,
    /// One-way shutdown fence that blocks background dead-harness and stale-presence writers
    /// from erasing live recovery witnesses before the shutdown revive snapshot is captured.
    background_offline_fenced: Arc<AtomicBool>,
    #[cfg(test)]
    checked_recovery_hook: Arc<std::sync::Mutex<Option<CheckedRecoveryTestHook>>>,
}

/// Short-lived admission for managed identity binding and its online projection.
///
/// Private fields tie the guard to the writer that acquired it: callers cannot supply another
/// Store's guard or recursively acquire presence when materializing the admitted binding.
pub(crate) struct PresenceBindingTransition<'a> {
    writer: &'a PresenceWriter,
    transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
}

enum OnlineLifecyclePolicy {
    Strict,
    ResumeBestEffort,
}

// Owned scalar witnesses, never reports/output or a serializable/debuggable observer payload.
// Timestamp equality detects change (including None -> Some), not age or wall-clock ordering.
#[derive(PartialEq)]
struct BootSessionBinding {
    session_id: SessionId,
    kind: String,
    harness: Option<String>,
    agent_id: Option<String>,
    client_key: Option<String>,
    created_at: i64,
    last_heartbeat: Option<i64>,
    presence: Option<String>,
    transport: Option<String>,
    native_session_id: Option<String>,
}

impl BootSessionBinding {
    fn from_row(row: SessionRow) -> Self {
        Self {
            session_id: row.session_id,
            kind: row.kind,
            harness: row.agent,
            agent_id: row.agent_id,
            client_key: row.client_key,
            created_at: row.created_at,
            last_heartbeat: row.last_heartbeat,
            presence: row.presence,
            transport: row.transport,
            native_session_id: row.harness_session_id,
        }
    }
}

#[derive(PartialEq)]
struct BootRuntimeBinding {
    runtime_id: String,
    agent_id: String,
    started_at: i64,
    last_heartbeat: Option<i64>,
    presence: Option<String>,
    active: bool,
    stopped_at: Option<i64>,
    observer: Option<String>,
}

impl BootRuntimeBinding {
    fn from_row(row: AgentRuntimeRow) -> Self {
        Self {
            runtime_id: row.runtime_id,
            agent_id: row.agent_id,
            started_at: row.started_at,
            last_heartbeat: row.last_heartbeat,
            presence: row.presence,
            active: row.active,
            stopped_at: row.stopped_at,
            observer: row.model_observer_token,
        }
    }
}

pub(crate) struct BootPresumeDeadSelection {
    candidates: Vec<(BootSessionBinding, Option<BootRuntimeBinding>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnlineRecoveryPolicy {
    /// Passive heartbeat refresh: refresh `last_heartbeat` while preserving both
    /// `not_responding` and `needs_setup`.
    PassiveRefresh,
    /// Boot transport adoption: clear `not_responding` -> `online` (adopted transport passed
    /// health verification), while preserving `needs_setup` until setup-screen verification.
    AdoptPreserveSetup,
    /// Explicit recovery / launch / resume: clear both `not_responding` and `needs_setup` -> `online`.
    ExplicitRecovery,
}

impl PresenceBindingTransition<'_> {
    pub(crate) async fn materialize_online(&self, session: &SessionId) -> Result<(), NexusError> {
        self.writer
            .materialize_online_under_transition(
                session,
                &self.transition,
                OnlineLifecyclePolicy::Strict,
                OnlineRecoveryPolicy::ExplicitRecovery,
            )
            .await
    }
}

impl PresenceWriter {
    /// Immutable configured ownership decides the route, never readiness or an error fallback.
    /// Caller retains this same Store's presence guard from original authorized selection.
    pub(crate) async fn purge_selected(
        &self,
        selected: SessionRow,
        agent: Option<String>,
        transition: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<PresencePurgeOutcome, PresencePurgeError> {
        match &self.model_reporting {
            Some(reporting) => reporting
                .purge(selected, agent, transition)
                .await
                .map(PresencePurgeOutcome::Managed)
                .map_err(PresencePurgeError::Managed),
            None => {
                // Standalone compatibility keeps legacy fallback identity selection, not the
                // managed captured-agent contract. No receipt is fabricated for this route.
                let _transition = transition;
                Sessions::new(&self.store)
                    .purge_selected_with_settlement(&selected)
                    .await
                    .map(PresencePurgeOutcome::Legacy)
                    .map_err(PresencePurgeError::Legacy)
            }
        }
    }

    /// The immutable managed/unmanaged choice is not a readiness fallback. Coordinator retention
    /// acquires its own same-store presence guard and tracks only the runtime deletion stage.
    pub(crate) async fn reap_runtime_retention(&self, cutoff: i64) -> Result<u64, NexusError> {
        match &self.model_reporting {
            Some(reporting) => reporting.reap_retention(cutoff).await,
            None => {
                AgentRuntimes::new(&self.store)
                    .reap_retention_unmanaged(cutoff)
                    .await
            }
        }
    }

    pub(crate) fn new(
        store: Arc<Store>,
        events: Arc<dyn EventSink>,
        registry: TransportRegistry,
    ) -> Self {
        Self {
            store,
            events,
            registry,
            model_reporting: None,
            background_offline_fenced: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            checked_recovery_hook: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_checked_recovery_hook_for_test(&self, hook: Option<CheckedRecoveryTestHook>) {
        *self.checked_recovery_hook.lock().unwrap() = hook;
    }

    pub(crate) fn is_background_offline_fenced(&self) -> bool {
        self.background_offline_fenced.load(Ordering::Acquire)
    }

    /// Synchronously publish the shutdown fence so background dead-harness and stale-presence
    /// writers stop admitting new offline transitions even before shutdown crosses `write_lock`.
    pub(crate) fn fence_background_offline_writers_now(&self) {
        self.background_offline_fenced
            .store(true, Ordering::Release);
    }

    /// Fence background dead-harness and stale-presence writers for daemon shutdown.
    ///
    /// Publishes the atomic fence immediately, then acquires `lock_presence_transition()` to wait
    /// for any already-admitted managed offline or stale-reconciliation task to settle before
    /// returning.
    pub(crate) async fn freeze_background_offline_writers(&self) {
        self.fence_background_offline_writers_now();
        let _transition = self.store.lock_presence_transition().await;
    }

    /// Production wiring shares the boot-owned coordinator. The unmanaged constructor does not
    /// initialize observers or silently acquire background lifecycle ownership.
    pub(crate) fn with_model_reporting(mut self, reporting: Arc<ModelReporting>) -> Self {
        self.model_reporting = Some(reporting);
        self
    }

    pub(crate) fn registry(&self) -> TransportRegistry {
        self.registry.clone()
    }

    pub(crate) async fn binding_transition(&self) -> PresenceBindingTransition<'_> {
        PresenceBindingTransition {
            writer: self,
            transition: Arc::new(self.store.lock_presence_transition().await),
        }
    }

    pub(crate) async fn mark_transport_present(
        &self,
        session: &SessionId,
        handle: TransportHandle,
    ) -> Result<(), NexusError> {
        let transition = Arc::new(self.store.lock_presence_transition().await);
        self.registry.attach(session, handle);
        self.materialize_online_under_transition(
            session,
            &transition,
            OnlineLifecyclePolicy::Strict,
            OnlineRecoveryPolicy::AdoptPreserveSetup,
        )
        .await
    }

    pub(crate) async fn materialize_online(&self, session: &SessionId) -> Result<(), NexusError> {
        let transition = Arc::new(self.store.lock_presence_transition().await);
        self.materialize_online_under_transition(
            session,
            &transition,
            OnlineLifecyclePolicy::Strict,
            OnlineRecoveryPolicy::PassiveRefresh,
        )
        .await
    }

    /// Explicitly recover a session (including from `not_responding` / `needs_setup`) back to
    /// `online` after a verified recovery/resume and input-health check.
    pub(crate) async fn recover_online(&self, session: &SessionId) -> Result<(), NexusError> {
        let transition = Arc::new(self.store.lock_presence_transition().await);
        self.recover_online_under_transition(session, &transition)
            .await
    }

    /// Same-writer explicit recovery while the caller already holds `lock_presence_transition()`.
    pub(crate) async fn recover_online_under_transition(
        &self,
        session: &SessionId,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<(), NexusError> {
        self.materialize_online_under_transition(
            session,
            transition,
            OnlineLifecyclePolicy::Strict,
            OnlineRecoveryPolicy::ExplicitRecovery,
        )
        .await
    }

    /// Compensate a partial `Online` write while STILL holding the same presence-transition guard.
    /// Routes through `ModelReporting::materialize_offline_under_shared_transition` when managed
    /// model reporting is wired so observer closure, lane-serialized stop, `lane.confirmed` reset,
    /// and canonical stopped-runtime projection stay coherent without reacquiring the guard.
    /// Never drops `transition` and never swallows errors.
    async fn compensate_partial_online_under_transition(
        &self,
        session: &SessionId,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<(), NexusError> {
        #[cfg(test)]
        {
            let fail = self
                .checked_recovery_hook
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|h| h.fail_compensation);
            if fail {
                return Err(NexusError::Store(
                    "injected compensation failure after partial Online write".into(),
                ));
            }
        }
        if let Some(reporting) = &self.model_reporting {
            return reporting
                .materialize_offline_under_shared_transition(
                    self.clone(),
                    session.clone(),
                    Arc::clone(transition),
                )
                .await;
        }
        let changed = self.prepare_offline(session).await?;
        AgentRuntimes::new(&self.store).stop(&session.0).await?;
        self.finish_offline(session, changed).await
    }

    /// Witness-checked explicit recovery under an already-held presence transition guard.
    ///
    /// Revalidates `check_witness` across EVERY internal await before any `Online` write or
    /// `WsEvent::AgentStatus(Online)` emission. If witness is lost or a partial DB error occurs
    /// after writing `Online`, runs explicit rollback compensation under the SAME guard and
    /// surfaces any compensation error (never discarded with `let _`).
    pub(crate) async fn recover_online_checked_under_transition<E>(
        &self,
        session: &SessionId,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        check_witness: &(dyn Fn() -> Result<(), E> + Send + Sync),
    ) -> Result<(), CheckedOnlineRecoveryError<E>> {
        if let Err(lost) = check_witness() {
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        let sessions = Sessions::new(&self.store);
        let before = sessions
            .find_by_session_id(session)
            .await
            .map_err(CheckedOnlineRecoveryError::Store)?;

        #[cfg(test)]
        {
            let before_write = self
                .checked_recovery_hook
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|h| h.before_write.clone());
            if let Some((entered, release)) = before_write {
                entered.notify_waiters();
                release.notified().await;
            }
        }

        if let Err(lost) = check_witness() {
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        let presence = match before.as_ref().and_then(|row| row.presence.as_deref()) {
            Some("busy") => Presence::Busy,
            _ => Presence::Online,
        };
        let needs_presence_change = before
            .as_ref()
            .is_some_and(|row| row.presence.as_deref() != Some(presence_token(presence)));
        let before_was_agent = before.as_ref().is_some_and(SessionRow::is_agent);
        let before_paused = before.as_ref().is_some_and(|row| row.paused);

        sessions
            .touch_heartbeat(session)
            .await
            .map_err(CheckedOnlineRecoveryError::Store)?;

        if let Err(lost) = check_witness() {
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        let mut wrote_online = false;
        if needs_presence_change {
            if let Err(err) = sessions.set_presence(session, presence).await {
                if let Err(comp_err) = self
                    .compensate_partial_online_under_transition(session, transition)
                    .await
                {
                    return Err(CheckedOnlineRecoveryError::Store(NexusError::Store(
                        format!(
                            "online recovery failed ({err}) and offline compensation failed ({comp_err})"
                        ),
                    )));
                }
                return Err(CheckedOnlineRecoveryError::Store(err));
            }
            wrote_online = true;
        }

        #[cfg(test)]
        {
            let after_session_write = self
                .checked_recovery_hook
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|h| h.after_session_write.clone());
            if let Some((entered, release)) = after_session_write {
                entered.notify_waiters();
                release.notified().await;
            }
        }

        if let Err(lost) = check_witness() {
            if wrote_online {
                if let Err(comp_err) = self
                    .compensate_partial_online_under_transition(session, transition)
                    .await
                {
                    return Err(CheckedOnlineRecoveryError::Store(comp_err));
                }
            }
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        let runtimes = AgentRuntimes::new(&self.store);
        let runtime_lookup = runtimes.find_by_runtime_id(&session.0).await;
        let runtime = match runtime_lookup {
            Ok(rt) => rt,
            Err(err) => {
                if wrote_online {
                    if let Err(comp_err) = self
                        .compensate_partial_online_under_transition(session, transition)
                        .await
                    {
                        return Err(CheckedOnlineRecoveryError::Store(NexusError::Store(
                            format!(
                                "runtime lookup failed ({err}) and offline compensation failed ({comp_err})"
                            ),
                        )));
                    }
                }
                return Err(CheckedOnlineRecoveryError::Store(err));
            }
        };

        let activation_request =
            Self::build_runtime_activation_request(session, runtime, before.as_ref(), presence);
        if let Some(request) = activation_request {
            if let Err(lost) = check_witness() {
                if wrote_online {
                    if let Err(comp_err) = self
                        .compensate_partial_online_under_transition(session, transition)
                        .await
                    {
                        return Err(CheckedOnlineRecoveryError::Store(comp_err));
                    }
                }
                return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
            }

            #[cfg(test)]
            let injected_runtime_err: Option<NexusError> = {
                let fail = self
                    .checked_recovery_hook
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|h| h.fail_runtime_write);
                fail.then(|| {
                    NexusError::Store("injected runtime activation failure after Online write".into())
                })
            };
            #[cfg(not(test))]
            let injected_runtime_err: Option<NexusError> = None;

            let activate_res = match injected_runtime_err {
                Some(err) => Err(err),
                None => self.apply_runtime_activation(request, transition).await,
            };
            if let Err(err) = activate_res {
                if wrote_online {
                    if let Err(comp_err) = self
                        .compensate_partial_online_under_transition(session, transition)
                        .await
                    {
                        return Err(CheckedOnlineRecoveryError::Store(NexusError::Store(
                            format!(
                                "runtime activation failed ({err}) and offline compensation failed ({comp_err})"
                            ),
                        )));
                    }
                }
                return Err(CheckedOnlineRecoveryError::Store(err));
            }

            if let Err(lost) = check_witness() {
                if let Err(comp_err) = self
                    .compensate_partial_online_under_transition(session, transition)
                    .await
                {
                    return Err(CheckedOnlineRecoveryError::Store(comp_err));
                }
                return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
            }

            if let Err(err) = runtimes.set_presence(&session.0, presence).await {
                if let Err(comp_err) = self
                    .compensate_partial_online_under_transition(session, transition)
                    .await
                {
                    return Err(CheckedOnlineRecoveryError::Store(NexusError::Store(
                        format!(
                            "runtime presence update failed ({err}) and offline compensation failed ({comp_err})"
                        ),
                    )));
                }
                return Err(CheckedOnlineRecoveryError::Store(err));
            }
            wrote_online = true;
        }

        // Final synchronous witness check immediately before emitting WsEvent::AgentStatus::Online.
        if let Err(lost) = check_witness() {
            if wrote_online {
                if let Err(comp_err) = self
                    .compensate_partial_online_under_transition(session, transition)
                    .await
                {
                    return Err(CheckedOnlineRecoveryError::Store(comp_err));
                }
            }
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        if needs_presence_change && before_was_agent {
            self.events
                .emit(WsEvent::AgentStatus {
                    session_id: session.clone(),
                    presence,
                    paused: before_paused,
                })
                .await;
        }

        // Post-emit witness check before releasing control to dispatch activation.
        if let Err(lost) = check_witness() {
            if let Err(comp_err) = self
                .compensate_partial_online_under_transition(session, transition)
                .await
            {
                return Err(CheckedOnlineRecoveryError::Store(comp_err));
            }
            return Err(CheckedOnlineRecoveryError::WitnessLost(lost));
        }

        Ok(())
    }

    /// Resume alone permits Session lifecycle telemetry failure after its required UPDATE.
    /// Activation, runtime presence, and status-read errors still stop the caller's wakeable tail.
    pub(crate) async fn materialize_online_for_resume(
        &self,
        session: &SessionId,
    ) -> Result<(), NexusError> {
        let transition = Arc::new(self.store.lock_presence_transition().await);
        self.materialize_online_under_transition(
            session,
            &transition,
            OnlineLifecyclePolicy::ResumeBestEffort,
            OnlineRecoveryPolicy::ExplicitRecovery,
        )
        .await
    }

    /// Mark an agent session `not_responding` across compatibility sessions and durable runtimes,
    /// keeping heartbeat fresh so downstream readers never collapse it to `offline`, and emit an
    /// ordered `WsEvent::AgentStatus` transition when the state changes.
    pub(crate) async fn materialize_not_responding(
        &self,
        session: &SessionId,
    ) -> Result<(), NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        let sessions = Sessions::new(&self.store);
        let before = sessions.find_by_session_id(session).await?;
        let changed = before.as_ref().is_some_and(|row| {
            row.presence.as_deref() != Some(presence_token(Presence::NotResponding))
        });
        sessions.touch_heartbeat(session).await?;
        if changed {
            sessions
                .set_presence(session, Presence::NotResponding)
                .await?;
        }
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes
                .set_presence(&session.0, Presence::NotResponding)
                .await?;
        }
        if changed {
            self.emit_status(session, Presence::NotResponding).await?;
        }
        Ok(())
    }

    // Every caller acquires this writer's Store guard before attachment/binding/materialization.
    // Neither the Arc nor the guard type proves Store provenance; these private callers do.
    async fn materialize_online_under_transition(
        &self,
        session: &SessionId,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
        lifecycle_policy: OnlineLifecyclePolicy,
        recovery_policy: OnlineRecoveryPolicy,
    ) -> Result<(), NexusError> {
        let sessions = Sessions::new(&self.store);
        let before = sessions.find_by_session_id(session).await?;
        let preserved_degraded =
            before
                .as_ref()
                .and_then(|row| match (recovery_policy, row.presence.as_deref()) {
                    (OnlineRecoveryPolicy::PassiveRefresh, Some("not_responding")) => {
                        Some(Presence::NotResponding)
                    }
                    (
                        OnlineRecoveryPolicy::PassiveRefresh
                        | OnlineRecoveryPolicy::AdoptPreserveSetup,
                        Some("needs_setup"),
                    ) => Some(Presence::NeedsSetup),
                    (
                        OnlineRecoveryPolicy::PassiveRefresh
                        | OnlineRecoveryPolicy::AdoptPreserveSetup,
                        Some("quota_exhausted"),
                    ) => Some(Presence::QuotaExhausted),
                    _ => None,
                });
        if let Some(degraded) = preserved_degraded {
            // Keep heartbeat fresh while preserving the degraded state (T-546 / T-547).
            sessions.touch_heartbeat(session).await?;
            let runtimes = AgentRuntimes::new(&self.store);
            if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
                runtimes.set_presence(&session.0, degraded).await?;
            }
            return Ok(());
        }
        let presence = match (
            &lifecycle_policy,
            before.as_ref().and_then(|row| row.presence.as_deref()),
        ) {
            (OnlineLifecyclePolicy::Strict, Some("busy")) => Presence::Busy,
            _ => Presence::Online,
        };
        sessions.touch_heartbeat(session).await?;
        if before
            .as_ref()
            .is_some_and(|row| row.presence.as_deref() != Some(presence_token(presence)))
        {
            match lifecycle_policy {
                OnlineLifecyclePolicy::Strict => sessions.set_presence(session, presence).await?,
                OnlineLifecyclePolicy::ResumeBestEffort => {
                    sessions
                        .set_presence_with_best_effort_lifecycle(session, presence)
                        .await?
                }
            }
        }
        let runtimes = AgentRuntimes::new(&self.store);
        let existing_runtime = runtimes.find_by_runtime_id(&session.0).await?;
        if let Some(request) = Self::build_runtime_activation_request(
            session,
            existing_runtime,
            before.as_ref(),
            presence,
        ) {
            self.apply_runtime_activation(request, transition).await?;
            runtimes.set_presence(&session.0, presence).await?;
        }
        if before
            .as_ref()
            .is_some_and(|row| row.presence.as_deref() != Some(presence_token(presence)))
        {
            self.emit_status(session, presence).await?;
        }
        Ok(())
    }

    /// Transition a live session and its runtime to `needs_setup` with a fresh heartbeat and
    /// emit `WsEvent::AgentStatus` when the presence actually changes. Returns `true` if the
    /// transition took effect (was not already `needs_setup` or `offline`).
    pub(crate) async fn set_needs_setup(&self, session: &SessionId) -> Result<bool, NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(false);
        }
        let sessions = Sessions::new(&self.store);
        let Some(before) = sessions.find_by_session_id(session).await? else {
            return Ok(false);
        };
        if before.presence.as_deref() == Some("offline")
            || before.presence.as_deref() == Some("needs_setup")
        {
            return Ok(false);
        }
        sessions.touch_heartbeat(session).await?;
        sessions.set_presence(session, Presence::NeedsSetup).await?;
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes
                .set_presence(&session.0, Presence::NeedsSetup)
                .await?;
        }
        self.emit_status(session, Presence::NeedsSetup).await?;
        Ok(true)
    }

    /// Clear `needs_setup -> online` with a fresh heartbeat and emit `WsEvent::AgentStatus`.
    /// Only transitions rows currently in `needs_setup` (never clobbers `offline`, `busy`, or
    /// `not_responding`). Returns `true` when the transition took effect.
    pub(crate) async fn clear_needs_setup(&self, session: &SessionId) -> Result<bool, NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(false);
        }
        let sessions = Sessions::new(&self.store);
        let Some(before) = sessions.find_by_session_id(session).await? else {
            return Ok(false);
        };
        if before.presence.as_deref() != Some("needs_setup") {
            return Ok(false);
        }
        sessions.set_presence(session, Presence::Online).await?;
        sessions.touch_heartbeat(session).await?;
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes.set_presence(&session.0, Presence::Online).await?;
        }
        self.emit_status(session, Presence::Online).await?;
        Ok(true)
    }

    /// Transition a live session and its runtime to `quota_exhausted` (never `busy`) with a fresh
    /// heartbeat and emit `WsEvent::AgentStatus` when the presence actually changes. Never
    /// clobbers `offline` or `needs_setup`. Returns `true` when the transition took effect.
    pub(crate) async fn set_quota_exhausted(&self, session: &SessionId) -> Result<bool, NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(false);
        }
        let sessions = Sessions::new(&self.store);
        let Some(before) = sessions.find_by_session_id(session).await? else {
            return Ok(false);
        };
        if matches!(
            before.presence.as_deref(),
            Some("offline") | Some("needs_setup") | Some("quota_exhausted")
        ) {
            return Ok(false);
        }
        sessions.touch_heartbeat(session).await?;
        sessions
            .set_presence(session, Presence::QuotaExhausted)
            .await?;
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes
                .set_presence(&session.0, Presence::QuotaExhausted)
                .await?;
        }
        self.emit_status(session, Presence::QuotaExhausted).await?;
        Ok(true)
    }

    /// Clear `quota_exhausted -> online` with a fresh heartbeat and emit `WsEvent::AgentStatus`.
    /// Only transitions rows currently in `quota_exhausted` (never clobbers `offline`, `busy`,
    /// `needs_setup`, or `not_responding`). Returns `true` when the transition took effect.
    pub(crate) async fn clear_quota_exhausted(
        &self,
        session: &SessionId,
    ) -> Result<bool, NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(false);
        }
        let sessions = Sessions::new(&self.store);
        let Some(before) = sessions.find_by_session_id(session).await? else {
            return Ok(false);
        };
        if before.presence.as_deref() != Some("quota_exhausted") {
            return Ok(false);
        }
        sessions.set_presence(session, Presence::Online).await?;
        sessions.touch_heartbeat(session).await?;
        let runtimes = AgentRuntimes::new(&self.store);
        if runtimes.find_by_runtime_id(&session.0).await?.is_some() {
            runtimes.set_presence(&session.0, Presence::Online).await?;
        }
        self.emit_status(session, Presence::Online).await?;
        Ok(true)
    }

    /// Refresh a verified caller and restore an offline, non-paused row to online.
    ///
    /// Unlike daemon-owned transport attachment, authenticated CLI/MCP activity must respect an
    /// explicit pause and must not silently clear `not_responding` / `needs_setup`. Runtime
    /// liveness is refreshed only for a non-paused, non-degraded caller, while a fleet fact is
    /// emitted only when the compatibility session actually transitions back online.
    pub(crate) async fn restore_online_on_activity(
        &self,
        session: &SessionId,
    ) -> Result<(), NexusError> {
        let transition = Arc::new(self.store.lock_presence_transition().await);
        let sessions = Sessions::new(&self.store);
        let before = sessions.find_by_session_id(session).await?;
        sessions.touch_heartbeat(session).await?;
        if before.as_ref().is_some_and(|row| {
            matches!(
                row.presence.as_deref(),
                Some("not_responding") | Some("needs_setup") | Some("quota_exhausted")
            )
        }) {
            return Ok(());
        }
        let paused = before.as_ref().is_some_and(|row| row.paused);
        let changed = sessions.restore_online_on_activity(session).await?;
        let runtimes = AgentRuntimes::new(&self.store);
        if !paused {
            let existing_runtime = runtimes.find_by_runtime_id(&session.0).await?;
            if let Some(request) = Self::build_runtime_activation_request(
                session,
                existing_runtime,
                before.as_ref(),
                Presence::Online,
            ) {
                self.apply_runtime_activation(request, &transition).await?;
                runtimes.mark_live(&session.0).await?;
            }
        }
        if changed {
            self.emit_status(session, Presence::Online).await?;
        }
        Ok(())
    }

    fn build_runtime_activation_request(
        session: &SessionId,
        existing_runtime: Option<AgentRuntimeRow>,
        before: Option<&SessionRow>,
        presence: Presence,
    ) -> Option<RuntimeActivationRequest> {
        if let Some(runtime) = existing_runtime {
            return Some(RuntimeActivationRequest::ActivateExisting {
                runtime_id: session.clone(),
                agent_id: runtime.agent_id.into(),
            });
        }
        let row = before.filter(|row| row.is_agent())?;
        let agent_id = row
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())?;
        Some(RuntimeActivationRequest::CreateActive(NewAgentRuntime {
            runtime_id: session.0.clone(),
            agent_id: agent_id.to_owned(),
            harness: row.agent.clone().unwrap_or_else(|| "unknown".into()),
            cwd: row.cwd.clone(),
            transport: row.transport.clone(),
            presence: Some(presence_token(presence).into()),
            active: true,
        }))
    }

    // Called only with this writer's lease and the exact selection captured by its runtime read.
    // Delegation retains the lease through cancellation, not the preceding Session writes or
    // this caller's post-activation tail. No veto is permission to repair/roll back those writes.
    async fn apply_runtime_activation(
        &self,
        request: RuntimeActivationRequest,
        transition: &Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<(), NexusError> {
        let Some(reporting) = &self.model_reporting else {
            return match request {
                RuntimeActivationRequest::ActivateExisting { runtime_id, .. } => {
                    AgentRuntimes::new(&self.store)
                        .set_active(&runtime_id.0, true)
                        .await
                }
                RuntimeActivationRequest::CreateActive(runtime) => AgentRuntimes::new(&self.store)
                    .create(runtime)
                    .await
                    .map(|_| ()),
            };
        };
        let result = reporting
            .activate_runtime(request, transition.clone())
            .await;
        let context = match result {
            Ok(SelectedRuntimeActivation::Applied(_)) => return Ok(()),
            Ok(SelectedRuntimeActivation::SelectionChanged) => {
                "runtime activation selection changed".into()
            }
            Err(RuntimeActivationError::RejectedBeforeStore { cause }) => {
                format!("{cause}; activation rejected before store")
            }
            Err(RuntimeActivationError::Store {
                failure,
                settlement_error,
            }) => {
                let mut context = format!(
                    "{failure}; activation store outcome {:?}",
                    failure.commit_state()
                );
                if let Some(error) = settlement_error {
                    context.push_str(&format!("; activation settlement failed: {error}"));
                }
                context
            }
            Err(RuntimeActivationError::AfterStore { receipt, cause }) => {
                format!("{cause}; activation store receipt {receipt:?}")
            }
            Err(RuntimeActivationError::OutcomeUnavailable { cause }) => {
                format!("{cause}; activation store outcome unavailable")
            }
        };
        Err(NexusError::Store(format!("{context}; partial presence transition: Session heartbeat/conditional presence writes may already have committed")))
    }

    pub(crate) async fn mark_transport_offline(
        &self,
        session: &SessionId,
    ) -> Result<(), NexusError> {
        crate::daemon::quota_exhausted::clear_tracked_only(session);
        self.registry.detach_all(session);
        self.materialize_offline(session).await
    }

    pub(crate) async fn project_delivery_settlements(&self, session: &SessionId) {
        let inbox = Inbox::new(&self.store);
        if let Ok(effects) = inbox.gateway_delivery_effects_for_recipient(session).await {
            for effect in effects {
                self.events.project(effect.clone()).await;
                let _ = inbox.discard_projected_delivery_effect(&effect).await;
            }
        }
    }

    /// Materialize a definitely dead harness and fail closed any turn it owned at process exit.
    pub(crate) async fn mark_dead_harness_offline(
        &self,
        session: &SessionId,
    ) -> Result<(), NexusError> {
        let transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(());
        }
        let changed = Inbox::new(&self.store)
            .mark_recipient_injecting_outcome_unknown(
                session,
                "delivery outcome unknown because the harness exited during injection",
            )
            .await?;
        if changed > 0 {
            self.project_delivery_settlements(session).await;
        }
        if self.is_background_offline_fenced() {
            return Ok(());
        }
        self.registry.detach_all(session);
        self.materialize_offline_under_transition(session, transition)
            .await
    }

    pub(crate) async fn materialize_offline(&self, session: &SessionId) -> Result<(), NexusError> {
        let transition = self.store.lock_presence_transition().await;
        self.materialize_offline_under_transition(session, transition)
            .await
    }

    // Only same-writer callers supply this owned guard. Managed settlement retains it on
    // cancellation; unmanaged materialization retains it across store awaits and fact emission.
    async fn materialize_offline_under_transition(
        &self,
        session: &SessionId,
        transition: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(), NexusError> {
        if let Some(reporting) = &self.model_reporting {
            return reporting
                .materialize_offline(self.clone(), session.clone(), transition)
                .await;
        }
        let _transition = transition;
        let changed = self.prepare_offline(session).await?;
        AgentRuntimes::new(&self.store).stop(&session.0).await?;
        self.finish_offline(session, changed).await
    }

    /// Freeze pre-ingress membership after directory reconstruction. The existing presence
    /// guard makes managed session/runtime reads coherent; direct repository writers are not
    /// given a new serialization contract. No guard survives into readiness publication.
    pub(crate) async fn capture_boot_presume_dead(
        &self,
    ) -> Result<BootPresumeDeadSelection, NexusError> {
        let _transition = self.store.lock_presence_transition().await;
        let mut candidates = Vec::new();
        for row in Sessions::new(&self.store).list_all().await? {
            if !row.is_agent()
                || !matches!(
                    row.presence.as_deref(),
                    Some("online")
                        | Some("busy")
                        | Some("needs_setup")
                        | Some("not_responding")
                        | Some("quota_exhausted")
                )
            {
                continue;
            }
            let runtime = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&row.session_id.0)
                .await?
                .map(BootRuntimeBinding::from_row);
            candidates.push((BootSessionBinding::from_row(row), runtime));
        }
        Ok(BootPresumeDeadSelection { candidates })
    }

    /// Revalidate each frozen candidate BEFORE offline admission, which closes observers
    /// synchronously. Presence admission is per candidate, not a pass-wide ingress barrier.
    pub(crate) async fn reconcile_boot_presume_dead(
        &self,
        selection: BootPresumeDeadSelection,
    ) -> Result<(), NexusError> {
        for (selected, runtime) in selection.candidates {
            let transition = self.store.lock_presence_transition().await;
            let Some(current) = Sessions::new(&self.store)
                .find_by_session_id(&selected.session_id)
                .await?
            else {
                continue;
            };
            if !current.is_agent()
                || !matches!(
                    current.presence.as_deref(),
                    Some("online")
                        | Some("busy")
                        | Some("needs_setup")
                        | Some("not_responding")
                        | Some("quota_exhausted")
                )
                || BootSessionBinding::from_row(current) != selected
            {
                continue;
            }
            let current_runtime = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&selected.session_id.0)
                .await?
                .map(BootRuntimeBinding::from_row);
            if current_runtime != runtime || self.registry.is_present(&selected.session_id) {
                continue;
            }
            // No detach: the admitted registry is absent. Never call mark_transport_offline,
            // which detaches unconditionally before acquiring its own presence guard.
            self.materialize_offline_under_transition(&selected.session_id, transition)
                .await?;
        }
        Ok(())
    }

    /// Runtime-only convergence shares the attachment/offline guard. Managed settlement owns
    /// that guard even if this caller is cancelled; unmanaged writers retain the repo fallback.
    pub(crate) async fn stop_stale_runtimes(
        &self,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<(), NexusError> {
        let transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(());
        }
        if let Some(reporting) = &self.model_reporting {
            return reporting
                .stop_stale_runtimes(now_ms, ttl_ms, transition)
                .await;
        }
        AgentRuntimes::new(&self.store)
            .stop_stale(now_ms, ttl_ms)
            .await
    }

    /// One immutable attachment capture covers compatibility selection and runtime-only cleanup.
    /// Managed writers share presence admission; direct repository writers still require the two
    /// independent transaction-local checks and can cause an explicitly partial transition.
    pub(crate) async fn reconcile_stale_presence(
        &self,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<(), NexusError> {
        if self.is_background_offline_fenced() {
            return Ok(());
        }
        let snapshot = self.registry.snapshot();
        let sessions = Sessions::new(&self.store);
        let runtimes = AgentRuntimes::new(&self.store);
        let mut selected = Vec::new();
        for row in sessions.stale_online_rows(now_ms, ttl_ms).await? {
            let expected_runtime = runtimes
                .find_by_runtime_id(&row.session_id.0)
                .await?
                .map(|row| row.agent_id);
            selected.push((row, expected_runtime));
        }
        // The trailing phase is runtime-only: never retry a compatibility candidate that skipped
        // due to refresh/rebinding or confirmed false CAS using a newly selected runtime owner.
        let compatibility_ids: HashSet<_> = selected
            .iter()
            .map(|(row, _)| row.session_id.clone())
            .collect();
        for (row, expected_runtime) in selected {
            let transition = self.store.lock_presence_transition().await;
            if self.is_background_offline_fenced() {
                return Ok(());
            }
            if !self.registry.matches_captured(&row.session_id, &snapshot)
                || !self
                    .stale_selection_matches(&row, expected_runtime.as_deref(), now_ms, ttl_ms)
                    .await?
            {
                continue;
            }
            if self.is_background_offline_fenced() {
                return Ok(());
            }
            if let Some(reporting) = &self.model_reporting {
                reporting
                    .stop_stale_session(
                        self.clone(),
                        row,
                        expected_runtime,
                        snapshot.clone(),
                        now_ms,
                        ttl_ms,
                        transition,
                    )
                    .await?;
            } else {
                // Unmanaged compatibility writers have no observer task ownership.
                if sessions
                    .set_offline_if_stale_selected(
                        &row.session_id,
                        row.agent_id.as_deref(),
                        now_ms,
                        ttl_ms,
                    )
                    .await
                    .map_err(|error| {
                        NexusError::Internal(format!(
                            "partial stale transition: session write may have committed: {error}"
                        ))
                    })?
                {
                    let expected = expected_runtime.as_deref().map_or(
                        ExpectedRuntimeBinding::Missing,
                        ExpectedRuntimeBinding::Agent,
                    );
                    let stopped = runtimes.stop_if_binding_matches(&row.session_id.0, expected).await
                        .map_err(|error| NexusError::Internal(format!("partial stale transition: session committed; runtime stop failed: {error}")))?;
                    if stopped == ExactRuntimeStop::BindingChanged {
                        return Err(NexusError::Internal(
                            "partial stale transition: session committed; runtime binding changed"
                                .into(),
                        ));
                    }
                    self.registry.detach_captured(&row.session_id, &snapshot);
                    self.finish_offline(&row.session_id, true).await?;
                }
            }
        }
        let transition = self.store.lock_presence_transition().await;
        if self.is_background_offline_fenced() {
            return Ok(());
        }
        if let Some(reporting) = &self.model_reporting {
            reporting
                .stop_stale_runtimes_captured(
                    now_ms,
                    ttl_ms,
                    transition,
                    Some((self.registry.clone(), snapshot, compatibility_ids)),
                )
                .await
        } else {
            let pairs = runtimes
                .stale_active_runtime_pairs(now_ms, ttl_ms)
                .await?
                .into_iter()
                .filter(|(runtime, _)| {
                    !compatibility_ids.contains(&SessionId(runtime.clone()))
                        && self
                            .registry
                            .matches_captured(&SessionId(runtime.clone()), &snapshot)
                })
                .collect::<Vec<_>>();
            runtimes
                .stop_stale_selected(&pairs, now_ms, ttl_ms)
                .await
                .map(|_| ())
        }
    }

    /// Re-read before local admission and once more after lane acquisition. NULL is exact, not a
    /// wildcard. This mirrors the existing compatibility stale predicate without changing it.
    pub(crate) async fn stale_selection_matches(
        &self,
        selected: &SessionRow,
        runtime_agent: Option<&str>,
        now_ms: i64,
        ttl_ms: i64,
    ) -> Result<bool, NexusError> {
        let Some(current) = Sessions::new(&self.store)
            .find_by_session_id(&selected.session_id)
            .await?
        else {
            return Ok(false);
        };
        if current.agent_id != selected.agent_id
            || !matches!(current.presence.as_deref(), Some("online") | Some("busy"))
            || now_ms.saturating_sub(current.last_heartbeat.unwrap_or(current.created_at)) <= ttl_ms
        {
            return Ok(false);
        }
        let runtime = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&selected.session_id.0)
            .await?;
        Ok(runtime.as_ref().map(|row| row.agent_id.as_str()) == runtime_agent)
    }

    /// Called with the owned presence transition guard retained through `finish_offline`.
    pub(crate) async fn prepare_offline(&self, session: &SessionId) -> Result<bool, NexusError> {
        let sessions = Sessions::new(&self.store);
        let before = sessions.find_by_session_id(session).await?;
        sessions.set_presence(session, Presence::Offline).await?;
        Ok(before
            .as_ref()
            .is_some_and(|row| row.presence.as_deref() != Some("offline")))
    }

    /// Runtime stop has committed and its model lane is released before post-commit publication.
    pub(crate) async fn finish_offline(
        &self,
        session: &SessionId,
        changed: bool,
    ) -> Result<(), NexusError> {
        if !self.store.has_split_authority() {
            crate::daemon::agent_session_materializer::abort_open_turns_for_offline_sessions(
                &self.store,
                now(),
            )
            .await?;
        }
        if changed {
            self.emit_status(session, Presence::Offline).await?;
        }
        Ok(())
    }

    /// Emit the post-commit status projection for one agent session. The event carries pause state;
    /// the daemon sink enriches the ordered fleet fact with the row's name and `current_work`.
    async fn emit_status(&self, session: &SessionId, presence: Presence) -> Result<(), NexusError> {
        let Some(row) = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await?
        else {
            return Ok(());
        };
        if !row.is_agent() {
            return Ok(());
        }
        if matches!(presence, Presence::Online | Presence::Busy) {
            crate::daemon::routing::clear_availability_notices_for_recipient(
                row.agent_id.as_deref(),
                &session.0,
                row.name.as_deref(),
            );
        }
        if presence == Presence::Online {
            self.store.events().runtime_activated().signal();
        }
        self.events
            .emit(WsEvent::AgentStatus {
                session_id: session.clone(),
                presence,
                paused: row.paused,
            })
            .await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/presence_writer.rs"]
mod tests;
