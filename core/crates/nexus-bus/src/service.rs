//! The [`Bus`] service — `impl BusPort` (backend §3). The one `to` routing contract end to end:
//! [`Router::resolve`] (pure lookup) → message policy check → [`broadcast_messages`] (one
//! `messages` row + N `in_flight` rows in one transaction) → ring bells via [`DispatchPort`] → emit
//! a committed bus event. Plus the thread (create/join/leave/members/list) and topic
//! (subscribe/unsubscribe/list) management ops.
//!
//! No orchestrator: nothing here reorders or inserts into the message path. Resolution is a lookup;
//! policy is allow/deny only; delivery is fan-out; `--mention` is stored as a soft highlight, not a
//! routing change.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use libsql::params;
use nexus_common::{new_message_id, new_thread_id, now, NexusError};
use nexus_contracts::entity_kind;
use nexus_contracts::enums::{Kind, Locality, Scope, Tier};
use nexus_contracts::events::WsEvent;
use nexus_contracts::hooks::{
    DeliveryTiming, HookAction, HookBeforeSendRequest, HookMessage, HookSender,
};
use nexus_contracts::ids::{AgentId, MessageId, SessionId};
use nexus_contracts::message::VerifiedMessageProvenance;
use nexus_contracts::notify::{NotifySendRequest, NotifyTarget};
use nexus_contracts::ports::{
    AcceptedMessageListeners, BusPort, Caller, CommittedExplicitSend, DispatchPort, EventSink,
    ExplicitSendObserver, ExplicitSendTarget, IdentityPort, MessageHookPort, PortResult,
    PreparedBusSend, SendContext, MAX_ANSWERED_MESSAGES,
};
use nexus_contracts::send::{
    validate_send_body, validate_send_request, Ack, ReplyTarget, SendRequest, SendTarget,
};
use nexus_contracts::threads::{
    ArchiveThreadRequest, CreateThreadRequest, DeleteThreadRequest, JoinThreadRequest,
    LeaveThreadRequest, RenameThreadRequest, ThreadListResponse, ThreadMemberRequest,
    ThreadMembersRequest, ThreadMembersResponse, ThreadSummary,
};
use nexus_contracts::topics::{
    SubscribeRequest, SubscribeResponse, TopicListResponse, TopicSummary, UnsubscribeRequest,
};
use nexus_store::repos::threads::ThreadRow;
use nexus_store::repos::{DeveloperEvents, Messages, Threads, Topics};
use nexus_store::Store;
use sha2::{Digest, Sha256};

use crate::broadcast_messages::{
    broadcast_messages, deliver_committed_message_push_once, WriteSpec,
};
use crate::error::to_port;
use crate::policy::MessagePolicy;
use crate::router::{Recipient, Resolved, Router};
use crate::sql_batch::{literal, opt_literal, push_stmt};
use crate::{dm, thread, topic};

const LEGACY_DUPLICATE_WINDOW_MS: i64 = 2_000;

/// Canonical details of a freshly committed bus message, emitted once per durable commit
/// (never on idempotent replays or duplicate-window hits).
#[derive(Debug, Clone)]
pub struct CommittedBusMessage {
    pub message_id: MessageId,
    pub created_at: i64,
    pub scope: Scope,
    pub thread_id: Option<String>,
    pub thread_name: Option<String>,
    pub topic: Option<String>,
    pub from_name: String,
    pub from_agent_id: Option<String>,
    pub caller_had_agent_id: bool,
    pub sender_is_admin: bool,
    pub to_name: Option<String>,
    pub to_agent_id: Option<String>,
    pub summary: Option<String>,
    pub body: String,
    pub client_message_id: Option<String>,
    pub auto_reply: bool,
    pub metadata: Option<serde_json::Value>,
}

/// Synchronous in-memory observer notified once per freshly committed bus message, after the
/// durable transaction commits.
pub trait CommittedMessageObserver: Send + Sync {
    fn on_committed_message(&self, msg: CommittedBusMessage);

    /// Invoked if durable push-claim persistence still fails after bounded retries so live
    /// subscribers can receive an explicit resync gap instead of silently missing the message.
    fn on_committed_message_push_claim_failed(&self, _msg: &CommittedBusMessage) {}
}

#[derive(Clone)]
struct EvaluatedSend {
    request: SendRequest,
    timing: DeliveryTiming,
}

#[derive(Clone)]
enum PreparedSendState {
    Existing {
        authorized_caller: Caller,
        ack: Ack,
    },
    Ready {
        authorized_caller: Caller,
        effective_caller: Caller,
        evaluated: EvaluatedSend,
        sender_kind: Option<Kind>,
        sender_via: Option<String>,
        sender_node: Option<String>,
        resolved: Resolved,
        expected_thread_id: Option<String>,
        notes: SendNotes,
    },
}

/// What goes with a message to those who are told of it.
#[derive(Clone, Default)]
pub(crate) struct SendNotes {
    pub answers: Vec<MessageId>,
    pub audience: Audience,
}

/// Who may be told of a message. Which plugins that are is only looked up in the transaction that
/// accepts the message: after it was accepted, switching a plugin on or off comes too late for it.
#[derive(Clone, Default)]
pub(crate) struct Audience {
    listeners: Option<Arc<dyn AcceptedMessageListeners>>,
    /// The plugin that sent the message. It does not hear itself.
    sender: Option<String>,
}

impl Audience {
    pub fn is_open(&self) -> bool {
        self.listeners.is_some()
    }

    pub fn plugins(&self) -> Vec<String> {
        let mut plugins = self
            .listeners
            .as_ref()
            .map_or_else(Vec::new, |listeners| listeners.listeners());
        plugins.retain(|plugin| self.sender.as_ref() != Some(plugin));
        plugins
    }

    pub fn wake(&self) {
        if let Some(listeners) = &self.listeners {
            listeners.noted();
        }
    }
}

struct PreparedSendEntry {
    prepared_at: i64,
    committing: bool,
    state: PreparedSendState,
}

struct PreparedCommitGuard<'a> {
    prepared_sends: &'a Mutex<HashMap<String, PreparedSendEntry>>,
    token: String,
    consumed: bool,
}

impl PreparedCommitGuard<'_> {
    fn consume(mut self) {
        self.prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.token);
        self.consumed = true;
    }
}

impl Drop for PreparedCommitGuard<'_> {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        if let Some(entry) = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_mut(&self.token)
        {
            entry.committing = false;
        }
    }
}

/// A bounded volatile ledger is sufficient because preparation is an internal, short-lived
/// boundary. Durable idempotency keys remain the recovery authority after restart.
#[doc(hidden)]
pub const PREPARED_SEND_CAPACITY: usize = 1_024;
#[doc(hidden)]
pub const PREPARED_SEND_TTL_MS: i64 = 5 * 60 * 1_000;

impl PreparedSendState {
    fn authorized_caller(&self) -> &Caller {
        match self {
            Self::Existing {
                authorized_caller, ..
            }
            | Self::Ready {
                authorized_caller, ..
            } => authorized_caller,
        }
    }

    fn idempotency_key(&self) -> Option<&str> {
        match self {
            Self::Existing { .. } => None,
            Self::Ready { evaluated, .. } => {
                normalized_idempotency_key(evaluated.request.idempotency_key.as_deref())
            }
        }
    }

    fn hold_agent_id(&self) -> Option<AgentId> {
        match self {
            Self::Existing { .. } => None,
            Self::Ready { resolved, .. } => resolved_agent_id(resolved),
        }
    }
}

/// The bus service. Owns the shared store (sole writer), the realtime port (enqueue + bell), the
/// identity port (name resolution), and an event sink (web console WS broadcast).
pub struct Bus {
    store: Arc<Store>,
    realtime: Arc<dyn DispatchPort>,
    events: Arc<dyn EventSink>,
    router: Router,
    message_hooks: Option<Arc<dyn MessageHookPort>>,
    now: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// Session kind is immutable for one runtime id. A rebind mints a new SessionId, naturally
    /// invalidating this cache without coupling Bus to identity registration callbacks.
    sender_kinds: Mutex<HashMap<SessionId, Kind>>,
    /// Accepted-but-uncommitted sends. The opaque token freezes routing and the evaluated hook
    /// output across multi-effect producers and the one-shot runtime-hold boundary.
    prepared_sends: Mutex<HashMap<String, PreparedSendEntry>>,
    explicit_send_observer: OnceLock<Arc<dyn ExplicitSendObserver>>,
    message_listeners: OnceLock<Arc<dyn AcceptedMessageListeners>>,
    committed_message_observer: OnceLock<Arc<dyn CommittedMessageObserver>>,
    /// Per-boot unique identity for two-phase committed-message push claims.
    push_boot_id: String,
}

impl Bus {
    /// Build a bus over the shared store + the realtime/identity ports + an event sink.
    pub fn new(
        store: Arc<Store>,
        realtime: Arc<dyn DispatchPort>,
        identity: Arc<dyn IdentityPort>,
        events: Arc<dyn EventSink>,
    ) -> Self {
        Self::build(store, realtime, identity, events, None, Arc::new(now))
    }

    /// Build a bus whose single canonical send boundary delegates to a Gateway-owned hook port.
    pub fn new_with_message_hooks(
        store: Arc<Store>,
        realtime: Arc<dyn DispatchPort>,
        identity: Arc<dyn IdentityPort>,
        events: Arc<dyn EventSink>,
        message_hooks: Arc<dyn MessageHookPort>,
    ) -> Self {
        Self::build(
            store,
            realtime,
            identity,
            events,
            Some(message_hooks),
            Arc::new(now),
        )
    }

    fn build(
        store: Arc<Store>,
        realtime: Arc<dyn DispatchPort>,
        identity: Arc<dyn IdentityPort>,
        events: Arc<dyn EventSink>,
        message_hooks: Option<Arc<dyn MessageHookPort>>,
        now: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Self {
        let router = Router::new(store.clone(), identity);
        Bus {
            store,
            realtime,
            events,
            router,
            message_hooks,
            now,
            sender_kinds: Mutex::new(HashMap::new()),
            prepared_sends: Mutex::new(HashMap::new()),
            explicit_send_observer: OnceLock::new(),
            message_listeners: OnceLock::new(),
            committed_message_observer: OnceLock::new(),
            push_boot_id: nexus_common::new_trace_id(),
        }
    }

    /// Install a synchronous observer notified right after a non-auto-reply local DM or thread
    /// message commits.
    pub fn set_explicit_send_observer(&self, observer: Arc<dyn ExplicitSendObserver>) -> bool {
        self.explicit_send_observer.set(observer).is_ok()
    }

    /// Note every accepted message these may hear of, in the transaction that accepts it.
    pub fn set_message_listeners(&self, listeners: Arc<dyn AcceptedMessageListeners>) -> bool {
        self.message_listeners.set(listeners).is_ok()
    }

    /// Install a synchronous observer notified once per freshly committed bus message (never on
    /// idempotent replays or duplicate-window hits) with the committed destination and timestamp.
    pub fn set_committed_message_observer(
        &self,
        observer: Arc<dyn CommittedMessageObserver>,
    ) -> bool {
        self.committed_message_observer.set(observer).is_ok()
    }

    /// Build a bus with an injected clock for tests that exercise short timing windows.
    #[doc(hidden)]
    pub fn new_with_clock(
        store: Arc<Store>,
        realtime: Arc<dyn DispatchPort>,
        identity: Arc<dyn IdentityPort>,
        events: Arc<dyn EventSink>,
        now_fn: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Self {
        Self::build(store, realtime, identity, events, None, now_fn)
    }

    /// The whole send path: resolve `to` → write + fan-out atomically → emit the event → ack.
    /// `Ack.fanout` is the number of recipient inbox rows created for every Message Post scope:
    /// DM, thread, and topic. Producer idempotency keys and the short legacy duplicate window both
    /// return the original ack before touching the durable message log.
    async fn send_inner(
        &self,
        caller: &Caller,
        req: SendRequest,
        sender_kind: Option<Kind>,
    ) -> Result<Ack, NexusError> {
        self.send_inner_checked(caller, req, sender_kind, None)
            .await
    }

    async fn send_inner_checked(
        &self,
        caller: &Caller,
        req: SendRequest,
        sender_kind: Option<Kind>,
        expected_thread_id: Option<String>,
    ) -> Result<Ack, NexusError> {
        let prepared = self
            .prepare_send_inner_checked(
                caller,
                req,
                SendContext {
                    expected_thread_id,
                    provenance: VerifiedMessageProvenance {
                        kind: sender_kind,
                        ..Default::default()
                    },
                    answers: Vec::new(),
                },
            )
            .await?;
        self.commit_prepared_inner(caller, prepared).await
    }

    async fn prepare_send_inner(
        &self,
        caller: &Caller,
        req: SendRequest,
        provenance: VerifiedMessageProvenance,
    ) -> Result<PreparedBusSend, NexusError> {
        self.prepare_send_inner_checked(
            caller,
            req,
            SendContext {
                provenance,
                ..Default::default()
            },
        )
        .await
    }

    async fn prepare_send_inner_checked(
        &self,
        caller: &Caller,
        req: SendRequest,
        context: SendContext,
    ) -> Result<PreparedBusSend, NexusError> {
        let SendContext {
            expected_thread_id,
            provenance,
            answers,
        } = context;
        validate_send_request(&req).map_err(|e| NexusError::Invalid(e.message))?;
        if let Some(prepared) = self.prepared_retry(caller, req.idempotency_key.as_deref()) {
            return Ok(prepared);
        }
        let (resolved, answers) = if matches!(req.to, SendTarget::Reply) {
            let (resolved, answered) = self.router.resolve_reply(caller).await?;
            (resolved, answered.into_iter().collect())
        } else {
            let resolved = self
                .router
                .resolve_with_expected_thread_id(caller, &req.to, expected_thread_id.as_deref())
                .await?;
            let answers = self.proven_answers(caller, &resolved, answers).await?;
            (resolved, answers)
        };
        let audience = self.audience(caller, &provenance);
        let (token, _commits_new_effect) = self
            .prepare_resolved(
                caller,
                caller,
                req,
                provenance.kind,
                provenance.via,
                provenance.node,
                resolved,
                expected_thread_id,
                SendNotes { answers, audience },
            )
            .await?;
        Ok(PreparedBusSend::resolved(token))
    }

    /// Of the messages this one is said to answer, those of the same conversation. The rest is
    /// left out, because nobody but the sender says so.
    async fn proven_answers(
        &self,
        caller: &Caller,
        resolved: &Resolved,
        mut claimed: Vec<MessageId>,
    ) -> Result<Vec<MessageId>, NexusError> {
        let mut proven = Vec::new();
        // The newest count: a reply is not lost because it answers too many.
        claimed.drain(..claimed.len().saturating_sub(MAX_ANSWERED_MESSAGES));
        if claimed.is_empty() {
            return Ok(proven);
        }
        let sender = match &caller.agent_id {
            Some(id) => Some(id.clone()),
            None if is_human_owner_caller(caller) => self
                .router
                .identity()
                .ensure_owner_identity(&caller.project, &caller.name)
                .await
                .map_err(NexusError::from)?,
            None => None,
        };
        let (recipient, thread) = match resolved {
            Resolved::Dm(recipient) => (recipient.agent_id.as_ref(), None),
            Resolved::LocalOperatorDm { agent_id, .. } => (agent_id.as_ref(), None),
            Resolved::Thread(thread, _) => (None, Some(thread)),
            Resolved::Topic(..) | Resolved::Group(..) => (None, None),
        };
        let messages = Messages::new(&self.store);
        for id in claimed {
            if messages
                .is_in_conversation(&id, sender.as_ref().zip(recipient), thread)
                .await?
            {
                proven.push(id);
            } else {
                tracing::debug!(message = %id, "left out an answered message of another conversation");
            }
        }
        Ok(proven)
    }

    /// Only agents of this computer and the person at it are heard.
    fn audience(&self, caller: &Caller, provenance: &VerifiedMessageProvenance) -> Audience {
        let from_here = is_human_owner_caller(caller)
            || (caller.agent_id.is_some()
                && caller.locality == Locality::Local
                && !matches!(caller.access.as_deref(), Some("peer" | "peer:owner" | "device"))
                && matches!(provenance.node.as_deref(), None | Some("local")));
        if !from_here || provenance.kind == Some(Kind::Notification) {
            return Audience::default();
        }
        Audience {
            listeners: self.message_listeners.get().cloned(),
            sender: provenance.plugin.clone(),
        }
    }

    async fn notify_inner(
        &self,
        caller: &Caller,
        req: NotifySendRequest,
    ) -> Result<Ack, NexusError> {
        let prepared = self
            .prepare_notify_inner(caller, req, nexus_contracts::message::VerifiedMessageProvenance::default())
            .await?;
        self.commit_prepared_inner(caller, prepared).await
    }

    async fn prepare_notify_inner(
        &self,
        caller: &Caller,
        req: NotifySendRequest,
        provenance: nexus_contracts::message::VerifiedMessageProvenance,
    ) -> Result<PreparedBusSend, NexusError> {
        validate_send_body(&req.body).map_err(|e| NexusError::Invalid(e.message))?;
        if req
            .source
            .as_deref()
            .is_some_and(|source| source.trim().is_empty())
        {
            return Err(NexusError::Invalid(
                "notification source must not be empty".into(),
            ));
        }
        if let Some(prepared) = self.prepared_retry(caller, req.idempotency_key.as_deref()) {
            return Ok(prepared);
        }
        let resolved = self.router.resolve_notify(caller, &req.target).await?;
        let source = req
            .source
            .as_deref()
            .map(str::trim)
            .filter(|source| !source.is_empty())
            .unwrap_or(&caller.name)
            .to_string();
        let mut source_caller = caller.clone();
        source_caller.name = source.clone();
        // Local IPC and the authenticated gateway are the trust boundaries. The notification
        // transport does not add a second policy system after the target was accepted there.
        source_caller.tier = Tier::Admin;
        let hook_target = notify_hook_target(&req.target, &resolved);
        // Defense-in-depth (T-940 / T-1225): a `notification.send` must never be stamped
        // `Kind::Human`, even if an operator shell or legacy caller carries human provenance.
        let notify_kind = match provenance.kind {
            Some(Kind::Human) | None => Kind::Notification,
            Some(other) => other,
        };
        let metadata = if req.quiet {
            let mut map = serde_json::Map::new();
            map.insert(
                crate::broadcast_messages::MESSAGE_DELIVERY_METADATA_KEY.to_string(),
                serde_json::Value::String("quiet".to_string()),
            );
            Some(map)
        } else {
            None
        };
        let (token, _commits_new_effect) = self
            .prepare_resolved(
                caller,
                &source_caller,
                SendRequest {
                    // Routing is already resolved, but hooks receive the equivalent immutable target.
                    to: hook_target,
                    summary: Some(source),
                    body: req.body,
                    mention: Vec::new(),
                    metadata,
                    idempotency_key: req.idempotency_key,
                    auto_reply: false,
                },
                Some(notify_kind),
                provenance.via,
                provenance.node,
                resolved,
                None,
                SendNotes::default(),
            )
            .await?;
        Ok(PreparedBusSend::resolved(token))
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_resolved(
        &self,
        authorized_caller: &Caller,
        effective_caller: &Caller,
        req: SendRequest,
        sender_kind: Option<Kind>,
        sender_via: Option<String>,
        sender_node: Option<String>,
        resolved: Resolved,
        expected_thread_id: Option<String>,
        notes: SendNotes,
    ) -> Result<(String, bool), NexusError> {
        let idempotency_key =
            normalized_idempotency_key(req.idempotency_key.as_deref()).map(str::to_string);
        let (state, commits_new_effect) = if let Some(ack) = match idempotency_key.as_deref() {
            Some(key) => self.ack_for_idempotency_key(effective_caller, key).await?,
            None => None,
        } {
            (
                PreparedSendState::Existing {
                    authorized_caller: authorized_caller.clone(),
                    ack,
                },
                false,
            )
        } else {
            MessagePolicy::new(&self.store)
                .check(effective_caller, &resolved)
                .await?;
            let evaluated = self
                .evaluate_before_send(effective_caller, req, &notes.answers)
                .await?;
            (
                PreparedSendState::Ready {
                    authorized_caller: authorized_caller.clone(),
                    effective_caller: effective_caller.clone(),
                    evaluated,
                    sender_kind,
                    sender_via,
                    sender_node,
                    resolved,
                    expected_thread_id,
                    notes,
                },
                true,
            )
        };
        Ok((self.store_prepared(state)?, commits_new_effect))
    }

    fn store_prepared(&self, state: PreparedSendState) -> Result<String, NexusError> {
        let prepared_at = (self.now)();
        let mut prepared = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reap_expired_prepared(&mut prepared, prepared_at);
        if prepared.len() >= PREPARED_SEND_CAPACITY {
            return Err(NexusError::Internal(format!(
                "prepared-send capacity exhausted ({PREPARED_SEND_CAPACITY})"
            )));
        }
        loop {
            let token = format!("prepare:{}", new_message_id().0);
            match prepared.entry(token.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(PreparedSendEntry {
                        prepared_at,
                        committing: false,
                        state,
                    });
                    return Ok(token);
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
    }

    fn prepared_retry(
        &self,
        caller: &Caller,
        idempotency_key: Option<&str>,
    ) -> Option<PreparedBusSend> {
        let idempotency_key = normalized_idempotency_key(idempotency_key)?;
        let mut prepared = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reap_expired_prepared(&mut prepared, (self.now)());
        prepared.iter().find_map(|(token, entry)| {
            (entry.state.authorized_caller() == caller
                && entry.state.idempotency_key() == Some(idempotency_key))
            .then(|| PreparedBusSend::resolved(token.clone()))
        })
    }

    fn claim_prepared<'a>(
        &'a self,
        caller: &Caller,
        token: &str,
    ) -> Result<(PreparedSendState, PreparedCommitGuard<'a>), NexusError> {
        let mut prepared = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reap_expired_prepared(&mut prepared, (self.now)());
        let entry = prepared
            .get_mut(token)
            .ok_or_else(|| NexusError::Invalid("unknown or consumed prepared send".into()))?;
        if entry.state.authorized_caller() != caller {
            return Err(NexusError::Unauthorized);
        }
        if entry.committing {
            return Err(NexusError::Invalid(
                "prepared send is already committing".into(),
            ));
        }
        entry.committing = true;
        let state = entry.state.clone();
        drop(prepared);
        Ok((
            state,
            PreparedCommitGuard {
                prepared_sends: &self.prepared_sends,
                token: token.to_string(),
                consumed: false,
            },
        ))
    }

    fn prepared_hold_agent_inner(
        &self,
        caller: &Caller,
        prepared_send: &PreparedBusSend,
    ) -> Result<Option<AgentId>, NexusError> {
        let mut prepared = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reap_expired_prepared(&mut prepared, (self.now)());
        let entry = prepared
            .get(prepared_send.preparation_id())
            .ok_or_else(|| NexusError::Invalid("unknown or consumed prepared send".into()))?;
        if entry.state.authorized_caller() != caller {
            return Err(NexusError::Unauthorized);
        }
        Ok(entry.state.hold_agent_id())
    }

    async fn commit_prepared_inner(
        &self,
        caller: &Caller,
        prepared: PreparedBusSend,
    ) -> Result<Ack, NexusError> {
        let token = prepared.preparation_id();
        let (state, guard) = self.claim_prepared(caller, token)?;
        let result = match state {
            PreparedSendState::Existing { ack, .. } => {
                self.ensure_committed_message_pushed_for_ack(caller, &ack)
                    .await;
                Ok(ack)
            }
            PreparedSendState::Ready {
                effective_caller,
                evaluated,
                sender_kind,
                sender_via,
                sender_node,
                resolved,
                expected_thread_id,
                notes,
                ..
            } => {
                self.commit_evaluated_send(
                    &effective_caller,
                    evaluated.request,
                    evaluated.timing,
                    sender_kind,
                    sender_via,
                    sender_node,
                    resolved,
                    expected_thread_id,
                    notes,
                )
                .await
            }
        };
        if result.is_ok() {
            guard.consume();
        }
        result
    }

    fn discard_prepared_inner(
        &self,
        caller: &Caller,
        prepared: PreparedBusSend,
    ) -> Result<(), NexusError> {
        let token = prepared.preparation_id();
        let mut prepared = self
            .prepared_sends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reap_expired_prepared(&mut prepared, (self.now)());
        let entry = prepared
            .get(token)
            .ok_or_else(|| NexusError::Invalid("unknown or consumed prepared send".into()))?;
        if entry.state.authorized_caller() != caller {
            return Err(NexusError::Unauthorized);
        }
        if entry.committing {
            return Err(NexusError::Invalid(
                "prepared send is already committing".into(),
            ));
        }
        prepared.remove(token);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_evaluated_send(
        &self,
        caller: &Caller,
        req: SendRequest,
        timing: DeliveryTiming,
        sender_kind: Option<Kind>,
        sender_via: Option<String>,
        sender_node: Option<String>,
        resolved: Resolved,
        expected_thread_id: Option<String>,
        notes: SendNotes,
    ) -> Result<Ack, NexusError> {
        let idempotency_key =
            normalized_idempotency_key(req.idempotency_key.as_deref()).map(str::to_string);
        if let Some(key) = idempotency_key.as_deref() {
            if let Some(ack) = self.ack_for_idempotency_key(caller, key).await? {
                self.ensure_committed_message_pushed_for_ack(caller, &ack)
                    .await;
                return Ok(ack);
            }
        }
        let use_legacy_duplicate_window = idempotency_key.is_none();
        let created_at = (self.now)();
        let explicit_observer = (!req.auto_reply && sender_kind != Some(Kind::Notification))
            .then(|| self.explicit_send_observer.get().cloned())
            .flatten();
        let committed_observer = self.committed_message_observer.get().cloned();
        let client_message_id = req
            .metadata
            .as_ref()
            .and_then(|m| m.get("clientMessageId").or_else(|| m.get("client_message_id")))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let committed_meta_snapshot = committed_observer
            .as_ref()
            .and_then(|_| req.metadata.clone().map(serde_json::Value::Object));
        let committed_summary_snapshot = committed_observer
            .as_ref()
            .and_then(|_| req.summary.clone());
        let committed_body_snapshot = committed_observer
            .as_ref()
            .map(|_| req.body.clone());

        struct CommittedTarget {
            scope: Scope,
            thread_id: Option<String>,
            thread_name: Option<String>,
            topic: Option<String>,
            to_name: Option<String>,
            to_agent_id: Option<String>,
        }

        let build_committed_push = |target: CommittedTarget| -> Option<(Arc<dyn CommittedMessageObserver>, Box<CommittedBusMessage>)> {
            committed_observer.clone().map(|observer| {
                (
                    observer,
                    Box::new(CommittedBusMessage {
                        message_id: MessageId(String::new()),
                        created_at,
                        scope: target.scope,
                        thread_id: target.thread_id,
                        thread_name: target.thread_name,
                        topic: target.topic,
                        from_name: caller.name.clone(),
                        from_agent_id: None,
                        caller_had_agent_id: caller.agent_id.is_some(),
                        sender_is_admin: caller.tier == Tier::Admin,
                        to_name: target.to_name,
                        to_agent_id: target.to_agent_id,
                        summary: committed_summary_snapshot.clone(),
                        body: committed_body_snapshot.clone().unwrap_or_default(),
                        client_message_id: client_message_id.clone(),
                        auto_reply: req.auto_reply,
                        metadata: committed_meta_snapshot.clone(),
                    }),
                )
            })
        };

        let (message_id, fanout, event): (MessageId, Option<u32>, WsEvent) = match resolved {
            Resolved::Dm(recipient) => {
                let to_name = recipient
                    .name
                    .clone()
                    .unwrap_or_else(|| recipient.session.0.clone());
                let to_agent_id = recipient.agent_id.as_ref().map(|a| a.0.clone());
                if use_legacy_duplicate_window {
                    if let Some(ack) = self
                        .ack_for_legacy_duplicate(
                            caller,
                            Scope::Dm,
                            &to_name,
                            &req.body,
                            created_at,
                        )
                        .await?
                    {
                        self.ensure_committed_message_pushed_for_ack(caller, &ack)
                            .await;
                        return Ok(ack);
                    }
                }
                let explicit_commit = explicit_observer.clone().map(|obs| {
                    (
                        obs,
                        CommittedExplicitSend {
                            sender_session: caller.session.clone(),
                            sender_agent_id: caller.agent_id.clone(),
                            target: ExplicitSendTarget::LocalDm {
                                recipient_agent_id: recipient.agent_id.clone(),
                                recipient_name: recipient.name.clone().unwrap_or_default(),
                            },
                            created_at_ms: created_at,
                        },
                    )
                });
                let committed_push = build_committed_push(CommittedTarget {
                    scope: Scope::Dm,
                    thread_id: None,
                    thread_name: None,
                    topic: None,
                    to_name: Some(to_name),
                    to_agent_id,
                });
                let recipients = [recipient];
                let (id, delivered) = self
                    .broadcast_idempotent(
                        caller,
                        &[],
                        dm::spec(&recipients),
                        req.summary.clone(),
                        req.body.clone(),
                        req.metadata.clone(),
                        req.auto_reply,
                        req.mention.clone(),
                        timing,
                        created_at,
                        idempotency_key.as_deref(),
                        sender_kind,
                        sender_via.clone(),
                        sender_node.clone(),
                        explicit_commit,
                        committed_push,
                        &notes,
                    )
                    .await?;
                (
                    id.clone(),
                    Some(delivered),
                    WsEvent::MessageCreated { message_id: id },
                )
            }
            Resolved::LocalOperatorDm {
                name: operator_name,
                agent_id: operator_agent_id,
            } => {
                if use_legacy_duplicate_window {
                    if let Some(ack) = self
                        .ack_for_legacy_duplicate(
                            caller,
                            Scope::Dm,
                            &operator_name,
                            &req.body,
                            created_at,
                        )
                        .await?
                    {
                        self.ensure_committed_message_pushed_for_ack(caller, &ack)
                            .await;
                        return Ok(ack);
                    }
                }
                let explicit_commit = explicit_observer.clone().map(|obs| {
                    (
                        obs,
                        CommittedExplicitSend {
                            sender_session: caller.session.clone(),
                            sender_agent_id: caller.agent_id.clone(),
                            target: ExplicitSendTarget::LocalDm {
                                recipient_agent_id: operator_agent_id.clone(),
                                recipient_name: operator_name.clone(),
                            },
                            created_at_ms: created_at,
                        },
                    )
                });
                let committed_push = build_committed_push(CommittedTarget {
                    scope: Scope::Dm,
                    thread_id: None,
                    thread_name: None,
                    topic: None,
                    to_name: Some(operator_name.clone()),
                    to_agent_id: operator_agent_id.as_ref().map(|a| a.0.clone()),
                });
                let recipients: [Recipient; 0] = [];
                let (id, delivered) = self
                    .broadcast_idempotent(
                        caller,
                        &[],
                        dm::local_operator_spec(operator_name, operator_agent_id, &recipients),
                        req.summary.clone(),
                        req.body.clone(),
                        req.metadata.clone(),
                        req.auto_reply,
                        req.mention.clone(),
                        timing,
                        created_at,
                        idempotency_key.as_deref(),
                        sender_kind,
                        sender_via.clone(),
                        sender_node.clone(),
                        explicit_commit,
                        committed_push,
                        &notes,
                    )
                    .await?;
                (
                    id.clone(),
                    Some(delivered),
                    WsEvent::MessageCreated { message_id: id },
                )
            }
            Resolved::Thread(thread_id, members) => {
                // The thread name for the in-band provenance tag.
                let (thread_name, thread_project) =
                    self.thread_name_for(caller, &thread_id).await?;
                if use_legacy_duplicate_window {
                    if let Some(ack) = self
                        .ack_for_legacy_duplicate(
                            caller,
                            Scope::Thread,
                            &thread_name,
                            &req.body,
                            created_at,
                        )
                        .await?
                    {
                        self.ensure_committed_message_pushed_for_ack(caller, &ack)
                            .await;
                        return Ok(ack);
                    }
                }
                let explicit_commit = explicit_observer.clone().map(|obs| {
                    (
                        obs,
                        CommittedExplicitSend {
                            sender_session: caller.session.clone(),
                            sender_agent_id: caller.agent_id.clone(),
                            target: ExplicitSendTarget::Thread {
                                thread_id: thread_id.clone(),
                            },
                            created_at_ms: created_at,
                        },
                    )
                });
                let committed_push = build_committed_push(CommittedTarget {
                    scope: Scope::Thread,
                    thread_id: Some(thread_id.0.clone()),
                    thread_name: Some(thread_name.clone()),
                    topic: None,
                    to_name: None,
                    to_agent_id: None,
                });
                let (id, delivered) = self
                    .broadcast_idempotent(
                        caller,
                        &[],
                        thread::spec_checked(
                            &thread_id,
                            thread_name,
                            thread_project,
                            &members,
                            expected_thread_id,
                        ),
                        req.summary.clone(),
                        req.body.clone(),
                        req.metadata.clone(),
                        req.auto_reply,
                        req.mention.clone(),
                        timing,
                        created_at,
                        idempotency_key.as_deref(),
                        sender_kind,
                        sender_via.clone(),
                        sender_node.clone(),
                        explicit_commit,
                        committed_push,
                        &notes,
                    )
                    .await?;
                (
                    id.clone(),
                    Some(delivered),
                    WsEvent::MessageCreated { message_id: id },
                )
            }
            Resolved::Topic(topic_id, subscribers) => {
                if use_legacy_duplicate_window {
                    if let Some(ack) = self
                        .ack_for_legacy_duplicate(
                            caller,
                            Scope::Topic,
                            &topic_id.0,
                            &req.body,
                            created_at,
                        )
                        .await?
                    {
                        self.ensure_committed_message_pushed_for_ack(caller, &ack)
                            .await;
                        return Ok(ack);
                    }
                }
                let committed_push = build_committed_push(CommittedTarget {
                    scope: Scope::Topic,
                    thread_id: None,
                    thread_name: None,
                    topic: Some(topic_id.0.clone()),
                    to_name: None,
                    to_agent_id: None,
                });
                let (id, delivered) = self
                    .broadcast_idempotent(
                        caller,
                        &subscribers.pull,
                        topic::spec(&topic_id, &subscribers.native),
                        req.summary.clone(),
                        req.body.clone(),
                        req.metadata.clone(),
                        req.auto_reply,
                        req.mention.clone(),
                        timing,
                        created_at,
                        idempotency_key.as_deref(),
                        sender_kind,
                        sender_via.clone(),
                        sender_node.clone(),
                        None,
                        committed_push,
                        &notes,
                    )
                    .await?;
                (
                    id.clone(),
                    Some(delivered),
                    WsEvent::TopicPublished {
                        topic: topic_id.0.clone(),
                        message_id: id,
                    },
                )
            }
            Resolved::Group(group, members) => {
                if use_legacy_duplicate_window {
                    if let Some(ack) = self
                        .ack_for_legacy_duplicate(caller, Scope::Dm, &group, &req.body, created_at)
                        .await?
                    {
                        self.ensure_committed_message_pushed_for_ack(caller, &ack)
                            .await;
                        return Ok(ack);
                    }
                }
                let committed_push = build_committed_push(CommittedTarget {
                    scope: Scope::Dm,
                    thread_id: None,
                    thread_name: None,
                    topic: None,
                    to_name: Some(group.clone()),
                    to_agent_id: None,
                });
                let (id, delivered) = self
                    .broadcast_idempotent(
                        caller,
                        &[],
                        dm::group_spec(group, &members),
                        req.summary.clone(),
                        req.body.clone(),
                        req.metadata.clone(),
                        req.auto_reply,
                        req.mention.clone(),
                        timing,
                        created_at,
                        idempotency_key.as_deref(),
                        sender_kind,
                        sender_via,
                        sender_node,
                        None,
                        committed_push,
                        &notes,
                    )
                    .await?;
                (
                    id.clone(),
                    Some(delivered),
                    WsEvent::MessageCreated { message_id: id },
                )
            }
        };

        self.events.emit(event).await;
        Ok(Ack {
            message_id,
            fanout,
            recipient_availability: None,
        })
    }

    /// Resolve a thread's name from its id for the provenance tag.
    /// Thread display name + the thread's OWN project (the durable row must carry the
    /// conversation's project, not the caller's — recipients drain project-scoped).
    async fn thread_name_for(
        &self,
        _caller: &Caller,
        thread_id: &nexus_contracts::ids::ThreadId,
    ) -> Result<(String, String), NexusError> {
        let threads = Threads::new(&self.store);
        for row in threads.list().await? {
            if &row.thread_id == thread_id {
                return Ok((row.name, row.project));
            }
        }
        Err(NexusError::NotFound(format!("thread:{}", thread_id.0)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn broadcast_idempotent(
        &self,
        caller: &Caller,
        pull_consumers: &[String],
        spec: WriteSpec<'_>,
        summary: Option<String>,
        body: String,
        metadata: Option<serde_json::Map<String, serde_json::Value>>,
        auto_reply: bool,
        mention: Vec<String>,
        timing: DeliveryTiming,
        created_at: i64,
        idempotency_key: Option<&str>,
        sender_kind: Option<Kind>,
        sender_via: Option<String>,
        sender_node: Option<String>,
        explicit_send_commit: Option<(Arc<dyn ExplicitSendObserver>, CommittedExplicitSend)>,
        mut committed_message_push: Option<(Arc<dyn CommittedMessageObserver>, Box<CommittedBusMessage>)>,
        notes: &SendNotes,
    ) -> Result<(MessageId, u32), NexusError> {
        let sender_kind = match sender_kind {
            Some(kind) => kind,
            None => self.sender_kind(caller).await?,
        };
        let from_agent_id = match caller.agent_id.clone() {
            Some(id) => Some(id),
            None if !sender_kind.is_system() && is_human_owner_caller(caller) => self
                .router
                .identity()
                .ensure_owner_identity(&caller.project, &caller.name)
                .await
                .map_err(NexusError::from)?,
            None => None,
        };
        if let Some((_, ref mut committed)) = committed_message_push {
            committed.from_agent_id = from_agent_id.as_ref().map(|a| a.0.clone());
        }
        let explicit_send_commit = (!sender_kind.is_system())
            .then_some(explicit_send_commit)
            .flatten();
        let committed_message_push = committed_message_push
            .map(|(obs, msg)| (obs, msg, self.push_boot_id.clone()));
        let result = Box::pin(broadcast_messages(
            &self.store,
            &self.realtime,
            Some(&self.events),
            caller,
            pull_consumers,
            spec,
            summary,
            body,
            metadata,
            auto_reply,
            mention,
            timing,
            created_at,
            idempotency_key,
            sender_kind,
            sender_via,
            sender_node,
            from_agent_id,
            explicit_send_commit,
            committed_message_push,
            notes,
        ))
        .await;
        match (result, idempotency_key) {
            (Ok((id, fanout)), _) => Ok((id, fanout)),
            (Err(err), Some(key)) if is_unique_constraint(&err) => {
                let ack = self
                    .ack_for_idempotency_key(caller, key)
                    .await?
                    .ok_or(err)?;
                self.ensure_committed_message_pushed_for_ack(caller, &ack)
                    .await;
                for effect in Messages::new(&self.store)
                    .gateway_projection_effects(&ack.message_id)
                    .await?
                {
                    self.events.project(effect).await;
                }
                Ok((ack.message_id, ack.fanout.unwrap_or(0)))
            }
            (Err(err), _) => Err(err),
        }
    }

    async fn ensure_committed_message_pushed_for_ack(&self, caller: &Caller, ack: &Ack) {
        let Some(observer) = self.committed_message_observer.get().cloned() else {
            return;
        };
        let Ok(Some(committed)) = self
            .load_committed_bus_message(caller, &ack.message_id)
            .await
        else {
            return;
        };
        deliver_committed_message_push_once(
            Arc::clone(&self.store),
            self.push_boot_id.clone(),
            observer,
            committed,
        )
        .await;
    }

    async fn load_committed_bus_message(
        &self,
        caller: &Caller,
        message_id: &MessageId,
    ) -> Result<Option<CommittedBusMessage>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT from_name, kind, to_name, thread_id, topic, summary, body, provenance, \
                 created_at, from_agent_id, to_agent_id, metadata_json \
                 FROM messages WHERE message_id = ?1 LIMIT 1",
                params![message_id.0.clone()],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        let Some(row) = rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        else {
            return Ok(None);
        };
        let from_name: String = row.get(0).map_err(store_row_err)?;
        let kind: String = row.get(1).map_err(store_row_err)?;
        let to_name: Option<String> = row.get(2).map_err(store_row_err)?;
        let thread_id: Option<String> = row.get(3).map_err(store_row_err)?;
        let topic: Option<String> = row.get(4).map_err(store_row_err)?;
        let summary: Option<String> = row.get(5).map_err(store_row_err)?;
        let body: String = row.get(6).map_err(store_row_err)?;
        let provenance_raw: Option<String> = row.get(7).map_err(store_row_err)?;
        let created_at: i64 = row.get(8).map_err(store_row_err)?;
        let from_agent_id: Option<String> = row.get(9).map_err(store_row_err)?;
        let to_agent_id: Option<String> = row.get(10).map_err(store_row_err)?;
        let metadata_raw: Option<String> = row.get(11).map_err(store_row_err)?;

        let scope = match kind.as_str() {
            "thread" => Scope::Thread,
            "topic" => Scope::Topic,
            _ => Scope::Dm,
        };
        let thread_name = provenance_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|val| {
                val.get("thread")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            });
        let metadata = metadata_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
        let client_message_id = metadata
            .as_ref()
            .and_then(|m| m.get("clientMessageId").or_else(|| m.get("client_message_id")))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let auto_reply = metadata
            .as_ref()
            .and_then(|m| m.get("auto_reply").or_else(|| m.get("autoReply")))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);

        Ok(Some(CommittedBusMessage {
            message_id: message_id.clone(),
            created_at,
            scope,
            thread_id,
            thread_name,
            topic,
            from_name,
            from_agent_id,
            caller_had_agent_id: caller.agent_id.is_some(),
            sender_is_admin: caller.tier == Tier::Admin,
            to_name,
            to_agent_id,
            summary,
            body,
            client_message_id,
            auto_reply,
            metadata,
        }))
    }

    async fn evaluate_before_send(
        &self,
        caller: &Caller,
        req: SendRequest,
        answers: &[MessageId],
    ) -> Result<EvaluatedSend, NexusError> {
        if req
            .metadata
            .as_ref()
            .is_some_and(|metadata| metadata.contains_key("_nexus"))
        {
            return Err(NexusError::Invalid(
                "metadata._nexus is reserved for Nexus provenance".into(),
            ));
        }
        let timing = crate::agent::timing(req.metadata.as_ref());
        let Some(hooks) = &self.message_hooks else {
            return Ok(EvaluatedSend {
                request: req,
                timing,
            });
        };

        let bus_envelope = crate::agent::envelope(req.metadata.as_ref()).cloned();
        let evaluation_id = hook_evaluation_id(caller, req.idempotency_key.as_deref());
        let original_sender = HookSender {
            agent_id: caller.agent_id.clone(),
            name: caller.name.clone(),
        };
        let original_target = req.to.clone();
        let original_body = req.body.clone();
        let original_summary = req.summary.clone();
        let result = hooks
            .before_send(HookBeforeSendRequest {
                evaluation_id: evaluation_id.clone(),
                message: HookMessage {
                    sender: original_sender.clone(),
                    target: original_target.clone(),
                    body: req.body,
                    summary: req.summary,
                    mention: req.mention,
                    metadata: req.metadata.unwrap_or_default(),
                    answers: answers.to_vec(),
                },
            })
            .await
            .map_err(NexusError::from)?;

        if result.evaluation_id != evaluation_id {
            return Err(NexusError::Invalid(
                "hook result evaluationId does not match the request".into(),
            ));
        }
        if result.message.sender != original_sender || result.message.target != original_target {
            return Err(NexusError::Invalid(
                "before_send hooks cannot change sender or target".into(),
            ));
        }
        if result.message.metadata.contains_key("_nexus") {
            return Err(NexusError::Invalid(
                "hook result cannot write reserved metadata._nexus".into(),
            ));
        }
        if result.action == HookAction::Reject {
            return Err(NexusError::HookRejected);
        }
        validate_send_body(&result.message.body)
            .map_err(|error| NexusError::Invalid(error.message))?;

        let body_changed = result.message.body != original_body;
        let summary_changed = result.message.summary != original_summary;
        let mut metadata = result.message.metadata;
        // Hooks may transform the rendered text, but not the opaque transport envelope.
        if let Some(envelope) = bus_envelope {
            metadata.insert("busEnvelope".into(), envelope);
        }
        if !result.executed_by.is_empty() || body_changed || summary_changed {
            let mut hooks_meta = serde_json::Map::new();
            if !result.executed_by.is_empty() {
                hooks_meta.insert(
                    "executedBy".into(),
                    serde_json::to_value(&result.executed_by).unwrap_or_default(),
                );
            }
            if body_changed || summary_changed {
                let mut changed_by: Vec<String> = result
                    .executed_by
                    .iter()
                    .filter(|entry| {
                        let outcome = entry.outcome.to_ascii_lowercase();
                        outcome.contains("mutat")
                            || outcome.contains("modif")
                            || outcome.contains("chang")
                            || outcome.contains("rewrit")
                    })
                    .map(|entry| entry.hook_id.clone())
                    .collect();
                if changed_by.is_empty() {
                    changed_by = result
                        .executed_by
                        .iter()
                        .map(|entry| entry.hook_id.clone())
                        .collect();
                }
                if !changed_by.is_empty() {
                    hooks_meta.insert("changedBy".into(), serde_json::json!(changed_by));
                }
                // Record only boolean mutation flags — never persist pre-hook text that a hook
                // may have redacted or removed.
                if body_changed {
                    hooks_meta.insert("bodyChanged".into(), serde_json::json!(true));
                }
                if summary_changed {
                    hooks_meta.insert("summaryChanged".into(), serde_json::json!(true));
                }
            }
            let mut nexus_meta = metadata
                .get("_nexus")
                .and_then(serde_json::Value::as_object)
                .cloned()
                .unwrap_or_default();
            nexus_meta.insert("hooks".into(), serde_json::Value::Object(hooks_meta));
            metadata.insert("_nexus".into(), serde_json::Value::Object(nexus_meta));
        }
        Ok(EvaluatedSend {
            request: SendRequest {
                to: original_target,
                summary: result.message.summary,
                body: result.message.body,
                mention: result.message.mention,
                metadata: (!metadata.is_empty()).then_some(metadata),
                idempotency_key: req.idempotency_key,
                auto_reply: req.auto_reply,
            },
            timing: result.timing.unwrap_or(timing),
        })
    }

    async fn sender_kind(&self, caller: &Caller) -> Result<Kind, NexusError> {
        if is_human_owner_caller(caller) {
            return Ok(Kind::Human);
        }
        if let Some(kind) = self
            .sender_kinds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&caller.session)
            .copied()
        {
            return Ok(kind);
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT kind FROM sessions \
                 WHERE session_id = ?1 OR (name = ?2 \
                   AND NOT EXISTS (SELECT 1 FROM sessions WHERE session_id = ?1)) \
                 ORDER BY CASE WHEN session_id = ?1 THEN 0 ELSE 1 END, rowid DESC LIMIT 1",
                params![caller.session.0.clone(), caller.name.clone()],
            )
            .await
            .map_err(|error| NexusError::Store(error.to_string()))?;
        let raw = match rows
            .next()
            .await
            .map_err(|error| NexusError::Store(error.to_string()))?
        {
            Some(row) => row
                .get::<String>(0)
                .map_err(|error| NexusError::Store(error.to_string()))?,
            None => "agent".to_string(),
        };
        let (_, kind) = entity_kind::parse(&raw)
            .ok_or_else(|| NexusError::Invalid(format!("unknown session entity kind: {raw}")))?;
        self.sender_kinds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(caller.session.clone(), kind);
        Ok(kind)
    }

    async fn ack_for_idempotency_key(
        &self,
        caller: &Caller,
        key: &str,
    ) -> Result<Option<Ack>, NexusError> {
        if self.store.has_split_authority() && key.starts_with("bus:") {
            let mut rows = self
                .store
                .identity_conn()
                .query(
                    "SELECT result FROM bus_receipts WHERE owner=?1 AND k=?2 AND expires>?3",
                    params![
                        crate::agent::receipt_owner(caller),
                        key,
                        nexus_common::now()
                    ],
                )
                .await
                .map_err(store_row_err)?;
            if let Some(row) = rows.next().await.map_err(store_row_err)? {
                return Ok(Some(Ack {
                    message_id: MessageId(row.get(0).map_err(store_row_err)?),
                    fanout: Some(1),
                    recipient_availability: None,
                }));
            }
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id FROM messages \
                 WHERE sender_session_id = ?1 AND idempotency_key = ?2 \
                 ORDER BY created_at DESC LIMIT 1",
                params![caller.session.0.clone(), key],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        match rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            Some(row) => {
                let id = MessageId(row.get::<String>(0).map_err(store_row_err)?);
                Ok(Some(self.ack_for_message_id(id).await?))
            }
            None => Ok(None),
        }
    }

    async fn ack_for_legacy_duplicate(
        &self,
        caller: &Caller,
        scope: Scope,
        to_name: &str,
        body: &str,
        created_at: i64,
    ) -> Result<Option<Ack>, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT message_id FROM messages \
                 WHERE sender_session_id = ?1 AND kind = ?2 AND to_name = ?3 \
                   AND body = ?4 AND created_at >= ?5 \
                 ORDER BY created_at DESC LIMIT 1",
                params![
                    caller.session.0.clone(),
                    scope_token(scope),
                    to_name,
                    body,
                    created_at - LEGACY_DUPLICATE_WINDOW_MS
                ],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        match rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            Some(row) => {
                let id = MessageId(row.get::<String>(0).map_err(store_row_err)?);
                Ok(Some(self.ack_for_message_id(id).await?))
            }
            None => Ok(None),
        }
    }

    async fn ack_for_message_id(&self, message_id: MessageId) -> Result<Ack, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM in_flight WHERE message_id = ?1",
                params![message_id.0.clone()],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        let fanout = match rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            Some(row) => row.get::<i64>(0).map_err(store_row_err)?,
            None => 0,
        };
        Ok(Ack {
            message_id,
            fanout: Some(fanout.max(0) as u32),
            recipient_availability: None,
        })
    }

    /// On thread join, deliver one notification to the new member: the recent tail plus how to
    /// pull/search the full history. History itself is never re-delivered because a full-history
    /// backfill can flood the injection queue and head-of-line block live traffic.
    async fn send_thread_join_brief(
        &self,
        caller: &Caller,
        thread_id: &nexus_contracts::ids::ThreadId,
        thread_name: &str,
        recipient: &Recipient,
    ) -> Result<(), NexusError> {
        const TAIL: i64 = 5;
        const EXCERPT: usize = 160;

        let mut rows = self
            .store
            .conn
            .query(
                "SELECT from_name, body,                         (SELECT COUNT(*) FROM messages                          WHERE project = ?1 AND kind = 'thread' AND thread_id = ?2) AS total                  FROM messages                  WHERE project = ?1 AND kind = 'thread' AND thread_id = ?2                  ORDER BY created_at DESC, message_id DESC LIMIT ?3",
                params![caller.project.clone(), thread_id.0.clone(), TAIL],
            )
            .await
            .map_err(store_row_err)?;
        let mut tail: Vec<(String, String)> = Vec::new();
        let mut total: i64 = 0;
        while let Some(row) = rows.next().await.map_err(store_row_err)? {
            let from: String = row.get(0).map_err(store_row_err)?;
            let body: String = row.get(1).map_err(store_row_err)?;
            total = row.get(2).map_err(store_row_err)?;
            tail.push((from, body));
        }
        drop(rows);
        tail.reverse(); // oldest → newest

        let mut body =
            format!("You joined thread \"{thread_name}\" ({total} prior posts). Recent tail:\n");
        if tail.is_empty() {
            body.push_str("(no prior posts)\n");
        }
        for (from, text) in &tail {
            let one_line = text.replace('\n', " ");
            let excerpt: String = one_line.chars().take(EXCERPT).collect();
            let ellipsis = if one_line.chars().count() > EXCERPT {
                "…"
            } else {
                ""
            };
            body.push_str(&format!("[{from}] {excerpt}{ellipsis}\n"));
        }
        body.push_str(&format!(
            "Prior history is not re-delivered. Pull it on demand: `nexus msg history --thread {thread_name} --limit N` · `nexus msg search \"<terms>\" --thread {thread_name}`."
        ));

        let message_id = nexus_common::new_message_id();
        let created_at = nexus_common::now();
        // The drain deserializes messages.provenance as JSON — it must never be NULL.
        let provenance = nexus_contracts::Provenance {
            from: "nexus".to_string(),
            kind: nexus_contracts::Kind::Notification,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: Some(thread_name.to_string()),
            topic: None,
            stamp: None,
        };
        let provenance_json =
            serde_json::to_string(&provenance).map_err(|e| NexusError::Store(e.to_string()))?;
        let summary = format!("joined thread {thread_name}");
        let mut batch = String::new();
        push_stmt(
            &mut batch,
            format!(
                "INSERT INTO messages (message_id, from_name, kind, to_name, summary, body, \
                 provenance, project, created_at, to_agent_id) \
                 VALUES ({}, 'nexus', 'notification', {}, {}, {}, {}, {}, {}, {})",
                literal(&message_id.0),
                opt_literal(recipient.name.as_deref()),
                literal(&summary),
                literal(&body),
                literal(&provenance_json),
                literal(&caller.project),
                created_at,
                opt_literal(recipient.agent_id.as_ref().map(|id| id.0.as_str()))
            ),
        );
        if !self.store.has_split_authority() {
            push_stmt(
                &mut batch,
                format!(
                    "INSERT INTO messages_fts (rowid, summary, body) \
                     VALUES ((SELECT rowid FROM messages WHERE message_id = {}), {}, {})",
                    literal(&message_id.0),
                    literal(&summary),
                    literal(&body)
                ),
            );
        }
        push_stmt(
            &mut batch,
            format!(
                "INSERT OR IGNORE INTO in_flight (in_flight_id, message_id, recipient_session, \
                 recipient_agent_id, state) VALUES ({}, {}, {}, {}, 'pending')",
                literal(&nexus_common::new_message_id().0),
                literal(&message_id.0),
                literal(&recipient.session.0),
                opt_literal(recipient.agent_id.as_ref().map(|id| id.0.as_str()))
            ),
        );
        self.store
            .execute_write_batch("thread_join_brief", &batch)
            .await?;
        for effect in Messages::new(&self.store)
            .gateway_projection_effects(&message_id)
            .await?
        {
            self.events.project(effect).await;
        }
        self.realtime
            .enqueue(&recipient.session, &message_id)
            .await
            .map_err(NexusError::from)?;
        Ok(())
    }

    /// Append a metadata-only action developer event without letting telemetry failures fail the
    /// command handler. These rows are observational and never wake or inject agent turns.
    async fn append_action_best_effort(
        &self,
        topic: &str,
        action: &str,
        caller: &Caller,
        thread_name: Option<&str>,
        session_id: Option<&str>,
        data: serde_json::Value,
    ) {
        if let Err(error) = DeveloperEvents::new(&self.store)
            .append_action(
                topic,
                action,
                Some(&caller.name),
                thread_name,
                caller.agent_id.as_ref().map(|id| id.0.as_str()),
                session_id,
                data,
                (self.now)(),
            )
            .await
        {
            tracing::warn!(
                target: "nexus_bus::developer_events",
                action,
                topic,
                error = ?error,
                "failed to append action developer event"
            );
        }
    }

    async fn project_thread_state(&self, name: &str) -> Result<(), NexusError> {
        let threads = Threads::new(&self.store);
        let row = threads
            .find_any_by_name(name)
            .await?
            .ok_or_else(|| NexusError::NotFound(format!("thread:{name}")))?;
        for effect in thread_projection_effects(&self.store, &row).await? {
            self.events.project(effect).await;
        }
        Ok(())
    }

    async fn project_deleted_thread(&self, thread_id: &str, name: &str, project: &str) {
        let payload = serde_json::json!({
            "threadId": thread_id,
            "name": name,
            "project": project,
            "deleted": true,
        });
        self.events
            .project(projection_effect(
                "thread",
                nexus_contracts::GatewayProjectionKind::ThreadDeclared,
                payload,
            ))
            .await;
    }

    async fn project_topic_state(&self, topic: &str) -> Result<(), NexusError> {
        let mut topic_rows = self
            .store
            .conn
            .query(
                "SELECT topic, project, created_at FROM topics WHERE topic = ?1 LIMIT 1",
                params![topic],
            )
            .await
            .map_err(store_row_err)?;
        let Some(row) = topic_rows.next().await.map_err(store_row_err)? else {
            return Err(NexusError::NotFound(format!("topic:{topic}")));
        };
        let topic_name = row.get::<String>(0).map_err(store_row_err)?;
        let project = row.get::<String>(1).map_err(store_row_err)?;
        let created_at = row.get::<i64>(2).map_err(store_row_err)?;
        drop(topic_rows);
        self.events
            .project(projection_effect(
                "topic",
                nexus_contracts::GatewayProjectionKind::TopicDeclared,
                serde_json::json!({
                    "topic": topic_name,
                    "project": project,
                    "createdAt": created_at,
                }),
            ))
            .await;

        let mut rows = self
            .store
            .conn
            .query(
                "SELECT subscriber_session, subscriber_agent_id, sub_group, cursor, subscribed_at \
                 FROM subscriptions WHERE topic = ?1 \
                 ORDER BY COALESCE(subscriber_agent_id, subscriber_session), subscribed_at",
                params![topic],
            )
            .await
            .map_err(store_row_err)?;
        let mut subscribers = Vec::new();
        while let Some(row) = rows.next().await.map_err(store_row_err)? {
            subscribers.push(serde_json::json!({
                "sessionId": row.get::<String>(0).map_err(store_row_err)?,
                "agentId": row.get::<Option<String>>(1).map_err(store_row_err)?,
                "group": row.get::<Option<String>>(2).map_err(store_row_err)?,
                "cursor": row.get::<i64>(3).map_err(store_row_err)?,
                "subscribedAt": row.get::<i64>(4).map_err(store_row_err)?,
            }));
        }
        self.events
            .project(projection_effect(
                "topic-subscription",
                nexus_contracts::GatewayProjectionKind::TopicSubscriptionChanged,
                serde_json::json!({
                    "topic": topic,
                    "project": project,
                    "subscribers": subscribers,
                }),
            ))
            .await;
        Ok(())
    }
}

/// The canonical `thread.declared` and `thread.membership.changed` effects for one thread, in
/// that order. Live thread changes and the daemon's post-gap state republish (T-1004) share them.
pub async fn thread_projection_effects(
    store: &Store,
    row: &ThreadRow,
) -> Result<Vec<nexus_contracts::GatewayProjectionEffect>, NexusError> {
    let members = Threads::new(store).members(&row.thread_id).await?;
    let declared = serde_json::json!({
        "threadId": row.thread_id.0,
        "name": row.name,
        "project": row.project,
        "topic": row.topic,
        "description": row.description,
        "createdBy": row.created_by,
        "createdAt": row.created_at,
        "archivedAt": row.archived_at,
    });
    let membership = serde_json::json!({
        "threadId": row.thread_id.0,
        "name": row.name,
        "members": members,
        "project": row.project,
    });
    Ok(vec![
        projection_effect(
            "thread",
            nexus_contracts::GatewayProjectionKind::ThreadDeclared,
            declared,
        ),
        projection_effect(
            "thread-membership",
            nexus_contracts::GatewayProjectionKind::ThreadMembershipChanged,
            membership,
        ),
    ])
}

fn projection_effect(
    prefix: &str,
    kind: nexus_contracts::GatewayProjectionKind,
    payload: serde_json::Value,
) -> nexus_contracts::GatewayProjectionEffect {
    static NEXT_PROJECTION_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let canonical = serde_json::to_vec(&payload).unwrap_or_default();
    let digest = Sha256::digest(&canonical);
    let seq = NEXT_PROJECTION_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let occurred_at = now();
    nexus_contracts::GatewayProjectionEffect {
        // Repeating a previously-seen thread/topic state (e.g. add -> remove back to the prior
        // member list) is still a new committed transition and must never be dropped as duplicate.
        event_id: format!("{prefix}:{occurred_at}:{seq}:{digest:x}"),
        occurred_at,
        kind,
        payload,
    }
}

fn normalized_idempotency_key(key: Option<&str>) -> Option<&str> {
    key.map(str::trim).filter(|key| !key.is_empty())
}

fn hook_evaluation_id(caller: &Caller, idempotency_key: Option<&str>) -> String {
    match normalized_idempotency_key(idempotency_key) {
        Some(key) => {
            let mut digest = Sha256::new();
            digest.update(b"nexus.hooks.before_send.v1\0");
            digest.update(
                caller
                    .agent_id
                    .as_ref()
                    .map(|agent_id| agent_id.0.as_str())
                    .unwrap_or(&caller.session.0)
                    .as_bytes(),
            );
            digest.update(b"\0");
            digest.update(key.as_bytes());
            format!("he_{:x}", digest.finalize())
        }
        None => nexus_common::new_message_id().0.replacen("m_", "he_", 1),
    }
}

fn notify_hook_target(target: &NotifyTarget, resolved: &Resolved) -> SendTarget {
    match target {
        NotifyTarget::Agent { agent_id } => SendTarget::dm_agent(agent_id.clone(), None),
        NotifyTarget::Name { name } | NotifyTarget::Group { group: name } => {
            SendTarget::dm_name(name)
        }
        NotifyTarget::Thread { thread } => SendTarget::Post {
            thread: thread.clone(),
        },
        NotifyTarget::Auto { value } => match resolved {
            Resolved::Thread(_, _) => SendTarget::Post {
                thread: value.clone(),
            },
            _ => SendTarget::dm_name(value),
        },
    }
}

pub(crate) fn is_human_owner_caller(caller: &Caller) -> bool {
    caller.agent_id.is_none()
        && (caller.session.0 == "local-operator"
            || (caller.tier == nexus_contracts::enums::Tier::Admin
                && caller.access.as_deref() == Some("owner")
                && caller.session.0.starts_with("dvs_")
                && caller.session.0.len() > 4
                && caller
                    .principal_id
                    .as_deref()
                    .is_some_and(|p| p.starts_with("owner:") && p.len() > 6)))
}

fn resolved_agent_id(resolved: &Resolved) -> Option<nexus_contracts::AgentId> {
    match resolved {
        Resolved::Dm(recipient) => recipient.agent_id.clone(),
        Resolved::LocalOperatorDm { .. }
        | Resolved::Thread(_, _)
        | Resolved::Topic(_, _)
        | Resolved::Group(_, _) => None,
    }
}

fn reap_expired_prepared(prepared: &mut HashMap<String, PreparedSendEntry>, now_ms: i64) {
    prepared.retain(|_, entry| {
        entry.committing
            || now_ms < entry.prepared_at
            || now_ms.saturating_sub(entry.prepared_at) <= PREPARED_SEND_TTL_MS
    });
}

fn scope_token(scope: Scope) -> &'static str {
    match scope {
        Scope::Dm => "dm",
        Scope::Thread => "thread",
        Scope::Topic => "topic",
    }
}

fn store_row_err(err: libsql::Error) -> NexusError {
    NexusError::Store(err.to_string())
}

fn is_unique_constraint(err: &NexusError) -> bool {
    match err {
        NexusError::Store(msg) => {
            msg.contains("UNIQUE constraint failed") || msg.contains("constraint failed")
        }
        _ => false,
    }
}

#[async_trait::async_trait]
impl BusPort for Bus {
    async fn resolve_reply_target(&self, caller: &Caller) -> PortResult<ReplyTarget> {
        to_port(self.router.resolve_reply_target(caller).await)
    }

    async fn preflight_send(&self, caller: &Caller, req: &SendRequest) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            validate_send_request(req).map_err(|e| NexusError::Invalid(e.message))?;
            self.router.resolve(caller, &req.to).await?;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn prepare_send(
        &self,
        caller: &Caller,
        req: SendRequest,
        sender_kind: Option<Kind>,
    ) -> PortResult<PreparedBusSend> {
        let provenance = VerifiedMessageProvenance {
            kind: sender_kind,
            ..Default::default()
        };
        to_port(self.prepare_send_inner(caller, req, provenance).await)
    }

    async fn prepare_send_with_provenance(
        &self,
        caller: &Caller,
        req: SendRequest,
        provenance: nexus_contracts::message::VerifiedMessageProvenance,
    ) -> PortResult<PreparedBusSend> {
        to_port(
            self.prepare_send_inner(caller, req, provenance).await,
        )
    }

    async fn prepare_notify(
        &self,
        caller: &Caller,
        req: NotifySendRequest,
    ) -> PortResult<PreparedBusSend> {
        to_port(
            self.prepare_notify_inner(
                caller,
                req,
                nexus_contracts::message::VerifiedMessageProvenance::default(),
            )
            .await,
        )
    }

    async fn prepare_notify_with_provenance(
        &self,
        caller: &Caller,
        req: NotifySendRequest,
        provenance: nexus_contracts::message::VerifiedMessageProvenance,
    ) -> PortResult<PreparedBusSend> {
        to_port(self.prepare_notify_inner(caller, req, provenance).await)
    }

    async fn prepared_hold_agent(
        &self,
        caller: &Caller,
        prepared: &PreparedBusSend,
    ) -> PortResult<Option<AgentId>> {
        to_port(self.prepared_hold_agent_inner(caller, prepared))
    }

    async fn commit_prepared(&self, caller: &Caller, prepared: PreparedBusSend) -> PortResult<Ack> {
        to_port(self.commit_prepared_inner(caller, prepared).await)
    }

    async fn discard_prepared(&self, caller: &Caller, prepared: PreparedBusSend) -> PortResult<()> {
        to_port(self.discard_prepared_inner(caller, prepared))
    }

    async fn send(&self, caller: &Caller, req: SendRequest) -> PortResult<Ack> {
        to_port(self.send_inner(caller, req, None).await)
    }

    async fn send_with_expected_thread_id(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<Ack> {
        to_port(
            self.send_inner_checked(caller, req, None, expected_thread_id)
                .await,
        )
    }

    async fn send_with_expected_thread_id_and_kind(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
        sender_kind: Option<Kind>,
    ) -> PortResult<Ack> {
        to_port(
            self.send_inner_checked(caller, req, sender_kind, expected_thread_id)
                .await,
        )
    }

    async fn send_with_expected_thread_id_and_provenance(
        &self,
        caller: &Caller,
        req: SendRequest,
        expected_thread_id: Option<String>,
        provenance: nexus_contracts::message::VerifiedMessageProvenance,
    ) -> PortResult<Ack> {
        self.send_in_context(
            caller,
            req,
            SendContext {
                expected_thread_id,
                provenance,
                answers: Vec::new(),
            },
        )
        .await
    }

    async fn send_in_context(
        &self,
        caller: &Caller,
        req: SendRequest,
        context: SendContext,
    ) -> PortResult<Ack> {
        let result = async {
            let prepared = self
                .prepare_send_inner_checked(caller, req, context)
                .await?;
            self.commit_prepared_inner(caller, prepared).await
        }
        .await;
        to_port(result)
    }

    async fn send_with_kind(
        &self,
        caller: &Caller,
        req: SendRequest,
        kind: Kind,
    ) -> PortResult<Ack> {
        to_port(self.send_inner(caller, req, Some(kind)).await)
    }

    async fn notify(&self, caller: &Caller, req: NotifySendRequest) -> PortResult<Ack> {
        to_port(self.notify_inner(caller, req).await)
    }

    async fn preflight_notify_target(
        &self,
        caller: &Caller,
        target: &NotifyTarget,
    ) -> PortResult<Option<nexus_contracts::AgentId>> {
        let result =
            self.router
                .resolve_notify(caller, target)
                .await
                .map(|resolved| match resolved {
                    Resolved::Dm(recipient) => recipient.agent_id,
                    Resolved::LocalOperatorDm { .. }
                    | Resolved::Thread(_, _)
                    | Resolved::Topic(_, _)
                    | Resolved::Group(_, _) => None,
                });
        to_port(result)
    }

    async fn create_thread(&self, caller: &Caller, req: CreateThreadRequest) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            let threads = Threads::new(&self.store);
            if threads.find_any_by_name(&req.name).await?.is_some() {
                return Err(NexusError::DuplicateName(req.name.clone()));
            }
            let thread_id = new_thread_id();
            threads
                .create(&thread_id, &req.name, &caller.project, &caller.name)
                .await?;
            // The creator is always a member; plus any initial members.
            threads.add_member(&thread_id, &caller.name).await?;
            for m in &req.members {
                threads.add_member(&thread_id, m).await?;
            }
            let members = threads.members(&thread_id).await?;
            self.append_action_best_effort(
                &format!("sys.thread.{}", req.name),
                "thread.create",
                caller,
                Some(&req.name),
                Some(caller.session.0.as_str()),
                serde_json::json!({
                    "thread": req.name.clone(),
                    "members": members.clone(),
                }),
            )
            .await;
            self.project_thread_state(&req.name).await?;
            self.events
                .emit(WsEvent::ThreadCreated {
                    thread: req.name.clone(),
                    members,
                })
                .await;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn join_thread(&self, caller: &Caller, req: JoinThreadRequest) -> PortResult<()> {
        to_port(self.member_change(caller, &req.name, true).await)
    }

    async fn leave_thread(&self, caller: &Caller, req: LeaveThreadRequest) -> PortResult<()> {
        to_port(self.member_change(caller, &req.name, false).await)
    }

    async fn archive_thread(&self, caller: &Caller, req: ArchiveThreadRequest) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            Threads::new(&self.store).archive(&req.name).await?;
            self.append_action_best_effort(
                &format!("sys.thread.{}", req.name),
                "thread.archive",
                caller,
                Some(&req.name),
                None,
                serde_json::json!({ "thread": req.name.clone() }),
            )
            .await;
            self.project_thread_state(&req.name).await?;
            self.events
                .emit(WsEvent::ThreadMemberChanged {
                    thread: req.name,
                    members: Vec::new(),
                })
                .await;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn delete_thread(&self, caller: &Caller, req: DeleteThreadRequest) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            let threads = Threads::new(&self.store);
            let deleted = threads
                .delete_checked(&req.name, req.expected_thread_id.as_deref())
                .await?;
            self.append_action_best_effort(
                &format!("sys.thread.{}", req.name),
                "thread.delete",
                caller,
                Some(&req.name),
                None,
                serde_json::json!({ "thread": req.name.clone() }),
            )
            .await;
            self.project_deleted_thread(&deleted.thread_id.0, &deleted.name, &deleted.project)
                .await;
            self.events
                .emit(WsEvent::ThreadMemberChanged {
                    thread: req.name,
                    members: Vec::new(),
                })
                .await;
            Ok(())
        }
        .await;
        to_port(result)
    }

    /// Rename a thread by global name. Admin-only and collision-safe; the thread id and
    /// memberships stay intact, only the display name changes.
    async fn rename_thread(&self, caller: &Caller, req: RenameThreadRequest) -> PortResult<()> {
        self.rename_thread_checked(caller, req, None).await
    }

    async fn rename_thread_checked(&self, caller: &Caller, req: RenameThreadRequest, expected: Option<String>) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            nexus_identity::permissions::authorize(caller, "thread.write")?;

            if expected.is_none() && req.name == req.new_name {
                return Ok(());
            }

            let threads = Threads::new(&self.store);
            let current = threads
                .find_any_by_name(&req.name)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("thread:{}", req.name)))?;
            if expected.is_some_and(|id| id != current.thread_id.0) {
                return Err(NexusError::Conflict("thread identity changed".into()));
            }
            if let Some(existing) = threads.find_any_by_name(&req.new_name).await? {
                if existing.thread_id != current.thread_id {
                    return Err(NexusError::DuplicateName(req.new_name.clone()));
                }
            }
            threads.rename_checked(&current.thread_id, &req.name, &req.new_name).await?;
            self.append_action_best_effort(
                &format!("sys.thread.{}", req.new_name),
                "thread.rename",
                caller,
                Some(&req.new_name),
                None,
                serde_json::json!({
                    "oldName": req.name.clone(),
                    "newName": req.new_name.clone(),
                }),
            )
            .await;
            if let Err(error) = self.project_thread_state(&req.new_name).await {
                tracing::error!(%error, "thread projection failed after committed rename");
            }
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn add_thread_member(&self, caller: &Caller, req: ThreadMemberRequest) -> PortResult<()> {
        to_port(
            self.member_change_named_checked(caller, &req.name, &req.member, true, None, None)
                .await,
        )
    }

    async fn add_thread_member_checked(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<()> {
        to_port(
            self.member_change_named_checked(
                caller,
                &req.name,
                &req.member,
                true,
                None,
                expected_thread_id.as_deref(),
            )
            .await,
        )
    }

    async fn remove_thread_member(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
    ) -> PortResult<()> {
        to_port(
            self.member_change_named_checked(caller, &req.name, &req.member, false, None, None)
                .await,
        )
    }

    async fn remove_thread_member_checked(
        &self,
        caller: &Caller,
        req: ThreadMemberRequest,
        expected_thread_id: Option<String>,
    ) -> PortResult<()> {
        to_port(
            self.member_change_named_checked(
                caller,
                &req.name,
                &req.member,
                false,
                None,
                expected_thread_id.as_deref(),
            )
            .await,
        )
    }

    async fn threads(&self, _caller: &Caller) -> PortResult<ThreadListResponse> {
        let result: Result<ThreadListResponse, NexusError> = async {
            let threads = Threads::new(&self.store);
            let developer_events = DeveloperEvents::new(&self.store);
            let mut out = Vec::new();
            for row in threads.list().await? {
                let members = threads.members(&row.thread_id).await?;
                let latest_seq = developer_events
                    .latest_seq(&format!("sys.message.thread.{}", row.name))
                    .await?;
                out.push(ThreadSummary {
                    thread_id: Some(row.thread_id.0),
                    name: row.name,
                    topic: row.topic,
                    description: row.description,
                    members,
                    last_at: None,
                    latest_seq: Some(latest_seq),
                });
            }
            Ok(ThreadListResponse { threads: out })
        }
        .await;
        to_port(result)
    }

    async fn thread_members(
        &self,
        _caller: &Caller,
        req: ThreadMembersRequest,
    ) -> PortResult<ThreadMembersResponse> {
        let result: Result<ThreadMembersResponse, NexusError> = async {
            let threads = Threads::new(&self.store);
            let row = threads
                .find_active_any_by_name(&req.name)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("thread:{}", req.name)))?;
            let members = threads.members(&row.thread_id).await?;
            Ok(ThreadMembersResponse {
                name: req.name,
                members,
            })
        }
        .await;
        to_port(result)
    }

    async fn subscribe(
        &self,
        caller: &Caller,
        req: SubscribeRequest,
    ) -> PortResult<SubscribeResponse> {
        let result: Result<SubscribeResponse, NexusError> = async {
            let topics = Topics::new(&self.store);
            topics.ensure(&req.topic, &caller.project).await?;
            let cursor = topics
                .subscribe(&req.topic, &caller.session.0, req.group.as_deref())
                .await?;
            self.append_action_best_effort(
                &format!("sys.topic.{}", req.topic),
                "topic.subscribe",
                caller,
                None,
                Some(&caller.session.0),
                serde_json::json!({
                    "topic": req.topic.clone(),
                    "group": req.group.clone(),
                }),
            )
            .await;
            self.project_topic_state(&req.topic).await?;
            Ok(SubscribeResponse {
                topic: req.topic,
                cursor,
            })
        }
        .await;
        to_port(result)
    }

    async fn unsubscribe(&self, caller: &Caller, req: UnsubscribeRequest) -> PortResult<()> {
        let result: Result<(), NexusError> = async {
            Topics::new(&self.store)
                .unsubscribe(&req.topic, &caller.session.0)
                .await?;
            self.append_action_best_effort(
                &format!("sys.topic.{}", req.topic),
                "topic.unsubscribe",
                caller,
                None,
                Some(&caller.session.0),
                serde_json::json!({ "topic": req.topic.clone() }),
            )
            .await;
            self.project_topic_state(&req.topic).await?;
            Ok(())
        }
        .await;
        to_port(result)
    }

    async fn topics(&self, caller: &Caller) -> PortResult<TopicListResponse> {
        let result: Result<TopicListResponse, NexusError> = async {
            let topics = Topics::new(&self.store);
            let mut out = Vec::new();
            for t in topics.list(&caller.project).await? {
                let subscribers = topics.subscriber_count(&t).await?;
                out.push(TopicSummary {
                    topic: t,
                    subscribers,
                });
            }
            Ok(TopicListResponse { topics: out })
        }
        .await;
        to_port(result)
    }
}

impl Bus {
    /// Join (`add = true`) or leave (`add = false`) a thread as the caller, emitting
    /// `thread.member.changed`.
    async fn member_change(
        &self,
        caller: &Caller,
        name: &str,
        add: bool,
    ) -> Result<(), NexusError> {
        let member = caller.name.clone();
        let action = if add { "thread.join" } else { "thread.leave" };
        self.member_change_named_checked(caller, name, &member, add, Some(action), None)
            .await
    }

    /// Add (`add = true`) or remove (`add = false`) a SPECIFIC `member` to/from a thread,
    /// atomically enforcing `expected_thread_id` (when supplied) inside the membership write
    /// transaction and emitting `thread.member.changed`.
    async fn member_change_named_checked(
        &self,
        caller: &Caller,
        name: &str,
        member: &str,
        add: bool,
        action: Option<&str>,
        expected_thread_id: Option<&str>,
    ) -> Result<(), NexusError> {
        let threads = Threads::new(&self.store);
        let row = if add {
            let (row, added) = threads
                .add_member_checked(name, member, expected_thread_id)
                .await?;
            if added {
                if let Some(recipient) = self.router.member_recipient(caller, member).await? {
                    self.send_thread_join_brief(caller, &row.thread_id, name, &recipient)
                        .await?;
                }
            }
            row
        } else {
            threads
                .remove_member_checked(name, member, expected_thread_id)
                .await?
        };
        let members = threads.members(&row.thread_id).await?;
        if let Some(action) = action {
            self.append_action_best_effort(
                &format!("sys.thread.{name}"),
                action,
                caller,
                Some(name),
                None,
                serde_json::json!({
                    "thread": name,
                    "member": member,
                }),
            )
            .await;
        }
        self.events
            .project(projection_effect(
                "thread-membership",
                nexus_contracts::GatewayProjectionKind::ThreadMembershipChanged,
                serde_json::json!({
                    "threadId": row.thread_id.0,
                    "name": name,
                    "members": members.clone(),
                    "project": row.project,
                }),
            ))
            .await;
        self.events
            .emit(WsEvent::ThreadMemberChanged {
                thread: name.to_string(),
                members,
            })
            .await;
        Ok(())
    }
}
