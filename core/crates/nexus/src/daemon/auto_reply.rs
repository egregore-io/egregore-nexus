//! Daemon auto-reply engine for bus-triggered headless ACP turns (`T-954`).
//!
//! Invoked when a bus-triggered headless ACP turn completes cleanly. Filters eligible inbound
//! origins according to the agent's `auto_reply` policy (`off` | `humans` | `all`), enforces loop
//! protection (`auto_reply == true` never triggers another auto-reply), duplicate-send suppression,
//! sliding-window rate limiting, and the `before_auto_reply` hook/policy seam before emitting one
//! `auto_reply: true` reply per distinct eligible origin conversation.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use libsql::params;
use nexus_common::{now, NexusError};
use nexus_contracts::ids::{AgentId, MessageId, SessionId, ThreadId};
use nexus_contracts::{
    is_remote_qualified_name, AutoReplyHookPort, AutoReplyMode, BeforeAutoReplyAction, BusPort,
    BusTurnCompletionObserver, BusTurnOutcome, BusTurnToken, Caller, CommittedExplicitSend,
    CompletedBusTurn, ContractError, ExplicitSendObserver, ExplicitSendTarget, HookAutoReplyOrigin,
    HookBeforeAutoReplyRequest, Kind, Locality, Scope, SendContext, SendRequest, SendTarget, Tier,
};
use nexus_store::repos::{
    message_metadata_is_auto_reply, try_resolve_agent_auto_reply, AgentRuntimes, Agents, Sessions,
    Threads,
};
use nexus_store::Store;

use crate::cli::gateway_read_client::{GatewayLocalAuth, GatewayReadClient};

const DEFAULT_RATE_LIMIT_MAX_REPLIES: usize = 10;
const DEFAULT_RATE_LIMIT_WINDOW_MS: i64 = 60_000;
const MAX_EXPLICIT_SENDS_PER_TURN: usize = 256;
const MAX_INBOUND_SNAPSHOTS_PER_TURN: usize = nexus_contracts::MAX_ANSWERED_MESSAGES;
const MAX_ACTIVE_TURNS_PER_SESSION: usize = 16;

/// Rate-limit configuration for per-agent auto-replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoReplyRateLimitConfig {
    pub max_replies: usize,
    pub window_ms: i64,
}

impl Default for AutoReplyRateLimitConfig {
    fn default() -> Self {
        Self {
            max_replies: DEFAULT_RATE_LIMIT_MAX_REPLIES,
            window_ms: DEFAULT_RATE_LIMIT_WINDOW_MS,
        }
    }
}

/// Bounded per-agent sliding-window rate limiter for auto-replies.
#[derive(Debug, Default)]
pub struct AutoReplyRateLimiter {
    config: RwLock<AutoReplyRateLimitConfig>,
    windows: Mutex<HashMap<String, VecDeque<i64>>>,
}

impl AutoReplyRateLimiter {
    pub fn new(config: AutoReplyRateLimitConfig) -> Self {
        Self {
            config: RwLock::new(config),
            windows: Mutex::new(HashMap::new()),
        }
    }

    pub fn set_config(&self, config: AutoReplyRateLimitConfig) {
        *self.config.write().expect("rate limit config poisoned") = config;
    }

    /// Attempt to consume one rate-limit slot for `agent_key` at `now_ms`.
    pub fn try_acquire(&self, agent_key: &str, now_ms: i64) -> bool {
        let cfg = *self.config.read().expect("rate limit config poisoned");
        if cfg.max_replies == 0 {
            return false;
        }
        let cutoff = now_ms.saturating_sub(cfg.window_ms.max(0));
        let mut windows = self.windows.lock().expect("rate limit windows poisoned");
        let entries = windows.entry(agent_key.to_string()).or_default();
        while entries.front().is_some_and(|&ts| ts < cutoff) {
            entries.pop_front();
        }
        if entries.len() >= cfg.max_replies {
            return false;
        }
        entries.push_back(now_ms);
        true
    }
}

#[derive(Debug, Clone)]
struct LoadedInboundMessage {
    id: MessageId,
    scope: Scope,
    from_name: String,
    from_agent_id: Option<AgentId>,
    sender_kind: Kind,
    thread_id: Option<ThreadId>,
    metadata_json: Option<String>,
    batch_auto_reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum OriginKey {
    RemoteDm(String),
    LocalDmAgent(String),
    LocalDmName(String),
    ThreadId(String),
}

#[derive(Debug, Clone)]
struct OriginGroup {
    key: OriginKey,
    scope: Scope,
    origin: HookAutoReplyOrigin,
    target: SendTarget,
    triggering_message_ids: Vec<MessageId>,
    local_dm_agent_id: Option<String>,
    local_dm_name: Option<String>,
    remote_dm_name: Option<String>,
    thread_id: Option<String>,
}

#[derive(Debug, Clone)]
enum RecordedExplicitTarget {
    LocalDm {
        recipient_agent_id: Option<String>,
        recipient_name: String,
    },
    ThreadId(String),
}

#[derive(Debug, Clone)]
struct RecordedExplicitSend {
    target: RecordedExplicitTarget,
    created_at_ms: i64,
}

#[derive(Debug)]
struct ActiveTurnState {
    session_id: SessionId,
    agent_id: Option<AgentId>,
    inbound_snapshots: HashMap<MessageId, LoadedInboundMessage>,
    explicit_sends: Vec<RecordedExplicitSend>,
    witness_overflow: bool,
    activated: bool,
}

#[derive(Debug, Default)]
struct ActiveTurnsRegistry {
    by_token: HashMap<BusTurnToken, ActiveTurnState>,
    session_enrolled: HashMap<SessionId, VecDeque<BusTurnToken>>,
    owned_by_session: HashMap<SessionId, BusTurnToken>,
}

/// Concrete daemon engine evaluating and sending auto-replies upon bus turn completion.
pub struct AutoReplyEngine {
    store: Arc<Store>,
    bus: Arc<dyn BusPort>,
    nexus_home: RwLock<PathBuf>,
    hook: RwLock<Option<Arc<dyn AutoReplyHookPort>>>,
    rate_limiter: Arc<AutoReplyRateLimiter>,
    active_turns: Mutex<ActiveTurnsRegistry>,
}

impl AutoReplyEngine {
    pub fn new(
        store: Arc<Store>,
        bus: Arc<dyn BusPort>,
        nexus_home: PathBuf,
        hook: Option<Arc<dyn AutoReplyHookPort>>,
    ) -> Self {
        Self {
            store,
            bus,
            nexus_home: RwLock::new(nexus_home),
            hook: RwLock::new(hook),
            rate_limiter: Arc::new(AutoReplyRateLimiter::default()),
            active_turns: Mutex::new(ActiveTurnsRegistry::default()),
        }
    }

    pub fn set_nexus_home(&self, nexus_home: PathBuf) {
        *self.nexus_home.write().expect("nexus_home lock poisoned") = nexus_home;
    }

    pub fn set_hook(&self, hook: Option<Arc<dyn AutoReplyHookPort>>) {
        *self.hook.write().expect("auto_reply hook lock poisoned") = hook;
    }

    pub fn set_rate_limit(&self, config: AutoReplyRateLimitConfig) {
        self.rate_limiter.set_config(config);
    }

    fn take_active_turn(
        &self,
        session_id: &SessionId,
        turn_token: BusTurnToken,
    ) -> Option<ActiveTurnState> {
        let mut registry = self
            .active_turns
            .lock()
            .expect("active_turns lock poisoned");
        let removed = registry.by_token.remove(&turn_token);
        if registry.owned_by_session.get(session_id) == Some(&turn_token) {
            registry.owned_by_session.remove(session_id);
        }
        if let Some(queue) = registry.session_enrolled.get_mut(session_id) {
            queue.retain(|&token| token != turn_token);
            if queue.is_empty() {
                registry.session_enrolled.remove(session_id);
            }
        }
        removed
    }

    async fn handle_completed_turn(&self, completed: CompletedBusTurn) {
        // Retire this turn's snapshots and explicit-send witnesses immediately on entry so every
        // early return (cancel, off, empty prose, policy failure) drops only this turn's state
        // without discarding unrelated active turns or any subsequent turn on the same session.
        let mut turn_state = self.take_active_turn(&completed.session_id, completed.turn_token);
        if completed.outcome != BusTurnOutcome::Completed {
            tracing::debug!(
                target: "nexus::auto_reply",
                session = %completed.session_id,
                outcome = ?completed.outcome,
                "suppressing auto-reply for non-completed bus turn"
            );
            return;
        }
        if completed.final_text.trim().is_empty() {
            tracing::debug!(
                target: "nexus::auto_reply",
                session = %completed.session_id,
                "suppressing auto-reply for empty/whitespace final assistant text"
            );
            return;
        }

        let sessions = Sessions::new(&self.store);
        let session_row = match sessions.find_by_session_id(&completed.session_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                tracing::debug!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    "skipping auto-reply for unknown session"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    error = %error,
                    "failed looking up session for auto-reply"
                );
                return;
            }
        };
        if !session_row.is_agent() {
            return;
        }

        let agent_id_str = session_row.agent_id.clone();
        let agent_row = match agent_id_str.as_deref() {
            Some(agent_id) => match Agents::new(&self.store).find_by_id(agent_id).await {
                Ok(Some(row)) => Some(row),
                Ok(None) => {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        session = %completed.session_id,
                        agent_id,
                        "durable agent record missing; suppressing auto-reply"
                    );
                    return;
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        session = %completed.session_id,
                        agent_id,
                        error = %error,
                        "failed reading durable agent policy; suppressing auto-reply"
                    );
                    return;
                }
            },
            None => None,
        };
        let runtime_row = match AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&completed.session_id.0)
            .await
        {
            Ok(row) => row,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    error = %error,
                    "failed reading runtime transport for auto-reply; suppressing"
                );
                return;
            }
        };

        // Only headless ACP turns run through `nexus-agent`, so fallback to `"acp"` when the
        // compatibility row omitted `transport`; explicit `"pty"` / `"mux"` / headed transports
        // resolve to `off` unless explicitly overridden in agent metadata.
        let effective_transport = runtime_row
            .as_ref()
            .and_then(|rt| rt.transport.as_deref())
            .or(session_row.transport.as_deref())
            .or(Some("acp"));
        let agent_metadata = agent_row
            .as_ref()
            .and_then(|row| row.metadata_json.as_deref());
        let mode = match try_resolve_agent_auto_reply(agent_metadata, effective_transport) {
            Ok(mode) => mode,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    agent_id = ?agent_id_str,
                    error = %error,
                    "unreadable or invalid agent auto_reply policy; suppressing"
                );
                return;
            }
        };
        if mode == AutoReplyMode::Off {
            tracing::debug!(
                target: "nexus::auto_reply",
                session = %completed.session_id,
                agent_id = ?agent_id_str,
                "auto_reply is off; skipping"
            );
            return;
        }

        let agent_name = agent_row
            .as_ref()
            .and_then(|row| row.name.clone())
            .or_else(|| session_row.name.clone())
            .or_else(|| agent_id_str.clone())
            .unwrap_or_else(|| completed.session_id.0.clone());
        let caller = Caller {
            session: session_row.session_id.clone(),
            name: agent_name.clone(),
            project: session_row.project.clone(),
            tier: Tier::Agent,
            locality: Locality::Local,
            access: session_row.access().ok().flatten(),
            principal_id: None,
            agent_id: agent_id_str.clone().map(AgentId),
        };

        let mut origins = match self
            .collect_eligible_origins(&completed.batch, mode, turn_state.as_mut())
            .await
        {
            Ok(groups) => groups,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    error = %error,
                    "failed resolving triggering origins for auto-reply"
                );
                return;
            }
        };
        if origins.is_empty() {
            return;
        }

        let nexus_home = self
            .nexus_home
            .read()
            .expect("nexus_home lock poisoned")
            .clone();
        let rate_key = agent_id_str
            .clone()
            .unwrap_or_else(|| completed.session_id.0.clone());
        let hook = self
            .hook
            .read()
            .expect("auto_reply hook lock poisoned")
            .clone();

        for group in origins.drain(..) {
            match self
                .already_replied_in_turn(
                    &group,
                    agent_id_str.as_deref(),
                    &agent_name,
                    completed.started_at_ms,
                    completed.completed_at_ms,
                    &nexus_home,
                    presented_client_key(&session_row).as_deref(),
                    turn_state.as_ref(),
                )
                .await
            {
                Ok(true) => {
                    tracing::debug!(
                        target: "nexus::auto_reply",
                        session = %completed.session_id,
                        origin = %group.origin.name,
                        "suppressing auto-reply because agent already sent to origin during turn"
                    );
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        session = %completed.session_id,
                        origin = %group.origin.name,
                        error = %error,
                        "duplicate-send check failed; failing closed and suppressing auto-reply"
                    );
                    continue;
                }
            }

            let outbound_text = match self
                .run_before_auto_reply_hook(hook.as_ref(), &caller, &group, &completed.final_text)
                .await
            {
                Some(text) => text,
                None => continue,
            };

            if !self.rate_limiter.try_acquire(&rate_key, now()) {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    agent_id = ?agent_id_str,
                    origin = %group.origin.name,
                    "dropping auto-reply due to per-agent rate cap"
                );
                continue;
            }

            let idempotency_key = format!(
                "auto_reply:{}:{}",
                completed.session_id.0,
                group
                    .triggering_message_ids
                    .first()
                    .map(|id| id.0.as_str())
                    .unwrap_or(&group.origin.name)
            );
            let send_req = SendRequest {
                to: group.target.clone(),
                summary: None,
                body: outbound_text,
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some(idempotency_key.clone()),
                auto_reply: true,
            };

            if let Err(error) = self
                .dispatch_auto_reply(
                    &caller,
                    &group,
                    &send_req,
                    &nexus_home,
                    presented_client_key(&session_row).as_deref(),
                )
                .await
            {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %completed.session_id,
                    origin = %group.origin.name,
                    error = %error.message,
                    "failed to dispatch auto-reply"
                );
            }
        }
    }

    async fn collect_eligible_origins(
        &self,
        batch: &nexus_contracts::NexusBatch,
        mode: AutoReplyMode,
        mut turn_state: Option<&mut ActiveTurnState>,
    ) -> Result<Vec<OriginGroup>, NexusError> {
        let mut groups: Vec<OriginGroup> = Vec::new();
        let mut index_by_key: HashMap<OriginKey, usize> = HashMap::new();

        for batch_msg in batch.dms.iter().chain(batch.threads.iter()) {
            if batch_msg.id.0.trim().is_empty() {
                continue;
            }
            let loaded = self
                .load_inbound_message(batch_msg, turn_state.as_deref_mut())
                .await?;
            if loaded.batch_auto_reply
                || message_metadata_is_auto_reply(loaded.metadata_json.as_deref())
            {
                tracing::debug!(
                    target: "nexus::auto_reply",
                    message_id = %loaded.id,
                    "loop guard suppressed inbound auto_reply message"
                );
                continue;
            }
            if !matches!(loaded.scope, Scope::Dm | Scope::Thread) {
                continue;
            }
            if loaded.sender_kind == Kind::Notification {
                continue;
            }
            let allowed_sender = match mode {
                AutoReplyMode::Off => false,
                AutoReplyMode::Humans => loaded.sender_kind == Kind::Human,
                AutoReplyMode::All => matches!(loaded.sender_kind, Kind::Human | Kind::Agent),
            };
            if !allowed_sender {
                continue;
            }

            let Some(resolved) = self.build_origin_for_message(&loaded).await? else {
                continue;
            };
            if let Some(&idx) = index_by_key.get(&resolved.key) {
                if !groups[idx].triggering_message_ids.contains(&loaded.id) {
                    groups[idx].triggering_message_ids.push(loaded.id);
                }
            } else {
                let idx = groups.len();
                index_by_key.insert(resolved.key.clone(), idx);
                groups.push(resolved);
            }
        }

        Ok(groups)
    }

    async fn load_inbound_message(
        &self,
        batch_msg: &nexus_contracts::BatchMessage,
        turn_state: Option<&mut ActiveTurnState>,
    ) -> Result<LoadedInboundMessage, NexusError> {
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT from_name, from_agent_id, kind, thread_id, metadata_json \
                 FROM messages WHERE message_id = ?1 LIMIT 1",
                params![batch_msg.id.0.clone()],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        if let Some(row) = rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            let from_name: String = row.get(0).map_err(|e| NexusError::Store(e.to_string()))?;
            let from_agent_id = row
                .get::<Option<String>>(1)
                .map_err(|e| NexusError::Store(e.to_string()))?
                .map(AgentId);
            let kind_str: String = row.get(2).map_err(|e| NexusError::Store(e.to_string()))?;
            let thread_id = row
                .get::<Option<String>>(3)
                .map_err(|e| NexusError::Store(e.to_string()))?
                .map(ThreadId);
            let metadata_json: Option<String> =
                row.get(4).map_err(|e| NexusError::Store(e.to_string()))?;
            let scope = match kind_str.as_str() {
                "thread" => Scope::Thread,
                "topic" => Scope::Topic,
                _ => Scope::Dm,
            };
            if let Some(state) = turn_state {
                state.inbound_snapshots.remove(&batch_msg.id);
            }
            return Ok(LoadedInboundMessage {
                id: batch_msg.id.clone(),
                scope,
                from_name,
                from_agent_id,
                sender_kind: batch_msg.kind,
                thread_id,
                metadata_json,
                batch_auto_reply: batch_msg.auto_reply,
            });
        }
        if let Some(snapshot) =
            turn_state.and_then(|state| state.inbound_snapshots.remove(&batch_msg.id))
        {
            return Ok(snapshot);
        }
        Ok(LoadedInboundMessage {
            id: batch_msg.id.clone(),
            scope: batch_msg.scope,
            from_name: batch_msg.from.clone(),
            from_agent_id: None,
            sender_kind: batch_msg.kind,
            thread_id: None,
            metadata_json: None,
            batch_auto_reply: batch_msg.auto_reply,
        })
    }

    async fn build_origin_for_message(
        &self,
        msg: &LoadedInboundMessage,
    ) -> Result<Option<OriginGroup>, NexusError> {
        match msg.scope {
            Scope::Dm => {
                let peer_qualified = extract_peer_from_qualified(msg.metadata_json.as_deref());
                let qualified_remote = if is_remote_qualified_name(&msg.from_name) {
                    Some(msg.from_name.trim().to_string())
                } else {
                    peer_qualified.filter(|q| is_remote_qualified_name(q))
                };
                if let Some(remote_name) = qualified_remote {
                    let key = OriginKey::RemoteDm(remote_name.to_ascii_lowercase());
                    return Ok(Some(OriginGroup {
                        key,
                        scope: Scope::Dm,
                        origin: HookAutoReplyOrigin {
                            name: remote_name.clone(),
                            agent_id: extract_peer_from_agent_id(msg.metadata_json.as_deref())
                                .map(AgentId),
                            kind: Some(msg.sender_kind),
                            thread: None,
                            thread_id: None,
                        },
                        // Keep `agent_id: None` for remote DMs so Gateway PeerBusBridge resolves
                        // both projected remote agents and owner-link remote human operators cleanly.
                        target: SendTarget::dm_name(remote_name.clone()),
                        triggering_message_ids: vec![msg.id.clone()],
                        local_dm_agent_id: None,
                        local_dm_name: None,
                        remote_dm_name: Some(remote_name),
                        thread_id: None,
                    }));
                }

                let canonical_name = if let Some(agent_id) = &msg.from_agent_id {
                    Agents::new(&self.store)
                        .find_by_id(&agent_id.0)
                        .await?
                        .and_then(|agent| agent.name)
                        .unwrap_or_else(|| msg.from_name.clone())
                } else {
                    msg.from_name.clone()
                };
                let key = match &msg.from_agent_id {
                    Some(agent_id) => OriginKey::LocalDmAgent(agent_id.0.clone()),
                    None => OriginKey::LocalDmName(canonical_name.to_ascii_lowercase()),
                };
                let target = match &msg.from_agent_id {
                    Some(agent_id) => {
                        SendTarget::dm_agent(agent_id.clone(), Some(canonical_name.clone()))
                    }
                    None => SendTarget::dm_name(canonical_name.clone()),
                };
                Ok(Some(OriginGroup {
                    key,
                    scope: Scope::Dm,
                    origin: HookAutoReplyOrigin {
                        name: canonical_name.clone(),
                        agent_id: msg.from_agent_id.clone(),
                        kind: Some(msg.sender_kind),
                        thread: None,
                        thread_id: None,
                    },
                    target,
                    triggering_message_ids: vec![msg.id.clone()],
                    local_dm_agent_id: msg.from_agent_id.as_ref().map(|id| id.0.clone()),
                    local_dm_name: Some(canonical_name),
                    remote_dm_name: None,
                    thread_id: None,
                }))
            }
            Scope::Thread => {
                let Some(tid) = msg.thread_id.as_ref() else {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        message_id = %msg.id,
                        "suppressing thread auto-reply because triggering message lacks immutable thread_id"
                    );
                    return Ok(None);
                };
                let Some(active_thread) = Threads::new(&self.store).find_active_by_id(tid).await?
                else {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        message_id = %msg.id,
                        thread_id = %tid.0,
                        "suppressing thread auto-reply because triggering thread is missing or archived"
                    );
                    return Ok(None);
                };
                let thread_name = active_thread.name;
                let key = OriginKey::ThreadId(active_thread.thread_id.0.clone());
                Ok(Some(OriginGroup {
                    key,
                    scope: Scope::Thread,
                    origin: HookAutoReplyOrigin {
                        name: thread_name.clone(),
                        agent_id: None,
                        kind: Some(msg.sender_kind),
                        thread: Some(thread_name.clone()),
                        thread_id: Some(active_thread.thread_id.clone()),
                    },
                    target: SendTarget::Post {
                        thread: thread_name.clone(),
                    },
                    triggering_message_ids: vec![msg.id.clone()],
                    local_dm_agent_id: None,
                    local_dm_name: None,
                    remote_dm_name: None,
                    thread_id: Some(active_thread.thread_id.0),
                }))
            }
            Scope::Topic => Err(NexusError::Invalid(
                "topics do not support auto-reply".into(),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn already_replied_in_turn(
        &self,
        group: &OriginGroup,
        agent_id: Option<&str>,
        agent_name: &str,
        started_at_ms: i64,
        completed_at_ms: i64,
        nexus_home: &std::path::Path,
        client_key: Option<&str>,
        turn_state: Option<&ActiveTurnState>,
    ) -> Result<bool, NexusError> {
        const HISTORY_PAGE_LIMIT: u32 = 200;
        const MAX_HISTORY_PAGES: usize = 50;

        // Check local Core `messages` table for explicit outbound sends from this agent strictly
        // inside `[started_at_ms, completed_at_ms]` (never counting delayed `auto_reply: true`
        // sends from earlier turns or outbound sends from later turns).
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT kind, to_name, to_agent_id, thread_id, metadata_json FROM messages \
                 WHERE created_at >= ?1 AND created_at <= ?2 \
                   AND ((?3 IS NOT NULL AND from_agent_id = ?3) \
                        OR ((?3 IS NULL OR from_agent_id IS NULL) AND from_name = ?4))",
                params![
                    started_at_ms,
                    completed_at_ms,
                    agent_id.map(str::to_string),
                    agent_name.to_string(),
                ],
            )
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?;
        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| NexusError::Store(e.to_string()))?
        {
            let kind: String = row.get(0).map_err(|e| NexusError::Store(e.to_string()))?;
            let to_name: Option<String> =
                row.get(1).map_err(|e| NexusError::Store(e.to_string()))?;
            let to_agent_id: Option<String> =
                row.get(2).map_err(|e| NexusError::Store(e.to_string()))?;
            let thread_id: Option<String> =
                row.get(3).map_err(|e| NexusError::Store(e.to_string()))?;
            let metadata_json: Option<String> =
                row.get(4).map_err(|e| NexusError::Store(e.to_string()))?;
            if message_metadata_is_auto_reply(metadata_json.as_deref()) {
                continue;
            }
            match group.scope {
                Scope::Dm if kind == "dm" => {
                    let id_match = group
                        .local_dm_agent_id
                        .as_deref()
                        .is_some_and(|id| to_agent_id.as_deref() == Some(id));
                    let name_match = group
                        .local_dm_name
                        .as_deref()
                        .or(group.remote_dm_name.as_deref())
                        .is_some_and(|name| {
                            to_name
                                .as_deref()
                                .is_some_and(|to| to.eq_ignore_ascii_case(name))
                        });
                    if id_match || name_match {
                        return Ok(true);
                    }
                }
                Scope::Thread if kind == "thread" => {
                    let id_match = group
                        .thread_id
                        .as_deref()
                        .is_some_and(|tid| thread_id.as_deref() == Some(tid));
                    if id_match {
                        return Ok(true);
                    }
                }
                _ => {}
            }
        }
        drop(rows);

        // Remote DMs sent by the agent over the Gateway peer link during the turn are recorded in
        // Gateway's canonical store (`bus_messages`) rather than Core's `messages` table.
        if let Some(remote_name) = group.remote_dm_name.as_deref() {
            let key = client_key
                .map(str::trim)
                .filter(|k| !k.is_empty())
                .ok_or_else(|| {
                    NexusError::Internal(
                        "remote DM duplicate check requires agent runtime client_key".into(),
                    )
                })?;
            let gateway = GatewayReadClient::discover_if_present(nexus_home)
                .map_err(|e| NexusError::Internal(e.message))?
                .ok_or_else(|| {
                    NexusError::Internal(
                        "remote DM duplicate check requires local Gateway discovery (gateway.json)"
                            .into(),
                    )
                })?;
            let auth = GatewayLocalAuth::Agent {
                client_key: key.to_string(),
            };
            let mut before: Option<i64> = None;
            let mut before_id: Option<String> = None;
            for _page in 0..MAX_HISTORY_PAGES {
                let entries = gateway
                    .history_window_as(
                        &auth,
                        remote_name,
                        started_at_ms,
                        completed_at_ms,
                        HISTORY_PAGE_LIMIT,
                        before,
                        before_id.as_deref(),
                    )
                    .await
                    .map_err(|e| NexusError::Internal(e.message))?;
                if entries.iter().any(|entry| {
                    !entry.auto_reply
                        && entry.when >= started_at_ms
                        && entry.when <= completed_at_ms
                        && entry.from == agent_name
                }) {
                    return Ok(true);
                }
                if entries.len() < HISTORY_PAGE_LIMIT as usize {
                    return Ok(false);
                }
                let oldest = entries
                    .iter()
                    .min_by(|a, b| {
                        a.when
                            .cmp(&b.when)
                            .then_with(|| a.message_id.cmp(&b.message_id))
                    })
                    .expect("non-empty page has oldest entry");
                if oldest.when < started_at_ms {
                    return Ok(false);
                }
                let Some(next_id) = oldest.message_id.clone() else {
                    return Err(NexusError::Internal(
                        "remote DM history page truncated without messageId cursor".into(),
                    ));
                };
                if before == Some(oldest.when) && before_id.as_deref() == Some(next_id.as_str()) {
                    return Err(NexusError::Internal(
                        "remote DM history pagination failed to advance cursor".into(),
                    ));
                }
                before = Some(oldest.when);
                before_id = Some(next_id);
            }
            return Err(NexusError::Internal(
                "remote DM history exceeded pagination bound before reaching turn start".into(),
            ));
        }

        // In split-authority mode, settled local DM/thread messages may be pruned from Core
        // `messages` before this turn completes. Consult the turn-scoped explicit-send witness
        // recorded directly on commit by `Bus` and fail closed on missing, unactivated, evicted,
        // or overflowed witness state.
        match turn_state {
            Some(turn) => {
                if turn.witness_overflow {
                    return Err(NexusError::Internal(
                        "explicit-send witness exceeded turn bound; failing closed".into(),
                    ));
                }
                if self.store.has_split_authority() && !turn.activated {
                    return Err(NexusError::Internal(
                        "explicit-send turn witness was never activated; failing closed".into(),
                    ));
                }
                if turn.explicit_sends.iter().any(|send| {
                    explicit_send_matches_origin(send, group, started_at_ms, completed_at_ms)
                }) {
                    return Ok(true);
                }
            }
            None => {
                if self.store.has_split_authority() {
                    return Err(NexusError::Internal(
                        "explicit-send witness missing or evicted for split-authority turn; failing closed".into(),
                    ));
                }
            }
        }

        Ok(false)
    }

    async fn run_before_auto_reply_hook(
        &self,
        hook: Option<&Arc<dyn AutoReplyHookPort>>,
        caller: &Caller,
        group: &OriginGroup,
        draft_text: &str,
    ) -> Option<String> {
        let Some(hook) = hook else {
            return Some(draft_text.to_string());
        };
        let evaluation_id = format!("ar_{}", uuid::Uuid::new_v4().simple());
        let request = HookBeforeAutoReplyRequest {
            evaluation_id: evaluation_id.clone(),
            agent_id: caller.agent_id.clone(),
            session_id: caller.session.clone(),
            origin: group.origin.clone(),
            scope: group.scope,
            target: group.target.clone(),
            draft_text: draft_text.to_string(),
            triggering_message_ids: group.triggering_message_ids.clone(),
        };
        match hook.before_auto_reply(request).await {
            Ok(result) => {
                if result.evaluation_id != evaluation_id {
                    tracing::warn!(
                        target: "nexus::auto_reply",
                        session = %caller.session,
                        origin = %group.origin.name,
                        expected = %evaluation_id,
                        actual = %result.evaluation_id,
                        "before_auto_reply hook returned mismatched evaluation_id; suppressing"
                    );
                    return None;
                }
                match result.action {
                    BeforeAutoReplyAction::Allow => Some(draft_text.to_string()),
                    BeforeAutoReplyAction::Veto => {
                        tracing::info!(
                            target: "nexus::auto_reply",
                            session = %caller.session,
                            origin = %group.origin.name,
                            "before_auto_reply hook vetoed auto-reply"
                        );
                        None
                    }
                    BeforeAutoReplyAction::Rewrite => {
                        let rewritten = result.text.unwrap_or_default();
                        if rewritten.trim().is_empty() {
                            tracing::info!(
                                target: "nexus::auto_reply",
                                session = %caller.session,
                                origin = %group.origin.name,
                                "before_auto_reply hook rewrote text to empty; suppressing"
                            );
                            None
                        } else {
                            Some(rewritten)
                        }
                    }
                }
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::auto_reply",
                    session = %caller.session,
                    origin = %group.origin.name,
                    error = %error.message,
                    "before_auto_reply hook failed; suppressing auto-reply"
                );
                None
            }
        }
    }

    async fn dispatch_auto_reply(
        &self,
        caller: &Caller,
        group: &OriginGroup,
        req: &SendRequest,
        nexus_home: &std::path::Path,
        client_key: Option<&str>,
    ) -> Result<(), ContractError> {
        let is_remote_dm = matches!(
            &req.to,
            SendTarget::Dm { name: Some(name), .. } if is_remote_qualified_name(name)
        );
        if is_remote_dm {
            let gateway = GatewayReadClient::discover_if_present(nexus_home)?.ok_or_else(|| {
                ContractError {
                    code: nexus_contracts::codes::INTERNAL_ERROR,
                    message: "remote DM auto-reply requires local Gateway discovery (gateway.json)"
                        .into(),
                }
            })?;
            let key = client_key
                .filter(|k| !k.trim().is_empty())
                .ok_or_else(|| ContractError {
                    code: nexus_contracts::codes::UNAUTHORIZED,
                    message: "remote DM auto-reply requires agent runtime client_key".into(),
                })?;
            gateway
                .send_message(
                    req,
                    req.idempotency_key.as_deref(),
                    &GatewayLocalAuth::Agent {
                        client_key: key.to_string(),
                    },
                )
                .await?;
            return Ok(());
        }

        if matches!(req.to, SendTarget::Post { .. }) {
            let expected_thread_id = group.thread_id.as_deref().ok_or_else(|| ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "thread auto-reply requires pinned immutable thread_id".into(),
            })?;
            if let Some(gateway) = GatewayReadClient::discover_if_present(nexus_home)? {
                let key =
                    client_key
                        .filter(|k| !k.trim().is_empty())
                        .ok_or_else(|| ContractError {
                            code: nexus_contracts::codes::UNAUTHORIZED,
                            message: "Gateway thread auto-reply requires agent runtime client_key"
                                .into(),
                        })?;
                gateway
                    .send_message_with_expected_thread_id(
                        req,
                        Some(expected_thread_id),
                        &group.triggering_message_ids,
                        req.idempotency_key.as_deref(),
                        &GatewayLocalAuth::Agent {
                            client_key: key.to_string(),
                        },
                    )
                    .await?;
                return Ok(());
            }
            let context = SendContext {
                expected_thread_id: Some(expected_thread_id.to_string()),
                answers: group.triggering_message_ids.clone(),
                ..Default::default()
            };
            self.bus
                .send_in_context(caller, req.clone(), context)
                .await?;
            return Ok(());
        }

        let context = SendContext {
            answers: group.triggering_message_ids.clone(),
            ..Default::default()
        };
        self.bus
            .send_in_context(caller, req.clone(), context)
            .await?;
        Ok(())
    }
}

impl ExplicitSendObserver for AutoReplyEngine {
    fn on_explicit_send(&self, send: &CommittedExplicitSend) {
        let recorded = RecordedExplicitSend {
            target: match &send.target {
                ExplicitSendTarget::LocalDm {
                    recipient_agent_id,
                    recipient_name,
                } => RecordedExplicitTarget::LocalDm {
                    recipient_agent_id: recipient_agent_id.as_ref().map(|id| id.0.clone()),
                    recipient_name: recipient_name.clone(),
                },
                ExplicitSendTarget::Thread { thread_id } => {
                    RecordedExplicitTarget::ThreadId(thread_id.0.clone())
                }
            },
            created_at_ms: send.created_at_ms,
        };
        let mut registry = self
            .active_turns
            .lock()
            .expect("active_turns lock poisoned");
        let owned_tokens: Vec<BusTurnToken> = registry.owned_by_session.values().copied().collect();
        for token in owned_tokens {
            let Some(active) = registry.by_token.get_mut(&token) else {
                continue;
            };
            let session_match = active.session_id == send.sender_session;
            let agent_match = active.agent_id.is_some()
                && active.agent_id.as_ref() == send.sender_agent_id.as_ref();
            if session_match || agent_match {
                if active.explicit_sends.len() >= MAX_EXPLICIT_SENDS_PER_TURN {
                    active.witness_overflow = true;
                } else {
                    active.explicit_sends.push(recorded.clone());
                }
            }
        }
    }
}

#[async_trait]
impl BusTurnCompletionObserver for AutoReplyEngine {
    async fn on_bus_turn_started(
        &self,
        turn_token: BusTurnToken,
        session_id: &nexus_contracts::SessionId,
        batch: &nexus_contracts::NexusBatch,
    ) {
        let agent_id = Sessions::new(&self.store)
            .find_by_session_id(session_id)
            .await
            .ok()
            .flatten()
            .and_then(|row| row.agent_id)
            .map(AgentId);
        let mut inbound_snapshots = HashMap::new();
        for batch_msg in batch.dms.iter().chain(batch.threads.iter()) {
            if batch_msg.id.0.trim().is_empty() {
                continue;
            }
            if inbound_snapshots.len() >= MAX_INBOUND_SNAPSHOTS_PER_TURN {
                break;
            }
            if let Ok(loaded) = self.load_inbound_message(batch_msg, None).await {
                inbound_snapshots.insert(batch_msg.id.clone(), loaded);
            }
        }
        let mut registry = self
            .active_turns
            .lock()
            .expect("active_turns lock poisoned");
        let owned = registry.owned_by_session.get(session_id).copied();
        let mut evicted_tokens = Vec::new();
        {
            let queue = registry
                .session_enrolled
                .entry(session_id.clone())
                .or_default();
            while queue.len() >= MAX_ACTIVE_TURNS_PER_SESSION {
                let evict_idx = queue
                    .iter()
                    .position(|token| Some(*token) != owned)
                    .unwrap_or(0);
                if let Some(evicted) = queue.remove(evict_idx) {
                    evicted_tokens.push(evicted);
                }
            }
            queue.push_back(turn_token);
        }
        for evicted in evicted_tokens {
            registry.by_token.remove(&evicted);
            if registry.owned_by_session.get(session_id) == Some(&evicted) {
                registry.owned_by_session.remove(session_id);
            }
        }
        registry.by_token.insert(
            turn_token,
            ActiveTurnState {
                session_id: session_id.clone(),
                agent_id,
                inbound_snapshots,
                explicit_sends: Vec::new(),
                witness_overflow: false,
                activated: false,
            },
        );
    }

    fn on_bus_turn_activated(
        &self,
        session_id: &nexus_contracts::SessionId,
        turn_token: BusTurnToken,
    ) {
        let mut registry = self
            .active_turns
            .lock()
            .expect("active_turns lock poisoned");
        if registry
            .by_token
            .get(&turn_token)
            .is_some_and(|state| &state.session_id == session_id)
        {
            if let Some(state) = registry.by_token.get_mut(&turn_token) {
                state.activated = true;
            }
            registry
                .owned_by_session
                .insert(session_id.clone(), turn_token);
        } else {
            registry.owned_by_session.remove(session_id);
        }
    }

    async fn on_bus_turn_completed(&self, completed: CompletedBusTurn) {
        self.handle_completed_turn(completed).await;
    }

    fn on_bus_turn_aborted(
        &self,
        session_id: &nexus_contracts::SessionId,
        turn_token: BusTurnToken,
    ) {
        let _ = self.take_active_turn(session_id, turn_token);
    }
}

fn explicit_send_matches_origin(
    send: &RecordedExplicitSend,
    group: &OriginGroup,
    started_at_ms: i64,
    completed_at_ms: i64,
) -> bool {
    if send.created_at_ms < started_at_ms || send.created_at_ms > completed_at_ms {
        return false;
    }
    match (group.scope, &send.target) {
        (
            Scope::Dm,
            RecordedExplicitTarget::LocalDm {
                recipient_agent_id,
                recipient_name,
            },
        ) if group.remote_dm_name.is_none() => {
            match (
                group.local_dm_agent_id.as_deref(),
                recipient_agent_id.as_deref(),
            ) {
                (Some(expected_id), Some(actual_id)) => expected_id == actual_id,
                _ => {
                    !recipient_name.is_empty()
                        && group
                            .local_dm_name
                            .as_deref()
                            .is_some_and(|name| recipient_name.eq_ignore_ascii_case(name))
                }
            }
        }
        (Scope::Thread, RecordedExplicitTarget::ThreadId(tid)) => {
            group.thread_id.as_deref() == Some(tid.as_str())
        }
        _ => false,
    }
}

fn extract_peer_from_qualified(metadata_json: Option<&str>) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    parsed
        .get("peer")
        .and_then(|peer| peer.get("fromQualified"))
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn extract_peer_from_agent_id(metadata_json: Option<&str>) -> Option<String> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    parsed
        .get("peer")
        .and_then(|peer| peer.get("fromAgentId"))
        .and_then(serde_json::Value::as_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// The row stores only the hashed session handle; delivery on the agent's behalf presents the
/// plaintext this daemon process has seen (launch, registration or a prior authenticated call).
/// After a daemon restart an agent that has not yet called in has none, and the caller reports
/// the missing credential instead of presenting a hash.
fn presented_client_key(row: &nexus_store::types::SessionRow) -> Option<String> {
    row.client_key
        .as_deref()
        .and_then(nexus_store::client_key::recover)
}
