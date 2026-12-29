//! Core-owned pre-send and pre-auto-reply hook choke point.
//!
//! Serializes pre-send hook checks per conversation (so a slow hook holds up only its own message
//! and later messages in the same conversation), enforces a whole-chain timeout budget alongside
//! per-hook timeouts, fails closed whenever an unanswered refusing hook times out or fails, emits
//! `WsEvent::MessageCheck` progress (`checking` -> `accepted` | `changed` | `refused` |
//! `cancelled`), and cancels in-flight checks immediately on Stop.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus_common::HookGatewayMode;
use nexus_contracts::{
    codes, AutoReplyHookPort, ContractError, EventSink, HookAction, HookBeforeAutoReplyRequest,
    HookBeforeAutoReplyResult, HookBeforeSendRequest, HookBeforeSendResult, HookExecutedBy,
    MessageCheckStatus, MessageHookPort, PortResult, SendTarget, WsEvent,
};
use tokio_util::sync::CancellationToken;

use crate::daemon::gateway_hook_bridge::GatewayHookBridge;
use crate::daemon::services::loop_wiring::{GatewayMessageHookPort, DEFAULT_REQUIRED_HOOK_TIMEOUT};

/// One participant in the Core-owned pre-send hook chain.
#[async_trait]
pub(crate) trait PreSendHookParticipant: Send + Sync {
    fn id(&self) -> &str;
    fn order(&self) -> i32;
    fn timeout(&self) -> Duration;
    /// Whether timeout, unavailability, or failure of this participant must refuse the message.
    fn may_refuse(&self) -> bool;
    /// Whether non-timeout `Err(ContractError)` returned by `before_send` must always propagate
    /// (for example Gateway remote execution failures that already handled Optional passthrough).
    fn propagates_errors(&self) -> bool {
        false
    }

    async fn before_send(&self, request: HookBeforeSendRequest)
        -> PortResult<HookBeforeSendResult>;
}

/// Wraps the existing Gateway hook bridge as a participant in the Core-owned chain.
pub(crate) struct GatewayPreSendParticipant {
    inner: Arc<GatewayMessageHookPort>,
    bridge: Option<GatewayHookBridge>,
    mode: HookGatewayMode,
    optional_timeout: Duration,
    required_timeout: Duration,
}

impl GatewayPreSendParticipant {
    pub(crate) fn new(
        bridge: Option<GatewayHookBridge>,
        mode: HookGatewayMode,
        timeout: Duration,
    ) -> Self {
        let inner = Arc::new(GatewayMessageHookPort::new(bridge.clone(), mode, timeout));
        Self {
            inner,
            bridge,
            mode,
            optional_timeout: timeout,
            required_timeout: timeout.max(DEFAULT_REQUIRED_HOOK_TIMEOUT),
        }
    }

    pub(crate) fn inner(&self) -> &Arc<GatewayMessageHookPort> {
        &self.inner
    }
}

#[async_trait]
impl PreSendHookParticipant for GatewayPreSendParticipant {
    fn id(&self) -> &str {
        "gateway"
    }

    fn order(&self) -> i32 {
        100
    }

    fn timeout(&self) -> Duration {
        if self.may_refuse() {
            self.required_timeout
        } else if let Some(bridge) = &self.bridge {
            bridge.event_timeout("before_send", self.optional_timeout, self.required_timeout)
        } else {
            self.optional_timeout
        }
    }

    fn may_refuse(&self) -> bool {
        matches!(self.mode, HookGatewayMode::Required)
            || self
                .bridge
                .as_ref()
                .is_some_and(|bridge| bridge.has_fail_closed_event("before_send"))
    }

    fn propagates_errors(&self) -> bool {
        true
    }

    async fn before_send(
        &self,
        request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        self.inner.before_send(request).await
    }
}

struct ActiveMessageCheck {
    conversation: String,
    /// Agent/session identity tokens ONLY (never raw thread or topic names) so stopping an
    /// agent never collides with a thread or topic sharing the same display name.
    agent_tokens: Vec<String>,
    cancel: CancellationToken,
}

struct ActiveCheckGuard<'a> {
    active: &'a Mutex<HashMap<String, ActiveMessageCheck>>,
    evaluation_id: String,
}

impl Drop for ActiveCheckGuard<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.evaluation_id);
    }
}

/// Core-owned pre-send hook coordinator.
pub(crate) struct CoreMessageHookPort {
    participants: RwLock<Vec<Arc<dyn PreSendHookParticipant>>>,
    auto_reply: Arc<dyn AutoReplyHookPort>,
    events: Arc<dyn EventSink>,
    store: Option<Arc<nexus_store::Store>>,
    chain_timeout: Duration,
    conversation_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    active_checks: Mutex<HashMap<String, ActiveMessageCheck>>,
}

impl CoreMessageHookPort {
    pub(crate) fn with_gateway(
        bridge: Option<GatewayHookBridge>,
        mode: HookGatewayMode,
        hook_timeout: Duration,
        chain_timeout: Duration,
        events: Arc<dyn EventSink>,
    ) -> Self {
        let gateway = Arc::new(GatewayPreSendParticipant::new(bridge, mode, hook_timeout));
        let auto_reply: Arc<dyn AutoReplyHookPort> = gateway.inner().clone();
        Self {
            participants: RwLock::new(vec![gateway]),
            auto_reply,
            events,
            store: None,
            chain_timeout: chain_timeout.max(Duration::from_millis(50)),
            conversation_locks: Mutex::new(HashMap::new()),
            active_checks: Mutex::new(HashMap::new()),
        }
    }

    /// Attach the store so DM conversation keys and Stop-cancellation tokens canonicalize
    /// `name` <-> `agent_id` <-> `session_id` cleanly.
    pub(crate) fn with_store(mut self, store: Arc<nexus_store::Store>) -> Self {
        self.store = Some(store);
        self
    }

    pub(crate) fn with_user_hooks(
        hooks_dirs: &[std::path::PathBuf],
        chain_timeout: Duration,
        events: Arc<dyn EventSink>,
    ) -> Self {
        let (participants, auto_reply) =
            crate::daemon::user_hooks::load_core_user_hook_ports(hooks_dirs);
        Self {
            participants: RwLock::new(participants),
            auto_reply,
            events,
            store: None,
            chain_timeout: chain_timeout.max(Duration::from_millis(50)),
            conversation_locks: Mutex::new(HashMap::new()),
            active_checks: Mutex::new(HashMap::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_participants(
        participants: Vec<Arc<dyn PreSendHookParticipant>>,
        chain_timeout: Duration,
        events: Arc<dyn EventSink>,
    ) -> Self {
        let mut sorted = participants;
        sorted.sort_by(|a, b| a.order().cmp(&b.order()).then_with(|| a.id().cmp(b.id())));
        let auto_reply: Arc<dyn AutoReplyHookPort> = Arc::new(GatewayMessageHookPort::new(
            None,
            HookGatewayMode::Optional,
            chain_timeout,
        ));
        Self {
            participants: RwLock::new(sorted),
            auto_reply,
            events,
            store: None,
            chain_timeout: chain_timeout.max(Duration::from_millis(10)),
            conversation_locks: Mutex::new(HashMap::new()),
            active_checks: Mutex::new(HashMap::new()),
        }
    }

    /// Cancel every in-flight pre-send check matching a prefixed conversation key
    /// (`dm:...`, `thread:...`, `topic:...`) or an agent/sender token (agent id, session id,
    /// or agent display name). Never matches raw thread or topic names.
    pub(crate) fn cancel_for_target(&self, token: &str) -> usize {
        let needle = token.trim().to_ascii_lowercase();
        if needle.is_empty() {
            return 0;
        }
        let checks = self.active_checks.lock().unwrap_or_else(|e| e.into_inner());
        let mut count = 0;
        for entry in checks.values() {
            if entry.conversation == needle
                || entry
                    .agent_tokens
                    .iter()
                    .any(|candidate| candidate == &needle)
            {
                entry.cancel.cancel();
                count += 1;
            }
        }
        count
    }

    /// Cancel every in-flight pre-send check belonging to an agent being stopped (matching
    /// any of its session id, durable agent id, or display name against `agent_tokens`).
    pub(crate) fn cancel_for_agent(
        &self,
        session_id: Option<&str>,
        agent_id: Option<&str>,
        name: Option<&str>,
    ) -> usize {
        let needles: Vec<String> = [session_id, agent_id, name]
            .into_iter()
            .flatten()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        if needles.is_empty() {
            return 0;
        }
        let checks = self.active_checks.lock().unwrap_or_else(|e| e.into_inner());
        let mut count = 0;
        for entry in checks.values() {
            if entry
                .agent_tokens
                .iter()
                .any(|candidate| needles.iter().any(|needle| candidate == needle))
            {
                entry.cancel.cancel();
                count += 1;
            }
        }
        count
    }

    /// Cancel one specific in-flight pre-send check by its evaluation id.
    #[allow(dead_code)]
    pub(crate) fn cancel_evaluation(&self, evaluation_id: &str) -> bool {
        let checks = self.active_checks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = checks.get(evaluation_id) {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }

    fn conversation_lock(&self, conversation: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self
            .conversation_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 512 {
            map.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        map.entry(conversation.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    async fn emit_check(
        &self,
        evaluation_id: &str,
        conversation: &str,
        status: MessageCheckStatus,
        changed_by: Vec<String>,
        reason: Option<String>,
    ) {
        self.events
            .emit(WsEvent::MessageCheck {
                evaluation_id: evaluation_id.to_string(),
                message_id: None,
                conversation: conversation.to_string(),
                status,
                changed_by,
                reason,
            })
            .await;
    }
}

pub(crate) fn conversation_key(target: &SendTarget, sender_name: &str) -> String {
    match target {
        SendTarget::Dm { name, agent_id } => {
            let key = agent_id
                .as_ref()
                .map(|id| id.0.as_str())
                .or(name.as_deref())
                .unwrap_or("unknown");
            format!("dm:{}", key.trim().to_ascii_lowercase())
        }
        SendTarget::Post { thread } => format!("thread:{}", thread.trim().to_ascii_lowercase()),
        SendTarget::Publish { topic } => format!("topic:{}", topic.trim().to_ascii_lowercase()),
        SendTarget::Reply => format!("reply:{}", sender_name.trim().to_ascii_lowercase()),
    }
}

fn push_token(tokens: &mut Vec<String>, raw: &str) {
    let lower = raw.trim().to_ascii_lowercase();
    if !lower.is_empty() && !tokens.iter().any(|existing| existing == &lower) {
        tokens.push(lower);
    }
}

/// Build the agent/sender cancellation tokens for an active pre-send check.
///
/// Deliberately excludes raw thread and topic names (`SendTarget::Post` / `SendTarget::Publish`)
/// so stopping an agent named `"ops"` never cancels unrelated messages to thread or topic `"ops"`.
fn agent_cancel_tokens(target: &SendTarget, sender: &nexus_contracts::HookSender) -> Vec<String> {
    let mut tokens = Vec::new();
    if let SendTarget::Dm { name, agent_id } = target {
        if let Some(id) = agent_id {
            push_token(&mut tokens, &id.0);
        }
        if let Some(n) = name {
            push_token(&mut tokens, n);
        }
    }
    if let Some(id) = &sender.agent_id {
        push_token(&mut tokens, &id.0);
    }
    if !sender.name.trim().is_empty() {
        push_token(&mut tokens, &sender.name);
    }
    tokens
}

fn changed_by_ids(executed_by: &[HookExecutedBy], changed: bool) -> Vec<String> {
    if !changed {
        return Vec::new();
    }
    let mut ids: Vec<String> = executed_by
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
    if ids.is_empty() {
        ids = executed_by
            .iter()
            .map(|entry| entry.hook_id.clone())
            .collect();
    }
    ids
}

#[async_trait]
impl MessageHookPort for CoreMessageHookPort {
    async fn before_send(
        &self,
        request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        let evaluation_id = request.evaluation_id.clone();
        let mut conversation =
            conversation_key(&request.message.target, &request.message.sender.name);
        let mut tokens = agent_cancel_tokens(&request.message.target, &request.message.sender);
        // Canonicalize DM target and sender identities through the store when available so
        // `dm:<name>` and `dm:<agent_id>` share one conversation lock and Stop cancellation
        // matches whether keyed by session_id, agent_id, or display name.
        if let Some(store) = &self.store {
            let sessions = nexus_store::repos::Sessions::new(store);
            if let SendTarget::Dm { name, agent_id } = &request.message.target {
                let resolved = if let Some(aid) = agent_id {
                    sessions.find_by_agent_id(&aid.0).await.ok().flatten()
                } else if let Some(n) = name {
                    sessions.find_by_name_any_project(n).await.ok().flatten()
                } else {
                    None
                };
                if let Some(row) = resolved {
                    push_token(&mut tokens, &row.session_id.0);
                    if let Some(aid) = row.agent_id.as_deref() {
                        push_token(&mut tokens, aid);
                        conversation = format!("dm:{}", aid.trim().to_ascii_lowercase());
                    }
                    if let Some(n) = row.name.as_deref() {
                        push_token(&mut tokens, n);
                    }
                }
            }
            if let Some(sender_aid) = &request.message.sender.agent_id {
                if let Ok(Some(row)) = sessions.find_by_agent_id(&sender_aid.0).await {
                    push_token(&mut tokens, &row.session_id.0);
                    if let Some(n) = row.name.as_deref() {
                        push_token(&mut tokens, n);
                    }
                }
            }
        }
        let original_body = request.message.body.clone();
        let original_summary = request.message.summary.clone();

        // Tell listeners immediately so UI can render the message as waiting / being checked.
        self.emit_check(
            &evaluation_id,
            &conversation,
            MessageCheckStatus::Checking,
            Vec::new(),
            None,
        )
        .await;

        let cancel = CancellationToken::new();
        {
            let mut active = self.active_checks.lock().unwrap_or_else(|e| e.into_inner());
            active.insert(
                evaluation_id.clone(),
                ActiveMessageCheck {
                    conversation: conversation.clone(),
                    agent_tokens: tokens,
                    cancel: cancel.clone(),
                },
            );
        }
        let _guard = ActiveCheckGuard {
            active: &self.active_checks,
            evaluation_id: evaluation_id.clone(),
        };

        // Serialize only within the same conversation; other conversations proceed concurrently.
        let conv_lock = self.conversation_lock(&conversation);
        let _conv_guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                self.emit_check(
                    &evaluation_id,
                    &conversation,
                    MessageCheckStatus::Cancelled,
                    Vec::new(),
                    Some("cancelled by stop".into()),
                )
                .await;
                return Err(ContractError {
                    code: codes::HOOK_REJECTED,
                    message: "message check cancelled by stop".into(),
                });
            }
            guard = conv_lock.lock() => guard,
        };

        let participants: Vec<Arc<dyn PreSendHookParticipant>> = self
            .participants
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        let chain_deadline = Instant::now() + self.chain_timeout;
        let mut current = request;
        let mut timing = None;
        let mut executed_by: Vec<HookExecutedBy> = Vec::new();

        for (idx, participant) in participants.iter().enumerate() {
            if cancel.is_cancelled() {
                self.emit_check(
                    &evaluation_id,
                    &conversation,
                    MessageCheckStatus::Cancelled,
                    Vec::new(),
                    Some("cancelled by stop".into()),
                )
                .await;
                return Err(ContractError {
                    code: codes::HOOK_REJECTED,
                    message: "message check cancelled by stop".into(),
                });
            }

            let now = Instant::now();
            let remaining = chain_deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                let refusing_unanswered = participants[idx..].iter().any(|p| p.may_refuse());
                if refusing_unanswered {
                    let reason =
                        "pre-send hook chain budget exceeded before refusing hook answered"
                            .to_string();
                    self.emit_check(
                        &evaluation_id,
                        &conversation,
                        MessageCheckStatus::Refused,
                        Vec::new(),
                        Some(reason.clone()),
                    )
                    .await;
                    return Err(ContractError {
                        code: codes::HOOK_GATEWAY_UNAVAILABLE,
                        message: reason,
                    });
                }
                break;
            }

            let effective_timeout = participant.timeout().min(remaining);
            let started = Instant::now();
            let call_req = current.clone();
            let outcome = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    self.emit_check(
                        &evaluation_id,
                        &conversation,
                        MessageCheckStatus::Cancelled,
                        Vec::new(),
                        Some("cancelled by stop".into()),
                    )
                    .await;
                    return Err(ContractError {
                        code: codes::HOOK_REJECTED,
                        message: "message check cancelled by stop".into(),
                    });
                }
                res = tokio::time::timeout(effective_timeout, participant.before_send(call_req)) => res,
            };
            let elapsed_ms = started.elapsed().as_millis() as u64;

            match outcome {
                Ok(Ok(result)) => {
                    let decision = if result.action == HookAction::Reject {
                        "refused"
                    } else if result.message.body != current.message.body
                        || result.message.summary != current.message.summary
                    {
                        "changed"
                    } else {
                        "done"
                    };
                    tracing::info!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.hook.called",
                        hook = "message.before_send",
                        plugin_id = %participant.id(),
                        duration_ms = elapsed_ms,
                        outcome = decision,
                        "pre-send hook evaluated"
                    );
                    executed_by.extend(result.executed_by);
                    if result.action == HookAction::Reject {
                        let reason = format!("refused by hook {}", participant.id());
                        self.emit_check(
                            &evaluation_id,
                            &conversation,
                            MessageCheckStatus::Refused,
                            Vec::new(),
                            Some(reason),
                        )
                        .await;
                        return Ok(HookBeforeSendResult {
                            evaluation_id,
                            action: HookAction::Reject,
                            message: result.message,
                            timing: result.timing.or(timing),
                            executed_by,
                        });
                    }
                    current.message = result.message;
                    if result.timing.is_some() {
                        timing = result.timing;
                    }
                }
                Ok(Err(error)) => {
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.hook.called",
                        hook = "message.before_send",
                        plugin_id = %participant.id(),
                        duration_ms = elapsed_ms,
                        outcome = "failed",
                        code = error.code,
                        "pre-send hook failed"
                    );
                    let remaining_after = chain_deadline.saturating_duration_since(Instant::now());
                    let chain_over_with_refuser = remaining_after.is_zero()
                        && participants[idx + 1..].iter().any(|p| p.may_refuse());
                    if participant.may_refuse()
                        || participant.propagates_errors()
                        || error.code == codes::HOOK_GATEWAY_UNAVAILABLE
                        || error.code == codes::HOOK_REJECTED
                        || chain_over_with_refuser
                    {
                        self.emit_check(
                            &evaluation_id,
                            &conversation,
                            MessageCheckStatus::Refused,
                            Vec::new(),
                            Some(error.message.clone()),
                        )
                        .await;
                        return Err(error);
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "plugin.hook.called",
                        hook = "message.before_send",
                        plugin_id = %participant.id(),
                        duration_ms = elapsed_ms,
                        outcome = "timed_out",
                        "pre-send hook timed out"
                    );
                    let chain_over = Instant::now() >= chain_deadline;
                    let refusing_unanswered = participant.may_refuse()
                        || (chain_over && participants[idx + 1..].iter().any(|p| p.may_refuse()));
                    if refusing_unanswered {
                        let reason = format!(
                            "pre-send hook {} timed out before refusing hook answered",
                            participant.id()
                        );
                        self.emit_check(
                            &evaluation_id,
                            &conversation,
                            MessageCheckStatus::Refused,
                            Vec::new(),
                            Some(reason.clone()),
                        )
                        .await;
                        return Err(ContractError {
                            code: codes::HOOK_GATEWAY_UNAVAILABLE,
                            message: reason,
                        });
                    }
                    if chain_over {
                        break;
                    }
                }
            }
        }

        let changed =
            current.message.body != original_body || current.message.summary != original_summary;
        let changed_by = changed_by_ids(&executed_by, changed);
        self.emit_check(
            &evaluation_id,
            &conversation,
            if changed {
                MessageCheckStatus::Changed
            } else {
                MessageCheckStatus::Accepted
            },
            changed_by,
            None,
        )
        .await;
        Ok(HookBeforeSendResult {
            evaluation_id,
            action: HookAction::Continue,
            message: current.message,
            timing,
            executed_by,
        })
    }
}

#[async_trait]
impl AutoReplyHookPort for CoreMessageHookPort {
    async fn before_auto_reply(
        &self,
        request: HookBeforeAutoReplyRequest,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        self.auto_reply.before_auto_reply(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_contracts::{HookMessage, HookSender};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct RecordingEvents {
        events: Mutex<Vec<WsEvent>>,
    }

    impl RecordingEvents {
        fn snapshot(&self) -> Vec<WsEvent> {
            self.events.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl EventSink for RecordingEvents {
        async fn emit(&self, event: WsEvent) {
            self.events.lock().unwrap().push(event);
        }
    }

    fn sample_request(eval_id: &str, dm_target: &str, body: &str) -> HookBeforeSendRequest {
        HookBeforeSendRequest {
            evaluation_id: eval_id.into(),
            message: HookMessage {
                sender: HookSender {
                    agent_id: None,
                    name: "owner".into(),
                },
                target: SendTarget::Dm {
                    name: Some(dm_target.into()),
                    agent_id: None,
                },
                body: body.into(),
                summary: None,
                mention: Vec::new(),
                metadata: serde_json::Map::new(),
                answers: Vec::new(),
            },
        }
    }

    struct DelayedParticipant {
        id: String,
        order: i32,
        timeout: Duration,
        may_refuse: bool,
        delay: Duration,
        slow_target: Option<String>,
        entered: Option<Arc<Notify>>,
        gate: Option<Arc<Notify>>,
        rewrite_prefix: Option<String>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PreSendHookParticipant for DelayedParticipant {
        fn id(&self) -> &str {
            &self.id
        }
        fn order(&self) -> i32 {
            self.order
        }
        fn timeout(&self) -> Duration {
            self.timeout
        }
        fn may_refuse(&self) -> bool {
            self.may_refuse
        }
        async fn before_send(
            &self,
            mut request: HookBeforeSendRequest,
        ) -> PortResult<HookBeforeSendResult> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let matches_slow = match (&self.slow_target, &request.message.target) {
                (
                    Some(want),
                    SendTarget::Dm {
                        name: Some(got), ..
                    },
                ) => want == got,
                (None, _) => true,
                _ => false,
            };
            if matches_slow {
                if let Some(entered) = &self.entered {
                    entered.notify_one();
                }
                if let Some(gate) = &self.gate {
                    gate.notified().await;
                } else if !self.delay.is_zero() {
                    tokio::time::sleep(self.delay).await;
                }
            }
            let outcome = if let Some(prefix) = &self.rewrite_prefix {
                request.message.body = format!("{prefix}{}", request.message.body);
                "mutated"
            } else {
                "continued"
            };
            Ok(HookBeforeSendResult {
                evaluation_id: request.evaluation_id,
                action: HookAction::Continue,
                message: request.message,
                timing: None,
                executed_by: vec![HookExecutedBy {
                    hook_id: self.id.clone(),
                    entrypoint: "main".into(),
                    runtime: "test".into(),
                    artifact_digest: "sha256:test".into(),
                    invocation_id: "inv_1".into(),
                    outcome: outcome.into(),
                    attestation: serde_json::json!({}),
                }],
            })
        }
    }

    #[tokio::test]
    async fn slow_hook_holds_only_its_own_conversation_and_not_another() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let events = Arc::new(RecordingEvents::default());
        let participant: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-alpha".into(),
            order: 10,
            timeout: Duration::from_secs(5),
            may_refuse: true,
            delay: Duration::ZERO,
            slow_target: Some("alpha".into()),
            entered: Some(entered.clone()),
            gate: Some(release.clone()),
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port = Arc::new(CoreMessageHookPort::with_participants(
            vec![participant],
            Duration::from_secs(5),
            events,
        ));

        let port_a1 = port.clone();
        let a1 = tokio::spawn(async move {
            port_a1
                .before_send(sample_request("eval_a1", "alpha", "first in alpha"))
                .await
        });
        entered.notified().await;

        // Second message in the SAME conversation ("alpha") must wait behind a1.
        let port_a2 = port.clone();
        let a2 = tokio::spawn(async move {
            port_a2
                .before_send(sample_request("eval_a2", "alpha", "second in alpha"))
                .await
        });

        // Message in a DIFFERENT conversation ("beta") must complete immediately.
        let b1 = tokio::time::timeout(
            Duration::from_millis(500),
            port.before_send(sample_request("eval_b1", "beta", "fast in beta")),
        )
        .await
        .expect("other conversation must not wait on slow hook in alpha")
        .expect("beta send should succeed");
        assert_eq!(b1.message.body, "fast in beta");
        assert!(
            !a2.is_finished(),
            "second message in alpha must still wait behind a1"
        );

        release.notify_waiters();
        // Release a2 once it enters too.
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.notify_waiters();

        assert!(a1.await.unwrap().is_ok());
        assert!(a2.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn whole_chain_timeout_refuses_when_refusing_hook_is_unanswered_and_continues_otherwise()
    {
        // Case 1: first hook eats the whole-chain budget, second hook is refusing -> REFUSE.
        let events_refuse = Arc::new(RecordingEvents::default());
        let p1: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-observer".into(),
            order: 10,
            timeout: Duration::from_secs(2),
            may_refuse: false,
            delay: Duration::from_millis(120),
            slow_target: None,
            entered: None,
            gate: None,
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let p2: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "guard-refuser".into(),
            order: 20,
            timeout: Duration::from_secs(2),
            may_refuse: true,
            delay: Duration::ZERO,
            slow_target: None,
            entered: None,
            gate: None,
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port_refuse = CoreMessageHookPort::with_participants(
            vec![p1, p2],
            Duration::from_millis(40),
            events_refuse.clone(),
        );
        let err = port_refuse
            .before_send(sample_request("eval_refuse", "alpha", "guarded"))
            .await
            .expect_err("unanswered refusing hook must refuse when chain budget expires");
        assert_eq!(err.code, codes::HOOK_GATEWAY_UNAVAILABLE);
        assert!(events_refuse.snapshot().iter().any(|e| matches!(
            e,
            WsEvent::MessageCheck {
                evaluation_id,
                status: MessageCheckStatus::Refused,
                reason: Some(_),
                ..
            } if evaluation_id == "eval_refuse"
        )));

        // Case 2: only non-refusing hooks remain when chain budget expires -> CONTINUE.
        let events_allow = Arc::new(RecordingEvents::default());
        let q1: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-non-refuser".into(),
            order: 10,
            timeout: Duration::from_secs(2),
            may_refuse: false,
            delay: Duration::from_millis(120),
            slow_target: None,
            entered: None,
            gate: None,
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port_allow = CoreMessageHookPort::with_participants(
            vec![q1],
            Duration::from_millis(40),
            events_allow.clone(),
        );
        let res = port_allow
            .before_send(sample_request("eval_allow", "alpha", "allowed"))
            .await
            .expect("non-refusing timeout must continue");
        assert_eq!(res.action, HookAction::Continue);
        assert_eq!(res.message.body, "allowed");
    }

    #[tokio::test]
    async fn checking_event_emitted_immediately_and_stop_cancels_in_flight_check() {
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let events = Arc::new(RecordingEvents::default());
        let participant: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-check".into(),
            order: 10,
            timeout: Duration::from_secs(5),
            may_refuse: true,
            delay: Duration::ZERO,
            slow_target: None,
            entered: Some(entered.clone()),
            gate: Some(gate),
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port = Arc::new(CoreMessageHookPort::with_participants(
            vec![participant],
            Duration::from_secs(5),
            events.clone(),
        ));

        let port_send = port.clone();
        let send = tokio::spawn(async move {
            port_send
                .before_send(sample_request("eval_stop", "alpha", "cancel me"))
                .await
        });
        entered.notified().await;

        assert!(events.snapshot().iter().any(|e| matches!(
            e,
            WsEvent::MessageCheck {
                evaluation_id,
                status: MessageCheckStatus::Checking,
                ..
            } if evaluation_id == "eval_stop"
        )));

        assert_eq!(port.cancel_for_target("alpha"), 1);
        let err = send
            .await
            .unwrap()
            .expect_err("Stop must cancel in-flight check");
        assert_eq!(err.code, codes::HOOK_REJECTED);
        assert!(events.snapshot().iter().any(|e| matches!(
            e,
            WsEvent::MessageCheck {
                evaluation_id,
                status: MessageCheckStatus::Cancelled,
                ..
            } if evaluation_id == "eval_stop"
        )));
    }

    #[tokio::test]
    async fn changed_message_emits_changed_status_with_hook_id() {
        let events = Arc::new(RecordingEvents::default());
        let participant: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "voice-cleanup".into(),
            order: 10,
            timeout: Duration::from_secs(2),
            may_refuse: false,
            delay: Duration::ZERO,
            slow_target: None,
            entered: None,
            gate: None,
            rewrite_prefix: Some("[clean] ".into()),
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port = CoreMessageHookPort::with_participants(
            vec![participant],
            Duration::from_secs(2),
            events.clone(),
        );
        let res = port
            .before_send(sample_request("eval_chg", "alpha", "raw text"))
            .await
            .unwrap();
        assert_eq!(res.message.body, "[clean] raw text");
        assert!(events.snapshot().iter().any(|e| matches!(
            e,
            WsEvent::MessageCheck {
                evaluation_id,
                status: MessageCheckStatus::Changed,
                changed_by,
                ..
            } if evaluation_id == "eval_chg" && changed_by == &vec!["voice-cleanup".to_string()]
        )));
    }

    #[tokio::test]
    async fn optional_mode_gateway_fail_closed_hook_refuses_on_timeout_and_propagates_remote_error()
    {
        let bridge = GatewayHookBridge::new(4);
        let (_provider, mut rx) = bridge.connect(nexus_contracts::GatewayHookCapabilities {
            protocol_version: 1,
            generation: "gen1".into(),
            events: vec!["before_send".into()],
            active_events: Some(vec!["before_send".into()]),
            fail_closed_events: Some(vec!["before_send".into()]),
            event_timeouts_ms: Some(std::collections::BTreeMap::from([(
                "before_send".into(),
                60,
            )])),
        });
        let events = Arc::new(RecordingEvents::default());
        let port = CoreMessageHookPort::with_gateway(
            Some(bridge.clone()),
            HookGatewayMode::Optional,
            Duration::from_millis(50),
            Duration::from_millis(120),
            events.clone(),
        );

        // 1. Slow fail-closed Gateway hook in Optional mode MUST refuse, never passthrough.
        let _hold = tokio::spawn(async move {
            let _req = rx.recv().await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        });
        let err = port
            .before_send(sample_request("eval_gw_fc", "alpha", "must refuse"))
            .await
            .expect_err("fail-closed Gateway hook timeout must refuse even in Optional mode");
        assert_eq!(err.code, codes::HOOK_GATEWAY_UNAVAILABLE);

        // 2. Gateway remote error MUST propagate as INTERNAL_ERROR even in Optional mode.
        let (provider2, mut rx2) = bridge.connect(nexus_contracts::GatewayHookCapabilities {
            protocol_version: 1,
            generation: "gen2".into(),
            events: vec!["before_send".into()],
            active_events: Some(vec!["before_send".into()]),
            fail_closed_events: Some(Vec::new()),
            event_timeouts_ms: None,
        });
        let reply_task = tokio::spawn(async move {
            if let Some(eval) = rx2.recv().await {
                provider2.complete(
                    eval.correlation_id,
                    Err(nexus_contracts::HookEvaluationFailure {
                        code: "remote_error".into(),
                        message: "remote boom".into(),
                        retryable: false,
                    }),
                );
            }
            provider2
        });
        let remote_err = port
            .before_send(sample_request("eval_gw_remote", "alpha", "boom"))
            .await
            .expect_err("Gateway remote error must propagate");
        let _ = reply_task.await;
        assert_eq!(remote_err.code, codes::INTERNAL_ERROR);
    }

    #[tokio::test]
    async fn stop_by_sender_name_cancels_in_flight_dm_check() {
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let events = Arc::new(RecordingEvents::default());
        let participant: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-check".into(),
            order: 10,
            timeout: Duration::from_secs(5),
            may_refuse: true,
            delay: Duration::ZERO,
            slow_target: None,
            entered: Some(entered.clone()),
            gate: Some(gate),
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port = Arc::new(CoreMessageHookPort::with_participants(
            vec![participant],
            Duration::from_secs(5),
            events.clone(),
        ));
        let port_send = port.clone();
        let send = tokio::spawn(async move {
            port_send
                .before_send(sample_request(
                    "eval_sender_stop",
                    "alpha",
                    "cancel by sender",
                ))
                .await
        });
        entered.notified().await;
        assert_eq!(port.cancel_for_target("owner"), 1);
        let err = send
            .await
            .unwrap()
            .expect_err("Stop on sender must cancel check");
        assert_eq!(err.code, codes::HOOK_REJECTED);
    }

    #[tokio::test]
    async fn optional_mode_gateway_before_send_honors_advertised_event_timeout_above_2s_clamp() {
        let bridge = GatewayHookBridge::new(4);
        let (provider, mut rx) = bridge.connect(nexus_contracts::GatewayHookCapabilities {
            protocol_version: 1,
            generation: "gen-slow-opt".into(),
            events: vec!["before_send".into()],
            active_events: Some(vec!["before_send".into()]),
            fail_closed_events: Some(Vec::new()),
            event_timeouts_ms: Some(std::collections::BTreeMap::from([(
                "before_send".into(),
                600,
            )])),
        });
        let events = Arc::new(RecordingEvents::default());
        // Simulate optional_timeout = 80ms while Gateway advertises 600ms (like 2s vs 6-8s in prod).
        let port = CoreMessageHookPort::with_gateway(
            Some(bridge.clone()),
            HookGatewayMode::Optional,
            Duration::from_millis(80),
            Duration::from_millis(1_000),
            events.clone(),
        );

        let responder = tokio::spawn(async move {
            if let Some(eval) = rx.recv().await {
                // Take 220ms: slower than optional_timeout (80ms), faster than advertised 600ms.
                tokio::time::sleep(Duration::from_millis(220)).await;
                let mut msg = match eval.request {
                    nexus_contracts::HookEvaluationRequest::BeforeSend(req) => req.message,
                    _ => panic!("expected before_send"),
                };
                msg.body = "rewritten after slow optional hook".into();
                provider.complete(
                    eval.correlation_id,
                    Ok(nexus_contracts::HookEvaluationResponse::BeforeSend(
                        HookBeforeSendResult {
                            evaluation_id: "eval_slow_opt".into(),
                            action: HookAction::Continue,
                            message: msg,
                            timing: None,
                            executed_by: vec![HookExecutedBy {
                                hook_id: "slow-optional-hook".into(),
                                entrypoint: "before_send".into(),
                                runtime: "test".into(),
                                artifact_digest: "sha256:test".into(),
                                invocation_id: "inv_slow_opt".into(),
                                outcome: "modified".into(),
                                attestation: serde_json::json!({}),
                            }],
                        },
                    )),
                );
            }
            provider
        });

        let res = port
            .before_send(sample_request("eval_slow_opt", "alpha", "original"))
            .await
            .expect("optional hook within advertised eventTimeoutsMs must complete");
        let _ = responder.await;
        assert_eq!(res.message.body, "rewritten after slow optional hook");
    }

    #[tokio::test]
    async fn stop_on_agent_does_not_cancel_post_to_same_named_thread_or_topic() {
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let events = Arc::new(RecordingEvents::default());
        let participant: Arc<dyn PreSendHookParticipant> = Arc::new(DelayedParticipant {
            id: "slow-check".into(),
            order: 10,
            timeout: Duration::from_secs(5),
            may_refuse: true,
            delay: Duration::ZERO,
            slow_target: None,
            entered: Some(entered.clone()),
            gate: Some(gate.clone()),
            rewrite_prefix: None,
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let port = Arc::new(CoreMessageHookPort::with_participants(
            vec![participant],
            Duration::from_secs(5),
            events.clone(),
        ));

        let mut post_req = sample_request("eval_thread_ops", "alpha", "thread post to ops");
        post_req.message.target = SendTarget::Post {
            thread: "ops".into(),
        };
        let port_send = port.clone();
        let send = tokio::spawn(async move { port_send.before_send(post_req).await });
        entered.notified().await;

        // Stopping agent named "ops" must NOT cancel a post to thread "ops" sent by "owner".
        assert_eq!(port.cancel_for_target("ops"), 0);
        assert_eq!(port.cancel_for_agent(None, None, Some("ops")), 0);
        gate.notify_waiters();
        let res = send
            .await
            .unwrap()
            .expect("thread post must survive stop on same-named agent");
        assert_eq!(res.message.body, "thread post to ops");
    }
}
