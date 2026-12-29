//! Proxy on/off mode, side-by-side package selection (`legacy` vs `generic`), and bounded
//! recovery backoff (`0, 0.5, 1, 2, 4, 8s`, then degraded while continuing to retry).
//!
//! Two scopes:
//! - Global (all agents): live toggleable via `proxy.mode.set` without restarting Nexus or Lens.
//! - Per-agent: persisted in agent metadata (`proxyEnabled`, `proxyChoice`), gated against
//!   attached accounts when disabling.
//!
//! When a proxy dies unexpectedly:
//! - Active turns routed through that proxy are left running while Nexus brings the proxy back on
//!   the same port (`0s, 0.5s, 1s, 2s, 4s, 8s`) so harnesses that retry broken requests finish
//!   their answer without losing output.
//! - Pre-request callers wait event-driven via `wait_until_settled` until it settles to `On`,
//!   `Degraded`, or `Off`.
//! - Only if the proxy really stays away (all six rapid attempts fail and mode moves to `Degraded`)
//!   or was switched off on purpose for this agent/slot are active turns interrupted, with a plain
//!   chat notice explaining why.
//! - While Nexus is `Degraded`, unattached agents can start directly, while Nexus keeps retrying
//!   every 8s and never switches the proxy off for good by itself. Once the proxy is back, mode
//!   returns to `On` and agents resume using it.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use nexus_contracts::{Caller, ContractError, SessionId};
use nexus_store::repos::{normalize_proxy_choice_token, Metadata, Sessions};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::policy::proxy_enabled_env;
use crate::daemon::AppState;

/// Exact rapid recovery schedule: 0s, 0.5s, 1s, 2s, 4s, 8s — then degraded with ongoing 8s retries.
pub const RECOVERY_BACKOFF_MS: [u64; 6] = [0, 500, 1_000, 2_000, 4_000, 8_000];
pub const DEGRADED_RETRY_INTERVAL_MS: u64 = 8_000;

/// Side-by-side proxy package slot managed by Nexus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxySlot {
    /// Existing built-in Node.js proxy (`egregore.proxy`, default for all agents).
    #[default]
    Legacy,
    /// Pass-through native Rust proxy (`egregore.proxy.generic`).
    Generic,
}

impl ProxySlot {
    pub const ALL: [ProxySlot; 2] = [ProxySlot::Legacy, ProxySlot::Generic];

    pub fn as_str(self) -> &'static str {
        match self {
            ProxySlot::Legacy => "legacy",
            ProxySlot::Generic => "generic",
        }
    }

    pub fn plugin_id(self) -> &'static str {
        match self {
            ProxySlot::Legacy => "egregore.proxy",
            ProxySlot::Generic => "egregore.proxy.generic",
        }
    }

    pub fn from_plugin_id(plugin_id: &str) -> Option<Self> {
        match plugin_id.trim() {
            "egregore.proxy" => Some(ProxySlot::Legacy),
            "egregore.proxy.generic" => Some(ProxySlot::Generic),
            _ => None,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match normalize_proxy_choice_token(raw)? {
            "legacy" => Some(ProxySlot::Legacy),
            "generic" => Some(ProxySlot::Generic),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyMode {
    On,
    Recovering,
    Degraded,
    Off,
}

pub struct ProxyLifecycle {
    global_enabled: watch::Sender<bool>,
    mode: watch::Sender<ProxyMode>,
    supervised: AtomicBool,
    recovery_attempt: AtomicUsize,
    last_reason: Mutex<Option<String>>,
}

impl Default for ProxyLifecycle {
    fn default() -> Self {
        Self::new(proxy_enabled_env())
    }
}

impl ProxyLifecycle {
    pub fn new(initial_enabled: bool) -> Self {
        Self::with_supervised(initial_enabled, true)
    }

    /// Construct a lifecycle handle for an `AppState` whose proxy supervisor has not been started
    /// yet. Launch callers do not block on `wait_until_settled` until a supervisor is armed or
    /// started (or an explicit lifecycle transition marks it supervised).
    pub fn new_unsupervised(initial_enabled: bool) -> Self {
        Self::with_supervised(initial_enabled, false)
    }

    fn with_supervised(initial_enabled: bool, supervised: bool) -> Self {
        let initial_mode = if initial_enabled {
            ProxyMode::Recovering
        } else {
            ProxyMode::Off
        };
        let (global_enabled, _) = watch::channel(initial_enabled);
        let (mode, _) = watch::channel(initial_mode);
        Self {
            global_enabled,
            mode,
            supervised: AtomicBool::new(supervised),
            recovery_attempt: AtomicUsize::new(0),
            last_reason: Mutex::new(None),
        }
    }

    pub fn is_supervised(&self) -> bool {
        self.supervised.load(Ordering::SeqCst)
    }

    pub fn has_live_supervisor(&self) -> bool {
        self.global_enabled.receiver_count() > 0
    }

    pub fn mark_supervised(&self) {
        self.supervised.store(true, Ordering::SeqCst);
    }

    pub fn is_global_enabled(&self) -> bool {
        *self.global_enabled.borrow()
    }

    pub fn mode(&self) -> ProxyMode {
        *self.mode.borrow()
    }

    pub fn recovery_attempt(&self) -> usize {
        self.recovery_attempt.load(Ordering::SeqCst)
    }

    pub fn last_reason(&self) -> Option<String> {
        self.last_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn subscribe_global_enabled(&self) -> watch::Receiver<bool> {
        self.global_enabled.subscribe()
    }

    pub fn subscribe_mode(&self) -> watch::Receiver<ProxyMode> {
        self.mode.subscribe()
    }

    /// Toggle the global proxy on or off without restarting Nexus or Lens.
    pub fn set_global_enabled(&self, enabled: bool, reason: Option<String>) {
        self.supervised.store(true, Ordering::SeqCst);
        *self.last_reason.lock().unwrap_or_else(|e| e.into_inner()) = reason;
        if enabled {
            self.recovery_attempt.store(0, Ordering::SeqCst);
            self.global_enabled.send_replace(true);
            if matches!(*self.mode.borrow(), ProxyMode::Off | ProxyMode::Degraded) {
                self.mode.send_replace(ProxyMode::Recovering);
            }
        } else {
            self.recovery_attempt.store(0, Ordering::SeqCst);
            self.global_enabled.send_replace(false);
            self.mode.send_replace(ProxyMode::Off);
        }
    }

    /// Record that the managed proxy is healthy and serving routes.
    pub fn mark_healthy(&self) {
        self.supervised.store(true, Ordering::SeqCst);
        self.recovery_attempt.store(0, Ordering::SeqCst);
        *self.last_reason.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.mode.send_replace(ProxyMode::On);
    }

    /// Move an enabled managed proxy into [`ProxyMode::Recovering`] before clearing its
    /// routing endpoint (for example on child exit or token-rotation recycle) so concurrent
    /// launches wait via `wait_until_settled` instead of observing `On` with a missing endpoint.
    pub fn mark_recovering(&self) {
        self.supervised.store(true, Ordering::SeqCst);
        if self.is_global_enabled() {
            self.mode.send_replace(ProxyMode::Recovering);
        } else {
            self.mode.send_replace(ProxyMode::Off);
        }
    }

    /// Move an enabled managed proxy directly to [`ProxyMode::Degraded`] with `reason` when an
    /// external or preflight obstacle (such as unsafe ancestor directory permissions or a foreign
    /// port holder) prevents immediate startup, while keeping `global_enabled = true` so the
    /// supervisor keeps rechecking and recovers automatically once the obstacle clears.
    pub fn mark_degraded(&self, reason: impl Into<Option<String>>) {
        self.supervised.store(true, Ordering::SeqCst);
        if !self.is_global_enabled() {
            self.mode.send_replace(ProxyMode::Off);
            return;
        }
        *self.last_reason.lock().unwrap_or_else(|e| e.into_inner()) = reason.into();
        self.mode.send_replace(ProxyMode::Degraded);
    }

    /// Reset the backoff counter after the proxy has been healthy long enough.
    pub fn reset_backoff(&self) {
        self.recovery_attempt.store(0, Ordering::SeqCst);
    }

    /// Advance the recovery state machine on an unexpected exit or failed health check.
    ///
    /// Returns `Some(delay)` for attempts 1..=6 (`0s, 0.5s, 1s, 2s, 4s, 8s`) while
    /// keeping mode in [`ProxyMode::Recovering`]. Once all 6 rapid attempts are exhausted,
    /// moves mode to [`ProxyMode::Degraded`] (so unattached agents start directly without
    /// waiting) and keeps returning `Some(8s)` while leaving `global_enabled = true` so the
    /// proxy is never permanently turned off by itself and automatically resumes when back.
    pub fn next_recovery_delay(&self) -> Option<Duration> {
        self.supervised.store(true, Ordering::SeqCst);
        if !self.is_global_enabled() {
            self.mode.send_replace(ProxyMode::Off);
            return None;
        }
        let idx = self.recovery_attempt.fetch_add(1, Ordering::SeqCst);
        if let Some(&ms) = RECOVERY_BACKOFF_MS.get(idx) {
            self.mode.send_replace(ProxyMode::Recovering);
            Some(Duration::from_millis(ms))
        } else {
            *self.last_reason.lock().unwrap_or_else(|e| e.into_inner()) =
                Some("recovery_backoff_degraded".to_string());
            self.mode.send_replace(ProxyMode::Degraded);
            Some(Duration::from_millis(DEGRADED_RETRY_INTERVAL_MS))
        }
    }

    /// Wait event-driven while the proxy is recovering (`0..8s` backoff) until it
    /// settles to [`ProxyMode::On`], [`ProxyMode::Degraded`], or [`ProxyMode::Off`],
    /// or `timeout` elapses.
    pub async fn wait_until_settled(&self, timeout: Duration) -> ProxyMode {
        let mut rx = self.mode.subscribe();
        let current = *rx.borrow_and_update();
        if current != ProxyMode::Recovering {
            return current;
        }
        let waited = tokio::time::timeout(timeout, rx.wait_for(|m| *m != ProxyMode::Recovering))
            .await
            .ok()
            .and_then(|res| res.ok().map(|settled| *settled));
        waited.unwrap_or_else(|| *rx.borrow())
    }
}

/// Plain reason for interrupting an active proxy-routed turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyTurnStopReason {
    /// The managed proxy stayed away after recovery attempts were exhausted.
    StayedAway,
    /// The operator intentionally switched the proxy off (globally or for this agent).
    SwitchedOff,
}

impl ProxyTurnStopReason {
    pub const fn code(self) -> &'static str {
        match self {
            Self::StayedAway => "proxy_unavailable",
            Self::SwitchedOff => "proxy_switched_off",
        }
    }

    pub const fn chat_message(self) -> &'static str {
        match self {
            Self::StayedAway => {
                "Stopped this answer because the local model proxy stopped and could not come back."
            }
            Self::SwitchedOff => {
                "Stopped this answer because the local model proxy was switched off."
            }
        }
    }
}

fn attached_proxy_slot_for_session(state: &AppState, session: &SessionId) -> Option<ProxySlot> {
    state.session_proxy_slot(session).or_else(|| {
        if state.has_attached_proxy_route(session) {
            Some(ProxySlot::Legacy)
        } else {
            None
        }
    })
}

/// Return `true` when at least one active foreground turn is currently routed through `slot`.
pub fn has_active_proxy_routed_turns_for(state: &AppState, slot: ProxySlot) -> bool {
    state
        .agent
        .active_turn_sessions()
        .iter()
        .any(|session| attached_proxy_slot_for_session(state, session) == Some(slot))
}

async fn emit_proxy_turn_stopped_chat_notice(
    state: &AppState,
    session: &SessionId,
    target_turn_id: Option<&str>,
    slot: ProxySlot,
    reason: ProxyTurnStopReason,
) {
    let notice = serde_json::json!({
        "kind": "turn_error",
        "tier": "proxy",
        "state": "failed",
        "sessionId": session.0,
        "proxySlot": slot.as_str(),
        "reason": reason.code(),
        "message": reason.chat_message(),
        "ts": nexus_common::now(),
    });
    state
        .ws
        .emit_scoped_turn_error_and_seal(session, target_turn_id, notice, "interrupted")
        .await;
}

/// Interrupt every currently active foreground turn on sessions routed through `slot`
/// and post a plain explanation in each interrupted chat.
///
/// Called only when the proxy truly stays away (recovery exhausted into `Degraded`) or
/// was switched off on purpose — never on a transient mid-turn crash while recovery is
/// bringing the proxy back on the same port.
pub async fn stop_active_proxy_routed_turns_for_reason(
    state: &AppState,
    slot: ProxySlot,
    reason: ProxyTurnStopReason,
) -> usize {
    let sessions = state.agent.active_turn_sessions();
    let mut stopped = 0usize;
    for session in sessions {
        if attached_proxy_slot_for_session(state, &session) != Some(slot) {
            continue;
        }
        // Capture target turnId BEFORE awaiting interruption so late/post-interrupt notices
        // never contaminate a newer turn B that starts in between.
        let target_turn_id = state.ws.active_foreground_turn_id(&session);
        state
            .ws
            .mark_foreground_stop_requested(&session, target_turn_id.as_deref());
        tracing::warn!(
            target: "nexus::proxy",
            event = "proxy.supervisor.stop_active_turn",
            session_id = %session.0,
            proxy_slot = slot.as_str(),
            reason = reason.code(),
            "interrupting active proxy-routed turn"
        );
        if state.agent.interrupt_active_turn(&session).await.is_ok() {
            emit_proxy_turn_stopped_chat_notice(
                state,
                &session,
                target_turn_id.as_deref(),
                slot,
                reason,
            )
            .await;
            stopped += 1;
        }
    }
    stopped
}

/// Interrupt active foreground turns routed through `slot` because the proxy stayed away.
pub async fn stop_active_proxy_routed_turns_for(state: &AppState, slot: ProxySlot) -> usize {
    stop_active_proxy_routed_turns_for_reason(state, slot, ProxyTurnStopReason::StayedAway).await
}

/// Interrupt any active proxy-routed foreground turn belonging to `agent_id` when the
/// operator explicitly turns off the proxy for that agent, posting a plain notice in chat.
pub async fn stop_active_proxy_routed_turns_for_agent(
    state: &AppState,
    agent_id: &str,
    reason: ProxyTurnStopReason,
) -> usize {
    let sessions = state.agent.active_turn_sessions();
    let mut stopped = 0usize;
    for session in sessions {
        let Some(slot) = attached_proxy_slot_for_session(state, &session) else {
            continue;
        };
        let belongs_to_agent = session.0 == agent_id
            || Sessions::new(&state.store)
                .find_by_session_id(&session)
                .await
                .ok()
                .flatten()
                .is_some_and(|row| row.agent_id.as_deref() == Some(agent_id));
        if !belongs_to_agent {
            continue;
        }
        let target_turn_id = state.ws.active_foreground_turn_id(&session);
        state
            .ws
            .mark_foreground_stop_requested(&session, target_turn_id.as_deref());
        tracing::warn!(
            target: "nexus::proxy",
            event = "proxy.supervisor.stop_active_turn",
            agent_id = agent_id,
            session_id = %session.0,
            proxy_slot = slot.as_str(),
            reason = reason.code(),
            "proxy switched off for agent; interrupting active proxy-routed turn"
        );
        if state.agent.interrupt_active_turn(&session).await.is_ok() {
            emit_proxy_turn_stopped_chat_notice(
                state,
                &session,
                target_turn_id.as_deref(),
                slot,
                reason,
            )
            .await;
            stopped += 1;
        }
    }
    stopped
}

/// Interrupt every currently active foreground turn on sessions routed through any proxy.
pub async fn stop_active_proxy_routed_turns(state: &AppState) -> usize {
    let legacy = stop_active_proxy_routed_turns_for(state, ProxySlot::Legacy).await;
    let generic = stop_active_proxy_routed_turns_for(state, ProxySlot::Generic).await;
    legacy + generic
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyModeGetRequest {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub proxy_choice: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyModeSetRequest {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub proxy_choice: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxySlotStatus {
    pub slot: ProxySlot,
    pub plugin_id: String,
    pub mode: ProxyMode,
    pub global_enabled: bool,
    pub proxy_on: bool,
    pub recovery_attempt: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxySlotsSummary {
    pub legacy: ProxySlotStatus,
    pub generic: ProxySlotStatus,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyModeResponse {
    pub mode: ProxyMode,
    pub global_enabled: bool,
    pub proxy_on: bool,
    pub recovery_attempt: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_proxy_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_proxy_choice: Option<ProxySlot>,
    pub slots: ProxySlotsSummary,
}

pub fn compute_proxy_on_for(state: &AppState, slot: ProxySlot) -> bool {
    let lc = state.proxy_lifecycle_for(slot);
    lc.mode() == ProxyMode::On
        && lc.is_global_enabled()
        && state.plugin_runtime.is_proxy_routing_ready_for(slot)
}

pub fn compute_proxy_on(state: &AppState) -> bool {
    compute_proxy_on_for(state, ProxySlot::Legacy)
}

fn slot_status(state: &AppState, slot: ProxySlot) -> ProxySlotStatus {
    let lc = state.proxy_lifecycle_for(slot);
    ProxySlotStatus {
        slot,
        plugin_id: slot.plugin_id().to_string(),
        mode: lc.mode(),
        global_enabled: lc.is_global_enabled(),
        proxy_on: compute_proxy_on_for(state, slot),
        recovery_attempt: lc.recovery_attempt(),
        reason: lc.last_reason(),
    }
}

pub async fn build_mode_response(state: &AppState, agent_id: Option<&str>) -> ProxyModeResponse {
    build_mode_response_for(state, agent_id, None).await
}

pub async fn build_mode_response_for(
    state: &AppState,
    agent_id: Option<&str>,
    explicit_slot: Option<ProxySlot>,
) -> ProxyModeResponse {
    let clean_agent_id = agent_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let (agent_proxy_enabled, agent_proxy_choice) = match clean_agent_id.as_deref() {
        Some(aid) => (
            Some(
                crate::daemon::account_launch::agent_proxy_enabled_in_store(&state.store, aid)
                    .await,
            ),
            Some(
                crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, aid).await,
            ),
        ),
        None => (None, None),
    };
    let effective_slot = explicit_slot
        .or(agent_proxy_choice)
        .unwrap_or(ProxySlot::Legacy);
    let lc = state.proxy_lifecycle_for(effective_slot);
    ProxyModeResponse {
        mode: lc.mode(),
        global_enabled: lc.is_global_enabled(),
        proxy_on: compute_proxy_on_for(state, effective_slot),
        recovery_attempt: lc.recovery_attempt(),
        reason: lc.last_reason(),
        agent_id: clean_agent_id,
        agent_proxy_enabled,
        agent_proxy_choice,
        slots: ProxySlotsSummary {
            legacy: slot_status(state, ProxySlot::Legacy),
            generic: slot_status(state, ProxySlot::Generic),
        },
    }
}

pub async fn handle_mode_get_rpc(
    state: &AppState,
    caller: &Caller,
    req: ProxyModeGetRequest,
) -> Result<ProxyModeResponse, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    let explicit_slot = match req
        .proxy_choice
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(ProxySlot::parse(raw).ok_or_else(|| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid proxyChoice {raw:?} (expected 'legacy' or 'generic')"),
        })?),
        None => None,
    };
    Ok(build_mode_response_for(state, req.agent_id.as_deref(), explicit_slot).await)
}

pub async fn handle_mode_set_rpc(
    state: &AppState,
    caller: &Caller,
    req: ProxyModeSetRequest,
) -> Result<ProxyModeResponse, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    let agent_id = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let parsed_choice = match req
        .proxy_choice
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(ProxySlot::parse(raw).ok_or_else(|| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid proxyChoice {raw:?} (expected 'legacy' or 'generic')"),
        })?),
        None => None,
    };

    if let Some(aid) = agent_id.as_deref() {
        if req.enabled.is_none() && parsed_choice.is_none() {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "proxy.mode.set for an agent requires 'enabled' and/or 'proxyChoice'"
                    .into(),
            });
        }
        if let Some(enabled) = req.enabled {
            if !enabled {
                crate::daemon::account_launch::validate_agent_proxy_disable_allowed(
                    &state.store,
                    aid,
                    None,
                )
                .await?;
            }
            Metadata::new(&state.store)
                .set_agent_proxy_enabled(aid, enabled)
                .await
                .map_err(|err| err.to_contract_error())?;
            if !enabled {
                stop_active_proxy_routed_turns_for_agent(
                    state,
                    aid,
                    ProxyTurnStopReason::SwitchedOff,
                )
                .await;
            }
        }
        if let Some(slot) = parsed_choice {
            Metadata::new(&state.store)
                .set_agent_proxy_choice(aid, slot.as_str())
                .await
                .map_err(|err| err.to_contract_error())?;
        }
        return Ok(build_mode_response_for(state, Some(aid), None).await);
    }

    let Some(enabled) = req.enabled else {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "global proxy.mode.set requires 'enabled'".into(),
        });
    };
    if let Some(slot) = parsed_choice {
        let live_supervisor = state.proxy_lifecycle_for(slot).has_live_supervisor();
        state
            .proxy_lifecycle_for(slot)
            .set_global_enabled(enabled, req.reason);
        if !enabled && !live_supervisor {
            stop_active_proxy_routed_turns_for_reason(
                state,
                slot,
                ProxyTurnStopReason::SwitchedOff,
            )
            .await;
        }
        return Ok(build_mode_response_for(state, None, Some(slot)).await);
    }
    for slot in ProxySlot::ALL {
        let live_supervisor = state.proxy_lifecycle_for(slot).has_live_supervisor();
        state
            .proxy_lifecycle_for(slot)
            .set_global_enabled(enabled, req.reason.clone());
        if !enabled && !live_supervisor {
            stop_active_proxy_routed_turns_for_reason(
                state,
                slot,
                ProxyTurnStopReason::SwitchedOff,
            )
            .await;
        }
    }
    Ok(build_mode_response_for(state, None, None).await)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyExchangeStopRequest {
    pub exchange_id: String,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub proxy_choice: Option<String>,
}

pub async fn stop_proxy_exchange(
    state: &AppState,
    exchange_id: &str,
    reason: Option<&str>,
    agent_id: Option<&str>,
    proxy_choice: Option<&str>,
) -> Result<serde_json::Value, ContractError> {
    let exchange_id = exchange_id.trim();
    if !super::hmac_signing::is_valid_opaque_id(exchange_id) {
        return Err(ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: "exchangeId must be a 32-char lowercase hex opaqueId".into(),
        });
    }
    let clean_reason = reason.map(str::trim).filter(|s| !s.is_empty());
    if let Some(r) = clean_reason {
        if r.len() > 512 {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "reason must be <= 512 bytes".into(),
            });
        }
    }
    let target_slot = if let Some(raw_choice) =
        proxy_choice.map(str::trim).filter(|s| !s.is_empty())
    {
        ProxySlot::parse(raw_choice).ok_or_else(|| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: format!("invalid proxyChoice {raw_choice:?} (expected 'legacy' or 'generic')"),
        })?
    } else if let Some(aid) = agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, aid).await
    } else if let Some(aid) = state.proxy_raw_stream.agent_for_exchange(exchange_id) {
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, &aid).await
    } else {
        ProxySlot::Generic
    };
    let ready = super::discovery::resolve_ready_control_for(state, target_slot)
        .await
        .map_err(|err| ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!(
                "{} (slot={}): {}",
                err.code.as_str(),
                target_slot.as_str(),
                err.message
            ),
        })?;
    ready
        .client
        .stop_exchange(exchange_id, clean_reason)
        .await
        .map_err(|err| ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("proxy exchange.stop failed: {err}"),
        })
}

pub async fn handle_exchange_stop_rpc(
    state: &AppState,
    caller: &Caller,
    req: ProxyExchangeStopRequest,
) -> Result<serde_json::Value, ContractError> {
    crate::daemon::app::mcp_grants::require_local_human_operator(caller)?;
    stop_proxy_exchange(
        state,
        &req.exchange_id,
        req.reason.as_deref(),
        req.agent_id.as_deref(),
        req.proxy_choice.as_deref(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_common::Config;
    use nexus_contracts::{Locality, SessionId, Tier};
    use nexus_store::repos::{Agents, NewAgent};
    use nexus_store::Store;
    use std::sync::Arc;

    fn local_operator() -> Caller {
        Caller {
            agent_id: None,
            session: SessionId(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
            name: "Operator".into(),
            project: "default".into(),
            tier: Tier::Admin,
            locality: Locality::Local,
            access: Some("local-operator".into()),
            principal_id: None,
        }
    }

    #[test]
    fn backoff_follows_six_step_schedule_then_degrades_without_turning_off() {
        let lc = ProxyLifecycle::new(true);
        lc.mark_healthy();
        assert_eq!(lc.mode(), ProxyMode::On);
        assert!(lc.is_global_enabled());

        let expected = [0, 500, 1_000, 2_000, 4_000, 8_000];
        for ms in expected {
            assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(ms)));
            assert_eq!(lc.mode(), ProxyMode::Recovering);
            assert!(lc.is_global_enabled());
        }
        // After the 6 rapid retries, proxy enters Degraded (never permanently Off!) and
        // continues retrying every 8s until healthy again.
        assert_eq!(
            lc.next_recovery_delay(),
            Some(Duration::from_millis(DEGRADED_RETRY_INTERVAL_MS))
        );
        assert_eq!(lc.mode(), ProxyMode::Degraded);
        assert!(lc.is_global_enabled());
        assert_eq!(
            lc.last_reason().as_deref(),
            Some("recovery_backoff_degraded")
        );

        // When the proxy comes back healthy, mode flips back to On and backoff resets.
        lc.mark_healthy();
        assert_eq!(lc.mode(), ProxyMode::On);
        assert_eq!(lc.last_reason(), None);
        assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(0)));
    }

    #[test]
    fn healthy_recovery_resets_backoff_schedule() {
        let lc = ProxyLifecycle::new(true);
        assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(0)));
        assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(500)));
        lc.mark_healthy();
        assert_eq!(lc.mode(), ProxyMode::On);
        assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(0)));
    }

    #[tokio::test]
    async fn waiters_park_during_recovery_and_wake_on_on_or_off() {
        let lc = Arc::new(ProxyLifecycle::new(true));
        assert_eq!(lc.mode(), ProxyMode::Recovering);

        let w1 = {
            let lc = Arc::clone(&lc);
            tokio::spawn(async move { lc.wait_until_settled(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!w1.is_finished());
        lc.mark_healthy();
        assert_eq!(w1.await.unwrap(), ProxyMode::On);

        assert_eq!(lc.next_recovery_delay(), Some(Duration::from_millis(0)));
        let w2 = {
            let lc = Arc::clone(&lc);
            tokio::spawn(async move { lc.wait_until_settled(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!w2.is_finished());
        lc.set_global_enabled(false, Some("operator_off".into()));
        assert_eq!(w2.await.unwrap(), ProxyMode::Off);
    }

    #[tokio::test]
    async fn global_and_single_agent_on_off_rpcs_work_independently() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        Agents::new(&state.store)
            .create(NewAgent {
                agent_id: "a_toggle_1".into(),
                project: "default".into(),
                name: Some("worker".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();

        let op = local_operator();
        // Single-agent off leaves global on.
        let agent_off = handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: Some(false),
                agent_id: Some("a_toggle_1".into()),
                proxy_choice: None,
                reason: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(agent_off.agent_proxy_enabled, Some(false));
        assert_eq!(agent_off.agent_proxy_choice, Some(ProxySlot::Legacy));
        assert!(agent_off.global_enabled);

        // Single-agent back on and switched to generic proxy.
        let agent_generic = handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: Some(true),
                agent_id: Some("a_toggle_1".into()),
                proxy_choice: Some("generic".into()),
                reason: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(agent_generic.agent_proxy_enabled, Some(true));
        assert_eq!(agent_generic.agent_proxy_choice, Some(ProxySlot::Generic));

        // Switch back to legacy without toggling enabled.
        let agent_legacy = handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: None,
                agent_id: Some("a_toggle_1".into()),
                proxy_choice: Some("legacy".into()),
                reason: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(agent_legacy.agent_proxy_enabled, Some(true));
        assert_eq!(agent_legacy.agent_proxy_choice, Some(ProxySlot::Legacy));

        // Global off switches mode to Off without touching single-agent flag.
        let global_off = handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: Some(false),
                agent_id: None,
                proxy_choice: None,
                reason: Some("maintenance".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(global_off.mode, ProxyMode::Off);
        assert!(!global_off.global_enabled);

        let g = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: Some("a_toggle_1".into()),
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(g.mode, ProxyMode::Off);
        assert_eq!(g.agent_proxy_enabled, Some(true));
        assert_eq!(g.agent_proxy_choice, Some(ProxySlot::Legacy));
        assert!(!g.proxy_on);
    }

    #[tokio::test]
    async fn proxy_on_requires_mode_on_global_enabled_and_routing_ready() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        let op = local_operator();

        state.proxy_lifecycle.set_global_enabled(true, None);
        state.proxy_lifecycle.mark_healthy();
        state.plugin_runtime.set_proxy_routing_endpoint(None);
        let without_endpoint = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: None,
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert!(!without_endpoint.proxy_on);

        state
            .plugin_runtime
            .set_proxy_routing_endpoint(Some("http://127.0.0.1:4198".into()));
        let with_endpoint = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: None,
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert!(with_endpoint.proxy_on);

        state
            .proxy_lifecycle
            .set_global_enabled(false, Some("disabled".into()));
        let global_disabled = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: None,
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert!(!global_disabled.proxy_on);
    }

    #[tokio::test]
    async fn degraded_proxy_unblocks_waiters_and_recovers_to_on() {
        let lc = Arc::new(ProxyLifecycle::new(true));
        for _ in RECOVERY_BACKOFF_MS {
            assert!(lc.next_recovery_delay().is_some());
        }
        assert_eq!(lc.mode(), ProxyMode::Recovering);

        let waiter = {
            let lc = Arc::clone(&lc);
            tokio::spawn(async move { lc.wait_until_settled(Duration::from_secs(2)).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());

        // Exhausting the 6 rapid attempts enters Degraded (unblocking waiters), keeps global_enabled
        // true, and continues scheduling 8s retries until the proxy comes back.
        assert_eq!(
            lc.next_recovery_delay(),
            Some(Duration::from_millis(DEGRADED_RETRY_INTERVAL_MS))
        );
        assert_eq!(waiter.await.unwrap(), ProxyMode::Degraded);
        assert!(lc.is_global_enabled());

        lc.mark_healthy();
        assert_eq!(lc.mode(), ProxyMode::On);
    }

    #[tokio::test]
    async fn proxy_mode_get_follows_each_agents_selected_proxy_slot() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        let op = local_operator();

        for aid in ["agent_legacy_slot", "agent_generic_slot"] {
            Agents::new(&state.store)
                .create(NewAgent {
                    agent_id: aid.into(),
                    project: "default".into(),
                    name: Some(aid.into()),
                    default_harness: Some("claude".into()),
                    role: None,
                    tier: Some("agent".into()),
                    owner: None,
                })
                .await
                .unwrap();
        }

        // Switch only agent_generic_slot to generic; agent_legacy_slot remains legacy by default.
        handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: None,
                agent_id: Some("agent_generic_slot".into()),
                proxy_choice: Some("generic".into()),
                reason: None,
            },
        )
        .await
        .unwrap();

        // Mark only generic healthy & ready; legacy stays not-ready.
        state
            .proxy_lifecycle_for(ProxySlot::Legacy)
            .set_global_enabled(true, None);
        state
            .plugin_runtime
            .set_proxy_routing_endpoint_for(ProxySlot::Legacy, None);
        state
            .proxy_lifecycle_for(ProxySlot::Generic)
            .set_global_enabled(true, None);
        state.proxy_lifecycle_for(ProxySlot::Generic).mark_healthy();
        state.plugin_runtime.set_proxy_routing_endpoint_for(
            ProxySlot::Generic,
            Some("http://127.0.0.1:4201".into()),
        );

        let leg = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: Some("agent_legacy_slot".into()),
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(leg.agent_proxy_choice, Some(ProxySlot::Legacy));
        assert!(!leg.proxy_on);
        assert!(!leg.slots.legacy.proxy_on);
        assert!(leg.slots.generic.proxy_on);

        let gen_resp = handle_mode_get_rpc(
            &state,
            &op,
            ProxyModeGetRequest {
                agent_id: Some("agent_generic_slot".into()),
                proxy_choice: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(gen_resp.agent_proxy_choice, Some(ProxySlot::Generic));
        assert!(gen_resp.proxy_on);
    }

    #[tokio::test]
    async fn unsupervised_proxy_lifecycle_does_not_block_until_supervised() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        assert!(!state.proxy_lifecycle.is_supervised());

        let started = std::time::Instant::now();
        let (slot, _mode) = state
            .wait_for_agent_proxy_settled("agent_unsupervised")
            .await;
        assert_eq!(slot, ProxySlot::Legacy);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "unsupervised lifecycle must not block launches waiting for a non-existent supervisor"
        );

        state.arm_proxy_boot_pending();
        assert!(state.proxy_lifecycle.is_supervised());
        state.proxy_lifecycle.set_global_enabled(true, None);
        assert_eq!(state.proxy_lifecycle.mode(), ProxyMode::Recovering);

        let st = state.clone();
        let waiter =
            tokio::spawn(
                async move { st.wait_for_agent_proxy_settled("agent_unsupervised").await },
            );
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !waiter.is_finished(),
            "supervised recovering proxy must park launches"
        );
        state.proxy_lifecycle.mark_healthy();
        let (settled_slot, settled_mode) = waiter.await.unwrap();
        assert_eq!(settled_slot, ProxySlot::Legacy);
        assert_eq!(settled_mode, ProxyMode::On);
    }
}
