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

use nexus_contracts::{Caller, ContractError, ProxyErrorCode, SessionId};
use nexus_store::repos::agents::Agents;
use nexus_store::repos::{normalize_proxy_choice_token, Metadata, Sessions};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::hmac_signing::ProxyReportedCapabilities;
use super::policy::proxy_enabled_env;
use crate::cli::plugin_registry::PluginState;
use crate::daemon::AppState;

/// Exact rapid recovery schedule: 0s, 0.5s, 1s, 2s, 4s, 8s — then degraded with ongoing 8s retries.
pub const RECOVERY_BACKOFF_MS: [u64; 6] = [0, 500, 1_000, 2_000, 4_000, 8_000];
pub const DEGRADED_RETRY_INTERVAL_MS: u64 = 8_000;

/// Side-by-side proxy package slot managed by Nexus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxySlot {
    /// Existing built-in Node.js proxy (`egregore.proxy`, explicit rollback choice).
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

#[derive(Clone, Copy, PartialEq)]
pub(super) enum SlotDemand {
    Initial,
    Parked,
    Requested,
}

pub struct ProxyLifecycle {
    demand: watch::Sender<SlotDemand>,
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
            demand: watch::channel(SlotDemand::Initial).0,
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

    // A switch can race the initial store scan. Never overwrite a pending request.
    pub(super) fn park_until_requested(&self) -> watch::Receiver<SlotDemand> {
        self.demand.send_if_modified(|d| {
            if *d != SlotDemand::Initial {
                return false;
            }
            *d = SlotDemand::Parked;
            true
        });
        self.demand.subscribe()
    }

    pub(crate) fn request_start(&self) {
        self.demand.send_if_modified(|d| {
            let changed = *d != SlotDemand::Requested;
            *d = SlotDemand::Requested;
            changed
        });
    }

    fn parked(&self) -> bool {
        *self.demand.borrow() == SlotDemand::Parked
    }

    pub fn mode(&self) -> ProxyMode {
        if self.parked() {
            return ProxyMode::Off;
        }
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
        if self.parked() {
            return ProxyMode::Off;
        }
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
            Some(ProxySlot::Generic)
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

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatusQuery {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub proxy_choice: Option<String>,
}

/// Live status of one proxy slot (`legacy` or `generic`), including capabilities reported
/// directly by the running proxy in its authenticated `health` response (never inferred from
/// package version or path).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxySlotStatusReport {
    pub slot: ProxySlot,
    pub plugin_id: String,
    pub installed: bool,
    pub plugin_enabled: bool,
    pub mode: ProxyMode,
    pub global_enabled: bool,
    pub routing_ready: bool,
    pub running: bool,
    pub proxy_on: bool,
    pub capabilities: ProxyReportedCapabilities,
    pub capabilities_reported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatusSlots {
    pub legacy: ProxySlotStatusReport,
    pub generic: ProxySlotStatusReport,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyAgentStatusReport {
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub enabled: bool,
    pub slot: ProxySlot,
    pub plugin_id: String,
    pub installed: bool,
    pub plugin_enabled: bool,
    pub running: bool,
    pub proxy_on: bool,
    pub capabilities: ProxyReportedCapabilities,
    pub capabilities_reported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStatusResponse {
    pub slot: ProxySlot,
    pub plugin_id: String,
    pub installed: bool,
    pub enabled: bool,
    pub running: bool,
    pub proxy_on: bool,
    pub capabilities: ProxyReportedCapabilities,
    pub capabilities_reported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub slots: ProxyStatusSlots,
    pub per_agent: Vec<ProxyAgentStatusReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<ProxyAgentStatusReport>,
}

async fn probe_slot_status_report(
    state: &AppState,
    slot: ProxySlot,
    registry_entry: Option<(bool, bool)>, // (installed, plugin_enabled)
    registry_error: Option<&str>,
) -> ProxySlotStatusReport {
    let lc = state.proxy_lifecycle_for(slot);
    let mode = lc.mode();
    let global_enabled = lc.is_global_enabled();
    let routing_ready = state.plugin_runtime.is_proxy_routing_ready_for(slot);
    let proxy_on = compute_proxy_on_for(state, slot);
    let (mut installed, plugin_enabled) = registry_entry.unwrap_or((false, false));

    if lc.parked() {
        return ProxySlotStatusReport {
            slot,
            plugin_id: slot.plugin_id().to_string(),
            installed,
            plugin_enabled,
            mode,
            global_enabled,
            routing_ready,
            running: false,
            proxy_on,
            capabilities: ProxyReportedCapabilities::default(),
            capabilities_reported: false,
            instance_id: None,
            reason: None,
        };
    }

    if let Some(err) = registry_error {
        return ProxySlotStatusReport {
            slot,
            plugin_id: slot.plugin_id().to_string(),
            installed: false,
            plugin_enabled: false,
            mode,
            global_enabled,
            routing_ready,
            running: false,
            proxy_on,
            capabilities: ProxyReportedCapabilities::default(),
            capabilities_reported: false,
            instance_id: None,
            reason: Some(format!("plugin registry unavailable: {err}")),
        };
    }

    if !installed {
        // Distinguish truly absent from an active grant registered outside registry.json.
        let probe = tokio::time::timeout(
            Duration::from_secs(2),
            super::discovery::resolve_ready_control_for(state, slot),
        )
        .await;
        match probe {
            Ok(Ok(ready)) => {
                installed = true;
                let capabilities = match ready.capabilities {
                    Some(caps) => Some(caps),
                    None => tokio::time::timeout(
                        Duration::from_secs(2),
                        ready.client.probe_health_capabilities(&ready.instance_id),
                    )
                    .await
                    .ok()
                    .flatten(),
                };
                let capabilities_reported = capabilities.is_some();
                let capabilities = capabilities.unwrap_or_default();
                let reason = if !capabilities_reported {
                    Some("running proxy did not report capabilities in its health response".into())
                } else {
                    Some("proxy is running with a grant but is not enabled in the plugin registry".into())
                };
                return ProxySlotStatusReport {
                    slot,
                    plugin_id: slot.plugin_id().to_string(),
                    installed,
                    plugin_enabled: false,
                    mode,
                    global_enabled,
                    routing_ready,
                    running: true,
                    proxy_on,
                    capabilities,
                    capabilities_reported,
                    instance_id: Some(ready.instance_id),
                    reason,
                };
            }
            Ok(Err(err)) if err.code == ProxyErrorCode::ProxyNotInstalled => {
                return ProxySlotStatusReport {
                    slot,
                    plugin_id: slot.plugin_id().to_string(),
                    installed: false,
                    plugin_enabled: false,
                    mode,
                    global_enabled,
                    routing_ready,
                    running: false,
                    proxy_on,
                    capabilities: ProxyReportedCapabilities::default(),
                    capabilities_reported: false,
                    instance_id: None,
                    reason: Some("not_installed: proxy plugin is not installed".into()),
                };
            }
            Ok(Err(err)) => {
                return ProxySlotStatusReport {
                    slot,
                    plugin_id: slot.plugin_id().to_string(),
                    installed: true,
                    plugin_enabled: false,
                    mode,
                    global_enabled,
                    routing_ready,
                    running: false,
                    proxy_on,
                    capabilities: ProxyReportedCapabilities::default(),
                    capabilities_reported: false,
                    instance_id: None,
                    reason: Some(err.message),
                };
            }
            Err(_) => {
                return ProxySlotStatusReport {
                    slot,
                    plugin_id: slot.plugin_id().to_string(),
                    installed: false,
                    plugin_enabled: false,
                    mode,
                    global_enabled,
                    routing_ready,
                    running: false,
                    proxy_on,
                    capabilities: ProxyReportedCapabilities::default(),
                    capabilities_reported: false,
                    instance_id: None,
                    reason: Some("proxy status check timed out".into()),
                };
            }
        }
    }

    if !plugin_enabled {
        return ProxySlotStatusReport {
            slot,
            plugin_id: slot.plugin_id().to_string(),
            installed: true,
            plugin_enabled: false,
            mode,
            global_enabled,
            routing_ready,
            running: false,
            proxy_on,
            capabilities: ProxyReportedCapabilities::default(),
            capabilities_reported: false,
            instance_id: None,
            reason: Some("disabled: proxy plugin is switched off".into()),
        };
    }

    let probe = tokio::time::timeout(
        Duration::from_secs(2),
        super::discovery::resolve_ready_control_for(state, slot),
    )
    .await;
    match probe {
        Ok(Ok(ready)) => {
            let capabilities = match ready.capabilities {
                Some(caps) => Some(caps),
                None => tokio::time::timeout(
                    Duration::from_secs(2),
                    ready.client.probe_health_capabilities(&ready.instance_id),
                )
                .await
                .ok()
                .flatten(),
            };
            let capabilities_reported = capabilities.is_some();
            let capabilities = capabilities.unwrap_or_default();
            let reason = if !capabilities_reported {
                Some("running proxy did not report capabilities in its health response".into())
            } else if !global_enabled || mode == ProxyMode::Off {
                Some("disabled: proxy mode is switched off".into())
            } else {
                None
            };
            ProxySlotStatusReport {
                slot,
                plugin_id: slot.plugin_id().to_string(),
                installed: true,
                plugin_enabled: true,
                mode,
                global_enabled,
                routing_ready,
                running: true,
                proxy_on,
                capabilities,
                capabilities_reported,
                instance_id: Some(ready.instance_id),
                reason,
            }
        }
        Ok(Err(err)) => ProxySlotStatusReport {
            slot,
            plugin_id: slot.plugin_id().to_string(),
            installed: true,
            plugin_enabled: true,
            mode,
            global_enabled,
            routing_ready,
            running: false,
            proxy_on,
            capabilities: ProxyReportedCapabilities::default(),
            capabilities_reported: false,
            instance_id: None,
            reason: Some(err.message),
        },
        Err(_) => ProxySlotStatusReport {
            slot,
            plugin_id: slot.plugin_id().to_string(),
            installed: true,
            plugin_enabled: true,
            mode,
            global_enabled,
            routing_ready,
            running: false,
            proxy_on,
            capabilities: ProxyReportedCapabilities::default(),
            capabilities_reported: false,
            instance_id: None,
            reason: Some("proxy health verification timed out".into()),
        },
    }
}

fn agent_report_from_slot(
    agent_id: String,
    name: Option<String>,
    enabled: bool,
    slot_report: &ProxySlotStatusReport,
) -> ProxyAgentStatusReport {
    let reason = if !enabled {
        Some("disabled: proxy is switched off for this agent".into())
    } else {
        slot_report.reason.clone()
    };
    ProxyAgentStatusReport {
        agent_id,
        name,
        enabled,
        slot: slot_report.slot,
        plugin_id: slot_report.plugin_id.clone(),
        installed: slot_report.installed,
        plugin_enabled: slot_report.plugin_enabled,
        running: slot_report.running,
        proxy_on: enabled && slot_report.proxy_on,
        capabilities: slot_report.capabilities,
        capabilities_reported: slot_report.capabilities_reported,
        reason,
    }
}

/// Build the unified read-only `proxy.status` report covering installation, enablement, live
/// running health, per-agent selection, and capabilities reported directly by the running proxy.
pub async fn build_proxy_status_response(
    state: &AppState,
    agent_id: Option<&str>,
    explicit_slot: Option<ProxySlot>,
) -> ProxyStatusResponse {
    let (legacy_entry, generic_entry, registry_error) = match state.plugin_manager.list_plugins_with_runtime() {
        Ok(plugins) => {
            let find = |id: &str| {
                plugins
                    .iter()
                    .find(|p| p.record.id == id)
                    .map(|p| (true, p.desired_state == PluginState::Enabled))
            };
            (
                find(ProxySlot::Legacy.plugin_id()),
                find(ProxySlot::Generic.plugin_id()),
                None,
            )
        }
        Err(err) => (None, None, Some(err.message)),
    };

    let (legacy, generic) = tokio::join!(
        probe_slot_status_report(state, ProxySlot::Legacy, legacy_entry, registry_error.as_deref()),
        probe_slot_status_report(state, ProxySlot::Generic, generic_entry, registry_error.as_deref()),
    );

    let slot_for = |slot: ProxySlot| match slot {
        ProxySlot::Legacy => &legacy,
        ProxySlot::Generic => &generic,
    };

    let clean_agent_id = agent_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut per_agent = Vec::new();
    let per_agent_error = match Agents::new(&state.store).list(None, false).await {
        Ok(rows) => {
            for row in rows {
                if let Some(ref target) = clean_agent_id {
                    if row.agent_id != *target {
                        continue;
                    }
                }
                let enabled =
                    nexus_store::repos::resolve_agent_proxy_enabled(row.metadata_json.as_deref());
                let slot = ProxySlot::parse(nexus_store::repos::resolve_agent_proxy_choice(
                    row.metadata_json.as_deref(),
                ))
                .unwrap_or(ProxySlot::Generic);
                per_agent.push(agent_report_from_slot(
                    row.agent_id,
                    row.name,
                    enabled,
                    slot_for(slot),
                ));
            }
            None
        }
        Err(err) => Some(format!("agent list unavailable: {err}")),
    };

    let (agent, agent_lookup_reason) = match clean_agent_id.as_deref() {
        Some(aid) => match per_agent.first().cloned() {
            Some(found) => (Some(found), None),
            None if per_agent_error.is_some() => (None, per_agent_error.clone()),
            None => (None, Some(format!("agent not found: {aid}"))),
        },
        None => (None, per_agent_error.clone()),
    };

    let selected_slot = if let Some(s) = explicit_slot {
        s
    } else if let Some(ref a) = agent {
        a.slot
    } else if generic.installed || generic.running {
        ProxySlot::Generic
    } else if legacy.installed || legacy.running {
        ProxySlot::Legacy
    } else {
        ProxySlot::Generic
    };
    let selected = slot_for(selected_slot);
    let top_enabled = if clean_agent_id.is_some() {
        match &agent {
            Some(a) => a.enabled && selected.plugin_enabled && selected.global_enabled,
            None => false,
        }
    } else {
        selected.plugin_enabled && selected.global_enabled
    };
    let top_proxy_on = if clean_agent_id.is_some() {
        match &agent {
            Some(a) => a.enabled && selected.proxy_on,
            None => false,
        }
    } else {
        selected.proxy_on
    };
    let top_reason = if let Some(ref a) = agent {
        if !a.enabled {
            Some("disabled: proxy is switched off for this agent".into())
        } else {
            selected.reason.clone()
        }
    } else {
        agent_lookup_reason.or_else(|| selected.reason.clone())
    };

    ProxyStatusResponse {
        slot: selected_slot,
        plugin_id: selected.plugin_id.clone(),
        installed: selected.installed,
        enabled: top_enabled,
        running: selected.running,
        proxy_on: top_proxy_on,
        capabilities: selected.capabilities,
        capabilities_reported: selected.capabilities_reported,
        reason: top_reason,
        slots: ProxyStatusSlots { legacy, generic },
        per_agent,
        agent,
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
            Some(crate::daemon::account_launch::agent_proxy_enabled_in_store(&state.store, aid).await),
            Some(crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, aid).await),
        ),
        None => (None, None),
    };
    let effective_slot = explicit_slot.or(agent_proxy_choice).unwrap_or(ProxySlot::Generic);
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
    let explicit_slot = match req.proxy_choice.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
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
            state.proxy_lifecycle_for(slot).request_start();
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
        if enabled {
            // A named slot is an explicit selection. A blanket enable is not.
            state.proxy_lifecycle_for(slot).request_start();
        }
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
    let target_slot = if let Some(raw_choice) = proxy_choice.map(str::trim).filter(|s| !s.is_empty())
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
        assert_eq!(lc.last_reason().as_deref(), Some("recovery_backoff_degraded"));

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
        assert_eq!(agent_off.agent_proxy_choice, Some(ProxySlot::Generic));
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

        state.generic_proxy_lifecycle.set_global_enabled(true, None);
        state.generic_proxy_lifecycle.mark_healthy();
        state
            .plugin_runtime
            .set_proxy_routing_endpoint_for(ProxySlot::Generic, None);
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
            .set_proxy_routing_endpoint_for(ProxySlot::Generic, Some("http://127.0.0.1:4198".into()));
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
            .generic_proxy_lifecycle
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

        // Switch only agent_legacy_slot to legacy; agent_generic_slot remains generic by default.
        handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: None,
                agent_id: Some("agent_legacy_slot".into()),
                proxy_choice: Some("legacy".into()),
                reason: None,
            },
        )
        .await
        .unwrap();

        // Mark only generic healthy & ready; legacy stays not-ready.
        state.proxy_lifecycle_for(ProxySlot::Legacy).set_global_enabled(true, None);
        state.plugin_runtime.set_proxy_routing_endpoint_for(ProxySlot::Legacy, None);
        state.proxy_lifecycle_for(ProxySlot::Generic).set_global_enabled(true, None);
        state.proxy_lifecycle_for(ProxySlot::Generic).mark_healthy();
        state
            .plugin_runtime
            .set_proxy_routing_endpoint_for(ProxySlot::Generic, Some("http://127.0.0.1:4201".into()));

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
        let (slot, _mode) = state.wait_for_agent_proxy_settled("agent_unsupervised").await;
        assert_eq!(slot, ProxySlot::Generic);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "unsupervised lifecycle must not block launches waiting for a non-existent supervisor"
        );

        state.arm_proxy_boot_pending();
        assert!(state.generic_proxy_lifecycle.is_supervised());
        state.generic_proxy_lifecycle.set_global_enabled(true, None);
        assert_eq!(state.generic_proxy_lifecycle.mode(), ProxyMode::Recovering);

        let st = state.clone();
        let waiter = tokio::spawn(async move {
            st.wait_for_agent_proxy_settled("agent_unsupervised").await
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!waiter.is_finished(), "supervised recovering proxy must park launches");
        state.generic_proxy_lifecycle.mark_healthy();
        let (settled_slot, settled_mode) = waiter.await.unwrap();
        assert_eq!(settled_slot, ProxySlot::Generic);
        assert_eq!(settled_mode, ProxyMode::On);
    }

    #[tokio::test]
    async fn daemon_boot_arms_generic_proxy_wait_before_supervisor_starts() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.db_path = tmp.path().join("nexus.db").to_string_lossy().into_owned();
        let store = Arc::new(Store::open(&cfg.db_path).await.unwrap());
        store.migrate().await.unwrap();

        let daemon_no_proxy =
            AppState::wire_pty_for_daemon_boot(store.clone(), &cfg, None, None, false);
        assert!(!daemon_no_proxy.generic_proxy_lifecycle.is_supervised());

        // Reproduce immediate `launch --headless --detach --name sample agy` right after
        // `daemon start`, before `spawn_proxy_supervisor` runs `mark_supervised()`.
        let state = AppState::wire_pty_for_daemon_boot(store, &cfg, None, None, true);
        assert!(state.proxy_lifecycle.is_supervised());
        assert!(state.generic_proxy_lifecycle.is_supervised());
        assert_eq!(state.generic_proxy_lifecycle.mode(), ProxyMode::Recovering);
        assert!(
            !state
                .plugin_runtime
                .is_proxy_routing_ready_for(ProxySlot::Generic)
        );

        let launch_state = state.clone();
        let waiter = tokio::spawn(async move {
            launch_state
                .wait_for_agent_proxy_settled("agent_immediate_boot_launch")
                .await
        });
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !waiter.is_finished(),
            "immediate launch after daemon start must wait for generic proxy instead of failing unready"
        );

        // Publish endpoint before marking healthy, matching supervisor.rs:2820-2826.
        state.plugin_runtime.set_proxy_routing_endpoint_for(
            ProxySlot::Generic,
            Some("http://127.0.0.1:43997".into()),
        );
        state.generic_proxy_lifecycle.mark_healthy();
        state.mark_proxy_boot_settled();

        let (slot, mode) = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("immediate launch must wake as soon as generic proxy becomes ready")
            .unwrap();
        assert_eq!(slot, ProxySlot::Generic);
        assert_eq!(mode, ProxyMode::On);
        assert!(
            state
                .plugin_runtime
                .is_proxy_routing_ready_for(ProxySlot::Generic)
        );
    }

    #[tokio::test]
    async fn proxy_status_reports_absent_disabled_and_per_agent_selection() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let mut cfg = Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let store = Arc::new(Store::open(&db_path.to_string_lossy()).await.unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::wire(store, &cfg);
        state.plugin_manager = crate::daemon::plugin_manager::PluginManager::new(
            dir.path().to_path_buf(),
            None,
            state.retention_registry.clone(),
        );
        let op = local_operator();

        for aid in ["agent_off", "agent_gen"] {
            Agents::new(&state.store)
                .create(NewAgent {
                    agent_id: aid.into(),
                    project: "default".into(),
                    name: Some(aid.into()),
                    default_harness: Some("test-harness".into()),
                    role: None,
                    tier: Some("agent".into()),
                    owner: None,
                })
                .await
                .unwrap();
        }
        handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: Some(false),
                agent_id: Some("agent_off".into()),
                proxy_choice: Some("legacy".into()),
                reason: None,
            },
        )
        .await
        .unwrap();
        handle_mode_set_rpc(
            &state,
            &op,
            ProxyModeSetRequest {
                enabled: None,
                agent_id: Some("agent_gen".into()),
                proxy_choice: Some("generic".into()),
                reason: None,
            },
        )
        .await
        .unwrap();

        let status = build_proxy_status_response(&state, None, None).await;
        assert!(!status.installed);
        assert!(!status.enabled);
        assert!(!status.running);
        assert!(!status.capabilities_reported);
        assert!(!status.capabilities.raw_stream);
        assert!(!status.capabilities.body_hooks);
        assert_eq!(status.per_agent.len(), 2);

        let a_off = status
            .per_agent
            .iter()
            .find(|a| a.agent_id == "agent_off")
            .expect("agent_off");
        assert!(!a_off.enabled);
        assert_eq!(a_off.slot, ProxySlot::Legacy);
        assert!(
            a_off
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("switched off for this agent"))
        );

        let a_gen = status
            .per_agent
            .iter()
            .find(|a| a.agent_id == "agent_gen")
            .expect("agent_gen");
        assert!(a_gen.enabled);
        assert_eq!(a_gen.slot, ProxySlot::Generic);
        assert!(
            a_gen
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("not_installed"))
        );

        // Filtered query for one agent returns only that agent in `per_agent`.
        let scoped = build_proxy_status_response(&state, Some("agent_off"), None).await;
        assert_eq!(scoped.slot, ProxySlot::Legacy);
        assert!(!scoped.enabled);
        assert!(!scoped.proxy_on);
        assert_eq!(scoped.per_agent.len(), 1);
        assert_eq!(scoped.per_agent[0].agent_id, "agent_off");
        assert_eq!(
            scoped.agent.as_ref().map(|a| a.agent_id.as_str()),
            Some("agent_off")
        );

        // Missing agent never synthesizes enabled=true / legacy defaults.
        let missing = build_proxy_status_response(&state, Some("agent_missing"), None).await;
        assert!(missing.agent.is_none());
        assert!(missing.per_agent.is_empty());
        assert!(!missing.enabled);
        assert!(!missing.proxy_on);
        assert!(
            missing
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("agent not found"))
        );

        // Combining agentId (disabled) + explicit proxyChoice keeps enabled/proxyOn/reason consistent.
        let combo =
            build_proxy_status_response(&state, Some("agent_off"), Some(ProxySlot::Generic)).await;
        assert_eq!(combo.slot, ProxySlot::Generic);
        assert!(!combo.enabled);
        assert!(!combo.proxy_on);
        assert!(
            combo
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("switched off for this agent"))
        );

        // Registry entry installed with desired_state=Disabled reports installed=true, enabled=false, running=false.
        let mut reg = crate::cli::plugin_registry::load_registry(dir.path()).unwrap();
        let manifest: crate::cli::plugin_registry::PluginManifest = serde_json::from_value(
            serde_json::json!({
                "schemaVersion": 1,
                "id": ProxySlot::Generic.plugin_id(),
                "package": "@egregore/nexus-proxy",
                "version": "0.1.0",
                "binary": "bin/nexus-proxy",
            }),
        )
        .unwrap();
        reg.plugins.insert(
            ProxySlot::Generic.plugin_id().to_string(),
            crate::cli::plugin_registry::PluginRecord {
                id: ProxySlot::Generic.plugin_id().to_string(),
                state: PluginState::Disabled,
                state_dir: dir.path().join("state").to_string_lossy().into_owned(),
                install_dir: dir.path().join("install").to_string_lossy().into_owned(),
                activated_binary: None,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
                manifest,
            },
        );
        crate::cli::plugin_registry::save_registry(dir.path(), &reg).unwrap();

        let disabled = build_proxy_status_response(&state, None, None).await;
        assert!(disabled.installed);
        assert!(!disabled.enabled);
        assert!(!disabled.running);
        assert!(!disabled.capabilities_reported);
        assert!(
            disabled
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("disabled"))
        );
    }
}
