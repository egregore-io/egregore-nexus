//! Proxy-failure automatic relaunch (T-1864).
//!
//! When a proxy-routed session's proxy rejects or fails (e.g. `409 proxy_route_unknown`,
//! `proxy_route_rejected`, dead loopback proxy port `ECONNREFUSED`), flag the session and
//! automatically re-launch it in its remembered headed/headless mode with the launch proxy
//! resolver's current decision so it never sits retrying a dead route.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use nexus_contracts::events::WsEvent;
use nexus_contracts::{AgentUpdateKind, ProxyControlRefusalCode, SessionId};

use super::client::{ControlClientError, ControlClientErrorKind};
use super::policy::{route_mode_for_harness, ProxyRouteMode};
use crate::daemon::AppState;

/// Minimum cooldown between automatic proxy-failure relaunches for one session (15s) to prevent
/// restart storms if upstream infrastructure is persistently unreachable.
pub const PROXY_RELAUNCH_COOLDOWN_MS: i64 = 15_000;

#[derive(Debug, Clone, Copy, Default)]
struct RelaunchGuard {
    in_flight: bool,
    last_started_ms: i64,
}

static RELAUNCH_GUARDS: OnceLock<Mutex<HashMap<String, RelaunchGuard>>> = OnceLock::new();

fn guards_map() -> &'static Mutex<HashMap<String, RelaunchGuard>> {
    RELAUNCH_GUARDS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Classify a `proxy_error` event as a dead/rejected proxy route that requires session relaunch
/// with the resolver's current decision (distinct from provider quota 429 or user sign-in errors).
pub fn classify_proxy_route_failure(
    status: Option<u16>,
    error_kind: Option<&str>,
    reason: Option<&str>,
) -> Option<&'static str> {
    let kind_lower = error_kind
        .map(str::trim)
        .unwrap_or("")
        .to_ascii_lowercase();
    let reason_lower = reason
        .map(str::trim)
        .unwrap_or("")
        .to_ascii_lowercase();

    match kind_lower.as_str() {
        "proxy_route_unknown" | "route_not_found" | "route_unknown" => {
            return Some("proxy_route_unknown");
        }
        "proxy_route_rejected" | "route_rejected" | "route_expired" => {
            return Some("proxy_route_rejected");
        }
        "proxy_epoch_stale" => {
            return Some("proxy_epoch_stale");
        }
        "proxy_auth_failed" | "proxy_control_auth_failed" => {
            return Some("proxy_control_auth_failed");
        }
        "proxy_route_dead" | "proxy_unreachable" | "proxy_connection_refused" => {
            return Some("proxy_route_unreachable");
        }
        "proxy_route_mismatch" | "route_mismatch" => {
            return Some("proxy_route_mismatch");
        }
        _ => {}
    }

    if reason_lower.contains("proxy_epoch_stale") {
        return Some("proxy_epoch_stale");
    }

    if reason_lower.contains("proxy_auth_failed")
        || reason_lower.contains("missing x-nexus-control-proof")
    {
        return Some("proxy_control_auth_failed");
    }

    if status == Some(409)
        && (reason_lower.contains("route")
            || reason_lower.contains("proxy")
            || kind_lower.contains("route"))
    {
        return Some("proxy_route_409");
    }

    if matches!(status, Some(401) | Some(403))
        && (reason_lower.contains("proxy_route")
            || reason_lower.contains("proxy route")
            || reason_lower.contains("proxy credential")
            || reason_lower.contains("route token")
            || reason_lower.contains("proxy rejected"))
    {
        return Some("proxy_route_auth_rejected");
    }

    if reason_lower.contains("proxy_route_unknown")
        || reason_lower.contains("proxy route unknown")
        || reason_lower.contains("proxy route rejected")
        || reason_lower.contains("unknown proxy route")
        || reason_lower.contains("dead proxy route")
        || reason_lower.contains("proxy connection refused")
        || reason_lower.contains("proxy unreachable")
        || (reason_lower.contains("econnrefused")
            && (reason_lower.contains("127.0.0.1")
                || reason_lower.contains("localhost")
                || reason_lower.contains("proxy")))
    {
        return Some("proxy_route_unreachable");
    }

    None
}

/// Atomically claim a proxy-failure relaunch slot for `session_id` if none is in flight and the
/// cooldown has elapsed.
pub fn try_claim_relaunch_slot(session_id: &str, now_ms: i64) -> bool {
    let Ok(mut map) = guards_map().lock() else {
        return false;
    };
    let entry = map.entry(session_id.to_string()).or_default();
    if entry.in_flight {
        return false;
    }
    if entry.last_started_ms > 0
        && now_ms.saturating_sub(entry.last_started_ms) < PROXY_RELAUNCH_COOLDOWN_MS
    {
        return false;
    }
    entry.in_flight = true;
    entry.last_started_ms = now_ms;
    true
}

/// Release the in-flight relaunch flag while preserving `last_started_ms` for cooldown enforcement.
pub fn finish_relaunch_slot(session_id: &str) {
    if let Ok(mut map) = guards_map().lock() {
        if let Some(entry) = map.get_mut(session_id) {
            entry.in_flight = false;
        }
    }
}

/// Clear all persisted proxy-route metadata for a session across harnesses before relaunch.
fn clear_stale_persisted_proxy_route(nexus_home: &str, harness: &str, session_id: &str) {
    use crate::daemon::proxy_control::{
        agy_route, claude_route, codex_route, hermes_route, pi_route,
    };
    match harness {
        "claude" => claude_route::clear_persisted_claude_proxy_route(nexus_home, session_id),
        "agy" => agy_route::clear_persisted_agy_proxy_route(nexus_home, session_id),
        "codex" => codex_route::clear_persisted_codex_proxy_route(nexus_home, session_id),
        "hermes" => hermes_route::clear_persisted_hermes_proxy_route(nexus_home, session_id),
        "pi" => pi_route::clear_persisted_pi_proxy_route(nexus_home, session_id),
        _ => {}
    }
}

/// Returns `true` when a Control v1 client error indicates control authentication failure,
/// stale core epoch, or changed proxy instance (requiring re-discovery/re-pin or auto-mode
/// relaunch instead of spinning forever on a dead lease renewal).
pub fn is_control_auth_or_epoch_error(err: &ControlClientError) -> bool {
    matches!(
        err.kind,
        ControlClientErrorKind::Codec(
            ProxyControlRefusalCode::ProxyAuthFailed
                | ProxyControlRefusalCode::ProxyEpochStale
                | ProxyControlRefusalCode::ProxyInstanceChanged
        ) | ControlClientErrorKind::Refusal {
            code: ProxyControlRefusalCode::ProxyAuthFailed
                | ProxyControlRefusalCode::ProxyEpochStale
                | ProxyControlRefusalCode::ProxyInstanceChanged,
            ..
        }
    )
}

/// In `Auto` proxy mode, once a route's control-auth/epoch renewal fails persistently
/// (`consecutive_failures >= 3`) and re-discovery/rebind could not heal it, schedule an automatic
/// session relaunch (which re-evaluates proxy availability and falls back direct if needed) and
/// return `true` so the dead renewal loop exits instead of wedging the agent.
pub fn recover_or_relaunch_on_control_auth_failure(
    state: &AppState,
    harness: &str,
    session_id: &str,
    consecutive_failures: u32,
    err_str: &str,
) -> bool {
    if consecutive_failures < 3 {
        return false;
    }
    if route_mode_for_harness(harness) != ProxyRouteMode::Auto {
        return false;
    }
    flag_and_schedule_proxy_relaunch(
        state,
        SessionId(session_id.to_string()),
        harness.to_string(),
        "proxy_control_auth_failed",
        err_str.to_string(),
    );
    true
}

/// Flag a proxy-routed session whose proxy rejected or failed and schedule an automatic relaunch
/// with the launch proxy resolver's current decision (preserving the session's remembered mode).
///
/// Returns `true` if a relaunch task was scheduled, `false` if deduplicated/cooling down.
pub fn flag_and_schedule_proxy_relaunch(
    state: &AppState,
    session_id: SessionId,
    harness: String,
    failure_class: &'static str,
    reason: String,
) -> bool {
    let now_ms = nexus_common::now();
    if !try_claim_relaunch_slot(&session_id.0, now_ms) {
        tracing::debug!(
            target: "nexus::proxy",
            event = "proxy.route.failure_relaunch_suppressed",
            session_id = %session_id,
            harness = %harness,
            failure_class,
            "proxy-failure relaunch already in flight or cooling down"
        );
        return false;
    }

    tracing::warn!(
        target: "nexus::proxy",
        event = "proxy.route.failure_relaunch",
        outcome = "retry",
        session_id = %session_id,
        harness = %harness,
        failure_class,
        reason = %reason,
        "proxy-routed session proxy rejected or failed; relaunching automatically with current resolver decision"
    );

    let app = state.clone();
    tokio::spawn(async move {
        let sid_str = session_id.0.clone();
        if let Some(wiring) = app.loop_wiring.as_ref() {
            wiring
                .events
                .emit(WsEvent::AgentUpdate {
                    session_id: session_id.clone(),
                    kind: AgentUpdateKind::DeliveryStatus,
                    data: serde_json::json!({
                        "kind": "proxy_route_relaunch",
                        "harness": harness,
                        "reason": format!("{failure_class}: {reason}"),
                        "ts": nexus_common::now(),
                    }),
                })
                .await;
        }

        clear_stale_persisted_proxy_route(app.nexus_home(), &harness, &sid_str);

        // Relaunch in-place in the session's exact remembered mode (`headed` vs `headless`)
        // through the unified proxy/credential resolver (`restart_runtime`). If the stale child is
        // wedged on the dead route or on a non-switchable harness, retire the stale mux and revive.
        let restart_res = app.restart_runtime(&session_id, None, false).await;
        match restart_res {
            Ok(_) => {
                tracing::info!(
                    target: "nexus::proxy",
                    event = "proxy.route.failure_relaunch_completed",
                    outcome = "ok",
                    session_id = %session_id,
                    harness = %harness,
                    failure_class,
                    "session relaunched cleanly with current proxy resolver decision"
                );
            }
            Err(err) => {
                tracing::warn!(
                    target: "nexus::proxy",
                    event = "proxy.route.failure_relaunch_fallback_revive",
                    session_id = %session_id,
                    harness = %harness,
                    error = %err,
                    "in-place restart failed during proxy-failure relaunch; retiring stale mux and reviving"
                );
                app.retire_dead_port_headed_mux(&harness, &session_id).await;
                if let Err(revive_err) = app.resume_registered_session(&session_id, None).await {
                    tracing::error!(
                        target: "nexus::proxy",
                        event = "proxy.route.failure_relaunch_failed",
                        outcome = "fail",
                        session_id = %session_id,
                        harness = %harness,
                        error = %revive_err,
                        "proxy-failure automatic relaunch failed; deliveries remain held"
                    );
                }
            }
        }
        finish_relaunch_slot(&sid_str);
    });
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_proxy_route_failures_without_touching_quota_or_normal_errors() {
        assert_eq!(
            classify_proxy_route_failure(Some(409), Some("proxy_route_unknown"), None),
            Some("proxy_route_unknown")
        );
        assert_eq!(
            classify_proxy_route_failure(Some(409), None, Some("unknown proxy route for session")),
            Some("proxy_route_409")
        );
        assert_eq!(
            classify_proxy_route_failure(
                Some(502),
                None,
                Some("connect ECONNREFUSED 127.0.0.1:41992")
            ),
            Some("proxy_route_unreachable")
        );
        assert_eq!(
            classify_proxy_route_failure(
                Some(401),
                None,
                Some("proxy rejected placeholder credential for route")
            ),
            Some("proxy_route_auth_rejected")
        );
        // Normal upstream 429 quota or 500 model error must NOT trigger proxy-route relaunch.
        assert_eq!(
            classify_proxy_route_failure(Some(429), Some("rate_limit"), Some("quota exceeded")),
            None
        );
        assert_eq!(
            classify_proxy_route_failure(Some(500), Some("upstream_error"), Some("internal error")),
            None
        );
    }

    #[test]
    fn relaunch_slot_deduplicates_and_enforces_cooldown() {
        let sid = format!("s_proxy_relaunch_test_{}", std::process::id());
        let t0 = 1_000_000;
        assert!(try_claim_relaunch_slot(&sid, t0));
        // Duplicate while in flight -> suppressed.
        assert!(!try_claim_relaunch_slot(&sid, t0 + 100));
        finish_relaunch_slot(&sid);
        // Within 15s cooldown -> suppressed.
        assert!(!try_claim_relaunch_slot(&sid, t0 + 5_000));
        // After cooldown -> allowed.
        assert!(try_claim_relaunch_slot(&sid, t0 + PROXY_RELAUNCH_COOLDOWN_MS + 1));
        finish_relaunch_slot(&sid);
    }
}
