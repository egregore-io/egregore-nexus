//! Unified model-traffic proxy routing policy (`T-1602`).
//!
//! - **Default (`Auto`):** Attempt to route every supported harness through the local
//!   `@egregore/nexus-proxy` when it is registered and healthy. If the proxy is not installed,
//!   disabled, or unavailable, log a structured warning (`proxy.route.fallback_direct`) and fall
//!   back safely to direct upstream launch so agent launches never hang or break.
//! - **Strict (`Strict`):** When `NEXUS_PROXY_STRICT=1` or a legacy per-harness flag
//!   (`NEXUS_PROXY_<HARNESS>_ENABLED=1`) is explicitly set, fail closed with `proxy_not_installed`
//!   or `proxy_unavailable` instead of falling back direct.
//! - **Disabled (`Disabled`):** When `NEXUS_PROXY_ENABLED=0` (kill switch) or
//!   `NEXUS_PROXY_<HARNESS>_ENABLED=0` is set, skip proxy routing completely.

use std::future::Future;

use nexus_contracts::ContractError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyRouteMode {
    Disabled,
    Auto,
    Strict,
}

fn is_falsy_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no"
    )
}

fn is_truthy_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "on" | "yes"
    )
}

/// Global kill switch (`NEXUS_PROXY_ENABLED=0` disables proxy supervision and routing).
/// Defaults to `true` (zero-config auto mode).
pub fn proxy_enabled_env() -> bool {
    match std::env::var("NEXUS_PROXY_ENABLED") {
        Ok(raw) if !raw.trim().is_empty() => !is_falsy_flag(&raw),
        _ => true,
    }
}

/// Global strict fail-closed flag (`NEXUS_PROXY_STRICT=1`).
pub fn proxy_strict_env() -> bool {
    std::env::var("NEXUS_PROXY_STRICT")
        .ok()
        .as_deref()
        .is_some_and(is_truthy_flag)
}

fn legacy_harness_env_name(harness: &str) -> Option<&'static str> {
    match harness {
        "claude" => Some("NEXUS_PROXY_CLAUDE_ENABLED"),
        "codex" => Some("NEXUS_PROXY_CODEX_ENABLED"),
        "agy" | "antigravity" => Some("NEXUS_PROXY_AGY_ENABLED"),
        "opencode" => Some("NEXUS_PROXY_OPENCODE_ENABLED"),
        "hermes" => Some("NEXUS_PROXY_HERMES_ENABLED"),
        "pi" => Some("NEXUS_PROXY_PI_ENABLED"),
        _ => None,
    }
}

/// Explicit legacy per-harness strict opt-in (`NEXUS_PROXY_<HARNESS>_ENABLED=1`).
pub fn harness_legacy_opt_in(harness: &str) -> bool {
    let Some(var) = legacy_harness_env_name(harness) else {
        return false;
    };
    std::env::var(var).ok().as_deref() == Some("1")
}

/// Explicit per-harness opt-out (`NEXUS_PROXY_<HARNESS>_ENABLED=0`).
pub fn harness_explicit_disable(harness: &str) -> bool {
    let Some(var) = legacy_harness_env_name(harness) else {
        return false;
    };
    std::env::var(var)
        .ok()
        .as_deref()
        .filter(|v| !v.trim().is_empty())
        .is_some_and(is_falsy_flag)
}

/// Effective routing mode for `harness`.
pub fn route_mode_for_harness(harness: &str) -> ProxyRouteMode {
    route_mode_for_agent(harness, true)
}

/// Effective routing mode for `harness` given the durable per-agent proxy switch (`proxy_enabled`).
///
/// When `agent_proxy_enabled` is `false`, returns [`ProxyRouteMode::Disabled`] regardless of
/// global/per-harness `Auto` or `Strict` flags so the agent talks straight to its provider.
pub fn route_mode_for_agent(harness: &str, agent_proxy_enabled: bool) -> ProxyRouteMode {
    if !agent_proxy_enabled || !proxy_enabled_env() || harness_explicit_disable(harness) {
        return ProxyRouteMode::Disabled;
    }
    if proxy_strict_env() || harness_legacy_opt_in(harness) {
        return ProxyRouteMode::Strict;
    }
    if legacy_harness_env_name(harness).is_some() {
        ProxyRouteMode::Auto
    } else {
        ProxyRouteMode::Disabled
    }
}

/// True when Nexus should attempt to attach a proxy route for `harness` (`Auto` or `Strict`).
pub fn should_attempt_proxy_route(harness: &str) -> bool {
    should_attempt_proxy_route_for_agent(harness, true)
}

/// Per-agent variant of [`should_attempt_proxy_route`].
pub fn should_attempt_proxy_route_for_agent(harness: &str, agent_proxy_enabled: bool) -> bool {
    !matches!(
        route_mode_for_agent(harness, agent_proxy_enabled),
        ProxyRouteMode::Disabled
    )
}

/// True when a missing or unhealthy proxy must fail the launch closed (`Strict`).
pub fn is_strict_proxy_route(harness: &str) -> bool {
    is_strict_proxy_route_for_agent(harness, true)
}

/// Per-agent variant of [`is_strict_proxy_route`].
pub fn is_strict_proxy_route_for_agent(harness: &str, agent_proxy_enabled: bool) -> bool {
    matches!(
        route_mode_for_agent(harness, agent_proxy_enabled),
        ProxyRouteMode::Strict
    )
}

/// Log a structured warning when auto mode falls back to direct upstream launch.
pub fn emit_fallback_direct_warning(
    harness: &str,
    agent_id: &str,
    session_id: &str,
    reason: &str,
) {
    tracing::warn!(
        target: "nexus::proxy",
        event = "proxy.route.fallback_direct",
        outcome = "fallback",
        harness = harness,
        agent_id = agent_id,
        session_id = session_id,
        reason = reason,
        "model-traffic proxy unavailable; falling back to direct upstream launch"
    );
}

/// Prepare a proxy route according to `route_mode_for_harness(harness)`:
/// - `Disabled` -> `Ok(None)` without calling `prepare`.
/// - `Strict` -> propagates any error from `prepare` (fail closed).
/// - `Auto` -> on error, emits `proxy.route.fallback_direct` and returns `Ok(None)`.
pub async fn try_prepare_route<T, F, Fut>(
    harness: &str,
    agent_id: &str,
    session_id: &str,
    prepare: F,
) -> Result<Option<T>, ContractError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, ContractError>>,
{
    try_prepare_route_for_agent(harness, agent_id, session_id, true, prepare).await
}

/// Per-agent variant of [`try_prepare_route`].
pub async fn try_prepare_route_for_agent<T, F, Fut>(
    harness: &str,
    agent_id: &str,
    session_id: &str,
    agent_proxy_enabled: bool,
    prepare: F,
) -> Result<Option<T>, ContractError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, ContractError>>,
{
    match route_mode_for_agent(harness, agent_proxy_enabled) {
        ProxyRouteMode::Disabled => Ok(None),
        ProxyRouteMode::Strict => prepare().await.map(Some),
        ProxyRouteMode::Auto => match prepare().await {
            Ok(route) => Ok(Some(route)),
            Err(error) => {
                emit_fallback_direct_warning(harness, agent_id, session_id, &error.message);
                Ok(None)
            }
        },
    }
}
