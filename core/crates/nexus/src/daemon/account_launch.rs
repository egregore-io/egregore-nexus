//! Neutral per-agent launch account resolution & pre-launch verification (T-1310 §6 & §7 Seam 2).
//!
//! Implements the two-branch launch rule:
//! 1. Stock Nexus (no enabled `accounts.provider` plugin AND no `account_bindings` row for
//!    `(agent_id, harness)`): launches normally with host env.
//! 2. Active enforcement (an `accounts.provider` plugin is enabled OR an `account_bindings` row
//!    exists): fails closed on missing/unhealthy status, validates & applies allowlisted env
//!    overrides (preserving `GIT_CONFIG_GLOBAL` and `SSH_AUTH_SOCK` on isolated `HOME`), scrubs
//!    ambient API keys, and verifies the attached account's expected handle via bounded vendor CLI.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use nexus_common::NexusError;
use nexus_store::repos::{
    canonical_harness_name, validate_account_env_rules, validate_proxy_url, AccountBindingStatus,
    AccountBindings, AccountProfileMode, Agents, Sessions,
};
use nexus_store::Store;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use super::plugin_manager::PluginManager;
use crate::cli::external_subcommand::resolve_manifest_plugin_command;
use crate::cli::plugin_registry::{
    enabled_accounts_provider, find_enabled_plugin_id_by_capability, get_plugin,
    has_enabled_accounts_provider, PluginState, IDENTITIES_CARRIER_CAPABILITY,
    PLUGIN_REGISTRY_FILENAME,
};

/// Ambient subscription-incompatible API key env vars scrubbed on subscription account launches.
pub const AMBIENT_API_KEY_SCRUBS: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
];

/// An agent whose harness requires a linked account (because an `accounts.provider` plugin is
/// enabled) but has no row in `account_bindings` yet (`T-1520`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnlinkedAgent {
    pub agent_id: String,
    pub name: String,
    pub harness: String,
}

/// Active account option discovered through the neutral `providerProtocol.accountsV1` seam.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAccountOption {
    pub id: String,
    pub harness: String,
    pub label: String,
    pub status: String,
    #[serde(default)]
    pub is_default: bool,
}

/// Launch-time account projection resolved from `session.credentials` plugins or `account_bindings`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedLaunchAccount {
    pub account_ref: Option<String>,
    pub expected_handle: Option<String>,
    pub env_overrides: Vec<(String, String)>,
    pub env_unset: Vec<String>,
    pub credential_scope_id: Option<String>,
    pub ephemeral_paths: Vec<String>,
}

/// Resolve the launch-time account / credentials for `(agent_id, session_id, harness)`.
///
/// Production wiring (`T-1866` / `T-1858`):
/// Per-launch proxy readiness context supplied by the supervisor (`PtySupervisor` for headed
/// PTY launches, `DaemonAcpHost` for headless ACP launches) from the session's actual prepared
/// proxy route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyLaunchContext {
    /// A live per-session proxy route was prepared (`base_url` carries the exact route URL, e.g.
    /// `http://127.0.0.1:<port>/a/<route_token>/<harness>`).
    Active { base_url: String },
    /// No per-session proxy route is attached (proxy disabled, unavailable, bypassed, or
    /// legacy-provider-pinned). Always resolves to real direct credentials.
    Inactive,
}

/// Output of the single canonical launch proxy decision resolver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchProxyDecision {
    pub proxy_routing_enabled: bool,
    pub proxy_base_url: Option<String>,
    pub policy_allows_proxy: bool,
    pub plugin_has_proxy_cap: bool,
    pub supervisor_ready: bool,
    pub session_route_active: bool,
}

/// Single canonical resolver for an agent launch's credential mode (placeholder vs real) and
/// effective per-session proxy base URL across ALL launch paths (headed PTY, headless ACP,
/// revive, resume, and direct calls).
///
/// Placeholders are emitted ONLY when ALL FOUR hold simultaneously:
/// 1. Global, per-harness, and per-agent policy allows routing (`agent_proxy_enabled`,
///    `NEXUS_PROXY_ENABLED!=0`, `NEXUS_PROXY_<HARNESS>_ENABLED!=0`),
/// 2. An enabled plugin provides neutral capability `"proxy.routing"`,
/// 3. The daemon's live proxy supervisor is currently ready (`rt.is_proxy_routing_ready()`), AND
/// 4. This specific session has an active prepared proxy route (`ProxyLaunchContext::Active`).
///
/// No other place in core reads the global proxy ready flag or base URL for launch routing.
pub fn resolve_launch_proxy_decision(
    harness: &str,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
    proxy_context: &ProxyLaunchContext,
) -> LaunchProxyDecision {
    resolve_launch_proxy_decision_for_agent(harness, true, rt, proxy_context)
}

/// Per-agent variant of [`resolve_launch_proxy_decision`].
pub fn resolve_launch_proxy_decision_for_agent(
    harness: &str,
    agent_proxy_enabled: bool,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
    proxy_context: &ProxyLaunchContext,
) -> LaunchProxyDecision {
    resolve_launch_proxy_decision_for_agent_slot(
        harness,
        agent_proxy_enabled,
        None,
        rt,
        proxy_context,
    )
}

/// Per-agent, per-proxy-slot variant of [`resolve_launch_proxy_decision`].
pub fn resolve_launch_proxy_decision_for_agent_slot(
    harness: &str,
    agent_proxy_enabled: bool,
    slot: Option<crate::daemon::proxy_control::lifecycle::ProxySlot>,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
    proxy_context: &ProxyLaunchContext,
) -> LaunchProxyDecision {
    let policy_allows_proxy =
        crate::daemon::proxy_control::policy::should_attempt_proxy_route_for_agent(
            harness,
            agent_proxy_enabled,
        );
    let plugin_has_proxy_cap = rt.has_enabled_capability("proxy.routing");
    let supervisor_ready = match slot {
        Some(slot) => rt.is_proxy_routing_ready_for(slot),
        None => rt.is_proxy_routing_ready(),
    };
    let (session_route_active, session_base_url) = match proxy_context {
        ProxyLaunchContext::Active { base_url } if !base_url.trim().is_empty() => {
            (true, Some(base_url.clone()))
        }
        _ => (false, None),
    };
    let proxy_routing_enabled =
        policy_allows_proxy && plugin_has_proxy_cap && supervisor_ready && session_route_active;
    LaunchProxyDecision {
        proxy_routing_enabled,
        proxy_base_url: if proxy_routing_enabled {
            session_base_url
        } else {
            None
        },
        policy_allows_proxy,
        plugin_has_proxy_cap,
        supervisor_ready,
        session_route_active,
    }
}

/// Read the durable per-agent proxy switch from `agents.metadata_json` (defaults to `true`).
pub async fn agent_proxy_enabled_in_store(store: &Store, agent_id: &str) -> bool {
    Agents::new(store)
        .find_by_id(agent_id)
        .await
        .ok()
        .flatten()
        .map(|row| nexus_store::repos::resolve_agent_proxy_enabled(row.metadata_json.as_deref()))
        .unwrap_or(true)
}

/// Read the durable per-agent proxy package choice from `agents.metadata_json` (defaults to
/// [`ProxySlot::Generic`]).
pub async fn agent_proxy_choice_in_store(
    store: &Store,
    agent_id: &str,
) -> crate::daemon::proxy_control::lifecycle::ProxySlot {
    Agents::new(store)
        .find_by_id(agent_id)
        .await
        .ok()
        .flatten()
        .and_then(|row| {
            crate::daemon::proxy_control::lifecycle::ProxySlot::parse(
                nexus_store::repos::resolve_agent_proxy_choice(row.metadata_json.as_deref()),
            )
        })
        .unwrap_or(crate::daemon::proxy_control::lifecycle::ProxySlot::Generic)
}

/// Single source of truth for whether `agent_id`'s selected proxy slot is enabled:
/// checks ONLY the agent's own slot (`Generic` by default or explicit `Legacy`), never the other slot
/// or "either slot", combined with the durable per-agent `proxyEnabled` metadata flag.
pub async fn resolve_agent_proxy_slot_enabled(
    store: &Store,
    agent_id: &str,
    legacy_lifecycle: &crate::daemon::proxy_control::lifecycle::ProxyLifecycle,
    generic_lifecycle: &crate::daemon::proxy_control::lifecycle::ProxyLifecycle,
) -> (crate::daemon::proxy_control::lifecycle::ProxySlot, bool) {
    let slot = agent_proxy_choice_in_store(store, agent_id).await;
    let slot_lifecycle = match slot {
        crate::daemon::proxy_control::lifecycle::ProxySlot::Legacy => legacy_lifecycle,
        crate::daemon::proxy_control::lifecycle::ProxySlot::Generic => generic_lifecycle,
    };
    if !slot_lifecycle.is_global_enabled() {
        return (slot, false);
    }
    let enabled = agent_proxy_enabled_in_store(store, agent_id).await;
    (slot, enabled)
}

fn core_binding_has_direct_isolation(row: &nexus_store::repos::AccountBindingRow) -> bool {
    let env_map = &row.env_overrides;
    let has_existing_dir = |keys: &[&str]| {
        keys.iter().any(|k| {
            env_map
                .get(*k)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .is_some_and(|p| Path::new(p).is_dir())
        })
    };
    let has_non_empty = |keys: &[&str]| {
        keys.iter().any(|k| {
            env_map
                .get(*k)
                .map(|v| v.trim())
                .is_some_and(|v| !v.is_empty())
        })
    };
    match row.harness.as_str() {
        "claude" => {
            has_non_empty(&["ANTHROPIC_API_KEY"]) || has_existing_dir(&["CLAUDE_CONFIG_DIR"])
        }
        "codex" => has_non_empty(&["OPENAI_API_KEY"]) || has_existing_dir(&["CODEX_HOME"]),
        "antigravity" => has_existing_dir(&["HOME"]),
        "opencode" => has_existing_dir(&["XDG_DATA_HOME", "XDG_CONFIG_HOME"]),
        "hermes" => has_existing_dir(&["HERMES_HOME"]),
        _ => false,
    }
}

/// Validate that disabling the local model proxy for `agent_id` (optionally scoped to
/// `harness_filter`) will never silently fall back an attached account to the host user's own
/// sign-in.
///
/// Checked both when toggling `proxyEnabled = false` and immediately before launching/resuming
/// with proxy disabled. Fails closed on storage errors or unverifiable managed bindings.
pub async fn validate_agent_proxy_disable_allowed(
    store: &Store,
    agent_id: &str,
    harness_filter: Option<&str>,
) -> Result<(), NexusError> {
    let canonical_filter = match harness_filter {
        Some(raw) => Some(canonical_harness_name(raw).unwrap_or(raw).to_string()),
        None => None,
    };

    // 1. Check core `account_bindings` rows (if any).
    let core_bindings = AccountBindings::new(store)
        .get(agent_id, canonical_filter.as_deref())
        .await?;
    for row in core_bindings {
        if matches!(
            row.status,
            AccountBindingStatus::Archived | AccountBindingStatus::Disabled
        ) {
            continue;
        }
        if row.profile_mode == AccountProfileMode::Isolated
            && !core_binding_has_direct_isolation(&row)
        {
            return Err(NexusError::Invalid(format!(
                "cannot disable proxy for agent '{agent_id}': attached isolated {} account '{}' \
                 has no valid isolated sign-in folder or API key; refusing to risk falling back \
                 to the machine's own sign-in",
                row.harness, row.account_id
            )));
        }
    }

    // 2. Check plugin `accounts_bindings` joined with `accounts_items` and `accounts_credentials`
    //    in the persistent identity DB (fails closed on unexpected DB errors).
    let sql = "SELECT b.harness, b.account_id, COALESCE(i.harness, ''), \
                      COALESCE(i.is_default, 0), COALESCE(i.profile_summary_json, '{}'), \
                      COALESCE(c.format_tag, '') \
               FROM accounts_bindings b \
               LEFT JOIN accounts_items i ON i.account_id = b.account_id \
               LEFT JOIN accounts_credentials c ON c.account_id = b.account_id \
               WHERE b.agent_id = ?1";
    let mut rows = match store.identity_conn().query(sql, [agent_id]).await {
        Ok(rows) => rows,
        Err(err) => {
            let msg = err.to_string().to_ascii_lowercase();
            if msg.contains("no such table") {
                return Ok(());
            }
            return Err(NexusError::Invalid(format!(
                "cannot verify attached accounts before disabling proxy for agent '{agent_id}': {err}"
            )));
        }
    };

    while let Some(row) = rows.next().await.map_err(|e| {
        NexusError::Invalid(format!(
            "cannot read attached accounts before disabling proxy for agent '{agent_id}': {e}"
        ))
    })? {
        let binding_harness: String = row.get(0).unwrap_or_default();
        let account_id: String = row.get(1).unwrap_or_default();
        let item_harness: String = row.get(2).unwrap_or_default();
        let is_default: i64 = row.get(3).unwrap_or(0);
        let summary_raw: String = row.get(4).unwrap_or_else(|_| "{}".to_string());
        let cred_format_tag: String = row.get(5).unwrap_or_default();

        let effective_harness_raw = if !binding_harness.trim().is_empty() {
            binding_harness.as_str()
        } else {
            item_harness.as_str()
        };
        let effective_harness =
            canonical_harness_name(effective_harness_raw).unwrap_or(effective_harness_raw);
        if let Some(filter) = canonical_filter.as_deref() {
            if !effective_harness.is_empty() && effective_harness != filter {
                continue;
            }
        }

        let summary: serde_json::Value =
            serde_json::from_str(&summary_raw).unwrap_or_else(|_| serde_json::json!({}));
        let profile_mode = summary
            .get("profileMode")
            .or_else(|| summary.get("profile_mode"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let profile_home = summary
            .get("profileHome")
            .or_else(|| summary.get("profile_home"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty());
        let summary_format_tag = summary
            .get("formatTag")
            .or_else(|| summary.get("format_tag"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let format_tag = if !cred_format_tag.trim().is_empty() {
            cred_format_tag.trim()
        } else {
            summary_format_tag.trim()
        };

        // Antigravity vault-backed accounts rely exclusively on proxy-side OAuth2 refresh,
        // Authorization header injection, and Cloud Code project routing.
        if format_tag == "antigravity_oauth_vault" {
            return Err(NexusError::Invalid(format!(
                "cannot disable proxy for agent '{agent_id}': attached Antigravity vault account \
                 '{account_id}' requires the local proxy for Google OAuth token refresh and \
                 project routing"
            )));
        }

        // Isolated profile with an existing sign-in directory can run directly without proxy.
        if profile_mode.eq_ignore_ascii_case("isolated") {
            let Some(dir) = profile_home else {
                return Err(NexusError::Invalid(format!(
                    "cannot disable proxy for agent '{agent_id}': attached isolated {effective_harness} \
                     account '{account_id}' is missing its isolated sign-in folder; refusing to risk \
                     falling back to the machine's own sign-in"
                )));
            };
            if !Path::new(dir).is_dir() {
                return Err(NexusError::Invalid(format!(
                    "cannot disable proxy for agent '{agent_id}': attached isolated {effective_harness} \
                     account '{account_id}' sign-in folder does not exist; refusing to risk falling \
                     back to the machine's own sign-in"
                )));
            }
            continue;
        }

        // Direct API keys inject explicit credentials without using host sign-in.
        if format_tag == "api_key" || format_tag.starts_with("api_key_") {
            continue;
        }

        // Explicitly bound host-default account already uses the host's default login.
        if profile_mode.eq_ignore_ascii_case("host_default") && is_default != 0 {
            continue;
        }

        return Err(NexusError::Invalid(format!(
            "cannot disable proxy for agent '{agent_id}': attached {effective_harness} account \
             '{account_id}' requires the local proxy because it does not have an isolated sign-in \
             folder or API key; refusing to risk falling back to the machine's own sign-in"
        )));
    }

    Ok(())
}

/// Direct (no-session-route) launch account resolution convenience wrapper. Always passes
/// [`ProxyLaunchContext::Inactive`], so real credentials are supplied unless a caller explicitly
/// passes a session's prepared route via [`resolve_launch_account_with_proxy_context`].
pub async fn resolve_launch_account_with_runtime(
    store: &Store,
    nexus_home: &Path,
    agent_id: &str,
    session_id: Option<&str>,
    harness: &str,
    plugin_runtime: Option<&crate::daemon::plugin_runtime::PluginRuntime>,
) -> Result<ResolvedLaunchAccount, NexusError> {
    resolve_launch_account_with_proxy_context(
        store,
        nexus_home,
        agent_id,
        session_id,
        harness,
        plugin_runtime,
        ProxyLaunchContext::Inactive,
    )
    .await
}

/// Single canonical launch credential resolver used by EVERY launch path (headed PTY, headless
/// ACP, revive, resume, and direct calls).
///
/// 1. When an enabled plugin provides `session.credentials`, evaluates
///    [`resolve_launch_proxy_decision`] from the session's prepared route + live proxy supervisor
///    state, dispatches the ordered chain via `PluginRuntime` with exact `proxyBaseUrl` when
///    proxied (or `proxyRoutingEnabled: false` for real credentials otherwise), and applies
///    `envSet` / `envUnset` without ever overriding `HOME`.
/// 2. When NO plugin provides `session.credentials` (zero-plugin stock Nexus), falls through to
///    the existing legacy `resolve_launch_account_binding` with identical behavior.
fn accounts_provider_binding_tables(
    nexus_home: &Path,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
) -> Vec<String> {
    let mut tables = Vec::new();
    let mut seen = BTreeSet::new();
    let mut plugin_ids: Vec<String> = rt
        .failed_boot_plugins()
        .into_iter()
        .map(|f| f.plugin_id)
        .collect();
    if let Some(pid) = find_enabled_plugin_id_by_capability(nexus_home, "accounts.provider") {
        plugin_ids.push(pid);
    }
    for pid in plugin_ids {
        let Ok(Some(rec)) = get_plugin(nexus_home, &pid) else {
            continue;
        };
        if !rec
            .manifest
            .capabilities
            .iter()
            .any(|cap| cap == "accounts.provider")
        {
            continue;
        }
        if let Some(storage) = rec.manifest.storage.as_ref() {
            let prefix = storage.prefix.trim();
            if !prefix.is_empty()
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                let tbl = format!("{prefix}bindings");
                if seen.insert(tbl.clone()) {
                    tables.push(tbl);
                }
            }
        }
    }
    tables
}

/// Check whether `(agent_id, canonical_harness)` has an attached account binding in either the
/// core `account_bindings` table or any registered `accounts.provider` plugin's bindings table.
/// Fails closed (`true`) on unexpected storage errors so an attached account is never silently bypassed.
async fn agent_has_attached_account_binding(
    store: &Store,
    nexus_home: &Path,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
    agent_id: &str,
    canonical_harness: &str,
) -> bool {
    match AccountBindings::new(store)
        .get_one(agent_id, canonical_harness)
        .await
    {
        Ok(Some(_)) => return true,
        Ok(None) => {}
        Err(_) => return true,
    }
    for table in accounts_provider_binding_tables(nexus_home, rt) {
        let sql = format!(
            "SELECT 1 FROM {table} WHERE agent_id = ?1 AND (harness = ?2 OR harness = '') LIMIT 1"
        );
        match store.conn.query(&sql, [agent_id, canonical_harness]).await {
            Ok(mut rows) => match rows.next().await {
                Ok(Some(_)) => return true,
                Ok(None) => {}
                Err(_) => return true,
            },
            Err(err) => {
                let msg = err.to_string().to_ascii_lowercase();
                if !msg.contains("no such table") {
                    return true;
                }
            }
        }
    }
    false
}

/// True only when boot migrations have settled and every failed boot plugin fencing
/// `session.credentials` declares the `accounts.provider` capability (never bypassing arbitrary
/// custom fail-closed credential plugins).
fn failed_session_credentials_plugins_are_accounts_only(
    nexus_home: &Path,
    rt: &crate::daemon::plugin_runtime::PluginRuntime,
) -> bool {
    if !rt.is_boot_migrations_settled() {
        return false;
    }
    let failed: Vec<_> = rt
        .failed_boot_plugins()
        .into_iter()
        .filter(|f| {
            f.fail_closed_points
                .contains(&crate::cli::plugin_registry::ExtensionPointKind::SessionCredentials)
        })
        .collect();
    if failed.is_empty() {
        return false;
    }
    failed.iter().all(|f| {
        get_plugin(nexus_home, &f.plugin_id)
            .ok()
            .flatten()
            .is_some_and(|rec| {
                rec.manifest
                    .capabilities
                    .iter()
                    .any(|cap| cap == "accounts.provider")
            })
    })
}

async fn resolve_passthrough_launch_account(
    store: &Store,
    agent_id: &str,
) -> ResolvedLaunchAccount {
    let mut resolved = ResolvedLaunchAccount::default();
    if let Ok(Some(agent_proxy)) = AccountBindings::new(store)
        .get_agent_proxy_override(agent_id)
        .await
    {
        apply_proxy_env_overrides(&mut resolved.env_overrides, Some(&agent_proxy));
    }
    resolved
}

pub async fn resolve_launch_account_with_proxy_context(
    store: &Store,
    nexus_home: &Path,
    agent_id: &str,
    session_id: Option<&str>,
    harness: &str,
    plugin_runtime: Option<&crate::daemon::plugin_runtime::PluginRuntime>,
    proxy_context: ProxyLaunchContext,
) -> Result<ResolvedLaunchAccount, NexusError> {
    let eff_harness = canonical_harness_name(harness).unwrap_or(harness);
    let agent_proxy_enabled = agent_proxy_enabled_in_store(store, agent_id).await;
    if !agent_proxy_enabled {
        validate_agent_proxy_disable_allowed(store, agent_id, Some(eff_harness)).await?;
    }
    if let Some(rt) = plugin_runtime {
        // Wait for post-IPC plugin storage migrations and verify fail-closed boot fences.
        // If an `accounts.provider` plugin failed boot activation and this launch has NO attached
        // account binding, pass through to the harness's own native sign-in and emit one clear
        // actionable notice. Any launch with an attached account (or any non-provider fail-closed
        // plugin failure) still fails closed without falling back to host login.
        if let Err(fence_err) = rt
            .wait_and_check_point_ready(
                crate::cli::plugin_registry::ExtensionPointKind::SessionCredentials,
                std::time::Duration::from_secs(30),
            )
            .await
        {
            if failed_session_credentials_plugins_are_accounts_only(nexus_home, rt) {
                let has_attached = canonical_harness_name(harness).is_ok()
                    && agent_has_attached_account_binding(
                        store,
                        nexus_home,
                        rt,
                        agent_id,
                        eff_harness,
                    )
                    .await;
                if !has_attached {
                    let notice_key = format!("session.credentials:degraded:{}", fence_err.message);
                    if rt.record_degraded_passthrough_notice_once(&notice_key) {
                        tracing::warn!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "agent.launch.accounts_plugin_degraded_passthrough",
                            agent_id = agent_id,
                            harness = eff_harness,
                            reason = %fence_err.message,
                            "accounts provider plugin failed boot activation; passing unattached launch through to native harness sign-in (unlock your OS keyring or run 'nexus plugins list' for details)"
                        );
                    }
                    return Ok(resolve_passthrough_launch_account(store, agent_id).await);
                }
            }
            return Err(NexusError::Invalid(fence_err.message));
        }
        if rt.has_enabled_point(crate::cli::plugin_registry::ExtensionPointKind::SessionCredentials)
        {
            let proxy_slot = agent_proxy_choice_in_store(store, agent_id).await;
            let decision = resolve_launch_proxy_decision_for_agent_slot(
                eff_harness,
                agent_proxy_enabled,
                Some(proxy_slot),
                rt,
                &proxy_context,
            );

            if decision.plugin_has_proxy_cap && !decision.proxy_routing_enabled {
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.launch.credentials_direct_proxy_inactive",
                    agent_id = agent_id,
                    harness = eff_harness,
                    proxy_slot = proxy_slot.as_str(),
                    policy_allows_proxy = decision.policy_allows_proxy,
                    supervisor_ready = decision.supervisor_ready,
                    session_route_active = decision.session_route_active,
                    "supplying direct credentials because proxy routing is disabled, unready, or has no active session route"
                );
            }

            let mut payload = serde_json::json!({
                "agentId": agent_id,
                "sessionId": session_id.unwrap_or(agent_id),
                "harness": eff_harness,
                "proxyRoutingEnabled": decision.proxy_routing_enabled,
            });
            if let Some(url) = decision.proxy_base_url {
                payload["proxyBaseUrl"] = serde_json::json!(url);
            }

            let creds = match rt.dispatch_session_credentials(payload.clone()).await {
                Ok(c) => c,
                Err(first_err)
                    if first_err.message.contains("closed stdout unexpectedly")
                        || first_err.message.contains("broken pipe")
                        || first_err.message.contains("worker exited") =>
                {
                    // Right after host reboot, the provider plugin worker (e.g. waiting
                    // for Secret Service keyring) can exit transiently on the very first call.
                    // Retry once after a short backoff before failing the relaunch.
                    tracing::warn!(
                        target: nexus_common::STRUCTURED_EVENT_TARGET,
                        event = "agent.launch.credentials_worker_retry",
                        agent_id = agent_id,
                        harness = eff_harness,
                        error = %first_err.message,
                        "retrying session.credentials once after transient plugin worker exit"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    rt.dispatch_session_credentials(payload)
                        .await
                        .map_err(|err| NexusError::Invalid(err.message))?
                }
                Err(err) if err.message.contains("no account bound or adopted") => {
                    let has_attached = canonical_harness_name(harness).is_ok()
                        && agent_has_attached_account_binding(
                            store,
                            nexus_home,
                            rt,
                            agent_id,
                            eff_harness,
                        )
                        .await;
                    if !has_attached {
                        if rt.record_degraded_passthrough_notice_once(
                            "session.credentials:passthrough_unattached",
                        ) {
                            tracing::info!(
                                target: nexus_common::STRUCTURED_EVENT_TARGET,
                                event = "agent.launch.accounts_passthrough_unattached",
                                agent_id = agent_id,
                                harness = eff_harness,
                                "no accounts configured for harness; passing launch through to native harness sign-in"
                            );
                        }
                        return Ok(resolve_passthrough_launch_account(store, agent_id).await);
                    }
                    return Err(NexusError::Invalid(err.message));
                }
                Err(err)
                    if err.message.contains("while the proxy is off")
                        && decision.policy_allows_proxy
                        && decision.plugin_has_proxy_cap
                        && !decision.supervisor_ready
                        && proxy_slot == crate::daemon::proxy_control::lifecycle::ProxySlot::Generic =>
                {
                    return Err(NexusError::Invalid(format!(
                        "{} (default Rust proxy slot 'generic' is unavailable or did not finish starting; never falling back silently to legacy — inspect daemon.log for proxy.supervisor.package_absent or restart with NEXUS_PROXY_IMPL=js / set agent proxyChoice to legacy)",
                        err.message
                    )));
                }
                Err(err) => return Err(NexusError::Invalid(err.message)),
            };

            if creds.passthrough
                && creds.opaque_handle.is_none()
                && creds.credential_scope_id.is_none()
                && creds.env_overrides.is_empty()
                && creds.env_set.is_empty()
            {
                let has_attached = canonical_harness_name(harness).is_ok()
                    && agent_has_attached_account_binding(
                        store,
                        nexus_home,
                        rt,
                        agent_id,
                        eff_harness,
                    )
                    .await;
                if !has_attached {
                    if rt.record_degraded_passthrough_notice_once(
                        "session.credentials:passthrough_unattached",
                    ) {
                        tracing::info!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "agent.launch.accounts_passthrough_unattached",
                            agent_id = agent_id,
                            harness = eff_harness,
                            "no accounts configured for harness; passing launch through to native harness sign-in"
                        );
                    }
                    return Ok(resolve_passthrough_launch_account(store, agent_id).await);
                }
                return Err(NexusError::Invalid(format!(
                    "bound {eff_harness} account for agent '{agent_id}' returned no credentials; refusing fallback to host login"
                )));
            }

            let binding_row = AccountBindings::new(store)
                .get_one(agent_id, eff_harness)
                .await
                .ok()
                .flatten();

            let account_ref = creds
                .opaque_handle
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    creds
                        .credential_scope_id
                        .clone()
                        .filter(|s| !s.trim().is_empty())
                });

            let binding_matches = binding_row.as_ref().is_some_and(|row| {
                account_ref
                    .as_deref()
                    .is_none_or(|ref_id| ref_id == row.account_id)
            });

            let expected_handle = creds
                .expected_handle
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    if binding_matches {
                        binding_row
                            .as_ref()
                            .and_then(|row| row.expected_handle.clone())
                            .filter(|s| !s.trim().is_empty())
                    } else {
                        None
                    }
                });

            let mut resolved = ResolvedLaunchAccount {
                account_ref,
                expected_handle,
                env_overrides: Vec::new(),
                env_unset: creds.env_unset,
                credential_scope_id: creds.credential_scope_id,
                ephemeral_paths: creds.ephemeral_paths,
            };
            let mut merged_env = creds.env_overrides;
            merged_env.extend(creds.env_set);
            let mut has_home_override = false;
            for (k, v) in merged_env {
                if k.eq_ignore_ascii_case("HOME") {
                    // T-1926: Isolated `antigravity` accounts MUST pass `HOME=<profile_home>`
                    // because `agy` ignores XDG_CONFIG_HOME and manages its own Google OAuth.
                    // Validate that any supplied HOME points to an existing directory; fail loudly otherwise.
                    let home_path = Path::new(v.trim());
                    if v.trim().is_empty() || !home_path.is_dir() {
                        return Err(NexusError::Invalid(format!(
                            "bound {eff_harness} account for agent '{agent_id}' supplied invalid HOME '{}'; refusing fallback to host login",
                            v
                        )));
                    }
                    has_home_override = true;
                }
                resolved.env_overrides.push((k, v));
            }
            if has_home_override {
                preserve_host_git_and_ssh_env(&mut resolved.env_overrides);
            }

            // T-1926 + T-1915 v2 alignment: Never silently fall back to host login when an
            // isolated account is bound. Under T-1915 v2, proxied Claude and Codex swap
            // credentials virtually in the proxy via placeholder tokens and do not require a
            // per-account profile folder; isolated direct launches (and isolated Antigravity
            // until agy joins proxy-swap) MUST supply their required existing profile dir.
            let is_isolated = creds
                .profile_mode
                .as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case("isolated"))
                || (binding_matches
                    && binding_row
                        .as_ref()
                        .is_some_and(|row| row.profile_mode == AccountProfileMode::Isolated));
            let proxy_swapped = decision.proxy_routing_enabled
                && matches!(eff_harness, "claude" | "codex" | "antigravity");
            if proxy_swapped && (eff_harness != "antigravity" || !has_home_override) {
                // Under active proxy credential-swap (Claude/Codex placeholder tokens or shared-
                // install `agy` vault swap), the harness CLI sees placeholder/swapped credentials
                // rather than the host login email (for example `claude auth status` omits `email`
                // whenever `CLAUDE_CODE_OAUTH_TOKEN` is set). Do not fail prelaunch status probes
                // against the swapped env; live `runtime.accountLoginHandle` is driven by the
                // credential the proxy actually sends.
                resolved.expected_handle = None;
            }
            if is_isolated && !proxy_swapped {
                let required_vars: &[&str] = match eff_harness {
                    "antigravity" => &["HOME"],
                    "codex" => &["CODEX_HOME"],
                    "claude" => &["CLAUDE_CONFIG_DIR"],
                    "opencode" => &["XDG_DATA_HOME", "XDG_CONFIG_HOME"],
                    "hermes" => &["HERMES_HOME"],
                    _ => &[],
                };
                if !required_vars.is_empty() {
                    let matched = required_vars.iter().find_map(|var_name| {
                        resolved
                            .env_overrides
                            .iter()
                            .find(|(k, _)| k == var_name)
                            .map(|(_, v)| (*var_name, v.as_str()))
                    });
                    match matched {
                        Some((_, dir)) if !dir.trim().is_empty() && Path::new(dir).is_dir() => {}
                        Some((var_name, dir)) => {
                            return Err(NexusError::Invalid(format!(
                                "isolated {eff_harness} account '{}' for agent '{agent_id}' requires existing {var_name} directory, got '{dir}'; refusing fallback to host login",
                                resolved.account_ref.as_deref().unwrap_or("unknown")
                            )));
                        }
                        None => {
                            let label = required_vars.join(" or ");
                            return Err(NexusError::Invalid(format!(
                                "isolated {eff_harness} account '{}' for agent '{agent_id}' is missing required {label} env override; refusing fallback to host login",
                                resolved.account_ref.as_deref().unwrap_or("unknown")
                            )));
                        }
                    }
                }
            }
            // Defense-in-depth when proxy routing is inactive for this agent's selected slot
            // (e.g. proxy away/degraded/off or switched to an absent slot): let `nexus-accounts`
            // hold the gate and isolated profile-env validation report specific missing env vars
            // first, then fail closed here if an older accounts plugin returned non-isolated or
            // vault credentials without refusing.
            if !decision.proxy_routing_enabled {
                validate_agent_proxy_disable_allowed(store, agent_id, Some(eff_harness)).await?;
            }
            // T-1864: Never launch a relaunched agent with an empty `account_ref` AND zero
            // credential overrides when an active registered account exists (e.g. after an
            // account-id migration orphaned the binding). Fall back to canonical binding/autolink.
            if resolved.account_ref.is_none() && resolved.env_overrides.is_empty() {
                if let Ok(fallback) =
                    resolve_binding_with_provider(store, nexus_home, agent_id, harness, plugin_runtime.map(|rt| rt.manager().as_ref())).await
                {
                    if fallback.account_ref.is_some() || !fallback.env_overrides.is_empty() {
                        tracing::info!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "agent.launch.account_rebound_after_missing_ref",
                            agent_id = agent_id,
                            harness = eff_harness,
                            account_ref = fallback.account_ref.as_deref().unwrap_or(""),
                            "recovered bound account from registered accounts after empty session.credentials response"
                        );
                        return Ok(fallback);
                    }
                }
            }
            if let Ok(Some(agent_proxy)) = AccountBindings::new(store)
                .get_agent_proxy_override(agent_id)
                .await
            {
                apply_proxy_env_overrides(&mut resolved.env_overrides, Some(&agent_proxy));
            }
            return Ok(resolved);
        }
    }
    if matches!(proxy_context, ProxyLaunchContext::Inactive) {
        validate_agent_proxy_disable_allowed(store, agent_id, Some(eff_harness)).await?;
    }
    resolve_binding_with_provider(store, nexus_home, agent_id, harness, plugin_runtime.map(|rt| rt.manager().as_ref())).await
}

/// Resolve the launch-time account binding for `(agent_id, harness)`.
pub async fn resolve_launch_account_binding(
    store: &Store,
    nexus_home: &Path,
    agent_id: &str,
    harness: &str,
) -> Result<ResolvedLaunchAccount, NexusError> {
    resolve_binding_with_provider(store, nexus_home, agent_id, harness, None).await
}

async fn resolve_binding_with_provider(
    store: &Store,
    nexus_home: &Path,
    agent_id: &str,
    harness: &str,
    manager: Option<&PluginManager>,
) -> Result<ResolvedLaunchAccount, NexusError> {
    let agent_proxy_override = AccountBindings::new(store)
        .get_agent_proxy_override(agent_id)
        .await
        .ok()
        .flatten();

    let Ok(canonical_harness) = canonical_harness_name(harness) else {
        // Harnesses outside the 5 supported subscription harnesses (e.g. "other", "pi") pass through.
        let mut resolved = ResolvedLaunchAccount::default();
        apply_proxy_env_overrides(&mut resolved.env_overrides, agent_proxy_override.as_deref());
        return Ok(resolved);
    };

    let mut binding = AccountBindings::new(store)
        .get_one(agent_id, canonical_harness)
        .await?;
    let provider_enabled = has_enabled_accounts_provider(nexus_home);

    // Branch 1: Stock Nexus without any accounts.provider plugin and no binding row.
    if binding.is_none() {
        if !provider_enabled {
            let mut resolved = ResolvedLaunchAccount::default();
            apply_proxy_env_overrides(&mut resolved.env_overrides, agent_proxy_override.as_deref());
            return Ok(resolved);
        }
        // T-1520: when exactly one active account exists for this harness in the enabled
        // accounts provider, auto-link it and proceed instead of failing cold after reboot.
        match autolink_with_provider(Some(store), nexus_home, agent_id, canonical_harness, manager)
            .await
        {
            Ok(Some((account, fallback_projection))) => {
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.launch.account_autolinked",
                    outcome = "ok",
                    agent_id = agent_id,
                    harness = canonical_harness,
                    account_ref = %account.id,
                    account_label = %account.label,
                    "auto-linked agent to sole active harness account"
                );
                binding = AccountBindings::new(store)
                    .get_one(agent_id, canonical_harness)
                    .await?;
                if binding.is_none() {
                    if let Some(mut proj) = fallback_projection {
                        if let Some(ref agent_proxy) = agent_proxy_override {
                            apply_proxy_env_overrides(&mut proj.env_overrides, Some(agent_proxy));
                        }
                        return Ok(proj);
                    }
                }
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "agent.launch.account_autolinked",
                    outcome = "fail",
                    agent_id = agent_id,
                    harness = canonical_harness,
                    error = %err,
                    "single-account auto-link attempt failed"
                );
            }
        }
    }

    let Some(row) = binding else {
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "agent.launch.account_selected",
            outcome = "fail",
            agent_id = agent_id,
            harness = canonical_harness,
            "agent has no attached account while accounts provider is enabled"
        );
        return Err(NexusError::Invalid(format!(
            "agent '{agent_id}' has no attached {canonical_harness} account; run 'nexus identities attach-account {agent_id} <account>' or 'nexus accounts onboard'"
        )));
    };

    // Reconcile against live plugin registry on disk so offline `nexus plugins disable` /
    // `nexus plugins remove` (when the daemon was stopped) never fail open or block stock launches.
    let reg_path = nexus_home.join("plugins").join(PLUGIN_REGISTRY_FILENAME);
    if reg_path.exists() {
        match get_plugin(nexus_home, &row.provider_id) {
            Ok(Some(rec)) if rec.state != PluginState::Enabled => {
                return Err(NexusError::Invalid(format!(
                    "accounts provider '{}' is disabled for agent '{agent_id}'; run 'nexus plugins enable {}'",
                    row.provider_id, row.provider_id
                )));
            }
            Ok(None) if !provider_enabled => {
                let _ = AccountBindings::new(store)
                    .clear_provider(&row.provider_id)
                    .await;
                let mut resolved = ResolvedLaunchAccount::default();
                apply_proxy_env_overrides(
                    &mut resolved.env_overrides,
                    agent_proxy_override.as_deref(),
                );
                return Ok(resolved);
            }
            Ok(None) => {
                return Err(NexusError::Invalid(format!(
                    "accounts provider '{}' was removed for agent '{agent_id}'; attach an active account with 'nexus identities attach-account {agent_id} <account> --replace'",
                    row.provider_id
                )));
            }
            Ok(Some(_)) => {}
            Err(err) => {
                return Err(NexusError::Invalid(format!(
                    "cannot verify accounts provider '{}' state for agent '{agent_id}': {}",
                    row.provider_id, err.message
                )));
            }
        }
    }

    // Branch 2: Active enforcement — fail closed on any non-active status.
    match row.status {
        AccountBindingStatus::Active => {}
        AccountBindingStatus::PendingSignin => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is pending_signin; run 'nexus accounts signin {}'",
                row.account_id, row.account_id
            )));
        }
        AccountBindingStatus::Disabled => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is disabled; run 'nexus accounts resume {}'",
                row.account_id, row.account_id
            )));
        }
        AccountBindingStatus::Archived => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is archived; attach an active account with 'nexus identities attach-account {agent_id} <account> --replace'",
                row.account_id
            )));
        }
        AccountBindingStatus::MissingLocal => {
            return Err(NexusError::Invalid(format!(
                "attached {canonical_harness} account '{}' for agent '{agent_id}' is missing_local on this host; sync and sign in or run 'nexus identities attach-account {agent_id} <account> --replace'",
                row.account_id
            )));
        }
        AccountBindingStatus::ProviderDisabled => {
            return Err(NexusError::Invalid(format!(
                "accounts provider '{}' is disabled for agent '{agent_id}'; run 'nexus plugins enable {}'",
                row.provider_id, row.provider_id
            )));
        }
    }

    // Re-validate env rules at launch time so tampered DB rows cannot escape $NEXUS_HOME/.
    let (clean_overrides, mut clean_unset) = validate_account_env_rules(
        row.profile_mode,
        &row.env_overrides,
        &row.env_unset,
        nexus_home,
    )?;

    for api_key in AMBIENT_API_KEY_SCRUBS {
        if !clean_unset.iter().any(|k| k == api_key) {
            clean_unset.push((*api_key).to_string());
        }
    }

    let mut env_overrides: Vec<(String, String)> = clean_overrides.into_iter().collect();

    // Isolated `agy` HOME preservation (§6 & §7 Seam 2): when overriding HOME, preserve
    // GIT_CONFIG_GLOBAL (falling back to <original_HOME>/.gitconfig if present) and SSH_AUTH_SOCK.
    if row.profile_mode == AccountProfileMode::Isolated
        && env_overrides.iter().any(|(k, _)| k == "HOME")
    {
        preserve_host_git_and_ssh_env(&mut env_overrides);
    }

    // T-1811: optional CLI proxy pass-through (per-agent override wins over account default).
    let effective_proxy = agent_proxy_override.or(row.proxy_url);
    apply_proxy_env_overrides(&mut env_overrides, effective_proxy.as_deref());

    let env_keys: Vec<&str> = env_overrides.iter().map(|(k, _)| k.as_str()).collect();
    tracing::info!(
        target: nexus_common::STRUCTURED_EVENT_TARGET,
        event = "agent.launch.account_selected",
        outcome = "ok",
        agent_id = agent_id,
        harness = canonical_harness,
        account_ref = %row.account_id,
        provider_id = %row.provider_id,
        expected_handle = row.expected_handle.as_deref().unwrap_or(""),
        env_override_keys = ?env_keys,
        "resolved launch account binding for harness"
    );

    Ok(ResolvedLaunchAccount {
        account_ref: Some(row.account_id),
        expected_handle: row.expected_handle,
        env_overrides,
        env_unset: clean_unset,
        credential_scope_id: None,
        ephemeral_paths: Vec::new(),
    })
}

fn preserve_host_git_and_ssh_env(env_overrides: &mut Vec<(String, String)>) {
    if !env_overrides.iter().any(|(k, _)| k == "GIT_CONFIG_GLOBAL") {
        if let Ok(existing) = std::env::var("GIT_CONFIG_GLOBAL") {
            if !existing.trim().is_empty() {
                env_overrides.push(("GIT_CONFIG_GLOBAL".into(), existing));
            }
        } else if let Ok(orig_home) = std::env::var("HOME") {
            let candidate = PathBuf::from(&orig_home).join(".gitconfig");
            if candidate.is_file() {
                env_overrides.push((
                    "GIT_CONFIG_GLOBAL".into(),
                    candidate.to_string_lossy().into_owned(),
                ));
            }
        }
    }
    if !env_overrides.iter().any(|(k, _)| k == "SSH_AUTH_SOCK") {
        if let Ok(sock) = std::env::var("SSH_AUTH_SOCK") {
            if !sock.trim().is_empty() {
                env_overrides.push(("SSH_AUTH_SOCK".into(), sock));
            }
        }
    }
}

/// Apply optional outbound CLI proxy environment variables (`T-1811`), keeping loopback addresses
/// in `NO_PROXY`/`no_proxy` so local Nexus daemon/Gateway/MCP/observe-proxy traffic stays local.
pub fn apply_proxy_env_overrides(
    env_overrides: &mut Vec<(String, String)>,
    proxy_url: Option<&str>,
) {
    let Some(raw) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let Ok(clean) = validate_proxy_url(raw) else {
        return;
    };
    for key in ["HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"] {
        env_overrides.retain(|(k, _)| k != key);
        env_overrides.push((key.to_string(), clean.clone()));
    }
    let existing_no_proxy = std::env::var("NO_PROXY")
        .ok()
        .or_else(|| std::env::var("no_proxy").ok())
        .unwrap_or_default();
    let mut parts: Vec<String> = existing_no_proxy
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    for loopback in ["127.0.0.1", "localhost", "::1"] {
        if !parts.iter().any(|p| p.eq_ignore_ascii_case(loopback)) {
            parts.push(loopback.to_string());
        }
    }
    let no_proxy_val = parts.join(",");
    for key in ["NO_PROXY", "no_proxy"] {
        env_overrides.retain(|(k, _)| k != key);
        env_overrides.push((key.to_string(), no_proxy_val.clone()));
    }
}

/// Apply resolved account env overrides & unsets onto a harness launch env list.
/// Ambient/prior keys in `env` that conflict with `env_overrides` or `env_unset` are replaced.
pub fn apply_resolved_account_env(
    env: &mut Vec<(String, String)>,
    env_remove: &mut Vec<String>,
    resolved: &ResolvedLaunchAccount,
) {
    for key in &resolved.env_unset {
        env.retain(|(k, _)| k != key);
        if !env_remove.iter().any(|k| k == key) {
            env_remove.push(key.clone());
        }
    }
    for (key, value) in &resolved.env_overrides {
        env.retain(|(k, _)| k != key);
        env_remove.retain(|k| k != key);
        env.push((key.clone(), value.clone()));
    }
}

/// Bounded, scrubbed pre-launch account verification for supported harnesses.
pub async fn verify_harness_account_prelaunch(
    harness: &str,
    program: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    remove: &[String],
    expected_handle: Option<&str>,
) -> Result<(), String> {
    let Some(raw_expected) = expected_handle else {
        return Ok(());
    };
    // Defense-in-depth: when the proxy swaps credentials via a placeholder token in env,
    // vendor status probes (`claude auth status`, `codex login status`) cannot report the real
    // account email (e.g. Claude omits `email` when `CLAUDE_CODE_OAUTH_TOKEN` is set).
    let has_proxy_placeholder = env.iter().any(|(k, v)| {
        matches!(
            k.as_str(),
            "CLAUDE_CODE_OAUTH_TOKEN" | "ANTHROPIC_AUTH_TOKEN" | "OPENAI_API_KEY"
        ) && v.trim().starts_with("nx_proxy_placeholder_")
    });
    if has_proxy_placeholder {
        return Ok(());
    }
    let canonical = canonical_harness_name(harness).map_err(|e| e.to_string())?;
    if canonical == "antigravity" {
        return nexus_harness_antigravity::check_account(
            program,
            cwd,
            env,
            remove,
            Some(raw_expected),
        )
        .await;
    }
    let expected = raw_expected.trim();
    if expected.is_empty() {
        return Err(format!("{canonical} expected account must not be empty"));
    }

    let status_args: &[&str] = match canonical {
        "claude" => &["auth", "status"],
        "codex" => &["login", "status"],
        "opencode" => &["auth", "list"],
        "hermes" => &["status"],
        _ => return Ok(()),
    };

    let unknown =
        || format!("{canonical} status probe could not confirm {expected}: sign in as {expected}");
    let mut cmd = Command::new(program);
    cmd.args(status_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (key, _) in std::env::vars_os() {
        if nexus_agent::adapter::engine::should_scrub_inherited_env(&key) {
            cmd.env_remove(key);
        }
    }
    for key in AMBIENT_API_KEY_SCRUBS {
        cmd.env_remove(key);
    }
    for key in remove {
        cmd.env_remove(key);
    }
    for (key, value) in env {
        if !key.starts_with("NEXUS_") {
            cmd.env(key, value);
        }
    }

    let mut child = cmd.spawn().map_err(|_| unknown())?;
    let mut stdout = child.stdout.take().ok_or_else(unknown)?.take(4097);
    let mut stderr = child.stderr.take().ok_or_else(unknown)?.take(4097);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let probe = async {
        tokio::try_join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        )
    };
    match tokio::time::timeout(Duration::from_secs(5), probe).await {
        Ok(Ok((0..=4096, 0..=4096, status))) if status.success() => {}
        _ => {
            let _ = child.kill().await;
            return Err(unknown());
        }
    }
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(&err)
    );
    if combined
        .to_ascii_lowercase()
        .contains(&expected.to_ascii_lowercase())
    {
        return Ok(());
    }
    // Without the proxy the accounts plugin hands the login of this very account over by the
    // environment. Claude then says that it is signed in, but no longer as whom.
    let login_handed_over = canonical == "claude"
        && env
            .iter()
            .any(|(key, value)| key == "CLAUDE_CODE_OAUTH_TOKEN" && !value.trim().is_empty());
    if login_handed_over && signed_in_without_a_name(&out) {
        return Ok(());
    }
    Err(format!(
        "{canonical} is not signed in as {expected}: sign in as {expected}"
    ))
}

fn signed_in_without_a_name(status: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(status).is_ok_and(|status| {
        status["loggedIn"] == true && status.get("email").is_none_or(serde_json::Value::is_null)
    })
}

#[cfg(all(test, unix))]
mod prelaunch_sign_in_tests {
    use super::verify_harness_account_prelaunch;
    use std::os::unix::fs::PermissionsExt;

    async fn check(answer: &str, login_in_env: bool) -> Result<(), String> {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("claude");
        std::fs::write(&program, format!("#!/bin/sh\ncat <<'END'\n{answer}\nEND\n")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let env = if login_in_env {
            vec![("CLAUDE_CODE_OAUTH_TOKEN".to_string(), "made-up".to_string())]
        } else {
            Vec::new()
        };
        let program = program.to_str().unwrap();
        verify_harness_account_prelaunch(
            "claude",
            program,
            None,
            &env,
            &[],
            Some("sender@example.com"),
        )
        .await
    }

    #[tokio::test]
    async fn a_login_handed_over_counts_although_claude_names_nobody() {
        assert_eq!(check(r#"{"loggedIn": true}"#, true).await, Ok(()));
        assert!(check(r#"{"loggedIn": false}"#, true).await.is_err());
        assert!(
            check(r#"{"loggedIn": true, "email": "peer@example.com"}"#, true)
                .await
                .is_err()
        );
        assert!(check(r#"{"loggedIn": true}"#, false).await.is_err());
    }
}

fn extract_email_token(text: &str) -> Option<String> {
    for raw in text.split(|c: char| {
        c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>' | '(' | ')' | ',' | ';')
    }) {
        let token = raw.trim_matches(|c: char| matches!(c, '.' | ':'));
        let Some((user, domain)) = token.split_once('@') else {
            continue;
        };
        if token.len() <= 254
            && !user.is_empty()
            && user
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._+-".contains(&b))
            && domain.contains('.')
            && domain.split('.').all(|label| {
                !label.is_empty()
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Some(token.to_string());
        }
    }
    None
}

/// Best-effort bounded, scrubbed live login observation for a harness launch env (T-1927).
///
/// Returns `Some(handle)` strictly from live vendor CLI output under the runtime's launch env.
/// Returns `None` when unsigned, unknown, unavailable, or unparseable — never falls back to
/// any bound `account_ref` or `expected_handle`.
pub async fn probe_harness_account_login(
    harness: &str,
    program: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
    remove: &[String],
) -> Option<String> {
    let canonical = canonical_harness_name(harness).ok()?;
    if canonical == "antigravity" {
        return nexus_harness_antigravity::probe_account_login(program, cwd, env, remove).await;
    }
    let status_args: &[&str] = match canonical {
        "claude" => &["auth", "status"],
        "codex" => &["login", "status"],
        _ => return None,
    };
    let mut cmd = Command::new(program);
    cmd.args(status_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (key, _) in std::env::vars_os() {
        if nexus_agent::adapter::engine::should_scrub_inherited_env(&key) {
            cmd.env_remove(key);
        }
    }
    for key in AMBIENT_API_KEY_SCRUBS {
        cmd.env_remove(key);
    }
    for key in remove {
        cmd.env_remove(key);
    }
    for (key, value) in env {
        if !key.starts_with("NEXUS_") {
            cmd.env(key, value);
        }
    }
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?.take(4097);
    let mut stderr = child.stderr.take()?.take(4097);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let probe = async {
        tokio::try_join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        )
    };
    match tokio::time::timeout(Duration::from_secs(5), probe).await {
        Ok(Ok((0..=4096, 0..=4096, status))) if status.success() => {}
        _ => {
            let _ = child.kill().await;
            return None;
        }
    }
    if canonical == "claude" {
        let parsed: serde_json::Value = serde_json::from_slice(&out).ok()?;
        if parsed.get("loggedIn").and_then(|v| v.as_bool()) != Some(true) {
            return None;
        }
        return parsed
            .get("email")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 254 && !s.chars().any(char::is_control))
            .map(str::to_string);
    }
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out),
        String::from_utf8_lossy(&err)
    );
    extract_email_token(&combined)
}

/// Strict lookup of the active `account_ref` for `(agent_id, harness)`, distinguishing store
/// failures from confirmed unbound (`Ok(None)`) state so credential-isolation callers fail closed.
pub async fn lookup_account_ref_checked(
    store: &Store,
    agent_id: &str,
    harness: &str,
) -> Result<Option<String>, NexusError> {
    let canonical = canonical_harness_name(harness)
        .map_err(|_| NexusError::Invalid(format!("unsupported harness '{harness}'")))?;
    Ok(AccountBindings::new(store)
        .get_one(agent_id, canonical)
        .await?
        .map(|row| row.account_id))
}

/// Best-effort lookup of the active `account_ref` for `(agent_id, harness)` for proxy/telemetry tagging.
pub async fn lookup_account_ref(store: &Store, agent_id: &str, harness: &str) -> Option<String> {
    lookup_account_ref_checked(store, agent_id, harness)
        .await
        .ok()
        .flatten()
}

/// List every active, non-disabled agent whose harness requires a linked account (when an
/// `accounts.provider` plugin is enabled) but has no row in `account_bindings` (`T-1520`).
pub async fn find_unlinked_agents(
    store: &Store,
    nexus_home: &Path,
) -> Result<Vec<UnlinkedAgent>, NexusError> {
    if !has_enabled_accounts_provider(nexus_home) {
        return Ok(Vec::new());
    }
    let bindings = AccountBindings::new(store).list(None).await?;
    let bound: BTreeSet<(String, String)> = bindings
        .into_iter()
        .map(|row| (row.agent_id, row.harness))
        .collect();

    let agents_repo = Agents::new(store);
    let sessions = Sessions::new(store).list_all().await?;
    // Group by agent_id and keep only the latest session row per agent (preferring live presence
    // and most recent heartbeat/created_at) so retired historical harnesses after a harness switch
    // are not permanently flagged as unlinked.
    let mut latest_by_agent: BTreeMap<String, (bool, i64, i64, String, String)> = BTreeMap::new();
    for row in sessions {
        if !row.is_agent() {
            continue;
        }
        let Some(agent_id) = row
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(raw_harness) = row.agent.as_deref() else {
            continue;
        };
        let Ok(canonical_harness) = canonical_harness_name(raw_harness) else {
            continue;
        };
        let is_live = matches!(
            row.presence.as_deref(),
            Some("online")
                | Some("busy")
                | Some("paused")
                | Some("not_responding")
                | Some("needs_setup")
                | Some("quota_exhausted")
        );
        let activity_ts = row.last_heartbeat.unwrap_or(row.created_at);
        let candidate = (
            is_live,
            activity_ts,
            row.created_at,
            row.display_name(),
            canonical_harness.to_string(),
        );
        let replace = match latest_by_agent.get(agent_id) {
            None => true,
            Some(prev) => (candidate.0, candidate.1, candidate.2) > (prev.0, prev.1, prev.2),
        };
        if replace {
            latest_by_agent.insert(agent_id.to_string(), candidate);
        }
    }

    let mut out = Vec::new();
    for (agent_id, (_, _, _, display_name, session_harness)) in latest_by_agent {
        let (name, harness) = match agents_repo.find_by_id(&agent_id).await {
            Ok(Some(agent)) => {
                if agent.disabled_at.is_some() {
                    continue;
                }
                let preferred_harness = agent
                    .default_harness
                    .as_deref()
                    .and_then(|h| canonical_harness_name(h).ok())
                    .map(str::to_string)
                    .unwrap_or(session_harness);
                let label = agent
                    .name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or(display_name);
                (label, preferred_harness)
            }
            Ok(None) | Err(_) => (display_name, session_harness),
        };
        if bound.contains(&(agent_id.clone(), harness.clone())) {
            continue;
        }
        out.push(UnlinkedAgent {
            agent_id,
            name,
            harness,
        });
    }
    out.sort_by(|a, b| {
        a.name
            .to_ascii_lowercase()
            .cmp(&b.name.to_ascii_lowercase())
            .then_with(|| a.agent_id.cmp(&b.agent_id))
            .then_with(|| a.harness.cmp(&b.harness))
    });
    Ok(out)
}

/// Read-only identity-DB variant of [`find_unlinked_agents`] used by offline `status`/`doctor`
/// checks. Reads only `account_bindings` and `agents` from `nexus.db` and never opens
/// `transport.db` or touches `sessions`.
pub async fn find_unlinked_agents_from_identity(
    store: &Store,
    nexus_home: &Path,
) -> Result<Vec<UnlinkedAgent>, NexusError> {
    if !has_enabled_accounts_provider(nexus_home) {
        return Ok(Vec::new());
    }
    let bindings = AccountBindings::new(store).list(None).await?;
    let bound: BTreeSet<(String, String)> = bindings
        .into_iter()
        .map(|row| (row.agent_id, row.harness))
        .collect();
    let agents = Agents::new(store).list(None, false).await?;
    let mut out = Vec::new();
    for agent in agents {
        if agent.disabled_at.is_some() {
            continue;
        }
        let Some(raw_harness) = agent.default_harness.as_deref() else {
            continue;
        };
        let Ok(canonical_harness) = canonical_harness_name(raw_harness) else {
            continue;
        };
        let harness = canonical_harness.to_string();
        if bound.contains(&(agent.agent_id.clone(), harness.clone())) {
            continue;
        }
        let name = agent
            .name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| agent.agent_id.clone());
        out.push(UnlinkedAgent {
            agent_id: agent.agent_id,
            name,
            harness,
        });
    }
    out.sort_by(|a, b| {
        a.name
            .to_ascii_lowercase()
            .cmp(&b.name.to_ascii_lowercase())
            .then_with(|| a.agent_id.cmp(&b.agent_id))
            .then_with(|| a.harness.cmp(&b.harness))
    });
    Ok(out)
}

fn provider_rpc_spec(nexus_home: &Path) -> Option<(String, PathBuf, Vec<String>)> {
    let rec = enabled_accounts_provider(nexus_home)?;
    let bin = Path::new(&rec.install_dir).join(&rec.manifest.binary);
    if !bin.is_file() {
        return None;
    }
    let cmd = rec
        .manifest
        .provider_protocol
        .as_ref()
        .and_then(|v| v.pointer("/accountsV1/command"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["provider-rpc".into()]);
    Some((rec.id, bin, cmd))
}

async fn call_accounts_provider_rpc(
    nexus_home: &Path,
    req: &serde_json::Value,
    manager: Option<&PluginManager>,
) -> Result<Option<serde_json::Value>, String> {
    if let Some(manager) = manager {
        let Some(record) = enabled_accounts_provider(nexus_home) else {
            return Ok(None);
        };
        let token = manager.db_token_for(&record.id)
            .ok_or_else(|| "accounts provider is not active".to_string())?;
        let method = req["method"].as_str().ok_or("missing accounts method")?;
        if !matches!(method,"accounts.list" | "accounts.get" | "accounts.resolveForLaunch" | "accounts.removalPlan") {
            return Err("launch requires a read-only accounts method".into());
        }
        return super::accounts_bridge::call_accounts_rpc_raw(
            nexus_home, Some(&token), method, req["params"].clone(), Duration::from_secs(5),
        ).await.map(Some).map_err(|err| err.message);
    }
    let Some((_, binary, rpc_cmd)) = provider_rpc_spec(nexus_home) else {
        return Ok(None);
    };
    let mut cmd = Command::new(&binary);
    cmd.args(&rpc_cmd)
        .env("NEXUS_HOME", nexus_home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if std::env::var("NEXUS_ACCOUNTS_CLAUDE_BIN")
        .ok()
        .is_none_or(|v| v.trim().is_empty())
    {
        if let Some(claude_bin) = crate::daemon::account_login::resolve_harness_binary(
            crate::daemon::account_login::LoginHarness::Claude,
        ) {
            cmd.env("NEXUS_ACCOUNTS_CLAUDE_BIN", claude_bin);
        }
    }
    let mut child = cmd.spawn().map_err(|e| {
        format!(
            "failed to spawn accounts provider {}: {e}",
            binary.display()
        )
    })?;
    if let Some(mut stdin) = child.stdin.take() {
        let payload =
            serde_json::to_vec(req).map_err(|e| format!("serialize provider RPC request: {e}"))?;
        if let Err(err) = stdin.write_all(&payload).await {
            tracing::debug!(error = %err, "failed writing accounts provider RPC stdin");
        }
        if let Err(err) = stdin.shutdown().await {
            tracing::debug!(error = %err, "failed shutting down accounts provider RPC stdin");
        }
    }
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| "accounts provider stdout unavailable".to_string())?
        .take(512 * 1024);
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| "accounts provider stderr unavailable".to_string())?
        .take(32 * 1024);
    let (mut out_buf, mut err_buf) = (Vec::new(), Vec::new());
    let io_fut = async {
        tokio::try_join!(
            stdout.read_to_end(&mut out_buf),
            stderr.read_to_end(&mut err_buf),
            child.wait()
        )
    };
    let status = match tokio::time::timeout(Duration::from_secs(5), io_fut).await {
        Ok(Ok((_, _, status))) => status,
        Ok(Err(e)) => return Err(format!("accounts provider I/O failed: {e}")),
        Err(_) => {
            if let Err(err) = child.kill().await {
                tracing::warn!(error = %err, "failed to terminate timed-out accounts provider RPC");
            }
            return Err("accounts provider RPC timed out after 5s".to_string());
        }
    };
    if !status.success() {
        let detail = String::from_utf8_lossy(&err_buf).trim().to_string();
        return Err(format!("accounts provider RPC failed ({status}): {detail}"));
    }
    let parsed: serde_json::Value = serde_json::from_slice(&out_buf)
        .map_err(|e| format!("invalid accounts provider JSON response: {e}"))?;
    Ok(Some(parsed))
}

/// Query the enabled `accounts.provider` plugin via neutral `providerProtocol.accountsV1`
/// `accounts.list` for all active accounts belonging to `canonical_harness`.
pub async fn list_active_provider_accounts_for_harness(
    nexus_home: &Path,
    canonical_harness: &str,
) -> Result<Vec<ProviderAccountOption>, String> {
    list_provider_accounts(nexus_home, canonical_harness, None).await
}

async fn list_provider_accounts(
    nexus_home: &Path,
    canonical_harness: &str,
    manager: Option<&PluginManager>,
) -> Result<Vec<ProviderAccountOption>, String> {
    let canonical = canonical_harness_name(canonical_harness).map_err(|e| e.to_string())?;
    let req = serde_json::json!({ "method": "accounts.list", "params": {} });
    let Some(resp) = call_accounts_provider_rpc(nexus_home, &req, manager).await? else {
        return Ok(Vec::new());
    };
    let accounts = resp
        .pointer("/result/accounts")
        .or_else(|| resp.get("accounts"))
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for item in accounts {
        let Some(id) = item.get("id").and_then(|v| v.as_str()).map(str::trim) else {
            continue;
        };
        if id.is_empty() {
            continue;
        }
        let Some(raw_h) = item.get("harness").and_then(|v| v.as_str()) else {
            continue;
        };
        if canonical_harness_name(raw_h).ok() != Some(canonical) {
            continue;
        }
        let status = item
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if status != "active" {
            continue;
        }
        let label = item
            .get("label")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_string();
        let is_default = item
            .get("profileMode")
            .or_else(|| item.get("profile_mode"))
            .and_then(|v| v.as_str())
            .is_some_and(|m| m.trim().eq_ignore_ascii_case("host_default"))
            || item
                .get("isDefault")
                .or_else(|| item.get("is_default"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
        out.push(ProviderAccountOption {
            id: id.to_string(),
            harness: canonical.to_string(),
            label,
            status,
            is_default,
        });
    }
    Ok(out)
}

/// Query the enabled `accounts.provider` plugin via neutral `providerProtocol.accountsV1`
/// `accounts.list` for the active host-default account ID belonging to `canonical_harness`.
pub async fn resolve_default_provider_account_for_harness(
    nexus_home: &Path,
    canonical_harness: &str,
) -> Result<Option<String>, String> {
    let options = list_active_provider_accounts_for_harness(nexus_home, canonical_harness).await?;
    Ok(options
        .into_iter()
        .find(|opt| opt.is_default)
        .map(|opt| opt.id))
}

/// Run the one-time T-1926 upgrade binding-parity migration by resolving the host-default
/// Antigravity account through the enabled `accounts.provider` plugin API (never reading
/// plugin-owned tables directly from Core).
pub async fn reconcile_upgrade_binding_parity_via_provider(
    nexus_home: &Path,
    identity: &nexus_store::Store,
    manager: &PluginManager,
) -> Result<(), String> {
    let target = list_provider_accounts(nexus_home, "antigravity", Some(manager)).await?
        .into_iter().find(|account| account.is_default).map(|account| account.id);
    nexus_store::daemon_store::reconcile_upgrade_binding_parity(identity, target.as_deref())
        .await
        .map_err(|e| e.to_string())
}

async fn resolve_provider_launch_projection(
    nexus_home: &Path,
    account_id: &str,
    canonical_harness: &str,
    manager: Option<&PluginManager>,
) -> Result<Option<ResolvedLaunchAccount>, String> {
    let req = serde_json::json!({
        "method": "accounts.resolveForLaunch",
        "params": {
            "id": account_id,
            "harness": canonical_harness,
        }
    });
    let Some(resp) = call_accounts_provider_rpc(nexus_home, &req, manager).await? else {
        return Ok(None);
    };
    let result = resp.get("result").unwrap_or(&resp);
    let Some(proj) = result.get("projection") else {
        return Ok(None);
    };
    let status_str = proj
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("active");
    let status = AccountBindingStatus::parse(status_str).map_err(|e| e.to_string())?;
    if status != AccountBindingStatus::Active {
        return Ok(None);
    }
    let mode_str = proj
        .get("profileMode")
        .or_else(|| proj.get("profile_mode"))
        .and_then(|v| v.as_str())
        .unwrap_or("host_default");
    let profile_mode = AccountProfileMode::parse(mode_str).map_err(|e| e.to_string())?;
    let raw_overrides: BTreeMap<String, String> = proj
        .get("envOverrides")
        .or_else(|| proj.get("env_overrides"))
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| format!("invalid provider envOverrides: {e}"))?
        .unwrap_or_default();
    let raw_unset: Vec<String> = proj
        .get("envUnset")
        .or_else(|| proj.get("env_unset"))
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| format!("invalid provider envUnset: {e}"))?
        .unwrap_or_default();
    let expected_handle = proj
        .get("expectedHandle")
        .or_else(|| proj.get("expected_handle"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let proxy_url = proj
        .get("proxyUrl")
        .or_else(|| proj.get("proxy_url"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let (clean_overrides, mut clean_unset) =
        validate_account_env_rules(profile_mode, &raw_overrides, &raw_unset, nexus_home)
            .map_err(|e| e.to_string())?;
    for api_key in AMBIENT_API_KEY_SCRUBS {
        if !clean_unset.iter().any(|k| k == api_key) {
            clean_unset.push((*api_key).to_string());
        }
    }
    let mut env_overrides: Vec<(String, String)> = clean_overrides.into_iter().collect();
    if profile_mode == AccountProfileMode::Isolated
        && env_overrides.iter().any(|(k, _)| k == "HOME")
    {
        preserve_host_git_and_ssh_env(&mut env_overrides);
    }
    apply_proxy_env_overrides(&mut env_overrides, proxy_url.as_deref());
    Ok(Some(ResolvedLaunchAccount {
        account_ref: Some(account_id.to_string()),
        expected_handle,
        env_overrides,
        env_unset: clean_unset,
        credential_scope_id: None,
        ephemeral_paths: Vec::new(),
    }))
}

fn find_identities_plugin_binary(nexus_home: &Path) -> Option<PathBuf> {
    let id = find_enabled_plugin_id_by_capability(nexus_home, IDENTITIES_CARRIER_CAPABILITY)?;
    let plugin = get_plugin(nexus_home, &id).ok()??;
    let command = plugin.manifest.cli_subcommand.as_deref()?;
    match resolve_manifest_plugin_command(nexus_home, command) {
        Ok(Some(resolved)) if resolved.plugin_id == id => Some(resolved.binary),
        Ok(Some(_)) => None,
        Ok(None) => None,
        Err(err) => {
            tracing::warn!(
                target: nexus_common::STRUCTURED_EVENT_TARGET,
                event = "plugin.identities.binary_verification_failed",
                error = %err,
                "refusing unverified identities plugin binary"
            );
            None
        }
    }
}

/// Attach `account_id` to `agent_id` via the operator-signed `identities` plugin binary (`T-1520`).
pub async fn attach_account_via_identities(
    nexus_home: &Path,
    agent_id: &str,
    account_id: &str,
) -> Result<(), String> {
    let Some(bin) = find_identities_plugin_binary(nexus_home) else {
        return Err("identities plugin binary not found".to_string());
    };
    let mut cmd = Command::new(&bin);
    cmd.args(["attach-account", agent_id, account_id, "--json"])
        .env("NEXUS_HOME", nexus_home)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed spawning identities attach-account: {e}"))?;
    let mut err_pipe = child
        .stderr
        .take()
        .ok_or_else(|| "identities stderr unavailable".to_string())?
        .take(16 * 1024);
    let mut err_buf = Vec::new();
    let wait_fut = async { tokio::try_join!(err_pipe.read_to_end(&mut err_buf), child.wait()) };
    let status = match tokio::time::timeout(Duration::from_secs(5), wait_fut).await {
        Ok(Ok((_, status))) => status,
        Ok(Err(e)) => return Err(format!("identities attach-account I/O error: {e}")),
        Err(_) => {
            if let Err(err) = child.kill().await {
                tracing::warn!(error = %err, "failed to terminate timed-out identities attach-account");
            }
            return Err("identities attach-account timed out after 5s".to_string());
        }
    };
    if !status.success() {
        let detail = String::from_utf8_lossy(&err_buf).trim().to_string();
        return Err(format!(
            "identities attach-account failed ({status}): {detail}"
        ));
    }
    Ok(())
}

/// Attempt to auto-link `agent_id` when an `accounts.provider` plugin is enabled and has
/// **exactly one** active account for `harness` (`T-1520`).
pub async fn try_autolink_single_account(
    store: Option<&Store>,
    nexus_home: &Path,
    agent_id: &str,
    harness: &str,
) -> Result<Option<(ProviderAccountOption, Option<ResolvedLaunchAccount>)>, String> {
    autolink_with_provider(store, nexus_home, agent_id, harness, None).await
}

async fn autolink_with_provider(
    store: Option<&Store>,
    nexus_home: &Path,
    agent_id: &str,
    harness: &str,
    manager: Option<&PluginManager>,
) -> Result<Option<(ProviderAccountOption, Option<ResolvedLaunchAccount>)>, String> {
    if !has_enabled_accounts_provider(nexus_home) {
        return Ok(None);
    }
    let Ok(canonical) = canonical_harness_name(harness) else {
        return Ok(None);
    };
    if let Some(store) = store {
        if let Ok(Some(_)) = AccountBindings::new(store)
            .get_one(agent_id, canonical)
            .await
        {
            return Ok(None);
        }
    }
    let accounts = list_provider_accounts(nexus_home, canonical, manager).await?;
    if accounts.len() != 1 {
        return Ok(None);
    }
    let sole = accounts.into_iter().next().expect("checked len == 1");
    // Fail closed if operator-signed attachment via the `identities` plugin fails; never bypass
    // `identities` authorization or falsely report that the agent was linked.
    attach_account_via_identities(nexus_home, agent_id, &sole.id).await?;
    let fallback_proj = resolve_provider_launch_projection(nexus_home, &sole.id, canonical, manager).await?;
    Ok(Some((sole, fallback_proj)))
}

/// Resolve the [`ClaudeProbeContext`] used by `admin.catalog.refresh` for `target_account`.
///
/// - For `"host"`, returns the default host probe context.
/// - For any non-host account identifier, resolves that account's isolated environment from
///   `account_bindings` (preferring live `session.credentials` direct projection when enabled)
///   or the enabled accounts provider (`accounts.resolveForLaunch`).
/// - Fails closed with [`NexusError::Invalid`] if a non-host account cannot be resolved so
///   the daemon never probes the host account and stores its catalog under another account key.
pub async fn resolve_claude_catalog_probe_context(
    store: &Store,
    nexus_home: &Path,
    target_account: &str,
    plugin_runtime: Option<&crate::daemon::plugin_runtime::PluginRuntime>,
) -> Result<nexus_harness_claude::native::model_catalog::ClaudeProbeContext, NexusError> {
    let trimmed = target_account.trim();
    if trimmed.is_empty()
        || trimmed == nexus_harness_claude::native::catalog_cache::HOST_ACCOUNT_KEY
    {
        return Ok(nexus_harness_claude::native::model_catalog::ClaudeProbeContext::default());
    }

    let bindings = AccountBindings::new(store).list(Some(trimmed)).await?;
    if let Some(row) = bindings
        .into_iter()
        .find(|r| canonical_harness_name(&r.harness).ok() == Some("claude"))
    {
        if row.status != AccountBindingStatus::Active {
            return Err(NexusError::Invalid(format!(
                "claude account '{trimmed}' is not active (status={:?}); refusing catalog probe",
                row.status
            )));
        }
        if let Some(rt) = plugin_runtime {
            if rt.has_enabled_point(
                crate::cli::plugin_registry::ExtensionPointKind::SessionCredentials,
            ) {
                let resolved = resolve_launch_account_with_runtime(
                    store,
                    nexus_home,
                    &row.agent_id,
                    None,
                    "claude",
                    Some(rt),
                )
                .await?;
                return Ok(
                    nexus_harness_claude::native::model_catalog::ClaudeProbeContext {
                        cwd: None,
                        env: resolved.env_overrides,
                    },
                );
            }
        }
        let (clean_overrides, _) = validate_account_env_rules(
            row.profile_mode,
            &row.env_overrides,
            &row.env_unset,
            nexus_home,
        )?;
        let env: Vec<(String, String)> = clean_overrides.into_iter().collect();
        if row.profile_mode == AccountProfileMode::Isolated {
            let has_valid_dir = env
                .iter()
                .find(|(k, _)| k == "CLAUDE_CONFIG_DIR")
                .is_some_and(|(_, v)| !v.trim().is_empty() && Path::new(v).is_dir());
            if !has_valid_dir {
                return Err(NexusError::Invalid(format!(
                    "isolated claude account '{trimmed}' is missing an existing CLAUDE_CONFIG_DIR; refusing host fallback"
                )));
            }
        }
        return Ok(
            nexus_harness_claude::native::model_catalog::ClaudeProbeContext { cwd: None, env },
        );
    }

    if let Some(proj) = resolve_provider_launch_projection(nexus_home, trimmed, "claude", plugin_runtime.map(|rt| rt.manager().as_ref()))
        .await
        .map_err(NexusError::Invalid)?
    {
        return Ok(
            nexus_harness_claude::native::model_catalog::ClaudeProbeContext {
                cwd: None,
                env: proj.env_overrides,
            },
        );
    }

    Err(NexusError::Invalid(format!(
        "unknown or unresolvable claude account '{trimmed}'; refusing to probe host environment for non-host account"
    )))
}

#[cfg(test)]
mod catalog_probe_context_tests {
    use super::*;

    #[tokio::test]
    async fn host_account_uses_default_probe_context() {
        let dir = tempfile::tempdir().unwrap();
        let db = nexus_store::DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();
        let ctx = resolve_claude_catalog_probe_context(
            &store,
            dir.path(),
            nexus_harness_claude::native::catalog_cache::HOST_ACCOUNT_KEY,
            None,
        )
        .await
        .expect("host account probe context should resolve");
        assert!(ctx.env.is_empty());
    }

    #[tokio::test]
    async fn unknown_non_host_account_fails_closed_without_host_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let db = nexus_store::DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();
        let err = resolve_claude_catalog_probe_context(&store, dir.path(), "acc_missing", None)
            .await
            .expect_err("unknown non-host account must fail closed");
        assert!(
            err.to_string()
                .contains("refusing to probe host environment"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn bound_isolated_claude_account_resolves_its_own_config_dir() {
        let dir = tempfile::tempdir().unwrap();
        let profile_dir = dir.path().join("accounts/profiles/acc_work");
        std::fs::create_dir_all(&profile_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&profile_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let db = nexus_store::DaemonStore::open(":memory:").await.unwrap();
        let store = db.compatibility_store();

        let env_json = serde_json::json!({
            "CLAUDE_CONFIG_DIR": profile_dir.to_string_lossy(),
        })
        .to_string();
        store
            .identity_conn()
            .execute(
                "INSERT INTO account_bindings \
                 (agent_id, harness, account_id, provider_id, profile_mode, \
                  env_overrides_json, env_unset_json, expected_handle, status, \
                  attachments_version, updated_at_iso, signed_by, signature, updated_at, proxy_url) \
                 VALUES (?1, 'claude', 'acc_work', 'accounts', 'isolated', ?2, '[]', \
                         'work@example.com', 'active', 1, '2026-12-22T00:00:00Z', 'op', 'sig', 1, NULL)",
                ("a_test_claude", env_json),
            )
            .await
            .unwrap();

        let ctx = resolve_claude_catalog_probe_context(&store, dir.path(), "acc_work", None)
            .await
            .expect("bound isolated claude account should resolve");
        assert_eq!(
            ctx.env
                .iter()
                .find(|(k, _)| k == "CLAUDE_CONFIG_DIR")
                .map(|(_, v)| v.as_str()),
            Some(profile_dir.to_string_lossy().as_ref())
        );
    }
}
