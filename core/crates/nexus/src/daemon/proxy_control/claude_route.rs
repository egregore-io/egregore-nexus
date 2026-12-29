//! Headed Claude live proxy route preparation, warm-restart lease restoration (`rebind`),
//! witness acknowledgement, and explicit refusals.
//!
//! When proxy routing is opted in for headed Claude (`NEXUS_PROXY_CLAUDE_ENABLED=1`), Core
//! verifies the registered `@egregore/nexus-proxy` plugin, refuses clearly with
//! `proxy_not_installed` or `proxy_unavailable` if absent/unhealthy (no silent direct fallback),
//! reserves a per-session Claude route via Control v1 (`launch` + `renew`), persists route
//! ownership metadata privately (`0600`) so a graceful daemon restart adopting a surviving mux
//! child can restore and renew the exact lease via Control v1 `rebind`, acknowledges the
//! first-request witness (`witness.next` -> `witness.ack`), and returns `ANTHROPIC_BASE_URL`
//! pointing at the proxy's fixed model listener.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::{ContractError, ProxyProtocol};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::task::JoinHandle;

use super::client::{system_clock_ms, ControlClient, ControlClientError};
use super::discovery::{resolve_ready_control_for, SharedReadyProxyControl};
use super::lifecycle::ProxySlot;
use crate::daemon::AppState;

const ROUTE_LEASE_MS: u64 = 60_000;
const ROUTE_RENEW_INTERVAL_SECS: u64 = 15;

/// Explicit opt-in flag for routing headed Claude launches through `@egregore/nexus-proxy`.
pub fn proxy_claude_enabled() -> bool {
    std::env::var("NEXUS_PROXY_CLAUDE_ENABLED").ok().as_deref() == Some("1")
}

/// Private persisted route ownership record used to restore (`rebind`) a surviving headed Claude
/// proxy lease across a graceful daemon restart.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PersistedClaudeProxyRoute {
    instance_id: String,
    binding_id: String,
    agent_id: String,
    session_id: String,
    runtime_id: String,
    incarnation: u64,
    launch_generation: u64,
    #[serde(default)]
    account_ref: Option<String>,
    #[serde(default)]
    proxy_slot: ProxySlot,
    route_token: String,
    native_instance_digest: String,
    core_epoch: u64,
    ownership_revision: u64,
    first_request_witness_id: Option<String>,
    base_url: String,
}

fn route_record_path(nexus_home: &str, session_id: &str) -> Result<PathBuf, ContractError> {
    let trimmed = nexus_home.trim();
    if trimmed.is_empty() {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus home directory is not configured for proxy route persistence.",
        ));
    }
    let key = sha256_hex(session_id.as_bytes());
    Ok(Path::new(trimmed)
        .join("runtime")
        .join("claude-proxy-routes")
        .join(format!("{key}.json")))
}

fn save_route_record(path: &Path, record: &PersistedClaudeProxyRoute) -> Result<(), ContractError> {
    let parent = path.parent().ok_or_else(|| {
        refusal(
            "proxy_unavailable",
            "Proxy route persistence path has no parent directory.",
        )
    })?;
    std::fs::create_dir_all(parent).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not create proxy route state directory: {err}"),
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // SAFE-IGNORE: best-effort directory mode tightening; OpenOptions below enforces 0o600 on the file.
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }
    let bytes = serde_json::to_vec(record).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not serialize proxy route record: {err}"),
        )
    })?;
    let tmp = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("route"),
        new_proxy_opaque_id()
    ));
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|err| {
                refusal(
                    "proxy_unavailable",
                    &format!("could not write temporary proxy route record: {err}"),
                )
            })?;
        file.write_all(&bytes).map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the write error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not flush temporary proxy route record: {err}"),
            )
        })?;
        // SAFE-IGNORE: best-effort fsync before atomic rename; rename failure below is still propagated.
        let _ = file.sync_all();
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, &bytes).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not write temporary proxy route record: {err}"),
            )
        })?;
    }
    std::fs::rename(&tmp, path).map_err(|err| {
        // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the rename error.
        let _ = std::fs::remove_file(&tmp);
        refusal(
            "proxy_unavailable",
            &format!("could not commit proxy route record: {err}"),
        )
    })?;
    Ok(())
}

fn load_route_record(path: &Path) -> Result<PersistedClaudeProxyRoute, ContractError> {
    let meta = std::fs::symlink_metadata(path).map_err(|_| {
        refusal(
            "proxy_unavailable",
            "No persisted Claude proxy route record exists for this adopted session; cannot restore its lease.",
        )
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted Claude proxy route record is not a regular file.",
        ));
    }
    let bytes = std::fs::read(path).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not read persisted Claude proxy route record: {err}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("persisted Claude proxy route record is corrupt: {err}"),
        )
    })
}

fn remove_route_record(path: &Path) {
    if let Err(err) = std::fs::remove_file(path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.remove_record_failed",
                harness = "claude",
                path = %path.display(),
                error = %err,
                "failed to remove Claude proxy route record"
            );
        }
    }
}

/// Active per-session headed Claude proxy route. Dropping aborts the background witness/renewal
/// task (leaving the persisted route record intact so a warm restart can `rebind` an adopted
/// mux child); call [`Self::retire`] or [`Self::retire_in_background`] for explicit Control v1
/// retirement and record cleanup.
pub struct ClaudeProxyRoute {
    pub base_url: String,
    pub binding_id: String,
    pub instance_id: String,
    ownership_revision: u64,
    record_path: PathBuf,
    client: Arc<ControlClient>,
    bg_task: JoinHandle<()>,
}

impl ClaudeProxyRoute {
    /// Explicitly retire this route via Control v1 `retire`, stop background tasks, and delete
    /// the persisted route record.
    pub async fn retire(self) -> Result<(), ControlClientError> {
        self.bg_task.abort();
        remove_route_record(&self.record_path);
        self.client
            .retire(
                &self.instance_id,
                &json!({
                    "bindingId": self.binding_id,
                    "ownershipRevision": self.ownership_revision,
                    "reason": "stopped",
                }),
            )
            .await
            .map(|_| ())
    }

    /// Synchronously stop background renewal/witness polling, delete the persisted route record,
    /// and best-effort retire the route via Control v1 `retire` on the active Tokio runtime.
    pub fn retire_in_background(self) {
        self.bg_task.abort();
        remove_route_record(&self.record_path);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let client = Arc::clone(&self.client);
            let instance_id = self.instance_id.clone();
            let binding_id = self.binding_id.clone();
            let ownership_revision = self.ownership_revision;
            handle.spawn(async move {
                if let Err(err) = client
                    .retire(
                        &instance_id,
                        &json!({
                            "bindingId": binding_id,
                            "ownershipRevision": ownership_revision,
                            "reason": "stopped",
                        }),
                    )
                    .await
                {
                    tracing::warn!(
                        target: "nexus::proxy",
                        event = "proxy.route.retire_failed",
                        harness = "claude",
                        binding_id = %binding_id,
                        error = %err,
                        "background Claude proxy route retirement failed"
                    );
                }
            });
        }
    }
}

impl Drop for ClaudeProxyRoute {
    fn drop(&mut self) {
        self.bg_task.abort();
    }
}

fn new_route_token_hex() -> String {
    let mut raw = [0u8; 32];
    crate::daemon::daemon_ipc::fill_csprng_bytes(&mut raw);
    let token = hex::encode(raw);
    raw.fill(0);
    token
}

fn refusal(code: &str, message: &str) -> ContractError {
    ContractError {
        code: -32004,
        message: format!("{code}: {message}"),
    }
}

fn spawn_route_background_task(
    app: AppState,
    mut bg_client: Arc<ControlClient>,
    record_path: PathBuf,
    mut record: PersistedClaudeProxyRoute,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut witness_acked = record.first_request_witness_id.is_some();
        let mut consecutive_renew_failures: u32 = 0;
        let mut next_renew =
            tokio::time::Instant::now() + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
        loop {
            if !witness_acked {
                match bg_client
                    .witness_next(
                        &record.instance_id,
                        &json!({
                            "bindingId": record.binding_id,
                            "afterWitnessId": null,
                            "waitMs": 5000,
                        }),
                        8_000,
                    )
                    .await
                {
                    Ok(reply) => {
                        if let Some(witness_id) = reply
                            .get("witness")
                            .and_then(|w| w.get("witnessId"))
                            .and_then(|v| v.as_str())
                        {
                            if bg_client
                                .witness_ack(
                                    &record.instance_id,
                                    &json!({
                                        "bindingId": record.binding_id,
                                        "witnessId": witness_id,
                                        "ownershipRevision": record.ownership_revision,
                                    }),
                                )
                                .await
                                .is_ok()
                            {
                                witness_acked = true;
                                record.first_request_witness_id = Some(witness_id.to_owned());
                                if let Err(err) = save_route_record(&record_path, &record) {
                                    tracing::warn!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.persist_failed",
                                        harness = "claude",
                                        session_id = %record.session_id,
                                        error = %err.message,
                                        "failed to persist Claude proxy witness record"
                                    );
                                }
                            }
                        }
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            } else {
                tokio::time::sleep_until(next_renew).await;
            }
            if tokio::time::Instant::now() >= next_renew {
                match bg_client
                    .renew(
                        &record.instance_id,
                        &json!({
                            "bindingId": record.binding_id,
                            "ownershipRevision": record.ownership_revision,
                            "nativeInstanceDigest": record.native_instance_digest,
                            "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
                        }),
                    )
                    .await
                {
                    Ok(_) => {
                        consecutive_renew_failures = 0;
                        next_renew = tokio::time::Instant::now()
                            + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
                    }
                    Err(err) => {
                        consecutive_renew_failures = consecutive_renew_failures.saturating_add(1);
                        let err_str = err.to_string();
                        tracing::warn!(
                            target: "nexus::proxy",
                            event = "proxy.route.renew_failed",
                            harness = "claude",
                            session_id = %record.session_id,
                            binding_id = %record.binding_id,
                            consecutive_failures = consecutive_renew_failures,
                            error = %err_str,
                            "Claude proxy route lease renewal failed"
                        );
                        if err_str.contains("proxy_route_expired")
                            || err_str.contains("proxy_route_unknown")
                            || super::route_recovery::is_control_auth_or_epoch_error(&err)
                        {
                            let mut target_client = Arc::clone(&bg_client);
                            let mut target_instance_id = record.instance_id.clone();
                            if super::route_recovery::is_control_auth_or_epoch_error(&err) {
                                if let Ok(ready) =
                                    resolve_ready_control_for(&app, record.proxy_slot).await
                                {
                                    target_client = Arc::new(ready.client);
                                    target_instance_id = ready.instance_id;
                                }
                            }
                            let prior_core_epoch = record.core_epoch;
                            let next_revision = record.ownership_revision.saturating_add(1);
                            let rebind_payload = json!({
                                "binding": {
                                    "bindingId": record.binding_id,
                                    "agentId": record.agent_id,
                                    "sessionId": record.session_id,
                                    "runtimeId": record.runtime_id,
                                    "incarnation": record.incarnation,
                                    "launchGeneration": record.launch_generation,
                                    "harness": "claude",
                                    "accountRef": record.account_ref,
                                },
                                "routeToken": record.route_token,
                                "nativeInstanceDigest": record.native_instance_digest,
                                "priorCoreEpoch": prior_core_epoch,
                                "ownershipRevision": next_revision,
                                "firstRequestWitnessId": record.first_request_witness_id,
                                "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
                            });
                            match target_client
                                .rebind(&target_instance_id, &rebind_payload)
                                .await
                            {
                                Ok(_) => {
                                    consecutive_renew_failures = 0;
                                    bg_client = target_client;
                                    record.instance_id = target_instance_id;
                                    record.core_epoch = bg_client.core_epoch();
                                    record.ownership_revision = next_revision;
                                    if let Err(save_err) = save_route_record(&record_path, &record)
                                    {
                                        tracing::warn!(
                                            target: "nexus::proxy",
                                            event = "proxy.route.persist_failed",
                                            harness = "claude",
                                            session_id = %record.session_id,
                                            error = %save_err.message,
                                            "failed to persist rebound Claude proxy route record"
                                        );
                                    }
                                    tracing::info!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebound",
                                        harness = "claude",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        ownership_revision = next_revision,
                                        "rebound expired Claude proxy route"
                                    );
                                    next_renew = tokio::time::Instant::now()
                                        + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
                                    continue;
                                }
                                Err(rebind_err) => {
                                    tracing::warn!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebind_failed",
                                        harness = "claude",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        error = %rebind_err,
                                        "Claude proxy route rebind recovery failed; retrying"
                                    );
                                }
                            }
                        }
                        if consecutive_renew_failures > 2 {
                            tracing::error!(
                                target: "nexus::proxy",
                                event = "proxy.route.degraded",
                                outcome = "fail",
                                needs_attention = true,
                                harness = "claude",
                                session_id = %record.session_id,
                                binding_id = %record.binding_id,
                                consecutive_failures = consecutive_renew_failures,
                                error = %err_str,
                                "Claude proxy route lease renewal failed more than 2 consecutive times"
                            );
                            if super::route_recovery::is_control_auth_or_epoch_error(&err)
                                && super::route_recovery::recover_or_relaunch_on_control_auth_failure(
                                    &app,
                                    "claude",
                                    &record.session_id,
                                    consecutive_renew_failures,
                                    &err_str,
                                )
                            {
                                break;
                            }
                        }
                        next_renew = tokio::time::Instant::now() + Duration::from_secs(2);
                    }
                }
            }
        }
    })
}

/// Prepare an authenticated headed-Claude proxy route on the registered `@egregore/nexus-proxy`.
///
/// Fails closed with `proxy_not_installed` or `proxy_unavailable` — never silently falls back to
/// direct upstream traffic.
pub async fn prepare_claude_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<ClaudeProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let proxy_slot =
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, agent_id).await;
    let ready = resolve_ready_control_for(state, proxy_slot)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::AnthropicMessages) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize anthropic.messages for headed Claude.",
        ));
    }

    let client = Arc::new(ready.client);
    let instance_id = ready.instance_id;
    let binding_id = new_proxy_opaque_id();
    let route_token = new_route_token_hex();
    let native_digest = sha256_hex(session_id.as_bytes());
    let now_ms = system_clock_ms();
    let account_ref =
        crate::daemon::account_launch::lookup_account_ref(&state.store, agent_id, "claude").await;

    let mut launch_payload = json!({
        "binding": {
            "bindingId": binding_id,
            "agentId": agent_id,
            "sessionId": session_id,
            "runtimeId": runtime_id,
            "incarnation": 1,
            "launchGeneration": 1,
            "harness": "claude",
            "accountRef": account_ref,
        },
        "routeToken": route_token,
        "protocol": "anthropic.messages",
        "routeSuffix": "claude",
        "ownershipRevision": 1,
        "leaseExpiresAtMs": now_ms.saturating_add(ROUTE_LEASE_MS),
        "nativeInstanceDigest": null,
    });
    super::insert_standing_instructions(
        &mut launch_payload,
        std::path::Path::new(&state.nexus_home()),
        session_id,
    );
    client
        .launch(&instance_id, &launch_payload)
        .await
        .map_err(|err| refusal("proxy_unavailable", &format!("proxy launch failed: {err}")))?;
    super::raw_stream::register_route_binding_from_payload(state, &launch_payload);

    client
        .renew(
            &instance_id,
            &json!({
                "bindingId": binding_id,
                "ownershipRevision": 1,
                "nativeInstanceDigest": native_digest,
                "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
            }),
        )
        .await
        .map_err(|err| refusal("proxy_unavailable", &format!("proxy renew failed: {err}")))?;

    let base_url = format!(
        "http://127.0.0.1:{}/a/{}/claude",
        ready.model_port, route_token
    );
    let record = PersistedClaudeProxyRoute {
        instance_id: instance_id.clone(),
        binding_id: binding_id.clone(),
        agent_id: agent_id.to_owned(),
        session_id: session_id.to_owned(),
        runtime_id: runtime_id.to_owned(),
        incarnation: 1,
        launch_generation: 1,
        account_ref,
        proxy_slot,
        route_token,
        native_instance_digest: native_digest,
        core_epoch: client.core_epoch(),
        ownership_revision: 1,
        first_request_witness_id: None,
        base_url: base_url.clone(),
    };
    save_route_record(&record_path, &record)?;
    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        proxy_slot,
    );

    let bg_task = spawn_route_background_task(
        state.clone(),
        Arc::clone(&client),
        record_path.clone(),
        record,
    );

    Ok(ClaudeProxyRoute {
        base_url,
        binding_id,
        instance_id,
        ownership_revision: 1,
        record_path,
        client,
        bg_task,
    })
}

/// Restore and renew an opted-in headed-Claude proxy route after a graceful daemon restart when
/// adopting a surviving mux child. Uses Control v1 `rebind` under verified ownership and a bumped
/// `ownershipRevision`; fails closed (`proxy_not_installed` / `proxy_unavailable`) if the lease
/// cannot be restored.
/// Return whether a persisted Claude proxy route record exists for `session_id`.
pub fn has_persisted_claude_proxy_route(nexus_home: &str, session_id: &str) -> bool {
    route_record_path(nexus_home, session_id).is_ok_and(|path| path.is_file())
}

/// Remove a stale persisted Claude proxy route record after retiring/restarting a dead-port child.
pub fn clear_persisted_claude_proxy_route(nexus_home: &str, session_id: &str) {
    if let Ok(path) = route_record_path(nexus_home, session_id) {
        // SAFE-IGNORE: best-effort cleanup of stale persisted route file.
        let _ = std::fs::remove_file(path);
    }
}

pub async fn restore_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<ClaudeProxyRoute, ContractError> {
    rebind_claude_route_inner(state, Some((agent_id, runtime_id)), session_id, false, None).await
}

/// Rebind an active Claude proxy route after a supervised `nexus-proxy` child restart (new
/// `instanceId` opening the same durable state store). Preserves the exact route token and
/// re-applies boot-loaded `standingInstructions`.
pub async fn rebind_claude_proxy_route_on_restart(
    state: &AppState,
    session_id: &str,
) -> Result<ClaudeProxyRoute, ContractError> {
    rebind_claude_route_inner(state, None, session_id, false, None).await
}

/// Rebind an active Claude proxy route using an already-verified [`SharedReadyProxyControl`].
pub async fn rebind_claude_proxy_route_with_ready(
    state: &AppState,
    session_id: &str,
    ready: &SharedReadyProxyControl,
) -> Result<ClaudeProxyRoute, ContractError> {
    rebind_claude_route_inner(state, None, session_id, false, Some(ready)).await
}

async fn rebind_claude_route_inner(
    state: &AppState,
    expected_owner: Option<(&str, &str)>,
    session_id: &str,
    require_same_instance: bool,
    preverified_ready: Option<&SharedReadyProxyControl>,
) -> Result<ClaudeProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let mut record = load_route_record(&record_path)?;
    let ready: SharedReadyProxyControl = match preverified_ready {
        Some(existing) => existing.clone(),
        None => resolve_ready_control_for(state, record.proxy_slot)
            .await
            .map_err(|err| refusal(err.code.as_str(), &err.message))?
            .into(),
    };
    if !ready.protocols.contains(&ProxyProtocol::AnthropicMessages) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize anthropic.messages for headed Claude.",
        ));
    }

    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        record.proxy_slot,
    );
    let owner_mismatch = expected_owner.is_some_and(|(agent_id, runtime_id)| {
        record.agent_id != agent_id || record.runtime_id != runtime_id
    });
    if (require_same_instance && record.instance_id != ready.instance_id)
        || record.session_id != session_id
        || owner_mismatch
    {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted Claude proxy route ownership does not match the adopted session or active proxy instance.",
        ));
    }

    if !record
        .base_url
        .starts_with(&format!("http://127.0.0.1:{}/", ready.model_port))
    {
        return Err(refusal(
            "proxy_port_changed",
            "Persisted Claude proxy route port does not match the active proxy model port.",
        ));
    }

    let client = ready.client;
    let next_revision = record.ownership_revision.saturating_add(1);
    let now_ms = system_clock_ms();

    let mut rebind_payload = json!({
        "binding": {
            "bindingId": record.binding_id,
            "agentId": record.agent_id,
            "sessionId": record.session_id,
            "runtimeId": record.runtime_id,
            "incarnation": record.incarnation,
            "launchGeneration": record.launch_generation,
            "harness": "claude",
            "accountRef": record.account_ref,
        },
        "routeToken": record.route_token,
        "nativeInstanceDigest": record.native_instance_digest,
        "priorCoreEpoch": record.core_epoch,
        "ownershipRevision": next_revision,
        "firstRequestWitnessId": record.first_request_witness_id,
        "leaseExpiresAtMs": now_ms.saturating_add(ROUTE_LEASE_MS),
    });
    super::insert_standing_instructions(
        &mut rebind_payload,
        Path::new(state.nexus_home()),
        session_id,
    );

    let reply = client
        .rebind(&ready.instance_id, &rebind_payload)
        .await
        .map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("proxy rebind failed for adopted Claude session: {err}"),
            )
        })?;

    record.instance_id = ready.instance_id.clone();
    record.core_epoch = client.core_epoch();
    record.ownership_revision = next_revision;
    if let Some(witness_id) = reply.get("firstRequestWitnessId").and_then(|v| v.as_str()) {
        record.first_request_witness_id = Some(witness_id.to_owned());
    }
    save_route_record(&record_path, &record)?;

    let base_url = record.base_url.clone();
    let binding_id = record.binding_id.clone();
    let instance_id = record.instance_id.clone();
    let bg_task = spawn_route_background_task(
        state.clone(),
        Arc::clone(&client),
        record_path.clone(),
        record,
    );

    Ok(ClaudeProxyRoute {
        base_url,
        binding_id,
        instance_id,
        ownership_revision: next_revision,
        record_path,
        client,
        bg_task,
    })
}
