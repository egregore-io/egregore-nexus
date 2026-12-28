//! Headed OpenCode live proxy route preparation, warm-restart lease restoration (`rebind`),
//! witness acknowledgement, and explicit refusals (`T-1307`).
//!
//! When proxy routing is opted in for headed OpenCode (`NEXUS_PROXY_OPENCODE_ENABLED=1`), Core
//! verifies the registered `@egregore/nexus-proxy` plugin, refuses clearly with
//! `proxy_not_installed` or `proxy_unavailable` if absent/unhealthy (no silent direct fallback),
//! reserves a per-session OpenCode route via Control v1 (`launch` + `renew`, protocol
//! `openai.chat`, route suffix `opencode/v1`), persists route ownership metadata privately
//! (`0600`), acknowledges the first-request witness (`witness.next` -> `witness.ack`), and
//! returns `base_url = http://127.0.0.1:<modelPort>/a/<routeToken>/opencode/v1` to inject as
//! `NEXUS_PROXY_OPENCODE_BASE_URL` while keeping native OpenCode credentials untouched.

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

/// All OpenCode providers routed through `@egregore/nexus-proxy` when an account is attached.
pub const OPENCODE_PROXY_PROVIDERS_ALL: &str = "openai,opencode,opencode-go,zai-coding-plan,zai";

/// OpenCode providers routed through `@egregore/nexus-proxy` when NO Nexus account is attached.
/// Provider `"opencode"` is excluded so free OpenCode models run directly from the genuine
/// OpenCode binary without proxy TLS termination, while every other provider keeps the proxy.
pub const OPENCODE_PROXY_PROVIDERS_UNATTACHED: &str = "openai,opencode-go,zai-coding-plan,zai";

/// Return the `NEXUS_PROXY_OPENCODE_PROVIDERS` list for a headed OpenCode session based on
/// whether a Nexus account is attached.
pub fn providers_env_for_account(has_attached_account: bool) -> &'static str {
    if has_attached_account {
        OPENCODE_PROXY_PROVIDERS_ALL
    } else {
        OPENCODE_PROXY_PROVIDERS_UNATTACHED
    }
}

/// Explicit opt-in flag for routing headed OpenCode launches through `@egregore/nexus-proxy`.
pub fn proxy_opencode_enabled() -> bool {
    std::env::var("NEXUS_PROXY_OPENCODE_ENABLED")
        .ok()
        .as_deref()
        == Some("1")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PersistedOpenCodeProxyRoute {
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
            "Nexus home directory is not configured for OpenCode proxy route persistence.",
        ));
    }
    let key = sha256_hex(session_id.as_bytes());
    Ok(Path::new(trimmed)
        .join("runtime")
        .join("opencode-proxy-routes")
        .join(format!("{key}.json")))
}

fn save_route_record(
    path: &Path,
    record: &PersistedOpenCodeProxyRoute,
) -> Result<(), ContractError> {
    let parent = path.parent().ok_or_else(|| {
        refusal(
            "proxy_unavailable",
            "OpenCode proxy route persistence path has no parent directory.",
        )
    })?;
    std::fs::create_dir_all(parent).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not create OpenCode proxy route state directory: {err}"),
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
            &format!("could not serialize OpenCode proxy route record: {err}"),
        )
    })?;
    let tmp = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("route"),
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
                    &format!("could not write temporary OpenCode proxy route record: {err}"),
                )
            })?;
        file.write_all(&bytes).map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the write error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not flush temporary OpenCode proxy route record: {err}"),
            )
        })?;
        file.sync_all().map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the sync error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not sync temporary OpenCode proxy route record: {err}"),
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, &bytes).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not write temporary OpenCode proxy route record: {err}"),
            )
        })?;
    }
    std::fs::rename(&tmp, path).map_err(|err| {
        // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the rename error.
        let _ = std::fs::remove_file(&tmp);
        refusal(
            "proxy_unavailable",
            &format!("could not persist OpenCode proxy route record: {err}"),
        )
    })?;
    Ok(())
}

fn load_route_record(path: &Path) -> Result<PersistedOpenCodeProxyRoute, ContractError> {
    let meta = std::fs::symlink_metadata(path).map_err(|_| {
        refusal(
            "proxy_unavailable",
            "No persisted OpenCode proxy route record exists for this session; cannot restore its lease.",
        )
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted OpenCode proxy route record is not a regular file.",
        ));
    }
    let bytes = std::fs::read(path).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not read persisted OpenCode proxy route record: {err}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("persisted OpenCode proxy route record is corrupt: {err}"),
        )
    })
}

fn remove_route_record(path: &Path) {
    if let Err(err) = std::fs::remove_file(path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.remove_record_failed",
                harness = "opencode",
                path = %path.display(),
                error = %err,
                "failed to remove OpenCode proxy route record"
            );
        }
    }
}

/// Active headed OpenCode proxy route handle owned by `PtySupervisor`.
pub struct OpenCodeProxyRoute {
    pub base_url: String,
    pub has_attached_account: bool,
    client: Arc<ControlClient>,
    instance_id: String,
    binding_id: String,
    ownership_revision: u64,
    record_path: PathBuf,
    bg_task: JoinHandle<()>,
}

impl OpenCodeProxyRoute {
    /// Explicitly retire the proxy route on teardown (stops background renewals and removes
    /// persisted state).
    pub async fn retire(self) -> Result<(), ControlClientError> {
        self.bg_task.abort();
        remove_route_record(&self.record_path);
        self.client
            .retire(
                &self.instance_id,
                &json!({
                    "bindingId": self.binding_id,
                    "ownershipRevision": self.ownership_revision,
                    "reason": "runtime_teardown",
                }),
            )
            .await
            .map(|_| ())
    }
}

impl Drop for OpenCodeProxyRoute {
    fn drop(&mut self) {
        self.bg_task.abort();
    }
}

fn new_route_token_hex() -> String {
    format!("{}{}", new_proxy_opaque_id(), new_proxy_opaque_id())
}

fn refusal(code: &str, message: &str) -> ContractError {
    ContractError {
        code: -32004,
        message: format!("{code}: {message}"),
    }
}

fn spawn_route_background_task(
    bg_client: Arc<ControlClient>,
    record_path: PathBuf,
    mut record: PersistedOpenCodeProxyRoute,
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
                                        harness = "opencode",
                                        session_id = %record.session_id,
                                        error = %err.message,
                                        "failed to persist OpenCode proxy witness record"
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
                            harness = "opencode",
                            session_id = %record.session_id,
                            binding_id = %record.binding_id,
                            consecutive_failures = consecutive_renew_failures,
                            error = %err_str,
                            "OpenCode proxy route lease renewal failed"
                        );
                        if err_str.contains("proxy_route_expired")
                            || err_str.contains("proxy_route_unknown")
                        {
                            let next_revision = record.ownership_revision.saturating_add(1);
                            let rebind_payload = json!({
                                "binding": {
                                    "bindingId": record.binding_id,
                                    "agentId": record.agent_id,
                                    "sessionId": record.session_id,
                                    "runtimeId": record.runtime_id,
                                    "incarnation": record.incarnation,
                                    "launchGeneration": record.launch_generation,
                                    "harness": "opencode",
                                    "accountRef": record.account_ref,
                                },
                                "routeToken": record.route_token,
                                "nativeInstanceDigest": record.native_instance_digest,
                                "priorCoreEpoch": record.core_epoch,
                                "ownershipRevision": next_revision,
                                "firstRequestWitnessId": record.first_request_witness_id,
                                "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
                            });
                            match bg_client.rebind(&record.instance_id, &rebind_payload).await {
                                Ok(_) => {
                                    consecutive_renew_failures = 0;
                                    record.ownership_revision = next_revision;
                                    if let Err(save_err) = save_route_record(&record_path, &record) {
                                        tracing::warn!(
                                            target: "nexus::proxy",
                                            event = "proxy.route.persist_failed",
                                            harness = "opencode",
                                            session_id = %record.session_id,
                                            error = %save_err.message,
                                            "failed to persist rebound OpenCode proxy route record"
                                        );
                                    }
                                    tracing::info!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebound",
                                        harness = "opencode",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        ownership_revision = next_revision,
                                        "rebound expired OpenCode proxy route"
                                    );
                                    next_renew = tokio::time::Instant::now()
                                        + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
                                    continue;
                                }
                                Err(rebind_err) => {
                                    tracing::warn!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebind_failed",
                                        harness = "opencode",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        error = %rebind_err,
                                        "OpenCode proxy route rebind recovery failed; retrying"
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
                                harness = "opencode",
                                session_id = %record.session_id,
                                binding_id = %record.binding_id,
                                consecutive_failures = consecutive_renew_failures,
                                error = %err_str,
                                "OpenCode proxy route lease renewal failed more than 2 consecutive times"
                            );
                        }
                        next_renew = tokio::time::Instant::now() + Duration::from_secs(2);
                    }
                }
            }
        }
    })
}

/// Prepare an authenticated headed-OpenCode proxy route on the registered `@egregore/nexus-proxy`.
///
/// Fails closed with `proxy_not_installed` or `proxy_unavailable` — never silently falls back to
/// direct upstream traffic.
pub async fn prepare_opencode_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<OpenCodeProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let proxy_slot =
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, agent_id).await;
    let ready = resolve_ready_control_for(state, proxy_slot)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::OpenaiChat) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.chat for headed OpenCode.",
        ));
    }

    let client = Arc::new(ready.client);
    let instance_id = ready.instance_id;
    let binding_id = new_proxy_opaque_id();
    let route_token = new_route_token_hex();
    let native_digest = sha256_hex(session_id.as_bytes());
    let now_ms = system_clock_ms();
    let account_ref =
        crate::daemon::account_launch::lookup_account_ref(&state.store, agent_id, "opencode")
            .await;
    let has_attached_account = account_ref.is_some();
    if !has_attached_account {
        tracing::info!(
            target: "nexus::proxy",
            event = "proxy.route.opencode_direct_unattached",
            harness = "opencode",
            agent_id = %agent_id,
            session_id = %session_id,
            "OpenCode provider 'opencode' routes directly, without the proxy while no Nexus account is attached (no per-request usage, no stop at the proxy)"
        );
    }

    let mut launch_payload = json!({
        "binding": {
            "bindingId": binding_id,
            "agentId": agent_id,
            "sessionId": session_id,
            "runtimeId": runtime_id,
            "incarnation": 1,
            "launchGeneration": 1,
            "harness": "opencode",
            "accountRef": account_ref,
        },
        "routeToken": route_token,
        "protocol": "openai.chat",
        "routeSuffix": "opencode/v1",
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
        "http://127.0.0.1:{}/a/{}/opencode/v1",
        ready.model_port, route_token
    );
    let record = PersistedOpenCodeProxyRoute {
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
    state.record_session_proxy_slot(&nexus_contracts::SessionId(session_id.to_owned()), proxy_slot);

    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);

    Ok(OpenCodeProxyRoute {
        base_url,
        has_attached_account,
        client,
        instance_id,
        binding_id,
        ownership_revision: 1,
        record_path,
        bg_task,
    })
}

/// Rebind an active OpenCode proxy route after a supervised `nexus-proxy` child restart.
pub async fn rebind_opencode_proxy_route_on_restart(
    state: &AppState,
    session_id: &str,
) -> Result<OpenCodeProxyRoute, ContractError> {
    rebind_opencode_route_inner(state, session_id, None).await
}

/// Rebind an active OpenCode proxy route using an already-verified [`SharedReadyProxyControl`].
pub async fn rebind_opencode_proxy_route_with_ready(
    state: &AppState,
    session_id: &str,
    ready: &SharedReadyProxyControl,
) -> Result<OpenCodeProxyRoute, ContractError> {
    rebind_opencode_route_inner(state, session_id, Some(ready)).await
}

async fn rebind_opencode_route_inner(
    state: &AppState,
    session_id: &str,
    preverified_ready: Option<&SharedReadyProxyControl>,
) -> Result<OpenCodeProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let mut record = load_route_record(&record_path)?;
    let ready: SharedReadyProxyControl = match preverified_ready {
        Some(existing) => existing.clone(),
        None => resolve_ready_control_for(state, record.proxy_slot)
            .await
            .map_err(|err| refusal(err.code.as_str(), &err.message))?
            .into(),
    };
    if !ready.protocols.contains(&ProxyProtocol::OpenaiChat) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.chat for OpenCode.",
        ));
    }
    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        record.proxy_slot,
    );
    if record.session_id != session_id {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted OpenCode proxy route ownership does not match session.",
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
            "harness": "opencode",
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
        .map_err(|err| refusal("proxy_unavailable", &format!("proxy rebind failed: {err}")))?;
    record.instance_id = ready.instance_id.clone();
    record.core_epoch = client.core_epoch();
    record.ownership_revision = next_revision;
    if let Some(witness_id) = reply
        .get("firstRequestWitnessId")
        .and_then(|v| v.as_str())
    {
        record.first_request_witness_id = Some(witness_id.to_owned());
    }
    save_route_record(&record_path, &record)?;
    let has_attached_account = record.account_ref.is_some();
    let base_url = record.base_url.clone();
    let instance_id = record.instance_id.clone();
    let binding_id = record.binding_id.clone();
    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);
    Ok(OpenCodeProxyRoute {
        base_url,
        has_attached_account,
        client,
        instance_id,
        binding_id,
        ownership_revision: next_revision,
        record_path,
        bg_task,
    })
}
