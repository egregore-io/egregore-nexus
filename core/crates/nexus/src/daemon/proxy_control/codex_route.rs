//! Headed Codex live proxy route preparation, warm-restart lease restoration (`rebind`),
//! witness acknowledgement, and explicit refusals (`T-1305`).
//!
//! When proxy routing is opted in for headed Codex (`NEXUS_PROXY_CODEX_ENABLED=1`), Core
//! verifies the registered `@egregore/nexus-proxy` plugin, refuses clearly with
//! `proxy_not_installed` or `proxy_unavailable` if absent/unhealthy (no silent direct fallback),
//! reserves a per-session Codex route via Control v1 (`launch` + `renew`, protocol
//! `openai.responses`, route suffix `codex`), persists route ownership metadata privately
//! (`0600`), acknowledges the first-request witness (`witness.next` -> `witness.ack`), and
//! returns `base_url = http://127.0.0.1:<modelPort>/a/<routeToken>/codex/v1` for `-c
//! model_provider="nexus_proxy"` launch overrides.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::{ContractError, ProxyProtocol};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::task::JoinHandle;

use super::client::{system_clock_ms, ControlClient, ControlClientError};
use super::discovery::resolve_ready_control;
use crate::daemon::AppState;

const ROUTE_LEASE_MS: u64 = 60_000;
const ROUTE_RENEW_INTERVAL_SECS: u64 = 15;

/// Explicit opt-in flag for routing headed Codex launches through `@egregore/nexus-proxy`.
pub fn proxy_codex_enabled() -> bool {
    std::env::var("NEXUS_PROXY_CODEX_ENABLED")
        .ok()
        .as_deref()
        == Some("1")
}

/// Outcome of merging Codex proxy environment variables for a headless (`codex-acp`) launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexProxyEnvMode {
    /// Configured `MODEL_PROVIDER=nexus_proxy` and `CODEX_CONFIG.model_provider="nexus_proxy"`.
    NexusProxy,
    /// Preserved the rollout's pre-existing `model_provider` (e.g. `"openai"`) because Codex
    /// forbids switching a thread's `model_provider` on `thread/resume`. Still configures
    /// `OPENAI_BASE_URL` and `CODEX_CONFIG.openai_base_url` for API-key traffic.
    LegacyProviderPinned { recorded_provider: String },
}

/// Inspect the Codex rollout file for `native_thread_id` across `CODEX_HOME` (from `env` or
/// process environment) and `$HOME/.codex`, returning its recorded `session_meta.model_provider`.
pub fn detect_codex_rollout_model_provider(
    env: &[(String, String)],
    native_thread_id: &str,
) -> Option<String> {
    let trimmed_tid = native_thread_id.trim();
    if trimmed_tid.is_empty() {
        return None;
    }
    let mut homes: Vec<PathBuf> = Vec::new();
    let mut push_unique = |raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if !homes.contains(&p) {
                homes.push(p);
            }
        }
    };
    if let Some((_, val)) = env.iter().rev().find(|(k, _)| k == "CODEX_HOME") {
        push_unique(val);
    }
    if let Ok(val) = std::env::var("CODEX_HOME") {
        push_unique(&val);
    }
    if let Some((_, val)) = env.iter().rev().find(|(k, _)| k == "HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed).join(".codex");
            if !homes.contains(&p) {
                homes.push(p);
            }
        }
    }
    if let Ok(val) = std::env::var("HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed).join(".codex");
            if !homes.contains(&p) {
                homes.push(p);
            }
        }
    }
    for home in homes {
        if let Some(rollout_path) =
            nexus_harness_codex::rollout_trim::find_codex_rollout_path(&home, trimmed_tid)
        {
            if let Some(provider) =
                nexus_harness_codex::rollout_trim::rollout_session_meta_model_provider(
                    &rollout_path,
                )
            {
                return Some(provider);
            }
        }
    }
    None
}

/// Merge `model_provider = "nexus_proxy"`, `model_providers.nexus_proxy`, `MODEL_PROVIDER`, and
/// `OPENAI_BASE_URL` into `env` for headless Codex (`codex-acp`) launches (`T-1602`, `T-1709`).
///
/// Under ChatGPT OAuth login, Codex ignores `OPENAI_BASE_URL` alone unless `model_provider` points
/// to a custom provider with `wire_api = "responses"`, `requires_openai_auth = true`, and
/// `supports_websockets = false`. `codex-acp` reads `MODEL_PROVIDER` (ignoring
/// `CODEX_CONFIG.model_provider` in `getModelProvider()` / `getResumeModelProvider()`), so
/// `MODEL_PROVIDER=nexus_proxy` must also be set for both `session/new` and `session/resume`.
/// Preserves all existing `CODEX_CONFIG` keys (such as `developer_instructions`, `mcp_servers`,
/// `hooks`, and `model`).
pub fn merge_codex_proxy_config_env(
    env: &mut Vec<(String, String)>,
    base_url: &str,
) -> Result<(), String> {
    merge_codex_proxy_config_env_for_resume(env, base_url, None).map(|_| ())
}

/// Resume-aware variant of [`merge_codex_proxy_config_env`].
///
/// Codex forbids changing a thread's `model_provider` on `thread/resume` (e.g. `"openai"` ->
/// `"nexus_proxy"`). When `recorded_provider` is `Some(p)` with `p != "nexus_proxy"`, keeps
/// `MODEL_PROVIDER=p` so resume does not fail while still setting `OPENAI_BASE_URL` and
/// `CODEX_CONFIG.openai_base_url` (which routes API-key threads through the proxy).
pub fn merge_codex_proxy_config_env_for_resume(
    env: &mut Vec<(String, String)>,
    base_url: &str,
    recorded_provider: Option<&str>,
) -> Result<CodexProxyEnvMode, String> {
    let trimmed = base_url.trim();
    if !trimmed.starts_with("http://127.0.0.1:")
        || trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f)
        || !trimmed.contains("/codex/v1")
    {
        return Err(
            "invalid Codex proxy base_url: expected loopback http://127.0.0.1:<port>/.../codex/v1"
                .into(),
        );
    }
    let original = env
        .iter()
        .rev()
        .find(|(k, _)| k == "CODEX_CONFIG")
        .map(|(_, v)| v.clone());
    let mut config = match original {
        Some(raw) if !raw.trim().is_empty() => serde_json::from_str::<serde_json::Value>(&raw)
            .map_err(|_| "invalid CODEX_CONFIG JSON".to_string())?,
        _ => json!({}),
    };
    let obj = config
        .as_object_mut()
        .ok_or_else(|| "CODEX_CONFIG must be a JSON object".to_string())?;

    if let Some(legacy) = recorded_provider
        .map(str::trim)
        .filter(|p| !p.is_empty() && *p != "nexus_proxy")
    {
        // T-1751: Do NOT point a legacy `openai` provider (which uses WebSockets) at nexus-proxy,
        // or requests fail with `proxy_protocol_invalid`. Preserve direct upstream routing.
        obj.remove("openai_base_url");
        env.retain(|(k, _)| {
            k != "CODEX_CONFIG" && k != "OPENAI_BASE_URL" && k != "MODEL_PROVIDER"
        });
        if !obj.is_empty() {
            env.push(("CODEX_CONFIG".into(), config.to_string()));
        }
        env.push(("MODEL_PROVIDER".into(), legacy.to_string()));
        return Ok(CodexProxyEnvMode::LegacyProviderPinned {
            recorded_provider: legacy.to_string(),
        });
    }

    obj.insert("model_provider".into(), json!("nexus_proxy"));
    let providers = obj
        .entry("model_providers".to_string())
        .or_insert_with(|| json!({}));
    if !providers.is_object() {
        *providers = json!({});
    }
    providers.as_object_mut().unwrap().insert(
        "nexus_proxy".into(),
        json!({
            "name": "Nexus Proxy",
            "base_url": trimmed,
            "wire_api": "responses",
            "requires_openai_auth": true,
            "supports_websockets": false,
        }),
    );
    env.retain(|(k, _)| k != "CODEX_CONFIG" && k != "OPENAI_BASE_URL" && k != "MODEL_PROVIDER");
    env.push(("CODEX_CONFIG".into(), config.to_string()));
    env.push(("OPENAI_BASE_URL".into(), trimmed.to_string()));
    env.push(("MODEL_PROVIDER".into(), "nexus_proxy".into()));
    Ok(CodexProxyEnvMode::NexusProxy)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PersistedCodexProxyRoute {
    instance_id: String,
    binding_id: String,
    agent_id: String,
    session_id: String,
    runtime_id: String,
    incarnation: u64,
    launch_generation: u64,
    #[serde(default)]
    account_ref: Option<String>,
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
            "Nexus home directory is not configured for Codex proxy route persistence.",
        ));
    }
    let key = sha256_hex(session_id.as_bytes());
    Ok(Path::new(trimmed)
        .join("runtime")
        .join("codex-proxy-routes")
        .join(format!("{key}.json")))
}

fn save_route_record(path: &Path, record: &PersistedCodexProxyRoute) -> Result<(), ContractError> {
    let parent = path.parent().ok_or_else(|| {
        refusal(
            "proxy_unavailable",
            "Codex proxy route persistence path has no parent directory.",
        )
    })?;
    std::fs::create_dir_all(parent).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not create Codex proxy route state directory: {err}"),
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
            &format!("could not serialize Codex proxy route record: {err}"),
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
                    &format!("could not write temporary Codex proxy route record: {err}"),
                )
            })?;
        file.write_all(&bytes).map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the write error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not flush temporary Codex proxy route record: {err}"),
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
                &format!("could not write temporary Codex proxy route record: {err}"),
            )
        })?;
    }
    std::fs::rename(&tmp, path).map_err(|err| {
        // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the rename error.
        let _ = std::fs::remove_file(&tmp);
        refusal(
            "proxy_unavailable",
            &format!("could not commit Codex proxy route record: {err}"),
        )
    })?;
    Ok(())
}

fn load_route_record(path: &Path) -> Result<PersistedCodexProxyRoute, ContractError> {
    let meta = std::fs::symlink_metadata(path).map_err(|_| {
        refusal(
            "proxy_unavailable",
            "No persisted Codex proxy route record exists for this session; cannot restore its lease.",
        )
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted Codex proxy route record is not a regular file.",
        ));
    }
    let bytes = std::fs::read(path).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not read persisted Codex proxy route record: {err}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("persisted Codex proxy route record is corrupt: {err}"),
        )
    })
}

fn remove_route_record(path: &Path) {
    if let Err(err) = std::fs::remove_file(path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.remove_record_failed",
                harness = "codex",
                path = %path.display(),
                error = %err,
                "failed to remove Codex proxy route record"
            );
        }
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

/// Active per-session headed Codex proxy route.
pub struct CodexProxyRoute {
    pub base_url: String,
    pub binding_id: String,
    pub instance_id: String,
    ownership_revision: u64,
    record_path: PathBuf,
    client: Arc<ControlClient>,
    bg_task: JoinHandle<()>,
}

impl CodexProxyRoute {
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
                        harness = "codex",
                        binding_id = %binding_id,
                        error = %err,
                        "background Codex proxy route retirement failed"
                    );
                }
            });
        }
    }
}

impl Drop for CodexProxyRoute {
    fn drop(&mut self) {
        self.bg_task.abort();
    }
}

fn spawn_route_background_task(
    bg_client: Arc<ControlClient>,
    record_path: PathBuf,
    mut record: PersistedCodexProxyRoute,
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
                                        harness = "codex",
                                        session_id = %record.session_id,
                                        error = %err.message,
                                        "failed to persist Codex proxy witness record"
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
                            harness = "codex",
                            session_id = %record.session_id,
                            binding_id = %record.binding_id,
                            consecutive_failures = consecutive_renew_failures,
                            error = %err_str,
                            "Codex proxy route lease renewal failed"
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
                                    "harness": "codex",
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
                                            harness = "codex",
                                            session_id = %record.session_id,
                                            error = %save_err.message,
                                            "failed to persist rebound Codex proxy route record"
                                        );
                                    }
                                    tracing::info!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebound",
                                        harness = "codex",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        ownership_revision = next_revision,
                                        "rebound expired Codex proxy route"
                                    );
                                    next_renew = tokio::time::Instant::now()
                                        + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
                                    continue;
                                }
                                Err(rebind_err) => {
                                    tracing::warn!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebind_failed",
                                        harness = "codex",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        error = %rebind_err,
                                        "Codex proxy route rebind recovery failed; retrying"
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
                                harness = "codex",
                                session_id = %record.session_id,
                                binding_id = %record.binding_id,
                                consecutive_failures = consecutive_renew_failures,
                                error = %err_str,
                                "Codex proxy route lease renewal failed more than 2 consecutive times"
                            );
                        }
                        next_renew = tokio::time::Instant::now() + Duration::from_secs(2);
                    }
                }
            }
        }
    })
}

/// Prepare an authenticated headed-Codex proxy route on the registered `@egregore/nexus-proxy`.
///
/// Fails closed with `proxy_not_installed` or `proxy_unavailable` — never silently falls back to
/// direct upstream traffic.
pub async fn prepare_codex_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<CodexProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let ready = resolve_ready_control(state)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::OpenaiResponses) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.responses for headed Codex.",
        ));
    }

    let client = Arc::new(ready.client);
    let instance_id = ready.instance_id;
    let binding_id = new_proxy_opaque_id();
    let route_token = new_route_token_hex();
    let native_digest = sha256_hex(session_id.as_bytes());
    let now_ms = system_clock_ms();
    let account_ref =
        crate::daemon::account_launch::lookup_account_ref(&state.store, agent_id, "codex").await;

    let mut launch_payload = json!({
        "binding": {
            "bindingId": binding_id,
            "agentId": agent_id,
            "sessionId": session_id,
            "runtimeId": runtime_id,
            "incarnation": 1,
            "launchGeneration": 1,
            "harness": "codex",
            "accountRef": account_ref,
        },
        "routeToken": route_token,
        "protocol": "openai.responses",
        "routeSuffix": "codex/v1",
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
        "http://127.0.0.1:{}/a/{}/codex/v1",
        ready.model_port, route_token
    );
    let record = PersistedCodexProxyRoute {
        instance_id: instance_id.clone(),
        binding_id: binding_id.clone(),
        agent_id: agent_id.to_owned(),
        session_id: session_id.to_owned(),
        runtime_id: runtime_id.to_owned(),
        incarnation: 1,
        launch_generation: 1,
        account_ref,
        route_token,
        native_instance_digest: native_digest,
        core_epoch: client.core_epoch(),
        ownership_revision: 1,
        first_request_witness_id: None,
        base_url: base_url.clone(),
    };
    save_route_record(&record_path, &record)?;

    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);

    Ok(CodexProxyRoute {
        base_url,
        binding_id,
        instance_id,
        ownership_revision: 1,
        record_path,
        client,
        bg_task,
    })
}

/// Return whether a persisted Codex proxy route record exists for `session_id`.
pub fn has_persisted_codex_proxy_route(nexus_home: &str, session_id: &str) -> bool {
    route_record_path(nexus_home, session_id).is_ok_and(|path| path.is_file())
}

pub fn clear_persisted_codex_proxy_route(nexus_home: &str, session_id: &str) {
    if let Ok(path) = route_record_path(nexus_home, session_id) {
        // SAFE-IGNORE: best-effort cleanup of stale persisted route file.
        let _ = std::fs::remove_file(path);
    }
}

/// Restore and renew a persisted headed-Codex proxy route after a daemon restart when adopting a
/// surviving mux/app-server child. Allows a new supervised proxy `instanceId` while enforcing exact
/// session and owner (`agent_id`, `runtime_id`) matching.
pub async fn restore_codex_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<CodexProxyRoute, ContractError> {
    rebind_codex_route_inner(state, Some((agent_id, runtime_id)), session_id).await
}

/// Rebind an active Codex proxy route after a supervised `nexus-proxy` child restart.
pub async fn rebind_codex_proxy_route_on_restart(
    state: &AppState,
    session_id: &str,
) -> Result<CodexProxyRoute, ContractError> {
    rebind_codex_route_inner(state, None, session_id).await
}

async fn rebind_codex_route_inner(
    state: &AppState,
    expected_owner: Option<(&str, &str)>,
    session_id: &str,
) -> Result<CodexProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let ready = resolve_ready_control(state)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::OpenaiResponses) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.responses for Codex.",
        ));
    }

    let mut record = load_route_record(&record_path)?;
    let owner_mismatch = expected_owner.is_some_and(|(agent_id, runtime_id)| {
        record.agent_id != agent_id || record.runtime_id != runtime_id
    });
    if record.session_id != session_id || owner_mismatch {
        return Err(refusal(
            "proxy_unavailable",
            "Persisted Codex proxy route ownership does not match session.",
        ));
    }

    if !record
        .base_url
        .starts_with(&format!("http://127.0.0.1:{}/", ready.model_port))
    {
        return Err(refusal(
            "proxy_port_changed",
            "Persisted Codex proxy route port does not match the active proxy model port.",
        ));
    }

    let client = Arc::new(ready.client);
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
            "harness": "codex",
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
                &format!("proxy rebind failed for Codex session: {err}"),
            )
        })?;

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

    let base_url = record.base_url.clone();
    let binding_id = record.binding_id.clone();
    let instance_id = record.instance_id.clone();
    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);

    Ok(CodexProxyRoute {
        base_url,
        binding_id,
        instance_id,
        ownership_revision: next_revision,
        record_path,
        client,
        bg_task,
    })
}
