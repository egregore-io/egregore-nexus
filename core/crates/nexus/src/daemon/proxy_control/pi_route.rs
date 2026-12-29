//! Headed Pi (`pi`) live proxy route preparation, warm-restart lease restoration (`rebind`),
//! witness acknowledgement, isolated launch-local `PI_CODING_AGENT_DIR/models.json` generation,
//! and explicit refusals (`T-1309`).
//!
//! When proxy routing is opted in for headed Pi (`NEXUS_PROXY_PI_ENABLED=1`), Core verifies the
//! registered `@egregore/nexus-proxy` plugin, refuses clearly with `proxy_not_installed` or
//! `proxy_unavailable` if absent/unhealthy (no silent direct fallback), reserves a per-session
//! Pi route via Control v1 (`launch` + `renew`, protocol `openai.chat`, route suffix `pi`),
//! creates an isolated launch-local `PI_CODING_AGENT_DIR` with `models.json` overriding `baseUrl`
//! for the closed supported provider set (symlinking native `auth.json` / `settings.json` /
//! `skills` / `sessions` without modifying `~/.pi/agent`), and returns `PI_CODING_AGENT_DIR` plus
//! standard `*_BASE_URL` env overrides.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::{ContractError, ProxyProtocol};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::task::JoinHandle;

use super::client::{system_clock_ms, ControlClient, ControlClientError};
use super::discovery::{resolve_ready_control_for, SharedReadyProxyControl};
use super::lifecycle::ProxySlot;
use crate::daemon::AppState;

const ROUTE_LEASE_MS: u64 = 60_000;
const ROUTE_RENEW_INTERVAL_SECS: u64 = 15;

/// Closed set of Pi provider IDs supported by `@egregore/nexus-proxy`.
pub const PI_PROXY_PROVIDER_IDS: &[&str] = &[
    "anthropic",
    "openai",
    "openai-codex",
    "openrouter",
    "zai",
    "deepseek",
    "xai",
    "minimax",
    "opencode",
    "opencode-go",
];

/// Explicit opt-in flag for routing headed Pi launches through `@egregore/nexus-proxy`.
pub fn proxy_pi_enabled() -> bool {
    std::env::var("NEXUS_PROXY_PI_ENABLED").ok().as_deref() == Some("1")
}

pub fn build_pi_proxy_env_overrides(base_url: &str, agent_dir: &Path) -> Vec<(String, String)> {
    let base = base_url.trim().trim_end_matches('/');
    vec![
        (
            "PI_CODING_AGENT_DIR".into(),
            agent_dir.to_string_lossy().into_owned(),
        ),
        ("NEXUS_PROXY_PI_BASE_URL".into(), base.to_string()),
        ("ANTHROPIC_BASE_URL".into(), format!("{base}/anthropic")),
        ("OPENAI_BASE_URL".into(), format!("{base}/openai")),
        ("OPENROUTER_BASE_URL".into(), format!("{base}/openrouter")),
    ]
}

fn resolve_source_pi_agent_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("PI_CODING_AGENT_DIR") {
        let p = PathBuf::from(dir);
        if p.is_absolute() {
            return Some(p);
        }
    }
    nexus_common::user_home_dir()
        .filter(|h| h.is_absolute())
        .map(|h| h.join(".pi").join("agent"))
}

fn pi_agent_dir_path(nexus_home: &str, session_id: &str) -> Result<PathBuf, ContractError> {
    let trimmed = nexus_home.trim();
    if trimmed.is_empty() {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus home directory is not configured for Pi proxy agent directory.",
        ));
    }
    let key = sha256_hex(session_id.as_bytes());
    Ok(Path::new(trimmed)
        .join("runtime")
        .join("pi-proxy-homes")
        .join(key))
}

/// Write an isolated launch-local `PI_CODING_AGENT_DIR` with `models.json` pointing every closed
/// supported provider at `{proxy_base_url}/{provider_id}`. Preserves user entries on supported
/// providers, leaves `source_dir` untouched, and fails closed with `proxy_route_unenforceable` if
/// `source_dir/models.json` defines an unsupported custom provider.
pub fn write_pi_proxy_agent_dir(
    source_dir: Option<&Path>,
    agent_dir: &Path,
    proxy_base_url: &str,
) -> Result<(), ContractError> {
    let base = proxy_base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err(refusal(
            "proxy_route_unenforceable",
            "empty Pi proxy base URL.",
        ));
    }
    std::fs::create_dir_all(agent_dir).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not create Pi proxy agent dir: {err}"),
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // SAFE-IGNORE: best-effort directory mode tightening; files below use explicit 0o600 mode.
        let _ = std::fs::set_permissions(agent_dir, std::fs::Permissions::from_mode(0o700));
    }

    // Symlink native Pi state (auth.json, settings.json, skills, sessions, etc.) read-through
    // without touching ~/.pi/agent.
    if let Some(src) = source_dir.filter(|d| d.is_dir()) {
        #[cfg(unix)]
        for name in [
            "auth.json",
            "settings.json",
            "sessions",
            "skills",
            "extensions",
            "prompts",
            "themes",
            "keybindings.json",
        ] {
            let src_entry = src.join(name);
            let dst_entry = agent_dir.join(name);
            if src_entry.exists() && !dst_entry.exists() {
                if let Err(err) = std::os::unix::fs::symlink(&src_entry, &dst_entry) {
                    if err.kind() != std::io::ErrorKind::AlreadyExists {
                        tracing::warn!(
                            target: "nexus::proxy",
                            event = "proxy.pi.symlink_failed",
                            src = %src_entry.display(),
                            dst = %dst_entry.display(),
                            error = %err,
                            "failed to symlink native Pi state entry into proxy agent dir"
                        );
                    }
                }
            }
        }
    }

    // Merge optional existing models.json (closed provider set only) + closed built-in overrides.
    let mut root_obj = Map::new();
    let mut providers_obj = Map::new();
    if let Some(src_models) = source_dir
        .map(|d| d.join("models.json"))
        .filter(|p| p.is_file())
    {
        let raw = std::fs::read_to_string(&src_models).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not read source Pi models.json: {err}"),
            )
        })?;
        let parsed: Value = serde_json::from_str(&raw).map_err(|err| {
            refusal(
                "proxy_route_unenforceable",
                &format!("could not parse source Pi models.json: {err}"),
            )
        })?;
        let Some(obj) = parsed.as_object() else {
            return Err(refusal(
                "proxy_route_unenforceable",
                "source Pi models.json must be a JSON object.",
            ));
        };
        for (k, v) in obj {
            if k != "providers" {
                root_obj.insert(k.clone(), v.clone());
            }
        }
        if let Some(src_providers) = obj.get("providers").and_then(Value::as_object) {
            for (pid, pval) in src_providers {
                if !PI_PROXY_PROVIDER_IDS.contains(&pid.as_str()) {
                    return Err(refusal(
                        "proxy_route_unenforceable",
                        &format!(
                            "Pi provider '{pid}' in models.json is not supported by Nexus Proxy"
                        ),
                    ));
                }
                let mut entry = pval.as_object().cloned().unwrap_or_default();
                entry.insert("baseUrl".into(), Value::String(format!("{base}/{pid}")));
                providers_obj.insert(pid.clone(), Value::Object(entry));
            }
        }
    }

    for &pid in PI_PROXY_PROVIDER_IDS {
        let entry = providers_obj
            .entry(pid.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(map) = entry.as_object_mut() {
            map.insert("baseUrl".into(), Value::String(format!("{base}/{pid}")));
        }
    }
    root_obj.insert("providers".into(), Value::Object(providers_obj));

    let rendered = serde_json::to_vec_pretty(&Value::Object(root_obj)).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not serialize Pi proxy models.json: {err}"),
        )
    })?;
    let models_path = agent_dir.join("models.json");
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&models_path)
            .map_err(|err| {
                refusal(
                    "proxy_unavailable",
                    &format!("could not write Pi proxy models.json: {err}"),
                )
            })?;
        f.write_all(&rendered).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not flush Pi proxy models.json: {err}"),
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&models_path, &rendered).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not write Pi proxy models.json: {err}"),
            )
        })?;
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PersistedPiProxyRoute {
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
    agent_dir: PathBuf,
}

fn route_record_path(nexus_home: &str, session_id: &str) -> Result<PathBuf, ContractError> {
    let trimmed = nexus_home.trim();
    if trimmed.is_empty() {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus home directory is not configured for Pi proxy route persistence.",
        ));
    }
    let key = sha256_hex(session_id.as_bytes());
    Ok(Path::new(trimmed)
        .join("runtime")
        .join("pi-proxy-routes")
        .join(format!("{key}.json")))
}

fn save_route_record(path: &Path, record: &PersistedPiProxyRoute) -> Result<(), ContractError> {
    let parent = path.parent().ok_or_else(|| {
        refusal(
            "proxy_unavailable",
            "Pi proxy route persistence path has no parent directory.",
        )
    })?;
    std::fs::create_dir_all(parent).map_err(|err| {
        refusal(
            "proxy_unavailable",
            &format!("could not create Pi proxy route state directory: {err}"),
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
            &format!("could not serialize Pi proxy route record: {err}"),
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
                    &format!("could not write temporary Pi proxy route record: {err}"),
                )
            })?;
        file.write_all(&bytes).map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the write error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not flush temporary Pi proxy route record: {err}"),
            )
        })?;
        file.sync_all().map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the sync error.
            let _ = std::fs::remove_file(&tmp);
            refusal(
                "proxy_unavailable",
                &format!("could not sync temporary Pi proxy route record: {err}"),
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&tmp, &bytes).map_err(|err| {
            refusal(
                "proxy_unavailable",
                &format!("could not write temporary Pi proxy route record: {err}"),
            )
        })?;
    }
    std::fs::rename(&tmp, path).map_err(|err| {
        // SAFE-IGNORE: best-effort cleanup of temp file while already propagating the rename error.
        let _ = std::fs::remove_file(&tmp);
        refusal(
            "proxy_unavailable",
            &format!("could not persist Pi proxy route record: {err}"),
        )
    })?;
    Ok(())
}

fn load_route_record(path: &Path) -> Result<PersistedPiProxyRoute, ContractError> {
    let bytes = std::fs::read(path).map_err(|err| {
        refusal(
            "proxy_route_unknown",
            &format!("could not read persisted Pi proxy route record: {err}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|err| {
        refusal(
            "proxy_protocol_invalid",
            &format!("corrupted persisted Pi proxy route record: {err}"),
        )
    })
}

fn remove_route_record(path: &Path) {
    if let Err(err) = std::fs::remove_file(path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(
                target: "nexus::proxy",
                event = "proxy.route.remove_record_failed",
                harness = "pi",
                path = %path.display(),
                error = %err,
                "failed to remove Pi proxy route record"
            );
        }
    }
}

/// Active headed Pi proxy route handle owned by `PtySupervisor`.
pub struct PiProxyRoute {
    pub base_url: String,
    pub agent_dir: PathBuf,
    client: Arc<ControlClient>,
    instance_id: String,
    binding_id: String,
    ownership_revision: u64,
    record_path: PathBuf,
    bg_task: JoinHandle<()>,
}

impl PiProxyRoute {
    pub fn env_overrides(&self) -> Vec<(String, String)> {
        build_pi_proxy_env_overrides(&self.base_url, &self.agent_dir)
    }

    /// Explicitly retire the proxy route on teardown (stops background renewals and removes
    /// persisted state + launch-local Pi agent directory).
    pub async fn retire(self) -> Result<(), ControlClientError> {
        self.bg_task.abort();
        remove_route_record(&self.record_path);
        // SAFE-IGNORE: best-effort teardown of launch-local Pi agent directory.
        let _ = std::fs::remove_dir_all(&self.agent_dir);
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

impl Drop for PiProxyRoute {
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
    mut record: PersistedPiProxyRoute,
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
                                if let Err(error) = save_route_record(&record_path, &record) {
                                    tracing::warn!(
                                        event = "daemon.ipc.error",
                                        path = %record_path.display(),
                                        %error,
                                        "failed to persist proxy route witness record"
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
                            harness = "pi",
                            session_id = %record.session_id,
                            binding_id = %record.binding_id,
                            consecutive_failures = consecutive_renew_failures,
                            error = %err_str,
                            "Pi proxy route lease renewal failed"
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
                                    "harness": "pi",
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
                                    if let Err(save_err) = save_route_record(&record_path, &record)
                                    {
                                        tracing::warn!(
                                            target: "nexus::proxy",
                                            event = "proxy.route.persist_failed",
                                            harness = "pi",
                                            session_id = %record.session_id,
                                            error = %save_err.message,
                                            "failed to persist rebound Pi proxy route record"
                                        );
                                    }
                                    tracing::info!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebound",
                                        harness = "pi",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        ownership_revision = next_revision,
                                        "rebound expired Pi proxy route"
                                    );
                                    next_renew = tokio::time::Instant::now()
                                        + Duration::from_secs(ROUTE_RENEW_INTERVAL_SECS);
                                    continue;
                                }
                                Err(rebind_err) => {
                                    tracing::warn!(
                                        target: "nexus::proxy",
                                        event = "proxy.route.rebind_failed",
                                        harness = "pi",
                                        session_id = %record.session_id,
                                        binding_id = %record.binding_id,
                                        error = %rebind_err,
                                        "Pi proxy route rebind recovery failed; retrying"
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
                                harness = "pi",
                                session_id = %record.session_id,
                                binding_id = %record.binding_id,
                                consecutive_failures = consecutive_renew_failures,
                                error = %err_str,
                                "Pi proxy route lease renewal failed more than 2 consecutive times"
                            );
                        }
                        next_renew = tokio::time::Instant::now() + Duration::from_secs(2);
                    }
                }
            }
        }
    })
}

/// Prepare an authenticated headed-Pi proxy route on the registered `@egregore/nexus-proxy`.
///
/// Fails closed with `proxy_not_installed`, `proxy_unavailable`, or `proxy_route_unenforceable` —
/// never silently falls back to direct upstream traffic.
pub async fn prepare_pi_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<PiProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let agent_dir = pi_agent_dir_path(state.nexus_home(), session_id)?;
    let proxy_slot =
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, agent_id).await;
    let ready = resolve_ready_control_for(state, proxy_slot)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::OpenaiChat) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.chat for headed Pi.",
        ));
    }

    let client = Arc::new(ready.client);
    let instance_id = ready.instance_id;
    let binding_id = new_proxy_opaque_id();
    let route_token = new_route_token_hex();
    let native_digest = sha256_hex(session_id.as_bytes());
    let now_ms = system_clock_ms();

    let base_url = format!("http://127.0.0.1:{}/a/{}/pi", ready.model_port, route_token);
    let source_dir = resolve_source_pi_agent_dir();
    write_pi_proxy_agent_dir(source_dir.as_deref(), &agent_dir, &base_url)?;
    let account_ref =
        crate::daemon::account_launch::lookup_account_ref(&state.store, agent_id, "pi").await;

    let mut launch_payload = json!({
        "binding": {
            "bindingId": binding_id,
            "agentId": agent_id,
            "sessionId": session_id,
            "runtimeId": runtime_id,
            "incarnation": 1,
            "launchGeneration": 1,
            "harness": "pi",
            "accountRef": account_ref,
        },
        "routeToken": route_token,
        "protocol": "openai.chat",
        "routeSuffix": "pi",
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
        .map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp Pi agent dir while propagating launch error.
            let _ = std::fs::remove_dir_all(&agent_dir);
            refusal("proxy_unavailable", &format!("proxy launch failed: {err}"))
        })?;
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
        .map_err(|err| {
            // SAFE-IGNORE: best-effort cleanup of temp Pi agent dir while propagating renew error.
            let _ = std::fs::remove_dir_all(&agent_dir);
            refusal("proxy_unavailable", &format!("proxy renew failed: {err}"))
        })?;

    let record = PersistedPiProxyRoute {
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
        agent_dir: agent_dir.clone(),
    };
    save_route_record(&record_path, &record)?;
    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        proxy_slot,
    );

    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);

    Ok(PiProxyRoute {
        base_url,
        agent_dir,
        client,
        instance_id,
        binding_id,
        ownership_revision: 1,
        record_path,
        bg_task,
    })
}

/// Restore a live headed-Pi proxy route after a daemon warm restart via Control v1 `rebind`
/// (preserving the same route token already injected into the surviving Pi PTY).
/// Return whether a persisted Pi proxy route record exists for `session_id`.
pub fn has_persisted_pi_proxy_route(nexus_home: &str, session_id: &str) -> bool {
    route_record_path(nexus_home, session_id).is_ok_and(|path| path.is_file())
}

pub fn clear_persisted_pi_proxy_route(nexus_home: &str, session_id: &str) {
    if let Ok(path) = route_record_path(nexus_home, session_id) {
        // SAFE-IGNORE: best-effort cleanup of stale persisted route file.
        let _ = std::fs::remove_file(path);
    }
}

pub async fn restore_pi_proxy_route(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    runtime_id: &str,
) -> Result<PiProxyRoute, ContractError> {
    rebind_pi_route_inner(state, Some((agent_id, runtime_id)), session_id, None).await
}

/// Rebind an active Pi proxy route after a supervised `nexus-proxy` child restart.
pub async fn rebind_pi_proxy_route_on_restart(
    state: &AppState,
    session_id: &str,
) -> Result<PiProxyRoute, ContractError> {
    rebind_pi_route_inner(state, None, session_id, None).await
}

/// Rebind an active Pi proxy route using an already-verified [`SharedReadyProxyControl`].
pub async fn rebind_pi_proxy_route_with_ready(
    state: &AppState,
    session_id: &str,
    ready: &SharedReadyProxyControl,
) -> Result<PiProxyRoute, ContractError> {
    rebind_pi_route_inner(state, None, session_id, Some(ready)).await
}

async fn rebind_pi_route_inner(
    state: &AppState,
    expected_owner: Option<(&str, &str)>,
    session_id: &str,
    preverified_ready: Option<&SharedReadyProxyControl>,
) -> Result<PiProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let mut record = load_route_record(&record_path)?;
    let owner_mismatch = expected_owner.is_some_and(|(agent_id, runtime_id)| {
        record.agent_id != agent_id || record.runtime_id != runtime_id
    });
    if record.session_id != session_id || owner_mismatch {
        return Err(refusal(
            "proxy_binding_conflict",
            "persisted Pi proxy route ownership does not match the adopted session.",
        ));
    }

    let ready: SharedReadyProxyControl = match preverified_ready {
        Some(existing) => existing.clone(),
        None => resolve_ready_control_for(state, record.proxy_slot)
            .await
            .map_err(|err| refusal(err.code.as_str(), &err.message))?
            .into(),
    };
    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        record.proxy_slot,
    );
    if !ready.protocols.contains(&ProxyProtocol::OpenaiChat) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.chat for adopted Pi.",
        ));
    }

    if !record
        .base_url
        .starts_with(&format!("http://127.0.0.1:{}/", ready.model_port))
    {
        return Err(refusal(
            "proxy_port_changed",
            "Persisted Pi proxy route port does not match the active proxy model port.",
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
            "harness": "pi",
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
    if let Some(witness_id) = reply.get("firstRequestWitnessId").and_then(|v| v.as_str()) {
        record.first_request_witness_id = Some(witness_id.to_owned());
    }
    save_route_record(&record_path, &record)?;

    let base_url = record.base_url.clone();
    let agent_dir = record.agent_dir.clone();
    let instance_id = record.instance_id.clone();
    let binding_id = record.binding_id.clone();
    let bg_task = spawn_route_background_task(Arc::clone(&client), record_path.clone(), record);

    Ok(PiProxyRoute {
        base_url,
        agent_dir,
        client,
        instance_id,
        binding_id,
        ownership_revision: next_revision,
        record_path,
        bg_task,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pi_models_json_overrides_closed_providers_and_leaves_source_untouched() {
        let tmp = std::env::temp_dir().join(format!("t1309-pi-agent-dir-{}", std::process::id()));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        // SAFE-IGNORE: test scratch cleanup before/after tempdir assertions.
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&src).unwrap();
        let orig = r#"{"providers":{"anthropic":{"baseUrl":"https://api.anthropic.com","headers":{"x-test":"1"}}}}"#;
        std::fs::write(src.join("models.json"), orig).unwrap();
        std::fs::write(src.join("auth.json"), r#"{"anthropic":"keep-native"}"#).unwrap();

        write_pi_proxy_agent_dir(Some(&src), &dst, "http://127.0.0.1:41999/a/aaaa/pi").unwrap();

        let written: Value =
            serde_json::from_str(&std::fs::read_to_string(dst.join("models.json")).unwrap())
                .unwrap();
        assert_eq!(
            written["providers"]["anthropic"]["baseUrl"],
            "http://127.0.0.1:41999/a/aaaa/pi/anthropic"
        );
        assert_eq!(written["providers"]["anthropic"]["headers"]["x-test"], "1");
        assert_eq!(
            written["providers"]["openai-codex"]["baseUrl"],
            "http://127.0.0.1:41999/a/aaaa/pi/openai-codex"
        );
        assert_eq!(
            std::fs::read_to_string(src.join("models.json")).unwrap(),
            orig
        );
        // SAFE-IGNORE: test scratch cleanup before/after tempdir assertions.
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn pi_models_json_refuses_unsupported_custom_provider() {
        let tmp = std::env::temp_dir().join(format!("t1309-pi-bad-{}", std::process::id()));
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        // SAFE-IGNORE: test scratch cleanup before/after tempdir assertions.
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(
            src.join("models.json"),
            r#"{"providers":{"evil-custom":{"baseUrl":"https://evil.example/v1"}}}"#,
        )
        .unwrap();
        let err = write_pi_proxy_agent_dir(Some(&src), &dst, "http://127.0.0.1:41999/a/aaaa/pi")
            .unwrap_err();
        assert!(err.message.contains("proxy_route_unenforceable"), "{err:?}");
        // SAFE-IGNORE: test scratch cleanup before/after tempdir assertions.
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn env_overrides_include_pi_dir_and_base_urls() {
        let env = build_pi_proxy_env_overrides(
            "http://127.0.0.1:41999/a/abc/pi/",
            Path::new("/tmp/pi-home"),
        );
        assert!(env.contains(&("PI_CODING_AGENT_DIR".into(), "/tmp/pi-home".into())));
        assert!(env.contains(&(
            "ANTHROPIC_BASE_URL".into(),
            "http://127.0.0.1:41999/a/abc/pi/anthropic".into()
        )));
        assert!(env.contains(&(
            "OPENAI_BASE_URL".into(),
            "http://127.0.0.1:41999/a/abc/pi/openai".into()
        )));
    }
}
