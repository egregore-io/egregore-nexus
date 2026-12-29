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

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use nexus_common::{new_proxy_opaque_id, sha256_hex};
use nexus_contracts::{ContractError, ProxyProtocol};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::task::JoinHandle;

use super::client::{system_clock_ms, ControlClient, ControlClientError};
use super::discovery::{resolve_ready_control, resolve_ready_control_for, SharedReadyProxyControl};
use super::lifecycle::ProxySlot;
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
}

/// Resolve candidate host `CODEX_HOME` directories in priority order:
/// 1. Explicit persisted native store location from `codex_runtime_state.codex_home` (T-1864),
/// 2. `CODEX_HOME` in launch `env`,
/// 3. `NEXUS_ACCOUNTS_HOST_HOME/.codex`,
/// 4. Process `CODEX_HOME`,
/// 5. `HOME/.codex` from launch `env` and process env.
pub fn candidate_codex_homes(
    env: &[(String, String)],
    stored_codex_home: Option<&Path>,
) -> Vec<PathBuf> {
    let mut homes: Vec<PathBuf> = Vec::new();
    let mut push_unique_path = |p: PathBuf| {
        if !p.as_os_str().is_empty() && !homes.contains(&p) {
            homes.push(p);
        }
    };
    if let Some(stored) = stored_codex_home {
        if !stored.as_os_str().is_empty() {
            push_unique_path(stored.to_path_buf());
        }
    }
    if let Some((_, val)) = env.iter().rev().find(|(k, _)| k == "CODEX_HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            push_unique_path(PathBuf::from(trimmed));
        }
    }
    if let Ok(val) = std::env::var("NEXUS_ACCOUNTS_HOST_HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            push_unique_path(PathBuf::from(trimmed).join(".codex"));
        }
    }
    if let Ok(val) = std::env::var("CODEX_HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            push_unique_path(PathBuf::from(trimmed));
        }
    }
    if let Some((_, val)) = env.iter().rev().find(|(k, _)| k == "HOME") {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            push_unique_path(PathBuf::from(trimmed).join(".codex"));
        }
    }
    if let Some(home) = nexus_common::user_home_dir() {
        push_unique_path(home.join(".codex"));
    }
    homes
}

/// Resolve the owning `CODEX_HOME` store directory for `native_thread_id`, preferring an explicit
/// `stored_codex_home` or the candidate home that actually contains `rollout-*-<thread_id>.jsonl`.
pub fn resolve_codex_store_home_for_thread(
    env: &[(String, String)],
    stored_codex_home: Option<&Path>,
    native_thread_id: Option<&str>,
) -> Option<PathBuf> {
    let homes = candidate_codex_homes(env, stored_codex_home);
    if let Some(tid) = native_thread_id.map(str::trim).filter(|t| !t.is_empty()) {
        for home in &homes {
            if nexus_harness_codex::rollout_trim::find_codex_rollout_path(home, tid).is_some() {
                return Some(home.clone());
            }
        }
    }
    if let Some(stored) = stored_codex_home.filter(|p| !p.as_os_str().is_empty()) {
        return Some(stored.to_path_buf());
    }
    homes.into_iter().find(|h| h.is_dir())
}

/// Build an owner-only (`0o700`) proxy-isolated `CODEX_HOME` directory under `server_dir` so
/// proxied Codex runtimes (both headless ACP and headed app-server) NEVER read real host
/// `~/.codex/auth.json`, while symlinking shared non-auth state (`sessions`, `config.toml`,
/// `AGENTS.md`, `instructions.md`, `rules`, `skills`, `prompts`) and syncing `state_*.sqlite`
/// via WAL-safe SQLite online backup so Codex never backfills gigabytes of rollouts on startup
/// (T-1864).
pub async fn prepare_proxied_codex_home_for_session(
    server_dir: &Path,
    placeholder_api_key: &str,
    source_codex_home: Option<&Path>,
    target_thread_id: Option<&str>,
) -> Result<PathBuf, String> {
    prepare_proxied_codex_home_inner(
        server_dir,
        Some(placeholder_api_key),
        source_codex_home,
        target_thread_id,
    )
    .await
}

/// Reconcile `auth.json` inside an unattached pass-through `codex-home-proxied` directory.
///
/// - Never leaves a stale `nx_proxy_placeholder_*` file behind.
/// - On Unix, symlinks host `auth.json` when present and removes any dangling symlink or copied
///   file when the host has logged out.
/// - On non-Unix, atomically refreshes the copied `auth.json` when present and removes it when
///   the host has logged out so stale credentials never linger.
pub(crate) fn reconcile_unattached_auth_json(
    real_codex_home: Option<&Path>,
    auth_path: &Path,
) -> Result<(), String> {
    let src_auth = real_codex_home
        .filter(|real| auth_path.parent().is_none_or(|p| *real != p))
        .map(|real| real.join("auth.json"))
        .filter(|src| src.exists());

    let Some(src_auth) = src_auth else {
        if std::fs::symlink_metadata(auth_path).is_ok() {
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove stale auth.json in unattached proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        return Ok(());
    };

    #[cfg(unix)]
    {
        if let Ok(meta) = std::fs::symlink_metadata(auth_path) {
            if meta.file_type().is_symlink() {
                if std::fs::read_link(auth_path).ok().as_deref() == Some(src_auth.as_path()) {
                    return Ok(());
                }
            }
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove outdated auth.json in unattached proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        std::os::unix::fs::symlink(&src_auth, auth_path).map_err(|e| {
            format!(
                "symlink host auth.json into unattached proxied CODEX_HOME {}: {e}",
                auth_path.display()
            )
        })?;
    }
    #[cfg(not(unix))]
    {
        reconcile_unattached_auth_file_copy(&src_auth, auth_path)?;
    }
    Ok(())
}

/// Atomically copy `src_auth` into `auth_path` (or remove `auth_path` if `src_auth` is missing)
/// so non-Unix unattached pass-through homes stay synchronized across logins and logouts.
#[doc(hidden)]
pub fn reconcile_unattached_auth_file_copy(
    src_auth: &Path,
    auth_path: &Path,
) -> Result<(), String> {
    if !src_auth.exists() {
        if std::fs::symlink_metadata(auth_path).is_ok() {
            std::fs::remove_file(auth_path).map_err(|e| {
                format!(
                    "remove stale auth.json copy in proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
        return Ok(());
    }
    let parent = auth_path.parent().unwrap_or_else(|| Path::new("."));
    let tmp_path = parent.join(format!(".auth.json.tmp.{}", uuid::Uuid::new_v4().simple()));
    let bytes = std::fs::read(src_auth)
        .map_err(|e| format!("read host auth.json {}: {e}", src_auth.display()))?;
    {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .map_err(|e| format!("create temp auth.json copy {}: {e}", tmp_path.display()))?;
        file.write_all(&bytes).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("write temp auth.json copy: {e}")
        })?;
        file.sync_all().map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("sync temp auth.json copy: {e}")
        })?;
    }
    std::fs::rename(&tmp_path, auth_path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp_path);
        format!(
            "atomic install auth.json copy {}: {e}",
            auth_path.display()
        )
    })?;
    Ok(())
}

/// Prepare an owner-only (`0o700`) proxy-routed `CODEX_HOME` for an unattached Codex session
/// (no Nexus account binding or `OPENAI_API_KEY` override). Symlinks host `~/.codex/auth.json`
/// instead of writing a placeholder token so pass-through proxy requests carry the machine's real
/// Codex sign-in instead of triggering upstream HTTP 401.
pub async fn prepare_unattached_codex_home_for_session(
    server_dir: &Path,
    source_codex_home: Option<&Path>,
    target_thread_id: Option<&str>,
) -> Result<PathBuf, String> {
    prepare_proxied_codex_home_inner(server_dir, None, source_codex_home, target_thread_id).await
}

async fn prepare_proxied_codex_home_inner(
    server_dir: &Path,
    placeholder_api_key: Option<&str>,
    source_codex_home: Option<&Path>,
    target_thread_id: Option<&str>,
) -> Result<PathBuf, String> {
    let proxied_dir = server_dir.join("codex-home-proxied");
    if let Ok(meta) = std::fs::symlink_metadata(&proxied_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "refusing unsafe proxied CODEX_HOME path {}",
                proxied_dir.display()
            ));
        }
    } else {
        let mut b = std::fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            b.mode(0o700);
        }
        b.create(&proxied_dir)
            .map_err(|e| format!("create proxied CODEX_HOME {}: {e}", proxied_dir.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&proxied_dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod proxied CODEX_HOME {}: {e}", proxied_dir.display()))?;
    }

    let real_codex_home = source_codex_home
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(|| {
            std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".codex"))
        })
        .or_else(|| {
            nexus_harness_codex::app_server::resolve_machine_codex_home_from_env(server_dir).ok()
        });

    #[cfg(unix)]
    if let Some(real_codex) = real_codex_home.as_deref() {
        if real_codex != proxied_dir.as_path() {
            if real_codex.parent().is_some_and(Path::is_dir) {
                let _ = std::fs::create_dir_all(real_codex.join("sessions"));
            }
            for shared in [
                "sessions",
                "config.toml",
                "AGENTS.md",
                "instructions.md",
                "rules",
                "skills",
                "prompts",
            ] {
                let src = real_codex.join(shared);
                let dst = proxied_dir.join(shared);
                if src.exists() && std::fs::symlink_metadata(&dst).is_err() {
                    let _ = std::os::unix::fs::symlink(&src, &dst);
                }
            }
        }
    }

    if let Some(real_codex) = real_codex_home.as_deref() {
        if real_codex.is_dir() && real_codex != proxied_dir.as_path() {
            nexus_harness_codex::rollout_trim::sync_codex_state_sqlite_into_isolated_home(
                real_codex,
                &proxied_dir,
                target_thread_id,
            )
            .await?;
        }
    }

    let auth_path = proxied_dir.join("auth.json");
    let Some(placeholder_api_key) = placeholder_api_key else {
        reconcile_unattached_auth_json(real_codex_home.as_deref(), &auth_path)?;
        return Ok(proxied_dir);
    };

    // Write placeholder-only `auth.json` atomically (mode 0600); refuse symlinked `auth.json`.
    if let Ok(meta) = std::fs::symlink_metadata(&auth_path) {
        if meta.file_type().is_symlink() {
            std::fs::remove_file(&auth_path).map_err(|e| {
                format!(
                    "remove symlinked auth.json in proxied CODEX_HOME {}: {e}",
                    auth_path.display()
                )
            })?;
        }
    }
    let tmp_path = proxied_dir.join(format!(".auth.json.tmp.{}", uuid::Uuid::new_v4().simple()));
    let payload = json!({ "OPENAI_API_KEY": placeholder_api_key }).to_string();
    {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts
            .open(&tmp_path)
            .map_err(|e| format!("create temp proxied auth.json {}: {e}", tmp_path.display()))?;
        file.write_all(payload.as_bytes()).map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("write temp proxied auth.json: {e}")
        })?;
        file.sync_all().map_err(|e| {
            let _ = std::fs::remove_file(&tmp_path);
            format!("sync temp proxied auth.json: {e}")
        })?;
    }
    std::fs::rename(&tmp_path, &auth_path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp_path);
        format!(
            "atomic install proxied auth.json {}: {e}",
            auth_path.display()
        )
    })?;
    Ok(proxied_dir)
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
    for home in candidate_codex_homes(env, None) {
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

/// Resume-aware variant of [`merge_codex_proxy_config_env`] (T-1864).
///
/// Legacy Codex threads must be migrated to `"nexus_proxy"` before resume (via
/// `migrate_codex_thread_to_nexus_proxy`). If a caller passes an unmigrated non-`nexus_proxy`
/// `recorded_provider`, this returns `Err` instead of silently pinning back to direct upstream.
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
        return Err(format!(
            "legacy Codex model_provider '{legacy}' must be migrated to nexus_proxy before resume; refusing silent direct fallback"
        ));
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
    app: AppState,
    mut bg_client: Arc<ControlClient>,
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
                                    "harness": "codex",
                                    "accountRef": record.account_ref,
                                },
                                "routeToken": record.route_token,
                                "nativeInstanceDigest": record.native_instance_digest,
                                "priorCoreEpoch": prior_core_epoch,
                                "ownershipRevision": next_revision,
                                "firstRequestWitnessId": record.first_request_witness_id,
                                "leaseExpiresAtMs": system_clock_ms().saturating_add(ROUTE_LEASE_MS),
                            });
                            match target_client.rebind(&target_instance_id, &rebind_payload).await {
                                Ok(_) => {
                                    consecutive_renew_failures = 0;
                                    bg_client = target_client;
                                    record.instance_id = target_instance_id;
                                    record.core_epoch = bg_client.core_epoch();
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
                            if super::route_recovery::is_control_auth_or_epoch_error(&err)
                                && super::route_recovery::recover_or_relaunch_on_control_auth_failure(
                                    &app,
                                    "codex",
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

static UTILITY_CODEX_ROUTES: OnceLock<tokio::sync::Mutex<HashMap<String, CodexProxyRoute>>> =
    OnceLock::new();

fn utility_codex_routes() -> &'static tokio::sync::Mutex<HashMap<String, CodexProxyRoute>> {
    UTILITY_CODEX_ROUTES.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
}

/// Ensure one cached, auto-renewed utility Codex (`openai.responses`) route on the supervised
/// `@egregore/nexus-proxy` for Gateway utility features (such as fast voice transcript cleanup).
///
/// Reuses the cached route in <1ms while the supervised proxy instance and port are unchanged,
/// and transparently re-leases if the proxy restarted or changed ports. Fails closed when the
/// proxy is absent or unavailable — never silently falls back to direct upstream traffic.
pub async fn ensure_utility_codex_proxy_route(state: &AppState) -> Result<String, ContractError> {
    let ready = resolve_ready_control(state)
        .await
        .map_err(|err| refusal(err.code.as_str(), &err.message))?;
    if !ready.protocols.contains(&ProxyProtocol::OpenaiResponses) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.responses for utility calls.",
        ));
    }
    let expected_prefix = format!("http://127.0.0.1:{}/", ready.model_port);
    let home_key = state.nexus_home().to_string();
    let mut guard = utility_codex_routes().lock().await;
    if let Some(existing) = guard.get(&home_key) {
        if existing.instance_id == ready.instance_id
            && existing.base_url.starts_with(&expected_prefix)
            && !existing.bg_task.is_finished()
        {
            return Ok(existing.base_url.clone());
        }
    }
    if let Some(stale) = guard.remove(&home_key) {
        stale.retire_in_background();
    }
    let route = prepare_codex_proxy_route(
        state,
        "gateway.voice_cleanup",
        "s_gateway_voice_cleanup",
        "rt_gateway_voice_cleanup",
    )
    .await?;
    let base_url = route.base_url.clone();
    guard.insert(home_key, route);
    Ok(base_url)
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
    let proxy_slot =
        crate::daemon::account_launch::agent_proxy_choice_in_store(&state.store, agent_id).await;
    let ready = resolve_ready_control_for(state, proxy_slot)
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

    let bg_task = spawn_route_background_task(
        state.clone(),
        Arc::clone(&client),
        record_path.clone(),
        record,
    );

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
    rebind_codex_route_inner(state, Some((agent_id, runtime_id)), session_id, None).await
}

/// Rebind an active Codex proxy route after a supervised `nexus-proxy` child restart.
pub async fn rebind_codex_proxy_route_on_restart(
    state: &AppState,
    session_id: &str,
) -> Result<CodexProxyRoute, ContractError> {
    rebind_codex_route_inner(state, None, session_id, None).await
}

/// Rebind an active Codex proxy route using an already-verified [`SharedReadyProxyControl`].
pub async fn rebind_codex_proxy_route_with_ready(
    state: &AppState,
    session_id: &str,
    ready: &SharedReadyProxyControl,
) -> Result<CodexProxyRoute, ContractError> {
    rebind_codex_route_inner(state, None, session_id, Some(ready)).await
}

async fn rebind_codex_route_inner(
    state: &AppState,
    expected_owner: Option<(&str, &str)>,
    session_id: &str,
    preverified_ready: Option<&SharedReadyProxyControl>,
) -> Result<CodexProxyRoute, ContractError> {
    let record_path = route_record_path(state.nexus_home(), session_id)?;
    let mut record = load_route_record(&record_path)?;
    let ready: SharedReadyProxyControl = match preverified_ready {
        Some(existing) => existing.clone(),
        None => resolve_ready_control_for(state, record.proxy_slot)
            .await
            .map_err(|err| refusal(err.code.as_str(), &err.message))?
            .into(),
    };
    if !ready.protocols.contains(&ProxyProtocol::OpenaiResponses) {
        return Err(refusal(
            "proxy_unavailable",
            "Nexus Proxy grant does not authorize openai.responses for Codex.",
        ));
    }

    state.record_session_proxy_slot(
        &nexus_contracts::SessionId(session_id.to_owned()),
        record.proxy_slot,
    );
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
    let bg_task = spawn_route_background_task(
        state.clone(),
        Arc::clone(&client),
        record_path.clone(),
        record,
    );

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
