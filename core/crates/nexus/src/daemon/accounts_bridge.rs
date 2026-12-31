//! Operator-only accounts management and sign-in bridge over Nexus daemon IPC.
//!
//! Security invariants:
//! - Read queries (`accounts.list`, `accounts.get`, `accounts.removal`,
//!   `accounts.login.harnesses`, `accounts.login.status`, `accounts.proxy.get`) strictly require
//!   a local human operator caller; agents (including privileged `Tier::Admin` agents), system
//!   identities, Gateway service principals, and remote devices are refused.
//! - Mutating commands (`accounts.rename`, `accounts.pause`, `accounts.resume`,
//!   `accounts.usage.refresh`, `accounts.remove`, `accounts.proxy.set`, `accounts.attach`,
//!   `accounts.detach`, `accounts.login.start`, `accounts.login.cancel`) execute exclusively
//!   through `live.command` after Ed25519 `SignedOperatorProof` verification.
//! - Zero credentials ever cross the bridge: `envOverrides` / `envUnset` from `prepareLogin`
//!   stay strictly inside daemon memory, outbound responses recursively strip sensitive keys,
//!   errors are scrubbed of bearer tokens / API keys / JWTs / secret query parameters, and raw
//!   API-key submission endpoints are intentionally not exposed over the bridge.
//! - Plugin binaries (`accounts.provider` and `identities.carrier`) are discovered dynamically
//!   from `$NEXUS_HOME/plugins/registry.json` and strictly SHA-256 verified inside their install
//!   directory with symlink and permission checks before execution.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use nexus_common::now;
use nexus_contracts::{codes, DaemonIpcCaller, DaemonIpcResponse, Locality, RpcError};
use nexus_store::repos::{AccountBindings, AgentRuntimes, Agents};
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::cli::plugin_registry::{
    load_registry, plugins_root, registry_path, PluginRecord, PluginState,
    ACCOUNTS_PROVIDER_CAPABILITY, IDENTITIES_CARRIER_CAPABILITY,
};
use crate::daemon::account_login::{
    canonical_login_harness, discover_registered_login_harnesses, redact_secrets_in_text,
    resolved_claude_bin_for_env, validate_login_id, validate_proxy_url, StartLoginRequest,
};
use crate::daemon::daemon_ipc::{failure, is_local_operator};
use crate::daemon::AppState;

const MAX_PLUGIN_OUTPUT_BYTES: usize = 256 * 1024;
const MAX_PLUGIN_BINARY_BYTES: u64 = 128 * 1024 * 1024;
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const REFRESH_USAGE_TIMEOUT: Duration = Duration::from_secs(15);
const REMOVE_ACCOUNT_TIMEOUT: Duration = Duration::from_secs(30);
const USAGE_STALE_AFTER_MS: i64 = 15 * 60 * 1000;

const ALLOWED_REMOVAL_ERROR_CODES: &[&str] = &[
    "agents_attached",
    "agents_running",
    "own_account",
    "only_copy_in_folder",
    "changed",
    "signing_in",
];

const SENSITIVE_FIELD_SUBSTRINGS: &[&str] = &[
    "envoverride",
    "envunset",
    "credential",
    "token",
    "apikey",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "cookie",
    "authorization",
    "privatekey",
    "signingkey",
    "sessionkey",
    "oauth",
    "jwt",
    "bearer",
    "xapikey",
    "setcookie",
];

const SENSITIVE_EXACT_FIELD_NAMES: &[&str] = &["env", "auth"];

/// Read-only accounts queries exposed over `daemon-ipc` (`core.query`).
pub(crate) fn is_accounts_query_method(method: &str) -> bool {
    matches!(
        method,
        "accounts.list"
            | "accounts.get"
            | "accounts.removal"
            | "accounts.login.harnesses"
            | "accounts.login.status"
            | "accounts.proxy.get"
    )
}

/// Mutating accounts & sign-in commands exposed exclusively via signed `live.command`.
/// Accepts both dotted (`accounts.usage.refresh`, `accounts.proxy.set`) and provider-RPC camelCase
/// (`accounts.refreshUsage`, `accounts.setProxy`) aliases so callers work cleanly either way.
pub(crate) const ACCOUNTS_LIVE_COMMAND_METHODS: [&str; 12] = [
    "accounts.rename",
    "accounts.pause",
    "accounts.resume",
    "accounts.usage.refresh",
    "accounts.refreshUsage",
    "accounts.remove",
    "accounts.proxy.set",
    "accounts.setProxy",
    "accounts.attach",
    "accounts.detach",
    "accounts.login.start",
    "accounts.login.cancel",
];

pub(crate) fn is_accounts_live_command_method(method: &str) -> bool {
    ACCOUNTS_LIVE_COMMAND_METHODS.contains(&method)
}

#[derive(Debug, Clone)]
pub(crate) struct AccountsBridgeError {
    pub(crate) code: i32,
    pub(crate) message: String,
    pub(crate) data: Option<Value>,
}

impl AccountsBridgeError {
    pub(crate) fn invalid_params(msg: impl Into<String>) -> Self {
        Self {
            code: codes::INVALID_PARAMS,
            message: redact_secrets_in_text(&msg.into()),
            data: None,
        }
    }

    pub(crate) fn not_found(msg: impl Into<String>) -> Self {
        Self {
            code: codes::NOT_FOUND,
            message: redact_secrets_in_text(&msg.into()),
            data: None,
        }
    }

    pub(crate) fn unavailable(msg: impl Into<String>) -> Self {
        Self {
            code: codes::INTERNAL_ERROR,
            message: redact_secrets_in_text(&msg.into()),
            data: None,
        }
    }

    pub(crate) fn into_rpc_error(self) -> RpcError {
        RpcError {
            code: self.code,
            message: self.message,
            data: self.data,
        }
    }
}

/// Strict local human operator check: rejects agents (including `Tier::Admin` privileged agents),
/// remote devices, Gateway service principals, system identities, and anonymous callers.
fn is_strict_local_operator(caller: Option<&DaemonIpcCaller>) -> bool {
    caller.is_some_and(|c| {
        is_local_operator(c)
            && c.locality == Locality::Local
            && c.agent_id.is_none()
            && c.access.is_none()
            && c.principal_id.is_none()
    })
}

pub(crate) fn validate_safe_id(raw: &str, field: &str) -> Result<String, AccountsBridgeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(AccountsBridgeError::invalid_params(format!(
            "invalid {field}: must be 1..=128 characters"
        )));
    }
    let mut chars = trimmed.chars();
    let first_ok = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    let rest_ok = chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !first_ok || !rest_ok {
        return Err(AccountsBridgeError::invalid_params(format!(
            "invalid {field}: must start with ASCII alphanumeric and contain only ASCII alphanumeric, '_', or '-'"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn validate_label(raw: &str) -> Result<String, AccountsBridgeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(AccountsBridgeError::invalid_params(
            "label must be 1..=64 characters",
        ));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn normalize_account_harness(raw: &str) -> Result<String, AccountsBridgeError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "claude" | "claude-code" => Ok("claude".to_string()),
        "codex" => Ok("codex".to_string()),
        "antigravity" | "agy" => Ok("antigravity".to_string()),
        "opencode" => Ok("opencode".to_string()),
        "hermes" => Ok("hermes".to_string()),
        _ => Err(AccountsBridgeError::invalid_params(format!(
            "unsupported harness '{}'",
            raw.trim()
        ))),
    }
}

fn normalize_field_key(key: &str) -> String {
    key.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn is_sensitive_field_name(key: &str) -> bool {
    let norm = normalize_field_key(key);
    SENSITIVE_EXACT_FIELD_NAMES.contains(&norm.as_str())
        || SENSITIVE_FIELD_SUBSTRINGS
            .iter()
            .any(|needle| norm.contains(needle))
}

/// Defense-in-depth scrubbing: remove any sensitive credential/env/token key recursively AND redact
/// secret patterns inside string leaves before returning any provider payload across daemon IPC
/// or live events.
pub(crate) fn scrub_sensitive_fields(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|k, _| !is_sensitive_field_name(k));
            for v in map.values_mut() {
                scrub_sensitive_fields(v);
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_sensitive_fields(item);
            }
        }
        Value::String(text) => {
            let redacted = redact_secrets_in_text(text);
            if redacted != *text {
                *text = redacted;
            }
        }
        _ => {}
    }
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn sha256_file_hex(path: &Path) -> Result<String, AccountsBridgeError> {
    let mut file = fs::File::open(path).map_err(|_| {
        AccountsBridgeError::unavailable("failed opening plugin binary for integrity check")
    })?;
    let meta = file.metadata().map_err(|_| {
        AccountsBridgeError::unavailable("failed inspecting plugin binary for integrity check")
    })?;
    if !meta.is_file() || meta.len() > MAX_PLUGIN_BINARY_BYTES {
        return Err(AccountsBridgeError::unavailable(
            "plugin binary failed size/type check for integrity verification",
        ));
    }
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    let mut total: u64 = 0;
    loop {
        let n = file.read(&mut buf).map_err(|_| {
            AccountsBridgeError::unavailable("failed reading plugin binary for integrity check")
        })?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > MAX_PLUGIN_BINARY_BYTES {
            return Err(AccountsBridgeError::unavailable(
                "plugin binary exceeded maximum verifiable size",
            ));
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn verify_safe_owned_path(path: &Path, expect_dir: bool, label: &str) -> Result<(), AccountsBridgeError> {
    let meta = fs::symlink_metadata(path).map_err(|_| {
        AccountsBridgeError::unavailable(format!("{label} is unavailable"))
    })?;
    if meta.file_type().is_symlink() {
        return Err(AccountsBridgeError::unavailable(format!(
            "refusing symlink for {label}"
        )));
    }
    if expect_dir && !meta.is_dir() {
        return Err(AccountsBridgeError::unavailable(format!(
            "{label} is not a directory"
        )));
    }
    if !expect_dir && !meta.is_file() {
        return Err(AccountsBridgeError::unavailable(format!(
            "{label} is not a regular file"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let uid = unsafe { libc::geteuid() };
        if meta.uid() != uid && meta.uid() != 0 {
            return Err(AccountsBridgeError::unavailable(format!(
                "{label} has unexpected owner"
            )));
        }
        if (meta.mode() & 0o022) != 0 {
            return Err(AccountsBridgeError::unavailable(format!(
                "{label} is group/world-writable"
            )));
        }
    }
    Ok(())
}

// The Linux installer switches the runtime and plugins with one current
// link. Accept only that exact alias into the running executable's release.
// Individual plugin directories and every binary component remain unlinked.
fn verify_plugins_root(root: &Path) -> Result<(), AccountsBridgeError> {
    #[cfg(target_os = "linux")]
    if let Ok(link) = fs::read_link(root) {
        let exe = std::env::current_exe()
            .map_err(|_| AccountsBridgeError::unavailable("missing daemon image"))?;
        let release = exe.ancestors().nth(3)
            .ok_or_else(|| AccountsBridgeError::unavailable("missing daemon release"))?;
        let expected = release.join("installed/plugins");
        if let Some(state) = release.parent() {
            if exe == release.join("runtime/bin/nexus")
                && link == state.join("current/installed/plugins")
                && root.canonicalize().ok().as_ref() == Some(&expected)
            {
                verify_safe_owned_path(state, true, "release state")?;
                verify_safe_owned_path(release, true, "selected release")?;
                verify_safe_owned_path(&release.join("installed"), true, "installation")?;
                return verify_safe_owned_path(&expected, true, "plugins directory");
            }
        }
    }
    verify_safe_owned_path(root, true, "plugins directory")
}

fn find_enabled_plugin_record(nexus_home: &Path, capability: &str) -> Option<PluginRecord> {
    let p_root = plugins_root(nexus_home);
    let reg_path = registry_path(nexus_home);
    if verify_plugins_root(&p_root).is_err() {
        return None;
    }
    if reg_path.exists() && verify_safe_owned_path(&reg_path, false, "plugin registry").is_err() {
        return None;
    }
    let registry = load_registry(nexus_home).ok()?;
    registry
        .plugins
        .values()
        .find(|rec| {
            rec.state == PluginState::Enabled
                && !rec.is_failed()
                && rec.manifest.capabilities.iter().any(|c| c == capability)
        })
        .cloned()
}

/// Strictly verify that `record`'s binary lives inside `$NEXUS_HOME/plugins/<id>/`, has zero
/// symlink components, is a regular executable owned by current UID (or root), is not
/// group/world-writable, and matches `manifest.files[manifest.binary]` SHA-256.
pub(crate) fn verify_plugin_binary(
    nexus_home: &Path,
    record: &PluginRecord,
) -> Result<PathBuf, AccountsBridgeError> {
    let safe_id = validate_safe_id(&record.id, "plugin id")?;
    let plugins_dir = plugins_root(nexus_home);
    verify_plugins_root(&plugins_dir)?;
    let plugins_root = fs::canonicalize(&plugins_dir).map_err(|_| {
        AccountsBridgeError::unavailable(format!(
            "plugin '{safe_id}' install root is unavailable"
        ))
    })?;
    let expected_dir = plugins_root.join(&safe_id);
    verify_safe_owned_path(
        &expected_dir,
        true,
        &format!("plugin '{safe_id}' install directory"),
    )?;
    let expected_dir_canon = fs::canonicalize(&expected_dir).map_err(|_| {
        AccountsBridgeError::unavailable(format!(
            "plugin '{safe_id}' install directory cannot be canonicalized"
        ))
    })?;
    if expected_dir_canon.parent() != Some(plugins_root.as_path()) {
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin '{safe_id}' install directory escaped plugins root"
        )));
    }

    let rel_bin = record.manifest.binary.trim();
    if rel_bin.is_empty()
        || rel_bin.starts_with('/')
        || rel_bin.contains('\\')
        || rel_bin.contains("..")
    {
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin '{}' declares unsafe binary path",
            record.id
        )));
    }
    let expected_sha = record
        .manifest
        .files
        .get(rel_bin)
        .map(String::as_str)
        .filter(|s| is_sha256_hex(s))
        .ok_or_else(|| {
            AccountsBridgeError::unavailable(format!(
                "plugin '{}' binary missing SHA-256 manifest pin",
                record.id
            ))
        })?;

    let rel_path = Path::new(rel_bin);
    let mut components = Vec::new();
    for comp in rel_path.components() {
        match comp {
            Component::Normal(seg) => components.push(seg),
            _ => {
                return Err(AccountsBridgeError::unavailable(format!(
                    "plugin '{}' declares invalid binary path component",
                    record.id
                )));
            }
        }
    }
    if components.is_empty() {
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin '{}' declares empty binary path",
            record.id
        )));
    }

    let mut cur = expected_dir.clone();
    let last_idx = components.len() - 1;
    for (idx, seg) in components.iter().enumerate() {
        cur.push(seg);
        let meta = fs::symlink_metadata(&cur).map_err(|_| {
            AccountsBridgeError::unavailable(format!(
                "plugin '{}' binary path component is missing",
                record.id
            ))
        })?;
        if meta.file_type().is_symlink() {
            return Err(AccountsBridgeError::unavailable(format!(
                "refusing symlink component in plugin '{}' binary path",
                record.id
            )));
        }
        if idx < last_idx {
            if !meta.is_dir() {
                return Err(AccountsBridgeError::unavailable(format!(
                    "invalid directory component in plugin '{}'",
                    record.id
                )));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt as _;
                let uid = unsafe { libc::geteuid() };
                if meta.uid() != uid && meta.uid() != 0 {
                    return Err(AccountsBridgeError::unavailable(format!(
                        "plugin '{}' directory has unexpected owner",
                        record.id
                    )));
                }
                if (meta.mode() & 0o022) != 0 {
                    return Err(AccountsBridgeError::unavailable(format!(
                        "plugin '{}' directory is group/world-writable",
                        record.id
                    )));
                }
            }
        } else {
            if !meta.is_file() {
                return Err(AccountsBridgeError::unavailable(format!(
                    "plugin '{}' binary is not a regular file",
                    record.id
                )));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt as _;
                let uid = unsafe { libc::geteuid() };
                if meta.uid() != uid && meta.uid() != 0 {
                    return Err(AccountsBridgeError::unavailable(format!(
                        "plugin '{}' binary has unexpected owner",
                        record.id
                    )));
                }
                if (meta.mode() & 0o022) != 0 {
                    return Err(AccountsBridgeError::unavailable(format!(
                        "plugin '{}' binary is group/world-writable",
                        record.id
                    )));
                }
                if (meta.mode() & 0o111) == 0 {
                    return Err(AccountsBridgeError::unavailable(format!(
                        "plugin '{}' binary is not executable",
                        record.id
                    )));
                }
            }
        }
    }

    let real_bin = fs::canonicalize(&cur).map_err(|_| {
        AccountsBridgeError::unavailable(format!(
            "plugin '{}' binary path cannot be canonicalized",
            record.id
        ))
    })?;
    if !real_bin.starts_with(&expected_dir) {
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin '{}' binary escaped plugin directory",
            record.id
        )));
    }
    let actual_sha = sha256_file_hex(&real_bin)?;
    if !actual_sha.eq_ignore_ascii_case(expected_sha) {
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin '{}' binary failed SHA-256 integrity check",
            record.id
        )));
    }
    Ok(real_bin)
}

fn require_accounts_provider(
    nexus_home: &Path,
) -> Result<(PluginRecord, PathBuf, Vec<String>), AccountsBridgeError> {
    let record =
        find_enabled_plugin_record(nexus_home, ACCOUNTS_PROVIDER_CAPABILITY).ok_or_else(|| {
            AccountsBridgeError::unavailable(
                "No accounts plugin installed — install an accounts plugin with 'nexus plugins add <source>'",
            )
        })?;
    let binary = verify_plugin_binary(nexus_home, &record)?;
    let rpc_cmd = record
        .manifest
        .provider_protocol
        .as_ref()
        .and_then(|v| v.pointer("/accountsV1/command"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["provider-rpc".to_string()]);
    Ok((record, binary, rpc_cmd))
}

fn require_identities_binary(nexus_home: &Path) -> Result<PathBuf, AccountsBridgeError> {
    let record = find_enabled_plugin_record(nexus_home, IDENTITIES_CARRIER_CAPABILITY).ok_or_else(
        || {
            AccountsBridgeError::unavailable(format!(
                "No enabled plugin providing '{IDENTITIES_CARRIER_CAPABILITY}' is installed"
            ))
        },
    )?;
    verify_plugin_binary(nexus_home, &record)
}

pub(crate) fn accounts_provider_cli_subcommand(nexus_home: &Path) -> Option<String> {
    static SAFE_SUB_RE: OnceLock<Regex> = OnceLock::new();
    let re = SAFE_SUB_RE.get_or_init(|| Regex::new(r"^[a-z0-9][a-z0-9_-]{0,63}$").unwrap());
    let record = find_enabled_plugin_record(nexus_home, ACCOUNTS_PROVIDER_CAPABILITY)?;
    let raw = record.manifest.cli_subcommand.as_deref()?.trim();
    if re.is_match(raw) {
        Some(raw.to_string())
    } else {
        None
    }
}

fn classify_plugin_error_code(message: &str) -> i32 {
    let lower = message.to_ascii_lowercase();
    if lower.contains("operator_key_unavailable") {
        return codes::INTERNAL_ERROR;
    }
    if lower.contains("not found") {
        return codes::NOT_FOUND;
    }
    if lower.contains("already exists")
        || lower.contains("already has")
        || lower.contains("conflict")
    {
        return codes::CONFLICT;
    }
    if lower.contains("unauthorized")
        || lower.contains("refused inside agent session")
        || lower.contains("forbidden")
    {
        return codes::FORBIDDEN;
    }
    if lower.contains("invalid")
        || lower.contains("unsupported")
        || lower.contains("must not be empty")
        || lower.contains("refusing to attach")
        || lower.contains("cannot infer")
    {
        return codes::INVALID_PARAMS;
    }
    codes::INTERNAL_ERROR
}

fn map_http_status_to_rpc_code(status: i64, message: &str) -> i32 {
    match status {
        400 => codes::INVALID_PARAMS,
        401 => codes::UNAUTHORIZED,
        403 => codes::FORBIDDEN,
        404 => codes::NOT_FOUND,
        409 => codes::CONFLICT,
        503 | 504 | 502 => codes::INTERNAL_ERROR,
        _ => classify_plugin_error_code(message),
    }
}

fn extract_structured_plugin_error(raw: &str) -> Option<AccountsBridgeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed: Value = serde_json::from_str(trimmed).ok()?;
    let err = parsed.get("error")?;
    if let Some(msg) = err.as_str() {
        let clean = redact_secrets_in_text(msg);
        if clean.trim().is_empty() {
            return None;
        }
        return Some(AccountsBridgeError {
            code: classify_plugin_error_code(&clean),
            message: clean,
            data: None,
        });
    }
    if let Some(obj) = err.as_object() {
        let msg = obj.get("message").and_then(Value::as_str)?;
        let clean = redact_secrets_in_text(msg);
        if clean.trim().is_empty() {
            return None;
        }
        let code = obj
            .get("code")
            .and_then(Value::as_i64)
            .map(|s| map_http_status_to_rpc_code(s, &clean))
            .unwrap_or_else(|| classify_plugin_error_code(&clean));

        let mut details = Map::new();
        if let Some(ec) = obj
            .get("errorCode")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| ALLOWED_REMOVAL_ERROR_CODES.contains(s))
        {
            details.insert("errorCode".to_string(), Value::String(ec.to_string()));
        }
        if let Some(agents) = obj.get("agents").and_then(Value::as_array) {
            let mut safe_agents = Vec::new();
            for item in agents {
                if let (Some(agent_id), Some(name)) = (
                    item.get("agentId").and_then(Value::as_str),
                    item.get("name").and_then(Value::as_str),
                ) {
                    let mut entry = Map::new();
                    entry.insert("agentId".to_string(), Value::String(agent_id.to_string()));
                    entry.insert("name".to_string(), Value::String(name.to_string()));
                    if let Some(running) = item.get("running").and_then(Value::as_bool) {
                        entry.insert("running".to_string(), Value::Bool(running));
                    }
                    safe_agents.push(Value::Object(entry));
                }
            }
            details.insert("agents".to_string(), Value::Array(safe_agents));
        }
        let data = if details.is_empty() {
            None
        } else {
            Some(Value::Object(details))
        };
        return Some(AccountsBridgeError {
            code,
            message: clean,
            data,
        });
    }
    None
}

async fn read_pipe_bounded<R>(mut reader: R, max_bytes: usize) -> std::io::Result<(Vec<u8>, bool)>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return Ok((out, false));
        }
        if out.len().saturating_add(n) > max_bytes {
            let take = max_bytes.saturating_sub(out.len());
            out.extend_from_slice(&chunk[..take]);
            return Ok((out, true));
        }
        out.extend_from_slice(&chunk[..n]);
    }
}

fn kill_child_process_group_now(pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(raw_pid) = pid {
        if raw_pid > 1 && raw_pid <= i32::MAX as u32 {
            let pgid = -(raw_pid as i32);
            unsafe {
                let _ = libc::kill(pgid, libc::SIGKILL);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

fn accounts_bridge_plugin_env_entries(
    source_env: &[(String, String)],
    windows: bool,
    nexus_home: &Path,
    plugin_token: Option<&str>,
) -> Vec<(String, String)> {
    let find_var = |wanted: &str| -> Option<&str> {
        source_env
            .iter()
            .rev()
            .find(|(k, _)| {
                if windows {
                    k.eq_ignore_ascii_case(wanted)
                } else {
                    k == wanted
                }
            })
            .map(|(_, v)| v.as_str())
    };
    let mut out = Vec::new();
    out.push((
        "NEXUS_HOME".to_string(),
        nexus_home.to_string_lossy().into_owned(),
    ));
    let path_val = find_var("PATH")
        .map(str::to_string)
        .unwrap_or_else(|| {
            if windows {
                String::new()
            } else {
                "/usr/local/bin:/usr/bin:/bin".to_string()
            }
        });
    out.push(("PATH".to_string(), path_val));
    if let Some(home) = find_var("HOME") {
        out.push(("HOME".to_string(), home.to_string()));
    }
    if windows {
        for key in [
            "USERPROFILE",
            "SystemRoot",
            "SYSTEMROOT",
            "ComSpec",
            "COMSPEC",
            "PATHEXT",
            "TEMP",
            "TMP",
            "APPDATA",
            "LOCALAPPDATA",
        ] {
            if let Some(v) = find_var(key) {
                if !v.is_empty() {
                    out.push((key.to_string(), v.to_string()));
                }
            }
        }
    }
    if let Some(nexus_bin) = find_var("NEXUS_BIN") {
        let trimmed = nexus_bin.trim();
        if !trimmed.is_empty() {
            out.push(("NEXUS_BIN".to_string(), trimmed.to_string()));
        }
    }
    if let Some(claude_bin) = resolved_claude_bin_for_env(source_env, windows) {
        out.push(("NEXUS_ACCOUNTS_CLAUDE_BIN".to_string(), claude_bin));
    }
    if let Some(tok) = plugin_token.map(str::trim).filter(|s| !s.is_empty()) {
        out.push(("NEXUS_PLUGIN_DB_TOKEN".to_string(), tok.to_string()));
    }
    out
}

pub(crate) fn accounts_provider_db_token(
    plugin_manager: Option<&Arc<crate::daemon::plugin_manager::PluginManager>>,
) -> Option<String> {
    plugin_manager.and_then(|pm| pm.db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY))
}

async fn exec_bounded_json_rpc(
    binary: &Path,
    args: &[String],
    stdin_payload: Option<&[u8]>,
    nexus_home: &Path,
    plugin_token: Option<&str>,
    timeout: Duration,
) -> Result<Value, AccountsBridgeError> {
    let mut cmd = Command::new(binary);
    cmd.args(args)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        cmd.process_group(0);
    }
    let source_env: Vec<(String, String)> = std::env::vars().collect();
    for (k, v) in
        accounts_bridge_plugin_env_entries(&source_env, cfg!(windows), nexus_home, plugin_token)
    {
        cmd.env(k, v);
    }

    let mut child = cmd.spawn().map_err(|err| {
        AccountsBridgeError::unavailable(format!("failed to spawn plugin binary: {err}"))
    })?;
    let child_pid = child.id();

    let stdin_pipe = child.stdin.take();
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| AccountsBridgeError::unavailable("plugin stdout unavailable"))?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| AccountsBridgeError::unavailable("plugin stderr unavailable"))?;

    let io_fut = async {
        let stdin_fut = async move {
            if let Some(mut stdin) = stdin_pipe {
                if let Some(payload) = stdin_payload {
                    let _ = stdin.write_all(payload).await;
                }
                let _ = stdin.shutdown().await;
            }
            Ok::<(), std::io::Error>(())
        };
        let ((), (out_buf, out_overflow), (err_buf, _err_overflow)) = tokio::try_join!(
            stdin_fut,
            read_pipe_bounded(stdout_pipe, MAX_PLUGIN_OUTPUT_BYTES),
            read_pipe_bounded(stderr_pipe, MAX_PLUGIN_OUTPUT_BYTES),
        )?;
        if out_overflow {
            kill_child_process_group_now(child_pid);
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Ok::<_, std::io::Error>((out_buf, err_buf, true, None));
        }
        let status = child.wait().await?;
        Ok((out_buf, err_buf, false, Some(status)))
    };

    let (out_buf, err_buf, out_overflow, status) = match tokio::time::timeout(timeout, io_fut).await
    {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => {
            kill_child_process_group_now(child_pid);
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(AccountsBridgeError::unavailable(format!(
                "plugin I/O failed: {err}"
            )));
        }
        Err(_) => {
            kill_child_process_group_now(child_pid);
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(AccountsBridgeError::unavailable(format!(
                "plugin command timed out after {}ms",
                timeout.as_millis()
            )));
        }
    };

    if out_overflow {
        return Err(AccountsBridgeError::unavailable(
            "plugin response exceeded 256 KiB output limit",
        ));
    }
    let status = status.ok_or_else(|| {
        AccountsBridgeError::unavailable("plugin process terminated unexpectedly")
    })?;

    let stdout_text = String::from_utf8_lossy(&out_buf).trim().to_string();
    let stderr_text = String::from_utf8_lossy(&err_buf).trim().to_string();

    if !status.success() {
        let raw_err = if !stdout_text.is_empty() {
            &stdout_text
        } else {
            &stderr_text
        };
        if raw_err.contains("operator_key_unavailable") {
            return Err(AccountsBridgeError::unavailable(
                "operator_key_unavailable: operator key is locked or absent on this host",
            ));
        }
        if let Some(structured) = extract_structured_plugin_error(raw_err) {
            return Err(structured);
        }
        let first_line = if !stderr_text.is_empty() {
            stderr_text.lines().next().unwrap_or("")
        } else {
            stdout_text.lines().next().unwrap_or("")
        };
        let detail = if first_line.trim().is_empty() {
            format!("exit status {}", status.code().unwrap_or(-1))
        } else {
            redact_secrets_in_text(first_line)
        };
        return Err(AccountsBridgeError::unavailable(format!(
            "plugin error: {detail}"
        )));
    }

    if stdout_text.is_empty() {
        return Err(AccountsBridgeError::unavailable(
            "plugin returned empty JSON output",
        ));
    }
    serde_json::from_str(&stdout_text)
        .map_err(|_| AccountsBridgeError::unavailable("plugin returned invalid JSON output"))
}

pub(super) async fn call_accounts_rpc_raw(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, AccountsBridgeError> {
    let (_, binary, rpc_cmd) = require_accounts_provider(nexus_home)?;
    let payload = serde_json::to_vec(&json!({
        "method": method,
        "params": params,
    }))
    .map_err(|_| AccountsBridgeError::unavailable("failed encoding accounts RPC request"))?;
    let raw = exec_bounded_json_rpc(
        &binary,
        &rpc_cmd,
        Some(&payload),
        nexus_home,
        plugin_token,
        timeout,
    )
    .await?;
    let unwrapped = raw.get("result").cloned().unwrap_or(raw);
    Ok(unwrapped)
}

async fn call_accounts_rpc_sanitized(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, AccountsBridgeError> {
    let mut val = call_accounts_rpc_raw(nexus_home, plugin_token, method, params, timeout).await?;
    scrub_sensitive_fields(&mut val);
    Ok(val)
}

async fn call_identities_cli(
    nexus_home: &Path,
    args: &[String],
) -> Result<Value, AccountsBridgeError> {
    let binary = require_identities_binary(nexus_home)?;
    let mut raw =
        exec_bounded_json_rpc(&binary, args, None, nexus_home, None, DEFAULT_RPC_TIMEOUT).await?;
    scrub_sensitive_fields(&mut raw);
    let valid = raw.get("agentId").and_then(Value::as_str).is_some()
        && raw.get("byHarness").and_then(Value::as_object).is_some();
    if !valid {
        return Err(AccountsBridgeError::unavailable(
            "identities plugin returned invalid attachment result",
        ));
    }
    Ok(raw)
}

fn is_unsupported_own_login_error(err: &AccountsBridgeError) -> bool {
    err.code == codes::INVALID_PARAMS
        && err
            .message
            .to_ascii_lowercase()
            .contains("unsupported accountsv1 method")
}

fn recompute_usage_staleness(account: &mut Value) {
    let Some(usage) = account.get_mut("usage").and_then(Value::as_object_mut) else {
        return;
    };
    let Some(observed_at) = usage.get("observedAt").and_then(Value::as_str) else {
        return;
    };
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(observed_at) {
        let observed_ms = parsed.timestamp_millis();
        let current_stale = usage.get("stale").and_then(Value::as_bool).unwrap_or(false);
        if !current_stale && now().saturating_sub(observed_ms) > USAGE_STALE_AFTER_MS {
            usage.insert("stale".to_string(), Value::Bool(true));
        }
    }
}

/// Prepared login bundle returned by `accounts.prepareLogin`. `env_overrides` and `env_unset`
/// stay strictly inside daemon memory and are NEVER serialized over IPC.
#[derive(Clone)]
pub(crate) struct PreparedLoginData {
    pub(crate) account_id: String,
    pub(crate) account_label: String,
    pub(crate) expected_handle: Option<String>,
    pub(crate) proxy_url: Option<String>,
    pub(crate) auth_revision: u64,
    pub(crate) created: bool,
    pub(crate) env_overrides: BTreeMap<String, String>,
    pub(crate) env_unset: Vec<String>,
    pub(crate) host_home: String,
}

impl fmt::Debug for PreparedLoginData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedLoginData")
            .field("account_id", &self.account_id)
            .field("account_label", &self.account_label)
            .field("expected_handle", &self.expected_handle)
            .field("proxy_url", &self.proxy_url)
            .field("auth_revision", &self.auth_revision)
            .field("created", &self.created)
            .field("env_overrides_keys", &self.env_overrides.keys().collect::<Vec<_>>())
            .field("env_unset", &self.env_unset)
            .field("host_home", &self.host_home)
            .finish()
    }
}

pub(crate) async fn prepare_login_via_provider(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    harness: &str,
    label: Option<&str>,
    account_id: Option<&str>,
    proxy_url: Option<Option<&str>>,
) -> Result<PreparedLoginData, AccountsBridgeError> {
    let mut rpc_params = Map::new();
    rpc_params.insert("harness".to_string(), Value::String(harness.to_string()));
    if let Some(l) = label {
        rpc_params.insert("label".to_string(), Value::String(l.to_string()));
    }
    if let Some(aid) = account_id {
        rpc_params.insert("accountId".to_string(), Value::String(aid.to_string()));
    }
    if let Some(px) = proxy_url {
        rpc_params.insert(
            "proxyUrl".to_string(),
            px.map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
        );
    }

    let raw = call_accounts_rpc_raw(
        nexus_home,
        plugin_token,
        "accounts.prepareLogin",
        Value::Object(rpc_params),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;

    let account = raw.get("account").ok_or_else(|| {
        AccountsBridgeError::unavailable("accounts provider returned invalid prepareLogin response")
    })?;
    let account_id = account
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AccountsBridgeError::unavailable("prepareLogin response missing account id")
        })?
        .to_string();
    let account_label = account
        .get("label")
        .and_then(Value::as_str)
        .unwrap_or(&account_id)
        .to_string();
    let expected_handle = account
        .get("expectedHandle")
        .and_then(Value::as_str)
        .map(str::to_string);
    let proxy_url = account
        .get("proxyUrl")
        .and_then(Value::as_str)
        .map(str::to_string);
    let auth_revision = account
        .get("authRevision")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let created = raw
        .get("created")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let host_home = raw
        .get("hostHome")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| std::env::var("HOME").ok())
        .unwrap_or_else(|| "/".to_string());

    let mut env_overrides = BTreeMap::new();
    if let Some(obj) = raw.get("envOverrides").and_then(Value::as_object) {
        for (k, v) in obj {
            if let Some(sv) = v.as_str() {
                env_overrides.insert(k.clone(), sv.to_string());
            }
        }
    }
    let env_unset = raw
        .get("envUnset")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    Ok(PreparedLoginData {
        account_id,
        account_label,
        expected_handle,
        proxy_url,
        auth_revision,
        created,
        env_overrides,
        env_unset,
        host_home,
    })
}

pub(crate) async fn complete_login_via_provider(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    account_id: &str,
) -> Result<Value, AccountsBridgeError> {
    let mut account = call_accounts_rpc_sanitized(
        nexus_home,
        plugin_token,
        "accounts.completeLogin",
        json!({ "id": account_id }),
        REFRESH_USAGE_TIMEOUT,
    )
    .await?;
    recompute_usage_staleness(&mut account);
    Ok(account)
}

pub(crate) async fn abort_pending_login_via_provider(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    account_id: &str,
) -> Result<bool, AccountsBridgeError> {
    let val = call_accounts_rpc_sanitized(
        nexus_home,
        plugin_token,
        "accounts.abortPendingLogin",
        json!({ "id": account_id }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    Ok(val.get("purged").and_then(Value::as_bool).unwrap_or(false))
}

pub(crate) async fn get_account_via_provider(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    account_id: &str,
) -> Result<Value, AccountsBridgeError> {
    let mut account = call_accounts_rpc_sanitized(
        nexus_home,
        plugin_token,
        "accounts.get",
        json!({ "id": account_id }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    recompute_usage_staleness(&mut account);
    Ok(account)
}

pub(crate) async fn list_accounts_via_provider(
    nexus_home: &Path,
    plugin_token: Option<&str>,
) -> Result<(Vec<Value>, bool, bool), AccountsBridgeError> {
    if find_enabled_plugin_record(nexus_home, ACCOUNTS_PROVIDER_CAPABILITY).is_none() {
        return Ok((Vec::new(), false, false));
    }
    let val = call_accounts_rpc_sanitized(
        nexus_home,
        plugin_token,
        "accounts.list",
        json!({}),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    let mut accounts = val
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| {
            AccountsBridgeError::unavailable(
                "accounts provider returned invalid schema for 'accounts.list'",
            )
        })?;
    for acc in &mut accounts {
        recompute_usage_staleness(acc);
    }
    let can_remove = if cfg!(windows) {
        false
    } else {
        val.get("canRemove")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    };
    Ok((accounts, true, can_remove))
}

fn is_running_presence(raw: Option<&str>) -> bool {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    matches!(
        s.to_ascii_lowercase().as_str(),
        "online" | "busy" | "starting" | "waiting" | "sign_in" | "running" | "active" | "idle"
    )
}

async fn enrich_removal_agents(state: &AppState, agents: &mut [Value]) {
    if agents.is_empty() {
        return;
    }
    let agents_repo = Agents::new(&state.store);
    let runtimes_repo = AgentRuntimes::new(&state.store);
    let mut names_by_id: HashMap<String, String> = HashMap::new();
    let mut running_by_id: HashMap<String, bool> = HashMap::new();

    for entry in agents.iter() {
        let Some(agent_id) = entry.get("agentId").and_then(Value::as_str) else {
            continue;
        };
        if !names_by_id.contains_key(agent_id) {
            if let Ok(Some(row)) = agents_repo.find_by_id(agent_id).await {
                if let Some(name) = row.name.filter(|n| !n.trim().is_empty()) {
                    names_by_id.insert(agent_id.to_string(), name);
                }
            }
        }
        if !running_by_id.contains_key(agent_id) {
            if let Ok(rows) = runtimes_repo.list_for_agent(agent_id, false).await {
                let any_running = rows
                    .iter()
                    .any(|r| r.active && is_running_presence(r.presence.as_deref()));
                running_by_id.insert(agent_id.to_string(), any_running);
            }
        }
    }

    for entry in agents.iter_mut() {
        let Some(obj) = entry.as_object_mut() else {
            continue;
        };
        let Some(agent_id) = obj.get("agentId").and_then(Value::as_str).map(str::to_string) else {
            continue;
        };
        let cur_name = obj.get("name").and_then(Value::as_str).unwrap_or("");
        if cur_name.is_empty() || cur_name == agent_id {
            if let Some(resolved) = names_by_id.get(&agent_id) {
                obj.insert("name".to_string(), Value::String(resolved.clone()));
            }
        }
        if let Some(&is_running) = running_by_id.get(&agent_id) {
            let prev = obj
                .get("running")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            obj.insert("running".to_string(), Value::Bool(prev || is_running));
        }
    }
}

async fn infer_agent_harness(state: &AppState, agent_id: &str) -> Option<String> {
    let nexus_home = Path::new(state.nexus_home());
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    if let Ok((accounts, _, _)) =
        list_accounts_via_provider(nexus_home, plugin_token.as_deref()).await
    {
        let mut harnesses = HashSet::new();
        for acc in &accounts {
            let attached = acc
                .get("attachedIdentities")
                .and_then(Value::as_array)
                .is_some_and(|list| {
                    list.iter()
                        .any(|i| i.get("agentId").and_then(Value::as_str) == Some(agent_id))
                });
            if attached {
                if let Some(h) = acc.get("harness").and_then(Value::as_str) {
                    if let Ok(norm) = normalize_account_harness(h) {
                        harnesses.insert(norm);
                    }
                }
            }
        }
        if harnesses.len() == 1 {
            return harnesses.into_iter().next();
        }
    }

    let mut harnesses = HashSet::new();
    if let Ok(rows) = AgentRuntimes::new(&state.store)
        .list_for_agent(agent_id, true)
        .await
    {
        for row in rows {
            if let Ok(norm) = normalize_account_harness(&row.harness) {
                harnesses.insert(norm);
            }
        }
    }
    if harnesses.len() == 1 {
        return harnesses.into_iter().next();
    }
    if let Ok(Some(agent)) = Agents::new(&state.store).find_by_id(agent_id).await {
        if let Some(dh) = agent.default_harness.as_deref() {
            if let Ok(norm) = normalize_account_harness(dh) {
                return Some(norm);
            }
        }
    }
    None
}

async fn resolve_inherited_proxy(
    nexus_home: &Path,
    plugin_token: Option<&str>,
    agent_id: &str,
) -> (Option<String>, Option<String>) {
    if let Ok((accounts, _, _)) = list_accounts_via_provider(nexus_home, plugin_token).await {
        for acc in accounts {
            let archived = acc
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(|s| s == "archived");
            if archived {
                continue;
            }
            let Some(proxy) = acc
                .get("proxyUrl")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let attached = acc
                .get("attachedIdentities")
                .and_then(Value::as_array)
                .is_some_and(|list| {
                    list.iter()
                        .any(|i| i.get("agentId").and_then(Value::as_str) == Some(agent_id))
                });
            if attached {
                let acc_id = acc.get("id").and_then(Value::as_str).map(str::to_string);
                return (Some(proxy.to_string()), acc_id);
            }
        }
    }
    (None, None)
}

fn publish_accounts_event(state: &AppState, mut payload: Value) {
    scrub_sensitive_fields(&mut payload);
    state.core_events.publish_accounts_changed(payload, now());
}

/// Handle operator-only read queries (`accounts.list`, `accounts.get`, `accounts.removal`,
/// `accounts.login.harnesses`, `accounts.login.status`, `accounts.proxy.get`).
pub(crate) async fn handle_query(
    state: &AppState,
    request_id: String,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    if !is_strict_local_operator(caller.as_ref()) {
        return failure(
            request_id,
            codes::FORBIDDEN,
            format!(
                "operator_only: {method} requires local human operator authority (agents and remote callers are denied)"
            ),
        );
    }

    let result = match method {
        "accounts.list" => Box::pin(query_accounts_list(state)).await,
        "accounts.get" => Box::pin(query_accounts_get(state, params)).await,
        "accounts.removal" => Box::pin(query_accounts_removal(state, params)).await,
        "accounts.login.harnesses" => Box::pin(query_login_harnesses(state)).await,
        "accounts.login.status" => Box::pin(query_login_status(state, params)).await,
        "accounts.proxy.get" => Box::pin(query_identity_proxy(state, params)).await,
        _ => Err(AccountsBridgeError {
            code: codes::METHOD_NOT_FOUND,
            message: format!("unknown accounts query method: {method}"),
            data: None,
        }),
    };

    match result {
        Ok(mut val) => {
            scrub_sensitive_fields(&mut val);
            DaemonIpcResponse::success(request_id, val)
        }
        Err(err) => DaemonIpcResponse::failure(request_id, err.into_rpc_error()),
    }
}

async fn query_accounts_list(state: &AppState) -> Result<Value, AccountsBridgeError> {
    let nexus_home = Path::new(state.nexus_home());
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let (accounts, provider_available, can_remove) =
        list_accounts_via_provider(nexus_home, plugin_token.as_deref()).await?;
    Ok(json!({
        "accounts": accounts,
        "providerAvailable": provider_available,
        "canRemove": can_remove,
    }))
}

async fn query_accounts_get(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct GetParams {
        id: String,
    }
    let req: GetParams = serde_json::from_value(params)
        .map_err(|e| AccountsBridgeError::invalid_params(format!("invalid accounts.get params: {e}")))?;
    let id = validate_safe_id(&req.id, "account id")?;
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let account =
        get_account_via_provider(Path::new(state.nexus_home()), plugin_token.as_deref(), &id)
            .await?;
    Ok(json!({ "account": account }))
}

async fn query_accounts_removal(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    if cfg!(windows) {
        return Err(AccountsBridgeError::unavailable(
            "account removal is disabled on Windows",
        ));
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RemovalParams {
        id: String,
    }
    let req: RemovalParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.removal params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let signing_in = state.account_logins.is_signing_in(&id);
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let mut plan = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.removalPlan",
        json!({ "id": id, "signingIn": signing_in }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    if let Some(agents) = plan.get_mut("agents").and_then(Value::as_array_mut) {
        enrich_removal_agents(state, agents).await;
    }
    Ok(plan)
}

async fn query_login_harnesses(state: &AppState) -> Result<Value, AccountsBridgeError> {
    let harnesses = discover_registered_login_harnesses(state).await;
    Ok(json!({ "harnesses": harnesses }))
}

async fn query_login_status(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct StatusParams {
        login_id: String,
    }
    let req: StatusParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.login.status params: {e}"))
    })?;
    let login_id = validate_login_id(&req.login_id)?;
    let snap = state
        .account_logins
        .get_status(
            Path::new(state.nexus_home()),
            Some(&state.plugin_manager),
            &login_id,
        )
        .await?;
    serde_json::to_value(snap)
        .map_err(|_| AccountsBridgeError::unavailable("failed serializing login status"))
}

async fn query_identity_proxy(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct ProxyGetParams {
        agent_id: String,
    }
    let req: ProxyGetParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.proxy.get params: {e}"))
    })?;
    let agent_id = validate_safe_id(&req.agent_id, "agentId")?;
    let proxy_url = AccountBindings::new(&state.store)
        .get_agent_proxy_override(&agent_id)
        .await
        .ok()
        .flatten();
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let (inherited_proxy, inherited_from) = resolve_inherited_proxy(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        &agent_id,
    )
    .await;
    let effective = proxy_url.clone().or(inherited_proxy);
    let inherited_from_account_id = if proxy_url.is_some() {
        None
    } else {
        inherited_from
    };
    Ok(json!({
        "agentId": agent_id,
        "proxyUrl": proxy_url,
        "effectiveProxyUrl": effective,
        "inheritedFromAccountId": inherited_from_account_id,
    }))
}

/// Execute a signed `live.command` accounts mutation or sign-in control action.
/// Caller & Ed25519 `SignedOperatorProof` have already been verified by `live_command.rs`.
pub(crate) async fn handle_live_command(
    state: &AppState,
    request_id: String,
    call_id: String,
    target_digest: String,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let result = match method {
        "accounts.rename" => Box::pin(cmd_accounts_rename(state, params)).await,
        "accounts.pause" => Box::pin(cmd_accounts_pause(state, params)).await,
        "accounts.resume" => Box::pin(cmd_accounts_resume(state, params)).await,
        "accounts.usage.refresh" | "accounts.refreshUsage" => {
            Box::pin(cmd_accounts_usage_refresh(state, params)).await
        }
        "accounts.remove" => Box::pin(cmd_accounts_remove(state, params)).await,
        "accounts.proxy.set" | "accounts.setProxy" => {
            Box::pin(cmd_accounts_proxy_set(state, params)).await
        }
        "accounts.attach" => Box::pin(cmd_accounts_attach(state, params)).await,
        "accounts.detach" => Box::pin(cmd_accounts_detach(state, params)).await,
        "accounts.login.start" => Box::pin(cmd_accounts_login_start(state, params)).await,
        "accounts.login.cancel" => Box::pin(cmd_accounts_login_cancel(state, params)).await,
        _ => Err(AccountsBridgeError {
            code: codes::METHOD_NOT_FOUND,
            message: format!("unsupported accounts live command: {method}"),
            data: None,
        }),
    };

    match result {
        Ok(mut value) => {
            scrub_sensitive_fields(&mut value);
            let outcome = json!({
                "ok": true,
                "callId": call_id,
                "status": "done",
                "result": value,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome.clone());
            DaemonIpcResponse::success(request_id, outcome)
        }
        Err(err) => {
            let outcome = json!({
                "ok": false,
                "callId": call_id,
                "status": "failed",
                "code": err.code,
                "message": err.message,
                "data": err.data,
            });
            state
                .operator_proofs
                .record_command_outcome(call_id, target_digest, outcome);
            DaemonIpcResponse::failure(request_id, err.into_rpc_error())
        }
    }
}

async fn cmd_accounts_rename(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RenameParams {
        id: String,
        label: String,
    }
    let req: RenameParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.rename params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let label = validate_label(&req.label)?;
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let account = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.rename",
        json!({ "id": id, "label": label }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    publish_accounts_event(
        state,
        json!({ "reason": "renamed", "accountId": id }),
    );
    Ok(json!({ "account": account }))
}

async fn cmd_accounts_pause(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct IdParams {
        id: String,
    }
    let req: IdParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.pause params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let account = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.pause",
        json!({ "id": id }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    publish_accounts_event(state, json!({ "reason": "paused", "accountId": id }));
    Ok(json!({ "account": account }))
}

async fn cmd_accounts_resume(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct IdParams {
        id: String,
    }
    let req: IdParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.resume params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let account = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.resume",
        json!({ "id": id }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    publish_accounts_event(state, json!({ "reason": "resumed", "accountId": id }));
    Ok(json!({ "account": account }))
}

async fn cmd_accounts_usage_refresh(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct IdParams {
        id: String,
    }
    let req: IdParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.usage.refresh params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let mut account = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.refreshUsage",
        json!({ "id": id }),
        REFRESH_USAGE_TIMEOUT,
    )
    .await?;
    recompute_usage_staleness(&mut account);
    publish_accounts_event(
        state,
        json!({ "reason": "usage_refreshed", "accountId": id }),
    );
    Ok(json!({ "account": account }))
}

async fn cmd_accounts_remove(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    if cfg!(windows) {
        return Err(AccountsBridgeError::unavailable(
            "account removal is disabled on Windows",
        ));
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RemoveParams {
        id: String,
        revision: String,
    }
    let req: RemoveParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.remove params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let revision = req.revision.trim();
    if revision.is_empty() || revision.len() > 256 {
        return Err(AccountsBridgeError::invalid_params(
            "revision must be 1..=256 characters",
        ));
    }
    let (_removal_guard, signing_in) = match state.account_logins.try_begin_removal(&id) {
        Ok(guard) => (Some(guard), false),
        Err(crate::daemon::account_login::RemovalBlockReason::SigningIn) => (None, true),
        Err(crate::daemon::account_login::RemovalBlockReason::AlreadyRemoving) => {
            return Err(AccountsBridgeError {
                code: codes::CONFLICT,
                message: "account removal is already in progress".to_string(),
                data: Some(json!({ "errorCode": "changed" })),
            });
        }
    };
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    match call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.remove",
        json!({ "id": id, "revision": revision, "signingIn": signing_in }),
        REMOVE_ACCOUNT_TIMEOUT,
    )
    .await
    {
        Ok(result) => {
            publish_accounts_event(state, json!({ "reason": "removed", "accountId": id }));
            Ok(result)
        }
        Err(mut err) => {
            if err.code == codes::CONFLICT {
                if let Some(ref mut data) = err.data {
                    let is_agent_conflict = data
                        .get("errorCode")
                        .and_then(Value::as_str)
                        .is_some_and(|c| c == "agents_attached" || c == "agents_running");
                    if is_agent_conflict {
                        if let Some(agents) = data.get_mut("agents").and_then(Value::as_array_mut) {
                            enrich_removal_agents(state, agents).await;
                        }
                    }
                }
            }
            Err(err)
        }
    }
}

async fn cmd_accounts_proxy_set(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct ProxySetParams {
        id: String,
        proxy_url: Option<String>,
    }
    let req: ProxySetParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.proxy.set params: {e}"))
    })?;
    let id = validate_safe_id(&req.id, "account id")?;
    let clean_proxy = match req.proxy_url {
        None => None,
        Some(ref s) if s.trim().is_empty() => None,
        Some(ref s) => Some(validate_proxy_url(s)?),
    };
    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    let account = call_accounts_rpc_sanitized(
        Path::new(state.nexus_home()),
        plugin_token.as_deref(),
        "accounts.setProxy",
        json!({ "id": id, "proxyUrl": clean_proxy }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await?;
    publish_accounts_event(
        state,
        json!({ "reason": "proxy_updated", "accountId": id }),
    );
    Ok(json!({ "account": account }))
}

async fn cmd_accounts_attach(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct AttachParams {
        agent_id: String,
        #[serde(default)]
        account_id: Option<String>,
        #[serde(default)]
        own: Option<bool>,
        #[serde(default)]
        harness: Option<String>,
        #[serde(default)]
        replace: bool,
    }
    let req: AttachParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.attach params: {e}"))
    })?;
    let agent_id = validate_safe_id(&req.agent_id, "agentId")?;
    let nexus_home = Path::new(state.nexus_home());

    if req.own == Some(true) {
        if req.account_id.is_some() {
            return Err(AccountsBridgeError::invalid_params(
                "accounts.attach cannot set both own=true and accountId",
            ));
        }
        let harness = match req.harness.as_deref() {
            Some(h) => normalize_account_harness(h)?,
            None => infer_agent_harness(state, &agent_id).await.ok_or_else(|| {
                AccountsBridgeError::invalid_params(
                    "harness is required when selecting this computer's own login",
                )
            })?,
        };
        let detach_args = vec![
            "detach-account".to_string(),
            "--harness".to_string(),
            harness.clone(),
            "--json".to_string(),
            "--".to_string(),
            agent_id.clone(),
        ];
        let attachments = match call_identities_cli(nexus_home, &detach_args).await {
            Ok(att) => Some(att),
            Err(err)
                if err.code == codes::NOT_FOUND
                    || err.message.to_ascii_lowercase().contains("not attached")
                    || err.message.to_ascii_lowercase().contains("no attachment") =>
            {
                None
            }
            Err(err) => return Err(err),
        };
        let plugin_token = state
            .plugin_manager
            .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
        match call_accounts_rpc_sanitized(
            nexus_home,
            plugin_token.as_deref(),
            "accounts.setOwnLogin",
            json!({ "agentId": agent_id, "harness": harness, "own": true }),
            DEFAULT_RPC_TIMEOUT,
        )
        .await
        {
            Ok(_) => {}
            Err(err) if is_unsupported_own_login_error(&err) => {
                return Err(AccountsBridgeError::unavailable(
                    "installed accounts provider does not support selecting this computer's own login",
                ));
            }
            Err(err) => return Err(err),
        }
        publish_accounts_event(
            state,
            json!({
                "reason": "attached",
                "agentId": agent_id,
                "harness": harness,
                "own": true,
            }),
        );
        let mut response = Map::new();
        response.insert("agentId".to_string(), Value::String(agent_id));
        response.insert("own".to_string(), Value::Bool(true));
        response.insert("harness".to_string(), Value::String(harness));
        if let Some(att) = attachments {
            response.insert("attachments".to_string(), att);
        }
        return Ok(Value::Object(response));
    }

    let raw_account_id = req.account_id.as_deref().ok_or_else(|| {
        AccountsBridgeError::invalid_params(
            "accounts.attach requires either accountId or own=true",
        )
    })?;
    let account_id = validate_safe_id(raw_account_id, "accountId")?;

    let mut args = vec!["attach-account".to_string(), "--json".to_string()];
    if req.replace {
        args.push("--replace".to_string());
    }
    args.push("--".to_string());
    args.push(agent_id.clone());
    args.push(account_id.clone());
    let attachments = call_identities_cli(nexus_home, &args).await?;

    // Clear explicit host-login flag for the matched harness if supported by the provider.
    let matched_harness = attachments
        .get("byHarness")
        .and_then(Value::as_object)
        .and_then(|map| {
            map.iter()
                .find(|(_, v)| v.as_str() == Some(account_id.as_str()))
                .and_then(|(h, _)| normalize_account_harness(h).ok())
        });
    if let Some(h) = matched_harness {
        let plugin_token = state
            .plugin_manager
            .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
        if let Err(err) = call_accounts_rpc_sanitized(
            nexus_home,
            plugin_token.as_deref(),
            "accounts.setOwnLogin",
            json!({ "agentId": agent_id, "harness": h, "own": false }),
            DEFAULT_RPC_TIMEOUT,
        )
        .await
        {
            if !is_unsupported_own_login_error(&err) {
                return Err(err);
            }
        }
    }

    publish_accounts_event(
        state,
        json!({
            "reason": if req.replace { "switched" } else { "attached" },
            "agentId": agent_id,
            "accountId": account_id,
        }),
    );
    Ok(json!({ "attachments": attachments }))
}

async fn cmd_accounts_detach(state: &AppState, params: Value) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct DetachParams {
        agent_id: String,
        harness: String,
    }
    let req: DetachParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.detach params: {e}"))
    })?;
    let agent_id = validate_safe_id(&req.agent_id, "agentId")?;
    let canonical_harness = normalize_account_harness(&req.harness)?;
    let nexus_home = Path::new(state.nexus_home());

    let args = vec![
        "detach-account".to_string(),
        "--harness".to_string(),
        canonical_harness.clone(),
        "--json".to_string(),
        "--".to_string(),
        agent_id.clone(),
    ];
    let attachments = call_identities_cli(nexus_home, &args).await?;

    let plugin_token = state
        .plugin_manager
        .db_token_for_capability(ACCOUNTS_PROVIDER_CAPABILITY);
    if let Err(err) = call_accounts_rpc_sanitized(
        nexus_home,
        plugin_token.as_deref(),
        "accounts.setOwnLogin",
        json!({ "agentId": agent_id, "harness": canonical_harness, "own": true }),
        DEFAULT_RPC_TIMEOUT,
    )
    .await
    {
        if !is_unsupported_own_login_error(&err) {
            return Err(err);
        }
    }

    publish_accounts_event(
        state,
        json!({
            "reason": "detached",
            "agentId": agent_id,
            "harness": canonical_harness,
        }),
    );
    Ok(json!({ "attachments": attachments }))
}

async fn cmd_accounts_login_start(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct LoginStartParams {
        harness: String,
        #[serde(default)]
        label: Option<String>,
        #[serde(default)]
        account_id: Option<String>,
        #[serde(default)]
        proxy_url: Option<Option<String>>,
        #[serde(default)]
        prefer_device_code: bool,
    }
    let req: LoginStartParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.login.start params: {e}"))
    })?;
    let harness = canonical_login_harness(&req.harness).ok_or_else(|| {
        AccountsBridgeError::invalid_params(format!(
            "unsupported harness '{}' (expected claude, codex, antigravity, opencode, or hermes)",
            req.harness.trim()
        ))
    })?;
    let label = match req.label.as_deref() {
        Some(l) => Some(validate_label(l)?),
        None => None,
    };
    let account_id = match req.account_id.as_deref() {
        Some(aid) => Some(validate_safe_id(aid, "accountId")?),
        None => None,
    };
    let proxy_url = match req.proxy_url {
        None => None,
        Some(None) => Some(None),
        Some(Some(ref s)) if s.trim().is_empty() => Some(None),
        Some(Some(ref s)) => Some(Some(validate_proxy_url(s)?)),
    };

    let snap = state
        .account_logins
        .start(
            Path::new(state.nexus_home()),
            Some(&state.plugin_manager),
            StartLoginRequest {
                harness,
                label,
                account_id,
                proxy_url,
                prefer_device_code: req.prefer_device_code,
            },
        )
        .await?;
    let mut val = serde_json::to_value(&snap)
        .map_err(|_| AccountsBridgeError::unavailable("failed serializing login start snapshot"))?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
    }
    Ok(val)
}

async fn cmd_accounts_login_cancel(
    state: &AppState,
    params: Value,
) -> Result<Value, AccountsBridgeError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct CancelParams {
        login_id: String,
    }
    let req: CancelParams = serde_json::from_value(params).map_err(|e| {
        AccountsBridgeError::invalid_params(format!("invalid accounts.login.cancel params: {e}"))
    })?;
    let login_id = validate_login_id(&req.login_id)?;
    let snap = state
        .account_logins
        .cancel(
            Path::new(state.nexus_home()),
            Some(&state.plugin_manager),
            &login_id,
        )
        .await?;
    serde_json::to_value(snap)
        .map_err(|_| AccountsBridgeError::unavailable("failed serializing login cancel snapshot"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounts_bridge_env_hands_windows_claude_cmd_to_accounts_plugin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bin_dir = dir.path().join("bin");
        fs::create_dir_all(&bin_dir).expect("mkdir bin");
        let claude_cmd = bin_dir.join("claude.cmd");
        fs::write(&claude_cmd, "@echo off\r\n").expect("write claude.cmd");

        let source_env = vec![
            ("Path".to_string(), bin_dir.to_string_lossy().into_owned()),
            (
                "ComSpec".to_string(),
                r"C:\Windows\System32\cmd.exe".to_string(),
            ),
        ];
        let env_map: HashMap<String, String> =
            accounts_bridge_plugin_env_entries(&source_env, true, dir.path(), None)
                .into_iter()
                .collect();
        assert_eq!(
            env_map.get("NEXUS_ACCOUNTS_CLAUDE_BIN").map(String::as_str),
            Some(claude_cmd.to_string_lossy().as_ref())
        );
    }

    #[test]
    fn accounts_bridge_env_injects_plugin_db_token_only_when_supplied() {
        let dir = tempfile::tempdir().expect("tempdir");
        let source_env = vec![
            ("PATH".to_string(), "/usr/bin:/bin".to_string()),
            (
                "NEXUS_PLUGIN_DB_TOKEN".to_string(),
                "nx_plg_stale_inherited".to_string(),
            ),
        ];
        let with_tok: HashMap<String, String> = accounts_bridge_plugin_env_entries(
            &source_env,
            false,
            dir.path(),
            Some("  nx_plg_accounts_live  "),
        )
        .into_iter()
        .collect();
        assert_eq!(
            with_tok.get("NEXUS_PLUGIN_DB_TOKEN").map(String::as_str),
            Some("nx_plg_accounts_live")
        );

        let without_tok: HashMap<String, String> =
            accounts_bridge_plugin_env_entries(&source_env, false, dir.path(), None)
                .into_iter()
                .collect();
        assert!(!without_tok.contains_key("NEXUS_PLUGIN_DB_TOKEN"));
    }
}
