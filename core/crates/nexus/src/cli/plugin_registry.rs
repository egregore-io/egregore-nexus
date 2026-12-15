//! Neutral Nexus plugin registry and lifecycle seam (T-1310 §8).
//!
//! Manages official and third-party CLI/capability plugins staged under `$NEXUS_HOME/plugins/<id>/`
//! with an atomic `0600` registry at `$NEXUS_HOME/plugins/registry.json`, activated into
//! `$NEXUS_HOME/bin/nexus-<cliSubcommand>` for T-1333 Seam 1 pass-through.
//!
//! Strictly provider-agnostic: Nexus Core never hardcodes or names any third-party plugin.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use nexus_common::now;
use nexus_contracts::{
    codes, ContractError, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::cli::external_subcommand::{is_builtin_subcommand, is_valid_external_subcommand_name};
use crate::daemon::daemon_ipc::call_daemon_ipc;

pub const PLUGIN_MANIFEST_FILENAME: &str = "nexus-plugin.json";
pub const PLUGIN_REGISTRY_FILENAME: &str = "registry.json";
pub const ACCOUNTS_PROVIDER_CAPABILITY: &str = "accounts.provider";
pub const NEXUS_RELEASE_VERSION: &str = match option_env!("NEXUS_RELEASE_VERSION") {
    Some(v) => v,
    None => "8.3.29",
};

const MAX_MANIFEST_BYTES: u64 = 128 * 1024;
const MAX_PLUGIN_FILE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_GATEWAY_HTTP_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayPermissionsRequirement {
    pub module: String,
    pub min_version: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRequires {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway_permissions: Option<GatewayPermissionsRequirement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_nexus_version: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginLifecycleHooks {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_enable: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_disable: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_remove: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginManifest {
    pub schema_version: u32,
    pub id: String,
    pub package: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli_subcommand: Option<String>,
    pub binary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<String>,
    #[serde(default)]
    pub requires: PluginRequires,
    #[serde(default)]
    pub lifecycle: PluginLifecycleHooks,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_protocol: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginState {
    Installed,
    Enabled,
    Disabled,
}

impl PluginState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Installed => "installed",
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRecord {
    pub id: String,
    pub state: PluginState,
    pub state_dir: String,
    pub install_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activated_binary: Option<String>,
    pub installed_at: i64,
    pub updated_at: i64,
    pub manifest: PluginManifest,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRegistryFile {
    pub schema_version: u32,
    #[serde(default)]
    pub plugins: BTreeMap<String, PluginRecord>,
}

impl PluginRegistryFile {
    fn empty() -> Self {
        Self {
            schema_version: 1,
            plugins: BTreeMap::new(),
        }
    }
}

fn err_invalid(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: msg.into(),
    }
}

fn err_conflict(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::CONFLICT,
        message: msg.into(),
    }
}

fn err_internal(msg: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: msg.into(),
    }
}

pub fn plugins_root(nexus_home: &Path) -> PathBuf {
    nexus_home.join("plugins")
}

pub fn registry_path(nexus_home: &Path) -> PathBuf {
    plugins_root(nexus_home).join(PLUGIN_REGISTRY_FILENAME)
}

pub fn load_registry(nexus_home: &Path) -> Result<PluginRegistryFile, ContractError> {
    let path = registry_path(nexus_home);
    match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(PluginRegistryFile::empty()),
        Err(e) => Err(err_internal(format!(
            "cannot inspect plugin registry {}: {e}",
            path.display()
        ))),
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(err_invalid(format!(
                    "plugin registry {} must be a regular non-symlink file",
                    path.display()
                )));
            }
            let bytes = read_regular_file_bounded(&path, 4 * 1024 * 1024)?;
            let parsed: PluginRegistryFile = serde_json::from_slice(&bytes).map_err(|e| {
                err_internal(format!(
                    "corrupt plugin registry {}: {e}",
                    path.display()
                ))
            })?;
            Ok(parsed)
        }
    }
}

fn save_registry(nexus_home: &Path, registry: &PluginRegistryFile) -> Result<(), ContractError> {
    let dir = plugins_root(nexus_home);
    ensure_dir_0700(&dir)?;
    let path = registry_path(nexus_home);
    let data = serde_json::to_vec_pretty(registry)
        .map_err(|e| err_internal(format!("serialize plugin registry: {e}")))?;
    atomic_write_0600(&path, &data)
}

/// Return true if any enabled plugin in `$NEXUS_HOME/plugins/registry.json` declares
/// `"accounts.provider"`. Strictly provider-agnostic.
pub fn has_enabled_accounts_provider(nexus_home: &Path) -> bool {
    enabled_accounts_provider(nexus_home).is_some()
}

/// Return the currently enabled `"accounts.provider"` plugin record, if any.
pub fn enabled_accounts_provider(nexus_home: &Path) -> Option<PluginRecord> {
    let reg = load_registry(nexus_home).ok()?;
    reg.plugins
        .into_values()
        .find(|rec| {
            rec.state == PluginState::Enabled
                && rec
                    .manifest
                    .capabilities
                    .iter()
                    .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY)
        })
}

/// Return the plugin id if `subcommand` belongs to a disabled (or installed-but-not-enabled)
/// plugin in `$NEXUS_HOME/plugins/registry.json`, so Seam 1 can emit an actionable message.
pub fn disabled_plugin_for_subcommand(nexus_home: &Path, subcommand: &str) -> Option<String> {
    let reg = load_registry(nexus_home).ok()?;
    reg.plugins.into_values().find_map(|rec| {
        if rec.state != PluginState::Enabled
            && rec.manifest.cli_subcommand.as_deref() == Some(subcommand)
        {
            Some(rec.id)
        } else {
            None
        }
    })
}

fn is_valid_plugin_id(id: &str) -> bool {
    is_valid_external_subcommand_name(id)
}

fn is_valid_sha256_hex(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

fn validate_relative_path(raw: &str) -> Result<PathBuf, ContractError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return Err(err_invalid(format!(
            "plugin manifest path '{raw}' must be a clean relative path"
        )));
    }
    let path = PathBuf::from(trimmed);
    let mut count = 0usize;
    for comp in path.components() {
        match comp {
            Component::Normal(_) => count += 1,
            _ => {
                return Err(err_invalid(format!(
                    "plugin manifest path '{raw}' contains disallowed component"
                )));
            }
        }
    }
    if count == 0 {
        return Err(err_invalid("plugin manifest path cannot be empty"));
    }
    Ok(path)
}

fn validate_state_dir_name(raw: &str) -> Result<String, ContractError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return Err(err_invalid(format!(
            "invalid plugin stateDir '{raw}' (must be a single safe directory name under NEXUS_HOME)"
        )));
    }
    if matches!(
        trimmed,
        "bin" | "plugins" | "daemon" | "gateway" | "logs" | "tmp"
    ) {
        return Err(err_invalid(format!(
            "plugin stateDir '{trimmed}' conflicts with reserved NEXUS_HOME directory"
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_manifest(manifest: &PluginManifest) -> Result<(), ContractError> {
    if manifest.schema_version != 1 {
        return Err(err_invalid(format!(
            "unsupported plugin manifest schemaVersion {} (expected 1)",
            manifest.schema_version
        )));
    }
    if !is_valid_plugin_id(&manifest.id) {
        return Err(err_invalid(format!(
            "invalid plugin id '{}' (must match ^[a-z0-9][a-z0-9-]{{0,31}}$)",
            manifest.id
        )));
    }
    if manifest.package.trim().is_empty() || manifest.package.len() > 128 {
        return Err(err_invalid("plugin package name must be 1..=128 chars"));
    }
    semver::Version::parse(&manifest.version)
        .map_err(|e| err_invalid(format!("invalid plugin semver '{}': {e}", manifest.version)))?;

    if let Some(sub) = &manifest.cli_subcommand {
        if !is_valid_external_subcommand_name(sub) {
            return Err(err_invalid(format!(
                "invalid cliSubcommand '{sub}' (must match ^[a-z0-9][a-z0-9-]{{0,31}}$)"
            )));
        }
        if is_builtin_subcommand(sub) {
            return Err(err_invalid(format!(
                "plugin cliSubcommand '{sub}' cannot shadow a built-in nexus subcommand"
            )));
        }
    }

    let bin_rel = validate_relative_path(&manifest.binary)?;
    if manifest.files.is_empty() {
        return Err(err_invalid(
            "plugin manifest must declare SHA-256 hashes in 'files'",
        ));
    }
    let bin_key = bin_rel.to_string_lossy().into_owned();
    if !manifest.files.contains_key(&bin_key) {
        return Err(err_invalid(format!(
            "plugin binary '{bin_key}' must have a SHA-256 entry in manifest.files"
        )));
    }
    for (rel, digest) in &manifest.files {
        validate_relative_path(rel)?;
        if !is_valid_sha256_hex(digest) {
            return Err(err_invalid(format!(
                "invalid SHA-256 digest for '{rel}' in manifest.files"
            )));
        }
    }

    if let Some(state_dir) = &manifest.state_dir {
        validate_state_dir_name(state_dir)?;
    }

    if let Some(min_ver) = &manifest.requires.min_nexus_version {
        check_min_nexus_version(min_ver)?;
    }

    Ok(())
}

fn check_min_nexus_version(min_raw: &str) -> Result<(), ContractError> {
    let required = semver::Version::parse(min_raw.trim())
        .map_err(|e| err_invalid(format!("invalid requires.minNexusVersion '{min_raw}': {e}")))?;
    let current_str = if required.major == 0 {
        env!("CARGO_PKG_VERSION").to_string()
    } else {
        std::env::var("NEXUS_RELEASE_VERSION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| NEXUS_RELEASE_VERSION.to_string())
    };
    let current = semver::Version::parse(current_str.trim()).map_err(|e| {
        err_internal(format!(
            "invalid current Nexus version '{current_str}': {e}"
        ))
    })?;
    if current < required {
        return Err(err_invalid(format!(
            "plugin requires Nexus >= {required}, but this installation is {current}"
        )));
    }
    Ok(())
}

fn sha256_file(path: &Path) -> Result<String, ContractError> {
    let mut file = open_regular_nofollow(path)?;
    let meta = file.metadata().map_err(|e| {
        err_internal(format!("stat {} failed: {e}", path.display()))
    })?;
    if !meta.file_type().is_file() {
        return Err(err_invalid(format!("{} is not a regular file", path.display())));
    }
    if meta.len() > MAX_PLUGIN_FILE_BYTES {
        return Err(err_invalid(format!(
            "{} exceeds maximum plugin file size",
            path.display()
        )));
    }
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 32 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| err_internal(format!("read {} failed: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn open_regular_nofollow(path: &Path) -> Result<File, ContractError> {
    let meta = fs::symlink_metadata(path).map_err(|e| {
        err_invalid(format!("cannot inspect {}: {e}", path.display()))
    })?;
    if meta.file_type().is_symlink() {
        return Err(err_invalid(format!(
            "refusing symlink in plugin package: {}",
            path.display()
        )));
    }
    if !meta.file_type().is_file() {
        return Err(err_invalid(format!(
            "refusing non-regular file in plugin package: {}",
            path.display()
        )));
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    opts.open(path)
        .map_err(|e| err_invalid(format!("cannot open {}: {e}", path.display())))
}

fn read_regular_file_bounded(path: &Path, max_bytes: u64) -> Result<Vec<u8>, ContractError> {
    let file = open_regular_nofollow(path)?;
    let meta = file
        .metadata()
        .map_err(|e| err_internal(format!("stat {}: {e}", path.display())))?;
    if meta.len() > max_bytes {
        return Err(err_invalid(format!(
            "{} exceeds maximum allowed size ({max_bytes} bytes)",
            path.display()
        )));
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| err_internal(format!("read {}: {e}", path.display())))?;
    if bytes.len() as u64 > max_bytes {
        return Err(err_invalid(format!(
            "{} exceeds maximum allowed size ({max_bytes} bytes)",
            path.display()
        )));
    }
    Ok(bytes)
}

fn ensure_dir_0700(dir: &Path) -> Result<(), ContractError> {
    fs::create_dir_all(dir)
        .map_err(|e| err_internal(format!("create directory {}: {e}", dir.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| err_internal(format!("chmod 0700 {}: {e}", dir.display())))?;
    }
    Ok(())
}

fn atomic_write_mode(path: &Path, data: &[u8], mode: u32) -> Result<(), ContractError> {
    let parent = path
        .parent()
        .ok_or_else(|| err_internal("missing parent directory"))?;
    ensure_dir_0700(parent)?;
    let tmp = parent.join(format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file"),
        uuid::Uuid::new_v4()
    ));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode).custom_flags(libc::O_NOFOLLOW);
    }
    let mut f = opts
        .open(&tmp)
        .map_err(|e| err_internal(format!("create temp {}: {e}", tmp.display())))?;
    f.write_all(data)
        .and_then(|()| f.sync_all())
        .map_err(|e| {
            let _ = fs::remove_file(&tmp);
            err_internal(format!("write temp {}: {e}", tmp.display()))
        })?;
    drop(f);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode));
    }
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        err_internal(format!("atomic rename to {}: {e}", path.display()))
    })?;
    Ok(())
}

fn atomic_write_0600(path: &Path, data: &[u8]) -> Result<(), ContractError> {
    atomic_write_mode(path, data, 0o600)
}

fn atomic_copy_verified_file(src: &Path, dst: &Path, expected_sha256: &str, executable: bool) -> Result<(), ContractError> {
    let bytes = read_regular_file_bounded(src, MAX_PLUGIN_FILE_BYTES)?;
    let actual = hex::encode(Sha256::digest(&bytes));
    if !actual.eq_ignore_ascii_case(expected_sha256) {
        return Err(err_invalid(format!(
            "SHA-256 mismatch for {}: expected {expected_sha256}, got {actual}",
            src.display()
        )));
    }
    atomic_write_mode(dst, &bytes, if executable { 0o700 } else { 0o600 })
}

fn is_remote_url(source: &str) -> bool {
    let lower = source.trim().to_ascii_lowercase();
    lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("ftp://")
        || lower.starts_with("ssh://")
        || lower.starts_with("git://")
}

/// Resolve loopback Gateway host & port from `$NEXUS_GATEWAY_URL` or `$NEXUS_HOME/gateway.json`.
pub fn resolve_loopback_gateway_addr(nexus_home: &Path) -> Result<(String, u16), ContractError> {
    if let Ok(raw) = std::env::var("NEXUS_GATEWAY_URL") {
        if !raw.trim().is_empty() {
            return parse_loopback_url(raw.trim());
        }
    }
    let gw_file = nexus_home.join("gateway.json");
    let bytes = read_regular_file_bounded(&gw_file, 64 * 1024).map_err(|_| {
        err_invalid(format!(
            "missing compatible Nexus Gateway permissions module: {} not found (start Nexus Gateway >= 8.3.4 first)",
            gw_file.display()
        ))
    })?;
    let doc: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
        err_invalid(format!(
            "invalid Gateway discovery file {}: {e}",
            gw_file.display()
        ))
    })?;
    if let Some(url) = doc.get("url").and_then(|v| v.as_str()) {
        return parse_loopback_url(url);
    }
    let port = doc
        .get("port")
        .and_then(|v| v.as_u64())
        .and_then(|p| u16::try_from(p).ok())
        .ok_or_else(|| {
            err_invalid("Gateway discovery file missing loopback port/url".to_string())
        })?;
    let host = doc
        .get("host")
        .and_then(|v| v.as_str())
        .unwrap_or("127.0.0.1");
    parse_loopback_url(&format!("http://{host}:{port}"))
}

fn parse_loopback_url(raw: &str) -> Result<(String, u16), ContractError> {
    let rest = raw
        .strip_prefix("http://")
        .ok_or_else(|| err_invalid(format!("Gateway URL '{raw}' must be loopback http://")))?;
    let host_port = rest.split('/').next().unwrap_or("");
    let (host, port_str) = if let Some(after_bracket) = host_port.strip_prefix('[') {
        let (h, p) = after_bracket
            .split_once("]:")
            .ok_or_else(|| err_invalid(format!("invalid IPv6 Gateway URL '{raw}'")))?;
        (h, p)
    } else {
        host_port
            .rsplit_once(':')
            .ok_or_else(|| err_invalid(format!("Gateway URL '{raw}' must specify a port")))?
    };
    let is_loopback = matches!(host, "127.0.0.1" | "localhost" | "::1");
    if !is_loopback {
        return Err(err_invalid(format!(
            "refusing non-loopback Gateway host '{host}' for Gateway permissions compatibility check"
        )));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| err_invalid(format!("invalid Gateway port in '{raw}'")))?;
    let connect_host = if host == "localhost" {
        "127.0.0.1".to_string()
    } else {
        host.to_string()
    };
    Ok((connect_host, port))
}

async fn http_get_json_loopback(
    host: &str,
    port: u16,
    path: &str,
) -> Result<(u16, serde_json::Value), ContractError> {
    let addr = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let mut stream = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(&addr))
        .await
        .map_err(|_| err_invalid(format!("timed out connecting to Nexus Gateway at {addr}")))?
        .map_err(|e| {
            err_invalid(format!(
                "Nexus Gateway is unreachable at {addr} (Gateway permissions module check failed): {e}"
            ))
        })?;
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nAccept: application/json\r\n\r\n"
    );
    tokio::time::timeout(Duration::from_secs(3), stream.write_all(req.as_bytes()))
        .await
        .map_err(|_| err_invalid("timed out writing to Nexus Gateway"))?
        .map_err(|e| err_invalid(format!("write to Nexus Gateway failed: {e}")))?;

    let mut raw = Vec::new();
    let mut limited = stream.take((MAX_GATEWAY_HTTP_BYTES + 1) as u64);
    tokio::time::timeout(Duration::from_secs(3), limited.read_to_end(&mut raw))
        .await
        .map_err(|_| err_invalid("timed out reading from Nexus Gateway"))?
        .map_err(|e| err_invalid(format!("read from Nexus Gateway failed: {e}")))?;
    if raw.len() > MAX_GATEWAY_HTTP_BYTES {
        return Err(err_invalid("Gateway response exceeded safety limit"));
    }
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| err_invalid("malformed HTTP response from Nexus Gateway"))?;
    let head = std::str::from_utf8(&raw[..sep])
        .map_err(|_| err_invalid("non-UTF8 HTTP header from Nexus Gateway"))?;
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| err_invalid("missing HTTP status from Nexus Gateway"))?;
    let body_bytes = &raw[sep + 4..];
    let body_decoded = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunked_body(body_bytes)?
    } else {
        body_bytes.to_vec()
    };
    let json: serde_json::Value = serde_json::from_slice(&body_decoded)
        .map_err(|e| err_invalid(format!("invalid JSON from Nexus Gateway {path}: {e}")))?;
    Ok((status, json))
}

fn decode_chunked_body(mut input: &[u8]) -> Result<Vec<u8>, ContractError> {
    let mut out = Vec::new();
    loop {
        let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_line = std::str::from_utf8(&input[..crlf])
            .map_err(|_| err_invalid("invalid chunked header"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_line, 16)
            .map_err(|_| err_invalid("invalid chunked size"))?;
        input = &input[crlf + 2..];
        if size == 0 {
            break;
        }
        if input.len() < size + 2 {
            return Err(err_invalid("truncated chunked response"));
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size + 2..];
    }
    Ok(out)
}

/// Verify loopback Gateway exposes a compatible `authorize()` permissions module.
pub async fn verify_gateway_permissions(
    nexus_home: &Path,
    req: &GatewayPermissionsRequirement,
) -> Result<(), ContractError> {
    let (host, port) = resolve_loopback_gateway_addr(nexus_home)?;
    let cap_res = http_get_json_loopback(&host, port, "/api/v1/capabilities").await;
    if let Ok((200, doc)) = cap_res {
        if let Some(perm) = doc
            .pointer("/protocol/surfaces/permissions")
            .or_else(|| doc.pointer("/data/protocol/surfaces/permissions"))
        {
            let module = perm.get("module").and_then(|v| v.as_str()).unwrap_or("");
            let version = perm.get("version").and_then(|v| v.as_u64()).unwrap_or(0);
            let authorize = perm
                .get("authorize")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let module_compatible = module == req.module
                || ((module == "permissions" || module == "t1234")
                    && (req.module == "permissions" || req.module == "t1234"));
            if module_compatible && version >= req.min_version && authorize {
                return Ok(());
            }
            return Err(err_invalid(format!(
                "incompatible Gateway permission module: need module='{}' version>={} authorize=true, found module='{}' version={} authorize={}",
                req.module, req.min_version, module, version, authorize
            )));
        }
    }

    let (status, health) = http_get_json_loopback(&host, port, "/api/v1/health").await?;
    if status == 200 {
        let version = health
            .get("permissionsVersion")
            .or_else(|| health.pointer("/data/permissionsVersion"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if (req.module == "permissions" || req.module == "t1234") && version >= req.min_version {
            return Ok(());
        }
    }

    Err(err_invalid(format!(
        "refusing plugin operation: Nexus Gateway at http://{host}:{port} does not advertise compatible Gateway permissions module '{}' >= v{} (upgrade/start Nexus Gateway >= 8.3.4)",
        req.module, req.min_version
    )))
}

fn unpack_local_source_to_staging(
    source: &str,
    expected_archive_sha256: Option<&str>,
    staging_root: &Path,
) -> Result<PathBuf, ContractError> {
    if is_remote_url(source) {
        return Err(err_invalid(
            "nexus plugins add v1 accepts only a local directory or local .tar.gz/.zip archive (remote URLs are not permitted)",
        ));
    }
    let src_path = PathBuf::from(source);
    let meta = fs::symlink_metadata(&src_path).map_err(|e| {
        err_invalid(format!("cannot access plugin source '{}': {e}", source))
    })?;
    if meta.file_type().is_symlink() {
        return Err(err_invalid(format!(
            "refusing symlink plugin source '{}'",
            source
        )));
    }
    if meta.is_dir() {
        if expected_archive_sha256.is_some() {
            return Err(err_invalid(
                "--sha256 applies only to local .tar.gz/.zip archive sources",
            ));
        }
        return Ok(src_path);
    }
    if !meta.is_file() {
        return Err(err_invalid(format!(
            "plugin source '{}' must be a local directory or archive file",
            source
        )));
    }
    if let Some(pin) = expected_archive_sha256 {
        if !is_valid_sha256_hex(pin) {
            return Err(err_invalid("--sha256 must be a 64-character hex digest"));
        }
        let actual = sha256_file(&src_path)?;
        if !actual.eq_ignore_ascii_case(pin) {
            return Err(err_invalid(format!(
                "archive SHA-256 mismatch for '{}': expected {pin}, got {actual}",
                src_path.display()
            )));
        }
    }

    ensure_dir_0700(staging_root)?;
    let lower = src_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let status = if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
        Command::new("tar")
            .args(["-xzf"])
            .arg(&src_path)
            .arg("-C")
            .arg(staging_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .status()
            .map_err(|e| err_internal(format!("failed to execute tar: {e}")))?
    } else if lower.ends_with(".zip") {
        Command::new("unzip")
            .args(["-q", "-o"])
            .arg(&src_path)
            .arg("-d")
            .arg(staging_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .status()
            .map_err(|e| err_internal(format!("failed to execute unzip: {e}")))?
    } else {
        return Err(err_invalid(format!(
            "unsupported archive format '{}' (expected local dir, .tar.gz, .tgz, or .zip)",
            src_path.display()
        )));
    };
    if !status.success() {
        return Err(err_invalid(format!(
            "failed to extract plugin archive '{}'",
            src_path.display()
        )));
    }

    // Support archives that wrap files in one top-level directory or place manifest at root.
    if staging_root.join(PLUGIN_MANIFEST_FILENAME).exists() {
        return Ok(staging_root.to_path_buf());
    }
    let mut dirs = Vec::new();
    for entry in fs::read_dir(staging_root)
        .map_err(|e| err_internal(format!("read staging dir: {e}")))?
    {
        let entry = entry.map_err(|e| err_internal(format!("read staging entry: {e}")))?;
        let m = entry
            .metadata()
            .map_err(|e| err_internal(format!("stat staging entry: {e}")))?;
        if m.is_dir() && entry.path().join(PLUGIN_MANIFEST_FILENAME).exists() {
            dirs.push(entry.path());
        }
    }
    if dirs.len() == 1 {
        return Ok(dirs.remove(0));
    }
    Err(err_invalid(format!(
        "plugin archive '{}' missing {}",
        src_path.display(),
        PLUGIN_MANIFEST_FILENAME
    )))
}

fn check_enable_conflicts(
    registry: &PluginRegistryFile,
    candidate: &PluginManifest,
) -> Result<(), ContractError> {
    let wants_accounts_provider = candidate
        .capabilities
        .iter()
        .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY);
    for (other_id, rec) in &registry.plugins {
        if other_id == &candidate.id || rec.state != PluginState::Enabled {
            continue;
        }
        if let (Some(sub_a), Some(sub_b)) = (
            candidate.cli_subcommand.as_deref(),
            rec.manifest.cli_subcommand.as_deref(),
        ) {
            if sub_a == sub_b {
                return Err(err_conflict(format!(
                    "enabled plugin '{}' already owns CLI subcommand '{}'",
                    other_id, sub_a
                )));
            }
        }
        if wants_accounts_provider
            && rec
                .manifest
                .capabilities
                .iter()
                .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY)
        {
            return Err(err_conflict(format!(
                "enabled plugin '{}' already provides capability '{}'; disable or remove it first",
                other_id, ACCOUNTS_PROVIDER_CAPABILITY
            )));
        }
    }
    Ok(())
}

fn run_lifecycle_hook(
    binary: &Path,
    hook_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
    extra_args: &[&str],
) -> Result<(), ContractError> {
    if hook_args.is_empty() {
        return Ok(());
    }
    let mut cmd = Command::new(binary);
    cmd.args(hook_args).args(extra_args);
    cmd.env_clear();
    if let Ok(path) = std::env::var("PATH") {
        cmd.env("PATH", path);
    }
    if let Ok(home) = std::env::var("HOME") {
        cmd.env("HOME", home);
    }
    if let Ok(gw) = std::env::var("NEXUS_GATEWAY_URL") {
        cmd.env("NEXUS_GATEWAY_URL", gw);
    }
    if let Ok(term) = std::env::var("TERM") {
        cmd.env("TERM", term);
    }
    cmd.env("NEXUS_HOME", nexus_home);
    cmd.env("NEXUS_BIN", nexus_bin);
    cmd.stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let status = cmd.status().map_err(|e| {
        err_internal(format!(
            "failed to invoke plugin lifecycle hook {} {:?}: {e}",
            binary.display(),
            hook_args
        ))
    })?;
    if !status.success() {
        return Err(err_invalid(format!(
            "plugin lifecycle hook {:?} exited with status {}",
            hook_args,
            status.code().unwrap_or(1)
        )));
    }
    Ok(())
}

async fn notify_daemon_provider_lifecycle(
    nexus_home: &Path,
    method: &str,
    params: serde_json::Value,
) {
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: format!("plugin-{}", uuid::Uuid::new_v4()),
        token: String::new(),
        caller: Some(DaemonIpcCaller {
            name: Some(crate::local_operator::display_name()),
            project: "default".to_string(),
            session_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.to_string()),
            agent_id: None,
            runtime_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.to_string()),
            client_key: None,
            kind: Kind::Human,
            tier: Tier::Admin,
            locality: Locality::Local,
            access: Some("local".to_string()),
            principal_id: Some("local:operator".to_string()),
            device_authority: None,
        }),
        call: DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    let _ = call_daemon_ipc(nexus_home, req, Duration::from_secs(3)).await;
}

/// Install a plugin from a local directory or local `.tar.gz`/`.zip` archive.
pub async fn add_plugin(
    nexus_home: &Path,
    source: &str,
    expected_sha256: Option<&str>,
    no_enable: bool,
    yes: bool,
    nexus_bin: &Path,
) -> Result<PluginRecord, ContractError> {
    let staging = plugins_root(nexus_home).join(format!(".staging-{}", uuid::Uuid::new_v4()));
    let result = async {
        let pkg_dir = unpack_local_source_to_staging(source, expected_sha256, &staging)?;
        let manifest_path = pkg_dir.join(PLUGIN_MANIFEST_FILENAME);
        let manifest_bytes = read_regular_file_bounded(&manifest_path, MAX_MANIFEST_BYTES)
            .map_err(|e| {
                err_invalid(format!(
                    "cannot read {} from plugin source: {}",
                    PLUGIN_MANIFEST_FILENAME, e.message
                ))
            })?;
        let manifest: PluginManifest = serde_json::from_slice(&manifest_bytes)
            .map_err(|e| err_invalid(format!("invalid {}: {e}", PLUGIN_MANIFEST_FILENAME)))?;
        validate_manifest(&manifest)?;

        if let Some(gw_req) = &manifest.requires.gateway_permissions {
            verify_gateway_permissions(nexus_home, gw_req).await?;
        }

        let mut registry = load_registry(nexus_home)?;
        if !no_enable {
            check_enable_conflicts(&registry, &manifest)?;
        }

        let install_dir = plugins_root(nexus_home).join(&manifest.id);
        let temp_install =
            plugins_root(nexus_home).join(format!(".install-{}-{}", manifest.id, uuid::Uuid::new_v4()));
        ensure_dir_0700(&temp_install)?;

        let copy_res = (|| -> Result<(), ContractError> {
            atomic_write_0600(&temp_install.join(PLUGIN_MANIFEST_FILENAME), &manifest_bytes)?;
            let bin_rel = validate_relative_path(&manifest.binary)?;
            for (rel_str, expected_digest) in &manifest.files {
                let rel = validate_relative_path(rel_str)?;
                let src_file = pkg_dir.join(&rel);
                let dst_file = temp_install.join(&rel);
                if let Some(parent) = dst_file.parent() {
                    ensure_dir_0700(parent)?;
                }
                let is_exec = rel == bin_rel;
                atomic_copy_verified_file(&src_file, &dst_file, expected_digest, is_exec)?;
            }
            Ok(())
        })();

        if let Err(err) = copy_res {
            let _ = fs::remove_dir_all(&temp_install);
            return Err(err);
        }

        if install_dir.exists() {
            fs::remove_dir_all(&install_dir).map_err(|e| {
                let _ = fs::remove_dir_all(&temp_install);
                err_internal(format!(
                    "replace existing plugin dir {}: {e}",
                    install_dir.display()
                ))
            })?;
        }
        fs::rename(&temp_install, &install_dir).map_err(|e| {
            let _ = fs::remove_dir_all(&temp_install);
            err_internal(format!(
                "finalize plugin dir {}: {e}",
                install_dir.display()
            ))
        })?;

        let ts = now();
        let state_dir = manifest
            .state_dir
            .clone()
            .unwrap_or_else(|| manifest.id.clone());
        validate_state_dir_name(&state_dir)?;
        let record = PluginRecord {
            id: manifest.id.clone(),
            state: PluginState::Installed,
            state_dir,
            install_dir: install_dir.to_string_lossy().into_owned(),
            activated_binary: None,
            installed_at: registry
                .plugins
                .get(&manifest.id)
                .map(|r| r.installed_at)
                .unwrap_or(ts),
            updated_at: ts,
            manifest,
        };
        let plugin_id = record.id.clone();
        registry.plugins.insert(plugin_id.clone(), record.clone());
        save_registry(nexus_home, &registry)?;

        if no_enable {
            Ok(record)
        } else {
            enable_plugin(nexus_home, &plugin_id, yes, nexus_bin).await
        }
    }
    .await;

    if staging.exists() {
        let _ = fs::remove_dir_all(&staging);
    }
    result
}

/// Enable an installed/disabled plugin, activating `$NEXUS_HOME/bin/nexus-<cliSubcommand>`.
pub async fn enable_plugin(
    nexus_home: &Path,
    plugin_id: &str,
    yes: bool,
    nexus_bin: &Path,
) -> Result<PluginRecord, ContractError> {
    let mut registry = load_registry(nexus_home)?;
    let record = registry
        .plugins
        .get(plugin_id)
        .cloned()
        .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;

    validate_manifest(&record.manifest)?;
    if let Some(gw_req) = &record.manifest.requires.gateway_permissions {
        verify_gateway_permissions(nexus_home, gw_req).await?;
    }
    check_enable_conflicts(&registry, &record.manifest)?;

    let install_dir = PathBuf::from(&record.install_dir);
    let bin_rel = validate_relative_path(&record.manifest.binary)?;
    let staged_binary = install_dir.join(&bin_rel);
    let expected_digest = record
        .manifest
        .files
        .get(&bin_rel.to_string_lossy().into_owned())
        .ok_or_else(|| err_invalid("plugin binary digest missing from manifest"))?;

    let activated_path = if let Some(sub) = &record.manifest.cli_subcommand {
        let bin_dir = nexus_home.join("bin");
        ensure_dir_0700(&bin_dir)?;
        let dst = bin_dir.join(format!("nexus-{sub}"));
        atomic_copy_verified_file(&staged_binary, &dst, expected_digest, true)?;
        Some(dst)
    } else {
        // Still verify staged binary integrity before enabling.
        let actual = sha256_file(&staged_binary)?;
        if !actual.eq_ignore_ascii_case(expected_digest) {
            return Err(err_invalid(format!(
                "staged plugin binary SHA-256 mismatch for '{plugin_id}'"
            )));
        }
        None
    };

    let prev_state = record.state;
    let mut updated = record.clone();
    updated.state = PluginState::Enabled;
    updated.activated_binary = activated_path
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned());
    updated.updated_at = now();
    registry.plugins.insert(plugin_id.to_string(), updated.clone());
    save_registry(nexus_home, &registry)?;

    if !updated.manifest.lifecycle.on_enable.is_empty() {
        let extra: Vec<&str> = if yes { vec!["--yes"] } else { Vec::new() };
        let hook_bin = activated_path.as_deref().unwrap_or(&staged_binary);
        if let Err(hook_err) = run_lifecycle_hook(
            hook_bin,
            &updated.manifest.lifecycle.on_enable,
            nexus_home,
            nexus_bin,
            &extra,
        ) {
            // Roll back cleanly: remove activated binary and restore previous state.
            if let Some(ref p) = activated_path {
                let _ = fs::remove_file(p);
            }
            updated.state = if prev_state == PluginState::Disabled {
                PluginState::Disabled
            } else {
                PluginState::Installed
            };
            updated.activated_binary = None;
            updated.updated_at = now();
            registry.plugins.insert(plugin_id.to_string(), updated);
            let _ = save_registry(nexus_home, &registry);
            return Err(hook_err);
        }
    }

    Ok(updated)
}

/// Disable a plugin without removing its state directory.
pub async fn disable_plugin(
    nexus_home: &Path,
    plugin_id: &str,
    nexus_bin: &Path,
) -> Result<PluginRecord, ContractError> {
    let mut registry = load_registry(nexus_home)?;
    let mut record = registry
        .plugins
        .get(plugin_id)
        .cloned()
        .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;

    if !record.manifest.lifecycle.on_disable.is_empty() {
        let bin_path = record
            .activated_binary
            .as_deref()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(&record.install_dir).join(&record.manifest.binary));
        if bin_path.exists() {
            let _ = run_lifecycle_hook(
                &bin_path,
                &record.manifest.lifecycle.on_disable,
                nexus_home,
                nexus_bin,
                &[],
            );
        }
    }

    if let Some(ref activated) = record.activated_binary {
        let _ = fs::remove_file(activated);
    } else if let Some(sub) = &record.manifest.cli_subcommand {
        let _ = fs::remove_file(nexus_home.join("bin").join(format!("nexus-{sub}")));
    }

    record.state = PluginState::Disabled;
    record.activated_binary = None;
    record.updated_at = now();
    registry.plugins.insert(plugin_id.to_string(), record.clone());
    save_registry(nexus_home, &registry)?;

    if record
        .manifest
        .capabilities
        .iter()
        .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY)
    {
        notify_daemon_provider_lifecycle(
            nexus_home,
            "account_binding.set_provider_status",
            serde_json::json!({
                "providerId": plugin_id,
                "status": "provider_disabled",
            }),
        )
        .await;
    }

    Ok(record)
}

/// Remove a plugin (disabling first if enabled). Only purges `$NEXUS_HOME/<state_dir>` when
/// `purge_data` is explicitly true — never touches host-default vendor directories.
pub async fn remove_plugin(
    nexus_home: &Path,
    plugin_id: &str,
    purge_data: bool,
    nexus_bin: &Path,
) -> Result<PluginRecord, ContractError> {
    let mut registry = load_registry(nexus_home)?;
    let record = registry
        .plugins
        .get(plugin_id)
        .cloned()
        .ok_or_else(|| err_invalid(format!("plugin '{plugin_id}' is not installed")))?;

    if record.state == PluginState::Enabled {
        let _ = disable_plugin(nexus_home, plugin_id, nexus_bin).await?;
        registry = load_registry(nexus_home)?;
    }

    if !record.manifest.lifecycle.on_remove.is_empty() {
        let staged_bin = PathBuf::from(&record.install_dir).join(&record.manifest.binary);
        if staged_bin.exists() {
            let _ = run_lifecycle_hook(
                &staged_bin,
                &record.manifest.lifecycle.on_remove,
                nexus_home,
                nexus_bin,
                &[],
            );
        }
    }

    if record
        .manifest
        .capabilities
        .iter()
        .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY)
    {
        notify_daemon_provider_lifecycle(
            nexus_home,
            "account_binding.clear_provider",
            serde_json::json!({ "providerId": plugin_id }),
        )
        .await;
    }

    let install_dir = plugins_root(nexus_home).join(plugin_id);
    if install_dir.exists() {
        fs::remove_dir_all(&install_dir).map_err(|e| {
            err_internal(format!(
                "remove plugin install dir {}: {e}",
                install_dir.display()
            ))
        })?;
    }

    registry.plugins.remove(plugin_id);
    save_registry(nexus_home, &registry)?;

    if purge_data {
        let safe_state_dir = validate_state_dir_name(&record.state_dir)?;
        let data_dir = nexus_home.join(&safe_state_dir);
        if data_dir.exists() {
            let canonical_home = fs::canonicalize(nexus_home)
                .map_err(|e| err_internal(format!("canonicalize NEXUS_HOME: {e}")))?;
            let canonical_data = fs::canonicalize(&data_dir)
                .map_err(|e| err_internal(format!("canonicalize plugin state dir: {e}")))?;
            if canonical_data != canonical_home && canonical_data.starts_with(&canonical_home) {
                fs::remove_dir_all(&canonical_data).map_err(|e| {
                    err_internal(format!(
                        "purge plugin state dir {}: {e}",
                        canonical_data.display()
                    ))
                })?;
            }
        }
    }

    Ok(record)
}

pub fn list_plugins(nexus_home: &Path) -> Result<Vec<PluginRecord>, ContractError> {
    let reg = load_registry(nexus_home)?;
    Ok(reg.plugins.into_values().collect())
}

pub fn get_plugin(nexus_home: &Path, plugin_id: &str) -> Result<Option<PluginRecord>, ContractError> {
    let reg = load_registry(nexus_home)?;
    Ok(reg.plugins.get(plugin_id).cloned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn spawn_mock_gateway(t1234_ok: bool) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let body = if t1234_ok {
                        r#"{"protocol":{"surfaces":{"permissions":{"version":1,"module":"permissions","authorize":true}}}}"#
                    } else {
                        r#"{"protocol":{"surfaces":{}}}"#
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), handle)
    }

    fn build_sample_plugin_dir(
        root: &Path,
        id: &str,
        subcmd: &str,
        caps: &[&str],
        script: &str,
        on_enable: &[&str],
    ) -> PathBuf {
        let pkg = root.join(format!("pkg-{id}"));
        let bin_dir = pkg.join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        let bin_name = format!("nexus-{subcmd}");
        let bin_path = bin_dir.join(&bin_name);
        fs::write(&bin_path, script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let digest = hex::encode(Sha256::digest(script.as_bytes()));
        let mut files = BTreeMap::new();
        files.insert(format!("bin/{bin_name}"), digest);
        let manifest = PluginManifest {
            schema_version: 1,
            id: id.into(),
            package: format!("third-party-{id}"),
            version: "0.1.0".into(),
            cli_subcommand: Some(subcmd.into()),
            binary: format!("bin/{bin_name}"),
            state_dir: Some(id.into()),
            requires: PluginRequires {
                gateway_permissions: Some(GatewayPermissionsRequirement {
                    module: "permissions".into(),
                    min_version: 1,
                }),
                min_nexus_version: Some("8.3.28".into()),
            },
            lifecycle: PluginLifecycleHooks {
                on_enable: on_enable.iter().map(|s| s.to_string()).collect(),
                on_disable: vec![],
                on_remove: vec![],
            },
            capabilities: caps.iter().map(|s| s.to_string()).collect(),
            files,
            provider_protocol: None,
        };
        fs::write(
            pkg.join(PLUGIN_MANIFEST_FILENAME),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        pkg
    }

    #[tokio::test]
    async fn add_enable_disable_remove_lifecycle_and_t1234_gate() {
        let tmp = tempfile::tempdir().unwrap();
        let nexus_home = tmp.path().join("nexus-home");
        fs::create_dir_all(&nexus_home).unwrap();
        let nexus_bin = tmp.path().join("nexus");

        let pkg = build_sample_plugin_dir(
            tmp.path(),
            "mock-provider",
            "mock-provider",
            &[ACCOUNTS_PROVIDER_CAPABILITY],
            "#!/bin/sh\nif [ \"$1\" = \"fail-hook\" ]; then exit 2; fi\nexit 0\n",
            &["onboard"],
        );

        // 1) Missing Gateway T-1234 surface fails closed before staging.
        let (bad_gw, bad_handle) = spawn_mock_gateway(false).await;
        fs::write(
            nexus_home.join("gateway.json"),
            serde_json::json!({ "url": bad_gw }).to_string(),
        )
        .unwrap();
        let err = add_plugin(&nexus_home, pkg.to_str().unwrap(), None, false, true, &nexus_bin)
            .await
            .unwrap_err();
        assert!(err.message.contains("permissions module"), "{err:?}");
        assert!(!nexus_home.join("plugins").join("mock-provider").exists());
        bad_handle.abort();

        // 2) Remote URL rejected in v1.
        let err = add_plugin(
            &nexus_home,
            "https://example.com/plugin.tar.gz",
            None,
            false,
            true,
            &nexus_bin,
        )
        .await
        .unwrap_err();
        assert!(err.message.contains("local"), "{err:?}");

        // 3) Compatible Gateway passes, installs, activates, enables.
        let (ok_gw, ok_handle) = spawn_mock_gateway(true).await;
        fs::write(
            nexus_home.join("gateway.json"),
            serde_json::json!({ "url": ok_gw }).to_string(),
        )
        .unwrap();
        let rec = add_plugin(&nexus_home, pkg.to_str().unwrap(), None, false, true, &nexus_bin)
            .await
            .unwrap();
        assert_eq!(rec.state, PluginState::Enabled);
        assert!(has_enabled_accounts_provider(&nexus_home));
        assert!(nexus_home.join("bin").join("nexus-mock-provider").exists());

        // 4) Second singleton accounts.provider plugin is refused while first is enabled.
        let pkg2 = build_sample_plugin_dir(
            tmp.path(),
            "alt-accounts",
            "altacc",
            &[ACCOUNTS_PROVIDER_CAPABILITY],
            "#!/bin/sh\nexit 0\n",
            &[],
        );
        let conflict = add_plugin(&nexus_home, pkg2.to_str().unwrap(), None, false, true, &nexus_bin)
            .await
            .unwrap_err();
        assert_eq!(conflict.code, codes::CONFLICT);

        // 5) Disable removes activated binary and marks disabled for Seam 1 message.
        let disabled = disable_plugin(&nexus_home, "mock-provider", &nexus_bin)
            .await
            .unwrap();
        assert_eq!(disabled.state, PluginState::Disabled);
        assert!(!has_enabled_accounts_provider(&nexus_home));
        assert!(!nexus_home.join("bin").join("nexus-mock-provider").exists());
        assert_eq!(
            disabled_plugin_for_subcommand(&nexus_home, "mock-provider").as_deref(),
            Some("mock-provider")
        );

        // 6) Remove cleans install dir and preserves data unless --purge-data.
        let state_dir = nexus_home.join("mock-provider");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("marker.txt"), "keep").unwrap();
        remove_plugin(&nexus_home, "mock-provider", false, &nexus_bin)
            .await
            .unwrap();
        assert!(!nexus_home.join("plugins").join("mock-provider").exists());
        assert!(state_dir.join("marker.txt").exists());

        // 7) onEnable failure rolls back cleanly (no activated binary, state=installed).
        let failing_pkg = build_sample_plugin_dir(
            tmp.path(),
            "broken",
            "broken",
            &[],
            "#!/bin/sh\nexit 3\n",
            &["onboard"],
        );
        assert!(
            add_plugin(
                &nexus_home,
                failing_pkg.to_str().unwrap(),
                None,
                false,
                true,
                &nexus_bin
            )
            .await
            .is_err()
        );
        assert!(!nexus_home.join("bin").join("nexus-broken").exists());
        let broken_rec = get_plugin(&nexus_home, "broken").unwrap().unwrap();
        assert_eq!(broken_rec.state, PluginState::Installed);

        ok_handle.abort();
    }
}
