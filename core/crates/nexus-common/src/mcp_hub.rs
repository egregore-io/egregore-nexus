//! Shared MCP Hub launch configuration and loopback/secret-hygiene helpers (Phase 2 Slice 2C).
//!
//! Keeps bearer tokens out of command-line `argv` and debug logs, validates loopback hub URLs,
//! and provides a single canonical `McpHubLaunchConfig` shared across the daemon, `nexus-agent`,
//! and all five harness adapters.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

/// Canonical single MCP server name injected for Nexus-managed agent sessions.
pub const MCP_HUB_ENTRY_NAME: &str = "nexus-bus";

/// Default local MCP Hub Streamable HTTP endpoint.
pub const DEFAULT_MCP_HUB_URL: &str = "http://127.0.0.1:4102/mcp";

/// Child environment variable carrying the local MCP Hub Streamable HTTP URL.
pub const NEXUS_MCP_URL_ENV: &str = "NEXUS_MCP_URL";

/// Child environment variable carrying the agent-bound MCP Hub bearer token (never passed on argv).
pub const NEXUS_MCP_TOKEN_ENV: &str = "NEXUS_MCP_TOKEN";

/// Environment variable that makes MCP Hub availability fail-closed (`1` / `true`).
pub const NEXUS_MCP_HUB_REQUIRED_ENV: &str = "NEXUS_MCP_HUB_REQUIRED";

/// Explicit disposable-test/dev opt-in allowing cutover to a `"stub"` MCP Hub broker.
/// Never enabled by default; default cutover strictly requires `"brokerMode": "live"`.
pub const NEXUS_MCP_HUB_ALLOW_STUB_ENV: &str = "NEXUS_MCP_HUB_ALLOW_STUB";

/// Wire `brokerMode` value indicating a live Gateway-backed MCP Hub ready for default cutover.
pub const MCP_HUB_BROKER_MODE_LIVE: &str = "live";

/// Wire `brokerMode` value indicating a pre-2E/disposable in-memory stub broker.
pub const MCP_HUB_BROKER_MODE_STUB: &str = "stub";

/// Child environment variable carrying the JSON array of hub-suppressed global server names
/// (used by launch-local wrappers such as OpenCode `serve.mjs`).
pub const NEXUS_MCP_SUPPRESSED_SERVERS_ENV: &str = "NEXUS_MCP_SUPPRESSED_SERVERS";

/// Subdirectory under `$NEXUS_HOME` holding hub discovery and admin token files.
pub const MCP_HUB_STATE_SUBDIR: &str = "mcp-hub";

/// Discovery filename under `$NEXUS_HOME/mcp-hub/`.
pub const MCP_HUB_DISCOVERY_FILE: &str = "hub.json";

/// Admin bearer token filename under `$NEXUS_HOME/mcp-hub/`.
pub const MCP_HUB_ADMIN_TOKEN_FILE: &str = "admin.token";

/// Scoped MCP Hub launch parameters issued by `nexus-mcp-hub` for one agent runtime launch.
///
/// The bearer token is redacted in [`fmt::Debug`] so it never leaks into logs or panic messages.
#[derive(Clone, PartialEq, Eq)]
pub struct McpHubLaunchConfig {
    /// Loopback Streamable HTTP endpoint (e.g. `http://127.0.0.1:4102/mcp`).
    pub hub_url: String,
    /// Scoped, incarnation-bound bearer token (`nxmcp_...`). Never pass on command-line `argv`.
    pub token: String,
    /// Global MCP server names migrated to the hub that should be suppressed launch-locally.
    pub suppressed_servers: Vec<String>,
    /// Neutral list of granted read-only plugin MCP tool names to auto-approve on Nexus's own Hub
    /// entry (populated dynamically at launch; empty in zero-plugin deployments).
    pub auto_approve_tools: Vec<String>,
}

fn is_safe_mcp_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        && name.as_bytes()[0].is_ascii_alphanumeric()
}

impl McpHubLaunchConfig {
    /// Return deterministically sorted, deduplicated, safe read-only plugin MCP tool names to
    /// auto-approve on Nexus's own Hub entry.
    pub fn auto_approve_tools_for_launch(&self) -> Vec<String> {
        let mut seen = BTreeSet::new();
        for raw in &self.auto_approve_tools {
            let trimmed = raw.trim();
            if is_safe_mcp_tool_name(trimmed) {
                seen.insert(trimmed.to_string());
            }
        }
        seen.into_iter().collect()
    }
    /// Return deterministically sorted, deduplicated, trimmed, non-empty server names to suppress
    /// launch-locally, never suppressing the canonical `"nexus-bus"` entry itself.
    pub fn suppressed_servers_for_launch(&self) -> Vec<String> {
        let mut seen = BTreeSet::new();
        for raw in &self.suppressed_servers {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed == MCP_HUB_ENTRY_NAME {
                continue;
            }
            seen.insert(trimmed.to_string());
        }
        seen.into_iter().collect()
    }

    /// Validate that the hub URL is strictly loopback HTTP and the token is non-empty with no
    /// control characters.
    pub fn validate(&self) -> Result<(), String> {
        if !is_loopback_http_url(&self.hub_url) {
            return Err(format!(
                "MCP hub URL must be a loopback http:// endpoint, got {:?}",
                self.hub_url
            ));
        }
        if self.token.trim().is_empty() || self.token.chars().any(char::is_control) {
            return Err(
                "MCP hub bearer token must be non-empty and free of control characters".into(),
            );
        }
        Ok(())
    }
}

impl fmt::Debug for McpHubLaunchConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpHubLaunchConfig")
            .field("hub_url", &self.hub_url)
            .field("token", &"[REDACTED]")
            .field("suppressed_servers", &self.suppressed_servers)
            .finish()
    }
}

fn env_flag_truthy(var: &str) -> bool {
    std::env::var(var)
        .ok()
        .map(|raw| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        })
        .unwrap_or(false)
}

/// Return `true` when `NEXUS_MCP_HUB_REQUIRED` is set to a truthy value (`1`, `true`, `yes`).
pub fn mcp_hub_required_from_env() -> bool {
    env_flag_truthy(NEXUS_MCP_HUB_REQUIRED_ENV)
}

/// Return `true` when `NEXUS_MCP_HUB_ALLOW_STUB` is set to a truthy value (`1`, `true`, `yes`).
pub fn mcp_hub_allow_stub_from_env() -> bool {
    env_flag_truthy(NEXUS_MCP_HUB_ALLOW_STUB_ENV)
}

/// Canonical path to `$NEXUS_HOME/mcp-hub/hub.json`.
pub fn mcp_hub_discovery_path(nexus_home: &Path) -> PathBuf {
    nexus_home
        .join(MCP_HUB_STATE_SUBDIR)
        .join(MCP_HUB_DISCOVERY_FILE)
}

/// Verify that `url` is strictly an `http://` loopback endpoint (`127.0.0.1`, `localhost`, or
/// `[::1]`) with no userinfo, whitespace, or control characters.
pub fn is_loopback_http_url(url: &str) -> bool {
    if url.is_empty() || url.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    let (host, port_part) = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((ipv6, after)) = bracketed.split_once(']') else {
            return false;
        };
        if ipv6 != "::1" {
            return false;
        }
        if after.is_empty() {
            (ipv6, None)
        } else if let Some(p) = after.strip_prefix(':') {
            (ipv6, Some(p))
        } else {
            return false;
        }
    } else if let Some((h, p)) = authority.split_once(':') {
        (h, Some(p))
    } else {
        (authority, None)
    };
    let host_ok = matches!(host, "127.0.0.1" | "localhost" | "::1");
    if !host_ok {
        return false;
    }
    match port_part {
        None => true,
        Some(port_str) => {
            !port_str.is_empty() && port_str.parse::<u16>().is_ok_and(|port| port > 0)
        }
    }
}

/// Atomically replace `destination` with `temporary` without pre-deleting `destination`,
/// syncing the parent directory on Unix where supported.
pub fn replace_file_atomically(temporary: &Path, destination: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };

        let src_wide: Vec<u16> = temporary
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let dst_wide: Vec<u16> = destination
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: Both pointers are valid, NUL-terminated UTF-16 paths for the call duration.
        let ok = unsafe {
            MoveFileExW(
                src_wide.as_ptr(),
                dst_wide.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(temporary, destination)?;
        #[cfg(unix)]
        {
            let parent = destination
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            if let Ok(dir) = std::fs::File::open(parent) {
                if let Err(err) = dir.sync_all() {
                    if !matches!(
                        err.kind(),
                        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::Unsupported
                    ) {
                        return Err(err);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Atomically write a secret-bearing config file with owner-only (`0600`) permissions on Unix.
pub fn write_private_file_atomic(path: &Path, content: &str) -> std::io::Result<()> {
    write_private_file_atomic_with_replace(path, content, replace_file_atomically)
}

/// Test/seam variant of [`write_private_file_atomic`] accepting a custom atomic replacement fn.
pub fn write_private_file_atomic_with_replace<F>(
    path: &Path,
    content: impl AsRef<[u8]>,
    replace: F,
) -> std::io::Result<()>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    use std::io::Write as _;

    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("mcp-config");
    let nonce = format!(
        ".{file_name}.{}.{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let tmp = path.with_file_name(nonce);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(&tmp)?;
    let write_res = file
        .write_all(content.as_ref())
        .and_then(|()| file.sync_all());
    drop(file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(err) = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600)) {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
    }
    if let Err(err) = replace(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}
