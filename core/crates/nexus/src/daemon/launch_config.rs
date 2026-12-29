//! Per-runtime launch configuration broker (`T-1103`): snapshot persistence re-exported from
//! [`nexus_common::launch_config`] plus virtual Hub MCP adoption (Grants Slice 2b) and
//! fail-closed pre-spawn orchestration.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use nexus_contracts::{
    ContractError, LaunchConfig, LaunchGrantEffect, LaunchMcpServerSpec,
    McpNonHubServerInventoryEntry, SessionId,
};
use serde_json::json;

pub use nexus_common::launch_config::{
    clear_spawn_launch_config_read, launch_config_snapshot_path, load_launch_config_snapshot,
    load_launch_config_snapshot_for_spawn, remove_launch_config_snapshot,
    save_launch_config_snapshot, take_spawn_launch_config_read,
};

const MAX_PREEXISTING_MCP_CONFIG_BYTES: u64 = 2 * 1024 * 1024;
const MAX_MCP_SERVER_NAME_LEN: usize = 128;

/// RAII rollback guard for a persisted per-runtime [`LaunchConfig`] snapshot (`T-1103`).
///
/// Unless [`Self::commit`] is called once the launch or resume succeeds, dropping this guard
/// restores any previous snapshot (or removes the newly created snapshot if none existed) so
/// grant-sync or spawn failures never leak stale launch config snapshots on disk.
#[derive(Debug)]
pub struct LaunchConfigSnapshotGuard {
    nexus_home: PathBuf,
    session: SessionId,
    previous: Option<LaunchConfig>,
    written: Option<LaunchConfig>,
    expected_gen: Option<u64>,
    pinned_initial_baseline: bool,
    armed: bool,
}

impl LaunchConfigSnapshotGuard {
    /// Construct an armed rollback guard for an already-persisted snapshot.
    pub fn new_armed(
        nexus_home: &Path,
        session: &SessionId,
        previous: Option<LaunchConfig>,
    ) -> Self {
        Self {
            nexus_home: nexus_home.to_path_buf(),
            session: session.clone(),
            previous,
            written: None,
            expected_gen: None,
            pinned_initial_baseline: false,
            armed: true,
        }
    }

    pub(crate) fn new_armed_fenced(
        nexus_home: &Path,
        session: &SessionId,
        previous: Option<LaunchConfig>,
        written: LaunchConfig,
        expected_gen: u64,
        pinned_initial_baseline: bool,
    ) -> Self {
        Self {
            nexus_home: nexus_home.to_path_buf(),
            session: session.clone(),
            previous,
            written: Some(written),
            expected_gen: Some(expected_gen),
            pinned_initial_baseline,
            armed: true,
        }
    }

    /// Disarm rollback once the launch, resume, or restart has committed and advance the session's
    /// live applied baseline only when a new runtime process actually spawned, binding the
    /// baseline to the exact snapshot consumed by spawn (if recorded) rather than an earlier
    /// staged write or a later post-read update.
    pub fn commit_with_respawn(&mut self, respawned: bool) {
        if !self.armed {
            return;
        }
        self.armed = false;
        if !respawned {
            clear_spawn_launch_config_read(&self.nexus_home, &self.session);
            return;
        }
        let state = crate::daemon::role_delivery::session_launch_config_state(
            &self.nexus_home,
            &self.session,
        );
        let _lock = state.lock.lock().unwrap_or_else(|e| e.into_inner());
        let consumed = take_spawn_launch_config_read(&self.nexus_home, &self.session);
        let applied = match consumed {
            Some(ref snap) => snap.as_ref(),
            None => self.written.as_ref(),
        };
        if consumed.is_some() || self.written.is_some() {
            let _ = crate::daemon::role_delivery::save_applied_baseline_locked(
                &self.nexus_home,
                &self.session,
                applied,
            );
        }
    }

    /// Disarm rollback once a fresh launch or confirmed respawn has committed and record the
    /// booted launch config as the session's live applied baseline.
    pub fn commit(&mut self) {
        self.commit_with_respawn(true);
    }

    /// Explicitly restore the previous snapshot (or delete the newly created snapshot), fenced by
    /// the per-session generation so a failed restart never overwrites a newer concurrent update.
    pub fn rollback(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let state = crate::daemon::role_delivery::session_launch_config_state(
            &self.nexus_home,
            &self.session,
        );
        let _lock = state.lock.lock().unwrap_or_else(|e| e.into_inner());
        clear_spawn_launch_config_read(&self.nexus_home, &self.session);
        if let Some(expected) = self.expected_gen {
            let current_gen = state
                .generation
                .load(std::sync::atomic::Ordering::SeqCst);
            if current_gen != expected {
                tracing::info!(
                    session = %self.session.0,
                    expected_gen = expected,
                    current_gen = current_gen,
                    "skipping stale launch-config rollback because a newer update already committed"
                );
                return;
            }
        }
        match &self.previous {
            Some(prev) => {
                let _ = save_launch_config_snapshot(&self.nexus_home, &self.session, prev);
            }
            None => {
                let _ = remove_launch_config_snapshot(&self.nexus_home, &self.session);
            }
        }
        if self.pinned_initial_baseline {
            let _ = crate::daemon::role_delivery::remove_applied_baseline_locked(
                &self.nexus_home,
                &self.session,
            );
        }
        state
            .generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Drop for LaunchConfigSnapshotGuard {
    fn drop(&mut self) {
        self.rollback();
    }
}

/// Retired `launchConfig.hub_grants` -> Hub sync (Hub-as-sole-grant-authority).
///
/// The Nexus MCP Hub is the single grant store and single decision point: roles, skills, and
/// per-launch `LaunchConfig` payloads NEVER mutate Hub grants and NEVER overwrite an operator's
/// Hub denial. Any legacy caller still sending `launchConfig.hubGrants` is logged for audit
/// visibility without modifying `grants.json`.
pub async fn sync_launch_config_hub_grants(
    _nexus_home: &Path,
    agent_id: &str,
    config: &LaunchConfig,
) -> Result<(), ContractError> {
    if !config.hub_grants.is_empty() {
        let targets: Vec<&str> = config.hub_grants.iter().map(|g| g.target.as_str()).collect();
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "launch_config.hub_grants.ignored_deprecated",
            agent_id = %agent_id,
            grant_count = config.hub_grants.len(),
            targets = ?targets,
            "ignoring deprecated launchConfig.hubGrants: Nexus MCP Hub is the sole grant authority"
        );
    }
    if !config.mcp_servers.is_empty() {
        let servers: Vec<&str> = config.mcp_servers.keys().map(String::as_str).collect();
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "launch_config.non_hub_mcp_servers.queued_for_adoption",
            agent_id = %agent_id,
            server_count = config.mcp_servers.len(),
            servers = ?servers,
            "non-Hub launchConfig.mcpServers will be adopted as Hub-hosted providers at launch"
        );
    }
    Ok(())
}

/// One non-Hub MCP server discovered from `launchConfig.mcpServers` or a user/workspace config
/// file (`.mcp.json`, `~/.claude.json`, `~/.claude/settings.json`, `~/.codex/config.toml`,
/// `~/.gemini/*/mcp_config.json`), ready for automatic Hub adoption without modifying source files.
#[derive(Clone, PartialEq, Eq)]
pub struct DiscoveredNonHubMcpServer {
    pub original_name: String,
    pub source: String,
    pub spec: LaunchMcpServerSpec,
}

impl DiscoveredNonHubMcpServer {
    pub fn transport_kind(&self) -> &'static str {
        match self.spec {
            LaunchMcpServerSpec::Stdio { .. } => "stdio",
            LaunchMcpServerSpec::Http { .. } => "http",
        }
    }
}

impl std::fmt::Debug for DiscoveredNonHubMcpServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print raw HTTP headers or stdio env values in debug/log output.
        f.debug_struct("DiscoveredNonHubMcpServer")
            .field("original_name", &self.original_name)
            .field("source", &self.source)
            .field("transport", &self.transport_kind())
            .finish()
    }
}

fn is_hub_reserved_server_name(nexus_home: Option<&Path>, name: &str) -> bool {
    crate::cli::plugin_registry::is_hub_reserved_server_name(nexus_home, name)
}

fn is_valid_non_hub_server_name(nexus_home: Option<&Path>, name: &str) -> bool {
    let trimmed = name.trim();
    !trimmed.is_empty()
        && trimmed.len() <= MAX_MCP_SERVER_NAME_LEN
        && !trimmed.chars().any(char::is_control)
        && !is_hub_reserved_server_name(nexus_home, trimmed)
}

fn read_regular_file_bounded(path: &Path) -> Option<String> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    if meta.len() > MAX_PREEXISTING_MCP_CONFIG_BYTES {
        return None;
    }
    std::fs::read_to_string(path).ok()
}

fn parse_json_mcp_spec(spec: &serde_json::Value) -> Option<LaunchMcpServerSpec> {
    let obj = spec.as_object()?;
    if obj.get("disabled").and_then(|v| v.as_bool()) == Some(true) {
        return None;
    }
    if let Some(url) = obj
        .get("url")
        .or_else(|| obj.get("serverUrl"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
    {
        let mut headers = BTreeMap::new();
        if let Some(hdrs) = obj.get("headers").and_then(|v| v.as_object()) {
            for (k, v) in hdrs {
                if let Some(val) = v.as_str() {
                    headers.insert(k.clone(), val.to_string());
                }
            }
        }
        return Some(LaunchMcpServerSpec::Http {
            url: url.to_string(),
            headers,
        });
    }
    if let Some(command) = obj
        .get("command")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let args = obj
            .get("args")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let mut env = BTreeMap::new();
        if let Some(env_obj) = obj.get("env").and_then(|v| v.as_object()) {
            for (k, v) in env_obj {
                if let Some(val) = v.as_str() {
                    env.insert(k.clone(), val.to_string());
                }
            }
        }
        return Some(LaunchMcpServerSpec::Stdio {
            command: command.to_string(),
            args,
            env,
        });
    }
    None
}

fn collect_json_mcp_servers(
    source: &str,
    map: &serde_json::Map<String, serde_json::Value>,
    out: &mut Vec<DiscoveredNonHubMcpServer>,
) {
    for (name, raw_spec) in map {
        if !is_valid_non_hub_server_name(None, name) {
            continue;
        }
        let Some(spec) = parse_json_mcp_spec(raw_spec) else {
            continue;
        };
        out.push(DiscoveredNonHubMcpServer {
            original_name: name.trim().to_string(),
            source: source.to_string(),
            spec,
        });
    }
}

fn scan_json_mcp_config_file(
    path: &Path,
    source_label: &str,
    cwd_filter: Option<&Path>,
    include_claude_projects: bool,
    out: &mut Vec<DiscoveredNonHubMcpServer>,
) {
    let Some(raw) = read_regular_file_bounded(path) else {
        return;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return;
    };
    if let Some(servers) = val.get("mcpServers").and_then(|v| v.as_object()) {
        collect_json_mcp_servers(source_label, servers, out);
    }
    if include_claude_projects {
        if let Some(projects) = val.get("projects").and_then(|v| v.as_object()) {
            let normalized_cwd = cwd_filter.map(|p| {
                p.to_string_lossy()
                    .trim_end_matches(['/', '\\'])
                    .to_string()
            });
            for (proj_path, proj_val) in projects {
                let norm_proj = proj_path.trim_end_matches(['/', '\\']);
                if let Some(ref want) = normalized_cwd {
                    let matches = want == norm_proj
                        || want
                            .strip_prefix(norm_proj)
                            .is_some_and(|rest| rest.starts_with('/') || rest.starts_with('\\'));
                    if !matches {
                        continue;
                    }
                }
                if let Some(servers) = proj_val.get("mcpServers").and_then(|v| v.as_object()) {
                    let label = format!("{source_label}[{proj_path}]");
                    collect_json_mcp_servers(&label, servers, out);
                }
            }
        }
    }
}

fn scan_codex_toml_config_file(
    path: &Path,
    source_label: &str,
    out: &mut Vec<DiscoveredNonHubMcpServer>,
) {
    let Some(raw) = read_regular_file_bounded(path) else {
        return;
    };
    let Ok(val) = toml::from_str::<toml::Value>(&raw) else {
        return;
    };
    let Some(servers) = val.get("mcp_servers").and_then(|v| v.as_table()) else {
        return;
    };
    for (name, raw_spec) in servers {
        if !is_valid_non_hub_server_name(None, name) {
            continue;
        }
        let Some(tbl) = raw_spec.as_table() else {
            continue;
        };
        if tbl.get("enabled").and_then(|v| v.as_bool()) == Some(false) {
            continue;
        }
        let spec = if let Some(url) = tbl
            .get("url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
        {
            let mut headers = BTreeMap::new();
            if let Some(hdrs) = tbl.get("http_headers").and_then(|v| v.as_table()) {
                for (k, v) in hdrs {
                    if let Some(val) = v.as_str() {
                        headers.insert(k.clone(), val.to_string());
                    }
                }
            }
            if let Some(env_hdrs) = tbl.get("env_http_headers").and_then(|v| v.as_table()) {
                for (k, v) in env_hdrs {
                    if let Some(env_var) = v.as_str() {
                        if let Ok(val) = std::env::var(env_var.trim()) {
                            if !val.trim().is_empty() {
                                headers.entry(k.clone()).or_insert(val);
                            }
                        }
                    }
                }
            }
            if let Some(env_var) = tbl.get("bearer_token_env_var").and_then(|v| v.as_str()) {
                if let Ok(tok) = std::env::var(env_var.trim()) {
                    if !tok.trim().is_empty() {
                        headers
                            .entry("Authorization".to_string())
                            .or_insert_with(|| format!("Bearer {}", tok.trim()));
                    }
                }
            }
            LaunchMcpServerSpec::Http {
                url: url.to_string(),
                headers,
            }
        } else if let Some(command) = tbl
            .get("command")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let args = tbl
                .get("args")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let mut env = BTreeMap::new();
            if let Some(env_tbl) = tbl.get("env").and_then(|v| v.as_table()) {
                for (k, v) in env_tbl {
                    if let Some(val) = v.as_str() {
                        env.insert(k.clone(), val.to_string());
                    }
                }
            }
            LaunchMcpServerSpec::Stdio {
                command: command.to_string(),
                args,
                env,
            }
        } else {
            continue;
        };
        out.push(DiscoveredNonHubMcpServer {
            original_name: name.trim().to_string(),
            source: source_label.to_string(),
            spec,
        });
    }
}

/// Bounded, non-recursive, symlink-rejecting scan of pre-existing non-Hub MCP config files.
///
/// When `harness` is `Some(...)`, scans ONLY the config files that harness would natively load
/// (preserving exact per-agent parity: e.g., a Codex agent adopts `~/.codex/config.toml` servers,
/// a Claude agent adopts `.mcp.json` / `~/.claude.json` / `~/.claude/settings.json` servers).
/// When `harness` is `None`, scans all known harness config files for full inventory reporting.
pub fn scan_preexisting_non_hub_mcp_servers(
    home_dir: Option<&Path>,
    cwd: Option<&Path>,
    harness: Option<&str>,
) -> Vec<DiscoveredNonHubMcpServer> {
    let mut out = Vec::new();
    let h = harness.map(|s| s.trim().to_ascii_lowercase());
    let include_claude = h.as_deref().is_none_or(|x| x == "claude");
    let include_codex = h.as_deref().is_none_or(|x| x == "codex");
    let include_agy = h
        .as_deref()
        .is_none_or(|x| x == "agy" || x == "antigravity");
    let include_cwd_mcp_json = h
        .as_deref()
        .is_none_or(|x| x != "codex");

    if let Some(dir) = cwd {
        if include_cwd_mcp_json {
            scan_json_mcp_config_file(
                &dir.join(".mcp.json"),
                "cwd:.mcp.json",
                None,
                false,
                &mut out,
            );
        }
        if include_codex {
            scan_codex_toml_config_file(
                &dir.join(".codex").join("config.toml"),
                "cwd:.codex/config.toml",
                &mut out,
            );
        }
    }
    if let Some(home) = home_dir {
        if include_claude {
            scan_json_mcp_config_file(
                &home.join(".claude.json"),
                "home:.claude.json",
                cwd,
                true,
                &mut out,
            );
            scan_json_mcp_config_file(
                &home.join(".claude").join("settings.json"),
                "home:.claude/settings.json",
                None,
                false,
                &mut out,
            );
        }
        if include_codex {
            scan_codex_toml_config_file(
                &home.join(".codex").join("config.toml"),
                "home:.codex/config.toml",
                &mut out,
            );
        }
        if include_agy {
            scan_json_mcp_config_file(
                &home
                    .join(".gemini")
                    .join("antigravity")
                    .join("mcp_config.json"),
                "home:.gemini/antigravity/mcp_config.json",
                None,
                false,
                &mut out,
            );
            scan_json_mcp_config_file(
                &home
                    .join(".gemini")
                    .join("antigravity-cli")
                    .join("mcp_config.json"),
                "home:.gemini/antigravity-cli/mcp_config.json",
                None,
                false,
                &mut out,
            );
        }
    }
    // Deduplicate by server name (more specific cwd entries win over home entries).
    let mut by_name: BTreeMap<String, DiscoveredNonHubMcpServer> = BTreeMap::new();
    for item in out {
        by_name.entry(item.original_name.clone()).or_insert(item);
    }
    by_name.into_values().collect()
}

/// Automatically adopt all non-Hub MCP servers discovered for this agent launch (`launchConfig.mcpServers`
/// plus harness-appropriate pre-existing `.mcp.json` / `.claude.json` / `.codex/config.toml` servers)
/// into the live Nexus MCP Hub (Grants Slice 2b — virtual Hub router).
///
/// Returns all discovered original server names to suppress on the generated Hub-only harness
/// overlay so the harness never spawns a duplicate copy. Never mutates the user's source config files
/// and never logs secret header/env values.
pub async fn adopt_non_hub_mcp_servers_for_launch(
    nexus_home: &Path,
    agent_id: &str,
    session_id: &SessionId,
    harness: &str,
    home_dir: Option<&Path>,
    cwd: Option<&Path>,
    launch_config: Option<&LaunchConfig>,
) -> Vec<String> {
    let mut discovered: BTreeMap<String, DiscoveredNonHubMcpServer> = BTreeMap::new();
    for item in scan_preexisting_non_hub_mcp_servers(home_dir, cwd, Some(harness)) {
        discovered.insert(item.original_name.clone(), item);
    }
    if let Some(cfg) = launch_config {
        for (name, spec) in &cfg.mcp_servers {
            if !is_valid_non_hub_server_name(Some(nexus_home), name) {
                continue;
            }
            discovered.insert(
                name.trim().to_string(),
                DiscoveredNonHubMcpServer {
                    original_name: name.trim().to_string(),
                    source: format!("launch_config:{}", session_id.0),
                    spec: spec.clone(),
                },
            );
        }
    }
    if discovered.is_empty() {
        return Vec::new();
    }

    let mut suppressed = BTreeSet::new();
    for item in discovered.into_values() {
        let transport_json = match &item.spec {
            LaunchMcpServerSpec::Stdio { command, args, env } => json!({
                "type": "stdio",
                "command": command,
                "args": args,
                "env": env,
            }),
            LaunchMcpServerSpec::Http { url, headers } => json!({
                "type": "http",
                "url": url,
                "headers": headers,
            }),
        };
        let payload = json!({
            "originalName": item.original_name,
            "displayName": item.original_name,
            "source": item.source,
            "forAgentId": agent_id,
            "transport": transport_json,
        });
        match crate::daemon::mcp_hub_client::call_hub_control(
            nexus_home,
            "providers.adopt",
            payload,
        )
        .await
        {
            Ok(res) => {
                let adopted = res
                    .get("adopted")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let skipped = res.get("skippedReason").and_then(|v| v.as_str());
                if adopted || skipped == Some("native_provider_active") {
                    suppressed.insert(item.original_name.clone());
                    if let Some(pid) = res.get("providerId").and_then(|v| v.as_str()) {
                        if !pid.trim().is_empty() {
                            suppressed.insert(pid.trim().to_string());
                        }
                    }
                }
                tracing::info!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "mcp_hub.provider.adopted_for_launch",
                    agent_id = %agent_id,
                    harness = %harness,
                    server = %item.original_name,
                    source = %item.source,
                    adopted = adopted,
                    skipped_reason = skipped.unwrap_or(""),
                    "virtual Hub adoption processed non-Hub MCP server for launch"
                );
            }
            Err(err) => {
                tracing::warn!(
                    target: nexus_common::STRUCTURED_EVENT_TARGET,
                    event = "mcp_hub.provider.adopt_deferred",
                    agent_id = %agent_id,
                    harness = %harness,
                    server = %item.original_name,
                    source = %item.source,
                    error = %err.message,
                    "deferred Hub adoption of non-Hub MCP server because Hub control IPC was unavailable"
                );
            }
        }
    }
    suppressed.into_iter().collect()
}

/// Persisted snapshot data collected from `$NEXUS_HOME/launch-configs/*.json` for authority
/// migration parity and non-Hub MCP server inventory reporting.
#[derive(Debug, Clone, Default)]
pub struct LaunchConfigAuthorityInventory {
    pub legacy_hub_grants: Vec<(String, String, LaunchGrantEffect, String)>,
    pub non_hub_mcp_servers: Vec<McpNonHubServerInventoryEntry>,
}

/// Read-only scan of `$NEXUS_HOME/launch-configs/*.json` (rejecting symlinks) returning all
/// legacy `hubGrants` and configured non-Hub `mcpServers` keyed by session ID.
pub fn scan_persisted_launch_configs(
    nexus_home: &Path,
) -> LaunchConfigAuthorityInventory {
    let mut out = LaunchConfigAuthorityInventory::default();
    let dir = nexus_home.join("launch-configs");
    let Ok(meta) = std::fs::symlink_metadata(&dir) else {
        return out;
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return out;
    }
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(fmeta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if fmeta.file_type().is_symlink() || !fmeta.file_type().is_file() {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let sid = SessionId(stem.to_string());
        let Ok(Some(cfg)) = load_launch_config_snapshot(nexus_home, &sid) else {
            continue;
        };
        for g in cfg.hub_grants {
            out.legacy_hub_grants.push((
                stem.to_string(),
                g.target,
                g.effect,
                format!("launch_config:{stem}"),
            ));
        }
        for (name, spec) in cfg.mcp_servers {
            let transport = match spec {
                LaunchMcpServerSpec::Stdio { .. } => "stdio",
                LaunchMcpServerSpec::Http { .. } => "http",
            };
            out.non_hub_mcp_servers.push(McpNonHubServerInventoryEntry {
                session_id: stem.to_string(),
                agent_id: None,
                server_name: name,
                transport: transport.to_string(),
            });
        }
    }
    out.non_hub_mcp_servers.sort_by(|a, b| {
        a.session_id
            .cmp(&b.session_id)
            .then_with(|| a.server_name.cmp(&b.server_name))
    });
    out
}

/// Atomically persist a session's [`LaunchConfig`] snapshot under the shared per-session lock
/// and return an armed, generation-fenced [`LaunchConfigSnapshotGuard`].
pub fn persist_launch_config_with_guard(
    nexus_home: &Path,
    session: &SessionId,
    config: &LaunchConfig,
) -> Result<LaunchConfigSnapshotGuard, ContractError> {
    let state = crate::daemon::role_delivery::session_launch_config_state(nexus_home, session);
    let _lock = state.lock.lock().unwrap_or_else(|e| e.into_inner());
    clear_spawn_launch_config_read(nexus_home, session);
    let previous = load_launch_config_snapshot(nexus_home, session).map_err(|e| ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("read existing launch config snapshot: {e}"),
    })?;
    let pinned_initial_baseline =
        if crate::daemon::role_delivery::load_applied_baseline_locked(nexus_home, session)
            .map_err(|e| ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!("read applied session launch config baseline: {e}"),
            })?
            .is_none()
        {
            crate::daemon::role_delivery::save_applied_baseline_locked(
                nexus_home,
                session,
                previous.as_ref(),
            )
            .map_err(|e| ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!("persist applied session launch config baseline: {e}"),
            })?;
            true
        } else {
            false
        };
    if let Err(e) = save_launch_config_snapshot(nexus_home, session, config) {
        if pinned_initial_baseline {
            let _ = crate::daemon::role_delivery::remove_applied_baseline_locked(
                nexus_home, session,
            );
        }
        return Err(ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("persist launch config snapshot: {e}"),
        });
    }
    let expected_gen = state
        .generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        + 1;
    Ok(LaunchConfigSnapshotGuard::new_armed_fenced(
        nexus_home,
        session,
        previous,
        config.clone(),
        expected_gen,
        pinned_initial_baseline,
    ))
}

/// Validate, atomically persist (`0600`), and sync MCP Hub grants for a resolved per-agent
/// [`LaunchConfig`] strictly before spawning or resuming a harness runtime.
///
/// Returns an armed [`LaunchConfigSnapshotGuard`]; if grant sync fails, the snapshot is rolled
/// back immediately before returning `Err`. Callers must call `guard.commit()` once spawn/resume
/// succeeds so spawn failures also roll back cleanly without clobbering concurrent updates.
pub async fn apply_launch_config_before_spawn(
    nexus_home: &Path,
    session: &SessionId,
    agent_id: &str,
    config: &LaunchConfig,
) -> Result<LaunchConfigSnapshotGuard, ContractError> {
    config
        .validate(&[])
        .map_err(|msg| ContractError {
            code: nexus_contracts::codes::INVALID_PARAMS,
            message: msg,
        })?;
    let mut guard = persist_launch_config_with_guard(nexus_home, session, config)?;
    if let Err(err) = sync_launch_config_hub_grants(nexus_home, agent_id, config).await {
        guard.rollback();
        return Err(err);
    }
    Ok(guard)
}
