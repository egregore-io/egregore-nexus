//! Version- and account-keyed persistent cache for Claude Code's model/effort catalog.
//!
//! Reads the installed Claude Code catalog once per `(claude_version, account_key)` pair,
//! stores it atomically under `<NEXUS_HOME>/runtime/claude-model-catalog-cache.json`, and
//! serves every Claude session and Lens request from memory. Older running sessions stay
//! pinned to their launch-time Claude binary version even after the installed binary upgrades.

use super::model_catalog::{discover, ClaudeProbeContext, ModelCatalog};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

pub const CACHE_FILENAME: &str = "claude-model-catalog-cache.json";
pub const HOST_ACCOUNT_KEY: &str = "host";
/// Claude CLI versions explicitly checked against this headed adapter.
pub const CHECKED_CLAUDE_VERSIONS: &[&str] = &["2.1.354", "2.1.357"];
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const CACHE_SCHEMA_VERSION: u32 = 1;

/// Whether a reported Claude CLI version string matches a checked adapter version.
pub fn is_checked_claude_version(version: &str) -> bool {
    let normalized = version
        .trim()
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_start_matches('v');
    !normalized.is_empty() && CHECKED_CLAUDE_VERSIONS.contains(&normalized)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedClaudeCatalogEntry {
    pub claude_version: String,
    pub account_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_path: Option<String>,
    pub fetched_at_ms: i64,
    pub catalog: ModelCatalog,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DiskCatalogCache {
    schema_version: u32,
    #[serde(default)]
    entries: BTreeMap<String, CachedClaudeCatalogEntry>,
}

/// Shared, disk-backed Claude model catalog cache keyed by `(claude_version, account_key)`.
pub struct ClaudeCatalogCache {
    path: PathBuf,
    entries: Mutex<BTreeMap<String, CachedClaudeCatalogEntry>>,
    probe_gate: tokio::sync::Mutex<()>,
}

impl ClaudeCatalogCache {
    /// Load an existing cache file into memory, or start empty when absent/unreadable.
    pub fn load_or_new(path: PathBuf) -> Self {
        let entries = load_disk_entries(&path).unwrap_or_default();
        Self {
            path,
            entries: Mutex::new(entries),
            probe_gate: tokio::sync::Mutex::new(()),
        }
    }

    /// Standard cache location under `<nexus_home>/runtime/claude-model-catalog-cache.json`.
    pub fn default_path(nexus_home: impl AsRef<Path>) -> PathBuf {
        nexus_home.as_ref().join("runtime").join(CACHE_FILENAME)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn cache_key(claude_version: &str, account_key: &str) -> String {
        let ver = normalize_key_part(claude_version);
        let acc = normalize_account_key(account_key);
        format!("{ver}:{acc}")
    }

    /// Exact lookup for `(claude_version, account_key)`.
    pub fn get(&self, claude_version: &str, account_key: &str) -> Option<ModelCatalog> {
        let key = Self::cache_key(claude_version, account_key);
        self.entries
            .lock()
            .unwrap()
            .get(&key)
            .map(|entry| entry.catalog.clone())
    }

    /// Resolve a catalog for a session:
    /// 1. If `launch_version` is known and cached for `account_key`, serve that launch-version
    ///    entry (so older running sessions remain consistent after a binary upgrade).
    /// 2. Otherwise serve `(current_version, account_key)` when cached.
    /// 3. If `launch_version` was set and neither exact key exists, fall back to the most
    ///    recently fetched cached entry for `account_key` if available.
    pub fn get_for_launch_version(
        &self,
        launch_version: Option<&str>,
        current_version: Option<&str>,
        account_key: &str,
    ) -> Option<ModelCatalog> {
        let acc = normalize_account_key(account_key);
        let guard = self.entries.lock().unwrap();
        if let Some(launch) = launch_version.map(str::trim).filter(|s| !s.is_empty()) {
            let key = Self::cache_key(launch, &acc);
            if let Some(entry) = guard.get(&key) {
                return Some(entry.catalog.clone());
            }
        }
        if let Some(current) = current_version.map(str::trim).filter(|s| !s.is_empty()) {
            let key = Self::cache_key(current, &acc);
            if let Some(entry) = guard.get(&key) {
                return Some(entry.catalog.clone());
            }
        }
        if launch_version.is_some() {
            return guard
                .values()
                .filter(|entry| entry.account_key == acc)
                .max_by_key(|entry| entry.fetched_at_ms)
                .map(|entry| entry.catalog.clone());
        }
        None
    }

    /// Store a discovered catalog for `(claude_version, account_key)` and persist atomically.
    pub fn put(
        &self,
        claude_version: &str,
        account_key: &str,
        binary_path: Option<&str>,
        catalog: ModelCatalog,
    ) -> Result<(), String> {
        let ver = normalize_key_part(claude_version);
        let acc = normalize_account_key(account_key);
        let key = format!("{ver}:{acc}");
        let entry = CachedClaudeCatalogEntry {
            claude_version: ver,
            account_key: acc,
            binary_path: binary_path.map(str::to_owned),
            fetched_at_ms: nexus_common::now(),
            catalog,
        };
        let snapshot = {
            let mut guard = self.entries.lock().unwrap();
            guard.insert(key, entry);
            guard.clone()
        };
        persist_disk_entries(&self.path, &snapshot)
    }

    /// Remove cached entries for a specific `account_key` (or all accounts when `None`)
    /// and persist atomically. Returns the number of entries removed.
    pub fn invalidate(&self, account_key: Option<&str>) -> Result<usize, String> {
        let filter_acc = account_key.map(normalize_account_key);
        let (removed, snapshot) = {
            let mut guard = self.entries.lock().unwrap();
            let before = guard.len();
            match filter_acc.as_deref() {
                Some(acc) => guard.retain(|_, entry| entry.account_key != acc),
                None => guard.clear(),
            }
            (before.saturating_sub(guard.len()), guard.clone())
        };
        persist_disk_entries(&self.path, &snapshot)?;
        Ok(removed)
    }

    /// Snapshot all currently cached entries (for diagnostics / admin reporting).
    pub fn entries_snapshot(&self) -> Vec<CachedClaudeCatalogEntry> {
        self.entries.lock().unwrap().values().cloned().collect()
    }

    /// Serve from cache for `(launch_version | current_version, account_key)` with zero
    /// subprocesses on hit; serialize and probe `claude --print ... initialize` once on miss.
    pub async fn get_or_discover(
        &self,
        ctx: &ClaudeProbeContext,
        launch_version: Option<&str>,
        account_key: &str,
    ) -> Option<(String, ModelCatalog)> {
        let acc = normalize_account_key(account_key);
        if let Some(launch) = launch_version.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(cat) = self.get(launch, &acc) {
                return Some((launch.to_owned(), cat));
            }
        }
        let detected_version = detect_claude_version(ctx).await;
        if let Some(cat) =
            self.get_for_launch_version(launch_version, detected_version.as_deref(), &acc)
        {
            let ver = launch_version
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or(detected_version)
                .unwrap_or_else(|| "unknown".to_owned());
            return Some((ver, cat));
        }

        let _guard = self.probe_gate.lock().await;
        let detected_version = match detected_version {
            Some(v) => Some(v),
            None => detect_claude_version(ctx).await,
        };
        if let Some(cat) =
            self.get_for_launch_version(launch_version, detected_version.as_deref(), &acc)
        {
            let ver = launch_version
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or(detected_version)
                .unwrap_or_else(|| "unknown".to_owned());
            return Some((ver, cat));
        }
        let catalog = discover(ctx).await?;
        let ver = detected_version
            .or_else(|| launch_version.map(str::to_owned))
            .unwrap_or_else(|| "unknown".to_owned());
        let binary_path =
            crate::resolve_claude_code_executable_in_context(ctx.cwd.as_deref(), &ctx.env)
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
        let _ = self.put(&ver, &acc, binary_path.as_deref(), catalog.clone());
        Some((ver, catalog))
    }

    /// Force-refresh the catalog for `account_key` against the currently installed Claude binary.
    pub async fn refresh(
        &self,
        ctx: &ClaudeProbeContext,
        account_key: &str,
    ) -> Result<(String, ModelCatalog), String> {
        let acc = normalize_account_key(account_key);
        let _guard = self.probe_gate.lock().await;
        let _ = self.invalidate(Some(&acc));
        let ver = detect_claude_version(ctx)
            .await
            .unwrap_or_else(|| "unknown".to_owned());
        let catalog = discover(ctx)
            .await
            .ok_or_else(|| "claude model catalog probe failed".to_owned())?;
        let binary_path =
            crate::resolve_claude_code_executable_in_context(ctx.cwd.as_deref(), &ctx.env)
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
        self.put(&ver, &acc, binary_path.as_deref(), catalog.clone())?;
        Ok((ver, catalog))
    }
}

/// Detect the installed Claude Code CLI version via `claude --version`.
pub async fn detect_claude_version(ctx: &ClaudeProbeContext) -> Option<String> {
    let executable =
        crate::resolve_claude_code_executable_in_context(ctx.cwd.as_deref(), &ctx.env).ok()?;
    let version_args = vec!["--version".to_string()];
    let launch_spec = nexus_harness_core::resolve_windows_cmd_launch_spec(
        &executable.to_string_lossy(),
        &version_args,
        ctx.cwd.as_deref(),
        &ctx.env,
        cfg!(windows),
    )
    .ok()?;
    let mut command =
        tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);
    if let Some(cwd) = ctx.cwd.as_deref().filter(|path| path.is_dir()) {
        command.current_dir(cwd);
    }
    for (key, value) in &ctx.env {
        if !key.to_ascii_uppercase().starts_with("NEXUS_") {
            command.env(key, value);
        }
    }
    let output = tokio::time::timeout(VERSION_PROBE_TIMEOUT, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_claude_version_output(&stdout)
}

/// Parse the leading version token from `claude --version` output (e.g. `"2.1.354 (Claude Code)"` -> `"2.1.354"`).
pub fn parse_claude_version_output(stdout: &str) -> Option<String> {
    for line in stdout.lines() {
        for token in line.split_whitespace() {
            let trimmed = token
                .trim_start_matches('v')
                .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '.' && c != '-');
            let mut parts = trimmed.split('.');
            let major = parts.next()?;
            let minor = parts.next();
            if !major.is_empty()
                && major.bytes().all(|b| b.is_ascii_digit())
                && minor.is_some_and(|m| !m.is_empty() && m.bytes().all(|b| b.is_ascii_digit()))
            {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn normalize_key_part(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "unknown".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub fn normalize_account_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        HOST_ACCOUNT_KEY.to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn load_disk_entries(path: &Path) -> Option<BTreeMap<String, CachedClaudeCatalogEntry>> {
    let bytes = std::fs::read(path).ok()?;
    let parsed: DiskCatalogCache = serde_json::from_slice(&bytes).ok()?;
    if parsed.schema_version != CACHE_SCHEMA_VERSION {
        return None;
    }
    Some(parsed.entries)
}

fn persist_disk_entries(
    path: &Path,
    entries: &BTreeMap<String, CachedClaudeCatalogEntry>,
) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create catalog cache dir: {e}"))?;
    }
    let payload = DiskCatalogCache {
        schema_version: CACHE_SCHEMA_VERSION,
        entries: entries.clone(),
    };
    let json = serde_json::to_vec_pretty(&payload)
        .map_err(|e| format!("failed to serialize catalog cache: {e}"))?;
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(CACHE_FILENAME),
        std::process::id(),
        nexus_common::now()
    );
    let tmp_path = path.with_file_name(tmp_name);
    std::fs::write(&tmp_path, json)
        .map_err(|e| format!("failed to write catalog cache temp file: {e}"))?;
    std::fs::rename(&tmp_path, path)
        .map_err(|e| format!("failed to rename catalog cache into place: {e}"))?;
    Ok(())
}
