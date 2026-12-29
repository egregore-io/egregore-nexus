//! Per-runtime bridge directory and launch-local Antigravity plugin/settings files.
//!
//! Headed Antigravity (`agy`) discovers workspace plugins under `<cwd>/.agents/plugins/<name>/`
//! containing `plugin.json`, `hooks.json`, `mcp_config.json`, and optional `skills/<name>/SKILL.md`.
//! Passing `--settings <bridge_dir>/settings.json` supplies `trustedWorkspaces` for this session
//! only, skipping the interactive trust dialog without mutating `~/.gemini/antigravity-cli/settings.json`.

use std::path::{Path, PathBuf};

use nexus_contracts::SessionId;
use serde_json::{json, Value};

/// The `nexus-bus` skill bundled inside the launch-local Antigravity plugin.
pub const SKILL_MD: &str = include_str!("../skill.md");

/// Plugin folder name under `<cwd>/.agents/plugins/`.
pub const PLUGIN_NAME: &str = "nexus-bridge";

/// Append-only JSON object stream for Antigravity lifecycle and tool hook records.
pub const HOOK_LOG_FILE: &str = "hooks.jsonl";

/// Hook helper script written inside the per-runtime bridge directory.
pub const HOOK_SCRIPT_FILE: &str = "hook.sh";

/// Session-only Antigravity settings file passed via `--settings`.
pub const SETTINGS_FILE: &str = "settings.json";

/// Launch-local Nexus identity stamped into the bridge directory.
pub const BRIDGE_IDENTITY_FILE: &str = "identity.env";

/// Static allowlist of `nexus-bus` MCP tools auto-allowed for THIS session's launch-local bridge.
///
/// Must stay in exact sync with `core/crates/nexus/src/cli/commands/mcp/tools.rs::registry()`.
pub const NEXUS_BUS_ALLOWED_TOOLS: &[&str] = &[
    "dm", "post", "reply", "publish", "members", "rename", "threads", "history", "read", "search",
    "inbox",
];

/// Defensive upper bound (2 MiB) when read-only loading user `settings.json` for permission merging.
const MAX_USER_SETTINGS_BYTES: u64 = 2 * 1024 * 1024;

/// Flat (non-matcher) Antigravity hook events captured by the native bridge.
pub const FLAT_HOOK_EVENTS: &[&str] = &["SessionStart", "PreInvocation", "PostInvocation", "Stop"];

/// Tool-matcher Antigravity hook events captured by the native bridge.
pub const TOOL_HOOK_EVENTS: &[&str] = &["PreToolUse", "PostToolUse"];

/// File layout for one Antigravity native bridge runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AntigravityNativeBridgePaths {
    pub bridge_dir: PathBuf,
    pub settings_path: PathBuf,
    pub hook_log_path: PathBuf,
    pub hook_script_path: PathBuf,
    pub identity_path: PathBuf,
    pub statusline_path: PathBuf,
    pub statusline_script_path: PathBuf,
}

impl AntigravityNativeBridgePaths {
    /// Construct deterministic paths under the Nexus state root for `runtime_id`.
    pub fn new(state_root: &Path, runtime_id: &SessionId) -> Self {
        let bridge_dir = bridge_dir(state_root, runtime_id);
        Self::from_bridge_dir(bridge_dir)
    }

    /// Reconstruct bridge paths from a persisted `bridge_dir`.
    pub fn from_bridge_dir(bridge_dir: PathBuf) -> Self {
        Self {
            settings_path: bridge_dir.join(SETTINGS_FILE),
            hook_log_path: bridge_dir.join(HOOK_LOG_FILE),
            hook_script_path: bridge_dir.join(HOOK_SCRIPT_FILE),
            identity_path: bridge_dir.join(BRIDGE_IDENTITY_FILE),
            statusline_path: bridge_dir.join(super::statusline::STATUSLINE_FILE),
            statusline_script_path: bridge_dir.join(super::statusline::STATUSLINE_SCRIPT_FILE),
            bridge_dir,
        }
    }

    /// Daemon-owned agents root (`<state_root>/agents`) derived from a canonical bridge layout
    /// `<state_root>/antigravity-sessions/<runtime_id>/bridge`.
    pub fn owned_agents_root(&self) -> Option<PathBuf> {
        let runtime_dir = self.bridge_dir.parent()?;
        let sessions_dir = runtime_dir.parent()?;
        if sessions_dir.file_name().and_then(|s| s.to_str()) != Some("antigravity-sessions") {
            return None;
        }
        let state_root = sessions_dir.parent()?;
        Some(state_root.join("agents"))
    }
}

/// Deterministic bridge directory for a headed Antigravity runtime.
pub fn bridge_dir(state_root: &Path, runtime_id: &SessionId) -> PathBuf {
    state_root
        .join("antigravity-sessions")
        .join(runtime_id.0.as_str())
        .join("bridge")
}

/// Deterministic internal-storage plugin workspace root for an Antigravity runtime (T-1865 Slice 3).
///
/// Passed to `agy` via `--add-dir <plugin_workspace_dir>` so `agy` discovers
/// `.agents/plugins/nx-<8hex>/{plugin.json,hooks.json,mcp_config.json,skills/,rules/}` while
/// `cwd` stays the user's clean workspace `X` with zero Nexus files written into `X`.
pub fn plugin_workspace_dir(state_root: &Path, runtime_id: &SessionId) -> PathBuf {
    state_root
        .join("antigravity-sessions")
        .join(runtime_id.0.as_str())
        .join("plugin-workspace")
}

/// Plugin folder name under `<cwd>/.agents/plugins/` for a specific runtime session.
///
/// Using a short, strict kebab-case, per-session unique plugin name (`nx-<8hex>`, 11 chars)
/// serves two requirements verified empirically on `agy 1.5.26`:
/// 1. Prevents a stale `nexus-bridge` plugin discovered by `agy` in `$HOME/.agents/plugins/`
///    or an `--add-dir` ancestor directory from shadowing this session's MCP config or hooks.
/// 2. Keeps the full MCP tool prefix `mcp_<plugin>_nexus-bus_` (26 chars) well under `agy`'s
///    64-character tool-name limit (`^[a-zA-Z0-9_-]{1,64}$`), leaving 38 characters for tool
///    names instead of dropping `post`, `reply`, `members`, etc.
pub fn plugin_name_for_session(session_id: Option<&SessionId>) -> String {
    match session_id {
        Some(sid) if !sid.0.trim().is_empty() => {
            use sha2::{Digest, Sha256};
            let digest = Sha256::digest(sid.0.trim().as_bytes());
            format!(
                "nx-{:02x}{:02x}{:02x}{:02x}",
                digest[0], digest[1], digest[2], digest[3]
            )
        }
        _ => PLUGIN_NAME.to_string(),
    }
}

/// Legacy pre-T-1135 plugin folder name (`nexus-bridge-<sanitized_session_id>`), retained
/// exclusively for safe stale-directory cleanup on session resume and backward-compatible
/// operator `deny`/`ask` glob matching (`mcp(nexus-bridge-*/*)`).
fn legacy_plugin_name_for_session(session_id: Option<&SessionId>) -> Option<String> {
    let sid = session_id?.0.trim();
    if sid.is_empty() {
        return None;
    }
    let safe: String = sid
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    Some(format!("{PLUGIN_NAME}-{safe}"))
}

/// Plugin directory path inside a runtime's launch `cwd` for `session_id`.
pub fn plugin_dir_for_session(cwd: &Path, session_id: Option<&SessionId>) -> PathBuf {
    cwd.join(".agents")
        .join("plugins")
        .join(plugin_name_for_session(session_id))
}

/// Default plugin directory path inside a runtime's launch `cwd` (when no session id is bound).
pub fn plugin_dir(cwd: &Path) -> PathBuf {
    plugin_dir_for_session(cwd, None)
}

/// MCP server identifier registered by Antigravity for a launch-local plugin's `nexus-bus` server.
///
/// Antigravity namespaces plugin MCP servers as `<plugin_name>_<server_key>` (verified on
/// `agy 1.5.26`: `nx-<8hex>_nexus-bus`).
pub fn mcp_server_name_for_session(session_id: &str) -> String {
    let sid = SessionId(session_id.to_string());
    format!("{}_nexus-bus", plugin_name_for_session(Some(&sid)))
}

fn mcp_hub_server_name_for_opt_session(session_id: Option<&str>) -> String {
    let sid = session_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| SessionId(s.to_string()));
    format!(
        "{}_{}",
        plugin_name_for_session(sid.as_ref()),
        nexus_common::MCP_HUB_ENTRY_NAME
    )
}

/// MCP server identifier registered by Antigravity for a launch-local plugin's single
/// `"nexus-bus"` MCP Hub entry (`nx-<8hex>_nexus-bus`).
pub fn mcp_hub_server_name_for_session(session_id: &str) -> String {
    mcp_hub_server_name_for_opt_session(Some(session_id))
}

/// Validate an Antigravity `conversationId` as a single safe path component.
///
/// Rejects empty strings, `.`, `..`, embedded `..`, path separators (`/`, `\`), NUL, whitespace,
/// and control characters.
pub fn validate_conversation_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id != "."
        && id != ".."
        && !id.contains("..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Expected Antigravity provider brain directory under `$HOME` (`$HOME/.gemini/antigravity-cli/brain`).
pub fn default_brain_root() -> Option<PathBuf> {
    nexus_common::user_home_dir().map(|h| {
        h.join(".gemini")
            .join("antigravity-cli")
            .join("brain")
    })
}

/// Expected user Antigravity CLI settings path under `$HOME`
/// (`$HOME/.gemini/antigravity-cli/settings.json`).
pub fn default_user_settings_path() -> Option<PathBuf> {
    nexus_common::user_home_dir().map(|h| {
        h.join(".gemini")
            .join("antigravity-cli")
            .join(SETTINGS_FILE)
    })
}

/// Default transcript location under `$HOME/.gemini/antigravity-cli/brain/<conv_id>/...` for a
/// validated conversation id, used to seed a pre-launch cursor when resuming an existing
/// conversation. Returns `None` if `conversation_id` fails [`validate_conversation_id`].
pub fn default_transcript_path_for_conversation(
    home: &Path,
    conversation_id: &str,
) -> Option<PathBuf> {
    if !validate_conversation_id(conversation_id) {
        return None;
    }
    Some(
        home.join(".gemini")
            .join("antigravity-cli")
            .join("brain")
            .join(conversation_id)
            .join(".system_generated")
            .join("logs")
            .join("transcript_full.jsonl"),
    )
}

/// Validate that `candidate` is an owned, non-symlink regular file located strictly inside
/// `<brain_root>/<conversation_id>/...` with no traversal (`..`) or symlink components inside the
/// conversation directory.
pub fn validate_transcript_path_under_brain_root(
    brain_root: &Path,
    conversation_id: &str,
    candidate: &Path,
) -> Option<PathBuf> {
    if !validate_conversation_id(conversation_id) || !candidate.is_absolute() {
        return None;
    }
    if candidate
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return None;
    }
    let conv_dir = brain_root.join(conversation_id);
    let rel = candidate.strip_prefix(&conv_dir).ok()?;
    let rel_comps: Vec<_> = rel.components().collect();
    if rel_comps.is_empty()
        || !rel_comps
            .iter()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }

    // Refuse symlinks at `<brain_root>/<conversation_id>` and every descendant down to the leaf.
    let mut cur = conv_dir.clone();
    match std::fs::symlink_metadata(&cur) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return None;
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }
    for (idx, comp) in rel_comps.iter().enumerate() {
        cur.push(comp);
        let is_leaf = idx + 1 == rel_comps.len();
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return None;
                }
                if is_leaf {
                    if !meta.file_type().is_file() {
                        return None;
                    }
                } else if !meta.file_type().is_dir() {
                    return None;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }

    // When both conv_dir and candidate exist, verify canonical containment as well.
    if let (Ok(canon_conv), Ok(canon_file)) = (
        std::fs::canonicalize(&conv_dir),
        std::fs::canonicalize(candidate),
    ) {
        if !canon_file.starts_with(&canon_conv) {
            return None;
        }
    }

    Some(candidate.to_path_buf())
}

/// Validate `candidate` against `$HOME/.gemini/antigravity-cli/brain/<conversation_id>/...`.
pub fn validate_transcript_path_for_default_brain(
    conversation_id: &str,
    candidate: &Path,
) -> Option<PathBuf> {
    let brain_root = default_brain_root()?;
    validate_transcript_path_under_brain_root(&brain_root, conversation_id, candidate)
}

/// Resolve `dir` as a daemon-owned agent folder ONLY when it exists as a real (non-symlink)
/// directory whose canonical path is strictly contained under the canonical configured
/// `owned_agents_root` (no lexical `..` traversal, no symlink escape, no path-spelling heuristic).
fn resolve_owned_agent_workspace(dir: &str, owned_agents_root: Option<&Path>) -> Option<PathBuf> {
    let root = owned_agents_root?;
    let canon_root = std::fs::canonicalize(root).ok()?;
    if !canon_root.is_dir() {
        return None;
    }
    let trimmed = dir.trim();
    if trimmed.is_empty() {
        return None;
    }
    let raw_path = Path::new(trimmed);
    if raw_path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return None;
    }
    let meta = std::fs::symlink_metadata(raw_path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return None;
    }
    let canon_dir = std::fs::canonicalize(raw_path).ok()?;
    if !canon_dir.is_dir() || !canon_dir.starts_with(&canon_root) || canon_dir == canon_root {
        return None;
    }
    // Reject intermediate symlink aliases originating outside the configured root.
    if !raw_path.starts_with(root) && !raw_path.starts_with(&canon_root) {
        return None;
    }
    Some(canon_dir)
}

fn push_trusted_workspace(trusted: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    if !trusted.iter().any(|existing| existing == trimmed) {
        trusted.push(trimmed.to_string());
    }
    if let Ok(canonical) = std::fs::canonicalize(trimmed) {
        if let Some(canon_str) = canonical.to_str() {
            if !canon_str.is_empty() && !trusted.iter().any(|existing| existing == canon_str) {
                trusted.push(canon_str.to_string());
            }
        }
    }
}

fn collect_trusted_workspaces(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_root: &UserSettingsRoot,
    owned_agents_root: Option<&Path>,
) -> Vec<String> {
    let mut trusted = Vec::new();
    push_trusted_workspace(&mut trusted, cwd);
    for dir in extra_trusted_dirs {
        if let Some(canon_owned) = resolve_owned_agent_workspace(dir, owned_agents_root) {
            let trimmed = dir.trim();
            if !trimmed.is_empty() && !trusted.iter().any(|existing| existing == trimmed) {
                trusted.push(trimmed.to_string());
            }
            if let Some(canon_str) = canon_owned.to_str() {
                if !canon_str.is_empty() && !trusted.iter().any(|existing| existing == canon_str) {
                    trusted.push(canon_str.to_string());
                }
            }
        }
    }
    if let UserSettingsRoot::Loaded(root) = user_root {
        if let Some(items) = root.get("trustedWorkspaces").and_then(Value::as_array) {
            for item in items {
                if let Some(path) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    if !trusted.iter().any(|existing| existing == path) {
                        trusted.push(path.to_string());
                    }
                }
            }
        }
    }
    trusted
}

/// Build the session-only `--settings` JSON pre-trusting the daemon-owned private session
/// directory `cwd`.
///
/// Arbitrary user `--add-dir` workspaces are intentionally NOT added to `trustedWorkspaces`:
/// empirical `agy 1.5.14` captures (`tests/fixtures/agy-1.5.14/headed_hooks_approved.jsonl`)
/// verify that `--add-dir` works while trusting only daemon-owned agent directories, preserving
/// the operator's workspace trust policy for user repositories.
pub fn session_settings(cwd: &str, extra_trusted_dirs: &[String]) -> Value {
    let trusted = collect_trusted_workspaces(cwd, extra_trusted_dirs, &UserSettingsRoot::Empty, None);
    json!({
        "trustedWorkspaces": trusted,
        "showFeedbackSurvey": false
    })
}

/// Build the session-only `--settings` JSON pre-trusting `cwd` and, when `session_id` is
/// non-empty, union-merging the operator's read-only `permissions` from `user_settings_path`
/// with explicit `mcp(<server>/<tool>)` allow entries for THIS session's 11 `nexus-bus` tools.
///
/// Empirical `agy 1.5.20` captures verify that `--settings` replaces the user `permissions`
/// object rather than unioning it, while `PreToolUse` hooks cannot bypass `McpTool`
/// confirmation. Read-only union-merging preserves all user `allow`, `deny`, `ask`, and any
/// unknown future keys under `permissions` without mutating the operator's `settings.json`.
///
/// Fail-closed invariants:
/// - Explicit operator `deny` or `ask` rules (including wildcards/globs such as `*`, `mcp`,
///   `mcp(*)`, `mcp(*/*)`, `mcp(<server>)`, `mcp(<server>/*)`, `mcp(nexus-bridge-*/*)`,
///   `mcp(*_nexus-bus/*)`, `mcp(*/dm)`, or `mcp(<server>/<tool>)`) take precedence and prevent
///   injecting any matching tool into `permissions.allow`.
/// - If `user_settings_path` exists on disk but cannot be safely opened, read, or parsed
///   (symlink, FIFO, directory, permission denied, > 2 MiB, malformed JSON, non-object root, or
///   unrecognized `permissions` shape), this function fails closed by omitting `"permissions"`
///   from the session settings so Antigravity keeps the operator's policy intact.
/// - When `session_id` is `None` or blank, `permissions` is omitted (matching [`session_settings`]).
pub fn session_settings_with_mcp_permissions(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    session_id: Option<&str>,
) -> Value {
    session_settings_with_mcp_hub_permissions(
        cwd,
        extra_trusted_dirs,
        user_settings_path,
        session_id,
        None,
    )
}

fn collect_hub_suppressed_servers(
    hub: &nexus_common::McpHubLaunchConfig,
    protected_server: &str,
) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    for raw in &hub.suppressed_servers {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed != protected_server {
            seen.insert(trimmed.to_string());
        }
    }
    seen.into_iter().collect()
}

fn is_safe_mcp_permission_server_name(server: &str) -> bool {
    !server.is_empty()
        && !server
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '(' | ')' | '*'))
}

fn insert_hub_suppressed_mcp_deny_rules(
    perms: &mut serde_json::Map<String, Value>,
    hub: &nexus_common::McpHubLaunchConfig,
    protected_server: &str,
) {
    let mut deny_list = perms
        .get("deny")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut changed = false;
    for suppressed in collect_hub_suppressed_servers(hub, protected_server) {
        if !is_safe_mcp_permission_server_name(&suppressed) {
            continue;
        }
        let entry = format!("mcp({suppressed}/*)");
        if !deny_list.iter().any(|v| v.as_str() == Some(entry.as_str())) {
            deny_list.push(Value::String(entry));
            changed = true;
        }
    }
    if changed {
        perms.insert("deny".to_string(), Value::Array(deny_list));
    }
}

fn load_custom_settings_object(path: &Path) -> std::io::Result<serde_json::Map<String, Value>> {
    use std::io::Read;

    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }

    let file = open.open(path)?;
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "custom Antigravity --settings path {} must be a regular file",
                path.display()
            ),
        ));
    }
    if meta.len() > MAX_USER_SETTINGS_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "custom Antigravity --settings file {} exceeds {} bytes",
                path.display(),
                MAX_USER_SETTINGS_BYTES
            ),
        ));
    }

    let mut buf = Vec::new();
    file.take(MAX_USER_SETTINGS_BYTES + 1)
        .read_to_end(&mut buf)?;
    if (buf.len() as u64) > MAX_USER_SETTINGS_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "custom Antigravity --settings file {} exceeds {} bytes",
                path.display(),
                MAX_USER_SETTINGS_BYTES
            ),
        ));
    }

    let parsed: Value = serde_json::from_slice(&buf).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "invalid JSON in custom Antigravity --settings {}: {err}",
                path.display()
            ),
        )
    })?;
    match parsed {
        Value::Object(map) => Ok(map),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "custom Antigravity --settings {} must contain a JSON object",
                path.display()
            ),
        )),
    }
}

/// MCP Hub variant of [`session_settings_with_mcp_permissions`].
///
/// When `mcp_hub` is `Some`:
/// - Permits `mcp(<plugin>_nexus-bus/*)` (while honoring operator `deny`/`ask` rules from
///   `user_settings_path` read-only and failing closed on unsafe user settings).
/// - Suppresses migrated global MCP servers launch-locally via `permissions.deny` rules
///   (`mcp(<server>/*)`), never writing an unknown top-level `"mcp"` key (which `agy --settings`
///   rejects) and never touching `~/.gemini/config/mcp_config.json` or
///   `~/.gemini/antigravity-cli/settings.json`.
pub fn session_settings_with_mcp_hub_permissions(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    session_id: Option<&str>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> Value {
    session_settings_with_mcp_hub_permissions_and_owned_root(
        cwd,
        extra_trusted_dirs,
        user_settings_path,
        session_id,
        mcp_hub,
        None,
    )
}

pub fn session_settings_with_mcp_hub_permissions_and_owned_root(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    session_id: Option<&str>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    owned_agents_root: Option<&Path>,
) -> Value {
    let mut settings = session_settings(cwd, extra_trusted_dirs);
    let user_root = load_user_settings_root(user_settings_path);
    let trusted = collect_trusted_workspaces(cwd, extra_trusted_dirs, &user_root, owned_agents_root);
    if let Some(obj) = settings.as_object_mut() {
        obj.insert(
            "trustedWorkspaces".to_string(),
            Value::Array(trusted.into_iter().map(Value::String).collect()),
        );
    }
    let sid = session_id.map(str::trim).filter(|s| !s.is_empty());
    if sid.is_none() && mcp_hub.is_none() {
        return settings;
    }

    let mut perms = match extract_user_permissions(user_root) {
        UserPermissionsLoad::Empty => serde_json::Map::new(),
        UserPermissionsLoad::Loaded(perms) => perms,
        UserPermissionsLoad::UnsafeFailClosed => return settings,
    };

    if let Some(sid) = sid {
        let deny_rules = extract_permission_rules(&perms, "deny");
        let ask_rules = extract_permission_rules(&perms, "ask");
        migrate_legacy_session_mcp_policy_rules(&mut perms, &deny_rules, &ask_rules, sid, mcp_hub);
        insert_session_mcp_allow_rule(&mut perms, &deny_rules, &ask_rules, sid, mcp_hub);
    }
    if let Some(hub) = mcp_hub {
        let protected = mcp_hub_server_name_for_opt_session(sid);
        insert_hub_suppressed_mcp_deny_rules(&mut perms, hub, &protected);
    }

    if !perms.is_empty() {
        if let Some(obj) = settings.as_object_mut() {
            obj.insert("permissions".to_string(), Value::Object(perms));
        }
    }
    settings
}

/// Compose an optional operator-supplied `--settings` JSON file with headed Antigravity session
/// trust, `mcp(<plugin>_nexus-bus/*)` permissions, and MCP Hub `permissions.deny` suppressions
/// without mutating `custom_settings_path` or `user_settings_path` or emitting an unknown `"mcp"`
/// top-level key.
pub fn session_settings_with_custom_and_mcp_hub_permissions(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    custom_settings_path: Option<&Path>,
    session_id: Option<&str>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    session_settings_with_custom_mcp_hub_and_owned_root(
        cwd,
        extra_trusted_dirs,
        user_settings_path,
        custom_settings_path,
        session_id,
        mcp_hub,
        None,
    )
}

pub fn session_settings_with_custom_mcp_hub_and_owned_root(
    cwd: &str,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    custom_settings_path: Option<&Path>,
    session_id: Option<&str>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    owned_agents_root: Option<&Path>,
) -> std::io::Result<Value> {
    let Some(custom_path) = custom_settings_path else {
        return Ok(session_settings_with_mcp_hub_permissions_and_owned_root(
            cwd,
            extra_trusted_dirs,
            user_settings_path,
            session_id,
            mcp_hub,
            owned_agents_root,
        ));
    };

    let mut root = load_custom_settings_object(custom_path)?;
    if root.contains_key("mcp") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "custom Antigravity --settings {} contains unsupported top-level \"mcp\" key rejected by agy --settings; use permissions.deny rules instead",
                custom_path.display()
            ),
        ));
    }
    let user_root = load_user_settings_root(user_settings_path);

    let mut trusted: Vec<String> = match root.get("trustedWorkspaces") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str().map(str::to_string).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "custom Antigravity --settings {} trustedWorkspaces entries must be strings",
                            custom_path.display()
                        ),
                    )
                })
            })
            .collect::<std::io::Result<Vec<_>>>()?,
        Some(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "custom Antigravity --settings {} trustedWorkspaces must be an array",
                    custom_path.display()
                ),
            ));
        }
    };
    for path in collect_trusted_workspaces(cwd, extra_trusted_dirs, &user_root, owned_agents_root) {
        if !trusted.iter().any(|existing| existing == &path) {
            trusted.push(path);
        }
    }
    root.insert(
        "trustedWorkspaces".to_string(),
        Value::Array(trusted.into_iter().map(Value::String).collect()),
    );
    root.entry("showFeedbackSurvey".to_string())
        .or_insert(Value::Bool(false));

    let sid = session_id.map(str::trim).filter(|s| !s.is_empty());
    let protected = mcp_hub_server_name_for_opt_session(sid);
    let user_perms_load = extract_user_permissions(user_root);
    match root.get("permissions").cloned() {
        None | Some(Value::Null) => {
            root.remove("permissions");
            if sid.is_some() || mcp_hub.is_some() {
                let mut perms = match user_perms_load {
                    UserPermissionsLoad::Empty => Some(serde_json::Map::new()),
                    UserPermissionsLoad::Loaded(perms) => Some(perms),
                    UserPermissionsLoad::UnsafeFailClosed => None,
                };
                if let Some(ref mut perms) = perms {
                    if let Some(sid) = sid {
                        let deny_rules = extract_permission_rules(perms, "deny");
                        let ask_rules = extract_permission_rules(perms, "ask");
                        migrate_legacy_session_mcp_policy_rules(
                            perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                        insert_session_mcp_allow_rule(perms, &deny_rules, &ask_rules, sid, mcp_hub);
                    }
                    if let Some(hub) = mcp_hub {
                        insert_hub_suppressed_mcp_deny_rules(perms, hub, &protected);
                    }
                }
                if let Some(perms) = perms.filter(|p| !p.is_empty()) {
                    root.insert("permissions".to_string(), Value::Object(perms));
                }
            }
        }
        Some(Value::Object(mut custom_perms)) => {
            if !permissions_shape_is_valid(&custom_perms) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "custom Antigravity --settings {} permissions has unrecognized field shapes",
                        custom_path.display()
                    ),
                ));
            }
            if let Some(sid) = sid {
                match user_perms_load {
                    UserPermissionsLoad::UnsafeFailClosed => {
                        let deny_rules = extract_permission_rules(&custom_perms, "deny");
                        let ask_rules = extract_permission_rules(&custom_perms, "ask");
                        migrate_legacy_session_mcp_policy_rules(
                            &mut custom_perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                    }
                    UserPermissionsLoad::Empty => {
                        let deny_rules = extract_permission_rules(&custom_perms, "deny");
                        let ask_rules = extract_permission_rules(&custom_perms, "ask");
                        migrate_legacy_session_mcp_policy_rules(
                            &mut custom_perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                        insert_session_mcp_allow_rule(
                            &mut custom_perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                    }
                    UserPermissionsLoad::Loaded(user_perms) => {
                        let mut deny_rules = extract_permission_rules(&custom_perms, "deny");
                        deny_rules.extend(extract_permission_rules(&user_perms, "deny"));
                        let mut ask_rules = extract_permission_rules(&custom_perms, "ask");
                        ask_rules.extend(extract_permission_rules(&user_perms, "ask"));
                        migrate_legacy_session_mcp_policy_rules(
                            &mut custom_perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                        insert_session_mcp_allow_rule(
                            &mut custom_perms,
                            &deny_rules,
                            &ask_rules,
                            sid,
                            mcp_hub,
                        );
                    }
                }
            }
            if let Some(hub) = mcp_hub {
                insert_hub_suppressed_mcp_deny_rules(&mut custom_perms, hub, &protected);
            }
            root.insert("permissions".to_string(), Value::Object(custom_perms));
        }
        Some(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "custom Antigravity --settings {} permissions must be a JSON object",
                    custom_path.display()
                ),
            ));
        }
    }

    Ok(Value::Object(root))
}

fn extract_permission_rules(perms: &serde_json::Map<String, Value>, key: &str) -> Vec<String> {
    perms
        .get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// Preserve effective operator `deny` and `ask` rules written against the legacy
/// `nexus-bridge-<session>_nexus-bus` server name (or `nexus-bridge-*` globs) by appending
/// launch-local aliases targeting the compact `nx-<8hex>_nexus-bus` server name.
///
/// Global and custom settings files on disk are never mutated, already-matching wildcards
/// (`*`, `mcp`, `mcp(*/*)`, `mcp(*_nexus-bus/*)`) are not duplicated, and rules targeting
/// unrelated servers or other sessions are left untouched.
fn migrate_legacy_session_mcp_policy_rules(
    perms: &mut serde_json::Map<String, Value>,
    deny_rules: &[String],
    ask_rules: &[String],
    sid: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) {
    let Some(legacy_plugin) = legacy_plugin_name_for_session(Some(&SessionId(sid.to_string())))
    else {
        return;
    };
    let legacy_server = format!("{legacy_plugin}_{}", nexus_common::MCP_HUB_ENTRY_NAME);
    let new_server = if mcp_hub.is_some() {
        mcp_hub_server_name_for_session(sid)
    } else {
        mcp_server_name_for_session(sid)
    };
    if legacy_server == new_server {
        return;
    }

    for (key, rules) in [("deny", deny_rules), ("ask", ask_rules)] {
        let mut migrated = Vec::new();
        for rule in rules {
            for alias in translate_legacy_mcp_rule(rule, &legacy_server, &new_server) {
                if !migrated.contains(&alias) {
                    migrated.push(alias);
                }
            }
        }
        if migrated.is_empty() {
            continue;
        }
        let mut list = perms
            .get(key)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut changed = false;
        for alias in migrated {
            if !list.iter().any(|v| v.as_str() == Some(alias.as_str())) {
                list.push(Value::String(alias));
                changed = true;
            }
        }
        if changed {
            perms.insert(key.to_string(), Value::Array(list));
        }
    }
}

fn translate_legacy_mcp_rule(rule: &str, legacy_server: &str, new_server: &str) -> Vec<String> {
    let trimmed = rule.trim();
    if trimmed.is_empty() || matches!(trimmed, "*" | "mcp") {
        return Vec::new();
    }
    if let Some(inner) = trimmed
        .strip_prefix("mcp(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let inner = inner.trim();
        if inner.is_empty() {
            return Vec::new();
        }
        return match inner.split_once('/') {
            Some((server_pat, tool_pat)) => {
                let server_pat = server_pat.trim();
                let tool_pat = tool_pat.trim();
                if !tool_pat.is_empty()
                    && glob_match(server_pat, legacy_server)
                    && !glob_match(server_pat, new_server)
                {
                    vec![format!("mcp({new_server}/{tool_pat})")]
                } else {
                    Vec::new()
                }
            }
            None => {
                if glob_match(inner, legacy_server) && !glob_match(inner, new_server) {
                    vec![format!("mcp({new_server}/*)")]
                } else {
                    Vec::new()
                }
            }
        };
    }
    if trimmed.contains('*') {
        let legacy_wildcard = format!("mcp({legacy_server}/*)");
        let new_wildcard = format!("mcp({new_server}/*)");
        if glob_match(trimmed, &legacy_wildcard) && !glob_match(trimmed, &new_wildcard) {
            return vec![new_wildcard];
        }
        let mut translated = Vec::new();
        for tool in NEXUS_BUS_ALLOWED_TOOLS {
            let legacy_tool = format!("mcp({legacy_server}/{tool})");
            let new_tool = format!("mcp({new_server}/{tool})");
            if glob_match(trimmed, &legacy_tool) && !glob_match(trimmed, &new_tool) {
                translated.push(new_tool);
            }
        }
        return translated;
    }
    Vec::new()
}

fn insert_session_mcp_allow_rule(
    perms: &mut serde_json::Map<String, Value>,
    deny_rules: &[String],
    ask_rules: &[String],
    sid: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) {
    let mut allow_list = perms
        .get("allow")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let legacy_server = legacy_plugin_name_for_session(Some(&SessionId(sid.to_string())))
        .map(|legacy| format!("{legacy}_{}", nexus_common::MCP_HUB_ENTRY_NAME));

    if mcp_hub.is_some() {
        let server = mcp_hub_server_name_for_session(sid);
        let entry = format!("mcp({server}/*)");
        let already_allowed = allow_list
            .iter()
            .any(|v| v.as_str() == Some(entry.as_str()));
        let blocked = deny_rules.iter().chain(ask_rules.iter()).any(|rule| {
            operator_rule_blocks_mcp_tool(rule, &server, "*")
                || operator_rule_targets_server_tool(rule, &server)
                || legacy_server.as_deref().is_some_and(|legacy| {
                    operator_rule_blocks_mcp_tool(rule, legacy, "*")
                        || operator_rule_targets_server_tool(rule, legacy)
                })
        });
        if !already_allowed && !blocked {
            allow_list.push(Value::String(entry));
        }
    } else {
        let server = mcp_server_name_for_session(sid);
        for tool in NEXUS_BUS_ALLOWED_TOOLS {
            let entry = format!("mcp({server}/{tool})");
            let already_allowed = allow_list
                .iter()
                .any(|v| v.as_str() == Some(entry.as_str()));
            let blocked = deny_rules.iter().chain(ask_rules.iter()).any(|rule| {
                operator_rule_blocks_mcp_tool(rule, &server, tool)
                    || legacy_server
                        .as_deref()
                        .is_some_and(|legacy| operator_rule_blocks_mcp_tool(rule, legacy, tool))
            });
            if !already_allowed && !blocked {
                allow_list.push(Value::String(entry));
            }
        }
    }

    perms.insert("allow".to_string(), Value::Array(allow_list));
}

enum UserSettingsRoot {
    Empty,
    Loaded(serde_json::Map<String, Value>),
    UnsafeFailClosed,
}

enum UserPermissionsLoad {
    Empty,
    Loaded(serde_json::Map<String, Value>),
    UnsafeFailClosed,
}

fn extract_statusline_command(settings: &Value) -> Option<String> {
    let sl = settings.get("statusLine")?;
    if let Some(cmd) = sl.as_str() {
        let trimmed = cmd.trim();
        return (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    let obj = sl.as_object()?;
    let cmd = obj.get("command").and_then(Value::as_str)?.trim();
    (!cmd.is_empty()).then(|| cmd.to_string())
}

fn load_user_settings_root(user_settings_path: Option<&Path>) -> UserSettingsRoot {
    use std::io::Read;

    let Some(path) = user_settings_path else {
        return UserSettingsRoot::Empty;
    };

    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }

    let file = match open.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return UserSettingsRoot::Empty;
        }
        Err(_) => return UserSettingsRoot::UnsafeFailClosed,
    };

    let Ok(meta) = file.metadata() else {
        return UserSettingsRoot::UnsafeFailClosed;
    };
    if !meta.file_type().is_file() || meta.len() > MAX_USER_SETTINGS_BYTES {
        return UserSettingsRoot::UnsafeFailClosed;
    }

    let mut buf = Vec::new();
    if file
        .take(MAX_USER_SETTINGS_BYTES + 1)
        .read_to_end(&mut buf)
        .is_err()
        || (buf.len() as u64) > MAX_USER_SETTINGS_BYTES
    {
        return UserSettingsRoot::UnsafeFailClosed;
    }

    let Ok(Value::Object(root)) = serde_json::from_slice::<Value>(&buf) else {
        return UserSettingsRoot::UnsafeFailClosed;
    };
    UserSettingsRoot::Loaded(root)
}

fn permissions_shape_is_valid(perms: &serde_json::Map<String, Value>) -> bool {
    // Fail closed if `deny`, `ask`, or `allow` has an unrecognized non-array shape (or if `deny`
    // / `ask` contains non-string entries whose semantics we cannot safely evaluate).
    for key in ["deny", "ask"] {
        match perms.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::Array(arr)) if arr.iter().all(Value::is_string) => {}
            Some(_) => return false,
        }
    }
    match perms.get("allow") {
        None | Some(Value::Null) | Some(Value::Array(_)) => true,
        Some(_) => false,
    }
}

fn extract_user_permissions(root_load: UserSettingsRoot) -> UserPermissionsLoad {
    let root = match root_load {
        UserSettingsRoot::Empty => return UserPermissionsLoad::Empty,
        UserSettingsRoot::UnsafeFailClosed => return UserPermissionsLoad::UnsafeFailClosed,
        UserSettingsRoot::Loaded(root) => root,
    };

    let perms = match root.get("permissions") {
        None | Some(Value::Null) => return UserPermissionsLoad::Empty,
        Some(Value::Object(perms)) => perms.clone(),
        Some(_) => return UserPermissionsLoad::UnsafeFailClosed,
    };

    if !permissions_shape_is_valid(&perms) {
        return UserPermissionsLoad::UnsafeFailClosed;
    }

    UserPermissionsLoad::Loaded(perms)
}

fn operator_rule_targets_server_tool(rule: &str, server: &str) -> bool {
    let rule = rule.trim();
    if let Some(inner) = rule.strip_prefix("mcp(").and_then(|s| s.strip_suffix(')')) {
        let inner = inner.trim();
        return match inner.split_once('/') {
            Some((server_pat, _)) => glob_match(server_pat.trim(), server),
            None => glob_match(inner, server),
        };
    }
    false
}

/// Return `true` if an operator `deny` or `ask` permission rule covers `mcp(<server>/<tool>)`.
///
/// Handles exact matches as well as broad/glob rules (`*`, `mcp`, `mcp(*)`, `mcp(*/*)`,
/// `mcp(<server>)`, `mcp(<server>/*)`, `mcp(nexus-bridge-*/*)`, `mcp(*_nexus-bus/*)`,
/// `mcp(*/<tool>)`, and arbitrary `*`-globs).
fn operator_rule_blocks_mcp_tool(rule: &str, server: &str, tool: &str) -> bool {
    let rule = rule.trim();
    if rule.is_empty() {
        return false;
    }
    if matches!(rule, "*" | "mcp") {
        return true;
    }
    if let Some(inner) = rule.strip_prefix("mcp(").and_then(|s| s.strip_suffix(')')) {
        let inner = inner.trim();
        if inner.is_empty() {
            return false;
        }
        return match inner.split_once('/') {
            Some((server_pat, tool_pat)) => {
                glob_match(server_pat.trim(), server) && glob_match(tool_pat.trim(), tool)
            }
            None => glob_match(inner, server),
        };
    }
    if rule.contains('*') {
        let canonical = format!("mcp({server}/{tool})");
        return glob_match(rule, &canonical);
    }
    false
}

/// Linear-time glob matcher where `*` matches zero or more bytes.
fn glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Build the plugin `hooks.json` object following Antigravity's native hook schema under the
/// default [`PLUGIN_NAME`] key.
pub fn plugin_hooks_json(hook_script_path: &Path) -> Value {
    plugin_hooks_json_named(PLUGIN_NAME, hook_script_path)
}

/// Build the plugin `hooks.json` object following Antigravity's native hook schema under
/// `plugin_name`.
///
/// Flat events (`SessionStart`, `PreInvocation`, `PostInvocation`, `Stop`) take handler lists
/// directly; tool events (`PreToolUse`, `PostToolUse`) wrap handlers in a `{matcher, hooks}` group.
pub fn plugin_hooks_json_named(plugin_name: &str, hook_script_path: &Path) -> Value {
    let script = path_to_text(hook_script_path);
    let mut spec = serde_json::Map::new();
    for event in FLAT_HOOK_EVENTS {
        spec.insert(
            (*event).to_string(),
            json!([
                {
                    "type": "command",
                    "command": format!("{} {}", shell_quote(&script), event),
                }
            ]),
        );
    }
    for event in TOOL_HOOK_EVENTS {
        let mut hook_entry = serde_json::Map::new();
        hook_entry.insert("type".to_string(), Value::String("command".to_string()));
        hook_entry.insert(
            "command".to_string(),
            Value::String(format!("{} {}", shell_quote(&script), event)),
        );
        if *event == "PreToolUse" {
            // Long timeout so interactive human approvals in Lens are never killed by agy's 60s default.
            hook_entry.insert("timeout".to_string(), json!(3600));
        }
        spec.insert(
            (*event).to_string(),
            json!([
                {
                    "matcher": "*",
                    "hooks": [Value::Object(hook_entry)]
                }
            ]),
        );
    }
    json!({
        plugin_name: Value::Object(spec)
    })
}

/// Build the plugin `mcp_config.json` wiring `nexus-bus` for this runtime identity.
pub fn plugin_mcp_config(
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    env_passthrough: &[(String, String)],
) -> Value {
    let mut mcp_args = vec![
        "mcp".to_string(),
        "--as".to_string(),
        name.to_string(),
        "--project".to_string(),
        project.to_string(),
    ];
    if !client_key.is_empty() {
        mcp_args.push("--client-key".to_string());
        mcp_args.push(client_key.to_string());
    }
    if !agent.is_empty() {
        mcp_args.push("--agent".to_string());
        mcp_args.push(agent.to_string());
    }
    let mut server = serde_json::Map::new();
    server.insert("command".to_string(), Value::String(nexus_exe.to_string()));
    server.insert(
        "args".to_string(),
        Value::Array(mcp_args.into_iter().map(Value::String).collect()),
    );
    if !env_passthrough.is_empty() {
        let mut env_obj = serde_json::Map::new();
        for (k, v) in env_passthrough {
            env_obj.insert(k.clone(), Value::String(v.clone()));
        }
        server.insert("env".to_string(), Value::Object(env_obj));
    }
    json!({
        "mcpServers": {
            "nexus-bus": Value::Object(server)
        }
    })
}

/// Build the plugin `mcp_config.json` wiring strictly the single `"nexus-bus"` MCP Hub entry
/// via stdio `nexus mcp-proxy --url <hub_url>` (zero bearer tokens on disk or in `argv`).
///
/// Antigravity (`agy`) does not expand `${ENV_VAR}` placeholders in HTTP `mcp_config.json`
/// headers, so an HTTP entry with `"Authorization": "Bearer ${NEXUS_MCP_TOKEN}"` sends the
/// literal placeholder and fails with HTTP 401. Spawning `nexus mcp-proxy` reads
/// `NEXUS_MCP_TOKEN` from the inherited launch environment while keeping secrets off disk and
/// out of `argv`.
pub fn plugin_mcp_hub_config(nexus_exe: &str, hub: &nexus_common::McpHubLaunchConfig) -> Value {
    let command = if nexus_exe.trim().is_empty() {
        "nexus"
    } else {
        nexus_exe
    };
    json!({
        "mcpServers": {
            nexus_common::MCP_HUB_ENTRY_NAME: {
                "command": command,
                "args": ["mcp-proxy", "--url", hub.hub_url],
            }
        }
    })
}

const HOOK_COMPACT_PY: &str = r#"import hashlib, json, math, re, sys, time

WS_RE = re.compile(rb'[ \t\r\n]+')
SAFE_RE = re.compile(rb'[^"\\\x00-\x1f]+')
SKIP_RE = re.compile(rb'["\\\x00-\x1f]')
NUM_RE = re.compile(rb'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?')
HEX4_RE = re.compile(rb'^[0-9a-fA-F]{4}$')
NUM_CH = set(b'0123456789-+eE.')
ESC_MAP = {34: '"', 92: '\\', 47: '/', 98: '\b', 102: '\f', 110: '\n', 114: '\r', 116: '\t'}
WS_STR = '\t\n\x0b\x0c\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000'
CAP_BYTES = 16777216
CHUNK = 65536
MAX_LINE = 3800
MAX_TF = 16
CANON_MAP = {
    "conversation_id": "conversationId",
    "hook_event_name": "hookEventName",
    "model_name": "modelName",
    "termination_reason": "terminationReason",
    "transcript_path": "transcriptPath",
    "invocation_num": "invocationNum",
    "fully_idle": "fullyIdle",
    "step_idx": "stepIdx",
    "last_user_input": "lastUserInput",
}
STR_256 = ("hookEventName", "modelName", "terminationReason")
SCALAR_KEYS = ("invocationNum", "fullyIdle", "stepIdx")

class BadJson(Exception):
    pass

def _bad_const(_):
    raise BadJson()

def finite_ok(v):
    if isinstance(v, float):
        return math.isfinite(v)
    if isinstance(v, dict):
        return all(finite_ok(x) for x in v.values())
    if isinstance(v, list):
        return all(finite_ok(x) for x in v)
    return True

def holdback(b, end, eof):
    if eof or end == 0 or b[end - 1] < 0x80:
        return 0
    i = end - 1
    lim = max(0, end - 4)
    while i > lim and (b[i] & 0xC0) == 0x80:
        i -= 1
    lead = b[i]
    if lead < 0xC0:
        return 0
    exp = 2 if lead < 0xE0 else (3 if lead < 0xF0 else (4 if lead < 0xF8 else 0))
    have = end - i
    return have if exp and have < exp else 0

def bound_ascii_str(s, max_b):
    if len(json.dumps(s, ensure_ascii=True)) - 2 <= max_b:
        return s, False
    lo, hi = 0, len(s)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if len(json.dumps(s[:mid], ensure_ascii=True)) - 2 <= max_b:
            lo = mid
        else:
            hi = mid - 1
    return s[:lo], True

def shrink_non_empty_err(s, max_b):
    v, t = bound_ascii_str(s, max_b)
    if not v.strip(WS_STR):
        return "[truncated]", True
    return v, t

class TrimHasher:
    def __init__(self):
        self.h = hashlib.sha256()
        self.started = False
        self.nbytes = 0
        self.pend = []
        self.pend_len = 0

    def _add_pend(self, b):
        if not b:
            return
        if self.pend and self.pend[-1][0] == b:
            self.pend[-1] = (b, self.pend[-1][1] + 1)
        elif len(b) > 1 and b == b[:1] * len(b):
            ch = b[:1]
            if self.pend and self.pend[-1][0] == ch:
                self.pend[-1] = (ch, self.pend[-1][1] + len(b))
            else:
                self.pend.append((ch, len(b)))
        else:
            self.pend.append((b, 1))
        self.pend_len += len(b)

    def _flush_pend(self):
        for seg, cnt in self.pend:
            if cnt == 1:
                self.h.update(seg)
            else:
                step = max(1, 65536 // len(seg))
                unit = seg * min(cnt, step)
                rem = cnt
                while rem >= step:
                    self.h.update(unit)
                    rem -= step
                if rem:
                    self.h.update(seg * rem)
        self.nbytes += self.pend_len
        self.pend.clear()
        self.pend_len = 0

    def feed(self, txt):
        if not txt:
            return
        if not self.started:
            txt = txt.lstrip(WS_STR)
            if not txt:
                return
            self.started = True
        core = txt.rstrip(WS_STR)
        if core:
            if self.pend:
                self._flush_pend()
            cb = core.encode('utf-8')
            self.h.update(cb)
            self.nbytes += len(cb)
            tail = txt[len(core):]
            if tail:
                self._add_pend(tail.encode('utf-8'))
        else:
            self._add_pend(txt.encode('utf-8'))

    def finish(self):
        return self.h.hexdigest(), self.nbytes

class Stream:
    def __init__(self, f):
        self.f = f
        self.buf = b''
        self.pos = 0
        self.eof = False
        self.cap = None
        self.cap_lim = 0
        self.cap_over = False

    def fill(self, need=1):
        while len(self.buf) - self.pos < need and not self.eof:
            if self.pos:
                self.buf = self.buf[self.pos:]
                self.pos = 0
            d = self.f.read(CHUNK)
            if not d:
                self.eof = True
            else:
                self.buf += d

    def adv(self, n):
        if self.cap is not None and not self.cap_over:
            if len(self.cap) + n > self.cap_lim:
                self.cap_over = True
            else:
                self.cap.extend(self.buf[self.pos:self.pos + n])
        self.pos += n

    def peek_ws(self):
        while True:
            if self.pos >= len(self.buf):
                self.fill(1)
                if self.pos >= len(self.buf):
                    return None
            m = WS_RE.match(self.buf, self.pos)
            if m:
                self.adv(m.end() - self.pos)
                continue
            return self.buf[self.pos]

    def expect(self, lit):
        n = len(lit)
        self.fill(n)
        if self.buf[self.pos:self.pos + n] != lit:
            raise BadJson()
        self.adv(n)

    def _decode_esc(self, strict_surr):
        self.fill(12)
        if self.pos + 2 > len(self.buf):
            raise BadJson()
        nx = self.buf[self.pos + 1]
        if nx in ESC_MAP:
            self.adv(2)
            return ESC_MAP[nx]
        if nx == 117:
            if self.pos + 6 > len(self.buf):
                raise BadJson()
            h1 = self.buf[self.pos + 2:self.pos + 6]
            if not HEX4_RE.match(h1):
                raise BadJson()
            cp = int(h1, 16)
            if 0xD800 <= cp <= 0xDBFF and self.pos + 12 <= len(self.buf) and self.buf[self.pos + 6:self.pos + 8] == b'\\u':
                h2 = self.buf[self.pos + 8:self.pos + 12]
                if not HEX4_RE.match(h2):
                    raise BadJson()
                cp2 = int(h2, 16)
                if 0xDC00 <= cp2 <= 0xDFFF:
                    self.adv(12)
                    return chr(0x10000 + ((cp - 0xD800) << 10) + (cp2 - 0xDC00))
            if strict_surr and 0xD800 <= cp <= 0xDFFF:
                raise BadJson()
            self.adv(6)
            return chr(cp)
        raise BadJson()

    def read_str(self, max_chars=None, hasher=None, non_ws=None):
        self.fill(1)
        if self.pos >= len(self.buf) or self.buf[self.pos] != 34:
            raise BadJson()
        self.adv(1)
        parts = [] if max_chars is not None else None
        nchars = 0
        trunc = False
        need_txt = hasher is not None or non_ws is not None
        while True:
            if self.pos >= len(self.buf):
                self.fill(1)
                if self.pos >= len(self.buf):
                    raise BadJson()
            if parts is not None and nchars < max_chars:
                m = SAFE_RE.match(self.buf, self.pos)
                if m:
                    end = m.end()
                    hb = holdback(self.buf, end, self.eof) if end == len(self.buf) else 0
                    if end - hb == self.pos:
                        prev = len(self.buf) - self.pos
                        self.fill(4)
                        if len(self.buf) - self.pos > prev:
                            continue
                        hb = 0
                    seg = self.buf[self.pos:end - hb]
                    try:
                        txt = seg.decode('utf-8')
                    except UnicodeDecodeError:
                        raise BadJson()
                    self.adv(len(seg))
                    if hasher is not None:
                        hasher.feed(txt)
                    if non_ws is not None and not non_ws[0] and txt.strip(WS_STR):
                        non_ws[0] = True
                    rem = max_chars - nchars
                    if len(txt) <= rem:
                        parts.append(txt)
                        nchars += len(txt)
                    else:
                        parts.append(txt[:rem])
                        nchars = max_chars
                        trunc = True
                    continue
                b = self.buf[self.pos]
                if b == 34:
                    self.adv(1)
                    return ''.join(parts), trunc
                if b < 0x20:
                    raise BadJson()
                if b == 92:
                    ch = self._decode_esc(hasher is not None)
                    if hasher is not None:
                        hasher.feed(ch)
                    if non_ws is not None and not non_ws[0] and ch not in WS_STR:
                        non_ws[0] = True
                    parts.append(ch)
                    nchars += 1
                    continue
                raise BadJson()
            else:
                m = SKIP_RE.search(self.buf, self.pos)
                end = m.start() if m else len(self.buf)
                if end > self.pos:
                    if parts is not None:
                        trunc = True
                    hb = holdback(self.buf, end, self.eof) if (not m and end == len(self.buf)) else 0
                    if end - hb == self.pos:
                        prev = len(self.buf) - self.pos
                        self.fill(4)
                        if len(self.buf) - self.pos > prev:
                            continue
                        hb = 0
                    seg = self.buf[self.pos:end - hb]
                    try:
                        txt = seg.decode('utf-8')
                    except UnicodeDecodeError:
                        raise BadJson()
                    self.adv(len(seg))
                    if hasher is not None:
                        hasher.feed(txt)
                    if non_ws is not None and not non_ws[0] and txt.strip(WS_STR):
                        non_ws[0] = True
                    continue
                if not m:
                    self.fill(1)
                    if self.pos >= len(self.buf):
                        raise BadJson()
                    continue
                b = self.buf[self.pos]
                if b == 34:
                    self.adv(1)
                    return (''.join(parts), trunc) if parts is not None else (None, False)
                if b < 0x20:
                    raise BadJson()
                if b == 92:
                    if parts is not None:
                        trunc = True
                    if need_txt:
                        ch = self._decode_esc(hasher is not None)
                        if hasher is not None:
                            hasher.feed(ch)
                        if non_ws is not None and not non_ws[0] and ch not in WS_STR:
                            non_ws[0] = True
                    else:
                        self.fill(6)
                        if self.pos + 2 > len(self.buf):
                            raise BadJson()
                        nx = self.buf[self.pos + 1]
                        if nx in ESC_MAP:
                            self.adv(2)
                        elif nx == 117:
                            if self.pos + 6 > len(self.buf):
                                raise BadJson()
                            if not HEX4_RE.match(self.buf[self.pos + 2:self.pos + 6]):
                                raise BadJson()
                            self.adv(6)
                        else:
                            raise BadJson()
                    continue
                raise BadJson()

    def skip_num(self):
        raw = bytearray()
        while True:
            if self.pos >= len(self.buf):
                self.fill(1)
                if self.pos >= len(self.buf):
                    break
            b = self.buf[self.pos]
            if b in NUM_CH:
                if len(raw) < 1024:
                    raw.append(b)
                self.adv(1)
            else:
                break
        if not raw or (len(raw) < 1024 and not NUM_RE.fullmatch(bytes(raw))):
            raise BadJson()

    def skip_value(self):
        stk = []
        while True:
            b = self.peek_ws()
            if b is None:
                raise BadJson()
            if b == 123:
                self.adv(1)
                b = self.peek_ws()
                if b == 125:
                    self.adv(1)
                else:
                    if len(stk) > 512 or b != 34:
                        raise BadJson()
                    stk.append(125)
                    self.read_str(None)
                    if self.peek_ws() != 58:
                        raise BadJson()
                    self.adv(1)
                    continue
            elif b == 91:
                self.adv(1)
                b = self.peek_ws()
                if b == 93:
                    self.adv(1)
                else:
                    if len(stk) > 512:
                        raise BadJson()
                    stk.append(93)
                    continue
            elif b == 34:
                self.read_str(None)
            elif b == 116:
                self.expect(b'true')
            elif b == 102:
                self.expect(b'false')
            elif b == 110:
                self.expect(b'null')
            elif b == 45 or (48 <= b <= 57):
                self.skip_num()
            else:
                raise BadJson()
            while stk:
                b = self.peek_ws()
                if b is None:
                    raise BadJson()
                if b == stk[-1]:
                    self.adv(1)
                    stk.pop()
                elif b == 44:
                    self.adv(1)
                    if stk[-1] == 125:
                        if self.peek_ws() != 34:
                            raise BadJson()
                        self.read_str(None)
                        if self.peek_ws() != 58:
                            raise BadJson()
                        self.adv(1)
                    break
                else:
                    raise BadJson()
            else:
                return

    def capture_value(self, lim):
        self.peek_ws()
        self.cap = bytearray()
        self.cap_lim = lim
        self.cap_over = False
        try:
            self.skip_value()
            raw = bytes(self.cap)
            over = self.cap_over
        finally:
            self.cap = None
        if over:
            return None, True
        try:
            val = json.loads(raw.decode('utf-8'), parse_constant=_bad_const)
        except Exception:
            raise BadJson()
        if not finite_ok(val):
            raise BadJson()
        return val, False

def main():
    event, _ = bound_ascii_str(sys.argv[1], 128)
    path = sys.argv[2]
    total_bytes = int(sys.argv[3])
    out = {}
    tfields = []
    seen_tf = set()
    exact_keys = set()
    malformed = False
    has_top_err = False
    has_tc_err = False

    def mark(name):
        short = name[:64]
        if short not in seen_tf and len(tfields) < MAX_TF:
            seen_tf.add(short)
            tfields.append(short)

    def unmark(name):
        short = name[:64]
        if short in seen_tf:
            seen_tf.remove(short)
            if short in tfields:
                tfields.remove(short)

    def read_tc(st):
        nonlocal has_tc_err
        st.adv(1)
        tc = {}
        exact_args = False
        b = st.peek_ws()
        if b == 125:
            st.adv(1)
            return tc
        while True:
            if b != 34:
                raise BadJson()
            sk, sk_trunc = st.read_str(256)
            if st.peek_ws() != 58:
                raise BadJson()
            st.adv(1)
            vb = st.peek_ws()
            if sk_trunc:
                st.skip_value()
                mark("toolCall." + sk)
            elif sk in ("id", "name"):
                if vb == 34:
                    v, t = st.read_str(256)
                    v, t2 = bound_ascii_str(v, 256)
                    tc[sk] = v
                    if t or t2:
                        mark("toolCall." + sk)
                else:
                    v, over = st.capture_value(128)
                    if not over and (v is None or isinstance(v, (bool, int, float))):
                        tc[sk] = v
                    else:
                        tc.pop(sk, None)
                        mark("toolCall." + sk)
            elif sk == "status":
                if vb == 34:
                    v, t = st.read_str(128)
                    v, t2 = bound_ascii_str(v, 128)
                    tc[sk] = v
                    if t or t2:
                        mark("toolCall.status")
                else:
                    v, over = st.capture_value(128)
                    if not over and (v is None or isinstance(v, (bool, int, float))):
                        tc[sk] = v
                    else:
                        tc.pop(sk, None)
                        mark("toolCall.status")
            elif sk == "error":
                has_tc_err = False
                if vb == 34:
                    nws = [False]
                    v, t = st.read_str(512, non_ws=nws)
                    v, t2 = bound_ascii_str(v, 768)
                    if nws[0]:
                        has_tc_err = True
                        if not v.strip(WS_STR):
                            v = "[truncated]"
                            t2 = True
                    tc[sk] = v
                    if t or t2:
                        mark("toolCall.error")
                else:
                    v, over = st.capture_value(256)
                    if not over and (v is None or isinstance(v, (bool, int, float))):
                        tc[sk] = v
                    else:
                        tc[sk] = "[truncated]"
                        has_tc_err = True
                        mark("toolCall.error")
            elif sk in ("args", "arguments"):
                if sk == "arguments" and exact_args:
                    st.skip_value()
                else:
                    if sk == "args":
                        exact_args = True
                        unmark("toolCall.args")
                        tc.pop("args", None)
                    v, over = st.capture_value(8192)
                    if not over and len(json.dumps(v, separators=(",", ":"), ensure_ascii=True)) <= 512:
                        tc["args"] = v
                    else:
                        tc["args"] = {"_truncated": True}
                        mark("toolCall.args")
            else:
                st.skip_value()
                mark("toolCall." + sk)
            sep = st.peek_ws()
            if sep == 125:
                st.adv(1)
                return tc
            if sep == 44:
                st.adv(1)
                b = st.peek_ws()
                continue
            raise BadJson()

    try:
        with open(path, 'rb') as f:
            st = Stream(f)
            if st.peek_ws() != 123:
                raise BadJson()
            st.adv(1)
            b = st.peek_ws()
            if b == 125:
                st.adv(1)
            else:
                while True:
                    if b != 34:
                        raise BadJson()
                    k, k_trunc = st.read_str(256)
                    if st.peek_ws() != 58:
                        raise BadJson()
                    st.adv(1)
                    vb = st.peek_ws()
                    ck = CANON_MAP.get(k, k)
                    is_alias = k in CANON_MAP
                    if k_trunc:
                        st.skip_value()
                        mark(k)
                    elif is_alias and ck in exact_keys:
                        st.skip_value()
                    elif ck == "conversationId":
                        if not is_alias:
                            exact_keys.add(ck)
                            unmark(ck)
                            out.pop(ck, None)
                        if vb == 34:
                            v, t = st.read_str(256)
                            if t or len(v) > 128 or len(json.dumps(v, ensure_ascii=True)) - 2 > 128:
                                out[ck] = {"_truncated": True}
                                mark(ck)
                            else:
                                out[ck] = v
                        else:
                            v, over = st.capture_value(128)
                            if not over and (v is None or isinstance(v, (bool, int, float))):
                                out[ck] = v
                            else:
                                out[ck] = {"_truncated": True}
                                mark(ck)
                    elif ck in STR_256:
                        if not is_alias:
                            exact_keys.add(ck)
                            unmark(ck)
                            out[ck] = None
                        if vb == 34:
                            v, t = st.read_str(256)
                            v, t2 = bound_ascii_str(v, 256)
                            out[ck] = v
                            if t or t2:
                                mark(ck)
                        else:
                            v, over = st.capture_value(128)
                            if not over and (v is None or isinstance(v, (bool, int, float))):
                                out[ck] = v
                            else:
                                out[ck] = None
                                mark(ck)
                    elif ck == "transcriptPath":
                        if not is_alias:
                            exact_keys.add(ck)
                            unmark(ck)
                            out.pop(ck, None)
                        if vb == 34:
                            v, t = st.read_str(1024)
                            v, t2 = bound_ascii_str(v, 1024)
                            out[ck] = v
                            if t or t2:
                                mark(ck)
                        else:
                            out.pop(ck, None)
                            st.skip_value()
                            mark(ck)
                    elif ck in SCALAR_KEYS:
                        if not is_alias:
                            exact_keys.add(ck)
                            unmark(ck)
                            out.pop(ck, None)
                        v, over = st.capture_value(256)
                        if not over and (v is None or isinstance(v, (bool, int, float, str))):
                            if isinstance(v, str):
                                v, t = bound_ascii_str(v, 128)
                                if t:
                                    mark(ck)
                            out[ck] = v
                        else:
                            out[ck] = {"_truncated": True}
                            mark(ck)
                    elif ck == "lastUserInput":
                        if not is_alias:
                            exact_keys.add(ck)
                            unmark(ck)
                            out.pop("lastUserInput", None)
                            out.pop("lastUserInputSha256", None)
                            out.pop("lastUserInputLen", None)
                        if vb == 34:
                            th = TrimHasher()
                            v, t = st.read_str(512, hasher=th)
                            v, t2 = bound_ascii_str(v, 768)
                            digest, tlen = th.finish()
                            out[ck] = v
                            out["lastUserInputSha256"] = digest
                            out["lastUserInputLen"] = tlen
                            if t or t2:
                                mark("lastUserInput")
                        else:
                            out.pop("lastUserInput", None)
                            out.pop("lastUserInputSha256", None)
                            out.pop("lastUserInputLen", None)
                            st.skip_value()
                            mark("lastUserInput")
                    elif k == "error":
                        has_top_err = False
                        if vb == 34:
                            nws = [False]
                            v, t = st.read_str(512, non_ws=nws)
                            v, t2 = bound_ascii_str(v, 768)
                            if nws[0]:
                                has_top_err = True
                                if not v.strip(WS_STR):
                                    v = "[truncated]"
                                    t2 = True
                            out[k] = v
                            if t or t2:
                                mark("error")
                        else:
                            v, over = st.capture_value(256)
                            if not over and (v is None or isinstance(v, (bool, int, float))):
                                out[k] = v
                            else:
                                out[k] = "[truncated]"
                                has_top_err = True
                                mark("error")
                    elif k == "toolCall":
                        has_tc_err = False
                        if vb == 123:
                            out["toolCall"] = read_tc(st)
                        else:
                            out.pop("toolCall", None)
                            st.skip_value()
                            mark("toolCall")
                    else:
                        st.skip_value()
                        mark(k)
                    sep = st.peek_ws()
                    if sep == 125:
                        st.adv(1)
                        break
                    if sep == 44:
                        st.adv(1)
                        b = st.peek_ws()
                        continue
                    raise BadJson()
            if st.peek_ws() is not None:
                malformed = True
    except BadJson:
        malformed = True
    except Exception:
        malformed = True

    out["truncated"] = True
    out["bytes"] = total_bytes
    out["truncatedFields"] = tfields
    if total_bytes > CAP_BYTES:
        out["inputCapped"] = True
        out["degraded"] = True
        out["degradedReason"] = "capture_ceiling_exceeded"
    if malformed:
        out["malformed"] = True

    def enc():
        return json.dumps({"event": event, "at": int(time.time() * 1000), "payload": out}, separators=(",", ":"), ensure_ascii=True)

    line = enc()
    if len(line) >= MAX_LINE:
        if "lastUserInput" in out and len(line) >= MAX_LINE:
            if isinstance(out["lastUserInput"], str):
                v, t = bound_ascii_str(out["lastUserInput"], 128)
                if t:
                    out["lastUserInput"] = v
                    mark("lastUserInput")
                    line = enc()
            if len(line) >= MAX_LINE:
                del out["lastUserInput"]
                mark("lastUserInput")
                line = enc()
        tc = out.get("toolCall")
        if isinstance(tc, dict) and len(line) >= MAX_LINE:
            if "args" in tc and tc["args"] is not None and tc["args"] != {"_truncated": True}:
                tc["args"] = {"_truncated": True}
                mark("toolCall.args")
                line = enc()
            if "status" in tc and len(line) >= MAX_LINE:
                del tc["status"]
                mark("toolCall.status")
                line = enc()
            if "error" in tc and isinstance(tc["error"], str) and len(line) >= MAX_LINE:
                if has_tc_err:
                    for lim in (128, 48):
                        if len(line) >= MAX_LINE:
                            v, t = shrink_non_empty_err(tc["error"], lim)
                            if t:
                                tc["error"] = v
                                mark("toolCall.error")
                                line = enc()
                else:
                    del tc["error"]
                    line = enc()
        if "error" in out and isinstance(out["error"], str) and len(line) >= MAX_LINE:
            if has_top_err:
                for lim in (128, 48):
                    if len(line) >= MAX_LINE:
                        v, t = shrink_non_empty_err(out["error"], lim)
                        if t:
                            out["error"] = v
                            mark("error")
                            line = enc()
            else:
                del out["error"]
                line = enc()
        while out.get("truncatedFields") and len(line) >= MAX_LINE:
            out["truncatedFields"].pop()
            line = enc()
        if len(line) >= MAX_LINE:
            for sk in SCALAR_KEYS:
                if sk in out and isinstance(out[sk], str) and len(line) >= MAX_LINE:
                    v, t = bound_ascii_str(out[sk], 32)
                    if t:
                        out[sk] = v
                        line = enc()
            for fk in STR_256:
                if fk in out and isinstance(out[fk], str) and len(line) >= MAX_LINE:
                    v, t = bound_ascii_str(out[fk], 64)
                    if t:
                        out[fk] = v
                        line = enc()
            if isinstance(tc, dict):
                for tk in ("id", "name"):
                    if tk in tc and isinstance(tc[tk], str) and len(line) >= MAX_LINE:
                        v, t = bound_ascii_str(tc[tk], 64)
                        if t:
                            tc[tk] = v
                            line = enc()
                if has_tc_err and isinstance(tc.get("error"), str) and len(line) >= MAX_LINE:
                    tc["error"] = "[truncated]"
                    line = enc()
            if has_top_err and isinstance(out.get("error"), str) and len(line) >= MAX_LINE:
                out["error"] = "[truncated]"
                line = enc()
            if "transcriptPath" in out and isinstance(out["transcriptPath"], str) and len(line) >= MAX_LINE:
                for lim in (512, 256, 128):
                    if len(line) >= MAX_LINE:
                        v, t = bound_ascii_str(out["transcriptPath"], lim)
                        if t:
                            out["transcriptPath"] = v
                            line = enc()
    sys.stdout.write(line)

if __name__ == "__main__":
    main()
"#;

const HOOK_COMPACT_JS: &str = r#"const fs = require('fs');
const crypto = require('crypto');
const CAP = 16777216;
const MAX_LINE = 3800;
const MAX_TF = 16;
const WS_TRIM = /^[\t\n\x0b\x0c\r \x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+|[\t\n\x0b\x0c\r \x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+$/g;
const CANON = {
  conversation_id: 'conversationId',
  hook_event_name: 'hookEventName',
  model_name: 'modelName',
  termination_reason: 'terminationReason',
  transcript_path: 'transcriptPath',
  invocation_num: 'invocationNum',
  fully_idle: 'fullyIdle',
  step_idx: 'stepIdx',
  last_user_input: 'lastUserInput',
};
const STR_256 = new Set(['hookEventName', 'modelName', 'terminationReason']);
const SCALAR_KEYS = new Set(['invocationNum', 'fullyIdle', 'stepIdx']);

function toAscii(v) {
  return JSON.stringify(v).replace(/[^\x20-\x7e]/g, (c) => '\\u' + c.charCodeAt(0).toString(16).padStart(4, '0'));
}

function takeChars(str, maxC) {
  if (str.length <= maxC) return [str, false];
  let outS = '';
  let n = 0;
  for (const ch of str) {
    if (n >= maxC) return [outS, true];
    outS += ch;
    n += 1;
  }
  return [outS, false];
}

function boundAscii(str, maxB) {
  if (toAscii(str).length - 2 <= maxB) return [str, false];
  const arr = Array.from(str);
  let lo = 0, hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (toAscii(arr.slice(0, mid).join('')).length - 2 <= maxB) lo = mid;
    else hi = mid - 1;
  }
  return [arr.slice(0, lo).join(''), true];
}

function shrinkNonEmptyErr(str, maxB) {
  const [v, t] = boundAscii(str, maxB);
  if (v.replace(WS_TRIM, '').length === 0) return ['[truncated]', true];
  return [v, t];
}

function isScalar(v) {
  return v === null || typeof v === 'boolean' || (typeof v === 'number' && Number.isFinite(v));
}

const ev = boundAscii(String(process.argv[1] || 'Unknown'), 128)[0];
const path = process.argv[2];
const total = Number(process.argv[3]) || 0;
const out = {};
const tfields = [];
const seen = new Set();
const exactKeys = new Set();
let malformed = false;
let hasTopErr = false;
let hasTcErr = false;

function mark(k) {
  const s = String(k).slice(0, 64);
  if (!seen.has(s) && tfields.length < MAX_TF) {
    seen.add(s);
    tfields.push(s);
  }
}

function unmark(k) {
  const s = String(k).slice(0, 64);
  if (seen.has(s)) {
    seen.delete(s);
    const idx = tfields.indexOf(s);
    if (idx !== -1) tfields.splice(idx, 1);
  }
}

try {
  const raw = fs.readFileSync(path);
  const txt = new TextDecoder('utf-8', { fatal: true }).decode(raw);
  const obj = JSON.parse(txt);
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) {
    malformed = true;
  } else {
    for (const [k, v] of Object.entries(obj)) {
      const isAlias = Object.prototype.hasOwnProperty.call(CANON, k);
      const ck = isAlias ? CANON[k] : k;
      if (isAlias && (exactKeys.has(ck) || Object.prototype.hasOwnProperty.call(obj, ck))) continue;
      if (ck === 'conversationId') {
        if (!isAlias) {
          exactKeys.add(ck);
          unmark(ck);
          delete out[ck];
        }
        if (typeof v === 'string') {
          if (v.length > 128 || toAscii(v).length - 2 > 128) {
            out[ck] = { _truncated: true };
            mark(ck);
          } else {
            out[ck] = v;
          }
        } else if (isScalar(v)) {
          out[ck] = v;
        } else {
          out[ck] = { _truncated: true };
          mark(ck);
        }
      } else if (STR_256.has(ck)) {
        if (!isAlias) {
          exactKeys.add(ck);
          unmark(ck);
          out[ck] = null;
        }
        if (typeof v === 'string') {
          const [s, t1] = takeChars(v, 256);
          const [s2, t2] = boundAscii(s, 256);
          out[ck] = s2;
          if (t1 || t2) mark(ck);
        } else if (isScalar(v)) {
          out[ck] = v;
        } else {
          out[ck] = null;
          mark(ck);
        }
      } else if (ck === 'transcriptPath') {
        if (!isAlias) {
          exactKeys.add(ck);
          unmark(ck);
          delete out[ck];
        }
        if (typeof v === 'string') {
          const [s, t1] = takeChars(v, 1024);
          const [s2, t2] = boundAscii(s, 1024);
          out[ck] = s2;
          if (t1 || t2) mark(ck);
        } else {
          delete out[ck];
          mark(ck);
        }
      } else if (SCALAR_KEYS.has(ck)) {
        if (!isAlias) {
          exactKeys.add(ck);
          unmark(ck);
          delete out[ck];
        }
        if (isScalar(v)) {
          out[ck] = v;
        } else if (typeof v === 'string') {
          const [s, t] = boundAscii(v, 128);
          out[ck] = s;
          if (t) mark(ck);
        } else {
          out[ck] = { _truncated: true };
          mark(ck);
        }
      } else if (ck === 'lastUserInput') {
        if (!isAlias) {
          exactKeys.add(ck);
          unmark(ck);
          delete out.lastUserInput;
          delete out.lastUserInputSha256;
          delete out.lastUserInputLen;
        }
        if (typeof v === 'string') {
          const [s, t1] = takeChars(v, 512);
          const [s2, t2] = boundAscii(s, 768);
          const trimmed = v.replace(WS_TRIM, '');
          const buf = Buffer.from(trimmed, 'utf8');
          out[ck] = s2;
          out.lastUserInputSha256 = crypto.createHash('sha256').update(buf).digest('hex');
          out.lastUserInputLen = buf.length;
          if (t1 || t2) mark('lastUserInput');
        } else {
          delete out.lastUserInput;
          delete out.lastUserInputSha256;
          delete out.lastUserInputLen;
          mark('lastUserInput');
        }
      } else if (k === 'error') {
        hasTopErr = false;
        if (typeof v === 'string') {
          const nonWs = v.replace(WS_TRIM, '').length > 0;
          const [s, t1] = takeChars(v, 512);
          let [s2, t2] = boundAscii(s, 768);
          if (nonWs) {
            hasTopErr = true;
            if (s2.replace(WS_TRIM, '').length === 0) {
              s2 = '[truncated]';
              t2 = true;
            }
          }
          out[k] = s2;
          if (t1 || t2) mark('error');
        } else if (isScalar(v)) {
          out[k] = v;
        } else {
          out[k] = '[truncated]';
          hasTopErr = true;
          mark('error');
        }
      } else if (k === 'toolCall') {
        hasTcErr = false;
        if (v && typeof v === 'object' && !Array.isArray(v)) {
          const tc = {};
          let exactArgs = false;
          for (const [sk, sv] of Object.entries(v)) {
            if (sk === 'id' || sk === 'name') {
              if (typeof sv === 'string') {
                const [s, t1] = takeChars(sv, 256);
                const [s2, t2] = boundAscii(s, 256);
                tc[sk] = s2;
                if (t1 || t2) mark('toolCall.' + sk);
              } else if (isScalar(sv)) {
                tc[sk] = sv;
              } else {
                delete tc[sk];
                mark('toolCall.' + sk);
              }
            } else if (sk === 'status') {
              if (typeof sv === 'string') {
                const [s, t1] = takeChars(sv, 128);
                const [s2, t2] = boundAscii(s, 128);
                tc[sk] = s2;
                if (t1 || t2) mark('toolCall.status');
              } else if (isScalar(sv)) {
                tc[sk] = sv;
              } else {
                delete tc[sk];
                mark('toolCall.status');
              }
            } else if (sk === 'error') {
              hasTcErr = false;
              if (typeof sv === 'string') {
                const nonWs = sv.replace(WS_TRIM, '').length > 0;
                const [s, t1] = takeChars(sv, 512);
                let [s2, t2] = boundAscii(s, 768);
                if (nonWs) {
                  hasTcErr = true;
                  if (s2.replace(WS_TRIM, '').length === 0) {
                    s2 = '[truncated]';
                    t2 = true;
                  }
                }
                tc[sk] = s2;
                if (t1 || t2) mark('toolCall.error');
              } else if (isScalar(sv)) {
                tc[sk] = sv;
              } else {
                tc[sk] = '[truncated]';
                hasTcErr = true;
                mark('toolCall.error');
              }
            } else if (sk === 'args' || sk === 'arguments') {
              if (sk === 'arguments' && (exactArgs || Object.prototype.hasOwnProperty.call(v, 'args'))) continue;
              if (sk === 'args') {
                exactArgs = true;
                unmark('toolCall.args');
                delete tc.args;
              }
              const rawSer = JSON.stringify(sv);
              const ser = rawSer !== undefined && rawSer.length <= 512 ? toAscii(sv) : undefined;
              if (ser !== undefined && ser.length <= 512) {
                tc.args = sv;
              } else {
                tc.args = { _truncated: true };
                mark('toolCall.args');
              }
            } else {
              mark('toolCall.' + sk);
            }
          }
          out.toolCall = tc;
        } else {
          delete out.toolCall;
          mark('toolCall');
        }
      } else {
        mark(k);
      }
    }
  }
} catch (_) {
  malformed = true;
}

out.truncated = true;
out.bytes = total;
out.truncatedFields = tfields;
if (total > CAP) {
  out.inputCapped = true;
  out.degraded = true;
  out.degradedReason = 'capture_ceiling_exceeded';
}
if (malformed) out.malformed = true;

function enc() {
  return toAscii({ event: ev, at: Date.now(), payload: out });
}

let line = enc();
if (line.length >= MAX_LINE) {
  if ('lastUserInput' in out && line.length >= MAX_LINE) {
    if (typeof out.lastUserInput === 'string') {
      const [s, t] = boundAscii(out.lastUserInput, 128);
      if (t) {
        out.lastUserInput = s;
        mark('lastUserInput');
        line = enc();
      }
    }
    if (line.length >= MAX_LINE) {
      delete out.lastUserInput;
      mark('lastUserInput');
      line = enc();
    }
  }
  const tc = out.toolCall;
  if (tc && typeof tc === 'object' && line.length >= MAX_LINE) {
    if ('args' in tc && tc.args !== null && line.length >= MAX_LINE) {
      tc.args = { _truncated: true };
      mark('toolCall.args');
      line = enc();
    }
    if ('status' in tc && line.length >= MAX_LINE) {
      delete tc.status;
      mark('toolCall.status');
      line = enc();
    }
    if ('error' in tc && typeof tc.error === 'string' && line.length >= MAX_LINE) {
      if (hasTcErr) {
        for (const lim of [128, 48]) {
          if (line.length >= MAX_LINE) {
            const [s, t] = shrinkNonEmptyErr(tc.error, lim);
            if (t) {
              tc.error = s;
              mark('toolCall.error');
              line = enc();
            }
          }
        }
      } else {
        delete tc.error;
        line = enc();
      }
    }
  }
  if ('error' in out && typeof out.error === 'string' && line.length >= MAX_LINE) {
    if (hasTopErr) {
      for (const lim of [128, 48]) {
        if (line.length >= MAX_LINE) {
          const [s, t] = shrinkNonEmptyErr(out.error, lim);
          if (t) {
            out.error = s;
            mark('error');
            line = enc();
          }
        }
      }
    } else {
      delete out.error;
      line = enc();
    }
  }
  while (out.truncatedFields.length > 0 && line.length >= MAX_LINE) {
    out.truncatedFields.pop();
    line = enc();
  }
  if (line.length >= MAX_LINE) {
    for (const sk of SCALAR_KEYS) {
      if (sk in out && typeof out[sk] === 'string' && line.length >= MAX_LINE) {
        const [s, t] = boundAscii(out[sk], 32);
        if (t) {
          out[sk] = s;
          line = enc();
        }
      }
    }
    for (const fk of STR_256) {
      if (fk in out && typeof out[fk] === 'string' && line.length >= MAX_LINE) {
        const [s, t] = boundAscii(out[fk], 64);
        if (t) {
          out[fk] = s;
          line = enc();
        }
      }
    }
    if (tc && typeof tc === 'object') {
      for (const tk of ['id', 'name']) {
        if (tk in tc && typeof tc[tk] === 'string' && line.length >= MAX_LINE) {
          const [s, t] = boundAscii(tc[tk], 64);
          if (t) {
            tc[tk] = s;
            line = enc();
          }
        }
      }
      if (hasTcErr && typeof tc.error === 'string' && line.length >= MAX_LINE) {
        tc.error = '[truncated]';
        line = enc();
      }
    }
    if (hasTopErr && typeof out.error === 'string' && line.length >= MAX_LINE) {
      out.error = '[truncated]';
      line = enc();
    }
    if ('transcriptPath' in out && typeof out.transcriptPath === 'string' && line.length >= MAX_LINE) {
      for (const lim of [512, 256, 128]) {
        if (line.length >= MAX_LINE) {
          const [s, t] = boundAscii(out.transcriptPath, lim);
          if (t) {
            out.transcriptPath = s;
            line = enc();
          }
        }
      }
    }
  }
}
process.stdout.write(line);
"#;

const AGY_PRETOOL_DECISION_PY: &str = r#"import json, os, select, signal, socket, sys, time

MAX_FRAME_BYTES = 48 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
MAX_ARG_STR_CHARS = 4096
MAX_ERROR_LOG_BYTES = 64 * 1024
ERROR_LOG_NAME = "pretool_hook_errors.log"

def _parse_optional_ms(name):
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        v = int(raw)
        return max(100, min(3_600_000, v)) if v > 0 else None
    except ValueError:
        return None

def _parse_setup_ms():
    raw = os.environ.get("NEXUS_HOOK_SETUP_TIMEOUT_MS", "").strip()
    if raw:
        try:
            v = int(raw)
            if v > 0:
                return max(100, min(30_000, v))
        except ValueError:
            pass
    return 5000

setup_timeout_ms = _parse_setup_ms()
decision_timeout_ms = _parse_optional_ms("NEXUS_HOOK_DECISION_TIMEOUT_MS")
start_mono = time.monotonic()
setup_deadline_mono = start_mono + (setup_timeout_ms / 1000.0)
decision_deadline_mono = (
    None if decision_timeout_ms is None else start_mono + (decision_timeout_ms / 1000.0)
)
_stage = ["init"]
_bridge_dir = [sys.argv[1] if len(sys.argv) > 1 else ""]

def _sanitize_code(val, limit=128):
    if not isinstance(val, str):
        return ""
    cleaned = "".join(ch if 32 <= ord(ch) < 127 else " " for ch in val).strip()
    return cleaned[:limit]

def _log_hook_error(stage, reason=None, extra=None):
    bdir = _bridge_dir[0]
    if not bdir:
        return
    try:
        entry = {
            "at": int(time.time() * 1000),
            "stage": _sanitize_code(stage, 64),
            "elapsedMs": max(0, int((time.monotonic() - start_mono) * 1000)),
        }
        if reason is not None:
            entry["reason"] = _sanitize_code(str(reason), 128)
        if isinstance(extra, dict):
            for k, v in extra.items():
                if isinstance(v, (int, bool)):
                    entry[k] = v
                elif isinstance(v, str):
                    entry[k] = _sanitize_code(v, 128)
        line = (json.dumps(entry, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")
        log_path = os.path.join(bdir, ERROR_LOG_NAME)
        if os.path.islink(log_path):
            return
        flags = os.O_WRONLY | os.O_CREAT
        try:
            if os.path.getsize(log_path) + len(line) > MAX_ERROR_LOG_BYTES:
                flags |= os.O_TRUNC
            else:
                flags |= os.O_APPEND
        except OSError:
            flags |= os.O_APPEND
        fd = os.open(log_path, flags, 0o600)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)
    except BaseException:
        pass

class _DeadlineExceeded(Exception):
    pass

def _on_alarm(_signum, _frame):
    raise _DeadlineExceeded()

def _remaining():
    r = setup_deadline_mono - time.monotonic()
    if r <= 0:
        raise _DeadlineExceeded()
    return r

def _remaining_reply():
    if decision_deadline_mono is None:
        return None
    r = decision_deadline_mono - time.monotonic()
    if r <= 0:
        raise _DeadlineExceeded()
    return r

def _compact_args(args):
    if not isinstance(args, dict):
        return {}
    out = {}
    for k, v in args.items():
        if not isinstance(k, str) or len(k) > 128:
            continue
        if isinstance(v, str):
            if len(v) <= MAX_ARG_STR_CHARS:
                out[k] = v
            else:
                out[k] = {"_truncated": True, "bytes": len(v.encode("utf-8", errors="ignore"))}
        elif v is None or isinstance(v, (bool, int, float)):
            out[k] = v
        else:
            try:
                enc = json.dumps(v, separators=(",", ":"), ensure_ascii=True)
                if len(enc) <= MAX_ARG_STR_CHARS:
                    out[k] = v
                else:
                    out[k] = {"_truncated": True, "bytes": len(enc)}
            except Exception:
                out[k] = {"_truncated": True}
    return out

def _compact_payload(raw_obj):
    out = {}
    for k in ("hookEventName", "conversationId", "rootConversationId", "cwd", "modelName"):
        v = raw_obj.get(k)
        if isinstance(v, str) and len(v) <= MAX_ARG_STR_CHARS:
            out[k] = v
    wps = raw_obj.get("workspacePaths")
    if isinstance(wps, list):
        out["workspacePaths"] = [
            p for p in wps[:32] if isinstance(p, str) and len(p) <= MAX_ARG_STR_CHARS
        ]
    tc = raw_obj.get("toolCall")
    if not isinstance(tc, dict):
        return None
    tc_out = {}
    for k in ("id", "name"):
        v = tc.get(k)
        if isinstance(v, str) and len(v) <= 256:
            tc_out[k] = v
    if "name" not in tc_out or not tc_out["name"].strip():
        return None
    raw_args = tc.get("args") if "args" in tc else tc.get("arguments")
    tc_out["args"] = _compact_args(raw_args)
    out["toolCall"] = tc_out
    return out

def _main():
    signal.signal(signal.SIGALRM, _on_alarm)
    signal.setitimer(signal.ITIMER_REAL, max(0.001, setup_timeout_ms / 1000.0))

    bridge_dir = sys.argv[1] if len(sys.argv) > 1 else ""
    _bridge_dir[0] = bridge_dir
    payload_path = sys.argv[2] if len(sys.argv) > 2 else ""
    _stage[0] = "check_payload"
    if not payload_path or not os.path.isfile(payload_path):
        _log_hook_error("missing_payload")
        return

    _stage[0] = "find_endpoint"
    candidates = []
    explicit = os.environ.get("NEXUS_HOOK_DECISIONS_ENDPOINT", "").strip()
    if explicit:
        candidates.append(explicit)
    state_dir = os.environ.get("NEXUS_STATE_DIR", "").strip()
    if state_dir:
        candidates.append(os.path.join(state_dir, "hook-decisions", "endpoint.json"))
    if bridge_dir:
        derived_root = os.path.abspath(os.path.join(bridge_dir, "..", "..", ".."))
        candidates.append(os.path.join(derived_root, "hook-decisions", "endpoint.json"))
    nexus_home = os.environ.get("NEXUS_HOME", "").strip()
    if nexus_home:
        candidates.append(os.path.join(nexus_home, "hook-decisions", "endpoint.json"))

    endpoint_path = next((p for p in candidates if os.path.isfile(p)), None)
    if not endpoint_path:
        _log_hook_error("missing_endpoint", extra={"candidateCount": len(candidates)})
        return

    _stage[0] = "read_payload"
    with open(payload_path, "rb") as pf:
        raw_bytes = pf.read(16 * 1024 * 1024 + 1)
    if not raw_bytes or len(raw_bytes) > 16 * 1024 * 1024:
        _log_hook_error("payload_size", extra={"bytes": len(raw_bytes)})
        return
    try:
        raw_obj = json.loads(raw_bytes.decode("utf-8"))
    except Exception as exc:
        _log_hook_error("payload_json", type(exc).__name__, {"bytes": len(raw_bytes)})
        return
    if not isinstance(raw_obj, dict):
        _log_hook_error("payload_json", "not_object", {"bytes": len(raw_bytes)})
        return
    compact = _compact_payload(raw_obj)
    if compact is None:
        _log_hook_error("compact_none", "missing_tool_call")
        return

    _remaining()
    _stage[0] = "read_endpoint"
    with open(endpoint_path, "r", encoding="utf-8") as ef:
        ep_raw = ef.read(MAX_FRAME_BYTES + 1)
    if len(ep_raw) > MAX_FRAME_BYTES:
        _log_hook_error("endpoint_size", extra={"bytes": len(ep_raw)})
        return
    ep = json.loads(ep_raw)
    if not isinstance(ep, dict):
        _log_hook_error("endpoint_json", "not_object")
        return
    sock_path = ep.get("socketPath")
    token = ep.get("token")
    if not isinstance(sock_path, str) or not sock_path or not isinstance(token, str) or not token:
        _log_hook_error("endpoint_json", "missing_fields")
        return

    _remaining()
    rem_reply = _remaining_reply()

    session_id = (
        os.environ.get("NEXUS_BRIDGE_SESSION_ID")
        or os.environ.get("NEXUS_SESSION_ID")
        or compact.get("conversationId")
        or "unknown"
    )
    runtime_id = (
        os.environ.get("NEXUS_BRIDGE_SESSION_ID")
        or os.environ.get("NEXUS_SESSION_ID")
        or session_id
    )
    agent_id = (
        os.environ.get("NEXUS_BRIDGE_AGENT_ID")
        or os.environ.get("NEXUS_AGENT_ID")
        or os.environ.get("NEXUS_BRIDGE_NAME")
        or os.environ.get("NEXUS_NAME")
        or runtime_id
    )

    req = {
        "token": token,
        "op": "hook_request",
        "harness": "agy",
        "event": "PreToolUse",
        "agentId": str(agent_id),
        "sessionId": str(session_id),
        "runtimeId": str(runtime_id),
        "payload": compact,
    }
    if rem_reply is not None:
        req["deadlineMs"] = max(1, int(rem_reply * 1000))
    frame_bytes = (json.dumps(req, separators=(",", ":")) + "\n").encode("utf-8")
    if len(frame_bytes) > MAX_FRAME_BYTES:
        _log_hook_error("frame_too_large", extra={"bytes": len(frame_bytes)})
        return

    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        _stage[0] = "connect"
        s.settimeout(_remaining())
        s.connect(sock_path)
        _stage[0] = "send"
        view = memoryview(frame_bytes)
        sent = 0
        while sent < len(frame_bytes):
            s.settimeout(_remaining())
            n = s.send(view[sent:])
            if n <= 0:
                _log_hook_error("send_eof", extra={"bytes": sent})
                return
            sent += n

        _stage[0] = "recv"
        buf = bytearray()
        if decision_deadline_mono is None:
            signal.setitimer(signal.ITIMER_REAL, 0.0)
            s.settimeout(None)
            while b"\n" not in buf:
                try:
                    ready, _, _ = select.select([s], [], [])
                except InterruptedError:
                    continue
                if not ready:
                    continue
                need = min(4096, (MAX_RESPONSE_BYTES + 1) - len(buf))
                try:
                    chunk = s.recv(need)
                except InterruptedError:
                    continue
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_RESPONSE_BYTES:
                    _log_hook_error("response_too_large", extra={"bytes": len(buf)})
                    return
        else:
            r = _remaining_reply()
            signal.setitimer(signal.ITIMER_REAL, max(0.001, r))
            while b"\n" not in buf:
                r = _remaining_reply()
                s.settimeout(r)
                need = min(4096, (MAX_RESPONSE_BYTES + 1) - len(buf))
                try:
                    chunk = s.recv(need)
                except InterruptedError:
                    _remaining_reply()
                    continue
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_RESPONSE_BYTES:
                    _log_hook_error("response_too_large", extra={"bytes": len(buf)})
                    return
    finally:
        try:
            s.close()
        except Exception:
            pass

    _stage[0] = "parse_response"
    if b"\n" not in buf:
        _log_hook_error("response_eof", extra={"bytes": len(buf)})
        return
    line = bytes(buf).split(b"\n", 1)[0].decode("utf-8").strip()
    if not line:
        _log_hook_error("response_empty")
        return
    resp = json.loads(line)
    if not isinstance(resp, dict):
        _log_hook_error("response_json", "not_object")
        return
    hook_out = resp.get("hookOutput")
    if isinstance(hook_out, dict) and hook_out.get("decision") in ("auto_approve", "allow", "deny"):
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        sys.stdout.write(json.dumps(hook_out, separators=(",", ":")) + "\n")
        sys.stdout.flush()
    else:
        if resp.get("bypassed") is True:
            return
        err_code = resp.get("error") or resp.get("reason")
        if isinstance(err_code, str) and err_code.startswith("bypassing "):
            return
        _log_hook_error(
            "broker_fallback",
            err_code if isinstance(err_code, str) else "no_decision",
            {"fallback": bool(resp.get("fallback"))},
        )

try:
    _main()
except _DeadlineExceeded:
    _log_hook_error("setup_timeout", _stage[0], {"timeoutMs": setup_timeout_ms})
except BaseException as _exc:
    _log_hook_error("exception", f"{_stage[0]}:{type(_exc).__name__}")
finally:
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
    except Exception:
        pass
"#;

/// Render the shell hook helper script written to `<bridge_dir>/hook.sh`.
///
/// Serializes concurrent hook writes with `flock` on `hooks.jsonl.lock` and appends one JSON
/// envelope `{"event":"<Event>","payload":<stdin>}\n`.
///
/// Supported-environment boundary (also documented in `docs/adding-a-harness.md`):
/// - Payloads up to 256 KiB take the zero-helper POSIX fast path and are logged verbatim.
/// - Oversized payloads (>256 KiB, up to the 16 MiB capture ceiling) are compacted outside `flock`
///   by `python3` (streaming) or `node` (present on every supported npm install; no other runtime
///   prerequisite). Both emit a bounded full-content SHA-256 prompt witness (`lastUserInputSha256`
///   and `lastUserInputLen`), preserve failure presence (`error` / `toolCall.error`) independently
///   of excerpt length, canonicalize snake_case aliases, and enforce a hard `< 3800`-byte ASCII
///   output ceiling (strictly `< 4096` bytes).
/// - Outside that boundary, when neither `python3` nor `node` is available, the Tier 3 POSIX
///   fallback does NOT scrape stdin JSON (avoiding false root/completion fabrication from nested
///   fields). Instead it records only the authoritative argv `event` plus explicit markers
///   `"truncated":true,"degraded":true,"degradedReason":"no_helper","identityUnavailable":true`.
///   Hooks exceeding 16 MiB record `"inputCapped":true,"degraded":true,"degradedReason":"capture_ceiling_exceeded"`.
///   All paths exit `0` so `agy` is never blocked.
///
/// For `PreToolUse` (`T-1918`):
/// - Logs the tool event to `hooks.jsonl` first (preserving listener forwarding and audit).
/// - When NOT in `--mode plan`, queries Nexus's `HookDecisionBroker` (`hook-decisions/endpoint.json`)
///   so Nexus applies central policy (auto-approve, `nexus-bus`, `settings.json` allow/deny, or an
///   interactive Lens card) and returns `{"decision":"auto_approve"}` or `{"decision":"deny",...}`.
/// - On `--mode plan`, missing broker socket, interactive/read-only bypass, timeout, or any error,
///   emits **empty stdout** and exits `0` so `agy`'s native TUI/plan-mode policy remains authoritative.
pub fn render_hook_script(paths: &AntigravityNativeBridgePaths) -> String {
    let bridge_dir = shell_quote(&path_to_text(&paths.bridge_dir));
    let hook_log = shell_quote(&path_to_text(&paths.hook_log_path));
    let compact_py = shell_quote(HOOK_COMPACT_PY);
    let compact_js = shell_quote(HOOK_COMPACT_JS);
    let pretool_py = shell_quote(AGY_PRETOOL_DECISION_PY);
    format!(
        r#"#!/usr/bin/env sh
set -eu
EVENT="${{1:-Unknown}}"
BRIDGE_DIR={bridge_dir}
HOOK_LOG={hook_log}
if [ -f "$BRIDGE_DIR/identity.env" ]; then
  . "$BRIDGE_DIR/identity.env"
  export NEXUS_BRIDGE_NAME NEXUS_BRIDGE_SESSION_ID
  if [ -n "${{NEXUS_BRIDGE_AGENT_ID:-}}" ]; then export NEXUS_BRIDGE_AGENT_ID; fi
  if [ -n "${{NEXUS_BRIDGE_EXECUTION_MODE:-}}" ]; then export NEXUS_BRIDGE_EXECUTION_MODE; fi
  NEXUS_ENV_IDENTITY="${{NEXUS_NAME:-${{NEXUS_AGENT_ID:-}}}}"
  if [ "${{NEXUS_BRIDGE_NAME:-}}" != "$NEXUS_ENV_IDENTITY" ] || [ "${{NEXUS_BRIDGE_SESSION_ID:-}}" != "${{NEXUS_SESSION_ID:-}}" ]; then
    echo "Nexus Antigravity hook identity mismatch" >&2
    echo "bridge identity: name=${{NEXUS_BRIDGE_NAME:-<missing>}} session=${{NEXUS_BRIDGE_SESSION_ID:-<missing>}}" >&2
    echo "environment identity: name=${{NEXUS_NAME:-<missing>}} agent_id=${{NEXUS_AGENT_ID:-<missing>}} session=${{NEXUS_SESSION_ID:-<missing>}}" >&2
    exit 64
  fi
fi
mkdir -p "$BRIDGE_DIR"
TMP_PAYLOAD="$BRIDGE_DIR/.hook_payload.$$"
trap 'rm -f "$TMP_PAYLOAD"' EXIT HUP INT TERM
head -c 16777217 > "$TMP_PAYLOAD" || true
BYTES="$(wc -c < "$TMP_PAYLOAD" | tr -d '[:space:]')"
if [ "${{BYTES:-0}}" -gt 262144 ]; then
  COMPACT=""
  PY_BIN="$(command -v python3 2>/dev/null || true)"
  if [ -n "$PY_BIN" ]; then
    COMPACT="$("$PY_BIN" -c {compact_py} "$EVENT" "$TMP_PAYLOAD" "$BYTES" 2>/dev/null || true)"
    case "$COMPACT" in
      \{{*\}}) ;;
      *) COMPACT="" ;;
    esac
  fi
  if [ -z "$COMPACT" ]; then
    NODE_BIN="$(command -v node 2>/dev/null || true)"
    if [ -n "$NODE_BIN" ]; then
      COMPACT="$("$NODE_BIN" -e {compact_js} "$EVENT" "$TMP_PAYLOAD" "$BYTES" 2>/dev/null || true)"
      case "$COMPACT" in
        \{{*\}}) ;;
        *) COMPACT="" ;;
      esac
    fi
  fi
  if [ -z "$COMPACT" ]; then
    SAFE_EVENT="$(printf '%s' "$EVENT" | tr -d '"\\\r\n' | head -c 128)"
    P_EXTRA=""
    if [ "${{BYTES:-0}}" -gt 16777216 ]; then
      P_EXTRA=",\"inputCapped\":true"
    fi
    AT_MS="$(date +%s%3N 2>/dev/null || true)"
    case "$AT_MS" in ''|*[!0-9]*) AT_MS=null;; esac
    COMPACT="$(printf '{{"event":"%s","at":%s,"payload":{{"truncated":true,"bytes":%s,"degraded":true,"degradedReason":"no_helper","identityUnavailable":true%s}}}}' "$SAFE_EVENT" "$AT_MS" "$BYTES" "$P_EXTRA")"
  fi
  (
    flock 9
    printf '%s\n' "$COMPACT" >> "$HOOK_LOG"
  ) 9>>"$HOOK_LOG.lock"
else
  AT_MS="$(date +%s%3N 2>/dev/null || true)"
  case "$AT_MS" in ''|*[!0-9]*) AT_MS=null;; esac
  (
    flock 9
    if [ "${{BYTES:-0}}" -eq 0 ]; then
      printf '{{"event":"%s","at":%s,"payload":{{}}}}\n' "$EVENT" "$AT_MS" >> "$HOOK_LOG"
    else
      printf '{{"event":"%s","at":%s,"payload":' "$EVENT" "$AT_MS" >> "$HOOK_LOG"
      tr '\r\n' '  ' < "$TMP_PAYLOAD" >> "$HOOK_LOG"
      printf '}}\n' >> "$HOOK_LOG"
    fi
  ) 9>>"$HOOK_LOG.lock"
fi
case "$EVENT" in
  PreToolUse)
    EXEC_MODE="${{NEXUS_AGY_EXECUTION_MODE:-${{NEXUS_BRIDGE_EXECUTION_MODE:-}}}}"
    if [ "$EXEC_MODE" != "plan" ] && [ "${{BYTES:-0}}" -gt 0 ]; then
      PY_DECISION_BIN="$(command -v python3 2>/dev/null || true)"
      if [ -n "$PY_DECISION_BIN" ]; then
        PY_RC=0
        "$PY_DECISION_BIN" -c {pretool_py} "$BRIDGE_DIR" "$TMP_PAYLOAD" 2>/dev/null || PY_RC=$?
        if [ "$PY_RC" -ne 0 ]; then
          ERR_LOG="$BRIDGE_DIR/pretool_hook_errors.log"
          if [ ! -L "$ERR_LOG" ]; then
            ERR_AT="$(date +%s%3N 2>/dev/null || true)"
            case "$ERR_AT" in ''|*[!0-9]*) ERR_AT=null;; esac
            ERR_SIZE="$(wc -c < "$ERR_LOG" 2>/dev/null | tr -d '[:space:]' || printf '0')"
            case "$ERR_SIZE" in ''|*[!0-9]*) ERR_SIZE=0;; esac
            if [ "$ERR_SIZE" -ge 65536 ]; then
              printf '{{"at":%s,"stage":"python_exit","code":%s}}\n' "$ERR_AT" "$PY_RC" > "$ERR_LOG" 2>/dev/null || true
            else
              printf '{{"at":%s,"stage":"python_exit","code":%s}}\n' "$ERR_AT" "$PY_RC" >> "$ERR_LOG" 2>/dev/null || true
            fi
          fi
        fi
      else
        ERR_LOG="$BRIDGE_DIR/pretool_hook_errors.log"
        if [ ! -L "$ERR_LOG" ]; then
          ERR_AT="$(date +%s%3N 2>/dev/null || true)"
          case "$ERR_AT" in ''|*[!0-9]*) ERR_AT=null;; esac
          ERR_SIZE="$(wc -c < "$ERR_LOG" 2>/dev/null | tr -d '[:space:]' || printf '0')"
          case "$ERR_SIZE" in ''|*[!0-9]*) ERR_SIZE=0;; esac
          if [ "$ERR_SIZE" -ge 65536 ]; then
            printf '{{"at":%s,"stage":"missing_python3"}}\n' "$ERR_AT" > "$ERR_LOG" 2>/dev/null || true
          else
            printf '{{"at":%s,"stage":"missing_python3"}}\n' "$ERR_AT" >> "$ERR_LOG" 2>/dev/null || true
          fi
        fi
      fi
    fi
    ;;
  *)
    printf '{{}}\n'
    ;;
esac
"#
    )
}

/// Prepare the per-runtime bridge directory, session settings, hook script, and launch-local
/// `.agents/plugins/nexus-bridge/` plugin inside `cwd`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> std::io::Result<Value> {
    let user_settings_path = default_user_settings_path();
    write_launch_bridge_with_user_settings(
        paths,
        cwd,
        extra_trusted_dirs,
        user_settings_path.as_deref(),
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
    )
}

/// Prepare the per-runtime bridge directory, session settings, hook script, and launch-local
/// `.agents/plugins/nexus-bridge/` plugin inside `cwd`, optionally wiring `mcp_hub`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_mcp_hub(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    write_launch_bridge_with_mcp_hub_and_custom_settings(
        paths,
        cwd,
        extra_trusted_dirs,
        None,
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
        mcp_hub,
    )
}

/// Prepare the per-runtime bridge directory, optionally composing an operator-supplied
/// `--settings` JSON file with session settings, hook script, and launch-local
/// `.agents/plugins/nexus-bridge/` plugin inside `cwd`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_mcp_hub_and_custom_settings(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    custom_settings_path: Option<&Path>,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    let user_settings_path = default_user_settings_path();
    write_launch_bridge_with_custom_settings_and_mcp_hub(
        paths,
        cwd,
        extra_trusted_dirs,
        user_settings_path.as_deref(),
        custom_settings_path,
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
        mcp_hub,
    )
}

/// Hermetic variant of [`write_launch_bridge`] taking an explicit read-only `user_settings_path`
/// instead of resolving `$HOME/.gemini/antigravity-cli/settings.json`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_user_settings(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> std::io::Result<Value> {
    write_launch_bridge_with_user_settings_and_mcp_hub(
        paths,
        cwd,
        extra_trusted_dirs,
        user_settings_path,
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
        None,
    )
}

/// Hermetic variant of [`write_launch_bridge_with_mcp_hub`] taking an explicit read-only
/// `user_settings_path`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_user_settings_and_mcp_hub(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    write_launch_bridge_with_custom_settings_and_mcp_hub(
        paths,
        cwd,
        extra_trusted_dirs,
        user_settings_path,
        None,
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
        mcp_hub,
    )
}

/// Hermetic variant of [`write_launch_bridge_with_mcp_hub_and_custom_settings`] taking both
/// explicit read-only `user_settings_path` and optional `custom_settings_path`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_custom_settings_and_mcp_hub(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    user_settings_path: Option<&Path>,
    custom_settings_path: Option<&Path>,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    if let Some(hub) = mcp_hub {
        hub.validate()
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    }
    let plugin_root = paths
        .bridge_dir
        .parent()
        .unwrap_or(&paths.bridge_dir)
        .join("plugin-workspace");
    ensure_owned_dir_no_symlink(&plugin_root, 0o700)?;
    let plugin_root_text = path_to_text(&plugin_root);
    let owned_agents_root = paths.owned_agents_root();
    let mut settings = session_settings_with_custom_mcp_hub_and_owned_root(
        &path_to_text(cwd),
        extra_trusted_dirs,
        user_settings_path,
        custom_settings_path,
        session_id.map(|s| s.0.as_str()),
        mcp_hub,
        owned_agents_root.as_deref(),
    )?;
    // Explicitly trust the daemon-owned internal `plugin-workspace` directory (derived strictly
    // from `paths.bridge_dir`, never caller-supplied) so `agy --add-dir <plugin-workspace>` loads
    // `.agents/plugins/nx-<8hex>/` without prompting an interactive trust dialog.
    if let Some(trusted_arr) = settings
        .get_mut("trustedWorkspaces")
        .and_then(Value::as_array_mut)
    {
        let mut trusted_strs: Vec<String> = trusted_arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
        push_trusted_workspace(&mut trusted_strs, &plugin_root_text);
        *trusted_arr = trusted_strs.into_iter().map(Value::String).collect();
    }
    let statusline_script_cmd = path_to_text(&paths.statusline_script_path);
    let chain_statusline = extract_statusline_command(&settings)
        .or_else(|| {
            match load_user_settings_root(user_settings_path) {
                UserSettingsRoot::Loaded(root) => extract_statusline_command(&Value::Object(root)),
                _ => None,
            }
        })
        .filter(|cmd| cmd.trim() != statusline_script_cmd);
    if let Some(obj) = settings.as_object_mut() {
        obj.insert(
            "statusLine".to_string(),
            json!({
                "type": "command",
                "command": statusline_script_cmd,
                "stack_with_default": true,
            }),
        );
    }
    ensure_owned_dir_no_symlink(&paths.bridge_dir, 0o700)?;
    if let Some(session_id) = session_id {
        write_bridge_identity(paths, name, session_id)?;
    }

    write_file_atomic_no_symlink(
        &paths.settings_path,
        &serde_json::to_vec_pretty(&settings)?,
        0o600,
    )?;

    let statusline_script =
        super::statusline::render_statusline_script(paths, chain_statusline.as_deref());
    write_file_atomic_no_symlink(
        &paths.statusline_script_path,
        statusline_script.as_bytes(),
        0o700,
    )?;

    let hook_script = render_hook_script(paths);
    write_file_atomic_no_symlink(&paths.hook_script_path, hook_script.as_bytes(), 0o700)?;

    let plugin_name = plugin_name_for_session(session_id);
    let pdir = ensure_chain_no_symlink(&plugin_root, &[".agents", "plugins", &plugin_name], 0o700)?;
    write_file_atomic_no_symlink(
        &pdir.join("plugin.json"),
        &serde_json::to_vec_pretty(&json!({
            "name": plugin_name,
            "version": "1.0.0",
        }))?,
        0o600,
    )?;
    write_file_atomic_no_symlink(
        &pdir.join("hooks.json"),
        &serde_json::to_vec_pretty(&plugin_hooks_json_named(
            &plugin_name,
            &paths.hook_script_path,
        ))?,
        0o600,
    )?;

    let mcp_path = pdir.join("mcp_config.json");
    if let Some(hub) = mcp_hub {
        let mcp = plugin_mcp_hub_config(nexus_exe, hub);
        reject_existing_symlink(&mcp_path)?;
        nexus_common::write_private_file_atomic(&mcp_path, &serde_json::to_string_pretty(&mcp)?)?;
    } else {
        let env_passthrough = collect_nexus_env_passthrough();
        let mcp = plugin_mcp_config(
            name,
            project,
            nexus_exe,
            client_key,
            agent,
            &env_passthrough,
        );
        write_file_atomic_no_symlink(&mcp_path, &serde_json::to_vec_pretty(&mcp)?, 0o600)?;
    }

    install_plugin_bus_skill(&pdir)?;
    remove_stale_legacy_plugin_dir(&plugin_root, session_id, &plugin_name)?;

    Ok(settings)
}

fn agy_mcp_server_spec_json(spec: &nexus_contracts::LaunchMcpServerSpec) -> Value {
    match spec {
        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
            let mut obj = serde_json::Map::new();
            obj.insert("command".into(), Value::String(command.clone()));
            if !args.is_empty() {
                obj.insert(
                    "args".into(),
                    Value::Array(args.iter().cloned().map(Value::String).collect()),
                );
            }
            if !env.is_empty() {
                let env_obj = env
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                obj.insert("env".into(), Value::Object(env_obj));
            }
            Value::Object(obj)
        }
        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
            let mut obj = serde_json::Map::new();
            obj.insert("serverUrl".into(), Value::String(url.clone()));
            if !headers.is_empty() {
                let hdr_obj = headers
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                obj.insert("headers".into(), Value::Object(hdr_obj));
            }
            Value::Object(obj)
        }
    }
}

fn is_disallowed_agy_mcp_settings_key(key: &str) -> bool {
    let norm = key.trim().to_ascii_lowercase().replace('-', "_");
    norm == "mcp" || norm == "mcpservers" || norm == "mcp_servers"
}

fn rule_matches_suppressed_mcp_server(rule: &str, suppressed_servers: &[String]) -> bool {
    let trimmed = rule.trim();
    let Some(inner) = trimmed.strip_prefix("mcp(").and_then(|s| s.strip_suffix(')')) else {
        return false;
    };
    let server = inner.split('/').next().unwrap_or("").trim();
    let norm = server.to_ascii_lowercase().replace('-', "_");
    suppressed_servers
        .iter()
        .any(|s| s.trim().to_ascii_lowercase().replace('-', "_") == norm)
}

fn union_json_string_arrays(
    primary: Option<&Value>,
    secondary: Option<&Value>,
) -> Vec<Value> {
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for src in [primary, secondary].into_iter().flatten() {
        if let Some(items) = src.as_array() {
            for item in items {
                if let Some(s) = item.as_str() {
                    if seen.insert(s.to_string()) {
                        out.push(Value::String(s.to_string()));
                    }
                }
            }
        }
    }
    out
}

/// Validate and merge caller `launchConfig.settings` underneath Nexus-generated Antigravity
/// settings so top-level `mcp`/`mcpServers` are rejected fail-closed and caller `permissions.allow`
/// can never override Nexus/Hub `permissions.deny` rules or drop Nexus `trustedWorkspaces` (`T-1103`).
pub fn merge_agy_launch_settings(
    mut nexus_settings: Value,
    caller_settings: &serde_json::Map<String, Value>,
    session_id: Option<&SessionId>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    for key in caller_settings.keys() {
        if is_disallowed_agy_mcp_settings_key(key) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "launchConfig.settings contains unsupported top-level {key:?} key rejected by Antigravity settings; use launchConfig.mcpServers or hubGrants instead"
                ),
            ));
        }
    }

    let mut base = caller_settings.clone();

    if let Some(caller_trusted) = base.remove("trustedWorkspaces") {
        match caller_trusted {
            Value::Null => {}
            Value::Array(ref items) if items.iter().all(Value::is_string) => {
                if let Some(nexus_obj) = nexus_settings.as_object_mut() {
                    let merged =
                        union_json_string_arrays(nexus_obj.get("trustedWorkspaces"), Some(&caller_trusted));
                    nexus_obj.insert("trustedWorkspaces".to_string(), Value::Array(merged));
                }
            }
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "launchConfig.settings.trustedWorkspaces must be an array of strings",
                ));
            }
        }
    }

    if let Some(caller_perms_val) = base.remove("permissions") {
        match caller_perms_val {
            Value::Null => {}
            Value::Object(caller_perms) => {
                if !permissions_shape_is_valid(&caller_perms) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "launchConfig.settings.permissions has unrecognized field shapes",
                    ));
                }
                let sid = session_id.map(|s| s.0.as_str()).filter(|s| !s.trim().is_empty());
                let protected = mcp_hub_server_name_for_opt_session(sid);
                let suppressed = mcp_hub
                    .map(|hub| collect_hub_suppressed_servers(hub, &protected))
                    .unwrap_or_default();

                let mut merged_perms = caller_perms.clone();
                let nexus_perms = nexus_settings
                    .as_object()
                    .and_then(|o| o.get("permissions"))
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();

                let deny = union_json_string_arrays(nexus_perms.get("deny"), caller_perms.get("deny"));
                if !deny.is_empty() {
                    merged_perms.insert("deny".to_string(), Value::Array(deny));
                }
                let ask = union_json_string_arrays(nexus_perms.get("ask"), caller_perms.get("ask"));
                if !ask.is_empty() {
                    merged_perms.insert("ask".to_string(), Value::Array(ask));
                }
                if let Some(hub) = mcp_hub {
                    insert_hub_suppressed_mcp_deny_rules(&mut merged_perms, hub, &protected);
                }

                let final_deny: std::collections::BTreeSet<String> = merged_perms
                    .get("deny")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                let final_ask: std::collections::BTreeSet<String> = merged_perms
                    .get("ask")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();

                let allow: Vec<Value> =
                    union_json_string_arrays(nexus_perms.get("allow"), caller_perms.get("allow"))
                        .into_iter()
                        .filter(|v| {
                            v.as_str().is_some_and(|rule| {
                                !final_deny.contains(rule)
                                    && !final_ask.contains(rule)
                                    && !rule_matches_suppressed_mcp_server(rule, &suppressed)
                            })
                        })
                        .collect();
                if !allow.is_empty() {
                    merged_perms.insert("allow".to_string(), Value::Array(allow));
                } else {
                    merged_perms.remove("allow");
                }

                if let Some(nexus_obj) = nexus_settings.as_object_mut() {
                    nexus_obj.insert("permissions".to_string(), Value::Object(merged_perms));
                }
            }
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "launchConfig.settings.permissions must be a JSON object",
                ));
            }
        }
    }

    if let Value::Object(nexus_obj) = nexus_settings {
        nexus_contracts::deep_merge_json_overlay(&mut base, nexus_obj);
    }
    Ok(Value::Object(base))
}

/// Write headed Antigravity bridge files with optional per-agent [`nexus_contracts::LaunchConfig`]
/// (`T-1103`): merges validated caller `settings` underneath Nexus-owned bridge settings, merges
/// validated non-Hub `mcp_servers` into `<cwd>/.agents/plugins/nx-<8hex>/mcp_config.json`, and
/// materializes (and prunes stale) launch-local skills into
/// `<cwd>/.agents/plugins/nx-<8hex>/skills/<name>/SKILL.md`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_bridge_with_launch_config(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    custom_settings_path: Option<&Path>,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> std::io::Result<Value> {
    let suppressed = mcp_hub
        .map(|h| h.suppressed_servers.as_slice())
        .unwrap_or(&[]);
    if let Some(cfg) = launch_config {
        if mcp_hub.is_some() {
            let mut stripped = cfg.clone();
            stripped.mcp_servers.clear();
            stripped
                .validate(suppressed)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
        } else {
            cfg.validate(suppressed)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
        }
    }
    let user_settings_path = default_user_settings_path();
    let nexus_settings = write_launch_bridge_with_custom_settings_and_mcp_hub(
        paths,
        cwd,
        extra_trusted_dirs,
        user_settings_path.as_deref(),
        custom_settings_path,
        name,
        session_id,
        project,
        nexus_exe,
        client_key,
        agent,
        mcp_hub,
    )?;

    let plugin_name = plugin_name_for_session(session_id);
    let plugin_root = paths
        .bridge_dir
        .parent()
        .unwrap_or(&paths.bridge_dir)
        .join("plugin-workspace");
    let pdir = ensure_chain_no_symlink(&plugin_root, &[".agents", "plugins", &plugin_name], 0o700)?;
    let desired_skills = launch_config.map(|c| c.skills.as_slice()).unwrap_or(&[]);
    let skills_root = ensure_chain_no_symlink(&pdir, &["skills"], 0o700)?;
    nexus_common::materialize_managed_launch_skills(&skills_root, desired_skills)?;
    let desired_instructions = launch_config.and_then(|c| c.instructions.as_ref());
    if desired_instructions.is_some() {
        let rules_dir = ensure_chain_no_symlink(&pdir, &["rules"], 0o700)?;
        nexus_common::materialize_standing_instructions_file(
            &rules_dir,
            "AGENTS.md",
            desired_instructions,
        )?;
    } else if pdir.join("rules").exists() {
        nexus_common::materialize_standing_instructions_file(
            &pdir.join("rules"),
            "AGENTS.md",
            None,
        )?;
    }

    let Some(cfg) = launch_config else {
        return Ok(nexus_settings);
    };

    let final_settings = if let Some(caller_settings) = cfg.settings.as_ref() {
        let merged = merge_agy_launch_settings(nexus_settings, caller_settings, session_id, mcp_hub)?;
        write_file_atomic_no_symlink(
            &paths.settings_path,
            &serde_json::to_vec_pretty(&merged)?,
            0o600,
        )?;
        merged
    } else {
        nexus_settings
    };

    // Grants Slice 2b (virtual Hub router): when the MCP Hub is active, keep the synthetic
    // plugin `mcp_config.json` strictly Hub-only (`nexus-bus`); `cfg.mcp_servers` are adopted
    // into the Hub with credentials vaulted there and never duplicated into harness configs.
    if mcp_hub.is_none() && !cfg.mcp_servers.is_empty() {
        let mcp_path = pdir.join("mcp_config.json");
        reject_existing_symlink(&mcp_path)?;
        let raw = std::fs::read_to_string(&mcp_path)?;
        let mut mcp_val: Value = serde_json::from_str(&raw)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        if let Some(servers) = mcp_val.get_mut("mcpServers").and_then(Value::as_object_mut) {
            for (sname, spec) in &cfg.mcp_servers {
                servers.insert(sname.clone(), agy_mcp_server_spec_json(spec));
            }
        }
        nexus_common::write_private_file_atomic(&mcp_path, &serde_json::to_string_pretty(&mcp_val)?)?;
    }

    Ok(final_settings)
}

/// Write validated per-agent Antigravity settings to `<bridge_dir>/settings.json` for headless
/// `agy acp` (consumed by `HeadlessAcpDecisionPort`) without creating any headed plugin directory
/// (`T-1103`).
pub fn write_headless_launch_settings(
    paths: &AntigravityNativeBridgePaths,
    cwd: &Path,
    extra_trusted_dirs: &[String],
    session_id: Option<&SessionId>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    launch_config: &nexus_contracts::LaunchConfig,
) -> std::io::Result<Option<Value>> {
    let suppressed = mcp_hub
        .map(|h| h.suppressed_servers.as_slice())
        .unwrap_or(&[]);
    if mcp_hub.is_some() {
        let mut stripped = launch_config.clone();
        stripped.mcp_servers.clear();
        stripped
            .validate(suppressed)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    } else {
        launch_config
            .validate(suppressed)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    }
    let Some(caller_settings) = launch_config.settings.as_ref() else {
        return Ok(None);
    };
    let user_settings_path = default_user_settings_path();
    let owned_agents_root = paths.owned_agents_root();
    let nexus_settings = session_settings_with_mcp_hub_permissions_and_owned_root(
        &path_to_text(cwd),
        extra_trusted_dirs,
        user_settings_path.as_deref(),
        session_id.map(|s| s.0.as_str()),
        mcp_hub,
        owned_agents_root.as_deref(),
    );
    let merged = merge_agy_launch_settings(nexus_settings, caller_settings, session_id, mcp_hub)?;
    ensure_owned_dir_no_symlink(&paths.bridge_dir, 0o700)?;
    write_file_atomic_no_symlink(
        &paths.settings_path,
        &serde_json::to_vec_pretty(&merged)?,
        0o600,
    )?;
    Ok(Some(merged))
}

/// Materialize (and prune stale) launch-local skills for headless `agy acp` inside
/// `<cwd>/.agents/skills/<name>/SKILL.md` without creating a headed `nx-<8hex>` plugin directory
/// or touching unrelated user-authored skills (`T-1103`).
pub fn materialize_headless_launch_skills(
    cwd: &Path,
    skills: &[nexus_contracts::LaunchSkillSpec],
) -> std::io::Result<()> {
    let agents_dir = cwd.join(".agents");
    if let Ok(meta) = std::fs::symlink_metadata(&agents_dir) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing symlink or non-directory {}", agents_dir.display()),
            ));
        }
    }
    let skills_root = agents_dir.join("skills");
    if !skills.is_empty() {
        let _ = ensure_chain_no_symlink(cwd, &[".agents"], 0o700)?;
    }
    nexus_common::materialize_managed_launch_skills(&skills_root, skills)
}

/// Materialize (or prune when `None`) standing instructions for headless `agy acp` inside
/// `<ws>/.agents/rules/AGENTS.md` (where `<ws>` is the session's own `plugin-workspace`
/// directory passed via `--add-dir`), never touching the user's own config or project `cwd`.
pub fn materialize_headless_standing_instructions(
    ws: &Path,
    instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
) -> std::io::Result<Option<PathBuf>> {
    let agents_dir = ws.join(".agents");
    if let Ok(meta) = std::fs::symlink_metadata(&agents_dir) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing symlink or non-directory {}", agents_dir.display()),
            ));
        }
    }
    if instructions.is_some() {
        let rules_dir = ensure_chain_no_symlink(ws, &[".agents", "rules"], 0o700)?;
        nexus_common::materialize_standing_instructions_file(&rules_dir, "AGENTS.md", instructions)
    } else {
        let rules_dir = agents_dir.join("rules");
        if rules_dir.exists() {
            nexus_common::materialize_standing_instructions_file(&rules_dir, "AGENTS.md", None)
        } else {
            Ok(None)
        }
    }
}

fn remove_stale_legacy_plugin_dir(
    cwd: &Path,
    session_id: Option<&SessionId>,
    active_plugin_name: &str,
) -> std::io::Result<()> {
    let Some(legacy_name) = legacy_plugin_name_for_session(session_id) else {
        return Ok(());
    };
    if legacy_name == active_plugin_name {
        return Ok(());
    }
    let legacy_dir = cwd.join(".agents").join("plugins").join(&legacy_name);
    remove_plugin_dir_if_regular(&legacy_dir)
}

fn remove_plugin_dir_if_regular(dir: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if !meta.file_type().is_symlink() && meta.file_type().is_dir() {
                match std::fs::remove_dir_all(dir) {
                    Ok(()) => Ok(()),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(err) => Err(err),
                }
            } else {
                Ok(())
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Remove Nexus-managed headed Antigravity plugin directories (`nx-<8hex>`, `nexus-bridge`, and
/// `nexus-bridge-<session_id>`) from `<cwd>/.agents/plugins/` without touching unrelated user
/// plugins or following symlinks.
///
/// Called when switching or resuming an Antigravity runtime in headless ACP mode (`T-1178`) so
/// `agy acp` loads only its ACP `mcpServers` `"nexus-bus"` entry and never loads a stale headed
/// `nx-<8hex>_nexus-bus` plugin alongside it.
pub fn remove_managed_plugins_for_session(
    cwd: &Path,
    session_id: Option<&SessionId>,
) -> std::io::Result<()> {
    let plugins_dir = cwd.join(".agents").join("plugins");
    if let Ok(meta) = std::fs::symlink_metadata(&plugins_dir) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Ok(());
        }
    } else {
        return Ok(());
    }
    let active_name = plugin_name_for_session(session_id);
    remove_plugin_dir_if_regular(&plugins_dir.join(&active_name))?;
    remove_plugin_dir_if_regular(&plugins_dir.join(PLUGIN_NAME))?;
    if let Some(legacy_name) = legacy_plugin_name_for_session(session_id) {
        if legacy_name != active_name && legacy_name != PLUGIN_NAME {
            remove_plugin_dir_if_regular(&plugins_dir.join(&legacy_name))?;
        }
    }
    Ok(())
}

/// Write the bridge-local identity manifest (`0o600`, no symlinks) enforced by `hook.sh`.
pub fn write_bridge_identity(
    paths: &AntigravityNativeBridgePaths,
    name: &str,
    session_id: &SessionId,
) -> std::io::Result<()> {
    write_bridge_identity_with_metadata(paths, name, session_id, None, None)
}

/// Write the bridge-local identity manifest (`0o600`, no symlinks) with optional `agent_id`
/// and `execution_mode` metadata consumed by `hook.sh` (`PreToolUse` decision routing).
pub fn write_bridge_identity_with_metadata(
    paths: &AntigravityNativeBridgePaths,
    name: &str,
    session_id: &SessionId,
    agent_id: Option<&str>,
    execution_mode: Option<&str>,
) -> std::io::Result<()> {
    ensure_owned_dir_no_symlink(&paths.bridge_dir, 0o700)?;
    let mut body = format!(
        "NEXUS_BRIDGE_NAME={}\nNEXUS_BRIDGE_SESSION_ID={}\n",
        shell_quote(name),
        shell_quote(&session_id.0)
    );
    if let Some(aid) = agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        body.push_str(&format!("NEXUS_BRIDGE_AGENT_ID={}\n", shell_quote(aid)));
    }
    if let Some(mode) = execution_mode.map(str::trim).filter(|s| !s.is_empty()) {
        body.push_str(&format!(
            "NEXUS_BRIDGE_EXECUTION_MODE={}\n",
            shell_quote(mode)
        ));
    }
    write_file_atomic_no_symlink(&paths.identity_path, body.as_bytes(), 0o600)
}

fn install_plugin_bus_skill(plugin_root: &Path) -> std::io::Result<()> {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL")
    {
        return Ok(());
    }
    let skill_dir = ensure_chain_no_symlink(plugin_root, &["skills", "nexus-bus"], 0o700)?;
    write_file_atomic_no_symlink(&skill_dir.join("SKILL.md"), SKILL_MD.as_bytes(), 0o600)
}

/// Install the bundled bus instructions in the explicit ACP workspace. Do
/// not follow a linked skills root, chmod an existing directory, or replace
/// a user-authored skill. The managed caller-skill manifest does not own this.
pub(crate) fn install_headless_bus_skill(cwd: &Path) -> std::io::Result<()> {
    if !std::fs::symlink_metadata(cwd)?.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "refusing a linked or non-directory Antigravity workspace",
        ));
    }
    let mut root = cwd.to_path_buf();
    let mut directories = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directories.mode(0o700);
    }
    for component in [".agents", "skills", "nexus-bus"] {
        root.push(component);
        match directories.create(&root) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if !std::fs::symlink_metadata(&root)?.file_type().is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "refusing a linked or non-directory Antigravity skill path",
                    ));
                }
            }
            Err(error) => return Err(error),
        }
    }
    let skill = root.join("SKILL.md");
    match std::fs::symlink_metadata(&skill) {
        Ok(meta) if meta.file_type().is_file() => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            write_file_atomic_no_symlink_inner(&skill, SKILL_MD.as_bytes(), 0o600, false)
        }
        Err(error) => Err(error),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "refusing a linked or non-regular Antigravity skill file",
        )),
    }
}

fn collect_nexus_env_passthrough() -> Vec<(String, String)> {
    let mut env = Vec::new();
    for key in ["NEXUS_HOME", "NEXUS_DB_PATH", "NEXUS_URL"] {
        if let Ok(val) = std::env::var(key) {
            if !val.trim().is_empty() {
                env.push((key.to_string(), val));
            }
        }
    }
    env
}

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

fn ensure_owned_dir_no_symlink(dir: &Path, mode: u32) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("refusing non-directory or symlink at {}", dir.display()),
                ));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(dir)?;
        }
        Err(err) => return Err(err),
    }
    set_mode(dir, mode)
}

fn ensure_chain_no_symlink(
    base: &Path,
    segments: &[&str],
    leaf_mode: u32,
) -> std::io::Result<PathBuf> {
    if let Ok(meta) = std::fs::symlink_metadata(base) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("refusing non-directory or symlink base {}", base.display()),
            ));
        }
    }
    let mut cur = base.to_path_buf();
    for (idx, segment) in segments.iter().enumerate() {
        cur.push(segment);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("refusing non-directory or symlink at {}", cur.display()),
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&cur)?;
            }
            Err(err) => return Err(err),
        }
        if idx + 1 == segments.len() {
            set_mode(&cur, leaf_mode)?;
        }
    }
    Ok(cur)
}

pub(crate) fn write_file_atomic_no_symlink(
    path: &Path,
    bytes: &[u8],
    mode: u32,
) -> std::io::Result<()> {
    write_file_atomic_no_symlink_inner(path, bytes, mode, true)
}

fn write_file_atomic_no_symlink_inner(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    replace: bool,
) -> std::io::Result<()> {
    use std::io::Write;
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("missing parent directory for {}", path.display()),
        )
    })?;
    let parent_meta = std::fs::symlink_metadata(parent)?;
    if parent_meta.file_type().is_symlink() || !parent_meta.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("refusing symlinked parent directory {}", parent.display()),
        ));
    }
    reject_existing_symlink(path)?;

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("bridge");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let tmp_path = parent.join(format!(".{file_name}.tmp-{}-{nanos}", std::process::id()));
    let mut open = std::fs::OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.mode(mode).custom_flags(libc::O_NOFOLLOW);
    }
    let write_res = (|| -> std::io::Result<()> {
        let mut file = open.open(&tmp_path)?;
        file.write_all(bytes)?;
        file.flush()?;
        drop(file);
        set_mode(&tmp_path, mode)?;
        reject_existing_symlink(path)?;
        if replace {
            std::fs::rename(&tmp_path, path)?;
        } else {
            match std::fs::hard_link(&tmp_path, path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    // Another workspace writer won; keep its regular file.
                    reject_existing_symlink(path)?;
                }
                Err(error) => return Err(error),
            }
            std::fs::remove_file(&tmp_path)?;
        }
        Ok(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

fn reject_existing_symlink(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("refusing symlink or non-regular file at {}", path.display()),
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) -> std::io::Result<()> {
    Ok(())
}

fn path_to_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}
