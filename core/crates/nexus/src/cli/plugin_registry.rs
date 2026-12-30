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
pub const PLUGIN_ORIGIN_BUNDLED: &str = "bundled";
pub const PLUGIN_ORIGIN_USER: &str = "user";
pub const KNOWN_BUNDLED_DIGESTS_FILENAME: &str = "known-bundled-digests.json";
pub const KNOWN_BUNDLED_DIGESTS_FORMAT: &str = "canonical-json-full-manifest-sha256";
pub const ACCOUNTS_PROVIDER_CAPABILITY: &str = "accounts.provider";
pub const IDENTITIES_CARRIER_CAPABILITY: &str = "identities.carrier";
pub const MCP_HUB_CAPABILITY: &str = "mcp.hub";
pub const NEXUS_RELEASE_VERSION: &str = match option_env!("NEXUS_RELEASE_VERSION") {
    Some(v) => v,
    None => "8.3.29",
};

/// Plugin-owned SQLite WAL files permitted besides `nexus.db` (per `docs/nexus-storage-layout`
/// and T-1868): `inbox.db` (identities) and `stream.db` (privileged Gateway live-view cache).
pub const ALLOWED_PLUGIN_OWNED_FILES: &[&str] = &["inbox.db", "stream.db"];

/// Enforce strict owner/tier pinning for plugin-owned SQLite WAL files.
pub fn is_owned_file_permitted(plugin_id: &str, tier: PluginTier, file: &str) -> bool {
    match file {
        "inbox.db" => true,
        "stream.db" => plugin_id == "gateway" && tier == PluginTier::Privileged,
        _ => false,
    }
}

/// Core session lifecycle states that plugins may never shadow or redefine.
pub const RESERVED_CORE_LIFECYCLE_STATES: &[&str] = &[
    "created",
    "starting",
    "running",
    "idle",
    "busy",
    "stopping",
    "stopped",
    "crashed",
    "paused",
    "archived",
    "dead",
    "active",
    "online",
    "offline",
];

const MAX_MANIFEST_BYTES: u64 = 128 * 1024;
const MAX_PLUGIN_FILE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_GATEWAY_HTTP_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginTier {
    #[default]
    Standard,
    Privileged,
}

impl PluginTier {
    pub fn to_storage_tier(self) -> nexus_store::PluginStorageTier {
        match self {
            Self::Standard => nexus_store::PluginStorageTier::Standard,
            Self::Privileged => nexus_store::PluginStorageTier::Privileged,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginDependency {
    pub plugin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_version: Option<String>,
    #[serde(default)]
    pub optional: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PluginTableRetentionMode {
    #[default]
    #[serde(rename = "keep")]
    Keep,
    #[serde(rename = "14d")]
    Days14,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginTableRetentionSpec {
    #[serde(default)]
    pub retention: PluginTableRetentionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_column: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginOwnedFileSpec {
    pub file: String,
    pub format: String,
    pub mode: String,
    pub purpose: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginStorageObjectKind {
    Table,
    View,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginStorageAccess {
    Read,
    /// Declared in manifest v2 so no format break is needed later; enforced read-only in 0.3.0.
    ReadWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginStorageExport {
    pub name: String,
    pub kind: PluginStorageObjectKind,
    pub access: PluginStorageAccess,
    pub schema_version: u32,
    #[serde(default)]
    pub shape: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginStorageConsume {
    pub plugin: String,
    pub name: String,
    pub access: PluginStorageAccess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_schema_version: Option<u32>,
    #[serde(default)]
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginStorageSpec {
    pub prefix: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, PluginTableRetentionSpec>,
    #[serde(default)]
    pub volatile: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owned_files: Vec<PluginOwnedFileSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exports: Vec<PluginStorageExport>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumes: Vec<PluginStorageConsume>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ExtensionPointKind {
    #[serde(rename = "session.resolve")]
    SessionResolve,
    #[serde(rename = "auth.claims")]
    AuthClaims,
    #[serde(rename = "session.credentials")]
    SessionCredentials,
    #[serde(rename = "proxy.request")]
    ProxyRequest,
    #[serde(rename = "proxy.response")]
    ProxyResponse,
    #[serde(rename = "session.context")]
    SessionContext,
    #[serde(rename = "lifecycle.transition")]
    LifecycleTransition,
    #[serde(rename = "mcp.tools")]
    McpTools,
    #[serde(rename = "mcp.hub.control")]
    McpHubControl,
    /// The hook after a plugin has saved. Named under `hooks`, never under `provides`.
    #[serde(skip)]
    DataSaved,
    /// The hook after a message has been accepted. Named under `hooks` as well.
    #[serde(skip)]
    MessageAccepted,
    /// The hook before a message is accepted. Named under `hooks`.
    #[serde(skip)]
    MessageBeforeSend,
    /// The hook before a daemon auto-reply is sent. Named under `hooks`.
    #[serde(skip)]
    MessageBeforeAutoReply,
    /// The live event stream hook (chat pieces, agent status, queue state). Named under `hooks`.
    #[serde(skip)]
    LiveStream,
    /// The hook after a message delivery has settled. Named under `hooks` as well.
    #[serde(skip)]
    MessageSettled,
}

impl ExtensionPointKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SessionResolve => "session.resolve",
            Self::AuthClaims => "auth.claims",
            Self::SessionCredentials => "session.credentials",
            Self::ProxyRequest => "proxy.request",
            Self::ProxyResponse => "proxy.response",
            Self::SessionContext => "session.context",
            Self::LifecycleTransition => "lifecycle.transition",
            Self::McpTools => "mcp.tools",
            Self::McpHubControl => "mcp.hub.control",
            Self::DataSaved => "data.saved",
            Self::MessageAccepted => nexus_bus::broadcast_messages::MESSAGE_ACCEPTED_HOOK,
            Self::MessageBeforeSend => "message.before_send",
            Self::MessageBeforeAutoReply => "message.before_auto_reply",
            Self::LiveStream => "live.stream",
            Self::MessageSettled => nexus_bus::broadcast_messages::MESSAGE_SETTLED_HOOK,
        }
    }

    pub fn default_timeout_ceiling_ms(self) -> u64 {
        match self {
            Self::SessionResolve => 200,
            Self::AuthClaims => 150,
            Self::SessionCredentials => 15_000,
            Self::ProxyRequest => 15_000,
            Self::ProxyResponse => 5_000,
            Self::SessionContext => 500,
            Self::LifecycleTransition => 250,
            Self::McpTools => 5_000,
            Self::McpHubControl => 5_000,
            Self::DataSaved | Self::MessageAccepted | Self::LiveStream | Self::MessageSettled => {
                10_000
            }
            Self::MessageBeforeSend | Self::MessageBeforeAutoReply => 8_000,
        }
    }

    /// The hooks this Nexus calls.
    pub fn for_hook(name: &str) -> Option<Self> {
        [
            Self::DataSaved,
            Self::MessageAccepted,
            Self::MessageBeforeSend,
            Self::MessageBeforeAutoReply,
            Self::LiveStream,
            Self::MessageSettled,
        ]
        .into_iter()
        .find(|hook| hook.as_str() == name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginTransportMode {
    #[default]
    Oneshot,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginFailMode {
    #[default]
    Open,
    Closed,
}

fn default_extension_order() -> i32 {
    100
}

/// Default request-body buffer limit for opting `proxy.request` hooks (8 MiB).
pub const DEFAULT_REQUEST_HOOK_MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// Hard ceiling on request-body buffering for `proxy.request` hooks (16 MiB).
pub const HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginExtensionPointBinding {
    pub point: ExtensionPointKind,
    pub rpc: String,
    #[serde(default)]
    pub transport: PluginTransportMode,
    #[serde(default = "default_extension_order")]
    pub order: i32,
    pub timeout_ms: u64,
    #[serde(default)]
    pub fail_mode: PluginFailMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_prefix: Option<String>,
    /// Opt-in flag allowing a `proxy.request` hook to inspect or replace the request body.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_body: bool,
    /// Optional per-binding body buffer ceiling in bytes (default 8 MiB, hard cap 16 MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_body_bytes: Option<usize>,
}

/// One hook a plugin listens to. Hooks stand in a list of their own, outside `provides`, and the
/// name stays text, so that a Nexus that does not know a hook can still read the manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginHookBinding {
    pub hook: String,
    pub rpc: String,
    #[serde(default)]
    pub transport: PluginTransportMode,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginLifecycleStateSpec {
    pub name: String,
    pub label: String,
    #[serde(default)]
    pub category: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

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
    pub on_upgrade: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_remove: Vec<String>,
}

/// Caller tier gate for a manifest-declared plugin CLI command or subcommand (Slice 8b).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginCommandTier {
    /// Any local or authenticated agent caller (default for read/inspection commands).
    #[default]
    Agent,
    /// Requires admin tier or local human operator.
    Admin,
    /// Requires verified local human operator (never an agent session).
    Operator,
}

impl PluginCommandTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Admin => "admin",
            Self::Operator => "operator",
        }
    }
}

/// One declared subcommand under a top-level plugin CLI command (`nexus <cmd> <sub>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginSubcommandSpec {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<PluginCommandTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<String>,
}

/// One top-level CLI command declared by a plugin manifest (`nexus <name> ...`, Slice 8b).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginCommandSpec {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub tier: PluginCommandTier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<PluginSubcommandSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginManifest {
    pub schema_version: u32,
    pub id: String,
    pub package: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub tier: PluginTier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli_subcommand: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<PluginCommandSpec>,
    pub binary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<String>,
    #[serde(default)]
    pub requires: PluginRequires,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<PluginDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<PluginStorageSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provides: Vec<PluginExtensionPointBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<PluginHookBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lifecycle_states: Vec<PluginLifecycleStateSpec>,
    #[serde(default)]
    pub lifecycle: PluginLifecycleHooks,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_protocol: Option<serde_json::Value>,
}

impl PluginManifest {
    /// Effective CLI commands declared by this manifest: returns `commands` when present,
    /// falling back to legacy single `cliSubcommand` for v1/legacy manifests.
    pub fn effective_commands(&self) -> Vec<PluginCommandSpec> {
        if !self.commands.is_empty() {
            return self.commands.clone();
        }
        if let Some(sub) = &self.cli_subcommand {
            let desc = self
                .summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("Commands provided by plugin '{}'", self.id));
            return vec![PluginCommandSpec {
                name: sub.clone(),
                description: desc,
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: Vec::new(),
            }];
        }
        Vec::new()
    }

    /// All unique top-level CLI command names declared by this manifest (`commands` plus legacy
    /// `cliSubcommand` if not already listed).
    pub fn declared_command_names(&self) -> Vec<String> {
        let mut names: Vec<String> = Vec::new();
        for cmd in &self.commands {
            if !names.iter().any(|n| n == &cmd.name) {
                names.push(cmd.name.clone());
            }
        }
        if let Some(sub) = &self.cli_subcommand {
            if !names.iter().any(|n| n == sub) {
                names.push(sub.clone());
            }
        }
        names
    }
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

/// Persisted failure state for a plugin whose desired `state` remains `Enabled` (preserving
/// fail-closed boot fencing across restarts), while actual boot/migration activation failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginFailureRecord {
    pub reason: String,
    pub phase: String,
    pub failed_at: i64,
    pub version: String,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<PluginFailureRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundled_manifest_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_warning: Option<PluginFailureRecord>,
    pub manifest: PluginManifest,
}

impl PluginRecord {
    /// True when the plugin's desired state is `Enabled` but its last activation/migration failed.
    pub fn is_failed(&self) -> bool {
        self.state == PluginState::Enabled && self.last_failure.is_some()
    }

    /// Truthful status label reflecting persisted failure state without discarding desired `Enabled`.
    pub fn effective_status_str(&self) -> &'static str {
        if self.is_failed() {
            "failed"
        } else {
            self.state.as_str()
        }
    }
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

pub(crate) fn save_registry(nexus_home: &Path, registry: &PluginRegistryFile) -> Result<(), ContractError> {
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
/// plugin in `$NEXUS_HOME/plugins/registry.json`, so CLI routing can emit an actionable message.
pub fn disabled_plugin_for_subcommand(nexus_home: &Path, subcommand: &str) -> Option<String> {
    let reg = load_registry(nexus_home).ok()?;
    reg.plugins.into_values().find_map(|rec| {
        if rec.state != PluginState::Enabled
            && rec
                .manifest
                .declared_command_names()
                .iter()
                .any(|name| name == subcommand)
        {
            Some(rec.id)
        } else {
            None
        }
    })
}

/// Return all `(plugin_id, display_label, command_spec)` entries for currently ENABLED plugins in
/// `$NEXUS_HOME/plugins/registry.json`, deterministically sorted by command name then plugin id.
pub fn enabled_plugin_commands(nexus_home: &Path) -> Vec<(String, String, PluginCommandSpec)> {
    let Ok(reg) = load_registry(nexus_home) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for rec in reg.plugins.into_values() {
        if rec.state != PluginState::Enabled {
            continue;
        }
        let label = rec
            .manifest
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(rec.id.as_str())
            .to_string();
        for cmd in rec.manifest.effective_commands() {
            out.push((rec.id.clone(), label.clone(), cmd));
        }
    }
    out.sort_by(|a, b| a.2.name.cmp(&b.2.name).then_with(|| a.0.cmp(&b.0)));
    out
}

fn is_valid_single_line_text(raw: &str, max_chars: usize) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && trimmed.chars().count() <= max_chars
        && !trimmed.chars().any(|c| c.is_control())
}

fn is_valid_permission_scope(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes.iter().all(|b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b':' | b'.' | b'_' | b'-')
    })
}

fn is_valid_plugin_id(id: &str) -> bool {
    is_valid_external_subcommand_name(id)
}

fn is_valid_sha256_hex(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn validate_relative_path(raw: &str) -> Result<PathBuf, ContractError> {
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

pub(crate) fn validate_state_dir_name(raw: &str) -> Result<String, ContractError> {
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

fn is_valid_lifecycle_state_name(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 48 || !bytes[0].is_ascii_lowercase() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

pub fn validate_manifest(manifest: &PluginManifest) -> Result<(), ContractError> {
    if manifest.schema_version != 1 && manifest.schema_version != 2 {
        return Err(err_invalid(format!(
            "unsupported plugin manifest schemaVersion {} (expected 1 or 2)",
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

    if let Some(display_name) = &manifest.display_name {
        if !is_valid_single_line_text(display_name, 64) {
            return Err(err_invalid(
                "plugin manifest displayName must be 1..=64 single-line printable chars",
            ));
        }
    }
    if let Some(summary) = &manifest.summary {
        if !is_valid_single_line_text(summary, 160) {
            return Err(err_invalid(
                "plugin manifest summary must be 1..=160 single-line printable chars",
            ));
        }
    }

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

    // Validate Slice 8b manifest-declared `commands` section.
    let mut seen_commands = std::collections::HashSet::new();
    for cmd in &manifest.commands {
        if !is_valid_external_subcommand_name(&cmd.name) {
            return Err(err_invalid(format!(
                "invalid manifest command '{}' (must match ^[a-z0-9][a-z0-9-]{{0,31}}$)",
                cmd.name
            )));
        }
        if is_builtin_subcommand(&cmd.name) {
            return Err(err_invalid(format!(
                "plugin command '{}' cannot shadow a built-in nexus subcommand",
                cmd.name
            )));
        }
        if !seen_commands.insert(cmd.name.as_str()) {
            return Err(err_invalid(format!(
                "duplicate command '{}' declared in plugin '{}' manifest",
                cmd.name, manifest.id
            )));
        }
        if !is_valid_single_line_text(&cmd.description, 160) {
            return Err(err_invalid(format!(
                "command '{}' description must be 1..=160 single-line printable chars",
                cmd.name
            )));
        }
        if let Some(perm) = &cmd.permission {
            if !is_valid_permission_scope(perm) {
                return Err(err_invalid(format!(
                    "command '{}' has invalid permission scope '{perm}'",
                    cmd.name
                )));
            }
        }
        let mut seen_subs = std::collections::HashSet::new();
        for sub in &cmd.subcommands {
            if !is_valid_external_subcommand_name(&sub.name) {
                return Err(err_invalid(format!(
                    "invalid subcommand '{}' under command '{}' (must match ^[a-z0-9][a-z0-9-]{{0,31}}$)",
                    sub.name, cmd.name
                )));
            }
            if !seen_subs.insert(sub.name.as_str()) {
                return Err(err_invalid(format!(
                    "duplicate subcommand '{}' under command '{}' in plugin '{}' manifest",
                    sub.name, cmd.name, manifest.id
                )));
            }
            if !is_valid_single_line_text(&sub.description, 160) {
                return Err(err_invalid(format!(
                    "subcommand '{} {}' description must be 1..=160 single-line printable chars",
                    cmd.name, sub.name
                )));
            }
            if let Some(perm) = &sub.permission {
                if !is_valid_permission_scope(perm) {
                    return Err(err_invalid(format!(
                        "subcommand '{} {}' has invalid permission scope '{perm}'",
                        cmd.name, sub.name
                    )));
                }
            }
        }
    }
    if !manifest.commands.is_empty() {
        if let Some(legacy_sub) = &manifest.cli_subcommand {
            if !seen_commands.contains(legacy_sub.as_str()) {
                return Err(err_invalid(format!(
                    "legacy cliSubcommand '{legacy_sub}' must match one of the names declared in manifest.commands"
                )));
            }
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

    // Validate v2 dependencies
    let mut seen_deps = std::collections::HashSet::new();
    for dep in &manifest.dependencies {
        if dep.plugin == manifest.id {
            return Err(err_invalid(format!(
                "plugin '{}' cannot depend on itself",
                manifest.id
            )));
        }
        if dep.plugin != "core" && !is_valid_plugin_id(&dep.plugin) {
            return Err(err_invalid(format!(
                "invalid dependency plugin id '{}'",
                dep.plugin
            )));
        }
        if !seen_deps.insert(dep.plugin.as_str()) {
            return Err(err_invalid(format!(
                "duplicate dependency '{}' in manifest",
                dep.plugin
            )));
        }
        if let Some(ref mv) = dep.min_version {
            semver::Version::parse(mv.trim()).map_err(|e| {
                err_invalid(format!(
                    "invalid minVersion '{mv}' for dependency '{}': {e}",
                    dep.plugin
                ))
            })?;
        }
    }

    // Validate v2 storage block
    if let Some(ref storage) = manifest.storage {
        nexus_store::validate_table_prefix_for_tier(
            &storage.prefix,
            manifest.tier.to_storage_tier(),
        )
        .map_err(|e| err_invalid(e.to_string()))?;

        for (table, spec) in &storage.tables {
            if !nexus_store::retention::is_safe_sql_ident(table)
                || !table.starts_with(&storage.prefix)
            {
                return Err(err_invalid(format!(
                    "storage table '{table}' must be a valid SQL identifier starting with prefix '{}'",
                    storage.prefix
                )));
            }
            if spec.retention == PluginTableRetentionMode::Days14 {
                let col = spec.timestamp_column.as_deref().ok_or_else(|| {
                    err_invalid(format!(
                        "storage table '{table}' declares 14d retention without timestampColumn"
                    ))
                })?;
                if !nexus_store::retention::is_safe_sql_ident(col) {
                    return Err(err_invalid(format!(
                        "storage table '{table}' has invalid timestampColumn '{col}'"
                    )));
                }
            }
        }

        let mut seen_owned = std::collections::HashSet::new();
        for owned in &storage.owned_files {
            if !ALLOWED_PLUGIN_OWNED_FILES.contains(&owned.file.as_str())
                || !is_owned_file_permitted(&manifest.id, manifest.tier, &owned.file)
            {
                return Err(err_invalid(format!(
                    "plugin '{}' (tier {:?}) is not permitted to own SQLite file '{}' (allowed files: {:?}; stream.db requires privileged plugin 'gateway')",
                    manifest.id, manifest.tier, owned.file, ALLOWED_PLUGIN_OWNED_FILES
                )));
            }
            if owned.format != "sqlite_wal" || owned.mode != "single_writer" {
                return Err(err_invalid(format!(
                    "ownedFile '{}' must declare format='sqlite_wal' and mode='single_writer'",
                    owned.file
                )));
            }
            if owned.purpose.trim().is_empty() {
                return Err(err_invalid(format!(
                    "ownedFile '{}' must declare a non-empty purpose",
                    owned.file
                )));
            }
            if !seen_owned.insert(owned.file.as_str()) {
                return Err(err_invalid(format!(
                    "duplicate ownedFile '{}' in manifest",
                    owned.file
                )));
            }
        }

        let mut seen_exports = std::collections::HashSet::new();
        for exp in &storage.exports {
            if !nexus_store::retention::is_safe_sql_ident(&exp.name)
                || !exp.name.starts_with(&storage.prefix)
            {
                return Err(err_invalid(format!(
                    "storage export '{}' must be a valid SQL identifier starting with prefix '{}'",
                    exp.name, storage.prefix
                )));
            }
            if exp.schema_version == 0 {
                return Err(err_invalid(format!(
                    "storage export '{}' must declare schemaVersion >= 1",
                    exp.name
                )));
            }
            if !seen_exports.insert(exp.name.as_str()) {
                return Err(err_invalid(format!(
                    "duplicate storage export '{}' in manifest",
                    exp.name
                )));
            }
        }

        for con in &storage.consumes {
            if !nexus_store::retention::is_safe_sql_ident(&con.name) {
                return Err(err_invalid(format!(
                    "storage consume '{}' is not a valid SQL identifier",
                    con.name
                )));
            }
            if con.plugin == manifest.id {
                return Err(err_invalid(format!(
                    "plugin '{}' does not need to declare storage.consumes for its own table '{}'",
                    manifest.id, con.name
                )));
            }
            if con.plugin == "core" {
                if !nexus_store::CORE_SHARED_READ_VIEWS.contains(&con.name.as_str()) {
                    return Err(err_invalid(format!(
                        "unknown core shared read view '{}' (allowed: {:?})",
                        con.name,
                        nexus_store::CORE_SHARED_READ_VIEWS
                    )));
                }
                if con.access != PluginStorageAccess::Read {
                    return Err(err_invalid(format!(
                        "core shared view '{}' only permits 'read' access",
                        con.name
                    )));
                }
            } else if !is_valid_plugin_id(&con.plugin) {
                return Err(err_invalid(format!(
                    "invalid storage.consumes producer plugin id '{}'",
                    con.plugin
                )));
            }
        }
    }

    // Validate v2 provides (extension points)
    for binding in &manifest.provides {
        if binding.rpc.trim().is_empty() || binding.rpc.len() > 128 {
            return Err(err_invalid(format!(
                "extension point '{}' must declare a non-empty rpc method name",
                binding.point.as_str()
            )));
        }
        if binding.timeout_ms == 0 {
            return Err(err_invalid(format!(
                "extension point '{}' timeoutMs must be > 0",
                binding.point.as_str()
            )));
        }
        if let Some(ref tp) = binding.tool_prefix {
            if binding.point != ExtensionPointKind::McpTools {
                return Err(err_invalid(format!(
                    "toolPrefix is only valid on 'mcp.tools' bindings, not '{}'",
                    binding.point.as_str()
                )));
            }
            if !nexus_store::retention::is_safe_sql_ident(tp) {
                return Err(err_invalid(format!(
                    "invalid mcp.tools toolPrefix '{tp}'"
                )));
            }
        }
        if binding.include_body || binding.max_body_bytes.is_some() {
            if binding.point != ExtensionPointKind::ProxyRequest {
                return Err(err_invalid(format!(
                    "includeBody and maxBodyBytes are only valid on 'proxy.request' bindings, not '{}'",
                    binding.point.as_str()
                )));
            }
            if manifest
                .capabilities
                .iter()
                .any(|cap| cap == ACCOUNTS_PROVIDER_CAPABILITY)
            {
                return Err(err_invalid(
                    "accounts.provider plugins must not request or mutate proxy request bodies",
                ));
            }
        }
        if let Some(limit) = binding.max_body_bytes {
            if limit == 0 || limit > HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES {
                return Err(err_invalid(format!(
                    "proxy.request maxBodyBytes ({limit}) must be between 1 and {HARD_CAP_REQUEST_HOOK_MAX_BODY_BYTES}"
                )));
            }
        }
    }

    let mut seen_hooks = std::collections::HashSet::new();
    for binding in &manifest.hooks {
        if ExtensionPointKind::for_hook(&binding.hook).is_none() {
            return Err(err_invalid(format!(
                "plugin '{}' needs the hook '{}', which Nexus {} does not have",
                manifest.id,
                binding.hook,
                env!("CARGO_PKG_VERSION")
            )));
        }
        if !seen_hooks.insert(binding.hook.as_str()) {
            return Err(err_invalid(format!(
                "plugin '{}' names the hook '{}' twice",
                manifest.id, binding.hook
            )));
        }
        if binding.rpc.trim().is_empty() || binding.rpc.len() > 128 || binding.timeout_ms == 0 {
            return Err(err_invalid(format!(
                "hook '{}' must declare an rpc method name and a timeoutMs above 0",
                binding.hook
            )));
        }
    }

    // Validate v2 custom lifecycle states
    let mut seen_states = std::collections::HashSet::new();
    for st in &manifest.lifecycle_states {
        if !is_valid_lifecycle_state_name(&st.name) {
            return Err(err_invalid(format!(
                "invalid custom lifecycle state name '{}' (must be lowercase [a-z0-9_], starting with a letter)",
                st.name
            )));
        }
        if RESERVED_CORE_LIFECYCLE_STATES.contains(&st.name.as_str()) {
            return Err(err_invalid(format!(
                "custom lifecycle state '{}' collides with a core lifecycle state",
                st.name
            )));
        }
        if st.label.trim().is_empty() {
            return Err(err_invalid(format!(
                "custom lifecycle state '{}' must declare a non-empty label",
                st.name
            )));
        }
        if !seen_states.insert(st.name.as_str()) {
            return Err(err_invalid(format!(
                "duplicate custom lifecycle state '{}' in manifest",
                st.name
            )));
        }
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

pub(crate) fn sha256_file(path: &Path) -> Result<String, ContractError> {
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

pub(crate) fn read_regular_file_bounded(path: &Path, max_bytes: u64) -> Result<Vec<u8>, ContractError> {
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

pub(crate) fn ensure_dir_0700(dir: &Path) -> Result<(), ContractError> {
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

pub(crate) fn atomic_write_0600(path: &Path, data: &[u8]) -> Result<(), ContractError> {
    atomic_write_mode(path, data, 0o600)
}

pub(crate) fn atomic_copy_verified_file(src: &Path, dst: &Path, expected_sha256: &str, executable: bool) -> Result<(), ContractError> {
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

/// Find the ID of the first enabled plugin declaring `capability`.
pub fn find_enabled_plugin_id_by_capability(nexus_home: &Path, capability: &str) -> Option<String> {
    let registry = load_registry(nexus_home).ok()?;
    registry
        .plugins
        .values()
        .find(|rec| {
            rec.state == PluginState::Enabled
                && rec.manifest.capabilities.iter().any(|c| c == capability)
        })
        .map(|rec| rec.id.clone())
}

/// Resolve the SHA-256-verified binary path of the first enabled plugin declaring `capability`.
/// Strictly confined inside `$NEXUS_HOME/plugins/<id>/` with symlink refusal.
pub fn find_enabled_plugin_binary_by_capability(
    nexus_home: &Path,
    capability: &str,
) -> Option<PathBuf> {
    let registry = load_registry(nexus_home).ok()?;
    let record = registry.plugins.values().find(|rec| {
        rec.state == PluginState::Enabled
            && rec.manifest.capabilities.iter().any(|c| c == capability)
    })?;
    let install_dir = Path::new(&record.install_dir);
    let expected_install = plugins_root(nexus_home).join(&record.id);
    if fs::symlink_metadata(install_dir).map_or(true, |m| m.file_type().is_symlink() || !m.is_dir())
    {
        return None;
    }
    let canon_install = fs::canonicalize(install_dir).ok()?;
    let canon_expected = fs::canonicalize(&expected_install).ok()?;
    if canon_install != canon_expected {
        return None;
    }
    let rel_bin = validate_relative_path(&record.manifest.binary).ok()?;
    let candidate = canon_install.join(&rel_bin);
    if fs::symlink_metadata(&candidate)
        .map_or(true, |m| m.file_type().is_symlink() || !m.file_type().is_file())
    {
        return None;
    }
    let canon_candidate = fs::canonicalize(&candidate).ok()?;
    if !canon_candidate.starts_with(&canon_install) {
        return None;
    }
    if let Some(expected_sha) = record.manifest.files.get(&record.manifest.binary) {
        let actual_sha = sha256_file(&canon_candidate).ok()?;
        if !actual_sha.eq_ignore_ascii_case(expected_sha) {
            return None;
        }
    }
    Some(canon_candidate)
}

/// Verified installed entrypoint for the enabled privileged `gateway.remote` plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayPluginEntrypoint {
    pub plugin_id: String,
    pub script_path: PathBuf,
    pub expected_sha256: String,
}

fn standalone_gateway_verify_counts(
) -> &'static std::sync::Mutex<std::collections::HashMap<PathBuf, usize>> {
    static COUNTS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<PathBuf, usize>>,
    > = std::sync::OnceLock::new();
    COUNTS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

#[doc(hidden)]
pub fn standalone_gateway_verify_count_for_home(nexus_home: &Path) -> usize {
    let key = fs::canonicalize(nexus_home).unwrap_or_else(|_| nexus_home.to_path_buf());
    standalone_gateway_verify_counts()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&key)
        .copied()
        .unwrap_or(0)
}

/// Resolve the canonical script path and manifest-pinned SHA-256 for the enabled privileged
/// `gateway.remote` plugin entrypoint so standalone Gateway bootstrap can be OS-verified before
/// `gateway.json` is written or when running outside `nexus-gateway.service`.
///
/// Only touches the plugin file hash when `peer_script` matches the installed entrypoint path.
pub fn find_enabled_gateway_plugin_entrypoint_for_script(
    nexus_home: &Path,
    peer_script: &Path,
) -> Option<GatewayPluginEntrypoint> {
    let key = fs::canonicalize(nexus_home).unwrap_or_else(|_| nexus_home.to_path_buf());
    *standalone_gateway_verify_counts()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .entry(key)
        .or_insert(0) += 1;

    let registry = load_registry(nexus_home).ok()?;
    let record = registry.plugins.values().find(|rec| {
        rec.state == PluginState::Enabled
            && rec.manifest.tier == PluginTier::Privileged
            && rec
                .manifest
                .capabilities
                .iter()
                .any(|c| c == "gateway.remote")
    })?;
    let install_dir = Path::new(&record.install_dir);
    let expected_install = plugins_root(nexus_home).join(&record.id);
    if fs::symlink_metadata(install_dir).map_or(true, |m| m.file_type().is_symlink() || !m.is_dir())
    {
        return None;
    }
    let canon_install = fs::canonicalize(install_dir).ok()?;
    let canon_expected = fs::canonicalize(&expected_install).ok()?;
    if canon_install != canon_expected {
        return None;
    }
    let rel_bin = validate_relative_path(&record.manifest.binary).ok()?;
    let candidate = canon_install.join(&rel_bin);
    if fs::symlink_metadata(&candidate)
        .map_or(true, |m| m.file_type().is_symlink() || !m.file_type().is_file())
    {
        return None;
    }
    let canon_candidate = fs::canonicalize(&candidate).ok()?;
    if !canon_candidate.starts_with(&canon_install) {
        return None;
    }
    let canon_peer = fs::canonicalize(peer_script).unwrap_or_else(|_| peer_script.to_path_buf());
    if canon_peer != canon_candidate {
        return None;
    }
    let expected_sha = record.manifest.files.get(&record.manifest.binary)?;
    if expected_sha.len() != 64 || !expected_sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let actual_sha = sha256_file(&canon_candidate).ok()?;
    if !actual_sha.eq_ignore_ascii_case(expected_sha) {
        return None;
    }
    Some(GatewayPluginEntrypoint {
        plugin_id: record.id.clone(),
        script_path: canon_candidate,
        expected_sha256: expected_sha.to_ascii_lowercase(),
    })
}

/// Capability-discovered runtime paths for the enabled `mcp.hub` plugin (T-1923 Slice 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpHubPluginInfo {
    pub plugin_id: String,
    pub state_dir: PathBuf,
    pub binary: Option<PathBuf>,
    pub discovery_path: PathBuf,
    pub ipc_socket_path: PathBuf,
    pub systemd_unit: String,
}

fn normalize_windows_mcp_hub_state_dir(state_dir: &Path) -> String {
    let mut normalized = state_dir.to_string_lossy().replace('/', "\\");
    while normalized.len() > 1 && normalized.ends_with('\\') && !normalized.ends_with(":\\") {
        normalized.pop();
    }
    normalized.to_ascii_lowercase()
}

fn mcp_hub_fnv_hash_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Pure platform contract matching `nexus-mcp-hub`: Unix uses `<state_dir>/hub.sock`,
/// Windows uses a stable local named pipe derived from `state_dir`.
pub fn mcp_hub_ipc_endpoint_path_for_platform(state_dir: &Path, windows: bool) -> PathBuf {
    if windows {
        let normalized = normalize_windows_mcp_hub_state_dir(state_dir);
        let key = mcp_hub_fnv_hash_64(normalized.as_bytes());
        return PathBuf::from(format!(r"\\.\pipe\nexus-mcp-hub-ipc-{key:016x}"));
    }
    state_dir.join("hub.sock")
}

/// Resolve the currently enabled plugin declaring the `"mcp.hub"` capability, including its
/// validated `stateDir`, SHA-256-verified binary path, `hub.json`, and plugin IPC endpoint.
/// Returns `None` if no enabled `mcp.hub` plugin is registered in `$NEXUS_HOME/plugins/registry.json`.
pub fn find_enabled_mcp_hub_plugin(nexus_home: &Path) -> Option<McpHubPluginInfo> {
    let registry = load_registry(nexus_home).ok()?;
    let record = registry.plugins.values().find(|rec| {
        rec.state == PluginState::Enabled
            && rec
                .manifest
                .capabilities
                .iter()
                .any(|c| c == MCP_HUB_CAPABILITY)
    })?;
    let state_dir_name = if !record.state_dir.is_empty() {
        record.state_dir.as_str()
    } else {
        record.manifest.state_dir.as_deref().unwrap_or(&record.id)
    };
    validate_state_dir_name(state_dir_name).ok()?;
    let state_dir = nexus_home.join(state_dir_name);
    let binary = find_enabled_plugin_binary_by_capability(nexus_home, MCP_HUB_CAPABILITY);
    let discovery_path = state_dir.join(nexus_common::MCP_HUB_DISCOVERY_FILE);
    let ipc_socket_path = mcp_hub_ipc_endpoint_path_for_platform(&state_dir, cfg!(windows));
    let systemd_unit = format!("nexus-{}.service", record.id);
    Some(McpHubPluginInfo {
        plugin_id: record.id.clone(),
        state_dir,
        binary,
        discovery_path,
        ipc_socket_path,
        systemd_unit,
    })
}

/// True when `name` matches a reserved Nexus MCP Hub / bus server name derived from Core bus
/// names plus the registered `"mcp.hub"` capability plugin's `id` and `cliSubcommand`.
pub fn is_hub_reserved_server_name(nexus_home: Option<&Path>, name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    if matches!(lower.as_str(), "nexus-bus" | "nexus_bus" | "nexus-hub" | "nexus_hub") {
        return true;
    }
    let mut dynamic_ids: Vec<String> = Vec::new();
    if let Some(home) = nexus_home {
        if let Ok(registry) = load_registry(home) {
            for rec in registry.plugins.values() {
                if rec
                    .manifest
                    .capabilities
                    .iter()
                    .any(|c| c == MCP_HUB_CAPABILITY)
                {
                    dynamic_ids.push(rec.id.to_ascii_lowercase());
                    if let Some(sub) = rec.manifest.cli_subcommand.as_deref() {
                        dynamic_ids.push(sub.to_ascii_lowercase());
                    }
                }
            }
        }
    }
    if dynamic_ids.is_empty() {
        dynamic_ids.push("mcp-hub".to_string());
    }
    for id in dynamic_ids {
        let underscored = id.replace('-', "_");
        if lower == id
            || lower == underscored
            || lower == format!("nexus-{id}")
            || lower == format!("nexus_{underscored}")
        {
            return true;
        }
    }
    false
}

/// MCP tool wire prefix registered by the memory plugin (`memory__search`, `memory__get`, ...).
pub const MEMORY_MCP_TOOL_PREFIX: &str = "memory__";

/// True when `manifest` registers the `memory__` MCP tool family through the `mcp.tools`
/// extension point (T-1923 Slice 2 conditional legacy service retirement).
pub fn manifest_provides_memory_mcp_tools(manifest: &PluginManifest) -> bool {
    manifest.provides.iter().any(|b| {
        b.point == ExtensionPointKind::McpTools
            && b.tool_prefix.as_deref() == Some(MEMORY_MCP_TOOL_PREFIX)
    })
}

/// True ONLY when an installed plugin declaring `mcp.tools` with `toolPrefix: "memory__"` is
/// `state == Enabled` in `registry.json` AND (when it declares `storage` + `onEnable`) has its
/// durable `plugin.migration.completed.<plugin_id>` marker persisted in `nexus.db`.
///
/// Fails closed (`false`) if `registry.json` or `nexus.db` cannot be read so the legacy
/// `nexus-pact-memory-mcp.service` is NEVER retired prematurely while the plugin is disabled or
/// unmigrated.
pub fn is_memory_mcp_plugin_enabled_and_migrated(nexus_home: &Path) -> bool {
    let Ok(registry) = load_registry(nexus_home) else {
        return false;
    };
    let db_path = nexus_home.join("nexus.db");
    registry.plugins.values().any(|rec| {
        if rec.state != PluginState::Enabled || !manifest_provides_memory_mcp_tools(&rec.manifest) {
            return false;
        }
        if rec.manifest.storage.is_some() && !rec.manifest.lifecycle.on_enable.is_empty() {
            matches!(
                nexus_store::plugin_db::read_plugin_migration_completed_sync(&db_path, &rec.id),
                Ok(Some(_))
            )
        } else {
            true
        }
    })
}

/// Resolve the directory containing the pinned `operator.pub` key: prefers the enabled
/// `identities.carrier` plugin's validated `stateDir`, falling back to `<nexus_home>/identities`
/// for pre-plugin installs.
pub fn operator_public_key_dir(nexus_home: &Path) -> PathBuf {
    if let Ok(registry) = load_registry(nexus_home) {
        if let Some(record) = registry.plugins.values().find(|rec| {
            rec.state == PluginState::Enabled
                && rec
                    .manifest
                    .capabilities
                    .iter()
                    .any(|cap| cap == IDENTITIES_CARRIER_CAPABILITY)
        }) {
            let state_dir = if !record.state_dir.is_empty() {
                Some(record.state_dir.as_str())
            } else {
                record.manifest.state_dir.as_deref()
            };
            if let Some(dir_name) = state_dir.filter(|s| validate_state_dir_name(s).is_ok()) {
                return nexus_home.join(dir_name);
            }
        }
    }
    nexus_home.join("identities")
}

/// Resolve the active Gateway discovery file path for `nexus_home`.
///
/// Centralized inside `plugin_registry` so core CLI/daemon modules never
/// hardcode the Gateway discovery filename directly. Prefers an enabled
/// `gateway.http` capability plugin's declared `stateDir` when registered,
/// falling back to `<nexus_home>/gateway.json` for pre-plugin installs.
pub fn gateway_discovery_path(nexus_home: &Path) -> PathBuf {
    if let Ok(registry) = load_registry(nexus_home) {
        if let Some(record) = registry.plugins.values().find(|rec| {
            rec.state == PluginState::Enabled
                && rec
                    .manifest
                    .capabilities
                    .iter()
                    .any(|cap| cap == "gateway.http")
        }) {
            let state_dir = if !record.state_dir.is_empty() {
                record.state_dir.as_str()
            } else {
                record.manifest.state_dir.as_deref().unwrap_or(&record.id)
            };
            if validate_state_dir_name(state_dir).is_ok() {
                let candidate = nexus_home.join(state_dir).join("gateway.json");
                if fs::symlink_metadata(&candidate).is_ok_and(|m| m.file_type().is_file()) {
                    return candidate;
                }
            }
        }
    }
    nexus_home.join("gateway.json")
}

/// Resolve the legacy pre-T-1868 Gateway SQLite file path for read-only `.70 -> .71` migration
/// export (`NEXUS_LEGACY_GATEWAY_DB` override for tests/rehearsals, else `<nexus_home>/gateway.db`).
/// Centralized inside `plugin_registry` so core daemon handlers never hardcode legacy filenames.
pub fn legacy_gateway_store_path(nexus_home: &Path) -> PathBuf {
    if let Ok(raw) = std::env::var("NEXUS_LEGACY_GATEWAY_DB") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    nexus_home.join("gateway.db")
}

/// Resolution outcome for a repo-checkout Gateway launcher fallback.
pub enum GatewayCheckoutLauncher {
    Found(PathBuf),
    MissingScript(PathBuf),
    NotInCheckout,
}

/// Resolve a repo-checkout Gateway launcher script from `current_exe` when running
/// from a local source build (`core/target/...`), keeping plugin entrypoint naming
/// centralized inside `plugin_registry`.
pub fn resolve_gateway_checkout_launcher(current_exe: Option<&Path>) -> GatewayCheckoutLauncher {
    let Some(current_exe) = current_exe else {
        return GatewayCheckoutLauncher::NotInCheckout;
    };
    let mut missing_candidate = None;
    let candidates = [
        Some(current_exe.to_path_buf()),
        fs::canonicalize(current_exe).ok(),
    ];
    for exe in candidates.into_iter().flatten() {
        for ancestor in exe.ancestors() {
            if ancestor.file_name() == Some(std::ffi::OsStr::new("target"))
                && ancestor
                    .parent()
                    .is_some_and(|parent| parent.file_name() == Some(std::ffi::OsStr::new("core")))
            {
                if let Some(repo_root) = ancestor.parent().and_then(Path::parent) {
                    let script = repo_root.join("gateway/scripts/nexus-gateway.mjs");
                    if script.is_file() {
                        let resolved = if script.is_absolute() {
                            script
                        } else {
                            std::env::current_dir()
                                .map(|cwd| cwd.join(&script))
                                .unwrap_or(script)
                        };
                        return GatewayCheckoutLauncher::Found(resolved);
                    }
                    let resolved = if script.is_absolute() {
                        script
                    } else {
                        std::env::current_dir()
                            .map(|cwd| cwd.join(&script))
                            .unwrap_or(script)
                    };
                    missing_candidate.get_or_insert(resolved);
                }
            }
        }
    }
    match missing_candidate {
        Some(script) => GatewayCheckoutLauncher::MissingScript(script),
        None => GatewayCheckoutLauncher::NotInCheckout,
    }
}

/// Resolve loopback Gateway host & port from `$NEXUS_GATEWAY_URL` or `$NEXUS_HOME/gateway.json`.
pub fn resolve_loopback_gateway_addr(nexus_home: &Path) -> Result<(String, u16), ContractError> {
    if let Ok(raw) = std::env::var("NEXUS_GATEWAY_URL") {
        if !raw.trim().is_empty() {
            return parse_loopback_url(raw.trim());
        }
    }
    let gw_file = gateway_discovery_path(nexus_home);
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

pub(crate) fn unpack_local_source_to_staging(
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

/// Verify storage ownership (prefix overlap, `ownedFiles`, `stateDir`) against EVERY installed
/// plugin — including disabled installs — so two installs can never claim or purge each other's
/// tables, owned files, or state directory.
pub(crate) fn check_storage_ownership_conflicts(
    registry: &PluginRegistryFile,
    candidate: &PluginManifest,
) -> Result<(), ContractError> {
    let cand_prefix = candidate.storage.as_ref().map(|s| s.prefix.as_str());
    let cand_owned: std::collections::HashSet<&str> = candidate
        .storage
        .as_ref()
        .map(|s| s.owned_files.iter().map(|f| f.file.as_str()).collect())
        .unwrap_or_default();
    let cand_state_dir = candidate
        .state_dir
        .as_deref()
        .unwrap_or(candidate.id.as_str());

    for (other_id, rec) in &registry.plugins {
        if other_id == &candidate.id {
            continue;
        }
        if let (Some(p_a), Some(p_b)) = (
            cand_prefix,
            rec.manifest.storage.as_ref().map(|s| s.prefix.as_str()),
        ) {
            if p_a == p_b || p_a.starts_with(p_b) || p_b.starts_with(p_a) {
                return Err(err_conflict(format!(
                    "plugin '{}' storage prefix '{}' conflicts with installed plugin '{}' prefix '{}'",
                    candidate.id, p_a, other_id, p_b
                )));
            }
        }
        if let Some(other_storage) = rec.manifest.storage.as_ref() {
            for f in &other_storage.owned_files {
                if cand_owned.contains(f.file.as_str()) {
                    return Err(err_conflict(format!(
                        "plugin '{}' ownedFile '{}' is already owned by plugin '{}'",
                        candidate.id, f.file, other_id
                    )));
                }
            }
        }
        if rec.state_dir == cand_state_dir {
            return Err(err_conflict(format!(
                "plugin '{}' stateDir '{}' is already owned by installed plugin '{}'",
                candidate.id, cand_state_dir, other_id
            )));
        }
    }
    check_command_collisions(registry, candidate)?;
    Ok(())
}

/// Refuse any CLI command collision between `candidate` and core built-ins OR any other
/// installed plugin (enabled or disabled) at install, enable, and upgrade time (Slice 8b).
pub(crate) fn check_command_collisions(
    registry: &PluginRegistryFile,
    candidate: &PluginManifest,
) -> Result<(), ContractError> {
    let cand_cmds = candidate.declared_command_names();
    if cand_cmds.is_empty() {
        return Ok(());
    }
    for cmd_name in &cand_cmds {
        if is_builtin_subcommand(cmd_name) {
            return Err(err_conflict(format!(
                "plugin '{}' command '{}' collides with a core built-in nexus command",
                candidate.id, cmd_name
            )));
        }
    }
    for (other_id, rec) in &registry.plugins {
        if other_id == &candidate.id {
            continue;
        }
        let other_cmds = rec.manifest.declared_command_names();
        for cmd_name in &cand_cmds {
            if other_cmds.iter().any(|c| c == cmd_name) {
                return Err(err_conflict(format!(
                    "plugin '{}' command '{}' collides with {} plugin '{}'",
                    candidate.id,
                    cmd_name,
                    rec.state.as_str(),
                    other_id
                )));
            }
        }
    }
    Ok(())
}

/// Activate verified `$NEXUS_HOME/bin/nexus-<cmd>` shims for every CLI command declared by
/// `manifest` (returning the first shim path if any commands are declared). Always verifies
/// the staged binary SHA-256 even when no CLI commands are declared.
pub(crate) fn activate_declared_command_shims(
    nexus_home: &Path,
    manifest: &PluginManifest,
    staged_binary: &Path,
    expected_digest: &str,
) -> Result<Option<PathBuf>, ContractError> {
    let cmds = manifest.declared_command_names();
    if cmds.is_empty() {
        let actual = sha256_file(staged_binary)?;
        if !actual.eq_ignore_ascii_case(expected_digest) {
            return Err(err_invalid(format!(
                "staged plugin binary SHA-256 mismatch for '{}'",
                manifest.id
            )));
        }
        return Ok(None);
    }
    let bin_dir = nexus_home.join("bin");
    ensure_dir_0700(&bin_dir)?;
    let mut created: Vec<PathBuf> = Vec::with_capacity(cmds.len());
    for cmd in &cmds {
        let dst = bin_dir.join(format!("nexus-{cmd}"));
        if let Err(err) = atomic_copy_verified_file(staged_binary, &dst, expected_digest, true) {
            for prev in &created {
                let _ = fs::remove_file(prev);
            }
            return Err(err);
        }
        created.push(dst);
    }
    Ok(created.into_iter().next())
}

/// Remove every activated `$NEXUS_HOME/bin/nexus-<cmd>` shim owned by `record` on disable/rollback.
pub(crate) fn remove_declared_command_shims(nexus_home: &Path, record: &PluginRecord) {
    if let Some(ref activated) = record.activated_binary {
        let _ = fs::remove_file(activated);
    }
    let bin_dir = nexus_home.join("bin");
    for cmd in record.manifest.declared_command_names() {
        let _ = fs::remove_file(bin_dir.join(format!("nexus-{cmd}")));
    }
}

/// Remove any old `$NEXUS_HOME/bin/nexus-<cmd>` shim that is no longer declared by `new_manifest`.
pub(crate) fn remove_stale_command_shims_after_upgrade(
    nexus_home: &Path,
    old_record: &PluginRecord,
    new_manifest: &PluginManifest,
) {
    let new_cmds: std::collections::HashSet<String> =
        new_manifest.declared_command_names().into_iter().collect();
    let bin_dir = nexus_home.join("bin");
    for old_cmd in old_record.manifest.declared_command_names() {
        if !new_cmds.contains(&old_cmd) {
            let _ = fs::remove_file(bin_dir.join(format!("nexus-{old_cmd}")));
        }
    }
    if let Some(ref old_act) = old_record.activated_binary {
        let keep = new_cmds
            .iter()
            .any(|c| bin_dir.join(format!("nexus-{c}")) == Path::new(old_act));
        if !keep {
            let _ = fs::remove_file(old_act);
        }
    }
}

pub(crate) fn check_enable_conflicts(
    registry: &PluginRegistryFile,
    candidate: &PluginManifest,
) -> Result<(), ContractError> {
    check_storage_ownership_conflicts(registry, candidate)?;
    let wants_accounts_provider = candidate
        .capabilities
        .iter()
        .any(|c| c == ACCOUNTS_PROVIDER_CAPABILITY);
    let cand_states: std::collections::HashSet<&str> = candidate
        .lifecycle_states
        .iter()
        .map(|s| s.name.as_str())
        .collect();

    for (other_id, rec) in &registry.plugins {
        if other_id == &candidate.id {
            continue;
        }

        if rec.state != PluginState::Enabled {
            continue;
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
        for st in &rec.manifest.lifecycle_states {
            if cand_states.contains(st.name.as_str()) {
                return Err(err_conflict(format!(
                    "enabled plugin '{}' already registers custom lifecycle state '{}'",
                    other_id, st.name
                )));
            }
        }
    }
    Ok(())
}

const LIFECYCLE_HOOK_BASE_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "NEXUS_GATEWAY_URL",
    "TERM",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "NEXUS_ACCOUNTS_SANDBOX_KEY_B64",
    "NEXUS_ACCOUNTS_HOST_HOME",
    "NEXUS_ACCOUNTS_CLAUDE_BIN",
    "NEXUS_LEGACY_GATEWAY_DB",
];

fn lifecycle_hook_env_entries(
    source_env: &[(String, String)],
    windows: bool,
    nexus_home: &Path,
    nexus_bin: &Path,
    extra_env: &[(&str, &str)],
) -> Vec<(String, String)> {
    let mut out = Vec::new();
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
    for key in LIFECYCLE_HOOK_BASE_ENV_ALLOWLIST {
        if let Some(val) = find_var(key) {
            out.push(((*key).to_string(), val.to_string()));
        }
    }
    if windows {
        for key in crate::daemon::plugin_runtime::WINDOWS_PLUGIN_ENV_ALLOWLIST {
            if let Some(val) = find_var(key) {
                out.push(((*key).to_string(), val.to_string()));
            }
        }
    }
    if !out.iter().any(|(k, _)| k == "NEXUS_ACCOUNTS_CLAUDE_BIN") {
        if let Some(claude_bin) =
            crate::daemon::account_login::resolved_claude_bin_for_env(source_env, windows)
        {
            out.push(("NEXUS_ACCOUNTS_CLAUDE_BIN".to_string(), claude_bin));
        }
    }
    out.push((
        "NEXUS_HOME".to_string(),
        nexus_home.to_string_lossy().into_owned(),
    ));
    out.push((
        "NEXUS_BIN".to_string(),
        nexus_bin.to_string_lossy().into_owned(),
    ));
    for (k, v) in extra_env {
        out.push(((*k).to_string(), (*v).to_string()));
    }
    out
}

pub(crate) fn run_lifecycle_hook_with_env<G>(
    binary: &Path,
    hook_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
    extra_args: &[&str],
    extra_env: &[(&str, &str)],
    on_spawn: impl FnOnce(u32) -> G,
) -> Result<(), ContractError> {
    if hook_args.is_empty() {
        return Ok(());
    }
    let is_js_script = binary
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| matches!(e.to_ascii_lowercase().as_str(), "mjs" | "cjs" | "js"))
        || crate::gateway_lifecycle::is_node_launcher(binary);
    let mut cmd = if is_js_script {
        let node = crate::gateway_lifecycle::resolve_node_for_launcher(binary)
            .map_err(|e| err_internal(format!("resolve node for lifecycle hook {}: {e}", binary.display())))?;
        let mut c = Command::new(node);
        c.arg(binary);
        c
    } else {
        Command::new(binary)
    };
    cmd.args(hook_args).args(extra_args);
    cmd.env_clear();
    let source_env: Vec<(String, String)> = std::env::vars().collect();
    for (k, v) in
        lifecycle_hook_env_entries(&source_env, cfg!(windows), nexus_home, nexus_bin, extra_env)
    {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = cmd.spawn().map_err(|e| err_internal(format!("spawn plugin hook: {e}")))?;
    let _registration = on_spawn(child.id());
    let output = child.wait_with_output().map_err(|e| {
        err_internal(format!(
            "failed to invoke plugin lifecycle hook {} {:?}: {e}",
            binary.display(),
            hook_args
        ))
    })?;
    if !output.status.success() {
        let code = output.status.code().unwrap_or(1);
        let raw_detail = {
            let err_txt = String::from_utf8_lossy(&output.stderr);
            let trimmed = err_txt.trim();
            if !trimmed.is_empty() {
                trimmed.to_string()
            } else {
                String::from_utf8_lossy(&output.stdout).trim().to_string()
            }
        };
        let detail = scrub_hook_failure_detail(&raw_detail, extra_env);
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = "plugin.lifecycle.hook_failed",
            binary = %binary.display(),
            args = ?hook_args,
            status = code,
            detail = %detail,
            "plugin lifecycle hook exited non-zero"
        );
        let msg = if detail.is_empty() {
            format!("plugin lifecycle hook {:?} exited with status {}", hook_args, code)
        } else {
            format!(
                "plugin lifecycle hook {:?} exited with status {}: {}",
                hook_args, code, detail
            )
        };
        return Err(err_invalid(msg));
    }
    Ok(())
}

/// Scrub plugin tokens, auth headers, sandbox keys, and credential material from captured
/// lifecycle hook output before it enters structured logs or `ContractError` messages.
fn scrub_hook_failure_detail(raw: &str, extra_env: &[(&str, &str)]) -> String {
    let mut scrubbed = raw.to_string();
    // 1. Exact redaction of any sensitive value supplied in `extra_env` (e.g. NEXUS_PLUGIN_DB_TOKEN)
    //    or forwarded sandbox vault key env.
    for (k, v) in extra_env {
        if v.is_empty() {
            continue;
        }
        let upper = k.to_ascii_uppercase();
        if upper.contains("TOKEN")
            || upper.contains("SECRET")
            || upper.contains("KEY")
            || upper.contains("PASS")
            || upper.contains("AUTH")
            || upper.contains("CRED")
            || upper.contains("COOKIE")
        {
            scrubbed = scrubbed.replace(v, "[REDACTED]");
        }
    }
    if let Ok(sandbox_key) = std::env::var("NEXUS_ACCOUNTS_SANDBOX_KEY_B64") {
        let trimmed = sandbox_key.trim();
        if !trimmed.is_empty() {
            scrubbed = scrubbed.replace(trimmed, "[REDACTED]");
        }
    }
    // 2. Pattern-based redaction of Bearer/Basic auth, API/OAuth/plugin tokens, JWTs, and
    //    sensitive key=value / header assignments (including JSON quoted `"key":"value"`).
    scrubbed = nexus_common::event_catalog::scrub_secrets(&scrubbed);
    scrubbed = scrub_json_quoted_secrets(&scrubbed);

    let compact: String = scrubbed
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    if compact.chars().count() > 512 {
        let mut s: String = compact.chars().take(512).collect();
        s.push_str("...");
        s
    } else {
        compact
    }
}

fn scrub_json_quoted_secrets(input: &str) -> String {
    const SENSITIVE_FIELDS: &[&str] = &[
        "pluginToken",
        "token",
        "accessToken",
        "access_token",
        "refreshToken",
        "refresh_token",
        "apiKey",
        "api_key",
        "secret",
        "password",
        "authorization",
        "cookie",
        "credential",
        "masterKey",
        "master_key",
        "privateKey",
        "private_key",
    ];
    let mut text = input.to_string();
    for field in SENSITIVE_FIELDS {
        let needle = format!("\"{}\"", field.to_ascii_lowercase());
        let mut out = String::with_capacity(text.len());
        let lower = text.to_ascii_lowercase();
        let mut offset = 0usize;
        while let Some(rel) = lower[offset..].find(&needle) {
            let pos = offset + rel;
            let after_key = pos + needle.len();
            let tail = &text[after_key..];
            let trimmed_ws = tail.trim_start();
            let ws_len = tail.len() - trimmed_ws.len();
            if let Some(after_colon) = trimmed_ws.strip_prefix(':') {
                let val_ws = after_colon.trim_start();
                let val_ws_len = after_colon.len() - val_ws.len();
                if let Some(quoted) = val_ws.strip_prefix('"') {
                    // Find closing unescaped quote.
                    let mut escaped = false;
                    let mut end_idx = None;
                    for (i, ch) in quoted.char_indices() {
                        if escaped {
                            escaped = false;
                            continue;
                        }
                        if ch == '\\' {
                            escaped = true;
                        } else if ch == '"' {
                            end_idx = Some(i);
                            break;
                        }
                    }
                    if let Some(end) = end_idx {
                        let prefix_end = after_key + ws_len + 1 + val_ws_len + 1;
                        out.push_str(&text[offset..prefix_end]);
                        out.push_str("[REDACTED]");
                        offset = prefix_end + end;
                        continue;
                    }
                }
            }
            out.push_str(&text[offset..after_key]);
            offset = after_key;
        }
        out.push_str(&text[offset..]);
        text = out;
    }
    text
}

fn run_lifecycle_hook(
    binary: &Path,
    hook_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
    extra_args: &[&str],
) -> Result<(), ContractError> {
    run_lifecycle_hook_with_env(binary, hook_args, nexus_home, nexus_bin, extra_args, &[], |_| ())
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
        // Always reserve storage ownership (prefix, ownedFiles, stateDir) even on disabled installs!
        check_storage_ownership_conflicts(&registry, &manifest)?;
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
            last_failure: None,
            origin: Some(PLUGIN_ORIGIN_USER.to_string()),
            origin_note: None,
            bundled_manifest_digest: None,
            refresh_warning: None,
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

    let activated_path = activate_declared_command_shims(
        nexus_home,
        &record.manifest,
        &staged_binary,
        expected_digest,
    )?;

    let prev_state = record.state;
    let prev_failure = record.last_failure.clone();
    let mut updated = record.clone();
    updated.state = PluginState::Enabled;
    updated.activated_binary = activated_path
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned());
    updated.last_failure = None;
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
            // Roll back cleanly: remove activated command shims and restore previous state.
            // Never flip an already-Enabled plugin to Disabled/Installed (preserves fail-closed fence).
            remove_declared_command_shims(nexus_home, &updated);
            updated.state = prev_state;
            updated.activated_binary = None;
            updated.last_failure = if prev_state == PluginState::Enabled {
                Some(PluginFailureRecord {
                    reason: hook_err.message.clone(),
                    phase: "enable".to_string(),
                    failed_at: now(),
                    version: updated.manifest.version.clone(),
                })
            } else {
                prev_failure
            };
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

    remove_declared_command_shims(nexus_home, &record);

    record.state = PluginState::Disabled;
    record.activated_binary = None;
    record.last_failure = None;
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

const MAX_BUNDLED_PLUGINS: usize = 16;

fn resolve_bundled_plugins_root(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(dir) = explicit {
        return Some(dir.to_path_buf());
    }
    if let Ok(raw) = std::env::var("NEXUS_BUNDLED_PLUGINS_DIR") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let exe = std::env::current_exe().ok()?;
    let canonical = fs::canonicalize(&exe).unwrap_or(exe);
    let runtime_root = canonical.parent()?.parent()?;
    Some(runtime_root.join("plugins"))
}

fn load_or_synthesize_bundled_manifest(entry_dir: &Path) -> Result<Option<PluginManifest>, ContractError> {
    let manifest_path = entry_dir.join(PLUGIN_MANIFEST_FILENAME);
    if let Ok(meta) = fs::symlink_metadata(&manifest_path) {
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(err_invalid(format!(
                "bundled plugin manifest {} must be a regular non-symlink file",
                manifest_path.display()
            )));
        }
        let bytes = read_regular_file_bounded(&manifest_path, MAX_MANIFEST_BYTES)?;
        let manifest: PluginManifest = serde_json::from_slice(&bytes).map_err(|e| {
            err_invalid(format!(
                "invalid bundled {}: {e}",
                manifest_path.display()
            ))
        })?;
        validate_manifest(&manifest)?;
        return Ok(Some(manifest));
    }

    // Release runtime bundles place `runtime/plugins/accounts/bin/nexus-accounts` directly
    // alongside `runtime/bin/nexus`. Synthesize its canonical manifest with exact SHA-256 pin.
    let accounts_bin = entry_dir.join("bin").join("nexus-accounts");
    if let Ok(meta) = fs::symlink_metadata(&accounts_bin) {
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(err_invalid(format!(
                "bundled plugin binary {} must be a regular non-symlink file",
                accounts_bin.display()
            )));
        }
        let digest = sha256_file(&accounts_bin)?;
        let mut files = BTreeMap::new();
        files.insert("bin/nexus-accounts".to_string(), digest);
        let manifest = PluginManifest {
            schema_version: 1,
            id: "accounts".to_string(),
            package: "nexus-accounts".to_string(),
            version: "0.1.0".to_string(),
            display_name: Some("Accounts".to_string()),
            summary: Some("Harness subscription accounts and usage".to_string()),
            tier: PluginTier::Standard,
            cli_subcommand: Some("accounts".to_string()),
            commands: Vec::new(),
            binary: "bin/nexus-accounts".to_string(),
            state_dir: Some("accounts".to_string()),
            requires: PluginRequires {
                gateway_permissions: Some(GatewayPermissionsRequirement {
                    module: "t1234".to_string(),
                    min_version: 1,
                }),
                min_nexus_version: Some("8.3.28".to_string()),
            },
            dependencies: Vec::new(),
            storage: None,
            provides: Vec::new(),
            hooks: vec![],
            lifecycle_states: Vec::new(),
            lifecycle: PluginLifecycleHooks {
                on_enable: vec!["onboard".to_string()],
                on_disable: vec!["on-disable".to_string()],
                on_upgrade: Vec::new(),
                on_remove: vec!["on-remove".to_string()],
            },
            capabilities: vec![
                ACCOUNTS_PROVIDER_CAPABILITY.to_string(),
                "account_bindings".to_string(),
                "telemetry.account_ref".to_string(),
            ],
            files,
            provider_protocol: Some(serde_json::json!({
                "accountsV1": {
                    "command": ["provider-rpc"]
                }
            })),
        };
        validate_manifest(&manifest)?;
        return Ok(Some(manifest));
    }

    Ok(None)
}

/// Auto-register bundled plugins shipped alongside the Nexus runtime into `$NEXUS_HOME/plugins`
/// and `$NEXUS_HOME/plugins/registry.json` on fresh homes (`T-1705`).
///
/// Idempotent and non-destructive: never overwrites an existing plugin entry, never re-enables
/// a plugin an operator explicitly disabled, and skips if a conflicting capability provider
/// (e.g. an operator-installed `accounts.provider`) is already enabled. Set
/// `NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER=0` to opt out.
pub fn ensure_bundled_plugins_registered(
    nexus_home: &Path,
    bundled_plugins_root: Option<&Path>,
) -> Result<Vec<String>, ContractError> {
    if std::env::var("NEXUS_BUNDLED_PLUGINS_AUTO_REGISTER")
        .ok()
        .as_deref()
        == Some("0")
    {
        return Ok(Vec::new());
    }
    let mut registered = Vec::new();
    // Auto-register (or refresh when enabled and upgraded) the installed Gateway package
    // (`<runtime>/gateway`, `NEXUS_GATEWAY_PACKAGE_DIR`, or resolved `nexus-gateway`) on
    // real daemon boot (when `bundled_plugins_root` is None) OR when `NEXUS_GATEWAY_PACKAGE_DIR`
    // is explicitly set.
    let explicit_gw_env = std::env::var("NEXUS_GATEWAY_PACKAGE_DIR")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    if bundled_plugins_root.is_none() || explicit_gw_env {
        if let Some(gw_id) = ensure_installed_gateway_plugin_registered(nexus_home)? {
            registered.push(gw_id);
        }
    }
    let Some(root) = resolve_bundled_plugins_root(bundled_plugins_root) else {
        return Ok(registered);
    };
    let root_meta = match fs::symlink_metadata(&root) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(registered),
        Err(e) => {
            return Err(err_internal(format!(
                "cannot inspect bundled plugins dir {}: {e}",
                root.display()
            )));
        }
    };
    if root_meta.file_type().is_symlink() || !root_meta.file_type().is_dir() {
        return Err(err_invalid(format!(
            "bundled plugins dir {} must be a regular non-symlink directory",
            root.display()
        )));
    }

    let mut subdirs: Vec<PathBuf> = Vec::new();
    let entries = fs::read_dir(&root).map_err(|e| {
        err_internal(format!(
            "cannot read bundled plugins dir {}: {e}",
            root.display()
        ))
    })?;
    for entry in entries.flatten().take(MAX_BUNDLED_PLUGINS) {
        let p = entry.path();
        if let Ok(meta) = fs::symlink_metadata(&p) {
            if !meta.file_type().is_symlink() && meta.file_type().is_dir() {
                subdirs.push(p);
            }
        }
    }
    subdirs.sort();
    if subdirs.is_empty() {
        return Ok(registered);
    }

    let mut registry = load_registry(nexus_home)?;
    let raw_registry_manifests = load_raw_registry_manifests(nexus_home);
    let refresh_only = std::env::var("NEXUS_BUNDLED_PLUGINS_REFRESH_ONLY")
        .ok()
        .as_deref()
        == Some("1");
    let known_bundled_digests = load_known_bundled_digests(&root);

    for entry_dir in subdirs {
        let Some(manifest) = load_or_synthesize_bundled_manifest(&entry_dir)? else {
            continue;
        };
        let new_raw_manifest = load_raw_or_serialized_manifest(&entry_dir, &manifest)?;
        let plugins_dir = plugins_root(nexus_home);
        let install_dir = plugins_dir.join(&manifest.id);

        if let Some(existing) = registry.plugins.get(&manifest.id).cloned() {
            let raw_reg_manifest = raw_registry_manifests.get(&manifest.id);
            let verified_digest = match check_bundled_refresh_eligibility(
                &existing,
                &install_dir,
                raw_reg_manifest,
                known_bundled_digests.as_ref(),
            ) {
                RefreshDecision::Eligible(digest) => digest,
                RefreshDecision::Skip => continue,
                RefreshDecision::MarkUserAndSkip(reason) => {
                    tracing::warn!(
                        target: "nexus::plugins",
                        plugin = %existing.id,
                        version = %existing.manifest.version,
                        reason = %reason,
                        "leaving unrecognized legacy plugin untouched and marking it user-managed"
                    );
                    let mut marked = existing;
                    marked.origin = Some(PLUGIN_ORIGIN_USER.to_string());
                    marked.origin_note = Some(reason);
                    registry.plugins.insert(manifest.id.clone(), marked);
                    let _ = save_registry(nexus_home, &registry);
                    continue;
                }
            };
            let disk_norm = read_raw_json_bounded(&install_dir.join(PLUGIN_MANIFEST_FILENAME))
                .and_then(|raw| {
                    let parsed: PluginManifest = serde_json::from_value(raw.clone()).ok()?;
                    normalize_manifest_value(&raw, &parsed).ok()
                });
            if let Some(ref disk_val) = disk_norm {
                if manifest_value_without_files(disk_val)
                    != manifest_value_without_files(&new_raw_manifest)
                {
                    let reason = "delivered manifest changed outside file hashes; needs a real upgrade"
                        .to_string();
                    tracing::warn!(
                        target: "nexus::plugins",
                        plugin = %manifest.id,
                        version = %manifest.version,
                        reason = %reason,
                        "skipping file-only bundled plugin refresh"
                    );
                    let mut warned = existing;
                    warned.refresh_warning = Some(PluginFailureRecord {
                        reason,
                        phase: "bundled_refresh".to_string(),
                        failed_at: now(),
                        version: manifest.version,
                    });
                    registry.plugins.insert(manifest.id.clone(), warned);
                    let _ = save_registry(nexus_home, &registry);
                    continue;
                }
            }
            if existing.manifest == manifest {
                if existing.origin.is_none() || existing.bundled_manifest_digest.is_none() {
                    let mut stamped = existing;
                    stamped.origin = Some(PLUGIN_ORIGIN_BUNDLED.to_string());
                    stamped.origin_note = None;
                    stamped.bundled_manifest_digest = Some(verified_digest);
                    registry.plugins.insert(manifest.id.clone(), stamped);
                    let _ = save_registry(nexus_home, &registry);
                }
                continue;
            }
            match refresh_existing_bundled_plugin(
                nexus_home,
                &mut registry,
                &existing,
                &entry_dir,
                &plugins_dir,
                &install_dir,
                manifest.clone(),
                disk_norm.as_ref(),
                &new_raw_manifest,
            ) {
                Ok(()) => registered.push(manifest.id.clone()),
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::plugins",
                        plugin = %manifest.id,
                        version = %manifest.version,
                        error = %err.message,
                        "bundled plugin refresh failed; keeping existing plugin active"
                    );
                    let mut warned = existing;
                    // Keep last_failure untouched so the still-working existing plugin remains
                    // eligible (e.g. accounts.provider); surface refresh errors separately.
                    warned.refresh_warning = Some(PluginFailureRecord {
                        reason: err.message,
                        phase: "bundled_refresh".to_string(),
                        failed_at: now(),
                        version: manifest.version,
                    });
                    registry.plugins.insert(manifest.id, warned);
                    let _ = save_registry(nexus_home, &registry);
                }
            }
            continue;
        }
        if refresh_only {
            continue;
        }
        if check_enable_conflicts(&registry, &manifest).is_err() {
            continue;
        }

        let state_dir = manifest
            .state_dir
            .clone()
            .unwrap_or_else(|| manifest.id.clone());
        validate_state_dir_name(&state_dir)?;

        ensure_dir_0700(&plugins_dir)?;
        let temp_install =
            plugins_dir.join(format!(".install-{}-{}", manifest.id, uuid::Uuid::new_v4()));
        ensure_dir_0700(&temp_install)?;

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|e| err_internal(format!("serialize bundled manifest: {e}")))?;
        let bin_rel = validate_relative_path(&manifest.binary)?;

        let copy_res = (|| -> Result<(), ContractError> {
            atomic_write_0600(&temp_install.join(PLUGIN_MANIFEST_FILENAME), &manifest_bytes)?;
            for (rel_str, expected_digest) in &manifest.files {
                let rel = validate_relative_path(rel_str)?;
                let src_file = entry_dir.join(&rel);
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
                "finalize bundled plugin dir {}: {e}",
                install_dir.display()
            ))
        })?;

        let staged_binary = install_dir.join(&bin_rel);
        let expected_digest = manifest
            .files
            .get(&bin_rel.to_string_lossy().into_owned())
            .ok_or_else(|| err_invalid("bundled plugin binary digest missing from manifest"))?;
        let activated_binary = activate_declared_command_shims(
            nexus_home,
            &manifest,
            &staged_binary,
            expected_digest,
        )?
        .map(|p| p.to_string_lossy().into_owned());

        let ts = now();
        let plugin_id = manifest.id.clone();
        let record = PluginRecord {
            id: plugin_id.clone(),
            state: PluginState::Enabled,
            state_dir,
            install_dir: install_dir.to_string_lossy().into_owned(),
            activated_binary,
            installed_at: ts,
            updated_at: ts,
            last_failure: None,
            origin: Some(PLUGIN_ORIGIN_BUNDLED.to_string()),
            origin_note: None,
            bundled_manifest_digest: serde_json::to_value(&manifest)
                .ok()
                .map(|v| canonical_json_digest(&v)),
            refresh_warning: None,
            manifest,
        };
        registry.plugins.insert(plugin_id.clone(), record);
        save_registry(nexus_home, &registry)?;
        registered.push(plugin_id);
    }

    Ok(registered)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KnownBundledDigestsFile {
    schema_version: u32,
    #[serde(default)]
    hash_format: Option<String>,
    digests: BTreeMap<String, Vec<String>>,
}

enum RefreshDecision {
    Eligible(String),
    Skip,
    MarkUserAndSkip(String),
}

fn load_known_bundled_digests(root: &Path) -> Option<BTreeMap<String, Vec<String>>> {
    let path = root.join(KNOWN_BUNDLED_DIGESTS_FILENAME);
    let meta = fs::symlink_metadata(&path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    let bytes = read_regular_file_bounded(&path, MAX_MANIFEST_BYTES).ok()?;
    let parsed: KnownBundledDigestsFile = serde_json::from_slice(&bytes).ok()?;
    if parsed.schema_version != 1
        || parsed.hash_format.as_deref() != Some(KNOWN_BUNDLED_DIGESTS_FORMAT)
    {
        return None;
    }
    Some(parsed.digests)
}

fn canonicalize_json_value(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut sorted: BTreeMap<String, serde_json::Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k.clone(), canonicalize_json_value(v));
            }
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(canonicalize_json_value).collect())
        }
        other => other.clone(),
    }
}

fn canonical_json_digest(value: &serde_json::Value) -> String {
    let canonical = canonicalize_json_value(value);
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    hex::encode(Sha256::digest(&bytes))
}

fn manifest_value_without_files(value: &serde_json::Value) -> Option<serde_json::Value> {
    let obj = value.as_object()?;
    let mut cloned = obj.clone();
    cloned.remove("files");
    Some(canonicalize_json_value(&serde_json::Value::Object(cloned)))
}

fn read_raw_json_bounded(path: &Path) -> Option<serde_json::Value> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return None;
    }
    let bytes = read_regular_file_bounded(path, MAX_MANIFEST_BYTES).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn load_raw_registry_manifests(nexus_home: &Path) -> BTreeMap<String, serde_json::Value> {
    let mut out = BTreeMap::new();
    let Some(root) = read_raw_json_bounded(&registry_path(nexus_home)) else {
        return out;
    };
    let Some(plugins) = root.get("plugins").and_then(serde_json::Value::as_object) else {
        return out;
    };
    for (id, rec) in plugins {
        if let Some(manifest) = rec.get("manifest") {
            out.insert(id.clone(), manifest.clone());
        }
    }
    out
}

fn is_known_serde_skipped_empty(key: &str, value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => matches!(
            key,
            "displayName"
                | "summary"
                | "cliSubcommand"
                | "stateDir"
                | "storage"
                | "providerProtocol"
                | "permission"
                | "tier"
                | "minVersion"
                | "minSchemaVersion"
                | "minNexusVersion"
                | "gatewayPermissions"
                | "timestampColumn"
                | "retention"
        ),
        serde_json::Value::Array(items) if items.is_empty() => matches!(
            key,
            "commands"
                | "subcommands"
                | "dependencies"
                | "provides"
                | "hooks"
                | "lifecycleStates"
                | "ownedFiles"
                | "exports"
                | "consumes"
                | "onEnable"
                | "onDisable"
                | "onUpgrade"
                | "onRemove"
        ),
        serde_json::Value::Object(map) if map.is_empty() => key == "tables",
        _ => false,
    }
}

fn merge_unknown_json_fields(raw: &serde_json::Value, normalized: &mut serde_json::Value) {
    match (raw, normalized) {
        (serde_json::Value::Object(raw_obj), serde_json::Value::Object(norm_obj)) => {
            for (k, raw_v) in raw_obj {
                if let Some(norm_v) = norm_obj.get_mut(k) {
                    merge_unknown_json_fields(raw_v, norm_v);
                } else if !is_known_serde_skipped_empty(k, raw_v) {
                    norm_obj.insert(k.clone(), raw_v.clone());
                }
            }
        }
        (serde_json::Value::Array(raw_arr), serde_json::Value::Array(norm_arr))
            if raw_arr.len() == norm_arr.len() =>
        {
            for (raw_item, norm_item) in raw_arr.iter().zip(norm_arr.iter_mut()) {
                merge_unknown_json_fields(raw_item, norm_item);
            }
        }
        _ => {}
    }
}

fn normalize_manifest_value(
    raw: &serde_json::Value,
    manifest: &PluginManifest,
) -> Result<serde_json::Value, ContractError> {
    let mut normalized = serde_json::to_value(manifest)
        .map_err(|e| err_internal(format!("serialize bundled manifest value: {e}")))?;
    merge_unknown_json_fields(raw, &mut normalized);
    Ok(canonicalize_json_value(&normalized))
}

fn load_raw_or_serialized_manifest(
    entry_dir: &Path,
    manifest: &PluginManifest,
) -> Result<serde_json::Value, ContractError> {
    let manifest_path = entry_dir.join(PLUGIN_MANIFEST_FILENAME);
    if let Some(raw) = read_raw_json_bounded(&manifest_path) {
        return normalize_manifest_value(&raw, manifest);
    }
    serde_json::to_value(manifest)
        .map(|v| canonicalize_json_value(&v))
        .map_err(|e| err_internal(format!("serialize bundled manifest value: {e}")))
}

fn collect_dir_files_no_symlinks(
    root: &Path,
    current: &Path,
    out: &mut std::collections::BTreeSet<String>,
) -> bool {
    let Ok(entries) = fs::read_dir(current) else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return false;
        };
        if meta.file_type().is_symlink() {
            return false;
        }
        if meta.file_type().is_dir() {
            if !collect_dir_files_no_symlinks(root, &path, out) {
                return false;
            }
        } else if meta.file_type().is_file() {
            let Ok(rel) = path.strip_prefix(root) else {
                return false;
            };
            out.insert(rel.to_string_lossy().replace('\\', "/"));
        } else {
            return false;
        }
    }
    true
}

fn installed_dir_matches_manifest_strict(existing: &PluginRecord) -> bool {
    if existing.manifest.files.is_empty() {
        return false;
    }
    let install_dir = Path::new(&existing.install_dir);
    let Ok(dir_meta) = fs::symlink_metadata(install_dir) else {
        return false;
    };
    if dir_meta.file_type().is_symlink() || !dir_meta.file_type().is_dir() {
        return false;
    }
    let mut allowed: std::collections::BTreeSet<String> = existing
        .manifest
        .files
        .keys()
        .map(|k| k.replace('\\', "/"))
        .collect();
    allowed.insert(PLUGIN_MANIFEST_FILENAME.to_string());

    let mut actual_files = std::collections::BTreeSet::new();
    if !collect_dir_files_no_symlinks(install_dir, install_dir, &mut actual_files) {
        return false;
    }
    // Reject any extra user-added files or missing listed files so backup removal never loses them.
    if actual_files.iter().any(|rel| !allowed.contains(rel)) {
        return false;
    }
    for (rel_str, expected_digest) in &existing.manifest.files {
        let Ok(rel) = validate_relative_path(rel_str) else {
            return false;
        };
        let path = install_dir.join(&rel);
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return false;
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return false;
        }
        let Ok(actual) = sha256_file(&path) else {
            return false;
        };
        if !actual.eq_ignore_ascii_case(expected_digest) {
            return false;
        }
    }
    // Verify on-disk nexus-plugin.json matches the stored manifest (detect manifest-only edits).
    let manifest_disk_path = install_dir.join(PLUGIN_MANIFEST_FILENAME);
    let Ok(manifest_meta) = fs::symlink_metadata(&manifest_disk_path) else {
        return false;
    };
    if manifest_meta.file_type().is_symlink() || !manifest_meta.file_type().is_file() {
        return false;
    }
    let Ok(manifest_bytes) = read_regular_file_bounded(&manifest_disk_path, MAX_MANIFEST_BYTES) else {
        return false;
    };
    let Ok(disk_manifest) = serde_json::from_slice::<PluginManifest>(&manifest_bytes) else {
        return false;
    };
    if disk_manifest != existing.manifest {
        return false;
    }
    true
}

fn paths_refer_to_same_dir(existing: &str, expected: &Path) -> bool {
    let existing_path = Path::new(existing);
    let a = fs::canonicalize(existing_path).unwrap_or_else(|_| existing_path.to_path_buf());
    let b = fs::canonicalize(expected).unwrap_or_else(|_| expected.to_path_buf());
    #[cfg(windows)]
    {
        a.to_string_lossy()
            .eq_ignore_ascii_case(&b.to_string_lossy())
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

fn check_bundled_refresh_eligibility(
    existing: &PluginRecord,
    expected_install_dir: &Path,
    raw_registry_manifest: Option<&serde_json::Value>,
    known_digests: Option<&BTreeMap<String, Vec<String>>>,
) -> RefreshDecision {
    if existing.origin.as_deref() == Some(PLUGIN_ORIGIN_USER) {
        return RefreshDecision::Skip;
    }
    let Some(raw_reg) = raw_registry_manifest else {
        return RefreshDecision::MarkUserAndSkip(
            "missing raw manifest in registry; kept as user-managed".to_string(),
        );
    };
    let install_dir = Path::new(&existing.install_dir);
    let Some(raw_disk) = read_raw_json_bounded(&install_dir.join(PLUGIN_MANIFEST_FILENAME)) else {
        return RefreshDecision::MarkUserAndSkip(
            "installed manifest missing or unreadable; kept as user-managed".to_string(),
        );
    };
    let Ok(disk_manifest) = serde_json::from_value::<PluginManifest>(raw_disk.clone()) else {
        return RefreshDecision::MarkUserAndSkip(
            "installed manifest invalid; kept as user-managed".to_string(),
        );
    };
    let (Ok(reg_norm), Ok(disk_norm)) = (
        normalize_manifest_value(raw_reg, &existing.manifest),
        normalize_manifest_value(&raw_disk, &disk_manifest),
    ) else {
        return RefreshDecision::MarkUserAndSkip(
            "could not normalize installed manifest; kept as user-managed".to_string(),
        );
    };
    let reg_digest = canonical_json_digest(&reg_norm);
    let disk_digest = canonical_json_digest(&disk_norm);
    let disk_raw_digest = canonical_json_digest(&raw_disk);
    if reg_digest != disk_digest {
        return RefreshDecision::MarkUserAndSkip(
            "installed manifest on disk differs from registry; kept as user-managed".to_string(),
        );
    }
    if existing.origin.is_none() {
        if !paths_refer_to_same_dir(&existing.install_dir, expected_install_dir) {
            return RefreshDecision::MarkUserAndSkip(
                "install directory differs from bundled location; kept as user-managed".to_string(),
            );
        }
        let Some(table) = known_digests else {
            tracing::warn!(
                target: "nexus::plugins",
                plugin = %existing.id,
                "skipping refresh of unstamped plugin because known-bundled-digests.json is unavailable"
            );
            return RefreshDecision::Skip;
        };
        let matches_release = table.get(&existing.id).is_some_and(|list| {
            list.iter().any(|known| {
                known.eq_ignore_ascii_case(&disk_digest)
                    || known.eq_ignore_ascii_case(&disk_raw_digest)
            })
        });
        if !matches_release {
            return RefreshDecision::MarkUserAndSkip(
                "installed manifest does not match any published bundled release; kept as user-managed"
                    .to_string(),
            );
        }
    } else if existing
        .bundled_manifest_digest
        .as_deref()
        .is_none_or(|recorded| !recorded.eq_ignore_ascii_case(&disk_digest))
    {
        return RefreshDecision::MarkUserAndSkip(
            "installed manifest differs from the recorded bundled digest; kept as user-managed"
                .to_string(),
        );
    }
    // Check both stamped and unstamped bundles for on-disk edits or extra user files before swap.
    if !installed_dir_matches_manifest_strict(existing) {
        return RefreshDecision::MarkUserAndSkip(
            "installed files were modified or contain extra files; kept as user-managed"
                .to_string(),
        );
    }
    RefreshDecision::Eligible(disk_digest)
}

fn snapshot_shim(path: &Path) -> Result<Option<(Vec<u8>, u32)>, ContractError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(err_internal(format!(
                    "command shim {} is not a regular file",
                    path.display()
                )));
            }
            let bytes = fs::read(path).map_err(|e| {
                err_internal(format!("read existing shim {}: {e}", path.display()))
            })?;
            #[cfg(unix)]
            let mode = {
                use std::os::unix::fs::PermissionsExt;
                meta.permissions().mode() & 0o777
            };
            #[cfg(not(unix))]
            let mode = 0o700;
            Ok(Some((bytes, mode)))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(err_internal(format!(
            "inspect existing shim {}: {e}",
            path.display()
        ))),
    }
}

fn restore_shim(path: &Path, snapshot: &Option<(Vec<u8>, u32)>) {
    match snapshot {
        Some((bytes, mode)) => {
            let _ = atomic_write_0600(path, bytes);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(*mode));
            }
            #[cfg(not(unix))]
            let _ = mode;
        }
        None => {
            let _ = fs::remove_file(path);
        }
    }
}

fn expected_binary_digest(manifest: &PluginManifest) -> Option<&str> {
    let Ok(bin_rel) = validate_relative_path(&manifest.binary) else {
        return None;
    };
    let normalized = bin_rel.to_string_lossy().replace('\\', "/");
    manifest
        .files
        .get(&normalized)
        .or_else(|| manifest.files.get(&manifest.binary))
        .map(String::as_str)
}

fn refresh_existing_bundled_plugin(
    nexus_home: &Path,
    registry: &mut PluginRegistryFile,
    existing: &PluginRecord,
    entry_dir: &Path,
    plugins_dir: &Path,
    install_dir: &Path,
    manifest: PluginManifest,
    old_raw_manifest: Option<&serde_json::Value>,
    new_raw_manifest: &serde_json::Value,
) -> Result<(), ContractError> {
    refresh_existing_bundled_plugin_inner(
        nexus_home,
        registry,
        existing,
        entry_dir,
        plugins_dir,
        install_dir,
        manifest,
        old_raw_manifest,
        new_raw_manifest,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn refresh_existing_bundled_plugin_inner(
    nexus_home: &Path,
    registry: &mut PluginRegistryFile,
    existing: &PluginRecord,
    entry_dir: &Path,
    plugins_dir: &Path,
    install_dir: &Path,
    manifest: PluginManifest,
    old_raw_manifest: Option<&serde_json::Value>,
    new_raw_manifest: &serde_json::Value,
    fail_after_shim_idx: Option<usize>,
) -> Result<(), ContractError> {
    if let Some(old_raw) = old_raw_manifest {
        if manifest_value_without_files(old_raw) != manifest_value_without_files(new_raw_manifest) {
            return Err(err_conflict(format!(
                "bundled plugin '{}' manifest changed outside file hashes; needs a real upgrade",
                existing.id
            )));
        }
    }
    // Preflight command, provider, storage, and lifecycle conflicts before touching disk.
    check_command_collisions(registry, &manifest)?;
    if existing.state == PluginState::Enabled {
        check_enable_conflicts(registry, &manifest)?;
    }

    ensure_dir_0700(plugins_dir)?;
    let temp_install =
        plugins_dir.join(format!(".install-{}-{}", manifest.id, uuid::Uuid::new_v4()));
    let backup_install =
        plugins_dir.join(format!(".prev-{}-{}", manifest.id, uuid::Uuid::new_v4()));
    ensure_dir_0700(&temp_install)?;

    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| err_internal(format!("serialize bundled manifest: {e}")))?;
    let bin_rel = validate_relative_path(&manifest.binary)?;

    let copy_res = (|| -> Result<(), ContractError> {
        atomic_write_0600(&temp_install.join(PLUGIN_MANIFEST_FILENAME), &manifest_bytes)?;
        for (rel_str, expected_digest) in &manifest.files {
            let rel = validate_relative_path(rel_str)?;
            let src_file = entry_dir.join(&rel);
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

    let old_cmds = existing.manifest.declared_command_names();
    let old_cmd_set: std::collections::BTreeSet<&str> =
        old_cmds.iter().map(String::as_str).collect();
    let new_cmds = manifest.declared_command_names();
    let mut shim_snapshots: Vec<(PathBuf, Option<(Vec<u8>, u32)>)> = Vec::new();
    if existing.state == PluginState::Enabled {
        let old_bin_digest = expected_binary_digest(&existing.manifest);
        let bin_dir = nexus_home.join("bin");
        let mut all_cmds = std::collections::BTreeSet::new();
        for cmd in old_cmds.iter().chain(new_cmds.iter()) {
            all_cmds.insert(cmd.clone());
        }
        for cmd in &all_cmds {
            let path = bin_dir.join(format!("nexus-{cmd}"));
            let snap = match snapshot_shim(&path) {
                Ok(snap) => snap,
                Err(err) => {
                    let _ = fs::remove_dir_all(&temp_install);
                    return Err(err);
                }
            };
            if let Some((ref bytes, _)) = snap {
                if !old_cmd_set.contains(cmd.as_str()) {
                    let _ = fs::remove_dir_all(&temp_install);
                    return Err(err_conflict(format!(
                        "command shim {} already exists and is not owned by plugin '{}'",
                        path.display(),
                        existing.id
                    )));
                }
                let actual = hex::encode(Sha256::digest(bytes));
                let owned = old_bin_digest.is_some_and(|d| actual.eq_ignore_ascii_case(d));
                if !owned {
                    let _ = fs::remove_dir_all(&temp_install);
                    return Err(err_conflict(format!(
                        "existing command shim {} was modified outside plugin '{}'; refusing overwrite or removal",
                        path.display(),
                        existing.id
                    )));
                }
            }
            shim_snapshots.push((path, snap));
        }
    }

    let had_existing = install_dir.exists();
    if had_existing {
        fs::rename(install_dir, &backup_install).map_err(|e| {
            let _ = fs::remove_dir_all(&temp_install);
            err_internal(format!(
                "backup existing plugin dir {}: {e}",
                install_dir.display()
            ))
        })?;
    }
    if let Err(err) = fs::rename(&temp_install, install_dir) {
        let _ = fs::remove_dir_all(&temp_install);
        if had_existing {
            let _ = fs::rename(&backup_install, install_dir);
        }
        return Err(err_internal(format!(
            "finalize refreshed bundled plugin dir {}: {err}",
            install_dir.display()
        )));
    }

    let rollback = |had_existing: bool, snaps: &[(PathBuf, Option<(Vec<u8>, u32)>)]| {
        for (path, snap) in snaps {
            restore_shim(path, snap);
        }
        let _ = fs::remove_dir_all(install_dir);
        if had_existing {
            let _ = fs::rename(&backup_install, install_dir);
        }
    };

    let activated_binary = if existing.state == PluginState::Enabled {
        let staged_binary = install_dir.join(&bin_rel);
        let expected_digest = match manifest
            .files
            .get(&bin_rel.to_string_lossy().replace('\\', "/"))
            .or_else(|| {
                manifest
                    .files
                    .get(&bin_rel.to_string_lossy().into_owned())
            }) {
            Some(d) => d,
            None => {
                rollback(had_existing, &shim_snapshots);
                return Err(err_invalid(
                    "bundled plugin binary digest missing from manifest",
                ));
            }
        };
        if new_cmds.is_empty() {
            let actual = match sha256_file(&staged_binary) {
                Ok(a) => a,
                Err(err) => {
                    rollback(had_existing, &shim_snapshots);
                    return Err(err);
                }
            };
            if !actual.eq_ignore_ascii_case(expected_digest) {
                rollback(had_existing, &shim_snapshots);
                return Err(err_invalid(format!(
                    "staged plugin binary SHA-256 mismatch for '{}'",
                    manifest.id
                )));
            }
            None
        } else {
            let bin_dir = nexus_home.join("bin");
            if let Err(err) = ensure_dir_0700(&bin_dir) {
                rollback(had_existing, &shim_snapshots);
                return Err(err);
            }
            let mut first_path: Option<PathBuf> = None;
            for (idx, cmd) in new_cmds.iter().enumerate() {
                let dst = bin_dir.join(format!("nexus-{cmd}"));
                if let Err(err) =
                    atomic_copy_verified_file(&staged_binary, &dst, expected_digest, true)
                {
                    rollback(had_existing, &shim_snapshots);
                    return Err(err);
                }
                if fail_after_shim_idx == Some(idx) {
                    rollback(had_existing, &shim_snapshots);
                    return Err(err_internal(format!(
                        "simulated failure after updating shim '{}'",
                        dst.display()
                    )));
                }
                if first_path.is_none() {
                    first_path = Some(dst);
                }
            }
            first_path.map(|p| p.to_string_lossy().into_owned())
        }
    } else {
        None
    };

    let updated = PluginRecord {
        id: existing.id.clone(),
        state: existing.state,
        state_dir: existing.state_dir.clone(),
        install_dir: install_dir.to_string_lossy().into_owned(),
        activated_binary,
        installed_at: existing.installed_at,
        updated_at: now(),
        last_failure: existing.last_failure.clone(),
        origin: Some(PLUGIN_ORIGIN_BUNDLED.to_string()),
        origin_note: None,
        bundled_manifest_digest: serde_json::to_value(&manifest)
            .ok()
            .map(|v| canonical_json_digest(&v)),
        refresh_warning: None,
        manifest: manifest.clone(),
    };
    registry.plugins.insert(existing.id.clone(), updated);
    if let Err(err) = save_registry(nexus_home, registry) {
        registry
            .plugins
            .insert(existing.id.clone(), existing.clone());
        rollback(had_existing, &shim_snapshots);
        return Err(err);
    }

    if existing.state == PluginState::Enabled {
        let new_set: std::collections::BTreeSet<&str> =
            new_cmds.iter().map(String::as_str).collect();
        let bin_dir = nexus_home.join("bin");
        for old_cmd in &old_cmds {
            if !new_set.contains(old_cmd.as_str()) {
                let _ = fs::remove_file(bin_dir.join(format!("nexus-{old_cmd}")));
            }
        }
    }

    if had_existing {
        let _ = fs::remove_dir_all(&backup_install);
    }
    Ok(())
}

fn is_valid_gateway_package_dir(dir: &Path) -> bool {
    let manifest_tpl = dir.join("nexus-plugin.json.template");
    let manifest_json = dir.join(PLUGIN_MANIFEST_FILENAME);
    let has_manifest = fs::symlink_metadata(&manifest_tpl)
        .is_ok_and(|m| !m.file_type().is_symlink() && m.file_type().is_file())
        || fs::symlink_metadata(&manifest_json)
            .is_ok_and(|m| !m.file_type().is_symlink() && m.file_type().is_file());
    if !has_manifest {
        return false;
    }
    let script = dir.join("scripts").join("nexus-gateway.mjs");
    let headless = dir.join("dist-gateway").join("headless.mjs");
    fs::symlink_metadata(&script)
        .is_ok_and(|m| !m.file_type().is_symlink() && m.file_type().is_file())
        && fs::symlink_metadata(&headless)
            .is_ok_and(|m| !m.file_type().is_symlink() && m.file_type().is_file())
}

fn gateway_package_dir_from_script_with_tried(
    script: &Path,
    tried: &mut Vec<PathBuf>,
) -> Option<PathBuf> {
    let resolved = fs::canonicalize(script).unwrap_or_else(|_| script.to_path_buf());

    // 1. If the launcher is a Windows npm `.cmd`/`.bat` shim, unwrap its relative target first.
    if nexus_harness_core::is_windows_batch_shim(&resolved) {
        if let Some(target) = nexus_harness_core::unwrap_npm_cmd_shim_target(&resolved) {
            if let Some(found) = gateway_package_dir_from_script_with_tried(&target, tried) {
                return Some(found);
            }
        }
    }

    let mut check_candidate = |candidate: PathBuf| -> Option<PathBuf> {
        if is_valid_gateway_package_dir(&candidate) {
            return Some(fs::canonicalize(&candidate).unwrap_or(candidate));
        }
        tried.push(candidate);
        None
    };

    let parent = resolved.parent()?;
    // 2. Windows npm global prefix layout: `<prefix>\nexus-gateway.cmd` sits directly in
    //    `<prefix>` alongside `<prefix>\node_modules\@egregore\nexus-gateway`.
    if let Some(found) = check_candidate(
        parent
            .join("node_modules")
            .join("@egregore")
            .join("nexus-gateway"),
    ) {
        return Some(found);
    }
    if let Some(found) = check_candidate(
        parent
            .join("node_modules")
            .join("@egregore")
            .join("nexus")
            .join("node_modules")
            .join("@egregore")
            .join("nexus-gateway"),
    ) {
        return Some(found);
    }

    // 3. Unix symlink / package-local layout: `<root>/bin/nexus-gateway.mjs` or
    //    `<root>/scripts/nexus-gateway.mjs` -> `root = parent.parent()`.
    let root = parent.parent()?;
    if let Some(found) = check_candidate(root.to_path_buf()) {
        return Some(found);
    }
    if let Some(found) = check_candidate(
        root.join("node_modules")
            .join("@egregore")
            .join("nexus-gateway"),
    ) {
        return Some(found);
    }
    None
}

#[cfg_attr(not(test), allow(dead_code))]
fn gateway_package_dir_from_script(script: &Path) -> Option<PathBuf> {
    let mut tried = Vec::new();
    gateway_package_dir_from_script_with_tried(script, &mut tried)
}

/// Discover the installed Gateway package directory for plugin auto-registration on daemon boot,
/// returning either the validated directory or the ordered list of candidate paths tried:
/// 1. `NEXUS_GATEWAY_PACKAGE_DIR` (explicit override for tests/rehearsals)
/// 2. `<runtime>/gateway` sibling of `<runtime>/bin/nexus` (standard packaged layout)
/// 3. Sibling `@egregore/nexus-gateway` relative to `current_exe()` in npm `node_modules`
/// 4. Installed launcher from `resolve_installed_gateway()` (`NEXUS_GATEWAY_BIN`, `PATH`, checkout)
pub(crate) fn resolve_installed_gateway_package_dir_detailed() -> Result<PathBuf, Vec<PathBuf>> {
    let mut tried = Vec::new();
    if let Ok(raw) = std::env::var("NEXUS_GATEWAY_PACKAGE_DIR") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let explicit = PathBuf::from(trimmed);
            let canonical = fs::canonicalize(&explicit).unwrap_or(explicit);
            if is_valid_gateway_package_dir(&canonical) {
                return Ok(canonical);
            }
            tried.push(canonical);
            return Err(tried);
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        let canonical = fs::canonicalize(&exe).unwrap_or(exe);
        if let Some(runtime_root) = canonical.parent().and_then(Path::parent) {
            let sibling_gateway = runtime_root.join("gateway");
            if is_valid_gateway_package_dir(&sibling_gateway) {
                return Ok(fs::canonicalize(&sibling_gateway).unwrap_or(sibling_gateway));
            }
            tried.push(sibling_gateway);
        }
        // Walk up to an `@egregore` npm scope directory (e.g. `node_modules/@egregore/nexus-cli*`)
        // and check sibling `nexus-gateway`.
        for ancestor in canonical.ancestors() {
            if ancestor
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "@egregore")
            {
                let sibling = ancestor.join("nexus-gateway");
                if is_valid_gateway_package_dir(&sibling) {
                    return Ok(fs::canonicalize(&sibling).unwrap_or(sibling));
                }
                tried.push(sibling);
                break;
            }
        }
    }
    if let Ok(installation) = crate::gateway_lifecycle::resolve_installed_gateway() {
        if let Some(first_arg) = installation.args.first() {
            if let Some(dir) =
                gateway_package_dir_from_script_with_tried(Path::new(first_arg), &mut tried)
            {
                return Ok(dir);
            }
        }
        if let Some(dir) =
            gateway_package_dir_from_script_with_tried(&installation.executable, &mut tried)
        {
            return Ok(dir);
        }
    }
    Err(tried)
}

/// Convenience wrapper returning `Option<PathBuf>` for callers that only need the resolved path.
pub(crate) fn resolve_installed_gateway_package_dir() -> Option<PathBuf> {
    resolve_installed_gateway_package_dir_detailed().ok()
}

fn strip_windows_verbatim_prefix(raw: &str) -> &str {
    raw.strip_prefix(r"\\?\")
        .unwrap_or(raw)
}

fn normalized_slash_parts_raw(path: &Path) -> Option<Vec<String>> {
    let raw = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let text = strip_windows_verbatim_prefix(&raw.to_string_lossy()).replace('\\', "/");
    let mut parts = Vec::new();
    for seg in text.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return None;
        }
        parts.push(seg.to_string());
    }
    Some(parts)
}

fn has_node_modules_ancestor(parts: &[String]) -> bool {
    parts.iter().any(|p| p.eq_ignore_ascii_case("node_modules"))
}

fn parts_equal(a: &[String], b: &[String]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            if cfg!(windows) {
                x.eq_ignore_ascii_case(y)
            } else {
                x == y
            }
        })
}

fn is_version_or_commit_token(tok: &str) -> bool {
    if tok.is_empty() {
        return false;
    }
    let lower = tok.to_ascii_lowercase();
    if matches!(lower.as_str(), "prev" | "next" | "old" | "new" | "current") {
        return true;
    }
    if tok.bytes().any(|b| b.is_ascii_digit()) {
        return true;
    }
    tok.len() >= 7 && tok.bytes().all(|b| b.is_ascii_hexdigit())
}

fn versioned_release_family(dir_name: &str) -> Option<String> {
    let tokens: Vec<&str> = dir_name
        .split(['-', '_'])
        .filter(|t| !t.is_empty())
        .collect();
    if tokens.len() < 2 {
        return None;
    }
    let first_var = tokens.iter().position(|t| is_version_or_commit_token(t))?;
    if first_var == 0 {
        return None;
    }
    let family = tokens[..first_var].join("-").to_ascii_lowercase();
    if family.len() < 4 || family.eq_ignore_ascii_case("manual") {
        return None;
    }
    Some(family)
}

fn appimage_mount_family(seg: &str) -> Option<String> {
    let rest = seg.strip_prefix(".mount_")?;
    let lower = rest.to_ascii_lowercase();
    // Standard AppImage runtime mount names truncate the image filename to 6 chars before a random suffix.
    if lower.starts_with("egrego") {
        return Some("egrego".to_string());
    }
    if lower.starts_with("lens") && rest.len() > 4 {
        let next = rest.as_bytes()[4];
        if next.is_ascii_uppercase() || next.is_ascii_digit() || next == b'-' || next == b'_' {
            return Some("lens".to_string());
        }
    }
    None
}

fn is_sibling_versioned_runtime_gateway(existing: &[String], pkg: &[String]) -> bool {
    if existing.len() < 4 || existing.len() != pkg.len() {
        return false;
    }
    let n = existing.len();
    let ends_runtime_gw = |p: &[String]| {
        p[n - 2].eq_ignore_ascii_case("runtime") && p[n - 1].eq_ignore_ascii_case("gateway")
    };
    if !ends_runtime_gw(existing) || !ends_runtime_gw(pkg) {
        return false;
    }
    // Same parent container directory (e.g. ~/.local/state/nexus/<ver>/runtime/gateway).
    if !parts_equal(&existing[..n - 3], &pkg[..n - 3]) {
        return false;
    }
    match (
        versioned_release_family(&existing[n - 3]),
        versioned_release_family(&pkg[n - 3]),
    ) {
        (Some(fa), Some(fb)) => fa == fb,
        _ => false,
    }
}

fn is_appimage_resources_gateway(existing: &[String], pkg: &[String]) -> bool {
    if existing.len() < 5 || existing.len() != pkg.len() {
        return false;
    }
    let n = existing.len();
    let ends_res_gw = |p: &[String]| {
        p[n - 3].eq_ignore_ascii_case("resources")
            && p[n - 2].eq_ignore_ascii_case("nexus")
            && p[n - 1].eq_ignore_ascii_case("gateway")
    };
    if !ends_res_gw(existing) || !ends_res_gw(pkg) {
        return false;
    }
    if !parts_equal(&existing[..n - 4], &pkg[..n - 4]) {
        return false;
    }
    match (
        appimage_mount_family(&existing[n - 4]),
        appimage_mount_family(&pkg[n - 4]),
    ) {
        (Some(fa), Some(fb)) => fa == fb,
        _ => false,
    }
}

fn gateway_install_dir_matches_package(existing_install_dir: &str, pkg_dir: &Path) -> bool {
    let (Some(a), Some(b)) = (
        normalized_slash_parts_raw(Path::new(existing_install_dir)),
        normalized_slash_parts_raw(pkg_dir),
    ) else {
        return false;
    };
    if parts_equal(&a, &b) {
        return true;
    }
    // Never cross-refresh anything inside a node_modules tree.
    if has_node_modules_ancestor(&a) || has_node_modules_ancestor(&b) {
        return false;
    }
    is_sibling_versioned_runtime_gateway(&a, &b) || is_appimage_resources_gateway(&a, &b)
}

/// Auto-register or refresh the installed `@egregore/nexus-gateway` package as a verified v2
/// storage plugin in `$NEXUS_HOME/plugins/registry.json` (`<runtime>/gateway`,
/// `NEXUS_GATEWAY_PACKAGE_DIR`, or installed `nexus-gateway`).
///
/// Non-destructive: never re-enables a plugin an operator explicitly disabled/removed, never
/// overwrites a Gateway entry pointing at a different install directory (such as a separate npm
/// install), and pins exact SHA-256 digests of both `scripts/nexus-gateway.mjs` and
/// `dist-gateway/headless.mjs`.
pub fn ensure_installed_gateway_plugin_registered(
    nexus_home: &Path,
) -> Result<Option<String>, ContractError> {
    let pkg_dir = match resolve_installed_gateway_package_dir_detailed() {
        Ok(dir) => dir,
        Err(tried) => {
            let paths = if tried.is_empty() {
                "(no candidate paths found; nexus-gateway not on PATH and NEXUS_GATEWAY_PACKAGE_DIR unset)".to_string()
            } else {
                tried
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            tracing::error!(
                target: "nexus::plugins",
                tried_paths = %paths,
                "could not locate @egregore/nexus-gateway package for plugin auto-registration; tried: {paths}"
            );
            return Ok(None);
        }
    };
    let manifest_path = if pkg_dir.join(PLUGIN_MANIFEST_FILENAME).is_file() {
        pkg_dir.join(PLUGIN_MANIFEST_FILENAME)
    } else {
        pkg_dir.join("nexus-plugin.json.template")
    };
    let meta = fs::symlink_metadata(&manifest_path).map_err(|e| {
        err_internal(format!(
            "cannot inspect Gateway plugin manifest {}: {e}",
            manifest_path.display()
        ))
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(err_invalid(format!(
            "Gateway plugin manifest {} must be a regular non-symlink file",
            manifest_path.display()
        )));
    }
    let bytes = read_regular_file_bounded(&manifest_path, MAX_MANIFEST_BYTES)?;
    let mut manifest: PluginManifest = serde_json::from_slice(&bytes).map_err(|e| {
        err_invalid(format!(
            "invalid Gateway plugin manifest {}: {e}",
            manifest_path.display()
        ))
    })?;
    let bin_rel = validate_relative_path(&manifest.binary)?;
    let bin_path = pkg_dir.join(&bin_rel);
    let headless_rel = Path::new("dist-gateway/headless.mjs");
    let headless_path = pkg_dir.join(headless_rel);
    for required in [&bin_path, &headless_path] {
        let m = fs::symlink_metadata(required).map_err(|e| {
            err_internal(format!(
                "cannot inspect Gateway runtime file {}: {e}",
                required.display()
            ))
        })?;
        if m.file_type().is_symlink() || !m.file_type().is_file() {
            return Err(err_invalid(format!(
                "Gateway runtime file {} must be a regular non-symlink file",
                required.display()
            )));
        }
    }
    let is_real_manifest = manifest_path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == PLUGIN_MANIFEST_FILENAME);
    let bin_digest = sha256_file(&bin_path)?;
    let headless_digest = sha256_file(&headless_path)?;
    let bin_key = bin_rel.to_string_lossy().replace('\\', "/");
    if is_real_manifest {
        for (rel_key, actual) in [
            (bin_key.as_str(), bin_digest.as_str()),
            ("dist-gateway/headless.mjs", headless_digest.as_str()),
        ] {
            if let Some(declared) = manifest.files.get(rel_key) {
                if declared.len() == 64
                    && declared.bytes().all(|b| b.is_ascii_hexdigit())
                    && !actual.eq_ignore_ascii_case(declared)
                {
                    return Err(err_invalid(format!(
                        "Gateway package file '{rel_key}' SHA-256 mismatch against {PLUGIN_MANIFEST_FILENAME}"
                    )));
                }
            }
        }
    }
    let mut files = BTreeMap::new();
    files.insert(bin_key, bin_digest);
    files.insert("dist-gateway/headless.mjs".to_string(), headless_digest);
    manifest.files = files;
    validate_manifest(&manifest)?;

    let mut registry = load_registry(nexus_home)?;
    let pkg_dir_str = pkg_dir.to_string_lossy().into_owned();
    let state_dir = manifest
        .state_dir
        .clone()
        .unwrap_or_else(|| manifest.id.clone());
    validate_state_dir_name(&state_dir)?;

    if let Some(existing) = registry.plugins.get(&manifest.id) {
        // Respect explicit operator disable/remove/uninstall choices.
        if existing.state != PluginState::Enabled {
            return Ok(None);
        }
        // Never overwrite an unrelated Gateway install (e.g. a separate npm installation).
        if !gateway_install_dir_matches_package(&existing.install_dir, &pkg_dir) {
            return Ok(None);
        }
        // Already up to date (exact install_dir and manifest match).
        if existing.install_dir == pkg_dir_str && existing.manifest == manifest {
            return Ok(None);
        }
        let mut updated = existing.clone();
        updated.install_dir = pkg_dir_str;
        updated.state_dir = state_dir;
        updated.manifest = manifest.clone();
        updated.updated_at = now();
        updated.last_failure = None;
        registry.plugins.insert(manifest.id.clone(), updated);
        save_registry(nexus_home, &registry)?;
        return Ok(Some(manifest.id));
    }

    if check_enable_conflicts(&registry, &manifest).is_err() {
        return Ok(None);
    }

    let ts = now();
    let plugin_id = manifest.id.clone();
    let record = PluginRecord {
        id: plugin_id.clone(),
        state: PluginState::Enabled,
        state_dir,
        install_dir: pkg_dir_str,
        activated_binary: None,
        installed_at: ts,
        updated_at: ts,
        last_failure: None,
        origin: None,
        origin_note: None,
        bundled_manifest_digest: None,
        refresh_warning: None,
        manifest,
    };
    registry.plugins.insert(plugin_id.clone(), record);
    save_registry(nexus_home, &registry)?;
    Ok(Some(plugin_id))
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
            display_name: None,
            summary: None,
            tier: PluginTier::Standard,
            cli_subcommand: Some(subcmd.into()),
            commands: Vec::new(),
            binary: format!("bin/{bin_name}"),
            state_dir: Some(id.into()),
            requires: PluginRequires {
                gateway_permissions: Some(GatewayPermissionsRequirement {
                    module: "permissions".into(),
                    min_version: 1,
                }),
                min_nexus_version: Some("8.3.28".into()),
            },
            dependencies: Vec::new(),
            storage: None,
            provides: Vec::new(),
            hooks: vec![],
            lifecycle_states: Vec::new(),
            lifecycle: PluginLifecycleHooks {
                on_enable: on_enable.iter().map(|s| s.to_string()).collect(),
                on_disable: vec![],
                on_upgrade: vec![],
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
    async fn add_enable_disable_remove_lifecycle_and_gate() {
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

    #[test]
    fn capability_binary_id_and_operator_key_dir_resolve_via_registry_and_fail_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let nexus_home = tmp.path().join("home");
        fs::create_dir_all(nexus_home.join("plugins").join("custom-carrier").join("bin")).unwrap();
        let bin_path = nexus_home
            .join("plugins")
            .join("custom-carrier")
            .join("bin")
            .join("carrier");
        fs::write(&bin_path, "#!/bin/sh\necho ok\n").unwrap();
        let digest = sha256_file(&bin_path).unwrap();
        let mut files = BTreeMap::new();
        files.insert("bin/carrier".to_string(), digest);

        let mut reg = PluginRegistryFile::empty();
        reg.plugins.insert(
            "custom-carrier".to_string(),
            PluginRecord {
                id: "custom-carrier".to_string(),
                state: PluginState::Enabled,
                state_dir: "carrier-state".to_string(),
                install_dir: nexus_home
                    .join("plugins")
                    .join("custom-carrier")
                    .to_string_lossy()
                    .into_owned(),
                activated_binary: None,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
                manifest: PluginManifest {
                    schema_version: 2,
                    id: "custom-carrier".to_string(),
                    package: "@example/carrier".to_string(),
                    display_name: None,
                    summary: None,
                    version: "0.3.0".to_string(),
                    tier: PluginTier::Standard,
                    cli_subcommand: None,
                    commands: vec![],
                    binary: "bin/carrier".to_string(),
                    state_dir: Some("carrier-state".to_string()),
                    requires: PluginRequires::default(),
                    dependencies: vec![],
                    storage: None,
                    provides: vec![],
                    hooks: vec![],
                    lifecycle_states: vec![],
                    lifecycle: PluginLifecycleHooks::default(),
                    capabilities: vec![IDENTITIES_CARRIER_CAPABILITY.to_string()],
                    files,
                    provider_protocol: None,
                },
            },
        );
        save_registry(&nexus_home, &reg).unwrap();

        assert_eq!(
            find_enabled_plugin_id_by_capability(&nexus_home, IDENTITIES_CARRIER_CAPABILITY)
                .as_deref(),
            Some("custom-carrier")
        );
        assert_eq!(
            find_enabled_plugin_binary_by_capability(&nexus_home, IDENTITIES_CARRIER_CAPABILITY)
                .as_deref(),
            Some(fs::canonicalize(&bin_path).unwrap().as_path())
        );
        assert_eq!(
            operator_public_key_dir(&nexus_home),
            nexus_home.join("carrier-state")
        );

        // Tampering with the binary causes SHA-256 verification to fail closed.
        fs::write(&bin_path, "#!/bin/sh\necho tampered\n").unwrap();
        assert_eq!(
            find_enabled_plugin_binary_by_capability(&nexus_home, IDENTITIES_CARRIER_CAPABILITY),
            None
        );

        // An intermediate symlinked directory escaping install_dir fails closed even with a matching SHA-256.
        #[cfg(unix)]
        {
            let outside_dir = tmp.path().join("outside-bin");
            fs::create_dir_all(&outside_dir).unwrap();
            let outside_bin = outside_dir.join("carrier");
            fs::write(&outside_bin, "#!/bin/sh\necho ok\n").unwrap();
            let bin_dir = nexus_home.join("plugins").join("custom-carrier").join("bin");
            fs::remove_dir_all(&bin_dir).unwrap();
            std::os::unix::fs::symlink(&outside_dir, &bin_dir).unwrap();
            assert_eq!(
                find_enabled_plugin_binary_by_capability(
                    &nexus_home,
                    IDENTITIES_CARRIER_CAPABILITY,
                ),
                None
            );
        }
    }

    #[test]
    fn mcp_hub_ipc_endpoint_path_matches_platform_contract() {
        let unix = mcp_hub_ipc_endpoint_path_for_platform(Path::new("/tmp/nexus-home/mcp-hub"), false);
        assert_eq!(unix, PathBuf::from("/tmp/nexus-home/mcp-hub/hub.sock"));

        let expected_win = PathBuf::from(r"\\.\pipe\nexus-mcp-hub-ipc-2eb437dbe168c9be");
        let win_a = mcp_hub_ipc_endpoint_path_for_platform(Path::new(r"C:\Users\Dev\.nexus\mcp-hub"), true);
        let win_b = mcp_hub_ipc_endpoint_path_for_platform(Path::new("c:/users/dev/.nexus/mcp-hub/"), true);
        assert_eq!(win_a, expected_win);
        assert_eq!(win_b, expected_win);
    }

    fn seed_valid_gateway_pkg(pkg_dir: &Path) {
        fs::create_dir_all(pkg_dir.join("scripts")).unwrap();
        fs::create_dir_all(pkg_dir.join("dist-gateway")).unwrap();
        fs::write(pkg_dir.join("scripts").join("nexus-gateway.mjs"), "// gw\n").unwrap();
        fs::write(pkg_dir.join("dist-gateway").join("headless.mjs"), "// headless\n").unwrap();
        fs::write(pkg_dir.join("nexus-plugin.json.template"), "{}\n").unwrap();
    }

    #[test]
    fn gateway_package_dir_from_script_handles_unix_symlink_and_windows_cmd_prefix() {
        let tmp = tempfile::tempdir().unwrap();

        // 1. Windows npm global prefix layout: `<prefix>/nexus-gateway.cmd` alongside
        //    `<prefix>/node_modules/@egregore/nexus-gateway`.
        let win_prefix = tmp.path().join("win-npm");
        let win_gw = win_prefix
            .join("node_modules")
            .join("@egregore")
            .join("nexus-gateway");
        seed_valid_gateway_pkg(&win_gw);
        let win_cmd = win_prefix.join("nexus-gateway.cmd");
        fs::write(
            &win_cmd,
            "@ECHO off\r\n\"%~dp0\\node_modules\\@egregore\\nexus-gateway\\scripts\\nexus-gateway.mjs\" %*\r\n",
        )
        .unwrap();
        assert_eq!(
            gateway_package_dir_from_script(&win_cmd),
            Some(fs::canonicalize(&win_gw).unwrap())
        );

        // Also works when `.cmd` shim body does not reference node_modules directly (prefix lookup).
        let win_cmd_plain = win_prefix.join("nexus-gateway-plain.cmd");
        fs::write(&win_cmd_plain, "@ECHO off\r\necho gw\r\n").unwrap();
        assert_eq!(
            gateway_package_dir_from_script(&win_cmd_plain),
            Some(fs::canonicalize(&win_gw).unwrap())
        );

        // 2. Unix symlink layout: `<prefix>/bin/nexus-gateway` -> `<prefix>/lib/node_modules/@egregore/nexus/bin/nexus-gateway.mjs`
        #[cfg(unix)]
        {
            let unix_prefix = tmp.path().join("unix-npm");
            let unix_nexus_pkg = unix_prefix
                .join("lib")
                .join("node_modules")
                .join("@egregore")
                .join("nexus");
            let unix_gw = unix_nexus_pkg
                .join("node_modules")
                .join("@egregore")
                .join("nexus-gateway");
            seed_valid_gateway_pkg(&unix_gw);
            fs::create_dir_all(unix_nexus_pkg.join("bin")).unwrap();
            let target_script = unix_nexus_pkg.join("bin").join("nexus-gateway.mjs");
            fs::write(&target_script, "#!/usr/bin/env node\n").unwrap();
            fs::create_dir_all(unix_prefix.join("bin")).unwrap();
            let symlink = unix_prefix.join("bin").join("nexus-gateway");
            std::os::unix::fs::symlink(&target_script, &symlink).unwrap();
            assert_eq!(
                gateway_package_dir_from_script(&symlink),
                Some(fs::canonicalize(&unix_gw).unwrap())
            );
        }

        // 3. Missing layout records tried candidate paths rather than silently returning empty.
        let empty_dir = tmp.path().join("empty").join("bin");
        fs::create_dir_all(&empty_dir).unwrap();
        let missing_launcher = empty_dir.join("nexus-gateway.cmd");
        fs::write(&missing_launcher, "@ECHO off\r\n").unwrap();
        let mut tried = Vec::new();
        assert_eq!(
            gateway_package_dir_from_script_with_tried(&missing_launcher, &mut tried),
            None
        );
        assert!(!tried.is_empty(), "must record candidate paths tried");
    }

    #[test]
    fn lifecycle_hook_env_allowlists_windows_system_vars_without_leaking_secrets() {
        let source = vec![
            ("Path".to_string(), r"C:\Program Files\nodejs".to_string()),
            ("SYSTEMROOT".to_string(), r"C:\Windows".to_string()),
            ("windir".to_string(), r"C:\Windows".to_string()),
            ("USERPROFILE".to_string(), r"C:\Users\alice".to_string()),
            ("APPDATA".to_string(), r"C:\Users\alice\AppData\Roaming".to_string()),
            ("LOCALAPPDATA".to_string(), r"C:\Users\alice\AppData\Local".to_string()),
            ("TEMP".to_string(), r"C:\Users\alice\AppData\Local\Temp".to_string()),
            ("TMP".to_string(), r"C:\Users\alice\AppData\Local\Temp".to_string()),
            ("COMSPEC".to_string(), r"C:\Windows\System32\cmd.exe".to_string()),
            ("OPENAI_API_KEY".to_string(), "sk-secret".to_string()),
            ("ANTHROPIC_API_KEY".to_string(), "sk-ant-secret".to_string()),
        ];

        let win = lifecycle_hook_env_entries(
            &source,
            true,
            Path::new(r"C:\Users\alice\.nexus"),
            Path::new(r"C:\bin\nexus.exe"),
            &[("NEXUS_PLUGIN_DB_TOKEN", "tok_123")],
        );
        let win_map: std::collections::HashMap<_, _> = win.into_iter().collect();
        assert_eq!(win_map.get("PATH").map(String::as_str), Some(r"C:\Program Files\nodejs"));
        assert_eq!(win_map.get("SystemRoot").map(String::as_str), Some(r"C:\Windows"));
        assert_eq!(win_map.get("WINDIR").map(String::as_str), Some(r"C:\Windows"));
        assert_eq!(win_map.get("USERPROFILE").map(String::as_str), Some(r"C:\Users\alice"));
        assert_eq!(win_map.get("TEMP").map(String::as_str), Some(r"C:\Users\alice\AppData\Local\Temp"));
        assert_eq!(win_map.get("COMSPEC").map(String::as_str), Some(r"C:\Windows\System32\cmd.exe"));
        assert_eq!(win_map.get("NEXUS_HOME").map(String::as_str), Some(r"C:\Users\alice\.nexus"));
        assert_eq!(win_map.get("NEXUS_BIN").map(String::as_str), Some(r"C:\bin\nexus.exe"));
        assert_eq!(win_map.get("NEXUS_PLUGIN_DB_TOKEN").map(String::as_str), Some("tok_123"));
        assert!(!win_map.contains_key("OPENAI_API_KEY"));
        assert!(!win_map.contains_key("ANTHROPIC_API_KEY"));

        // Unix stays strictly case-sensitive and excludes Windows-only variables.
        let unix = lifecycle_hook_env_entries(
            &source,
            false,
            Path::new("/home/alice/.nexus"),
            Path::new("/usr/bin/nexus"),
            &[],
        );
        let unix_map: std::collections::HashMap<_, _> = unix.into_iter().collect();
        assert!(!unix_map.contains_key("SystemRoot"));
        assert!(!unix_map.contains_key("USERPROFILE"));
        assert!(!unix_map.contains_key("OPENAI_API_KEY"));
    }

    #[test]
    fn bundled_refresh_rolls_back_first_shim_on_failure_after_first_write() {
        let tmp = tempfile::tempdir().unwrap();
        let nexus_home = tmp.path().join("home");
        fs::create_dir_all(&nexus_home).unwrap();

        let write_entry = |root: &Path, id: &str, bytes: &[u8]| -> PluginManifest {
            let dir = root.join(id);
            let bin_rel = format!("bin/nexus-{id}");
            let bin_path = dir.join(&bin_rel);
            fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
            fs::write(&bin_path, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
            }
            let digest = hex::encode(Sha256::digest(bytes));
            let val = serde_json::json!({
                "schemaVersion": 1,
                "id": id,
                "package": format!("nexus-{id}"),
                "version": "0.1.0",
                "commands": [
                    { "name": "pair-first", "description": "First command", "args": [] },
                    { "name": "pair-second", "description": "Second command", "args": [] }
                ],
                "binary": bin_rel,
                "stateDir": id,
                "files": { bin_rel: digest },
            });
            let manifest: PluginManifest = serde_json::from_value(val).unwrap();
            fs::write(
                dir.join(PLUGIN_MANIFEST_FILENAME),
                serde_json::to_vec_pretty(&manifest).unwrap(),
            )
            .unwrap();
            manifest
        };

        let initial_bundle = tmp.path().join("initial");
        let _m_old = write_entry(&initial_bundle, "pair", b"#!/bin/sh\necho pair-old\n");
        let installed = ensure_bundled_plugins_registered(&nexus_home, Some(&initial_bundle)).unwrap();
        assert_eq!(installed, vec!["pair".to_string()]);

        let next_bundle = tmp.path().join("next");
        let m_new = write_entry(&next_bundle, "pair", b"#!/bin/sh\necho pair-new\n");
        let mut reg = load_registry(&nexus_home).unwrap();
        let existing = reg.plugins["pair"].clone();
        let plugins_dir = plugins_root(&nexus_home);
        let install_dir = plugins_dir.join("pair");

        let old_raw = serde_json::to_value(&existing.manifest).unwrap();
        let new_raw = serde_json::to_value(&m_new).unwrap();
        let err = refresh_existing_bundled_plugin_inner(
            &nexus_home,
            &mut reg,
            &existing,
            &next_bundle.join("pair"),
            &plugins_dir,
            &install_dir,
            m_new,
            Some(&old_raw),
            &new_raw,
            Some(0), // fail immediately after writing shim 0 (pair-first)
        )
        .expect_err("simulated post-first-shim failure must return error");
        assert!(err.message.contains("simulated failure after updating shim"));

        // Both shims, installed binary, and registry must be restored to exact initial state.
        assert_eq!(
            fs::read(nexus_home.join("bin/nexus-pair-first")).unwrap(),
            b"#!/bin/sh\necho pair-old\n"
        );
        assert_eq!(
            fs::read(nexus_home.join("bin/nexus-pair-second")).unwrap(),
            b"#!/bin/sh\necho pair-old\n"
        );
        assert_eq!(
            fs::read(install_dir.join("bin/nexus-pair")).unwrap(),
            b"#!/bin/sh\necho pair-old\n"
        );
        assert_eq!(
            load_registry(&nexus_home).unwrap().plugins["pair"].manifest,
            existing.manifest
        );
    }
}
