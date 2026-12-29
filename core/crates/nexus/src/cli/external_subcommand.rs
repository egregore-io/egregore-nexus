//! Manifest-gated plugin CLI command routing (T-1866 Slice 8b).
//!
//! Core rules:
//! 1. Route `nexus <cmd> ...` ONLY when an ENABLED plugin in `$NEXUS_HOME/plugins/registry.json`
//!    declares `<cmd>` in its manifest (`commands` or legacy `cliSubcommand`). PATH and executable
//!    sibling directory searches are completely removed so stray `nexus-*` binaries can never be
//!    executed or resurrect a disabled plugin.
//! 2. Built-in subcommands and aliases can never be shadowed.
//! 3. Every target binary and its parent directory are verified before execution (no symlinks,
//!    regular executable file, owned by current user or root, not group- or world-writable, plus
//!    SHA-256 verification against `manifest.files`).
//! 4. Per-command and per-subcommand `tier` (`agent` | `admin` | `operator`) and `permission`
//!    requirements are enforced BEFORE spawning the plugin binary.
//! 5. Every routed or denied invocation is logged with `plugin_id`, `command`, `subcommand`,
//!    `trace_id`, `duration_ms`, and `exit_code` (never logging raw CLI arguments).

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::time::Instant;

use clap::CommandFactory;
use nexus_contracts::{ContractError, RegisterRequest, Tier};

use crate::cli::plugin_registry::{
    self, PluginCommandSpec, PluginCommandTier, PluginRecord, PluginState,
};
use crate::cli::Cli;

/// Resolved manifest-declared plugin CLI command ready for permission verification and execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPluginCommand {
    pub plugin_id: String,
    pub plugin_version: String,
    pub command: PluginCommandSpec,
    pub binary: PathBuf,
}

/// Result of per-command / per-subcommand caller authorization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedPluginInvocation {
    pub matched_subcommand: Option<String>,
    pub required_tier: PluginCommandTier,
    pub required_permission: Option<String>,
    pub caller_kind: &'static str,
}

/// Error returned when a manifest-declared plugin command fails safety, authorization, or spawn checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalSubcommandError {
    UnsafePath {
        path: PathBuf,
        reason: String,
    },
    PermissionDenied {
        plugin_id: String,
        command: String,
        subcommand: Option<String>,
        required_tier: PluginCommandTier,
        required_permission: Option<String>,
        reason: String,
    },
    SpawnFailed {
        path: PathBuf,
        reason: String,
    },
}

impl fmt::Display for ExternalSubcommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsafePath { path, reason } => {
                write!(
                    f,
                    "refusing to execute plugin command binary {}: {}",
                    path.display(),
                    reason
                )
            }
            Self::PermissionDenied {
                plugin_id,
                command,
                subcommand,
                required_tier,
                required_permission,
                reason,
            } => {
                let target = match subcommand {
                    Some(sub) => format!("nexus {command} {sub}"),
                    None => format!("nexus {command}"),
                };
                match required_permission {
                    Some(perm) => write!(
                        f,
                        "permission denied for '{target}' (plugin '{plugin_id}' requires tier '{}' / permission '{perm}'): {reason}",
                        required_tier.as_str()
                    ),
                    None => write!(
                        f,
                        "permission denied for '{target}' (plugin '{plugin_id}' requires tier '{}'): {reason}",
                        required_tier.as_str()
                    ),
                }
            }
            Self::SpawnFailed { path, reason } => {
                write!(
                    f,
                    "failed to execute plugin command binary {}: {}",
                    path.display(),
                    reason
                )
            }
        }
    }
}

impl std::error::Error for ExternalSubcommandError {}

/// Validate an external subcommand token strictly against `^[a-z0-9][a-z0-9-]{0,31}$`.
pub fn is_valid_external_subcommand_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Return true if `name` matches any built-in `nexus` subcommand or alias.
pub fn is_builtin_subcommand(name: &str) -> bool {
    if matches!(name, "daemon" | "mux-host" | "help") {
        return true;
    }
    let cmd = Cli::command();
    for sub in cmd.get_subcommands() {
        if sub.get_name() == name || sub.get_all_aliases().any(|alias| alias == name) {
            return true;
        }
    }
    false
}

fn external_binary_name(subcommand: &str) -> String {
    #[cfg(windows)]
    {
        format!("nexus-{subcommand}.exe")
    }
    #[cfg(not(windows))]
    {
        format!("nexus-{subcommand}")
    }
}

#[cfg(unix)]
fn check_dir_safe(dir: &Path, refuse_symlink: bool) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let meta = if refuse_symlink {
        let sym = fs::symlink_metadata(dir)
            .map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?;
        if sym.file_type().is_symlink() {
            return Err(format!("parent directory {} is a symlink", dir.display()));
        }
        sym
    } else {
        fs::metadata(dir).map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?
    };
    if !meta.is_dir() {
        return Err(format!("parent path {} is not a directory", dir.display()));
    }
    let me = unsafe { libc::geteuid() };
    let uid = meta.uid();
    if uid != me && uid != 0 {
        return Err(format!(
            "parent directory {} is owned by unexpected uid {uid}",
            dir.display()
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o022) != 0 {
        return Err(format!(
            "parent directory {} is group- or world-writable (mode {:04o})",
            dir.display(),
            mode
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_dir_safe(dir: &Path, refuse_symlink: bool) -> Result<(), String> {
    let meta = if refuse_symlink {
        let sym = fs::symlink_metadata(dir)
            .map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?;
        if sym.file_type().is_symlink() {
            return Err(format!("parent directory {} is a symlink", dir.display()));
        }
        sym
    } else {
        fs::metadata(dir).map_err(|err| format!("stat parent dir {}: {err}", dir.display()))?
    };
    if !meta.is_dir() {
        return Err(format!("parent path {} is not a directory", dir.display()));
    }
    Ok(())
}

#[cfg(unix)]
fn check_binary_safe(candidate: &Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let meta = fs::symlink_metadata(candidate)
        .map_err(|err| format!("lstat {}: {err}", candidate.display()))?;
    if meta.file_type().is_symlink() {
        return Err("symlinks are refused for plugin command binaries".into());
    }
    if !meta.file_type().is_file() {
        return Err("target is not a regular file".into());
    }
    let me = unsafe { libc::geteuid() };
    let uid = meta.uid();
    if uid != me && uid != 0 {
        return Err(format!("binary is owned by unexpected uid {uid}"));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o022) != 0 {
        return Err(format!(
            "binary is group- or world-writable (mode {:04o})",
            mode
        ));
    }
    if (mode & 0o111) == 0 {
        return Err(format!("binary is not executable (mode {:04o})", mode));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_binary_safe(candidate: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(candidate)
        .map_err(|err| format!("lstat {}: {err}", candidate.display()))?;
    if meta.file_type().is_symlink() {
        return Err("symlinks are refused for plugin command binaries".into());
    }
    if !meta.file_type().is_file() {
        return Err("target is not a regular file".into());
    }
    Ok(())
}

/// Canonicalize the running `nexus` executable path (resolving any symlink chain such as
/// `~/.local/bin/nexus -> .../runtime/bin/nexus`) for exporting `NEXUS_BIN`.
pub fn resolved_exe_path(raw_exe: Option<&Path>) -> Option<PathBuf> {
    let raw = raw_exe?;
    Some(fs::canonicalize(raw).unwrap_or_else(|_| raw.to_path_buf()))
}

fn verify_candidate_binary(
    candidate: &Path,
    parent_dir: &Path,
    expected_digest: Option<&str>,
) -> Result<(), ExternalSubcommandError> {
    check_dir_safe(parent_dir, true).map_err(|reason| ExternalSubcommandError::UnsafePath {
        path: candidate.to_path_buf(),
        reason,
    })?;
    check_binary_safe(candidate).map_err(|reason| ExternalSubcommandError::UnsafePath {
        path: candidate.to_path_buf(),
        reason,
    })?;
    if let Some(expected) = expected_digest {
        let actual = plugin_registry::sha256_file(candidate).map_err(|e| {
            ExternalSubcommandError::UnsafePath {
                path: candidate.to_path_buf(),
                reason: e.message,
            }
        })?;
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(ExternalSubcommandError::UnsafePath {
                path: candidate.to_path_buf(),
                reason: format!(
                    "SHA-256 digest mismatch (expected {expected}, got {actual})"
                ),
            });
        }
    }
    Ok(())
}

fn resolve_verified_binary_for_record(
    nexus_home: &Path,
    rec: &PluginRecord,
    command_name: &str,
) -> Result<PathBuf, ExternalSubcommandError> {
    let bin_rel = plugin_registry::validate_relative_path(&rec.manifest.binary).map_err(|e| {
        ExternalSubcommandError::UnsafePath {
            path: PathBuf::from(&rec.manifest.binary),
            reason: e.message,
        }
    })?;
    let bin_key = bin_rel.to_string_lossy().into_owned();
    let expected_digest = rec.manifest.files.get(&bin_key).map(String::as_str);
    if rec.manifest.schema_version >= 2 && expected_digest.is_none() {
        return Err(ExternalSubcommandError::UnsafePath {
            path: PathBuf::from(&rec.manifest.binary),
            reason: format!(
                "manifest v2 plugin '{}' is missing SHA-256 digest for '{}'",
                rec.id, bin_key
            ),
        });
    }

    // 1. Prefer activated shim in `$NEXUS_HOME/bin/nexus-<cmd>` when present.
    let home_bin = nexus_home.join("bin");
    let shim = home_bin.join(external_binary_name(command_name));
    match fs::symlink_metadata(&shim) {
        Ok(_) => {
            verify_candidate_binary(&shim, &home_bin, expected_digest)?;
            return Ok(shim);
        }
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) => {}
        Err(err) => {
            return Err(ExternalSubcommandError::UnsafePath {
                path: shim,
                reason: format!("cannot inspect plugin command shim: {err}"),
            });
        }
    }

    // 2. Fall back to the plugin's verified staged binary inside `$NEXUS_HOME/plugins/<id>/`.
    // Fail closed on canonicalization errors and enforce strict confinement for BOTH
    // `installDir` (inside `plugins_root`) AND `staged` (inside `installDir`, blocking any
    // intermediate symlink inside `bin_rel`).
    let install_dir = PathBuf::from(&rec.install_dir);
    let staged = install_dir.join(&bin_rel);
    let plugins_root = plugin_registry::plugins_root(nexus_home);
    let canon_root = fs::canonicalize(&plugins_root).map_err(|err| {
        ExternalSubcommandError::UnsafePath {
            path: staged.clone(),
            reason: format!(
                "cannot canonicalize plugins root '{}': {err}",
                plugins_root.display()
            ),
        }
    })?;
    let canon_install = fs::canonicalize(&install_dir).map_err(|err| {
        ExternalSubcommandError::UnsafePath {
            path: staged.clone(),
            reason: format!(
                "cannot canonicalize plugin '{}' installDir '{}': {err}",
                rec.id,
                install_dir.display()
            ),
        }
    })?;
    if !canon_install.starts_with(&canon_root) {
        return Err(ExternalSubcommandError::UnsafePath {
            path: staged,
            reason: format!(
                "plugin '{}' installDir '{}' escapes {}",
                rec.id,
                install_dir.display(),
                plugins_root.display()
            ),
        });
    }
    let staged_parent = staged
        .parent()
        .ok_or_else(|| ExternalSubcommandError::UnsafePath {
            path: staged.clone(),
            reason: "staged plugin binary has no parent directory".into(),
        })?;
    match fs::symlink_metadata(&staged) {
        Ok(_) => {
            verify_candidate_binary(&staged, staged_parent, expected_digest)?;
            let canon_staged = fs::canonicalize(&staged).map_err(|err| {
                ExternalSubcommandError::UnsafePath {
                    path: staged.clone(),
                    reason: format!("cannot canonicalize staged plugin binary: {err}"),
                }
            })?;
            if !canon_staged.starts_with(&canon_install) {
                return Err(ExternalSubcommandError::UnsafePath {
                    path: staged,
                    reason: format!(
                        "plugin '{}' binary '{}' escapes installDir '{}'",
                        rec.id,
                        canon_staged.display(),
                        canon_install.display()
                    ),
                });
            }
            Ok(staged)
        }
        Err(err) => Err(ExternalSubcommandError::UnsafePath {
            path: staged,
            reason: format!("declared plugin binary unavailable: {err}"),
        }),
    }
}

/// Strictly manifest-gated resolution: resolves `name` ONLY when an ENABLED plugin in
/// `$NEXUS_HOME/plugins/registry.json` declares `name` in its manifest (`commands` or legacy
/// `cliSubcommand`). Never searches `PATH` or executable sibling directories.
pub fn resolve_manifest_plugin_command(
    nexus_home: &Path,
    name: &str,
) -> Result<Option<ResolvedPluginCommand>, ExternalSubcommandError> {
    if !is_valid_external_subcommand_name(name) || is_builtin_subcommand(name) {
        return Ok(None);
    }
    let Ok(reg) = plugin_registry::load_registry(nexus_home) else {
        return Ok(None);
    };
    for rec in reg.plugins.values() {
        if rec.state != PluginState::Enabled {
            continue;
        }
        if let Some(cmd_spec) = rec
            .manifest
            .effective_commands()
            .into_iter()
            .find(|c| c.name == name)
        {
            let binary = resolve_verified_binary_for_record(nexus_home, rec, name)?;
            return Ok(Some(ResolvedPluginCommand {
                plugin_id: rec.id.clone(),
                plugin_version: rec.manifest.version.clone(),
                command: cmd_spec,
                binary,
            }));
        }
    }
    Ok(None)
}

fn normalize_permission(perm: Option<&str>) -> Option<&str> {
    perm.map(str::trim).filter(|p| !p.is_empty())
}

fn policy_strictness_key(tier: PluginCommandTier, perm: Option<&str>) -> (u8, u8) {
    let tier_rank = match tier {
        PluginCommandTier::Agent => 0,
        PluginCommandTier::Admin => 1,
        PluginCommandTier::Operator => 2,
    };
    let perm_rank = match perm {
        None => 0,
        Some(p) if p.starts_with("operator:") => 3,
        Some(p) if p.starts_with("admin:") => 1,
        Some(_) => 2,
    };
    let eff_rank = if tier_rank == 2 || perm_rank == 3 {
        3 // strict operator
    } else if perm_rank == 2 {
        2 // explicit custom permission (fail-closed for non-operator unless granted)
    } else if tier_rank == 1 || perm_rank == 1 {
        1 // admin
    } else {
        0 // agent
    };
    (eff_rank, tier_rank.max(perm_rank))
}

/// Determine the effective `(matched_subcommand, required_tier, required_permission)` for a
/// plugin CLI invocation from its manifest `commands` entry and trailing arguments.
///
/// Scans across ALL non-flag tokens in `trailing_args` (never stopping at leading flags like
/// `--json`, `-v`, `--flag val`, or `--`) and picks the strictest matching declared subcommand
/// so leading flags can never downgrade a declared subcommand's tier or permission gate.
pub fn resolve_effective_command_policy<'a>(
    cmd: &'a PluginCommandSpec,
    trailing_args: &[String],
) -> (Option<&'a str>, PluginCommandTier, Option<&'a str>) {
    let base_perm = normalize_permission(cmd.permission.as_deref());
    let mut best: Option<(&'a str, PluginCommandTier, Option<&'a str>, (u8, u8))> = None;

    for arg in trailing_args {
        if arg.starts_with('-') {
            continue;
        }
        if let Some(sub) = cmd.subcommands.iter().find(|s| s.name == *arg) {
            let sub_tier = sub.tier.unwrap_or(cmd.tier);
            let sub_perm = normalize_permission(sub.permission.as_deref()).or(base_perm);
            let key = policy_strictness_key(sub_tier, sub_perm);
            if best.is_none_or(|(_, _, _, prev_key)| key > prev_key) {
                best = Some((sub.name.as_str(), sub_tier, sub_perm, key));
            }
        }
    }

    if let Some((name, tier, perm, _)) = best {
        (Some(name), tier, perm)
    } else {
        (None, cmd.tier, base_perm)
    }
}

/// Authoritatively resolve an agent caller's `Tier` via the live Nexus daemon IPC
/// (`plugin.cli.verify_caller_tier`), which enforces handle-binding provenance, verifies the
/// caller's `client_key` against live `Sessions`, and applies operator-signed `SessionBindings`
/// tiers and key revocations. NEVER trusts the untrusted `NEXUS_TIER` environment variable.
/// Returns `None` (fail closed) when the daemon is unavailable, the `client_key` is unknown or
/// mismatched, or verification fails for any reason.
pub fn verify_caller_tier_via_daemon(nexus_home: &Path, reg: &RegisterRequest) -> Option<Tier> {
    if reg.client_key.trim().is_empty() {
        return None;
    }
    let endpoint = crate::daemon::daemon_ipc::read_daemon_ipc_endpoint(nexus_home)?;
    let req = nexus_contracts::DaemonIpcRequest {
        version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: endpoint.token,
        caller: Some(nexus_contracts::DaemonIpcCaller {
            name: reg.name.clone(),
            project: reg.project.clone(),
            session_id: None,
            agent_id: reg.agent_id.as_ref().map(|a| a.0.clone()),
            runtime_id: None,
            client_key: Some(reg.client_key.clone()),
            kind: reg.kind.unwrap_or(nexus_contracts::Kind::Agent),
            locality: reg.locality,
            access: reg.access.clone(),
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        }),
        call: nexus_contracts::DaemonIpcCall::Query {
            method: "plugin.cli.verify_caller_tier".into(),
            params: serde_json::json!({}),
        },
    };
    let nexus_home_owned = nexus_home.to_path_buf();
    let rpc_fn = async move {
        let resp = crate::daemon::daemon_ipc::call_daemon_ipc(
            &nexus_home_owned,
            req,
            std::time::Duration::from_secs(2),
        )
        .await
        .ok()?;
        if resp.error.is_some() {
            return None;
        }
        let result = resp.result?;
        if result.get("verified").and_then(|v| v.as_bool()) != Some(true) {
            return None;
        }
        let tier_str = result.get("tier").and_then(|v| v.as_str())?;
        Some(Tier::from_stored(tier_str))
    };

    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| handle.block_on(rpc_fn))
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()?;
        rt.block_on(rpc_fn)
    }
}

/// Enforce per-command and per-subcommand `tier` and `permission` gates BEFORE spawning the
/// plugin binary.
///
/// Security invariants (fail-closed):
/// - `NEXUS_TIER` on `RegisterRequest` is NEVER trusted; `Admin`/`System` agent access requires
///   `verified_agent_tier` resolved authoritatively from `nexus.db` (or verified local operator).
/// - `operator` tier and `operator:*` permissions require a verified local human operator (`Ok(None)`).
/// - `admin` tier and `admin:*` permissions require a verified local human operator or a
///   DB-verified `Admin`/`System` agent.
/// - Any other declared non-empty `permission` (e.g. `accounts:write`) fails closed for all
///   non-operator callers (including normal/admin agents and agent shells) unless an explicit
///   grant exists.
pub fn authorize_plugin_command(
    plugin_id: &str,
    cmd: &PluginCommandSpec,
    trailing_args: &[String],
    caller: Result<Option<&RegisterRequest>, &ContractError>,
    verified_agent_tier: Option<Tier>,
) -> Result<AuthorizedPluginInvocation, ExternalSubcommandError> {
    let (matched_sub, required_tier, required_perm) =
        resolve_effective_command_policy(cmd, trailing_args);
    let requires_strict_operator = required_tier == PluginCommandTier::Operator
        || required_perm.is_some_and(|p| p.starts_with("operator:"));
    let requires_admin_perm = required_perm.is_some_and(|p| p.starts_with("admin:"));
    let requires_custom_perm = required_perm
        .is_some_and(|p| !p.starts_with("operator:") && !p.starts_with("admin:"));

    let deny = |reason: String| ExternalSubcommandError::PermissionDenied {
        plugin_id: plugin_id.to_string(),
        command: cmd.name.clone(),
        subcommand: matched_sub.map(str::to_string),
        required_tier,
        required_permission: required_perm.map(str::to_string),
        reason,
    };

    let caller_kind = if requires_strict_operator {
        match caller {
            Ok(None) => "operator",
            Ok(Some(reg)) => {
                let caller_label = reg
                    .name
                    .as_deref()
                    .or_else(|| reg.agent_id.as_ref().map(|a| a.0.as_str()))
                    .unwrap_or("<unnamed>");
                return Err(deny(format!(
                    "agent session '{caller_label}' cannot run operator-only command"
                )));
            }
            Err(err) => {
                return Err(deny(err.message.clone()));
            }
        }
    } else if requires_custom_perm {
        let perm = required_perm.unwrap_or_default();
        match caller {
            Ok(None) => "operator",
            Ok(Some(reg)) => {
                let caller_label = reg
                    .name
                    .as_deref()
                    .or_else(|| reg.agent_id.as_ref().map(|a| a.0.as_str()))
                    .unwrap_or("<unnamed>");
                return Err(deny(format!(
                    "caller '{caller_label}' lacks verified permission '{perm}'"
                )));
            }
            Err(err) => {
                return Err(deny(format!(
                    "unverified caller lacks required permission '{perm}': {}",
                    err.message
                )));
            }
        }
    } else if required_tier == PluginCommandTier::Admin || requires_admin_perm {
        match caller {
            Ok(None) => "operator",
            Ok(Some(_)) if verified_agent_tier == Some(Tier::Admin) => "admin_agent",
            Ok(Some(reg)) => {
                let caller_label = reg
                    .name
                    .as_deref()
                    .or_else(|| reg.agent_id.as_ref().map(|a| a.0.as_str()))
                    .unwrap_or("<unnamed>");
                let actual = verified_agent_tier.map_or("unverified", Tier::token);
                return Err(deny(format!(
                    "agent '{caller_label}' has authoritative tier '{actual}', which does not satisfy 'admin'"
                )));
            }
            Err(err) => {
                return Err(deny(err.message.clone()));
            }
        }
    } else {
        match caller {
            Ok(None) => "operator",
            Ok(Some(_)) => "agent",
            Err(_) => "agent_shell",
        }
    };

    Ok(AuthorizedPluginInvocation {
        matched_subcommand: matched_sub.map(str::to_string),
        required_tier,
        required_permission: required_perm.map(str::to_string),
        caller_kind,
    })
}

/// Format the `Plugin Commands:` section appended to `nexus --help` from all ENABLED plugins'
/// manifest `commands` (or legacy `cliSubcommand`). Returns `None` when no enabled plugin
/// declares any CLI command.
pub fn format_plugin_commands_help(nexus_home: &Path) -> Option<String> {
    let entries = plugin_registry::enabled_plugin_commands(nexus_home);
    if entries.is_empty() {
        return None;
    }
    let mut lines = Vec::new();
    lines.push("Plugin Commands:".to_string());
    for (plugin_id, _label, cmd) in entries {
        let tier_tag = match cmd.tier {
            PluginCommandTier::Agent => String::new(),
            PluginCommandTier::Admin => " [admin]".to_string(),
            PluginCommandTier::Operator => " [operator]".to_string(),
        };
        lines.push(format!(
            "  {:<16} {} [plugin: {}]{}",
            cmd.name, cmd.description, plugin_id, tier_tag
        ));
        for sub in &cmd.subcommands {
            let eff_tier = sub.tier.unwrap_or(cmd.tier);
            let sub_tier_tag = match eff_tier {
                PluginCommandTier::Agent => String::new(),
                PluginCommandTier::Admin => " [admin]".to_string(),
                PluginCommandTier::Operator => " [operator]".to_string(),
            };
            lines.push(format!(
                "    {:<14} {}{}",
                sub.name, sub.description, sub_tier_tag
            ));
        }
    }
    Some(lines.join("\n"))
}

fn resolve_or_mint_trace_id() -> String {
    if let Ok(raw) = std::env::var("NEXUS_TRACE_ID") {
        let trimmed = raw.trim();
        if !trimmed.is_empty()
            && trimmed.len() <= 64
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return trimmed.to_string();
        }
    }
    format!("trc_{}", uuid::Uuid::new_v4().simple())
}

#[allow(clippy::too_many_arguments)]
fn log_plugin_cli_call(
    nexus_home: &Path,
    event: &str,
    resolved: &ResolvedPluginCommand,
    subcommand: Option<&str>,
    required_tier: PluginCommandTier,
    required_permission: Option<&str>,
    caller_kind: &str,
    trace_id: &str,
    duration_ms: i64,
    exit_code: i32,
    error_message: Option<&str>,
) {
    let ok = exit_code == 0 && error_message.is_none();
    if ok {
        tracing::info!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = %event,
            plugin_id = %resolved.plugin_id,
            command = %resolved.command.name,
            subcommand = subcommand.unwrap_or(""),
            trace_id = %trace_id,
            duration_ms,
            exit_code,
            "routed plugin CLI command"
        );
    } else {
        tracing::warn!(
            target: nexus_common::STRUCTURED_EVENT_TARGET,
            event = %event,
            plugin_id = %resolved.plugin_id,
            command = %resolved.command.name,
            subcommand = subcommand.unwrap_or(""),
            trace_id = %trace_id,
            duration_ms,
            exit_code,
            error = error_message.unwrap_or(""),
            "plugin CLI command failed or denied"
        );
    }

    let level = if ok {
        nexus_common::LogLevel::Info
    } else {
        nexus_common::LogLevel::Warn
    };
    let msg = match subcommand {
        Some(sub) => format!(
            "plugin '{}' routed 'nexus {} {}' (exit={exit_code}, duration_ms={duration_ms})",
            resolved.plugin_id, resolved.command.name, sub
        ),
        None => format!(
            "plugin '{}' routed 'nexus {}' (exit={exit_code}, duration_ms={duration_ms})",
            resolved.plugin_id, resolved.command.name
        ),
    };
    let mut rec = nexus_common::StructuredLogRecord::new(
        level,
        "cli",
        event,
        msg,
        std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into()),
    );
    rec.trace_id = Some(trace_id.to_string());
    rec.duration_ms = Some(duration_ms);
    rec.outcome = Some(if ok {
        nexus_common::LogOutcome::Ok
    } else {
        nexus_common::LogOutcome::Fail
    });
    if let Some(err) = error_message {
        rec.error = Some(nexus_common::LogErrorDetail {
            kind: if event == "plugin.cli.denied" {
                "permission_denied".into()
            } else {
                "plugin_cli_error".into()
            },
            code: None,
            message: err.to_string(),
            exit_code: Some(exit_code),
            signal: None,
            http_status: None,
            stderr_tail: None,
            cause: None,
        });
    }
    // Deliberately NEVER log raw trailing CLI arguments (they may contain user secrets/tokens).
    rec.data = Some(serde_json::json!({
        "plugin_id": resolved.plugin_id,
        "plugin_version": resolved.plugin_version,
        "command": resolved.command.name,
        "subcommand": subcommand,
        "required_tier": required_tier.as_str(),
        "required_permission": required_permission,
        "caller_kind": caller_kind,
        "trace_id": trace_id,
        "duration_ms": duration_ms,
        "exit_code": exit_code,
    }));
    let logs_dir = nexus_store::nexus_logs_dir(nexus_home);
    let _ = nexus_store::logs_db::append_emergency_spool(&logs_dir, "cli", &[rec]);
}

/// Execute a verified, authorized manifest-declared plugin binary, preserving stdio, caller env,
/// and exit code, and exporting `NEXUS_HOME`, `NEXUS_BIN`, `NEXUS_TRACE_ID`, and plugin context.
pub fn exec_resolved_plugin_command(
    resolved: &ResolvedPluginCommand,
    auth: &AuthorizedPluginInvocation,
    trailing_args: &[String],
    nexus_home: &Path,
    nexus_bin: &Path,
) -> Result<ExitCode, ExternalSubcommandError> {
    let trace_id = resolve_or_mint_trace_id();
    let started = Instant::now();
    let mut cmd = if crate::gateway_lifecycle::is_js_script_path(&resolved.binary) {
        let node = crate::gateway_lifecycle::resolve_node_for_launcher(&resolved.binary).map_err(
            |e| ExternalSubcommandError::SpawnFailed {
                path: resolved.binary.clone(),
                reason: format!("resolve node for plugin command: {e}"),
            },
        )?;
        let mut c = Command::new(node);
        c.arg(&resolved.binary);
        c
    } else {
        Command::new(&resolved.binary)
    };
    cmd.args(trailing_args)
        .env("NEXUS_HOME", nexus_home)
        .env("NEXUS_BIN", nexus_bin)
        .env("NEXUS_TRACE_ID", &trace_id)
        .env("NEXUS_PLUGIN_ID", &resolved.plugin_id)
        .env("NEXUS_CLI_COMMAND", &resolved.command.name)
        .env("NEXUS_CLI_CALLER_KIND", auth.caller_kind)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if let Some(perm) = &auth.required_permission {
        cmd.env("NEXUS_CLI_PERMISSION", perm);
    }

    let status = match cmd.status() {
        Ok(s) => s,
        Err(err) => {
            let duration_ms = started.elapsed().as_millis() as i64;
            let reason = err.to_string();
            log_plugin_cli_call(
                nexus_home,
                "plugin.cli.routed",
                resolved,
                auth.matched_subcommand.as_deref(),
                auth.required_tier,
                auth.required_permission.as_deref(),
                auth.caller_kind,
                &trace_id,
                duration_ms,
                1,
                Some(&reason),
            );
            return Err(ExternalSubcommandError::SpawnFailed {
                path: resolved.binary.clone(),
                reason,
            });
        }
    };

    let raw_code = if let Some(code) = status.code() {
        code
    } else {
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            status.signal().map(|s| 128 + s).unwrap_or(1)
        }
        #[cfg(not(unix))]
        {
            1
        }
    };
    let duration_ms = started.elapsed().as_millis() as i64;
    log_plugin_cli_call(
        nexus_home,
        "plugin.cli.routed",
        resolved,
        auth.matched_subcommand.as_deref(),
        auth.required_tier,
        auth.required_permission.as_deref(),
        auth.caller_kind,
        &trace_id,
        duration_ms,
        raw_code,
        None,
    );
    Ok(ExitCode::from((raw_code & 0xff) as u8))
}

/// Top-level entry hook invoked by `main.rs` before `Cli::parse()`.
/// Returns `None` when `args` should continue to normal built-in clap parsing.
pub fn try_run_external_subcommand(args: &[String]) -> Option<ExitCode> {
    let subcommand = args.get(1)?.as_str();
    if subcommand.starts_with('-')
        || !is_valid_external_subcommand_name(subcommand)
        || is_builtin_subcommand(subcommand)
    {
        return None;
    }

    let nexus_home = nexus_common::resolve_nexus_home();
    let raw_exe = std::env::current_exe().ok();
    let resolved_exe = resolved_exe_path(raw_exe.as_deref());

    match resolve_manifest_plugin_command(&nexus_home, subcommand) {
        Ok(None) => {
            if let Some(plugin_id) =
                plugin_registry::disabled_plugin_for_subcommand(&nexus_home, subcommand)
            {
                eprintln!(
                    "plugin '{plugin_id}' is disabled; run 'nexus plugins enable {plugin_id}'"
                );
                return Some(ExitCode::from(1));
            }
            None
        }
        Err(err) => {
            eprintln!("error: {err}");
            Some(ExitCode::from(1))
        }
        Ok(Some(resolved)) => {
            let caller_res = crate::cli::ambient::identity_from_env_result();
            let caller_ref = match &caller_res {
                Ok(opt) => Ok(opt.as_ref()),
                Err(e) => Err(e),
            };
            let (_, eff_tier, eff_perm) =
                resolve_effective_command_policy(&resolved.command, &args[2..]);
            let verified_agent_tier = if eff_tier == PluginCommandTier::Admin
                || eff_perm.is_some_and(|p| p.starts_with("admin:"))
            {
                caller_ref
                    .ok()
                    .flatten()
                    .and_then(|reg| verify_caller_tier_via_daemon(&nexus_home, reg))
            } else {
                None
            };
            let auth = match authorize_plugin_command(
                &resolved.plugin_id,
                &resolved.command,
                &args[2..],
                caller_ref,
                verified_agent_tier,
            ) {
                Ok(a) => a,
                Err(err) => {
                    let trace_id = resolve_or_mint_trace_id();
                    let (matched_sub, req_tier, req_perm) =
                        resolve_effective_command_policy(&resolved.command, &args[2..]);
                    log_plugin_cli_call(
                        &nexus_home,
                        "plugin.cli.denied",
                        &resolved,
                        matched_sub,
                        req_tier,
                        req_perm,
                        "denied",
                        &trace_id,
                        0,
                        1,
                        Some(&err.to_string()),
                    );
                    eprintln!("error: {err}");
                    return Some(ExitCode::from(1));
                }
            };
            let nexus_bin = resolved_exe.unwrap_or_else(|| PathBuf::from("nexus"));
            match exec_resolved_plugin_command(
                &resolved,
                &auth,
                &args[2..],
                &nexus_home,
                &nexus_bin,
            ) {
                Ok(code) => Some(code),
                Err(err) => {
                    eprintln!("error: {err}");
                    Some(ExitCode::from(1))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    #[cfg(unix)]
    use std::os::unix::fs::{symlink, PermissionsExt};

    use crate::cli::plugin_registry::{
        PluginLifecycleHooks, PluginManifest, PluginRegistryFile, PluginRequires,
        PluginSubcommandSpec, PluginTier, PLUGIN_REGISTRY_FILENAME,
    };
    use nexus_contracts::{HarnessId, Kind, Locality};
    use sha2::{Digest, Sha256};

    #[cfg(unix)]
    fn write_exec_script(dir: &Path, name: &str, body: &str, mode: u32) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, body).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        path
    }

    #[cfg(unix)]
    fn register_plugin_in_home(
        home: &Path,
        id: &str,
        state: PluginState,
        commands: Vec<PluginCommandSpec>,
        script: &str,
        write_shim: bool,
    ) -> (PathBuf, String) {
        let plugins_dir = home.join("plugins");
        let install_dir = plugins_dir.join(id);
        let bin_dir = install_dir.join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        fs::set_permissions(&plugins_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&install_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&bin_dir, fs::Permissions::from_mode(0o700)).unwrap();

        let bin_name = format!("nexus-{id}");
        let staged = write_exec_script(&bin_dir, &bin_name, script, 0o700);
        let digest = hex::encode(Sha256::digest(script.as_bytes()));
        let mut files = BTreeMap::new();
        files.insert(format!("bin/{bin_name}"), digest.clone());

        let mut activated_binary = None;
        if write_shim {
            let home_bin = home.join("bin");
            fs::create_dir_all(&home_bin).unwrap();
            fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o700)).unwrap();
            for c in &commands {
                let shim = write_exec_script(
                    &home_bin,
                    &format!("nexus-{}", c.name),
                    script,
                    0o700,
                );
                if activated_binary.is_none() {
                    activated_binary = Some(shim.to_string_lossy().into_owned());
                }
            }
        }

        let mut reg = plugin_registry::load_registry(home).unwrap_or(PluginRegistryFile {
            schema_version: 1,
            plugins: BTreeMap::new(),
        });
        reg.plugins.insert(
            id.to_string(),
            PluginRecord {
                id: id.to_string(),
                state,
                state_dir: id.to_string(),
                install_dir: install_dir.to_string_lossy().into_owned(),
                activated_binary,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
                manifest: PluginManifest {
                    schema_version: 2,
                    id: id.to_string(),
                    package: format!("@test/{id}"),
                    version: "1.0.0".to_string(),
                    display_name: Some(id.to_string()),
                    summary: Some(format!("Summary for {id}")),
                    tier: PluginTier::Standard,
                    cli_subcommand: None,
                    commands,
                    binary: format!("bin/{bin_name}"),
                    state_dir: Some(id.to_string()),
                    requires: PluginRequires::default(),
                    dependencies: Vec::new(),
                    storage: None,
                    provides: Vec::new(),
                    hooks: vec![],
                    lifecycle_states: Vec::new(),
                    lifecycle: PluginLifecycleHooks::default(),
                    capabilities: Vec::new(),
                    files,
                    provider_protocol: None,
                },
            },
        );
        fs::write(
            plugins_dir.join(PLUGIN_REGISTRY_FILENAME),
            serde_json::to_vec_pretty(&reg).unwrap(),
        )
        .unwrap();
        (staged, digest)
    }

    #[test]
    fn validates_subcommand_name_regex() {
        assert!(is_valid_external_subcommand_name("identities"));
        assert!(is_valid_external_subcommand_name("a"));
        assert!(is_valid_external_subcommand_name("0-abc-9"));
        assert!(!is_valid_external_subcommand_name(""));
        assert!(!is_valid_external_subcommand_name("-identities"));
        assert!(!is_valid_external_subcommand_name("Identities"));
        assert!(!is_valid_external_subcommand_name("foo_bar"));
        assert!(!is_valid_external_subcommand_name("../evil"));
        assert!(!is_valid_external_subcommand_name(&"a".repeat(33)));
    }

    #[test]
    fn builtin_subcommands_cannot_be_shadowed() {
        for builtin in [
            "daemon", "mux-host", "help", "launch", "whoami", "msg", "bus", "members", "plugins",
            "plugin",
        ] {
            assert!(is_builtin_subcommand(builtin), "{builtin} must be built-in");
        }
        assert!(!is_builtin_subcommand("identities"));
    }

    #[cfg(unix)]
    #[test]
    fn strictly_manifest_gated_ignores_unregistered_home_bin_and_disabled_plugins() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("home");
        let home_bin = home.join("bin");
        fs::create_dir_all(&home_bin).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o700)).unwrap();

        // Stray executable in $NEXUS_HOME/bin WITHOUT an enabled manifest declaration -> None!
        write_exec_script(&home_bin, "nexus-rogue", "#!/bin/sh\nexit 0\n", 0o700);
        assert_eq!(
            resolve_manifest_plugin_command(&home, "rogue").unwrap(),
            None
        );

        // Disabled plugin with manifest command -> None (never routed even if shim left behind)!
        register_plugin_in_home(
            &home,
            "demo",
            PluginState::Disabled,
            vec![PluginCommandSpec {
                name: "demo".into(),
                description: "Demo command".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![],
            }],
            "#!/bin/sh\nexit 0\n",
            true,
        );
        assert_eq!(resolve_manifest_plugin_command(&home, "demo").unwrap(), None);
        assert_eq!(
            plugin_registry::disabled_plugin_for_subcommand(&home, "demo").as_deref(),
            Some("demo")
        );

        // Enabled plugin with manifest command -> resolves verified shim!
        register_plugin_in_home(
            &home,
            "demo",
            PluginState::Enabled,
            vec![PluginCommandSpec {
                name: "demo".into(),
                description: "Demo command".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![],
            }],
            "#!/bin/sh\nexit 0\n",
            true,
        );
        let found = resolve_manifest_plugin_command(&home, "demo")
            .unwrap()
            .expect("enabled manifest command must resolve");
        assert_eq!(found.plugin_id, "demo");
        assert_eq!(found.binary, home_bin.join("nexus-demo"));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinks_writable_binaries_tampered_sha256_and_builtins() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("home");
        fs::create_dir_all(&home).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();

        register_plugin_in_home(
            &home,
            "safe",
            PluginState::Enabled,
            vec![PluginCommandSpec {
                name: "safe".into(),
                description: "Safe cmd".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![],
            }],
            "#!/bin/sh\nexit 0\n",
            true,
        );
        let home_bin = home.join("bin");
        let shim = home_bin.join("nexus-safe");

        // Tampered shim fails SHA-256 verification.
        fs::write(&shim, "#!/bin/sh\necho pwned\n").unwrap();
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();
        let err = resolve_manifest_plugin_command(&home, "safe").unwrap_err();
        assert!(err.to_string().contains("SHA-256"), "got: {err}");

        // Restore valid content, then test symlink refusal.
        let target = write_exec_script(tmp.path(), "real-bin", "#!/bin/sh\nexit 0\n", 0o700);
        fs::remove_file(&shim).unwrap();
        symlink(&target, &shim).unwrap();
        let err = resolve_manifest_plugin_command(&home, "safe").unwrap_err();
        assert!(err.to_string().contains("symlink"), "got: {err}");
        fs::remove_file(&shim).unwrap();

        // Group/world-writable shim is refused.
        write_exec_script(&home_bin, "nexus-safe", "#!/bin/sh\nexit 0\n", 0o777);
        let err = resolve_manifest_plugin_command(&home, "safe").unwrap_err();
        assert!(err.to_string().contains("writable"), "got: {err}");
        fs::set_permissions(&shim, fs::Permissions::from_mode(0o700)).unwrap();

        // Group/world-writable parent dir is refused.
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o777)).unwrap();
        let err = resolve_manifest_plugin_command(&home, "safe").unwrap_err();
        assert!(err.to_string().contains("parent directory"), "got: {err}");
        fs::set_permissions(&home_bin, fs::Permissions::from_mode(0o700)).unwrap();

        // Built-in command is never resolved even if someone hand-edited registry.json.
        assert_eq!(
            resolve_manifest_plugin_command(&home, "launch").unwrap(),
            None
        );
    }

    #[test]
    fn enforces_per_command_and_per_subcommand_tier_and_permission() {
        let cmd = PluginCommandSpec {
            name: "vault".into(),
            description: "Manage secrets".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![
                PluginSubcommandSpec {
                    name: "list".into(),
                    description: "List keys".into(),
                    tier: Some(PluginCommandTier::Agent),
                    permission: None,
                },
                PluginSubcommandSpec {
                    name: "rotate".into(),
                    description: "Rotate keys".into(),
                    tier: Some(PluginCommandTier::Admin),
                    permission: Some("admin:vault".into()),
                },
                PluginSubcommandSpec {
                    name: "write".into(),
                    description: "Write custom scoped secret".into(),
                    tier: Some(PluginCommandTier::Agent),
                    permission: Some("accounts:write".into()),
                },
                PluginSubcommandSpec {
                    name: "destroy".into(),
                    description: "Destroy vault".into(),
                    tier: Some(PluginCommandTier::Operator),
                    permission: Some("operator:vault".into()),
                },
            ],
        };

        let normal_agent = RegisterRequest {
            name: Some("kernel".into()),
            agent_id: None,
            harness: HarnessId::new("claude").unwrap(),
            harness_session_id: "hs_1".into(),
            project: "default".into(),
            client_key: "ck_1".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: Some("local".into()),
            role: None,
            cwd: None,
        };
        let spoofed_admin_env = RegisterRequest {
            tier: Tier::Admin,
            ..normal_agent.clone()
        };
        let agent_shell_err = ContractError {
            code: nexus_contracts::codes::UNAUTHORIZED,
            message: "agent shell marker set".into(),
        };

        // Normal agent: allowed on `list` (agent, no custom permission).
        assert!(authorize_plugin_command(
            "vault",
            &cmd,
            &["list".into()],
            Ok(Some(&normal_agent)),
            Some(Tier::Agent),
        )
        .is_ok());

        // Normal agent: denied on `rotate` (admin), `write` (custom permission), `destroy` (operator).
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["rotate".into()],
                Ok(Some(&normal_agent)),
                Some(Tier::Agent),
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Admin, .. })
        ));
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["write".into()],
                Ok(Some(&normal_agent)),
                Some(Tier::Agent),
            ),
            Err(ExternalSubcommandError::PermissionDenied { .. })
        ));
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["destroy".into()],
                Ok(Some(&normal_agent)),
                Some(Tier::Agent),
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Operator, .. })
        ));

        // Finding #1 regression: leading flags (--json, -v, --foo bar, --) MUST NOT bypass subcommand gate!
        for bypass_args in [
            vec!["--json".into(), "destroy".into()],
            vec!["--".into(), "destroy".into()],
            vec!["--nexus-home".into(), "/tmp/x".into(), "destroy".into()],
            vec!["--json".into(), "rotate".into()],
            vec!["--".into(), "rotate".into()],
            vec!["-v".into(), "write".into()],
        ] {
            assert!(
                authorize_plugin_command(
                    "vault",
                    &cmd,
                    &bypass_args,
                    Ok(Some(&normal_agent)),
                    Some(Tier::Agent),
                )
                .is_err(),
                "leading flags must never bypass subcommand policy: {bypass_args:?}"
            );
        }

        // Finding #2 regression: spoofed NEXUS_TIER=admin in env MUST be denied without DB-verified Admin tier!
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["rotate".into()],
                Ok(Some(&spoofed_admin_env)),
                None,
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Admin, .. })
        ));
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["rotate".into()],
                Ok(Some(&spoofed_admin_env)),
                Some(Tier::Agent),
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Admin, .. })
        ));
        // Tier::System has messaging reach only and must NOT satisfy plugin admin commands.
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["rotate".into()],
                Ok(Some(&spoofed_admin_env)),
                Some(Tier::System),
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Admin, .. })
        ));

        // Finding #4 regression: custom permission ("accounts:write") fails closed for agent_shell AND admin agents!
        assert!(authorize_plugin_command(
            "vault",
            &cmd,
            &["write".into()],
            Err(&agent_shell_err),
            None,
        )
        .is_err());
        assert!(authorize_plugin_command(
            "vault",
            &cmd,
            &["write".into()],
            Ok(Some(&spoofed_admin_env)),
            Some(Tier::Admin),
        )
        .is_err());

        // DB-verified Admin agent: allowed on `rotate`, STILL denied on `destroy` (operator-only!).
        assert!(authorize_plugin_command(
            "vault",
            &cmd,
            &["rotate".into()],
            Ok(Some(&spoofed_admin_env)),
            Some(Tier::Admin),
        )
        .is_ok());
        assert!(matches!(
            authorize_plugin_command(
                "vault",
                &cmd,
                &["destroy".into()],
                Ok(Some(&spoofed_admin_env)),
                Some(Tier::Admin),
            ),
            Err(ExternalSubcommandError::PermissionDenied { required_tier: PluginCommandTier::Operator, .. })
        ));

        // Verified local human operator: allowed on all four.
        for sub in ["list", "rotate", "write", "destroy"] {
            assert!(
                authorize_plugin_command("vault", &cmd, &[sub.into()], Ok(None), None).is_ok(),
                "local operator must be allowed on {sub}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_staged_binary_escaping_install_dir_via_intermediate_symlink() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("home");
        fs::create_dir_all(&home).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();

        let outside_dir = tmp.path().join("outside-bin");
        fs::create_dir_all(&outside_dir).unwrap();
        fs::set_permissions(&outside_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let escaped_bin =
            write_exec_script(&outside_dir, "nexus-esc", "#!/bin/sh\nexit 0\n", 0o700);
        let digest = hex::encode(Sha256::digest(fs::read(&escaped_bin).unwrap()));

        let install_dir = plugin_registry::plugins_root(&home).join("esc");
        fs::create_dir_all(&install_dir).unwrap();
        fs::set_permissions(&install_dir, fs::Permissions::from_mode(0o700)).unwrap();
        // Intermediate `bin` symlink points outside `install_dir`!
        symlink(&outside_dir, install_dir.join("bin")).unwrap();

        let mut files = BTreeMap::new();
        files.insert("bin/nexus-esc".into(), digest);
        let manifest = PluginManifest {
            schema_version: 2,
            id: "esc".into(),
            package: "@egregore/esc".into(),
            display_name: None,
            summary: None,
            version: "1.0.0".into(),
            tier: PluginTier::Standard,
            cli_subcommand: Some("esc".into()),
            commands: vec![PluginCommandSpec {
                name: "esc".into(),
                description: "Escaping plugin".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![],
            }],
            binary: "bin/nexus-esc".into(),
            state_dir: Some("esc".into()),
            requires: plugin_registry::PluginRequires::default(),
            dependencies: vec![],
            storage: None,
            provides: vec![],
            hooks: vec![],
            lifecycle_states: vec![],
            lifecycle: plugin_registry::PluginLifecycleHooks::default(),
            capabilities: vec![],
            files,
            provider_protocol: None,
        };
        let mut reg = plugin_registry::PluginRegistryFile::default();
        reg.plugins.insert(
            "esc".into(),
            plugin_registry::PluginRecord {
                id: "esc".into(),
                manifest,
                state: PluginState::Enabled,
                install_dir: install_dir.to_string_lossy().into_owned(),
                state_dir: home.join("plugins").join("esc").to_string_lossy().into_owned(),
                activated_binary: None,
                installed_at: 1,
                updated_at: 1,
                last_failure: None,
                origin: None,
                origin_note: None,
                bundled_manifest_digest: None,
                refresh_warning: None,
            },
        );
        plugin_registry::save_registry(&home, &reg).unwrap();

        let err = resolve_manifest_plugin_command(&home, "esc")
            .expect_err("intermediate symlink escaping installDir must fail closed");
        assert!(
            err.to_string().contains("escapes") || err.to_string().contains("symlink"),
            "unexpected error: {err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn exec_logs_trace_id_duration_exit_and_propagates_env_without_arg_leak() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("my-home");
        fs::create_dir_all(&home).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();
        let out_file = tmp.path().join("captured.txt");
        let script = format!(
            "#!/bin/sh\nprintf '%s|%s|%s|%s|%s\\n' \"$NEXUS_HOME\" \"$NEXUS_BIN\" \"$NEXUS_TRACE_ID\" \"$1\" \"$2\" > \"{}\"\nexit 42\n",
            out_file.display()
        );
        register_plugin_in_home(
            &home,
            "audit",
            PluginState::Enabled,
            vec![PluginCommandSpec {
                name: "audit".into(),
                description: "Audit plugin".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![PluginSubcommandSpec {
                    name: "show".into(),
                    description: "Show status".into(),
                    tier: None,
                    permission: None,
                }],
            }],
            &script,
            true,
        );
        let resolved = resolve_manifest_plugin_command(&home, "audit")
            .unwrap()
            .unwrap();
        let auth = authorize_plugin_command(
            &resolved.plugin_id,
            &resolved.command,
            &["show".into(), "super-secret-arg-999".into()],
            Ok(None),
            None,
        )
        .unwrap();
        let nexus_bin = tmp.path().join("nexus");
        let code = exec_resolved_plugin_command(
            &resolved,
            &auth,
            &["show".into(), "super-secret-arg-999".into()],
            &home,
            &nexus_bin,
        )
        .unwrap();
        assert_eq!(code, ExitCode::from(42));

        let captured = fs::read_to_string(&out_file).unwrap();
        let parts: Vec<&str> = captured.trim().split('|').collect();
        assert_eq!(parts.len(), 5);
        assert_eq!(parts[0], home.to_string_lossy());
        assert_eq!(parts[1], nexus_bin.to_string_lossy());
        assert!(!parts[2].is_empty(), "NEXUS_TRACE_ID must be exported");
        assert_eq!(parts[3], "show");
        assert_eq!(parts[4], "super-secret-arg-999");

        // Verify structured spool log recorded plugin_id, trace_id, duration_ms, exit_code
        // and NEVER logged the raw secret argument!
        let logs_dir = nexus_store::nexus_logs_dir(&home);
        let mut found_log = false;
        for entry in fs::read_dir(&logs_dir).unwrap() {
            let p = entry.unwrap().path();
            if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                let body = fs::read_to_string(&p).unwrap();
                assert!(!body.contains("super-secret-arg-999"), "raw CLI args must never enter logs");
                if body.contains("\"plugin.cli.routed\"")
                    && body.contains("\"plugin_id\":\"audit\"")
                    && body.contains(parts[2])
                    && body.contains("\"exit_code\":42")
                {
                    found_log = true;
                }
            }
        }
        assert!(found_log, "expected plugin.cli.routed log with plugin_id, trace_id, duration_ms, and exit_code=42");
    }

    #[cfg(unix)]
    #[test]
    fn help_section_lists_only_enabled_plugin_commands_marked_with_plugin_name() {
        let tmp = tempfile::tempdir().unwrap();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let home = tmp.path().join("home");
        fs::create_dir_all(&home).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(format_plugin_commands_help(&home).is_none());

        register_plugin_in_home(
            &home,
            "accounts",
            PluginState::Enabled,
            vec![PluginCommandSpec {
                name: "accounts".into(),
                description: "Manage harness accounts".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![PluginSubcommandSpec {
                    name: "add".into(),
                    description: "Add a harness account".into(),
                    tier: Some(PluginCommandTier::Operator),
                    permission: None,
                }],
            }],
            "#!/bin/sh\nexit 0\n",
            true,
        );
        register_plugin_in_home(
            &home,
            "offplug",
            PluginState::Disabled,
            vec![PluginCommandSpec {
                name: "offcmd".into(),
                description: "Should not appear".into(),
                tier: PluginCommandTier::Agent,
                permission: None,
                subcommands: vec![],
            }],
            "#!/bin/sh\nexit 0\n",
            false,
        );

        let help = format_plugin_commands_help(&home).expect("help section must render");
        assert!(help.contains("Plugin Commands:"));
        assert!(help.contains("accounts"));
        assert!(help.contains("Manage harness accounts"));
        assert!(help.contains("[plugin: accounts]"));
        assert!(help.contains("add"));
        assert!(help.contains("[operator]"));
        assert!(!help.contains("offcmd"), "disabled plugin commands must not appear in --help");
    }
}
