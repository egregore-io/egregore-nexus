//! Hermes-specific `nexus-bus` skill + bootstrap-register script + `nexus-bus` MCP wiring.
//!
//! Unlike claude/codex (which got their skill from the shared `bootstrap.rs`), Hermes previously
//! got NOTHING — the legacy bootstrap installer skipped the `hermes` harness, so a launched
//! Hermes had no bus skill and (together with the forced stdio MCP over ACP) never came online.
//! This installs the full set:
//!
//! - `<HERMES_HOME>/skills/nexus-bus/SKILL.md` — the bus how-to (Hermes discovers skills under
//!   `HERMES_HOME/skills`, per `hermes_constants.get_skills_dir`).
//! - `<cwd>/.nexus/bootstrap-register.sh` — the idempotent `nexus register` fallback script.
//! - `<HERMES_HOME>/config.yaml` `mcp_servers.nexus-bus` — the **OPT-IN** MCP wiring (default OFF;
//!   see below). Hermes REJECTS a stdio MCP server over ACP `session/new` (`-32602`); instead its
//!   ACP session reads `mcp_servers` from `config.yaml` at `session/new` time
//!   (`acp_adapter/session.py`), so when enabled the bus tools are wired there. The server command
//!   mirrors the ACP/headed wiring exactly:
//!   `nexus mcp --as <name> --project <project> [--client-key <key>] [--agent <agent>]`, with
//!   `enabled: true` (a key-preserving merge that leaves every other config key untouched) because
//!   Hermes only enumerates servers whose `enabled` is not `false`.
//!
//! ## Why the MCP wiring is OPT-IN (and the bus is the `nexus` CLI by default)
//!
//! Hermes connects its configured `mcp_servers` **eagerly during ACP startup, before it answers
//! `initialize`**. Verified live against `hermes 0.17.0`: with a `nexus-bus` entry in `config.yaml`
//! — even pointed at a fully live, fast (`< 1ms` to `tools/list`) `nexus mcp` stdio server — hermes
//! never reaches "ACP client connected" and the daemon's `initialize` times out at 30s → the agent
//! NEVER comes online. The same hermes, with no `mcp_servers` entry, comes online in ~1.7s and
//! replies over ACP. So the config-MCP wiring is mutually exclusive with coming online for this
//! hermes build; wiring it on by default would re-introduce the exact "never came online" bug.
//!
//! Therefore the default (online + reply, proven) leaves MCP OUT of hermes's config, and hermes
//! sends on the bus via the **`nexus` CLI** (on its `PATH`, documented in the installed skill —
//! exactly like the claude adapter). The config-MCP merge is retained behind an explicit opt-in
//! (`NEXUS_HERMES_BUS_MCP=1`) for environments/hermes builds where eager MCP connect is non-blocking
//! and the operator wants the tools over MCP instead of the CLI.
//!
//! Hermes has no claude/codex-style *command* SessionStart hook in the headless ACP path (the
//! daemon mints + connects the session itself), so the script is the manual/operator fallback
//! rather than an auto-fired hook.
//!
//! All operations honor the same `NEXUS_SKIP_AGENT_*` env flags the shared bootstrap used, in the
//! same order. `SKILL_MD` is sourced from `skill.md` alongside this file so the markdown stays in
//! one place and is never duplicated in a Rust string literal.

use std::path::{Path, PathBuf};

use super::super::engine::LaunchCtx;

/// The `nexus-bus` `SKILL.md` content (frontmatter + body). Loaded at compile time from the
/// adjacent `skill.md`.
pub const SKILL_MD: &str = include_str!("skill.md");

/// Install all launch-local bootstrap files for a Hermes agent launched in `cwd`.
///
/// Respects the same env-flag escape hatches as the other adapters:
/// - `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1` → skip everything
/// - `NEXUS_SKIP_AGENT_SKILL_INSTALL=1`     → skip the skill but still write the script + MCP config
/// - `NEXUS_SKIP_AGENT_HOOK_INSTALL=1`      → skip the script + MCP config but still write the skill
pub fn install(cwd: &str, ctx: &LaunchCtx) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
        return;
    }

    if !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL") {
        let _ = install_bus_skill_in_home(&hermes_home());
    }

    if env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return;
    }

    write_script(cwd);
    write_hermes_mcp_config(ctx);
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

/// Resolve Hermes' home directory the same way Hermes does: the `HERMES_HOME` env var, else
/// `~/.hermes`. This is where Hermes reads `config.yaml` and discovers `skills/`.
fn hermes_home() -> PathBuf {
    if let Ok(h) = std::env::var("HERMES_HOME") {
        if !h.trim().is_empty() {
            return PathBuf::from(h);
        }
    }
    let home = nexus_common::user_home_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|| ".".to_string());
    Path::new(&home).join(".hermes")
}

/// Install the `nexus-bus` skill under `<hermes_home>/skills/nexus-bus/SKILL.md`.
///
/// Headless Hermes calls this through [`install`]. Headed Hermes uses an isolated profile and calls
/// it directly so both launch modes discover the same bus contract and launch-pinned Nexus binary.
/// The operation is idempotent.
pub fn install_bus_skill_in_home(hermes_home: &Path) -> std::io::Result<()> {
    let dir = hermes_home.join("skills/nexus-bus");
    std::fs::create_dir_all(&dir)?;
    let nexus_exe = std::env::current_exe()
        .ok()
        .and_then(|path| path.to_str().map(str::to_string))
        .unwrap_or_else(|| "nexus".to_string());
    let rendered = SKILL_MD.replace("{{NEXUS_CLI}}", &shell_single_quote(&nexus_exe));
    std::fs::write(dir.join("SKILL.md"), rendered)
}

fn shell_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn write_script(cwd: &str) {
    let dir = Path::new(cwd).join(".nexus");
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("bootstrap-register.sh");
    let _ = std::fs::write(&path, BOOTSTRAP_REGISTER_SH);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(&path) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            let _ = std::fs::set_permissions(&path, perms);
        }
    }
}

/// Merge the `nexus-bus` MCP server into Hermes' `config.yaml` the **hermes way**: a
/// `mcp_servers.nexus-bus` stdio entry (`{ command, args, enabled: true }`) that Hermes' ACP session
/// loads at `session/new` time. This is a **key-preserving** merge — every other config key is read
/// back and re-written untouched — so it does not clobber the user's model/auth/etc. config.
///
/// The server command mirrors the ACP/headed wiring exactly:
/// `nexus mcp --as <name> --project <project> [--client-key <key>] [--agent <agent>]`.
///
/// **OPT-IN.** No-op unless `NEXUS_HERMES_BUS_MCP=1` is set: hermes connects configured MCP servers
/// eagerly during ACP startup and hangs `initialize` if a `nexus-bus` entry is present (verified
/// live — see the module docs), so by default the bus is reached via the `nexus` CLI and this writes
/// nothing. When opted in, it merges the entry as documented.
///
/// Also a no-op (and no file written) unless the bus identity (`bus_name`/`bus_project`) is
/// present, so test/admin paths without bus context don't drop a stray entry.
pub fn write_hermes_mcp_config(ctx: &LaunchCtx) {
    if !env_flag("NEXUS_HERMES_BUS_MCP") {
        return;
    }
    let (Some(name), Some(project)) = (&ctx.bus_name, &ctx.bus_project) else {
        return;
    };
    let nexus_exe = std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(str::to_string))
        .unwrap_or_else(|| "nexus".to_string());

    let path = hermes_home().join("config.yaml");

    // Read the existing config (if any) so the merge preserves all other keys; tolerate a
    // missing/empty/garbage file by starting from an empty mapping.
    let mut root: serde_yaml::Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_else(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));

    if !root.is_mapping() {
        root = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
    }

    let mut args = vec![
        "mcp".to_string(),
        "--as".to_string(),
        name.clone(),
        "--project".to_string(),
        project.clone(),
    ];
    if let Some(key) = &ctx.bus_client_key {
        args.push("--client-key".to_string());
        args.push(key.clone());
    }
    if let Some(agent) = &ctx.bus_agent {
        args.push("--agent".to_string());
        args.push(agent.clone());
    }

    let server = serde_yaml::to_value(serde_json::json!({
        "command": nexus_exe,
        "args": args,
        "enabled": true,
    }))
    .unwrap_or(serde_yaml::Value::Null);

    if let serde_yaml::Value::Mapping(map) = &mut root {
        let servers_key = serde_yaml::Value::String("mcp_servers".to_string());
        let servers = map
            .entry(servers_key)
            .or_insert_with(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));
        if !servers.is_mapping() {
            *servers = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
        }
        if let serde_yaml::Value::Mapping(servers_map) = servers {
            servers_map.insert(serde_yaml::Value::String("nexus-bus".to_string()), server);
        }
    }

    if let Ok(parent) = path.parent().ok_or(()) {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(serialized) = serde_yaml::to_string(&root) {
        let _ = std::fs::write(&path, serialized);
    }
}

fn ctx_env_value<'a>(ctx: &'a LaunchCtx, key: &str) -> Option<&'a str> {
    ctx.env
        .iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.trim().is_empty())
}

fn safe_hermes_dir_component(raw: &str) -> String {
    let safe: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe.is_empty() {
        "session".to_string()
    } else {
        safe
    }
}

const HERMES_SOURCE_LINKED_FILES: &[&str] = &[".env", "auth.json", "auth.lock", "state.db"];

fn homes_refer_to_same_dir(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    if a.exists() && b.exists() {
        if let (Ok(ca), Ok(cb)) = (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
            return ca == cb;
        }
    }
    false
}

fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(format!(
                    "refusing symlink or non-directory at {}",
                    dir.display()
                ));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(dir)
                .map_err(|e| format!("create isolated Hermes ACP home {dir:?}: {e}"))?;
        }
        Err(err) => {
            return Err(format!("inspect Hermes ACP directory {dir:?}: {err}"));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod 0700 Hermes ACP directory {dir:?}: {e}"))?;
    }
    Ok(())
}

fn reject_existing_symlink(path: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(format!(
                    "refusing symlink or non-regular file at {}",
                    path.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("inspect Hermes path {}: {err}", path.display())),
    }
}

fn resolve_source_hermes_home(ctx: &LaunchCtx) -> PathBuf {
    if let Some(h) =
        ctx_env_value(ctx, "NEXUS_HERMES_SOURCE_HOME").or_else(|| ctx_env_value(ctx, "HERMES_HOME"))
    {
        return PathBuf::from(h);
    }
    if let Ok(h) = std::env::var("NEXUS_HERMES_SOURCE_HOME") {
        if !h.trim().is_empty() {
            return PathBuf::from(h);
        }
    }
    if let Ok(h) = std::env::var("HERMES_HOME") {
        if !h.trim().is_empty() {
            return PathBuf::from(h);
        }
    }
    if let Some(home) = ctx_env_value(ctx, "HOME") {
        return Path::new(home).join(".hermes");
    }
    hermes_home()
}

/// Write an isolated launch-local `config.yaml` under `isolated_home` copying only non-`mcp_servers`
/// top-level keys from `source_home/config.yaml` (if present) and configuring strictly the single
/// `mcp_servers.nexus` entry (`<nexus_exe> mcp-proxy`, `enabled: true`).
///
/// Never mutates `source_home/config.yaml` (`~/.hermes/config.yaml`), rejects symlinks at
/// `isolated_home/config.yaml`, enforces `0700` on `isolated_home` and `0600` on `config.yaml`,
/// and writes zero tokens.
pub fn write_isolated_hermes_acp_config(
    source_home: Option<&Path>,
    isolated_home: &Path,
    nexus_exe: &str,
) -> Result<(), String> {
    if let Some(source) = source_home {
        if homes_refer_to_same_dir(source, isolated_home) {
            return Err(format!(
                "isolated Hermes ACP home {} must not equal source home {}",
                isolated_home.display(),
                source.display()
            ));
        }
    }
    ensure_private_dir(isolated_home)?;

    let mut root = serde_yaml::Mapping::new();
    if let Some(source) = source_home {
        let source_cfg = source.join("config.yaml");
        if source_cfg.is_file() {
            let raw = std::fs::read_to_string(&source_cfg)
                .map_err(|e| format!("read source Hermes config.yaml {source_cfg:?}: {e}"))?;
            if !raw.trim().is_empty() {
                let parsed: serde_yaml::Value = serde_yaml::from_str(&raw)
                    .map_err(|e| format!("parse source Hermes config.yaml {source_cfg:?}: {e}"))?;
                if let Some(mapping) = parsed.as_mapping() {
                    for (k, v) in mapping {
                        if k.as_str() == Some("mcp_servers") {
                            continue;
                        }
                        root.insert(k.clone(), v.clone());
                    }
                }
            }
        }
    }

    let nexus_entry = serde_yaml::to_value(serde_json::json!({
        "command": nexus_exe,
        "args": ["mcp-proxy"],
        "enabled": true,
    }))
    .map_err(|e| format!("build Hermes mcp_servers.nexus YAML: {e}"))?;
    let mut servers = serde_yaml::Mapping::new();
    servers.insert(
        serde_yaml::Value::String(nexus_common::MCP_HUB_ENTRY_NAME.to_string()),
        nexus_entry,
    );
    root.insert(
        serde_yaml::Value::String("mcp_servers".to_string()),
        serde_yaml::Value::Mapping(servers),
    );

    let rendered = serde_yaml::to_string(&serde_yaml::Value::Mapping(root))
        .map_err(|e| format!("serialize isolated Hermes config.yaml: {e}"))?;
    let cfg_path = isolated_home.join("config.yaml");
    reject_existing_symlink(&cfg_path)?;
    nexus_common::write_private_file_atomic(&cfg_path, rendered.trim_start_matches("---\n"))
        .map_err(|e| format!("write isolated Hermes config.yaml {cfg_path:?}: {e}"))?;
    Ok(())
}

/// Preserve live source-home credentials (`.env`, `auth.json`, `auth.lock`) and native session
/// database (`state.db`) inside `isolated_home` via symlinks without duplicating secrets on disk
/// or mutating source files.
///
/// Matches installed Hermes `hermes_cli/auth.py::_auth_lock_path()` (`auth.json` -> `auth.lock`).
/// When `source_home/auth.json` exists and `source_home/auth.lock` has not yet been created,
/// atomically initializes `source_home/auth.lock` (`0600`) so multiple isolated homes share the
/// exact same lock inode from the first refresh onward.
///
/// Never overwrites an existing regular file at `isolated_home/state.db` (so an already-created
/// isolated DB is never clobbered), while refreshing stale symlinks to point at `source_home`.
pub fn link_source_hermes_state_and_auth(
    source_home: &Path,
    isolated_home: &Path,
) -> Result<(), String> {
    if homes_refer_to_same_dir(source_home, isolated_home) {
        return Err(format!(
            "isolated Hermes ACP home {} must not equal source home {}",
            isolated_home.display(),
            source_home.display()
        ));
    }
    ensure_private_dir(isolated_home)?;

    #[cfg(not(unix))]
    {
        for name in HERMES_SOURCE_LINKED_FILES {
            let source_path = source_home.join(name);
            match std::fs::symlink_metadata(&source_path) {
                Ok(_) => {
                    return Err(format!(
                        "Hermes ACP source-home state/credential preservation ({}) requires Unix symlink support",
                        source_path.display()
                    ));
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(format!(
                        "inspect Hermes source file {}: {err}",
                        source_path.display()
                    ));
                }
            }
        }
        return Ok(());
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        let abs_source_home = if source_home.is_absolute() {
            source_home.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| {
                    format!("resolve current working directory for Hermes source home: {e}")
                })?
                .join(source_home)
        };
        // If `auth.json` exists in `source_home`, ensure `auth.lock` exists there too (mode 0600)
        // so concurrent isolated homes always lock the shared source `auth.lock` inode.
        if abs_source_home.join("auth.json").exists() {
            let lock_path = abs_source_home.join("auth.lock");
            if let Err(err) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&lock_path)
            {
                if err.kind() != std::io::ErrorKind::AlreadyExists {
                    return Err(format!(
                        "initialize shared Hermes auth.lock {}: {err}",
                        lock_path.display()
                    ));
                }
            }
        }
        for name in HERMES_SOURCE_LINKED_FILES {
            let source_path = abs_source_home.join(name);
            let source_meta = match std::fs::symlink_metadata(&source_path) {
                Ok(meta) => meta,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(format!(
                        "inspect Hermes source file {}: {err}",
                        source_path.display()
                    ));
                }
            };
            if !(source_meta.file_type().is_file() || source_meta.file_type().is_symlink()) {
                continue;
            }

            let dest_path = isolated_home.join(name);
            match std::fs::symlink_metadata(&dest_path) {
                Ok(dest_meta) => {
                    if dest_meta.file_type().is_symlink() {
                        if let Ok(existing_target) = std::fs::read_link(&dest_path) {
                            if existing_target == source_path {
                                continue;
                            }
                        }
                        std::fs::remove_file(&dest_path).map_err(|e| {
                            format!("replace stale Hermes symlink {}: {e}", dest_path.display())
                        })?;
                    } else if dest_meta.file_type().is_file() {
                        // Never overwrite an existing regular file (e.g. an already-created
                        // isolated state.db).
                        continue;
                    } else {
                        return Err(format!(
                            "refusing non-regular file at Hermes destination {}",
                            dest_path.display()
                        ));
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(format!(
                        "inspect Hermes destination {}: {err}",
                        dest_path.display()
                    ));
                }
            }

            std::os::unix::fs::symlink(&source_path, &dest_path).map_err(|e| {
                format!(
                    "symlink Hermes {} -> {}: {e}",
                    dest_path.display(),
                    source_path.display()
                )
            })?;
        }
        Ok(())
    }
}

/// Prepare a launch-local isolated `HERMES_HOME` for headless Hermes ACP with `mcp_hub`.
///
/// Copies only non-`mcp_servers` top-level keys from the source `HERMES_HOME/config.yaml` (if
/// present), writes strictly `mcp_servers.nexus` (`<nexus_exe> mcp-proxy`), preserves live
/// source-home `.env`, `auth.json`, `.auth.lock`, and `state.db` via symlinks, installs the
/// `nexus-bus` skill inside the isolated directory, and NEVER touches `$HOME/.hermes/config.yaml`.
pub fn prepare_isolated_hermes_acp_home(
    ctx: &LaunchCtx,
    hub: &nexus_common::McpHubLaunchConfig,
    nexus_exe: &str,
) -> Result<PathBuf, String> {
    hub.validate()?;
    let source_home = resolve_source_hermes_home(ctx);
    let id_hint = ctx_env_value(ctx, "NEXUS_SESSION_ID")
        .or_else(|| ctx_env_value(ctx, "NEXUS_AGENT_ID"))
        .or(ctx.bus_name.as_deref())
        .map(safe_hermes_dir_component)
        .unwrap_or_else(|| format!("acp-{}", std::process::id()));
    let mut isolated_home = if let Some(nexus_home) = ctx_env_value(ctx, "NEXUS_HOME") {
        PathBuf::from(nexus_home).join("hermes-acp").join(&id_hint)
    } else {
        std::env::temp_dir().join("nexus-hermes-acp").join(&id_hint)
    };
    if homes_refer_to_same_dir(&source_home, &isolated_home) {
        isolated_home = isolated_home.join("nexus-acp-isolated");
    }

    write_isolated_hermes_acp_config(Some(&source_home), &isolated_home, nexus_exe)?;
    link_source_hermes_state_and_auth(&source_home, &isolated_home)?;

    if !env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL")
        && !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL")
    {
        let _ = install_bus_skill_in_home(&isolated_home);
    }
    if let Some(cwd) = &ctx.cwd {
        if !env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL")
            && !env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL")
        {
            write_script(cwd);
        }
    }
    Ok(isolated_home)
}

fn resolve_existing_hermes_managed_dir(ctx: &LaunchCtx) -> Option<PathBuf> {
    if let Some(dir) = ctx_env_value(ctx, "HERMES_MANAGED_DIR") {
        let p = PathBuf::from(dir);
        return p.is_dir().then_some(p);
    }
    if let Ok(dir) = std::env::var("HERMES_MANAGED_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            return p.is_dir().then_some(p);
        }
    }
    #[cfg(unix)]
    {
        let default_managed = Path::new("/etc/hermes");
        if default_managed.is_dir() {
            return Some(default_managed.to_path_buf());
        }
    }
    None
}

fn yaml_deep_merge(base: &mut serde_yaml::Mapping, overlay: serde_yaml::Mapping) {
    for (k, v) in overlay {
        match (base.get_mut(&k), v) {
            (
                Some(serde_yaml::Value::Mapping(base_map)),
                serde_yaml::Value::Mapping(overlay_map),
            ) => {
                yaml_deep_merge(base_map, overlay_map);
            }
            (_, other) => {
                base.insert(k, other);
            }
        }
    }
}

/// Write a launch-local `HERMES_MANAGED_DIR/config.yaml` leaf overlay that suppresses migrated
/// global MCP servers (`enabled: false`) and registers `mcp_servers.nexus` (`<nexus_exe> mcp-proxy`
/// with `${NEXUS_MCP_URL}` / `${NEXUS_MCP_TOKEN}` runtime env expansion — zero raw tokens on disk),
/// while preserving any pre-existing effective managed policy (`config.yaml` and read-only `.env`).
///
/// Leaves `HERMES_HOME` untouched so `.env`, `auth.json`, `auth.lock`, `state.db`, plugins, and
/// `~/.hermes/config.yaml` remain 100% native and unmutated.
pub fn write_hermes_acp_managed_overlay(
    existing_managed_dir: Option<&Path>,
    overlay_dir: &Path,
    hub: &nexus_common::McpHubLaunchConfig,
    nexus_exe: &str,
) -> Result<(), String> {
    write_hermes_acp_managed_overlay_with_launch_config(
        existing_managed_dir,
        overlay_dir,
        Some(hub),
        nexus_exe,
        None,
    )
}

/// Write a launch-local `HERMES_MANAGED_DIR/config.yaml` leaf overlay combining optional
/// `mcp_hub` overrides and validated [`nexus_contracts::LaunchConfig`] (`mcp_servers` and
/// standing `instructions` concatenated into `agent.system_prompt`), never mutating `~/.hermes`.
pub fn write_hermes_acp_managed_overlay_with_launch_config(
    existing_managed_dir: Option<&Path>,
    overlay_dir: &Path,
    hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: &str,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<(), String> {
    if let Some(hub) = hub {
        hub.validate()?;
    }
    let suppressed = hub.map(|h| h.suppressed_servers.as_slice()).unwrap_or(&[]);
    if let Some(cfg) = launch_config {
        cfg.validate(suppressed)?;
    }
    if let Some(existing) = existing_managed_dir {
        if homes_refer_to_same_dir(existing, overlay_dir) {
            return Err(format!(
                "Hermes ACP managed overlay dir {} must not equal existing managed dir {}",
                overlay_dir.display(),
                existing.display()
            ));
        }
    }
    ensure_private_dir(overlay_dir)?;

    let mut root = serde_yaml::Mapping::new();
    if let Some(existing) = existing_managed_dir {
        let existing_cfg = existing.join("config.yaml");
        if existing_cfg.is_file() {
            let raw = std::fs::read_to_string(&existing_cfg).map_err(|e| {
                format!("read existing Hermes managed config.yaml {existing_cfg:?}: {e}")
            })?;
            if !raw.trim().is_empty() {
                let parsed: serde_yaml::Value = serde_yaml::from_str(&raw).map_err(|e| {
                    format!("parse existing Hermes managed config.yaml {existing_cfg:?}: {e}")
                })?;
                if let Some(mapping) = parsed.as_mapping() {
                    root = mapping.clone();
                }
            }
        }
        let existing_env = existing.join(".env");
        if existing_env.exists() {
            #[cfg(unix)]
            {
                let abs_env = if existing_env.is_absolute() {
                    existing_env
                } else {
                    std::env::current_dir()
                        .map_err(|e| format!("resolve cwd for Hermes managed .env: {e}"))?
                        .join(existing_env)
                };
                let dest_env = overlay_dir.join(".env");
                match std::fs::symlink_metadata(&dest_env) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        if std::fs::read_link(&dest_env).ok().as_deref() != Some(abs_env.as_path())
                        {
                            std::fs::remove_file(&dest_env).map_err(|e| {
                                format!(
                                    "replace stale Hermes managed .env symlink {}: {e}",
                                    dest_env.display()
                                )
                            })?;
                            std::os::unix::fs::symlink(&abs_env, &dest_env).map_err(|e| {
                                format!("symlink Hermes managed .env {}: {e}", dest_env.display())
                            })?;
                        }
                    }
                    Ok(_) => {
                        return Err(format!(
                            "refusing non-symlink file at Hermes managed overlay .env {}",
                            dest_env.display()
                        ));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        std::os::unix::fs::symlink(&abs_env, &dest_env).map_err(|e| {
                            format!("symlink Hermes managed .env {}: {e}", dest_env.display())
                        })?;
                    }
                    Err(err) => {
                        return Err(format!(
                            "inspect Hermes managed overlay .env {}: {err}",
                            dest_env.display()
                        ));
                    }
                }
            }
            #[cfg(not(unix))]
            {
                return Err(format!(
                    "preserving existing Hermes managed .env ({}) without copying secrets requires Unix symlink support",
                    existing_env.display()
                ));
            }
        }
    }

    let mut mcp_overlay = serde_yaml::Mapping::new();
    // Grants Slice 2b (virtual Hub router): when `hub` is `Some`, direct `launch_config.mcp_servers`
    // are adopted into the Hub and never injected into the Hermes managed overlay.
    if hub.is_none() {
        if let Some(cfg) = launch_config {
            for (name, spec) in &cfg.mcp_servers {
                let entry = match spec {
                    nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
                        serde_json::json!({
                            "command": command,
                            "args": args,
                            "env": env,
                            "url": serde_json::Value::Null,
                            "enabled": true,
                        })
                    }
                    nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
                        serde_json::json!({
                            "url": url,
                            "headers": headers,
                            "enabled": true,
                        })
                    }
                };
                let yaml_entry = serde_yaml::to_value(entry).map_err(|e| {
                    format!("build Hermes managed custom mcp_servers.{name} YAML: {e}")
                })?;
                mcp_overlay.insert(serde_yaml::Value::String(name.clone()), yaml_entry);
            }
        }
    }
    if let Some(hub) = hub {
        // Pass NEXUS_MCP_URL and NEXUS_MCP_TOKEN via `${VAR}` placeholders expanded at runtime by
        // Hermes (`hermes_cli/config.py::_expand_env_vars`) so `tools/mcp_tool.py::_build_safe_env`
        // forwards them to `nexus mcp-proxy` while writing zero raw tokens to disk.
        let nexus_entry = serde_yaml::to_value(serde_json::json!({
            "command": nexus_exe,
            "args": ["mcp-proxy"],
            "env": {
                nexus_common::NEXUS_MCP_URL_ENV: format!("${{{}}}", nexus_common::NEXUS_MCP_URL_ENV),
                nexus_common::NEXUS_MCP_TOKEN_ENV: format!("${{{}}}", nexus_common::NEXUS_MCP_TOKEN_ENV),
            },
            "url": serde_json::Value::Null,
            "enabled": true,
        }))
        .map_err(|e| format!("build Hermes managed mcp_servers.nexus YAML: {e}"))?;
        mcp_overlay.insert(
            serde_yaml::Value::String(nexus_common::MCP_HUB_ENTRY_NAME.to_string()),
            nexus_entry,
        );
        for suppressed in hub.suppressed_servers_for_launch() {
            let disabled =
                serde_yaml::to_value(serde_json::json!({ "enabled": false })).map_err(|e| {
                    format!("build Hermes managed suppression YAML for {suppressed}: {e}")
                })?;
            mcp_overlay.insert(serde_yaml::Value::String(suppressed), disabled);
        }
    }

    let mut overlay_root = serde_yaml::Mapping::new();
    if !mcp_overlay.is_empty() {
        overlay_root.insert(
            serde_yaml::Value::String("mcp_servers".to_string()),
            serde_yaml::Value::Mapping(mcp_overlay),
        );
    }
    if let Some(instr) = launch_config.and_then(|c| c.instructions.as_ref()) {
        let existing_prompt = root
            .get(&serde_yaml::Value::String("agent".to_string()))
            .and_then(serde_yaml::Value::as_mapping)
            .and_then(|agent| agent.get(&serde_yaml::Value::String("system_prompt".to_string())))
            .and_then(serde_yaml::Value::as_str);
        if let Some(merged) =
            nexus_common::merge_standing_instructions_text(existing_prompt, Some(instr))
        {
            let mut agent_overlay = serde_yaml::Mapping::new();
            agent_overlay.insert(
                serde_yaml::Value::String("system_prompt".to_string()),
                serde_yaml::Value::String(merged),
            );
            overlay_root.insert(
                serde_yaml::Value::String("agent".to_string()),
                serde_yaml::Value::Mapping(agent_overlay),
            );
        }
    }
    yaml_deep_merge(&mut root, overlay_root);

    let rendered = serde_yaml::to_string(&serde_yaml::Value::Mapping(root))
        .map_err(|e| format!("serialize Hermes managed overlay config.yaml: {e}"))?;
    let cfg_path = overlay_dir.join("config.yaml");
    reject_existing_symlink(&cfg_path)?;
    nexus_common::write_private_file_atomic(&cfg_path, rendered.trim_start_matches("---\n"))
        .map_err(|e| format!("write Hermes managed overlay config.yaml {cfg_path:?}: {e}"))?;
    Ok(())
}

/// Prepare a launch-local `HERMES_MANAGED_DIR` overlay for headless Hermes ACP with `mcp_hub`.
///
/// Leaves `HERMES_HOME` completely untouched (preserving native `.env`, `auth.json`, `auth.lock`,
/// `state.db`, plugins, and unmutated `~/.hermes/config.yaml`), preserves any pre-existing
/// effective managed policy (`HERMES_MANAGED_DIR` / `/etc/hermes`), and writes strictly the
/// `mcp_servers` leaf overrides (`nexus` + `enabled: false` for suppressed servers).
pub fn prepare_hermes_acp_managed_overlay(
    ctx: &LaunchCtx,
    hub: &nexus_common::McpHubLaunchConfig,
    nexus_exe: &str,
) -> Result<PathBuf, String> {
    prepare_hermes_acp_managed_overlay_with_launch_config(ctx, Some(hub), nexus_exe)
}

/// Prepare a launch-local `HERMES_MANAGED_DIR` overlay for headless Hermes ACP combining optional
/// `mcp_hub` overrides and `ctx.launch_config` (`instructions`, `mcp_servers`, `skills`), while
/// keeping `nexus-bus` skill installed in `<cwd>/.hermes/skills` and never mutating `~/.hermes`.
pub fn prepare_hermes_acp_managed_overlay_with_launch_config(
    ctx: &LaunchCtx,
    hub: Option<&nexus_common::McpHubLaunchConfig>,
    nexus_exe: &str,
) -> Result<PathBuf, String> {
    if let Some(hub) = hub {
        hub.validate()?;
    }
    let source_home = resolve_source_hermes_home(ctx);
    let existing_managed = resolve_existing_hermes_managed_dir(ctx);
    let id_hint = ctx_env_value(ctx, "NEXUS_SESSION_ID")
        .or_else(|| ctx_env_value(ctx, "NEXUS_AGENT_ID"))
        .or(ctx.bus_name.as_deref())
        .map(safe_hermes_dir_component)
        .unwrap_or_else(|| format!("acp-{}", std::process::id()));
    let mut overlay_dir = if let Some(nexus_home) = ctx_env_value(ctx, "NEXUS_HOME") {
        PathBuf::from(nexus_home).join("hermes-acp").join(&id_hint)
    } else {
        std::env::temp_dir().join("nexus-hermes-acp").join(&id_hint)
    };
    if homes_refer_to_same_dir(&source_home, &overlay_dir)
        || existing_managed
            .as_deref()
            .is_some_and(|m| homes_refer_to_same_dir(m, &overlay_dir))
    {
        overlay_dir = overlay_dir.join("nexus-acp-managed");
    }

    write_hermes_acp_managed_overlay_with_launch_config(
        existing_managed.as_deref(),
        &overlay_dir,
        hub,
        nexus_exe,
        ctx.launch_config.as_ref(),
    )?;
    if let Some(cwd) = &ctx.cwd {
        if !env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
            if !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL") {
                let _ = install_bus_skill_in_home(&Path::new(cwd).join(".hermes"));
            }
            if !env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
                write_script(cwd);
            }
        }
        if let Some(cfg) = ctx.launch_config.as_ref() {
            let skills_root = Path::new(cwd).join(".hermes").join("skills");
            nexus_common::materialize_managed_launch_skills(&skills_root, &cfg.skills)
                .map_err(|e| format!("materialize Hermes ACP launch skills: {e}"))?;
        }
    }
    Ok(overlay_dir)
}

const BOOTSTRAP_REGISTER_SH: &str = r#"#!/usr/bin/env bash
set -u

if [ -z "${NEXUS_NAME:-}" ] || [ -z "${NEXUS_CLIENT_KEY:-}" ]; then
  echo "Nexus bootstrap skipped: NEXUS_NAME or NEXUS_CLIENT_KEY is missing" >&2
  exit 0
fi

nexus register \
  --name "$NEXUS_NAME" \
  --agent "${NEXUS_AGENT:-other}" \
  --project "${NEXUS_PROJECT:-default}" \
  --client-key "$NEXUS_CLIENT_KEY" >/dev/null
"#;
