//! Codex-specific `nexus-bus` skill + SessionStart hook bootstrap.
//!
//! `install(cwd)` writes the `nexus-bus` skill into
//! `<cwd>/.codex/skills/nexus-bus/SKILL.md`, writes the bootstrap shell script into
//! `<cwd>/.nexus/bootstrap-register.sh`. `launch_hooks_for_cwd(cwd)` adds only Nexus's
//! launch-specific absolute hook to the child configuration; project hooks remain in their
//! original provider-managed layer. Bootstrap operations honor the `NEXUS_SKIP_AGENT_*` env flags.
//!
//! `SKILL_MD` is sourced from `skill.md` alongside this file so the markdown stays in one place
//! and is never duplicated in a Rust string literal.

use std::io::Write;
use std::path::{Path, PathBuf};

/// The `nexus-bus` `SKILL.md` content (frontmatter + body). Loaded at compile time from the
/// adjacent `skill.md`.
pub const SKILL_MD: &str = include_str!("skill.md");

/// Install all launch-local bootstrap files for a Codex agent launched in `cwd`.
///
/// Equivalent to the old Codex arm in the shared bootstrap installer.
/// Respects the same env-flag escape hatches:
/// - `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1` → skip everything
/// - `NEXUS_SKIP_AGENT_SKILL_INSTALL=1`     → skip the skill but still write hook + script
/// - `NEXUS_SKIP_AGENT_HOOK_INSTALL=1`      → skip hook + script but still write skill
pub fn install(cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
        return;
    }

    if !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL") {
        install_skill(&format!("{cwd}/.codex/skills"));
        write_bus_launcher(cwd);
    }

    if env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return;
    }

    write_script(cwd);
}

/// Install only the model-facing bus skill for a daemon-owned Codex app-server runtime.
///
/// The daemon has already registered these runtimes before attaching a TUI. Adding a project
/// SessionStart hook would duplicate registration and force a fresh TUI through Codex's hook-review
/// screen, so the native app-server path deliberately uses this narrower installer.
pub fn install_skill_only(cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL")
    {
        return;
    }
    install_skill(&format!("{cwd}/.codex/skills"));
    write_bus_launcher(cwd);
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

/// Install the `nexus-bus` skill under `<skills_dir>/nexus-bus/SKILL.md`. Idempotent, best-effort.
fn install_skill(skills_dir: &str) {
    let dir = format!("{skills_dir}/nexus-bus");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(format!("{dir}/SKILL.md"), SKILL_MD);
}

/// Install a model-facing command with no shell-variable quoting at the call site. The wrapper
/// still resolves the daemon-pinned CLI from `NEXUS_CLI`; it merely keeps that quoting inside
/// trusted generated code instead of asking a model to reproduce it in a nested tool-call string.
fn write_bus_launcher(cwd: &str) {
    let dir = Path::new(cwd).join(".nexus");
    let _ = std::fs::create_dir_all(&dir);
    let path = dir.join("bus");
    let _ = std::fs::write(&path, BUS_LAUNCHER_SH);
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

/// Session-only Nexus registration hook scoped to a specific launch `cwd`.
///
/// Uses an absolute, shell-quoted path to `<cwd>/.nexus/bootstrap-register.sh` guarded with
/// `[ ! -x ... ] || ...` so Codex never hits exit 127 when a session runs or resumes in a
/// different directory or after the workspace script is removed. Existing project hooks are
/// discovered by Codex separately and must not be copied into the session layer, which would run
/// them twice.
pub fn launch_hooks_for_cwd(cwd: &str) -> Option<serde_json::Value> {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return None;
    }
    if cwd.trim().is_empty() {
        return None;
    }
    let script_path = absolute_bootstrap_script_path(cwd);
    let quoted = shell_single_quote(&script_path.to_string_lossy());
    let command = format!("[ ! -x {quoted} ] || {quoted}");
    Some(
        serde_json::json!({
        "hooks": {
          "SessionStart": [
            {
              "matcher": "startup|resume",
              "hooks": [
                {
                  "type": "command",
                  "command": command,
                  "statusMessage": "Registering Nexus session"
                }
              ]
            }
          ]
        }
          })["hooks"]
            .clone(),
    )
}

/// Remove Nexus's legacy relative `./.nexus/bootstrap-register.sh` `SessionStart` hook from a
/// global `<codex_home>/hooks.json` file if present, preserving all other hooks verbatim.
///
/// Returns `true` if a legacy Nexus entry was pruned and the file atomically rewritten, `false`
/// if the file was missing, invalid JSON, or contained no matching legacy entry.
pub fn prune_legacy_global_nexus_session_start_hook(codex_home: &Path) -> bool {
    let hooks_path = codex_home.join("hooks.json");
    let Ok(meta) = std::fs::symlink_metadata(&hooks_path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    #[cfg(unix)]
    let (raw, orig_mode) = {
        use std::io::Read;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let Ok(mut file) = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&hooks_path)
        else {
            return false;
        };
        let Ok(fd_meta) = file.metadata() else {
            return false;
        };
        if !fd_meta.file_type().is_file() {
            return false;
        }
        let orig_mode = fd_meta.permissions().mode() & 0o7777;
        let mut buf = String::new();
        if file.read_to_string(&mut buf).is_err() {
            return false;
        }
        (buf, orig_mode)
    };
    #[cfg(not(unix))]
    let raw = {
        let Ok(buf) = std::fs::read_to_string(&hooks_path) else {
            return false;
        };
        buf
    };
    let Ok(mut root) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    let Some(hooks_obj) = root
        .get_mut("hooks")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return false;
    };
    let Some(session_start) = hooks_obj
        .get_mut("SessionStart")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return false;
    };

    let mut changed = false;
    let mut kept_groups = Vec::with_capacity(session_start.len());
    for mut group in std::mem::take(session_start) {
        let mut group_pruned = false;
        if let Some(group_hooks) = group
            .get_mut("hooks")
            .and_then(serde_json::Value::as_array_mut)
        {
            let before = group_hooks.len();
            group_hooks.retain(|item| !is_legacy_nexus_session_start_hook(item));
            if group_hooks.len() != before {
                group_pruned = true;
                changed = true;
            }
            if group_pruned && group_hooks.is_empty() {
                continue;
            }
        }
        kept_groups.push(group);
    }

    if !changed {
        return false;
    }

    *session_start = kept_groups;
    if session_start.is_empty() {
        hooks_obj.remove("SessionStart");
    }

    let Ok(mut rendered) = serde_json::to_string_pretty(&root) else {
        return false;
    };
    rendered.push('\n');
    write_file_atomic(
        &hooks_path,
        rendered.as_bytes(),
        #[cfg(unix)]
        orig_mode,
    )
    .is_ok()
}

fn absolute_bootstrap_script_path(cwd: &str) -> PathBuf {
    let base = Path::new(cwd);
    let abs_base = if base.is_absolute() {
        std::fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf())
    } else {
        let joined = std::env::current_dir()
            .map(|cur| cur.join(base))
            .unwrap_or_else(|_| base.to_path_buf());
        std::fs::canonicalize(&joined).unwrap_or(joined)
    };
    let script = abs_base.join(".nexus").join("bootstrap-register.sh");
    std::fs::canonicalize(&script).unwrap_or(script)
}

fn shell_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn is_legacy_nexus_session_start_hook(item: &serde_json::Value) -> bool {
    let Some(obj) = item.as_object() else {
        return false;
    };
    let is_command = obj.get("type").and_then(serde_json::Value::as_str) == Some("command");
    let is_legacy_script = obj.get("command").and_then(serde_json::Value::as_str)
        == Some("./.nexus/bootstrap-register.sh");
    let status_ok = match obj.get("statusMessage").and_then(serde_json::Value::as_str) {
        Some(msg) => msg == "Registering Nexus session",
        None => !obj.contains_key("statusMessage"),
    };
    is_command && is_legacy_script && status_ok
}

fn write_file_atomic(
    target: &Path,
    bytes: &[u8],
    #[cfg(unix)] orig_mode: u32,
) -> std::io::Result<()> {
    let parent = target.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "target path has no parent",
        )
    })?;
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    for attempt in 0..16u32 {
        let tmp_path = parent.join(format!(".hooks.json.tmp.{pid}.{nanos}.{attempt}"));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&tmp_path) {
            Ok(mut file) => {
                let write_res = (|| -> std::io::Result<()> {
                    file.write_all(bytes)?;
                    file.sync_all()?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        file.set_permissions(std::fs::Permissions::from_mode(orig_mode))?;
                    }
                    Ok(())
                })();
                drop(file);
                if let Err(err) = write_res {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(err);
                }
                if let Err(err) = std::fs::rename(&tmp_path, target) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(err);
                }
                return Ok(());
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "failed to allocate temporary hooks.json file",
    ))
}

const BOOTSTRAP_REGISTER_SH: &str = r#"#!/usr/bin/env bash
set -u

if [ -z "${NEXUS_NAME:-}" ] || [ -z "${NEXUS_CLIENT_KEY:-}" ]; then
  echo "Nexus bootstrap skipped: NEXUS_NAME or NEXUS_CLIENT_KEY is missing" >&2
  exit 0
fi

NEXUS_CLI=${NEXUS_CLI:-nexus}
"$NEXUS_CLI" register \
  --name "$NEXUS_NAME" \
  --agent "${NEXUS_AGENT:-other}" \
  --project "${NEXUS_PROJECT:-default}" \
  --client-key "$NEXUS_CLIENT_KEY" >/dev/null
"#;

const BUS_LAUNCHER_SH: &str = r#"#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  listen)
    printf '%s\n' 'error: listen is not available to agents; inbound Nexus messages are pushed automatically' >&2
    exit 64
    ;;
esac

exec "${NEXUS_CLI:-nexus}" "$@"
"#;
