//! Claude-specific `nexus-bus` skill + SessionStart hook bootstrap (T-1865 Slice 2).
//!
//! All mechanical bootstrap files live strictly in Nexus internal storage under
//! `<nexus_home>/runtime/shared/claude-bus/` — NEVER inside the user's workspace directory `cwd`.
//! `launch_settings()` supplies the SessionStart hook as a launch-only overlay pointing to the
//! absolute internal-storage script path, never writing `<cwd>/.claude/` or `<cwd>/.nexus/`.
//!
//! `SKILL_MD` is sourced from `skill.md` alongside this file so the markdown stays in one place
//! and is never duplicated in a Rust string literal.

use std::path::PathBuf;

/// The `nexus-bus` `SKILL.md` content (frontmatter + body). Loaded at compile time from the
/// adjacent `skill.md`.
pub const SKILL_MD: &str = include_str!("skill.md");

/// Shared Nexus internal-storage root holding the read-only Claude `nexus-bus` skill and
/// SessionStart bootstrap helper (never a working directory and never written into user workspaces).
pub fn shared_claude_bus_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
        .join("runtime")
        .join("shared")
        .join("claude-bus")
}

/// Absolute path to the shared SessionStart bootstrap helper in Nexus internal storage.
pub fn shared_bootstrap_script_path() -> PathBuf {
    shared_claude_bus_dir().join("bootstrap-register.sh")
}

/// Ensure the shared internal-storage `nexus-bus` skill directory exists and return the directory
/// suitable for passing to Claude via `--add-dir`. Returns `None` when skipped by env flags.
pub fn ensure_shared_bus_skill_dir() -> Option<PathBuf> {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL")
    {
        return None;
    }
    let root = shared_claude_bus_dir();
    let skill_dir = root.join(".claude").join("skills").join("nexus-bus");
    let _ = std::fs::create_dir_all(&skill_dir);
    let _ = std::fs::write(skill_dir.join("SKILL.md"), SKILL_MD);
    Some(root)
}

/// Install shared Nexus bootstrap files in Nexus internal storage (NEVER writing into `_cwd`).
///
/// Respects the same env-flag escape hatches:
/// - `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1` → skip everything
/// - `NEXUS_SKIP_AGENT_SKILL_INSTALL=1`     → skip the skill but still write hook script
/// - `NEXUS_SKIP_AGENT_HOOK_INSTALL=1`      → skip hook script but still write skill
pub fn install(_cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
        return;
    }

    let _ = ensure_shared_bus_skill_dir();

    if env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return;
    }

    write_shared_script();
}

/// Install only the model-facing bus contract in Nexus internal storage (NEVER writing into `_cwd`).
///
/// Headed registration is already owned by the daemon's launch-local native bridge, so this path
/// deliberately does not add the project SessionStart registration hook a second time.
#[doc(hidden)]
pub fn install_bus_skill(_cwd: &str) {
    let _ = ensure_shared_bus_skill_dir();
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

fn write_shared_script() {
    let dir = shared_claude_bus_dir();
    let _ = std::fs::create_dir_all(&dir);
    let path = shared_bootstrap_script_path();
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

/// POSIX single-quote a filesystem path for `/bin/sh -c` hook invocation so spaces or shell
/// metacharacters in `$NEXUS_HOME` never break execution.
pub fn posix_single_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\\''"))
}

/// Additional per-launch settings. Provider-managed user/project settings remain in their
/// original layers, so existing hooks run once and no project settings file is rewritten.
pub fn launch_settings() -> Option<serde_json::Value> {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") || env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return None;
    }
    let script = shared_bootstrap_script_path();
    let command = posix_single_quote(&script.to_string_lossy());
    Some(serde_json::json!({
    "hooks": {
      "SessionStart": [
        {
          "matcher": "startup|resume",
          "hooks": [
            {
              "type": "command",
              "command": command
            }
          ]
        }
      ]
    }
      }))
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
