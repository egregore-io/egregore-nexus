//! OpenCode-specific `nexus-bus` skill + bootstrap-register script install (T-1865 Slice 4).
//!
//! All mechanical bootstrap files live strictly in Nexus internal storage under
//! `<nexus_home>/runtime/shared/opencode-bus/` — NEVER inside the user's workspace directory `cwd`.
//!
//! - `<nexus_home>/runtime/shared/opencode-bus/.opencode/skills/nexus-bus/SKILL.md`
//! - `<nexus_home>/runtime/shared/opencode-bus/bootstrap-register.sh`
//!
//! The **load-bearing** MCP wiring (the `nexus-bus` MCP server) is supplied separately by
//! [`super::harness`] via per-process `OPENCODE_CONFIG_CONTENT`, never a shared project config
//! write. All operations honor the `NEXUS_SKIP_AGENT_*` env flags.

use std::path::{Path, PathBuf};

/// The `nexus-bus` `SKILL.md` content (frontmatter + body). Loaded at compile time from the
/// adjacent `skill.md`.
pub const SKILL_MD: &str = include_str!("skill.md");

/// Shared Nexus internal-storage root holding the OpenCode `nexus-bus` skill and bootstrap helper
/// (never written into user workspaces).
pub fn shared_opencode_bus_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
        .join("runtime")
        .join("shared")
        .join("opencode-bus")
}

/// Shared Nexus internal-storage skills root for OpenCode.
pub fn shared_skills_dir() -> PathBuf {
    shared_opencode_bus_dir().join(".opencode").join("skills")
}

/// Shared Nexus internal-storage bootstrap-register script path for OpenCode.
pub fn shared_bootstrap_script_path() -> PathBuf {
    shared_opencode_bus_dir().join("bootstrap-register.sh")
}

/// Install shared Nexus bootstrap files for OpenCode in Nexus internal storage (NEVER writing
/// into `_cwd`).
///
/// Respects the same env-flag escape hatches as the other adapters:
/// - `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL=1` → skip everything
/// - `NEXUS_SKIP_AGENT_SKILL_INSTALL=1`     → skip the skill but still write the script
/// - `NEXUS_SKIP_AGENT_HOOK_INSTALL=1`      → skip the script but still write the skill
pub fn install(_cwd: &str) {
    if env_flag("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL") {
        return;
    }

    if !env_flag("NEXUS_SKIP_AGENT_SKILL_INSTALL") {
        install_skill(&shared_skills_dir());
    }

    if env_flag("NEXUS_SKIP_AGENT_HOOK_INSTALL") {
        return;
    }

    write_script();
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

/// Install the `nexus-bus` skill under `<skills_dir>/nexus-bus/SKILL.md`. Idempotent, best-effort.
fn install_skill(skills_dir: &Path) {
    let dir = skills_dir.join("nexus-bus");
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(dir.join("SKILL.md"), SKILL_MD);
}

fn write_script() {
    let path = shared_bootstrap_script_path();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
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
