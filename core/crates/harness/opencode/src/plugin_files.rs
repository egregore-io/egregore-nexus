//! Generated native plugin and serve-shim files for headed OpenCode launches.

use std::path::{Path, PathBuf};

use nexus_agent::adapter::opencode::native::PLUGIN_SOURCE;
use nexus_contracts::ids::SessionId;

/// Runtime files generated for a headed OpenCode launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodePluginFiles {
    /// Native plugin loaded by `opencode serve` through `OPENCODE_CONFIG_CONTENT`.
    pub plugin_path: PathBuf,
    /// Node launcher that starts `opencode serve` and attaches the foreground TUI to the owned
    /// session.
    pub serve_path: PathBuf,
    /// Per-Nexus-session OpenCode data root. Fresh launches point `opencode serve` at an isolated
    /// DB here so parallel agents do not fight over a SQLite lock; explicit `--session` resumes
    /// leave OpenCode on its native store so the existing `ses_*` can be found.
    pub data_dir: PathBuf,
    /// Handshake file written by the serve shim once `opencode serve` has created/adopted the
    /// plugin-owned session and the foreground `opencode attach` TUI can be opened.
    pub ready_path: PathBuf,
}

/// Write the launch-local native plugin and serve shim for one OpenCode runtime.
///
/// The generated JavaScript is intentionally self-contained: no npm package is needed from Nexus.
/// OpenCode loads the plugin through its normal `plugin` config field, and the shim uses only Node
/// built-ins plus the installed `opencode` binary. The shim isolates fresh session storage, but
/// does not set `OPENCODE_DB` for operator-supplied explicit `-s/--session` resumes so native
/// OpenCode can resolve the requested session from its normal store. Daemon restart revives pass
/// `NEXUS_OPENCODE_RESUME_ISOLATED=1` so the stored native session id is resolved in the same
/// launch-local DB instead.
pub fn write_opencode_plugin_files(
    state_dir: &Path,
    session: &SessionId,
) -> Result<OpenCodePluginFiles, std::io::Error> {
    let root = state_dir.join("opencode-plugin-sessions").join(&session.0);
    let data_dir = root.join("opencode-home");
    std::fs::create_dir_all(&data_dir)?;
    let plugin_path = root.join("nexus-opencode-plugin.mjs");
    let serve_path = root.join("nexus-opencode-serve.mjs");
    let ready_path = root.join("ready.json");
    std::fs::write(&plugin_path, PLUGIN_SOURCE)?;
    std::fs::write(&serve_path, crate::SERVE_SOURCE)?;
    Ok(OpenCodePluginFiles {
        plugin_path,
        serve_path,
        data_dir,
        ready_path,
    })
}
