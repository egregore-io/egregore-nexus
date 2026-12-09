//! Per-runtime launch configuration snapshot persistence (`T-1103`).
//!
//! Shared across `nexus` (headed/daemon orchestration) and `nexus-agent` (headless ACP launch &
//! resume) so every runtime stores and reads one atomic `0600` snapshot under
//! `$NEXUS_HOME/launch-configs/<session_id>.json` without mutating global user config.

use std::path::{Path, PathBuf};

use nexus_contracts::{LaunchConfig, SessionId};

const LAUNCH_CONFIGS_DIR: &str = "launch-configs";

fn sanitize_session_filename(session_id: &SessionId) -> std::io::Result<String> {
    let raw = session_id.0.trim();
    if raw.is_empty()
        || raw.len() > 128
        || raw.contains('/')
        || raw.contains('\\')
        || raw.contains("..")
        || raw.contains('\0')
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid session id for launch config snapshot: {raw:?}"),
        ));
    }
    Ok(format!("{raw}.json"))
}

pub fn launch_config_snapshot_path(
    nexus_home: &Path,
    session_id: &SessionId,
) -> std::io::Result<PathBuf> {
    let file = sanitize_session_filename(session_id)?;
    Ok(nexus_home.join(LAUNCH_CONFIGS_DIR).join(file))
}

fn ensure_private_dir_no_symlink(dir: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("refusing non-directory or symlink path {}", dir.display()),
                ));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(dir)?;
        }
        Err(err) => return Err(err),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Persist one validated per-runtime [`LaunchConfig`] snapshot atomically with `0600` permissions.
pub fn save_launch_config_snapshot(
    nexus_home: &Path,
    session_id: &SessionId,
    config: &LaunchConfig,
) -> std::io::Result<PathBuf> {
    config
        .validate(&[])
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;
    let dir = nexus_home.join(LAUNCH_CONFIGS_DIR);
    ensure_private_dir_no_symlink(&dir)?;
    let path = launch_config_snapshot_path(nexus_home, session_id)?;
    if let Ok(meta) = std::fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing symlink launch config snapshot {}", path.display()),
            ));
        }
    }
    let body = serde_json::to_string_pretty(config)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    crate::write_private_file_atomic(&path, &body)?;
    Ok(path)
}

/// Load a persisted per-runtime [`LaunchConfig`] snapshot (if present).
pub fn load_launch_config_snapshot(
    nexus_home: &Path,
    session_id: &SessionId,
) -> std::io::Result<Option<LaunchConfig>> {
    let path = launch_config_snapshot_path(nexus_home, session_id)?;
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("refusing invalid launch config snapshot {}", path.display()),
                ));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    }
    let raw = std::fs::read_to_string(&path)?;
    let parsed: LaunchConfig = serde_json::from_str(&raw)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    parsed
        .validate(&[])
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidData, msg))?;
    Ok(Some(parsed))
}

/// Remove a persisted per-runtime [`LaunchConfig`] snapshot on runtime deletion/cleanup.
pub fn remove_launch_config_snapshot(
    nexus_home: &Path,
    session_id: &SessionId,
) -> std::io::Result<()> {
    let path = launch_config_snapshot_path(nexus_home, session_id)?;
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("refusing to remove symlink {}", path.display()),
                ));
            }
            std::fs::remove_file(&path)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}
