//! Persistent node UUID (`<NEXUS_HOME>/node.json`) shared by the daemon and Gateway.
//!
//! Minted once on first run with owner-only (`0600`) permissions and never silently regenerated
//! if an existing file is corrupt.

use std::fs::{self, OpenOptions};
use std::io::{Error, ErrorKind, Result, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Filename inside `$NEXUS_HOME` holding the persistent node UUID record.
pub const NODE_IDENTITY_FILE: &str = "node.json";

/// Current schema version for `<NEXUS_HOME>/node.json`.
pub const NODE_IDENTITY_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct NodeIdentityRecord {
    version: u32,
    node_id: String,
}

/// Canonical path to `<NEXUS_HOME>/node.json`.
pub fn node_identity_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(NODE_IDENTITY_FILE)
}

/// Validate and normalize a canonical hyphenated UUID (`8-4-4-4-12` hex).
pub fn parse_canonical_node_uuid(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() != 36 {
        return None;
    }
    let parsed = Uuid::parse_str(trimmed).ok()?;
    let canonical = parsed.hyphenated().to_string();
    if canonical.eq_ignore_ascii_case(trimmed) {
        Some(canonical)
    } else {
        None
    }
}

/// Read and validate `<NEXUS_HOME>/node.json` if present (`Ok(None)` when missing).
///
/// Corrupt JSON, unsupported schema versions, or invalid UUIDs fail closed with
/// `ErrorKind::InvalidData` instead of silently regenerating.
pub fn read_node_id(nexus_home: &Path) -> Result<Option<String>> {
    let path = node_identity_path(nexus_home);
    match fs::read_to_string(&path) {
        Ok(raw) => parse_node_identity_file(&path, &raw).map(Some),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Load the persistent node UUID from `<NEXUS_HOME>/node.json`, or mint and atomically
/// persist a new UUID with `create_new(true)` + mode `0o600` on first run.
///
/// Concurrent first-run startups never clobber a winner: if creating `node.json` races with
/// `ErrorKind::AlreadyExists`, the winning file is re-read and validated.
pub fn load_or_create_node_id(nexus_home: &Path) -> Result<String> {
    load_or_create_node_id_with_linker(nexus_home, |tmp, dst| fs::hard_link(tmp, dst))
}

struct RemoveOnDrop(Option<PathBuf>);

impl RemoveOnDrop {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_file(path);
        }
    }
}

/// Testable variant of [`load_or_create_node_id`] allowing injection of the hard-link step.
#[doc(hidden)]
pub fn load_or_create_node_id_with_linker<F>(nexus_home: &Path, link_fn: F) -> Result<String>
where
    F: FnOnce(&Path, &Path) -> Result<()>,
{
    let path = node_identity_path(nexus_home);
    if let Some(existing) = read_node_id(nexus_home)? {
        return Ok(existing);
    }

    fs::create_dir_all(nexus_home)?;
    let minted = Uuid::new_v4().hyphenated().to_string();
    let payload = format!(
        "{}\n",
        serde_json::to_string_pretty(&NodeIdentityRecord {
            version: NODE_IDENTITY_VERSION,
            node_id: minted.clone(),
        })
        .map_err(|err| Error::new(ErrorKind::InvalidData, err))?
    );

    let tmp_name = format!(
        ".{NODE_IDENTITY_FILE}.{}.{}.tmp",
        std::process::id(),
        Uuid::new_v4().simple()
    );
    let tmp_path = nexus_home.join(tmp_name);
    let mut tmp_guard = RemoveOnDrop(Some(tmp_path.clone()));

    let mut tmp_opts = OpenOptions::new();
    tmp_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        tmp_opts.mode(0o600);
    }
    let mut tmp_file = tmp_opts.open(&tmp_path)?;
    let write_res = tmp_file
        .write_all(payload.as_bytes())
        .and_then(|()| tmp_file.sync_all());
    drop(tmp_file);
    write_res?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
    }

    match link_fn(&tmp_path, &path) {
        Ok(()) => {
            sync_parent_dir(nexus_home)?;
            Ok(minted)
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => read_required_node_id(&path),
        Err(err) if is_hardlink_unsupported(&err) => {
            if let Some(winner) = publish_via_lock_and_rename(nexus_home, &mut tmp_guard, &path)? {
                return Ok(winner);
            }
            Ok(minted)
        }
        Err(err) => Err(err),
    }
}

fn is_hardlink_unsupported(err: &Error) -> bool {
    if err.kind() == ErrorKind::Unsupported {
        return true;
    }
    #[cfg(unix)]
    {
        if matches!(
            err.raw_os_error(),
            Some(libc::EPERM | libc::ENOTSUP | libc::EXDEV | libc::ENOSYS)
        ) {
            return true;
        }
    }
    false
}

fn publish_via_lock_and_rename(
    nexus_home: &Path,
    tmp_guard: &mut RemoveOnDrop,
    path: &Path,
) -> Result<Option<String>> {
    let lock_path = nexus_home.join(format!(".{NODE_IDENTITY_FILE}.init.lock"));
    for _ in 0..50 {
        let mut lock_opts = OpenOptions::new();
        lock_opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            lock_opts.mode(0o600);
        }
        match lock_opts.open(&lock_path) {
            Ok(lock_file) => {
                drop(lock_file);
                let _lock_guard = RemoveOnDrop(Some(lock_path.clone()));
                if let Some(winner) = read_node_id(nexus_home)? {
                    return Ok(Some(winner));
                }
                let tmp_path = tmp_guard.0.as_ref().ok_or_else(|| {
                    Error::other("missing staged node identity temp file for rename")
                })?;
                // Atomically swap the already-synced, mode-0600 temp file into place so
                // concurrent readers never observe an empty or partially written node.json.
                fs::rename(tmp_path, path)?;
                tmp_guard.disarm();
                sync_parent_dir(nexus_home)?;
                return Ok(None);
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                if let Some(winner) = read_node_id(nexus_home)? {
                    return Ok(Some(winner));
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(err) => return Err(err),
        }
    }
    if let Some(winner) = read_node_id(nexus_home)? {
        return Ok(Some(winner));
    }
    Err(Error::new(
        ErrorKind::TimedOut,
        format!(
            "timed out waiting for node identity initialization lock at {}",
            lock_path.display()
        ),
    ))
}

fn read_required_node_id(path: &Path) -> Result<String> {
    let raw = fs::read_to_string(path)?;
    parse_node_identity_file(path, &raw)
}

fn parse_node_identity_file(path: &Path, raw: &str) -> Result<String> {
    let record: NodeIdentityRecord = serde_json::from_str(raw).map_err(|err| {
        Error::new(
            ErrorKind::InvalidData,
            format!("corrupt node identity file {}: {err}", path.display()),
        )
    })?;
    if record.version != NODE_IDENTITY_VERSION {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!(
                "unsupported node identity version {} in {} (expected {})",
                record.version,
                path.display(),
                NODE_IDENTITY_VERSION
            ),
        ));
    }
    parse_canonical_node_uuid(&record.node_id).ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidData,
            format!(
                "invalid nodeId {:?} in {} (expected canonical UUID)",
                record.node_id,
                path.display()
            ),
        )
    })
}

fn sync_parent_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        if let Ok(handle) = fs::File::open(dir) {
            if let Err(err) = handle.sync_all() {
                if !matches!(err.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) {
                    return Err(err);
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}
