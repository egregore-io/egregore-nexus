//! Guarded temporary-directory cleanup helpers for integration tests.
//!
//! Refuses to recursively delete anything outside an explicitly owned temporary root,
//! any symlink, the filesystem root, or any path equal to / containing user or toolchain homes.

use std::io;
use std::path::{Path, PathBuf};

fn protected_env_dirs() -> Vec<PathBuf> {
    ["HOME", "USERPROFILE", "CARGO_HOME", "RUSTUP_HOME", "NEXUS_HOME"]
        .into_iter()
        .filter_map(std::env::var_os)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter_map(|p| std::fs::canonicalize(&p).ok().or(Some(p)))
        .collect()
}

fn ensure_not_protected(target: &Path) -> io::Result<()> {
    if target.as_os_str().is_empty() || target.parent().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to remove root or empty path: {}", target.display()),
        ));
    }
    for protected in protected_env_dirs() {
        if target == protected || protected.starts_with(target) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "refusing to remove protected path or its ancestor: target={} protected={}",
                    target.display(),
                    protected.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Remove `target` recursively only if it is a real (non-symlink) directory strictly inside
/// `allowed_root`, and neither equals nor contains any protected user/toolchain directory.
#[allow(dead_code)]
pub fn remove_dir_all_within(allowed_root: &Path, target: &Path) -> io::Result<()> {
    let meta = match std::fs::symlink_metadata(target) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to remove symlink directory: {}", target.display()),
        ));
    }
    let canon_root = std::fs::canonicalize(allowed_root)?;
    let canon_target = std::fs::canonicalize(target)?;
    ensure_not_protected(&canon_target)?;
    if canon_target == canon_root || !canon_target.starts_with(&canon_root) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to remove path outside allowed root: target={} root={}",
                canon_target.display(),
                canon_root.display()
            ),
        ));
    }
    std::fs::remove_dir_all(&canon_target)
}

/// A unique temporary directory owned by one test, verified to live strictly inside
/// `std::env::temp_dir()` before recursive removal on drop.
#[allow(dead_code)]
pub struct OwnedTempDir(PathBuf);

#[allow(dead_code)]
impl OwnedTempDir {
    pub fn new(prefix: &str) -> io::Result<Self> {
        let base = std::env::temp_dir();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = base.join(format!("{prefix}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for OwnedTempDir {
    fn drop(&mut self) {
        let temp_root = std::env::temp_dir();
        if let Err(err) = remove_dir_all_within(&temp_root, &self.0) {
            eprintln!(
                "safe_cleanup: refusing to remove temp dir {}: {err}",
                self.0.display()
            );
        }
    }
}
