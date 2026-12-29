//! Guarded temporary-directory cleanup helpers for integration tests.
//!
//! Refuses to recursively delete anything outside an explicitly owned temporary root,
//! any symlink, the filesystem root, or any path equal to / containing user or toolchain homes.
//!
//! Rule for all tests in this repository: no test may ever pass a real path (`HOME`, its
//! parents, or `/`) to a deleting function, not even to prove that it refuses. Test refusal
//! using a pure predicate or a synthetic home inside an `OwnedTempDir`.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn protected_env_dirs() -> Vec<PathBuf> {
    [
        "HOME",
        "USERPROFILE",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "NEXUS_HOME",
    ]
    .into_iter()
    .filter_map(std::env::var_os)
    .filter(|v| !v.is_empty())
    .map(PathBuf::from)
    .filter_map(|p| std::fs::canonicalize(&p).ok().or(Some(p)))
    .collect()
}

fn ensure_not_protected_against(target: &Path, protected_dirs: &[PathBuf]) -> io::Result<()> {
    if target.as_os_str().is_empty() || target.parent().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to remove root or empty path: {}", target.display()),
        ));
    }
    for protected in protected_dirs {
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

fn ensure_not_protected(target: &Path) -> io::Result<()> {
    ensure_not_protected_against(target, &protected_env_dirs())
}

fn validate_prefix(prefix: &str) -> io::Result<()> {
    if prefix.is_empty()
        || prefix == "."
        || prefix == ".."
        || prefix.contains('/')
        || prefix.contains('\\')
        || prefix.contains('\0')
        || !prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid temp dir prefix: {prefix:?}"),
        ));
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

/// A unique temporary directory created exclusively by one test directly inside
/// `std::env::temp_dir()`, verified before recursive removal on drop.
#[allow(dead_code)]
pub struct OwnedTempDir {
    root: PathBuf,
    path: PathBuf,
}

#[allow(dead_code)]
impl OwnedTempDir {
    pub fn new(prefix: &str) -> io::Result<Self> {
        validate_prefix(prefix)?;
        let root = std::fs::canonicalize(std::env::temp_dir())?;
        for _ in 0..64 {
            let seq = NEXT_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let candidate = root.join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
            match std::fs::create_dir(&candidate) {
                Ok(()) => {
                    return Ok(Self {
                        root,
                        path: candidate,
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("could not create unique temp dir for prefix {prefix:?}"),
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for OwnedTempDir {
    fn drop(&mut self) {
        if let Err(err) = remove_dir_all_within(&self.root, &self.path) {
            eprintln!(
                "safe_cleanup: refusing to remove temp dir {}: {err}",
                self.path.display()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_path_like_prefixes() {
        for bad in ["", ".", "..", "../escape", "a/b", r"a\b", "bad\0name", "a b"] {
            assert!(
                OwnedTempDir::new(bad).is_err(),
                "prefix {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn owned_temp_dir_creates_exclusively_and_cleans_only_itself() {
        let dir = OwnedTempDir::new("safe-cleanup-test").expect("create owned temp dir");
        let path = dir.path().to_path_buf();
        let temp_root = std::fs::canonicalize(std::env::temp_dir()).unwrap();
        assert!(path.is_dir());
        assert!(path.starts_with(&temp_root));
        assert_ne!(path, temp_root);
        std::fs::write(path.join("marker.txt"), "ok").unwrap();
        drop(dir);
        assert!(!path.exists());
    }

    #[test]
    fn remove_dir_all_within_refuses_outside_root_and_root_itself() {
        let root = OwnedTempDir::new("safe-cleanup-root").unwrap();
        let outside = OwnedTempDir::new("safe-cleanup-outside").unwrap();
        let child = root.path().join("child");
        std::fs::create_dir(&child).unwrap();

        assert!(remove_dir_all_within(root.path(), root.path()).is_err());
        assert!(remove_dir_all_within(root.path(), outside.path()).is_err());
        assert!(outside.path().is_dir());

        remove_dir_all_within(root.path(), &child).expect("remove child inside root");
        assert!(!child.exists());
    }

    #[cfg(unix)]
    #[test]
    fn remove_dir_all_within_refuses_symlink_target() {
        let root = OwnedTempDir::new("safe-cleanup-symroot").unwrap();
        let victim = OwnedTempDir::new("safe-cleanup-victim").unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(victim.path(), &link).unwrap();

        assert!(remove_dir_all_within(root.path(), &link).is_err());
        assert!(victim.path().is_dir());
    }

    #[test]
    fn protected_predicate_refuses_home_ancestor_and_root_without_touching_real_paths() {
        let protected = vec![PathBuf::from("/synthetic/home")];
        assert!(ensure_not_protected_against(Path::new("/synthetic/home"), &protected).is_err());
        assert!(ensure_not_protected_against(Path::new("/synthetic"), &protected).is_err());
        assert!(ensure_not_protected_against(Path::new("/"), &protected).is_err());
        assert!(ensure_not_protected_against(Path::new(""), &protected).is_err());
        assert!(
            ensure_not_protected_against(Path::new("/synthetic/home/tmp-owned"), &protected)
                .is_ok()
        );
    }
}
