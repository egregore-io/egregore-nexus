//! Schema-gated, free-space-checked pre-migration database backup.
//!
//! Copies `nexus.db` (and sibling `-wal`/`-shm` files when present) ONLY when an existing store
//! is about to undergo a schema upgrade, and ONLY after verifying that the destination volume has
//! sufficient free space so multi-gigabyte homes never exhaust disk space on upgrade.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Minimum free-space headroom retained above `2 * db_bytes` before copying an existing DB.
pub const BACKUP_FREE_SPACE_HEADROOM_BYTES: u64 = 256 * 1024 * 1024;
const MAX_RETAINED_BACKUPS: usize = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreMigrationBackupOutcome {
    /// Backup created at `backup_dir` before running schema upgrade.
    Created {
        backup_dir: PathBuf,
        copied_bytes: u64,
        available_bytes: u64,
    },
    /// Free disk space was below `required_bytes`; copy skipped safely with a warning.
    SkippedInsufficientSpace {
        db_bytes: u64,
        available_bytes: u64,
        required_bytes: u64,
    },
    /// No on-disk database file existed to back up (e.g. `:memory:` or brand-new store).
    NotApplicable,
}

/// Required free bytes on the store volume before copying a database of `db_bytes`.
pub fn required_backup_free_bytes(db_bytes: u64) -> u64 {
    db_bytes
        .saturating_mul(2)
        .saturating_add(BACKUP_FREE_SPACE_HEADROOM_BYTES)
}

/// Total on-disk footprint of a SQLite database file and its active `-wal` / `-shm` companions.
pub fn database_footprint_bytes(db_path: &Path) -> u64 {
    let mut total = 0u64;
    for path in database_file_set(db_path) {
        if let Ok(meta) = fs::metadata(&path) {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

fn database_file_set(db_path: &Path) -> Vec<PathBuf> {
    let base = db_path.as_os_str().to_string_lossy();
    vec![
        db_path.to_path_buf(),
        PathBuf::from(format!("{base}-wal")),
        PathBuf::from(format!("{base}-shm")),
    ]
}

/// Query available free bytes for the current user on the filesystem containing `dir`.
pub fn available_disk_bytes(dir: &Path) -> io::Result<u64> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let c_path = CString::new(dir.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL byte"))?;
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        #[allow(clippy::unnecessary_cast)]
        let avail = (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64);
        Ok(avail)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        let wide: Vec<u16> = dir
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut free_bytes_available: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free_bytes: u64 = 0;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_bytes_available,
                &mut total_bytes,
                &mut total_free_bytes,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(free_bytes_available)
    }
}

/// Copy `db_path` (plus `-wal` / `-shm`) into `<parent>/backups/pre-migration-<ts>/` after
/// verifying free disk space via `available_disk_bytes`.
pub fn backup_database_before_migration(
    db_path: &Path,
    from_schema: &str,
) -> io::Result<PreMigrationBackupOutcome> {
    backup_database_before_migration_with(db_path, from_schema, available_disk_bytes)
}

/// Testable core allowing callers to inject the free-space probe.
pub fn backup_database_before_migration_with<F>(
    db_path: &Path,
    from_schema: &str,
    free_space_probe: F,
) -> io::Result<PreMigrationBackupOutcome>
where
    F: FnOnce(&Path) -> io::Result<u64>,
{
    if !db_path.is_file() {
        return Ok(PreMigrationBackupOutcome::NotApplicable);
    }
    let Some(parent) = db_path.parent() else {
        return Ok(PreMigrationBackupOutcome::NotApplicable);
    };
    let db_bytes = database_footprint_bytes(db_path);
    if db_bytes == 0 {
        return Ok(PreMigrationBackupOutcome::NotApplicable);
    }
    let available_bytes = free_space_probe(parent)?;
    let required_bytes = required_backup_free_bytes(db_bytes);
    if available_bytes < required_bytes {
        tracing::warn!(
            target: "nexus_store::backup",
            from_schema,
            db_bytes,
            available_bytes,
            required_bytes,
            "skipping pre-migration database backup due to insufficient free disk space"
        );
        return Ok(PreMigrationBackupOutcome::SkippedInsufficientSpace {
            db_bytes,
            available_bytes,
            required_bytes,
        });
    }

    let backups_root = parent.join("backups");
    fs::create_dir_all(&backups_root)?;
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let safe_label: String = from_schema
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .take(32)
        .collect();
    let staging_dir = backups_root.join(format!(
        "pre-migration-{ts_ms}-{safe_label}.staging-{}",
        std::process::id()
    ));
    let final_dir = backups_root.join(format!("pre-migration-{ts_ms}-{safe_label}"));
    fs::create_dir_all(&staging_dir)?;

    let mut copied_bytes = 0u64;
    let copy_result = (|| -> io::Result<()> {
        for src in database_file_set(db_path) {
            if !src.is_file() {
                continue;
            }
            let Some(file_name) = src.file_name() else {
                continue;
            };
            let dst = staging_dir.join(file_name);
            copied_bytes = copied_bytes.saturating_add(fs::copy(&src, &dst)?);
        }
        fs::rename(&staging_dir, &final_dir)?;
        Ok(())
    })();

    if let Err(err) = copy_result {
        let _ = fs::remove_dir_all(&staging_dir);
        return Err(err);
    }

    prune_old_backups(&backups_root, MAX_RETAINED_BACKUPS);
    tracing::info!(
        target: "nexus_store::backup",
        from_schema,
        backup_dir = %final_dir.display(),
        copied_bytes,
        available_bytes,
        "created pre-migration database backup"
    );
    Ok(PreMigrationBackupOutcome::Created {
        backup_dir: final_dir,
        copied_bytes,
        available_bytes,
    })
}

fn prune_old_backups(backups_root: &Path, keep: usize) {
    let Ok(entries) = fs::read_dir(backups_root) else {
        return;
    };
    let mut dirs: Vec<(String, PathBuf)> = entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.starts_with("pre-migration-")
                && !name.contains(".staging-")
                && e.path().is_dir()
            {
                Some((name, e.path()))
            } else {
                None
            }
        })
        .collect();
    dirs.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, old_path) in dirs.into_iter().skip(keep) {
        let _ = fs::remove_dir_all(old_path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_backup_when_disk_space_is_below_threshold() {
        let dir =
            std::env::temp_dir().join(format!("nexus-backup-low-space-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("nexus.db");
        fs::write(&db, vec![0x55u8; 4096]).unwrap();

        let outcome =
            backup_database_before_migration_with(&db, "schema_old", |_| Ok(1024)).unwrap();
        assert_eq!(
            outcome,
            PreMigrationBackupOutcome::SkippedInsufficientSpace {
                db_bytes: 4096,
                available_bytes: 1024,
                required_bytes: required_backup_free_bytes(4096),
            }
        );
        assert!(!dir.join("backups").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn copies_db_and_wal_when_space_is_sufficient() {
        let dir = std::env::temp_dir().join(format!("nexus-backup-ok-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("nexus.db");
        let wal = dir.join("nexus.db-wal");
        fs::write(&db, b"sqlite-main-bytes").unwrap();
        fs::write(&wal, b"sqlite-wal-bytes").unwrap();

        let enough = required_backup_free_bytes(64) + 1024;
        let outcome =
            backup_database_before_migration_with(&db, "schema_old", |_| Ok(enough)).unwrap();
        match outcome {
            PreMigrationBackupOutcome::Created {
                backup_dir,
                copied_bytes,
                ..
            } => {
                assert_eq!(
                    copied_bytes,
                    (b"sqlite-main-bytes".len() + b"sqlite-wal-bytes".len()) as u64
                );
                assert_eq!(
                    fs::read(backup_dir.join("nexus.db")).unwrap(),
                    b"sqlite-main-bytes"
                );
                assert_eq!(
                    fs::read(backup_dir.join("nexus.db-wal")).unwrap(),
                    b"sqlite-wal-bytes"
                );
            }
            other => panic!("expected Created, got {other:?}"),
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
