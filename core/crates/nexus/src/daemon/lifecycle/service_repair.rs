//! Disk-only repair of an existing Nexus-owned per-user service definition.
use super::*;

/// Read-only preflight for a durable upgrade plan. Does not write files or reload the manager.
/// Uses the same bounded regular-file checks and definition comparison as the repair itself.
pub fn installed_service_definition_needs_refresh(
    binary: PathBuf,
    force: bool,
) -> Result<bool, LifecycleError> {
    // A refused read-only preflight must not write shutdown-attribution files either.
    ensure_operator_supervision()?;
    let paths = DaemonPaths::resolve();
    if !is_default_nexus_home(&paths.home) {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    {
        let supervisor = SystemdUserSupervisor {
            paths: paths.clone(),
            binary: binary.clone(),
        };
        definition_needs_refresh(
            &supervisor.unit_path(),
            &systemd_unit(&binary, &paths),
            false,
            force,
        )
    }
    #[cfg(target_os = "macos")]
    {
        let supervisor = LaunchdSupervisor {
            paths: paths.clone(),
            binary: binary.clone(),
        };
        definition_needs_refresh(
            &supervisor.plist_path(),
            &launchd_service_plist(&binary, &paths.home, &paths.log_file),
            true,
            force,
        )
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (binary, paths, force);
        Ok(false)
    }
}

/// Repair the installed daemon unit/plist to the current managed executable.
/// Returns false for an absent or already-current definition. Never installs, enables,
/// bootouts, starts or stops a service; the caller owns the guarded replacement sequence.
pub fn repair_installed_service_definition(binary: PathBuf) -> Result<bool, LifecycleError> {
    repair_installed_service_definition_for_upgrade(binary, false)
}

/// Force the exact generated definition during an upgrade, including PATH and working directory.
/// The normal freshness check ignores those volatile lines; neither mode installs absent services
/// or starts/stops an existing daemon. The return value reports an actual disk definition change.
pub fn repair_installed_service_definition_for_upgrade(
    binary: PathBuf,
    force: bool,
) -> Result<bool, LifecycleError> {
    ensure_operator_supervision_for("update")?;
    let paths = DaemonPaths::resolve();
    if !is_default_nexus_home(&paths.home) {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    {
        let supervisor = SystemdUserSupervisor {
            paths: paths.clone(),
            binary: binary.clone(),
        };
        let changed = repair_definition(
            &supervisor.unit_path(),
            &systemd_unit(&binary, &paths),
            false,
            force,
        )?;
        if supervisor.installed() {
            // Reload even an unchanged file: a previous failed reload may have left the
            // correct disk definition beside stale manager state. This never stops a unit.
            CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_checked()?;
        }
        Ok(changed)
    }
    #[cfg(target_os = "macos")]
    {
        let supervisor = LaunchdSupervisor {
            paths: paths.clone(),
            binary: binary.clone(),
        };
        repair_definition(
            &supervisor.plist_path(),
            &launchd_service_plist(&binary, &paths.home, &paths.log_file),
            true,
            force,
        )
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        // Task Scheduler registration has no unit/plist file. Its existing managed updater
        // remains responsible for rewriting the task; this disk-only bridge does not register it.
        let _ = (binary, paths, force);
        Ok(false)
    }
}

// PATH and the install-time working directory are execution context, not binary freshness.
// Ignore their generated lines to keep first-command checks idempotent across shells/projects.
fn comparable_definition(body: &str, plist: bool) -> Vec<&str> {
    body.lines()
        .map(str::trim)
        .filter(|line| {
            if plist {
                !line.starts_with("<key>PATH</key><string>")
            } else {
                !line.starts_with("WorkingDirectory=") && !line.starts_with("Environment=\"PATH=")
            }
        })
        .collect()
}

fn read_definition(path: &Path) -> Result<Option<(fs::Metadata, String)>, LifecycleError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_file() || metadata.file_type().is_symlink() || metadata.len() > 256 * 1024 {
        return Err(LifecycleError::Command(
            "refusing to rewrite an invalid daemon service definition".into(),
        ));
    }
    let mut current = String::new();
    File::open(path)?
        .take(256 * 1024 + 1)
        .read_to_string(&mut current)?;
    if current.len() > 256 * 1024 {
        return Err(LifecycleError::Command(
            "daemon service definition is too large".into(),
        ));
    }
    Ok(Some((metadata, current)))
}

fn definition_matches(current: &str, expected: &str, plist: bool, force: bool) -> bool {
    current == expected
        || (!force
            && comparable_definition(current, plist) == comparable_definition(expected, plist))
}

pub(super) fn definition_needs_refresh(
    path: &Path,
    expected: &str,
    plist: bool,
    force: bool,
) -> Result<bool, LifecycleError> {
    Ok(read_definition(path)?
        .is_some_and(|(_, current)| !definition_matches(&current, expected, plist, force)))
}

pub(super) fn repair_definition(
    path: &Path,
    expected: &str,
    plist: bool,
    force: bool,
) -> Result<bool, LifecycleError> {
    let Some((metadata, current)) = read_definition(path)? else {
        return Ok(false);
    };
    if definition_matches(&current, expected, plist, force) {
        return Ok(false);
    }
    let temporary = path.with_extension(format!("nexus-repair-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.set_permissions(metadata.permissions())?;
        file.write_all(expected.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result?;
    Ok(true)
}
