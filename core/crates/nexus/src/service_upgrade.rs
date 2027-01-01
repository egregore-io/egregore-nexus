//! First-command repair after an npm replacement. No new service installation or agent authority.
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::daemon::lifecycle;
use crate::gateway_lifecycle::{gateway_status, GatewayRuntimeStatus};
use crate::gateway_service;
use crate::update::install_context::{detect_install_context, InstallMethod};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Services {
    pub daemon: bool,
    pub gateway: bool,
    pub daemon_running: bool,
    pub gateway_running: bool,
}

#[async_trait(?Send)]
#[doc(hidden)]
pub trait UpgradeBackend {
    fn services(&mut self) -> Result<Services, String>;
    fn daemon_needs_repair(&mut self, first: bool) -> Result<bool, String>;
    fn gateway_needs_repair(&mut self) -> Result<bool, String>;
    fn rewrite_daemon(&mut self, first: bool) -> Result<bool, String>;
    fn rewrite_gateway(&mut self) -> Result<bool, String>;
    fn pending(&mut self, daemon: bool, gateway: bool) -> Result<(), String>;
    fn prepare_daemon_restart(&mut self) -> Result<(), String>;
    fn stop_gateway(&mut self) -> Result<(), String>;
    async fn restart_daemon(&mut self) -> Result<(), String>;
    async fn restart_gateway(&mut self) -> Result<(), String>;
    fn complete(&mut self) -> Result<(), String>;
}

/// Definition writes are non-disruptive. Persist the restoration intent before stopping anything;
/// after interruption the next command retains that intent instead of mistaking downtime for consent.
#[doc(hidden)]
pub async fn repair_with(backend: &mut impl UpgradeBackend, first: bool) -> Result<bool, String> {
    let services = backend.services()?;
    if !services.daemon && !services.gateway {
        return Ok(false);
    }
    let daemon_changed = services.daemon && backend.daemon_needs_repair(first)?;
    let gateway_changed = services.gateway && backend.gateway_needs_repair()?;
    if !first && !daemon_changed && !gateway_changed {
        return Ok(false);
    }
    let daemon = services.daemon
        && (services.daemon_running || services.gateway_running)
        && (first || daemon_changed);
    // A broken stale Gateway may have no healthy PID but still needs its repaired registered job
    // loaded. Already-current, deliberately stopped facets are not started by an ordinary command.
    let gateway = services.gateway
        && (services.gateway_running || gateway_changed)
        && (first || gateway_changed || daemon);
    // Read-only preflight retains the only evidence of a down stale Gateway. Persist its
    // manager/restart obligation BEFORE the first definition write or daemon-reload can fail.
    backend.pending(daemon, gateway)?;
    if services.daemon {
        backend.rewrite_daemon(first)?;
    }
    if services.gateway {
        backend.rewrite_gateway()?;
    }
    if daemon {
        backend.prepare_daemon_restart()?;
    }
    if daemon && services.gateway_running {
        backend.stop_gateway()?;
    }
    if daemon {
        backend.restart_daemon().await?;
    }
    if gateway {
        backend.restart_gateway().await?;
    }
    backend.complete()?;
    Ok(true)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Stamp {
    version: u32,
    release: String,
    executable: PathBuf,
    length: u64,
    modified_ns: u128,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Record {
    stamp: Stamp,
    complete: bool,
    daemon: bool,
    gateway: bool,
}

struct SystemUpgrade {
    binary: PathBuf,
    home: PathBuf,
    stamp: Stamp,
    pending: Option<(bool, bool)>,
    restart_guard: Option<lifecycle::UpgradeRestartGuard>,
}
impl SystemUpgrade {
    fn save(&self, complete: bool, daemon: bool, gateway: bool) -> Result<(), String> {
        let temporary = self.home.join(format!(
            ".service-upgrade.{}.{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let result = (|| -> std::io::Result<()> {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temporary)?;
            serde_json::to_writer(
                &mut file,
                &Record {
                    stamp: self.stamp.clone(),
                    complete,
                    daemon,
                    gateway,
                },
            )?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            let dest = record_path(&self.home)?;
            if let Err(err) = fs::rename(&temporary, &dest) {
                // The daemon may have exchanged the legacy stamp for the
                // directory between path resolution and this installer write.
                let migrated = record_path(&self.home)?;
                if dest == migrated {
                    return Err(err);
                }
                fs::rename(&temporary, migrated)?;
            }
            #[cfg(unix)]
            File::open(&self.home)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result.map_err(|error| error.to_string())
    }
}
#[async_trait(?Send)]
impl UpgradeBackend for SystemUpgrade {
    fn services(&mut self) -> Result<Services, String> {
        let daemon = lifecycle::service_installed();
        let gateway = gateway_service::gateway_service_installed();
        let retained = self.pending.unwrap_or_default();
        Ok(Services {
            daemon,
            gateway,
            daemon_running: daemon && (retained.0 || lifecycle::dependency_running()),
            gateway_running: gateway
                && (retained.1
                    || matches!(
                        gateway_status().map_err(|e| e.to_string())?.runtime,
                        GatewayRuntimeStatus::Live { .. } | GatewayRuntimeStatus::Degraded { .. }
                    )),
        })
    }
    fn daemon_needs_repair(&mut self, first: bool) -> Result<bool, String> {
        lifecycle::installed_service_definition_needs_refresh(self.binary.clone(), first)
            .map_err(|e| e.to_string())
    }
    fn gateway_needs_repair(&mut self) -> Result<bool, String> {
        gateway_service::gateway_service_needs_refresh().map_err(|e| e.to_string())
    }
    fn rewrite_daemon(&mut self, first: bool) -> Result<bool, String> {
        lifecycle::repair_installed_service_definition_for_upgrade(self.binary.clone(), first)
            .map_err(|e| e.to_string())
    }
    fn rewrite_gateway(&mut self) -> Result<bool, String> {
        gateway_service::rewrite_installed_gateway_service_definition().map_err(|e| e.to_string())
    }
    fn pending(&mut self, daemon: bool, gateway: bool) -> Result<(), String> {
        self.save(false, daemon, gateway)
    }
    fn prepare_daemon_restart(&mut self) -> Result<(), String> {
        self.restart_guard = Some(
            lifecycle::acquire_upgrade_restart_guard(self.binary.clone())
                .map_err(|e| e.to_string())?,
        );
        Ok(())
    }
    fn stop_gateway(&mut self) -> Result<(), String> {
        gateway_service::stop_registered_gateway().map_err(|e| e.to_string())
    }
    async fn restart_daemon(&mut self) -> Result<(), String> {
        lifecycle::restart_for_upgrade(self.binary.clone())
            .await
            .map_err(|e| e.to_string())
    }
    async fn restart_gateway(&mut self) -> Result<(), String> {
        gateway_service::start_registered_gateway(true)
            .await
            .map_err(|e| e.to_string())
    }
    fn complete(&mut self) -> Result<(), String> {
        self.save(true, false, false)
    }
}

fn read_record(home: &Path) -> Result<Option<Record>, String> {
    let file = match File::open(record_path(home).map_err(|e| e.to_string())?) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let mut bytes = Vec::new();
    file.take(16_385)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > 16_384 {
        return Ok(None);
    }
    Ok(serde_json::from_slice(&bytes).ok())
}

fn record_path(home: &Path) -> std::io::Result<PathBuf> {
    let path = home.join("service-upgrade.json");
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_dir() => Ok(home.join("service-upgrade-receipt.json")),
        Ok(meta) if meta.is_file() => Ok(path),
        Ok(_) => Err(std::io::Error::other("invalid service upgrade record")),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(path),
        Err(err) => Err(err),
    }
}

/// The daemon singleton serializes this migration before readiness. Legacy
/// installers read this path *after* taking the upgrade lock, including those
/// already queued at startup. A directory rejects both that read and a stale
/// pending-record rename before either service definition can be changed.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn protect_service_upgrade_record(home: &Path) -> std::io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    use std::os::unix::fs::DirBuilderExt;
    let path = home.join("service-upgrade.json");
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    match builder.create(&path) {
        Ok(()) => return File::open(home)?.sync_all(),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let current = home.join("service-upgrade-receipt.json");
    if record_path(home)? == current {
        return Ok(());
    }
    // The new record name itself is the staging directory. EXCHANGE moves
    // whichever stamp is current at the instant of the swap to its final
    // name. No stale copy or unlink, even when another installer just saved.
    match builder.create(&current) {
        Ok(()) => {}
        Err(e)
            if e.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&current)?.is_dir()
                && fs::read_dir(&current)?.next().is_none() => {}
        Err(e) => return Err(e),
    }
    renameat_with(CWD, &current, CWD, &path, RenameFlags::EXCHANGE)?;
    File::open(home)?.sync_all()
}

/// Help/version parsing occurs before this entry. Internal daemon/mux foreground jobs never call it.
/// Use only the already validated npm launcher context, existing operator boundary and registered jobs.
pub async fn repair_npm_services() -> Result<bool, String> {
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        return Ok(false);
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        if lifecycle::ensure_operator_supervision().is_err()
            || !lifecycle::is_default_nexus_home(&lifecycle::nexus_home())
            || std::env::var_os("NEXUS_AGENT_ID").is_some_and(|v| !v.is_empty())
            || std::env::var("NEXUS_KIND").is_ok_and(|v| v == "agent")
            || std::env::var_os("NEXUS_NO_AUTOSTART")
                .is_some_and(|v| !v.is_empty() && v != "0" && v != "false")
            || std::env::var("NEXUS_INSTALL_METHOD").ok().as_deref() != Some("npm")
        {
            return Ok(false);
        }
        let context = detect_install_context().map_err(|e| e.to_string())?;
        if context.method != InstallMethod::Npm
            || context.managed_package.as_deref() != Some("@egregore/nexus")
        {
            return Ok(false);
        }
        if !lifecycle::service_installed() && !gateway_service::gateway_service_installed() {
            return Ok(false);
        }
        let home = lifecycle::nexus_home();
        // Automatic recovery, including a pending Gateway restart, is deferred
        // while Core is live. Explicit Gateway maintenance remains available.
        if crate::daemon::process_guard::DaemonSingleton::is_lock_held(&home) {
            return Ok(false);
        }
        fs::create_dir_all(&home).map_err(|e| e.to_string())?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
        }
        let lock = options
            .open(home.join("service-upgrade.lock"))
            .map_err(|e| e.to_string())?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock)
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(error) => {
                    return Err(format!(
                        "Nexus service upgrade is busy or unavailable: {error}"
                    ))
                }
            }
        }
        // A preceding installer may have brought the service up while we waited.
        if crate::daemon::process_guard::DaemonSingleton::is_lock_held(&home) {
            return Ok(false);
        }
        let metadata = fs::metadata(&context.executable).map_err(|e| e.to_string())?;
        let stamp = Stamp {
            version: 1,
            release: env!("CARGO_PKG_VERSION").into(),
            executable: context.executable.clone(),
            length: metadata.len(),
            modified_ns: metadata
                .modified()
                .unwrap_or(SystemTime::UNIX_EPOCH)
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        };
        let previous = read_record(&home)?;
        let first = !previous
            .as_ref()
            .is_some_and(|r| r.complete && r.stamp == stamp);
        let pending = previous
            .filter(|r| !r.complete)
            .map(|r| (r.daemon, r.gateway));
        let mut backend = SystemUpgrade {
            binary: context.executable,
            home,
            stamp,
            pending,
            restart_guard: None,
        };
        // The lock is retained through definition writes, real readiness and the durable completion.
        repair_with(&mut backend, first).await
    }
}
