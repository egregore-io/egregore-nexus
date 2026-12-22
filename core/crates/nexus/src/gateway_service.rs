//! Native per-user Gateway service lifecycle.

use std::env;
use std::ffi::OsString;
use std::fs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::io::{Read, Write};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Serialize;

use crate::daemon::lifecycle;
use crate::gateway_lifecycle::{
    gateway_exec_args_for_budget, gateway_memory_budget_mb, gateway_node_options_for_budget,
    gateway_status, resolve_installed_gateway, GatewayLifecycleError, GatewayPaths,
    GatewayRuntimeStatus,
};
use crate::lifecycle_process;

const SYSTEMD_SERVICE: &str = "nexus-gateway.service";
const LAUNCHD_LABEL: &str = "io.egregore.nexus.gateway";
const WINDOWS_TASK_NAME: &str = "EgregoreNexusGateway";
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const SERVICE_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const SERVICE_COMMAND_OUTPUT_LIMIT: usize = 64 * 1024;
#[cfg(any(target_os = "linux", target_os = "macos"))]
const MAX_DEFINITION_BYTES: usize = 64 * 1024;

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct DefinitionSnapshot {
    bytes: Vec<u8>,
    metadata: fs::Metadata,
}

/// Do not follow a dotfiles symlink or open a FIFO while detecting an automatic repair.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn read_definition(path: &Path) -> Result<Option<DefinitionSnapshot>, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    if !metadata.is_file() || metadata.len() > MAX_DEFINITION_BYTES as u64 {
        return Err("Gateway service definition must be a bounded regular non-symlink file".into());
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| error.to_string())?;
    let opened = file.metadata().map_err(|error| error.to_string())?;
    if !opened.is_file()
        || opened.len() > MAX_DEFINITION_BYTES as u64
        || opened.dev() != metadata.dev()
        || opened.ino() != metadata.ino()
    {
        return Err("Gateway service definition changed during validation".into());
    }
    let mut bytes = Vec::new();
    file.take(MAX_DEFINITION_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    let after = fs::symlink_metadata(path).map_err(|error| error.to_string())?;
    if bytes.len() > MAX_DEFINITION_BYTES
        || !after.is_file()
        || after.dev() != opened.dev()
        || after.ino() != opened.ino()
        || after.len() != opened.len()
        || after.modified().ok() != opened.modified().ok()
    {
        return Err("Gateway service definition changed during validation".into());
    }
    Ok(Some(DefinitionSnapshot {
        bytes,
        metadata: opened,
    }))
}

/// Replace the owned directory entry, never truncate an existing file or a symlink target.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn replace_definition(path: &Path, contents: &[u8]) -> Result<(), String> {
    if contents.len() > MAX_DEFINITION_BYTES {
        return Err("Gateway service definition exceeds its byte limit".into());
    }
    let original = read_definition(path)?;
    let parent = path
        .parent()
        .ok_or("Gateway service definition has no parent")?;
    let parent_directory = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(parent)
        .map_err(|error| error.to_string())?;
    let staged = parent.join(format!(".nexus-gateway-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&staged)
        .map_err(|error| error.to_string())?;
    let result = (|| {
        if let Some(original) = &original {
            file.set_permissions(fs::Permissions::from_mode(original.metadata.mode() & 0o777))
                .map_err(|error| error.to_string())?;
        }
        file.write_all(contents)
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        let current = read_definition(path)?;
        let unchanged = match (&original, &current) {
            (None, None) => true,
            (Some(old), Some(now)) => {
                old.metadata.dev() == now.metadata.dev()
                    && old.metadata.ino() == now.metadata.ino()
                    && old.bytes == now.bytes
            }
            _ => false,
        };
        if !unchanged {
            return Err("Gateway service definition changed before replacement".into());
        }
        let directory = parent_directory
            .metadata()
            .map_err(|error| error.to_string())?;
        let current_directory = fs::symlink_metadata(parent).map_err(|error| error.to_string())?;
        let stage = fs::symlink_metadata(&staged).map_err(|error| error.to_string())?;
        let written = file.metadata().map_err(|error| error.to_string())?;
        if !current_directory.is_dir()
            || current_directory.dev() != directory.dev()
            || current_directory.ino() != directory.ino()
            || !stage.is_file()
            || stage.dev() != written.dev()
            || stage.ino() != written.ino()
        {
            return Err("Gateway service definition directory changed before replacement".into());
        }
        fs::rename(&staged, path).map_err(|error| error.to_string())?;
        parent_directory
            .sync_all()
            .map_err(|error| error.to_string())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&staged);
    }
    result
}

const LAUNCHD_UNLOAD_POLL_ATTEMPTS: usize = 100;
const LAUNCHD_UNLOAD_POLL_DELAY: Duration = Duration::from_millis(50);
const LAUNCHD_BOOTSTRAP_MAX_ATTEMPTS: usize = 8;
const LAUNCHD_BOOTSTRAP_RETRY_DELAY: Duration = Duration::from_millis(50);

fn is_transient_launchd_bootstrap_exit(code: Option<i32>) -> bool {
    // macOS launchd returns 5 (EIO: "Bootstrap failed: 5: Input/output error") or 113
    // (ENOSERVICE) transiently while an earlier `bootout` teardown is still settling.
    matches!(code, Some(5 | 113))
}

fn launchd_bootstrap_with_retry(
    domain: &str,
    definition: &str,
    run: &mut impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    sleep: &mut impl FnMut(Duration),
) -> Result<(), String> {
    let mut attempt = 0;
    loop {
        match run(&["bootstrap", domain, definition]) {
            Ok(()) => return Ok(()),
            Err((code, error))
                if is_transient_launchd_bootstrap_exit(code)
                    && attempt + 1 < LAUNCHD_BOOTSTRAP_MAX_ATTEMPTS =>
            {
                attempt += 1;
                sleep(LAUNCHD_BOOTSTRAP_RETRY_DELAY);
            }
            Err((_, error)) => return Err(error),
        }
    }
}

fn wait_for_launchd_unload(
    target: &str,
    run: &mut impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    sleep: &mut impl FnMut(Duration),
) -> Result<(), String> {
    for attempt in 0..LAUNCHD_UNLOAD_POLL_ATTEMPTS {
        match run(&["print", target]) {
            Err((Some(113), _)) => return Ok(()),
            Ok(()) => {
                if attempt + 1 < LAUNCHD_UNLOAD_POLL_ATTEMPTS {
                    sleep(LAUNCHD_UNLOAD_POLL_DELAY);
                }
            }
            Err((_, error)) => return Err(error),
        }
    }
    Err(format!(
        "timed out waiting for launchd service {target} to unload after bootout"
    ))
}

#[doc(hidden)]
pub fn launchd_start_with(
    domain: &str,
    label: &str,
    definition: &str,
    restart: bool,
    mut run: impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
) -> Result<(), String> {
    launchd_start_with_sleep(
        domain,
        label,
        definition,
        restart,
        &mut run,
        &mut std::thread::sleep,
    )
}

#[doc(hidden)]
pub fn launchd_start_with_sleep(
    domain: &str,
    label: &str,
    definition: &str,
    restart: bool,
    run: &mut impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    sleep: &mut impl FnMut(Duration),
) -> Result<(), String> {
    let target = format!("{domain}/{label}");
    match run(&["print", &target]) {
        Ok(()) => {
            let kickstart = if restart {
                run(&["kickstart", "-k", &target])
            } else {
                run(&["kickstart", &target])
            };
            match kickstart {
                Ok(()) => Ok(()),
                // Service finished unloading between `print` and `kickstart`: bootstrap cleanly.
                Err((Some(113), _)) => launchd_bootstrap_with_retry(domain, definition, run, sleep),
                Err((_, error)) => Err(error),
            }
        }
        // launchctl's ENOSERVICE, not a generic failed query or missing GUI domain.
        Err((Some(113), _)) => launchd_bootstrap_with_retry(domain, definition, run, sleep),
        Err((_, error)) => Err(error),
    }
}

#[doc(hidden)]
pub fn launchd_stop_with(
    target: &str,
    mut run: impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
) -> Result<(), String> {
    launchd_stop_with_sleep(target, &mut run, &mut std::thread::sleep).map(|_| ())
}

fn launchd_stop_with_sleep(
    target: &str,
    run: &mut impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    sleep: &mut impl FnMut(Duration),
) -> Result<bool, String> {
    match run(&["print", target]) {
        Ok(()) => match run(&["bootout", target]) {
            Ok(()) => {
                wait_for_launchd_unload(target, run, sleep)?;
                Ok(true)
            }
            // Service finished unloading between `print` and `bootout`.
            Err((Some(113), _)) => Ok(true),
            Err((_, error)) => Err(error),
        },
        Err((Some(113), _)) => Ok(false),
        Err((_, error)) => Err(error),
    }
}

/// A restart after a plist rewrite must replace launchd's cached ProgramArguments.
#[doc(hidden)]
pub fn launchd_restart_with(
    domain: &str,
    label: &str,
    definition: &str,
    mut run: impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
) -> Result<(), String> {
    launchd_restart_with_sleep(
        domain,
        label,
        definition,
        &mut run,
        &mut std::thread::sleep,
    )
}

#[doc(hidden)]
pub fn launchd_restart_with_sleep(
    domain: &str,
    label: &str,
    definition: &str,
    run: &mut impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    sleep: &mut impl FnMut(Duration),
) -> Result<(), String> {
    let target = format!("{domain}/{label}");
    if launchd_stop_with_sleep(&target, run, sleep)? {
        // `launchd_stop_with_sleep` already confirmed ENOSERVICE (113) after `bootout`:
        // bootstrap directly with transient teardown-settling retry.
        launchd_bootstrap_with_retry(domain, definition, run, sleep)
    } else {
        launchd_start_with_sleep(domain, label, definition, false, run, sleep)
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn launchd_command(args: &[&str]) -> Result<(), (Option<i32>, String)> {
    lifecycle_process::run_bounded(
        Command::new("launchctl").args(args),
        "launchd service command",
        SERVICE_COMMAND_TIMEOUT,
        SERVICE_COMMAND_OUTPUT_LIMIT,
    )
    .map(|_| ())
    .map_err(|error| {
        let code = match &error {
            lifecycle_process::BoundedProcessError::Exit { status, .. } => status.code(),
            _ => None,
        };
        (code, error.to_string())
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayServiceSpec {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub home: PathBuf,
    pub log: PathBuf,
    pub allow_talk_links: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GatewayServiceReport {
    pub installed: bool,
    pub running: bool,
    pub supervisor: String,
    pub definition: Option<PathBuf>,
}

#[async_trait(?Send)]
#[doc(hidden)]
pub trait GatewayServiceBackend {
    async fn ensure_daemon_service(&mut self) -> Result<(), String>;
    fn resolve_gateway(&mut self) -> Result<GatewayServiceSpec, String>;
    fn definition_matches(&mut self, spec: &GatewayServiceSpec) -> Result<bool, String>;
    fn write_definition(&mut self, spec: &GatewayServiceSpec) -> Result<(), String>;
    fn reload(&mut self) -> Result<(), String>;
    fn enable(&mut self) -> Result<(), String>;
    fn start(&mut self) -> Result<(), String>;
    fn restart(&mut self) -> Result<(), String>;
    async fn wait_healthy(&mut self) -> Result<(), String>;
    fn stop(&mut self) -> Result<(), String>;
    fn disable(&mut self) -> Result<(), String>;
    fn remove_definition(&mut self) -> Result<(), String>;
    fn installed(&self) -> bool;
}

/// Rewrite an existing managed definition without starting or stopping either service.
#[doc(hidden)]
pub fn rewrite_gateway_service_definition_with<B: GatewayServiceBackend>(
    backend: &mut B,
) -> Result<bool, String> {
    if !backend.installed() {
        return Ok(false);
    }
    let spec = backend.resolve_gateway()?;
    if backend.definition_matches(&spec)? {
        return Ok(false);
    }
    backend.write_definition(&spec)?;
    backend.reload()?;
    Ok(true)
}

/// Read-only detection for the first-command upgrade coordinator. A known managed definition
/// may have an operator-edited PATH; its launcher still has to match this installation.
pub fn gateway_service_needs_refresh() -> Result<bool, GatewayLifecycleError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut backend = SystemGatewayServiceBackend::new();
        if !backend.installed() {
            return Ok(false);
        }
        let spec = backend
            .resolve_gateway()
            .map_err(GatewayLifecycleError::lifecycle)?;
        return backend
            .definition_matches(&spec)
            .map(|matches| !matches)
            .map_err(GatewayLifecycleError::lifecycle);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    Ok(false)
}

/// Repair only an installed Unix definition; preserve a stopped facet. The coordinator must
/// explicitly restart previously running services and await their readiness after repair.
pub fn rewrite_installed_gateway_service_definition() -> Result<bool, GatewayLifecycleError> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut backend = SystemGatewayServiceBackend::new();
        if !backend.installed() {
            return Ok(false);
        }
        lifecycle::ensure_operator_supervision()?;
        return rewrite_gateway_service_definition_with(&mut backend)
            .map_err(GatewayLifecycleError::lifecycle);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    Ok(false)
}

pub async fn install_gateway_service_with<B: GatewayServiceBackend>(
    backend: &mut B,
) -> Result<GatewayServiceReport, String> {
    backend.ensure_daemon_service().await?;
    let spec = backend.resolve_gateway()?;
    let was_installed = backend.installed();
    backend.write_definition(&spec)?;
    backend.enable()?;
    if was_installed && cfg!(any(target_os = "linux", target_os = "macos")) {
        backend.restart()?;
    } else {
        backend.start()?;
    }
    backend.wait_healthy().await?;
    Ok(GatewayServiceReport {
        installed: true,
        running: true,
        supervisor: platform_label().into(),
        definition: None,
    })
}

pub fn uninstall_gateway_service_with<B: GatewayServiceBackend>(
    backend: &mut B,
) -> Result<GatewayServiceReport, String> {
    if !backend.installed() {
        return Ok(GatewayServiceReport {
            installed: false,
            running: false,
            supervisor: platform_label().into(),
            definition: None,
        });
    }
    backend.stop()?;
    backend.disable()?;
    backend.remove_definition()?;
    Ok(GatewayServiceReport {
        installed: false,
        running: false,
        supervisor: platform_label().into(),
        definition: None,
    })
}

pub async fn install_gateway_service() -> Result<GatewayServiceReport, GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    let mut backend = SystemGatewayServiceBackend::new();
    lifecycle::ensure_default_nexus_home_for_service(&backend.paths.home, "install")?;
    let mut report = install_gateway_service_with(&mut backend)
        .await
        .map_err(GatewayLifecycleError::lifecycle)?;
    report.definition = Some(backend.definition_path());
    Ok(report)
}

pub fn uninstall_gateway_service() -> Result<GatewayServiceReport, GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    let mut backend = SystemGatewayServiceBackend::new();
    lifecycle::ensure_default_nexus_home_for_service(&backend.paths.home, "uninstall")?;
    // Remove the dependent supervisor first (especially launchd's KeepAlive job).
    if crate::webconsole_service::installed() {
        crate::webconsole_service::uninstall().map_err(GatewayLifecycleError::lifecycle)?;
    }
    let mut report =
        uninstall_gateway_service_with(&mut backend).map_err(GatewayLifecycleError::lifecycle)?;
    report.definition = Some(backend.definition_path());
    Ok(report)
}

pub fn rewrite_gateway_service() -> Result<(), GatewayLifecycleError> {
    rewrite_gateway_service_definition_with(&mut SystemGatewayServiceBackend::new())
        .map(|_| ())
        .map_err(GatewayLifecycleError::lifecycle)
}

pub fn gateway_service_status() -> Result<GatewayServiceReport, GatewayLifecycleError> {
    let backend = SystemGatewayServiceBackend::new();
    let installed = backend.installed();
    let running = gateway_status()
        .map(|report| matches!(report.runtime, GatewayRuntimeStatus::Live { .. }))
        .unwrap_or(false);
    Ok(GatewayServiceReport {
        installed,
        running,
        supervisor: platform_label().into(),
        definition: Some(backend.definition_path()),
    })
}

/// Registration selects the supervisor path; health never permits a detached fallback.
pub(crate) fn gateway_service_installed() -> bool {
    SystemGatewayServiceBackend::new().installed()
}

pub(crate) async fn start_registered_gateway(restart: bool) -> Result<(), GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    let mut backend = SystemGatewayServiceBackend::new();
    lifecycle::ensure_default_nexus_home_for_service(
        &backend.paths.home,
        if restart { "restart" } else { "start" },
    )?;
    if !backend.installed() {
        return Err(GatewayLifecycleError::lifecycle(
            "Gateway service is not installed",
        ));
    }
    backend
        .ensure_daemon_service()
        .await
        .map_err(GatewayLifecycleError::lifecycle)?;
    let changed = backend
        .refresh_definition()
        .map_err(GatewayLifecycleError::lifecycle)?;
    if restart || changed {
        backend
            .restart()
            .map_err(GatewayLifecycleError::lifecycle)?;
    } else {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        backend.start().map_err(GatewayLifecycleError::lifecycle)?;
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        if !gateway_service_status()?.running {
            backend.start().map_err(GatewayLifecycleError::lifecycle)?;
        }
    }
    backend
        .wait_healthy()
        .await
        .map_err(GatewayLifecycleError::lifecycle)
}

pub(crate) fn stop_registered_gateway() -> Result<(), GatewayLifecycleError> {
    lifecycle::ensure_operator_supervision()?;
    let backend = SystemGatewayServiceBackend::new();
    lifecycle::ensure_default_nexus_home_for_service(&backend.paths.home, "stop")?;
    backend
        .stop_checked()
        .map_err(GatewayLifecycleError::lifecycle)
}

struct SystemGatewayServiceBackend {
    paths: GatewayPaths,
}

impl SystemGatewayServiceBackend {
    fn new() -> Self {
        Self {
            paths: GatewayPaths::resolve(),
        }
    }

    fn refresh_definition(&mut self) -> Result<bool, String> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            return rewrite_gateway_service_definition_with(self);
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Ok(false)
    }

    fn definition_path(&self) -> PathBuf {
        #[cfg(target_os = "linux")]
        {
            return config_home().join("systemd/user").join(SYSTEMD_SERVICE);
        }
        #[cfg(target_os = "macos")]
        {
            return user_home()
                .join("Library/LaunchAgents")
                .join(format!("{LAUNCHD_LABEL}.plist"));
        }
        #[cfg(target_os = "windows")]
        {
            return self.paths.home.join("gateway-task.ps1");
        }
        #[allow(unreachable_code)]
        self.paths.home.join("gateway-service")
    }

    fn command_checked(&self, program: &str, args: &[String]) -> Result<(), String> {
        let mut command = Command::new(program);
        command.args(args);
        lifecycle_process::run_bounded(
            &mut command,
            "Gateway service-manager command",
            SERVICE_COMMAND_TIMEOUT,
            SERVICE_COMMAND_OUTPUT_LIMIT,
        )
        .map(|_| ())
        .map_err(|error| format!("{program} service command failed: {error}"))
    }

    // Explicit lifecycle commands must not use install/uninstall's best-effort cleanup.
    fn stop_checked(&self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "stop")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        return self.command_checked(
            "systemctl",
            &["--user".into(), "stop".into(), SYSTEMD_SERVICE.into()],
        );
        #[cfg(target_os = "macos")]
        return launchd_stop_with(
            &format!("gui/{}/{}", current_uid(), LAUNCHD_LABEL),
            launchd_command,
        );
        #[cfg(target_os = "windows")]
        return self.command_checked(
            "schtasks.exe",
            &["/End".into(), "/TN".into(), WINDOWS_TASK_NAME.into()],
        );
        #[allow(unreachable_code)]
        Err("unsupported Gateway service platform".into())
    }
}

#[async_trait(?Send)]
impl GatewayServiceBackend for SystemGatewayServiceBackend {
    async fn ensure_daemon_service(&mut self) -> Result<(), String> {
        lifecycle::ensure_service_installed()
            .await
            .map_err(|error| error.to_string())
    }

    fn resolve_gateway(&mut self) -> Result<GatewayServiceSpec, String> {
        let installation = resolve_installed_gateway().map_err(|error| error.to_string())?;
        Ok(GatewayServiceSpec {
            executable: installation.executable,
            args: installation.args,
            home: self.paths.home.clone(),
            log: self.paths.log.clone(),
            allow_talk_links: crate::gateway_lifecycle::allow_talk_links_configured(
                &self.paths.home,
            ),
        })
    }

    fn definition_matches(&mut self, spec: &GatewayServiceSpec) -> Result<bool, String> {
        #[cfg(target_os = "linux")]
        let expected = systemd_unit(spec);
        #[cfg(target_os = "macos")]
        let expected = launchd_plist(spec);
        #[cfg(target_os = "windows")]
        let expected = windows_runner_script(spec);
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        let expected = String::new();
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return read_definition(&self.definition_path())?
            .ok_or_else(|| "Gateway service definition disappeared".to_owned())
            .map(|current| current.bytes == expected.as_bytes());
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        fs::read(self.definition_path())
            .map(|current| current == expected.as_bytes())
            .map_err(|error| error.to_string())
    }

    fn write_definition(&mut self, spec: &GatewayServiceSpec) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "write")
            .map_err(|error| error.to_string())?;
        let path = self.definition_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        #[cfg(target_os = "linux")]
        replace_definition(&path, systemd_unit(spec).as_bytes())?;
        #[cfg(target_os = "macos")]
        {
            replace_definition(&path, launchd_plist(spec).as_bytes())?;
        }
        #[cfg(target_os = "windows")]
        {
            let script = windows_runner_script(spec);
            fs::write(&path, script).map_err(|error| error.to_string())?;
            self.command_checked(
                "powershell.exe",
                &[
                    "-NoProfile".into(),
                    "-NonInteractive".into(),
                    "-ExecutionPolicy".into(),
                    "Bypass".into(),
                    "-Command".into(),
                    windows_registration_script(spec),
                ],
            )?;
        }
        Ok(())
    }

    fn reload(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "reload")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        return self.command_checked("systemctl", &["--user".into(), "daemon-reload".into()]);
        #[cfg(not(target_os = "linux"))]
        Ok(())
    }

    fn enable(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "enable")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        {
            self.reload()?;
            return self.command_checked(
                "systemctl",
                &["--user".into(), "enable".into(), SYSTEMD_SERVICE.into()],
            );
        }
        #[cfg(any(target_os = "macos", target_os = "windows"))]
        {
            return Ok(());
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            Err("Gateway service installation is unsupported on this platform".into())
        }
    }

    fn start(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "start")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        return self.command_checked(
            "systemctl",
            &["--user".into(), "start".into(), SYSTEMD_SERVICE.into()],
        );
        #[cfg(target_os = "macos")]
        return launchd_start_with(
            &format!("gui/{}", current_uid()),
            LAUNCHD_LABEL,
            &self.definition_path().display().to_string(),
            false,
            launchd_command,
        );
        #[cfg(target_os = "windows")]
        return self.command_checked(
            "schtasks.exe",
            &["/Run".into(), "/TN".into(), WINDOWS_TASK_NAME.into()],
        );
        #[allow(unreachable_code)]
        Err("Gateway service installation is unsupported on this platform".into())
    }

    fn restart(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "restart")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        {
            // Also cover a definition-only rewrite performed by an earlier coordinator call.
            self.reload()?;
            return self.command_checked(
                "systemctl",
                &["--user".into(), "restart".into(), SYSTEMD_SERVICE.into()],
            );
        }
        #[cfg(target_os = "macos")]
        return launchd_restart_with(
            &format!("gui/{}", current_uid()),
            LAUNCHD_LABEL,
            &self.definition_path().display().to_string(),
            launchd_command,
        );
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            self.stop_checked()?;
            self.start()
        }
    }

    async fn wait_healthy(&mut self) -> Result<(), String> {
        let deadline = Instant::now() + READY_TIMEOUT;
        while Instant::now() < deadline {
            if gateway_status()
                .map(|report| matches!(report.runtime, GatewayRuntimeStatus::Live { .. }))
                .unwrap_or(false)
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(format!(
            "Gateway service did not become healthy; inspect {}",
            self.paths.log.display()
        ))
    }

    fn stop(&mut self) -> Result<(), String> {
        ignore_absent(self.stop_checked())
    }

    fn disable(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "disable")
            .map_err(|error| error.to_string())?;
        #[cfg(target_os = "linux")]
        return ignore_absent(self.command_checked(
            "systemctl",
            &["--user".into(), "disable".into(), SYSTEMD_SERVICE.into()],
        ));
        #[cfg(target_os = "windows")]
        return ignore_absent(self.command_checked(
            "schtasks.exe",
            &[
                "/Delete".into(),
                "/TN".into(),
                WINDOWS_TASK_NAME.into(),
                "/F".into(),
            ],
        ));
        #[cfg(not(any(target_os = "linux", target_os = "windows")))]
        Ok(())
    }

    fn remove_definition(&mut self) -> Result<(), String> {
        lifecycle::ensure_default_nexus_home_for_service(&self.paths.home, "uninstall")
            .map_err(|error| error.to_string())?;
        match fs::remove_file(self.definition_path()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
        #[cfg(target_os = "linux")]
        self.command_checked("systemctl", &["--user".into(), "daemon-reload".into()])?;
        Ok(())
    }

    fn installed(&self) -> bool {
        if !lifecycle::is_default_nexus_home(&self.paths.home) {
            return false;
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return match fs::symlink_metadata(self.definition_path()) {
            Ok(_) => true,
            Err(error) => error.kind() != std::io::ErrorKind::NotFound,
        };
        #[cfg(target_os = "windows")]
        {
            return self
                .command_checked(
                    "schtasks.exe",
                    &["/Query".into(), "/TN".into(), WINDOWS_TASK_NAME.into()],
                )
                .is_ok();
        }
        #[allow(unreachable_code)]
        false
    }
}

/// Auto-discover a sibling bundled `recording-worker/bin/python` next to the installed Gateway
/// runtime (or under `<NEXUS_HOME>/runtime/recording-worker/bin/python`) so fresh-install
/// Gateway services enable PACT recording out of the box without manual env configuration (`T-1701`).
pub fn discover_bundled_recording_env(spec: &GatewayServiceSpec) -> Option<(PathBuf, PathBuf)> {
    let mut roots: Vec<PathBuf> = Vec::new();
    let mut push_unique = |p: PathBuf| {
        if !roots.contains(&p) {
            roots.push(p);
        }
    };
    for arg in &spec.args {
        let p = PathBuf::from(arg);
        if p.is_absolute() {
            let mut cur = p.parent();
            for _ in 0..4 {
                if let Some(dir) = cur {
                    push_unique(dir.to_path_buf());
                    cur = dir.parent();
                } else {
                    break;
                }
            }
        }
    }
    if spec.executable.is_absolute() {
        let mut cur = spec.executable.parent();
        for _ in 0..3 {
            if let Some(dir) = cur {
                push_unique(dir.to_path_buf());
                cur = dir.parent();
            } else {
                break;
            }
        }
    }
    push_unique(spec.home.join("runtime"));
    for root in roots {
        let candidate = root.join("recording-worker").join("bin").join("python");
        if candidate.exists() {
            #[cfg(unix)]
            {
                if let Ok(meta) = fs::metadata(&candidate) {
                    if meta.is_file() && (meta.mode() & 0o111) != 0 {
                        return Some((candidate, spec.home.join("recordings")));
                    }
                }
            }
            #[cfg(not(unix))]
            {
                if candidate.is_file() {
                    return Some((candidate, spec.home.join("recordings")));
                }
            }
        }
    }
    None
}

pub fn systemd_unit(spec: &GatewayServiceSpec) -> String {
    let budget_mb = gateway_memory_budget_mb(&spec.home);
    let exec_args = gateway_exec_args_for_budget(&spec.executable, &spec.args, budget_mb);
    let exec_start = std::iter::once(systemd_quote(&spec.executable))
        .chain(
            exec_args
                .iter()
                .map(|arg| systemd_quote_value(&arg.to_string_lossy())),
        )
        .collect::<Vec<_>>()
        .join(" ");
    let talk_env = if spec.allow_talk_links {
        "Environment=NEXUS_ALLOW_TALK_LINKS=1\n"
    } else {
        ""
    };
    let recording_env = if let Some((python, root)) = discover_bundled_recording_env(spec) {
        format!(
            "Environment={}\nEnvironment={}\n",
            systemd_quote_value(&format!("NEXUS_RECORDING_PYTHON={}", python.display())),
            systemd_quote_value(&format!("NEXUS_RECORDING_ROOT={}", root.display())),
        )
    } else {
        String::new()
    };
    let node_options = gateway_node_options_for_budget(budget_mb);
    let memory_env = format!(
        "Environment={}\nEnvironment=MALLOC_ARENA_MAX=2\nEnvironment=NEXUS_GATEWAY_MEMORY_BUDGET_MB={}\n",
        systemd_quote_value(&format!("NODE_OPTIONS={node_options}")),
        budget_mb,
    );
    format!(
        "[Unit]\nDescription=Egregore Nexus Gateway\nRequires=nexus-daemon.service\nAfter=nexus-daemon.service\nPartOf=nexus-daemon.service\n\n[Service]\nType=simple\nExecStart={}\nEnvironment={}\nEnvironment=NEXUS_GATEWAY_DISCOVERY=write\n{}{}{}Restart=on-failure\nRestartSec=2\nStandardOutput={}\nStandardError={}\n\n[Install]\nWantedBy=default.target\n",
        exec_start,
        systemd_quote_value(&format!("NEXUS_HOME={}", spec.home.display())),
        memory_env,
        talk_env,
        recording_env,
        systemd_quote_value(&format!("append:{}", spec.log.display())),
        systemd_quote_value(&format!("append:{}", spec.log.display())),
    )
}

pub fn launchd_plist(spec: &GatewayServiceSpec) -> String {
    let budget_mb = gateway_memory_budget_mb(&spec.home);
    let exec_args = gateway_exec_args_for_budget(&spec.executable, &spec.args, budget_mb);
    let program_arguments = std::iter::once(spec.executable.to_string_lossy().into_owned())
        .chain(
            exec_args
                .iter()
                .map(|arg| arg.to_string_lossy().into_owned()),
        )
        .map(|arg| format!("<string>{}</string>", xml_escape(&arg)))
        .collect::<String>();
    let talk_env = if spec.allow_talk_links {
        "<key>NEXUS_ALLOW_TALK_LINKS</key><string>1</string>"
    } else {
        ""
    };
    let recording_env = if let Some((python, root)) = discover_bundled_recording_env(spec) {
        format!(
            "<key>NEXUS_RECORDING_PYTHON</key><string>{}</string><key>NEXUS_RECORDING_ROOT</key><string>{}</string>",
            xml_escape(&python.to_string_lossy()),
            xml_escape(&root.to_string_lossy()),
        )
    } else {
        String::new()
    };
    let node_options = gateway_node_options_for_budget(budget_mb);
    let memory_env = format!(
        "<key>NODE_OPTIONS</key><string>{}</string><key>MALLOC_ARENA_MAX</key><string>2</string><key>NEXUS_GATEWAY_MEMORY_BUDGET_MB</key><string>{}</string>",
        xml_escape(&node_options),
        budget_mb,
    );
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>{}</string>\n<key>ProgramArguments</key><array>{}</array>\n<key>EnvironmentVariables</key><dict><key>NEXUS_HOME</key><string>{}</string><key>NEXUS_GATEWAY_DISCOVERY</key><string>write</string>{}{}{}</dict>\n<key>RunAtLoad</key><true/>\n<key>KeepAlive</key><true/>\n<key>StandardOutPath</key><string>{}</string>\n<key>StandardErrorPath</key><string>{}</string>\n</dict></plist>\n",
        LAUNCHD_LABEL,
        program_arguments,
        xml_escape(&spec.home.to_string_lossy()),
        memory_env,
        talk_env,
        recording_env,
        xml_escape(&spec.log.to_string_lossy()),
        xml_escape(&spec.log.to_string_lossy()),
    )
}

pub fn windows_registration_script(spec: &GatewayServiceSpec) -> String {
    let runner = spec.home.join("gateway-task.ps1");
    format!(
        "$action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File {}'\n$trigger = New-ScheduledTaskTrigger -AtLogOn\n$settings = New-ScheduledTaskSettingsSet -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero)\n$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited\nRegister-ScheduledTask -TaskName '{}' -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null\n# {}\n",
        powershell_literal(&runner.to_string_lossy()),
        WINDOWS_TASK_NAME,
        powershell_literal(&spec.executable.to_string_lossy()),
    )
}

/// Render the PowerShell runner the scheduled task executes.
///
/// PowerShell runs a `.cmd`/`.bat` shim directly. Routing it through `cmd.exe /S /C` instead
/// required hand-quoting the path, and PowerShell passes those quotes through literally, so `/S`
/// stripped them back off and any installation path containing a space was split.
pub fn windows_runner_script(spec: &GatewayServiceSpec) -> String {
    let budget_mb = gateway_memory_budget_mb(&spec.home);
    let exec_args = gateway_exec_args_for_budget(&spec.executable, &spec.args, budget_mb);
    let command_parts = std::iter::once(powershell_literal(&spec.executable.to_string_lossy()))
        .chain(
            exec_args
                .iter()
                .map(|arg| powershell_literal(&arg.to_string_lossy())),
        )
        .collect::<Vec<_>>()
        .join(" ");
    let invocation = format!("& {command_parts}");
    let talk_env = if spec.allow_talk_links {
        "$env:NEXUS_ALLOW_TALK_LINKS = '1'\n"
    } else {
        ""
    };
    let node_options = gateway_node_options_for_budget(budget_mb);
    let memory_env = format!(
        "$env:NODE_OPTIONS = {}\n$env:MALLOC_ARENA_MAX = '2'\n$env:NEXUS_GATEWAY_MEMORY_BUDGET_MB = '{}'\n",
        powershell_literal(&node_options),
        budget_mb,
    );
    format!(
        "$env:NEXUS_HOME = {}\n$env:NEXUS_GATEWAY_DISCOVERY = 'write'\n{}{}{}\nexit $LASTEXITCODE\n",
        powershell_literal(&spec.home.to_string_lossy()),
        memory_env,
        talk_env,
        invocation,
    )
}

fn systemd_quote(path: &Path) -> String {
    systemd_quote_value(&path.to_string_lossy())
}

fn systemd_quote_value(value: &str) -> String {
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace(['\n', '\r'], "")
    )
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn powershell_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''").replace(['\n', '\r'], ""))
}

fn ignore_absent(result: Result<(), String>) -> Result<(), String> {
    result.or(Ok(()))
}

fn platform_label() -> &'static str {
    if cfg!(target_os = "linux") {
        "systemd"
    } else if cfg!(target_os = "macos") {
        "launchd"
    } else if cfg!(target_os = "windows") {
        "task-scheduler"
    } else {
        "unsupported"
    }
}

fn user_home() -> PathBuf {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn config_home() -> PathBuf {
    env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| user_home().join(".config"))
}

#[cfg(target_os = "macos")]
fn current_uid() -> String {
    unsafe { libc::geteuid() }.to_string()
}
