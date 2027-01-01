//! Daemon lifecycle CLI support.
//!
//! `nexus daemon run` remains the foreground development loop. The rest of this module backs the
//! operator-facing lifecycle surface (`start`, `stop`, `restart`, `status`, `logs`, `doctor`, and
//! service installation) without exposing those supervision verbs to daemon-launched agents.

use std::env;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::thread;
use std::time::{Duration, SystemTime};

use clap::{Args, Parser, Subcommand};
use nexus_common::{config::expand_tilde, now, Config, NexusError};
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::CommandIntents;
use nexus_store::{DaemonStore, Store};
use sha2::{Digest, Sha256};

use crate::daemon::session_mint::OwnerKeyNotice;
use crate::lifecycle_process;

mod readiness;
mod service_repair;
pub use readiness::wait_for_daemon_ready;
pub use service_repair::{
    installed_service_definition_needs_refresh, repair_installed_service_definition,
    repair_installed_service_definition_for_upgrade,
};

const DAEMON_READY_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(target_os = "linux")]
mod linux_stop;

#[cfg(target_os = "linux")]
const SYSTEMD_SERVICE: &str = "nexus-daemon.service";
#[cfg(target_os = "linux")]
const LEGACY_SYSTEMD_SQLD_SERVICE: &str = "nexus-sqld.service";
const WINDOWS_TASK_NAME: &str = "EgregoreNexusDaemon";
const LAUNCHD_LABEL: &str = "io.egregore.nexus.daemon";
const OPERATOR_ONLY: &str = "daemon supervision is operator-only";
const SHUTDOWN_ATTRIBUTION: &str = "daemon-shutdown-request.json";
const DEFAULT_STOP_GRACE: Duration = Duration::from_secs(45);
const FORCE_STOP_GRACE: Duration = Duration::from_secs(10);
const SERVICE_HELPER_TIMEOUT: Duration = Duration::from_secs(5);
// Cold Windows PowerShell + CIM registration can exceed the ordinary query budget.
#[cfg(windows)]
const WINDOWS_TASK_INSTALL_TIMEOUT: Duration = Duration::from_secs(30);
// Task Scheduler first launches its PowerShell action; cold action startup can consume the
// direct-child readiness budget before Nexus even starts. Bound that whole scheduled launch
// separately, without retrying /Run or treating manager acceptance as native readiness.
#[cfg(windows)]
const WINDOWS_TASK_START_TIMEOUT: Duration = Duration::from_secs(60);
const SERVICE_HELPER_OUTPUT_LIMIT: usize = 64 * 1024;

/// Parser for the daemon arm of the `nexus` binary.
#[derive(Parser, Debug)]
#[command(name = "nexus", about = "Nexus daemon lifecycle")]
pub struct DaemonCli {
    #[command(subcommand)]
    command: DaemonRootCommand,
}

#[derive(Subcommand, Debug)]
enum DaemonRootCommand {
    /// Manage the local Nexus daemon.
    Daemon(DaemonArgs),
}

impl DaemonCli {
    /// Return the parsed `daemon` arguments.
    pub fn into_daemon_args(self) -> DaemonArgs {
        match self.command {
            DaemonRootCommand::Daemon(args) => args,
        }
    }
}

/// Arguments under `nexus daemon`.
#[derive(Args, Debug)]
pub struct DaemonArgs {
    #[command(subcommand)]
    pub command: Option<DaemonCommand>,
}

/// `nexus daemon <verb>`.
#[derive(Subcommand, Debug)]
pub enum DaemonCommand {
    /// Run the daemon in the foreground. This is the development loop.
    Run,
    /// Start the daemon detached under the platform supervisor when installed, else self-daemonize.
    Start(StartArgs),
    /// Stop the daemon gracefully.
    Stop(StopArgs),
    /// Stop then start the daemon. This is the deploy primitive.
    Restart(RestartArgs),
    /// Print daemon health and exit with 0 healthy, 1 degraded, 2 down.
    Status,
    /// Tail daemon logs.
    Logs(LogsArgs),
    /// Read-only lifecycle preflight (pass `--link-accounts` or confirm interactively to link unlinked agents).
    Doctor(DoctorArgs),
    /// Install, enable, and start the platform supervisor unit/service.
    Install(InstallArgs),
    /// Stop and remove the platform supervisor unit/service.
    Uninstall,
}

/// `nexus daemon start` flags.
#[derive(Args, Debug)]
pub struct StartArgs {
    /// Alias for `nexus daemon run`.
    #[arg(long)]
    pub foreground: bool,
    /// Binary to execute when using the self-daemonizing fallback.
    #[arg(long)]
    pub binary: Option<PathBuf>,
}

/// `nexus daemon stop` flags.
#[derive(Args, Debug)]
pub struct StopArgs {
    /// Kill the daemon process if it does not exit after the 10s force grace.
    #[arg(long)]
    pub force: bool,
}

/// `nexus daemon restart` flags.
#[derive(Args, Debug)]
pub struct RestartArgs {
    /// Binary to use for the start half. Without this, restart uses the installed/current binary.
    #[arg(long)]
    pub binary: Option<PathBuf>,
    /// Kill the daemon if graceful stop exceeds the force grace.
    #[arg(long)]
    pub force: bool,
}

/// `nexus daemon logs` flags.
#[derive(Args, Debug)]
pub struct LogsArgs {
    /// Follow log output.
    #[arg(short, long)]
    pub follow: bool,
    /// Number of lines to print.
    #[arg(short = 'n', long, default_value_t = 80)]
    pub lines: usize,
}

/// `nexus doctor` / `nexus daemon doctor` flags.
#[derive(Args, Debug, Default, Clone)]
pub struct DoctorArgs {
    /// Automatically link unlinked agents when a sole active account exists for their harness.
    #[arg(long = "link-accounts")]
    pub link_accounts: bool,
}

/// `nexus daemon install` flags.
#[derive(Args, Debug)]
pub struct InstallArgs {
    /// Binary path recorded in the native service unit.
    #[arg(long)]
    pub binary: Option<PathBuf>,
}

/// Error type for lifecycle control commands.
#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    #[error("{OPERATOR_ONLY}")]
    OperatorOnly,
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Store(#[from] NexusError),
    #[error("{0}")]
    Command(String),
}

/// Process paths owned by the daemon lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonPaths {
    pub home: PathBuf,
    pub pid_file: PathBuf,
    pub lock_file: PathBuf,
    pub log_file: PathBuf,
    pub gateway_file: PathBuf,
    pub shutdown_attribution_file: PathBuf,
}

impl DaemonPaths {
    /// Resolve lifecycle paths from `NEXUS_HOME`, defaulting to `~/.nexus`.
    pub fn resolve() -> Self {
        let home = nexus_home();
        Self {
            pid_file: home.join("daemon.pid"),
            lock_file: home.join("daemon.lock"),
            log_file: home.join("daemon.log"),
            gateway_file: crate::cli::plugin_registry::gateway_discovery_path(&home),
            shutdown_attribution_file: home.join(SHUTDOWN_ATTRIBUTION),
            home,
        }
    }
}

/// Return the daemon state root. All lifecycle-created files go through this helper.
pub fn nexus_home() -> PathBuf {
    nexus_common::config::resolve_nexus_home()
}

/// Return the user's default Nexus home (`~/.nexus`), independent of `NEXUS_HOME`.
pub fn default_nexus_home() -> PathBuf {
    PathBuf::from(expand_tilde("~/.nexus"))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(component.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn normalize_home_path(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = env::current_dir() {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    let lex = lexical_normalize(&absolute);
    if let Ok(canonical) = fs::canonicalize(&lex) {
        return canonical;
    }
    let mut suffix = Vec::new();
    let mut current = lex.clone();
    while let Some(name) = current.file_name().map(OsString::from) {
        suffix.push(name);
        let Some(parent) = current.parent() else {
            break;
        };
        if let Ok(canonical_parent) = fs::canonicalize(parent) {
            let mut out = canonical_parent;
            for part in suffix.into_iter().rev() {
                out.push(part);
            }
            return out;
        }
        current = parent.to_path_buf();
    }
    lex
}

/// Whether `home` resolves to the user's default `~/.nexus` directory.
/// Only the default home may manage the shared per-user service units (`nexus-daemon.service`,
/// `nexus-gateway.service`, `nexus-mcp-hub.service`, `nexus-webconsole.service`).
pub fn is_default_nexus_home(home: &Path) -> bool {
    normalize_home_path(home) == normalize_home_path(&default_nexus_home())
}

/// Refuse any operation that would write, restart, stop, enable, disable, or reuse the shared
/// default per-user service units when `NEXUS_HOME` is non-default.
pub fn ensure_default_nexus_home_for_service(
    home: &Path,
    action: &str,
) -> Result<(), LifecycleError> {
    if is_default_nexus_home(home) {
        return Ok(());
    }
    Err(LifecycleError::Command(format!(
        "refusing to {action} default user service units for non-default NEXUS_HOME ({}; default is {}); run isolated homes directly (`nexus daemon run` or `nexus daemon start` without a systemd unit)",
        home.display(),
        default_nexus_home().display()
    )))
}

/// Execute a non-foreground lifecycle command.
pub async fn run_lifecycle_command(command: DaemonCommand) -> ExitCode {
    let result = match command {
        DaemonCommand::Run
        | DaemonCommand::Start(StartArgs {
            foreground: true, ..
        }) => {
            return ExitCode::SUCCESS;
        }
        DaemonCommand::Start(args) => start(args).await.map(|_| ExitCode::SUCCESS),
        DaemonCommand::Stop(args) => stop(args).await.map(|_| ExitCode::SUCCESS),
        DaemonCommand::Restart(args) => restart(args).await.map(|_| ExitCode::SUCCESS),
        DaemonCommand::Status => status().await,
        DaemonCommand::Logs(args) => logs(args).await.map(|_| ExitCode::SUCCESS),
        DaemonCommand::Doctor(args) => doctor(args).await,
        DaemonCommand::Install(args) => install_service(args).await.map(|_| ExitCode::SUCCESS),
        DaemonCommand::Uninstall => uninstall_service().await.map(|_| ExitCode::SUCCESS),
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}

/// Top-level `nexus doctor` entrypoint delegating to the daemon doctor preflight.
pub async fn run_doctor(args: DoctorArgs) -> ExitCode {
    match doctor(args).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}

/// Compatibility no-op for callers compiled against the pre-v0.1 sqld preflight API.
///
/// The daemon now owns an embedded file and does not connect to `db_url`.
pub fn preflight_configured_db_url(config: &Config) -> Result<(), LifecycleError> {
    let _ = config;
    Ok(())
}

/// Open the daemon's exclusive embedded libSQL store after the caller has acquired the
/// `NEXUS_HOME` singleton lock (`DaemonSingleton`).
///
/// Legacy `db_url`/auth settings remain parseable for pre-v0.1 config compatibility but are not
/// consulted here. CLI, MCP, and gateway producers reach this owner through daemon IPC instead of
/// opening a shared sqld/Hrana endpoint.
pub async fn open_daemon_owned_store_with_lock(
    config: &Config,
    _singleton: &crate::daemon::process_guard::DaemonSingleton,
) -> Result<Store, nexus_common::NexusError> {
    let stores = DaemonStore::open_for_daemon_boot(&config.daemon_store_path()).await?;
    Ok(stores.compatibility_store())
}

async fn start(args: StartArgs) -> Result<(), LifecycleError> {
    start_with_announcement(args, true).await
}

fn ensure_nexus_home_dir(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        crate::daemon::win_pipe_security::ensure_private_dir_win32(path)
    }
    #[cfg(not(windows))]
    {
        fs::create_dir_all(path)
    }
}

async fn start_with_announcement(args: StartArgs, announce: bool) -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("start")?;
    let paths = DaemonPaths::resolve();
    ensure_nexus_home_dir(&paths.home)?;
    let binary = args.binary.unwrap_or(current_exe()?);
    let supervisor = select_control_supervisor(&paths, binary);
    supervisor.start()?;
    wait_for_daemon_ready(DAEMON_READY_TIMEOUT).await?;
    let status = collect_status().await;
    let pid = status
        .pid
        .map(|p| p.to_string())
        .unwrap_or_else(|| "unknown".into());
    if announce {
        if let Some(message) = status.owner_notice.message() {
            eprintln!("{message}");
        }
        println!(
            "nexus daemon started pid={} supervisor={} log={}",
            pid,
            supervisor.kind_label(),
            paths.log_file.display()
        );
    }
    Ok(())
}

/// Ensure Nexus Core is running for a separately managed local dependency such as Nexus Gateway.
/// This is idempotent and preserves the operator-only lifecycle boundary.
pub async fn ensure_running() -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("gateway-start")?;
    if dependency_running() {
        return wait_for_daemon_ready(DAEMON_READY_TIMEOUT).await;
    }
    start_with_announcement(
        StartArgs {
            foreground: false,
            binary: None,
        },
        false,
    )
    .await
}

#[cfg(target_os = "linux")]
pub(crate) async fn ensure_unmanaged_daemon_ready() -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("start")?;
    let paths = DaemonPaths::resolve();
    if !dependency_running() {
        SelfDaemonSupervisor {
            paths: paths.clone(),
            binary: current_exe()?,
        }
        .start()?;
    }
    readiness::wait_for_daemon_ready_paths(&paths, None, DAEMON_READY_TIMEOUT).await
}

/// Cheap process-only daemon dependency probe used by gateway lifecycle status.
pub fn dependency_running() -> bool {
    let paths = DaemonPaths::resolve();
    read_pid(&paths.pid_file)
        .ok()
        .flatten()
        .is_some_and(process_alive)
}

/// Restart the daemon after a managed package update using the verified replacement binary.
pub async fn restart_after_update(binary: PathBuf) -> Result<(), LifecycleError> {
    restart(RestartArgs {
        binary: Some(binary),
        force: false,
    })
    .await
}

/// Retains loaded systemd stop-safety evidence and any temporary safe-stop override across
/// the whole upgrade sequence. Acquire before stopping dependent services, then retain through
/// daemon/Gateway readiness and durable completion. It does not stop or restart any service.
#[must_use = "retain the upgrade restart guard through dependent restoration and completion"]
pub struct UpgradeRestartGuard {
    #[cfg(target_os = "linux")]
    _systemd_stop: Option<SystemdSafeStopGuard>,
    _private: (),
}

/// Check the existing operator boundary and installed Linux supervisor's safe-stop discipline.
/// Other supervisors need no systemd override and return an opaque no-op guard.
pub fn acquire_upgrade_restart_guard(
    binary: PathBuf,
) -> Result<UpgradeRestartGuard, LifecycleError> {
    ensure_operator_supervision_for("restart")?;
    #[cfg(target_os = "linux")]
    {
        let paths = DaemonPaths::resolve();
        let supervisor = select_control_supervisor(&paths, binary);
        let guard = if supervisor.kind_label() == "systemd" {
            SystemdSafeStopGuard::apply_if_legacy_unit()?
        } else {
            None
        };
        Ok(UpgradeRestartGuard {
            _systemd_stop: guard,
            _private: (),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = binary;
        Ok(UpgradeRestartGuard { _private: () })
    }
}

/// Replace the daemon during first-command upgrade repair without contaminating command stdout.
/// Uses the same operator checks, shutdown attribution, supervisor and native readiness gate.
pub async fn restart_for_upgrade(binary: PathBuf) -> Result<(), LifecycleError> {
    restart_with_announcement(
        RestartArgs {
            binary: Some(binary),
            force: false,
        },
        false,
    )
    .await
}

/// Ensure the native per-user daemon service exists and is healthy for a dependent facet.
pub async fn ensure_service_installed() -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("install")?;
    let paths = DaemonPaths::resolve();
    let binary = current_exe()?;
    let supervisor = select_platform_supervisor(&paths, binary.clone());
    if !supervisor.installed() {
        return install_service(InstallArgs {
            binary: Some(binary),
        })
        .await;
    }
    if !dependency_running() {
        supervisor.start()?;
    }
    wait_for_daemon_ready(DAEMON_READY_TIMEOUT).await
}

/// Whether the native per-user daemon service definition is installed.
pub fn service_installed() -> bool {
    let paths = DaemonPaths::resolve();
    select_platform_supervisor(&paths, current_exe().unwrap_or_default()).installed()
}

/// Rewrite an installed daemon service to the verified replacement executable without changing
/// whether the daemon was running. The update transaction restores prior runtime state later.
pub fn rewrite_service_after_update(binary: PathBuf) -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("update")?;
    let paths = DaemonPaths::resolve();
    let supervisor = select_platform_supervisor(&paths, binary);
    if supervisor.installed() {
        supervisor.install()?;
    }
    Ok(())
}

async fn stop(args: StopArgs) -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("stop")?;
    let paths = DaemonPaths::resolve();
    ensure_nexus_home_dir(&paths.home)?;
    write_shutdown_attribution(&paths, "stop")?;
    let home_for_keyring = paths.home.clone();
    #[cfg(target_os = "linux")]
    let kind = SystemdUserSupervisor {
        paths,
        binary: current_exe()?,
    }
    .stop_selected_home(args.force)?;
    #[cfg(not(target_os = "linux"))]
    let kind = {
        let supervisor = select_control_supervisor(&paths, current_exe()?);
        supervisor.stop(args.force)?;
        supervisor.kind_label()
    };
    let _ = nexus_common::remove_session_operator_secret(&home_for_keyring);
    println!("nexus daemon stop requested supervisor={kind}");
    Ok(())
}

async fn restart(args: RestartArgs) -> Result<(), LifecycleError> {
    restart_with_announcement(args, true).await
}

// ACP closes with daemon stdio. Wait before signalling so the ordinary
// shutdown deadline and the recovery path for a wedged daemon stay intact.
async fn wait_before_restart<F: std::future::Future<Output = Option<usize>>>(
    mut probe: impl FnMut() -> F,
    grace: Duration,
) -> Result<(), LifecycleError> {
    let Some(count) = probe().await.filter(|count| *count > 0) else {
        return Ok(());
    };
    eprintln!("Waiting for {count} active turn(s) to finish before restarting Nexus.");
    tokio::time::timeout(grace, async {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if probe().await == Some(0) {
                return;
            }
        }
    })
    .await
    .map_err(|_| LifecycleError::Command(
        "Nexus could not confirm that active turns finished. The daemon was left running. Retry when idle or use --force to interrupt them.".into(),
    ))
}

async fn restart_with_announcement(
    args: RestartArgs,
    announce: bool,
) -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("restart")?;
    let paths = DaemonPaths::resolve();
    ensure_nexus_home_dir(&paths.home)?;
    if !args.force && dependency_running() {
        wait_before_restart(
            || async { collect_store_status().await.pending_shutdown_turns },
            DEFAULT_STOP_GRACE,
        )
        .await?;
    }
    write_shutdown_attribution(&paths, "restart")?;
    let binary = args.binary.unwrap_or(current_exe()?);
    let supervisor = select_control_supervisor(&paths, binary);
    // Automatic upgrade replacement must retain the installation path's child-survival
    // discipline. Keep any temporary safe-stop override alive through restart and readiness.
    #[cfg(target_os = "linux")]
    let _safe_stop_guard = if !announce && supervisor.kind_label() == "systemd" {
        SystemdSafeStopGuard::apply_if_legacy_unit()?
    } else {
        None
    };
    supervisor.restart(args.force)?;
    wait_for_daemon_ready(DAEMON_READY_TIMEOUT).await?;
    if announce {
        if let Some(message) = collect_store_status().await.owner_notice.message() {
            eprintln!("{message}");
        }
        println!(
            "nexus daemon restarted supervisor={} log={}",
            supervisor.kind_label(),
            paths.log_file.display()
        );
    }
    Ok(())
}

async fn install_service(args: InstallArgs) -> Result<(), LifecycleError> {
    install_service_inner(args, true).await
}

/// First-run setup owns the complete dependency sequence, avoiding duplicate Gateway installation.
pub(crate) async fn install_service_only() -> Result<(), LifecycleError> {
    install_service_inner(InstallArgs { binary: None }, false).await
}

async fn install_service_inner(
    args: InstallArgs,
    include_companions: bool,
) -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("install")?;
    let paths = DaemonPaths::resolve();
    ensure_default_nexus_home_for_service(&paths.home, "install")?;
    ensure_nexus_home_dir(&paths.home)?;
    let binary = args.binary.unwrap_or(current_exe()?);
    let previous_supervisor = select_control_supervisor(&paths, binary.clone());
    let was_running = read_pid(&paths.pid_file)
        .ok()
        .flatten()
        .is_some_and(process_alive);
    // T-1520: before restarting or starting the daemon during install, list any agents that have
    // no linked account while an accounts provider is enabled, and offer to link them up front so
    // startup revive does not fail after the restart.
    pre_restart_check_unlinked_agents(&paths.home, was_running).await;
    let supervisor = select_platform_supervisor(&paths, binary.clone());
    if was_running {
        write_shutdown_attribution(&paths, "install")?;
        #[cfg(target_os = "linux")]
        let _safe_stop_guard = if previous_supervisor.kind_label() == "systemd" {
            SystemdSafeStopGuard::apply_if_legacy_unit()?
        } else {
            None
        };
        previous_supervisor.stop(false)?;
        if !wait_until_down(&paths.pid_file, DEFAULT_STOP_GRACE) {
            return Err(LifecycleError::Command(
                "existing daemon did not stop during service installation".into(),
            ));
        }
    }
    supervisor.install()?;
    supervisor.start()?;
    wait_for_daemon_ready(DAEMON_READY_TIMEOUT).await.map_err(|_| {
        LifecycleError::Command(format!(
            "nexus daemon service was installed but did not become healthy ({0}); inspect `nexus daemon logs` and the {0} service manager",
            supervisor.kind_label()
        ))
    })?;
    println!(
        "nexus daemon service installed and started ({})",
        supervisor.kind_label()
    );
    if include_companions {
        if let Some(hub_bin) = crate::cli::plugin_registry::find_enabled_plugin_binary_by_capability(
            &paths.home,
            crate::cli::plugin_registry::MCP_HUB_CAPABILITY,
        ) {
            let already_ready = tokio::process::Command::new(&hub_bin)
                .args(["--json", "status", "--nexus-home"])
                .arg(&paths.home)
                .output()
                .await
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| serde_json::from_slice::<serde_json::Value>(&o.stdout).ok())
                .is_some_and(|v| {
                    v.get("installed").and_then(|b| b.as_bool()) == Some(true)
                        && v.get("ready").and_then(|b| b.as_bool()) == Some(true)
                });
            if !already_ready {
                let out = tokio::process::Command::new(&hub_bin)
                    .args(["install", "--nexus-home"])
                    .arg(&paths.home)
                    .output()
                    .await
                    .map_err(|e| {
                        LifecycleError::Command(format!("MCP hub plugin install failed: {e}"))
                    })?;
                if !out.status.success() {
                    return Err(LifecycleError::Command(format!(
                        "MCP hub plugin install failed: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    )));
                }
                println!("nexus MCP hub plugin service installed and started");
            }
        }
        if crate::cli::plugin_registry::is_memory_mcp_plugin_enabled_and_migrated(&paths.home) {
            if crate::pact_memory_service::installed_for_home(&paths.home) {
                crate::pact_memory_service::retire_for_home(&paths.home)
                    .map_err(LifecycleError::Command)?;
                println!(
                    "retired legacy nexus pact-memory-mcp service (memory plugin enabled and migrated)"
                );
            }
        } else if let Some(memory_bin) = crate::pact_memory_service::resolve_binary(Some(&binary)) {
            let mem_opts = crate::pact_memory_service::PactMemoryServiceInstallOptions {
                nexus_home: Some(paths.home.clone()),
                binary: Some(memory_bin),
            };
            crate::pact_memory_service::install(mem_opts)
                .await
                .map_err(LifecycleError::Command)?;
            println!("nexus pact-memory-mcp service installed and started");
        }
        if crate::update::install_context::detect_install_context()
            .map(|context| {
                context
                    .facets
                    .contains(&crate::update::install_context::InstalledFacet::Gateway)
            })
            .unwrap_or(false)
            && crate::gateway_lifecycle::resolve_installed_gateway().is_ok()
        {
            crate::gateway_service::install_gateway_service()
                .await
                .map_err(|error| LifecycleError::Command(error.to_string()))?;
            println!("nexus gateway service installed and started");
        }
    }
    Ok(())
}

async fn uninstall_service() -> Result<(), LifecycleError> {
    ensure_operator_supervision_for("uninstall")?;
    let paths = DaemonPaths::resolve();
    ensure_default_nexus_home_for_service(&paths.home, "uninstall")?;
    // Also handles a partially installed stack whose Gateway service is absent.
    if crate::webconsole_service::installed() {
        crate::webconsole_service::uninstall().map_err(LifecycleError::Command)?;
    }
    if crate::pact_memory_service::installed() {
        crate::pact_memory_service::uninstall().map_err(LifecycleError::Command)?;
        println!("nexus pact-memory-mcp service uninstalled");
    }
    if let Some(hub_bin) = crate::cli::plugin_registry::find_enabled_plugin_binary_by_capability(
        &paths.home,
        crate::cli::plugin_registry::MCP_HUB_CAPABILITY,
    ) {
        let installed = std::process::Command::new(&hub_bin)
            .args(["--json", "status", "--nexus-home"])
            .arg(&paths.home)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| serde_json::from_slice::<serde_json::Value>(&o.stdout).ok())
            .and_then(|v| v.get("installed").and_then(|b| b.as_bool()))
            .unwrap_or(false);
        if installed {
            let out = std::process::Command::new(&hub_bin)
                .arg("uninstall")
                .output()
                .map_err(|e| {
                    LifecycleError::Command(format!("MCP hub plugin uninstall failed: {e}"))
                })?;
            if !out.status.success() {
                return Err(LifecycleError::Command(format!(
                    "MCP hub plugin uninstall failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            println!("nexus MCP hub plugin service uninstalled");
        }
    }
    if crate::gateway_service::gateway_service_status()
        .map(|status| status.installed)
        .unwrap_or(false)
    {
        crate::gateway_service::uninstall_gateway_service()
            .map_err(|error| LifecycleError::Command(error.to_string()))?;
        println!("nexus gateway service uninstalled");
    }
    let supervisor = select_platform_supervisor(&paths, current_exe()?);
    supervisor.uninstall()?;
    let _ = nexus_common::remove_session_operator_secret(&paths.home);
    println!(
        "nexus daemon service uninstalled ({})",
        supervisor.kind_label()
    );
    Ok(())
}

async fn status() -> Result<ExitCode, LifecycleError> {
    let status = collect_status().await;
    print_status(&status);
    Ok(status.exit_code())
}

async fn logs(args: LogsArgs) -> Result<(), LifecycleError> {
    let paths = DaemonPaths::resolve();
    let supervisor = select_control_supervisor(&paths, current_exe()?);
    if let Some(cmd) = supervisor.logs_command(args.lines, args.follow) {
        let status = cmd.run_inherit()?;
        if !status.success {
            eprintln!(
                "native log reader failed; falling back to {}",
                paths.log_file.display()
            );
            print_file_tail(&paths.log_file, args.lines)?;
        }
        return Ok(());
    }
    if args.follow {
        follow_file_tail(&paths.log_file, args.lines)?;
    } else {
        print_file_tail(&paths.log_file, args.lines)?;
    }
    Ok(())
}

async fn doctor(args: DoctorArgs) -> Result<ExitCode, LifecycleError> {
    let mut status = collect_status().await;
    // File storage and a successful unlock are informational, not failing checks.
    if matches!(status.owner_notice, OwnerKeyNotice::File | OwnerKeyNotice::Unlocked) {
        if let Some(message) = status.owner_notice.message() {
            println!("{message}");
        }
    }
    let mut findings = doctor_findings(&status);
    if findings.is_empty() {
        println!("daemon doctor: no issues found");
        return Ok(ExitCode::SUCCESS);
    }
    println!("daemon doctor findings:");
    for finding in &findings {
        println!("- {finding}");
    }
    // T-1520: keep non-interactive `nexus daemon doctor` strictly read-only unless `--link-accounts`
    // is explicitly requested; on an interactive TTY, offer to link unlinked agents before restart.
    if !status.unlinked_agents.is_empty() && (args.link_accounts || io::stdin().is_terminal()) {
        let linked = offer_link_unlinked_agents(
            &status.paths.home,
            &status.unlinked_agents,
            args.link_accounts,
        )
        .await;
        if linked > 0 {
            status = collect_status().await;
            findings = doctor_findings(&status);
            if findings.is_empty() {
                println!("daemon doctor: all issues resolved");
                return Ok(ExitCode::SUCCESS);
            }
        }
    }
    Ok(if status.running {
        ExitCode::from(1)
    } else {
        ExitCode::from(2)
    })
}

async fn pre_restart_check_unlinked_agents(nexus_home: &Path, daemon_running: bool) {
    if !crate::cli::plugin_registry::has_enabled_accounts_provider(nexus_home) {
        return;
    }
    let lock_held = crate::daemon::process_guard::DaemonSingleton::is_lock_held(nexus_home);
    let unlinked = if daemon_running || lock_held {
        let probe = collect_store_status().await;
        probe.unlinked_agents
    } else {
        collect_offline_unlinked_agents(nexus_home).await
    };
    if unlinked.is_empty() {
        return;
    }
    println!(
        "warning: {} agent(s) have no linked account and may fail to restart:",
        unlinked.len()
    );
    for agent in &unlinked {
        println!(
            "  - {} ({}, harness: {}) -> nexus identities attach-account {} <account>",
            agent.name, agent.agent_id, agent.harness, agent.agent_id
        );
    }
    if io::stdin().is_terminal() {
        let _linked = offer_link_unlinked_agents(nexus_home, &unlinked, false).await;
    } else {
        println!(
            "hint: run `nexus doctor --link-accounts` or link each agent before restarting so startup revive succeeds."
        );
    }
}

async fn offer_link_unlinked_agents(
    nexus_home: &Path,
    unlinked: &[crate::daemon::account_launch::UnlinkedAgent],
    auto_yes: bool,
) -> usize {
    if unlinked.is_empty() {
        return 0;
    }
    let mut linked_count = 0usize;
    let mut cache: std::collections::BTreeMap<
        String,
        Result<Vec<crate::daemon::account_launch::ProviderAccountOption>, String>,
    > = std::collections::BTreeMap::new();
    for agent in unlinked {
        let accounts = if let Some(cached) = cache.get(&agent.harness) {
            cached.clone()
        } else {
            let fetched = crate::daemon::account_launch::list_active_provider_accounts_for_harness(
                nexus_home,
                &agent.harness,
            )
            .await;
            cache.insert(agent.harness.clone(), fetched.clone());
            fetched
        };
        let Ok(accounts) = accounts else {
            continue;
        };
        if accounts.is_empty() {
            println!(
                "  cannot auto-link {} ({}): no active {} account found; run `nexus accounts onboard`",
                agent.name, agent.agent_id, agent.harness
            );
            continue;
        }
        let chosen = if accounts.len() == 1 {
            let sole = &accounts[0];
            let proceed = if auto_yes {
                true
            } else {
                prompt_yes_no(&format!(
                    "Link {} ({}, {}) to sole active account '{}' ({})? [y/N]: ",
                    agent.name, agent.agent_id, agent.harness, sole.label, sole.id
                ))
            };
            if proceed {
                Some(sole.clone())
            } else {
                None
            }
        } else if auto_yes {
            println!(
                "  skipping {} ({}): {} active {} accounts available; choose one explicitly with `nexus identities attach-account {} <account>`",
                agent.name,
                agent.agent_id,
                accounts.len(),
                agent.harness,
                agent.agent_id
            );
            None
        } else {
            println!(
                "  multiple active {} accounts available for {} ({}):",
                agent.harness, agent.name, agent.agent_id
            );
            for (idx, acct) in accounts.iter().enumerate() {
                println!("    [{}] {} ({})", idx + 1, acct.label, acct.id);
            }
            prompt_account_choice(&accounts)
        };
        if let Some(acct) = chosen {
            match crate::daemon::account_launch::attach_account_via_identities(
                nexus_home,
                &agent.agent_id,
                &acct.id,
            )
            .await
            {
                Ok(()) => {
                    println!(
                        "  linked {} ({}) to {} account '{}' ({})",
                        agent.name, agent.agent_id, agent.harness, acct.label, acct.id
                    );
                    linked_count += 1;
                }
                Err(err) => {
                    eprintln!(
                        "  failed to link {} ({}) to {}: {err}",
                        agent.name, agent.agent_id, acct.id
                    );
                }
            }
        }
    }
    linked_count
}

fn prompt_yes_no(prompt: &str) -> bool {
    print!("{prompt}");
    if let Err(err) = io::stdout().flush() {
        tracing::debug!(error = %err, "failed flushing interactive prompt");
    }
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
        return false;
    }
    matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

fn prompt_account_choice(
    accounts: &[crate::daemon::account_launch::ProviderAccountOption],
) -> Option<crate::daemon::account_launch::ProviderAccountOption> {
    print!(
        "  Choose account [1-{}] or press Enter to skip: ",
        accounts.len()
    );
    if let Err(err) = io::stdout().flush() {
        tracing::debug!(error = %err, "failed flushing account choice prompt");
    }
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
        return None;
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    let idx: usize = trimmed.parse().ok()?;
    if idx == 0 || idx > accounts.len() {
        return None;
    }
    accounts.get(idx - 1).cloned()
}

async fn collect_offline_unlinked_agents(
    nexus_home: &Path,
) -> Vec<crate::daemon::account_launch::UnlinkedAgent> {
    if !crate::cli::plugin_registry::has_enabled_accounts_provider(nexus_home) {
        return Vec::new();
    }
    if crate::daemon::process_guard::DaemonSingleton::is_lock_held(nexus_home) {
        return Vec::new();
    }
    let db_path = Config::load().daemon_store_path();
    if !Path::new(&db_path).is_file() {
        return Vec::new();
    }
    let store = match DaemonStore::open_identity_read_only(&db_path).await {
        Ok(store) => store,
        Err(err) => {
            tracing::debug!(error = %err, "offline unlinked-agent scan skipped: read-only store unavailable");
            return Vec::new();
        }
    };
    match crate::daemon::account_launch::find_unlinked_agents_from_identity(&store, nexus_home)
        .await
    {
        Ok(list) => list,
        Err(err) => {
            tracing::debug!(error = %err, "offline unlinked-agent scan failed");
            Vec::new()
        }
    }
}

/// Reject daemon supervision commands from daemon-launched agents.
pub fn ensure_operator_supervision() -> Result<(), LifecycleError> {
    if ambient_supervision_identity().is_some() {
        return Err(LifecycleError::OperatorOnly);
    }
    Ok(())
}

fn ensure_operator_supervision_for(verb: &str) -> Result<(), LifecycleError> {
    if let Some(identity) = ambient_supervision_identity() {
        let paths = DaemonPaths::resolve();
        let label = format_ambient_identity(identity);
        if let Err(error) = ensure_nexus_home_dir(&paths.home)
            .and_then(|_| write_shutdown_attribution_with_identity(&paths, verb, "refused", &label))
        {
            eprintln!("{OPERATOR_ONLY}: failed to record refused {verb}: {error}");
        }
        eprintln!("{OPERATOR_ONLY}: refused {verb} from {label}");
        return Err(LifecycleError::OperatorOnly);
    }
    Ok(())
}

/// Return the ambient agent identity variables that make supervision illegal.
pub fn ambient_supervision_identity() -> Option<Vec<(&'static str, String)>> {
    let mut found = Vec::new();
    for key in ["NEXUS_CLIENT_KEY", "NEXUS_SESSION_ID", "NEXUS_NAME"] {
        if let Ok(value) = env::var(key) {
            if !value.is_empty() {
                found.push((key, value));
            }
        }
    }
    (!found.is_empty()).then_some(found)
}

/// Log shutdown attribution prepared by the CLI tripwire path.
pub fn read_shutdown_attribution(paths: &DaemonPaths) -> Option<String> {
    let body = fs::read_to_string(&paths.shutdown_attribution_file).ok()?;
    let _ = fs::remove_file(&paths.shutdown_attribution_file);
    Some(body)
}

fn write_shutdown_attribution(paths: &DaemonPaths, verb: &str) -> io::Result<()> {
    let identity = ambient_supervision_identity()
        .map(format_ambient_identity)
        .unwrap_or_else(|| "operator-terminal".to_string());
    write_shutdown_attribution_with_identity(paths, verb, "requested", &identity)
}

fn write_shutdown_attribution_with_identity(
    paths: &DaemonPaths,
    verb: &str,
    outcome: &str,
    identity: &str,
) -> io::Result<()> {
    let uid = current_uid_label();
    let body = format!(
        "{{\"verb\":\"{}\",\"outcome\":\"{}\",\"uid\":\"{}\",\"identity\":\"{}\",\"pid\":{}}}\n",
        escape_json(verb),
        escape_json(outcome),
        escape_json(&uid),
        escape_json(&identity),
        std::process::id()
    );
    fs::write(&paths.shutdown_attribution_file, body)
}

fn format_ambient_identity(vars: Vec<(&'static str, String)>) -> String {
    vars.into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Lifecycle cleanup run by the foreground daemon after its shutdown signal fires.
pub async fn reap_claimed_command_intents(store: &Store) -> Result<u64, NexusError> {
    CommandIntents::new(store)
        .reap_claimed_for_shutdown(now())
        .await
}

/// Flush the daemon-owned embedded store's WAL during explicit lifecycle shutdown.
pub async fn checkpoint_wal(store: &Store) -> Result<(), NexusError> {
    let mut rows = store
        .conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
        .await
        .map_err(nexus_store_error)?;
    while rows.next().await.map_err(nexus_store_error)?.is_some() {}
    Ok(())
}

fn nexus_store_error(error: libsql::Error) -> NexusError {
    NexusError::Store(error.to_string())
}

/// A supervisor backend. Native implementations wrap the OS supervisor; the fallback self-starts a
/// detached daemon process and is explicit about having no crash restart.
trait Supervisor {
    fn kind_label(&self) -> &'static str;
    fn installed(&self) -> bool;
    fn install(&self) -> Result<(), LifecycleError>;
    fn uninstall(&self) -> Result<(), LifecycleError>;
    fn start(&self) -> Result<(), LifecycleError>;
    fn stop(&self, force: bool) -> Result<(), LifecycleError>;
    fn restart(&self, force: bool) -> Result<(), LifecycleError> {
        self.stop(force)?;
        if !wait_until_down(&self.paths().pid_file, FORCE_STOP_GRACE) {
            return Err(LifecycleError::Command(
                "existing daemon did not stop; refusing to start replacement".into(),
            ));
        }
        self.start()
    }
    fn logs_command(&self, _lines: usize, _follow: bool) -> Option<CommandSpec> {
        None
    }
    fn paths(&self) -> &DaemonPaths;
}

#[derive(Debug, Clone)]
struct SelfDaemonSupervisor {
    paths: DaemonPaths,
    binary: PathBuf,
}

impl Supervisor for SelfDaemonSupervisor {
    fn kind_label(&self) -> &'static str {
        "self (no crash restart)"
    }

    fn installed(&self) -> bool {
        false
    }

    fn install(&self) -> Result<(), LifecycleError> {
        Err(LifecycleError::Command(
            "self-daemonize fallback has no installable service".into(),
        ))
    }

    fn uninstall(&self) -> Result<(), LifecycleError> {
        Ok(())
    }

    fn start(&self) -> Result<(), LifecycleError> {
        if let Some(pid) = read_pid(&self.paths.pid_file)? {
            if process_alive(pid) {
                return Err(LifecycleError::Command(format!(
                    "nexus daemon already running (pid {pid})"
                )));
            }
        }
        ensure_nexus_home_dir(&self.paths.home)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.paths.log_file)?;
        let err = log.try_clone()?;
        let mut command = Command::new(&self.binary);
        command
            .arg("daemon")
            .arg("run")
            .env("NEXUS_HOME", &self.paths.home)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        let child = lifecycle_process::spawn_detached(&mut command)?;
        wait_for_pidfile(&self.paths.pid_file, child.id(), Duration::from_secs(3));
        #[cfg(windows)]
        wait_for_windows_daemon_ready(&self.paths, Some(child.id()), Duration::from_secs(15))?;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn stop(&self, force: bool) -> Result<(), LifecycleError> {
        if let Some(owner) = linux_stop::Owner::for_home(&self.paths)? {
            owner.stop(force)?;
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn stop(&self, force: bool) -> Result<(), LifecycleError> {
        let Some(pid) = read_pid(&self.paths.pid_file)? else {
            return Ok(());
        };
        if !process_alive(pid) {
            return Ok(());
        }
        let grace = if force {
            FORCE_STOP_GRACE
        } else {
            DEFAULT_STOP_GRACE
        };
        #[cfg(windows)]
        return super::windows_shutdown::stop(&self.paths.home, pid, force, grace)
            .map_err(Into::into);
        #[cfg(unix)]
        signal_process(pid, false)?;
        #[cfg(unix)]
        if !wait_pid_down(pid, grace) && force {
            signal_process(pid, true)?;
        }
        #[cfg(not(windows))]
        Ok(())
    }

    fn logs_command(&self, _lines: usize, _follow: bool) -> Option<CommandSpec> {
        None
    }

    fn paths(&self) -> &DaemonPaths {
        &self.paths
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
struct SystemdUserSupervisor {
    paths: DaemonPaths,
    binary: PathBuf,
}

#[cfg(target_os = "linux")]
impl SystemdUserSupervisor {
    fn unit_path(&self) -> PathBuf {
        env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(expand_tilde("~/.config")))
            .join(format!("systemd/user/{SYSTEMD_SERVICE}"))
    }

    fn stop_selected_home(&self, force: bool) -> Result<&'static str, LifecycleError> {
        let Some(owner) = linux_stop::Owner::for_home(&self.paths)? else {
            return Ok("none");
        };
        if !self.manages_owner(&owner)? {
            owner.stop(force)?;
            return Ok("self (no crash restart)");
        }

        CommandSpec::new("systemctl", ["--user", "stop", SYSTEMD_SERVICE]).run_checked()?;
        if force {
            owner.kill_if_running()?;
        }
        Ok(self.kind_label())
    }

    fn manages_owner(&self, owner: &linux_stop::Owner) -> Result<bool, LifecycleError> {
        if !self.installed() {
            return Ok(false);
        }
        let Some(invocation) = owner.systemd_invocation()? else {
            return Ok(false);
        };
        let output = CommandSpec::new(
            "systemctl",
            [
                "--user",
                "show",
                "--property=MainPID,InvocationID",
                SYSTEMD_SERVICE,
            ],
        )
        .run_capture()?;
        let mut properties = output
            .stdout
            .lines()
            .filter_map(|line| line.split_once('='));
        let main_pid = properties
            .clone()
            .find(|(key, _)| *key == "MainPID")
            .and_then(|(_, value)| value.parse::<u32>().ok());
        let invocation_id = properties.find(|(key, _)| *key == "InvocationID");
        if !output.success || main_pid.is_none() {
            return Err(LifecycleError::Command(format!(
                "could not determine the owner of {SYSTEMD_SERVICE}: {}",
                output.stderr.trim()
            )));
        }
        Ok(main_pid == Some(owner.pid)
            && invocation_id == Some(("InvocationID", invocation.as_str())))
    }

    fn sqld_unit_path(&self) -> PathBuf {
        env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(expand_tilde("~/.config")))
            .join(format!("systemd/user/{LEGACY_SYSTEMD_SQLD_SERVICE}"))
    }
}

#[cfg(target_os = "linux")]
impl Supervisor for SystemdUserSupervisor {
    fn kind_label(&self) -> &'static str {
        "systemd"
    }

    fn installed(&self) -> bool {
        is_default_nexus_home(&self.paths.home) && self.unit_path().is_file()
    }

    fn install(&self) -> Result<(), LifecycleError> {
        ensure_default_nexus_home_for_service(&self.paths.home, "install")?;
        let unit = self.unit_path();
        if let Some(parent) = unit.parent() {
            fs::create_dir_all(parent)?;
        }
        // Remove the obsolete companion service during an upgrade so an old sqld process cannot
        // keep running beside the daemon-owned embedded file.
        let _ = CommandSpec::new("systemctl", ["--user", "stop", LEGACY_SYSTEMD_SQLD_SERVICE])
            .run_capture();
        match fs::remove_file(self.sqld_unit_path()) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::write(&unit, systemd_unit(&self.binary, &self.paths))?;
        CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_checked()?;
        CommandSpec::new("systemctl", ["--user", "enable", SYSTEMD_SERVICE]).run_checked()?;
        println!("note: run `loginctl enable-linger $USER` if the daemon should survive logout");
        Ok(())
    }

    fn uninstall(&self) -> Result<(), LifecycleError> {
        ensure_default_nexus_home_for_service(&self.paths.home, "uninstall")?;
        let _ = CommandSpec::new("systemctl", ["--user", "stop", SYSTEMD_SERVICE]).run_capture();
        let _ = CommandSpec::new("systemctl", ["--user", "disable", SYSTEMD_SERVICE]).run_capture();
        let _ = CommandSpec::new("systemctl", ["--user", "stop", LEGACY_SYSTEMD_SQLD_SERVICE])
            .run_capture();
        match fs::remove_file(self.unit_path()) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        match fs::remove_file(self.sqld_unit_path()) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let _ = CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_capture();
        Ok(())
    }

    fn start(&self) -> Result<(), LifecycleError> {
        ensure_default_nexus_home_for_service(&self.paths.home, "start")?;
        CommandSpec::new("systemctl", ["--user", "start", SYSTEMD_SERVICE]).run_checked()
    }

    fn stop(&self, force: bool) -> Result<(), LifecycleError> {
        self.stop_selected_home(force).map(|_| ())
    }

    fn restart(&self, _force: bool) -> Result<(), LifecycleError> {
        ensure_default_nexus_home_for_service(&self.paths.home, "restart")?;
        CommandSpec::new("systemctl", ["--user", "restart", SYSTEMD_SERVICE]).run_checked()
    }

    fn logs_command(&self, lines: usize, follow: bool) -> Option<CommandSpec> {
        let mut args = vec![
            "--user".to_string(),
            "-u".to_string(),
            SYSTEMD_SERVICE.to_string(),
            "-n".to_string(),
            lines.to_string(),
        ];
        if follow {
            args.push("-f".to_string());
        }
        Some(CommandSpec::new_owned("journalctl", args))
    }

    fn paths(&self) -> &DaemonPaths {
        &self.paths
    }
}

#[cfg(any(target_os = "macos", test))]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Debug, Clone)]
struct LaunchdSupervisor {
    paths: DaemonPaths,
    binary: PathBuf,
}

#[cfg(any(target_os = "macos", test))]
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
impl LaunchdSupervisor {
    fn plist_path(&self) -> PathBuf {
        PathBuf::from(expand_tilde(
            "~/Library/LaunchAgents/io.egregore.nexus.daemon.plist",
        ))
    }

    fn start_with(
        &self,
        plist_path: &Path,
        run: impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    ) -> Result<(), LifecycleError> {
        let domain = format!("gui/{}", current_uid_label());
        let definition = plist_path.display().to_string();
        crate::gateway_service::launchd_start_with(&domain, LAUNCHD_LABEL, &definition, false, run)
            .map_err(LifecycleError::Command)
    }

    fn stop_with(
        &self,
        run: impl FnMut(&[&str]) -> Result<(), (Option<i32>, String)>,
    ) -> Result<(), LifecycleError> {
        let target = format!("gui/{}/{LAUNCHD_LABEL}", current_uid_label());
        crate::gateway_service::launchd_stop_with(&target, run).map_err(LifecycleError::Command)
    }
}

#[cfg(target_os = "macos")]
impl Supervisor for LaunchdSupervisor {
    fn kind_label(&self) -> &'static str {
        "launchd"
    }

    fn installed(&self) -> bool {
        self.plist_path().is_file()
    }

    fn install(&self) -> Result<(), LifecycleError> {
        let path = self.plist_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let _ = self.stop_with(crate::gateway_service::launchd_command);
        fs::write(
            &path,
            launchd_service_plist(&self.binary, &self.paths.home, &self.paths.log_file),
        )?;
        Ok(())
    }

    fn uninstall(&self) -> Result<(), LifecycleError> {
        let _ = self.stop(false);
        match fs::remove_file(self.plist_path()) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn start(&self) -> Result<(), LifecycleError> {
        self.start_with(&self.plist_path(), crate::gateway_service::launchd_command)
    }

    fn stop(&self, _force: bool) -> Result<(), LifecycleError> {
        self.stop_with(crate::gateway_service::launchd_command)
    }

    fn logs_command(&self, lines: usize, follow: bool) -> Option<CommandSpec> {
        let mut args = vec![
            "show".into(),
            "--style".into(),
            "compact".into(),
            "--last".into(),
            format!("{}m", std::cmp::max(1, lines / 10)),
            "--predicate".into(),
            "process == \"nexus\"".into(),
        ];
        if follow {
            args.push("--info".into());
        }
        Some(CommandSpec::new_owned("log", args))
    }

    fn paths(&self) -> &DaemonPaths {
        &self.paths
    }
}

#[cfg(target_os = "windows")]
#[derive(Debug, Clone)]
struct WindowsTaskSupervisor {
    paths: DaemonPaths,
    binary: PathBuf,
}

#[cfg(target_os = "windows")]
impl Supervisor for WindowsTaskSupervisor {
    fn kind_label(&self) -> &'static str {
        "task-scheduler"
    }

    fn installed(&self) -> bool {
        CommandSpec::new("schtasks.exe", ["/Query", "/TN", WINDOWS_TASK_NAME])
            .run_capture()
            .map(|out| out.success)
            .unwrap_or(false)
    }

    fn install(&self) -> Result<(), LifecycleError> {
        let launcher = resolve_windows_launcher_binary(&self.binary);
        if !launcher.is_file() {
            return Err(LifecycleError::Command(format!(
                "missing console-free Windows service launcher at {}",
                launcher.display()
            )));
        }
        ensure_nexus_home_dir(&self.paths.home)?;
        let xml_path = self
            .paths
            .home
            .join(format!("daemon-task.{}.xml", std::process::id()));
        let xml = windows_task_xml(
            &launcher,
            &self.paths.home,
            current_windows_user().as_deref(),
        );
        fs::write(&xml_path, encode_utf16le_with_bom(&xml))?;
        let install_res = CommandSpec::new_owned(
            "schtasks.exe",
            vec![
                "/Create".into(),
                "/TN".into(),
                WINDOWS_TASK_NAME.into(),
                "/XML".into(),
                xml_path.display().to_string(),
                "/F".into(),
            ],
        )
        .run_checked_with_timeout(WINDOWS_TASK_INSTALL_TIMEOUT);
        let _ = fs::remove_file(&xml_path);
        install_res?;
        // Clean up obsolete PowerShell wrapper left by earlier releases.
        let _ = fs::remove_file(self.paths.home.join("daemon-task.ps1"));
        Ok(())
    }

    fn uninstall(&self) -> Result<(), LifecycleError> {
        if !self.installed() {
            let _ = fs::remove_file(self.paths.home.join("daemon-task.ps1"));
            return Ok(());
        }
        self.stop(false)?;
        CommandSpec::new("schtasks.exe", ["/Delete", "/TN", WINDOWS_TASK_NAME, "/F"])
            .run_checked()?;
        match fs::remove_file(self.paths.home.join("daemon-task.ps1")) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn start(&self) -> Result<(), LifecycleError> {
        CommandSpec::new("schtasks.exe", ["/Run", "/TN", WINDOWS_TASK_NAME]).run_checked()?;
        wait_for_windows_daemon_ready(&self.paths, None, WINDOWS_TASK_START_TIMEOUT)
    }

    fn stop(&self, force: bool) -> Result<(), LifecycleError> {
        let stop_manager =
            || CommandSpec::new("schtasks.exe", ["/End", "/TN", WINDOWS_TASK_NAME]).run_checked();
        if let Some(pid) = read_pid(&self.paths.pid_file)? {
            let grace = if force {
                FORCE_STOP_GRACE
            } else {
                DEFAULT_STOP_GRACE
            };
            // /End terminates the PowerShell task action, but can leave its daemon child alive.
            // Pin that child first; cancel the manager before draining it, and require exit before
            // the default restart implementation can launch a replacement.
            super::windows_shutdown::stop_after(&self.paths.home, pid, force, grace, || {
                stop_manager().map_err(io::Error::other)
            })?;
        } else {
            stop_manager()?;
        }
        Ok(())
    }

    fn paths(&self) -> &DaemonPaths {
        &self.paths
    }
}

async fn wait_for_ready_probe<F, Fut>(timeout: Duration, mut probe: F) -> io::Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    let ready = tokio::time::timeout_at(deadline, async {
        loop {
            let ready = probe().await;
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            if ready {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or(false);
    if ready {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "daemon did not become ready; inspect daemon.log",
        ))
    }
}

#[cfg(windows)]
fn wait_for_windows_daemon_ready(
    paths: &DaemonPaths,
    expected_pid: Option<u32>,
    startup_timeout: Duration,
) -> Result<(), LifecycleError> {
    let paths = paths.clone();
    // Service-manager acceptance is not startup evidence. Read only: never retry /Run or input.
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(readiness::wait_for_daemon_ready_paths(
                &paths,
                expected_pid,
                startup_timeout,
            ))
            .map_err(io::Error::other)
    })
    .join()
    .map_err(|_| io::Error::other("daemon readiness thread failed"))??;
    Ok(())
}

fn select_control_supervisor(paths: &DaemonPaths, binary: PathBuf) -> Box<dyn Supervisor> {
    let platform = select_platform_supervisor(paths, binary.clone());
    if platform.installed() {
        platform
    } else {
        Box::new(SelfDaemonSupervisor {
            paths: paths.clone(),
            binary,
        })
    }
}

fn select_platform_supervisor(paths: &DaemonPaths, binary: PathBuf) -> Box<dyn Supervisor> {
    #[cfg(target_os = "linux")]
    {
        return Box::new(SystemdUserSupervisor {
            paths: paths.clone(),
            binary,
        });
    }
    #[cfg(target_os = "macos")]
    {
        return Box::new(LaunchdSupervisor {
            paths: paths.clone(),
            binary,
        });
    }
    #[cfg(target_os = "windows")]
    {
        return Box::new(WindowsTaskSupervisor {
            paths: paths.clone(),
            binary,
        });
    }
    #[allow(unreachable_code)]
    Box::new(SelfDaemonSupervisor {
        paths: paths.clone(),
        binary,
    })
}

#[derive(Debug, Clone)]
struct CommandSpec {
    program: OsString,
    args: Vec<OsString>,
}

#[derive(Debug, Clone)]
struct CommandOutput {
    success: bool,
    stdout: String,
    stderr: String,
}

impl CommandSpec {
    fn new<I, S>(program: &str, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            program: OsString::from(program),
            args: args
                .into_iter()
                .map(|arg| OsString::from(arg.as_ref()))
                .collect(),
        }
    }

    fn new_owned(program: &str, args: Vec<String>) -> Self {
        Self {
            program: OsString::from(program),
            args: args.into_iter().map(OsString::from).collect(),
        }
    }

    fn run_capture(&self) -> Result<CommandOutput, LifecycleError> {
        self.run_capture_with_timeout(SERVICE_HELPER_TIMEOUT)
    }

    fn run_capture_with_timeout(&self, timeout: Duration) -> Result<CommandOutput, LifecycleError> {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        match lifecycle_process::run_bounded(
            &mut command,
            "daemon service-manager command",
            timeout,
            SERVICE_HELPER_OUTPUT_LIMIT,
        ) {
            Ok(output) => Ok(CommandOutput {
                success: true,
                stdout: String::from_utf8_lossy(&output.stdout).to_string(),
                stderr: String::from_utf8_lossy(&output.stderr).to_string(),
            }),
            Err(lifecycle_process::BoundedProcessError::Exit { stdout, stderr, .. }) => {
                Ok(CommandOutput {
                    success: false,
                    stdout: String::from_utf8_lossy(&stdout).to_string(),
                    stderr: String::from_utf8_lossy(&stderr).to_string(),
                })
            }
            Err(error) => Err(LifecycleError::Command(error.to_string())),
        }
    }

    fn run_checked(&self) -> Result<(), LifecycleError> {
        self.run_checked_with_timeout(SERVICE_HELPER_TIMEOUT)
    }

    fn run_checked_with_timeout(&self, timeout: Duration) -> Result<(), LifecycleError> {
        let output = self.run_capture_with_timeout(timeout)?;
        if output.success {
            return Ok(());
        }
        Err(LifecycleError::Command(format!(
            "{} failed: {}{}",
            self.display(),
            output.stderr,
            output.stdout
        )))
    }

    fn run_inherit(&self) -> Result<CommandOutput, LifecycleError> {
        let status = Command::new(&self.program)
            .args(&self.args)
            .stdin(Stdio::null())
            .status()?;
        Ok(CommandOutput {
            success: status.success(),
            stdout: String::new(),
            stderr: String::new(),
        })
    }

    fn display(&self) -> String {
        let mut parts = vec![self.program.to_string_lossy().to_string()];
        parts.extend(
            self.args
                .iter()
                .map(|arg| arg.to_string_lossy().to_string()),
        );
        parts.join(" ")
    }
}

/// Persisted or live-runtime failure record for a desired-enabled plugin surfaced by `doctor`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedPluginDiagnostic {
    pub plugin_id: String,
    pub version: String,
    pub phase: String,
    pub reason: String,
}

/// Collected `nexus daemon status` state.
#[derive(Debug, Clone)]
pub struct DaemonStatus {
    pub owner_notice: OwnerKeyNotice,
    pub paths: DaemonPaths,
    pub node_id: Option<String>,
    pub supervisor: String,
    pub running: bool,
    pub pid: Option<u32>,
    pub uptime_hint: Option<String>,
    pub restart_pending: bool,
    pub binary_current: Option<String>,
    pub binary_running: Option<String>,
    pub gateway: GatewayStatus,
    pub lane_depths: Vec<nexus_store::repos::CommandIntentDepth>,
    pub wedged_intents: i64,
    pub dead_letters: DeadLetterStatus,
    pub transport_pairs: Vec<TransportPairStatus>,
    pub startup_revive: Option<nexus_contracts::StartupReviveStatus>,
    pub memory: Option<crate::daemon::memory::DaemonMemoryReport>,
    pub gateway_storage: Option<crate::gateway_lifecycle::GatewayStorageDiagnostics>,
    pub gateway_retention: Option<crate::gateway_lifecycle::GatewayRetentionDiagnostics>,
    pub unlinked_agents: Vec<crate::daemon::account_launch::UnlinkedAgent>,
    pub failed_plugins: Vec<FailedPluginDiagnostic>,
    pub pact_recorder: Option<crate::daemon::pact_recorder::DaemonPactRecorderStatus>,
    pub store_error: Option<String>,
}

impl DaemonStatus {
    fn exit_code(&self) -> ExitCode {
        if !self.running {
            return ExitCode::from(2);
        }
        if self.restart_pending
            || !self.gateway.ok()
            || self.wedged_intents > 0
            || self.store_error.is_some()
            || !self.failed_plugins.is_empty()
            || self
                .startup_revive
                .as_ref()
                .is_some_and(|r| r.degraded_reason.is_some())
        {
            ExitCode::from(1)
        } else {
            ExitCode::SUCCESS
        }
    }
}

/// Discovery-file liveness for the gateway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayStatus {
    Missing,
    Live {
        pid: Option<u32>,
        url: Option<String>,
    },
    Stale {
        pid: Option<u32>,
        url: Option<String>,
    },
    Invalid(String),
}

impl GatewayStatus {
    fn ok(&self) -> bool {
        matches!(self, GatewayStatus::Missing | GatewayStatus::Live { .. })
    }
}

/// Per-online-session transport count shown by status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportPairStatus {
    pub session: String,
    pub name: String,
    pub transport: String,
    pub count: usize,
}

/// Dead-letter count shown by status. This is visibility only and does not change status exit code.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeadLetterStatus {
    pub count: u64,
    pub oldest_age_hint: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreStatusOutcome {
    Ok,
    /// The daemon answered and refused the query (for example, agent scope lacking operator
    /// authority). A refusal is NOT offline and must never open any store directly.
    Refused,
    /// The daemon IPC endpoint could not be reached.
    Unreachable,
}

struct StoreStatusProbe {
    pending_shutdown_turns: Option<usize>,
    owner_notice: OwnerKeyNotice,
    outcome: StoreStatusOutcome,
    node_id: Option<String>,
    lane_depths: Vec<nexus_store::repos::CommandIntentDepth>,
    wedged_intents: i64,
    dead_letters: DeadLetterStatus,
    transport_pairs: Vec<TransportPairStatus>,
    startup_revive: Option<nexus_contracts::StartupReviveStatus>,
    memory: Option<crate::daemon::memory::DaemonMemoryReport>,
    unlinked_agents: Vec<crate::daemon::account_launch::UnlinkedAgent>,
    pact_recorder: Option<crate::daemon::pact_recorder::DaemonPactRecorderStatus>,
    store_error: Option<String>,
}

impl StoreStatusProbe {
    fn failed(outcome: StoreStatusOutcome, message: String) -> Self {
        Self {
            outcome,
            pending_shutdown_turns: None,
            node_id: None,
            lane_depths: Vec::new(),
            wedged_intents: 0,
            dead_letters: DeadLetterStatus::default(),
            transport_pairs: Vec::new(),
            startup_revive: None,
            memory: None,
            unlinked_agents: Vec::new(),
            owner_notice: OwnerKeyNotice::Quiet,
            pact_recorder: None,
            store_error: Some(message),
        }
    }
}

async fn collect_status() -> DaemonStatus {
    let paths = DaemonPaths::resolve();
    let supervisor = select_control_supervisor(&paths, current_exe().unwrap_or_default());
    let pid = read_pid(&paths.pid_file).ok().flatten();
    let lock_held = crate::daemon::process_guard::DaemonSingleton::is_lock_held(&paths.home);
    let running = pid.is_some_and(process_alive) || lock_held;
    let gateway = gateway_status(&paths.gateway_file);
    let (gateway_storage, gateway_retention) = match &gateway {
        GatewayStatus::Live { url: Some(url), .. } => {
            crate::gateway_lifecycle::probe_gateway_health_storage(&paths.home, url)
        }
        _ => crate::gateway_lifecycle::read_offline_gateway_storage(&paths.home),
    };
    let probe = collect_store_status().await;
    let running = running
        || matches!(
            probe.outcome,
            StoreStatusOutcome::Ok | StoreStatusOutcome::Refused
        );
    let mut unlinked_agents = probe.unlinked_agents;
    if !running
        && matches!(probe.outcome, StoreStatusOutcome::Unreachable)
        && unlinked_agents.is_empty()
    {
        unlinked_agents = collect_offline_unlinked_agents(&paths.home).await;
    }
    let snapshot_node_id = probe.node_id;
    let lane_depths = probe.lane_depths;
    let wedged_intents = probe.wedged_intents;
    let dead_letters = probe.dead_letters;
    let transport_pairs = probe.transport_pairs;
    let startup_revive = probe.startup_revive;
    let memory = probe.memory;
    let pact_recorder = probe.pact_recorder;
    let store_error = probe.store_error;
    let node_id = snapshot_node_id.or_else(|| nexus_common::derive_node_id().ok());
    let (binary_current, binary_running, restart_pending) = binary_status(pid);
    let uptime_hint = pid.and_then(|_| file_age_hint(&paths.pid_file));
    let failed_plugins = collect_failed_plugins(&paths.home, running).await;
    DaemonStatus {
        paths,
        node_id,
        supervisor: supervisor.kind_label().to_string(),
        running,
        pid,
        uptime_hint,
        restart_pending,
        binary_current,
        binary_running,
        gateway,
        lane_depths,
        wedged_intents,
        dead_letters,
        transport_pairs,
        startup_revive,
        memory,
        gateway_storage,
        gateway_retention,
        unlinked_agents,
        failed_plugins,
        owner_notice: probe.owner_notice,
        pact_recorder,
        store_error,
    }
}

/// Read persisted plugin failure records from `$NEXUS_HOME/plugins/registry.json` (works offline
/// and across restarts so `doctor` always reports desired-enabled plugins whose boot/migration failed).
pub fn collect_failed_plugins_from_registry(nexus_home: &Path) -> Vec<FailedPluginDiagnostic> {
    let Ok(reg) = crate::cli::plugin_registry::load_registry(nexus_home) else {
        return Vec::new();
    };
    reg.plugins
        .into_values()
        .filter_map(|rec| {
            if rec.state != crate::cli::plugin_registry::PluginState::Enabled {
                return None;
            }
            let failure = rec.last_failure?;
            Some(FailedPluginDiagnostic {
                plugin_id: rec.id,
                version: rec.manifest.version,
                phase: failure.phase,
                reason: failure.reason,
            })
        })
        .collect()
}

async fn collect_failed_plugins(nexus_home: &Path, running: bool) -> Vec<FailedPluginDiagnostic> {
    let mut by_id: std::collections::BTreeMap<String, FailedPluginDiagnostic> =
        collect_failed_plugins_from_registry(nexus_home)
            .into_iter()
            .map(|d| (d.plugin_id.clone(), d))
            .collect();
    if running {
        if let Ok(caller) = crate::cli::read_client::ambient_daemon_ipc_caller() {
            let req = DaemonIpcRequest {
                version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
                request_id: uuid::Uuid::new_v4().to_string(),
                token: String::new(),
                caller: Some(caller),
                call: DaemonIpcCall::Query {
                    method: "plugin.list".to_string(),
                    params: serde_json::json!({}),
                },
            };
            if let Ok(resp) =
                crate::daemon::daemon_ipc::call_daemon_ipc(nexus_home, req, Duration::from_secs(3))
                    .await
            {
                if let Some(entries) = resp
                    .result
                    .and_then(|v| v.get("plugins").cloned())
                    .and_then(|v| {
                        serde_json::from_value::<
                            Vec<crate::daemon::plugin_manager::PluginListEntry>,
                        >(v)
                        .ok()
                    })
                {
                    for entry in entries {
                        if entry.desired_state == crate::cli::plugin_registry::PluginState::Enabled
                            && !entry.active_in_daemon
                        {
                            by_id.insert(
                                entry.record.id.clone(),
                                FailedPluginDiagnostic {
                                    plugin_id: entry.record.id,
                                    version: entry.record.manifest.version,
                                    phase: entry
                                        .failure_phase
                                        .unwrap_or_else(|| entry.actual_state.clone()),
                                    reason: entry.failure_reason.unwrap_or_else(|| {
                                        "desired enabled but not active in daemon".to_string()
                                    }),
                                },
                            );
                        }
                    }
                }
            }
        }
    }
    by_id.into_values().collect()
}

async fn collect_store_status() -> StoreStatusProbe {
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        &nexus_home(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("daemon-status-{}", uuid::Uuid::new_v4()),
            caller: Some(DaemonIpcCaller {
                name: Some(crate::local_operator::display_name()),
                project: env::var("NEXUS_PROJECT")
                    .ok()
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "default".into()),
                session_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
                agent_id: None,
                runtime_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
                client_key: None,
                kind: Kind::Human,
                locality: Default::default(),
                access: None,
                principal_id: None,
                tier: Tier::Admin,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "local.daemon.storeStatus".into(),
                params: serde_json::Value::Null,
            },
        },
        Duration::from_secs(2),
    )
    .await;
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            return StoreStatusProbe::failed(
                StoreStatusOutcome::Unreachable,
                format!("daemon IPC unavailable: {error}"),
            );
        }
    };
    if let Some(error) = response.error {
        return StoreStatusProbe::failed(StoreStatusOutcome::Refused, error.message);
    }
    let snapshot: crate::daemon::daemon_ipc::DaemonStoreStatusSnapshot =
        match serde_json::from_value(response.result.unwrap_or(serde_json::Value::Null)) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return StoreStatusProbe::failed(
                    StoreStatusOutcome::Refused,
                    format!("invalid daemon status response: {error}"),
                );
            }
        };
    StoreStatusProbe {
        outcome: StoreStatusOutcome::Ok,
        pending_shutdown_turns: Some(snapshot.pending_shutdown_turns),
        node_id: snapshot.node_id,
        lane_depths: snapshot
            .lane_depths
            .into_iter()
            .map(|depth| nexus_store::repos::CommandIntentDepth {
                kind: depth.kind,
                pending: depth.pending,
                claimed: depth.claimed,
            })
            .collect(),
        wedged_intents: snapshot.wedged_intents,
        dead_letters: DeadLetterStatus {
            count: snapshot.dead_letter_count,
            oldest_age_hint: snapshot
                .dead_letter_oldest_created_at
                .and_then(dead_letter_age_hint),
        },
        transport_pairs: snapshot
            .transport_pairs
            .into_iter()
            .map(|pair| TransportPairStatus {
                session: pair.session,
                name: pair.name,
                transport: pair.transport,
                count: pair.count,
            })
            .collect(),
        startup_revive: snapshot.startup_revive,
        memory: snapshot.memory,
        unlinked_agents: snapshot.unlinked_agents,
        owner_notice: match snapshot.owner_notice {
            OwnerKeyNotice::Quiet if snapshot.owner_locked => OwnerKeyNotice::Locked,
            notice => notice,
        },
        pact_recorder: snapshot.pact_recorder,
        store_error: None,
    }
}

fn print_status(status: &DaemonStatus) {
    if let Some(message) = status.owner_notice.message() {
        println!("{message}");
    }
    println!(
        "daemon: {}",
        if status.running { "running" } else { "down" }
    );
    println!("supervisor: {}", status.supervisor);
    if let Some(node_id) = &status.node_id {
        println!("node_id: {node_id}");
    }
    println!(
        "pid: {}",
        status
            .pid
            .map(|pid| pid.to_string())
            .unwrap_or_else(|| "-".into())
    );
    if let Some(uptime) = &status.uptime_hint {
        println!("uptime: {uptime}");
    }
    println!(
        "binary: current={} running={}{}",
        status.binary_current.as_deref().unwrap_or("unknown"),
        status.binary_running.as_deref().unwrap_or("unknown"),
        if status.restart_pending {
            " RESTART PENDING"
        } else {
            ""
        }
    );
    println!("gateway: {}", gateway_label(&status.gateway));
    if let Some(pr) = &status.pact_recorder {
        let mut details = vec![format!("state={}", pr.state), format!("acquired={}", pr.acquired)];
        if let Some(root) = &pr.root {
            details.push(format!("root={root}"));
        }
        if let Some(reason) = &pr.reason {
            details.push(format!("reason={reason}"));
        }
        if let Some(message) = &pr.message {
            details.push(format!("message={message:?}"));
        }
        println!("pact_recorder: {}", details.join(" "));
    }
    if let Some(storage) = &status.gateway_storage {
        println!(
            "gateway_storage: db={} wal={} freelist={} auto_vacuum={}{}",
            crate::daemon::memory::format_memory_bytes(storage.db_bytes),
            storage
                .wal_bytes
                .map(crate::daemon::memory::format_memory_bytes)
                .unwrap_or_else(|| "n/a".into()),
            storage
                .freelist_bytes
                .map(crate::daemon::memory::format_memory_bytes)
                .unwrap_or_else(|| "n/a".into()),
            storage.auto_vacuum.as_deref().unwrap_or("unknown"),
            if storage.reclaim_needs_vacuum {
                " (needs_vacuum)"
            } else {
                ""
            },
        );
    }
    if let Some(retention) = &status.gateway_retention {
        println!(
            "gateway_retention: days={} max_rows={} max_bytes={} pruned={} reclaimed_pages={} last_error={}",
            retention.retention_days,
            retention.max_rows,
            crate::daemon::memory::format_memory_bytes(retention.max_bytes),
            retention.pruned_rows_total,
            retention.reclaimed_pages_total,
            retention.last_prune_error.as_deref().unwrap_or("none"),
        );
    }
    if let Some(error) = &status.store_error {
        println!("store: degraded ({error})");
    }
    if let Some(memory) = &status.memory {
        for line in crate::daemon::memory::format_memory_report_lines(memory) {
            println!("{line}");
        }
    }
    println!("wedged_intents: {}", status.wedged_intents);
    match &status.dead_letters.oldest_age_hint {
        Some(age) if status.dead_letters.count > 0 => {
            println!(
                "dead_letters: {} (oldest: {age})",
                status.dead_letters.count
            )
        }
        _ => println!("dead_letters: {}", status.dead_letters.count),
    }
    println!("lanes:");
    if status.lane_depths.is_empty() {
        println!("  none");
    } else {
        for depth in &status.lane_depths {
            println!(
                "  {} pending={} claimed={}",
                depth.kind, depth.pending, depth.claimed
            );
        }
    }
    println!("transport_pairs:");
    if status.transport_pairs.is_empty() {
        println!("  none");
    } else {
        for pair in &status.transport_pairs {
            println!(
                "  {} {} transport={} count={}",
                pair.session, pair.name, pair.transport, pair.count
            );
        }
    }
    if let Some(r) = &status.startup_revive {
        let degraded = r
            .degraded_reason
            .as_deref()
            .map(|v| format!(" degraded={v}"))
            .unwrap_or_default();
        println!(
            "startup_revive: epoch={} enabled={}{degraded} pending={} in_progress={} respawned={} adopted={} skipped={} failed={} notice_pending={}",
            r.boot_epoch, r.enabled, r.pending, r.in_progress, r.respawned, r.adopted, r.skipped, r.failed, r.notice_pending
        );
        for c in &r.candidates {
            let reason = c
                .reason_code
                .as_deref()
                .map(|v| format!(" reason={v}"))
                .unwrap_or_default();
            println!(
                "  {} agent={} state={} attempts={} notice={}{reason}",
                c.runtime_id, c.agent_id, c.state, c.attempts, c.notice_status
            );
        }
    }
}

pub fn doctor_findings(status: &DaemonStatus) -> Vec<String> {
    let mut findings = Vec::new();
    if matches!(status.owner_notice, OwnerKeyNotice::Locked | OwnerKeyNotice::Relocked) {
        if let Some(message) = status.owner_notice.message() {
            findings.push(message.into());
        }
    }
    if !status.running {
        findings.push("daemon is down; run `nexus daemon start`".into());
    }
    if status.restart_pending {
        findings.push("running daemon binary differs from the installed/current binary; run `nexus daemon restart`".into());
    }
    match &status.gateway {
        GatewayStatus::Stale { .. } => {
            findings.push("gateway discovery file points at a dead pid; restart the daemon".into())
        }
        GatewayStatus::Invalid(error) => {
            findings.push(format!("gateway discovery invalid: {error}"))
        }
        _ => {}
    }
    if status.wedged_intents > 0 {
        findings.push(format!(
            "{} claimed command intents have expired leases",
            status.wedged_intents
        ));
    }
    if let Some(error) = &status.store_error {
        findings.push(format!("store status unavailable: {error}"));
    }
    if let Some(reason) = status
        .startup_revive
        .as_ref()
        .and_then(|r| r.degraded_reason.as_deref())
    {
        findings.push(format!(
            "startup revive degraded ({reason}); resolve storage issue and restart daemon"
        ));
    }
    if let Some(storage) = &status.gateway_storage {
        if (storage.auto_vacuum.as_deref() == Some("none") && storage.db_bytes > 0)
            || storage.reclaim_needs_vacuum
        {
            findings.push(
                "gateway database auto_vacuum is 'none'; run `sqlite3 <gateway.db> \"PRAGMA auto_vacuum = INCREMENTAL; VACUUM;\"` offline or set NEXUS_GATEWAY_AUTO_VACUUM_MIGRATE=force when disk space allows".into(),
            );
        }
        if let Some(freelist_bytes) = storage.freelist_bytes {
            if freelist_bytes > 64 * 1024 * 1024 {
                findings.push(format!(
                    "gateway database freelist is {} (> 64 MiB); incremental vacuum or offline VACUUM recommended",
                    crate::daemon::memory::format_memory_bytes(freelist_bytes)
                ));
            }
        }
        if let Some(retention) = &status.gateway_retention {
            if storage.db_bytes > retention.max_bytes {
                findings.push(format!(
                    "gateway database size {} exceeds retention max_bytes {}; check gateway retention pruning",
                    crate::daemon::memory::format_memory_bytes(storage.db_bytes),
                    crate::daemon::memory::format_memory_bytes(retention.max_bytes),
                ));
            }
        }
    }
    if let Some(err) = status
        .gateway_retention
        .as_ref()
        .and_then(|r| r.last_prune_error.as_deref())
    {
        findings.push(format!(
            "gateway projection retention last prune error: {err}"
        ));
    }
    for agent in &status.unlinked_agents {
        findings.push(format!(
            "agent '{}' ({}, harness: {}) has no linked account and may fail to restart; run `nexus identities attach-account {} <account>` or `nexus doctor --link-accounts`",
            agent.name, agent.agent_id, agent.harness, agent.agent_id
        ));
    }
    if let Some(pr) = &status.pact_recorder {
        let reason = pr.reason.as_deref().unwrap_or("unknown");
        let message = pr.message.as_deref().unwrap_or("no detail");
        if pr.state == "error" {
            findings.push(format!("daemon PACT recorder error ({reason}): {message}"));
        } else if pr.state == "not_configured"
            && matches!(
                pr.reason.as_deref(),
                Some("plugin_not_registered" | "plugin_disabled" | "not_initialized")
            )
        {
            findings.push(format!(
                "daemon PACT recorder inactive ({reason}): {message}"
            ));
        }
    }
    for plugin in &status.failed_plugins {
        findings.push(format!(
            "plugin '{}' (v{}) failed {} (desired: enabled): {}; run `nexus plugins retry {}` after resolving the error",
            plugin.plugin_id, plugin.version, plugin.phase, plugin.reason, plugin.plugin_id
        ));
    }
    for bin in ["node", "tmux", "codex", "opencode", "claude"] {
        if !path_has_executable(bin) {
            findings.push(format!("PATH does not resolve `{bin}`"));
        }
    }
    findings
}

fn gateway_label(status: &GatewayStatus) -> String {
    match status {
        GatewayStatus::Missing => "missing".into(),
        GatewayStatus::Live { pid, url } => format!(
            "live pid={} url={}",
            pid.map(|p| p.to_string())
                .unwrap_or_else(|| "unknown".into()),
            url.as_deref().unwrap_or("unknown")
        ),
        GatewayStatus::Stale { pid, url } => format!(
            "stale pid={} url={}",
            pid.map(|p| p.to_string())
                .unwrap_or_else(|| "unknown".into()),
            url.as_deref().unwrap_or("unknown")
        ),
        GatewayStatus::Invalid(error) => format!("invalid ({error})"),
    }
}

fn gateway_status(path: &Path) -> GatewayStatus {
    let body = match fs::read_to_string(path) {
        Ok(body) => body,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return GatewayStatus::Missing,
        Err(error) => return GatewayStatus::Invalid(error.to_string()),
    };
    let value: serde_json::Value = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(error) => return GatewayStatus::Invalid(error.to_string()),
    };
    let pid = value
        .get("pid")
        .and_then(|p| p.as_u64())
        .and_then(|p| u32::try_from(p).ok());
    let url = value
        .get("url")
        .and_then(|u| u.as_str())
        .map(str::to_string);
    if pid.is_some_and(process_alive) {
        GatewayStatus::Live { pid, url }
    } else {
        GatewayStatus::Stale { pid, url }
    }
}

fn binary_status(pid: Option<u32>) -> (Option<String>, Option<String>, bool) {
    let current_path = current_exe().ok();

    #[cfg(target_os = "linux")]
    if let (Some(current_path), Some(pid)) = (current_path.as_deref(), pid) {
        let running_path = PathBuf::from(format!("/proc/{pid}/exe"));
        if same_binary_file(current_path, &running_path) {
            let identity = binary_file_identity(current_path);
            return (identity.clone(), identity, false);
        }
    }

    let current = current_path
        .as_deref()
        .and_then(|path| sha256_file(path).ok());
    let running = pid.and_then(running_binary_hash);
    let restart_pending = current.is_some() && running.is_some() && current != running;
    (current, running, restart_pending)
}

#[cfg(target_os = "linux")]
fn same_binary_file(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;

    let Ok(left) = fs::metadata(left) else {
        return false;
    };
    let Ok(right) = fs::metadata(right) else {
        return false;
    };
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(target_os = "linux")]
fn binary_file_identity(path: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt as _;

    let metadata = fs::metadata(path).ok()?;
    Some(format!(
        "file:{:x}:{:x}:{:x}:{:x}:{:x}",
        metadata.dev(),
        metadata.ino(),
        metadata.size(),
        metadata.mtime(),
        metadata.mtime_nsec()
    ))
}

fn running_binary_hash(pid: u32) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        sha256_file(Path::new(&format!("/proc/{pid}/exe"))).ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
}

#[cfg(not(target_os = "linux"))]
fn running_binary_path(pid: u32) -> Option<PathBuf> {
    let _ = pid;
    None
}

fn sha256_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn current_exe() -> io::Result<PathBuf> {
    env::current_exe()
}

fn file_age_hint(path: &Path) -> Option<String> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let elapsed = SystemTime::now().duration_since(modified).ok()?;
    Some(format_duration(elapsed))
}

fn dead_letter_age_hint(created_at_ms: i64) -> Option<String> {
    let age_ms = now().checked_sub(created_at_ms)?;
    Some(format_duration(Duration::from_millis(age_ms as u64)))
}

fn format_duration(duration: Duration) -> String {
    let secs = duration.as_secs();
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn print_file_tail(path: &Path, lines: usize) -> io::Result<()> {
    let body = match fs::read_to_string(path) {
        Ok(body) => body,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let all = body.lines().collect::<Vec<_>>();
    let start = all.len().saturating_sub(lines);
    for line in &all[start..] {
        println!("{line}");
    }
    Ok(())
}

fn follow_file_tail(path: &Path, lines: usize) -> io::Result<()> {
    print_file_tail(path, lines)?;
    let mut printed = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    loop {
        thread::sleep(Duration::from_millis(500));
        let Ok(mut file) = File::open(path) else {
            continue;
        };
        let len = file.metadata()?.len();
        if len < printed {
            printed = 0;
        }
        if len == printed {
            continue;
        }
        use std::io::Seek;
        file.seek(io::SeekFrom::Start(printed))?;
        let mut chunk = String::new();
        file.read_to_string(&mut chunk)?;
        print!("{chunk}");
        let _ = io::stdout().flush();
        printed = len;
    }
}

fn read_pid(path: &Path) -> io::Result<Option<u32>> {
    let body = match fs::read_to_string(path) {
        Ok(body) => body,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(body.split_whitespace().next().and_then(|s| s.parse().ok()))
}

fn wait_for_pidfile(path: &Path, fallback_pid: u32, timeout: Duration) {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if read_pid(path).ok().flatten().is_some_and(process_alive) {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let _ = fs::write(path, format!("{fallback_pid}\n"));
}

fn wait_until_down(path: &Path, timeout: Duration) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if !read_pid(path).ok().flatten().is_some_and(process_alive) {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    false
}

#[cfg(all(unix, not(target_os = "linux")))]
fn wait_pid_down(pid: u32, timeout: Duration) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if !process_alive(pid) {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    false
}

pub(crate) fn process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        #[cfg(target_os = "linux")]
        if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
            if let Some(alive) = linux_proc_stat_is_alive(&stat) {
                return alive;
            }
        }
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        // SAFETY: a positive scalar PID and signal zero only probe process existence.
        unsafe { libc::kill(pid, 0) == 0 }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::{
            Foundation::{CloseHandle, WAIT_TIMEOUT},
            System::Threading::{OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE},
        };
        // Native nonblocking liveness: no localized tasklist parsing or subprocess wait inside
        // the startup deadline. Access/query failure is not positive evidence of a live owner.
        let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
        if handle.is_null() {
            return false;
        }
        let alive = unsafe { WaitForSingleObject(handle, 0) } == WAIT_TIMEOUT;
        unsafe { CloseHandle(handle) };
        alive
    }
}

/// Parse Linux `/proc/<pid>/stat` liveness without being confused by spaces in the process name.
///
/// `kill -0` succeeds for an unreaped zombie, but such a process cannot own a daemon transport or
/// service commands. Linux state `Z` (zombie) and `X` (dead) are therefore terminal; every other
/// valid state remains live. `None` lets callers fall back to the portable signal probe when the
/// proc record is malformed or unavailable.
pub fn linux_proc_stat_is_alive(stat: &str) -> Option<bool> {
    let (_, fields) = stat.rsplit_once(") ")?;
    let state = fields.split_whitespace().next()?.chars().next()?;
    Some(!matches!(state, 'Z' | 'X'))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn signal_process(pid: u32, kill: bool) -> io::Result<()> {
    let pid = libc::pid_t::try_from(pid)
        .ok()
        .filter(|pid| *pid > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid process PID"))?;
    let signal = if kill { libc::SIGKILL } else { libc::SIGTERM };
    // SAFETY: positive PID excludes process-group/broadcast semantics. No pointers cross FFI.
    if unsafe { libc::kill(pid, signal) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[derive(Debug, Clone, Copy)]
enum ServicePathPlatform {
    Linux,
    Macos,
    Windows,
}

impl ServicePathPlatform {
    fn separator(self) -> char {
        match self {
            Self::Linux | Self::Macos => ':',
            Self::Windows => ';',
        }
    }
}

fn build_service_execution_path(
    binary: &Path,
    ambient: impl IntoIterator<Item = PathBuf>,
    fallbacks: impl IntoIterator<Item = PathBuf>,
    separator: char,
) -> String {
    let mut entries = Vec::<PathBuf>::new();
    let mut push_unique = |entry: PathBuf| {
        if entry.as_os_str().is_empty() || entries.iter().any(|seen| seen == &entry) {
            return;
        }
        entries.push(entry);
    };

    if let Some(parent) = binary.parent() {
        push_unique(parent.to_path_buf());
    }
    for entry in ambient {
        push_unique(entry);
    }
    for entry in fallbacks {
        push_unique(entry);
    }

    entries
        .iter()
        .map(|entry| entry.to_string_lossy())
        .collect::<Vec<_>>()
        .join(&separator.to_string())
}

fn service_execution_path(binary: &Path, platform: ServicePathPlatform) -> String {
    let ambient = env::var_os("PATH")
        .map(|value| env::split_paths(&value).collect::<Vec<_>>())
        .unwrap_or_default();
    build_service_execution_path(
        binary,
        ambient,
        service_path_fallbacks(platform),
        platform.separator(),
    )
}

fn service_path_fallbacks(platform: ServicePathPlatform) -> Vec<PathBuf> {
    let mut entries = Vec::new();
    match platform {
        ServicePathPlatform::Linux | ServicePathPlatform::Macos => {
            if let Some(home) = env::var_os("HOME").map(PathBuf::from) {
                entries.push(home.join(".local/bin"));
                entries.push(home.join("bin"));
            }
            if matches!(platform, ServicePathPlatform::Macos) {
                entries.push(PathBuf::from("/opt/homebrew/bin"));
            }
            entries.extend([
                PathBuf::from("/usr/local/bin"),
                PathBuf::from("/usr/bin"),
                PathBuf::from("/bin"),
            ]);
        }
        ServicePathPlatform::Windows => {
            if let Some(app_data) = env::var_os("APPDATA").map(PathBuf::from) {
                entries.push(app_data.join("npm"));
            }
            if let Some(local_app_data) = env::var_os("LOCALAPPDATA").map(PathBuf::from) {
                entries.push(local_app_data.join("Microsoft/WindowsApps"));
            }
            if let Some(system_root) = env::var_os("SystemRoot").map(PathBuf::from) {
                entries.push(system_root.join("System32"));
                entries.push(system_root);
            }
        }
    }
    entries
}

/// Resolve the sibling console-free `nexus-tray.exe` next to `nexus.exe`.
#[doc(hidden)]
pub fn resolve_windows_launcher_binary(binary: &Path) -> PathBuf {
    // Handle Windows-style backslash paths cleanly even when tested on Linux.
    let raw = binary.to_string_lossy();
    if let Some(idx) = raw.rfind(['\\', '/']) {
        let sep = &raw[idx..=idx];
        return PathBuf::from(format!("{}{}nexus-tray.exe", &raw[..idx], sep));
    }
    PathBuf::from("nexus-tray.exe")
}

/// Build the per-user Windows Task Scheduler XML definition targeting `nexus-tray.exe`.
///
/// Uses a native `windows_subsystem = "windows"` launcher rather than PowerShell or VBS so logon
/// never flashes a console window, requires no administrator rights (`LeastPrivilege`), and keeps
/// non-default `NEXUS_HOME` pinned in `--nexus-home`.
#[doc(hidden)]
pub fn windows_task_xml(
    launcher_binary: &Path,
    nexus_home: &Path,
    user_id: Option<&str>,
) -> String {
    let command = escape_xml_text(&launcher_binary.display().to_string());
    let home_arg = windows_task_quote_arg(&nexus_home.display().to_string());
    let arguments = escape_xml_text(&format!("--nexus-home {home_arg}"));
    let working_dir = launcher_binary
        .to_string_lossy()
        .rfind(['\\', '/'])
        .map(|idx| escape_xml_text(&launcher_binary.to_string_lossy()[..idx]));
    let user_xml = user_id
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| format!("      <UserId>{}</UserId>\n", escape_xml_text(v)))
        .unwrap_or_default();
    let working_dir_xml = working_dir
        .filter(|v| !v.is_empty())
        .map(|v| format!("      <WorkingDirectory>{v}</WorkingDirectory>\n"))
        .unwrap_or_default();

    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-16\"?>\r\n\
<Task version=\"1.2\" xmlns=\"http://schemas.microsoft.com/windows/2004/02/mit/task\">\r\n\
  <RegistrationInfo>\r\n\
    <Description>Egregore Nexus per-user background service</Description>\r\n\
  </RegistrationInfo>\r\n\
  <Triggers>\r\n\
    <LogonTrigger>\r\n\
      <Enabled>true</Enabled>\r\n\
{user_xml}\
    </LogonTrigger>\r\n\
  </Triggers>\r\n\
  <Principals>\r\n\
    <Principal id=\"Author\">\r\n\
{user_xml}\
      <LogonType>InteractiveToken</LogonType>\r\n\
      <RunLevel>LeastPrivilege</RunLevel>\r\n\
    </Principal>\r\n\
  </Principals>\r\n\
  <Settings>\r\n\
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>\r\n\
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>\r\n\
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>\r\n\
    <AllowHardTerminate>true</AllowHardTerminate>\r\n\
    <StartWhenAvailable>true</StartWhenAvailable>\r\n\
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>\r\n\
    <IdleSettings>\r\n\
      <StopOnIdleEnd>false</StopOnIdleEnd>\r\n\
      <RestartOnIdle>false</RestartOnIdle>\r\n\
    </IdleSettings>\r\n\
    <AllowStartOnDemand>true</AllowStartOnDemand>\r\n\
    <Enabled>true</Enabled>\r\n\
    <Hidden>true</Hidden>\r\n\
    <RunOnlyIfIdle>false</RunOnlyIfIdle>\r\n\
    <WakeToRun>false</WakeToRun>\r\n\
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>\r\n\
    <Priority>7</Priority>\r\n\
    <RestartOnFailure>\r\n\
      <Interval>PT1M</Interval>\r\n\
      <Count>999</Count>\r\n\
    </RestartOnFailure>\r\n\
  </Settings>\r\n\
  <Actions Context=\"Author\">\r\n\
    <Exec>\r\n\
      <Command>{command}</Command>\r\n\
      <Arguments>{arguments}</Arguments>\r\n\
{working_dir_xml}\
    </Exec>\r\n\
  </Actions>\r\n\
</Task>\r\n"
    )
}

fn windows_task_quote_arg(value: &str) -> String {
    let trimmed = value.trim_end_matches('\\');
    format!("\"{}\"", trimmed.replace('"', "\\\""))
}

#[cfg(target_os = "windows")]
fn encode_utf16le_with_bom(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + text.len() * 2);
    out.extend_from_slice(&[0xFF, 0xFE]);
    for unit in text.encode_utf16() {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    out
}

#[cfg(target_os = "windows")]
fn current_windows_user() -> Option<String> {
    if let Ok(out) = CommandSpec::new("whoami.exe", std::iter::empty::<&str>()).run_capture() {
        if out.success {
            let trimmed = out.stdout.lines().next().unwrap_or("").trim().to_string();
            if !trimmed.is_empty() && !trimmed.to_ascii_uppercase().starts_with("WORKGROUP\\") {
                return Some(trimmed);
            }
        }
    }
    let user = env::var("USERNAME").ok()?.trim().to_string();
    if user.is_empty() {
        return None;
    }
    if let Ok(domain) = env::var("USERDOMAIN") {
        let domain = domain.trim();
        if !domain.is_empty() && !domain.eq_ignore_ascii_case("WORKGROUP") {
            return Some(format!("{domain}\\{user}"));
        }
    }
    match env::var("COMPUTERNAME") {
        Ok(computer) if !computer.trim().is_empty() => {
            Some(format!("{}\\{}", computer.trim(), user))
        }
        _ => Some(user),
    }
}

#[cfg(target_os = "linux")]
const SYSTEMD_TIMEOUT_STOP_SECS: u64 = 60;
#[cfg(target_os = "linux")]
const SYSTEMD_UPGRADE_STOP_DROPIN: &str = "99-nexus-upgrade-stop.conf";

#[cfg(target_os = "linux")]
fn systemd_user_dir() -> PathBuf {
    env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(expand_tilde("~/.config")))
        .join("systemd/user")
}

/// Effective `[Service]` stop settings evaluated across a systemd unit and its drop-ins.
#[cfg(target_os = "linux")]
#[derive(Default)]
struct SystemdStopSettings {
    kill_mode: Option<String>,
    timeout_stop_secs: Option<u64>,
}

#[cfg(target_os = "linux")]
impl SystemdStopSettings {
    fn apply_ini(&mut self, text: &str) {
        let mut in_service = false;
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }
            if line.starts_with('[') && line.ends_with(']') {
                in_service = line == "[Service]";
                continue;
            }
            if !in_service {
                continue;
            }
            let Some((key, val)) = line.split_once('=') else {
                continue;
            };
            let val = val.trim();
            match key.trim() {
                "KillMode" => {
                    self.kill_mode = (!val.is_empty()).then(|| val.to_string());
                }
                "TimeoutStopSec" => {
                    self.timeout_stop_secs = parse_systemd_timespan_secs(val);
                }
                _ => {}
            }
        }
    }

    fn is_safe(&self) -> bool {
        self.kill_mode.as_deref() == Some("mixed")
            && self
                .timeout_stop_secs
                .is_some_and(|secs| secs >= SYSTEMD_TIMEOUT_STOP_SECS)
    }
}

#[cfg(target_os = "linux")]
fn parse_systemd_timespan_secs(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed == "infinity" {
        return Some(u64::MAX);
    }
    let mut total_usec: u128 = 0;
    let mut saw_token = false;
    for token in trimmed.split_ascii_whitespace() {
        saw_token = true;
        let split_at = token
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(token.len());
        if split_at == 0 {
            return None;
        }
        let amount: u128 = token[..split_at].parse().ok()?;
        let unit = &token[split_at..];
        let multiplier: u128 = match unit {
            "" | "s" | "sec" | "second" | "seconds" => 1_000_000,
            "us" | "usec" => 1,
            "ms" | "msec" => 1_000,
            "m" | "min" | "minute" | "minutes" => 60_000_000,
            "h" | "hr" | "hour" | "hours" => 3_600_000_000,
            "d" | "day" | "days" => 86_400_000_000,
            "w" | "week" | "weeks" => 604_800_000_000,
            _ => return None,
        };
        let delta = amount.checked_mul(multiplier)?;
        total_usec = total_usec.checked_add(delta)?;
    }
    if !saw_token {
        return None;
    }
    u64::try_from(total_usec / 1_000_000).ok()
}

#[cfg(target_os = "linux")]
enum LoadedSystemdStopState {
    Safe,
    Unsafe {
        kill_mode: Option<String>,
        timeout_secs: Option<u64>,
    },
    Unavailable,
}

#[cfg(target_os = "linux")]
fn query_loaded_systemd_stop_settings() -> LoadedSystemdStopState {
    let Ok(output) = CommandSpec::new(
        "systemctl",
        [
            "--user",
            "show",
            "--property=KillMode",
            "--property=TimeoutStopUSec",
            SYSTEMD_SERVICE,
        ],
    )
    .run_capture() else {
        return LoadedSystemdStopState::Unavailable;
    };
    if !output.success {
        return LoadedSystemdStopState::Unavailable;
    }

    let mut observed_kill_mode: Option<String> = None;
    let mut observed_timeout_secs: Option<u64> = None;
    let mut saw_property = false;
    for line in output.stdout.lines() {
        if let Some((key, val)) = line.trim().split_once('=') {
            match key.trim() {
                "KillMode" => {
                    saw_property = true;
                    observed_kill_mode = Some(val.trim().to_string());
                }
                "TimeoutStopUSec" => {
                    saw_property = true;
                    observed_timeout_secs = parse_systemd_timespan_secs(val.trim());
                }
                _ => {}
            }
        }
    }
    if !saw_property {
        return LoadedSystemdStopState::Unavailable;
    }

    if observed_kill_mode.as_deref() == Some("mixed")
        && observed_timeout_secs.is_some_and(|secs| secs >= SYSTEMD_TIMEOUT_STOP_SECS)
    {
        LoadedSystemdStopState::Safe
    } else {
        LoadedSystemdStopState::Unsafe {
            kill_mode: observed_kill_mode,
            timeout_secs: observed_timeout_secs,
        }
    }
}

/// Temporary upgrade drop-in that applies `KillMode=mixed` and `TimeoutStopSec` to an older
/// installed `nexus-daemon.service` unit BEFORE its first `systemctl --user stop`, without
/// mutating the old unit's `ExecStart`, overwriting/deleting foreign drop-ins, or touching
/// `nexus-gateway.service`.
#[cfg(target_os = "linux")]
struct SystemdSafeStopGuard {
    dropin_path: PathBuf,
    dropin_dir: PathBuf,
    remove_dir_if_empty: bool,
}

#[cfg(target_os = "linux")]
impl SystemdSafeStopGuard {
    fn apply_if_legacy_unit() -> Result<Option<Self>, LifecycleError> {
        use std::io::Write;

        if !is_default_nexus_home(&nexus_home()) {
            return Ok(None);
        }
        let user_dir = systemd_user_dir();
        let unit_path = user_dir.join(SYSTEMD_SERVICE);
        let existing_unit = match fs::read_to_string(&unit_path) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };

        let dropin_dir = user_dir.join(format!("{SYSTEMD_SERVICE}.d"));
        let mut dropin_dir_existed = false;
        let mut existing_dropins: Vec<(String, String)> = Vec::new();
        match fs::symlink_metadata(&dropin_dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(LifecycleError::Command(format!(
                        "refusing to use non-directory or symlinked systemd drop-in path {}",
                        dropin_dir.display()
                    )));
                }
                dropin_dir_existed = true;
                let mut entries: Vec<(String, PathBuf)> = Vec::new();
                for entry in fs::read_dir(&dropin_dir)? {
                    let entry = entry?;
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if name.ends_with(".conf") {
                        entries.push((name, entry.path()));
                    }
                }
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                for (name, path) in entries {
                    let content = fs::read_to_string(&path).map_err(|error| {
                        LifecycleError::Command(format!(
                            "cannot validate systemd drop-in {}: {error}",
                            path.display()
                        ))
                    })?;
                    existing_dropins.push((name, content));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }

        // Evaluate effective settings across the existing unit and all drop-ins in lexical order.
        let mut effective = SystemdStopSettings::default();
        effective.apply_ini(&existing_unit);
        for (_, content) in &existing_dropins {
            effective.apply_ini(content);
        }
        if effective.is_safe() {
            // Even when on-disk unit/drop-ins already look safe, the running systemd manager may
            // still hold stale loaded properties (e.g., KillMode=control-group or short timeout)
            // until `daemon-reload` runs. Require proven safe loaded manager state before allowing
            // `--user stop`; fail closed when loaded properties cannot be verified.
            match query_loaded_systemd_stop_settings() {
                LoadedSystemdStopState::Safe => return Ok(None),
                LoadedSystemdStopState::Unavailable => {
                    return Err(LifecycleError::Command(format!(
                        "refusing to stop systemd unit: could not verify loaded safe-stop properties (KillMode=mixed, TimeoutStopUSec>={SYSTEMD_TIMEOUT_STOP_SECS}s)"
                    )));
                }
                LoadedSystemdStopState::Unsafe { .. } => {
                    CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_checked()?;
                    match query_loaded_systemd_stop_settings() {
                        LoadedSystemdStopState::Safe => return Ok(None),
                        LoadedSystemdStopState::Unsafe {
                            kill_mode,
                            timeout_secs,
                        } => {
                            return Err(LifecycleError::Command(format!(
                                "refusing to stop systemd unit: effective properties after daemon-reload are KillMode={kill_mode:?} TimeoutStopUSec={timeout_secs:?}s (required mixed and >={SYSTEMD_TIMEOUT_STOP_SECS}s)"
                            )));
                        }
                        LoadedSystemdStopState::Unavailable => {
                            return Err(LifecycleError::Command(format!(
                                "refusing to stop systemd unit: could not verify safe-stop properties (KillMode=mixed, TimeoutStopUSec>={SYSTEMD_TIMEOUT_STOP_SECS}s) after daemon-reload"
                            )));
                        }
                    }
                }
            }
        }

        // Refuse collision with any pre-existing drop-in (regular file or symlink) at our path.
        let dropin_path = dropin_dir.join(SYSTEMD_UPGRADE_STOP_DROPIN);
        if fs::symlink_metadata(&dropin_path).is_ok() {
            return Err(LifecycleError::Command(format!(
                "refusing to overwrite pre-existing systemd drop-in {}; remove it or configure KillMode=mixed and TimeoutStopSec>={}s before upgrading",
                dropin_path.display(),
                SYSTEMD_TIMEOUT_STOP_SECS
            )));
        }

        // Verify that our temporary drop-in will not be overridden by a lexically later drop-in.
        let dropin_body = format!(
            "[Service]\nKillMode=mixed\nTimeoutStopSec={}s\n",
            SYSTEMD_TIMEOUT_STOP_SECS
        );
        let mut simulated_dropins: Vec<(&str, &str)> = existing_dropins
            .iter()
            .map(|(name, content)| (name.as_str(), content.as_str()))
            .collect();
        simulated_dropins.push((SYSTEMD_UPGRADE_STOP_DROPIN, dropin_body.as_str()));
        simulated_dropins.sort_by(|a, b| a.0.cmp(b.0));

        let mut simulated = SystemdStopSettings::default();
        simulated.apply_ini(&existing_unit);
        for (_, content) in &simulated_dropins {
            simulated.apply_ini(content);
        }
        if !simulated.is_safe() {
            let later: Vec<&str> = existing_dropins
                .iter()
                .map(|(name, _)| name.as_str())
                .filter(|name| *name > SYSTEMD_UPGRADE_STOP_DROPIN)
                .collect();
            return Err(LifecycleError::Command(format!(
                "refusing to stop legacy systemd unit: drop-in(s) [{}] override safe-stop KillMode=mixed / TimeoutStopSec>={}s",
                later.join(", "),
                SYSTEMD_TIMEOUT_STOP_SECS
            )));
        }

        if !dropin_dir_existed {
            fs::create_dir_all(&dropin_dir)?;
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dropin_path)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    LifecycleError::Command(format!(
                        "refusing to overwrite pre-existing systemd drop-in {}",
                        dropin_path.display()
                    ))
                } else {
                    LifecycleError::Io(error)
                }
            })?;
        // Construct guard immediately after exclusive creation so Drop removes ONLY the file we
        // created if writing, daemon-reload, or effective-property validation fails.
        let guard = Self {
            dropin_path,
            dropin_dir,
            remove_dir_if_empty: !dropin_dir_existed,
        };
        file.write_all(dropin_body.as_bytes())?;
        file.flush()?;
        drop(file);

        CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_checked()?;

        // Require proven safe loaded properties after daemon-reload before stopping the legacy
        // unit. Fail closed if `systemctl show` reports unsafe properties or is unavailable
        // (Drop cleans up the temporary drop-in we created).
        match query_loaded_systemd_stop_settings() {
            LoadedSystemdStopState::Safe => Ok(Some(guard)),
            LoadedSystemdStopState::Unsafe {
                kill_mode,
                timeout_secs,
            } => Err(LifecycleError::Command(format!(
                "refusing to stop legacy systemd unit: effective properties after daemon-reload are KillMode={kill_mode:?} TimeoutStopUSec={timeout_secs:?}s (required mixed and >={SYSTEMD_TIMEOUT_STOP_SECS}s)"
            ))),
            LoadedSystemdStopState::Unavailable => Err(LifecycleError::Command(format!(
                "refusing to stop legacy systemd unit: could not verify safe-stop properties (KillMode=mixed, TimeoutStopUSec>={SYSTEMD_TIMEOUT_STOP_SECS}s) after daemon-reload"
            ))),
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for SystemdSafeStopGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.dropin_path);
        if self.remove_dir_if_empty {
            let _ = fs::remove_dir(&self.dropin_dir);
        }
        let _ = CommandSpec::new("systemctl", ["--user", "daemon-reload"]).run_capture();
    }
}

#[cfg(target_os = "linux")]
fn systemd_unit(binary: &Path, paths: &DaemonPaths) -> String {
    let service_path = service_execution_path(binary, ServicePathPlatform::Linux);
    systemd_unit_with_path(binary, paths, &service_path)
}

#[cfg(target_os = "linux")]
fn systemd_unit_with_path(binary: &Path, paths: &DaemonPaths, service_path: &str) -> String {
    let service_path = systemd_escape_environment(service_path);
    // KillMode=mixed sends SIGTERM only to the daemon main PID so headed child harnesses stay
    // alive while the daemon freezes/captures its startup-revive snapshot and drains commands,
    // while preserving systemd's final SIGKILL containment over the service cgroup after the
    // checked shutdown budget (30s command drain + 2s revive coordinator + 5s model reporting +
    // transport teardown / WAL checkpoint headroom = 60s).
    format!(
        "[Unit]\nDescription=Nexus daemon\n\n[Service]\nType=simple\nExecStart={} daemon run\nRestart=on-failure\nKillMode=mixed\nTimeoutStopSec={}s\nEnvironment=NEXUS_HOME={}\nEnvironment=\"PATH={}\"\nWorkingDirectory={}\n\n[Install]\nWantedBy=default.target\n",
        binary.display(),
        SYSTEMD_TIMEOUT_STOP_SECS,
        paths.home.display(),
        service_path,
        env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .display()
    )
}

fn systemd_escape_environment(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%")
}

/// Build the per-user macOS LaunchAgent property list.
#[doc(hidden)]
pub fn launchd_service_plist(binary: &Path, nexus_home: &Path, log_file: &Path) -> String {
    let service_path = service_execution_path(binary, ServicePathPlatform::Macos);
    launchd_service_plist_with_path(binary, nexus_home, log_file, &service_path)
}

fn launchd_service_plist_with_path(
    binary: &Path,
    nexus_home: &Path,
    log_file: &Path,
    service_path: &str,
) -> String {
    let binary = escape_xml_text(&binary.display().to_string());
    let nexus_home = escape_xml_text(&nexus_home.display().to_string());
    let log_file = escape_xml_text(&log_file.display().to_string());
    let service_path = escape_xml_text(service_path);
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array><string>{}</string><string>daemon</string><string>run</string></array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>NEXUS_HOME</key><string>{}</string>
    <key>PATH</key><string>{}</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
  <key>StandardOutPath</key><string>{}</string>
  <key>StandardErrorPath</key><string>{}</string>
</dict>
</plist>
"#,
        binary, nexus_home, service_path, log_file, log_file
    )
}

fn escape_xml_text(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn path_has_executable(bin: &str) -> bool {
    let Some(path) = env::var_os("PATH") else {
        return false;
    };
    env::split_paths(&path).any(|dir| {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return true;
        }
        #[cfg(windows)]
        {
            return dir.join(format!("{bin}.exe")).is_file();
        }
        #[allow(unreachable_code)]
        false
    })
}

fn current_uid_label() -> String {
    #[cfg(unix)]
    {
        unsafe { libc::geteuid().to_string() }
    }
    #[cfg(windows)]
    {
        env::var("USERNAME").unwrap_or_else(|_| "unknown".into())
    }
}

fn escape_json(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
#[path = "../../tests/unit/daemon_lifecycle.rs"]
mod daemon_lifecycle_contracts;
