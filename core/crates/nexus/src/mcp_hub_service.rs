//! Independent per-user background service lifecycle for `nexus-mcp-hub`.
//!
//! Security & continuity invariants (T-1109):
//! - Always binds a fixed non-zero loopback address (`127.0.0.1:4102` by default); port `0`
//!   and non-loopback addresses are rejected fail-closed so restarts never rotate the port and
//!   cut off live agents from their `nexus-bus` MCP tools.
//! - Outlives `nexus-daemon` restarts: the systemd user unit declares only `After=nexus-daemon.service`
//!   and NEVER `PartOf=`, `BindsTo=`, or `Requires=` on `nexus-daemon.service` or
//!   `nexus-gateway.service`.
//! - Service definitions are written atomically without following symlinks (`O_NOFOLLOW`).

use std::fs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::io::{Read, Write};
use std::net::SocketAddr;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use nexus_common::is_loopback_http_url;
use nexus_mcp_hub::DEFAULT_HUB_BIND;
use serde::{Deserialize, Serialize};

#[cfg(target_os = "macos")]
use crate::gateway_service;
use crate::{daemon::lifecycle, lifecycle_process};

pub const SYSTEMD_SERVICE: &str = "nexus-mcp-hub.service";
pub const LAUNCHD_LABEL: &str = "io.egregore.nexus.mcp-hub";
pub const WINDOWS_TASK_NAME: &str = "EgregoreNexusMcpHub";

const READY_TIMEOUT: Duration = Duration::from_secs(15);
const SERVICE_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const SERVICE_COMMAND_OUTPUT_LIMIT: usize = 64 * 1024;
#[cfg(any(target_os = "linux", target_os = "macos"))]
const MAX_DEFINITION_BYTES: usize = 64 * 1024;

/// Validate a service bind address: must be loopback and must have a fixed non-zero port.
pub fn validate_service_bind(raw: &str) -> Result<SocketAddr, String> {
    let trimmed = raw.trim();
    let addr: SocketAddr = trimmed
        .parse()
        .map_err(|err| format!("invalid MCP hub service --bind address '{trimmed}': {err}"))?;
    if !addr.ip().is_loopback() {
        return Err(format!(
            "MCP hub service must bind to a loopback address (got {addr}); remote callers enter through the Gateway border"
        ));
    }
    if addr.port() == 0 {
        return Err(format!(
            "MCP hub service requires a fixed non-zero port (got {addr}; use {DEFAULT_HUB_BIND} or another explicit loopback port)"
        ));
    }
    Ok(addr)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpHubServiceSpec {
    pub executable: PathBuf,
    pub home: PathBuf,
    pub bind: SocketAddr,
    pub path: String,
    pub no_playwright: bool,
    pub chrome_devtools: bool,
}

impl McpHubServiceSpec {
    pub fn validate(&self) -> Result<(), String> {
        if !self.bind.ip().is_loopback() || self.bind.port() == 0 {
            return Err(format!(
                "MCP hub service requires a fixed non-zero loopback bind (got {})",
                self.bind
            ));
        }
        let exe = self.executable.to_string_lossy();
        let home = self.home.to_string_lossy();
        if exe.trim().is_empty() || home.trim().is_empty() {
            return Err("MCP hub service executable and nexus_home must be non-empty".into());
        }
        if [exe.as_ref(), home.as_ref(), self.path.as_str()]
            .iter()
            .any(|s| s.contains(['\n', '\r', '\0']))
        {
            return Err("service paths/PATH must not contain control characters".into());
        }
        Ok(())
    }

    pub fn args(&self) -> Vec<String> {
        let mut args = vec![
            "mcp-hub".to_string(),
            "run".to_string(),
            "--nexus-home".to_string(),
            self.home.display().to_string(),
            "--bind".to_string(),
            self.bind.to_string(),
        ];
        if self.no_playwright {
            args.push("--no-playwright".to_string());
        }
        if self.chrome_devtools {
            args.push("--chrome-devtools".to_string());
        }
        args
    }
}

#[derive(Debug, Clone)]
pub struct McpHubServiceInstallOptions {
    pub bind: String,
    pub nexus_home: Option<PathBuf>,
    pub binary: Option<PathBuf>,
    pub no_playwright: bool,
    pub chrome_devtools: bool,
}

impl Default for McpHubServiceInstallOptions {
    fn default() -> Self {
        let bind = std::env::var("NEXUS_MCP_HUB_BIND")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_HUB_BIND.to_string());
        Self {
            bind,
            nexus_home: None,
            binary: None,
            no_playwright: false,
            chrome_devtools: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct McpHubServiceStatus {
    pub installed: bool,
    pub running: bool,
    pub ready: bool,
    pub pid: Option<u32>,
    pub bind_addr: Option<String>,
    pub mcp_url: Option<String>,
    pub broker_mode: Option<String>,
    pub definition_path: PathBuf,
    pub discovery_path: PathBuf,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubDiscoveryDoc {
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    bind_addr: Option<String>,
    #[serde(default)]
    mcp_url: Option<String>,
    #[serde(default)]
    broker_mode: Option<String>,
    #[serde(default)]
    ready: Option<bool>,
}

/// Service definition path on the current platform.
pub fn definition_path() -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        let base = std::env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(nexus_common::config::expand_tilde("~/.config")));
        return base.join("systemd").join("user").join(SYSTEMD_SERVICE);
    }
    #[cfg(target_os = "macos")]
    {
        return PathBuf::from(nexus_common::config::expand_tilde("~/Library/LaunchAgents"))
            .join(format!("{LAUNCHD_LABEL}.plist"));
    }
    #[cfg(target_os = "windows")]
    {
        return lifecycle::nexus_home().join("mcp-hub-task.ps1");
    }
    #[allow(unreachable_code)]
    lifecycle::nexus_home().join("mcp-hub.service")
}

/// Detect service registration only; not proof of current runtime health.
pub fn installed() -> bool {
    lifecycle::is_default_nexus_home(&lifecycle::nexus_home()) && definition_path().is_file()
}

/// Inspect current installation and runtime health for `nexus_home` (or default `$NEXUS_HOME`).
pub fn status(nexus_home: Option<&Path>) -> McpHubServiceStatus {
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(lifecycle::nexus_home);
    let discovery_path = home.join("mcp-hub").join("hub.json");
    let def_path = definition_path();
    let is_installed = lifecycle::is_default_nexus_home(&home) && def_path.is_file();

    let mut report = McpHubServiceStatus {
        installed: is_installed,
        running: false,
        ready: false,
        pid: None,
        bind_addr: None,
        mcp_url: None,
        broker_mode: None,
        definition_path: def_path,
        discovery_path: discovery_path.clone(),
    };

    let Ok(raw) = fs::read_to_string(&discovery_path) else {
        return report;
    };
    let Ok(doc) = serde_json::from_str::<HubDiscoveryDoc>(&raw) else {
        return report;
    };
    let pid_alive = doc.pid.is_some_and(lifecycle::process_alive);
    let url_ok = doc.mcp_url.as_deref().is_some_and(is_loopback_http_url);
    report.pid = doc.pid;
    report.bind_addr = doc.bind_addr;
    report.mcp_url = doc.mcp_url;
    report.broker_mode = doc.broker_mode;
    report.running = pid_alive;
    report.ready = pid_alive && url_ok && doc.ready == Some(true);
    report
}

/// Install and start an independent MCP Hub service bound to a fixed loopback port.
pub async fn install(opts: McpHubServiceInstallOptions) -> Result<McpHubServiceStatus, String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    let home = opts.nexus_home.unwrap_or_else(lifecycle::nexus_home);
    lifecycle::ensure_default_nexus_home_for_service(&home, "install")
        .map_err(|e| e.to_string())?;
    let bind = validate_service_bind(&opts.bind)?;
    let executable = match opts.binary {
        Some(path) => path,
        None => std::env::current_exe()
            .map_err(|e| format!("failed to resolve nexus binary path: {e}"))?,
    };
    if !executable.is_file() {
        return Err(format!(
            "MCP hub service binary does not exist or is not a file: {}",
            executable.display()
        ));
    }
    let spec = McpHubServiceSpec {
        executable,
        home: home.clone(),
        bind,
        path: std::env::var("PATH").unwrap_or_default(),
        no_playwright: opts.no_playwright,
        chrome_devtools: opts.chrome_devtools,
    };
    spec.validate()?;

    let def_path = definition_path();
    let parent = def_path
        .parent()
        .ok_or("MCP hub service definition has no parent directory")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    fs::create_dir_all(&spec.home).map_err(|e| e.to_string())?;

    let previous_pid = status(Some(&home)).pid;
    write_and_start(&spec, &def_path)?;
    wait_ready(&home, Some(bind), previous_pid, READY_TIMEOUT).await
}

/// Stop, disable, and remove the installed MCP Hub service.
pub fn uninstall() -> Result<(), String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    lifecycle::ensure_default_nexus_home_for_service(&lifecycle::nexus_home(), "uninstall")
        .map_err(|e| e.to_string())?;
    let def_path = definition_path();
    #[cfg(target_os = "linux")]
    {
        let _ = run_cmd("systemctl", &["--user", "stop", SYSTEMD_SERVICE]);
        let _ = run_cmd("systemctl", &["--user", "disable", SYSTEMD_SERVICE]);
        if def_path.exists() {
            fs::remove_file(&def_path).map_err(|e| e.to_string())?;
        }
        run_cmd("systemctl", &["--user", "daemon-reload"])?;
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        let domain = format!("gui/{}/{}", unsafe { libc::geteuid() }, LAUNCHD_LABEL);
        let _ = gateway_service::launchd_stop_with(&domain, gateway_service::launchd_command);
        if def_path.exists() {
            fs::remove_file(&def_path).map_err(|e| e.to_string())?;
        }
        return Ok(());
    }
    #[cfg(target_os = "windows")]
    {
        let _ = run_cmd("schtasks.exe", &["/Delete", "/TN", WINDOWS_TASK_NAME, "/F"]);
        if def_path.exists() {
            fs::remove_file(&def_path).map_err(|e| e.to_string())?;
        }
        return Ok(());
    }
    #[allow(unreachable_code)]
    Err("MCP hub background services are unsupported on this platform".into())
}

/// Start the registered MCP Hub service.
pub async fn start(nexus_home: Option<&Path>) -> Result<McpHubServiceStatus, String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(lifecycle::nexus_home);
    lifecycle::ensure_default_nexus_home_for_service(&home, "start")
        .map_err(|e| e.to_string())?;
    if !installed() {
        return Err("MCP hub service is not installed; run `nexus mcp-hub install` first".into());
    }
    start_registered_unit(false)?;
    wait_ready(&home, None, None, READY_TIMEOUT).await
}

/// Stop the registered MCP Hub service without removing its definition.
pub fn stop() -> Result<(), String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    lifecycle::ensure_default_nexus_home_for_service(&lifecycle::nexus_home(), "stop")
        .map_err(|e| e.to_string())?;
    if !installed() {
        return Err("MCP hub service is not installed".into());
    }
    stop_registered_unit()
}

/// Restart the registered MCP Hub service on its saved fixed loopback port.
pub async fn restart(nexus_home: Option<&Path>) -> Result<McpHubServiceStatus, String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(lifecycle::nexus_home);
    lifecycle::ensure_default_nexus_home_for_service(&home, "restart")
        .map_err(|e| e.to_string())?;
    if !installed() {
        return Err("MCP hub service is not installed; run `nexus mcp-hub install` first".into());
    }
    let previous_pid = status(Some(&home)).pid;
    start_registered_unit(true)?;
    wait_ready(&home, None, previous_pid, READY_TIMEOUT).await
}

async fn wait_ready(
    home: &Path,
    expected_bind: Option<SocketAddr>,
    previous_pid: Option<u32>,
    timeout: Duration,
) -> Result<McpHubServiceStatus, String> {
    let deadline = Instant::now() + timeout;
    let expected_bind_str = expected_bind.map(|b| b.to_string());
    while Instant::now() < deadline {
        let st = status(Some(home));
        let bind_matches = expected_bind_str
            .as_deref()
            .is_none_or(|exp| st.bind_addr.as_deref() == Some(exp));
        let pid_rotated = previous_pid.is_none_or(|old| st.pid.is_some_and(|cur| cur != old));
        if st.ready && bind_matches && pid_rotated {
            return Ok(st);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!(
        "MCP hub service did not become ready within {}s (discovery: {})",
        timeout.as_secs(),
        home.join("mcp-hub").join("hub.json").display()
    ))
}

fn write_and_start(spec: &McpHubServiceSpec, def_path: &Path) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let content = systemd_unit(spec);
        replace_definition(def_path, content.as_bytes())?;
        run_cmd("systemctl", &["--user", "daemon-reload"])?;
        run_cmd("systemctl", &["--user", "enable", SYSTEMD_SERVICE])?;
        run_cmd("systemctl", &["--user", "restart", SYSTEMD_SERVICE])?;
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        let content = launchd_plist(spec);
        replace_definition(def_path, content.as_bytes())?;
        let domain = format!("gui/{}", unsafe { libc::geteuid() });
        let target = format!("{domain}/{LAUNCHD_LABEL}");
        let _ = gateway_service::launchd_stop_with(&target, gateway_service::launchd_command);
        return gateway_service::launchd_start_with(
            &domain,
            LAUNCHD_LABEL,
            &def_path.display().to_string(),
            false,
            gateway_service::launchd_command,
        );
    }
    #[cfg(target_os = "windows")]
    {
        fs::write(def_path, windows_runner(spec)).map_err(|e| e.to_string())?;
        run_cmd(
            "powershell.exe",
            &[
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                &windows_registration(spec),
            ],
        )?;
        run_cmd("schtasks.exe", &["/Run", "/TN", WINDOWS_TASK_NAME])?;
        return Ok(());
    }
    #[allow(unreachable_code)]
    Err("MCP hub background services are unsupported on this platform".into())
}

fn start_registered_unit(restart: bool) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let verb = if restart { "restart" } else { "start" };
        return run_cmd("systemctl", &["--user", verb, SYSTEMD_SERVICE]);
    }
    #[cfg(target_os = "macos")]
    {
        let domain = format!("gui/{}", unsafe { libc::geteuid() });
        let def_path = definition_path();
        return gateway_service::launchd_start_with(
            &domain,
            LAUNCHD_LABEL,
            &def_path.display().to_string(),
            restart,
            gateway_service::launchd_command,
        );
    }
    #[cfg(target_os = "windows")]
    {
        if restart {
            let _ = stop_registered_unit();
        }
        return run_cmd("schtasks.exe", &["/Run", "/TN", WINDOWS_TASK_NAME]);
    }
    #[allow(unreachable_code)]
    Err("MCP hub background services are unsupported on this platform".into())
}

fn stop_registered_unit() -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        return run_cmd("systemctl", &["--user", "stop", SYSTEMD_SERVICE]);
    }
    #[cfg(target_os = "macos")]
    {
        let target = format!("gui/{}/{}", unsafe { libc::geteuid() }, LAUNCHD_LABEL);
        return gateway_service::launchd_stop_with(&target, gateway_service::launchd_command);
    }
    #[cfg(target_os = "windows")]
    {
        return run_cmd(
            "powershell.exe",
            &[
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                &format!(
                    "$ErrorActionPreference='Stop'; $t=Get-ScheduledTask -TaskName '{WINDOWS_TASK_NAME}'; if ($t.State -eq 'Running') {{ Stop-ScheduledTask -InputObject $t }}"
                ),
            ],
        );
    }
    #[allow(unreachable_code)]
    Err("MCP hub background services are unsupported on this platform".into())
}

pub(crate) fn run_cmd(program: &str, args: &[&str]) -> Result<(), String> {
    let mut cmd = Command::new(program);
    cmd.args(args);
    let output = lifecycle_process::run_bounded(
        &mut cmd,
        "mcp-hub service command",
        SERVICE_COMMAND_TIMEOUT,
        SERVICE_COMMAND_OUTPUT_LIMIT,
    )
    .map_err(|err| format!("{program} {} failed: {err}", args.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(format!(
            "{program} {} exited with {}: {}",
            args.join(" "),
            output.status,
            detail
        ));
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct DefinitionSnapshot {
    bytes: Vec<u8>,
    metadata: fs::Metadata,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn read_definition(path: &Path) -> Result<Option<DefinitionSnapshot>, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    if !metadata.is_file() || metadata.len() > MAX_DEFINITION_BYTES as u64 {
        return Err("MCP hub service definition must be a bounded regular non-symlink file".into());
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
        return Err("MCP hub service definition changed during validation".into());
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
        return Err("MCP hub service definition changed during validation".into());
    }
    Ok(Some(DefinitionSnapshot {
        bytes,
        metadata: opened,
    }))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn replace_definition(path: &Path, contents: &[u8]) -> Result<(), String> {
    if contents.len() > MAX_DEFINITION_BYTES {
        return Err("MCP hub service definition exceeds its byte limit".into());
    }
    let original = read_definition(path)?;
    let parent = path
        .parent()
        .ok_or("MCP hub service definition has no parent")?;
    let parent_directory = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(parent)
        .map_err(|error| error.to_string())?;
    let staged = parent.join(format!(".nexus-mcp-hub-{}.tmp", uuid::Uuid::new_v4()));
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
            return Err("MCP hub service definition changed before replacement".into());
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
            return Err("MCP hub service definition directory changed before replacement".into());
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

/// Render the Linux user-systemd unit for `nexus-mcp-hub.service`.
///
/// Deliberately omits `PartOf=`, `BindsTo=`, and `Requires=` so restarting `nexus-daemon.service`
/// never stops or restarts the MCP Hub and running agents keep their live MCP connections.
pub fn systemd_unit(spec: &McpHubServiceSpec) -> String {
    let command = std::iter::once(spec.executable.display().to_string())
        .chain(spec.args())
        .map(|v| systemd_quote(&v).replace('$', "$$"))
        .collect::<Vec<_>>()
        .join(" ");
    let log = systemd_quote(&format!(
        "append:{}",
        spec.home.join("mcp-hub.log").display()
    ));
    let home_env = systemd_quote(&format!("NEXUS_HOME={}", spec.home.display()));
    let path_env = systemd_quote(&format!("PATH={}", spec.path));
    format!(
        "[Unit]\nDescription=Egregore Nexus MCP Hub (loopback)\nAfter=nexus-daemon.service\n\n[Service]\nType=simple\nExecStart={command}\nEnvironment={home_env}\nEnvironment={path_env}\nRestart=on-failure\nRestartSec=2\nUMask=0077\nStandardOutput={log}\nStandardError={log}\n\n[Install]\nWantedBy=default.target\n"
    )
}

/// Render the macOS launchd user agent plist for `io.egregore.nexus.mcp-hub`.
pub fn launchd_plist(spec: &McpHubServiceSpec) -> String {
    let command = std::iter::once(spec.executable.display().to_string())
        .chain(spec.args())
        .map(|v| format!("<string>{}</string>", xml_escape(&v)))
        .collect::<String>();
    let log = xml_escape(&spec.home.join("mcp-hub.log").display().to_string());
    let home = xml_escape(&spec.home.display().to_string());
    let path = xml_escape(&spec.path);
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>{LAUNCHD_LABEL}</string>\n<key>ProgramArguments</key><array>{command}</array>\n<key>EnvironmentVariables</key><dict><key>NEXUS_HOME</key><string>{home}</string><key>PATH</key><string>{path}</string></dict>\n<key>Umask</key><integer>63</integer>\n<key>RunAtLoad</key><true/>\n<key>KeepAlive</key><true/>\n<key>StandardOutPath</key><string>{log}</string>\n<key>StandardErrorPath</key><string>{log}</string>\n</dict></plist>\n"
    )
}

/// Render the Windows PowerShell runner script for the independent MCP Hub task.
pub fn windows_runner(spec: &McpHubServiceSpec) -> String {
    let args = spec
        .args()
        .iter()
        .map(|arg| ps_literal(arg))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "$env:NEXUS_HOME={}\n$env:PATH={}\n& {} {args} >> {} 2>&1\nexit $LASTEXITCODE\n",
        ps_literal(&spec.home.display().to_string()),
        ps_literal(&spec.path),
        ps_literal(&spec.executable.display().to_string()),
        ps_literal(&spec.home.join("mcp-hub.log").display().to_string())
    )
}

/// Render the Windows Scheduled Task registration script for `EgregoreNexusMcpHub`.
pub fn windows_registration(spec: &McpHubServiceSpec) -> String {
    let runner = spec.home.join("mcp-hub-task.ps1");
    let args = format!(
        "-NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"",
        runner.display()
    );
    format!(
        "$ErrorActionPreference='Stop'; $a=New-ScheduledTaskAction -Execute 'powershell.exe' -Argument {}; $t=New-ScheduledTaskTrigger -AtLogOn; $s=New-ScheduledTaskSettingsSet -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero); $p=New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited; Register-ScheduledTask -TaskName '{WINDOWS_TASK_NAME}' -Action $a -Trigger $t -Settings $s -Principal $p -Force | Out-Null",
        ps_literal(&args)
    )
}

pub(crate) fn systemd_quote(value: &str) -> String {
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
    )
}

pub(crate) fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn ps_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
