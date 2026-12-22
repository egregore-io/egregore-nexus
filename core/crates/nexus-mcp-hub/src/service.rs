//! Independent per-user background service lifecycle for the standalone `nexus-mcp-hub` plugin
//! binary (T-1109 / T-1923 Slice 1).
//!
//! Security & continuity invariants:
//! - Always binds a fixed non-zero loopback address (`127.0.0.1:4102` by default); port `0`
//!   and non-loopback addresses are rejected fail-closed so restarts never rotate the port and
//!   cut off live agents from their `nexus-bus` MCP tools.
//! - Outlives `nexus-daemon` restarts: the systemd user unit declares only `After=nexus-daemon.service`
//!   and NEVER `PartOf=`, `BindsTo=`, or `Requires=` on `nexus-daemon.service` or
//!   `nexus-gateway.service`.
//! - Service definitions are written atomically without following symlinks (`O_NOFOLLOW`).

use std::fs;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::io::Write;
use std::net::SocketAddr;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::DEFAULT_HUB_BIND;

pub const SYSTEMD_SERVICE: &str = "nexus-mcp-hub.service";
pub const LAUNCHD_LABEL: &str = "io.egregore.nexus.mcp-hub";
pub const WINDOWS_TASK_NAME: &str = "EgregoreNexusMcpHub";

const READY_TIMEOUT: Duration = Duration::from_secs(15);

/// Resolve the default `$NEXUS_HOME` (`NEXUS_HOME` env or `~/.nexus`).
pub fn default_nexus_home() -> PathBuf {
    if let Ok(raw) = std::env::var("NEXUS_HOME") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    home_dir().join(".nexus")
}

/// Resolve the Hub's default state directory (`<nexus_home>/mcp-hub`).
pub fn default_state_dir(nexus_home: &Path) -> PathBuf {
    nexus_home.join("mcp-hub")
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn is_default_nexus_home(home: &Path) -> bool {
    let default_home = home_dir().join(".nexus");
    let a = fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    let b = fs::canonicalize(&default_home).unwrap_or(default_home);
    a == b
}

fn process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        if raw_pid <= 0 {
            return false;
        }
        // SAFETY: signal 0 checks process existence without delivering a signal.
        let rc = unsafe { libc::kill(raw_pid, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
        const STILL_ACTIVE: u32 = 259;

        #[link(name = "kernel32")]
        extern "system" {
            fn OpenProcess(
                dw_desired_access: u32,
                b_inherit_handle: i32,
                dw_process_id: u32,
            ) -> *mut std::ffi::c_void;
            fn GetExitCodeProcess(
                h_process: *mut std::ffi::c_void,
                lp_exit_code: *mut u32,
            ) -> i32;
            fn CloseHandle(h_object: *mut std::ffi::c_void) -> i32;
        }

        // SAFETY: Query-only OpenProcess handle checked for null and closed once.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            // Mirror Unix EPERM: ERROR_ACCESS_DENIED (5) means a live elevated/other-user PID.
            return std::io::Error::last_os_error().raw_os_error() == Some(5);
        }
        let mut exit_code: u32 = 0;
        let queried = unsafe { GetExitCodeProcess(handle, &mut exit_code) } != 0;
        unsafe {
            CloseHandle(handle);
        }
        queried && exit_code == STILL_ACTIVE
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

fn is_loopback_http_url(url: &str) -> bool {
    if url.is_empty() || url.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    let (host, port_part) = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((ipv6, after)) = bracketed.split_once(']') else {
            return false;
        };
        if ipv6 != "::1" {
            return false;
        }
        if after.is_empty() {
            (ipv6, None)
        } else if let Some(p) = after.strip_prefix(':') {
            (ipv6, Some(p))
        } else {
            return false;
        }
    } else if let Some((h, p)) = authority.split_once(':') {
        (h, Some(p))
    } else {
        (authority, None)
    };
    matches!(host, "127.0.0.1" | "localhost" | "::1")
        && match port_part {
            None => true,
            Some(p) => !p.is_empty() && p.parse::<u16>().is_ok_and(|port| port > 0),
        }
}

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

    /// CLI arguments passed to the standalone `nexus-mcp-hub` plugin binary.
    pub fn args(&self) -> Vec<String> {
        let mut args = vec![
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
            .unwrap_or_else(|| home_dir().join(".config"));
        return base.join("systemd").join("user").join(SYSTEMD_SERVICE);
    }
    #[cfg(target_os = "macos")]
    {
        return home_dir()
            .join("Library")
            .join("LaunchAgents")
            .join(format!("{LAUNCHD_LABEL}.plist"));
    }
    #[cfg(target_os = "windows")]
    {
        return default_nexus_home().join("mcp-hub-task.ps1");
    }
    #[allow(unreachable_code)]
    default_nexus_home().join("mcp-hub.service")
}

/// Detect service registration only; not proof of current runtime health.
pub fn installed() -> bool {
    is_default_nexus_home(&default_nexus_home()) && definition_path().is_file()
}

/// Inspect current installation and runtime health for `nexus_home` (or default `$NEXUS_HOME`).
pub fn status(nexus_home: Option<&Path>) -> McpHubServiceStatus {
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(default_nexus_home);
    let discovery_path = default_state_dir(&home).join("hub.json");
    let def_path = definition_path();
    let is_installed = is_default_nexus_home(&home) && def_path.is_file();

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
    let pid_alive = doc.pid.is_some_and(process_alive);
    let url_ok = doc.mcp_url.as_deref().is_some_and(is_loopback_http_url);
    report.pid = doc.pid;
    report.bind_addr = doc.bind_addr;
    report.mcp_url = doc.mcp_url;
    report.broker_mode = doc.broker_mode;
    report.running = pid_alive;
    report.ready = pid_alive && url_ok && doc.ready == Some(true);
    report
}

/// Render the Linux user-systemd unit for `nexus-mcp-hub.service`.
///
/// Strictly uses `After=nexus-daemon.service` and NEVER `PartOf=`, `BindsTo=`, or `Requires=`,
/// so `nexus-daemon` restarts never bounce `nexus-mcp-hub`.
pub fn render_systemd_unit(spec: &McpHubServiceSpec) -> String {
    let mut exec_parts = vec![systemd_quote(&spec.executable.display().to_string())];
    for arg in spec.args() {
        exec_parts.push(systemd_quote(&arg));
    }
    let exec_start = exec_parts.join(" ");
    let home_env = systemd_quote(&format!("NEXUS_HOME={}", spec.home.display()));
    let path_env = systemd_quote(&format!("PATH={}", spec.path));
    format!(
        "[Unit]\n\
         Description=Egregore Nexus MCP Hub (independent per-machine tool broker)\n\
         After=nexus-daemon.service\n\
         \n\
         [Service]\n\
         Type=simple\n\
         Environment={home_env}\n\
         Environment={path_env}\n\
         ExecStart={exec_start}\n\
         Restart=on-failure\n\
         RestartSec=2\n\
         MemoryMax=1G\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    )
}

/// Render the macOS launchd user agent plist for `io.egregore.nexus.mcp-hub`.
pub fn render_launchd_plist(spec: &McpHubServiceSpec) -> String {
    let mut program_args = vec![format!(
        "    <string>{}</string>",
        xml_escape(&spec.executable.display().to_string())
    )];
    for arg in spec.args() {
        program_args.push(format!("    <string>{}</string>", xml_escape(&arg)));
    }
    let log = xml_escape(&spec.home.join("mcp-hub").join("hub.log").display().to_string());
    let home = xml_escape(&spec.home.display().to_string());
    let path = xml_escape(&spec.path);
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n\
         <dict>\n\
           <key>Label</key>\n\
           <string>{LAUNCHD_LABEL}</string>\n\
           <key>ProgramArguments</key>\n\
           <array>\n\
         {}\n\
           </array>\n\
           <key>EnvironmentVariables</key>\n\
           <dict>\n\
             <key>NEXUS_HOME</key>\n\
             <string>{home}</string>\n\
             <key>PATH</key>\n\
             <string>{path}</string>\n\
           </dict>\n\
           <key>RunAtLoad</key>\n\
           <true/>\n\
           <key>KeepAlive</key>\n\
           <true/>\n\
           <key>StandardOutPath</key>\n\
           <string>{log}</string>\n\
           <key>StandardErrorPath</key>\n\
           <string>{log}</string>\n\
         </dict>\n\
         </plist>\n",
        program_args.join("\n")
    )
}

pub fn systemd_quote(val: &str) -> String {
    let escaped = val
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%");
    format!("\"{escaped}\"")
}

pub fn xml_escape(val: &str) -> String {
    val.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn replace_definition(dest: &Path, content: &[u8]) -> Result<(), String> {
    let parent = dest
        .parent()
        .ok_or_else(|| format!("invalid service path {}", dest.display()))?;
    fs::create_dir_all(parent)
        .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    if let Ok(meta) = fs::symlink_metadata(dest) {
        if meta.file_type().is_symlink() {
            return Err(format!(
                "refusing to overwrite symlink service definition {}",
                dest.display()
            ));
        }
    }
    let tmp = dest.with_extension(format!("tmp.{}", uuid::Uuid::new_v4().simple()));
    let mut opts = fs::OpenOptions::new();
    opts.write(true)
        .create_new(true)
        .mode(0o644)
        .custom_flags(libc::O_NOFOLLOW);
    let mut file = opts
        .open(&tmp)
        .map_err(|e| format!("failed to open temp service file {}: {e}", tmp.display()))?;
    if let Err(err) = file
        .write_all(content)
        .and_then(|_| file.sync_all())
        .and_then(|_| file.set_permissions(fs::Permissions::from_mode(0o644)))
    {
        let _ = fs::remove_file(&tmp);
        return Err(format!("failed writing service file {}: {err}", tmp.display()));
    }
    if let Err(err) = fs::rename(&tmp, dest) {
        let _ = fs::remove_file(&tmp);
        return Err(format!(
            "failed replacing service definition {}: {err}",
            dest.display()
        ));
    }
    Ok(())
}

fn run_cmd(program: &str, args: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|e| format!("failed executing {program}: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "{program} {} failed ({}): {}",
            args.join(" "),
            output.status,
            stderr.trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

async fn wait_until_ready(home: &Path) -> Result<McpHubServiceStatus, String> {
    let start = Instant::now();
    while start.elapsed() < READY_TIMEOUT {
        let st = status(Some(home));
        if st.ready {
            return Ok(st);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(format!(
        "MCP hub service did not become ready within {}s",
        READY_TIMEOUT.as_secs()
    ))
}

/// Install and start an independent MCP Hub service bound to a fixed loopback port.
pub async fn install(opts: McpHubServiceInstallOptions) -> Result<McpHubServiceStatus, String> {
    let home = opts.nexus_home.unwrap_or_else(default_nexus_home);
    if !is_default_nexus_home(&home) {
        return Err(format!(
            "refusing to install system service for non-default NEXUS_HOME '{}'",
            home.display()
        ));
    }
    let bind = validate_service_bind(&opts.bind)?;
    let executable = match opts.binary {
        Some(path) => path,
        None => std::env::current_exe()
            .map_err(|e| format!("failed to resolve nexus-mcp-hub binary path: {e}"))?,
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
    #[cfg(target_os = "linux")]
    {
        let content = render_systemd_unit(&spec);
        replace_definition(&def_path, content.as_bytes())?;
        run_cmd("systemctl", &["--user", "daemon-reload"])?;
        run_cmd("systemctl", &["--user", "enable", SYSTEMD_SERVICE])?;
        run_cmd("systemctl", &["--user", "restart", SYSTEMD_SERVICE])?;
    }
    #[cfg(target_os = "macos")]
    {
        let content = render_launchd_plist(&spec);
        replace_definition(&def_path, content.as_bytes())?;
        let def_str = def_path.to_string_lossy().to_string();
        let _ = run_cmd("launchctl", &["unload", "-w", &def_str]);
        run_cmd("launchctl", &["load", "-w", &def_str])?;
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        return Err("MCP hub service install is not yet supported on this platform".into());
    }

    wait_until_ready(&home).await
}

pub fn uninstall() -> Result<(), String> {
    let def_path = definition_path();
    #[cfg(target_os = "linux")]
    {
        let _ = run_cmd("systemctl", &["--user", "stop", SYSTEMD_SERVICE]);
        let _ = run_cmd("systemctl", &["--user", "disable", SYSTEMD_SERVICE]);
        if def_path.exists() {
            fs::remove_file(&def_path)
                .map_err(|e| format!("failed removing {}: {e}", def_path.display()))?;
        }
        let _ = run_cmd("systemctl", &["--user", "daemon-reload"]);
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        let def_str = def_path.to_string_lossy().to_string();
        let _ = run_cmd("launchctl", &["unload", "-w", &def_str]);
        if def_path.exists() {
            fs::remove_file(&def_path)
                .map_err(|e| format!("failed removing {}: {e}", def_path.display()))?;
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = def_path;
        Err("MCP hub service uninstall is not yet supported on this platform".into())
    }
}

pub async fn start(nexus_home: Option<&Path>) -> Result<McpHubServiceStatus, String> {
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(default_nexus_home);
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "start", SYSTEMD_SERVICE])?;
    }
    #[cfg(target_os = "macos")]
    {
        run_cmd("launchctl", &["start", LAUNCHD_LABEL])?;
    }
    wait_until_ready(&home).await
}

pub async fn restart(nexus_home: Option<&Path>) -> Result<McpHubServiceStatus, String> {
    let home = nexus_home
        .map(Path::to_path_buf)
        .unwrap_or_else(default_nexus_home);
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "restart", SYSTEMD_SERVICE])?;
    }
    #[cfg(target_os = "macos")]
    {
        let _ = run_cmd("launchctl", &["stop", LAUNCHD_LABEL]);
        run_cmd("launchctl", &["start", LAUNCHD_LABEL])?;
    }
    wait_until_ready(&home).await
}

pub fn stop() -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "stop", SYSTEMD_SERVICE])?;
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        run_cmd("launchctl", &["stop", LAUNCHD_LABEL])?;
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        Err("MCP hub service stop is not yet supported on this platform".into())
    }
}
