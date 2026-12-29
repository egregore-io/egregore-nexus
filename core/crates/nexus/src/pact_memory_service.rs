//! Independent per-user background service lifecycle for `pact-memory-mcp`.
//!
//! Continuity & resource invariants (T-1702, T-1678, D-110):
//! - Starts after `nexus-mcp-hub.service` (`After=nexus-mcp-hub.service`,
//!   `Wants=nexus-mcp-hub.service`) and deliberately omits `PartOf=`, `BindsTo=`,
//!   and `Requires=` so restarting `nexus-daemon.service` never disrupts memory
//!   retrieval and there is no systemd ordering cycle.
//! - Enforces D-110 + T-1678 resource and thread caps (`Nice=15`, `CPUQuota=50%`,
//!   `MemoryHigh=896M`, `MemoryMax=1024M`, single-threaded ORT/Rayon/OMP, idle
//!   embedder unload).
//! - Deliberately omits `HF_HUB_OFFLINE=1` so first run can bootstrap/download
//!   `BAAI/bge-small-en-v1.5` into `~/.cache/pact-vector-search/models`; once
//!   cached, `pact-memory-mcp` loads strictly from local cache without network.
//! - Service definitions are written atomically without following symlinks (`O_NOFOLLOW`).

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::daemon::lifecycle;
#[cfg(target_os = "macos")]
use crate::gateway_service;

pub const SYSTEMD_SERVICE: &str = "nexus-pact-memory-mcp.service";
pub const LAUNCHD_LABEL: &str = "io.egregore.nexus.pact-memory-mcp";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PactMemoryServiceSpec {
    pub executable: PathBuf,
    pub home: PathBuf,
    pub path: String,
}

impl PactMemoryServiceSpec {
    pub fn validate(&self) -> Result<(), String> {
        let exe = self.executable.to_string_lossy();
        let home = self.home.to_string_lossy();
        if exe.trim().is_empty() || home.trim().is_empty() {
            return Err("PACT memory service executable and nexus_home must be non-empty".into());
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
        vec![
            "--nexus-home".to_string(),
            self.home.display().to_string(),
            "serve".to_string(),
        ]
    }
}

#[derive(Debug, Clone, Default)]
pub struct PactMemoryServiceInstallOptions {
    pub nexus_home: Option<PathBuf>,
    pub binary: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PactMemoryServiceStatus {
    pub installed: bool,
    pub binary_path: Option<PathBuf>,
    pub definition_path: PathBuf,
}

/// Locate the `pact-memory-mcp` binary on this host.
///
/// Search order:
/// 1. `NEXUS_PACT_MEMORY_BINARY` env override (if set and an existing file)
/// 2. Sibling of the `nexus` executable (release/bundled runtime layout)
/// 3. `~/.local/bin/pact-memory-mcp`
/// 4. `PATH` lookup
pub fn resolve_binary(nexus_binary: Option<&Path>) -> Option<PathBuf> {
    if let Ok(raw) = std::env::var("NEXUS_PACT_MEMORY_BINARY") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let candidate = PathBuf::from(trimmed);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }

    let bin_name = if cfg!(windows) {
        "pact-memory-mcp.exe"
    } else {
        "pact-memory-mcp"
    };

    if let Some(dir) = nexus_binary.and_then(Path::parent) {
        let sibling = dir.join(bin_name);
        if sibling.is_file() {
            return Some(sibling);
        }
    }

    if let Ok(cur_exe) = std::env::current_exe() {
        if let Some(dir) = cur_exe.parent() {
            let sibling = dir.join(bin_name);
            if sibling.is_file() {
                return Some(sibling);
            }
        }
    }

    let local_bin =
        PathBuf::from(nexus_common::config::expand_tilde("~/.local/bin")).join(bin_name);
    if local_bin.is_file() {
        return Some(local_bin);
    }

    if let Some(path_os) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_os) {
            let candidate = dir.join(bin_name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }

    None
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
    #[allow(unreachable_code)]
    lifecycle::nexus_home().join("pact-memory-mcp.service")
}

/// Detect service registration only; not proof of current runtime health.
pub fn installed() -> bool {
    installed_for_home(&lifecycle::nexus_home())
}

/// Detect legacy service registration scoped to `home` (false for isolated/non-default homes).
pub fn installed_for_home(home: &Path) -> bool {
    lifecycle::is_default_nexus_home(home) && definition_path().is_file()
}

/// Conditionally retire the legacy `nexus-pact-memory-mcp.service` once an enabled & migrated
/// `memory__` `mcp.tools` plugin supersedes it (T-1923 Slice 2).
///
/// - For non-default / isolated `NEXUS_HOME` directories, returns `Ok(false)` without touching
///   host systemd/launchd units.
/// - When no legacy service unit is registered, returns `Ok(false)`.
/// - When the legacy unit IS registered, stops it strictly (failing closed if stopping an active
///   unit fails rather than silently leaving two memory providers running), disables it, removes
///   the unit definition, reloads systemd, and returns `Ok(true)`.
pub fn retire_for_home(home: &Path) -> Result<bool, String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    if !lifecycle::is_default_nexus_home(home) {
        return Ok(false);
    }
    let def_path = definition_path();
    if !def_path.is_file() {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    {
        // Stop strictly: if the unit is currently active or stopping returns an unexpected
        // systemd error (other than "not loaded"), propagate so callers roll back instead of
        // risking two live memory providers.
        if let Err(stop_err) = run_cmd("systemctl", &["--user", "stop", SYSTEMD_SERVICE]) {
            let active_now =
                run_cmd("systemctl", &["--user", "is-active", SYSTEMD_SERVICE]).is_ok();
            let lower = stop_err.to_ascii_lowercase();
            let benign_not_loaded = !active_now
                && (lower.contains("not loaded") || lower.contains("could not be found"));
            if !benign_not_loaded {
                return Err(format!("failed stopping {SYSTEMD_SERVICE}: {stop_err}"));
            }
        }
        let _ = run_cmd("systemctl", &["--user", "disable", SYSTEMD_SERVICE]);
        if def_path.exists() {
            fs::remove_file(&def_path).map_err(|e| e.to_string())?;
        }
        run_cmd("systemctl", &["--user", "daemon-reload"])?;
        return Ok(true);
    }
    #[cfg(target_os = "macos")]
    {
        let domain = format!("gui/{}/{}", unsafe { libc::geteuid() }, LAUNCHD_LABEL);
        let _ = gateway_service::launchd_stop_with(&domain, gateway_service::launchd_command);
        if def_path.exists() {
            fs::remove_file(&def_path).map_err(|e| e.to_string())?;
        }
        return Ok(true);
    }
    #[allow(unreachable_code)]
    Err("PACT memory background services are unsupported on this platform".into())
}

/// Install, enable, and start the `pact-memory-mcp` user service.
pub async fn install(
    opts: PactMemoryServiceInstallOptions,
) -> Result<PactMemoryServiceStatus, String> {
    lifecycle::ensure_operator_supervision().map_err(|e| e.to_string())?;
    let home = opts.nexus_home.unwrap_or_else(lifecycle::nexus_home);
    lifecycle::ensure_default_nexus_home_for_service(&home, "install")
        .map_err(|e| e.to_string())?;
    let executable = match opts.binary {
        Some(path) => path,
        None => resolve_binary(None).ok_or_else(|| {
            "pact-memory-mcp binary not found (checked sibling dir, ~/.local/bin, and PATH)"
                .to_string()
        })?,
    };
    if !executable.is_file() {
        return Err(format!(
            "pact-memory-mcp binary does not exist or is not a file: {}",
            executable.display()
        ));
    }

    let spec = PactMemoryServiceSpec {
        executable: executable.clone(),
        home: home.clone(),
        path: std::env::var("PATH").unwrap_or_default(),
    };
    spec.validate()?;

    let def_path = definition_path();
    let parent = def_path
        .parent()
        .ok_or("PACT memory service definition has no parent directory")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    fs::create_dir_all(&spec.home).map_err(|e| e.to_string())?;

    write_and_start(&spec, &def_path)?;

    Ok(PactMemoryServiceStatus {
        installed: true,
        binary_path: Some(executable),
        definition_path: def_path,
    })
}

/// Stop, disable, and remove the installed `pact-memory-mcp` user service.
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
    #[allow(unreachable_code)]
    Err("PACT memory background services are unsupported on this platform".into())
}

fn write_and_start(spec: &PactMemoryServiceSpec, def_path: &Path) -> Result<(), String> {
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
    #[allow(unreachable_code)]
    Err("PACT memory background services are unsupported on this platform".into())
}

/// Render the Linux user-systemd unit for `nexus-pact-memory-mcp.service`.
pub fn systemd_unit(spec: &PactMemoryServiceSpec) -> String {
    let command = std::iter::once(spec.executable.display().to_string())
        .chain(spec.args())
        .map(|v| systemd_quote(&v).replace('$', "$$"))
        .collect::<Vec<_>>()
        .join(" ");
    let log = systemd_quote(&format!(
        "append:{}",
        spec.home.join("pact-memory-mcp.log").display()
    ));
    let home_env = systemd_quote(&format!("NEXUS_HOME={}", spec.home.display()));
    let path_env = systemd_quote(&format!("PATH={}", spec.path));
    format!(
        "[Unit]\nDescription=Egregore Nexus PACT Memory MCP Provider\nAfter=nexus-mcp-hub.service\nWants=nexus-mcp-hub.service\n\n[Service]\nType=simple\nUMask=0077\nExecStart={command}\nEnvironment={home_env}\nEnvironment={path_env}\nNice=15\nIOSchedulingClass=idle\nCPUQuota=50%\nMemoryHigh=896M\nMemoryMax=1024M\nEnvironment=PACT_MEMORY_MAX_MB=1024\nEnvironment=PACT_MEMORY_RETRIEVAL_RESERVE_MB=256\nEnvironment=ORT_INTRA_THREADS=1\nEnvironment=ORT_INTER_THREADS=1\nEnvironment=OMP_NUM_THREADS=1\nEnvironment=RAYON_NUM_THREADS=1\nEnvironment=TOKENIZERS_PARALLELISM=false\nEnvironment=MALLOC_ARENA_MAX=2\nEnvironment=PACT_MEMORY_EMBEDDER_IDLE_UNLOAD_SECS=300\nRestart=on-failure\nRestartSec=5\nTimeoutStopSec=10s\nStandardOutput={log}\nStandardError={log}\n\n[Install]\nWantedBy=default.target\n"
    )
}

/// Render the macOS launchd user agent plist for `io.egregore.nexus.pact-memory-mcp`.
pub fn launchd_plist(spec: &PactMemoryServiceSpec) -> String {
    let command = std::iter::once(spec.executable.display().to_string())
        .chain(spec.args())
        .map(|v| format!("<string>{}</string>", xml_escape(&v)))
        .collect::<String>();
    let log = xml_escape(&spec.home.join("pact-memory-mcp.log").display().to_string());
    let home = xml_escape(&spec.home.display().to_string());
    let path = xml_escape(&spec.path);
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>{LAUNCHD_LABEL}</string>\n<key>ProgramArguments</key><array>{command}</array>\n<key>EnvironmentVariables</key><dict><key>NEXUS_HOME</key><string>{home}</string><key>PATH</key><string>{path}</string><key>PACT_MEMORY_MAX_MB</key><string>1024</string><key>PACT_MEMORY_RETRIEVAL_RESERVE_MB</key><string>256</string><key>ORT_INTRA_THREADS</key><string>1</string><key>ORT_INTER_THREADS</key><string>1</string><key>OMP_NUM_THREADS</key><string>1</string><key>RAYON_NUM_THREADS</key><string>1</string><key>TOKENIZERS_PARALLELISM</key><string>false</string><key>PACT_MEMORY_EMBEDDER_IDLE_UNLOAD_SECS</key><string>300</string></dict>\n<key>Umask</key><integer>63</integer>\n<key>RunAtLoad</key><true/>\n<key>KeepAlive</key><true/>\n<key>StandardOutPath</key><string>{log}</string>\n<key>StandardErrorPath</key><string>{log}</string>\n</dict></plist>\n"
    )
}

fn systemd_quote(val: &str) -> String {
    let escaped = val
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%");
    format!("\"{escaped}\"")
}

fn xml_escape(val: &str) -> String {
    val.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn replace_definition(dest: &Path, content: &[u8]) -> Result<(), String> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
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
        return Err(format!(
            "failed writing service file {}: {err}",
            tmp.display()
        ));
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

#[cfg(target_os = "linux")]
fn run_cmd(program: &str, args: &[&str]) -> Result<String, String> {
    let output = std::process::Command::new(program)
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
