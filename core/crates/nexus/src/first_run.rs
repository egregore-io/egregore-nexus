//! One-time interactive consent for installed background services.

use async_trait::async_trait;
use std::fs::{self, File, OpenOptions};
use std::io::{self, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};

use crate::{
    daemon::lifecycle, gateway_lifecycle, gateway_service, pact_memory_service,
    webconsole_lifecycle, webconsole_service,
};

fn mcp_hub_plugin_status_installed() -> bool {
    let home = lifecycle::nexus_home();
    let Some(bin) = crate::cli::plugin_registry::find_enabled_plugin_binary_by_capability(
        &home,
        crate::cli::plugin_registry::MCP_HUB_CAPABILITY,
    ) else {
        return false;
    };
    std::process::Command::new(bin)
        .args(["--json", "status"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| serde_json::from_slice::<serde_json::Value>(&o.stdout).ok())
        .and_then(|v| v.get("installed").and_then(|b| b.as_bool()))
        .unwrap_or(false)
}

#[derive(Clone, Copy, Debug, Default)]
#[doc(hidden)]
pub struct Components {
    pub mcp_hub: bool,
    pub pact_memory: bool,
    pub gateway: bool,
    pub webconsole: bool,
}

#[async_trait(?Send)]
#[doc(hidden)]
pub trait SetupBackend {
    fn components(&mut self) -> Components;
    fn ask(&mut self, components: Components) -> Result<bool, String>;
    async fn daemon(&mut self) -> Result<(), String>;
    async fn mcp_hub(&mut self) -> Result<(), String> {
        Ok(())
    }
    async fn pact_memory(&mut self) -> Result<(), String> {
        Ok(())
    }
    async fn gateway(&mut self) -> Result<(), String>;
    async fn webconsole(&mut self) -> Result<(), String>;
    fn remember(&mut self, accepted: bool) -> Result<(), String>;
}

#[doc(hidden)]
pub async fn run_setup(backend: &mut impl SetupBackend) -> Result<(), String> {
    let components = backend.components();
    let accepted = backend.ask(components)?;
    if accepted {
        if components.webconsole && !components.gateway {
            return Err(
                "Webconsole requires the missing Gateway package; install the complete stack first"
                    .into(),
            );
        }
        backend.daemon().await?;
        if components.mcp_hub {
            backend.mcp_hub().await?;
        }
        if components.pact_memory {
            backend.pact_memory().await?;
        }
        if components.gateway {
            backend.gateway().await?;
            if components.webconsole {
                backend.webconsole().await?;
            }
        }
    }
    backend.remember(accepted)
}

#[doc(hidden)]
pub fn should_prompt(args: &[String], terminal: bool, operator: bool, ci: bool) -> bool {
    terminal
        && operator
        && !ci
        && !args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--help" | "-h" | "--version" | "-V" | "--json" | "--quiet" | "-q"
            )
        })
        && (args.is_empty()
            || matches!(
                args[0].as_str(),
                "launch" | "resume" | "attach" | "members" | "agents" | "threads" | "topics"
            ))
}

/// Offer setup only for an eligible, interactive operator. No package installation occurs here.
pub async fn maybe_setup(args: &[String]) -> Result<bool, String> {
    let terminal =
        io::stdin().is_terminal() && io::stdout().is_terminal() && io::stderr().is_terminal();
    if !should_prompt(
        args,
        terminal,
        lifecycle::ensure_operator_supervision().is_ok(),
        setup_disabled(),
    ) {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    if !linux_user_services_available().await {
        return Ok(false);
    }
    let home = lifecycle::nexus_home();
    if !lifecycle::is_default_nexus_home(&home) {
        return Ok(false);
    }
    let Some(decision) = Decision::acquire(&home)? else {
        return Ok(false);
    };
    if decision.remembered()? {
        return Ok(false);
    }
    let mut backend = SystemSetup { decision };
    run_setup(&mut backend).await.map_err(|cause| format!(
        "background setup incomplete: {cause}. Earlier services may already be running; no completed choice was saved."
    ))?;
    Ok(true)
}

fn setup_disabled() -> bool {
    ["CI", "NEXUS_NO_SETUP", "NEXUS_NO_AUTOSTART"]
        .iter()
        .any(|key| {
            std::env::var_os(key)
                .is_some_and(|value| !value.is_empty() && value != "0" && value != "false")
        })
}

#[cfg(target_os = "linux")]
async fn linux_user_services_available() -> bool {
    use std::process::Stdio;
    use std::time::Duration;

    static AVAILABLE: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();
    *AVAILABLE
        .get_or_init(|| async {
            matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::process::Command::new("systemctl")
                        .args(["--user", "show", "--property=Version", "--value"])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .kill_on_drop(true)
                        .status(),
                )
                .await,
                Ok(Ok(status)) if status.success()
            )
        })
        .await
}

/// Start an npm-installed stack on Linux when no user service manager is reachable.
/// Explicit service installation and agent-originated calls keep their existing behavior.
#[doc(hidden)]
pub async fn prepare_launch() -> Result<bool, String> {
    #[cfg(target_os = "linux")]
    {
        use crate::update::install_context::detect_install_context;

        if setup_disabled()
            || lifecycle::ensure_operator_supervision().is_err()
            || !detect_install_context()
                .is_ok_and(|install| install.managed_package.as_deref() == Some("@egregore/nexus"))
            || linux_user_services_available().await
        {
            return Ok(false);
        }
        let _startup = Decision::acquire(&lifecycle::nexus_home())?;
        gateway_lifecycle::resolve_installed_gateway().map_err(|error| error.to_string())?;
        lifecycle::ensure_unmanaged_daemon_ready()
            .await
            .map_err(|error| error.to_string())?;
        gateway_lifecycle::ensure_unmanaged_gateway_ready()
            .await
            .map_err(|error| error.to_string())?;
        return Ok(true);
    }
    #[cfg(not(target_os = "linux"))]
    Ok(false)
}

#[doc(hidden)]
pub struct Decision {
    home: PathBuf,
    _lock: File,
}

impl Decision {
    pub fn acquire(home: &Path) -> Result<Option<Self>, String> {
        #[cfg(windows)]
        crate::daemon::win_pipe_security::ensure_private_dir_win32(home)
            .map_err(|e| format!("secure nexus home {}: {e}", home.display()))?;
        #[cfg(not(windows))]
        fs::create_dir_all(home).map_err(|e| e.to_string())?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options
            .open(home.join("first-run.lock"))
            .map_err(|e| e.to_string())?;
        match lock.try_lock() {
            Ok(()) => Ok(Some(Self {
                home: home.to_owned(),
                _lock: lock,
            })),
            Err(std::fs::TryLockError::WouldBlock) => {
                Err("another Nexus setup is in progress; retry after it finishes".into())
            }
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn remembered(&self) -> Result<bool, String> {
        let file = match File::open(self.home.join("first-run.json")) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.to_string()),
        };
        let mut bytes = Vec::new();
        file.take(1025)
            .read_to_end(&mut bytes)
            .map_err(|e| e.to_string())?;
        let value = serde_json::from_slice::<serde_json::Value>(&bytes)
            .map_err(|e| format!("invalid first-run.json; preserving existing file: {e}"))?;
        if bytes.len() > 1024 || value["version"] != 1 || !value["background"].is_boolean() {
            return Err("invalid first-run.json; preserving existing file".into());
        }
        Ok(true)
    }

    pub fn remember(&self, accepted: bool) -> Result<(), String> {
        let path = self
            .home
            .join(format!("first-run.{}.tmp", std::process::id()));
        let mut created = false;
        let result = (|| -> io::Result<()> {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&path)?;
            created = true;
            writeln!(
                file,
                "{}",
                serde_json::json!({ "version": 1, "background": accepted })
            )?;
            file.sync_all()?;
            fs::rename(&path, self.home.join("first-run.json"))
        })();
        if created && result.is_err() {
            let _ = fs::remove_file(&path);
        }
        result.map_err(|e| e.to_string())
    }
}

struct SystemSetup {
    decision: Decision,
}

#[async_trait(?Send)]
impl SetupBackend for SystemSetup {
    fn components(&mut self) -> Components {
        let nexus_home = lifecycle::nexus_home();
        let memory_plugin_ready =
            crate::cli::plugin_registry::is_memory_mcp_plugin_enabled_and_migrated(&nexus_home);
        Components {
            mcp_hub: true,
            pact_memory: !memory_plugin_ready
                && pact_memory_service::resolve_binary(None).is_some(),
            gateway: gateway_lifecycle::resolve_installed_gateway().is_ok(),
            webconsole: webconsole_lifecycle::resolve_installed_webconsole().is_ok(),
        }
    }

    fn ask(&mut self, components: Components) -> Result<bool, String> {
        eprintln!("Nexus first run — installed components:");
        eprintln!(
            "  Daemon: installed; service registered: {}",
            lifecycle::service_installed()
        );
        eprintln!(
            "  MCP Hub: installed; service registered: {}",
            mcp_hub_plugin_status_installed()
        );
        eprintln!(
            "  PACT Memory: {}; service registered: {}",
            if components.pact_memory {
                "installed"
            } else {
                "not found"
            },
            pact_memory_service::installed()
        );
        eprintln!(
            "  Gateway: {}; service registered: {}",
            if components.gateway {
                "installed"
            } else {
                "not found"
            },
            gateway_service::gateway_service_status()
                .map(|s| s.installed)
                .unwrap_or(false)
        );
        eprintln!(
            "  Webconsole: {}; service registered: {}",
            if components.webconsole {
                "installed"
            } else {
                "not found"
            },
            webconsole_service::installed()
        );
        if !components.gateway || !components.webconsole {
            eprintln!("For the complete stack: npm install -g @egregore/nexus (nothing will be downloaded by setup).");
        }
        eprintln!("This enables per-user services at login. Existing services may restart; no browser tab will open.");
        eprint!("Run installed Nexus components in the background now and at login? [y/N] ");
        io::stderr().flush().map_err(|e| e.to_string())?;
        let mut answer = String::new();
        if io::stdin()
            .read_line(&mut answer)
            .map_err(|e| e.to_string())?
            == 0
        {
            return Err("input closed before a choice was made".into());
        }
        Ok(matches!(
            answer.trim().to_ascii_lowercase().as_str(),
            "y" | "yes"
        ))
    }

    async fn daemon(&mut self) -> Result<(), String> {
        lifecycle::install_service_only()
            .await
            .map_err(|e| e.to_string())
    }
    async fn mcp_hub(&mut self) -> Result<(), String> {
        let home = lifecycle::nexus_home();
        let Some(bin) = crate::cli::plugin_registry::find_enabled_plugin_binary_by_capability(
            &home,
            crate::cli::plugin_registry::MCP_HUB_CAPABILITY,
        ) else {
            return Ok(());
        };
        let status_out = tokio::process::Command::new(&bin)
            .args(["--json", "status"])
            .output()
            .await
            .map_err(|e| format!("failed checking MCP hub plugin status: {e}"))?;
        if status_out.status.success() {
            if let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&status_out.stdout) {
                if doc.get("installed").and_then(|v| v.as_bool()) == Some(true)
                    && doc.get("ready").and_then(|v| v.as_bool()) == Some(true)
                {
                    return Ok(());
                }
            }
        }
        let install_out = tokio::process::Command::new(&bin)
            .arg("install")
            .output()
            .await
            .map_err(|e| format!("failed installing MCP hub plugin service: {e}"))?;
        if !install_out.status.success() {
            return Err(format!(
                "MCP hub plugin service install failed: {}",
                String::from_utf8_lossy(&install_out.stderr).trim()
            ));
        }
        Ok(())
    }
    async fn pact_memory(&mut self) -> Result<(), String> {
        let nexus_home = lifecycle::nexus_home();
        if crate::cli::plugin_registry::is_memory_mcp_plugin_enabled_and_migrated(&nexus_home) {
            if pact_memory_service::installed_for_home(&nexus_home) {
                pact_memory_service::retire_for_home(&nexus_home)?;
            }
            return Ok(());
        }
        pact_memory_service::install(pact_memory_service::PactMemoryServiceInstallOptions::default())
            .await
            .map(|_| ())
    }
    async fn gateway(&mut self) -> Result<(), String> {
        if !gateway_service::gateway_service_status()
            .map(|s| s.installed)
            .unwrap_or(false)
        {
            gateway_lifecycle::stop_gateway(false).map_err(|e| e.to_string())?;
        }
        gateway_service::install_gateway_service()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
    async fn webconsole(&mut self) -> Result<(), String> {
        webconsole_service::install().await
    }
    fn remember(&mut self, accepted: bool) -> Result<(), String> {
        self.decision.remember(accepted)?;
        eprintln!(
            "{}",
            if accepted {
                "Nexus background services enabled and running."
            } else {
                "Background startup declined. You can enable services later with nexus daemon/gateway/webconsole install."
            }
        );
        Ok(())
    }
}
