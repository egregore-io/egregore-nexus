//! One-time interactive consent for installed background services.

use async_trait::async_trait;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use crate::{daemon::lifecycle, gateway_lifecycle};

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

/// Plain `nexus` with no arguments never prompts to install background services; it prints the
/// current daemon and Gateway state and exits cleanly.
pub async fn maybe_setup(args: &[String]) -> Result<bool, String> {
    if !args.is_empty() {
        return Ok(false);
    }
    let home = lifecycle::nexus_home();
    let daemon_running = probe_daemon_running(&home).await;
    let service_registered = lifecycle::service_installed();
    let gateway_label = match gateway_lifecycle::gateway_status() {
        Ok(report) => match report.runtime {
            gateway_lifecycle::GatewayRuntimeStatus::Live { pid, ref url } => {
                format!("running (pid {pid}, {url})")
            }
            gateway_lifecycle::GatewayRuntimeStatus::Degraded { ref reason } => {
                format!("degraded ({reason})")
            }
            gateway_lifecycle::GatewayRuntimeStatus::Stale { .. } => "not running (stale)".into(),
            gateway_lifecycle::GatewayRuntimeStatus::Down => "not running".into(),
        },
        Err(_) => "not running".into(),
    };

    println!("Nexus status:");
    println!(
        "  Daemon: {} (service registered: {})",
        if daemon_running {
            "running"
        } else {
            "not running"
        },
        if service_registered { "yes" } else { "no" }
    );
    println!("  Gateway: {gateway_label}");
    println!("  Home: {}", home.display());
    println!("Run `nexus --help` for commands.");
    Ok(true)
}

async fn probe_daemon_running(home: &Path) -> bool {
    let endpoint = home.join("daemon-ipc-endpoint.json");
    if !endpoint.is_file() {
        return false;
    }
    let req = nexus_contracts::DaemonIpcRequest {
        version: nexus_contracts::DAEMON_IPC_PROTOCOL_VERSION,
        token: String::new(),
        request_id: format!("status-{}", uuid::Uuid::new_v4()),
        caller: Some(nexus_contracts::DaemonIpcCaller {
            name: Some("operator".into()),
            project: "default".into(),
            session_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
            runtime_id: Some(crate::local_operator::LOCAL_OPERATOR_SESSION_ID.into()),
            agent_id: None,
            client_key: None,
            kind: nexus_contracts::Kind::Human,
            locality: Default::default(),
            access: None,
            principal_id: None,
            tier: nexus_contracts::Tier::Admin,
            device_authority: None,
        }),
        call: nexus_contracts::DaemonIpcCall::Query {
            method: "whoami".into(),
            params: serde_json::json!({}),
        },
    };
    crate::daemon::daemon_ipc::call_daemon_ipc(home, req, std::time::Duration::from_millis(800))
        .await
        .map(|resp| resp.error.is_none())
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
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
