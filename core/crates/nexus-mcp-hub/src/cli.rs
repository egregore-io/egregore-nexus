//! Standalone CLI and plugin-worker entrypoint for `nexus-mcp-hub` (T-1923 Slice 1).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::watch;
use uuid::Uuid;

use crate::broker::{BrokerClient, BrokerMode, StubBrokerClient};
use crate::browser_pool::PlaywrightPoolConfig;
use crate::builtin_bus::NexusBusProvider;
use crate::focus::FocusDefaults;
use crate::ipc::{
    bind_hub_ipc_socket, hub_ipc_socket_path, run_plugin_oneshot, run_plugin_worker,
    serve_hub_ipc_listener, HubIpcListener, StateDirLock,
};
use crate::live_broker::LiveBrokerClient;
use crate::service::{
    self, default_nexus_home, default_state_dir, McpHubServiceInstallOptions, McpHubServiceStatus,
};
use crate::tokens::generate_admin_token;
use crate::vault::open_default_vault;
use crate::{HubConfig, McpHub, DEFAULT_HUB_BIND};

/// Environment opt-in enabling development/test stub-broker mode.
pub const ALLOW_STUB_ENV: &str = "NEXUS_MCP_HUB_ALLOW_STUB";

/// Slice 8b agent-session env vars that MUST NOT be set when invoking operator/admin CLI commands.
const AGENT_SESSION_GUARD_VARS: [&str; 5] = [
    "NEXUS_CLIENT_KEY",
    "NEXUS_SESSION_KEY_FILE",
    "NEXUS_AGENT_ID",
    "NEXUS_SESSION_ID",
    "NEXUS_RUNTIME_ID",
];

const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("NEXUS_BUILD_REVISION"), ")");

#[derive(Parser, Debug)]
#[command(
    name = "nexus-mcp-hub",
    version,
    long_version = LONG_VERSION,
    about = "Per-machine Nexus MCP Hub plugin (single MCP server, plugin IPC control plane)"
)]
pub struct Cli {
    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    pub json: bool,

    /// Run as a daemon-supervised persistent JSON-RPC 2.0 plugin worker over stdio.
    #[arg(long, hide = true)]
    pub plugin_worker: bool,

    /// Run a single oneshot JSON-RPC 2.0 plugin RPC invocation over stdio.
    #[arg(long, hide = true)]
    pub plugin_rpc: Option<String>,

    /// Explicit Nexus home directory override (defaults to `$NEXUS_HOME`).
    #[arg(long, global = true)]
    pub nexus_home: Option<PathBuf>,

    /// Explicit state directory override (defaults to `<nexus_home>/mcp-hub`).
    #[arg(long, global = true)]
    pub state_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Option<McpHubCmd>,
}

#[derive(Subcommand, Debug)]
pub enum McpHubCmd {
    /// Run the per-machine MCP Hub server in the foreground.
    Run(McpHubRunArgs),
    /// Inspect MCP Hub configuration, vault backend, and default focus settings.
    Doctor(McpHubDoctorArgs),
    /// Grant an agent access to an MCP provider or tool (local operator only).
    Grant {
        agent: String,
        target: String,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// Revoke (deny) an agent's access to an MCP provider or tool (local operator only).
    Revoke {
        agent: String,
        target: String,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// Reset (remove) explicit per-agent MCP grant override(s) back to default policy.
    Reset {
        agent: String,
        target: Option<String>,
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// List Nexus-owned MCP access grants.
    List {
        agent: Option<String>,
        #[arg(long)]
        provider: Option<String>,
    },
    /// Explain effective MCP provider/tool access for one agent.
    Effective { agent: String },
    /// Show recent Nexus MCP access grant audit entries.
    Audit {
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Install and start an independent MCP Hub background service on a fixed loopback port.
    Install(McpHubInstallArgs),
    /// Stop and remove the installed MCP Hub background service.
    Uninstall,
    /// Start the installed MCP Hub background service.
    Start(McpHubServiceHomeArgs),
    /// Stop the installed MCP Hub background service.
    Stop,
    /// Restart the installed MCP Hub background service on its saved fixed port.
    Restart(McpHubServiceHomeArgs),
    /// Show MCP Hub background service registration and runtime health.
    Status(McpHubServiceHomeArgs),
}

#[derive(Args, Debug)]
pub struct McpHubInstallArgs {
    #[arg(long, default_value = DEFAULT_HUB_BIND)]
    pub bind: String,
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    #[arg(long)]
    pub binary: Option<PathBuf>,
    #[arg(long)]
    pub no_playwright: bool,
    #[arg(long)]
    pub chrome_devtools: bool,
}

#[derive(Args, Debug, Default)]
pub struct McpHubServiceHomeArgs {
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct McpHubRunArgs {
    #[arg(long, default_value = DEFAULT_HUB_BIND)]
    pub bind: String,
    #[arg(long)]
    pub node: Option<String>,
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    #[arg(long)]
    pub allow_stub_broker: bool,
    #[arg(long)]
    pub no_playwright: bool,
    #[arg(long)]
    pub playwright_command: Option<String>,
    #[arg(long)]
    pub playwright_arg: Vec<String>,
    #[arg(long)]
    pub chrome_devtools: bool,
}

#[derive(Args, Debug)]
pub struct McpHubDoctorArgs {
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    #[arg(long)]
    pub allow_stub_broker: bool,
}

/// Slice 8b fail-closed guard: refuse operator/admin CLI subcommands when invoked from inside
/// an agent runtime session environment.
pub fn check_agent_session_env_guard() -> Result<(), String> {
    for var in AGENT_SESSION_GUARD_VARS {
        if std::env::var(var)
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
        {
            return Err(format!(
                "refusing operator MCP Hub command inside an agent runtime session ({var} is set)"
            ));
        }
    }
    Ok(())
}

fn default_node_name() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "local".to_string())
}

fn stub_broker_allowed(flag: bool) -> bool {
    if flag {
        return true;
    }
    matches!(
        std::env::var(ALLOW_STUB_ENV).ok().as_deref(),
        Some("1" | "true" | "TRUE" | "yes")
    )
}

fn write_private_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("hub");
    let tmp = path.with_file_name(format!(".{name}.{}.tmp", Uuid::new_v4().simple()));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let write_res = (|| -> Result<(), std::io::Error> {
        let mut f = opts.open(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

/// Prepared, bound, and singleton-locked hub server ready to serve `/mcp` + plugin IPC `hub.sock`.
pub struct BoundHubServer {
    pub hub: Arc<McpHub>,
    pub listener: TcpListener,
    pub local_addr: SocketAddr,
    pub discovery_path: PathBuf,
    pub token_path: PathBuf,
    pub ipc_socket_path: PathBuf,
    ipc_listener: HubIpcListener,
    _state_lock: StateDirLock,
}

impl BoundHubServer {
    /// Acquire singleton lock + TCP listener bind FIRST, then construct `McpHub` and atomically
    /// publish `admin.token` and `hub.json` (including `ipcSocket`).
    pub async fn prepare(args: &McpHubRunArgs) -> Result<Self, (ExitCode, String)> {
        let bind_addr: SocketAddr = args.bind.parse().map_err(|err| {
            (
                ExitCode::from(2),
                format!("error: invalid --bind address '{}': {err}", args.bind),
            )
        })?;
        if !bind_addr.ip().is_loopback() {
            return Err((
                ExitCode::from(2),
                format!(
                    "error: nexus-mcp-hub must bind to a loopback address (got {bind_addr}); \
                     remote callers enter through the Gateway border"
                ),
            ));
        }
        let nexus_home = args.nexus_home.clone().unwrap_or_else(default_nexus_home);
        let state_dir = args
            .state_dir
            .clone()
            .unwrap_or_else(|| default_state_dir(&nexus_home));

        // Step 1: Exclusive singleton lock before touching any state files.
        let state_lock = StateDirLock::try_acquire(&state_dir).map_err(|err| {
            (
                ExitCode::from(1),
                format!(
                    "error: another nexus-mcp-hub instance already owns state dir '{}': {err}",
                    state_dir.display()
                ),
            )
        })?;

        // Step 2: Bind TCP listener for `/mcp` before writing discovery or admin token.
        let listener = TcpListener::bind(bind_addr).await.map_err(|err| {
            (
                ExitCode::from(1),
                format!("error: failed to bind {bind_addr}: {err}"),
            )
        })?;
        let local_addr = listener.local_addr().unwrap_or(bind_addr);

        let admin_token = std::env::var("NEXUS_MCP_HUB_ADMIN_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(generate_admin_token);
        let node_name = args.node.clone().unwrap_or_else(default_node_name);
        let use_stub = stub_broker_allowed(args.allow_stub_broker);

        let playwright_cfg = if args.no_playwright {
            None
        } else {
            let mut cfg = PlaywrightPoolConfig::default_npx();
            if let Some(cmd) = &args.playwright_command {
                cfg.command = cmd.clone();
            }
            if !args.playwright_arg.is_empty() {
                cfg.args = args.playwright_arg.clone();
            }
            Some(cfg)
        };

        let config = HubConfig {
            node_name: node_name.clone(),
            bind_addr: local_addr,
            state_dir: Some(state_dir.clone()),
            admin_token: Some(admin_token.clone()),
            playwright: playwright_cfg,
            chrome_devtools: args
                .chrome_devtools
                .then(crate::chrome_pool::ChromePoolConfig::default_npx),
        };

        let (broker, plugin_bridge): (
            Arc<dyn BrokerClient>,
            Option<Arc<dyn crate::types::PluginToolsBridge>>,
        ) = if use_stub {
            (Arc::new(StubBrokerClient::new()), None)
        } else {
            let live = Arc::new(LiveBrokerClient::new(nexus_home.clone()));
            (
                Arc::clone(&live) as Arc<dyn BrokerClient>,
                Some(live as Arc<dyn crate::types::PluginToolsBridge>),
            )
        };

        let hub = McpHub::from_config_with_broker(&config, broker).map_err(|err| {
            (
                ExitCode::from(1),
                format!("error: failed to start MCP hub: {err}"),
            )
        })?;
        if let Some(bridge) = plugin_bridge {
            hub.set_plugin_tools_bridge(Some(bridge));
        }

        let token_path = state_dir.join("admin.token");
        let discovery_path = state_dir.join("hub.json");
        let ipc_socket_path = hub_ipc_socket_path(&state_dir);

        // Step 3: Bind the local IPC listener (mode-0600 `hub.sock` on Unix, local-only named
        // pipe on Windows) BEFORE publishing `hub.json` (`ready: true`) so callers never hit a
        // bind-after-ready race.
        let ipc_listener = bind_hub_ipc_socket(&ipc_socket_path).map_err(|err| {
            (
                ExitCode::from(1),
                format!(
                    "error: failed to bind hub IPC endpoint {}: {err}",
                    ipc_socket_path.display()
                ),
            )
        })?;

        if let Err(err) = write_private_file_atomic(&token_path, admin_token.as_bytes()) {
            #[cfg(unix)]
            let _ = std::fs::remove_file(&ipc_socket_path);
            return Err((
                ExitCode::from(1),
                format!("error: failed to write {}: {err}", token_path.display()),
            ));
        }

        let discovery = json!({
            "pid": std::process::id(),
            "node": node_name,
            "bindAddr": local_addr.to_string(),
            "mcpUrl": hub.mcp_url(),
            "ipcSocket": ipc_socket_path.display().to_string(),
            "adminTokenPath": token_path.display().to_string(),
            "brokerMode": hub.broker_mode().as_str(),
            "suppressedServers": hub.suppressed_servers(),
            "ready": true,
        });
        let discovery_bytes = serde_json::to_vec_pretty(&discovery).unwrap_or_default();
        if let Err(err) = write_private_file_atomic(&discovery_path, &discovery_bytes) {
            #[cfg(unix)]
            let _ = std::fs::remove_file(&ipc_socket_path);
            return Err((
                ExitCode::from(1),
                format!("error: failed to write {}: {err}", discovery_path.display()),
            ));
        }

        Ok(Self {
            hub,
            listener,
            local_addr,
            discovery_path,
            token_path,
            ipc_socket_path,
            ipc_listener,
            _state_lock: state_lock,
        })
    }

    /// Serve both the `/mcp` HTTP listener and the already-bound plugin IPC endpoint until
    /// `shutdown` resolves.
    pub async fn serve_until<F>(self, shutdown: F) -> Result<(), String>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let (tx, rx) = watch::channel(false);
        let ipc_hub = Arc::clone(&self.hub);
        let ipc_path = self.ipc_socket_path.clone();
        let ipc_rx = rx.clone();
        let ipc_listener = self.ipc_listener;
        let ipc_task = tokio::spawn(async move {
            if let Err(err) =
                serve_hub_ipc_listener(ipc_hub, ipc_listener, ipc_path, ipc_rx).await
            {
                tracing::warn!(error = %err, "hub IPC server exited with error");
            }
        });

        let shutdown_signal = async move {
            shutdown.await;
            let _ = tx.send(true);
        };

        let res = self.hub.serve(self.listener, shutdown_signal).await;
        let _ = ipc_task.await;
        let _ = std::fs::remove_file(&self.discovery_path);
        #[cfg(unix)]
        let _ = std::fs::remove_file(&self.ipc_socket_path);
        res.map_err(|err| err.to_string())
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn resolve_state_dir(cli: &Cli) -> PathBuf {
    if let Some(ref sd) = cli.state_dir {
        return sd.clone();
    }
    let home = cli.nexus_home.clone().unwrap_or_else(default_nexus_home);
    default_state_dir(&home)
}

pub async fn run_cli(cli: Cli) -> ExitCode {
    if cli.plugin_worker {
        if let Err(msg) = check_agent_session_env_guard() {
            eprintln!("error: {msg}");
            return ExitCode::from(1);
        }
        let state_dir = resolve_state_dir(&cli);
        return match run_plugin_worker(state_dir).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: plugin worker failed: {err}");
                ExitCode::from(1)
            }
        };
    }
    if let Some(ref rpc) = cli.plugin_rpc {
        if let Err(msg) = check_agent_session_env_guard() {
            eprintln!("error: {msg}");
            return ExitCode::from(1);
        }
        let state_dir = resolve_state_dir(&cli);
        return match run_plugin_oneshot(state_dir, rpc).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: plugin rpc failed: {err}");
                ExitCode::from(1)
            }
        };
    }

    let json_mode = cli.json;
    let default_home = cli.nexus_home.clone().unwrap_or_else(default_nexus_home);
    crate::logging::set_logs_dir(default_home.join("logs"));
    let Some(cmd) = cli.command else {
        eprintln!("usage: nexus-mcp-hub <run|doctor|grant|revoke|reset|list|effective|audit|install|uninstall|start|stop|restart|status>");
        return ExitCode::from(2);
    };

    match cmd {
        McpHubCmd::Run(mut args) => {
            if args.nexus_home.is_none() {
                args.nexus_home = cli.nexus_home;
            }
            if args.state_dir.is_none() {
                args.state_dir = cli.state_dir;
            }
            let run_logs_dir = args
                .nexus_home
                .clone()
                .or_else(|| {
                    args.state_dir
                        .as_deref()
                        .and_then(|sd| sd.parent().map(Path::to_path_buf))
                })
                .unwrap_or_else(|| default_home.clone())
                .join("logs");
            crate::logging::set_logs_dir(run_logs_dir);
            crate::logging::set_stderr_enabled(true);
            let bound = match BoundHubServer::prepare(&args).await {
                Ok(b) => b,
                Err((code, msg)) => {
                    eprintln!("{msg}");
                    return code;
                }
            };
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "status": "listening",
                        "bindAddr": bound.local_addr.to_string(),
                        "mcpUrl": bound.hub.mcp_url(),
                        "ipcSocket": bound.ipc_socket_path.display().to_string(),
                        "brokerMode": bound.hub.broker_mode().as_str(),
                    })
                );
            } else {
                eprintln!(
                    "nexus-mcp-hub listening on {} (mcp: {}, ipc: {}, broker: {})",
                    bound.local_addr,
                    bound.hub.mcp_url(),
                    bound.ipc_socket_path.display(),
                    bound.hub.broker_mode().as_str()
                );
            }
            match bound.serve_until(shutdown_signal()).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("error: MCP hub exited with error: {err}");
                    ExitCode::from(1)
                }
            }
        }
        McpHubCmd::Doctor(args) => {
            let home = args.nexus_home.unwrap_or(default_home);
            let state_dir = args
                .state_dir
                .or(cli.state_dir)
                .unwrap_or_else(|| default_state_dir(&home));
            let vault = open_default_vault(Some(&state_dir)).unwrap_or_else(|err| {
                Arc::new(crate::vault::UnavailableVault::new(err.to_string()))
            });
            let defaults = FocusDefaults::default();
            let broker_mode = if stub_broker_allowed(args.allow_stub_broker) {
                BrokerMode::Stub
            } else {
                BrokerMode::Live
            };
            let st = service::status(Some(&home));
            let builtin_tools: Vec<String> = NexusBusProvider::tool_specs()
                .into_iter()
                .map(|t| t.wire_name)
                .collect();
            let doc = json!({
                "nexusHome": home.display().to_string(),
                "stateDir": state_dir.display().to_string(),
                "ipcSocket": hub_ipc_socket_path(&state_dir).display().to_string(),
                "brokerMode": broker_mode.as_str(),
                "vaultBackend": vault.backend_name(),
                "vaultAvailable": vault.available(),
                "focusDefaults": defaults,
                "builtinBusTools": builtin_tools,
                "service": st,
            });
            println!("{}", serde_json::to_string_pretty(&doc).unwrap_or_default());
            ExitCode::SUCCESS
        }
        McpHubCmd::Grant {
            agent,
            target,
            note,
            expected_revision,
        } => {
            let mut params = serde_json::Map::new();
            params.insert("agent".into(), json!(agent));
            params.insert("target".into(), json!(target));
            if let Some(note) = note {
                params.insert("note".into(), json!(note));
            }
            if let Some(rev) = expected_revision {
                params.insert("expectedRevision".into(), json!(rev));
            }
            run_daemon_op(&default_home, "mcp_hub.grant", Value::Object(params), json_mode).await
        }
        McpHubCmd::Revoke {
            agent,
            target,
            note,
            expected_revision,
        } => {
            let mut params = serde_json::Map::new();
            params.insert("agent".into(), json!(agent));
            params.insert("target".into(), json!(target));
            if let Some(note) = note {
                params.insert("note".into(), json!(note));
            }
            if let Some(rev) = expected_revision {
                params.insert("expectedRevision".into(), json!(rev));
            }
            run_daemon_op(&default_home, "mcp_hub.revoke", Value::Object(params), json_mode).await
        }
        McpHubCmd::Reset {
            agent,
            target,
            expected_revision,
        } => {
            let mut params = serde_json::Map::new();
            params.insert("agent".into(), json!(agent));
            if let Some(target) = target {
                params.insert("target".into(), json!(target));
            }
            if let Some(rev) = expected_revision {
                params.insert("expectedRevision".into(), json!(rev));
            }
            run_daemon_op(&default_home, "mcp_hub.reset", Value::Object(params), json_mode).await
        }
        McpHubCmd::List { agent, provider } => {
            let mut params = serde_json::Map::new();
            if let Some(agent) = agent {
                params.insert("agent".into(), json!(agent));
            }
            if let Some(provider) = provider {
                params.insert("provider".into(), json!(provider));
            }
            run_daemon_op(&default_home, "mcp_hub.list", Value::Object(params), json_mode).await
        }
        McpHubCmd::Effective { agent } => {
            let params = json!({ "agent": agent });
            run_daemon_op(&default_home, "mcp_hub.effective", params, json_mode).await
        }
        McpHubCmd::Audit { limit } => {
            let mut params = serde_json::Map::new();
            if let Some(limit) = limit {
                params.insert("limit".into(), json!(limit));
            }
            run_daemon_op(&default_home, "mcp_hub.audit", Value::Object(params), json_mode).await
        }
        McpHubCmd::Install(args) => {
            if let Err(msg) = check_agent_session_env_guard() {
                return fail_cli(msg, json_mode);
            }
            let opts = McpHubServiceInstallOptions {
                bind: args.bind,
                nexus_home: args.nexus_home.or(cli.nexus_home),
                binary: args.binary,
                no_playwright: args.no_playwright,
                chrome_devtools: args.chrome_devtools,
            };
            match service::install(opts).await {
                Ok(st) => print_service_status(&st, json_mode),
                Err(err) => fail_cli(err, json_mode),
            }
        }
        McpHubCmd::Uninstall => {
            if let Err(msg) = check_agent_session_env_guard() {
                return fail_cli(msg, json_mode);
            }
            match service::uninstall() {
                Ok(()) => {
                    if json_mode {
                        println!("{}", json!({ "ok": true, "uninstalled": true }));
                    } else {
                        println!("uninstalled {}", service::SYSTEMD_SERVICE);
                    }
                    ExitCode::SUCCESS
                }
                Err(err) => fail_cli(err, json_mode),
            }
        }
        McpHubCmd::Start(args) => {
            if let Err(msg) = check_agent_session_env_guard() {
                return fail_cli(msg, json_mode);
            }
            let home = args.nexus_home.or(cli.nexus_home);
            match service::start(home.as_deref()).await {
                Ok(st) => print_service_status(&st, json_mode),
                Err(err) => fail_cli(err, json_mode),
            }
        }
        McpHubCmd::Restart(args) => {
            if let Err(msg) = check_agent_session_env_guard() {
                return fail_cli(msg, json_mode);
            }
            let home = args.nexus_home.or(cli.nexus_home);
            match service::restart(home.as_deref()).await {
                Ok(st) => print_service_status(&st, json_mode),
                Err(err) => fail_cli(err, json_mode),
            }
        }
        McpHubCmd::Stop => {
            if let Err(msg) = check_agent_session_env_guard() {
                return fail_cli(msg, json_mode);
            }
            match service::stop() {
                Ok(()) => {
                    if json_mode {
                        println!("{}", json!({ "ok": true, "stopped": true }));
                    } else {
                        println!("stopped {}", service::SYSTEMD_SERVICE);
                    }
                    ExitCode::SUCCESS
                }
                Err(err) => fail_cli(err, json_mode),
            }
        }
        McpHubCmd::Status(args) => {
            let home = args.nexus_home.or(cli.nexus_home);
            let st = service::status(home.as_deref());
            print_service_status(&st, json_mode)
        }
    }
}

async fn run_daemon_op(nexus_home: &Path, kind: &str, params: Value, json_mode: bool) -> ExitCode {
    match LiveBrokerClient::caller_command(nexus_home, kind, params).await {
        Ok(val) => {
            println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            ExitCode::SUCCESS
        }
        Err(err) => fail_cli(err.to_string(), json_mode),
    }
}

fn print_service_status(st: &McpHubServiceStatus, json_mode: bool) -> ExitCode {
    if json_mode {
        println!("{}", serde_json::to_string_pretty(st).unwrap_or_default());
    } else {
        println!(
            "installed={} running={} ready={} pid={} mcpUrl={}",
            st.installed,
            st.running,
            st.ready,
            st.pid.map(|p| p.to_string()).unwrap_or_else(|| "-".into()),
            st.mcp_url.as_deref().unwrap_or("-"),
        );
    }
    ExitCode::SUCCESS
}

fn fail_cli(msg: String, json_mode: bool) -> ExitCode {
    if json_mode {
        println!("{}", json!({ "ok": false, "error": msg }));
    } else {
        eprintln!("error: {msg}");
    }
    ExitCode::from(1)
}
