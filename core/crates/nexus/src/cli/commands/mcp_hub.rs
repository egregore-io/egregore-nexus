//! `nexus mcp-hub` — Per-machine MCP Hub process (separate process behind the Gateway).
//!
//! Runs the `nexus-mcp-hub` Streamable HTTP server (`nexus mcp-hub run`) and diagnostics
//! (`nexus mcp-hub doctor`). Never runs inside `nexus-daemon`.
//!
//! Safety invariants:
//! - Loopback bind only (`127.0.0.1` / `[::1]`).
//! - Defaults to [`LiveBrokerClient`] (`"brokerMode": "live"`) routing `nexus_bus` tool calls over
//!   Nexus daemon IPC (and Gateway REST when `gateway.json` is present) under the hub-verified
//!   caller's `client_key`. Passing `--allow-stub-broker` (or `NEXUS_MCP_HUB_ALLOW_STUB=1`)
//!   selects the in-memory `StubBrokerClient` (`"brokerMode": "stub"`) for isolated dev/test runs.
//! - Acquires exclusive singleton `state_dir/hub.lock` AND binds `TcpListener` BEFORE writing
//!   `admin.token` or `hub.json`, ensuring a failed duplicate start leaves the live hub's
//!   credentials and discovery byte-identical.
//! - Handles both `SIGINT` (`ctrl_c`) and `SIGTERM` cleanly, removing `hub.json` and shutting
//!   down all managed provider process groups.

use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Subcommand};
use serde_json::json;
use tokio::net::TcpListener;
use uuid::Uuid;

use nexus_contracts::{
    McpGrantAuditRequest, McpGrantAuditResponse, McpGrantEffect, McpGrantEffectiveRequest,
    McpGrantEffectiveResponse, McpGrantListRequest, McpGrantListResponse, McpGrantMutationResponse,
    McpGrantResetRequest, McpGrantResetResponse, McpGrantSetRequest,
};
use nexus_mcp_hub::broker::{BrokerClient, BrokerMode, StubBrokerClient};
use nexus_mcp_hub::browser_pool::PlaywrightPoolConfig;
use nexus_mcp_hub::builtin_bus::NexusBusProvider;
use nexus_mcp_hub::focus::FocusDefaults;
use nexus_mcp_hub::tokens::generate_admin_token;
use nexus_mcp_hub::vault::open_default_vault;
use nexus_mcp_hub::{HubConfig, McpHub, DEFAULT_HUB_BIND};

use crate::cli::render::finish_with;
use crate::cli::store_client::StoreClient;

use super::mcp_hub_broker::LiveBrokerClient;

/// Environment opt-in enabling development/test stub-broker mode for Slice 2A.
pub const ALLOW_STUB_ENV: &str = "NEXUS_MCP_HUB_ALLOW_STUB";

/// `nexus mcp-hub <subcommand>`.
#[derive(Args, Debug)]
pub struct McpHubArgs {
    #[command(subcommand)]
    pub command: Option<McpHubCmd>,
}

#[derive(Subcommand, Debug)]
pub enum McpHubCmd {
    /// Run the per-machine MCP Hub server in the foreground.
    Run(McpHubRunArgs),
    /// Inspect MCP Hub configuration, vault backend, and default focus settings.
    Doctor(McpHubDoctorArgs),
    /// Grant an agent access to an MCP provider or tool (local human owner only).
    Grant {
        /// Durable `a_*` agent id or unique agent name.
        agent: String,
        /// Target: `*`, `<provider>`, or `<provider>/<tool>` (also accepts `<provider>__<tool>`).
        target: String,
        /// Optional audit note explaining why this grant was added.
        #[arg(long)]
        note: Option<String>,
        /// Compare-and-set revision guard.
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// Revoke (deny) an agent's access to an MCP provider or tool (local human owner only).
    Revoke {
        /// Durable `a_*` agent id or unique agent name.
        agent: String,
        /// Target: `*`, `<provider>`, or `<provider>/<tool>` (also accepts `<provider>__<tool>`).
        target: String,
        /// Optional audit note explaining why this access was revoked.
        #[arg(long)]
        note: Option<String>,
        /// Compare-and-set revision guard.
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// Reset (remove) explicit per-agent MCP grant override(s) back to default policy.
    Reset {
        /// Durable `a_*` agent id or unique agent name.
        agent: String,
        /// Optional single target (`*`, `<provider>`, or `<provider>/<tool>`). Omit to reset all.
        target: Option<String>,
        /// Compare-and-set revision guard.
        #[arg(long)]
        expected_revision: Option<u64>,
    },
    /// List Nexus-owned MCP access grants (optionally filtered by agent and/or provider).
    List {
        /// Optional `a_*` agent id or unique agent name filter.
        agent: Option<String>,
        /// Optional provider filter (e.g. `playwright`, `chrome_devtools`).
        #[arg(long)]
        provider: Option<String>,
    },
    /// Explain effective MCP provider/tool access for one agent ("why can't X see/call this tool?").
    Effective {
        /// Durable `a_*` agent id or unique agent name.
        agent: String,
    },
    /// Show recent Nexus MCP access grant audit entries.
    Audit {
        /// Maximum number of recent audit entries to return (1..=200).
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
    /// Fixed non-zero loopback TCP address to bind (`127.0.0.1:4102` by default; port 0 rejected).
    #[arg(long, default_value = DEFAULT_HUB_BIND)]
    pub bind: String,
    /// Nexus home directory for daemon IPC, Gateway discovery, and hub state (defaults to `$NEXUS_HOME`).
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    /// Explicit `nexus` binary path to execute in the service definition (defaults to current executable).
    #[arg(long)]
    pub binary: Option<PathBuf>,
    /// Disable automatic registration of the lazy shared Playwright browser pool.
    #[arg(long)]
    pub no_playwright: bool,
    /// Opt into the pinned, caller-fenced shared Chrome DevTools provider.
    #[arg(long)]
    pub chrome_devtools: bool,
}

#[derive(Args, Debug, Default)]
pub struct McpHubServiceHomeArgs {
    /// Nexus home directory to inspect for `mcp-hub/hub.json` (defaults to `$NEXUS_HOME`).
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct McpHubRunArgs {
    /// Loopback TCP address to bind (`127.0.0.1:4102` by default).
    #[arg(long, default_value = DEFAULT_HUB_BIND)]
    pub bind: String,
    /// Logical node name for this machine (defaults to hostname or `local`).
    #[arg(long)]
    pub node: Option<String>,
    /// Nexus home directory for daemon IPC and Gateway discovery (defaults to `$NEXUS_HOME`).
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    /// State directory for focus config, token digests, singleton lock, and `0600` admin token file.
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    /// Use the in-memory StubBrokerClient instead of LiveBrokerClient (dev/test only).
    #[arg(long)]
    pub allow_stub_broker: bool,
    /// Disable automatic registration of the lazy shared Playwright browser pool.
    #[arg(long)]
    pub no_playwright: bool,
    /// Override the executable used for the shared Playwright MCP server (defaults to `npx`).
    #[arg(long)]
    pub playwright_command: Option<String>,
    /// Override arguments passed to `--playwright-command` (repeatable).
    #[arg(long)]
    pub playwright_arg: Vec<String>,
    /// Opt into the pinned, caller-fenced shared Chrome DevTools provider.
    #[arg(long)]
    pub chrome_devtools: bool,
}

#[derive(Args, Debug)]
pub struct McpHubDoctorArgs {
    /// Nexus home directory for daemon IPC and Gateway discovery (defaults to `$NEXUS_HOME`).
    #[arg(long)]
    pub nexus_home: Option<PathBuf>,
    /// State directory to inspect (defaults to `$NEXUS_HOME/mcp-hub`).
    #[arg(long)]
    pub state_dir: Option<PathBuf>,
    /// Report stub mode instead of live mode (dev/test only).
    #[arg(long)]
    pub allow_stub_broker: bool,
}

pub fn default_state_dir() -> PathBuf {
    crate::daemon::lifecycle::nexus_home().join("mcp-hub")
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

/// Exclusive non-blocking singleton lock guarding `state_dir` ownership (`state_dir/hub.lock`).
pub struct StateDirLock {
    _file: File,
}

impl StateDirLock {
    pub fn try_acquire(state_dir: &Path) -> Result<Self, std::io::Error> {
        std::fs::create_dir_all(state_dir)?;
        let lock_path = state_dir.join("hub.lock");
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let file = opts.open(&lock_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: non-blocking advisory exclusive lock on an open file descriptor we own.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(Self { _file: file })
    }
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

/// Prepared, bound, and singleton-locked hub server ready to serve.
///
/// Exposed for integration testing of bind-before-publish, duplicate-start non-clobbering,
/// and graceful `SIGTERM` / shutdown cleanup.
pub struct BoundHubServer {
    pub hub: std::sync::Arc<McpHub>,
    pub listener: TcpListener,
    pub local_addr: SocketAddr,
    pub discovery_path: PathBuf,
    pub token_path: PathBuf,
    _state_lock: StateDirLock,
}

impl BoundHubServer {
    /// Acquire singleton lock + TCP listener bind FIRST, then construct `McpHub` and atomically
    /// publish `admin.token` and `hub.json`. Any earlier failure leaves existing files untouched.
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
                    "error: nexus mcp-hub must bind to a loopback address (got {bind_addr}); \
                     remote callers enter through the Gateway border"
                ),
            ));
        }
        let nexus_home = args
            .nexus_home
            .clone()
            .unwrap_or_else(crate::daemon::lifecycle::nexus_home);
        let state_dir = args
            .state_dir
            .clone()
            .unwrap_or_else(|| nexus_home.join("mcp-hub"));

        // Step 1: Acquire exclusive singleton lock on state_dir BEFORE touching any files.
        let state_lock = StateDirLock::try_acquire(&state_dir).map_err(|err| {
            (
                ExitCode::from(1),
                format!(
                    "error: another nexus mcp-hub instance already owns state dir '{}': {err}",
                    state_dir.display()
                ),
            )
        })?;

        // Step 2: Bind TCP listener BEFORE generating/publishing admin.token or hub.json.
        let listener = TcpListener::bind(bind_addr).await.map_err(|err| {
            (
                ExitCode::from(1),
                format!("error: failed to bind {bind_addr}: {err}"),
            )
        })?;
        let local_addr = listener.local_addr().unwrap_or(bind_addr);

        let admin_token = std::env::var("NEXUS_MCP_HUB_ADMIN_TOKEN")
            .ok()
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(generate_admin_token);
        let playwright = if args.no_playwright {
            None
        } else {
            let mut pw = PlaywrightPoolConfig::default_npx();
            if let Some(ref cmd) = args.playwright_command {
                pw.command = cmd.clone();
                pw.args = args.playwright_arg.clone();
            } else if !args.playwright_arg.is_empty() {
                pw.args = args.playwright_arg.clone();
            }
            Some(pw)
        };
        let config = HubConfig {
            node_name: args.node.clone().unwrap_or_else(default_node_name),
            bind_addr: local_addr,
            state_dir: Some(state_dir.clone()),
            admin_token: Some(admin_token.clone()),
            playwright,
            chrome_devtools: args
                .chrome_devtools
                .then(nexus_mcp_hub::chrome_pool::ChromePoolConfig::default_npx),
        };

        let live_broker = (!stub_broker_allowed(args.allow_stub_broker))
            .then(|| Arc::new(LiveBrokerClient::new(nexus_home)));
        let broker: Arc<dyn BrokerClient> = match &live_broker {
            Some(live) => Arc::clone(live) as Arc<dyn BrokerClient>,
            None => Arc::new(StubBrokerClient::new()),
        };

        // Step 3: Initialize McpHub (loads tokens.json / focus.json) BEFORE publishing files.
        let hub = McpHub::from_config_with_broker(&config, broker).map_err(|err| {
            (
                ExitCode::from(1),
                format!("error: failed to initialize MCP hub: {err}"),
            )
        })?;
        // T-1866 Slice 8: bridge enabled plugin `mcp.tools` through core's double-gating IPC.
        if let Some(live) = live_broker {
            hub.set_plugin_tools_bridge(Some(live));
        }

        // Step 4: Publish admin.token (0600) and hub.json (0600); propagate any publication error.
        let token_path = state_dir.join("admin.token");
        write_private_file_atomic(&token_path, admin_token.as_bytes()).map_err(|err| {
            (
                ExitCode::from(1),
                format!(
                    "error: failed to write hub admin token file '{}': {err}",
                    token_path.display()
                ),
            )
        })?;

        let discovery_path = state_dir.join("hub.json");
        let discovery_doc = json!({
            "pid": std::process::id(),
            "node": hub.node_name(),
            "brokerMode": hub.broker_mode(),
            "ready": true,
            "bindAddr": local_addr.to_string(),
            "mcpUrl": hub.mcp_url(),
            "adminBaseUrl": format!("http://{local_addr}"),
            "adminTokenPath": token_path,
        });
        let discovery_bytes = serde_json::to_vec_pretty(&discovery_doc).map_err(|err| {
            (
                ExitCode::from(1),
                format!("error: failed to serialize hub discovery doc: {err}"),
            )
        })?;
        write_private_file_atomic(&discovery_path, &discovery_bytes).map_err(|err| {
            (
                ExitCode::from(1),
                format!(
                    "error: failed to write hub discovery file '{}': {err}",
                    discovery_path.display()
                ),
            )
        })?;

        Ok(Self {
            hub,
            listener,
            local_addr,
            discovery_path,
            token_path,
            _state_lock: state_lock,
        })
    }

    pub async fn serve_until(
        self,
        shutdown_signal: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<(), std::io::Error> {
        let discovery_path = self.discovery_path.clone();
        let res = self.hub.serve(self.listener, shutdown_signal).await;
        // Remove hub.json while still holding _state_lock.
        let _ = std::fs::remove_file(&discovery_path);
        drop(self._state_lock);
        res
    }
}

pub async fn run(args: McpHubArgs, json_mode: bool) -> ExitCode {
    match args.command.unwrap_or(McpHubCmd::Run(McpHubRunArgs {
        bind: DEFAULT_HUB_BIND.to_string(),
        node: None,
        nexus_home: None,
        state_dir: None,
        allow_stub_broker: false,
        no_playwright: false,
        playwright_command: None,
        playwright_arg: Vec::new(),
        chrome_devtools: false,
    })) {
        McpHubCmd::Run(run_args) => run_server(run_args).await,
        McpHubCmd::Doctor(doc_args) => run_doctor(doc_args, json_mode),
        McpHubCmd::Grant {
            agent,
            target,
            note,
            expected_revision,
        } => {
            run_grant_mutation(
                nexus_store::command_kinds::mcp_hub::GRANT,
                McpGrantSetRequest {
                    agent,
                    target,
                    note,
                    expected_revision,
                },
                json_mode,
            )
            .await
        }
        McpHubCmd::Revoke {
            agent,
            target,
            note,
            expected_revision,
        } => {
            run_grant_mutation(
                nexus_store::command_kinds::mcp_hub::REVOKE,
                McpGrantSetRequest {
                    agent,
                    target,
                    note,
                    expected_revision,
                },
                json_mode,
            )
            .await
        }
        McpHubCmd::Reset {
            agent,
            target,
            expected_revision,
        } => {
            run_grant_reset(
                McpGrantResetRequest {
                    agent,
                    target,
                    expected_revision,
                },
                json_mode,
            )
            .await
        }
        McpHubCmd::List { agent, provider } => {
            run_grant_list(McpGrantListRequest { agent, provider }, json_mode).await
        }
        McpHubCmd::Effective { agent } => {
            run_grant_effective(McpGrantEffectiveRequest { agent }, json_mode).await
        }
        McpHubCmd::Audit { limit } => {
            run_grant_audit(McpGrantAuditRequest { limit }, json_mode).await
        }
        McpHubCmd::Install(install_args) => run_install(install_args, json_mode).await,
        McpHubCmd::Uninstall => run_uninstall(json_mode),
        McpHubCmd::Start(home_args) => run_service_start(home_args, false, json_mode).await,
        McpHubCmd::Stop => run_service_stop(json_mode),
        McpHubCmd::Restart(home_args) => run_service_start(home_args, true, json_mode).await,
        McpHubCmd::Status(home_args) => run_service_status(home_args, json_mode),
    }
}

fn effect_label(effect: McpGrantEffect) -> &'static str {
    match effect {
        McpGrantEffect::Allow => "allow",
        McpGrantEffect::Deny => "deny",
    }
}

fn agent_display(agent_id: &str, agent_name: Option<&str>) -> String {
    match agent_name {
        Some(name) if !name.is_empty() => format!("{name} ({agent_id})"),
        _ => agent_id.to_string(),
    }
}

async fn run_grant_mutation(kind: &str, req: McpGrantSetRequest, json_mode: bool) -> ExitCode {
    let client = match StoreClient::from_config().await {
        Ok(c) => c,
        Err(e) => {
            return finish_with::<McpGrantMutationResponse>(Err(e), json_mode, |_| String::new())
        }
    };
    let res: Result<McpGrantMutationResponse, _> = client.command(kind, &req).await;
    finish_with(res, json_mode, |r| {
        let who = agent_display(&r.entry.agent_id, r.entry.agent_name.as_deref());
        let verb = if r.changed { "updated" } else { "unchanged" };
        format!(
            "{} {} {} (rev {}, {verb})",
            effect_label(r.entry.effect),
            who,
            r.entry.target,
            r.revision
        )
    })
}

async fn run_grant_reset(req: McpGrantResetRequest, json_mode: bool) -> ExitCode {
    let client = match StoreClient::from_config().await {
        Ok(c) => c,
        Err(e) => {
            return finish_with::<McpGrantResetResponse>(Err(e), json_mode, |_| String::new())
        }
    };
    let res: Result<McpGrantResetResponse, _> = client
        .command(nexus_store::command_kinds::mcp_hub::RESET, &req)
        .await;
    finish_with(res, json_mode, |r| {
        let who = agent_display(&r.agent_id, r.agent_name.as_deref());
        format!(
            "reset {} ({} override(s) removed, rev {})",
            who, r.removed_count, r.revision
        )
    })
}

async fn run_grant_list(req: McpGrantListRequest, json_mode: bool) -> ExitCode {
    let client = match StoreClient::from_config().await {
        Ok(c) => c,
        Err(e) => return finish_with::<McpGrantListResponse>(Err(e), json_mode, |_| String::new()),
    };
    let res: Result<McpGrantListResponse, _> = client
        .command(nexus_store::command_kinds::mcp_hub::LIST, &req)
        .await;
    finish_with(res, json_mode, |r| {
        let mut lines = vec![format!(
            "mcp-hub grants (rev {}, default={})",
            r.revision, r.default_policy
        )];
        if r.grants.is_empty() {
            lines.push("  (no explicit overrides)".into());
        } else {
            for g in &r.grants {
                let who = agent_display(&g.agent_id, g.agent_name.as_deref());
                let note = g
                    .note
                    .as_deref()
                    .map(|n| format!(" — {n}"))
                    .unwrap_or_default();
                lines.push(format!(
                    "  {}  {}  {}  (by {}){note}",
                    effect_label(g.effect),
                    who,
                    g.target,
                    g.updated_by
                ));
            }
        }
        lines.join("\n")
    })
}

async fn run_grant_effective(req: McpGrantEffectiveRequest, json_mode: bool) -> ExitCode {
    let client = match StoreClient::from_config().await {
        Ok(c) => c,
        Err(e) => {
            return finish_with::<McpGrantEffectiveResponse>(Err(e), json_mode, |_| String::new())
        }
    };
    let res: Result<McpGrantEffectiveResponse, _> = client
        .command(nexus_store::command_kinds::mcp_hub::EFFECTIVE, &req)
        .await;
    finish_with(res, json_mode, |r| {
        let who = agent_display(&r.agent_id, r.agent_name.as_deref());
        let mut lines = vec![format!(
            "effective mcp-hub access for {} (origin={}, rev {}, default={})",
            who, r.origin, r.revision, r.default_policy
        )];
        if r.providers.is_empty() {
            lines.push("  (no live hub providers reported)".into());
        }
        for p in &r.providers {
            let status = if p.allowed { "allow" } else { "deny" };
            let matched = p
                .matched_target
                .as_deref()
                .map(|m| format!(" [{m}]"))
                .unwrap_or_default();
            lines.push(format!(
                "  provider {} -> {status} ({}{matched})",
                p.provider_id, p.reason
            ));
            for t in &p.tools {
                let ts = if t.allowed { "allow" } else { "deny" };
                let tm = t
                    .matched_target
                    .as_deref()
                    .map(|m| format!(" [{m}]"))
                    .unwrap_or_default();
                lines.push(format!(
                    "    tool {}/{} -> {ts} ({}{tm})",
                    p.provider_id, t.tool_id, t.reason
                ));
            }
        }
        lines.join("\n")
    })
}

async fn run_grant_audit(req: McpGrantAuditRequest, json_mode: bool) -> ExitCode {
    let client = match StoreClient::from_config().await {
        Ok(c) => c,
        Err(e) => {
            return finish_with::<McpGrantAuditResponse>(Err(e), json_mode, |_| String::new())
        }
    };
    let res: Result<McpGrantAuditResponse, _> = client
        .command(nexus_store::command_kinds::mcp_hub::AUDIT, &req)
        .await;
    finish_with(res, json_mode, |r| {
        let mut lines = vec![format!("mcp-hub grant audit (rev {})", r.revision)];
        if r.entries.is_empty() {
            lines.push("  (no audit entries)".into());
        } else {
            for e in &r.entries {
                let who = agent_display(&e.agent_id, e.agent_name.as_deref());
                let target = e.target.as_deref().unwrap_or("*");
                lines.push(format!(
                    "  rev {}  {}  {}  {}  by {}",
                    e.revision, e.op, who, target, e.actor
                ));
            }
        }
        lines.join("\n")
    })
}

fn render_service_error(err: &str, json_mode: bool) -> ExitCode {
    if json_mode {
        println!("{}", json!({ "ok": false, "error": err }));
    } else {
        eprintln!("error: {err}");
    }
    ExitCode::from(1)
}

fn render_service_status(
    st: &crate::mcp_hub_service::McpHubServiceStatus,
    json_mode: bool,
) -> ExitCode {
    if json_mode {
        println!(
            "{}",
            serde_json::to_string_pretty(st).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        println!("nexus mcp-hub service");
        println!("  installed: {}", st.installed);
        println!("  running: {}", st.running);
        println!("  ready: {}", st.ready);
        if let Some(pid) = st.pid {
            println!("  pid: {pid}");
        }
        if let Some(ref bind) = st.bind_addr {
            println!("  bind_addr: {bind}");
        }
        if let Some(ref url) = st.mcp_url {
            println!("  mcp_url: {url}");
        }
        if let Some(ref mode) = st.broker_mode {
            println!("  broker_mode: {mode}");
        }
        println!("  definition: {}", st.definition_path.display());
    }
    ExitCode::SUCCESS
}

async fn run_install(args: McpHubInstallArgs, json_mode: bool) -> ExitCode {
    let opts = crate::mcp_hub_service::McpHubServiceInstallOptions {
        bind: args.bind,
        nexus_home: args.nexus_home,
        binary: args.binary,
        no_playwright: args.no_playwright,
        chrome_devtools: args.chrome_devtools,
    };
    match crate::mcp_hub_service::install(opts).await {
        Ok(st) => render_service_status(&st, json_mode),
        Err(err) => render_service_error(&err, json_mode),
    }
}

fn run_uninstall(json_mode: bool) -> ExitCode {
    match crate::mcp_hub_service::uninstall() {
        Ok(()) => {
            if json_mode {
                println!("{}", json!({ "installed": false }));
            } else {
                println!("Nexus MCP Hub service removed");
            }
            ExitCode::SUCCESS
        }
        Err(err) => render_service_error(&err, json_mode),
    }
}

async fn run_service_start(
    args: McpHubServiceHomeArgs,
    restart: bool,
    json_mode: bool,
) -> ExitCode {
    let res = if restart {
        crate::mcp_hub_service::restart(args.nexus_home.as_deref()).await
    } else {
        crate::mcp_hub_service::start(args.nexus_home.as_deref()).await
    };
    match res {
        Ok(st) => render_service_status(&st, json_mode),
        Err(err) => render_service_error(&err, json_mode),
    }
}

fn run_service_stop(json_mode: bool) -> ExitCode {
    match crate::mcp_hub_service::stop() {
        Ok(()) => {
            if json_mode {
                println!("{}", json!({ "service": "stopped", "installed": true }));
            } else {
                println!("Nexus MCP Hub service stopped");
            }
            ExitCode::SUCCESS
        }
        Err(err) => render_service_error(&err, json_mode),
    }
}

fn run_service_status(args: McpHubServiceHomeArgs, json_mode: bool) -> ExitCode {
    let st = crate::mcp_hub_service::status(args.nexus_home.as_deref());
    render_service_status(&st, json_mode)
}

fn install_shutdown_signal() -> impl std::future::Future<Output = ()> + Send + 'static {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        // Register OS signal handlers BEFORE `BoundHubServer::prepare` publishes `hub.json`,
        // eliminating the race where an immediate SIGTERM/SIGINT hits default SIG_DFL.
        let sigterm = signal(SignalKind::terminate()).ok();
        let sigint = signal(SignalKind::interrupt()).ok();
        async move {
            match (sigterm, sigint) {
                (Some(mut term), Some(mut int)) => {
                    tokio::select! {
                        _ = term.recv() => {}
                        _ = int.recv() => {}
                    }
                }
                (Some(mut term), None) => {
                    let _ = term.recv().await;
                }
                (None, Some(mut int)) => {
                    let _ = int.recv().await;
                }
                (None, None) => {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        async move {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

async fn run_server(args: McpHubRunArgs) -> ExitCode {
    nexus_common::init_tracing();

    let nexus_home = args
        .nexus_home
        .clone()
        .unwrap_or_else(crate::daemon::lifecycle::nexus_home);
    let logs_dir = nexus_store::nexus_logs_dir(&nexus_home);
    let node_id = args
        .node
        .clone()
        .or_else(|| nexus_common::derive_node_id().ok())
        .unwrap_or_else(|| "local".into());
    let _logs_db_writer =
        nexus_store::spawn_logs_db_writer(logs_dir, "mcp-hub", node_id.clone());
    nexus_common::register_structured_log_sink("mcp-hub", node_id, _logs_db_writer.sink());

    let shutdown = install_shutdown_signal();
    let bound = match BoundHubServer::prepare(&args).await {
        Ok(b) => b,
        Err((code, msg)) => {
            eprintln!("{msg}");
            return code;
        }
    };
    tracing::info!(
        target: "nexus::mcp_hub",
        component = "mcp-hub",
        event = "mcp_hub.boot.ready",
        outcome = "ok",
        local_addr = %bound.local_addr,
        node = bound.hub.node_name(),
        broker_mode = bound.hub.broker_mode().as_str(),
        vault = bound.hub.vault().backend_name(),
        vault_ready = bound.hub.vault().available(),
        discovery = %bound.discovery_path.display(),
        "nexus mcp-hub listening"
    );

    match bound.serve_until(shutdown).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: mcp-hub exited with error: {err}");
            ExitCode::from(1)
        }
    }
}

fn run_doctor(args: McpHubDoctorArgs, json_mode: bool) -> ExitCode {
    let nexus_home = args
        .nexus_home
        .unwrap_or_else(crate::daemon::lifecycle::nexus_home);
    let state_dir = args.state_dir.unwrap_or_else(|| nexus_home.join("mcp-hub"));
    let broker_mode = if stub_broker_allowed(args.allow_stub_broker) {
        BrokerMode::Stub
    } else {
        BrokerMode::Live
    };
    let defaults = FocusDefaults::default();
    let bus_tools: Vec<String> = NexusBusProvider::tool_specs()
        .into_iter()
        .map(|t| t.wire_name)
        .collect();
    let vault = open_default_vault(Some(&state_dir)).unwrap_or_else(|err| {
        std::sync::Arc::new(nexus_mcp_hub::vault::UnavailableVault::new(err.to_string()))
    });
    let report = json!({
        "nexusHome": nexus_home,
        "stateDir": state_dir,
        "defaultBind": DEFAULT_HUB_BIND,
        "brokerMode": broker_mode,
        "stubOptInFlag": "--allow-stub-broker",
        "vaultBackend": vault.backend_name(),
        "vaultReady": vault.available(),
        "strictFocus": defaults.strict_focus,
        "defaultEnabledProviders": defaults.enabled_providers,
        "defaultDisabledProviders": defaults.disabled_providers,
        "builtinBusTools": bus_tools,
    });
    if json_mode {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_else(|_| report.to_string())
        );
    } else {
        println!("nexus mcp-hub doctor");
        println!("  nexus_home: {}", nexus_home.display());
        println!("  state_dir: {}", state_dir.display());
        println!("  default_bind: {DEFAULT_HUB_BIND}");
        println!("  broker_mode: {}", broker_mode.as_str());
        println!(
            "  vault_backend: {} (ready={})",
            vault.backend_name(),
            vault.available()
        );
        println!(
            "  focus_mode: {} (enabled={:?}, disabled={:?})",
            if defaults.strict_focus {
                "strict"
            } else {
                "soft"
            },
            defaults.enabled_providers,
            defaults.disabled_providers,
        );
        println!(
            "  builtin_bus_tools ({}): {}",
            bus_tools.len(),
            bus_tools.join(", ")
        );
    }
    ExitCode::SUCCESS
}
