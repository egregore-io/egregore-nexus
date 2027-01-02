//! The `nexus` CLI: the clap subcommand tree, global flags, and the `run` entrypoint. Local
//! write/control commands use [`store_client::StoreClient`] to enqueue daemon-executed command
//! intents, reads use [`read_client::ReadClient`], and terminal attach resolves local headed
//! runtime descriptors from store state. Identity is implicit — there is no `--from` and no ids.

pub mod ambient;
pub mod commands;
pub mod external_subcommand;
#[doc(hidden)]
pub mod gateway_read_client;
pub mod plugin_registry;
pub mod qr;
pub mod read_client;
pub mod render;
pub mod store_client;

use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use nexus_contracts::{Ack, ContractError};

use read_client::ReadClient;
use store_client::StoreClient;

const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("NEXUS_BUILD_REVISION"), ")");

/// The `nexus` CLI root.
#[derive(Parser, Debug)]
#[command(
    name = "nexus",
    version,
    long_version = LONG_VERSION,
    about = "Nexus — the agent's deliberate outbound bus"
)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalFlags,
    #[command(subcommand)]
    pub command: Command,
}

/// Flags available on every command.
#[derive(Args, Debug, Clone)]
pub struct GlobalFlags {
    /// Emit machine-readable JSON instead of a human table.
    #[arg(long, global = true)]
    pub json: bool,
    /// Suppress non-essential output.
    #[arg(short, long, global = true)]
    pub quiet: bool,
}

/// The full command surface. The `daemon` subcommand is owned by `main.rs` and is intentionally absent here.
#[derive(Subcommand, Debug)]
pub enum Command {
    // lifecycle (§2)
    Launch(commands::lifecycle::LaunchArgs),
    /// Internal: bind an ALREADY-RUNNING harness process to the bus. Registration alone creates
    /// no inbound delivery path (no adapter) — humans use `nexus launch`. Kept only for the
    /// daemon-installed `.nexus/bootstrap-register.sh` SessionStart hook, hence hidden.
    #[command(hide = true)]
    Register(commands::lifecycle::RegisterArgs),
    Whoami,
    /// Find the ID behind a name: a person, agent, thread, group or topic (`name@computer` for a linked one).
    Resolve(commands::resolve::ResolveArgs),
    /// Rename yourself on the bus (`nexus rename <new>`).
    Rename(commands::lifecycle::RenameArgs),
    // interactive attach
    /// Bring a stopped runtime back (headed or headless ACP) using its stored transport, mode, and native resume id, without attaching.
    Resume(commands::resume::ResumeArgs),
    /// Restart an agent runtime in place over the daemon's own socket (same identity, conversation, grants, and waiting messages).
    Restart(commands::restart::RestartArgs),
    /// Switch a registered runtime between headed (PTY) and headless (ACP) modes in place without changing its identity or conversation.
    Switch(commands::switch::SwitchArgs),
    Attach(commands::attach::AttachArgs),
    /// Attach the terminal (raw mode) to a daemon-owned PTY session (`nexus pty-attach <session>`),
    /// the operator-facing twin of `attach`, for the native harness TUI.
    PtyAttach(commands::pty_attach::PtyAttachArgs),
    /// Hidden plumbing: raw-mode socket terminal for a raw daemon-owned PTY runtime.
    #[command(hide = true, name = "terminal-client")]
    TerminalClient(commands::terminal_client::TerminalClientArgs),
    // discover (§3)
    Members(commands::discover::MembersArgs),
    /// Messaging: send, read, search, listen, and topic subscriptions (`nexus msg <command>`).
    #[command(subcommand)]
    Msg(MsgCmd),
    /// Register consumers, send opaque bytes, lease/ack deliveries and manage dead letters.
    Bus(commands::bus::BusArgs),
    // Pre-1.0 flat messaging commands. Hidden aliases of `nexus msg <command>` (and
    // `nexus thread list` for `threads`) so existing skills, hooks, scripts, and Lens keep working.
    #[command(hide = true)]
    Threads(commands::discover::ThreadsArgs),
    #[command(hide = true)]
    Topics(commands::discover::TopicsArgs),
    #[command(hide = true)]
    Dm(commands::send::DmArgs),
    #[command(hide = true)]
    Post(commands::send::PostArgs),
    #[command(hide = true)]
    Reply(commands::send::ReplyArgs),
    #[command(hide = true)]
    Publish(commands::send::PublishArgs),
    #[command(hide = true)]
    Send(commands::send::SendArgs),
    #[command(hide = true)]
    Notify(commands::notify::NotifyArgs),
    // threads (§5)
    #[command(subcommand)]
    Thread(commands::threads::ThreadCmd),
    // notification sources (§notification-sources)
    #[command(subcommand)]
    Source(commands::source::SourceCmd),
    /// Push an event from a registered source (`nexus push <source> [-m body | --json | <stdin>]`).
    Push(commands::source::PushArgs),
    // presence (§6)
    Status(commands::presence::StatusArgs),
    #[command(hide = true)]
    Subscribe(commands::presence::SubscribeArgs),
    #[command(hide = true)]
    Unsubscribe(commands::presence::UnsubscribeArgs),
    #[command(hide = true)]
    Search(commands::memory::SearchArgs),
    #[command(hide = true)]
    History(commands::memory::HistoryArgs),
    #[command(hide = true)]
    Read(commands::memory::ReadArgs),
    // admin (§8)
    #[command(subcommand)]
    Admin(commands::admin::AdminCmd),
    // agents roster (§3-ext)
    #[command(subcommand)]
    Agents(commands::agents::AgentsCmd),
    /// Manage and inspect separately installed Nexus plugins.
    #[command(name = "plugins", alias = "plugin", subcommand)]
    Plugin(commands::plugin::PluginCmd),
    /// Manage the separately installed Nexus REST/WebSocket gateway.
    #[command(subcommand)]
    Gateway(commands::gateway::GatewayCmd),
    /// Manage peer links with other Nexus nodes.
    #[command(subcommand)]
    Link(commands::link::LinkCmd),
    /// Manage paired owner devices for remote Nexus access.
    #[command(subcommand)]
    Device(commands::device::DeviceCmd),
    /// Manage remote device access policy on the local Gateway.
    #[command(name = "remote-access", subcommand)]
    RemoteAccess(commands::remote_access::RemoteAccessCmd),
    /// Manage the on-demand Nexus browser console.
    #[command(subcommand)]
    Webconsole(commands::webconsole::WebconsoleCmd),
    /// Update the facets owned by this Nexus installation.
    Update(commands::update::UpdateArgs),
    #[command(hide = true)]
    Listen(commands::listen::ListenArgs),
    // MCP stdio server: exposes bus tools to agents (§10)
    Mcp(commands::mcp::McpArgs),
    /// Streamable HTTP MCP stdio proxy to the local Nexus MCP Hub.
    #[command(name = "mcp-proxy")]
    McpProxy(commands::mcp_proxy::McpProxyArgs),
    /// Connect external desktop-app agents (OpenCode, Codex, Claude Desktop) to Nexus.
    #[command(subcommand)]
    Desktop(commands::desktop::DesktopCmd),
    /// Read, filter, tail, and archive unified Nexus structured logs (`$NEXUS_HOME/logs/logs.db`).
    Logs(commands::logs::LogsArgs),
    /// Preflight health check (checks daemon, PATH tools, and agents missing linked accounts).
    Doctor(crate::daemon::lifecycle::DoctorArgs),
}

/// `nexus msg <command>`: every messaging command. Flags and output match the hidden pre-1.0 flat
/// forms (`nexus dm`, `nexus read`, ...), which dispatch here.
#[derive(Subcommand, Debug)]
pub enum MsgCmd {
    // send (§4)
    Dm(commands::send::DmArgs),
    Post(commands::send::PostArgs),
    Reply(commands::send::ReplyArgs),
    Publish(commands::send::PublishArgs),
    Send(commands::send::SendArgs),
    /// Send stdin to an exact ID, never to a name. For commands that programs build.
    SendTo(commands::send::SendToArgs),
    /// Deliver one notification to an agent id/name, group, or thread.
    Notify(commands::notify::NotifyArgs),
    // memory (§7)
    /// Read one full message body by id (`nexus msg read <message-id>`).
    Read(commands::memory::ReadArgs),
    History(commands::memory::HistoryArgs),
    Search(commands::memory::SearchArgs),
    // reach-the-daemon: the agent's drain loop (§9)
    Listen(commands::listen::ListenArgs),
    // discover (§3)
    /// List threads; alias of `nexus thread list`.
    Threads(commands::discover::ThreadsArgs),
    Topics(commands::discover::TopicsArgs),
    // presence (§6)
    Subscribe(commands::presence::SubscribeArgs),
    Unsubscribe(commands::presence::UnsubscribeArgs),
}

/// Parse the `nexus` CLI while dynamically appending any ENABLED plugins' manifest-declared
/// CLI commands to `nexus --help` / `nexus -h` / `nexus help` (T-1866 Slice 8b).
pub fn parse_cli_with_plugin_help(nexus_home: &std::path::Path) -> Cli {
    use clap::{CommandFactory, FromArgMatches};

    let mut cmd = Cli::command();
    if let Some(plugin_help) = external_subcommand::format_plugin_commands_help(nexus_home) {
        cmd = cmd.after_help(plugin_help);
    }
    let matches = cmd.get_matches();
    match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(err) => err.exit(),
    }
}

/// Parse → build DTO → dispatch through the store/read clients → render. Returns the process exit
/// code.
pub async fn run(cli: Cli) -> ExitCode {
    let json = cli.global.json;
    match cli.command {
        Command::Launch(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::lifecycle::launch(&store, &read, a, json).await
        }
        Command::Register(a) => match resolve_store_client().await {
            Ok(store) => commands::lifecycle::register(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Whoami => match resolve_read_client().await {
            Ok(read) => commands::lifecycle::whoami(&read, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Resolve(a) => match resolve_read_client().await {
            Ok(read) => commands::resolve::resolve(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Rename(a) => match resolve_store_client().await {
            Ok(store) => commands::lifecycle::rename(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Attach(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::attach::attach(&store, &read, a, json).await
        }
        Command::Resume(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::resume::resume(&store, &read, a, json).await
        }
        Command::Restart(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::restart::restart(&store, &read, a, json).await
        }
        Command::Switch(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::switch::switch(&store, &read, a, json).await
        }
        Command::TerminalClient(a) => commands::terminal_client::terminal_client(a).await,
        Command::PtyAttach(a) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::pty_attach::pty_attach(&store, &read, a).await
        }
        Command::Msg(c) => run_msg(c, json).await,
        Command::Bus(args) => render::finish(args.run().await, json),
        Command::Members(a) => match resolve_read_client().await {
            Ok(read) => commands::discover::members(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Threads(a) => run_msg(MsgCmd::Threads(a), json).await,
        Command::Topics(a) => run_msg(MsgCmd::Topics(a), json).await,
        Command::Dm(a) => run_msg(MsgCmd::Dm(a), json).await,
        Command::Post(a) => run_msg(MsgCmd::Post(a), json).await,
        Command::Reply(a) => run_msg(MsgCmd::Reply(a), json).await,
        Command::Publish(a) => run_msg(MsgCmd::Publish(a), json).await,
        Command::Send(a) => run_msg(MsgCmd::Send(a), json).await,
        Command::Notify(a) => run_msg(MsgCmd::Notify(a), json).await,
        Command::Thread(c) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::threads::run_store(&store, &read, c, json).await
        }
        Command::Source(c) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::source::run(&store, &read, c, json).await
        }
        Command::Push(a) => match resolve_store_client().await {
            Ok(store) => commands::source::push(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Status(a) => match resolve_store_client().await {
            Ok(store) => commands::presence::status(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Subscribe(a) => run_msg(MsgCmd::Subscribe(a), json).await,
        Command::Unsubscribe(a) => run_msg(MsgCmd::Unsubscribe(a), json).await,
        Command::Search(a) => run_msg(MsgCmd::Search(a), json).await,
        Command::History(a) => run_msg(MsgCmd::History(a), json).await,
        Command::Read(a) => run_msg(MsgCmd::Read(a), json).await,
        // Script management and mint inspection are operator-only and talk to the daemon as the
        // local operator, so they never resolve an agent store client.
        Command::Admin(commands::admin::AdminCmd::Scripts(args)) => {
            commands::admin_scripts::run_args(args, json).await
        }
        Command::Admin(commands::admin::AdminCmd::Mint(args)) => {
            commands::admin_mint::run_args(args, json).await
        }
        Command::Admin(commands::admin::AdminCmd::IdentityAudit { limit }) => {
            commands::admin_scripts::run_identity_audit(limit, json).await
        }
        Command::Admin(commands::admin::AdminCmd::Catalog { cmd }) => match cmd {
            commands::admin::AdminCatalogCmd::Refresh { harness, account } => {
                commands::admin_scripts::run_catalog_refresh(harness, account, json).await
            }
        },
        Command::Admin(c) => match resolve_store_client().await {
            Ok(store) => commands::admin::run(&store, c, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        Command::Agents(c) => {
            let store = match resolve_store_client().await {
                Ok(store) => store,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            let read = match resolve_read_client().await {
                Ok(read) => read,
                Err(e) => return render::finish::<serde_json::Value>(Err(e), json),
            };
            commands::agents::run(&store, &read, c, json).await
        }
        Command::Plugin(c) => commands::plugin::run(c, json).await,
        Command::Gateway(c) => commands::gateway::run(c, json).await,
        Command::Link(c) => commands::link::run(c, json).await,
        Command::Device(c) => commands::device::run(c, json).await,
        Command::RemoteAccess(c) => commands::remote_access::run(c, json).await,
        Command::Webconsole(c) => commands::webconsole::run(c, json).await,
        Command::Update(a) => commands::update::run(a, json).await,
        Command::Listen(a) => run_msg(MsgCmd::Listen(a), json).await,
        Command::Mcp(a) => commands::mcp::run_mcp(a).await,
        Command::McpProxy(a) => commands::mcp_proxy::run_mcp_proxy(a).await,
        Command::Desktop(c) => commands::desktop::run(c, json).await,
        Command::Logs(a) => commands::logs::run(a, json).await,
        Command::Doctor(a) => crate::daemon::lifecycle::run_doctor(a).await,
    }
}

/// Dispatch one messaging command. Both `nexus msg <command>` and the hidden flat aliases land here.
async fn run_msg(cmd: MsgCmd, json: bool) -> ExitCode {
    match cmd {
        MsgCmd::Dm(a) => match resolve_store_client().await {
            Ok(store) => commands::send::dm(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Post(a) => match resolve_store_client().await {
            Ok(store) => commands::send::post(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Reply(a) => match resolve_store_client().await {
            Ok(store) => commands::send::reply(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Publish(a) => match resolve_store_client().await {
            Ok(store) => commands::send::publish(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Send(a) => match resolve_store_client().await {
            Ok(store) => commands::send::send(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::SendTo(a) => match resolve_store_client().await {
            Ok(store) => commands::send::send_to(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Notify(a) => match resolve_store_client().await {
            Ok(store) => commands::notify::notify(&store, a, json).await,
            Err(e) => render::finish::<Ack>(Err(e), json),
        },
        MsgCmd::Read(a) => match resolve_read_client().await {
            Ok(read) => commands::memory::read(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::History(a) => match resolve_read_client().await {
            Ok(read) => commands::memory::history(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Search(a) => match resolve_read_client().await {
            Ok(read) => commands::memory::search(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Listen(a) => match resolve_store_client().await {
            Ok(store) => commands::listen::listen(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Threads(a) => match resolve_read_client().await {
            Ok(read) => commands::discover::threads(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Topics(a) => match resolve_read_client().await {
            Ok(read) => commands::discover::topics(&read, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Subscribe(a) => match resolve_store_client().await {
            Ok(store) => commands::presence::subscribe(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
        MsgCmd::Unsubscribe(a) => match resolve_store_client().await {
            Ok(store) => commands::presence::unsubscribe(&store, a, json).await,
            Err(e) => render::finish::<serde_json::Value>(Err(e), json),
        },
    }
}

async fn resolve_store_client() -> Result<StoreClient, ContractError> {
    StoreClient::from_config().await
}

async fn resolve_read_client() -> Result<ReadClient, ContractError> {
    ReadClient::from_config().await
}

#[cfg(test)]
#[path = "../../tests/unit/cli_scaffold.rs"]
mod cli_scaffold_contracts;
