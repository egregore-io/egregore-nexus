//! `nexus mcp` — MCP stdio server exposing the Nexus bus tools to agents.
//!
//! Speaks JSON-RPC 2.0 over stdin/stdout with **Content-Length LSP-style framing**:
//!
//! ```text
//! Content-Length: <N>\r\n
//! \r\n
//! <N bytes of JSON>
//! ```
//!
//! This matches the MCP stdio transport specification and is the framing used by clients
//! (e.g. Claude Code's MCP host). The server handles:
//!
//! - `initialize` → server info + capabilities(tools)
//! - `notifications/initialized` → ignored (notification, no response)
//! - `tools/list` → the bus tool registry (from `tools::registry()`)
//! - `tools/call {name, arguments}` → dispatches via `tools::dispatch()` to store-backed read views
//!   or daemon-managed command intents
//!
//! The MCP server uses [`crate::cli::read_client::ReadClient`] for read-only tools and
//! [`crate::cli::store_client::StoreClient`] for mutating tools.

pub mod channel;
pub mod tools;

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Args;
use serde_json::{json, Value};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::sync::{watch, Mutex};

use nexus_common::now;
use nexus_contracts::{
    codes, ContractError, DaemonIpcCall, DaemonIpcRequest, HarnessId, Kind, RegisterRequest,
    RegisterResponse, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;

use crate::cli::read_client::ReadClient;
use crate::cli::store_client::StoreClient;

use self::channel::{
    run_channel_push_loop, ChannelDeliveryGate, ChannelLoopConfig, ACK_MESSAGE_ID_ARG,
    CHANNEL_ACK_TOOL_NAME, CHANNEL_CAPABILITY_KEY, CHANNEL_INSTRUCTIONS,
};

/// `nexus mcp --as <name> --project <project>`.
#[derive(Args, Debug)]
pub struct McpArgs {
    /// The agent's name to register on the bus.
    #[arg(long = "as", value_name = "NAME")]
    pub name: String,
    /// The project to associate this agent with.
    #[arg(long)]
    pub project: String,
    /// Existing session key to resume. Omit for a standalone MCP helper (`mcp:<name>`).
    #[arg(long = "client-key", value_name = "KEY")]
    pub client_key: Option<String>,
    /// Harness label for a resumed agent identity (`claude`, `codex`, `opencode`, `hermes`, `pi`, `other`).
    #[arg(long, value_name = "AGENT")]
    pub agent: Option<String>,
    /// Disable automatic external session registration when connecting as a standalone MCP server.
    #[arg(long = "no-auto-register")]
    pub no_auto_register: bool,
    /// Opt in to Claude Code Channels capability declaration and inbound message push.
    ///
    /// Disabled by default so ordinary tools-only MCP clients never subscribe to or consume the
    /// caller's inbox. When enabled, pushed notifications remain unacked until confirmed by exact
    /// `message_id` via `channel_ack` or `ack_message_id` on `dm`/`post`/`reply`.
    #[arg(long = "channel")]
    pub channel: bool,
}

/// Instructions delivered in MCP `initialize` for desktop/external sessions.
pub(crate) const DESKTOP_MCP_INSTRUCTIONS: &str = "You are connected to the Nexus bus via the nexus-bus MCP server. Use `dm`, `reply`, `post`, `members`, `threads`, and `read` to communicate. If your desktop app does not push incoming Nexus messages automatically, check `inbox` or run `nexus desktop bridge --mode watch` as a watcher fallback.";

/// Instructions delivered in MCP `initialize` for daemon-managed agent sessions.
pub(crate) const MANAGED_MCP_INSTRUCTIONS: &str = "You are connected to the Nexus bus as a daemon-managed agent via the nexus-bus MCP server. Your identity is already bound and inbound bus messages arrive automatically inside <nexus ...> tags (no bus messages wait to be polled at startup; do not call `whoami`, `register`, or `inbox`). Answer plain untagged operator chat directly in plain text; use `reply`, `dm`, `post`, `read`, `members`, and `threads` when answering <nexus ...> traffic or contacting other participants.";

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LegacyMcpIdentityRequest {
    pub name: String,
    pub project: String,
    pub agent: Option<String>,
    /// Deprecated wire field retained for compatibility; never used as Nexus authentication.
    pub claude_session_id: Option<String>,
}

pub(crate) async fn resolve_legacy_mcp_identity_in_daemon(
    request: LegacyMcpIdentityRequest,
    store: &Store,
) -> RegisterRequest {
    let args = McpArgs {
        name: request.name,
        project: request.project,
        client_key: None,
        agent: request.agent,
        no_auto_register: false,
        channel: false,
    };
    mcp_identity_for_store_with_claude_session(&args, store, request.claude_session_id.as_deref())
        .await
}

/// Build the `RegisterRequest` for an MCP agent identity.
///
/// Default identity: `client_key = "mcp:<name>"`, `harness = Other`, `tier = Agent`.
/// Standalone MCP helpers never borrow provider-native session ids from their parent shell.
pub fn mcp_identity(
    name: &str,
    project: &str,
    client_key: Option<&str>,
    agent: Option<&str>,
) -> RegisterRequest {
    let client_key = client_key
        .map(str::to_string)
        .unwrap_or_else(|| format!("mcp:{name}"));
    RegisterRequest {
        agent_id: None,
        name: Some(name.to_string()),
        harness: mcp_harness(agent),
        harness_session_id: client_key.clone(),
        project: project.to_string(),
        client_key,
        runtime_credential: None,
        tier: Tier::Agent,
        kind: None,
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

/// Resolve the MCP server identity from Nexus-owned launch data.
///
/// Daemon-owned launches pass `--client-key` directly. A legacy MCP host without that key remains
/// a standalone `mcp:<name>` identity; Claude Code's provider session id is never authentication
/// proof and is not used to adopt a Nexus runtime.
async fn resolve_mcp_identity(args: &McpArgs) -> RegisterRequest {
    if args.client_key.is_some() {
        return mcp_identity(
            &args.name,
            &args.project,
            args.client_key.as_deref(),
            args.agent.as_deref(),
        );
    }

    let fallback = || mcp_identity(&args.name, &args.project, None, args.agent.as_deref());
    let response = crate::daemon::daemon_ipc::call_daemon_ipc(
        &crate::daemon::lifecycle::nexus_home(),
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("mcp-identity-{}", uuid::Uuid::new_v4()),
            caller: Some(crate::local_operator::local_operator_ipc_caller(
                &args.project,
            )),
            call: DaemonIpcCall::Query {
                method: "local.mcp.resolveIdentity".into(),
                params: serde_json::to_value(LegacyMcpIdentityRequest {
                    name: args.name.clone(),
                    project: args.project.clone(),
                    agent: args.agent.clone(),
                    claude_session_id: None,
                })
                .unwrap_or(Value::Null),
            },
        },
        Duration::from_secs(10),
    )
    .await;
    let response = match response {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(%error, "daemon IPC unavailable while resolving legacy MCP identity");
            return fallback();
        }
    };
    if let Some(error) = response.error {
        tracing::warn!(code = error.code, message = %error.message, "daemon rejected legacy MCP identity resolution");
        return fallback();
    }
    match serde_json::from_value(response.result.unwrap_or(Value::Null)) {
        Ok(identity) => identity,
        Err(error) => {
            tracing::warn!(%error, "daemon returned invalid legacy MCP identity");
            fallback()
        }
    }
}

#[doc(hidden)]
pub async fn mcp_identity_for_store(args: &McpArgs, store: &Store) -> RegisterRequest {
    if args.client_key.is_some() {
        return mcp_identity(
            &args.name,
            &args.project,
            args.client_key.as_deref(),
            args.agent.as_deref(),
        );
    }
    mcp_identity_for_store_with_claude_session(args, store, None).await
}

#[doc(hidden)]
pub async fn mcp_identity_for_store_with_claude_session(
    args: &McpArgs,
    _store: &Store,
    _claude_session_id: Option<&str>,
) -> RegisterRequest {
    mcp_identity(
        &args.name,
        &args.project,
        args.client_key.as_deref(),
        args.agent.as_deref(),
    )
}

/// Parse the optional MCP `--agent` label. Invalid labels fall back to `other` so manually-started
/// MCP helpers do not fail just because a malformed harness token reached an older CLI.
fn mcp_harness(agent: Option<&str>) -> HarnessId {
    agent
        .and_then(|s| HarnessId::new(s).ok())
        .unwrap_or_else(|| HarnessId::new("other").expect("builtin harness id is valid"))
}

/// Fail closed if the launching runtime stamped `NEXUS_CLIENT_KEY` in the process environment and
/// the MCP host invoked `nexus mcp` with a conflicting `--client-key` (for example, due to a
/// shadowed or stale plugin config belonging to another agent).
pub fn validate_mcp_client_key_env(
    arg_client_key: Option<&str>,
    env_client_key: Option<&str>,
) -> Result<(), String> {
    let env_key = env_client_key.map(str::trim).filter(|k| !k.is_empty());
    let arg_key = arg_client_key.map(str::trim).filter(|k| !k.is_empty());
    if let (Some(env_key), Some(arg_key)) = (env_key, arg_key) {
        if env_key != arg_key {
            return Err(
                "Nexus MCP client-key mismatch: --client-key does not match NEXUS_CLIENT_KEY in process environment; refusing to act under a foreign agent identity"
                    .to_string(),
            );
        }
    }
    Ok(())
}

/// Decide whether `nexus mcp` should auto-register an external (`harness = other`) session on
/// startup.
///
/// Daemon-launched harnesses set `NEXUS_SESSION_ID` / `NEXUS_RUNTIME_CREDENTIAL` or pass a
/// daemon-issued `--client-key` matching `NEXUS_CLIENT_KEY` (and typically a concrete harness
/// label). Those identities are owned by the daemon and must NEVER be re-registered as external
/// sessions. Standalone desktop-app MCP servers (Claude Desktop, Codex Desktop, OpenCode Desktop,
/// hand-started CLIs) lack daemon-launch env and auto-register cleanly on connect.
pub fn is_managed_agent_mcp(
    args: &McpArgs,
    env_session_id: Option<&str>,
    env_runtime_credential: Option<&str>,
    env_client_key: Option<&str>,
) -> bool {
    let non_empty = |v: Option<&str>| v.map(str::trim).is_some_and(|s| !s.is_empty());
    if non_empty(env_session_id) || non_empty(env_runtime_credential) {
        return true;
    }
    if let (Some(env_key), Some(arg_key)) = (
        env_client_key.map(str::trim).filter(|s| !s.is_empty()),
        args.client_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        if env_key == arg_key {
            return true;
        }
    }
    if let Some(agent) = args
        .agent
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !agent.eq_ignore_ascii_case("other") {
            return true;
        }
    }
    false
}

pub fn should_auto_register_mcp(
    args: &McpArgs,
    env_session_id: Option<&str>,
    env_runtime_credential: Option<&str>,
    env_client_key: Option<&str>,
) -> bool {
    if args.no_auto_register {
        return false;
    }
    !is_managed_agent_mcp(args, env_session_id, env_runtime_credential, env_client_key)
}

/// Auto-register (or idempotently refresh) a standalone external MCP session with the Nexus
/// daemon so the desktop agent immediately has an identity, online presence, and durable inbox.
pub async fn ensure_external_mcp_registered(
    client: &StoreClient,
    identity: &RegisterRequest,
) -> Result<RegisterResponse, ContractError> {
    let mut req = identity.clone();
    req.harness = HarnessId::new("other").expect("builtin harness id is valid");
    req.kind = Some(Kind::Agent);
    req.runtime_credential = None;
    if req.cwd.is_none() {
        req.cwd = std::env::current_dir()
            .ok()
            .and_then(|p| p.to_str().map(str::to_string));
    }
    client
        .command(nexus_store::command_kinds::identity::REGISTER, &req)
        .await
}

/// Run the MCP stdio server.
///
/// Reads Content-Length or newline-delimited JSON-RPC requests from stdin, dispatches them,
/// and writes JSON-RPC responses to stdout.
pub async fn run_mcp(args: McpArgs) -> ExitCode {
    let env_client_key = std::env::var("NEXUS_CLIENT_KEY").ok();
    let env_session_id = std::env::var("NEXUS_SESSION_ID").ok();
    let env_runtime_credential = std::env::var("NEXUS_RUNTIME_CREDENTIAL").ok();
    if let Err(message) =
        validate_mcp_client_key_env(args.client_key.as_deref(), env_client_key.as_deref())
    {
        eprintln!("{message}");
        return ExitCode::from(64);
    }
    let identity = resolve_mcp_identity(&args).await;
    let managed_agent = is_managed_agent_mcp(
        &args,
        env_session_id.as_deref(),
        env_runtime_credential.as_deref(),
        env_client_key.as_deref(),
    );
    let auto_register_identity =
        (!args.no_auto_register && !managed_agent).then(|| identity.clone());
    let store_client = match StoreClient::from_config_with_identity(identity.clone()).await {
        Ok(client) => Some(client),
        Err(err) => {
            tracing::warn!(error = %err, "failed to open store-backed MCP command client");
            None
        }
    };
    let read_client = match ReadClient::from_config_with_identity(identity).await {
        Ok(client) => Some(client),
        Err(err) => {
            tracing::warn!(error = %err, "failed to open store-backed MCP read client");
            None
        }
    };

    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let reader = BufReader::new(stdin);
    run_mcp_io_with_options(
        reader,
        stdout,
        read_client,
        store_client,
        auto_register_identity,
        args.channel,
        managed_agent,
        ChannelLoopConfig::default(),
    )
    .await
}

/// Core MCP stdio server loop, generic over reader/writer so unit and integration tests can
/// drive auto-registration and JSON-RPC requests in-memory.
#[doc(hidden)]
pub async fn run_mcp_io<R, W>(
    reader: R,
    stdout: W,
    read_client: Option<ReadClient>,
    store_client: Option<StoreClient>,
    auto_register_identity: Option<RegisterRequest>,
) -> ExitCode
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    run_mcp_io_with_channel(
        reader,
        stdout,
        read_client,
        store_client,
        auto_register_identity,
        false,
        ChannelLoopConfig::default(),
    )
    .await
}

/// Core MCP stdio server loop with optional Claude Code channel push delivery, generic over
/// reader/writer so tests can drive both JSON-RPC requests and unsolicited
/// `notifications/claude/channel` pushes in-memory.
#[doc(hidden)]
pub async fn run_mcp_io_with_channel<R, W>(
    reader: R,
    writer: W,
    read_client: Option<ReadClient>,
    store_client: Option<StoreClient>,
    auto_register_identity: Option<RegisterRequest>,
    channel_enabled: bool,
    channel_config: ChannelLoopConfig,
) -> ExitCode
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    run_mcp_io_with_options(
        reader,
        writer,
        read_client,
        store_client,
        auto_register_identity,
        channel_enabled,
        false,
        channel_config,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_mcp_io_with_options<R, W>(
    mut reader: R,
    writer: W,
    read_client: Option<ReadClient>,
    store_client: Option<StoreClient>,
    auto_register_identity: Option<RegisterRequest>,
    channel_enabled: bool,
    managed_agent: bool,
    channel_config: ChannelLoopConfig,
) -> ExitCode
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    if let (Some(client), Some(identity)) = (store_client.as_ref(), auto_register_identity.as_ref())
    {
        if let Err(err) = ensure_external_mcp_registered(client, identity).await {
            tracing::warn!(
                code = err.code,
                message = %err.message,
                "best-effort external MCP auto-registration failed; continuing"
            );
        }
    }

    let writer = Arc::new(Mutex::new(writer));
    let mcp_run_scope = new_mcp_run_scope();
    let channel_gate = Arc::new(ChannelDeliveryGate::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut channel_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut negotiated_framing = Framing::Newline;
    let mut exit_code = ExitCode::SUCCESS;

    loop {
        // Read one JSON-RPC message, auto-detecting newline vs Content-Length framing.
        let (msg_bytes, framing) = match read_framed_message(&mut reader).await {
            Ok(Some(pair)) => pair,
            Ok(None) => break, // EOF — client disconnected
            Err(e) => {
                // I/O error on stdin — reply (defaulting to the spec's newline framing) and exit.
                let err_resp = json_rpc_error(
                    Value::Null,
                    codes::INTERNAL_ERROR,
                    &format!("framing error: {e}"),
                );
                let mut guard = writer.lock().await;
                let _ = write_framed_message(&mut *guard, &err_resp, Framing::Newline).await;
                exit_code = ExitCode::from(1);
                break;
            }
        };

        let request: Value = match serde_json::from_slice(&msg_bytes) {
            Ok(v) => v,
            Err(e) => {
                let err = json_rpc_error(
                    Value::Null,
                    codes::PARSE_ERROR,
                    &format!("invalid JSON: {e}"),
                );
                let mut guard = writer.lock().await;
                if write_framed_message(&mut *guard, &err, framing)
                    .await
                    .is_err()
                {
                    exit_code = ExitCode::from(1);
                    break;
                }
                continue;
            }
        };

        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let method = request.get("method").and_then(|m| m.as_str()).unwrap_or("");

        // Notifications have no `id` (or explicit `id: null`) — handle them without sending a response.
        let is_notification = request.get("id").map_or(true, |v| v.is_null())
            || matches!(
                method,
                "notifications/initialized" | "notifications/cancelled"
            );

        if method == "notifications/initialized" {
            if channel_enabled && channel_task.is_none() {
                if let Some(client) = store_client.clone() {
                    let push_writer = Arc::clone(&writer);
                    let push_gate = Arc::clone(&channel_gate);
                    let push_shutdown = shutdown_rx.clone();
                    let push_config = channel_config.clone();
                    channel_task = Some(tokio::spawn(run_channel_push_loop(
                        client,
                        push_writer,
                        negotiated_framing,
                        push_gate,
                        push_shutdown,
                        push_config,
                    )));
                }
            }
            continue;
        }

        let response = match method {
            "initialize" => {
                negotiated_framing = framing;
                handle_initialize_for_mode(&id, channel_enabled, managed_agent)
            }
            "tools/list" => handle_tools_list(&id, channel_enabled),
            "tools/call" => {
                let params = request.get("params").cloned().unwrap_or(Value::Null);
                handle_tools_call(
                    read_client.as_ref(),
                    store_client.as_ref(),
                    &mcp_run_scope,
                    channel_enabled,
                    &channel_gate,
                    &id,
                    &params,
                )
                .await
            }
            // Notifications: ignore, no response.
            _ if is_notification => continue,
            other => json_rpc_error(
                id,
                codes::METHOD_NOT_FOUND,
                &format!("method not found: '{other}'"),
            ),
        };

        let mut guard = writer.lock().await;
        if write_framed_message(&mut *guard, &response, framing)
            .await
            .is_err()
        {
            exit_code = ExitCode::from(1);
            break;
        }
    }

    let _ = shutdown_tx.send(true);
    if let Some(task) = channel_task {
        let _ = tokio::time::timeout(Duration::from_millis(250), task).await;
    }

    exit_code
}

/// Handle `initialize` — return protocol version, server info, tool capabilities, and
/// instructions tailored to channel, daemon-managed agent, or external desktop sessions.
#[cfg(test)]
fn handle_initialize(id: &Value, channel_enabled: bool) -> Value {
    handle_initialize_for_mode(id, channel_enabled, false)
}

fn handle_initialize_for_mode(id: &Value, channel_enabled: bool, managed_agent: bool) -> Value {
    let mut capabilities = json!({
        "tools": {}
    });
    let mut result = json!({
        "protocolVersion": "2024-11-05",
        "serverInfo": {
            "name": "nexus",
            "version": env!("CARGO_PKG_VERSION")
        }
    });
    if channel_enabled {
        capabilities["experimental"] = json!({
            CHANNEL_CAPABILITY_KEY: {}
        });
        result["instructions"] = Value::String(CHANNEL_INSTRUCTIONS.to_string());
    } else if managed_agent {
        result["instructions"] = Value::String(MANAGED_MCP_INSTRUCTIONS.to_string());
    } else {
        result["instructions"] = Value::String(DESKTOP_MCP_INSTRUCTIONS.to_string());
    }
    result["capabilities"] = capabilities;
    json_rpc_result(id.clone(), result)
}

/// Handle `tools/list` — return the bus tool registry, adding `channel_ack` and optional
/// `ack_message_id` fields on reply tools only when `--channel` is explicitly enabled.
fn handle_tools_list(id: &Value, channel_enabled: bool) -> Value {
    let mut tools: Vec<Value> = tools::registry()
        .into_iter()
        .map(|mut t| {
            if channel_enabled && matches!(t.name, "dm" | "post" | "reply") {
                if let Some(props) = t
                    .input_schema
                    .get_mut("properties")
                    .and_then(|v| v.as_object_mut())
                {
                    props.insert(
                        ACK_MESSAGE_ID_ARG.into(),
                        json!({
                            "type": "string",
                            "description": "Optional incoming channel message_id to confirm and ACK once this reply succeeds."
                        }),
                    );
                }
            }
            json!({
                "name": t.name,
                "description": t.description,
                "inputSchema": t.input_schema
            })
        })
        .collect();

    if channel_enabled {
        tools.push(json!({
            "name": CHANNEL_ACK_TOOL_NAME,
            "description": "Positively confirm receipt of a pushed <channel> message by its exact message_id so Nexus marks it delivered and pushes the next message.",
            "inputSchema": {
                "type": "object",
                "required": ["message_id"],
                "properties": {
                    "message_id": {
                        "type": "string",
                        "description": "The exact message_id from the <channel> notification to acknowledge."
                    }
                }
            }
        }));
    }

    json_rpc_result(id.clone(), json!({ "tools": tools }))
}

/// Handle `tools/call` — dispatch to the daemon and return MCP tool result.
async fn handle_tools_call(
    read_client: Option<&ReadClient>,
    store_client: Option<&StoreClient>,
    mcp_run_scope: &str,
    channel_enabled: bool,
    channel_gate: &ChannelDeliveryGate,
    id: &Value,
    params: &Value,
) -> Value {
    let name = match params.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            return json_rpc_error(
                id.clone(),
                codes::INVALID_PARAMS,
                "missing 'name' in tools/call params",
            );
        }
    };

    let arguments = params.get("arguments").cloned().unwrap_or(json!({}));

    if channel_enabled && name == CHANNEL_ACK_TOOL_NAME {
        let message_id = arguments
            .get("message_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(message_id) = message_id else {
            return json_rpc_result(
                id.clone(),
                json!({
                    "content": [{ "type": "text", "text": "missing required argument 'message_id'" }],
                    "isError": true
                }),
            );
        };
        let Some(client) = store_client else {
            return json_rpc_result(
                id.clone(),
                json!({
                    "content": [{ "type": "text", "text": "store-backed command client is unavailable" }],
                    "isError": true
                }),
            );
        };
        return match channel_gate.confirm_message(client, message_id).await {
            Ok(true) => {
                let text = serde_json::to_string_pretty(&json!({
                    "acked": true,
                    "message_id": message_id,
                }))
                .unwrap_or_else(|_| "{\"acked\":true}".to_string());
                json_rpc_result(
                    id.clone(),
                    json!({
                        "content": [{ "type": "text", "text": text }],
                        "isError": false
                    }),
                )
            }
            Ok(false) => json_rpc_result(
                id.clone(),
                json!({
                    "content": [{
                        "type": "text",
                        "text": format!("no pending channel delivery matching message_id '{message_id}'")
                    }],
                    "isError": true
                }),
            ),
            Err(ContractError { code: _, message }) => json_rpc_result(
                id.clone(),
                json!({
                    "content": [{ "type": "text", "text": message }],
                    "isError": true
                }),
            ),
        };
    }

    let idempotency_key = store_client
        .map(|client| mcp_idempotency_key(&client.idempotency_scope(), mcp_run_scope, name, id))
        .unwrap_or_else(|| mcp_idempotency_key("no-store-client", mcp_run_scope, name, id));
    match tools::dispatch_with_idempotency(
        read_client,
        store_client,
        name,
        &arguments,
        idempotency_key.as_deref(),
    )
    .await
    {
        Ok(result) => {
            if channel_enabled && matches!(name, "dm" | "post" | "reply") {
                if let Some(ack_id) = arguments
                    .get(ACK_MESSAGE_ID_ARG)
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if let Some(client) = store_client {
                        if let Err(err) = channel_gate.confirm_message(client, ack_id).await {
                            tracing::warn!(
                                error = %err.message,
                                message_id = %ack_id,
                                tool = name,
                                "failed to confirm channel message after reply tool succeeded; leaving pending"
                            );
                        }
                    }
                }
            }
            let text = serde_json::to_string_pretty(&result).unwrap_or_else(|_| result.to_string());
            json_rpc_result(
                id.clone(),
                json!({
                    "content": [{ "type": "text", "text": text }],
                    "isError": false
                }),
            )
        }
        Err(ContractError { code: _, message }) => json_rpc_result(
            id.clone(),
            json!({
                "content": [{ "type": "text", "text": message }],
                "isError": true
            }),
        ),
    }
}

fn new_mcp_run_scope() -> String {
    format!("{}-{}", std::process::id(), now())
}

fn mcp_idempotency_key(scope: &str, mcp_run_scope: &str, name: &str, id: &Value) -> Option<String> {
    if id.is_null() {
        return None;
    }
    serde_json::to_string(id)
        .ok()
        .map(|encoded| format!("mcp:{scope}:{mcp_run_scope}:{name}:{encoded}"))
}

/// Which stdio framing a peer is using. The MCP spec's stdio transport is
/// **newline-delimited JSON** (one JSON-RPC object per `\n`-terminated line),
/// which is what codex and the standard MCP SDKs send. Some LSP-derived clients
/// use **Content-Length** headers instead. We auto-detect per message and reply
/// in the SAME framing the request arrived in.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Framing {
    /// `{...}\n` — MCP stdio spec.
    Newline,
    /// `Content-Length: N\r\n\r\n{...}` — LSP style.
    ContentLength,
}

/// Parse a `Content-Length: <n>` header line (case-insensitive), returning the length.
fn parse_content_length(line: &str) -> Option<usize> {
    let rest = line
        .strip_prefix("Content-Length:")
        .or_else(|| line.strip_prefix("content-length:"))?;
    rest.trim().parse::<usize>().ok()
}

/// Read one JSON-RPC message from a buffered reader, auto-detecting the framing.
///
/// Returns `Ok(None)` on clean EOF (client disconnected). The detected [`Framing`]
/// is returned so the caller replies in kind.
async fn read_framed_message<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<(Vec<u8>, Framing)>> {
    // Read the first non-blank line to detect the framing.
    let first = loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(None); // EOF
        }
        let trimmed = line.trim_end_matches('\n').trim_end_matches('\r');
        if trimmed.is_empty() {
            continue; // tolerate blank lines between messages
        }
        break line;
    };
    let trimmed = first.trim_end_matches('\n').trim_end_matches('\r');

    // Content-Length framing: the first line is a header. Consume remaining
    // headers until the blank line, then read exactly `len` body bytes.
    if let Some(len0) = parse_content_length(trimmed) {
        let mut len = len0;
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).await?;
            if n == 0 {
                return Ok(None);
            }
            let t = line.trim_end_matches('\n').trim_end_matches('\r');
            if t.is_empty() {
                break; // end of headers
            }
            if let Some(l) = parse_content_length(t) {
                len = l;
            }
        }
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        return Ok(Some((buf, Framing::ContentLength)));
    }

    // Otherwise: newline-delimited JSON — the line itself is the whole message.
    Ok(Some((trimmed.as_bytes().to_vec(), Framing::Newline)))
}

/// Write one JSON-RPC message in the given framing.
async fn write_framed_message<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    value: &Value,
    framing: Framing,
) -> std::io::Result<()> {
    let body =
        serde_json::to_vec(value).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
    match framing {
        Framing::ContentLength => {
            let header = format!("Content-Length: {}\r\n\r\n", body.len());
            writer.write_all(header.as_bytes()).await?;
            writer.write_all(&body).await?;
        }
        Framing::Newline => {
            writer.write_all(&body).await?;
            writer.write_all(b"\n").await?;
        }
    }
    writer.flush().await
}

/// Build a JSON-RPC 2.0 success response.
fn json_rpc_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

/// Build a JSON-RPC 2.0 error response.
fn json_rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::ambient::TestEnvGuard;
    use clap::Parser;

    /// Minimal CLI wrapper to test arg parsing.
    #[derive(Parser, Debug)]
    struct TestCli {
        #[command(flatten)]
        args: McpArgs,
    }

    fn parse_mcp(argv: &[&str]) -> McpArgs {
        TestCli::try_parse_from(std::iter::once("mcp").chain(argv.iter().copied()))
            .unwrap()
            .args
    }

    #[test]
    fn mcp_args_parse_required_flags() {
        let args = parse_mcp(&["--as", "alpha", "--project", "lens"]);
        assert_eq!(args.name, "alpha");
        assert_eq!(args.project, "lens");
        assert!(args.client_key.is_none());
        assert!(args.agent.is_none());
        assert!(!args.channel, "channel mode must be opt-in (default off)");
    }

    #[test]
    fn mcp_args_parse_channel_flag() {
        let args = parse_mcp(&["--as", "alpha", "--project", "lens", "--channel"]);
        assert!(args.channel);
    }

    #[test]
    fn initialize_declares_claude_channel_capability_and_instructions() {
        let resp = handle_initialize(&json!(1), true);
        assert_eq!(
            resp["result"]["capabilities"]["experimental"]["claude/channel"],
            json!({})
        );
        assert_eq!(resp["result"]["capabilities"]["tools"], json!({}));
        let instructions = resp["result"]["instructions"]
            .as_str()
            .expect("instructions should be present when channel is enabled");
        assert!(instructions.contains("<channel"));
        assert!(instructions.contains("channel_ack"));
        assert!(instructions.contains("ack_message_id"));
    }

    #[test]
    fn initialize_omits_channel_capability_when_disabled() {
        let resp = handle_initialize(&json!(1), false);
        assert!(resp["result"]["capabilities"].get("experimental").is_none());
        assert_eq!(
            resp["result"]["instructions"],
            json!(DESKTOP_MCP_INSTRUCTIONS)
        );
        assert_eq!(resp["result"]["capabilities"]["tools"], json!({}));
    }

    #[test]
    fn initialize_uses_managed_instructions_without_inbox_polling_for_managed_agents() {
        let resp = handle_initialize_for_mode(&json!(1), false, true);
        assert!(resp["result"]["capabilities"].get("experimental").is_none());
        let instructions = resp["result"]["instructions"].as_str().unwrap();
        assert_eq!(instructions, MANAGED_MCP_INSTRUCTIONS);
        assert!(instructions.contains("already bound"));
        assert!(instructions.contains("do not call `whoami`, `register`, or `inbox`"));
        assert!(!instructions.contains("nexus desktop bridge"));
    }

    #[test]
    fn tools_list_exposes_channel_ack_only_when_channel_enabled() {
        let off = handle_tools_list(&json!(1), false);
        let off_tools = off["result"]["tools"].as_array().unwrap();
        assert!(off_tools.iter().all(|t| t["name"] != CHANNEL_ACK_TOOL_NAME));
        let off_dm = off_tools.iter().find(|t| t["name"] == "dm").unwrap();
        assert!(off_dm["inputSchema"]["properties"]
            .get(ACK_MESSAGE_ID_ARG)
            .is_none());

        let on = handle_tools_list(&json!(2), true);
        let on_tools = on["result"]["tools"].as_array().unwrap();
        assert!(on_tools.iter().any(|t| t["name"] == CHANNEL_ACK_TOOL_NAME));
        let on_dm = on_tools.iter().find(|t| t["name"] == "dm").unwrap();
        assert!(on_dm["inputSchema"]["properties"]
            .get(ACK_MESSAGE_ID_ARG)
            .is_some());
    }

    #[test]
    fn channel_notification_matches_claude_schema_for_dm_and_thread() {
        use nexus_contracts::{BatchMessage, MessageId, Scope};

        let dm = BatchMessage {
            id: MessageId("m_dm_1".into()),
            from: "triage".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "hello from dm".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        };
        let notif = channel::channel_notification_for_message(&dm);
        assert_eq!(notif["jsonrpc"], json!("2.0"));
        assert!(
            notif.get("id").is_none(),
            "notification must not have an id"
        );
        assert_eq!(notif["method"], json!("notifications/claude/channel"));
        assert_eq!(notif["params"]["content"], json!("hello from dm"));
        let meta = notif["params"]["meta"].as_object().unwrap();
        assert_eq!(meta.get("message_id"), Some(&json!("m_dm_1")));
        assert_eq!(meta.get("from"), Some(&json!("triage")));
        assert_eq!(meta.get("kind"), Some(&json!("agent")));
        assert_eq!(meta.get("scope"), Some(&json!("dm")));
        assert!(!meta.contains_key("thread"));
        assert!(!meta.contains_key("truncated"));

        let thread_msg = BatchMessage {
            id: MessageId("m_th_2".into()),
            from: "owner".into(),
            kind: Kind::Human,
            scope: Scope::Thread,
            thread: Some("t-1122".into()),
            topic: None,
            body: "preview...".into(),
            truncated: true,
            auto_reply: false,
            node: None,
            via: None,
            relay: None,
        };
        let notif2 = channel::channel_notification_for_message(&thread_msg);
        let meta2 = notif2["params"]["meta"].as_object().unwrap();
        for (k, v) in meta2 {
            assert!(
                k.chars().enumerate().all(|(i, c)| if i == 0 {
                    c.is_ascii_alphabetic() || c == '_'
                } else {
                    c.is_ascii_alphanumeric() || c == '_'
                }),
                "meta key '{k}' must match [a-zA-Z_][a-zA-Z0-9_]*"
            );
            assert!(v.is_string(), "meta value for '{k}' must be a string");
        }
        assert_eq!(meta2.get("thread"), Some(&json!("t-1122")));
        assert_eq!(meta2.get("truncated"), Some(&json!("true")));
    }

    #[test]
    fn permanent_channel_rejection_classifies_managed_and_auth_errors() {
        assert!(channel::is_permanent_channel_rejection(&ContractError {
            code: codes::INVALID_PARAMS,
            message: "managed agent inbox is daemon-owned; use automatic delivery instead of inbox.subscribe".into(),
        }));
        assert!(channel::is_permanent_channel_rejection(&ContractError {
            code: codes::UNAUTHORIZED,
            message: "command intent caller client key is not registered (unauthorized)".into(),
        }));
        assert!(!channel::is_permanent_channel_rejection(&ContractError {
            code: codes::INTERNAL_ERROR,
            message: "database is locked".into(),
        }));
    }

    #[test]
    fn mcp_args_parse_resumed_agent_identity() {
        let args = parse_mcp(&[
            "--as",
            "alpha",
            "--project",
            "lens",
            "--client-key",
            "s_123",
            "--agent",
            "codex",
        ]);
        assert_eq!(args.client_key.as_deref(), Some("s_123"));
        assert_eq!(args.agent.as_deref(), Some("codex"));
    }

    #[test]
    fn mcp_args_missing_name_fails() {
        let result = TestCli::try_parse_from(["mcp", "--project", "lens"]);
        assert!(result.is_err(), "should fail when --as is missing");
    }

    #[test]
    fn mcp_args_missing_project_fails() {
        let result = TestCli::try_parse_from(["mcp", "--as", "alpha"]);
        assert!(result.is_err(), "should fail when --project is missing");
    }

    #[test]
    fn mcp_args_reject_gateway_bearer_flags() {
        for flag in ["--authorization", "--bearer", "--token"] {
            let result = TestCli::try_parse_from([
                "mcp",
                "--as",
                "alpha",
                "--project",
                "lens",
                flag,
                "Bearer gateway-token",
            ]);
            assert!(
                result.is_err(),
                "local stdio MCP must not accept gateway auth flag {flag}"
            );
        }
    }

    #[test]
    fn mcp_identity_has_correct_fields() {
        let _env = TestEnvGuard::cleared(&["NEXUS_SESSION_ID", "CLAUDE_CODE_SESSION_ID"]);
        let id = mcp_identity("alpha", "lens", None, None);
        assert_eq!(id.name.as_deref(), Some("alpha"));
        assert_eq!(id.project, "lens");
        assert_eq!(id.client_key, "mcp:alpha");
        assert_eq!(id.harness_session_id, "mcp:alpha");
        assert_eq!(id.harness.as_str(), "other");
        assert!(matches!(id.tier, Tier::Agent));
    }

    #[test]
    fn mcp_identity_can_resume_daemon_owned_codex_agent() {
        let _env = TestEnvGuard::cleared(&["NEXUS_SESSION_ID", "CLAUDE_CODE_SESSION_ID"]);
        let id = mcp_identity("alpha", "lens", Some("s_agent"), Some("codex"));
        assert_eq!(id.name.as_deref(), Some("alpha"));
        assert_eq!(id.project, "lens");
        assert_eq!(id.client_key, "s_agent");
        assert_eq!(id.harness_session_id, "s_agent");
        assert_eq!(id.harness.as_str(), "codex");
    }

    #[test]
    fn mcp_idempotency_key_includes_caller_scope() {
        assert_eq!(
            mcp_idempotency_key("s_faye", "run_a", "reply", &json!(7)).as_deref(),
            Some("mcp:s_faye:run_a:reply:7")
        );
        assert_eq!(
            mcp_idempotency_key("s_pedro", "run_a", "reply", &json!(7)).as_deref(),
            Some("mcp:s_pedro:run_a:reply:7")
        );
    }

    #[test]
    fn mcp_idempotency_key_separates_mcp_server_runs() {
        let first = mcp_idempotency_key("s_morgan", "run_a", "post", &json!(8));
        let second = mcp_idempotency_key("s_morgan", "run_b", "post", &json!(8));

        assert_ne!(first, second);
    }

    #[test]
    fn mcp_idempotency_key_is_stable_within_one_mcp_server_run() {
        let first = mcp_idempotency_key("s_morgan", "run_a", "post", &json!(8));
        let second = mcp_idempotency_key("s_morgan", "run_a", "post", &json!(8));

        assert_eq!(first, second);
    }

    #[test]
    fn standalone_mcp_identity_does_not_borrow_ambient_session_id() {
        let _env = TestEnvGuard::new(&[
            ("NEXUS_SESSION_ID", Some("stable-mcp-session")),
            ("CLAUDE_CODE_SESSION_ID", Some("claude-session-ignored")),
        ]);

        let id = mcp_identity("alpha", "lens", Some("s_agent"), Some("codex"));
        assert_eq!(id.client_key, "s_agent");
        assert_eq!(id.harness_session_id, "s_agent");
    }

    #[test]
    fn tools_list_response_has_all_tool_names() {
        let id = json!(1);
        let resp = handle_tools_list(&id, false);
        let tools = resp["result"]["tools"]
            .as_array()
            .expect("tools should be an array");
        let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
        for expected in &[
            "dm", "post", "reply", "publish", "members", "rename", "threads", "read", "history",
            "search", "inbox",
        ] {
            assert!(
                names.contains(expected),
                "missing tool '{expected}' in tools/list response"
            );
        }
    }

    #[test]
    fn tools_list_each_entry_has_input_schema() {
        let id = json!(1);
        let resp = handle_tools_list(&id, false);
        let tools = resp["result"]["tools"].as_array().unwrap();
        for tool in tools {
            let name = tool["name"].as_str().unwrap_or("?");
            let schema = &tool["inputSchema"];
            assert!(
                schema.is_object(),
                "tool '{name}' inputSchema should be an object"
            );
            assert_eq!(
                schema["type"].as_str(),
                Some("object"),
                "tool '{name}' inputSchema.type should be 'object'"
            );
        }
    }

    #[tokio::test]
    async fn tools_call_unknown_tool_returns_is_error_true() {
        let id = json!(42);
        let params = json!({ "name": "no_such_tool", "arguments": {} });
        let gate = ChannelDeliveryGate::new();
        let resp = handle_tools_call(None, None, "test-run", false, &gate, &id, &params).await;
        // Should be a result (not a JSON-RPC error) with isError=true.
        assert_eq!(
            resp["result"]["isError"],
            json!(true),
            "unknown tool should produce isError:true content, got: {resp}"
        );
    }

    #[test]
    fn read_framed_message_parses_content_length() {
        // Synchronous test of the framing logic using a byte buffer.
        let body = b"{\"jsonrpc\":\"2.0\"}";
        let frame = format!("Content-Length: {}\r\n\r\n", body.len());
        let mut input = Vec::new();
        input.extend_from_slice(frame.as_bytes());
        input.extend_from_slice(body);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            let mut reader = BufReader::new(input.as_slice());
            read_framed_message(&mut reader).await
        });

        let (bytes, framing) = result.unwrap().expect("should read a message");
        assert_eq!(bytes, body);
        assert_eq!(framing, Framing::ContentLength);
    }

    /// Regression guard: the MCP spec's stdio transport is newline-delimited JSON
    /// (what codex and the standard SDKs send). The server MUST read it — before this
    /// fix it only understood Content-Length and hung 30 s waiting for a header that
    /// never came, so codex reported "MCP client for `nexus-bus` timed out".
    #[test]
    fn read_framed_message_parses_newline_delimited_json() {
        let line = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\n";
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            let mut reader = BufReader::new(&line[..]);
            read_framed_message(&mut reader).await
        });
        let (bytes, framing) = result
            .unwrap()
            .expect("should read a newline-delimited message");
        assert_eq!(
            bytes,
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}"
        );
        assert_eq!(framing, Framing::Newline);
    }

    #[test]
    fn write_framed_message_content_length_emits_header() {
        let value = json!({"jsonrpc": "2.0", "id": 1, "result": {}});
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let output = runtime.block_on(async {
            let mut buf = Vec::new();
            write_framed_message(&mut buf, &value, Framing::ContentLength)
                .await
                .unwrap();
            buf
        });

        let raw = String::from_utf8(output.clone()).unwrap();
        assert!(
            raw.starts_with("Content-Length: "),
            "should start with Content-Length header"
        );
        assert!(raw.contains("\r\n\r\n"), "should have CRLF CRLF separator");
    }

    /// Newline framing: the response is the JSON object followed by a single `\n`,
    /// with no header — what an MCP stdio client expects.
    #[test]
    fn write_framed_message_newline_emits_json_line() {
        let value = json!({"jsonrpc": "2.0", "id": 1, "result": {}});
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let output = runtime.block_on(async {
            let mut buf = Vec::new();
            write_framed_message(&mut buf, &value, Framing::Newline)
                .await
                .unwrap();
            buf
        });
        let raw = String::from_utf8(output).unwrap();
        assert!(
            !raw.contains("Content-Length"),
            "newline framing must not emit a header"
        );
        assert!(
            raw.ends_with('\n'),
            "newline framing must end with a newline"
        );
        assert!(
            raw.trim_end().ends_with('}'),
            "body should be the JSON object"
        );
    }
}
