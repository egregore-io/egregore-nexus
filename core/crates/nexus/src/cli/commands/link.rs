//! Peer-link administration commands (`nexus link ...`).
//!
//! Talks exclusively to the local loopback Gateway via [`GatewayReadClient`] as the local
//! operator (without `x-nexus-local-ipc-token`, because `/api/v1/links*` is `localOnly`).

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::process::ExitCode;

use clap::{Args, Subcommand};
use hyper::StatusCode;
use nexus_common::resolve_nexus_home;
use serde_json::{json, Value};

use crate::cli::gateway_read_client::{encode_component, GatewayHttpError, GatewayReadClient};
use crate::gateway_lifecycle::{
    allow_talk_links_configured, persist_allow_talk_links, restart_gateway, start_gateway,
};
use crate::gateway_service::{gateway_service_installed, rewrite_gateway_service};

const MIN_INVITE_TTL_MS: u64 = 1_000;
const MAX_INVITE_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Manage peer links with other Nexus nodes.
#[derive(Subcommand, Debug)]
pub enum LinkCmd {
    /// Create a single-use peer link invite code/token.
    Invite(LinkInviteArgs),
    /// Accept an `nxinvite_...` code (or explicit peer parameters) and connect outbound.
    Accept(LinkAcceptArgs),
    /// List configured peer links on the local Gateway.
    List,
    /// Show detailed peer link status, shared threads, and remote agents.
    Show { node: String },
    /// Approve a pending inbound peer link.
    Approve { node: String },
    /// Refuse a pending or active peer link.
    Refuse { node: String },
    /// Remove a peer link from the local Gateway.
    Remove { node: String },
    /// Rename a peer link's local label on the local Gateway.
    Rename {
        /// Current local label of the peer link.
        #[arg(value_name = "CURRENT")]
        node: String,
        /// New local label for the peer link.
        #[arg(value_name = "NEW")]
        label: String,
    },
    /// Set roster visibility: all, none, or delimited agent names/IDs and existing admin groups.
    /// Use --add/--remove to change an explicit list instead of replacing it.
    Visibility {
        node: String,
        /// Replace the whole setting: all, none, or a delimited list.
        #[arg(
            required_unless_present_any = ["add", "remove"],
            conflicts_with_all = ["add", "remove"]
        )]
        visibility: Option<String>,
        /// Add delimited agent names/IDs or existing admin groups (repeatable).
        #[arg(long, value_name = "LIST")]
        add: Vec<String>,
        /// Remove delimited agent names/IDs or groups (repeatable). Refused while visibility is all.
        #[arg(long, value_name = "LIST")]
        remove: Vec<String>,
    },
    /// List peer invites created on the local Gateway.
    Invites,
    /// Revoke an unused peer invite by ID.
    #[command(name = "invite-revoke")]
    InviteRevoke { invite_id: String },
    /// Share a local thread across an approved peer link.
    #[command(name = "share-thread")]
    ShareThread { node: String, thread: String },
    /// Unshare a thread from a peer link.
    Unshare { node: String, thread: String },
    /// Show or configure this node's peer relay setting (overridable, self-hostable, no restart).
    Relay(LinkRelayArgs),
}

#[derive(Args, Debug)]
pub struct LinkRelayArgs {
    /// Custom or self-hosted peer relay base URL (e.g. `https://relay.example.com`).
    pub url: Option<String>,
    /// Disable automatic peer relay usage for this node.
    #[arg(long, conflicts_with_all = ["url", "reset"])]
    pub off: bool,
    /// Clear the saved relay setting so first-use onboarding re-picks from the relay catalog.
    #[arg(long, conflicts_with_all = ["url", "off"])]
    pub reset: bool,
}

#[derive(Args, Debug)]
pub struct LinkInviteArgs {
    /// Link mode (`talk` or `owner`; defaults to `talk` when enabled).
    #[arg(long)]
    pub mode: Option<String>,
    /// Expected peer node slug (optional for Talk invites).
    #[arg(long)]
    pub node: Option<String>,
    /// Expiry duration (default: 1d; e.g. `30s`, `15m`, `2h`, `1d`; 1s..7d).
    #[arg(long)]
    pub ttl: Option<String>,
    /// Public URL advertised inside the `nxinvite_` code (omit to use peer relay automatically).
    #[arg(long = "public-url")]
    pub public_url: Option<String>,
    /// Roster visibility: all (default), none, or delimited agents/existing admin groups; resolved by the server.
    #[arg(long)]
    pub visibility: Option<String>,
}

#[derive(Args, Debug)]
pub struct LinkAcceptArgs {
    /// Portable `nxinvite_...` invite code from a peer.
    pub invite_code: Option<String>,
    /// Peer node slug (when accepting without an invite code).
    #[arg(long)]
    pub node: Option<String>,
    /// Peer Gateway URL (when accepting without an invite code).
    #[arg(long)]
    pub url: Option<String>,
    /// Pairing token (when accepting without an invite code).
    #[arg(long)]
    pub token: Option<String>,
    /// Override link mode (`talk` or `owner`).
    #[arg(long)]
    pub mode: Option<String>,
}

#[derive(Debug, Clone)]
enum LinkError {
    Usage(String),
    Http(GatewayHttpError),
    Lifecycle(String),
}

impl LinkError {
    fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage(_) => ExitCode::from(1),
            Self::Http(_) | Self::Lifecycle(_) => ExitCode::from(2),
        }
    }

    fn format_message(&self) -> String {
        match self {
            Self::Usage(msg) | Self::Lifecycle(msg) => msg.clone(),
            Self::Http(err) => {
                if matches!(
                    err.code.as_deref(),
                    Some(
                        "relay_not_configured"
                            | "relay_unavailable"
                            | "relay_env_override"
                            | "local_operator_token_timeout"
                            | "invite_malformed"
                            | "invite_expired"
                            | "invite_used"
                            | "invite_refused"
                            | "peer_removed"
                    )
                ) {
                    return err.message.clone();
                }
                if err.code.as_deref() == Some("node_id_conflict") {
                    let reason = err
                        .body
                        .as_ref()
                        .and_then(|b| b.get("error"))
                        .and_then(|e| e.get("reason"))
                        .and_then(Value::as_str);
                    if reason == Some("local_node") {
                        return "You cannot accept an invitation from this same computer.".into();
                    }
                    if err.message.contains("already pinned to link") {
                        return "This invitation cannot be used because this computer is already linked to that node. Use the existing link, or remove it first.".into();
                    }
                }
                let mut msg = match (err.status, err.code.as_deref()) {
                    (Some(status), Some(code)) => {
                        format!("HTTP {} ({code}): {}", status.as_u16(), err.message)
                    }
                    (Some(status), None) => format!("HTTP {}: {}", status.as_u16(), err.message),
                    (None, _) => err.message.clone(),
                };
                if let Some(alias) = err
                    .body
                    .as_ref()
                    .and_then(|b| b.get("error"))
                    .and_then(|e| e.get("suggestedAlias"))
                    .and_then(Value::as_str)
                {
                    if !msg.contains(alias) {
                        msg.push_str(&format!("\nSuggested alias: {alias}"));
                    }
                }
                if matches!(
                    err.status,
                    Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                ) {
                    msg.push_str(
                        "\nHint: /api/v1/links* requires local operator auth on loopback.",
                    );
                }
                msg
            }
        }
    }
}

trait GatewayBootstrap {
    fn enable_talk_persisted(&self, home: &Path) -> Result<bool, LinkError>;
    fn ensure_started<'a>(
        &'a self,
        home: &'a Path,
        with_talk: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>>;
    fn restart_with_talk<'a>(
        &'a self,
        home: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>>;
}

struct SystemGatewayBootstrap;

impl GatewayBootstrap for SystemGatewayBootstrap {
    fn enable_talk_persisted(&self, home: &Path) -> Result<bool, LinkError> {
        let already = allow_talk_links_configured(home);
        if !already {
            persist_allow_talk_links(home, true)
                .map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            if gateway_service_installed() {
                rewrite_gateway_service().map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            }
        }
        Ok(!already)
    }

    fn ensure_started<'a>(
        &'a self,
        home: &'a Path,
        with_talk: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
        Box::pin(async move {
            if with_talk {
                self.enable_talk_persisted(home)?;
            }
            if !crate::daemon::lifecycle::dependency_running() {
                eprintln!("Starting local Nexus daemon...");
                crate::daemon::lifecycle::ensure_running()
                    .await
                    .map_err(|err| {
                        LinkError::Lifecycle(format!("failed to start daemon: {err}"))
                    })?;
            }
            if with_talk {
                eprintln!("Starting local Nexus Gateway (Talk links enabled)...");
            } else {
                eprintln!("Starting local Nexus Gateway...");
            }
            start_gateway()
                .await
                .map_err(|err| LinkError::Lifecycle(format!("failed to start Gateway: {err}")))?;
            Ok(())
        })
    }

    fn restart_with_talk<'a>(
        &'a self,
        home: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<(), LinkError>> + 'a>> {
        Box::pin(async move {
            persist_allow_talk_links(home, true)
                .map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            if gateway_service_installed() {
                rewrite_gateway_service().map_err(|err| LinkError::Lifecycle(err.to_string()))?;
            }
            eprintln!(
                "Talk links are disabled on the running Gateway; persisted peer.allow_talk_links = true and restarting Gateway..."
            );
            restart_gateway(false)
                .await
                .map_err(|err| LinkError::Lifecycle(format!("failed to restart Gateway: {err}")))?;
            Ok(())
        })
    }
}

pub async fn run(cmd: LinkCmd, json: bool) -> ExitCode {
    let home = resolve_nexus_home();
    let bootstrap = SystemGatewayBootstrap;
    match run_with(&home, &bootstrap, cmd).await {
        Ok((data, human)) => {
            if json {
                match serde_json::to_string_pretty(&data) {
                    Ok(text) => println!("{text}"),
                    Err(err) => {
                        eprintln!("error: failed to serialize JSON output: {err}");
                        return ExitCode::from(1);
                    }
                }
            } else {
                println!("{human}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{}", err.format_message());
            err.exit_code()
        }
    }
}

async fn run_with(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    cmd: LinkCmd,
) -> Result<(Value, String), LinkError> {
    match cmd {
        LinkCmd::Invite(args) => handle_invite(home, bootstrap, args).await,
        LinkCmd::Accept(args) => handle_accept(home, bootstrap, args).await,
        LinkCmd::List => {
            let client = discover_gateway(home)?;
            let data = client
                .get_link_json("/api/v1/links")
                .await
                .map_err(LinkError::Http)?;
            let human = format_links_list(&data);
            Ok((data, human))
        }
        LinkCmd::Show { node } => {
            let node = normalize_node(&node, "show")?;
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}", encode_component(&node));
            let data = client.get_link_json(&path).await.map_err(LinkError::Http)?;
            let human = format_link_detail(&data);
            Ok((data, human))
        }
        LinkCmd::Approve { node } => {
            let node = normalize_node(&node, "approve")?;
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}/approve", encode_component(&node));
            let data = client
                .post_link_json(&path, &json!({}))
                .await
                .map_err(LinkError::Http)?;
            let human = format!(
                "Approved peer link: {}",
                format_link_summary(data.get("link"))
            );
            Ok((data, human))
        }
        LinkCmd::Refuse { node } => {
            let node = normalize_node(&node, "refuse")?;
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}/refuse", encode_component(&node));
            let data = client
                .post_link_json(&path, &json!({}))
                .await
                .map_err(LinkError::Http)?;
            let human = format!(
                "Refused peer link: {}",
                format_link_summary(data.get("link"))
            );
            Ok((data, human))
        }
        LinkCmd::Remove { node } => {
            let node = normalize_node(&node, "remove")?;
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}", encode_component(&node));
            let data = client
                .delete_link_json(&path)
                .await
                .map_err(LinkError::Http)?;
            Ok((data, format!("Removed peer link: {node}")))
        }
        LinkCmd::Rename { node, label } => {
            let current = normalize_node(&node, "rename")?;
            let next = label.trim().to_ascii_lowercase();
            if next.is_empty() {
                return Err(LinkError::Usage("rename requires <current> <new>".into()));
            }
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}/rename", encode_component(&current));
            let data = client
                .post_link_json(&path, &json!({ "label": next }))
                .await
                .map_err(LinkError::Http)?;
            let resolved_node = data
                .get("link")
                .and_then(|l| l.get("node"))
                .and_then(Value::as_str)
                .unwrap_or(&next);
            let human = format!(
                "Renamed peer link {current} -> {resolved_node} ({})",
                format_link_summary(data.get("link"))
            );
            Ok((data, human))
        }
        LinkCmd::Visibility {
            node,
            visibility,
            add,
            remove,
        } => {
            let node = normalize_node(&node, "visibility")?;
            let body = visibility_body(visibility, &add, &remove)?;
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}/visibility", encode_component(&node));
            let data = client
                .post_link_json(&path, &body)
                .await
                .map_err(LinkError::Http)?;
            let human = match data.get("change") {
                Some(change) => format_visibility_change(&node, change, data.get("link")),
                None => format!(
                    "Updated peer visibility: {}",
                    format_link_summary(data.get("link"))
                ),
            };
            Ok((data, human))
        }
        LinkCmd::Invites => {
            let client = discover_gateway(home)?;
            let data = client
                .get_link_json("/api/v1/links/invites")
                .await
                .map_err(LinkError::Http)?;
            let human = format_invites_list(&data);
            Ok((data, human))
        }
        LinkCmd::InviteRevoke { invite_id } => {
            let clean = invite_id.trim();
            if clean.is_empty() {
                return Err(LinkError::Usage("invite-revoke requires <inviteId>".into()));
            }
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/invites/{}", encode_component(clean));
            let data = client
                .delete_link_json(&path)
                .await
                .map_err(LinkError::Http)?;
            Ok((data, format!("Revoked peer invite: {clean}")))
        }
        LinkCmd::ShareThread { node, thread } => {
            let node = normalize_node(&node, "share-thread")?;
            let clean_thread = thread.trim();
            if clean_thread.is_empty() {
                return Err(LinkError::Usage(
                    "share-thread requires <node> <thread>".into(),
                ));
            }
            let client = discover_gateway(home)?;
            let path = format!("/api/v1/links/{}/threads", encode_component(&node));
            let data = client
                .post_link_json(&path, &json!({ "thread": clean_thread }))
                .await
                .map_err(LinkError::Http)?;
            Ok((data, format!("Shared thread #{clean_thread} with {node}")))
        }
        LinkCmd::Unshare { node, thread } => {
            let node = normalize_node(&node, "unshare")?;
            let clean_thread = thread.trim();
            if clean_thread.is_empty() {
                return Err(LinkError::Usage("unshare requires <node> <thread>".into()));
            }
            let client = discover_gateway(home)?;
            let path = format!(
                "/api/v1/links/{}/threads/{}",
                encode_component(&node),
                encode_component(clean_thread)
            );
            let data = client
                .delete_link_json(&path)
                .await
                .map_err(LinkError::Http)?;
            Ok((data, format!("Unshared thread #{clean_thread} from {node}")))
        }
        LinkCmd::Relay(args) => handle_relay(home, bootstrap, args).await,
    }
}

async fn handle_invite(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    args: LinkInviteArgs,
) -> Result<(Value, String), LinkError> {
    let mode = match args.mode.as_deref() {
        Some(raw) => {
            let clean = raw.trim().to_ascii_lowercase();
            if clean != "talk" && clean != "owner" {
                return Err(LinkError::Usage(format!(
                    "Invalid --mode \"{raw}\". Expected talk or owner."
                )));
            }
            Some(clean)
        }
        None => None,
    };
    let node = args
        .node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let expires_in_ms = args.ttl.as_deref().map(parse_ttl_ms).transpose()?;
    let public_url = args
        .public_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let wants_talk = mode.as_deref() == Some("talk");
    let start_with_talk = mode.as_deref() != Some("owner");
    if wants_talk {
        bootstrap.enable_talk_persisted(home)?;
    }

    let client = ensure_gateway_client(home, bootstrap, true, start_with_talk).await?;

    let mut body = serde_json::Map::new();
    if let Some(n) = node {
        body.insert("node".into(), Value::String(n));
    }
    if let Some(m) = mode {
        body.insert("mode".into(), Value::String(m));
    }
    if let Some(ms) = expires_in_ms {
        body.insert("expiresInMs".into(), json!(ms));
    }
    if let Some(url) = public_url {
        body.insert("publicUrl".into(), Value::String(url));
    }
    if let Some(visibility) = args.visibility {
        body.insert("visibility".into(), Value::String(visibility));
    }
    let body_value = Value::Object(body);

    let data = match post_with_talk_restart(
        home,
        bootstrap,
        &client,
        "/api/v1/links/invites",
        &body_value,
    )
    .await
    {
        Ok(data) => data,
        Err(LinkError::Http(err)) if err.is_connection_error() => {
            bootstrap.ensure_started(home, start_with_talk).await?;
            let fresh_client = discover_gateway(home)?;
            post_with_talk_restart(
                home,
                bootstrap,
                &fresh_client,
                "/api/v1/links/invites",
                &body_value,
            )
            .await?
        }
        Err(other) => return Err(other),
    };
    let human = format_invite_result(&data);
    Ok((data, human))
}

async fn handle_relay(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    args: LinkRelayArgs,
) -> Result<(Value, String), LinkError> {
    let client = ensure_gateway_client(home, bootstrap, true, true).await?;
    let data = if args.off {
        client
            .put_link_json("/api/v1/links/relay", &json!({ "disabled": true }))
            .await
            .map_err(LinkError::Http)?
    } else if args.reset {
        client
            .put_link_json("/api/v1/links/relay", &json!({ "reset": true }))
            .await
            .map_err(LinkError::Http)?
    } else if let Some(url) = args.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        client
            .put_link_json("/api/v1/links/relay", &json!({ "relayUrl": url }))
            .await
            .map_err(LinkError::Http)?
    } else {
        client
            .get_link_json("/api/v1/links/relay")
            .await
            .map_err(LinkError::Http)?
    };
    let human = format_relay_status(&data);
    Ok((data, human))
}

async fn handle_accept(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    args: LinkAcceptArgs,
) -> Result<(Value, String), LinkError> {
    let invite_code = args
        .invite_code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let node = args
        .node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let url = args
        .url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let token = args
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mode = match args.mode.as_deref() {
        Some(raw) => {
            let clean = raw.trim().to_ascii_lowercase();
            if clean != "talk" && clean != "owner" {
                return Err(LinkError::Usage(format!(
                    "Invalid --mode \"{raw}\". Expected talk or owner."
                )));
            }
            Some(clean)
        }
        None => None,
    };

    if invite_code.is_none() && (node.is_none() || url.is_none() || token.is_none()) {
        return Err(LinkError::Usage(
            "accept requires <nxinvite_...> (or --node, --url, and --token)".into(),
        ));
    }

    let mut body = serde_json::Map::new();
    if let Some(code) = invite_code {
        body.insert("inviteCode".into(), Value::String(code));
    }
    if let Some(n) = node {
        body.insert("node".into(), Value::String(n));
    }
    if let Some(u) = url {
        body.insert("url".into(), Value::String(u));
    }
    if let Some(t) = token {
        body.insert("token".into(), Value::String(t));
    }
    if let Some(m) = mode.clone() {
        body.insert("mode".into(), Value::String(m));
    }
    let body_value = Value::Object(body);

    let enable_talk_on_start = mode.as_deref() != Some("owner");
    let client = ensure_gateway_client(home, bootstrap, true, enable_talk_on_start).await?;

    let data = match post_with_talk_restart(
        home,
        bootstrap,
        &client,
        "/api/v1/links/accept",
        &body_value,
    )
    .await
    {
        Ok(data) => data,
        Err(LinkError::Http(err)) if err.is_connection_error() => {
            bootstrap.ensure_started(home, enable_talk_on_start).await?;
            let fresh_client = discover_gateway(home)?;
            post_with_talk_restart(
                home,
                bootstrap,
                &fresh_client,
                "/api/v1/links/accept",
                &body_value,
            )
            .await?
        }
        Err(other) => return Err(other),
    };

    let human = format!(
        "Accepted peer link: {}",
        format_link_summary(data.get("link"))
    );
    Ok((data, human))
}

async fn ensure_gateway_client(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    start_if_missing: bool,
    enable_talk: bool,
) -> Result<GatewayReadClient, LinkError> {
    match GatewayReadClient::discover_if_present(home) {
        Ok(Some(client)) => {
            // Validate loopback invariant before returning.
            drop(client);
            discover_gateway(home)
        }
        Ok(None) if start_if_missing => {
            bootstrap.ensure_started(home, enable_talk).await?;
            discover_gateway(home)
        }
        Ok(None) => Err(LinkError::Usage(
            "Local Nexus Gateway is not running. Start it with: nexus gateway start".into(),
        )),
        Err(err) => Err(LinkError::Usage(err.message)),
    }
}

async fn post_with_talk_restart(
    home: &Path,
    bootstrap: &dyn GatewayBootstrap,
    client: &GatewayReadClient,
    path: &str,
    body: &Value,
) -> Result<Value, LinkError> {
    match client.post_link_json(path, body).await {
        Ok(data) => Ok(data),
        Err(err) if is_talk_mode_disabled(&err) => {
            bootstrap.restart_with_talk(home).await?;
            let fresh_client = discover_gateway(home)?;
            fresh_client
                .post_link_json(path, body)
                .await
                .map_err(LinkError::Http)
        }
        Err(err) => Err(LinkError::Http(err)),
    }
}

fn is_talk_mode_disabled(err: &GatewayHttpError) -> bool {
    err.status == Some(StatusCode::NOT_IMPLEMENTED)
        && err.code.as_deref() == Some("talk_mode_disabled")
}

fn discover_gateway(home: &Path) -> Result<GatewayReadClient, LinkError> {
    GatewayReadClient::discover_loopback(home).map_err(|err| LinkError::Usage(err.message))
}

fn normalize_node(raw: &str, command: &str) -> Result<String, LinkError> {
    let clean = raw.trim().to_ascii_lowercase();
    if clean.is_empty() {
        return Err(LinkError::Usage(format!("{command} requires <node>")));
    }
    Ok(clean)
}

fn parse_ttl_ms(raw: &str) -> Result<u64, LinkError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LinkError::Usage(
            "Missing value for --ttl (expected e.g. \"15m\", \"2h\", \"30s\")".into(),
        ));
    }
    let unit_start = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(|| {
            LinkError::Usage(format!(
                "Invalid --ttl \"{raw}\". Expected a duration such as 30s, 15m, 2h, or 1d."
            ))
        })?;
    let num_str = trimmed[..unit_start].trim();
    let unit = trimmed[unit_start..].trim().to_ascii_lowercase();
    let amount: f64 = num_str.parse().map_err(|_| {
        LinkError::Usage(format!(
            "Invalid --ttl \"{raw}\". Expected a duration such as 30s, 15m, 2h, or 1d."
        ))
    })?;
    let multiplier = match unit.as_str() {
        "ms" => 1.0,
        "s" => 1_000.0,
        "m" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => {
            return Err(LinkError::Usage(format!(
                "Invalid --ttl \"{raw}\". Expected a duration such as 30s, 15m, 2h, or 1d."
            )));
        }
    };
    let ms_float = (amount * multiplier).round();
    if !ms_float.is_finite()
        || ms_float < MIN_INVITE_TTL_MS as f64
        || ms_float > MAX_INVITE_TTL_MS as f64
    {
        return Err(LinkError::Usage(format!(
            "--ttl \"{raw}\" must be between 1s and 7d ({MIN_INVITE_TTL_MS}..{MAX_INVITE_TTL_MS} ms)."
        )));
    }
    Ok(ms_float as u64)
}

pub(crate) fn mask_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let (working, has_hash) = match trimmed.split_once('#') {
        Some((before, _)) => (before, true),
        None => (trimmed, false),
    };
    let (base, query) = match working.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (working, None),
    };
    let masked_base = if let Some((scheme, rest)) = base.split_once("://") {
        if let Some((auth, host_and_path)) = rest.split_once('@') {
            let _ = auth;
            format!("{scheme}://***:***@{host_and_path}")
        } else {
            base.to_string()
        }
    } else {
        base.to_string()
    };
    let masked_query = match query {
        Some(q) if !q.is_empty() => {
            let parts: Vec<String> = q
                .split('&')
                .map(|pair| match pair.split_once('=') {
                    Some((k, _v))
                        if matches!(
                            k.to_ascii_lowercase().as_str(),
                            "token" | "slot" | "secret" | "key" | "auth"
                        ) =>
                    {
                        format!("{k}=…")
                    }
                    Some((k, v)) => format!("{k}={v}"),
                    None => pair.to_string(),
                })
                .collect();
            format!("?{}", parts.join("&"))
        }
        _ => String::new(),
    };
    let out = format!("{masked_base}{masked_query}");
    if has_hash {
        format!("{out}#…")
    } else {
        out
    }
}

fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (i, col) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(col.len());
            }
        }
    }
    let render_row = |cols: &[String]| -> String {
        cols.iter()
            .enumerate()
            .map(|(i, col)| format!("{col:<width$}", width = widths[i]))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_string()
    };
    let header_cols: Vec<String> = headers.iter().map(|s| (*s).to_string()).collect();
    let sep_cols: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    let mut lines = vec![render_row(&header_cols), render_row(&sep_cols)];
    for row in rows {
        lines.push(render_row(row));
    }
    lines.join("\n")
}

fn str_or(v: Option<&Value>, key: &str, fallback: &str) -> String {
    v.and_then(|obj| obj.get(key))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .to_string()
}

fn format_utc_timestamp_ms(ms: i64) -> String {
    let secs = ms.div_euclid(1_000);
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3_600;
    let minute = (sec_of_day % 3_600) / 60;
    let second = sec_of_day % 60;
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02} {hour:02}:{minute:02}:{second:02} UTC")
}

fn format_expires_human(expires_at_ms: i64, now_ms: i64) -> String {
    let utc = format_utc_timestamp_ms(expires_at_ms);
    let remaining_ms = expires_at_ms.saturating_sub(now_ms);
    if remaining_ms <= 0 {
        return format!("expired ({utc})");
    }
    let remaining_secs = (remaining_ms + 999) / 1_000;
    let rel = if remaining_secs >= 86_400 {
        let days = remaining_secs / 86_400;
        let hours = (remaining_secs % 86_400) / 3_600;
        if hours > 0 {
            format!("in {days}d {hours}h")
        } else {
            format!("in {days}d")
        }
    } else if remaining_secs >= 3_600 {
        let hours = remaining_secs / 3_600;
        let mins = (remaining_secs % 3_600) / 60;
        if mins > 0 {
            format!("in {hours}h {mins}m")
        } else {
            format!("in {hours}h")
        }
    } else if remaining_secs >= 60 {
        format!("in {}m", remaining_secs / 60)
    } else {
        format!("in {remaining_secs}s")
    };
    format!("{rel} ({utc})")
}

fn current_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn format_invite_result(res: &Value) -> String {
    let invite = res.get("invite");
    let now_ms = current_unix_ms();
    let expires_text = invite
        .and_then(|i| i.get("expiresAt"))
        .and_then(Value::as_i64)
        .map(|ts| format_expires_human(ts, now_ms))
        .unwrap_or_else(|| "unknown".into());
    let mut lines = vec![
        format!("Invite ID: {}", str_or(invite, "inviteId", "-")),
        format!("Mode:      {}", str_or(invite, "mode", "-")),
        format!("Node:      {}", str_or(invite, "node", "*")),
        format!("Expires:   {expires_text}"),
    ];
    match (
        res.get("transport").and_then(Value::as_str),
        res.get("relayUrl").and_then(Value::as_str),
    ) {
        (Some("relay"), Some(relay_url)) if !relay_url.is_empty() => {
            lines.push(format!("Via:       relay ({})", mask_url(relay_url)));
        }
        (Some("direct"), _) => {
            lines.push("Via:       direct".into());
        }
        _ => {}
    }
    if let Some(code) = res
        .get("inviteCode")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push("Invite code:".into());
        lines.push(code.to_string());
        lines.push("Send this code to the other person; they run:".into());
        lines.push(format!("  nexus link accept {code}"));
    } else if let Some(token) = res
        .get("token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Token: {token}"));
        lines.push(
            "Hint: No inviteCode was generated because no public URL or peer relay is configured. Set a relay with 'nexus link relay <url>' or pass '--public-url <url>'.".into(),
        );
    }
    lines.join("\n")
}

fn format_relay_status(res: &Value) -> String {
    let relay_url = res
        .get("relayUrl")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(mask_url)
        .unwrap_or_else(|| "(none)".into());
    let source = str_or(Some(res), "source", "unset");
    let connected = res
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let auth_mode = str_or(Some(res), "authMode", "none");
    let mut lines = vec![
        format!("Peer relay: {relay_url}"),
        format!("Source:     {source}"),
        format!("Connected:  {}", if connected { "yes" } else { "no" }),
        format!("Auth:       {auth_mode}"),
    ];
    if let Some(err) = res
        .get("lastError")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Last error: {err}"));
    }
    if let Some(catalog) = res.get("catalog").and_then(Value::as_array) {
        if !catalog.is_empty() {
            lines.push("Catalog:".into());
            for entry in catalog {
                let id = str_or(Some(entry), "id", "-");
                let url = str_or(Some(entry), "url", "-");
                let is_default = entry
                    .get("default")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                lines.push(format!(
                    "  - {id}: {url}{}",
                    if is_default { " (default)" } else { "" }
                ));
            }
        }
    }
    lines.join("\n")
}

/// Build the visibility request: either a full replacement or an add/remove change.
/// Repeated flags are joined; a selector in both lists is a usage error.
fn visibility_body(
    visibility: Option<String>,
    add: &[String],
    remove: &[String],
) -> Result<Value, LinkError> {
    if let Some(visibility) = visibility {
        return Ok(json!({ "visibility": visibility }));
    }
    let tokens = |lists: &[String]| -> Vec<String> {
        lists
            .iter()
            .flat_map(|list| {
                list.split(|c: char| matches!(c, ',' | ';' | '|') || c.is_whitespace())
            })
            .filter(|token| !token.is_empty())
            .map(str::to_owned)
            .collect()
    };
    let (added, removed) = (tokens(add), tokens(remove));
    if let Some(both) = added.iter().find(|token| removed.contains(token)) {
        return Err(LinkError::Usage(format!(
            "visibility: '{both}' is in both --add and --remove"
        )));
    }
    let mut body = serde_json::Map::new();
    for (key, list) in [("add", &add), ("remove", &remove)] {
        if !list.is_empty() {
            body.insert(key.into(), Value::String(list.join(",")));
        }
    }
    Ok(Value::Object(body))
}

fn format_visibility_entry(entry: &Value) -> String {
    let field = |key| entry.get(key).and_then(Value::as_str);
    match field("kind") {
        Some("agent") => field("name")
            .or(field("agentId"))
            .unwrap_or("-")
            .to_string(),
        Some("group") => format!("group {}", field("group").unwrap_or("-")),
        _ => field("selector").unwrap_or("-").to_string(),
    }
}

fn format_visibility_setting(link: Option<&Value>) -> String {
    let Some(visibility) = link.and_then(|link| link.get("visibility")) else {
        return "-".into();
    };
    match visibility.get("mode").and_then(Value::as_str) {
        Some("selected") => {
            let list = |key| {
                visibility
                    .get(key)
                    .and_then(Value::as_array)
                    .map(|items| items.iter().filter_map(Value::as_str).count())
                    .unwrap_or(0)
            };
            format!(
                "selected ({} agents, {} groups)",
                list("agentIds"),
                list("groups")
            )
        }
        Some(mode) => mode.to_string(),
        None => "-".into(),
    }
}

/// `Updated peer visibility for owner: added peer-a, group team; removed peer-b; now selected (...)`.
fn format_visibility_change(node: &str, change: &Value, link: Option<&Value>) -> String {
    let list = |key| -> Vec<String> {
        change
            .get(key)
            .and_then(Value::as_array)
            .map(|items| items.iter().map(format_visibility_entry).collect())
            .unwrap_or_default()
    };
    let mut parts = Vec::new();
    for (label, key) in [
        ("added", "added"),
        ("removed", "removed"),
        ("unchanged", "unchanged"),
    ] {
        let entries = list(key);
        if !entries.is_empty() {
            parts.push(format!("{label} {}", entries.join(", ")));
        }
    }
    if parts.is_empty() {
        parts.push("no change".into());
    }
    let mut out = format!(
        "Updated peer visibility for {node}: {}; now {}",
        parts.join("; "),
        format_visibility_setting(link)
    );
    for warning in change
        .get("warnings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        out.push_str(&format!("\nwarning: {warning}"));
    }
    out
}

fn format_link_summary(link: Option<&Value>) -> String {
    let Some(link) = link.filter(|v| v.is_object()) else {
        return "ok".into();
    };
    let mut parts = vec![
        format!("node={}", str_or(Some(link), "node", "-")),
        format!("mode={}", str_or(Some(link), "mode", "-")),
        format!("direction={}", str_or(Some(link), "direction", "-")),
        format!("approval={}", str_or(Some(link), "approvalState", "-")),
        format!("status={}", str_or(Some(link), "status", "-")),
    ];
    if let Some(url) = link
        .get("url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        parts.push(format!("url={}", mask_url(url)));
    }
    parts.join(" ")
}

fn format_links_list(res: &Value) -> String {
    let header = res
        .get("node")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(|node| {
            let short_id = res
                .get("nodeId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|id| format!(" (id: {})", short_node_id(id)))
                .unwrap_or_default();
            let owner = res
                .get("ownerName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|o| format!(" (owner: {o})"))
                .unwrap_or_default();
            let fp = res
                .get("fingerprint")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|f| format!(" [{f}]"))
                .unwrap_or_default();
            format!("Local node: {node}{short_id}{owner}{fp}")
        });
    let links = res
        .get("links")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if links.is_empty() {
        return match header {
            Some(h) => format!("{h}\nNo peer links configured."),
            None => "No peer links configured.".into(),
        };
    }
    let rows: Vec<Vec<String>> = links
        .iter()
        .map(|link| {
            let status = str_or(Some(link), "status", "no");
            let connected = if status == "connected" {
                "yes".into()
            } else {
                status
            };
            let url = link
                .get("url")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(mask_url)
                .unwrap_or_else(|| "-".into());
            let node_id = link
                .get("remoteNodeId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(short_node_id)
                .unwrap_or_else(|| "-".into());
            vec![
                str_or(Some(link), "node", "-"),
                node_id,
                str_or(Some(link), "mode", "-"),
                str_or(Some(link), "direction", "-"),
                str_or(Some(link), "approvalState", "-"),
                connected,
                url,
            ]
        })
        .collect();
    let table = format_table(
        &[
            "NODE",
            "NODE ID",
            "MODE",
            "DIRECTION",
            "APPROVAL",
            "CONNECTED",
            "URL",
        ],
        &rows,
    );
    let mut output = match header {
        Some(h) => format!("{h}\n{table}"),
        None => table,
    };
    for link in links {
        if let Some(error) = link
            .get("lastError")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            output.push_str(&format!("\n{}: {error}", str_or(Some(link), "node", "-")));
        }
    }
    output
}

fn short_node_id(node_id: &str) -> String {
    node_id.chars().take(8).collect()
}

fn format_link_detail(res: &Value) -> String {
    let link = res.get("link");
    let status = str_or(link, "status", "no");
    let connected = if status == "connected" {
        "yes".into()
    } else {
        status
    };
    let url = link
        .and_then(|l| l.get("url"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(mask_url)
        .unwrap_or_else(|| "-".into());
    let mut lines = vec![format!("Node:       {}", str_or(link, "node", "-"))];
    if let Some(wire) = link
        .and_then(|l| l.get("wireNodeName"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Wire node:  {wire}"));
    }
    if let Some(node_id) = link
        .and_then(|l| l.get("remoteNodeId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Node ID:    {node_id}"));
    }
    lines.extend([
        format!("Mode:       {}", str_or(link, "mode", "-")),
        format!("Direction:  {}", str_or(link, "direction", "-")),
        format!("Approval:   {}", str_or(link, "approvalState", "-")),
        format!("Connected:  {connected}"),
        format!("URL:        {url}"),
    ]);
    let peer_version = link
        .and_then(|l| l.get("remoteNexusVersion"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown");
    let our_version = res
        .get("localNexusVersion")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(env!("CARGO_PKG_VERSION"));
    lines.push(format!("Peer version: {peer_version}"));
    lines.push(format!("Our version:  {our_version}"));
    let queued_dms = link
        .and_then(|l| l.get("queuedDmCount"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if queued_dms > 0 {
        lines.push(format!("Queued DMs:   {queued_dms} (waiting for peer)"));
    }
    if let Some(owner) = link
        .and_then(|l| l.get("ownerName"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Owner:      {owner}"));
    }
    if let Some(fp) = link
        .and_then(|l| l.get("fingerprint"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Fingerprint: {fp}"));
    }
    if let Some(err) = link
        .and_then(|l| l.get("lastError"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("Last error: {err}"));
    }
    let threads = res
        .get("sharedThreads")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("Shared threads ({}):", threads.len()));
    for t in threads {
        lines.push(format!("  - {}", str_or(Some(t), "threadName", "?")));
    }
    let remote_agents = res
        .get("remoteAgents")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("Remote agents ({}):", remote_agents.len()));
    for a in remote_agents {
        let name = a
            .get("qualifiedName")
            .and_then(Value::as_str)
            .or_else(|| a.get("remoteName").and_then(Value::as_str))
            .or_else(|| a.get("agentId").and_then(Value::as_str))
            .unwrap_or("?");
        let presence = str_or(Some(a), "presence", "unknown");
        lines.push(format!("  - {name} ({presence})"));
    }
    lines.join("\n")
}

fn format_invites_list(res: &Value) -> String {
    let invites = res
        .get("invites")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if invites.is_empty() {
        return "No peer invites.".into();
    }
    let rows: Vec<Vec<String>> = invites
        .iter()
        .map(|inv| {
            let expires = inv
                .get("expiresAt")
                .and_then(Value::as_i64)
                .map(|ts| ts.to_string())
                .unwrap_or_else(|| "-".into());
            vec![
                str_or(Some(inv), "inviteId", "-"),
                str_or(Some(inv), "node", "*"),
                str_or(Some(inv), "mode", "-"),
                str_or(Some(inv), "status", "-"),
                expires,
            ]
        })
        .collect();
    format_table(
        &["INVITE_ID", "NODE", "MODE", "STATUS", "EXPIRES_AT"],
        &rows,
    )
}

#[path = "../../../tests/unit/cli_link.rs"]
mod tests;
