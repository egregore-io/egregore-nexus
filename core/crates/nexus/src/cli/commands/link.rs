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
    /// Show detailed peer link status, grants, shared threads, and remote agents.
    Show { node: String },
    /// Approve a pending inbound peer link.
    Approve { node: String },
    /// Refuse a pending or active peer link and revoke its grants.
    Refuse { node: String },
    /// Grant a peer node revocable access to a local agent or thread.
    Grant(LinkGrantArgs),
    /// Share a local agent with a peer node (alias of `nexus link grant <node> agent <agent>`).
    Share(LinkShareArgs),
    /// Revoke all grants for a peer node, or a single agent/thread grant.
    Revoke(LinkRevokeArgs),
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
}

#[derive(Args, Debug)]
pub struct LinkInviteArgs {
    /// Link mode (`talk` or `owner`).
    #[arg(long)]
    pub mode: Option<String>,
    /// Expected peer node slug (optional for Talk invites).
    #[arg(long)]
    pub node: Option<String>,
    /// Repeatable bundled grant (`agent:<nameOrId>` or `thread:<name>`).
    #[arg(long = "grant", value_name = "KIND:TARGET")]
    pub grants: Vec<String>,
    /// Expiry duration (e.g. `30s`, `15m`, `2h`, `1d`; 1s..7d).
    #[arg(long)]
    pub ttl: Option<String>,
    /// Public URL advertised inside the `nxinvite_` code.
    #[arg(long = "public-url")]
    pub public_url: Option<String>,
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

#[derive(Args, Debug)]
pub struct LinkGrantArgs {
    /// Peer node name.
    pub node: String,
    /// Subject kind (`agent` or `thread`).
    pub subject_kind: String,
    /// Local agent name/id or thread name.
    pub target: String,
    /// Comma-separated capabilities (repeatable), e.g. `dm,session.read`.
    #[arg(long = "cap", value_name = "CAPS")]
    pub caps: Vec<String>,
}

#[derive(Args, Debug)]
pub struct LinkShareArgs {
    /// Local agent name or `a_*` id.
    pub agent: String,
    /// Peer node name.
    pub node: String,
    /// Comma-separated capabilities (repeatable), e.g. `dm,session.read`.
    #[arg(long = "cap", value_name = "CAPS")]
    pub caps: Vec<String>,
}

#[derive(Args, Debug)]
pub struct LinkRevokeArgs {
    /// Peer node name.
    pub node: String,
    /// Optional subject kind (`agent` or `thread`).
    pub subject_kind: Option<String>,
    /// Optional agent name/id or thread name.
    pub target: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GrantSpec {
    subject_kind: String,
    target: String,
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
                    .map_err(|err| LinkError::Lifecycle(format!("failed to start daemon: {err}")))?;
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
            let data = client.get_link_json("/api/v1/links").await.map_err(LinkError::Http)?;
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
            let human = format!("Approved peer link: {}", format_link_summary(data.get("link")));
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
            let human = format!("Refused peer link: {}", format_link_summary(data.get("link")));
            Ok((data, human))
        }
        LinkCmd::Grant(args) => {
            let node = normalize_node(&args.node, "grant")?;
            let kind = args.subject_kind.trim().to_ascii_lowercase();
            let target = args.target.trim().to_string();
            if (kind != "agent" && kind != "thread") || target.is_empty() {
                return Err(LinkError::Usage(
                    "grant requires <node> <agent|thread> <nameOrId>".into(),
                ));
            }
            let caps = parse_capabilities(&args.caps)?;
            let client = discover_gateway(home)?;
            run_grant(&client, &node, &kind, &target, caps).await
        }
        LinkCmd::Share(args) => {
            let node = normalize_node(&args.node, "share")?;
            let agent = args.agent.trim().to_string();
            if agent.is_empty() {
                return Err(LinkError::Usage("share requires <agent> <node>".into()));
            }
            let caps = parse_capabilities(&args.caps)?;
            let client = discover_gateway(home)?;
            run_grant(&client, &node, "agent", &agent, caps).await
        }
        LinkCmd::Revoke(args) => {
            let node = normalize_node(&args.node, "revoke")?;
            let client = discover_gateway(home)?;
            match (args.subject_kind, args.target) {
                (None, None) => {
                    let path = format!("/api/v1/links/{}/grants", encode_component(&node));
                    let data = client
                        .delete_link_json(&path)
                        .await
                        .map_err(LinkError::Http)?;
                    let count = data
                        .get("revokedCount")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    Ok((data, format!("Revoked {count} grant(s) on {node}")))
                }
                (Some(raw_kind), Some(raw_target)) => {
                    let kind = raw_kind.trim().to_ascii_lowercase();
                    let target = raw_target.trim().to_string();
                    if (kind != "agent" && kind != "thread") || target.is_empty() {
                        return Err(LinkError::Usage(
                            "revoke requires <node> or <node> <agent|thread> <nameOrId>".into(),
                        ));
                    }
                    let subject_id = if kind == "agent" {
                        resolve_local_agent_id(&client, &target, true).await?
                    } else {
                        target
                    };
                    let path = format!(
                        "/api/v1/links/{}/grants/{}/{}",
                        encode_component(&node),
                        encode_component(&kind),
                        encode_component(&subject_id)
                    );
                    let data = client
                        .delete_link_json(&path)
                        .await
                        .map_err(LinkError::Http)?;
                    Ok((data, format!("Revoked {kind}:{subject_id} on {node}")))
                }
                _ => Err(LinkError::Usage(
                    "revoke requires <node> or <node> <agent|thread> <nameOrId>".into(),
                )),
            }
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
            Ok((
                data,
                format!("Shared thread #{clean_thread} with {node}"),
            ))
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
            Ok((
                data,
                format!("Unshared thread #{clean_thread} from {node}"),
            ))
        }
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
    let mut parsed_grants = Vec::with_capacity(args.grants.len());
    for raw in &args.grants {
        parsed_grants.push(parse_grant_spec(raw)?);
    }

    let wants_talk = mode.as_deref() == Some("talk");
    if wants_talk {
        bootstrap.enable_talk_persisted(home)?;
    }

    let client = ensure_gateway_client(home, bootstrap, wants_talk, wants_talk).await?;

    let mut grants_json = Vec::with_capacity(parsed_grants.len());
    for g in &parsed_grants {
        let subject_id = if g.subject_kind == "agent" {
            resolve_local_agent_id(&client, &g.target, false).await?
        } else {
            g.target.clone()
        };
        grants_json.push(json!({
            "subjectKind": g.subject_kind,
            "subjectId": subject_id,
        }));
    }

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
    if !grants_json.is_empty() {
        body.insert("grants".into(), Value::Array(grants_json));
    }
    let body_value = Value::Object(body);

    let data = post_with_talk_restart(
        home,
        bootstrap,
        &client,
        "/api/v1/links/invites",
        &body_value,
    )
    .await?;
    let human = format_invite_result(&data);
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

    let human = format!("Accepted peer link: {}", format_link_summary(data.get("link")));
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
        Ok(None) => Err(LinkError::Usage(format!(
            "Gateway discovery file not found at {}. Start the local Nexus Gateway first.",
            home.join("gateway.json").display()
        ))),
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

async fn run_grant(
    client: &GatewayReadClient,
    node: &str,
    subject_kind: &str,
    target: &str,
    capabilities: Option<Vec<String>>,
) -> Result<(Value, String), LinkError> {
    let subject_id = if subject_kind == "agent" {
        resolve_local_agent_id(client, target, false).await?
    } else {
        target.to_string()
    };
    let mut body = json!({
        "subjectKind": subject_kind,
        "subjectId": subject_id,
    });
    if let Some(caps) = capabilities {
        body.as_object_mut()
            .expect("json! produces object")
            .insert("capabilities".into(), json!(caps));
    }
    let path = format!("/api/v1/links/{}/grants", encode_component(node));
    let data = client
        .post_link_json(&path, &body)
        .await
        .map_err(LinkError::Http)?;
    let grant = data.get("grant");
    let kind_out = grant
        .and_then(|g| g.get("subjectKind"))
        .and_then(Value::as_str)
        .unwrap_or(subject_kind);
    let id_out = grant
        .and_then(|g| g.get("subjectId"))
        .and_then(Value::as_str)
        .unwrap_or(&subject_id);
    let caps_out = grant
        .and_then(|g| g.get("capabilities"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default();
    let cap_suffix = if caps_out.is_empty() {
        String::new()
    } else {
        format!(" [{caps_out}]")
    };
    let human = format!("Granted {kind_out}:{id_out} on {node}{cap_suffix}");
    Ok((data, human))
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

fn parse_grant_spec(raw: &str) -> Result<GrantSpec, LinkError> {
    let Some((raw_kind, raw_target)) = raw.split_once(':') else {
        return Err(LinkError::Usage(format!(
            "Invalid --grant \"{raw}\". Expected agent:<nameOrId> or thread:<name>."
        )));
    };
    let subject_kind = raw_kind.trim().to_ascii_lowercase();
    let target = raw_target.trim().to_string();
    if (subject_kind != "agent" && subject_kind != "thread") || target.is_empty() {
        return Err(LinkError::Usage(format!(
            "Invalid --grant \"{raw}\". Expected agent:<nameOrId> or thread:<name>."
        )));
    }
    Ok(GrantSpec {
        subject_kind,
        target,
    })
}

fn parse_capabilities(raw: &[String]) -> Result<Option<Vec<String>>, LinkError> {
    if raw.is_empty() {
        return Ok(None);
    }
    let mut caps = Vec::new();
    for entry in raw {
        let parts: Vec<String> = entry
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if parts.is_empty() {
            return Err(LinkError::Usage(
                "--cap requires at least one capability".into(),
            ));
        }
        caps.extend(parts);
    }
    Ok(Some(caps))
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

pub(crate) fn looks_like_agent_id(value: &str) -> bool {
    if let Some(rest) = value.strip_prefix("a_") {
        return !rest.is_empty()
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    }
    if value.len() == 36 {
        let parts: Vec<&str> = value.split('-').collect();
        if parts.len() == 5
            && [parts[0].len(), parts[1].len(), parts[2].len(), parts[3].len(), parts[4].len()]
                == [8, 4, 4, 4, 12]
        {
            return parts
                .iter()
                .all(|p| p.bytes().all(|b| b.is_ascii_hexdigit()));
        }
    }
    false
}

async fn resolve_local_agent_id(
    client: &GatewayReadClient,
    name_or_id: &str,
    allow_fallback: bool,
) -> Result<String, LinkError> {
    let clean = name_or_id.trim();
    if clean.is_empty() {
        return Err(LinkError::Usage(
            "agent name or id must not be empty".into(),
        ));
    }
    if looks_like_agent_id(clean) {
        return Ok(clean.to_string());
    }

    let payload = client
        .get_link_json("/api/v1/members?includeOffline=true")
        .await
        .map_err(LinkError::Http)?;
    let members = payload
        .as_array()
        .or_else(|| payload.get("members").and_then(Value::as_array))
        .ok_or_else(|| {
            LinkError::Http(GatewayHttpError {
                status: Some(StatusCode::OK),
                code: Some("invalid_members_response".into()),
                message: "Unexpected response shape from GET /api/v1/members".into(),
                body: Some(payload.clone()),
            })
        })?;

    let mut local_named = Vec::new();
    for m in members {
        let Some(obj) = m.as_object() else { continue };
        if obj.get("remote").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if obj.get("name").and_then(Value::as_str) == Some(clean) {
            local_named.push(obj);
        }
    }

    let agent_matches: Vec<&str> = local_named
        .iter()
        .filter(|m| {
            let kind = m.get("kind").and_then(Value::as_str).unwrap_or("");
            !matches!(kind, "human" | "local.human" | "notification")
        })
        .filter_map(|m| {
            m.get("agentId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
        })
        .collect();

    if agent_matches.len() == 1 {
        return Ok(agent_matches[0].to_string());
    }
    if agent_matches.len() > 1 {
        return Err(LinkError::Usage(format!(
            "Ambiguous agent name \"{clean}\" (matches: {}). Pass an explicit agentId.",
            agent_matches.join(", ")
        )));
    }
    if local_named.iter().any(|m| {
        matches!(
            m.get("kind").and_then(Value::as_str),
            Some("human" | "local.human")
        )
    }) {
        return Err(LinkError::Usage(format!(
            "Member \"{clean}\" is a human, not a local agent."
        )));
    }
    if allow_fallback {
        return Ok(clean.to_string());
    }
    Err(LinkError::Http(GatewayHttpError {
        status: Some(StatusCode::NOT_FOUND),
        code: Some("agent_not_found".into()),
        message: format!("Local agent \"{clean}\" not found in /api/v1/members."),
        body: None,
    }))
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

fn format_invite_result(res: &Value) -> String {
    let invite = res.get("invite");
    let mut lines = vec![
        format!("Invite ID: {}", str_or(invite, "inviteId", "-")),
        format!("Mode:      {}", str_or(invite, "mode", "-")),
        format!("Node:      {}", str_or(invite, "node", "*")),
        format!(
            "Expires:   {}",
            invite
                .and_then(|i| i.get("expiresAt"))
                .and_then(Value::as_i64)
                .map(|ts| ts.to_string())
                .unwrap_or_else(|| "unknown".into())
        ),
    ];
    if let Some(grants) = invite.and_then(|i| i.get("grants")).and_then(Value::as_array) {
        if !grants.is_empty() {
            let formatted = grants
                .iter()
                .map(|g| format!("{}:{}", str_or(Some(g), "subjectKind", "?"), str_or(Some(g), "subjectId", "?")))
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!("Grants:    {formatted}"));
        }
    }
    if let Some(code) = res.get("inviteCode").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        lines.push("Invite code:".into());
        lines.push(code.to_string());
    } else if let Some(token) = res.get("token").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        lines.push(format!("Token: {token}"));
        lines.push(
            "Hint: No inviteCode was generated because the Gateway has no publicUrl configured and --public-url was omitted. Pass --public-url <url> to generate an nxinvite_... code, or run accept with --node, --url, and --token.".into(),
        );
    }
    lines.join("\n")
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
    if let Some(url) = link.get("url").and_then(Value::as_str).filter(|s| !s.is_empty()) {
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
    match header {
        Some(h) => format!("{h}\n{table}"),
        None => table,
    }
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
    if let Some(owner) = link.and_then(|l| l.get("ownerName")).and_then(Value::as_str).filter(|s| !s.is_empty()) {
        lines.push(format!("Owner:      {owner}"));
    }
    if let Some(fp) = link.and_then(|l| l.get("fingerprint")).and_then(Value::as_str).filter(|s| !s.is_empty()) {
        lines.push(format!("Fingerprint: {fp}"));
    }
    if let Some(err) = link.and_then(|l| l.get("lastError")).and_then(Value::as_str).filter(|s| !s.is_empty()) {
        lines.push(format!("Last error: {err}"));
    }
    let grants = res.get("grants").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    lines.push(format!("Grants ({}):", grants.len()));
    for g in grants {
        let caps = g
            .get("capabilities")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(","))
            .unwrap_or_default();
        let cap_suffix = if caps.is_empty() { String::new() } else { format!(" [{caps}]") };
        lines.push(format!(
            "  - {}:{}{}",
            str_or(Some(g), "subjectKind", "?"),
            str_or(Some(g), "subjectId", "?"),
            cap_suffix
        ));
    }
    let threads = res.get("sharedThreads").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
    lines.push(format!("Shared threads ({}):", threads.len()));
    for t in threads {
        lines.push(format!("  - {}", str_or(Some(t), "threadName", "?")));
    }
    let remote_agents = res.get("remoteAgents").and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]);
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
            let grants = inv
                .get("grants")
                .and_then(Value::as_array)
                .filter(|a| !a.is_empty())
                .map(|a| {
                    a.iter()
                        .map(|g| format!("{}:{}", str_or(Some(g), "subjectKind", "?"), str_or(Some(g), "subjectId", "?")))
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .unwrap_or_else(|| "-".into());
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
                grants,
            ]
        })
        .collect();
    format_table(
        &["INVITE_ID", "NODE", "MODE", "STATUS", "EXPIRES_AT", "GRANTS"],
        &rows,
    )
}

#[path = "../../../tests/unit/cli_link.rs"]
mod tests;
