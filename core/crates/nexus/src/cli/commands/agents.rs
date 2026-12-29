//! Agents commands: durable identity and runtime operator surface.
//!
//! `nexus agents list` keeps the existing roster behavior. Reads use store read views; mutations
//! use daemon-managed command intents backed by the stable agent repos.

use std::process::ExitCode;

use clap::Subcommand;
use nexus_contracts::{
    AgentAccessGrantRequest, AgentAccessGrantResponse, AgentAccessRevokeRequest,
    AgentAccessRevokeResponse, AgentAccessRole, AgentCreateRequest, AgentCreateResponse,
    AgentCredentialCreateRequest, AgentCredentialCreateResponse, AgentCredentialRevokeRequest,
    AgentCredentialRevokeResponse, AgentOwnerTransferRequest, AgentOwnerTransferResponse,
    AgentRuntimeListResponse, AgentShowResponse, AutoReplyMode, HarnessId, MemberListRequest,
    MemberListResponse, MetadataEntityKind, MetadataResponse, MetadataSetRequest,
};

use crate::cli::commands::parse;
use crate::cli::read_client::ReadClient;
use crate::cli::render::finish_with;
use crate::cli::store_client::StoreClient;

/// `nexus agents <op>`.
#[derive(Subcommand, Debug)]
pub enum AgentsCmd {
    /// List agents in the caller's project (rows where the member has a harness).
    List,
    /// Create a durable agent identity.
    Create {
        name: String,
        #[arg(long, value_parser = parse::harness)]
        harness: Option<HarnessId>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long = "auto-reply", value_parser = parse::auto_reply)]
        auto_reply: Option<AutoReplyMode>,
    },
    /// Update settings on one durable agent identity (at least one setting is required).
    #[command(group(clap::ArgGroup::new("setting").required(true).multiple(true).args(["auto_reply", "mode", "proxy"])))]
    Update {
        name: String,
        #[arg(long = "auto-reply", value_parser = parse::auto_reply)]
        auto_reply: Option<AutoReplyMode>,
        /// Default approval mode applied on every launch, resume and switch (operator only).
        #[arg(long = "mode", value_parser = parse::approval_mode)]
        mode: Option<nexus_contracts::ApprovalMode>,
        /// Enable or disable the local model proxy for this agent (applies on next launch/resume).
        #[arg(long = "proxy", value_parser = parse::on_off_bool, value_name = "on|off")]
        proxy: Option<bool>,
    },
    /// Show one durable agent identity.
    Show { name: String },
    /// Grant delegated `/agent` session access. Order: `<agent-name> <principal> <role>`,
    /// where role is `viewer|co_owner`.
    GrantAccess {
        name: String,
        principal: String,
        #[arg(value_parser = parse::agent_access_role, value_name = "viewer|co_owner")]
        role: AgentAccessRole,
        #[arg(long)]
        project: Option<String>,
    },
    /// Revoke delegated `/agent` session access. Order: `<agent-name> <principal>`.
    RevokeAccess {
        name: String,
        principal: String,
        #[arg(long)]
        project: Option<String>,
    },
    /// Transfer durable managed-agent ownership. Order: `<agent-name> <new-owner>`.
    TransferOwner {
        name: String,
        owner: String,
        #[arg(long)]
        project: Option<String>,
    },
    /// Manage runtime credentials.
    #[command(subcommand)]
    Credentials(AgentCredentialsCmd),
    /// List runtimes for one durable agent identity.
    Runtimes {
        name: String,
        #[arg(long)]
        include_stopped: bool,
    },
    /// Compare stored registry state against observed processes, prompt readiness, and pending deliveries.
    Doctor {
        /// Optional agent name, agent_id, or session_id filter.
        #[arg(long)]
        name: Option<String>,
        /// Include stopped runtimes in the diagnostic output.
        #[arg(long)]
        include_stopped: bool,
    },
}

/// `nexus agents credentials <op>`.
#[derive(Subcommand, Debug)]
pub enum AgentCredentialsCmd {
    /// Create a runtime credential and print the plaintext secret once.
    Create {
        name: String,
        #[arg(long)]
        purpose: Option<String>,
        #[arg(long)]
        label: Option<String>,
        #[arg(long = "scope")]
        scopes: Vec<String>,
    },
    /// Revoke a runtime credential.
    Revoke { credential_id: String },
}

/// Dispatch an agents sub-command.
pub async fn run(store: &StoreClient, read: &ReadClient, cmd: AgentsCmd, json: bool) -> ExitCode {
    match cmd {
        AgentsCmd::List => list(read, json).await,
        AgentsCmd::Create {
            name,
            harness,
            project,
            role,
            auto_reply,
        } => create(store, name, harness, project, role, auto_reply, json).await,
        AgentsCmd::Update {
            name,
            auto_reply,
            mode,
            proxy,
        } => update(store, name, auto_reply, mode, proxy, json).await,
        AgentsCmd::Show { name } => show(read, name, json).await,
        AgentsCmd::GrantAccess {
            name,
            principal,
            role,
            project,
        } => grant_access(store, name, principal, role, project, json).await,
        AgentsCmd::RevokeAccess {
            name,
            principal,
            project,
        } => revoke_access(store, name, principal, project, json).await,
        AgentsCmd::TransferOwner {
            name,
            owner,
            project,
        } => transfer_owner(store, name, owner, project, json).await,
        AgentsCmd::Credentials(cmd) => credentials(store, cmd, json).await,
        AgentsCmd::Runtimes {
            name,
            include_stopped,
        } => runtimes(read, name, include_stopped, json).await,
        AgentsCmd::Doctor {
            name,
            include_stopped,
        } => doctor(read, name, include_stopped, json).await,
    }
}

async fn grant_access(
    client: &StoreClient,
    name: String,
    principal: String,
    role: AgentAccessRole,
    project: Option<String>,
    json: bool,
) -> ExitCode {
    let res: Result<AgentAccessGrantResponse, _> = client
        .command(
            nexus_store::command_kinds::agent::GRANT_ACCESS,
            &AgentAccessGrantRequest {
                agent_id: None,
                name,
                principal_agent_id: None,
                principal,
                project,
                role,
            },
        )
        .await;
    finish_with(res, json, |r| {
        format!(
            "{} -> {}:{} {}",
            r.name.as_deref().unwrap_or("<unnamed>"),
            r.project,
            r.principal,
            agent_access_role_label(r.role)
        )
    })
}

async fn revoke_access(
    client: &StoreClient,
    name: String,
    principal: String,
    project: Option<String>,
    json: bool,
) -> ExitCode {
    let res: Result<AgentAccessRevokeResponse, _> = client
        .command(
            nexus_store::command_kinds::agent::REVOKE_ACCESS,
            &AgentAccessRevokeRequest {
                agent_id: None,
                name,
                principal_agent_id: None,
                principal,
                project,
            },
        )
        .await;
    finish_with(res, json, |r| {
        format!(
            "{} -> {}:{} {}",
            r.name.as_deref().unwrap_or("<unnamed>"),
            r.project,
            r.principal,
            if r.revoked { "revoked" } else { "not_found" }
        )
    })
}

async fn transfer_owner(
    client: &StoreClient,
    name: String,
    owner: String,
    project: Option<String>,
    json: bool,
) -> ExitCode {
    let res: Result<AgentOwnerTransferResponse, _> = client
        .command(
            nexus_store::command_kinds::agent::TRANSFER_OWNER,
            &AgentOwnerTransferRequest {
                agent_id: None,
                name,
                owner_agent_id: None,
                owner,
                project,
            },
        )
        .await;
    finish_with(res, json, |r| {
        format!(
            "{} owner {}:{}",
            r.name.as_deref().unwrap_or("<unnamed>"),
            r.project,
            r.owner
        )
    })
}

async fn list(client: &ReadClient, json: bool) -> ExitCode {
    let req = MemberListRequest {
        project: None,
        include_offline: Some(true),
        include_dead: None,
    };
    let res: Result<MemberListResponse, _> = client.members(req).await;
    finish_with(res, json, |l| {
        let agents: Vec<_> = l.members.iter().filter(|m| m.agent.is_some()).collect();
        if agents.is_empty() {
            return "(no agents)".to_string();
        }
        let mut s = String::from("NAME       HARNESS   PRESENCE  WORK");
        for m in agents {
            s.push_str(&format!(
                "\n{:<10} {:<9} {:<9} {}",
                m.name.as_deref().unwrap_or("<unnamed>"),
                m.agent.as_deref().unwrap_or("-"),
                format!("{:?}", m.presence),
                m.current_work.as_deref().unwrap_or("-")
            ));
        }
        s
    })
}

async fn create(
    client: &StoreClient,
    name: String,
    default_harness: Option<HarnessId>,
    project: Option<String>,
    role: Option<String>,
    auto_reply: Option<AutoReplyMode>,
    json: bool,
) -> ExitCode {
    let res: Result<AgentCreateResponse, _> = client
        .command(
            nexus_store::command_kinds::agent::CREATE,
            &AgentCreateRequest {
                name,
                default_harness,
                project,
                role,
                auto_reply,
            },
        )
        .await;
    finish_with(res, json, |r| format_agent_summary(&r.agent))
}

async fn update(
    client: &StoreClient,
    name: String,
    auto_reply: Option<AutoReplyMode>,
    mode: Option<nexus_contracts::ApprovalMode>,
    proxy: Option<bool>,
    json: bool,
) -> ExitCode {
    let mut patch = serde_json::Map::new();
    if let Some(auto_reply) = auto_reply {
        patch.insert(
            nexus_store::repos::AGENT_AUTO_REPLY_METADATA_KEY.into(),
            auto_reply.as_str().into(),
        );
    }
    if let Some(mode) = mode {
        patch.insert(
            nexus_store::repos::AGENT_DEFAULT_MODE_METADATA_KEY.into(),
            mode.as_str().into(),
        );
    }
    if let Some(proxy) = proxy {
        patch.insert(
            nexus_store::repos::AGENT_PROXY_ENABLED_METADATA_KEY.into(),
            proxy.into(),
        );
    }
    let res: Result<MetadataResponse, _> = client
        .command(
            nexus_store::command_kinds::metadata::SET,
            &MetadataSetRequest {
                entity: MetadataEntityKind::Agent,
                id: name.clone(),
                id_kind: None,
                metadata: serde_json::Value::Object(patch),
                expected_revision: None,
                replace: Some(false),
            },
        )
        .await;
    finish_with(res, json, |r| {
        let setting = |key: &str| {
            r.metadata
                .get(key)
                .and_then(serde_json::Value::as_str)
                .unwrap_or("default")
                .to_string()
        };
        let proxy_label = match r
            .metadata
            .get(nexus_store::repos::AGENT_PROXY_ENABLED_METADATA_KEY)
            .and_then(serde_json::Value::as_bool)
        {
            Some(false) => "off",
            _ => "on",
        };
        format!(
            "{} auto_reply={} mode={} proxy={}",
            r.agent_id.as_deref().unwrap_or(&name),
            setting(nexus_store::repos::AGENT_AUTO_REPLY_METADATA_KEY),
            setting(nexus_store::repos::AGENT_DEFAULT_MODE_METADATA_KEY),
            proxy_label,
        )
    })
}

async fn show(client: &ReadClient, name: String, json: bool) -> ExitCode {
    let res: Result<AgentShowResponse, _> = client.agent_show(&name).await;
    finish_with(res, json, |r| {
        let mut out = format_agent_summary(&r.agent);
        if !r.runtimes.is_empty() {
            out.push_str("\nRUNTIMES");
            for runtime in &r.runtimes {
                let login = if runtime.active {
                    runtime
                        .account_login_name
                        .as_deref()
                        .or(runtime.account_login_handle.as_deref())
                        .map(|name| format!(" login={name}"))
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                out.push_str(&format!(
                    "\n{} {} {:?} {}{}",
                    runtime.runtime_id.0,
                    runtime.harness,
                    runtime.presence,
                    if runtime.active { "active" } else { "stopped" },
                    login
                ));
            }
        }
        out
    })
}

async fn credentials(client: &StoreClient, cmd: AgentCredentialsCmd, json: bool) -> ExitCode {
    match cmd {
        AgentCredentialsCmd::Create {
            name,
            purpose,
            label,
            scopes,
        } => {
            let scopes = if scopes.is_empty() {
                vec!["runtime:register".to_string()]
            } else {
                scopes
            };
            let res: Result<AgentCredentialCreateResponse, _> = client
                .command(
                    nexus_store::command_kinds::agent::credential::CREATE,
                    &AgentCredentialCreateRequest {
                        agent_id: None,
                        name: Some(name),
                        label,
                        purpose,
                        scopes,
                    },
                )
                .await;
            finish_with(res, json, |r| {
                format!(
                    "{} credential {} secret {}",
                    r.agent_id.0, r.credential_id.0, r.secret
                )
            })
        }
        AgentCredentialsCmd::Revoke { credential_id } => {
            let res: Result<AgentCredentialRevokeResponse, _> = client
                .command(
                    nexus_store::command_kinds::agent::credential::REVOKE,
                    &AgentCredentialRevokeRequest {
                        credential_id: credential_id.into(),
                    },
                )
                .await;
            finish_with(res, json, |r| {
                format!(
                    "{} {}",
                    r.credential_id.0,
                    if r.revoked { "revoked" } else { "not revoked" }
                )
            })
        }
    }
}

async fn runtimes(
    client: &ReadClient,
    name: String,
    include_stopped: bool,
    json: bool,
) -> ExitCode {
    let res: Result<AgentRuntimeListResponse, _> =
        client.agent_runtimes(&name, include_stopped).await;
    finish_with(res, json, |r| {
        if r.runtimes.is_empty() {
            return "(no runtimes)".to_string();
        }
        let mut out = String::from("RUNTIME     HARNESS   PRESENCE  STATE");
        for runtime in &r.runtimes {
            out.push_str(&format!(
                "\n{:<11} {:<9} {:<9} {}",
                runtime.runtime_id.0,
                runtime.harness,
                nexus_common::presence::presence_token(runtime.presence),
                if runtime.active { "active" } else { "stopped" }
            ));
        }
        out
    })
}

async fn doctor(
    client: &ReadClient,
    name: Option<String>,
    include_stopped: bool,
    json: bool,
) -> ExitCode {
    let res = client.agents_doctor(name, include_stopped).await;
    match res {
        Ok(report) => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".into())
                );
            } else if report.agents.is_empty() {
                println!("(no matching agents)");
            } else {
                println!(
                    "AGENT        HARNESS  MODE   REGISTRY              OBSERVED                   PROMPT        PENDING  STATUS"
                );
                for a in &report.agents {
                    let reg = format!(
                        "{}/{} pid={}",
                        if a.registry_active {
                            "active"
                        } else {
                            "stopped"
                        },
                        a.registry_presence,
                        a.registry_os_pid
                            .map(|p| p.to_string())
                            .unwrap_or_else(|| "NULL".into())
                    );
                    let obs = if a.transport == "acp" {
                        format!(
                            "acp={} phase={} turn={}",
                            a.acp_live.map_or("?", |v| if v { "live" } else { "dead" }),
                            a.acp_phase.as_deref().unwrap_or("-"),
                            if a.active_turn { "busy" } else { "idle" }
                        )
                    } else {
                        let build_tag = match a.mux_build_matches_daemon {
                            Some(true) => "match",
                            Some(false) => "OLD_BUILD",
                            None => "-",
                        };
                        format!(
                            "pid={} mux={} build={}",
                            a.observed_pid_alive
                                .map_or("?", |v| if v { "alive" } else { "DEAD" }),
                            a.mux_owner_state.as_deref().unwrap_or("-"),
                            build_tag
                        )
                    };
                    let pending = format!("{}/{}inj", a.pending_deliveries, a.injecting_deliveries);
                    let status = if a.healthy {
                        "OK".to_string()
                    } else if a.quota_exhausted {
                        let mut extra = Vec::new();
                        if let Some(reset) = a.quota_reset_at.as_deref() {
                            extra.push(format!("resets={reset}"));
                        }
                        if let Some(acc) = a.quota_account_ref.as_deref() {
                            if !acc.eq_ignore_ascii_case("unknown-login")
                                && !acc.starts_with("acc_")
                            {
                                extra.push(format!("account={acc}"));
                            }
                        }
                        if let Some(model) = a.quota_model.as_deref() {
                            extra.push(format!("model={model}"));
                        }
                        if extra.is_empty() {
                            format!("QUOTA_EXHAUSTED({})", a.discrepancies.join(","))
                        } else {
                            format!("QUOTA_EXHAUSTED({})", extra.join(" "))
                        }
                    } else {
                        format!("DRIFT({})", a.discrepancies.join(","))
                    };
                    println!(
                        "{:<12} {:<8} {:<6} {:<21} {:<26} {:<18} {:<8} {}",
                        a.name,
                        a.harness,
                        if a.transport == "acp" {
                            "acp"
                        } else {
                            "headed"
                        },
                        reg,
                        obs,
                        a.prompt_readiness,
                        pending,
                        status
                    );
                }
            }
            if report.healthy {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(err) => finish_with::<serde_json::Value>(Err(err), json, |_| String::new()),
    }
}

fn format_agent_summary(agent: &nexus_contracts::AgentSummary) -> String {
    let auto_reply = agent.auto_reply.map(AutoReplyMode::as_str).unwrap_or("-");
    format!(
        "{} {} {} auto_reply={}",
        agent.agent_id.0,
        agent.name.as_deref().unwrap_or("<unnamed>"),
        agent
            .default_harness
            .as_ref()
            .map(HarnessId::as_str)
            .unwrap_or("-"),
        auto_reply
    ) + &agent
        .default_mode
        .map(|mode| format!(" mode={}", mode.as_str()))
        .unwrap_or_default()
        + &agent
            .proxy_enabled
            .map(|enabled| format!(" proxy={}", if enabled { "on" } else { "off" }))
            .unwrap_or_default()
}

fn agent_access_role_label(role: AgentAccessRole) -> &'static str {
    match role {
        AgentAccessRole::Viewer => "viewer",
        AgentAccessRole::CoOwner => "co_owner",
    }
}
