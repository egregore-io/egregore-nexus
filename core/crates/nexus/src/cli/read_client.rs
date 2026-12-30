//! Daemon-IPC CLI read views.
//!
//! Production CLI and MCP reads cross the daemon-owned local socket/pipe so the daemon remains
//! the sole durable-store client. Direct-store construction remains an explicit integration-test
//! seam for exercising the same view assembly against an in-memory store.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Serialize;

use nexus_common::{now, Config};
use nexus_contracts::{
    codes, AgentId, AgentRuntimeListRequest, AgentRuntimeListResponse, AgentRuntimeSummary,
    AgentShowRequest, AgentShowResponse, AgentSummary, Caller, ContractError, DaemonIpcCall,
    DaemonIpcCaller, DaemonIpcRequest, HarnessId, HeartbeatResponse, HistoryRequest,
    HistoryResponse, IdentityPort, Kind, Locality, MemberListRequest, MemberListResponse,
    LocalNameMatch, LocalNameMatches, MemberSummary, NameKind, NameResolution, ResolveRequest,
    ResolveSubject, Message, MessageId, Presence, RegisterRequest, RegisterResponse, SearchPort,
    SearchRequest, SearchResponse, SessionId, Source, SourceListResponse, SourceRef, SpawnRequest,
    StatusRequest, StatusResponse, ThreadListResponse, ThreadMembersRequest, ThreadSummary, Tier,
    TopicListResponse, TopicSummary, Whoami, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{
    AgentRef, AgentRuntimes, Agents, DeveloperEvents, IdentitySessions, Messages,
    NativeThreadBindings, Sessions, Sources, Threads, Topics,
};
use nexus_store::types::{AgentRow, AgentRuntimeRow, SessionRow};
use nexus_store::Store;

use crate::daemon::claude_resume_harvest::{
    default_home, harvest_claude_resume_id_for_runtime, revive_failure_truth,
    ClaudeResumeHarvestStatus,
};
use crate::daemon::hermes_native_forwarder::HermesRuntimeStateRepo;
use crate::daemon::opencode_native_forwarder::OpenCodeRuntimeStateRepo;
use crate::harness_registry::harness_registry_by_id;
use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};
use nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo;
use nexus_harness_claude::storage::ClaudeRuntimeStateRepo;
use nexus_harness_codex::storage::CodexRuntimeStateRepo;
use nexus_harness_core::ResumeStyle;

use super::gateway_read_client::{GatewayLocalAuth, GatewayReadClient};

const DEFAULT_DAEMON_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Read client for CLI and MCP commands that do not need command-intent side effects.
#[derive(Clone)]
pub struct ReadClient {
    backend: ReadClientBackend,
    caller: ReadCaller,
    heartbeat_ttl_ms: i64,
}

#[derive(Clone)]
enum ReadClientBackend {
    Daemon(PathBuf),
    DirectStore(Arc<Store>),
}

#[derive(Debug, Clone)]
struct ReadCaller {
    agent_id: Option<String>,
    name: String,
    project: String,
    session_id: Option<String>,
    client_key: Option<String>,
    kind: Kind,
    tier: Tier,
    locality: Locality,
    access: Option<String>,
    principal_id: Option<String>,
}

/// Canonical target and launch-shape preview for an existing runtime. `resume` submits the
/// exact `session_id` through `harness.revive`; native launch hints never select its identity.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AttachRevivePlan {
    /// The compatibility session row being revived.
    pub session_id: SessionId,
    /// Stable agent identity id when this runtime belongs to a registered agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Addressable agent name to reuse for the revived runtime.
    pub name: String,
    /// Project that owns the revived runtime.
    pub project: String,
    /// Fully-resolved daemon launch request. Attach currently uses this request with `harness.launch`, then
    /// re-resolves the local terminal target and attaches to the newly materialized runtime.
    pub spawn: SpawnRequest,
}

/// Backend-neutral local terminal attach descriptor.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PtyAttachDescriptor {
    /// Nexus session id whose local terminal is being attached.
    pub session_id: SessionId,
    /// Backend that owns the local terminal runtime.
    pub backend: String,
    /// Command argv the CLI should exec to attach to the runtime.
    pub argv: Vec<String>,
    /// Optional command argv that probes whether the local attach target still exists.
    pub liveness_argv: Option<Vec<String>>,
}

impl ReadClient {
    /// Connect to the daemon-owned local endpoint using the ambient CLI identity.
    pub async fn from_config() -> Result<ReadClient, ContractError> {
        let config = Config::load();
        Ok(ReadClient::new_daemon(
            crate::daemon::lifecycle::nexus_home(),
            ReadCaller::from_env()?,
            config.heartbeat_ttl_ms,
        ))
    }

    /// Connect to the daemon-owned local endpoint with an explicit MCP/harness identity.
    pub async fn from_config_with_identity(
        identity: RegisterRequest,
    ) -> Result<ReadClient, ContractError> {
        let config = Config::load();
        Ok(ReadClient::new_daemon(
            crate::daemon::lifecycle::nexus_home(),
            ReadCaller::from_register(identity),
            config.heartbeat_ttl_ms,
        ))
    }

    /// Build a read client over an existing store. Integration tests use this to avoid any daemon
    /// transport while sharing rows with command-worker tests.
    pub fn from_store_with_caller_for_tests(
        store: Arc<Store>,
        name: impl Into<String>,
        project: impl Into<String>,
        session_id: Option<String>,
        client_key: Option<String>,
        tier: Tier,
    ) -> ReadClient {
        let kind = if tier == Tier::Admin {
            Kind::Human
        } else {
            Kind::Agent
        };
        ReadClient::new_store(
            store,
            ReadCaller {
                agent_id: None,
                name: name.into(),
                project: project.into(),
                session_id,
                client_key,
                kind,
                tier,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            },
            Config::default().heartbeat_ttl_ms,
        )
    }

    /// Build a daemon-IPC read client rooted at an isolated test home.
    pub fn from_daemon_for_tests(home: PathBuf) -> ReadClient {
        ReadClient::new_daemon(
            home,
            ReadCaller::local_operator(),
            Config::default().heartbeat_ttl_ms,
        )
    }

    /// Build a daemon-IPC read client rooted at an isolated test home with an explicit agent identity.
    pub fn from_daemon_with_identity_for_tests(
        home: PathBuf,
        identity: RegisterRequest,
    ) -> ReadClient {
        ReadClient::new_daemon(
            home,
            ReadCaller::from_register(identity),
            Config::default().heartbeat_ttl_ms,
        )
    }

    fn new_store(store: Arc<Store>, caller: ReadCaller, heartbeat_ttl_ms: i64) -> ReadClient {
        ReadClient {
            backend: ReadClientBackend::DirectStore(store),
            caller,
            heartbeat_ttl_ms,
        }
    }

    fn new_daemon(home: PathBuf, caller: ReadCaller, heartbeat_ttl_ms: i64) -> ReadClient {
        ReadClient {
            backend: ReadClientBackend::Daemon(home),
            caller,
            heartbeat_ttl_ms,
        }
    }

    fn store(&self) -> &Arc<Store> {
        match &self.backend {
            ReadClientBackend::DirectStore(store) => store,
            ReadClientBackend::Daemon(_) => {
                unreachable!("daemon-backed read methods must cross daemon_query")
            }
        }
    }

    async fn daemon_query<Req, Res>(&self, method: &str, params: &Req) -> Result<Res, ContractError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let ReadClientBackend::Daemon(home) = &self.backend else {
            unreachable!("daemon_query requires the daemon backend")
        };
        let request_id = format!("query-{}", uuid::Uuid::new_v4());
        let response = crate::daemon::daemon_ipc::call_daemon_ipc(
            home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id,
                caller: Some(self.caller.to_ipc()),
                call: DaemonIpcCall::Query {
                    method: method.to_string(),
                    params: serde_json::to_value(params).map_err(json_err)?,
                },
            },
            DEFAULT_DAEMON_QUERY_TIMEOUT,
        )
        .await
        .map_err(ipc_err)?;
        if let Some(error) = response.error {
            return Err(ContractError {
                code: error.code,
                message: error.message,
            });
        }
        serde_json::from_value(response.result.unwrap_or(serde_json::Value::Null)).map_err(json_err)
    }

    /// Read the live daemon report without invoking the proxy's operator-only worker.
    pub async fn proxy_health(&self) -> Result<serde_json::Value, ContractError> {
        self.daemon_query("proxy.status", &serde_json::Value::Null).await
    }

    /// Inspect proxy registration through daemon IPC without opening or creating its database.
    pub async fn proxy_status(
        &self,
        req: nexus_contracts::ProxyStatusRequest,
    ) -> Result<nexus_contracts::ProxyPluginStatus, ContractError> {
        if req.plugin_id != "egregore.proxy" && req.plugin_id != "egregore.proxy.generic" {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "unsupported plugin id; expected egregore.proxy or egregore.proxy.generic"
                    .into(),
            });
        }
        let ReadClientBackend::Daemon(home) = &self.backend else {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "plugin status requires authenticated daemon IPC".into(),
            });
        };
        // Only a genuinely nonexistent home proves no registration. An existing home with a
        // missing/stale daemon is unavailable, never inferred absent by probing its database.
        match std::fs::symlink_metadata(home) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(nexus_contracts::ProxyPluginStatus::absent(req.plugin_id));
            }
            Err(_) => {
                return Ok(nexus_contracts::ProxyPluginStatus::unavailable(
                    req.plugin_id,
                    "Nexus Proxy registration authority is unavailable.",
                ))
            }
            Ok(_) => {}
        }
        match self.daemon_query("plugin.status", &req).await {
            Ok(value) => Ok(value),
            Err(error) if error.code == codes::UNAUTHORIZED || error.code == codes::INVALID_PARAMS => Err(error),
            Err(_) => Ok(nexus_contracts::ProxyPluginStatus::unavailable(req.plugin_id,"The Nexus daemon is unavailable; proxy registration cannot be inspected without authenticated daemon IPC.")),
        }
    }

    /// Resolve the current caller's identity.
    pub async fn whoami(&self) -> Result<Whoami, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self.daemon_query("whoami", &serde_json::Value::Null).await;
        }
        match self.session_row().await? {
            Some(row) => Ok(Whoami {
                agent_id: match row.agent_id.as_deref() {
                    Some(agent_id) => Some(AgentId(agent_id.to_string())),
                    None => match row.name.as_deref() {
                        Some(name) => self.agent_id_for_name(name).await?,
                        None => None,
                    },
                },
                name: row.name,
                session_id: row.session_id,
                role: row.role,
                tier: tier_from_store(&row.tier),
                project: row.project,
                presence: nexus_common::presence::presence_from_token(row.presence.as_deref()),
            }),
            None if self.caller.is_local_operator() => Ok(Whoami {
                agent_id: None,
                name: Some(self.caller.name.clone()),
                session_id: SessionId(
                    self.caller
                        .session_id
                        .clone()
                        .unwrap_or_else(|| "local-operator".to_string()),
                ),
                role: None,
                tier: Tier::Admin,
                project: self.caller.project.clone(),
                presence: Presence::Online,
            }),
            None => Err(ContractError {
                code: codes::NOT_FOUND,
                message: format!("caller not registered: {}", self.caller.name),
            }),
        }
    }

    /// The caller's durable identity as the daemon has verified it.
    pub async fn caller_identity(&self) -> Result<LocalNameMatch, ContractError> {
        if !matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return Err(name_resolution_unavailable());
        }
        let request = ResolveRequest {
            subject: Some(ResolveSubject::Caller),
            ..Default::default()
        };
        let found: LocalNameMatches = self.daemon_query("identities.resolve", &request).await?;
        found.matches.into_iter().next().ok_or_else(|| ContractError {
            code: codes::NOT_FOUND,
            message: "the caller has no durable identity".into(),
        })
    }

    /// Resolve a name on this and on linked computers through the running Gateway.
    pub async fn resolve_name(
        &self,
        name: &str,
        kind: Option<NameKind>,
    ) -> Result<NameResolution, ContractError> {
        let ReadClientBackend::Daemon(home) = &self.backend else {
            return Err(name_resolution_unavailable());
        };
        let auth = self.gateway_local_auth_for().ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "resolve requires a registered agent or the local operator".into(),
        })?;
        GatewayReadClient::discover(home)?
            .resolve_name(&auth, name, kind)
            .await
    }

    /// List the global member directory, optionally filtered by project metadata, using the same
    /// heartbeat-staleness rule as the daemon.
    pub async fn members(
        &self,
        req: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        if let ReadClientBackend::Daemon(home) = &self.backend {
            let mut response: MemberListResponse = self.daemon_query("members", &req).await?;
            if req.project.is_none() {
                if let Some(auth) = self.gateway_local_auth_for() {
                    if let Ok(gateway) = GatewayReadClient::discover(home) {
                        if let Ok(remote) = gateway
                            .remote_members(req.include_offline.unwrap_or(false), &auth)
                            .await
                        {
                            let mut seen: std::collections::HashSet<String> = response
                                .members
                                .iter()
                                .filter_map(|m| m.name.clone())
                                .collect();
                            for member in remote {
                                let fresh = member
                                    .name
                                    .as_ref()
                                    .map(|name| seen.insert(name.clone()))
                                    .unwrap_or(true);
                                if fresh {
                                    response.members.push(member);
                                }
                            }
                        }
                    }
                }
            }
            return Ok(response);
        }
        let include_offline = req.include_offline.unwrap_or(false);
        let include_dead = req.include_dead.unwrap_or(false);
        let ts = now();
        let mut members = Vec::new();
        let sessions = Sessions::new(self.store());
        let rows = match req.project.as_deref() {
            Some(project) => sessions.list(project).await.map_err(store_err)?,
            None => sessions.list_all().await.map_err(store_err)?,
        };
        for row in rows {
            let (locality, nature) = row.entity_kind().map_err(store_err)?;
            let access = row.access().map_err(store_err)?;
            let stale = nexus_common::presence::is_stale(
                row.last_heartbeat.or(Some(row.created_at)),
                ts,
                self.heartbeat_ttl_ms,
            );
            let stored_presence =
                nexus_common::presence::presence_from_token(row.presence.as_deref());
            let presence = if stale && matches!(stored_presence, Presence::Online | Presence::Busy)
            {
                Presence::Offline
            } else {
                stored_presence
            };
            if presence == Presence::Offline && !include_offline {
                continue;
            }
            let agent_id = match (nature, row.agent_id.as_deref()) {
                (Kind::Agent, Some(agent_id)) => Some(AgentId(agent_id.to_string())),
                (Kind::Agent, None) => match row.name.as_deref() {
                    Some(name) => self.agent_id_for_name(name).await?,
                    None => None,
                },
                _ => None,
            };
            // Dead-marking is durable agent state,
            // separate from presence. Dead rows leave the default roster; audit views
            // pass include_dead.
            let (lifecycle_state, dead_reason) = match agent_id.as_ref() {
                Some(id) => Agents::new(self.store())
                    .lifecycle_for_id(&id.0)
                    .await
                    .map_err(store_err)?,
                None => (None, None),
            };
            if lifecycle_state.as_deref() == Some("dead") && !include_dead {
                continue;
            }
            members.push(MemberSummary {
                agent_id,
                name: row.name,
                session_id: row.session_id,
                agent: row.agent,
                locality,
                access,
                role: row.role,
                presence,
                current_work: row.current_work,
                lifecycle_state,
                dead_reason,
                subagents: Vec::new(),
                turn_active: None,
                background_tasks: None,
            });
        }
        Ok(MemberListResponse { members })
    }

    /// List active threads. The stored project value is legacy metadata, not identity scope.
    pub async fn threads(&self) -> Result<ThreadListResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self.daemon_query("threads", &serde_json::Value::Null).await;
        }
        let threads = Threads::new(self.store());
        let developer_events = DeveloperEvents::new(self.store());
        let mut out = Vec::new();
        for row in threads.list().await.map_err(store_err)? {
            let latest_seq = developer_events
                .latest_seq(&format!("sys.message.thread.{}", row.name))
                .await
                .map_err(store_err)?;
            out.push(ThreadSummary {
                thread_id: Some(row.thread_id.0.clone()),
                name: row.name,
                topic: row.topic,
                description: row.description,
                members: threads.members(&row.thread_id).await.map_err(store_err)?,
                last_at: None,
                latest_seq: Some(latest_seq),
            });
        }
        Ok(ThreadListResponse { threads: out })
    }

    /// List members of one active named thread.
    pub async fn thread_members(
        &self,
        name: &str,
    ) -> Result<nexus_contracts::ThreadMembersResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "thread.members",
                    &ThreadMembersRequest {
                        name: name.to_string(),
                    },
                )
                .await;
        }
        let threads = Threads::new(self.store());
        let row = threads
            .find_active_any_by_name(name)
            .await
            .map_err(store_err)?
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!("thread:{name}"),
            })?;
        Ok(nexus_contracts::ThreadMembersResponse {
            name: name.to_string(),
            members: threads.members(&row.thread_id).await.map_err(store_err)?,
        })
    }

    /// List topics in the caller's project.
    pub async fn topics(&self) -> Result<TopicListResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self.daemon_query("topics", &serde_json::Value::Null).await;
        }
        let topics = Topics::new(self.store());
        let mut out = Vec::new();
        for topic in topics.list(&self.caller.project).await.map_err(store_err)? {
            out.push(TopicSummary {
                subscribers: topics.subscribers(&topic).await.map_err(store_err)?.len() as u32,
                topic,
            });
        }
        Ok(TopicListResponse { topics: out })
    }

    /// List registered notification sources. Source tokens are intentionally not returned.
    pub async fn sources(&self) -> Result<SourceListResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query("source.list", &serde_json::Value::Null)
                .await;
        }
        let rows = Sources::new(self.store()).list().await.map_err(store_err)?;
        Ok(SourceListResponse {
            sources: rows.into_iter().map(source_from_row).collect(),
        })
    }

    /// Show one notification source without exposing its token.
    pub async fn source(&self, name: &str) -> Result<Source, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "source.show",
                    &SourceRef {
                        name: name.to_string(),
                    },
                )
                .await;
        }
        Sources::new(self.store())
            .find(name)
            .await
            .map_err(store_err)?
            .map(source_from_row)
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!("source not found: {name}"),
            })
    }

    /// Show one durable agent identity and runtime history visible to the caller.
    pub async fn agent_show(&self, name: &str) -> Result<AgentShowResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "agent.show",
                    &AgentShowRequest {
                        agent_id: None,
                        name: Some(name.to_string()),
                    },
                )
                .await;
        }
        let agent = self.resolve_agent(name).await?;
        let runtimes_repo = AgentRuntimes::new(self.store());
        let active = runtimes_repo
            .active_for_agent(&agent.agent_id)
            .await
            .map_err(store_err)?;
        let runtimes = runtimes_repo
            .list_for_agent(&agent.agent_id, true)
            .await
            .map_err(store_err)?
            .into_iter()
            .map(runtime_summary_from_row)
            .collect();
        Ok(AgentShowResponse {
            agent: agent_summary_from_row(agent, active),
            runtimes,
        })
    }

    /// List runtimes for one durable agent identity visible to the caller.
    pub async fn agent_runtimes(
        &self,
        name: &str,
        include_stopped: bool,
    ) -> Result<AgentRuntimeListResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "agent.runtime.list",
                    &AgentRuntimeListRequest {
                        agent_id: None,
                        name: Some(name.to_string()),
                        include_stopped: Some(include_stopped),
                    },
                )
                .await;
        }
        let agent = self.resolve_agent(name).await?;
        let runtimes = AgentRuntimes::new(self.store())
            .list_for_agent(&agent.agent_id, include_stopped)
            .await
            .map_err(store_err)?
            .into_iter()
            .map(runtime_summary_from_row)
            .collect();
        Ok(AgentRuntimeListResponse {
            agent_id: AgentId(agent.agent_id),
            runtimes,
        })
    }

    /// Compare registry state against observed process, mux-host build ownership, prompt
    /// readiness, and pending deliveries via the live daemon IPC (`agent.doctor`).
    pub async fn agents_doctor(
        &self,
        name: Option<String>,
        include_stopped: bool,
    ) -> Result<crate::daemon::app::agents_doctor::AgentsDoctorResponse, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "agent.doctor",
                    &crate::daemon::app::agents_doctor::AgentsDoctorRequest {
                        name,
                        include_stopped,
                    },
                )
                .await;
        }
        Err(ContractError {
            code: codes::PRECONDITION_FAILED,
            message: "nexus agents doctor requires a running Nexus daemon".into(),
        })
    }

    /// Return the local terminal attach descriptor for a headed runtime, resolved by stable
    /// `agent_id`, agent name, or session id.
    pub async fn pty_attach_descriptor(
        &self,
        target: &str,
    ) -> Result<PtyAttachDescriptor, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "local.terminal.describe",
                    &serde_json::json!({ "target": target }),
                )
                .await;
        }
        let row = self.attach_row(target).await?;
        self.pty_attach_descriptor_for_row(&row).await
    }

    /// Return the daemon launch request that would revive a dead headed runtime.
    ///
    /// `nexus attach` no longer consumes this plan: attach never revives. It remains the headed
    /// revivability read used by the daemon IPC surface.
    ///
    /// The plan is deliberately built from durable store metadata: the compatibility row gives the
    /// name/project/cwd/transport, while harness-native sidecar state provides native resume ids
    /// when a harness stores them outside `sessions.harness_session_id`.
    pub async fn attach_revive_plan(
        &self,
        target: &str,
    ) -> Result<AttachRevivePlan, ContractError> {
        self.revive_plan(target, false).await
    }

    /// Resolve the exact canonical runtime and its stored launch shape for `nexus resume`
    /// while preserving headless ACP transport (`mode=headless`, `backend=acp`, original `cwd`)
    /// instead of upgrading to a headed PTY.
    pub async fn resume_revive_plan(
        &self,
        target: &str,
    ) -> Result<AttachRevivePlan, ContractError> {
        self.revive_plan(target, true).await
    }

    async fn revive_plan(
        &self,
        target: &str,
        preserve_transport: bool,
    ) -> Result<AttachRevivePlan, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            let params = if preserve_transport {
                serde_json::json!({ "target": target, "preserveTransport": true })
            } else {
                serde_json::json!({ "target": target })
            };
            return self
                .daemon_query("local.terminal.revivePlan", &params)
                .await;
        }
        let row = self.attach_row(target).await?;
        let row_name = row.name.clone().ok_or_else(|| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!(
                "{} is unnamed; assign a name before using attach/revive",
                row.session_id.0
            ),
        })?;
        if !row.is_agent() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: format!("{row_name} is not an agent runtime"),
            });
        }
        let preserve_acp = preserve_transport && row.transport.as_deref() == Some("acp");
        let kind = harness_from_session_row(&row, !preserve_acp)?;
        if !preserve_acp && !is_attach_revivable_transport(row.transport.as_deref(), &kind) {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: format!(
                    "{}:{} is not a headed runtime that `nexus attach` can revive",
                    row_name, row.session_id.0
                ),
            });
        }
        let cwd = row.cwd.clone().ok_or_else(|| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!(
                "{}:{} has no stored launch cwd; cannot revive for attach",
                row_name, row.session_id.0
            ),
        })?;
        let resume_key = self.harness_resume_key(&row, &kind).await?;
        let (resume, harness_args, headless, backend) = if preserve_acp {
            let key = resume_key.filter(|k| !k.is_empty()).ok_or_else(|| {
                let contract = harness_registry_by_id(&kind);
                ContractError {
                    code: codes::INVALID_PARAMS,
                    message: format!(
                        "cannot revive headless {} runtime without a stored {}",
                        contract.display_name(),
                        contract.resume_key_description()
                    ),
                }
            })?;
            (Some(key), Vec::new(), true, Some("acp".to_string()))
        } else {
            let (resume, harness_args) = revive_tail(&kind, resume_key.as_deref())?;
            (
                resume,
                harness_args,
                false,
                Self::attach_revive_backend(&kind),
            )
        };
        let spawn = SpawnRequest {
            kind,
            name: Some(row_name.clone()),
            identity_policy: None,
            cwd: Some(cwd),
            project: Some(row.project.clone()),
            role: row.role.clone(),
            initial_prompt: None,
            resume,
            harness_args,
            headless,
            backend,
            auto_reply: None,
            launch_config: None,
            model: None,
            effort: None,
            return_when_starting: false,
        };
        Ok(AttachRevivePlan {
            session_id: row.session_id,
            agent_id: row.agent_id,
            name: row_name,
            project: row.project,
            spawn,
        })
    }

    /// Return the Nexus home path associated with this read client.
    pub fn nexus_home_path(&self) -> PathBuf {
        match &self.backend {
            ReadClientBackend::Daemon(home) => home.clone(),
            ReadClientBackend::DirectStore(_) => crate::daemon::lifecycle::nexus_home(),
        }
    }

    /// Return `true` when `(agent_id, harness)` already has a row in `account_bindings`.
    pub async fn has_account_binding(
        &self,
        agent_id: &str,
        harness: &str,
    ) -> Result<bool, ContractError> {
        let Ok(canonical) = nexus_store::repos::canonical_harness_name(harness) else {
            return Ok(true);
        };
        match &self.backend {
            ReadClientBackend::Daemon(_) => {
                let value: serde_json::Value = self
                    .daemon_query(
                        "account_binding.get",
                        &serde_json::json!({
                            "agentId": agent_id,
                            "harness": canonical,
                        }),
                    )
                    .await?;
                Ok(value
                    .get("bindings")
                    .and_then(|v| v.as_array())
                    .is_some_and(|arr| !arr.is_empty()))
            }
            ReadClientBackend::DirectStore(store) => {
                let row = nexus_store::repos::AccountBindings::new(store)
                    .get_one(agent_id, canonical)
                    .await
                    .map_err(store_err)?;
                Ok(row.is_some())
            }
        }
    }

    fn attach_revive_backend(kind: &HarnessId) -> Option<String> {
        harness_registry_by_id(kind)
            .attach_backend()
            .map(str::to_string)
    }

    /// Return the local terminal attach descriptor for a headed runtime resolved by Nexus session id.
    pub async fn pty_attach_descriptor_for_session(
        &self,
        session: &SessionId,
    ) -> Result<PtyAttachDescriptor, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "local.terminal.describe",
                    &serde_json::json!({ "target": session.0 }),
                )
                .await;
        }
        let row = Sessions::new(self.store())
            .find_by_session_id(session)
            .await
            .map_err(store_err)?
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!("session:{}", session.0),
            })?;
        self.pty_attach_descriptor_for_row(&row).await
    }

    /// Search scoped to the resolved caller.
    pub async fn search(&self, req: SearchRequest) -> Result<SearchResponse, ContractError> {
        if let ReadClientBackend::Daemon(home) = &self.backend {
            let gateway = GatewayReadClient::discover(home)?;
            if let Some(auth) = self.gateway_auth_for_read(&gateway) {
                return gateway.search_as(&auth, req).await;
            }
            return gateway.search(&self.caller.name, req).await;
        }
        let caller = self.caller().await?;
        nexus_search::Search::new(self.store().clone(), Arc::new(NoIdentity))
            .search(&caller, req)
            .await
    }

    /// Chronological history scoped to the resolved caller.
    pub async fn history(&self, req: HistoryRequest) -> Result<HistoryResponse, ContractError> {
        if let ReadClientBackend::Daemon(home) = &self.backend {
            let gateway = GatewayReadClient::discover(home)?;
            if let Some(auth) = self.gateway_auth_for_read(&gateway) {
                return gateway.history_as(&auth, req).await;
            }
            return gateway.history(&self.caller.name, req).await;
        }
        let caller = self.caller().await?;
        nexus_search::Search::new(self.store().clone(), Arc::new(NoIdentity))
            .history(&caller, req)
            .await
    }

    /// Fetch one committed message by id in the caller's project.
    ///
    /// This backs `nexus msg read <message-id>` and the MCP `read` tool used to expand drain-truncated
    /// messages. It intentionally mirrors the gateway REST `GET /api/v1/messages/:id` read view.
    pub async fn message(&self, id: &str) -> Result<Message, ContractError> {
        if let ReadClientBackend::Daemon(home) = &self.backend {
            let gateway = GatewayReadClient::discover(home)?;
            if let Some(auth) = self.gateway_auth_for_read(&gateway) {
                return gateway.message_as(&auth, id).await;
            }
            return gateway.message(&self.caller.name, id).await;
        }
        let caller = self.caller().await?;
        Messages::new(self.store())
            .get(&caller.project, &MessageId(id.to_string()))
            .await
            .map_err(store_err)?
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!("message:{id}"),
            })
    }

    fn gateway_auth_for_read(&self, gateway: &GatewayReadClient) -> Option<GatewayLocalAuth> {
        let auth = self.gateway_local_auth_for()?;
        if matches!(auth, GatewayLocalAuth::LocalOperator) && gateway.has_bearer_token() {
            return None;
        }
        Some(auth)
    }

    fn gateway_local_auth_for(&self) -> Option<GatewayLocalAuth> {
        if let Some(client_key) = self
            .caller
            .client_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            return Some(GatewayLocalAuth::Agent {
                client_key: client_key.to_string(),
            });
        }
        if self.caller.session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
            && self.caller.client_key.is_none()
            && self.caller.kind == Kind::Human
            && self.caller.tier == Tier::Admin
        {
            return Some(GatewayLocalAuth::LocalOperator);
        }
        None
    }

    async fn caller(&self) -> Result<Caller, ContractError> {
        if let Some(row) = self.session_row().await? {
            let (locality, _) = row.entity_kind().map_err(store_err)?;
            let access = row.access().map_err(store_err)?;
            let agent_id = match row.agent_id.as_deref() {
                Some(agent_id) => Some(AgentId(agent_id.to_string())),
                None => match row.name.as_deref() {
                    Some(name) => self.agent_id_for_name(name).await?,
                    None => None,
                },
            };
            let mut session = row.session_id.clone();
            if let Some(agent_id) = &agent_id {
                if let Some(runtime) = AgentRuntimes::new(self.store())
                    .active_for_agent(&agent_id.0)
                    .await
                    .map_err(store_err)?
                {
                    session = SessionId(runtime.runtime_id);
                }
            }
            return Ok(Caller {
                agent_id,
                session,
                name: row.display_name(),
                project: row.project,
                tier: tier_from_store(&row.tier),
                locality,
                access,
                principal_id: None,
            });
        }
        if self.caller.is_local_operator() {
            return Ok(Caller {
                agent_id: None,
                session: SessionId(
                    self.caller
                        .session_id
                        .clone()
                        .unwrap_or_else(|| "local-operator".to_string()),
                ),
                name: self.caller.name.clone(),
                project: self.caller.project.clone(),
                tier: Tier::Admin,
                locality: Default::default(),
                access: None,
                principal_id: None,
            });
        }
        Err(ContractError {
            code: codes::NOT_FOUND,
            message: format!("caller not registered: {}", self.caller.name),
        })
    }

    async fn session_row(&self) -> Result<Option<nexus_store::types::SessionRow>, ContractError> {
        let sessions = Sessions::new(self.store());
        if let Some(client_key) = self.caller.client_key.as_deref() {
            if let Some(row) = sessions
                .find_by_client_key_any_project(client_key)
                .await
                .map_err(store_err)?
            {
                return Ok(Some(row));
            }
            return Ok(None);
        }
        if let Some(session_id) = self.caller.session_id.as_deref() {
            if let Some(row) = sessions
                .find_by_session_id(&SessionId(session_id.to_string()))
                .await
                .map_err(store_err)?
            {
                return Ok(Some(row));
            }
        }
        sessions
            .find_unique_by_name_any_project(&self.caller.name)
            .await
            .map_err(store_err)
    }

    async fn attach_row(&self, target: &str) -> Result<SessionRow, ContractError> {
        let sessions = Sessions::new(self.store());
        if matches!(AgentRef::parse(target), AgentRef::Id(_)) {
            if let Some(row) = sessions
                .active_runtime_session_for_agent(target)
                .await
                .map_err(store_err)?
            {
                return Ok(row);
            }
            if Agents::new(self.store())
                .find_by_id(target)
                .await
                .map_err(store_err)?
                .is_some()
            {
                if let Some(row) = sessions.find_by_agent_id(target).await.map_err(store_err)? {
                    return Ok(row);
                }
                return Err(ContractError {
                    code: codes::NOT_FOUND,
                    message: format!("runtime not found for agent id: {target}"),
                });
            }
        }
        if target.starts_with("s_") {
            if let Some(row) = sessions
                .find_by_session_id(&SessionId(target.to_string()))
                .await
                .map_err(store_err)?
            {
                return Ok(row);
            }
        }
        // A public name addresses the durable agent, not whichever compatibility row happens to
        // carry that name. Runtime replacement can leave the named row behind while the current
        // headed process is represented by a newer (possibly unnamed) session row. Follow the
        // stable identity to its active runtime first so `nexus attach <name>` projects the
        // terminal that is actually running.
        match Agents::new(self.store())
            .resolve_ref_case_insensitive(
                &self.caller.project,
                &AgentRef::Name(target.to_string()),
                true,
            )
            .await
        {
            Ok(agent) => {
                if let Some(row) = sessions
                    .active_runtime_session_for_agent(&agent.agent_id)
                    .await
                    .map_err(store_err)?
                {
                    return Ok(row);
                }
                if let Some(row) = sessions
                    .find_by_agent_id(&agent.agent_id)
                    .await
                    .map_err(store_err)?
                {
                    return Ok(row);
                }
            }
            Err(nexus_common::NexusError::NotFound(_)) => {}
            Err(error) => return Err(store_err(error)),
        }
        if let Some(row) = sessions
            .find_unique_by_name_any_project_case_insensitive(target)
            .await
            .map_err(store_err)?
        {
            return Ok(row);
        }
        sessions
            .find_by_session_id(&SessionId(target.to_string()))
            .await
            .map_err(store_err)?
            .ok_or_else(|| ContractError {
                code: codes::NOT_FOUND,
                message: format!("session or agent not found: {target}"),
            })
    }

    async fn harness_resume_key(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
    ) -> Result<Option<String>, ContractError> {
        let session_id = SessionId(row.session_id.0.clone());
        let session_key = row.harness_session_id.clone();
        if row.transport.as_deref() == Some("acp") && self.store().has_split_authority() {
            let capsule_key = IdentitySessions::new(self.store())
                .find(&row.session_id.0)
                .await
                .map_err(store_err)?
                .and_then(|capsule| capsule.native_resume_key)
                .filter(|key| !key.is_empty());
            let legacy_key = session_key.as_deref().filter(|key| !key.is_empty());
            if let (Some(capsule), Some(legacy)) = (capsule_key.as_deref(), legacy_key) {
                if capsule != legacy {
                    return Err(ContractError {
                        code: codes::INVALID_PARAMS,
                        message: format!(
                            "{}:{} ACP resume has conflicting native resume keys",
                            row.display_name(),
                            row.session_id.0
                        ),
                    });
                }
            }
            if capsule_key.is_some() {
                return Ok(capsule_key);
            }
        }
        if let Some(key) = self.native_thread_binding_resume_key(row, kind).await? {
            return Ok(Some(key));
        }
        match kind.as_str() {
            "claude" => {
                let repo = ClaudeRuntimeStateRepo::new(self.store());
                let mut key = if let Some(key) = session_key.filter(|key| !key.is_empty()) {
                    Some(key)
                } else {
                    repo.find_by_runtime_id(&session_id)
                        .await
                        .map_err(store_err)?
                        .and_then(|state| state.claude_session_id)
                        .filter(|key| !key.is_empty())
                };
                if key.is_none() {
                    let item = harvest_claude_resume_id_for_runtime(
                        self.store(),
                        &default_home(),
                        &session_id,
                    )
                    .await
                    .map_err(store_err)?;
                    match item.status {
                        ClaudeResumeHarvestStatus::Updated
                        | ClaudeResumeHarvestStatus::AlreadyPresent => {
                            key = item.native_session_id.filter(|key| !key.is_empty());
                        }
                        _ => {
                            return Err(ContractError {
                                code: codes::INVALID_PARAMS,
                                message: revive_failure_truth(&item),
                            });
                        }
                    }
                }
                // Claude Code owns this namespace. A duplicate native id across Nexus runtimes is
                // not proof of shared Nexus identity and must not block attach/revive. Forward the
                // exact value only as an opaque, best-effort provider resume hint.
                Ok(key)
            }
            "agy" => {
                if let Some(key) = session_key.filter(|key| !key.is_empty()) {
                    return Ok(Some(key));
                }
                let key = AntigravityRuntimeStateRepo::new(self.store())
                    .find_by_runtime_id(&session_id)
                    .await
                    .map_err(store_err)?
                    .and_then(|state| state.antigravity_session_id)
                    .filter(|key| !key.is_empty());
                Ok(key)
            }
            "opencode" => {
                if let Some(key) = session_key {
                    return Ok(Some(key));
                }
                if let Some(state) = OpenCodeRuntimeStateRepo::new(self.store())
                    .find_by_runtime_id(&session_id)
                    .await
                    .map_err(store_err)?
                {
                    if state.opencode_session_id.is_some() {
                        return Ok(state.opencode_session_id);
                    }
                }
                Ok(opencode_ready_session_id(&session_id))
            }
            "hermes" => {
                if let Some(key) = session_key {
                    return Ok(Some(key));
                }
                Ok(HermesRuntimeStateRepo::new(self.store())
                    .find_by_runtime_id(&session_id)
                    .await
                    .map_err(store_err)?
                    .and_then(|state| state.hermes_session_id))
            }
            "codex" => {
                let sidecar_thread = CodexRuntimeStateRepo::new(self.store())
                    .find_by_runtime_id(&session_id)
                    .await
                    .map_err(store_err)?
                    .and_then(|state| state.codex_thread_id)
                    .filter(|key| !key.is_empty());
                if sidecar_thread.is_some() {
                    return Ok(sidecar_thread);
                }
                Ok(session_key
                    .filter(|key| !key.is_empty())
                    .filter(|key| !is_nexus_session_id_like(key)))
            }
            _ => Ok(session_key),
        }
    }

    async fn native_thread_binding_resume_key(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
    ) -> Result<Option<String>, ContractError> {
        let Some(harness) = native_thread_binding_harness(kind) else {
            return Ok(None);
        };
        let resolved_agent_id = match row.agent_id.as_deref() {
            Some(agent_id) => Some(agent_id.to_string()),
            None => match row.name.as_deref() {
                Some(name) => match Agents::new(self.store())
                    .resolve_ref(&row.project, &AgentRef::Name(name.to_string()), true)
                    .await
                {
                    Ok(agent) => Some(agent.agent_id),
                    Err(nexus_common::NexusError::NotFound(_)) => None,
                    Err(error) => return Err(store_err(error)),
                },
                None => None,
            },
        };
        let Some(agent_id) = resolved_agent_id.as_deref() else {
            return Ok(None);
        };
        let bindings = NativeThreadBindings::new(self.store());
        if let Some(binding) = bindings
            .find_for_runtime(harness, &row.session_id.0)
            .await
            .map_err(store_err)?
        {
            if binding.agent_id != agent_id {
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: format!(
                        "{}:{} native {harness} resume key {} belongs to {}",
                        row.display_name(),
                        row.session_id.0,
                        binding.native_thread_id,
                        binding.agent_id
                    ),
                });
            }
            return Ok(Some(binding.native_thread_id));
        }
        Ok(bindings
            .find_latest_for_agent(harness, agent_id)
            .await
            .map_err(store_err)?
            .map(|binding| binding.native_thread_id))
    }

    async fn agent_id_for_name(&self, name: &str) -> Result<Option<AgentId>, ContractError> {
        let mut matches = Agents::new(self.store())
            .find_all_by_name(name)
            .await
            .map_err(store_err)?;
        match matches.len() {
            0 => Ok(None),
            1 => Ok(Some(AgentId(matches.remove(0).agent_id))),
            count => Err(store_err(nexus_common::NexusError::Ambiguous(format!(
                "agent name {name:?} matches {count} identities; address it by stable agent id"
            )))),
        }
    }

    /// Query the daemon's authoritative idle snapshot for a session over local daemon IPC.
    pub async fn session_idle_status(
        &self,
        session_id: &SessionId,
    ) -> Result<serde_json::Value, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "session.idle_status",
                    &serde_json::json!({ "sessionId": session_id.0 }),
                )
                .await;
        }
        Err(ContractError {
            code: codes::PRECONDITION_FAILED,
            message: "session.idle_status requires a running Nexus daemon".into(),
        })
    }

    /// Resolve a target name, `a_*` agent id, or `s_*` session id to the exact canonical Nexus
    /// session id for `nexus switch`. Refuses non-agent targets before submitting any command.
    pub async fn resolve_switch_session(&self, target: &str) -> Result<SessionId, ContractError> {
        if matches!(self.backend, ReadClientBackend::Daemon(_)) {
            return self
                .daemon_query(
                    "local.terminal.switchSession",
                    &serde_json::json!({ "target": target }),
                )
                .await;
        }
        let row = self.attach_row(target).await?;
        if !row.is_agent() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: format!(
                    "{}:{} is not an agent runtime",
                    row.display_name(),
                    row.session_id.0
                ),
            });
        }
        Ok(row.session_id)
    }

    async fn resolve_agent(&self, name: &str) -> Result<AgentRow, ContractError> {
        let agents = Agents::new(self.store());
        let agent_ref = AgentRef::parse(name);
        match agents
            .resolve_ref(&self.caller.project, &agent_ref, true)
            .await
        {
            Err(nexus_common::NexusError::NotFound(_)) if matches!(agent_ref, AgentRef::Id(_)) => {
                agents
                    .resolve_ref(
                        &self.caller.project,
                        &AgentRef::Name(name.to_string()),
                        true,
                    )
                    .await
                    .map_err(store_err)
            }
            result => result.map_err(store_err),
        }
    }

    async fn pty_attach_descriptor_for_row(
        &self,
        row: &SessionRow,
    ) -> Result<PtyAttachDescriptor, ContractError> {
        if !matches!(
            row.transport.as_deref(),
            Some("pty") | Some("codex-appserver") | Some("opencode-plugin")
        ) {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: format!(
                    "{}:{} is not a local headed runtime with an attachable terminal",
                    row.display_name(),
                    row.session_id.0
                ),
            });
        }
        Ok(mux_attach_descriptor(&row.session_id))
    }
}

/// Attach descriptor for a `nexus-mux` headed runtime. Uses the running `nexus` executable path
/// when available so callers never depend on `PATH` or accidentally launch a different version;
/// `exec_pty_attach` also re-resolves the viewer to its own running executable (including Linux
/// `/proc/self/exe` after an in-place replacement).
pub(crate) fn mux_attach_descriptor(session: &SessionId) -> PtyAttachDescriptor {
    let bin = std::env::current_exe()
        .ok()
        .filter(|path| {
            #[cfg(target_os = "linux")]
            {
                !path
                    .as_os_str()
                    .to_string_lossy()
                    .ends_with(" (deleted)")
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = path;
                true
            }
        })
        .and_then(|path| path.to_str().map(str::to_string))
        .unwrap_or_else(|| "nexus".to_string());
    PtyAttachDescriptor {
        session_id: session.clone(),
        backend: "mux".to_string(),
        argv: vec![bin, "terminal-client".to_string(), session.0.clone()],
        liveness_argv: None,
    }
}

/// Transports whose dead runtime a headed daemon launch could repair (the headed revive plan).
/// `nexus attach` itself never submits that launch.
///
/// Direct tmux attach remains stricter: `acp` rows have no local terminal. Harnesses whose
/// contract opts into [`ResumeStyle`]-backed ACP repair (`acp_attach_revivable`) may replace a
/// headless ACP row with a headed resume launch using the stored native session id.
fn is_attach_revivable_transport(transport: Option<&str>, kind: &HarnessId) -> bool {
    matches!(
        transport,
        Some("pty") | Some("codex-appserver") | Some("opencode-plugin")
    ) || (transport == Some("acp") && harness_registry_by_id(kind).acp_attach_revivable())
}

fn harness_from_session_row(
    row: &SessionRow,
    require_attach_revivable: bool,
) -> Result<HarnessId, ContractError> {
    let harness = match row.agent.as_deref() {
        // Stored `sessions.agent` label is the harness id. Malformed labels fail closed
        // (unlike the daemon's legacy-row default) because attach revive must not guess;
        // well-formed but unregistered ids fall back to the generic non-headed contract,
        // which fails the `attach_revivable` gate below when reviving for headed attach.
        Some(token) => HarnessId::new(token).map_err(|_| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("unsupported harness for attach revive: {token}"),
        })?,
        None => match row.transport.as_deref() {
            Some("codex-appserver") => {
                HarnessId::new("codex").expect("builtin harness id is valid")
            }
            Some("opencode-plugin") => {
                HarnessId::new("opencode").expect("builtin harness id is valid")
            }
            _ => HarnessId::new("claude").expect("builtin harness id is valid"),
        },
    };
    if require_attach_revivable && !harness_registry_by_id(&harness).attach_revivable() {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: format!(
                "{}:{} uses a harness that attach cannot revive",
                row.display_name(),
                row.session_id.0
            ),
        });
    }
    Ok(harness)
}

fn native_thread_binding_harness(kind: &HarnessId) -> Option<&'static str> {
    let contract = harness_registry_by_id(kind);
    contract
        .has_native_thread_binding()
        .then(|| contract.agent_token())
}

fn revive_tail(
    kind: &HarnessId,
    resume_key: Option<&str>,
) -> Result<(Option<String>, Vec<String>), ContractError> {
    let contract = harness_registry_by_id(kind);
    let style = contract.resume_style();
    if matches!(style, ResumeStyle::Unsupported) {
        return Err(ContractError {
            code: codes::INVALID_PARAMS,
            message: "unsupported harness for attach revive".into(),
        });
    }
    let key = resume_key
        .filter(|key| !key.is_empty())
        .ok_or_else(|| ContractError {
            code: codes::INVALID_PARAMS,
            message: match style {
                // Sidecar keys are structured metadata, not argv; no `--continue` fallback exists.
                ResumeStyle::Sidecar => format!(
                    "cannot revive headed {} runtime without a stored {}",
                    contract.display_name(),
                    contract.resume_key_description()
                ),
                _ => format!(
                    "cannot revive headed {} runtime without a stored {}; refusing unsafe --continue",
                    contract.display_name(),
                    contract.resume_key_description()
                ),
            },
        })?;
    match style {
        ResumeStyle::Unsupported => unreachable!("rejected above"),
        ResumeStyle::Sidecar => Ok((Some(key.to_string()), Vec::new())),
        ResumeStyle::Flag(prefix) => Ok((
            None,
            prefix
                .iter()
                .map(|arg| arg.to_string())
                .chain(std::iter::once(key.to_string()))
                .collect(),
        )),
    }
}

fn is_nexus_session_id_like(value: &str) -> bool {
    value.starts_with("s_")
}

fn opencode_ready_session_id(session: &SessionId) -> Option<String> {
    let path = nexus_common::resolve_nexus_home()
        .join("opencode-plugin-sessions")
        .join(&session.0)
        .join("ready.json");
    let json = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&json).ok()?;
    value
        .get("sessionId")
        .and_then(|id| id.as_str())
        .filter(|id| !id.is_empty())
        .map(ToString::to_string)
}

impl ReadCaller {
    /// Resolve the ambient caller. An agent identity (`NEXUS_NAME`, issued at launch) always
    /// wins; an env-less local shell is the zero-auth **local operator** — that is the designed
    /// human default (`whoami` is always the user). The B21 invariant lives on the launch side:
    /// spawned agents always receive their own daemon-minted identity env and never the
    /// operator's, so this fallback is only ever reached by human shells.
    fn from_env() -> Result<ReadCaller, ContractError> {
        if let Some(identity) = crate::cli::ambient::identity_from_env_result()? {
            return Ok(ReadCaller::from_register(identity));
        }
        Ok(ReadCaller::local_operator())
    }

    /// The zero-auth local-operator Admin caller (env-less human shell).
    fn local_operator() -> ReadCaller {
        ReadCaller {
            agent_id: None,
            name: local_operator_display_name(),
            project: std::env::var("NEXUS_PROJECT")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "default".to_string()),
            session_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
            client_key: None,
            kind: Kind::Human,
            tier: Tier::Admin,
            locality: Default::default(),
            access: None,
            principal_id: None,
        }
    }

    fn from_register(identity: RegisterRequest) -> ReadCaller {
        let kind = identity.kind.unwrap_or(Kind::Agent);
        let agent_id = identity.agent_id.as_ref().map(|id| id.0.clone());
        let fallback = identity
            .agent_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| identity.client_key.clone());
        ReadCaller {
            agent_id,
            name: identity.name.unwrap_or(fallback),
            project: identity.project,
            session_id: None,
            client_key: Some(identity.client_key),
            kind,
            tier: identity.tier,
            locality: identity.locality,
            access: identity.access,
            principal_id: None,
        }
    }

    fn is_local_operator(&self) -> bool {
        self.session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
            && self.client_key.is_none()
            && self.tier == Tier::Admin
    }

    fn to_ipc(&self) -> DaemonIpcCaller {
        DaemonIpcCaller {
            name: Some(self.name.clone()),
            project: self.project.clone(),
            session_id: self.session_id.clone(),
            agent_id: self.agent_id.clone(),
            runtime_id: self.session_id.clone(),
            client_key: self.client_key.clone(),
            kind: self.kind,
            locality: self.locality,
            access: self.access.clone(),
            principal_id: self.principal_id.clone(),
            tier: self.tier,
            device_authority: None,
        }
    }
}

/// Resolve the ambient CLI caller identity in `DaemonIpcCaller` wire format (for CLI commands
/// invoking operator-gated daemon IPC such as `plugin.enable` / `plugin.upgrade`).
pub(crate) fn ambient_daemon_ipc_caller() -> Result<DaemonIpcCaller, ContractError> {
    Ok(ReadCaller::from_env()?.to_ipc())
}

fn name_resolution_unavailable() -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: "name resolution requires the running Nexus".into(),
    }
}

fn tier_from_store(value: &str) -> Tier {
    Tier::from_stored(value)
}

fn source_from_row(row: nexus_store::repos::SourceRow) -> Source {
    Source {
        name: row.name,
        topic: row.topic,
        enabled: row.enabled,
        created_at: row.created_at,
        last_fired_at: row.last_fired_at,
    }
}

fn agent_summary_from_row(row: AgentRow, active_runtime: Option<AgentRuntimeRow>) -> AgentSummary {
    let active_transport = active_runtime
        .as_ref()
        .and_then(|rt| rt.transport.as_deref());
    let auto_reply = Some(nexus_store::repos::resolve_agent_auto_reply(
        row.metadata_json.as_deref(),
        active_transport,
    ));
    AgentSummary {
        agent_id: AgentId(row.agent_id),
        name: row.name,
        project: row.project,
        default_harness: row.default_harness.as_deref().map(harness_from_store),
        role: row.role,
        tier: Some(row.tier),
        disabled: row.disabled_at.is_some(),
        auto_reply,
        default_mode: nexus_store::repos::parse_agent_default_mode(row.metadata_json.as_deref()),
        proxy_enabled: nexus_store::repos::parse_agent_proxy_enabled(row.metadata_json.as_deref()),
        active_runtime: active_runtime.map(runtime_summary_from_row),
    }
}

fn runtime_summary_from_row(row: AgentRuntimeRow) -> AgentRuntimeSummary {
    let presence = runtime_presence(row.presence.as_deref(), row.active);
    let login_allowed = row.active && row.stopped_at.is_none() && presence != Presence::Offline;
    let account_login_handle = if login_allowed {
        row.account_login_handle
    } else {
        None
    };
    let account_login_name = if login_allowed {
        row.account_login_name.or_else(|| account_login_handle.clone())
    } else {
        None
    };
    AgentRuntimeSummary {
        runtime_id: SessionId(row.runtime_id),
        agent_id: AgentId(row.agent_id),
        harness: harness_from_store(&row.harness),
        cwd: row.cwd,
        transport: row.transport,
        presence,
        active: row.active,
        started_at: row.started_at,
        stopped_at: row.stopped_at,
        last_heartbeat: row.last_heartbeat,
        model_report: row.model_report,
        supervision_report: None,
        subagents: Vec::new(),
        turn_active: None,
        background_tasks: None,
        account_login_handle,
        account_login_name,
    }
}

fn harness_from_store(value: &str) -> HarnessId {
    // Store rows written before validation (or by hand) may hold malformed labels;
    // collapse those to the generic "other" id rather than failing a read path.
    HarnessId::new(value)
        .unwrap_or_else(|_| HarnessId::new("other").expect("builtin harness id is valid"))
}

fn runtime_presence(value: Option<&str>, active: bool) -> Presence {
    match value {
        Some(v) => nexus_common::presence::presence_from_token(Some(v)),
        None => {
            if active {
                Presence::Online
            } else {
                Presence::Offline
            }
        }
    }
}

fn store_err(error: nexus_common::NexusError) -> ContractError {
    error.to_contract_error()
}

fn json_err(error: serde_json::Error) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("JSON serialization error: {error}"),
    }
}

fn ipc_err(error: std::io::Error) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("daemon IPC error: {error}"),
    }
}

struct NoIdentity;

#[async_trait]
impl IdentityPort for NoIdentity {
    async fn register(&self, _req: RegisterRequest) -> Result<RegisterResponse, ContractError> {
        unreachable!("read-client search does not register identities")
    }

    async fn whoami(&self, _caller: &Caller) -> Result<Whoami, ContractError> {
        unreachable!("read-client search does not call identity.whoami")
    }

    async fn resolve(&self, _project: &str, _name: &str) -> Result<Caller, ContractError> {
        unreachable!("read-client search does not resolve names through identity")
    }

    async fn members(
        &self,
        _caller: &Caller,
        _req: MemberListRequest,
    ) -> Result<MemberListResponse, ContractError> {
        unreachable!("read-client search does not call identity.members")
    }

    async fn status(
        &self,
        _caller: &Caller,
        _req: StatusRequest,
    ) -> Result<StatusResponse, ContractError> {
        unreachable!("read-client search does not call identity.status")
    }

    async fn heartbeat(&self, _caller: &Caller) -> Result<HeartbeatResponse, ContractError> {
        unreachable!("read-client search does not call identity.heartbeat")
    }

    async fn assign_project(
        &self,
        _name: &str,
        _to_project: &str,
    ) -> Result<nexus_contracts::AssignProjectResponse, ContractError> {
        unreachable!("read-client search does not call identity.assign_project")
    }
}

#[cfg(test)]
#[path = "../../tests/unit/read_client_caller.rs"]
mod caller_gate_tests;
