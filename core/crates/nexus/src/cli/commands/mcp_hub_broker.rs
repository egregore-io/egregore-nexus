//! Live daemon-IPC / Gateway [`BrokerClient`] implementation for `nexus mcp-hub`.
//!
//! Keeps `nexus-mcp-hub` decoupled from Nexus store/contract crates while executing all
//! `nexus_bus` tool calls strictly under the hub-verified [`VerifiedCaller`] (`client_key`).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use nexus_common::now;
use nexus_contracts::{
    codes, ConsumeRequest, ContractError, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest,
    HistoryRequest, HistoryResponse, Kind, Locality, MemberListRequest, MemberListResponse,
    Message, MessageId, NexusBatch, ReadRequest, RenameRequest, RenameResponse, SearchMode,
    SearchRequest, SearchResponse, SendRequest, SendTarget, ThreadListResponse, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_mcp_hub::broker::{
    BrokerClient, BrokerMode, BusDmRequest, BusHistoryRequest, BusInboxRequest, BusPostRequest,
    BusPublishRequest, BusReplyRequest, BusSearchRequest,
};
use nexus_mcp_hub::types::{CallerOrigin, HubError, VerifiedCaller};
use nexus_store::command_kinds;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::cli::gateway_read_client::{GatewayLocalAuth, GatewayReadClient};
use crate::cli::store_client::StoreClient;
use crate::daemon::daemon_ipc::call_daemon_ipc;

const DEFAULT_IPC_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_INBOX_IPC_TIMEOUT: Duration = Duration::from_secs(120);
/// Bounded pre-connect-only backoff when `daemon-ipc-endpoint.json` is momentarily absent or
/// refusing connections while `nexus-daemon` restarts. Never retried after connecting or writing.
const DAEMON_RESTART_PRECONNECT_BACKOFFS: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
];

/// Live [`BrokerClient`] routing `nexus_bus` tool calls over Nexus daemon IPC and Gateway REST
/// (for owner-link remote DMs, shared-thread posts, and replies via [`StoreClient`], plus
/// search/history/read via [`GatewayReadClient`] when `$NEXUS_HOME/gateway.json` is present).
#[derive(Debug, Clone)]
pub struct LiveBrokerClient {
    nexus_home: PathBuf,
    timeout: Duration,
}

impl LiveBrokerClient {
    /// Construct a live broker targeting `nexus_home`.
    pub fn new(nexus_home: PathBuf) -> Self {
        Self {
            nexus_home,
            timeout: DEFAULT_IPC_TIMEOUT,
        }
    }

    /// Derive daemon-IPC caller evidence strictly from a local hub-verified caller.
    fn ipc_caller(&self, caller: &VerifiedCaller) -> Result<DaemonIpcCaller, HubError> {
        if caller.origin != CallerOrigin::Local {
            return Err(HubError::PermissionDenied(
                "live broker requires a local verified caller".into(),
            ));
        }
        let client_key = caller
            .client_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .ok_or_else(|| {
                HubError::PermissionDenied("missing client_key on verified caller".into())
            })?;
        Ok(DaemonIpcCaller {
            name: Some(caller.name.clone()),
            project: caller.project.clone(),
            session_id: Some(caller.session_id.clone()),
            agent_id: Some(caller.agent_id.clone()),
            runtime_id: Some(caller.session_id.clone()),
            client_key: Some(client_key.to_string()),
            kind: Kind::Agent,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Agent,
            device_authority: None,
        })
    }

    /// Invoke `call_daemon_ipc`, retrying ONLY pre-connect errors (`NotFound` / `ConnectionRefused`)
    /// so brief `nexus-daemon` restarts do not drop in-flight queries or pre-connect commands.
    async fn call_daemon_ipc_preconnect_resilient(
        &self,
        request: DaemonIpcRequest,
        timeout: Duration,
    ) -> Result<nexus_contracts::DaemonIpcResponse, HubError> {
        let mut delay_idx = 0;
        loop {
            match call_daemon_ipc(&self.nexus_home, request.clone(), timeout).await {
                Ok(resp) => return Ok(resp),
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) && delay_idx < DAEMON_RESTART_PRECONNECT_BACKOFFS.len() =>
                {
                    tokio::time::sleep(DAEMON_RESTART_PRECONNECT_BACKOFFS[delay_idx]).await;
                    delay_idx += 1;
                }
                Err(err) => {
                    return Err(HubError::Upstream(format!("daemon IPC error: {err}")));
                }
            }
        }
    }

    async fn daemon_command<Req, Res>(
        &self,
        caller: &VerifiedCaller,
        kind: &str,
        req: &Req,
        idempotency_key: Option<String>,
        timeout: Duration,
    ) -> Result<Res, HubError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let ipc_caller = self.ipc_caller(caller)?;
        let params = serde_json::to_value(req).map_err(json_ser_err)?;
        let command_id = new_command_id(kind);
        let response = self
            .call_daemon_ipc_preconnect_resilient(
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id: command_id.clone(),
                    caller: Some(ipc_caller),
                    call: DaemonIpcCall::Command {
                        command_id,
                        kind: kind.to_string(),
                        params,
                        idempotency_key,
                    },
                },
                timeout,
            )
            .await?;
        if let Some(error) = response.error {
            return Err(map_contract_error(ContractError {
                code: error.code,
                message: error.message,
            }));
        }
        serde_json::from_value(response.result.unwrap_or(Value::Null))
            .map_err(|err| HubError::Internal(format!("invalid daemon command response: {err}")))
    }

    async fn daemon_query<Req, Res>(
        &self,
        caller: &VerifiedCaller,
        method: &str,
        params: &Req,
    ) -> Result<Res, HubError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let ipc_caller = self.ipc_caller(caller)?;
        let params = serde_json::to_value(params).map_err(json_ser_err)?;
        let request_id = format!("query-{}", Uuid::new_v4());
        let response = self
            .call_daemon_ipc_preconnect_resilient(
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: String::new(),
                    request_id,
                    caller: Some(ipc_caller),
                    call: DaemonIpcCall::Query {
                        method: method.to_string(),
                        params,
                    },
                },
                self.timeout,
            )
            .await?;
        if let Some(error) = response.error {
            return Err(map_contract_error(ContractError {
                code: error.code,
                message: error.message,
            }));
        }
        serde_json::from_value(response.result.unwrap_or(Value::Null))
            .map_err(|err| HubError::Internal(format!("invalid daemon query response: {err}")))
    }

    async fn send_message(
        &self,
        caller: &VerifiedCaller,
        req: &SendRequest,
        idempotency_key: Option<String>,
    ) -> Result<Value, HubError> {
        let ipc_caller = self.ipc_caller(caller)?;
        let ack = StoreClient::from_daemon_ipc_caller(self.nexus_home.clone(), ipc_caller)
            .with_timeout(self.timeout)
            .message_post_send_idempotent(req, idempotency_key)
            .await
            .map_err(map_contract_error)?;
        serde_json::to_value(ack).map_err(json_ser_err)
    }

    /// Gateway read credential for a hub-verified local caller: its own client key with the
    /// Gateway's local bus token, so reads run as that caller (never the ambient operator token
    /// plus a `me` impersonation parameter).
    fn gateway_read_auth(&self, caller: &VerifiedCaller) -> Result<GatewayLocalAuth, HubError> {
        let ipc = self.ipc_caller(caller)?;
        let client_key = ipc
            .client_key
            .ok_or_else(|| HubError::PermissionDenied("missing client_key on verified caller".into()))?;
        Ok(GatewayLocalAuth::Agent { client_key })
    }

    async fn gateway_client(&self) -> Result<Option<GatewayReadClient>, HubError> {
        let gateway_path = crate::cli::plugin_registry::gateway_discovery_path(&self.nexus_home);
        let exists = tokio::fs::try_exists(&gateway_path)
            .await
            .map_err(|err| {
                HubError::Upstream(format!(
                    "failed checking Gateway discovery {}: {err}",
                    gateway_path.display()
                ))
            })?;
        if !exists {
            return Ok(None);
        }
        let home = self.nexus_home.clone();
        let client = tokio::task::spawn_blocking(move || GatewayReadClient::discover(&home))
            .await
            .map_err(|err| HubError::Internal(format!("gateway discovery task failed: {err}")))?
            .map_err(map_contract_error)?;
        Ok(Some(client))
    }
}

#[async_trait]
impl BrokerClient for LiveBrokerClient {
    fn broker_mode(&self) -> BrokerMode {
        BrokerMode::Live
    }

    async fn dm(&self, caller: &VerifiedCaller, req: BusDmRequest) -> Result<Value, HubError> {
        let send_req = SendRequest {
            to: SendTarget::dm_name(req.to),
            body: req.message,
            summary: req.summary,
            mention: vec![],
            metadata: None,
            idempotency_key: req.idempotency_key.clone(),
            auto_reply: false,
        };
        self.send_message(caller, &send_req, req.idempotency_key)
            .await
    }

    async fn post(&self, caller: &VerifiedCaller, req: BusPostRequest) -> Result<Value, HubError> {
        let send_req = SendRequest {
            to: SendTarget::Post { thread: req.thread },
            body: req.message,
            summary: req.summary,
            mention: req.mention,
            metadata: None,
            idempotency_key: req.idempotency_key.clone(),
            auto_reply: false,
        };
        self.send_message(caller, &send_req, req.idempotency_key)
            .await
    }

    async fn reply(
        &self,
        caller: &VerifiedCaller,
        req: BusReplyRequest,
    ) -> Result<Value, HubError> {
        let send_req = SendRequest {
            to: SendTarget::Reply,
            body: req.message,
            summary: req.summary,
            mention: req.mention,
            metadata: None,
            idempotency_key: req.idempotency_key.clone(),
            auto_reply: false,
        };
        self.send_message(caller, &send_req, req.idempotency_key)
            .await
    }

    async fn publish(
        &self,
        caller: &VerifiedCaller,
        req: BusPublishRequest,
    ) -> Result<Value, HubError> {
        let send_req = SendRequest {
            to: SendTarget::Publish { topic: req.topic },
            body: req.message,
            summary: req.summary,
            mention: vec![],
            metadata: None,
            idempotency_key: req.idempotency_key.clone(),
            auto_reply: false,
        };
        self.send_message(caller, &send_req, req.idempotency_key)
            .await
    }

    async fn members(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        let req = MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        };
        let res: MemberListResponse = self.daemon_query(caller, "members", &req).await?;
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn rename(&self, caller: &VerifiedCaller, new_name: &str) -> Result<Value, HubError> {
        let req = RenameRequest {
            name: new_name.to_string(),
        };
        let res: RenameResponse = self
            .daemon_command(
                caller,
                command_kinds::identity::RENAME,
                &req,
                None,
                self.timeout,
            )
            .await?;
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn threads(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        let res: ThreadListResponse = self.daemon_query(caller, "threads", &Value::Null).await?;
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn history(
        &self,
        caller: &VerifiedCaller,
        req: BusHistoryRequest,
    ) -> Result<Value, HubError> {
        let contract_req = HistoryRequest {
            thread: req.thread,
            with: req.with,
            topic: req.topic,
            limit: req.limit,
            before: None,
        };
        let res: HistoryResponse = if let Some(gw) = self.gateway_client().await? {
            gw.history_as(&self.gateway_read_auth(caller)?, contract_req)
                .await
                .map_err(map_contract_error)?
        } else {
            self.daemon_query(caller, "history", &contract_req).await?
        };
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn read(&self, caller: &VerifiedCaller, message_id: &str) -> Result<Value, HubError> {
        let res: Message = if let Some(gw) = self.gateway_client().await? {
            gw.message_as(&self.gateway_read_auth(caller)?, message_id)
                .await
                .map_err(map_contract_error)?
        } else {
            self.daemon_query(
                caller,
                "read",
                &ReadRequest {
                    id: MessageId(message_id.to_string()),
                },
            )
            .await?
        };
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn search(
        &self,
        caller: &VerifiedCaller,
        req: BusSearchRequest,
    ) -> Result<Value, HubError> {
        let mode = match req.mode.as_deref() {
            Some("fts") => SearchMode::Fts,
            Some("semantic") => SearchMode::Semantic,
            _ => SearchMode::Hybrid,
        };
        let contract_req = SearchRequest {
            query: req.query,
            mode,
            limit: req.limit,
            thread: req.thread,
            with: req.with,
            since: None,
        };
        let res: SearchResponse = if let Some(gw) = self.gateway_client().await? {
            gw.search_as(&self.gateway_read_auth(caller)?, contract_req)
                .await
                .map_err(map_contract_error)?
        } else {
            self.daemon_query(caller, "search", &contract_req).await?
        };
        serde_json::to_value(res).map_err(json_ser_err)
    }

    async fn inbox(
        &self,
        caller: &VerifiedCaller,
        req: BusInboxRequest,
    ) -> Result<Value, HubError> {
        let timeout_ms = req.timeout_ms.map(|ms| u32::try_from(ms).unwrap_or(u32::MAX));
        let ipc_timeout = timeout_ms
            .map(|ms| {
                self.timeout
                    .max(Duration::from_millis(u64::from(ms).saturating_add(5_000)))
                    .min(MAX_INBOX_IPC_TIMEOUT)
            })
            .unwrap_or(self.timeout);
        let contract_req = ConsumeRequest {
            timeout_ms,
            max: req.max,
        };
        let res: NexusBatch = self
            .daemon_command(
                caller,
                command_kinds::inbox::CONSUME,
                &contract_req,
                None,
                ipc_timeout,
            )
            .await?;
        serde_json::to_value(res).map_err(json_ser_err)
    }
}

#[async_trait]
impl nexus_mcp_hub::types::PluginToolsBridge for LiveBrokerClient {
    async fn list_granted_plugin_tools(
        &self,
        caller: &VerifiedCaller,
    ) -> Result<Vec<nexus_mcp_hub::types::ToolSpec>, HubError> {
        let ipc_caller = self.ipc_caller(caller)?;
        let req = DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("mcphub-list-{}", Uuid::new_v4()),
            caller: Some(ipc_caller),
            call: DaemonIpcCall::Query {
                method: "plugin.mcp.list_tools".to_string(),
                params: serde_json::json!({}),
            },
        };
        let resp = self
            .call_daemon_ipc_preconnect_resilient(req, self.timeout)
            .await?;
        if let Some(err) = resp.error {
            return Err(map_contract_error(ContractError {
                code: err.code,
                message: err.message,
            }));
        }
        let tools = resp
            .result
            .as_ref()
            .and_then(|v| v.get("tools"))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut out = Vec::with_capacity(tools.len());
        for item in tools {
            let Some(name) = item.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let plugin_id = item
                .get("pluginId")
                .and_then(|v| v.as_str())
                .unwrap_or("plugin")
                .to_string();
            let description = item
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let input_schema = item
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({ "type": "object" }));
            let (provider_id, tool_id) = match name.split_once("__") {
                Some((p, t)) => (p.to_string(), t.to_string()),
                None => (plugin_id.clone(), name.to_string()),
            };
            out.push(nexus_mcp_hub::types::ToolSpec {
                provider_id: provider_id.clone(),
                id: tool_id.clone(),
                wire_name: name.to_string(),
                title: None,
                description,
                input_schema,
                output_schema: None,
                effect: nexus_mcp_hub::types::ToolEffect::Write,
                annotations: None,
                resource_scope: Some(format!("mcp:{provider_id}/{tool_id}")),
                timeout_ms: nexus_mcp_hub::types::DEFAULT_TOOL_TIMEOUT_MS,
            });
        }
        Ok(out)
    }

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<nexus_mcp_hub::types::ToolCallOutcome, HubError> {
        let ipc_caller = self.ipc_caller(caller)?;
        let req = DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("mcphub-call-{}", Uuid::new_v4()),
            caller: Some(ipc_caller),
            call: DaemonIpcCall::Query {
                method: "plugin.mcp.call_tool".to_string(),
                params: serde_json::json!({
                    "tool": wire_name,
                    "arguments": arguments,
                }),
            },
        };
        let resp = self
            .call_daemon_ipc_preconnect_resilient(req, self.timeout)
            .await?;
        if let Some(err) = resp.error {
            if err.code == codes::FORBIDDEN {
                return Err(HubError::PermissionDenied(err.message));
            }
            if err.code == codes::NOT_FOUND {
                return Err(HubError::UnknownTool(err.message));
            }
            return Err(map_contract_error(ContractError {
                code: err.code,
                message: err.message,
            }));
        }
        let val = resp
            .result
            .as_ref()
            .and_then(|v| v.get("result"))
            .cloned()
            .or(resp.result)
            .unwrap_or(Value::Null);
        Ok(nexus_mcp_hub::types::ToolCallOutcome::ok_json(val))
    }
}

fn new_command_id(kind: &str) -> String {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let sanitized = kind.replace('.', "_");
    let sequence = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    format!(
        "cmd_{sanitized}_{}_{}_{}",
        now(),
        std::process::id(),
        sequence
    )
}

fn json_ser_err(err: serde_json::Error) -> HubError {
    HubError::InvalidArguments(format!("json serialization error: {err}"))
}

fn map_contract_error(err: ContractError) -> HubError {
    match err.code {
        codes::INVALID_PARAMS
        | codes::PARSE_ERROR
        | codes::INVALID_REQUEST
        | codes::NOT_FOUND
        | codes::DUPLICATE_NAME => HubError::InvalidArguments(err.message),
        codes::UNAUTHORIZED | codes::PROJECT_SCOPE_VIOLATION => {
            HubError::PermissionDenied(err.message)
        }
        _ => HubError::Upstream(err.message),
    }
}
