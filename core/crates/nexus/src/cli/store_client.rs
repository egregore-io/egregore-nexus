//! Daemon-IPC CLI command client.
//!
//! Production CLI and MCP calls cross the daemon-owned local socket/pipe. The daemon inserts the
//! durable command-intent row and holds the IPC response until its worker records a terminal
//! result. Direct-store construction remains only as an explicit integration-test seam while the
//! migration lands.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use nexus_common::now;
use nexus_contracts::{
    codes, entity_kind, is_remote_qualified_name, validate_send_request, Ack, ContractError,
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, NotifySendRequest,
    RegisterRequest, ReplyTarget, SendRequest, SendTarget, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{CommandIntents, DaemonState, NewCommandIntent, Sessions};
use nexus_store::Store;

use super::gateway_read_client::{GatewayLocalAuth, GatewayReadClient};

use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_HARNESS_LAUNCH_TIMEOUT: Duration = Duration::from_secs(120);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Typed result of `notification.send`, preserving muted suppression without fabricating an `Ack`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NotificationSendOutcome {
    Delivered(Ack),
    Muted {
        delivered: bool,
        status: String,
        source: String,
        #[serde(rename = "agentId")]
        agent_id: String,
    },
}
const RESTART_AWARE_KINDS: &[&str] = &[
    command_kinds::inbox::CONSUME,
    command_kinds::inbox::SUBSCRIPTION_NEXT,
];

/// Client-side handle for commands that now use the store-backed command-intent ingress.
#[derive(Clone)]
pub struct StoreClient {
    backend: StoreClientBackend,
    caller: StoreCaller,
    timeout: Duration,
    poll_interval: Duration,
}

#[derive(Clone)]
enum StoreClientBackend {
    Daemon(PathBuf),
    DirectStore(Arc<Store>),
}

#[derive(Debug, Clone)]
struct StoreCaller {
    name: String,
    project: String,
    session_id: Option<String>,
    agent_id: Option<String>,
    runtime_id: Option<String>,
    client_key: Option<String>,
    kind: Kind,
    locality: Locality,
    access: Option<String>,
    principal_id: Option<String>,
    tier: Tier,
}

impl StoreClient {
    /// Connect to the daemon-owned local endpoint and use the ambient CLI identity.
    pub async fn from_config() -> Result<StoreClient, ContractError> {
        let caller = StoreCaller::from_env()?;
        Ok(StoreClient::new_daemon(
            crate::daemon::lifecycle::nexus_home(),
            caller,
        ))
    }

    /// Open the daemon's configured store with an explicit caller identity. The MCP server uses this
    /// so tool calls carry the identity supplied by `nexus mcp --as/--project`.
    pub async fn from_config_with_identity(
        identity: RegisterRequest,
    ) -> Result<StoreClient, ContractError> {
        let caller = StoreCaller::from_register(identity);
        Ok(StoreClient::new_daemon(
            crate::daemon::lifecycle::nexus_home(),
            caller,
        ))
    }

    /// Build a client over an already-open store. Integration tests use this to share an in-memory
    /// store with the daemon worker or with direct command-intent assertions.
    pub fn from_store_for_tests(store: Arc<Store>) -> StoreClient {
        StoreClient::new_store(
            store,
            StoreCaller::from_env().expect("test ambient identity must be valid"),
        )
    }

    /// Build a test client over an existing store and canonicalize the ambient caller by
    /// registered client key before writing command intents.
    pub async fn from_store_for_tests_resolving_env(
        store: Arc<Store>,
    ) -> Result<StoreClient, ContractError> {
        let caller = StoreCaller::from_env()?
            .canonicalize_registered_client_key(&store)
            .await?;
        Ok(StoreClient::new_store(store, caller))
    }

    /// Build a test client with an explicit identity and canonicalize it by registered client key.
    pub async fn from_store_with_identity_for_tests_resolving(
        store: Arc<Store>,
        identity: RegisterRequest,
    ) -> Result<StoreClient, ContractError> {
        let caller = StoreCaller::from_register(identity)
            .canonicalize_registered_client_key(&store)
            .await?;
        Ok(StoreClient::new_store(store, caller))
    }

    /// Build a test client with explicit caller metadata, bypassing process environment.
    pub fn from_store_with_caller_for_tests(
        store: Arc<Store>,
        name: impl Into<String>,
        project: impl Into<String>,
        client_key: Option<String>,
        tier: Tier,
        kind: Kind,
    ) -> StoreClient {
        StoreClient::new_store(
            store,
            StoreCaller {
                name: name.into(),
                project: project.into(),
                session_id: None,
                agent_id: None,
                runtime_id: None,
                client_key,
                kind,
                locality: Locality::Local,
                access: None,
                principal_id: None,
                tier,
            },
        )
    }

    /// Build a daemon-IPC client rooted at an isolated test home.
    pub fn from_daemon_for_tests(home: PathBuf) -> StoreClient {
        StoreClient::new_daemon(home, StoreCaller::local_operator())
    }

    /// Build a daemon-IPC client rooted at an isolated test home with an explicit agent identity.
    pub fn from_daemon_with_identity_for_tests(
        home: PathBuf,
        identity: RegisterRequest,
    ) -> StoreClient {
        StoreClient::new_daemon(home, StoreCaller::from_register(identity))
    }

    /// Build a daemon-IPC client rooted at `home` from a pre-verified [`DaemonIpcCaller`]
    /// (used by [`crate::cli::commands::mcp_hub_broker::LiveBrokerClient`] so MCP Hub writes
    /// share the exact Gateway write-mirroring and daemon-IPC paths).
    pub(crate) fn from_daemon_ipc_caller(home: PathBuf, caller: DaemonIpcCaller) -> StoreClient {
        StoreClient::new_daemon(home, StoreCaller::from_ipc(caller))
    }

    /// Stable, credential-free caller scope for producer idempotency keys.
    ///
    /// MCP request ids are per-connection and can restart at `1` for every harness process. Scope
    /// those keys to the registered runtime/session identity — or a SHA-256 digest of the client
    /// key so raw daemon credentials never leak into idempotency or wire delivery identifiers.
    pub fn idempotency_scope(&self) -> String {
        if let Some(id) = self
            .caller
            .session_id
            .as_deref()
            .or(self.caller.runtime_id.as_deref())
        {
            return id.to_string();
        }
        if let Some(client_key) = self.caller.client_key.as_deref() {
            let digest = Sha256::digest(client_key.as_bytes());
            let mut hex = String::with_capacity(28);
            hex.push_str("ckh_");
            for byte in &digest[..12] {
                use std::fmt::Write as _;
                let _ = write!(hex, "{byte:02x}");
            }
            return hex;
        }
        self.caller.name.clone()
    }

    /// Override the bounded command wait used by tests that complete rows manually.
    pub fn with_timeout(mut self, timeout: Duration) -> StoreClient {
        self.timeout = timeout;
        self
    }

    /// Override the command-row polling cadence.
    ///
    /// Production callers use the short default. Integration tests that run a daemon worker and a
    /// store client in the same process can widen this interval to avoid the test client constantly
    /// reading while the worker is trying to complete the same row.
    pub fn with_poll_interval(mut self, poll_interval: Duration) -> StoreClient {
        self.poll_interval = poll_interval;
        self
    }

    fn new_store(store: Arc<Store>, caller: StoreCaller) -> StoreClient {
        StoreClient {
            backend: StoreClientBackend::DirectStore(store),
            caller,
            timeout: DEFAULT_TIMEOUT,
            poll_interval: POLL_INTERVAL,
        }
    }

    fn new_daemon(home: PathBuf, caller: StoreCaller) -> StoreClient {
        StoreClient {
            backend: StoreClientBackend::Daemon(home),
            caller,
            timeout: DEFAULT_TIMEOUT,
            poll_interval: POLL_INTERVAL,
        }
    }

    /// Submit a Message Post [`SendRequest`] and wait for the daemon-written [`Ack`].
    ///
    /// Cross-node `name@node` DMs cross the local Gateway REST border so delivery is
    /// synchronously acknowledged or refused by the remote peer without local false ACKs.
    pub async fn message_post_send(&self, req: &SendRequest) -> Result<Ack, ContractError> {
        self.message_post_send_idempotent(req, req.idempotency_key.clone())
            .await
    }

    /// Submit a Message Post [`SendRequest`] with a caller-provided idempotency key.
    ///
    /// Retry-prone surfaces such as MCP use this so a repeated tool call polls the original
    /// command-intent row instead of enqueueing a second send. Cross-node `name@node` DMs always
    /// cross the local Gateway REST border; thread `post` and `reply` route through the local
    /// Gateway when `gateway.json` is present so shared-thread mirroring and remote DM replies
    /// are synchronously acknowledged or refused without local false ACKs.
    pub async fn message_post_send_idempotent(
        &self,
        req: &SendRequest,
        idempotency_key: Option<String>,
    ) -> Result<Ack, ContractError> {
        validate_send_request(req)?;
        let idempotency_key = idempotency_key.or_else(|| req.idempotency_key.clone());
        if let StoreClientBackend::Daemon(home) = &self.backend {
            if is_remote_dm_target(&req.to) {
                return self
                    .send_remote_dm_via_gateway(home, req, idempotency_key.as_deref())
                    .await;
            }
            if matches!(req.to, SendTarget::Post { .. }) {
                if let Some(gateway) = GatewayReadClient::discover_if_present(home)? {
                    let auth = self.gateway_local_auth()?;
                    return gateway
                        .send_message(req, idempotency_key.as_deref(), &auth)
                        .await;
                }
            }
            if matches!(req.to, SendTarget::Reply) {
                if let Some(gateway) = GatewayReadClient::discover_if_present(home)? {
                    let auth = self.gateway_local_auth()?;
                    let resolved = self.resolve_daemon_reply_target(home).await?;
                    let mut concrete = req.clone();
                    let (to, answered) = match resolved {
                        ReplyTarget::Dm {
                            to_name,
                            to_agent_id,
                            message_id,
                        } => (
                            SendTarget::Dm {
                                name: to_name,
                                agent_id: to_agent_id,
                            },
                            message_id,
                        ),
                        ReplyTarget::Post {
                            thread, message_id, ..
                        } => (SendTarget::Post { thread }, message_id),
                    };
                    concrete.to = to;
                    return gateway
                        .send_message_with_expected_thread_id(
                            &concrete,
                            None,
                            answered.as_slice(),
                            idempotency_key.as_deref(),
                            &auth,
                        )
                        .await;
                }
            }
        }
        self.command_with_idempotency(command_kinds::message_post::SEND, req, idempotency_key)
            .await
    }

    /// Best-effort lookup of approved peer nodes that share `target` as a thread.
    /// Used after a local-only `msg send --to`/`msg dm` call so the CLI warns when a message
    /// stayed on this computer instead of mirroring through the Gateway REST post path.
    /// Bounded by one short overall deadline so a stalled Gateway can never hide a durable ACK.
    pub(crate) async fn shared_thread_peers_if_local_only(&self, target: &str) -> Vec<String> {
        let StoreClientBackend::Daemon(home) = &self.backend else {
            return Vec::new();
        };
        shared_thread_peers_with_deadline(home, target, SHARED_THREAD_NOTICE_TIMEOUT).await
    }

    /// Send to an exact ID through the running Gateway, as this caller.
    pub async fn send_to_id(
        &self,
        kind: nexus_contracts::NameKind,
        id: &str,
        node: Option<&str>,
        body: &str,
        idempotency_key: Option<String>,
    ) -> Result<Ack, ContractError> {
        let StoreClientBackend::Daemon(home) = &self.backend else {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "send-to requires the running Nexus".into(),
            });
        };
        let auth = self.gateway_local_auth()?;
        GatewayReadClient::discover(home)?
            .send_to_id(&auth, kind, id, node, body, idempotency_key.as_deref())
            .await
    }

    async fn resolve_daemon_reply_target(
        &self,
        home: &std::path::Path,
    ) -> Result<ReplyTarget, ContractError> {
        let response = crate::daemon::daemon_ipc::call_daemon_ipc(
            home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: new_command_id("local_reply_target"),
                caller: Some(self.caller.to_ipc()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".to_string(),
                    params: serde_json::json!({}),
                },
            },
            self.timeout,
        )
        .await
        .map_err(ipc_err)?;
        if let Some(error) = response.error {
            return Err(ContractError {
                code: error.code,
                message: error.message,
            });
        }
        serde_json::from_value(response.result.unwrap_or(serde_json::Value::Null))
            .map_err(serde_err)
    }

    pub(crate) async fn bus(
        &self,
        operation: super::commands::bus::Operation,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, ContractError> {
        if !body.is_object() {
            return Err(ContractError {
                code: codes::INVALID_PARAMS,
                message: "bus request must be a JSON object".into(),
            });
        }
        let StoreClientBackend::Daemon(home) = &self.backend else {
            return Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: "bus operations require the local Gateway".into(),
            });
        };
        let gateway = GatewayReadClient::discover(home)?;
        let auth = self.gateway_local_auth()?;
        tokio::time::timeout(self.timeout, gateway.bus(operation, body, &auth))
            .await
            .map_err(|_| ContractError {
                code: codes::INTERNAL_ERROR,
                message: "bus request timed out; outcome unknown, not retried".into(),
            })?
    }

    async fn send_remote_dm_via_gateway(
        &self,
        home: &std::path::Path,
        req: &SendRequest,
        idempotency_key: Option<&str>,
    ) -> Result<Ack, ContractError> {
        let auth = self.gateway_local_auth()?;
        let gateway = GatewayReadClient::discover(home)?;
        gateway.send_message(req, idempotency_key, &auth).await
    }

    fn gateway_local_auth(&self) -> Result<GatewayLocalAuth, ContractError> {
        if let Some(client_key) = self
            .caller
            .client_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            return Ok(GatewayLocalAuth::Agent {
                client_key: client_key.to_string(),
            });
        }
        if self.caller.is_local_operator() {
            return Ok(GatewayLocalAuth::LocalOperator);
        }
        Err(ContractError {
            code: codes::UNAUTHORIZED,
            message:
                "Gateway message routing requires a registered agent client key or local operator identity"
                    .into(),
        })
    }

    /// Outcome of submitting a targeted notification via `notification.send`.
    /// When the target agent has muted the source, the daemon returns a muted outcome
    /// without inventing a synthetic `messageId`.
    pub async fn notification_send(
        &self,
        req: &NotifySendRequest,
    ) -> Result<NotificationSendOutcome, ContractError> {
        self.command_with_idempotency(
            command_kinds::notification::SEND,
            req,
            req.idempotency_key.clone(),
        )
        .await
    }

    /// Submit any daemon-managed command intent and wait for the typed daemon result.
    ///
    /// The CLI/MCP choose the stable [`nexus_store::command_kinds`] value; the daemon worker maps
    /// that kind to the existing dispatch registry and applies the same auth, project, wake, and
    /// lifecycle rules as every daemon-managed write/control operation.
    pub async fn command<Req, Res>(&self, kind: &str, req: &Req) -> Result<Res, ContractError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        self.command_with_idempotency(kind, req, None).await
    }

    /// Submit any daemon-managed command intent with an optional idempotency key and wait for the
    /// typed daemon result.
    pub async fn command_with_idempotency<Req, Res>(
        &self,
        kind: &str,
        req: &Req,
        idempotency_key: Option<String>,
    ) -> Result<Res, ContractError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        if let StoreClientBackend::Daemon(home) = &self.backend {
            return self.daemon_command(home, kind, req, idempotency_key).await;
        }
        self.direct_store_command(kind, req, idempotency_key).await
    }

    async fn daemon_command<Req, Res>(
        &self,
        home: &std::path::Path,
        kind: &str,
        req: &Req,
        idempotency_key: Option<String>,
    ) -> Result<Res, ContractError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let params = serde_json::to_value(req).map_err(serde_err)?;
        let command_id = new_command_id(kind);
        let timeout = if matches!(
            kind,
            command_kinds::harness::LAUNCH
                | command_kinds::harness::RECOVER
                | command_kinds::harness::REVIVE
                | command_kinds::harness::SWITCH_MODE
                | command_kinds::harness::RESTART
        ) && self.timeout == DEFAULT_TIMEOUT
        {
            DEFAULT_HARNESS_LAUNCH_TIMEOUT
        } else {
            self.timeout
        };
        let response = crate::daemon::daemon_ipc::call_daemon_ipc(
            home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: command_id.clone(),
                caller: Some(self.caller.to_ipc()),
                call: DaemonIpcCall::Command {
                    command_id,
                    kind: kind.to_string(),
                    params,
                    idempotency_key,
                },
            },
            timeout,
        )
        .await
        .map_err(ipc_err)?;
        if let Some(error) = response.error {
            return Err(ContractError {
                code: error.code,
                message: error.message,
            });
        }
        serde_json::from_value(response.result.unwrap_or(serde_json::Value::Null))
            .map_err(serde_err)
    }

    async fn direct_store_command<Req, Res>(
        &self,
        kind: &str,
        req: &Req,
        idempotency_key: Option<String>,
    ) -> Result<Res, ContractError>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let store = self.direct_store()?;
        let request_json = serde_json::to_string(req).map_err(serde_err)?;
        let mut restart_retries = 0u8;
        loop {
            let boot_epoch_before = if RESTART_AWARE_KINDS.contains(&kind) {
                self.boot_epoch().await?
            } else {
                None
            };
            let command_id = new_command_id(kind);
            let command_id = if idempotency_key.is_some() {
                CommandIntents::new(store)
                    .insert_pending_idempotent(NewCommandIntent {
                        command_id: command_id.clone(),
                        kind: kind.to_string(),
                        project: self.caller.project.clone(),
                        caller_name: self.caller.name.clone(),
                        caller_session_id: self.caller.session_id.clone(),
                        caller_agent_id: self.caller.agent_id.clone(),
                        caller_runtime_id: self.caller.runtime_id.clone(),
                        caller_client_key: self.caller.client_key.clone(),
                        caller_principal_id: None,
                        caller_kind: Some(entity_kind::dotted(
                            self.caller.locality,
                            self.caller.kind,
                        )),
                        caller_tier: Some(tier_token(self.caller.tier).to_string()),
                        idempotency_key: idempotency_key.clone(),
                        request_json: request_json.clone(),
                        created_at: now(),
                    })
                    .await
                    .map_err(store_err)?
            } else {
                CommandIntents::new(store)
                    .insert_pending(NewCommandIntent {
                        command_id: command_id.clone(),
                        kind: kind.to_string(),
                        project: self.caller.project.clone(),
                        caller_name: self.caller.name.clone(),
                        caller_session_id: self.caller.session_id.clone(),
                        caller_agent_id: self.caller.agent_id.clone(),
                        caller_runtime_id: self.caller.runtime_id.clone(),
                        caller_client_key: self.caller.client_key.clone(),
                        caller_principal_id: None,
                        caller_kind: Some(entity_kind::dotted(
                            self.caller.locality,
                            self.caller.kind,
                        )),
                        caller_tier: Some(tier_token(self.caller.tier).to_string()),
                        idempotency_key: None,
                        request_json: request_json.clone(),
                        created_at: now(),
                    })
                    .await
                    .map_err(store_err)?;
                command_id
            };
            match self
                .poll_result(&command_id, kind, boot_epoch_before.as_deref())
                .await
            {
                Ok(result) => return Ok(result),
                Err(error) => {
                    if restart_retries < 3
                        && self
                            .should_retry_after_boot_epoch_change(kind, &error)
                            .await?
                    {
                        restart_retries += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
    }

    async fn boot_epoch(&self) -> Result<Option<String>, ContractError> {
        DaemonState::new(self.direct_store()?)
            .boot_epoch()
            .await
            .map_err(store_err)
    }

    async fn should_retry_after_boot_epoch_change(
        &self,
        kind: &str,
        error: &ContractError,
    ) -> Result<bool, ContractError> {
        if !RESTART_AWARE_KINDS.contains(&kind) {
            return Ok(false);
        }
        if error.code != codes::INTERNAL_ERROR
            || !error.message.contains("daemon boot epoch changed")
        {
            return Ok(false);
        }
        Ok(true)
    }

    async fn poll_result<Res: DeserializeOwned>(
        &self,
        command_id: &str,
        kind: &str,
        boot_epoch_before: Option<&str>,
    ) -> Result<Res, ContractError> {
        let timeout = if matches!(
            kind,
            command_kinds::harness::LAUNCH
                | command_kinds::harness::RECOVER
                | command_kinds::harness::REVIVE
                | command_kinds::harness::SWITCH_MODE
                | command_kinds::harness::RESTART
        ) && self.timeout == DEFAULT_TIMEOUT
        {
            DEFAULT_HARNESS_LAUNCH_TIMEOUT
        } else {
            self.timeout
        };
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let Some(row) = CommandIntents::new(self.direct_store()?)
                .get(command_id)
                .await
                .map_err(store_err)?
            else {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: format!("command intent disappeared: {command_id}"),
                });
            };

            match row.status.as_str() {
                "done" => {
                    let json = row.result_json.ok_or_else(|| ContractError {
                        code: codes::INTERNAL_ERROR,
                        message: format!("command intent completed without result: {command_id}"),
                    })?;
                    return serde_json::from_str(&json).map_err(serde_err);
                }
                "error" => {
                    let json = row.error_json.ok_or_else(|| ContractError {
                        code: codes::INTERNAL_ERROR,
                        message: format!("command intent failed without error: {command_id}"),
                    })?;
                    return Err(error_json_to_contract_error(&json));
                }
                "claimed" if RESTART_AWARE_KINDS.contains(&kind) => {
                    let boot_epoch_now = self.boot_epoch().await?;
                    if boot_epoch_changed(boot_epoch_before, boot_epoch_now.as_deref()) {
                        return Err(ContractError {
                            code: codes::INTERNAL_ERROR,
                            message: format!(
                                "timed out waiting for command intent: {command_id}; daemon boot epoch changed"
                            ),
                        });
                    }
                }
                _ if tokio::time::Instant::now() >= deadline => {
                    return Err(ContractError {
                        code: codes::INTERNAL_ERROR,
                        message: format!("timed out waiting for command intent: {command_id}"),
                    });
                }
                _ => tokio::time::sleep(self.poll_interval).await,
            }
        }
    }

    fn direct_store(&self) -> Result<&Store, ContractError> {
        match &self.backend {
            StoreClientBackend::DirectStore(store) => Ok(store),
            StoreClientBackend::Daemon(_) => Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: "direct store access is unavailable for daemon IPC clients".into(),
            }),
        }
    }
}

fn boot_epoch_changed(before: Option<&str>, now: Option<&str>) -> bool {
    now.is_some() && before != now
}

impl StoreCaller {
    /// Resolve the ambient caller. An agent identity (`NEXUS_NAME`, issued at launch) always
    /// wins; an env-less local shell is the zero-auth **local operator** — that is the designed
    /// human default (`whoami` is always the user). The B21 invariant lives on the launch side:
    /// spawned agents always receive their own daemon-minted identity env and never the
    /// operator's, so this fallback is only ever reached by human shells.
    fn from_env() -> Result<StoreCaller, ContractError> {
        if let Some(identity) = crate::cli::ambient::identity_from_env_result()? {
            return Ok(StoreCaller::from_register(identity));
        }
        Ok(StoreCaller::local_operator())
    }

    /// The zero-auth local-operator Admin caller (env-less human shell).
    fn local_operator() -> StoreCaller {
        StoreCaller {
            name: local_operator_display_name(),
            project: std::env::var("NEXUS_PROJECT")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "default".to_string()),
            session_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
            agent_id: None,
            runtime_id: Some(LOCAL_OPERATOR_SESSION_ID.to_string()),
            client_key: None,
            kind: Kind::Human,
            locality: Locality::Local,
            access: None,
            principal_id: None,
            tier: Tier::Admin,
        }
    }

    fn from_register(identity: RegisterRequest) -> StoreCaller {
        // Explicit identities are already authenticated by their request payload; do not borrow
        // ambient session/runtime ids from the current process.
        let fallback = identity
            .agent_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| identity.client_key.clone());
        StoreCaller {
            name: identity.name.unwrap_or(fallback),
            project: identity.project,
            session_id: None,
            agent_id: identity.agent_id.map(|id| id.0),
            runtime_id: None,
            client_key: Some(identity.client_key),
            kind: identity.kind.unwrap_or(Kind::Agent),
            locality: identity.locality,
            access: identity.access,
            principal_id: None,
            tier: identity.tier,
        }
    }

    async fn canonicalize_registered_client_key(
        mut self,
        store: &Store,
    ) -> Result<StoreCaller, ContractError> {
        let Some(client_key) = self.client_key.as_deref() else {
            return Ok(self);
        };

        let Some(row) = Sessions::new(store)
            .find_by_client_key_any_project(client_key)
            .await
            .map_err(store_err)?
        else {
            return Ok(self);
        };

        let (locality, kind) = row.entity_kind().map_err(store_err)?;
        let access = row.access().map_err(store_err)?;
        self.name = row.display_name();
        self.project = row.project;
        self.agent_id = row.agent_id.or(self.agent_id);
        self.client_key = row.client_key.or(self.client_key);
        self.kind = kind;
        self.locality = locality;
        self.access = access;
        self.tier = tier_from_store(row.tier.as_str());
        Ok(self)
    }

    fn is_local_operator(&self) -> bool {
        self.session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
            && matches!(
                self.runtime_id.as_deref(),
                None | Some(LOCAL_OPERATOR_SESSION_ID)
            )
            && self.client_key.is_none()
            && self.kind == Kind::Human
            && self.tier == Tier::Admin
    }

    fn to_ipc(&self) -> DaemonIpcCaller {
        DaemonIpcCaller {
            name: Some(self.name.clone()),
            project: self.project.clone(),
            session_id: self.session_id.clone(),
            agent_id: self.agent_id.clone(),
            runtime_id: self.runtime_id.clone(),
            client_key: self.client_key.clone(),
            kind: self.kind,
            locality: self.locality,
            access: self.access.clone(),
            principal_id: self.principal_id.clone(),
            tier: self.tier,
            device_authority: None,
        }
    }

    fn from_ipc(caller: DaemonIpcCaller) -> StoreCaller {
        let fallback = caller
            .agent_id
            .clone()
            .or_else(|| caller.session_id.clone())
            .or_else(|| caller.client_key.clone())
            .unwrap_or_default();
        StoreCaller {
            name: caller.name.unwrap_or(fallback),
            project: caller.project,
            session_id: caller.session_id,
            agent_id: caller.agent_id,
            runtime_id: caller.runtime_id,
            client_key: caller.client_key,
            kind: caller.kind,
            locality: caller.locality,
            access: caller.access,
            principal_id: caller.principal_id,
            tier: caller.tier,
        }
    }
}

fn is_remote_dm_target(target: &SendTarget) -> bool {
    matches!(
        target,
        SendTarget::Dm { name: Some(name), .. } if is_remote_qualified_name(name)
    )
}

pub(crate) const SHARED_THREAD_NOTICE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_millis(500);

pub(crate) async fn shared_thread_peers_with_deadline(
    home: &std::path::Path,
    target: &str,
    timeout: std::time::Duration,
) -> Vec<String> {
    tokio::time::timeout(timeout, async {
        let Ok(Some(gateway)) = GatewayReadClient::discover_if_present(home) else {
            return Vec::new();
        };
        shared_thread_peers_for_gateway(&gateway, target).await
    })
    .await
    .unwrap_or_default()
}

pub(crate) async fn shared_thread_peers_for_gateway_with_deadline(
    gateway: &GatewayReadClient,
    target: &str,
    timeout: std::time::Duration,
) -> Vec<String> {
    tokio::time::timeout(timeout, shared_thread_peers_for_gateway(gateway, target))
        .await
        .unwrap_or_default()
}

pub(crate) async fn shared_thread_peers_for_gateway(
    gateway: &GatewayReadClient,
    target: &str,
) -> Vec<String> {
    let Ok(links_json) = gateway.get_link_json("/api/v1/links").await else {
        return Vec::new();
    };
    let Some(links) = links_json.get("links").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let approved_nodes: Vec<String> = links
        .iter()
        .filter(|link| link.get("approvalState").and_then(|v| v.as_str()) == Some("approved"))
        .filter_map(|link| {
            link.get("node")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .collect();
    if approved_nodes.is_empty() {
        return Vec::new();
    }
    let checks = approved_nodes.into_iter().map(|node| async move {
        let path = format!(
            "/api/v1/links/{}/threads",
            crate::cli::gateway_read_client::encode_component(&node)
        );
        let Ok(threads_json) = gateway.get_link_json(&path).await else {
            return None;
        };
        let matched = threads_json
            .get("threads")
            .and_then(|v| v.as_array())
            .is_some_and(|rows| {
                rows.iter()
                    .any(|row| row.get("threadName").and_then(|v| v.as_str()) == Some(target))
            });
        matched.then_some(node)
    });
    futures::future::join_all(checks)
        .await
        .into_iter()
        .flatten()
        .collect()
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

fn error_json_to_contract_error(json: &str) -> ContractError {
    serde_json::from_str(json).unwrap_or_else(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("invalid command error_json: {e}"),
    })
}

fn serde_err(e: serde_json::Error) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("json serialization error: {e}"),
    }
}

fn store_err(e: nexus_common::NexusError) -> ContractError {
    e.to_contract_error()
}

fn ipc_err(e: std::io::Error) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("daemon IPC error: {e}"),
    }
}

fn tier_token(tier: Tier) -> &'static str {
    tier.token()
}

fn tier_from_store(tier: &str) -> Tier {
    Tier::from_stored(tier)
}

#[cfg(test)]
mod caller_gate_tests {
    use super::*;
    use crate::cli::ambient::with_scrubbed_identity_env;

    #[test]
    fn envless_shell_is_the_local_operator() {
        let caller = with_scrubbed_identity_env(&[], StoreCaller::from_env);
        let caller = caller.unwrap();
        assert_eq!(
            caller.session_id.as_deref(),
            Some(LOCAL_OPERATOR_SESSION_ID)
        );
        assert_eq!(caller.tier, Tier::Admin);
        assert!(caller.client_key.is_none());
    }

    #[test]
    fn agent_identity_always_wins_and_is_never_operator() {
        let caller = with_scrubbed_identity_env(
            &[("NEXUS_NAME", "demoa"), ("NEXUS_CLIENT_KEY", "ck_demoa")],
            StoreCaller::from_env,
        )
        .unwrap();
        assert_eq!(caller.name, "demoa");
        assert_eq!(caller.tier, Tier::Agent);
        assert_eq!(caller.client_key.as_deref(), Some("ck_demoa"));
        assert!(caller.session_id.is_none());
    }

    #[test]
    fn partial_agent_env_is_not_local_operator() {
        let error = with_scrubbed_identity_env(&[("NEXUS_NAME", "demoa")], StoreCaller::from_env)
            .unwrap_err();
        assert_eq!(error.code, codes::UNAUTHORIZED);
        assert!(error.message.contains("NEXUS_CLIENT_KEY"));
    }
}
