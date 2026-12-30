use std::path::{Path, PathBuf};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus_contracts::{
    codes, Ack, AgentId, ContractError, DaemonIpcCall, DaemonIpcRequest, DaemonIpcResponse,
    HistoryEntry, HistoryRequest, HistoryResponse, Locality, MemberSummary, Message, MessageId,
    NameKind, NameResolution, SearchHit, SearchMode, SearchRequest, SearchResponse, SendRequest,
    SessionId, DAEMON_IPC_PROTOCOL_VERSION,
};
use serde::de::DeserializeOwned;
use serde::Deserialize;

const LOCAL_IPC_TOKEN_HEADER: &str = "x-nexus-local-ipc-token";
const LOCAL_CLIENT_KEY_HEADER: &str = "x-nexus-client-key";
const LOCAL_OPERATOR_TOKEN_HEADER: &str = "x-nexus-operator-token";
const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

/// Local Gateway-discovery authentication context for CLI/MCP calls so cross-node requests carry
/// authoritative, non-spoofable caller identity in both local and remote modes without exposing
/// the daemon's IPC boot secret over HTTP.
#[derive(Debug, Clone)]
pub(crate) enum GatewayLocalAuth {
    Agent { client_key: String },
    LocalOperator,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewayMemberRow {
    name: String,
    #[serde(default)]
    session_id: String,
    agent_id: Option<String>,
    agent: Option<String>,
    presence: Option<String>,
    current_work: Option<String>,
    remote: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewayDiscovery {
    url: String,
    #[serde(default)]
    local_bus_token: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GatewaySearchHit {
    message_id: String,
    from: String,
    when: i64,
    snippet: String,
    score: f32,
}

#[derive(Debug, Deserialize)]
struct GatewayHistoryEntry {
    from: String,
    when: i64,
    summary: Option<String>,
    body: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GatewayHistoryWindowEntry {
    #[serde(default)]
    pub(crate) message_id: Option<String>,
    pub(crate) from: String,
    pub(crate) when: i64,
    #[serde(default)]
    pub(crate) auto_reply: bool,
}

#[derive(Debug, Deserialize)]
struct GatewayErrorEnvelope {
    error: GatewayErrorBody,
}

#[derive(Debug, Deserialize)]
struct GatewayErrorBody {
    #[serde(default)]
    code: Option<String>,
    message: String,
}

#[derive(Debug, Clone)]
pub(crate) struct GatewayHttpError {
    pub status: Option<StatusCode>,
    pub code: Option<String>,
    pub message: String,
    pub body: Option<serde_json::Value>,
}

impl GatewayHttpError {
    pub(crate) fn is_connection_error(&self) -> bool {
        self.status.is_none()
            && self.code.as_deref() != Some("local_operator_token_timeout")
    }

    pub(crate) fn into_contract_error(self) -> ContractError {
        let code = match self.status {
            Some(StatusCode::NOT_FOUND) => codes::NOT_FOUND,
            Some(StatusCode::CONFLICT) => codes::CONFLICT,
            Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => codes::UNAUTHORIZED,
            Some(StatusCode::BAD_REQUEST) => codes::INVALID_PARAMS,
            _ => codes::INTERNAL_ERROR,
        };
        ContractError {
            code,
            message: self.message,
        }
    }
}

#[derive(Clone)]
pub struct GatewayReadClient {
    nexus_home: PathBuf,
    base_url: String,
    local_bus_token: Option<String>,
    bearer_token: Option<String>,
    client: Client<HttpConnector, Full<Bytes>>,
    #[cfg(test)]
    operator_probe: Option<std::sync::Arc<dyn crate::operator_provenance::ProcessProvenanceProbe>>,
}

impl GatewayReadClient {
    pub(crate) fn discover_if_present(home: &Path) -> Result<Option<Self>, ContractError> {
        let path = crate::cli::plugin_registry::gateway_discovery_path(home);
        match std::fs::metadata(&path) {
            Ok(_) => Self::discover(home).map(Some),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(unavailable(&format!(
                "cannot read {}: {error}",
                path.display()
            ))),
        }
    }

    pub(crate) fn discover(home: &Path) -> Result<Self, ContractError> {
        let path = crate::cli::plugin_registry::gateway_discovery_path(home);
        let raw = std::fs::read_to_string(&path)
            .map_err(|error| unavailable(&format!("cannot read {}: {error}", path.display())))?;
        let discovery: GatewayDiscovery = serde_json::from_str(&raw)
            .map_err(|error| unavailable(&format!("invalid {}: {error}", path.display())))?;
        if !discovery.url.starts_with("http://") {
            return Err(unavailable("discovery URL must use local http"));
        }
        Ok(Self {
            nexus_home: home.to_path_buf(),
            base_url: discovery.url.trim_end_matches('/').to_string(),
            local_bus_token: discovery
                .local_bus_token
                .map(|token| token.trim().to_string())
                .filter(|token| !token.is_empty()),
            bearer_token: std::env::var("NEXUS_REST_TOKEN")
                .ok()
                .map(|token| token.trim().to_string())
                .filter(|token| !token.is_empty()),
            client: Client::builder(TokioExecutor::new()).build_http(),
            #[cfg(test)]
            operator_probe: None,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_operator_provenance_probe(
        mut self,
        probe: std::sync::Arc<dyn crate::operator_provenance::ProcessProvenanceProbe>,
    ) -> Self {
        self.operator_probe = Some(probe);
        self
    }

    pub(crate) fn discover_loopback(home: &Path) -> Result<Self, ContractError> {
        let client = Self::discover(home)?;
        ensure_loopback_for_local_auth(&client.base_url).map_err(|err| ContractError {
            code: err.code,
            message: format!(
                "refusing non-loopback Gateway url {}: {}",
                client.base_url, err.message
            ),
        })?;
        Ok(client)
    }

    pub(crate) fn has_bearer_token(&self) -> bool {
        self.bearer_token.is_some()
    }

    pub(crate) async fn search(
        &self,
        caller: &str,
        request: SearchRequest,
    ) -> Result<SearchResponse, ContractError> {
        let mut query = search_query(request);
        query.push(("me", caller.to_string()));
        let hits: Vec<GatewaySearchHit> = self.get("/api/v1/search", &query).await?;
        Ok(search_response(hits))
    }

    /// Search as the authenticated caller: local bus token + client key, no ambient bearer and no
    /// `me` parameter, so the Gateway derives the caller from the credential.
    pub(crate) async fn search_as(
        &self,
        auth: &GatewayLocalAuth,
        request: SearchRequest,
    ) -> Result<SearchResponse, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        let hits: Vec<GatewaySearchHit> = self
            .request_json_with_headers(Method::GET, "/api/v1/search", &search_query(request), None, &headers, true)
            .await?;
        Ok(search_response(hits))
    }

    pub(crate) async fn history(
        &self,
        caller: &str,
        request: HistoryRequest,
    ) -> Result<HistoryResponse, ContractError> {
        let mut query = history_query(request);
        query.push(("me", caller.to_string()));
        let entries: Vec<GatewayHistoryEntry> = self.get("/api/v1/history", &query).await?;
        Ok(history_response(entries))
    }

    /// History as the authenticated caller (see [`Self::search_as`]).
    pub(crate) async fn history_as(
        &self,
        auth: &GatewayLocalAuth,
        request: HistoryRequest,
    ) -> Result<HistoryResponse, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        let entries: Vec<GatewayHistoryEntry> = self
            .request_json_with_headers(Method::GET, "/api/v1/history", &history_query(request), None, &headers, true)
            .await?;
        Ok(history_response(entries))
    }

    /// Bounded DM history window as the authenticated caller, preserving `messageId` and
    /// `autoReply` markers for lossless keyset pagination and duplicate suppression.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn history_window_as(
        &self,
        auth: &GatewayLocalAuth,
        with: &str,
        since: i64,
        until: i64,
        limit: u32,
        before: Option<i64>,
        before_id: Option<&str>,
    ) -> Result<Vec<GatewayHistoryWindowEntry>, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        let mut query = vec![
            ("with", with.to_string()),
            ("since", since.to_string()),
            ("until", until.to_string()),
            ("limit", limit.to_string()),
        ];
        push_opt(&mut query, "before", before.map(|value| value.to_string()));
        push_opt(&mut query, "beforeId", before_id.map(str::to_string));
        self.request_json_with_headers(Method::GET, "/api/v1/history", &query, None, &headers, true)
            .await
    }

    pub(crate) async fn message(&self, caller: &str, id: &str) -> Result<Message, ContractError> {
        self.get(
            &format!("/api/v1/messages/{}", encode_component(id)),
            &[("me", caller.to_string())],
        )
        .await
    }

    /// One message as the authenticated caller (see [`Self::search_as`]).
    pub(crate) async fn message_as(&self, auth: &GatewayLocalAuth, id: &str) -> Result<Message, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        self.request_json_with_headers(
            Method::GET,
            &format!("/api/v1/messages/{}", encode_component(id)),
            &[],
            None,
            &headers,
            true,
        )
        .await
    }

    pub(crate) async fn get_json(&self, path: &str) -> Result<serde_json::Value, ContractError> {
        self.request_local_admin_json(Method::GET, path, None, false)
            .await
            .map_err(GatewayHttpError::into_contract_error)
    }

    pub(crate) async fn post_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, ContractError> {
        self.request_local_admin_json(Method::POST, path, Some(body), false)
            .await
            .map_err(GatewayHttpError::into_contract_error)
    }

    pub(crate) async fn delete_json(&self, path: &str) -> Result<serde_json::Value, ContractError> {
        self.request_local_admin_json(Method::DELETE, path, None, false)
            .await
            .map_err(GatewayHttpError::into_contract_error)
    }

    pub(crate) async fn get_link_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::GET, path, None, true)
            .await
    }

    pub(crate) async fn post_link_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::POST, path, Some(body), true)
            .await
    }

    pub(crate) async fn put_link_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::PUT, path, Some(body), true)
            .await
    }

    pub(crate) async fn delete_link_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::DELETE, path, None, true)
            .await
    }

    pub(crate) async fn get_local_admin_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::GET, path, None, true)
            .await
    }

    pub(crate) async fn post_local_admin_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::POST, path, Some(body), true)
            .await
    }

    pub(crate) async fn put_local_admin_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_local_admin_json(Method::PUT, path, Some(body), true)
            .await
    }

    pub(crate) async fn bus(
        &self,
        operation: super::commands::bus::Operation,
        body: &serde_json::Value,
        auth: &GatewayLocalAuth,
    ) -> Result<serde_json::Value, ContractError> {
        // The Gateway rejects mixed IPC and operator credentials. Keep agents
        // on their existing IPC path; a missing operator proof must fail closed.
        let headers = match auth {
            GatewayLocalAuth::Agent { .. } => self.local_auth_headers(auth).await?,
            GatewayLocalAuth::LocalOperator => {
                let headers = self
                    .local_admin_headers()
                    .await
                    .map_err(GatewayHttpError::into_contract_error)?;
                if headers.is_empty() {
                    return Err(ContractError {
                        code: codes::UNAUTHORIZED,
                        message: "bus requires a verified local operator or registered agent".into(),
                    });
                }
                headers
            }
        };
        self.request_json_with_headers(
            Method::POST,
            &format!("/api/v1/bus/{}", operation.token()),
            &[],
            Some(body),
            &headers,
            true,
        )
        .await
    }

    /// Resolve one name through the Gateway, as the calling agent or the verified local operator.
    pub(crate) async fn resolve_name(
        &self,
        auth: &GatewayLocalAuth,
        name: &str,
        kind: Option<NameKind>,
    ) -> Result<NameResolution, ContractError> {
        // The Gateway refuses mixed credentials: an agent uses local IPC, a person the operator proof.
        let headers = match auth {
            GatewayLocalAuth::Agent { .. } => self.local_auth_headers(auth).await?,
            GatewayLocalAuth::LocalOperator => self
                .local_admin_headers()
                .await
                .map_err(GatewayHttpError::into_contract_error)?,
        };
        let suppress_bearer = !headers.is_empty();
        let mut query = vec![("name", name.to_string())];
        push_opt(&mut query, "kind", kind.map(|kind| kind.token().to_string()));
        self.request_json_with_headers(
            Method::GET,
            "/api/v1/identities/resolve",
            &query,
            None,
            &headers,
            suppress_bearer,
        )
        .await
    }

    /// Send to an exact ID. The Gateway translates it once, without any name lookup.
    pub(crate) async fn send_to_id(
        &self,
        auth: &GatewayLocalAuth,
        kind: NameKind,
        id: &str,
        node: Option<&str>,
        body: &str,
        idempotency_key: Option<&str>,
    ) -> Result<Ack, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        let mut to = serde_json::json!({ "verb": "route", "kind": kind, "id": id });
        if let Some(node) = node {
            to["nodeId"] = node.into();
        }
        let mut request = serde_json::json!({ "to": to, "body": body });
        if let Some(key) = idempotency_key {
            request["idempotencyKey"] = key.into();
        }
        self.request_json_with_headers(
            Method::POST,
            "/api/v1/messages",
            &[],
            Some(&request),
            &headers,
            true,
        )
        .await
    }

    pub(crate) async fn send_message(
        &self,
        req: &SendRequest,
        idempotency_key: Option<&str>,
        auth: &GatewayLocalAuth,
    ) -> Result<Ack, ContractError> {
        self.send_message_with_expected_thread_id(req, None, &[], idempotency_key, auth)
            .await
    }

    pub(crate) async fn send_message_with_expected_thread_id(
        &self,
        req: &SendRequest,
        expected_thread_id: Option<&str>,
        answers: &[MessageId],
        idempotency_key: Option<&str>,
        auth: &GatewayLocalAuth,
    ) -> Result<Ack, ContractError> {
        let mut headers = self.local_auth_headers(auth).await?;
        let mut body = serde_json::to_value(req).map_err(|error| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("cannot encode send request: {error}"),
        })?;
        if let Some(thread_id) = expected_thread_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(obj) = body.as_object_mut() {
                obj.insert(
                    "expectedThreadId".to_string(),
                    serde_json::Value::String(thread_id.to_string()),
                );
            }
        }
        if !answers.is_empty() {
            body["answers"] = serde_json::json!(answers);
        }
        if let Some(proof) = self.origin_proof().await? {
            body["originProof"] = serde_json::json!(proof);
        }
        if let Some(key) = idempotency_key
            .or(req.idempotency_key.as_deref())
            .map(str::trim)
            .filter(|k| !k.is_empty())
        {
            headers.push((IDEMPOTENCY_KEY_HEADER, key.to_string()));
        }
        self.request_json_with_headers(
            Method::POST,
            "/api/v1/messages",
            &[],
            Some(&body),
            &headers,
            true,
        )
        .await
    }

    /// Nexus sees the Gateway as the sender of what goes through it. A program of a plugin gets
    /// this from Nexus to show where the message comes from; everybody else gets nothing.
    async fn origin_proof(&self) -> Result<Option<String>, ContractError> {
        let answer = crate::daemon::daemon_ipc::call_daemon_ipc(
            &self.nexus_home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: format!("origin-proof-{}", uuid::Uuid::new_v4()),
                caller: None,
                call: DaemonIpcCall::Query {
                    method: "local.send.originProof".into(),
                    params: serde_json::Value::Null,
                },
            },
            Duration::from_secs(2),
        )
        .await;
        let reason = match answer {
            Ok(DaemonIpcResponse {
                result: Some(result),
                ..
            }) => match result["originProof"].as_str() {
                Some(proof) => return Ok(Some(proof.to_string())),
                None => "it does not know this program as one of a plugin that runs".into(),
            },
            Ok(response) => response
                .error
                .map_or_else(|| "it gave no answer".into(), |error| error.message),
            Err(error) => error.to_string(),
        };
        // Nexus gives this name to every program it runs for a plugin. Sent without its origin, the
        // message would come back to the plugin that wrote it.
        if std::env::var_os("NEXUS_PLUGIN_ID").is_none() {
            return Ok(None);
        }
        Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!(
                "not sent: Nexus could not say which plugin the message comes from ({reason})"
            ),
        })
    }

    pub(crate) async fn remote_members(
        &self,
        include_offline: bool,
        auth: &GatewayLocalAuth,
    ) -> Result<Vec<MemberSummary>, ContractError> {
        let headers = self.local_auth_headers(auth).await?;
        let query = [(
            "includeOffline",
            if include_offline { "true" } else { "false" }.to_string(),
        )];
        let rows: Vec<GatewayMemberRow> = self
            .request_json_with_headers(Method::GET, "/api/v1/members", &query, None, &headers, true)
            .await?;
        Ok(rows
            .into_iter()
            .filter(|row| row.remote == Some(true))
            .map(|row| MemberSummary {
                agent_id: row
                    .agent_id
                    .map(|id| id.trim().to_string())
                    .filter(|id| !id.is_empty())
                    .map(AgentId),
                name: Some(row.name),
                session_id: SessionId(row.session_id),
                agent: row.agent,
                locality: Locality::Trusted,
                access: Some("peer".to_string()),
                role: None,
                presence: nexus_common::presence::presence_from_token(row.presence.as_deref()),
                current_work: row.current_work,
                lifecycle_state: None,
                dead_reason: None,
                subagents: Vec::new(),
                turn_active: None,
                background_tasks: None,
            })
            .collect())
    }

    /// Resolve the per-boot local operator secret when `NEXUS_REST_TOKEN` is unset and the current
    /// Resolve the ephemeral local operator token for eligible non-agent callers,
    /// returning an explicit error when the daemon IPC lookup fails or times out
    /// (instead of silently falling back to an unauthenticated request).
    async fn resolve_local_operator_token_result(&self) -> Result<Option<String>, String> {
        if self.bearer_token.is_some() {
            return Ok(None);
        }
        #[cfg(test)]
        let probe_ref: &dyn crate::operator_provenance::ProcessProvenanceProbe =
            match self.operator_probe.as_deref() {
                Some(probe) => probe,
                None => &crate::operator_provenance::OsProcessProvenanceProbe,
            };
        #[cfg(not(test))]
        let probe_ref: &dyn crate::operator_provenance::ProcessProvenanceProbe =
            &crate::operator_provenance::OsProcessProvenanceProbe;
        if crate::operator_provenance::verify_operator_provenance_with_probe(
            &crate::operator_provenance::PeerProvenance::CurrentProcess,
            probe_ref,
        )
        .is_err()
        {
            return Ok(None);
        }
        if !matches!(
            crate::cli::ambient::identity_from_env_result_with_probe(probe_ref),
            Ok(None)
        ) {
            return Ok(None);
        }
        if let Some(secret) = nexus_common::read_session_operator_secret(&self.nexus_home) {
            return Ok(Some(secret));
        }
        let response = crate::daemon::daemon_ipc::call_daemon_ipc(
            &self.nexus_home,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: String::new(),
                request_id: format!("op-token-{}", uuid::Uuid::new_v4()),
                caller: Some(crate::local_operator::local_operator_ipc_caller("default")),
                call: DaemonIpcCall::Query {
                    method: "local.operator.token".into(),
                    params: serde_json::Value::Null,
                },
            },
            Duration::from_secs(10),
        )
        .await
        .map_err(|err| format!("daemon IPC error requesting local operator token: {err}"))?;
        if let Some(err) = response.error {
            // An explicit authorization refusal stays fail-closed as "no operator token".
            if err.code == codes::UNAUTHORIZED || err.code == codes::FORBIDDEN {
                return Ok(None);
            }
            return Err(format!("daemon refused local operator token lookup: {}", err.message));
        }
        Ok(response
            .result
            .and_then(|res| res.get("token").cloned())
            .and_then(|val| val.as_str().map(ToString::to_string))
            .map(|token| token.trim().to_string())
            .filter(|token| !token.is_empty()))
    }

    /// OS process is an eligible non-agent operator: first from Linux `@s` session keyring, then
    /// falling back to `"local.operator.token"` over `daemon-ipc.sock`.
    pub async fn resolve_local_operator_token(&self) -> Option<String> {
        self.resolve_local_operator_token_result()
            .await
            .ok()
            .flatten()
    }

    async fn local_admin_headers(&self) -> Result<Vec<(&'static str, String)>, GatewayHttpError> {
        if ensure_loopback_for_local_auth(&self.base_url).is_err() {
            return Ok(Vec::new());
        }
        match self.resolve_local_operator_token_result().await {
            Ok(Some(token)) => Ok(vec![(LOCAL_OPERATOR_TOKEN_HEADER, token)]),
            Ok(None) => Ok(Vec::new()),
            Err(err) => Err(GatewayHttpError {
                status: None,
                code: Some("local_operator_token_timeout".into()),
                message: format!(
                    "Could not get local operator authorization from the daemon ({err}). The daemon may be busy; please retry."
                ),
                body: None,
            }),
        }
    }

    async fn request_local_admin_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
        suppress_bearer: bool,
    ) -> Result<T, GatewayHttpError> {
        let headers = self.local_admin_headers().await?;
        self.request_json_detailed(method, path, &[], body, &headers, suppress_bearer)
            .await
    }

    fn require_local_bus_token(&self) -> Result<&str, ContractError> {
        self.local_bus_token.as_deref().ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "Gateway discovery is missing localBusToken; refusing local IPC auth".into(),
        })
    }

    async fn local_auth_headers(
        &self,
        auth: &GatewayLocalAuth,
    ) -> Result<Vec<(&'static str, String)>, ContractError> {
        ensure_loopback_for_local_auth(&self.base_url)?;
        Ok(match auth {
            GatewayLocalAuth::Agent { client_key } => {
                let bus_token = self.require_local_bus_token()?;
                vec![
                    (LOCAL_IPC_TOKEN_HEADER, bus_token.to_string()),
                    (LOCAL_CLIENT_KEY_HEADER, client_key.clone()),
                ]
            }
            GatewayLocalAuth::LocalOperator => {
                // Gateway refuses combining x-nexus-operator-token with x-nexus-local-ipc-token;
                // send only one local credential.
                if let Some(op_token) = self.resolve_local_operator_token().await {
                    vec![(LOCAL_OPERATOR_TOKEN_HEADER, op_token)]
                } else {
                    let bus_token = self.require_local_bus_token()?;
                    vec![(LOCAL_IPC_TOKEN_HEADER, bus_token.to_string())]
                }
            }
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, ContractError> {
        self.request_json(Method::GET, path, query, None).await
    }

    async fn request_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&serde_json::Value>,
    ) -> Result<T, ContractError> {
        self.request_json_with_headers(method, path, query, body, &[], false)
            .await
    }

    async fn request_json_with_headers<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&serde_json::Value>,
        extra_headers: &[(&str, String)],
        suppress_bearer: bool,
    ) -> Result<T, ContractError> {
        self.request_json_detailed(method, path, query, body, extra_headers, suppress_bearer)
            .await
            .map_err(GatewayHttpError::into_contract_error)
    }

    async fn request_json_detailed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&serde_json::Value>,
        extra_headers: &[(&str, String)],
        suppress_bearer: bool,
    ) -> Result<T, GatewayHttpError> {
        let suffix = if query.is_empty() {
            String::new()
        } else {
            format!(
                "?{}",
                query
                    .iter()
                    .map(|(key, value)| format!(
                        "{}={}",
                        encode_component(key),
                        encode_component(value)
                    ))
                    .collect::<Vec<_>>()
                    .join("&")
            )
        };
        let uri = format!("{}{}{}", self.base_url, path, suffix);
        let mut builder = Request::builder()
            .method(method)
            .uri(&uri)
            .header(ACCEPT, "application/json");
        if body.is_some() {
            builder = builder.header(CONTENT_TYPE, "application/json");
        }
        if !suppress_bearer {
            if let Some(token) = &self.bearer_token {
                builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
            }
        }
        for (name, value) in extra_headers {
            builder = builder.header(*name, value.as_str());
        }
        let bytes = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|error| GatewayHttpError {
                status: None,
                code: None,
                message: unavailable(&format!("cannot encode request: {error}")).message,
                body: None,
            })?
            .unwrap_or_default();
        let request = builder
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|error| GatewayHttpError {
                status: None,
                code: None,
                message: unavailable(&format!("invalid request: {error}")).message,
                body: None,
            })?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|error| GatewayHttpError {
                status: None,
                code: Some("connection_failed".into()),
                message: unavailable(&format!("request failed: {error}")).message,
                body: None,
            })?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|error| GatewayHttpError {
                status: Some(status),
                code: None,
                message: unavailable(&format!("response failed: {error}")).message,
                body: None,
            })?
            .to_bytes();
        if !status.is_success() {
            let parsed_body = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
            let envelope = serde_json::from_slice::<GatewayErrorEnvelope>(&bytes).ok();
            let code = envelope.as_ref().and_then(|e| e.error.code.clone());
            let message = envelope
                .map(|e| e.error.message)
                .unwrap_or_else(|| format!("Gateway returned HTTP {status}"));
            return Err(GatewayHttpError {
                status: Some(status),
                code,
                message,
                body: parsed_body,
            });
        }
        serde_json::from_slice(&bytes).map_err(|error| GatewayHttpError {
            status: Some(status),
            code: None,
            message: format!("Gateway returned an invalid response: {error}"),
            body: None,
        })
    }
}

fn ensure_loopback_for_local_auth(base_url: &str) -> Result<(), ContractError> {
    let uri: hyper::Uri = base_url.parse().map_err(|_| ContractError {
        code: codes::UNAUTHORIZED,
        message: "refusing to send local IPC credentials to malformed Gateway URL".into(),
    })?;
    if uri.scheme_str() != Some("http") {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "refusing to send local IPC credentials over non-http Gateway URL".into(),
        });
    }
    let Some(authority) = uri.authority() else {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "refusing to send local IPC credentials to Gateway URL without host".into(),
        });
    };
    if authority.as_str().contains('@') {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "refusing to send local IPC credentials to Gateway URL with userinfo".into(),
        });
    }
    let host = authority.host().to_ascii_lowercase();
    if matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]") {
        return Ok(());
    }
    Err(ContractError {
        code: codes::UNAUTHORIZED,
        message: format!(
            "refusing to send local IPC credentials to non-loopback Gateway host '{host}'"
        ),
    })
}

fn push_opt(query: &mut Vec<(&'static str, String)>, key: &'static str, value: Option<String>) {
    if let Some(value) = value {
        query.push((key, value));
    }
}

fn unavailable(detail: &str) -> ContractError {
    ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("Gateway unavailable: {detail}; start it with `nexus gateway start`"),
    }
}

pub(crate) fn encode_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn search_query(request: SearchRequest) -> Vec<(&'static str, String)> {
    let mut query = vec![
        ("q", request.query),
        (
            "mode",
            match request.mode {
                SearchMode::Fts => "fts",
                SearchMode::Semantic => "semantic",
                SearchMode::Hybrid => "hybrid",
            }
            .to_string(),
        ),
    ];
    push_opt(&mut query, "limit", request.limit.map(|value| value.to_string()));
    push_opt(&mut query, "thread", request.thread);
    push_opt(&mut query, "with", request.with);
    push_opt(&mut query, "since", request.since.map(|value| value.to_string()));
    query
}

fn search_response(hits: Vec<GatewaySearchHit>) -> SearchResponse {
    SearchResponse {
        hits: hits
            .into_iter()
            .map(|hit| SearchHit {
                message_id: nexus_contracts::MessageId(hit.message_id),
                from: hit.from,
                when: hit.when,
                snippet: hit.snippet,
                score: hit.score,
            })
            .collect(),
    }
}

fn history_query(request: HistoryRequest) -> Vec<(&'static str, String)> {
    let mut query = Vec::new();
    push_opt(&mut query, "thread", request.thread);
    push_opt(&mut query, "with", request.with);
    push_opt(&mut query, "topic", request.topic);
    push_opt(&mut query, "limit", request.limit.map(|value| value.to_string()));
    push_opt(&mut query, "before", request.before.map(|value| value.to_string()));
    query
}

fn history_response(entries: Vec<GatewayHistoryEntry>) -> HistoryResponse {
    HistoryResponse {
        entries: entries
            .into_iter()
            .map(|entry| HistoryEntry {
                from: entry.from,
                when: entry.when,
                summary: entry.summary,
                body: entry.body,
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        extract::State,
        http::{HeaderMap, Method as AxumMethod},
        routing::any,
        Json, Router,
    };
    use serde_json::json;

    use super::*;
    use crate::cli::ambient::with_test_env_vars;
    use crate::daemon::{daemon_ipc, AppState};
    use crate::operator_provenance::{ProcessProvenanceProbe, ProcessSnapshot};
    use nexus_common::Config;
    use nexus_store::Store;

    struct CleanTerminalProbe {
        uid: u32,
    }

    impl ProcessProvenanceProbe for CleanTerminalProbe {
        fn current_euid(&self) -> Option<u32> {
            Some(self.uid)
        }

        fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
            Ok(ProcessSnapshot {
                pid,
                ppid: (pid != 1).then_some(1),
                comm: Some(if pid == 1 { "systemd" } else { "nexus" }.into()),
                cmdline: vec![if pid == 1 { "/sbin/init" } else { "nexus" }.into()],
                cgroup_text: Some(
                    "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-gnome-kitty-1.scope\n"
                        .into(),
                ),
            })
        }
    }

    #[derive(Clone, Default)]
    struct RecordedRequests {
        entries: Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>,
    }

    async fn record_handler(
        State(recorded): State<RecordedRequests>,
        method: AxumMethod,
        headers: HeaderMap,
    ) -> Json<serde_json::Value> {
        let op = headers
            .get(LOCAL_OPERATOR_TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        let ipc = headers
            .get(LOCAL_IPC_TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string);
        recorded
            .entries
            .lock()
            .unwrap()
            .push((method.to_string(), op, ipc));
        Json(json!([]))
    }

    fn test_euid() -> u32 {
        #[cfg(unix)]
        {
            unsafe { libc::geteuid() }
        }
        #[cfg(not(unix))]
        {
            1000
        }
    }

    #[tokio::test]
    async fn local_admin_methods_and_local_operator_auth_attach_operator_token() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let home = tempfile::tempdir().unwrap();
        let probe = Arc::new(CleanTerminalProbe {
            uid: test_euid(),
        });
        let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
            state,
            "boot-gw-client-unit".into(),
            home.path(),
            probe,
        )
        .unwrap();

        let recorded = RecordedRequests::default();
        let app = Router::new()
            .route("/api/v1/links", any(record_handler))
            .route("/api/v1/devices", any(record_handler))
            .route("/api/v1/hooks", any(record_handler))
            .route("/api/v1/admin/transport/secrets", any(record_handler))
            .route("/api/v1/admin/transport/secrets/:key", any(record_handler))
            .route("/api/v1/members", any(record_handler))
            .route("/api/v1/bus/send", any(record_handler))
            .with_state(recorded.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        std::fs::write(
            home.path().join("gateway.json"),
            serde_json::to_vec(&json!({
                "pid": std::process::id(),
                "url": format!("http://{addr}"),
                "localBusToken": "bus-tok-unit"
            }))
            .unwrap(),
        )
        .unwrap();

        let home_path = home.path().to_path_buf();
        let probe_for_client: Arc<dyn crate::operator_provenance::ProcessProvenanceProbe> =
            Arc::new(CleanTerminalProbe {
                uid: test_euid(),
            });
        let resolved_token = tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[
                    ("NEXUS_REST_TOKEN", None),
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("NEXUS_SESSION_ID", None),
                    ("NEXUS_AGENT", None),
                    ("NEXUS_MCP_TOKEN", None),
                    ("CLAUDECODE", None),
                    ("CODEX_THREAD_ID", None),
                    ("OPENCODE_SESSION_ID", None),
                    ("ANTIGRAVITY_AGENT", None),
                    ("GEMINI_CLI_SESSION_ID", None),
                    ("HERMES_SESSION_ID", None),
                ],
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let client = GatewayReadClient::discover_loopback(&home_path)
                            .unwrap()
                            .with_operator_provenance_probe(probe_for_client);
                        let tok = client
                            .resolve_local_operator_token()
                            .await
                            .expect("eligible operator resolves token");
                        assert!(tok.starts_with("nx_op_"));

                        let _ = client.get_link_json("/api/v1/links").await.unwrap();
                        let _ = client
                            .post_link_json("/api/v1/links", &json!({}))
                            .await
                            .unwrap();
                        let _ = client.delete_link_json("/api/v1/links").await.unwrap();
                        let _ = client.get_local_admin_json("/api/v1/devices").await.unwrap();
                        let _ = client
                            .post_local_admin_json("/api/v1/devices", &json!({}))
                            .await
                            .unwrap();
                        let _ = client
                            .put_local_admin_json("/api/v1/devices", &json!({}))
                            .await
                            .unwrap();
                        let _ = client.get_json("/api/v1/hooks").await.unwrap();
                        let _ = client
                            .post_json("/api/v1/admin/transport/secrets", &json!({}))
                            .await
                            .unwrap();
                        let _ = client
                            .delete_json("/api/v1/admin/transport/secrets/k1")
                            .await
                            .unwrap();
                        let _ = client
                            .remote_members(false, &GatewayLocalAuth::LocalOperator)
                            .await
                            .unwrap();
                        client
                            .bus(
                                crate::cli::commands::bus::Operation::Send,
                                &json!({"to":"worker","payload":"aGk="}),
                                &GatewayLocalAuth::LocalOperator,
                            )
                            .await
                            .unwrap();
                        tok
                    })
                },
            )
        })
        .await
        .unwrap();

        let entries = recorded.entries.lock().unwrap();
        assert_eq!(entries.len(), 11);
        for (method, op_tok, ipc_tok) in entries.iter() {
            assert_eq!(
                op_tok.as_deref(),
                Some(resolved_token.as_str()),
                "method {method} must attach x-nexus-operator-token"
            );
            assert!(
                ipc_tok.is_none(),
                "method {method} must not combine x-nexus-operator-token with x-nexus-local-ipc-token"
            );
        }

        server.abort();
        ipc.shutdown().await;
    }

    #[tokio::test]
    async fn local_operator_send_uses_single_credential_and_falls_back_to_ipc_when_unavailable() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let home = tempfile::tempdir().unwrap();
        let probe = Arc::new(CleanTerminalProbe {
            uid: test_euid(),
        });
        let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
            state,
            "boot-gw-post-unit".into(),
            home.path(),
            probe,
        )
        .unwrap();

        let recorded = RecordedRequests::default();
        let app = Router::new()
            .route(
                "/api/v1/messages",
                axum::routing::post({
                    let recorded = recorded.clone();
                    move |headers: HeaderMap| async move {
                        let op = headers
                            .get(LOCAL_OPERATOR_TOKEN_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .map(ToString::to_string);
                        let ipc = headers
                            .get(LOCAL_IPC_TOKEN_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .map(ToString::to_string);
                        recorded
                            .entries
                            .lock()
                            .unwrap()
                            .push(("POST".into(), op, ipc));
                        Json(json!({ "messageId": "m_unit_1" }))
                    }
                }),
            )
            .with_state(recorded.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        std::fs::write(
            home.path().join("gateway.json"),
            serde_json::to_vec(&json!({
                "pid": std::process::id(),
                "url": format!("http://{addr}"),
                "localBusToken": "bus-tok-unit"
            }))
            .unwrap(),
        )
        .unwrap();

        let req = SendRequest {
            to: nexus_contracts::SendTarget::Post {
                thread: "general".into(),
            },
            summary: None,
            body: "hello".into(),
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        };

        let home_for_op = home.path().to_path_buf();
        let req_for_op = req.clone();
        let probe_for_op: Arc<dyn crate::operator_provenance::ProcessProvenanceProbe> =
            Arc::new(CleanTerminalProbe {
                uid: test_euid(),
            });
        let op_tok = tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[
                    ("NEXUS_REST_TOKEN", None),
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("NEXUS_SESSION_ID", None),
                    ("NEXUS_AGENT", None),
                    ("NEXUS_MCP_TOKEN", None),
                    ("CLAUDECODE", None),
                    ("CODEX_THREAD_ID", None),
                    ("OPENCODE_SESSION_ID", None),
                    ("ANTIGRAVITY_AGENT", None),
                    ("GEMINI_CLI_SESSION_ID", None),
                    ("HERMES_SESSION_ID", None),
                ],
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let client = GatewayReadClient::discover_loopback(&home_for_op)
                            .unwrap()
                            .with_operator_provenance_probe(probe_for_op);
                        let tok = client.resolve_local_operator_token().await.unwrap();
                        client
                            .send_message(&req_for_op, None, &GatewayLocalAuth::LocalOperator)
                            .await
                            .unwrap();
                        tok
                    })
                },
            )
        })
        .await
        .unwrap();

        ipc.shutdown().await;

        let home_for_fallback = home.path().to_path_buf();
        tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[("NEXUS_REST_TOKEN", None), ("NEXUS_CLIENT_KEY", None)],
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let client =
                            GatewayReadClient::discover_loopback(&home_for_fallback).unwrap();
                        client
                            .send_message(&req, None, &GatewayLocalAuth::LocalOperator)
                            .await
                            .unwrap();
                    })
                },
            )
        })
        .await
        .unwrap();

        let entries = recorded.entries.lock().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].1.as_deref(), Some(op_tok.as_str()));
        assert!(entries[0].2.is_none(), "must not send local-ipc with operator token");
        assert!(entries[1].1.is_none());
        assert_eq!(entries[1].2.as_deref(), Some("bus-tok-unit"));

        server.abort();
    }

    #[tokio::test]
    async fn local_admin_headers_reports_daemon_ipc_failure_instead_of_sending_unauthenticated() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("gateway.json"),
            serde_json::to_vec(&json!({
                "pid": std::process::id(),
                "url": "http://127.0.0.1:49999",
                "localBusToken": "bus-tok-unit"
            }))
            .unwrap(),
        )
        .unwrap();
        let probe: Arc<dyn crate::operator_provenance::ProcessProvenanceProbe> =
            Arc::new(CleanTerminalProbe {
                #[cfg(unix)]
                uid: unsafe { libc::geteuid() },
                #[cfg(not(unix))]
                uid: 0,
            });
        let home_path = home.path().to_path_buf();
        let err = tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[
                    ("NEXUS_REST_TOKEN", None),
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("NEXUS_SESSION_ID", None),
                    ("NEXUS_AGENT", None),
                    ("NEXUS_MCP_TOKEN", None),
                    ("CLAUDECODE", None),
                    ("CODEX_THREAD_ID", None),
                    ("OPENCODE_SESSION_ID", None),
                    ("ANTIGRAVITY_AGENT", None),
                    ("GEMINI_CLI_SESSION_ID", None),
                    ("HERMES_SESSION_ID", None),
                ],
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let client = GatewayReadClient::discover_loopback(&home_path)
                            .unwrap()
                            .with_operator_provenance_probe(probe);
                        client.local_admin_headers().await.unwrap_err()
                    })
                },
            )
        })
        .await
        .unwrap();
        assert_eq!(err.code.as_deref(), Some("local_operator_token_timeout"));
        assert!(!err.is_connection_error());
    }

    #[tokio::test]
    async fn shared_thread_peer_lookup_returns_approved_peers_and_times_out_when_gateway_stalls() {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state = AppState::wire(store, &Config::default());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let home = tempfile::tempdir().unwrap();
        let probe = Arc::new(CleanTerminalProbe {
            uid: test_euid(),
        });
        let ipc = daemon_ipc::spawn_daemon_ipc_with_provenance_probe(
            state,
            "boot-shared-notice-unit".into(),
            home.path(),
            probe.clone(),
        )
        .unwrap();

        let stall = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let app = Router::new()
            .route(
                "/api/v1/links",
                axum::routing::get({
                    let stall = stall.clone();
                    move || async move {
                        if stall.load(std::sync::atomic::Ordering::SeqCst) {
                            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        }
                        axum::Json(json!({
                            "links": [
                                {"node": "desk", "approvalState": "approved"},
                                {"node": "pending-box", "approvalState": "pending"}
                            ]
                        }))
                    }
                }),
            )
            .route(
                "/api/v1/links/desk/threads",
                axum::routing::get(|| async {
                    axum::Json(json!({
                        "node": "desk",
                        "threads": [{"threadName": "shared-room"}]
                    }))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        std::fs::write(
            home.path().join("gateway.json"),
            serde_json::to_vec(&json!({
                "pid": std::process::id(),
                "url": format!("http://{addr}"),
                "localBusToken": "bus-tok-unit"
            }))
            .unwrap(),
        )
        .unwrap();

        let home_path = home.path().to_path_buf();
        let (peers, stalled_peers, stalled_elapsed) = tokio::task::spawn_blocking(move || {
            with_test_env_vars(
                &[
                    ("NEXUS_REST_TOKEN", None),
                    ("NEXUS_NAME", None),
                    ("NEXUS_AGENT_ID", None),
                    ("NEXUS_CLIENT_KEY", None),
                    ("NEXUS_SESSION_ID", None),
                    ("NEXUS_AGENT", None),
                    ("NEXUS_MCP_TOKEN", None),
                    ("CLAUDECODE", None),
                    ("CODEX_THREAD_ID", None),
                    ("OPENCODE_SESSION_ID", None),
                    ("ANTIGRAVITY_AGENT", None),
                    ("GEMINI_CLI_SESSION_ID", None),
                    ("HERMES_SESSION_ID", None),
                ],
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async move {
                        let client = GatewayReadClient::discover_loopback(&home_path)
                            .unwrap()
                            .with_operator_provenance_probe(probe);
                        let peers = crate::cli::store_client::shared_thread_peers_for_gateway_with_deadline(
                            &client,
                            "shared-room",
                            std::time::Duration::from_millis(500),
                        )
                        .await;
                        stall.store(true, std::sync::atomic::Ordering::SeqCst);
                        let start = std::time::Instant::now();
                        let stalled_peers = crate::cli::store_client::shared_thread_peers_for_gateway_with_deadline(
                            &client,
                            "shared-room",
                            std::time::Duration::from_millis(250),
                        )
                        .await;
                        (peers, stalled_peers, start.elapsed())
                    })
                },
            )
        })
        .await
        .unwrap();

        assert_eq!(peers, vec!["desk".to_string()]);
        assert!(stalled_peers.is_empty());
        assert!(
            stalled_elapsed < std::time::Duration::from_secs(1),
            "stalled gateway lookup must abort within deadline, took {stalled_elapsed:?}"
        );

        server.abort();
        ipc.shutdown().await;
    }
}
