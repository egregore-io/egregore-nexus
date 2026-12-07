use std::path::Path;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus_contracts::{
    codes, Ack, AgentId, ContractError, HistoryEntry, HistoryRequest, HistoryResponse, Locality,
    MemberSummary, Message, SearchHit, SearchMode, SearchRequest, SearchResponse, SendRequest,
    SessionId,
};
use serde::de::DeserializeOwned;
use serde::Deserialize;

const LOCAL_IPC_TOKEN_HEADER: &str = "x-nexus-local-ipc-token";
const LOCAL_CLIENT_KEY_HEADER: &str = "x-nexus-client-key";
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
pub(crate) struct GatewayReadClient {
    base_url: String,
    local_bus_token: Option<String>,
    bearer_token: Option<String>,
    client: Client<HttpConnector, Full<Bytes>>,
}

impl GatewayReadClient {
    pub(crate) fn discover_if_present(home: &Path) -> Result<Option<Self>, ContractError> {
        let path = home.join("gateway.json");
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
        let path = home.join("gateway.json");
        let raw = std::fs::read_to_string(&path)
            .map_err(|error| unavailable(&format!("cannot read {}: {error}", path.display())))?;
        let discovery: GatewayDiscovery = serde_json::from_str(&raw)
            .map_err(|error| unavailable(&format!("invalid {}: {error}", path.display())))?;
        if !discovery.url.starts_with("http://") {
            return Err(unavailable("discovery URL must use local http"));
        }
        Ok(Self {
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
        })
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
        let headers = self.local_auth_headers(auth)?;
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
        let headers = self.local_auth_headers(auth)?;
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
        let headers = self.local_auth_headers(auth)?;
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
        let headers = self.local_auth_headers(auth)?;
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
        self.get(path, &[]).await
    }

    pub(crate) async fn post_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, ContractError> {
        self.request_json(Method::POST, path, &[], Some(body)).await
    }

    pub(crate) async fn delete_json(&self, path: &str) -> Result<serde_json::Value, ContractError> {
        self.request_json(Method::DELETE, path, &[], None).await
    }

    pub(crate) async fn get_link_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::GET, path, &[], None, &[], true)
            .await
    }

    pub(crate) async fn post_link_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::POST, path, &[], Some(body), &[], true)
            .await
    }

    pub(crate) async fn delete_link_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::DELETE, path, &[], None, &[], true)
            .await
    }

    pub(crate) async fn get_local_admin_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::GET, path, &[], None, &[], true)
            .await
    }

    pub(crate) async fn post_local_admin_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::POST, path, &[], Some(body), &[], true)
            .await
    }

    pub(crate) async fn put_local_admin_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, GatewayHttpError> {
        self.request_json_detailed(Method::PUT, path, &[], Some(body), &[], true)
            .await
    }

    pub(crate) async fn send_message(
        &self,
        req: &SendRequest,
        idempotency_key: Option<&str>,
        auth: &GatewayLocalAuth,
    ) -> Result<Ack, ContractError> {
        self.send_message_with_expected_thread_id(req, None, idempotency_key, auth)
            .await
    }

    pub(crate) async fn send_message_with_expected_thread_id(
        &self,
        req: &SendRequest,
        expected_thread_id: Option<&str>,
        idempotency_key: Option<&str>,
        auth: &GatewayLocalAuth,
    ) -> Result<Ack, ContractError> {
        let mut headers = self.local_auth_headers(auth)?;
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

    pub(crate) async fn remote_members(
        &self,
        include_offline: bool,
        auth: &GatewayLocalAuth,
    ) -> Result<Vec<MemberSummary>, ContractError> {
        let headers = self.local_auth_headers(auth)?;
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
            })
            .collect())
    }

    fn local_auth_headers(
        &self,
        auth: &GatewayLocalAuth,
    ) -> Result<Vec<(&'static str, String)>, ContractError> {
        ensure_loopback_for_local_auth(&self.base_url)?;
        let bus_token = self
            .local_bus_token
            .as_deref()
            .ok_or_else(|| ContractError {
                code: codes::UNAUTHORIZED,
                message: "Gateway discovery is missing localBusToken; refusing local IPC auth"
                    .into(),
            })?;
        Ok(match auth {
            GatewayLocalAuth::Agent { client_key } => vec![
                (LOCAL_IPC_TOKEN_HEADER, bus_token.to_string()),
                (LOCAL_CLIENT_KEY_HEADER, client_key.clone()),
            ],
            GatewayLocalAuth::LocalOperator => {
                vec![(LOCAL_IPC_TOKEN_HEADER, bus_token.to_string())]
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
