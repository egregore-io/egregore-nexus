//! Generic dynamic MCP provider registry (`DynamicProvider` + control-plane schemas).
//!
//! Any authenticated local process (desktop app, IDE plugin host, project daemon, or CLI script)
//! can register a named tool catalog into `nexus-mcp-hub`, refresh its lease via heartbeat,
//! hot-swap its catalog, and serve tool invocations over either:
//! - **`pull`** (default for desktop/client apps): portless long-poll queue
//!   (`POST /providers/:id/invocations/poll` + `POST /providers/:id/invocations/:req_id/result`)
//! - **`http_callback`**: strictly loopback-only (`http://127.0.0.1:<port>/...`,
//!   `http://localhost:<port>/...`, or `http://[::1]:<port>/...`) HTTP POST callback with bounded
//!   whole-operation deadline and streaming 2 MiB response cap.
//!
//! Strictly client-agnostic: zero product-specific client names, structs, or host assumptions.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::body::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{header, Method, Request, StatusCode, Uri};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{oneshot, watch, Notify};
use tokio::time::Instant as TokioInstant;

use crate::types::{
    validate_provider_id, wire_tool_name, HubError, McpProvider, ProviderKind, ToolAnnotations,
    ToolCallOutcome, ToolCallRequest, ToolEffect, ToolSpec, VerifiedCaller,
    DEFAULT_TOOL_TIMEOUT_MS, MAX_TOOL_TIMEOUT_MS,
};

/// Default dynamic provider lease TTL in seconds.
pub const DEFAULT_LEASE_TTL_SEC: u64 = 30;
/// Minimum allowed lease TTL in seconds.
pub const MIN_LEASE_TTL_SEC: u64 = 1;
/// Maximum allowed lease TTL in seconds.
pub const MAX_LEASE_TTL_SEC: u64 = 300;
/// Maximum tools a single dynamic provider may publish.
pub const MAX_TOOLS_PER_PROVIDER: usize = 256;
/// Maximum serialized request or response body size for dynamic provider invocations (2 MiB).
pub const MAX_DYNAMIC_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Maximum queued pull invocations per dynamic provider before rejecting excess load.
pub const MAX_PENDING_PULL_INVOCATIONS: usize = 64;
/// Total admitted `pull` invocations per provider: queued plus polled-but-not-completed (T-896).
/// `MAX_PENDING_PULL_INVOCATIONS` bounds only the unpolled queue; this bounds the whole lifetime.
pub const MAX_IN_FLIGHT_PULL_INVOCATIONS: usize = 256;
/// Total serialized payload bytes of admitted `pull` invocations per provider (T-896).
pub const MAX_IN_FLIGHT_PULL_BYTES: usize = 8 * 1024 * 1024;
/// Default long-poll wait duration (ms) for `pull` providers.
pub const DEFAULT_POLL_WAIT_MS: u64 = 25_000;
/// Maximum long-poll wait duration (ms) for `pull` providers.
pub const MAX_POLL_WAIT_MS: u64 = 30_000;
/// How many superseded provider-token digests a live registration remembers for its provider
/// id, so a publisher still holding a replaced registration's token is told
/// `registration_replaced` instead of a bare `403`.
pub const MAX_SUPERSEDED_TOKENS: usize = 8;

/// Why a dynamic provider registration went offline. Recorded once, at the moment of the
/// online -> offline transition, and reported to the publisher as a stable error `code`
/// (see [`HubError::code`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationEnd {
    /// The lease lapsed before a heartbeat renewed it (`lease_expired`).
    LeaseExpired,
    /// A newer registration for the same provider id replaced this one (`registration_replaced`).
    Replaced,
    /// The provider was explicitly unregistered (`provider_offline`).
    Unregistered,
    /// The Hub shut the provider down (`provider_offline`).
    Shutdown,
}

impl RegistrationEnd {
    /// The publisher-facing error for a request that reaches a registration that ended this way.
    pub fn to_error(self, provider_id: &str) -> HubError {
        match self {
            RegistrationEnd::LeaseExpired => HubError::LeaseExpired(provider_id.to_string()),
            RegistrationEnd::Replaced => HubError::RegistrationReplaced(provider_id.to_string()),
            RegistrationEnd::Unregistered | RegistrationEnd::Shutdown => {
                HubError::ProviderOffline(provider_id.to_string())
            }
        }
    }
}

/// Invocation transport declared by a dynamic provider on registration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum DynamicInvokeTransport {
    /// Portless long-poll transport (`POST /providers/:id/invocations/poll` + `.../result`).
    Pull,
    /// Strictly loopback-only HTTP/1.1 POST callback (`127.0.0.1`, `localhost`, `[::1]`).
    HttpCallback {
        url: String,
        #[serde(default, rename = "bearerToken")]
        bearer_token: Option<String>,
    },
}

fn default_invoke_transport() -> DynamicInvokeTransport {
    DynamicInvokeTransport::Pull
}

/// Generic tool declaration submitted by a dynamic provider on register or catalog update.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicToolDecl {
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
    pub description: String,
    pub input_schema: Value,
    #[serde(default)]
    pub output_schema: Option<Value>,
    #[serde(default)]
    pub effect: ToolEffect,
    #[serde(default)]
    pub annotations: Option<ToolAnnotations>,
    #[serde(default)]
    pub resource_scope: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Request body for `POST /providers/register`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterDynamicProviderRequest {
    pub provider_id: String,
    pub display_name: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub lease_ttl_sec: Option<u64>,
    #[serde(default = "default_invoke_transport")]
    pub invoke: DynamicInvokeTransport,
    #[serde(default)]
    pub tools: Vec<DynamicToolDecl>,
    /// Admission guard (T-885). When `true`, the Hub admits this registration only if no live
    /// registration owns `providerId` (none, or the existing one's lease lapsed or it ended), and
    /// otherwise refuses atomically with `409 provider_owned`, so a publisher recovering from an
    /// expiry can never replace a successor it has not heard about. When `false` (default, and
    /// what older publishers send), re-registering replaces the existing registration as before.
    #[serde(default)]
    pub if_vacant: bool,
}

/// Response body for `POST /providers/register`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterDynamicProviderResponse {
    pub provider_id: String,
    pub registration_id: String,
    pub provider_token: String,
    pub lease_expires_at_ms: u64,
    pub tool_count: usize,
}

/// Request body for `PUT /providers/:provider_id/catalog`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateCatalogRequest {
    #[serde(default)]
    pub registration_id: Option<String>,
    pub tools: Vec<DynamicToolDecl>,
}

/// Request body for `POST /providers/:provider_id/heartbeat`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatRequest {
    #[serde(default)]
    pub registration_id: Option<String>,
    #[serde(default)]
    pub lease_ttl_sec: Option<u64>,
}

/// Response body for `POST /providers/:provider_id/heartbeat`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatResponse {
    pub provider_id: String,
    pub registration_id: String,
    pub lease_expires_at_ms: u64,
}

/// Optional query/body parameters for `POST /providers/:provider_id/invocations/poll`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollInvocationRequest {
    #[serde(default)]
    pub registration_id: Option<String>,
    #[serde(default)]
    pub wait_ms: Option<u64>,
}

/// Invocation envelope delivered to a dynamic provider (both `pull` and `http_callback`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicInvokePayload {
    pub request_id: String,
    pub provider_id: String,
    pub registration_id: String,
    pub tool_id: String,
    pub arguments: Value,
    pub caller: VerifiedCaller,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub timeout_ms: u64,
    pub deadline_at_ms: u64,
}

/// Structured error returned by a dynamic provider instead of a tool outcome.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicInvocationError {
    #[serde(default)]
    pub code: Option<String>,
    pub message: String,
}

/// Result body accepted by `POST /providers/:provider_id/invocations/:request_id/result`
/// and returned by `http_callback` endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitInvocationResultRequest {
    #[serde(default)]
    pub registration_id: Option<String>,
    #[serde(default)]
    pub content: Option<Vec<Value>>,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default)]
    pub structured_content: Option<Value>,
    #[serde(default)]
    pub error: Option<DynamicInvocationError>,
}

impl SubmitInvocationResultRequest {
    pub fn into_result(self, provider_id: &str) -> Result<ToolCallOutcome, HubError> {
        if let Some(err) = self.error {
            return Err(match err.code.as_deref() {
                Some("provider_offline") => HubError::ProviderOffline(provider_id.to_string()),
                Some("invalid_arguments") => HubError::InvalidArguments(err.message),
                Some("permission_denied") => HubError::PermissionDenied(err.message),
                Some("unknown_tool") => HubError::UnknownTool(err.message),
                _ => HubError::Upstream(err.message),
            });
        }
        if let Some(content) = self.content {
            return Ok(ToolCallOutcome {
                content,
                is_error: self.is_error,
                structured_content: self.structured_content,
            });
        }
        if let Some(sc) = self.structured_content {
            let text = serde_json::to_string_pretty(&sc).unwrap_or_else(|_| sc.to_string());
            return Ok(ToolCallOutcome {
                content: vec![serde_json::json!({ "type": "text", "text": text })],
                is_error: self.is_error,
                structured_content: Some(sc),
            });
        }
        Err(HubError::InvalidArguments(
            "invocation result must include 'content', 'structuredContent', or 'error'".into(),
        ))
    }
}

/// Strictly validate an `http_callback` URL to prevent SSRF:
/// - Scheme MUST be `http`
/// - Host MUST be exact loopback (`127.0.0.1`, `localhost`, or `[::1]`)
/// - Explicit numeric port `1..=65535` MUST be present
/// - Userinfo (`@`), fragments (`#`), backslashes, whitespace, and control chars are rejected.
pub fn validate_loopback_callback_url(raw: &str) -> Result<Uri, HubError> {
    if raw.is_empty()
        || !raw.starts_with("http://")
        || raw
            .bytes()
            .any(|b| matches!(b, b'#' | b'@' | b'\\') || b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err(HubError::InvalidArguments(format!(
            "invalid loopback callback URL '{raw}'"
        )));
    }
    let uri: Uri = raw.parse().map_err(|err| {
        HubError::InvalidArguments(format!("invalid loopback callback URL '{raw}': {err}"))
    })?;
    if uri.scheme_str() != Some("http") {
        return Err(HubError::InvalidArguments(
            "http_callback URL must use http:// scheme".into(),
        ));
    }
    let Some(authority) = uri.authority() else {
        return Err(HubError::InvalidArguments(
            "http_callback URL missing authority".into(),
        ));
    };
    if authority.as_str().contains('@') {
        return Err(HubError::InvalidArguments(
            "http_callback URL must not contain userinfo".into(),
        ));
    }
    match uri.host() {
        Some("127.0.0.1") | Some("localhost") | Some("[::1]") => {}
        _ => {
            return Err(HubError::InvalidArguments(format!(
                "http_callback URL must target loopback (127.0.0.1, localhost, or [::1]), got '{raw}'"
            )));
        }
    }
    match uri.port_u16() {
        Some(port) if port >= 1 => {}
        _ => {
            return Err(HubError::InvalidArguments(format!(
                "http_callback URL must include an explicit port (1..=65535), got '{raw}'"
            )));
        }
    }
    Ok(uri)
}

fn build_tool_specs(provider_id: &str, decls: Vec<DynamicToolDecl>) -> Result<Vec<ToolSpec>, HubError> {
    if decls.len() > MAX_TOOLS_PER_PROVIDER {
        return Err(HubError::InvalidArguments(format!(
            "provider '{provider_id}' declared {} tools (max {MAX_TOOLS_PER_PROVIDER})",
            decls.len()
        )));
    }
    let mut seen = HashSet::with_capacity(decls.len());
    let mut out = Vec::with_capacity(decls.len());
    for decl in decls {
        if !seen.insert(decl.id.clone()) {
            return Err(HubError::ToolNameCollision(format!(
                "duplicate tool id '{}' in provider '{provider_id}'",
                decl.id
            )));
        }
        if !decl.input_schema.is_object() {
            return Err(HubError::InvalidArguments(format!(
                "tool '{}' inputSchema must be a JSON object",
                decl.id
            )));
        }
        if let Some(ref os) = decl.output_schema {
            if !os.is_object() {
                return Err(HubError::InvalidArguments(format!(
                    "tool '{}' outputSchema must be a JSON object",
                    decl.id
                )));
            }
        }
        let wire_name = wire_tool_name(provider_id, &decl.id)?;
        let timeout_ms = decl
            .timeout_ms
            .unwrap_or(DEFAULT_TOOL_TIMEOUT_MS)
            .clamp(100, MAX_TOOL_TIMEOUT_MS);
        let resource_scope = decl
            .resource_scope
            .or_else(|| Some(format!("mcp:{provider_id}/invoke")));
        out.push(ToolSpec {
            id: decl.id,
            wire_name,
            provider_id: provider_id.to_string(),
            title: decl.title,
            description: decl.description,
            input_schema: decl.input_schema,
            output_schema: decl.output_schema,
            effect: decl.effect,
            annotations: decl.annotations,
            resource_scope,
            timeout_ms,
        });
    }
    Ok(out)
}

fn generate_provider_token() -> (String, [u8; 32]) {
    let mut raw = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw);
    let token = format!("nxprov_{}", hex::encode(raw));
    let digest = sha256_bytes(token.as_bytes());
    (token, digest)
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn clamp_lease_ttl(sec: Option<u64>) -> Duration {
    Duration::from_secs(
        sec.unwrap_or(DEFAULT_LEASE_TTL_SEC)
            .clamp(MIN_LEASE_TTL_SEC, MAX_LEASE_TTL_SEC),
    )
}

fn wall_expiry_ms(ttl: Duration) -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .saturating_add(ttl)
        .as_millis() as u64
}

struct PullInFlight {
    tx: oneshot::Sender<Result<ToolCallOutcome, HubError>>,
    bytes: usize,
}

struct PullQueue {
    queue: VecDeque<DynamicInvokePayload>,
    /// Every admitted invocation, queued or polled, until it completes, times out, is cancelled
    /// or the provider goes offline.
    in_flight: HashMap<String, PullInFlight>,
    /// Sum of `bytes` over `in_flight` (kept in step by `admit` / `take`).
    in_flight_bytes: usize,
}

impl PullQueue {
    /// Admit one invocation under the queue, count and byte budgets (T-896).
    fn admit(
        &mut self,
        provider_id: &str,
        payload: DynamicInvokePayload,
        bytes: usize,
        tx: oneshot::Sender<Result<ToolCallOutcome, HubError>>,
    ) -> Result<(), HubError> {
        if self.queue.len() >= MAX_PENDING_PULL_INVOCATIONS {
            return Err(HubError::Upstream(format!(
                "provider '{provider_id}' invocation queue is full"
            )));
        }
        if self.in_flight.len() >= MAX_IN_FLIGHT_PULL_INVOCATIONS
            || self.in_flight_bytes.saturating_add(bytes) > MAX_IN_FLIGHT_PULL_BYTES
        {
            return Err(HubError::Upstream(format!(
                "provider '{provider_id}' has too much work in flight"
            )));
        }
        self.in_flight_bytes += bytes;
        self.in_flight
            .insert(payload.request_id.clone(), PullInFlight { tx, bytes });
        self.queue.push_back(payload);
        Ok(())
    }

    /// Remove one admitted invocation, releasing its budget.
    fn take(
        &mut self,
        request_id: &str,
    ) -> Option<oneshot::Sender<Result<ToolCallOutcome, HubError>>> {
        let entry = self.in_flight.remove(request_id)?;
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(entry.bytes);
        Some(entry.tx)
    }
}

struct PullState {
    inner: StdMutex<PullQueue>,
    work_notify: Notify,
}

impl PullState {
    fn new() -> Self {
        Self {
            inner: StdMutex::new(PullQueue {
                queue: VecDeque::new(),
                in_flight: HashMap::new(),
                in_flight_bytes: 0,
            }),
            work_notify: Notify::new(),
        }
    }

    fn drain_offline(&self, provider_id: &str) {
        if let Ok(mut q) = self.inner.lock() {
            q.queue.clear();
            for (_, entry) in q.in_flight.drain() {
                let _ = entry
                    .tx
                    .send(Err(HubError::ProviderOffline(provider_id.to_string())));
            }
            q.in_flight_bytes = 0;
        }
        self.work_notify.notify_waiters();
    }

    fn pop_next_live(&self) -> Option<DynamicInvokePayload> {
        let mut q = self.inner.lock().ok()?;
        while let Some(item) = q.queue.pop_front() {
            if q.in_flight.contains_key(&item.request_id) {
                return Some(item);
            }
        }
        None
    }
}

/// Synchronous RAII guard removing a cancelled or timed-out `pull` invocation from both
/// `in_flight` and any unpolled `queue` entry.
struct PullPendingGuard {
    state: Arc<PullState>,
    request_id: String,
    armed: bool,
}

impl PullPendingGuard {
    fn new(state: Arc<PullState>, request_id: String) -> Self {
        Self {
            state,
            request_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PullPendingGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(mut q) = self.state.inner.lock() {
                q.take(&self.request_id);
                q.queue.retain(|item| item.request_id != self.request_id);
            }
        }
    }
}

enum DynamicTransportState {
    Pull(Arc<PullState>),
    HttpCallback {
        uri: Uri,
        bearer_token: Option<String>,
        client: Client<HttpConnector, Full<Bytes>>,
    },
}

struct LeaseState {
    expires_at: Instant,
    /// `Some` once the registration went offline, naming why. First transition wins.
    ended: Option<RegistrationEnd>,
}

/// Live dynamic provider registered into [`crate::McpHub`].
pub struct DynamicProvider {
    id: String,
    display_name: String,
    version: Option<String>,
    registration_id: String,
    token_hash: [u8; 32],
    tools: RwLock<Vec<ToolSpec>>,
    lease: StdMutex<LeaseState>,
    /// SHA-256 digests of provider tokens issued to earlier registrations of this provider id
    /// that this registration replaced (newest last, at most [`MAX_SUPERSEDED_TOKENS`]).
    superseded_tokens: StdMutex<VecDeque<[u8; 32]>>,
    shutdown_tx: watch::Sender<bool>,
    transport: DynamicTransportState,
}

impl DynamicProvider {
    /// Validate a registration request and create a fresh [`DynamicProvider`] alongside its
    /// one-time raw `provider_token` and response summary.
    pub fn from_registration(
        req: RegisterDynamicProviderRequest,
    ) -> Result<(Arc<Self>, RegisterDynamicProviderResponse), HubError> {
        validate_provider_id(&req.provider_id)?;
        let display_name = req.display_name.trim().to_string();
        if display_name.is_empty() || display_name.len() > 128 {
            return Err(HubError::InvalidArguments(
                "displayName must be 1..=128 non-empty characters".into(),
            ));
        }
        let specs = build_tool_specs(&req.provider_id, req.tools)?;
        let tool_count = specs.len();
        let transport = match req.invoke {
            DynamicInvokeTransport::Pull => DynamicTransportState::Pull(Arc::new(PullState::new())),
            DynamicInvokeTransport::HttpCallback { url, bearer_token } => {
                let uri = validate_loopback_callback_url(&url)?;
                if let Some(ref tok) = bearer_token {
                    if tok.is_empty() || tok.bytes().any(|b| b.is_ascii_control()) {
                        return Err(HubError::InvalidArguments(
                            "http_callback bearerToken must be non-empty without control characters"
                                .into(),
                        ));
                    }
                }
                let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
                DynamicTransportState::HttpCallback {
                    uri,
                    bearer_token,
                    client,
                }
            }
        };

        let ttl = clamp_lease_ttl(req.lease_ttl_sec);
        let expires_at = Instant::now() + ttl;
        let lease_expires_at_ms = wall_expiry_ms(ttl);
        let registration_id = format!("reg_{}", uuid::Uuid::new_v4().simple());
        let (provider_token, token_hash) = generate_provider_token();
        let (shutdown_tx, _) = watch::channel(false);

        let provider = Arc::new(Self {
            id: req.provider_id.clone(),
            display_name,
            version: req.version,
            registration_id: registration_id.clone(),
            token_hash,
            tools: RwLock::new(specs),
            lease: StdMutex::new(LeaseState {
                expires_at,
                ended: None,
            }),
            superseded_tokens: StdMutex::new(VecDeque::new()),
            shutdown_tx,
            transport,
        });

        let resp = RegisterDynamicProviderResponse {
            provider_id: req.provider_id,
            registration_id,
            provider_token,
            lease_expires_at_ms,
            tool_count,
        };
        Ok((provider, resp))
    }

    pub fn registration_id(&self) -> &str {
        &self.registration_id
    }

    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Constant-time verification of a bearer token against this registration's SHA-256 digest.
    pub fn verify_provider_token(&self, raw_token: &str) -> bool {
        let candidate = sha256_bytes(raw_token.as_bytes());
        bool::from(candidate.ct_eq(&self.token_hash))
    }

    /// Remember `prev`'s provider token (and the tokens `prev` itself superseded) as replaced by
    /// this registration. Called by the Hub while it swaps `prev` out for `self`.
    pub(crate) fn inherit_superseded(&self, prev: &DynamicProvider) {
        let mut inherited: VecDeque<[u8; 32]> = prev
            .superseded_tokens
            .lock()
            .map(|q| q.clone())
            .unwrap_or_default();
        inherited.push_back(prev.token_hash);
        while inherited.len() > MAX_SUPERSEDED_TOKENS {
            inherited.pop_front();
        }
        if let Ok(mut mine) = self.superseded_tokens.lock() {
            *mine = inherited;
        }
    }

    /// Constant-time check whether `raw_token` was issued to an earlier registration of this
    /// provider id that a newer registration (this one or one before it) replaced.
    pub fn is_superseded_token(&self, raw_token: &str) -> bool {
        let candidate = sha256_bytes(raw_token.as_bytes());
        let Ok(q) = self.superseded_tokens.lock() else {
            return false;
        };
        let mut hit = false;
        for digest in q.iter() {
            hit |= bool::from(candidate.ct_eq(digest));
        }
        hit
    }

    /// Why this registration went offline, if it has.
    pub fn end_reason(&self) -> Option<RegistrationEnd> {
        self.lease.lock().ok().and_then(|lease| lease.ended)
    }

    /// The publisher-facing error for a request that finds this registration offline: names the
    /// recorded cause, or `lease_expired` when the lease lapsed but the reaper has not yet run.
    pub fn offline_error(&self) -> HubError {
        let Ok(lease) = self.lease.lock() else {
            return HubError::ProviderOffline(self.id.clone());
        };
        match lease.ended {
            Some(end) => end.to_error(&self.id),
            None if Instant::now() >= lease.expires_at => HubError::LeaseExpired(self.id.clone()),
            None => HubError::ProviderOffline(self.id.clone()),
        }
    }

    pub fn check_registration_id(&self, expected: Option<&str>) -> Result<(), HubError> {
        if let Some(reg) = expected {
            if reg != self.registration_id {
                return Err(HubError::StaleRegistration(format!(
                    "expected registration '{}', got '{reg}'",
                    self.registration_id
                )));
            }
        }
        Ok(())
    }

    /// Atomically replace the provider's tool catalog (validates completely before swap).
    pub fn update_catalog(
        &self,
        registration_id: Option<&str>,
        decls: Vec<DynamicToolDecl>,
    ) -> Result<usize, HubError> {
        self.check_registration_id(registration_id)?;
        if !self.online() {
            return Err(self.offline_error());
        }
        let specs = build_tool_specs(&self.id, decls)?;
        let count = specs.len();
        *self.tools.write().expect("dynamic tools lock poisoned") = specs;
        Ok(count)
    }

    /// Atomically renew the provider's lease TTL. Fails (preventing zombie resurrection) if the
    /// lease already lapsed ([`HubError::LeaseExpired`]), a newer registration replaced this one
    /// ([`HubError::RegistrationReplaced`]), or it was unregistered or shut down
    /// ([`HubError::ProviderOffline`]).
    pub fn heartbeat(
        &self,
        registration_id: Option<&str>,
        lease_ttl_sec: Option<u64>,
    ) -> Result<HeartbeatResponse, HubError> {
        self.check_registration_id(registration_id)?;
        let ttl = clamp_lease_ttl(lease_ttl_sec);
        #[cfg(feature = "test-support")]
        test_support::before_heartbeat_lease_lock(&self.id);
        {
            let mut lease = self.lease.lock().expect("lease lock poisoned");
            // Sample the clock under the lease mutex: a heartbeat that waited for the lock must judge
            // expiry by the time it actually holds it, so a lapsed lease can never be renewed after
            // another party (e.g. an ifVacant admission) observed it expired.
            let now = Instant::now();
            if let Some(end) = lease.ended {
                return Err(end.to_error(&self.id));
            }
            if now >= lease.expires_at {
                return Err(HubError::LeaseExpired(self.id.clone()));
            }
            lease.expires_at = now + ttl;
        }
        Ok(HeartbeatResponse {
            provider_id: self.id.clone(),
            registration_id: self.registration_id.clone(),
            lease_expires_at_ms: wall_expiry_ms(ttl),
        })
    }

    /// Atomically claim this registration's provider id as vacant (T-885 ifVacant admission).
    ///
    /// Under the lease mutex: if the registration already ended, or its lease has lapsed (clock
    /// sampled under the mutex), it is vacant; a lapsed lease is retired right there with the
    /// first cause `LeaseExpired`, so no heartbeat can renew it afterwards. Returns `false` (and
    /// changes nothing) while the lease is live.
    pub fn retire_if_vacant(&self) -> bool {
        let Ok(mut lease) = self.lease.lock() else {
            return false;
        };
        if lease.ended.is_some() {
            return true;
        }
        if Instant::now() >= lease.expires_at {
            lease.ended = Some(RegistrationEnd::LeaseExpired);
            return true;
        }
        false
    }

    /// Transition this provider offline for `reason`, waking all waiting long-pollers and failing
    /// all in-flight/queued invocations cleanly with [`HubError::ProviderOffline`].
    /// The first recorded reason wins; later calls keep it.
    /// Returns `true` if this call performed the online -> offline transition.
    pub fn mark_offline(&self, reason: RegistrationEnd) -> bool {
        #[cfg(feature = "test-support")]
        if reason == RegistrationEnd::Unregistered {
            test_support::before_unregister_drain(&self.id);
        }
        let transitioned = {
            let mut lease = self.lease.lock().expect("lease lock poisoned");
            let was_offline = lease.ended.is_some();
            if !was_offline {
                lease.ended = Some(reason);
            }
            !was_offline
        };
        self.shutdown_tx.send_replace(true);
        if let DynamicTransportState::Pull(ref state) = self.transport {
            state.drain_offline(&self.id);
        }
        transitioned
    }

    /// Long-poll for the next queued invocation (`pull` transport only).
    /// Returns `Ok(Some(payload))` when work arrives, `Ok(None)` when `wait_ms` elapses idle, or
    /// the registration's [`Self::offline_error`] if it went offline while (or before) polling.
    pub async fn poll_next_invocation(
        &self,
        registration_id: Option<&str>,
        wait_ms: Option<u64>,
    ) -> Result<Option<DynamicInvokePayload>, HubError> {
        self.check_registration_id(registration_id)?;
        let DynamicTransportState::Pull(ref state) = self.transport else {
            return Err(HubError::InvalidArguments(format!(
                "provider '{}' does not use 'pull' transport",
                self.id
            )));
        };
        let bounded_wait = wait_ms
            .unwrap_or(DEFAULT_POLL_WAIT_MS)
            .min(MAX_POLL_WAIT_MS);
        let deadline = TokioInstant::now() + Duration::from_millis(bounded_wait);
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        loop {
            if !self.online() {
                return Err(self.offline_error());
            }
            let notified = state.work_notify.notified();
            tokio::pin!(notified);
            // Register waiter BEFORE inspecting the queue so a concurrent enqueue cannot be missed.
            notified.as_mut().enable();

            if let Some(payload) = state.pop_next_live() {
                return Ok(Some(payload));
            }
            if TokioInstant::now() >= deadline {
                return Ok(None);
            }
            tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|&s| s) => {
                    return Err(self.offline_error());
                }
                res = tokio::time::timeout_at(deadline, &mut notified) => {
                    if res.is_err() {
                        return Ok(None);
                    }
                }
            }
        }
    }

    /// Deliver the execution outcome for a previously polled `request_id` (`pull` transport).
    /// Returns `Ok(true)` if delivered to an active caller, or `Ok(false)` if unknown/expired.
    /// Complete one admitted `pull` invocation.
    ///
    /// Completion rule (T-896, explicit sweep grace): a result is accepted for as long as its
    /// invocation is still admitted, even if the lease's deadline has passed, until the online ->
    /// offline transition (reaper sweep, unregister, replacement or shutdown) drains every admitted
    /// invocation with `ProviderOffline`. After that the request id is unknown (`Ok(false)`). New
    /// invocations and polls, by contrast, check the exact lease deadline (`online()`).
    pub fn submit_invocation_result(
        &self,
        request_id: &str,
        result_req: SubmitInvocationResultRequest,
    ) -> Result<bool, HubError> {
        self.check_registration_id(result_req.registration_id.as_deref())?;
        let DynamicTransportState::Pull(ref state) = self.transport else {
            return Err(HubError::InvalidArguments(format!(
                "provider '{}' does not use 'pull' transport",
                self.id
            )));
        };
        let outcome = result_req.into_result(&self.id);
        let tx = state.inner.lock().ok().and_then(|mut q| q.take(request_id));
        match tx {
            Some(sender) => {
                let _ = sender.send(outcome);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn lookup_tool_timeout(&self, tool_id: &str) -> Result<u64, HubError> {
        let guard = self.tools.read().expect("dynamic tools lock poisoned");
        guard
            .iter()
            .find(|t| t.id == tool_id)
            .map(|t| t.timeout_ms)
            .ok_or_else(|| HubError::UnknownTool(format!("{}__{tool_id}", self.id)))
    }
}

#[async_trait]
impl McpProvider for DynamicProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        &self.display_name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::Dynamic
    }

    fn online(&self) -> bool {
        self.lease
            .lock()
            .map(|lease| lease.ended.is_none() && Instant::now() < lease.expires_at)
            .unwrap_or(false)
    }

    fn cached_tools(&self) -> Option<Vec<ToolSpec>> {
        if !self.online() {
            return Some(Vec::new());
        }
        Some(
            self.tools
                .read()
                .expect("dynamic tools lock poisoned")
                .clone(),
        )
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        if !self.online() {
            return Ok(Vec::new());
        }
        Ok(self
            .tools
            .read()
            .expect("dynamic tools lock poisoned")
            .clone())
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        if !self.online() {
            return Err(HubError::ProviderOffline(self.id.clone()));
        }
        let tool_default_timeout = self.lookup_tool_timeout(&req.tool_id)?;
        let effective_timeout = if req.timeout_ms > 0 {
            req.timeout_ms
        } else {
            tool_default_timeout
        }
        .clamp(100, MAX_TOOL_TIMEOUT_MS);
        let effective_dur = Duration::from_millis(effective_timeout);
        let deadline = TokioInstant::now() + effective_dur;
        let deadline_at_ms = wall_expiry_ms(effective_dur);

        let payload = DynamicInvokePayload {
            request_id: req.request_id.clone(),
            provider_id: self.id.clone(),
            registration_id: self.registration_id.clone(),
            tool_id: req.tool_id,
            arguments: req.arguments,
            caller: req.caller.redacted(),
            mcp_session_id: req.mcp_session_id,
            idempotency_key: req.idempotency_key,
            timeout_ms: effective_timeout,
            deadline_at_ms,
        };

        let body_bytes = serde_json::to_vec(&payload)
            .map_err(|err| HubError::Internal(format!("serialize dynamic invoke: {err}")))?;
        if body_bytes.len() > MAX_DYNAMIC_BODY_BYTES {
            return Err(HubError::InvalidArguments(format!(
                "invocation payload {} bytes exceeds {} byte limit",
                body_bytes.len(),
                MAX_DYNAMIC_BODY_BYTES
            )));
        }

        let mut shutdown_rx = self.shutdown_tx.subscribe();
        match &self.transport {
            DynamicTransportState::Pull(state) => {
                let (tx, rx) = oneshot::channel();
                {
                    let mut q = state.inner.lock().expect("pull queue lock poisoned");
                    if !self.online() {
                        return Err(HubError::ProviderOffline(self.id.clone()));
                    }
                    q.admit(&self.id, payload, body_bytes.len(), tx)?;
                }
                let mut guard = PullPendingGuard::new(Arc::clone(state), req.request_id);
                state.work_notify.notify_one();

                tokio::select! {
                    biased;
                    _ = shutdown_rx.wait_for(|&s| s) => {
                        Err(HubError::ProviderOffline(self.id.clone()))
                    }
                    res = tokio::time::timeout_at(deadline, rx) => {
                        match res {
                            Ok(Ok(outcome)) => {
                                guard.disarm();
                                outcome
                            }
                            Ok(Err(_)) => {
                                guard.disarm();
                                Err(HubError::ProviderOffline(self.id.clone()))
                            }
                            Err(_) => Err(HubError::Timeout(effective_timeout)),
                        }
                    }
                }
            }
            DynamicTransportState::HttpCallback {
                uri,
                bearer_token,
                client,
            } => {
                let mut builder = Request::builder()
                    .method(Method::POST)
                    .uri(uri.clone())
                    .header(header::CONTENT_TYPE, "application/json");
                if let Some(ref tok) = bearer_token {
                    builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
                }
                let http_req = builder
                    .body(Full::new(Bytes::from(body_bytes)))
                    .map_err(|err| HubError::Internal(format!("build callback request: {err}")))?;

                let call_fut = async {
                    let resp = client.request(http_req).await.map_err(|_| {
                        HubError::ProviderOffline(self.id.clone())
                    })?;
                    let status = resp.status();
                    if status == StatusCode::SERVICE_UNAVAILABLE {
                        return Err(HubError::ProviderOffline(self.id.clone()));
                    }
                    let collected = Limited::new(resp.into_body(), MAX_DYNAMIC_BODY_BYTES)
                        .collect()
                        .await
                        .map_err(|err| {
                            HubError::Upstream(format!(
                                "provider '{}' callback body read failed or exceeded {} bytes: {err}",
                                self.id, MAX_DYNAMIC_BODY_BYTES
                            ))
                        })?;
                    let bytes = collected.to_bytes();
                    if !status.is_success() {
                        return Err(HubError::Upstream(format!(
                            "provider '{}' callback returned HTTP {}",
                            self.id,
                            status.as_u16()
                        )));
                    }
                    let parsed: SubmitInvocationResultRequest = serde_json::from_slice(&bytes)
                        .map_err(|err| {
                            HubError::Upstream(format!(
                                "provider '{}' callback returned invalid JSON: {err}",
                                self.id
                            ))
                        })?;
                    parsed.into_result(&self.id)
                };

                tokio::select! {
                    biased;
                    _ = shutdown_rx.wait_for(|&s| s) => {
                        Err(HubError::ProviderOffline(self.id.clone()))
                    }
                    res = tokio::time::timeout_at(deadline, call_fut) => {
                        match res {
                            Ok(inner) => inner,
                            Err(_) => Err(HubError::Timeout(effective_timeout)),
                        }
                    }
                }
            }
        }
    }

    async fn reap_idle(&self) -> bool {
        let transitioned = {
            let mut lease = self.lease.lock().expect("lease lock poisoned");
            if lease.ended.is_some() || Instant::now() < lease.expires_at {
                false
            } else {
                lease.ended = Some(RegistrationEnd::LeaseExpired);
                true
            }
        };
        if transitioned {
            self.shutdown_tx.send_replace(true);
            if let DynamicTransportState::Pull(ref state) = self.transport {
                state.drain_offline(&self.id);
            }
        }
        transitioned
    }

    async fn shutdown(&self) {
        self.mark_offline(RegistrationEnd::Shutdown);
    }
}

/// Test-only white-box hooks (feature `test-support`, enabled only by this crate's integration
/// tests through its dev-dependency on itself; never in production builds).
#[cfg(feature = "test-support")]
pub mod test_support {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};

    /// A hook run by [`super::DynamicProvider::heartbeat`] for one provider id.
    pub type HeartbeatHook = Arc<dyn Fn() + Send + Sync>;
    /// A hook run before the removed registration is drained, for one provider id.
    pub type UnregisterHook = Arc<dyn Fn() + Send + Sync>;

    fn hooks() -> &'static Mutex<HashMap<String, HeartbeatHook>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, HeartbeatHook>>> = OnceLock::new();
        HOOKS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Run `hook` inside `heartbeat` for `provider_id` immediately before it takes the lease mutex
    /// (`None` removes it). Lets a test witness that a heartbeat started while the lease was live and
    /// hold it there, without exposing the lease lock or the clock.
    pub fn set_heartbeat_pre_lock_hook(provider_id: &str, hook: Option<HeartbeatHook>) {
        let mut map = hooks().lock().expect("test-support hooks poisoned");
        match hook {
            Some(hook) => {
                map.insert(provider_id.to_string(), hook);
            }
            None => {
                map.remove(provider_id);
            }
        }
    }

    pub(crate) fn before_heartbeat_lease_lock(provider_id: &str) {
        let hook = hooks()
            .lock()
            .ok()
            .and_then(|map| map.get(provider_id).cloned());
        if let Some(hook) = hook {
            hook();
        }
    }

    fn unregister_hooks() -> &'static Mutex<HashMap<String, UnregisterHook>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, UnregisterHook>>> = OnceLock::new();
        HOOKS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// Hold an unregister after removal from the registry but before draining the retired provider.
    /// `None` removes the hook.
    pub fn set_unregister_pre_drain_hook(provider_id: &str, hook: Option<UnregisterHook>) {
        let mut map = unregister_hooks()
            .lock()
            .expect("test-support hooks poisoned");
        if let Some(hook) = hook {
            map.insert(provider_id.to_string(), hook);
        } else {
            map.remove(provider_id);
        }
    }

    pub(crate) fn before_unregister_drain(provider_id: &str) {
        let hook = unregister_hooks()
            .lock()
            .ok()
            .and_then(|map| map.get(provider_id).cloned());
        if let Some(hook) = hook {
            hook();
        }
    }
}
