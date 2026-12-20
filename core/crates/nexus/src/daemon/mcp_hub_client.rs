//! Daemon-side control client for the local Nexus MCP Hub (`nexus-mcp-hub`).
//!
//! Discovers `$NEXUS_HOME/mcp-hub/hub.json`, validates loopback-only URLs, issues scoped
//! incarnation-bound bearer tokens prior to agent launch, and revokes tokens best-effort on
//! teardown. Never logs admin or issued bearer tokens.

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus_common::{
    is_loopback_http_url, mcp_hub_allow_stub_from_env, mcp_hub_discovery_path,
    mcp_hub_required_from_env, McpHubLaunchConfig, NexusError, MCP_HUB_BROKER_MODE_LIVE,
    MCP_HUB_BROKER_MODE_STUB,
};
use serde::{Deserialize, Serialize};

const ISSUE_TIMEOUT: Duration = Duration::from_secs(3);
const REVOKE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_CONTROL_BODY_BYTES: usize = 1024 * 1024;

type HttpClient = Client<HttpConnector, Full<Bytes>>;

/// Parameters used by the daemon to mint one scoped MCP Hub bearer token for a launched agent.
#[derive(Clone)]
pub struct HubTokenIssueParams {
    pub agent_id: String,
    pub session_id: String,
    pub incarnation_id: String,
    pub name: String,
    pub project: String,
    pub role: Option<String>,
    pub harness: Option<String>,
    pub client_key: Option<String>,
}

impl fmt::Debug for HubTokenIssueParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubTokenIssueParams")
            .field("agent_id", &self.agent_id)
            .field("session_id", &self.session_id)
            .field("incarnation_id", &self.incarnation_id)
            .field("name", &self.name)
            .field("project", &self.project)
            .field("role", &self.role)
            .field("harness", &self.harness)
            .field(
                "client_key",
                &self.client_key.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

/// Parameters used by the daemon to revoke MCP Hub bearer tokens on session teardown.
///
/// The bearer token is redacted in [`fmt::Debug`] so it never leaks into logs or panic messages.
#[derive(Clone, Default)]
pub struct HubTokenRevokeParams {
    pub token: Option<String>,
    pub session_id: Option<String>,
    pub agent_id: Option<String>,
    pub incarnation_id: Option<String>,
}

impl fmt::Debug for HubTokenRevokeParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubTokenRevokeParams")
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("session_id", &self.session_id)
            .field("agent_id", &self.agent_id)
            .field("incarnation_id", &self.incarnation_id)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HubBrokerMode {
    Live,
    Stub,
}

impl HubBrokerMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Live => MCP_HUB_BROKER_MODE_LIVE,
            Self::Stub => MCP_HUB_BROKER_MODE_STUB,
        }
    }
}

fn parse_broker_mode(raw: Option<&str>, source: &str) -> Result<Option<HubBrokerMode>, NexusError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    match val {
        MCP_HUB_BROKER_MODE_LIVE => Ok(Some(HubBrokerMode::Live)),
        MCP_HUB_BROKER_MODE_STUB => Ok(Some(HubBrokerMode::Stub)),
        other => Err(NexusError::Invalid(format!(
            "unrecognized MCP hub brokerMode {other:?} in {source}"
        ))),
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HubDiscoveryFile {
    #[allow(dead_code)]
    #[serde(default)]
    pid: Option<u32>,
    #[allow(dead_code)]
    #[serde(default)]
    node: Option<String>,
    #[allow(dead_code)]
    #[serde(default)]
    bind_addr: Option<String>,
    #[serde(default)]
    broker_mode: Option<String>,
    #[serde(default)]
    ready: Option<bool>,
    mcp_url: String,
    admin_base_url: String,
    admin_token_path: PathBuf,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenRequest<'a> {
    agent_id: &'a str,
    session_id: &'a str,
    incarnation_id: &'a str,
    name: &'a str,
    project: &'a str,
    role: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_key: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IssueTokenResponse {
    token: String,
    hub_url: String,
    #[serde(default)]
    broker_mode: Option<String>,
    #[serde(default)]
    ready: Option<bool>,
    #[serde(default)]
    suppressed_servers: Vec<String>,
    #[serde(default)]
    auto_approve_tools: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RevokeTokensRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    incarnation_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_id: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RevokeTokensResponse {
    revoked_count: u64,
}

/// RAII guard that revokes a freshly issued MCP Hub launch token if dropped before being
/// disarmed (for example on early `?` returns, panics, or async future cancellation/aborts).
///
/// Call [`IssuedHubTokenGuard::disarm`] once the launched/revived runtime is committed and
/// owned by normal teardown, or [`IssuedHubTokenGuard::revoke_now`] on explicit error paths
/// that want to await revocation synchronously before returning.
pub struct IssuedHubTokenGuard {
    nexus_home: PathBuf,
    token: Option<String>,
}

impl fmt::Debug for IssuedHubTokenGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssuedHubTokenGuard")
            .field("nexus_home", &self.nexus_home)
            .field("armed", &self.token.is_some())
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl IssuedHubTokenGuard {
    /// Arm a guard for an optional freshly issued launch config.
    pub fn arm(nexus_home: impl Into<PathBuf>, cfg: Option<&McpHubLaunchConfig>) -> Self {
        Self::arm_token(nexus_home, cfg.map(|c| c.token.as_str()))
    }

    /// Arm a guard for an optional raw freshly issued bearer token.
    pub fn arm_token(nexus_home: impl Into<PathBuf>, token: Option<&str>) -> Self {
        let token = token
            .filter(|t| !t.trim().is_empty())
            .map(str::to_string);
        Self {
            nexus_home: nexus_home.into(),
            token,
        }
    }

    /// Disarm the guard so dropping it will not revoke the token.
    pub fn disarm(&mut self) {
        self.token = None;
    }

    /// Returns `true` while the guard still owns an unrevoked token.
    pub fn is_armed(&self) -> bool {
        self.token.is_some()
    }

    /// Synchronously (async) revoke the guarded token now and disarm the guard so `Drop`
    /// will not issue a duplicate revocation request.
    pub async fn revoke_now(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let params = HubTokenRevokeParams {
            token: Some(token),
            ..Default::default()
        };
        let _ = revoke_tokens_best_effort(&self.nexus_home, &params).await;
    }
}

impl Drop for IssuedHubTokenGuard {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let nexus_home = self.nexus_home.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let params = HubTokenRevokeParams {
                    token: Some(token),
                    ..Default::default()
                };
                let _ = revoke_tokens_best_effort(&nexus_home, &params).await;
            });
        } else {
            tracing::warn!(
                "MCP hub launch token guard dropped without an active Tokio runtime; token could not be revoked asynchronously"
            );
        }
    }
}

/// Issue an incarnation-bound MCP Hub launch config, reading `NEXUS_MCP_HUB_REQUIRED` and
/// `NEXUS_MCP_HUB_ALLOW_STUB` from env.
pub async fn issue_launch_token(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    issue_launch_token_with_policy(
        nexus_home,
        params,
        mcp_hub_required_from_env(),
        mcp_hub_allow_stub_from_env(),
    )
    .await
}

/// Issue an incarnation-bound MCP Hub launch config with an explicit `required` policy and
/// default `allow_stub = false` (requiring positive live-broker readiness).
pub async fn issue_launch_token_with_required(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
    required: bool,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    issue_launch_token_with_policy(nexus_home, params, required, false).await
}

/// Issue an incarnation-bound MCP Hub launch config with explicit `required` and `allow_stub`
/// policies.
///
/// Default cutover (`allow_stub == false`) requires positive `"brokerMode": "live"` in BOTH
/// `$NEXUS_HOME/mcp-hub/hub.json` and the `POST /tokens/issue` response, plus exact consistency
/// between them. Missing or `"stub"` `brokerMode`, absent discovery, unreachable hub, or
/// transient availability responses (`502`/`503`/`504`) preserve legacy `nexus-bus` fallback
/// when `required == false` and fail closed when `required == true`. Explicit auth, config,
/// or protocol rejections (malformed `hub.json`, non-loopback URLs, HTTP `401`/`403`/`4xx`/`500`,
/// malformed `/tokens/issue` JSON, or readiness mismatch) fail closed even when `required == false`.
pub async fn issue_launch_token_with_policy(
    nexus_home: &Path,
    params: &HubTokenIssueParams,
    required: bool,
    allow_stub: bool,
) -> Result<Option<McpHubLaunchConfig>, NexusError> {
    let discovery = match read_and_validate_discovery(nexus_home) {
        Ok(Some(d)) => d,
        Ok(None) => {
            if required {
                return Err(NexusError::Internal(
                    "NEXUS_MCP_HUB_REQUIRED is set, but MCP hub discovery file is absent".into(),
                ));
            }
            return Ok(None);
        }
        Err(err @ NexusError::Invalid(_)) => return Err(err),
        Err(err) => {
            if required {
                return Err(err);
            }
            tracing::warn!(error = %err, "failed to read MCP hub discovery file; falling back");
            return Ok(None);
        }
    };

    let discovery_mode = match parse_broker_mode(discovery.broker_mode.as_deref(), "hub.json")? {
        Some(HubBrokerMode::Live) => HubBrokerMode::Live,
        Some(HubBrokerMode::Stub) if allow_stub => HubBrokerMode::Stub,
        Some(HubBrokerMode::Stub) => {
            let msg = "MCP hub discovery reports brokerMode=\"stub\"; refusing default cutover without NEXUS_MCP_HUB_ALLOW_STUB=1";
            if required {
                return Err(NexusError::Internal(msg.into()));
            }
            tracing::debug!("{msg}; preserving legacy nexus-bus");
            return Ok(None);
        }
        None => {
            let msg = "MCP hub discovery is missing required brokerMode readiness field";
            if required {
                return Err(NexusError::Internal(msg.into()));
            }
            tracing::warn!("{msg}; preserving legacy nexus-bus");
            return Ok(None);
        }
    };

    if discovery.ready != Some(true) {
        let msg = format!(
            "MCP hub discovery is not ready (ready={:?}); refusing cutover",
            discovery.ready
        );
        if required {
            return Err(NexusError::Internal(msg));
        }
        tracing::debug!("{msg}; preserving legacy nexus-bus");
        return Ok(None);
    }

    let admin_token = match read_admin_token(&discovery.admin_token_path) {
        Ok(token) => token,
        Err(err @ NexusError::Invalid(_)) => return Err(err),
        Err(err) => {
            if required {
                return Err(err);
            }
            tracing::warn!(error = %err, "failed to read MCP hub admin token; falling back");
            return Ok(None);
        }
    };

    let endpoint = format!("{}/tokens/issue", discovery.admin_base_url.trim_end_matches('/'));
    let body = serde_json::to_vec(&IssueTokenRequest {
        agent_id: &params.agent_id,
        session_id: &params.session_id,
        incarnation_id: &params.incarnation_id,
        name: &params.name,
        project: &params.project,
        role: params.role.as_deref().unwrap_or("agent"),
        harness: params.harness.as_deref(),
        client_key: params.client_key.as_deref(),
    })
    .map_err(|err| {
        NexusError::Internal(format!("failed serializing token issue request: {err}"))
    })?;

    let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    let request = Request::builder()
        .method(Method::POST)
        .uri(&endpoint)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .header(AUTHORIZATION, format!("Bearer {admin_token}"))
        .body(Full::new(Bytes::from(body)))
        .map_err(|err| NexusError::Internal(format!("invalid MCP hub request: {err}")))?;

    let response = match tokio::time::timeout(ISSUE_TIMEOUT, client.request(request)).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            let msg = redact_token(
                &format!("MCP hub token issue request failed: {err}"),
                &admin_token,
            );
            if required {
                return Err(NexusError::Internal(msg));
            }
            tracing::debug!(error = %msg, "MCP hub unreachable during token issue; falling back");
            return Ok(None);
        }
        Err(_) => {
            let msg = format!(
                "MCP hub token issue request timed out after {}ms",
                ISSUE_TIMEOUT.as_millis()
            );
            if required {
                return Err(NexusError::Internal(msg));
            }
            tracing::warn!("{msg}; falling back");
            return Ok(None);
        }
    };

    let status = response.status();
    let resp_bytes = match tokio::time::timeout(
        ISSUE_TIMEOUT,
        collect_body_bounded(response.into_body(), MAX_CONTROL_BODY_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(BodyReadError::TooLarge(limit))) => {
            return Err(NexusError::Invalid(format!(
                "MCP hub /tokens/issue response body exceeds {limit} bytes"
            )));
        }
        Ok(Err(BodyReadError::Transport(err))) => {
            let msg = redact_token(
                &format!("failed reading MCP hub response: {err}"),
                &admin_token,
            );
            if required {
                return Err(NexusError::Internal(msg));
            }
            tracing::warn!(error = %msg, "MCP hub token issue response failed; falling back");
            return Ok(None);
        }
        Err(_) => {
            let msg = "timed out reading MCP hub token issue response".to_string();
            if required {
                return Err(NexusError::Internal(msg));
            }
            tracing::warn!("{msg}; falling back");
            return Ok(None);
        }
    };

    if status != StatusCode::OK {
        if is_connectivity_fallback_status(status) {
            let msg = format!(
                "MCP hub temporarily unavailable on /tokens/issue (HTTP {})",
                status.as_u16()
            );
            if required {
                return Err(NexusError::Internal(msg));
            }
            tracing::warn!(status = status.as_u16(), "{msg}; falling back");
            return Ok(None);
        }
        let msg = if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            format!(
                "MCP hub rejected admin authentication on /tokens/issue (HTTP {})",
                status.as_u16()
            )
        } else {
            format!(
                "MCP hub rejected /tokens/issue (HTTP {})",
                status.as_u16()
            )
        };
        tracing::warn!(status = status.as_u16(), "{msg}; failing closed");
        return Err(NexusError::Invalid(msg));
    }

    let issued: IssueTokenResponse = serde_json::from_slice(&resp_bytes).map_err(|err| {
        let msg = format!("invalid JSON from MCP hub /tokens/issue: {err}");
        tracing::warn!(error = %msg, "MCP hub returned malformed token issue payload; failing closed");
        NexusError::Invalid(msg)
    })?;

    // Guard the minted token immediately so unknown `brokerMode`, readiness mismatch, config
    // validation failure, or cancellation cannot leak a live credential.
    let mut issued_guard = IssuedHubTokenGuard::arm_token(nexus_home, Some(&issued.token));

    let issued_mode = match parse_broker_mode(issued.broker_mode.as_deref(), "/tokens/issue") {
        Ok(mode) => mode,
        Err(err) => {
            issued_guard.revoke_now().await;
            return Err(err);
        }
    };
    if issued_mode != Some(discovery_mode) || issued.ready != Some(true) {
        issued_guard.revoke_now().await;
        return Err(NexusError::Invalid(format!(
            "MCP hub /tokens/issue readiness mismatch (brokerMode={:?} expected {:?}, ready={:?})",
            issued_mode.map(HubBrokerMode::as_str),
            discovery_mode.as_str(),
            issued.ready
        )));
    }

    let cfg = McpHubLaunchConfig {
        hub_url: issued.hub_url,
        token: issued.token,
        suppressed_servers: issued.suppressed_servers,
        auto_approve_tools: issued.auto_approve_tools,
    };
    if let Err(err) = cfg.validate() {
        issued_guard.revoke_now().await;
        return Err(NexusError::Invalid(err));
    }
    issued_guard.disarm();
    Ok(Some(cfg))
}

/// Best-effort read-only probe: returns `true` iff a live MCP Hub matching current cutover policy
/// is configured AND actively listening on its loopback admin endpoint right now. Never mints or
/// revokes tokens and never fails boot.
pub async fn is_live_hub_reachable_for_cutover(nexus_home: &Path) -> bool {
    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return false;
    };
    let allow_stub = mcp_hub_allow_stub_from_env();
    let mode_ok = match parse_broker_mode(discovery.broker_mode.as_deref(), "hub.json") {
        Ok(Some(HubBrokerMode::Live)) => true,
        Ok(Some(HubBrokerMode::Stub)) => allow_stub,
        _ => false,
    };
    if !mode_ok || discovery.ready != Some(true) {
        return false;
    }
    if read_admin_token(&discovery.admin_token_path).is_err() {
        return false;
    }
    let Some(host_port) = discovery
        .admin_base_url
        .strip_prefix("http://")
        .and_then(|rest| rest.split('/').next())
        .filter(|hp| !hp.is_empty())
    else {
        return false;
    };
    matches!(
        tokio::time::timeout(
            Duration::from_millis(200),
            tokio::net::TcpStream::connect(host_port),
        )
        .await,
        Ok(Ok(_))
    )
}

/// Best-effort revocation of MCP Hub tokens during agent teardown; never fails teardown.
pub async fn revoke_tokens_best_effort(nexus_home: &Path, params: &HubTokenRevokeParams) -> u64 {
    if params.token.is_none()
        && params.session_id.is_none()
        && params.agent_id.is_none()
        && params.incarnation_id.is_none()
    {
        return 0;
    }

    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return 0;
    };
    let Ok(admin_token) = read_admin_token(&discovery.admin_token_path) else {
        return 0;
    };

    let endpoint = format!(
        "{}/tokens/revoke",
        discovery.admin_base_url.trim_end_matches('/')
    );
    let Ok(body) = serde_json::to_vec(&RevokeTokensRequest {
        token: params.token.as_deref(),
        session_id: params.session_id.as_deref(),
        agent_id: params.agent_id.as_deref(),
        incarnation_id: params.incarnation_id.as_deref(),
        key_id: None,
    }) else {
        return 0;
    };

    let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    let Ok(request) = Request::builder()
        .method(Method::POST)
        .uri(&endpoint)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .header(AUTHORIZATION, format!("Bearer {admin_token}"))
        .body(Full::new(Bytes::from(body)))
    else {
        return 0;
    };

    let Ok(Ok(response)) = tokio::time::timeout(REVOKE_TIMEOUT, client.request(request)).await
    else {
        return 0;
    };
    if response.status() != StatusCode::OK {
        return 0;
    }
    let Ok(Ok(bytes)) = tokio::time::timeout(
        REVOKE_TIMEOUT,
        collect_body_bounded(response.into_body(), MAX_CONTROL_BODY_BYTES),
    )
    .await
    else {
        return 0;
    };
    serde_json::from_slice::<RevokeTokensResponse>(&bytes)
        .map(|r| r.revoked_count)
        .unwrap_or(0)
}

/// Best-effort live auth sync (key revocation + tier downgrade) into the local MCP Hub.
pub async fn sync_agent_auth_best_effort(
    nexus_home: &Path,
    agent_id: &str,
    tier: &str,
    tier_version: u64,
    newly_revoked_keys: &[String],
    tier_downgraded: bool,
) {
    let Ok(Some(discovery)) = read_and_validate_discovery(nexus_home) else {
        return;
    };
    let Ok(admin_token) = read_admin_token(&discovery.admin_token_path) else {
        return;
    };
    let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    for kid in newly_revoked_keys {
        let endpoint = format!(
            "{}/tokens/revoke",
            discovery.admin_base_url.trim_end_matches('/')
        );
        if let Ok(body) = serde_json::to_vec(&RevokeTokensRequest {
            token: None,
            session_id: None,
            agent_id: Some(agent_id),
            incarnation_id: None,
            key_id: Some(kid.as_str()),
        }) {
            if let Ok(request) = Request::builder()
                .method(Method::POST)
                .uri(&endpoint)
                .header(CONTENT_TYPE, "application/json")
                .header(ACCEPT, "application/json")
                .header(AUTHORIZATION, format!("Bearer {admin_token}"))
                .body(Full::new(Bytes::from(body)))
            {
                let _ = tokio::time::timeout(REVOKE_TIMEOUT, client.request(request)).await;
            }
        }
    }
    let endpoint = format!(
        "{}/tokens/update-tier",
        discovery.admin_base_url.trim_end_matches('/')
    );
    let Ok(body) = serde_json::to_vec(&serde_json::json!({
        "agentId": agent_id,
        "tier": tier,
        "tierVersion": tier_version,
        "revokeExcessGrants": tier_downgraded,
    })) else {
        return;
    };
    let Ok(request) = Request::builder()
        .method(Method::POST)
        .uri(&endpoint)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .header(AUTHORIZATION, format!("Bearer {admin_token}"))
        .body(Full::new(Bytes::from(body)))
    else {
        return;
    };
    let _ = tokio::time::timeout(REVOKE_TIMEOUT, client.request(request)).await;
}

fn read_and_validate_discovery(nexus_home: &Path) -> Result<Option<HubDiscoveryFile>, NexusError> {
    let path = mcp_hub_discovery_path(nexus_home);
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            return Err(NexusError::Invalid(format!(
                "permission denied reading MCP hub discovery {}: {err}",
                path.display()
            )));
        }
        Err(err) => {
            return Err(NexusError::Internal(format!(
                "cannot read MCP hub discovery {}: {err}",
                path.display()
            )));
        }
    };
    let mut discovery: HubDiscoveryFile = serde_json::from_str(&raw).map_err(|err| {
        NexusError::Invalid(format!(
            "invalid MCP hub discovery JSON {}: {err}",
            path.display()
        ))
    })?;
    if !is_loopback_http_url(&discovery.admin_base_url) {
        return Err(NexusError::Invalid(format!(
            "MCP hub adminBaseUrl must be a loopback http:// endpoint, got {:?}",
            discovery.admin_base_url
        )));
    }
    if !is_loopback_http_url(&discovery.mcp_url) {
        return Err(NexusError::Invalid(format!(
            "MCP hub mcpUrl must be a loopback http:// endpoint, got {:?}",
            discovery.mcp_url
        )));
    }
    if discovery.admin_token_path.is_relative() {
        if let Some(parent) = path.parent() {
            discovery.admin_token_path = parent.join(&discovery.admin_token_path);
        }
    }
    Ok(Some(discovery))
}

fn read_admin_token(path: &Path) -> Result<String, NexusError> {
    let raw = std::fs::read_to_string(path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::PermissionDenied {
            NexusError::Invalid(format!(
                "permission denied reading MCP hub admin token {}: {err}",
                path.display()
            ))
        } else {
            NexusError::Internal(format!(
                "cannot read MCP hub admin token {}: {err}",
                path.display()
            ))
        }
    })?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(NexusError::Invalid(
            "MCP hub admin token must be non-empty and free of control characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn is_connectivity_fallback_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

enum BodyReadError {
    TooLarge(usize),
    Transport(String),
}

async fn collect_body_bounded(
    mut body: hyper::body::Incoming,
    max_bytes: usize,
) -> Result<Vec<u8>, BodyReadError> {
    let mut out = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res
            .map_err(|e| BodyReadError::Transport(format!("failed reading HTTP body: {e}")))?;
        if let Ok(data) = frame.into_data() {
            if out.len() + data.len() > max_bytes {
                return Err(BodyReadError::TooLarge(max_bytes));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out)
}

fn redact_token(text: &str, token: &str) -> String {
    if token.is_empty() {
        text.to_string()
    } else {
        text.replace(token, "[REDACTED]")
    }
}

const GRANTS_CONTROL_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Deserialize)]
struct HubErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    code: Option<String>,
}

/// Send an admin-authenticated loopback HTTP request to the live MCP Hub control API.
///
/// Returns `Ok(None)` ONLY when `$NEXUS_HOME/mcp-hub/hub.json` does not exist (no live hub
/// advertised). When `hub.json` IS present, connectivity/auth/protocol errors fail closed
/// instead of returning `None` so callers never fall back to out-of-band file mutation while a
/// live hub owns the directory.
async fn hub_admin_json_request<Resp: serde::de::DeserializeOwned>(
    nexus_home: &Path,
    method: Method,
    path_and_query: &str,
    body: Option<Vec<u8>>,
) -> Result<Option<Resp>, nexus_contracts::ContractError> {
    let discovery = match read_and_validate_discovery(nexus_home) {
        Ok(Some(d)) => d,
        Ok(None) => return Ok(None),
        Err(err) => return Err(err.to_contract_error()),
    };
    let admin_token =
        read_admin_token(&discovery.admin_token_path).map_err(|e| e.to_contract_error())?;
    let endpoint = format!(
        "{}{}",
        discovery.admin_base_url.trim_end_matches('/'),
        path_and_query
    );
    let client: HttpClient = Client::builder(TokioExecutor::new()).build_http();
    let mut builder = Request::builder()
        .method(method)
        .uri(&endpoint)
        .header(ACCEPT, "application/json")
        .header(AUTHORIZATION, format!("Bearer {admin_token}"));
    let req_body = if let Some(bytes) = body {
        builder = builder.header(CONTENT_TYPE, "application/json");
        Full::new(Bytes::from(bytes))
    } else {
        Full::new(Bytes::new())
    };
    let request = builder
        .body(req_body)
        .map_err(|err| nexus_contracts::ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("invalid MCP hub request: {err}"),
        })?;

    let response = match tokio::time::timeout(GRANTS_CONTROL_TIMEOUT, client.request(request)).await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: redact_token(
                    &format!("MCP hub unreachable while hub.json is present: {err}"),
                    &admin_token,
                ),
            });
        }
        Err(_) => {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!(
                    "MCP hub request '{path_and_query}' timed out after {}ms",
                    GRANTS_CONTROL_TIMEOUT.as_millis()
                ),
            });
        }
    };

    let status = response.status();
    let resp_bytes = match tokio::time::timeout(
        GRANTS_CONTROL_TIMEOUT,
        collect_body_bounded(response.into_body(), MAX_CONTROL_BODY_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(BodyReadError::TooLarge(limit))) => {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: format!("MCP hub response exceeded {limit} bytes"),
            });
        }
        Ok(Err(BodyReadError::Transport(err))) => {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: redact_token(
                    &format!("failed reading MCP hub response: {err}"),
                    &admin_token,
                ),
            });
        }
        Err(_) => {
            return Err(nexus_contracts::ContractError {
                code: nexus_contracts::codes::INTERNAL_ERROR,
                message: "timed out reading MCP hub response".into(),
            });
        }
    };

    if status != StatusCode::OK {
        let parsed = serde_json::from_slice::<HubErrorBody>(&resp_bytes).ok();
        let raw_msg = parsed
            .as_ref()
            .and_then(|e| e.error.clone())
            .unwrap_or_else(|| format!("MCP hub returned HTTP {}", status.as_u16()));
        let msg = redact_token(&raw_msg, &admin_token);
        let code = match status {
            StatusCode::BAD_REQUEST => nexus_contracts::codes::INVALID_PARAMS,
            StatusCode::UNAUTHORIZED => nexus_contracts::codes::UNAUTHORIZED,
            StatusCode::FORBIDDEN => nexus_contracts::codes::FORBIDDEN,
            StatusCode::CONFLICT => nexus_contracts::codes::CONFLICT,
            StatusCode::NOT_FOUND => nexus_contracts::codes::NOT_FOUND,
            _ => nexus_contracts::codes::INTERNAL_ERROR,
        };
        return Err(nexus_contracts::ContractError { code, message: msg });
    }

    let parsed: Resp =
        serde_json::from_slice(&resp_bytes).map_err(|err| nexus_contracts::ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("invalid JSON from MCP hub '{path_and_query}': {err}"),
        })?;
    Ok(Some(parsed))
}

fn url_encode_query_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub async fn hub_set_grant(
    nexus_home: &Path,
    req: &nexus_mcp_hub::grants::SetGrantRequest,
) -> Result<Option<nexus_mcp_hub::grants::SetGrantResult>, nexus_contracts::ContractError> {
    let body = serde_json::to_vec(req).map_err(|err| nexus_contracts::ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("serialize hub grant request: {err}"),
    })?;
    hub_admin_json_request(nexus_home, Method::POST, "/grants/set", Some(body)).await
}

pub async fn hub_reset_grants(
    nexus_home: &Path,
    req: &nexus_mcp_hub::grants::ResetGrantsRequest,
) -> Result<Option<nexus_mcp_hub::grants::ResetGrantsResult>, nexus_contracts::ContractError> {
    let body = serde_json::to_vec(req).map_err(|err| nexus_contracts::ContractError {
        code: nexus_contracts::codes::INTERNAL_ERROR,
        message: format!("serialize hub grant reset request: {err}"),
    })?;
    hub_admin_json_request(nexus_home, Method::POST, "/grants/reset", Some(body)).await
}

pub async fn hub_list_grants(
    nexus_home: &Path,
    agent_id: Option<&str>,
    provider: Option<&str>,
) -> Result<Option<nexus_mcp_hub::grants::GrantsSnapshot>, nexus_contracts::ContractError> {
    let mut params = Vec::new();
    if let Some(aid) = agent_id {
        params.push(format!("agentId={}", url_encode_query_component(aid)));
    }
    if let Some(p) = provider {
        params.push(format!("provider={}", url_encode_query_component(p)));
    }
    let path = if params.is_empty() {
        "/grants".to_string()
    } else {
        format!("/grants?{}", params.join("&"))
    };
    hub_admin_json_request(nexus_home, Method::GET, &path, None).await
}

pub async fn hub_effective_grants(
    nexus_home: &Path,
    agent_id: &str,
) -> Result<Option<nexus_mcp_hub::grants::EffectiveGrantsReport>, nexus_contracts::ContractError> {
    let path = format!(
        "/grants/effective?agentId={}&origin=local",
        url_encode_query_component(agent_id)
    );
    hub_admin_json_request(nexus_home, Method::GET, &path, None).await
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubGrantsAuditPayload {
    pub revision: u64,
    pub entries: Vec<nexus_mcp_hub::grants::GrantAuditEntry>,
}

pub async fn hub_grants_audit(
    nexus_home: &Path,
    limit: usize,
) -> Result<Option<HubGrantsAuditPayload>, nexus_contracts::ContractError> {
    let path = format!("/grants/audit?limit={limit}");
    hub_admin_json_request(nexus_home, Method::GET, &path, None).await
}
