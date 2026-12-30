//! Restored historical Control v1 health transport only. No launch, lease, witness or mutation endpoints.
use std::fmt;
use std::net::Ipv4Addr;
#[cfg(unix)]
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, CONNECTION, CONTENT_TYPE, HOST};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use nexus_common::new_proxy_opaque_id;
use nexus_contracts::{PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode};
use serde_json::Value;
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;

use super::hmac_signing::{
    extract_control_header_from_map, is_valid_digest, is_valid_opaque_id, parse_refusal_code,
    sign_control, verify_control, ControlDirection, ControlEndpoint, ControlKey,
    ControlReplayFence, ExpectedControlContext, HealthResponse, ProxyControlError,
    UnsignedControlProof, CONTROL_PROOF_HEADER, DEFAULT_REPLAY_FENCE_CAPACITY, MAX_BODY_BYTES,
    MAX_ENVELOPE_LIFETIME_MS,
};

const DEFAULT_CONTROL_TIMEOUT_MS: u64 = 3_000;
const DEFAULT_ENVELOPE_TTL_MS: u64 = 20_000;

/// Clock provider returning Unix milliseconds.
pub type ControlClock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub fn system_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Configuration for [`ControlClient`].
#[derive(Clone)]
pub struct ControlClientConfig {
    pub grant_id: String,
    pub manifest_digest: String,
    pub endpoint: ControlEndpoint,
    pub core_epoch: u64,
    pub control_key: ControlKey,
    pub envelope_ttl_ms: u64,
    pub request_timeout_ms: u64,
    pub replay_fence_capacity: usize,
    pub clock: Option<ControlClock>,
}

impl fmt::Debug for ControlClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlClientConfig")
            .field("grant_id", &self.grant_id)
            .field("manifest_digest", &self.manifest_digest)
            .field("endpoint", &self.endpoint)
            .field("core_epoch", &self.core_epoch)
            .field("control_key", &self.control_key)
            .field("envelope_ttl_ms", &self.envelope_ttl_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("replay_fence_capacity", &self.replay_fence_capacity)
            .finish()
    }
}

/// Classification of [`ControlClientError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlClientErrorKind {
    Codec(ProxyControlRefusalCode),
    Refusal {
        status: u16,
        code: ProxyControlRefusalCode,
    },
    TransportSecurity,
    TransportUnavailable,
    InvalidConfig,
}

/// Error returned by [`ControlClient`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlClientError {
    pub kind: ControlClientErrorKind,
    pub detail: String,
}

impl ControlClientError {
    pub fn new(kind: ControlClientErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for ControlClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.detail)
    }
}

impl std::error::Error for ControlClientError {}

impl From<ProxyControlError> for ControlClientError {
    fn from(err: ProxyControlError) -> Self {
        Self::new(ControlClientErrorKind::Codec(err.code), err.detail)
    }
}

/// Authenticated Control v1 client pinned to one grant, manifest digest, core epoch, and
/// plugin control endpoint.
pub struct ControlClient {
    grant_id: String,
    manifest_digest: String,
    endpoint: ControlEndpoint,
    core_epoch: u64,
    control_key: ControlKey,
    replay_fence: Mutex<ControlReplayFence>,
    discovered_instance_id: Mutex<Option<String>>,
    envelope_ttl_ms: u64,
    request_timeout_ms: u64,
    clock: ControlClock,
    generic_slot: bool,
}

impl fmt::Debug for ControlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlClient")
            .field("grant_id", &self.grant_id)
            .field("manifest_digest", &self.manifest_digest)
            .field("endpoint", &self.endpoint)
            .field("core_epoch", &self.core_epoch)
            .field("control_key", &self.control_key)
            .finish()
    }
}

impl ControlClient {
    pub fn new(config: ControlClientConfig) -> Result<Self, ControlClientError> {
        if !is_valid_opaque_id(&config.grant_id) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "grant_id must be a 32-char lowercase hex opaqueId",
            ));
        }
        if !is_valid_digest(&config.manifest_digest) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "manifest_digest must be a 64-char lowercase hex SHA-256 digest",
            ));
        }
        config.endpoint.validate()?;
        if config.core_epoch == 0 {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "core_epoch must be >= 1",
            ));
        }
        let ttl_ms = if config.envelope_ttl_ms == 0 {
            DEFAULT_ENVELOPE_TTL_MS
        } else {
            config.envelope_ttl_ms
        };
        if ttl_ms > MAX_ENVELOPE_LIFETIME_MS {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "envelope_ttl_ms must be <= 30000",
            ));
        }
        let timeout_ms = if config.request_timeout_ms == 0 {
            DEFAULT_CONTROL_TIMEOUT_MS
        } else {
            config.request_timeout_ms
        };
        let capacity = if config.replay_fence_capacity == 0 {
            DEFAULT_REPLAY_FENCE_CAPACITY
        } else {
            config.replay_fence_capacity
        };
        let replay_fence = ControlReplayFence::new(capacity)?;
        let clock = config.clock.unwrap_or_else(|| Arc::new(system_clock_ms));

        Ok(Self {
            grant_id: config.grant_id,
            manifest_digest: config.manifest_digest,
            endpoint: config.endpoint,
            core_epoch: config.core_epoch,
            control_key: config.control_key,
            replay_fence: Mutex::new(replay_fence),
            discovered_instance_id: Mutex::new(None),
            envelope_ttl_ms: ttl_ms,
            request_timeout_ms: timeout_ms,
            clock,
            generic_slot: false,
        })
    }

    /// Mark this control client as targeting the generic proxy slot so account-bound routes
    /// carry `binding.failMode = "closed"` without touching legacy strict-schema payloads.
    pub fn with_generic_slot(mut self, enabled: bool) -> Self {
        self.generic_slot = enabled;
        self
    }

    fn prepare_binding_payload(&self, payload: &Value) -> Value {
        if !self.generic_slot {
            return payload.clone();
        }
        let mut out = payload.clone();
        if let Some(binding) = out.get_mut("binding").and_then(Value::as_object_mut) {
            let has_account = binding
                .get("accountRef")
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if has_account && !binding.contains_key("failMode") {
                binding.insert("failMode".to_string(), Value::String("closed".to_string()));
            }
        }
        out
    }

    /// Authenticated health discovery. Sends `{}` only so older proxies and hot-path callers
    /// (`exchange.stop`, `launch`, `rebind`) perform a single round-trip. Extra unknown response
    /// fields are ignored.
    pub async fn health_discover(&self) -> Result<HealthResponse, ControlClientError> {
        let (proof, payload) = self
            .execute_op(
                ProxyControlOperation::Health,
                None,
                &new_proxy_opaque_id(),
                b"{}",
                self.request_timeout_ms,
            )
            .await?;
        let response: HealthResponse = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode health response: {err}"),
            )
        })?;
        if response.plugin_interface != 1
            || proof.instance_id.as_deref() != Some(response.instance_id.as_str())
        {
            return Err(ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyAuthFailed),
                "health body does not match its authenticated interface/instance",
            ));
        }
        *self
            .discovered_instance_id
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(response.instance_id.clone());
        Ok(response)
    }

    /// Ask a verified running proxy instance to report its live capabilities via signed
    /// `health {"includeCapabilities": true}`. Returns `None` if the proxy does not support the
    /// opt-in flag or belongs to a different instance.
    pub async fn probe_health_capabilities(
        &self,
        expected_instance_id: &str,
    ) -> Option<super::hmac_signing::ProxyReportedCapabilities> {
        let (cap_proof, cap_payload) = self
            .execute_op(
                ProxyControlOperation::Health,
                Some(expected_instance_id),
                &new_proxy_opaque_id(),
                br#"{"includeCapabilities":true}"#,
                self.request_timeout_ms,
            )
            .await
            .ok()?;
        let cap_resp: HealthResponse = serde_json::from_value(cap_payload).ok()?;
        if cap_resp.plugin_interface == 1
            && cap_resp.instance_id == expected_instance_id
            && cap_proof.instance_id.as_deref() == Some(expected_instance_id)
        {
            cap_resp.capabilities
        } else {
            None
        }
    }

    pub fn core_epoch(&self) -> u64 {
        self.core_epoch
    }

    pub async fn launch(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        let prepared = self.prepare_binding_payload(payload);
        self.execute_json_op(
            ProxyControlOperation::Launch,
            instance_id,
            &prepared,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn renew(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        self.execute_json_op(
            ProxyControlOperation::Renew,
            instance_id,
            payload,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn rebind(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        let prepared = self.prepare_binding_payload(payload);
        self.execute_json_op(
            ProxyControlOperation::Rebind,
            instance_id,
            &prepared,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn turn_boundary(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        self.execute_json_op(
            ProxyControlOperation::TurnBoundary,
            instance_id,
            payload,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn witness_next(
        &self,
        instance_id: &str,
        payload: &Value,
        timeout_ms: u64,
    ) -> Result<Value, ControlClientError> {
        self.execute_json_op(
            ProxyControlOperation::WitnessNext,
            instance_id,
            payload,
            timeout_ms,
        )
        .await
    }

    pub async fn witness_ack(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        self.execute_json_op(
            ProxyControlOperation::WitnessAck,
            instance_id,
            payload,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn retire(
        &self,
        instance_id: &str,
        payload: &Value,
    ) -> Result<Value, ControlClientError> {
        self.execute_json_op(
            ProxyControlOperation::Retire,
            instance_id,
            payload,
            self.request_timeout_ms,
        )
        .await
    }

    pub async fn stop_exchange(
        &self,
        exchange_id: &str,
        reason: Option<&str>,
    ) -> Result<Value, ControlClientError> {
        if !is_valid_opaque_id(exchange_id) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "exchange_id must be a 32-char lowercase hex opaqueId",
            ));
        }
        let clean_reason = reason.map(str::trim).filter(|s| !s.is_empty());
        if let Some(r) = clean_reason {
            if r.len() > 512 {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::InvalidConfig,
                    "reason must be <= 512 bytes",
                ));
            }
        }
        let instance_id = {
            let cached = self
                .discovered_instance_id
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            match cached {
                Some(id) => id,
                None => self.health_discover().await?.instance_id,
            }
        };
        let payload = match clean_reason {
            Some(r) => serde_json::json!({
                "exchangeId": exchange_id,
                "reason": r,
            }),
            None => serde_json::json!({
                "exchangeId": exchange_id,
            }),
        };
        self.execute_json_op(
            ProxyControlOperation::ExchangeStop,
            &instance_id,
            &payload,
            self.request_timeout_ms,
        )
        .await
    }

    async fn execute_json_op(
        &self,
        operation: ProxyControlOperation,
        instance_id: &str,
        payload: &Value,
        timeout_ms: u64,
    ) -> Result<Value, ControlClientError> {
        let body = serde_json::to_vec(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("encode {operation} payload: {err}"),
            )
        })?;
        let (proof, out) = self
            .execute_op(
                operation,
                Some(instance_id),
                &new_proxy_opaque_id(),
                &body,
                timeout_ms,
            )
            .await?;
        if proof.operation != operation || proof.instance_id.as_deref() != Some(instance_id) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyAuthFailed),
                format!("control {operation} reply proof did not match pinned instance/operation"),
            ));
        }
        Ok(out)
    }

    async fn execute_op(
        &self,
        operation: ProxyControlOperation,
        instance_id: Option<&str>,
        request_id: &str,
        body: &[u8],
        timeout_ms: u64,
    ) -> Result<(super::hmac_signing::ControlProof, Value), ControlClientError> {
        let issued_at_ms = (self.clock)();
        let expires_at_ms = issued_at_ms.saturating_add(self.envelope_ttl_ms);
        let nonce = new_proxy_opaque_id();
        let path = operation.http_path();

        let signed = sign_control(
            UnsignedControlProof {
                plugin_interface: PluginInterfaceVersion::V1,
                direction: ControlDirection::CoreToPlugin,
                grant_id: self.grant_id.clone(),
                manifest_digest: self.manifest_digest.clone(),
                request_id: request_id.to_string(),
                issued_at_ms,
                expires_at_ms,
                nonce,
                instance_id: instance_id.map(str::to_string),
                core_epoch: self.core_epoch,
                operation,
                status: None,
                request_digest: None,
            },
            "POST",
            path,
            body,
            &self.control_key,
        )?;

        let timeout = Duration::from_millis(timeout_ms);
        let (status, headers, raw_body) = tokio::time::timeout(
            timeout,
            self.send_http1_post(path, &signed.header, &signed.body),
        )
        .await
        .map_err(|_| {
            ControlClientError::new(
                ControlClientErrorKind::TransportUnavailable,
                format!("control {operation} timed out after {timeout_ms}ms"),
            )
        })??;

        let status_u16 = status.as_u16();
        if (300..400).contains(&status_u16) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("HTTP {status_u16} redirects are forbidden on control endpoint"),
            ));
        }

        let header_val = extract_control_header_from_map(&headers)?;
        let expected = ExpectedControlContext {
            grant_id: self.grant_id.clone(),
            manifest_digest: self.manifest_digest.clone(),
            core_epoch: self.core_epoch,
            request_id: signed.proof.request_id.clone(),
            request_digest: signed.message_digest.clone(),
        };

        let verify_now_ms = (self.clock)();
        let verified = {
            let mut fence = self.replay_fence.lock().expect("replay_fence mutex");
            verify_control(
                header_val,
                "POST",
                path,
                status_u16,
                &raw_body,
                &self.control_key,
                &expected,
                verify_now_ms,
                &mut fence,
            )
            .map_err(ControlClientError::from)?
        };

        if status_u16 >= 400 {
            let code = parse_refusal_code(&verified.payload)?;
            return Err(ControlClientError::new(
                ControlClientErrorKind::Refusal {
                    status: status_u16,
                    code,
                },
                format!("plugin refused control {operation} with {code}"),
            ));
        }

        Ok((verified.proof, verified.payload))
    }

    async fn send_http1_post(
        &self,
        path: &str,
        proof_header: &str,
        body: &[u8],
    ) -> Result<(StatusCode, hyper::HeaderMap, Vec<u8>), ControlClientError> {
        match &self.endpoint {
            ControlEndpoint::Http { host, port } => {
                if host != "127.0.0.1" || *port == 0 {
                    return Err(ControlClientError::new(
                        ControlClientErrorKind::TransportSecurity,
                        "control endpoint must be 127.0.0.1:<port>",
                    ));
                }
                let host_hdr = format!("127.0.0.1:{port}");
                let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, *port))
                    .await
                    .map_err(|err| {
                        ControlClientError::new(
                            ControlClientErrorKind::TransportUnavailable,
                            format!("connect loopback control endpoint: {err}"),
                        )
                    })?;
                let io = TokioIo::new(stream);
                send_over_io(io, &host_hdr, path, proof_header, body).await
            }
            #[cfg(unix)]
            ControlEndpoint::Unix { path: sock_path } => {
                verify_owner_private_unix_socket(Path::new(sock_path))?;
                let stream = UnixStream::connect(sock_path).await.map_err(|err| {
                    ControlClientError::new(
                        ControlClientErrorKind::TransportUnavailable,
                        format!("connect unix control socket: {err}"),
                    )
                })?;
                verify_unix_peer_uid(&stream)?;
                let io = TokioIo::new(stream);
                send_over_io(io, "localhost", path, proof_header, body).await
            }
            #[cfg(not(unix))]
            ControlEndpoint::Unix { .. } => Err(unix_endpoint_unsupported_error()),
        }
    }
}

#[cfg(not(unix))]
fn unix_endpoint_unsupported_error() -> ControlClientError {
    ControlClientError::new(
        ControlClientErrorKind::TransportUnavailable,
        "unix domain socket control endpoints are unsupported on this platform",
    )
}

async fn send_over_io<IO>(
    io: IO,
    host_header: &str,
    path: &str,
    proof_header: &str,
    body: &[u8],
) -> Result<(StatusCode, hyper::HeaderMap, Vec<u8>), ControlClientError>
where
    IO: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::TransportUnavailable,
                format!("HTTP/1.1 handshake failed: {err}"),
            )
        })?;
    tokio::spawn(async move {
        if let Err(err) = conn.await {
            tracing::debug!(
                target: "nexus::proxy",
                event = "proxy.control.conn_closed",
                error = %err,
                "proxy control HTTP/1.1 connection driver closed with error"
            );
        }
    });

    let request = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(HOST, host_header)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .header(CONNECTION, "close")
        .header(CONTROL_PROOF_HEADER, proof_header)
        .body(Full::new(Bytes::copy_from_slice(body)))
        .map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                format!("build HTTP request: {err}"),
            )
        })?;

    let response = sender.send_request(request).await.map_err(|err| {
        ControlClientError::new(
            ControlClientErrorKind::TransportUnavailable,
            format!("send control request: {err}"),
        )
    })?;

    let status = response.status();
    let headers = response.headers().clone();
    let raw_body = collect_bounded_body(response.into_body(), MAX_BODY_BYTES).await?;
    Ok((status, headers, raw_body))
}

async fn collect_bounded_body(
    mut body: hyper::body::Incoming,
    max_bytes: usize,
) -> Result<Vec<u8>, ControlClientError> {
    let mut out = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::TransportUnavailable,
                format!("read control response body: {err}"),
            )
        })?;
        if let Ok(chunk) = frame.into_data() {
            if out.len() + chunk.len() > max_bytes {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                    "control response body exceeds 65536 bytes",
                ));
            }
            out.extend_from_slice(&chunk);
        }
    }
    Ok(out)
}

#[cfg(unix)]
fn verify_owner_private_unix_socket(path: &Path) -> Result<(), ControlClientError> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};

    let meta = std::fs::symlink_metadata(path).map_err(|err| {
        ControlClientError::new(
            ControlClientErrorKind::TransportUnavailable,
            format!("stat unix control socket {}: {err}", path.display()),
        )
    })?;
    if meta.file_type().is_symlink() {
        return Err(ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            "unix control socket path must not be a symlink",
        ));
    }
    if !meta.file_type().is_socket() {
        return Err(ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            "unix control path is not a socket",
        ));
    }
    // SAFETY: `geteuid` has no preconditions and always succeeds.
    let euid = unsafe { libc::geteuid() };
    if meta.uid() != euid {
        return Err(ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            format!(
                "unix control socket owner uid {} does not match process euid {}",
                meta.uid(),
                euid
            ),
        ));
    }
    let mode = meta.permissions().mode() & 0o777;
    if (mode & 0o077) != 0 {
        return Err(ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            format!(
                "unix control socket permissions {mode:03o} are not owner-private (expected no group/other bits)"
            ),
        ));
    }
    if let Some(parent) = path.parent() {
        let parent_meta = std::fs::symlink_metadata(parent).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::TransportUnavailable,
                format!("stat unix socket parent {}: {err}", parent.display()),
            )
        })?;
        let parent_mode = parent_meta.permissions().mode() & 0o1777;
        let sticky_root_dir = (parent_mode & 0o1000) != 0 && parent_meta.uid() == 0;
        if !sticky_root_dir {
            if parent_meta.uid() != euid {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::TransportSecurity,
                    "unix control socket parent directory owner uid mismatch",
                ));
            }
            if (parent_mode & 0o022) != 0 {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::TransportSecurity,
                    format!(
                        "unix control socket parent directory mode {:03o} permits group/other write",
                        parent_mode & 0o777
                    ),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn verify_unix_peer_uid(stream: &UnixStream) -> Result<(), ControlClientError> {
    let cred = stream.peer_cred().map_err(|err| {
        ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            format!("read unix socket peer credentials: {err}"),
        )
    })?;
    // SAFETY: `geteuid` has no preconditions and always succeeds.
    let euid = unsafe { libc::geteuid() };
    if cred.uid() != euid {
        return Err(ControlClientError::new(
            ControlClientErrorKind::TransportSecurity,
            format!(
                "unix control socket peer uid {} does not match process euid {}",
                cred.uid(),
                euid
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::hmac_signing::{
        control_signing_bytes, decode_control_header, parse_control_json,
    };
    use nexus_common::sha256_hex;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn stop_exchange_discovers_instance_and_posts_signed_control_request() {
        let key = ControlKey::from_bytes(&[7u8; 32]).unwrap();
        let grant_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string();
        let manifest_digest = "b".repeat(64);
        let instance_id = "cccccccccccccccccccccccccccccccc".to_string();
        let exchange_id = "dddddddddddddddddddddddddddddddd";

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server_key = key.clone();
        let server_instance = instance_id.clone();
        let server_grant = grant_id.clone();
        let server_manifest = manifest_digest.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut req_line = String::new();
                reader.read_line(&mut req_line).await.unwrap();
                let path = req_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_string();
                let mut proof_hdr = String::new();
                let mut content_len: usize = 0;
                loop {
                    let mut hdr = String::new();
                    reader.read_line(&mut hdr).await.unwrap();
                    let trimmed = hdr.trim();
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        if k.trim().eq_ignore_ascii_case(CONTROL_PROOF_HEADER) {
                            proof_hdr = v.trim().to_string();
                        } else if k.trim().eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let mut body = vec![0u8; content_len];
                reader.read_exact(&mut body).await.unwrap();

                let proof = decode_control_header(&proof_hdr).unwrap();
                let req_signing = control_signing_bytes(&proof, "POST", &path, &body).unwrap();
                let req_digest = sha256_hex(&req_signing);

                let reply_body = match proof.operation {
                    ProxyControlOperation::Health => serde_json::to_vec(&serde_json::json!({
                        "pluginInterface": 1,
                        "instanceId": server_instance,
                        "protocols": ["anthropic.messages"]
                    }))
                    .unwrap(),
                    ProxyControlOperation::ExchangeStop => {
                        assert_eq!(path, "/nexus/v1/exchange.stop");
                        assert_eq!(proof.instance_id.as_deref(), Some(server_instance.as_str()));
                        let payload = parse_control_json(&body, MAX_BODY_BYTES).unwrap();
                        assert_eq!(payload["exchangeId"], serde_json::json!(exchange_id));
                        assert_eq!(payload["reason"], serde_json::json!("hook_stop"));
                        serde_json::to_vec(&serde_json::json!({
                            "stopped": true,
                            "exchangeId": exchange_id
                        }))
                        .unwrap()
                    }
                    other => panic!("unexpected control op: {other}"),
                };

                let now = system_clock_ms();
                let signed = sign_control(
                    UnsignedControlProof {
                        plugin_interface: PluginInterfaceVersion::V1,
                        direction: ControlDirection::PluginToCore,
                        grant_id: server_grant.clone(),
                        manifest_digest: server_manifest.clone(),
                        request_id: proof.request_id,
                        issued_at_ms: now,
                        expires_at_ms: now + 10_000,
                        nonce: new_proxy_opaque_id(),
                        instance_id: Some(server_instance.clone()),
                        core_epoch: proof.core_epoch,
                        operation: proof.operation,
                        status: Some(200),
                        request_digest: Some(req_digest),
                    },
                    "POST",
                    &path,
                    &reply_body,
                    &server_key,
                )
                .unwrap();

                let mut stream = reader.into_inner();
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}: {}\r\nConnection: close\r\n\r\n",
                    signed.body.len(),
                    CONTROL_PROOF_HEADER,
                    signed.header
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&signed.body).await.unwrap();
                stream.flush().await.unwrap();
            }
        });

        let client = ControlClient::new(ControlClientConfig {
            grant_id,
            manifest_digest,
            endpoint: ControlEndpoint::Http {
                host: "127.0.0.1".into(),
                port,
            },
            core_epoch: 1,
            control_key: key,
            envelope_ttl_ms: 10_000,
            request_timeout_ms: 3_000,
            replay_fence_capacity: 64,
            clock: None,
        })
        .unwrap();

        let res = client
            .stop_exchange(exchange_id, Some("hook_stop"))
            .await
            .expect("stop_exchange must succeed");
        assert_eq!(res["stopped"], serde_json::json!(true));
        assert_eq!(res["exchangeId"], serde_json::json!(exchange_id));
        server.await.unwrap();
    }

    #[test]
    fn generic_slot_marks_account_bound_route_fail_closed_while_leaving_legacy_unchanged() {
        let base_client = ControlClient::new(ControlClientConfig {
            grant_id: "11".repeat(16),
            manifest_digest: "22".repeat(32),
            endpoint: ControlEndpoint::Http {
                host: "127.0.0.1".into(),
                port: 1,
            },
            core_epoch: 1,
            control_key: ControlKey::from_bytes(&[0x5a; 32]).unwrap(),
            envelope_ttl_ms: 10_000,
            request_timeout_ms: 3_000,
            replay_fence_capacity: 64,
            clock: None,
        })
        .unwrap();

        let with_account = serde_json::json!({
            "binding": { "bindingId": "aa", "accountRef": "acc_example" }
        });
        let without_account = serde_json::json!({
            "binding": { "bindingId": "aa", "accountRef": null }
        });

        let legacy_out = base_client.prepare_binding_payload(&with_account);
        assert!(legacy_out["binding"].get("failMode").is_none());

        let generic_client = base_client.with_generic_slot(true);
        let generic_bound = generic_client.prepare_binding_payload(&with_account);
        assert_eq!(generic_bound["binding"]["failMode"], "closed");

        let generic_unbound = generic_client.prepare_binding_payload(&without_account);
        assert!(generic_unbound["binding"].get("failMode").is_none());
    }

    #[tokio::test]
    async fn health_discover_supports_legacy_extra_field_and_negotiated_capabilities() {
        async fn run_mode(mode: &'static str) -> HealthResponse {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let grant_id = "11".repeat(16);
            let manifest_digest = "22".repeat(32);
            let instance_id = "33".repeat(16);
            let key = ControlKey::from_bytes(&[0x42; 32]).unwrap();

            let (sg, sm, si, sk) = (
                grant_id.clone(),
                manifest_digest.clone(),
                instance_id.clone(),
                key.clone(),
            );
            let expected_reqs = if mode == "extra_field" || mode == "legacy_3field" || mode == "negotiated" {
                2
            } else {
                1
            };
            let server = tokio::spawn(async move {
                for _ in 0..expected_reqs {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(socket);
                    let mut content_len = 0usize;
                    let mut proof_header = String::new();
                    let mut path = String::new();
                    loop {
                        let mut line = String::new();
                        let n = reader.read_line(&mut line).await.unwrap();
                        if n == 0 || line == "\r\n" {
                            break;
                        }
                        if path.is_empty() {
                            let parts: Vec<&str> = line.split_whitespace().collect();
                            path = parts[1].to_string();
                        } else if let Some((k, v)) = line.split_once(':') {
                            if k.eq_ignore_ascii_case("content-length") {
                                content_len = v.trim().parse().unwrap();
                            } else if k.eq_ignore_ascii_case(CONTROL_PROOF_HEADER) {
                                proof_header = v.trim().to_string();
                            }
                        }
                    }
                    let mut body = vec![0u8; content_len];
                    reader.read_exact(&mut body).await.unwrap();
                    let req_val: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let wants_caps = req_val.get("includeCapabilities") == Some(&serde_json::json!(true));
                    let proof = decode_control_header(&proof_header).unwrap();
                    let req_signing = control_signing_bytes(&proof, "POST", &path, &body).unwrap();
                    let req_digest = sha256_hex(&req_signing);
                    let req_id = proof.request_id;

                    let (status, status_line, reply_body) = match (mode, wants_caps) {
                        ("legacy_3field", true) => (
                            400u16,
                            "400 Bad Request",
                            serde_json::to_vec(&serde_json::json!({
                                "error": { "code": "proxy_protocol_invalid" }
                            }))
                            .unwrap(),
                        ),
                        ("legacy_3field", false) => (
                            200u16,
                            "200 OK",
                            serde_json::to_vec(&serde_json::json!({
                                "pluginInterface": 1,
                                "instanceId": si,
                                "protocols": ["anthropic.messages"]
                            }))
                            .unwrap(),
                        ),
                        ("extra_field", true) => (
                            400u16,
                            "400 Bad Request",
                            serde_json::to_vec(&serde_json::json!({
                                "error": { "code": "proxy_protocol_invalid" }
                            }))
                            .unwrap(),
                        ),
                        ("extra_field", false) => (
                            200u16,
                            "200 OK",
                            serde_json::to_vec(&serde_json::json!({
                                "pluginInterface": 1,
                                "instanceId": si,
                                "protocols": ["anthropic.messages"],
                                "futureField": "ignored"
                            }))
                            .unwrap(),
                        ),
                        ("negotiated", false) => (
                            200u16,
                            "200 OK",
                            serde_json::to_vec(&serde_json::json!({
                                "pluginInterface": 1,
                                "instanceId": si,
                                "protocols": ["anthropic.messages"]
                            }))
                            .unwrap(),
                        ),
                        ("negotiated", true) => (
                            200u16,
                            "200 OK",
                            serde_json::to_vec(&serde_json::json!({
                                "pluginInterface": 1,
                                "instanceId": si,
                                "protocols": ["anthropic.messages"],
                                "capabilities": { "rawStream": true, "bodyHooks": false }
                            }))
                            .unwrap(),
                        ),
                        _ => unreachable!(),
                    };

                    let now = system_clock_ms();
                    let signed = sign_control(
                        UnsignedControlProof {
                            plugin_interface: PluginInterfaceVersion::V1,
                            direction: ControlDirection::PluginToCore,
                            grant_id: sg.clone(),
                            manifest_digest: sm.clone(),
                            request_id: req_id,
                            issued_at_ms: now,
                            expires_at_ms: now + 10_000,
                            nonce: new_proxy_opaque_id(),
                            instance_id: Some(si.clone()),
                            core_epoch: 1,
                            operation: ProxyControlOperation::Health,
                            status: Some(status),
                            request_digest: Some(req_digest),
                        },
                        "POST",
                        &path,
                        &reply_body,
                        &sk,
                    )
                    .unwrap();

                    let mut stream = reader.into_inner();
                    let head = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}: {}\r\nConnection: close\r\n\r\n",
                        signed.body.len(),
                        CONTROL_PROOF_HEADER,
                        signed.header
                    );
                    stream.write_all(head.as_bytes()).await.unwrap();
                    stream.write_all(&signed.body).await.unwrap();
                    stream.flush().await.unwrap();
                }
            });

            let client = ControlClient::new(ControlClientConfig {
                grant_id,
                manifest_digest,
                endpoint: ControlEndpoint::Http {
                    host: "127.0.0.1".into(),
                    port,
                },
                core_epoch: 1,
                control_key: key,
                envelope_ttl_ms: 10_000,
                request_timeout_ms: 3_000,
                replay_fence_capacity: 64,
                clock: None,
            })
            .unwrap();
            let mut health = client.health_discover().await.expect("health_discover must succeed");
            if health.capabilities.is_none() {
                health.capabilities = client.probe_health_capabilities(&health.instance_id).await;
            }
            server.await.unwrap();
            health
        }

        let legacy = run_mode("legacy_3field").await;
        assert_eq!(legacy.capabilities, None);

        let extra = run_mode("extra_field").await;
        assert_eq!(extra.capabilities, None);

        let negotiated = run_mode("negotiated").await;
        assert_eq!(
            negotiated.capabilities,
            Some(super::super::hmac_signing::ProxyReportedCapabilities {
                raw_stream: true,
                body_hooks: false,
            })
        );
    }
}
