//! Authenticated Control v1 client over owner-private Unix domain sockets and strict
//! loopback HTTP (`127.0.0.1`).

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
use nexus_contracts::{
    PluginInterfaceVersion, ProxyControlOperation, ProxyControlRefusalCode, ProxyErrorCode,
};
use serde::Serialize;
use serde_json::Value;
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;

use super::hmac_v1::{
    decode_control_header, extract_control_header_from_map, is_valid_digest, is_valid_opaque_id,
    parse_refusal_code, sign_control, verify_control, ControlDirection, ControlEndpoint,
    ControlKey, ControlReplayFence, ExpectedControlContext, HealthResponse, LaunchAck,
    LaunchRequest, ProxyControlError, RebindAck, RebindRequest, RenewAck, RenewRequest, RetireAck,
    RetireRequest, TurnBoundaryAck, TurnBoundaryRequest, UnsignedControlProof, WitnessAckRequest,
    WitnessAckResponse, WitnessNextRequest, WitnessNextResponse, CONTROL_PROOF_HEADER,
    DEFAULT_REPLAY_FENCE_CAPACITY, MAX_BODY_BYTES, MAX_ENVELOPE_LIFETIME_MS,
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
    pub expected_instance_id: Option<String>,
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
            .field("expected_instance_id", &self.expected_instance_id)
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
    DescriptorMismatch,
    TransportSecurity,
    TransportUnavailable,
    InvalidConfig,
}

/// Error returned by [`ControlClient`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlClientError {
    pub kind: ControlClientErrorKind,
    pub detail: String,
    pub reply_instance_id: Option<String>,
}

impl ControlClientError {
    pub fn new(kind: ControlClientErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
            reply_instance_id: None,
        }
    }

    pub fn with_instance_id(mut self, instance_id: Option<String>) -> Self {
        self.reply_instance_id = instance_id;
        self
    }

    pub fn to_proxy_error_code(&self) -> ProxyErrorCode {
        match &self.kind {
            ControlClientErrorKind::Codec(code) | ControlClientErrorKind::Refusal { code, .. } => {
                code.to_proxy_error_code()
            }
            ControlClientErrorKind::DescriptorMismatch
            | ControlClientErrorKind::TransportSecurity => ProxyErrorCode::ProxyRouteUnenforceable,
            ControlClientErrorKind::TransportUnavailable
            | ControlClientErrorKind::InvalidConfig => ProxyErrorCode::ProxyUnavailable,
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
    expected_instance_id: Mutex<Option<String>>,
    replay_fence: Mutex<ControlReplayFence>,
    envelope_ttl_ms: u64,
    request_timeout_ms: u64,
    clock: ControlClock,
}

impl fmt::Debug for ControlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlClient")
            .field("grant_id", &self.grant_id)
            .field("manifest_digest", &self.manifest_digest)
            .field("endpoint", &self.endpoint)
            .field("core_epoch", &self.core_epoch)
            .field("control_key", &self.control_key)
            .field("expected_instance_id", &self.expected_instance_id())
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
        if let Some(id) = config.expected_instance_id.as_deref() {
            if !is_valid_opaque_id(id) {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::InvalidConfig,
                    "expected_instance_id must be a 32-char lowercase hex opaqueId",
                ));
            }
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
            expected_instance_id: Mutex::new(config.expected_instance_id),
            replay_fence: Mutex::new(replay_fence),
            envelope_ttl_ms: ttl_ms,
            request_timeout_ms: timeout_ms,
            clock,
        })
    }

    pub fn grant_id(&self) -> &str {
        &self.grant_id
    }

    pub fn manifest_digest(&self) -> &str {
        &self.manifest_digest
    }

    pub fn core_epoch(&self) -> u64 {
        self.core_epoch
    }

    pub fn endpoint(&self) -> &ControlEndpoint {
        &self.endpoint
    }

    pub fn expected_instance_id(&self) -> Option<String> {
        self.expected_instance_id
            .lock()
            .expect("expected_instance_id mutex")
            .clone()
    }

    pub fn now_ms(&self) -> u64 {
        (self.clock)()
    }

    /// Pin an already-known `instanceId` (for example after loading durable state).
    pub fn set_expected_instance_id(&self, instance_id: String) -> Result<(), ControlClientError> {
        if !is_valid_opaque_id(&instance_id) {
            return Err(ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "instance_id must be a 32-char lowercase hex opaqueId",
            ));
        }
        *self
            .expected_instance_id
            .lock()
            .expect("expected_instance_id mutex") = Some(instance_id);
        Ok(())
    }

    /// Perform an authenticated `health` exchange allowing discovery of the plugin's `instanceId`
    /// bound strictly to this pending request.
    pub async fn health_discover(&self) -> Result<HealthResponse, ControlClientError> {
        self.health_inner(true).await
    }

    /// Perform an authenticated `health` check pinned to the currently known `instanceId`.
    pub async fn health(&self) -> Result<HealthResponse, ControlClientError> {
        self.health_inner(false).await
    }

    async fn health_inner(
        &self,
        allow_discovery: bool,
    ) -> Result<HealthResponse, ControlClientError> {
        let pinned = if allow_discovery {
            None
        } else {
            Some(self.require_instance_id()?)
        };
        let req_id = new_proxy_opaque_id();
        let (reply_proof, payload) = self
            .execute_raw(
                ProxyControlOperation::Health,
                &req_id,
                pinned.clone(),
                b"{}",
                self.request_timeout_ms,
            )
            .await?;
        let resp: HealthResponse = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode health response: {err}"),
            )
        })?;
        if resp.plugin_interface != 1 {
            return Err(ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                "health response pluginInterface must be 1",
            ));
        }
        let header_instance = reply_proof.instance_id.ok_or_else(|| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                "health reply missing instanceId",
            )
        })?;
        if resp.instance_id != header_instance {
            return Err(ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyAuthFailed),
                "health response instanceId does not match authenticated header instanceId",
            ));
        }
        if let Some(expected) = pinned.as_deref() {
            if resp.instance_id != expected {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyInstanceChanged),
                    "health response instanceId changed unexpectedly",
                ));
            }
        } else {
            *self
                .expected_instance_id
                .lock()
                .expect("expected_instance_id mutex") = Some(resp.instance_id.clone());
        }
        Ok(resp)
    }

    /// Reserve and launch a pre-spawn route binding on the plugin, verifying exact binding ID,
    /// instance ID, and `(protocol, routeSuffix)` descriptor equality before returning.
    pub async fn launch(&self, req: &LaunchRequest) -> Result<LaunchAck, ControlClientError> {
        self.launch_with_request_id(&new_proxy_opaque_id(), req)
            .await
    }

    pub async fn launch_with_request_id(
        &self,
        request_id: &str,
        req: &LaunchRequest,
    ) -> Result<LaunchAck, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (reply_proof, payload) = self
            .execute_raw(
                ProxyControlOperation::Launch,
                request_id,
                Some(expected_instance.clone()),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let ack: LaunchAck = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode launch ack: {err}"),
            )
        })?;
        if ack.binding_id != req.binding.binding_id
            || ack.instance_id != expected_instance
            || reply_proof.instance_id.as_deref() != Some(ack.instance_id.as_str())
            || ack.descriptor.protocol != req.protocol
            || ack.descriptor.route_suffix != req.route_suffix
            || ack.descriptor.validate().is_err()
        {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "launch acknowledgement binding, instance, or descriptor does not match pending launch",
            ));
        }
        Ok(ack)
    }

    pub async fn renew(&self, req: &RenewRequest) -> Result<RenewAck, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::Renew,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let ack: RenewAck = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode renew ack: {err}"),
            )
        })?;
        if ack.binding_id != req.binding_id {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "renew ack bindingId does not match request",
            ));
        }
        Ok(ack)
    }

    pub async fn rebind(&self, req: &RebindRequest) -> Result<RebindAck, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::Rebind,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let ack: RebindAck = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode rebind ack: {err}"),
            )
        })?;
        if ack.binding_id != req.binding.binding_id
            || ack.first_request_witness_id != req.first_request_witness_id
        {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "rebind ack bindingId or firstRequestWitnessId does not match request",
            ));
        }
        Ok(ack)
    }

    pub async fn retire(&self, req: &RetireRequest) -> Result<RetireAck, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::Retire,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let ack: RetireAck = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode retire ack: {err}"),
            )
        })?;
        if ack.binding_id != req.binding_id || !ack.retired {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "retire ack bindingId mismatch or retired != true",
            ));
        }
        Ok(ack)
    }

    pub async fn witness_next(
        &self,
        req: &WitnessNextRequest,
    ) -> Result<WitnessNextResponse, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let timeout_ms = self
            .request_timeout_ms
            .max(req.wait_ms.saturating_add(2_000));
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::WitnessNext,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                timeout_ms,
            )
            .await?;
        let resp: WitnessNextResponse = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode witness.next response: {err}"),
            )
        })?;
        if resp.binding_id != req.binding_id {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "witness.next response bindingId does not match request",
            ));
        }
        if let Some(witness) = &resp.witness {
            if witness.binding_id != req.binding_id {
                return Err(ControlClientError::new(
                    ControlClientErrorKind::DescriptorMismatch,
                    "witness.bindingId does not match requested bindingId",
                ));
            }
        }
        Ok(resp)
    }

    pub async fn witness_ack(
        &self,
        req: &WitnessAckRequest,
    ) -> Result<WitnessAckResponse, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::WitnessAck,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let resp: WitnessAckResponse = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode witness.ack response: {err}"),
            )
        })?;
        if resp.binding_id != req.binding_id
            || resp.witness_id != req.witness_id
            || !resp.acknowledged
        {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "witness.ack response does not match request",
            ));
        }
        Ok(resp)
    }

    pub async fn turn_boundary(
        &self,
        req: &TurnBoundaryRequest,
    ) -> Result<TurnBoundaryAck, ControlClientError> {
        let expected_instance = self.require_instance_id()?;
        let body = serialize_json(req)?;
        let (_, payload) = self
            .execute_raw(
                ProxyControlOperation::TurnBoundary,
                &new_proxy_opaque_id(),
                Some(expected_instance),
                &body,
                self.request_timeout_ms,
            )
            .await?;
        let ack: TurnBoundaryAck = serde_json::from_value(payload).map_err(|err| {
            ControlClientError::new(
                ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
                format!("decode turn.boundary response: {err}"),
            )
        })?;
        if ack.boundary_id != req.boundary_id || !ack.accepted {
            return Err(ControlClientError::new(
                ControlClientErrorKind::DescriptorMismatch,
                "turn.boundary ack does not match request",
            ));
        }
        Ok(ack)
    }

    fn require_instance_id(&self) -> Result<String, ControlClientError> {
        self.expected_instance_id().ok_or_else(|| {
            ControlClientError::new(
                ControlClientErrorKind::InvalidConfig,
                "plugin instanceId is not yet discovered via authenticated health",
            )
        })
    }

    async fn execute_raw(
        &self,
        operation: ProxyControlOperation,
        request_id: &str,
        expected_instance_id: Option<String>,
        body: &[u8],
        timeout_ms: u64,
    ) -> Result<(super::hmac_v1::ControlProof, Value), ControlClientError> {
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
                instance_id: expected_instance_id.clone(),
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
        let decoded_instance = decode_control_header(header_val)
            .ok()
            .and_then(|p| p.instance_id);

        let expected = ExpectedControlContext {
            direction: ControlDirection::PluginToCore,
            grant_id: self.grant_id.clone(),
            manifest_digest: self.manifest_digest.clone(),
            core_epoch: self.core_epoch,
            instance_id: expected_instance_id,
            allow_health_discovery: false,
            request_id: Some(signed.proof.request_id.clone()),
            request_digest: Some(signed.message_digest.clone()),
        };

        let verify_now_ms = (self.clock)();
        let verified = {
            let mut fence = self.replay_fence.lock().expect("replay_fence mutex");
            verify_control(
                header_val,
                "POST",
                path,
                Some(status_u16),
                &raw_body,
                &self.control_key,
                &expected,
                verify_now_ms,
                &mut fence,
            )
            .map_err(|err| ControlClientError::from(err).with_instance_id(decoded_instance))?
        };

        if status_u16 >= 400 {
            let code = parse_refusal_code(&verified.payload)?;
            return Err(ControlClientError::new(
                ControlClientErrorKind::Refusal {
                    status: status_u16,
                    code,
                },
                format!("plugin refused control {operation} with {code}"),
            )
            .with_instance_id(verified.proof.instance_id.clone()));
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
        let _ = conn.await;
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

fn serialize_json<T: Serialize>(value: &T) -> Result<Vec<u8>, ControlClientError> {
    serde_json::to_vec(value).map_err(|err| {
        ControlClientError::new(
            ControlClientErrorKind::Codec(ProxyControlRefusalCode::ProxyProtocolInvalid),
            format!("serialize control JSON: {err}"),
        )
    })
}
