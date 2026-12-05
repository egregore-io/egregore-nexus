//! Nexus Proxy Control v1 wire codec, authenticated client, and lease/witness supervisor
//! (T-1010 Slice 2).
//!
//! Strictly implements `schemas/v1/protocol.json` and `docs/control-v1.md`.
//! Contains NO model HTTP listener, NO prompt/response body rewriting, NO PACT writes, and
//! enables NO native proxy activation by default.

pub mod client;
pub mod hmac_v1;
pub mod supervisor;

pub use client::{ControlClient, ControlClientConfig, ControlClientError, ControlClientErrorKind};
pub use hmac_v1::{
    control_signing_bytes, decode_control_header, encode_control_header,
    extract_control_header_from_map, extract_single_control_header, is_valid_digest,
    is_valid_identifier, is_valid_opaque_id, parse_control_json, sign_control,
    validate_control_payload, verify_control, ControlBinding, ControlDescriptor, ControlDirection,
    ControlEndpoint, ControlKey, ControlManifest, ControlProof, ControlReplayFence,
    ControlRetireReason, ControlWitness, ExpectedControlContext, HealthResponse, LaunchAck,
    LaunchRequest, ModelListenerEndpoint, ProxyControlError, RebindAck, RebindRequest, RenewAck,
    RenewRequest, RetireAck, RetireRequest, SignedControlMessage, TurnBoundaryAck,
    TurnBoundaryRequest, UnsignedControlProof, VerifiedControlMessage, WitnessAckRequest,
    WitnessAckResponse, WitnessNextRequest, WitnessNextResponse, CONTROL_PROOF_HEADER,
    CONTROL_PROTOCOL_SHA256, DEFAULT_REPLAY_FENCE_CAPACITY, MAX_BODY_BYTES, MAX_CLOCK_SKEW_MS,
    MAX_ENVELOPE_LIFETIME_MS, MAX_PROOF_BYTES, MAX_PROOF_HEADER_LEN, MAX_REPLAY_FENCE_CAPACITY,
    MAX_SAFE_INTEGER,
};
pub use supervisor::{
    native_birth_witness_digest, IssuedProxyRouteGuard, LaunchProxyRouteParams,
    PreparedProxyLaunch, ProxySupervisor, ProxySupervisorConfig, ProxySupervisorError,
    RebindProxyRouteParams, DEFAULT_CONTROL_REQUEST_TIMEOUT_MS, DEFAULT_LEASE_RENEWAL_INTERVAL_MS,
    DEFAULT_LEASE_TTL_MS, DEFAULT_WITNESS_DEADLINE_MS, DEFAULT_WITNESS_POLL_WAIT_MS,
};
