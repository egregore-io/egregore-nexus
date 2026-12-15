//! Restored read-only discovery and reduced Control v1 health subset.
//! No registration, launch, lease, witness supervisor or mutation APIs ship here.
pub mod agy_route;
pub mod claude_route;
pub mod client;
pub mod codex_route;
pub mod hermes_route;
pub mod opencode_route;
pub mod pi_route;
pub mod discovery;
pub mod events;
pub mod hmac_v1;
pub mod registration;
pub use client::{ControlClient, ControlClientConfig, ControlClientError, ControlClientErrorKind};
pub use hmac_v1::{
    is_valid_digest, parse_control_json, sign_control, verify_control, ControlDirection,
    ControlEndpoint, ControlKey, ControlManifest, ControlReplayFence, ExpectedControlContext,
    UnsignedControlProof, CONTROL_PROOF_HEADER,
};
