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
pub mod hmac_signing;
pub mod lifecycle;
pub mod policy;
pub mod raw_stream;
pub mod recorder_feed;
pub mod registration;
pub mod route_recovery;
pub mod supervisor;
pub use client::{ControlClient, ControlClientConfig, ControlClientError, ControlClientErrorKind};
pub use hmac_signing::{
    is_valid_digest, parse_control_json, sign_control, verify_control, ControlDirection,
    ControlEndpoint, ControlKey, ControlManifest, ControlReplayFence, ExpectedControlContext,
    UnsignedControlProof, CONTROL_PROOF_HEADER,
};

/// Load optional boot-loaded standing instructions from the session's persisted `LaunchConfig`
/// snapshot and encode them into the `nexus-proxy` Control v1 `standingInstructions` object.
pub fn standing_instructions_for_session(
    nexus_home: &std::path::Path,
    session_id: &str,
) -> Option<serde_json::Value> {
    let sid = nexus_contracts::SessionId(session_id.to_string());
    let cfg = nexus_common::load_launch_config_snapshot(nexus_home, &sid)
        .ok()
        .flatten()?;
    let instr = cfg.instructions?;
    let mut obj = serde_json::Map::new();
    obj.insert("text".to_string(), serde_json::Value::String(instr.text));
    if let Some(sha) = instr.sha256 {
        obj.insert("sha256".to_string(), serde_json::Value::String(sha));
    }
    if let Some(role_id) = instr.role_id {
        obj.insert("roleId".to_string(), serde_json::Value::String(role_id));
    }
    if let Some(project_id) = instr.project_id {
        obj.insert(
            "projectId".to_string(),
            serde_json::Value::String(project_id),
        );
    }
    if let Some(version_tag) = instr.version_tag {
        obj.insert(
            "versionTag".to_string(),
            serde_json::Value::String(version_tag),
        );
    }
    Some(serde_json::Value::Object(obj))
}

/// Attach `standingInstructions` onto a `nexus-proxy` `launch` / `rebind` request payload when the
/// session has boot-loaded standing instructions AND the resulting JSON control body fits within
/// `hmac_signing::MAX_BODY_BYTES`.
///
/// Harnesses already receive their full 64 KiB `LaunchConfig` instructions directly at launch and
/// proxy-side standing-instruction injection is a wire-compat no-op, so omitting an oversized
/// `standingInstructions` field avoids exceeding the 64 KiB Control v1 body cap on max-size
/// instruction payloads without breaking older proxies.
pub fn insert_standing_instructions(
    payload: &mut serde_json::Value,
    nexus_home: &std::path::Path,
    session_id: &str,
) {
    if let Some(si) = standing_instructions_for_session(nexus_home, session_id) {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("standingInstructions".to_string(), si);
            let encoded_len = serde_json::to_vec(obj)
                .map(|buf| buf.len())
                .unwrap_or(usize::MAX);
            if encoded_len > hmac_signing::MAX_BODY_BYTES {
                obj.remove("standingInstructions");
                tracing::debug!(
                    target: "nexus::proxy",
                    event = "proxy.control.standing_instructions_omitted_size",
                    session_id,
                    encoded_len,
                    max_body_bytes = hmac_signing::MAX_BODY_BYTES,
                    "omitting standingInstructions from proxy control payload to stay within MAX_BODY_BYTES"
                );
            }
        }
    }
}
