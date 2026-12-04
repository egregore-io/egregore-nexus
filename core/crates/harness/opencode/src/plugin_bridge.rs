//! OpenCode-owned plugin bridge constants, error formatting, and model/telemetry re-exports.

pub use nexus_agent::adapter::opencode::native::selected_model;
pub use nexus_agent::adapter::opencode::telemetry::OpenCodeTelemetry;

/// Model reporting backend identifier for the headed OpenCode plugin bridge.
pub const MODEL_BACKEND: &str = "opencode.plugin";
/// Prefix used when serializing structured provider errors returned by the OpenCode plugin.
pub const PROVIDER_ERROR_PREFIX: &str = "__nexus_opencode_provider_error__:";

pub const ERR_BRIDGE_NOT_ALIVE: &str = "opencode plugin bridge is not alive";
pub const ERR_COMPLETION_CHANNEL_CLOSED: &str = "opencode plugin bridge completion channel closed";
pub const ERR_TURN_TIMED_OUT: &str = "opencode plugin turn timed out";
pub const ERR_MISSING_INPUT_RECEIPT: &str =
    "opencode completed without a captured native input receipt";
pub const ERR_INPUT_RECEIPT_TIMED_OUT: &str =
    "OpenCode did not record the input id within the settle window";
pub const ERR_INPUT_RECEIPT_MISSING: &str = "OpenCode completed without a native input receipt";
pub const ERR_TURN_FAILED: &str = "opencode plugin turn failed";

/// Format an I/O error raised while starting the OpenCode plugin loopback server.
pub fn format_bridge_io_error(err: &std::io::Error) -> String {
    format!("opencode plugin bridge io error: {err}")
}

/// Classify a structured provider error serialized with [`PROVIDER_ERROR_PREFIX`].
pub fn classify_provider_error(
    recipient: &nexus_contracts::ids::SessionId,
    error: &str,
) -> Option<nexus_contracts::ports::InjectError> {
    let payload = error.strip_prefix(PROVIDER_ERROR_PREFIX)?;
    let payload: serde_json::Value = serde_json::from_str(payload).ok()?;
    nexus_agent::adapter::opencode::classify_opencode_provider_error_payload(
        &payload,
        "opencode_plugin_bridge",
    )
    .map(|error| error.into_inject_error(recipient))
}
