//! Hermes-owned gateway bridge listener binding, constants, error helpers, and model re-exports.

#[cfg(unix)]
use std::fs;
#[cfg(windows)]
use std::net::{TcpListener, TcpStream};
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;

pub use nexus_agent::adapter::hermes::native::{
    configured_model, session_context, session_quota, session_usage,
};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;

#[cfg(unix)]
pub type BridgeListener = UnixListener;
#[cfg(unix)]
pub type BridgeStream = UnixStream;

#[cfg(windows)]
pub type BridgeListener = TcpListener;
#[cfg(windows)]
pub type BridgeStream = TcpStream;

/// Model reporting backend identifier for the headed Hermes gateway bridge.
pub const MODEL_BACKEND: &str = "hermes.gateway";

/// Reason returned when Hermes input is deferred behind a running turn.
pub const TURN_RUNNING_DEFER_REASON: &str =
    "Hermes turn is still running; Hermes has no native queue and new input would interrupt it";

pub const ERR_DELIVERY_GUARD_MISSING: &str = "Hermes delivery guard must be owned";

pub const WARN_TURN_READINESS_TIMEOUT: &str = "Hermes provider turn exceeded lane-readiness timeout; releasing queued delivery without revoking context acceptance";

pub const ERR_NO_SUBSCRIBED_ADAPTER: &str = "Hermes gateway bridge has no subscribed adapter";

pub const ERR_PROCESSING_START_TIMED_OUT: &str = "Hermes gateway bridge processing start timed out";

pub const ERR_PROCESSING_RECEIPT_ID_MISSING: &str =
    "the Hermes processing record did not contain the input id";

pub fn bridge_thread_name(session: &SessionId) -> String {
    format!("nexus-hermes-bridge-{}", session.0)
}

pub fn bridge_client_thread_name(session: &SessionId) -> String {
    format!("nexus-hermes-bridge-client-{}", session.0)
}

pub fn spawn_thread_error(err: impl std::fmt::Display) -> NexusError {
    NexusError::Store(format!("spawn Hermes bridge thread: {err}"))
}

pub fn worker_panic_error(err: impl std::fmt::Display) -> String {
    format!("Hermes bridge worker panicked: {err}")
}

pub fn write_failed_error(err: impl std::fmt::Display) -> String {
    format!("Hermes gateway bridge write failed: {err}")
}

pub fn flush_failed_error(err: impl std::fmt::Display) -> String {
    format!("Hermes gateway bridge flush failed: {err}")
}

#[cfg(unix)]
pub fn bind_bridge_listener(socket_path: &Path) -> Result<(BridgeListener, String), NexusError> {
    if socket_path.exists() {
        let _ = fs::remove_file(socket_path);
    }
    if let Some(parent) = socket_path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| NexusError::Store(format!("create Hermes bridge dir: {e}")))?;
    }
    let listener = BridgeListener::bind(socket_path)
        .map_err(|e| NexusError::Store(format!("bind Hermes bridge socket: {e}")))?;
    Ok((listener, socket_path.to_string_lossy().into_owned()))
}

#[cfg(windows)]
pub fn bind_bridge_listener(_socket_path: &Path) -> Result<(BridgeListener, String), NexusError> {
    let listener = BridgeListener::bind(("127.0.0.1", 0))
        .map_err(|e| NexusError::Store(format!("bind Hermes bridge loopback socket: {e}")))?;
    let address = listener
        .local_addr()
        .map_err(|e| NexusError::Store(format!("read Hermes bridge loopback address: {e}")))?;
    Ok((listener, format!("tcp://{address}")))
}
