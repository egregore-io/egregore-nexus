use thiserror::Error;

#[derive(Debug, Error)]
pub enum MuxError {
    #[error("mux io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("mux protocol error: {0}")]
    Protocol(String),

    #[error("mux authentication failed: {0}")]
    Unauthorized(String),

    #[error("unsupported mux protocol version {actual}; expected {expected}")]
    UnsupportedProtocolVersion { expected: u32, actual: u32 },

    #[error("mux connection closed")]
    Closed,

    #[error("mux pty error: {0}")]
    Pty(String),

    #[error("mux spawn error: {0}")]
    Spawn(String),

    #[error("mux host already running for session {session_id} at {socket_path}")]
    HostAlreadyRunning {
        session_id: String,
        socket_path: String,
    },

    #[error("mux session not found: {0}")]
    NotFound(String),

    #[error("mux invalid manifest: {0}")]
    InvalidManifest(String),
}
