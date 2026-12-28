//! Minimal cross-platform per-agent PTY multiplexer built on `portable-pty` and
//! `alacritty_terminal`.
//!
//! Each headed runtime lives inside its own `nexus mux-host` process holding the
//! PTY master FD, authoritative VT grid, and bounded scrollback. The daemon and
//! attached terminals connect over a local length-prefixed socket (Unix domain
//! socket on Linux/macOS, Named Pipe on Windows) using atomic `Snapshot + live
//! Output` streams.

pub mod client;
pub mod error;
pub mod host;
pub mod manifest;
pub mod protocol;
pub mod spawn;
pub mod transport;
pub mod vt;

pub use client::{
    probe_canonical_owner, FencedInputOutcome, MuxClient, MuxHello, MuxInitialSnapshot,
    MuxOwnerProbe, MuxStreamEvent,
};
pub use error::MuxError;
pub use host::{
    filter_viewer_ctrl_c, run_mux_host, run_mux_host_from_args, MuxHostConfig, ViewerCtrlCRule,
};
pub use manifest::{
    list_manifests, manifest_path, mux_socket_path, read_manifest, remove_manifest,
    safe_session_id, write_manifest, MuxManifest,
};
pub use protocol::{
    bytes_contain_key_input, read_client_frame, read_host_frame, read_host_frame_for_version,
    read_legacy_host_frame, write_client_frame, write_host_frame, write_host_frame_for_version,
    write_legacy_host_frame, ClientFrame, ClientRole, HostFrame, ScreenState, MAX_FRAME_LEN,
};
#[doc(hidden)]
pub use spawn::{build_detached_command_args, build_detached_command_args_with_limits};
pub use spawn::{spawn_detached_mux_host, SpawnMuxRequest};
pub use transport::{probe_socket_owner, SocketOwnerProbe};
pub use vt::MuxScreen;

/// Wire protocol version negotiated between `nexus mux-host` and clients.
pub const PROTOCOL_VERSION: u32 = 2;

/// Legacy v1 wire protocol version retained solely for explicit read/human-attach compatibility
/// with surviving pre-upgrade `mux-host` processes (automated fenced writes fail closed).
pub const LEGACY_PROTOCOL_VERSION: u32 = 1;

/// Default headless PTY width (columns) when no active driver is attached.
pub const DEFAULT_COLS: u16 = 200;

/// Default headless PTY height (rows) when no active driver is attached.
pub const DEFAULT_ROWS: u16 = 50;

/// Minimum PTY width (columns) a `Driver` client is permitted to resize an agent PTY to.
/// Prevents narrow/mobile clients (e.g. 61x25) from shrinking the agent composer off-screen.
pub const MIN_DRIVER_COLS: u16 = 100;

/// Minimum PTY height (rows) a `Driver` client is permitted to resize an agent PTY to.
pub const MIN_DRIVER_ROWS: u16 = 30;

/// Environment variable overriding the detached PTY width (columns).
pub const DETACHED_PTY_COLS_ENV: &str = "NEXUS_DETACHED_PTY_COLS";

/// Environment variable overriding the detached PTY height (rows).
pub const DETACHED_PTY_ROWS_ENV: &str = "NEXUS_DETACHED_PTY_ROWS";

/// Resolve the sane detached PTY geometry (`(cols, rows)`), configurable via
/// `NEXUS_DETACHED_PTY_COLS` and `NEXUS_DETACHED_PTY_ROWS` and clamped to at least
/// `(MIN_DRIVER_COLS, MIN_DRIVER_ROWS)`.
pub fn detached_pty_size() -> (u16, u16) {
    let cols = std::env::var(DETACHED_PTY_COLS_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(DEFAULT_COLS)
        .max(MIN_DRIVER_COLS);
    let rows = std::env::var(DETACHED_PTY_ROWS_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(DEFAULT_ROWS)
        .max(MIN_DRIVER_ROWS);
    (cols, rows)
}

/// Default bounded scrollback history retained per agent inside `mux-host`.
pub const DEFAULT_SCROLLBACK_LINES: usize = 10_000;

/// Default number of scrollback lines serialized on initial viewer attach.
pub const DEFAULT_SNAPSHOT_SCROLLBACK_LINES: usize = 2_000;
