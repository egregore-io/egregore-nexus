//! Claude native headed bridge support.
//!
//! This module owns Claude-specific headed sidecar files: a launch-local bridge directory, hook
//! settings, and later the transcript/message-delta forwarder. It is intentionally harness-local;
//! it does not add daemon RPC, WebSocket, Unix-socket, or gateway control surfaces.

pub mod bridge;
pub mod catalog_cache;
pub mod codec;
pub mod compaction;
pub mod content;
pub mod fork;
pub mod forwarder;
pub mod hook_adapter;
pub mod hooks;
pub mod input_recovery;
pub mod message_delta;
pub mod model_catalog;
pub mod model_reporting;
pub mod model_switch;
pub mod receipt;
pub mod response_usage;
pub mod resume;
pub mod statusline;
pub mod statusline_capture;
pub mod transcript;
pub mod transcript_watch;
pub mod turn_observation;
