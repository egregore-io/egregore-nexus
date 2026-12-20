//! Antigravity native headed bridge support.
//!
//! Owns Antigravity-specific headed sidecar files: per-runtime bridge directory, session-only
//! `--settings` trust file, launch-local `.agents/plugins/nexus-bridge/` plugin (hooks, MCP, and
//! bus skill), hook/transcript parsers, model reporting, and the native event forwarder.

pub mod approval;
pub mod ask_question;
pub mod bridge;
pub mod codec;
pub mod compaction;
pub mod forwarder;
pub mod hook_adapter;
pub mod input_queue;
pub mod model_reporting;
pub mod model_selection;
pub mod rewind;
pub mod statusline;
pub mod transcript;
