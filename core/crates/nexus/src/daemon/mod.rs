//! The daemon side of the `nexus` binary: [`AppState`] wiring, the store-backed command worker, the
//! shared request router [`routing`], and local harness process management.
//!
//! [`routing`]: routing::route_request
//! [`AppState`]: app::AppState

pub mod acp_channel_socket;
pub(crate) mod acp_turn_dispatch;
pub mod activity_liveness;
mod adopted_idle;
pub mod agent_session_materializer;
pub mod antigravity_native_forwarder;
pub mod account_launch;
pub mod app;
pub mod approval_mode;
pub mod auth_sign_in;
pub mod authoritative_idle;
pub mod auto_reply;
mod boot_readiness;
mod bus_paste_recovery;
pub mod claude_native_forwarder;
pub mod delivery_confirmation;
pub mod delivery_timeline;
pub mod claude_resume_harvest;
pub mod command_worker;
mod consumer_bus;
pub mod daemon_ipc;
pub(crate) mod device_authority;
mod elicitation_content;
pub mod gateway_agent_hook;
pub mod gateway_hook_bridge;
pub mod handle_binding;
pub mod gateway_projection_backlog;
pub mod gateway_stream_socket;
pub mod projection_state_resync;
pub mod harness_launch;
pub mod headed_acp;
pub mod hermes_gateway;
pub mod hermes_native_forwarder;
pub mod home_isolation;
pub mod hook_decisions;
pub mod idle;
pub mod input_priority;
pub mod interrupted_prompt;
pub mod launch_config;
pub mod lifecycle;
pub mod mcp_hub_client;
pub mod memory;
pub mod peer_delivery_failure;
mod model_reporting;
pub mod native_forwarder;
mod native_model_state;
pub mod opencode_native_forwarder;
pub mod opencode_plugin_bridge;
pub mod plugin_manager;
pub mod plugin_runtime;
pub mod proc_workers;
pub mod process_guard;
pub mod process_identity;
pub mod process_ledger;
pub mod prompt_timing;
pub mod proxy_control;
pub mod pty_reply_reader;
pub mod pty_supervisor;
pub mod pty_transport;
pub mod external_holder;
pub mod preferred_mode;
pub mod quota_exhausted;
pub mod retention_policy;
pub mod routed_acp_sessions;
pub mod routing;
pub mod routing_turn_exec;
pub(crate) mod runtime_revive_gate;
pub mod services;
pub mod session_key_proof;
pub mod session_mint;
pub mod session_mint_checkpoint;
pub mod workspace_cwd;
pub mod slash_commands;
pub mod wedge_check;
mod source_wake;
pub mod stream_raw_writer;
pub mod subagents;
pub(crate) mod system_identities;
pub mod terminal_socket;
pub mod transcript_archive;
mod unsubmitted_paste;
#[cfg(windows)]
mod windows_shutdown;

pub use app::{AppState, WsSink};
// Keep the pre-v0.1 module/function paths source-compatible while routing internals use the
// unambiguous `routing::route_request` names.
pub use routing as dispatch;
pub use routing::{dispatch, route_request};
