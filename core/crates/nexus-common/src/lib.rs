//! # nexus-common
//!
//! Foundation primitives shared by every Nexus crate: the workspace-wide [`NexusError`] and its
//! mapping to/from [`nexus_contracts::ContractError`], prefixed id generators, the wire clock
//! [`now`], in-band provenance rendering ([`render_nexus`]/[`render_batch`]/[`is_plain_user_dm`]),
//! the figment-loaded [`Config`], and tracing init [`init_tracing`].

pub mod agent_memory;
pub mod config;
pub mod credential;
pub mod error;
pub mod ids;
pub mod input_receipt;
pub mod log;
pub mod presence;
pub mod process_ids;
pub mod provenance;
pub mod systemd_scope;
pub mod time;

pub use agent_memory::{
    agent_memory_settings_path, default_harness_memory_overrides, format_systemd_memory_property,
    parse_systemd_memory_bytes, persist_agent_memory_settings,
    persist_agent_memory_settings_with_replace, read_agent_memory_settings,
    validate_launch_env_entry, AgentMemoryDefaults, AgentMemoryOverride, AgentMemorySettings,
    AgentMemorySettingsResponse, AgentMemorySettingsUpdate, GlobalMemorySettings,
    HarnessMemoryOverride, MemoryProfileOverride, ResolvedAgentMemory, ScopeMemoryLimits,
    AGENT_MEMORY_SETTINGS_FILE, APPLY_POLICY_NEXT_NATURAL_RESTART, DEFAULT_AGENT_MEMORY_HIGH,
    DEFAULT_AGENT_MEMORY_MAX, DEFAULT_AGY_GOGC, DEFAULT_AGY_GOMEMLIMIT, MIN_FINITE_MEMORY_BYTES,
};

pub use config::{
    gateway_projection_delivery_mode_path, persist_gateway_projection_delivery_mode,
    read_gateway_projection_delivery_mode, resolve_nexus_home, Config,
    GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode, HookGatewayMode,
};
pub use credential::hash_runtime_credential;
pub use error::NexusError;
pub use ids::{
    new_binding_id, new_message_id, new_project_id, new_session_id, new_source_token, new_thread_id,
};
pub use log::init_tracing;
pub use process_ids::RuntimeProcessIds;
pub use provenance::{
    is_plain_user_dm, parse_outbound, render_batch, render_batch_for, render_identified_input_for,
    render_injected_turn_for, render_nexus, OutboundMsg, OutboundTarget,
};
pub use time::now;
