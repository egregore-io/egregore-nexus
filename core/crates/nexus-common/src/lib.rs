//! # nexus-common
//!
//! Foundation primitives shared by every Nexus crate: the workspace-wide [`NexusError`] and its
//! mapping to/from [`nexus_contracts::ContractError`], prefixed id generators, the wire clock
//! [`now`], in-band provenance rendering ([`render_nexus`]/[`render_batch`]/[`is_plain_user_dm`]),
//! the figment-loaded [`Config`], and tracing init [`init_tracing`].

pub mod acp_bundle;
pub mod agent_memory;
pub mod config;
pub mod credential;
pub mod error;
pub mod event_catalog;
pub mod ids;
pub mod input_receipt;
pub mod keyring;
pub mod launch_config;
pub mod log;
pub mod mcp_hub;
pub mod mcp_hub_preflight;
pub mod node_identity;
pub mod presence;
pub mod process_ids;
pub mod provenance;
pub mod proxy;
pub mod secret_store;
pub mod systemd_scope;
pub mod time;

pub use agent_memory::{
    agent_memory_settings_path, default_harness_memory_overrides, format_go_mem_limit_bytes,
    format_systemd_memory_property, format_systemd_tasks_max_property, parse_go_mem_limit_bytes,
    parse_systemd_memory_bytes, persist_agent_memory_settings,
    persist_agent_memory_settings_with_replace, read_agent_memory_settings, validate_agent_id,
    validate_agy_go_mem_limit, validate_harness_id, validate_launch_env_entry, validate_tasks_max,
    AgentMemoryAgentResponse, AgentMemoryAgentUpdate, AgentMemoryDefaults, AgentMemoryMode,
    AgentMemoryOverride, AgentMemorySettings, AgentMemorySettingsResponse,
    AgentMemorySettingsUpdate, EffectiveAgentMemoryLimits, GlobalMemorySettings,
    HarnessMemoryOverride, MemoryProfileOverride, ResolvedAgentMemory, ScopeMemoryLimits,
    AGENT_MEMORY_SETTINGS_FILE, APPLY_POLICY_NEXT_NATURAL_RESTART, DEFAULT_AGENT_MEMORY_HIGH,
    DEFAULT_AGENT_MEMORY_MAX, DEFAULT_AGY_GOGC, DEFAULT_AGY_GOMEMLIMIT, MAX_TASKS_MAX,
    MIN_FINITE_MEMORY_BYTES, MIN_TASKS_MAX,
};

pub use config::{
    gateway_projection_delivery_mode_path, persist_gateway_projection_delivery_mode,
    read_gateway_projection_delivery_mode, resolve_nexus_home, user_home_dir, Config,
    GatewayProjectionBacklogConfig, GatewayProjectionDeliveryMode, HookGatewayMode, HooksOwner,
    PeerConfig, DEFAULT_HOOK_CHAIN_TIMEOUT_MS,
};
pub use credential::hash_runtime_credential;
pub use error::NexusError;
pub use event_catalog::{
    archive_month_bucket, check_and_record_binary_snapshot, event_matches_glob, format_rfc3339_ms,
    new_trace_id, parse_time_spec, scrub_json_value, scrub_secrets, truncate_stderr_tail,
    BinarySnapshot, EventCatalogEntry, LogErrorDetail, LogLevel, LogOutcome, StructuredLogRecord,
    DEFAULT_LOG_ARCHIVE_DAYS, DEFAULT_LOG_RETENTION_DAYS, DEFAULT_LOG_WARN_ERROR_RETENTION_DAYS,
    EVENT_CATALOG, LOG_SCHEMA_VERSION, MAX_STDERR_TAIL_BYTES,
};
pub use ids::{
    new_binding_id, new_message_id, new_project_id, new_session_id, new_source_token, new_thread_id,
};
pub use keyring::{
    isolate_child_session_keyring_for_pre_exec, operator_secret_key_desc,
    publish_session_operator_secret, publish_session_operator_secret_by_desc_with_ttl,
    publish_session_operator_secret_with_ttl, read_session_operator_secret,
    remove_session_operator_secret, remove_session_operator_secret_by_desc,
    DEFAULT_OPERATOR_SECRET_KEY_REFRESH_SECS, DEFAULT_OPERATOR_SECRET_KEY_TTL_SECS,
};
#[cfg(target_os = "linux")]
pub use keyring::join_anonymous_session_keyring;
pub use launch_config::{
    clear_spawn_launch_config_read, format_standing_instructions_block,
    launch_config_snapshot_path, load_launch_config_snapshot,
    load_launch_config_snapshot_for_spawn, materialize_managed_launch_skills,
    materialize_standing_instructions_file, merge_standing_instructions_text,
    remove_launch_config_snapshot, save_launch_config_snapshot, take_spawn_launch_config_read,
};
pub use log::{
    clear_structured_log_sink, default_log_mode, default_log_mode_for_channel, emit_structured_log,
    filter_spec_for_mode, init_tracing, init_tracing_with_mode, is_errors_only, log_mode_path,
    persist_log_archive_last_run, persist_log_archive_settings, persist_log_mode,
    read_log_archive_last_run, read_log_archive_settings, read_log_mode,
    read_packaged_release_channel, register_structured_log_sink, regular_dir_bytes,
    release_channel_for_stamp, resolve_effective_log_mode, runtime_log_mode, set_runtime_log_mode,
    structured_log_identity, take_stderr_dropped_count, LogArchiveLastRun, LogArchiveSettings,
    LogMode, StructuredLogSink, DEFAULT_LOG_ARCHIVE_MAX_BYTES, DEFAULT_LOG_ARCHIVE_RETENTION_DAYS,
    DEFAULT_NEXUS_RUST_LOG, DELIVERY_TARGET, LOG_ARCHIVE_SETTINGS_FILE, LOG_ARCHIVE_STATUS_FILE,
    LOG_MODE_FILE, PROXY_TARGET, STRUCTURED_EVENT_TARGET,
};
pub use mcp_hub::{
    is_loopback_http_url, mcp_hub_allow_stub_from_env, mcp_hub_required_from_env,
    replace_file_atomically, write_private_file_atomic, write_private_file_atomic_with_replace,
    McpHubLaunchConfig, DEFAULT_MCP_HUB_URL, MCP_HUB_ADMIN_TOKEN_FILE, MCP_HUB_BROKER_MODE_LIVE,
    MCP_HUB_BROKER_MODE_STUB, MCP_HUB_DISCOVERY_FILE, MCP_HUB_ENTRY_NAME,
    NEXUS_MCP_HUB_ALLOW_STUB_ENV, NEXUS_MCP_HUB_REQUIRED_ENV, NEXUS_MCP_SUPPRESSED_SERVERS_ENV,
    NEXUS_MCP_TOKEN_ENV, NEXUS_MCP_URL_ENV,
};
pub use mcp_hub_preflight::{
    preflight_warm_mcp_hub, McpHubPreflightError, McpHubPreflightOptions, McpHubPreflightResult,
};
pub use node_identity::{
    canonicalize_machine_id, derive_node_id, derive_node_id_from_machine_id,
    parse_canonical_node_uuid, LINUX_MACHINE_ID_PATHS, NEXUS_NODE_ID_NAMESPACE,
    NEXUS_NODE_ID_NAMESPACE_STR,
};
pub use process_ids::{ProcessIdentity, ProcessIdentityProbe, RuntimeProcessIds};
pub use provenance::{
    is_plain_user_dm, parse_outbound, render_batch, render_batch_for, render_identified_input_for,
    render_injected_turn_for, render_nexus, OutboundMsg, OutboundTarget,
};
pub use time::now;

pub use proxy::{
    join_proxy_package_rel_path, new_proxy_opaque_id, normalize_proxy_package_rel_path,
    normalize_proxy_package_rel_str, proxy_owned_path_metadata, read_proxy_owned_file, sha256_hex,
    strip_windows_verbatim_path, strip_windows_verbatim_str, validate_proxy_id_segment,
    windows_canonical_paths_match, ProxyCapability, MAX_PROXY_INSTALLATION_FILE_BYTES,
};
