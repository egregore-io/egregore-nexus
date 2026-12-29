//! Pure native telemetry policies. Transport and captured-owner admission remain with callers.
mod acp;
mod hermes;
mod opencode;
mod quota;

pub use acp::{AcpContextUsageBasis, AcpQuotaDialect};
pub use hermes::{
    session_context as decode_session_context, session_quota as decode_session_quota,
    session_usage as decode_session_row_usage,
};
pub use opencode::OpenCodeTelemetry;
pub const OPENCODE_PLUGIN_SOURCE: &str = include_str!("opencode_plugin.mjs");
pub use quota::AcpQuotaSnapshot;

pub const HERMES_SESSION_USAGE_SOURCE: &str = "hermes.gateway.session.usage";
pub const HERMES_SESSION_CONTEXT_SOURCE: &str = "hermes.gateway.session.context";
pub const HERMES_ACCOUNT_QUOTA_SOURCE: &str = "hermes.gateway.account.rate_limits";
pub const GATEWAY_SESSION_CONTEXT_SOURCE: &str = HERMES_SESSION_CONTEXT_SOURCE;
pub const GATEWAY_ACCOUNT_QUOTA_SOURCE: &str = HERMES_ACCOUNT_QUOTA_SOURCE;
pub const HERMES_PROMPT_USAGE_SOURCE: &str = "hermes.acp.prompt.usage";
pub const HERMES_CONTEXT_SOURCE: &str = "hermes.acp.usage_update";
pub const OPENCODE_PROMPT_USAGE_SOURCE: &str = "opencode.acp.prompt.usage";
pub const OPENCODE_CONTEXT_SOURCE: &str = "opencode.acp.usage_update";
pub const OPENCODE_MESSAGE_USAGE_SOURCE: &str = "opencode.plugin.assistant.usage";
pub const OPENCODE_MESSAGE_CONTEXT_SOURCE: &str = "opencode.plugin.assistant.context";
pub const OPENCODE_COMPACTION_SOURCE: &str = "opencode";
pub const OPENCODE_COMPACTION_OP_PREFIX: &str = "opencode-";
pub const ANTIGRAVITY_PROMPT_USAGE_SOURCE: &str = "antigravity.acp.prompt.usage";
pub const ANTIGRAVITY_CONTEXT_SOURCE: &str = "antigravity.acp.usage_update";
