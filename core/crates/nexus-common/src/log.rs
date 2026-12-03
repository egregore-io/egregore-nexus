//! Tracing initialization.

/// Dedicated audit target for automatic ACP permission and agent-question responses.
/// Always admitted at `INFO` (and `WARN`) by [`init_tracing`] even when `RUST_LOG` is unset,
/// without enabling raw ACP SDK traces or widening unrelated targets past `ERROR`.
pub const ACP_PERMISSION_AUDIT_TARGET: &str = "nexus_agent::acp::permission_audit";

/// Initialize tracing once (`RUST_LOG` env filter plus default-visible ACP permission audits).
pub fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    let spec = match std::env::var("RUST_LOG") {
        Ok(raw) if !raw.trim().is_empty() => format!("{ACP_PERMISSION_AUDIT_TARGET}=info,{raw}"),
        _ => format!("error,{ACP_PERMISSION_AUDIT_TARGET}=info"),
    };
    let filter = EnvFilter::builder().parse_lossy(spec);
    let _ = fmt().with_env_filter(filter).try_init();
}
