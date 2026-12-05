//! Codex proxy launch qualification and loaded-thread guardrails (T-1010 Slice 1).
//!
//! Enforces the v1 scope boundary: exclusive daemon-owned `codex app-server` only. Headless
//! `codex-acp`, shared multi-session app-servers, and unowned app-servers are refused with
//! [`ProxyErrorCode::ProxyRouteUnenforceable`]. Also guards against attempting to swap
//! `proxy_openai_base_url` on an already-loaded Codex thread.

use std::fmt;

use nexus_common::{NexusError, RedactedProxyUrl};
use nexus_contracts::ProxyErrorCode;

use super::jsonrpc::CodexRpcError;
use super::supervisor::{is_shared_app_server_dir, SupervisorOpts};

/// Codex launch mode evaluated before permitting proxy routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexProxyLaunchMode {
    /// Exclusive daemon-owned `codex app-server` dedicated to a single session.
    ExclusiveOwnedAppServer,
    /// Shared multi-session `codex app-server`.
    SharedAppServer,
    /// Unowned or externally managed app-server.
    UnownedAppServer,
    /// Headless `codex-acp` stdio adapter.
    HeadlessAcp,
}

/// Typed refusal returned when Codex cannot enforce a qualified proxy route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexProxyQualificationError {
    pub code: ProxyErrorCode,
    pub reason: String,
}

impl CodexProxyQualificationError {
    fn unenforceable(reason: impl Into<String>) -> Self {
        Self {
            code: ProxyErrorCode::ProxyRouteUnenforceable,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for CodexProxyQualificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.reason)
    }
}

impl std::error::Error for CodexProxyQualificationError {}

impl From<CodexProxyQualificationError> for NexusError {
    fn from(err: CodexProxyQualificationError) -> Self {
        NexusError::Invalid(err.to_string())
    }
}

impl From<CodexProxyQualificationError> for CodexRpcError {
    fn from(err: CodexProxyQualificationError) -> Self {
        CodexRpcError::Connect(err.to_string())
    }
}

/// Enforce the Codex v1 proxy launch boundary: exclusive owned `codex app-server` only.
pub fn qualify_codex_proxy_launch(
    mode: CodexProxyLaunchMode,
) -> Result<(), CodexProxyQualificationError> {
    match mode {
        CodexProxyLaunchMode::ExclusiveOwnedAppServer => Ok(()),
        CodexProxyLaunchMode::SharedAppServer => Err(CodexProxyQualificationError::unenforceable(
            "codex proxy v1 requires an exclusive owned app-server; shared app-server is unsupported",
        )),
        CodexProxyLaunchMode::UnownedAppServer => Err(CodexProxyQualificationError::unenforceable(
            "codex proxy v1 requires an exclusive owned app-server; unowned app-server is unsupported",
        )),
        CodexProxyLaunchMode::HeadlessAcp => Err(CodexProxyQualificationError::unenforceable(
            "codex proxy v1 requires an exclusive owned app-server; headless codex-acp is unsupported",
        )),
    }
}

/// Qualify [`SupervisorOpts`] when a proxy route URL is configured.
pub fn qualify_codex_supervisor_opts(
    opts: &SupervisorOpts,
) -> Result<(), CodexProxyQualificationError> {
    if opts.proxy_openai_base_url.is_none() {
        return Ok(());
    }
    if is_shared_app_server_dir(&opts.session_dir) {
        return qualify_codex_proxy_launch(CodexProxyLaunchMode::SharedAppServer);
    }
    for (key, _) in &opts.env {
        if key == "CODEX_CONFIG" || key == "OPENAI_BASE_URL" {
            return Err(CodexProxyQualificationError::unenforceable(format!(
                "codex proxy route forbids conflicting env.{key} override; use private ThreadLaunchConfig.config"
            )));
        }
    }
    qualify_codex_proxy_launch(CodexProxyLaunchMode::ExclusiveOwnedAppServer)
}

/// Refuse any attempt to swap `proxy_openai_base_url` on an already-loaded Codex thread.
///
/// Cold `thread/resume` and fresh `thread/start` (`loaded_thread_id == None`) may apply the
/// private `config.openai_base_url` override; once a thread is loaded in the app-server, changing
/// its proxy route URL returns [`ProxyErrorCode::ProxyRouteUnenforceable`].
pub fn ensure_codex_loaded_thread_proxy_route_unchanged(
    loaded_thread_id: Option<&str>,
    active_proxy_url: Option<&RedactedProxyUrl>,
    requested_proxy_url: Option<&RedactedProxyUrl>,
) -> Result<(), CodexProxyQualificationError> {
    if loaded_thread_id.is_none() {
        return Ok(());
    }
    if active_proxy_url != requested_proxy_url {
        return Err(CodexProxyQualificationError::unenforceable(
            "cannot swap proxy openai_base_url on an already-loaded codex thread; cold resume or fresh launch required",
        ));
    }
    Ok(())
}

/// `Debug`-safe state guard tracking a loaded Codex thread's bound proxy route URL without
/// exposing bearer URLs or tokens in `Debug` output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexLoadedThreadProxyGuard {
    loaded_thread_id: Option<String>,
    active_proxy_url: Option<RedactedProxyUrl>,
}

impl CodexLoadedThreadProxyGuard {
    /// Capture the proxy route state for a fresh/cold thread (`loaded_thread_id = None`) or an
    /// already-loaded thread (`loaded_thread_id = Some(...)`).
    pub fn new(
        loaded_thread_id: Option<String>,
        active_proxy_url: Option<RedactedProxyUrl>,
    ) -> Self {
        Self {
            loaded_thread_id,
            active_proxy_url,
        }
    }

    /// Validate that a requested launch/reattach does not attempt to swap `proxy_openai_base_url`
    /// on an already-loaded thread.
    pub fn ensure_unchanged(
        &self,
        requested_proxy_url: Option<&RedactedProxyUrl>,
    ) -> Result<(), CodexProxyQualificationError> {
        ensure_codex_loaded_thread_proxy_route_unchanged(
            self.loaded_thread_id.as_deref(),
            self.active_proxy_url.as_ref(),
            requested_proxy_url,
        )
    }
}
