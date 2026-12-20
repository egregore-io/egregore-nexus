//! `nexus-harness-antigravity` — built-in headless ACP and headed native harness for Antigravity
//! (`agy`).
//!
//! Owns the Antigravity-specific contract ([`AntigravityHarness`]), headless ACP adapter
//! ([`AntigravityAdapter`] / [`antigravity_command`]), headed command builders ([`headed`]),
//! native hooks/transcript bridge ([`native`]), runtime sidecar storage ([`storage`]), and
//! registry installer ([`register`]).

mod account;
pub use account::check_account;
pub mod harness;
pub mod headed;
pub mod native;
pub mod revive_readiness;
pub mod storage;

pub use harness::{
    antigravity_command, antigravity_command_in_context, AntigravityAdapter,
    STRIPPED_AMBIENT_API_KEYS,
};
pub use headed::{
    antigravity_resume_id_from_tail, headed_cli_args, headed_pty_args, parse_requested_resume_key,
    DEFAULT_HEADED_MODE,
};

use std::sync::Arc;

use nexus_harness_core::{
    native_harness_program, Harness, HarnessError, HarnessHookCapabilities, HarnessIdentity,
    HarnessLaunchSpec, HarnessMode, HeadedCommand, HeadedRuntimeKind, NativeProcessPlatform,
    ResolvedTail, ResumeStyle, SlashCommand, SlashCommandAction, SynchronousHookTranslator,
};

/// Canonical built-in harness token for Antigravity.
pub const HARNESS_ID: &str = "agy";

/// Built-in contract for Antigravity (`agy` headed TUI + `agy acp` headless ACP).
#[derive(Debug, Clone, Copy)]
pub struct AntigravityHarness;

impl Harness for AntigravityHarness {
    fn revive_readiness(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), &'static str>> + Send>> {
        Box::pin(revive_readiness::check_login_keyring())
    }

    fn program(&self) -> &'static str {
        native_harness_program(HARNESS_ID, NativeProcessPlatform::current())
            .expect("Antigravity has a native headed executable")
    }

    fn agent_token(&self) -> &'static str {
        HARNESS_ID
    }

    fn headed_runtime_kind(&self) -> HeadedRuntimeKind {
        HeadedRuntimeKind::AntigravityNative
    }

    fn display_name(&self) -> &'static str {
        "Antigravity"
    }

    fn hook_capabilities(&self, mode: HarnessMode) -> HarnessHookCapabilities {
        native::approval::agy_hook_capabilities(mode)
    }

    fn synchronous_hook_translator(&self) -> Option<Arc<dyn SynchronousHookTranslator>> {
        Some(native::hook_adapter::antigravity_synchronous_hook_translator())
    }

    fn attach_backend(&self) -> Option<&'static str> {
        Some("pty")
    }

    fn acp_attach_revivable(&self) -> bool {
        true
    }

    fn has_native_thread_binding(&self) -> bool {
        true
    }

    fn resume_style(&self) -> ResumeStyle {
        ResumeStyle::Flag(&["--conversation"])
    }

    fn native_resume_plan(
        &self,
        evidence: nexus_harness_core::NativeResumeEvidence<'_>,
    ) -> Result<nexus_harness_core::NativeResumePlan, HarnessError> {
        let native_key = nexus_harness_core::select_exact_native_resume_key(evidence)?;
        Ok(nexus_harness_core::NativeResumePlan {
            native_key: native_key.into(),
            argv: vec!["--conversation".into(), native_key.into()],
            store: nexus_harness_core::NativeResumeStore::OriginalRuntime,
        })
    }

    fn resume_launch_revives_in_place(&self) -> bool {
        true
    }

    fn resume_key_description(&self) -> &'static str {
        "--conversation id"
    }

    fn resolve_tail(&self, tail: &[String]) -> Result<ResolvedTail, HarnessError> {
        Ok(ResolvedTail::passthrough(tail))
    }

    fn revive_tail(&self) -> Result<ResolvedTail, HarnessError> {
        Err(HarnessError::InvalidTail(
            "Antigravity revive requires an exact --conversation <id>; refusing unsafe --continue"
                .into(),
        ))
    }

    fn requested_native_resume_key<'a>(
        &self,
        args: &'a [String],
    ) -> Result<Option<&'a str>, HarnessError> {
        parse_requested_resume_key(args)
    }

    fn is_resume_or_reuse_tail(&self, args: &[String]) -> bool {
        args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "--conversation" | "--continue" | "-c" | "continue"
            ) || arg.starts_with("--conversation=")
        })
    }

    fn headed_cli_command(
        &self,
        _identity: &HarnessIdentity<'_>,
        _nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, HarnessError> {
        Ok(HeadedCommand {
            program: self.program().to_string(),
            args: headed_cli_args(tail),
        })
    }

    fn headed_pty_command(
        &self,
        _identity: &HarnessIdentity<'_>,
        _nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, HarnessError> {
        Ok(HeadedCommand {
            program: self.program().to_string(),
            args: headed_pty_args(tail),
        })
    }

    fn translate_slash_command(
        &self,
        _command: &SlashCommand,
    ) -> Result<SlashCommandAction, HarnessError> {
        Ok(SlashCommandAction::InjectVerbatim)
    }

    /// Every new headed Antigravity binding — including external `--conversation <id>` imports
    /// targeting a user workspace — spawns in a private per-session directory so the launch-local
    /// `.agents/plugins/nexus-bridge/` plugin (and its live `client_key` in `mcp_config.json`)
    /// never pollutes a user repository and concurrent sessions never collide. The requested
    /// working directory is granted via `--add-dir <target>`.
    ///
    /// Revival (`is_resume == true`) reuses `requested_cwd` ONLY when it is already a verified
    /// daemon-owned session directory under `{agent_root}/sessions/<session_dir>`.
    fn launch_spec(
        &self,
        agent_root: &str,
        session_id: &str,
        requested_cwd: Option<String>,
        is_resume: bool,
    ) -> HarnessLaunchSpec {
        if is_resume {
            if let Some(candidate) = requested_cwd.as_deref() {
                if is_owned_session_dir(agent_root, candidate) {
                    return HarnessLaunchSpec::status_quo(agent_root, requested_cwd);
                }
            }
        }
        let cwd = format!("{agent_root}/sessions/{session_id}");
        let extra_args = match requested_cwd {
            Some(target) if !target.trim().is_empty() => {
                vec!["--add-dir".to_string(), target]
            }
            _ => Vec::new(),
        };
        HarnessLaunchSpec {
            cwd,
            private_cwd: true,
            extra_args,
        }
    }
}

fn is_owned_session_dir(agent_root: &str, candidate: &str) -> bool {
    let sessions_root = std::path::Path::new(agent_root).join("sessions");
    let Ok(rel) = std::path::Path::new(candidate).strip_prefix(&sessions_root) else {
        return false;
    };
    let mut comps = rel.components();
    matches!(
        (comps.next(), comps.next()),
        (Some(std::path::Component::Normal(_)), None)
    )
}

/// Install the built-in Antigravity ACP adapter factory and model reporting profile into a
/// registry.
pub fn register(registry: &mut nexus_agent::AdapterRegistry) {
    registry.register_observed(
        &nexus_contracts::HarnessId::new(HARNESS_ID).expect("builtin harness id is valid"),
        Arc::new(|ctx| Arc::new(AntigravityAdapter::new(ctx)) as Arc<dyn nexus_agent::Adapter>),
        AntigravityAdapter::model_reporting_profile(),
    );
}
