//! `nexus-harness-claude` -- the Claude harness as a standalone crate.
//!
//! Owns Claude-specific code over the shared `nexus-agent` substrate: the ACP
//! adapter ([`ClaudeAdapter`] / [`claude_command`]), headed command builders,
//! Claude launch bootstrap, and the registry factory installer ([`register`]).
//! The headless ACP behavior is identical to the former
//! `nexus_agent::adapter::claude` module.

pub mod harness;
pub mod headed;
pub mod native;
pub mod skill;
pub mod storage;

pub use harness::{
    adapter_declared_min_claude_version, claude_command, claude_command_in_context,
    parse_claude_code_version, parse_min_semver_requirement,
    resolve_and_verify_claude_code_executable, resolve_claude_code_executable,
    resolve_claude_code_executable_in_context, verify_claude_code_executable,
    verify_claude_code_executable_in_context, ClaudeAdapter, CLAUDE_ACP_ADAPTER_BINARY,
    CLAUDE_CODE_EXECUTABLE_ENV, DEFAULT_CLAUDE_VERSION_CHECK_TIMEOUT, NEXUS_CLAUDE_BIN_ENV,
};
pub use headed::{
    headed_cli_args, headed_cli_args_with_identity, headed_cli_args_with_mcp_hub, headed_pty_args,
    headed_pty_args_with_identity, headed_pty_args_with_mcp_hub, mcp_hub_config_json,
};

use std::sync::Arc;

use nexus_harness_core::{
    native_harness_program, Harness, HarnessIdentity, HarnessLaunchSpec, HeadedCommand,
    HeadedRuntimeKind, NativeProcessPlatform, ResolvedTail, ResumeStyle, SlashCommand,
    SlashCommandAction,
};

/// Headed Claude harness contract implementation.
///
/// Claude uses the default Nexus rule for launch tails: every arg after
/// `nexus launch claude` is Claude-native argv and is forwarded verbatim.
#[derive(Debug, Clone, Copy)]
pub struct ClaudeHarness;

impl Harness for ClaudeHarness {
    fn program(&self) -> &'static str {
        native_harness_program("claude", NativeProcessPlatform::current())
            .expect("Claude has a native headed executable")
    }

    fn agent_token(&self) -> &'static str {
        "claude"
    }

    fn headed_runtime_kind(&self) -> HeadedRuntimeKind {
        HeadedRuntimeKind::ClaudeNative
    }

    fn resume_style(&self) -> ResumeStyle {
        ResumeStyle::Flag(&["--resume"])
    }

    fn native_resume_plan(
        &self,
        evidence: nexus_harness_core::NativeResumeEvidence<'_>,
    ) -> Result<nexus_harness_core::NativeResumePlan, nexus_harness_core::HarnessError> {
        let native_key = nexus_harness_core::select_exact_native_resume_key(evidence)?;
        Ok(nexus_harness_core::NativeResumePlan {
            native_key: native_key.into(),
            argv: vec!["--resume".into(), native_key.into()],
            store: nexus_harness_core::NativeResumeStore::OriginalRuntime,
        })
    }

    fn resume_launch_revives_in_place(&self) -> bool {
        true
    }

    fn display_name(&self) -> &'static str {
        "Claude"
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

    fn resume_key_description(&self) -> &'static str {
        "--resume session id"
    }

    fn detect_held_conversation(
        &self,
        output: &str,
    ) -> Option<nexus_harness_core::HeldConversationConflict> {
        detect_claude_background_session_conflict(output)
    }

    fn resolve_tail(
        &self,
        tail: &[String],
    ) -> Result<ResolvedTail, nexus_harness_core::HarnessError> {
        Ok(ResolvedTail::passthrough(tail))
    }

    fn is_resume_or_reuse_tail(&self, args: &[String]) -> bool {
        args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "resume" | "continue" | "--resume" | "--continue" | "-c"
            ) || arg.starts_with("--resume=")
        })
    }

    fn revive_tail(&self) -> Result<ResolvedTail, nexus_harness_core::HarnessError> {
        Err(nexus_harness_core::HarnessError::InvalidTail(
            "Claude revive requires an exact --resume <session_id>; refusing unsafe --continue"
                .into(),
        ))
    }

    fn headed_cli_command(
        &self,
        identity: &HarnessIdentity<'_>,
        nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, nexus_harness_core::HarnessError> {
        let mut args = headed_cli_args_with_identity(
            identity.name,
            identity.project,
            nexus_exe,
            identity.client_key,
            identity.agent,
        );
        args.extend(tail.iter().cloned());
        Ok(HeadedCommand {
            program: self.program().to_string(),
            args,
        })
    }

    fn headed_pty_command(
        &self,
        identity: &HarnessIdentity<'_>,
        nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, nexus_harness_core::HarnessError> {
        let mut args = headed_pty_args_with_identity(
            identity.name,
            identity.project,
            nexus_exe,
            identity.client_key,
            identity.agent,
        );
        args.extend(tail.iter().cloned());
        headed::keep_tail_permission_mode(&mut args);
        Ok(HeadedCommand {
            program: self.program().to_string(),
            args,
        })
    }

    fn translate_slash_command(
        &self,
        command: &SlashCommand,
    ) -> Result<SlashCommandAction, nexus_harness_core::HarnessError> {
        if command.verb == "model" {
            Ok(SlashCommandAction::QueueModelSwitch)
        } else {
            Ok(SlashCommandAction::InjectVerbatim)
        }
    }

    /// Claude's transcript jsonl is keyed by the launch cwd's project slug
    /// (`~/.claude/projects/<slug>/<sid>.jsonl`), and our streaming/observe
    /// capture reads that file. Spawning every session in the SAME folder makes
    /// their transcripts collide under one slug, so a fresh claude launch gets
    /// its own private per-SESSION folder, and the folder the caller actually
    /// wanted to work in is granted via `--add-dir <target>` instead of being
    /// the spawn cwd.
    ///
    /// Resume invariant: `--resume <sid>` must reuse the session's ORIGINAL
    /// cwd (the transcript lives under that slug), so resume launches keep the
    /// status-quo policy (caller-provided cwd verbatim).
    fn launch_spec(
        &self,
        agent_root: &str,
        session_id: &str,
        requested_cwd: Option<String>,
        is_resume: bool,
    ) -> HarnessLaunchSpec {
        if is_resume {
            return HarnessLaunchSpec::status_quo(agent_root, requested_cwd);
        }
        // Fresh claude: private per-session folder; the target folder (if
        // any) is granted, not inhabited.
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

    fn hook_capabilities(
        &self,
        mode: nexus_harness_core::HarnessMode,
    ) -> nexus_harness_core::HarnessHookCapabilities {
        native::hook_adapter::claude_hook_capabilities(mode)
    }

    fn synchronous_hook_translator(
        &self,
    ) -> Option<Arc<dyn nexus_harness_core::SynchronousHookTranslator>> {
        Some(native::hook_adapter::claude_synchronous_hook_translator())
    }
}

/// Detect Claude Code's "conversation held by another background session" error output (`T-1520`),
/// e.g. `"That session is running in the background (a7656123) ... Run claude stop a7656123 first"`.
pub fn detect_claude_background_session_conflict(
    output: &str,
) -> Option<nexus_harness_core::HeldConversationConflict> {
    let id = extract_claude_bg_session_id(output)?;
    Some(nexus_harness_core::HeldConversationConflict {
        external_session_id: id.clone(),
        stop_program: "claude".into(),
        stop_args: vec!["stop".into(), id.clone()],
        summary: format!(
            "This conversation is already open in a separate Claude background session ({id}) outside Nexus. \
             Nexus cannot open it while that copy is running."
        ),
    })
}

fn is_valid_claude_bg_session_id(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.len() >= 6
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphanumeric()
        && bytes.iter().any(u8::is_ascii_digit)
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn extract_claude_bg_session_id(output: &str) -> Option<String> {
    let lower = output.to_ascii_lowercase();
    if let Some(pos) = lower.find("running in the background") {
        let rest = &output[pos + "running in the background".len()..];
        if let Some(open) = rest.find('(') {
            let after_open = &rest[open + 1..];
            if let Some(close) = after_open.find(')') {
                let candidate = after_open[..close].trim();
                if is_valid_claude_bg_session_id(candidate) {
                    return Some(candidate.to_string());
                }
            }
        }
    }
    let has_bg_context = lower.contains("background") || lower.contains("session");
    if has_bg_context {
        if let Some(pos) = lower.find("claude stop ") {
            let rest = output[pos + "claude stop ".len()..].trim_start();
            let raw_token = rest.split_whitespace().next().unwrap_or("");
            let candidate =
                raw_token.trim_matches(|c: char| matches!(c, '\'' | '"' | '`' | ',' | ')' | '.'));
            if is_valid_claude_bg_session_id(candidate) {
                return Some(candidate.to_string());
            }
        }
    }
    None
}

/// Install the real Claude adapter factory into a registry.
pub fn register(registry: &mut nexus_agent::AdapterRegistry) {
    registry.register_observed(
        &nexus_contracts::HarnessId::new("claude").expect("builtin harness id is valid"),
        Arc::new(|ctx| Arc::new(ClaudeAdapter::new(ctx)) as Arc<dyn nexus_agent::Adapter>),
        ClaudeAdapter::model_reporting_profile(),
    );
}
