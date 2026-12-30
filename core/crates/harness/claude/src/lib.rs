//! `nexus-harness-claude` -- the Claude harness as a standalone crate.
//!
//! Owns Claude-specific code over the shared `nexus-agent` substrate: the ACP
//! adapter ([`ClaudeAdapter`] / [`claude_command`]), headed command builders,
//! Claude launch bootstrap, and the registry factory installer ([`register`]).
//! The headless ACP behavior is identical to the former
//! `nexus_agent::adapter::claude` module.

pub mod exchange_adapter;
pub mod harness;
pub mod headed;
pub mod native;
pub mod skill;
pub mod storage;

pub use exchange_adapter::ClaudeExchangeAdapter;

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

    fn sync_role_launch_artifacts(
        &self,
        nexus_home: &std::path::Path,
        session: &nexus_contracts::SessionId,
        _mode: &str,
        instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
        skills: &[nexus_contracts::LaunchSkillSpec],
    ) -> std::io::Result<bool> {
        let paths = native::bridge::ClaudeNativeBridgePaths::new(nexus_home, session);
        if instructions.is_some() || paths.bridge_dir.join("standing-instructions.md").exists() {
            let _ = native::bridge::materialize_standing_instructions(&paths, instructions)?;
        }
        if !skills.is_empty() || paths.bridge_dir.join("launch-skills-plugin").exists() {
            let _ = native::bridge::materialize_launch_skills_plugin(&paths, skills)?;
        }
        Ok(false)
    }

    fn role_delivery_capabilities(
        &self,
        mode: &str,
        live_update_applied: bool,
        hub_enforced: Option<bool>,
    ) -> nexus_contracts::RoleDeliveryCapabilityReport {
        use nexus_contracts::{
            RoleDeliveryCapabilityReport, RoleDeliverySupport, RoleSurfaceCapability,
        };
        let m = nexus_harness_core::normalize_role_mode(mode);
        let (mcp_tools, mcp_note) = nexus_harness_core::mcp_hub_role_capability(hub_enforced);
        let instr_mech = if m == "headed" {
            "Claude --append-system-prompt-file (session bridge)"
        } else {
            "Claude ACP preset systemPrompt.append"
        };
        let builtin_note = "Claude built-in tools are not restricted per role yet; only instructions, skills, and MCP Hub grants apply.".to_string();
        let mut limitations = Vec::new();
        if let Some(note) = mcp_note {
            limitations.push(note);
        }
        limitations.push(builtin_note.clone());
        limitations.push("Claude reads appended system instructions and launch skills at session start; restart the session for a role change to take effect.".to_string());
        RoleDeliveryCapabilityReport {
            harness: "claude".to_string(),
            mode: m.to_string(),
            instructions: RoleSurfaceCapability {
                support: RoleDeliverySupport::Native,
                mechanism: instr_mech.to_string(),
                survives_compaction: true,
                note: Some("Applies on session start or restart.".to_string()),
            },
            skills: RoleSurfaceCapability {
                support: RoleDeliverySupport::Native,
                mechanism: "Claude session --plugin-dir launch skills".to_string(),
                survives_compaction: true,
                note: Some("Applies on session start or restart.".to_string()),
            },
            mcp_tools,
            builtin_tools: RoleSurfaceCapability {
                support: RoleDeliverySupport::Unsupported,
                mechanism: "none".to_string(),
                survives_compaction: false,
                note: Some(builtin_note),
            },
            live_update_applied,
            restart_required: true,
            limitations,
        }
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
        match command.verb.as_str() {
            "model" => Ok(SlashCommandAction::QueueModelSwitch),
            "compact" => Ok(SlashCommandAction::NativeCompact),
            _ => Ok(SlashCommandAction::InjectVerbatim),
        }
    }

    /// T-1865 Slice 2: Spawn Claude directly in the user's chosen workspace `requested_cwd`
    /// (or a neutral non-Nexus fallback when omitted/blank — NEVER inside `agent_root` / `.nexus`).
    /// Claude names each transcript uniquely by its own UUID and reports the exact
    /// `transcript_path` on `SessionStart` into Claude runtime state, so concurrent sessions in
    /// the same workspace never collide. The shared `nexus-bus` skill lives in Nexus internal
    /// storage and is passed via `--add-dir` on both fresh and resume launches so zero files are
    /// written into the user's workspace.
    fn launch_spec(
        &self,
        _agent_root: &str,
        _session_id: &str,
        requested_cwd: Option<String>,
        _is_resume: bool,
    ) -> HarnessLaunchSpec {
        let cwd = match requested_cwd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(target) => target.to_string(),
            None => neutral_non_nexus_fallback_cwd(),
        };
        let mut extra_args = Vec::new();
        if let Some(shared_dir) = crate::skill::ensure_shared_bus_skill_dir() {
            extra_args.push("--add-dir".to_string());
            extra_args.push(shared_dir.to_string_lossy().into_owned());
        }
        HarnessLaunchSpec {
            cwd,
            private_cwd: false,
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

fn neutral_non_nexus_fallback_cwd() -> String {
    let nexus_home = nexus_common::resolve_nexus_home();
    let canon_nexus = std::fs::canonicalize(&nexus_home).unwrap_or(nexus_home);
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
        .map(std::path::PathBuf::from);
    if let Some(h) = home {
        if let Ok(canon) = std::fs::canonicalize(&h) {
            if canon.is_dir() && canon != canon_nexus && !canon.starts_with(&canon_nexus) {
                return canon.to_string_lossy().into_owned();
            }
        }
    }
    let tmp = std::env::temp_dir();
    if let Ok(canon) = std::fs::canonicalize(&tmp) {
        if canon.is_dir() && canon != canon_nexus && !canon.starts_with(&canon_nexus) {
            return canon.to_string_lossy().into_owned();
        }
    }
    "/".to_string()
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
