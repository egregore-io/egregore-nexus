//! `nexus-harness-antigravity` — built-in headless ACP and headed native harness for Antigravity
//! (`agy`).
//!
//! Owns the Antigravity-specific contract ([`AntigravityHarness`]), headless ACP adapter
//! ([`AntigravityAdapter`] / [`antigravity_command`]), headed command builders ([`headed`]),
//! native hooks/transcript bridge ([`native`]), runtime sidecar storage ([`storage`]), and
//! registry installer ([`register`]).

mod account;
pub use account::{check_account, probe_account_login};
pub mod exchange_adapter;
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

    fn sync_role_launch_artifacts(
        &self,
        nexus_home: &std::path::Path,
        session: &nexus_contracts::SessionId,
        mode: &str,
        instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
        skills: &[nexus_contracts::LaunchSkillSpec],
    ) -> std::io::Result<bool> {
        let session_ws = native::bridge::plugin_workspace_dir(nexus_home, session);
        if nexus_harness_core::normalize_role_mode(mode) == "headed" {
            let plugin_name = native::bridge::plugin_name_for_session(Some(session));
            let pdir = session_ws
                .join(".agents")
                .join("plugins")
                .join(&plugin_name);
            if !pdir.exists() {
                return Ok(false);
            }
            let skills_root = pdir.join("skills");
            if !skills.is_empty() || skills_root.exists() {
                nexus_common::materialize_managed_launch_skills(&skills_root, skills)?;
            }
            let rules_dir = pdir.join("rules");
            if instructions.is_some() {
                nexus_common::materialize_standing_instructions_file(
                    &rules_dir,
                    "AGENTS.md",
                    instructions,
                )?;
            } else if rules_dir.is_dir() {
                nexus_common::materialize_standing_instructions_file(
                    &rules_dir,
                    "AGENTS.md",
                    None,
                )?;
            }
            return Ok(true);
        }

        let had_workspace = session_ws.exists();
        if instructions.is_some() || !skills.is_empty() {
            std::fs::create_dir_all(&session_ws)?;
        }
        if !skills.is_empty() || session_ws.join(".agents").join("skills").exists() {
            native::bridge::materialize_headless_launch_skills(&session_ws, skills)?;
        }
        if instructions.is_some() || session_ws.join(".agents").join("rules").exists() {
            native::bridge::materialize_headless_standing_instructions(&session_ws, instructions)?;
        }
        Ok(had_workspace)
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
            "Antigravity session plugin rules/AGENTS.md (rule-file workaround)"
        } else {
            "Antigravity session workspace .agents/rules/AGENTS.md (rule-file workaround)"
        };
        let skills_mech = if m == "headed" {
            "Antigravity session plugin skills directory"
        } else {
            "Antigravity session workspace .agents/skills directory"
        };
        let builtin_note = "Antigravity cannot restrict built-in tools per role; only rule-file instructions, session skills, and MCP Hub grants apply.".to_string();
        let mut limitations = Vec::new();
        if let Some(note) = mcp_note {
            limitations.push(note);
        }
        limitations.push(builtin_note.clone());
        let restart_required = !live_update_applied;
        if restart_required {
            limitations.push("Session workspace rules are not active yet; start or restart the session to load the updated role.".to_string());
        }
        RoleDeliveryCapabilityReport {
            harness: HARNESS_ID.to_string(),
            mode: m.to_string(),
            instructions: RoleSurfaceCapability {
                support: RoleDeliverySupport::Workaround,
                mechanism: instr_mech.to_string(),
                survives_compaction: true,
                note: Some("Uses rule-file delivery instead of --agent to avoid custom-agent quota multipliers.".to_string()),
            },
            skills: RoleSurfaceCapability {
                support: RoleDeliverySupport::Native,
                mechanism: skills_mech.to_string(),
                survives_compaction: true,
                note: None,
            },
            mcp_tools,
            builtin_tools: RoleSurfaceCapability {
                support: RoleDeliverySupport::Unsupported,
                mechanism: "none".to_string(),
                survives_compaction: false,
                note: Some(builtin_note),
            },
            live_update_applied,
            restart_required,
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

    /// T-1865 Slice 3: Spawn Antigravity (`agy`) directly in the user's chosen workspace
    /// `requested_cwd` (or a neutral non-Nexus fallback when omitted/blank — NEVER inside
    /// `agent_root` / `.nexus`) and pass the internal-storage plugin workspace
    /// (`<nexus_home>/antigravity-sessions/<session_id>/plugin-workspace`) via `--add-dir` so
    /// `agy` discovers `.agents/plugins/nx-<8hex>/` hooks, MCP config, and skills while `cwd = X`
    /// stays 100% clean.
    fn launch_spec(
        &self,
        _agent_root: &str,
        session_id: &str,
        requested_cwd: Option<String>,
        _is_resume: bool,
    ) -> HarnessLaunchSpec {
        let cwd = match requested_cwd.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(target) => target.to_string(),
            None => neutral_non_nexus_fallback_cwd(),
        };
        let plugin_root = native::bridge::plugin_workspace_dir(
            &nexus_common::resolve_nexus_home(),
            &nexus_contracts::SessionId(session_id.to_string()),
        );
        let _ = std::fs::create_dir_all(&plugin_root);
        HarnessLaunchSpec {
            cwd,
            private_cwd: false,
            extra_args: vec![
                "--add-dir".to_string(),
                plugin_root.to_string_lossy().into_owned(),
            ],
        }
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

/// Install the built-in Antigravity ACP adapter factory and model reporting profile into a
/// registry.
pub fn register(registry: &mut nexus_agent::AdapterRegistry) {
    registry.register_observed(
        &nexus_contracts::HarnessId::new(HARNESS_ID).expect("builtin harness id is valid"),
        Arc::new(|ctx| Arc::new(AntigravityAdapter::new(ctx)) as Arc<dyn nexus_agent::Adapter>),
        AntigravityAdapter::model_reporting_profile(),
    );
}
