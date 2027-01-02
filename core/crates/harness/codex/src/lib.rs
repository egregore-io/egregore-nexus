//! `nexus-harness-codex` — the Codex harness as a standalone crate.
//!
//! Owns ALL codex-specific code over the shared `nexus-agent` substrate: the ACP
//! adapter ([`CodexAdapter`] / [`codex_command`]), the headed (TUI) command
//! builders, the codex bootstrap, and the registry factory installer
//! ([`register`]). Behavior is identical to the former `nexus-agent::adapter::codex`.

pub mod app_server;
pub mod exchange_adapter;
pub mod exec_worker;
pub mod executable;
pub mod harness;
pub mod headed;
pub mod remote;
pub mod rollout_trim;
pub mod setup_screen;
pub mod skill;
pub mod storage;

pub use app_server::acp_session::CodexAcpSessionPort;
pub use app_server::approvals::{
    ApprovalAnswer, ApprovalHandler, AutoApprove, BrokeredApprovals, PendingApprovalWriteAudit,
};
pub use app_server::bridge::{
    adaptive_resume_timeout_for_rollout_bytes, adaptive_revive_attempt_timeout_for_rollout_bytes,
    latest_rollout_thread_id, BridgeLaunchOptions, CodexBridge, ThreadDiscovered,
    UnpublishedCodexBridge, ADAPTIVE_ATTEMPT_MAX_TIMEOUT, ADAPTIVE_RESUME_BASE_TIMEOUT,
    ADAPTIVE_RESUME_MAX_TIMEOUT,
};
pub use app_server::client::CodexAppServerClient;
pub use app_server::forwarder::{
    notification_thread_identity, route_notification, spawn_codex_forwarder,
    spawn_codex_forwarder_scoped, spawn_codex_forwarder_with_child_observer,
    spawn_codex_forwarder_with_hooks, spawn_codex_forwarder_with_questions,
    spawn_codex_forwarder_with_tool_observations, CodexChildEvent, CodexChildObserver,
    CodexThreadScope, CodexToolObservationSink, LineageResolver, NotificationRoute, ThreadIdentity,
};
pub use app_server::hooks::{
    codex_approval_observed_record, codex_approval_settled_record,
    codex_elicitation_settled_record, codex_hook_capabilities, codex_notification_to_hook_record,
    CODEX_APP_SERVER_APPROVAL_EVENTS, CODEX_APP_SERVER_LISTENER_EVENTS, CODEX_PINNED_VENDOR_VERSION,
};
pub use app_server::jsonrpc::{CodexRpcError, JsonRpc, Notification};
pub use app_server::policy::CodexPolicy;
pub use app_server::questions::{CodexQuestionConfig, QuestionPort};
pub use app_server::protocol::ThreadLaunchConfig;
pub use app_server::supervisor::{
    codex_mcp_hub_config_overrides, codex_mcp_hub_config_overrides_for_config,
    codex_mcp_hub_config_overrides_for_paths, inspect_codex_mcp_servers, is_shared_app_server_dir,
    is_shared_app_server_socket, nexus_bus_tools_approval_json, nexus_bus_tools_approval_toml,
    nexus_hub_tools_approval_json, nexus_hub_tools_approval_json_for,
    nexus_hub_tools_approval_toml, nexus_hub_tools_approval_toml_for, select_codex_hub_entry_name,
    AppServerDeathWitness, AppServerPidFile, BusMcp, CodexAppServer, CodexConfiguredMcpServers,
    RecordedProcessStatus, SocketProbeState, SupervisorOpts, CODEX_MCP_HUB_FALLBACK_ENTRY_NAME,
    NEXUS_BUS_AUTO_APPROVE_TOOLS, NEXUS_HUB_AUTO_APPROVE_TOOLS,
    SHARED_APP_SERVER_DIR_NAME, SHARED_APP_SERVER_SCOPE_PREFIX,
};
pub use app_server::transport::CodexAppServerTransport;
pub use app_server::turn_completion::{CodexTurnFailure, CodexTurnTracker, CodexTurnWaitError};
pub use exec_worker::{parse_codex_exec_cmdline, CodexExecWorkerSpec, WORKER_ID_PREFIX};
pub use executable::{
    resolve_codex_executable, resolve_codex_executable_in_context,
    resolve_codex_executable_in_context_with_roots, windows_codex_package_subpaths,
};
pub use harness::{
    codex_command, codex_command_in_context, CodexAdapter, CODEX_ACP_ADAPTER_BINARY,
    CODEX_PATH_ENV, NEXUS_CODEX_BIN_ENV,
};
pub use headed::{
    headed_cli_args, headed_cli_args_with_identity, headed_cli_args_with_mcp_hub, headed_pty_args,
    headed_pty_args_with_identity, headed_pty_args_with_mcp_hub,
};
pub use remote::{
    remote_command_with_executable, remote_command_with_policy,
    remote_resume_command_with_executable,
};

use std::sync::Arc;

use nexus_harness_core::{
    native_harness_program, Harness, HarnessIdentity, HeadedCommand, HeadedRuntimeKind,
    NativeProcessPlatform, ResolvedTail, ResumeStyle, SlashCommand, SlashCommandAction,
};

/// Headed Codex harness contract implementation.
///
/// Codex forwards native tails verbatim except for the compatibility spelling
/// `resume <thread>`, which Nexus lifts into the app-server resume sidecar and leaves out of the
/// TUI argv.
#[derive(Debug, Clone, Copy)]
pub struct CodexHarness;

impl Harness for CodexHarness {
    fn program(&self) -> &'static str {
        native_harness_program("codex", NativeProcessPlatform::current())
            .expect("Codex has a native headed executable")
    }

    fn agent_token(&self) -> &'static str {
        "codex"
    }

    /// Codex shares a proxy binding across threads. The window generation
    /// changes on compaction, so only the thread part identifies the child.
    /// This is a recording label, never a caller identity.
    fn proxy_helper_id<'a>(&self, headers: &'a [(String, String)]) -> Option<&'a str> {
        use nexus_harness_core::wire::header_value;

        let parent = header_value(headers, "x-codex-parent-thread-id")?;
        let window = header_value(headers, "x-codex-window-id")?;
        let (thread, generation) = window.rsplit_once(':')?;
        generation.parse::<u64>().ok()?;
        let valid = |id: &str| {
            !id.is_empty() && id.len() <= 128
                && id.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        };
        (valid(parent) && valid(thread) && thread != parent).then_some(thread)
    }

    fn headed_runtime_kind(&self) -> HeadedRuntimeKind {
        HeadedRuntimeKind::CodexAppServer
    }

    fn resume_style(&self) -> ResumeStyle {
        ResumeStyle::Sidecar
    }

    fn native_resume_plan(
        &self,
        evidence: nexus_harness_core::NativeResumeEvidence<'_>,
    ) -> Result<nexus_harness_core::NativeResumePlan, nexus_harness_core::HarnessError> {
        let native_key = nexus_harness_core::select_exact_native_resume_key(evidence)?;
        Ok(nexus_harness_core::NativeResumePlan {
            native_key: native_key.into(),
            // Codex resumes the thread through its app-server sidecar, never TUI argv.
            argv: Vec::new(),
            store: nexus_harness_core::NativeResumeStore::OriginalRuntime,
        })
    }

    fn display_name(&self) -> &'static str {
        "Codex"
    }

    fn sync_role_launch_artifacts(
        &self,
        nexus_home: &std::path::Path,
        session: &nexus_contracts::SessionId,
        _mode: &str,
        _instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
        skills: &[nexus_contracts::LaunchSkillSpec],
    ) -> std::io::Result<bool> {
        let runtime_skills = nexus_home
            .join("runtime")
            .join("codex-sessions")
            .join(&session.0)
            .join("skills");
        if !skills.is_empty() || runtime_skills.exists() {
            nexus_common::materialize_managed_launch_skills(&runtime_skills, skills)?;
        }
        for subdir in ["codex-home-proxied", "codex-home"] {
            let home_skills = nexus_home
                .join("codex-sessions")
                .join(&session.0)
                .join(subdir)
                .join("skills");
            if home_skills.exists() {
                nexus_common::materialize_managed_launch_skills(&home_skills, skills)?;
            }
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
            "Codex app-server developer_instructions override"
        } else {
            "Codex ACP CODEX_CONFIG developer_instructions"
        };
        let builtin_note = "Codex cannot restrict built-in tools per role; only instructions, session skills, and MCP Hub grants apply.".to_string();
        let mut limitations = Vec::new();
        if let Some(note) = mcp_note {
            limitations.push(note);
        }
        limitations.push(builtin_note.clone());
        limitations.push("Codex reads developer instructions at thread start; restart the session for a role change to take effect.".to_string());
        RoleDeliveryCapabilityReport {
            harness: "codex".to_string(),
            mode: m.to_string(),
            instructions: RoleSurfaceCapability {
                support: RoleDeliverySupport::Native,
                mechanism: instr_mech.to_string(),
                survives_compaction: true,
                note: Some("Applies on session start or restart.".to_string()),
            },
            skills: RoleSurfaceCapability {
                support: RoleDeliverySupport::Native,
                mechanism: "Isolated Codex session skills directory".to_string(),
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

    fn has_native_thread_binding(&self) -> bool {
        true
    }

    fn resume_key_description(&self) -> &'static str {
        "thread id"
    }

    fn resolve_tail(
        &self,
        tail: &[String],
    ) -> Result<ResolvedTail, nexus_harness_core::HarnessError> {
        match tail {
            [cmd, thread_id] if cmd == "resume" => {
                Ok(ResolvedTail::sidecar_resume(thread_id.clone()))
            }
            args => Ok(ResolvedTail::passthrough(args)),
        }
    }

    fn is_resume_or_reuse_tail(&self, args: &[String]) -> bool {
        // Codex uses `-c` for config overrides and `-s` for `--sandbox`; neither is a resume flag.
        args.iter().any(|arg| {
            matches!(
                arg.as_str(),
                "resume" | "continue" | "--resume" | "--continue"
            ) || arg.starts_with("--resume=")
        })
    }

    fn headed_cli_command(
        &self,
        identity: &HarnessIdentity<'_>,
        nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, nexus_harness_core::HarnessError> {
        let resolved = self.resolve_tail(tail)?;
        let mut args = headed_cli_args_with_identity(
            identity.name,
            identity.project,
            nexus_exe,
            identity.client_key,
            identity.agent,
        );
        args.extend(resolved.argv);
        headed::keep_tail_policy(&mut args);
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
        let resolved = self.resolve_tail(tail)?;
        let mut args = headed_pty_args_with_identity(
            identity.name,
            identity.project,
            nexus_exe,
            identity.client_key,
            identity.agent,
        );
        args.extend(resolved.argv);
        headed::keep_tail_policy(&mut args);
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
        } else if command.verb == "compact" && command.args.is_empty() {
            Ok(SlashCommandAction::NativeCompact)
        } else {
            Err(nexus_harness_core::HarnessError::UnsupportedSlashCommand {
                harness: self.agent_token().to_string(),
                command: command.display_name(),
            })
        }
    }

    fn hook_capabilities(
        &self,
        mode: nexus_harness_core::HarnessMode,
    ) -> nexus_harness_core::HarnessHookCapabilities {
        app_server::hooks::codex_hook_capabilities(mode)
    }

    fn launch_spec(
        &self,
        _agent_root: &str,
        _session_id: &str,
        requested_cwd: Option<String>,
        _is_resume: bool,
    ) -> nexus_harness_core::HarnessLaunchSpec {
        let cwd = match requested_cwd {
            Some(ref d) if !d.trim().is_empty() => d.clone(),
            _ => neutral_non_nexus_fallback_cwd(),
        };
        nexus_harness_core::HarnessLaunchSpec {
            cwd,
            private_cwd: false,
            extra_args: Vec::new(),
        }
    }
}

/// Neutral fallback working directory when no workspace `cwd` is requested (T-1865 Slice 4).
/// Never falls back to `~/.nexus/agents/<id>` or any Nexus internal storage directory.
fn neutral_non_nexus_fallback_cwd() -> String {
    let nexus_home = nexus_common::resolve_nexus_home();
    for var in ["HOME", "USERPROFILE"] {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() && !std::path::Path::new(trimmed).starts_with(&nexus_home) {
                return trimmed.to_string();
            }
        }
    }
    std::env::temp_dir().to_string_lossy().into_owned()
}

/// Install the real codex adapter factory into a registry (composition-root
/// replacement for the former `AdapterRegistry::with_builtins()` codex arm).
pub fn register(registry: &mut nexus_agent::AdapterRegistry) {
    registry.register_observed(
        &nexus_contracts::HarnessId::new("codex").expect("builtin harness id is valid"),
        Arc::new(|ctx| Arc::new(CodexAdapter::new(ctx)) as Arc<dyn nexus_agent::Adapter>),
        CodexAdapter::model_reporting_profile(),
    );
}
