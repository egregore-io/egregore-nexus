//! Integration-layer registry for headed harness contracts.
//!
//! Harness crates own their native launch-tail behavior. The `nexus` composition crate owns the
//! kind-to-contract registry because it is the only layer allowed to depend on every harness crate.

use std::collections::HashMap;
use std::sync::OnceLock;

use nexus_contracts::HarnessId;
use nexus_harness_core::{
    native_harness_program, GenericHarness, Harness as HarnessContract, HarnessIdentity,
    HeadedCommand, HeadedRuntimeKind, NativeProcessPlatform, ResumeStyle, SlashCommand,
    SlashCommandAction,
};

#[derive(Debug, Clone, Copy)]
struct HermesHarness;

impl HarnessContract for HermesHarness {
    fn program(&self) -> &'static str {
        native_harness_program(self.agent_token(), NativeProcessPlatform::current())
            .expect("built-in harness has a native headed executable")
    }

    fn agent_token(&self) -> &'static str {
        "hermes"
    }

    fn headed_runtime_kind(&self) -> HeadedRuntimeKind {
        HeadedRuntimeKind::HermesGateway
    }

    fn display_name(&self) -> &'static str {
        "Hermes"
    }

    fn hook_capabilities(
        &self,
        mode: nexus_harness_core::HarnessMode,
    ) -> nexus_harness_core::HarnessHookCapabilities {
        nexus_harness_hermes::hooks::hermes_hook_capabilities(mode)
    }

    fn role_delivery_capabilities(
        &self,
        mode: &str,
        live_update_applied: bool,
        hub_enforced: Option<bool>,
    ) -> nexus_contracts::RoleDeliveryCapabilityReport {
        nexus_harness_hermes::hermes_role_delivery_capabilities(
            mode,
            live_update_applied,
            hub_enforced,
        )
    }

    fn has_native_thread_binding(&self) -> bool {
        true
    }

    fn resume_style(&self) -> ResumeStyle {
        ResumeStyle::Flag(&["--session"])
    }

    fn native_resume_plan(
        &self,
        evidence: nexus_harness_core::NativeResumeEvidence<'_>,
    ) -> Result<nexus_harness_core::NativeResumePlan, nexus_harness_core::HarnessError> {
        let native_key = nexus_harness_core::select_exact_native_resume_key(evidence)?;
        Ok(nexus_harness_core::NativeResumePlan {
            native_key: native_key.to_owned(),
            argv: vec!["--session".into(), native_key.to_owned()],
            store: nexus_harness_core::NativeResumeStore::OriginalRuntime,
        })
    }

    fn headed_cli_command(
        &self,
        _identity: &HarnessIdentity<'_>,
        _nexus_exe: &str,
        tail: &[String],
    ) -> Result<HeadedCommand, nexus_harness_core::HarnessError> {
        let mut args = vec!["gateway".to_string(), "run".to_string()];
        args.extend(tail.iter().cloned());
        Ok(HeadedCommand {
            program: self.program().to_string(),
            args,
        })
    }

    fn translate_slash_command(
        &self,
        command: &SlashCommand,
    ) -> Result<SlashCommandAction, nexus_harness_core::HarnessError> {
        if matches!(command.verb.as_str(), "compact" | "compress") && command.args.is_empty() {
            Ok(SlashCommandAction::NativeCompact)
        } else {
            Err(nexus_harness_core::HarnessError::UnsupportedSlashCommand {
                harness: self.agent_token().to_string(),
                command: command.display_name(),
            })
        }
    }
}

static PI: GenericHarness = GenericHarness::new("pi", "");
static OTHER: GenericHarness = GenericHarness::new("other", "");

/// Honest hook/approval capability declaration for `pi`.
///
/// Headed `pi` runs in a raw PTY with no structured approval hook or screen-dialog protocol, so
/// Nexus explicitly surfaces `"approval not observable"` rather than pretending approvals are
/// captured on the permissions lane.
pub fn pi_hook_capabilities(
    mode: nexus_harness_core::HarnessMode,
) -> nexus_harness_core::HarnessHookCapabilities {
    use nexus_harness_core::{
        AcpMapping, CapabilitySupport, HarnessHookCapabilities, HarnessMode, HookCapabilityEntry,
        HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
    };
    match mode {
        HarnessMode::Headed => HarnessHookCapabilities {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: "pi".to_string(),
            mode,
            vendor_version: None,
            entries: vec![HookCapabilityEntry {
                kind: HookKind::Request,
                event: "approval".to_string(),
                support: CapabilitySupport::Unavailable {
                    reason: "approval not observable: pi headed runs in a raw PTY with no structured approval hook or screen-dialog protocol".to_string(),
                },
                acp_mapping: AcpMapping::SessionRequestPermission,
            }],
        },
        HarnessMode::HeadlessAcp | HarnessMode::AppServer => {
            HarnessHookCapabilities::unavailable("pi", mode)
        }
    }
}

/// Built-in per-program model-exchange adapters consumed by Core's proxy recorder-feed client.
///
/// Programs without an adapter registered here keep native hooks as their `"reported"` source.
pub fn builtin_model_exchange_adapters() -> Vec<std::sync::Arc<dyn nexus_harness_core::ModelExchangeAdapter>> {
    vec![
        std::sync::Arc::new(nexus_harness_claude::ClaudeExchangeAdapter::new()),
        std::sync::Arc::new(nexus_harness_codex::exchange_adapter::CodexExchangeAdapter::new()),
        std::sync::Arc::new(nexus_harness_opencode::exchange_adapter::OpenCodeExchangeAdapter::new()),
        std::sync::Arc::new(nexus_harness_antigravity::exchange_adapter::AntigravityExchangeAdapter::new()),
    ]
}

/// The built-in harness contracts. This list is the only enumeration of in-tree harnesses.
fn builtin_contracts() -> [&'static dyn HarnessContract; 7] {
    [
        &nexus_harness_antigravity::AntigravityHarness,
        &nexus_harness_claude::ClaudeHarness,
        &nexus_harness_codex::CodexHarness,
        &nexus_harness_opencode::OpenCodeHarness,
        &HermesHarness,
        &PI,
        &OTHER,
    ]
}

static REGISTRY: OnceLock<HashMap<String, &'static dyn HarnessContract>> = OnceLock::new();

fn build_registry(
    extra: &[(HarnessId, &'static dyn HarnessContract)],
) -> HashMap<String, &'static dyn HarnessContract> {
    let mut map: HashMap<String, &'static dyn HarnessContract> = HashMap::new();
    for contract in builtin_contracts() {
        map.insert(contract.agent_token().to_owned(), contract);
    }
    for (id, contract) in extra {
        map.insert(id.as_str().to_owned(), *contract);
    }
    map
}

/// Install the harness registry at the composition root, adding `extra` contracts on top of
/// the built-ins. Returns `false` if the registry was already initialized (first install wins;
/// lazy default installs the built-ins only).
pub fn init_harness_registry(extra: &[(HarnessId, &'static dyn HarnessContract)]) -> bool {
    REGISTRY.set(build_registry(extra)).is_ok()
}

fn registry() -> &'static HashMap<String, &'static dyn HarnessContract> {
    REGISTRY.get_or_init(|| build_registry(&[]))
}

/// Return the harness contract for an open-set harness id.
///
/// Lookup-miss policy: unknown ids deterministically fall back to the generic non-headed
/// contract. The fallback still
/// provides default launch-tail conformance for CLI/request parsing, while its empty
/// `program` means `harness_program` rejects headed launches.
pub fn harness_registry_by_id(id: &HarnessId) -> &'static dyn HarnessContract {
    registry().get(id.as_str()).copied().unwrap_or(&OTHER)
}

/// Resolve request-local attribution without changing the shared binding.
pub(crate) fn proxy_helper_id<'a>(program: &str, headers: &'a [(String, String)]) -> Option<&'a str> {
    registry().get(&program.to_ascii_lowercase())?.proxy_helper_id(headers)
}

/// Inspect harness output across all registered harness contracts for a held-conversation
/// conflict (e.g. a background copy of the same native session blocking resume) (`T-1520`).
pub fn detect_held_conversation_in_output(
    output: &str,
) -> Option<nexus_harness_core::HeldConversationConflict> {
    if output.trim().is_empty() {
        return None;
    }
    for contract in registry().values() {
        if let Some(conflict) = contract.detect_held_conversation(output) {
            return Some(conflict);
        }
    }
    None
}
