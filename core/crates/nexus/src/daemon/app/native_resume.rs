//! Collect daemon-owned identity evidence without interpreting native resume grammar.

use super::*;
use nexus_harness_core::{Harness, NativeResumeEvidence, NativeResumePlan};
use nexus_store::repos::IdentitySessionRow;

impl AppState {
    /// Collect durable native evidence for explicit headed resume while the lifecycle lease is
    /// held. Missing keys never fall through to a latest-rollout guess or a new conversation.
    pub(super) async fn explicit_headed_resume_key(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
        capsule: Option<&IdentitySessionRow>,
        requested_key: Option<&str>,
    ) -> Result<String, nexus_contracts::ContractError> {
        let aid = row.agent_id.as_deref().ok_or_else(|| {
            NexusError::Invalid("explicit resume requires a durable agent identity".into())
                .to_contract_error()
        })?;
        let observed = match headed_runtime_kind(kind) {
            HeadedRuntimeKind::CodexAppServer => {
                nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                    .and_then(|state| state.codex_thread_id)
            }
            HeadedRuntimeKind::OpenCodePlugin => OpenCodeRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(&row.session_id)
                .await
                .map_err(|e| e.to_contract_error())?
                .and_then(|state| state.opencode_session_id),
            HeadedRuntimeKind::HermesGateway => HermesRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(&row.session_id)
                .await
                .map_err(|e| e.to_contract_error())?
                .and_then(|state| state.hermes_session_id),
            HeadedRuntimeKind::ClaudeNative => {
                nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                    .and_then(|state| state.claude_session_id)
            }
            HeadedRuntimeKind::AntigravityNative => {
                self.antigravity_sidecar_revive_spec(&row.session_id)
                    .await?
                    .0
            }
            HeadedRuntimeKind::Screen => None,
        };
        self.native_resume_plan_for_row(
            row,
            harness_registry_by_id(kind),
            aid,
            capsule,
            observed.as_deref(),
            requested_key,
        )
        .await
        .map(|plan| plan.native_key)
    }

    /// Caller holds the runtime revival gate through validation and reuse or launch.
    /// The harness selects native semantics; this adapter enforces Nexus ownership.
    pub(super) async fn native_resume_plan_for_row(
        &self,
        row: &SessionRow,
        harness: &dyn Harness,
        agent_id: &str,
        capsule: Option<&IdentitySessionRow>,
        observed_key: Option<&str>,
        requested_key: Option<&str>,
    ) -> Result<NativeResumePlan, nexus_contracts::ContractError> {
        let bindings = NativeThreadBindings::new(&self.store);
        let binding = bindings
            .find_for_runtime(harness.agent_token(), &row.session_id.0)
            .await
            .map_err(|error| error.to_contract_error())?;
        let invalid = |reason: &str| {
            NexusError::Invalid(format!(
                "cannot revive runtime {}: {reason}",
                row.session_id
            ))
            .to_contract_error()
        };
        if binding
            .as_ref()
            .is_some_and(|binding| binding.agent_id != agent_id)
            || capsule.is_some_and(|capsule| {
                capsule.agent_id != agent_id || capsule.runtime_id != row.session_id.0
            })
        {
            return Err(invalid("native resume identity belongs to another owner"));
        }
        let plan = harness
            .native_resume_plan(NativeResumeEvidence {
                requested_key,
                binding_key: binding
                    .as_ref()
                    .map(|binding| binding.native_thread_id.as_str()),
                capsule_key: capsule.and_then(|capsule| capsule.native_resume_key.as_deref()),
                observed_key,
                // Registration stores an empty legacy string before native identity exists.
                // It is absence, not conflicting evidence against a later exact binding.
                legacy_key: row
                    .harness_session_id
                    .as_deref()
                    .filter(|key| !key.is_empty()),
            })
            .map_err(|error| invalid(&error.to_string()))?;
        if let Some(owner) = bindings
            .find(harness.agent_token(), &plan.native_key)
            .await
            .map_err(|error| error.to_contract_error())?
        {
            if owner.agent_id != agent_id
                || owner
                    .last_runtime_id
                    .as_deref()
                    .is_some_and(|runtime| runtime != row.session_id.0)
            {
                return Err(invalid("native resume identity belongs to another runtime"));
            }
        }
        Ok(plan)
    }

    /// A failed lookup alone must never turn a resume into a new conversation.
    pub(super) async fn unstarted_conversation(
        &self,
        row: &SessionRow,
    ) -> Result<bool, NexusError> {
        let sid = &row.session_id;
        if !self.ds().awaiting_first_input(&sid.0).await? {
            return Ok(false);
        }
        let (turns, _) = nexus_store::repos::AgentSessionMessages::new(&self.store)
            .turns_page_for_session(sid, None, 1)
            .await?;
        if !turns.is_empty() {
            return Ok(false);
        }
        if headed_runtime_from_agent_token(row.agent.as_deref()) == HeadedRuntimeKind::ClaudeNative
        {
            if let Some(state) =
                nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(sid)
                    .await?
            {
                // Native TUI input can reach the transcript before its hook reaches Nexus.
                if state.message_delta_cursor != 0 || state.transcript_cursor != 0 {
                    return Ok(false);
                }
                if let Some(path) = state.transcript_path {
                    match tokio::fs::metadata(path).await {
                        Ok(meta) if meta.is_file() && meta.len() == 0 => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        _ => return Ok(false),
                    }
                }
            }
        }
        Ok(true)
    }

    /// This provider allocates an ID at boot but cannot load it until the first turn.
    /// Other headed providers retain their existing native resume policy.
    pub(super) async fn unstarted_headed_tail(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
        requested: Option<&str>,
    ) -> Result<Option<Vec<String>>, NexusError> {
        if headed_runtime_kind(kind) != HeadedRuntimeKind::ClaudeNative
            || requested.is_some()
            || !self.unstarted_conversation(row).await?
        {
            return Ok(None);
        }
        let (model, effort) =
            nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                .find_configured_model_effort(&row.session_id)
                .await?;
        Ok(Some(nexus_harness_claude::headed::model_args(
            model.as_deref(),
            effort.as_deref(),
        )))
    }
}
