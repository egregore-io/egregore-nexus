//! Harness-neutral revive routing and headed transport reattachment.

use super::revive_headed::{EnsureAuthority, EnsureOutcome};
use super::*;

fn backend_from_legacy_fields(has_state: bool, has_tmux: bool, cap: Option<&str>) -> String {
    if has_tmux {
        "tmux"
    } else if has_state {
        "mux"
    } else {
        cap.unwrap_or("mux")
    }
    .into()
}

impl AppState {
    /// Operator ingress has already authenticated the caller. Select the exact stored Nexus
    /// session and reuse the ordinary two-stage explicit-resume authority; never guess a fresh
    /// launch from mutable name or provider-native identifiers.
    pub(crate) async fn resume_registered_session(
        &self,
        session: &SessionId,
    ) -> Result<nexus_contracts::SpawnResponse, ContractError> {
        let invalid = |reason: &str| {
            NexusError::Invalid(format!("cannot resume {session}: {reason}")).to_contract_error()
        };
        let row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("resume session {session}")).to_contract_error()
            })?;
        if !row.is_agent() {
            return Err(invalid("target is not an agent runtime"));
        }
        let agent_id = row
            .agent_id
            .as_deref()
            .ok_or_else(|| invalid("target has no durable agent identity"))?;
        let identity = nexus_store::repos::Agents::new(&self.store)
            .find_by_id(agent_id)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| invalid("agent identity is absent"))?;
        if identity.disabled_at.is_some() {
            return Err(invalid("agent identity is disabled"));
        }
        let resumed = self.explicit_resume_row(row, None).await?;
        if &resumed != session {
            return Err(invalid("resume returned a different canonical session"));
        }
        Ok(nexus_contracts::SpawnResponse {
            session_id: resumed,
        })
    }

    pub async fn drain_model_reporting_for_shutdown(
        &self,
        budget: std::time::Duration,
    ) -> Result<(), NexusError> {
        self.model_reporting.shutdown(budget).await
    }

    pub async fn ensure_alive(
        &self,
        name_or_id: &str,
        project: &str,
    ) -> Result<SessionId, ContractError> {
        let agents = Agents::new(&self.store);
        if let AgentRef::Id(agent_id) = AgentRef::parse(name_or_id) {
            if agents
                .find_by_id(&agent_id)
                .await
                .map_err(|e| e.to_contract_error())?
                .is_some()
            {
                return self.ensure_alive_agent(&agent_id).await;
            }
        }
        match agents
            .resolve_ref("", &AgentRef::Name(name_or_id.to_string()), true)
            .await
        {
            Ok(agent) => match self.ensure_alive_agent(&agent.agent_id).await {
                Ok(sid) => Ok(sid),
                Err(e) if e.code == nexus_contracts::codes::NOT_FOUND => {
                    self.ensure_alive_row(self.resolve_session_by_name(name_or_id, project).await?)
                        .await
                }
                Err(e) => Err(e),
            },
            Err(NexusError::NotFound(_)) => {
                self.ensure_alive_row(self.resolve_session_by_name(name_or_id, project).await?)
                    .await
            }
            Err(e) => Err(e.to_contract_error()),
        }
    }

    pub async fn ensure_alive_agent(&self, agent_id: &str) -> Result<SessionId, ContractError> {
        let sessions = Sessions::new(&self.store);
        let row = match sessions
            .active_runtime_session_for_agent(agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            Some(row) => row,
            None => sessions
                .find_by_agent_id(agent_id)
                .await
                .map_err(|e| e.to_contract_error())?
                .ok_or_else(|| ContractError {
                    code: nexus_contracts::codes::NOT_FOUND,
                    message: format!("agent id {agent_id} has no runtime session"),
                })?,
        };
        self.ensure_alive_row(row).await
    }

    pub(crate) async fn explicit_resume_codex_row(
        &self,
        row: SessionRow,
        thread_id: &str,
    ) -> Result<SessionId, ContractError> {
        self.ensure_codex_resume_row_live(row, thread_id, EnsureAuthority::ExplicitOperatorResume)
            .await
    }

    pub(crate) async fn explicit_resume_codex_appserver_row(
        &self,
        row: SessionRow,
        thread_id: &str,
    ) -> Result<SessionId, ContractError> {
        self.ensure_codex_appserver_live_row_with_thread_and_authority(
            row,
            Some(thread_id),
            EnsureAuthority::ExplicitOperatorResume,
        )
        .await
    }

    pub(crate) async fn explicit_resume_row(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
    ) -> Result<SessionId, ContractError> {
        self.ensure_alive_row_with_native_request_for_authority(
            row,
            requested_key,
            EnsureAuthority::ExplicitOperatorResume,
        )
        .await
    }

    pub(crate) async fn ensure_codex_resume_row_live(
        &self,
        row: SessionRow,
        thread_id: &str,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        if row.transport.as_deref() == Some("codex-appserver")
            || (row.agent.as_deref() == Some("codex") && row.transport.as_deref() != Some("acp"))
        {
            self.ensure_codex_appserver_live_row_with_thread_and_authority(
                row,
                Some(thread_id),
                authority,
            )
            .await
        } else {
            self.ensure_alive_row_with_native_request_for_authority(
                row,
                Some(thread_id),
                authority,
            )
            .await
        }
    }

    pub(crate) async fn ensure_alive_row(
        &self,
        row: SessionRow,
    ) -> Result<SessionId, ContractError> {
        self.ensure_alive_row_with_authority(row, EnsureAuthority::AutomaticWake)
            .await
    }

    /// Feed a confirmed unhealthy transport into the one durable supervisor. This callback
    /// admits work only; it never launches, waits for stability, or creates a second retry budget.
    pub(crate) async fn recover_unhealthy_session(&self, session: &SessionId) -> bool {
        if self.presence.is_background_offline_fenced() {
            return false;
        }
        let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(session).await else {
            return false;
        };
        match self.admit_health_detector_failure(&row).await {
            Ok(admitted) => admitted,
            Err(error) => {
                tracing::warn!(target: "nexus::revive", session=%session, %error, "health detector supervision admission failed closed");
                // Do not fall through to an independent recovery policy on storage uncertainty.
                true
            }
        }
    }

    /// Tear down and unbind a wedged/unhealthy session backend so it cannot stay bound and block
    /// a subsequent `ExplicitOperatorResume` with `RevivePlan::AlreadyLive`.
    pub(crate) async fn teardown_unhealthy_session(&self, session: &SessionId) {
        if let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(session).await {
            self.teardown_harness_row(&row).await;
        } else {
            self.revoke_mcp_hub_tokens_for_session(session).await;
            if let Some(pty) = &self.pty {
                pty.kill_and_wait(session).await;
            }
            if let Some(agent) = &self.agent_concrete {
                let _ = agent.detach_session(session, true).await;
            }
        }
        if let Some(w) = &self.loop_wiring {
            w.teardown_session_transports(session);
        }
    }

    pub(crate) async fn ensure_alive_row_with_authority(
        &self,
        row: SessionRow,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        self.ensure_alive_row_with_native_request_for_authority(row, None, authority)
            .await
    }

    pub(crate) async fn ensure_alive_row_with_native_request_for_authority(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        let route = revive_route(row.transport.as_deref());
        if let Some(requested) = requested_key {
            if route != ReviveRoute::OpenCodePlugin {
                self.validate_requested_native_key_for_row(&row, requested)
                    .await?;
            }
        }
        match route {
            ReviveRoute::Acp => {
                self.ensure_live_row_with_key_and_authority(row, requested_key, authority)
                    .await
            }
            ReviveRoute::Pty => {
                self.ensure_harness_live_row_with_authority(row, authority)
                    .await
            }
            ReviveRoute::CodexAppServer => {
                self.ensure_codex_appserver_live_row_with_thread_and_authority(row, None, authority)
                    .await
            }
            ReviveRoute::OpenCodePlugin => {
                self.ensure_opencode_plugin_live_row_with_key_and_authority(
                    row,
                    requested_key,
                    authority,
                )
                .await
            }
        }
    }

    pub async fn ensure_codex_appserver_live(
        &self,
        name: &str,
        project: &str,
    ) -> Result<SessionId, ContractError> {
        self.ensure_codex_appserver_live_row(self.resolve_session_by_name(name, project).await?)
            .await
    }

    pub(crate) async fn ensure_codex_appserver_live_row(
        &self,
        row: SessionRow,
    ) -> Result<SessionId, ContractError> {
        self.ensure_codex_appserver_live_row_with_thread_and_authority(
            row,
            None,
            EnsureAuthority::AutomaticWake,
        )
        .await
    }

    pub(crate) async fn ensure_codex_appserver_live_row_with_thread_and_authority(
        &self,
        mut row: SessionRow,
        requested_thread_id: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed Codex runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() || self.pty.is_none() {
            if authority == EnsureAuthority::ExplicitOperatorResume {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        if let Some(tid) = requested_thread_id {
            let _ = persist_codex_thread_binding_once(&self.store, &session, tid)
                .await
                .map_err(|e| e.to_contract_error())?;
            row.harness_session_id = Some(tid.into());
        }
        let (project, paused) = (row.project.clone(), row.paused);
        let durable_was_not_responding = row.presence.as_deref() == Some("not_responding");
        let (sid, outcome) = self
            .ensure_via_two_stage(row, requested_thread_id, authority)
            .await?;
        if matches!(outcome, EnsureOutcome::AlreadyLive) {
            if durable_was_not_responding && authority == EnsureAuthority::ExplicitOperatorResume {
                let _ = self.presence.recover_online(&sid).await;
            }
            if !self.model_reporting.has_live_observer(&sid) {
                let _ = self.presence.materialize_online(&sid).await;
                self.ensure_live_headed_model_observer(&sid).await;
            }
            self.make_live_agent_wakeable(&sid, &project, paused).await;
        }
        Ok(sid)
    }

    #[doc(hidden)]
    pub async fn finish_codex_appserver_resume(
        &self,
        name: &str,
        session: &SessionId,
        project: &str,
        paused: bool,
    ) -> Result<SessionId, ContractError> {
        self.presence.materialize_online_for_resume(session).await?;
        self.make_live_agent_wakeable(session, project, paused)
            .await;
        self.append_agent_lifecycle_best_effort(name, session, "resume", "codex app-server resume")
            .await;
        Ok(session.clone())
    }

    pub async fn ensure_opencode_plugin_live(
        &self,
        name: &str,
        project: &str,
    ) -> Result<SessionId, ContractError> {
        self.ensure_opencode_plugin_live_row(self.resolve_session_by_name(name, project).await?)
            .await
    }

    pub(crate) async fn ensure_opencode_plugin_live_row(
        &self,
        row: SessionRow,
    ) -> Result<SessionId, ContractError> {
        self.ensure_opencode_plugin_live_row_with_key_and_authority(
            row,
            None,
            EnsureAuthority::AutomaticWake,
        )
        .await
    }

    pub(crate) async fn ensure_opencode_plugin_live_row_with_key_and_authority(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed OpenCode runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() || self.pty.is_none() {
            if authority == EnsureAuthority::ExplicitOperatorResume {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        let project = row.project.clone();
        let durable_was_not_responding = row.presence.as_deref() == Some("not_responding");
        let (sid, outcome) = self
            .ensure_via_two_stage(row, requested_key, authority)
            .await?;
        if matches!(outcome, EnsureOutcome::AlreadyLive) {
            if durable_was_not_responding && authority == EnsureAuthority::ExplicitOperatorResume {
                let _ = self.mark_rebound_agent_live(&sid).await;
            }
            let _ = self
                .attach_opencode_plugin_session_machinery(&sid, &project)
                .await;
            self.ensure_live_headed_model_observer(&sid).await;
        }
        Ok(sid)
    }

    pub async fn ensure_harness_live(
        &self,
        name: &str,
        project: &str,
    ) -> Result<SessionId, ContractError> {
        self.ensure_harness_live_row(self.resolve_session_by_name(name, project).await?)
            .await
    }

    pub(crate) async fn ensure_harness_live_row(
        &self,
        row: SessionRow,
    ) -> Result<SessionId, ContractError> {
        self.ensure_harness_live_row_with_authority(row, EnsureAuthority::AutomaticWake)
            .await
    }

    pub(crate) async fn ensure_harness_live_row_with_authority(
        &self,
        row: SessionRow,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed harness runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() {
            if authority == EnsureAuthority::ExplicitOperatorResume {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        if row.agent.as_deref() == Some("codex")
            || row.transport.as_deref() == Some("codex-appserver")
        {
            return self
                .ensure_codex_appserver_live_row_with_thread_and_authority(row, None, authority)
                .await;
        }
        if self.pty.is_none() {
            if authority == EnsureAuthority::ExplicitOperatorResume {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        let durable_was_not_responding = row.presence.as_deref() == Some("not_responding");
        let (sid, outcome) = self.ensure_via_two_stage(row, None, authority).await?;
        if matches!(outcome, EnsureOutcome::AlreadyLive)
            && self.agent.is_harness_alive(&sid) == Some(true)
        {
            let ensured_binding = self
                .pty
                .as_ref()
                .and_then(|p| p.transport().harness_for(&sid).ok());
            if durable_was_not_responding && authority == EnsureAuthority::ExplicitOperatorResume {
                let _ = self.mark_rebound_agent_live(&sid).await;
            }
            if !self.model_reporting.has_live_observer(&sid) {
                let _ = self.mark_rebound_agent_live(&sid).await;
                self.ensure_live_headed_model_observer(&sid).await;
            }
            self.repair_already_live_pty_offline_hold(&sid, ensured_binding.as_ref())
                .await;
        }
        Ok(sid)
    }

    pub(super) fn codex_revive_model_profile() -> nexus_agent::adapter::NativeModelReportingProfile
    {
        nexus_harness_codex::app_server::model_reporting::profile()
    }
    pub(super) fn opencode_revive_model_profile(
    ) -> nexus_agent::adapter::NativeModelReportingProfile {
        nexus_agent::adapter::opencode::native::model_profile()
    }
    pub(super) fn hermes_revive_model_profile() -> nexus_agent::adapter::NativeModelReportingProfile
    {
        nexus_agent::adapter::hermes::native::model_profile()
    }

    pub(super) async fn resolve_headed_revive_viewer_backend(
        &self,
        kind: &HarnessId,
        session: &SessionId,
        cap: Option<&str>,
    ) -> Result<String, ContractError> {
        match headed_runtime_kind(kind) {
            HeadedRuntimeKind::HermesGateway => Ok(HermesRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(session)
                .await
                .map_err(|e| e.to_contract_error())?
                .map(|s| s.viewer_backend)
                .or_else(|| cap.map(str::to_string))
                .unwrap_or_else(|| "mux".into())),
            HeadedRuntimeKind::ClaudeNative => {
                let s = nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(session)
                    .await
                    .map_err(|e| e.to_contract_error())?;
                Ok(backend_from_legacy_fields(
                    s.is_some(),
                    s.as_ref()
                        .is_some_and(|x| x.tmux_socket.is_some() || x.tmux_session.is_some()),
                    cap,
                ))
            }
            HeadedRuntimeKind::AntigravityNative => {
                let s = nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(
                    &self.store,
                )
                .find_by_runtime_id(session)
                .await
                .map_err(|e| e.to_contract_error())?;
                Ok(backend_from_legacy_fields(
                    s.is_some(),
                    s.as_ref()
                        .is_some_and(|x| x.tmux_socket.is_some() || x.tmux_session.is_some()),
                    cap,
                ))
            }
            _ => Ok(cap.unwrap_or("mux").into()),
        }
    }

    pub(super) async fn resolve_codex_revive_seed(
        &self,
        row: &SessionRow,
        requested_thread_id: Option<&str>,
    ) -> Result<
        (
            String,
            String,
            Vec<std::path::PathBuf>,
            Option<&'static str>,
        ),
        ContractError,
    > {
        let state = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
            .find_by_runtime_id(&row.session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        let cap = self.find_identity_capsule(&row.session_id).await?;
        let persisted = if state.is_some() {
            nexus_harness_codex::storage::codex_runtime_viewer_backend(state.as_ref())
        } else {
            cap.as_ref()
                .and_then(|c| c.backend.as_deref())
                .unwrap_or("mux")
        };
        let fallback = (persisted == "tmux").then_some("legacy_backend_fallback_to_pty");
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
        let seed = nexus_harness_codex::storage::codex_runtime_revive_seed(
            &std::path::PathBuf::from(&home),
            &row.session_id,
            state.as_ref(),
            row.harness_session_id.as_deref(),
        );
        let homes = state
            .as_ref()
            .and_then(|s| s.codex_home.clone())
            .into_iter()
            .collect();
        let tid = requested_thread_id
            .map(str::to_string)
            .or(seed.thread_id)
            .or_else(|| nexus_harness_codex::latest_rollout_thread_id(&seed.rollout_root))
            .ok_or_else(|| ContractError {
                code: -32004,
                message: format!("cannot revive headed codex session {}: no stored codex thread id and no rollout under {}", row.session_id, seed.rollout_root.display()),
            })?;
        Ok((
            seed.state_dir.to_string_lossy().into_owned(),
            tid,
            homes,
            fallback,
        ))
    }

    #[doc(hidden)]
    pub async fn headed_revive_tail_for_row(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
    ) -> Result<Vec<String>, ContractError> {
        self.headed_revive_tail_for_row_with_key(row, kind, None)
            .await
    }

    pub(super) async fn headed_revive_tail_for_row_with_key(
        &self,
        row: &SessionRow,
        kind: &HarnessId,
        validated_key: Option<&str>,
    ) -> Result<Vec<String>, ContractError> {
        let harness = harness_registry_by_id(kind);
        if let nexus_harness_core::ResumeStyle::Flag(prefix) = harness.resume_style() {
            let (sidecar_key, add_dirs, mode) = if kind.as_str() == "agy" {
                self.antigravity_sidecar_revive_spec(&row.session_id)
                    .await?
            } else {
                let k = nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                    .find_by_runtime_id(&row.session_id)
                    .await
                    .map_err(|e| e.to_contract_error())?
                    .and_then(|s| s.claude_session_id);
                (k, Vec::new(), None)
            };
            let cap = self
                .find_identity_capsule(&row.session_id)
                .await?
                .and_then(|c| c.native_resume_key);
            let Some(native_id) = validated_key
                .map(str::to_owned)
                .or(cap)
                .or(sidecar_key)
                .or_else(|| row.harness_session_id.clone())
                .filter(|id| !id.is_empty())
            else {
                return Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: format!("cannot revive headed {} {}:{} without a stored {} session id; refusing unsafe --continue", harness.program(), row.display_name(), row.session_id.0, prefix.join(" ")),
                });
            };
            if headed_runtime_kind(kind) == HeadedRuntimeKind::AntigravityNative {
                return Ok(nexus_harness_antigravity::headed::build_revive_tail(
                    &native_id,
                    &add_dirs,
                    mode.as_deref(),
                ));
            }
            if headed_runtime_kind(kind) == HeadedRuntimeKind::ClaudeNative {
                let (configured_model, configured_effort) =
                    nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                        .find_configured_model_effort(&row.session_id)
                        .await
                        .map_err(|e| e.to_contract_error())?;
                return Ok(nexus_harness_claude::headed::build_revive_tail(
                    &native_id,
                    configured_model.as_deref(),
                    configured_effort.as_deref(),
                ));
            }
            let mut tail: Vec<String> = prefix.iter().map(|s| s.to_string()).collect();
            tail.push(native_id);
            return Ok(tail);
        }
        harness
            .revive_tail()
            .map(|t| t.argv)
            .map_err(|e| ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: format!("harness revive tail failed: {e}"),
            })
    }

    pub(super) async fn attach_pty_session_machinery_checked(
        &self,
        supervisor: &Arc<PtySupervisor>,
        session: &SessionId,
        project: &str,
        harness: Option<&str>,
        paused: bool,
    ) -> Result<(), ContractError> {
        self.attach_pty_session_machinery_with_online_mode(
            supervisor, session, project, harness, paused, false,
        )
        .await
    }

    /// Attach stream/forwarder/monitor machinery for a headed PTY runtime, optionally deferring
    /// `Online` presence and dispatch-loop activation until startup readiness is confirmed.
    pub(super) async fn attach_pty_session_machinery_with_online_mode(
        &self,
        supervisor: &Arc<PtySupervisor>,
        session: &SessionId,
        project: &str,
        harness: Option<&str>,
        paused: bool,
        defer_online: bool,
    ) -> Result<(), ContractError> {
        if !defer_online {
            self.mark_rebound_agent_live(session).await?;
        }
        if let Some(w) = &self.loop_wiring {
            self.spawn_raw_stream_writer_for_terminal(session).await;
            match headed_runtime_from_agent_token(harness) {
                HeadedRuntimeKind::ClaudeNative => {
                    self.spawn_claude_native_forwarder_with_model_reporting(session, !defer_online)
                        .await;
                    self.kick_setup_monitor();
                }
                HeadedRuntimeKind::AntigravityNative => {
                    self.spawn_antigravity_native_forwarder_with_model_reporting(
                        session,
                        !defer_online,
                    )
                    .await;
                    self.kick_setup_monitor();
                }
                HeadedRuntimeKind::OpenCodePlugin => {
                    self.spawn_opencode_native_forwarder_if_needed(session)
                        .await
                }
                HeadedRuntimeKind::HermesGateway => {
                    self.spawn_hermes_native_forwarder_if_needed(session).await
                }
                HeadedRuntimeKind::CodexAppServer => {}
                HeadedRuntimeKind::Screen => {
                    let rx = supervisor
                        .pty_output(session)
                        .unwrap_or_else(|| broadcast::channel::<Vec<u8>>(1).1);
                    spawn_pty_reply_reader(
                        session.to_owned(),
                        rx,
                        w.events.clone(),
                        w.bell.clone(),
                        1500,
                    );
                }
            }
            if !defer_online {
                let transition = w.store.lock_presence_transition().await;
                w.registry.set(
                    session,
                    if paused {
                        nexus_dispatch::AgentState::Paused
                    } else {
                        nexus_dispatch::AgentState::Idle
                    },
                );
                w.spawn_loop_under_transition(session, project, &transition);
                w.ring(session);
            }
        }
        if !defer_online {
            let _ = self
                .append_agent_lifecycle_for_session(session, "resume")
                .await;
        }
        Ok(())
    }

    /// Complete the deferred `Online` presence + dispatch-loop activation for a startup-revived
    /// headed PTY runtime strictly after revalidating the exact captured `HeadedBinding` witness
    /// (current, child alive, `InputHealth::Healthy`, and caller still authorized) across every
    /// awaited step so a stale readiness proof can never publish `Online` or ring dispatch.
    pub(super) async fn activate_revived_pty_online_checked(
        &self,
        session: &SessionId,
        project: &str,
        paused: bool,
        witness: &Arc<crate::daemon::pty_transport::HeadedBinding>,
        is_authorized: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), PtyOnlineActivationError> {
        use crate::daemon::pty_transport::HeadedWitnessState;
        use crate::daemon::services::presence::CheckedOnlineRecoveryError;
        let check_witness = || -> Result<(), PtyOnlineActivationError> {
            if !is_authorized() {
                return Err(PtyOnlineActivationError::ReplacedOrCancelled);
            }
            let Some(pty) = &self.pty else {
                return Err(PtyOnlineActivationError::ReplacedOrCancelled);
            };
            match pty.transport().inspect_binding_state(session, witness) {
                HeadedWitnessState::Healthy => Ok(()),
                HeadedWitnessState::Unresponsive => {
                    Err(PtyOnlineActivationError::InputUnresponsive)
                }
                HeadedWitnessState::ChildExited => Err(PtyOnlineActivationError::ChildExited),
                HeadedWitnessState::ReplacedOrUnbound => {
                    Err(PtyOnlineActivationError::ReplacedOrCancelled)
                }
            }
        };
        check_witness()?;
        if let Some(w) = &self.loop_wiring {
            {
                let transition = Arc::new(w.store.lock_presence_transition().await);
                self.presence
                    .recover_online_checked_under_transition(session, &transition, &check_witness)
                    .await
                    .map_err(|err| match err {
                        CheckedOnlineRecoveryError::WitnessLost(lost) => lost,
                        CheckedOnlineRecoveryError::Store(e) => {
                            PtyOnlineActivationError::Store(e.to_contract_error())
                        }
                    })?;
            }
            // Attach deferred native model reporting strictly after the runtime is marked live
            // and before spawning/ringing dispatch, so Claude/Antigravity come online with a live
            // observer and never fail or race against `!runtime.active` (T-1130).
            self.ensure_live_headed_model_observer(session).await;
            let transition = w.store.lock_presence_transition().await;
            match check_witness() {
                Ok(()) | Err(PtyOnlineActivationError::InputUnresponsive) => {
                    w.registry.set(
                        session,
                        if paused {
                            nexus_dispatch::AgentState::Paused
                        } else {
                            nexus_dispatch::AgentState::Idle
                        },
                    );
                    w.spawn_loop_under_transition(session, project, &transition);
                    w.ring(session);
                }
                Err(PtyOnlineActivationError::ReplacedOrCancelled) => {
                    return Err(PtyOnlineActivationError::ReplacedOrCancelled);
                }
                Err(PtyOnlineActivationError::ChildExited | PtyOnlineActivationError::Store(_)) => {}
            }
        } else {
            {
                let transition = Arc::new(self.store.lock_presence_transition().await);
                self.presence
                    .recover_online_checked_under_transition(session, &transition, &check_witness)
                    .await
                    .map_err(|err| match err {
                        CheckedOnlineRecoveryError::WitnessLost(lost) => lost,
                        CheckedOnlineRecoveryError::Store(e) => {
                            PtyOnlineActivationError::Store(e.to_contract_error())
                        }
                    })?;
            }
            self.ensure_live_headed_model_observer(session).await;
        }
        let _ = self
            .append_agent_lifecycle_for_session(session, "resume")
            .await;
        Ok(())
    }

    pub(crate) async fn attach_opencode_plugin_session_machinery(
        &self,
        session: &SessionId,
        project: &str,
    ) -> Result<(), ContractError> {
        self.spawn_raw_stream_writer_for_terminal(session).await;
        self.spawn_opencode_native_forwarder_if_needed(session)
            .await;
        if let Some(w) = &self.loop_wiring {
            w.spawn_loop(session, project).await;
            w.ring(session);
        }
        self.mark_rebound_agent_live(session).await?;
        let _ = self
            .append_agent_lifecycle_for_session(session, "resume")
            .await;
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum PtyOnlineActivationError {
    ReplacedOrCancelled,
    ChildExited,
    InputUnresponsive,
    Store(ContractError),
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FreshLaunchFence {
    pub(crate) admission_epoch: u64,
    pub(crate) tombstone_cleared: bool,
}

impl AppState {
    pub(crate) async fn capture_launch_admission_epoch(
        &self,
        agent_id: &str,
        session: &SessionId,
    ) -> FreshLaunchFence {
        let admission_epoch = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(agent_id), session)
            .await
            .revocation_epoch();
        FreshLaunchFence {
            admission_epoch,
            tombstone_cleared: false,
        }
    }

    pub(crate) async fn teardown_failed_operator_stop_clear(&self, session: &SessionId) {
        if let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(session).await {
            self.teardown_harness_row(&row).await;
        }
        if let Some(w) = &self.loop_wiring {
            w.teardown_session_transports(session);
        }
        let _ = self.presence.mark_transport_offline(session).await;
    }

    pub(crate) async fn admit_fresh_initial_prompt(
        &self,
        registered: &RegisteredRuntime,
        fence: &mut FreshLaunchFence,
    ) -> Result<crate::daemon::runtime_revive_gate::LifecycleLease, ContractError> {
        let lease = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(&registered.agent_id), &registered.session)
            .await;
        if lease.revocation_epoch() != fence.admission_epoch {
            self.fail_initial_prompt_runtime(registered).await;
            return Err(ContractError {
                code: -32004,
                message: "runtime lifecycle was stopped or replaced during launch".into(),
            });
        }
        if !fence.tombstone_cleared {
            if let Err(err) = self
                .clear_operator_stop_under_lease(
                    &lease,
                    &registered.session.0,
                    Some(&registered.agent_id),
                )
                .await
            {
                self.fail_initial_prompt_runtime(registered).await;
                return Err(err);
            }
            fence.admission_epoch = lease.revocation_epoch();
            fence.tombstone_cleared = true;
        }
        Ok(lease)
    }

    pub(crate) async fn wake_registered_runtime_if_admitted(
        &self,
        registered: &RegisteredRuntime,
        fence: FreshLaunchFence,
    ) -> Result<(), ContractError> {
        let lease = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(&registered.agent_id), &registered.session)
            .await;
        if lease.revocation_epoch() != fence.admission_epoch {
            self.teardown_failed_operator_stop_clear(&registered.session)
                .await;
            return Err(ContractError {
                code: -32004,
                message: "runtime lifecycle was stopped or replaced during launch".into(),
            });
        }
        if let Err(err) = self.wake_registered_runtime(registered).await {
            self.teardown_failed_operator_stop_clear(&registered.session)
                .await;
            return Err(err.to_contract_error());
        }
        Ok(())
    }

    pub(crate) async fn finish_fresh_launch(
        &self,
        agent_id: &str,
        session: SessionId,
        fence: FreshLaunchFence,
    ) -> Result<SpawnResponse, ContractError> {
        let lease = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(agent_id), &session)
            .await;
        if lease.revocation_epoch() != fence.admission_epoch {
            self.teardown_failed_operator_stop_clear(&session).await;
            return Err(ContractError {
                code: -32004,
                message: "runtime lifecycle was stopped or replaced during launch".into(),
            });
        }
        if !fence.tombstone_cleared {
            if let Err(err) = self
                .clear_operator_stop_under_lease(&lease, &session.0, Some(agent_id))
                .await
            {
                self.teardown_failed_operator_stop_clear(&session).await;
                return Err(err);
            }
        }
        if let Some(row) = Sessions::new(&self.store)
            .find_by_session_id(&session)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            if let Err(error) = self.enroll_supervision_locked(&row, true).await {
                self.teardown_failed_operator_stop_clear(&session).await;
                return Err(error.to_contract_error());
            }
        }
        Ok(SpawnResponse {
            session_id: session,
        })
    }

    pub(crate) async fn same_identity_resume_row(
        &self,
        req: &SpawnRequest,
        project: &str,
    ) -> Result<Option<SessionRow>, ContractError> {
        let harness = harness_registry_by_id(&req.kind);
        if req.initial_prompt.is_some() || req.name.is_none() {
            return Ok(None);
        }
        let (expected_transport, requested_key) = if req.headless {
            if !matches!(req.backend.as_deref(), None | Some("acp")) {
                return Ok(None);
            }
            let Some(key) = req.resume.as_deref().filter(|k| !k.is_empty()) else {
                return Ok(None);
            };
            ("acp", key)
        } else {
            if !harness.resume_launch_revives_in_place() {
                return Ok(None);
            }
            let nexus_harness_core::ResumeStyle::Flag(prefix) = harness.resume_style() else {
                return Ok(None);
            };
            let Some(key) = pure_flag_resume_request_key(harness, prefix, &req.harness_args) else {
                return Ok(None);
            };
            ("pty", key)
        };
        let Ok(id) = self
            .resolve_launch_identity_for_session(req, project, &nexus_common::new_session_id())
            .await
        else {
            return Ok(None);
        };
        let sessions = Sessions::new(&self.store);
        let row = match sessions
            .active_runtime_session_for_agent(&id.agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            Some(row) => Some(row),
            None => sessions
                .find_by_agent_id(&id.agent_id)
                .await
                .map_err(|e| e.to_contract_error())?,
        };
        let Some(row) = row.filter(|r| {
            r.is_agent()
                && r.transport.as_deref() == Some(expected_transport)
                && r.agent.as_deref() == Some(req.kind.as_str())
        }) else {
            return Ok(None);
        };
        let Ok(Some(stored)) = self.stored_native_resume_key_for_row(&row, &req.kind).await else {
            return Ok(None);
        };
        Ok((stored == requested_key).then_some(row))
    }
}

fn pure_flag_resume_request_key<'a>(
    harness: &dyn nexus_harness_core::Harness,
    prefix: &[&str],
    args: &'a [String],
) -> Option<&'a str> {
    let parsed = harness.requested_native_resume_key(args).ok()?;
    if args.len() == prefix.len() + 1 && prefix.iter().eq(&args[..prefix.len()]) {
        return parsed.or_else(|| args.last().map(String::as_str).filter(|s| !s.is_empty()));
    }
    if prefix.len() == 1 && args.len() == 1 {
        if let Some(rest) = args[0]
            .strip_prefix(prefix[0])
            .and_then(|r| r.strip_prefix('='))
            .filter(|r| !r.is_empty())
        {
            return parsed.or(Some(rest));
        }
    }
    None
}
