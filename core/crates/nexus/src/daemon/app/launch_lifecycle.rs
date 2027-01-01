//! Launch identity, initial-prompt, recovery, and thread-wake orchestration.

use super::revive_headed::{EnsureAuthority, EnsureOutcome};
use super::*;

/// Return `true` only when a durable session's presence indicates it is genuinely offline or
/// unknown. `"busy"` is an active, live presence (set by `nexus status busy`) and must never be
/// treated as offline.
pub fn is_presence_durably_offline(presence: Option<&str>) -> bool {
    matches!(presence, None | Some("offline"))
}

impl AppState {
    pub async fn launch_agent(
        &self,
        req: SpawnRequest,
        caller_project: &str,
        owner: Option<&Caller>,
    ) -> Result<SpawnResponse, ContractError> {
        let started = std::time::Instant::now();
        let launch_trace_id = nexus_common::new_trace_id();
        let req_agent = req.name.clone().unwrap_or_default();
        let req_harness = format!("{:?}", req.kind);
        let req_mode = if req.headless { "headless" } else { "headed" };
        tracing::info!(
            target: "nexus::launch",
            event = "agent.launch.start",
            trace_id = %launch_trace_id,
            agent = %req_agent,
            harness = %req_harness,
            mode = req_mode,
            project = %caller_project,
            "starting agent launch"
        );
        let auto_reply = req.auto_reply;
        let response = match Box::pin(self.launch_agent_inner(req, caller_project, owner)).await {
            Ok(resp) => {
                let elapsed_ms = started.elapsed().as_millis() as u64;
                tracing::info!(
                    target: "nexus::launch",
                    event = "agent.launch.ok",
                    outcome = "ok",
                    trace_id = %launch_trace_id,
                    agent = %req_agent,
                    session_id = %resp.session_id,
                    harness = %req_harness,
                    mode = req_mode,
                    duration_ms = elapsed_ms,
                    "agent launch succeeded"
                );
                tracing::info!(
                    target: "nexus::launch",
                    event = "launch.ok",
                    outcome = "ok",
                    trace_id = %launch_trace_id,
                    agent = %req_agent,
                    session_id = %resp.session_id,
                    harness = %req_harness,
                    mode = req_mode,
                    duration_ms = elapsed_ms,
                    "launch succeeded"
                );
                resp
            }
            Err(err) => {
                let elapsed_ms = started.elapsed().as_millis() as u64;
                tracing::error!(
                    target: "nexus::launch",
                    event = "agent.launch.fail",
                    outcome = "fail",
                    trace_id = %launch_trace_id,
                    agent = %req_agent,
                    harness = %req_harness,
                    mode = req_mode,
                    duration_ms = elapsed_ms,
                    error = %err.message,
                    error_code = %err.code,
                    "agent launch failed"
                );
                tracing::error!(
                    target: "nexus::launch",
                    event = "launch.fail",
                    outcome = "fail",
                    trace_id = %launch_trace_id,
                    agent = %req_agent,
                    harness = %req_harness,
                    mode = req_mode,
                    duration_ms = elapsed_ms,
                    error = %err.message,
                    error_code = %err.code,
                    "launch failed"
                );
                return Err(err);
            }
        };
        if let Some(mode) = auto_reply {
            if let Ok(Some(row)) = Sessions::new(&self.store)
                .find_by_session_id(&response.session_id)
                .await
            {
                if let Some(agent_id) = row.agent_id.as_deref() {
                    let already_set = nexus_store::repos::Agents::new(&self.store)
                        .find_by_id(agent_id)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|agent| {
                            nexus_store::repos::parse_agent_auto_reply(
                                agent.metadata_json.as_deref(),
                            )
                        })
                        == Some(mode);
                    if !already_set {
                        self.persist_launch_auto_reply(agent_id, row.name.as_deref(), mode)
                            .await?;
                    }
                }
            }
        }
        Ok(response)
    }

    pub(crate) async fn persist_launch_auto_reply(
        &self,
        agent_id: &str,
        agent_name: Option<&str>,
        mode: nexus_contracts::AutoReplyMode,
    ) -> Result<(), ContractError> {
        let updated = nexus_store::repos::Metadata::new(&self.store)
            .set_agent_auto_reply(agent_id, mode)
            .await
            .map_err(|e| e.to_contract_error())?;
        self.ws
            .project(nexus_contracts::GatewayProjectionEffect {
                event_id: format!(
                    "identity-metadata:{agent_id}:{}:{}",
                    updated.revision,
                    uuid::Uuid::new_v4().simple()
                ),
                occurred_at: now(),
                kind: nexus_contracts::GatewayProjectionKind::IdentityMetadataUpdated,
                payload: serde_json::json!({
                    "agentId": agent_id,
                    "name": agent_name,
                    "metadata": updated.metadata,
                    "revision": updated.revision,
                }),
            })
            .await;
        Ok(())
    }

    pub(crate) async fn resolve_existing_launch_id(
        &self,
        req: &SpawnRequest,
    ) -> Result<Option<LaunchIdentity>, nexus_contracts::ContractError> {
        let Some(AgentRef::Id(agent_id)) = req.name.as_deref().map(AgentRef::parse) else {
            return Ok(None);
        };
        let agent = Agents::new(&self.store)
            .find_by_id(&agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| nexus_contracts::ContractError {
                code: nexus_contracts::codes::NOT_FOUND,
                message: format!("agent id {agent_id} does not exist"),
            })?;
        if agent.disabled_at.is_some() {
            return Err(NexusError::Unauthorized.to_contract_error());
        }
        Ok(Some(LaunchIdentity {
            agent_id: agent.agent_id,
            name: agent.name,
            project: agent.project,
            created_new_agent: false,
        }))
    }

    #[doc(hidden)]
    pub async fn resolve_launch_identity_for_session(
        &self,
        req: &SpawnRequest,
        default_project: &str,
        session: &SessionId,
    ) -> Result<LaunchIdentity, NexusError> {
        let agents = Agents::new(&self.store);
        let identity_policy = spawn_identity_policy(req);
        match req.name.as_deref().map(AgentRef::parse) {
            Some(AgentRef::Id(agent_id)) => {
                let agent = agents
                    .find_by_id(&agent_id)
                    .await?
                    .ok_or_else(|| NexusError::NotFound(format!("agent id {agent_id}")))?;
                if agent.disabled_at.is_some() {
                    return Err(NexusError::Unauthorized);
                }
                Ok(LaunchIdentity {
                    agent_id: agent.agent_id,
                    name: agent.name,
                    project: agent.project,
                    created_new_agent: false,
                })
            }
            Some(AgentRef::Name(name)) => {
                let _ = identity_policy;
                if name.contains('@') {
                    return Err(NexusError::Invalid(
                        "local agent name must not contain '@' (`name@node` is reserved for linked remote agents)".into(),
                    ));
                }
                if let Some(agent) = agents.find_by_project_name(default_project, &name).await? {
                    if agent.disabled_at.is_some() {
                        return Err(NexusError::Unauthorized);
                    }
                    return Ok(LaunchIdentity {
                        agent_id: agent.agent_id,
                        name: agent.name,
                        project: agent.project,
                        created_new_agent: false,
                    });
                }
                if let Some(agent) = agents.find_by_name(&name).await? {
                    if agent.project != default_project {
                        return Err(NexusError::DuplicateName(name));
                    }
                    if agent.disabled_at.is_some() {
                        return Err(NexusError::Unauthorized);
                    }
                    return Ok(LaunchIdentity {
                        agent_id: agent.agent_id,
                        name: agent.name,
                        project: agent.project,
                        created_new_agent: false,
                    });
                }
                Ok(LaunchIdentity {
                    agent_id: format!("a_{}", session.0),
                    name: Some(name),
                    project: default_project.to_string(),
                    created_new_agent: true,
                })
            }
            None => Ok(LaunchIdentity {
                agent_id: format!("a_{}", session.0),
                name: None,
                project: default_project.to_string(),
                created_new_agent: true,
            }),
        }
    }

    /// The `launch` registry method — make a launched agent an **addressable, wakeable bus member**.
    ///
    /// This is the orchestration the bare `AgentTurnExecutionPort::launch` cannot do alone (it lives
    /// below identity + realtime). It:
    ///
    /// 1. **opens + binds the adapter** (`agent.launch`) → the canonical `session_id`,
    /// 2. **registers the identity row** under that same `session_id` (so the agent appears in
    ///    `members` and `IdentityPort::resolve(name)` works → `dm <name>` resolves a recipient), and
    /// 3. **spawns the per-agent [`EventLoop`]** bound to that session (so a `dm`'s ring wakes the
    ///    loop → `drain_once` → `inject_turn`).
    ///
    /// Without the loop wiring (mock-port [`AppState::new`]) step 3 is a no-op and step 2 still runs
    /// against the shared store, so the agent is at least addressable. The same
    /// [`AppState::register_and_wake`] tail also backs the admin-tier `admin.spawn` path, so both
    /// spawn routes produce an addressable + wakeable member.
    ///
    /// `caller_project` is the resolved caller's project — the launched agent is registered in **that**
    /// project (so the caller's project-scoped `members`/`resolve` see it), unless the request itself
    /// names a project. It must NOT fall back to `self.project` (the daemon default is empty on the
    /// production [`AppState::wire`] path): a `nexus launch <kind>` with no `--project` carries no
    /// project on the request, and defaulting to the empty project would register the agent invisibly
    /// — unfindable + unresolvable from the caller's own project.
    pub(crate) fn initial_prompt_events(&self) -> Arc<dyn EventSink> {
        self.loop_wiring
            .as_ref()
            .map(|w| w.events.clone())
            .unwrap_or_else(|| Arc::new(self.ws.clone()))
    }

    pub(crate) fn initial_prompt_not_fresh_error() -> nexus_contracts::ContractError {
        NexusError::Invalid(
            "--initial-prompt is only valid for a fresh launch; use a normal prompt for resume, revive, attach, or existing agents"
                .into(),
        )
        .to_contract_error()
    }

    pub(crate) fn invalid_initial_prompt_error(
        message: impl Into<String>,
    ) -> nexus_contracts::ContractError {
        NexusError::Invalid(format!("invalid initial prompt: {}", message.into()))
            .to_contract_error()
    }

    pub(crate) async fn prepare_initial_prompt(
        &self,
        registered: &RegisteredRuntime,
        template: &str,
    ) -> Result<Option<PreparedInitialPrompt>, nexus_contracts::ContractError> {
        let vars = crate::initial_prompt::InitialPromptVars {
            name: registered.name.clone(),
            role: registered.role.clone(),
            harness: harness_token(&registered.kind).to_string(),
            agent_id: registered.agent_id.clone(),
            session_id: registered.session.0.clone(),
            runtime_id: registered.session.0.clone(),
            cwd: registered.cwd.clone(),
        };
        let rendered_prompt = crate::initial_prompt::render_initial_prompt(template, &vars)
            .map_err(|e| Self::invalid_initial_prompt_error(e.to_string()))?;
        let client_message_id = format!("initial-prompt:{}", registered.session.0);
        let outcome = InitialPromptDeliveries::new(&self.store)
            .insert_pending_once(InitialPromptInsert {
                runtime_id: registered.session.0.clone(),
                agent_id: registered.agent_id.clone(),
                session_id: registered.session.0.clone(),
                harness: harness_token(&registered.kind).to_string(),
                template: template.to_string(),
                rendered_prompt: rendered_prompt.clone(),
                client_message_id: client_message_id.clone(),
                created_at_ms: now(),
            })
            .await
            .map_err(|e| e.to_contract_error())?;
        match outcome {
            InitialPromptInsertOutcome::Pending | InitialPromptInsertOutcome::AlreadyPending => {
                Ok(Some(PreparedInitialPrompt {
                    rendered_prompt,
                    client_message_id,
                }))
            }
            InitialPromptInsertOutcome::AlreadyAccepted => Ok(None),
            InitialPromptInsertOutcome::AlreadyFailed => Err(NexusError::Invalid(format!(
                "initial prompt previously failed for runtime {}",
                registered.session.0
            ))
            .to_contract_error()),
        }
    }

    pub(crate) fn runtime_descriptor(
        session: &SessionId,
        agent_id: &str,
        name: Option<&str>,
        project: &str,
        kind: HarnessId,
        role: Option<String>,
        cwd: Option<String>,
    ) -> RegisteredRuntime {
        RegisteredRuntime {
            session: session.clone(),
            agent_id: agent_id.to_string(),
            name: name.map(str::to_string),
            project: project.to_string(),
            kind,
            role,
            cwd,
        }
    }

    pub(crate) fn initial_prompt_event(
        registered: &RegisteredRuntime,
        prepared: &PreparedInitialPrompt,
    ) -> WsEvent {
        WsEvent::AgentUpdate {
            session_id: registered.session.clone(),
            kind: nexus_contracts::AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": prepared.rendered_prompt,
                "clientMessageId": prepared.client_message_id,
                "source": "initial_prompt",
                "name": registered.name,
                "harness": harness_token(&registered.kind),
                "runtimeId": registered.session.0,
            }),
        }
    }

    pub(crate) async fn deliver_prepared_initial_prompt(
        &self,
        registered: &RegisteredRuntime,
        prepared: PreparedInitialPrompt,
        fence: &mut super::revive::FreshLaunchFence,
    ) -> Result<(), nexus_contracts::ContractError> {
        let accepted_event = Self::initial_prompt_event(registered, &prepared);
        let delivery = InitialPromptDeliveries::new(&self.store);
        let lease = match self.admit_fresh_initial_prompt(registered, fence).await {
            Ok(lease) => lease,
            Err(error) => {
                let _ = delivery
                    .mark_failed(&registered.session.0, &error.message, now())
                    .await;
                return Err(error);
            }
        };
        let prompt_ref = self.delivery_confirmation.announce_initial_prompt(
            &registered.session.0,
            &prepared.client_message_id,
            &prepared.rendered_prompt,
        );
        let mut first_poll_lease = Some(lease);
        let mut prompt_fut = std::pin::pin!(self.agent.prompt_observed(
            &registered.session,
            prepared.rendered_prompt,
            self.initial_prompt_events(),
            accepted_event,
        ));
        let prompt_result = std::future::poll_fn(|cx| {
            let lease = first_poll_lease.take();
            let result = std::future::Future::poll(prompt_fut.as_mut(), cx);
            drop(lease);
            result
        })
        .await;
        match prompt_result {
            Ok(()) => {
                prompt_ref.commit();
                delivery
                    .mark_accepted(&registered.session.0, now())
                    .await
                    .map_err(|e| e.to_contract_error())?;
                Ok(())
            }
            Err(error) => {
                drop(prompt_ref);
                let _ = delivery
                    .mark_failed(&registered.session.0, &error.message, now())
                    .await;
                Err(error)
            }
        }
    }

    /// Hand over a prepared initial prompt on a headless ACP session via the transport-written
    /// acceptance path (`submit_prompt_for_acceptance`), returning as soon as `session/prompt`
    /// has been written and flushed to stdin while live streaming and completion continue in the
    /// background. Falls back to `prompt_observed` only for mock adapters that return
    /// `METHOD_NOT_FOUND` (unsupported acceptance seam).
    pub(crate) async fn deliver_prepared_initial_prompt_for_acceptance(
        &self,
        registered: &RegisteredRuntime,
        prepared: PreparedInitialPrompt,
        fence: &mut super::revive::FreshLaunchFence,
    ) -> Result<(), nexus_contracts::ContractError> {
        let accepted_event = Self::initial_prompt_event(registered, &prepared);
        let delivery = InitialPromptDeliveries::new(&self.store);
        let lease = match self.admit_fresh_initial_prompt(registered, fence).await {
            Ok(lease) => lease,
            Err(error) => {
                let _ = delivery
                    .mark_failed(&registered.session.0, &error.message, now())
                    .await;
                return Err(error);
            }
        };
        let prompt_ref = self.delivery_confirmation.announce_initial_prompt(
            &registered.session.0,
            &prepared.client_message_id,
            &prepared.rendered_prompt,
        );
        let mut first_poll_lease = Some(lease);
        let mut accept_fut = std::pin::pin!(self.submit_prompt_for_acceptance(
            None,
            &registered.session,
            prepared.rendered_prompt.clone(),
            self.initial_prompt_events(),
            accepted_event.clone(),
        ));
        let accept_result = std::future::poll_fn(|cx| {
            let lease = first_poll_lease.take();
            let result = std::future::Future::poll(accept_fut.as_mut(), cx);
            drop(lease);
            result
        })
        .await;
        let prompt_result = match accept_result {
            Err(err) if err.code == nexus_contracts::codes::METHOD_NOT_FOUND => {
                self.agent
                    .prompt_observed(
                        &registered.session,
                        prepared.rendered_prompt,
                        self.initial_prompt_events(),
                        accepted_event,
                    )
                    .await
            }
            other => other,
        };
        match prompt_result {
            Ok(()) => {
                prompt_ref.commit();
                delivery
                    .mark_accepted(&registered.session.0, now())
                    .await
                    .map_err(|e| e.to_contract_error())?;
                Ok(())
            }
            Err(error) => {
                drop(prompt_ref);
                let _ = delivery
                    .mark_failed(&registered.session.0, &error.message, now())
                    .await;
                Err(error)
            }
        }
    }

    pub(crate) async fn fail_initial_prompt_runtime(&self, registered: &RegisteredRuntime) {
        if let Ok(Some(row)) = Sessions::new(&self.store)
            .find_by_session_id(&registered.session)
            .await
        {
            self.record_termination_mark_before_signal(
                &row.session_id,
                row.agent_id.as_deref(),
                nexus_store::repos::daemon_state::TerminationReason::Restart,
                None,
            )
            .await;
            self.teardown_harness_row(&row).await;
        } else {
            if let Some(agent) = &self.agent_concrete {
                let _ = agent.detach_session(&registered.session, true).await;
            }
            if let Some(pty) = &self.pty {
                let _ = pty.kill_and_wait(&registered.session).await;
            }
            self.detach_headless_proxy_route(
                harness_token(&registered.kind),
                &registered.session,
            )
            .await;
            self.revoke_mcp_hub_tokens_for_session(&registered.session)
                .await;
        }
        if let Some(w) = &self.loop_wiring {
            w.teardown_session_transports(&registered.session);
        }
        let _ = self
            .presence
            .mark_transport_offline(&registered.session)
            .await;
        let _ = self
            .release_native_session_bindings(&registered.session)
            .await;
    }

    /// Return `true` only when a fresh launch failure is a proven provider-limit refusal
    /// (`RateLimit`, `UsageLimit`, `QuotaExhausted`, `Overloaded`) or a proven sign-in /
    /// authentication refusal — never for generic timeouts or uncertain transport errors.
    pub(crate) fn is_launch_reservation_rollback_error(
        error: &nexus_contracts::ContractError,
    ) -> bool {
        let msg = error.message.as_str();
        let lower = msg.to_ascii_lowercase();
        let is_provider_limit = msg.contains("provider limit for ")
            && (msg.contains("(RateLimit)")
                || msg.contains("(UsageLimit)")
                || msg.contains("(QuotaExhausted)")
                || msg.contains("(Overloaded)"));
        if is_provider_limit {
            return true;
        }
        let is_proven_signin_refusal = lower.contains("operator action required for ")
            || lower.contains("operator action required")
            || lower.contains("acp error code -32000")
            || lower.contains("acp error code 401")
            || lower.contains("acp error code 402")
            || lower.contains("acp error code 403")
            || lower.contains("authentication required")
            || lower.contains("auth_required")
            || lower.contains("sign in required")
            || lower.contains("not logged in");
        is_proven_signin_refusal
    }

    /// Roll back ONLY an exact newly-reserved durable agent and its failed launch session when
    /// a fresh launch fails with a proven provider limit or proven sign-in refusal, freeing the
    /// agent name immediately without ever touching pre-existing agents.
    pub(crate) async fn rollback_new_launch_reservation_if_refused(
        &self,
        registered: &RegisteredRuntime,
        created_new_agent: bool,
        error: &nexus_contracts::ContractError,
    ) -> bool {
        if !created_new_agent || !Self::is_launch_reservation_rollback_error(error) {
            return false;
        }
        if registered.agent_id != format!("a_{}", registered.session.0) {
            return false;
        }
        // Strict lock order: RuntimeReviveGate BEFORE lock_presence_transition().
        let _lease = self
            .runtime_revive_gate
            .acquire_for_runtime(Some(&registered.agent_id), &registered.session)
            .await;
        let transition = Arc::new(self.store.lock_presence_transition().await);

        let Ok(Some(row)) = Sessions::new(&self.store)
            .find_by_session_id(&registered.session)
            .await
        else {
            return false;
        };
        if row.agent_id.as_deref() != Some(registered.agent_id.as_str()) {
            return false;
        }

        // Verify no other session or runtime exists for this newly minted agent_id.
        let other_sessions: i64 = match self
            .store
            .conn
            .query(
                "SELECT COUNT(*) FROM sessions WHERE agent_id = ?1 AND session_id != ?2",
                (registered.agent_id.as_str(), registered.session.0.as_str()),
            )
            .await
        {
            Ok(mut rows) => rows
                .next()
                .await
                .ok()
                .flatten()
                .and_then(|r| r.get::<i64>(0).ok())
                .unwrap_or(1),
            Err(_) => return false,
        };
        if other_sessions != 0 {
            return false;
        }
        let other_runtimes: i64 = match self
            .store
            .identity_conn()
            .query(
                "SELECT COUNT(*) FROM agent_runtimes WHERE agent_id = ?1 AND runtime_id != ?2",
                (registered.agent_id.as_str(), registered.session.0.as_str()),
            )
            .await
        {
            Ok(mut rows) => rows
                .next()
                .await
                .ok()
                .flatten()
                .and_then(|r| r.get::<i64>(0).ok())
                .unwrap_or(1),
            Err(_) => return false,
        };
        if other_runtimes != 0 {
            return false;
        }

        let _ = self
            .release_native_session_bindings(&registered.session)
            .await;
        let _ = NativeThreadBindings::new(&self.store)
            .delete_for_agent(&registered.agent_id)
            .await;
        let mut purge_row = row;
        purge_row.harness_session_id = None;
        match self
            .presence
            .purge_selected(purge_row, Some(registered.agent_id.clone()), transition)
            .await
        {
            Ok(
                crate::daemon::services::presence::PresencePurgeOutcome::Managed(
                    nexus_store::repos::sessions::SelectedIdentityPurge::Purged(_),
                )
                | crate::daemon::services::presence::PresencePurgeOutcome::Legacy(_),
            ) => {
                let _ = nexus_common::remove_launch_config_snapshot(
                    std::path::Path::new(&self.nexus_home),
                    &registered.session,
                );
                tracing::info!(
                    target: "nexus::launch",
                    event = "agent.launch.reservation_rolled_back",
                    agent_id = %registered.agent_id,
                    session_id = %registered.session,
                    name = registered.name.as_deref().unwrap_or(""),
                    harness = %registered.kind,
                    reason = %error.message,
                    "rolled back newly-reserved agent after refused initial launch"
                );
                true
            }
            Ok(crate::daemon::services::presence::PresencePurgeOutcome::Managed(
                nexus_store::repos::sessions::SelectedIdentityPurge::SelectionChanged,
            )) => false,
            Err(purge_err) => {
                tracing::warn!(
                    target: "nexus::launch",
                    event = "agent.launch.reservation_rollback_failed",
                    agent_id = %registered.agent_id,
                    session_id = %registered.session,
                    error = %purge_err.into_nexus_error(),
                    "failed to roll back newly-reserved agent after refused initial launch"
                );
                false
            }
        }
    }

    pub(crate) async fn mark_initial_prompt_failed(
        &self,
        registered: &RegisteredRuntime,
        error: &str,
    ) {
        self.mark_initial_prompt_failed_for_session(&registered.session, error)
            .await;
    }

    pub(crate) async fn mark_initial_prompt_failed_for_session(
        &self,
        session: &SessionId,
        error: &str,
    ) {
        let _ = InitialPromptDeliveries::new(&self.store)
            .mark_failed(&session.0, error, now())
            .await;
    }

    pub(crate) async fn register_prepared_initial_prompt_runtime(
        &self,
        registered: &RegisteredRuntime,
        client_key: &str,
        transport: &str,
        owner: Option<&Caller>,
    ) -> Result<(), nexus_contracts::ContractError> {
        if let Err(error) = self
            .register_prepared_runtime(registered, client_key, transport, owner)
            .await
        {
            self.mark_initial_prompt_failed(registered, &error.to_string())
                .await;
            self.fail_initial_prompt_runtime(registered).await;
            return Err(error.to_contract_error());
        }
        Ok(())
    }

    /// Ensure the named agent has a LIVE ACP session, re-spawning + RESUMING it if its adapter died
    /// (a not-fresh session — daemon/process restart). Reads the durable session row (harness +
    /// persisted ACP resume key + cwd) and re-opens via `session/load` (falling back to a fresh
    /// `session/new` inside `open_session_for` if resume is unsupported). Returns the (stable) nexus
    /// session id. Used by the direct-DM `prompt` path so a not-fresh DM continues instead of erroring.
    /// Guarantee the named member's session lives in `project` (the thread's workspace) so thread
    /// fan-out — which resolves members within the project — can reach it. If the session is in another
    /// workspace, MOVE it (never silently drop a thread member; spec §12.4). No-op if already there or
    /// the name doesn't resolve.
    pub async fn ensure_in_workspace(
        &self,
        name: &str,
        project: &str,
    ) -> Result<(), nexus_contracts::ContractError> {
        use nexus_store::repos::Sessions;
        let sessions = Sessions::new(&self.store);
        let row = sessions
            .find_by_name_any_project(name)
            .await
            .map_err(|e| e.to_contract_error())?;
        match row {
            Some(r) if r.project != project => {
                self.identity.assign_project(name, project).await?;
            }
            _ => {}
        }
        Ok(())
    }

    pub async fn ensure_live(
        &self,
        name: &str,
        project: &str,
    ) -> Result<SessionId, nexus_contracts::ContractError> {
        let row = self.resolve_session_by_name(name, project).await?;
        self.ensure_live_row(row).await
    }

    pub(crate) async fn ensure_live_row(
        &self,
        row: SessionRow,
    ) -> Result<SessionId, nexus_contracts::ContractError> {
        self.ensure_live_row_with_authority(row, EnsureAuthority::AutomaticWake)
            .await
    }

    pub(crate) async fn ensure_live_row_with_authority(
        &self,
        row: SessionRow,
        authority: EnsureAuthority,
    ) -> Result<SessionId, nexus_contracts::ContractError> {
        self.ensure_live_row_with_key_and_authority(row, None, authority)
            .await
    }

    pub(crate) async fn ensure_live_row_with_key_and_authority(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, nexus_contracts::ContractError> {
        self.ensure_live_row_with_key_and_authority_tracked(row, requested_key, authority, None)
            .await
    }

    pub(crate) async fn ensure_live_row_with_key_and_authority_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, nexus_contracts::ContractError> {
        let session = row.session_id.clone();
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot ensure unnamed session live".into())
                    .to_contract_error(),
            );
        }
        if let Some(agent) = &self.agent_concrete {
            if !agent.is_live(&session) && !agent.can_respawn(&session) {
                return Err(NexusError::Invalid(
                    "initial launch is retained and not Ready; automatic respawn is prohibited"
                        .into(),
                )
                .to_contract_error());
            }
        }
        if self.agent_concrete.is_none() {
            if authority.is_explicit_operator() {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        let resume_started = std::time::Instant::now();
        let resume_trace_id = nexus_common::new_trace_id();
        let resume_agent = row.display_name();
        let resume_harness = row.agent.as_deref().unwrap_or("unknown").to_string();
        let resume_mode = if row.transport.as_deref() == Some("pty") {
            "headed"
        } else {
            "headless"
        };
        tracing::info!(
            target: "nexus::launch",
            event = "agent.resume.start",
            trace_id = %resume_trace_id,
            agent = %resume_agent,
            session_id = %session,
            harness = %resume_harness,
            mode = resume_mode,
            authority = ?authority,
            "starting agent resume"
        );
        let durable_needs_recovery =
            matches!(row.presence.as_deref(), Some("offline" | "not_responding"));
        let queue_wait_ms = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (sid, outcome) = match Box::pin(self.ensure_via_two_stage_with_queue_wait(
            row.clone(),
            requested_key,
            authority,
            Some(queue_wait_ms.clone()),
        ))
        .await
        {
            Ok(res) => res,
            Err(err) => {
                let total_ms = resume_started.elapsed().as_millis() as u64;
                let waited_ms = queue_wait_ms
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .min(total_ms);
                let work_ms = total_ms.saturating_sub(waited_ms);
                tracing::error!(
                    target: "nexus::launch",
                    event = "agent.resume.fail",
                    outcome = "fail",
                    trace_id = %resume_trace_id,
                    agent = %resume_agent,
                    session_id = %session,
                    harness = %resume_harness,
                    mode = resume_mode,
                    duration_ms = total_ms,
                    queue_wait_ms = waited_ms,
                    work_ms = work_ms,
                    error = %err.message,
                    error_code = %err.code,
                    "agent resume failed"
                );
                return Err(err);
            }
        };
        if matches!(outcome, EnsureOutcome::Respawned { .. }) {
            if let Some(flag) = respawned {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        if row.is_agent() && matches!(outcome, EnsureOutcome::AlreadyLive) {
            // T-1864: never report AlreadyLive as a successful wake/resume unless we have
            // positive prompt/queue readiness proof. Unknown readiness is reported honestly
            // without cycling a healthy owner.
            match self.agent.check_prompt_readiness(&sid) {
                nexus_contracts::PromptReadiness::Ready => {}
                nexus_contracts::PromptReadiness::NotReady(reason) => {
                    let err = NexusError::Invalid(format!(
                        "runtime {} is bound but prompt is not ready ({reason})",
                        sid
                    ))
                    .to_contract_error();
                    tracing::error!(
                        target: "nexus::launch",
                        event = "agent.resume.fail",
                        outcome = "fail",
                        agent = %resume_agent,
                        session_id = %sid,
                        harness = %resume_harness,
                        mode = resume_mode,
                        prompt_readiness = %reason,
                        duration_ms = resume_started.elapsed().as_millis() as u64,
                        error = %err.message,
                        error_code = %err.code,
                        "agent resume refused unready AlreadyLive runtime"
                    );
                    return Err(err);
                }
                nexus_contracts::PromptReadiness::Unknown(reason) => {
                    let err = ContractError {
                        code: nexus_contracts::codes::PRECONDITION_FAILED,
                        message: format!(
                            "runtime {} is live but prompt readiness is unknown ({reason}); not cycling healthy owner",
                            sid
                        ),
                    };
                    tracing::warn!(
                        target: "nexus::launch",
                        event = "agent.resume.fail",
                        outcome = "fail",
                        agent = %resume_agent,
                        session_id = %sid,
                        harness = %resume_harness,
                        mode = resume_mode,
                        prompt_readiness = %format!("unknown:{reason}"),
                        duration_ms = resume_started.elapsed().as_millis() as u64,
                        error = %err.message,
                        error_code = %err.code,
                        "agent resume could not prove prompt readiness on AlreadyLive runtime"
                    );
                    return Err(err);
                }
            }
            let missing_runtime = nexus_store::repos::AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&sid.0)
                .await
                .map_err(|error| error.to_contract_error())?
                .is_none();
            if durable_needs_recovery || missing_runtime {
                self.mark_rebound_agent_live(&sid).await?;
            }
            self.make_live_agent_wakeable(&sid, &row.project, row.paused)
                .await;
        }
        let resume_outcome_label = if matches!(outcome, EnsureOutcome::AlreadyLive) {
            "already_live"
        } else {
            "revived"
        };
        let total_ms = resume_started.elapsed().as_millis() as u64;
        let waited_ms = queue_wait_ms
            .load(std::sync::atomic::Ordering::Relaxed)
            .min(total_ms);
        let work_ms = total_ms.saturating_sub(waited_ms);
        tracing::info!(
            target: "nexus::launch",
            event = "agent.resume.ok",
            outcome = "ok",
            trace_id = %resume_trace_id,
            agent = %resume_agent,
            session_id = %sid,
            harness = %resume_harness,
            mode = resume_mode,
            resume_outcome = resume_outcome_label,
            duration_ms = total_ms,
            queue_wait_ms = waited_ms,
            work_ms = work_ms,
            "agent resume ready"
        );
        Ok(sid)
    }

    #[doc(hidden)]
    pub async fn hold_revive_lease_for_test(
        &self,
        agent_id: Option<&str>,
        session: &SessionId,
    ) -> Box<dyn std::any::Any + Send> {
        Box::new(
            self.runtime_revive_gate
                .acquire_for_runtime(agent_id, session)
                .await,
        )
    }

    /// Mark a successfully rebound agent runtime live in the durable read/drain model before
    /// ringing its event loop.
    ///
    /// The heartbeat keeper can truthfully flip registered-but-unbound ACP sessions to
    /// `offline` while they have no usable adapter. Once [`ensure_live`](Self::ensure_live) has
    /// rebound an injectable adapter, the compatibility `sessions` row and the generic
    /// `agent_runtimes` row must be made live immediately; otherwise the inbox drain query keeps
    /// hiding that agent's pending rows as offline until a later heartbeat tick happens to restamp
    /// them.
    pub(crate) async fn mark_rebound_agent_live(
        &self,
        session: &SessionId,
    ) -> Result<(), nexus_contracts::ContractError> {
        self.presence
            .recover_online(session)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(())
    }

    /// On daemon boot, bring back exactly the agents that have leftover `in_flight` mail: re-spawn each
    /// one's adapter + drain loop (via `ensure_live`), whose attach re-ring drains the pending batch and
    /// injects it as a turn. Without this, leftovers sit pending until some NEW post happens to wake the
    /// agent (spec §6.5, §12.6). Best-effort per agent (a failure is logged, others proceed).
    pub async fn respawn_pending_agents(&self) {
        self.respawn_pending_agents_with_cutoff(None).await;
    }

    pub(crate) async fn respawn_pending_agents_before(&self, created_before: i64) {
        self.respawn_pending_agents_with_cutoff(Some(created_before))
            .await;
    }

    pub(crate) async fn respawn_pending_agents_with_cutoff(&self, created_before: Option<i64>) {
        use nexus_store::repos::Sessions;
        if let Some(supervisor) = &self.pty {
            supervisor.transport().flush_paste_notices().await;
        }
        if self.is_startup_revive_degraded() || self.presence.is_background_offline_fenced() {
            return;
        }
        let inbox = nexus_store::repos::Inbox::new(&self.store);
        let dead_letter_result = inbox
            .dead_letter_undeliverable_for_dead_recipients_before_with_rows(created_before)
            .await;
        match dead_letter_result {
            Ok(rows) if rows.is_empty() => {}
            Ok(rows) => {
                let failed = rows.len();
                let mut by_recipient: std::collections::BTreeMap<
                    String,
                    Vec<nexus_contracts::MessageId>,
                > = std::collections::BTreeMap::new();
                let mut in_flight_ids = Vec::with_capacity(failed);
                for row in rows {
                    in_flight_ids.push(row.in_flight_id);
                    if let Some(session) = row.recipient_session {
                        by_recipient.entry(session.0).or_default().push(row.message_id);
                    }
                }
                for (session_id, msg_ids) in by_recipient {
                    self.notify_local_senders_for_settled_messages(
                        &SessionId(session_id),
                        &msg_ids,
                        nexus_store::repos::inbox::TARGET_DEAD_ERROR_CODE,
                        "target no longer has a delivery runtime",
                    )
                    .await;
                }
                self.project_delivery_settlements_for_ids(&in_flight_ids)
                    .await;
                tracing::warn!(
                    target: "nexus::revive",
                    failed,
                    "respawn_pending_agents: preserved dead-recipient backlog as target_dead"
                );
            }
            Err(e) => tracing::warn!(
                target: "nexus::revive",
                error = %e,
                "respawn_pending_agents: dead-recipient settlement failed before revive"
            ),
        }
        let recipient_result = match created_before {
            Some(cutoff) => inbox.recipients_with_pending_before(cutoff).await,
            None => inbox.recipients_with_pending().await,
        };
        let recipients = match recipient_result {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "respawn_pending_agents: query failed");
                return;
            }
        };
        for sid in recipients {
            let this = self.clone();
            tokio::spawn(async move {
                if this.inbox_subscription_owns_delivery(&sid).await {
                    this.clear_pending_respawn_backoff(&sid);
                    if let Some(wiring) = &this.loop_wiring {
                        wiring.ring(&sid);
                    }
                    return;
                }
                let sessions = Sessions::new(&this.store);
                let Ok(Some(row)) = sessions.find_by_session_id(&sid).await else {
                    return;
                };
                if this.handle_supervision_owned_wake(&row).await {
                    // No third mailbox-specific retry budget or permanent lifecycle DEAD
                    // marking for runtimes owned by continuous supervision or degraded presence.
                    return;
                }
                if this
                    .should_skip_pending_mail_revive(&row.session_id.0, row.agent_id.as_deref())
                    .await
                {
                    return;
                }
                let Some(_recovery) = this
                    .runtime_revive_gate
                    .try_background_recovery(row.agent_id.as_deref(), &row.session_id)
                else {
                    return;
                };
                if let Some(backoff) = this.pending_respawn_backoff_for(&sid, now()) {
                    tracing::debug!(
                        target: "nexus::revive",
                        session = %sid,
                        failures = backoff.failures,
                        next_retry_at = backoff.next_retry_at,
                        "respawn_pending_agents: pending recipient is in revive backoff"
                    );
                    return;
                }
                if row.is_agent() && !Self::is_externally_drained_session(&row) {
                    tracing::info!(
                        target: "nexus::revive",
                        name = %row.display_name(),
                        agent_id = ?row.agent_id,
                        session = %row.session_id,
                        "respawn_pending_agents: ensuring live recipient with pending inbox"
                    );
                    let revive = match row.agent_id.as_deref() {
                        Some(agent_id) => this.ensure_alive_agent(agent_id).await,
                        None => match row.name.as_deref() {
                            Some(name) => this.ensure_alive(name, &row.project).await,
                            None => Err(ContractError {
                                code: nexus_contracts::codes::INVALID_PARAMS,
                                message: format!(
                                    "{} is unnamed and cannot be revived by name",
                                    row.session_id.0
                                ),
                            }),
                        },
                    };
                    match revive {
                        Ok(_) => this.clear_pending_respawn_backoff(&row.session_id),
                        Err(e) => {
                            if this
                                .is_operator_stopped_revive_error(
                                    &e,
                                    &row.session_id.0,
                                    row.agent_id.as_deref(),
                                )
                                .await
                            {
                                return;
                            }
                            let backoff = this
                                .record_revive_failure_or_terminalize(
                                    None,
                                    &row.session_id,
                                    &format!("target could not be revived: {}", e.message),
                                    "pending_recipient_revive",
                                )
                                .await;
                            if backoff.failures >= PENDING_RESPAWN_TOMBSTONE_FAILURES {
                                if let Err(mark_error) =
                                    this.presence.mark_transport_offline(&row.session_id).await
                                {
                                    tracing::warn!(
                                        target: "nexus::revive",
                                        name = %row.display_name(),
                                        session = %row.session_id,
                                        error = %mark_error,
                                        "respawn_pending_agents: failed to materialize tombstoned recipient offline"
                                    );
                                }
                                // Revive backoff hit the
                                // tombstone threshold — durable lifecycle_state='dead'
                                // (revive_exhausted), best-effort, never blocks the sweep.
                                if let Some(agent_id) = row.agent_id.as_deref() {
                                    match nexus_store::repos::Agents::new(&this.store)
                                        .mark_dead(agent_id, "revive_exhausted")
                                        .await
                                    {
                                        Ok(true) => {
                                            this.append_agent_lifecycle_best_effort(
                                                &row.display_name(),
                                                &row.session_id,
                                                "dead",
                                                "respawn_pending_agents dead-marking",
                                            )
                                            .await;
                                            tracing::warn!(
                                                target: "nexus::revive",
                                                name = %row.display_name(),
                                                session = %row.session_id,
                                                agent_id,
                                                failures = backoff.failures,
                                                "respawn_pending_agents: agent marked DEAD (revive_exhausted)"
                                            );
                                        }
                                        Ok(false) => {}
                                        Err(error) => tracing::warn!(
                                            target: "nexus::revive",
                                            session = %row.session_id,
                                            error = %error,
                                            "respawn_pending_agents: dead-marking failed (best-effort)"
                                        ),
                                    }
                                }
                            }
                            tracing::warn!(
                                target: "nexus::revive",
                                name = %row.display_name(),
                                session = %row.session_id,
                                failures = backoff.failures,
                                next_retry_at = backoff.next_retry_at,
                                tombstoned = backoff.failures >= PENDING_RESPAWN_TOMBSTONE_FAILURES,
                                error = ?e,
                                "respawn_pending_agents: ensure_alive failed; backing off pending recipient"
                            );
                        }
                    }
                }
            });
        }
    }

    /// Drive pending rows after an explicit operator DLQ requeue. This is the only path that
    /// clears a provider-limit hold for failed mail; reset hints and daemon timers never do so.
    /// Schedule recipients independently so a desktop prerequisite cannot hold later requeues.
    pub async fn drive_explicit_delivery_requeue(&self) {
        let inbox = Inbox::new(&self.store);
        let recipients = match inbox.recipients_with_pending().await {
            Ok(recipients) => recipients,
            Err(error) => {
                tracing::error!(
                    target: "nexus::delivery",
                    %error,
                    "explicit requeue could not enumerate recipients"
                );
                return;
            }
        };
        for session in recipients {
            let state = self.clone();
            tokio::spawn(async move {
                state.drive_one_explicit_requeue(session).await;
            });
        }
    }

    async fn drive_one_explicit_requeue(&self, session: SessionId) {
        let inbox = Inbox::new(&self.store);
        self.clear_pending_respawn_backoff(&session);
        if let Some(wiring) = &self.loop_wiring {
            wiring
                .registry
                .set(&session, nexus_dispatch::AgentState::Idle);
        }

        let Some(row) = Sessions::new(&self.store)
            .find_by_session_id(&session)
            .await
            .ok()
            .flatten()
        else {
            return;
        };
        if !row.is_agent() {
            return;
        }
        if Self::is_externally_drained_session(&row) {
            return;
        }
        if self.inbox_subscription_owns_delivery(&session).await {
            if let Some(wiring) = &self.loop_wiring {
                wiring.ring(&session);
            }
            return;
        }
        if self.handle_supervision_owned_wake(&row).await {
            return;
        }
        let Some(_recovery) = self
            .runtime_revive_gate
            .try_background_recovery(row.agent_id.as_deref(), &row.session_id)
        else {
            return;
        };
        let result = match row.agent_id.as_deref() {
            Some(agent_id) => self.ensure_alive_agent(agent_id).await,
            None => match row.name.as_deref() {
                Some(name) => self.ensure_alive(name, &row.project).await,
                None => Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: "unnamed target cannot be revived".into(),
                }),
            },
        };
        match result {
            Ok(live_session) => {
                if let Some(wiring) = &self.loop_wiring {
                    wiring.ring(&live_session);
                }
            }
            Err(error) => {
                if self
                    .is_non_terminal_revive_hold_error(
                        &error,
                        &row.session_id.0,
                        row.agent_id.as_deref(),
                    )
                    .await
                {
                    return;
                }
                let reason = format!("explicit retry could not revive target: {}", error.message);
                if let Ok(settled_messages) = inbox
                    .mark_recipient_pending_error_returning_messages(
                        &session,
                        TARGET_UNREACHABLE_ERROR_CODE,
                        &reason,
                        Some("{\"source\":\"explicit_dlq_requeue\"}"),
                    )
                    .await
                {
                    if !settled_messages.is_empty() {
                        self.notify_local_senders_for_settled_messages(
                            &session,
                            &settled_messages,
                            TARGET_UNREACHABLE_ERROR_CODE,
                            &reason,
                        )
                        .await;
                        self.project_delivery_settlements_for_recipient(&session)
                            .await;
                    }
                }
            }
        }
    }

    /// Wake one durable DM recipient after the canonical message and delivery row have committed.
    /// Harness startup can take seconds, so it must never hold the sender's command receipt open.
    /// The background task owns the first of three bounded pre-injection revive attempts. A
    /// durably dead target is terminal immediately; any other failure leaves the row pending for
    /// the periodic recovery pass until the third failure.
    pub fn wake_dm_agent(
        &self,
        name: Option<String>,
        agent_id: Option<nexus_contracts::AgentId>,
        project: String,
        message_id: nexus_contracts::MessageId,
    ) {
        if self.is_startup_revive_degraded() {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            let sessions = Sessions::new(&this.store);
            let target = match &agent_id {
                Some(agent_id) => sessions.find_by_agent_id(&agent_id.0).await,
                None => match name.as_deref() {
                    Some(name) => sessions.find_by_name_any_project(name).await,
                    None => return,
                },
            };
            let Ok(Some(target)) = target else {
                return;
            };
            if !target.is_agent() {
                return;
            }

            if this
                .settle_delivery_if_target_dead(
                    &message_id,
                    &target,
                    "target is durably dead",
                    "bus_dm_dead_target",
                )
                .await
            {
                return;
            }

            if Self::is_externally_drained_session(&target)
                || this
                    .inbox_subscription_owns_delivery(&target.session_id)
                    .await
            {
                return;
            }

            // A direct message must wake an agent in startup-revive failed/backoff state
            // (`not_responding` with no live process and a Failed/Backoff startup-revive candidate),
            // while preserving pending mail without tombstoning if that wake attempt fails.
            let is_failed_or_backoff = target.presence.as_deref() == Some("not_responding")
                && !this.is_runtime_alive_for_revive(&target)
                && this.is_startup_revive_failed_or_backoff(&target).await;
            if !is_failed_or_backoff && this.handle_supervision_owned_wake(&target).await {
                return;
            }

            let revive = match target.agent_id.as_deref() {
                Some(agent_id) => this.ensure_alive_agent(agent_id).await,
                None => match target.name.as_deref() {
                    Some(name) => this.ensure_alive(name, &project).await,
                    None => return,
                },
            };
            match revive {
                Ok(_) => this.clear_pending_respawn_backoff(&target.session_id),
                Err(error) => {
                    if is_failed_or_backoff {
                        tracing::warn!(
                            target: "nexus::revive",
                            session = %target.session_id,
                            error = %error.message,
                            "direct-message wake of failed/backoff agent did not succeed; preserving pending mail"
                        );
                        return;
                    }
                    if this
                        .is_non_terminal_revive_hold_error(
                            &error,
                            &target.session_id.0,
                            target.agent_id.as_deref(),
                        )
                        .await
                    {
                        return;
                    }
                    let reason = format!("target could not be revived: {}", error.message);
                    if !this
                        .settle_delivery_if_target_dead(&message_id, &target, &reason, "bus_dm_revive")
                        .await
                    {
                        this.record_revive_failure_or_terminalize(
                            Some(&message_id),
                            &target.session_id,
                            &reason,
                            "bus_dm_revive",
                        )
                        .await;
                    }
                }
            }
        });
    }

    /// Wake every unresolved agent recipient for an explicitly targeted notification. Resolution
    /// and fan-out already committed through the canonical bus; reading the resulting delivery
    /// rows avoids a second group/thread/name resolver and keeps project out of transport keys.
    pub async fn wake_notification_recipients(&self, message_id: &nexus_contracts::MessageId) {
        let targets = match Inbox::new(&self.store)
            .delivery_targets_for_message(message_id)
            .await
        {
            Ok(targets) => targets,
            Err(error) => {
                tracing::error!(
                    target: "nexus::delivery",
                    error = %error,
                    message = %message_id,
                    "failed to resolve notification delivery targets after commit"
                );
                return;
            }
        };
        let sessions = Sessions::new(&self.store);
        for target in targets {
            let row = match target.recipient_agent_id.as_deref() {
                Some(agent_id) => sessions.find_by_agent_id(agent_id).await,
                None => match target.recipient_session.as_ref() {
                    Some(session) => sessions.find_by_session_id(session).await,
                    None => continue,
                },
            };
            let Ok(Some(row)) = row else {
                continue;
            };
            if !row.is_agent() {
                continue;
            }
            self.wake_dm_agent(
                row.name,
                target.recipient_agent_id.or(row.agent_id).map(AgentId),
                row.project,
                message_id.clone(),
            );
        }
    }

    /// Put a cold durable DM target behind the realtime `Offline` hold before fan-out rings it.
    /// Removal normally installs this hold, but an aborted/stale loop can otherwise fall back to
    /// the registry's default `Idle` state and consume the new row before adapter rebind finishes.
    pub async fn hold_cold_dm_target(
        &self,
        name: Option<&str>,
        agent_id: Option<&nexus_contracts::AgentId>,
    ) {
        let Some(wiring) = &self.loop_wiring else {
            return;
        };
        let sessions = Sessions::new(&self.store);
        let target = match agent_id {
            Some(agent_id) => sessions.find_by_agent_id(&agent_id.0).await,
            None => match name {
                Some(name) => sessions.find_by_name_any_project(name).await,
                None => return,
            },
        };
        let Ok(Some(target)) = target else {
            return;
        };
        if !target.is_agent()
            || Self::is_externally_drained_session(&target)
            || self
                .inbox_subscription_owns_delivery(&target.session_id)
                .await
        {
            return;
        }
        let durably_offline = is_presence_durably_offline(target.presence.as_deref());
        let transport_dead = self.agent.is_harness_alive(&target.session_id) == Some(false);
        if durably_offline || transport_dead {
            tracing::info!(
                target: "nexus::delivery",
                session = %target.session_id,
                presence = target.presence.as_deref().unwrap_or("none"),
                durably_offline,
                transport_dead,
                "holding cold DM target offline before fan-out"
            );
            wiring
                .registry
                .set(&target.session_id, nexus_dispatch::AgentState::Offline);
        }
    }

    /// Wake every AGENT member of a thread so a post actually reaches them. A thread `send` writes
    /// each member a `pending` inbox row + rings their bell, but a member whose drain loop / adapter
    /// is down (cold, or after a daemon restart) never consumes it. We [`ensure_live`] each agent
    /// member (spawns its adapter AND its drain loop, which re-rings on attach and drains the just-
    /// posted message → injects a turn → reply). Fire-and-forget per member so the send returns fast;
    /// the sender and non-agent members (operator/app) are skipped.
    pub async fn wake_thread_agents(
        &self,
        thread: &str,
        project: &str,
        exclude: &str,
        message_id: &nexus_contracts::ids::MessageId,
    ) {
        self.wake_thread_agents_checked(thread, None, project, exclude, message_id)
            .await;
    }

    pub async fn wake_thread_agents_checked(
        &self,
        thread: &str,
        expected_thread_id: Option<&str>,
        project: &str,
        exclude: &str,
        message_id: &nexus_contracts::ids::MessageId,
    ) {
        self.wake_thread_agents_for_message(
            thread,
            expected_thread_id,
            project,
            exclude,
            message_id,
            None,
            &[],
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn wake_thread_agents_for_message(
        &self,
        thread: &str,
        expected_thread_id: Option<&str>,
        _project: &str,
        exclude: &str,
        message_id: &nexus_contracts::ids::MessageId,
        body: Option<&str>,
        mention: &[String],
    ) {
        use nexus_store::repos::{agent_away_status, AgentAwayStatus, Sessions, Threads};
        if self.is_startup_revive_degraded() {
            return;
        }
        let threads = Threads::new(&self.store);
        let Ok(Some(row)) = threads.find_active_any_by_name(thread).await else {
            return;
        };
        if let Some(expected) = expected_thread_id {
            if row.thread_id.0 != expected {
                return;
            }
        }
        let Ok(members) = threads.members(&row.thread_id).await else {
            return;
        };
        let sessions = Sessions::new(&self.store);
        for name in members {
            if name == exclude {
                continue;
            }
            // Only agents have an ACP session to wake; skip operator/app members.
            match sessions.find_by_name_any_project(&name).await {
                Ok(Some(m)) if m.is_agent() && !Self::is_externally_drained_session(&m) => {
                    if self.inbox_subscription_owns_delivery(&m.session_id).await {
                        continue;
                    }
                    // An unaddressed thread message must never auto-revive an away/crashed agent;
                    // it is counted for its one-line away summary when a directly addressed message
                    // or explicit resume brings the agent back.
                    if let Some(message_body) = body {
                        let away = agent_away_status(
                            &self.store,
                            m.agent_id.as_deref(),
                            &m.session_id,
                        )
                        .await
                        .unwrap_or(AgentAwayStatus::Live);
                        if matches!(away, AgentAwayStatus::Away | AgentAwayStatus::Archived)
                            && !nexus_bus::broadcast_messages::is_directly_addressed(
                                nexus_contracts::Scope::Thread,
                                Some(&name),
                                message_body,
                                mention,
                            )
                        {
                            continue;
                        }
                    }
                    let this = self.clone();
                    let member_row = m;
                    let member_project = member_row.project.clone();
                    let member_agent_id = member_row.agent_id.clone();
                    let member_session = member_row.session_id.clone();
                    let message_id = message_id.clone();
                    tokio::spawn(async move {
                        if this
                            .settle_delivery_if_target_dead(
                                &message_id,
                                &member_row,
                                "thread target is durably dead",
                                "thread_member_dead_target",
                            )
                            .await
                        {
                            return;
                        }
                        if this.handle_supervision_owned_wake(&member_row).await {
                            return;
                        }
                        // Revive the dead agent via the correct backend for its transport.
                        let revive = match member_agent_id.as_deref() {
                            Some(agent_id) => this.ensure_alive_agent(agent_id).await,
                            None => this.ensure_alive(&name, &member_project).await,
                        };
                        match revive {
                            Ok(_) => this.clear_pending_respawn_backoff(&member_session),
                            Err(e) => {
                                if this
                                    .is_non_terminal_revive_hold_error(
                                        &e,
                                        &member_session.0,
                                        member_agent_id.as_deref(),
                                    )
                                    .await
                                {
                                    return;
                                }
                                tracing::warn!(target: "nexus::thread", member = %name, error = ?e, "wake_thread_agents: ensure_alive failed");
                                let reason =
                                    format!("thread target could not be revived: {}", e.message);
                                if !this
                                    .settle_delivery_if_target_dead(
                                        &message_id,
                                        &member_row,
                                        &reason,
                                        "thread_member_revive",
                                    )
                                    .await
                                {
                                    this.record_revive_failure_or_terminalize(
                                        Some(&message_id),
                                        &member_session,
                                        &reason,
                                        "thread_member_revive",
                                    )
                                    .await;
                                }
                            }
                        }
                    });
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/launch_refusal_rollback.rs"]
mod launch_refusal_rollback_tests;
