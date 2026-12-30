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
        launch_config: Option<&nexus_contracts::LaunchConfig>,
    ) -> Result<nexus_contracts::SpawnResponse, ContractError> {
        self.resume_registered_session_with_authority(
            session,
            launch_config,
            EnsureAuthority::ExplicitOperatorResume,
        )
        .await
    }

    pub(crate) async fn resume_registered_session_with_authority(
        &self,
        session: &SessionId,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
        authority: EnsureAuthority,
    ) -> Result<nexus_contracts::SpawnResponse, ContractError> {
        self.resume_registered_session_with_authority_tracked(
            session,
            launch_config,
            authority,
            None,
        )
        .await
    }

    pub(crate) async fn resume_registered_session_with_authority_tracked(
        &self,
        session: &SessionId,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
        authority: EnsureAuthority,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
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
        let boot_snapshot = if launch_config.is_none() {
            crate::daemon::launch_config::clear_spawn_launch_config_read(
                std::path::Path::new(&self.nexus_home),
                session,
            );
            crate::daemon::role_delivery::read_session_launch_config_locked(
                std::path::Path::new(&self.nexus_home),
                session,
            )
            .ok()
            .flatten()
        } else {
            None
        };
        let mut launch_cfg_guard = if let Some(cfg) = launch_config {
            Some(
                crate::daemon::launch_config::apply_launch_config_before_spawn(
                    std::path::Path::new(&self.nexus_home),
                    session,
                    agent_id,
                    cfg,
                )
                .await?,
            )
        } else {
            None
        };
        let clear_agent_id = row.agent_id.clone();
        let clear_name = row.name.clone();
        let respawned = std::sync::atomic::AtomicBool::new(false);
        let resumed = self
            .explicit_resume_row_with_authority_tracked(
                row,
                None,
                authority,
                signing_handled,
                Some(&respawned),
            )
            .await?;
        if &resumed != session {
            return Err(invalid("resume returned a different canonical session"));
        }
        self.clear_failed_launch_state(
            session,
            clear_agent_id.as_deref(),
            clear_name.as_deref(),
        );
        let did_respawn = respawned.load(std::sync::atomic::Ordering::SeqCst);
        if let Some(ref mut guard) = launch_cfg_guard {
            guard.commit_with_respawn(did_respawn);
        } else if did_respawn {
            let _ = crate::daemon::role_delivery::commit_spawned_launch_config(
                std::path::Path::new(&self.nexus_home),
                session,
                boot_snapshot.as_ref(),
            );
        } else {
            crate::daemon::launch_config::clear_spawn_launch_config_read(
                std::path::Path::new(&self.nexus_home),
                session,
            );
        }
        Ok(nexus_contracts::SpawnResponse {
            session_id: resumed,
            agent_id: None,
            state: None,
        })
    }

    /// Operator ingress has already verified human-admin authority. Switch one registered
    /// Switch a canonical Nexus agent runtime between headed (`pty` / `codex-appserver` /
    /// `opencode-plugin`) and headless (`acp`) modes in place, preserving its exact `agent_id`,
    /// canonical `session_id`, `name`, bus memberships, and native conversation. Supported for
    /// `agy`, `claude`, `codex`, and `opencode`; all other harnesses fail closed.
    pub(crate) async fn switch_runtime_mode(
        &self,
        req: nexus_contracts::SwitchModeRequest,
    ) -> Result<nexus_contracts::SwitchModeResponse, ContractError> {
        let session = req.session_id.clone();
        crate::daemon::launch_config::clear_spawn_launch_config_read(
            std::path::Path::new(&self.nexus_home),
            &session,
        );
        let boot_snapshot = crate::daemon::role_delivery::read_session_launch_config_locked(
            std::path::Path::new(&self.nexus_home),
            &session,
        )
        .ok()
        .flatten();
        let (resp, did_respawn) = Box::pin(self.switch_runtime_mode_inner(req, false, false)).await?;
        if did_respawn {
            let _ = crate::daemon::role_delivery::commit_spawned_launch_config(
                std::path::Path::new(&self.nexus_home),
                &session,
                boot_snapshot.as_ref(),
            );
        } else {
            crate::daemon::launch_config::clear_spawn_launch_config_read(
                std::path::Path::new(&self.nexus_home),
                &session,
            );
        }
        Ok(resp)
    }

    /// Operator restart (`harness.restart`): the mode-switch path targeting the runtime's current
    /// mode with `force_cycle`, so a live runtime is waited to idle, torn down under the same
    /// guards and respawned under its exact session. A stopped runtime is revived like a
    /// same-mode switch (`switched: false`). When `force_now` is true (`--now`), skips idle,
    /// background-work, and draft waits before teardown.
    pub(crate) async fn restart_runtime(
        &self,
        session: &SessionId,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
        force_now: bool,
    ) -> Result<nexus_contracts::SwitchModeResponse, ContractError> {
        let row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("switch target session {session}")).to_contract_error()
            })?;
        let boot_snapshot = if launch_config.is_none() {
            crate::daemon::launch_config::clear_spawn_launch_config_read(
                std::path::Path::new(&self.nexus_home),
                session,
            );
            crate::daemon::role_delivery::read_session_launch_config_locked(
                std::path::Path::new(&self.nexus_home),
                session,
            )
            .ok()
            .flatten()
        } else {
            None
        };
        let mut launch_cfg_guard = if let Some(cfg) = launch_config {
            let agent_id = row.agent_id.as_deref().ok_or_else(|| {
                NexusError::Invalid(format!(
                    "cannot apply launchConfig on restart of {session}: target has no durable agent identity"
                ))
                .to_contract_error()
            })?;
            Some(
                crate::daemon::launch_config::apply_launch_config_before_spawn(
                    std::path::Path::new(&self.nexus_home),
                    session,
                    agent_id,
                    cfg,
                )
                .await?,
            )
        } else {
            None
        };
        let effective_transport =
            crate::daemon::preferred_mode::resolve_effective_transport(
                std::path::Path::new(&self.nexus_home),
                row.agent_id.as_deref(),
                row.transport.as_deref(),
                row.agent.as_deref(),
            );
        let req = nexus_contracts::SwitchModeRequest {
            session_id: session.clone(),
            headless: effective_transport.as_deref() == Some("acp"),
        };
        let (resp, did_respawn) = Box::pin(self.switch_runtime_mode_inner(req, true, force_now)).await?;
        self.clear_failed_launch_state(session, row.agent_id.as_deref(), row.name.as_deref());
        if let Some(ref mut guard) = launch_cfg_guard {
            guard.commit_with_respawn(did_respawn);
        } else if did_respawn {
            let _ = crate::daemon::role_delivery::commit_spawned_launch_config(
                std::path::Path::new(&self.nexus_home),
                session,
                boot_snapshot.as_ref(),
            );
        } else {
            crate::daemon::launch_config::clear_spawn_launch_config_read(
                std::path::Path::new(&self.nexus_home),
                session,
            );
        }
        Ok(resp)
    }

    /// Apply or clear a session's resolved [`nexus_contracts::LaunchConfig`] through the unified
    /// role-delivery adapter without forcing a restart, updating both the persisted snapshot and
    /// harness-specific session role artifacts.
    pub(crate) async fn apply_session_launch_config(
        &self,
        session: &SessionId,
        launch_config: Option<&nexus_contracts::LaunchConfig>,
    ) -> Result<nexus_contracts::ApplyLaunchConfigResponse, ContractError> {
        let row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("session {session}")).to_contract_error()
            })?;
        if !row.is_agent() {
            return Err(
                NexusError::Invalid(format!("cannot apply launchConfig to non-agent {session}"))
                    .to_contract_error(),
            );
        }
        let harness = row
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("other");
        let effective_transport =
            crate::daemon::preferred_mode::resolve_effective_transport(
                std::path::Path::new(&self.nexus_home),
                row.agent_id.as_deref(),
                row.transport.as_deref(),
                row.agent.as_deref(),
            );
        let mode = if effective_transport.as_deref() == Some("acp") {
            "headless"
        } else {
            "headed"
        };
        let runtime = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&session.0)
            .await
            .map_err(|error| error.to_contract_error())?;
        let session_live = runtime
            .as_ref()
            .is_some_and(|rt| rt.active && rt.stopped_at.is_none());
        crate::daemon::role_delivery::apply_session_launch_config(
            std::path::Path::new(&self.nexus_home),
            session,
            harness,
            mode,
            launch_config,
            session_live,
        )
    }

    async fn switch_runtime_mode_inner(
        &self,
        req: nexus_contracts::SwitchModeRequest,
        force_cycle: bool,
        force_now: bool,
    ) -> Result<(nexus_contracts::SwitchModeResponse, bool), ContractError> {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum SwitchableHarness {
            Agy,
            Claude,
            Codex,
            OpenCode,
        }

        impl SwitchableHarness {
            fn from_kind(kind: &HarnessId) -> Option<Self> {
                match kind.as_str() {
                    "agy" => Some(Self::Agy),
                    "claude" => Some(Self::Claude),
                    "codex" => Some(Self::Codex),
                    "opencode" => Some(Self::OpenCode),
                    _ => None,
                }
            }

            fn as_str(self) -> &'static str {
                match self {
                    Self::Agy => "agy",
                    Self::Claude => "claude",
                    Self::Codex => "codex",
                    Self::OpenCode => "opencode",
                }
            }

            fn headed_transport(self) -> &'static str {
                match self {
                    Self::Agy | Self::Claude => "pty",
                    Self::Codex => "codex-appserver",
                    Self::OpenCode => "opencode-plugin",
                }
            }

            fn target_tuple(self, headless: bool) -> (&'static str, &'static str, &'static str) {
                if headless {
                    ("acp", "headless", "acp")
                } else {
                    (self.headed_transport(), "headed", "mux")
                }
            }

            fn classify_transport(
                self,
                transport: Option<&str>,
            ) -> Option<(bool, &'static str, &'static str, &'static str)> {
                match transport {
                    Some("acp") => Some((true, "acp", "headless", "acp")),
                    Some(t) if t == self.headed_transport() => {
                        Some((false, self.headed_transport(), "headed", "mux"))
                    }
                    _ => None,
                }
            }
        }

        let session = &req.session_id;
        let invalid = |reason: &str| {
            NexusError::Invalid(format!("cannot switch mode for {session}: {reason}"))
                .to_contract_error()
        };
        let conflict = |reason: &str| ContractError {
            code: nexus_contracts::codes::CONFLICT,
            message: format!("cannot switch mode for {session}: {reason}"),
        };
        let internal = |reason: &str| ContractError {
            code: nexus_contracts::codes::INTERNAL_ERROR,
            message: format!("cannot switch mode for {session}: {reason}"),
        };

        let initial_row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("switch target session {session}")).to_contract_error()
            })?;
        if !initial_row.is_agent() {
            return Err(invalid("target is not an agent runtime"));
        }
        let initial_agent_id = initial_row
            .agent_id
            .clone()
            .ok_or_else(|| invalid("target has no durable agent identity"))?;
        let initial_identity = nexus_store::repos::Agents::new(&self.store)
            .find_by_id(&initial_agent_id)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| invalid("agent identity is absent"))?;
        if initial_identity.disabled_at.is_some() {
            return Err(invalid("agent identity is disabled"));
        }
        let initial_kind = harness_from_token(initial_row.agent.as_deref());
        let initial_harness = SwitchableHarness::from_kind(&initial_kind).ok_or_else(|| {
            invalid(&format!(
                "mode switching is supported only for agy, claude, codex, and opencode (got {})",
                initial_kind.as_str()
            ))
        })?;

        let key = crate::daemon::runtime_revive_gate::LifecycleKey::for_runtime(
            Some(initial_agent_id.as_str()),
            session,
        );
        let _spawn = self
            .runtime_revive_gate
            .acquire_spawn(&key, &self.startup_revive.shutdown)
            .await
            .ok_or_else(|| ContractError {
                code: -32004,
                message: super::revive_headed::OPERATOR_STOPPED_REVIVE_MESSAGE.into(),
            })?;

        #[allow(dead_code)]
        enum LiveTeardownGuard {
            None,
            Acp(nexus_agent::AcpIdleTeardownGuard),
            HeadedAgy(crate::daemon::pty_supervisor::HeadedAgyTeardownGuard),
            HeadedClaude(crate::daemon::pty_supervisor::HeadedClaudeTeardownGuard),
            HeadedCodex(nexus_harness_codex::app_server::transport::CodexIdleTeardownGuard),
            HeadedOpenCode(crate::daemon::opencode_plugin_bridge::OpenCodeIdleTeardownGuard),
        }

        let is_runtime_live = |harness: SwitchableHarness, is_headless: bool| -> bool {
            if is_headless {
                self.agent_concrete
                    .as_ref()
                    .is_some_and(|agent| agent.is_live(session))
            } else if harness == SwitchableHarness::Codex {
                self.pty.as_ref().is_some_and(|pty| {
                    let tr = pty.codex_transport();
                    (tr.is_bound(session) && tr.owned_process_alive(session) != Some(false))
                        || pty.bound_harness_alive(session) == Some(true)
                })
            } else {
                self.agent.is_harness_alive(session) == Some(true)
                    || self
                        .pty
                        .as_ref()
                        .is_some_and(|pty| pty.bound_harness_alive(session) == Some(true))
            }
        };

        let acquire_live_teardown_guard = |harness: SwitchableHarness,
                                           currently_headless: bool,
                                           currently_live: bool|
         -> Result<LiveTeardownGuard, ContractError> {
            if !currently_live {
                return Ok(LiveTeardownGuard::None);
            }
            if currently_headless {
                let Some(agent_concrete) = &self.agent_concrete else {
                    return Err(conflict(
                        "ACP transport is unavailable for live teardown admission",
                    ));
                };
                let guard = agent_concrete
                    .try_acquire_idle_teardown_guard(session)
                    .map_err(|msg| conflict(&msg))?;
                Ok(LiveTeardownGuard::Acp(guard))
            } else {
                let Some(pty) = &self.pty else {
                    return Err(conflict(
                        "PTY supervisor is unavailable for live teardown admission",
                    ));
                };
                match harness {
                    SwitchableHarness::Agy => pty
                        .try_acquire_headed_agy_teardown_guard(session)
                        .map(LiveTeardownGuard::HeadedAgy)
                        .map_err(|msg| conflict(&msg)),
                    SwitchableHarness::Claude => pty
                        .try_acquire_headed_claude_teardown_guard(session)
                        .map(LiveTeardownGuard::HeadedClaude)
                        .map_err(|msg| conflict(&msg)),
                    SwitchableHarness::Codex => pty
                        .try_acquire_headed_codex_teardown_guard(session)
                        .map(LiveTeardownGuard::HeadedCodex)
                        .map_err(|msg| conflict(&msg)),
                    SwitchableHarness::OpenCode => pty
                        .try_acquire_headed_opencode_teardown_guard(session)
                        .map(LiveTeardownGuard::HeadedOpenCode)
                        .map_err(|msg| conflict(&msg)),
                }
            }
        };

        let (target_transport, target_mode, target_backend) =
            initial_harness.target_tuple(req.headless);

        let switch_idle_wait_budget = || -> std::time::Duration {
            std::env::var("NEXUS_SWITCH_IDLE_WAIT_MS")
                .ok()
                .and_then(|raw| raw.trim().parse::<u64>().ok())
                .map(std::time::Duration::from_millis)
                .unwrap_or_else(|| std::time::Duration::from_secs(10))
        };
        let is_waitable_idle_conflict = |msg: &str| -> bool {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("unavailable")
                || lower.contains("not bound")
                || lower.contains("not registered")
                || lower.contains("no longer alive")
                || lower.contains("not ready")
                || lower.contains("degraded")
                || lower.contains("unresponsive")
                || lower.contains("screen model")
                || lower.contains("draft")
                || lower.contains("human")
                || lower.contains("typing")
                || lower.contains("approval")
                || lower.contains("permission")
                || lower.contains("changed before")
            {
                return false;
            }
            lower.contains("active turn")
                || lower.contains("active native turn")
                || lower.contains("in flight")
                || lower.contains("turn state is unknown")
                || lower.contains("bus delivery or operator prompt is held")
        };

        let idle_wait_deadline = tokio::time::Instant::now() + switch_idle_wait_budget();
        let initial_revocation_epoch = loop {
            if self.startup_revive.shutdown.is_cancelled() {
                return Err(ContractError {
                    code: -32004,
                    message: super::revive_headed::OPERATOR_STOPPED_REVIVE_MESSAGE.into(),
                });
            }
            let lease = self.acquire_revive_gate(&initial_row).await;
            let pre_row = Sessions::new(&self.store)
                .find_by_session_id(session)
                .await
                .map_err(|error| error.to_contract_error())?
                .ok_or_else(|| {
                    NexusError::NotFound(format!("switch target session {session}"))
                        .to_contract_error()
                })?;
            if !pre_row.is_agent() || pre_row.agent_id.as_deref() != Some(initial_agent_id.as_str())
            {
                return Err(conflict("runtime identity changed before mode switch"));
            }
            let pre_identity = nexus_store::repos::Agents::new(&self.store)
                .find_by_id(&initial_agent_id)
                .await
                .map_err(|error| error.to_contract_error())?
                .ok_or_else(|| invalid("agent identity is absent"))?;
            if pre_identity.disabled_at.is_some() {
                return Err(invalid("agent identity is disabled"));
            }
            let pre_kind = harness_from_token(pre_row.agent.as_deref());
            let pre_harness = SwitchableHarness::from_kind(&pre_kind).ok_or_else(|| {
                invalid(&format!(
                    "mode switching is supported only for agy, claude, codex, and opencode (got {})",
                    pre_kind.as_str()
                ))
            })?;
            if pre_harness != initial_harness {
                return Err(conflict("runtime harness changed before mode switch"));
            }
            let (pre_headless, _, _, _) = pre_harness
                .classify_transport(pre_row.transport.as_deref())
                .ok_or_else(|| {
                    invalid(&format!(
                        "unsupported current transport {:?} for {} mode switch",
                        pre_row.transport,
                        pre_harness.as_str()
                    ))
                })?;
            let pre_live = is_runtime_live(pre_harness, pre_headless);
            let pre_display_name = pre_row
                .name
                .clone()
                .filter(|n| !n.trim().is_empty())
                .unwrap_or_else(|| pre_identity.display_name());
            let pre_attach_command = if req.headless {
                String::new()
            } else {
                format!("nexus attach {}", session.0)
            };
            let pre_capsule = self.find_identity_capsule(session).await?;
            let pre_native_key = self
                .explicit_headed_resume_key(&pre_row, &pre_kind, pre_capsule.as_ref(), None)
                .await?;
            if pre_harness == SwitchableHarness::Agy
                && !nexus_harness_antigravity::native::bridge::validate_conversation_id(
                    &pre_native_key,
                )
            {
                return Err(invalid(&format!(
                    "invalid Antigravity conversation id {pre_native_key:?}"
                )));
            }
            let pre_input_health = self.agent.check_harness_input_health(session);
            let pre_unhealthy = matches!(
                pre_input_health,
                Some(
                    nexus_contracts::InputHealth::Dead
                        | nexus_contracts::InputHealth::Unresponsive(_)
                )
            );
            let pre_prompt_readiness = self.agent.check_prompt_readiness(session);
            if pre_headless == req.headless && pre_live && !force_cycle {
                match (&pre_prompt_readiness, pre_unhealthy) {
                    (nexus_contracts::PromptReadiness::Ready, false) => {
                        return Ok((
                            nexus_contracts::SwitchModeResponse {
                                session_id: session.clone(),
                                agent_id: nexus_contracts::AgentId(initial_agent_id),
                                name: pre_display_name,
                                headless: req.headless,
                                transport: target_transport.to_string(),
                                native_session_id: pre_native_key,
                                attach_command: pre_attach_command,
                                switched: false,
                            },
                            false,
                        ));
                    }
                    (nexus_contracts::PromptReadiness::Unknown(reason), false) => {
                        tracing::warn!(
                            target: "nexus::revive",
                            session_id = %session,
                            agent = %pre_display_name,
                            harness = pre_harness.as_str(),
                            prompt_readiness = %format!("unknown:{reason}"),
                            "same-mode resume/switch refusing silent no-op without cycling healthy owner"
                        );
                        return Err(ContractError {
                            code: nexus_contracts::codes::PRECONDITION_FAILED,
                            message: format!(
                                "runtime {} is live but prompt readiness is unknown ({reason}); not cycling healthy owner",
                                session
                            ),
                        });
                    }
                    (nexus_contracts::PromptReadiness::NotReady(reason), false) => {
                        tracing::warn!(
                            target: "nexus::revive",
                            session_id = %session,
                            agent = %pre_display_name,
                            harness = pre_harness.as_str(),
                            prompt_readiness = %reason,
                            "same-mode resume/switch refusing silent no-op while live prompt is not ready"
                        );
                        return Err(ContractError {
                            code: nexus_contracts::codes::PRECONDITION_FAILED,
                            message: format!(
                                "runtime {} is live but prompt is not ready ({reason})",
                                session
                            ),
                        });
                    }
                    (_, true) => {
                        tracing::warn!(
                            target: "nexus::revive",
                            session_id = %session,
                            agent = %pre_display_name,
                            harness = pre_harness.as_str(),
                            health = ?pre_input_health,
                            prompt_readiness = ?pre_prompt_readiness,
                            "same-mode resume/switch detected dead or unresponsive runtime; cycling instead of silent no-op"
                        );
                    }
                }
            }
            if force_now {
                break lease.revocation_epoch();
            }
            // Wait (bounded) for transient busy / unknown / subagent / bus-hold states to settle
            // to idle before running the readiness probe; non-waitable states (Unavailable,
            // degraded input, human draft) fail closed immediately. Authoritative teardown
            // admission is still re-acquired and held atomically AFTER readiness.
            let pre_check: Result<(), ContractError> = (|| {
                let _pre_guard = acquire_live_teardown_guard(pre_harness, pre_headless, pre_live)?;
                if self.agent.bus_delivery_held(session) {
                    return Err(conflict(
                        "a bus delivery or operator prompt is held; wait until the agent is idle",
                    ));
                }
                Ok(())
            })();
            let pre_check = match pre_check {
                Ok(()) => {
                    let pre_os_pid = AgentRuntimes::new(&self.store)
                        .find_by_runtime_id(&session.0)
                        .await
                        .map_err(|error| error.to_contract_error())?
                        .and_then(|rt| rt.os_pid)
                        .and_then(|pid| u32::try_from(pid).ok())
                        .filter(|pid| *pid > 0);
                    if crate::daemon::idle::has_live_background_work(
                        &self.subagents,
                        &session.0,
                        pre_os_pid,
                    ) {
                        Err(conflict(crate::daemon::idle::BACKGROUND_WORK_BUSY_CONFLICT))
                    } else {
                        Ok(())
                    }
                }
                Err(err) => Err(err),
            };
            match pre_check {
                Ok(()) => {
                    // Drop `lease` before awaiting readiness so operator stop/remove can preempt cleanly.
                    break lease.revocation_epoch();
                }
                Err(err)
                    if is_waitable_idle_conflict(&err.message)
                        && tokio::time::Instant::now() < idle_wait_deadline =>
                {
                    drop(lease);
                    tokio::select! {
                        biased;
                        () = self.startup_revive.shutdown.cancelled() => {
                            return Err(ContractError {
                                code: -32004,
                                message: super::revive_headed::OPERATOR_STOPPED_REVIVE_MESSAGE.into(),
                            });
                        }
                        () = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
                    }
                }
                Err(err) => return Err(err),
            }
        };

        // Verify harness revival prerequisites (e.g. desktop login keyring for agy) BEFORE final
        // teardown admission so a locked desktop never leaves a running agent stopped.
        if let Err(reason) = self.revive_readiness_for_row(&initial_row).await {
            return Err(conflict(&format!(
                "runtime readiness prerequisite unavailable ({reason}); live runtime left untouched"
            )));
        }

        // Re-acquire the lifecycle lease and perform authoritative final admission AFTER all
        // awaited prerequisites.
        let lease = self.acquire_revive_gate(&initial_row).await;
        if self.startup_revive.shutdown.is_cancelled()
            || lease.revocation_epoch() != initial_revocation_epoch
        {
            return Err(ContractError {
                code: -32004,
                message: super::revive_headed::OPERATOR_STOPPED_REVIVE_MESSAGE.into(),
            });
        }
        let fresh_row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("switch target session {session}")).to_contract_error()
            })?;
        if !fresh_row.is_agent() || fresh_row.agent_id.as_deref() != Some(initial_agent_id.as_str())
        {
            return Err(conflict("runtime identity changed before mode switch"));
        }
        let identity = nexus_store::repos::Agents::new(&self.store)
            .find_by_id(&initial_agent_id)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| invalid("agent identity is absent"))?;
        if identity.disabled_at.is_some() {
            return Err(invalid("agent identity is disabled"));
        }
        let kind = harness_from_token(fresh_row.agent.as_deref());
        let harness = SwitchableHarness::from_kind(&kind).ok_or_else(|| {
            invalid(&format!(
                "mode switching is supported only for agy, claude, codex, and opencode (got {})",
                kind.as_str()
            ))
        })?;
        if harness != initial_harness {
            return Err(conflict("runtime harness changed before mode switch"));
        }

        let (currently_headless, prev_transport, prev_mode, prev_backend) = harness
            .classify_transport(fresh_row.transport.as_deref())
            .ok_or_else(|| {
                invalid(&format!(
                    "unsupported current transport {:?} for {} mode switch",
                    fresh_row.transport,
                    harness.as_str()
                ))
            })?;

        let currently_live = is_runtime_live(harness, currently_headless);

        let display_name = fresh_row
            .name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| identity.display_name());
        let attach_command = if req.headless {
            String::new()
        } else {
            format!("nexus attach {}", session.0)
        };

        // Re-validate durable native conversation id and fresh runtime root PID BEFORE acquiring
        // the final non-blocking teardown exclusion (so zero awaits occur between acquiring the
        // input/turn exclusion guard and starting destructive teardown).
        let capsule = self.find_identity_capsule(session).await?;
        let native_key = self
            .explicit_headed_resume_key(&fresh_row, &kind, capsule.as_ref(), None)
            .await?;
        if harness == SwitchableHarness::Agy
            && !nexus_harness_antigravity::native::bridge::validate_conversation_id(&native_key)
        {
            return Err(invalid(&format!(
                "invalid Antigravity conversation id {native_key:?}"
            )));
        }
        let existing_runtime = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&session.0)
            .await
            .map_err(|error| error.to_contract_error())?;
        let runtime_os_pid = existing_runtime
            .as_ref()
            .and_then(|rt| rt.os_pid)
            .and_then(|pid| u32::try_from(pid).ok())
            .filter(|pid| *pid > 0);

        // Verify or restore the durable `agent_runtimes` entry BEFORE any destructive teardown of
        // the live running program so a missing or mismatched row never stops a running agent and
        // then fails conversion.
        if currently_headless != req.headless {
            if self.store.has_split_authority() && capsule.is_none() {
                return Err(conflict(
                    "runtime durable identity capsule is missing; live runtime left untouched",
                ));
            }
            match existing_runtime.as_ref() {
                Some(rt)
                    if rt.agent_id != initial_agent_id || rt.harness != harness.as_str() =>
                {
                    return Err(conflict(
                        "runtime durable identity changed before transport conversion could commit",
                    ));
                }
                Some(_) => {}
                None => {
                    if currently_live {
                        self.presence
                            .materialize_online_for_resume(session)
                            .await
                            .map_err(|error| {
                                conflict(&format!(
                                    "failed to restore missing runtime entry before mode switch ({error}); live runtime left untouched"
                                ))
                            })?;
                    } else {
                        AgentRuntimes::new(&self.store)
                            .create(nexus_store::repos::NewAgentRuntime {
                                runtime_id: session.0.clone(),
                                agent_id: initial_agent_id.clone(),
                                harness: harness.as_str().to_owned(),
                                cwd: fresh_row.cwd.clone(),
                                transport: fresh_row.transport.clone(),
                                presence: fresh_row.presence.clone(),
                                active: false,
                            })
                            .await
                            .map_err(|error| {
                                conflict(&format!(
                                    "failed to restore missing runtime entry before mode switch ({error})"
                                ))
                            })?;
                    }
                }
            }
        }

        let same_mode_stopped = currently_headless == req.headless && !currently_live;
        if currently_headless == req.headless && currently_live && !force_cycle {
            return Ok((
                nexus_contracts::SwitchModeResponse {
                    session_id: session.clone(),
                    agent_id: nexus_contracts::AgentId(initial_agent_id),
                    name: display_name,
                    headless: req.headless,
                    transport: target_transport.to_string(),
                    native_session_id: native_key,
                    attach_command,
                    switched: false,
                },
                false,
            ));
        }

        if same_mode_stopped {
            if !force_now && self.agent.bus_delivery_held(session) {
                return Err(conflict(
                    "a bus delivery or operator prompt is held; wait until the agent is idle",
                ));
            }
            if !force_now
                && crate::daemon::idle::has_live_background_work(
                    &self.subagents,
                    &session.0,
                    runtime_os_pid,
                )
            {
                return Err(conflict(crate::daemon::idle::BACKGROUND_WORK_BUSY_CONFLICT));
            }
            let revocation_epoch = lease.revocation_epoch();
            drop(lease);
            let (resumed_sid, outcome) = self
                .ensure_via_two_stage_holding_spawn(
                    fresh_row,
                    Some(&native_key),
                    EnsureAuthority::ExplicitOperatorResume,
                    revocation_epoch,
                )
                .await?;
            if &resumed_sid != session {
                return Err(conflict(
                    "mode switch revive returned a different canonical session",
                ));
            }
            let did_respawn = matches!(outcome, EnsureOutcome::Respawned { .. });
            return Ok((
                nexus_contracts::SwitchModeResponse {
                    session_id: session.clone(),
                    agent_id: nexus_contracts::AgentId(initial_agent_id),
                    name: display_name,
                    headless: req.headless,
                    transport: target_transport.to_string(),
                    native_session_id: native_key,
                    attach_command,
                    switched: false,
                },
                did_respawn,
            ));
        }

        // Capture live ACP execution/approval mode BEFORE entering the zero-await teardown
        // guard section so switching headless -> headed preserves live mode changes.
        let captured_acp_mode: Option<String> =
            if currently_headless && !req.headless && currently_live {
                self.agent.acp_state(session).await.ok().and_then(|state| {
                    state
                        .pointer("/session/modes/currentModeId")
                        .and_then(serde_json::Value::as_str)
                        .or_else(|| {
                            state
                                .pointer("/session/configOptions")
                                .and_then(serde_json::Value::as_array)
                                .and_then(|opts| {
                                    opts.iter().find(|opt| {
                                        opt.get("category").and_then(serde_json::Value::as_str)
                                            == Some("mode")
                                            || opt.get("id").and_then(serde_json::Value::as_str)
                                                == Some("mode")
                                    })
                                })
                                .and_then(|opt| {
                                    opt.get("currentValue").and_then(serde_json::Value::as_str)
                                })
                        })
                        .map(str::trim)
                        .filter(|m| !m.is_empty())
                        .map(ToOwned::to_owned)
                })
            } else {
                None
            };

        // Final fenced teardown admission (ZERO awaits between guard acquisition and teardown):
        // hold exact turn/input exclusion, re-verify positive VerifiedIdle + empty composer +
        // no bus hold + no live subagents + no operator revocation, and retain the guard through
        // `teardown_harness_row`. Explicit `--now` restarts bypass idle/draft/background waits.
        // In both paths, hold a non-destructive restart fence across teardown and respawn so
        // concurrent delivery is deferred (never dropped) and transient `active = 0` never
        // dead-letters queued mail.
        let teardown_guard = if force_now {
            LiveTeardownGuard::None
        } else {
            let guard =
                acquire_live_teardown_guard(harness, currently_headless, currently_live)?;
            if self.agent.bus_delivery_held(session) {
                return Err(conflict(
                    "a bus delivery or operator prompt is held; wait until the agent is idle",
                ));
            }
            if crate::daemon::idle::has_live_background_work(
                &self.subagents,
                &session.0,
                runtime_os_pid,
            ) {
                return Err(conflict(crate::daemon::idle::BACKGROUND_WORK_BUSY_CONFLICT));
            }
            guard
        };
        let _restart_fence = {
            // Serialize restart-fence acquisition against the identity/DLQ write lock so no
            // concurrent `runtime_stopped` sweep can commit after observing a stale `active == 0`.
            let _dlq_sync = self.store.lock_identity_write().await;
            self.begin_session_restart_fence(&session.0)
        };
        if self.startup_revive.shutdown.is_cancelled()
            || lease.revocation_epoch() != initial_revocation_epoch
        {
            return Err(ContractError {
                code: -32004,
                message: super::revive_headed::OPERATOR_STOPPED_REVIVE_MESSAGE.into(),
            });
        }
        match &teardown_guard {
            LiveTeardownGuard::HeadedAgy(guard) => {
                guard
                    .verify_unchanged_before_teardown()
                    .map_err(|msg| conflict(&msg))?;
            }
            LiveTeardownGuard::HeadedClaude(guard) => {
                guard
                    .verify_unchanged_before_teardown()
                    .map_err(|msg| conflict(&msg))?;
            }
            LiveTeardownGuard::None
            | LiveTeardownGuard::Acp(_)
            | LiveTeardownGuard::HeadedCodex(_)
            | LiveTeardownGuard::HeadedOpenCode(_) => {}
        }

        // Tear down the current live runtime cleanly while holding `teardown_guard`, without
        // setting an operator_stopped tombstone or altering agent identity / bus memberships.
        self.record_termination_mark_before_signal(
            &fresh_row.session_id,
            fresh_row.agent_id.as_deref(),
            nexus_store::repos::daemon_state::TerminationReason::Switch,
            None,
        )
        .await;
        let teardown_outcome = self.teardown_harness_row(&fresh_row).await;
        drop(teardown_guard);
        if teardown_outcome == super::teardown::HarnessTeardownOutcome::Unconfirmed {
            return Err(conflict(
                "previous runtime teardown was not confirmed; mode switch aborted",
            ));
        }
        if let Some(w) = &self.loop_wiring {
            if let Err(reason) = w
                .teardown_session_transports_graceful(session, std::time::Duration::from_secs(5))
                .await
            {
                tracing::warn!(
                    session = %session,
                    reason = %reason,
                    "native forwarder did not stop cleanly at pass boundary; aborting restart"
                );
                let _ = self.presence.mark_transport_offline(session).await;
                return Err(conflict(&format!(
                    "previous native forwarder shutdown was not confirmed ({reason}); restart aborted"
                )));
            }
        }
        if !currently_headless {
            if let Some(sup) = &self.pty {
                // When we just stopped our own live headed mux-host, allow a bounded grace
                // window for mux-host to finish unlinking its socket/manifest after child exit.
                // Untracked/foreign mux owners fail closed immediately.
                let wait_deadline =
                    if teardown_outcome == super::teardown::HarnessTeardownOutcome::Confirmed {
                        Some(tokio::time::Instant::now() + std::time::Duration::from_secs(2))
                    } else {
                        None
                    };
                loop {
                    match sup.probe_mux_owner(session).await {
                        nexus_mux::MuxOwnerProbe::LiveVerified { manifest, .. } => {
                            if wait_deadline
                                .is_some_and(|deadline| tokio::time::Instant::now() < deadline)
                            {
                                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                                continue;
                            }
                            return Err(conflict(&format!(
                                "live mux-host owner (pid={}) still holds session; stop it before switching to headless",
                                manifest.pid
                            )));
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnresponsive {
                            socket_path,
                            manifest,
                            reason,
                            ..
                        } => {
                            if wait_deadline
                                .is_some_and(|deadline| tokio::time::Instant::now() < deadline)
                            {
                                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                                continue;
                            }
                            let scope_detail = manifest.scope_unit.as_deref().unwrap_or("<none>");
                            return Err(conflict(&format!(
                                "unresponsive live mux-host owner (pid={}, scope_unit={scope_detail}) at {socket_path} ({reason}); cannot switch to headless",
                                manifest.pid
                            )));
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnverified {
                            socket_path,
                            manifest,
                            reason,
                        } => {
                            if wait_deadline
                                .is_some_and(|deadline| tokio::time::Instant::now() < deadline)
                            {
                                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                                continue;
                            }
                            let pid_detail = manifest
                                .as_ref()
                                .map(|m| m.pid.to_string())
                                .unwrap_or_else(|| "<unknown>".to_owned());
                            let scope_detail = manifest
                                .as_ref()
                                .and_then(|m| m.scope_unit.as_deref())
                                .unwrap_or("<none>");
                            return Err(conflict(&format!(
                                "unverified live mux owner (pid={pid_detail}, scope_unit={scope_detail}) at {socket_path} ({reason}); cannot switch to headless"
                            )));
                        }
                        nexus_mux::MuxOwnerProbe::NoOwner { stale_manifest } => {
                            if stale_manifest {
                                sup.remove_stale_mux_manifest(session);
                            }
                            break;
                        }
                    }
                }
            }
        }
        if !currently_headless {
            if let Some(w) = &self.loop_wiring {
                let state_dir = std::path::PathBuf::from(&self.nexus_home);
                let drain_result = match drain_headed_native_a(
                    self.store.clone(),
                    session.clone(),
                    &state_dir,
                    w.events.clone(),
                )
                .await
                {
                    Ok(()) => {
                        drain_headed_native_b(
                            self.store.clone(),
                            session.clone(),
                            &state_dir,
                            w.events.clone(),
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = drain_result {
                    let _ = self.presence.mark_transport_offline(session).await;
                    tracing::warn!(
                        session = %session,
                        error = %error,
                        "post-teardown native bridge drain failed; aborting restart"
                    );
                    return Err(error.to_contract_error());
                }
            }
        }
        self.archive_native_session_for_stop(session).await?;
        self.presence
            .mark_transport_offline(session)
            .await
            .map_err(|error| error.to_contract_error())?;

        // When switching headed -> headless on Antigravity, remove the Nexus-managed headed
        // `.agents/plugins/nx-<hash>/` directory from all candidate agy launch dirs (private
        // session dir, sidecar launch_cwd, and row.cwd) so headless `agy acp` loads only its ACP
        // `mcpServers` `"nexus-bus"` server and never loads a stale headed `nx-<hash>_nexus-bus`
        // plugin or headed hooks (T-1178).
        if req.headless && !currently_headless && matches!(harness, SwitchableHarness::Agy) {
            self.cleanup_antigravity_managed_plugins(&fresh_row, None)
                .await;
        }

        // When returning from headless -> headed, advance any pre-existing sidecar hook/transcript
        // cursors to current EOF so turns already streamed over ACP while headless are never
        // replayed by the headed native forwarder, and preserve headless OpenCode DB paths.
        if !req.headless && currently_headless {
            match harness {
                SwitchableHarness::Agy => {
                    let state_dir = std::path::PathBuf::from(&self.nexus_home);
                    let paths =
                        nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
                            &state_dir, session,
                        );
                    let brain_root =
                        nexus_harness_antigravity::native::bridge::default_brain_root();
                    let repo = nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(
                        &self.store,
                    );
                    repo.advance_cursors_to_eof_for_mode_switch(
                        session,
                        &paths,
                        &native_key,
                        brain_root.as_deref(),
                    )
                    .await
                    .map_err(|error| error.to_contract_error())?;
                    if let Some(mode) = captured_acp_mode.as_deref() {
                        repo.set_execution_mode(session, mode, Some(&state_dir))
                            .await
                            .map_err(|error| error.to_contract_error())?;
                    }
                }
                SwitchableHarness::Claude => {
                    nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
                        .advance_cursors_to_eof_for_mode_switch(session)
                        .await
                        .map_err(|error| error.to_contract_error())?;
                }
                SwitchableHarness::OpenCode => {
                    let repo =
                        nexus_harness_opencode::storage::OpenCodeRuntimeStateRepo::new(&self.store);
                    if repo
                        .find_by_runtime_id(session)
                        .await
                        .map_err(|error| error.to_contract_error())?
                        .is_none()
                    {
                        if let Some(cwd) = fresh_row.cwd.as_deref() {
                            let internal_db =
                                nexus_agent::adapter::opencode::resolve_acp_opencode_db_path(
                                    cwd,
                                    Some(&fresh_row.project),
                                    Some(&display_name),
                                );
                            let acp_db = if internal_db.exists() {
                                internal_db
                            } else {
                                nexus_agent::adapter::opencode::resolve_legacy_acp_opencode_db_path(
                                    cwd,
                                    Some(&fresh_row.project),
                                    Some(&display_name),
                                )
                            };
                            if acp_db.exists() {
                                repo.upsert_launch(
                                    nexus_harness_opencode::storage::OpenCodeRuntimeLaunch {
                                        runtime_id: session.clone(),
                                        opencode_db_path: acp_db,
                                        opencode_session_id: Some(native_key.clone()),
                                        launch_cwd: std::path::PathBuf::from(cwd),
                                        plugin_bridge_pid: None,
                                        viewer_backend: "mux".into(),
                                    },
                                )
                                .await
                                .map_err(|error| error.to_contract_error())?;
                            }
                        }
                    }
                }
                SwitchableHarness::Codex => {}
            }
        }

        use nexus_store::repos::TransportModeSwitchOutcome;
        let forward_outcome = if currently_headless == req.headless {
            // Restart keeps the durable transport tuple; nothing to convert.
            TransportModeSwitchOutcome::Committed
        } else {
            AgentRuntimes::new(&self.store)
                .switch_transport_mode(
                    &session.0,
                    &initial_agent_id,
                    harness.as_str(),
                    target_transport,
                    target_mode,
                    target_backend,
                    &native_key,
                )
                .await
                .map_err(|error| error.to_contract_error())?
        };
        match forward_outcome {
            TransportModeSwitchOutcome::Committed => {}
            TransportModeSwitchOutcome::IdentityUnchanged => {
                return Err(conflict(
                    "runtime durable identity changed before transport conversion could commit",
                ));
            }
            TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                reason,
                missing_session_row,
            } => {
                // Split-store partial commit: identity ALREADY switched to target while
                // compatibility `sessions` failed or matched zero rows. Compensate under the
                // held lifecycle lease and never report an ordinary identity-unchanged conflict.
                let comp = AgentRuntimes::new(&self.store)
                    .switch_transport_mode(
                        &session.0,
                        &initial_agent_id,
                        harness.as_str(),
                        prev_transport,
                        prev_mode,
                        prev_backend,
                        &native_key,
                    )
                    .await;
                match comp {
                    Ok(TransportModeSwitchOutcome::Committed) => {
                        if let Ok(Some(reconciled_row)) =
                            Sessions::new(&self.store).find_by_session_id(session).await
                        {
                            let _ = self
                                .sync_existing_supervision_transport_locked(&reconciled_row)
                                .await;
                        }
                        return Err(internal(&format!(
                            "split-store mode switch aborted: compatibility session projection failed ({reason}); durable identity and session reconciled back to {prev_mode}"
                        )));
                    }
                    Ok(TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                        reason: rb_reason,
                        missing_session_row: rb_missing,
                    }) => {
                        if missing_session_row || rb_missing {
                            if let Err(rehydrate_err) =
                                self.restore_runtime_identity_sessions_once().await
                            {
                                return Err(internal(&format!(
                                    "split-store mode switch partial commit: forward projection failed ({reason}); identity rolled back to {prev_mode}, rollback projection failed ({rb_reason}), and compatibility session restore failed ({rehydrate_err})"
                                )));
                            }
                        }
                        match Sessions::new(&self.store).find_by_session_id(session).await {
                            Ok(Some(srow))
                                if srow.transport.as_deref() == Some(prev_transport)
                                    && srow.harness_session_id.as_deref()
                                        == Some(native_key.as_str()) =>
                            {
                                let _ =
                                    self.sync_existing_supervision_transport_locked(&srow).await;
                                return Err(internal(&format!(
                                    "split-store mode switch aborted: compatibility session projection failed ({reason}); durable identity rolled back to {prev_mode} and matches compatibility session (rollback projection note: {rb_reason})"
                                )));
                            }
                            Ok(_) => {
                                return Err(internal(&format!(
                                    "split-store mode switch partial commit: forward projection failed ({reason}); identity rolled back to {prev_mode} but compatibility session reconciliation failed ({rb_reason})"
                                )));
                            }
                            Err(read_err) => {
                                return Err(internal(&format!(
                                    "split-store mode switch partial commit: forward projection failed ({reason}); identity rolled back to {prev_mode}, rollback projection failed ({rb_reason}), and compatibility session verification failed ({read_err})"
                                )));
                            }
                        }
                    }
                    Ok(TransportModeSwitchOutcome::IdentityUnchanged) => {
                        return Err(internal(&format!(
                            "split-store mode switch partial commit: forward projection failed ({reason}) and rollback compensation found changed identity"
                        )));
                    }
                    Err(comp_err) => {
                        return Err(internal(&format!(
                            "split-store mode switch partial commit: forward projection failed ({reason}) and rollback compensation errored ({comp_err})"
                        )));
                    }
                }
            }
        }

        let switched_row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| conflict("session disappeared after durable mode switch"))?;
        let revocation_epoch = lease.revocation_epoch();
        drop(lease);

        let revive_result = Box::pin(self.ensure_via_two_stage_holding_spawn(
            switched_row,
            Some(&native_key),
            EnsureAuthority::ExplicitOperatorResume,
            revocation_epoch,
        ))
        .await;

        match revive_result {
            Ok((resumed_sid, outcome)) => {
                if &resumed_sid != session {
                    return Err(conflict(
                        "mode switch revive returned a different canonical session",
                    ));
                }
                let did_respawn = matches!(outcome, EnsureOutcome::Respawned { .. });
                if currently_headless != req.headless {
                    self.append_agent_lifecycle_best_effort(
                        &display_name,
                        session,
                        "mode_switched",
                        "harness.switch_mode",
                    )
                    .await;
                }
                let persisted_mode = if req.headless {
                    crate::daemon::preferred_mode::PersistedRuntimeMode::Headless
                } else {
                    crate::daemon::preferred_mode::PersistedRuntimeMode::Headed
                };
                if let Err(err) = crate::daemon::preferred_mode::save_identity_mode(
                    std::path::Path::new(&self.nexus_home),
                    &initial_agent_id,
                    persisted_mode,
                    initial_row.agent.as_deref(),
                    Some(target_transport),
                ) {
                    tracing::warn!(
                        target: "nexus::revive",
                        agent_id = %initial_agent_id,
                        error = %err,
                        "failed to persist preferred mode for identity"
                    );
                }
                Ok((
                    nexus_contracts::SwitchModeResponse {
                        session_id: session.clone(),
                        agent_id: nexus_contracts::AgentId(initial_agent_id),
                        name: display_name,
                        headless: req.headless,
                        transport: target_transport.to_string(),
                        native_session_id: native_key,
                        attach_command,
                        switched: true,
                    },
                    did_respawn,
                ))
            }
            Err(error) => {
                // Roll back the durable transport/mode tuple when no target transport bound so
                // the runtime stays truthfully offline-resumable in its previous mode. Never
                // silently discard rollback/projection errors.
                let _rollback_lease = self.acquire_revive_gate(&initial_row).await;
                let target_bound = is_runtime_live(harness, req.headless);
                if !target_bound && currently_headless != req.headless {
                    match AgentRuntimes::new(&self.store)
                        .switch_transport_mode(
                            &session.0,
                            &initial_agent_id,
                            harness.as_str(),
                            prev_transport,
                            prev_mode,
                            prev_backend,
                            &native_key,
                        )
                        .await
                    {
                        Ok(TransportModeSwitchOutcome::Committed) => {
                            if let Ok(Some(rolled_back_row)) =
                                Sessions::new(&self.store).find_by_session_id(session).await
                            {
                                let _ = self
                                    .sync_existing_supervision_transport_locked(&rolled_back_row)
                                    .await;
                            }
                        }
                        Ok(
                            TransportModeSwitchOutcome::IdentityCommittedSessionProjectionFailed {
                                reason: rb_reason,
                                missing_session_row,
                            },
                        ) => {
                            let mut reconciled = false;
                            if missing_session_row
                                && self.restore_runtime_identity_sessions_once().await.is_ok()
                            {
                                if let Ok(Some(srow)) =
                                    Sessions::new(&self.store).find_by_session_id(session).await
                                {
                                    if srow.transport.as_deref() == Some(prev_transport)
                                        && srow.harness_session_id.as_deref()
                                            == Some(native_key.as_str())
                                    {
                                        let _ = self
                                            .sync_existing_supervision_transport_locked(&srow)
                                            .await;
                                        reconciled = true;
                                    }
                                }
                            }
                            if !reconciled {
                                return Err(internal(&format!(
                                    "{}; rollback committed durable identity back to {prev_mode} but compatibility session projection failed ({rb_reason})",
                                    error.message
                                )));
                            }
                        }
                        Ok(TransportModeSwitchOutcome::IdentityUnchanged) => {
                            return Err(internal(&format!(
                                "{}; rollback compensation failed: durable runtime identity changed",
                                error.message
                            )));
                        }
                        Err(rb_err) => {
                            return Err(internal(&format!(
                                "{}; rollback compensation failed: {rb_err}",
                                error.message
                            )));
                        }
                    }
                }
                Err(error)
            }
        }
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
        self.explicit_resume_row_with_authority(
            row,
            requested_key,
            EnsureAuthority::ExplicitOperatorResume,
        )
        .await
    }

    pub(crate) async fn explicit_resume_row_with_authority(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        self.explicit_resume_row_with_authority_tracked(row, requested_key, authority, None, None)
            .await
    }

    pub(crate) async fn explicit_resume_row_with_authority_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, ContractError> {
        self.ensure_alive_row_with_native_request_for_authority_tracked(
            row,
            requested_key,
            authority,
            signing_handled,
            respawned,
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
            self.ensure_alive_row_with_native_request_for_authority(row, Some(thread_id), authority)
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

    /// A missing binding or unknown process owner is not evidence of exit.
    pub(crate) fn bound_process_exited(&self, sid: &SessionId) -> bool {
        self.pty
            .as_ref()
            .is_some_and(|pty| pty.bound_harness_alive(sid) == Some(false))
            || self
                .agent_concrete
                .as_ref()
                .is_some_and(|agent| agent.native_owner_alive(sid) == Some(false))
    }

    /// Health detection reports evidence under the exact lifecycle lease.
    /// - `InputHealth::Unresponsive(_)`: live stalled process stays report-only (`not_responding`),
    ///   retaining its exact backend and binding (T-1147).
    /// - `InputHealth::Dead`: once native exit is positively confirmed under the lifecycle lease,
    ///   tears down the dead binding, moves `agent_runtimes` to `stopped` / `offline` (failing
    ///   closed any `injecting` messages), attests native absence, and triggers bounded crash
    ///   auto-resume with retry when desired state is `Running` (T-1864).
    pub(crate) async fn report_unhealthy_session(&self, session: &SessionId) -> bool {
        if self.presence.is_background_offline_fenced() {
            return true;
        }
        let Ok(Some(row)) = Sessions::new(&self.store).find_by_session_id(session).await else {
            return true;
        };
        let lease = self.acquire_revive_gate(&row).await;
        let health = if self.bound_process_exited(session) {
            Some(nexus_contracts::InputHealth::Dead)
        } else {
            self.agent.check_harness_input_health(session)
        };
        match health {
            Some(nexus_contracts::InputHealth::Unresponsive(_)) => {
                if let Err(error) = self.presence.materialize_not_responding(session).await {
                    tracing::warn!(target: "nexus::revive", session=%session, %error, "failed to report unresponsive native owner");
                }
                true
            }
            Some(nexus_contracts::InputHealth::Dead) => {
                match self.recovery_native_status(&row, false).await {
                    Ok(nexus_contracts::RecoveryStatus::Running) => {
                        return true;
                    }
                    Ok(nexus_contracts::RecoveryStatus::Unverified) | Err(_) => {
                        if let Err(error) = self.presence.materialize_not_responding(session).await
                        {
                            tracing::warn!(target: "nexus::revive", session=%session, %error, "failed to report unverified dead native owner");
                        }
                        return true;
                    }
                    Ok(nexus_contracts::RecoveryStatus::Exited) => {}
                }

                // Native owner exit is positively confirmed: clean up dead bindings and transition
                // the durable runtime out of active/not_responding into stopped/offline.
                self.teardown_harness_row(&row).await;
                if let Some(w) = &self.loop_wiring {
                    w.teardown_session_transports(session);
                }
                if let Err(error) = self.presence.mark_dead_harness_offline(session).await {
                    tracing::warn!(target: "nexus::revive", session=%session, %error, "failed to move dead harness runtime to offline/stopped");
                }

                let agent_name = row.display_name().to_string();
                let harness = row.agent.as_deref().unwrap_or("unknown").to_string();
                let transport = row.transport.as_deref().unwrap_or("unknown").to_string();
                let aid = row.agent_id.as_deref().unwrap_or_default();
                let operator_stopped = self
                    .is_stopped_checked(&session.0, aid)
                    .await
                    .unwrap_or(true);

                tracing::warn!(
                    target: "nexus::revive",
                    event = "agent.crash.detected",
                    outcome = "fail",
                    agent = %agent_name,
                    session_id = %session,
                    harness = %harness,
                    transport = %transport,
                    operator_stopped,
                    "dead harness process detected; runtime moved to stopped/offline"
                );

                let mut should_auto_resume = false;
                if !operator_stopped && !aid.is_empty() {
                    if let Ok(Some(intent)) = self.ds().runtime_recovery_intent(&session.0).await {
                        if intent.agent_id == aid
                            && intent.desired == nexus_store::repos::HarnessDesiredState::Running
                            && intent.superseded_by.is_none()
                        {
                            if let Ok(epoch) = self.ds().runtime_binding_epoch(&session.0).await {
                                let _ = self
                                    .ds()
                                    .attest_runtime_native_absence(
                                        &session.0,
                                        aid,
                                        intent.revision,
                                        &epoch,
                                        now(),
                                    )
                                    .await;
                            }
                            should_auto_resume = true;
                        }
                    }
                }
                drop(lease);

                if should_auto_resume {
                    self.spawn_crash_auto_resume(session.clone(), agent_name, harness, transport);
                }
                true
            }
            _ => true,
        }
    }

    /// Bounded crash auto-resume with backoff retries, fenced by `recover_registered_session` CAS
    /// so any concurrent explicit operator `stop`/`restart`/`resume` cleanly supersedes it.
    pub(crate) fn spawn_crash_auto_resume(
        &self,
        session: SessionId,
        agent_name: String,
        harness: String,
        transport: String,
    ) {
        {
            let mut active = self.crash_auto_resume_active.lock().unwrap();
            if !active.insert(session.clone()) {
                return;
            }
        }
        let st = self.clone();
        tokio::spawn(async move {
            struct Guard {
                set: Arc<Mutex<HashSet<SessionId>>>,
                session: SessionId,
            }
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.set.lock().unwrap().remove(&self.session);
                }
            }
            let _guard = Guard {
                set: st.crash_auto_resume_active.clone(),
                session: session.clone(),
            };

            const BACKOFFS_MS: [u64; 3] = [200, 1_000, 3_000];
            let mut last_error = String::new();
            for (idx, delay_ms) in BACKOFFS_MS.iter().enumerate() {
                let attempt = idx + 1;
                tokio::select! {
                    biased;
                    _ = st.startup_revive.shutdown.cancelled() => return,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(*delay_ms)) => {}
                }
                if st.startup_revive.shutdown.is_cancelled()
                    || st.presence.is_background_offline_fenced()
                {
                    return;
                }
                let snapshot = match st.recovery_snapshot(&session).await {
                    Ok(snap) => snap,
                    Err(err) => {
                        last_error = err.message;
                        tracing::warn!(
                            target: "nexus::revive",
                            event = "agent.crash.auto_resume.retry",
                            outcome = "retry",
                            agent = %agent_name,
                            session_id = %session,
                            harness = %harness,
                            transport = %transport,
                            attempt,
                            error = %last_error,
                            "crash auto-resume snapshot failed"
                        );
                        continue;
                    }
                };
                if !snapshot.resumable {
                    return;
                }
                let started = std::time::Instant::now();
                match st
                    .recover_registered_session(nexus_contracts::RecoverRequest {
                        session_id: session.clone(),
                        expected_revision: snapshot.revision,
                    })
                    .await
                {
                    Ok(_) => {
                        tracing::info!(
                            target: "nexus::revive",
                            event = "agent.crash.auto_resume.ok",
                            outcome = "ok",
                            agent = %agent_name,
                            session_id = %session,
                            harness = %harness,
                            transport = %transport,
                            attempt,
                            duration_ms = started.elapsed().as_millis() as u64,
                            "crashed agent session auto-resumed cleanly"
                        );
                        return;
                    }
                    Err(err) => {
                        last_error = err.message;
                        tracing::warn!(
                            target: "nexus::revive",
                            event = "agent.crash.auto_resume.retry",
                            outcome = "retry",
                            agent = %agent_name,
                            session_id = %session,
                            harness = %harness,
                            transport = %transport,
                            attempt,
                            duration_ms = started.elapsed().as_millis() as u64,
                            error = %last_error,
                            "crashed agent auto-resume attempt failed"
                        );
                    }
                }
            }
            tracing::error!(
                target: "nexus::revive",
                event = "agent.crash.auto_resume.exhausted",
                outcome = "fail",
                agent = %agent_name,
                session_id = %session,
                harness = %harness,
                transport = %transport,
                attempts = BACKOFFS_MS.len(),
                error = %last_error,
                "crashed agent auto-resume retries exhausted; manual resume remains available"
            );
        });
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
        self.ensure_alive_row_with_native_request_for_authority_tracked(
            row,
            requested_key,
            authority,
            None,
            None,
        )
        .await
    }

    pub(crate) async fn ensure_alive_row_with_native_request_for_authority_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, ContractError> {
        if let Some(id) = row.agent_id.as_deref() {
            crate::daemon::routing::live_authority(self, id, Some(&row.session_id.0), None, "agent.show")
                .await.map_err(|e| ContractError { code: e.code, message: e.message })?;
        }
        let route = revive_route(row.transport.as_deref());
        if let Some(requested) = requested_key {
            if route != ReviveRoute::OpenCodePlugin {
                self.validate_requested_native_key_for_row(&row, requested)
                    .await?;
            }
        }
        match route {
            ReviveRoute::Acp => {
                self.ensure_live_row_with_key_and_authority_tracked(
                    row,
                    requested_key,
                    authority,
                    respawned,
                )
                .await
            }
            ReviveRoute::Pty => {
                self.ensure_harness_live_row_with_authority_tracked(
                    row,
                    authority,
                    signing_handled,
                    respawned,
                )
                .await
            }
            ReviveRoute::CodexAppServer => {
                self.ensure_codex_appserver_live_row_with_thread_and_authority_tracked(
                    row, None, authority, respawned,
                )
                .await
            }
            ReviveRoute::OpenCodePlugin => {
                self.ensure_opencode_plugin_live_row_with_key_and_authority_tracked(
                    row,
                    requested_key,
                    authority,
                    respawned,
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

    pub(crate) fn verify_already_live_prompt_readiness(
        &self,
        sid: &SessionId,
    ) -> Result<(), ContractError> {
        match self.agent.check_prompt_readiness(sid) {
            nexus_contracts::PromptReadiness::Ready => Ok(()),
            nexus_contracts::PromptReadiness::NotReady(reason) => Err(NexusError::Invalid(
                format!("runtime {} is bound but prompt is not ready ({reason})", sid),
            )
            .to_contract_error()),
            nexus_contracts::PromptReadiness::Unknown(reason) => Err(ContractError {
                code: nexus_contracts::codes::PRECONDITION_FAILED,
                message: format!(
                    "runtime {} is live but prompt readiness is unknown ({reason}); not cycling healthy owner",
                    sid
                ),
            }),
        }
    }

    pub(crate) async fn ensure_codex_appserver_live_row_with_thread_and_authority(
        &self,
        row: SessionRow,
        requested_thread_id: Option<&str>,
        authority: EnsureAuthority,
    ) -> Result<SessionId, ContractError> {
        self.ensure_codex_appserver_live_row_with_thread_and_authority_tracked(
            row,
            requested_thread_id,
            authority,
            None,
        )
        .await
    }

    pub(crate) async fn ensure_codex_appserver_live_row_with_thread_and_authority_tracked(
        &self,
        mut row: SessionRow,
        requested_thread_id: Option<&str>,
        authority: EnsureAuthority,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed Codex runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() || self.pty.is_none() {
            if authority.is_explicit_operator() {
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
        if matches!(outcome, EnsureOutcome::Respawned { .. }) {
            if let Some(flag) = respawned {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        if matches!(outcome, EnsureOutcome::AlreadyLive) {
            self.verify_already_live_prompt_readiness(&sid)?;
            let missing_runtime = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&sid.0)
                .await
                .map_err(|error| error.to_contract_error())?
                .is_none();
            if missing_runtime
                || (durable_was_not_responding
                    && authority.is_explicit_operator())
            {
                self.presence
                    .recover_online(&sid)
                    .await
                    .map_err(|error| error.to_contract_error())?;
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
        self.ensure_opencode_plugin_live_row_with_key_and_authority_tracked(
            row,
            requested_key,
            authority,
            None,
        )
        .await
    }

    pub(crate) async fn ensure_opencode_plugin_live_row_with_key_and_authority_tracked(
        &self,
        row: SessionRow,
        requested_key: Option<&str>,
        authority: EnsureAuthority,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed OpenCode runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() || self.pty.is_none() {
            if authority.is_explicit_operator() {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        let project = row.project.clone();
        let durable_was_not_responding = row.presence.as_deref() == Some("not_responding");
        let (sid, outcome) = self
            .ensure_via_two_stage(row, requested_key, authority)
            .await?;
        if matches!(outcome, EnsureOutcome::Respawned { .. }) {
            if let Some(flag) = respawned {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        if matches!(outcome, EnsureOutcome::AlreadyLive) {
            self.verify_already_live_prompt_readiness(&sid)?;
            let missing_runtime = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&sid.0)
                .await
                .map_err(|error| error.to_contract_error())?
                .is_none();
            if missing_runtime
                || (durable_was_not_responding
                    && authority.is_explicit_operator())
            {
                self.mark_rebound_agent_live(&sid).await?;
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
        self.ensure_harness_live_row_with_authority_tracked(row, authority, None, None)
            .await
    }

    pub(crate) async fn ensure_harness_live_row_with_authority_tracked(
        &self,
        row: SessionRow,
        authority: EnsureAuthority,
        signing_handled: Option<&std::sync::atomic::AtomicBool>,
        respawned: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<SessionId, ContractError> {
        if row.name.is_none() {
            return Err(
                NexusError::Invalid("cannot revive unnamed harness runtime".into())
                    .to_contract_error(),
            );
        }
        let session = row.session_id.clone();
        if !row.is_agent() {
            if authority.is_explicit_operator() {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        if row.agent.as_deref() == Some("codex")
            || row.transport.as_deref() == Some("codex-appserver")
        {
            return self
                .ensure_codex_appserver_live_row_with_thread_and_authority_tracked(
                    row, None, authority, respawned,
                )
                .await;
        }
        if self.pty.is_none() {
            if authority.is_explicit_operator() {
                self.clear_operator_stop_for_row(&row).await?;
            }
            return Ok(session);
        }
        let durable_was_not_responding = row.presence.as_deref() == Some("not_responding");
        let (sid, outcome) = self
            .ensure_via_two_stage_tracked(row, None, authority, signing_handled)
            .await?;
        if matches!(outcome, EnsureOutcome::Respawned { .. }) {
            if let Some(flag) = respawned {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        if matches!(outcome, EnsureOutcome::AlreadyLive) {
            self.verify_already_live_prompt_readiness(&sid)?;
            if self.agent.is_harness_alive(&sid) == Some(true) {
                let ensured_binding = self
                    .pty
                    .as_ref()
                    .and_then(|p| p.transport().harness_for(&sid).ok());
                let missing_runtime = AgentRuntimes::new(&self.store)
                    .find_by_runtime_id(&sid.0)
                    .await
                    .map_err(|error| error.to_contract_error())?
                    .is_none();
                if missing_runtime
                    || (durable_was_not_responding
                        && authority.is_explicit_operator())
                {
                    self.mark_rebound_agent_live(&sid).await?;
                }
                self.repair_already_live_pty_offline_hold(&sid, ensured_binding.as_ref())
                    .await;
                if !self.model_reporting.has_live_observer(&sid) {
                    let _ = self.mark_rebound_agent_live(&sid).await;
                    self.ensure_live_headed_model_observer(&sid).await;
                }
            }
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
        let home = nexus_common::user_home_dir().unwrap_or_else(std::env::temp_dir);
        let seed = nexus_harness_codex::storage::codex_runtime_revive_seed(
            &home,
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
                    if paused {
                        w.registry.set(session, nexus_dispatch::AgentState::Paused);
                    } else {
                        w.registry.transition_if(
                            session,
                            |cur| {
                                matches!(
                                    cur,
                                    nexus_dispatch::AgentState::Offline
                                        | nexus_dispatch::AgentState::Paused
                                )
                            },
                            nexus_dispatch::AgentState::Idle,
                        );
                    }
                    w.spawn_loop_under_transition(session, project, &transition);
                    w.ring(session);
                }
                Err(PtyOnlineActivationError::ReplacedOrCancelled) => {
                    return Err(PtyOnlineActivationError::ReplacedOrCancelled);
                }
                Err(PtyOnlineActivationError::ChildExited | PtyOnlineActivationError::Store(_)) => {
                }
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
        if let Some(bridge) = self
            .pty
            .as_ref()
            .and_then(|sup| sup.opencode_plugin_bridge(session))
        {
            if let Ok(Some(state)) = OpenCodeRuntimeStateRepo::new(&self.store)
                .find_by_runtime_id(session)
                .await
            {
                if let Some(oc_sid) = state.opencode_session_id.as_deref() {
                    let _ = bridge
                        .seed_adopted_turn_state_from_db(&state.opencode_db_path, oc_sid)
                        .await;
                }
            }
        }
        if let Some(w) = &self.loop_wiring {
            w.spawn_loop(session, project).await;
            w.ring(session);
        }
        self.mark_rebound_agent_live(session).await?;
        self.reconcile_adopted_turn_presence(session).await;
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
        } else {
            // Concurrent delete may have purged the session row before this launch attached its
            // subprocess; still detach/kill any live handle and revoke issued tokens.
            if let Some(agent) = &self.agent_concrete {
                let _ = agent.detach_session(session, true).await;
            }
            if let Some(pty) = &self.pty {
                let _ = pty.kill_and_wait(session).await;
            }
            self.revoke_mcp_hub_tokens_for_session(session).await;
        }
        if let Some(w) = &self.loop_wiring {
            if let Err(reason) = w
                .teardown_session_transports_graceful(session, std::time::Duration::from_secs(5))
                .await
            {
                tracing::warn!(
                    session = %session,
                    reason = %reason,
                    "native forwarder did not stop cleanly during failed stop-clear teardown"
                );
            }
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
            agent_id: Some(nexus_contracts::AgentId(agent_id.to_string())),
            state: None,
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
