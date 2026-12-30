//! Agent eviction, removal, process teardown, and native-owner resolution.

use crate::daemon::runtime_revive_gate::{LifecycleKey, LifecycleLease};

use super::*;

/// Local ownership result, distinct from proof that an external process physically exited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HarnessTeardownOutcome {
    Confirmed,
    NotTracked,
    Unconfirmed,
}

impl AppState {
    /// Persist a structured termination mark before Nexus sends any key or signal to end an agent.
    pub(super) async fn record_termination_mark_before_signal(
        &self,
        session_id: &SessionId,
        agent_id: Option<&str>,
        reason: nexus_store::repos::daemon_state::TerminationReason,
        trace_id: Option<String>,
    ) {
        let mark = nexus_store::repos::daemon_state::TerminationMark {
            agent_id: agent_id.map(str::to_string),
            session_id: session_id.0.clone(),
            reason,
            source: "nexus".to_string(),
            trace_id: trace_id.unwrap_or_else(nexus_common::new_trace_id),
            recorded_at: now(),
        };
        if let Err(err) = nexus_store::repos::DaemonState::new(&self.store)
            .record_termination_mark(&mark)
            .await
        {
            tracing::warn!(
                target: "nexus::lifecycle",
                session = %session_id,
                reason = mark.reason.as_str(),
                trace_id = %mark.trace_id,
                error = %err,
                "failed to persist termination mark before signal"
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn issue_mcp_hub_launch_config(
        &self,
        agent_id: &str,
        session_id: &SessionId,
        incarnation_id: &str,
        name: &str,
        project: &str,
        role: Option<String>,
        harness: &str,
        client_key: Option<&str>,
        cwd: Option<&std::path::Path>,
    ) -> Result<Option<nexus_common::McpHubLaunchConfig>, ContractError> {
        if !crate::daemon::boot_authority::may_issue_hub_token(self) {
            return Ok(None);
        }
        // Grants Slice 2b (virtual Hub router): automatically adopt all non-Hub MCP servers
        // discovered from `launchConfig.mcpServers` and harness-appropriate pre-existing
        // `.mcp.json` / `.claude.json` / `.codex/config.toml` configs into the live Hub (never
        // modifying the user's source files), then suppress them on the generated Hub-only overlay.
        let nexus_home_path = std::path::Path::new(&self.nexus_home);
        let home_dir = std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(std::path::PathBuf::from);
        let persisted_launch_cfg =
            crate::daemon::launch_config::load_launch_config_snapshot(nexus_home_path, session_id)
                .ok()
                .flatten();
        let adopted_suppressed =
            crate::daemon::launch_config::adopt_non_hub_mcp_servers_for_launch(
                nexus_home_path,
                agent_id,
                session_id,
                harness,
                home_dir.as_deref(),
                cwd,
                persisted_launch_cfg.as_ref(),
            )
            .await;

        // Resolve authoritative agent tier + tier_version so newly launched/revived restricted
        // agents immediately receive a Hub token enforcing Tier::Restricted (read-only tools).
        let (tier, tier_version) = self.resolve_authoritative_hub_tier(agent_id).await;
        // Adoption and tier lookup both yield. Check again before issuance.
        if !crate::daemon::boot_authority::may_issue_hub_token(self) {
            return Ok(None);
        }
        let params = crate::daemon::mcp_hub_client::HubTokenIssueParams {
            agent_id: agent_id.to_string(),
            session_id: session_id.0.clone(),
            incarnation_id: incarnation_id.to_string(),
            name: name.to_string(),
            project: project.to_string(),
            role,
            harness: Some(harness.to_string()),
            client_key: client_key.map(str::to_string),
            tier: Some(tier),
            tier_version,
        };
        let mut hub_cfg =
            crate::daemon::mcp_hub_client::issue_launch_token(nexus_home_path, &params)
                .await
                .map_err(|e| e.to_contract_error())?;
        if !crate::daemon::boot_authority::may_issue_hub_token(self) {
            self.revoke_mcp_hub_token(hub_cfg.as_ref().map(|cfg| cfg.token.as_str())).await;
            return Ok(None);
        }
        if !adopted_suppressed.is_empty() {
            if let Some(ref mut cfg) = hub_cfg {
                cfg.suppressed_servers.extend(adopted_suppressed);
                cfg.suppressed_servers = cfg.suppressed_servers_for_launch();
            }
        }
        if let Some(cfg) = hub_cfg.clone() {
            // Never block agent launch or consume revive attempt timeout waiting on the MCP hub.
            let ws = self.ws.clone();
            let agent_id_bg = agent_id.to_string();
            let session_id_bg = session_id.clone();
            let name_bg = name.to_string();
            let harness_bg = harness.to_string();
            tokio::spawn(async move {
                match nexus_common::preflight_warm_mcp_hub(
                    &cfg,
                    nexus_common::McpHubPreflightOptions::single_check(
                        std::time::Duration::from_secs(6),
                    ),
                )
                .await
                {
                    Ok(report) => {
                        tracing::info!(
                            agent_id = %agent_id_bg,
                            session_id = %session_id_bg.0,
                            harness = %harness_bg,
                            tool_count = report.tool_count,
                            attempts = report.attempts,
                            elapsed_ms = report.elapsed_ms,
                            "MCP hub background check succeeded"
                        );
                    }
                    Err(err) => {
                        let message = "Nexus could not reach this agent's tools; the agent may run without its Nexus tools.";
                        tracing::warn!(
                            agent_id = %agent_id_bg,
                            session_id = %session_id_bg.0,
                            harness = %harness_bg,
                            attempts = err.attempts,
                            elapsed_ms = err.elapsed_ms,
                            reason = %err.message,
                            "{message}"
                        );
                        let _ = ws
                            .emit(WsEvent::AgentUpdate {
                                session_id: session_id_bg,
                                kind: nexus_contracts::AgentUpdateKind::DeliveryStatus,
                                data: serde_json::json!({
                                    "kind": "mcp_tools_unavailable",
                                    "state": "warning",
                                    "phase": "background_check",
                                    "source": "nexus",
                                    "agentId": agent_id_bg,
                                    "agentName": name_bg,
                                    "harness": harness_bg,
                                    "message": message,
                                    "reason": err.message,
                                    "attempts": err.attempts,
                                    "elapsedMs": err.elapsed_ms,
                                    "ts": nexus_common::now(),
                                }),
                            })
                            .await;
                    }
                }
            });
        } else {
            let message = "Nexus MCP hub is not reachable; the agent will start without its Nexus tools.";
            tracing::warn!(
                agent_id = %agent_id,
                session_id = %session_id.0,
                harness = %harness,
                "{message}"
            );
            let _ = self
                .ws
                .emit(WsEvent::AgentUpdate {
                    session_id: session_id.clone(),
                    kind: nexus_contracts::AgentUpdateKind::DeliveryStatus,
                    data: serde_json::json!({
                        "kind": "mcp_tools_unavailable",
                        "state": "warning",
                        "phase": "hub_unavailable",
                        "source": "nexus",
                        "agentId": agent_id,
                        "agentName": name,
                        "harness": harness,
                        "message": message,
                        "reason": "MCP hub is not running or unreachable",
                        "ts": nexus_common::now(),
                    }),
                })
                .await;
        }
        Ok(hub_cfg)
    }

    async fn resolve_authoritative_hub_tier(&self, agent_id: &str) -> (String, Option<u64>) {
        if let Ok(Some(binding)) = nexus_store::repos::SessionBindings::new(&self.store)
            .get(agent_id)
            .await
        {
            if binding.tier_version > 0 {
                return (
                    binding.tier.as_str().to_string(),
                    Some(binding.tier_version.max(0) as u64),
                );
            }
        }
        if let Ok(Some(agent)) = Agents::new(&self.store).find_by_id(agent_id).await {
            let mapped = match agent.tier.trim().to_ascii_lowercase().as_str() {
                "admin" | "privileged" => "privileged",
                "restricted" => "restricted",
                "system" => "system",
                _ => "agent",
            };
            return (mapped.to_string(), Some(0));
        }
        ("agent".to_string(), Some(0))
    }

    pub(super) fn guard_issued_mcp_hub_token(
        &self,
        hub: Option<&nexus_common::McpHubLaunchConfig>,
    ) -> crate::daemon::mcp_hub_client::IssuedHubTokenGuard {
        crate::daemon::mcp_hub_client::IssuedHubTokenGuard::arm(&self.nexus_home, hub)
    }

    pub(super) async fn revoke_mcp_hub_token(&self, token: Option<&str>) {
        let Some(token) = token.filter(|t| !t.trim().is_empty()) else {
            return;
        };
        let params = crate::daemon::mcp_hub_client::HubTokenRevokeParams {
            token: Some(token.to_string()),
            ..Default::default()
        };
        crate::daemon::mcp_hub_client::revoke_tokens_best_effort(
            std::path::Path::new(&self.nexus_home),
            &params,
        )
        .await;
    }

    pub(super) async fn revoke_mcp_hub_tokens_for_session(&self, session_id: &SessionId) {
        let params = crate::daemon::mcp_hub_client::HubTokenRevokeParams {
            session_id: Some(session_id.0.clone()),
            ..Default::default()
        };
        crate::daemon::mcp_hub_client::revoke_tokens_best_effort(
            std::path::Path::new(&self.nexus_home),
            &params,
        )
        .await;
    }

    pub(crate) async fn acquire_delete_lease(
        &self,
        agent_id: Option<&AgentId>,
        preview: Option<&SessionRow>,
    ) -> Result<Option<LifecycleLease>, ContractError> {
        let aid = match (agent_id, preview) {
            (Some(id), _) => Some(id.0.clone()),
            (None, Some(row)) => self.agent_id_for_selected_session(row).await?,
            (None, None) => None,
        };
        Ok(match (aid, preview) {
            (Some(a), _) => Some(
                self.runtime_revive_gate
                    .acquire_key(&LifecycleKey::Agent(AgentId(a)))
                    .await,
            ),
            (None, Some(r)) => Some(
                self.runtime_revive_gate
                    .acquire_for_runtime(None, &r.session_id)
                    .await,
            ),
            (None, None) => None,
        })
    }

    /// UNIFIED TEARDOWN — best-effort; logs on failure. Dispatch based on `transport`:
    ///
    /// - `"acp"` → close the ACP child via `agent_concrete.detach_session`.
    /// - `"pty"` / `NULL` → kill the tmux harness via [`AppState::kill_harness`].
    pub async fn teardown_harness(&self, name: &str, project: &str) {
        use nexus_store::repos::Sessions;
        let sessions = Sessions::new(&self.store);
        let row = sessions
            .find_unique_by_name_any_project(name)
            .await
            .ok()
            .flatten();
        if let Some(row) = row.as_ref() {
            self.teardown_harness_row(row).await;
            return;
        }
        match teardown_route(None) {
            TeardownRoute::Acp => unreachable!("missing rows cannot select ACP teardown"),
            TeardownRoute::Pty => {
                self.kill_harness(name, project).await;
            }
        }
    }

    /// Preserve uncertainty for a managed live/unknown native owner whose stop failed. An
    /// already-unbound or definitively dead owner may still have its stale metadata removed;
    /// `NotTracked` makes no claim about an external process's physical exit.
    pub(crate) async fn teardown_harness_row(&self, row: &SessionRow) -> HarnessTeardownOutcome {
        use HarnessTeardownOutcome::{Confirmed, NotTracked, Unconfirmed};
        let outcome = match teardown_route(row.transport.as_deref()) {
            TeardownRoute::Acp => {
                let detached = if let Some(a) = &self.agent_concrete {
                    if a.detach_session(&row.session_id, true).await {
                        Confirmed
                    } else {
                        // ACP's only false path is an absent registered session.
                        NotTracked
                    }
                } else {
                    NotTracked
                };
                self.detach_headless_proxy_route(
                    row.agent.as_deref().unwrap_or(""),
                    &row.session_id,
                )
                .await;
                detached
            }
            TeardownRoute::Pty => {
                if let Some(pty) = &self.pty {
                    let tracked_before = pty.has_tracked_backend(&row.session_id);
                    let alive_before = pty.bound_harness_alive(&row.session_id);
                    if self.kill_harness_row(row).await {
                        Confirmed
                    } else {
                        let tracked_after = pty.has_tracked_backend(&row.session_id);
                        let alive_after = pty.bound_harness_alive(&row.session_id);
                        if (!tracked_before
                            && !tracked_after
                            && alive_before.is_none()
                            && alive_after.is_none())
                            || (alive_before == Some(false)
                                && ((!tracked_after && alive_after.is_none())
                                    || alive_after == Some(false)))
                        {
                            NotTracked
                        } else {
                            // Losing a previously live/unknown binding after a failed stop does
                            // not prove that its native process exited.
                            Unconfirmed
                        }
                    }
                } else {
                    NotTracked
                }
            }
        };
        if outcome != Unconfirmed {
            self.session_key_proofs.revoke_session_with_home(
                std::path::Path::new(&self.nexus_home),
                &row.session_id.0,
            );
            self.revoke_mcp_hub_tokens_for_session(&row.session_id)
                .await;
            self.subagents.clear_runtime(&row.session_id.0);
            if let Some(gw) = self.ws.gateway_stream_publisher() {
                gw.remove_session(&row.session_id);
            }
        }
        outcome
    }

    /// Non-destructive daemon-shutdown detach for one session row: detaches tmux backends without
    /// killing live tmux sessions (so boot adoption reattaches them), while still closing ACP and
    /// bridge transports that cannot survive daemon exit.
    ///
    /// Revokes MCP Hub tokens for transports closed during shutdown. Adoptable Codex and
    /// mux-host sessions retain their tokens across the daemon restart.
    pub(crate) async fn detach_harness_row_for_shutdown(&self, row: &SessionRow) {
        match teardown_route(row.transport.as_deref()) {
            TeardownRoute::Acp => {
                self.session_key_proofs.revoke_session_with_home(
                    std::path::Path::new(&self.nexus_home),
                    &row.session_id.0,
                );
                self.revoke_mcp_hub_tokens_for_session(&row.session_id)
                    .await;
                if let Some(a) = &self.agent_concrete {
                    let _ = a.detach_session(&row.session_id, true).await;
                } else {
                    tracing::warn!(name = %row.display_name(), session = %row.session_id, "detach_harness_row_for_shutdown: agent_concrete absent for acp row — ACP child may leak");
                }
            }
            TeardownRoute::Pty => {
                let force_kill_viewer = match row.transport.as_deref() {
                    Some("opencode-plugin") => true,
                    Some("codex-appserver") => !self
                        .pty
                        .as_ref()
                        .is_some_and(|pty| pty.detach_codex_for_shutdown(&row.session_id)),
                    _ => false,
                };
                if force_kill_viewer {
                    self.session_key_proofs.revoke_session_with_home(
                        std::path::Path::new(&self.nexus_home),
                        &row.session_id.0,
                    );
                    self.revoke_mcp_hub_tokens_for_session(&row.session_id)
                        .await;
                }
                if let Some(pty) = &self.pty {
                    pty.detach_for_shutdown(&row.session_id, force_kill_viewer)
                        .await;
                }
            }
        }
    }

    /// Best-effort daemon shutdown sweep for every agent session with an explicit transport record.
    ///
    /// Lifecycle stop/restart owns process cleanup at the daemon boundary: close/detach the recorded
    /// transport, release native sidecar bindings, mark the session offline, and clear the active
    /// runtime row. Rows without a transport are legacy or externally registered and are left alone
    /// here; targeted admin remove/delete still handles those paths explicitly.
    pub async fn teardown_owned_transports_for_shutdown(&self) -> usize {
        // Ensure background dead-harness and stale-presence writers are fenced and joined even
        // when callers invoke transport teardown directly without begin_command_worker_shutdown.
        self.freeze_background_presence_writers_for_shutdown().await;

        // Quiesce and JOIN delivery loops before closing adapters. Closing an ACP/app-server
        // channel first wakes the still-running loop with a synthetic contract error and turns a
        // planned restart into a false DLQ row. The boot recovery boundary owns any attempt left
        // `injecting` and records the intentionally conservative `delivery_outcome_unknown` state.
        if let Some(wiring) = &self.loop_wiring {
            let quiesced = wiring.quiesce_delivery_loops_for_shutdown().await;
            tracing::info!(
                quiesced,
                "daemon shutdown quiesced delivery loops before adapter teardown"
            );
        }

        // Cancel any active startup-revive attempts and join retained owed-notice wakes before
        // freezing the shutdown snapshot so unfinished candidates stay clean.
        self.shutdown_startup_revive_coordinator().await;

        // Snapshot live daemon-owned runtimes strictly BEFORE mark_transport_offline /
        // AgentRuntimes::stop clears active=1. If durable capture fails, still clean up OS child
        // processes, but preserve `active=1` as the recovery witness for the next boot.
        let snapshot_persisted = match self.capture_startup_revive_for_shutdown().await {
            Ok(captured) => {
                tracing::info!(
                    target: "nexus::revive",
                    captured,
                    "daemon shutdown captured startup-revive snapshot before teardown"
                );
                true
            }
            Err(error) => {
                tracing::warn!(
                    target: "nexus::revive",
                    error = %error,
                    "daemon shutdown failed to capture startup-revive snapshot; preserving active=1 witness"
                );
                false
            }
        };

        let rows = match Sessions::new(&self.store).list_all().await {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "daemon shutdown transport sweep could not list sessions"
                );
                return 0;
            }
        };

        let agent_rows: Vec<SessionRow> = rows
            .into_iter()
            .filter(|row| row.is_agent() && row.transport.is_some())
            .collect();
        futures::future::join_all(
            agent_rows
                .iter()
                .map(|row| self.detach_harness_row_for_shutdown(row)),
        )
        .await;

        let mut torn_down = 0;
        for row in agent_rows {
            let _lease = self.acquire_revive_gate(&row).await;
            // Shutdown's repeated metadata retirement advances binding epochs even for an
            // already-absent owner. Carry only its existing exact cleanup receipt; do not
            // manufacture absence for an untracked or uncertain native owner.
            let absence = self.confirmed_native_absence_revision(&row).await;
            if let Some(w) = &self.loop_wiring {
                w.teardown_session_transports(&row.session_id);
            }
            if snapshot_persisted {
                if let Err(error) = self.presence.mark_transport_offline(&row.session_id).await {
                    tracing::warn!(
                        session = %row.session_id,
                        name = %row.display_name(),
                        error = %error,
                        "daemon shutdown transport sweep could not mark session offline"
                    );
                }
            }
            if let Err(error) = self.archive_native_session_for_stop(&row.session_id).await {
                tracing::warn!(
                    session = %row.session_id,
                    name = %row.display_name(),
                    error = %error,
                    "daemon shutdown transport sweep could not archive native state"
                );
            }
            if snapshot_persisted {
                if let Err(error) = AgentRuntimes::new(&self.store)
                    .stop(&row.session_id.0)
                    .await
                {
                    tracing::warn!(
                        session = %row.session_id,
                        name = %row.display_name(),
                        error = %error,
                        "daemon shutdown transport sweep could not stop runtime row"
                    );
                }
            }
            if let Some(revision) = absence {
                self.carry_native_absence_after_retirement(&row, revision)
                    .await;
            }
            torn_down += 1;
        }
        if let Some(pty) = &self.pty {
            torn_down += pty.kill_remaining_codex_for_shutdown().await;
        }
        torn_down
    }

    /// EVICT — remove the agent from EVERY thread it's a member of. The session itself (and its
    /// process/record) is untouched; it just leaves all rooms. `thread_members` stores stable
    /// `agent_id` when known and keeps the name as the compatibility fallback.
    pub async fn evict_agent(
        &self,
        agent_id: Option<&AgentId>,
        name: &str,
        _project: &str,
    ) -> Result<String, nexus_contracts::ContractError> {
        let agents = Agents::new(&self.store);
        let (resolved_name, resolved_agent_id, legacy_name) = if let Some(agent_id) = agent_id {
            let agent = agents
                .find_by_id(&agent_id.0)
                .await
                .map_err(|error| error.to_contract_error())?
                .ok_or_else(|| {
                    NexusError::NotFound(format!("agent id {}", agent_id.0)).to_contract_error()
                })?;
            (agent.display_name(), Some(agent.agent_id), None)
        } else {
            let exact = if name.starts_with("a_") {
                agents
                    .find_by_id(name)
                    .await
                    .map_err(|error| error.to_contract_error())?
            } else {
                None
            };
            let agent = match exact {
                Some(agent) => Some(agent),
                None => {
                    let mut matches = agents
                        .find_all_by_name(name)
                        .await
                        .map_err(|error| error.to_contract_error())?;
                    match matches.len() {
                        0 => None,
                        1 => Some(matches.remove(0)),
                        count => {
                            return Err(NexusError::Ambiguous(format!(
                                "agent name {name:?} matches {count} identities; address it by stable agent id"
                            ))
                            .to_contract_error())
                        }
                    }
                }
            };
            match agent {
                Some(agent) => (agent.display_name(), Some(agent.agent_id), None),
                None => {
                    let session = Sessions::new(&self.store)
                        .find_unique_by_name_any_project(name)
                        .await
                        .map_err(|error| error.to_contract_error())?
                        .ok_or_else(|| NexusError::NotFound(name.into()).to_contract_error())?;
                    let display_name = session.display_name();
                    (display_name.clone(), session.agent_id, Some(display_name))
                }
            }
        };
        nexus_store::repos::Threads::new(&self.store)
            .remove_member_all_ref(legacy_name.as_deref(), resolved_agent_id.as_deref())
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(resolved_name)
    }

    /// Resolve the exact session row targeted by an admin request carrying optional stable identity.
    ///
    /// Id-capable callers select the active runtime row for that `agent_id`, falling back to the
    /// newest compatibility row. Project is descriptive metadata and cannot redirect an immutable
    /// id or select between fossil aliases; a name-only request must resolve globally and uniquely.
    pub(crate) async fn resolve_session_for_agent_request(
        &self,
        _caller_project: &str,
        agent_id: Option<&AgentId>,
        name: &str,
    ) -> Result<Option<SessionRow>, ContractError> {
        let sessions = Sessions::new(&self.store);
        let Some(agent_id) = agent_id else {
            return sessions
                .find_unique_by_name_any_project(name)
                .await
                .map_err(|e| e.to_contract_error());
        };

        let row = match sessions
            .active_runtime_session_for_agent(&agent_id.0)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            Some(row) => Some(row),
            None => sessions
                .find_by_agent_id(&agent_id.0)
                .await
                .map_err(|e| e.to_contract_error())?,
        };
        Ok(row)
    }

    /// Persist the explicit request id onto a selected session row after authorization succeeds.
    pub(crate) async fn stamp_selected_session_agent_id(
        &self,
        row: &mut SessionRow,
        agent_id: Option<&AgentId>,
    ) -> Result<(), ContractError> {
        let Some(agent_id) = agent_id else {
            return Ok(());
        };
        if row.agent_id.as_deref() != Some(agent_id.0.as_str()) {
            let sessions = Sessions::new(&self.store);
            sessions
                .set_agent_id(&row.session_id, &agent_id.0)
                .await
                .map_err(|e| e.to_contract_error())?;
            row.agent_id = Some(agent_id.0.clone());
        }
        Ok(())
    }

    /// Return the stable identity tied to an already-selected session row.
    ///
    /// Remove/delete cascades must prefer `sessions.agent_id`; legacy rows can still recover the id
    /// from their exact runtime row, then finally from one globally unique durable identity with the
    /// same current display name.
    pub(crate) async fn agent_id_for_selected_session(
        &self,
        row: &SessionRow,
    ) -> Result<Option<String>, ContractError> {
        if let Some(agent_id) = row.agent_id.as_ref() {
            return Ok(Some(agent_id.clone()));
        }
        if let Some(runtime) = AgentRuntimes::new(&self.store)
            .find_by_runtime_id(&row.session_id.0)
            .await
            .map_err(|e| e.to_contract_error())?
        {
            return Ok(Some(runtime.agent_id));
        }
        let Some(name) = row.name.as_deref() else {
            return Ok(None);
        };
        match Agents::new(&self.store)
            .resolve_ref(
                &row.project,
                &nexus_store::repos::AgentRef::Name(name.to_string()),
                true,
            )
            .await
        {
            Ok(agent) => Ok(Some(agent.agent_id)),
            Err(NexusError::NotFound(_)) => Ok(None),
            Err(error) => Err(error.to_contract_error()),
        }
    }

    /// REMOVE — detach a session from live delivery while retaining its store rows and inbox.
    ///
    /// This is the app-level implementation for `admin.remove`. It must not route through
    /// [`AgentTurnExecutionPort::remove`], because the live daemon's routing executor deliberately
    /// stubs `remove` as an app-level operation. Id-capable callers select the target by stable
    /// identity before any teardown, so stale names and name reuse cannot retarget the operation.
    /// `kill=true` additionally terminates the harness via the transport-specific teardown path.
    pub async fn remove_agent(
        &self,
        caller: &Caller,
        agent_id: Option<&AgentId>,
        name: &str,
        kill: bool,
    ) -> Result<nexus_contracts::RemoveResponse, nexus_contracts::ContractError> {
        let project = &caller.project;

        let row = self
            .resolve_session_for_agent_request(project, agent_id, name)
            .await?;
        let Some(row) = row else {
            return Ok(nexus_contracts::RemoveResponse {
                name: Some(name.to_string()),
                status: "not_found".to_string(),
            });
        };
        self.remove_selected_agent(caller, row, agent_id, kill, false)
            .await
    }

    /// STOP (`harness.stop`) — operator stop of one exact session. Same operator-stop record,
    /// teardown, offline marking and native-session archive as `admin.remove --kill`, but keeps
    /// access grants and announces a `stopped` lifecycle instead of `AgentRemoved`.
    pub async fn stop_agent_session(
        &self,
        caller: &Caller,
        session: &SessionId,
    ) -> Result<nexus_contracts::RemoveResponse, nexus_contracts::ContractError> {
        let row = Sessions::new(&self.store)
            .find_by_session_id(session)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!("stop target session {session}")).to_contract_error()
            })?;
        if !row.is_agent() {
            return Err(NexusError::Invalid(format!(
                "cannot stop {session}: target is not an agent runtime"
            ))
            .to_contract_error());
        }
        self.cancel_pre_send_hooks_for_session(
            &row.session_id.0,
            row.agent_id.as_deref(),
            row.name.as_deref(),
        );
        let stop_started = std::time::Instant::now();
        let stop_agent = row.display_name();
        let stop_harness = row.agent.as_deref().unwrap_or("unknown").to_string();
        let stop_mode = if row.transport.as_deref() == Some("pty") {
            "headed"
        } else {
            "headless"
        };
        let stop_trace_id = nexus_common::new_trace_id();
        tracing::info!(
            target: "nexus::launch",
            event = "agent.stop.start",
            trace_id = %stop_trace_id,
            agent = %stop_agent,
            session_id = %session,
            harness = %stop_harness,
            mode = stop_mode,
            "starting agent stop"
        );
        match self.remove_selected_agent(caller, row, None, true, true).await {
            Ok(resp) => {
                tracing::info!(
                    target: "nexus::launch",
                    event = "agent.stop.ok",
                    outcome = "ok",
                    trace_id = %stop_trace_id,
                    agent = %stop_agent,
                    session_id = %session,
                    harness = %stop_harness,
                    mode = stop_mode,
                    duration_ms = stop_started.elapsed().as_millis() as u64,
                    "agent stopped"
                );
                Ok(resp)
            }
            Err(err) => {
                tracing::error!(
                    target: "nexus::launch",
                    event = "agent.stop.fail",
                    outcome = "fail",
                    trace_id = %stop_trace_id,
                    agent = %stop_agent,
                    session_id = %session,
                    harness = %stop_harness,
                    mode = stop_mode,
                    duration_ms = stop_started.elapsed().as_millis() as u64,
                    error = %err.message,
                    error_code = %err.code,
                    "agent stop failed"
                );
                Err(err)
            }
        }
    }

    async fn remove_selected_agent(
        &self,
        caller: &Caller,
        mut row: SessionRow,
        agent_id: Option<&AgentId>,
        kill: bool,
        stop_only: bool,
    ) -> Result<nexus_contracts::RemoveResponse, nexus_contracts::ContractError> {
        // T-1296: stop is operator authority (a privileged agent may stop any session, protected
        // ones included); agent removal stays with the human operator.
        if !stop_only {
            self.refuse_agent_caller_for_removal(caller, "agent remove")
                .await?;
        }
        let authorized = if stop_only {
            self.caller_has_operator_authority(caller).await?
        } else {
            self.caller_is_human_admin(caller).await?
        };
        if protected_remove_target(&row) && !authorized {
            return Err(NexusError::Unauthorized.to_contract_error());
        }
        self.stamp_selected_session_agent_id(&mut row, agent_id)
            .await?;
        let purge_agent_id = self.agent_id_for_selected_session(&row).await?;
        self.clear_launch_state(
            &row.session_id,
            purge_agent_id.as_deref(),
            row.name.as_deref(),
        );
        let lease = self
            .runtime_revive_gate
            .acquire_for_runtime(purge_agent_id.as_deref(), &row.session_id)
            .await;
        // T-254: if a newer active runtime already replaced this session for the same agent,
        // scope the operator-stop tombstone strictly to this older runtime_id so stopping it
        // cannot mark the newer live session operator-stopped / offline.
        let replaced_by_newer_runtime = match purge_agent_id.as_deref() {
            Some(aid) => self
                .is_runtime_replaced(aid, &row.session_id.0)
                .await
                .map_err(|e| e.to_contract_error())?,
            None => false,
        };
        let operator_stop_agent_id = if replaced_by_newer_runtime {
            None
        } else {
            purge_agent_id.as_deref()
        };
        self.record_operator_stop_under_lease(
            Some(&lease),
            &row.session_id.0,
            operator_stop_agent_id,
        )
        .await?;
        self.record_termination_mark_before_signal(
            &row.session_id,
            operator_stop_agent_id,
            nexus_store::repos::daemon_state::TerminationReason::Stop,
            None,
        )
        .await;

        if kill {
            if self.teardown_harness_row(&row).await == HarnessTeardownOutcome::Unconfirmed {
                return Err(ContractError {
                    code: nexus_contracts::codes::CONFLICT,
                    message: "native teardown was not confirmed; agent removal was not applied"
                        .into(),
                });
            }
        } else {
            self.revoke_mcp_hub_tokens_for_session(&row.session_id)
                .await;
            if let Some(agent) = &self.agent_concrete {
                agent.detach_session(&row.session_id, false).await;
            }
        }
        if let Some(w) = &self.loop_wiring {
            if let Err(reason) = w
                .teardown_session_transports_graceful(
                    &row.session_id,
                    std::time::Duration::from_secs(5),
                )
                .await
            {
                tracing::warn!(
                    session = %row.session_id,
                    reason = %reason,
                    "native forwarder did not stop cleanly at pass boundary"
                );
            }
        }
        self.presence
            .mark_transport_offline(&row.session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        if stop_only && !replaced_by_newer_runtime {
            if let Some(aid) = purge_agent_id.as_deref() {
                if let Err(error) = nexus_store::repos::DeliveryObligations::new(&self.store)
                    .expire_pending_for_stopped_agent(aid, Some(&row.session_id.0))
                    .await
                {
                    tracing::warn!(
                        target: "nexus::lifecycle",
                        session = %row.session_id,
                        agent_id = aid,
                        %error,
                        "failed to expire pending inbox rows on stop"
                    );
                }
            }
        }
        // T-1333 Seam 2: auto-detach neutral session binding on session stop/exit.
        if let Err(error) = nexus_store::repos::SessionBindings::new(&self.store)
            .detach_by_session(&row.session_id.0, now())
            .await
        {
            tracing::warn!(
                target: "nexus::lifecycle",
                session = %row.session_id,
                %error,
                "failed to auto-detach session_binding on teardown"
            );
        }
        if !stop_only {
            AgentAccessGrants::new(&self.store)
                .purge_actor(&row.project, row.name.as_deref(), purge_agent_id.as_deref())
                .await
                .map_err(|e| e.to_contract_error())?;
        }
        self.archive_native_session_for_stop(&row.session_id)
            .await?;
        if stop_only {
            if let Some(name) = row.name.as_deref() {
                self.append_agent_lifecycle_best_effort(
                    name,
                    &row.session_id,
                    "stopped",
                    "harness.stop",
                )
                .await;
            }
            return Ok(nexus_contracts::RemoveResponse {
                name: row.name,
                status: "stopped".to_string(),
            });
        }
        if let Some(name) = row.name.as_deref() {
            self.append_agent_lifecycle_best_effort(
                name,
                &row.session_id,
                "removed",
                "admin.remove",
            )
            .await;
        }
        self.ws
            .emit(WsEvent::AgentRemoved {
                session_id: row.session_id.clone(),
                name: row.name.clone(),
            })
            .await;

        Ok(nexus_contracts::RemoveResponse {
            name: row.name,
            status: "removed".to_string(),
        })
    }

    /// DELETE — purge the agent entirely: kill its process (if live), then erase its session row,
    /// thread memberships, in_flight rows, and messages from the daemon store. Id-capable callers
    /// purge the exact resolved row/session instead of re-resolving by name. (The gateway separately
    /// purges the web console's own Turso conversation/messages/logs.)
    /// T-1296 exclusion: agent delete and remove are reserved to the human operator. A non-human
    /// caller with an agent identity is refused whatever its tier, including a privileged
    /// (admin-tier) agent. A human admin keeps it even when its session carries a durable id.
    async fn refuse_agent_caller_for_removal(
        &self,
        caller: &Caller,
        action: &str,
    ) -> Result<(), ContractError> {
        if (caller.agent_id.is_some() || self.caller_is_admin_agent(caller).await?)
            && !self.caller_is_human_admin(caller).await?
        {
            return Err(ContractError {
                code: nexus_contracts::codes::UNAUTHORIZED,
                message: format!("{action} is reserved to the human operator"),
            });
        }
        Ok(())
    }

    pub async fn delete_agent(
        &self,
        caller: &Caller,
        agent_id: Option<&AgentId>,
        name: &str,
    ) -> Result<nexus_contracts::RemoveResponse, nexus_contracts::ContractError> {
        self.refuse_agent_caller_for_removal(caller, "agent delete")
            .await?;
        let project = &caller.project;
        let preview = self
            .resolve_session_for_agent_request(project, agent_id, name)
            .await?;
        if matches!(preview.as_ref(), Some(r) if protected_remove_target(r))
            && !self.caller_is_human_admin(caller).await?
        {
            return Err(NexusError::Unauthorized.to_contract_error());
        }
        // Strict global lock order: LifecycleGate BEFORE lock_presence_transition().
        let lease = self
            .acquire_delete_lease(agent_id, preview.as_ref())
            .await?;
        let transition = Arc::new(self.store.lock_presence_transition().await);
        let row = self
            .resolve_session_for_agent_request(project, agent_id, name)
            .await?;

        if matches!(row.as_ref(), Some(r) if protected_remove_target(r))
            && !self.caller_is_human_admin(caller).await?
        {
            return Err(NexusError::Unauthorized.to_contract_error());
        }

        // Refuse a failed managed-native stop. Already-untracked/offline metadata remains
        // deletable, without treating that absence as proof of an external process's exit.
        if let Some(mut r) = row {
            self.stamp_selected_session_agent_id(&mut r, agent_id)
                .await?;
            self.validate_purge_selection(&r).await?;
            let target_agent_id = self.agent_id_for_selected_session(&r).await?;
            self.record_operator_stop_under_lease(
                lease.as_ref(),
                &r.session_id.0,
                target_agent_id.as_deref(),
            )
            .await?;
            self.record_termination_mark_before_signal(
                &r.session_id,
                target_agent_id.as_deref(),
                nexus_store::repos::daemon_state::TerminationReason::Stop,
                None,
            )
            .await;
            if self.teardown_harness_row(&r).await == HarnessTeardownOutcome::Unconfirmed {
                return Err(ContractError {
                    code: nexus_contracts::codes::CONFLICT,
                    message: "native teardown was not confirmed; agent deletion was not applied"
                        .into(),
                });
            }
            self.release_native_session_bindings(&r.session_id).await?;
            // The only expected Session change from release is the native key being cleared.
            // Compare the retained selection; do not adopt a replacement returned by a reread.
            r.harness_session_id = None;
            self.validate_purge_selection(&r).await?;
            if let Some(target_agent_id) = &target_agent_id {
                NativeThreadBindings::new(&self.store)
                    .delete_for_agent(target_agent_id)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            }
            if let Some(name) = r.name.as_deref() {
                self.append_agent_lifecycle_best_effort(
                    name,
                    &r.session_id,
                    "deleted",
                    "admin.delete",
                )
                .await;
            }
            let volatile_unsettled = Inbox::new(&self.store)
                .unsettled_for_purge(&r.session_id, target_agent_id.as_deref())
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(
                        target: "nexus::delivery",
                        session = %r.session_id,
                        %error,
                        "failed to snapshot volatile in_flight rows before agent purge"
                    );
                    Vec::new()
                });
            let outcome = self
                .presence
                .purge_selected(r.clone(), target_agent_id.clone(), transition)
                .await
                .map_err(|error| error.into_nexus_error().to_contract_error())?;
            let durable_settled = match outcome {
                crate::daemon::services::presence::PresencePurgeOutcome::Managed(
                    nexus_store::repos::sessions::SelectedIdentityPurge::SelectionChanged,
                ) => {
                    return Err(NexusError::Invalid(
                        "purge selection changed; earlier native release effects may remain".into(),
                    )
                    .to_contract_error());
                }
                crate::daemon::services::presence::PresencePurgeOutcome::Managed(
                    nexus_store::repos::sessions::SelectedIdentityPurge::Purged(receipt),
                ) => receipt.settled_obligations().to_vec(),
                crate::daemon::services::presence::PresencePurgeOutcome::Legacy(settled) => settled,
            };
            // Combine durable obligations settled inside the purge commit with any volatile
            // in_flight rows that existed only in transport storage (deduped by message+recipient).
            let mut to_project = durable_settled;
            let mut seen: HashSet<(String, String)> = to_project
                .iter()
                .map(|ob| (ob.message_id.clone(), ob.recipient_agent_id.clone()))
                .collect();
            for ob in volatile_unsettled {
                if seen.insert((ob.message_id.clone(), ob.recipient_agent_id.clone())) {
                    to_project.push(ob);
                }
            }
            if !to_project.is_empty() {
                let settled_message_ids: Vec<nexus_contracts::MessageId> = to_project
                    .iter()
                    .map(|ob| nexus_contracts::MessageId(ob.message_id.clone()))
                    .collect();
                self.notify_local_senders_for_settled_messages(
                    &r.session_id,
                    &settled_message_ids,
                    nexus_store::repos::RECIPIENT_PURGED_ERROR_CODE,
                    nexus_store::repos::RECIPIENT_PURGED_ERROR_REASON,
                )
                .await;
                self.project_purged_recipient_settlements(&to_project, "agent_purge")
                    .await;
            }
            let _ = nexus_common::remove_launch_config_snapshot(
                std::path::Path::new(&self.nexus_home),
                &r.session_id,
            );
            // The managed purge task projects its committed receipt before transport cleanup.
            // The standalone legacy route has no exact receipt: never project a name prelookup.
            return Ok(nexus_contracts::RemoveResponse {
                name: r.name,
                status: "deleted".into(),
            });
        }
        // Nothing matched: report it like `admin.remove` does instead of claiming a purge.
        Ok(nexus_contracts::RemoveResponse {
            name: Some(name.to_string()),
            status: "not_found".into(),
        })
    }

    async fn validate_purge_selection(&self, selected: &SessionRow) -> Result<(), ContractError> {
        let current = Sessions::new(&self.store)
            .find_by_session_id(&selected.session_id)
            .await
            .map_err(|error| error.to_contract_error())?;
        if current.as_ref() != Some(selected) {
            return Err(NexusError::Invalid(
                "purge selection changed during required stamp/native release; earlier effects may remain".into()
            ).to_contract_error());
        }
        Ok(())
    }

    /// Kill the named agent's live harness (tmux/PTY) via the [`PtySupervisor`], best-effort. Resolves
    /// `name`→one globally unique compatibility session; project is display metadata and cannot
    /// select between duplicate names. No-op (returns `false`) when there's no supervisor, no live
    /// harness, or the fossil name is ambiguous. This is the
    /// `--kill` half of `admin.remove`: the Admin port tears down the loop, but the harness PROCESS is
    /// the supervisor's to terminate.
    pub async fn kill_harness(&self, name: &str, _project: &str) -> bool {
        use nexus_store::repos::Sessions;
        let Some(pty) = &self.pty else {
            return false;
        };
        let sessions = Sessions::new(&self.store);
        let row = sessions
            .find_unique_by_name_any_project(name)
            .await
            .ok()
            .flatten();
        match row {
            Some(r) => pty.kill(&r.session_id),
            None => false,
        }
    }

    /// Kill a specific PTY/tmux runtime by its already-resolved session row.
    ///
    /// `admin.remove` has already resolved the target name in the caller's project. Teardown must
    /// keep using that exact row; re-resolving by name can drift when stale or cross-project rows
    /// exist and kill the wrong harness.
    pub(crate) async fn kill_harness_row(&self, row: &SessionRow) -> bool {
        let Some(pty) = &self.pty else {
            return false;
        };
        pty.kill_and_wait(&row.session_id).await
    }

    #[doc(hidden)]
    pub fn codex_thread_persistence_callback(&self) -> nexus_harness_codex::ThreadDiscovered {
        let store = self.store.clone();
        Arc::new(move |session, thread_id| {
            let store = store.clone();
            Box::pin(async move {
                persist_codex_thread_binding_with_retry(store, session, thread_id).await;
            })
        })
    }

    pub(crate) async fn codex_resume_owner(
        &self,
        thread_id: &str,
    ) -> Result<Option<SessionRow>, NexusError> {
        let sessions = Sessions::new(&self.store);
        let mut owners = sessions
            .find_by_harness_session_id_any_project(thread_id)
            .await?;
        let sidecar_rows = nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
            .find_by_thread_id(thread_id)
            .await?;
        for state in sidecar_rows {
            if owners
                .iter()
                .any(|owner| owner.session_id == state.runtime_id)
            {
                continue;
            }
            if let Some(owner) = sessions.find_by_session_id(&state.runtime_id).await? {
                owners.push(owner);
            }
        }
        owners.sort_by_key(|owner| owner.created_at);
        Ok(owners.into_iter().next())
    }

    pub(crate) async fn resolve_codex_resume_identity(
        &self,
        thread_id: &str,
        req: &SpawnRequest,
        default_project: &str,
    ) -> Result<Option<CodexResumeIdentity>, ContractError> {
        let Some(binding) = NativeThreadBindings::new(&self.store)
            .find("codex", thread_id)
            .await
            .map_err(|e| e.to_contract_error())?
        else {
            return Ok(None);
        };
        let agent = Agents::new(&self.store)
            .find_by_id(&binding.agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| {
                NexusError::NotFound(format!(
                    "native codex thread owner agent {}",
                    binding.agent_id
                ))
                .to_contract_error()
            })?;
        if agent.disabled_at.is_some() {
            return Err(NexusError::Unauthorized.to_contract_error());
        }
        if !codex_resume_agent_owner_matches(req, default_project, &agent) {
            return Err(codex_thread_taken_error(
                thread_id,
                agent
                    .require_name("codex resume owner")
                    .map_err(|e| e.to_contract_error())?,
                &agent.agent_id,
            ));
        }
        let name = agent
            .require_name("codex resume identity")
            .map_err(|e| e.to_contract_error())?
            .to_string();
        Ok(Some(CodexResumeIdentity {
            identity: LaunchIdentity {
                agent_id: agent.agent_id,
                name: Some(name),
                project: agent.project,
                created_new_agent: false,
            },
            binding,
        }))
    }

    pub(crate) async fn codex_resume_session_row(
        &self,
        resume: &CodexResumeIdentity,
    ) -> Result<Option<SessionRow>, ContractError> {
        let sessions = Sessions::new(&self.store);
        if let Some(runtime_id) = resume.binding.last_runtime_id.as_deref() {
            let session_id = SessionId(runtime_id.to_string());
            if let Some(row) = sessions
                .find_by_session_id(&session_id)
                .await
                .map_err(|e| e.to_contract_error())?
            {
                if row.agent_id.as_deref() == Some(resume.identity.agent_id.as_str()) {
                    return Ok(Some(row));
                }
            }
        }
        sessions
            .find_by_agent_id(&resume.identity.agent_id)
            .await
            .map_err(|e| e.to_contract_error())
    }

    pub(crate) async fn release_native_session_bindings(
        &self,
        session_id: &SessionId,
    ) -> Result<(), ContractError> {
        self.archive_native_session_state(session_id, "release")
            .await;
        Sessions::new(&self.store)
            .clear_harness_session_id(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        let native_bindings = NativeThreadBindings::new(&self.store);
        for harness in ["claude", "codex", "opencode", "hermes", "agy"] {
            native_bindings
                .mark_released_for_runtime(harness, &session_id.0)
                .await
                .map_err(|e| e.to_contract_error())?;
        }
        nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&self.store)
            .delete(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo::new(&self.store)
            .delete(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        nexus_harness_codex::storage::CodexRuntimeStateRepo::new(&self.store)
            .delete(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        OpenCodeRuntimeStateRepo::new(&self.store)
            .delete(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        HermesRuntimeStateRepo::new(&self.store)
            .delete(session_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        Ok(())
    }

    /// Final-flush native transcripts when a runtime is stopped while retaining the native
    /// session identifiers and sidecar records required to revive it under the same identity.
    pub(crate) async fn archive_native_session_for_stop(
        &self,
        session_id: &SessionId,
    ) -> Result<(), ContractError> {
        self.archive_native_session_state(session_id, "stop").await;
        Ok(())
    }

    async fn archive_native_session_state(&self, session_id: &SessionId, event: &str) {
        if self.store.has_split_authority() {
            return;
        }
        if let Err(error) =
            archive_claude_once(self.store.clone(), session_id, Some(event.to_string())).await
        {
            tracing::warn!(
                target: "nexus::transcript_archive",
                session = %session_id,
                error = %error,
                event,
                "failed to final-flush Claude transcript during native lifecycle transition"
            );
        }
        if let Err(error) =
            archive_codex_once(self.store.clone(), session_id, Some(event.to_string())).await
        {
            tracing::warn!(
                target: "nexus::transcript_archive",
                session = %session_id,
                error = %error,
                event,
                "failed to final-flush Codex rollout during native lifecycle transition"
            );
        }
        if let Err(error) =
            archive_antigravity_once(self.store.clone(), session_id, Some(event.to_string())).await
        {
            tracing::warn!(
                target: "nexus::transcript_archive",
                session = %session_id,
                error = %error,
                event,
                "failed to final-flush Antigravity transcript during native lifecycle transition"
            );
        }
    }

    pub(crate) async fn opencode_native_owner(
        &self,
        opencode_session_id: &str,
    ) -> Result<Option<SessionRow>, NexusError> {
        if let Some(owner) = self
            .native_thread_binding_owner_row("opencode", opencode_session_id)
            .await?
        {
            return Ok(Some(owner));
        }
        let Some(state) = OpenCodeRuntimeStateRepo::new(&self.store)
            .find_by_opencode_session_id(opencode_session_id)
            .await?
        else {
            return Ok(None);
        };
        Sessions::new(&self.store)
            .find_by_session_id(&state.runtime_id)
            .await
    }

    pub(crate) async fn native_thread_binding_owner_row(
        &self,
        harness: &str,
        native_thread_id: &str,
    ) -> Result<Option<SessionRow>, NexusError> {
        let Some(binding) = NativeThreadBindings::new(&self.store)
            .find(harness, native_thread_id)
            .await?
        else {
            return Ok(None);
        };
        let sessions = Sessions::new(&self.store);
        if let Some(runtime_id) = binding.last_runtime_id.as_deref() {
            if let Some(row) = sessions
                .find_by_session_id(&SessionId(runtime_id.to_string()))
                .await?
            {
                if row.agent_id.as_deref() == Some(binding.agent_id.as_str()) {
                    return Ok(Some(row));
                }
            }
        }
        sessions.find_by_agent_id(&binding.agent_id).await
    }

    pub(crate) async fn resolve_session_by_name(
        &self,
        name: &str,
        _project: &str,
    ) -> Result<SessionRow, nexus_contracts::ContractError> {
        Sessions::new(&self.store)
            .find_unique_by_name_any_project(name)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| nexus_contracts::ContractError {
                code: nexus_contracts::codes::NOT_FOUND,
                message: format!("no agent named {name}"),
            })
    }
}
