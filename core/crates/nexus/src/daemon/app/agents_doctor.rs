//! `nexus agents doctor` (T-1864): compares stored registry state against observed process,
//! mux-host build ownership, ACP adapter liveness, turn state, prompt readiness, and pending
//! deliveries for every registered agent.

use serde::{Deserialize, Serialize};

use super::*;
use nexus_contracts::{InputHealth, PromptReadiness};

/// Request payload for daemon IPC `"agent.doctor"`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentsDoctorRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub include_stopped: bool,
}

/// Per-agent truth comparison returned by `nexus agents doctor`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentDoctorEntry {
    pub agent_id: String,
    pub name: String,
    pub session_id: String,
    pub harness: String,
    pub transport: String,
    pub registry_active: bool,
    pub registry_presence: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registry_session_presence: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registry_os_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_pid_alive: Option<bool>,
    pub backend_bound: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_owner_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_host_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_child_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_host_exe: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_host_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mux_build_matches_daemon: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acp_live: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acp_phase: Option<String>,
    pub active_turn: bool,
    pub input_health: String,
    pub prompt_readiness: String,
    pub prompt_ready: bool,
    #[serde(default)]
    pub quota_exhausted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_reset_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_account_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_holder: Option<crate::daemon::external_holder::ExternalHolderInfo>,
    pub pending_deliveries: u64,
    pub injecting_deliveries: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_pending_age_ms: Option<i64>,
    #[serde(default)]
    pub queued_commands: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_queued_command_age_ms: Option<i64>,
    #[serde(default)]
    pub orphaned_initial_prompts: u64,
    pub delivery_stalled: bool,
    pub discrepancies: Vec<String>,
    pub healthy: bool,
}

impl AgentDoctorEntry {
    // Only these codes cross the roster/live boundary. Doctor diagnostics may
    // contain command lines, account names, paths and arbitrary terminal text.
    fn public_health(&self) -> serde_json::Value {
        let mut reasons = Vec::new();
        for detail in &self.discrepancies {
            let code = match detail.split(':').next().unwrap_or_default() {
                "delivery_stalled" | "orphaned_initial_prompts" | "stale_queued_commands" => "delivery_stalled",
                "quota_exhausted" => "quota_exhausted",
                "active_with_dead_os_pid" => "process_dead",
                "active_with_dead_backend" => "backend_unavailable",
                "active_with_unbound_backend" | "unadopted_live_mux_owner" => "backend_unavailable",
                "input_unresponsive" => "input_unresponsive",
                "prompt_not_ready" => "prompt_not_ready",
                "mux_host_build_mismatch" => continue,
                key if key.starts_with("conversation_held_by_pid_") => "external_holder",
                _ => "inconsistent_state",
            };
            if !reasons.contains(&code) {
                reasons.push(code);
            }
        }
        let mut health = serde_json::json!({
            "state": if reasons.is_empty() { "healthy" } else { "unhealthy" },
            "reasons": reasons,
        });
        if reasons.contains(&"delivery_stalled") {
            let count = self.pending_deliveries.saturating_add(self.injecting_deliveries);
            if count > 0 {
                health["pendingDeliveries"] = count.into();
            }
        }
        if self.mux_build_matches_daemon == Some(false) {
            health["previousBuild"] = true.into();
        }
        health
    }
}

/// Top-level response for `nexus agents doctor`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentsDoctorResponse {
    pub checked_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_exe: Option<String>,
    pub daemon_version: String,
    pub healthy: bool,
    pub total_agents: usize,
    pub unhealthy_agents: usize,
    pub agents: Vec<AgentDoctorEntry>,
}

fn current_daemon_exe() -> Option<String> {
    std::env::current_exe()
        .ok()
        .map(|p| std::fs::canonicalize(&p).unwrap_or(p))
        .map(|p| p.to_string_lossy().into_owned())
}

fn check_pid_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        if pid == 0 {
            return false;
        }
        let stat_path = format!("/proc/{pid}/stat");
        let Ok(raw) = std::fs::read_to_string(stat_path) else {
            return false;
        };
        let Some(after_comm) = raw.rsplit_once(')').map(|(_, tail)| tail.trim_start()) else {
            return false;
        };
        !matches!(after_comm.as_bytes().first().copied(), Some(b'Z' | b'X'))
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        if pid == 0 {
            return false;
        }
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        nexus_common::process_ids::is_pid_alive(pid)
    }
}

impl AppState {
    /// Inspect every registered agent runtime and compare stored registry state against live
    /// observed process, mux-host build ownership, prompt readiness, and pending deliveries.
    pub async fn agents_doctor(
        &self,
        req: AgentsDoctorRequest,
    ) -> Result<AgentsDoctorResponse, ContractError> {
        self.inspect_agents(req, false).await.map(|(report, _)| report)
    }

    async fn inspect_agents(
        &self,
        req: AgentsDoctorRequest,
        include_held: bool,
    ) -> Result<(AgentsDoctorResponse, Option<i64>), ContractError> {
        let now_ms = now();
        let mut deadline: Option<i64> = None;
        let daemon_exe = current_daemon_exe();
        let daemon_version = env!("CARGO_PKG_VERSION").to_string();
        let sessions = Sessions::new(&self.store)
            .list_all()
            .await
            .map_err(|e| e.to_contract_error())?;
        let runtimes = AgentRuntimes::new(&self.store);
        let active_turns: HashSet<SessionId> =
            self.agent.active_turn_sessions().into_iter().collect();

        let name_filter = req.name.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let mut entries = Vec::new();

        for row in sessions {
            if !row.is_agent() {
                continue;
            }
            let display_name = row.display_name().to_string();
            if let Some(filter) = name_filter {
                if display_name != filter
                    && row.session_id.0 != filter
                    && row.agent_id.as_deref() != Some(filter)
                {
                    continue;
                }
            }
            let sid = &row.session_id;
            let rt = runtimes
                .find_by_runtime_id(&sid.0)
                .await
                .map_err(|e| e.to_contract_error())?;
            let registry_active = rt.as_ref().map(|r| r.active).unwrap_or(false);
            // An external process can block a stopped session from resuming.
            let external_holder = crate::daemon::external_holder::active_for_session(sid)
                .map(|record| record.holder);
            if !req.include_stopped && !registry_active && name_filter.is_none()
                && !(include_held && external_holder.is_some())
            {
                continue;
            }

            let agent_id = row
                .agent_id
                .clone()
                .or_else(|| rt.as_ref().map(|r| r.agent_id.clone()))
                .unwrap_or_default();
            let harness = rt
                .as_ref()
                .map(|r| r.harness.clone())
                .or_else(|| row.agent.clone())
                .unwrap_or_else(|| "unknown".into());
            let transport = row
                .transport
                .clone()
                .or_else(|| rt.as_ref().and_then(|r| r.transport.clone()))
                .unwrap_or_else(|| "unknown".into());
            let registry_presence = rt
                .as_ref()
                .and_then(|r| r.presence.clone())
                .or_else(|| row.presence.clone())
                .unwrap_or_else(|| "offline".into());
            let registry_session_presence = row.presence.clone();
            let registry_os_pid = rt
                .as_ref()
                .and_then(|r| r.os_pid)
                .and_then(|p| u32::try_from(p).ok())
                .filter(|p| *p > 0);
            let observed_pid_alive = registry_os_pid.map(check_pid_alive);

            let mut backend_bound = false;
            let mut mux_owner_state = None;
            let mut mux_host_pid = None;
            let mut mux_child_pid = None;
            let mut mux_host_exe = None;
            let mut mux_host_version = None;
            let mut mux_build_matches_daemon = None;
            let mut acp_live = None;
            let mut acp_phase = None;

            if transport == "acp" {
                if let Some(agent) = &self.agent_concrete {
                    let live = agent.is_live(sid);
                    backend_bound = live || agent.has_session(sid);
                    acp_live = Some(live);
                    acp_phase = agent.session_phase(sid).map(|p| format!("{p:?}"));
                }
            } else if let Some(supervisor) = &self.pty {
                backend_bound = supervisor.transport().is_bound(sid);
                if transport == "pty" {
                    match supervisor.probe_mux_owner(sid).await {
                        nexus_mux::MuxOwnerProbe::LiveVerified { manifest, hello } => {
                            let resolved = manifest.resolved_host_exe();
                            mux_build_matches_daemon = daemon_exe
                                .as_deref()
                                .zip(resolved.as_deref())
                                .map(|(d, m)| d == m);
                            mux_owner_state = Some("live_verified".into());
                            mux_host_pid = Some(manifest.pid);
                            mux_child_pid = hello.child_pid.or(manifest.child_pid);
                            mux_host_exe = resolved;
                            mux_host_version = manifest.host_version.clone();
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnresponsive { manifest, .. } => {
                            let resolved = manifest.resolved_host_exe();
                            mux_build_matches_daemon = daemon_exe
                                .as_deref()
                                .zip(resolved.as_deref())
                                .map(|(d, m)| d == m);
                            mux_owner_state = Some("live_unresponsive".into());
                            mux_host_pid = Some(manifest.pid);
                            mux_child_pid = manifest.child_pid;
                            mux_host_exe = resolved;
                            mux_host_version = manifest.host_version.clone();
                        }
                        nexus_mux::MuxOwnerProbe::LiveUnverified { manifest, .. } => {
                            mux_owner_state = Some("live_unverified".into());
                            if let Some(m) = manifest {
                                mux_host_pid = Some(m.pid);
                                mux_child_pid = m.child_pid;
                                mux_host_exe = m.resolved_host_exe();
                                mux_host_version = m.host_version.clone();
                            }
                        }
                        nexus_mux::MuxOwnerProbe::NoOwner { .. } => {
                            mux_owner_state = Some("no_owner".into());
                        }
                    }
                }
            }

            let turn_obs = self.agent.observe_turn(sid);
            let native_turn_open = turn_obs.state == nexus_contracts::TurnState::NativeOpen;
            let health = self.agent.check_harness_input_health(sid);
            let input_health = match health {
                Some(InputHealth::Healthy) => "healthy".into(),
                Some(InputHealth::Unresponsive(reason)) => format!("unresponsive:{reason}"),
                Some(InputHealth::Dead) => "dead".into(),
                None => "unbound".into(),
            };
            let mut readiness = self.agent.check_prompt_readiness(sid);
            let mut live_quota_hit: Option<nexus_pty::QuotaScreenHit> = None;
            let mut claude_footer_busy: Option<bool> = None;
            if let Some(supervisor) = &self.pty {
                if let Some(screen) = supervisor.terminal_screen(sid) {
                    if screen.input_screen_available() {
                        let contents = screen.contents();
                        if harness == "claude" {
                            claude_footer_busy = nexus_pty::TuiSubmitStrategy::Claude
                                .claude_footer_shows_interrupt_hint(&contents);
                        }
                        live_quota_hit = match harness.as_str() {
                            "agy" | "antigravity" => {
                                nexus_pty::TuiSubmitStrategy::Antigravity
                                    .detect_quota_exhausted(&contents)
                            }
                            "claude" => {
                                nexus_pty::TuiSubmitStrategy::Claude
                                    .detect_quota_exhausted(&contents)
                            }
                            "codex" => nexus_pty::detect_codex_quota_screen(&contents),
                            "opencode" => nexus_pty::detect_opencode_quota_screen(&contents),
                            _ => None,
                        };
                        if let Some(hit) = &live_quota_hit {
                            let detail = match &hit.reset_at {
                                Some(reset) => format!("quota_exhausted:resets={reset}"),
                                None => "quota_exhausted".to_string(),
                            };
                            readiness = PromptReadiness::NotReady(detail);
                        }
                    }
                }
            }
            let active_turn =
                native_turn_open || claude_footer_busy == Some(true) || active_turns.contains(sid);
            let claude_busy_no_prompt_anchor = harness == "claude"
                && transport != "acp"
                && backend_bound
                && observed_pid_alive != Some(false)
                && input_health == "healthy"
                && (active_turn || registry_presence == "busy")
                && matches!(&readiness, PromptReadiness::NotReady(r) if r == "no_prompt_anchor");
            let tracked_quota = crate::daemon::quota_exhausted::active_for_session(sid);
            let readiness_quota_reset = match &readiness {
                PromptReadiness::NotReady(reason) if reason.starts_with("quota_exhausted") => {
                    reason.strip_prefix("quota_exhausted:resets=").map(str::to_string)
                }
                _ => None,
            };
            let quota_exhausted = tracked_quota.is_some()
                || live_quota_hit.is_some()
                || registry_presence == "quota_exhausted"
                || matches!(&readiness, PromptReadiness::NotReady(r) if r.starts_with("quota_exhausted"));
            let quota_reset_at = live_quota_hit
                .as_ref()
                .and_then(|h| h.reset_at.clone())
                .or_else(|| tracked_quota.as_ref().and_then(|q| q.reset_at.clone()))
                .or(readiness_quota_reset);
            let quota_account_ref = tracked_quota
                .as_ref()
                .and_then(|q| q.account_ref.clone());
            let quota_model = tracked_quota.as_ref().and_then(|q| q.model.clone());
            let (prompt_readiness, prompt_ready) = if claude_busy_no_prompt_anchor {
                ("busy_active_turn".into(), false)
            } else {
                match &readiness {
                    PromptReadiness::Ready => ("ready".into(), true),
                    PromptReadiness::NotReady(reason) => (format!("not_ready:{reason}"), false),
                    PromptReadiness::Unknown(reason) => (format!("unknown:{reason}"), false),
                }
            };

            let (in_flight_pending, injecting_deliveries, in_flight_oldest_age_ms) =
                self.doctor_pending_deliveries(sid, &agent_id, now_ms).await;
            let (queued_commands, oldest_queued_command_age_ms) = self
                .doctor_queued_commands(sid, &agent_id, now_ms)
                .await;
            let orphaned_initial_prompts = nexus_store::repos::InitialPromptDeliveries::new(&self.store)
                .orphaned_pending_count_for_agent(&agent_id)
                .await
                .unwrap_or(0);
            let pending_deliveries = in_flight_pending.saturating_add(queued_commands);
            let oldest_pending_age_ms = match (in_flight_oldest_age_ms, oldest_queued_command_age_ms) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let stall_expiry = self.doctor_stall_expiry(sid, &agent_id, now_ms).await;
            let delivery_stalled = stall_expiry.is_some();
            if registry_active {
                let ttl = nexus_store::repos::CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS;
                let stale_at = oldest_queued_command_age_ms
                    .filter(|age| queued_commands > 0 && *age < ttl)
                    .map(|age| now_ms.saturating_add(ttl - age));
                deadline = deadline.into_iter().chain(stale_at).chain(stall_expiry).min();
            }

            let mut discrepancies = Vec::new();
            if registry_active {
                if registry_os_pid.is_none() {
                    discrepancies.push("active_with_null_os_pid".into());
                } else if observed_pid_alive == Some(false) {
                    discrepancies.push("active_with_dead_os_pid".into());
                }
                if !backend_bound {
                    if mux_owner_state.as_deref() == Some("live_verified") {
                        discrepancies.push("unadopted_live_mux_owner".into());
                    } else {
                        discrepancies.push("active_with_unbound_backend".into());
                    }
                }
                if input_health == "dead" || acp_live == Some(false) {
                    discrepancies.push("active_with_dead_backend".into());
                }
                if input_health.starts_with("unresponsive:") {
                    discrepancies.push(format!("input_{input_health}"));
                }
                if quota_exhausted {
                    match &quota_reset_at {
                        Some(reset) => discrepancies.push(format!("quota_exhausted:resets={reset}")),
                        None => discrepancies.push("quota_exhausted".into()),
                    }
                }
                if !claude_busy_no_prompt_anchor {
                    match &readiness {
                        PromptReadiness::Ready => {}
                        PromptReadiness::NotReady(reason) if reason.starts_with("quota_exhausted") => {}
                        PromptReadiness::NotReady(reason) => {
                            discrepancies.push(format!("prompt_not_ready:{reason}"));
                        }
                        PromptReadiness::Unknown(reason) => {
                            discrepancies.push(format!("prompt_readiness_unknown:{reason}"));
                        }
                    }
                }
                if registry_session_presence.as_deref() != Some(registry_presence.as_str()) {
                    discrepancies.push(format!(
                        "presence_table_mismatch:runtime={}:session={}",
                        registry_presence,
                        registry_session_presence.as_deref().unwrap_or("none")
                    ));
                }
                if registry_presence == "busy"
                    && !active_turn
                    && injecting_deliveries == 0
                    && !self.agent.bus_delivery_held(sid)
                {
                    let activity_snap = self.activity_liveness.snapshot_for_session_with_turn_state(
                        &sid.0,
                        now_ms,
                        true,
                        native_turn_open,
                        false,
                        0,
                        0,
                    );
                    let recent_activity = self
                        .activity_liveness
                        .last_activity_ms(&sid.0)
                        .is_some_and(|ts| now_ms.saturating_sub(ts) <= 30_000);
                    let claude_live_activity = harness == "claude"
                        && transport != "acp"
                        && backend_bound
                        && observed_pid_alive != Some(false)
                        && input_health == "healthy"
                        && (activity_snap.tool_call_active
                            || activity_snap.turn_in_progress
                            || (activity_snap.proxy_request_active
                                && (recent_activity
                                    || (claude_footer_busy != Some(false)
                                        && turn_obs.state
                                            != nexus_contracts::TurnState::VerifiedIdle)))
                            || (activity_snap.direct_transcript_or_hook_active
                                && recent_activity));
                    let subagents = registry_os_pid
                        .map(|pid| self.subagents.snapshot_for_runtime(&sid.0, &[(sid.0.clone(), pid)]))
                        .unwrap_or_default();
                    let (live_sub, live_bg) = crate::daemon::idle::split_live_background_work(&subagents);
                    if !claude_live_activity && live_sub == 0 && live_bg == 0 {
                        discrepancies.push("busy_without_active_turn".into());
                    }
                }
                if mux_build_matches_daemon == Some(false) {
                    discrepancies.push("mux_host_build_mismatch".into());
                }
                if delivery_stalled && (pending_deliveries > 0 || injecting_deliveries > 0) {
                    discrepancies.push("delivery_stalled".into());
                }
                if orphaned_initial_prompts > 0 {
                    discrepancies.push(format!(
                        "orphaned_initial_prompts:{orphaned_initial_prompts}"
                    ));
                }
                if queued_commands > 0
                    && oldest_queued_command_age_ms
                        .is_some_and(|age| age >= nexus_store::repos::CommandIntents::DEFAULT_PROMPT_STEER_DLQ_TTL_MS)
                {
                    discrepancies.push(format!("stale_queued_commands:{queued_commands}"));
                }
            } else if mux_owner_state.as_deref() == Some("live_verified") {
                discrepancies.push("stopped_but_live_mux_owner_exists".into());
            }

            if let Some(ref holder) = external_holder {
                discrepancies.push(format!("conversation_held_by_pid_{}", holder.pid));
            }

            let healthy = discrepancies.is_empty();
            entries.push(AgentDoctorEntry {
                agent_id,
                name: display_name,
                session_id: sid.0.clone(),
                harness,
                transport,
                registry_active,
                registry_presence,
                registry_session_presence,
                registry_os_pid,
                observed_pid_alive,
                backend_bound,
                mux_owner_state,
                mux_host_pid,
                mux_child_pid,
                mux_host_exe,
                mux_host_version,
                mux_build_matches_daemon,
                acp_live,
                acp_phase,
                active_turn,
                input_health,
                prompt_readiness,
                prompt_ready,
                quota_exhausted,
                quota_reset_at,
                quota_account_ref,
                quota_model,
                external_holder,
                pending_deliveries,
                injecting_deliveries,
                oldest_pending_age_ms,
                queued_commands,
                oldest_queued_command_age_ms,
                orphaned_initial_prompts,
                delivery_stalled,
                discrepancies,
                healthy,
            });
        }

        let unhealthy_agents = entries.iter().filter(|e| !e.healthy).count();
        let healthy = unhealthy_agents == 0;
        tracing::info!(
            target: "nexus::presence",
            event = "agents.doctor.run",
            outcome = if healthy { "ok" } else { "fail" },
            total_agents = entries.len(),
            unhealthy_agents,
            "agents doctor registry truth check completed"
        );
        Ok((AgentsDoctorResponse {
            checked_at_ms: now_ms,
            daemon_exe,
            daemon_version,
            healthy,
            total_agents: entries.len(),
            unhealthy_agents,
            agents: entries,
        }, deadline))
    }

    pub(crate) async fn doctor_pending_deliveries(
        &self,
        sid: &SessionId,
        agent_id: &str,
        now_ms: i64,
    ) -> (u64, u64, Option<i64>) {
        let aid_param = if agent_id.is_empty() {
            None
        } else {
            Some(agent_id.to_string())
        };
        let Ok(mut rows) = self
            .store
            .conn
            .query(
                "SELECT f.state, COUNT(*), MIN(m.created_at) FROM in_flight f \
                 LEFT JOIN messages m ON m.message_id = f.message_id \
                 WHERE (f.recipient_session = ?1 OR (?2 IS NOT NULL AND f.recipient_agent_id = ?2)) \
                   AND f.state IN ('pending', 'notified', 'injecting') \
                 GROUP BY f.state",
                libsql::params![sid.0.clone(), aid_param],
            )
            .await
        else {
            return (0, 0, None);
        };
        let mut pending = 0u64;
        let mut injecting = 0u64;
        let mut oldest_ts: Option<i64> = None;
        while let Ok(Some(row)) = rows.next().await {
            let state: String = row.get(0).unwrap_or_default();
            let count: i64 = row.get(1).unwrap_or(0);
            let min_ts: Option<i64> = row.get(2).ok();
            if let Some(ts) = min_ts {
                oldest_ts = Some(oldest_ts.map_or(ts, |cur| cur.min(ts)));
            }
            if state == "injecting" {
                injecting += count.max(0) as u64;
            } else {
                pending += count.max(0) as u64;
            }
        }
        let oldest_age = oldest_ts.map(|ts| now_ms.saturating_sub(ts).max(0));
        (pending, injecting, oldest_age)
    }

    pub(crate) async fn doctor_queued_commands(
        &self,
        sid: &SessionId,
        agent_id: &str,
        now_ms: i64,
    ) -> (u64, Option<i64>) {
        let aid = (!agent_id.is_empty()).then_some(agent_id);
        let Ok((count, min_ts)) = nexus_store::repos::CommandIntents::new(&self.store)
            .pending_harness_queue_summary_for_session(&sid.0, aid)
            .await
        else {
            return (0, None);
        };
        let oldest_age = min_ts.map(|ts| now_ms.saturating_sub(ts).max(0));
        (count, oldest_age)
    }

    async fn doctor_stall_expiry(
        &self,
        sid: &SessionId,
        agent_id: &str,
        now_ms: i64,
    ) -> Option<i64> {
        const WINDOW: i64 = 30 * 60 * 1_000;
        let cutoff = now_ms.saturating_sub(WINDOW);
        // The SQL cutoff is inclusive. Refresh on the first millisecond outside it.
        let expiry = |at: i64| at.saturating_add(WINDOW + 1);
        let Ok(mut rows) = self
            .store
            .conn
            .query(
                "SELECT data_json, created_at FROM developer_events \
                 WHERE session_id = ?1 AND lifecycle = 'delivery_stalled' AND created_at >= ?2 \
                 ORDER BY created_at DESC",
                libsql::params![sid.0.clone(), cutoff],
            )
            .await
        else {
            return None;
        };

        let mut specific_message_ids: Vec<(String, i64)> = Vec::new();
        let mut latest_unattributed_stall_at: Option<i64> = None;

        while let Ok(Some(row)) = rows.next().await {
            let data_json: Option<String> = row.get(0).ok();
            let created_at: i64 = row.get(1).unwrap_or(0);
            let parsed_message_id = data_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .and_then(|val| {
                    val.get("message_id")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .map(str::to_string)
                });
            match parsed_message_id.as_deref() {
                Some(id) if !id.is_empty() && id != "none" => {
                    if !specific_message_ids.iter().any(|(existing, _)| existing == id) {
                        specific_message_ids.push((id.to_string(), created_at));
                    }
                }
                // Explicit handling for "none" (or rows without a concrete message_id): never
                // match against a literal "none" id, and only count while an in-flight delivery
                // queued at or before the stall event remains undelivered.
                _ => {
                    latest_unattributed_stall_at = Some(
                        latest_unattributed_stall_at
                            .map_or(created_at, |cur| cur.max(created_at)),
                    );
                }
            }
        }

        if specific_message_ids.is_empty() && latest_unattributed_stall_at.is_none() {
            return None;
        }

        let aid_param = (!agent_id.is_empty()).then(|| agent_id.to_string());

        for (message_id, at) in &specific_message_ids {
            let Ok(mut in_flight_rows) = self
                .store
                .conn
                .query(
                    "SELECT 1 FROM in_flight \
                     WHERE message_id = ?1 \
                       AND (recipient_session = ?2 OR (?3 IS NOT NULL AND recipient_agent_id = ?3)) \
                       AND state IN ('pending', 'notified', 'injecting') \
                     LIMIT 1",
                    libsql::params![message_id.clone(), sid.0.clone(), aid_param.clone()],
                )
                .await
            else {
                continue;
            };
            if matches!(in_flight_rows.next().await, Ok(Some(_))) {
                return Some(expiry(*at));
            }
        }

        if let Some(stall_ts) = latest_unattributed_stall_at {
            let Ok(mut in_flight_rows) = self
                .store
                .conn
                .query(
                    "SELECT 1 FROM in_flight f \
                     LEFT JOIN messages m ON m.message_id = f.message_id \
                     WHERE (f.recipient_session = ?1 OR (?2 IS NOT NULL AND f.recipient_agent_id = ?2)) \
                       AND f.state IN ('pending', 'notified', 'injecting') \
                       AND (m.created_at IS NULL OR m.created_at <= ?3) \
                     LIMIT 1",
                    libsql::params![sid.0.clone(), aid_param, stall_ts],
                )
                .await
            else {
                return None;
            };
            if matches!(in_flight_rows.next().await, Ok(Some(_))) {
                return Some(expiry(stall_ts));
            }
        }

        None
    }

    /// Evaluate agent health and emit `live.agent_health` frames only for sessions whose health
    /// state changed since the last publication.
    pub async fn publish_agent_health_snapshot(&self, name: Option<String>) {
        // A slow initial scan must never overwrite a more recent change.
        let _scan = self.core_events.health_scan.lock().await;
        let full_scan = name.is_none();
        let Ok((resp, deadline)) = self
            .inspect_agents(
                AgentsDoctorRequest { name, include_stopped: false },
                true,
            )
            .await
        else {
            if full_scan {
                self.core_events.health_deadline.send_replace(None);
                self.core_events.retain_agent_health_sessions(&HashSet::new(), now());
            }
            return;
        };
        let mut active_sessions = std::collections::HashSet::with_capacity(resp.agents.len());
        for entry in resp.agents {
            let aid = (!entry.agent_id.is_empty()).then(|| entry.agent_id.clone());
            let sid = entry.session_id.clone();
            active_sessions.insert(sid.clone());
            let health = entry.public_health();
            let payload = serde_json::json!({
                "agentId": aid,
                "sessionId": sid,
                "checkedAtMs": resp.checked_at_ms,
                "registryActive": entry.registry_active,
                "healthy": health["state"] == "healthy",
                "discrepancies": health["reasons"],
                "health": health,
            });
            self.core_events
                .publish_agent_health(aid, &sid, resp.checked_at_ms, payload);
        }
        if full_scan {
            self.core_events.health_deadline.send_replace(deadline);
            self.core_events
                .retain_agent_health_sessions(&active_sessions, resp.checked_at_ms);
        }
    }

    /// Spawn the single event-driven background task that refreshes `live.agent_health` when
    /// agent status, queue, or lifecycle state changes (zero idle timers).
    pub fn ensure_agent_health_watcher(&self) {
        if !self.core_events.claim_health_watcher() {
            return;
        }
        let state = self.clone();
        let notify = self.core_events.health_refresh_notifier();
        let mut deadlines = state.core_events.health_deadline.subscribe();
        tokio::spawn(async move {
            loop {
                // Only time-dependent facts need a timer. A new scan replaces
                // the deadline, even if no visible health field has changed.
                let due = *deadlines.borrow_and_update();
                let wait = async {
                    if let Some(at) = due {
                        let delay = at.saturating_sub(now()).max(0) as u64;
                        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                tokio::select! {
                    _ = deadlines.changed() => continue,
                    _ = notify.notified() => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    _ = wait => {}
                }
                if !state.core_events.has_health_subscriber() {
                    deadlines.changed().await.ok();
                    continue;
                }
                state.publish_agent_health_snapshot(None).await;
            }
        });
    }
}
