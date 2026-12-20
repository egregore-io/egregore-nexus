//! Boot recovery and authoritative presence reconciliation.

use super::*;
use crate::daemon::runtime_revive_gate::LifecycleKey;

impl AppState {
    /// Spawn boot-time pending-inbox recovery after final runtime wiring is assembled.
    /// The PTY supervisor must already be mounted so headed runtimes rebind correctly.
    pub(crate) fn spawn_boot_respawn(&self) {
        // Both background tasks need the final transport registry so an observed exit
        // is retired and reaped even when the harness owns no delivery loop.
        self.spawn_presence_reconciler();
        self.spawn_setup_screen_monitor();
        // Capture the recovery boundary before returning the wired state. The async recovery task
        // must never adopt messages accepted after startup as if they were pre-boot backlog.
        let boot_pending_cutoff = now();
        let st = self.clone();
        let reporting = self.model_reporting.clone();
        let guard = self
            .boot_readiness
            .guard(move || reporting.close_admission());
        tokio::spawn(async move {
            let initial_presence = |selection: Option<Result<_, _>>| {
                let st = &st;
                async move {
                    if let Err(error) = st.restore_minimal_thread_routing_once().await {
                        tracing::error!(
                            target: "nexus::boot",
                            error = %error,
                            "failed to restore minimal thread routing; thread delivery remains unavailable"
                        );
                    }
                    let Some(selection) = selection else {
                        // Narrow degraded mode: preserve all recovery witnesses untouched; skip
                        // automatic adoption, presume-dead, stale cleanup, and recovery mutations.
                        return Ok(InitialPresenceOutcome::default());
                    };
                    if let Err(error) = st.restore_unsettled_delivery_obligations_once().await {
                        tracing::error!(
                            target: "nexus::delivery",
                            error = %error,
                            "failed to rebuild unsettled delivery state during daemon boot"
                        );
                        return Err(error);
                    }
                    // An `injecting` row crossed (or may have crossed) the external harness boundary in a
                    // previous daemon process. Its outcome is unknowable after restart, so fail closed:
                    // terminal DLQ evidence, never an automatic duplicate prompt.
                    match Inbox::new(&st.store).recover_stale_injecting().await {
                        Ok(recovered) if recovered.count > 0 => {
                            st.project_delivery_settlements_for_ids(&recovered.in_flight_ids)
                                .await;
                            tracing::warn!(
                                target: "nexus::delivery",
                                count = recovered.count,
                                "settled stale delivery attempts as delivery_outcome_unknown"
                            );
                        }
                        Ok(_) => {}
                        Err(error) => tracing::error!(
                            target: "nexus::delivery",
                            %error,
                            "failed to recover stale delivery attempts; refusing to infer delivery"
                        ),
                    }
                    if let Err(error) = st.reconcile_claude_resume_ids_once().await {
                        tracing::warn!(
                            target: "nexus::revive",
                            error = %error,
                            "failed to backfill Claude resume ids during daemon boot"
                        );
                    }
                    // Wait (bounded) for the proxy supervisor to settle on boot before adopting
                    // surviving headed sessions so route restoration hits a ready proxy (T-1683).
                    st.wait_for_proxy_boot_ready(std::time::Duration::from_secs(6))
                        .await;
                    st.adopt_active_pty_runtimes().await;
                    // Membership was frozen after directory restoration, before ingress. Adoption
                    // and managed reconnects can still win: each candidate is checked again under
                    // presence admission before any observer is closed or store state is changed.
                    let presume_dead = match selection {
                        Ok(selection) => st.presence.reconcile_boot_presume_dead(selection).await,
                        Err(error) => Err(error),
                    };
                    if let Err(error) = &presume_dead {
                        tracing::warn!(
                            target: "nexus::presence",
                            error = %error,
                            "failed boot presume-dead presence reconcile"
                        );
                    }
                    let stale = st.reconcile_stale_presence_once().await;
                    if let Err(error) = &stale {
                        tracing::warn!(
                            target: "nexus::presence",
                            error = %error,
                            "failed to reconcile stale presence during daemon boot"
                        );
                    }
                    Ok(InitialPresenceOutcome {
                        presume_dead: presume_dead.map_err(|error| error.to_string()),
                        stale: stale.map_err(|error| error.to_string()),
                    })
                }
            };
            if let Err(error) = run_boot(
                guard,
                st.model_reporting.initialize(),
                async {
                    st.reconcile_purged_agent_orphans_once().await?;
                    st.restore_runtime_identity_sessions_once().await?;
                    if let Err(err) = st.plugin_manager.boot_reconcile_without_migrations().await {
                        tracing::warn!(
                            target: "nexus::boot",
                            error = %err.message,
                            "plugin manager pre-IPC boot reconciliation encountered an error"
                        );
                    }
                    // Store open, model init, and identity restoration remain strictly fatal.
                    // If ONLY startup-revive plan capture fails, start narrowly degraded with
                    // all recovery witnesses preserved and automatic recovery disabled.
                    match st.capture_startup_revive_on_boot().await {
                        Ok(_) => Ok(Some(st.presence.capture_boot_presume_dead().await)),
                        Err(error) => {
                            st.enter_startup_revive_degraded_mode().await;
                            tracing::error!(
                                target: "nexus::boot",
                                degraded_reason = STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED,
                                error = %error,
                                "startup revive plan capture failed; starting in narrow degraded mode with recovery witnesses preserved"
                            );
                            Ok(None)
                        }
                    }
                },
                initial_presence,
                async {
                    if st.is_startup_revive_degraded() {
                        return;
                    }
                    // Always wait for post-IPC plugin storage migrations to finish before
                    // launching or reviving any agent (independent of NEXUS_PROXY_ENABLED).
                    // If the barrier times out while migrations are still pending, skip startup
                    // revive/respawn rather than racing unmigrated capabilities.
                    if !st
                        .plugin_manager
                        .wait_for_boot_migrations(std::time::Duration::from_secs(30))
                        .await
                    {
                        tracing::error!(
                            target: nexus_common::STRUCTURED_EVENT_TARGET,
                            event = "plugin.lifecycle.boot_migration_wait_timeout_skip_revive",
                            "boot plugin storage migrations timed out; skipping startup revive/respawn to avoid bypassing unmigrated capabilities"
                        );
                        return;
                    }
                    st.wait_for_proxy_boot_ready(std::time::Duration::from_secs(6))
                        .await;
                    st.start_startup_revive_coordinator().await;
                    st.respawn_pending_agents_before(boot_pending_cutoff).await;
                },
            )
            .await
            {
                tracing::error!(target: "nexus::boot", %error, "daemon boot recovery failed");
            }
        });
    }

    /// Wait for model-owner invalidation and successful persistent identity directory restoration.
    /// Production calls this before command/IPC ingress, not before adoption or backlog recovery.
    /// Errors and interrupted boot outcomes remain terminal for current and later waiters.
    #[doc(hidden)]
    pub async fn wait_for_runtime_identity_ready(&self) -> Result<(), NexusError> {
        self.boot_readiness.wait_ingress().await
    }

    /// Ensure the node's durable human owner identity (`h_*`) exists in `nexus-identity`,
    /// is bound to `"local-operator"`, and has been projected to Gateway.
    pub async fn ensure_owner_identity(&self) -> Result<Option<nexus_contracts::AgentId>, NexusError> {
        let display_name = crate::local_operator::display_name();
        self.identity
            .ensure_owner_identity(&self.project, &display_name)
            .await
            .map_err(NexusError::from)
    }

    /// Run one automatic Claude resume-id harvest pass.
    ///
    /// This fills older headed Claude sidecar rows that have an exact native `session_id` in their
    /// bridge hook log but no persisted `claude_session_id`. It is telemetry-only for boot: filled
    /// rows and skipped rows are warning logged, while ambiguous logs remain unmodified so revive
    /// still fails closed instead of using unsafe generic continue behavior.
    pub async fn reconcile_claude_resume_ids_once(
        &self,
    ) -> Result<ClaudeResumeHarvestReport, NexusError> {
        let report = harvest_missing_claude_resume_ids(&self.store, &default_home()).await?;
        log_claude_resume_harvest_report(&report);
        Ok(report)
    }

    /// Reconcile a current selection for explicit compatibility callers. Actual startup freezes
    /// membership before ingress, then applies it after adoption. Both paths admit only unchanged,
    /// absent candidates under the existing presence guard; managed reannouncement wins if first.
    pub async fn reconcile_boot_presume_dead_once(&self) -> Result<(), NexusError> {
        let selection = self.presence.capture_boot_presume_dead().await?;
        self.presence.reconcile_boot_presume_dead(selection).await
    }

    /// Rebuild daemon-owned presence after a boot from the in-memory transport registry.
    ///
    /// The registry starts empty on daemon restart; rows with a durable transport label are only
    /// present again after a successful reattach/adoption registers a live handle. CLI/MCP peers
    /// have no daemon transport handle, so they stay governed by their heartbeat path.
    pub async fn reconcile_transport_presence_from_registry_once(&self) -> Result<(), NexusError> {
        let rows = Sessions::new(&self.store).list_all().await?;
        let registry = self.presence.registry();
        for row in rows {
            if !row.is_agent() || row.transport.is_none() {
                continue;
            }
            if registry.is_present(&row.session_id) {
                continue;
            }
            self.presence
                .mark_transport_offline(&row.session_id)
                .await?;
        }
        Ok(())
    }

    /// Pull subscriptions can own delivery without a heartbeat-keeper event loop. Supervise
    /// the child independently and retire its terminal endpoint together with its runtime.
    async fn retire_exited_harnesses(&self) -> Result<(), NexusError> {
        let Some(supervisor) = &self.pty else {
            return Ok(());
        };
        for (sid, alive) in supervisor.session_liveness() {
            if alive {
                continue;
            }
            let Some(row) = Sessions::new(&self.store).find_by_session_id(&sid).await? else {
                continue;
            };
            let _lease = self.acquire_revive_gate(&row).await;
            if self.presence.is_background_offline_fenced() {
                break;
            }
            if supervisor.bound_harness_alive(&sid) == Some(false) {
                tracing::warn!(
                    target: "nexus::presence",
                    event = "session.dead_probe",
                    outcome = "error",
                    session_id = %sid,
                    agent = %row.name.as_deref().unwrap_or(""),
                    prior_presence = %row.presence.as_deref().unwrap_or("unknown"),
                    "bound harness process is no longer alive"
                );
                if row.presence.as_deref() == Some("not_responding") {
                    // Preserve `not_responding` set by periodic health / startup-revive; only
                    // reap the exited backend handle without overwriting presence to `offline`.
                    if !self.presence.is_background_offline_fenced() {
                        supervisor.kill_and_wait(&sid).await;
                    }
                    continue;
                }
                if self
                    .loop_wiring
                    .as_ref()
                    .is_some_and(|w| w.is_session_monitored_by_heartbeat_keeper(&sid))
                {
                    // `heartbeat_keeper` owns dead-pane auto-recovery and `not_responding`
                    // transitions for event-loop-monitored sessions; do not let
                    // `presence_reconciler` race ahead and mark the runtime `offline`.
                    continue;
                }
                self.handle_dead_harness_probe(&sid).await?;
                // If shutdown won the offline transition, leave the witness for capture.
                if !self.presence.is_background_offline_fenced() {
                    supervisor.kill_and_wait(&sid).await;
                }
            }
        }
        Ok(())
    }

    /// Run one stale-presence reconcile pass using the configured heartbeat TTL.
    ///
    /// This is the daemon-side twin of the read-model's derived presence rule: a missing or expired
    /// heartbeat makes a raw `online`/`busy` row effectively offline. The durable pass also stops
    /// active runtime rows whose corresponding session has gone stale so rosters and runtime admin
    /// views converge after daemon restarts. Each stale row is applied through [`PresenceWriter`]
    /// so the durable transition and its ordered presence projection cannot diverge.
    pub async fn reconcile_stale_presence_once(&self) -> Result<(), NexusError> {
        if self.is_startup_revive_degraded() || self.presence.is_background_offline_fenced() {
            return Ok(());
        }
        self.retire_exited_harnesses().await?;
        let ts = now();
        self.archive_stale_claude_runtimes(ts).await;
        self.archive_stale_codex_runtimes(ts).await;
        self.presence
            .reconcile_stale_presence(ts, self.heartbeat_ttl_ms)
            .await?;
        if !self.store.has_split_authority() {
            crate::daemon::agent_session_materializer::abort_open_turns_for_offline_sessions(
                &self.store,
                ts,
            )
            .await?;
        }
        self.repair_missing_live_model_observers().await?;
        Ok(())
    }

    /// Initial source capture may fail before an observer claim exists while the owned native
    /// forwarder remains alive. Retry through the existing reconciler, without reviving a process
    /// or replacing a healthy claim that is merely awaiting its first fresh response.
    async fn repair_missing_live_model_observers(&self) -> Result<(), NexusError> {
        let Some(supervisor) = &self.pty else {
            return Ok(());
        };
        for (session, alive) in supervisor.session_liveness() {
            if !alive || self.model_reporting.has_live_observer(&session) {
                continue;
            }
            let Some(selected) = Sessions::new(&self.store)
                .find_by_session_id(&session)
                .await?
            else {
                continue;
            };
            let Some(selected_runtime) = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&session.0)
                .await?
            else {
                continue;
            };
            if !selected_runtime.active
                || selected_runtime.stopped_at.is_some()
                || selected_runtime.agent_id.is_empty()
                || selected_runtime.agent_id.trim() != selected_runtime.agent_id
                || selected.agent_id.as_deref() != Some(selected_runtime.agent_id.as_str())
            {
                continue;
            }
            let Some(lease) = self
                .runtime_revive_gate
                .try_acquire_for_runtime(Some(&selected_runtime.agent_id), &session)
            else {
                continue;
            };
            if self.is_startup_revive_degraded() || self.presence.is_background_offline_fenced() {
                break;
            }
            let Some(current) = Sessions::new(&self.store)
                .find_by_session_id(&session)
                .await?
            else {
                continue;
            };
            let Some(runtime) = AgentRuntimes::new(&self.store)
                .find_by_runtime_id(&session.0)
                .await?
            else {
                continue;
            };
            let agent = runtime.agent_id.as_str();
            if !runtime.active
                || runtime.stopped_at.is_some()
                || runtime.agent_id != selected_runtime.agent_id
                || current.agent_id.as_deref() != Some(agent)
                || lease.key() != &LifecycleKey::for_runtime(Some(agent), &session)
                || current.agent_id != selected.agent_id
                || !current.is_agent()
                || !matches!(
                    current.presence.as_deref(),
                    Some("online" | "busy" | "needs_setup" | "not_responding")
                )
                || self
                    .is_stopped_checked(&session.0, agent)
                    .await
                    .unwrap_or(true)
                || self
                    .is_runtime_replaced(agent, &session.0)
                    .await
                    .unwrap_or(true)
                || supervisor.bound_harness_alive(&session) != Some(true)
            {
                continue;
            }
            // Attachment itself revalidates the durable active runtime, current native owner and
            // source checkpoint under the existing claim/owner guards. It never submits input.
            self.ensure_live_headed_model_observer(&session).await;
        }
        Ok(())
    }

    /// Make a live agent session wakeable in the in-memory realtime registry, then ensure its
    /// drain loop exists and is rung.
    ///
    /// Durable liveness alone is not enough after a prior offline transition: `mark_session_offline`
    /// leaves the realtime registry at `Offline`, and `DispatchService::enqueue` deliberately holds offline
    /// sessions without ringing. Every live restore/re-register path that wants pending bus rows to
    /// drain must clear that stale hold before it spawns/rings the loop. Paused sessions remain held:
    /// we stand up the loop for future resume, but keep the registry at `Paused` and do not issue an
    /// explicit ring.
    pub(crate) async fn make_live_agent_wakeable(
        &self,
        session: &SessionId,
        project: &str,
        paused: bool,
    ) {
        let Some(w) = &self.loop_wiring else { return };
        let transition = w.store.lock_presence_transition().await;
        w.registry.set(session, session_wake_state(paused));
        w.spawn_loop_under_transition(session, project, &transition);
        if !paused {
            w.ring(session);
        }
    }

    #[doc(hidden)]
    pub async fn wake_session_loop_for_test(&self, session: &SessionId, project: &str) {
        self.make_live_agent_wakeable(session, project, false).await;
    }

    /// Conditionally clear a stale `AgentState::Offline` hold on an already-live PTY runtime.
    ///
    /// Unlike [`make_live_agent_wakeable`], this never overwrites `Paused`, `ProviderLimited`, or
    /// active `Busy` states and never trusts a caller's pre-await `SessionRow`. Under the
    /// `presence_transition` lock it revalidates current durable `paused`, durable presence,
    /// operator-stop status, and live PTY binding incarnation (`Arc::ptr_eq` + `is_alive`), then
    /// atomically transitions `Offline -> Idle` and rings only when that CAS succeeds.
    pub(crate) async fn repair_already_live_pty_offline_hold(
        &self,
        session: &SessionId,
        ensured_binding: Option<&Arc<dyn nexus_pty::HarnessInput>>,
    ) {
        let Some(w) = &self.loop_wiring else { return };
        let Some(expected) = ensured_binding else {
            return;
        };
        let transition = w.store.lock_presence_transition().await;
        let Ok(Some(current)) = Sessions::new(&self.store).find_by_session_id(session).await else {
            return;
        };
        if current.paused || is_presence_durably_offline(current.presence.as_deref()) {
            return;
        }
        let aid = current.agent_id.as_deref().unwrap_or_default();
        if self
            .is_stopped_checked(&session.0, aid)
            .await
            .unwrap_or(true)
        {
            return;
        }
        let Some(current_binding) = self
            .pty
            .as_ref()
            .and_then(|p| p.transport().harness_for(session).ok())
        else {
            return;
        };
        if !Arc::ptr_eq(expected, &current_binding) || !current_binding.is_alive() {
            return;
        }
        if w.registry.compare_and_set(
            session,
            nexus_dispatch::AgentState::Offline,
            nexus_dispatch::AgentState::Idle,
        ) {
            w.spawn_loop_under_transition(session, &current.project, &transition);
            w.ring(session);
        }
    }

    /// Mark one session offline through the complete daemon-owned liveness path.
    ///
    /// This is stronger than `IdentityPort::set_offline`: it updates the compatibility session row,
    /// stops the active runtime row, aborts any materialized open turn, updates the in-memory wake
    /// registry, removes the heartbeat-keeper spawn guard, releases native forwarder guards, and emits
    /// `agent.status` so member projections do not wait for polling.
    pub async fn mark_session_offline(&self, session: &SessionId) -> Result<(), NexusError> {
        if let Some(w) = &self.loop_wiring {
            w.teardown_session_transports(session);
        }

        self.presence.mark_transport_offline(session).await?;
        if let Some(w) = &self.loop_wiring {
            let _transition = w.store.lock_presence_transition().await;
            w.registry.set(session, nexus_dispatch::AgentState::Offline);
        }
        Ok(())
    }

    /// Apply the same offline transition used by the heartbeat keeper when a harness probe reports
    /// a definitely dead transport.
    pub async fn handle_dead_harness_probe(&self, session: &SessionId) -> Result<(), NexusError> {
        if self.presence.is_background_offline_fenced() {
            return Ok(());
        }
        if let Some(w) = &self.loop_wiring {
            w.teardown_session_transports(session);
        }
        if let Some(pty) = &self.pty {
            pty.reap_dead_session(session);
        }
        self.presence.mark_dead_harness_offline(session).await
    }

    async fn archive_stale_claude_runtimes(&self, ts: i64) {
        if self.store.has_split_authority() {
            return;
        }
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_harness_transport("claude", "pty")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::transcript_archive",
                    error = %error,
                    "failed to list active Claude runtimes before stale reconcile archive"
                );
                return;
            }
        };
        let sessions = Sessions::new(&self.store);
        for runtime in runtimes {
            let session_id = SessionId(runtime.runtime_id.clone());
            match sessions.find_by_session_id(&session_id).await {
                Ok(Some(session)) if self.is_stale_runtime_row(&runtime, &session, ts) => {
                    if let Err(error) = archive_claude_once(
                        self.store.clone(),
                        &session_id,
                        Some("stale_reconcile".to_string()),
                    )
                    .await
                    {
                        tracing::warn!(
                            target: "nexus::transcript_archive",
                            session = %session_id,
                            error = %error,
                            "failed to final-flush Claude transcript before stale reconcile"
                        );
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::transcript_archive",
                        session = %session_id,
                        error = %error,
                        "failed to load session before stale reconcile archive"
                    );
                }
            }
        }
    }

    async fn archive_stale_codex_runtimes(&self, ts: i64) {
        if self.store.has_split_authority() {
            return;
        }
        let runtimes = match AgentRuntimes::new(&self.store)
            .list_active_by_harness_transport("codex", "codex-appserver")
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::transcript_archive",
                    error = %error,
                    "failed to list active Codex runtimes before stale reconcile archive"
                );
                return;
            }
        };
        let sessions = Sessions::new(&self.store);
        for runtime in runtimes {
            let session_id = SessionId(runtime.runtime_id.clone());
            match sessions.find_by_session_id(&session_id).await {
                Ok(Some(session)) if self.is_stale_runtime_row(&runtime, &session, ts) => {
                    if let Err(error) = archive_codex_once(
                        self.store.clone(),
                        &session_id,
                        Some("stale_reconcile".to_string()),
                    )
                    .await
                    {
                        tracing::warn!(
                            target: "nexus::transcript_archive",
                            session = %session_id,
                            error = %error,
                            "failed to final-flush Codex rollout before stale reconcile"
                        );
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::transcript_archive",
                        session = %session_id,
                        error = %error,
                        "failed to load session before stale reconcile archive"
                    );
                }
            }
        }
    }

    fn is_stale_runtime_row(
        &self,
        runtime: &AgentRuntimeRow,
        session: &SessionRow,
        ts: i64,
    ) -> bool {
        if session.presence.as_deref() == Some("offline") {
            return true;
        }
        // Birth counts as the first heartbeat: a codex-appserver launch has NO heartbeat until
        // the agent's own MCP registers. Treating NULL as stale would incorrectly stop a
        // fresh runtime at its first reconcile tick.
        let heartbeat = runtime
            .last_heartbeat
            .or(session.last_heartbeat)
            .or(Some(runtime.started_at.max(session.created_at)));
        nexus_common::presence::is_stale(heartbeat, ts, self.heartbeat_ttl_ms)
    }

    /// Periodically collapse stale raw presence rows to durable offline state.
    pub(crate) fn spawn_presence_reconciler(&self) {
        let st = self.clone();
        let shutdown = self.presence_reconciler_shutdown.clone();
        let interval_ms = (self.heartbeat_ttl_ms.max(2) / 2) as u64;
        let handle = tokio::spawn(async move {
            let initial = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                res = st.boot_readiness.wait_initial_presence() => res,
            };
            if let Err(error) = initial {
                tracing::error!(target: "nexus::presence", %error,
                    "boot did not reach initial presence reconciliation; periodic reconcile not started");
                return;
            }
            if st.is_startup_revive_degraded() {
                tracing::warn!(
                    target: "nexus::presence",
                    degraded_reason = STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED,
                    "startup revive degraded mode active; periodic stale presence reconcile and pending-mail revive disabled"
                );
                return;
            }
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(interval_ms));
            // Start the cadence only after adoption and both best-effort initial attempts settle.
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tick.tick() => {}
            }
            // Child reaping is physical ownership, not restart policy. Keep this kernel-only
            // pass independent of the slower durable presence/mail cadence.
            let mut reap_tick = tokio::time::interval(std::time::Duration::from_secs(1));
            reap_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Shared 5-second activity-based liveness pass across all harnesses (T-1147).
            let mut activity_tick = tokio::time::interval(
                crate::daemon::activity_liveness::DEFAULT_ACTIVITY_CHECK_INTERVAL,
            );
            activity_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = reap_tick.tick() => {
                        if st.presence.is_background_offline_fenced() { break; }
                        if let Some(supervisor) = &st.pty { supervisor.reap_exited_owned_children(); }
                        continue;
                    }
                    _ = activity_tick.tick() => {
                        if st.presence.is_background_offline_fenced() { break; }
                        st.reconcile_activity_liveness_once().await;
                        continue;
                    }
                    _ = tick.tick() => {}
                }
                if shutdown.is_cancelled() || st.presence.is_background_offline_fenced() {
                    break;
                }
                if let Err(error) = st.reconcile_stale_presence_once().await {
                    tracing::warn!(
                        target: "nexus::presence",
                        error = %error,
                        "failed to reconcile stale presence"
                    );
                }
                if shutdown.is_cancelled() || st.presence.is_background_offline_fenced() {
                    break;
                }
                // The same cadence re-drives durable pre-injection deliveries after their revive
                // backoff expires. This keeps bootstrap recovery independent of new bus traffic.
                st.respawn_pending_agents().await;
            }
        });
        *self
            .presence_reconciler
            .lock()
            .expect("presence reconciler handle poisoned") = Some(handle);
    }

    /// Run one 4-step activity-based liveness reconciliation pass across all active online/busy
    /// agent sessions (T-1147), plus the separate evidence-backed wedge check for long-silent busy
    /// sessions. `needs_setup` and `offline` sessions are preserved untouched.
    pub async fn reconcile_activity_liveness_once(&self) {
        use crate::daemon::activity_liveness::{
            evaluate_activity_liveness, is_activity_managed_presence,
        };
        use crate::daemon::idle::split_live_background_work;
        use crate::daemon::wedge_check::{
            evaluate_wedge_check, WedgeCheckOutcome, WedgeEvidence,
            DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
        };
        use nexus_contracts::Presence;

        let now_ms = nexus_common::now();
        let sessions = match Sessions::new(&self.store).list_all().await {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::presence",
                    error = %error,
                    "T-1147 activity liveness pass failed to list sessions"
                );
                return;
            }
        };
        let runtimes = AgentRuntimes::new(&self.store);
        for row in sessions {
            if !row.is_agent() || !is_activity_managed_presence(row.presence.as_deref()) {
                continue;
            }
            let sid = &row.session_id;
            let os_pid = runtimes
                .find_by_runtime_id(&sid.0)
                .await
                .ok()
                .flatten()
                .and_then(|rt| rt.os_pid)
                .and_then(|p| u32::try_from(p).ok())
                .filter(|p| *p > 0);
            let subagent_entries = if let Some(pid) = os_pid {
                let roots = vec![(sid.0.clone(), pid)];
                self.subagents.snapshot_for_runtime(&sid.0, &roots)
            } else {
                self.subagents.snapshot_for_runtime(&sid.0, &[])
            };
            let (live_subagents, live_background_tasks) =
                split_live_background_work(&subagent_entries);
            let is_direct_non_proxy = !self.has_attached_proxy_route(sid)
                && !self.activity_liveness.has_seen_proxy_traffic(&sid.0);
            let native_turn_open =
                self.agent.observe_turn(sid).state == nexus_contracts::TurnState::NativeOpen;
            let snapshot = self.activity_liveness.snapshot_for_session(
                &sid.0,
                now_ms,
                is_direct_non_proxy,
                native_turn_open,
                live_background_tasks,
                live_subagents,
            );
            let status = evaluate_activity_liveness(&snapshot);
            let target_presence = status.as_presence();
            let current_token = row.presence.as_deref();
            let target_token = match target_presence {
                Presence::Busy => "busy",
                Presence::Online => "online",
                _ => continue,
            };
            if current_token != Some(target_token)
                && self
                    .ws
                    .sync_activity_presence(&self.store, sid, target_presence)
                    .await
            {
                tracing::debug!(
                    target: "nexus::presence",
                    session_id = %sid.0,
                    from = current_token.unwrap_or("unknown"),
                    to = target_token,
                    activity_reason = status.reason(),
                    "T-1147 activity liveness transition"
                );
            }

            // Separate evidence-backed wedge check for sessions sitting busy with no recent
            // activity past the silence threshold. Never diagnoses "wedged" on threshold alone.
            if target_presence == Presence::Busy || current_token == Some("busy") {
                if let Some(last_ms) = self.activity_liveness.last_activity_ms(&sid.0) {
                    let elapsed_secs =
                        u64::try_from(now_ms.saturating_sub(last_ms).max(0) / 1000).unwrap_or(0);
                    if elapsed_secs >= DEFAULT_WEDGE_CHECK_THRESHOLD_SECS {
                        let process_alive = self
                            .agent
                            .is_harness_alive(sid)
                            .unwrap_or_else(|| os_pid.is_some_and(os_pid_is_alive));
                        let accepting_input =
                            self.agent.check_harness_input_health(sid).map(|health| {
                                matches!(health, nexus_contracts::InputHealth::Healthy)
                            });
                        let evidence = WedgeEvidence {
                            no_activity_secs: elapsed_secs,
                            threshold_secs: DEFAULT_WEDGE_CHECK_THRESHOLD_SECS,
                            process_alive,
                            accepting_input,
                            transcript_or_proxy_progressing: self
                                .activity_liveness
                                .has_recent_progress(&sid.0, now_ms),
                            background_task_running: live_background_tasks > 0,
                            subagent_running: live_subagents > 0,
                        };
                        match evaluate_wedge_check(evidence) {
                            WedgeCheckOutcome::Active => {}
                            WedgeCheckOutcome::NoActivityObserved { summary, .. } => {
                                tracing::info!(
                                    target: "nexus::presence",
                                    session_id = %sid.0,
                                    %summary,
                                    "T-1147 silence observation (no diagnosis)"
                                );
                            }
                            WedgeCheckOutcome::ConfirmedWedged {
                                summary, evidence, ..
                            } => {
                                tracing::warn!(
                                    target: "nexus::presence",
                                    session_id = %sid.0,
                                    %summary,
                                    process_alive = evidence.process_alive,
                                    accepting_input = ?evidence.accepting_input,
                                    "T-1147 evidence-confirmed wedged session"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// Periodically inspect bound headed screen models for onboarding/sign-in/trust setup screens
    /// (500ms cadence plus immediate event-driven kicks) and orchestrate Lens-first ordered wakeup
    /// once setup completes.
    pub(crate) fn spawn_setup_screen_monitor(&self) {
        let st = self.clone();
        let shutdown = self.setup_monitor_shutdown.clone();
        let kick = self.setup_monitor_kick.clone();
        let handle = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = kick.notified() => {}
                    _ = tick.tick() => {}
                }
                if shutdown.is_cancelled() || st.presence.is_background_offline_fenced() {
                    break;
                }
                st.poll_setup_screens_once().await;
            }
        });
        *self
            .setup_monitor
            .lock()
            .expect("setup monitor handle poisoned") = Some(handle);
    }

    /// Run one proactive setup-screen scan across all bound headed terminals.
    ///
    /// Hysteresis: once `needs_setup` is set, it is NEVER cleared on blank transition frames or
    /// unavailable/recovering screens between onboarding steps — ONLY when `detect_setup == None`
    /// AND a genuine interactive prompt is confirmed rendered on the same current bound screen.
    pub async fn poll_setup_screens_once(&self) {
        if self.presence.is_background_offline_fenced() {
            return;
        }
        let Some(supervisor) = &self.pty else {
            return;
        };
        let screens = supervisor.headed_screens();
        let live_sessions: HashSet<SessionId> = screens
            .iter()
            .map(|(session, _, _)| session.clone())
            .collect();
        self.setup_screen_active.lock().unwrap().retain(|session| {
            live_sessions.contains(session)
                || supervisor.codex_transport().is_bound(session)
                || supervisor.bound_harness_alive(session) == Some(true)
        });
        self.delivery_stuck_active
            .lock()
            .unwrap()
            .retain(|session| live_sessions.contains(session));

        for (session, screen, kind) in screens {
            let screen_state = inspect_setup_screen(&screen, kind);
            let detected_setup = matches!(screen_state, Some((true, _)));
            if let Some(reason) = screen.delivery_stuck_reason() {
                if !detected_setup
                    && !self.setup_screen_active.lock().unwrap().contains(&session)
                    && supervisor
                        .terminal_screen(&session)
                        .is_some_and(|current| Arc::ptr_eq(&current, &screen))
                {
                    let newly_stuck = self
                        .delivery_stuck_active
                        .lock()
                        .unwrap()
                        .insert(session.clone());
                    if newly_stuck {
                        tracing::warn!(
                            target: "nexus::presence",
                            session = %session,
                            reason = %reason,
                            "delivery stuck — surfacing Agent health alert"
                        );
                    }
                    if let Err(error) = self.presence.materialize_not_responding(&session).await {
                        tracing::warn!(
                            target: "nexus::presence",
                            session = %session,
                            %error,
                            "failed to transition stuck session to not_responding"
                        );
                    }
                }
            }
            let Some((detected_setup, normal_prompt_confirmed)) = screen_state else {
                // Screen is non-setup kind or recovering (e.g. T-544 lag/resize): preserve
                // hysteresis and do not clear `needs_setup` until a coherent frame is available.
                continue;
            };

            if detected_setup {
                if !supervisor
                    .terminal_screen(&session)
                    .is_some_and(|current| Arc::ptr_eq(&current, &screen))
                {
                    continue;
                }
                screen.set_waiting_for_setup(true);
                self.setup_screen_active
                    .lock()
                    .unwrap()
                    .insert(session.clone());
                if let Err(error) = self.presence.set_needs_setup(&session).await {
                    tracing::warn!(
                        target: "nexus::presence",
                        session = %session,
                        %error,
                        "failed to transition session to needs_setup"
                    );
                }
                let screen_text = screen.contents();
                let harness_name = match kind {
                    crate::daemon::pty_supervisor::SetupScreenKind::AppServerTerminal => "codex",
                    crate::daemon::pty_supervisor::SetupScreenKind::Tui(
                        nexus_pty::TuiSubmitStrategy::Claude,
                    ) => "claude",
                    crate::daemon::pty_supervisor::SetupScreenKind::Tui(
                        nexus_pty::TuiSubmitStrategy::Antigravity,
                    ) => "agy",
                    crate::daemon::pty_supervisor::SetupScreenKind::OpenCode => "opencode",
                    crate::daemon::pty_supervisor::SetupScreenKind::Hermes => "hermes",
                    crate::daemon::pty_supervisor::SetupScreenKind::Pi => "pi",
                    crate::daemon::pty_supervisor::SetupScreenKind::None => "unknown",
                };
                if let Some(req) = crate::daemon::auth_sign_in::detect_sign_in_required(
                    harness_name,
                    &session,
                    None,
                    None,
                    Some(&screen_text),
                    None,
                    None,
                ) {
                    crate::daemon::auth_sign_in::report_sign_in_required(self, req).await;
                }
            } else if normal_prompt_confirmed {
                let tracked_active = self
                    .setup_screen_active
                    .lock()
                    .unwrap()
                    .contains(&session);
                let durably_needs_setup = if tracked_active {
                    true
                } else {
                    Sessions::new(&self.store)
                        .find_by_session_id(&session)
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|row| row.presence.as_deref() == Some("needs_setup"))
                };
                if durably_needs_setup
                    && supervisor
                        .terminal_screen(&session)
                        .is_some_and(|current| Arc::ptr_eq(&current, &screen))
                    && inspect_setup_screen(&screen, kind) == Some((false, true))
                {
                    self.setup_wake_context()
                        .on_setup_cleared(&session, Some(&screen))
                        .await;
                    crate::daemon::auth_sign_in::clear_sign_in_if_active(
                        self,
                        &session,
                        "Sign-in screen cleared",
                    )
                    .await;
                } else if screen.delivery_stuck_reason().is_none()
                    && self
                        .delivery_stuck_active
                        .lock()
                        .unwrap()
                        .contains(&session)
                    && !self.setup_screen_active.lock().unwrap().contains(&session)
                    && supervisor
                        .terminal_screen(&session)
                        .is_some_and(|current| Arc::ptr_eq(&current, &screen))
                {
                    let still_not_responding = Sessions::new(&self.store)
                        .find_by_session_id(&session)
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|row| row.presence.as_deref() == Some("not_responding"));
                    self.delivery_stuck_active.lock().unwrap().remove(&session);
                    if still_not_responding {
                        if let Err(error) = self.presence.recover_online(&session).await {
                            tracing::warn!(
                                target: "nexus::presence",
                                session = %session,
                                %error,
                                "failed to recover stuck session back to online"
                            );
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn install_codex_setup_hooks(
        &self,
        supervisor: &Arc<PtySupervisor>,
        hook_slot: &Arc<
            std::sync::OnceLock<Arc<dyn crate::daemon::routing_turn_exec::CodexSetupStateHook>>,
        >,
    ) {
        let ctx = self.setup_wake_context();
        let _ = hook_slot.set(Arc::new(ctx.clone()));
        let account_ctx = ctx;
        supervisor
            .codex_transport()
            .set_account_updated_hook(Arc::new(move |thread_id: &str| {
                // `account/updated` is an account-change invalidation (e.g. empty payload, logout,
                // or unverified update), NOT positive proof of setup completion. Never clear
                // `needs_setup` or wake held work here — only kick readiness inspection so
                // `poll_setup_screens_once` verifies positive readiness on the current binding.
                let Some(pty) = account_ctx.pty.upgrade() else {
                    return;
                };
                if pty.codex_transport().session_for_thread(thread_id).is_some() {
                    account_ctx.setup_monitor_kick.notify_one();
                }
            }));
    }

    fn setup_wake_context(&self) -> SetupWakeContext {
        SetupWakeContext {
            store: self.store.clone(),
            presence: self.presence.clone(),
            setup_monitor_kick: self.setup_monitor_kick.clone(),
            setup_screen_active: self.setup_screen_active.clone(),
            prompt_retry_not_before: self.prompt_retry_not_before.clone(),
            compact_retry_not_before: self.compact_retry_not_before.clone(),
            bell: self.loop_wiring.as_ref().map(|w| w.bell.clone()),
            registry: self.loop_wiring.as_ref().map(|w| w.registry.clone()),
            pty: self
                .pty
                .as_ref()
                .map(Arc::downgrade)
                .unwrap_or_default(),
        }
    }
}

fn inspect_setup_screen(
    screen: &nexus_pty::ScreenModelBackend,
    kind: crate::daemon::pty_supervisor::SetupScreenKind,
) -> Option<(bool, bool)> {
    use crate::daemon::pty_supervisor::SetupScreenKind;

    if kind == SetupScreenKind::None || !screen.input_screen_available() {
        return None;
    }
    let contents = screen.contents();
    Some(inspect_headed_setup_screen_text(kind, &contents))
}

fn is_transient_auth_loading(lower: &str) -> bool {
    [
        "signing in",
        "logging in",
        "authenticating",
        "connecting...",
        "loading...",
        "verifying...",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn has_interactive_prompt_line(contents: &str) -> bool {
    contents.lines().rev().take(12).any(|line| {
        let trimmed = line.trim();
        // Match only bare/idle composer prompts — never TUI menu selection cursors like
        // `❯ Anthropic` or `> OpenAI` on a provider/auth picker screen.
        matches!(trimmed, "❯" | "›" | ">")
    })
}

fn detect_opencode_setup_screen(lower: &str) -> bool {
    [
        "opencode auth",
        "connect a provider",
        "select a provider",
        "choose a provider",
        "enter api key",
        "enter your api key",
        "authentication required",
        "login required",
        "please sign in",
        "sign in to",
        "not logged in",
        "oauth token expired",
        "token expired",
        "enter code",
        "device code",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn opencode_prompt_rendered(contents: &str, lower: &str) -> bool {
    if contents.trim().is_empty() || is_transient_auth_loading(lower) {
        return false;
    }
    has_interactive_prompt_line(contents)
        || lower.contains("ask anything")
        || (lower.contains("ctrl+p") && (lower.contains("commands") || lower.contains("tab")))
}

fn detect_hermes_setup_screen(lower: &str) -> bool {
    [
        "hermes login",
        "hermes setup",
        "select provider",
        "select a provider",
        "enter api key",
        "enter your api key",
        "authentication required",
        "login required",
        "please sign in",
        "sign in to",
        "not logged in",
        "oauth token expired",
        "token expired",
        "enter code",
        "device code",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn hermes_prompt_rendered(contents: &str, lower: &str) -> bool {
    if contents.trim().is_empty() || is_transient_auth_loading(lower) {
        return false;
    }
    has_interactive_prompt_line(contents)
        || lower.contains("type a message")
        || lower.contains("ask hermes")
}

fn detect_pi_setup_screen(lower: &str) -> bool {
    [
        "pi login",
        "please run /login",
        "run /login",
        "select provider",
        "select a provider",
        "enter api key",
        "enter your api key",
        "authentication required",
        "login required",
        "please sign in",
        "sign in to",
        "not logged in",
        "oauth token expired",
        "token expired",
        "enter code",
        "device code",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn pi_prompt_rendered(contents: &str, lower: &str) -> bool {
    if contents.trim().is_empty() || is_transient_auth_loading(lower) {
        return false;
    }
    has_interactive_prompt_line(contents) || lower.contains("enter to send")
}

/// Pure text inspection for headed setup screens across all 6 harnesses (T-1737).
/// Returns `(detected_setup_screen, normal_prompt_confirmed)`.
pub fn inspect_headed_setup_screen_text(
    kind: crate::daemon::pty_supervisor::SetupScreenKind,
    contents: &str,
) -> (bool, bool) {
    use crate::daemon::pty_supervisor::SetupScreenKind;
    use nexus_pty::{codex_prompt_rendered, detect_codex_setup_screen};

    match kind {
        SetupScreenKind::Tui(strategy) => {
            let setup = strategy.detect_operator_action(contents).is_some();
            let ready = !setup
                && strategy.prompt_rendered(contents)
                && strategy.blocking_dialog(contents).is_none();
            (setup, ready)
        }
        SetupScreenKind::AppServerTerminal => {
            let setup = detect_codex_setup_screen(contents).is_some();
            let ready = !setup && codex_prompt_rendered(contents);
            (setup, ready)
        }
        SetupScreenKind::OpenCode => {
            let lower = contents.to_ascii_lowercase();
            let prompt = opencode_prompt_rendered(contents, &lower);
            let setup = !prompt && detect_opencode_setup_screen(&lower);
            (setup, !setup && prompt)
        }
        SetupScreenKind::Hermes => {
            let lower = contents.to_ascii_lowercase();
            let prompt = hermes_prompt_rendered(contents, &lower);
            let setup = !prompt && detect_hermes_setup_screen(&lower);
            (setup, !setup && prompt)
        }
        SetupScreenKind::Pi => {
            let lower = contents.to_ascii_lowercase();
            let prompt = pi_prompt_rendered(contents, &lower);
            let setup = !prompt && detect_pi_setup_screen(&lower);
            (setup, !setup && prompt)
        }
        SetupScreenKind::None => (false, false),
    }
}

#[derive(Clone)]
struct SetupWakeContext {
    store: Arc<Store>,
    presence: PresenceWriter,
    setup_monitor_kick: Arc<tokio::sync::Notify>,
    setup_screen_active: Arc<Mutex<HashSet<SessionId>>>,
    prompt_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    compact_retry_not_before: Arc<Mutex<HashMap<String, std::time::Instant>>>,
    bell: Option<Bell>,
    registry: Option<AgentRegistry>,
    pty: std::sync::Weak<PtySupervisor>,
}

impl SetupWakeContext {
    /// Lens-first ordered wakeup when a setup/sign-in screen clears:
    /// 1. Clear `needs_setup -> online` + `screen.set_waiting_for_setup(false)`.
    /// 2. If a pending `harness.prompt` exists for `session` in `CommandIntents`:
    ///    call `pty.reserve_operator_retry_for_session(&session, OPERATOR_RETRY_RESERVE)` FIRST!
    /// 3. Clear prompt retry backoff hold + notify `CommandIntents` immediately.
    /// 4. Clear `ProviderLimited -> Idle` on dispatch registry and ring `bell`.
    async fn on_setup_cleared(
        &self,
        session: &SessionId,
        screen: Option<&nexus_pty::ScreenModelBackend>,
    ) {
        let was_tracked = self.setup_screen_active.lock().unwrap().remove(session);
        let cleared_durable = match self.presence.clear_needs_setup(session).await {
            Ok(changed) => changed,
            Err(error) => {
                tracing::warn!(
                    target: "nexus::presence",
                    session = %session,
                    %error,
                    "failed to clear needs_setup presence"
                );
                false
            }
        };
        if !was_tracked && !cleared_durable {
            return;
        }
        if let Some(screen) = screen {
            screen.set_waiting_for_setup(false);
        } else if let Some(pty) = self.pty.upgrade() {
            if let Some(screen) = pty.terminal_screen(session) {
                screen.set_waiting_for_setup(false);
            }
        }

        let has_pending_lens_prompt = nexus_store::repos::CommandIntents::new(&self.store)
            .has_pending_harness_prompt_for_session(&session.0, now())
            .await
            .unwrap_or(false);
        if has_pending_lens_prompt {
            if let Some(pty) = self.pty.upgrade() {
                pty.reserve_operator_retry_for_session(
                    session,
                    crate::daemon::pty_supervisor::OPERATOR_RETRY_RESERVE,
                );
            }
        }

        crate::daemon::app::clear_prompt_retry_hold_in(&self.prompt_retry_not_before, session);
        crate::daemon::app::clear_prompt_retry_hold_in(&self.compact_retry_not_before, session);
        self.store.notify_command_intent_inserted();

        if let Some(registry) = &self.registry {
            registry.compare_and_set(
                session,
                nexus_dispatch::AgentState::ProviderLimited,
                nexus_dispatch::AgentState::Idle,
            );
        }
        if let Some(bell) = &self.bell {
            bell.ring(session);
        }
    }
}

#[async_trait::async_trait]
impl crate::daemon::routing_turn_exec::CodexSetupStateHook for SetupWakeContext {
    async fn on_operator_action(
        &self,
        session: &SessionId,
        binding: &nexus_harness_codex::app_server::transport::CodexViewerReadiness,
    ) {
        if !binding.is_current() {
            return;
        }
        if let Some(pty) = self.pty.upgrade() {
            if let Some(screen) = pty.terminal_screen(session) {
                screen.set_waiting_for_setup(true);
            }
        }
        self.setup_screen_active
            .lock()
            .unwrap()
            .insert(session.clone());
        if let Err(error) = self.presence.set_needs_setup(session).await {
            tracing::warn!(
                target: "nexus::presence",
                session = %session,
                %error,
                "failed to mark structured-transport session needs_setup after OperatorAction"
            );
        }
    }

    async fn on_turn_accepted(
        &self,
        session: &SessionId,
        binding: &nexus_harness_codex::app_server::transport::CodexViewerReadiness,
    ) {
        if !binding.is_current() {
            return;
        }
        if let Some(pty) = self.pty.upgrade() {
            if pty.codex_setup_screen_visible(session) {
                return;
            }
        }
        let tracked = self.setup_screen_active.lock().unwrap().contains(session);
        let durably_needs_setup = if tracked {
            true
        } else {
            Sessions::new(&self.store)
                .find_by_session_id(session)
                .await
                .ok()
                .flatten()
                .is_some_and(|row| row.presence.as_deref() == Some("needs_setup"))
        };
        if !durably_needs_setup || !binding.is_current() {
            return;
        }
        if let Some(pty) = self.pty.upgrade() {
            if pty.codex_setup_screen_visible(session) {
                return;
            }
        }
        self.on_setup_cleared(session, None).await;
    }
}

/// Probe actual OS process liveness for a positive PID (`kill(pid, 0)`).
/// Returns `true` if the process exists (including `EPERM` for cross-owner), `false` on `ESRCH`.
#[cfg(unix)]
fn os_pid_is_alive(pid: u32) -> bool {
    let Ok(raw_pid) = i32::try_from(pid) else {
        return false;
    };
    if raw_pid <= 0 {
        return false;
    }
    // SAFETY: `kill(pid, 0)` sends no signal; it only checks process existence.
    let rc = unsafe { libc::kill(raw_pid, 0) };
    if rc == 0 {
        true
    } else {
        std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}

#[cfg(not(unix))]
fn os_pid_is_alive(pid: u32) -> bool {
    pid > 0
}
